use crate::config::{LoggingConfig, OutputFormat};
use crate::log_handle::LogHandle;

use chrono::{DateTime, Utc};
use nu_ansi_term::{Color, Style};
use serde::Serialize;
use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::{broadcast, mpsc, oneshot};
use tracing::field::{Field, Visit};
use tracing::Level;
use tracing_subscriber::layer::Context;
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::Layer;

// ---------------------------------------------------------------------------
// LogEntry — the canonical internal log event representation
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct LogEntry {
    pub seq: u64,
    pub timestamp: DateTime<Utc>,
    pub level: Level,
    pub target: String,
    pub message: String,
    pub fields: BTreeMap<String, serde_json::Value>,
    pub span_context: Vec<SpanInfo>,
}

impl Serialize for LogEntry {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let mut state = serializer.serialize_struct("LogEntry", 7)?;
        state.serialize_field("seq", &self.seq)?;
        state.serialize_field("timestamp", &self.timestamp)?;
        state.serialize_field("level", self.level.as_str())?;
        state.serialize_field("target", &self.target)?;
        state.serialize_field("message", &self.message)?;
        state.serialize_field("fields", &self.fields)?;
        state.serialize_field("span_context", &self.span_context)?;
        state.end()
    }
}

impl fmt::Display for LogEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "[{} {:<5} {}] {}",
            self.timestamp.format("%Y-%m-%dT%H:%M:%SZ"),
            self.level,
            self.target,
            self.message,
        )
    }
}

// ---------------------------------------------------------------------------
// SpanInfo / SpanFields — per-span context
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Serialize)]
pub struct SpanInfo {
    pub name: String,
    pub target: String,
    pub fields: BTreeMap<String, serde_json::Value>,
}

/// Extension storage for per-span structured fields.
#[derive(Clone, Debug)]
pub struct SpanFields(pub BTreeMap<String, serde_json::Value>);

// ---------------------------------------------------------------------------
// FieldVisitor — extracts structured fields from tracing Events / Spans
// ---------------------------------------------------------------------------

pub(crate) struct FieldVisitor {
    pub message: String,
    pub fields: BTreeMap<String, serde_json::Value>,
}

impl FieldVisitor {
    pub fn new() -> Self {
        Self {
            message: String::new(),
            fields: BTreeMap::new(),
        }
    }
}

impl Visit for FieldVisitor {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "message" {
            self.message = format!("{value:?}");
        } else {
            self.fields.insert(
                field.name().to_string(),
                serde_json::Value::String(format!("{value:?}")),
            );
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.message = value.to_string();
        } else {
            self.fields.insert(
                field.name().to_string(),
                serde_json::Value::String(value.to_string()),
            );
        }
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.fields.insert(
            field.name().to_string(),
            serde_json::Value::Number(value.into()),
        );
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.fields.insert(
            field.name().to_string(),
            serde_json::Value::Number(value.into()),
        );
    }

    fn record_f64(&mut self, field: &Field, value: f64) {
        if let Some(n) = serde_json::Number::from_f64(value) {
            self.fields
                .insert(field.name().to_string(), serde_json::Value::Number(n));
        } else {
            self.fields.insert(
                field.name().to_string(),
                serde_json::Value::String(value.to_string()),
            );
        }
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.fields
            .insert(field.name().to_string(), serde_json::Value::Bool(value));
    }
}

// ---------------------------------------------------------------------------
// ConsoleLayer — tracing::Layer implementation
// ---------------------------------------------------------------------------

pub struct ConsoleLayer {
    sender: mpsc::Sender<LogEntry>,
    dropped_counter: AtomicU64,
}

impl ConsoleLayer {
    /// Create a new Console Layer and its associated `LogHandle`.
    ///
    /// Spawns the background `ConsoleActor` tokio task. The returned `LogHandle`
    /// is used by gRPC streaming consumers to subscribe to the log stream.
    pub fn new(config: &LoggingConfig) -> (Self, LogHandle) {
        let mpsc_capacity = 4096;
        let broadcast_capacity = 1024;
        let max_history = 1000;

        let (log_tx, log_rx) = mpsc::channel::<LogEntry>(mpsc_capacity);
        let (history_tx, history_rx) = mpsc::channel::<oneshot::Sender<VecDeque<LogEntry>>>(32);
        let (broadcast_tx, _) = broadcast::channel::<LogEntry>(broadcast_capacity);

        let actor = ConsoleActor {
            log_receiver: log_rx,
            history_requester: history_rx,
            broadcast_sender: broadcast_tx.clone(),
            history: VecDeque::with_capacity(max_history),
            max_history,
            seq_counter: 0,
            config: config.clone(),
            file_sink: None,
            socket_sink: None,
        };

        tokio::spawn(actor.run());

        let handle = LogHandle {
            history_requester: history_tx,
            broadcast_sender: broadcast_tx,
        };

        let layer = ConsoleLayer {
            sender: log_tx,
            dropped_counter: AtomicU64::new(0),
        };

        (layer, handle)
    }

    /// Returns the number of events dropped due to channel backpressure.
    pub fn dropped_count(&self) -> u64 {
        self.dropped_counter.load(Ordering::Relaxed)
    }
}

impl<S> Layer<S> for ConsoleLayer
where
    S: tracing::Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(
        &self,
        attrs: &tracing::span::Attributes<'_>,
        id: &tracing::span::Id,
        ctx: Context<'_, S>,
    ) {
        let mut visitor = FieldVisitor::new();
        attrs.record(&mut visitor);

        if let Some(span) = ctx.span(id) {
            let mut extensions = span.extensions_mut();
            extensions.insert(SpanFields(visitor.fields));
        }
    }

    fn on_record(
        &self,
        id: &tracing::span::Id,
        values: &tracing::span::Record<'_>,
        ctx: Context<'_, S>,
    ) {
        if let Some(span) = ctx.span(id) {
            let mut extensions = span.extensions_mut();
            if let Some(span_fields) = extensions.get_mut::<SpanFields>() {
                let mut visitor = FieldVisitor::new();
                values.record(&mut visitor);
                span_fields.0.extend(visitor.fields);
            }
        }
    }

    fn on_event(&self, event: &tracing::Event<'_>, ctx: Context<'_, S>) {
        // 1. Extract fields via FieldVisitor
        let mut visitor = FieldVisitor::new();
        event.record(&mut visitor);

        // 2. Collect span context chain (root to leaf)
        let mut span_context = Vec::new();
        if let Some(scope) = ctx.event_scope(event) {
            // event_scope iterates leaf-to-root, we want root-to-leaf
            let spans: Vec<_> = scope.collect();
            for span_ref in spans.into_iter().rev() {
                let extensions = span_ref.extensions();
                let fields = extensions
                    .get::<SpanFields>()
                    .map(|sf| sf.0.clone())
                    .unwrap_or_default();

                span_context.push(SpanInfo {
                    name: span_ref.name().to_string(),
                    target: span_ref.metadata().target().to_string(),
                    fields,
                });
            }
        }

        // 3. Build LogEntry
        let entry = LogEntry {
            seq: 0, // assigned by actor
            timestamp: Utc::now(),
            level: *event.metadata().level(),
            target: event.metadata().target().to_string(),
            message: visitor.message,
            fields: visitor.fields,
            span_context,
        };

        // 4. Non-blocking send to actor
        if self.sender.try_send(entry).is_err() {
            self.dropped_counter.fetch_add(1, Ordering::Relaxed);
        }
    }
}

// ---------------------------------------------------------------------------
// ConsoleActor — background task owning all mutable state
// ---------------------------------------------------------------------------

struct ConsoleActor {
    log_receiver: mpsc::Receiver<LogEntry>,
    history_requester: mpsc::Receiver<oneshot::Sender<VecDeque<LogEntry>>>,
    broadcast_sender: broadcast::Sender<LogEntry>,
    history: VecDeque<LogEntry>,
    max_history: usize,
    seq_counter: u64,
    config: LoggingConfig,
    file_sink: Option<std::io::BufWriter<std::fs::File>>,
    socket_sink: Option<mpsc::Sender<String>>,
}

impl ConsoleActor {
    async fn run(mut self) {
        // Initialize file sink
        if let Some(ref path) = self.config.console_file {
            match std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
            {
                Ok(file) => {
                    self.file_sink = Some(std::io::BufWriter::new(file));
                }
                Err(e) => {
                    eprintln!(
                        "[TELEMETRY] Failed to open log file {}: {e}",
                        path.display()
                    );
                }
            }
        }

        // Initialize Unix socket sink
        if let Some(ref path) = self.config.console_socket {
            let (socket_tx, socket_rx) = mpsc::channel::<String>(1024);
            self.socket_sink = Some(socket_tx);
            let socket_path = path.clone();
            tokio::spawn(Self::socket_writer_task(socket_path, socket_rx));
        }

        // Main event loop
        loop {
            tokio::select! {
                Some(mut entry) = self.log_receiver.recv() => {
                    self.seq_counter += 1;
                    entry.seq = self.seq_counter;

                    // Format the entry
                    let formatted = match self.config.console_format {
                        OutputFormat::Pretty => format_pretty(&entry),
                        OutputFormat::Json => format_json(&entry),
                    };

                    // Write to stdout
                    if self.config.console_output {
                        // Pretty mode uses ANSI colors, print directly
                        print!("{formatted}");
                    }

                    // Write to file sink
                    if let Some(ref mut writer) = self.file_sink {
                        // For file, always strip ANSI if pretty; or use the json format
                        let file_line = match self.config.console_format {
                            OutputFormat::Pretty => format_plain(&entry),
                            OutputFormat::Json => format_json(&entry),
                        };
                        let _ = writer.write_all(file_line.as_bytes());
                        let _ = writer.flush();
                    }

                    // Write to socket sink
                    if let Some(ref socket_tx) = self.socket_sink {
                        let socket_line = format_json(&entry);
                        // Non-blocking: drop if socket writer is behind
                        let _ = socket_tx.try_send(socket_line);
                    }

                    // Push to history (ring buffer)
                    self.history.push_back(entry.clone());
                    if self.history.len() > self.max_history {
                        self.history.pop_front();
                    }

                    // Broadcast to live subscribers
                    let _ = self.broadcast_sender.send(entry);
                },

                Some(responder) = self.history_requester.recv() => {
                    let _ = responder.send(self.history.clone());
                },

                else => { break; }
            }
        }
    }

    async fn socket_writer_task(path: std::path::PathBuf, mut rx: mpsc::Receiver<String>) {
        use tokio::net::UnixStream;

        let mut stream: Option<UnixStream> = None;

        while let Some(line) = rx.recv().await {
            // Lazy connect / reconnect
            if stream.is_none() {
                match UnixStream::connect(&path).await {
                    Ok(s) => stream = Some(s),
                    Err(e) => {
                        eprintln!(
                            "[TELEMETRY] Failed to connect to Unix socket {}: {e}",
                            path.display()
                        );
                        continue;
                    }
                }
            }

            if let Some(ref s) = stream {
                let data = line.as_bytes();
                if s.try_write(data).is_err() {
                    // Connection lost, clear and retry next time
                    eprintln!("[TELEMETRY] Unix socket write failed, reconnecting on next entry");
                    stream = None;
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Output formatting
// ---------------------------------------------------------------------------

/// Pretty-format a log entry with ANSI colors.
fn format_pretty(entry: &LogEntry) -> String {
    let level_style = match entry.level {
        Level::ERROR => Style::new().fg(Color::Red).bold(),
        Level::WARN => Style::new().fg(Color::Yellow).bold(),
        Level::INFO => Style::new().fg(Color::Green).bold(),
        Level::DEBUG => Style::new().fg(Color::Blue).bold(),
        Level::TRACE => Style::new().fg(Color::Purple).bold(),
    };

    let timestamp = entry.timestamp.format("%Y-%m-%dT%H:%M:%SZ");
    let level_str = level_style.paint(format!("{:<5}", entry.level));
    let target = &entry.target;
    let message = &entry.message;

    let mut line = format!("[{timestamp} {level_str} {target}] {message}");

    // Append structured fields
    if !entry.fields.is_empty() {
        let fields_str: Vec<String> = entry
            .fields
            .iter()
            .map(|(k, v)| match v {
                serde_json::Value::String(s) => format!("{k}={s}"),
                other => format!("{k}={other}"),
            })
            .collect();
        line.push(' ');
        line.push_str(&fields_str.join(" "));
    }

    // Append span context
    if !entry.span_context.is_empty() {
        let span_str: Vec<String> = entry
            .span_context
            .iter()
            .map(|s| {
                if s.fields.is_empty() {
                    s.name.clone()
                } else {
                    let f: Vec<String> = s.fields.iter().map(|(k, v)| format!("{k}={v}")).collect();
                    format!("{}:{{{}}}", s.name, f.join(", "))
                }
            })
            .collect();
        let dim = Style::new().dimmed();
        line.push_str(&format!(
            " {}",
            dim.paint(format!("in {}", span_str.join(" > ")))
        ));
    }

    line.push('\n');
    line
}

/// Plain-text format (no ANSI colors) for file output.
fn format_plain(entry: &LogEntry) -> String {
    let timestamp = entry.timestamp.format("%Y-%m-%dT%H:%M:%SZ");
    let mut line = format!(
        "[{timestamp} {:<5} {}] {}",
        entry.level, entry.target, entry.message,
    );

    if !entry.fields.is_empty() {
        let fields_str: Vec<String> = entry
            .fields
            .iter()
            .map(|(k, v)| match v {
                serde_json::Value::String(s) => format!("{k}={s}"),
                other => format!("{k}={other}"),
            })
            .collect();
        line.push(' ');
        line.push_str(&fields_str.join(" "));
    }

    line.push('\n');
    line
}

/// JSON format — single-line JSON per entry.
fn format_json(entry: &LogEntry) -> String {
    let mut s = serde_json::to_string(entry).unwrap_or_else(|_| format!("{entry}"));
    s.push('\n');
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_field_visitor_new() {
        let visitor = FieldVisitor::new();
        assert!(visitor.message.is_empty());
        assert!(visitor.fields.is_empty());
    }

    #[test]
    fn test_format_json() {
        let entry = LogEntry {
            seq: 1,
            timestamp: chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
                .unwrap()
                .with_timezone(&Utc),
            level: Level::INFO,
            target: "test::module".to_string(),
            message: "hello world".to_string(),
            fields: BTreeMap::from([(
                "vm_id".to_string(),
                serde_json::Value::String("abc".to_string()),
            )]),
            span_context: vec![],
        };

        let json = format_json(&entry);
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed["message"], "hello world");
        assert_eq!(parsed["level"], "INFO");
        assert_eq!(parsed["target"], "test::module");
        assert_eq!(parsed["fields"]["vm_id"], "abc");
        assert_eq!(parsed["seq"], 1);
    }

    #[test]
    fn test_format_plain() {
        let entry = LogEntry {
            seq: 1,
            timestamp: chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
                .unwrap()
                .with_timezone(&Utc),
            level: Level::WARN,
            target: "test".to_string(),
            message: "something".to_string(),
            fields: BTreeMap::from([(
                "key".to_string(),
                serde_json::Value::String("val".to_string()),
            )]),
            span_context: vec![],
        };

        let plain = format_plain(&entry);
        assert!(plain.contains("WARN"));
        assert!(plain.contains("test"));
        assert!(plain.contains("something"));
        assert!(plain.contains("key=val"));
    }

    #[test]
    fn test_format_pretty_contains_message() {
        let entry = LogEntry {
            seq: 1,
            timestamp: chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
                .unwrap()
                .with_timezone(&Utc),
            level: Level::ERROR,
            target: "feos".to_string(),
            message: "disk full".to_string(),
            fields: BTreeMap::new(),
            span_context: vec![],
        };

        let pretty = format_pretty(&entry);
        assert!(pretty.contains("disk full"));
        assert!(pretty.contains("feos"));
    }
}
