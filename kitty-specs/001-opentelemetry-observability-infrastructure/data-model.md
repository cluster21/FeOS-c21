# Data Model: OpenTelemetry Observability Infrastructure

**Feature**: 001-opentelemetry-observability-infrastructure
**Date**: 2026-02-14

---

## Entities

### LogEntry

The canonical internal representation of a log event flowing through the telemetry pipeline. Replaces the existing `feos_logger::LogEntry`.

| Field | Type | Description |
|-------|------|-------------|
| `seq` | `u64` | Monotonically increasing sequence number |
| `timestamp` | `DateTime<Utc>` | When the event occurred |
| `level` | `tracing::Level` | Severity level (TRACE, DEBUG, INFO, WARN, ERROR) |
| `target` | `String` | Module path of the event source |
| `message` | `String` | Human-readable message body |
| `fields` | `BTreeMap<String, serde_json::Value>` | Structured key-value fields from tracing macros |
| `span_context` | `Vec<SpanInfo>` | Parent span chain from root to leaf |

### SpanInfo

Metadata about a single span in the active span chain, captured at event time.

| Field | Type | Description |
|-------|------|-------------|
| `name` | `String` | Span name (e.g., "create_vm") |
| `target` | `String` | Module path where the span was created |
| `fields` | `BTreeMap<String, serde_json::Value>` | Structured fields attached to the span |

### SpanFields

Extension storage type for per-span structured fields in the `tracing_subscriber::Registry`.

| Field | Type | Description |
|-------|------|-------------|
| `0` | `BTreeMap<String, serde_json::Value>` | Fields recorded on the span via `Attributes` and `Record` |

### TelemetryConfig

Top-level telemetry configuration parsed from TOML.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `enabled` | `bool` | `true` | Master switch for OTel providers (requires `otel` feature) |
| `service_name` | `String` | `"feos"` | OTel `service.name` resource attribute |
| `service_version` | `Option<String>` | auto-detected | OTel `service.version` resource attribute |
| `node_id` | `String` | hostname | OTel `service.instance.id` resource attribute |
| `logging` | `LoggingConfig` | — | Logging subsection |
| `metrics` | `MetricsConfig` | — | Metrics subsection |
| `spans` | `SpansConfig` | — | Spans subsection |
| `exporters` | `ExportersConfig` | — | Exporters subsection |

### LoggingConfig

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `level` | `LevelFilter` | `INFO` | Minimum tracing level |
| `console_output` | `bool` | `true` | Enable colored stdout |
| `console_format` | `OutputFormat` | `Pretty` | `Pretty` or `Json` |
| `console_file` | `Option<PathBuf>` | `None` | Optional log file path |
| `console_socket` | `Option<PathBuf>` | `None` | Optional Unix socket path |

### MetricsConfig

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `enabled` | `bool` | `true` | Enable metrics collection |
| `collection_interval_seconds` | `u64` | `15` | OTel PeriodicReader interval |

### SpansConfig

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `enabled` | `bool` | `true` | Enable local span recording |

### ExportersConfig

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `stdout_json` | `bool` | `true` | Enable structured JSON stdout exporter |
| `otlp_enabled` | `bool` | `false` | Enable OTLP exporter (requires `otlp` feature) |
| `otlp_endpoint` | `String` | `"http://localhost:4317"` | OTLP collector endpoint |
| `otlp_protocol` | `OtlpProtocol` | `Grpc` | `Grpc` or `Http` |
| `otlp_timeout_seconds` | `u64` | `10` | Export timeout |

### GrpcMetrics

Pre-created OTel metric instruments for the Tower gRPC middleware.

| Field | Type | OTel Instrument | Description |
|-------|------|-----------------|-------------|
| `request_duration` | `Histogram<f64>` | `feos.grpc.request.duration` | Request processing time (ms) |
| `requests_total` | `Counter<u64>` | `feos.grpc.requests.total` | Total requests handled |
| `active_requests` | `UpDownCounter<i64>` | `feos.grpc.active_requests` | In-flight requests |

### SystemMetrics

Observable gauge handles for system-level metrics. Handles must be kept alive to maintain callback registration.

| Field | Type | OTel Instrument | Source |
|-------|------|-----------------|--------|
| `cpu_utilization` | `ObservableGauge<f64>` | `feos.system.cpu.utilization` | `/proc/stat` |
| `memory_usage` | `ObservableGauge<u64>` | `feos.system.memory.usage` | `/proc/meminfo` |
| `memory_total` | `ObservableGauge<u64>` | `feos.system.memory.total` | `/proc/meminfo` |
| `uptime` | `ObservableGauge<f64>` | `feos.system.uptime` | `/proc/uptime` |

---

## Enums

### OutputFormat

```
Pretty  — Human-readable colored output
Json    — Structured JSON, one object per line
```

### OtlpProtocol

```
Grpc  — OTLP over gRPC (default)
Http  — OTLP over HTTP/protobuf
```

---

## Relationships

```
TelemetryConfig
├── LoggingConfig
├── MetricsConfig
├── SpansConfig
└── ExportersConfig

ConsoleLayer ──sends via──→ mpsc::Sender<LogEntry> (non-blocking try_send)
                                    │
                                    ▼
                           ConsoleActor (tokio task, owns all mutable state)
                              ├── history: VecDeque<LogEntry>
                              ├── seq_counter: u64
                              ├── broadcast::Sender<LogEntry>
                              └── I/O sinks (stdout, file, socket)

LogHandle ──requests via──→ mpsc::Sender<HistoryRequest> → ConsoleActor
         ──owns──→ broadcast::Sender<LogEntry> (for subscribing new readers)

LogReader ──subscribes──→ broadcast::Receiver<LogEntry>
         ──drains──→ VecDeque<LogEntry> (snapshot from actor via oneshot)

GrpcMetricsLayer ──carries──→ GrpcMetrics
GrpcMetricsService ──carries──→ GrpcMetrics

Registry
├── ConsoleLayer (always)
├── OpenTelemetryTracingBridge (otel feature, logs)
└── tracing_opentelemetry::layer (otel feature, traces)

MeterProvider
├── GrpcMetrics (operational)
├── SystemMetrics (observable gauges)
└── WorkloadMetrics (counters/histograms in services)
```

---

## State Transitions

### Telemetry Pipeline State

```
Uninitialized → Initializing → Active → ShuttingDown → Terminated
                     │
                     └──(on failure)──→ FallbackConsoleOnly
```

- **Uninitialized**: Before `run_server()` calls telemetry init
- **Initializing**: Parsing config, creating providers, registering instruments
- **Active**: All configured layers and exporters running
- **FallbackConsoleOnly**: OTel init failed, Console Layer only
- **ShuttingDown**: Flushing providers (graceful shutdown or pre-execv)
- **Terminated**: Providers dropped, no more telemetry
