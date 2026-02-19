use serde::Deserialize;
use std::collections::BTreeMap;
use std::path::PathBuf;

/// Top-level telemetry configuration parsed from TOML.
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct TelemetryConfig {
    /// Master switch for OTel providers (requires `otel` feature at compile time).
    pub enabled: bool,
    /// OTel `service.name` resource attribute.
    pub service_name: String,
    /// OTel `service.version` resource attribute. Auto-detected if omitted.
    pub service_version: Option<String>,
    /// OTel `service.instance.id` resource attribute. Defaults to hostname.
    pub node_id: String,
    /// Logging subsection.
    pub logging: LoggingConfig,
    /// Metrics subsection.
    pub metrics: MetricsConfig,
    /// Spans subsection.
    pub spans: SpansConfig,
    /// Exporters subsection.
    pub exporters: ExportersConfig,
}

impl Default for TelemetryConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            service_name: "feos".to_string(),
            service_version: None,
            node_id: String::new(),
            logging: LoggingConfig::default(),
            metrics: MetricsConfig::default(),
            spans: SpansConfig::default(),
            exporters: ExportersConfig::default(),
        }
    }
}

impl TelemetryConfig {
    /// Parse a `TelemetryConfig` from a TOML string.
    pub fn from_toml(toml_str: &str) -> Result<Self, toml::de::Error> {
        toml::from_str(toml_str)
    }
}

/// Logging configuration.
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct LoggingConfig {
    /// Minimum tracing level filter.
    pub level: String,
    /// Enable colored stdout output.
    pub console_output: bool,
    /// Output format: "pretty" (human-readable) or "json".
    pub console_format: OutputFormat,
    /// Optional file path for log output.
    pub console_file: Option<PathBuf>,
    /// Optional Unix socket path for external log shipper.
    pub console_socket: Option<PathBuf>,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            level: "info".to_string(),
            console_output: true,
            console_format: OutputFormat::Pretty,
            console_file: None,
            console_socket: None,
        }
    }
}

/// Metrics configuration.
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct MetricsConfig {
    /// Enable metrics collection.
    pub enabled: bool,
    /// OTel PeriodicReader collection interval in seconds.
    pub collection_interval_seconds: u64,
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            collection_interval_seconds: 15,
        }
    }
}

/// Spans configuration.
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct SpansConfig {
    /// Enable local span recording.
    pub enabled: bool,
}

impl Default for SpansConfig {
    fn default() -> Self {
        Self { enabled: true }
    }
}

/// Exporters configuration.
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct ExportersConfig {
    /// Enable structured JSON stdout exporter.
    pub stdout_json: bool,
    /// Enable OTLP exporter (requires `otlp` Cargo feature).
    pub otlp_enabled: bool,
    /// OTLP collector endpoint.
    pub otlp_endpoint: String,
    /// OTLP transport protocol.
    pub otlp_protocol: OtlpProtocol,
    /// OTLP export timeout in seconds.
    pub otlp_timeout_seconds: u64,
    /// Optional OTLP headers for authentication (e.g. `{"Authorization": "Bearer ..."}`).
    pub otlp_headers: BTreeMap<String, String>,
}

impl Default for ExportersConfig {
    fn default() -> Self {
        Self {
            stdout_json: true,
            otlp_enabled: false,
            otlp_endpoint: "http://localhost:4318".to_string(),
            otlp_protocol: OtlpProtocol::Http,
            otlp_timeout_seconds: 10,
            otlp_headers: BTreeMap::new(),
        }
    }
}

/// Console output format.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OutputFormat {
    /// Human-readable colored output.
    Pretty,
    /// Structured JSON, one object per line.
    Json,
}

/// OTLP transport protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OtlpProtocol {
    /// OTLP over gRPC.
    Grpc,
    /// OTLP over HTTP/protobuf.
    Http,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_defaults() {
        let config = TelemetryConfig::default();
        assert!(config.enabled);
        assert_eq!(config.service_name, "feos");
        assert!(config.service_version.is_none());
        assert!(config.logging.console_output);
        assert_eq!(config.logging.level, "info");
        assert!(matches!(
            config.logging.console_format,
            OutputFormat::Pretty
        ));
        assert!(config.metrics.enabled);
        assert_eq!(config.metrics.collection_interval_seconds, 15);
        assert!(config.spans.enabled);
        assert!(config.exporters.stdout_json);
        assert!(!config.exporters.otlp_enabled);
        assert_eq!(config.exporters.otlp_endpoint, "http://localhost:4318");
        assert!(matches!(config.exporters.otlp_protocol, OtlpProtocol::Http));
        assert_eq!(config.exporters.otlp_timeout_seconds, 10);
        assert!(config.exporters.otlp_headers.is_empty());
    }

    #[test]
    fn test_empty_toml_uses_defaults() {
        let config: TelemetryConfig = toml::from_str("").unwrap();
        assert!(config.enabled);
        assert_eq!(config.service_name, "feos");
    }

    #[test]
    fn test_full_toml() {
        let toml_str = r#"
            enabled = false
            service_name = "test-feos"
            service_version = "1.0.0"
            node_id = "node-42"

            [logging]
            level = "debug"
            console_output = false
            console_format = "json"
            console_file = "/var/log/feos.log"
            console_socket = "/run/feos.sock"

            [metrics]
            enabled = false
            collection_interval_seconds = 30

            [spans]
            enabled = false

            [exporters]
            stdout_json = false
            otlp_enabled = true
            otlp_endpoint = "https://otel.example.com:4317"
            otlp_protocol = "http"
            otlp_timeout_seconds = 30
        "#;

        let config = TelemetryConfig::from_toml(toml_str).unwrap();
        assert!(!config.enabled);
        assert_eq!(config.service_name, "test-feos");
        assert_eq!(config.service_version.as_deref(), Some("1.0.0"));
        assert_eq!(config.node_id, "node-42");
        assert_eq!(config.logging.level, "debug");
        assert!(!config.logging.console_output);
        assert!(matches!(config.logging.console_format, OutputFormat::Json));
        assert_eq!(
            config.logging.console_file.as_deref(),
            Some(std::path::Path::new("/var/log/feos.log"))
        );
        assert_eq!(
            config.logging.console_socket.as_deref(),
            Some(std::path::Path::new("/run/feos.sock"))
        );
        assert!(!config.metrics.enabled);
        assert_eq!(config.metrics.collection_interval_seconds, 30);
        assert!(!config.spans.enabled);
        assert!(!config.exporters.stdout_json);
        assert!(config.exporters.otlp_enabled);
        assert_eq!(
            config.exporters.otlp_endpoint,
            "https://otel.example.com:4317"
        );
        assert!(matches!(config.exporters.otlp_protocol, OtlpProtocol::Http));
        assert_eq!(config.exporters.otlp_timeout_seconds, 30);
    }
}
