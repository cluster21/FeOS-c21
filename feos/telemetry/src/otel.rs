//! OpenTelemetry provider setup — feature-gated behind `otel`.

use crate::config::{ExportersConfig, TelemetryConfig};
use opentelemetry::KeyValue;
use opentelemetry_sdk::logs::SdkLoggerProvider;
use opentelemetry_sdk::metrics::SdkMeterProvider;
use opentelemetry_sdk::trace::SdkTracerProvider;
use opentelemetry_sdk::Resource;
use std::time::Duration;

/// Build the OTel `Resource` with semantic convention attributes.
pub fn build_resource(config: &TelemetryConfig) -> Resource {
    let service_version = config
        .service_version
        .clone()
        .unwrap_or_else(|| env!("CARGO_PKG_VERSION").to_string());

    let node_id = if config.node_id.is_empty() {
        hostname()
    } else {
        config.node_id.clone()
    };

    Resource::builder()
        .with_attributes([
            KeyValue::new("service.name", config.service_name.clone()),
            KeyValue::new("service.version", service_version),
            KeyValue::new("service.instance.id", node_id),
            KeyValue::new("host.name", hostname()),
            KeyValue::new("host.arch", std::env::consts::ARCH),
            KeyValue::new("process.pid", i64::from(std::process::id() as i32)),
            KeyValue::new("process.runtime.name", "tokio"),
        ])
        .build()
}

/// Build a `LoggerProvider` with stdout and/or OTLP exporters.
///
/// Returns `None` if no exporters are configured.
pub fn build_logger_provider(
    resource: Resource,
    config: &TelemetryConfig,
) -> Option<SdkLoggerProvider> {
    let has_stdout = config.exporters.stdout_json;
    let has_otlp = otlp_enabled(&config.exporters);

    if !has_stdout && !has_otlp {
        return None;
    }

    let mut builder = SdkLoggerProvider::builder().with_resource(resource);

    if has_stdout {
        let exporter = opentelemetry_stdout::LogExporter::default();
        builder = builder.with_simple_exporter(exporter);
    }

    #[cfg(feature = "otlp")]
    if has_otlp {
        match build_otlp_log_exporter(&config.exporters) {
            Ok(exporter) => builder = builder.with_simple_exporter(exporter),
            Err(e) => eprintln!("[TELEMETRY] Failed to create OTLP log exporter: {e}"),
        }
    }

    Some(builder.build())
}

/// Build a `TracerProvider` with stdout and/or OTLP exporters.
///
/// Returns `None` if spans are disabled or no exporters are configured.
pub fn build_tracer_provider(
    resource: Resource,
    config: &TelemetryConfig,
) -> Option<SdkTracerProvider> {
    if !config.spans.enabled {
        return None;
    }

    let has_stdout = config.exporters.stdout_json;
    let has_otlp = otlp_enabled(&config.exporters);

    if !has_stdout && !has_otlp {
        return None;
    }

    let mut builder = SdkTracerProvider::builder().with_resource(resource);

    if has_stdout {
        let exporter = opentelemetry_stdout::SpanExporter::default();
        builder = builder.with_simple_exporter(exporter);
    }

    #[cfg(feature = "otlp")]
    if has_otlp {
        match build_otlp_span_exporter(&config.exporters) {
            Ok(exporter) => builder = builder.with_simple_exporter(exporter),
            Err(e) => eprintln!("[TELEMETRY] Failed to create OTLP span exporter: {e}"),
        }
    }

    Some(builder.build())
}

/// Build a `SdkMeterProvider` with stdout and/or OTLP exporters.
///
/// Returns `None` if metrics are disabled or no exporters are configured.
pub fn build_meter_provider(
    resource: Resource,
    config: &TelemetryConfig,
) -> Option<SdkMeterProvider> {
    if !config.metrics.enabled {
        return None;
    }

    let has_stdout = config.exporters.stdout_json;
    let has_otlp = otlp_enabled(&config.exporters);

    if !has_stdout && !has_otlp {
        return None;
    }

    let interval = Duration::from_secs(config.metrics.collection_interval_seconds);
    let mut builder = SdkMeterProvider::builder().with_resource(resource);

    if has_stdout {
        let exporter = opentelemetry_stdout::MetricExporter::default();
        let reader = opentelemetry_sdk::metrics::PeriodicReader::builder(exporter)
            .with_interval(interval)
            .build();
        builder = builder.with_reader(reader);
    }

    #[cfg(feature = "otlp")]
    if has_otlp {
        match build_otlp_metric_exporter(&config.exporters) {
            Ok(exporter) => {
                let reader = opentelemetry_sdk::metrics::PeriodicReader::builder(exporter)
                    .with_interval(interval)
                    .build();
                builder = builder.with_reader(reader);
            }
            Err(e) => eprintln!("[TELEMETRY] Failed to create OTLP metric exporter: {e}"),
        }
    }

    Some(builder.build())
}

/// Check if OTLP is enabled at runtime (requires `otlp` feature at compile time).
fn otlp_enabled(exporters: &ExportersConfig) -> bool {
    cfg!(feature = "otlp") && exporters.otlp_enabled
}

// ---------------------------------------------------------------------------
// OTLP exporter builders — only compiled with `otlp` feature
// ---------------------------------------------------------------------------

#[cfg(feature = "otlp")]
fn otlp_timeout(exporters: &ExportersConfig) -> Duration {
    Duration::from_secs(exporters.otlp_timeout_seconds)
}

#[cfg(feature = "otlp")]
fn otlp_headers(exporters: &ExportersConfig) -> std::collections::HashMap<String, String> {
    exporters
        .otlp_headers
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

#[cfg(feature = "otlp")]
fn build_otlp_log_exporter(
    exporters: &ExportersConfig,
) -> Result<opentelemetry_otlp::LogExporter, opentelemetry_otlp::ExporterBuildError> {
    use opentelemetry_otlp::WithExportConfig;
    use opentelemetry_otlp::WithHttpConfig;

    opentelemetry_otlp::LogExporter::builder()
        .with_http()
        .with_endpoint(&exporters.otlp_endpoint)
        .with_timeout(otlp_timeout(exporters))
        .with_headers(otlp_headers(exporters))
        .build()
}

#[cfg(feature = "otlp")]
fn build_otlp_span_exporter(
    exporters: &ExportersConfig,
) -> Result<opentelemetry_otlp::SpanExporter, opentelemetry_otlp::ExporterBuildError> {
    use opentelemetry_otlp::WithExportConfig;
    use opentelemetry_otlp::WithHttpConfig;

    opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .with_endpoint(&exporters.otlp_endpoint)
        .with_timeout(otlp_timeout(exporters))
        .with_headers(otlp_headers(exporters))
        .build()
}

#[cfg(feature = "otlp")]
fn build_otlp_metric_exporter(
    exporters: &ExportersConfig,
) -> Result<opentelemetry_otlp::MetricExporter, opentelemetry_otlp::ExporterBuildError> {
    use opentelemetry_otlp::WithExportConfig;
    use opentelemetry_otlp::WithHttpConfig;

    opentelemetry_otlp::MetricExporter::builder()
        .with_http()
        .with_endpoint(&exporters.otlp_endpoint)
        .with_timeout(otlp_timeout(exporters))
        .with_headers(otlp_headers(exporters))
        .build()
}

fn hostname() -> String {
    nix::unistd::gethostname()
        .ok()
        .and_then(|h| h.into_string().ok())
        .unwrap_or_else(|| "unknown".to_string())
}
