pub mod config;
pub mod console_layer;
pub mod log_handle;
#[cfg(feature = "otel")]
pub mod metrics;
#[cfg(feature = "otel")]
pub mod middleware;
#[cfg(feature = "otel")]
pub mod otel;

use config::TelemetryConfig;
use console_layer::ConsoleLayer;
use log_handle::LogHandle;
use tracing_subscriber::prelude::*;

/// Guard that holds telemetry provider handles. Dropping this guard triggers
/// graceful shutdown and flush of all telemetry providers.
pub struct TelemetryGuard {
    #[cfg(feature = "otel")]
    logger_provider: Option<opentelemetry_sdk::logs::SdkLoggerProvider>,
    #[cfg(feature = "otel")]
    tracer_provider: Option<opentelemetry_sdk::trace::SdkTracerProvider>,
    #[cfg(feature = "otel")]
    meter_provider: Option<opentelemetry_sdk::metrics::SdkMeterProvider>,
    /// Keeps observable gauge handles alive; also provides cloneable instrument handles.
    #[cfg(feature = "otel")]
    metrics_catalog: Option<metrics::MetricsCatalog>,
    // Prevent construction outside this module (and keep struct non-empty without otel)
    _private: (),
}

impl TelemetryGuard {
    /// Returns a reference to the `MetricsCatalog`, if OTel is enabled and configured.
    #[cfg(feature = "otel")]
    pub fn metrics_catalog(&self) -> Option<&metrics::MetricsCatalog> {
        self.metrics_catalog.as_ref()
    }

    #[cfg(feature = "otel")]
    fn flush_providers(
        tracer_provider: Option<&opentelemetry_sdk::trace::SdkTracerProvider>,
        logger_provider: Option<&opentelemetry_sdk::logs::SdkLoggerProvider>,
        meter_provider: Option<&opentelemetry_sdk::metrics::SdkMeterProvider>,
    ) {
        // Shutdown order: traces first (may generate final log events), then logs, then metrics
        if let Some(tp) = tracer_provider {
            if let Err(e) = tp.force_flush() {
                eprintln!("[TELEMETRY] TracerProvider flush error: {e}");
            }
        }
        if let Some(lp) = logger_provider {
            if let Err(e) = lp.force_flush() {
                eprintln!("[TELEMETRY] LoggerProvider flush error: {e}");
            }
        }
        if let Some(mp) = meter_provider {
            if let Err(e) = mp.force_flush() {
                eprintln!("[TELEMETRY] MeterProvider flush error: {e}");
            }
        }
    }

    #[cfg(feature = "otel")]
    fn flush_providers_owned(
        tracer_provider: Option<opentelemetry_sdk::trace::SdkTracerProvider>,
        logger_provider: Option<opentelemetry_sdk::logs::SdkLoggerProvider>,
        meter_provider: Option<opentelemetry_sdk::metrics::SdkMeterProvider>,
    ) {
        Self::flush_providers(
            tracer_provider.as_ref(),
            logger_provider.as_ref(),
            meter_provider.as_ref(),
        );
    }

    /// Explicitly flush all OTel providers with a timeout.
    ///
    /// Intended for use before `execv` to ensure telemetry data is exported.
    pub fn flush(&self) {
        #[cfg(feature = "otel")]
        {
            Self::flush_providers(
                self.tracer_provider.as_ref(),
                self.logger_provider.as_ref(),
                self.meter_provider.as_ref(),
            );
        }
    }

    /// Best-effort flush with a hard timeout.
    ///
    /// Returns `true` when flushing completed before timeout, otherwise `false`.
    pub fn flush_with_timeout(&self, timeout: std::time::Duration) -> bool {
        #[cfg(feature = "otel")]
        {
            let tracer_provider = self.tracer_provider.clone();
            let logger_provider = self.logger_provider.clone();
            let meter_provider = self.meter_provider.clone();

            let (tx, rx) = std::sync::mpsc::channel();

            let spawn_result = std::thread::Builder::new()
                .name("telemetry-flush".to_string())
                .spawn(move || {
                    Self::flush_providers_owned(tracer_provider, logger_provider, meter_provider);
                    let _ = tx.send(());
                });

            if let Err(e) = spawn_result {
                eprintln!("[TELEMETRY] Failed to spawn flush thread: {e}");
                Self::flush_providers_owned(
                    self.tracer_provider.clone(),
                    self.logger_provider.clone(),
                    self.meter_provider.clone(),
                );
                return true;
            }

            match rx.recv_timeout(timeout) {
                Ok(()) => true,
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => false,
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                    eprintln!("[TELEMETRY] Flush thread disconnected unexpectedly");
                    true
                }
            }
        }

        #[cfg(not(feature = "otel"))]
        {
            let _ = timeout;
            true
        }
    }
}

impl Drop for TelemetryGuard {
    fn drop(&mut self) {
        #[cfg(feature = "otel")]
        {
            // Shutdown order: traces → logs → metrics
            if let Some(ref tp) = self.tracer_provider {
                if let Err(e) = tp.shutdown() {
                    eprintln!("[TELEMETRY] TracerProvider shutdown error: {e}");
                }
            }
            if let Some(ref lp) = self.logger_provider {
                if let Err(e) = lp.shutdown() {
                    eprintln!("[TELEMETRY] LoggerProvider shutdown error: {e}");
                }
            }
            if let Some(ref mp) = self.meter_provider {
                if let Err(e) = mp.shutdown() {
                    eprintln!("[TELEMETRY] MeterProvider shutdown error: {e}");
                }
            }
        }
    }
}

/// Initialize the telemetry pipeline.
///
/// Creates the Console Layer with actor pattern background task, and optionally
/// sets up OTel providers (when the `otel` feature is enabled and
/// `config.enabled` is `true`). Installs as the global tracing subscriber.
///
/// Returns a `LogHandle` for gRPC streaming and a `TelemetryGuard` for
/// lifecycle management.
pub fn init_telemetry(config: &TelemetryConfig) -> (LogHandle, TelemetryGuard) {
    let (console_layer, log_handle) = ConsoleLayer::new(&config.logging);

    #[cfg(feature = "otel")]
    let (
        otel_logs_layer,
        otel_traces_layer,
        logger_provider,
        tracer_provider,
        meter_provider,
        metrics_catalog,
    ) = {
        if config.enabled {
            let resource = otel::build_resource(config);

            let lp = otel::build_logger_provider(resource.clone(), config);
            let tp = otel::build_tracer_provider(resource.clone(), config);
            let mp = otel::build_meter_provider(resource, config);

            // Build the OTel log bridge layer
            let logs_layer = lp.as_ref().map(|provider| {
                opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge::new(provider)
            });

            // Build the OTel traces layer
            let traces_layer =
                tp.as_ref()
                    .map(|provider: &opentelemetry_sdk::trace::SdkTracerProvider| {
                        use opentelemetry::trace::TracerProvider as _;
                        tracing_opentelemetry::layer().with_tracer(provider.tracer("feos"))
                    });

            // Build MetricsCatalog (system observable gauges + workload + grpc + pipeline instruments)
            let catalog = mp.as_ref().map(|meter_provider| {
                // Set the global meter provider so the meter is backed by our SDK provider
                opentelemetry::global::set_meter_provider(meter_provider.clone());
                let meter = opentelemetry::global::meter("feos");
                metrics::MetricsCatalog::new(&meter)
            });

            (logs_layer, traces_layer, lp, tp, mp, catalog)
        } else {
            (None, None, None, None, None, None)
        }
    };

    // Compose the registry with all layers.
    // Without `otel` feature, only the console layer is present.
    #[cfg(feature = "otel")]
    let subscriber = tracing_subscriber::registry()
        .with(console_layer)
        .with(otel_logs_layer)
        .with(otel_traces_layer);

    #[cfg(not(feature = "otel"))]
    let subscriber = tracing_subscriber::registry().with(console_layer);

    tracing::subscriber::set_global_default(subscriber)
        .expect("Failed to set global tracing subscriber");

    let guard = TelemetryGuard {
        #[cfg(feature = "otel")]
        logger_provider,
        #[cfg(feature = "otel")]
        tracer_provider,
        #[cfg(feature = "otel")]
        meter_provider,
        #[cfg(feature = "otel")]
        metrics_catalog,
        _private: (),
    };

    (log_handle, guard)
}
