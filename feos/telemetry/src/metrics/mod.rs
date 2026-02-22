//! Telemetry metrics catalog — system, workload, gRPC, and pipeline diagnostics.

pub mod system;
pub mod workload;

pub use crate::middleware::grpc_metrics::GrpcMetrics;

use opentelemetry::metrics::{Counter, Meter};
use system::SystemMetrics;
use workload::WorkloadMetrics;

/// Self-diagnostic metrics for the telemetry pipeline.
#[derive(Clone)]
pub struct PipelineMetrics {
    /// Counts export failures across all exporters.
    pub export_errors: Counter<u64>,
    /// Counts events dropped due to channel backpressure in ConsoleLayer.
    pub events_dropped: Counter<u64>,
}

impl PipelineMetrics {
    /// Create new pipeline health metric instruments from the given `Meter`.
    pub fn new(meter: &Meter) -> Self {
        let export_errors = meter
            .u64_counter("feos.telemetry.export.errors")
            .with_description("Telemetry export failures")
            .build();

        let events_dropped = meter
            .u64_counter("feos.telemetry.events.dropped")
            .with_description("Events dropped due to channel backpressure")
            .build();

        Self {
            export_errors,
            events_dropped,
        }
    }
}

/// Owns all metric instrument handles and keeps observable gauges alive.
pub struct MetricsCatalog {
    /// System-level observable gauges (must stay alive for callbacks).
    pub system: SystemMetrics,
    /// Workload synchronous instruments (cloned to services).
    pub workload: WorkloadMetrics,
    /// gRPC middleware instruments (used by Tower middleware).
    pub grpc: GrpcMetrics,
    /// Self-diagnostic pipeline metrics.
    pub pipeline: PipelineMetrics,
}

impl MetricsCatalog {
    /// Create the full metrics catalog from a `Meter`.
    pub fn new(meter: &Meter) -> Self {
        Self {
            system: SystemMetrics::new(meter),
            workload: WorkloadMetrics::new(meter),
            grpc: GrpcMetrics::new(meter),
            pipeline: PipelineMetrics::new(meter),
        }
    }
}
