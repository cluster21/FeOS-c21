//! Workload-level synchronous metric instruments for VMs, containers, and images.

use opentelemetry::metrics::{Counter, Histogram, Meter, UpDownCounter};

/// Synchronous metric instruments for workload operations.
///
/// All fields are `pub` — services call `.add()` / `.record()` directly.
#[derive(Clone)]
pub struct WorkloadMetrics {
    /// Currently active VMs.
    pub vm_active: UpDownCounter<i64>,
    /// Total VMs created.
    pub vm_created_total: Counter<u64>,
    /// VM boot duration in milliseconds.
    pub vm_boot_duration: Histogram<f64>,
    /// VM state transition count.
    pub vm_state_transitions: Counter<u64>,
    /// Currently active containers.
    pub container_active: UpDownCounter<i64>,
    /// Total containers created.
    pub container_created_total: Counter<u64>,
    /// Container start duration in milliseconds.
    pub container_start_duration: Histogram<f64>,
    /// Total image pulls.
    pub image_pulls_total: Counter<u64>,
    /// Image pull duration in milliseconds.
    pub image_pull_duration: Histogram<f64>,
    /// Total bytes pulled for images.
    pub image_pull_bytes: Counter<u64>,
}

impl WorkloadMetrics {
    /// Create all workload metric instruments from the given `Meter`.
    pub fn new(meter: &Meter) -> Self {
        Self {
            vm_active: meter
                .i64_up_down_counter("feos.vm.active")
                .with_description("Currently active VMs")
                .build(),
            vm_created_total: meter
                .u64_counter("feos.vm.created.total")
                .with_description("Total VMs created")
                .build(),
            vm_boot_duration: meter
                .f64_histogram("feos.vm.boot.duration")
                .with_unit("ms")
                .with_description("VM boot duration")
                .build(),
            vm_state_transitions: meter
                .u64_counter("feos.vm.state_transitions.total")
                .with_description("VM state transition events")
                .build(),
            container_active: meter
                .i64_up_down_counter("feos.container.active")
                .with_description("Currently active containers")
                .build(),
            container_created_total: meter
                .u64_counter("feos.container.created.total")
                .with_description("Total containers created")
                .build(),
            container_start_duration: meter
                .f64_histogram("feos.container.start.duration")
                .with_unit("ms")
                .with_description("Container start duration")
                .build(),
            image_pulls_total: meter
                .u64_counter("feos.image.pulls.total")
                .with_description("Total image pulls")
                .build(),
            image_pull_duration: meter
                .f64_histogram("feos.image.pull.duration")
                .with_unit("ms")
                .with_description("Image pull duration")
                .build(),
            image_pull_bytes: meter
                .u64_counter("feos.image.pull.bytes")
                .with_unit("By")
                .with_description("Total bytes pulled for images")
                .build(),
        }
    }
}
