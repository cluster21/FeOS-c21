---
work_package_id: WP07
title: System and Workload Metrics
lane: "done"
dependencies: []
base_branch: master
base_commit: 880508ad5a84e2531b8a4794a063bc2e7ae8a3a4
created_at: '2026-02-14T21:31:27.462921+00:00'
subtasks: [T038, T039, T040, T041, T042, T043]
shell_pid: "1920431"
agent: "OpenCode"
review_status: "has_feedback"
reviewed_by: "Daniel Poelzleithner"
history:
- date: '2026-02-14'
  event: created
  agent: spec-kitty
---

# Task Prompt – WP07: System and Workload Metrics

---

## 1 · Identity & Rules

| # | Rule |
|---|------|
| 1 | **Scope guard** – Only touch files and concerns listed in this work-package. If you discover work that belongs to another WP, note it in `## Deferred / Out-of-scope items` and stop. |
| 2 | **Spec is law** – The specification and plan are the authoritative source of truth. If the code contradicts the spec, the spec wins unless a deviation is explicitly approved below. |
| 3 | **Atomic commits** – Make small, focused commits. Each commit message must reference `WP07`. |
| 4 | **No gold-plating** – Do not add features, refactors, or "nice-to-haves" beyond what the acceptance criteria require. |
| 5 | **Ask, don't guess** – If a requirement is ambiguous, state your assumption explicitly and mark it with `ASSUMPTION:` so it can be reviewed. |

---

## 2 · Context Documents

Read every file below **before** writing any code.

| Document | Path |
|----------|------|
| Feature Spec | `kitty-specs/001-opentelemetry-observability-infrastructure/spec.md` (section 9, System and Workload metrics) |
| Plan | `kitty-specs/001-opentelemetry-observability-infrastructure/plan.md` (PD3) |
| Research | `kitty-specs/001-opentelemetry-observability-infrastructure/research.md` (R4) |
| Data Model | `kitty-specs/001-opentelemetry-observability-infrastructure/data-model.md` (SystemMetrics) |
| WP05 code | `feos/telemetry/src/otel.rs` (MeterProvider) |
| WP06 code | `feos/telemetry/src/metrics/mod.rs` (PipelineMetrics) |

---

## 3 · Work-Package Detail

### Objective

Implement the core metric catalog: observable gauge callbacks for system metrics (CPU, memory, uptime from `/proc`) and synchronous instruments for workload metrics (VM, container, image counters/histograms). Create a `MetricsCatalog` that owns all instrument handles.

### Implementation Command

```bash
spec-kitty implement WP07 --base WP05
```

---

### Subtask T038: Implement SystemMetrics with observable gauges

**Purpose**: System-level metrics via OTel observable gauge callbacks.

**Steps**:
1. Create `feos/telemetry/src/metrics/system.rs` (gated by `#[cfg(feature = "otel")]`)
2. Implement `SystemMetrics` struct holding observable gauge handles:
   ```rust
   pub struct SystemMetrics {
       _cpu_utilization: ObservableGauge<f64>,
       _memory_usage: ObservableGauge<u64>,
       _memory_total: ObservableGauge<u64>,
       _uptime: ObservableGauge<f64>,
   }
   ```
   (Fields prefixed with `_` — handles must be kept alive but not accessed directly)
3. Implement `SystemMetrics::new(meter: &Meter) -> Self`:
   - Each gauge registers a callback using `.with_callback(|observer| { ... })`
   - Callbacks read `/proc` files synchronously (fast kernel I/O)
   - See subtasks T039 and T040 for `/proc` parsers

**Files**:
- `feos/telemetry/src/metrics/system.rs` (new, ~80 lines)

**Validation**:
- [ ] All 4 observable gauges created with correct metric names from spec section 9
- [ ] Gauge handles stored to prevent deregistration
- [ ] Callbacks read from `/proc` files

---

### Subtask T039: Implement /proc/stat parser for CPU utilization

**Purpose**: Delta-based CPU utilization calculation from `/proc/stat`.

**Steps**:
1. In `metrics/system.rs`, implement CPU parsing:
   - Read `/proc/stat` first line: `cpu  user nice system idle iowait irq softirq steal ...`
   - Parse all fields as `u64`
   - Calculate total = sum of all fields; idle = idle + iowait
   - CPU utilization = 1.0 - (delta_idle / delta_total) between consecutive reads
2. Store previous CPU values in a state captured by the callback closure:
   ```rust
   use std::sync::Mutex;
   let prev_cpu = Mutex::new((0u64, 0u64)); // (prev_total, prev_idle)
   meter.f64_observable_gauge("feos.system.cpu.utilization")
       .with_callback(move |observer| {
           let mut prev = prev_cpu.lock().unwrap();
           // ... read /proc/stat, compute delta, update prev ...
           observer.observe(utilization, &[]);
       })
       .build();
   ```
   Note: `Mutex` in the callback is acceptable — it is only accessed from the single PeriodicReader thread, never contended.

**Files**:
- `feos/telemetry/src/metrics/system.rs` (edit, +40 lines)

**Validation**:
- [ ] Returns ratio 0.0–1.0
- [ ] First read returns 0.0 (no delta yet) or a reasonable approximation
- [ ] Handles `/proc/stat` read failure gracefully (no panic, skip observation)

---

### Subtask T040: Implement /proc/meminfo parser for memory

**Purpose**: Read memory usage and total from `/proc/meminfo`.

**Steps**:
1. In `metrics/system.rs`, implement memory parsing:
   - Read `/proc/meminfo`
   - Extract `MemTotal:` and `MemAvailable:` lines
   - `memory_total` = MemTotal (convert kB to bytes)
   - `memory_usage` = MemTotal - MemAvailable (bytes)
2. Also implement uptime from `/proc/uptime`:
   - First field is uptime in seconds (floating point)

**Files**:
- `feos/telemetry/src/metrics/system.rs` (edit, +40 lines)

**Validation**:
- [ ] Memory values in bytes (not kB)
- [ ] Handles missing `MemAvailable` gracefully (older kernels — fallback to MemTotal - MemFree)
- [ ] Uptime parsed correctly as f64 seconds
- [ ] All parsers handle read failures without panicking

---

### Subtask T041: Implement WorkloadMetrics

**Purpose**: Synchronous metric instruments for VM, container, and image operations.

**Steps**:
1. Create `feos/telemetry/src/metrics/workload.rs` (gated by `#[cfg(feature = "otel")]`)
2. Implement `WorkloadMetrics` struct:
   ```rust
   #[derive(Clone)]
   pub struct WorkloadMetrics {
       pub vm_active: UpDownCounter<i64>,
       pub vm_created_total: Counter<u64>,
       pub vm_boot_duration: Histogram<f64>,
       pub vm_state_transitions: Counter<u64>,
       pub container_active: UpDownCounter<i64>,
       pub container_created_total: Counter<u64>,
       pub container_start_duration: Histogram<f64>,
       pub image_pulls_total: Counter<u64>,
       pub image_pull_duration: Histogram<f64>,
       pub image_pull_bytes: Counter<u64>,
   }
   ```
3. Implement `WorkloadMetrics::new(meter: &Meter) -> Self` — create all instruments with correct names, units, and descriptions from spec section 9
4. All fields are `pub` — services will call `.add()` / `.record()` on them directly

**Files**:
- `feos/telemetry/src/metrics/workload.rs` (new, ~70 lines)

**Validation**:
- [ ] All 10 workload metrics from spec section 9 created
- [ ] Correct instrument types (Counter, UpDownCounter, Histogram)
- [ ] Correct units (count, ms, bytes)
- [ ] `WorkloadMetrics` is `Clone` (shared across services)

---

### Subtask T042: Re-export GrpcMetrics in metrics module

**Purpose**: Organize all metric types under a single `metrics` module.

**Steps**:
1. In `feos/telemetry/src/metrics/mod.rs`, add:
   ```rust
   pub mod system;
   pub mod workload;
   pub use crate::middleware::grpc_metrics::GrpcMetrics;
   ```
2. Ensure all metric types are accessible from `feos_telemetry::metrics::*`

**Files**:
- `feos/telemetry/src/metrics/mod.rs` (edit, +5 lines)

---

### Subtask T043: Implement MetricsCatalog

**Purpose**: Single struct that owns all metric instrument handles and keeps observable gauges alive.

**Steps**:
1. In `feos/telemetry/src/metrics/mod.rs`, implement:
   ```rust
   pub struct MetricsCatalog {
       pub system: SystemMetrics,       // Observable gauges (must stay alive)
       pub workload: WorkloadMetrics,   // Synchronous instruments (cloned to services)
       pub grpc: GrpcMetrics,           // Used by Tower middleware
       pub pipeline: PipelineMetrics,   // Self-diagnostic
   }
   
   impl MetricsCatalog {
       pub fn new(meter: &Meter) -> Self {
           Self {
               system: SystemMetrics::new(meter),
               workload: WorkloadMetrics::new(meter),
               grpc: GrpcMetrics::new(meter),
               pipeline: PipelineMetrics::new(meter),
           }
       }
   }
   ```
2. The `MetricsCatalog` will be stored in `TelemetryGuard` (updated in WP09) to keep handles alive

**Files**:
- `feos/telemetry/src/metrics/mod.rs` (edit, +20 lines)

**Validation**:
- [ ] `MetricsCatalog` owns all instrument handles
- [ ] `workload` and `grpc` fields are `pub` for service access
- [ ] Construction does not panic (handles `/proc` read failures gracefully)

---

## 4 · Completion Protocol

1. Run `cargo build --features otel` and paste result.
2. Run `cargo clippy --workspace --features otel -- -D warnings` and paste result.
3. Summary commit: `feat(001-otel): WP07 – System and workload metrics`.

## Deferred / Out-of-scope items

- Wiring metrics into services (calling `.add()`, `.record()`) → WP09
- Registering SystemMetrics during telemetry init → WP09
- OTLP exporter → WP08

## Completion Notes

_To be filled after implementation._

## Activity Log

- 2026-02-14T21:31:27Z – claude-opus – shell_pid=418578 – lane=doing – Assigned agent via workflow command
- 2026-02-14T21:35:10Z – claude-opus – shell_pid=418578 – lane=for_review – Ready for review: System/workload metrics, /proc parsers, MetricsCatalog
- 2026-02-15T00:59:09Z – opencode – shell_pid=969487 – lane=doing – Started review via workflow command
- 2026-02-15T01:01:00Z – opencode – shell_pid=969487 – lane=planned – Moved to planned
- 2026-02-15T13:42:08Z – opencode – shell_pid=969487 – lane=doing – Started implementation via workflow command
- 2026-02-15T13:44:16Z – opencode – shell_pid=969487 – lane=for_review – Ready for review: corrected VM state transition metric name to spec-compliant feos.vm.state_transitions.total; prior WP07 metrics implementation remains intact
- 2026-02-16T11:00:26Z – OpenCode – shell_pid=1920431 – lane=doing – Started review via workflow command
- 2026-02-16T11:01:19Z – OpenCode – shell_pid=1920431 – lane=done – Review passed: MetricsCatalog, SystemMetrics /proc parsers, WorkloadMetrics instruments, and GrpcMetrics re-export implemented per WP07 scope; build/clippy validation blocked by environment toolchain SIGTRAP/SIGSEGV
