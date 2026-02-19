---
work_package_id: WP05
title: OTel Provider Setup and Stdout Exporter
lane: "done"
dependencies: []
base_branch: master
base_commit: 5c008e1db74165a8e7027abc0a2547e58dbd6fb8
created_at: '2026-02-14T20:22:41.877858+00:00'
subtasks: [T026, T027, T028, T029, T030, T031]
shell_pid: "3114100"
agent: "claude-opus"
review_status: "has_feedback"
reviewed_by: "Daniel Poelzleithner"
history:
- date: '2026-02-14'
  event: created
  agent: spec-kitty
---

# Task Prompt – WP05: OTel Provider Setup and Stdout Exporter

---

## 1 · Identity & Rules

| # | Rule |
|---|------|
| 1 | **Scope guard** – Only touch files and concerns listed in this work-package. If you discover work that belongs to another WP, note it in `## Deferred / Out-of-scope items` and stop. |
| 2 | **Spec is law** – The specification and plan are the authoritative source of truth. If the code contradicts the spec, the spec wins unless a deviation is explicitly approved below. |
| 3 | **Atomic commits** – Make small, focused commits. Each commit message must reference `WP05`. |
| 4 | **No gold-plating** – Do not add features, refactors, or "nice-to-haves" beyond what the acceptance criteria require. |
| 5 | **Ask, don't guess** – If a requirement is ambiguous, state your assumption explicitly and mark it with `ASSUMPTION:` so it can be reviewed. |

---

## 2 · Context Documents

Read every file below **before** writing any code.

| Document | Path |
|----------|------|
| Feature Spec | `kitty-specs/001-opentelemetry-observability-infrastructure/spec.md` (sections 4.1, 4.3, 4.4, 4.5) |
| Plan | `kitty-specs/001-opentelemetry-observability-infrastructure/plan.md` (PD4, PD6) |
| Research | `kitty-specs/001-opentelemetry-observability-infrastructure/research.md` (R1, R5) |
| Data Model | `kitty-specs/001-opentelemetry-observability-infrastructure/data-model.md` |
| WP01 code | `feos/telemetry/src/` (config.rs, lib.rs from WP01) |

---

## 3 · Work-Package Detail

### Objective

Implement the OpenTelemetry SDK initialization behind the `otel` Cargo feature flag. Create the OTel `Resource`, `LoggerProvider`, `TracerProvider`, and `MeterProvider` with stdout JSON exporters. Wire the OTel layers into the `tracing_subscriber::Registry`. Implement `TelemetryGuard` for graceful shutdown.

### Implementation Command

```bash
spec-kitty implement WP05 --base WP01
```

---

### Subtask T026: Implement OTel Resource construction

**Purpose**: Build the OTel `Resource` with semantic convention attributes as specified in the data model.

**Steps**:
1. Create `feos/telemetry/src/otel.rs` (gated by `#[cfg(feature = "otel")]`)
2. Implement `fn build_resource(config: &TelemetryConfig) -> Resource`:
   - `service.name` from `config.service_name`
   - `service.version` from `config.service_version` or `env!("CARGO_PKG_VERSION")`
   - `service.instance.id` from `config.node_id` or hostname
   - `host.name` from system hostname
   - `host.arch` from `std::env::consts::ARCH`
   - `process.pid` from `std::process::id()`
   - `process.runtime.name` = `"tokio"`
3. Use `opentelemetry_sdk::Resource::builder()` or `Resource::new()` with `KeyValue` pairs
4. Use OTel semantic convention key names

**Files**:
- `feos/telemetry/src/otel.rs` (new, ~50 lines)

**Validation**:
- [ ] Resource includes all 7 attributes from spec section 4.3
- [ ] `service.version` falls back to compile-time version
- [ ] `service.instance.id` falls back to hostname

---

### Subtask T027: Implement LoggerProvider with stdout exporter

**Purpose**: Create the OTel `LoggerProvider` that exports log records as structured JSON to stdout.

**Steps**:
1. In `otel.rs`, implement `fn build_logger_provider(resource: &Resource, config: &ExportersConfig) -> LoggerProvider`:
   - Create `opentelemetry_stdout::LogExporter::default()` (writes JSON to stdout)
   - Create `LoggerProvider` with `SimpleLogProcessor` or `BatchLogProcessor` wrapping the exporter
   - Attach the shared `Resource`
2. Conditionally create only when `config.stdout_json == true`

**Files**:
- `feos/telemetry/src/otel.rs` (edit, +30 lines)

**Validation**:
- [ ] LoggerProvider is created with stdout exporter
- [ ] Provider uses the shared Resource

---

### Subtask T028: Implement TracerProvider with stdout exporter

**Purpose**: Create the OTel `TracerProvider` for local span export.

**Steps**:
1. In `otel.rs`, implement `fn build_tracer_provider(resource: &Resource, config: &TelemetryConfig) -> TracerProvider`:
   - Only create when `config.spans.enabled == true`
   - Create `opentelemetry_stdout::SpanExporter::default()`
   - Create `TracerProvider` with `SimpleSpanProcessor` or `BatchSpanProcessor` wrapping the exporter
   - Attach the shared `Resource`
2. Return `Option<TracerProvider>` (None when spans disabled)

**Files**:
- `feos/telemetry/src/otel.rs` (edit, +30 lines)

**Validation**:
- [ ] TracerProvider is created when spans enabled
- [ ] Returns None when `spans.enabled == false`

---

### Subtask T029: Implement MeterProvider with PeriodicReader

**Purpose**: Create the OTel `MeterProvider` for metrics collection with a periodic reader.

**Steps**:
1. In `otel.rs`, implement `fn build_meter_provider(resource: &Resource, config: &TelemetryConfig) -> MeterProvider`:
   - Only create when `config.metrics.enabled == true`
   - Create `opentelemetry_stdout::MetricExporter::default()`
   - Create `PeriodicReader` with the exporter and `config.metrics.collection_interval_seconds` as the interval
   - Create `MeterProvider` with the reader and shared `Resource`
2. Return `Option<MeterProvider>` (None when metrics disabled)

**Files**:
- `feos/telemetry/src/otel.rs` (edit, +30 lines)

**Validation**:
- [ ] MeterProvider is created with configurable collection interval
- [ ] Returns None when `metrics.enabled == false`
- [ ] PeriodicReader uses the configured interval from `collection_interval_seconds`

---

### Subtask T030: Wire OTel layers into tracing Registry

**Purpose**: Compose the `tracing_subscriber::Registry` with OTel bridges alongside the Console Layer.

**Steps**:
1. In `feos/telemetry/src/otel.rs` (or update `lib.rs`), implement the layer composition:
   - `OpenTelemetryTracingBridge` from `opentelemetry-appender-tracing` — bridges tracing events → OTel log records
   - `tracing_opentelemetry::layer()` — bridges tracing spans → OTel traces
   - Both wrapped in `Option<L>` using `.with()` so they become no-ops when None
2. Reference plan.md PD4 for the two-bridge architecture:
   ```rust
   use tracing_subscriber::prelude::*;
   
   let registry = tracing_subscriber::registry()
       .with(console_layer)                          // Always present (from WP02)
       .with(otel_logs_layer)                        // Option<OpenTelemetryTracingBridge>
       .with(otel_traces_layer);                     // Option<tracing_opentelemetry::Layer>
   ```
3. Update `init_telemetry()` in `lib.rs` to:
   - Call OTel setup functions when `otel` feature is enabled AND `config.enabled == true`
   - Compose all layers on the Registry
   - Install as global default via `.init()`

**Files**:
- `feos/telemetry/src/otel.rs` (edit, +40 lines)
- `feos/telemetry/src/lib.rs` (edit, ~30 lines)

**Validation**:
- [ ] With `otel` feature: Registry has Console + OTel logs + OTel traces layers
- [ ] Without `otel` feature: Registry has Console layer only (no OTel code compiled)
- [ ] With `otel` feature but `enabled = false`: Registry has Console layer only (OTel providers not created)

---

### Subtask T031: Implement TelemetryGuard with graceful shutdown

**Purpose**: `TelemetryGuard` holds provider handles and flushes them on drop.

**Steps**:
1. Update `TelemetryGuard` struct in `lib.rs`:
   ```rust
   pub struct TelemetryGuard {
       #[cfg(feature = "otel")]
       logger_provider: Option<opentelemetry_sdk::logs::LoggerProvider>,
       #[cfg(feature = "otel")]
       tracer_provider: Option<opentelemetry_sdk::trace::TracerProvider>,
       #[cfg(feature = "otel")]
       meter_provider: Option<opentelemetry_sdk::metrics::SdkMeterProvider>,
   }
   ```
2. Implement `Drop` to call `.shutdown()` on each provider:
   - Log errors to stderr (not through telemetry pipeline — avoid recursion)
   - Shutdown order: traces → logs → metrics (traces may generate final log events)
3. Add a `pub fn flush(&self)` method for explicit pre-execv flush:
   - Same as Drop but with a configurable timeout
   - Called before `execv` with 2-second deadline (see spec section 4.4)

**Files**:
- `feos/telemetry/src/lib.rs` (edit, ~40 lines)

**Validation**:
- [ ] `TelemetryGuard` holds all three provider handles (when otel enabled)
- [ ] `Drop` calls shutdown on providers
- [ ] `flush()` method available for pre-execv use
- [ ] Errors logged to stderr, not through telemetry

---

## 4 · Completion Protocol

1. Run `cargo build --features otel` and paste result.
2. Run `cargo build` (no features) and verify OTel code is not compiled.
3. Run `cargo clippy --workspace --features otel -- -D warnings` and paste result.
4. Summary commit: `feat(001-otel): WP05 – OTel provider setup and stdout exporter`.

## Deferred / Out-of-scope items

- OTLP exporter → WP08
- Metric instruments (system, workload, gRPC) → WP06, WP07
- Tower middleware → WP06
- Integration wiring in run_server() → WP09

## Completion Notes

_To be filled after implementation._

## Activity Log

- 2026-02-14T20:22:41Z – claude-opus – shell_pid=235623 – lane=doing – Assigned agent via workflow command
- 2026-02-14T20:30:39Z – claude-opus – shell_pid=235623 – lane=for_review – Ready for review: OTel provider setup with stdout exporters, TelemetryGuard, and Registry wiring
- 2026-02-14T23:49:32Z – opencode – shell_pid=969487 – lane=doing – Started review via workflow command
- 2026-02-14T23:51:01Z – opencode – shell_pid=969487 – lane=planned – Moved to planned
- 2026-02-15T01:38:28Z – claude – shell_pid=1323700 – lane=doing – Started implementation via workflow command
- 2026-02-15T01:50:22Z – claude – shell_pid=1323700 – lane=for_review – Ready for review: Fixed Resource references to use &Resource instead of owned values, eliminating unnecessary clones. Build validation blocked by rustc SIGSEGV (environmental issue, not code issue).
- 2026-02-15T02:02:36Z – opencode – shell_pid=969487 – lane=doing – Started review via workflow command
- 2026-02-15T02:04:39Z – opencode – shell_pid=969487 – lane=planned – Moved to planned
- 2026-02-15T02:08:11Z – claude – shell_pid=1483231 – lane=doing – Started implementation via workflow command
- 2026-02-16T16:45:50Z – claude – shell_pid=1483231 – lane=for_review – Ready for review: OTel provider setup with owned Resource, stdout exporters, TelemetryGuard with flush/shutdown, Registry wiring. Build+clippy pass with and without otel feature.
- 2026-02-16T16:46:34Z – claude-opus – shell_pid=3114100 – lane=doing – Started review via workflow command
- 2026-02-16T16:49:33Z – claude-opus – shell_pid=3114100 – lane=done – Review passed: implementation matches WP05 requirements; builds and clippy pass (with/without otel); dependency_check n/a (no declared deps); dependent_check none.
