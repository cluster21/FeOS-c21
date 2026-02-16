---
work_package_id: WP06
title: Tower gRPC Metrics Middleware
lane: "done"
dependencies: []
base_branch: master
base_commit: c64ce0acf275708a96190cbd967f6e520759abf4
created_at: '2026-02-14T21:13:41.141182+00:00'
subtasks: [T032, T033, T034, T035, T036, T037]
shell_pid: "1920431"
agent: "OpenCode"
review_status: "has_feedback"
reviewed_by: "Daniel Poelzleithner"
history:
- date: '2026-02-14'
  event: created
  agent: spec-kitty
---

# Task Prompt – WP06: Tower gRPC Metrics Middleware

---

## 1 · Identity & Rules

| # | Rule |
|---|------|
| 1 | **Scope guard** – Only touch files and concerns listed in this work-package. If you discover work that belongs to another WP, note it in `## Deferred / Out-of-scope items` and stop. |
| 2 | **Spec is law** – The specification and plan are the authoritative source of truth. If the code contradicts the spec, the spec wins unless a deviation is explicitly approved below. |
| 3 | **Atomic commits** – Make small, focused commits. Each commit message must reference `WP06`. |
| 4 | **No gold-plating** – Do not add features, refactors, or "nice-to-haves" beyond what the acceptance criteria require. |
| 5 | **Ask, don't guess** – If a requirement is ambiguous, state your assumption explicitly and mark it with `ASSUMPTION:` so it can be reviewed. |

---

## 2 · Context Documents

Read every file below **before** writing any code.

| Document | Path |
|----------|------|
| Feature Spec | `kitty-specs/001-opentelemetry-observability-infrastructure/spec.md` (section 9, Operational Metrics) |
| Plan | `kitty-specs/001-opentelemetry-observability-infrastructure/plan.md` (PD2) |
| Research | `kitty-specs/001-opentelemetry-observability-infrastructure/research.md` (R3) |
| Data Model | `kitty-specs/001-opentelemetry-observability-infrastructure/data-model.md` (GrpcMetrics) |
| WP05 code | `feos/telemetry/src/otel.rs` (MeterProvider setup) |

---

## 3 · Work-Package Detail

### Objective

Implement `GrpcMetricsLayer` and `GrpcMetricsService` as a Tower middleware that automatically records gRPC request duration, total count, and active in-flight requests. Also add telemetry pipeline health metrics.

### Implementation Command

```bash
spec-kitty implement WP06 --base WP05
```

---

### Subtask T032: Implement GrpcMetrics instrument struct

**Purpose**: Create the pre-initialized OTel metric instruments for gRPC monitoring.

**Steps**:
1. Create `feos/telemetry/src/middleware/grpc_metrics.rs` (gated by `#[cfg(feature = "otel")]`)
2. Create `feos/telemetry/src/middleware/mod.rs` with `pub mod grpc_metrics;`
3. Implement `GrpcMetrics` struct:
   ```rust
   #[derive(Clone)]
   pub struct GrpcMetrics {
       request_duration: Histogram<f64>,
       requests_total: Counter<u64>,
       active_requests: UpDownCounter<i64>,
   }
   ```
4. Implement `GrpcMetrics::new(meter: &Meter) -> Self`:
   - `feos.grpc.request.duration` — Histogram with unit "ms"
   - `feos.grpc.requests.total` — Counter
   - `feos.grpc.active_requests` — UpDownCounter

**Files**:
- `feos/telemetry/src/middleware/mod.rs` (new, ~5 lines)
- `feos/telemetry/src/middleware/grpc_metrics.rs` (new, ~40 lines)

**Validation**:
- [ ] All 3 instruments created with correct names from spec section 9
- [ ] `GrpcMetrics` is `Clone` (shared across services)
- [ ] Instruments have correct units and descriptions

---

### Subtask T033: Implement GrpcMetricsLayer

**Purpose**: Tower `Layer` that wraps services with `GrpcMetricsService`.

**Steps**:
1. Implement `GrpcMetricsLayer` struct holding `GrpcMetrics`:
   ```rust
   #[derive(Clone)]
   pub struct GrpcMetricsLayer {
       metrics: GrpcMetrics,
   }
   
   impl GrpcMetricsLayer {
       pub fn new(metrics: GrpcMetrics) -> Self {
           Self { metrics }
       }
   }
   ```
2. Implement `tower::Layer<S>` for `GrpcMetricsLayer`:
   ```rust
   impl<S> Layer<S> for GrpcMetricsLayer {
       type Service = GrpcMetricsService<S>;
       fn layer(&self, inner: S) -> Self::Service {
           GrpcMetricsService {
               inner,
               metrics: self.metrics.clone(),
           }
       }
   }
   ```

**Files**:
- `feos/telemetry/src/middleware/grpc_metrics.rs` (edit, +20 lines)

**Validation**:
- [ ] Implements `tower::Layer<S>`
- [ ] `GrpcMetricsLayer` is `Clone`

---

### Subtask T034: Implement GrpcMetricsService

**Purpose**: Tower `Service` that measures request duration, counts, and active requests.

**Steps**:
1. Implement `GrpcMetricsService<S>` struct:
   ```rust
   pub struct GrpcMetricsService<S> {
       inner: S,
       metrics: GrpcMetrics,
   }
   ```
2. Implement `tower::Service<http::Request<B>>` for `GrpcMetricsService<S>`:
   - Extract service name and method from request URI path
   - Increment `active_requests` (+1) with `service` attribute
   - Record start time
   - Call inner service
   - On response: decrement `active_requests` (-1), record duration, increment `requests_total`
   - Attributes: `service`, `method`, `status_code` (from gRPC status)
3. Use `std::future::Future` wrapping or `Pin<Box<dyn Future>>` for the response future
4. Handle both success and error cases

**Files**:
- `feos/telemetry/src/middleware/grpc_metrics.rs` (edit, +60 lines)

**Validation**:
- [ ] Duration measured from request start to response completion
- [ ] `active_requests` incremented before call and decremented after (even on error)
- [ ] All three metrics recorded with correct attributes
- [ ] No panics on malformed URI paths

---

### Subtask T035: Implement extract_grpc_parts()

**Purpose**: Parse gRPC service and method names from the URI path.

**Steps**:
1. Implement helper function:
   ```rust
   fn extract_grpc_parts(uri_path: &str) -> (&str, &str) {
       // Input: "/package.ServiceName/MethodName"
       // Output: ("ServiceName", "MethodName")
       // Fallback: ("unknown", "unknown") for malformed paths
   }
   ```
2. Handle edge cases:
   - Missing leading slash
   - No method component
   - Package-qualified service names (strip package prefix)

**Files**:
- `feos/telemetry/src/middleware/grpc_metrics.rs` (edit, +20 lines)

**Validation**:
- [ ] Correctly parses `/feos.VmService/CreateVm` → `("VmService", "CreateVm")`
- [ ] Correctly parses `/VmService/CreateVm` → `("VmService", "CreateVm")`
- [ ] Returns ("unknown", "unknown") for malformed paths

---

### Subtask T036: Implement extract_grpc_status()

**Purpose**: Read gRPC status code from response headers.

**Steps**:
1. Implement helper function:
   ```rust
   fn extract_grpc_status(response: &http::Response<B>) -> &str {
       // Read "grpc-status" header
       // 0 = "OK", else numeric status
       // Missing header = "OK" (success responses often omit it)
   }
   ```
2. Map to string representation for metric attributes

**Files**:
- `feos/telemetry/src/middleware/grpc_metrics.rs` (edit, +15 lines)

**Validation**:
- [ ] Returns "0" (OK) when header missing
- [ ] Correctly reads numeric status from header
- [ ] Handles non-UTF8 header values gracefully

---

### Subtask T037: Add telemetry pipeline health metrics

**Purpose**: Implement self-diagnostic metrics for the telemetry pipeline itself.

**Steps**:
1. Create `feos/telemetry/src/metrics/mod.rs` (will be expanded in WP07)
2. Implement pipeline health counters:
   ```rust
   pub struct PipelineMetrics {
       pub export_errors: Counter<u64>,      // feos.telemetry.export.errors
       pub events_dropped: Counter<u64>,     // feos.telemetry.events.dropped
   }
   ```
3. `PipelineMetrics::new(meter: &Meter) -> Self`
4. The `events_dropped` counter is used by `ConsoleLayer` (from WP02) when `mpsc::try_send()` fails
5. The `export_errors` counter is updated by exporter error callbacks (if OTel SDK supports it) or manually on export failure

**Files**:
- `feos/telemetry/src/metrics/mod.rs` (new, ~30 lines)

**Validation**:
- [ ] Both counters created with correct metric names from spec section 6
- [ ] `PipelineMetrics` is accessible from `ConsoleLayer` and exporter code

---

## 4 · Completion Protocol

1. Run `cargo build --features otel` and paste result.
2. Run `cargo clippy --workspace --features otel -- -D warnings` and paste result.
3. Summary commit: `feat(001-otel): WP06 – Tower gRPC metrics middleware`.

## Deferred / Out-of-scope items

- Wiring middleware into `Server::builder()` → WP09
- System and workload metrics → WP07
- OTLP exporter → WP08

## Completion Notes

_To be filled after implementation._

## Activity Log

- 2026-02-14T21:13:41Z – claude-opus – shell_pid=323236 – lane=doing – Assigned agent via workflow command
- 2026-02-14T21:18:31Z – claude-opus – shell_pid=323236 – lane=for_review – Ready for review: Tower gRPC metrics middleware with GrpcMetrics/GrpcMetricsLayer/GrpcMetricsService, helper parsers, and PipelineMetrics
- 2026-02-14T23:55:32Z – opencode – shell_pid=969487 – lane=doing – Started review via workflow command
- 2026-02-14T23:57:50Z – opencode – shell_pid=969487 – lane=planned – Moved to planned
- 2026-02-15T13:07:59Z – claude-code – shell_pid=1865095 – lane=doing – Started implementation via workflow command
- 2026-02-15T23:02:24Z – claude-code – shell_pid=1865095 – lane=for_review – Ready for review: Fixed ReqBody/ResBody type separation for tonic compat, proper feature-gating of middleware module
- 2026-02-16T10:56:11Z – OpenCode – shell_pid=1920431 – lane=doing – Started review via workflow command
- 2026-02-16T10:57:50Z – OpenCode – shell_pid=1920431 – lane=planned – Moved to planned
- 2026-02-16T11:00:12Z – claude-opus – shell_pid=2170200 – lane=doing – Started implementation via workflow command
- 2026-02-16T11:11:41Z – claude-opus – shell_pid=2170200 – lane=for_review – Ready for review: Fixed tower clone-and-swap pattern - use std::mem::replace so poll_ready'd service handles the request. All tests pass, clippy clean.
- 2026-02-16T12:58:54Z – OpenCode – shell_pid=1920431 – lane=doing – Started review via workflow command
- 2026-02-16T13:01:53Z – OpenCode – shell_pid=1920431 – lane=planned – Moved to planned
- 2026-02-16T13:31:26Z – claude – shell_pid=2427344 – lane=doing – Started implementation via workflow command
- 2026-02-16T13:35:06Z – claude – shell_pid=2427344 – lane=for_review – Ready for review: All subtasks (T032-T037) implemented and verified. Build, clippy, and 16 unit tests pass clean. Tower clone-and-swap pattern correct, feature-gating on otel, proper OTel instrument naming.
- 2026-02-16T14:07:46Z – OpenCode – shell_pid=1920431 – lane=doing – Started review via workflow command
- 2026-02-16T14:09:13Z – OpenCode – shell_pid=1920431 – lane=planned – Moved to planned
- 2026-02-16T14:50:32Z – claude-code – shell_pid=2622319 – lane=doing – Started implementation via workflow command
- 2026-02-16T15:06:33Z – claude-code – shell_pid=2622319 – lane=for_review – Ready for review: Wired PipelineMetrics into ConsoleLayer try_send drop path and TelemetryGuard provider error paths; events_dropped/export_errors counters now increment where required.
- 2026-02-16T15:31:12Z – OpenCode – shell_pid=1920431 – lane=doing – Started review via workflow command
- 2026-02-16T15:32:52Z – OpenCode – shell_pid=1920431 – lane=done – Review passed: GrpcMetrics middleware implementation is complete and T037 pipeline counters are now wired to ConsoleLayer drop handling and provider flush/shutdown error paths.
