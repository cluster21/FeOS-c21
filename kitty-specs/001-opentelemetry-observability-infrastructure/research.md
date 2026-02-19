# Research: OpenTelemetry Observability Infrastructure

**Feature**: 001-opentelemetry-observability-infrastructure
**Date**: 2026-02-14

---

## R1. OpenTelemetry Rust Crate Ecosystem

### Decision: Use `opentelemetry` 0.31.x family with `tracing-opentelemetry` 0.32.x

### Rationale

The OTel Rust ecosystem has stabilized around the 0.31.x release (September 2025). All core crates are version-aligned and compatible.

### Concrete Dependencies

| Crate | Version | Purpose |
|-------|---------|---------|
| `tracing` | 0.1.44 | Instrumentation API (always compiled) |
| `tracing-subscriber` | 0.3.22 | Subscriber utilities, Registry, EnvFilter |
| `tracing-opentelemetry` | 0.32.1 | Bridge: tracing spans → OTel traces |
| `opentelemetry` | 0.31.0 | Core OTel API (trace, metrics, logs) |
| `opentelemetry_sdk` | 0.31.0 | SDK: TracerProvider, MeterProvider, LoggerProvider |
| `opentelemetry-appender-tracing` | 0.31.1 | Bridge: tracing events → OTel log records |
| `opentelemetry-stdout` | 0.31.0 | Stdout JSON exporter for all signals |
| `opentelemetry-otlp` | 0.31.0 | OTLP gRPC/HTTP exporter (feature-gated) |
| `nu-ansi-term` | 0.50 | ANSI coloring (same lib used by tracing-subscriber) |

### Key Compatibility Note

`tracing-opentelemetry` does **NOT** handle log export. It only bridges spans → OTel traces. A separate crate, `opentelemetry-appender-tracing`, is required to bridge tracing events → OTel log records. Both layers are composed on the same `tracing_subscriber::Registry`.

### tonic Version Compatibility

The current project uses `tonic` 0.13.0. `opentelemetry-otlp` 0.31.0 depends on `tonic` 0.14. This means either:
- Upgrade `tonic` to 0.14 across the workspace, OR
- Use the `http` transport for OTLP instead of `grpc`/`tonic`

**Decision**: Evaluate tonic 0.14 upgrade feasibility during implementation. If breaking, use OTLP HTTP transport as fallback.

### Alternatives Considered

- `opentelemetry` 0.28.x — older, fewer features, still compatible with tonic 0.13 but missing log appender improvements
- Direct `log` crate bridge via `opentelemetry-appender-log` — no structured fields, rejected per spec

---

## R2. Tracing Layer Architecture (Console Layer)

### Decision: Single custom `tracing::Layer` with internal multi-sink dispatch

### Rationale

The Console Layer must serve three functions simultaneously:
1. Colored stdout output
2. In-memory history buffer for gRPC streaming
3. Optional file and Unix socket output

A single custom Layer converts `tracing::Event` to a `LogEntry` struct once, then dispatches to all sinks. This is more efficient than multiple layers each independently extracting fields via the Visitor pattern.

### Architecture

The Console Layer uses an **actor pattern** (same approach as the existing `feos_logger`, adapted for `tracing::Layer`). The `on_event()` hot path is fully non-blocking — it extracts fields synchronously (unavoidable, as `tracing::Event` is borrowed), then does a single `mpsc::try_send()` to hand off to the background actor.

```
tracing::Event
    │
    ▼
ConsoleLayer::on_event()
    │
    ├── FieldVisitor extracts structured fields → LogEntry (synchronous, ~1-5μs)
    │
    └── mpsc::try_send(entry) → non-blocking, drops on channel full
                                    │
                                    ▼
                           ConsoleActor (tokio task)
                                    │
                    ┌───────────────┼───────────────┐
                    │               │               │
                    ▼               ▼               ▼
              VecDeque history  broadcast::send  write_to_sinks():
              (ring buffer)    (live subscribers)  ├── stdout
                                                   ├── file (BufWriter)
                                                   └── Unix socket
```

### Key Design Choices

- **Actor pattern** — background tokio task owns all mutable state (history buffer, sequence counter) and I/O sinks. The `on_event()` path never blocks.
- **`mpsc::try_send()`** in `on_event()` — non-blocking; returns immediately. If the channel is full (backpressure), the entry is dropped and `feos.telemetry.events.dropped` is incremented.
- **`LogHandle::new_reader()` uses oneshot channel** — sends a request to the actor, which clones the history and replies. This keeps history ownership in the actor, avoiding shared mutable state entirely.
- **`tokio::sync::broadcast`** for live streaming — `broadcast::send()` is non-blocking and handles slow consumers via `Lagged` errors.
- **`nu-ansi-term`** for coloring (same library `tracing-subscriber` uses internally)
- **Span context collection** via `ctx.event_scope()` + span extensions storing per-span fields

### Why Actor Pattern Over Shared Mutex

A `std::sync::Mutex<SharedState>` shared between `ConsoleLayer` and `LogHandle` was evaluated. While the lock hold time is sub-microsecond for typical operations, this creates a blocking coupling between the logging hot path and history consumers:
- A slow `new_reader()` call (cloning large history under lock) blocks concurrent `on_event()` calls
- Any future sink I/O done under the lock would block logging
- Lock poisoning from a panic in any consumer would permanently break logging

The actor pattern eliminates all these concerns: the `on_event()` path is a single non-blocking `try_send()`, and the actor owns all state exclusively. This mirrors the existing `feos_logger` architecture, which is proven in production.

### Lock-Free Alternatives Evaluated

- **`crossbeam::ArrayQueue::force_push()`** — NOT truly lock-free; uses CAS spin-loops that can enter infinite loops if a concurrent thread is suspended mid-operation. No snapshot capability.
- **`arc-swap` with CoW VecDeque** — Excellent snapshot model but requires O(n) clone of entire history on every push. Too expensive for the hot path.
- **SPSC ring buffers (`ringbuf`, `rtrb`)** — Single consumer only, destructive reads, no history snapshots.
- **`tokio::sync::broadcast` alone** — Perfect for live streaming but new subscribers cannot access past messages. Insufficient as history buffer.

**Conclusion**: No lock-free crate provides both non-blocking push AND non-destructive history snapshots. The actor pattern (mpsc channel + background task) is the cleanest async-safe solution.

### LogHandle/LogReader API Preservation

The public API stays the same as the existing `feos_logger`:
- `LogHandle::new_reader()` → `LogReader` (async, requests history snapshot from actor via oneshot)
- `LogReader::next()` → `Option<LogEntry>` (async, drains history snapshot then follows broadcast)
- `LogEntry` gains new fields: `fields: BTreeMap<String, serde_json::Value>` and `span_context: Vec<SpanInfo>`

The `LogEntry` struct change is additive — gRPC streaming consumers get richer data.

### Alternatives Considered

- Multiple composed layers (one per sink) — rejected: each layer would independently extract fields, wasteful
- Wrapping `tracing_subscriber::fmt::Layer` — rejected: cannot access structured LogEntry for history buffer
- `Arc<Mutex<SharedState>>` shared between Layer and LogHandle — rejected: creates blocking coupling; actor pattern provides full async isolation

---

## R3. Tower gRPC Metrics Middleware

### Decision: Custom `GrpcMetricsLayer` Tower middleware

### Rationale

No existing crate provides the exact gRPC-specific metrics with the required attributes (`service`, `method`, `status_code`). Existing options:
- `tower-otel` — HTTP-focused metrics, not gRPC-specific
- `tonic-tracing-opentelemetry` — tracing/spans only, not metrics
- tonic Interceptors — cannot observe responses (no duration, no status code)

A custom middleware is ~150 lines and gives full control.

### Implementation Pattern

1. **`GrpcMetrics`** struct holds pre-created OTel instruments (Counter, Histogram, UpDownCounter)
2. **`GrpcMetricsLayer`** implements `tower::Layer`, wraps services with `GrpcMetricsService`
3. **`GrpcMetricsService`** implements `tower::Service`:
   - Extracts service/method from `req.uri().path()` (format: `/package.Service/Method`)
   - Increments `active_requests` before call
   - Measures duration across the async handler
   - Decrements `active_requests` and records duration + total on completion
   - Extracts gRPC status from response `grpc-status` header
4. Wired via `Server::builder().layer(metrics_layer)` — applies to all services

### gRPC Status Code Extraction

gRPC status is in HTTP/2 trailers, but tonic sets `grpc-status` header on error responses. For initial implementation: check header, missing = OK (status 0). Full trailer inspection is a future optimization.

### Alternatives Considered

- tonic Interceptor — rejected: cannot observe response/duration
- `tower-otel` crate — rejected: HTTP-level, not gRPC-specific attributes
- Manual per-handler instrumentation — rejected: repetitive, error-prone

---

## R4. System Metrics via Observable Gauge Callbacks

### Decision: OTel SDK observable gauge callbacks reading `/proc`

### Rationale

System metrics (CPU, memory, uptime) are best modeled as observable gauges — values read lazily at export time rather than pushed at event time. The OTel SDK's `PeriodicReader` invokes registered callbacks at the configured `collection_interval_seconds`.

### Implementation Pattern

```rust
let meter = opentelemetry::global::meter("feos.system");

let _memory_gauge = meter
    .u64_observable_gauge("feos.system.memory.usage")
    .with_description("Memory usage in bytes")
    .with_unit("By")
    .with_callback(|observer| {
        // Synchronous read from /proc/meminfo — fast kernel I/O
        if let Ok(contents) = std::fs::read_to_string("/proc/meminfo") {
            let mem_used: u64 = parse_meminfo(&contents);
            observer.observe(mem_used, &[]);
        }
    })
    .build();
```

Key points:
- Callbacks run synchronously on the SDK's export thread
- Reading `/proc` files is appropriate — fast, non-blocking kernel I/O
- The returned `ObservableGauge` handle must be kept alive (stored in a struct)
- For CPU utilization: read `/proc/stat`, compute delta between consecutive reads, store previous values in the callback's captured state

### Alternatives Considered

- Dedicated background tokio task polling `/proc` — rejected: adds a separate polling loop when OTel SDK already provides one
- `tracing` event-based metrics via `MetricsLayer` — rejected: not suitable for system metrics that need periodic reading rather than event-driven recording

---

## R5. Feature Gate Strategy

### Decision: `tracing` always compiled; OTel layers behind `otel` feature; OTLP behind `otlp` feature

### Rationale

The `tracing` crate replaces `log` as the instrumentation API. It must always be present so all code uses a single logging/tracing API regardless of build configuration. The OTel SDK and exporters are optional overhead.

### Cargo Feature Configuration

```toml
# In feos-telemetry/Cargo.toml
[features]
default = []
otel = [
    "dep:opentelemetry",
    "dep:opentelemetry_sdk",
    "dep:opentelemetry-appender-tracing",
    "dep:opentelemetry-stdout",
    "dep:tracing-opentelemetry",
]
otlp = [
    "otel",
    "dep:opentelemetry-otlp",
]

# In workspace root Cargo.toml
[features]
default = []
otel = ["feos-telemetry/otel"]
otlp = ["feos-telemetry/otlp"]
```

### Conditional Compilation Pattern

```rust
// In telemetry initialization:
pub fn init_telemetry(config: &TelemetryConfig) -> (ConsoleLayer, LogHandle) {
    let (console_layer, log_handle) = ConsoleLayer::new(&config.logging);

    #[cfg(feature = "otel")]
    if config.enabled {
        // Initialize OTel providers and add layers
    }

    (console_layer, log_handle)
}
```

### Runtime vs Compile-Time Gating

Both are used:
- **Compile-time** (`#[cfg(feature = "otel")]`): Controls whether OTel SDK is linked
- **Runtime** (`config.telemetry.enabled`): Controls whether OTel providers are initialized even when compiled in

When `otel` is compiled but `enabled = false`, only the Console Layer is active — zero OTel SDK overhead at runtime.
