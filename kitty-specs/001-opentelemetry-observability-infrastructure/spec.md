# OpenTelemetry Observability Infrastructure

> **Status**: draft
> **Spec ID**: 001
> **Mission**: software-dev

---

## 1. Problem Statement

FeOS is a PID 1 init system managing Virtual Machines and containers in multi-tenant cluster environments. Today its observability is limited to a custom in-memory logger (`feos_logger`) that provides colored stdout output, a circular history buffer, and gRPC log streaming. There are no structured log fields, no metrics collection, and no standardized telemetry export pipeline.

Operators running FeOS nodes in production clusters need:

- **Structured logging** with machine-parseable key-value fields for correlation, filtering, and alerting across fleet-wide log aggregation systems.
- **Metrics** to monitor node health, workload counts, API performance, and resource utilization without scraping gRPC endpoints.
- **Operation profiling** via local spans to diagnose slow VM provisioning, container startup latency, and API bottlenecks.

The current `log` crate usage (plain string messages across ~75 source files) cannot carry structured context. The custom logger cannot export to standard observability backends. There is no metrics instrumentation at all.

This feature establishes a standalone OpenTelemetry foundation that future features (such as NATS-based remote telemetry) can build upon as pluggable exporters.

**Affected users**: Cluster operators, SREs, platform engineers managing FeOS node fleets.

## 2. Goals & Non-Goals

### Goals

1. Migrate the entire codebase from the `log` crate to the `tracing` crate, enabling native structured fields and span-based operation profiling.
2. Integrate the `tracing` crate with the OpenTelemetry SDK via the `tracing-opentelemetry` bridge, providing a unified telemetry pipeline for logs, metrics, and spans.
3. Provide a core metric catalog covering system-level, workload-level, and operational metrics with OTel semantic conventions.
4. Ship a built-in stdout/JSON exporter (always available when the `otel` feature is enabled) and an optional OTLP gRPC/HTTP exporter behind a separate `otlp` Cargo feature flag.
5. Preserve the existing `feos_logger` capabilities (colored console output, in-memory history buffer, gRPC log streaming) by adapting them to consume from the new `tracing` pipeline.
6. Make all OTel infrastructure compile-time optional via Cargo feature flags (`otel`, `otlp`) so minimal builds remain unaffected.
7. Provide runtime configuration to control which exporters are active, log verbosity, and metric collection intervals.

### Non-Goals

1. Distributed trace context propagation across network boundaries (deferred to a future NATS control-plane feature).
2. NATS JetStream telemetry export (will be a separate feature building on this foundation).
3. Custom dashboards or alerting rules — this feature provides the data pipeline, not the visualization.
4. Replacing the gRPC HostService endpoints that expose system info (CPU, memory, network) — those remain as-is; metrics complement them.
5. Implementing a full APM (Application Performance Monitoring) solution.

## 3. Prior Art & Alternatives

| Option | Pros | Cons |
|--------|------|------|
| **OpenTelemetry SDK + tracing crate** (chosen) | Industry standard; unified logs/metrics/spans; large ecosystem of exporters; `tracing` is the Rust community standard for structured diagnostics; direct bridge to OTel via `tracing-opentelemetry` | Additional dependencies; OTel SDK has non-trivial API surface; migration effort across all source files |
| **Keep `log` crate + add `opentelemetry-appender-log`** | Minimal migration; bridge captures existing log output | No structured fields (log messages are plain strings); no span support; limited enrichment; technical debt remains |
| **`tracing` crate without OTel (stdout/file only)** | Lightweight; no OTel dependency; native structured fields and spans | No standard export protocol; custom integration needed for every backend; reinvents what OTel already provides |
| **Prometheus client library for metrics only** | Simple pull-based metrics; well-understood | Separate system from logging; no unified pipeline; requires HTTP endpoint exposure; pull model may not suit all deployment topologies |
| **Custom telemetry protocol (protobuf events, as in prior spec 001)** | Full control over wire format | Non-standard; every consumer needs custom integration; no ecosystem leverage; maintenance burden |

## 4. Detailed Design

### 4.1 Architecture Overview

The telemetry pipeline follows a layered architecture:

```
┌─────────────────────────────────────────────────────┐
│  Application Code (all services)                     │
│  tracing::info!(vm_id = %id, "VM created")          │
│  tracing::info_span!("create_vm")                   │
│  metrics: counter!("feos.vm.created").add(1)        │
└──────────────┬──────────────────────────────────────┘
               │
       ┌───────▼────────┐
       │ tracing Subscriber │
       │ (Registry + Layers) │
       └───────┬────────┘
               │
    ┌──────────┼──────────────┐
    │          │              │
    ▼          ▼              ▼
┌────────┐ ┌────────────┐ ┌──────────────┐
│ Console │ │ OTel Logs  │ │ OTel Traces  │
│ Layer   │ │ Layer      │ │ Layer        │
│ (feos   │ │ (bridge to │ │ (local spans │
│ logger) │ │  OTel SDK) │ │  to OTel SDK)│
└────────┘ └─────┬──────┘ └──────┬───────┘
                 │               │
          ┌──────▼───────────────▼──────┐
          │   OTel SDK (LoggerProvider,  │
          │   TracerProvider,            │
          │   MeterProvider)             │
          └──────────┬──────────────────┘
                     │
         ┌───────────┼───────────┐
         │           │           │
         ▼           ▼           ▼
   ┌──────────┐ ┌─────────┐ ┌────────────┐
   │ Stdout   │ │  OTLP   │ │  Future    │
   │ Exporter │ │ Exporter│ │  Exporters │
   │ (JSON)   │ │ (gated) │ │  (e.g.NATS)│
   └──────────┘ └─────────┘ └────────────┘
```

**Key design decisions:**

- **`tracing` as the instrumentation API**: All application code uses `tracing` macros. This provides structured fields, hierarchical spans, and is the Rust ecosystem standard.
- **Console Layer replaces `feos_logger`**: The existing colored stdout output and in-memory history buffer are reimplemented as a `tracing` Layer, preserving gRPC log streaming and the `LogHandle`/`LogReader` interface. The Console Layer supports three output sinks (all independently configurable): stdout (always available), an optional log file, and an optional Unix socket for external log shippers.
- **OTel Layers are additive**: When the `otel` feature is enabled, additional `tracing` Layers bridge events to the OTel SDK. When disabled, only the Console Layer is compiled in.
- **Metrics use the OTel Metrics API directly**: The `opentelemetry` metrics API (counters, gauges, histograms) is used directly in application code rather than going through `tracing` events, as `tracing` does not natively model metrics.
- **Exporter trait extensibility**: Future features (NATS, Datadog, etc.) implement OTel exporter interfaces and plug into the existing provider pipeline without modifying core telemetry code.

### 4.2 API / Interface Changes

**New workspace crate: `feos-telemetry`**

A new crate in the workspace that owns telemetry initialization, the Console Layer, OTel provider setup, and the core metric definitions.

**Instrumentation API (used throughout all services):**

Logging (replaces all `log::` calls):
```rust
// Before:
log::info!("VM {} created successfully", vm_id);

// After:
tracing::info!(vm_id = %vm_id, entity_type = "vm", "VM created successfully");
```

Spans (new, for operation profiling):
```rust
let _span = tracing::info_span!("create_vm", vm_id = %vm_id).entered();
// ... operation code ...
// span auto-closes on drop
```

Metrics (new):
```rust
use opentelemetry::metrics::{Counter, Gauge, Histogram};

// Defined in feos-telemetry, used by services
counter.add(1, &[KeyValue::new("entity_type", "vm")]);
gauge.record(active_count, &[]);
histogram.record(duration_ms, &[KeyValue::new("service", "vm")]);
```

**Configuration changes:**

New `[telemetry]` section in FeOS configuration (TOML):
```toml
[telemetry]
# Requires otel Cargo feature at compile time
enabled = true
service_name = "feos"
service_version = "0.5.0"             # auto-detected if omitted
node_id = ""                           # defaults to hostname

[telemetry.logging]
level = "info"                         # trace, debug, info, warn, error
console_output = true                  # colored stdout (always available)
console_format = "pretty"             # "pretty" (human) or "json"
console_file = ""                      # optional file path for log output (e.g. "/var/log/feos.log")
console_socket = ""                    # optional Unix socket path for external log shipper

[telemetry.metrics]
enabled = true
collection_interval_seconds = 15

[telemetry.spans]
enabled = true
# Only local spans; no distributed context propagation

[telemetry.exporters]
stdout_json = true                     # structured JSON to stdout
otlp_enabled = false                   # requires otlp Cargo feature
otlp_endpoint = "http://localhost:4317"
otlp_protocol = "grpc"                # "grpc" or "http"
otlp_timeout_seconds = 10
```

**Preserved interfaces:**

The `LogHandle` and `LogReader` types remain available for gRPC log streaming. They are reimplemented internally to subscribe to the `tracing` pipeline rather than the old `log`-based actor, but their public API is unchanged.

### 4.3 Data Model Changes

**OTel Resource attributes (attached to all signals):**

| Attribute | Source | Example |
|-----------|--------|---------|
| `service.name` | Config or default | `"feos"` |
| `service.version` | Build-time | `"0.5.0"` |
| `service.instance.id` | Config or hostname | `"node-42"` |
| `host.name` | System hostname | `"feos-node-42"` |
| `host.arch` | Compile-time | `"x86_64"` |
| `process.pid` | Runtime | `1` |
| `process.runtime.name` | Static | `"tokio"` |

**Structured log fields (OTel Log Data Model):**

Each log event carries:
- `severity_number` and `severity_text` (mapped from tracing Level)
- `body` (the log message)
- `attributes` (structured key-value fields from tracing macros)
- `resource` (the resource attributes above)
- `timestamp` (event time)
- `observed_timestamp` (when the SDK processed it)

**Span attributes (OTel Trace Data Model):**

Local spans carry:
- `span.kind` = `INTERNAL` (no client/server distinction for local spans)
- Custom attributes from the `tracing::info_span!()` fields
- Duration (start/end timestamps)
- Status (OK / ERROR with optional message)
- Events attached to spans (e.g., error events)

### 4.4 Behaviour & State Machines

**Telemetry lifecycle:**

1. **Initialization** (in `run_server()`):
   - Parse telemetry configuration
   - Build `tracing` subscriber with Console Layer (always)
   - If `otel` feature enabled and `telemetry.enabled = true`:
     - Initialize OTel `Resource` with semantic convention attributes
     - Create `LoggerProvider` with configured exporters
     - Create `MeterProvider` with configured exporters and collection interval
     - Create `TracerProvider` with configured exporters
     - Add OTel Logs Layer and Traces Layer to the subscriber
   - Install the subscriber as the global default
   - Register metric instruments (counters, gauges, histograms)

2. **Steady state**:
   - Application code emits `tracing` events and spans as normal
   - Metrics are recorded via OTel Metrics API
   - Layers dispatch events to their respective pipelines
   - Exporters batch and send data according to their configuration

3. **Shutdown**:
   - On graceful shutdown, flush all OTel providers to ensure pending telemetry is exported
   - `TracerProvider::shutdown()`, `LoggerProvider::shutdown()`, `MeterProvider::shutdown()`
   - Console Layer stops naturally when the subscriber is dropped

4. **Binary upgrade (execv)**:
   - Before `execv`, perform a best-effort flush: call provider `shutdown()` with a short timeout (e.g., 2 seconds)
   - If flush does not complete within the timeout, proceed with the upgrade regardless — upgrade availability takes priority over telemetry completeness
   - Log a warning to stderr if flush was incomplete

**Error handling:**

- Telemetry failures must never crash FeOS (PID 1 criticality)
- Exporter errors are logged to stderr (not through the telemetry pipeline, to avoid recursion)
- If OTel initialization fails, fall back to Console Layer only with a warning
- Metric recording failures are silently ignored (OTel SDK default behavior)
- OTLP exporter retry: use OTel SDK defaults (exponential backoff with jitter, bounded export queue, drop on overflow). No custom retry logic or circuit breaker.

### 4.5 Configuration & Feature Flags

**Cargo feature flags:**

| Feature | Enables | Dependencies Added |
|---------|---------|-------------------|
| `otel` | OTel SDK integration, structured JSON stdout exporter, tracing-opentelemetry bridge, metrics API | `opentelemetry`, `opentelemetry_sdk`, `opentelemetry-appender-tracing`, `tracing-opentelemetry` |
| `otlp` | OTLP gRPC/HTTP exporter (implies `otel`) | `opentelemetry-otlp`, `tonic` (already a dep) |
| _(none)_ | Console Layer only, `tracing` macros compile to colored stdout | `tracing`, `tracing-subscriber` (minimal) |

**Important**: The `tracing` crate is always a dependency (replaces `log`). Only the OTel bridge and exporters are feature-gated.

**Runtime configuration** is described in section 4.2. When `telemetry.enabled = false` at runtime (even with `otel` compiled in), only the Console Layer is active — no OTel SDK overhead.

## 5. Security & Privacy

- **No sensitive data in telemetry**: Metric names and log fields must not contain secrets, credentials, or tenant-specific data beyond identifiers (VM IDs, container IDs).
- **OTLP exporter authentication**: When OTLP is enabled, TLS and optional header-based authentication must be configurable for the exporter endpoint.
- **No network exposure by default**: The stdout exporter writes locally. OTLP export is opt-in and disabled by default.
- **Resource attribute filtering**: The `service.instance.id` and `host.name` attributes should be overridable in config to avoid leaking internal hostnames in multi-tenant environments.

## 6. Observability

This feature *is* the observability infrastructure. The meta-observability concern is:

- **Telemetry pipeline health**: A self-diagnostic metric (`feos.telemetry.export.errors`) counts exporter failures, allowing operators to detect broken export pipelines.
- **Dropped events**: A metric (`feos.telemetry.events.dropped`) tracks events lost due to channel backpressure.

## 7. Testing Strategy

| Layer | What | Tool / Approach |
|-------|------|-----------------|
| Unit | Metric instrument creation, resource attribute assembly, config parsing, severity mapping | Standard Rust unit tests |
| Unit | Console Layer output format (pretty and JSON modes) | Capture stdout, assert format |
| Unit | `tracing` → OTel bridge produces correct log records and spans | In-memory test exporter, assert attributes and structure |
| Integration | Full telemetry pipeline: emit tracing event → OTel SDK → test exporter → verify exported data | In-memory exporter collecting all signals |
| Integration | Feature flag combinations: no features, `otel` only, `otel` + `otlp` all compile and behave correctly | Cargo build with different feature sets |
| Integration | Graceful shutdown flushes pending telemetry | Test exporter with flush verification |
| Integration | LogHandle/LogReader compatibility: gRPC log streaming still works with new pipeline | Existing gRPC streaming tests adapted |
| E2E | FeOS boots with `otel` enabled, emits structured JSON logs to stdout, metrics are recorded | Boot FeOS in test environment, capture and parse stdout |

## 8. Roll-out & Migration

**Phase 1: Foundation (non-breaking)**
- Add `feos-telemetry` crate with `tracing` subscriber setup and Console Layer
- `tracing` becomes a workspace dependency alongside `log`
- `tracing`'s `log` compatibility feature allows existing `log::` callsites to continue working during migration

**Phase 2: Incremental migration**
- Migrate services one at a time from `log::` macros to `tracing::` macros
- Add structured fields to log events as each service is migrated
- Add spans to key operations (VM create, container start, etc.)
- Each service migration is independently testable and reviewable

**Phase 3: OTel integration**
- Wire up OTel providers and exporters behind the `otel` feature flag
- Add metric instruments to services
- Add OTLP exporter behind `otlp` feature flag

**Phase 4: Cleanup**
- Remove `log` and `env_logger` workspace dependencies once all callsites are migrated
- Remove the old `feos_logger` module (replaced by Console Layer in `feos-telemetry`)

**Backward compatibility:**
- During migration, both `log::` and `tracing::` callsites work simultaneously via `tracing`'s log compatibility layer
- The `LogHandle`/`LogReader` public API is preserved for gRPC streaming consumers
- Feature-gated: builds without `otel` feature behave identically to today (minus the migration to `tracing` macros, which is always present)

## 9. Core Metric Catalog

All metric names follow OTel semantic conventions with the `feos.` namespace prefix.

### System-Level Metrics

| Metric Name | Type | Unit | Description |
|-------------|------|------|-------------|
| `feos.system.cpu.utilization` | Gauge | ratio (0.0-1.0) | Overall CPU utilization |
| `feos.system.memory.usage` | Gauge | bytes | Current memory usage |
| `feos.system.memory.total` | Gauge | bytes | Total available memory |
| `feos.system.uptime` | Gauge | seconds | System uptime since boot |

### Workload-Level Metrics

| Metric Name | Type | Unit | Description | Attributes |
|-------------|------|------|-------------|------------|
| `feos.vm.active` | UpDownCounter | count | Currently active VMs | — |
| `feos.vm.created.total` | Counter | count | Total VMs created since boot | — |
| `feos.vm.boot.duration` | Histogram | milliseconds | Time from CreateVm request to VM running state | — |
| `feos.vm.state_transitions.total` | Counter | count | VM state transition events | `from_state`, `to_state` |
| `feos.container.active` | UpDownCounter | count | Currently active containers | — |
| `feos.container.created.total` | Counter | count | Total containers created since boot | — |
| `feos.container.start.duration` | Histogram | milliseconds | Time from create to running | — |
| `feos.image.pulls.total` | Counter | count | Total image pull operations | `status` (success/failure) |
| `feos.image.pull.duration` | Histogram | milliseconds | Time to pull an image | — |
| `feos.image.pull.bytes` | Counter | bytes | Total bytes downloaded via image pulls | — |

### Operational Metrics

| Metric Name | Type | Unit | Description | Attributes |
|-------------|------|------|-------------|------------|
| `feos.grpc.request.duration` | Histogram | milliseconds | gRPC request processing time | `service`, `method`, `status_code` |
| `feos.grpc.requests.total` | Counter | count | Total gRPC requests handled | `service`, `method`, `status_code` |
| `feos.grpc.active_requests` | UpDownCounter | count | Currently in-flight gRPC requests | `service` |

### Telemetry Pipeline Metrics

| Metric Name | Type | Unit | Description |
|-------------|------|------|-------------|
| `feos.telemetry.export.errors` | Counter | count | Exporter failures |
| `feos.telemetry.events.dropped` | Counter | count | Events dropped due to backpressure |

## 10. Open Questions

_No outstanding questions._

## Clarifications

### Session 2026-02-14

- Q: Should the Console Layer support output beyond stdout (file, socket)? → A: Yes — stdout (always), optional file path, and optional Unix socket for external log shippers. All three sinks are independently configurable.
- Q: What should happen to telemetry during binary upgrade (execv)? → A: Best-effort flush with short timeout before execv; proceed regardless if flush is incomplete.
- Q: OTLP exporter retry behavior when collector is unreachable? → A: Use OTel SDK defaults (exponential backoff, bounded queue, drop on overflow). No custom logic.

## 11. References

- [OpenTelemetry Specification](https://github.com/open-telemetry/opentelemetry-specification)
- [OpenTelemetry Rust SDK](https://github.com/open-telemetry/opentelemetry-rust)
- [`tracing` crate](https://docs.rs/tracing)
- [`tracing-opentelemetry` bridge](https://docs.rs/tracing-opentelemetry)
- [OTel Logs Data Model](https://opentelemetry.io/docs/specs/otel/logs/data-model/)
- [OTel Metrics Data Model](https://opentelemetry.io/docs/specs/otel/metrics/data-model/)
- [OTel Resource Semantic Conventions](https://opentelemetry.io/docs/specs/semconv/resource/)
- [OTel Process Semantic Conventions](https://opentelemetry.io/docs/specs/semconv/resource/process/)
