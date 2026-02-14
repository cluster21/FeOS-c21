---
work_package_id: WP06
title: Logger OTel Sink
lane: planned
dependencies: []
subtasks: [T030, T031, T032, T033, T034]
history:
- date: '2026-02-14'
  action: created
  agent: claude
---

# WP06: Logger OTel Sink

**Objective**: Add an OTel-attributed telemetry export sink to the existing `feos_logger`, forwarding log entries to the NATS telemetry pipeline while keeping the logger 100% backward-compatible.

**Implementation command**: `spec-kitty implement WP06 --base WP05`

## Context

The `feos_logger` is a custom actor-based logger in `feos/utils/src/feos_logger/mod.rs`. It uses `log::Log` as the frontend and a tokio-spawned `LoggerActor` that receives log messages via mpsc, writes to stdout, maintains a history buffer, and broadcasts to subscribers.

We need to add a telemetry forwarding path: when a `TelemetrySender` is provided, each log entry is also sent through it as a `TelemetryEvent` with OTel attributes. The existing behavior (stdout, history, broadcast) must be completely unchanged.

**Key files**:
- `feos/utils/src/feos_logger/mod.rs` — existing logger implementation
- `feos/nats/src/telemetry.rs` — `TelemetrySender` from WP05
- `feos/nats/src/otel_mapping.rs` — OTel attribute builders

## Subtasks

### T030: Implement `otel_mapping.rs`

**File**: `feos/nats/src/otel_mapping.rs`

**Purpose**: OTel semantic convention string constants and telemetry event builder functions.

**Steps**:
1. Define OTel attribute key constants:
```rust
// Standard OTel semantic conventions
pub const ATTR_SERVICE_NAME: &str = "service.name";
pub const ATTR_SERVICE_VERSION: &str = "service.version";
pub const ATTR_SERVICE_INSTANCE_ID: &str = "service.instance.id";
pub const ATTR_HOST_NAME: &str = "host.name";

// Log-specific
pub const ATTR_LOG_IOSTREAM: &str = "log.iostream";
pub const ATTR_LOG_BODY: &str = "log.body";
pub const ATTR_LOG_SEVERITY_TEXT: &str = "log.severity_text";

// Lifecycle-specific
pub const ATTR_ENTITY_TYPE: &str = "feos.entity.type";
pub const ATTR_ENTITY_ID: &str = "feos.entity.id";
pub const ATTR_STATE_PREVIOUS: &str = "feos.state.previous";
pub const ATTR_STATE_CURRENT: &str = "feos.state.current";

// Audit-specific
pub const ATTR_RPC_SERVICE: &str = "rpc.service";
pub const ATTR_RPC_METHOD: &str = "rpc.method";
pub const ATTR_ENDUSER_ID: &str = "enduser.id";
pub const ATTR_RPC_STATUS_CODE: &str = "rpc.grpc.status_code";
```

2. Base attribute builder:
```rust
pub fn base_attributes(node_id: &str, hostname: &str, version: &str) -> HashMap<String, String> {
    let mut attrs = HashMap::new();
    attrs.insert(ATTR_SERVICE_NAME.to_string(), "feos".to_string());
    attrs.insert(ATTR_SERVICE_VERSION.to_string(), version.to_string());
    attrs.insert(ATTR_SERVICE_INSTANCE_ID.to_string(), node_id.to_string());
    attrs.insert(ATTR_HOST_NAME.to_string(), hostname.to_string());
    attrs
}
```

3. `pub fn build_log_telemetry_event(log_entry, node_id, subjects, base_attrs) -> TelemetryPayload`:
   - Creates `TelemetryEvent` with kind `LOG`
   - Adds `LogPayload` extension
   - Adds OTel log attributes to the attributes map
   - Sets subject from `subjects.telemetry_logs()`

4. `pub fn build_lifecycle_telemetry_event(entity_type, entity_id, prev_state, curr_state, reason, node_id, subjects, base_attrs) -> TelemetryPayload`:
   - Creates `TelemetryEvent` with kind `LIFECYCLE`
   - Sets subject based on entity_type (vm or container)

5. `pub fn build_health_telemetry_event(health_event, subjects, base_attrs) -> TelemetryPayload`

### T031: Modify `feos_logger::Builder` to accept `TelemetrySender`

**File**: `feos/utils/src/feos_logger/mod.rs`

**Steps**:
1. The `TelemetrySender` type lives in `feos-nats`. Since `feos-utils` should NOT depend on `feos-nats`, use a generic approach: accept an `mpsc::Sender<LogEntry>` (a simple tokio channel).
2. Add to `Builder`:
```rust
pub struct Builder {
    // ... existing fields ...
    telemetry_tx: Option<mpsc::Sender<LogEntry>>,
}
```
3. Add builder method:
```rust
pub fn telemetry_sender(mut self, tx: mpsc::Sender<LogEntry>) -> Self {
    self.telemetry_tx = tx;
    self
}
```
4. Pass `telemetry_tx` through to `LoggerActor` in `init()`

**Important**: This does NOT add any NATS dependency to `feos-utils`. It just adds an optional mpsc channel. The NATS-side code (in `feos-nats`) will create the channel, pass the sender to the builder, and consume the receiver to build `TelemetryEvent` messages.

### T032: Modify `LoggerActor` to forward to telemetry

**File**: `feos/utils/src/feos_logger/mod.rs`

**Steps**:
1. Add field to `LoggerActor`:
```rust
telemetry_tx: Option<mpsc::Sender<LogEntry>>,
```
2. In the `run()` loop, after creating the `LogEntry` and before/after broadcasting, add:
```rust
if let Some(ref tx) = self.telemetry_tx {
    let _ = tx.try_send(entry.clone());
}
```
3. `try_send` ensures the logger actor never blocks waiting for the NATS pipeline.

### T033: No-op behavior when runtime disabled

**Purpose**: When the `nats` feature is compiled but NATS is disabled at runtime (enabled=false), the `telemetry_tx` is simply `None`, so zero overhead.

**Steps**:
1. Verify that when `Builder::init()` is called WITHOUT `.telemetry_sender()`, the `telemetry_tx` is `None`
2. The `if let Some(ref tx)` check in the actor compiles to a simple branch that's always skipped
3. No NATS-specific types appear in `feos-utils` at all

### T034: Verify backward compatibility

**Purpose**: Ensure existing logger behavior is 100% unchanged when `nats` feature is not compiled.

**Steps**:
1. Build without `--features nats`: `cargo build`
2. The logger changes are pure additions (new optional field, new builder method)
3. Existing callers don't pass `.telemetry_sender()`, so `telemetry_tx` is `None`
4. Verify `StreamFeOSLogs` gRPC endpoint still works (it uses `LogHandle::new_reader()` which is unchanged)
5. Run existing tests: `cargo test` (without nats feature)

## Definition of Done

- [ ] `otel_mapping.rs` defines all OTel constants and builder functions
- [ ] `feos_logger::Builder` accepts an optional telemetry sender channel
- [ ] `LoggerActor` forwards log entries to telemetry channel when present
- [ ] `try_send` is used (never blocks)
- [ ] Zero changes to `feos-utils/Cargo.toml` dependencies
- [ ] `cargo test` passes without `--features nats`
- [ ] `cargo check --features nats` passes

## Risks

- **LogEntry cloning cost**: Each log entry is cloned for the telemetry path. `LogEntry` contains `String` fields. At 1000 logs/sec this is likely negligible, but monitor if it becomes a bottleneck.
