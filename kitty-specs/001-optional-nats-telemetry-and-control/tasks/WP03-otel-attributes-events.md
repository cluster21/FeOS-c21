---
work_package_id: WP03
title: OTel Attributes and Event Builders
lane: planned
dependencies: []
subtasks: [T014, T015, T016, T017, T018]
history:
- date: '2026-02-14'
  action: created
  agent: claude
---

# WP03: OTel Attributes and Event Builders

**Objective**: Define OpenTelemetry semantic convention constants and implement builder functions that construct `TelemetryEvent` protobuf messages with proper OTel attributes for each event kind (LOG, LIFECYCLE, HEALTH, BUFFER_OVERFLOW). Audit events are covered in WP13.

**Implementation command**: `spec-kitty implement WP03 --base WP02`

## Context

All telemetry events must carry OTel semantic convention attributes to enable ingestion into standard observability pipelines (Grafana, Loki, Datadog, etc.). Rather than depending on the `opentelemetry` crate (which brings a massive dependency tree), we define attribute key names as `const &str` values — they're stable strings from the OTel specification.

The builder functions create fully-populated `TelemetryEvent` messages ready for submission via `TelemetrySender`. Each builder takes the relevant payload data plus common metadata (node_id, hostname, version) and returns a `TelemetryPayload` (event + target subject).

**Key files**:
- `feos/otel/src/sender.rs` — `TelemetryPayload` type (from WP02)
- `feos/proto/src/lib.rs` → `nats_telemetry` module — all protobuf types
- `kitty-specs/001-optional-nats-telemetry-and-control/data-model.md` — OTel attribute table

## Subtasks

### T014: Define OTel semantic convention constants

**File**: `feos/otel/src/attributes.rs`

**Steps**:
Define string constants matching the OTel semantic conventions specification:

```rust
// === Standard OTel resource attributes ===
pub const SERVICE_NAME: &str = "service.name";
pub const SERVICE_VERSION: &str = "service.version";
pub const SERVICE_INSTANCE_ID: &str = "service.instance.id";
pub const HOST_NAME: &str = "host.name";

// === Log-specific attributes ===
pub const LOG_IOSTREAM: &str = "log.iostream";
pub const LOG_BODY: &str = "log.body";
pub const LOG_SEVERITY_TEXT: &str = "log.severity_text";

// === RPC/Audit attributes ===
pub const RPC_SERVICE: &str = "rpc.service";
pub const RPC_METHOD: &str = "rpc.method";
pub const RPC_GRPC_STATUS_CODE: &str = "rpc.grpc.status_code";
pub const ENDUSER_ID: &str = "enduser.id";

// === FeOS-specific attributes (custom namespace) ===
pub const FEOS_ENTITY_TYPE: &str = "feos.entity.type";
pub const FEOS_ENTITY_ID: &str = "feos.entity.id";
pub const FEOS_STATE_PREVIOUS: &str = "feos.state.previous";
pub const FEOS_STATE_CURRENT: &str = "feos.state.current";

// === Default values ===
pub const DEFAULT_SERVICE_NAME: &str = "feos";
pub const DEFAULT_LOG_IOSTREAM: &str = "stdout";
```

### T015: Implement base attribute builder

**File**: `feos/otel/src/attributes.rs` (or `events.rs`)

**Steps**:
```rust
use std::collections::HashMap;

/// Build the base attributes included on every TelemetryEvent.
pub fn base_attributes(
    node_id: &str,
    hostname: &str,
    version: &str,
) -> HashMap<String, String> {
    let mut attrs = HashMap::with_capacity(4);
    attrs.insert(SERVICE_NAME.to_string(), DEFAULT_SERVICE_NAME.to_string());
    attrs.insert(SERVICE_VERSION.to_string(), version.to_string());
    attrs.insert(SERVICE_INSTANCE_ID.to_string(), node_id.to_string());
    attrs.insert(HOST_NAME.to_string(), hostname.to_string());
    attrs
}
```

This is called by every event builder and then extended with kind-specific attributes.

### T016: Implement `build_log_telemetry_event()`

**File**: `feos/otel/src/events.rs`

**Purpose**: Create a TelemetryEvent with kind=LOG and LogPayload.

**Steps**:
```rust
use crate::attributes::*;
use crate::sender::TelemetryPayload;
use feos_proto::nats_telemetry::*;

pub fn build_log_telemetry_event(
    level: &str,
    target: &str,
    body: &str,
    seq: u64,
    node_id: &str,
    base_attrs: &HashMap<String, String>,
    subject: &str,  // e.g., from SubjectBuilder::telemetry_logs()
) -> TelemetryPayload {
    let mut attrs = base_attrs.clone();
    attrs.insert(LOG_SEVERITY_TEXT.to_string(), level.to_string());
    attrs.insert(LOG_IOSTREAM.to_string(), DEFAULT_LOG_IOSTREAM.to_string());
    attrs.insert(LOG_BODY.to_string(), body.to_string());

    let event = TelemetryEvent {
        event_id: uuid::Uuid::new_v4().to_string(),
        kind: TelemetryEventKind::Log as i32,
        node_id: node_id.to_string(),
        timestamp: Some(prost_types::Timestamp::from(std::time::SystemTime::now())),
        service_name: DEFAULT_SERVICE_NAME.to_string(),
        resource_id: String::new(),
        correlation_id: String::new(),
        attributes: attrs,
        extension_payload: Some(
            telemetry_event::ExtensionPayload::Log(LogPayload {
                level: level.to_string(),
                target: target.to_string(),
                body: body.to_string(),
                seq,
            })
        ),
    };

    TelemetryPayload { subject: subject.to_string(), event }
}
```

### T017: Implement `build_lifecycle_telemetry_event()`

**File**: `feos/otel/src/events.rs`

**Purpose**: Create a TelemetryEvent with kind=LIFECYCLE and LifecyclePayload.

**Steps**:
```rust
pub fn build_lifecycle_telemetry_event(
    entity_type: &str,  // "vm" or "container"
    entity_id: &str,
    previous_state: &str,
    current_state: &str,
    reason: &str,
    node_id: &str,
    base_attrs: &HashMap<String, String>,
    subject: &str,  // e.g., SubjectBuilder::telemetry_lifecycle_vm(vm_id)
) -> TelemetryPayload {
    let mut attrs = base_attrs.clone();
    attrs.insert(FEOS_ENTITY_TYPE.to_string(), entity_type.to_string());
    attrs.insert(FEOS_ENTITY_ID.to_string(), entity_id.to_string());
    attrs.insert(FEOS_STATE_PREVIOUS.to_string(), previous_state.to_string());
    attrs.insert(FEOS_STATE_CURRENT.to_string(), current_state.to_string());

    let event = TelemetryEvent {
        event_id: uuid::Uuid::new_v4().to_string(),
        kind: TelemetryEventKind::Lifecycle as i32,
        node_id: node_id.to_string(),
        timestamp: Some(prost_types::Timestamp::from(std::time::SystemTime::now())),
        service_name: entity_type.to_string(),
        resource_id: entity_id.to_string(),
        correlation_id: String::new(),
        attributes: attrs,
        extension_payload: Some(
            telemetry_event::ExtensionPayload::Lifecycle(LifecyclePayload {
                entity_type: entity_type.to_string(),
                entity_id: entity_id.to_string(),
                previous_state: previous_state.to_string(),
                current_state: current_state.to_string(),
                reason: reason.to_string(),
            })
        ),
    };

    TelemetryPayload { subject: subject.to_string(), event }
}
```

### T018: Implement health and buffer overflow event builders

**File**: `feos/otel/src/events.rs`

**Purpose**: Build HEALTH and BUFFER_OVERFLOW events.

**Steps**:

1. `build_health_telemetry_event()`:
```rust
pub fn build_health_telemetry_event(
    state: &str,       // "CONNECTED", "DISCONNECTED", "RECONNECTING"
    detail: &str,
    retry_count: u32,
    node_id: &str,
    base_attrs: &HashMap<String, String>,
    subject: &str,
) -> TelemetryPayload { /* ... similar pattern, kind=HEALTH, HealthPayload ... */ }
```

2. `build_buffer_overflow_event()`:
```rust
pub fn build_buffer_overflow_event(
    dropped_count: u64,
    queued_count: u64,
    buffer_bytes: u64,
    buffer_max_bytes: u64,
    node_id: &str,
    base_attrs: &HashMap<String, String>,
    subject: &str,
) -> TelemetryPayload { /* ... kind=BUFFER_OVERFLOW, BufferOverflowPayload ... */ }
```

Both follow the same pattern as T016/T017: clone base_attrs, extend with kind-specific attributes, construct TelemetryEvent, wrap in TelemetryPayload.

## Definition of Done

- [ ] All OTel attribute constants defined and match the data-model.md table
- [ ] `base_attributes()` returns the 4 standard resource attributes
- [ ] `build_log_telemetry_event()` produces correct LOG events with LogPayload
- [ ] `build_lifecycle_telemetry_event()` produces correct LIFECYCLE events
- [ ] `build_health_telemetry_event()` produces correct HEALTH events
- [ ] `build_buffer_overflow_event()` produces correct BUFFER_OVERFLOW events
- [ ] `cargo check --features otel` passes

## Risks

- **HashMap allocation per event**: Each event clones the base attributes HashMap. At 1000 events/sec this is likely fine, but if it becomes a bottleneck, consider pre-allocating or using a small vec instead. Don't over-optimize now.
- **Timestamp precision**: `std::time::SystemTime::now()` provides sufficient precision. The prost-types conversion handles nanosecond accuracy.
