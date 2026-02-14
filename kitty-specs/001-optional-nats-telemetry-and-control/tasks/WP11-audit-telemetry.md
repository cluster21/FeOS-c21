---
work_package_id: WP11
title: Audit Telemetry
lane: planned
dependencies: []
subtasks: [T057, T058, T059, T060]
history:
- date: '2026-02-14'
  action: created
  agent: claude
---

# WP11: Audit Telemetry

**Objective**: Implement gRPC request audit trail telemetry. Every gRPC request (both TCP and NATS paths) generates an audit `TelemetryEvent` published to `{prefix}.{node_id}.telemetry.audit`.

**Implementation command**: `spec-kitty implement WP11 --base WP08`

## Context

Audit telemetry captures who called what, when, and the outcome. This covers:
- NATS control requests (routed through `ControlIngress`)
- gRPC TCP requests (the existing path on port 1337)
- Authorization rejections

Each audit event includes the service, RPC, principal identity, source (grpc/nats), outcome, timing, and OTel attributes.

**Reference**: `kitty-specs/001-optional-nats-telemetry-and-control/data-model.md` — AuditPayload entity.

## Subtasks

### T057: Implement `build_audit_telemetry_event()`

**File**: `feos/nats/src/otel_mapping.rs`

**Steps**:
1. Add:
```rust
pub struct AuditInfo {
    pub service: String,
    pub rpc: String,
    pub principal_id: String,
    pub source: String,  // "grpc" or "nats"
    pub correlation_id: String,
    pub outcome: String,  // "success", "error", "denied"
    pub error_message: String,
    pub duration_ms: u64,
}

pub fn build_audit_telemetry_event(
    info: &AuditInfo,
    subjects: &SubjectBuilder,
    node_id: &str,
    base_attrs: &HashMap<String, String>,
) -> TelemetryPayload {
    let mut attrs = base_attrs.clone();
    attrs.insert(ATTR_RPC_SERVICE.to_string(), info.service.clone());
    attrs.insert(ATTR_RPC_METHOD.to_string(), info.rpc.clone());
    attrs.insert(ATTR_ENDUSER_ID.to_string(), info.principal_id.clone());

    let event = TelemetryEvent {
        event_id: uuid::Uuid::new_v4().to_string(),
        kind: TelemetryEventKind::Audit as i32,
        node_id: node_id.to_string(),
        timestamp: Some(prost_types::Timestamp::from(std::time::SystemTime::now())),
        service_name: info.service.clone(),
        resource_id: String::new(),
        correlation_id: info.correlation_id.clone(),
        attributes: attrs,
        extension_payload: Some(ExtensionPayload::Audit(AuditPayload {
            service: info.service.clone(),
            rpc: info.rpc.clone(),
            principal_id: info.principal_id.clone(),
            source: info.source.clone(),
            correlation_id: info.correlation_id.clone(),
            outcome: info.outcome.clone(),
            error_message: info.error_message.clone(),
            duration_ms: info.duration_ms,
        })),
    };

    TelemetryPayload {
        subject: subjects.telemetry_audit(),
        event,
    }
}
```

### T058: Add audit emission to NATS control path

**File**: `feos/nats/src/control.rs`

**Steps**:
1. In `handle_unary_request()`, after dispatching to the service proxy:
```rust
let start = std::time::Instant::now();
let result = /* dispatch to proxy */;
let duration = start.elapsed();

let audit_info = AuditInfo {
    service: envelope.service.clone(),
    rpc: envelope.rpc.clone(),
    principal_id: envelope.principal_id.clone(),
    source: "nats".to_string(),
    correlation_id: envelope.correlation_id.clone(),
    outcome: if result.is_ok() { "success" } else { "error" }.to_string(),
    error_message: result.as_ref().err().map(|e| e.to_string()).unwrap_or_default(),
    duration_ms: duration.as_millis() as u64,
};

telemetry_sender.try_send(build_audit_telemetry_event(&audit_info, &subjects, &node_id, &base_attrs));
```
2. Similarly for `handle_streaming_request()` in `streaming.rs`

### T059: Add audit emission for gRPC TCP path

**Purpose**: Audit events should also be emitted for requests arriving via the standard gRPC TCP server.

**Steps**:
1. Option A (tonic interceptor/layer): Add a tonic `tower::Layer` that wraps each request:
```rust
// In feos/nats/src/lib.rs or a new audit_layer.rs
pub fn audit_layer(telemetry_sender: TelemetrySender, subjects: SubjectBuilder, node_id: String) -> impl tower::Layer<...> {
    // Captures: service name from request URI path, RPC name, timing, outcome
}
```
2. Option B (per-handler): Add audit emission to each service's API handler. This is more invasive but more precise.
3. **Recommended**: Option A (interceptor layer). Apply the layer when building the tonic Server in `lib.rs`:
```rust
let tcp_server = Server::builder()
    .layer(audit_layer(...))
    .add_service(vm_service)
    .add_service(container_service)
    .add_service(host_service)
    .serve(tcp_addr);
```
4. The layer extracts service/RPC from the gRPC URI path (format: `/{package}.{ServiceName}/{MethodName}`)
5. Principal identity for gRPC TCP: extract from metadata header (e.g., `x-principal-id`) or leave empty

### T060: Audit events for authorization rejections

**Purpose**: FR-042 requires audit events for denied requests.

**Steps**:
1. In `handle_unary_request()`, when `authorizer.check()` returns `Denied`:
```rust
AuthzDecision::Denied { reason } => {
    let audit_info = AuditInfo {
        service: envelope.service.clone(),
        rpc: envelope.rpc.clone(),
        principal_id: envelope.principal_id.clone(),
        source: "nats".to_string(),
        correlation_id: envelope.correlation_id.clone(),
        outcome: "denied".to_string(),
        error_message: reason,
        duration_ms: 0,
    };
    telemetry_sender.try_send(build_audit_telemetry_event(&audit_info, ...));
    // Return UNAUTHORIZED response
}
```

## Definition of Done

- [ ] `build_audit_telemetry_event()` correctly builds AuditPayload with OTel attributes
- [ ] NATS control requests emit audit events (success, error, denied)
- [ ] gRPC TCP requests emit audit events via tower layer
- [ ] Authorization rejections generate audit events
- [ ] Audit events carry correct timing, service, RPC, principal, outcome
- [ ] `cargo check --features nats` passes
