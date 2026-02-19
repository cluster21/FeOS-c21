---
work_package_id: WP13
title: Audit Telemetry
lane: planned
dependencies: []
subtasks: [T071, T072, T073, T074]
history:
- date: '2026-02-14'
  action: created
  agent: claude
---

# WP13: Audit Telemetry

**Objective**: Implement gRPC audit trail telemetry — every gRPC request (from both TCP and NATS paths) generates an AUDIT telemetry event with OTel RPC attributes. Authorization rejections also generate audit events.

**Implementation command**: `spec-kitty implement WP13 --base WP10`

## Context

Audit events provide a complete trail of all operations performed on the system. Per FR-013, every gRPC request received (on both TCP and NATS paths) generates an audit event. Per FR-042, authorization rejections also generate audit events. Each event carries OTel RPC semantic convention attributes (rpc.service, rpc.method, enduser.id, rpc.grpc.status_code).

**Key files**:
- `feos/otel/src/events.rs` — event builders (from WP03, extend here)
- `feos/nats/src/control.rs` — handle_unary_request (from WP10, add audit emission)
- `feos/nats/src/streaming.rs` — handle_streaming_request (from WP12, add audit emission)
- `feos/src/lib.rs` — tonic server setup (for TCP path audit)

## Subtasks

### T071: Implement `build_audit_telemetry_event()`

**File**: `feos/otel/src/events.rs`

**Steps**:
```rust
pub fn build_audit_telemetry_event(
    service: &str,        // "vm", "container", "host", "image"
    rpc: &str,            // "CreateVm", "ListContainers", etc.
    principal_id: &str,   // caller identity (empty if unknown)
    source: &str,         // "grpc" or "nats"
    correlation_id: &str,
    outcome: &str,        // "success", "error", "denied"
    error_message: &str,
    duration_ms: u64,
    node_id: &str,
    base_attrs: &HashMap<String, String>,
    subject: &str,
) -> TelemetryPayload {
    let mut attrs = base_attrs.clone();
    attrs.insert(RPC_SERVICE.to_string(), service.to_string());
    attrs.insert(RPC_METHOD.to_string(), rpc.to_string());
    if !principal_id.is_empty() {
        attrs.insert(ENDUSER_ID.to_string(), principal_id.to_string());
    }

    let event = TelemetryEvent {
        event_id: uuid::Uuid::new_v4().to_string(),
        kind: TelemetryEventKind::Audit as i32,
        node_id: node_id.to_string(),
        timestamp: Some(prost_types::Timestamp::from(std::time::SystemTime::now())),
        service_name: service.to_string(),
        resource_id: String::new(),
        correlation_id: correlation_id.to_string(),
        attributes: attrs,
        extension_payload: Some(
            telemetry_event::ExtensionPayload::Audit(AuditPayload {
                service: service.to_string(),
                rpc: rpc.to_string(),
                principal_id: principal_id.to_string(),
                source: source.to_string(),
                correlation_id: correlation_id.to_string(),
                outcome: outcome.to_string(),
                error_message: error_message.to_string(),
                duration_ms,
            })
        ),
    };

    TelemetryPayload { subject: subject.to_string(), event }
}
```

### T072: Add audit emission to NATS control paths

**File**: `feos/nats/src/control.rs` and `feos/nats/src/streaming.rs`

**Steps**:
1. Pass `TelemetrySender`, `base_attrs`, `SubjectBuilder`, and `node_id` to the request handlers
2. After each request completes (success or error), emit an audit event:

```rust
// In handle_unary_request(), after the dispatch result is known:
let (outcome, error_msg) = match &result {
    Ok(_) => ("success", ""),
    Err(e) => ("error", e.to_string().as_str()),
};

let audit = build_audit_telemetry_event(
    &envelope.service, &envelope.rpc, &envelope.principal_id,
    "nats", &envelope.correlation_id, outcome, error_msg,
    start.elapsed().as_millis() as u64,
    &node_id, &base_attrs, &subjects.telemetry_audit(),
);
telemetry_sender.try_send(audit);
```

3. Add timing: capture `let start = std::time::Instant::now();` at the beginning of request handling, use `start.elapsed()` for `duration_ms`.

4. Apply the same pattern to `handle_streaming_request()` — emit audit when stream setup completes (not per stream item).

### T073: Add audit emission for gRPC TCP path

**File**: Depends on FeOS architecture — likely `feos/src/lib.rs` or a tonic interceptor/layer.

**Steps**:
Two approaches:
1. **Tonic interceptor** (preferred if available): Add a tonic `Layer` or `Interceptor` that wraps all service handlers, captures timing and outcome, and emits audit events.
2. **Per-handler instrumentation**: If interceptors are too complex, add audit calls at each gRPC handler's entry/exit point.

For approach 1:
```rust
// In feos/src/lib.rs, when building the tonic Server:
let audit_layer = AuditLayer::new(telemetry_sender.clone(), base_attrs.clone(), node_id.clone());

Server::builder()
    .layer(audit_layer)
    .add_service(vm_service)
    // ...
```

The `AuditLayer` is a tower `Layer` that wraps each request:
- Captures the gRPC method path (e.g., `/feos.v1.VMService/CreateVm`)
- Parses service and method name
- Times the request
- Emits audit event on completion

This is the cleanest approach but requires implementing a tower `Layer`. If too complex for v1, use per-handler calls.

### T074: Emit audit events for authorization rejections

**File**: `feos/nats/src/control.rs`

**Steps**:
Already partially handled in T072 — when authorization fails, the outcome is "denied":

```rust
// In handle_unary_request(), after authz check:
AuthzDecision::Deny(reason) => {
    let audit = build_audit_telemetry_event(
        &envelope.service, &envelope.rpc, &envelope.principal_id,
        "nats", &envelope.correlation_id, "denied", &reason,
        0, // instant denial, ~0ms
        &node_id, &base_attrs, &subjects.telemetry_audit(),
    );
    telemetry_sender.try_send(audit);

    reply_error(&msg, ControlStatus::Unauthorized, &reason).await;
    return;
}
```

## Definition of Done

- [ ] `build_audit_telemetry_event()` produces correct AUDIT events with OTel RPC attributes
- [ ] All NATS control requests (unary + streaming) emit audit events
- [ ] gRPC TCP requests emit audit events (interceptor or per-handler)
- [ ] Authorization rejections emit audit events with outcome="denied"
- [ ] Audit events include request duration_ms
- [ ] `cargo check --features nats` passes

## Risks

- **Tower Layer complexity**: Implementing a tonic interceptor/layer for audit requires understanding the tower `Service` trait. If this proves too complex, fall back to per-handler instrumentation — it's more verbose but simpler.
- **gRPC method name parsing**: tonic provides the full method path (e.g., `/feos.v1.VMService/CreateVm`). Parsing service and method name from this is straightforward but needs to handle edge cases.
- **Audit event volume**: Every gRPC request generates an audit event. At high request rates, this could generate significant telemetry volume. The TelemetrySender's try_send behavior (drop on full channel) provides natural backpressure.
