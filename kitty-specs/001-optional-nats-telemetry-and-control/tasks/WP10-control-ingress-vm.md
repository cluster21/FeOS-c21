---
work_package_id: WP10
title: 'Control Ingress: Unary VM RPCs'
lane: planned
dependencies: []
subtasks: [T054, T055, T056, T057, T058, T059]
history:
- date: '2026-02-14'
  action: created
  agent: claude
---

# WP10: Control Ingress: Unary VM RPCs

**Objective**: Implement the NATS control ingress that subscribes to control subjects, deserializes `ControlEnvelope` messages, runs authorization checks, dispatches to the VM gRPC service implementation, and publishes `ControlResponse` replies. This WP handles all 13 unary VM RPCs and establishes the generic proxy pattern reused by WP11.

**Implementation command**: `spec-kitty implement WP10 --base WP09`

## Context

The control ingress is the "bridge" between NATS and the existing tonic gRPC services. It subscribes to `{prefix}.{node_id}.control.vm.*` subjects, receives `ControlEnvelope` messages, and dispatches them to the local VMService implementation. The generic `handle_unary_request()` pattern handles envelope parsing, authorization, deadline enforcement, and response serialization — it's reused for all services in WP11.

**Key files to read first**:
- `feos/nats/src/config.rs` — SubjectBuilder (WP05)
- `feos/nats/src/authz.rs` — Authorizer (WP09)
- `feos/proto/src/lib.rs` — `nats_control` module (ControlEnvelope, ControlResponse types)
- `proto/v1/vm.proto` — VMService RPCs and message types
- `feos/services/vm/` — VM service implementation (understand the tonic service trait)

## Subtasks

### T054: Implement `ControlIngress` struct

**File**: `feos/nats/src/control.rs`

**Steps**:
```rust
use async_nats::Client;
use crate::authz::Authorizer;
use crate::subjects::SubjectBuilder;

pub struct ControlIngress {
    client: Client,
    subjects: SubjectBuilder,
    authorizer: Arc<Authorizer>,
}

impl ControlIngress {
    pub fn new(
        client: Client,
        subjects: SubjectBuilder,
        authorizer: Arc<Authorizer>,
    ) -> Self {
        Self { client, subjects, authorizer }
    }

    /// Start listening for control requests on all service subjects.
    /// Spawns a tokio task per service subscription.
    pub async fn start(
        &self,
        vm_service: /* tonic service handle type */,
        // container_service, host_service, image_service added in WP11
    ) -> Result<()> {
        // Subscribe to vm control subjects
        let sub = self.client
            .subscribe(self.subjects.wildcard_control("vm"))
            .await?;
        // Spawn handler loop
        tokio::spawn(Self::handle_subscription(
            sub, self.authorizer.clone(), vm_service, "vm".to_string(),
        ));
        Ok(())
    }
}
```

The exact type for service handles depends on how FeOS instantiates tonic services. Read `feos/src/setup.rs` and `feos/src/lib.rs` to understand the service trait objects.

### T055: Implement generic `handle_unary_request()`

**File**: `feos/nats/src/control.rs`

**Steps**:
```rust
async fn handle_unary_request(
    msg: async_nats::Message,
    authorizer: &Authorizer,
    dispatch_fn: impl AsyncFn(&str, &[u8]) -> Result<(ControlStatus, Vec<u8>)>,
) {
    // 1. Deserialize ControlEnvelope
    let envelope = match ControlEnvelope::decode(msg.payload.as_ref()) {
        Ok(e) => e,
        Err(e) => {
            reply_error(&msg, ControlStatus::BadRequest, &format!("invalid envelope: {e}")).await;
            return;
        }
    };

    // 2. Check authorization
    match authorizer.check(&envelope.principal_id, &envelope.groups, &envelope.service, &envelope.rpc) {
        AuthzDecision::Allow => {}
        AuthzDecision::Deny(reason) => {
            reply_error(&msg, ControlStatus::Unauthorized, &reason).await;
            return;
        }
    }

    // 3. Enforce deadline (T059)
    let deadline = if envelope.deadline_ms > 0 {
        Duration::from_millis(envelope.deadline_ms)
    } else {
        Duration::from_secs(30) // default
    };

    // 4. Dispatch to service implementation
    let result = tokio::time::timeout(deadline, dispatch_fn(&envelope.rpc, &envelope.payload)).await;

    match result {
        Ok(Ok((status, response_bytes))) => {
            // 5. Check response size (T058)
            if response_bytes.len() > 1_048_576 {
                reply_error(&msg, ControlStatus::PayloadTooLarge, "response exceeds 1 MiB").await;
                return;
            }
            reply_success(&msg, &envelope.correlation_id, response_bytes).await;
        }
        Ok(Err(e)) => {
            reply_error(&msg, ControlStatus::Error, &e.to_string()).await;
        }
        Err(_) => {
            reply_error(&msg, ControlStatus::Timeout, "request processing exceeded deadline").await;
        }
    }
}

async fn reply_success(msg: &async_nats::Message, correlation_id: &str, payload: Vec<u8>) {
    let response = ControlResponse {
        correlation_id: correlation_id.to_string(),
        status: ControlStatus::Ok as i32,
        error_message: String::new(),
        payload,
    };
    if let Some(ref reply) = msg.reply {
        let _ = msg.client.publish(reply.clone(), response.encode_to_vec().into()).await;
    }
}

async fn reply_error(msg: &async_nats::Message, status: ControlStatus, error: &str) {
    let response = ControlResponse {
        correlation_id: String::new(),
        status: status as i32,
        error_message: error.to_string(),
        payload: Vec::new(),
    };
    if let Some(ref reply) = msg.reply {
        let _ = msg.client.publish(reply.clone(), response.encode_to_vec().into()).await;
    }
}
```

### T056: Implement VM service proxy routing table

**File**: `feos/nats/src/proxy.rs`

**Steps**:
Create a dispatch function that maps snake_case RPC names to the corresponding tonic service method calls:

```rust
pub async fn dispatch_vm_request(
    vm_service: &VmServiceImpl, // or Arc<dyn VmService>
    rpc: &str,
    payload: &[u8],
) -> Result<(ControlStatus, Vec<u8>)> {
    match rpc {
        "create_vm" => {
            let req = CreateVmRequest::decode(payload)?;
            let resp = vm_service.create_vm(tonic::Request::new(req)).await?;
            Ok((ControlStatus::Ok, resp.into_inner().encode_to_vec()))
        }
        "get_vm" => {
            let req = GetVmRequest::decode(payload)?;
            let resp = vm_service.get_vm(tonic::Request::new(req)).await?;
            Ok((ControlStatus::Ok, resp.into_inner().encode_to_vec()))
        }
        // ... same pattern for all RPCs
        _ => Err(anyhow::anyhow!("unknown VM RPC: {rpc}")),
    }
}
```

The exact service trait and method signatures depend on how tonic generates the server trait. Read the generated code or the `VmService` trait in `feos/services/vm/`.

### T057: Handle all 13 unary VM RPCs

**File**: `feos/nats/src/proxy.rs`

**Steps**: Complete the routing table for all 13 unary VM RPCs:

| RPC Name | snake_case Subject | Request Type | Response Type |
|---|---|---|---|
| CreateVm | `create_vm` | CreateVmRequest | CreateVmResponse |
| StartVm | `start_vm` | StartVmRequest | StartVmResponse |
| GetVm | `get_vm` | GetVmRequest | VmInfo |
| DeleteVm | `delete_vm` | DeleteVmRequest | DeleteVmResponse |
| ListVms | `list_vms` | ListVmsRequest | ListVmsResponse |
| PingVm | `ping_vm` | PingVmRequest | PingVmResponse |
| ShutdownVm | `shutdown_vm` | ShutdownVmRequest | ShutdownVmResponse |
| PauseVm | `pause_vm` | PauseVmRequest | PauseVmResponse |
| ResumeVm | `resume_vm` | ResumeVmRequest | ResumeVmResponse |
| AttachDisk | `attach_disk` | AttachDiskRequest | AttachDiskResponse |
| DetachDisk | `detach_disk` | DetachDiskRequest | DetachDiskResponse |
| AttachNic | `attach_nic` | AttachNicRequest | AttachNicResponse |
| DetachNic | `detach_nic` | DetachNicRequest | DetachNicResponse |

Each follows the same decode→call→encode pattern from T056. Server-streaming RPCs (StreamVmEvents, StreamVmConsole) are NOT handled here — they go to WP12.

### T058: Response size check

**File**: `feos/nats/src/control.rs`

Already included in T055's `handle_unary_request()`. After getting the response bytes, check:
```rust
if response_bytes.len() > 1_048_576 { // 1 MiB
    reply_error(&msg, ControlStatus::PayloadTooLarge, "response exceeds 1 MiB NATS limit").await;
    return;
}
```

This handles EC-006 (very large gRPC responses like ListVms with hundreds of VMs).

### T059: Deadline enforcement

**File**: `feos/nats/src/control.rs`

Already included in T055's `handle_unary_request()`. Uses `tokio::time::timeout()`:
- `deadline_ms > 0` from envelope: use that value
- `deadline_ms == 0`: use default 30 seconds
- On timeout: reply with `ControlStatus::Timeout`

## Definition of Done

- [ ] `ControlIngress` subscribes to VM control subjects
- [ ] `ControlEnvelope` is deserialized and validated
- [ ] Authorization check runs before dispatch
- [ ] All 13 unary VM RPCs are proxied correctly
- [ ] Response size >1 MiB returns PAYLOAD_TOO_LARGE
- [ ] Deadline enforcement with configurable timeout
- [ ] Unknown RPC names return NOT_FOUND
- [ ] `cargo check --features nats` passes

## Risks

- **Tonic service trait access**: The biggest unknown is how to call the tonic service methods from the proxy. The service implementations are created in `feos/src/setup.rs`. We need either:
  - A trait object (`Arc<dyn VmService>`) passed to the control ingress
  - Direct access to the service struct
  - Read `feos/src/lib.rs` and `feos/src/setup.rs` to understand the pattern
- **Tonic Request construction**: Creating `tonic::Request::new()` bypasses tonic middleware/interceptors. This is intentional — NATS requests don't go through the TCP stack. But audit interceptors need to be handled separately (WP13).
- **Error mapping**: tonic `Status` errors need to be mapped to `ControlStatus` and `error_message`. A simple match on status code works.
