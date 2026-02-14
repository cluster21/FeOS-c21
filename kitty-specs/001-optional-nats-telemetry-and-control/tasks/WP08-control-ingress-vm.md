---
work_package_id: WP08
title: 'Control Ingress: Unary VM RPCs'
lane: planned
dependencies: []
subtasks: [T040, T041, T042, T043, T044, T045]
history:
- date: '2026-02-14'
  action: created
  agent: claude
---

# WP08: Control Ingress — Unary VM RPCs

**Objective**: Implement the NATS control ingress that subscribes to control subjects, deserializes `ControlEnvelope` messages, checks authorization, dispatches to tonic service implementations, and returns `ControlResponse` messages. Start with the VM service as the pattern, handling all 13 unary RPCs.

**Implementation command**: `spec-kitty implement WP08 --base WP07`

## Context

The control ingress is the server-side component that receives gRPC-over-NATS requests. It subscribes to NATS subjects like `feos.{node_id}.control.vm.*`, deserializes the `ControlEnvelope`, checks authorization (WP07), extracts and deserializes the inner protobuf payload, calls the tonic service, serializes the response, and publishes a `ControlResponse` to the NATS reply subject.

**Architecture decision** (from research.md): In-process proxy. We call tonic service trait methods directly, not via a loopback TCP connection. The tonic service implementations (e.g., `VmApiHandler`) are already instantiated in `setup.rs` — we need access to the same `mpsc::Sender<VmCommand>` channels.

**Key source files to read**:
- `feos/src/setup.rs` — how services are initialized, the `mpsc::Sender` pattern
- `feos/services/vm-service/src/api.rs` — `VmApiHandler` implements the tonic `VmService` trait
- `feos/proto/src/lib.rs` — proto module layout
- `proto/v1/vm.proto` — all VM RPC signatures

## Subtasks

### T040: Implement `ControlIngress`

**File**: `feos/nats/src/control.rs`

**Steps**:
1. Define:
```rust
pub struct ControlIngress {
    client: async_nats::Client,
    subjects: SubjectBuilder,
    authorizer: Authorizer,
    // Service handles will be added per-service
    vm_proxy: Option<VmProxy>,
    container_proxy: Option<ContainerProxy>,
    host_proxy: Option<HostProxy>,
    image_proxy: Option<ImageProxy>,
}
```
2. Constructor: `pub fn new(client: async_nats::Client, subjects: SubjectBuilder, authorizer: Authorizer) -> Self`
3. `pub fn set_vm_proxy(&mut self, proxy: VmProxy)` — called during wiring
4. `pub async fn start(&self) -> Result<()>`:
   - Subscribe to all registered control subjects
   - Spawn a handler task per subscription
   - Each handler loops on `subscription.next()`, calling `handle_request()`

### T041: Implement generic `handle_unary_request()`

**Purpose**: The common request handling pipeline shared by all unary RPCs.

**Steps**:
1. `async fn handle_unary_request(&self, msg: async_nats::Message)`:
2. Pipeline:
   ```
   a. Deserialize ControlEnvelope from msg.payload (prost::Message::decode)
   b. Validate envelope: service, rpc, correlation_id present
   c. Check authorization: self.authorizer.check(&envelope)
      → If denied: publish ControlResponse { status: UNAUTHORIZED, error_message }
   d. Route to service proxy based on envelope.service:
      → "vm" → self.vm_proxy.handle(&envelope)
      → "container" → self.container_proxy.handle(&envelope)
      → etc.
      → unknown service → ControlResponse { status: NOT_FOUND }
   e. Check response size (T044)
   f. Publish ControlResponse to msg.reply subject
   ```
3. Error handling: Any panic/error in the pipeline catches and returns ControlResponse { status: ERROR, error_message }

### T042: Implement VM service proxy

**File**: `feos/nats/src/proxy.rs`

**Purpose**: Maps RPC names to actual tonic service calls for VMService.

**Steps**:
1. Define:
```rust
pub struct VmProxy {
    tx: mpsc::Sender<VmCommand>,
}
```
2. The `VmApiHandler` in `feos/services/vm-service/src/api.rs` wraps an `mpsc::Sender<VmCommand>`. We need the same sender. During initialization (WP12), we'll clone the sender and pass it here.
3. Alternatively, hold a reference to the `VmApiHandler` directly and call its tonic trait methods. This is cleaner since tonic generates:
```rust
impl VmService for VmApiHandler {
    async fn create_vm(&self, request: Request<CreateVmRequest>) -> Result<Response<CreateVmResponse>, Status>;
    // ...
}
```
4. The proxy pattern:
```rust
impl VmProxy {
    pub async fn handle_unary(&self, rpc: &str, payload: &[u8]) -> Result<Vec<u8>, ControlStatus> {
        match rpc {
            "create_vm" => self.dispatch::<CreateVmRequest, CreateVmResponse>(payload, |handler, req| handler.create_vm(req)).await,
            "start_vm" => self.dispatch::<StartVmRequest, StartVmResponse>(payload, |handler, req| handler.start_vm(req)).await,
            // ... etc
            _ => Err(ControlStatus::NotFound),
        }
    }
}
```
5. Generic dispatch helper:
```rust
async fn dispatch<Req, Resp>(&self, payload: &[u8], f: impl AsyncFn) -> Result<Vec<u8>, ControlStatus>
where
    Req: prost::Message + Default,
    Resp: prost::Message,
{
    let request = Req::decode(payload).map_err(|_| ControlStatus::BadRequest)?;
    let tonic_request = tonic::Request::new(request);
    let response = f(tonic_request).await.map_err(|status| /* map tonic Status to ControlStatus */)?;
    Ok(response.into_inner().encode_to_vec())
}
```

### T043: Handle all 13 unary VM RPCs

**Purpose**: Wire all VM RPCs into the routing table.

**RPC mapping** (proto RPC name → snake_case subject name):

| Proto RPC | Subject RPC Name | Request Type | Response Type |
|---|---|---|---|
| CreateVm | create_vm | CreateVmRequest | CreateVmResponse |
| StartVm | start_vm | StartVmRequest | StartVmResponse |
| GetVm | get_vm | GetVmRequest | VmInfo |
| DeleteVm | delete_vm | DeleteVmRequest | DeleteVmResponse |
| ListVms | list_vms | ListVmsRequest | ListVmsResponse |
| PingVm | ping_vm | PingVmRequest | PingVmResponse |
| ShutdownVm | shutdown_vm | ShutdownVmRequest | ShutdownVmResponse |
| PauseVm | pause_vm | PauseVmRequest | PauseVmResponse |
| ResumeVm | resume_vm | ResumeVmRequest | ResumeVmResponse |
| AttachDisk | attach_disk | AttachDiskRequest | AttachDiskResponse |
| DetachDisk | detach_disk | DetachDiskRequest | DetachDiskResponse |
| AttachNic | attach_nic | AttachNicRequest | AttachNicResponse |
| DetachNic | detach_nic | DetachNicRequest | DetachNicResponse |

Note: StreamVmEvents and StreamVmConsole are handled in WP10 (streaming).

### T044: Response size check

**Purpose**: NATS has a default max payload of ~1 MiB. Reject responses that exceed this.

**Steps**:
1. After serializing the response, check `response_bytes.len()`:
   - If > 1_000_000 (conservative limit below NATS default): return `ControlResponse { status: PAYLOAD_TOO_LARGE }`
2. Make the limit configurable (could be a field on ControlIngress)

### T045: Deadline enforcement

**Purpose**: If a control request specifies a `deadline_ms`, enforce it.

**Steps**:
1. If `envelope.deadline_ms > 0`:
   - Wrap the service call in `tokio::time::timeout(Duration::from_millis(envelope.deadline_ms), service_call)`
   - On timeout: return `ControlResponse { status: TIMEOUT }`
2. If `deadline_ms == 0`: use default 30 seconds

## Definition of Done

- [ ] `ControlIngress` subscribes to VM control subjects
- [ ] `ControlEnvelope` is correctly deserialized from NATS messages
- [ ] Authorization check runs before dispatch
- [ ] All 13 unary VM RPCs are routed and dispatched correctly
- [ ] Responses are correctly serialized into `ControlResponse`
- [ ] PAYLOAD_TOO_LARGE returned for oversized responses
- [ ] TIMEOUT returned when deadline exceeded
- [ ] BAD_REQUEST for malformed envelopes
- [ ] NOT_FOUND for unknown RPCs

## Risks

- **Tonic trait access**: The tonic-generated service trait methods take `Request<T>` and return `Result<Response<T>, Status>`. We need to construct `Request::new()` from deserialized payloads — this should work but verify metadata/extensions are handled.
- **Service handle sharing**: We need the same `mpsc::Sender` or `ApiHandler` instance used by the TCP server. This requires passing it through during initialization.
