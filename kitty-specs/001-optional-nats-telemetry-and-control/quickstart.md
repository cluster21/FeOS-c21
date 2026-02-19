# Quickstart: Validating NATS Telemetry and Control

## Prerequisites

1. FeOS built with the `nats` feature: `cargo build --features nats`
2. A running NATS server with JetStream enabled: `nats-server -js`
3. NATS CLI (`nats`) for subscribing and publishing

## 1. Validate Telemetry Streaming

### 1.1 Configure FeOS with NATS enabled

Create `/etc/feos/config.toml`:
```toml
[nats]
enabled = true
servers = ["nats://localhost:4222"]
subject_prefix = "feos"
node_id = "test-node"
```

### 1.2 Start FeOS

```bash
feos --config /etc/feos/config.toml
```

Expected: FeOS boots normally. Log output includes "NATS backend connected" message.

### 1.3 Subscribe to all telemetry

```bash
nats sub "feos.test-node.telemetry.>"
```

Expected: Log events appear as `TelemetryEvent` protobuf messages on `feos.test-node.telemetry.logs`. Each message contains OTel attributes (`service.name=feos`, `service.instance.id=test-node`).

### 1.4 Trigger VM lifecycle events

Via gRPC (using grpcurl or feos-cli):
```bash
feos-cli vm create --image docker.io/library/alpine:latest --cpus 1 --memory 512
```

Expected: Lifecycle events appear on `feos.test-node.telemetry.lifecycle.vm.<vm_id>` with `LifecyclePayload` showing state transitions (CREATING -> CREATED).

### 1.5 Verify audit events

Any gRPC call should produce an audit event:
```bash
nats sub "feos.test-node.telemetry.audit"
# In another terminal:
feos-cli host hostname
```

Expected: `AuditPayload` with `service=host`, `rpc=Hostname`, `source=grpc`, `outcome=success`.

## 2. Validate Control Over NATS

### 2.1 Unary RPC: List VMs

```bash
# Publish a ControlEnvelope to the list_vms subject
# (In practice, use a client library that constructs the protobuf envelope)
nats req "feos.test-node.control.vm.list_vms" \
  --raw <serialized-ControlEnvelope-with-ListVmsRequest>
```

Expected: Reply contains `ControlResponse` with status OK and serialized `ListVmsResponse` payload.

### 2.2 Unary RPC: Get Host Info

```bash
nats req "feos.test-node.control.host.hostname" \
  --raw <serialized-ControlEnvelope-with-HostnameRequest>
```

Expected: Reply contains `ControlResponse` with `HostnameResponse` payload.

### 2.3 Server-Streaming RPC: Stream VM Events

```bash
# 1. Subscribe to the stream subject (must subscribe BEFORE request)
nats sub "feos.test-node.stream.*" &

# 2. Send request
nats req "feos.test-node.control.vm.stream_vm_events" \
  --raw <serialized-ControlEnvelope-with-StreamVmEventsRequest>
```

Expected: Reply is a `StreamSetupResponse` with `stream_subject`. Subsequent VM events appear on that subject as `StreamItem` messages.

## 3. Validate Outage Resilience

### 3.1 Stop NATS server

```bash
# While FeOS is running and producing telemetry:
nats-server --signal stop
```

Expected: FeOS continues operating normally. Log output includes "NATS disconnected, buffering events" message. Health event emitted when reconnected.

### 3.2 Restart NATS server

```bash
nats-server -js
```

Expected: FeOS reconnects. Buffered events are replayed to JetStream. Health event shows CONNECTED state. Subscribe to telemetry to verify replayed events arrive.

## 4. Validate Feature Gating

### 4.1 Build without nats feature

```bash
cargo build
# (no --features nats)
```

Expected: Builds successfully. Binary size is within 1% of baseline. No `async-nats` dependency in the dependency tree.

### 4.2 Run without nats feature

```bash
./target/debug/feos
```

Expected: FeOS runs identically to current behavior. No NATS-related log messages. All gRPC services work over TCP.

## 5. Validate Authorization

### 5.1 Configure policy mode

```toml
[nats]
enabled = true
servers = ["nats://localhost:4222"]

[nats.authz]
mode = "policy"
policy_path = "/etc/feos/authz-policy.toml"
```

Policy file `/etc/feos/authz-policy.toml`:
```toml
[[rules]]
principal_id = "admin-*"
services = ["*"]
rpcs = ["*"]
effect = "allow"

[[rules]]
principal_id = "viewer-*"
services = ["vm", "container", "host"]
rpcs = ["get_*", "list_*", "hostname", "get_*"]
effect = "allow"

[[rules]]
principal_id = "*"
services = ["*"]
rpcs = ["*"]
effect = "deny"
```

### 5.2 Test allowed request

Send a `ControlEnvelope` with `principal_id = "admin-alice"`:
Expected: Request proceeds normally.

### 5.3 Test denied request

Send a `ControlEnvelope` with `principal_id = "viewer-bob"` to `control.vm.create_vm`:
Expected: `ControlResponse` with status `UNAUTHORIZED`. Audit event emitted with `outcome=denied`.

### 5.4 Test no principal

Send a `ControlEnvelope` with empty `principal_id`:
Expected: `ControlResponse` with status `UNAUTHORIZED` (principal_required or policy mode).
