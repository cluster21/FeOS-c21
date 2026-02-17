# Contracts: NATS Control Transport for gRPC Protos

## Proto Files

### Transport Envelopes

- **`proto/v1/nats_control.proto`** — Request/reply envelope for control operations over NATS.
  - Package: `feos.nats.control.v1`
  - Messages: `ControlRequestEnvelope`, `ControlResponseEnvelope`
  - Enum: `ResponseStatus`

- **`proto/v1/nats_observability.proto`** — Log and metric event payload contracts for NATS telemetry.
  - Package: `feos.nats.observability.v1`
  - Messages: `LogTransportEvent`, `MetricTransportEvent`
  - Enum: `MetricType`

### Reused Business Payload Contracts

Existing gRPC protobuf definitions are used unchanged as request/response payloads serialized into envelope `payload` bytes:

| Proto file | Package | Service |
|---|---|---|
| `proto/v1/vm.proto` | `feos.vm.vmm.api.v1` | `VMService` |
| `proto/v1/container.proto` | `feos.container.v1` | `ContainerService` |
| `proto/v1/host.proto` | `feos.host.v1` | `HostService` |
| `proto/v1/image.proto` | `feos.image.vmm.api.v1` | `ImageService` |
| `proto/v1/task.proto` | `feos.task.v1` | `TaskService` |

No duplicate business-domain protobuf schemas are created in this feature.

## Generated Rust Modules

The `feos-proto` crate exposes generated modules behind the `nats` feature gate:

```rust
// Available unconditionally (existing):
feos_proto::vm_service
feos_proto::host_service
feos_proto::image_service
feos_proto::task_service
feos_proto::container_service

// Available with `nats` feature:
feos_proto::nats_control        // ControlRequestEnvelope, ControlResponseEnvelope, ResponseStatus
feos_proto::nats_observability  // LogTransportEvent, MetricTransportEvent, MetricType
```

Build with NATS support:

```bash
cargo build -p feos-proto --features nats
```

## Subject Mapping Convention

Control request subjects (request/reply):

- `feos.<node_id>.control.<service>.<method>`

Examples:

- `feos.node-a.control.vm.CreateVm`
- `feos.node-a.control.container.ListContainers`
- `feos.node-a.control.host.Hostname`
- `feos.node-a.control.image.PullImage`
- `feos.node-a.control.task.Wait`

Observability subjects:

- `feos.<node_id>.telemetry.logs`
- `feos.<node_id>.telemetry.metrics`

## Envelope Field Reference

### ControlRequestEnvelope

| Field | Type | Purpose |
|---|---|---|
| `request_id` | string | Stable identity for retries and dedup |
| `correlation_id` | string | End-to-end trace/correlation |
| `grpc_service` | string | Fully-qualified gRPC service name |
| `grpc_method` | string | gRPC method name |
| `deadline_unix_ms` | int64 | Client deadline (0 = server default) |
| `principal_id` | string | Authenticated caller identity (required) |
| `payload` | bytes | Serialized proto/v1 request message |
| `metadata` | map\<string,string\> | Non-business transport metadata |
| `created_at` | Timestamp | Request creation time |

### ControlResponseEnvelope

| Field | Type | Purpose |
|---|---|---|
| `request_id` | string | Echoed from request |
| `correlation_id` | string | Echoed from request |
| `status` | ResponseStatus | Terminal result code |
| `error_code` | string | Application error code (empty on success) |
| `error_message` | string | Human-readable error (empty on success) |
| `payload` | bytes | Serialized proto/v1 response message |
| `duplicate_suppressed` | bool | True if dedup cache returned prior result |
| `responded_at` | Timestamp | Response generation time |

### ResponseStatus Values

| Value | Meaning |
|---|---|
| `RESPONSE_STATUS_UNSPECIFIED` | Default/unset |
| `RESPONSE_STATUS_OK` | Success |
| `RESPONSE_STATUS_INVALID_REQUEST` | Malformed or unsupported request |
| `RESPONSE_STATUS_UNAUTHENTICATED` | Missing/invalid principal |
| `RESPONSE_STATUS_TIMEOUT` | Deadline exceeded |
| `RESPONSE_STATUS_TRANSPORT_UNAVAILABLE` | NATS transport error |
| `RESPONSE_STATUS_INTERNAL_ERROR` | Server-side failure |

### MetricType Values

| Value | Meaning |
|---|---|
| `METRIC_TYPE_UNSPECIFIED` | Default/unset |
| `METRIC_TYPE_COUNTER` | Monotonic counter |
| `METRIC_TYPE_GAUGE` | Point-in-time gauge |
| `METRIC_TYPE_HISTOGRAM` | Distribution/histogram |

## Compatibility Rules

- Existing gRPC request/response message payloads are serialized unchanged into envelope `payload` bytes.
- Transport metadata (identity, deadline, correlation) does not alter business payload semantics.
- Envelope versions are additive and backward-compatible within `v1`.
- Field numbers are stable; new fields use the next available number.

## Phase-1 Guardrails

| Condition | Response Status | Error Code | Behavior |
|-----------|----------------|------------|----------|
| Unknown service/method | `INVALID_REQUEST` | `UNKNOWN_METHOD` | Explicit rejection before dispatch |
| Payload exceeds 4 MiB | `INVALID_REQUEST` | `PAYLOAD_TOO_LARGE` | Rejected before decode |
| Streaming method called | `INVALID_REQUEST` | `STREAMING_UNSUPPORTED` | Explicit phase-1 rejection |
| Missing `principal_id` | `UNAUTHENTICATED` | `UNAUTHENTICATED` | Rejected before dispatch |
| Decode failure | `INVALID_REQUEST` | `DECODE_FAILED` | Response sent if reply subject exists |
| Deadline exceeded | `TIMEOUT` | `DEADLINE_EXCEEDED` | Checked before and during dispatch |

## Security Rules

- Control requests require authenticated principal identity (`principal_id`) in phase 1.
- Unauthenticated requests return `RESPONSE_STATUS_UNAUTHENTICATED` and are auditable via `nats.control.audit` tracing target.
- Fine-grained per-method authorization is deferred to a future phase.

## Reliability Rules

- At-least-once delivery assumptions apply.
- Clients retry using the same `request_id` for duplicate safety handling.
- Duplicate suppression is signaled via the `duplicate_suppressed` response field.
- Transport-level dedup window: configurable, default 120 seconds, max 10K entries.
- When JetStream is unavailable, outbound messages (telemetry, publish) are spooled to local disk (configurable, default 64 MiB max).
- Spooled records are replayed automatically on reconnection with exponential backoff and checkpoint-based resumption.

## Runtime Lifecycle

1. `NatsAdapter::try_init` — Connect to NATS, provision JetStream streams, initialize reliability layer
2. `start_ingress` — Subscribe to `feos.<node_id>.control.>` and start processing requests
3. `start_replay_watcher` — Monitor connectivity state and trigger spool replay on reconnect
4. Telemetry publishers (`LogPublisher`, `MetricPublisher`) are available for the runtime
5. `shutdown` — Abort background tasks, preserve spool records for next startup

## Deferred / Out-of-scope (Phase 1)

- Full streaming RPC transport parity (server-side, client-side, bidi streaming)
- Fine-grained per-method policy authorization
- Public multi-tenant exposure to untrusted clients
