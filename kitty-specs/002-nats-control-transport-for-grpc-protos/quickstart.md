# Quickstart: NATS Control Transport for gRPC Protos

## Prerequisites

1. Implementation branch is based on the 001 observability landing baseline.
2. NATS server with JetStream enabled is available (for runtime testing).
3. FeOS is built with NATS feature enabled.
4. A trusted client identity is provisioned for NATS control requests.

## 1) Build Matrix Validation

Run all configurations:

```bash
# Baseline (no NATS)
cargo build --workspace
cargo test --workspace

# NATS feature enabled
cargo build -p feos-nats
cargo build -p feos --features nats
cargo test -p feos-nats
```

Expected:
- All builds succeed in both modes.
- All `feos-nats` tests pass (unit + integration).
- No NATS runtime behavior is present when feature is disabled.
- Workspace tests pass (any host_test failures are environment-specific, not NATS-related).

## 2) Start NATS and FeOS

Start NATS with JetStream:

```bash
nats-server -js
```

Configure FeOS with authenticated-only NATS enabled. Example JSON config structure:

```json
{
  "enabled": true,
  "servers": ["nats://localhost:4222"],
  "node_id": "node-a",
  "subject_prefix": "feos",
  "jetstream_stream": "FEOS",
  "request_timeout_ms": 5000,
  "dedup_window_seconds": 120,
  "spool_path": "/var/lib/feos/nats-spool",
  "spool_max_bytes": 67108864,
  "auth": {
    "mode": "userpass",
    "credentials_ref": "/etc/feos/nats-creds",
    "required": true
  }
}
```

Then start FeOS. On startup you should see logs:
- `NATS: Transport adapter initialized successfully`
- `NATS: Control ingress pipeline started`
- `NATS: Replay watcher started`
- `Main: NATS log publisher ready`
- `Main: NATS metric publisher ready`

Expected:
- gRPC endpoints remain available on port 1337.
- NATS transport initialization succeeds for authenticated mode.
- If NATS is unreachable, startup still completes (gRPC continues, NATS error logged).

## 3) Validate Control Request/Response Over NATS

Send a `ControlRequestEnvelope` (protobuf-encoded) to the node's control subject for one method from each service family:

| Service | Subject | Example Methods |
|---------|---------|-----------------|
| VM | `feos.node-a.control.vm.CreateVm` | `CreateVm`, `ListVms`, `GetVm` |
| Container | `feos.node-a.control.container.ListContainers` | `CreateContainer`, `ListContainers` |
| Host | `feos.node-a.control.host.Hostname` | `Hostname`, `GetVersionInfo`, `GetMemory` |
| Image | `feos.node-a.control.image.ListImages` | `PullImage`, `ListImages` |
| Task | `feos.node-a.control.task.Wait` | `Create`, `Start`, `Wait` |

Expected:
- Response envelopes contain terminal status (`RESPONSE_STATUS_OK`) and correctly typed payload bytes.
- Functional outcomes match equivalent gRPC calls.

## 4) Validate Retry + Duplicate Safety

1. Send request with `request_id = X`.
2. Retry same request with same `request_id = X` within the dedup window (default 120s).

Expected:
- Duplicate side effects are suppressed.
- Response has `duplicate_suppressed = true` with the cached result.
- After dedup window expires, the request is treated as new.

## 5) Validate Authenticated-Only Access

Attempt request with missing/invalid `principal_id`:

```
principal_id: ""    -> RESPONSE_STATUS_UNAUTHENTICATED
principal_id: "  "  -> RESPONSE_STATUS_UNAUTHENTICATED
```

Expected:
- Request is rejected with `RESPONSE_STATUS_UNAUTHENTICATED`.
- Rejection is auditable (visible in `nats.control.audit` tracing target).

## 6) Validate Phase-1 Guardrails

### Unknown Methods

Send a request to a non-existent method (e.g. `grpc_method: "FooBar"`):

Expected: `RESPONSE_STATUS_INVALID_REQUEST` with error code `UNKNOWN_METHOD`.

### Oversized Payloads

Send a request with payload exceeding 4 MiB:

Expected: `RESPONSE_STATUS_INVALID_REQUEST` with error code `PAYLOAD_TOO_LARGE`.

### Streaming Methods

Send a request for a streaming method (e.g. `StreamVmEvents`):

Expected: `RESPONSE_STATUS_INVALID_REQUEST` with error code `STREAMING_UNSUPPORTED` and message mentioning "phase 1".

## 7) Validate Log and Metric Transport

Subscribe to:

- `feos.<node_id>.telemetry.logs` — receives `LogTransportEvent` protobuf messages
- `feos.<node_id>.telemetry.metrics` — receives `MetricTransportEvent` protobuf messages

Trigger normal control and workload activity.

Expected:
- Log and metric events are published with correlation metadata (`correlation_id`) when emitted during control request processing.
- Events include `event_id`, `timestamp`, `node_id`, and relevant attributes.

## 8) Validate Offline Spool + Replay

1. Stop NATS while FeOS continues handling operations.
2. Generate additional control activity and telemetry.
3. Restart NATS.

Expected:
- During outage, spool file grows within configured bounds (default 64 MiB max).
- After reconnect, buffered records replay to JetStream with checkpoint-based resumption.
- Replay completion is logged: `NATS Replay: Completed`.
- No process crash or data corruption occurs.

## 9) Regression Check for gRPC Parity

Run existing gRPC workflow tests with and without NATS:

```bash
cargo test --workspace                  # without NATS
cargo test --workspace --features nats  # with NATS
```

Expected:
- No critical regressions in existing gRPC behavior.
- NATS remains additive — enabling NATS does not alter gRPC outcomes.
- The same integration test results appear in both modes.

## Operational Notes

- **Auth requirement**: Phase 1 requires `principal_id` on every control request. Fine-grained per-method authorization is deferred to a future phase.
- **Outage replay**: Spooled records are persisted to disk and survive process restarts. Replay is triggered automatically on NATS reconnect.
- **Streaming RPC**: Not supported in phase 1. All streaming methods return explicit `STREAMING_UNSUPPORTED` errors.
- **Shutdown**: The adapter gracefully aborts background tasks during FeOS shutdown. Spool records are preserved for next startup.
