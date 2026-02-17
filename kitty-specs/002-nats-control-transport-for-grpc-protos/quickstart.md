# Quickstart: NATS Control Transport for gRPC Protos

## Prerequisites

1. Implementation branch is based on the 001 observability landing baseline.
2. NATS server with JetStream enabled is available.
3. FeOS is built with NATS feature enabled.
4. A trusted client identity is provisioned for NATS control requests.

## 1) Build Matrix Validation

Run both configurations:

```bash
cargo build --workspace
cargo build --workspace --features nats
```

Expected:
- Build succeeds in both modes.
- No NATS runtime behavior is present when feature is disabled.

## 2) Start NATS and FeOS

Start NATS with JetStream:

```bash
nats-server -js
```

Configure FeOS with authenticated-only NATS enabled (example keys omitted), then start FeOS.

Expected:
- gRPC endpoints remain available.
- NATS transport initialization succeeds for authenticated mode.

## 3) Validate Control Request/Response Over NATS

Send a control request envelope for one method from each service family, for example:

- VM: `create_vm`, `list_vms`
- Container: `create_container`, `list_containers`
- Host: `hostname`, `get_version_info`
- Image: `pull_image`, `list_images`
- Task: `wait`

Expected:
- Response envelopes contain terminal status and correctly typed payload bytes.
- Functional outcomes match equivalent gRPC calls.

## 4) Validate Retry + Duplicate Safety

1. Send request with `request_id = X`.
2. Retry same request with same `request_id = X`.

Expected:
- Duplicate side effects are suppressed or safely reconciled.
- Response indicates duplicate handling behavior where applicable.

## 5) Validate Authenticated-Only Access

Attempt request with missing/invalid authenticated principal metadata.

Expected:
- Request is rejected with unauthenticated status.
- Rejection is auditable.

## 6) Validate Log and Metric Transport

Subscribe to:

- `feos.<node_id>.telemetry.logs`
- `feos.<node_id>.telemetry.metrics`

Trigger normal control and workload activity.

Expected:
- Log and metric events are published with correlation metadata when available.

## 7) Validate Offline Spool + Replay

1. Stop NATS while FeOS continues handling operations.
2. Generate additional control activity and telemetry.
3. Restart NATS.

Expected:
- During outage, spool file grows within configured bounds.
- After reconnect, buffered records replay to JetStream.
- Replay completion is observable and no process crash occurs.

## 8) Regression Check for gRPC Parity

Run existing gRPC workflow tests with NATS enabled and disabled.

Expected:
- No critical regressions in existing gRPC behavior.
- NATS remains additive.
