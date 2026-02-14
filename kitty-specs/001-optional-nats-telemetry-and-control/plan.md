# Implementation Plan: Optional NATS Telemetry and Control

**Branch**: `master` | **Date**: 2026-02-14 | **Spec**: `kitty-specs/001-optional-nats-telemetry-and-control/spec.md`
**Input**: Feature specification from `kitty-specs/001-optional-nats-telemetry-and-control/spec.md`

## Summary

Add an optional, Cargo feature-gated NATS JetStream backend to FeOS that:
1. Streams all log output, VM/container lifecycle events, and gRPC audit trails as OTel-attributed protobuf `TelemetryEvent` messages to configurable NATS subjects.
2. Proxies the entire public gRPC API surface (~40 RPCs across VMService, ContainerService, HostService, ImageService) over NATS request/reply subjects.
3. Adds an OTel export sink to the existing `feos_logger` (keeping the logger intact) that forwards structured log records to the NATS telemetry pipeline.
4. Provides outage resilience via a bounded in-memory replay buffer.
5. Compiles to zero overhead when the `nats` Cargo feature is disabled.

## Technical Context

**Language/Version**: Rust (workspace edition 2021, current stable toolchain via rust-overlay)
**Primary Dependencies**:
- Existing: tonic 0.13, prost 0.13, tokio 1.47, log 0.4, chrono 0.4
- New (feature-gated): `async-nats` (NATS client + JetStream), `opentelemetry` + `opentelemetry-semantic-conventions` (attribute types only, not full SDK)
**Storage**: In-memory replay buffer (no new persistence)
**Testing**: `cargo test` (unit + integration), NixOS VM integration tests via `nix/vm.nix`
**Target Platform**: Linux (x86_64-unknown-linux-musl, static linking)
**Project Type**: Multi-crate Rust workspace (9 members)
**Performance Goals**: 1,000 telemetry events/sec sustained; control round-trip < 10s; 99% telemetry latency < 5s
**Constraints**: Zero overhead when feature disabled; NATS message size limit ~1 MiB; replay buffer max 1 GiB
**Scale/Scope**: 5 gRPC services, ~40 RPCs to proxy, ~5 telemetry event kinds

## Constitution Check

*No constitution file exists. Section skipped.*

## Project Structure

### Documentation (this feature)

```
kitty-specs/001-optional-nats-telemetry-and-control/
├── plan.md              # This file
├── spec.md              # Feature specification
├── research.md          # Phase 0: Architectural decisions
├── data-model.md        # Phase 1: Entity definitions
├── quickstart.md        # Phase 1: Validation walkthrough
├── contracts/
│   ├── README.md        # Subject mapping and versioning strategy
│   ├── telemetry-v1.proto  # Telemetry event protobuf contract
│   └── nats-control-v1.proto  # Control envelope protobuf contract
└── tasks.md             # Phase 2 output (NOT created by /spec-kitty.plan)
```

### Source Code (repository root)

```
# New crate: feos-nats (feature-gated workspace member)
feos/nats/
├── Cargo.toml           # [dependencies] async-nats, feature = "nats"
├── src/
│   ├── lib.rs           # Public API: NatsBackend, TelemetrySender, no-op stubs
│   ├── config.rs        # NatsBackendConfig, validation, TOML deserialization
│   ├── telemetry.rs     # TelemetrySender, TelemetryPublisher, consumer loop
│   ├── replay_buffer.rs # Bounded FIFO replay buffer
│   ├── control.rs       # NATS control ingress: subject subscriptions, request dispatch
│   ├── proxy.rs         # gRPC-to-NATS proxy: maps NATS requests to tonic clients
│   ├── streaming.rs     # Server-streaming and bidirectional RPC support over NATS
│   ├── authz.rs         # Authorization policy evaluation
│   ├── connectivity.rs  # Connection state machine, health events
│   ├── otel_mapping.rs  # OTel semantic convention attribute builders
│   └── subjects.rs      # SubjectBuilder: constructs all NATS subjects from config
├── tests/
│   ├── config_test.rs
│   ├── subjects_test.rs
│   ├── replay_buffer_test.rs
│   └── authz_test.rs

# New proto files (compiled by feos-proto build.rs)
proto/v1/
├── nats_telemetry.proto  # TelemetryEvent, extension payloads
└── nats_control.proto    # ControlEnvelope, StreamSetup

# Modified existing files
feos/proto/
├── Cargo.toml           # Add nats proto compilation (feature-gated)
├── build.rs             # Conditionally compile nats_*.proto when feature enabled
└── src/lib.rs           # Conditionally include nats modules

feos/utils/src/feos_logger/
├── mod.rs               # Add OTel sink channel (feature-gated)
└── otel_sink.rs         # NEW: OTel attribute enrichment, forward to TelemetrySender

feos/
├── Cargo.toml           # Add feos-nats dep (optional, feature-gated)
└── src/lib.rs           # Conditionally init NatsBackend, wire telemetry + control

Cargo.toml               # Add feos-nats to workspace members, add nats feature
```

**Structure Decision**: New `feos/nats/` crate isolates all NATS code as an optional workspace member. This follows the existing pattern of service-specific crates under `feos/services/`. The `feos_logger` OTel sink lives in `feos/utils/` since it extends the existing logger. Proto files go in `proto/v1/` alongside existing protos, compiled conditionally by `feos-proto`.

## Parallel Work Analysis

### Independent Streams (can be worked concurrently)

1. **Config + Subjects + Replay Buffer** (foundation) -- No dependencies on other new code
2. **Telemetry Proto + OTel Mapping** -- Depends only on proto definitions
3. **Control Proto + Envelope** -- Depends only on proto definitions

### Sequential Dependencies

```
Config/Subjects ──┬── TelemetrySender/Publisher ── OTel Logger Sink ── Integration in lib.rs
                  │
                  ├── ReplayBuffer ── Wire into TelemetryPublisher
                  │
                  ├── Control Ingress ── gRPC Proxy ── Streaming Support ── Integration in lib.rs
                  │
                  └── Connectivity/Health ── Wire into Telemetry + Control
                  
AuthZ ── Wire into Control Ingress

Proto definitions ── All code that uses generated types
```

### Critical Path

Proto definitions → Config → TelemetrySender → Control Ingress → gRPC Proxy → Integration in `lib.rs`

## NATS Subject Hierarchy

All subjects follow `{prefix}.{node_id}.{category}.{detail}`:

### Telemetry (JetStream streams)

| Subject Pattern | Purpose | Message Type |
|---|---|---|
| `{prefix}.{node_id}.telemetry.logs` | FeOS log output | TelemetryEvent (LOG) |
| `{prefix}.{node_id}.telemetry.lifecycle.vm.{vm_id}` | VM state transitions | TelemetryEvent (LIFECYCLE) |
| `{prefix}.{node_id}.telemetry.lifecycle.container.{container_id}` | Container state transitions | TelemetryEvent (LIFECYCLE) |
| `{prefix}.{node_id}.telemetry.audit` | gRPC request audit trail | TelemetryEvent (AUDIT) |
| `{prefix}.{node_id}.telemetry.health` | Backend health + buffer overflow | TelemetryEvent (HEALTH) |

JetStream stream wildcard: `{prefix}.*.telemetry.>` captures all telemetry from all nodes.

### Control (request/reply)

| Subject Pattern | Purpose | Request/Response Types |
|---|---|---|
| `{prefix}.{node_id}.control.vm.{rpc}` | VM service RPCs | ControlEnvelope wrapping existing proto messages |
| `{prefix}.{node_id}.control.container.{rpc}` | Container service RPCs | ControlEnvelope wrapping existing proto messages |
| `{prefix}.{node_id}.control.host.{rpc}` | Host service RPCs | ControlEnvelope wrapping existing proto messages |
| `{prefix}.{node_id}.control.image.{rpc}` | Image service RPCs | ControlEnvelope wrapping existing proto messages |

RPC name mapping (examples):
- `CreateVm` → `create_vm`
- `StreamVmEvents` → `stream_vm_events` (returns stream_subject in reply)
- `ListContainers` → `list_containers`

### Streaming (ephemeral subjects for server-streaming RPCs)

| Subject Pattern | Purpose |
|---|---|
| `{prefix}.{node_id}.stream.{correlation_id}` | Ephemeral subject for server-streaming RPC data |
| `{prefix}.{node_id}.stream.{correlation_id}.done` | Stream completion signal |

## gRPC-over-NATS Proxy Design

### Unary RPCs (request/reply)

1. Client publishes `ControlEnvelope` (containing serialized gRPC request + metadata) to `{prefix}.{node_id}.control.{service}.{rpc}` with a NATS reply subject.
2. Server deserializes envelope, checks authorization, deserializes inner request, calls the local tonic service.
3. Server serializes the gRPC response, wraps in `ControlEnvelope`, publishes to the reply subject.

### Server-Streaming RPCs

1. Client publishes `ControlEnvelope` to the control subject with a reply subject.
2. Server replies with a `StreamSetupResponse` containing an ephemeral `stream_subject`.
3. Server subscribes to the underlying tonic stream and publishes each item to the `stream_subject`.
4. Server publishes a completion marker to `{stream_subject}.done` when the stream ends.
5. Client subscribes to `stream_subject` before sending the initial request (to avoid race).

### Bidirectional Streaming (StreamVmConsole) -- Out of Scope v1

Per spec, bidirectional streaming is deferred to a future version due to complexity of mapping to NATS subjects.

## Feature Gating Strategy

### Cargo Feature Definition

```toml
# Workspace Cargo.toml
[workspace.features]
nats = []

# feos/Cargo.toml
[features]
nats = ["feos-nats", "feos-utils/nats", "feos-proto/nats"]

[dependencies]
feos-nats = { path = "nats", optional = true }

# feos/utils/Cargo.toml
[features]
nats = ["dep:opentelemetry", "dep:opentelemetry-semantic-conventions"]

# feos/proto/Cargo.toml
[features]
nats = []
```

### Code Organization

- Module-level `#[cfg(feature = "nats")]` on `mod nats;` declarations
- No-op `TelemetrySender` stub when feature disabled (zero-cost, compiles away)
- `feos_logger` OTel sink conditionally compiled; when absent, logger works exactly as today
- Integration in `feos/src/lib.rs` uses `#[cfg(feature = "nats")]` blocks for init/wiring

## Complexity Tracking

No constitution violations to justify.
