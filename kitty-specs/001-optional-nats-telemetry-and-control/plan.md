# Implementation Plan: Optional NATS Telemetry and Control

**Branch**: `master` | **Date**: 2026-02-14 | **Spec**: `kitty-specs/001-optional-nats-telemetry-and-control/spec.md`
**Input**: Feature specification from `kitty-specs/001-optional-nats-telemetry-and-control/spec.md`

## Summary

Add two independent, Cargo feature-gated capabilities to FeOS:

**`otel` feature — Standalone OTel Observability**:
1. A new `feos-otel` crate providing an `OtelExporter` trait, OTel semantic convention constants, `TelemetryEvent` construction helpers, a `TelemetrySender` handle, and a consumer loop dispatching to registered exporters.
2. A built-in `StdoutJsonExporter` for development/debugging (OTLP-compatible JSON lines).
3. An OTel sink in `feos_logger` forwarding structured log entries to the OTel pipeline.
4. Usable independently without NATS.

**`nats` feature — NATS JetStream Backend** (depends on `otel`):
5. A `NatsJetStreamExporter` implementing `OtelExporter` that publishes telemetry to configurable NATS JetStream subjects.
6. Proxies the entire public gRPC API surface (~40 RPCs across VMService, ContainerService, HostService, ImageService) over NATS request/reply subjects.
7. Provides outage resilience via a bounded in-memory replay buffer.
8. Both features compile to zero overhead when their respective Cargo features are disabled.

## Technical Context

**Language/Version**: Rust (workspace edition 2021, current stable toolchain via rust-overlay)
**Primary Dependencies**:
- Existing: tonic 0.13, prost 0.13, tokio 1.47, log 0.4, chrono 0.4
- New (`otel` feature): `serde_json` (StdoutJsonExporter), `uuid` (event IDs)
- New (`nats` feature): `async-nats` (NATS client + JetStream), `toml` (config parsing), `glob-match` (authz patterns)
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
# New crate: feos-otel (standalone OTel layer, feature-gated behind "otel")
feos/otel/
├── Cargo.toml           # Minimal deps: prost, chrono, serde_json, uuid, tokio
├── src/
│   ├── lib.rs           # Public API: OtelExporter trait, TelemetrySender, consumer loop
│   ├── attributes.rs    # OTel semantic convention string constants
│   ├── events.rs        # TelemetryEvent construction helpers (log, lifecycle, audit, health)
│   ├── exporter.rs      # OtelExporter trait definition
│   ├── sender.rs        # TelemetrySender (cheaply cloneable, non-blocking mpsc handle)
│   ├── consumer.rs      # Consumer loop: receive from mpsc, dispatch to registered exporters
│   ├── config.rs        # OtelConfig: [otel] TOML section
│   └── stdout.rs        # StdoutJsonExporter: OTLP-compatible JSON lines to stdout

# New crate: feos-nats (NATS transport, feature-gated behind "nats", depends on feos-otel)
feos/nats/
├── Cargo.toml           # [dependencies] async-nats, feos-otel
├── src/
│   ├── lib.rs           # Public API: NatsBackend, NatsJetStreamExporter
│   ├── config.rs        # NatsBackendConfig, validation, TOML deserialization
│   ├── nats_exporter.rs # NatsJetStreamExporter implementing OtelExporter trait
│   ├── replay_buffer.rs # Bounded FIFO replay buffer
│   ├── control.rs       # NATS control ingress: subject subscriptions, request dispatch
│   ├── proxy.rs         # gRPC-to-NATS proxy: maps NATS requests to tonic clients
│   ├── streaming.rs     # Server-streaming RPC support over NATS
│   ├── authz.rs         # Authorization policy evaluation
│   ├── connectivity.rs  # Connection state machine, health events
│   └── subjects.rs      # SubjectBuilder: constructs all NATS subjects from config
├── tests/
│   ├── config_test.rs
│   ├── subjects_test.rs
│   ├── replay_buffer_test.rs
│   └── authz_test.rs

# New proto files (compiled by feos-proto build.rs)
proto/v1/
├── nats_telemetry.proto  # TelemetryEvent, extension payloads (used by both otel + nats)
└── nats_control.proto    # ControlEnvelope, StreamSetup (nats-only)

# Modified existing files
feos/proto/
├── Cargo.toml           # Add otel + nats features for proto compilation
├── build.rs             # Conditionally compile telemetry proto (otel), control proto (nats)
└── src/lib.rs           # Conditionally include otel/nats modules

feos/utils/src/feos_logger/
└── mod.rs               # Add optional mpsc::Sender<LogEntry> for OTel forwarding

feos/
├── Cargo.toml           # Add feos-otel + feos-nats deps (optional, feature-gated)
└── src/lib.rs           # Conditionally init OTel layer and/or NatsBackend

Cargo.toml               # Add feos-otel + feos-nats to workspace members, otel + nats features
```

**Structure Decision**: Two new crates — `feos/otel/` for the standalone OTel layer, `feos/nats/` for NATS transport. `feos-otel` has zero async-nats dependencies and provides the `OtelExporter` trait that `feos-nats` implements. The telemetry proto (`nats_telemetry.proto`) is shared by both via `feos-proto`'s `otel` feature, while the control proto is `nats`-only. The `feos_logger` modification is minimal: just an optional `mpsc::Sender<LogEntry>` channel, with no new dependencies on `feos-utils`.

## Parallel Work Analysis

### Independent Streams (can be worked concurrently)

1. **feos-otel crate** (OTel exporter trait, attributes, sender, consumer, stdout exporter) -- No NATS deps
2. **NATS Config + Subjects + Replay Buffer** -- No dependencies on OTel code
3. **Control Proto + Envelope** -- Depends only on proto definitions

### Sequential Dependencies

```
Proto definitions (telemetry proto gated on otel, control proto gated on nats)
│
├── feos-otel crate ── OtelExporter trait + TelemetrySender + consumer loop
│   ├── StdoutJsonExporter (parallel with NATS work)
│   └── Logger OTel sink (modify feos_logger) ── Integration in lib.rs (otel path)
│
└── NATS Config/Subjects ──┬── NatsJetStreamExporter (implements OtelExporter) ── needs feos-otel
                           │
                           ├── ReplayBuffer ── Wire into NatsJetStreamExporter
                           │
                           ├── Control Ingress ── gRPC Proxy ── Streaming Support
                           │
                           └── Connectivity/Health ── Wire into Exporter + Control

AuthZ ── Wire into Control Ingress

Integration in lib.rs ── Wire both otel + nats paths
```

### Critical Path

Proto definitions → feos-otel crate (exporter trait + sender) → Logger OTel sink → NatsJetStreamExporter → Integration in `lib.rs`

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
| `{prefix}.{node_id}.stream.{correlation_id}` | Ephemeral subject for server-streaming RPC data. Stream ends when a `StreamItem` with `is_final: true` is published. |

## gRPC-over-NATS Proxy Design

### Unary RPCs (request/reply)

1. Client publishes `ControlEnvelope` (containing serialized gRPC request + metadata) to `{prefix}.{node_id}.control.{service}.{rpc}` with a NATS reply subject.
2. Server deserializes envelope, checks authorization, deserializes inner request, calls the local tonic service.
3. Server serializes the gRPC response, wraps in `ControlResponse`, publishes to the reply subject.

### Server-Streaming RPCs

1. Client publishes `ControlEnvelope` to the control subject with a reply subject.
2. Server replies with a `StreamSetupResponse` containing an ephemeral `stream_subject`.
3. Server subscribes to the underlying tonic stream and publishes each item as a `StreamItem` to the `stream_subject`.
4. Server publishes a final `StreamItem` with `is_final: true` when the stream ends.
5. Client subscribes to `stream_subject` before sending the initial request (to avoid race).

### Bidirectional Streaming (StreamVmConsole) -- Out of Scope v1

Per spec, bidirectional streaming is deferred to a future version due to complexity of mapping to NATS subjects.

## Feature Gating Strategy

### Cargo Feature Definition

```toml
# Workspace Cargo.toml
[workspace.members]
# ... existing members ...
"feos/otel"
"feos/nats"

# feos/Cargo.toml
[features]
otel = ["dep:feos-otel", "feos-proto/otel"]
nats = ["otel", "dep:feos-nats", "feos-proto/nats"]

[dependencies]
feos-otel = { path = "otel", optional = true }
feos-nats = { path = "nats", optional = true }

# feos/otel/Cargo.toml — NO async-nats, NO opentelemetry SDK
[dependencies]
feos-proto = { workspace = true, features = ["otel"] }
prost = { workspace = true }
prost-types = { workspace = true }
tokio = { workspace = true }
chrono = { workspace = true }
uuid = { workspace = true }
serde_json = { workspace = true }
log = { workspace = true }

# feos/nats/Cargo.toml — depends on feos-otel
[dependencies]
feos-otel = { path = "../otel" }
feos-proto = { workspace = true, features = ["otel", "nats"] }
async-nats = { workspace = true }
# ... other nats-specific deps ...

# feos/proto/Cargo.toml
[features]
otel = []   # gates nats_telemetry.proto compilation
nats = []   # gates nats_control.proto compilation
```

### Code Organization

- `feos-otel` is a standalone crate: no `#[cfg]` internally, always fully compiled when depended upon
- `feos-nats` depends on `feos-otel` unconditionally; it is itself gated via `optional = true` in `feos/Cargo.toml`
- Module-level `#[cfg(feature = "otel")]` and `#[cfg(feature = "nats")]` in the `feos` binary crate for init/wiring
- `feos_logger` modification: always-compiled optional `mpsc::Sender<LogEntry>` field (no feature gate needed, just `Option<T>`)
- When only `otel` is enabled: OTel consumer loop dispatches to `StdoutJsonExporter` (or other non-NATS exporters)
- When `nats` is enabled (implies `otel`): `NatsJetStreamExporter` is registered as an additional exporter

## Complexity Tracking

No constitution violations to justify.
