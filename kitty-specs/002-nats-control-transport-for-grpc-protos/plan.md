# Implementation Plan: NATS Control Transport for gRPC Protos

**Branch**: `main` | **Date**: 2026-02-17 | **Spec**: `kitty-specs/002-nats-control-transport-for-grpc-protos/spec.md`  
**Input**: Feature specification from `kitty-specs/002-nats-control-transport-for-grpc-protos/spec.md`

## Summary

Deliver a feature-gated, in-process NATS transport that operates alongside existing gRPC endpoints. The NATS path uses all existing gRPC protobuf request/response definitions as canonical payloads, adds authenticated-only access for trusted internal/external control-plane clients, and delivers logs/metrics into NATS.

Phase 1 scope is request/response only. Reliability combines JetStream durability while connected with a local disk-backed buffer when disconnected, plus hybrid duplicate safety (transport dedup window and endpoint idempotency safeguards).

## Technical Context

**Language/Version**: Rust 2021 workspace (current project baseline)  
**Primary Dependencies**: existing `tokio`, `tonic`, `prost`, `feos-proto`; new NATS dependencies (`async-nats` JetStream client + supporting serialization/config crates)  
**Storage**: JetStream streams (remote durable transport) + local disk spool file for offline buffering  
**Testing**: `cargo test`, feature-matrix builds, integration tests for request/reply mapping, replay behavior, auth rejection, and gRPC parity  
**Target Platform**: Linux hosts running FeOS services (same runtime as existing gRPC server)  
**Project Type**: Multi-crate Rust workspace with service binaries and shared proto crate  
**Performance Goals**: At least 99% of accepted control requests return terminal response within configured timeout under normal conditions; at least 95% log/metric events visible to subscribers within 5 seconds  
**Constraints**: NATS is additive and optional, gRPC behavior must not regress, phase 1 excludes streaming parity, access control is authenticated-only, implementation starts from the 001 observability branch baseline  
**Scale/Scope**: All gRPC proto definitions in `proto/v1/` are transportable through NATS request/reply payload envelopes; logging + metrics telemetry published to NATS

## Constitution Check

*No constitution file found at `/.kittify/memory/constitution.md` at time of planning. If a constitution is added later, re-run `/spec-kitty.analyze` to check alignment.*

Pre-design gates for this feature:

- **Gate A (Baseline alignment)**: Implementation branch must include outputs from `001-opentelemetry-observability-infrastructure` before NATS integration work starts.
- **Gate B (Transport safety)**: gRPC remains active and behaviorally unchanged when NATS is enabled.
- **Gate C (Feature gating)**: Build without NATS must compile with zero NATS runtime behavior.
- **Gate D (Security minimum)**: NATS control path must reject unauthenticated requests.

All gates are compatible with current planning decisions.

## Project Structure

### Documentation (this feature)

```
kitty-specs/002-nats-control-transport-for-grpc-protos/
├── plan.md
├── research.md
├── data-model.md
├── quickstart.md
├── contracts/
│   ├── README.md
│   ├── nats_control.proto
│   └── nats_observability.proto
└── tasks.md               # created later by /spec-kitty.tasks
```

### Source Code (repository root)

```
Cargo.toml                                 # workspace members/dependencies/features
feos/Cargo.toml                            # add feature flags and wiring deps
feos/src/lib.rs                            # wire NATS control transport with gRPC server lifecycle
feos/src/setup.rs                          # load config, initialize transport, lifecycle hooks

feos/proto/Cargo.toml                      # include transport contract compilation support
feos/proto/build.rs                        # compile transport envelope/observability protos
feos/proto/src/lib.rs                      # expose generated modules

proto/v1/*.proto                           # existing gRPC contracts reused as payload schemas
proto/v1/nats_control.proto                # transport envelope contract (new, maps to ControlRequestEnvelope/ControlResponseEnvelope)
proto/v1/nats_observability.proto          # log/metric transport contract (new, maps to LogTransportEvent/MetricTransportEvent)

feos/nats/                                 # new in-process NATS adapter crate
├── Cargo.toml
└── src/
    ├── lib.rs
    ├── config.rs                          # nats transport config + validation
    ├── subjects.rs                        # deterministic subject mapping
    ├── control/
    │   ├── ingress.rs                     # request subscription and decode
    │   ├── dispatch.rs                    # invoke service handlers in-process
    │   ├── auth.rs                        # authenticated-only access checks
    │   └── dedup.rs                       # transport dedup window by request identity
    ├── telemetry/
    │   ├── logs.rs                        # log event publishing
    │   ├── metrics.rs                     # metric event publishing
    │   └── correlate.rs                   # attach request correlation context
    └── reliability/
        ├── jetstream.rs                   # online publish path
        ├── spool.rs                       # local disk buffer file for offline mode
        └── replay.rs                      # replay spool to JetStream on reconnect
```

**Structure Decision**: Keep NATS responsibilities isolated in a dedicated in-process adapter crate (`feos/nats`) while reusing existing gRPC service contracts and runtime service implementations. This minimizes gRPC regression risk and keeps feature gating clear.

## Planning Decisions

### PD1. In-process adapter, no sidecar gateway

NATS request handling runs in the FeOS process and dispatches to existing service logic. This avoids another deployable component and keeps behavior aligned with gRPC paths.

### PD2. Contract reuse policy

Business payloads are serialized from existing `proto/v1/*.proto` request/response messages. New proto contracts define only transport envelopes and observability events.

### PD3. Security floor for phase 1

Access model is authenticated-only. Fine-grained per-method authorization is deferred to a follow-up phase.

### PD4. Reliability model

Publishing and replies use JetStream when connected. During outages, events and pending publications are stored in local disk spool files and replayed after reconnect.

### PD5. Duplicate-safety model

Use a hybrid strategy: a bounded transport dedup window keyed by request identity plus endpoint-level idempotency checks for mutating operations.

### PD6. Scope boundary

Only request/response is included in this feature. Streaming method parity is explicitly deferred.

## Dependency Graph

```
Baseline dependency:
  001-opentelemetry-observability-infrastructure landing branch
    -> required before starting this feature's implementation

Implementation DAG (WP dependencies):
  WP01 (scaffold)
    -> WP02 (transport contracts)
      -> WP03 (config + subjects + JetStream) [also depends on WP01]
        -> WP04 (control ingress + auth) [also depends on WP02]
          -> WP05 (full unary dispatch)     [parallel with WP06]
          -> WP06 (retry safety + spool)    [parallel with WP05]
            -> WP07 (telemetry transport) [depends on WP03 + WP06]
              -> WP08 (integration + readiness) [depends on WP05 + WP06 + WP07]
```

## Risk Register

| Risk | Impact | Mitigation |
|------|--------|------------|
| Branch baseline mismatch with feature 001 outputs | High | Require implementation to branch from 001 observability landing branch or include equivalent commits before coding |
| Duplicate side effects under retry storms | High | Hybrid dedup design + mandatory request identity + endpoint idempotency tests |
| NATS outage causing telemetry loss | Medium | Local disk spool with replay and overflow metrics |
| Authenticated-only model too coarse for some clients | Medium | Explicitly scope as phase 1; add policy-based authorization in follow-up feature |
| gRPC behavioral regression from shared handlers | Medium | Maintain parity tests that compare NATS and gRPC outcomes for mapped operations |

## Complexity Tracking

No constitution violations to justify.
