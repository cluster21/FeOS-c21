# Tasks: Optional NATS Telemetry and Control

**Feature**: 001-optional-nats-telemetry-and-control
**Total Subtasks**: 62
**Work Packages**: 12

## Dependency Graph

```
WP01 (Proto + Feature Scaffolding)
 ├── WP02 (Config + Subjects)
 │    ├── WP03 (Replay Buffer)
 │    ├── WP04 (Connectivity + Health)
 │    ├── WP05 (Telemetry Core)  ← depends WP03, WP04
 │    │    └── WP06 (Logger OTel Sink)  ← depends WP05
 │    ├── WP07 (Authorization)
 │    ├── WP08 (Control Ingress - Unary VM)  ← depends WP07
 │    │    └── WP09 (Control Ingress - Container + Host + Image)  ← depends WP08
 │    │         └── WP10 (Streaming RPCs)  ← depends WP09
 │    └── WP11 (Audit Telemetry)  ← depends WP05, WP08
 └── WP12 (Integration + Wiring in lib.rs)  ← depends WP06, WP10, WP11
```

## Phase 0: Foundation

### WP01 — Proto Definitions and Workspace Feature Scaffolding
**Priority**: P0 | **Dependencies**: none | **Subtasks**: 6 | **Est. Lines**: ~350

- [x] T001: Create `proto/v1/nats_telemetry.proto` from contracts spec
- [x] T002: Create `proto/v1/nats_control.proto` from contracts spec
- [x] T003: Add `nats` feature to `feos-proto/Cargo.toml`, gate proto compilation in `build.rs`
- [x] T004: Add conditional `pub mod` in `feos-proto/src/lib.rs` for nats modules
- [x] T005: Create `feos/nats/` crate scaffold: `Cargo.toml`, `src/lib.rs` with placeholder pub API
- [x] T006: Wire workspace: add `feos-nats` to workspace members, add `nats` feature to `feos/Cargo.toml`, verify `cargo check --features nats` compiles

**Prompt**: `tasks/WP01-proto-and-workspace-scaffolding.md`

### WP02 — Configuration and Subject Builder
**Priority**: P0 | **Dependencies**: WP01 | **Subtasks**: 6 | **Est. Lines**: ~400

- [x] T007: Implement `NatsBackendConfig` struct with serde TOML deserialization in `feos/nats/src/config.rs`
- [x] T008: Implement `AuthConfig`, `TlsConfig`, `AuthzConfig` nested structs with enums
- [x] T009: Implement config validation (reject invalid combinations per FR-006)
- [x] T010: Add `--config` CLI flag to `feos/src/main.rs` for config file path (feature-gated)
- [x] T011: Implement `SubjectBuilder` in `feos/nats/src/subjects.rs` with all subject construction methods
- [x] T012: Add unit tests for SubjectBuilder (golden tests for subject strings)

**Prompt**: `tasks/WP02-config-and-subjects.md`

## Phase 1: Telemetry Pipeline

### WP03 — Replay Buffer
**Priority**: P1 | **Dependencies**: WP01 | **Subtasks**: 5 | **Est. Lines**: ~300

- [x] T013: Implement `ReplayBuffer` struct in `feos/nats/src/replay_buffer.rs`
- [x] T014: Implement `push()` with FIFO eviction when `current_bytes >= max_bytes`
- [x] T015: Implement `drain_batch(n)` returning up to N events for replay
- [x] T016: Implement `requeue_front()` for at-least-once replay semantics
- [x] T017: Add unit tests: push/evict, drain/requeue, overflow counting, boundary conditions

**Prompt**: `tasks/WP03-replay-buffer.md`

### WP04 — Connectivity State Machine and Health Events
**Priority**: P1 | **Dependencies**: WP02 | **Subtasks**: 5 | **Est. Lines**: ~300

- [x] T018: Implement `ConnectivityState` struct in `feos/nats/src/connectivity.rs`
- [x] T019: Implement state transitions: Disconnected→Connected, Connected→Reconnecting→Connected
- [x] T020: Implement `async-nats` event handler callback integration (connection lost/restored events)
- [x] T021: Build `HealthPayload` TelemetryEvent on state transitions via `otel_mapping.rs`
- [x] T022: Add unit tests for state machine transitions and health event deduplication

**Prompt**: `tasks/WP04-connectivity-and-health.md`

### WP05 — Telemetry Core: Sender, Publisher, Consumer Loop
**Priority**: P1 | **Dependencies**: WP02, WP03, WP04 | **Subtasks**: 7 | **Est. Lines**: ~500

- [x] T023: Implement `TelemetrySender` (cheaply cloneable handle with `mpsc::Sender`) in `feos/nats/src/telemetry.rs`
- [x] T024: Implement no-op `TelemetrySender` stub for when NATS is disabled at runtime
- [x] T025: Implement `TelemetryPublisher` that connects to NATS JetStream and publishes to per-kind subjects
- [x] T026: Implement consumer loop: receive from mpsc, publish to JetStream, buffer on failure
- [x] T027: Wire `ReplayBuffer` into consumer loop: buffer on publish failure, batch replay on reconnect
- [x] T028: Wire `ConnectivityState` into consumer loop: emit health events, switch between live/buffer modes
- [x] T029: Implement `BufferOverflowPayload` emission when replay buffer evicts events

**Prompt**: `tasks/WP05-telemetry-core.md`

### WP06 — Logger OTel Sink
**Priority**: P2 | **Dependencies**: WP05 | **Subtasks**: 5 | **Est. Lines**: ~350

- [x] T030: Implement `otel_mapping.rs` in `feos/nats/src/`: OTel semantic convention constants, `build_log_telemetry_event()`, `build_lifecycle_telemetry_event()`, base attribute builder
- [x] T031: Modify `feos_logger::Builder` to accept an optional `TelemetrySender` (feature-gated)
- [x] T032: Modify `LoggerActor::run()` to forward each `LogEntry` to `TelemetrySender::try_send()` when present
- [x] T033: Ensure `TelemetrySender` is a no-op (channel not connected) when NATS feature compiled but runtime disabled
- [x] T034: Verify existing logger behavior is 100% unchanged when `nats` feature is not compiled

**Prompt**: `tasks/WP06-logger-otel-sink.md`

## Phase 2: Control Plane

### WP07 — Authorization Engine
**Priority**: P1 | **Dependencies**: WP02 | **Subtasks**: 5 | **Est. Lines**: ~350

- [x] T035: Implement `AuthorizationPolicy` TOML loader in `feos/nats/src/authz.rs`
- [x] T036: Implement `AuthzRule` matching with glob patterns (principal_id, services, rpcs)
- [x] T037: Implement `evaluate()` method: first-match semantics, default-deny in policy mode
- [x] T038: Implement `AuthzMode::PrincipalRequired` check (envelope must have non-empty principal_id)
- [x] T039: Add unit tests: allow/deny rules, glob matching, first-match precedence, default-deny, principal_required

**Prompt**: `tasks/WP07-authorization.md`

### WP08 — Control Ingress: Unary VM RPCs
**Priority**: P1 | **Dependencies**: WP02, WP07 | **Subtasks**: 6 | **Est. Lines**: ~500

- [x] T040: Implement `ControlIngress` struct in `feos/nats/src/control.rs`: NATS subscription management, envelope deserialization
- [x] T041: Implement generic `handle_unary_request()`: deserialize ControlEnvelope → check authz → deserialize inner payload → call service → serialize response → publish ControlResponse
- [x] T042: Implement VM service proxy in `feos/nats/src/proxy.rs`: routing table mapping RPC names to `VmServiceServer` method calls
- [x] T043: Handle all 13 unary VM RPCs: CreateVm, StartVm, GetVm, DeleteVm, ListVms, PingVm, ShutdownVm, PauseVm, ResumeVm, AttachDisk, DetachDisk, AttachNic, DetachNic
- [x] T044: Implement response size check (PAYLOAD_TOO_LARGE for >1 MiB responses)
- [x] T045: Implement deadline enforcement (timeout if processing exceeds deadline_ms)

**Prompt**: `tasks/WP08-control-ingress-vm.md`

### WP09 — Control Ingress: Container, Host, and Image RPCs
**Priority**: P1 | **Dependencies**: WP08 | **Subtasks**: 5 | **Est. Lines**: ~400

- [x] T046: Implement Container service proxy: CreateContainer, StartContainer, StopContainer, GetContainer, ListContainers, DeleteContainer (6 unary RPCs)
- [x] T047: Implement Host service proxy: Hostname, GetMemory, GetCPUInfo, GetKernelStats, GetNetworkInfo, Shutdown, Reboot, UpgradeFeosBinary, GetVersionInfo (9 unary RPCs)
- [x] T048: Implement Image service proxy: PullImage, ListImages, DeleteImage (3 unary RPCs)
- [x] T049: Register all service control subscriptions in `ControlIngress::start()`
- [x] T050: Verify all RPC name mappings match the contracts/README.md subject table

**Prompt**: `tasks/WP09-control-container-host-image.md`

### WP10 — Server-Streaming RPCs Over NATS
**Priority**: P2 | **Dependencies**: WP09 | **Subtasks**: 6 | **Est. Lines**: ~450

- [x] T051: Implement `handle_streaming_request()` in `feos/nats/src/streaming.rs`: parse ControlEnvelope → reply with StreamSetupResponse → spawn stream forwarder
- [x] T052: Implement stream forwarder task: subscribe to tonic server-stream, publish each item as `StreamItem` to ephemeral subject
- [x] T053: Implement stream completion: publish `StreamItem{is_final: true}` on stream end, publish error on stream failure
- [x] T054: Implement VM streaming RPCs: StreamVmEvents
- [x] T055: Implement Container + Host + Image streaming RPCs: StreamContainerLogs, StreamContainerEvents, StreamKernelLogs, StreamFeOSLogs, WatchImageStatus
- [x] T056: Implement stream cleanup on client unsubscribe (heartbeat timeout or NATS subscription tracking)

**Prompt**: `tasks/WP10-streaming-rpcs.md`

## Phase 3: Integration

### WP11 — Audit Telemetry
**Priority**: P2 | **Dependencies**: WP05, WP08 | **Subtasks**: 4 | **Est. Lines**: ~300

- [x] T057: Implement `build_audit_telemetry_event()` in `otel_mapping.rs` with RPC-specific OTel attributes
- [x] T058: Add audit event emission to `ControlIngress::handle_unary_request()` and `handle_streaming_request()` (NATS path)
- [x] T059: Add audit event emission for gRPC TCP path (tonic interceptor or per-handler instrumentation)
- [x] T060: Emit audit events for authorization rejections (FR-042)

**Prompt**: `tasks/WP11-audit-telemetry.md`

### WP12 — Integration Wiring in lib.rs and Feature Gate Verification
**Priority**: P0 | **Dependencies**: WP06, WP10, WP11 | **Subtasks**: 6 | **Est. Lines**: ~450

- [x] T061: Wire NATS backend initialization in `feos/src/lib.rs`: load config, create `NatsBackend`, create `TelemetrySender`, pass to logger
- [x] T062: Wire `ControlIngress::start()` in `feos/src/lib.rs`: pass service handles, spawn control subscription loop
- [x] T063: Wire lifecycle event capture: subscribe to VM/Container event channels, forward to TelemetrySender
- [x] T064: Wire graceful shutdown: drain telemetry, unsubscribe control subjects, close NATS connection
- [x] T065: Verify `cargo build` (without `--features nats`) produces identical binary to baseline
- [x] T066: Verify `cargo build --features nats` compiles cleanly with all wiring

**Prompt**: `tasks/WP12-integration-wiring.md`

## Summary

| WP | Name | Subtasks | Priority | Dependencies | Est. Lines |
|---|---|---|---|---|---|
| WP01 | Proto + Workspace Scaffolding | 6 | P0 | - | ~350 |
| WP02 | Config + Subjects | 6 | P0 | WP01 | ~400 |
| WP03 | Replay Buffer | 5 | P1 | WP01 | ~300 |
| WP04 | Connectivity + Health | 5 | P1 | WP02 | ~300 |
| WP05 | Telemetry Core | 7 | P1 | WP02, WP03, WP04 | ~500 |
| WP06 | Logger OTel Sink | 5 | P2 | WP05 | ~350 |
| WP07 | Authorization | 5 | P1 | WP02 | ~350 |
| WP08 | Control Ingress - VM | 6 | P1 | WP02, WP07 | ~500 |
| WP09 | Control - Container/Host/Image | 5 | P1 | WP08 | ~400 |
| WP10 | Streaming RPCs | 6 | P2 | WP09 | ~450 |
| WP11 | Audit Telemetry | 4 | P2 | WP05, WP08 | ~300 |
| WP12 | Integration Wiring | 6 | P0 | WP06, WP10, WP11 | ~450 |

**Parallelization Opportunities**:
- After WP01: WP02 and WP03 can run in parallel
- After WP02: WP04 and WP07 can run in parallel
- After WP05: WP06 and WP11 can partially overlap
- WP03 is independent of WP04 and WP07
