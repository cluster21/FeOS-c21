# Tasks: Optional NATS Telemetry and Control

**Feature**: 001-optional-nats-telemetry-and-control
**Total Subtasks**: 74
**Work Packages**: 14

## Dependency Graph

```
WP01 (Proto + Workspace Scaffolding)
 │
 ├─── OTel Track (feos-otel crate) ──────────────────────────────────────
 │    │
 │    ├── WP02 (OTel Core: Exporter Trait + TelemetrySender + Consumer)
 │    │    └── WP03 (OTel Attributes + Event Builders)
 │    │         └── WP04 (StdoutJsonExporter + OTel Config)
 │    │              └── WP07 (Logger OTel Sink)
 │    │
 │    └── (feeds into WP06 via OtelExporter trait)
 │
 ├─── NATS Track (feos-nats crate) ──────────────────────────────────────
 │    │
 │    ├── WP05 (NATS Config + Subjects + Replay Buffer)
 │    │    ├── WP06 (NatsJetStreamExporter) ← also depends WP02
 │    │    ├── WP08 (Connectivity + Health)
 │    │    └── WP09 (Authorization)
 │    │         └── WP10 (Control Ingress: Unary VM RPCs)
 │    │              └── WP11 (Control: Container + Host + Image RPCs)
 │    │                   └── WP12 (Streaming RPCs)
 │    │
 │    └── WP13 (Audit Telemetry) ← depends WP03, WP10
 │
 └── WP14 (Integration Wiring in lib.rs) ← depends WP07, WP06, WP08, WP12, WP13
```

## Phase 0: Foundation

### WP01 — Proto Definitions and Workspace Feature Scaffolding
**Priority**: P0 | **Dependencies**: none | **Subtasks**: 8 | **Est. Lines**: ~400

- [ ] T001: Create `proto/v1/nats_telemetry.proto` from contracts spec
- [ ] T002: Create `proto/v1/nats_control.proto` from contracts spec
- [ ] T003: Add `otel` and `nats` features to `feos-proto/Cargo.toml`; gate telemetry proto on `otel`, control proto on `nats` in `build.rs`
- [ ] T004: Add conditional `pub mod` in `feos-proto/src/lib.rs` for otel/nats modules
- [ ] T005: Create `feos/otel/` crate scaffold (`Cargo.toml`, `src/lib.rs` with stub modules)
- [ ] T006: Create `feos/nats/` crate scaffold (`Cargo.toml` depending on `feos-otel`, `src/lib.rs` with stub modules)
- [ ] T007: Wire workspace: add both crates to `[workspace.members]`, add `otel` and `nats` features to `feos/Cargo.toml` where `nats` depends on `otel`
- [ ] T008: Verify `cargo check`, `cargo check --features otel`, and `cargo check --features nats` all compile

**Prompt**: `tasks/WP01-proto-and-workspace-scaffolding.md`

---

## Phase 1a: OTel Layer (feos-otel crate)

### WP02 — OTel Core: Exporter Trait, TelemetrySender, Consumer Loop
**Priority**: P0 | **Dependencies**: WP01 | **Subtasks**: 5 | **Est. Lines**: ~350

- [ ] T009: Define `OtelExporter` trait in `feos/otel/src/exporter.rs` with `async fn export()` and `fn name()`
- [ ] T010: Implement `TelemetrySender` in `feos/otel/src/sender.rs`: cheaply cloneable mpsc handle, `try_send()` never blocks, `noop()` constructor
- [ ] T011: Define `TelemetryPayload` struct (subject string + `TelemetryEvent` protobuf)
- [ ] T012: Implement `TelemetryConsumer` in `feos/otel/src/consumer.rs`: async loop receiving from mpsc, dispatching to `Vec<Box<dyn OtelExporter>>`
- [ ] T013: Add unit tests for TelemetrySender (noop, active, full-channel) and consumer (mock exporter dispatch)

**Prompt**: `tasks/WP02-otel-core.md`

### WP03 — OTel Attributes and Event Builders
**Priority**: P0 | **Dependencies**: WP02 | **Subtasks**: 5 | **Est. Lines**: ~350

- [ ] T014: Define OTel semantic convention constants in `feos/otel/src/attributes.rs` (service.name, service.version, service.instance.id, host.name, log.*, rpc.*, enduser.id, feos.*)
- [ ] T015: Implement `base_attributes(node_id, hostname, version) -> HashMap<String, String>`
- [ ] T016: Implement `build_log_telemetry_event()` — creates TelemetryEvent with LOG kind and LogPayload
- [ ] T017: Implement `build_lifecycle_telemetry_event()` — creates TelemetryEvent with LIFECYCLE kind and LifecyclePayload
- [ ] T018: Implement `build_health_telemetry_event()` and `build_buffer_overflow_event()` helpers

**Prompt**: `tasks/WP03-otel-attributes-events.md`

### WP04 — StdoutJsonExporter and OTel Configuration
**Priority**: P1 | **Dependencies**: WP03 | **Subtasks**: 5 | **Est. Lines**: ~300

- [ ] T019: Implement `OtelConfig` struct in `feos/otel/src/config.rs` with TOML deserialization (`enabled`, `exporters`, `service_name`)
- [ ] T020: Implement config validation (reject unknown exporter names, non-empty service_name)
- [ ] T021: Implement `StdoutJsonExporter` in `feos/otel/src/stdout.rs`: writes OTLP-compatible JSON lines to stdout, implements `OtelExporter`
- [ ] T022: Add unit tests for StdoutJsonExporter (verify JSON structure, OTel attributes present)
- [ ] T023: Add unit tests for OtelConfig (valid/invalid TOML, defaults)

**Prompt**: `tasks/WP04-stdout-exporter-config.md`

---

## Phase 1b: NATS Foundation (parallel with Phase 1a)

### WP05 — NATS Configuration, Subject Builder, and Replay Buffer
**Priority**: P0 | **Dependencies**: WP01 | **Subtasks**: 8 | **Est. Lines**: ~500

- [ ] T024: Implement `NatsBackendConfig` struct with serde TOML deserialization in `feos/nats/src/config.rs`
- [ ] T025: Implement `AuthConfig`, `TlsConfig`, `AuthzConfig` nested config structs with enums
- [ ] T026: Implement config validation (reject invalid combinations per FR-006: no servers when enabled, empty prefix, missing credentials, buffer limits)
- [ ] T027: Implement `SubjectBuilder` in `feos/nats/src/subjects.rs` with all subject construction methods (telemetry_logs, telemetry_lifecycle_vm, control, stream, wildcards)
- [ ] T028: Implement `ReplayBuffer` in `feos/nats/src/replay_buffer.rs`: bounded FIFO with `push()`, FIFO eviction, `drain_batch(n)`, `requeue_front()`
- [ ] T029: Add unit tests for SubjectBuilder (golden tests for all subject patterns)
- [ ] T030: Add unit tests for ReplayBuffer (push/evict, drain/requeue, overflow counting, boundary conditions)
- [ ] T031: Add unit tests for NatsBackendConfig (valid/invalid TOML, all auth mode variants, validation errors)

**Prompt**: `tasks/WP05-nats-config-subjects-buffer.md`

---

## Phase 2a: OTel Logger Integration

### WP07 — Logger OTel Sink
**Priority**: P1 | **Dependencies**: WP04 | **Subtasks**: 5 | **Est. Lines**: ~250

- [ ] T039: Modify `feos_logger::Builder` to accept an optional `mpsc::Sender<LogEntry>` via new `.telemetry_sender()` builder method
- [ ] T040: Modify `LoggerActor::run()` to call `try_send()` on the sender for each log entry when present
- [ ] T041: Ensure `try_send()` is used (never blocks) and channel-full warnings are rate-limited
- [ ] T042: Verify existing logger behavior is 100% unchanged when sender is None (`cargo test` without features)
- [ ] T043: Verify `cargo check --features otel` compiles logger changes cleanly

**Prompt**: `tasks/WP07-logger-otel-sink.md`

---

## Phase 2b: NATS Telemetry + Supporting Services (parallel with Phase 2a)

### WP06 — NATS Telemetry: NatsJetStreamExporter
**Priority**: P1 | **Dependencies**: WP02, WP05 | **Subtasks**: 6 | **Est. Lines**: ~400

- [ ] T032: Implement `NatsJetStreamExporter` struct in `feos/nats/src/nats_exporter.rs` implementing `OtelExporter` trait
- [ ] T033: Implement JetStream stream creation/get in exporter constructor (ensure_stream with wildcard subjects)
- [ ] T034: Implement `export()` method: serialize event, determine NATS subject from event kind via SubjectBuilder, publish to JetStream
- [ ] T035: Wire `ReplayBuffer` into export: on publish failure, buffer the event; on reconnect, drain in batches and requeue on partial failure
- [ ] T036: Implement `BufferOverflowPayload` emission when replay buffer evicts events during push
- [ ] T037: Add unit tests for subject routing (LOG→logs subject, LIFECYCLE→lifecycle subject, etc.)

**Prompt**: `tasks/WP06-nats-telemetry-exporter.md`

### WP08 — Connectivity State Machine and Health Events
**Priority**: P1 | **Dependencies**: WP05 | **Subtasks**: 5 | **Est. Lines**: ~300

- [ ] T044: Implement `ConnectivityState` struct in `feos/nats/src/connectivity.rs` with `ConnState` enum (Connected, Disconnected, Reconnecting)
- [ ] T045: Implement state transitions: Disconnected→Connected, Connected→Reconnecting→Connected, with timestamp and retry_count tracking
- [ ] T046: Implement `async-nats` event handler callback integration (connection lost/restored events from the client)
- [ ] T047: Emit health `TelemetryEvent` on state transitions using feos-otel event builders and `TelemetrySender`
- [ ] T048: Add unit tests for state machine transitions and deduplication (don't emit Connected→Connected)

**Prompt**: `tasks/WP08-connectivity-health.md`

### WP09 — Authorization Engine
**Priority**: P1 | **Dependencies**: WP05 | **Subtasks**: 5 | **Est. Lines**: ~350

- [ ] T049: Implement `AuthorizationPolicy` TOML loader in `feos/nats/src/authz.rs`
- [ ] T050: Implement `AuthzRule` matching with glob patterns (principal_id, services, rpcs) using `glob-match`
- [ ] T051: Implement `evaluate()` method: first-match semantics, default-deny when policy mode is active
- [ ] T052: Implement `AuthzMode::PrincipalRequired` check (envelope must have non-empty principal_id)
- [ ] T053: Add unit tests: allow/deny rules, glob matching, first-match precedence, default-deny, principal_required mode, disabled mode

**Prompt**: `tasks/WP09-authorization.md`

---

## Phase 3: Control Plane

### WP10 — Control Ingress: Unary VM RPCs
**Priority**: P1 | **Dependencies**: WP05, WP09 | **Subtasks**: 6 | **Est. Lines**: ~500

- [ ] T054: Implement `ControlIngress` struct in `feos/nats/src/control.rs`: NATS subscription management, envelope deserialization
- [ ] T055: Implement generic `handle_unary_request()`: deserialize ControlEnvelope → check authz → deserialize inner payload → call service → serialize response → publish ControlResponse
- [ ] T056: Implement VM service proxy in `feos/nats/src/proxy.rs`: routing table mapping snake_case RPC names to `VmServiceServer` method calls
- [ ] T057: Handle all 13 unary VM RPCs: CreateVm, StartVm, GetVm, DeleteVm, ListVms, PingVm, ShutdownVm, PauseVm, ResumeVm, AttachDisk, DetachDisk, AttachNic, DetachNic
- [ ] T058: Implement response size check (PAYLOAD_TOO_LARGE for >1 MiB responses per EC-006)
- [ ] T059: Implement deadline enforcement (timeout if processing exceeds `deadline_ms` from envelope, default 30s)

**Prompt**: `tasks/WP10-control-ingress-vm.md`

### WP11 — Control Ingress: Container, Host, and Image RPCs
**Priority**: P1 | **Dependencies**: WP10 | **Subtasks**: 5 | **Est. Lines**: ~400

- [ ] T060: Implement Container service proxy: CreateContainer, StartContainer, StopContainer, GetContainer, ListContainers, DeleteContainer (6 unary RPCs)
- [ ] T061: Implement Host service proxy: Hostname, GetMemory, GetCPUInfo, GetKernelStats, GetNetworkInfo, Shutdown, Reboot, UpgradeFeosBinary, GetVersionInfo (9 unary RPCs)
- [ ] T062: Implement Image service proxy: PullImage, ListImages, DeleteImage (3 unary RPCs)
- [ ] T063: Register all service control subscriptions in `ControlIngress::start()`
- [ ] T064: Verify all RPC name→subject mappings match `contracts/README.md` subject table

**Prompt**: `tasks/WP11-control-container-host-image.md`

### WP12 — Server-Streaming RPCs Over NATS
**Priority**: P2 | **Dependencies**: WP11 | **Subtasks**: 6 | **Est. Lines**: ~450

- [ ] T065: Implement `handle_streaming_request()` in `feos/nats/src/streaming.rs`: parse ControlEnvelope → reply with StreamSetupResponse containing ephemeral stream_subject → spawn stream forwarder
- [ ] T066: Implement stream forwarder task: subscribe to tonic server-stream, publish each item as `StreamItem` to ephemeral subject
- [ ] T067: Implement stream completion: publish `StreamItem{is_final: true}` on stream end, error on failure
- [ ] T068: Implement VM streaming RPCs: StreamVmEvents
- [ ] T069: Implement Container + Host + Image streaming RPCs: StreamContainerLogs, StreamContainerEvents, StreamKernelLogs, StreamFeOSLogs, WatchImageStatus
- [ ] T070: Implement stream cleanup on client unsubscribe (heartbeat timeout or NATS subscription tracking)

**Prompt**: `tasks/WP12-streaming-rpcs.md`

---

## Phase 4: Cross-cutting and Integration

### WP13 — Audit Telemetry
**Priority**: P2 | **Dependencies**: WP03, WP10 | **Subtasks**: 4 | **Est. Lines**: ~300

- [ ] T071: Implement `build_audit_telemetry_event()` in feos-otel `events.rs` with RPC-specific OTel attributes (rpc.service, rpc.method, enduser.id, rpc.grpc.status_code)
- [ ] T072: Add audit event emission to `ControlIngress::handle_unary_request()` and `handle_streaming_request()` for the NATS path
- [ ] T073: Add audit event emission for gRPC TCP path (tonic interceptor or per-handler hook)
- [ ] T074: Emit audit events for authorization rejections (FR-042)

**Prompt**: `tasks/WP13-audit-telemetry.md`

### WP14 — Integration Wiring in lib.rs and Feature Gate Verification
**Priority**: P0 | **Dependencies**: WP07, WP06, WP08, WP12, WP13 | **Subtasks**: 6 | **Est. Lines**: ~400

- [ ] T038: [P] Add `--config` CLI flag to `feos/src/main.rs` for TOML config file path (feature-gated behind otel or nats)
- [ ] T075: Wire OTel layer init in `feos/src/lib.rs` (`otel` feature path): load OtelConfig, create mpsc channel, pass sender to feos_logger, create TelemetryConsumer with StdoutJsonExporter, spawn consumer task
- [ ] T076: Wire NATS backend init in `feos/src/lib.rs` (`nats` feature path): load NatsBackendConfig, create NatsJetStreamExporter, register with TelemetryConsumer, start ControlIngress, start ConnectivityState monitor
- [ ] T077: Wire lifecycle event capture: subscribe to VM/Container event broadcast channels, forward to TelemetrySender
- [ ] T078: Wire graceful shutdown: drain telemetry consumer, unsubscribe NATS control subjects, close NATS connection
- [ ] T079: Verify `cargo build` (no features), `cargo build --features otel`, and `cargo build --features nats` all compile and run correctly

**Prompt**: `tasks/WP14-integration-wiring.md`

---

## Summary

| WP | Name | Subtasks | Priority | Dependencies | Est. Lines | Crate |
|---|---|---|---|---|---|---|
| WP01 | Proto + Workspace Scaffolding | 8 | P0 | — | ~400 | workspace |
| WP02 | OTel Core: Exporter, Sender, Consumer | 5 | P0 | WP01 | ~350 | feos-otel |
| WP03 | OTel Attributes + Event Builders | 5 | P0 | WP02 | ~350 | feos-otel |
| WP04 | StdoutJsonExporter + OTel Config | 5 | P1 | WP03 | ~300 | feos-otel |
| WP05 | NATS Config + Subjects + Replay Buffer | 8 | P0 | WP01 | ~500 | feos-nats |
| WP06 | NATS Telemetry: NatsJetStreamExporter | 6 | P1 | WP02, WP05 | ~400 | feos-nats |
| WP07 | Logger OTel Sink | 5 | P1 | WP04 | ~250 | feos-utils |
| WP08 | Connectivity + Health | 5 | P1 | WP05 | ~300 | feos-nats |
| WP09 | Authorization | 5 | P1 | WP05 | ~350 | feos-nats |
| WP10 | Control Ingress — VM | 6 | P1 | WP05, WP09 | ~500 | feos-nats |
| WP11 | Control — Container/Host/Image | 5 | P1 | WP10 | ~400 | feos-nats |
| WP12 | Streaming RPCs | 6 | P2 | WP11 | ~450 | feos-nats |
| WP13 | Audit Telemetry | 4 | P2 | WP03, WP10 | ~300 | feos-otel+nats |
| WP14 | Integration Wiring | 6 | P0 | WP07, WP06, WP08, WP12, WP13 | ~400 | feos |

**Parallelization Opportunities**:
- After WP01: **WP02** (otel core) and **WP05** (nats config) run in parallel — independent crates
- After WP02+WP05: **WP06** (nats exporter) can start
- After WP05: **WP08**, **WP09** run in parallel — independent feos-nats modules
- After WP03: **WP04** proceeds on otel track; **WP13** can partially start (audit event builders)
- **WP07** (logger sink) and **WP06** (nats exporter) are fully independent — parallel
- **WP13** (audit) can overlap with **WP11**/**WP12** once WP10 is done
