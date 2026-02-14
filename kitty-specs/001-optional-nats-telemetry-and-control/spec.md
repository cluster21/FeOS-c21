# Feature Specification: Optional NATS Telemetry and Control

**Feature ID**: 001-optional-nats-telemetry-and-control
**Status**: Draft
**Priority**: P1
**Target**: FeOS v0.6.0

## Overview

Add two independent, Cargo feature-gated capabilities to FeOS:

1. **OpenTelemetry structured observability** (`otel` feature): A standalone OTel layer that enriches `feos_logger` output with OpenTelemetry semantic convention attributes and provides an `OtelExporter` trait for pluggable export backends (stdout OTLP JSON, OTLP gRPC collector, NATS, etc.). Structured telemetry events cover log output, VM/container lifecycle transitions, gRPC audit trails, and host metrics. Usable independently of NATS.

2. **NATS JetStream backend** (`nats` feature, depends on `otel`): An optional NATS transport that publishes OTel telemetry events to configurable NATS subjects via JetStream, and proxies the full gRPC API surface (~40 RPCs across VMService, ContainerService, HostService, ImageService) over NATS request/reply for remote orchestration without direct TCP connectivity. Includes a bounded replay buffer for outage resilience, authorization policy engine, and server-streaming RPC support.

Both features are Cargo feature-gated with zero compile-time and runtime overhead when disabled.

## User Stories

### US-1: Stream Full Telemetry (P1)
As a **cluster operator**, I want to subscribe to a NATS subject hierarchy and receive all FeOS log output, VM/container lifecycle transitions, and gRPC request audit events from every node, so that I have centralized observability across my fleet.

### US-2: Control FeOS Services via NATS (P1)
As a **remote orchestrator**, I want to invoke any FeOS gRPC RPC (create/start/stop/delete VMs, manage containers, query host info, pull images) over NATS request/reply subjects, so that I can manage nodes without requiring direct TCP connectivity to port 1337.

### US-3: Local Operation Unchanged (P1)
As a **user running FeOS without NATS**, I want the existing gRPC-over-TCP behavior to be 100% preserved when the `nats` Cargo feature is not compiled in or the NATS backend is disabled at runtime, so that I pay zero cost for an unused feature.

### US-4: Structured Logging with OTel Attributes (P2)
As an **observability engineer**, I want telemetry events to carry OpenTelemetry semantic convention attributes (service.name, service.instance.id, log.iostream, etc.) so that I can ingest them into standard OTel pipelines.

### US-6: Standalone OTel Observability Without NATS (P2)
As a **platform engineer**, I want to enable structured OTel logging and metrics export (e.g., to an OTLP collector or stdout) without requiring NATS infrastructure, so that I can use standard observability tooling (Grafana, Loki, Datadog) directly.

### US-5: Resilient Telemetry During Outages (P2)
As a **cluster operator**, I want FeOS to buffer telemetry events locally when NATS is unreachable and replay them upon reconnection, so that I don't lose visibility during transient network issues.

## Functional Requirements

### Configuration

**FR-001**: A `[nats]` configuration section SHALL be supported, loadable from a TOML config file path provided via CLI flag or environment variable.

**FR-002**: The NATS backend SHALL be disabled by default. When `enabled = false` or the `nats` Cargo feature is not compiled, all NATS code paths are no-ops.

**FR-003**: Configuration SHALL include:
- `enabled: bool` (default: false)
- `servers: Vec<String>` (NATS server URLs)
- `subject_prefix: String` (default: "feos", configurable)
- `node_id: String` (default: hostname)
- `jetstream_stream: String` (default: "FEOS")
- `replay_buffer_max_bytes: u64` (default: 256 MiB, max: 1 GiB)

**FR-004**: Authentication configuration SHALL support modes: `disabled`, `nkey`, `jwt`, `userpass`, with corresponding credential paths/values.

**FR-005**: Transport security configuration SHALL support modes: `disabled`, `enabled` (TLS 1.2+), with CA cert, client cert, and client key paths for mTLS.

**FR-006**: Configuration validation SHALL run at load time and reject invalid combinations (no servers when enabled, empty prefix, missing credentials for selected auth mode, replay buffer > 1 GiB or zero, invalid node_id characters).

### Telemetry Streaming

**FR-010**: All FeOS log output (from `feos_logger`) SHALL be published to `{prefix}.{node_id}.telemetry.logs` as `TelemetryEvent` protobuf messages.

**FR-011**: VM lifecycle state transitions (state changes from VmEvent/VmStateChangedEvent) SHALL be published to `{prefix}.{node_id}.telemetry.lifecycle.vm.{vm_id}`.

**FR-012**: Container lifecycle state transitions (ContainerEvent/ContainerStateChangedEvent) SHALL be published to `{prefix}.{node_id}.telemetry.lifecycle.container.{container_id}`.

**FR-013**: All gRPC requests received (on both TCP and NATS paths) SHALL generate audit events published to `{prefix}.{node_id}.telemetry.audit`.

**FR-014**: NATS backend health transitions (connected/disconnected/reconnecting) SHALL be published to `{prefix}.{node_id}.telemetry.health`.

**FR-015**: Telemetry publishing SHALL be non-blocking. If the NATS publish channel is full, events are buffered locally; if the buffer is full, oldest events are evicted (FIFO). Supervision and gRPC serving MUST never block on telemetry.

**FR-016**: Each TelemetryEvent SHALL carry OpenTelemetry semantic convention attributes: `service.name` ("feos"), `service.instance.id` (node_id), `log.iostream`, `log.body`, plus event-kind-specific attributes.

**FR-017**: Telemetry events SHALL be published to JetStream for durable replay by subscribers.

### Outage Resilience

**FR-020**: When NATS is unreachable, telemetry events SHALL be buffered in a bounded in-memory replay buffer.

**FR-021**: Upon reconnection, buffered events SHALL be replayed in order to JetStream in batches (implementation default: 64 events per batch).

**FR-022**: Buffer overflow events (when eviction occurs) SHALL be emitted as `BufferOverflowEvent` telemetry.

### gRPC-over-NATS Control

**FR-030**: All public gRPC RPCs from VMService, ContainerService, HostService, and ImageService SHALL be invocable via NATS request/reply.

**FR-031**: Control subjects SHALL follow the pattern: `{prefix}.{node_id}.control.{service}.{rpc}` where `{service}` is one of `vm`, `container`, `host`, `image` and `{rpc}` is the snake_case RPC name (e.g., `feos.node1.control.vm.create_vm`).

**FR-032**: Requests and responses SHALL use the existing protobuf message types from `proto/v1/*.proto` -- no new request/response wrappers for the gRPC payloads themselves.

**FR-033**: A thin envelope message SHALL wrap control requests to carry metadata: `correlation_id`, `principal` identity, and `deadline` timeout.

**FR-034**: Server-streaming RPCs (StreamVmEvents, StreamContainerLogs, StreamContainerEvents, StreamKernelLogs, StreamFeOSLogs, WatchImageStatus) SHALL be supported over NATS using a subject-per-stream pattern where the initial request returns a `stream_subject` that the client subscribes to for receiving streamed messages. StreamVmConsole (bidirectional) is out of scope for v1.

**FR-036**: Control request handling SHALL be idempotent where the underlying gRPC operation is idempotent (Get*, List*, Ping*). Mutating operations (Create*, Start*, Stop*, Delete*, Shutdown, Reboot, Attach*, Detach*) SHALL include a `correlation_id` for deduplication.

**FR-037**: ImageService RPCs (PullImage, WatchImageStatus, ListImages, DeleteImage) SHALL also be exposed over NATS despite being internal-only over Unix socket locally, enabling remote image management.

**FR-038**: TaskService SHALL NOT be exposed over NATS (it is a shim-internal API).

### Authorization

**FR-040**: An optional authorization layer SHALL gate NATS control requests. Modes: `disabled` (all requests accepted), `principal_required` (requests must carry a principal identity), `policy` (TOML-based first-match rule evaluation).

**FR-041**: Authorization policy rules SHALL match on `principal_id` (glob), `groups`, `services` (glob), and `rpcs` (glob). Default-deny when policy mode is active.

**FR-042**: Authorization rejections SHALL generate audit telemetry events.

### OpenTelemetry Layer (standalone)

**FR-060**: A separate `otel` Cargo feature SHALL provide structured OTel observability independent of NATS.

**FR-061**: The OTel layer SHALL define an `OtelExporter` trait with a method `export(&self, event: TelemetryEvent) -> Result<()>` that backends implement to receive structured events.

**FR-062**: A new `feos-otel` crate SHALL provide: OTel semantic convention constants, `TelemetryEvent` construction helpers, the `OtelExporter` trait, a `TelemetrySender` handle (cheaply cloneable, non-blocking), and a consumer loop that dispatches events to registered exporters.

**FR-063**: The `feos_logger` SHALL be modified to forward log entries to the `TelemetrySender` when the `otel` feature is enabled, via an optional `mpsc::Sender<LogEntry>` channel on the logger builder.

**FR-064**: A built-in `StdoutJsonExporter` implementing `OtelExporter` SHALL be provided for development/debugging, writing OTLP-compatible JSON lines to stdout.

**FR-065**: The `feos-nats` crate SHALL implement `OtelExporter` as a `NatsJetStreamExporter` that publishes `TelemetryEvent` messages to NATS JetStream subjects.

**FR-066**: An `[otel]` configuration section SHALL be supported in the TOML config file with: `enabled: bool` (default: false), `exporters: Vec<String>` (list of exporter names to activate, e.g., `["stdout"]`, `["nats"]`), and `service_name: String` (default: "feos").

### Cargo Feature Gating

**FR-050**: All NATS-related code SHALL be behind a Cargo feature named `nats`. The `nats` feature SHALL depend on the `otel` feature (i.e., enabling `nats` automatically enables `otel`).

**FR-051**: When the `nats` feature is not enabled, zero NATS dependencies SHALL be compiled, and all NATS-related types and functions SHALL be absent from the binary.

**FR-052**: Feature-gated code SHALL use `#[cfg(feature = "nats")]` and `#[cfg(feature = "otel")]` at module boundaries. Internal code SHALL use trait abstractions or no-op implementations to minimize `#[cfg]` scatter within service logic.

**FR-053**: The `feos_logger` OTel sink addition SHALL be activated by the `otel` feature (not `nats`), enabling structured logging without NATS. The logger struct itself uses `Option<mpsc::Sender<LogEntry>>` (always compiled, no `#[cfg]` in feos-utils); the channel is only connected when the `otel` feature's init code runs.

**FR-054**: All OTel-related code (exporter trait, telemetry event types, attribute constants, consumer loop) SHALL be behind the `otel` Cargo feature in a new `feos-otel` crate.

**FR-055**: When only the `otel` feature is enabled (without `nats`), the system SHALL support OTel export via non-NATS backends (e.g., stdout JSON). Zero `async-nats` dependencies SHALL be compiled.

## Non-Functional Requirements

**NFR-001**: Telemetry throughput: Sustain 1,000 events/sec per node for 15 minutes without message loss (given NATS connectivity).

**NFR-002**: Telemetry latency: 99% of events visible in JetStream within 5 seconds of occurrence.

**NFR-003**: Control latency: NATS control request round-trip within 10 seconds (excluding the operation's own execution time).

**NFR-004**: Outage recovery: 95% of buffered events replayed within 60 seconds of NATS reconnection.

**NFR-005**: Zero overhead: With the `nats` feature disabled, binary size and runtime performance SHALL be identical to current baseline.

**NFR-006**: Security: TLS 1.2+ for NATS transport when security is enabled. Auth credential handling SHALL not log secrets.

## Edge Cases

**EC-001**: NATS server unreachable at startup -- FeOS MUST boot and operate normally; NATS backend enters retry loop.

**EC-002**: NATS disconnects mid-operation -- In-flight control requests receive a timeout error; telemetry buffers locally.

**EC-003**: Replay buffer full during extended outage -- Oldest events evicted FIFO; overflow audit event emitted on reconnect.

**EC-004**: Multiple FeOS nodes with same node_id -- Undefined behavior; configuration validation SHOULD warn if node_id appears to be a generic default.

**EC-005**: Streaming RPC client disconnects -- Server-side stream cleanup via NATS subject unsubscribe detection or heartbeat timeout.

**EC-006**: Very large gRPC responses (e.g., ListVms with hundreds of VMs) -- NATS message size limit (~1 MiB default). Responses exceeding the limit SHALL return an error indicating the response is too large for NATS transport; client should use direct gRPC.

## Success Criteria

**SC-001**: FeOS compiles and passes all existing tests with `nats` feature disabled (no regressions).

**SC-002**: FeOS compiles with `nats` feature enabled and connects to a NATS server, publishing telemetry events.

**SC-003**: All public gRPC RPCs (VM, Container, Host, Image services) are invocable over NATS and return correct responses.

**SC-004**: Server-streaming RPCs deliver events over NATS subject subscriptions.

**SC-005**: Telemetry events carry correct OTel semantic convention attributes.

**SC-006**: Replay buffer correctly stores and replays events after NATS reconnection.

**SC-007**: Authorization policy correctly permits/denies control requests per policy rules.

**SC-008**: Binary size with `nats` feature disabled is within 1% of current baseline.

## Clarifications

### Session 2026-02-14
- Q: FR-034 lists StreamVmConsole as server-streaming, FR-035 describes it as bidirectional, Out of Scope defers it — which is correct? → A: StreamVmConsole is OUT OF SCOPE for v1. FR-034 corrected to remove it; FR-035 removed.

## Out of Scope

- **VM/container console streaming over NATS** in v1 (bidirectional streaming is complex; deferred)
- **Persistent on-disk replay buffer** (in-memory only for v1)
- **NATS-based service discovery** (nodes don't discover each other via NATS)
- **OTel SDK integration** (we add OTel-compatible attributes, not the full OTel SDK with exporters/collectors)
- **Go/external client libraries** for the NATS subjects (proto files suffice)
