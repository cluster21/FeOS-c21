# Research: Optional NATS Telemetry and Control

## Decision 1: NATS Client Crate

**Decision**: Use `async-nats` (latest stable, >=0.38)
**Rationale**: `async-nats` is the official async Rust client maintained by the NATS team. It supports JetStream, KV, request/reply, TLS, and all auth modes natively. It's built on tokio and integrates cleanly with the existing FeOS async runtime.
**Alternatives Rejected**:
- `nats` (sync crate): Incompatible with tokio async runtime used by FeOS
- Raw TCP protocol implementation: Unnecessary complexity

## Decision 2: gRPC-over-NATS Proxy Architecture

**Decision**: In-process proxy using tonic service trait objects. The NATS control ingress subscribes to control subjects, deserializes requests, and calls the same tonic service implementations used by the TCP server directly via their trait interfaces.
**Rationale**: FeOS already instantiates service implementations (VMService, ContainerService, etc.) as tonic `Service` trait objects. We can call these directly without going through a TCP loopback, avoiding serialization overhead and network hops. This mirrors rinit-c21's approach of bridging NATS requests to the internal request handler.
**Alternatives Rejected**:
- Loopback gRPC client (connect to localhost:1337): Adds unnecessary latency and complexity, creates circular dependency
- Separate NATS-native service implementations: Code duplication nightmare, inconsistency risk
- tonic middleware/interceptor: tonic interceptors don't support injecting requests from non-gRPC sources

## Decision 3: Server-Streaming Over NATS

**Decision**: Ephemeral subject pattern. Client sends request; server replies with a `StreamSetupResponse` containing a unique `stream_subject`. Server publishes each streamed item to that subject. A `.done` marker signals stream completion.
**Rationale**: NATS request/reply is inherently unary. For server-streaming RPCs (StreamVmEvents, StreamContainerLogs, etc.), we need a way to deliver multiple messages. Ephemeral subjects per stream instance provide clean isolation, allow multiple concurrent streams, and let clients unsubscribe to signal cancellation.
**Alternatives Rejected**:
- Chunked responses in single reply: NATS message size limits make this impractical for unbounded streams
- JetStream consumer per stream: Heavyweight for ephemeral, short-lived streams
- NATS headers for sequence numbering on reply subject: Reply subjects are single-use in NATS

## Decision 4: OpenTelemetry Integration Depth

**Decision**: Create a standalone `feos-otel` crate providing an `OtelExporter` trait, `TelemetrySender`, consumer loop, OTel semantic convention attribute constants (as `const &str`), and a built-in `StdoutJsonExporter`. Do NOT depend on the `opentelemetry` or `opentelemetry-semantic-conventions` crates. OTel attribute key names are stable strings that we define locally.
**Rationale**: The user wants OTel structured observability usable independently of NATS — e.g., exporting to an OTLP collector, Grafana Loki, or stdout without requiring NATS infrastructure. A dedicated `feos-otel` crate with a pluggable `OtelExporter` trait enables this cleanly. The trait's `export(&self, event: TelemetryEvent) -> Result<()>` method is implemented by `StdoutJsonExporter` (built-in) and `NatsJetStreamExporter` (in `feos-nats`). The full `opentelemetry` SDK is still avoided — we only need attribute key strings, not the SDK pipeline.
**Alternatives Rejected**:
- Full `opentelemetry` SDK: Massive dependency tree, requires `tracing` integration, would force a logger rewrite
- `opentelemetry-semantic-conventions` crate alone: Still pulls in `opentelemetry` core as a dependency; the attribute names are just strings we can define ourselves
- No OTel attributes at all: Loses interoperability with standard observability pipelines
- OTel code embedded in feos-nats: Would make OTel unusable without NATS infrastructure

## Decision 5: Feature Gating Strategy

**Decision**: Two Cargo features: `otel` and `nats`. The `nats` feature depends on `otel` (enabling `nats` automatically enables `otel`). Two new crates: `feos-otel` (standalone OTel layer, optional behind `otel` feature) and `feos-nats` (NATS transport, optional behind `nats` feature, depends on `feos-otel`). Proto compilation is split: `nats_telemetry.proto` gated on `feos-proto/otel`, `nats_control.proto` gated on `feos-proto/nats`. The `feos_logger` gets a simple optional `mpsc::Sender<LogEntry>` channel (no feature gate needed in `feos-utils`, just `Option<T>`).
**Rationale**: Separating OTel from NATS enables structured observability without requiring NATS infrastructure. Operators can use `--features otel` alone for stdout OTLP JSON or OTLP gRPC collector export, then add `--features nats` for NATS JetStream publishing. Each crate is self-contained: `feos-otel` has zero async-nats deps, `feos-nats` has zero compile cost when disabled.
**Alternatives Rejected**:
- Single `nats` feature bundling everything: OTel would be unusable without NATS infrastructure
- Feature flags in each service crate: Too many `#[cfg]` touchpoints, hard to maintain
- Runtime-only disable (always compile): Violates the zero-overhead requirement
- OTel sink in `feos-utils`: Would add conditional dependencies to a shared crate; cleaner to keep in `feos-otel`

## Decision 6: Replay Buffer Design

**Decision**: Bounded in-memory FIFO queue storing pre-serialized protobuf bytes. Configurable max size (default 256 MiB, hard cap 1 GiB). FIFO eviction when full. Supports `requeue_front()` for at-least-once replay on partial failure.
**Rationale**: Identical to rinit-c21's proven design. Pre-serializing to bytes before buffering means replay doesn't need access to the original event types. FIFO eviction provides predictable behavior. `requeue_front()` enables retry of failed replay batches without losing ordering.
**Alternatives Rejected**:
- On-disk buffer: Adds filesystem dependency, complex crash recovery, overkill for v1
- Unbounded buffer: Memory exhaustion risk on extended outages
- Per-event-type buffers: Unnecessary complexity; a single FIFO is simpler and sufficient

## Decision 7: Control Envelope Design

**Decision**: A lightweight `ControlEnvelope` protobuf message wraps the serialized gRPC request bytes plus metadata (`correlation_id`, `principal_id`, `deadline_ms`, `service`, `rpc`). Responses use the same envelope wrapping the serialized gRPC response bytes plus status information.
**Rationale**: Using `bytes` for the inner payload means we don't need to import all service-specific proto types into the envelope definition. The envelope provides the metadata needed for routing, authorization, deduplication, and timeout enforcement. This is simpler than using `google.protobuf.Any` which requires type URL management.
**Alternatives Rejected**:
- No envelope (raw proto bytes on subjects): Loses metadata needed for authz, audit, correlation
- `google.protobuf.Any` for inner payload: Requires type URL registry, more complex deserialization
- Service-specific envelope variants: Code duplication, harder to maintain generic proxy logic

## Decision 8: Authorization Model

**Decision**: Three modes matching rinit-c21: `disabled` (accept all), `principal_required` (envelope must carry a principal_id), `policy` (TOML-based first-match rules on principal_id, groups, services, rpcs). Default-deny when policy mode is active.
**Rationale**: Proven model from rinit-c21. Flexible enough for development (disabled), basic identity (principal_required), and production (policy). TOML policy files are human-readable and easy to deploy.
**Alternatives Rejected**:
- NATS account-based authz only: Insufficient granularity (can't restrict per-RPC or per-service)
- JWT claims-based authz: Requires JWT infrastructure, overkill for v1
- No authz at all: Unacceptable for a control plane

## Decision 9: Logger Sink Architecture

**Decision**: Add an optional `mpsc::Sender<LogEntry>` channel to `feos_logger::LoggerActor`. When the `otel` feature is enabled, the binary crate creates the channel, passes the sender to `feos_logger::Builder`, and passes the receiver to the `feos-otel` consumer loop. The `LoggerActor` calls `try_send()` on the channel for each log entry (never blocks). The `feos-otel` consumer converts `LogEntry` values into `TelemetryEvent` messages and dispatches them to registered `OtelExporter` implementations. The existing stdout + broadcast behavior is completely unchanged. No new dependencies are added to `feos-utils`.
**Rationale**: Minimal modification to the existing logger. The channel is a plain `tokio::sync::mpsc` type already available in `feos-utils`. The `feos-otel` crate (not `feos-utils`) does the OTel enrichment, keeping concerns separated. When only `otel` is enabled, events go to `StdoutJsonExporter`; when `nats` is also enabled, `NatsJetStreamExporter` is registered as an additional exporter.
**Alternatives Rejected**:
- Replace `feos_logger` with `tracing` + `tracing-subscriber`: Massive refactor touching every `log::info!()` call across all crates; high risk, out of scope
- Add a `broadcast::Receiver` in the NATS module: Would require NATS code to depend on logger internals; coupling too tight
- Separate logging pipeline: Would miss log messages; we want ALL logs forwarded
- Logger depends on `feos-otel`: Would create a circular dependency since `feos-otel` uses logger types; the mpsc channel decouples them

## Decision 10: Lifecycle Event Capture

**Decision**: VM and container lifecycle events are captured by subscribing to the existing event broadcast mechanisms. VMService already has `StreamVmEvents` (via `VmEvent` with `google.protobuf.Any` payloads) and ContainerService has `StreamContainerEvents` (via `ContainerEvent`). The NATS telemetry module subscribes to these same internal event channels (the dispatcher's broadcast channel) and publishes lifecycle `TelemetryEvent` messages.
**Rationale**: Reuses existing event infrastructure. No changes needed to service internals -- we just add another subscriber to the event broadcast channels that the streaming RPCs already consume.
**Alternatives Rejected**:
- Instrument each state transition manually: Error-prone, requires modifying every service dispatcher
- gRPC interceptor to capture events: Events aren't gRPC requests; they're internal state changes
