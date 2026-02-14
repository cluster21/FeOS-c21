# Data Model: Optional NATS Telemetry and Control

## Configuration Entities

### OtelConfig

Top-level configuration for the OTel layer, deserialized from a TOML `[otel]` section. Independent of NATS.

| Field | Type | Default | Constraints |
|---|---|---|---|
| `enabled` | `bool` | `false` | |
| `service_name` | `String` | `"feos"` | Non-empty |
| `exporters` | `Vec<String>` | `[]` | Valid exporter names (e.g., `"stdout"`, `"nats"`) |

### NatsBackendConfig

Top-level configuration for the NATS backend, deserialized from a TOML `[nats]` section.

| Field | Type | Default | Constraints |
|---|---|---|---|
| `enabled` | `bool` | `false` | |
| `servers` | `Vec<String>` | `[]` | Non-empty when enabled; valid NATS URLs |
| `subject_prefix` | `String` | `"feos"` | Non-empty, alphanumeric + dots |
| `node_id` | `String` | hostname | Non-empty, alphanumeric + hyphens |
| `jetstream_stream` | `String` | `"FEOS"` | Non-empty, uppercase alphanumeric + underscores |
| `replay_buffer_max_bytes` | `u64` | `268435456` (256 MiB) | > 0, <= 1073741824 (1 GiB) |
| `auth` | `AuthConfig` | disabled | |
| `tls` | `TlsConfig` | disabled | |
| `authz` | `AuthzConfig` | disabled | |

### AuthConfig

| Field | Type | Default | Constraints |
|---|---|---|---|
| `mode` | `AuthMode` | `Disabled` | Enum: Disabled, NKey, Jwt, UserPass |
| `nkey_seed_path` | `Option<PathBuf>` | `None` | Required when mode = NKey |
| `jwt_credentials_path` | `Option<PathBuf>` | `None` | Required when mode = Jwt |
| `username` | `Option<String>` | `None` | Required when mode = UserPass |
| `password` | `Option<String>` | `None` | Required when mode = UserPass |

### TlsConfig

| Field | Type | Default | Constraints |
|---|---|---|---|
| `enabled` | `bool` | `false` | |
| `ca_path` | `Option<PathBuf>` | `None` | Required when enabled |
| `client_cert_path` | `Option<PathBuf>` | `None` | Optional (for mTLS) |
| `client_key_path` | `Option<PathBuf>` | `None` | Required if client_cert_path set |

### AuthzConfig

| Field | Type | Default | Constraints |
|---|---|---|---|
| `mode` | `AuthzMode` | `Disabled` | Enum: Disabled, PrincipalRequired, Policy |
| `policy_path` | `Option<PathBuf>` | `None` | Required when mode = Policy |

### AuthorizationPolicy (loaded from TOML file)

| Field | Type | Description |
|---|---|---|
| `rules` | `Vec<AuthzRule>` | Ordered list, first-match semantics |

### AuthzRule

| Field | Type | Description |
|---|---|---|
| `principal_id` | `String` | Glob pattern matching principal identity |
| `groups` | `Option<Vec<String>>` | Optional group membership requirement |
| `services` | `Vec<String>` | Glob patterns for allowed services (vm, container, host, image) |
| `rpcs` | `Vec<String>` | Glob patterns for allowed RPC names |
| `effect` | `AuthzEffect` | Enum: Allow, Deny |

## Telemetry Entities

### TelemetryEvent (protobuf)

Canonical envelope for all telemetry events published to NATS.

| Field | Type | Description |
|---|---|---|
| `event_id` | `string` | UUID v4, unique per event |
| `kind` | `TelemetryEventKind` | Enum: LOG, LIFECYCLE, AUDIT, HEALTH, BUFFER_OVERFLOW |
| `node_id` | `string` | Source node identifier |
| `timestamp` | `google.protobuf.Timestamp` | Event occurrence time |
| `service_name` | `string` | Originating service (vm, container, host, image, feos) |
| `resource_id` | `string` | VM ID, container ID, or empty for system events |
| `correlation_id` | `string` | Links related events (e.g., request -> audit -> lifecycle) |
| `attributes` | `map<string, string>` | OTel semantic convention key-value pairs |
| `extension_payload` | `oneof` | One of: LogPayload, LifecyclePayload, AuditPayload, HealthPayload, BufferOverflowPayload |

### LogPayload

| Field | Type | Description |
|---|---|---|
| `level` | `string` | Log level (ERROR, WARN, INFO, DEBUG, TRACE) |
| `target` | `string` | Logger target (module path) |
| `body` | `string` | Log message text |
| `seq` | `uint64` | Sequence number from feos_logger |

### LifecyclePayload

| Field | Type | Description |
|---|---|---|
| `entity_type` | `string` | "vm" or "container" |
| `entity_id` | `string` | VM ID or container ID |
| `previous_state` | `string` | State before transition |
| `current_state` | `string` | State after transition |
| `reason` | `string` | Human-readable reason |

### AuditPayload

| Field | Type | Description |
|---|---|---|
| `service` | `string` | Target service name |
| `rpc` | `string` | RPC method name |
| `principal_id` | `string` | Caller identity (if available) |
| `source` | `string` | "grpc" or "nats" |
| `correlation_id` | `string` | Request correlation ID |
| `outcome` | `string` | "success", "error", "denied" |
| `error_message` | `string` | Error details if failed |
| `duration_ms` | `uint64` | Request processing time |

### HealthPayload

| Field | Type | Description |
|---|---|---|
| `state` | `string` | CONNECTED, DISCONNECTED, RECONNECTING |
| `detail` | `string` | Human-readable detail |
| `retry_count` | `uint32` | Number of reconnection attempts |

### BufferOverflowPayload

| Field | Type | Description |
|---|---|---|
| `dropped_count` | `uint64` | Events evicted from buffer |
| `queued_count` | `uint64` | Events currently buffered |
| `buffer_bytes` | `uint64` | Current buffer size in bytes |
| `buffer_max_bytes` | `uint64` | Maximum buffer capacity |

## Control Entities

### ControlEnvelope (protobuf)

Wraps gRPC request/response bytes for transport over NATS.

| Field | Type | Description |
|---|---|---|
| `correlation_id` | `string` | UUID for deduplication and correlation |
| `service` | `string` | Target service: "vm", "container", "host", "image" |
| `rpc` | `string` | Target RPC name in snake_case |
| `principal_id` | `string` | Caller identity for authorization |
| `groups` | `repeated string` | Caller group memberships |
| `deadline_ms` | `uint64` | Request timeout in milliseconds (0 = default 30s) |
| `payload` | `bytes` | Serialized protobuf request message |

### ControlResponse (protobuf)

| Field | Type | Description |
|---|---|---|
| `correlation_id` | `string` | Echoes request correlation_id |
| `status` | `ControlStatus` | Enum: OK, ERROR, UNAUTHORIZED, NOT_FOUND, TIMEOUT, PAYLOAD_TOO_LARGE |
| `error_message` | `string` | Error details if status != OK |
| `payload` | `bytes` | Serialized protobuf response message |

### StreamSetupResponse (protobuf)

Returned for server-streaming RPCs instead of a direct response.

| Field | Type | Description |
|---|---|---|
| `correlation_id` | `string` | Echoes request correlation_id |
| `stream_subject` | `string` | Ephemeral NATS subject for streamed items |
| `status` | `ControlStatus` | OK or error |
| `error_message` | `string` | Error details if failed |

### StreamItem (protobuf)

Individual item published to a stream subject.

| Field | Type | Description |
|---|---|---|
| `sequence` | `uint64` | Monotonic sequence number within this stream |
| `payload` | `bytes` | Serialized protobuf response message |
| `is_final` | `bool` | True if this is the last item (stream complete) |
| `error_message` | `string` | Set if stream terminated with error |

## Runtime Entities (Rust-only, not protobuf)

### OtelExporter (trait)

Pluggable export backend for telemetry events. Defined in `feos-otel`.

```rust
#[async_trait]
pub trait OtelExporter: Send + Sync {
    async fn export(&self, event: &TelemetryEvent) -> Result<()>;
    fn name(&self) -> &str;
}
```

Implementations:
- `StdoutJsonExporter` (in `feos-otel`): Writes OTLP-compatible JSON lines to stdout
- `NatsJetStreamExporter` (in `feos-nats`): Publishes to NATS JetStream subjects

### TelemetrySender

Cheaply cloneable, non-blocking handle for submitting telemetry events. Defined in `feos-otel`.

| Field | Type | Description |
|---|---|---|
| `inner` | `Option<mpsc::Sender<TelemetryPayload>>` | None = no-op mode |

Methods: `try_send(&self, payload)` (never blocks), `noop() -> Self`, `is_active() -> bool`

### TelemetryConsumer

Async loop that receives events from `TelemetrySender` and dispatches to registered `OtelExporter` instances. Defined in `feos-otel`.

| Field | Type | Description |
|---|---|---|
| `rx` | `mpsc::Receiver<TelemetryPayload>` | Event receiver from sender handles |
| `exporters` | `Vec<Box<dyn OtelExporter>>` | Registered export backends |

### StdoutJsonExporter

Built-in exporter writing OTLP-compatible JSON lines to stdout. Defined in `feos-otel`.

| Field | Type | Description |
|---|---|---|
| `writer` | `Stdout` | Stdout handle |

### NatsJetStreamExporter

NATS JetStream exporter implementing `OtelExporter`. Defined in `feos-nats`. Publishes events to per-kind NATS subjects and uses `ReplayBuffer` for outage resilience.

| Field | Type | Description |
|---|---|---|
| `jetstream` | `async_nats::jetstream::Context` | JetStream context |
| `subjects` | `SubjectBuilder` | Subject construction |
| `replay_buffer` | `ReplayBuffer` | Bounded buffer for outage resilience |
| `connectivity` | `Arc<Mutex<ConnectivityState>>` | Connection state |

### ReplayBuffer

| Field | Type | Description |
|---|---|---|
| `buffer` | `VecDeque<BufferedEvent>` | FIFO queue of pre-serialized events |
| `current_bytes` | `u64` | Total bytes currently buffered |
| `max_bytes` | `u64` | Configured maximum |
| `overflow_count` | `u64` | Total events evicted since startup |

### BufferedEvent

| Field | Type | Description |
|---|---|---|
| `subject` | `String` | Target NATS subject |
| `data` | `Vec<u8>` | Pre-serialized protobuf bytes |
| `timestamp` | `DateTime<Utc>` | When the event was buffered |

### ConnectivityState

State machine: DISCONNECTED -> CONNECTED, CONNECTED -> RECONNECTING -> CONNECTED

| Field | Type | Description |
|---|---|---|
| `state` | `ConnState` | Enum: Connected, Disconnected, Reconnecting |
| `since` | `DateTime<Utc>` | When current state was entered |
| `retry_count` | `u32` | Reconnection attempts in current outage |

### SubjectBuilder

| Field | Type | Description |
|---|---|---|
| `prefix` | `String` | Configurable subject prefix |
| `node_id` | `String` | Node identifier |

Methods: `telemetry_logs()`, `telemetry_lifecycle_vm(vm_id)`, `telemetry_lifecycle_container(container_id)`, `telemetry_audit()`, `telemetry_health()`, `control(service, rpc)`, `stream(correlation_id)`, `stream_done(correlation_id)`, `wildcard_telemetry()`, `wildcard_control()`.

## Entity Relationships

```
OtelConfig
└── exporters list → selects OtelExporter implementations

NatsBackendConfig
├── AuthConfig
├── TlsConfig
└── AuthzConfig
    └── AuthorizationPolicy
        └── AuthzRule[]

OTel Layer (feos-otel, standalone)
├── TelemetrySender (cheaply cloneable mpsc handle)
│   └── TelemetryConsumer (async loop)
│       ├── dispatches to Vec<Box<dyn OtelExporter>>
│       │   ├── StdoutJsonExporter (built-in)
│       │   └── NatsJetStreamExporter (from feos-nats, when nats feature enabled)
│       └── receives TelemetryEvent (LOG | LIFECYCLE | AUDIT | HEALTH | BUFFER_OVERFLOW)
├── OTel attribute constants (attributes.rs)
└── TelemetryEvent construction helpers (events.rs)

NatsBackend (feos-nats, depends on feos-otel)
├── SubjectBuilder (from config)
├── NatsJetStreamExporter (implements OtelExporter)
│   ├── publishes to JetStream per-kind subjects
│   └── ReplayBuffer (on publish failure)
│       └── BufferedEvent[]
├── ControlIngress
│   ├── subscribes to control subjects
│   ├── evaluates AuthorizationPolicy
│   ├── dispatches to tonic service implementations
│   └── publishes ControlResponse / StreamSetupResponse
└── ConnectivityState
    └── emits HealthPayload events via TelemetrySender
```

## OTel Semantic Convention Attributes

Standard attributes included on all TelemetryEvent messages:

| Attribute Key | Source | Example Value |
|---|---|---|
| `service.name` | Constant | `"feos"` |
| `service.version` | `feos_utils::version` | `"0.5.0"` |
| `service.instance.id` | Config `node_id` | `"node-42"` |
| `host.name` | Hostname | `"hypervisor-01"` |

Additional attributes per event kind:

| Kind | Attribute Key | Description |
|---|---|---|
| LOG | `log.iostream` | `"stdout"` |
| LOG | `log.body` | Log message text |
| LOG | `log.severity_text` | Log level string |
| LIFECYCLE | `feos.entity.type` | `"vm"` or `"container"` |
| LIFECYCLE | `feos.entity.id` | VM/container ID |
| LIFECYCLE | `feos.state.previous` | Previous state |
| LIFECYCLE | `feos.state.current` | Current state |
| AUDIT | `rpc.service` | gRPC service name |
| AUDIT | `rpc.method` | gRPC method name |
| AUDIT | `enduser.id` | Principal identity |
| AUDIT | `rpc.grpc.status_code` | gRPC status code |
