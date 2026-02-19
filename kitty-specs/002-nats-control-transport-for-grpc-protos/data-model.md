# Data Model: NATS Control Transport for gRPC Protos

## Configuration Entities

### NatsTransportConfig

Top-level NATS integration configuration.

| Field | Type | Description | Validation |
|---|---|---|---|
| `enabled` | boolean | Enables NATS transport path | Defaults to false |
| `servers` | list<string> | NATS server URLs | Required when enabled |
| `jetstream_stream` | string | JetStream stream name for control/observability data | Non-empty |
| `subject_prefix` | string | Base namespace for all subjects | Non-empty, stable across nodes |
| `node_id` | string | Node identity segment used in subjects | Non-empty, unique per node in environment |
| `request_timeout_ms` | integer | Default timeout for NATS request/reply handling | Positive integer |
| `dedup_window_seconds` | integer | Time window for transport-level duplicate suppression | Positive integer |
| `spool_path` | string | Filesystem path for local offline spool | Writable path when enabled |
| `spool_max_bytes` | integer | Max local spool size before eviction/backpressure rules apply | Positive integer, bounded by ops policy |

### NatsAuthConfig

Authentication material for trusted clients and service-side connectivity.

| Field | Type | Description | Validation |
|---|---|---|---|
| `mode` | enum | Authentication mode (`userpass`, `nkey`, `jwt`) | Must be one supported mode |
| `credentials_ref` | string | Reference/path to credential material | Required for selected mode |
| `required` | boolean | Enforces authenticated-only access for control subjects | Must be true in phase 1 |

## Transport Entities

### ControlRequestEnvelope

NATS request wrapper for all gRPC payloads.

| Field | Type | Description |
|---|---|---|
| `request_id` | string | Stable identity used for deduplication and retries |
| `correlation_id` | string | End-to-end trace/correlation identifier |
| `service` | string | Target gRPC service name |
| `method` | string | Target gRPC method name |
| `deadline_unix_ms` | integer | Client-declared deadline |
| `principal_id` | string | Authenticated caller identity |
| `payload` | bytes | Serialized request message from existing gRPC proto |
| `metadata` | map<string,string> | Non-business transport metadata |

### ControlResponseEnvelope

NATS response wrapper.

| Field | Type | Description |
|---|---|---|
| `request_id` | string | Echo from request |
| `correlation_id` | string | Echo/derived correlation id |
| `status` | enum | Terminal result (`ok`, `invalid`, `unauthenticated`, `timeout`, `error`) |
| `error_message` | string | Optional failure reason |
| `payload` | bytes | Serialized response proto payload |
| `duplicate_suppressed` | boolean | Indicates prior equivalent request already processed |

### MethodMapping

Canonical mapping between gRPC contracts and NATS subjects.

| Field | Type | Description |
|---|---|---|
| `grpc_fq_service` | string | Fully-qualified service identifier from proto |
| `grpc_method` | string | Method name from proto |
| `request_subject` | string | Request/reply subject pattern |
| `request_type` | string | Existing protobuf request type |
| `response_type` | string | Existing protobuf response type |
| `mode` | enum | `request_response` in phase 1 |

## Reliability Entities

### DedupRecord

Transport-level duplicate suppression entry.

| Field | Type | Description |
|---|---|---|
| `request_id` | string | Unique request identity key |
| `first_seen_at` | timestamp | First processing timestamp |
| `expires_at` | timestamp | Dedup expiration based on dedup window |
| `terminal_status` | string | Last terminal result for replayed response behavior |
| `response_snapshot` | bytes | Optional serialized response for duplicate replay |

### SpoolRecord

Disk-backed offline record pending JetStream publication.

| Field | Type | Description |
|---|---|---|
| `sequence` | integer | Monotonic local sequence number |
| `record_type` | enum | `control_audit`, `log_event`, `metric_event` |
| `subject` | string | Target NATS subject |
| `payload` | bytes | Serialized protobuf payload |
| `created_at` | timestamp | Local enqueue time |
| `retry_count` | integer | Replay attempt count |

### ReplayCheckpoint

Tracks progress replaying spool records to JetStream.

| Field | Type | Description |
|---|---|---|
| `last_replayed_sequence` | integer | Highest successfully replayed sequence |
| `updated_at` | timestamp | Last checkpoint update |

## Observability Entities

### LogTransportEvent

Structured log event published to NATS.

| Field | Type | Description |
|---|---|---|
| `event_id` | string | Unique event identity |
| `timestamp` | timestamp | Event timestamp |
| `level` | string | Log severity |
| `target` | string | Log target/source |
| `message` | string | Log body |
| `node_id` | string | Producing node |
| `correlation_id` | string | Optional request correlation |
| `attributes` | map<string,string> | Transport/observability metadata |

### MetricTransportEvent

Structured metric sample event published to NATS.

| Field | Type | Description |
|---|---|---|
| `event_id` | string | Unique metric event identity |
| `timestamp` | timestamp | Sample timestamp |
| `metric_name` | string | Metric identifier |
| `metric_type` | enum | `counter`, `gauge`, `histogram` |
| `value` | double | Sample value |
| `unit` | string | Unit label |
| `node_id` | string | Producing node |
| `correlation_id` | string | Optional request correlation |
| `attributes` | map<string,string> | Dimensions/tags |

## Security and Identity Entities

### TrustedPrincipal

Represents authenticated callers allowed to use NATS control subjects.

| Field | Type | Description |
|---|---|---|
| `principal_id` | string | Stable authenticated identity |
| `source` | string | Authentication source/mode |
| `authenticated_at` | timestamp | Authentication verification time |
| `session_context` | map<string,string> | Additional non-sensitive identity context |

## State Transitions

### NATS Connectivity State

`disconnected` -> `connecting` -> `connected` -> `degraded` -> `disconnected`

- While `disconnected`/`degraded`, events and replayable records are written to local spool.
- Upon return to `connected`, spool replay resumes from `ReplayCheckpoint`.

### Request Processing State

`received` -> `authenticated` -> `dedup_checked` -> `dispatched` -> `responded`

- Duplicate requests can short-circuit at `dedup_checked` and return prior terminal response.
- Failed authentication transitions directly to `responded` with `unauthenticated` status.

## Relationships

- `NatsTransportConfig` owns `NatsAuthConfig` and reliability parameters.
- `ControlRequestEnvelope` is resolved through `MethodMapping` before dispatch.
- `ControlRequestEnvelope.request_id` links to `DedupRecord`.
- `LogTransportEvent` and `MetricTransportEvent` may be persisted as `SpoolRecord` when offline.
- `ReplayCheckpoint` tracks committed replay progression for `SpoolRecord` entries.
