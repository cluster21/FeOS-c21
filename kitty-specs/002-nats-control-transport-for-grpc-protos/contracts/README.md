# Contracts: NATS Control Transport for gRPC Protos

## Contract Scope

This feature introduces transport contracts only:

- `nats-control-v1.proto`: request/reply envelope for control operations.
- `nats-observability-v1.proto`: log and metric event payload contracts.

Business payload contracts are reused from existing gRPC protobuf definitions in `proto/v1/`:

- `proto/v1/vm.proto`
- `proto/v1/container.proto`
- `proto/v1/host.proto`
- `proto/v1/image.proto`
- `proto/v1/task.proto`

No duplicate business-domain protobuf schemas are created in this feature.

## Subject Mapping Convention

Control request subjects (request/reply):

- `feos.<node_id>.control.<service>.<method>`

Examples:

- `feos.node-a.control.vm.create_vm`
- `feos.node-a.control.container.list_containers`
- `feos.node-a.control.host.hostname`
- `feos.node-a.control.image.pull_image`
- `feos.node-a.control.task.wait`

Wildcard subscription patterns (used by ingress listeners):

- `feos.<node_id>.control.>` — subscribe to all control requests for a specific node
- `feos.<node_id>.control.<service>.*` — subscribe to all methods of a specific service on a node
- `feos.*.control.>` — subscribe to control requests across all nodes (fleet-level)

Observability subjects:

- `feos.<node_id>.telemetry.logs`
- `feos.<node_id>.telemetry.metrics`

Observability wildcard patterns:

- `feos.<node_id>.telemetry.>` — subscribe to all telemetry for a specific node
- `feos.*.telemetry.>` — subscribe to all telemetry across all nodes

## Compatibility Rules

- Existing gRPC request/response message payloads are serialized unchanged and placed in envelope `payload` bytes.
- Transport metadata (identity, deadline, correlation) must not alter business payload semantics.
- Envelope versions are additive and backward-compatible within `v1`.

## Security Rules

- Control requests require authenticated principal identity in phase 1.
- Unauthenticated requests return `STATUS_UNAUTHENTICATED` and are auditable.

## Reliability Rules

- At-least-once delivery assumptions apply.
- Clients retry using the same `request_id` for duplicate safety handling.
- Duplicate suppression is signaled in response metadata.
