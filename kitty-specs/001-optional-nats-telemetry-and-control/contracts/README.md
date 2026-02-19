# NATS Contracts

## Proto Files

| File | Package | Purpose |
|---|---|---|
| `telemetry-v1.proto` | `feos.nats.telemetry.v1` | Telemetry event envelope and payloads |
| `nats-control-v1.proto` | `feos.nats.control.v1` | Control envelope, response, streaming setup |

## Versioning Strategy

- Proto packages use `v1` suffix for major version
- Breaking changes require a new major version (`v2`)
- Additive changes (new fields, new enum values) are backward-compatible in `v1`
- Subject hierarchy includes no version component (versioning is in the proto package)

## Subject Mapping

### Telemetry Subjects (JetStream)

```
{prefix}.{node_id}.telemetry.logs                              → TelemetryEvent (LOG)
{prefix}.{node_id}.telemetry.lifecycle.vm.{vm_id}              → TelemetryEvent (LIFECYCLE)
{prefix}.{node_id}.telemetry.lifecycle.container.{container_id} → TelemetryEvent (LIFECYCLE)
{prefix}.{node_id}.telemetry.audit                             → TelemetryEvent (AUDIT)
{prefix}.{node_id}.telemetry.health                            → TelemetryEvent (HEALTH / BUFFER_OVERFLOW)
```

**JetStream Stream**: `{jetstream_stream}` (default: `FEOS`)
**Stream Subjects**: `{prefix}.*.telemetry.>` (captures all nodes)

### Control Subjects (Request/Reply)

```
{prefix}.{node_id}.control.vm.create_vm          → ControlEnvelope(CreateVmRequest)      → ControlResponse(CreateVmResponse)
{prefix}.{node_id}.control.vm.start_vm            → ControlEnvelope(StartVmRequest)       → ControlResponse(StartVmResponse)
{prefix}.{node_id}.control.vm.get_vm              → ControlEnvelope(GetVmRequest)         → ControlResponse(VmInfo)
{prefix}.{node_id}.control.vm.delete_vm            → ControlEnvelope(DeleteVmRequest)      → ControlResponse(DeleteVmResponse)
{prefix}.{node_id}.control.vm.list_vms             → ControlEnvelope(ListVmsRequest)       → ControlResponse(ListVmsResponse)
{prefix}.{node_id}.control.vm.ping_vm              → ControlEnvelope(PingVmRequest)        → ControlResponse(PingVmResponse)
{prefix}.{node_id}.control.vm.shutdown_vm          → ControlEnvelope(ShutdownVmRequest)    → ControlResponse(ShutdownVmResponse)
{prefix}.{node_id}.control.vm.pause_vm             → ControlEnvelope(PauseVmRequest)       → ControlResponse(PauseVmResponse)
{prefix}.{node_id}.control.vm.resume_vm            → ControlEnvelope(ResumeVmRequest)      → ControlResponse(ResumeVmResponse)
{prefix}.{node_id}.control.vm.attach_disk          → ControlEnvelope(AttachDiskRequest)    → ControlResponse(AttachDiskResponse)
{prefix}.{node_id}.control.vm.detach_disk          → ControlEnvelope(DetachDiskRequest)    → ControlResponse(DetachDiskResponse)
{prefix}.{node_id}.control.vm.attach_nic           → ControlEnvelope(AttachNicRequest)     → ControlResponse(AttachNicResponse)
{prefix}.{node_id}.control.vm.detach_nic           → ControlEnvelope(DetachNicRequest)     → ControlResponse(DetachNicResponse)

{prefix}.{node_id}.control.vm.stream_vm_events     → ControlEnvelope(StreamVmEventsRequest)  → StreamSetupResponse
{prefix}.{node_id}.control.vm.stream_vm_console    → OUT OF SCOPE v1 (bidirectional)

{prefix}.{node_id}.control.container.create_container    → ControlEnvelope → ControlResponse
{prefix}.{node_id}.control.container.start_container     → ControlEnvelope → ControlResponse
{prefix}.{node_id}.control.container.stop_container      → ControlEnvelope → ControlResponse
{prefix}.{node_id}.control.container.get_container       → ControlEnvelope → ControlResponse
{prefix}.{node_id}.control.container.list_containers     → ControlEnvelope → ControlResponse
{prefix}.{node_id}.control.container.delete_container    → ControlEnvelope → ControlResponse
{prefix}.{node_id}.control.container.stream_container_logs   → ControlEnvelope → StreamSetupResponse
{prefix}.{node_id}.control.container.stream_container_events → ControlEnvelope → StreamSetupResponse

{prefix}.{node_id}.control.host.hostname             → ControlEnvelope → ControlResponse
{prefix}.{node_id}.control.host.get_memory           → ControlEnvelope → ControlResponse
{prefix}.{node_id}.control.host.get_cpu_info         → ControlEnvelope → ControlResponse
{prefix}.{node_id}.control.host.get_kernel_stats     → ControlEnvelope → ControlResponse
{prefix}.{node_id}.control.host.get_network_info     → ControlEnvelope → ControlResponse
{prefix}.{node_id}.control.host.shutdown             → ControlEnvelope → ControlResponse
{prefix}.{node_id}.control.host.reboot               → ControlEnvelope → ControlResponse
{prefix}.{node_id}.control.host.upgrade_feos_binary  → ControlEnvelope → ControlResponse
{prefix}.{node_id}.control.host.get_version_info     → ControlEnvelope → ControlResponse
{prefix}.{node_id}.control.host.stream_kernel_logs   → ControlEnvelope → StreamSetupResponse
{prefix}.{node_id}.control.host.stream_feos_logs     → ControlEnvelope → StreamSetupResponse

{prefix}.{node_id}.control.image.pull_image          → ControlEnvelope → ControlResponse
{prefix}.{node_id}.control.image.list_images         → ControlEnvelope → ControlResponse
{prefix}.{node_id}.control.image.delete_image        → ControlEnvelope → ControlResponse
{prefix}.{node_id}.control.image.watch_image_status  → ControlEnvelope → StreamSetupResponse
```

### Streaming Subjects (Ephemeral)

```
{prefix}.{node_id}.stream.{correlation_id}        → StreamItem (repeated)
```

Stream ends when a StreamItem with `is_final = true` is received, or when the subject receives no messages for the timeout period.

## Wildcard Subscriptions

| Pattern | Captures |
|---|---|
| `{prefix}.*.telemetry.>` | All telemetry from all nodes |
| `{prefix}.*.telemetry.logs` | All log events from all nodes |
| `{prefix}.*.telemetry.lifecycle.>` | All lifecycle events from all nodes |
| `{prefix}.{node_id}.telemetry.>` | All telemetry from a specific node |
| `{prefix}.{node_id}.control.>` | All control subjects for a specific node |
| `{prefix}.*.control.vm.>` | All VM control from all nodes |

## Message Size Considerations

NATS default max payload is 1 MiB. Most gRPC responses are well within this limit. For potentially large responses (e.g., `ListVmsResponse` with many VMs), the control proxy checks response size before sending and returns `PAYLOAD_TOO_LARGE` status if exceeded. Clients should use direct gRPC for bulk queries.
