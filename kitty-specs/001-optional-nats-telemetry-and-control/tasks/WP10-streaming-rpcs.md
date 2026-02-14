---
work_package_id: WP10
title: Server-Streaming RPCs Over NATS
lane: planned
dependencies: []
subtasks: [T051, T052, T053, T054, T055, T056]
history:
- date: '2026-02-14'
  action: created
  agent: claude
---

# WP10: Server-Streaming RPCs Over NATS

**Objective**: Implement the ephemeral subject pattern for server-streaming RPCs over NATS. When a client requests a streaming RPC, the server replies with a `StreamSetupResponse` containing an ephemeral subject, then publishes each streamed item as a `StreamItem` on that subject.

**Implementation command**: `spec-kitty implement WP10 --base WP09`

## Context

NATS request/reply is inherently unary. For server-streaming RPCs (7 total across all services), we use ephemeral subjects:

1. Client publishes `ControlEnvelope` to the control subject (e.g., `feos.node1.control.vm.stream_vm_events`)
2. Server replies with `StreamSetupResponse { stream_subject: "feos.node1.stream.<correlation_id>" }`
3. Server spawns a task that calls the tonic streaming method and publishes each item as `StreamItem` to the stream_subject
4. Stream ends with `StreamItem { is_final: true }`

**Streaming RPCs** (from contracts/README.md):

| Service | RPC | Subject | Item Type |
|---|---|---|---|
| VM | StreamVmEvents | control.vm.stream_vm_events | VmEvent |
| Container | StreamContainerLogs | control.container.stream_container_logs | LogEntry |
| Container | StreamContainerEvents | control.container.stream_container_events | ContainerEvent |
| Host | StreamKernelLogs | control.host.stream_kernel_logs | KernelLogEntry |
| Host | StreamFeOSLogs | control.host.stream_feos_logs | FeosLogEntry |
| Image | WatchImageStatus | control.image.watch_image_status | ImageStatusResponse |

**Out of scope**: StreamVmConsole (bidirectional) — deferred to v2.

## Subtasks

### T051: Implement `handle_streaming_request()`

**File**: `feos/nats/src/streaming.rs`

**Steps**:
1. `pub async fn handle_streaming_request(msg: async_nats::Message, client: async_nats::Client, subjects: &SubjectBuilder, authorizer: &Authorizer, proxy: &impl StreamingProxy)`:
2. Pipeline:
   ```
   a. Deserialize ControlEnvelope from msg.payload
   b. Check authorization
   c. Generate ephemeral stream_subject: subjects.stream(&envelope.correlation_id)
   d. Reply with StreamSetupResponse { stream_subject, status: OK }
   e. Spawn stream forwarder task (T052)
   ```
3. Error handling: If setup fails, reply with `StreamSetupResponse { status: ERROR, error_message }`

### T052: Stream forwarder task

**Purpose**: Spawned task that reads from a tonic server-stream and publishes each item to the ephemeral NATS subject.

**Steps**:
1. Define a generic forwarder:
```rust
async fn forward_stream<T: prost::Message>(
    client: &async_nats::Client,
    stream_subject: &str,
    mut stream: tonic::Streaming<T>,
) {
    let mut sequence: u64 = 0;
    loop {
        match stream.message().await {
            Ok(Some(item)) => {
                sequence += 1;
                let stream_item = StreamItem {
                    sequence,
                    payload: item.encode_to_vec(),
                    is_final: false,
                    error_message: String::new(),
                };
                if let Err(e) = client.publish(stream_subject.to_string(), stream_item.encode_to_vec().into()).await {
                    log::warn!("Failed to publish stream item: {e}");
                    break;
                }
            }
            Ok(None) => {
                // Stream completed
                break;
            }
            Err(status) => {
                // Stream error
                let error_item = StreamItem {
                    sequence: sequence + 1,
                    payload: vec![],
                    is_final: true,
                    error_message: status.message().to_string(),
                };
                let _ = client.publish(stream_subject.to_string(), error_item.encode_to_vec().into()).await;
                return;
            }
        }
    }
    // Send final marker
    // ... (T053)
}
```

### T053: Stream completion

**Steps**:
1. After the stream ends (Ok(None)), send a final `StreamItem`:
```rust
let final_item = StreamItem {
    sequence: sequence + 1,
    payload: vec![],
    is_final: true,
    error_message: String::new(),
};
client.publish(stream_subject.to_string(), final_item.encode_to_vec().into()).await?;
```
2. On error, the error_message is set in the final StreamItem

### T054: VM streaming RPCs

**Steps**:
1. Handle `stream_vm_events`:
   - Deserialize `StreamVmEventsRequest` from envelope payload
   - Call `VmApiHandler::stream_vm_events(Request::new(request))` to get a `Response<Streaming<VmEvent>>`
   - Pass the `Streaming<VmEvent>` to `forward_stream()`
2. Subscribe to `subjects.control("vm", "stream_vm_events")` in `ControlIngress::start()`
3. Route to the streaming handler instead of the unary handler

### T055: Container + Host + Image streaming RPCs

**Steps**:
1. **Container streaming**:
   - `stream_container_logs`: deserialize `StreamContainerLogsRequest`, call `ContainerApiHandler::stream_container_logs()`, forward `Streaming<LogEntry>`
   - `stream_container_events`: deserialize `StreamContainerEventsRequest`, call `ContainerApiHandler::stream_container_events()`, forward `Streaming<ContainerEvent>`

2. **Host streaming**:
   - `stream_kernel_logs`: deserialize `StreamKernelLogsRequest`, call `HostApiHandler::stream_kernel_logs()`, forward `Streaming<KernelLogEntry>`
   - `stream_feos_logs`: deserialize `StreamFeosLogsRequest`, call `HostApiHandler::stream_feos_logs()`, forward `Streaming<FeosLogEntry>`

3. **Image streaming**:
   - `watch_image_status`: deserialize `WatchImageStatusRequest`, call `ImageApiHandler::watch_image_status()`, forward `Streaming<ImageStatusResponse>`

4. Subscribe to all streaming subjects and route to streaming handler

### T056: Stream cleanup on client disconnect

**Purpose**: Detect when a client unsubscribes from the ephemeral stream subject and clean up server-side resources.

**Steps**:
1. Option A (simple): Set a maximum stream duration timeout (e.g., 30 minutes). The forwarder task auto-cancels after this.
2. Option B (heartbeat): Periodically publish a heartbeat StreamItem (sequence=0, is_final=false, empty payload). If publish fails (no subscribers), assume client disconnected and drop the stream.
3. The `forward_stream()` task holds a `JoinHandle` — dropping it cancels the underlying tonic stream.
4. Track active streams in a `HashMap<String, JoinHandle>` on `ControlIngress` for cleanup on shutdown.

**Recommendation**: Start with Option A (timeout) for simplicity. Heartbeat can be added later if needed.

## Definition of Done

- [ ] `StreamSetupResponse` correctly returned with ephemeral stream_subject
- [ ] Stream forwarder publishes each item as `StreamItem` with monotonic sequence
- [ ] Final `StreamItem { is_final: true }` sent on stream completion or error
- [ ] All 6 streaming RPCs are wired (StreamVmEvents, StreamContainerLogs, StreamContainerEvents, StreamKernelLogs, StreamFeOSLogs, WatchImageStatus)
- [ ] Stream cleanup/timeout prevents resource leaks
- [ ] `cargo check --features nats` passes

## Risks

- **Tonic streaming access**: Need to call the tonic trait methods that return `Streaming<T>`. Verify the `ApiHandler` types implement these correctly.
- **Race condition**: Client must subscribe to ephemeral subject before the server starts publishing. The StreamSetupResponse gives the client the subject name first, then publishing starts. A brief delay between reply and first publish may be needed.
