---
work_package_id: WP12
title: Server-Streaming RPCs Over NATS
lane: planned
dependencies: []
subtasks: [T065, T066, T067, T068, T069, T070]
history:
- date: '2026-02-14'
  action: created
  agent: claude
---

# WP12: Server-Streaming RPCs Over NATS

**Objective**: Implement server-streaming RPC support over NATS using the ephemeral subject pattern. The initial request returns a `StreamSetupResponse` with a `stream_subject`; the server publishes `StreamItem` messages to that subject. Covers 6 streaming RPCs across VM, Container, Host, and Image services. StreamVmConsole (bidirectional) is out of scope.

**Implementation command**: `spec-kitty implement WP12 --base WP11`

## Context

NATS request/reply is inherently unary, so server-streaming RPCs need a different pattern. The client sends a `ControlEnvelope` request. The server replies with a `StreamSetupResponse` containing an ephemeral `stream_subject` (based on the correlation_id). The server then subscribes to the tonic server-stream and publishes each item as a `StreamItem` to the ephemeral subject. A final `StreamItem{is_final: true}` signals completion.

**Key files**:
- `feos/nats/src/control.rs` — ControlIngress (from WP10)
- `proto/v1/nats_control.proto` — StreamSetupResponse, StreamItem
- `proto/v1/vm.proto` — StreamVmEvents (server-streaming)
- `proto/v1/container.proto` — StreamContainerLogs, StreamContainerEvents
- `proto/v1/host.proto` — StreamKernelLogs, StreamFeOSLogs
- `proto/v1/image.proto` — WatchImageStatus

## Subtasks

### T065: Implement `handle_streaming_request()`

**File**: `feos/nats/src/streaming.rs`

**Steps**:
```rust
pub async fn handle_streaming_request(
    msg: async_nats::Message,
    client: &async_nats::Client,
    authorizer: &Authorizer,
    subjects: &SubjectBuilder,
    dispatch_stream_fn: impl AsyncFn(&str, &[u8]) -> Result<Box<dyn Stream<Item = Result<Vec<u8>>> + Send + Unpin>>,
) {
    // 1. Deserialize ControlEnvelope
    let envelope = match ControlEnvelope::decode(msg.payload.as_ref()) {
        Ok(e) => e,
        Err(e) => {
            reply_stream_error(&msg, &format!("invalid envelope: {e}")).await;
            return;
        }
    };

    // 2. Check authorization
    match authorizer.check(&envelope.principal_id, &envelope.groups, &envelope.service, &envelope.rpc) {
        AuthzDecision::Allow => {}
        AuthzDecision::Deny(reason) => {
            reply_stream_error(&msg, &reason).await;
            return;
        }
    }

    // 3. Generate ephemeral stream subject
    let stream_subject = subjects.stream(&envelope.correlation_id);

    // 4. Reply with StreamSetupResponse
    let setup = StreamSetupResponse {
        correlation_id: envelope.correlation_id.clone(),
        stream_subject: stream_subject.clone(),
        status: ControlStatus::Ok as i32,
        error_message: String::new(),
    };
    if let Some(ref reply) = msg.reply {
        let _ = client.publish(reply.clone(), setup.encode_to_vec().into()).await;
    }

    // 5. Start tonic server-stream and spawn forwarder (T066)
    match dispatch_stream_fn(&envelope.rpc, &envelope.payload).await {
        Ok(stream) => {
            let client = client.clone();
            tokio::spawn(forward_stream(stream, client, stream_subject));
        }
        Err(e) => {
            // Stream setup failed — publish error item
            let error_item = StreamItem {
                sequence: 0,
                payload: Vec::new(),
                is_final: true,
                error_message: e.to_string(),
            };
            let _ = client.publish(stream_subject, error_item.encode_to_vec().into()).await;
        }
    }
}
```

### T066: Implement stream forwarder task

**File**: `feos/nats/src/streaming.rs`

**Steps**:
```rust
async fn forward_stream(
    mut stream: Box<dyn Stream<Item = Result<Vec<u8>>> + Send + Unpin>,
    client: async_nats::Client,
    subject: String,
) {
    let mut sequence = 1u64;

    while let Some(item) = stream.next().await {
        match item {
            Ok(payload) => {
                let stream_item = StreamItem {
                    sequence,
                    payload,
                    is_final: false,
                    error_message: String::new(),
                };
                if let Err(e) = client.publish(subject.clone(), stream_item.encode_to_vec().into()).await {
                    log::warn!("Failed to publish stream item: {e}");
                    break;
                }
                sequence += 1;
            }
            Err(e) => {
                // T067: Stream error — publish error item
                let error_item = StreamItem {
                    sequence,
                    payload: Vec::new(),
                    is_final: true,
                    error_message: e.to_string(),
                };
                let _ = client.publish(subject.clone(), error_item.encode_to_vec().into()).await;
                return;
            }
        }
    }

    // T067: Stream completed normally
    let final_item = StreamItem {
        sequence,
        payload: Vec::new(),
        is_final: true,
        error_message: String::new(),
    };
    let _ = client.publish(subject, final_item.encode_to_vec().into()).await;
}
```

### T067: Stream completion and error handling

Already integrated into T066's `forward_stream()`:
- Normal completion: `is_final: true`, empty error
- Error: `is_final: true`, error_message set
- Publish failure mid-stream: break out of loop (client will detect missing items or timeout)

### T068: VM streaming RPCs

**File**: `feos/nats/src/proxy.rs` (or `streaming.rs`)

**Steps**: Add streaming dispatch for VM:

| RPC | snake_case | Request | Stream Item |
|---|---|---|---|
| StreamVmEvents | `stream_vm_events` | StreamVmEventsRequest | VmEvent |

```rust
pub async fn dispatch_vm_stream(
    vm_service: &VmServiceImpl,
    rpc: &str,
    payload: &[u8],
) -> Result<Box<dyn Stream<Item = Result<Vec<u8>>> + Send + Unpin>> {
    match rpc {
        "stream_vm_events" => {
            let req = StreamVmEventsRequest::decode(payload)?;
            let stream = vm_service.stream_vm_events(tonic::Request::new(req)).await?;
            // Convert tonic::Streaming<VmEvent> to Stream<Item = Result<Vec<u8>>>
            let mapped = stream.into_inner().map(|item| {
                item.map(|event| event.encode_to_vec())
                    .map_err(|e| anyhow::anyhow!("stream error: {e}"))
            });
            Ok(Box::new(mapped))
        }
        _ => Err(anyhow::anyhow!("unknown streaming VM RPC: {rpc}")),
    }
}
```

**Note**: StreamVmConsole is OUT OF SCOPE for v1 (bidirectional).

### T069: Container, Host, and Image streaming RPCs

**File**: `feos/nats/src/proxy.rs`

**Steps**: Add streaming dispatch for remaining services:

| Service | RPC | snake_case |
|---|---|---|
| Container | StreamContainerLogs | `stream_container_logs` |
| Container | StreamContainerEvents | `stream_container_events` |
| Host | StreamKernelLogs | `stream_kernel_logs` |
| Host | StreamFeOSLogs | `stream_feos_logs` |
| Image | WatchImageStatus | `watch_image_status` |

Each follows the same pattern: decode request → call tonic streaming method → map stream items to `Vec<u8>`.

### T070: Stream cleanup

**File**: `feos/nats/src/streaming.rs`

**Steps**:
Stream forwarder tasks need cleanup when:
1. **Client unsubscribes**: The forwarder can't directly detect this. Use a heartbeat approach:
   - The forwarder periodically checks if the NATS connection is alive
   - Alternatively, set a timeout on the stream (if no items for N seconds, consider the stream dead)
2. **NATS disconnects**: The publish will fail, causing the forwarder to break out of the loop
3. **FeOS shutdown**: The forwarder task is killed when the tokio runtime shuts down

For v1, the simplest approach:
```rust
// Add a maximum stream duration timeout
let result = tokio::time::timeout(
    Duration::from_secs(3600), // 1 hour max stream duration
    forward_stream(stream, client, subject),
).await;
```

More sophisticated cleanup (NATS subscription tracking) can be added in a future version.

## Definition of Done

- [ ] `handle_streaming_request()` sends StreamSetupResponse with ephemeral subject
- [ ] Stream forwarder publishes StreamItem messages with monotonic sequence numbers
- [ ] `is_final: true` sent on stream completion (success or error)
- [ ] StreamVmEvents works over NATS
- [ ] StreamContainerLogs, StreamContainerEvents work over NATS
- [ ] StreamKernelLogs, StreamFeOSLogs work over NATS
- [ ] WatchImageStatus works over NATS
- [ ] Stream cleanup on errors and timeouts
- [ ] `cargo check --features nats` passes

## Risks

- **Tonic streaming API**: The exact API for consuming tonic server streams from the server side (not client side) needs investigation. The service impl returns a `Response<ReceiverStream<...>>` or similar — read the actual implementation.
- **Ephemeral subject race**: The client must subscribe to the stream_subject before the first item is published. The protocol design expects the client to subscribe before sending the request, but there's a small race window. For v1 this is acceptable.
- **Memory leaks**: If a client requests a stream and never reads it, the forwarder task accumulates in memory. The 1-hour timeout (T070) prevents indefinite accumulation.
