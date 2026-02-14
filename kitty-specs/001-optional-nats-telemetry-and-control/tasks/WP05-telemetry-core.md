---
work_package_id: WP05
title: 'Telemetry Core: Sender, Publisher, Consumer Loop'
lane: planned
dependencies: []
subtasks: [T023, T024, T025, T026, T027, T028, T029]
history:
- date: '2026-02-14'
  action: created
  agent: claude
---

# WP05: Telemetry Core: Sender, Publisher, Consumer Loop

**Objective**: Implement the telemetry pipeline: a non-blocking `TelemetrySender` handle, a `TelemetryPublisher` that publishes to JetStream, and the consumer loop that ties together publishing, buffering, and replay.

**Implementation command**: `spec-kitty implement WP05 --base WP04`

## Context

The telemetry pipeline is the heart of the NATS integration. It receives events from multiple sources (logger, lifecycle events, audit events, health events) via a `TelemetrySender` mpsc channel, and publishes them as protobuf-serialized `TelemetryEvent` messages to JetStream. When NATS is unreachable, events are buffered in the `ReplayBuffer` (from WP03) and replayed on reconnection. The `ConnectivityState` (from WP04) drives the live/buffer mode switching.

**Key design constraint**: `TelemetrySender::try_send()` MUST never block. The logger and service dispatchers call it inline, so any blocking would stall supervision.

## Subtasks

### T023: Implement `TelemetrySender`

**File**: `feos/nats/src/telemetry.rs`

**Steps**:
1. Define an internal event type:
```rust
pub struct TelemetryPayload {
    pub subject: String,
    pub event: feos_proto::nats_telemetry::TelemetryEvent,
}
```
2. Define the sender:
```rust
#[derive(Clone)]
pub struct TelemetrySender {
    inner: Option<mpsc::Sender<TelemetryPayload>>,
}
```
3. Methods:
   - `pub fn try_send(&self, payload: TelemetryPayload)` — calls `inner.try_send()`, logs warning on full channel, never blocks. If `inner` is None (no-op mode), does nothing.
   - `pub fn is_active(&self) -> bool` — returns `inner.is_some()`
4. Constructor: `pub fn new(tx: mpsc::Sender<TelemetryPayload>) -> Self`
5. Channel capacity: 4096 (configurable later)

### T024: No-op `TelemetrySender` stub

**Purpose**: When NATS is runtime-disabled (enabled=false), create a no-op sender that discards all events with zero cost.

**Steps**:
1. `pub fn noop() -> Self` → `TelemetrySender { inner: None }`
2. All `try_send()` calls on a noop sender are immediate no-ops (the `if let Some(tx) = &self.inner` check compiles away)

### T025: Implement `TelemetryPublisher`

**Purpose**: Connects to NATS JetStream and publishes pre-serialized events.

**Steps**:
1. Define:
```rust
pub struct TelemetryPublisher {
    jetstream: async_nats::jetstream::Context,
}
```
2. Constructor: `pub async fn new(client: &async_nats::Client, stream_name: &str, subjects: &SubjectBuilder) -> Result<Self>`:
   - Create JetStream context from client
   - Ensure the JetStream stream exists (create or get):
     ```rust
     jetstream.get_or_create_stream(async_nats::jetstream::stream::Config {
         name: stream_name.to_string(),
         subjects: vec![subjects.wildcard_all_nodes_telemetry()],
         ..Default::default()
     }).await?;
     ```
3. `pub async fn publish(&self, subject: &str, data: Vec<u8>) -> Result<()>`:
   - Publish to JetStream with `jetstream.publish(subject, data.into()).await?`
   - Handle publish ack

### T026: Implement consumer loop

**Purpose**: The main async loop that receives events from `TelemetrySender` and publishes them.

**Steps**:
1. `pub async fn run_telemetry_consumer(rx: mpsc::Receiver<TelemetryPayload>, publisher: TelemetryPublisher, replay_buffer: ReplayBuffer, connectivity: Arc<Mutex<ConnectivityState>>)`:
2. Loop with `tokio::select!`:
   ```rust
   loop {
       tokio::select! {
           Some(payload) = rx.recv() => {
               let data = prost::Message::encode_to_vec(&payload.event);
               if is_connected {
                   if let Err(e) = publisher.publish(&payload.subject, data.clone()).await {
                       log::warn!("NATS publish failed, buffering: {e}");
                       replay_buffer.push(BufferedEvent { subject: payload.subject, data, timestamp: Utc::now() });
                       is_connected = false;
                   }
               } else {
                   replay_buffer.push(BufferedEvent { subject: payload.subject, data, timestamp: Utc::now() });
               }
           }
           // Periodic replay check when connected (see T027)
       }
   }
   ```

### T027: Wire `ReplayBuffer` into consumer loop

**Purpose**: On reconnection, drain the buffer and replay events in order.

**Steps**:
1. Add a replay interval timer (e.g., `tokio::time::interval(Duration::from_millis(500))`)
2. When timer ticks AND buffer is non-empty AND connected:
   - Drain a batch of 64 events: `let batch = replay_buffer.drain_batch(64);`
   - Publish each in order
   - If any publish fails mid-batch:
     - Requeue remaining events: `replay_buffer.requeue_front(remaining);`
     - Switch to buffer mode
     - Break the batch loop
3. Log replay progress: "Replayed {n}/{total} buffered events"

### T028: Wire `ConnectivityState` into consumer loop

**Purpose**: Switch between live publishing and buffering based on connection state.

**Steps**:
1. Accept a `mpsc::Receiver<HealthEvent>` from the connectivity monitor (WP04)
2. Add to `tokio::select!`:
   ```rust
   Some(health_event) = health_rx.recv() => {
       match health_event.state {
           ConnState::Connected => {
               is_connected = true;
               // Trigger immediate replay attempt
           }
           ConnState::Disconnected | ConnState::Reconnecting => {
               is_connected = false;
           }
       }
       // Forward health event as telemetry
       let telemetry_event = build_health_telemetry_event(&health_event, &subjects, &node_id);
       // Publish or buffer the health event itself
   }
   ```

### T029: Implement `BufferOverflowPayload` emission

**Purpose**: When the replay buffer evicts events during push, emit a telemetry event about the overflow.

**Steps**:
1. After `replay_buffer.push()`, check the returned eviction count
2. If evictions > 0, build a `BufferOverflowPayload`:
```rust
let overflow = BufferOverflowPayload {
    dropped_count: evicted_count,
    queued_count: replay_buffer.len() as u64,
    buffer_bytes: replay_buffer.current_bytes(),
    buffer_max_bytes: replay_buffer.max_bytes,
};
```
3. Wrap in a `TelemetryEvent` with kind `BUFFER_OVERFLOW`
4. This event is published immediately if connected, or stored (it may itself be evicted if buffer is full — that's acceptable)

## Definition of Done

- [ ] `TelemetrySender` is cheaply cloneable and never blocks on `try_send()`
- [ ] `TelemetrySender::noop()` produces a zero-cost no-op sender
- [ ] `TelemetryPublisher` creates/gets JetStream stream and publishes events
- [ ] Consumer loop publishes live when connected, buffers when disconnected
- [ ] Replay drains buffer in order on reconnection (batch of 64)
- [ ] Failed mid-replay batch requeues remaining events
- [ ] Buffer overflow emits `BufferOverflowPayload` telemetry
- [ ] `cargo check --features nats` passes

## Risks

- **JetStream stream creation**: First publish to a non-existent stream may fail. Ensure stream is created at startup.
- **Replay thundering herd**: After a long outage, replaying thousands of events may overwhelm NATS. The batch-with-interval approach mitigates this.
