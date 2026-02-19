---
work_package_id: WP06
title: 'NATS Telemetry: NatsJetStreamExporter'
lane: planned
dependencies: []
subtasks: [T032, T033, T034, T035, T036, T037]
history:
- date: '2026-02-14'
  action: created
  agent: claude
---

# WP06: NATS Telemetry: NatsJetStreamExporter

**Objective**: Implement the `NatsJetStreamExporter` — a concrete `OtelExporter` implementation (from feos-otel) that publishes telemetry events to NATS JetStream subjects, with replay buffer integration for outage resilience.

**Implementation command**: `spec-kitty implement WP06 --base WP05`

## Context

This WP bridges the OTel pipeline (from feos-otel) with the NATS transport (feos-nats). The `NatsJetStreamExporter` implements the `OtelExporter` trait and is registered with the `TelemetryConsumer` at startup. It receives events from the consumer loop, serializes them, determines the target NATS subject based on event kind, and publishes to JetStream. When NATS is unreachable, events are buffered in the `ReplayBuffer` (from WP05) and replayed on reconnection.

**Dependencies**: Requires `OtelExporter` trait (WP02) and `SubjectBuilder` + `ReplayBuffer` (WP05).

**Key files**:
- `feos/otel/src/exporter.rs` — `OtelExporter` trait
- `feos/nats/src/subjects.rs` — `SubjectBuilder`
- `feos/nats/src/replay_buffer.rs` — `ReplayBuffer`

## Subtasks

### T032: Implement `NatsJetStreamExporter` struct

**File**: `feos/nats/src/nats_exporter.rs`

**Steps**:
```rust
use feos_otel::exporter::OtelExporter;
use feos_otel::sender::TelemetrySender;
use crate::replay_buffer::{ReplayBuffer, BufferedEvent};
use crate::subjects::SubjectBuilder;
use async_nats::jetstream;
use std::sync::Mutex;

pub struct NatsJetStreamExporter {
    jetstream: jetstream::Context,
    subjects: SubjectBuilder,
    replay_buffer: Mutex<ReplayBuffer>,
    connected: std::sync::atomic::AtomicBool,
    /// For emitting buffer overflow events back to the telemetry pipeline
    telemetry_sender: TelemetrySender,
    node_id: String,
    base_attrs: HashMap<String, String>,
}
```

Constructor:
```rust
impl NatsJetStreamExporter {
    pub async fn new(
        client: &async_nats::Client,
        config: &NatsBackendConfig,
        subjects: SubjectBuilder,
        telemetry_sender: TelemetrySender,
        base_attrs: HashMap<String, String>,
    ) -> Result<Self> {
        let jetstream = async_nats::jetstream::new(client.clone());
        // Ensure stream exists (T033)
        // ...
        Ok(Self {
            jetstream,
            subjects,
            replay_buffer: Mutex::new(ReplayBuffer::new(config.replay_buffer_max_bytes)),
            connected: AtomicBool::new(true),
            telemetry_sender,
            node_id: config.node_id.clone(),
            base_attrs,
        })
    }
}
```

### T033: Implement JetStream stream creation

**File**: `feos/nats/src/nats_exporter.rs`

**Steps** (inside constructor):
```rust
// Ensure the JetStream stream exists for telemetry subjects
jetstream.get_or_create_stream(async_nats::jetstream::stream::Config {
    name: config.jetstream_stream.clone(),
    subjects: vec![subjects.wildcard_all_nodes_telemetry()],
    ..Default::default()
}).await?;
```

This creates the stream on first connect or retrieves it if it already exists. The wildcard subject `{prefix}.*.telemetry.>` captures all telemetry from all nodes.

### T034: Implement `export()` method

**File**: `feos/nats/src/nats_exporter.rs`

**Steps**:
```rust
#[async_trait]
impl OtelExporter for NatsJetStreamExporter {
    async fn export(&self, event: &TelemetryEvent) -> Result<()> {
        let subject = self.determine_subject(event);
        let data = prost::Message::encode_to_vec(event);

        if self.connected.load(Ordering::Relaxed) {
            match self.jetstream.publish(subject.clone(), data.clone().into()).await {
                Ok(ack) => {
                    if let Err(e) = ack.await {
                        log::warn!("JetStream ack failed: {e}, buffering event");
                        self.buffer_event(subject, data);
                    }
                }
                Err(e) => {
                    log::warn!("NATS publish failed: {e}, buffering event");
                    self.buffer_event(subject, data);
                    self.connected.store(false, Ordering::Relaxed);
                }
            }
        } else {
            self.buffer_event(subject, data);
        }
        Ok(())
    }

    fn name(&self) -> &str { "nats-jetstream" }
}
```

Subject routing helper:
```rust
fn determine_subject(&self, event: &TelemetryEvent) -> String {
    use feos_proto::nats_telemetry::TelemetryEventKind;
    match TelemetryEventKind::try_from(event.kind) {
        Ok(TelemetryEventKind::Log) => self.subjects.telemetry_logs(),
        Ok(TelemetryEventKind::Lifecycle) => {
            // Determine subject from entity_type and resource_id
            if let Some(telemetry_event::ExtensionPayload::Lifecycle(ref lc)) = event.extension_payload {
                match lc.entity_type.as_str() {
                    "vm" => self.subjects.telemetry_lifecycle_vm(&event.resource_id),
                    "container" => self.subjects.telemetry_lifecycle_container(&event.resource_id),
                    _ => self.subjects.telemetry_health(), // fallback
                }
            } else {
                self.subjects.telemetry_health()
            }
        }
        Ok(TelemetryEventKind::Audit) => self.subjects.telemetry_audit(),
        Ok(TelemetryEventKind::Health) | Ok(TelemetryEventKind::BufferOverflow) => {
            self.subjects.telemetry_health()
        }
        _ => self.subjects.telemetry_health(), // fallback for unknown kinds
    }
}
```

### T035: Wire ReplayBuffer for outage resilience

**File**: `feos/nats/src/nats_exporter.rs`

**Steps**:

1. Buffer helper:
```rust
fn buffer_event(&self, subject: String, data: Vec<u8>) {
    let mut buf = self.replay_buffer.lock().unwrap();
    let evicted = buf.push(BufferedEvent {
        subject,
        data,
        timestamp: chrono::Utc::now(),
    });
    if evicted > 0 {
        // T036 handles overflow event emission
        self.emit_buffer_overflow(evicted, buf.len() as u64, buf.current_bytes(), buf.max_bytes());
    }
}
```

2. Replay method (called when connectivity state changes to Connected):
```rust
pub async fn replay_buffered_events(&self) -> usize {
    let batch_size = 64;
    let mut total_replayed = 0;
    loop {
        let batch = {
            let mut buf = self.replay_buffer.lock().unwrap();
            buf.drain_batch(batch_size)
        };
        if batch.is_empty() { break; }

        let mut remaining = Vec::new();
        for event in batch {
            match self.jetstream.publish(event.subject.clone(), event.data.clone().into()).await {
                Ok(ack) => match ack.await {
                    Ok(_) => { total_replayed += 1; }
                    Err(e) => {
                        log::warn!("Replay ack failed: {e}, requeuing remaining");
                        remaining.push(event);
                        break;
                    }
                },
                Err(e) => {
                    log::warn!("Replay publish failed: {e}, requeuing remaining");
                    remaining.push(event);
                    break;
                }
            }
        }
        if !remaining.is_empty() {
            let mut buf = self.replay_buffer.lock().unwrap();
            buf.requeue_front(remaining);
            break;
        }
    }
    log::info!("Replayed {total_replayed} buffered telemetry events");
    total_replayed
}
```

3. Public method to set connected state:
```rust
pub fn set_connected(&self, connected: bool) {
    self.connected.store(connected, Ordering::Relaxed);
}
```

### T036: Emit BufferOverflowPayload on eviction

**File**: `feos/nats/src/nats_exporter.rs`

**Steps**:
```rust
fn emit_buffer_overflow(&self, dropped: u64, queued: u64, bytes: u64, max_bytes: u64) {
    use feos_otel::events::build_buffer_overflow_event;
    let payload = build_buffer_overflow_event(
        dropped, queued, bytes, max_bytes,
        &self.node_id,
        &self.base_attrs,
        &self.subjects.telemetry_health(),
    );
    self.telemetry_sender.try_send(payload);
}
```

Note: This creates a feedback loop (overflow event → sender → consumer → exporter → potentially more overflow). This is acceptable because the overflow event itself is small and rare. If the buffer is truly exhausted, the overflow event will also be evicted — that's fine.

### T037: Unit tests for subject routing

**File**: `feos/nats/src/nats_exporter.rs` (tests module)

**Steps**:
1. `test_log_event_routes_to_logs_subject` — create LOG event, verify `determine_subject()` returns telemetry_logs()
2. `test_lifecycle_vm_routes_correctly` — LIFECYCLE event with entity_type="vm" routes to telemetry_lifecycle_vm()
3. `test_lifecycle_container_routes_correctly` — entity_type="container" routes to telemetry_lifecycle_container()
4. `test_audit_routes_to_audit_subject` — AUDIT event routes to telemetry_audit()
5. `test_health_routes_to_health_subject` — HEALTH event routes to telemetry_health()

## Definition of Done

- [ ] `NatsJetStreamExporter` implements `OtelExporter` trait
- [ ] JetStream stream is created/retrieved at startup
- [ ] Events are published to correct subjects based on event kind
- [ ] Failed publishes are buffered in ReplayBuffer
- [ ] Replay drains buffer in batches, requeues on partial failure
- [ ] Buffer overflow emits BufferOverflowPayload event
- [ ] Unit tests for subject routing pass
- [ ] `cargo check --features nats` passes

## Risks

- **JetStream stream creation race**: If multiple FeOS nodes start simultaneously, `get_or_create_stream` might race. JetStream handles this gracefully — the stream configuration must match or creation fails. Document that all nodes must use the same stream config.
- **Replay thundering herd**: After long outage, replaying thousands of events may overwhelm NATS. The batch-of-64 approach with `requeue_front` on failure mitigates this.
- **Mutex contention**: `ReplayBuffer` is behind a `Mutex`. In the hot path (connected), the mutex is only locked briefly for buffer overflow events. In the cold path (disconnected), every event takes the lock. This is acceptable for the expected event rate.
