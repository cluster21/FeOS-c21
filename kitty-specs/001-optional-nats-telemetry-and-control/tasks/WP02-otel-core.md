---
work_package_id: WP02
title: 'OTel Core: Exporter Trait, TelemetrySender, Consumer Loop'
lane: planned
dependencies: []
subtasks: [T009, T010, T011, T012, T013]
history:
- date: '2026-02-14'
  action: created
  agent: claude
---

# WP02: OTel Core: Exporter Trait, TelemetrySender, Consumer Loop

**Objective**: Implement the core OTel pipeline components in `feos-otel`: the `OtelExporter` trait that backends implement, the `TelemetrySender` handle for submitting events, and the `TelemetryConsumer` async loop that dispatches events to registered exporters.

**Implementation command**: `spec-kitty implement WP02 --base WP01`

## Context

The OTel pipeline is the backbone of the observability system. Multiple sources (logger, lifecycle events, audit events, health events) submit `TelemetryEvent` messages via a `TelemetrySender` handle. The `TelemetryConsumer` receives these and dispatches to all registered `OtelExporter` implementations. This design decouples event producers from export backends — the same pipeline serves `StdoutJsonExporter` (WP04) and `NatsJetStreamExporter` (WP06).

**Key design constraint**: `TelemetrySender::try_send()` MUST never block. The logger and service dispatchers call it inline, so any blocking would stall supervision.

**Key files**:
- `feos/otel/src/lib.rs` — module declarations from WP01
- `feos/proto/src/lib.rs` — `nats_telemetry` module (TelemetryEvent type)

## Subtasks

### T009: Define `OtelExporter` trait

**File**: `feos/otel/src/exporter.rs`

**Steps**:
1. Define the trait:
```rust
use anyhow::Result;
use async_trait::async_trait;
use feos_proto::nats_telemetry::TelemetryEvent;

#[async_trait]
pub trait OtelExporter: Send + Sync {
    /// Export a telemetry event to this backend.
    /// Implementations should handle their own errors (log, buffer, etc.)
    /// rather than propagating them to the consumer loop.
    async fn export(&self, event: &TelemetryEvent) -> Result<()>;

    /// Human-readable name for this exporter (e.g., "stdout", "nats-jetstream").
    fn name(&self) -> &str;
}
```

2. The trait uses `async_trait` because NATS publishing is async. The `&self` receiver allows shared state via `Arc<Mutex<_>>` in implementations that need it.

### T010: Implement `TelemetrySender`

**File**: `feos/otel/src/sender.rs`

**Steps**:
1. Define the payload type:
```rust
pub struct TelemetryPayload {
    /// Target NATS subject (used by NatsJetStreamExporter for subject routing).
    /// For non-NATS exporters, this is informational (e.g., for logging).
    pub subject: String,
    /// The protobuf event.
    pub event: TelemetryEvent,
}
```

2. Define the sender:
```rust
#[derive(Clone)]
pub struct TelemetrySender {
    inner: Option<tokio::sync::mpsc::Sender<TelemetryPayload>>,
}
```

3. Implement methods:
   - `pub fn new(tx: mpsc::Sender<TelemetryPayload>) -> Self` — wraps an active channel
   - `pub fn noop() -> Self` — creates a sender where `inner` is `None`; all sends are instant no-ops
   - `pub fn try_send(&self, payload: TelemetryPayload)` — calls `inner.as_ref().map(|tx| tx.try_send(payload))`; logs a warning (rate-limited) on `TrySendError::Full`, silently ignores if noop
   - `pub fn is_active(&self) -> bool` — returns `self.inner.is_some()`

4. Channel capacity: use `4096` as the default bounded channel size.

### T011: Define `TelemetryPayload`

This is combined with T010 (same file `sender.rs`). The `TelemetryPayload` struct pairs a subject string with a `TelemetryEvent` protobuf message. The subject is used by NATS-aware exporters for routing; non-NATS exporters can ignore it.

### T012: Implement `TelemetryConsumer`

**File**: `feos/otel/src/consumer.rs`

**Steps**:
1. Define the consumer:
```rust
pub struct TelemetryConsumer {
    rx: mpsc::Receiver<TelemetryPayload>,
    exporters: Vec<Box<dyn OtelExporter>>,
}
```

2. Constructor:
```rust
impl TelemetryConsumer {
    pub fn new(rx: mpsc::Receiver<TelemetryPayload>) -> Self {
        Self { rx, exporters: Vec::new() }
    }

    pub fn register_exporter(&mut self, exporter: Box<dyn OtelExporter>) {
        log::info!("Registered OTel exporter: {}", exporter.name());
        self.exporters.push(exporter);
    }
}
```

3. Run loop:
```rust
pub async fn run(mut self) {
    while let Some(payload) = self.rx.recv().await {
        for exporter in &self.exporters {
            if let Err(e) = exporter.export(&payload.event).await {
                log::warn!("OTel exporter '{}' failed: {e}", exporter.name());
            }
        }
    }
    log::info!("TelemetryConsumer shutting down: channel closed");
}
```

4. The consumer loop runs until the channel is closed (all senders dropped). Each event is dispatched to ALL registered exporters. Individual exporter failures are logged but don't stop other exporters.

### T013: Unit tests

**File**: `feos/otel/src/sender.rs` (tests module) and `feos/otel/src/consumer.rs` (tests module)

**TelemetrySender tests**:
1. `test_noop_sender` — `TelemetrySender::noop().try_send()` doesn't panic, `is_active()` returns false
2. `test_active_sender` — create channel, wrap in TelemetrySender, send payload, verify received
3. `test_full_channel` — create channel with capacity 1, fill it, verify `try_send` on full channel doesn't panic (just warns)

**TelemetryConsumer tests**:
1. `test_consumer_dispatches_to_exporter` — create a mock exporter (records received events), register it, send an event, verify it was received
2. `test_consumer_dispatches_to_multiple_exporters` — register 2 mock exporters, send event, verify both received it
3. `test_consumer_continues_on_exporter_error` — mock exporter returns Err, verify consumer continues and other exporters still receive events

Mock exporter pattern:
```rust
struct MockExporter {
    received: Arc<Mutex<Vec<TelemetryEvent>>>,
}
#[async_trait]
impl OtelExporter for MockExporter {
    async fn export(&self, event: &TelemetryEvent) -> Result<()> {
        self.received.lock().unwrap().push(event.clone());
        Ok(())
    }
    fn name(&self) -> &str { "mock" }
}
```

## Definition of Done

- [ ] `OtelExporter` trait defined with `export()` and `name()` methods
- [ ] `TelemetrySender` is cheaply cloneable (`Clone`) and never blocks on `try_send()`
- [ ] `TelemetrySender::noop()` produces a zero-cost sender
- [ ] `TelemetryConsumer` dispatches to all registered exporters
- [ ] Consumer continues on individual exporter failures
- [ ] Unit tests pass
- [ ] `cargo check --features otel` passes

## Risks

- **TelemetryEvent Clone cost**: Events are dispatched to multiple exporters by reference (`&TelemetryEvent`), so no cloning per exporter. Only the consumer loop holds the owned value.
- **Channel backpressure**: If all exporters are slow, the 4096-depth channel provides buffering. Beyond that, events are dropped at the sender (warning logged). This is by design — telemetry must never block supervision.
