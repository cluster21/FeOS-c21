---
work_package_id: WP08
title: Connectivity State Machine and Health Events
lane: planned
dependencies: []
subtasks: [T044, T045, T046, T047, T048]
history:
- date: '2026-02-14'
  action: created
  agent: claude
---

# WP08: Connectivity State Machine and Health Events

**Objective**: Implement the NATS connection state machine that tracks connectivity (Connected/Disconnected/Reconnecting), integrates with `async-nats` connection event callbacks, and emits HEALTH telemetry events on state transitions.

**Implementation command**: `spec-kitty implement WP08 --base WP05`

## Context

The connectivity monitor is essential for the NATS backend: it drives the NatsJetStreamExporter's live/buffer mode switching (WP06) and provides operators with visibility into NATS connection health. State transitions emit `TelemetryEvent` messages with HEALTH payloads via the `TelemetrySender`.

**Key files**:
- `feos/nats/src/connectivity.rs` — target file
- `feos/otel/src/events.rs` — `build_health_telemetry_event()` (from WP03)
- `feos/otel/src/sender.rs` — `TelemetrySender` (from WP02)

## Subtasks

### T044: Implement `ConnectivityState` struct

**File**: `feos/nats/src/connectivity.rs`

**Steps**:
```rust
use chrono::{DateTime, Utc};

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ConnState {
    Connected,
    Disconnected,
    Reconnecting,
}

pub struct ConnectivityState {
    state: ConnState,
    since: DateTime<Utc>,
    retry_count: u32,
}

impl ConnectivityState {
    pub fn new() -> Self {
        Self {
            state: ConnState::Disconnected,
            since: Utc::now(),
            retry_count: 0,
        }
    }

    pub fn state(&self) -> ConnState { self.state }
    pub fn retry_count(&self) -> u32 { self.retry_count }
}
```

### T045: Implement state transitions

**File**: `feos/nats/src/connectivity.rs`

**Steps**:
```rust
impl ConnectivityState {
    /// Attempt a state transition. Returns `Some(new_state)` if the transition
    /// actually changed state, `None` if it was a duplicate (e.g., Connected→Connected).
    pub fn transition(&mut self, new_state: ConnState) -> Option<ConnState> {
        if self.state == new_state {
            return None; // dedup: don't emit duplicate health events
        }

        match (self.state, new_state) {
            (ConnState::Disconnected, ConnState::Connected) => {
                self.retry_count = 0;
            }
            (ConnState::Connected, ConnState::Disconnected) |
            (ConnState::Connected, ConnState::Reconnecting) => {
                self.retry_count = 0;
            }
            (ConnState::Reconnecting, ConnState::Connected) => {
                // successful reconnect
            }
            (ConnState::Reconnecting, ConnState::Disconnected) => {
                self.retry_count += 1;
            }
            (ConnState::Disconnected, ConnState::Reconnecting) => {
                self.retry_count += 1;
            }
            _ => {}
        }

        self.state = new_state;
        self.since = Utc::now();
        Some(new_state)
    }
}
```

### T046: Integrate with `async-nats` connection events

**File**: `feos/nats/src/connectivity.rs`

**Purpose**: `async-nats` Client provides an event stream for connection status changes.

**Steps**:
```rust
use async_nats::Event;
use std::sync::{Arc, Mutex};

/// Monitor async-nats client events and update connectivity state.
pub async fn monitor_connection(
    mut events: async_nats::event::Events,
    state: Arc<Mutex<ConnectivityState>>,
    telemetry_sender: TelemetrySender,
    base_attrs: HashMap<String, String>,
    health_subject: String,
    node_id: String,
) {
    while let Some(event) = events.next().await {
        let new_state = match event {
            Event::Connected => ConnState::Connected,
            Event::Disconnected => ConnState::Disconnected,
            Event::LameDuckMode => ConnState::Reconnecting,
            _ => continue,
        };

        let transitioned = {
            let mut s = state.lock().unwrap();
            s.transition(new_state)
        };

        if let Some(conn_state) = transitioned {
            // Emit health event (T047)
            emit_health_event(conn_state, &state, &telemetry_sender, &base_attrs, &health_subject, &node_id);
        }
    }
}
```

Note: The exact `async-nats` event API may vary by version. Check the `async-nats` docs for the correct event stream API — it might be `client.events()` or similar.

### T047: Emit health TelemetryEvent on transitions

**File**: `feos/nats/src/connectivity.rs`

**Steps**:
```rust
fn emit_health_event(
    new_state: ConnState,
    state: &Arc<Mutex<ConnectivityState>>,
    sender: &TelemetrySender,
    base_attrs: &HashMap<String, String>,
    subject: &str,
    node_id: &str,
) {
    let (state_str, retry_count) = {
        let s = state.lock().unwrap();
        (format!("{:?}", s.state()).to_uppercase(), s.retry_count())
    };

    let detail = match new_state {
        ConnState::Connected => "NATS connection established".to_string(),
        ConnState::Disconnected => "NATS connection lost".to_string(),
        ConnState::Reconnecting => format!("NATS reconnecting (attempt {})", retry_count),
    };

    let payload = feos_otel::events::build_health_telemetry_event(
        &state_str, &detail, retry_count, node_id, base_attrs, subject,
    );
    sender.try_send(payload);
}
```

### T048: Unit tests

**File**: `feos/nats/src/connectivity.rs` (tests module)

**Steps**:
1. `test_initial_state_disconnected` — new ConnectivityState starts as Disconnected
2. `test_transition_connected` — Disconnected→Connected returns Some, state is Connected, retry_count reset
3. `test_duplicate_suppressed` — Connected→Connected returns None (no duplicate events)
4. `test_reconnecting_increments_retry` — Disconnected→Reconnecting increments retry_count
5. `test_connected_after_reconnecting` — Reconnecting→Connected succeeds, resets retry on next disconnect cycle

## Definition of Done

- [ ] `ConnectivityState` tracks current state, since timestamp, and retry count
- [ ] Duplicate transitions are suppressed (returns None)
- [ ] `monitor_connection` integrates with async-nats event stream
- [ ] Health events emitted on every real state transition
- [ ] Unit tests pass
- [ ] `cargo check --features nats` passes

## Risks

- **async-nats event API changes**: The event stream API varies between async-nats versions. Verify the correct API for version 0.38+.
- **Mutex in async context**: `ConnectivityState` uses a `std::sync::Mutex` (not tokio Mutex) since the critical section is tiny. This is correct — no `.await` while holding the lock.
