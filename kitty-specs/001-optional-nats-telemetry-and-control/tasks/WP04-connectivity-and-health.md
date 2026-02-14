---
work_package_id: WP04
title: Connectivity State Machine and Health Events
lane: planned
dependencies: []
subtasks: [T018, T019, T020, T021, T022]
history:
- date: '2026-02-14'
  action: created
  agent: claude
---

# WP04: Connectivity State Machine and Health Events

**Objective**: Implement the NATS connection state machine that tracks connectivity status and emits health telemetry events on state transitions.

**Implementation command**: `spec-kitty implement WP04 --base WP02`

## Context

The connectivity state machine tracks the NATS connection lifecycle: connected, disconnected, reconnecting. It deduplicates state change notifications and builds `HealthPayload` telemetry events on each transition. The `async-nats` client provides event callbacks for connection state changes.

**Reference**: `kitty-specs/001-optional-nats-telemetry-and-control/data-model.md` — ConnectivityState and HealthPayload entities.

## Subtasks

### T018: Implement `ConnectivityState` struct

**File**: `feos/nats/src/connectivity.rs`

**Steps**:
1. Define:
```rust
use chrono::{DateTime, Utc};

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ConnState {
    Disconnected,
    Connected,
    Reconnecting,
}

pub struct ConnectivityState {
    state: ConnState,
    since: DateTime<Utc>,
    retry_count: u32,
}
```
2. Constructor: `pub fn new() -> Self` — starts in `Disconnected`
3. Accessors: `pub fn state(&self) -> ConnState`, `pub fn retry_count(&self) -> u32`

### T019: Implement state transitions

**Steps**:
1. `pub fn transition(&mut self, new_state: ConnState) -> Option<ConnState>`:
   - If `new_state == self.state`, return `None` (deduplication — no event needed)
   - Valid transitions:
     - Disconnected → Connected
     - Connected → Disconnected
     - Connected → Reconnecting
     - Reconnecting → Connected
     - Reconnecting → Disconnected
   - On transition to `Reconnecting`: increment `retry_count`
   - On transition to `Connected`: reset `retry_count = 0`
   - Update `since = Utc::now()`
   - Return `Some(old_state)` to indicate transition occurred

### T020: `async-nats` event handler integration

**Purpose**: Bridge `async-nats` connection events to our state machine.

**Steps**:
1. Create `pub async fn monitor_connection(client: async_nats::Client, state: Arc<Mutex<ConnectivityState>>, health_tx: mpsc::Sender<HealthEvent>)`:
   - The `async-nats` Client provides an `event_stream()` or connection status via `client.connection_state()` / subscription to status events
   - Map `async-nats` events to our `ConnState`:
     - Connected → `ConnState::Connected`
     - Disconnected → `ConnState::Disconnected`
     - Reconnecting → `ConnState::Reconnecting`
   - On each event, call `state.transition()` and if `Some`, send a health event

### T021: Build `HealthPayload` telemetry events

**Steps**:
1. Define `HealthEvent` struct:
```rust
pub struct HealthEvent {
    pub state: ConnState,
    pub previous_state: ConnState,
    pub detail: String,
    pub retry_count: u32,
}
```
2. Implement conversion to `TelemetryEvent` (will be used by the telemetry consumer in WP05):
```rust
impl HealthEvent {
    pub fn detail_string(&self) -> String {
        match self.state {
            ConnState::Connected => "NATS connection established".to_string(),
            ConnState::Disconnected => "NATS connection lost".to_string(),
            ConnState::Reconnecting => format!("NATS reconnecting (attempt {})", self.retry_count),
        }
    }
}
```

### T022: Unit tests

**Test cases**:
1. **Deduplication**: Calling `transition(Connected)` when already Connected returns None
2. **Valid transitions**: Disconnected→Connected, Connected→Reconnecting→Connected
3. **Retry counting**: Multiple Reconnecting transitions increment retry_count; Connected resets it
4. **All transitions**: Verify each valid transition returns Some(old_state)

## Definition of Done

- [ ] `ConnectivityState` tracks connection state with deduplication
- [ ] State transitions are validated and retry counts managed
- [ ] `async-nats` connection events are mapped to our state machine
- [ ] Health events are generated on state transitions
- [ ] All unit tests pass
