---
work_package_id: WP03
title: Replay Buffer
lane: planned
dependencies: []
subtasks: [T013, T014, T015, T016, T017]
history:
- date: '2026-02-14'
  action: created
  agent: claude
---

# WP03: Replay Buffer

**Objective**: Implement a bounded in-memory FIFO queue that stores pre-serialized telemetry events when NATS is unreachable, supporting ordered replay on reconnection.

**Implementation command**: `spec-kitty implement WP03 --base WP01`

## Context

When the NATS connection drops, telemetry events must not be lost. The replay buffer stores pre-serialized protobuf bytes (already encoded `TelemetryEvent` messages) in a bounded FIFO queue. When the connection recovers, events are drained in order and published. If the buffer fills up during an extended outage, oldest events are evicted.

This is a self-contained data structure with no external dependencies beyond basic Rust types. It follows the proven design from rinit-c21.

**Reference**: `kitty-specs/001-optional-nats-telemetry-and-control/data-model.md` — ReplayBuffer and BufferedEvent entities.

## Subtasks

### T013: Implement `ReplayBuffer` struct

**File**: `feos/nats/src/replay_buffer.rs`

**Steps**:
1. Define:
```rust
use std::collections::VecDeque;
use chrono::{DateTime, Utc};

pub struct BufferedEvent {
    pub subject: String,
    pub data: Vec<u8>,
    pub timestamp: DateTime<Utc>,
}

pub struct ReplayBuffer {
    buffer: VecDeque<BufferedEvent>,
    current_bytes: u64,
    max_bytes: u64,
    overflow_count: u64,
}
```
2. Constructor: `pub fn new(max_bytes: u64) -> Self`
3. Accessors:
   - `pub fn len(&self) -> usize`
   - `pub fn is_empty(&self) -> bool`
   - `pub fn current_bytes(&self) -> u64`
   - `pub fn overflow_count(&self) -> u64`

### T014: Implement `push()` with FIFO eviction

**Steps**:
1. `pub fn push(&mut self, event: BufferedEvent) -> u64`:
   - Calculate event size: `event.subject.len() + event.data.len() + 32` (overhead estimate for the struct fields)
   - While `current_bytes + event_size > max_bytes` and buffer is not empty:
     - Pop front (oldest event)
     - Subtract its size from `current_bytes`
     - Increment `overflow_count`
   - Push event to back
   - Add size to `current_bytes`
   - Return number of events evicted in this call (0 if none)

### T015: Implement `drain_batch(n)`

**Steps**:
1. `pub fn drain_batch(&mut self, max_count: usize) -> Vec<BufferedEvent>`:
   - Pop up to `max_count` events from the front
   - Subtract their sizes from `current_bytes`
   - Return the drained events

### T016: Implement `requeue_front()`

**Purpose**: Re-add events to the front of the buffer when a replay batch partially fails. This ensures at-least-once semantics without losing event ordering.

**Steps**:
1. `pub fn requeue_front(&mut self, events: Vec<BufferedEvent>)`:
   - For each event in reverse order, push to front of deque
   - Add their sizes back to `current_bytes`
   - Note: this may temporarily exceed `max_bytes`; the next `push()` call will evict as needed

### T017: Unit tests

**File**: `feos/nats/src/replay_buffer.rs` (inline `#[cfg(test)]`)

**Test cases**:
1. **Basic push/drain**: Push 5 events, drain 3, verify 2 remain
2. **FIFO eviction**: Set max_bytes=100, push events totaling >100 bytes, verify oldest evicted first
3. **Overflow counting**: Verify overflow_count increments correctly during eviction
4. **Requeue front**: Drain 3, requeue 2, drain 3 again — verify order is [requeued_1, requeued_2, original_4]
5. **Empty buffer**: drain_batch on empty returns empty vec, requeue_front on empty works
6. **Single large event**: Event larger than max_bytes still gets buffered (buffer allows one event even if over limit)
7. **Boundary**: max_bytes exactly matches total event sizes — no eviction needed

## Definition of Done

- [ ] `ReplayBuffer::push()` correctly evicts oldest events when full
- [ ] `drain_batch()` returns events in FIFO order
- [ ] `requeue_front()` preserves ordering for at-least-once replay
- [ ] `overflow_count` accurately tracks evicted events
- [ ] All unit tests pass
- [ ] `cargo test --features nats` passes
