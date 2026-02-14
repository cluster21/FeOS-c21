---
work_package_id: WP07
title: Logger OTel Sink
lane: planned
dependencies: []
subtasks: [T039, T040, T041, T042, T043]
history:
- date: '2026-02-14'
  action: created
  agent: claude
---

# WP07: Logger OTel Sink

**Objective**: Modify the existing `feos_logger` to optionally forward log entries to the OTel telemetry pipeline via a simple `mpsc::Sender<LogEntry>` channel. No new dependencies are added to `feos-utils`. The logger remains 100% backward-compatible.

**Implementation command**: `spec-kitty implement WP07 --base WP04`

## Context

The `feos_logger` is a custom actor-based logger in `feos/utils/src/feos_logger/mod.rs`. It uses `log::Log` as the frontend and a tokio-spawned `LoggerActor` that receives log messages via mpsc, writes to stdout, maintains a history buffer, and broadcasts to subscribers.

We add one change: the `Builder` accepts an optional `mpsc::Sender<LogEntry>` channel. When present, `LoggerActor` calls `try_send()` for each log entry. The receiver end lives in the binary crate's OTel init code, which converts log entries to `TelemetryEvent` messages using feos-otel event builders.

**Critical constraint**: No `feos-otel` or `feos-nats` dependency in `feos-utils`. The channel uses only `tokio::sync::mpsc` which is already a dependency.

**Key files to read first**:
- `feos/utils/src/feos_logger/mod.rs` — the logger implementation

## Subtasks

### T039: Modify `feos_logger::Builder` to accept telemetry sender

**File**: `feos/utils/src/feos_logger/mod.rs`

**Steps**:
1. Import `tokio::sync::mpsc` (already available via tokio dependency)
2. Identify the `LogEntry` type used by the logger (it should be defined in this file or nearby — the struct containing level, target, message, seq, timestamp)
3. Add field to `Builder`:
```rust
telemetry_tx: Option<mpsc::Sender<LogEntry>>,
```
4. Initialize it to `None` in the builder constructor
5. Add builder method:
```rust
pub fn telemetry_sender(mut self, tx: mpsc::Sender<LogEntry>) -> Self {
    self.telemetry_tx = Some(tx);
    self
}
```
6. Pass `telemetry_tx` through to `LoggerActor` in the `init()` or `build()` method

### T040: Modify `LoggerActor::run()` to forward log entries

**File**: `feos/utils/src/feos_logger/mod.rs`

**Steps**:
1. Add field to `LoggerActor`:
```rust
telemetry_tx: Option<mpsc::Sender<LogEntry>>,
```
2. In the actor's `run()` loop, after constructing the `LogEntry` (and after existing stdout/broadcast logic), add:
```rust
if let Some(ref tx) = self.telemetry_tx {
    let _ = tx.try_send(entry.clone());
}
```
3. `try_send` ensures the actor never blocks waiting for the OTel pipeline.

**Important**: Place the `try_send` AFTER existing processing so that if the OTel channel is full or broken, normal logging is unaffected.

### T041: Rate-limit channel-full warnings

**File**: `feos/utils/src/feos_logger/mod.rs`

**Steps**:
The `try_send()` can fail with `TrySendError::Full` if the OTel consumer is slow. Don't log a warning for every dropped entry (that would create a log storm). Options:
1. Simply use `let _ = tx.try_send(...)` and silently drop — simplest, recommended
2. Or track a counter and log every Nth drop

Recommended: option 1. The OTel pipeline is designed to tolerate drops. The `TelemetrySender` in WP02 already handles the full-channel warning.

### T042: Verify backward compatibility without features

**Steps**:
1. `cargo test -p feos-utils` — all existing tests pass
2. `cargo build` (no features) — the optional field is just `None`, zero overhead
3. Verify that callers of `Builder` that don't call `.telemetry_sender()` continue to work identically
4. Verify `StreamFeOSLogs` gRPC endpoint still works (it uses `LogHandle::new_reader()` which should be unchanged)

### T043: Verify compilation with otel feature

**Steps**:
1. `cargo check --features otel` — the builder changes compile cleanly
2. No new dependencies added to `feos-utils/Cargo.toml`
3. The `LogEntry` type is public (or made pub) so that `feos/src/lib.rs` can create the mpsc channel with the correct type

**Note**: If `LogEntry` is currently private, it needs to be made public or a re-export needs to be added. The binary crate needs to reference this type to create `mpsc::channel::<LogEntry>()`.

## Definition of Done

- [ ] `feos_logger::Builder` has a `.telemetry_sender()` method accepting `mpsc::Sender<LogEntry>`
- [ ] `LoggerActor` forwards entries via `try_send()` when sender is present
- [ ] `try_send()` never blocks the actor
- [ ] No new dependencies in `feos-utils/Cargo.toml`
- [ ] `cargo test -p feos-utils` passes (no regressions)
- [ ] `cargo check --features otel` compiles cleanly
- [ ] `LogEntry` type is accessible from the binary crate

## Risks

- **LogEntry visibility**: If `LogEntry` is not `pub`, making it public is a minor API change to feos-utils. This should be straightforward.
- **LogEntry Clone cost**: Each entry is cloned for the telemetry channel. `LogEntry` contains `String` fields (message, target). At typical log rates (<100/sec), this is negligible. At stress-test rates (1000/sec), the allocation cost should still be well under CPU budget.
- **Channel capacity**: The channel is created in the binary crate's init code (WP14). A capacity of 4096 provides buffering. If the OTel consumer is slow, entries are dropped silently at the `try_send` point.
