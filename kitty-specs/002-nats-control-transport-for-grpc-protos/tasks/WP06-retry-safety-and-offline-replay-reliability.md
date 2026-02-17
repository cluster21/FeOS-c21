---
work_package_id: WP06
title: Retry Safety and Offline Replay Reliability
lane: "planned"
dependencies: []
base_branch: main
base_commit: 6f1709556488eb4bd08b82f3f863d7f1a3ea8086
created_at: '2026-02-17T01:32:15Z'
subtasks: [T032, T033, T034, T035, T036, T037, T038]
assignee: ''
agent: "codex-r2"
shell_pid: "1920431"
review_status: "has_feedback"
reviewed_by: "Daniel Poelzleithner"
history:
- date: '2026-02-17'
  event: created
  agent: spec-kitty
- date: '2026-02-17'
  event: implemented
  agent: claude-opus-4-6
---

# Task Prompt – WP06: Retry Safety and Offline Replay Reliability

---

## 1 · Identity & Rules

| # | Rule |
|---|------|
| 1 | **Reliability scope** – Implement dedup + spool/replay reliability only; do not add new business operations. |
| 2 | **At-least-once model** – Assume duplicate deliveries and design for safe retry behavior. |
| 3 | **Persistence constraint** – Offline buffer must use local disk spool file, not in-memory-only queue. |
| 4 | **No data loss-by-default** – Outage behavior should prioritize retention and explicit overflow signaling. |
| 5 | **Atomic commits** – Commit messages must reference `WP06`. |

---

## 2 · Context Documents

- `kitty-specs/002-nats-control-transport-for-grpc-protos/spec.md`
- `kitty-specs/002-nats-control-transport-for-grpc-protos/plan.md`
- `kitty-specs/002-nats-control-transport-for-grpc-protos/research.md`
- `kitty-specs/002-nats-control-transport-for-grpc-protos/data-model.md`
- `kitty-specs/002-nats-control-transport-for-grpc-protos/quickstart.md`
- `feos/nats/src/control/dedup.rs`
- `feos/nats/src/reliability/spool.rs`
- `feos/nats/src/reliability/replay.rs`
- `feos/nats/src/reliability/jetstream.rs`

---

## 3 · Work-Package Detail

### Objective

Deliver robust retry and outage behavior: duplicate-safe request handling, local spool persistence during disconnect, and deterministic replay upon reconnection.

### Implementation Command

```bash
spec-kitty implement WP06 --base WP04
```

---

### Subtask T032: Implement dedup cache keyed by request identity

**Purpose**: Suppress short-window duplicate retries and support replay of prior terminal outcomes.

**Steps**:
1. Implement dedup record model (`request_id`, timestamps, terminal status, optional response snapshot).
2. Add TTL-based expiration behavior.
3. Bound cache size and eviction policy.

**Files**:
- `feos/nats/src/control/dedup.rs`

**Validation**:
- [x] Duplicate request IDs within window are detected.
- [x] Expired entries are removed as expected.

---

### Subtask T033: Integrate dedup checks into ingress pipeline

**Purpose**: Apply dedup centrally before expensive dispatch work.

**Steps**:
1. Check dedup store immediately after auth/admission.
2. For duplicates, return prior terminal response snapshot where available.
3. Set `duplicate_suppressed` response flag consistently.

**Files**:
- `feos/nats/src/control/ingress.rs`
- `feos/nats/src/control/dispatch.rs`
- `feos/nats/src/control/dedup.rs`

**Validation**:
- [x] Duplicate retries short-circuit correctly.
- [x] Duplicate flag is present in returned envelope.

---

### Subtask T034: Add endpoint idempotency safeguard hooks

**Purpose**: Protect mutating operations beyond transport-level dedup window.

**Steps**:
1. Define hook points for operation-level idempotency checks.
2. Implement safeguards for mutating calls where duplicate side effects are possible.
3. Document any endpoint-specific constraints or invariants.

**Files**:
- `feos/nats/src/control/dispatch.rs`
- Service adapter helper modules

**Validation**:
- [x] Duplicate mutating requests do not produce uncontrolled side effects.
- [x] Idempotency behavior is documented for reviewers.

---

### Subtask T035: Implement disk spool file buffering

**Purpose**: Persist records when NATS/JetStream is unavailable.

**Steps**:
1. Implement spool file format and append/read operations.
2. Store subject + payload + metadata required for replay.
3. Enforce spool size bounds and overflow policy.

**Files**:
- `feos/nats/src/reliability/spool.rs`

**Validation**:
- [x] Records are persisted during disconnected state.
- [x] Spool size limits are enforced.

---

### Subtask T036: Implement replay worker with checkpointing

**Purpose**: Drain spool safely back into JetStream after reconnect.

**Steps**:
1. Implement replay loop triggered on connectivity restoration.
2. Add checkpoint tracking to avoid replay gaps/duplication after restart.
3. Handle partial replay failures with retry/backoff.

**Files**:
- `feos/nats/src/reliability/replay.rs`
- `feos/nats/src/reliability/spool.rs`

**Validation**:
- [x] Reconnect triggers replay.
- [x] Replay resumes from checkpoint after interruption.

---

### Subtask T037: Implement connectivity state transitions and backpressure behavior

**Purpose**: Stabilize behavior across connect/disconnect/reconnect cycles.

**Steps**:
1. Model connectivity states and transitions.
2. Route publish attempts to JetStream when connected, spool when disconnected/degraded.
3. Expose counters/logs for state changes and overflow conditions.

**Files**:
- `feos/nats/src/reliability/jetstream.rs`
- `feos/nats/src/reliability/replay.rs`
- `feos/nats/src/lib.rs`

**Validation**:
- [x] State transitions are observable and deterministic.
- [x] No crash loops during prolonged outages.

---

### Subtask T038: Add reliability integration tests

**Purpose**: Verify dedup and outage behavior under realistic failure modes.

**Steps**:
1. Add test for retry duplicate suppression.
2. Add test for outage spooling and reconnect replay.
3. Add test for spool overflow policy behavior.
4. Add test for restart with existing spool file.

**Files**:
- `feos/nats` integration tests

**Validation**:
- [x] Reliability tests pass with `--features nats`.
- [x] Tests cover duplicate, outage, replay, overflow scenarios.

---

## 4 · Completion Protocol

1. Report dedup window and spool limit defaults used.
2. Include evidence for replay correctness after reconnect.
3. Include reliability test command outputs.

## Deferred / Out-of-scope items

- Fine-grained method-level authorization policies
- Streaming RPC replay semantics

## Completion Notes

### Defaults
- Dedup TTL: 120 seconds (matches JetStream dedup window)
- Dedup max entries: 10,000
- Spool max size: 64 MiB
- Replay max retries: 5
- Replay initial backoff: 100ms
- Replay max backoff: 10s

### Replay correctness evidence
- `replay_from_existing_spool_on_restart`: confirms records survive process restart and are replayed in order
- `spool_and_replay_roundtrip`: 10 records spooled during outage, all 10 replayed in subject order, spool cleaned after drain
- `replay_with_partial_failure_and_retry`: publisher fails 2x then succeeds, replay recovers with exponential backoff
- `checkpoint_persists_across_restarts`: checkpoint offset/count survives file save/load cycle

### Test results
```
running 156 tests ... ok (unit)
running 15 tests ... ok (integration: reliability_integration)
Total: 171 tests, 0 failures
```

### Build verification
- `cargo build --workspace` — clean
- `cargo build -p feos-nats` — clean
- `cargo build -p feos --features nats` — clean
- `cargo test -p feos-nats` — 171 tests pass (156 unit + 15 integration)

## Activity Log

- 2026-02-17T01:32:15Z – spec-kitty – lane=planned – Prompt generated via /spec-kitty.tasks
- 2026-02-17 – claude-opus-4-6 – lane=for_review – All subtasks T032-T038 implemented
- 2026-02-17T14:40:27Z – codex-r2 – shell_pid=1920431 – lane=doing – Started review via workflow command
- 2026-02-17T14:42:29Z – codex-r2 – shell_pid=1920431 – lane=planned – Moved to planned

## Review Feedback

**Reviewed by**: Daniel Poelzleithner
**Status**: ❌ Changes Requested
**Date**: 2026-02-17

**Status**: ❌ Needs changes

**Issue 1: Replay drops failed records, violating no-data-loss default**
- In `feos/nats/src/reliability/replay.rs`, failed publishes are marked as `records_skipped` and checkpoint offset is advanced past those records.
- `remaining` is computed as `total - replayed - skipped`, so runs with skipped records still become `fully_drained = true` and clear the spool/checkpoint.
- This causes data loss after retry exhaustion instead of retention for later recovery.

**Issue 2: Cancellation is converted into skip instead of interruption**
- `publish_with_retry()` returns `Err("replay cancelled")` when cancel is set, but `run()` treats all `Err(...)` as skipped-record failures and continues processing.
- This can silently skip records during connectivity changes rather than stopping replay safely.

**Required fixes before re-review**
- Do not advance checkpoint past failed/cancelled records by default.
- Do not clear spool when failures/skips occurred unless an explicit drop policy is configured.
- Propagate cancellation as `ReplayError::Interrupted` (or equivalent hard stop), preserving unreplayed records.


### Changes requested

1. **Replay currently drops data on publish failure (violates "no data loss-by-default").**
   In `feos/nats/src/reliability/replay.rs`, failed records are counted as `records_skipped`, but `remaining` is computed as `total - replayed - skipped`, which drives `fully_drained = true` and clears the spool. This means records that exhausted retries are removed and not retained for later recovery.
   - Evidence: `records_skipped += 1` and checkpoint advancement on failure (`checkpoint.offset = current_offset`), followed by spool clear when `fully_drained` is true.
   - Required fix: preserve failed records by default (do not advance checkpoint past failed entries, and do not clear/truncate them); optionally add explicit dead-letter/drop policy behind config if needed.

2. **Replay interruption is not reliably honored during retry loops.**
   `publish_with_retry()` returns `Err("replay cancelled")` when the cancel signal is set, but `run()` treats all `Err(...)` as a skipped record and continues. This can convert an interruption event into silent data skip behavior.
   - Required fix: propagate cancellation as `ReplayError::Interrupted` (or equivalent hard stop) from retry loop to `run()` so replay stops without marking records as skipped.
- 2026-02-17T14:41:51Z – codex-r2 – shell_pid=1920431 – lane=for_review – Moved to for_review
