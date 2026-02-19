---
work_package_id: WP07
title: Logging and Metrics NATS Transport
lane: "done"
dependencies: "[]"
base_branch: main
base_commit: 6f1709556488eb4bd08b82f3f863d7f1a3ea8086
created_at: '2026-02-17T01:32:15Z'
subtasks: [T039, T040, T041, T042, T043, T044]
assignee: ''
agent: "OpenCode"
shell_pid: "20114"
review_status: "acknowledged"
reviewed_by: "Daniel Poelzleithner"
history:
- date: '2026-02-17'
  event: created
  agent: spec-kitty
---

# Task Prompt – WP07: Logging and Metrics NATS Transport

---

## 1 · Identity & Rules

| # | Rule |
|---|------|
| 1 | **Observability scope** – Implement log and metrics publishing over NATS only. |
| 2 | **Contract compliance** – Published payloads must conform to `nats-observability-v1.proto`. |
| 3 | **Correlation continuity** – Include correlation metadata when request context is available. |
| 4 | **Reliability integration** – Publishing path must use WP06 spool/replay fallback during outages. |
| 5 | **Feature gate hygiene** – Disabled mode must produce zero NATS telemetry activity. |

---

## 2 · Context Documents

- `kitty-specs/002-nats-control-transport-for-grpc-protos/spec.md`
- `kitty-specs/002-nats-control-transport-for-grpc-protos/plan.md`
- `kitty-specs/002-nats-control-transport-for-grpc-protos/data-model.md`
- `kitty-specs/002-nats-control-transport-for-grpc-protos/contracts/nats-observability-v1.proto`
- `kitty-specs/002-nats-control-transport-for-grpc-protos/contracts/README.md`
- `feos/nats/src/telemetry/logs.rs`
- `feos/nats/src/telemetry/metrics.rs`
- `feos/nats/src/telemetry/correlate.rs`
- `feos/nats/src/reliability/spool.rs`

---

## 3 · Work-Package Detail

### Objective

Enable NATS transport for logging and metrics event streams with correlation-aware payloads and outage-safe fallback behavior.

### Implementation Command

```bash
spec-kitty implement WP07 --base WP03,WP06
```

---

### Subtask T039: Implement log transport publisher

**Purpose**: Publish structured log events to NATS logs subject.

**Steps**:
1. Build log event transformation into `LogTransportEvent`.
2. Publish to `feos.<node_id>.telemetry.logs`.
3. Include required metadata fields (event ID, timestamp, level, target, message).

**Files**:
- `feos/nats/src/telemetry/logs.rs`

**Validation**:
- [ ] Log events are emitted in schema-compliant format.
- [ ] Subject naming follows contract convention.

---

### Subtask T040: Implement metrics transport publisher

**Purpose**: Publish metric sample events to NATS metrics subject.

**Steps**:
1. Build metric event transformation into `MetricTransportEvent`.
2. Map metric type and value fields correctly.
3. Publish to `feos.<node_id>.telemetry.metrics`.

**Files**:
- `feos/nats/src/telemetry/metrics.rs`

**Validation**:
- [ ] Metric events include type/value/unit metadata.
- [ ] Subject naming and payload schema are contract-compliant.

---

### Subtask T041: Add request correlation enrichment

**Purpose**: Link observability streams with control-plane request lifecycles.

**Steps**:
1. Implement context propagation utility for correlation fields.
2. Attach `correlation_id` when telemetry originates from control request paths.
3. Ensure correlation enrichment is optional and non-breaking.

**Files**:
- `feos/nats/src/telemetry/correlate.rs`
- `feos/nats/src/telemetry/logs.rs`
- `feos/nats/src/telemetry/metrics.rs`

**Validation**:
- [ ] Correlated requests produce correlated telemetry IDs.
- [ ] Non-correlated events still serialize validly.

---

### Subtask T042: Integrate telemetry publishers with reliability fallback

**Purpose**: Guarantee publish continuity during NATS outages.

**Steps**:
1. Route publish attempts through connectivity-aware path.
2. On disconnect/degraded state, spool telemetry records locally.
3. On reconnect, replay via WP06 pipeline.

**Files**:
- `feos/nats/src/telemetry/logs.rs`
- `feos/nats/src/telemetry/metrics.rs`
- `feos/nats/src/reliability/spool.rs`
- `feos/nats/src/reliability/replay.rs`

**Validation**:
- [ ] Telemetry records are not dropped silently during outages.
- [ ] Replay delivers buffered telemetry after reconnect.

---

### Subtask T043: Add subscriber-facing integration tests

**Purpose**: Validate external consumer experience for log and metric streams.

**Steps**:
1. Add integration tests with NATS subscribers for logs and metrics subjects.
2. Validate payload schema fields and optional correlation behavior.
3. Validate event timeliness under normal connected operation.

**Files**:
- `feos/nats` integration tests

**Validation**:
- [ ] Subscriber tests pass for both subjects.
- [ ] Payload fields match contract definitions.

---

### Subtask T044: Validate feature-off path emits no telemetry publishes

**Purpose**: Protect zero-overhead guarantee when NATS is disabled.

**Steps**:
1. Add tests or instrumentation checks for feature-off mode.
2. Verify no NATS publisher initialization or publish attempt occurs.
3. Confirm baseline runtime behavior is unchanged.

**Files**:
- Feature-off test targets
- `feos/src/setup.rs` / `feos/src/lib.rs` (if guard fixes required)

**Validation**:
- [ ] Feature-off checks pass.
- [ ] No runtime NATS telemetry side effects in disabled mode.

---

## 4 · Completion Protocol

1. Provide sample log and metric payloads observed by subscriber tests.
2. Include outage fallback evidence for telemetry records.
3. Include feature-off validation evidence.

## Deferred / Out-of-scope items

- Dashboarding/alerting configuration
- Streaming telemetry transport extensions beyond logs/metrics

## Reviewer Focus

- Verify log and metric payloads conform to transport contract schemas.
- Verify correlation enrichment is present when context is available.
- Verify telemetry fallback to spool is active during disconnected states.
- Verify feature-off behavior has zero NATS publish attempts.

## Completion Notes

_To be filled by implementing agent._

## Activity Log

- 2026-02-17T01:32:15Z – spec-kitty – lane=planned – Prompt generated via /spec-kitty.tasks
- 2026-02-17T15:27:49Z – codex-r9 – shell_pid=1920431 – lane=doing – Started review via workflow command
- 2026-02-17T15:29:43Z – codex-r9 – shell_pid=1920431 – lane=planned – Moved to planned
- 2026-02-17T15:36:55Z – codex-r9 – shell_pid=1920431 – lane=for_review – Implemented: T039-T044, logging and metrics NATS transport
- 2026-02-17T20:07:48Z – opencode – shell_pid=2385292 – lane=doing – Started review via workflow command
- 2026-02-18T12:35:35Z – opencode – shell_pid=2385292 – lane=for_review – Ready for review: T039-T044 complete. LogPublisher + MetricPublisher with proto-compliant events, correlation context (task-local + thread-local), reliability fallback via ReliablePublisher/DiskSpool, feature-off validation, 215 tests pass. rustfmt applied. Commit c29eb81.
- 2026-02-18T15:47:45Z – OpenCode – shell_pid=20114 – lane=doing – Started implementation via workflow command
- 2026-02-18T15:49:32Z – OpenCode – shell_pid=20114 – lane=for_review – Ready for review: rebased WP07 onto current main and isolated to telemetry transport scope commit (9dcf7b9). Validation with flake protoc passed: cargo test -p feos-nats (177 unit + 11 ingress + 15 reliability + 23 telemetry integration).
- 2026-02-18T15:52:36Z – OpenCode – shell_pid=20114 – lane=doing – Started review via workflow command
- 2026-02-18T15:54:02Z – OpenCode – shell_pid=20114 – lane=done – Review passed: rebased onto latest main and ff-only merge succeeded (cf9353d); telemetry transport tests pass (cargo test -p feos-nats --test telemetry_integration: 23/23). dependency_check/dependent_check show no declared links in frontmatter; verify_instruction notes declaration drift still exists.
