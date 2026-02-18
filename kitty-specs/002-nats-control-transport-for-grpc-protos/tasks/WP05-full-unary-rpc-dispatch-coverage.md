---
work_package_id: WP05
title: Full Unary RPC Dispatch Coverage
lane: "doing"
dependencies: []
base_branch: main
base_commit: 6f1709556488eb4bd08b82f3f863d7f1a3ea8086
created_at: '2026-02-17T01:32:15Z'
subtasks: [T025, T026, T027, T028, T029, T030, T031]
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

# Task Prompt – WP05: Full Unary RPC Dispatch Coverage

---

## 1 · Identity & Rules

| # | Rule |
|---|------|
| 1 | **Coverage scope** – Implement unary dispatch adapters across VM, container, host, image, and task services. |
| 2 | **Payload fidelity** – Use existing proto request/response message types exactly; no business schema rewrites. |
| 3 | **Streaming boundary** – Streaming methods remain out of scope and must return explicit phase-1 unsupported status. |
| 4 | **Parity requirement** – NATS unary outcomes must match direct gRPC semantics. |
| 5 | **Atomic commits** – Commit messages must reference `WP05`. |

---

## 2 · Context Documents

- `kitty-specs/002-nats-control-transport-for-grpc-protos/spec.md`
- `kitty-specs/002-nats-control-transport-for-grpc-protos/plan.md`
- `kitty-specs/002-nats-control-transport-for-grpc-protos/contracts/README.md`
- `proto/v1/vm.proto`
- `proto/v1/container.proto`
- `proto/v1/host.proto`
- `proto/v1/image.proto`
- `proto/v1/task.proto`
- `feos/nats/src/control/dispatch.rs`
- Service implementation entry points under `feos/services/*`

---

## 3 · Work-Package Detail

### Objective

Complete unary control method coverage so trusted clients can invoke all in-scope operations over NATS with response parity to gRPC.

### Implementation Command

```bash
spec-kitty implement WP05 --base WP04
```

---

### Subtask T025: Implement VM unary method adapters

**Purpose**: Support VM service unary control operations via NATS.

**Steps**:
1. Map VM unary methods from envelope metadata to typed request decoding.
2. Invoke corresponding VM service handlers.
3. Encode typed responses into `ControlResponseEnvelope.payload`.

**Files**:
- `feos/nats/src/control/dispatch.rs`
- VM adapter helper modules (if split)

**Validation**:
- [ ] VM unary methods respond with correctly typed payloads.
- [ ] Error statuses align with gRPC outcomes.

---

### Subtask T026: Implement container unary method adapters

**Purpose**: Support container service unary operations.

**Steps**:
1. Add request/response decoding for container unary methods.
2. Invoke existing container service logic.
3. Preserve request identity/correlation through responses.

**Files**:
- `feos/nats/src/control/dispatch.rs`

**Validation**:
- [ ] Container unary methods are invocable via NATS.
- [ ] Response payload types match proto contracts.

---

### Subtask T027: Implement host unary method adapters

**Purpose**: Support host service unary operations over NATS.

**Steps**:
1. Implement host unary mapping and typed invocation.
2. Include status translation for operational failures.
3. Ensure no regressions in existing host service behavior.

**Files**:
- `feos/nats/src/control/dispatch.rs`

**Validation**:
- [ ] Host unary calls return expected payloads and statuses.

---

### Subtask T028: Implement image unary method adapters

**Purpose**: Support image service unary operations in phase-1 request/response path.

**Steps**:
1. Add image unary decode/invoke/encode mapping.
2. Preserve compatibility with existing image proto contracts.
3. Maintain explicit handling for any streaming image methods as unsupported in this phase.

**Files**:
- `feos/nats/src/control/dispatch.rs`

**Validation**:
- [ ] Image unary methods work via NATS.
- [ ] Streaming image methods return explicit unsupported response.

---

### Subtask T029: Implement task unary method adapters

**Purpose**: Complete unary coverage for task service methods.

**Steps**:
1. Add task unary method mapping and typed invocation.
2. Validate payload encode/decode for task proto messages.

**Files**:
- `feos/nats/src/control/dispatch.rs`

**Validation**:
- [ ] Task unary methods are invocable via NATS.

---

### Subtask T030: Enforce method registry completeness and scope boundaries

**Purpose**: Guarantee full unary coverage and explicit out-of-scope streaming handling.

**Steps**:
1. Build/maintain a method registry derived from proto service definitions.
2. Verify every unary method across all services has an adapter mapping.
3. Verify streaming methods are surfaced with explicit unsupported status in phase 1.

**Files**:
- `feos/nats/src/control/dispatch.rs`
- Registry/check utilities and tests

**Validation**:
- [ ] Completeness check fails if any unary method is unmapped.
- [ ] Streaming methods cannot silently fall through.

---

### Subtask T031: Add parity tests for representative unary methods

**Purpose**: Prove semantic parity between NATS dispatch and direct gRPC calls.

**Steps**:
1. Add test matrix selecting representative unary methods from each service.
2. Execute via direct gRPC and via NATS envelope path.
3. Compare terminal statuses and key response payload fields.

**Files**:
- `feos/nats` integration tests

**Validation**:
- [ ] Parity tests pass across all service families.
- [ ] Any intentional divergence is documented and approved.

---

## 4 · Completion Protocol

1. Provide method coverage summary per service.
2. List explicit streaming methods rejected in phase 1.
3. Include parity test outputs in completion notes.

## Deferred / Out-of-scope items

- Dedup/replay internals (WP06)
- Observability publish path (WP07)

## Completion Notes

_To be filled by implementing agent._

## Activity Log

- 2026-02-17T01:32:15Z – spec-kitty – lane=planned – Prompt generated via /spec-kitty.tasks
- 2026-02-17T15:27:49Z – codex-r8 – shell_pid=1920431 – lane=doing – Started review via workflow command
- 2026-02-17T15:33:22Z – codex-r8 – shell_pid=1920431 – lane=planned – Moved to planned
- 2026-02-17T15:36:53Z – codex-r8 – shell_pid=1920431 – lane=for_review – Implemented: T025-T031, full unary RPC dispatch coverage
- 2026-02-17T20:04:35Z – opencode – shell_pid=2374886 – lane=doing – Started review via workflow command
- 2026-02-17T20:06:35Z – opencode – shell_pid=2374886 – lane=planned – Moved to planned
- 2026-02-18T12:58:33Z – claude-code – shell_pid=19355 – lane=doing – Started implementation via workflow command
- 2026-02-18T13:10:24Z – claude-code – shell_pid=19355 – lane=for_review – Ready for review: Fixed 19 clippy redundant_closure warnings, applied rustfmt. All 36 unary methods + 7 streaming (unsupported) registered. 117 unit tests pass. Clippy clean. Build passes with and without nats feature.
- 2026-02-18T13:12:41Z – OpenCode – shell_pid=20114 – lane=doing – Started review via workflow command
