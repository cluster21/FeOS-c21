---
work_package_id: WP01
title: Baseline Alignment and NATS Scaffold
lane: "done"
dependencies: []
base_branch: main
base_commit: 6f1709556488eb4bd08b82f3f863d7f1a3ea8086
created_at: '2026-02-17T01:32:15Z'
subtasks: [T001, T002, T003, T004, T005, T006]
assignee: ""
agent: "codex-r4"
shell_pid: "1920431"
review_status: "approved"
reviewed_by: "Daniel Poelzleithner"
history:
- date: '2026-02-17'
  event: created
  agent: spec-kitty
---

# Task Prompt – WP01: Baseline Alignment and NATS Scaffold

---

## 1 · Identity & Rules

| # | Rule |
|---|------|
| 1 | **Scope guard** – Only perform baseline alignment and NATS scaffolding listed in this WP. Do not implement control ingress, dispatch, or replay logic yet. |
| 2 | **Spec + plan authority** – `kitty-specs/002-nats-control-transport-for-grpc-protos/spec.md` and `kitty-specs/002-nats-control-transport-for-grpc-protos/plan.md` are authoritative. |
| 3 | **Feature-gating first** – Every scaffold decision must preserve "NATS disabled = no runtime behavior change". |
| 4 | **No silent baseline drift** – If 001 observability baseline cannot be aligned cleanly, stop and document conflict details before proceeding. |
| 5 | **Atomic commits** – Keep commits focused and reference `WP01` in commit messages. |

---

## 2 · Context Documents

Read before implementation:

- `kitty-specs/002-nats-control-transport-for-grpc-protos/spec.md`
- `kitty-specs/002-nats-control-transport-for-grpc-protos/plan.md`
- `kitty-specs/002-nats-control-transport-for-grpc-protos/research.md`
- `kitty-specs/002-nats-control-transport-for-grpc-protos/data-model.md`
- `Cargo.toml`
- `feos/Cargo.toml`
- `feos/proto/Cargo.toml`
- `feos/src/lib.rs`
- `feos/src/setup.rs`

---

## 3 · Work-Package Detail

### Objective

Establish a correct implementation baseline and scaffold the `feos/nats` integration surfaces so downstream WPs can add functionality without refactoring project structure.

### Implementation Command

```bash
spec-kitty implement WP01
```

---

### Subtask T001: Align with 001 observability baseline

**Purpose**: Ensure this feature starts from the expected observability-capable baseline requested by the stakeholder.

**Steps**:
1. Identify the exact 001 baseline branch/commit to align from.
2. Integrate the baseline into the WP01 worktree (merge/cherry-pick/rebase strategy per repo policy).
3. Resolve conflicts conservatively; preserve latest accepted 001 behavior.
4. Document what baseline commit/branch was used in WP01 completion notes.

**Files**:
- Branch history and merge state (no fixed file target)

**Validation**:
- [ ] Worktree contains expected 001 observability files/modules.
- [ ] `git log` clearly shows baseline alignment commit(s).
- [ ] No unresolved conflicts remain.

---

### Subtask T002: Scaffold `feos/nats` crate and module layout

**Purpose**: Create a stable home for all NATS transport code with clear concern boundaries.

**Steps**:
1. Create `feos/nats/Cargo.toml` and `feos/nats/src/lib.rs`.
2. Add module placeholders: `config`, `subjects`, `control`, `telemetry`, `reliability`.
3. Under nested modules, create minimal files for planned responsibilities:
   - `control/{ingress,dispatch,auth,dedup}.rs`
   - `telemetry/{logs,metrics,correlate}.rs`
   - `reliability/{jetstream,spool,replay}.rs`
4. Keep placeholders compiling with stubs and TODO markers where appropriate.

**Files**:
- `feos/nats/Cargo.toml`
- `feos/nats/src/lib.rs`
- `feos/nats/src/config.rs`
- `feos/nats/src/subjects.rs`
- `feos/nats/src/control/*.rs`
- `feos/nats/src/telemetry/*.rs`
- `feos/nats/src/reliability/*.rs`

**Validation**:
- [ ] Crate compiles as part of workspace when feature enabled.
- [ ] Module tree matches plan structure.

---

### Subtask T003: Add workspace and crate feature wiring

**Purpose**: Make NATS integration truly optional and build-time gated.

**Steps**:
1. Add `feos/nats` to root workspace members.
2. Add optional dependency wiring in `feos/Cargo.toml` for NATS adapter.
3. Define/extend feature flags to gate NATS integration cleanly.
4. Ensure enabling NATS does not force unrelated features unnecessarily.

**Files**:
- `Cargo.toml`
- `feos/Cargo.toml`

**Validation**:
- [ ] `cargo build --workspace` succeeds with feature off.
- [ ] `cargo build --workspace --features nats` includes `feos/nats`.

---

### Subtask T004: Add proto feature placeholders for NATS contracts

**Purpose**: Prepare `feos/proto` for NATS transport contracts without implementing full contracts yet.

**Steps**:
1. Add feature declarations in `feos/proto/Cargo.toml` for NATS transport modules.
2. Add initial conditional exports in `feos/proto/src/lib.rs`.
3. Update `feos/proto/build.rs` only as needed to support conditional inclusion scaffolding.

**Files**:
- `feos/proto/Cargo.toml`
- `feos/proto/src/lib.rs`
- `feos/proto/build.rs`

**Validation**:
- [ ] Proto crate builds with/without NATS feature path.
- [ ] No generated-module reference errors in default build.

---

### Subtask T005: Introduce no-op adapter path in runtime wiring

**Purpose**: Preserve existing behavior when NATS is disabled.

**Steps**:
1. Add minimal runtime integration point in `feos/src/lib.rs`/`feos/src/setup.rs`.
2. Ensure startup path uses no-op behavior when NATS disabled or config disabled.
3. Avoid side effects on existing gRPC initialization order.

**Files**:
- `feos/src/lib.rs`
- `feos/src/setup.rs`

**Validation**:
- [ ] Runtime starts with no NATS activity when feature/config disabled.
- [ ] Existing gRPC startup behavior is unchanged.

---

### Subtask T006: Build matrix smoke check for scaffold

**Purpose**: Confirm scaffold quality before downstream functional work.

**Steps**:
1. Run `cargo build --workspace`.
2. Run `cargo build --workspace --features nats`.
3. Resolve compile/lint blockers caused by scaffolding.

**Files**:
- Build outputs only

**Validation**:
- [ ] Both build commands pass.
- [ ] No accidental NATS usage in default feature-off build path.

---

## 4 · Completion Protocol

1. Summarize baseline commit source used for 001 alignment.
2. List scaffold files created and feature flags added.
3. Include build command outputs for feature-off and feature-on checks.
4. Use commit message style: `feat(WP01): ...` / `chore(WP01): ...`.

## Deferred / Out-of-scope items

- Control ingress request processing logic (WP04)
- Full RPC dispatch implementations (WP05)
- Dedup and replay functionality (WP06)
- Telemetry publishing logic (WP07)

## Completion Notes

_To be filled by implementing agent._

## Activity Log

- 2026-02-17T01:32:15Z – spec-kitty – lane=planned – Prompt generated via /spec-kitty.tasks
- 2026-02-17T01:43:48Z – claude-code – shell_pid=241176 – lane=doing – Started implementation via workflow command
- 2026-02-17T08:41:55Z – claude-code – shell_pid=241176 – lane=for_review – All T001-T006 complete. Baseline aligned via merges of spec-001 WP09 + landing branches. feos-nats crate scaffolded with config, subjects (4 tests), control/telemetry/reliability stubs. Proto contracts (nats_control, nats_observability) feature-gated. Build matrix clean: clippy passes on default, nats, otel, nats+otel. Rebase skipped due to complex multi-WP merge history.
- 2026-02-17T14:40:27Z – codex-r3 – shell_pid=1920431 – lane=doing – Started review via workflow command
- 2026-02-17T14:41:50Z – codex-r3 – shell_pid=1920431 – lane=for_review – Moved to for_review
- 2026-02-17T15:00:43Z – codex-r4 – shell_pid=1920431 – lane=doing – Started review via workflow command
- 2026-02-17T15:04:08Z – codex-r4 – shell_pid=1920431 – lane=done – Review passed: baseline alignment verified; NATS scaffold, feature gating, and WP01 build matrix checks succeeded
