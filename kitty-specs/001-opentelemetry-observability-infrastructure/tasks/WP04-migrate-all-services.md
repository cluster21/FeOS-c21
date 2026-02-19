---
work_package_id: WP04
title: Migrate All Services to Tracing
lane: "done"
dependencies: []
base_branch: master
base_commit: 864925f1fcc2d82d190082eaea005f1d03f88c58
created_at: '2026-02-14T19:15:40.920075+00:00'
subtasks: [T020, T021, T022, T023, T024, T025]
shell_pid: "1920431"
agent: "OpenCode"
review_status: "acknowledged"
reviewed_by: "Daniel Poelzleithner"
history:
- date: '2026-02-14'
  event: created
  agent: spec-kitty
---

# Task Prompt – WP04: Migrate All Services to Tracing

---

## 1 · Identity & Rules

| # | Rule |
|---|------|
| 1 | **Scope guard** – Only touch files and concerns listed in this work-package. If you discover work that belongs to another WP, note it in `## Deferred / Out-of-scope items` and stop. |
| 2 | **Spec is law** – The specification and plan are the authoritative source of truth. If the code contradicts the spec, the spec wins unless a deviation is explicitly approved below. |
| 3 | **Atomic commits** – Make small, focused commits. Each commit message must reference `WP04`. |
| 4 | **No gold-plating** – Do not add features, refactors, or "nice-to-haves" beyond what the acceptance criteria require. |
| 5 | **Ask, don't guess** – If a requirement is ambiguous, state your assumption explicitly and mark it with `ASSUMPTION:` so it can be reviewed. |

---

## 2 · Context Documents

Read every file below **before** writing any code.

| Document | Path |
|----------|------|
| Feature Spec | `kitty-specs/001-opentelemetry-observability-infrastructure/spec.md` (sections 4.2, 8) |
| Plan | `kitty-specs/001-opentelemetry-observability-infrastructure/plan.md` |
| WP03 (prerequisite) | `kitty-specs/001-opentelemetry-observability-infrastructure/tasks/WP03-migrate-core-and-utils.md` |
| vm-service | `feos/services/vm-service/` |
| container-service | `feos/services/container-service/` |
| host-service | `feos/services/host-service/` |
| image-service | `feos/services/image-service/` |
| task-service | `feos/services/task-service/` |
| cli | `feos/cli/` |

---

## 3 · Work-Package Detail

### Objective

Migrate all 5 services and the CLI from `log` crate to `tracing` crate. Add structured fields and `info_span!` spans for key operations. All service migrations within this WP are independent and can be done in parallel.

### Implementation Command

```bash
spec-kitty implement WP04 --base WP03
```

---

### Subtask T020: Migrate vm-service [P]

**Purpose**: Replace all `log::` macros with `tracing::` macros in vm-service. Add spans for key VM lifecycle operations.

**Steps**:
1. In `feos/services/vm-service/Cargo.toml`:
   - Add `tracing = { workspace = true }`
   - Keep `log` temporarily (removed in WP09)
2. Replace all `use log::{...}` with `use tracing::{...}` across all source files
3. Convert log calls to use structured fields:
   - `info!("Creating VM {}", id)` → `info!(vm_id = %id, "Creating VM")`
   - `error!("Failed to start VM: {}", e)` → `error!(error = %e, "Failed to start VM")`
4. Add `info_span!` for key operations:
   - `let _span = info_span!("create_vm", vm_id = %id).entered();`
   - `let _span = info_span!("start_vm", vm_id = %id).entered();`
   - `let _span = info_span!("stop_vm", vm_id = %id).entered();`
   - `let _span = info_span!("delete_vm", vm_id = %id).entered();`

**Files**:
- `feos/services/vm-service/Cargo.toml` (edit)
- All `.rs` files in `feos/services/vm-service/src/` (edit)

**Validation**:
- [ ] No `log::` references remain in vm-service source files
- [ ] Key operations have `info_span!` instrumentation
- [ ] `cargo build -p vm-service` succeeds

---

### Subtask T021: Migrate container-service [P]

**Purpose**: Replace all `log::` macros with `tracing::` macros in container-service. Add spans for container lifecycle operations.

**Steps**:
1. In `feos/services/container-service/Cargo.toml`:
   - Add `tracing = { workspace = true }`
2. Replace all `use log::{...}` with `use tracing::{...}`
3. Convert log calls to use structured fields:
   - Include `container_id`, `image` where available
4. Add `info_span!` for key operations:
   - `let _span = info_span!("create_container", container_id = %id).entered();`
   - `let _span = info_span!("start_container", container_id = %id).entered();`
   - `let _span = info_span!("stop_container", container_id = %id).entered();`

**Files**:
- `feos/services/container-service/Cargo.toml` (edit)
- All `.rs` files in `feos/services/container-service/src/` (edit)

**Validation**:
- [ ] No `log::` references remain in container-service source files
- [ ] `cargo build -p container-service` succeeds

---

### Subtask T022: Migrate host-service [P]

**Purpose**: Replace all `log::` macros with `tracing::` macros in host-service. Update `LogHandle` usage to reference `feos-telemetry` types.

**Steps**:
1. In `feos/services/host-service/Cargo.toml`:
   - Add `tracing = { workspace = true }`
   - Add `feos-telemetry = { workspace = true }` (for LogHandle type)
2. Replace all `use log::{...}` with `use tracing::{...}`
3. Update `LogHandle` imports:
   - From: `use feos_utils::feos_logger::LogHandle`
   - To: `use feos_telemetry::log_handle::LogHandle`
4. Update any `LogEntry` field access to handle new fields (`fields`, `span_context`) — serialize them into the gRPC `FeosLogEntry` proto message or ignore new fields for now
5. Convert log calls to use structured fields

**Files**:
- `feos/services/host-service/Cargo.toml` (edit)
- All `.rs` files in `feos/services/host-service/src/` (edit)

**Validation**:
- [ ] No `log::` references remain in host-service source files
- [ ] `LogHandle` references point to `feos_telemetry`
- [ ] `cargo build -p host-service` succeeds

---

### Subtask T023: Migrate image-service [P]

**Purpose**: Replace all `log::` macros with `tracing::` macros in image-service. Add spans for image pull operations.

**Steps**:
1. In `feos/services/image-service/Cargo.toml`:
   - Add `tracing = { workspace = true }`
2. Replace all `use log::{...}` with `use tracing::{...}`
3. Convert log calls to use structured fields:
   - Include `image_name`, `image_tag` where available
4. Add `info_span!` for key operations:
   - `let _span = info_span!("pull_image", image = %name).entered();`

**Files**:
- `feos/services/image-service/Cargo.toml` (edit)
- All `.rs` files in `feos/services/image-service/src/` (edit)

**Validation**:
- [ ] No `log::` references remain in image-service source files
- [ ] `cargo build -p image-service` succeeds

---

### Subtask T024: Migrate task-service [P]

**Purpose**: Replace all `log::` macros with `tracing::` macros in task-service.

**Steps**:
1. In `feos/services/task-service/Cargo.toml`:
   - Add `tracing = { workspace = true }`
2. Replace all `use log::{...}` with `use tracing::{...}`
3. Convert log calls to use structured fields where appropriate

**Files**:
- `feos/services/task-service/Cargo.toml` (edit)
- All `.rs` files in `feos/services/task-service/src/` (edit)

**Validation**:
- [ ] No `log::` references remain in task-service source files
- [ ] `cargo build -p task-service` succeeds

---

### Subtask T025: Migrate cli [P]

**Purpose**: Replace all `log::` macros with `tracing::` macros in the CLI crate.

**Steps**:
1. In `feos/cli/Cargo.toml`:
   - Add `tracing = { workspace = true }`
2. Replace all `use log::{...}` with `use tracing::{...}`
3. Convert log calls to use structured fields where appropriate

**Files**:
- `feos/cli/Cargo.toml` (edit)
- All `.rs` files in `feos/cli/src/` (edit)

**Validation**:
- [ ] No `log::` references remain in cli source files
- [ ] `cargo build -p feos-cli` succeeds (check actual package name)

---

## 4 · Completion Protocol

1. Run `cargo build --workspace` and paste result.
2. Run `cargo clippy --workspace -- -D warnings` and paste result.
3. Summary commit: `feat(001-otel): WP04 – Migrate all services to tracing`.

## Deferred / Out-of-scope items

- Metric instrumentation in services (recording counters/histograms) → WP07, WP09
- OTel provider setup → WP05
- Removing `log` crate dependency → WP09
- Removing `feos_logger` → WP09

## Completion Notes

_To be filled after implementation._

## Activity Log

- 2026-02-14T19:15:41Z – claude-opus – shell_pid=4163107 – lane=doing – Assigned agent via workflow command
- 2026-02-14T23:45:21Z – opencode – shell_pid=969487 – lane=doing – Started review via workflow command
- 2026-02-14T23:48:37Z – opencode – shell_pid=969487 – lane=planned – Moved to planned
- 2026-02-15T01:37:43Z – OpenCode – shell_pid=929931 – lane=doing – Started implementation via workflow command
- 2026-02-15T12:33:41Z – OpenCode – shell_pid=929931 – lane=for_review – Ready for review: Added info_span instrumentation to key service operations. All services migrated from log to tracing with spans for create/start/stop/delete operations in vm-service, container-service, and pull_image in image-service.
- 2026-02-15T14:14:59Z – OpenCode – shell_pid=1920431 – lane=doing – Started review via workflow command
- 2026-02-16T03:31:08Z – OpenCode – shell_pid=1920431 – lane=planned – Moved to planned
- 2026-02-16T10:56:19Z – claude – shell_pid=2165220 – lane=doing – Started implementation via workflow command
- 2026-02-16T13:30:53Z – claude – shell_pid=2165220 – lane=for_review – Moved to for_review
- 2026-02-16T13:31:40Z – OpenCode – shell_pid=1920431 – lane=doing – Started review via workflow command
- 2026-02-16T13:34:36Z – OpenCode – shell_pid=1920431 – lane=planned – Moved to planned
- 2026-02-16T13:43:08Z – claude – shell_pid=2438055 – lane=doing – Started implementation via workflow command
- 2026-02-16T13:59:30Z – claude – shell_pid=2438055 – lane=for_review – Moved to for_review
- 2026-02-16T14:04:29Z – OpenCode – shell_pid=1920431 – lane=doing – Started review via workflow command
- 2026-02-16T14:05:54Z – OpenCode – shell_pid=1920431 – lane=planned – Moved to planned
- 2026-02-16T14:08:06Z – claude – shell_pid=2486373 – lane=doing – Started implementation via workflow command
- 2026-02-16T14:34:48Z – claude – shell_pid=2486373 – lane=for_review – Moved to for_review
- 2026-02-16T14:50:06Z – OpenCode – shell_pid=1920431 – lane=doing – Started review via workflow command
- 2026-02-16T14:53:07Z – OpenCode – shell_pid=1920431 – lane=done – Review passed: CLI migration now uses tracing-subscriber with EnvFilter, no remaining log:: usage in vm/container/host/image/task/cli source, structured field interpolation cleanups and required info_span instrumentation are present.
