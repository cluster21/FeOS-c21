---
work_package_id: WP03
title: Migrate Core and Utils to Tracing
lane: "done"
dependencies: []
base_branch: master
base_commit: 94b3529b4564e9ff8b069f6164287716edaa197a
created_at: '2026-02-14T18:11:02.442923+00:00'
subtasks: [T014, T015, T016, T017, T018, T019]
shell_pid: "969487"
agent: "opencode"
review_status: "acknowledged"
reviewed_by: "Daniel Poelzleithner"
history:
- date: '2026-02-14'
  event: created
  agent: spec-kitty
---

# Task Prompt – WP03: Migrate Core and Utils to Tracing

---

## 1 · Identity & Rules

Scope guard, spec is law, atomic commits referencing `WP03`, no gold-plating, ask don't guess.

---

## 2 · Context Documents

| Document | Path |
|----------|------|
| Feature Spec | `kitty-specs/001-opentelemetry-observability-infrastructure/spec.md` (section 4.2, 8) |
| Plan | `kitty-specs/001-opentelemetry-observability-infrastructure/plan.md` |
| Existing lib.rs | `feos/src/lib.rs` |
| Existing setup.rs | `feos/src/setup.rs` |
| Existing utils | `feos/utils/src/` |

---

## 3 · Work-Package Detail

### Objective

Migrate `feos/src/` (main, lib, setup) and `feos/utils/` from `log` crate to `tracing`. Wire the Console Layer from WP02 into `run_server()`. Enable `tracing`'s `log` compatibility feature so unmigrated service code continues working.

### Implementation Command

```bash
spec-kitty implement WP03 --base WP02
```

---

### Subtask T014: Add tracing dependencies to feos crate

**Purpose**: Make `tracing` available in the main binary crate alongside the `log` compat bridge.

**Steps**:
1. In `feos/Cargo.toml`, add:
   - `tracing = { workspace = true }` (always-on)
   - `tracing-subscriber = { workspace = true }` (always-on)
   - `feos-telemetry = { workspace = true }` (if not already added in WP01)
2. Enable `tracing`'s `log` feature: `tracing = { workspace = true, features = ["log"] }`
   - This makes `log::info!()` calls from unmigrated code flow through the tracing subscriber
3. Keep `log` and `env_logger` deps for now (removed in WP09)

**Files**:
- `feos/Cargo.toml` (edit)

---

### Subtask T015: Wire Console Layer into run_server()

**Purpose**: Replace `feos_logger::Builder` initialization with `feos-telemetry` initialization.

**Steps**:
1. In `feos/src/lib.rs`:
   - Remove: `let log_handle = feos_utils::feos_logger::Builder::new()...`
   - Replace with:
     ```rust
     use feos_telemetry::{config::TelemetryConfig, init_telemetry};
     
     let telemetry_config = TelemetryConfig::default(); // TODO: load from config file in future
     let (log_handle, _telemetry_guard) = init_telemetry(&telemetry_config);
     ```
   - Update `init_telemetry()` in `feos-telemetry/src/lib.rs` to:
     1. Create `ConsoleLayer::new()` → get `(layer, log_handle)`
     2. Build `tracing_subscriber::Registry` with the Console Layer
     3. Install as global default via `.init()`
     4. Return `(log_handle, TelemetryGuard)`
   - The `_telemetry_guard` must be held alive for the entire server lifetime (drop flushes)
2. Update `LogHandle` type import to `feos_telemetry::log_handle::LogHandle`
3. Pass `log_handle` to `initialize_host_service()` as before

**Files**:
- `feos/src/lib.rs` (edit, ~15 lines changed)
- `feos/telemetry/src/lib.rs` (edit, ~30 lines)

**Validation**:
- [ ] FeOS starts and produces colored console output via the new Console Layer
- [ ] `log::info!()` calls from unmigrated code still appear (via tracing `log` compat)
- [ ] `LogHandle` works with host-service for gRPC log streaming

---

### Subtask T016: Migrate feos/src/setup.rs

**Purpose**: Replace all `log::` macros in setup.rs with `tracing::` macros, adding structured fields.

**Steps**:
1. Replace `use log::{error, info, warn};` with `use tracing::{error, info, warn};`
2. Convert log calls to use structured fields where appropriate:
   - `info!("Main: VM socket directory '{VM_API_SOCKET_DIR}' exists...")` → `info!(path = VM_API_SOCKET_DIR, "Ensuring VM socket directory exists")`
   - `warn!("Not running as root! (uid: {})", Uid::current())` → `warn!(uid = %Uid::current(), "Not running as root")`
   - `error!("TCP server failed: {e}")` → `error!(error = %e, "TCP server failed")`
3. Add `info_span!` for key initialization phases:
   - `let _span = info_span!("first_boot_init").entered();` around `perform_first_boot_initialization()`
   - `let _span = info_span!("setup_database").entered();` around `setup_database()`

**Files**:
- `feos/src/setup.rs` (edit, ~40 lines changed)

**Validation**:
- [ ] All `log::` references replaced with `tracing::`
- [ ] Structured fields used where values are available
- [ ] `cargo clippy` clean

---

### Subtask T017: Migrate feos/utils/src/

**Purpose**: Replace `log::` with `tracing::` in all utility modules.

**Steps**:
1. Migrate these files (check each for `log::` usage):
   - `feos/utils/src/network/dhcpv6.rs`
   - `feos/utils/src/network/utils.rs`
   - `feos/utils/src/filesystem/mount.rs`
   - `feos/utils/src/host/info.rs`
   - `feos/utils/src/host/memory.rs`
2. In each file: replace `use log::{...}` with `use tracing::{...}`
3. Add `tracing` as a dependency to `feos/utils/Cargo.toml`
4. Keep `log` dep in utils for now (other modules may still use it; removed in WP09)

**Files**:
- `feos/utils/Cargo.toml` (edit)
- 5 source files in `feos/utils/src/` (edit)

---

### Subtask T018: Update feos crate dependency on feos-telemetry

**Purpose**: Ensure the main crate depends on `feos-telemetry` for logging, not `feos-utils` logger.

**Steps**:
1. In `feos/Cargo.toml`, add `feos-telemetry = { workspace = true }` if not already present
2. In `feos/src/lib.rs`, replace `use feos_utils::feos_logger` imports with `use feos_telemetry::log_handle`
3. Update the `LogHandle` type throughout to reference `feos_telemetry::log_handle::LogHandle`

**Files**:
- `feos/Cargo.toml` (edit)
- `feos/src/lib.rs` (edit)

---

### Subtask T019: Verify gRPC log streaming

**Purpose**: Ensure the host-service gRPC log streaming still works with the new LogHandle.

**Steps**:
1. The `LogHandle` and `LogReader` public API must match what `host-service` expects:
   - `LogHandle` is `Clone`
   - `LogHandle::new_reader()` returns a `LogReader` (async)
   - `LogReader::next()` returns `Option<LogEntry>` (async)
2. If the `LogEntry` struct changed (added `fields`, `span_context`), update the host-service's gRPC streaming to handle the new fields (or ignore them for now)
3. Verify the proto `FeosLogEntry` message can be populated from the new `LogEntry`
4. Run `cargo build --workspace` to verify everything compiles

**Files**:
- `feos/services/host-service/src/` (check, possibly edit)

**Validation**:
- [ ] `cargo build --workspace` succeeds
- [ ] Host-service compiles with the new `LogHandle` type

---

## 4 · Completion Protocol

1. Run `cargo build --workspace` and paste result.
2. Run `cargo clippy --workspace -- -D warnings` and paste result.
3. Summary commit: `feat(001-otel): WP03 – Migrate core and utils to tracing`.

## Deferred / Out-of-scope items

- Service migrations (vm, container, image, task, cli) → WP04
- OTel integration → WP05
- Removing old feos_logger → WP09

## Completion Notes

_To be filled after implementation._

## Activity Log

- 2026-02-14T18:11:02Z – claude-opus – shell_pid=3865865 – lane=doing – Assigned agent via workflow command
- 2026-02-14T18:44:00Z – claude-opus – shell_pid=3865865 – lane=for_review – Ready for review: Migrated core and utils from log to tracing. Wired Console Layer into run_server(). Updated host-service LogHandle. Added spans and structured fields. All crates compile, clippy clean, 7 tests pass.
- 2026-02-14T23:44:24Z – OpenCode – shell_pid=929931 – lane=doing – Started review via workflow command
- 2026-02-14T23:45:22Z – OpenCode – shell_pid=929931 – lane=planned – Moved to planned
- 2026-02-15T01:22:25Z – OpenCode – shell_pid=929931 – lane=doing – Started implementation via workflow command
- 2026-02-15T01:23:21Z – OpenCode – shell_pid=929931 – lane=for_review – Ready for review: added missing tracing-subscriber dependency to feos crate per T014 and updated lockfile
- 2026-02-15T01:24:13Z – opencode – shell_pid=969487 – lane=doing – Started review via workflow command
- 2026-02-15T01:27:45Z – opencode – shell_pid=969487 – lane=done – Review passed: tracing-subscriber added to feos deps; prior WP03 migration and telemetry wiring validated

## Review Feedback

**Reviewed by**: Daniel Poelzleithner
**Status**: ❌ Changes Requested
**Date**: 2026-02-14

**Issue 1 (T014 incomplete):** `feos/Cargo.toml` adds `tracing` with `features = ["log"]`, but it does **not** add `tracing-subscriber` as requested in WP03 subtask T014 (always-on dependency in the `feos` crate).

**Why this matters:** The WP acceptance explicitly requires adding both `tracing` and `tracing-subscriber` dependencies in `feos/Cargo.toml` for the core migration/wiring step.

**How to fix:** Add `tracing-subscriber = { workspace = true }` under `[dependencies]` in `feos/Cargo.toml`, then run the workspace build/clippy checks again.

- [x] DONE: Feedback addressed by OpenCode. <!-- done: addressed by OpenCode at 2026-02-15T01:23:21Z -->

