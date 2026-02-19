---
work_package_id: WP08
title: OTLP Exporter
lane: "done"
dependencies: []
base_branch: master
base_commit: 290f2478a9b215bb551be896dbc4ee6b9df19fe8
created_at: '2026-02-14T21:35:49.426589+00:00'
subtasks: [T044, T045, T046, T047, T048]
shell_pid: "1920431"
agent: "OpenCode"
review_status: "acknowledged"
reviewed_by: "Daniel Poelzleithner"
history:
- date: '2026-02-14'
  event: created
  agent: spec-kitty
---

# Task Prompt – WP08: OTLP Exporter

---

## 1 · Identity & Rules

| # | Rule |
|---|------|
| 1 | **Scope guard** – Only touch files and concerns listed in this work-package. If you discover work that belongs to another WP, note it in `## Deferred / Out-of-scope items` and stop. |
| 2 | **Spec is law** – The specification and plan are the authoritative source of truth. If the code contradicts the spec, the spec wins unless a deviation is explicitly approved below. |
| 3 | **Atomic commits** – Make small, focused commits. Each commit message must reference `WP08`. |
| 4 | **No gold-plating** – Do not add features, refactors, or "nice-to-haves" beyond what the acceptance criteria require. |
| 5 | **Ask, don't guess** – If a requirement is ambiguous, state your assumption explicitly and mark it with `ASSUMPTION:` so it can be reviewed. |

---

## 2 · Context Documents

Read every file below **before** writing any code.

| Document | Path |
|----------|------|
| Feature Spec | `kitty-specs/001-opentelemetry-observability-infrastructure/spec.md` (sections 4.5, 5) |
| Plan | `kitty-specs/001-opentelemetry-observability-infrastructure/plan.md` (PD6, Risk Register) |
| Research | `kitty-specs/001-opentelemetry-observability-infrastructure/research.md` (R1 — tonic version note) |
| WP05 code | `feos/telemetry/src/otel.rs` (provider setup) |

---

## 3 · Work-Package Detail

### Objective

Add OTLP gRPC/HTTP exporter behind the `otlp` Cargo feature flag. Address tonic version compatibility (project uses tonic 0.13, `opentelemetry-otlp` 0.31 may require tonic 0.14). Configure exporters for all three signals (logs, traces, metrics) with TLS and authentication support.

### Implementation Command

```bash
spec-kitty implement WP08 --base WP05
```

---

### Subtask T044: Evaluate tonic version compatibility

**Purpose**: Determine whether tonic 0.13→0.14 upgrade is feasible, or if OTLP HTTP transport is needed as fallback.

**Steps**:
1. Check `opentelemetry-otlp` 0.31 dependency on tonic version:
   - Run `cargo tree -p opentelemetry-otlp --features=grpc-tonic -i tonic` to see required version
2. If tonic 0.14 is required:
   - **Option A**: Attempt workspace-wide tonic upgrade to 0.14
     - Check if tonic 0.14 has breaking API changes affecting existing gRPC services
     - Check if proto-generated code needs regeneration
     - If feasible: upgrade and document changes
   - **Option B**: Use OTLP HTTP transport (avoids tonic dependency in exporter)
     - Configure `opentelemetry-otlp` with `http-proto` feature instead of `grpc-tonic`
     - Uses `reqwest` or `hyper` under the hood
3. Document the decision in this file's Completion Notes

**Files**:
- Potentially `Cargo.toml` (workspace deps edit) if tonic upgrade
- `feos/telemetry/Cargo.toml` (edit OTLP feature deps)

**Validation**:
- [ ] Tonic compatibility assessed and decision documented
- [ ] `cargo build --features otlp` compiles

---

### Subtask T045: Implement OTLP exporter initialization

**Purpose**: Add OTLP exporter creation logic conditional on `otlp` feature and runtime config.

**Steps**:
1. In `feos/telemetry/src/otel.rs`, add OTLP initialization (gated by `#[cfg(feature = "otlp")]`):
   ```rust
   #[cfg(feature = "otlp")]
   fn build_otlp_config(config: &ExportersConfig) -> Option<OtlpConfig> {
       if !config.otlp_enabled {
           return None;
       }
       // Build exporter config from config.otlp_endpoint, protocol, timeout
   }
   ```
2. Support both gRPC and HTTP protocols based on `config.otlp_protocol`
3. Configure timeout from `config.otlp_timeout_seconds`

**Files**:
- `feos/telemetry/src/otel.rs` (edit, +30 lines)

**Validation**:
- [ ] Returns None when `otlp_enabled == false`
- [ ] Respects protocol, endpoint, and timeout configuration

---

### Subtask T046: Configure OTLP log exporter

**Purpose**: Add OTLP log exporter to the LoggerProvider.

**Steps**:
1. In `otel.rs`, update `build_logger_provider()`:
   ```rust
   #[cfg(feature = "otlp")]
   if let Some(otlp_config) = &otlp_config {
       let otlp_log_exporter = opentelemetry_otlp::LogExporter::builder()
           .with_tonic()  // or .with_http() based on protocol
           .with_endpoint(&otlp_config.endpoint)
           .with_timeout(otlp_config.timeout)
           .build()?;
       // Add to LoggerProvider as additional processor
   }
   ```
2. The stdout exporter and OTLP exporter can coexist (both process the same log records)

**Files**:
- `feos/telemetry/src/otel.rs` (edit, +20 lines)

**Validation**:
- [ ] OTLP log exporter added alongside stdout exporter
- [ ] Only compiled when `otlp` feature is enabled
- [ ] Uses configured endpoint and timeout

---

### Subtask T047: Configure OTLP span exporter

**Purpose**: Add OTLP span exporter to the TracerProvider.

**Steps**:
1. In `otel.rs`, update `build_tracer_provider()`:
   - Create OTLP span exporter similarly to log exporter
   - Add to TracerProvider as additional processor
2. Both stdout and OTLP span exporters can coexist

**Files**:
- `feos/telemetry/src/otel.rs` (edit, +20 lines)

**Validation**:
- [ ] OTLP span exporter added alongside stdout exporter
- [ ] Only compiled when `otlp` feature is enabled

---

### Subtask T048: Configure OTLP metric exporter with TLS and auth

**Purpose**: Add OTLP metric exporter to the MeterProvider with TLS and header authentication support.

**Steps**:
1. In `otel.rs`, update `build_meter_provider()`:
   - Create OTLP metric exporter
   - Add to MeterProvider as additional reader
2. Add TLS support:
   - If endpoint uses `https://`, configure TLS (native-tls or rustls depending on project)
   - The OTel SDK handles this via the transport layer configuration
3. Add header authentication:
   - Consider adding optional `otlp_headers` config field to `ExportersConfig`:
     ```rust
     otlp_headers: BTreeMap<String, String>  // e.g. {"Authorization": "Bearer ..."}
     ```
   - Pass headers to the exporter builder via `.with_metadata()` (gRPC) or `.with_headers()` (HTTP)
4. Update `ExportersConfig` in `config.rs` if adding new fields

**Files**:
- `feos/telemetry/src/otel.rs` (edit, +30 lines)
- `feos/telemetry/src/config.rs` (edit, +5 lines for optional headers field)

**Validation**:
- [ ] OTLP metric exporter added to MeterProvider
- [ ] TLS works with `https://` endpoints
- [ ] Header authentication configurable
- [ ] `cargo build --features otlp` compiles cleanly

---

## 4 · Completion Protocol

1. Run `cargo build --features otlp` and paste result.
2. Run `cargo build --features otel` (without otlp) and verify OTLP code is not compiled.
3. Run `cargo clippy --workspace --features otlp -- -D warnings` and paste result.
4. Summary commit: `feat(001-otel): WP08 – OTLP exporter`.

## Deferred / Out-of-scope items

- Wiring into run_server() → WP09
- Retry/circuit-breaker logic — use OTel SDK defaults (spec section 4.4)
- TLS certificate configuration beyond endpoint URL → future enhancement

## Completion Notes

_To be filled after implementation._

## Activity Log

- 2026-02-14T21:35:49Z – claude-opus – shell_pid=482127 – lane=doing – Assigned agent via workflow command
- 2026-02-14T21:42:24Z – claude-opus – shell_pid=482127 – lane=for_review – Ready for review: OTLP HTTP exporters for all 3 signals with auth headers
- 2026-02-15T01:02:04Z – opencode – shell_pid=969487 – lane=doing – Started review via workflow command
- 2026-02-15T01:04:09Z – opencode – shell_pid=969487 – lane=planned – Moved to planned
- 2026-02-16T10:57:21Z – claude – shell_pid=2167300 – lane=doing – Started implementation via workflow command
- 2026-02-16T10:59:20Z – claude – shell_pid=2167300 – lane=for_review – Ready for review: OTLP HTTP exporters implemented for all 3 signals (logs, traces, metrics) with TLS support and configurable authentication headers. HTTP transport chosen to avoid tonic version conflict.
- 2026-02-16T11:03:23Z – OpenCode – shell_pid=1920431 – lane=doing – Started review via workflow command
- 2026-02-16T11:04:36Z – OpenCode – shell_pid=1920431 – lane=planned – Moved to planned
- 2026-02-16T11:35:09Z – claude-opus – shell_pid=2192860 – lane=doing – Started implementation via workflow command
- 2026-02-16T12:22:45Z – claude-opus – shell_pid=2192860 – lane=for_review – Ready for review: Added dual gRPC/HTTP transport support. Config defaults to grpc on port 4317 per spec. OtlpProtocol enum routes to correct exporter builder. Auth headers via MetadataMap (gRPC) or HashMap (HTTP). All tests pass, clippy clean for both otel and otlp features.
- 2026-02-16T13:23:56Z – OpenCode – shell_pid=1920431 – lane=doing – Started review via workflow command
- 2026-02-16T13:26:42Z – OpenCode – shell_pid=1920431 – lane=done – Review passed: OTLP exporters now support protocol-based routing (gRPC + HTTP), endpoint/timeout config, and auth headers via metadata/headers; feos-telemetry builds and clippy pass with otlp, while full-workspace validation remains environment-blocked by intermittent rustc SIGSEGV/SIGTRAP.
