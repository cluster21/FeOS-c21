---
work_package_id: WP04
title: StdoutJsonExporter and OTel Configuration
lane: planned
dependencies: []
subtasks: [T019, T020, T021, T022, T023]
history:
- date: '2026-02-14'
  action: created
  agent: claude
---

# WP04: StdoutJsonExporter and OTel Configuration

**Objective**: Implement the `[otel]` TOML configuration section and the built-in `StdoutJsonExporter` that writes OTLP-compatible JSON lines to stdout. This completes the standalone `feos-otel` crate — usable without NATS.

**Implementation command**: `spec-kitty implement WP04 --base WP03`

## Context

The `[otel]` config section controls which exporters are active. The `StdoutJsonExporter` is the first concrete `OtelExporter` implementation — it serializes `TelemetryEvent` messages as JSON lines to stdout, following OTLP conventions. This enables developers to see structured telemetry output locally without any external infrastructure.

**Key files**:
- `feos/otel/src/exporter.rs` — `OtelExporter` trait (from WP02)
- `feos/otel/src/events.rs` — event builders (from WP03)
- `kitty-specs/001-optional-nats-telemetry-and-control/data-model.md` — OtelConfig entity

## Subtasks

### T019: Implement `OtelConfig`

**File**: `feos/otel/src/config.rs`

**Steps**:
```rust
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
pub struct OtelConfig {
    /// Whether the OTel layer is enabled.
    #[serde(default)]
    pub enabled: bool,

    /// Which exporters to activate. Valid names: "stdout".
    /// "nats" is registered by feos-nats, not feos-otel.
    #[serde(default)]
    pub exporters: Vec<String>,

    /// Service name for OTel attributes. Default: "feos".
    #[serde(default = "default_service_name")]
    pub service_name: String,
}

fn default_service_name() -> String {
    "feos".to_string()
}

impl Default for OtelConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            exporters: Vec::new(),
            service_name: "feos".to_string(),
        }
    }
}
```

### T020: Implement config validation

**File**: `feos/otel/src/config.rs`

**Steps**:
```rust
impl OtelConfig {
    /// Validate the configuration, returning errors for invalid values.
    pub fn validate(&self) -> Result<(), Vec<String>> {
        let mut errors = Vec::new();

        if self.service_name.is_empty() {
            errors.push("otel.service_name must not be empty".to_string());
        }

        // Known built-in exporters. "nats" is valid but registered externally.
        let known = ["stdout", "nats"];
        for name in &self.exporters {
            if !known.contains(&name.as_str()) {
                errors.push(format!("otel.exporters: unknown exporter '{name}'"));
            }
        }

        if errors.is_empty() { Ok(()) } else { Err(errors) }
    }
}
```

### T021: Implement `StdoutJsonExporter`

**File**: `feos/otel/src/stdout.rs`

**Purpose**: OTLP-compatible JSON lines to stdout for development/debugging.

**Steps**:
```rust
use crate::exporter::OtelExporter;
use anyhow::Result;
use async_trait::async_trait;
use feos_proto::nats_telemetry::TelemetryEvent;

pub struct StdoutJsonExporter;

#[async_trait]
impl OtelExporter for StdoutJsonExporter {
    async fn export(&self, event: &TelemetryEvent) -> Result<()> {
        // Serialize the event to JSON.
        // Since TelemetryEvent is a prost message, we need to convert to
        // a JSON-friendly representation.
        let json = event_to_json(event);
        println!("{json}");
        Ok(())
    }

    fn name(&self) -> &str {
        "stdout"
    }
}
```

The `event_to_json()` helper converts the protobuf event to a flat JSON object:
```json
{
  "event_id": "...",
  "kind": "LOG",
  "node_id": "test-node",
  "timestamp": "2026-02-14T12:00:00Z",
  "service_name": "feos",
  "attributes": { "service.name": "feos", "log.severity_text": "INFO", ... },
  "payload": { "level": "INFO", "target": "feos::setup", "body": "Starting VM service", "seq": 42 }
}
```

Use `serde_json` to build the JSON object manually (since prost types don't derive `Serialize`). Extract the `extension_payload` variant and serialize appropriately based on event kind.

### T022: Unit tests for StdoutJsonExporter

**File**: `feos/otel/src/stdout.rs` (tests module)

**Steps**:
1. `test_stdout_export_log_event` — create a LOG TelemetryEvent, export via StdoutJsonExporter, capture stdout output (use a test helper or verify no panic)
2. `test_stdout_export_lifecycle_event` — same for LIFECYCLE kind
3. `test_json_contains_otel_attributes` — verify the JSON output contains expected attribute keys (service.name, log.severity_text, etc.)

Note: Capturing stdout in tests requires either writing to a custom `Write` impl or just verifying the function doesn't error. For now, verifying `export()` returns `Ok(())` is sufficient; full JSON validation can use the `event_to_json()` helper directly.

### T023: Unit tests for OtelConfig

**File**: `feos/otel/src/config.rs` (tests module)

**Steps**:
1. `test_default_config` — `OtelConfig::default()` has `enabled=false`, empty exporters, service_name="feos"
2. `test_valid_config` — parse valid TOML with `enabled=true`, `exporters=["stdout"]`, validate passes
3. `test_invalid_exporter_name` — `exporters=["unknown"]` fails validation
4. `test_empty_service_name` — `service_name=""` fails validation
5. `test_toml_deserialization` — full round-trip: TOML string → `OtelConfig` struct → validate

## Definition of Done

- [ ] `OtelConfig` struct deserializes from TOML with correct defaults
- [ ] Config validation rejects unknown exporters and empty service_name
- [ ] `StdoutJsonExporter` implements `OtelExporter` and writes JSON to stdout
- [ ] JSON output includes OTel attributes and event payload
- [ ] Unit tests pass for both config and exporter
- [ ] `cargo check --features otel` passes

## Risks

- **prost to JSON conversion**: prost messages don't implement `serde::Serialize`. The `event_to_json()` helper needs to manually extract fields. Consider using `prost-types`' JSON support if available, otherwise build the JSON object field by field with `serde_json::json!()`.
- **Stdout contention**: In production, `StdoutJsonExporter` could interleave with regular log output. This is acceptable for a dev/debug exporter. Users who need clean separation should use NATS or a future OTLP gRPC exporter.
