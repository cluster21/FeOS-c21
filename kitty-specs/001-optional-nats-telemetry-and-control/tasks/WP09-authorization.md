---
work_package_id: WP09
title: Authorization Engine
lane: planned
dependencies: []
subtasks: [T049, T050, T051, T052, T053]
history:
- date: '2026-02-14'
  action: created
  agent: claude
---

# WP09: Authorization Engine

**Objective**: Implement the NATS control request authorization engine with three modes: `disabled` (all requests accepted), `principal_required` (envelope must carry a principal identity), and `policy` (TOML-based first-match rule evaluation with glob patterns). Default-deny when policy mode is active.

**Implementation command**: `spec-kitty implement WP09 --base WP05`

## Context

Authorization gates all NATS control requests before they reach the gRPC proxy. This protects mutating operations (CreateVm, DeleteContainer, Shutdown, etc.) from unauthorized callers. The policy file uses the same TOML format as rinit-c21's authorization, with first-match rule semantics and glob pattern matching for principal IDs, services, and RPCs.

**Key files**:
- `feos/nats/src/config.rs` — `AuthzConfig`, `AuthzMode` (from WP05)
- `kitty-specs/001-optional-nats-telemetry-and-control/data-model.md` — AuthorizationPolicy, AuthzRule entities
- `kitty-specs/001-optional-nats-telemetry-and-control/quickstart.md` — example policy file

## Subtasks

### T049: Implement `AuthorizationPolicy` TOML loader

**File**: `feos/nats/src/authz.rs`

**Steps**:
```rust
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
pub struct AuthorizationPolicy {
    #[serde(rename = "rules")]
    pub rules: Vec<AuthzRule>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct AuthzRule {
    pub principal_id: String,
    #[serde(default)]
    pub groups: Option<Vec<String>>,
    pub services: Vec<String>,
    pub rpcs: Vec<String>,
    pub effect: AuthzEffect,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthzEffect {
    Allow,
    Deny,
}

impl AuthorizationPolicy {
    pub fn load_from_file(path: &std::path::Path) -> Result<Self> {
        let content = std::fs::read_to_string(path)?;
        let policy: AuthorizationPolicy = toml::from_str(&content)?;
        Ok(policy)
    }
}
```

Example policy TOML:
```toml
[[rules]]
principal_id = "admin-*"
services = ["*"]
rpcs = ["*"]
effect = "allow"

[[rules]]
principal_id = "viewer-*"
services = ["vm", "container", "host"]
rpcs = ["get_*", "list_*"]
effect = "allow"

[[rules]]
principal_id = "*"
services = ["*"]
rpcs = ["*"]
effect = "deny"
```

### T050: Implement glob pattern matching

**File**: `feos/nats/src/authz.rs`

**Steps**:
```rust
use glob_match::glob_match;

impl AuthzRule {
    /// Check if this rule matches the given request parameters.
    fn matches(&self, principal_id: &str, service: &str, rpc: &str) -> bool {
        let principal_matches = glob_match(&self.principal_id, principal_id);
        let service_matches = self.services.iter().any(|s| glob_match(s, service));
        let rpc_matches = self.rpcs.iter().any(|r| glob_match(r, rpc));
        principal_matches && service_matches && rpc_matches
    }
}
```

The `glob-match` crate supports `*` (any chars), `?` (single char), and `[...]` (char class). This enables patterns like `admin-*`, `get_*`, `*` (match all).

### T051: Implement `evaluate()` with first-match semantics

**File**: `feos/nats/src/authz.rs`

**Steps**:
```rust
pub enum AuthzDecision {
    Allow,
    Deny(String), // reason
}

impl AuthorizationPolicy {
    /// Evaluate rules in order, return first match. Default-deny if no match.
    pub fn evaluate(&self, principal_id: &str, service: &str, rpc: &str) -> AuthzDecision {
        for rule in &self.rules {
            if rule.matches(principal_id, service, rpc) {
                return match rule.effect {
                    AuthzEffect::Allow => AuthzDecision::Allow,
                    AuthzEffect::Deny => AuthzDecision::Deny(
                        format!("denied by policy rule: principal={}, service={service}, rpc={rpc}",
                                rule.principal_id)
                    ),
                };
            }
        }
        // No rule matched → default deny
        AuthzDecision::Deny("no matching authorization rule (default deny)".to_string())
    }
}
```

### T052: Implement `AuthzMode::PrincipalRequired`

**File**: `feos/nats/src/authz.rs`

**Steps**:
```rust
pub struct Authorizer {
    mode: AuthzMode,
    policy: Option<AuthorizationPolicy>,
}

impl Authorizer {
    pub fn new(config: &AuthzConfig) -> Result<Self> {
        let policy = match config.mode {
            AuthzMode::Policy => {
                let path = config.policy_path.as_ref()
                    .ok_or_else(|| anyhow::anyhow!("policy_path required for policy mode"))?;
                Some(AuthorizationPolicy::load_from_file(path)?)
            }
            _ => None,
        };
        Ok(Self { mode: config.mode.clone(), policy })
    }

    pub fn check(&self, principal_id: &str, _groups: &[String], service: &str, rpc: &str) -> AuthzDecision {
        match self.mode {
            AuthzMode::Disabled => AuthzDecision::Allow,
            AuthzMode::PrincipalRequired => {
                if principal_id.is_empty() {
                    AuthzDecision::Deny("principal_id required".to_string())
                } else {
                    AuthzDecision::Allow
                }
            }
            AuthzMode::Policy => {
                if let Some(ref policy) = self.policy {
                    policy.evaluate(principal_id, service, rpc)
                } else {
                    AuthzDecision::Deny("no policy loaded".to_string())
                }
            }
        }
    }
}
```

### T053: Unit tests

**File**: `feos/nats/src/authz.rs` (tests module)

**Steps**:
1. `test_disabled_mode_allows_all` — Authorizer with Disabled mode allows any request
2. `test_principal_required_rejects_empty` — PrincipalRequired mode rejects empty principal_id
3. `test_principal_required_accepts_any` — PrincipalRequired mode accepts any non-empty principal
4. `test_policy_allow_rule` — `admin-*` matches `admin-alice`, effect=allow
5. `test_policy_deny_rule` — explicit deny rule blocks request
6. `test_policy_first_match` — first matching rule wins (allow before deny)
7. `test_policy_default_deny` — no matching rule → deny
8. `test_glob_patterns` — `get_*` matches `get_vm`, `list_*` matches `list_containers`, `*` matches everything
9. `test_service_glob` — `["vm", "container"]` only matches those services, not `host`
10. `test_policy_toml_parsing` — parse example policy TOML, verify rule count and effects

## Definition of Done

- [ ] `AuthorizationPolicy` loads from TOML file
- [ ] Glob patterns work for principal_id, services, and rpcs
- [ ] First-match semantics with default-deny in policy mode
- [ ] `PrincipalRequired` mode rejects empty principal_id
- [ ] `Disabled` mode accepts all requests
- [ ] `Authorizer` wraps all modes in a clean interface
- [ ] Unit tests pass for all modes and patterns
- [ ] `cargo check --features nats` passes

## Risks

- **glob-match crate API**: Verify `glob_match::glob_match(pattern, input)` has the expected signature. Some glob crates use `Pattern::new(pattern).matches(input)` instead.
- **Policy file errors**: A malformed policy TOML should fail at startup (during `Authorizer::new()`), not at request time. This is handled by loading the policy eagerly in the constructor.
