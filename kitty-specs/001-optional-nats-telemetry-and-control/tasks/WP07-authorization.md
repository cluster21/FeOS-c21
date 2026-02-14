---
work_package_id: WP07
title: Authorization Engine
lane: planned
dependencies: []
subtasks: [T035, T036, T037, T038, T039]
history:
- date: '2026-02-14'
  action: created
  agent: claude
---

# WP07: Authorization Engine

**Objective**: Implement the TOML-based authorization policy engine that gates NATS control requests with three modes: disabled, principal_required, and policy (first-match rules with glob patterns).

**Implementation command**: `spec-kitty implement WP07 --base WP02`

## Context

NATS control requests carry a `principal_id` and `groups` in the `ControlEnvelope`. The authorization engine evaluates these against configured policy rules before allowing the request to proceed to the actual gRPC service. This is identical to rinit-c21's proven design.

**Reference**: `kitty-specs/001-optional-nats-telemetry-and-control/data-model.md` — AuthzConfig, AuthorizationPolicy, AuthzRule entities.

## Subtasks

### T035: Implement `AuthorizationPolicy` TOML loader

**File**: `feos/nats/src/authz.rs`

**Steps**:
1. Define:
```rust
#[derive(Debug, Clone, Deserialize)]
pub struct AuthorizationPolicy {
    pub rules: Vec<AuthzRule>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct AuthzRule {
    pub principal_id: String,
    pub groups: Option<Vec<String>>,
    pub services: Vec<String>,
    pub rpcs: Vec<String>,
    pub effect: AuthzEffect,
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum AuthzEffect {
    Allow,
    Deny,
}
```
2. `pub fn load_from_file(path: &Path) -> Result<AuthorizationPolicy>`:
   - Read TOML file
   - Deserialize to `AuthorizationPolicy`
   - Validate: at least one rule, no empty patterns

Example TOML:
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

### T036: Implement glob pattern matching

**Purpose**: Match principal_id, services, and rpcs against glob patterns.

**Steps**:
1. Use the `glob-match` crate for pattern matching
2. `fn matches_glob(pattern: &str, value: &str) -> bool`:
   - `"*"` matches everything
   - `"admin-*"` matches `"admin-alice"`, `"admin-bob"`
   - `"get_*"` matches `"get_vm"`, `"get_memory"`
3. Rule matching:
```rust
fn rule_matches(rule: &AuthzRule, principal_id: &str, service: &str, rpc: &str, groups: &[String]) -> bool {
    // principal_id must match
    if !matches_glob(&rule.principal_id, principal_id) {
        return false;
    }
    // At least one service pattern must match
    if !rule.services.iter().any(|p| matches_glob(p, service)) {
        return false;
    }
    // At least one rpc pattern must match
    if !rule.rpcs.iter().any(|p| matches_glob(p, rpc)) {
        return false;
    }
    // If groups specified in rule, caller must have at least one matching group
    if let Some(ref required_groups) = rule.groups {
        if !required_groups.iter().any(|rg| groups.contains(rg)) {
            return false;
        }
    }
    true
}
```

### T037: Implement `evaluate()` with first-match semantics

**Steps**:
1. `pub fn evaluate(&self, principal_id: &str, service: &str, rpc: &str, groups: &[String]) -> AuthzDecision`:
```rust
pub enum AuthzDecision {
    Allowed,
    Denied { reason: String },
}
```
2. Iterate rules in order. First matching rule determines the outcome:
   - If `effect == Allow` → return `Allowed`
   - If `effect == Deny` → return `Denied { reason: "matched deny rule #{i}" }`
3. If no rule matches → return `Denied { reason: "default deny: no matching rule" }` (default-deny)

### T038: Implement `PrincipalRequired` mode

**Purpose**: Simple check that the envelope carries a non-empty principal_id, without evaluating policy rules.

**Steps**:
1. Create a top-level evaluator:
```rust
pub struct Authorizer {
    mode: AuthzMode,
    policy: Option<AuthorizationPolicy>,
}
```
2. `pub fn check(&self, envelope: &ControlEnvelope) -> AuthzDecision`:
   - If `mode == Disabled` → return `Allowed`
   - If `mode == PrincipalRequired`:
     - If `envelope.principal_id.is_empty()` → return `Denied { reason: "principal_id required" }`
     - Else → return `Allowed`
   - If `mode == Policy`:
     - Call `policy.evaluate(envelope.principal_id, envelope.service, envelope.rpc, &envelope.groups)`

### T039: Unit tests

**Test cases**:
1. **Allow rule match**: admin-* allows admin-alice to vm.create_vm
2. **Deny rule match**: explicit deny for viewer on mutating RPCs
3. **First-match precedence**: Allow rule before deny rule — allow wins
4. **Default deny**: No matching rule → denied
5. **Glob patterns**: `get_*` matches `get_vm` but not `create_vm`; `*` matches everything
6. **Group matching**: Rule requires group "ops", caller has ["ops", "dev"] → matches
7. **PrincipalRequired mode**: Empty principal → denied; non-empty → allowed
8. **Disabled mode**: Everything allowed regardless of principal/service/rpc
9. **TOML loading**: Load example policy file, verify rule count and patterns

## Definition of Done

- [ ] Policy loads from TOML file with correct deserialization
- [ ] Glob matching works for principal_id, services, rpcs
- [ ] First-match semantics: first matching rule determines outcome
- [ ] Default-deny when no rule matches in policy mode
- [ ] PrincipalRequired mode checks non-empty principal_id
- [ ] Disabled mode allows everything
- [ ] All unit tests pass
