// SPDX-FileCopyrightText: 2023 SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

//! Authenticated-only access enforcement for NATS control requests.
//!
//! Validates `principal_id` on every inbound [`ControlRequestEnvelope`].
//! In phase 1, every control request MUST carry a non-empty principal_id.
//! Requests that fail authentication are rejected immediately with
//! [`ResponseStatus::Unauthenticated`] and never reach business handlers.

use feos_proto::nats_control::ControlRequestEnvelope;

/// Result of an authentication admission check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthResult {
    /// Principal is valid; contains the validated principal_id.
    Accepted { principal_id: String },
    /// Principal is missing or invalid; contains a human-readable reason.
    Rejected { reason: String },
}

impl AuthResult {
    /// Returns `true` if the request was accepted.
    pub fn is_accepted(&self) -> bool {
        matches!(self, Self::Accepted { .. })
    }

    /// Returns the principal_id if accepted.
    pub fn principal_id(&self) -> Option<&str> {
        match self {
            Self::Accepted { principal_id } => Some(principal_id),
            Self::Rejected { .. } => None,
        }
    }

    /// Returns the rejection reason if rejected.
    pub fn rejection_reason(&self) -> Option<&str> {
        match self {
            Self::Accepted { .. } => None,
            Self::Rejected { reason } => Some(reason),
        }
    }
}

/// Check whether a control request envelope carries valid authentication.
///
/// Phase 1 rule: `principal_id` must be non-empty and non-whitespace.
/// This is a transport-level gate — it does not verify credentials against
/// an external identity provider.
pub fn check_authentication(envelope: &ControlRequestEnvelope) -> AuthResult {
    let principal = envelope.principal_id.trim();

    if principal.is_empty() {
        return AuthResult::Rejected {
            reason: "missing principal_id: every control request must carry an authenticated caller identity".to_string(),
        };
    }

    AuthResult::Accepted {
        principal_id: principal.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_envelope(principal_id: &str) -> ControlRequestEnvelope {
        ControlRequestEnvelope {
            request_id: "req-test".into(),
            grpc_service: "feos.vm.vmm.api.v1.VMService".into(),
            grpc_method: "CreateVm".into(),
            principal_id: principal_id.into(),
            ..Default::default()
        }
    }

    #[test]
    fn valid_principal_accepted() {
        let env = make_envelope("admin@cluster");
        let result = check_authentication(&env);
        assert!(result.is_accepted());
        assert_eq!(result.principal_id(), Some("admin@cluster"));
    }

    #[test]
    fn empty_principal_rejected() {
        let env = make_envelope("");
        let result = check_authentication(&env);
        assert!(!result.is_accepted());
        assert!(result
            .rejection_reason()
            .unwrap()
            .contains("missing principal_id"));
    }

    #[test]
    fn whitespace_only_principal_rejected() {
        let env = make_envelope("   ");
        let result = check_authentication(&env);
        assert!(!result.is_accepted());
        assert!(result
            .rejection_reason()
            .unwrap()
            .contains("missing principal_id"));
    }

    #[test]
    fn principal_with_leading_trailing_whitespace_trimmed() {
        let env = make_envelope("  admin@cluster  ");
        let result = check_authentication(&env);
        assert!(result.is_accepted());
        assert_eq!(result.principal_id(), Some("admin@cluster"));
    }

    #[test]
    fn service_account_principal_accepted() {
        let env = make_envelope("svc:feos-controller");
        let result = check_authentication(&env);
        assert!(result.is_accepted());
        assert_eq!(result.principal_id(), Some("svc:feos-controller"));
    }

    #[test]
    fn rejection_reason_available() {
        let env = make_envelope("");
        let result = check_authentication(&env);
        assert!(result.rejection_reason().is_some());
    }

    #[test]
    fn accepted_has_no_rejection_reason() {
        let env = make_envelope("user");
        let result = check_authentication(&env);
        assert!(result.rejection_reason().is_none());
    }

    #[test]
    fn rejected_has_no_principal_id() {
        let env = make_envelope("");
        let result = check_authentication(&env);
        assert!(result.principal_id().is_none());
    }
}
