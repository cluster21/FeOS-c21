// SPDX-FileCopyrightText: 2023 SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

//! NATS transport configuration with validation.
//!
//! Provides [`NatsTransportConfig`] and [`NatsAuthConfig`] with explicit
//! validation rules that fail early with actionable error messages.

use serde::Deserialize;
use std::fmt;
use std::path::Path;

/// Errors from config validation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigValidationError {
    /// No NATS server URLs provided.
    NoServers,
    /// A server URL is empty or blank.
    EmptyServerUrl { index: usize },
    /// The `node_id` field is empty.
    EmptyNodeId,
    /// The `subject_prefix` field is empty.
    EmptySubjectPrefix,
    /// The `subject_prefix` contains invalid NATS subject characters.
    InvalidSubjectPrefix { prefix: String, reason: String },
    /// The `node_id` contains invalid NATS subject token characters.
    InvalidNodeId { node_id: String, reason: String },
    /// Spool path is empty when NATS is enabled.
    EmptySpoolPath,
    /// Spool max bytes is zero.
    ZeroSpoolMaxBytes,
    /// Request timeout is zero.
    ZeroRequestTimeout,
    /// Dedup window is zero.
    ZeroDedupWindow,
    /// Auth is required but credentials_ref is empty for the selected mode.
    MissingCredentials { mode: String },
    /// Credentials file path does not exist (when path-like reference provided).
    CredentialsFileNotFound { path: String },
    /// JetStream stream name is empty.
    EmptyStreamName,
}

impl fmt::Display for ConfigValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoServers => write!(
                f,
                "NATS config: 'servers' must contain at least one URL when NATS is enabled"
            ),
            Self::EmptyServerUrl { index } => {
                write!(f, "NATS config: server URL at index {index} is empty")
            }
            Self::EmptyNodeId => write!(
                f,
                "NATS config: 'node_id' is required when NATS is enabled (used in subject paths)"
            ),
            Self::EmptySubjectPrefix => {
                write!(f, "NATS config: 'subject_prefix' must not be empty")
            }
            Self::InvalidSubjectPrefix { prefix, reason } => write!(
                f,
                "NATS config: subject_prefix '{prefix}' is invalid: {reason}"
            ),
            Self::InvalidNodeId { node_id, reason } => {
                write!(f, "NATS config: node_id '{node_id}' is invalid: {reason}")
            }
            Self::EmptySpoolPath => write!(
                f,
                "NATS config: 'spool_path' must not be empty when NATS is enabled"
            ),
            Self::ZeroSpoolMaxBytes => write!(
                f,
                "NATS config: 'spool_max_bytes' must be greater than zero"
            ),
            Self::ZeroRequestTimeout => write!(
                f,
                "NATS config: 'request_timeout_ms' must be greater than zero"
            ),
            Self::ZeroDedupWindow => write!(
                f,
                "NATS config: 'dedup_window_seconds' must be greater than zero"
            ),
            Self::MissingCredentials { mode } => write!(
                f,
                "NATS config: auth mode '{mode}' requires 'credentials_ref' to be set"
            ),
            Self::CredentialsFileNotFound { path } => {
                write!(f, "NATS config: credentials file not found at '{path}'")
            }
            Self::EmptyStreamName => write!(f, "NATS config: 'jetstream_stream' must not be empty"),
        }
    }
}

impl std::error::Error for ConfigValidationError {}

/// Authentication mode for NATS connections.
#[derive(Debug, Clone, Deserialize, Default, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum NatsAuthMode {
    /// Username/password authentication.
    #[default]
    UserPass,
    /// NKey-based authentication.
    Nkey,
    /// JWT/credentials file authentication.
    Jwt,
}

impl NatsAuthMode {
    /// Return the mode name for error messages (does not leak secrets).
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::UserPass => "userpass",
            Self::Nkey => "nkey",
            Self::Jwt => "jwt",
        }
    }
}

impl fmt::Display for NatsAuthMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Authentication configuration for NATS.
///
/// In phase 1, `required` must be `true` (authenticated-only control model).
#[derive(Debug, Clone, Deserialize)]
pub struct NatsAuthConfig {
    /// Authentication mode.
    #[serde(default)]
    pub mode: NatsAuthMode,
    /// Path or reference to credential material.
    ///
    /// For `userpass`: path to a file containing `user:password`.
    /// For `nkey`: path to the nkey seed file.
    /// For `jwt`: path to the credentials file (`.creds`).
    #[serde(default)]
    pub credentials_ref: String,
    /// Whether authentication is required. Must be true in phase 1.
    #[serde(default = "default_true")]
    pub required: bool,
}

impl Default for NatsAuthConfig {
    fn default() -> Self {
        Self {
            mode: NatsAuthMode::default(),
            credentials_ref: String::new(),
            required: true,
        }
    }
}

impl NatsAuthConfig {
    /// Validate authentication configuration.
    ///
    /// Returns errors if the auth mode requires credentials but none are provided,
    /// or if specified credential files do not exist on disk.
    pub fn validate(&self) -> Vec<ConfigValidationError> {
        let mut errors = Vec::new();

        if self.required && self.credentials_ref.trim().is_empty() {
            errors.push(ConfigValidationError::MissingCredentials {
                mode: self.mode.as_str().to_string(),
            });
        }

        // If credentials_ref looks like a file path, check existence
        if !self.credentials_ref.is_empty() {
            let path = Path::new(&self.credentials_ref);
            if path.is_absolute() && !path.exists() {
                errors.push(ConfigValidationError::CredentialsFileNotFound {
                    path: self.credentials_ref.clone(),
                });
            }
        }

        errors
    }
}

/// Top-level NATS transport configuration.
#[derive(Debug, Clone, Deserialize)]
pub struct NatsTransportConfig {
    /// Whether NATS transport is enabled. Default false.
    #[serde(default)]
    pub enabled: bool,
    /// NATS server URLs.
    #[serde(default)]
    pub servers: Vec<String>,
    /// JetStream stream name for control/observability.
    #[serde(default = "default_stream_name")]
    pub jetstream_stream: String,
    /// Base namespace for NATS subjects.
    #[serde(default = "default_subject_prefix")]
    pub subject_prefix: String,
    /// Unique node identifier embedded in subject names.
    #[serde(default)]
    pub node_id: String,
    /// Default timeout for request/reply handling in milliseconds.
    #[serde(default = "default_request_timeout_ms")]
    pub request_timeout_ms: u64,
    /// Transport-level duplicate suppression window in seconds.
    #[serde(default = "default_dedup_window_seconds")]
    pub dedup_window_seconds: u64,
    /// Filesystem path for offline disk spool.
    #[serde(default = "default_spool_path")]
    pub spool_path: String,
    /// Max spool size in bytes before eviction/backpressure.
    #[serde(default = "default_spool_max_bytes")]
    pub spool_max_bytes: u64,
    /// Authentication configuration.
    #[serde(default)]
    pub auth: NatsAuthConfig,
}

impl Default for NatsTransportConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            servers: Vec::new(),
            jetstream_stream: default_stream_name(),
            subject_prefix: default_subject_prefix(),
            node_id: String::new(),
            request_timeout_ms: default_request_timeout_ms(),
            dedup_window_seconds: default_dedup_window_seconds(),
            spool_path: default_spool_path(),
            spool_max_bytes: default_spool_max_bytes(),
            auth: NatsAuthConfig::default(),
        }
    }
}

impl NatsTransportConfig {
    /// Validate the entire configuration. Returns a list of all validation errors.
    ///
    /// When `enabled` is `false`, validation is skipped (disabled config is always valid).
    /// When `enabled` is `true`, all required fields are checked and auth is validated.
    pub fn validate(&self) -> Vec<ConfigValidationError> {
        // Disabled config is always valid — no-op path preserved.
        if !self.enabled {
            return Vec::new();
        }

        let mut errors = Vec::new();

        // Servers
        if self.servers.is_empty() {
            errors.push(ConfigValidationError::NoServers);
        } else {
            for (i, url) in self.servers.iter().enumerate() {
                if url.trim().is_empty() {
                    errors.push(ConfigValidationError::EmptyServerUrl { index: i });
                }
            }
        }

        // Node ID
        if self.node_id.trim().is_empty() {
            errors.push(ConfigValidationError::EmptyNodeId);
        } else if let Some(reason) = validate_nats_token(&self.node_id) {
            errors.push(ConfigValidationError::InvalidNodeId {
                node_id: self.node_id.clone(),
                reason,
            });
        }

        // Subject prefix
        if self.subject_prefix.trim().is_empty() {
            errors.push(ConfigValidationError::EmptySubjectPrefix);
        } else if let Some(reason) = validate_nats_token(&self.subject_prefix) {
            errors.push(ConfigValidationError::InvalidSubjectPrefix {
                prefix: self.subject_prefix.clone(),
                reason,
            });
        }

        // Stream name
        if self.jetstream_stream.trim().is_empty() {
            errors.push(ConfigValidationError::EmptyStreamName);
        }

        // Timeouts / windows
        if self.request_timeout_ms == 0 {
            errors.push(ConfigValidationError::ZeroRequestTimeout);
        }
        if self.dedup_window_seconds == 0 {
            errors.push(ConfigValidationError::ZeroDedupWindow);
        }

        // Spool
        if self.spool_path.trim().is_empty() {
            errors.push(ConfigValidationError::EmptySpoolPath);
        }
        if self.spool_max_bytes == 0 {
            errors.push(ConfigValidationError::ZeroSpoolMaxBytes);
        }

        // Auth
        errors.extend(self.auth.validate());

        errors
    }

    /// Validate and return `Ok(())` or the first error.
    ///
    /// Convenience wrapper for startup paths that want to fail fast.
    pub fn validate_or_fail(&self) -> Result<(), ConfigValidationError> {
        let errors = self.validate();
        if let Some(first) = errors.into_iter().next() {
            Err(first)
        } else {
            Ok(())
        }
    }
}

/// Validate a string as a valid NATS subject token (single segment).
/// NATS subject tokens may not contain `.`, `*`, `>`, or whitespace.
/// Returns `None` if valid, or a reason string if invalid.
fn validate_nats_token(token: &str) -> Option<String> {
    if token.contains('.') {
        return Some("must not contain '.' (used as subject separator)".into());
    }
    if token.contains('*') {
        return Some("must not contain '*' (wildcard character)".into());
    }
    if token.contains('>') {
        return Some("must not contain '>' (wildcard character)".into());
    }
    if token.contains(' ') || token.contains('\t') || token.contains('\n') {
        return Some("must not contain whitespace".into());
    }
    None
}

fn default_true() -> bool {
    true
}

fn default_stream_name() -> String {
    "FEOS".to_string()
}

fn default_subject_prefix() -> String {
    "feos".to_string()
}

fn default_request_timeout_ms() -> u64 {
    5000
}

fn default_dedup_window_seconds() -> u64 {
    120
}

fn default_spool_path() -> String {
    "/var/lib/feos/nats-spool".to_string()
}

fn default_spool_max_bytes() -> u64 {
    64 * 1024 * 1024 // 64 MiB
}

#[cfg(test)]
mod tests {
    use super::*;

    // --- Disabled config is always valid ---

    #[test]
    fn disabled_config_valid_with_defaults() {
        let config = NatsTransportConfig::default();
        assert!(!config.enabled);
        assert!(config.validate().is_empty());
    }

    #[test]
    fn disabled_config_valid_even_with_missing_fields() {
        let config = NatsTransportConfig {
            enabled: false,
            servers: vec![],
            node_id: String::new(),
            ..Default::default()
        };
        assert!(config.validate().is_empty());
    }

    // --- Valid enabled config ---

    fn valid_config() -> NatsTransportConfig {
        NatsTransportConfig {
            enabled: true,
            servers: vec!["nats://localhost:4222".into()],
            node_id: "node-a".into(),
            subject_prefix: "feos".into(),
            jetstream_stream: "FEOS".into(),
            request_timeout_ms: 5000,
            dedup_window_seconds: 120,
            spool_path: "/tmp/feos-spool".into(),
            spool_max_bytes: 64 * 1024 * 1024,
            auth: NatsAuthConfig {
                mode: NatsAuthMode::UserPass,
                // Use a relative path so the absolute-path existence check is skipped in tests
                credentials_ref: "test-creds".into(),
                required: true,
            },
        }
    }

    #[test]
    fn valid_enabled_config_passes_validation() {
        let config = valid_config();
        assert!(config.validate().is_empty());
    }

    #[test]
    fn valid_config_validate_or_fail_succeeds() {
        let config = valid_config();
        assert!(config.validate_or_fail().is_ok());
    }

    // --- Server validation ---

    #[test]
    fn no_servers_when_enabled() {
        let config = NatsTransportConfig {
            enabled: true,
            servers: vec![],
            ..valid_config()
        };
        let errors = config.validate();
        assert!(errors.contains(&ConfigValidationError::NoServers));
    }

    #[test]
    fn empty_server_url() {
        let config = NatsTransportConfig {
            enabled: true,
            servers: vec!["nats://ok:4222".into(), "".into()],
            ..valid_config()
        };
        let errors = config.validate();
        assert!(errors.contains(&ConfigValidationError::EmptyServerUrl { index: 1 }));
    }

    #[test]
    fn multiple_servers_valid() {
        let config = NatsTransportConfig {
            servers: vec!["nats://host1:4222".into(), "nats://host2:4222".into()],
            ..valid_config()
        };
        assert!(config.validate().is_empty());
    }

    // --- Node ID validation ---

    #[test]
    fn empty_node_id_when_enabled() {
        let config = NatsTransportConfig {
            enabled: true,
            node_id: String::new(),
            ..valid_config()
        };
        let errors = config.validate();
        assert!(errors.contains(&ConfigValidationError::EmptyNodeId));
    }

    #[test]
    fn node_id_with_dot_invalid() {
        let config = NatsTransportConfig {
            node_id: "node.a".into(),
            ..valid_config()
        };
        let errors = config.validate();
        assert!(errors
            .iter()
            .any(|e| matches!(e, ConfigValidationError::InvalidNodeId { .. })));
    }

    #[test]
    fn node_id_with_wildcard_invalid() {
        let config = NatsTransportConfig {
            node_id: "node*".into(),
            ..valid_config()
        };
        let errors = config.validate();
        assert!(errors
            .iter()
            .any(|e| matches!(e, ConfigValidationError::InvalidNodeId { .. })));
    }

    #[test]
    fn node_id_with_gt_invalid() {
        let config = NatsTransportConfig {
            node_id: "node>".into(),
            ..valid_config()
        };
        let errors = config.validate();
        assert!(errors
            .iter()
            .any(|e| matches!(e, ConfigValidationError::InvalidNodeId { .. })));
    }

    #[test]
    fn node_id_with_hyphens_underscores_valid() {
        let config = NatsTransportConfig {
            node_id: "node-a_01".into(),
            ..valid_config()
        };
        assert!(config.validate().is_empty());
    }

    // --- Subject prefix validation ---

    #[test]
    fn empty_subject_prefix() {
        let config = NatsTransportConfig {
            subject_prefix: String::new(),
            ..valid_config()
        };
        let errors = config.validate();
        assert!(errors.contains(&ConfigValidationError::EmptySubjectPrefix));
    }

    #[test]
    fn subject_prefix_with_dot_invalid() {
        let config = NatsTransportConfig {
            subject_prefix: "fe.os".into(),
            ..valid_config()
        };
        let errors = config.validate();
        assert!(errors
            .iter()
            .any(|e| matches!(e, ConfigValidationError::InvalidSubjectPrefix { .. })));
    }

    // --- Stream name validation ---

    #[test]
    fn empty_stream_name() {
        let config = NatsTransportConfig {
            jetstream_stream: String::new(),
            ..valid_config()
        };
        let errors = config.validate();
        assert!(errors.contains(&ConfigValidationError::EmptyStreamName));
    }

    // --- Timeout validation ---

    #[test]
    fn zero_request_timeout() {
        let config = NatsTransportConfig {
            request_timeout_ms: 0,
            ..valid_config()
        };
        let errors = config.validate();
        assert!(errors.contains(&ConfigValidationError::ZeroRequestTimeout));
    }

    #[test]
    fn zero_dedup_window() {
        let config = NatsTransportConfig {
            dedup_window_seconds: 0,
            ..valid_config()
        };
        let errors = config.validate();
        assert!(errors.contains(&ConfigValidationError::ZeroDedupWindow));
    }

    // --- Spool validation ---

    #[test]
    fn empty_spool_path() {
        let config = NatsTransportConfig {
            spool_path: String::new(),
            ..valid_config()
        };
        let errors = config.validate();
        assert!(errors.contains(&ConfigValidationError::EmptySpoolPath));
    }

    #[test]
    fn zero_spool_max_bytes() {
        let config = NatsTransportConfig {
            spool_max_bytes: 0,
            ..valid_config()
        };
        let errors = config.validate();
        assert!(errors.contains(&ConfigValidationError::ZeroSpoolMaxBytes));
    }

    // --- Auth validation ---

    #[test]
    fn auth_required_but_no_credentials() {
        let config = NatsTransportConfig {
            auth: NatsAuthConfig {
                mode: NatsAuthMode::Nkey,
                credentials_ref: String::new(),
                required: true,
            },
            ..valid_config()
        };
        let errors = config.validate();
        assert!(errors
            .iter()
            .any(|e| matches!(e, ConfigValidationError::MissingCredentials { .. })));
    }

    #[test]
    fn auth_not_required_no_credentials_ok() {
        let config = NatsTransportConfig {
            auth: NatsAuthConfig {
                mode: NatsAuthMode::Nkey,
                credentials_ref: String::new(),
                required: false,
            },
            ..valid_config()
        };
        let errors = config.validate();
        assert!(!errors
            .iter()
            .any(|e| matches!(e, ConfigValidationError::MissingCredentials { .. })));
    }

    #[test]
    fn auth_absolute_path_nonexistent() {
        let config = NatsTransportConfig {
            auth: NatsAuthConfig {
                mode: NatsAuthMode::Jwt,
                credentials_ref: "/nonexistent/path/creds.jwt".into(),
                required: true,
            },
            ..valid_config()
        };
        let errors = config.validate();
        assert!(errors
            .iter()
            .any(|e| matches!(e, ConfigValidationError::CredentialsFileNotFound { .. })));
    }

    #[test]
    fn auth_relative_path_skips_existence_check() {
        // Relative paths are not checked for existence (might be resolved later)
        let config = NatsTransportConfig {
            auth: NatsAuthConfig {
                mode: NatsAuthMode::UserPass,
                credentials_ref: "relative/creds".into(),
                required: true,
            },
            ..valid_config()
        };
        let errors = config.validate();
        assert!(!errors
            .iter()
            .any(|e| matches!(e, ConfigValidationError::CredentialsFileNotFound { .. })));
    }

    // --- Auth mode display ---

    #[test]
    fn auth_mode_display() {
        assert_eq!(NatsAuthMode::UserPass.as_str(), "userpass");
        assert_eq!(NatsAuthMode::Nkey.as_str(), "nkey");
        assert_eq!(NatsAuthMode::Jwt.as_str(), "jwt");
    }

    // --- Accumulates multiple errors ---

    #[test]
    fn multiple_errors_accumulated() {
        let config = NatsTransportConfig {
            enabled: true,
            servers: vec![],
            node_id: String::new(),
            subject_prefix: String::new(),
            jetstream_stream: String::new(),
            request_timeout_ms: 0,
            dedup_window_seconds: 0,
            spool_path: String::new(),
            spool_max_bytes: 0,
            auth: NatsAuthConfig {
                mode: NatsAuthMode::UserPass,
                credentials_ref: String::new(),
                required: true,
            },
        };
        let errors = config.validate();
        // Should accumulate all errors, not stop at first
        assert!(
            errors.len() >= 7,
            "expected at least 7 errors, got {}",
            errors.len()
        );
    }

    #[test]
    fn validate_or_fail_returns_first_error() {
        let config = NatsTransportConfig {
            enabled: true,
            servers: vec![],
            node_id: String::new(),
            ..valid_config()
        };
        assert!(config.validate_or_fail().is_err());
    }

    // --- Serde deserialization ---

    #[test]
    fn deserialize_minimal_config() {
        let json = r#"{"enabled": false}"#;
        let config: NatsTransportConfig = serde_json::from_str(json).unwrap();
        assert!(!config.enabled);
        assert_eq!(config.subject_prefix, "feos");
        assert_eq!(config.jetstream_stream, "FEOS");
        assert_eq!(config.request_timeout_ms, 5000);
        assert_eq!(config.dedup_window_seconds, 120);
        assert_eq!(config.spool_max_bytes, 64 * 1024 * 1024);
    }

    #[test]
    fn deserialize_full_config() {
        let json = r#"{
            "enabled": true,
            "servers": ["nats://h1:4222", "nats://h2:4222"],
            "jetstream_stream": "CUSTOM",
            "subject_prefix": "myprefix",
            "node_id": "node-42",
            "request_timeout_ms": 10000,
            "dedup_window_seconds": 60,
            "spool_path": "/custom/spool",
            "spool_max_bytes": 1048576,
            "auth": {
                "mode": "jwt",
                "credentials_ref": "relative/creds.jwt",
                "required": true
            }
        }"#;
        let config: NatsTransportConfig = serde_json::from_str(json).unwrap();
        assert!(config.enabled);
        assert_eq!(config.servers.len(), 2);
        assert_eq!(config.jetstream_stream, "CUSTOM");
        assert_eq!(config.subject_prefix, "myprefix");
        assert_eq!(config.node_id, "node-42");
        assert_eq!(config.request_timeout_ms, 10000);
        assert_eq!(config.dedup_window_seconds, 60);
        assert_eq!(config.spool_path, "/custom/spool");
        assert_eq!(config.spool_max_bytes, 1048576);
        assert_eq!(config.auth.mode, NatsAuthMode::Jwt);
        assert_eq!(config.auth.credentials_ref, "relative/creds.jwt");
    }

    // --- ConfigValidationError Display ---

    #[test]
    fn error_display_messages_are_actionable() {
        let errors = vec![
            ConfigValidationError::NoServers,
            ConfigValidationError::EmptyServerUrl { index: 0 },
            ConfigValidationError::EmptyNodeId,
            ConfigValidationError::EmptySubjectPrefix,
            ConfigValidationError::MissingCredentials {
                mode: "nkey".into(),
            },
        ];
        for e in &errors {
            let msg = e.to_string();
            assert!(
                msg.contains("NATS config:"),
                "error should prefix with 'NATS config:': {msg}"
            );
        }
    }
}
