// SPDX-FileCopyrightText: 2023 SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

//! JetStream connection manager and stream provisioning.
//!
//! Centralized lifecycle management for NATS connections including:
//! - Auth mode selection (userpass / nkey / jwt)
//! - JetStream context setup and stream ensure/provision
//! - Connection state monitoring via event callback
//!
//! Connection failures are surfaced as errors without crashing the startup path.

use crate::config::{NatsAuthConfig, NatsAuthMode, NatsTransportConfig};
use crate::reliability::spool::{DiskSpool, SpoolConfig, SpoolError, SpoolRecord};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::sync::{watch, Mutex};
use tracing::{error, info, warn};

/// Connection state observable by downstream components.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionState {
    /// Not yet connected.
    Disconnected,
    /// Actively connected to NATS and JetStream.
    Connected,
    /// Connection was lost, attempting to reconnect.
    Reconnecting,
    /// Permanently failed (e.g., auth failure, config error).
    Failed,
}

impl std::fmt::Display for ConnectionState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Disconnected => write!(f, "disconnected"),
            Self::Connected => write!(f, "connected"),
            Self::Reconnecting => write!(f, "reconnecting"),
            Self::Failed => write!(f, "failed"),
        }
    }
}

/// Errors from the JetStream connection manager.
#[derive(Debug, Error)]
pub enum JetStreamError {
    #[error("NATS connection failed: {0}")]
    ConnectionFailed(String),

    #[error("JetStream context creation failed: {0}")]
    JetStreamContextFailed(String),

    #[error("stream provisioning failed for '{stream}': {reason}")]
    StreamProvisionFailed { stream: String, reason: String },

    #[error("authentication setup failed for mode '{mode}': {reason}")]
    AuthSetupFailed { mode: String, reason: String },

    #[error("credentials file read error at '{path}': {reason}")]
    CredentialsReadError { path: String, reason: String },

    #[error("configuration validation failed: {0}")]
    ConfigInvalid(String),
}

/// Managed JetStream connection handle.
///
/// Holds the NATS client, JetStream context, and a connection state watch
/// channel that downstream components can observe.
pub struct JetStreamManager {
    /// The underlying NATS client (connected).
    client: async_nats::Client,
    /// JetStream context for publish/subscribe operations.
    jetstream: async_nats::jetstream::Context,
    /// Connection state broadcast sender.
    _state_tx: Arc<watch::Sender<ConnectionState>>,
    /// Connection state receiver (cloneable for downstream use).
    state_rx: watch::Receiver<ConnectionState>,
    /// Config snapshot for reconnection / diagnostics.
    config: Arc<NatsTransportConfig>,
}

impl JetStreamManager {
    /// Bootstrap a new JetStream connection from config.
    ///
    /// Performs:
    /// 1. Config validation
    /// 2. Auth credential loading
    /// 3. NATS client connection (with event callback for state monitoring)
    /// 4. JetStream context creation
    /// 5. Stream provisioning (ensure stream exists)
    ///
    /// Returns an error if any step fails; the caller should handle gracefully
    /// (e.g., log and continue gRPC-only startup).
    pub async fn connect(config: NatsTransportConfig) -> Result<Self, JetStreamError> {
        // Validate config
        if let Err(e) = config.validate_or_fail() {
            return Err(JetStreamError::ConfigInvalid(e.to_string()));
        }

        let (state_tx, state_rx) = watch::channel(ConnectionState::Disconnected);
        let state_tx = Arc::new(state_tx);

        // Build connection options with auth and event monitoring
        let connect_opts: async_nats::ConnectOptions = build_connect_options(&config.auth).await?;

        // Wire up event callback for connection state monitoring
        let state_tx_cb = state_tx.clone();
        let connect_opts: async_nats::ConnectOptions = connect_opts.event_callback(move |event| {
            let state_tx = state_tx_cb.clone();
            async move {
                match event {
                    async_nats::Event::Connected => {
                        info!("NATS: Connection (re)established");
                        let _ = state_tx.send(ConnectionState::Connected);
                    }
                    async_nats::Event::Disconnected => {
                        warn!("NATS: Connection lost, client will attempt reconnect");
                        let _ = state_tx.send(ConnectionState::Reconnecting);
                    }
                    async_nats::Event::Closed => {
                        error!("NATS: Connection closed permanently");
                        let _ = state_tx.send(ConnectionState::Failed);
                    }
                    async_nats::Event::ServerError(ref e) => {
                        error!("NATS: Server error: {e}");
                    }
                    async_nats::Event::ClientError(ref e) => {
                        error!("NATS: Client error: {e}");
                    }
                    _ => {
                        // LameDuckMode, Draining, SlowConsumer — log but don't change state
                        info!("NATS: Event: {event}");
                    }
                }
            }
        });

        // Connect to NATS
        info!(
            servers = ?config.servers,
            "NATS: Connecting to server(s)..."
        );
        let client = connect_opts
            .connect(config.servers.join(","))
            .await
            .map_err(|e: async_nats::ConnectError| JetStreamError::ConnectionFailed(e.to_string()))?;

        info!("NATS: Connected successfully");
        let _ = state_tx.send(ConnectionState::Connected);

        // Create JetStream context
        let jetstream = async_nats::jetstream::new(client.clone());

        // Provision stream
        provision_stream(&jetstream, &config).await?;

        let config = Arc::new(config);

        Ok(Self {
            client,
            jetstream,
            _state_tx: state_tx,
            state_rx,
            config,
        })
    }

    /// Get a reference to the NATS client.
    pub fn client(&self) -> &async_nats::Client {
        &self.client
    }

    /// Get a reference to the JetStream context.
    pub fn jetstream(&self) -> &async_nats::jetstream::Context {
        &self.jetstream
    }

    /// Get the current connection state.
    pub fn state(&self) -> ConnectionState {
        *self.state_rx.borrow()
    }

    /// Get a watch receiver for connection state changes.
    ///
    /// Downstream components (reliability, ingress) can use this to
    /// adapt behavior (e.g., spool to disk when disconnected).
    pub fn state_watch(&self) -> watch::Receiver<ConnectionState> {
        self.state_rx.clone()
    }

    /// Get the config snapshot.
    pub fn config(&self) -> &NatsTransportConfig {
        &self.config
    }

    /// Get a clone of the state sender for external state updates.
    pub fn state_sender(&self) -> Arc<watch::Sender<ConnectionState>> {
        self._state_tx.clone()
    }
}

// --- WP06: Reliable publisher with connectivity-aware routing ---

/// Errors from the reliable publisher.
#[derive(Debug, Error)]
pub enum PublishError {
    #[error("JetStream publish failed: {0}")]
    JetStreamFailed(String),

    #[error("spool write failed: {0}")]
    SpoolFailed(#[from] SpoolError),

    #[error("publish rejected: transport in failed state")]
    TransportFailed,
}

/// Counters for reliable publisher observability.
#[derive(Debug, Default, Clone)]
pub struct PublishCounters {
    /// Records published directly to JetStream.
    pub jetstream_publishes: u64,
    /// Records written to spool (offline mode).
    pub spool_writes: u64,
    /// Spool overflow rejections.
    pub spool_overflows: u64,
    /// State transitions observed.
    pub state_transitions: u64,
}

/// A connectivity-aware publisher that routes to JetStream when connected
/// and to the local disk spool when disconnected.
///
/// This is the primary publish API for telemetry and other outbound messages.
/// Control request responses go through the NATS client directly (low-latency
/// path), but telemetry events use this reliable publisher.
pub struct ReliablePublisher {
    /// JetStream context for online publishing.
    jetstream: async_nats::jetstream::Context,
    /// Connection state watcher.
    state_rx: watch::Receiver<ConnectionState>,
    /// Disk spool for offline buffering.
    spool: Mutex<DiskSpool>,
    /// Observable counters.
    counters: Mutex<PublishCounters>,
}

impl ReliablePublisher {
    /// Create a new reliable publisher.
    pub fn new(
        jetstream: async_nats::jetstream::Context,
        state_rx: watch::Receiver<ConnectionState>,
        spool_config: SpoolConfig,
    ) -> Result<Self, SpoolError> {
        let spool = DiskSpool::open(spool_config)?;
        Ok(Self {
            jetstream,
            state_rx,
            spool: Mutex::new(spool),
            counters: Mutex::new(PublishCounters::default()),
        })
    }

    /// Publish a message to the given subject.
    ///
    /// Routing behavior:
    /// - **Connected**: publish to JetStream directly.
    /// - **Disconnected/Reconnecting**: write to disk spool.
    /// - **Failed**: reject with error.
    pub async fn publish(
        &self,
        subject: &str,
        payload: Vec<u8>,
        nats_msg_id: Option<String>,
    ) -> Result<(), PublishError> {
        let state = *self.state_rx.borrow();

        match state {
            ConnectionState::Connected => {
                self.publish_jetstream(subject, payload, nats_msg_id).await
            }
            ConnectionState::Disconnected | ConnectionState::Reconnecting => {
                self.publish_spool(subject, payload, nats_msg_id).await
            }
            ConnectionState::Failed => {
                // Still try to spool — the data might be valuable for later recovery
                warn!(
                    subject = %subject,
                    "ReliablePublisher: Transport in failed state, attempting spool"
                );
                self.publish_spool(subject, payload, nats_msg_id).await
            }
        }
    }

    /// Publish directly to JetStream.
    async fn publish_jetstream(
        &self,
        subject: &str,
        payload: Vec<u8>,
        nats_msg_id: Option<String>,
    ) -> Result<(), PublishError> {
        let ack: async_nats::jetstream::context::PublishAckFuture = if let Some(ref msg_id) = nats_msg_id {
            let publish = async_nats::jetstream::context::Publish::build()
                .payload(payload.into())
                .message_id(msg_id.as_str());
            self.jetstream
                .send_publish(subject.to_string(), publish)
                .await
                .map_err(|e: async_nats::jetstream::context::PublishError| PublishError::JetStreamFailed(e.to_string()))?
        } else {
            self.jetstream
                .publish(subject.to_string(), payload.into())
                .await
                .map_err(|e: async_nats::jetstream::context::PublishError| PublishError::JetStreamFailed(e.to_string()))?
        };

        // Wait for ack
        ack.await
            .map_err(|e: async_nats::jetstream::context::PublishError| PublishError::JetStreamFailed(format!("ack failed: {e}")))?;

        let mut counters = self.counters.lock().await;
        counters.jetstream_publishes += 1;

        Ok(())
    }

    /// Write to the offline spool.
    async fn publish_spool(
        &self,
        subject: &str,
        payload: Vec<u8>,
        nats_msg_id: Option<String>,
    ) -> Result<(), PublishError> {
        let record = SpoolRecord {
            subject: subject.to_string(),
            payload,
            nats_msg_id,
            spooled_at_ms: now_millis(),
            replay_attempts: 0,
        };

        let mut spool = self.spool.lock().await;
        match spool.append(&record) {
            Ok(()) => {
                let mut counters = self.counters.lock().await;
                counters.spool_writes += 1;
                Ok(())
            }
            Err(SpoolError::Overflow { current_bytes, max_bytes }) => {
                let mut counters = self.counters.lock().await;
                counters.spool_overflows += 1;
                Err(PublishError::SpoolFailed(SpoolError::Overflow {
                    current_bytes,
                    max_bytes,
                }))
            }
            Err(e) => Err(PublishError::SpoolFailed(e)),
        }
    }

    /// Get the current connection state.
    pub fn state(&self) -> ConnectionState {
        *self.state_rx.borrow()
    }

    /// Get a snapshot of the publish counters.
    pub async fn counters(&self) -> PublishCounters {
        self.counters.lock().await.clone()
    }

    /// Check if the spool has pending records that need replay.
    pub async fn has_pending_spool(&self) -> bool {
        let spool = self.spool.lock().await;
        spool.has_records()
    }

    /// Get the spool file path.
    pub async fn spool_path(&self) -> PathBuf {
        let spool = self.spool.lock().await;
        spool.path().to_path_buf()
    }
}

fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

/// Build NATS connection options with the appropriate auth mode.
///
/// Auth credentials are loaded but never logged.
async fn build_connect_options(
    auth: &NatsAuthConfig,
) -> Result<async_nats::ConnectOptions, JetStreamError> {
    if !auth.required {
        info!("NATS: Auth not required, connecting without credentials");
        return Ok(async_nats::ConnectOptions::new());
    }

    match &auth.mode {
        NatsAuthMode::UserPass => build_userpass_options(auth).await,
        NatsAuthMode::Nkey => build_nkey_options(auth).await,
        NatsAuthMode::Jwt => build_jwt_options(auth).await,
    }
}

/// Load userpass credentials from file.
///
/// Expected format: `user:password` (single line).
async fn build_userpass_options(
    auth: &NatsAuthConfig,
) -> Result<async_nats::ConnectOptions, JetStreamError> {
    let content = read_credentials_file(&auth.credentials_ref).await?;
    let (user, pass) =
        content
            .trim()
            .split_once(':')
            .ok_or_else(|| JetStreamError::AuthSetupFailed {
                mode: "userpass".into(),
                reason: "credentials file must contain 'user:password' format".into(),
            })?;

    // Log user but NOT password
    info!("NATS: Using userpass authentication (user: {})", user);
    Ok(async_nats::ConnectOptions::with_user_and_password(
        user.to_string(),
        pass.to_string(),
    ))
}

/// Load nkey seed and build connect options.
async fn build_nkey_options(
    auth: &NatsAuthConfig,
) -> Result<async_nats::ConnectOptions, JetStreamError> {
    let seed = read_credentials_file(&auth.credentials_ref).await?;
    let seed = seed.trim().to_string();

    info!("NATS: Using nkey authentication");
    Ok(async_nats::ConnectOptions::with_nkey(seed))
}

/// Load JWT credentials file and build connect options.
async fn build_jwt_options(
    auth: &NatsAuthConfig,
) -> Result<async_nats::ConnectOptions, JetStreamError> {
    info!("NATS: Using JWT/credentials file authentication");

    let path = auth.credentials_ref.clone();
    let opts: async_nats::ConnectOptions = async_nats::ConnectOptions::with_credentials_file(&path)
        .await
        .map_err(|e: std::io::Error| JetStreamError::AuthSetupFailed {
            mode: "jwt".into(),
            reason: format!("failed to load credentials file: {e}"),
        })?;
    Ok(opts)
}

/// Read a credentials file with basic sanity checking.
/// Content is NOT logged to avoid leaking secrets.
async fn read_credentials_file(path: &str) -> Result<String, JetStreamError> {
    let content = tokio::fs::read_to_string(path).await.map_err(|e| {
        JetStreamError::CredentialsReadError {
            path: path.to_string(),
            reason: e.to_string(),
        }
    })?;

    if content.trim().is_empty() {
        return Err(JetStreamError::CredentialsReadError {
            path: path.to_string(),
            reason: "credentials file is empty".into(),
        });
    }

    Ok(content)
}

/// Ensure the JetStream stream exists with the expected configuration.
///
/// Uses `get_or_create_stream` semantics — creates if missing, validates
/// if already present.
async fn provision_stream(
    jetstream: &async_nats::jetstream::Context,
    config: &NatsTransportConfig,
) -> Result<(), JetStreamError> {
    let subjects = vec![
        format!("{}.*.control.>", config.subject_prefix),
        format!("{}.*.telemetry.>", config.subject_prefix),
    ];

    info!(
        stream = %config.jetstream_stream,
        subjects = ?subjects,
        "NATS: Provisioning JetStream stream"
    );

    let stream_config = async_nats::jetstream::stream::Config {
        name: config.jetstream_stream.clone(),
        subjects,
        retention: async_nats::jetstream::stream::RetentionPolicy::Interest,
        max_age: Duration::from_secs(config.dedup_window_seconds * 2),
        storage: async_nats::jetstream::stream::StorageType::File,
        duplicate_window: Duration::from_secs(config.dedup_window_seconds),
        ..Default::default()
    };

    jetstream
        .get_or_create_stream(stream_config)
        .await
        .map_err(|e: async_nats::jetstream::context::CreateStreamError| JetStreamError::StreamProvisionFailed {
            stream: config.jetstream_stream.clone(),
            reason: e.to_string(),
        })?;

    info!(
        stream = %config.jetstream_stream,
        "NATS: JetStream stream ready"
    );

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connection_state_display() {
        assert_eq!(ConnectionState::Disconnected.to_string(), "disconnected");
        assert_eq!(ConnectionState::Connected.to_string(), "connected");
        assert_eq!(ConnectionState::Reconnecting.to_string(), "reconnecting");
        assert_eq!(ConnectionState::Failed.to_string(), "failed");
    }

    #[test]
    fn jetstream_error_display() {
        let err = JetStreamError::ConnectionFailed("timeout".into());
        assert!(err.to_string().contains("timeout"));

        let err = JetStreamError::AuthSetupFailed {
            mode: "nkey".into(),
            reason: "bad seed".into(),
        };
        assert!(err.to_string().contains("nkey"));
        assert!(err.to_string().contains("bad seed"));

        let err = JetStreamError::StreamProvisionFailed {
            stream: "FEOS".into(),
            reason: "permission denied".into(),
        };
        assert!(err.to_string().contains("FEOS"));
    }

    #[test]
    fn config_invalid_error() {
        let err = JetStreamError::ConfigInvalid("no servers".into());
        assert!(err.to_string().contains("no servers"));
    }

    #[test]
    fn credentials_read_error_display() {
        let err = JetStreamError::CredentialsReadError {
            path: "/secret/creds".into(),
            reason: "file not found".into(),
        };
        let msg = err.to_string();
        assert!(msg.contains("/secret/creds"));
        assert!(msg.contains("file not found"));
    }
}
