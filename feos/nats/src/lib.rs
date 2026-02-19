// SPDX-FileCopyrightText: 2023 SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

//! NATS transport adapter for FeOS gRPC services.
//!
//! This crate provides an optional NATS-based transport that runs alongside
//! the existing gRPC server. When enabled, it subscribes to NATS subjects,
//! decodes control envelopes, and dispatches requests to existing in-process
//! gRPC service handlers.
//!
//! ## Reliability model (WP06)
//!
//! - **Dedup cache**: transport-level duplicate suppression keyed by `request_id`
//!   with bounded TTL (default 120s, 10K entries).
//! - **Endpoint idempotency**: mutating operations are classified and can hook
//!   application-level idempotency guards.
//! - **Disk spool**: when JetStream is unavailable, outbound messages are
//!   persisted to a local spool file with bounded size (default 64 MiB).
//! - **Replay worker**: on reconnect, spooled records are replayed to JetStream
//!   with exponential backoff and checkpoint-based resumption.
//!
//! ## Telemetry transport (WP07)
//!
//! - **Log publisher**: publishes structured log events to
//!   `feos.<node_id>.telemetry.logs` as `LogTransportEvent` protobuf.
//! - **Metric publisher**: publishes metric samples to
//!   `feos.<node_id>.telemetry.metrics` as `MetricTransportEvent` protobuf.
//! - **Correlation**: log/metric events automatically include `correlation_id`
//!   when emitted during control request processing.
//! - **Reliability fallback**: telemetry publish uses the same spool/replay
//!   pipeline as control events for outage resilience.

pub mod config;
pub mod control;
pub mod reliability;
pub mod subjects;
pub mod telemetry;

use config::NatsTransportConfig;
use control::dedup::DedupConfig;
use control::dispatch::{ControlDispatcher, RegistryDispatcher};
use control::ingress::{ControlIngress, IngressConfig};
use reliability::jetstream::{ConnectionState, JetStreamManager, ReliablePublisher};
use reliability::replay::{ReplayPublisher, ReplayWorker};
use reliability::spool::SpoolConfig;
use std::sync::Arc;
use std::time::Duration;
use subjects::SubjectBuilder;
use telemetry::logs::LogPublisher;
use telemetry::metrics::MetricPublisher;
use tracing::{error, info, warn};

/// Maximum payload size (bytes) accepted in a control request envelope.
///
/// Payloads exceeding this limit are rejected at the ingress layer with an
/// explicit `PAYLOAD_TOO_LARGE` error before dispatch. This prevents
/// oversized messages from consuming excessive memory during decode.
///
/// Default: 4 MiB (4_194_304 bytes). This aligns with typical NATS
/// max_payload defaults and is well above the largest unary proto messages.
pub const MAX_CONTROL_PAYLOAD_BYTES: usize = 4 * 1024 * 1024;

/// The initialized NATS transport adapter.
///
/// Holds all runtime state needed for the NATS transport: connection manager,
/// subject builder, config, the background ingress task handle, and the
/// reliability layer (reliable publisher + replay worker).
///
/// ## Lifecycle
///
/// 1. [`NatsAdapter::try_init`] — connect and prepare reliability layer
/// 2. [`NatsAdapter::start_ingress`] — subscribe to control subjects
/// 3. [`NatsAdapter::start_replay_watcher`] — monitor connectivity for spool replay
/// 4. [`NatsAdapter::shutdown`] — graceful teardown (abort tasks, flush)
pub struct NatsAdapter {
    /// The JetStream connection manager.
    manager: JetStreamManager,
    /// Subject builder derived from config.
    subject_builder: SubjectBuilder,
    /// Handle to the background ingress task (if running).
    ingress_handle: Option<tokio::task::JoinHandle<()>>,
    /// Handle to the background replay watcher task.
    replay_handle: Option<tokio::task::JoinHandle<()>>,
    /// Reliable publisher (routes to JetStream or spool).
    reliable_publisher: Option<Arc<ReliablePublisher>>,
    /// Log publisher (if reliable publisher is available).
    log_publisher: Option<LogPublisher>,
    /// Metric publisher (if reliable publisher is available).
    metric_publisher: Option<MetricPublisher>,
}

impl NatsAdapter {
    /// Initialize the NATS adapter from config.
    ///
    /// This connects to NATS, provisions JetStream streams, and prepares
    /// the subject builder and reliability layer. Returns `None` if NATS
    /// is disabled or if initialization fails (failure is logged but does
    /// not crash startup).
    pub async fn try_init(config: NatsTransportConfig) -> Option<Self> {
        if !config.enabled {
            info!("NATS: Transport disabled by configuration");
            return None;
        }

        // Validate config upfront
        let errors = config.validate();
        if !errors.is_empty() {
            for e in &errors {
                error!("NATS config validation error: {e}");
            }
            error!("NATS: Transport not started due to configuration errors");
            return None;
        }

        let subject_builder =
            SubjectBuilder::new(config.subject_prefix.clone(), config.node_id.clone());

        let spool_config = SpoolConfig::new(
            config.spool_path.clone(),
            config.spool_max_bytes,
        );

        match JetStreamManager::connect(config).await {
            Ok(manager) => {
                // Initialize reliable publisher
                let reliable_publisher = match ReliablePublisher::new(
                    manager.jetstream().clone(),
                    manager.state_watch(),
                    spool_config,
                ) {
                    Ok(rp) => Some(Arc::new(rp)),
                    Err(e) => {
                        warn!("NATS: Failed to initialize reliable publisher: {e}");
                        None
                    }
                };

                // Pre-create telemetry publishers
                let log_pub = reliable_publisher.as_ref().map(|rp| {
                    LogPublisher::new(subject_builder.clone(), Arc::clone(rp))
                });
                let metric_pub = reliable_publisher.as_ref().map(|rp| {
                    MetricPublisher::new(subject_builder.clone(), Arc::clone(rp))
                });

                info!(
                    node_id = %subject_builder.node_id(),
                    log_publisher = log_pub.is_some(),
                    metric_publisher = metric_pub.is_some(),
                    "NATS: Transport adapter initialized successfully"
                );
                Some(Self {
                    manager,
                    subject_builder,
                    ingress_handle: None,
                    replay_handle: None,
                    reliable_publisher,
                    log_publisher: log_pub,
                    metric_publisher: metric_pub,
                })
            }
            Err(e) => {
                error!("NATS: Transport initialization failed: {e}");
                error!("NATS: gRPC server will continue without NATS transport");
                None
            }
        }
    }

    /// Start the control ingress pipeline with the given dispatcher.
    ///
    /// This subscribes to the node's control wildcard subject and spawns
    /// a background task that processes incoming control requests.
    /// The dispatcher is responsible for routing requests to the appropriate
    /// service handlers (provided in WP05).
    pub fn start_ingress(&mut self, dispatcher: Arc<dyn ControlDispatcher>) {
        let client = self.manager.client().clone();
        let subject_builder = self.subject_builder.clone();
        let default_timeout_ms = self.manager.config().request_timeout_ms;
        let dedup_window_secs = self.manager.config().dedup_window_seconds;

        let ingress = ControlIngress::new(
            client,
            subject_builder,
            dispatcher,
            IngressConfig {
                default_timeout_ms,
                dedup: DedupConfig {
                    ttl: Duration::from_secs(dedup_window_secs),
                    ..DedupConfig::default()
                },
                ..IngressConfig::default()
            },
        );

        let handle = tokio::spawn(async move {
            ingress.run().await;
        });

        info!("NATS: Control ingress pipeline started");
        self.ingress_handle = Some(handle);
    }

    /// Start the control ingress pipeline with an empty registry dispatcher.
    ///
    /// Convenience method that creates a [`RegistryDispatcher`] with no
    /// handlers registered. All requests will return "unknown method" errors.
    /// Used for testing and as a placeholder until WP05 registers handlers.
    pub fn start_ingress_default(&mut self) {
        self.start_ingress(Arc::new(RegistryDispatcher::new()));
    }

    /// Start the replay watcher that monitors connectivity and triggers
    /// spool replay on reconnection.
    pub fn start_replay_watcher(&mut self) {
        let spool_config = SpoolConfig::new(
            self.manager.config().spool_path.clone(),
            self.manager.config().spool_max_bytes,
        );
        let mut state_rx = self.manager.state_watch();
        let jetstream = self.manager.jetstream().clone();

        let handle = tokio::spawn(async move {
            let mut was_connected = matches!(*state_rx.borrow(), ConnectionState::Connected);

            loop {
                // Wait for state change
                if state_rx.changed().await.is_err() {
                    info!("NATS Replay: State watcher channel closed, exiting");
                    break;
                }

                let new_state = *state_rx.borrow();
                let now_connected = matches!(new_state, ConnectionState::Connected);

                info!(
                    state = %new_state,
                    was_connected = was_connected,
                    now_connected = now_connected,
                    "NATS Replay: State transition observed"
                );

                // Trigger replay when transitioning TO connected from non-connected
                if now_connected && !was_connected {
                    info!("NATS Replay: Connectivity restored, checking spool");

                    let replay_worker =
                        ReplayWorker::with_defaults(spool_config.clone());

                    let js = jetstream.clone();
                    let publisher = JetStreamReplayPublisher { jetstream: js };

                    let (_cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);

                    match replay_worker.run(&publisher, cancel_rx).await {
                        Ok(result) => {
                            info!(
                                records_replayed = result.records_replayed,
                                records_failed = result.records_failed,
                                fully_drained = result.fully_drained,
                                "NATS Replay: Completed"
                            );
                        }
                        Err(e) => {
                            warn!(
                                error = %e,
                                "NATS Replay: Failed or interrupted"
                            );
                        }
                    }
                }

                was_connected = now_connected;
            }
        });

        info!("NATS: Replay watcher started");
        self.replay_handle = Some(handle);
    }

    /// Get the JetStream manager.
    pub fn manager(&self) -> &JetStreamManager {
        &self.manager
    }

    /// Get the subject builder.
    pub fn subject_builder(&self) -> &SubjectBuilder {
        &self.subject_builder
    }

    /// Get the underlying NATS client.
    pub fn client(&self) -> &async_nats::Client {
        self.manager.client()
    }

    /// Get the JetStream context.
    pub fn jetstream(&self) -> &async_nats::jetstream::Context {
        self.manager.jetstream()
    }

    /// Get the reliable publisher (if initialized).
    pub fn reliable_publisher(&self) -> Option<&Arc<ReliablePublisher>> {
        self.reliable_publisher.as_ref()
    }

    /// Get the log publisher (if initialized).
    ///
    /// Returns `None` if the reliable publisher was not initialized
    /// (e.g. due to spool creation failure).
    pub fn log_publisher(&self) -> Option<&LogPublisher> {
        self.log_publisher.as_ref()
    }

    /// Get the metric publisher (if initialized).
    ///
    /// Returns `None` if the reliable publisher was not initialized.
    pub fn metric_publisher(&self) -> Option<&MetricPublisher> {
        self.metric_publisher.as_ref()
    }

    /// Gracefully shut down the NATS adapter.
    ///
    /// Aborts background tasks (ingress loop, replay watcher) and logs
    /// shutdown completion. This should be called during FeOS runtime
    /// teardown to ensure no orphaned tasks or dangling async loops remain.
    ///
    /// Outstanding spool records are preserved on disk for replay on
    /// next startup — no data is lost during shutdown.
    pub async fn shutdown(mut self) {
        info!("NATS: Shutting down transport adapter");

        // Abort the ingress task
        if let Some(handle) = self.ingress_handle.take() {
            handle.abort();
            match handle.await {
                Ok(()) => info!("NATS: Ingress task completed normally"),
                Err(e) if e.is_cancelled() => {
                    info!("NATS: Ingress task cancelled during shutdown")
                }
                Err(e) => warn!("NATS: Ingress task exited with error: {e}"),
            }
        }

        // Abort the replay watcher task
        if let Some(handle) = self.replay_handle.take() {
            handle.abort();
            match handle.await {
                Ok(()) => info!("NATS: Replay watcher completed normally"),
                Err(e) if e.is_cancelled() => {
                    info!("NATS: Replay watcher cancelled during shutdown")
                }
                Err(e) => warn!("NATS: Replay watcher exited with error: {e}"),
            }
        }

        // Drop publishers to stop any pending publish attempts
        drop(self.log_publisher.take());
        drop(self.metric_publisher.take());
        drop(self.reliable_publisher.take());

        info!(
            node_id = %self.subject_builder.node_id(),
            "NATS: Transport adapter shutdown complete"
        );
    }
}

/// JetStream-backed replay publisher for use with the replay worker.
struct JetStreamReplayPublisher {
    jetstream: async_nats::jetstream::Context,
}

impl ReplayPublisher for JetStreamReplayPublisher {
    fn publish<'a>(
        &'a self,
        record: &'a reliability::spool::SpoolRecord,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async move {
            let ack: async_nats::jetstream::context::PublishAckFuture = if let Some(ref msg_id) = record.nats_msg_id {
                let publish = async_nats::jetstream::context::Publish::build()
                    .payload(record.payload.clone().into())
                    .message_id(msg_id.as_str());
                self.jetstream
                    .send_publish(record.subject.clone(), publish)
                    .await
                    .map_err(|e: async_nats::jetstream::context::PublishError| format!("JetStream publish failed: {e}"))?
            } else {
                self.jetstream
                    .publish(record.subject.clone(), record.payload.clone().into())
                    .await
                    .map_err(|e: async_nats::jetstream::context::PublishError| format!("JetStream publish failed: {e}"))?
            };

            ack.await
                .map_err(|e: async_nats::jetstream::context::PublishError| format!("JetStream ack failed: {e}"))?;

            Ok(())
        })
    }
}
