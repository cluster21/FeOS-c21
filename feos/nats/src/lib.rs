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

/// The initialized NATS transport adapter.
///
/// Holds all runtime state needed for the NATS transport: connection manager,
/// subject builder, config, the background ingress task handle, and the
/// reliability layer (reliable publisher + replay worker).
pub struct NatsAdapter {
    /// The JetStream connection manager.
    manager: JetStreamManager,
    /// Subject builder derived from config.
    subject_builder: SubjectBuilder,
    /// Handle to the background ingress task (if running).
    _ingress_handle: Option<tokio::task::JoinHandle<()>>,
    /// Handle to the background replay watcher task.
    _replay_handle: Option<tokio::task::JoinHandle<()>>,
    /// Reliable publisher (routes to JetStream or spool).
    reliable_publisher: Option<Arc<ReliablePublisher>>,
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

                info!(
                    node_id = %subject_builder.node_id(),
                    "NATS: Transport adapter initialized successfully"
                );
                Some(Self {
                    manager,
                    subject_builder,
                    _ingress_handle: None,
                    _replay_handle: None,
                    reliable_publisher,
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
            },
        );

        let handle = tokio::spawn(async move {
            ingress.run().await;
        });

        info!("NATS: Control ingress pipeline started");
        self._ingress_handle = Some(handle);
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
        self._replay_handle = Some(handle);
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

    /// Create a log publisher for this adapter.
    ///
    /// Returns `None` if the reliable publisher is not initialized.
    /// The returned publisher routes log events through the reliability
    /// layer (JetStream when connected, spool when disconnected).
    pub fn log_publisher(&self) -> Option<LogPublisher> {
        self.reliable_publisher.as_ref().map(|rp| {
            LogPublisher::new(self.subject_builder.clone(), Arc::clone(rp))
        })
    }

    /// Create a metric publisher for this adapter.
    ///
    /// Returns `None` if the reliable publisher is not initialized.
    /// The returned publisher routes metric events through the reliability
    /// layer (JetStream when connected, spool when disconnected).
    pub fn metric_publisher(&self) -> Option<MetricPublisher> {
        self.reliable_publisher.as_ref().map(|rp| {
            MetricPublisher::new(self.subject_builder.clone(), Arc::clone(rp))
        })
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
            let ack = if let Some(ref msg_id) = record.nats_msg_id {
                let publish = async_nats::jetstream::context::Publish::build()
                    .payload(record.payload.clone().into())
                    .message_id(msg_id.as_str());
                self.jetstream
                    .send_publish(record.subject.clone(), publish)
                    .await
                    .map_err(|e| format!("JetStream publish failed: {e}"))?
            } else {
                self.jetstream
                    .publish(record.subject.clone(), record.payload.clone().into())
                    .await
                    .map_err(|e| format!("JetStream publish failed: {e}"))?
            };

            ack.await
                .map_err(|e| format!("JetStream ack failed: {e}"))?;

            Ok(())
        })
    }
}
