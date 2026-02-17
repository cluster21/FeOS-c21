// SPDX-FileCopyrightText: 2023 SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

//! NATS transport adapter for FeOS gRPC services.
//!
//! This crate provides an optional NATS-based transport that runs alongside
//! the existing gRPC server. When enabled, it subscribes to NATS subjects,
//! decodes control envelopes, and dispatches requests to existing in-process
//! gRPC service handlers.

pub mod config;
pub mod control;
pub mod reliability;
pub mod subjects;
pub mod telemetry;

use config::NatsTransportConfig;
use control::dispatch::{ControlDispatcher, RegistryDispatcher};
use control::ingress::{ControlIngress, IngressConfig};
use reliability::jetstream::JetStreamManager;
use std::sync::Arc;
use subjects::SubjectBuilder;
use tracing::{error, info};

/// The initialized NATS transport adapter.
///
/// Holds all runtime state needed for the NATS transport: connection manager,
/// subject builder, config, and the background ingress task handle.
pub struct NatsAdapter {
    /// The JetStream connection manager.
    manager: JetStreamManager,
    /// Subject builder derived from config.
    subject_builder: SubjectBuilder,
    /// Handle to the background ingress task (if running).
    _ingress_handle: Option<tokio::task::JoinHandle<()>>,
}

impl NatsAdapter {
    /// Initialize the NATS adapter from config.
    ///
    /// This connects to NATS, provisions JetStream streams, and prepares
    /// the subject builder. Returns `None` if NATS is disabled or if
    /// initialization fails (failure is logged but does not crash startup).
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

        match JetStreamManager::connect(config).await {
            Ok(manager) => {
                info!(
                    node_id = %subject_builder.node_id(),
                    "NATS: Transport adapter initialized successfully"
                );
                Some(Self {
                    manager,
                    subject_builder,
                    _ingress_handle: None,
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

        let ingress = ControlIngress::new(
            client,
            subject_builder,
            dispatcher,
            IngressConfig {
                default_timeout_ms,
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
}
