// SPDX-FileCopyrightText: 2023 SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

//! Publish `LogTransportEvent` messages to NATS telemetry subjects.
//!
//! The [`LogPublisher`] transforms structured log data into protobuf
//! `LogTransportEvent` messages and publishes them to the node's
//! telemetry logs subject (`feos.<node_id>.telemetry.logs`).
//!
//! Correlation enrichment is applied automatically via the correlation
//! context module when a control request is being processed.
//!
//! When NATS is unavailable, log events are routed through the
//! [`ReliablePublisher`] which spools them to disk for later replay.

use crate::reliability::jetstream::ReliablePublisher;
use crate::subjects::SubjectBuilder;
use crate::telemetry::correlate;
use feos_proto::nats_observability::LogTransportEvent;
use prost::Message;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::warn;

/// Publisher for structured log events over NATS.
///
/// Each log event is transformed into a `LogTransportEvent` protobuf message
/// and published to the node's telemetry logs subject. The publisher uses
/// the [`ReliablePublisher`] for connectivity-aware routing (JetStream when
/// connected, local spool when disconnected).
#[derive(Clone)]
pub struct LogPublisher {
    /// Subject builder for deriving the target NATS subject.
    subject_builder: SubjectBuilder,
    /// Connectivity-aware publisher (JetStream or spool fallback).
    reliable_publisher: Arc<ReliablePublisher>,
    /// Node ID for populating the `node_id` field.
    node_id: String,
}

impl LogPublisher {
    /// Create a new log publisher.
    pub fn new(
        subject_builder: SubjectBuilder,
        reliable_publisher: Arc<ReliablePublisher>,
    ) -> Self {
        let node_id = subject_builder.node_id().to_string();
        Self {
            subject_builder,
            reliable_publisher,
            node_id,
        }
    }

    /// Publish a log event.
    ///
    /// Builds a `LogTransportEvent` from the provided fields, attaches
    /// correlation context if available, serializes to protobuf, and
    /// publishes to the telemetry logs subject.
    ///
    /// Returns `Ok(())` on success or an error string on failure.
    /// Failures are typically spool overflow during prolonged outages.
    pub async fn publish(
        &self,
        level: &str,
        target: &str,
        message: &str,
        attributes: HashMap<String, String>,
    ) -> Result<(), String> {
        let event = self.build_event(level, target, message, attributes);
        self.publish_event(&event).await
    }

    /// Publish a log event with an explicit correlation ID.
    ///
    /// Use this when the caller already knows the correlation ID and is
    /// not inside a `with_correlation` scope.
    pub async fn publish_correlated(
        &self,
        level: &str,
        target: &str,
        message: &str,
        correlation_id: &str,
        attributes: HashMap<String, String>,
    ) -> Result<(), String> {
        let mut event = self.build_event(level, target, message, attributes);
        event.correlation_id = correlation_id.to_string();
        self.publish_event(&event).await
    }

    /// Build a `LogTransportEvent` from provided fields.
    ///
    /// Automatically populates:
    /// - `event_id`: unique UUID
    /// - `timestamp`: current system time
    /// - `node_id`: from config
    /// - `correlation_id`: from task-local/thread-local context
    fn build_event(
        &self,
        level: &str,
        target: &str,
        message: &str,
        attributes: HashMap<String, String>,
    ) -> LogTransportEvent {
        LogTransportEvent {
            event_id: uuid::Uuid::new_v4().to_string(),
            timestamp: Some(now_timestamp()),
            node_id: self.node_id.clone(),
            level: level.to_string(),
            target: target.to_string(),
            message: message.to_string(),
            correlation_id: correlate::best_correlation_id(),
            attributes,
        }
    }

    /// Serialize and publish a pre-built event.
    async fn publish_event(&self, event: &LogTransportEvent) -> Result<(), String> {
        let subject = self.subject_builder.telemetry_logs_subject();
        let payload = event.encode_to_vec();

        // Use event_id as the NATS message ID for JetStream dedup
        let msg_id = Some(event.event_id.clone());

        self.reliable_publisher
            .publish(&subject, payload, msg_id)
            .await
            .map_err(|e| {
                warn!(
                    error = %e,
                    event_id = %event.event_id,
                    "LogPublisher: Failed to publish log event"
                );
                e.to_string()
            })
    }

    /// Get the subject this publisher writes to.
    pub fn subject(&self) -> String {
        self.subject_builder.telemetry_logs_subject()
    }

    /// Get the node ID.
    pub fn node_id(&self) -> &str {
        &self.node_id
    }
}

/// Build a `LogTransportEvent` from individual fields (standalone utility).
///
/// This is useful for tests and integration code that needs to construct
/// events without a full publisher instance.
pub fn build_log_event(
    node_id: &str,
    level: &str,
    target: &str,
    message: &str,
    correlation_id: &str,
    attributes: HashMap<String, String>,
) -> LogTransportEvent {
    LogTransportEvent {
        event_id: uuid::Uuid::new_v4().to_string(),
        timestamp: Some(now_timestamp()),
        node_id: node_id.to_string(),
        level: level.to_string(),
        target: target.to_string(),
        message: message.to_string(),
        correlation_id: correlation_id.to_string(),
        attributes,
    }
}

fn now_timestamp() -> prost_types::Timestamp {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    prost_types::Timestamp {
        seconds: now.as_secs() as i64,
        nanos: now.subsec_nanos() as i32,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_log_event_populates_required_fields() {
        let event = build_log_event(
            "node-a",
            "INFO",
            "feos::nats::control",
            "Request dispatched",
            "",
            HashMap::new(),
        );

        assert!(!event.event_id.is_empty());
        assert!(event.timestamp.is_some());
        assert_eq!(event.node_id, "node-a");
        assert_eq!(event.level, "INFO");
        assert_eq!(event.target, "feos::nats::control");
        assert_eq!(event.message, "Request dispatched");
        assert!(event.correlation_id.is_empty());
    }

    #[test]
    fn build_log_event_with_correlation() {
        let event = build_log_event(
            "node-b",
            "ERROR",
            "feos::vm",
            "VM create failed",
            "corr-xyz",
            HashMap::new(),
        );
        assert_eq!(event.correlation_id, "corr-xyz");
    }

    #[test]
    fn build_log_event_with_attributes() {
        let mut attrs = HashMap::new();
        attrs.insert("service".to_string(), "vm".to_string());
        attrs.insert("method".to_string(), "CreateVm".to_string());

        let event = build_log_event("node-c", "DEBUG", "test", "msg", "", attrs);
        assert_eq!(event.attributes.len(), 2);
        assert_eq!(event.attributes.get("service").unwrap(), "vm");
    }

    #[test]
    fn build_log_event_serializes_to_protobuf() {
        let event = build_log_event(
            "node-a",
            "WARN",
            "feos::nats",
            "Connection lost",
            "corr-1",
            HashMap::new(),
        );

        let bytes = event.encode_to_vec();
        assert!(!bytes.is_empty());

        let decoded = LogTransportEvent::decode(bytes.as_slice()).unwrap();
        assert_eq!(decoded.event_id, event.event_id);
        assert_eq!(decoded.level, "WARN");
        assert_eq!(decoded.message, "Connection lost");
        assert_eq!(decoded.correlation_id, "corr-1");
    }

    #[test]
    fn each_event_gets_unique_id() {
        let e1 = build_log_event("n", "INFO", "t", "m", "", HashMap::new());
        let e2 = build_log_event("n", "INFO", "t", "m", "", HashMap::new());
        assert_ne!(e1.event_id, e2.event_id);
    }
}
