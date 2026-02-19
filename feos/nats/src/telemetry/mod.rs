// SPDX-FileCopyrightText: 2023 SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

//! Telemetry publishing over NATS: logs, metrics, and request correlation.
//!
//! ## Modules
//!
//! - [`correlate`] — Task-local and thread-local correlation context propagation.
//! - [`logs`] — Log event publishing to `feos.<node_id>.telemetry.logs`.
//! - [`metrics`] — Metric event publishing to `feos.<node_id>.telemetry.metrics`.

pub mod correlate;
pub mod logs;
pub mod metrics;
