// SPDX-FileCopyrightText: 2023 SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

//! Control plane: subscribe to NATS subjects, authenticate, deduplicate,
//! and dispatch requests to existing gRPC service handlers.

pub mod adapters;
pub mod auth;
pub mod dedup;
pub mod dispatch;
pub mod ingress;
