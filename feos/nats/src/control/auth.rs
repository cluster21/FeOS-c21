// SPDX-FileCopyrightText: 2023 SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

//! Authenticated-only access enforcement for NATS control requests.
//! Validates `principal_id` on every inbound `ControlRequestEnvelope`.
//!
//! Implementation deferred to WP04.
