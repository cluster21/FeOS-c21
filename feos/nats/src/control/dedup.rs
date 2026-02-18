// SPDX-FileCopyrightText: 2023 SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

//! Transport-level duplicate suppression keyed by `request_id`.
//! Maintains a bounded in-memory cache of recent request results.
//!
//! Implementation deferred to WP06.
