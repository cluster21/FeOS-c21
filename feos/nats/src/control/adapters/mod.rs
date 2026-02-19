// SPDX-FileCopyrightText: 2023 SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

//! Per-service NATS dispatch adapter utilities and method registry.
//!
//! This module provides:
//! - Generic helpers for building unary dispatch adapters
//! - Streaming method rejection helpers
//! - A method registry for completeness verification

pub mod registry;
