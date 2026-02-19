// SPDX-FileCopyrightText: 2023 SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

//! Attach request `correlation_id` to outgoing telemetry events.
//!
//! When a control request is being processed, the `correlation_id` from the
//! request envelope is propagated through a task-local so that any log or
//! metric events emitted during request handling can include it.
//!
//! Usage:
//! ```ignore
//! correlate::with_correlation("corr-abc", async {
//!     // log and metric publishers inside this future will pick up "corr-abc"
//! }).await;
//! ```
//!
//! Callers that are NOT inside a control request path get an empty correlation
//! id, which serializes validly (empty string in the proto field).

use std::cell::RefCell;

tokio::task_local! {
    static CORRELATION_ID: String;
}

/// Execute the given future with a correlation ID attached to the task-local
/// context. Telemetry publishers can retrieve it via [`current_correlation_id`].
pub async fn with_correlation<F: std::future::Future>(correlation_id: String, f: F) -> F::Output {
    CORRELATION_ID.scope(correlation_id, f).await
}

/// Retrieve the current correlation ID, or an empty string if none is set.
///
/// This is safe to call from any async context — it returns `""` when there
/// is no active control request correlation.
pub fn current_correlation_id() -> String {
    CORRELATION_ID
        .try_with(|id| id.clone())
        .unwrap_or_default()
}

/// A standalone correlation context holder for non-task-local usage.
///
/// This is useful for enriching telemetry events where the caller explicitly
/// knows the correlation ID (e.g. from a parsed request envelope) but isn't
/// necessarily inside a `with_correlation` scope.
#[derive(Debug, Clone, Default)]
pub struct CorrelationContext {
    correlation_id: String,
}

impl CorrelationContext {
    /// Create a new context with the given correlation ID.
    pub fn new(correlation_id: impl Into<String>) -> Self {
        Self {
            correlation_id: correlation_id.into(),
        }
    }

    /// Create an empty (no-correlation) context.
    pub fn none() -> Self {
        Self::default()
    }

    /// Get the correlation ID (may be empty).
    pub fn correlation_id(&self) -> &str {
        &self.correlation_id
    }

    /// Returns true if a correlation ID is present (non-empty).
    pub fn has_correlation(&self) -> bool {
        !self.correlation_id.is_empty()
    }
}

// Thread-local correlation context for synchronous code paths.
// This is a fallback for code that needs correlation enrichment but cannot
// use the async task-local (e.g. tracing layer callbacks).
thread_local! {
    static THREAD_CORRELATION: RefCell<String> = RefCell::new(String::new());
}

/// Set the thread-local correlation ID. Typically called at the start of
/// request processing on the current thread.
pub fn set_thread_correlation(id: &str) {
    THREAD_CORRELATION.with(|c| {
        *c.borrow_mut() = id.to_string();
    });
}

/// Clear the thread-local correlation ID. Called after request processing.
pub fn clear_thread_correlation() {
    THREAD_CORRELATION.with(|c| {
        c.borrow_mut().clear();
    });
}

/// Get the thread-local correlation ID, or empty string if unset.
pub fn thread_correlation_id() -> String {
    THREAD_CORRELATION.with(|c| c.borrow().clone())
}

/// Get the best available correlation ID: task-local first, then thread-local.
pub fn best_correlation_id() -> String {
    let task_local = current_correlation_id();
    if !task_local.is_empty() {
        task_local
    } else {
        thread_correlation_id()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn correlation_id_is_available_inside_scope() {
        let result = with_correlation("test-corr-123".to_string(), async {
            current_correlation_id()
        })
        .await;
        assert_eq!(result, "test-corr-123");
    }

    #[tokio::test]
    async fn correlation_id_is_empty_outside_scope() {
        let result = current_correlation_id();
        assert_eq!(result, "");
    }

    #[tokio::test]
    async fn nested_correlation_scopes() {
        let result = with_correlation("outer".to_string(), async {
            let outer = current_correlation_id();
            let inner = with_correlation("inner".to_string(), async {
                current_correlation_id()
            })
            .await;
            let after_inner = current_correlation_id();
            (outer, inner, after_inner)
        })
        .await;
        assert_eq!(result.0, "outer");
        assert_eq!(result.1, "inner");
        assert_eq!(result.2, "outer");
    }

    #[test]
    fn correlation_context_basic() {
        let ctx = CorrelationContext::new("corr-abc");
        assert_eq!(ctx.correlation_id(), "corr-abc");
        assert!(ctx.has_correlation());

        let empty = CorrelationContext::none();
        assert_eq!(empty.correlation_id(), "");
        assert!(!empty.has_correlation());
    }

    #[test]
    fn correlation_context_default_is_empty() {
        let ctx = CorrelationContext::default();
        assert!(!ctx.has_correlation());
    }

    #[test]
    fn thread_local_correlation() {
        set_thread_correlation("thread-corr-1");
        assert_eq!(thread_correlation_id(), "thread-corr-1");

        clear_thread_correlation();
        assert_eq!(thread_correlation_id(), "");
    }

    #[tokio::test]
    async fn best_correlation_prefers_task_local() {
        set_thread_correlation("thread-val");
        let result = with_correlation("task-val".to_string(), async {
            best_correlation_id()
        })
        .await;
        assert_eq!(result, "task-val");
        clear_thread_correlation();
    }

    #[tokio::test]
    async fn best_correlation_falls_back_to_thread_local() {
        set_thread_correlation("fallback-val");
        let result = best_correlation_id();
        assert_eq!(result, "fallback-val");
        clear_thread_correlation();
    }

    #[tokio::test]
    async fn best_correlation_returns_empty_when_none() {
        clear_thread_correlation();
        let result = best_correlation_id();
        assert_eq!(result, "");
    }
}
