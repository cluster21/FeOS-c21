use crate::console_layer::LogEntry;
use std::collections::VecDeque;
use tokio::sync::{broadcast, mpsc, oneshot};

/// Handle for subscribing to the log stream. Used by gRPC streaming consumers.
///
/// `LogHandle` is `Clone` — each clone shares the same underlying actor connection.
#[derive(Clone)]
pub struct LogHandle {
    pub(crate) history_requester: mpsc::Sender<oneshot::Sender<VecDeque<LogEntry>>>,
    pub(crate) broadcast_sender: broadcast::Sender<LogEntry>,
}

/// A reader that streams log entries — first draining the history snapshot,
/// then following the live broadcast.
pub struct LogReader {
    history_snapshot: VecDeque<LogEntry>,
    receiver: broadcast::Receiver<LogEntry>,
}

impl LogHandle {
    /// Create a new reader that starts with a snapshot of the history buffer
    /// and then follows the live log stream.
    pub async fn new_reader(&self) -> Result<LogReader, &'static str> {
        let (resp_tx, resp_rx) = oneshot::channel();
        if self.history_requester.send(resp_tx).await.is_err() {
            return Err("Console actor has shut down");
        }

        let history_snapshot = match resp_rx.await {
            Ok(history) => history,
            Err(_) => return Err("Failed to receive history from console actor"),
        };

        let receiver = self.broadcast_sender.subscribe();

        Ok(LogReader {
            history_snapshot,
            receiver,
        })
    }
}

impl LogReader {
    /// Get the next log entry. Drains the history snapshot first, then follows
    /// the live broadcast stream. Returns `None` when the stream is closed.
    pub async fn next(&mut self) -> Option<LogEntry> {
        // First drain historical entries
        if let Some(entry) = self.history_snapshot.pop_front() {
            return Some(entry);
        }

        // Then follow the live broadcast
        loop {
            match self.receiver.recv().await {
                Ok(entry) => return Some(entry),
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    eprintln!("[TELEMETRY] Log reader lagged, missed {n} messages. Continuing.");
                    // Continue to receive next available message
                    continue;
                }
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    }
}
