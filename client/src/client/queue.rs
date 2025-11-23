//! Queue management handler
//!
//! Tracks client's position in the queue and handles queue-related events.

use std::sync::Arc;
use tokio::sync::{mpsc, broadcast, RwLock};

use crate::protocol::{ControlMessage, ServerMessage};
use crate::types::{PriorityTier, ClientEvent, ClientError};

/// Queue status information
#[derive(Debug, Clone)]
pub struct QueueStatus {
    /// Whether client is currently in queue
    pub in_queue: bool,

    /// Current position in queue (1-indexed, None if not in queue)
    pub position: Option<usize>,

    /// Estimated time to stream in seconds
    pub eta_seconds: Option<u64>,
}

impl Default for QueueStatus {
    fn default() -> Self {
        Self {
            in_queue: false,
            position: None,
            eta_seconds: None,
        }
    }
}

/// Queue handler for managing queue state and operations
pub struct QueueHandler {
    /// Current queue status
    status: Arc<RwLock<QueueStatus>>,

    /// Connection message sender
    send_tx: mpsc::Sender<ControlMessage>,

    /// Event bus for UI updates
    event_tx: broadcast::Sender<ClientEvent>,
}

impl QueueHandler {
    /// Create a new queue handler
    pub fn new(
        send_tx: mpsc::Sender<ControlMessage>,
        event_tx: broadcast::Sender<ClientEvent>,
    ) -> Self {
        Self {
            status: Arc::new(RwLock::new(QueueStatus::default())),
            send_tx,
            event_tx,
        }
    }

    /// Start listening for server messages
    pub async fn start(
        self: Arc<Self>,
        mut message_rx: broadcast::Receiver<ServerMessage>,
    ) {
        tracing::info!("Queue handler started");

        loop {
            match message_rx.recv().await {
                Ok(msg) => {
                    if let Err(e) = self.handle_message(&msg).await {
                        tracing::error!("Error handling queue message: {}", e);
                    }
                }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    tracing::warn!("Queue handler lagged by {} messages", n);
                }
                Err(broadcast::error::RecvError::Closed) => {
                    tracing::info!("Queue handler message channel closed");
                    break;
                }
            }
        }
    }

    /// Handle a server message
    async fn handle_message(&self, msg: &ServerMessage) -> Result<(), ClientError> {
        match msg {
            ServerMessage::QueueJoined { position, eta_seconds } => {
                self.handle_queue_joined(*position, *eta_seconds).await;
            }
            ServerMessage::QueueUpdate { position, eta_seconds } => {
                self.handle_queue_update(*position, *eta_seconds).await;
            }
            ServerMessage::QueueCancelled => {
                self.handle_queue_cancelled().await;
            }
            ServerMessage::StreamingReady { session_id } => {
                if let Ok(session_id) = uuid::Uuid::parse_str(session_id) {
                    self.handle_streaming_ready(session_id).await;
                }
            }
            _ => {
                // Ignore other messages
            }
        }

        Ok(())
    }

    /// Join the queue with specified priority
    pub async fn join_queue(&self, priority: PriorityTier) -> Result<(), ClientError> {
        tracing::info!("Joining queue with priority: {:?}", priority);

        // Send join queue message
        self.send_tx.send(ControlMessage::JoinQueue { priority }).await
            .map_err(|_| ClientError::NotConnected)?;

        // Emit event
        let _ = self.event_tx.send(ClientEvent::QueueJoinRequested { priority });

        Ok(())
    }

    /// Cancel queue request
    pub async fn cancel_queue(&self) -> Result<(), ClientError> {
        tracing::info!("Cancelling queue");

        // Send cancel message
        self.send_tx.send(ControlMessage::CancelQueue).await
            .map_err(|_| ClientError::NotConnected)?;

        Ok(())
    }

    /// Get current queue status
    pub async fn get_status(&self) -> QueueStatus {
        self.status.read().await.clone()
    }

    /// Handle queue joined confirmation
    async fn handle_queue_joined(&self, position: usize, eta_seconds: u64) {
        tracing::info!("Joined queue at position {} (ETA: {}s)", position, eta_seconds);

        {
            let mut status = self.status.write().await;
            status.in_queue = true;
            status.position = Some(position);
            status.eta_seconds = Some(eta_seconds);
        }

        // Emit event
        let _ = self.event_tx.send(ClientEvent::QueueJoined {
            position,
            eta_seconds,
        });
    }

    /// Handle queue position update
    async fn handle_queue_update(&self, position: usize, eta_seconds: u64) {
        tracing::debug!("Queue position updated: {} (ETA: {}s)", position, eta_seconds);

        {
            let mut status = self.status.write().await;
            status.position = Some(position);
            status.eta_seconds = Some(eta_seconds);
        }

        // Emit event
        let _ = self.event_tx.send(ClientEvent::QueuePositionUpdated {
            position,
            eta_seconds,
        });
    }

    /// Handle queue cancellation
    async fn handle_queue_cancelled(&self) {
        tracing::info!("Queue request cancelled");

        {
            let mut status = self.status.write().await;
            status.in_queue = false;
            status.position = None;
            status.eta_seconds = None;
        }

        // Emit event
        let _ = self.event_tx.send(ClientEvent::QueueCancelled);
    }

    /// Handle streaming ready (promoted from queue)
    async fn handle_streaming_ready(&self, session_id: uuid::Uuid) {
        tracing::info!("Streaming ready! Session ID: {}", session_id);

        {
            let mut status = self.status.write().await;
            status.in_queue = false;
            status.position = None;
            status.eta_seconds = None;
        }

        // Emit event
        let _ = self.event_tx.send(ClientEvent::QueuePromoted { session_id });
        let _ = self.event_tx.send(ClientEvent::StreamingReady { session_id });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_queue_status_default() {
        let status = QueueStatus::default();
        assert!(!status.in_queue);
        assert!(status.position.is_none());
        assert!(status.eta_seconds.is_none());
    }

    #[tokio::test]
    async fn test_queue_handler_creation() {
        let (send_tx, _send_rx) = mpsc::channel(32);
        let (event_tx, _event_rx) = broadcast::channel(128);

        let handler = QueueHandler::new(send_tx, event_tx);
        let status = handler.get_status().await;

        assert!(!status.in_queue);
    }

    #[tokio::test]
    async fn test_queue_join() {
        let (send_tx, mut send_rx) = mpsc::channel(32);
        let (event_tx, mut event_rx) = broadcast::channel(128);

        let handler = QueueHandler::new(send_tx, event_tx);
        handler.join_queue(PriorityTier::High).await.unwrap();

        // Verify message was sent
        match send_rx.recv().await {
            Some(ControlMessage::JoinQueue { priority }) => {
                assert_eq!(priority, PriorityTier::High);
            }
            _ => panic!("Expected JoinQueue message"),
        }

        // Verify event was emitted
        match event_rx.recv().await {
            Ok(ClientEvent::QueueJoinRequested { priority }) => {
                assert_eq!(priority, PriorityTier::High);
            }
            _ => panic!("Expected QueueJoinRequested event"),
        }
    }
}
