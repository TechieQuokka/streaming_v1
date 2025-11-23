//! Client-related types and structures
//!
//! This module defines client identifiers, priority tiers, and client handles
//! for managing connected clients.

use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::{mpsc, RwLock};
use uuid::Uuid;

use crate::protocol::messages::ServerMessage;

/// Type alias for client identifiers
pub type ClientId = Uuid;

/// Priority tier for queue management
///
/// Higher numeric values indicate higher priority.
/// The `wait_bonus` mechanism prevents starvation of lower-priority clients.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PriorityTier {
    VIP = 3,
    High = 2,
    Normal = 1,
    Low = 0,
}

impl PriorityTier {
    /// Get the base priority score for this tier
    pub fn base_score(&self) -> f64 {
        match self {
            PriorityTier::VIP => 1000.0,
            PriorityTier::High => 500.0,
            PriorityTier::Normal => 100.0,
            PriorityTier::Low => 10.0,
        }
    }

    /// Parse priority tier from u8
    pub fn from_u8(value: u8) -> Option<Self> {
        match value {
            3 => Some(PriorityTier::VIP),
            2 => Some(PriorityTier::High),
            1 => Some(PriorityTier::Normal),
            0 => Some(PriorityTier::Low),
            _ => None,
        }
    }
}

impl Default for PriorityTier {
    fn default() -> Self {
        PriorityTier::Normal
    }
}

/// Handle for communicating with a connected client
///
/// This structure provides the necessary channels and metadata
/// for server-to-client communication and heartbeat tracking.
pub struct ClientHandle {
    /// Unique client identifier
    pub id: ClientId,

    /// Client's priority tier
    pub priority: PriorityTier,

    /// Channel for sending messages to the client
    ///
    /// Uses bounded channel to apply backpressure and prevent OOM.
    /// Channel size of 32 is sufficient for control messages.
    pub sender: mpsc::Sender<ServerMessage>,

    /// Last heartbeat timestamp
    ///
    /// Protected by RwLock for concurrent access.
    /// The heartbeat monitor reads this value periodically.
    pub heartbeat: Arc<RwLock<Instant>>,
}

impl ClientHandle {
    /// Create a new client handle
    pub fn new(id: ClientId, priority: PriorityTier, sender: mpsc::Sender<ServerMessage>) -> Self {
        Self {
            id,
            priority,
            sender,
            heartbeat: Arc::new(RwLock::new(Instant::now())),
        }
    }

    /// Update the heartbeat timestamp
    pub async fn update_heartbeat(&self) {
        *self.heartbeat.write().await = Instant::now();
    }

    /// Get the last heartbeat timestamp
    pub async fn last_heartbeat(&self) -> Instant {
        *self.heartbeat.read().await
    }

    /// Send a message to the client
    ///
    /// Returns `Err` if the channel is closed (client disconnected).
    pub async fn send(&self, message: ServerMessage) -> Result<(), mpsc::error::SendError<ServerMessage>> {
        self.sender.send(message).await
    }

    /// Check if the client is still connected
    ///
    /// A client is considered disconnected if the sender channel is closed.
    pub fn is_connected(&self) -> bool {
        !self.sender.is_closed()
    }
}

impl std::fmt::Debug for ClientHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientHandle")
            .field("id", &self.id)
            .field("priority", &self.priority)
            .field("is_connected", &self.is_connected())
            .finish()
    }
}

impl Clone for ClientHandle {
    fn clone(&self) -> Self {
        Self {
            id: self.id,
            priority: self.priority,
            sender: self.sender.clone(),
            heartbeat: Arc::clone(&self.heartbeat),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    #[test]
    fn test_priority_tier_ordering() {
        assert!(PriorityTier::VIP as u8 > PriorityTier::High as u8);
        assert!(PriorityTier::High as u8 > PriorityTier::Normal as u8);
        assert!(PriorityTier::Normal as u8 > PriorityTier::Low as u8);
    }

    #[test]
    fn test_priority_base_scores() {
        assert!(PriorityTier::VIP.base_score() > PriorityTier::High.base_score());
        assert!(PriorityTier::High.base_score() > PriorityTier::Normal.base_score());
        assert!(PriorityTier::Normal.base_score() > PriorityTier::Low.base_score());
    }

    #[test]
    fn test_priority_from_u8() {
        assert_eq!(PriorityTier::from_u8(3), Some(PriorityTier::VIP));
        assert_eq!(PriorityTier::from_u8(2), Some(PriorityTier::High));
        assert_eq!(PriorityTier::from_u8(1), Some(PriorityTier::Normal));
        assert_eq!(PriorityTier::from_u8(0), Some(PriorityTier::Low));
        assert_eq!(PriorityTier::from_u8(4), None);
    }

    #[tokio::test]
    async fn test_client_handle_heartbeat() {
        let (tx, _rx) = mpsc::channel(32);
        let handle = ClientHandle::new(Uuid::new_v4(), PriorityTier::Normal, tx);

        let first = handle.last_heartbeat().await;
        tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
        handle.update_heartbeat().await;
        let second = handle.last_heartbeat().await;

        assert!(second > first);
    }

    #[tokio::test]
    async fn test_client_handle_disconnection() {
        let (tx, rx) = mpsc::channel(32);
        let handle = ClientHandle::new(Uuid::new_v4(), PriorityTier::Normal, tx);

        assert!(handle.is_connected());
        drop(rx); // Drop receiver to close the channel
        assert!(!handle.is_connected());
    }
}
