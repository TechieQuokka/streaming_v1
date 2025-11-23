//! Queue-related types and structures
//!
//! This module defines the queued client structure, queue events,
//! and position tracking for the priority queue system.

use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

use super::client::{ClientId, PriorityTier};
use crate::protocol::messages::ServerMessage;

/// A client waiting in the priority queue
///
/// Implements `Ord` and `PartialOrd` for use in `BinaryHeap`.
/// Higher priority scores are dequeued first.
#[derive(Debug, Clone)]
pub struct QueuedClient {
    /// Unique client identifier
    pub id: ClientId,

    /// Client's priority tier
    pub priority_tier: PriorityTier,

    /// Timestamp when client joined the queue
    pub queued_at: Instant,

    /// Current priority score (base priority + wait-time bonus)
    ///
    /// This is recalculated periodically to implement the wait-time bonus mechanism.
    pub priority_score: f64,

    /// Channel for sending messages to the client
    pub sender: mpsc::Sender<ServerMessage>,
}

impl QueuedClient {
    /// Create a new queued client with initial priority score
    pub fn new(
        id: ClientId,
        priority_tier: PriorityTier,
        sender: mpsc::Sender<ServerMessage>,
    ) -> Self {
        let queued_at = Instant::now();
        let priority_score = Self::calculate_score(priority_tier, queued_at, queued_at);

        Self {
            id,
            priority_tier,
            queued_at,
            priority_score,
            sender,
        }
    }

    /// Calculate priority score based on tier and wait time
    ///
    /// Formula: base_priority + wait_time_seconds
    /// - VIP: 1000.0 + wait_time
    /// - High: 500.0 + wait_time
    /// - Normal: 100.0 + wait_time
    /// - Low: 10.0 + wait_time
    ///
    /// This ensures:
    /// 1. VIP clients are always prioritized initially
    /// 2. Lower-priority clients gradually increase in priority
    /// 3. No starvation: eventually, any client will reach the front
    pub fn calculate_score(priority_tier: PriorityTier, queued_at: Instant, now: Instant) -> f64 {
        let base_priority = priority_tier.base_score();
        let wait_time_secs = now.duration_since(queued_at).as_secs_f64();
        base_priority + wait_time_secs
    }

    /// Update the priority score based on current time
    pub fn update_score(&mut self, now: Instant) {
        self.priority_score = Self::calculate_score(self.priority_tier, self.queued_at, now);
    }

    /// Send a message to this queued client
    pub async fn send(&self, message: ServerMessage) -> Result<(), mpsc::error::SendError<ServerMessage>> {
        self.sender.send(message).await
    }
}

// Implement Ord for BinaryHeap (max-heap behavior)
impl Ord for QueuedClient {
    fn cmp(&self, other: &Self) -> Ordering {
        // Compare priority scores (higher score = higher priority)
        let score_cmp = self.priority_score
            .partial_cmp(&other.priority_score)
            .unwrap_or(Ordering::Equal);

        // If scores are equal, use FIFO (earlier queued_at = higher priority)
        if score_cmp == Ordering::Equal {
            // Note: reversed because earlier time should have higher priority
            other.queued_at.cmp(&self.queued_at)
        } else {
            score_cmp
        }
    }
}

impl PartialOrd for QueuedClient {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Eq for QueuedClient {}

impl PartialEq for QueuedClient {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

/// Queue position information for a client
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueuePosition {
    /// Position in queue (1-indexed)
    pub position: usize,

    /// Estimated time to wait
    pub eta: Duration,
}

impl QueuePosition {
    /// Create a new queue position
    pub fn new(position: usize, eta: Duration) -> Self {
        Self { position, eta }
    }

    /// Get ETA in seconds
    pub fn eta_seconds(&self) -> u64 {
        self.eta.as_secs()
    }
}

/// Events emitted by the queue manager
///
/// These events are broadcast to interested components (e.g., metrics collector).
#[derive(Debug, Clone)]
pub enum QueueEvent {
    /// Client was added to the queue
    ClientQueued {
        id: ClientId,
        position: usize,
    },

    /// Client's position was updated
    PositionUpdate {
        id: ClientId,
        position: usize,
        eta_seconds: u64,
    },

    /// Client was promoted from queue to streaming
    ClientPromoted {
        id: ClientId,
    },

    /// Client cancelled their queue request
    ClientCancelled {
        id: ClientId,
    },

    /// Client was removed from queue (timeout or error)
    ClientRemoved {
        id: ClientId,
        reason: String,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::mpsc;
    use uuid::Uuid;

    #[test]
    fn test_queued_client_ordering() {
        let (tx1, _rx1) = mpsc::channel(32);
        let (tx2, _rx2) = mpsc::channel(32);

        let mut client1 = QueuedClient::new(Uuid::new_v4(), PriorityTier::Normal, tx1);
        let mut client2 = QueuedClient::new(Uuid::new_v4(), PriorityTier::VIP, tx2);

        // VIP should have higher priority
        assert!(client2 > client1);

        // After enough wait time, Normal should overtake VIP
        let future_time = Instant::now() + Duration::from_secs(1000);
        client1.update_score(future_time);

        // Normal client with 1000 seconds wait time (100 + 1000 = 1100)
        // should beat VIP with no wait time (1000 + 0 = 1000)
        assert!(client1 > client2);
    }

    #[test]
    fn test_priority_score_calculation() {
        let now = Instant::now();
        let queued_at = now - Duration::from_secs(60);

        let score = QueuedClient::calculate_score(PriorityTier::Normal, queued_at, now);

        // Normal base (100) + 60 seconds = 160
        assert!((score - 160.0).abs() < 0.1);
    }

    #[test]
    fn test_fifo_tiebreaker() {
        let (tx1, _rx1) = mpsc::channel(32);
        let (tx2, _rx2) = mpsc::channel(32);

        // Create two clients with same priority at different times
        let client1 = QueuedClient::new(Uuid::new_v4(), PriorityTier::Normal, tx1);
        std::thread::sleep(Duration::from_millis(10));
        let client2 = QueuedClient::new(Uuid::new_v4(), PriorityTier::Normal, tx2);

        // Earlier client should have higher priority (FIFO)
        assert!(client1 > client2);
    }

    #[test]
    fn test_binary_heap_ordering() {
        use std::collections::BinaryHeap;

        let (tx1, _rx1) = mpsc::channel(32);
        let (tx2, _rx2) = mpsc::channel(32);
        let (tx3, _rx3) = mpsc::channel(32);

        let mut heap = BinaryHeap::new();

        let low = QueuedClient::new(Uuid::new_v4(), PriorityTier::Low, tx1);
        let normal = QueuedClient::new(Uuid::new_v4(), PriorityTier::Normal, tx2);
        let vip = QueuedClient::new(Uuid::new_v4(), PriorityTier::VIP, tx3);

        heap.push(low);
        heap.push(normal);
        heap.push(vip);

        // Should pop in order: VIP, Normal, Low
        assert_eq!(heap.pop().unwrap().priority_tier, PriorityTier::VIP);
        assert_eq!(heap.pop().unwrap().priority_tier, PriorityTier::Normal);
        assert_eq!(heap.pop().unwrap().priority_tier, PriorityTier::Low);
    }
}
