//! Priority Queue Manager
//!
//! This module implements the core queue management system with:
//! - Binary heap-based priority queue with O(log n) operations
//! - Hybrid priority scoring (VIP tier + wait-time bonus)
//! - Background task for broadcasting position updates every 2 seconds
//! - ETA calculation based on average streaming duration
//! - Cancellation and cleanup support

use dashmap::DashMap;
use std::collections::BinaryHeap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, RwLock};

use crate::protocol::messages::ServerMessage;
use crate::types::{
    ClientHandle, ClientId, QueueError, QueueEvent, QueuePosition, QueuedClient, Result,
};

/// Configuration for the queue manager
#[derive(Debug, Clone)]
pub struct QueueConfig {
    /// Maximum number of clients in queue
    pub max_queue_size: usize,

    /// Interval for broadcasting position updates
    pub position_update_interval: Duration,

    /// Default average streaming duration (used until we have real data)
    pub default_avg_duration: Duration,

    /// Maximum number of concurrent streaming slots
    pub max_slots: usize,
}

impl Default for QueueConfig {
    fn default() -> Self {
        Self {
            max_queue_size: 100,
            position_update_interval: Duration::from_secs(2),
            default_avg_duration: Duration::from_secs(300), // 5 minutes
            max_slots: 3,
        }
    }
}

/// Priority-based queue manager
///
/// This is the core component for managing client queuing. It uses:
/// - A `BinaryHeap` for efficient O(log n) priority-based dequeue
/// - A `DashMap` for O(1) lookups and cancellations by client ID
/// - Background task for periodic position broadcasts
///
/// ## Concurrency Strategy
/// - Uses `Arc<RwLock<BinaryHeap>>` for the heap (writes are infrequent)
/// - Uses `DashMap` for client lookups (lock-free concurrent HashMap)
/// - All public methods are thread-safe and can be called from any task
pub struct QueueManager {
    /// Configuration
    config: QueueConfig,

    /// Binary heap for efficient priority-based dequeue
    ///
    /// Protected by RwLock because:
    /// - Reads happen during position calculation
    /// - Writes happen during enqueue/dequeue (less frequent)
    /// - RwLock allows multiple concurrent readers
    heap: Arc<RwLock<BinaryHeap<QueuedClient>>>,

    /// Quick lookup by client ID
    ///
    /// DashMap provides lock-free concurrent access.
    /// This is used for:
    /// - Fast cancellation (O(1) lookup + removal from heap on next iteration)
    /// - Position queries without iterating the heap
    clients: Arc<DashMap<ClientId, QueuedClient>>,

    /// Running average of streaming duration
    ///
    /// Updated using exponential moving average when sessions end.
    /// Used to calculate ETA for queued clients.
    avg_stream_duration: Arc<RwLock<Duration>>,

    /// Sample count for average calculation
    ///
    /// Tracks how many sessions have been used to calculate the average.
    /// Helps determine the reliability of ETA estimates.
    sample_count: Arc<RwLock<usize>>,

    /// Event bus for broadcasting queue events
    ///
    /// Subscribers include:
    /// - Metrics collectors
    /// - Admin dashboards
    /// - Logging systems
    event_bus: broadcast::Sender<QueueEvent>,
}

impl QueueManager {
    /// Create a new queue manager with default configuration
    pub fn new(event_bus: broadcast::Sender<QueueEvent>) -> Self {
        Self::with_config(QueueConfig::default(), event_bus)
    }

    /// Create a new queue manager with custom configuration
    pub fn with_config(config: QueueConfig, event_bus: broadcast::Sender<QueueEvent>) -> Self {
        Self {
            avg_stream_duration: Arc::new(RwLock::new(config.default_avg_duration)),
            config,
            heap: Arc::new(RwLock::new(BinaryHeap::new())),
            clients: Arc::new(DashMap::new()),
            sample_count: Arc::new(RwLock::new(0)),
            event_bus,
        }
    }

    /// Add a client to the queue
    ///
    /// Returns the client's initial queue position and ETA.
    ///
    /// ## Errors
    /// - `QueueError::QueueFull` if queue is at capacity
    /// - `QueueError::AlreadyInQueue` if client is already queued
    pub async fn enqueue(&self, client: ClientHandle) -> Result<QueuePosition> {
        // Check queue capacity
        if self.clients.len() >= self.config.max_queue_size {
            return Err(QueueError::QueueFull(self.config.max_queue_size).into());
        }

        // Check if already in queue
        if self.clients.contains_key(&client.id) {
            return Err(QueueError::AlreadyInQueue(client.id).into());
        }

        // Create queued client
        let queued_client = QueuedClient::new(client.id, client.priority, client.sender);

        // Insert into heap and lookup map
        self.heap.write().await.push(queued_client.clone());
        self.clients.insert(client.id, queued_client);

        // Calculate position
        let position = self.get_position(client.id).await?;

        // Broadcast event
        let _ = self.event_bus.send(QueueEvent::ClientQueued {
            id: client.id,
            position,
        });

        tracing::info!(
            client_id = %client.id,
            priority = ?client.priority,
            position = position,
            "Client joined queue"
        );

        Ok(QueuePosition::new(position, self.estimate_eta(position).await))
    }

    /// Remove and return the highest-priority client
    ///
    /// This uses the binary heap's `pop` operation (O(log n)).
    /// Clients removed from the `clients` map but still in the heap are skipped.
    ///
    /// ## Race Condition Protection
    /// This method validates that the client still exists in the clients map
    /// before returning it, preventing race conditions where a client could be
    /// cancelled between popping from the heap and checking validity.
    pub async fn dequeue(&self) -> Option<QueuedClient> {
        loop {
            let client = {
                let mut heap = self.heap.write().await;
                heap.pop()?
            };

            // Validate client wasn't cancelled during dequeue
            // This prevents race conditions where cancel() could be called
            // between heap.pop() and clients.remove()
            if let Some((_, valid_client)) = self.clients.remove(&client.id) {
                // Client was in the map and is now removed, so it's valid
                let _ = self.event_bus.send(QueueEvent::ClientPromoted { id: valid_client.id });

                tracing::info!(
                    client_id = %valid_client.id,
                    priority = ?valid_client.priority_tier,
                    wait_time = ?valid_client.queued_at.elapsed(),
                    "Client promoted from queue"
                );

                return Some(valid_client);
            }

            // Client was cancelled, try next in heap
            tracing::trace!(
                client_id = %client.id,
                "Skipping cancelled client during dequeue"
            );
        }
    }

    /// Cancel a client's queue request
    ///
    /// Removes the client from the lookup map. The client will be skipped
    /// when encountered in the heap during dequeue operations.
    ///
    /// ## Errors
    /// - `QueueError::ClientNotFound` if client is not in queue
    pub async fn cancel(&self, client_id: ClientId) -> Result<()> {
        if let Some((_, client)) = self.clients.remove(&client_id) {
            // Send cancellation message to client
            let _ = client.send(ServerMessage::QueueCancelled).await;

            // Broadcast event
            let _ = self.event_bus.send(QueueEvent::ClientCancelled { id: client_id });

            tracing::info!(
                client_id = %client_id,
                "Client cancelled queue request"
            );

            Ok(())
        } else {
            Err(QueueError::ClientNotFound(client_id).into())
        }
    }

    /// Get a client's current position in the queue
    ///
    /// Position is calculated by counting clients with higher priority scores.
    /// Position is 1-indexed (1 = front of queue).
    ///
    /// ## Errors
    /// - `QueueError::ClientNotFound` if client is not in queue
    pub async fn get_position(&self, client_id: ClientId) -> Result<usize> {
        let target_client = self
            .clients
            .get(&client_id)
            .ok_or(QueueError::ClientNotFound(client_id))?;

        // Update target client's score based on current time
        let now = Instant::now();
        let target_score =
            QueuedClient::calculate_score(target_client.priority_tier, target_client.queued_at, now);

        // Count clients with higher priority
        // We only check clients in the map (active queue members)
        let position = self
            .clients
            .iter()
            .filter(|entry| {
                let client = entry.value();
                let score = QueuedClient::calculate_score(client.priority_tier, client.queued_at, now);

                // Higher score OR (equal score AND earlier queued_at) = higher priority
                score > target_score
                    || (score == target_score && client.queued_at < target_client.queued_at)
            })
            .count()
            + 1; // 1-indexed

        Ok(position)
    }

    /// Estimate wait time for a given queue position
    ///
    /// Formula: `(position - 1) / max_slots * avg_duration`
    ///
    /// Example:
    /// - Position 1, 3 slots, 300s avg → 0s wait
    /// - Position 4, 3 slots, 300s avg → 300s wait (one full cycle)
    /// - Position 7, 3 slots, 300s avg → 600s wait (two cycles)
    async fn estimate_eta(&self, position: usize) -> Duration {
        let avg_duration = *self.avg_stream_duration.read().await;

        // Calculate how many "cycles" of max_slots clients must complete before this position
        let cycles = (position.saturating_sub(1)) / self.config.max_slots;

        avg_duration * cycles as u32
    }

    /// Update the average streaming duration
    ///
    /// Uses exponential moving average with α = 0.2 for smoothing.
    /// This gives more weight to recent sessions while maintaining stability.
    pub async fn update_avg_duration(&self, session_duration: Duration) {
        let mut avg = self.avg_stream_duration.write().await;
        let mut count = self.sample_count.write().await;

        if *count == 0 {
            // First sample - use it directly
            *avg = session_duration;
        } else {
            // Exponential moving average: new_avg = α * new_value + (1 - α) * old_avg
            const ALPHA: f64 = 0.2;
            let new_avg_secs =
                ALPHA * session_duration.as_secs_f64() + (1.0 - ALPHA) * avg.as_secs_f64();
            *avg = Duration::from_secs_f64(new_avg_secs);
        }

        *count += 1;

        tracing::debug!(
            session_duration = ?session_duration,
            new_avg = ?*avg,
            sample_count = *count,
            "Updated average streaming duration"
        );
    }

    /// Get the current queue size
    pub fn size(&self) -> usize {
        self.clients.len()
    }

    /// Check if the queue is empty
    pub fn is_empty(&self) -> bool {
        self.clients.is_empty()
    }

    /// Background task: Broadcast position updates every 2 seconds
    ///
    /// This task should be spawned once at server startup.
    /// It continuously updates all queued clients with their current position and ETA.
    ///
    /// ## Cancellation Safety
    /// This task runs indefinitely. Use a `CancellationToken` or drop the
    /// `QueueManager` to stop it.
    pub async fn start_position_broadcast(self: Arc<Self>) {
        let mut interval = tokio::time::interval(self.config.position_update_interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        tracing::info!(
            interval = ?self.config.position_update_interval,
            "Starting queue position broadcast task"
        );

        loop {
            interval.tick().await;

            // Collect all clients to update
            let clients: Vec<QueuedClient> = self
                .clients
                .iter()
                .map(|entry| entry.value().clone())
                .collect();

            if clients.is_empty() {
                continue;
            }

            // Update each client
            for client in clients {
                // Validate client still exists in queue before processing
                // This prevents race conditions where a client is dequeued/cancelled
                // between collecting the list and sending the update
                if !self.clients.contains_key(&client.id) {
                    tracing::trace!(
                        client_id = %client.id,
                        "Skipping position update for dequeued/cancelled client"
                    );
                    continue;
                }

                match self.get_position(client.id).await {
                    Ok(position) => {
                        let eta = self.estimate_eta(position).await;
                        let eta_seconds = eta.as_secs();

                        // Send update to client
                        let _ = client
                            .send(ServerMessage::QueueUpdate {
                                position,
                                eta_seconds,
                            })
                            .await;

                        // Broadcast event
                        let _ = self.event_bus.send(QueueEvent::PositionUpdate {
                            id: client.id,
                            position,
                            eta_seconds,
                        });

                        tracing::trace!(
                            client_id = %client.id,
                            position = position,
                            eta_seconds = eta_seconds,
                            "Sent position update"
                        );
                    }
                    Err(e) => {
                        tracing::trace!(
                            client_id = %client.id,
                            error = %e,
                            "Client no longer in queue (likely promoted or cancelled)"
                        );
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::PriorityTier;
    use tokio::sync::mpsc;
    use uuid::Uuid;

    #[tokio::test]
    async fn test_enqueue_and_dequeue() {
        let (event_tx, _event_rx) = broadcast::channel(16);
        let qm = QueueManager::new(event_tx);

        // Create client handles
        let (tx1, _rx1) = mpsc::channel(32);
        let (tx2, _rx2) = mpsc::channel(32);

        let client1 = ClientHandle::new(Uuid::new_v4(), PriorityTier::Normal, tx1);
        let client2 = ClientHandle::new(Uuid::new_v4(), PriorityTier::VIP, tx2);

        // Enqueue clients
        qm.enqueue(client1.clone()).await.unwrap();
        qm.enqueue(client2.clone()).await.unwrap();

        assert_eq!(qm.size(), 2);

        // VIP should be dequeued first
        let dequeued = qm.dequeue().await.unwrap();
        assert_eq!(dequeued.id, client2.id);

        // Normal should be dequeued second
        let dequeued = qm.dequeue().await.unwrap();
        assert_eq!(dequeued.id, client1.id);

        assert!(qm.is_empty());
    }

    #[tokio::test]
    async fn test_queue_cancellation() {
        let (event_tx, _event_rx) = broadcast::channel(16);
        let qm = QueueManager::new(event_tx);

        let (tx, _rx) = mpsc::channel(32);
        let client = ClientHandle::new(Uuid::new_v4(), PriorityTier::Normal, tx);

        qm.enqueue(client.clone()).await.unwrap();
        assert_eq!(qm.size(), 1);

        qm.cancel(client.id).await.unwrap();
        assert_eq!(qm.size(), 0);

        // Dequeue should return None
        assert!(qm.dequeue().await.is_none());
    }

    #[tokio::test]
    async fn test_position_calculation() {
        let (event_tx, _event_rx) = broadcast::channel(16);
        let qm = QueueManager::new(event_tx);

        let (tx1, _rx1) = mpsc::channel(32);
        let (tx2, _rx2) = mpsc::channel(32);
        let (tx3, _rx3) = mpsc::channel(32);

        let low = ClientHandle::new(Uuid::new_v4(), PriorityTier::Low, tx1);
        let normal = ClientHandle::new(Uuid::new_v4(), PriorityTier::Normal, tx2);
        let vip = ClientHandle::new(Uuid::new_v4(), PriorityTier::VIP, tx3);

        qm.enqueue(low.clone()).await.unwrap();
        qm.enqueue(normal.clone()).await.unwrap();
        qm.enqueue(vip.clone()).await.unwrap();

        // Positions should be: VIP=1, Normal=2, Low=3
        assert_eq!(qm.get_position(vip.id).await.unwrap(), 1);
        assert_eq!(qm.get_position(normal.id).await.unwrap(), 2);
        assert_eq!(qm.get_position(low.id).await.unwrap(), 3);
    }

    #[tokio::test]
    async fn test_eta_calculation() {
        let (event_tx, _event_rx) = broadcast::channel(16);
        let config = QueueConfig {
            max_slots: 3,
            default_avg_duration: Duration::from_secs(300),
            ..Default::default()
        };
        let qm = QueueManager::with_config(config, event_tx);

        // Position 1: 0 seconds (in first batch)
        assert_eq!(qm.estimate_eta(1).await.as_secs(), 0);

        // Position 4: 300 seconds (one full cycle)
        assert_eq!(qm.estimate_eta(4).await.as_secs(), 300);

        // Position 7: 600 seconds (two full cycles)
        assert_eq!(qm.estimate_eta(7).await.as_secs(), 600);
    }

    #[tokio::test]
    async fn test_avg_duration_update() {
        let (event_tx, _event_rx) = broadcast::channel(16);
        let qm = QueueManager::new(event_tx);

        // First update
        qm.update_avg_duration(Duration::from_secs(200)).await;
        assert_eq!(
            qm.avg_stream_duration.read().await.as_secs(),
            200
        );

        // Second update (should use EMA)
        qm.update_avg_duration(Duration::from_secs(400)).await;
        let avg = qm.avg_stream_duration.read().await.as_secs();

        // EMA: 0.2 * 400 + 0.8 * 200 = 240
        assert!(avg >= 235 && avg <= 245);
    }

    #[tokio::test]
    async fn test_queue_capacity() {
        let (event_tx, _event_rx) = broadcast::channel(16);
        let config = QueueConfig {
            max_queue_size: 2,
            ..Default::default()
        };
        let qm = QueueManager::with_config(config, event_tx);

        let (tx1, _rx1) = mpsc::channel(32);
        let (tx2, _rx2) = mpsc::channel(32);
        let (tx3, _rx3) = mpsc::channel(32);

        let client1 = ClientHandle::new(Uuid::new_v4(), PriorityTier::Normal, tx1);
        let client2 = ClientHandle::new(Uuid::new_v4(), PriorityTier::Normal, tx2);
        let client3 = ClientHandle::new(Uuid::new_v4(), PriorityTier::Normal, tx3);

        // First two should succeed
        assert!(qm.enqueue(client1).await.is_ok());
        assert!(qm.enqueue(client2).await.is_ok());

        // Third should fail
        let result = qm.enqueue(client3).await;
        assert!(result.is_err());
    }
}
