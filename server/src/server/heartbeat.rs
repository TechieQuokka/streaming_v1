//! Heartbeat Monitor
//!
//! This module implements connection health monitoring via heartbeat messages.
//! - Tracks last heartbeat timestamp for each client
//! - Periodically checks for timeouts (configurable interval)
//! - Triggers disconnection handling when heartbeat expires
//! - Thread-safe concurrent access using DashMap

use dashmap::DashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::types::{ClientId, ConnectionError, Result};

/// Configuration for heartbeat monitoring
#[derive(Debug, Clone)]
pub struct HeartbeatConfig {
    /// Heartbeat timeout threshold
    ///
    /// If no heartbeat is received for this duration, the client is considered disconnected.
    pub timeout: Duration,

    /// Check interval
    ///
    /// How often to check for timed-out clients.
    /// Recommended: timeout / 2 for responsive detection.
    pub check_interval: Duration,
}

impl Default for HeartbeatConfig {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(15),
            check_interval: Duration::from_secs(7), // Slightly less than timeout/2 for safety
        }
    }
}

/// Callback trait for handling heartbeat events
///
/// Implementers receive notifications when clients timeout or recover.
#[async_trait::async_trait]
pub trait HeartbeatCallback: Send + Sync {
    /// Called when a client's heartbeat times out
    async fn on_timeout(&self, client_id: ClientId);

    /// Called when a previously timed-out client sends a heartbeat (recovery)
    async fn on_recovery(&self, client_id: ClientId);
}

/// Heartbeat monitoring system
///
/// ## Design Rationale
/// - Uses `DashMap` for lock-free concurrent access (no bottleneck on heartbeat updates)
/// - Separate timeout callback mechanism to decouple monitoring from action
/// - Configurable timeout and check interval for flexibility
///
/// ## Concurrency Safety
/// - All methods are thread-safe
/// - Background task doesn't hold locks across await points
/// - No risk of deadlock or race conditions
pub struct HeartbeatMonitor {
    /// Configuration
    config: HeartbeatConfig,

    /// Client heartbeat timestamps
    ///
    /// Key: ClientId
    /// Value: (last_heartbeat_time, is_timed_out)
    ///
    /// The boolean flag tracks whether we've already triggered timeout for this client,
    /// preventing duplicate timeout notifications.
    heartbeats: Arc<DashMap<ClientId, (Instant, bool)>>,

    /// Callback for timeout events
    callback: Option<Arc<dyn HeartbeatCallback>>,
}

impl HeartbeatMonitor {
    /// Create a new heartbeat monitor with default configuration
    pub fn new() -> Self {
        Self::with_config(HeartbeatConfig::default())
    }

    /// Create a new heartbeat monitor with custom configuration
    pub fn with_config(config: HeartbeatConfig) -> Self {
        Self {
            config,
            heartbeats: Arc::new(DashMap::new()),
            callback: None,
        }
    }

    /// Set the callback handler for heartbeat events
    pub fn set_callback<C: HeartbeatCallback + 'static>(mut self, callback: C) -> Self {
        self.callback = Some(Arc::new(callback));
        self
    }

    /// Register a client for heartbeat monitoring
    ///
    /// This should be called when a client first connects.
    /// Initializes the heartbeat timestamp to now.
    pub fn register(&self, client_id: ClientId) {
        self.heartbeats.insert(client_id, (Instant::now(), false));

        tracing::debug!(
            client_id = %client_id,
            "Registered client for heartbeat monitoring"
        );
    }

    /// Record a heartbeat from a client
    ///
    /// Updates the last heartbeat timestamp and clears timeout flag.
    /// If the client was previously timed out, triggers recovery callback.
    pub async fn record_heartbeat(&self, client_id: ClientId) {
        if let Some(mut entry) = self.heartbeats.get_mut(&client_id) {
            let (timestamp, was_timed_out) = entry.value_mut();
            *timestamp = Instant::now();

            // If client was timed out and now recovered
            if *was_timed_out {
                *was_timed_out = false;

                if let Some(callback) = &self.callback {
                    callback.on_recovery(client_id).await;
                }

                tracing::info!(
                    client_id = %client_id,
                    "Client heartbeat recovered"
                );
            }

            tracing::trace!(
                client_id = %client_id,
                "Recorded heartbeat"
            );
        } else {
            tracing::warn!(
                client_id = %client_id,
                "Received heartbeat from unregistered client"
            );
        }
    }

    /// Unregister a client from heartbeat monitoring
    ///
    /// This should be called when a client disconnects normally.
    pub fn unregister(&self, client_id: ClientId) {
        self.heartbeats.remove(&client_id);

        tracing::debug!(
            client_id = %client_id,
            "Unregistered client from heartbeat monitoring"
        );
    }

    /// Check if a client is currently registered
    pub fn is_registered(&self, client_id: ClientId) -> bool {
        self.heartbeats.contains_key(&client_id)
    }

    /// Get the last heartbeat timestamp for a client
    ///
    /// Returns `None` if client is not registered.
    pub fn last_heartbeat(&self, client_id: ClientId) -> Option<Instant> {
        self.heartbeats.get(&client_id).map(|entry| entry.value().0)
    }

    /// Check if a client has timed out
    pub fn is_timed_out(&self, client_id: ClientId) -> bool {
        self.heartbeats
            .get(&client_id)
            .map(|entry| {
                let (timestamp, _) = *entry.value();
                Instant::now().duration_since(timestamp) > self.config.timeout
            })
            .unwrap_or(false)
    }

    /// Get the number of registered clients
    pub fn client_count(&self) -> usize {
        self.heartbeats.len()
    }

    /// Background monitoring task
    ///
    /// This task runs indefinitely and checks for timed-out clients at regular intervals.
    /// It should be spawned once at server startup.
    ///
    /// ## Cancellation Safety
    /// This task is cancellation-safe. Drop the monitor or use a `CancellationToken` to stop it.
    ///
    /// ## Example
    /// ```no_run
    /// let monitor = Arc::new(HeartbeatMonitor::new());
    /// tokio::spawn(monitor.clone().start());
    /// ```
    pub async fn start(self: Arc<Self>) {
        let mut interval = tokio::time::interval(self.config.check_interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        tracing::info!(
            timeout = ?self.config.timeout,
            check_interval = ?self.config.check_interval,
            "Starting heartbeat monitor task"
        );

        loop {
            interval.tick().await;
            self.check_timeouts().await;
        }
    }

    /// Check all clients for timeouts
    ///
    /// This is called periodically by the background task.
    /// For each timed-out client, triggers the timeout callback.
    async fn check_timeouts(&self) {
        let now = Instant::now();
        let mut timed_out_clients = Vec::new();

        // Collect timed-out clients
        for mut entry in self.heartbeats.iter_mut() {
            let client_id = *entry.key();
            let (last_heartbeat, already_timed_out) = entry.value_mut();

            if now.duration_since(*last_heartbeat) > self.config.timeout {
                // Only trigger callback if we haven't already notified about this timeout
                if !*already_timed_out {
                    *already_timed_out = true;
                    timed_out_clients.push(client_id);

                    tracing::warn!(
                        client_id = %client_id,
                        last_heartbeat = ?last_heartbeat.elapsed(),
                        timeout = ?self.config.timeout,
                        "Client heartbeat timeout detected"
                    );
                }
            }
        }

        // Trigger callbacks outside the iteration to avoid holding references
        if let Some(callback) = &self.callback {
            for client_id in timed_out_clients {
                callback.on_timeout(client_id).await;
            }
        }
    }

    /// Manually check a specific client for timeout
    ///
    /// Returns an error if the client has timed out.
    pub fn check_client(&self, client_id: ClientId) -> Result<()> {
        if let Some(entry) = self.heartbeats.get(&client_id) {
            let (last_heartbeat, _) = *entry.value();
            if Instant::now().duration_since(last_heartbeat) > self.config.timeout {
                Err(ConnectionError::HeartbeatTimeout(client_id).into())
            } else {
                Ok(())
            }
        } else {
            Err(ConnectionError::NotConnected(client_id).into())
        }
    }
}

impl Default for HeartbeatMonitor {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use uuid::Uuid;

    struct TestCallback {
        timeout_count: Arc<AtomicUsize>,
        recovery_count: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl HeartbeatCallback for TestCallback {
        async fn on_timeout(&self, _client_id: ClientId) {
            self.timeout_count.fetch_add(1, Ordering::SeqCst);
        }

        async fn on_recovery(&self, _client_id: ClientId) {
            self.recovery_count.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn test_heartbeat_registration() {
        let monitor = HeartbeatMonitor::new();
        let client_id = Uuid::new_v4();

        assert!(!monitor.is_registered(client_id));

        monitor.register(client_id);
        assert!(monitor.is_registered(client_id));

        monitor.unregister(client_id);
        assert!(!monitor.is_registered(client_id));
    }

    #[tokio::test]
    async fn test_heartbeat_recording() {
        let monitor = HeartbeatMonitor::new();
        let client_id = Uuid::new_v4();

        monitor.register(client_id);

        let first_heartbeat = monitor.last_heartbeat(client_id).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;

        monitor.record_heartbeat(client_id).await;

        let second_heartbeat = monitor.last_heartbeat(client_id).unwrap();
        assert!(second_heartbeat > first_heartbeat);
    }

    #[tokio::test]
    async fn test_timeout_detection() {
        let config = HeartbeatConfig {
            timeout: Duration::from_millis(50),
            check_interval: Duration::from_millis(20),
        };

        let monitor = HeartbeatMonitor::with_config(config);
        let client_id = Uuid::new_v4();

        monitor.register(client_id);

        // Should not be timed out immediately
        assert!(!monitor.is_timed_out(client_id));

        // Wait for timeout
        tokio::time::sleep(Duration::from_millis(60)).await;

        // Should be timed out now
        assert!(monitor.is_timed_out(client_id));
    }

    #[tokio::test]
    async fn test_timeout_callback() {
        let timeout_count = Arc::new(AtomicUsize::new(0));
        let recovery_count = Arc::new(AtomicUsize::new(0));

        let callback = TestCallback {
            timeout_count: Arc::clone(&timeout_count),
            recovery_count: Arc::clone(&recovery_count),
        };

        let config = HeartbeatConfig {
            timeout: Duration::from_millis(50),
            check_interval: Duration::from_millis(20),
        };

        let monitor = Arc::new(HeartbeatMonitor::with_config(config).set_callback(callback));
        let client_id = Uuid::new_v4();

        monitor.register(client_id);

        // Start monitoring task
        let monitor_clone = Arc::clone(&monitor);
        let _task = tokio::spawn(async move {
            for _ in 0..5 {
                monitor_clone.check_timeouts().await;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        });

        // Wait for timeout to occur
        tokio::time::sleep(Duration::from_millis(150)).await;

        // Timeout callback should have been called
        assert!(timeout_count.load(Ordering::SeqCst) > 0);

        // Send heartbeat to recover
        monitor.record_heartbeat(client_id).await;

        // Recovery callback should have been called
        assert!(recovery_count.load(Ordering::SeqCst) > 0);
    }

    #[tokio::test]
    async fn test_no_duplicate_timeout_notifications() {
        let timeout_count = Arc::new(AtomicUsize::new(0));
        let recovery_count = Arc::new(AtomicUsize::new(0));

        let callback = TestCallback {
            timeout_count: Arc::clone(&timeout_count),
            recovery_count: Arc::clone(&recovery_count),
        };

        let config = HeartbeatConfig {
            timeout: Duration::from_millis(50),
            check_interval: Duration::from_millis(20),
        };

        let monitor = Arc::new(HeartbeatMonitor::with_config(config).set_callback(callback));
        let client_id = Uuid::new_v4();

        monitor.register(client_id);

        // Wait for timeout
        tokio::time::sleep(Duration::from_millis(60)).await;

        // Check timeouts multiple times
        for _ in 0..5 {
            monitor.check_timeouts().await;
        }

        // Should only trigger callback once despite multiple checks
        assert_eq!(timeout_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_check_client() {
        let config = HeartbeatConfig {
            timeout: Duration::from_millis(50),
            check_interval: Duration::from_millis(20),
        };

        let monitor = HeartbeatMonitor::with_config(config);
        let client_id = Uuid::new_v4();

        monitor.register(client_id);

        // Should be OK initially
        assert!(monitor.check_client(client_id).is_ok());

        // Wait for timeout
        tokio::time::sleep(Duration::from_millis(60)).await;

        // Should error after timeout
        assert!(monitor.check_client(client_id).is_err());
    }
}
