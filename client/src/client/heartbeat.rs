//! Adaptive heartbeat sender
//!
//! Sends heartbeat messages at adaptive intervals based on client state.
//! Implements battery-friendly intervals recommended by streaming-architect:
//! - 30s when idle
//! - 15s when streaming (WebRTC connection proves liveness)
//! - 60s on mobile devices

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, RwLock};
use tokio::time::{interval, Duration, MissedTickBehavior};

use crate::protocol::ControlMessage;
use crate::types::config::HeartbeatConfig;

/// Heartbeat state
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeartbeatState {
    /// Client is idle (not streaming)
    Idle,
    /// Client is actively streaming
    Streaming,
    /// Client is on mobile device (battery optimization)
    Mobile,
}

/// Adaptive heartbeat sender
pub struct HeartbeatSender {
    /// Heartbeat configuration
    config: HeartbeatConfig,

    /// Current heartbeat state
    state: Arc<RwLock<HeartbeatState>>,

    /// Connection message sender
    send_tx: mpsc::Sender<ControlMessage>,
}

impl HeartbeatSender {
    /// Create a new heartbeat sender
    pub fn new(
        config: HeartbeatConfig,
        send_tx: mpsc::Sender<ControlMessage>,
    ) -> Self {
        Self {
            config,
            state: Arc::new(RwLock::new(HeartbeatState::Idle)),
            send_tx,
        }
    }

    /// Start the heartbeat loop
    pub async fn start(self: Arc<Self>) {
        tracing::info!("Heartbeat sender started");

        loop {
            // Get current state and corresponding interval
            let current_state = *self.state.read().await;
            let heartbeat_interval = match current_state {
                HeartbeatState::Idle => self.config.idle_interval,
                HeartbeatState::Streaming => self.config.streaming_interval,
                HeartbeatState::Mobile => self.config.mobile_interval,
            };

            tracing::debug!(
                "Heartbeat interval: {:?} (state: {:?})",
                heartbeat_interval,
                current_state
            );

            // Create interval timer
            let mut timer = interval(heartbeat_interval);
            timer.set_missed_tick_behavior(MissedTickBehavior::Skip);

            // Wait for next tick
            timer.tick().await;

            // Check if state changed (need to recreate timer with new interval)
            let new_state = *self.state.read().await;
            if new_state != current_state {
                tracing::info!("Heartbeat state changed: {:?} -> {:?}", current_state, new_state);
                continue;
            }

            // Send heartbeat
            if let Err(e) = self.send_heartbeat().await {
                tracing::error!("Failed to send heartbeat: {}", e);
                // Don't break - connection might recover
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }

    /// Send a heartbeat message
    async fn send_heartbeat(&self) -> Result<(), String> {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| e.to_string())?
            .as_millis() as u64;

        tracing::trace!("Sending heartbeat: timestamp={}", timestamp);

        self.send_tx.send(ControlMessage::Heartbeat { timestamp })
            .await
            .map_err(|e| e.to_string())?;

        Ok(())
    }

    /// Set heartbeat state to idle
    pub async fn set_idle(&self) {
        let mut state = self.state.write().await;
        if *state != HeartbeatState::Idle {
            tracing::info!("Heartbeat state changed to Idle");
            *state = HeartbeatState::Idle;
        }
    }

    /// Set heartbeat state to streaming
    pub async fn set_streaming(&self) {
        let mut state = self.state.write().await;
        if *state != HeartbeatState::Streaming {
            tracing::info!("Heartbeat state changed to Streaming");
            *state = HeartbeatState::Streaming;
        }
    }

    /// Set heartbeat state to mobile
    pub async fn set_mobile(&self) {
        let mut state = self.state.write().await;
        if *state != HeartbeatState::Mobile {
            tracing::info!("Heartbeat state changed to Mobile");
            *state = HeartbeatState::Mobile;
        }
    }

    /// Get current heartbeat state
    pub async fn get_state(&self) -> HeartbeatState {
        *self.state.read().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_heartbeat_state_changes() {
        let (send_tx, _send_rx) = mpsc::channel(32);
        let config = HeartbeatConfig::default();
        let sender = Arc::new(HeartbeatSender::new(config, send_tx));

        // Default state should be Idle
        assert_eq!(sender.get_state().await, HeartbeatState::Idle);

        // Change to Streaming
        sender.set_streaming().await;
        assert_eq!(sender.get_state().await, HeartbeatState::Streaming);

        // Change to Mobile
        sender.set_mobile().await;
        assert_eq!(sender.get_state().await, HeartbeatState::Mobile);

        // Back to Idle
        sender.set_idle().await;
        assert_eq!(sender.get_state().await, HeartbeatState::Idle);
    }

    #[tokio::test]
    async fn test_heartbeat_message_sent() {
        let (send_tx, mut send_rx) = mpsc::channel(32);
        let config = HeartbeatConfig::default();
        let sender = Arc::new(HeartbeatSender::new(config, send_tx));

        // Send one heartbeat manually
        sender.send_heartbeat().await.unwrap();

        // Verify message was sent
        match send_rx.recv().await {
            Some(ControlMessage::Heartbeat { timestamp }) => {
                assert!(timestamp > 0);
            }
            _ => panic!("Expected Heartbeat message"),
        }
    }
}
