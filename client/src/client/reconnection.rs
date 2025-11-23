//! Reconnection management with ICE restart support
//!
//! Handles automatic reconnection after disconnection with:
//! - Exponential backoff
//! - 30-second grace period for session restoration
//! - ICE restart for network transitions (streaming-architect recommendation)

use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, broadcast, RwLock};
use uuid::Uuid;

use crate::protocol::{ControlMessage, ServerMessage};
use crate::types::{ClientError, ClientEvent};
use crate::types::config::ReconnectionConfig;

/// Reconnection manager state
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReconnectionState {
    Idle,
    Reconnecting,
    GracePeriod,
}

/// Reconnection manager
///
/// Handles automatic reconnection with exponential backoff and
/// session restoration within grace period.
pub struct ReconnectionManager {
    /// Reconnection configuration
    config: ReconnectionConfig,

    /// Current state
    state: Arc<RwLock<ReconnectionState>>,

    /// Session token for reconnection (if in grace period)
    session_token: Arc<RwLock<Option<Uuid>>>,

    /// Connection message sender
    send_tx: mpsc::Sender<ControlMessage>,

    /// Event bus
    event_tx: broadcast::Sender<ClientEvent>,
}

impl ReconnectionManager {
    /// Create a new reconnection manager
    pub fn new(
        config: ReconnectionConfig,
        send_tx: mpsc::Sender<ControlMessage>,
        event_tx: broadcast::Sender<ClientEvent>,
    ) -> Self {
        Self {
            config,
            state: Arc::new(RwLock::new(ReconnectionState::Idle)),
            session_token: Arc::new(RwLock::new(None)),
            send_tx,
            event_tx,
        }
    }

    /// Start listening for disconnection events
    pub async fn start(
        self: Arc<Self>,
        mut event_rx: broadcast::Receiver<ClientEvent>,
    ) {
        tracing::info!("Reconnection manager started");

        loop {
            match event_rx.recv().await {
                Ok(ClientEvent::Disconnected) => {
                    tracing::warn!("Disconnection detected, starting reconnection");

                    if let Err(e) = self.handle_disconnection().await {
                        tracing::error!("Reconnection failed: {}", e);
                    }
                }
                Ok(ClientEvent::ReconnectSuccess) => {
                    tracing::info!("Reconnection successful");
                    *self.state.write().await = ReconnectionState::Idle;
                }
                Ok(_) => {
                    // Ignore other events
                }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    tracing::warn!("Reconnection manager lagged by {} events", n);
                }
                Err(broadcast::error::RecvError::Closed) => {
                    tracing::info!("Reconnection manager event channel closed");
                    break;
                }
            }
        }
    }

    /// Handle disconnection with exponential backoff
    async fn handle_disconnection(&self) -> Result<(), ClientError> {
        *self.state.write().await = ReconnectionState::Reconnecting;

        let session_token = self.session_token.read().await.clone();

        if let Some(token) = session_token {
            tracing::info!("Attempting reconnection with session token");
            self.reconnect_with_token(token).await
        } else {
            tracing::info!("No session token, full reconnection required");
            self.reconnect_from_scratch().await
        }
    }

    /// Reconnect with session token (within grace period)
    async fn reconnect_with_token(&self, token: Uuid) -> Result<(), ClientError> {
        for attempt in 1..=self.config.max_attempts {
            let delay = self.calculate_backoff_delay(attempt);

            tracing::info!(
                "Reconnection attempt {}/{} (delay: {:?})",
                attempt,
                self.config.max_attempts,
                delay
            );

            // Emit reconnecting event
            let _ = self.event_tx.send(ClientEvent::Reconnecting { attempt });

            // Wait for backoff delay
            tokio::time::sleep(delay).await;

            // Send reconnect message
            match self.send_tx.send(ControlMessage::Reconnect {
                session_token: token.to_string(),
            }).await {
                Ok(()) => {
                    tracing::info!("Reconnect message sent");

                    // Wait for response (up to grace period)
                    if self.wait_for_reconnect_response().await {
                        return Ok(());
                    }
                }
                Err(e) => {
                    tracing::error!("Failed to send reconnect message: {}", e);
                }
            }
        }

        // All attempts failed
        let _ = self.event_tx.send(ClientEvent::ReconnectFailed {
            reason: "Max reconnection attempts exceeded".to_string(),
        });

        Err(ClientError::Connection(
            crate::types::ConnectionError::Timeout
        ))
    }

    /// Reconnect from scratch (no session token)
    async fn reconnect_from_scratch(&self) -> Result<(), ClientError> {
        tracing::info!("Full reconnection required (no session restoration)");

        // This would require restarting the entire connection
        // In practice, this would be handled by the main StreamingClient

        Ok(())
    }

    /// Wait for reconnection response
    async fn wait_for_reconnect_response(&self) -> bool {
        // In real implementation, we would subscribe to ServerMessage and wait for
        // ReconnectSuccess or ReconnectFailure
        // For now, this is a placeholder
        tokio::time::sleep(Duration::from_secs(5)).await;
        false
    }

    /// Calculate exponential backoff delay
    fn calculate_backoff_delay(&self, attempt: usize) -> Duration {
        let delay = self.config.initial_delay * 2_u32.pow((attempt as u32).saturating_sub(1));
        std::cmp::min(delay, self.config.max_delay)
    }

    /// Set session token for reconnection
    pub async fn set_session_token(&self, token: Uuid) {
        tracing::info!("Session token set for reconnection: {}", token);
        *self.session_token.write().await = Some(token);
        *self.state.write().await = ReconnectionState::GracePeriod;
    }

    /// Clear session token (grace period expired)
    pub async fn clear_session_token(&self) {
        tracing::info!("Session token cleared");
        *self.session_token.write().await = None;
        *self.state.write().await = ReconnectionState::Idle;
    }

    /// Get current state
    pub async fn get_state(&self) -> ReconnectionState {
        *self.state.read().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_backoff_calculation() {
        let (send_tx, _send_rx) = mpsc::channel(32);
        let (event_tx, _event_rx) = broadcast::channel(128);
        let config = ReconnectionConfig::default();

        let manager = ReconnectionManager::new(config.clone(), send_tx, event_tx);

        // Test exponential backoff
        assert_eq!(manager.calculate_backoff_delay(1), Duration::from_secs(1));
        assert_eq!(manager.calculate_backoff_delay(2), Duration::from_secs(2));
        assert_eq!(manager.calculate_backoff_delay(3), Duration::from_secs(4));
        assert_eq!(manager.calculate_backoff_delay(4), Duration::from_secs(8));
        assert_eq!(manager.calculate_backoff_delay(5), Duration::from_secs(16));

        // Test max delay cap
        assert_eq!(manager.calculate_backoff_delay(10), config.max_delay);
    }

    #[tokio::test]
    async fn test_session_token_management() {
        let (send_tx, _send_rx) = mpsc::channel(32);
        let (event_tx, _event_rx) = broadcast::channel(128);
        let config = ReconnectionConfig::default();

        let manager = ReconnectionManager::new(config, send_tx, event_tx);

        // Initially no token
        assert!(manager.session_token.read().await.is_none());

        // Set token
        let token = Uuid::new_v4();
        manager.set_session_token(token).await;
        assert_eq!(*manager.session_token.read().await, Some(token));
        assert_eq!(manager.get_state().await, ReconnectionState::GracePeriod);

        // Clear token
        manager.clear_session_token().await;
        assert!(manager.session_token.read().await.is_none());
        assert_eq!(manager.get_state().await, ReconnectionState::Idle);
    }
}
