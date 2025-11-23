//! Main streaming client orchestrator
//!
//! Integrates all client components and provides a high-level API.
//! Uses builder pattern for configuration.

use std::sync::Arc;
use tokio::sync::{broadcast, mpsc};
use tokio::task::JoinHandle;

use crate::client::{
    ConnectionManager, QueueHandler, WebRTCHandler,
    HeartbeatSender, ReconnectionManager,
};
use crate::types::{
    ClientConfig, ClientError, ClientEvent, ClientState, PriorityTier,
};

/// Main streaming client
///
/// This is the primary interface for interacting with the streaming service.
/// It orchestrates all underlying components and provides a simple API.
///
/// ## Example
/// ```no_run
/// use streaming_v1_client::StreamingClient;
/// use streaming_v1_client::types::PriorityTier;
///
/// #[tokio::main]
/// async fn main() -> anyhow::Result<()> {
///     let client = StreamingClient::builder()
///         .server_url("ws://localhost:8080/ws")
///         .jwt_token("your_jwt_token")
///         .build()?;
///
///     client.connect().await?;
///     client.join_queue(PriorityTier::High).await?;
///
///     Ok(())
/// }
/// ```
pub struct StreamingClient {
    /// Client configuration
    config: ClientConfig,

    /// Connection manager
    connection_manager: Arc<ConnectionManager>,

    /// Queue handler
    queue_handler: Arc<QueueHandler>,

    /// WebRTC handler
    webrtc_handler: Arc<WebRTCHandler>,

    /// Heartbeat sender
    heartbeat_sender: Arc<HeartbeatSender>,

    /// Reconnection manager
    reconnection_manager: Arc<ReconnectionManager>,

    /// Event bus receiver for external consumers
    event_rx: broadcast::Receiver<ClientEvent>,

    /// Background task handles
    task_handles: Vec<JoinHandle<()>>,
}

impl StreamingClient {
    /// Create a builder for configuring the client
    pub fn builder() -> StreamingClientBuilder {
        StreamingClientBuilder::new()
    }

    /// Create a new streaming client with configuration
    fn new(config: ClientConfig) -> Result<Self, ClientError> {
        // Create connection manager
        let (connection_manager, send_rx, message_rx, event_rx) = ConnectionManager::new(
            config.server_url.clone(),
            config.jwt_token.clone(),
        );
        let connection_manager = Arc::new(connection_manager);

        // Get message sender for other components
        let send_tx = connection_manager.sender();

        // Create event bus (shared with all components)
        let (event_tx, event_rx_clone) = broadcast::channel(128);

        // Create queue handler
        let queue_handler = Arc::new(QueueHandler::new(
            send_tx.clone(),
            event_tx.clone(),
        ));

        // Create WebRTC handler
        let webrtc_handler = Arc::new(WebRTCHandler::new(
            config.stun_servers.clone(),
            config.jitter_buffer.clone(),
            send_tx.clone(),
            event_tx.clone(),
        ));

        // Create heartbeat sender
        let heartbeat_sender = Arc::new(HeartbeatSender::new(
            config.heartbeat.clone(),
            send_tx.clone(),
        ));

        // Create reconnection manager
        let reconnection_manager = Arc::new(ReconnectionManager::new(
            config.reconnection.clone(),
            send_tx.clone(),
            event_tx.clone(),
        ));

        Ok(Self {
            config,
            connection_manager,
            queue_handler,
            webrtc_handler,
            heartbeat_sender,
            reconnection_manager,
            event_rx,
            task_handles: Vec::new(),
        })
    }

    /// Connect to the server and start all background tasks
    pub async fn connect(&mut self) -> Result<(), ClientError> {
        tracing::info!("Connecting to server...");

        // Connect via connection manager
        Arc::clone(&self.connection_manager).connect().await?;

        // Start queue handler
        let queue_handler = Arc::clone(&self.queue_handler);
        let message_rx = self.connection_manager.subscribe_messages();
        let handle = tokio::spawn(async move {
            queue_handler.start(message_rx).await;
        });
        self.task_handles.push(handle);

        // Start WebRTC handler
        let webrtc_handler = Arc::clone(&self.webrtc_handler);
        let message_rx = self.connection_manager.subscribe_messages();
        let handle = tokio::spawn(async move {
            webrtc_handler.start(message_rx).await;
        });
        self.task_handles.push(handle);

        // Start heartbeat sender
        let heartbeat_sender = Arc::clone(&self.heartbeat_sender);
        let handle = tokio::spawn(async move {
            heartbeat_sender.start().await;
        });
        self.task_handles.push(handle);

        // Start reconnection manager
        let reconnection_manager = Arc::clone(&self.reconnection_manager);
        let event_rx = self.connection_manager.subscribe_events();
        let handle = tokio::spawn(async move {
            reconnection_manager.start(event_rx).await;
        });
        self.task_handles.push(handle);

        tracing::info!("Client connected and all tasks started");

        Ok(())
    }

    /// Join the streaming queue with specified priority
    pub async fn join_queue(&self, priority: PriorityTier) -> Result<(), ClientError> {
        self.queue_handler.join_queue(priority).await
    }

    /// Cancel queue request
    pub async fn cancel_queue(&self) -> Result<(), ClientError> {
        self.queue_handler.cancel_queue().await
    }

    /// Get current queue status
    pub async fn get_queue_status(&self) -> crate::client::queue::QueueStatus {
        self.queue_handler.get_status().await
    }

    /// Disconnect from the server
    pub async fn disconnect(&self) -> Result<(), ClientError> {
        tracing::info!("Disconnecting...");

        // Close WebRTC connection
        self.webrtc_handler.close().await?;

        // Close WebSocket connection
        self.connection_manager.disconnect().await?;

        tracing::info!("Disconnected");

        Ok(())
    }

    /// Subscribe to client events
    pub fn subscribe_events(&self) -> broadcast::Receiver<ClientEvent> {
        self.event_rx.resubscribe()
    }

    /// Get connection manager reference
    pub fn connection_manager(&self) -> &Arc<ConnectionManager> {
        &self.connection_manager
    }

    /// Get queue handler reference
    pub fn queue_handler(&self) -> &Arc<QueueHandler> {
        &self.queue_handler
    }

    /// Get WebRTC handler reference
    pub fn webrtc_handler(&self) -> &Arc<WebRTCHandler> {
        &self.webrtc_handler
    }

    /// Get heartbeat sender reference
    pub fn heartbeat_sender(&self) -> &Arc<HeartbeatSender> {
        &self.heartbeat_sender
    }
}

impl Drop for StreamingClient {
    fn drop(&mut self) {
        // Abort all background tasks
        for handle in &self.task_handles {
            handle.abort();
        }
        tracing::info!("StreamingClient dropped, background tasks aborted");
    }
}

/// Builder for StreamingClient
pub struct StreamingClientBuilder {
    server_url: Option<String>,
    jwt_token: Option<String>,
    config: Option<ClientConfig>,
}

impl StreamingClientBuilder {
    fn new() -> Self {
        Self {
            server_url: None,
            jwt_token: None,
            config: None,
        }
    }

    /// Set the server WebSocket URL
    pub fn server_url(mut self, url: &str) -> Self {
        self.server_url = Some(url.to_string());
        self
    }

    /// Set the JWT authentication token
    pub fn jwt_token(mut self, token: &str) -> Self {
        self.jwt_token = Some(token.to_string());
        self
    }

    /// Use a custom configuration
    pub fn config(mut self, config: ClientConfig) -> Self {
        self.config = Some(config);
        self
    }

    /// Build the StreamingClient
    pub fn build(self) -> Result<StreamingClient, ClientError> {
        let config = if let Some(config) = self.config {
            config
        } else {
            let server_url = self.server_url
                .ok_or_else(|| ClientError::InvalidState("server_url is required".to_string()))?;
            let jwt_token = self.jwt_token
                .ok_or_else(|| ClientError::InvalidState("jwt_token is required".to_string()))?;

            ClientConfig::new(server_url, jwt_token)
        };

        StreamingClient::new(config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_builder_pattern() {
        let result = StreamingClient::builder()
            .server_url("ws://localhost:8080/ws")
            .jwt_token("test_token")
            .build();

        assert!(result.is_ok());
    }

    #[test]
    fn test_builder_missing_fields() {
        let result = StreamingClient::builder().build();
        assert!(result.is_err());

        let result = StreamingClient::builder()
            .server_url("ws://localhost:8080/ws")
            .build();
        assert!(result.is_err());
    }
}
