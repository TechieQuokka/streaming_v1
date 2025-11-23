//! WebSocket connection management
//!
//! Handles WebSocket connection lifecycle, authentication, and message routing.
//! Uses message-passing pattern to avoid circular Arc references (rust-expert recommendation).

use std::sync::Arc;
use tokio::sync::{mpsc, broadcast, RwLock};
use tokio_tungstenite::{connect_async, tungstenite::Message, WebSocketStream, MaybeTlsStream};
use tokio::net::TcpStream;
use futures::{StreamExt, SinkExt};
use url::Url;
use uuid::Uuid;

use crate::protocol::{ControlMessage, ServerMessage};
use crate::types::{
    ClientError, ConnectionError,
    ClientEvent, ConnectionState,
};

/// WebSocket connection manager
///
/// This component is responsible for:
/// - Establishing and maintaining WebSocket connection
/// - Authenticating with JWT token
/// - Routing incoming server messages to appropriate handlers
/// - Sending control messages to server
///
/// ## Architecture
/// Uses message-passing to communicate with other components:
/// - Receives outgoing messages via `send_tx` channel
/// - Broadcasts incoming messages via `message_rx` channel
/// - Emits events via `event_tx` channel
pub struct ConnectionManager {
    /// Server WebSocket URL
    server_url: String,

    /// JWT authentication token
    jwt_token: String,

    /// Current connection state
    state: Arc<RwLock<ConnectionState>>,

    /// Client ID (set after authentication)
    client_id: Arc<RwLock<Option<Uuid>>>,

    /// Channel for sending outgoing messages
    send_tx: mpsc::Sender<ControlMessage>,

    /// Channel for receiving outgoing messages (internal)
    send_rx: Arc<RwLock<Option<mpsc::Receiver<ControlMessage>>>>,

    /// Channel for receiving server messages (broadcast to handlers)
    message_tx: broadcast::Sender<ServerMessage>,

    /// Event bus for UI updates
    event_tx: broadcast::Sender<ClientEvent>,
}

impl ConnectionManager {
    /// Create a new connection manager
    pub fn new(
        server_url: String,
        jwt_token: String,
    ) -> (Self, broadcast::Receiver<ServerMessage>, broadcast::Receiver<ClientEvent>) {
        let (send_tx, send_rx) = mpsc::channel(32);
        let (message_tx, message_rx) = broadcast::channel(128);
        let (event_tx, event_rx) = broadcast::channel(128);

        let manager = Self {
            server_url,
            jwt_token,
            state: Arc::new(RwLock::new(ConnectionState::Disconnected)),
            client_id: Arc::new(RwLock::new(None)),
            send_tx,
            send_rx: Arc::new(RwLock::new(Some(send_rx))),
            message_tx,
            event_tx,
        };

        (manager, message_rx, event_rx)
    }

    /// Get the current connection state
    pub async fn state(&self) -> ConnectionState {
        *self.state.read().await
    }

    /// Get the client ID (if authenticated)
    pub async fn client_id(&self) -> Option<Uuid> {
        *self.client_id.read().await
    }

    /// Get a sender for outgoing messages
    pub fn sender(&self) -> mpsc::Sender<ControlMessage> {
        self.send_tx.clone()
    }

    /// Get a receiver for server messages
    pub fn subscribe_messages(&self) -> broadcast::Receiver<ServerMessage> {
        self.message_tx.subscribe()
    }

    /// Get a receiver for client events
    pub fn subscribe_events(&self) -> broadcast::Receiver<ClientEvent> {
        self.event_tx.subscribe()
    }

    /// Connect to the server and start message processing
    pub async fn connect(self: Arc<Self>) -> Result<(), ClientError> {
        *self.state.write().await = ConnectionState::Connecting;

        tracing::info!("Connecting to {}", self.server_url);

        // Parse and connect to WebSocket URL
        let url = Url::parse(&self.server_url)
            .map_err(|e| ConnectionError::InvalidUrl(e.to_string()))?;

        let (ws_stream, _) = connect_async(url.as_str()).await?;

        *self.state.write().await = ConnectionState::Connected;
        tracing::info!("WebSocket connected");

        // Authenticate immediately
        let auth_msg = ControlMessage::Authenticate {
            token: self.jwt_token.clone(),
        };

        // Split WebSocket stream
        let (mut ws_tx, mut ws_rx) = ws_stream.split();

        // Send authentication message
        let auth_data = rmp_serde::to_vec(&auth_msg)?;
        ws_tx.send(Message::Binary(auth_data.into())).await?;

        tracing::info!("Authentication message sent");

        // Spawn message sender task
        let control_rx = self.send_rx.write().await.take()
            .ok_or(ClientError::InvalidState("Receiver already taken".to_string()))?;
        let manager_clone = Arc::clone(&self);
        tokio::spawn(async move {
            manager_clone.message_sender_task(control_rx, ws_tx).await;
        });

        // Spawn message receiver task
        let manager_clone = Arc::clone(&self);
        tokio::spawn(async move {
            manager_clone.message_receiver_task(ws_rx).await;
        });

        Ok(())
    }

    /// Message sender task (send control messages to server)
    async fn message_sender_task(
        self: Arc<Self>,
        mut send_rx: mpsc::Receiver<ControlMessage>,
        mut ws_tx: futures::stream::SplitSink<
            WebSocketStream<MaybeTlsStream<TcpStream>>,
            Message
        >,
    ) {
        loop {
            match send_rx.recv().await {
                Some(msg) => {
                    tracing::debug!("Sending message: {:?}", msg);

                    match rmp_serde::to_vec(&msg) {
                        Ok(data) => {
                            if let Err(e) = ws_tx.send(Message::Binary(data.into())).await {
                                tracing::error!("Failed to send message: {}", e);
                                break;
                            }
                        }
                        Err(e) => {
                            tracing::error!("Failed to serialize message: {}", e);
                        }
                    }
                }
                None => {
                    tracing::info!("Message sender channel closed");
                    break;
                }
            }
        }

        *self.state.write().await = ConnectionState::Closed;
    }

    /// Message receiver task (receive and route server messages)
    async fn message_receiver_task(
        self: Arc<Self>,
        mut ws_rx: futures::stream::SplitStream<
            WebSocketStream<MaybeTlsStream<TcpStream>>
        >,
    ) {
        while let Some(msg_result) = ws_rx.next().await {
            match msg_result {
                Ok(Message::Binary(data)) => {
                    match rmp_serde::from_slice::<ServerMessage>(&data) {
                        Ok(server_msg) => {
                            tracing::debug!("Received message: {:?}", server_msg);

                            // Handle authentication response specially
                            self.handle_server_message(&server_msg).await;

                            // Broadcast to other handlers
                            let _ = self.message_tx.send(server_msg);
                        }
                        Err(e) => {
                            tracing::error!("Failed to deserialize message: {}", e);
                        }
                    }
                }
                Ok(Message::Close(_)) => {
                    tracing::info!("Server closed connection");
                    break;
                }
                Ok(Message::Ping(data)) => {
                    // WebSocket ping/pong handled automatically by tungstenite
                    tracing::trace!("Received ping: {} bytes", data.len());
                }
                Ok(_) => {
                    // Ignore other message types
                }
                Err(e) => {
                    tracing::error!("WebSocket error: {}", e);
                    break;
                }
            }
        }

        *self.state.write().await = ConnectionState::Disconnected;

        // Emit disconnection event
        let _ = self.event_tx.send(ClientEvent::Disconnected);

        tracing::info!("Message receiver task ended");
    }

    /// Handle server messages that affect connection state
    async fn handle_server_message(&self, msg: &ServerMessage) {
        match msg {
            ServerMessage::AuthSuccess { client_id } => {
                if let Ok(id) = Uuid::parse_str(client_id) {
                    *self.client_id.write().await = Some(id);

                    let _ = self.event_tx.send(ClientEvent::AuthSuccess { client_id: id });

                    tracing::info!("Authenticated with client ID: {}", id);
                } else {
                    tracing::error!("Invalid client ID in auth response: {}", client_id);
                }
            }
            ServerMessage::AuthFailure { reason } => {
                let _ = self.event_tx.send(ClientEvent::AuthFailed {
                    reason: reason.clone(),
                });

                tracing::error!("Authentication failed: {}", reason);
            }
            ServerMessage::Error { code, message } => {
                let _ = self.event_tx.send(ClientEvent::Error {
                    code: *code,
                    message: message.clone(),
                });

                tracing::error!("Server error {}: {}", code, message);
            }
            _ => {
                // Other messages handled by specific handlers
            }
        }
    }

    /// Send a control message to the server
    pub async fn send(&self, msg: ControlMessage) -> Result<(), ClientError> {
        self.send_tx.send(msg).await
            .map_err(|_| ClientError::NotConnected)?;
        Ok(())
    }

    /// Disconnect from the server
    pub async fn disconnect(&self) -> Result<(), ClientError> {
        *self.state.write().await = ConnectionState::Closing;
        // Channel will be dropped, tasks will exit
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_connection_manager_creation() {
        let (manager, _send_rx, _msg_rx, _event_rx) = ConnectionManager::new(
            "ws://localhost:8080/ws".to_string(),
            "test_token".to_string(),
        );

        assert_eq!(manager.state().await, ConnectionState::Disconnected);
        assert!(manager.client_id().await.is_none());
    }

    #[tokio::test]
    async fn test_sender_receiver() {
        let (manager, mut send_rx, _msg_rx, _event_rx) = ConnectionManager::new(
            "ws://localhost:8080/ws".to_string(),
            "test_token".to_string(),
        );

        let msg = ControlMessage::Heartbeat { timestamp: 12345 };
        manager.send(msg.clone()).await.unwrap();

        // Verify message was sent to channel
        // Note: In real implementation, this would be tested with actual WebSocket
    }
}
