use std::sync::Arc;
use std::time::Instant;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, broadcast, RwLock};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use futures::{StreamExt, SinkExt};
use uuid::Uuid;
use bytes::Bytes;

use crate::protocol::messages::{ControlMessage, ServerMessage};
use crate::types::{
    client::{ClientId, ClientHandle, PriorityTier},
    error::{StreamingError, AuthError, ConnectionError},
};
use crate::server::{queue::QueueManager, heartbeat::HeartbeatMonitor, session::SessionManager};
use crate::utils::jwt;

/// Connection manager for handling WebSocket connections
pub struct ConnectionManager {
    /// Queue manager reference
    queue_manager: Arc<QueueManager>,

    /// Heartbeat monitor reference
    heartbeat_monitor: Arc<HeartbeatMonitor>,

    /// Session manager reference
    session_manager: Arc<SessionManager>,

    /// JWT secret for authentication
    jwt_secret: String,

    /// System event bus
    ///
    /// Reserved for future use: will be used to broadcast system-wide events
    /// such as connection status changes, queue state updates, and metrics.
    #[allow(dead_code)]
    event_bus: broadcast::Sender<ServerMessage>,
}

impl ConnectionManager {
    pub fn new(
        queue_manager: Arc<QueueManager>,
        heartbeat_monitor: Arc<HeartbeatMonitor>,
        session_manager: Arc<SessionManager>,
        jwt_secret: String,
    ) -> (Self, broadcast::Receiver<ServerMessage>) {
        let (event_tx, event_rx) = broadcast::channel(1024);

        (
            Self {
                queue_manager,
                heartbeat_monitor,
                session_manager,
                jwt_secret,
                event_bus: event_tx,
            },
            event_rx,
        )
    }

    /// Start the WebSocket listener
    pub async fn start_listener(
        self: Arc<Self>,
        listener: TcpListener,
    ) -> Result<(), StreamingError> {
        tracing::info!("Connection manager listening...");

        loop {
            match listener.accept().await {
                Ok((stream, addr)) => {
                    tracing::debug!("New connection from {}", addr);
                    let manager = Arc::clone(&self);

                    tokio::spawn(async move {
                        if let Err(e) = manager.handle_connection(stream).await {
                            tracing::error!("Connection error from {}: {}", addr, e);
                        }
                    });
                }
                Err(e) => {
                    tracing::error!("Failed to accept connection: {}", e);
                }
            }
        }
    }

    /// Handle a single WebSocket connection
    async fn handle_connection(&self, stream: TcpStream) -> Result<(), StreamingError> {
        // Upgrade to WebSocket
        let ws_stream = accept_async(stream).await?;
        let (mut ws_tx, mut ws_rx) = ws_stream.split();

        // Create client channel for sending messages
        let (client_tx, mut client_rx) = mpsc::channel::<ServerMessage>(32);

        let mut client_id: Option<ClientId> = None;
        let mut authenticated = false;

        loop {
            tokio::select! {
                // Receive from client
                Some(msg_result) = ws_rx.next() => {
                    match msg_result {
                        Ok(Message::Binary(data)) => {
                            // Validate message size to prevent DoS attacks
                            // Maximum message size: 64KB (sufficient for control messages)
                            const MAX_MESSAGE_SIZE: usize = 64 * 1024;

                            if data.len() > MAX_MESSAGE_SIZE {
                                tracing::warn!(
                                    "Received oversized message: {} bytes (max: {})",
                                    data.len(),
                                    MAX_MESSAGE_SIZE
                                );
                                let error_msg = ServerMessage::Error {
                                    code: 400,
                                    message: format!(
                                        "Message too large: {} bytes (max: {} bytes)",
                                        data.len(),
                                        MAX_MESSAGE_SIZE
                                    ),
                                };
                                let _ = self.send_message(&mut ws_tx, error_msg).await;
                                continue;
                            }

                            // Deserialize MessagePack
                            match rmp_serde::from_slice::<ControlMessage>(&data) {
                                Ok(control_msg) => {
                                    match self.handle_control_message(
                                        control_msg,
                                        &mut client_id,
                                        &mut authenticated,
                                        &client_tx,
                                    ).await {
                                        Ok(()) => {},
                                        Err(e) => {
                                            tracing::error!("Error handling message: {}", e);
                                            let error_msg = ServerMessage::Error {
                                                code: 500,
                                                message: e.to_string(),
                                            };
                                            let _ = self.send_message(&mut ws_tx, error_msg).await;
                                        }
                                    }
                                }
                                Err(e) => {
                                    tracing::warn!("Failed to deserialize message: {}", e);
                                    let error_msg = ServerMessage::Error {
                                        code: 400,
                                        message: format!("Invalid message format: {}", e),
                                    };
                                    let _ = self.send_message(&mut ws_tx, error_msg).await;
                                }
                            }
                        }
                        Ok(Message::Close(_)) => {
                            tracing::debug!("Client closed connection");
                            break;
                        }
                        Ok(Message::Ping(data)) => {
                            let _ = ws_tx.send(Message::Pong(data)).await;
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

                // Send to client
                Some(server_msg) = client_rx.recv() => {
                    if let Err(e) = self.send_message(&mut ws_tx, server_msg).await {
                        tracing::error!("Failed to send message: {}", e);
                        break;
                    }
                }

                else => {
                    break;
                }
            }
        }

        // Cleanup on disconnect
        if let Some(id) = client_id {
            tracing::debug!("Cleaning up client {}", id);
            self.heartbeat_monitor.unregister(id);
            // Queue manager will handle cleanup via cancellation
        }

        Ok(())
    }

    /// Handle a control message from the client
    async fn handle_control_message(
        &self,
        msg: ControlMessage,
        client_id: &mut Option<ClientId>,
        authenticated: &mut bool,
        client_tx: &mpsc::Sender<ServerMessage>,
    ) -> Result<(), StreamingError> {
        match msg {
            ControlMessage::Authenticate { token } => {
                self.handle_authenticate(token, client_id, authenticated, client_tx).await
            }
            _ if !*authenticated => {
                // All other messages require authentication
                client_tx.send(ServerMessage::Error {
                    code: 401,
                    message: "Not authenticated".to_string(),
                }).await?;
                Ok(())
            }
            ControlMessage::JoinQueue { priority } => {
                self.handle_join_queue(*client_id, priority, client_tx).await
            }
            ControlMessage::CancelQueue => {
                self.handle_cancel_queue(*client_id).await
            }
            ControlMessage::Heartbeat { timestamp: _ } => {
                if let Some(id) = client_id {
                    self.heartbeat_monitor.record_heartbeat(*id).await;
                }
                Ok(())
            }
            ControlMessage::Offer { sdp } => {
                self.handle_offer(*client_id, sdp, client_tx).await
            }
            ControlMessage::IceCandidate { candidate, sdp_mid, sdp_mline_index } => {
                self.handle_ice_candidate(*client_id, candidate, sdp_mid, sdp_mline_index, client_tx).await
            }
            ControlMessage::Reconnect { session_token } => {
                self.handle_reconnect(*client_id, session_token, client_tx).await
            }
        }
    }

    /// Handle authentication
    async fn handle_authenticate(
        &self,
        token: String,
        client_id: &mut Option<ClientId>,
        authenticated: &mut bool,
        client_tx: &mpsc::Sender<ServerMessage>,
    ) -> Result<(), StreamingError> {
        match jwt::verify_token(&token, &self.jwt_secret) {
            Ok(claims) => {
                let id = Uuid::parse_str(&claims.sub)
                    .unwrap_or_else(|_| Uuid::new_v4());

                *client_id = Some(id);
                *authenticated = true;

                // Register with heartbeat monitor
                self.heartbeat_monitor.register(id);

                client_tx.send(ServerMessage::AuthSuccess {
                    client_id: id.to_string(),
                }).await?;

                tracing::info!("Client {} authenticated", id);
                Ok(())
            }
            Err(e) => {
                client_tx.send(ServerMessage::AuthFailure {
                    reason: e.to_string(),
                }).await?;
                Err(StreamingError::Auth(e))
            }
        }
    }

    /// Handle queue join request
    async fn handle_join_queue(
        &self,
        client_id: Option<ClientId>,
        priority: PriorityTier,
        client_tx: &mpsc::Sender<ServerMessage>,
    ) -> Result<(), StreamingError> {
        let id = client_id.ok_or(AuthError::NotAuthenticated)?;

        let handle = ClientHandle {
            id,
            priority,
            sender: client_tx.clone(),
            heartbeat: Arc::new(RwLock::new(Instant::now())),
        };

        match self.queue_manager.enqueue(handle).await {
            Ok(position) => {
                tracing::info!("Client {} joined queue at position {}", id, position.position);
                Ok(())
            }
            Err(e) => {
                client_tx.send(ServerMessage::Error {
                    code: 500,
                    message: format!("Failed to join queue: {}", e),
                }).await?;
                Err(e.into())
            }
        }
    }

    /// Handle queue cancellation
    async fn handle_cancel_queue(
        &self,
        client_id: Option<ClientId>,
    ) -> Result<(), StreamingError> {
        let id = client_id.ok_or(AuthError::NotAuthenticated)?;

        self.queue_manager.cancel(id).await?;
        tracing::info!("Client {} cancelled queue", id);
        Ok(())
    }

    /// Validate SDP for security and correctness
    fn validate_sdp(&self, sdp: &str) -> Result<(), StreamingError> {
        // Size limit (16KB as per spec)
        const MAX_SDP_SIZE: usize = 16 * 1024;
        if sdp.len() > MAX_SDP_SIZE {
            return Err(ConnectionError::SdpTooLarge.into());
        }

        // Must start with version
        if !sdp.starts_with("v=0") && !sdp.starts_with("v=") {
            return Err(ConnectionError::InvalidSdp("Missing or invalid version".to_string()).into());
        }

        // Prevent directory traversal or null bytes
        if sdp.contains("../") || sdp.contains('\0') {
            return Err(ConnectionError::InvalidSdp("Malicious content detected".to_string()).into());
        }

        // Basic structure validation - must have media section
        if !sdp.contains("m=") {
            return Err(ConnectionError::InvalidSdp("No media sections".to_string()).into());
        }

        // Must have origin line
        if !sdp.contains("o=") {
            return Err(ConnectionError::InvalidSdp("Missing origin line".to_string()).into());
        }

        // Must have session name
        if !sdp.contains("s=") {
            return Err(ConnectionError::InvalidSdp("Missing session name".to_string()).into());
        }

        Ok(())
    }

    /// Handle WebRTC Offer from client
    async fn handle_offer(
        &self,
        client_id: Option<ClientId>,
        sdp: String,
        client_tx: &mpsc::Sender<ServerMessage>,
    ) -> Result<(), StreamingError> {
        let id = client_id.ok_or(AuthError::NotAuthenticated)?;

        tracing::debug!("Received WebRTC Offer from client {}", id);
        tracing::trace!("SDP Offer: {}", sdp);

        // Validate SDP before processing
        if let Err(e) = self.validate_sdp(&sdp) {
            tracing::warn!("Invalid SDP from client {}: {}", id, e);
            client_tx.send(ServerMessage::Error {
                code: 400,
                message: format!("Invalid SDP: {}", e),
            }).await?;
            return Err(e);
        }

        // Process the offer and generate an answer via SessionManager
        match self.session_manager.handle_offer(id, sdp, client_tx.clone()).await {
            Ok(answer_sdp) => {
                // Send the SDP answer back to the client
                client_tx.send(ServerMessage::Answer {
                    sdp: answer_sdp,
                }).await?;

                tracing::info!("Sent WebRTC Answer to client {}", id);
                Ok(())
            }
            Err(e) => {
                tracing::error!("Failed to process WebRTC offer for client {}: {}", id, e);
                client_tx.send(ServerMessage::Error {
                    code: 500,
                    message: format!("WebRTC negotiation failed: {}", e),
                }).await?;
                Err(e)
            }
        }
    }

    /// Handle ICE Candidate from client
    async fn handle_ice_candidate(
        &self,
        client_id: Option<ClientId>,
        candidate: String,
        sdp_mid: String,
        sdp_mline_index: u16,
        _client_tx: &mpsc::Sender<ServerMessage>,
    ) -> Result<(), StreamingError> {
        let id = client_id.ok_or(AuthError::NotAuthenticated)?;

        tracing::debug!(
            "Received ICE Candidate from client {} (mid: {}, index: {})",
            id, sdp_mid, sdp_mline_index
        );
        tracing::trace!("ICE Candidate: {}", candidate);

        // Add ICE candidate to the peer connection via SessionManager
        match self.session_manager.add_ice_candidate(id, candidate, sdp_mid, sdp_mline_index).await {
            Ok(()) => {
                tracing::debug!("Added ICE candidate for client {}", id);
                Ok(())
            }
            Err(e) => {
                tracing::warn!("Failed to add ICE candidate for client {}: {}", id, e);
                // Don't treat ICE candidate failures as fatal
                Ok(())
            }
        }
    }

    /// Handle Reconnect request from client
    async fn handle_reconnect(
        &self,
        client_id: Option<ClientId>,
        session_token: String,
        client_tx: &mpsc::Sender<ServerMessage>,
    ) -> Result<(), StreamingError> {
        let id = client_id.ok_or(AuthError::NotAuthenticated)?;

        tracing::info!("Reconnect request from client {} with token {}", id, session_token);

        // Parse session token
        let token = Uuid::parse_str(&session_token)
            .map_err(|e| StreamingError::Auth(AuthError::InvalidToken(e.to_string())))?;

        // Attempt reconnection via SessionManager
        match self.session_manager.reconnect(id, token).await {
            Ok(()) => {
                client_tx.send(ServerMessage::ReconnectSuccess).await?;
                tracing::info!("Client {} reconnected successfully", id);
                Ok(())
            }
            Err(e) => {
                client_tx.send(ServerMessage::ReconnectFailure {
                    reason: e.to_string(),
                }).await?;
                Err(e)
            }
        }
    }

    /// Send a message to the client
    async fn send_message<S>(
        &self,
        ws_tx: &mut S,
        msg: ServerMessage,
    ) -> Result<(), StreamingError>
    where
        S: SinkExt<Message> + Unpin,
        S::Error: std::error::Error + Send + Sync + 'static,
    {
        let data = rmp_serde::to_vec(&msg)?;
        ws_tx.send(Message::Binary(Bytes::from(data)))
            .await
            .map_err(|e| StreamingError::Io(
                std::io::Error::new(std::io::ErrorKind::Other, e.to_string())
            ))?;
        Ok(())
    }
}
