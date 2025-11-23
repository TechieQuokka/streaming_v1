//! Error types for the streaming server
//!
//! This module defines all error types using `thiserror` for idiomatic Rust error handling.
//! Each subsystem has its own error type for clear error propagation.

use thiserror::Error;

/// Top-level result type for server operations
pub type Result<T> = std::result::Result<T, ServerError>;

/// Streaming error type (alias for ServerError)
pub type StreamingError = ServerError;

/// Main server error type
#[derive(Debug, Error)]
pub enum ServerError {
    #[error("Queue error: {0}")]
    Queue(#[from] QueueError),

    #[error("Session error: {0}")]
    Session(#[from] SessionError),

    #[error("Connection error: {0}")]
    Connection(#[from] ConnectionError),

    #[error("Authentication error: {0}")]
    Auth(#[from] AuthError),

    #[error("WebRTC error: {0}")]
    WebRTC(String),

    #[error("Media error: {0}")]
    Media(#[from] MediaError),

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Serialization error: {0}")]
    Serialization(String),

    #[error("Internal error: {0}")]
    Internal(String),
}

/// Queue-specific errors
#[derive(Debug, Error)]
pub enum QueueError {
    #[error("Client {0} not found in queue")]
    ClientNotFound(uuid::Uuid),

    #[error("Queue is full (max capacity: {0})")]
    QueueFull(usize),

    #[error("Client {0} already in queue")]
    AlreadyInQueue(uuid::Uuid),

    #[error("Invalid priority tier: {0}")]
    InvalidPriority(u8),

    #[error("Queue operation failed: {0}")]
    OperationFailed(String),
}

/// Session management errors
#[derive(Debug, Error)]
pub enum SessionError {
    #[error("No streaming slots available (max: {max})")]
    NoSlotsAvailable { max: usize },

    #[error("Client {0} not found")]
    NotFound(uuid::Uuid),

    #[error("Session {0} not found")]
    SessionNotFound(uuid::Uuid),

    #[error("Grace period expired")]
    GracePeriodExpired,

    #[error("Invalid session token")]
    InvalidToken,

    #[error("Peer connection failed: {0}")]
    PeerConnectionFailed(String),

    #[error("Session operation failed: {0}")]
    OperationFailed(String),
}

/// Connection/WebSocket errors
#[derive(Debug, Error)]
pub enum ConnectionError {
    #[error("WebSocket error: {0}")]
    WebSocket(String),

    #[error("Client {0} not connected")]
    NotConnected(uuid::Uuid),

    #[error("Connection closed by peer")]
    ClosedByPeer,

    #[error("Message send failed: {0}")]
    SendFailed(String),

    #[error("Message receive failed: {0}")]
    ReceiveFailed(String),

    #[error("Heartbeat timeout for client {0}")]
    HeartbeatTimeout(uuid::Uuid),

    #[error("SDP too large (max 16KB)")]
    SdpTooLarge,

    #[error("Invalid SDP: {0}")]
    InvalidSdp(String),
}

/// Authentication errors
#[derive(Debug, Error)]
pub enum AuthError {
    #[error("Invalid JWT token: {0}")]
    InvalidToken(String),

    #[error("Token creation failed: {0}")]
    TokenCreationFailed(String),

    #[error("Token expired")]
    TokenExpired,

    #[error("Invalid signature")]
    InvalidSignature,

    #[error("Invalid priority: {0}")]
    InvalidPriority(u8),

    #[error("Missing required claim: {0}")]
    MissingClaim(String),

    #[error("Not authenticated")]
    NotAuthenticated,

    #[error("Unauthorized")]
    Unauthorized,
}

/// Media streaming errors
#[derive(Debug, Error)]
pub enum MediaError {
    #[error("Media source error: {0}")]
    SourceError(String),

    #[error("End of stream")]
    EndOfStream,

    #[error("Already broadcasting")]
    AlreadyBroadcasting,

    #[error("Codec error: {0}")]
    CodecError(String),

    #[error("RTP packet error: {0}")]
    RtpError(String),

    #[error("Track creation failed: {0}")]
    TrackCreationFailed(String),
}

// Implement From for serialization errors
impl From<rmp_serde::encode::Error> for ServerError {
    fn from(err: rmp_serde::encode::Error) -> Self {
        ServerError::Serialization(err.to_string())
    }
}

impl From<rmp_serde::decode::Error> for ServerError {
    fn from(err: rmp_serde::decode::Error) -> Self {
        ServerError::Serialization(err.to_string())
    }
}

impl From<serde_json::Error> for ServerError {
    fn from(err: serde_json::Error) -> Self {
        ServerError::Serialization(err.to_string())
    }
}

impl<T> From<tokio::sync::mpsc::error::SendError<T>> for ServerError {
    fn from(err: tokio::sync::mpsc::error::SendError<T>) -> Self {
        ServerError::Internal(format!("Channel send error: {}", err))
    }
}

impl From<tokio_tungstenite::tungstenite::Error> for ServerError {
    fn from(err: tokio_tungstenite::tungstenite::Error) -> Self {
        ServerError::Connection(ConnectionError::WebSocket(err.to_string()))
    }
}

// Convert WebRTC errors to ServerError
impl From<webrtc::Error> for ServerError {
    fn from(err: webrtc::Error) -> Self {
        ServerError::WebRTC(err.to_string())
    }
}

impl From<webrtc::Error> for SessionError {
    fn from(err: webrtc::Error) -> Self {
        SessionError::PeerConnectionFailed(err.to_string())
    }
}
