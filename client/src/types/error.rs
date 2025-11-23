//! Error types for the streaming client

use thiserror::Error;
use std::io;

/// Main client error type
#[derive(Error, Debug)]
pub enum ClientError {
    #[error("Connection error: {0}")]
    Connection(#[from] ConnectionError),

    #[error("Authentication error: {0}")]
    Auth(#[from] AuthError),

    #[error("Media error: {0}")]
    Media(#[from] MediaError),

    #[error("Queue error: {0}")]
    Queue(String),

    #[error("WebRTC error: {0}")]
    WebRTC(String),

    #[error("I/O error: {0}")]
    Io(#[from] io::Error),

    #[error("Serialization error: {0}")]
    Serialization(String),

    #[error("Invalid state: {0}")]
    InvalidState(String),

    #[error("Timeout: {0}")]
    Timeout(String),

    #[error("Not connected")]
    NotConnected,

    #[error("{0}")]
    Other(String),
}

/// Connection-related errors
#[derive(Error, Debug)]
pub enum ConnectionError {
    #[error("WebSocket error: {0}")]
    WebSocket(String),

    #[error("Connection closed")]
    Closed,

    #[error("Connection timeout")]
    Timeout,

    #[error("Invalid URL: {0}")]
    InvalidUrl(String),

    #[error("Network error: {0}")]
    Network(String),

    #[error("Message too large: {0} bytes")]
    MessageTooLarge(usize),

    #[error("SDP validation failed: {0}")]
    InvalidSdp(String),
}

/// Authentication errors
#[derive(Error, Debug)]
pub enum AuthError {
    #[error("Invalid token: {0}")]
    InvalidToken(String),

    #[error("Token expired")]
    TokenExpired,

    #[error("Authentication failed: {0}")]
    Failed(String),

    #[error("Not authenticated")]
    NotAuthenticated,
}

/// Media-related errors
#[derive(Error, Debug)]
pub enum MediaError {
    #[error("Decoder error: {0}")]
    Decoder(String),

    #[error("Playback error: {0}")]
    Playback(String),

    #[error("Unsupported codec: {0}")]
    UnsupportedCodec(String),

    #[error("Buffer overflow")]
    BufferOverflow,

    #[error("No video track")]
    NoVideoTrack,

    #[error("No audio track")]
    NoAudioTrack,

    #[error("Audio/video synchronization error")]
    SyncError,
}

// Conversion implementations
impl From<tokio_tungstenite::tungstenite::Error> for ConnectionError {
    fn from(err: tokio_tungstenite::tungstenite::Error) -> Self {
        ConnectionError::WebSocket(err.to_string())
    }
}

impl From<tokio_tungstenite::tungstenite::Error> for ClientError {
    fn from(err: tokio_tungstenite::tungstenite::Error) -> Self {
        ClientError::Connection(ConnectionError::from(err))
    }
}

impl From<rmp_serde::encode::Error> for ClientError {
    fn from(err: rmp_serde::encode::Error) -> Self {
        ClientError::Serialization(err.to_string())
    }
}

impl From<rmp_serde::decode::Error> for ClientError {
    fn from(err: rmp_serde::decode::Error) -> Self {
        ClientError::Serialization(err.to_string())
    }
}

impl From<webrtc::Error> for ClientError {
    fn from(err: webrtc::Error) -> Self {
        ClientError::WebRTC(err.to_string())
    }
}
