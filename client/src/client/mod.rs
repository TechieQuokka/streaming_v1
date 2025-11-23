//! Client components
//!
//! This module contains all client-side components following the
//! message-passing architecture recommended by rust-expert to avoid
//! circular Arc references.

pub mod connection;
pub mod queue;
pub mod webrtc;
pub mod heartbeat;
pub mod reconnection;
pub mod streaming_client;

pub use connection::ConnectionManager;
pub use queue::QueueHandler;
pub use webrtc::WebRTCHandler;
pub use heartbeat::HeartbeatSender;
pub use reconnection::ReconnectionManager;
pub use streaming_client::StreamingClient;

// Placeholder for MediaPlayer (requires platform-specific implementation)
pub struct MediaPlayer;
