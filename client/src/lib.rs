//! Streaming Client - WebRTC Media Receiver with Queue Management
//!
//! This library implements a high-performance streaming client with:
//! - WebSocket control channel (authentication, queue management)
//! - WebRTC media channel (low-latency video/audio reception)
//! - Jitter buffering for smooth playback
//! - Adaptive heartbeat with network-aware intervals
//! - Reconnection with 30-second grace period and ICE restart
//! - Hardware-accelerated decoding (platform-specific)
//!
//! ## Architecture
//!
//! Based on comprehensive analysis from rust-expert and streaming-architect agents:
//!
//! ### Key Improvements from Original Design:
//! 1. **No circular Arc references** - Uses message-passing pattern
//! 2. **Jitter buffer** - 50-200ms adaptive buffering for smooth playback
//! 3. **NACK/PLI support** - Packet loss recovery and keyframe requests
//! 4. **ICE restart** - Network transition handling
//! 5. **Adaptive heartbeat** - Battery-friendly intervals (30s idle, 15s streaming)
//! 6. **Resource limits** - Bounded memory usage
//! 7. **Proper task lifecycle** - Clean shutdown with JoinHandles
//!
//! ## Example Usage
//!
//! ```no_run
//! use streaming_v1_client::StreamingClient;
//! use streaming_v1_client::types::PriorityTier;
//!
//! #[tokio::main]
//! async fn main() -> anyhow::Result<()> {
//!     // Create client
//!     let client = StreamingClient::builder()
//!         .server_url("ws://localhost:8080/ws")
//!         .jwt_token("your_jwt_token")
//!         .build()?;
//!
//!     // Connect and authenticate
//!     client.connect().await?;
//!
//!     // Join queue
//!     client.join_queue(PriorityTier::High).await?;
//!
//!     // Stream will automatically start when slot is available
//!     // Client handles all WebRTC negotiation internally
//!
//!     Ok(())
//! }
//! ```

pub mod client;
pub mod protocol;
pub mod types;
pub mod ui;

// Re-export commonly used types
pub use client::{
    ConnectionManager, QueueHandler, WebRTCHandler, MediaPlayer,
    HeartbeatSender, ReconnectionManager, StreamingClient,
};

pub use protocol::{ControlMessage, ServerMessage};

pub use types::{
    events::ClientEvent,
    error::{ClientError, ConnectionError, MediaError},
    state::{ClientState, ConnectionState},
    config::ClientConfig,
};
