//! Streaming Server - 1:N Video/Audio Streaming with Priority Queue
//!
//! This library implements a high-performance streaming server with:
//! - Priority-based queue management (VIP, High, Normal, Low tiers)
//! - WebRTC-based low-latency media streaming (<500ms)
//! - Heartbeat monitoring with automatic timeout detection
//! - 30-second reconnection grace period
//! - Up to 3 concurrent streaming slots
//!
//! ## Architecture Overview
//!
//! The server is organized into several key components:
//!
//! - **Queue Manager**: Manages client queuing with hybrid priority scoring
//! - **Session Manager**: Handles active streaming sessions (Phase 2)
//! - **Connection Manager**: WebSocket connections and authentication (Phase 2)
//! - **Media Broadcaster**: SFU-style media distribution (Phase 2)
//! - **Heartbeat Monitor**: Connection health monitoring
//!
//! ## Example Usage
//!
//! ```no_run
//! use streaming_v1::server::{QueueManager, HeartbeatMonitor};
//! use streaming_v1::types::{ClientHandle, PriorityTier};
//! use tokio::sync::{mpsc, broadcast};
//! use std::sync::Arc;
//! use uuid::Uuid;
//!
//! #[tokio::main]
//! async fn main() {
//!     // Create event bus
//!     let (event_tx, _event_rx) = broadcast::channel(1024);
//!
//!     // Initialize components
//!     let queue_manager = Arc::new(QueueManager::new(event_tx.clone()));
//!     let heartbeat_monitor = Arc::new(HeartbeatMonitor::new());
//!
//!     // Start background tasks
//!     tokio::spawn(queue_manager.clone().start_position_broadcast());
//!     tokio::spawn(heartbeat_monitor.clone().start());
//!
//!     // Example: Enqueue a client
//!     let (tx, _rx) = mpsc::channel(32);
//!     let client = ClientHandle::new(
//!         Uuid::new_v4(),
//!         PriorityTier::High,
//!         tx
//!     );
//!
//!     let position = queue_manager.enqueue(client).await.unwrap();
//!     println!("Client queued at position {}", position.position);
//! }
//! ```

// Public API exports
pub mod media;
pub mod protocol;
pub mod server;
pub mod types;
pub mod utils;

// Re-export commonly used types
pub use protocol::{ControlMessage, ServerMessage};
pub use server::{
    ConnectionManager, HeartbeatMonitor, MediaBroadcaster, QueueManager, SessionManager,
};
pub use types::{
    client::{ClientHandle, ClientId, PriorityTier},
    queue::{QueueEvent, QueuePosition, QueuedClient},
    session::{SessionEvent, StreamingSession},
    error::StreamingError,
};
pub use utils::{config::ServerConfig, jwt};
