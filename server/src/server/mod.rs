//! Server components
//!
//! This module contains the core server components:
//! - Connection Manager: WebSocket connection handling and authentication
//! - Queue Manager: Priority-based client queuing
//! - Session Manager: Streaming session lifecycle management
//! - Heartbeat Monitor: Connection health monitoring
//! - Media Broadcaster: SFU-style media distribution

pub mod broadcaster;
pub mod connection;
pub mod heartbeat;
pub mod queue;
pub mod session;

pub use broadcaster::MediaBroadcaster;
pub use connection::ConnectionManager;
pub use heartbeat::{HeartbeatCallback, HeartbeatConfig, HeartbeatMonitor};
pub use queue::{QueueConfig, QueueManager};
pub use session::{SessionManager, SessionStats};
