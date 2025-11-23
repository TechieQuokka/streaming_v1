//! Core type definitions for the streaming server
//!
//! This module exports all the fundamental types used throughout the server:
//! - Client handles and priority tiers
//! - Queue structures and events
//! - Session management types
//! - Error types

pub mod client;
pub mod error;
pub mod queue;
pub mod session;

// Re-export commonly used types for convenience
pub use client::{ClientHandle, ClientId, PriorityTier};
pub use error::{
    AuthError, ConnectionError, MediaError, QueueError, Result, ServerError, SessionError,
};
pub use queue::{QueueEvent, QueuePosition, QueuedClient};
pub use session::{GraceSession, SessionEvent, SessionMetrics, StreamingSession};
