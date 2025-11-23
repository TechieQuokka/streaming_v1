//! Protocol definitions shared with server
//!
//! Note: These types are copied from server/src/protocol/messages.rs
//! In production, consider making this a shared crate to avoid duplication

mod messages;

pub use messages::{ControlMessage, ServerMessage, ErrorCode};
