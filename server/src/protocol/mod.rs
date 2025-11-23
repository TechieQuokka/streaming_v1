//! Protocol definitions for client-server communication
//!
//! This module contains message format definitions and serialization logic.

pub mod messages;

pub use messages::{ControlMessage, ErrorCode, ServerMessage};
