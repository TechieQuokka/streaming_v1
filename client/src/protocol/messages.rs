//! Protocol message definitions
//!
//! This module defines all control messages exchanged between client and server
//! via WebSocket using MessagePack encoding.
//!
//! The protocol follows a tagged enum pattern with a `type` field for
//! easy serialization/deserialization across languages.

use serde::{Deserialize, Serialize};

use crate::types::PriorityTier;

/// Messages sent from client to server
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ControlMessage {
    /// Authenticate with JWT token
    ///
    /// This must be the first message sent after WebSocket connection.
    /// The token should contain claims: `sub` (client_id), `priority`, `exp`.
    Authenticate {
        token: String,
    },

    /// Request to join the streaming queue
    ///
    /// The priority tier affects initial queue position but is balanced
    /// with wait-time bonuses to prevent starvation.
    JoinQueue {
        priority: PriorityTier,
    },

    /// Cancel queue request
    ///
    /// Removes the client from the queue. No response is sent.
    CancelQueue,

    /// Heartbeat keepalive message
    ///
    /// Clients must send this every 10 seconds to maintain connection.
    /// Server will disconnect after 15 seconds without heartbeat.
    Heartbeat {
        timestamp: u64,
    },

    /// Request reconnection with session token
    ///
    /// Used to resume a session within the 30-second grace period
    /// after disconnection.
    Reconnect {
        session_token: String,
    },

    /// WebRTC SDP offer
    ///
    /// Sent after receiving `StreamingReady` from server.
    Offer {
        sdp: String,
    },

    /// WebRTC ICE candidate
    ///
    /// Sent during ICE negotiation for NAT traversal.
    IceCandidate {
        candidate: String,
        sdp_mid: String,
        sdp_mline_index: u16,
    },
}

/// Messages sent from server to client
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerMessage {
    /// Authentication succeeded
    ///
    /// Returns the assigned client ID (UUID).
    AuthSuccess {
        client_id: String,
    },

    /// Authentication failed
    ///
    /// Connection will be closed after this message.
    AuthFailure {
        reason: String,
    },

    /// Confirmation of queue entry
    ///
    /// Sent in response to `JoinQueue`.
    QueueJoined {
        position: usize,
        eta_seconds: u64,
    },

    /// Queue position update
    ///
    /// Broadcast every 2 seconds to all queued clients.
    QueueUpdate {
        position: usize,
        eta_seconds: u64,
    },

    /// Queue request cancelled
    ///
    /// Sent in response to `CancelQueue`.
    QueueCancelled,

    /// Streaming slot is ready
    ///
    /// Client should initiate WebRTC connection by sending `Offer`.
    StreamingReady {
        session_id: String,
    },

    /// WebRTC SDP answer
    ///
    /// Server's response to client's `Offer`.
    Answer {
        sdp: String,
    },

    /// WebRTC ICE candidate
    ///
    /// Sent during ICE negotiation.
    IceCandidate {
        candidate: String,
        sdp_mid: String,
        sdp_mline_index: u16,
    },

    /// Reconnection succeeded
    ///
    /// Session has been restored. Media will resume shortly.
    ReconnectSuccess,

    /// Reconnection failed
    ///
    /// Grace period may have expired or token was invalid.
    ReconnectFailure {
        reason: String,
    },

    /// General error message
    ///
    /// Used for protocol errors, invalid requests, etc.
    Error {
        code: u32,
        message: String,
    },
}

impl ServerMessage {
    /// Create an error message with standard error codes
    pub fn error(code: ErrorCode, message: impl Into<String>) -> Self {
        ServerMessage::Error {
            code: code as u32,
            message: message.into(),
        }
    }

    /// Create an authentication failure message
    pub fn auth_failure(reason: impl Into<String>) -> Self {
        ServerMessage::AuthFailure {
            reason: reason.into(),
        }
    }

    /// Create a reconnection failure message
    pub fn reconnect_failure(reason: impl Into<String>) -> Self {
        ServerMessage::ReconnectFailure {
            reason: reason.into(),
        }
    }
}

/// Standard error codes (HTTP-style)
///
/// These codes help clients handle errors appropriately.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum ErrorCode {
    // Client errors (4xx)
    BadRequest = 400,
    Unauthorized = 401,
    Forbidden = 403,
    NotFound = 404,
    Conflict = 409,
    TooManyRequests = 429,

    // Server errors (5xx)
    InternalServerError = 500,
    ServiceUnavailable = 503,

    // Custom application errors (1xxx)
    QueueFull = 1001,
    SessionExpired = 1002,
    InvalidPriority = 1003,
    HeartbeatTimeout = 1004,
    WebRTCNegotiationFailed = 1005,
}

impl ErrorCode {
    /// Get a human-readable description of the error code
    pub fn description(&self) -> &'static str {
        match self {
            ErrorCode::BadRequest => "Bad Request",
            ErrorCode::Unauthorized => "Unauthorized",
            ErrorCode::Forbidden => "Forbidden",
            ErrorCode::NotFound => "Not Found",
            ErrorCode::Conflict => "Conflict",
            ErrorCode::TooManyRequests => "Too Many Requests",
            ErrorCode::InternalServerError => "Internal Server Error",
            ErrorCode::ServiceUnavailable => "Service Unavailable",
            ErrorCode::QueueFull => "Queue Full",
            ErrorCode::SessionExpired => "Session Expired",
            ErrorCode::InvalidPriority => "Invalid Priority",
            ErrorCode::HeartbeatTimeout => "Heartbeat Timeout",
            ErrorCode::WebRTCNegotiationFailed => "WebRTC Negotiation Failed",
        }
    }

    /// Check if this is a client error (4xx or 1xxx)
    pub fn is_client_error(&self) -> bool {
        matches!(
            self,
            ErrorCode::BadRequest
                | ErrorCode::Unauthorized
                | ErrorCode::Forbidden
                | ErrorCode::NotFound
                | ErrorCode::Conflict
                | ErrorCode::TooManyRequests
                | ErrorCode::QueueFull
                | ErrorCode::SessionExpired
                | ErrorCode::InvalidPriority
                | ErrorCode::HeartbeatTimeout
                | ErrorCode::WebRTCNegotiationFailed
        )
    }

    /// Check if this is a server error (5xx)
    pub fn is_server_error(&self) -> bool {
        matches!(
            self,
            ErrorCode::InternalServerError | ErrorCode::ServiceUnavailable
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_control_message_serialization() {
        let msg = ControlMessage::Authenticate {
            token: "test_token".to_string(),
        };

        // Serialize to MessagePack
        let encoded = rmp_serde::to_vec(&msg).expect("Failed to encode");

        // Deserialize back
        let decoded: ControlMessage = rmp_serde::from_slice(&encoded).expect("Failed to decode");

        match decoded {
            ControlMessage::Authenticate { token } => {
                assert_eq!(token, "test_token");
            }
            _ => panic!("Wrong message type"),
        }
    }

    #[test]
    fn test_server_message_serialization() {
        let msg = ServerMessage::QueueJoined {
            position: 5,
            eta_seconds: 120,
        };

        let encoded = rmp_serde::to_vec(&msg).expect("Failed to encode");
        let decoded: ServerMessage = rmp_serde::from_slice(&encoded).expect("Failed to decode");

        match decoded {
            ServerMessage::QueueJoined {
                position,
                eta_seconds,
            } => {
                assert_eq!(position, 5);
                assert_eq!(eta_seconds, 120);
            }
            _ => panic!("Wrong message type"),
        }
    }

    #[test]
    fn test_priority_tier_serialization() {
        let msg = ControlMessage::JoinQueue {
            priority: PriorityTier::High,
        };

        let encoded = rmp_serde::to_vec(&msg).expect("Failed to encode");
        let decoded: ControlMessage = rmp_serde::from_slice(&encoded).expect("Failed to decode");

        match decoded {
            ControlMessage::JoinQueue { priority } => {
                assert_eq!(priority, PriorityTier::High);
            }
            _ => panic!("Wrong message type"),
        }
    }

    #[test]
    fn test_error_code_properties() {
        assert!(ErrorCode::BadRequest.is_client_error());
        assert!(ErrorCode::Unauthorized.is_client_error());
        assert!(ErrorCode::QueueFull.is_client_error());

        assert!(ErrorCode::InternalServerError.is_server_error());
        assert!(ErrorCode::ServiceUnavailable.is_server_error());

        assert!(!ErrorCode::BadRequest.is_server_error());
        assert!(!ErrorCode::InternalServerError.is_client_error());
    }

    #[test]
    fn test_error_message_creation() {
        let msg = ServerMessage::error(ErrorCode::QueueFull, "Queue at capacity");

        match msg {
            ServerMessage::Error { code, message } => {
                assert_eq!(code, 1001);
                assert_eq!(message, "Queue at capacity");
            }
            _ => panic!("Wrong message type"),
        }
    }

    #[test]
    fn test_json_compatibility() {
        // Test that messages can also be serialized to JSON for debugging
        let msg = ServerMessage::AuthSuccess {
            client_id: "550e8400-e29b-41d4-a716-446655440000".to_string(),
        };

        let json = serde_json::to_string(&msg).expect("Failed to serialize to JSON");
        assert!(json.contains("auth_success"));
        assert!(json.contains("client_id"));
    }
}
