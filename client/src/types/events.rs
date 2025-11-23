//! Client event types for UI updates

use uuid::Uuid;
use crate::types::PriorityTier;

/// Events emitted by the client for UI updates
#[derive(Debug, Clone)]
pub enum ClientEvent {
    // Connection events
    Connected {
        client_id: Uuid,
    },
    Disconnected,
    Reconnecting {
        attempt: usize,
    },
    ReconnectSuccess,
    ReconnectFailed {
        reason: String,
    },

    // Authentication events
    AuthSuccess {
        client_id: Uuid,
    },
    AuthFailed {
        reason: String,
    },

    // Queue events
    QueueJoinRequested {
        priority: PriorityTier,
    },
    QueueJoined {
        position: usize,
        eta_seconds: u64,
    },
    QueuePositionUpdated {
        position: usize,
        eta_seconds: u64,
    },
    QueueCancelled,
    QueuePromoted {
        session_id: Uuid,
    },

    // Media events
    StreamingReady {
        session_id: Uuid,
    },
    StreamStarted,
    StreamEnded,
    BufferingStarted,
    BufferingEnded,

    // Quality events
    QualityChanged {
        bitrate_kbps: u32,
        resolution: String,
    },
    PacketLossDetected {
        loss_rate: f64,
    },

    // Error events
    Error {
        code: u32,
        message: String,
    },
    Warning {
        message: String,
    },
}

impl ClientEvent {
    /// Check if this is a critical error event
    pub fn is_error(&self) -> bool {
        matches!(
            self,
            ClientEvent::Error { .. }
                | ClientEvent::AuthFailed { .. }
                | ClientEvent::ReconnectFailed { .. }
        )
    }

    /// Check if this is a connection state change
    pub fn is_connection_event(&self) -> bool {
        matches!(
            self,
            ClientEvent::Connected { .. }
                | ClientEvent::Disconnected
                | ClientEvent::Reconnecting { .. }
                | ClientEvent::ReconnectSuccess
                | ClientEvent::ReconnectFailed { .. }
        )
    }

    /// Check if this is a queue-related event
    pub fn is_queue_event(&self) -> bool {
        matches!(
            self,
            ClientEvent::QueueJoinRequested { .. }
                | ClientEvent::QueueJoined { .. }
                | ClientEvent::QueuePositionUpdated { .. }
                | ClientEvent::QueueCancelled
                | ClientEvent::QueuePromoted { .. }
        )
    }

    /// Check if this is a media-related event
    pub fn is_media_event(&self) -> bool {
        matches!(
            self,
            ClientEvent::StreamingReady { .. }
                | ClientEvent::StreamStarted
                | ClientEvent::StreamEnded
                | ClientEvent::BufferingStarted
                | ClientEvent::BufferingEnded
        )
    }
}
