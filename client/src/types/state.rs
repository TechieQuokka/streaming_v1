//! Client state management

/// Overall client state machine
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientState {
    Disconnected,
    Connecting,
    Authenticating,
    Connected,
    InQueue,
    StreamingReady,
    Streaming,
    Reconnecting,
    Error,
}

impl ClientState {
    /// Check if the client is in an active connection state
    pub fn is_connected(&self) -> bool {
        matches!(
            self,
            ClientState::Connected
                | ClientState::InQueue
                | ClientState::StreamingReady
                | ClientState::Streaming
        )
    }

    /// Check if the client can send control messages
    pub fn can_send_messages(&self) -> bool {
        matches!(
            self,
            ClientState::Connected
                | ClientState::InQueue
                | ClientState::StreamingReady
                | ClientState::Streaming
        )
    }

    /// Check if the client is currently streaming
    pub fn is_streaming(&self) -> bool {
        matches!(self, ClientState::Streaming)
    }
}

/// WebSocket connection state
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionState {
    Disconnected,
    Connecting,
    Connected,
    Closing,
    Closed,
}

impl ConnectionState {
    pub fn is_active(&self) -> bool {
        matches!(self, ConnectionState::Connected)
    }
}
