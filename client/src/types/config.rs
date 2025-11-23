//! Client configuration

use std::time::Duration;

/// Client configuration with sensible defaults
#[derive(Debug, Clone)]
pub struct ClientConfig {
    /// Server WebSocket URL
    pub server_url: String,

    /// JWT authentication token
    pub jwt_token: String,

    /// Heartbeat configuration
    pub heartbeat: HeartbeatConfig,

    /// Reconnection configuration
    pub reconnection: ReconnectionConfig,

    /// Jitter buffer configuration
    pub jitter_buffer: JitterBufferConfig,

    /// STUN server URLs for NAT traversal
    pub stun_servers: Vec<String>,
}

impl ClientConfig {
    /// Create a new configuration with required parameters
    pub fn new(server_url: String, jwt_token: String) -> Self {
        Self {
            server_url,
            jwt_token,
            heartbeat: HeartbeatConfig::default(),
            reconnection: ReconnectionConfig::default(),
            jitter_buffer: JitterBufferConfig::default(),
            stun_servers: vec!["stun:stun.l.google.com:19302".to_string()],
        }
    }
}

/// Heartbeat configuration (from streaming-architect recommendations)
#[derive(Debug, Clone)]
pub struct HeartbeatConfig {
    /// Heartbeat interval when idle (no media streaming)
    /// Default: 30s (reduced from 10s for battery efficiency)
    pub idle_interval: Duration,

    /// Heartbeat interval during active streaming
    /// Default: 15s (can be longer since WebRTC proves liveness)
    pub streaming_interval: Duration,

    /// Heartbeat interval on mobile devices
    /// Default: 60s (maximum battery savings)
    pub mobile_interval: Duration,

    /// Timeout for heartbeat response
    pub timeout: Duration,
}

impl Default for HeartbeatConfig {
    fn default() -> Self {
        Self {
            idle_interval: Duration::from_secs(30),
            streaming_interval: Duration::from_secs(15),
            mobile_interval: Duration::from_secs(60),
            timeout: Duration::from_secs(5),
        }
    }
}

/// Reconnection configuration
#[derive(Debug, Clone)]
pub struct ReconnectionConfig {
    /// Maximum number of reconnection attempts
    pub max_attempts: usize,

    /// Initial retry delay
    pub initial_delay: Duration,

    /// Maximum retry delay (for exponential backoff)
    pub max_delay: Duration,

    /// Grace period for session restoration
    pub grace_period: Duration,

    /// Enable ICE restart on reconnection
    pub enable_ice_restart: bool,
}

impl Default for ReconnectionConfig {
    fn default() -> Self {
        Self {
            max_attempts: 5,
            initial_delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(30),
            grace_period: Duration::from_secs(30),
            enable_ice_restart: true,  // CRITICAL from streaming-architect
        }
    }
}

/// Jitter buffer configuration (CRITICAL from streaming-architect)
#[derive(Debug, Clone)]
pub struct JitterBufferConfig {
    /// Minimum buffer delay (low latency mode)
    pub min_delay: Duration,

    /// Maximum buffer delay (high quality mode)
    pub max_delay: Duration,

    /// Target buffer delay (adaptive)
    pub target_delay: Duration,

    /// Maximum number of packets in buffer
    pub max_packets: usize,

    /// Enable NACK (negative acknowledgement for retransmission)
    pub enable_nack: bool,

    /// NACK timeout
    pub nack_timeout: Duration,

    /// Enable PLI (picture loss indication for keyframe requests)
    pub enable_pli: bool,

    /// PLI interval
    pub pli_interval: Duration,
}

impl Default for JitterBufferConfig {
    fn default() -> Self {
        Self {
            min_delay: Duration::from_millis(50),
            max_delay: Duration::from_millis(200),
            target_delay: Duration::from_millis(100),
            max_packets: 100,
            enable_nack: true,
            nack_timeout: Duration::from_millis(40),
            enable_pli: true,
            pli_interval: Duration::from_millis(3000),
        }
    }
}

/// Network quality estimation
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NetworkQuality {
    Excellent,
    Good,
    Fair,
    Poor,
}

impl NetworkQuality {
    /// Get recommended jitter buffer delay for this network quality
    pub fn recommended_buffer_delay(&self) -> Duration {
        match self {
            NetworkQuality::Excellent => Duration::from_millis(50),
            NetworkQuality::Good => Duration::from_millis(100),
            NetworkQuality::Fair => Duration::from_millis(150),
            NetworkQuality::Poor => Duration::from_millis(200),
        }
    }
}
