use std::net::SocketAddr;
use std::time::Duration;

/// Server configuration
#[derive(Debug, Clone)]
pub struct ServerConfig {
    /// WebSocket bind address
    pub bind_address: SocketAddr,

    /// Maximum concurrent streaming sessions
    pub max_concurrent_streams: usize,

    /// Heartbeat timeout duration
    pub heartbeat_timeout: Duration,

    /// Queue position broadcast interval
    pub queue_broadcast_interval: Duration,

    /// Grace period for reconnection
    pub grace_period: Duration,

    /// JWT secret for authentication
    pub jwt_secret: String,

    /// STUN server URLs for NAT traversal
    pub stun_servers: Vec<String>,

    /// Enable Prometheus metrics
    pub enable_metrics: bool,

    /// Video source file path
    pub video_source_path: String,

    /// Video codec (H264, VP8, VP9)
    pub video_codec: String,

    /// Target FPS
    pub target_fps: u32,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind_address: "0.0.0.0:8080".parse().unwrap(),
            max_concurrent_streams: 3,
            heartbeat_timeout: Duration::from_secs(15),
            queue_broadcast_interval: Duration::from_secs(2),
            grace_period: Duration::from_secs(30),
            jwt_secret: std::env::var("JWT_SECRET")
                .unwrap_or_else(|_| "default_secret_change_in_production".to_string()),
            stun_servers: vec![
                "stun:stun.l.google.com:19302".to_string(),
                "stun:stun1.l.google.com:19302".to_string(),
            ],
            enable_metrics: false,
            video_source_path: std::env::var("VIDEO_SOURCE_PATH")
                .unwrap_or_else(|_| "./media/sample.mp4".to_string()),
            video_codec: "H264".to_string(),
            target_fps: 30,
        }
    }
}

impl ServerConfig {
    /// Load configuration from environment variables
    pub fn from_env() -> Result<Self, Box<dyn std::error::Error>> {
        Ok(Self {
            bind_address: std::env::var("BIND_ADDRESS")
                .unwrap_or_else(|_| "0.0.0.0:8080".to_string())
                .parse()?,
            max_concurrent_streams: std::env::var("MAX_CONCURRENT_STREAMS")
                .unwrap_or_else(|_| "3".to_string())
                .parse()?,
            heartbeat_timeout: Duration::from_secs(
                std::env::var("HEARTBEAT_TIMEOUT_SECS")
                    .unwrap_or_else(|_| "15".to_string())
                    .parse()?
            ),
            queue_broadcast_interval: Duration::from_secs(
                std::env::var("QUEUE_BROADCAST_INTERVAL_SECS")
                    .unwrap_or_else(|_| "2".to_string())
                    .parse()?
            ),
            grace_period: Duration::from_secs(
                std::env::var("GRACE_PERIOD_SECS")
                    .unwrap_or_else(|_| "30".to_string())
                    .parse()?
            ),
            jwt_secret: std::env::var("JWT_SECRET")
                .unwrap_or_else(|_| {
                    tracing::warn!("Using default JWT secret - CHANGE IN PRODUCTION!");
                    "default_secret_change_in_production".to_string()
                }),
            stun_servers: std::env::var("STUN_SERVERS")
                .map(|s| s.split(',').map(|s| s.trim().to_string()).collect())
                .unwrap_or_else(|_| vec![
                    "stun:stun.l.google.com:19302".to_string(),
                    "stun1.l.google.com:19302".to_string(),
                ]),
            enable_metrics: std::env::var("ENABLE_METRICS")
                .unwrap_or_else(|_| "false".to_string())
                .parse()
                .unwrap_or(false),
            video_source_path: std::env::var("VIDEO_SOURCE_PATH")
                .unwrap_or_else(|_| {
                    tracing::info!("VIDEO_SOURCE_PATH not set, using default: ./media/sample.mp4");
                    "./media/sample.mp4".to_string()
                }),
            video_codec: std::env::var("VIDEO_CODEC")
                .unwrap_or_else(|_| "H264".to_string()),
            target_fps: std::env::var("TARGET_FPS")
                .unwrap_or_else(|_| "30".to_string())
                .parse()
                .unwrap_or(30),
        })
    }
}
