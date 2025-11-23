//! Streaming Server Entry Point

use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use anyhow::Result;

use streaming_v1::{
    server::{
        ConnectionManager, HeartbeatMonitor, MediaBroadcaster, QueueManager, SessionManager,
    },
    media::{FFmpegSource, FFmpegConfig, FFmpegOutputFormat, TestPatternSource},
    utils::config::ServerConfig,
};

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter(
            std::env::var("RUST_LOG")
                .unwrap_or_else(|_| "streaming_v1=debug,webrtc=info".to_string())
        )
        .init();

    tracing::info!("Starting Streaming Server v1.0");

    // Load configuration
    let config = ServerConfig::from_env()
        .map_err(|e| anyhow::anyhow!("Failed to load config: {}", e))?;
    tracing::info!("Configuration loaded: {:?}", config);

    // Create system event bus
    let (event_tx, _event_rx) = broadcast::channel(1024);

    // Initialize core components
    tracing::info!("Initializing server components...");

    // 1. Queue Manager
    let queue_manager = Arc::new(QueueManager::new(event_tx.clone()));
    tracing::info!("✓ Queue Manager initialized");

    // 2. Session Manager (will be configured with broadcaster later)
    let mut session_manager = SessionManager::new(
        config.max_concurrent_streams,
        config.grace_period,
        config.stun_servers.clone(),
        Arc::clone(&queue_manager),
    );
    tracing::info!("✓ Session Manager initialized (max {} slots, {} STUN servers)",
        config.max_concurrent_streams, config.stun_servers.len());

    // 3. Heartbeat Monitor
    let heartbeat_monitor = Arc::new(HeartbeatMonitor::new());
    tracing::info!("✓ Heartbeat Monitor initialized (timeout: {:?})", config.heartbeat_timeout);

    // 4. Media Broadcaster
    // Create FFmpeg source from config
    let output_format = match config.video_codec.as_str() {
        "H264" => FFmpegOutputFormat::H264,
        "H265" | "HEVC" => FFmpegOutputFormat::H265,
        "VP8" => FFmpegOutputFormat::VP8,
        "VP9" => FFmpegOutputFormat::VP9,
        _ => {
            tracing::warn!("Unknown video codec '{}', defaulting to H264", config.video_codec);
            FFmpegOutputFormat::H264
        }
    };

    let ffmpeg_config = FFmpegConfig::from_file(&config.video_source_path)
        .with_format(output_format)
        .with_fps(config.target_fps)
        .with_gop_size(config.target_fps); // 1 keyframe per second

    let media_source: Box<dyn streaming_v1::media::MediaSource> =
        if std::path::Path::new(&config.video_source_path).exists() {
            tracing::info!("Using FFmpeg source: {}", config.video_source_path);
            Box::new(FFmpegSource::new(ffmpeg_config))
        } else {
            tracing::warn!(
                "Video file not found: {}, falling back to test pattern",
                config.video_source_path
            );
            Box::new(TestPatternSource::new(config.target_fps, None))
        };

    let media_broadcaster = Arc::new(MediaBroadcaster::new(media_source));
    tracing::info!("✓ Media Broadcaster initialized (codec: {}, fps: {})",
        config.video_codec, config.target_fps);

    // Wire broadcaster to session manager
    session_manager.set_broadcaster(Arc::clone(&media_broadcaster));
    let session_manager = Arc::new(session_manager);
    tracing::info!("✓ Broadcaster connected to Session Manager");

    // 5. Connection Manager
    let (connection_manager, _connection_events) = ConnectionManager::new(
        Arc::clone(&queue_manager),
        Arc::clone(&heartbeat_monitor),
        Arc::clone(&session_manager),
        config.jwt_secret.clone(),
    );
    let connection_manager = Arc::new(connection_manager);
    tracing::info!("✓ Connection Manager initialized");

    // Start background tasks
    tracing::info!("Starting background tasks...");

    // Start queue position broadcasts
    let queue_manager_clone = Arc::clone(&queue_manager);
    tokio::spawn(async move {
        queue_manager_clone.start_position_broadcast().await;
    });
    tracing::info!("✓ Queue position broadcast task started");

    // Start heartbeat monitoring
    let heartbeat_monitor_clone = Arc::clone(&heartbeat_monitor);
    tokio::spawn(async move {
        heartbeat_monitor_clone.start().await;
    });
    tracing::info!("✓ Heartbeat monitor task started");

    // Start media broadcasting
    let media_broadcaster_clone = Arc::clone(&media_broadcaster);
    tokio::spawn(async move {
        if let Err(e) = media_broadcaster_clone.start_broadcast().await {
            tracing::error!("Media broadcast error: {}", e);
        }
    });
    tracing::info!("✓ Media broadcast task started");

    // Start WebSocket listener
    tracing::info!("Binding to {}", config.bind_address);
    let listener = TcpListener::bind(&config.bind_address).await?;
    tracing::info!("✓ Server listening on {}", config.bind_address);

    tracing::info!("===========================================");
    tracing::info!("Streaming Server is ready!");
    tracing::info!("  WebSocket: ws://{}/", config.bind_address);
    tracing::info!("  Max Concurrent Streams: {}", config.max_concurrent_streams);
    tracing::info!("  Heartbeat Timeout: {:?}", config.heartbeat_timeout);
    tracing::info!("  Grace Period: {:?}", config.grace_period);
    tracing::info!("===========================================");

    // Start accepting connections
    connection_manager.start_listener(listener).await?;

    Ok(())
}
