//! FFmpegSource usage examples
//!
//! This example demonstrates various ways to use the FFmpegSource for
//! reading video frames from FFmpeg processes.
//!
//! Run with:
//! ```
//! cargo run --example ffmpeg_source_example
//! ```

use streaming_v1::media::{FFmpegConfig, FFmpegOutputFormat, FFmpegSource, MediaSource};
use tracing::{info, Level};
use tracing_subscriber::FmtSubscriber;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize logging
    let subscriber = FmtSubscriber::builder()
        .with_max_level(Level::INFO)
        .finish();
    tracing::subscriber::set_global_default(subscriber)?;

    info!("FFmpegSource Examples");

    // Example 1: Read from a video file
    example_video_file().await?;

    // Example 2: Read from RTSP stream
    // example_rtsp_stream().await?;

    // Example 3: Custom FFmpeg configuration
    // example_custom_config().await?;

    Ok(())
}

/// Example 1: Read frames from a video file
async fn example_video_file() -> Result<(), Box<dyn std::error::Error>> {
    info!("=== Example 1: Reading from video file ===");

    // Configure FFmpeg to read from a video file
    let config = FFmpegConfig::from_file("input.mp4")
        .with_format(FFmpegOutputFormat::H264)
        .with_fps(30)
        .with_dimensions(1280, 720) // Scale to 720p
        .with_gop_size(30) // Keyframe every 30 frames
        .with_bitrate("2M"); // 2 Mbps bitrate

    let mut source = FFmpegSource::new(config);

    // Read first 10 frames
    for i in 0..10 {
        match source.next_frame().await {
            Ok(frame) => {
                info!(
                    "Frame {}: type={:?}, timestamp={}us, size={} bytes",
                    i,
                    frame.frame_type,
                    frame.timestamp,
                    frame.data.len()
                );
            }
            Err(e) => {
                info!("Error or end of stream: {:?}", e);
                break;
            }
        }
    }

    // Graceful shutdown
    source.shutdown().await?;
    info!("Video file example completed\n");

    Ok(())
}

/// Example 2: Read frames from RTSP stream
#[allow(dead_code)]
async fn example_rtsp_stream() -> Result<(), Box<dyn std::error::Error>> {
    info!("=== Example 2: Reading from RTSP stream ===");

    // Configure FFmpeg for RTSP input
    let config = FFmpegConfig::from_rtsp("rtsp://example.com/stream")
        .with_format(FFmpegOutputFormat::H264)
        .with_fps(30);

    let mut source = FFmpegSource::new(config);

    // Read frames for 5 seconds
    let start = std::time::Instant::now();
    let mut frame_count = 0;

    while start.elapsed().as_secs() < 5 {
        match source.next_frame().await {
            Ok(frame) => {
                frame_count += 1;
                if frame_count % 30 == 0 {
                    info!(
                        "Received {} frames, current timestamp: {}us",
                        frame_count, frame.timestamp
                    );
                }
            }
            Err(e) => {
                info!("Stream error: {:?}", e);
                break;
            }
        }
    }

    info!("Total frames received: {}", frame_count);
    source.shutdown().await?;
    info!("RTSP stream example completed\n");

    Ok(())
}

/// Example 3: Custom FFmpeg configuration with extra arguments
#[allow(dead_code)]
async fn example_custom_config() -> Result<(), Box<dyn std::error::Error>> {
    info!("=== Example 3: Custom FFmpeg configuration ===");

    // Create a custom configuration with extra FFmpeg arguments
    let config = FFmpegConfig {
        input: "input.mp4".to_string(),
        output_format: FFmpegOutputFormat::H264,
        fps: Some(60), // High frame rate
        width: Some(1920),
        height: Some(1080),
        gop_size: Some(120), // Keyframe every 2 seconds at 60fps
        bitrate: Some("8M".to_string()),
        extra_args: vec![
            // Add custom FFmpeg filters
            "-preset".to_string(),
            "ultrafast".to_string(), // Fast encoding
            "-tune".to_string(),
            "zerolatency".to_string(), // Low latency
        ],
        frame_buffer_size: 64, // Larger buffer for high FPS
    };

    let mut source = FFmpegSource::new(config);

    // Demonstrate backpressure handling
    info!("Reading frames with backpressure simulation...");

    for i in 0..30 {
        match source.next_frame().await {
            Ok(frame) => {
                info!(
                    "Frame {}: size={} bytes, keyframe={}",
                    i,
                    frame.data.len(),
                    matches!(frame.frame_type, streaming_v1::media::FrameType::VideoKeyframe)
                );

                // Simulate slow consumer (backpressure test)
                if i % 10 == 0 {
                    tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
                }
            }
            Err(e) => {
                info!("Error: {:?}", e);
                break;
            }
        }
    }

    // Test reset functionality
    info!("Testing reset...");
    source.reset().await?;

    // Read a few more frames after reset
    for i in 0..5 {
        if let Ok(frame) = source.next_frame().await {
            info!(
                "After reset - Frame {}: timestamp={}us",
                i, frame.timestamp
            );
        }
    }

    source.shutdown().await?;
    info!("Custom configuration example completed\n");

    Ok(())
}

/// Example 4: Using FFmpegSource with different codecs
#[allow(dead_code)]
async fn example_multiple_formats() -> Result<(), Box<dyn std::error::Error>> {
    info!("=== Example 4: Multiple output formats ===");

    // H.264
    let h264_config = FFmpegConfig::from_file("input.mp4")
        .with_format(FFmpegOutputFormat::H264);

    // H.265/HEVC
    let h265_config = FFmpegConfig::from_file("input.mp4")
        .with_format(FFmpegOutputFormat::H265);

    // VP9
    let vp9_config = FFmpegConfig::from_file("input.mp4")
        .with_format(FFmpegOutputFormat::VP9);

    // Create sources (only one at a time in practice)
    let mut h264_source = FFmpegSource::new(h264_config);

    // Read one frame from each
    if let Ok(frame) = h264_source.next_frame().await {
        info!("H.264 frame size: {} bytes", frame.data.len());
    }

    h264_source.shutdown().await?;
    info!("Multiple formats example completed\n");

    Ok(())
}

/// Example 5: Error handling and recovery
#[allow(dead_code)]
async fn example_error_handling() -> Result<(), Box<dyn std::error::Error>> {
    info!("=== Example 5: Error handling ===");

    // Try to open a non-existent file
    let config = FFmpegConfig::from_file("nonexistent.mp4");
    let mut source = FFmpegSource::new(config);

    match source.next_frame().await {
        Ok(_) => info!("Unexpectedly succeeded"),
        Err(e) => info!("Expected error: {:?}", e),
    }

    // The source can be reset and tried again with a different file
    info!("Attempting recovery with reset...");
    source.shutdown().await?;

    Ok(())
}
