use async_trait::async_trait;
use bytes::Bytes;
use crate::types::error::MediaError;
use std::process::Stdio;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::mpsc::{self, Receiver, Sender};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tracing::{debug, error, info, warn};

/// Media frame type
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameType {
    /// Video keyframe (I-frame)
    VideoKeyframe,
    /// Video delta frame (P-frame or B-frame)
    VideoDelta,
    /// Audio frame
    Audio,
}

/// Media frame data
#[derive(Debug, Clone)]
pub struct MediaFrame {
    /// Frame timestamp (in microseconds)
    pub timestamp: u64,

    /// Frame payload data
    pub data: Bytes,

    /// Frame type
    pub frame_type: FrameType,
}

/// Media source trait for providing media frames
#[async_trait]
pub trait MediaSource: Send + Sync {
    /// Get the next media frame
    async fn next_frame(&mut self) -> Result<MediaFrame, MediaError>;

    /// Check if the source has more frames
    fn has_more(&self) -> bool;

    /// Reset the source to the beginning (if applicable)
    async fn reset(&mut self) -> Result<(), MediaError>;
}

/// FFmpeg output format configuration
#[derive(Debug, Clone)]
pub enum FFmpegOutputFormat {
    /// Raw H.264 Annex B stream
    H264,
    /// Raw HEVC/H.265 stream
    H265,
    /// Raw VP8 stream
    VP8,
    /// Raw VP9 stream
    VP9,
    /// Custom format with codec name
    Custom(String),
}

impl FFmpegOutputFormat {
    /// Get the FFmpeg format name
    fn format_name(&self) -> &str {
        match self {
            Self::H264 => "h264",
            Self::H265 => "hevc",
            Self::VP8 => "rawvideo", // VP8 needs special handling
            Self::VP9 => "rawvideo", // VP9 needs special handling
            Self::Custom(name) => name,
        }
    }

    /// Get the video codec name
    fn codec_name(&self) -> &str {
        match self {
            Self::H264 => "libx264",
            Self::H265 => "libx265",
            Self::VP8 => "libvpx",
            Self::VP9 => "libvpx-vp9",
            Self::Custom(_) => "copy",
        }
    }
}

/// FFmpeg source configuration
#[derive(Debug, Clone)]
pub struct FFmpegConfig {
    /// Input file path or URL
    pub input: String,

    /// Output format
    pub output_format: FFmpegOutputFormat,

    /// Target frame rate (optional)
    pub fps: Option<u32>,

    /// Video width (optional, for scaling)
    pub width: Option<u32>,

    /// Video height (optional, for scaling)
    pub height: Option<u32>,

    /// GOP size (keyframe interval)
    pub gop_size: Option<u32>,

    /// Video bitrate (e.g., "2M" for 2 Mbps)
    pub bitrate: Option<String>,

    /// Additional FFmpeg arguments
    pub extra_args: Vec<String>,

    /// Maximum frame buffer size (backpressure control)
    pub frame_buffer_size: usize,
}

impl Default for FFmpegConfig {
    fn default() -> Self {
        Self {
            input: String::new(),
            output_format: FFmpegOutputFormat::H264,
            fps: Some(30),
            width: None,
            height: None,
            gop_size: Some(30),
            bitrate: Some("2M".to_string()),
            extra_args: Vec::new(),
            frame_buffer_size: 32, // Buffer up to 32 frames
        }
    }
}

impl FFmpegConfig {
    /// Create a new configuration for a file input
    pub fn from_file(path: impl Into<String>) -> Self {
        Self {
            input: path.into(),
            ..Default::default()
        }
    }

    /// Create a new configuration for an RTSP stream
    pub fn from_rtsp(url: impl Into<String>) -> Self {
        Self {
            input: url.into(),
            extra_args: vec![
                "-rtsp_transport".to_string(),
                "tcp".to_string(),
            ],
            ..Default::default()
        }
    }

    /// Set the output format
    pub fn with_format(mut self, format: FFmpegOutputFormat) -> Self {
        self.output_format = format;
        self
    }

    /// Set the frame rate
    pub fn with_fps(mut self, fps: u32) -> Self {
        self.fps = Some(fps);
        self
    }

    /// Set video dimensions
    pub fn with_dimensions(mut self, width: u32, height: u32) -> Self {
        self.width = Some(width);
        self.height = Some(height);
        self
    }

    /// Set GOP size (keyframe interval)
    pub fn with_gop_size(mut self, gop_size: u32) -> Self {
        self.gop_size = Some(gop_size);
        self
    }

    /// Set video bitrate
    pub fn with_bitrate(mut self, bitrate: impl Into<String>) -> Self {
        self.bitrate = Some(bitrate.into());
        self
    }

    /// Add extra FFmpeg arguments
    pub fn with_extra_args(mut self, args: Vec<String>) -> Self {
        self.extra_args = args;
        self
    }

    /// Build FFmpeg command arguments
    fn build_args(&self) -> Vec<String> {
        let mut args = vec![
            "-hide_banner".to_string(),
            "-loglevel".to_string(),
            "error".to_string(),
        ];

        // Input
        args.extend_from_slice(&["-i".to_string(), self.input.clone()]);

        // Video codec
        args.extend_from_slice(&[
            "-c:v".to_string(),
            self.output_format.codec_name().to_string(),
        ]);

        // Frame rate
        if let Some(fps) = self.fps {
            args.extend_from_slice(&["-r".to_string(), fps.to_string()]);
        }

        // Scaling
        if let (Some(width), Some(height)) = (self.width, self.height) {
            args.extend_from_slice(&[
                "-vf".to_string(),
                format!("scale={}:{}", width, height),
            ]);
        }

        // GOP size
        if let Some(gop) = self.gop_size {
            args.extend_from_slice(&["-g".to_string(), gop.to_string()]);
        }

        // Bitrate
        if let Some(ref bitrate) = self.bitrate {
            args.extend_from_slice(&["-b:v".to_string(), bitrate.clone()]);
        }

        // Pixel format (yuv420p is most compatible)
        args.extend_from_slice(&["-pix_fmt".to_string(), "yuv420p".to_string()]);

        // No audio
        args.push("-an".to_string());

        // Extra args
        args.extend(self.extra_args.clone());

        // Output format
        args.extend_from_slice(&[
            "-f".to_string(),
            self.output_format.format_name().to_string(),
        ]);

        // Output to stdout with frame metadata
        args.extend_from_slice(&[
            "-fflags".to_string(),
            "+genpts".to_string(), // Generate presentation timestamps
            "pipe:1".to_string(),   // Output to stdout
        ]);

        args
    }
}

/// Internal state of the FFmpeg process
enum ProcessState {
    /// Process is not running
    Stopped,
    /// Process is running
    Running {
        child: Child,
        reader_task: JoinHandle<()>,
        stderr_task: JoinHandle<()>,
    },
}

/// FFmpeg-based media source
///
/// This source spawns FFmpeg as a subprocess and reads encoded video frames
/// from its stdout. It provides automatic backpressure management through
/// bounded channels and handles process lifecycle gracefully.
pub struct FFmpegSource {
    /// Configuration
    config: FFmpegConfig,

    /// Process state
    state: Arc<Mutex<ProcessState>>,

    /// Frame receiver (from background task)
    frame_rx: Arc<Mutex<Receiver<Result<MediaFrame, MediaError>>>>,

    /// Frame sender (kept for reset operations)
    frame_tx: Option<Sender<Result<MediaFrame, MediaError>>>,

    /// Whether the source has more frames
    has_more: Arc<Mutex<bool>>,

    /// Frame counter for timestamp generation
    frame_count: Arc<Mutex<u64>>,
}

impl FFmpegSource {
    /// Create a new FFmpeg source with the given configuration
    pub fn new(config: FFmpegConfig) -> Self {
        let (tx, rx) = mpsc::channel(config.frame_buffer_size);

        Self {
            config,
            state: Arc::new(Mutex::new(ProcessState::Stopped)),
            frame_rx: Arc::new(Mutex::new(rx)),
            frame_tx: Some(tx),
            has_more: Arc::new(Mutex::new(true)),
            frame_count: Arc::new(Mutex::new(0)),
        }
    }

    /// Start the FFmpeg process
    async fn start(&mut self) -> Result<(), MediaError> {
        let mut state = self.state.lock().await;

        // Don't start if already running
        if matches!(*state, ProcessState::Running { .. }) {
            return Ok(());
        }

        info!("Starting FFmpeg process with input: {}", self.config.input);

        let args = self.config.build_args();
        debug!("FFmpeg command: ffmpeg {}", args.join(" "));

        // Spawn FFmpeg process
        let mut child = Command::new("ffmpeg")
            .args(&args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true) // Ensure process is killed if source is dropped
            .spawn()
            .map_err(|e| MediaError::SourceError(format!("Failed to spawn FFmpeg: {}", e)))?;

        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| MediaError::SourceError("Failed to capture stdout".to_string()))?;

        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| MediaError::SourceError("Failed to capture stderr".to_string()))?;

        // Spawn reader task for stdout
        let tx = self
            .frame_tx
            .clone()
            .ok_or_else(|| MediaError::SourceError("Frame sender not available".to_string()))?;
        let has_more = Arc::clone(&self.has_more);
        let frame_count = Arc::clone(&self.frame_count);
        let fps = self.config.fps.unwrap_or(30);
        let gop_size = self.config.gop_size.unwrap_or(30);

        let reader_task = tokio::spawn(async move {
            if let Err(e) = Self::read_frames(stdout, tx.clone(), has_more.clone(), frame_count, fps, gop_size).await {
                error!("Frame reader task error: {}", e);
                let _ = tx.send(Err(e)).await;
                *has_more.lock().await = false;
            }
        });

        // Spawn stderr monitoring task
        let stderr_task = tokio::spawn(async move {
            let mut reader = BufReader::new(stderr);
            let mut line = String::new();

            loop {
                line.clear();
                match reader.read_line(&mut line).await {
                    Ok(0) => break, // EOF
                    Ok(_) => {
                        let trimmed = line.trim();
                        if !trimmed.is_empty() {
                            warn!("FFmpeg stderr: {}", trimmed);
                        }
                    }
                    Err(e) => {
                        error!("Error reading FFmpeg stderr: {}", e);
                        break;
                    }
                }
            }
            debug!("FFmpeg stderr monitor stopped");
        });

        *state = ProcessState::Running {
            child,
            reader_task,
            stderr_task,
        };

        info!("FFmpeg process started successfully");
        Ok(())
    }

    /// Read frames from FFmpeg stdout
    ///
    /// This function reads the raw bitstream from FFmpeg and parses it into frames.
    /// For H.264, it looks for NAL unit start codes (0x00 0x00 0x00 0x01) to delimit frames.
    async fn read_frames(
        stdout: impl tokio::io::AsyncRead + Unpin,
        tx: Sender<Result<MediaFrame, MediaError>>,
        has_more: Arc<Mutex<bool>>,
        frame_count: Arc<Mutex<u64>>,
        fps: u32,
        gop_size: u32,
    ) -> Result<(), MediaError> {
        let mut reader = BufReader::new(stdout);
        let mut buffer = Vec::new();
        let mut current_frame = Vec::new();

        // Read chunks from stdout
        loop {
            let mut chunk = vec![0u8; 8192]; // 8KB chunks
            match reader.read(&mut chunk).await {
                Ok(0) => {
                    // EOF - flush any remaining frame
                    if !current_frame.is_empty() {
                        let count = *frame_count.lock().await;
                        let frame = Self::create_frame(current_frame, count, fps, gop_size);
                        *frame_count.lock().await += 1;

                        if tx.send(Ok(frame)).await.is_err() {
                            debug!("Frame receiver dropped, stopping reader");
                            break;
                        }
                    }

                    info!("FFmpeg stdout EOF, no more frames");
                    *has_more.lock().await = false;
                    break;
                }
                Ok(n) => {
                    buffer.extend_from_slice(&chunk[..n]);

                    // Parse NAL units (for H.264/H.265)
                    // Look for start codes: 0x00 0x00 0x00 0x01 or 0x00 0x00 0x01
                    while let Some(frame_data) = Self::extract_nal_unit(&mut buffer, &mut current_frame) {
                        let count = *frame_count.lock().await;
                        let frame = Self::create_frame(frame_data, count, fps, gop_size);
                        *frame_count.lock().await += 1;

                        // Send frame through channel (with backpressure)
                        if tx.send(Ok(frame)).await.is_err() {
                            debug!("Frame receiver dropped, stopping reader");
                            *has_more.lock().await = false;
                            return Ok(());
                        }
                    }
                }
                Err(e) => {
                    error!("Error reading from FFmpeg stdout: {}", e);
                    *has_more.lock().await = false;
                    return Err(MediaError::SourceError(format!(
                        "Failed to read from FFmpeg: {}",
                        e
                    )));
                }
            }
        }

        Ok(())
    }

    /// Extract a NAL unit from the buffer
    ///
    /// Returns the complete NAL unit data when a frame boundary is found.
    fn extract_nal_unit(buffer: &mut Vec<u8>, current_frame: &mut Vec<u8>) -> Option<Vec<u8>> {
        // Look for 4-byte start code: 0x00 0x00 0x00 0x01
        // or 3-byte start code: 0x00 0x00 0x01

        // Need at least 3 bytes to check for start code
        if buffer.len() < 3 {
            return None;
        }

        for i in 0..=buffer.len().saturating_sub(3) {
            let is_start_code = if i + 4 <= buffer.len() {
                buffer[i] == 0x00 && buffer[i + 1] == 0x00 &&
                buffer[i + 2] == 0x00 && buffer[i + 3] == 0x01
            } else if i + 3 <= buffer.len() {
                buffer[i] == 0x00 && buffer[i + 1] == 0x00 && buffer[i + 2] == 0x01
            } else {
                false
            };

            if is_start_code {
                if !current_frame.is_empty() {
                    // Found a complete frame
                    let frame_data = std::mem::take(current_frame);
                    current_frame.extend_from_slice(&buffer[..i]);
                    buffer.drain(..i);
                    return Some(frame_data);
                } else {
                    // First frame, just mark the start
                    current_frame.extend_from_slice(&buffer[..i]);
                    buffer.drain(..i);
                }
            }
        }

        // No complete frame yet, append all but last 3 bytes to current_frame
        // (keep last 3 bytes in case they're part of a start code)
        if buffer.len() > 3 {
            let split_point = buffer.len() - 3;
            current_frame.extend_from_slice(&buffer[..split_point]);
            buffer.drain(..split_point);
        }

        None
    }

    /// Create a MediaFrame from raw data
    fn create_frame(data: Vec<u8>, frame_number: u64, fps: u32, gop_size: u32) -> MediaFrame {
        // Determine if this is a keyframe based on GOP size
        let frame_type = if frame_number % gop_size as u64 == 0 {
            FrameType::VideoKeyframe
        } else {
            // For H.264, we could parse the NAL unit type to determine this more accurately
            // NAL unit type 5 = IDR (keyframe), type 1 = non-IDR
            Self::detect_frame_type(&data).unwrap_or(FrameType::VideoDelta)
        };

        // Calculate timestamp based on frame number and FPS
        let timestamp = frame_number * (1_000_000 / fps as u64);

        MediaFrame {
            timestamp,
            data: Bytes::from(data),
            frame_type,
        }
    }

    /// Detect frame type from H.264 NAL unit
    fn detect_frame_type(data: &[u8]) -> Option<FrameType> {
        // Look for NAL unit start code and parse the type
        for i in 0..data.len().saturating_sub(4) {
            if data[i] == 0x00 && data[i + 1] == 0x00 && data[i + 2] == 0x00 && data[i + 3] == 0x01 {
                if i + 4 < data.len() {
                    let nal_unit_type = data[i + 4] & 0x1F; // Last 5 bits
                    return match nal_unit_type {
                        5 => Some(FrameType::VideoKeyframe), // IDR frame
                        1 => Some(FrameType::VideoDelta),    // Non-IDR frame
                        _ => None,
                    };
                }
            } else if data[i] == 0x00 && data[i + 1] == 0x00 && data[i + 2] == 0x01 {
                if i + 3 < data.len() {
                    let nal_unit_type = data[i + 3] & 0x1F;
                    return match nal_unit_type {
                        5 => Some(FrameType::VideoKeyframe),
                        1 => Some(FrameType::VideoDelta),
                        _ => None,
                    };
                }
            }
        }
        None
    }

    /// Stop the FFmpeg process gracefully
    pub async fn shutdown(&mut self) -> Result<(), MediaError> {
        let mut state = self.state.lock().await;

        if let ProcessState::Running {
            mut child,
            reader_task,
            stderr_task,
        } = std::mem::replace(&mut *state, ProcessState::Stopped)
        {
            info!("Shutting down FFmpeg process");

            // Try graceful shutdown first
            #[cfg(unix)]
            {
                // Send SIGTERM on Unix
                if let Err(e) = child.start_kill() {
                    warn!("Failed to send kill signal to FFmpeg: {}", e);
                }
            }

            #[cfg(windows)]
            {
                // On Windows, kill is less graceful
                if let Err(e) = child.kill().await {
                    warn!("Failed to kill FFmpeg process: {}", e);
                }
            }

            // Wait for process with timeout
            let wait_result = tokio::time::timeout(
                tokio::time::Duration::from_secs(5),
                child.wait()
            ).await;

            match wait_result {
                Ok(Ok(status)) => {
                    info!("FFmpeg process exited with status: {}", status);
                }
                Ok(Err(e)) => {
                    error!("Error waiting for FFmpeg process: {}", e);
                }
                Err(_) => {
                    warn!("FFmpeg process did not exit within timeout, forcing kill");
                    #[cfg(unix)]
                    {
                        let _ = child.start_kill();
                    }
                    #[cfg(windows)]
                    {
                        let _ = child.kill().await;
                    }
                }
            }

            // Abort background tasks
            reader_task.abort();
            stderr_task.abort();

            *self.has_more.lock().await = false;
        }

        Ok(())
    }
}

#[async_trait]
impl MediaSource for FFmpegSource {
    async fn next_frame(&mut self) -> Result<MediaFrame, MediaError> {
        // Start process if not already running
        if matches!(*self.state.lock().await, ProcessState::Stopped) {
            self.start().await?;
        }

        // Receive next frame from channel
        let mut rx = self.frame_rx.lock().await;

        match rx.recv().await {
            Some(Ok(frame)) => Ok(frame),
            Some(Err(e)) => {
                *self.has_more.lock().await = false;
                Err(e)
            }
            None => {
                // Channel closed, no more frames
                *self.has_more.lock().await = false;
                Err(MediaError::EndOfStream)
            }
        }
    }

    fn has_more(&self) -> bool {
        // Note: This is a synchronous check, so we use try_lock to avoid blocking
        // If we can't acquire the lock, assume we still have frames
        self.has_more.try_lock()
            .map(|guard| *guard)
            .unwrap_or(true)
    }

    async fn reset(&mut self) -> Result<(), MediaError> {
        info!("Resetting FFmpeg source");

        // Shutdown current process
        self.shutdown().await?;

        // Reset state
        *self.frame_count.lock().await = 0;
        *self.has_more.lock().await = true;

        // Create new channel
        let (tx, rx) = mpsc::channel(self.config.frame_buffer_size);
        self.frame_tx = Some(tx);
        *self.frame_rx.lock().await = rx;

        // Process will be restarted on next next_frame() call
        Ok(())
    }
}

impl Drop for FFmpegSource {
    fn drop(&mut self) {
        // Spawn a blocking task to handle shutdown
        // Note: This is not ideal but Drop can't be async
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let state = Arc::clone(&self.state);
            runtime.spawn(async move {
                let mut guard = state.lock().await;
                if let ProcessState::Running { mut child, reader_task, stderr_task } =
                    std::mem::replace(&mut *guard, ProcessState::Stopped)
                {
                    let _ = child.kill().await;
                    reader_task.abort();
                    stderr_task.abort();
                }
            });
        }
    }
}

/// Test pattern media source (for development/testing)
pub struct TestPatternSource {
    frame_count: u64,
    max_frames: Option<u64>,
    fps: u32,
}

impl TestPatternSource {
    pub fn new(fps: u32, max_frames: Option<u64>) -> Self {
        Self {
            frame_count: 0,
            max_frames,
            fps,
        }
    }
}

#[async_trait]
impl MediaSource for TestPatternSource {
    async fn next_frame(&mut self) -> Result<MediaFrame, MediaError> {
        if let Some(max) = self.max_frames {
            if self.frame_count >= max {
                return Err(MediaError::EndOfStream);
            }
        }

        // Simulate frame processing delay
        tokio::time::sleep(tokio::time::Duration::from_millis(1000 / self.fps as u64)).await;

        // Generate test pattern (alternating keyframe every 30 frames)
        let frame_type = if self.frame_count % 30 == 0 {
            FrameType::VideoKeyframe
        } else {
            FrameType::VideoDelta
        };

        // Create dummy frame data
        let data = Bytes::from(vec![0u8; 1024]); // 1KB test frame

        let timestamp = self.frame_count * (1_000_000 / self.fps as u64);
        self.frame_count += 1;

        Ok(MediaFrame {
            timestamp,
            data,
            frame_type,
        })
    }

    fn has_more(&self) -> bool {
        if let Some(max) = self.max_frames {
            self.frame_count < max
        } else {
            true
        }
    }

    async fn reset(&mut self) -> Result<(), MediaError> {
        self.frame_count = 0;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_pattern_source() {
        let mut source = TestPatternSource::new(30, Some(100));

        assert!(source.has_more());

        let frame = source.next_frame().await.unwrap();
        assert_eq!(frame.frame_type, FrameType::VideoKeyframe); // First frame is keyframe
        assert_eq!(frame.timestamp, 0);

        // Next frame should be delta
        let frame2 = source.next_frame().await.unwrap();
        assert_eq!(frame2.frame_type, FrameType::VideoDelta);
    }

    #[tokio::test]
    async fn test_end_of_stream() {
        let mut source = TestPatternSource::new(30, Some(2));

        source.next_frame().await.unwrap();
        source.next_frame().await.unwrap();

        let result = source.next_frame().await;
        assert!(matches!(result, Err(MediaError::EndOfStream)));
    }

    #[test]
    fn test_ffmpeg_config_builder() {
        let config = FFmpegConfig::from_file("/path/to/video.mp4")
            .with_format(FFmpegOutputFormat::H264)
            .with_fps(60)
            .with_dimensions(1920, 1080)
            .with_gop_size(60)
            .with_bitrate("5M");

        assert_eq!(config.input, "/path/to/video.mp4");
        assert_eq!(config.fps, Some(60));
        assert_eq!(config.width, Some(1920));
        assert_eq!(config.height, Some(1080));
        assert_eq!(config.gop_size, Some(60));
        assert_eq!(config.bitrate, Some("5M".to_string()));
    }

    #[test]
    fn test_ffmpeg_args_generation() {
        let config = FFmpegConfig::from_file("input.mp4")
            .with_format(FFmpegOutputFormat::H264)
            .with_fps(30)
            .with_bitrate("2M");

        let args = config.build_args();

        // Check key arguments are present
        assert!(args.contains(&"-i".to_string()));
        assert!(args.contains(&"input.mp4".to_string()));
        assert!(args.contains(&"-c:v".to_string()));
        assert!(args.contains(&"libx264".to_string()));
        assert!(args.contains(&"-r".to_string()));
        assert!(args.contains(&"30".to_string()));
        assert!(args.contains(&"-b:v".to_string()));
        assert!(args.contains(&"2M".to_string()));
        assert!(args.contains(&"-f".to_string()));
        assert!(args.contains(&"h264".to_string()));
        assert!(args.contains(&"pipe:1".to_string()));
    }

    #[test]
    fn test_rtsp_config() {
        let config = FFmpegConfig::from_rtsp("rtsp://example.com/stream");

        assert_eq!(config.input, "rtsp://example.com/stream");
        assert!(config.extra_args.contains(&"-rtsp_transport".to_string()));
        assert!(config.extra_args.contains(&"tcp".to_string()));
    }

    #[test]
    fn test_nal_unit_detection() {
        // Test 4-byte start code with IDR frame (type 5)
        let data = vec![0x00, 0x00, 0x00, 0x01, 0x65]; // IDR NAL unit
        let frame_type = FFmpegSource::detect_frame_type(&data);
        assert_eq!(frame_type, Some(FrameType::VideoKeyframe));

        // Test 3-byte start code with non-IDR frame (type 1)
        let data = vec![0x00, 0x00, 0x01, 0x41]; // Non-IDR NAL unit
        let frame_type = FFmpegSource::detect_frame_type(&data);
        assert_eq!(frame_type, Some(FrameType::VideoDelta));

        // Test with no recognizable NAL unit
        let data = vec![0x00, 0x00, 0x01, 0x67]; // SPS (type 7)
        let frame_type = FFmpegSource::detect_frame_type(&data);
        assert_eq!(frame_type, None);
    }

    #[test]
    fn test_extract_nal_unit() {
        let mut buffer = vec![
            0x00, 0x00, 0x00, 0x01, // Start code 1
            0x65, 0x01, 0x02, 0x03, // Frame 1 data
            0x00, 0x00, 0x00, 0x01, // Start code 2
            0x41, 0x04, 0x05, 0x06, // Frame 2 data
        ];
        let mut current_frame = Vec::new();

        // First call should return None (no complete frame yet)
        let result = FFmpegSource::extract_nal_unit(&mut buffer, &mut current_frame);
        assert!(result.is_none());

        // Add more data to complete a frame
        buffer.extend_from_slice(&[0x00, 0x00, 0x00, 0x01, 0x41]);

        let result = FFmpegSource::extract_nal_unit(&mut buffer, &mut current_frame);
        assert!(result.is_some());

        let frame_data = result.unwrap();
        // Should contain the first frame's data (excluding start code)
        assert!(!frame_data.is_empty());
    }

    // Note: Integration tests that actually spawn FFmpeg should be in a separate
    // integration test file and marked with #[ignore] by default, as they require
    // FFmpeg to be installed on the system.

    #[tokio::test]
    #[ignore] // Requires FFmpeg to be installed
    async fn test_ffmpeg_source_integration() {
        // This test requires a valid video file to exist
        // In practice, you'd use a small test video in your test resources
        let config = FFmpegConfig::from_file("test_video.mp4")
            .with_fps(30)
            .with_format(FFmpegOutputFormat::H264);

        let mut source = FFmpegSource::new(config);

        // Try to get a frame
        match source.next_frame().await {
            Ok(frame) => {
                assert!(!frame.data.is_empty());
                assert!(matches!(
                    frame.frame_type,
                    FrameType::VideoKeyframe | FrameType::VideoDelta
                ));
            }
            Err(MediaError::SourceError(_)) => {
                // Expected if FFmpeg is not installed or file doesn't exist
                println!("FFmpeg not available or test file missing, skipping");
            }
            Err(e) => panic!("Unexpected error: {:?}", e),
        }

        // Clean shutdown
        source.shutdown().await.unwrap();
    }
}
