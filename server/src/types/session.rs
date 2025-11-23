//! Session-related types and structures
//!
//! This module defines streaming sessions, grace periods for reconnection,
//! and session events.

use std::sync::atomic::{AtomicU32, AtomicU64};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{OwnedSemaphorePermit, mpsc};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;
use webrtc::peer_connection::RTCPeerConnection;
use webrtc::track::track_local::track_local_static_rtp::TrackLocalStaticRTP;

use super::client::ClientId;
use crate::protocol::messages::ServerMessage;

/// An active streaming session
///
/// Represents a client that is currently receiving media.
/// Includes WebRTC peer connection and metrics tracking.
pub struct StreamingSession {
    /// Client identifier
    pub client_id: ClientId,

    /// Unique session identifier
    pub session_id: Uuid,

    /// WebRTC peer connection (optional until WebRTC fully implemented)
    ///
    /// Wrapped in Arc for sharing with media broadcaster.
    pub peer_connection: Option<Arc<RTCPeerConnection>>,

    /// Session start time
    pub started_at: Instant,

    /// Cancellation token for graceful shutdown
    ///
    /// When cancelled, the session should clean up and terminate.
    pub cancel_token: CancellationToken,

    /// Total bytes sent to this client
    pub bytes_sent: Arc<AtomicU64>,

    /// Total RTP packets sent to this client
    pub packets_sent: Arc<AtomicU64>,

    /// Estimated packet loss count
    ///
    /// Updated based on RTCP feedback.
    pub packets_lost: Arc<AtomicU32>,

    /// Semaphore permit for slot allocation
    ///
    /// This permit is acquired when the session starts and automatically
    /// released when the session is dropped, preventing race conditions
    /// in slot allocation.
    pub slot_permit: Option<OwnedSemaphorePermit>,

    /// Client message sender for sending ICE candidates and other messages
    pub client_sender: Option<mpsc::Sender<ServerMessage>>,

    /// Video track for RTP transmission
    pub video_track: Option<Arc<TrackLocalStaticRTP>>,

    /// Audio track for RTP transmission
    pub audio_track: Option<Arc<TrackLocalStaticRTP>>,
}

impl StreamingSession {
    /// Create a new streaming session
    pub fn new(client_id: ClientId, session_id: Uuid, peer_connection: Option<Arc<RTCPeerConnection>>) -> Self {
        Self {
            client_id,
            session_id,
            peer_connection,
            started_at: Instant::now(),
            cancel_token: CancellationToken::new(),
            bytes_sent: Arc::new(AtomicU64::new(0)),
            packets_sent: Arc::new(AtomicU64::new(0)),
            packets_lost: Arc::new(AtomicU32::new(0)),
            slot_permit: None,
            client_sender: None,
            video_track: None,
            audio_track: None,
        }
    }

    /// Get the session duration
    pub fn duration(&self) -> Duration {
        Instant::now().duration_since(self.started_at)
    }

    /// Cancel the session
    ///
    /// This signals all session-related tasks to shut down gracefully.
    pub fn cancel(&self) {
        self.cancel_token.cancel();
    }

    /// Check if the session is cancelled
    pub fn is_cancelled(&self) -> bool {
        self.cancel_token.is_cancelled()
    }

    /// Get session metrics
    pub fn metrics(&self) -> SessionMetrics {
        SessionMetrics {
            client_id: self.client_id,
            duration: self.duration(),
            bytes_sent: self.bytes_sent.load(std::sync::atomic::Ordering::Relaxed),
            packets_sent: self.packets_sent.load(std::sync::atomic::Ordering::Relaxed),
            packets_lost: self.packets_lost.load(std::sync::atomic::Ordering::Relaxed),
        }
    }
}

impl std::fmt::Debug for StreamingSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamingSession")
            .field("client_id", &self.client_id)
            .field("started_at", &self.started_at)
            .field("duration", &self.duration())
            .field("is_cancelled", &self.is_cancelled())
            .finish()
    }
}

impl Clone for StreamingSession {
    fn clone(&self) -> Self {
        Self {
            client_id: self.client_id,
            session_id: self.session_id,
            peer_connection: self.peer_connection.clone(),
            started_at: self.started_at,
            cancel_token: self.cancel_token.clone(),
            bytes_sent: Arc::clone(&self.bytes_sent),
            packets_sent: Arc::clone(&self.packets_sent),
            packets_lost: Arc::clone(&self.packets_lost),
            slot_permit: None, // Permits cannot be cloned, only the original holds it
            client_sender: self.client_sender.clone(),
            video_track: self.video_track.clone(),
            audio_track: self.audio_track.clone(),
        }
    }
}

/// Session metrics for monitoring and statistics
#[derive(Debug, Clone)]
pub struct SessionMetrics {
    pub client_id: ClientId,
    pub duration: Duration,
    pub bytes_sent: u64,
    pub packets_sent: u64,
    pub packets_lost: u32,
}

impl SessionMetrics {
    /// Calculate packet loss rate (0.0 to 1.0)
    pub fn packet_loss_rate(&self) -> f32 {
        if self.packets_sent == 0 {
            0.0
        } else {
            self.packets_lost as f32 / self.packets_sent as f32
        }
    }

    /// Calculate average bitrate in kbps
    pub fn average_bitrate_kbps(&self) -> f32 {
        if self.duration.as_secs() == 0 {
            0.0
        } else {
            (self.bytes_sent as f32 * 8.0) / (self.duration.as_secs_f32() * 1000.0)
        }
    }
}

/// A session in grace period awaiting reconnection
///
/// When a client disconnects, their session is moved to grace period
/// for up to 30 seconds, allowing them to reconnect without losing their slot.
#[derive(Clone)]
pub struct GraceSession {
    /// Client identifier
    pub client_id: ClientId,

    /// Session token for reconnection authentication
    ///
    /// The client must provide this token to resume the session.
    pub session_token: Uuid,

    /// Timestamp when client disconnected
    pub disconnected_at: Instant,

    /// The original streaming session
    ///
    /// This will be restored if the client reconnects in time.
    pub original_session: StreamingSession,
}

impl GraceSession {
    /// Create a new grace session from an active session
    pub fn new(original_session: StreamingSession) -> Self {
        Self {
            client_id: original_session.client_id,
            session_token: Uuid::new_v4(),
            disconnected_at: Instant::now(),
            original_session,
        }
    }

    /// Check if the grace period has expired
    pub fn is_expired(&self, grace_duration: Duration) -> bool {
        Instant::now().duration_since(self.disconnected_at) > grace_duration
    }

    /// Get the remaining grace time
    pub fn remaining_time(&self, grace_duration: Duration) -> Duration {
        let elapsed = Instant::now().duration_since(self.disconnected_at);
        grace_duration.saturating_sub(elapsed)
    }
}

impl std::fmt::Debug for GraceSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GraceSession")
            .field("client_id", &self.client_id)
            .field("session_token", &self.session_token)
            .field("disconnected_at", &self.disconnected_at)
            .finish()
    }
}

/// Events emitted by the session manager
#[derive(Debug, Clone)]
pub enum SessionEvent {
    /// A new streaming session started
    SessionStarted {
        client_id: ClientId,
    },

    /// A streaming session ended normally
    SessionEnded {
        client_id: ClientId,
        duration: Duration,
        metrics: SessionMetrics,
    },

    /// Client disconnected and entered grace period
    SessionDisconnected {
        client_id: ClientId,
        session_token: Uuid,
    },

    /// Client successfully reconnected
    Reconnected {
        client_id: ClientId,
    },

    /// Grace period expired without reconnection
    GracePeriodExpired {
        client_id: ClientId,
    },

    /// Session error occurred
    SessionError {
        client_id: ClientId,
        error: String,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    #[test]
    fn test_session_metrics_calculations() {
        let metrics = SessionMetrics {
            client_id: Uuid::new_v4(),
            duration: Duration::from_secs(10),
            bytes_sent: 1_000_000, // 1 MB
            packets_sent: 1000,
            packets_lost: 10,
        };

        // Packet loss rate should be 1%
        assert!((metrics.packet_loss_rate() - 0.01).abs() < 0.001);

        // Average bitrate: (1_000_000 * 8) / (10 * 1000) = 800 kbps
        assert!((metrics.average_bitrate_kbps() - 800.0).abs() < 1.0);
    }

    #[test]
    fn test_grace_session_expiry() {
        use webrtc::api::APIBuilder;

        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let api = APIBuilder::new().build();
            let pc = Arc::new(
                api.new_peer_connection(webrtc::peer_connection::configuration::RTCConfiguration::default())
                    .await
                    .unwrap()
            );

            let session = StreamingSession::new(Uuid::new_v4(), Uuid::new_v4(), Some(pc));
            let grace = GraceSession::new(session);

            // Should not be expired immediately
            assert!(!grace.is_expired(Duration::from_secs(30)));

            // Should have approximately 30 seconds remaining
            let remaining = grace.remaining_time(Duration::from_secs(30));
            assert!(remaining.as_secs() >= 29 && remaining.as_secs() <= 30);
        });
    }

    #[test]
    fn test_session_cancellation() {
        use webrtc::api::APIBuilder;

        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let api = APIBuilder::new().build();
            let pc = Arc::new(
                api.new_peer_connection(webrtc::peer_connection::configuration::RTCConfiguration::default())
                    .await
                    .unwrap()
            );

            let session = StreamingSession::new(Uuid::new_v4(), Uuid::new_v4(), Some(pc));

            assert!(!session.is_cancelled());
            session.cancel();
            assert!(session.is_cancelled());
        });
    }
}
