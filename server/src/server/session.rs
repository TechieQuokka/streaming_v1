use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use dashmap::DashMap;
use uuid::Uuid;
use webrtc::peer_connection::RTCPeerConnection;
use webrtc::peer_connection::configuration::RTCConfiguration;
use webrtc::ice_transport::ice_server::RTCIceServer;
use webrtc::api::media_engine::MediaEngine;
use webrtc::api::APIBuilder;

use crate::types::{
    client::ClientId,
    session::{StreamingSession, GraceSession},
    error::{StreamingError, SessionError},
};
use crate::server::queue::QueueManager;
use crate::server::broadcaster::MediaBroadcaster;

/// Session manager for handling active streaming sessions
pub struct SessionManager {
    /// Active streaming sessions (max N concurrent)
    active_sessions: Arc<DashMap<ClientId, StreamingSession>>,

    /// Sessions in grace period (reconnection allowed)
    grace_sessions: Arc<DashMap<ClientId, GraceSession>>,

    /// Semaphore to prevent slot allocation race conditions
    /// This ensures only max_slots sessions can be active simultaneously
    slot_semaphore: Arc<Semaphore>,

    /// Maximum concurrent sessions
    max_slots: usize,

    /// Grace period duration
    grace_period: Duration,

    /// STUN server URLs for NAT traversal
    stun_servers: Vec<String>,

    /// Queue manager reference (for promotion)
    queue_manager: Arc<QueueManager>,

    /// Media broadcaster reference (for registering tracks)
    broadcaster: Option<Arc<MediaBroadcaster>>,
}

impl SessionManager {
    pub fn new(
        max_slots: usize,
        grace_period: Duration,
        stun_servers: Vec<String>,
        queue_manager: Arc<QueueManager>,
    ) -> Self {
        Self {
            active_sessions: Arc::new(DashMap::new()),
            grace_sessions: Arc::new(DashMap::new()),
            slot_semaphore: Arc::new(Semaphore::new(max_slots)),
            max_slots,
            grace_period,
            stun_servers,
            queue_manager,
            broadcaster: None,
        }
    }

    /// Set the media broadcaster for track registration
    pub fn set_broadcaster(&mut self, broadcaster: Arc<MediaBroadcaster>) {
        self.broadcaster = Some(broadcaster);
    }

    /// Start a new streaming session for a client
    ///
    /// Uses a semaphore to prevent race conditions where multiple clients
    /// could be promoted simultaneously and exceed the slot limit.
    pub async fn start_session(&self, client_id: ClientId) -> Result<Uuid, StreamingError> {
        // Acquire semaphore permit - this blocks if all slots are taken
        // This prevents race conditions in slot allocation
        let permit = Arc::clone(&self.slot_semaphore)
            .acquire_owned()
            .await
            .map_err(|_| SessionError::NoSlotsAvailable { max: self.max_slots })?;

        tracing::debug!(
            "Acquired slot permit for client {} ({} slots available)",
            client_id,
            self.slot_semaphore.available_permits()
        );

        // Create session
        let session_id = Uuid::new_v4();
        let session = StreamingSession {
            client_id,
            session_id,
            peer_connection: None, // WebRTC to be implemented
            started_at: Instant::now(),
            cancel_token: CancellationToken::new(),
            bytes_sent: Arc::new(AtomicU64::new(0)),
            packets_sent: Arc::new(AtomicU64::new(0)),
            packets_lost: Arc::new(AtomicU32::new(0)),
            slot_permit: Some(permit), // Store permit - will be released on drop
            client_sender: None,
            video_track: None,
            audio_track: None,
        };

        tracing::info!(
            "Started session {} for client {} ({} active sessions)",
            session_id,
            client_id,
            self.active_sessions.len() + 1
        );

        // Insert session into active sessions
        // Note: We must insert the session itself (not cloned) so the permit stays with it
        self.active_sessions.insert(client_id, session);

        // Note: Session lifecycle is managed through the cancel_token
        // The slot_permit will be automatically released when the session is dropped
        // Background tasks should spawn their own handlers for session management

        Ok(session_id)
    }

    /// Run a streaming session (with timeout and cancellation)
    ///
    /// This method can be spawned as a background task to manage session lifecycle.
    /// It handles automatic cleanup on cancellation or timeout.
    ///
    /// # Example
    /// ```no_run
    /// # use streaming_v1::server::SessionManager;
    /// # use uuid::Uuid;
    /// # tokio_test::block_on(async {
    /// # let session_manager = /* ... */;
    /// let client_id = Uuid::new_v4();
    /// let session = /* obtain from active_sessions */;
    /// tokio::spawn(async move {
    ///     session_manager.run_session(session).await;
    /// });
    /// # });
    /// ```
    #[allow(dead_code)] // Reserved for future session lifecycle management
    async fn run_session(&self, session: StreamingSession) {
        let client_id = session.client_id;
        let cancel_token = session.cancel_token.clone();

        tokio::select! {
            _ = cancel_token.cancelled() => {
                tracing::info!("Session {} cancelled by user", session.session_id);
            }
            _ = tokio::time::sleep(Duration::from_secs(3600)) => {
                tracing::warn!("Session {} timed out after 1 hour", session.session_id);
            }
        }

        // End session
        self.end_session(client_id).await;
    }

    /// End a streaming session
    pub async fn end_session(&self, client_id: ClientId) {
        if let Some((_, session)) = self.active_sessions.remove(&client_id) {
            let duration = Instant::now().duration_since(session.started_at);

            tracing::info!(
                "Ended session {} for client {} (duration: {:?})",
                session.session_id,
                client_id,
                duration
            );

            // Update queue manager's average duration
            self.queue_manager.update_avg_duration(duration).await;

            // Promote next client from queue
            self.promote_next_client().await;
        }
    }

    /// Handle client disconnection (enter grace period)
    pub async fn handle_disconnect(&self, client_id: ClientId) -> Result<Uuid, StreamingError> {
        if let Some((_, session)) = self.active_sessions.remove(&client_id) {
            // Create session token for reconnection
            let session_token = Uuid::new_v4();

            let grace_session = GraceSession {
                client_id,
                session_token,
                disconnected_at: Instant::now(),
                original_session: session,
            };

            self.grace_sessions.insert(client_id, grace_session.clone());

            tracing::info!(
                "Client {} entered grace period (token: {})",
                client_id,
                session_token
            );

            // Spawn grace period expiration task
            let manager = Arc::new(self.clone());
            let grace_period = self.grace_period;
            tokio::spawn(async move {
                tokio::time::sleep(grace_period).await;
                manager.expire_grace_period(client_id).await;
            });

            Ok(session_token)
        } else {
            Err(SessionError::NotFound(client_id).into())
        }
    }

    /// Reconnect a client within grace period
    pub async fn reconnect(
        &self,
        client_id: ClientId,
        session_token: Uuid,
    ) -> Result<(), StreamingError> {
        if let Some((_, grace)) = self.grace_sessions.remove(&client_id) {
            // Verify token
            if grace.session_token != session_token {
                return Err(SessionError::InvalidToken.into());
            }

            // Check if grace period expired
            let elapsed = Instant::now().duration_since(grace.disconnected_at);
            if elapsed > self.grace_period {
                return Err(SessionError::GracePeriodExpired.into());
            }

            // Restore session
            self.active_sessions.insert(client_id, grace.original_session);

            tracing::info!("Client {} reconnected successfully", client_id);

            Ok(())
        } else {
            Err(SessionError::GracePeriodExpired.into())
        }
    }

    /// Expire grace period for a client
    async fn expire_grace_period(&self, client_id: ClientId) {
        if let Some((_, grace)) = self.grace_sessions.remove(&client_id) {
            tracing::warn!(
                "Grace period expired for client {} (session {})",
                client_id,
                grace.original_session.session_id
            );

            // Update average duration
            let duration = Instant::now()
                .duration_since(grace.original_session.started_at);
            self.queue_manager.update_avg_duration(duration).await;

            // Promote next client
            self.promote_next_client().await;
        }
    }

    /// Promote the next client from queue
    async fn promote_next_client(&self) {
        // Check if slots available
        if self.active_sessions.len() >= self.max_slots {
            tracing::debug!("No slots available for promotion");
            return;
        }

        // Dequeue next client
        if let Some(client) = self.queue_manager.dequeue().await {
            tracing::info!("Promoting client {} from queue", client.id);

            // Notify client that streaming is ready
            if let Err(e) = client.sender.send(crate::protocol::messages::ServerMessage::StreamingReady {
                session_id: Uuid::new_v4().to_string(),
            }).await {
                tracing::error!("Failed to notify promoted client: {}", e);
                return;
            }

            // Start session
            if let Err(e) = self.start_session(client.id).await {
                tracing::error!("Failed to start session for promoted client: {}", e);
            }
        }
    }

    /// Cancel a session
    pub async fn cancel_session(&self, client_id: ClientId) -> Result<(), StreamingError> {
        if let Some(session) = self.active_sessions.get(&client_id) {
            session.cancel_token.cancel();
            Ok(())
        } else {
            Err(SessionError::NotFound(client_id).into())
        }
    }

    /// Get session statistics
    pub fn get_stats(&self) -> SessionStats {
        SessionStats {
            active_count: self.active_sessions.len(),
            grace_count: self.grace_sessions.len(),
            available_slots: self.max_slots.saturating_sub(self.active_sessions.len()),
        }
    }

    /// Create a new WebRTC peer connection with STUN servers configured
    async fn create_peer_connection(&self) -> Result<Arc<RTCPeerConnection>, StreamingError> {
        // Create a MediaEngine
        let mut media_engine = MediaEngine::default();

        // Register default codecs (H.264 for video, Opus for audio)
        media_engine.register_default_codecs()?;

        // Create API with MediaEngine
        let api = APIBuilder::new()
            .with_media_engine(media_engine)
            .build();

        // Configure ICE servers (STUN) for NAT traversal
        let ice_servers = self.stun_servers
            .iter()
            .map(|url| RTCIceServer {
                urls: vec![url.clone()],
                ..Default::default()
            })
            .collect();

        let config = RTCConfiguration {
            ice_servers,
            ..Default::default()
        };

        // Create peer connection
        let peer_connection = api.new_peer_connection(config).await?;

        tracing::info!("Created new RTCPeerConnection with {} STUN servers", self.stun_servers.len());

        Ok(Arc::new(peer_connection))
    }

    /// Handle WebRTC Offer from client and generate Answer
    pub async fn handle_offer(
        &self,
        client_id: ClientId,
        offer_sdp: String,
        client_sender: tokio::sync::mpsc::Sender<crate::protocol::messages::ServerMessage>,
    ) -> Result<String, StreamingError> {
        // Get or create peer connection for this session
        let mut session = self.active_sessions
            .get_mut(&client_id)
            .ok_or(SessionError::NotFound(client_id))?;

        let peer_connection = if let Some(pc) = &session.peer_connection {
            Arc::clone(pc)
        } else {
            // Create new peer connection
            let pc = self.create_peer_connection().await?;

            // Add media tracks (video and audio) and get track references
            let (video_track, audio_track) = self.add_media_tracks(&pc).await?;

            // Setup ICE candidate handling with client sender
            self.setup_ice_handler(&pc, client_id, client_sender.clone()).await?;

            // Store tracks and sender in session
            {
                let session_mut = session.value_mut();
                session_mut.peer_connection = Some(Arc::clone(&pc));
                session_mut.video_track = Some(Arc::clone(&video_track));
                session_mut.audio_track = Some(Arc::clone(&audio_track));
                session_mut.client_sender = Some(client_sender);
            }

            // Register tracks with broadcaster if available
            if let Some(broadcaster) = &self.broadcaster {
                let session_id = session.session_id;
                broadcaster.add_peer(client_id, session_id, video_track, audio_track).await?;
                tracing::debug!("Registered WebRTC tracks with broadcaster for client {}", client_id);
            }

            pc
        };

        // Parse and set remote description (offer)
        use webrtc::peer_connection::sdp::session_description::RTCSessionDescription;
        let offer = RTCSessionDescription::offer(offer_sdp)?;
        peer_connection.set_remote_description(offer).await?;

        tracing::debug!("Set remote description (offer) for client {}", client_id);

        // Create answer
        let answer = peer_connection.create_answer(None).await?;

        // Set local description (answer)
        peer_connection.set_local_description(answer.clone()).await?;

        tracing::info!("Created and set local description (answer) for client {}", client_id);

        Ok(answer.sdp)
    }

    /// Add ICE candidate to peer connection
    pub async fn add_ice_candidate(
        &self,
        client_id: ClientId,
        candidate: String,
        sdp_mid: String,
        sdp_mline_index: u16,
    ) -> Result<(), StreamingError> {
        let session = self.active_sessions
            .get(&client_id)
            .ok_or(SessionError::NotFound(client_id))?;

        let peer_connection = session.peer_connection
            .as_ref()
            .ok_or(SessionError::OperationFailed("No peer connection".to_string()))?;

        // Create ICE candidate
        use webrtc::ice_transport::ice_candidate::RTCIceCandidateInit;
        let ice_candidate = RTCIceCandidateInit {
            candidate,
            sdp_mid: Some(sdp_mid),
            sdp_mline_index: Some(sdp_mline_index),
            username_fragment: None,
        };

        // Add to peer connection
        peer_connection.add_ice_candidate(ice_candidate).await?;

        tracing::trace!("Added ICE candidate for client {}", client_id);

        Ok(())
    }

    /// Add media tracks to peer connection and return them for registration
    async fn add_media_tracks(
        &self,
        peer_connection: &Arc<RTCPeerConnection>,
    ) -> Result<(Arc<webrtc::track::track_local::track_local_static_rtp::TrackLocalStaticRTP>, Arc<webrtc::track::track_local::track_local_static_rtp::TrackLocalStaticRTP>), StreamingError> {
        use webrtc::track::track_local::track_local_static_rtp::TrackLocalStaticRTP;
        use webrtc::rtp_transceiver::rtp_codec::RTCRtpCodecCapability;

        // Create video track (H.264)
        let video_track = Arc::new(TrackLocalStaticRTP::new(
            RTCRtpCodecCapability {
                mime_type: "video/H264".to_owned(),
                clock_rate: 90000,
                channels: 0,
                sdp_fmtp_line: "".to_owned(),
                rtcp_feedback: vec![],
            },
            "video".to_owned(),
            "streaming_v1".to_owned(),
        ));

        peer_connection.add_track(Arc::clone(&video_track) as Arc<dyn webrtc::track::track_local::TrackLocal + Send + Sync>).await?;

        tracing::debug!("Added video track (H.264)");

        // Create audio track (Opus)
        let audio_track = Arc::new(TrackLocalStaticRTP::new(
            RTCRtpCodecCapability {
                mime_type: "audio/opus".to_owned(),
                clock_rate: 48000,
                channels: 2,
                sdp_fmtp_line: "".to_owned(),
                rtcp_feedback: vec![],
            },
            "audio".to_owned(),
            "streaming_v1".to_owned(),
        ));

        peer_connection.add_track(Arc::clone(&audio_track) as Arc<dyn webrtc::track::track_local::TrackLocal + Send + Sync>).await?;

        tracing::debug!("Added audio track (Opus)");

        Ok((video_track, audio_track))
    }

    /// Setup ICE candidate event handler
    async fn setup_ice_handler(
        &self,
        peer_connection: &Arc<RTCPeerConnection>,
        client_id: ClientId,
        client_sender: tokio::sync::mpsc::Sender<crate::protocol::messages::ServerMessage>,
    ) -> Result<(), StreamingError> {
        use webrtc::ice_transport::ice_candidate::RTCIceCandidate;

        // Setup ICE candidate callback
        peer_connection.on_ice_candidate(Box::new(move |candidate: Option<RTCIceCandidate>| {
            let client_id = client_id;
            let sender = client_sender.clone();
            Box::pin(async move {
                if let Some(candidate) = candidate {
                    let candidate_init = candidate.to_json().unwrap_or_default();

                    tracing::debug!(
                        "Generated ICE candidate for client {}: {}",
                        client_id,
                        candidate_init.candidate
                    );

                    // Send ICE candidate to client
                    let ice_msg = crate::protocol::messages::ServerMessage::IceCandidate {
                        candidate: candidate_init.candidate,
                        sdp_mid: candidate_init.sdp_mid.unwrap_or_default(),
                        sdp_mline_index: candidate_init.sdp_mline_index.unwrap_or(0),
                    };

                    if let Err(e) = sender.send(ice_msg).await {
                        tracing::error!(
                            "Failed to send ICE candidate to client {}: {}",
                            client_id,
                            e
                        );
                    } else {
                        tracing::trace!("Sent ICE candidate to client {}", client_id);
                    }
                }
            })
        }));

        tracing::debug!("Setup ICE candidate handler for client {}", client_id);

        Ok(())
    }
}

impl Clone for SessionManager {
    fn clone(&self) -> Self {
        Self {
            active_sessions: Arc::clone(&self.active_sessions),
            grace_sessions: Arc::clone(&self.grace_sessions),
            slot_semaphore: Arc::clone(&self.slot_semaphore),
            max_slots: self.max_slots,
            grace_period: self.grace_period,
            stun_servers: self.stun_servers.clone(),
            queue_manager: Arc::clone(&self.queue_manager),
            broadcaster: self.broadcaster.clone(),
        }
    }
}

/// Session statistics
#[derive(Debug, Clone)]
pub struct SessionStats {
    pub active_count: usize,
    pub grace_count: usize,
    pub available_slots: usize,
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::broadcast;

    #[tokio::test]
    async fn test_session_start_and_end() {
        let (event_tx, _) = broadcast::channel(10);
        let queue_manager = Arc::new(QueueManager::new(event_tx));
        let stun_servers = vec!["stun:stun.l.google.com:19302".to_string()];
        let session_manager = SessionManager::new(3, Duration::from_secs(30), stun_servers, queue_manager);

        let client_id = Uuid::new_v4();
        let _session_id = session_manager.start_session(client_id).await.unwrap();

        assert_eq!(session_manager.get_stats().active_count, 1);

        session_manager.end_session(client_id).await;

        assert_eq!(session_manager.get_stats().active_count, 0);
    }

    #[tokio::test]
    async fn test_max_slots() {
        let (event_tx, _) = broadcast::channel(10);
        let queue_manager = Arc::new(QueueManager::new(event_tx));
        let stun_servers = vec!["stun:stun.l.google.com:19302".to_string()];
        let session_manager = SessionManager::new(2, Duration::from_secs(30), stun_servers, queue_manager);

        let client1 = Uuid::new_v4();
        let client2 = Uuid::new_v4();
        let client3 = Uuid::new_v4();

        session_manager.start_session(client1).await.unwrap();
        session_manager.start_session(client2).await.unwrap();

        // Third session should block (timeout means it's waiting for a slot)
        let result = tokio::time::timeout(
            Duration::from_millis(100),
            session_manager.start_session(client3)
        ).await;

        // Timeout means the session is blocked waiting for a slot, which is correct behavior
        assert!(result.is_err(), "Third session should timeout waiting for available slot");
    }

    #[tokio::test]
    async fn test_grace_period_reconnection() {
        let (event_tx, _) = broadcast::channel(10);
        let queue_manager = Arc::new(QueueManager::new(event_tx));
        let stun_servers = vec!["stun:stun.l.google.com:19302".to_string()];
        let session_manager = SessionManager::new(3, Duration::from_secs(30), stun_servers, queue_manager);

        let client_id = Uuid::new_v4();
        session_manager.start_session(client_id).await.unwrap();

        // Disconnect
        let token = session_manager.handle_disconnect(client_id).await.unwrap();

        assert_eq!(session_manager.get_stats().active_count, 0);
        assert_eq!(session_manager.get_stats().grace_count, 1);

        // Reconnect
        session_manager.reconnect(client_id, token).await.unwrap();

        assert_eq!(session_manager.get_stats().active_count, 1);
        assert_eq!(session_manager.get_stats().grace_count, 0);
    }
}
