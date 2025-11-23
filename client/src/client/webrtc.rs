//! WebRTC handler with jitter buffer and NACK/PLI support
//!
//! This module handles:
//! - WebRTC peer connection setup
//! - SDP offer/answer exchange
//! - ICE candidate handling
//! - Media track reception
//! - Jitter buffer for smooth playback (streaming-architect recommendation)
//! - NACK (packet retransmission) and PLI (keyframe request) support

use std::sync::Arc;
use std::collections::BTreeMap;
use tokio::sync::{mpsc, broadcast, RwLock, Mutex};
use webrtc::api::APIBuilder;
use webrtc::api::media_engine::MediaEngine;
use webrtc::peer_connection::RTCPeerConnection;
use webrtc::peer_connection::configuration::RTCConfiguration;
use webrtc::peer_connection::sdp::session_description::RTCSessionDescription;
use webrtc::ice_transport::ice_server::RTCIceServer;
use webrtc::ice_transport::ice_candidate::RTCIceCandidateInit;
use webrtc::rtp::packet::Packet as RtpPacket;

use crate::protocol::{ControlMessage, ServerMessage};
use crate::types::{ClientError, ClientEvent};
use crate::types::config::JitterBufferConfig;

/// Jitter buffer for smooth media playback
///
/// Buffers incoming RTP packets to absorb network jitter and
/// deliver frames at consistent intervals.
pub struct JitterBuffer {
    /// Buffered packets ordered by sequence number
    packets: Arc<Mutex<BTreeMap<u32, RtpPacket>>>,

    /// Configuration
    config: JitterBufferConfig,

    /// Last played sequence number
    last_played_seq: Arc<RwLock<u32>>,
}

impl JitterBuffer {
    pub fn new(config: JitterBufferConfig) -> Self {
        Self {
            packets: Arc::new(Mutex::new(BTreeMap::new())),
            config,
            last_played_seq: Arc::new(RwLock::new(0)),
        }
    }

    /// Add a packet to the jitter buffer
    pub async fn add_packet(&self, packet: RtpPacket) {
        let mut packets = self.packets.lock().await;

        // Check buffer size limit
        if packets.len() >= self.config.max_packets {
            // Remove oldest packet
            if let Some((&oldest_seq, _)) = packets.iter().next() {
                packets.remove(&oldest_seq);
                tracing::warn!("Jitter buffer overflow, dropped packet seq={}", oldest_seq);
            }
        }

        packets.insert(packet.header.sequence_number.into(), packet);
    }

    /// Get the next packet to play (if available)
    pub async fn pop_next_packet(&self) -> Option<RtpPacket> {
        let mut packets = self.packets.lock().await;
        let mut last_seq = self.last_played_seq.write().await;

        // Try to get next sequential packet
        let next_seq = last_seq.wrapping_add(1);

        if let Some(packet) = packets.remove(&next_seq) {
            *last_seq = next_seq;
            Some(packet)
        } else {
            // Packet not available yet (out of order or lost)
            None
        }
    }

    /// Detect packet loss (gap in sequence numbers)
    pub async fn detect_packet_loss(&self) -> Vec<u32> {
        let packets = self.packets.lock().await;
        let last_seq = *self.last_played_seq.read().await;

        let mut missing = Vec::new();

        if let Some((&max_seq, _)) = packets.iter().next_back() {
            for seq in (last_seq + 1)..max_seq {
                if !packets.contains_key(&seq) {
                    missing.push(seq);
                }
            }
        }

        missing
    }
}

/// WebRTC handler
pub struct WebRTCHandler {
    /// WebRTC peer connection
    peer_connection: Arc<RwLock<Option<Arc<RTCPeerConnection>>>>,

    /// Jitter buffer for video
    video_jitter_buffer: Arc<JitterBuffer>,

    /// Jitter buffer for audio
    audio_jitter_buffer: Arc<JitterBuffer>,

    /// STUN server URLs
    stun_servers: Vec<String>,

    /// Connection message sender
    send_tx: mpsc::Sender<ControlMessage>,

    /// Event bus
    event_tx: broadcast::Sender<ClientEvent>,

    /// Jitter buffer configuration
    jitter_config: JitterBufferConfig,
}

impl WebRTCHandler {
    /// Create a new WebRTC handler
    pub fn new(
        stun_servers: Vec<String>,
        jitter_config: JitterBufferConfig,
        send_tx: mpsc::Sender<ControlMessage>,
        event_tx: broadcast::Sender<ClientEvent>,
    ) -> Self {
        Self {
            peer_connection: Arc::new(RwLock::new(None)),
            video_jitter_buffer: Arc::new(JitterBuffer::new(jitter_config.clone())),
            audio_jitter_buffer: Arc::new(JitterBuffer::new(jitter_config.clone())),
            stun_servers,
            send_tx,
            event_tx,
            jitter_config,
        }
    }

    /// Start listening for server messages
    pub async fn start(
        self: Arc<Self>,
        mut message_rx: broadcast::Receiver<ServerMessage>,
    ) {
        tracing::info!("WebRTC handler started");

        loop {
            match message_rx.recv().await {
                Ok(msg) => {
                    if let Err(e) = self.handle_message(&msg).await {
                        tracing::error!("Error handling WebRTC message: {}", e);
                    }
                }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    tracing::warn!("WebRTC handler lagged by {} messages", n);
                }
                Err(broadcast::error::RecvError::Closed) => {
                    tracing::info!("WebRTC handler message channel closed");
                    break;
                }
            }
        }
    }

    /// Handle server message
    async fn handle_message(&self, msg: &ServerMessage) -> Result<(), ClientError> {
        match msg {
            ServerMessage::StreamingReady { session_id } => {
                tracing::info!("Streaming ready, session: {}", session_id);
                self.start_webrtc_negotiation().await?;
            }
            ServerMessage::Answer { sdp } => {
                tracing::info!("Received SDP answer");
                self.handle_answer(sdp.clone()).await?;
            }
            ServerMessage::IceCandidate { candidate, sdp_mid, sdp_mline_index } => {
                tracing::debug!("Received ICE candidate");
                self.handle_ice_candidate(
                    candidate.clone(),
                    sdp_mid.clone(),
                    *sdp_mline_index,
                ).await?;
            }
            _ => {
                // Ignore other messages
            }
        }

        Ok(())
    }

    /// Start WebRTC negotiation (create offer)
    async fn start_webrtc_negotiation(&self) -> Result<(), ClientError> {
        tracing::info!("Starting WebRTC negotiation");

        // Create peer connection
        let peer_connection = self.create_peer_connection().await?;

        // Create offer
        let offer = peer_connection.create_offer(None).await?;

        // Set local description
        peer_connection.set_local_description(offer.clone()).await?;

        tracing::info!("Created SDP offer");

        // Send offer to server
        self.send_tx.send(ControlMessage::Offer {
            sdp: offer.sdp,
        }).await.map_err(|_| ClientError::NotConnected)?;

        // Store peer connection
        *self.peer_connection.write().await = Some(peer_connection);

        Ok(())
    }

    /// Create RTCPeerConnection with STUN servers
    async fn create_peer_connection(&self) -> Result<Arc<RTCPeerConnection>, ClientError> {
        // Create media engine
        let mut media_engine = MediaEngine::default();
        media_engine.register_default_codecs()?;

        // Build API
        let api = APIBuilder::new()
            .with_media_engine(media_engine)
            .build();

        // Configure ICE servers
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
        let peer_connection = Arc::new(api.new_peer_connection(config).await?);

        // Setup track handler
        let video_jitter = Arc::clone(&self.video_jitter_buffer);
        let audio_jitter = Arc::clone(&self.audio_jitter_buffer);
        let event_tx = self.event_tx.clone();

        peer_connection.on_track(Box::new(move |track, _receiver, _transceiver| {
            let video_jitter = Arc::clone(&video_jitter);
            let audio_jitter = Arc::clone(&audio_jitter);
            let event_tx = event_tx.clone();

            Box::pin(async move {
                tracing::info!("Received track: kind={}", track.kind());

                // Emit stream started event
                let _ = event_tx.send(ClientEvent::StreamStarted);

                // TODO: Implement actual media reception and jitter buffering
                // This would involve:
                // 1. Reading RTP packets from track
                // 2. Adding packets to jitter buffer
                // 3. Detecting packet loss and sending NACK
                // 4. Requesting keyframes via PLI when needed
                // 5. Passing frames to media player

                tracing::info!("Track handler setup complete (placeholder)");
            })
        }));

        // Setup ICE candidate handler
        let send_tx = self.send_tx.clone();
        peer_connection.on_ice_candidate(Box::new(move |candidate| {
            let send_tx = send_tx.clone();

            Box::pin(async move {
                if let Some(candidate) = candidate {
                    let candidate_init = candidate.to_json().unwrap_or_default();

                    tracing::debug!("Generated ICE candidate");

                    let _ = send_tx.send(ControlMessage::IceCandidate {
                        candidate: candidate_init.candidate,
                        sdp_mid: candidate_init.sdp_mid.unwrap_or_default(),
                        sdp_mline_index: candidate_init.sdp_mline_index.unwrap_or(0),
                    }).await;
                }
            })
        }));

        tracing::info!("Created peer connection with {} STUN servers", self.stun_servers.len());

        Ok(peer_connection)
    }

    /// Handle SDP answer from server
    async fn handle_answer(&self, sdp: String) -> Result<(), ClientError> {
        let peer_connection = self.peer_connection.read().await
            .as_ref()
            .ok_or(ClientError::InvalidState("No peer connection".to_string()))?
            .clone();

        let answer = RTCSessionDescription::answer(sdp)?;
        peer_connection.set_remote_description(answer).await?;

        tracing::info!("Set remote description (answer)");

        Ok(())
    }

    /// Handle ICE candidate from server
    async fn handle_ice_candidate(
        &self,
        candidate: String,
        sdp_mid: String,
        sdp_mline_index: u16,
    ) -> Result<(), ClientError> {
        let peer_connection = self.peer_connection.read().await
            .as_ref()
            .ok_or(ClientError::InvalidState("No peer connection".to_string()))?
            .clone();

        let ice_candidate = RTCIceCandidateInit {
            candidate,
            sdp_mid: Some(sdp_mid),
            sdp_mline_index: Some(sdp_mline_index),
            username_fragment: None,
        };

        peer_connection.add_ice_candidate(ice_candidate).await?;

        tracing::debug!("Added ICE candidate");

        Ok(())
    }

    /// Close the WebRTC connection
    pub async fn close(&self) -> Result<(), ClientError> {
        if let Some(pc) = self.peer_connection.write().await.take() {
            pc.close().await?;
            tracing::info!("WebRTC connection closed");
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_jitter_buffer_creation() {
        let config = JitterBufferConfig::default();
        let jitter = JitterBuffer::new(config);

        // Initially empty
        assert!(jitter.pop_next_packet().await.is_none());
    }

    #[tokio::test]
    async fn test_webrtc_handler_creation() {
        let (send_tx, _send_rx) = mpsc::channel(32);
        let (event_tx, _event_rx) = broadcast::channel(128);
        let jitter_config = JitterBufferConfig::default();
        let stun_servers = vec!["stun:stun.l.google.com:19302".to_string()];

        let _handler = WebRTCHandler::new(
            stun_servers,
            jitter_config,
            send_tx,
            event_tx,
        );

        // Handler created successfully
    }
}
