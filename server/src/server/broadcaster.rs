use std::sync::Arc;
use std::sync::atomic::{AtomicU16, AtomicU32, Ordering};
use tokio::sync::RwLock;
use dashmap::DashMap;
use uuid::Uuid;
use webrtc::track::track_local::track_local_static_rtp::TrackLocalStaticRTP;
use webrtc::track::track_local::TrackLocalWriter;
use webrtc::rtp::packet::Packet as RtpPacket;
use webrtc::rtp::header::{Header as RtpHeader};

use crate::types::{
    client::ClientId,
    error::{StreamingError, MediaError},
};
use crate::media::{MediaSource, MediaFrame, FrameType};

/// Media broadcaster for distributing media to multiple clients
/// Implements Selective Forwarding Unit (SFU) pattern
pub struct MediaBroadcaster {
    /// Connected peers (client_id -> peer info)
    peers: Arc<DashMap<ClientId, PeerInfo>>,

    /// Media source
    source: Arc<RwLock<Box<dyn MediaSource>>>,

    /// Broadcasting state
    is_broadcasting: Arc<RwLock<bool>>,

    /// Video RTP sequence number (shared across all peers)
    video_seq_num: Arc<AtomicU16>,

    /// Audio RTP sequence number (shared across all peers)
    audio_seq_num: Arc<AtomicU16>,

    /// Video timestamp base (increments based on frame rate)
    video_timestamp: Arc<AtomicU32>,

    /// Audio timestamp base (increments based on sample rate)
    audio_timestamp: Arc<AtomicU32>,

    /// SSRC for video stream
    video_ssrc: u32,

    /// SSRC for audio stream
    audio_ssrc: u32,
}

/// Information about a connected peer with WebRTC tracks
#[derive(Clone)]
pub struct PeerInfo {
    pub client_id: ClientId,
    pub session_id: Uuid,
    pub video_track: Option<Arc<TrackLocalStaticRTP>>,
    pub audio_track: Option<Arc<TrackLocalStaticRTP>>,
}

impl MediaBroadcaster {
    pub fn new(source: Box<dyn MediaSource>) -> Self {
        // Generate random SSRCs for RTP streams
        use std::time::{SystemTime, UNIX_EPOCH};
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u32;

        Self {
            peers: Arc::new(DashMap::new()),
            source: Arc::new(RwLock::new(source)),
            is_broadcasting: Arc::new(RwLock::new(false)),
            video_seq_num: Arc::new(AtomicU16::new(0)),
            audio_seq_num: Arc::new(AtomicU16::new(0)),
            video_timestamp: Arc::new(AtomicU32::new(0)),
            audio_timestamp: Arc::new(AtomicU32::new(0)),
            video_ssrc: timestamp,
            audio_ssrc: timestamp.wrapping_add(1),
        }
    }

    /// Add a peer to receive media with WebRTC tracks
    pub async fn add_peer(
        &self,
        client_id: ClientId,
        session_id: Uuid,
        video_track: Arc<TrackLocalStaticRTP>,
        audio_track: Arc<TrackLocalStaticRTP>,
    ) -> Result<(), StreamingError> {
        let peer_info = PeerInfo {
            client_id,
            session_id,
            video_track: Some(video_track),
            audio_track: Some(audio_track),
        };

        self.peers.insert(client_id, peer_info);

        tracing::info!(
            "Added peer {} (session {}) to broadcaster with WebRTC tracks ({} total peers)",
            client_id,
            session_id,
            self.peers.len()
        );

        Ok(())
    }

    /// Remove a peer
    pub async fn remove_peer(&self, client_id: ClientId) {
        if self.peers.remove(&client_id).is_some() {
            tracing::info!(
                "Removed peer {} from broadcaster ({} remaining peers)",
                client_id,
                self.peers.len()
            );
        }
    }

    /// Start broadcasting media to all connected peers
    pub async fn start_broadcast(self: Arc<Self>) -> Result<(), StreamingError> {
        {
            let mut is_broadcasting = self.is_broadcasting.write().await;
            if *is_broadcasting {
                return Err(MediaError::AlreadyBroadcasting.into());
            }
            *is_broadcasting = true;
        }

        tracing::info!("Starting media broadcast");

        loop {
            // Get next frame from source
            let frame = {
                let mut source = self.source.write().await;
                match source.next_frame().await {
                    Ok(f) => f,
                    Err(MediaError::EndOfStream) => {
                        tracing::info!("Media source ended");
                        break;
                    }
                    Err(e) => {
                        tracing::error!("Media source error: {}", e);
                        continue;
                    }
                }
            };

            // Broadcast to all peers
            self.broadcast_frame(&frame).await;

            // Check if should continue broadcasting
            let is_broadcasting = *self.is_broadcasting.read().await;
            if !is_broadcasting {
                tracing::info!("Broadcast stopped");
                break;
            }
        }

        *self.is_broadcasting.write().await = false;
        Ok(())
    }

    /// Broadcast a single frame to all peers
    async fn broadcast_frame(&self, frame: &MediaFrame) {
        let peer_count = self.peers.len();
        if peer_count == 0 {
            return;
        }

        tracing::trace!(
            "Broadcasting frame (type: {:?}, size: {} bytes) to {} peers",
            frame.frame_type,
            frame.data.len(),
            peer_count
        );

        // Create RTP packets from the frame
        let rtp_packets = self.create_rtp_packets(frame);

        // Send to all peers
        for packet in &rtp_packets {
            for peer in self.peers.iter() {
                self.send_to_peer(&peer, packet, frame).await;
            }
        }
    }

    /// Create RTP packets from a media frame
    fn create_rtp_packets(&self, frame: &MediaFrame) -> Vec<RtpPacket> {
        const MAX_RTP_PAYLOAD: usize = 1200; // MTU - headers
        let mut packets = Vec::new();

        let (seq_num, timestamp, ssrc, payload_type) = match frame.frame_type {
            FrameType::VideoKeyframe | FrameType::VideoDelta => {
                let seq = self.video_seq_num.fetch_add(1, Ordering::Relaxed);
                let ts = self.video_timestamp.load(Ordering::Relaxed);
                (seq, ts, self.video_ssrc, 96u8) // H.264 payload type
            }
            FrameType::Audio => {
                let seq = self.audio_seq_num.fetch_add(1, Ordering::Relaxed);
                let ts = self.audio_timestamp.load(Ordering::Relaxed);
                (seq, ts, self.audio_ssrc, 111u8) // Opus payload type
            }
        };

        // Fragment frame data if necessary
        let mut offset = 0;
        let data_len = frame.data.len();

        while offset < data_len {
            let chunk_size = std::cmp::min(MAX_RTP_PAYLOAD, data_len - offset);
            let chunk = frame.data.slice(offset..offset + chunk_size);

            let header = RtpHeader {
                version: 2,
                padding: false,
                extension: false,
                marker: offset + chunk_size >= data_len, // Last packet
                payload_type,
                sequence_number: seq_num.wrapping_add((packets.len()) as u16),
                timestamp,
                ssrc,
                ..Default::default()
            };

            let packet = RtpPacket {
                header,
                payload: chunk.to_vec().into(),
            };

            packets.push(packet);
            offset += chunk_size;
        }

        // Update timestamps for next frame
        match frame.frame_type {
            FrameType::VideoKeyframe | FrameType::VideoDelta => {
                // 90kHz clock, 30 fps = 3000 ticks per frame
                self.video_timestamp.fetch_add(3000, Ordering::Relaxed);
            }
            FrameType::Audio => {
                // 48kHz clock, 20ms frames = 960 samples
                self.audio_timestamp.fetch_add(960, Ordering::Relaxed);
            }
        }

        packets
    }

    /// Send RTP packet to a specific peer
    async fn send_to_peer(&self, peer: &PeerInfo, packet: &RtpPacket, frame: &MediaFrame) {
        let track = match frame.frame_type {
            FrameType::VideoKeyframe | FrameType::VideoDelta => {
                peer.video_track.as_ref()
            }
            FrameType::Audio => {
                peer.audio_track.as_ref()
            }
        };

        if let Some(track) = track {
            if let Err(e) = track.write_rtp(packet).await {
                tracing::warn!(
                    "Failed to send RTP packet to client {} (session {}): {}",
                    peer.client_id,
                    peer.session_id,
                    e
                );
            } else {
                tracing::trace!(
                    "Sent RTP packet (seq: {}, ts: {}) to client {}",
                    packet.header.sequence_number,
                    packet.header.timestamp,
                    peer.client_id
                );
            }
        } else {
            tracing::warn!(
                "No track available for {:?} frame for client {}",
                frame.frame_type,
                peer.client_id
            );
        }
    }

    /// Stop broadcasting
    pub async fn stop_broadcast(&self) {
        *self.is_broadcasting.write().await = false;
        tracing::info!("Broadcast stop requested");
    }

    /// Get number of connected peers
    pub fn peer_count(&self) -> usize {
        self.peers.len()
    }

    /// Check if currently broadcasting
    pub async fn is_broadcasting(&self) -> bool {
        *self.is_broadcasting.read().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::media::source::TestPatternSource;
    use webrtc::rtp_transceiver::rtp_codec::RTCRtpCodecCapability;

    async fn create_test_tracks() -> (Arc<TrackLocalStaticRTP>, Arc<TrackLocalStaticRTP>) {
        let video_track = Arc::new(TrackLocalStaticRTP::new(
            RTCRtpCodecCapability {
                mime_type: "video/H264".to_owned(),
                clock_rate: 90000,
                channels: 0,
                sdp_fmtp_line: "".to_owned(),
                rtcp_feedback: vec![],
            },
            "video".to_owned(),
            "test".to_owned(),
        ));

        let audio_track = Arc::new(TrackLocalStaticRTP::new(
            RTCRtpCodecCapability {
                mime_type: "audio/opus".to_owned(),
                clock_rate: 48000,
                channels: 2,
                sdp_fmtp_line: "".to_owned(),
                rtcp_feedback: vec![],
            },
            "audio".to_owned(),
            "test".to_owned(),
        ));

        (video_track, audio_track)
    }

    #[tokio::test]
    async fn test_add_remove_peer() {
        let source = Box::new(TestPatternSource::new(30, Some(100)));
        let broadcaster = MediaBroadcaster::new(source);

        let client_id = Uuid::new_v4();
        let session_id = Uuid::new_v4();
        let (video_track, audio_track) = create_test_tracks().await;

        broadcaster.add_peer(client_id, session_id, video_track, audio_track).await.unwrap();
        assert_eq!(broadcaster.peer_count(), 1);

        broadcaster.remove_peer(client_id).await;
        assert_eq!(broadcaster.peer_count(), 0);
    }

    #[tokio::test]
    async fn test_broadcast_lifecycle() {
        // Use more frames to ensure broadcast runs longer than 500ms
        // At 30 fps, 30 frames = 1 second, so broadcast will still be running at 500ms
        let source = Box::new(TestPatternSource::new(30, Some(30)));
        let broadcaster = Arc::new(MediaBroadcaster::new(source));

        // Add a peer
        let client_id = Uuid::new_v4();
        let (video_track, audio_track) = create_test_tracks().await;
        broadcaster.add_peer(client_id, Uuid::new_v4(), video_track, audio_track).await.unwrap();

        // Start broadcasting in background
        let broadcaster_clone = Arc::clone(&broadcaster);
        let broadcast_handle = tokio::spawn(async move {
            broadcaster_clone.start_broadcast().await
        });

        // Let it broadcast for a bit
        tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;

        // Should still be broadcasting
        assert!(broadcaster.is_broadcasting().await);

        // Stop the broadcast
        broadcaster.stop_broadcast().await;

        // Wait for it to finish
        let result = broadcast_handle.await.unwrap();
        assert!(result.is_ok());

        // Should have stopped
        assert!(!broadcaster.is_broadcasting().await);
    }
}
