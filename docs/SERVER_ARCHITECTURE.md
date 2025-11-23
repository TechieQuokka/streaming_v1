# Server Architecture - 1:N Streaming with Priority Queue

## Table of Contents
1. [Overview](#overview)
2. [System Requirements](#system-requirements)
3. [High-Level Architecture](#high-level-architecture)
4. [Component Specifications](#component-specifications)
5. [Module Organization](#module-organization)
6. [Data Structures](#data-structures)
7. [Message Flow](#message-flow)
8. [Implementation Details](#implementation-details)
9. [Performance & Scaling](#performance--scaling)
10. [Security Considerations](#security-considerations)

---

## Overview

The streaming server is a **1:N video/audio streaming system** built in Rust that:
- Serves up to **3 concurrent clients** with live media streams
- Manages a **priority-based queue** for waiting clients
- Provides **real-time queue position updates** with ETA estimates
- Supports **priority tiers** (VIP, High, Normal, Low) with wait-time scoring to prevent starvation
- Achieves **<500ms latency** using WebRTC protocol
- Implements **heartbeat monitoring** with automatic timeout detection (15s)
- Offers **30-second reconnection grace period** for network interruptions

### Key Technical Decisions

| Aspect | Choice | Rationale |
|--------|--------|-----------|
| **Async Runtime** | Tokio (multi-threaded) | Industry standard, excellent WebRTC integration |
| **Media Protocol** | WebRTC (RTP/SRTP) | Low latency, browser support, adaptive bitrate |
| **Control Protocol** | WebSocket (MessagePack) | Full-duplex, efficient binary serialization |
| **Queue Structure** | Binary heap + VIP tiers | O(log n) operations, prevents starvation |
| **State Store** | In-memory + Redis (optional) | Fast local access, distributed scaling |
| **Concurrency** | Message passing (Tokio channels) | Idiomatic Rust, avoids lock contention |

---

## System Requirements

### Functional Requirements
- [x] Accept client connections and authenticate (JWT tokens)
- [x] Maintain 3 concurrent streaming slots
- [x] Queue additional clients with priority-based ordering
- [x] Broadcast queue position updates every 2 seconds
- [x] Calculate and send ETA estimates
- [x] Allow clients to cancel queue requests
- [x] Detect disconnected clients via heartbeat (15s timeout)
- [x] Support reconnection within 30-second grace period

### Non-Functional Requirements
- **Latency**: <500ms end-to-end for active streams
- **Throughput**: 15-20 concurrent streams per server (single-instance)
- **Queue Capacity**: 100+ waiting clients (memory-backed), unlimited (Redis-backed)
- **Availability**: 99.9% uptime with graceful degradation
- **Scalability**: Horizontal scaling with Redis backend

---

## High-Level Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                         Streaming Server                         │
├─────────────────────────────────────────────────────────────────┤
│                                                                  │
│  ┌──────────────┐      ┌──────────────────────────────────┐   │
│  │   WebSocket  │─────▶│   Connection Manager             │   │
│  │   Listener   │      │  - Authentication                 │   │
│  │ :8080/ws     │      │  - Client registration            │   │
│  └──────────────┘      │  - Heartbeat monitoring           │   │
│                        └──────────┬───────────────────────┘   │
│                                   │                             │
│                        ┌──────────▼───────────────────────┐   │
│                        │   Queue Manager                   │   │
│                        │  - Priority heap (VIP + wait-time)│   │
│                        │  - Position tracking              │   │
│                        │  - ETA calculation                │   │
│                        │  - Slot allocation                │   │
│                        └──────────┬───────────────────────┘   │
│                                   │                             │
│                        ┌──────────▼───────────────────────┐   │
│                        │   Session Manager                 │   │
│                        │  - 3 active slots                 │   │
│                        │  - WebRTC peer management         │   │
│                        │  - Reconnection grace period      │   │
│                        └──────────┬───────────────────────┘   │
│                                   │                             │
│                        ┌──────────▼───────────────────────┐   │
│                        │   Media Broadcaster (SFU)         │   │
│                        │  - 1:N media fanout               │   │
│                        │  - Adaptive bitrate               │   │
│                        │  - Packet retransmission          │   │
│                        └───────────────────────────────────┘   │
│                                                                  │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │           Support Components                            │   │
│  │  - Heartbeat Monitor (background task)                  │   │
│  │  - Metrics Collector (Prometheus)                       │   │
│  │  - Event Bus (broadcast channel)                        │   │
│  │  - Redis Client (optional, for scaling)                 │   │
│  └─────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────┘
```

---

## Component Specifications

### 1. Connection Manager

**Responsibilities:**
- Accept WebSocket connections on port 8080
- Authenticate clients using JWT tokens
- Register clients with unique UUIDs
- Monitor heartbeat messages (15-second timeout)
- Route control messages to appropriate handlers

**Key Interfaces:**
```rust
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

#[async_trait::async_trait]
pub trait ConnectionManager: Send + Sync {
    /// Accept new client connection
    async fn accept_connection(&self, stream: TcpStream) -> Result<ClientHandle>;

    /// Authenticate client using JWT
    async fn authenticate(&self, token: &str) -> Result<ClientId>;

    /// Handle incoming message from client
    async fn handle_message(&self, client_id: ClientId, msg: ControlMessage) -> Result<()>;

    /// Remove client on disconnect
    async fn remove_client(&self, client_id: ClientId) -> Result<()>;
}

pub struct ClientHandle {
    pub id: Uuid,
    pub priority: ClientPriority,
    pub sender: mpsc::Sender<ServerMessage>,
    pub heartbeat: Arc<RwLock<Instant>>,
}
```

**Message Flow:**
```
Client                    Server
  │                          │
  ├─────── TCP Connect ─────▶│
  │                          │
  ├─────── WS Upgrade ──────▶│
  │                          │
  ├─────── Auth(JWT) ───────▶│──┐
  │                          │  │ Validate JWT
  │                          │◀─┘
  │◀──── AuthSuccess ────────┤
  │       (client_id)        │
  │                          │
  ├─────── Heartbeat ───────▶│ (every 10s)
  │                          │
```

---

### 2. Queue Manager

**Responsibilities:**
- Maintain priority-based queue using binary heap
- Calculate hybrid priority score (VIP tier + wait-time bonus)
- Broadcast position updates to queued clients (every 2 seconds)
- Estimate and send ETA based on average streaming duration
- Handle queue cancellations and cleanup
- Promote clients when slots become available

**Priority Algorithm:**
```rust
pub fn calculate_priority_score(client: &QueuedClient, now: Instant) -> f64 {
    let base_priority = match client.priority_tier {
        PriorityTier::VIP => 1000.0,
        PriorityTier::High => 500.0,
        PriorityTier::Normal => 100.0,
        PriorityTier::Low => 10.0,
    };

    // Add wait-time bonus: +1 point per second waited
    let wait_time_secs = now.duration_since(client.queued_at).as_secs_f64();
    let wait_bonus = wait_time_secs;

    // Final score (higher = higher priority)
    base_priority + wait_bonus
}
```

**Key Structures:**
```rust
use std::collections::BinaryHeap;
use std::cmp::Ordering;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PriorityTier {
    VIP = 3,
    High = 2,
    Normal = 1,
    Low = 0,
}

#[derive(Debug)]
pub struct QueuedClient {
    pub id: Uuid,
    pub priority_tier: PriorityTier,
    pub queued_at: Instant,
    pub priority_score: f64,
    pub sender: mpsc::Sender<ServerMessage>,
}

impl Ord for QueuedClient {
    fn cmp(&self, other: &Self) -> Ordering {
        // Higher score = higher priority
        self.priority_score.partial_cmp(&other.priority_score)
            .unwrap_or(Ordering::Equal)
            .then_with(|| self.queued_at.cmp(&other.queued_at))  // FIFO tiebreaker
    }
}

impl PartialOrd for QueuedClient {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

pub struct QueueManager {
    /// Binary heap for efficient priority-based dequeue
    heap: Arc<RwLock<BinaryHeap<QueuedClient>>>,

    /// Quick lookup by client ID (for cancellation, position queries)
    clients: Arc<DashMap<Uuid, QueuedClient>>,

    /// Average streaming duration (for ETA calculation)
    avg_stream_duration: Arc<RwLock<Duration>>,

    /// Event bus for broadcasting position updates
    event_bus: broadcast::Sender<QueueEvent>,
}

#[derive(Debug, Clone)]
pub enum QueueEvent {
    ClientQueued { id: Uuid, position: usize },
    PositionUpdate { id: Uuid, position: usize, eta_seconds: u64 },
    ClientPromoted { id: Uuid },
    ClientCancelled { id: Uuid },
}
```

**Implementation:**
```rust
impl QueueManager {
    pub async fn enqueue(&self, client: ClientHandle) -> Result<QueuePosition> {
        let queued_client = QueuedClient {
            id: client.id,
            priority_tier: client.priority,
            queued_at: Instant::now(),
            priority_score: self.calculate_score(&client),
            sender: client.sender,
        };

        // Insert into heap and lookup map
        self.heap.write().await.push(queued_client.clone());
        self.clients.insert(client.id, queued_client);

        let position = self.get_position(client.id).await?;

        // Broadcast event
        let _ = self.event_bus.send(QueueEvent::ClientQueued {
            id: client.id,
            position,
        });

        Ok(QueuePosition { position, eta: self.estimate_eta(position).await })
    }

    pub async fn dequeue(&self) -> Option<QueuedClient> {
        let mut heap = self.heap.write().await;
        if let Some(client) = heap.pop() {
            self.clients.remove(&client.id);
            Some(client)
        } else {
            None
        }
    }

    pub async fn cancel(&self, client_id: Uuid) -> Result<()> {
        // Remove from lookup (will be skipped in heap)
        if let Some((_, client)) = self.clients.remove(&client_id) {
            let _ = client.sender.send(ServerMessage::QueueCancelled).await;
            let _ = self.event_bus.send(QueueEvent::ClientCancelled { id: client_id });
            Ok(())
        } else {
            Err(QueueError::ClientNotFound)
        }
    }

    pub async fn get_position(&self, client_id: Uuid) -> Result<usize> {
        let heap = self.heap.read().await;
        let target_client = self.clients.get(&client_id)
            .ok_or(QueueError::ClientNotFound)?;

        // Count clients with higher priority
        let position = heap.iter()
            .filter(|c| c.priority_score > target_client.priority_score)
            .count() + 1;

        Ok(position)
    }

    async fn estimate_eta(&self, position: usize) -> Duration {
        let avg_duration = *self.avg_stream_duration.read().await;

        // ETA = (position - 1) / 3 * avg_duration
        // Because 3 slots process in parallel
        let cycles = (position.saturating_sub(1)) / 3;
        avg_duration * cycles as u32
    }

    /// Background task: Broadcast position updates every 2 seconds
    pub async fn start_position_broadcast(&self) {
        let mut interval = tokio::time::interval(Duration::from_secs(2));

        loop {
            interval.tick().await;

            let clients: Vec<_> = self.clients.iter()
                .map(|entry| entry.value().clone())
                .collect();

            for client in clients {
                if let Ok(position) = self.get_position(client.id).await {
                    let eta = self.estimate_eta(position).await;

                    let _ = client.sender.send(ServerMessage::QueueUpdate {
                        position,
                        eta_seconds: eta.as_secs(),
                    }).await;

                    let _ = self.event_bus.send(QueueEvent::PositionUpdate {
                        id: client.id,
                        position,
                        eta_seconds: eta.as_secs(),
                    });
                }
            }
        }
    }
}
```

---

### 3. Session Manager

**Responsibilities:**
- Maintain exactly 3 active streaming slots
- Create WebRTC peer connections for promoted clients
- Handle ICE candidate exchange and SDP negotiation
- Implement 30-second reconnection grace period
- Clean up sessions on completion or timeout
- Notify Queue Manager when slots become available

**Key Structures:**
```rust
use webrtc::peer_connection::RTCPeerConnection;
use webrtc::peer_connection::configuration::RTCConfiguration;
use tokio_util::sync::CancellationToken;

pub struct SessionManager {
    /// Active streaming sessions (max 3)
    active_sessions: Arc<DashMap<Uuid, StreamingSession>>,

    /// Sessions in grace period (reconnection allowed)
    grace_sessions: Arc<DashMap<Uuid, GraceSession>>,

    /// Maximum concurrent sessions
    max_slots: usize,

    /// Queue manager reference (for promotion)
    queue_manager: Arc<QueueManager>,

    /// Media broadcaster reference
    broadcaster: Arc<MediaBroadcaster>,

    /// Event bus
    event_bus: broadcast::Sender<SessionEvent>,
}

pub struct StreamingSession {
    pub client_id: Uuid,
    pub peer_connection: Arc<RTCPeerConnection>,
    pub started_at: Instant,
    pub cancel_token: CancellationToken,

    // Metrics
    pub bytes_sent: Arc<AtomicU64>,
    pub packets_sent: Arc<AtomicU64>,
    pub packets_lost: Arc<AtomicU32>,
}

pub struct GraceSession {
    pub client_id: Uuid,
    pub session_token: Uuid,  // For reconnection authentication
    pub disconnected_at: Instant,
    pub original_session: StreamingSession,
}

#[derive(Debug, Clone)]
pub enum SessionEvent {
    SessionStarted { client_id: Uuid },
    SessionEnded { client_id: Uuid, duration: Duration },
    Reconnected { client_id: Uuid },
    GracePeriodExpired { client_id: Uuid },
}
```

**Implementation:**
```rust
impl SessionManager {
    pub async fn start_session(&self, client: QueuedClient) -> Result<Uuid> {
        // Check capacity
        if self.active_sessions.len() >= self.max_slots {
            return Err(SessionError::NoSlotsAvailable);
        }

        // Create WebRTC peer connection
        let peer_connection = self.create_peer_connection().await?;

        let session = StreamingSession {
            client_id: client.id,
            peer_connection: Arc::new(peer_connection),
            started_at: Instant::now(),
            cancel_token: CancellationToken::new(),
            bytes_sent: Arc::new(AtomicU64::new(0)),
            packets_sent: Arc::new(AtomicU64::new(0)),
            packets_lost: Arc::new(AtomicU32::new(0)),
        };

        self.active_sessions.insert(client.id, session.clone());

        // Register with broadcaster
        self.broadcaster.add_peer(client.id, session.peer_connection.clone()).await?;

        // Spawn session handler
        let manager = self.clone();
        tokio::spawn(async move {
            manager.run_session(session).await;
        });

        let _ = self.event_bus.send(SessionEvent::SessionStarted {
            client_id: client.id,
        });

        Ok(client.id)
    }

    async fn run_session(&self, session: StreamingSession) {
        tokio::select! {
            _ = session.cancel_token.cancelled() => {
                // User cancelled
            }
            _ = tokio::time::sleep(Duration::from_secs(3600)) => {
                // 1-hour timeout
            }
        }

        // End session
        self.end_session(session.client_id).await;
    }

    pub async fn end_session(&self, client_id: Uuid) {
        if let Some((_, session)) = self.active_sessions.remove(&client_id) {
            // Remove from broadcaster
            self.broadcaster.remove_peer(client_id).await;

            let duration = Instant::now().duration_since(session.started_at);

            let _ = self.event_bus.send(SessionEvent::SessionEnded {
                client_id,
                duration,
            });

            // Update average stream duration in queue manager
            self.queue_manager.update_avg_duration(duration).await;

            // Promote next client from queue
            self.promote_next_client().await;
        }
    }

    pub async fn handle_disconnect(&self, client_id: Uuid) -> Result<Uuid> {
        if let Some((_, session)) = self.active_sessions.remove(&client_id) {
            // Move to grace period
            let session_token = Uuid::new_v4();
            let grace_session = GraceSession {
                client_id,
                session_token,
                disconnected_at: Instant::now(),
                original_session: session,
            };

            self.grace_sessions.insert(client_id, grace_session);

            // Spawn grace period monitor
            let manager = self.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(30)).await;
                manager.expire_grace_period(client_id).await;
            });

            Ok(session_token)
        } else {
            Err(SessionError::SessionNotFound)
        }
    }

    pub async fn reconnect(&self, client_id: Uuid, session_token: Uuid) -> Result<()> {
        if let Some((_, grace)) = self.grace_sessions.remove(&client_id) {
            if grace.session_token != session_token {
                return Err(SessionError::InvalidToken);
            }

            // Restore session
            self.active_sessions.insert(client_id, grace.original_session);

            let _ = self.event_bus.send(SessionEvent::Reconnected { client_id });

            Ok(())
        } else {
            Err(SessionError::GracePeriodExpired)
        }
    }

    async fn expire_grace_period(&self, client_id: Uuid) {
        if let Some((_, grace)) = self.grace_sessions.remove(&client_id) {
            // Grace period expired without reconnection
            let _ = self.event_bus.send(SessionEvent::GracePeriodExpired { client_id });

            // Promote next client
            self.promote_next_client().await;
        }
    }

    async fn promote_next_client(&self) {
        if let Some(client) = self.queue_manager.dequeue().await {
            if let Err(e) = self.start_session(client).await {
                tracing::error!("Failed to start session for promoted client: {}", e);
            }
        }
    }

    async fn create_peer_connection(&self) -> Result<RTCPeerConnection> {
        let config = RTCConfiguration {
            ice_servers: vec![
                // STUN servers for NAT traversal
                RTCIceServer {
                    urls: vec!["stun:stun.l.google.com:19302".to_string()],
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        RTCPeerConnection::new(&config).await
            .map_err(|e| SessionError::PeerConnectionFailed(e.to_string()))
    }
}
```

---

### 4. Media Broadcaster (SFU)

**Responsibilities:**
- Receive source media stream (from file, camera, or external source)
- Fan out media packets to all active peer connections
- Implement adaptive bitrate based on network conditions
- Handle packet retransmission for lost packets
- Monitor congestion and adjust encoding quality

**Architecture Pattern:** Selective Forwarding Unit (SFU)
- Server receives one media stream
- Forwards packets to multiple clients without transcoding
- Each client gets WebRTC peer connection with individual quality adaptation

**Key Structures:**
```rust
use webrtc::rtp::{packet::Packet as RtpPacket, codecs::h264::H264Packet};
use bytes::Bytes;

pub struct MediaBroadcaster {
    /// Active peer connections
    peers: Arc<DashMap<Uuid, PeerMediaSender>>,

    /// Media source (could be file, camera, etc.)
    source: Arc<dyn MediaSource>,

    /// Broadcast control channel
    control_tx: broadcast::Sender<BroadcastControl>,
}

pub struct PeerMediaSender {
    pub client_id: Uuid,
    pub peer_connection: Arc<RTCPeerConnection>,
    pub video_track: Option<Arc<TrackLocalStaticRTP>>,
    pub audio_track: Option<Arc<TrackLocalStaticRTP>>,

    /// Client-specific quality settings
    pub target_bitrate: Arc<AtomicU32>,  // kbps
    pub packet_loss_rate: Arc<AtomicU32>,  // per 10000
}

#[async_trait::async_trait]
pub trait MediaSource: Send + Sync {
    async fn next_frame(&mut self) -> Result<MediaFrame>;
    fn format(&self) -> MediaFormat;
}

pub struct MediaFrame {
    pub timestamp: u64,
    pub data: Bytes,
    pub frame_type: FrameType,
}

#[derive(Debug, Clone, Copy)]
pub enum FrameType {
    VideoKeyframe,
    VideoDelta,
    Audio,
}

#[derive(Debug, Clone)]
pub enum BroadcastControl {
    Start,
    Stop,
    AdjustQuality { target_bitrate_kbps: u32 },
}
```

**Implementation:**
```rust
impl MediaBroadcaster {
    pub async fn add_peer(
        &self,
        client_id: Uuid,
        peer_connection: Arc<RTCPeerConnection>,
    ) -> Result<()> {
        // Create video track
        let video_track = Arc::new(TrackLocalStaticRTP::new(
            RTCRtpCodecCapability {
                mime_type: "video/H264".to_string(),
                clock_rate: 90000,
                ..Default::default()
            },
            "video".to_string(),
            "streaming_v1".to_string(),
        ));

        peer_connection.add_track(Arc::clone(&video_track) as Arc<dyn TrackLocal + Send + Sync>)
            .await?;

        // Create audio track
        let audio_track = Arc::new(TrackLocalStaticRTP::new(
            RTCRtpCodecCapability {
                mime_type: "audio/opus".to_string(),
                clock_rate: 48000,
                ..Default::default()
            },
            "audio".to_string(),
            "streaming_v1".to_string(),
        ));

        peer_connection.add_track(Arc::clone(&audio_track) as Arc<dyn TrackLocal + Send + Sync>)
            .await?;

        let sender = PeerMediaSender {
            client_id,
            peer_connection,
            video_track: Some(video_track),
            audio_track: Some(audio_track),
            target_bitrate: Arc::new(AtomicU32::new(2000)),  // 2 Mbps default
            packet_loss_rate: Arc::new(AtomicU32::new(0)),
        };

        self.peers.insert(client_id, sender);

        Ok(())
    }

    pub async fn remove_peer(&self, client_id: Uuid) {
        self.peers.remove(&client_id);
    }

    /// Main broadcast loop
    pub async fn start_broadcast(&self) -> Result<()> {
        let mut source = self.source.clone();

        loop {
            // Get next frame from source
            let frame = match source.next_frame().await {
                Ok(f) => f,
                Err(MediaError::EndOfStream) => break,
                Err(e) => {
                    tracing::error!("Media source error: {}", e);
                    continue;
                }
            };

            // Create RTP packet
            let rtp_packet = self.create_rtp_packet(&frame)?;

            // Broadcast to all peers
            let peers: Vec<_> = self.peers.iter()
                .map(|entry| entry.value().clone())
                .collect();

            for peer in peers {
                self.send_to_peer(&peer, &rtp_packet, &frame).await;
            }
        }

        Ok(())
    }

    async fn send_to_peer(
        &self,
        peer: &PeerMediaSender,
        packet: &RtpPacket,
        frame: &MediaFrame,
    ) {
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
                    "Failed to send packet to client {}: {}",
                    peer.client_id,
                    e
                );
                peer.packet_loss_rate.fetch_add(1, Ordering::Relaxed);
            } else {
                // Success - reset loss counter
                peer.packet_loss_rate.store(0, Ordering::Relaxed);
            }
        }
    }

    fn create_rtp_packet(&self, frame: &MediaFrame) -> Result<RtpPacket> {
        let mut packet = RtpPacket {
            header: Default::default(),
            payload: frame.data.to_vec(),
        };

        packet.header.timestamp = frame.timestamp as u32;
        packet.header.payload_type = match frame.frame_type {
            FrameType::VideoKeyframe | FrameType::VideoDelta => 96,  // H.264
            FrameType::Audio => 111,  // Opus
        };

        Ok(packet)
    }
}
```

---

### 5. Heartbeat Monitor

**Responsibilities:**
- Track last heartbeat timestamp for each client
- Periodically check for timeouts (every 7.5 seconds)
- Remove timed-out clients (15-second threshold)
- Trigger session cleanup for disconnected clients

**Implementation:**
```rust
pub struct HeartbeatMonitor {
    /// Client heartbeat timestamps
    heartbeats: Arc<DashMap<Uuid, Instant>>,

    /// Timeout threshold
    timeout: Duration,

    /// Check interval
    check_interval: Duration,

    /// Session manager reference
    session_manager: Arc<SessionManager>,

    /// Connection manager reference
    connection_manager: Arc<ConnectionManager>,
}

impl HeartbeatMonitor {
    pub fn new(
        timeout_secs: u64,
        session_manager: Arc<SessionManager>,
        connection_manager: Arc<ConnectionManager>,
    ) -> Self {
        Self {
            heartbeats: Arc::new(DashMap::new()),
            timeout: Duration::from_secs(timeout_secs),
            check_interval: Duration::from_secs(timeout_secs / 2),
            session_manager,
            connection_manager,
        }
    }

    pub fn register(&self, client_id: Uuid) {
        self.heartbeats.insert(client_id, Instant::now());
    }

    pub fn record_heartbeat(&self, client_id: Uuid) {
        if let Some(mut entry) = self.heartbeats.get_mut(&client_id) {
            *entry = Instant::now();
        }
    }

    pub fn unregister(&self, client_id: Uuid) {
        self.heartbeats.remove(&client_id);
    }

    /// Background monitoring loop
    pub async fn start(self: Arc<Self>) {
        let mut interval = tokio::time::interval(self.check_interval);

        loop {
            interval.tick().await;
            self.check_timeouts().await;
        }
    }

    async fn check_timeouts(&self) {
        let now = Instant::now();
        let mut timed_out = Vec::new();

        for entry in self.heartbeats.iter() {
            let last_heartbeat = *entry.value();
            if now.duration_since(last_heartbeat) > self.timeout {
                timed_out.push(*entry.key());
            }
        }

        for client_id in timed_out {
            tracing::warn!("Client {} timed out (no heartbeat)", client_id);

            // Remove from heartbeat tracker
            self.heartbeats.remove(&client_id);

            // Trigger disconnection handling
            if let Err(e) = self.session_manager.handle_disconnect(client_id).await {
                tracing::error!("Failed to handle disconnect for {}: {}", client_id, e);
            }

            if let Err(e) = self.connection_manager.remove_client(client_id).await {
                tracing::error!("Failed to remove client {}: {}", client_id, e);
            }
        }
    }
}
```

---

## Module Organization

```
streaming_v1/
├── Cargo.toml
├── Cargo.lock
├── README.md
├── docs/
│   ├── SERVER_ARCHITECTURE.md       ← This file
│   ├── CLIENT_ARCHITECTURE.md
│   └── PROTOCOL.md
│
├── src/
│   ├── main.rs                       # Server entry point
│   ├── lib.rs                        # Public API exports
│   │
│   ├── server/
│   │   ├── mod.rs                    # Server module exports
│   │   ├── connection.rs             # ConnectionManager
│   │   ├── queue.rs                  # QueueManager
│   │   ├── session.rs                # SessionManager
│   │   ├── broadcaster.rs            # MediaBroadcaster
│   │   └── heartbeat.rs              # HeartbeatMonitor
│   │
│   ├── protocol/
│   │   ├── mod.rs
│   │   ├── messages.rs               # ControlMessage, ServerMessage
│   │   └── signaling.rs              # WebRTC signaling (SDP, ICE)
│   │
│   ├── media/
│   │   ├── mod.rs
│   │   ├── source.rs                 # MediaSource trait
│   │   ├── file_source.rs            # File-based media source
│   │   └── encoder.rs                # H.264/Opus encoding (optional)
│   │
│   ├── types/
│   │   ├── mod.rs
│   │   ├── client.rs                 # ClientHandle, PriorityTier
│   │   ├── queue.rs                  # QueuedClient, QueueEvent
│   │   ├── session.rs                # StreamingSession, GraceSession
│   │   └── error.rs                  # Error types
│   │
│   ├── utils/
│   │   ├── mod.rs
│   │   ├── config.rs                 # Server configuration
│   │   ├── metrics.rs                # Prometheus metrics
│   │   └── jwt.rs                    # JWT authentication
│   │
│   └── storage/
│       ├── mod.rs
│       ├── memory.rs                 # In-memory storage
│       └── redis.rs                  # Redis backend (optional)
│
├── tests/
│   ├── integration/
│   │   ├── queue_test.rs
│   │   ├── streaming_test.rs
│   │   └── reconnection_test.rs
│   └── unit/
│       └── ...
│
└── examples/
    ├── simple_server.rs
    └── load_test.rs
```

---

## Data Structures

### Core Types

```rust
// types/client.rs
use uuid::Uuid;
use tokio::sync::mpsc;
use std::time::Instant;

pub type ClientId = Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PriorityTier {
    VIP = 3,
    High = 2,
    Normal = 1,
    Low = 0,
}

pub struct ClientHandle {
    pub id: ClientId,
    pub priority: PriorityTier,
    pub sender: mpsc::Sender<ServerMessage>,
    pub heartbeat: Arc<RwLock<Instant>>,
}

// types/queue.rs
pub struct QueuedClient {
    pub id: ClientId,
    pub priority_tier: PriorityTier,
    pub queued_at: Instant,
    pub priority_score: f64,
    pub sender: mpsc::Sender<ServerMessage>,
}

pub struct QueuePosition {
    pub position: usize,
    pub eta: Duration,
}

// types/session.rs
pub struct StreamingSession {
    pub client_id: ClientId,
    pub peer_connection: Arc<RTCPeerConnection>,
    pub started_at: Instant,
    pub cancel_token: CancellationToken,
    pub bytes_sent: Arc<AtomicU64>,
    pub packets_sent: Arc<AtomicU64>,
    pub packets_lost: Arc<AtomicU32>,
}

pub struct GraceSession {
    pub client_id: ClientId,
    pub session_token: Uuid,
    pub disconnected_at: Instant,
    pub original_session: StreamingSession,
}
```

### Message Types

```rust
// protocol/messages.rs
use serde::{Serialize, Deserialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ControlMessage {
    /// Client → Server: Authenticate with JWT
    Authenticate { token: String },

    /// Client → Server: Request to join queue
    JoinQueue { priority: PriorityTier },

    /// Client → Server: Cancel queue request
    CancelQueue,

    /// Client → Server: Heartbeat keepalive
    Heartbeat { timestamp: u64 },

    /// Client → Server: Request reconnection
    Reconnect { session_token: String },

    /// Client → Server: WebRTC signaling
    Offer { sdp: String },
    IceCandidate { candidate: String, sdp_mid: String, sdp_mline_index: u16 },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerMessage {
    /// Server → Client: Authentication result
    AuthSuccess { client_id: String },
    AuthFailure { reason: String },

    /// Server → Client: Queue status
    QueueJoined { position: usize, eta_seconds: u64 },
    QueueUpdate { position: usize, eta_seconds: u64 },
    QueueCancelled,

    /// Server → Client: Streaming started
    StreamingReady { session_id: String },

    /// Server → Client: Reconnection result
    ReconnectSuccess,
    ReconnectFailure { reason: String },

    /// Server → Client: WebRTC signaling
    Answer { sdp: String },
    IceCandidate { candidate: String, sdp_mid: String, sdp_mline_index: u16 },

    /// Server → Client: Error
    Error { code: u32, message: String },
}
```

---

## Message Flow

### 1. Client Connection & Queue Join

```
┌──────┐                          ┌──────────────┐
│Client│                          │    Server    │
└──┬───┘                          └──────┬───────┘
   │                                     │
   ├────── TCP Connect ─────────────────▶│
   │                                     │
   ├────── WebSocket Upgrade ───────────▶│
   │                                     │
   ├────── Authenticate(JWT) ───────────▶│
   │                                     │──┐
   │                                     │  │ Validate JWT
   │                                     │◀─┘
   │◀────── AuthSuccess(client_id) ──────┤
   │                                     │
   ├────── JoinQueue(priority=High) ────▶│
   │                                     │──┐
   │                                     │  │ Enqueue client
   │                                     │  │ Calculate position
   │                                     │◀─┘
   │◀────── QueueJoined(pos=4, eta=120s) ┤
   │                                     │
   │        [Every 2 seconds]            │
   │◀────── QueueUpdate(pos=3, eta=90s)──┤
   │◀────── QueueUpdate(pos=2, eta=60s)──┤
   │◀────── QueueUpdate(pos=1, eta=30s)──┤
   │                                     │
```

### 2. Stream Promotion & WebRTC Setup

```
┌──────┐                          ┌──────────────┐
│Client│                          │    Server    │
└──┬───┘                          └──────┬───────┘
   │                                     │
   │        [Slot available]             │
   │◀────── StreamingReady(session_id) ──┤
   │                                     │
   │                                     │
   ├────── createOffer() ────────────────│
   │                                     │
   ├────── Offer(SDP) ──────────────────▶│
   │                                     │──┐
   │                                     │  │ setRemoteDescription
   │                                     │  │ createAnswer
   │                                     │◀─┘
   │◀────── Answer(SDP) ──────────────────┤
   │                                     │
   ├── setRemoteDescription() ───────────│
   │                                     │
   │                                     │
   │◀────── IceCandidate ─────────────────┤
   ├────── IceCandidate ────────────────▶│
   │                                     │
   │        [ICE negotiation]            │
   │◀═══════ Media Stream ════════════════┤
   │        (RTP packets)                │
   │                                     │
```

### 3. Heartbeat & Disconnection

```
┌──────┐                          ┌──────────────┐
│Client│                          │    Server    │
└──┬───┘                          └──────┬───────┘
   │                                     │
   │        [Every 10 seconds]           │
   ├────── Heartbeat(timestamp) ────────▶│
   │                                     │──┐
   │                                     │  │ Update last_heartbeat
   │                                     │◀─┘
   │                                     │
   │        [Network issue]              │
   │         ✗  ✗  ✗                     │
   │                                     │
   │                                     │──┐
   │                                     │  │ Timeout detected (15s)
   │                                     │  │ Move to grace period
   │                                     │◀─┘
   │                                     │
   │        [Reconnect within 30s]       │
   ├────── Reconnect(session_token) ────▶│
   │                                     │──┐
   │                                     │  │ Validate token
   │                                     │  │ Restore session
   │                                     │◀─┘
   │◀────── ReconnectSuccess ─────────────┤
   │                                     │
   │◀═══════ Media Stream Resumed ════════┤
   │                                     │
```

---

## Implementation Details

### Server Initialization

```rust
// main.rs
use tokio::net::TcpListener;
use std::sync::Arc;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter("streaming_v1=debug,webrtc=info")
        .init();

    // Load configuration
    let config = ServerConfig::from_env()?;

    // Create event bus
    let (event_tx, _) = broadcast::channel(1024);

    // Initialize components
    let broadcaster = Arc::new(MediaBroadcaster::new(config.media_source.clone()));
    let queue_manager = Arc::new(QueueManager::new(event_tx.clone()));
    let session_manager = Arc::new(SessionManager::new(
        config.max_concurrent_streams,
        queue_manager.clone(),
        broadcaster.clone(),
        event_tx.clone(),
    ));
    let connection_manager = Arc::new(ConnectionManager::new(
        queue_manager.clone(),
        event_tx.clone(),
    ));
    let heartbeat_monitor = Arc::new(HeartbeatMonitor::new(
        config.heartbeat_timeout_secs,
        session_manager.clone(),
        connection_manager.clone(),
    ));

    // Start background tasks
    tokio::spawn(queue_manager.clone().start_position_broadcast());
    tokio::spawn(heartbeat_monitor.clone().start());
    tokio::spawn(broadcaster.clone().start_broadcast());

    // Start WebSocket listener
    let listener = TcpListener::bind(&config.bind_address).await?;
    tracing::info!("Server listening on {}", config.bind_address);

    loop {
        let (stream, addr) = listener.accept().await?;
        tracing::debug!("New connection from {}", addr);

        let conn_mgr = connection_manager.clone();
        tokio::spawn(async move {
            if let Err(e) = conn_mgr.handle_connection(stream).await {
                tracing::error!("Connection error: {}", e);
            }
        });
    }
}
```

### WebSocket Connection Handling

```rust
// server/connection.rs
use tokio_tungstenite::{accept_async, tungstenite::Message};
use futures::{StreamExt, SinkExt};

impl ConnectionManager {
    pub async fn handle_connection(&self, stream: TcpStream) -> Result<()> {
        let ws_stream = accept_async(stream).await?;
        let (mut ws_tx, mut ws_rx) = ws_stream.split();

        // Create client channel
        let (client_tx, mut client_rx) = mpsc::channel(32);

        let mut client_id: Option<ClientId> = None;
        let mut authenticated = false;

        loop {
            tokio::select! {
                // Receive from client
                Some(msg) = ws_rx.next() => {
                    let msg = msg?;
                    if msg.is_close() {
                        break;
                    }

                    if let Message::Binary(data) = msg {
                        let control_msg: ControlMessage = rmp_serde::from_slice(&data)?;

                        match control_msg {
                            ControlMessage::Authenticate { token } => {
                                match self.authenticate(&token).await {
                                    Ok(id) => {
                                        client_id = Some(id);
                                        authenticated = true;

                                        let response = ServerMessage::AuthSuccess {
                                            client_id: id.to_string(),
                                        };
                                        let data = rmp_serde::to_vec(&response)?;
                                        ws_tx.send(Message::Binary(data)).await?;
                                    }
                                    Err(e) => {
                                        let response = ServerMessage::AuthFailure {
                                            reason: e.to_string(),
                                        };
                                        let data = rmp_serde::to_vec(&response)?;
                                        ws_tx.send(Message::Binary(data)).await?;
                                    }
                                }
                            }
                            _ if !authenticated => {
                                let response = ServerMessage::Error {
                                    code: 401,
                                    message: "Not authenticated".to_string(),
                                };
                                let data = rmp_serde::to_vec(&response)?;
                                ws_tx.send(Message::Binary(data)).await?;
                            }
                            ControlMessage::JoinQueue { priority } => {
                                if let Some(id) = client_id {
                                    self.handle_join_queue(id, priority, client_tx.clone()).await?;
                                }
                            }
                            ControlMessage::Heartbeat { .. } => {
                                if let Some(id) = client_id {
                                    self.heartbeat_monitor.record_heartbeat(id);
                                }
                            }
                            _ => {
                                // Handle other messages
                            }
                        }
                    }
                }

                // Send to client
                Some(server_msg) = client_rx.recv() => {
                    let data = rmp_serde::to_vec(&server_msg)?;
                    ws_tx.send(Message::Binary(data)).await?;
                }

                else => break,
            }
        }

        // Cleanup
        if let Some(id) = client_id {
            self.remove_client(id).await?;
        }

        Ok(())
    }
}
```

---

## Performance & Scaling

### Single-Server Capacity

| Metric | Value | Notes |
|--------|-------|-------|
| **Max concurrent streams** | 3 | Hard limit (configurable) |
| **Max queued clients** | 100+ | Limited by available memory |
| **Latency (stream)** | <500ms | Typical WebRTC latency |
| **Latency (queue update)** | 2s | Broadcast interval |
| **CPU usage** | 20-40% | With hardware encoding |
| **Memory usage** | ~50MB base + 10MB/stream | |
| **Network bandwidth** | 2-5 Mbps/stream | Depends on quality settings |

### Scaling to Multiple Servers

For >20 concurrent streams, use Redis-backed distributed architecture:

```rust
// storage/redis.rs
use redis::aio::ConnectionManager;

pub struct RedisQueueBackend {
    redis: ConnectionManager,
    key_prefix: String,
}

impl RedisQueueBackend {
    pub async fn enqueue(&self, client: &QueuedClient) -> Result<()> {
        let key = format!("{}:queue:priority_{}", self.key_prefix, client.priority_tier as u8);
        let score = client.priority_score;
        let member = serde_json::to_string(client)?;

        self.redis.zadd(key, member, score).await?;
        Ok(())
    }

    pub async fn dequeue(&self) -> Result<Option<QueuedClient>> {
        // Use ZPOPMAX to get highest priority client atomically
        for priority in [3, 2, 1, 0] {  // VIP → Low
            let key = format!("{}:queue:priority_{}", self.key_prefix, priority);

            if let Some(member) = self.redis.zpopmax(key, 1).await? {
                let client: QueuedClient = serde_json::from_str(&member)?;
                return Ok(Some(client));
            }
        }

        Ok(None)
    }
}
```

---

## Security Considerations

### 1. Authentication
- **JWT tokens** with 1-hour expiration
- **HS256 or RS256** signing algorithm
- Claims: `client_id`, `priority_tier`, `exp`

```rust
// utils/jwt.rs
use jsonwebtoken::{encode, decode, Header, Validation, EncodingKey, DecodingKey};

#[derive(Serialize, Deserialize)]
pub struct Claims {
    pub sub: String,  // client_id
    pub priority: u8,
    pub exp: usize,   // Expiration timestamp
}

pub fn verify_token(token: &str, secret: &[u8]) -> Result<Claims> {
    let validation = Validation::default();
    let key = DecodingKey::from_secret(secret);

    decode::<Claims>(token, &key, &validation)
        .map(|data| data.claims)
        .map_err(|e| AuthError::InvalidToken(e.to_string()))
}
```

### 2. Rate Limiting
- **Connection rate**: Max 10 connections/minute per IP
- **Message rate**: Max 100 messages/minute per client
- **Queue join rate**: Max 1 join/minute per client

### 3. Input Validation
- **SDP validation**: Reject malformed SDP offers
- **ICE candidate validation**: Whitelist candidate types
- **Message size limits**: Max 64KB per WebSocket message

### 4. TLS/WSS
- **Mandatory TLS 1.3** for production
- **Certificate pinning** recommended for clients

---

## Dependencies (Cargo.toml)

```toml
[package]
name = "streaming_v1"
version = "0.1.0"
edition = "2021"
rust-version = "1.75"

[dependencies]
# Async runtime
tokio = { version = "1.42", features = ["full", "tracing"] }
tokio-util = { version = "0.7", features = ["codec", "time"] }

# WebRTC
webrtc = "0.11"
tokio-tungstenite = "0.24"

# Serialization
serde = { version = "1.0", features = ["derive"] }
rmp-serde = "1.3"  # MessagePack
serde_json = "1.0"

# Data structures
uuid = { version = "1.11", features = ["v4", "serde"] }
dashmap = "6.1"
bytes = "1.8"

# Error handling
thiserror = "2.0"
anyhow = "1.0"

# Async traits
async-trait = "0.1"

# Logging
tracing = "0.1"
tracing-subscriber = { version = "0.3", features = ["env-filter"] }

# Authentication
jsonwebtoken = "9.3"

# Futures
futures = "0.3"

# Metrics (optional)
prometheus = { version = "0.13", optional = true }

# Redis (optional, for scaling)
redis = { version = "0.27", features = ["tokio-comp", "connection-manager"], optional = true }

# Cancellation
tokio-util = { version = "0.7", features = ["sync"] }

# Atomics
atomic = "0.6"

[dev-dependencies]
proptest = "1.5"
criterion = "0.5"

[features]
default = []
metrics = ["prometheus"]
distributed = ["redis"]

[profile.release]
opt-level = 3
lto = "fat"
codegen-units = 1
```

---

## Next Steps

1. **Review** this architecture document
2. **Implement** core components (Connection Manager → Queue Manager → Session Manager)
3. **Add** WebRTC integration and media streaming
4. **Write** integration tests for queue behavior
5. **Test** reconnection and grace period logic
6. **Optimize** performance with profiling
7. **Deploy** with monitoring and metrics

---

## References

- [WebRTC Rust Implementation](https://github.com/webrtc-rs/webrtc)
- [Tokio Documentation](https://tokio.rs/)
- [MessagePack Format](https://msgpack.org/)
- [SFU Architecture Patterns](https://webrtcforthecurious.com/)
