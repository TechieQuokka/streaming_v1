# Client Architecture - Streaming Client with Queue Management

## Table of Contents
1. [Overview](#overview)
2. [Client Requirements](#client-requirements)
3. [High-Level Architecture](#high-level-architecture)
4. [Component Specifications](#component-specifications)
5. [Module Organization](#module-organization)
6. [State Management](#state-management)
7. [Message Flow](#message-flow)
8. [Implementation Examples](#implementation-examples)
9. [Reconnection Logic](#reconnection-logic)
10. [UI Integration](#ui-integration)

---

## Overview

The streaming client is responsible for:
- **Connecting** to the streaming server via WebSocket
- **Authenticating** using JWT tokens
- **Joining the priority queue** and displaying queue status
- **Receiving and playing** real-time media streams via WebRTC
- **Monitoring connection health** with heartbeat keepalive
- **Handling reconnections** with session resumption
- **Providing UI callbacks** for queue updates and stream events

### Key Features

| Feature | Description |
|---------|-------------|
| **Multi-platform** | Browser (JavaScript) and native (Rust) clients |
| **WebRTC Media** | Low-latency (<500ms) video/audio playback |
| **Queue Status** | Real-time position and ETA updates |
| **Auto-reconnect** | 30-second grace period with session tokens |
| **Heartbeat** | Automatic keepalive every 10 seconds |
| **Cancellation** | Graceful queue exit |

---

## Client Requirements

### Functional Requirements
- [x] Connect to server via WebSocket (WSS)
- [x] Authenticate with JWT token
- [x] Join priority queue with selected tier
- [x] Display queue position and ETA
- [x] Handle WebRTC signaling (offer/answer, ICE candidates)
- [x] Receive and render media stream
- [x] Send heartbeat every 10 seconds
- [x] Detect disconnection and attempt reconnection
- [x] Allow user to cancel queue request
- [x] Clean up resources on exit

### Non-Functional Requirements
- **Latency**: <500ms from server to playback
- **Reconnection**: Within 30 seconds to preserve session
- **UI Responsiveness**: Non-blocking operations
- **Error Handling**: User-friendly error messages
- **Resource Cleanup**: No memory leaks

---

## High-Level Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                      Streaming Client                       │
├─────────────────────────────────────────────────────────────┤
│                                                              │
│  ┌────────────────┐         ┌─────────────────────────┐    │
│  │  UI Controller │────────▶│  Connection Manager     │    │
│  │  - Start/Stop  │         │  - WebSocket connection │    │
│  │  - Queue UI    │         │  - Authentication       │    │
│  │  - Video player│         │  - Message routing      │    │
│  └────────────────┘         └────────┬────────────────┘    │
│                                      │                       │
│                         ┌────────────▼───────────────┐      │
│                         │  Queue Handler             │      │
│                         │  - Join queue              │      │
│                         │  - Position tracking       │      │
│                         │  - ETA display             │      │
│                         │  - Cancellation            │      │
│                         └────────────┬───────────────┘      │
│                                      │                       │
│                         ┌────────────▼───────────────┐      │
│                         │  WebRTC Handler            │      │
│                         │  - Peer connection         │      │
│                         │  - SDP negotiation         │      │
│                         │  - ICE handling            │      │
│                         │  - Media track receiver    │      │
│                         └────────────┬───────────────┘      │
│                                      │                       │
│                         ┌────────────▼───────────────┐      │
│                         │  Media Player              │      │
│                         │  - Video rendering         │      │
│                         │  - Audio playback          │      │
│                         │  - Quality monitoring      │      │
│                         └────────────────────────────┘      │
│                                                              │
│  ┌──────────────────────────────────────────────────────┐  │
│  │           Support Components                         │  │
│  │  - Heartbeat Sender (background task)                │  │
│  │  - Reconnection Manager                              │  │
│  │  - Event Dispatcher (for UI updates)                 │  │
│  └──────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────┘
```

---

## Component Specifications

### 1. Connection Manager

**Responsibilities:**
- Establish WebSocket connection to server
- Perform authentication handshake
- Serialize/deserialize control messages (MessagePack)
- Route incoming messages to appropriate handlers
- Maintain connection state
- Trigger reconnection on disconnect

**Rust Implementation:**
```rust
use tokio_tungstenite::{connect_async, tungstenite::Message};
use futures::{StreamExt, SinkExt};
use url::Url;

pub struct ConnectionManager {
    server_url: String,
    jwt_token: String,

    // WebSocket sender/receiver
    ws_tx: Option<mpsc::Sender<Message>>,

    // Message handlers
    queue_handler: Arc<QueueHandler>,
    webrtc_handler: Arc<WebRTCHandler>,

    // Event dispatcher for UI
    event_tx: broadcast::Sender<ClientEvent>,

    // Connection state
    state: Arc<RwLock<ConnectionState>>,
    client_id: Arc<RwLock<Option<Uuid>>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionState {
    Disconnected,
    Connecting,
    Authenticating,
    Connected,
    Reconnecting,
}

impl ConnectionManager {
    pub async fn connect(&mut self) -> Result<()> {
        *self.state.write().await = ConnectionState::Connecting;

        let url = Url::parse(&self.server_url)?;
        let (ws_stream, _) = connect_async(url).await?;
        let (mut ws_tx, mut ws_rx) = ws_stream.split();

        let (msg_tx, mut msg_rx) = mpsc::channel(32);
        self.ws_tx = Some(msg_tx.clone());

        // Authenticate immediately
        *self.state.write().await = ConnectionState::Authenticating;
        self.send_message(ControlMessage::Authenticate {
            token: self.jwt_token.clone(),
        }).await?;

        // Spawn message sender task
        tokio::spawn(async move {
            while let Some(msg) = msg_rx.recv().await {
                if let Err(e) = ws_tx.send(msg).await {
                    tracing::error!("Failed to send message: {}", e);
                    break;
                }
            }
        });

        // Spawn message receiver task
        let event_tx = self.event_tx.clone();
        let queue_handler = self.queue_handler.clone();
        let webrtc_handler = self.webrtc_handler.clone();
        let client_id = self.client_id.clone();
        let state = self.state.clone();

        tokio::spawn(async move {
            while let Some(msg) = ws_rx.next().await {
                match msg {
                    Ok(Message::Binary(data)) => {
                        if let Ok(server_msg) = rmp_serde::from_slice::<ServerMessage>(&data) {
                            Self::handle_server_message(
                                server_msg,
                                &event_tx,
                                &queue_handler,
                                &webrtc_handler,
                                &client_id,
                                &state,
                            ).await;
                        }
                    }
                    Ok(Message::Close(_)) => {
                        *state.write().await = ConnectionState::Disconnected;
                        let _ = event_tx.send(ClientEvent::Disconnected);
                        break;
                    }
                    Err(e) => {
                        tracing::error!("WebSocket error: {}", e);
                        *state.write().await = ConnectionState::Disconnected;
                        let _ = event_tx.send(ClientEvent::Disconnected);
                        break;
                    }
                    _ => {}
                }
            }
        });

        Ok(())
    }

    async fn handle_server_message(
        msg: ServerMessage,
        event_tx: &broadcast::Sender<ClientEvent>,
        queue_handler: &Arc<QueueHandler>,
        webrtc_handler: &Arc<WebRTCHandler>,
        client_id: &Arc<RwLock<Option<Uuid>>>,
        state: &Arc<RwLock<ConnectionState>>,
    ) {
        match msg {
            ServerMessage::AuthSuccess { client_id: id } => {
                *client_id.write().await = Some(Uuid::parse_str(&id).unwrap());
                *state.write().await = ConnectionState::Connected;
                let _ = event_tx.send(ClientEvent::Connected { client_id: id });
            }
            ServerMessage::AuthFailure { reason } => {
                let _ = event_tx.send(ClientEvent::AuthFailed { reason });
            }
            ServerMessage::QueueJoined { position, eta_seconds } => {
                queue_handler.handle_queue_joined(position, eta_seconds).await;
            }
            ServerMessage::QueueUpdate { position, eta_seconds } => {
                queue_handler.handle_queue_update(position, eta_seconds).await;
            }
            ServerMessage::StreamingReady { session_id } => {
                webrtc_handler.start_webrtc_negotiation(session_id).await;
            }
            ServerMessage::Answer { sdp } => {
                webrtc_handler.handle_answer(sdp).await;
            }
            ServerMessage::IceCandidate { candidate, sdp_mid, sdp_mline_index } => {
                webrtc_handler.handle_ice_candidate(candidate, sdp_mid, sdp_mline_index).await;
            }
            _ => {}
        }
    }

    pub async fn send_message(&self, msg: ControlMessage) -> Result<()> {
        if let Some(tx) = &self.ws_tx {
            let data = rmp_serde::to_vec(&msg)?;
            tx.send(Message::Binary(data)).await?;
            Ok(())
        } else {
            Err(ClientError::NotConnected)
        }
    }
}
```

---

### 2. Queue Handler

**Responsibilities:**
- Send queue join request with priority tier
- Track current queue position and ETA
- Display updates to UI
- Handle queue cancellation
- Notify when streaming is ready

**Rust Implementation:**
```rust
pub struct QueueHandler {
    // Current queue status
    position: Arc<RwLock<Option<usize>>>,
    eta_seconds: Arc<RwLock<Option<u64>>>,

    // Event dispatcher
    event_tx: broadcast::Sender<ClientEvent>,

    // Connection manager reference
    connection: Arc<ConnectionManager>,
}

impl QueueHandler {
    pub async fn join_queue(&self, priority: PriorityTier) -> Result<()> {
        self.connection.send_message(ControlMessage::JoinQueue {
            priority,
        }).await?;

        let _ = self.event_tx.send(ClientEvent::QueueJoinRequested { priority });
        Ok(())
    }

    pub async fn cancel_queue(&self) -> Result<()> {
        self.connection.send_message(ControlMessage::CancelQueue).await?;

        *self.position.write().await = None;
        *self.eta_seconds.write().await = None;

        let _ = self.event_tx.send(ClientEvent::QueueCancelled);
        Ok(())
    }

    pub async fn handle_queue_joined(&self, position: usize, eta_seconds: u64) {
        *self.position.write().await = Some(position);
        *self.eta_seconds.write().await = Some(eta_seconds);

        let _ = self.event_tx.send(ClientEvent::QueueJoined {
            position,
            eta_seconds,
        });
    }

    pub async fn handle_queue_update(&self, position: usize, eta_seconds: u64) {
        *self.position.write().await = Some(position);
        *self.eta_seconds.write().await = Some(eta_seconds);

        let _ = self.event_tx.send(ClientEvent::QueuePositionUpdated {
            position,
            eta_seconds,
        });
    }

    pub async fn get_status(&self) -> QueueStatus {
        let position = *self.position.read().await;
        let eta_seconds = *self.eta_seconds.read().await;

        QueueStatus {
            in_queue: position.is_some(),
            position,
            eta_seconds,
        }
    }
}

#[derive(Debug, Clone)]
pub struct QueueStatus {
    pub in_queue: bool,
    pub position: Option<usize>,
    pub eta_seconds: Option<u64>,
}
```

---

### 3. WebRTC Handler

**Responsibilities:**
- Create RTCPeerConnection
- Generate SDP offer and send to server
- Handle SDP answer from server
- Exchange ICE candidates
- Receive media tracks
- Pass media to player

**Rust Implementation:**
```rust
use webrtc::api::APIBuilder;
use webrtc::peer_connection::RTCPeerConnection;
use webrtc::peer_connection::sdp::session_description::RTCSessionDescription;
use webrtc::ice_transport::ice_candidate::RTCIceCandidateInit;

pub struct WebRTCHandler {
    peer_connection: Arc<RwLock<Option<Arc<RTCPeerConnection>>>>,

    // Connection manager for signaling
    connection: Arc<ConnectionManager>,

    // Media player
    media_player: Arc<MediaPlayer>,

    // Event dispatcher
    event_tx: broadcast::Sender<ClientEvent>,
}

impl WebRTCHandler {
    pub async fn start_webrtc_negotiation(&self, _session_id: String) -> Result<()> {
        // Create peer connection
        let api = APIBuilder::new().build();
        let config = RTCConfiguration::default();
        let peer_connection = Arc::new(api.new_peer_connection(config).await?);

        // Set up media track handler
        let player = self.media_player.clone();
        let event_tx = self.event_tx.clone();

        peer_connection.on_track(Box::new(move |track, _receiver| {
            let player = player.clone();
            let event_tx = event_tx.clone();

            Box::pin(async move {
                tracing::info!("Received track: kind={}", track.kind());

                if track.kind() == "video" {
                    player.set_video_track(track.clone()).await;
                } else if track.kind() == "audio" {
                    player.set_audio_track(track.clone()).await;
                }

                let _ = event_tx.send(ClientEvent::StreamStarted);
            })
        }));

        // Set up ICE candidate handler
        let conn = self.connection.clone();
        peer_connection.on_ice_candidate(Box::new(move |candidate| {
            let conn = conn.clone();

            Box::pin(async move {
                if let Some(candidate) = candidate {
                    let _ = conn.send_message(ControlMessage::IceCandidate {
                        candidate: candidate.to_json().unwrap().candidate,
                        sdp_mid: candidate.to_json().unwrap().sdp_mid.unwrap_or_default(),
                        sdp_mline_index: candidate.to_json().unwrap().sdp_mline_index.unwrap_or(0),
                    }).await;
                }
            })
        }));

        // Create and send offer
        let offer = peer_connection.create_offer(None).await?;
        peer_connection.set_local_description(offer.clone()).await?;

        self.connection.send_message(ControlMessage::Offer {
            sdp: offer.sdp,
        }).await?;

        *self.peer_connection.write().await = Some(peer_connection);

        Ok(())
    }

    pub async fn handle_answer(&self, sdp: String) -> Result<()> {
        if let Some(pc) = &*self.peer_connection.read().await {
            let answer = RTCSessionDescription::answer(sdp)?;
            pc.set_remote_description(answer).await?;
        }

        Ok(())
    }

    pub async fn handle_ice_candidate(
        &self,
        candidate: String,
        sdp_mid: String,
        sdp_mline_index: u16,
    ) -> Result<()> {
        if let Some(pc) = &*self.peer_connection.read().await {
            let ice_candidate = RTCIceCandidateInit {
                candidate,
                sdp_mid: Some(sdp_mid),
                sdp_mline_index: Some(sdp_mline_index),
                username_fragment: None,
            };

            pc.add_ice_candidate(ice_candidate).await?;
        }

        Ok(())
    }

    pub async fn close(&self) -> Result<()> {
        if let Some(pc) = self.peer_connection.write().await.take() {
            pc.close().await?;
        }

        Ok(())
    }
}
```

---

### 4. Media Player

**Responsibilities:**
- Receive video and audio tracks from WebRTC
- Decode and render video frames
- Play audio through system audio output
- Monitor playback quality metrics
- Provide UI callbacks for playback events

**Rust Implementation:**
```rust
use webrtc::track::track_remote::TrackRemote;
use bytes::BytesMut;

pub struct MediaPlayer {
    video_track: Arc<RwLock<Option<Arc<TrackRemote>>>>,
    audio_track: Arc<RwLock<Option<Arc<TrackRemote>>>>,

    // Event dispatcher
    event_tx: broadcast::Sender<ClientEvent>,

    // Playback state
    is_playing: Arc<AtomicBool>,
}

impl MediaPlayer {
    pub async fn set_video_track(&self, track: Arc<TrackRemote>) {
        *self.video_track.write().await = Some(track.clone());

        // Spawn video receiver task
        let player = self.clone();
        tokio::spawn(async move {
            player.receive_video(track).await;
        });
    }

    pub async fn set_audio_track(&self, track: Arc<TrackRemote>) {
        *self.audio_track.write().await = Some(track.clone());

        // Spawn audio receiver task
        let player = self.clone();
        tokio::spawn(async move {
            player.receive_audio(track).await;
        });
    }

    async fn receive_video(&self, track: Arc<TrackRemote>) {
        let mut buffer = BytesMut::with_capacity(4096);

        self.is_playing.store(true, Ordering::Relaxed);

        loop {
            buffer.clear();

            match track.read(&mut buffer).await {
                Ok((rtp_packet, _)) => {
                    // Decode and render video frame
                    // This is platform-specific (use gstreamer, ffmpeg, or native APIs)
                    self.render_video_packet(rtp_packet.payload.clone()).await;
                }
                Err(e) => {
                    tracing::error!("Video track read error: {}", e);
                    break;
                }
            }
        }

        self.is_playing.store(false, Ordering::Relaxed);
        let _ = self.event_tx.send(ClientEvent::StreamEnded);
    }

    async fn receive_audio(&self, track: Arc<TrackRemote>) {
        let mut buffer = BytesMut::with_capacity(4096);

        loop {
            buffer.clear();

            match track.read(&mut buffer).await {
                Ok((rtp_packet, _)) => {
                    // Decode and play audio
                    self.play_audio_packet(rtp_packet.payload.clone()).await;
                }
                Err(e) => {
                    tracing::error!("Audio track read error: {}", e);
                    break;
                }
            }
        }
    }

    async fn render_video_packet(&self, _payload: Vec<u8>) {
        // Platform-specific video rendering
        // Example: Use gstreamer, ffplay, or native video APIs
    }

    async fn play_audio_packet(&self, _payload: Vec<u8>) {
        // Platform-specific audio playback
        // Example: Use cpal, rodio, or native audio APIs
    }

    pub fn is_playing(&self) -> bool {
        self.is_playing.load(Ordering::Relaxed)
    }
}
```

---

### 5. Heartbeat Sender

**Responsibilities:**
- Send heartbeat messages every 10 seconds
- Monitor connection state
- Stop when disconnected

**Implementation:**
```rust
pub struct HeartbeatSender {
    connection: Arc<ConnectionManager>,
    interval: Duration,
    shutdown_rx: broadcast::Receiver<()>,
}

impl HeartbeatSender {
    pub fn new(
        connection: Arc<ConnectionManager>,
        shutdown_rx: broadcast::Receiver<()>,
    ) -> Self {
        Self {
            connection,
            interval: Duration::from_secs(10),
            shutdown_rx,
        }
    }

    pub async fn start(mut self) {
        let mut interval = tokio::time::interval(self.interval);

        loop {
            tokio::select! {
                _ = interval.tick() => {
                    let state = *self.connection.state.read().await;
                    if state == ConnectionState::Connected {
                        let timestamp = SystemTime::now()
                            .duration_since(UNIX_EPOCH)
                            .unwrap()
                            .as_millis() as u64;

                        if let Err(e) = self.connection.send_message(
                            ControlMessage::Heartbeat { timestamp }
                        ).await {
                            tracing::error!("Failed to send heartbeat: {}", e);
                        }
                    }
                }
                _ = self.shutdown_rx.recv() => {
                    break;
                }
            }
        }
    }
}
```

---

### 6. Reconnection Manager

**Responsibilities:**
- Detect disconnections
- Attempt reconnection within 30-second window
- Use session token for session resumption
- Fall back to new connection if grace period expired

**Implementation:**
```rust
pub struct ReconnectionManager {
    connection: Arc<ConnectionManager>,
    session_token: Arc<RwLock<Option<String>>>,
    max_attempts: usize,
    retry_interval: Duration,
}

impl ReconnectionManager {
    pub async fn handle_disconnection(&self) -> Result<()> {
        let session_token = self.session_token.read().await.clone();

        if let Some(token) = session_token {
            // Attempt reconnection with session token
            for attempt in 1..=self.max_attempts {
                tracing::info!("Reconnection attempt {}/{}", attempt, self.max_attempts);

                if let Ok(()) = self.connection.connect().await {
                    // Send reconnect message
                    if let Ok(()) = self.connection.send_message(
                        ControlMessage::Reconnect { session_token: token.clone() }
                    ).await {
                        return Ok(());
                    }
                }

                tokio::time::sleep(self.retry_interval).await;
            }
        }

        // Grace period expired or no session token - start fresh
        self.connection.connect().await
    }

    pub async fn set_session_token(&self, token: String) {
        *self.session_token.write().await = Some(token);
    }

    pub async fn clear_session_token(&self) {
        *self.session_token.write().await = None;
    }
}
```

---

## Module Organization

```
streaming_v1_client/
├── Cargo.toml
├── README.md
│
├── src/
│   ├── main.rs                       # CLI client entry point
│   ├── lib.rs                        # Public API
│   │
│   ├── client/
│   │   ├── mod.rs
│   │   ├── connection.rs             # ConnectionManager
│   │   ├── queue.rs                  # QueueHandler
│   │   ├── webrtc.rs                 # WebRTCHandler
│   │   ├── media_player.rs           # MediaPlayer
│   │   ├── heartbeat.rs              # HeartbeatSender
│   │   └── reconnection.rs           # ReconnectionManager
│   │
│   ├── protocol/
│   │   ├── mod.rs
│   │   └── messages.rs               # ControlMessage, ServerMessage (shared with server)
│   │
│   ├── types/
│   │   ├── mod.rs
│   │   ├── events.rs                 # ClientEvent
│   │   └── error.rs                  # ClientError
│   │
│   └── ui/
│       ├── mod.rs
│       ├── cli.rs                    # Command-line UI
│       └── callbacks.rs              # UI event callbacks
│
├── examples/
│   ├── simple_client.rs
│   └── browser_client/               # JavaScript/WASM client
│       ├── index.html
│       ├── client.js
│       └── package.json
│
└── tests/
    └── integration/
        ├── connection_test.rs
        └── reconnection_test.rs
```

---

## State Management

### Client State Machine

```
┌─────────────┐
│Disconnected │
└──────┬──────┘
       │ connect()
       ▼
┌─────────────┐
│ Connecting  │
└──────┬──────┘
       │ WebSocket established
       ▼
┌──────────────┐
│Authenticating│
└──────┬───────┘
       │ AuthSuccess
       ▼
┌─────────────┐
│  Connected  │◀────────────────┐
└──────┬──────┘                 │
       │ join_queue()           │
       ▼                        │ ReconnectSuccess
┌─────────────┐                 │
│  In Queue   │                 │
└──────┬──────┘                 │
       │ StreamingReady         │
       ▼                        │
┌─────────────┐                 │
│  Streaming  │─────────────────┘
└──────┬──────┘   disconnect
       │
       ▼
┌──────────────┐
│Reconnecting  │
└──────┬───────┘
       │ timeout or ReconnectFailure
       ▼
┌─────────────┐
│Disconnected │
└─────────────┘
```

---

## Message Flow

### Complete Flow: Connect → Queue → Stream → Disconnect

```
┌────────┐                               ┌────────┐
│ Client │                               │ Server │
└────┬───┘                               └────┬───┘
     │                                        │
     ├────── TCP Connect ────────────────────▶│
     ├────── WS Upgrade ─────────────────────▶│
     ├────── Authenticate(JWT) ──────────────▶│
     │◀────── AuthSuccess(client_id) ─────────┤
     │                                        │
     ├────── JoinQueue(priority=High) ───────▶│
     │◀────── QueueJoined(pos=5, eta=150s) ───┤
     │                                        │
     │        [Every 2 seconds]               │
     │◀────── QueueUpdate(pos=4, eta=120s) ───┤
     │◀────── QueueUpdate(pos=3, eta=90s) ────┤
     │◀────── QueueUpdate(pos=2, eta=60s) ────┤
     │◀────── QueueUpdate(pos=1, eta=30s) ────┤
     │                                        │
     │◀────── StreamingReady(session_id) ─────┤
     │                                        │
     ├────── createOffer() ──────────────────│
     ├────── Offer(SDP) ─────────────────────▶│
     │◀────── Answer(SDP) ─────────────────────┤
     ├────── setRemoteDescription() ─────────│
     │                                        │
     │◀────── IceCandidate ────────────────────┤
     ├────── IceCandidate ───────────────────▶│
     │                                        │
     │        [ICE connection established]    │
     │◀═══════ Media Stream (RTP) ═════════════┤
     │                                        │
     │        [Every 10 seconds]              │
     ├────── Heartbeat ──────────────────────▶│
     │                                        │
     │        [User clicks disconnect]        │
     ├────── Close ──────────────────────────▶│
     │◀────── Close ───────────────────────────┤
     │                                        │
```

---

## Implementation Examples

### Browser Client (JavaScript)

```javascript
// browser_client/client.js
class StreamingClient {
    constructor(serverUrl, jwtToken) {
        this.serverUrl = serverUrl;
        this.jwtToken = jwtToken;
        this.ws = null;
        this.peerConnection = null;
        this.heartbeatInterval = null;
    }

    async connect() {
        this.ws = new WebSocket(this.serverUrl);
        this.ws.binaryType = 'arraybuffer';

        this.ws.onopen = () => {
            console.log('Connected to server');
            this.authenticate();
        };

        this.ws.onmessage = (event) => {
            const message = msgpack.decode(new Uint8Array(event.data));
            this.handleServerMessage(message);
        };

        this.ws.onclose = () => {
            console.log('Disconnected from server');
            this.stopHeartbeat();
            this.onDisconnect();
        };
    }

    authenticate() {
        this.sendMessage({
            type: 'authenticate',
            token: this.jwtToken
        });
    }

    joinQueue(priority) {
        this.sendMessage({
            type: 'join_queue',
            priority: priority  // 'vip', 'high', 'normal', 'low'
        });
    }

    cancelQueue() {
        this.sendMessage({
            type: 'cancel_queue'
        });
    }

    handleServerMessage(message) {
        switch (message.type) {
            case 'auth_success':
                console.log('Authenticated:', message.client_id);
                this.startHeartbeat();
                this.onAuthenticated(message.client_id);
                break;

            case 'queue_joined':
                console.log(`Joined queue: position ${message.position}, ETA ${message.eta_seconds}s`);
                this.onQueueJoined(message.position, message.eta_seconds);
                break;

            case 'queue_update':
                console.log(`Queue update: position ${message.position}, ETA ${message.eta_seconds}s`);
                this.onQueueUpdate(message.position, message.eta_seconds);
                break;

            case 'streaming_ready':
                console.log('Streaming ready:', message.session_id);
                this.startWebRTC();
                break;

            case 'answer':
                this.handleAnswer(message.sdp);
                break;

            case 'ice_candidate':
                this.handleIceCandidate(message);
                break;

            case 'error':
                console.error('Server error:', message.message);
                this.onError(message.code, message.message);
                break;
        }
    }

    async startWebRTC() {
        this.peerConnection = new RTCPeerConnection({
            iceServers: [
                { urls: 'stun:stun.l.google.com:19302' }
            ]
        });

        // Handle incoming media tracks
        this.peerConnection.ontrack = (event) => {
            console.log('Received track:', event.track.kind);
            const stream = event.streams[0];

            if (event.track.kind === 'video') {
                document.getElementById('videoPlayer').srcObject = stream;
            }
        };

        // Handle ICE candidates
        this.peerConnection.onicecandidate = (event) => {
            if (event.candidate) {
                this.sendMessage({
                    type: 'ice_candidate',
                    candidate: event.candidate.candidate,
                    sdp_mid: event.candidate.sdpMid,
                    sdp_mline_index: event.candidate.sdpMLineIndex
                });
            }
        };

        // Create and send offer
        const offer = await this.peerConnection.createOffer();
        await this.peerConnection.setLocalDescription(offer);

        this.sendMessage({
            type: 'offer',
            sdp: offer.sdp
        });
    }

    async handleAnswer(sdp) {
        const answer = new RTCSessionDescription({
            type: 'answer',
            sdp: sdp
        });
        await this.peerConnection.setRemoteDescription(answer);
    }

    async handleIceCandidate(message) {
        const candidate = new RTCIceCandidate({
            candidate: message.candidate,
            sdpMid: message.sdp_mid,
            sdpMLineIndex: message.sdp_mline_index
        });
        await this.peerConnection.addIceCandidate(candidate);
    }

    startHeartbeat() {
        this.heartbeatInterval = setInterval(() => {
            this.sendMessage({
                type: 'heartbeat',
                timestamp: Date.now()
            });
        }, 10000);  // Every 10 seconds
    }

    stopHeartbeat() {
        if (this.heartbeatInterval) {
            clearInterval(this.heartbeatInterval);
            this.heartbeatInterval = null;
        }
    }

    sendMessage(message) {
        if (this.ws && this.ws.readyState === WebSocket.OPEN) {
            const encoded = msgpack.encode(message);
            this.ws.send(encoded);
        }
    }

    disconnect() {
        this.stopHeartbeat();
        if (this.peerConnection) {
            this.peerConnection.close();
        }
        if (this.ws) {
            this.ws.close();
        }
    }

    // UI callbacks (override these)
    onAuthenticated(clientId) {}
    onQueueJoined(position, etaSeconds) {}
    onQueueUpdate(position, etaSeconds) {}
    onStreamStarted() {}
    onDisconnect() {}
    onError(code, message) {}
}

// Usage
const client = new StreamingClient('wss://server.example.com/ws', 'YOUR_JWT_TOKEN');

client.onAuthenticated = (clientId) => {
    console.log('Authenticated with client ID:', clientId);
    document.getElementById('status').textContent = 'Connected';
};

client.onQueueJoined = (position, etaSeconds) => {
    document.getElementById('queuePosition').textContent = position;
    document.getElementById('queueETA').textContent = `${etaSeconds} seconds`;
};

client.onQueueUpdate = (position, etaSeconds) => {
    document.getElementById('queuePosition').textContent = position;
    document.getElementById('queueETA').textContent = `${etaSeconds} seconds`;
};

await client.connect();

// Join queue when button clicked
document.getElementById('joinQueueBtn').onclick = () => {
    client.joinQueue('high');
};
```

---

## Reconnection Logic

### Automatic Reconnection

```rust
// client/reconnection.rs
impl StreamingClient {
    pub async fn run_with_auto_reconnect(&self) -> Result<()> {
        loop {
            // Connect
            match self.connection_manager.connect().await {
                Ok(()) => {
                    tracing::info!("Connected successfully");
                }
                Err(e) => {
                    tracing::error!("Connection failed: {}", e);
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    continue;
                }
            }

            // Wait for disconnection
            let mut event_rx = self.event_tx.subscribe();
            loop {
                match event_rx.recv().await {
                    Ok(ClientEvent::Disconnected) => {
                        tracing::warn!("Disconnected from server");
                        break;
                    }
                    _ => {}
                }
            }

            // Attempt reconnection
            match self.reconnection_manager.handle_disconnection().await {
                Ok(()) => {
                    tracing::info!("Reconnected successfully");
                }
                Err(e) => {
                    tracing::error!("Reconnection failed: {}", e);
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            }
        }
    }
}
```

---

## UI Integration

### Event System

```rust
// types/events.rs
#[derive(Debug, Clone)]
pub enum ClientEvent {
    Connected { client_id: String },
    Disconnected,
    AuthFailed { reason: String },

    QueueJoinRequested { priority: PriorityTier },
    QueueJoined { position: usize, eta_seconds: u64 },
    QueuePositionUpdated { position: usize, eta_seconds: u64 },
    QueueCancelled,

    StreamStarted,
    StreamEnded,

    Error { code: u32, message: String },
}
```

### CLI Example

```rust
// ui/cli.rs
pub struct CLI {
    client: Arc<StreamingClient>,
    event_rx: broadcast::Receiver<ClientEvent>,
}

impl CLI {
    pub async fn run(&mut self) {
        println!("Streaming Client");
        println!("================");

        // Spawn event handler
        let event_rx = self.event_rx.resubscribe();
        tokio::spawn(async move {
            Self::handle_events(event_rx).await;
        });

        // Main menu loop
        loop {
            println!("\n1. Join Queue");
            println!("2. Cancel Queue");
            println!("3. Disconnect");
            println!("4. Exit");
            print!("> ");

            let mut input = String::new();
            std::io::stdin().read_line(&mut input).unwrap();

            match input.trim() {
                "1" => {
                    self.join_queue_menu().await;
                }
                "2" => {
                    self.client.queue_handler.cancel_queue().await.ok();
                }
                "3" => {
                    self.client.disconnect().await.ok();
                }
                "4" => {
                    break;
                }
                _ => {}
            }
        }
    }

    async fn join_queue_menu(&self) {
        println!("\nSelect priority:");
        println!("1. VIP");
        println!("2. High");
        println!("3. Normal");
        println!("4. Low");
        print!("> ");

        let mut input = String::new();
        std::io::stdin().read_line(&mut input).unwrap();

        let priority = match input.trim() {
            "1" => PriorityTier::VIP,
            "2" => PriorityTier::High,
            "3" => PriorityTier::Normal,
            _ => PriorityTier::Low,
        };

        self.client.queue_handler.join_queue(priority).await.ok();
    }

    async fn handle_events(mut event_rx: broadcast::Receiver<ClientEvent>) {
        while let Ok(event) = event_rx.recv().await {
            match event {
                ClientEvent::Connected { client_id } => {
                    println!("\n✓ Connected (ID: {})", client_id);
                }
                ClientEvent::QueueJoined { position, eta_seconds } => {
                    println!("\n✓ Joined queue at position {} (ETA: {}s)", position, eta_seconds);
                }
                ClientEvent::QueuePositionUpdated { position, eta_seconds } => {
                    println!("  Queue position: {} (ETA: {}s)", position, eta_seconds);
                }
                ClientEvent::StreamStarted => {
                    println!("\n✓ Stream started!");
                }
                ClientEvent::StreamEnded => {
                    println!("\n✓ Stream ended");
                }
                ClientEvent::Disconnected => {
                    println!("\n✗ Disconnected from server");
                }
                ClientEvent::Error { code, message } => {
                    println!("\n✗ Error {}: {}", code, message);
                }
                _ => {}
            }
        }
    }
}
```

---

## Dependencies (Cargo.toml)

```toml
[package]
name = "streaming_v1_client"
version = "0.1.0"
edition = "2021"

[dependencies]
# Async runtime
tokio = { version = "1.42", features = ["full"] }

# WebSocket
tokio-tungstenite = "0.24"
url = "2.5"

# WebRTC
webrtc = "0.11"

# Serialization
serde = { version = "1.0", features = ["derive"] }
rmp-serde = "1.3"  # MessagePack

# Data types
uuid = { version = "1.11", features = ["v4", "serde"] }
bytes = "1.8"

# Error handling
thiserror = "2.0"
anyhow = "1.0"

# Async traits
async-trait = "0.1"

# Logging
tracing = "0.1"
tracing-subscriber = "0.3"

# Futures
futures = "0.3"

# Time
tokio = { version = "1.42", features = ["time"] }

[dev-dependencies]
tokio-test = "0.4"
```

---

## Summary

This client architecture provides:
- **Robust connection management** with authentication and heartbeat
- **Priority queue integration** with real-time status updates
- **WebRTC media streaming** with low latency
- **Automatic reconnection** with session resumption
- **Event-driven UI** for seamless integration
- **Cross-platform support** (Rust native + JavaScript browser)

The client is designed to work seamlessly with the server architecture defined in `SERVER_ARCHITECTURE.md`.
