# Streaming Server - Quick Reference Guide

## 📁 Project Structure

```
C:\Users\seung\Rust\Laboratory\project\streaming_v1\server\
├── Cargo.toml                          # Dependencies and build config
├── src/
│   ├── main.rs                         # Server entry point (116 lines)
│   ├── lib.rs                          # Public API exports
│   │
│   ├── types/                          # Core type definitions
│   │   ├── mod.rs                      # Type module exports
│   │   ├── client.rs                   # ClientHandle, PriorityTier
│   │   ├── queue.rs                    # QueuedClient, QueuePosition
│   │   ├── session.rs                  # StreamingSession, GraceSession
│   │   └── error.rs                    # Error hierarchy (thiserror)
│   │
│   ├── protocol/                       # MessagePack protocol
│   │   ├── mod.rs                      # Protocol exports
│   │   └── messages.rs                 # ControlMessage, ServerMessage
│   │
│   ├── server/                         # Server components (Phase 2)
│   │   ├── mod.rs                      # Server module exports
│   │   ├── connection.rs               # ✅ ConnectionManager (477 lines)
│   │   ├── session.rs                  # ✅ SessionManager (602 lines)
│   │   ├── broadcaster.rs              # ✅ MediaBroadcaster (382 lines)
│   │   ├── queue.rs                    # QueueManager (Phase 1)
│   │   └── heartbeat.rs                # HeartbeatMonitor (Phase 1)
│   │
│   ├── media/                          # Media sources
│   │   ├── mod.rs                      # Media exports
│   │   └── source.rs                   # MediaSource trait, TestPatternSource
│   │
│   └── utils/                          # Utilities
│       ├── mod.rs                      # Utils exports
│       ├── config.rs                   # ServerConfig with env vars
│       └── jwt.rs                      # JWT creation and validation
│
├── IMPLEMENTATION_STATUS.md            # Overall status and features
├── PHASE2_COMPLETION_REPORT.md         # Detailed Phase 2 report
└── QUICK_REFERENCE.md                  # This file
```

---

## 🔑 Key Files

### Entry Point
**`src/main.rs`** (116 lines)
- Initializes all components
- Wires broadcaster to session manager
- Spawns background tasks
- Starts WebSocket listener

### Phase 2 Core Implementation

**`src/server/connection.rs`** (477 lines)
- `ConnectionManager::start_listener()` - Accept WebSocket connections
- `ConnectionManager::handle_connection()` - Main message loop
- `handle_authenticate()` - JWT validation
- `handle_join_queue()` / `handle_cancel_queue()` - Queue operations
- `handle_offer()` - WebRTC SDP offer → answer
- `handle_ice_candidate()` - ICE candidate forwarding
- `handle_reconnect()` - Session restoration
- `validate_sdp()` - Security validation

**`src/server/session.rs`** (602 lines)
- `SessionManager::start_session()` - Create session with slot permit
- `SessionManager::end_session()` - Cleanup and promote next client
- `create_peer_connection()` - WebRTC peer with STUN
- `handle_offer()` - SDP negotiation (offer → answer)
- `add_ice_candidate()` - Add remote ICE candidates
- `setup_ice_handler()` - Send local ICE to client
- `add_media_tracks()` - Create H.264 video + Opus audio tracks
- `handle_disconnect()` / `reconnect()` - Grace period logic

**`src/server/broadcaster.rs`** (382 lines)
- `MediaBroadcaster::new()` - Initialize with media source
- `add_peer()` / `remove_peer()` - Peer management
- `start_broadcast()` - Main broadcast loop
- `broadcast_frame()` - Distribute frame to all peers
- `create_rtp_packets()` - Fragment frames into RTP packets
- `send_to_peer()` - Write RTP to WebRTC track

### Supporting Components

**`src/types/error.rs`**
- `ServerError` - Top-level error type
- `SessionError`, `ConnectionError`, `AuthError`, `MediaError`
- Error conversions from dependencies

**`src/protocol/messages.rs`**
- `ControlMessage` - Client → Server messages
- `ServerMessage` - Server → Client messages
- MessagePack serialization with tagged enums

**`src/utils/config.rs`**
- `ServerConfig` - Environment variable loading
- Default values for development

---

## 🚀 Running the Server

### Development Mode
```bash
cd C:\Users\seung\Rust\Laboratory\project\streaming_v1\server
cargo run
```

### Release Build
```bash
cargo build --release
./target/release/streaming_v1
```

### With Custom Configuration
```bash
export JWT_SECRET="my_secret_key"
export BIND_ADDRESS="0.0.0.0:9000"
export MAX_CONCURRENT_STREAMS=5
export RUST_LOG="streaming_v1=debug"
cargo run
```

---

## 📊 Configuration Reference

### Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `BIND_ADDRESS` | `0.0.0.0:8080` | WebSocket server address |
| `MAX_CONCURRENT_STREAMS` | `3` | Maximum active sessions |
| `HEARTBEAT_TIMEOUT_SECS` | `15` | Heartbeat timeout (seconds) |
| `GRACE_PERIOD_SECS` | `30` | Reconnection window (seconds) |
| `QUEUE_BROADCAST_INTERVAL_SECS` | `2` | Queue update interval |
| `JWT_SECRET` | (warning) | JWT signing secret |
| `STUN_SERVERS` | Google STUN | Comma-separated STUN URLs |
| `RUST_LOG` | `info` | Log level (trace, debug, info, warn, error) |

### Example Configuration
```bash
# .env file
BIND_ADDRESS=0.0.0.0:8080
MAX_CONCURRENT_STREAMS=3
HEARTBEAT_TIMEOUT_SECS=15
GRACE_PERIOD_SECS=30
QUEUE_BROADCAST_INTERVAL_SECS=2
JWT_SECRET=change_this_in_production_to_a_strong_secret
STUN_SERVERS=stun:stun.l.google.com:19302,stun:stun1.l.google.com:19302
RUST_LOG=streaming_v1=debug,webrtc=info
```

---

## 🔍 Testing

### Run All Tests
```bash
cargo test
```

### Run Specific Test
```bash
cargo test test_session_start_and_end
```

### Run with Logging
```bash
RUST_LOG=streaming_v1=trace cargo test -- --nocapture
```

### Test Coverage Summary
- ✅ Session lifecycle (start, end, reconnect)
- ✅ Queue operations (enqueue, dequeue, priority)
- ✅ Heartbeat timeout detection
- ✅ Media broadcast loop
- ✅ Protocol message serialization
- ✅ JWT token validation

---

## 🛠️ Development Workflow

### 1. Make Code Changes
Edit files in `src/server/` or other modules.

### 2. Check Compilation
```bash
cargo check
```

### 3. Run Tests
```bash
cargo test
```

### 4. Fix Warnings
```bash
cargo clippy
```

### 5. Format Code
```bash
cargo fmt
```

### 6. Build Release
```bash
cargo build --release
```

---

## 📡 Protocol Flow

### Client Connection Lifecycle

```
1. Client connects via WebSocket
   ↓
2. Client sends Authenticate { token: "..." }
   ↓ (JWT validation)
3. Server responds AuthSuccess { client_id: "uuid" }
   ↓
4. Client sends JoinQueue { priority: High }
   ↓ (enqueue in priority queue)
5. Server responds QueueJoined { position: 5, eta_seconds: 120 }
   ↓ (wait in queue, receive periodic QueueUpdate messages)
6. Server promotes client → StreamingReady { session_id: "uuid" }
   ↓
7. Client sends Offer { sdp: "..." }
   ↓ (WebRTC negotiation)
8. Server responds Answer { sdp: "..." }
   ↓ (ICE candidate exchange)
9. Client/Server exchange IceCandidate messages
   ↓ (WebRTC connection established)
10. Server broadcasts media frames via RTP
    ↓ (client receives video/audio)
11. Client disconnects (network issue)
    ↓ (30-second grace period starts)
12. Client reconnects with Reconnect { session_token: "uuid" }
    ↓
13. Server responds ReconnectSuccess
    ↓ (media resumes)
14. Client sends CancelQueue or timeout
    ↓
15. Session ends, next client promoted
```

---

## 🔧 Common Tasks

### Add a New Message Type
1. Edit `src/protocol/messages.rs`
2. Add variant to `ControlMessage` or `ServerMessage`
3. Implement handler in `src/server/connection.rs`

### Change Session Timeout
1. Edit `src/server/session.rs`
2. Modify `run_session()` timeout duration
3. Or use `MAX_SESSION_DURATION_SECS` env var (if added)

### Add New Media Source
1. Implement `MediaSource` trait in `src/media/source.rs`
2. Replace `TestPatternSource` in `src/main.rs`
3. Ensure proper H.264/Opus encoding

### Change Queue Algorithm
1. Edit `src/server/queue.rs`
2. Modify `QueuedClient::priority_score()` calculation
3. Update tests to match new behavior

---

## 📈 Performance Tuning

### Increase Concurrent Streams
```bash
export MAX_CONCURRENT_STREAMS=10
```

### Reduce Heartbeat Timeout (more aggressive)
```bash
export HEARTBEAT_TIMEOUT_SECS=10
```

### Increase Grace Period (more forgiving)
```bash
export GRACE_PERIOD_SECS=60
```

### Optimize for Latency
- Use faster STUN servers (geographically closer)
- Reduce queue broadcast interval (higher CPU usage)
- Enable TURN servers for better NAT traversal

### Optimize for Throughput
- Increase `MAX_CONCURRENT_STREAMS`
- Use Redis-backed queue for horizontal scaling
- Load balance across multiple server instances

---

## 🐛 Debugging

### Enable Trace Logging
```bash
RUST_LOG=streaming_v1=trace,webrtc=debug cargo run
```

### Debug Specific Module
```bash
RUST_LOG=streaming_v1::server::session=trace cargo run
```

### Inspect WebRTC Connections
- Check ICE candidate exchange in logs
- Verify STUN server reachability
- Use browser DevTools Network tab for WebSocket messages

### Common Issues

**Issue:** Client can't connect
- Check `BIND_ADDRESS` is correct
- Verify JWT_SECRET matches client
- Check firewall rules

**Issue:** WebRTC negotiation fails
- Verify STUN servers are reachable
- Check SDP format (use `validate_sdp` logs)
- Ensure ICE candidates are being exchanged

**Issue:** Media not received
- Check broadcaster is running (see "Media broadcast task started")
- Verify tracks are registered with peer connection
- Inspect RTP packet logs

---

## 📚 Additional Documentation

- **`IMPLEMENTATION_STATUS.md`** - Overall project status, features, metrics
- **`PHASE2_COMPLETION_REPORT.md`** - Detailed Phase 2 implementation report
- **`API_REFERENCE.md`** - Comprehensive API documentation
- **`README.md`** - Project overview and quick start

### Generate API Documentation
```bash
cargo doc --open
```

This opens browser with full Rust documentation including:
- All public APIs
- Type signatures
- Example usage
- Links between related items

---

## 🎯 Next Phase Planning

### Phase 3: Real Media Integration
1. Replace `TestPatternSource` with real media source
2. Integrate FFmpeg or GStreamer for encoding
3. Add H.264 video encoding
4. Add Opus audio encoding
5. Implement adaptive bitrate control

### Phase 4: Production Hardening
1. Add rate limiting
2. Implement Prometheus metrics
3. Add Redis-backed queue for scaling
4. Deploy to Kubernetes/Docker
5. Add load balancing support

---

**Quick Start:** `cargo run` → Server runs on `ws://0.0.0.0:8080`
**Questions?** Check `PHASE2_COMPLETION_REPORT.md` for detailed implementation details.
