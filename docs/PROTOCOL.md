# Protocol Specification - Streaming Server & Client

## Table of Contents
1. [Overview](#overview)
2. [Transport Layers](#transport-layers)
3. [Message Format](#message-format)
4. [Control Messages](#control-messages)
5. [Media Protocol](#media-protocol)
6. [WebRTC Signaling](#webrtc-signaling)
7. [Error Codes](#error-codes)
8. [State Transitions](#state-transitions)

---

## Overview

The streaming protocol uses a **dual-layer approach**:
- **Control Channel**: WebSocket with MessagePack encoding for signaling and queue management
- **Media Channel**: WebRTC (RTP/SRTP) for low-latency audio/video streaming

### Protocol Stack

```
┌─────────────────────────────────────────┐
│          Application Layer              │
│  - Queue management                     │
│  - Session control                      │
│  - Heartbeat                            │
└─────────────┬───────────────────────────┘
              │
┌─────────────▼───────────────────────────┐
│       Presentation Layer                │
│  - MessagePack encoding/decoding        │
│  - JSON (WebRTC signaling)              │
└─────────────┬───────────────────────────┘
              │
┌─────────────▼───────────┬───────────────┐
│    Transport Layer      │               │
│  - WebSocket (control)  │  WebRTC (RTP) │
│  - TCP                  │  UDP          │
└─────────────────────────┴───────────────┘
```

---

## Transport Layers

### 1. WebSocket (Control Channel)

**Endpoint**: `wss://server.example.com/ws` or `ws://localhost:8080/ws` (development)

**Connection Parameters**:
- **Protocol**: WebSocket (RFC 6455)
- **Subprotocol**: None
- **Binary mode**: Required (MessagePack encoding)
- **Compression**: Optional (permessage-deflate)
- **Heartbeat**: Client → Server every 10 seconds
- **Timeout**: 15 seconds without heartbeat → disconnect

**Connection Flow**:
```
Client                           Server
  │                                 │
  ├─────── TCP SYN ────────────────▶│
  │◀─────── TCP SYN-ACK ─────────────┤
  ├─────── TCP ACK ────────────────▶│
  │                                 │
  ├─────── HTTP Upgrade ───────────▶│
  │         (Sec-WebSocket-Key)     │
  │◀─────── 101 Switching Protocols ┤
  │         (Sec-WebSocket-Accept)  │
  │                                 │
  │         [WebSocket established] │
```

### 2. WebRTC (Media Channel)

**Connection Type**: Peer-to-peer (with server as SFU)

**Media Codecs**:
- **Video**: H.264 (baseline profile), VP8 (optional)
- **Audio**: Opus (48kHz, stereo)

**Transport**:
- **Protocol**: RTP over UDP (SRTP for security)
- **Port range**: Dynamic (49152-65535)
- **NAT traversal**: STUN/TURN servers

**RTP Parameters**:
- **Video clock rate**: 90000 Hz
- **Audio clock rate**: 48000 Hz
- **Payload type (video)**: 96
- **Payload type (audio)**: 111

---

## Message Format

### MessagePack Encoding

All control messages are encoded using **MessagePack** (binary format) for efficiency.

**Example**:
```rust
// Rust serialization
let msg = ControlMessage::Authenticate {
    token: "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9...".to_string(),
};
let encoded = rmp_serde::to_vec(&msg)?;  // Binary data
ws_tx.send(Message::Binary(encoded)).await?;
```

**JavaScript equivalent**:
```javascript
const msg = {
    type: 'authenticate',
    token: 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9...'
};
const encoded = msgpack.encode(msg);
ws.send(encoded);
```

### Message Structure

All messages follow a **tagged enum** pattern with a `type` field:

```json
{
    "type": "message_name",
    "field1": value1,
    "field2": value2,
    ...
}
```

---

## Control Messages

### Client → Server Messages

#### 1. Authenticate
**Purpose**: Authenticate client with JWT token

**Format**:
```rust
{
    "type": "authenticate",
    "token": "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9..."
}
```

**Fields**:
- `token` (String): JWT token with claims `{ sub: client_id, priority: u8, exp: timestamp }`

**Response**: `AuthSuccess` or `AuthFailure`

---

#### 2. JoinQueue
**Purpose**: Request to join the streaming queue

**Format**:
```rust
{
    "type": "join_queue",
    "priority": "high"
}
```

**Fields**:
- `priority` (String): One of `"vip"`, `"high"`, `"normal"`, `"low"`

**Response**: `QueueJoined`

**Error Cases**:
- Not authenticated → Error 401
- Already in queue → Error 409

---

#### 3. CancelQueue
**Purpose**: Cancel queue request

**Format**:
```rust
{
    "type": "cancel_queue"
}
```

**Response**: `QueueCancelled`

**Error Cases**:
- Not in queue → Error 404

---

#### 4. Heartbeat
**Purpose**: Keep connection alive

**Format**:
```rust
{
    "type": "heartbeat",
    "timestamp": 1704067200000
}
```

**Fields**:
- `timestamp` (u64): Unix timestamp in milliseconds

**Response**: None (silent acknowledgment)

**Frequency**: Every 10 seconds
**Timeout**: 15 seconds without heartbeat → disconnect

---

#### 5. Reconnect
**Purpose**: Resume session after disconnection

**Format**:
```rust
{
    "type": "reconnect",
    "session_token": "550e8400-e29b-41d4-a716-446655440000"
}
```

**Fields**:
- `session_token` (String): UUID token received on disconnect

**Response**: `ReconnectSuccess` or `ReconnectFailure`

**Time Limit**: 30 seconds after disconnect

---

#### 6. Offer (WebRTC)
**Purpose**: Send SDP offer for WebRTC negotiation

**Format**:
```rust
{
    "type": "offer",
    "sdp": "v=0\r\no=- 123456789 2 IN IP4 127.0.0.1\r\n..."
}
```

**Fields**:
- `sdp` (String): SDP (Session Description Protocol) offer

**Response**: `Answer`

---

#### 7. IceCandidate (WebRTC)
**Purpose**: Exchange ICE candidates for NAT traversal

**Format**:
```rust
{
    "type": "ice_candidate",
    "candidate": "candidate:1 1 UDP 2130706431 192.168.1.100 54321 typ host",
    "sdp_mid": "0",
    "sdp_mline_index": 0
}
```

**Fields**:
- `candidate` (String): ICE candidate string
- `sdp_mid` (String): Media stream ID
- `sdp_mline_index` (u16): Media line index

**Response**: None (silent acknowledgment)

---

### Server → Client Messages

#### 1. AuthSuccess
**Purpose**: Confirm successful authentication

**Format**:
```rust
{
    "type": "auth_success",
    "client_id": "550e8400-e29b-41d4-a716-446655440000"
}
```

**Fields**:
- `client_id` (String): UUID assigned to client

---

#### 2. AuthFailure
**Purpose**: Indicate authentication failure

**Format**:
```rust
{
    "type": "auth_failure",
    "reason": "Invalid token signature"
}
```

**Fields**:
- `reason` (String): Human-readable error description

---

#### 3. QueueJoined
**Purpose**: Confirm queue entry with initial status

**Format**:
```rust
{
    "type": "queue_joined",
    "position": 5,
    "eta_seconds": 150
}
```

**Fields**:
- `position` (usize): Current position in queue (1-indexed)
- `eta_seconds` (u64): Estimated wait time in seconds

---

#### 4. QueueUpdate
**Purpose**: Periodic queue position update

**Format**:
```rust
{
    "type": "queue_update",
    "position": 3,
    "eta_seconds": 90
}
```

**Fields**:
- `position` (usize): Updated position in queue
- `eta_seconds` (u64): Updated estimated wait time

**Frequency**: Every 2 seconds (from server)

---

#### 5. QueueCancelled
**Purpose**: Confirm queue cancellation

**Format**:
```rust
{
    "type": "queue_cancelled"
}
```

---

#### 6. StreamingReady
**Purpose**: Notify client that streaming slot is available

**Format**:
```rust
{
    "type": "streaming_ready",
    "session_id": "750e8400-e29b-41d4-a716-446655440000"
}
```

**Fields**:
- `session_id` (String): UUID for this streaming session

**Action**: Client should initiate WebRTC connection (send Offer)

---

#### 7. Answer (WebRTC)
**Purpose**: Send SDP answer for WebRTC negotiation

**Format**:
```rust
{
    "type": "answer",
    "sdp": "v=0\r\no=- 987654321 2 IN IP4 203.0.113.1\r\n..."
}
```

**Fields**:
- `sdp` (String): SDP answer

---

#### 8. IceCandidate (WebRTC)
**Purpose**: Send ICE candidate to client

**Format**:
```rust
{
    "type": "ice_candidate",
    "candidate": "candidate:2 1 UDP 1694498815 203.0.113.1 51234 typ srflx",
    "sdp_mid": "0",
    "sdp_mline_index": 0
}
```

**Fields**:
- Same as client → server IceCandidate

---

#### 9. ReconnectSuccess
**Purpose**: Confirm successful reconnection

**Format**:
```rust
{
    "type": "reconnect_success"
}
```

---

#### 10. ReconnectFailure
**Purpose**: Indicate reconnection failure

**Format**:
```rust
{
    "type": "reconnect_failure",
    "reason": "Session expired"
}
```

**Fields**:
- `reason` (String): Failure reason (e.g., "Session expired", "Invalid token")

---

#### 11. Error
**Purpose**: General error notification

**Format**:
```rust
{
    "type": "error",
    "code": 404,
    "message": "Client not found in queue"
}
```

**Fields**:
- `code` (u32): HTTP-style error code (see Error Codes section)
- `message` (String): Human-readable error description

---

## Media Protocol

### RTP Packet Structure

**Video (H.264)**:
```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|V=2|P|X|  CC   |M|     PT      |       Sequence Number         |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                           Timestamp                           |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                             SSRC                              |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                         H.264 Payload                         |
|                              ...                              |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

**Parameters**:
- `V` (Version): 2
- `P` (Padding): 0
- `X` (Extension): 0
- `CC` (CSRC count): 0
- `M` (Marker): 1 for last fragment of frame, 0 otherwise
- `PT` (Payload Type): 96 (H.264)
- `Timestamp`: 90 kHz clock (increments by 3000 for 30 fps)

**Audio (Opus)**:
- `PT` (Payload Type): 111
- `Timestamp`: 48 kHz clock (increments by 960 for 20ms frames)

---

### Media Track Information

**SDP Example (from server Answer)**:
```sdp
v=0
o=- 9876543210 2 IN IP4 203.0.113.1
s=Streaming Server
t=0 0
m=video 9 UDP/TLS/RTP/SAVPF 96
c=IN IP4 203.0.113.1
a=rtpmap:96 H264/90000
a=fmtp:96 profile-level-id=42e01f;packetization-mode=1
a=rtcp-fb:96 nack
a=rtcp-fb:96 nack pli
a=rtcp-fb:96 goog-remb
a=sendonly

m=audio 9 UDP/TLS/RTP/SAVPF 111
c=IN IP4 203.0.113.1
a=rtpmap:111 opus/48000/2
a=fmtp:111 minptime=10;useinbandfec=1
a=sendonly
```

**Key Attributes**:
- `rtpmap`: Maps payload type to codec
- `fmtp`: Format-specific parameters
- `rtcp-fb`: Feedback mechanisms (NACK for retransmission, PLI for keyframe request)
- `sendonly`: Server sends media, client receives

---

## WebRTC Signaling

### Complete Signaling Flow

```
Client                                          Server
  │                                               │
  │◀────────── StreamingReady(session_id) ───────┤
  │                                               │
  ├── createOffer() ──────────────────────────────│
  │                                               │
  ├────────── Offer(SDP) ────────────────────────▶│
  │                                               │
  │                                               │──┐
  │                                               │  │ setRemoteDescription(offer)
  │                                               │  │ createAnswer()
  │                                               │◀─┘
  │                                               │
  │◀────────── Answer(SDP) ───────────────────────┤
  │                                               │
  ├── setRemoteDescription(answer) ───────────────│
  │                                               │
  │                                               │
  │◀────────── IceCandidate ──────────────────────┤
  │────────── IceCandidate ───────────────────────▶│
  │◀────────── IceCandidate ──────────────────────┤
  │────────── IceCandidate ───────────────────────▶│
  │                                               │
  │         [ICE connectivity checks]             │
  │                                               │
  │◀══════════ ICE Connected ═════════════════════┤
  │                                               │
  │◀══════════ Media Stream (RTP) ════════════════┤
  │                                               │
```

### Offer Format (Client → Server)

```javascript
// Client generates offer
const offer = await peerConnection.createOffer({
    offerToReceiveVideo: true,
    offerToReceiveAudio: true
});
await peerConnection.setLocalDescription(offer);

// Send to server
sendMessage({
    type: 'offer',
    sdp: offer.sdp
});
```

**Typical Offer SDP**:
```sdp
v=0
o=- 1234567890 2 IN IP4 127.0.0.1
s=-
t=0 0
a=group:BUNDLE 0 1
a=msid-semantic: WMS

m=video 9 UDP/TLS/RTP/SAVPF 96 97
c=IN IP4 0.0.0.0
a=rtcp:9 IN IP4 0.0.0.0
a=ice-ufrag:abcd
a=ice-pwd:efgh1234567890
a=fingerprint:sha-256 AA:BB:CC:DD:...
a=setup:actpass
a=mid:0
a=recvonly
a=rtpmap:96 H264/90000
a=rtpmap:97 VP8/90000

m=audio 9 UDP/TLS/RTP/SAVPF 111
c=IN IP4 0.0.0.0
a=rtcp:9 IN IP4 0.0.0.0
a=ice-ufrag:abcd
a=ice-pwd:efgh1234567890
a=fingerprint:sha-256 AA:BB:CC:DD:...
a=setup:actpass
a=mid:1
a=recvonly
a=rtpmap:111 opus/48000/2
```

---

## Error Codes

### HTTP-Style Error Codes

| Code | Name | Description | Recovery |
|------|------|-------------|----------|
| **400** | Bad Request | Malformed message or invalid parameters | Fix client code |
| **401** | Unauthorized | Authentication failed or missing | Provide valid JWT token |
| **403** | Forbidden | Authenticated but insufficient permissions | Contact administrator |
| **404** | Not Found | Client or resource not found | Verify client ID |
| **409** | Conflict | Already in queue or session exists | Cancel existing request first |
| **429** | Too Many Requests | Rate limit exceeded | Slow down request rate |
| **500** | Internal Server Error | Server-side error | Retry with exponential backoff |
| **503** | Service Unavailable | Server overloaded | Retry later |

### Custom Application Codes

| Code | Name | Description |
|------|------|-------------|
| **1001** | Queue Full | Server queue at capacity |
| **1002** | Session Expired | Reconnection grace period expired |
| **1003** | Invalid Priority | Unsupported priority tier |
| **1004** | Heartbeat Timeout | No heartbeat received within 15 seconds |
| **1005** | WebRTC Negotiation Failed | SDP or ICE negotiation error |

### Error Message Examples

```rust
// 401 Unauthorized
{
    "type": "error",
    "code": 401,
    "message": "Invalid JWT token signature"
}

// 409 Conflict
{
    "type": "error",
    "code": 409,
    "message": "Client already in queue at position 3"
}

// 1002 Session Expired
{
    "type": "error",
    "code": 1002,
    "message": "Session expired. Grace period of 30 seconds exceeded."
}
```

---

## State Transitions

### Client State Machine

```
┌──────────────┐
│ Disconnected │
└──────┬───────┘
       │ connect()
       ▼
┌──────────────┐
│  Connecting  │
└──────┬───────┘
       │ WebSocket established
       ▼
┌──────────────┐
│Authenticating│
└──────┬───────┘
       │ Authenticate(JWT)
       ▼
       ├─────────────────┐
       │                 │
       ▼                 ▼
┌──────────────┐   ┌──────────────┐
│ AuthSuccess  │   │ AuthFailure  │
│  Connected   │   │ Disconnected │
└──────┬───────┘   └──────────────┘
       │
       │ join_queue()
       ▼
┌──────────────┐
│   In Queue   │◀──────────────┐
└──────┬───────┘               │
       │                       │ queue_update()
       │ StreamingReady        │
       ├───────────────────────┘
       ▼
┌──────────────┐
│   Starting   │
│   WebRTC     │
└──────┬───────┘
       │ ICE connected
       ▼
┌──────────────┐
│  Streaming   │
└──────┬───────┘
       │
       ├────── disconnect() ──────┐
       │                          │
       ▼                          ▼
┌──────────────┐          ┌──────────────┐
│Reconnecting  │          │ Disconnected │
│(30s grace)   │          └──────────────┘
└──────┬───────┘
       │
       ├── reconnect(token) ──▶ Connected
       │
       └── timeout ──────────▶ Disconnected
```

### Server State Per Client

```
┌──────────────┐
│ Not Connected│
└──────┬───────┘
       │ TCP connect
       ▼
┌──────────────┐
│  Connected   │
└──────┬───────┘
       │ Authenticate
       ▼
┌──────────────┐
│Authenticated │
└──────┬───────┘
       │ JoinQueue
       ▼
┌──────────────┐
│    Queued    │◀──────────┐
└──────┬───────┘           │
       │                   │ Position updates
       │ Slot available    │
       ├───────────────────┘
       ▼
┌──────────────┐
│   Promoted   │
│(WebRTC setup)│
└──────┬───────┘
       │ ICE connected
       ▼
┌──────────────┐
│  Streaming   │
└──────┬───────┘
       │
       ├────── heartbeat timeout ──┐
       │                           │
       ▼                           ▼
┌──────────────┐          ┌──────────────┐
│ Grace Period │          │  Terminated  │
│   (30s)      │          └──────────────┘
└──────┬───────┘
       │
       ├── reconnect ──▶ Authenticated
       │
       └── timeout ──▶ Terminated
```

---

## Message Sequence Examples

### Example 1: Successful Queue → Stream Flow

```
Time  Client                                Server
────  ──────────────────────────────────   ──────────────────────────────────
0.0s  TCP Connect                          Accept connection
0.1s  Authenticate(token)              ──▶
0.2s                                   ◀── AuthSuccess(client_id)
0.3s  JoinQueue(priority=High)         ──▶
0.4s                                   ◀── QueueJoined(pos=2, eta=60s)
2.4s                                   ◀── QueueUpdate(pos=2, eta=58s)
4.4s                                   ◀── QueueUpdate(pos=1, eta=30s)
6.4s                                   ◀── StreamingReady(session_id)
6.5s  createOffer()
6.6s  Offer(SDP)                       ──▶
6.7s                                   ◀── Answer(SDP)
6.8s  IceCandidate                     ──▶
6.8s                                   ◀── IceCandidate
6.9s  [ICE negotiation...]
7.0s  ════════════════════════════════════ Media Stream ════▶
```

### Example 2: Disconnection → Reconnection

```
Time  Client                                Server
────  ──────────────────────────────────   ──────────────────────────────────
0.0s  ════════════════════════════════════ Streaming ════▶
10.0s [Network interruption]
10.0s                                       [Heartbeat timeout countdown]
25.0s                                       [Grace period: 15s remaining]
28.0s [Network restored]
28.1s Reconnect(session_token)         ──▶
28.2s                                   ◀── ReconnectSuccess
28.3s ════════════════════════════════════ Stream resumed ════▶
```

### Example 3: Queue Cancellation

```
Time  Client                                Server
────  ──────────────────────────────────   ──────────────────────────────────
0.0s  JoinQueue(priority=Normal)       ──▶
0.1s                                   ◀── QueueJoined(pos=8, eta=240s)
2.1s                                   ◀── QueueUpdate(pos=7, eta=210s)
5.0s  CancelQueue                      ──▶
5.1s                                   ◀── QueueCancelled
```

---

## Protocol Versioning

**Current Version**: `v1`

Future versions may include:
- Protocol version negotiation during handshake
- Backward compatibility layers
- Feature capability exchange

**Version Header** (future):
```rust
{
    "type": "authenticate",
    "version": "v1",
    "token": "..."
}
```

---

## Security Considerations

### 1. Authentication
- **JWT tokens** with HS256 or RS256 signing
- **Token expiration**: 1 hour recommended
- **Refresh mechanism**: Client responsible for token renewal

### 2. Encryption
- **WSS (WebSocket Secure)**: Mandatory in production
- **SRTP (Secure RTP)**: Mandatory for media
- **TLS 1.3**: Required

### 3. Rate Limiting
- **Connection rate**: 10 connections/minute per IP
- **Message rate**: 100 messages/minute per client
- **Queue join rate**: 1 join/minute per client

### 4. Input Validation
- **Message size**: Max 64 KB per WebSocket message
- **SDP size**: Max 16 KB
- **String length**: Max 1024 characters per field

---

## Implementation Checklist

### Server Implementation
- [ ] WebSocket listener with TLS support
- [ ] MessagePack deserialization
- [ ] JWT token validation
- [ ] Queue management (enqueue, dequeue, position updates)
- [ ] WebRTC peer connection setup
- [ ] SDP/ICE signaling handling
- [ ] Heartbeat monitoring
- [ ] Grace period tracking for reconnection
- [ ] Error handling and error code mapping

### Client Implementation
- [ ] WebSocket connection with auto-reconnect
- [ ] MessagePack serialization
- [ ] JWT token management
- [ ] Queue status UI
- [ ] WebRTC peer connection
- [ ] Media track rendering (video/audio)
- [ ] Heartbeat sender (10s interval)
- [ ] Reconnection logic with session token
- [ ] Error handling and user feedback

---

## References

- **WebSocket Protocol**: [RFC 6455](https://datatracker.ietf.org/doc/html/rfc6455)
- **WebRTC**: [W3C WebRTC Specification](https://www.w3.org/TR/webrtc/)
- **MessagePack**: [https://msgpack.org/](https://msgpack.org/)
- **RTP**: [RFC 3550](https://datatracker.ietf.org/doc/html/rfc3550)
- **SDP**: [RFC 8866](https://datatracker.ietf.org/doc/html/rfc8866)
- **JWT**: [RFC 7519](https://datatracker.ietf.org/doc/html/rfc7519)

---

## Appendix: Complete Message Catalog

### Client → Server
1. `Authenticate { token: String }`
2. `JoinQueue { priority: PriorityTier }`
3. `CancelQueue`
4. `Heartbeat { timestamp: u64 }`
5. `Reconnect { session_token: String }`
6. `Offer { sdp: String }`
7. `IceCandidate { candidate: String, sdp_mid: String, sdp_mline_index: u16 }`

### Server → Client
1. `AuthSuccess { client_id: String }`
2. `AuthFailure { reason: String }`
3. `QueueJoined { position: usize, eta_seconds: u64 }`
4. `QueueUpdate { position: usize, eta_seconds: u64 }`
5. `QueueCancelled`
6. `StreamingReady { session_id: String }`
7. `Answer { sdp: String }`
8. `IceCandidate { candidate: String, sdp_mid: String, sdp_mline_index: u16 }`
9. `ReconnectSuccess`
10. `ReconnectFailure { reason: String }`
11. `Error { code: u32, message: String }`
