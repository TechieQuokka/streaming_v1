# API Reference - Phase 1

## Quick Reference Guide

This document provides a quick reference for all public APIs implemented in Phase 1.

## Core Types

### ClientHandle

Represents a connected client with communication channel and priority.

```rust
use streaming_v1::types::{ClientHandle, ClientId, PriorityTier};
use tokio::sync::mpsc;
use uuid::Uuid;

// Create a client handle
let (tx, rx) = mpsc::channel(32);
let client = ClientHandle::new(
    Uuid::new_v4(),
    PriorityTier::High,
    tx
);

// Update heartbeat
client.update_heartbeat().await;

// Check connection status
if client.is_connected() {
    // Send message
    client.send(ServerMessage::QueueUpdate {
        position: 1,
        eta_seconds: 30,
    }).await?;
}
```

### PriorityTier

Priority levels for queue management.

```rust
use streaming_v1::types::PriorityTier;

// Available tiers (highest to lowest)
PriorityTier::VIP      // Base score: 1000.0
PriorityTier::High     // Base score: 500.0
PriorityTier::Normal   // Base score: 100.0
PriorityTier::Low      // Base score: 10.0

// Get base score
let score = PriorityTier::High.base_score(); // 500.0

// Parse from u8
let tier = PriorityTier::from_u8(2); // Some(PriorityTier::High)
```

### QueuedClient

A client waiting in the priority queue.

```rust
use streaming_v1::types::QueuedClient;

// Create queued client (usually done by QueueManager)
let queued = QueuedClient::new(client_id, priority_tier, sender);

// Calculate priority score
let score = QueuedClient::calculate_score(
    priority_tier,
    queued_at,
    Instant::now()
);

// Update score
queued.update_score(Instant::now());
```

## Queue Manager

### Creating and Starting

```rust
use streaming_v1::server::QueueManager;
use tokio::sync::broadcast;
use std::sync::Arc;

// Create event bus
let (event_tx, event_rx) = broadcast::channel(1024);

// Create queue manager
let queue_manager = Arc::new(QueueManager::new(event_tx));

// Or with custom config
let config = QueueConfig {
    max_queue_size: 200,
    position_update_interval: Duration::from_secs(1),
    default_avg_duration: Duration::from_secs(600),
    max_slots: 5,
};
let queue_manager = Arc::new(QueueManager::with_config(config, event_tx));

// Start background task
let qm = Arc::clone(&queue_manager);
tokio::spawn(async move {
    qm.start_position_broadcast().await;
});
```

### Queue Operations

```rust
// Enqueue a client
let position = queue_manager.enqueue(client).await?;
println!("Position: {}, ETA: {}s", position.position, position.eta_seconds());

// Dequeue highest priority client
if let Some(client) = queue_manager.dequeue().await {
    println!("Promoted client: {}", client.id);
}

// Cancel a queue request
queue_manager.cancel(client_id).await?;

// Get current position
let position = queue_manager.get_position(client_id).await?;

// Update average session duration
queue_manager.update_avg_duration(Duration::from_secs(450)).await;

// Get queue size
let size = queue_manager.size();
let is_empty = queue_manager.is_empty();
```

### Queue Events

Subscribe to queue events for monitoring:

```rust
use streaming_v1::types::QueueEvent;

let mut event_rx = event_tx.subscribe();

tokio::spawn(async move {
    while let Ok(event) = event_rx.recv().await {
        match event {
            QueueEvent::ClientQueued { id, position } => {
                println!("Client {} queued at position {}", id, position);
            }
            QueueEvent::PositionUpdate { id, position, eta_seconds } => {
                println!("Client {} now at position {}, ETA: {}s", id, position, eta_seconds);
            }
            QueueEvent::ClientPromoted { id } => {
                println!("Client {} promoted to streaming", id);
            }
            QueueEvent::ClientCancelled { id } => {
                println!("Client {} cancelled queue", id);
            }
            QueueEvent::ClientRemoved { id, reason } => {
                println!("Client {} removed: {}", id, reason);
            }
        }
    }
});
```

## Heartbeat Monitor

### Creating and Starting

```rust
use streaming_v1::server::{HeartbeatMonitor, HeartbeatCallback};
use std::sync::Arc;

// Create monitor
let monitor = Arc::new(HeartbeatMonitor::new());

// Or with custom config
let config = HeartbeatConfig {
    timeout: Duration::from_secs(20),
    check_interval: Duration::from_secs(10),
};
let monitor = Arc::new(HeartbeatMonitor::with_config(config));

// With callback
struct MyCallback;

#[async_trait::async_trait]
impl HeartbeatCallback for MyCallback {
    async fn on_timeout(&self, client_id: ClientId) {
        println!("Client {} timed out", client_id);
    }

    async fn on_recovery(&self, client_id: ClientId) {
        println!("Client {} recovered", client_id);
    }
}

let monitor = Arc::new(
    HeartbeatMonitor::new()
        .set_callback(MyCallback)
);

// Start background task
let hm = Arc::clone(&monitor);
tokio::spawn(async move {
    hm.start().await;
});
```

### Heartbeat Operations

```rust
// Register client
monitor.register(client_id);

// Record heartbeat
monitor.record_heartbeat(client_id).await;

// Unregister client
monitor.unregister(client_id);

// Check if registered
if monitor.is_registered(client_id) {
    // Check for timeout
    if monitor.is_timed_out(client_id) {
        println!("Client has timed out");
    }
}

// Get last heartbeat time
if let Some(timestamp) = monitor.last_heartbeat(client_id) {
    println!("Last heartbeat: {:?} ago", timestamp.elapsed());
}

// Manual timeout check
monitor.check_client(client_id)?;

// Get client count
let count = monitor.client_count();
```

## Protocol Messages

### Client → Server Messages

```rust
use streaming_v1::protocol::ControlMessage;

// Authenticate
let msg = ControlMessage::Authenticate {
    token: "eyJhbGc...".to_string(),
};

// Join queue
let msg = ControlMessage::JoinQueue {
    priority: PriorityTier::High,
};

// Cancel queue
let msg = ControlMessage::CancelQueue;

// Heartbeat
let msg = ControlMessage::Heartbeat {
    timestamp: 1704067200000,
};

// Reconnect
let msg = ControlMessage::Reconnect {
    session_token: "550e8400-e29b-41d4-a716-446655440000".to_string(),
};

// WebRTC Offer
let msg = ControlMessage::Offer {
    sdp: "v=0\r\no=- ...".to_string(),
};

// ICE Candidate
let msg = ControlMessage::IceCandidate {
    candidate: "candidate:1 1 UDP ...".to_string(),
    sdp_mid: "0".to_string(),
    sdp_mline_index: 0,
};
```

### Server → Client Messages

```rust
use streaming_v1::protocol::{ServerMessage, ErrorCode};

// Auth success
let msg = ServerMessage::AuthSuccess {
    client_id: "550e8400-...".to_string(),
};

// Auth failure
let msg = ServerMessage::auth_failure("Invalid token signature");

// Queue joined
let msg = ServerMessage::QueueJoined {
    position: 5,
    eta_seconds: 150,
};

// Queue update
let msg = ServerMessage::QueueUpdate {
    position: 3,
    eta_seconds: 90,
};

// Queue cancelled
let msg = ServerMessage::QueueCancelled;

// Streaming ready
let msg = ServerMessage::StreamingReady {
    session_id: "750e8400-...".to_string(),
};

// WebRTC Answer
let msg = ServerMessage::Answer {
    sdp: "v=0\r\no=- ...".to_string(),
};

// Error
let msg = ServerMessage::error(
    ErrorCode::QueueFull,
    "Queue at capacity"
);
```

### Serialization

```rust
use rmp_serde;

// Encode message (to send via WebSocket)
let msg = ServerMessage::QueueUpdate {
    position: 3,
    eta_seconds: 90,
};
let bytes = rmp_serde::to_vec(&msg)?;

// Decode message (received from WebSocket)
let msg: ControlMessage = rmp_serde::from_slice(&bytes)?;
```

## Error Handling

### Error Types

```rust
use streaming_v1::types::{ServerError, QueueError, SessionError};

// Queue errors
QueueError::ClientNotFound(client_id)
QueueError::QueueFull(max_size)
QueueError::AlreadyInQueue(client_id)

// Session errors
SessionError::NoSlotsAvailable(max_slots)
SessionError::SessionNotFound(session_id)
SessionError::GracePeriodExpired(session_id)

// Connection errors
ConnectionError::HeartbeatTimeout(client_id)
ConnectionError::NotConnected(client_id)
```

### Using Results

```rust
use streaming_v1::types::Result;

async fn process_client(client: ClientHandle) -> Result<()> {
    // Enqueue client
    let position = queue_manager.enqueue(client).await?;

    // Register for heartbeat monitoring
    heartbeat_monitor.register(client.id);

    Ok(())
}

// Handle errors
match process_client(client).await {
    Ok(()) => println!("Success"),
    Err(e) => eprintln!("Error: {}", e),
}
```

## Session Types (Prepared for Phase 2)

### StreamingSession

```rust
use streaming_v1::types::StreamingSession;
use webrtc::peer_connection::RTCPeerConnection;

// Create session (Phase 2)
let session = StreamingSession::new(client_id, peer_connection);

// Get duration
let duration = session.duration();

// Cancel session
session.cancel();

// Check if cancelled
if session.is_cancelled() {
    // Clean up
}

// Get metrics
let metrics = session.metrics();
println!("Bytes sent: {}", metrics.bytes_sent);
println!("Packet loss: {:.2}%", metrics.packet_loss_rate() * 100.0);
println!("Bitrate: {:.2} kbps", metrics.average_bitrate_kbps());
```

### GraceSession

```rust
use streaming_v1::types::GraceSession;

// Create grace session (Phase 2)
let grace = GraceSession::new(streaming_session);

// Check if expired
if grace.is_expired(Duration::from_secs(30)) {
    // Cleanup
}

// Get remaining time
let remaining = grace.remaining_time(Duration::from_secs(30));
println!("{}s remaining to reconnect", remaining.as_secs());
```

## Error Codes

### Standard HTTP Codes

```rust
ErrorCode::BadRequest          // 400
ErrorCode::Unauthorized        // 401
ErrorCode::Forbidden           // 403
ErrorCode::NotFound            // 404
ErrorCode::Conflict            // 409
ErrorCode::TooManyRequests     // 429
ErrorCode::InternalServerError // 500
ErrorCode::ServiceUnavailable  // 503
```

### Application Codes

```rust
ErrorCode::QueueFull                  // 1001
ErrorCode::SessionExpired             // 1002
ErrorCode::InvalidPriority            // 1003
ErrorCode::HeartbeatTimeout           // 1004
ErrorCode::WebRTCNegotiationFailed    // 1005
```

### Error Code Utilities

```rust
use streaming_v1::protocol::ErrorCode;

let code = ErrorCode::QueueFull;

// Get description
println!("{}", code.description()); // "Queue Full"

// Check error type
if code.is_client_error() {
    println!("Client should fix this");
}

if code.is_server_error() {
    println!("Server issue");
}
```

## Configuration Structures

### QueueConfig

```rust
use streaming_v1::server::QueueConfig;
use std::time::Duration;

let config = QueueConfig {
    max_queue_size: 100,
    position_update_interval: Duration::from_secs(2),
    default_avg_duration: Duration::from_secs(300),
    max_slots: 3,
};

// Or use defaults
let config = QueueConfig::default();
```

### HeartbeatConfig

```rust
use streaming_v1::server::HeartbeatConfig;

let config = HeartbeatConfig {
    timeout: Duration::from_secs(15),
    check_interval: Duration::from_secs(7),
};

// Or use defaults
let config = HeartbeatConfig::default();
```

## Complete Example

```rust
use streaming_v1::{
    QueueManager, HeartbeatMonitor,
    ClientHandle, PriorityTier,
    QueueEvent, ServerMessage,
};
use tokio::sync::{mpsc, broadcast};
use std::sync::Arc;
use uuid::Uuid;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Initialize tracing
    tracing_subscriber::fmt().init();

    // Create event bus
    let (event_tx, mut event_rx) = broadcast::channel(1024);

    // Create components
    let queue_manager = Arc::new(QueueManager::new(event_tx.clone()));
    let heartbeat_monitor = Arc::new(HeartbeatMonitor::new());

    // Start background tasks
    let qm = Arc::clone(&queue_manager);
    tokio::spawn(async move {
        qm.start_position_broadcast().await;
    });

    let hm = Arc::clone(&heartbeat_monitor);
    tokio::spawn(async move {
        hm.start().await;
    });

    // Event monitoring
    tokio::spawn(async move {
        while let Ok(event) = event_rx.recv().await {
            println!("Event: {:?}", event);
        }
    });

    // Simulate client
    let (tx, _rx) = mpsc::channel(32);
    let client = ClientHandle::new(
        Uuid::new_v4(),
        PriorityTier::High,
        tx
    );

    // Enqueue client
    let position = queue_manager.enqueue(client.clone()).await?;
    println!("Queued at position {}", position.position);

    // Register for heartbeat
    heartbeat_monitor.register(client.id);

    // Simulate heartbeat
    heartbeat_monitor.record_heartbeat(client.id).await;

    // Wait a bit
    tokio::time::sleep(tokio::time::Duration::from_secs(5)).await;

    Ok(())
}
```

## Thread Safety

All components are thread-safe and can be shared across tasks using `Arc`:

```rust
use std::sync::Arc;

let queue_manager = Arc::new(QueueManager::new(event_tx));
let heartbeat_monitor = Arc::new(HeartbeatMonitor::new());

// Clone and move into tasks
let qm1 = Arc::clone(&queue_manager);
let qm2 = Arc::clone(&queue_manager);

tokio::spawn(async move {
    qm1.enqueue(client1).await.unwrap();
});

tokio::spawn(async move {
    qm2.dequeue().await;
});
```

## Best Practices

1. **Always use bounded channels** for client communication (size: 32 is recommended)
2. **Register heartbeat monitoring** as soon as client connects
3. **Subscribe to event bus** for monitoring and metrics
4. **Use `Arc` for sharing** components across tasks
5. **Handle errors properly** - don't unwrap in production
6. **Unregister clients** from heartbeat monitor when disconnecting
7. **Update average duration** after each session ends
8. **Use tracing** for logging, not println

## Performance Tips

1. Queue position queries are O(n) - cache results when possible
2. DashMap operations are lock-free - safe to call frequently
3. Heartbeat recording is very fast (<5μs) - no throttling needed
4. Event bus sends are non-blocking - safe in hot paths
5. Use `MissedTickBehavior::Skip` for interval tasks to prevent catchup storms
