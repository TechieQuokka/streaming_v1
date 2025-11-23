//! Client types and structures

pub mod config;
pub mod error;
pub mod events;
pub mod state;

// Re-export commonly used types
pub use config::ClientConfig;
pub use error::{ClientError, ConnectionError, MediaError, AuthError};
pub use events::ClientEvent;
pub use state::{ClientState, ConnectionState};

// Import PriorityTier from server types (shared)
use serde::{Deserialize, Serialize};

/// Priority tier for queue management (copied from server)
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PriorityTier {
    VIP = 3,
    High = 2,
    Normal = 1,
    Low = 0,
}

impl Default for PriorityTier {
    fn default() -> Self {
        PriorityTier::Normal
    }
}
