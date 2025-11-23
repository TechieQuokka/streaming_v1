use jsonwebtoken::{decode, encode, Algorithm, DecodingKey, EncodingKey, Header, Validation};
use serde::{Deserialize, Serialize};
use crate::types::{error::AuthError, client::PriorityTier};

/// JWT Claims structure
#[derive(Debug, Serialize, Deserialize)]
pub struct Claims {
    /// Subject (client ID)
    pub sub: String,

    /// Priority tier (0-3)
    pub priority: u8,

    /// Expiration time (Unix timestamp)
    pub exp: usize,

    /// Issued at (Unix timestamp)
    pub iat: usize,
}

/// Create a JWT token for a client
pub fn create_token(
    client_id: &str,
    priority: PriorityTier,
    secret: &str,
    expiration_hours: i64,
) -> Result<String, AuthError> {
    let now = chrono::Utc::now();
    let iat = now.timestamp() as usize;
    let exp = (now + chrono::Duration::hours(expiration_hours)).timestamp() as usize;

    let claims = Claims {
        sub: client_id.to_string(),
        priority: priority as u8,
        exp,
        iat,
    };

    let header = Header::new(Algorithm::HS256);
    let key = EncodingKey::from_secret(secret.as_bytes());

    encode(&header, &claims, &key)
        .map_err(|e| AuthError::TokenCreationFailed(e.to_string()))
}

/// Verify and decode a JWT token
pub fn verify_token(token: &str, secret: &str) -> Result<Claims, AuthError> {
    let key = DecodingKey::from_secret(secret.as_bytes());
    let validation = Validation::new(Algorithm::HS256);

    decode::<Claims>(token, &key, &validation)
        .map(|data| data.claims)
        .map_err(|e| AuthError::InvalidToken(e.to_string()))
}

/// Extract priority tier from claims
pub fn claims_to_priority(claims: &Claims) -> Result<PriorityTier, AuthError> {
    match claims.priority {
        3 => Ok(PriorityTier::VIP),
        2 => Ok(PriorityTier::High),
        1 => Ok(PriorityTier::Normal),
        0 => Ok(PriorityTier::Low),
        _ => Err(AuthError::InvalidPriority(claims.priority)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_create_and_verify_token() {
        let secret = "test_secret";
        let client_id = "test_client";
        let priority = PriorityTier::High;

        let token = create_token(client_id, priority, secret, 1).unwrap();
        let claims = verify_token(&token, secret).unwrap();

        assert_eq!(claims.sub, client_id);
        assert_eq!(claims.priority, 2);
    }

    #[test]
    fn test_invalid_secret() {
        let secret = "test_secret";
        let token = create_token("client", PriorityTier::Normal, secret, 1).unwrap();

        let result = verify_token(&token, "wrong_secret");
        assert!(result.is_err());
    }

    #[test]
    fn test_priority_conversion() {
        let claims = Claims {
            sub: "test".to_string(),
            priority: 2,
            exp: 9999999999,
            iat: 1234567890,
        };

        let priority = claims_to_priority(&claims).unwrap();
        assert_eq!(priority, PriorityTier::High);
    }
}
