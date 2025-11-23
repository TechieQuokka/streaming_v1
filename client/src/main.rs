//! Streaming Client CLI
//!
//! Interactive command-line client for the streaming service

use anyhow::Result;
use streaming_v1_client::{StreamingClient, types::PriorityTier};
use tracing_subscriber;

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize logging
    tracing_subscriber::fmt()
        .with_env_filter(
            std::env::var("RUST_LOG")
                .unwrap_or_else(|_| "streaming_v1_client=info,webrtc=warn".to_string())
        )
        .init();

    println!("Streaming Client v1.0");
    println!("====================\n");

    // Load configuration from environment
    let server_url = std::env::var("SERVER_URL")
        .unwrap_or_else(|_| "ws://localhost:8080/ws".to_string());

    let jwt_token = std::env::var("JWT_TOKEN")
        .expect("JWT_TOKEN environment variable is required");

    println!("Server: {}", server_url);
    println!("Connecting...\n");

    // Create client
    let mut client = StreamingClient::builder()
        .server_url(&server_url)
        .jwt_token(&jwt_token)
        .build()?;

    // Connect
    client.connect().await?;
    println!("✓ Connected and authenticated\n");

    // Interactive menu
    loop {
        println!("\nOptions:");
        println!("1. Join Queue (VIP)");
        println!("2. Join Queue (High)");
        println!("3. Join Queue (Normal)");
        println!("4. Join Queue (Low)");
        println!("5. Cancel Queue");
        println!("6. Disconnect");
        println!("7. Exit");
        print!("\nChoice: ");

        let mut input = String::new();
        std::io::stdin().read_line(&mut input)?;

        match input.trim() {
            "1" => {
                client.join_queue(PriorityTier::VIP).await?;
            }
            "2" => {
                client.join_queue(PriorityTier::High).await?;
            }
            "3" => {
                client.join_queue(PriorityTier::Normal).await?;
            }
            "4" => {
                client.join_queue(PriorityTier::Low).await?;
            }
            "5" => {
                client.cancel_queue().await?;
            }
            "6" => {
                client.disconnect().await?;
            }
            "7" => {
                client.disconnect().await?;
                break;
            }
            _ => {
                println!("Invalid choice");
            }
        }
    }

    println!("\nGoodbye!");
    Ok(())
}
