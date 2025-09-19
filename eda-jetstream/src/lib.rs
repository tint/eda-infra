//! # EDA JetStream Extension
//!
//! This crate provides NATS JetStream integration for the EDA infrastructure,
//! implementing event publishing and consuming using JetStream's pull-based model.
//!
//! ## Features
//!
//! - **Pull-based Consumers**: Efficient pull consumers with batch processing
//! - **Durable Consumers**: Consumer groups with offset management
//! - **Stream Management**: Automatic stream creation and configuration
//! - **Message Acknowledgment**: Manual and automatic acknowledgment modes
//! - **Health Monitoring**: Connection and stream health checks
//! - **At-least-once Delivery**: Guaranteed message delivery semantics
//!
//! ## Example
//!
//! ```rust,no_run
//! use eda_jetstream::prelude::*;
//! use serde::{Deserialize, Serialize};
//! use futures::StreamExt;
//! use uuid;
//!
//! #[derive(Debug, Clone, Serialize, Deserialize)]
//! struct MyEvent {
//!     id: u64,
//!     name: String,
//! }
//!
//! impl DomainEvent for MyEvent {
//!     fn event_type(&self) -> &'static str {
//!         "MyEvent"
//!     }
//!     fn event_version(&self) -> u32 {
//!         1
//!     }
//!     fn aggregate_id(&self) -> uuid::Uuid {
//!         uuid::Uuid::new_v4()
//!     }
//! }
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     // Configure NATS JetStream connection
//!     let config = JetStreamConfig::new("nats://localhost:4222")
//!         .with_stream("events")
//!         .with_subject("events.*")
//!         .with_consumer("event-processor");
//!
//!     // Create publisher
//!     let publisher = JetStreamEventPublisher::new(config.clone()).await?;
//!
//!     // Publish event
//!     let event = MyEvent { id: 1, name: "test".to_string() };
//!     publisher.publish(&event).await?;
//!
//!     // Create pull consumer
//!     let subscriber = JetStreamEventSubscriber::new(config).await?;
//!     let mut stream = subscriber.pull_subscribe().await?;
//!
//!     // Process messages
//!     while let Some(message) = stream.next().await {
//!         match message {
//!             Ok(event_message) => {
//!                 println!("Received: {:?}", event_message);
//!                 event_message.ack().await?;
//!             }
//!             Err(e) => eprintln!("Error: {}", e),
//!         }
//!     }
//!
//!     Ok(())
//! }
//! ```

pub mod config;
pub mod error;
pub mod health;
pub mod publisher;
pub mod subscriber;

// Re-export commonly used types
pub use config::*;
pub use error::*;
pub use health::*;
pub use publisher::*;
pub use subscriber::*;

/// Prelude module for convenient imports
pub mod prelude {
    pub use crate::config::*;
    pub use crate::error::*;
    pub use crate::health::JetStreamHealthMonitor;
    pub use crate::publisher::*;
    pub use crate::subscriber::*;
    pub use eda_core::prelude::{
        EventMetadata, InfrastructureError, InfrastructureResult, SerializedEvent,
    };
    pub use eda_core::traits::*;
}
