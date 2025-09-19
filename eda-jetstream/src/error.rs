//! Error types and handling for NATS JetStream operations
//!
//! This module provides comprehensive error handling for JetStream operations,
//! including connection errors, stream errors, consumer errors, and message errors.

use std::time::Duration;
use thiserror::Error;

/// Main error type for JetStream operations
#[derive(Error, Debug)]
pub enum JetStreamError {
    /// Connection-related errors
    #[error("Connection error: {message}")]
    Connection {
        message: String,
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },

    /// Authentication errors
    #[error("Authentication failed: {message}")]
    Authentication { message: String },

    /// Stream-related errors
    #[error("Stream error: {message}")]
    Stream {
        message: String,
        stream_name: Option<String>,
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },

    /// Consumer-related errors
    #[error("Consumer error: {message}")]
    Consumer {
        message: String,
        consumer_name: Option<String>,
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },

    /// Message publishing errors
    #[error("Publish error: {message}")]
    Publish {
        message: String,
        subject: Option<String>,
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },

    /// Message consumption errors
    #[error("Consume error: {message}")]
    Consume {
        message: String,
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },

    /// Acknowledgment errors
    #[error("Acknowledgment error: {message}")]
    Acknowledgment {
        message: String,
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },

    /// Serialization/deserialization errors
    #[error("Serialization error: {message}")]
    Serialization {
        message: String,
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },

    /// Configuration errors
    #[error("Configuration error: {message}")]
    Configuration { message: String },

    /// Timeout errors
    #[error("Timeout error: operation timed out after {duration:?}")]
    Timeout {
        duration: Duration,
        operation: String,
    },

    /// Health check errors
    #[error("Health check failed: {message}")]
    HealthCheck { message: String, component: String },

    /// Generic operational errors
    #[error("Operation failed: {message}")]
    Operation {
        message: String,
        operation: String,
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },
}

/// Result type alias for JetStream operations
pub type JetStreamResult<T> = Result<T, JetStreamError>;

impl JetStreamError {
    /// Create a connection error
    pub fn connection<S: Into<String>>(message: S) -> Self {
        Self::Connection {
            message: message.into(),
            source: None,
        }
    }

    /// Create a connection error with source
    pub fn connection_with_source<
        S: Into<String>,
        E: Into<Box<dyn std::error::Error + Send + Sync>>,
    >(
        message: S,
        source: E,
    ) -> Self {
        Self::Connection {
            message: message.into(),
            source: Some(source.into()),
        }
    }

    /// Create an authentication error
    pub fn authentication<S: Into<String>>(message: S) -> Self {
        Self::Authentication {
            message: message.into(),
        }
    }

    /// Create a stream error
    pub fn stream<S: Into<String>>(message: S) -> Self {
        Self::Stream {
            message: message.into(),
            stream_name: None,
            source: None,
        }
    }

    /// Create a stream error with stream name
    pub fn stream_with_name<S: Into<String>, N: Into<String>>(message: S, stream_name: N) -> Self {
        Self::Stream {
            message: message.into(),
            stream_name: Some(stream_name.into()),
            source: None,
        }
    }

    /// Create a consumer error
    pub fn consumer<S: Into<String>>(message: S) -> Self {
        Self::Consumer {
            message: message.into(),
            consumer_name: None,
            source: None,
        }
    }

    /// Create a consumer error with consumer name
    pub fn consumer_with_name<S: Into<String>, N: Into<String>>(
        message: S,
        consumer_name: N,
    ) -> Self {
        Self::Consumer {
            message: message.into(),
            consumer_name: Some(consumer_name.into()),
            source: None,
        }
    }

    /// Create a publish error
    pub fn publish<S: Into<String>>(message: S) -> Self {
        Self::Publish {
            message: message.into(),
            subject: None,
            source: None,
        }
    }

    /// Create a publish error with subject
    pub fn publish_with_subject<S: Into<String>, U: Into<String>>(message: S, subject: U) -> Self {
        Self::Publish {
            message: message.into(),
            subject: Some(subject.into()),
            source: None,
        }
    }

    /// Create a consume error
    pub fn consume<S: Into<String>>(message: S) -> Self {
        Self::Consume {
            message: message.into(),
            source: None,
        }
    }

    /// Create an acknowledgment error
    pub fn acknowledgment<S: Into<String>>(message: S) -> Self {
        Self::Acknowledgment {
            message: message.into(),
            source: None,
        }
    }

    /// Create a serialization error
    pub fn serialization<S: Into<String>>(message: S) -> Self {
        Self::Serialization {
            message: message.into(),
            source: None,
        }
    }

    /// Create a configuration error
    pub fn configuration<S: Into<String>>(message: S) -> Self {
        Self::Configuration {
            message: message.into(),
        }
    }

    /// Create a timeout error
    pub fn timeout<S: Into<String>>(duration: Duration, operation: S) -> Self {
        Self::Timeout {
            duration,
            operation: operation.into(),
        }
    }

    /// Create a health check error
    pub fn health_check<S: Into<String>, C: Into<String>>(message: S, component: C) -> Self {
        Self::HealthCheck {
            message: message.into(),
            component: component.into(),
        }
    }

    /// Create an operation error
    pub fn operation<S: Into<String>, O: Into<String>>(message: S, operation: O) -> Self {
        Self::Operation {
            message: message.into(),
            operation: operation.into(),
            source: None,
        }
    }

    /// Check if this error is retryable
    pub fn is_retryable(&self) -> bool {
        match self {
            // Connection issues are often transient
            JetStreamError::Connection { .. } => true,

            // Some stream errors might be retryable
            JetStreamError::Stream { message, .. } => {
                message.contains("timeout")
                    || message.contains("unavailable")
                    || message.contains("connection")
            }

            // Consumer errors might be retryable depending on the cause
            JetStreamError::Consumer { message, .. } => {
                message.contains("timeout") || message.contains("unavailable")
            }

            // Publish errors might be retryable
            JetStreamError::Publish { message, .. } => {
                message.contains("timeout")
                    || message.contains("unavailable")
                    || message.contains("connection")
            }

            // Consume errors might be retryable
            JetStreamError::Consume { message, .. } => {
                message.contains("timeout") || message.contains("unavailable")
            }

            // Timeout errors are always retryable
            JetStreamError::Timeout { .. } => true,

            // These errors are generally not retryable
            JetStreamError::Authentication { .. } => false,
            JetStreamError::Acknowledgment { .. } => false,
            JetStreamError::Serialization { .. } => false,
            JetStreamError::Configuration { .. } => false,
            JetStreamError::HealthCheck { .. } => false,
            JetStreamError::Operation { .. } => false,
        }
    }
}

// Implement conversions from common error types

impl From<async_nats::Error> for JetStreamError {
    fn from(err: async_nats::Error) -> Self {
        // In newer versions of async-nats, Error doesn't have a kind() method
        // We'll match on the error message or type instead
        let error_msg = err.to_string();

        if error_msg.contains("connection closed") || error_msg.contains("Connection closed") {
            JetStreamError::connection_with_source("Connection closed", err)
        } else if error_msg.contains("timeout") || error_msg.contains("Timeout") {
            JetStreamError::timeout(Duration::from_secs(30), "NATS operation")
        } else if error_msg.contains("I/O") || error_msg.contains("io") {
            JetStreamError::connection_with_source("IO error", err)
        } else {
            JetStreamError::operation("NATS error", "nats_operation")
        }
    }
}

impl From<async_nats::jetstream::Error> for JetStreamError {
    fn from(err: async_nats::jetstream::Error) -> Self {
        // Similar to above, newer async-nats versions may not have kind() method
        let error_msg = err.to_string();

        if error_msg.contains("invalid stream name") || error_msg.contains("Invalid stream name") {
            JetStreamError::stream(format!("Invalid stream name: {}", err))
        } else if error_msg.contains("invalid consumer name")
            || error_msg.contains("Invalid consumer name")
        {
            JetStreamError::consumer(format!("Invalid consumer name: {}", err))
        } else if error_msg.contains("stream not found") || error_msg.contains("Stream not found") {
            JetStreamError::stream(format!("Stream not found: {}", err))
        } else if error_msg.contains("consumer not found")
            || error_msg.contains("Consumer not found")
        {
            JetStreamError::consumer(format!("Consumer not found: {}", err))
        } else if error_msg.contains("timeout") || error_msg.contains("timed out") {
            JetStreamError::timeout(Duration::from_secs(30), "JetStream operation")
        } else {
            JetStreamError::operation(format!("JetStream error: {}", err), "jetstream_operation")
        }
    }
}

impl From<serde_json::Error> for JetStreamError {
    fn from(err: serde_json::Error) -> Self {
        JetStreamError::serialization_with_source("JSON serialization failed", err)
    }
}

impl From<std::io::Error> for JetStreamError {
    fn from(err: std::io::Error) -> Self {
        JetStreamError::connection_with_source("IO error", err)
    }
}

// Helper implementations for creating errors with sources
impl JetStreamError {
    pub fn serialization_with_source<
        S: Into<String>,
        E: Into<Box<dyn std::error::Error + Send + Sync>>,
    >(
        message: S,
        source: E,
    ) -> Self {
        Self::Serialization {
            message: message.into(),
            source: Some(source.into()),
        }
    }

    pub fn consume_with_source<
        S: Into<String>,
        E: Into<Box<dyn std::error::Error + Send + Sync>>,
    >(
        message: S,
        source: E,
    ) -> Self {
        Self::Consume {
            message: message.into(),
            source: Some(source.into()),
        }
    }

    pub fn acknowledgment_with_source<
        S: Into<String>,
        E: Into<Box<dyn std::error::Error + Send + Sync>>,
    >(
        message: S,
        source: E,
    ) -> Self {
        Self::Acknowledgment {
            message: message.into(),
            source: Some(source.into()),
        }
    }
}

/// Error context for retry operations
#[derive(Debug, Clone)]
pub struct RetryContext {
    /// Number of attempts made
    pub attempts: usize,

    /// Maximum number of attempts allowed
    pub max_attempts: usize,

    /// Delay between retries
    pub retry_delay: Duration,

    /// Last error encountered
    pub last_error: String,
}

impl RetryContext {
    /// Create a new retry context
    pub fn new(max_attempts: usize, retry_delay: Duration) -> Self {
        Self {
            attempts: 0,
            max_attempts,
            retry_delay,
            last_error: String::new(),
        }
    }

    /// Check if we should retry
    pub fn should_retry(&self) -> bool {
        self.attempts < self.max_attempts
    }

    /// Increment attempt count
    pub fn increment(&mut self) {
        self.attempts += 1;
    }

    /// Set the last error
    pub fn set_error<S: Into<String>>(&mut self, error: S) {
        self.last_error = error.into();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_error_creation() {
        let err = JetStreamError::connection("Connection failed");
        assert!(err.to_string().contains("Connection failed"));
    }

    #[test]
    fn test_error_retryability() {
        let timeout_err = JetStreamError::timeout(Duration::from_secs(5), "pull");
        assert!(timeout_err.is_retryable());

        let config_err = JetStreamError::configuration("Invalid config");
        assert!(!config_err.is_retryable());
    }

    #[test]
    fn test_retry_context() {
        let mut ctx = RetryContext::new(3, Duration::from_millis(100));
        assert!(ctx.should_retry());

        ctx.increment();
        ctx.increment();
        ctx.increment();
        assert!(!ctx.should_retry());
    }
}
