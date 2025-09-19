//! 核心错误类型定义

use thiserror::Error;
use uuid::Uuid;

/// 基础设施的主要错误类型
#[derive(Error, Debug)]
pub enum InfrastructureError {
    #[error("Event store error: {0}")]
    EventStore(#[from] EventStoreError),

    #[error("Event bus error: {0}")]
    EventBus(#[from] EventBusError),

    #[error("Command processing error: {0}")]
    Command(#[from] CommandError),

    #[error("Projection error: {0}")]
    Projection(#[from] ProjectionError),

    #[error("Saga error: {0}")]
    Saga(#[from] SagaError),

    #[error("Serialization error: {0}")]
    Serialization(#[from] SerializationError),

    #[error("Configuration error: {0}")]
    Configuration(String),

    #[error("Internal error: {0}")]
    Internal(String),
}

/// 事件存储相关错误
#[derive(Error, Debug)]
pub enum EventStoreError {
    #[error("Stream not found: aggregate_id={aggregate_id}")]
    StreamNotFound { aggregate_id: Uuid },

    #[error(
        "Concurrency conflict: expected_version={expected_version}, actual_version={actual_version}"
    )]
    ConcurrencyConflict {
        expected_version: u64,
        actual_version: u64,
    },

    #[error("Invalid event data: {message}")]
    InvalidEventData { message: String },

    #[error("Connection error: {message}")]
    Connection { message: String },
}

/// 事件总线相关错误
#[derive(Error, Debug)]
pub enum EventBusError {
    #[error("Publication failed: {message}")]
    PublicationFailed { message: String },

    #[error("Subscription failed: {message}")]
    SubscriptionFailed { message: String },
}

/// 命令处理相关错误
#[derive(Error, Debug)]
pub enum CommandError {
    #[error("Command validation failed: {message}")]
    ValidationFailed { message: String },

    #[error("Command handler not found: {command_type}")]
    HandlerNotFound { command_type: String },
}

/// 投影相关错误
#[derive(Error, Debug)]
pub enum ProjectionError {
    #[error("Projection not found: {projection_name}")]
    ProjectionNotFound { projection_name: String },

    #[error("Event processing failed: {message}")]
    EventProcessingFailed { message: String },
}

/// Saga 相关错误
#[derive(Error, Debug)]
pub enum SagaError {
    #[error("Saga not found: saga_id={saga_id}")]
    SagaNotFound { saga_id: Uuid },

    #[error("Step execution failed: {message}")]
    StepExecutionFailed { message: String },
}

/// 序列化相关错误
#[derive(Error, Debug)]
pub enum SerializationError {
    #[error("JSON serialization error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("Unknown event type: {event_type}")]
    UnknownEventType { event_type: String },
}

/// 结果类型别名
pub type InfrastructureResult<T> = Result<T, InfrastructureError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_error_conversion() {
        let event_store_error = EventStoreError::StreamNotFound {
            aggregate_id: Uuid::new_v4(),
        };

        let _infra_error = InfrastructureError::from(event_store_error);
        // 测试错误转换正常工作
    }
}
