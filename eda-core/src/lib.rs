//! # EDA Core - 事件驱动架构核心库
//!
//! 这是事件驱动架构 (EDA) 基础设施的核心包，提供了所有必需的 trait 定义和内存实现。
//! 该库采用模块化设计，允许不同的基础设施组件（如 JetStream、Kafka、PostgreSQL）
//! 实现统一的接口，从而实现可插拔的架构。
//!
//! ## 核心设计理念
//!
//! ### 1. 抽象与实现分离 (Abstraction-Implementation Separation)
//!
//! **设计思考**: 为什么要分离抽象和实现？
//! - **技术中性**: 业务逻辑不应该绑定到特定的技术栈（如 Kafka、NATS 等）
//! - **测试便利性**: 可以使用内存实现进行快速单元测试
//! - **渐进式演进**: 可以从简单的内存实现开始，逐步迁移到生产级基础设施
//! - **多厂商支持**: 同一套业务代码可以在不同的基础设施上运行
//!
//! ### 2. 设计原则
//!
//! - **轻量级**: 最小依赖，快速编译，避免重型依赖污染业务代码
//! - **可扩展**: 清晰的 trait 边界，支持多种实现，面向接口编程
//! - **类型安全**: 完整的类型系统支持，编译期捕获错误
//! - **异步优先**: 完全异步的 API 设计，适应现代高并发场景
//!
//! ## 核心概念
//!
//! ### 事件溯源 (Event Sourcing)
//! 使用事件作为数据的唯一真相来源，通过重放事件来重建应用状态。
//!
//! ### CQRS (命令查询责任分离)
//! 将写操作 (命令) 和读操作 (查询) 分离，使用不同的模型处理。
//!
//! ### 领域驱动设计 (DDD)
//! 以领域模型为核心，使用聚合根管理一致性边界。
//!
//! ## 快速开始
//!
//! ```rust
//! use eda_core::prelude::*;
//! use eda_core::memory::InMemoryEventStore;
//! use eda_core::utils;
//! use serde_json::json;
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     // 创建内存事件存储
//!     let event_store = InMemoryEventStore::new();
//!
//!     // 创建测试事件
//!     let aggregate_id = Uuid::new_v4();
//!     let event = utils::create_test_event(
//!         "TestEvent",
//!         aggregate_id,
//!         1,
//!         json!({"data": "test"})
//!     );
//!
//!     // 存储事件
//!     let version = event_store
//!         .append_events(aggregate_id, None, vec![event])
//!         .await?;
//!
//!     println!("Events stored with version: {}", version);
//!     Ok(())
//! }
//! ```

pub mod error;
pub mod memory;
pub mod traits;

// Re-export core types for convenience
pub mod prelude {
    // Core traits
    pub use crate::traits::{
        AggregateRoot, Command, CommandBus, CommandHandler, DomainEvent, EventBus, EventStore,
        HealthCheck, HealthState, HealthStatus, Projection, ProjectionManager, SagaManager,
        Snapshot,
    };

    // Core data types
    pub use crate::traits::{
        CommandExecutionResult, EventEnvelope, EventMetadata, EventStream, ProjectionStatus,
        SagaContext, SagaState, SerializedEvent, StreamPosition,
    };

    // Memory implementations
    pub use crate::memory::{InMemoryCommandBus, InMemoryEventBus, InMemoryEventStore};

    // Error types
    pub use crate::error::{
        CommandError, EventBusError, EventStoreError, InfrastructureError, InfrastructureResult,
        ProjectionError, SagaError, SerializationError,
    };

    // External re-exports
    pub use anyhow::Result;
    pub use async_trait::async_trait;
    pub use chrono::{DateTime, Utc};
    pub use serde::{Deserialize, Serialize};
    pub use uuid::Uuid;
}

// Utility functions
pub mod utils {
    use crate::traits::{EventMetadata, SerializedEvent};
    use chrono::{DateTime, Utc};
    use serde_json::Value;
    use uuid::Uuid;

    /// 创建测试用的序列化事件
    pub fn create_test_event(
        event_type: &str,
        aggregate_id: Uuid,
        sequence_number: u64,
        data: Value,
    ) -> SerializedEvent {
        SerializedEvent {
            event_id: Uuid::new_v4(),
            event_type: event_type.to_string(),
            aggregate_id,
            sequence_number,
            timestamp: Utc::now(),
            event_version: 1,
            data,
            metadata: Some(EventMetadata::default()),
        }
    }

    /// 生成相关 ID
    pub fn generate_correlation_id() -> Uuid {
        Uuid::new_v4()
    }

    /// 计算事件流的统计信息
    pub fn calculate_stream_stats(events: &[SerializedEvent]) -> StreamStatistics {
        if events.is_empty() {
            return StreamStatistics::default();
        }

        let total_size: usize = events.iter().map(|e| e.data.to_string().len()).sum();

        let oldest = events.first().unwrap().timestamp;
        let newest = events.last().unwrap().timestamp;
        let duration = newest - oldest;

        StreamStatistics {
            total_events: events.len(),
            total_size_bytes: total_size,
            average_size_bytes: total_size / events.len(),
            time_span_seconds: duration.num_seconds().max(0) as u64,
            oldest_event: oldest,
            newest_event: newest,
        }
    }

    #[derive(Debug, Clone)]
    pub struct StreamStatistics {
        pub total_events: usize,
        pub total_size_bytes: usize,
        pub average_size_bytes: usize,
        pub time_span_seconds: u64,
        pub oldest_event: DateTime<Utc>,
        pub newest_event: DateTime<Utc>,
    }

    impl Default for StreamStatistics {
        fn default() -> Self {
            let now = Utc::now();
            Self {
                total_events: 0,
                total_size_bytes: 0,
                average_size_bytes: 0,
                time_span_seconds: 0,
                oldest_event: now,
                newest_event: now,
            }
        }
    }
}
