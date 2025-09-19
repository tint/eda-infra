//! # EDA Kafka 集成扩展
//!
//! 基于 Apache Kafka 的 EDA (事件驱动架构) 集成实现，提供高性能、高可用的
//! 分布式事件流处理能力。作为 EDA 基础设施的核心组件之一，该模块充分利用了
//! Kafka 的消息中间件特性，实现了可扩展的事件发布、订阅和流处理能力。
//!
//! ## 设计理念
//!
//! ### 事件流核心原则
//! - **可扩展性**: 利用 Kafka 的水平分区能力，支持大规模事件流处理
//! - **高可用性**: 通过 Kafka 集群和复制机制保证服务连续性
//! - **消息顺序**: 在分区内保证事件的严格顺序性
//! - **耗用分离**: 允许多个消费者组独立消费相同的事件流
//!
//! ### 数据一致性保证
//! - **At-least-once 语义**: 默认保证事件至少被处理一次
//! - **Exactly-once 支持**: 可选配置为严格一次语义
//! - **幂等性**: 生产者端支持幂等性发布，避免重复消息
//!
//! ### 分区策略设计
//! - **键值分区**: 基于聚合 ID 的哈希分区，保证同一聚合的事件顺序
//! - **负载均衡**: 支持轮询和粘性分区，优化性能和负载分布
//! - **一致性哈希**: 高级分区策略，优化消费者重平衡性能
//!
//! ### 容错和恢复
//! - **自动重试**: 内置指数退让重试机制
//! - **错误隔离**: 支持死信队列模式，隔离有问题的消息
//! - **连接恢复**: 自动检测和重建网络连接
//!
//! ## 核心组件
//!
//! ### KafkaEventPublisher (事件发布者)
//! - **目的**: 将领域事件发布到 Kafka 主题
//! - **特性**: 批量发布、自动分区、连接池化、性能监控
//! - **安全性**: 支持 TLS/SSL 和 SASL 认证
//! - **可靠性**: 幂等性发布、自动重试、事务式发送
//!
//! ### KafkaEventSubscriber (事件订阅者)
//! - **目的**: 从 Kafka 主题订阅和消费领域事件
//! - **特性**: 消费者组管理、批量处理、偏移量管理、自动重平衡
//! - **灵活性**: 支持多种起始偏移量策略
//! - **容错**: 多种错误处理策略，包括重试、跳过、死信队列
//!
//! ### 配置管理 (KafkaConfig)
//! - **分层设计**: 分离连接、安全、性能和业务配置
//! - **环境适配**: 支持从开发到生产的全流程配置
//! - **验证机制**: 完整的配置验证和错误报告
//!
//! ## 高级特性
//!
//! ### 性能优化
//! - **零拷贝**: 利用 Kafka 的零拷贝网络传输
//! - **批量处理**: 生产者和消费者都支持批量操作
//! - **压缩支持**: 多种压缩算法 (Gzip, Snappy, LZ4, ZSTD)
//! - **连接复用**: 高效的连接池管理
//!
//! ### 安全特性
//! - **传输加密**: TLS/SSL 全链路加密
//! - **身份认证**: SASL 多种认证机制 (PLAIN, SCRAM, GSSAPI, OAuth)
//! - **访问控制**: 基于 ACL 的细粒度权限控制
//!
//! ### 监控和可观测性
//! - **统计指标**: 全面的发布和消费统计
//! - **健康检查**: 实时连接状态监控
//! - **结构化日志**: 基于 tracing 的结构化日志记录
//! - **跟踪支持**: 全链路请求跟踪和性能分析
//!
//! ## 适用场景
//!
//! ### 微服务架构
//! - **服务间通信**: 异步、松耦合的服务间事件交换
//! - **数据同步**: 跨服务的数据一致性保证
//! - **事件源化**: 完整的 Event Sourcing 和 CQRS 支持
//!
//! ### 实时数据处理
//! - **流处理**: 大规模实时事件流处理
//! - **数据管道**: 高吞吐量的数据 ETL 管道
//! - **复合事件处理**: CEP (Complex Event Processing) 支持
//!
//! ### 大规模系统
//! - **高吞吐**: 支持每秒百万级消息处理
//! - **水平扩展**: 通过增加分区和消费者实例线性扩展
//! - **多的阁部署**: 支持跨数据中心的分布式部署
//!
//! ## 特性
//!
//! - **高性能消息传递**: 利用 Apache Kafka 的分布式流处理能力
//! - **事件发布/订阅**: 支持发布和订阅领域事件到 Kafka 主题
//! - **分区支持**: 自动分区键生成和自定义分区策略
//! - **消费者组管理**: 支持多实例负载均衡和故障恢复
//! - **可靠性保证**: At-least-once 和 exactly-once 语义支持
//! - **序列化灵活性**: 支持多种序列化格式 (JSON, Avro 等)
//! - **监控和健康检查**: 内置连接状态和性能指标监控
//!
//! ## 快速开始
//!
//! Basic configuration and usage example:
//!
//! ```rust,no_run
//! use eda_kafka::prelude::*;
//! 
//! let config = KafkaConfig::new("localhost:9092")
//!     .with_topic("events")
//!     .with_consumer_group("my-group");
//! ```
//!
//! ## 配置示例
//!
//! ```rust,no_run
//! use eda_kafka::{KafkaConfig, CompressionType, SecurityProtocol};
//! use std::time::Duration;
//!
//! // 基本配置
//! let config = KafkaConfig::new("localhost:9092")
//!     .with_topic("events")
//!     .with_consumer_group("my-group");
//!
//! // 生产环境配置
//! let prod_config = KafkaConfig::new("kafka1:9092,kafka2:9092,kafka3:9092")
//!     .with_topic("production-events")
//!     .with_consumer_group("production-service")
//!     .with_compression(CompressionType::Snappy)
//!     .with_security(SecurityProtocol::SaslSsl)
//!     .with_sasl_username("user")
//!     .with_sasl_password("password")
//!     .with_request_timeout(Duration::from_secs(30))
//!     .with_retry_attempts(5);
//! ```

pub mod config;
pub mod error;
pub mod health;
pub mod publisher;
pub mod subscriber;

// Re-export for convenience
pub use config::*;
pub use error::*;
pub use health::*;
pub use publisher::*;
pub use subscriber::*;

// Re-export specific core types to avoid conflicts
pub use eda_core::prelude::{
    EventMetadata, InfrastructureError, InfrastructureResult, SerializedEvent,
};
pub use eda_core::traits::*;

/// 预设模块，用于方便导入常用类型
pub mod prelude {
    pub use super::{
        CompressionType, KafkaConfig, KafkaError, KafkaEventPublisher, KafkaEventSubscriber,
        KafkaResult, PartitionStrategy, SecurityProtocol,
    };
    pub use eda_core::prelude::{
        EventMetadata, InfrastructureError, InfrastructureResult, SerializedEvent,
    };
    pub use eda_core::traits::*;
}
