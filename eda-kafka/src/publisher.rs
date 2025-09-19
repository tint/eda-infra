//! # Kafka 事件发布器实现
//!
//! 本模块实现了高性能、高可靠的 Kafka 事件发布器，为 EDA 架构提供
//! 分布式事件发布能力。该实现充分利用了 Kafka 的分区、批量、压缩等特性，
//! 同时提供了完善的错误处理和监控能力。
//!
//! ## 设计理念
//!
//! ### 高性能发布
//! - **批量处理**: 支持单条和批量事件发布，优化网络利用率
//! - **并发发布**: 利用 Rust 的市步能力实现高并发发布
//! - **连接复用**: 共享 Kafka 生产者实例，减少连接开销
//! - **整压缩优化**: 支持多种压缩算法，降低网络带宽消耗
//!
//! ### 可靠性保证
//! - **幂等性**: 默认启用 Kafka 的幂等性生产者，防止重复消息
//! - **事务性**: 支持事务式发布，保证数据一致性
//! - **自动重试**: 内置指数退让重试机制，处理瞬时故障
//! - **错误处理**: 细粒度的错误分类和处理策略
//!
//! ### 灵活配置
//! - **分区策略**: 支持多种分区策略，满足不同场景需求
//! - **动态参数**: 允许运行时调整主题、分区键、头部信息
//! - **超时控制**: 灵活的发布超时和重试配置
//! - **自定义扩展**: 支持自定义头部和元数据
//!
//! ## 核心组件
//!
//! ### KafkaEventPublisher - 主发布者
//! 主要发布者类，封装了 Kafka 生产者和相关配置。提供了多种发布方法和
/// 统计信息收集。
//
// ### PublishOptions - 发布选项
// 灵活的发布参数配置，允许每次发布时自定义各种参数。
//
// ### PublishResult - 发布结果
// 完整的发布结果信息，包含分区、偏移量、时间戳等详细信息。
//
// ### RetryConfig - 重试配置
// 可自定义的指数退让重试策略，支持细粒度的重试控制。
use crate::config::{KafkaConfig, PartitionStrategy};
use crate::error::{KafkaError, KafkaResult};
use backoff::{ExponentialBackoff, future::retry};
use eda_core::prelude::*;
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use serde::Serialize;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::timeout;
use tracing::{debug, error, info, instrument, warn};
use uuid::Uuid;

/// Kafka 事件发布器的核心实现
///
/// 该结构体封装了与 Kafka 事件发布相关的所有功能，包括高性能发布、
/// 错误处理、统计监控和健康检查。实现了 EDA 核心包中定义的 EventBus trait，
/// 提供了统一的事件发布接口。
///
/// ## 内部组件
///
/// ### 生产者实例 (FutureProducer)
/// - **目的**: 实际的 Kafka 消息发送工具，基于 rdkafka 库
/// - **特性**: 支持市步发送、批量处理、压缩、幂等性
/// - **生命周期**: 通过 Arc 共享，支持多线程并发使用
/// - **连接管理**: 自动管理与 Kafka 集群的连接和重连
///
/// ### 配置信息 (KafkaConfig)
/// - **目的**: 存储运行时配置，如默认主题、分区策略等
/// - **不可变性**: 配置在创建后不可修改，保证行为一致性
/// - **用途**: 分区策略、压缩配置、重试策略等
///
/// ### 统计信息 (PublisherStats)
/// - **目的**: 实时收集发布操作的性能指标和统计数据
/// - **线程安全**: 使用 AtomicU64 实现线程安全的计数器
/// - **监控用途**: 支持健康检查、性能监控、故障诊断
///
/// ## 关键设计特性
///
/// ### 线程安全
/// - **Arc 包装**: 生产者实例通过 Arc 共享，支持多线程并发访问
/// - **原子计数**: 统计信息使用原子操作，保证数据一致性
/// - **无锁设计**: 除了统计计数外，无需进行显式加锁
///
/// ### 内存管理
/// - **延迟清理**: Drop trait 中实现了自动刷新未发送消息
/// - **资源复用**: 共享生产者实例，减少内存占用
/// - **预取缓存**: 利用 Kafka 的内置批量机制减少内存拷贝
///
/// ### 错误恢复
/// - **自动重试**: 内置指数退让算法的自动重试机制
/// - **错误分类**: 区分暂时错误和永久性错误
/// - **连接恢复**: Kafka 客户端内置的连接重建能力
pub struct KafkaEventPublisher {
    /// Kafka 生产者实例，封装在 Arc 中支持多线程共享
    producer: Arc<FutureProducer>,

    /// 发布器配置，包含默认主题、分区策略等运行时参数
    config: KafkaConfig,

    /// 发布操作统计信息，用于性能监控和健康检查
    stats: PublisherStats,
}

/// 发布统计信息
#[derive(Debug, Default)]
struct PublisherStats {
    /// 总发布事件数
    total_published: std::sync::atomic::AtomicU64,
    /// 成功发布数
    successful_publishes: std::sync::atomic::AtomicU64,
    /// 失败发布数
    failed_publishes: std::sync::atomic::AtomicU64,
    /// 重试次数
    total_retries: std::sync::atomic::AtomicU64,
}

impl Clone for PublisherStats {
    fn clone(&self) -> Self {
        Self {
            total_published: std::sync::atomic::AtomicU64::new(
                self.total_published
                    .load(std::sync::atomic::Ordering::Relaxed),
            ),
            successful_publishes: std::sync::atomic::AtomicU64::new(
                self.successful_publishes
                    .load(std::sync::atomic::Ordering::Relaxed),
            ),
            failed_publishes: std::sync::atomic::AtomicU64::new(
                self.failed_publishes
                    .load(std::sync::atomic::Ordering::Relaxed),
            ),
            total_retries: std::sync::atomic::AtomicU64::new(
                self.total_retries
                    .load(std::sync::atomic::Ordering::Relaxed),
            ),
        }
    }
}

/// 发布选项
#[derive(Debug, Clone)]
pub struct PublishOptions {
    /// 自定义分区键
    pub partition_key: Option<String>,
    /// 自定义主题 (覆盖配置中的主题)
    pub topic_override: Option<String>,
    /// 自定义头部信息
    pub headers: HashMap<String, String>,
    /// 发布超时
    pub timeout: Option<Duration>,
    /// 是否启用重试
    pub enable_retry: bool,
    /// 自定义重试配置
    pub retry_config: Option<RetryConfig>,
}

/// 重试配置
#[derive(Debug, Clone)]
pub struct RetryConfig {
    pub max_attempts: u32,
    pub initial_interval: Duration,
    pub max_interval: Duration,
    pub multiplier: f64,
    pub randomization_factor: f64,
}

/// 发布结果
#[derive(Debug)]
pub struct PublishResult {
    /// 消息 ID
    pub message_id: String,
    /// 分区
    pub partition: i32,
    /// 偏移量
    pub offset: i64,
    /// 主题
    pub topic: String,
    /// 发布时间戳
    pub timestamp: chrono::DateTime<chrono::Utc>,
}

impl Default for PublishOptions {
    fn default() -> Self {
        Self {
            partition_key: None,
            topic_override: None,
            headers: HashMap::new(),
            timeout: Some(Duration::from_secs(30)),
            enable_retry: true,
            retry_config: None,
        }
    }
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_attempts: 3,
            initial_interval: Duration::from_millis(100),
            max_interval: Duration::from_secs(60),
            multiplier: 2.0,
            randomization_factor: 0.1,
        }
    }
}

impl PublishOptions {
    /// 创建新的发布选项
    pub fn new() -> Self {
        Default::default()
    }

    /// 设置分区键
    pub fn with_partition_key(mut self, key: String) -> Self {
        self.partition_key = Some(key);
        self
    }

    /// 设置主题覆盖
    pub fn with_topic_override(mut self, topic: String) -> Self {
        self.topic_override = Some(topic);
        self
    }

    /// 添加头部信息
    pub fn with_header(mut self, key: String, value: String) -> Self {
        self.headers.insert(key, value);
        self
    }

    /// 设置超时时间
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// 禁用重试
    pub fn without_retry(mut self) -> Self {
        self.enable_retry = false;
        self
    }

    /// 设置重试配置
    pub fn with_retry_config(mut self, config: RetryConfig) -> Self {
        self.retry_config = Some(config);
        self
    }
}

impl KafkaEventPublisher {
    /// 创建新的 Kafka 事件发布器
    pub async fn new(config: KafkaConfig) -> KafkaResult<Self> {
        let producer_config = config.to_producer_config()?;

        debug!("Creating Kafka producer with config: {:?}", producer_config);

        let producer: FutureProducer = producer_config
            .create()
            .map_err(|e| KafkaError::client(format!("Failed to create Kafka producer: {}", e)))?;

        let publisher = Self {
            producer: Arc::new(producer),
            config,
            stats: PublisherStats::default(),
        };

        // 验证连接
        publisher
            .health_check()
            .await
            .map_err(|e| KafkaError::connection(format!("Failed to connect to Kafka: {}", e)))?;

        info!("Kafka event publisher created successfully");
        Ok(publisher)
    }

    /// 发布领域事件
    #[instrument(skip(self, event), fields(event_type = %std::any::type_name::<E>()))]
    pub async fn publish<E>(&self, event: E) -> KafkaResult<PublishResult>
    where
        E: DomainEvent + Serialize,
    {
        self.publish_with_options(event, PublishOptions::default())
            .await
    }

    /// 使用选项发布事件
    #[instrument(skip(self, event, options), fields(event_type = %std::any::type_name::<E>()))]
    pub async fn publish_with_options<E>(
        &self,
        event: E,
        options: PublishOptions,
    ) -> KafkaResult<PublishResult>
    where
        E: DomainEvent + Serialize,
    {
        // 序列化事件
        let serialized_event = SerializedEvent::from_domain_event(event, 0)
            .map_err(|e| KafkaError::serialization(format!("Failed to serialize event: {}", e)))?;

        // 发布序列化事件
        self.publish_serialized_with_options(serialized_event, options)
            .await
    }

    /// 发布序列化事件
    #[instrument(skip(self, event), fields(event_id = %event.event_id, event_type = %event.event_type))]
    pub async fn publish_serialized(&self, event: SerializedEvent) -> KafkaResult<PublishResult> {
        self.publish_serialized_with_options(event, PublishOptions::default())
            .await
    }

    /// 使用选项发布序列化事件
    #[instrument(skip(self, event, options), fields(event_id = %event.event_id, event_type = %event.event_type))]
    pub async fn publish_serialized_with_options(
        &self,
        event: SerializedEvent,
        options: PublishOptions,
    ) -> KafkaResult<PublishResult> {
        // 增加发布计数
        self.stats
            .total_published
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        // 确定主题
        let topic = options
            .topic_override
            .clone()
            .or_else(|| self.config.topic.clone())
            .ok_or_else(|| KafkaError::configuration("No topic specified in config or options"))?;

        // 生成分区键
        let partition_key = self.generate_partition_key(&event, &options)?;

        // 创建消息载荷
        let payload = self.create_message_payload(&event)?;

        // 构建发布操作
        let publish_op = || async {
            self.do_publish(&topic, &partition_key, &payload, &event, &options)
                .await
        };

        // 执行发布（可能包含重试）
        let result = if options.enable_retry {
            self.publish_with_retry(publish_op, &options).await?
        } else {
            publish_op().await?
        };

        // 更新成功统计
        self.stats
            .successful_publishes
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        debug!(
            event_id = %event.event_id,
            topic = %topic,
            partition = result.partition,
            offset = result.offset,
            "Event published successfully"
        );

        Ok(result)
    }

    /// 批量发布事件
    #[instrument(skip(self, events), fields(event_count = events.len()))]
    pub async fn publish_batch<E>(
        &self,
        events: Vec<E>,
    ) -> KafkaResult<Vec<KafkaResult<PublishResult>>>
    where
        E: DomainEvent + Serialize,
    {
        self.publish_batch_with_options(events, PublishOptions::default())
            .await
    }

    /// 使用选项批量发布事件
    #[instrument(skip(self, events, options), fields(event_count = events.len()))]
    pub async fn publish_batch_with_options<E>(
        &self,
        events: Vec<E>,
        options: PublishOptions,
    ) -> KafkaResult<Vec<KafkaResult<PublishResult>>>
    where
        E: DomainEvent + Serialize,
    {
        if events.is_empty() {
            return Ok(Vec::new());
        }

        info!("Publishing batch of {} events", events.len());

        // 并发发布所有事件
        let futures: Vec<_> = events
            .into_iter()
            .map(|event| {
                let options_clone = options.clone();
                async move { self.publish_with_options(event, options_clone).await }
            })
            .collect();

        let results = futures::future::join_all(futures).await;

        let success_count = results.iter().filter(|r| r.is_ok()).count();
        let failure_count = results.len() - success_count;

        info!(
            "Batch publish completed: {} succeeded, {} failed",
            success_count, failure_count
        );

        Ok(results)
    }

    /// 实际执行发布操作
    async fn do_publish(
        &self,
        topic: &str,
        partition_key: &str,
        payload: &[u8],
        event: &SerializedEvent,
        options: &PublishOptions,
    ) -> KafkaResult<PublishResult> {
        let mut record = FutureRecord::to(topic).payload(payload).key(partition_key);

        // 添加头部信息
        let mut headers = rdkafka::message::OwnedHeaders::new();

        // 添加自定义头部
        for (key, value) in &options.headers {
            headers = headers.insert(rdkafka::message::Header {
                key,
                value: Some(value),
            });
        }

        // 添加默认头部
        headers = headers.insert(rdkafka::message::Header {
            key: "event_id",
            value: Some(&event.event_id.to_string()),
        });
        headers = headers.insert(rdkafka::message::Header {
            key: "event_type",
            value: Some(&event.event_type),
        });
        headers = headers.insert(rdkafka::message::Header {
            key: "aggregate_id",
            value: Some(&event.aggregate_id.to_string()),
        });
        headers = headers.insert(rdkafka::message::Header {
            key: "timestamp",
            value: Some(&event.timestamp.to_rfc3339()),
        });
        headers = headers.insert(rdkafka::message::Header {
            key: "version",
            value: Some(&event.event_version.to_string()),
        });

        record = record.headers(headers);

        // 发送消息
        let _delivery_timeout = options
            .timeout
            .unwrap_or_else(|| self.config.request_timeout);

        let delivery_result = if let Some(timeout_duration) = options.timeout {
            timeout(
                timeout_duration,
                self.producer.send(record, rdkafka::util::Timeout::Never),
            )
            .await
            .map_err(|_| KafkaError::timeout(timeout_duration.as_millis() as u64))?
        } else {
            self.producer
                .send(record, rdkafka::util::Timeout::Never)
                .await
        };

        match delivery_result {
            Ok((partition, offset)) => Ok(PublishResult {
                message_id: event.event_id.to_string(),
                partition,
                offset,
                topic: topic.to_string(),
                timestamp: chrono::Utc::now(),
            }),
            Err((kafka_error, _original_message)) => {
                self.stats
                    .failed_publishes
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Err(KafkaError::from(kafka_error))
            }
        }
    }

    /// 带重试的发布
    async fn publish_with_retry<F, Fut>(
        &self,
        operation: F,
        options: &PublishOptions,
    ) -> KafkaResult<PublishResult>
    where
        F: Fn() -> Fut + Clone,
        Fut: std::future::Future<Output = KafkaResult<PublishResult>>,
    {
        let default_config = RetryConfig::default();
        let retry_config = options.retry_config.as_ref().unwrap_or(&default_config);

        let backoff = ExponentialBackoff {
            max_elapsed_time: None,
            max_interval: retry_config.max_interval,
            initial_interval: retry_config.initial_interval,
            multiplier: retry_config.multiplier,
            randomization_factor: retry_config.randomization_factor,
            ..Default::default()
        };

        let stats = Arc::new(self.stats.clone());
        let max_attempts = retry_config.max_attempts;
        let attempts = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let attempts_clone = Arc::clone(&attempts);

        let result = retry(backoff, || {
            let attempts = Arc::clone(&attempts_clone);
            let stats = Arc::clone(&stats);
            let op = operation.clone();
            async move {
                let current_attempt =
                    attempts.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
                match op().await {
                    Ok(result) => Ok(result),
                    Err(e) => {
                        if current_attempt >= max_attempts {
                            warn!("Retry exhausted after {} attempts: {}", current_attempt, e);
                            Err(backoff::Error::permanent(e))
                        } else if e.is_retryable() {
                            stats
                                .total_retries
                                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            warn!(
                                "Retryable error on attempt {}: {}, retrying...",
                                current_attempt, e
                            );
                            Err(backoff::Error::transient(e))
                        } else {
                            error!("Non-retryable error on attempt {}: {}", current_attempt, e);
                            Err(backoff::Error::permanent(e))
                        }
                    }
                }
            }
        })
        .await;

        result
    }

    /// 生成分区键
    fn generate_partition_key(
        &self,
        event: &SerializedEvent,
        options: &PublishOptions,
    ) -> KafkaResult<String> {
        // 优先使用选项中的自定义分区键
        if let Some(key) = &options.partition_key {
            return Ok(key.clone());
        }

        // 根据分区策略生成键
        match self.config.partition_strategy {
            PartitionStrategy::Random => Ok(Uuid::new_v4().to_string()),
            PartitionStrategy::RoundRobin => {
                // 轮询策略使用空键，让 Kafka 自动分配
                Ok("".to_string())
            }
            PartitionStrategy::KeyHash | PartitionStrategy::ConsistentHash => {
                // 使用聚合 ID 作为分区键
                Ok(event.aggregate_id.to_string())
            }
            PartitionStrategy::Sticky => {
                // 粘性分区使用事件类型作为键
                Ok(event.event_type.clone())
            }
        }
    }

    /// 创建消息载荷
    fn create_message_payload(&self, event: &SerializedEvent) -> KafkaResult<Vec<u8>> {
        // 创建完整的事件信封
        let envelope = serde_json::json!({
            "event_id": event.event_id,
            "event_type": event.event_type,
            "aggregate_id": event.aggregate_id,
            "sequence_number": event.sequence_number,
            "timestamp": event.timestamp,
            "event_version": event.event_version,
            "data": event.data,
            "metadata": event.metadata
        });

        serde_json::to_vec(&envelope).map_err(|e| {
            KafkaError::serialization(format!("Failed to serialize event envelope: {}", e))
        })
    }

    /// 获取发布统计信息
    pub fn get_stats(&self) -> PublisherStatistics {
        PublisherStatistics {
            total_published: self
                .stats
                .total_published
                .load(std::sync::atomic::Ordering::Relaxed),
            successful_publishes: self
                .stats
                .successful_publishes
                .load(std::sync::atomic::Ordering::Relaxed),
            failed_publishes: self
                .stats
                .failed_publishes
                .load(std::sync::atomic::Ordering::Relaxed),
            total_retries: self
                .stats
                .total_retries
                .load(std::sync::atomic::Ordering::Relaxed),
        }
    }

    /// 健康检查
    async fn health_check(&self) -> KafkaResult<()> {
        // 获取集群元数据以验证连接
        let metadata = self
            .producer
            .client()
            .fetch_metadata(None, Duration::from_secs(10))
            .map_err(|e| KafkaError::connection(format!("Failed to fetch metadata: {}", e)))?;

        if metadata.brokers().is_empty() {
            return Err(KafkaError::connection("No brokers available"));
        }

        debug!("Connected to {} brokers", metadata.brokers().len());
        Ok(())
    }

    /// 刷新挂起的消息
    pub async fn flush(&self, timeout: Duration) -> KafkaResult<()> {
        self.producer
            .flush(rdkafka::util::Timeout::After(timeout))
            .map_err(|e| KafkaError::client(format!("Failed to flush producer: {}", e)))
    }
}

impl Drop for KafkaEventPublisher {
    fn drop(&mut self) {
        // 尝试刷新挂起的消息
        if let Err(e) = self
            .producer
            .flush(rdkafka::util::Timeout::After(Duration::from_secs(5)))
        {
            warn!("Failed to flush producer on drop: {}", e);
        }
    }
}

/// 发布统计信息
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct PublisherStatistics {
    pub total_published: u64,
    pub successful_publishes: u64,
    pub failed_publishes: u64,
    pub total_retries: u64,
}

#[async_trait::async_trait]
impl HealthCheck for KafkaEventPublisher {
    async fn health_check(&self) -> HealthStatus {
        match self.health_check().await {
            Ok(_) => {
                let stats = self.get_stats();
                let details = serde_json::json!({
                    "broker_count": "unknown", // 我们可以在后续改进中添加更详细的信息
                    "total_published": stats.total_published,
                    "successful_publishes": stats.successful_publishes,
                    "failed_publishes": stats.failed_publishes,
                    "total_retries": stats.total_retries,
                });

                let mut status = HealthStatus::healthy("KafkaEventPublisher");
                status.details = Some(details);

                // 如果失败率过高，标记为降级
                if stats.total_published > 0 {
                    let failure_rate = stats.failed_publishes as f64 / stats.total_published as f64;
                    if failure_rate > 0.1 {
                        status.status = HealthState::Degraded;
                        status.message =
                            Some(format!("High failure rate: {:.2}%", failure_rate * 100.0));
                    }
                }

                status
            }
            Err(e) => HealthStatus::unhealthy("KafkaEventPublisher", &e.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct TestEvent {
        id: String,
        message: String,
    }

    impl DomainEvent for TestEvent {
        fn event_type(&self) -> &'static str {
            "TestEvent"
        }

        fn event_version(&self) -> u32 {
            1
        }

        fn aggregate_id(&self) -> Uuid {
            Uuid::parse_str(&self.id).unwrap_or_else(|_| Uuid::new_v4())
        }
    }

    #[tokio::test]
    async fn test_publish_options_builder() {
        let options = PublishOptions::new()
            .with_partition_key("test-key".to_string())
            .with_topic_override("test-topic".to_string())
            .with_header("source".to_string(), "test".to_string())
            .with_timeout(Duration::from_secs(10));

        assert_eq!(options.partition_key, Some("test-key".to_string()));
        assert_eq!(options.topic_override, Some("test-topic".to_string()));
        assert_eq!(options.headers.get("source"), Some(&"test".to_string()));
        assert_eq!(options.timeout, Some(Duration::from_secs(10)));
    }

    #[test]
    fn test_retry_config_default() {
        let config = RetryConfig::default();
        assert_eq!(config.max_attempts, 3);
        assert_eq!(config.initial_interval, Duration::from_millis(100));
        assert_eq!(config.multiplier, 2.0);
    }

    // 注意：实际的 Kafka 集成测试需要运行的 Kafka 实例
    // 这里我们只测试配置和辅助函数
}
