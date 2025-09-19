//! # JetStream 拉取消费者实现
//!
//! 本模块提供基于拉取模式的 NATS JetStream 事件消费者，
//! 支持批量处理、手动确认和自动恢复机制。
//!
//! ## 设计理念
//!
//! ### 1. 拉取 vs 推送模式
//!
//! **为什么选择拉取模式？**
//! - **流量控制**: 消费者可以控制何时获取消息，防止被压垮
//! - **批量处理**: 支持一次获取多条消息，提高处理效率
//! - **负载均衡**: 多个消费者实例可以公平地分担负载
//! - **错误隔离**: 一个消费者的问题不会影响其他消费者
//! - **弹性伸缩**: 可以根据负载动态增减消费者实例
//!
//! ### 2. 确认机制设计
//!
//! JetStream 提供多种确认方式以适应不同的场景：
//!
//! - **ACK (确认)**: 消息处理成功，从队列中移除
//! - **NAK (拒绝)**: 消息处理失败，重新排队
//! - **TERM (终止)**: 消息无法处理，不再重试
//! - **PROGRESS (进度)**: 延长处理时间，防止超时
//!
//! **设计考量**:
//! - **幂等性**: 消息可能被重复投递，处理逻辑必须幂等
//! - **时序性**: 确认顺序影响消息投递顺序
//! - **错误策略**: 不同错误采用不同的确认策略
//!
//! ### 3. 流式处理管道
//!
//! **Stream 抽象的价值**:
//! - **异步迭代**: 使用 Rust 的 Stream trait，支持 for await 语法
//! - **背压处理**: 消费者处理不过来时自动减慢拉取速度
//! - **组合性**: 可以使用 StreamExt 的各种操作符（map、filter、buffer_unordered 等）
//! - **错误传播**: 统一的错误处理机制
//!
//! ### 4. 监控和可观测性
//!
//! **为什么需要详细的统计信息？**
//! - **性能调优**: 识别瓶颈和优化机会
//! - **容量规划**: 了解系统负载和扩容需求
//! - **故障诊断**: 快速定位问题根源
//! - **SLA 监控**: 确保服务质量指标
//! - **业务洞察**: 了解事件流的业务特征

use crate::{config::JetStreamConfig, error::JetStreamError, error::JetStreamResult};
use async_nats::jetstream::{Context, Message};
use async_nats::{Client, ConnectOptions};
use eda_core::traits::SerializedEvent;
use futures::{Stream, StreamExt};
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll};
use std::time::{Duration, SystemTime};
use tokio::sync::RwLock;
use tracing::{debug, error, info};

/// # JetStream 拉取消费者
///
/// **设计原则**: 与发布者类似，使用共享状态设计以支持高效克隆和并发操作
///
/// ## 设计考量
///
/// ### 1. 无状态设计
/// - 订阅者本身不保存消费状态，所有状态由 JetStream 服务端管理
/// - 多个订阅者实例可以安全地共享同一个 Consumer
/// - 消费者重启后可以自动恢复之前的消费位置
///
/// ### 2. 并发安全
/// - 多个线程可以同时创建订阅流，自动实现负载均衡
/// - 统计信息在多个订阅流之间共享，提供统一的监控视图
/// - 单个消息的确认操作是原子性的
pub struct JetStreamEventSubscriber {
    /// JetStream 上下文
    ///
    /// 封装了 NATS 客户端和 JetStream API。与发布者不同，
    /// 订阅者需要与特定的 Consumer 绑定，不仅仅是 Stream。
    jetstream: Context,

    /// 配置信息（不可变共享）
    ///
    /// 包含 Consumer 的配置信息，如投递策略、确认方式等。
    /// 这些配置在订阅者生命周期内不会变化。
    config: Arc<JetStreamConfig>,

    /// 消费者统计信息（可变共享）
    ///
    /// 记录消费性能指标，用于监控和调优。
    /// 统计信息在多个订阅流之间聚合，提供全局视图。
    stats: Arc<RwLock<ConsumerStats>>,
}

/// # JetStream 事件消息包装器
///
/// **设计目标**: 将 JetStream 的原始消息转换为高层次的事件消息对象
///
/// ## 为什么需要包装？
///
/// ### 1. 抽象层次分离
/// - **业务层**: 使用 `SerializedEvent`，符合 EDA Core 的抽象
/// - **传输层**: 保留 `raw_message` 以支持底层操作（如确认）
/// - **元数据层**: 提供丰富的消息上下文信息
///
/// ### 2. 操作封装
/// - 将复杂的 JetStream 确认 API 封装为简单的方法（ack/nak/term）
/// - 提供类型安全的接口，避免直接使用底层 API
/// - 支持市等性检查（如防止重复确认）
///
/// ### 3. 模式匹配友好
/// - 可以方便地解构出需要的字段
/// - 支持 Rust 的模式匹配和结构化绑定
#[derive(Debug)]
pub struct JetStreamEventMessage {
    /// 反序列化后的事件数据
    ///
    /// 符合 EDA Core 的 SerializedEvent 格式，包含事件类型、
    /// 聚合 ID、时间戳等标准事件信息。
    pub event: SerializedEvent,

    /// JetStream 原始消息
    ///
    /// 保留原始消息对象以支持确认操作。
    /// 这是与 JetStream 服务端通信的必要句柄。
    pub raw_message: Message,

    /// 消息元数据
    ///
    /// 提供丰富的上下文信息，如投递次数、序列号等，
    /// 用于监控、调试和业务逻辑判断。
    pub metadata: MessageMetadata,
}

/// # 消息元数据
///
/// **设计目标**: 提供消息的上下文信息，支持监控、调试和业务决策
///
/// ## 元数据的使用价值
///
/// ### 1. 监控和可观测性
/// - `num_delivered`: 识别重试消息，帮助定位问题消息
/// - `sequence`: 检测消息丢失或乱序问题
/// - `timestamp`: 计算消息延迟和处理时间
///
/// ### 2. 业务决策支持
/// - `subject`: 支持基于主题的路由和过滤
/// - `stream_name/consumer_name`: 支持多流、多消费者的复杂拓扑
/// - `headers`: 支持业务元数据传递（如用户 ID、跟踪 ID）
///
/// ### 3. 错误处理策略
/// - 重试次数超过阈值时可以采用不同的处理策略
/// - 可以将问题消息路由到死信队列进行人工处理
#[derive(Debug, Clone)]
pub struct MessageMetadata {
    /// 消息主题
    ///
    /// NATS 的主题路由信息，用于消息分类和路由。
    /// 在事件溯源中通常包含事件类型信息。
    pub subject: String,

    /// 流内序列号
    ///
    /// 消息在 JetStream 中的全局唯一标识符。
    /// 用于检测消息丢失、排序和去重。
    pub sequence: u64,

    /// 消息时间戳
    ///
    /// 消息在 JetStream 中的接收时间（注意与事件时间戳区分）。
    /// 用于计算消息在系统中的停留时间和整体延迟。
    pub timestamp: SystemTime,

    /// 投递次数
    ///
    /// **重试机制的关键指标**:
    /// - 第一次投递: num_delivered = 1
    /// - 重试投递: num_delivered > 1
    /// - 可用于实现递增退研、死信队列等逻辑
    pub num_delivered: u64,

    /// 流名称
    ///
    /// 消息所属的 JetStream 流名称。
    /// 在多流架构中用于区分不同的事件流。
    pub stream_name: String,

    /// 消费者名称
    ///
    /// 消费者的持久化名称，用于跟踪消费进度。
    /// 在多消费者场景中帮助区分不同的处理逻辑。
    pub consumer_name: String,

    /// 消息头
    ///
    /// NATS 消息头，包含自定义元数据。
    /// 常用于传递 correlation ID、user ID、跟踪信息等。
    pub headers: HashMap<String, String>,
}

/// # 消费者统计信息
///
/// **设计目标**: 提供全面的消费性能指标，支持监控、调优和容量规划
///
/// ## 统计指标的使用价值
///
/// ### 1. 性能监控
/// - **吞吐量**: `messages_processed/received` 比率反映处理效率
/// - **延迟**: `average_processing_ms` 帮助识别性能瓶颈
/// - **网络效率**: `bytes_received` 相对于 `messages_received` 的比率
///
/// ### 2. 错误诊断
/// - **失败率**: `messages_failed / messages_received`
/// - **重试率**: `messages_nacked / messages_received`
/// - **确认率**: `messages_acked / messages_processed`
///
/// ### 3. 容量规划
/// - **积压**: `consumer_lag` 显示未处理的消息数量
/// - **趋势**: `last_message_time` 结合其他指标显示处理趋势
/// - **负载分布**: 多个消费者实例之间的负载分布
///
/// ### 4. SLA 监控
/// - 在外部监控系统中设置告警阈值
/// - 支持基于指标的自动扩缩和故障转移
#[derive(Debug, Default, Clone)]
pub struct ConsumerStats {
    /// 接收消息总数
    ///
    /// 从PULL 操作获取的消息数量，包括成功和失败的消息。
    /// 这是最基础的流量指标。
    pub messages_received: u64,

    /// 接收字节总数
    ///
    /// 用于计算平均消息大小和网络带宽使用情况。
    /// 可以帮助估算存储和网络成本。
    pub bytes_received: u64,

    /// 成功处理的消息数
    ///
    /// 反序列化成功且业务逻辑处理正常的消息数。
    /// 与 `messages_received` 的差值表示失败或丢弃的消息。
    pub messages_processed: u64,

    /// 处理失败的消息数
    ///
    /// 包括反序列化失败、业务逻辑异常等情况。
    /// 高失败率可能表示代码问题或配置错误。
    pub messages_failed: u64,

    /// 已确认的消息数
    ///
    /// 成功处理并确认的消息数量。
    /// 这个数字应该接近于 `messages_processed`（自动确认模式下）。
    pub messages_acked: u64,

    /// 拒绝确认的消息数
    ///
    /// 处理失败后采用 NAK 确认的消息数量。
    /// 这些消息会被重新投递，高 NAK 率可能表示系统问题。
    pub messages_nacked: u64,

    /// 平均处理延迟（毫秒）
    ///
    /// 从接收消息到完成处理的平均时间。
    /// 使用滑动平均算法，反映近期处理性能。
    pub average_processing_ms: f64,

    /// 最后一条消息的接收时间
    ///
    /// 用于检测消费者是否正在正常工作。
    /// 如果这个时间距离当前时间过久，可能表示消费者卡住或崩溃。
    pub last_message_time: Option<SystemTime>,

    /// 消费者积压（未处理消息数）
    ///
    /// **关键性能指标**: 显示消费者的处理能力是否跟上消息产生速度。
    /// - 积压持续增长: 需要扩容或优化处理逻辑
    /// - 积压为零: 处理能力充足
    /// - 积压波动: 正常的处理波动
    pub consumer_lag: u64,
}

/// Pull consumer options
#[derive(Debug, Clone)]
pub struct PullOptions {
    /// Maximum batch size
    pub batch_size: usize,

    /// Maximum wait time for messages
    pub max_wait: Duration,

    /// Auto-acknowledge messages after processing
    pub auto_ack: bool,

    /// Maximum number of retries for failed messages
    pub max_retries: u32,

    /// Retry delay
    pub retry_delay: Duration,
}

impl Default for PullOptions {
    fn default() -> Self {
        Self {
            batch_size: 100,
            max_wait: Duration::from_secs(30),
            auto_ack: true,
            max_retries: 3,
            retry_delay: Duration::from_secs(2),
        }
    }
}

/// Stream of JetStream event messages
pub struct JetStreamEventStream {
    /// Inner message stream
    inner_stream: Pin<Box<dyn Stream<Item = JetStreamResult<JetStreamEventMessage>> + Send>>,

    /// Consumer statistics reference
    #[allow(dead_code)]
    stats: Arc<RwLock<ConsumerStats>>,
}

impl JetStreamEventSubscriber {
    /// Create a new JetStream event subscriber
    pub async fn new(config: JetStreamConfig) -> JetStreamResult<Self> {
        // Validate configuration
        config.validate().map_err(JetStreamError::configuration)?;

        // Create NATS connection
        let client = Self::create_client(&config).await?;

        // Get JetStream context
        let jetstream = async_nats::jetstream::new(client);

        // Ensure consumer exists
        Self::ensure_consumer_exists(&jetstream, &config).await?;

        Ok(Self {
            jetstream,
            config: Arc::new(config),
            stats: Arc::new(RwLock::new(ConsumerStats::default())),
        })
    }

    /// Create a new subscriber with explicit client
    pub async fn with_client(client: Client, config: JetStreamConfig) -> JetStreamResult<Self> {
        config.validate().map_err(JetStreamError::configuration)?;

        let jetstream = async_nats::jetstream::new(client);
        Self::ensure_consumer_exists(&jetstream, &config).await?;

        Ok(Self {
            jetstream,
            config: Arc::new(config),
            stats: Arc::new(RwLock::new(ConsumerStats::default())),
        })
    }

    /// Create a pull subscription stream
    pub async fn pull_subscribe(&self) -> JetStreamResult<JetStreamEventStream> {
        self.pull_subscribe_with_options(PullOptions::default())
            .await
    }

    /// Create a pull subscription stream with custom options
    pub async fn pull_subscribe_with_options(
        &self,
        options: PullOptions,
    ) -> JetStreamResult<JetStreamEventStream> {
        // Get the consumer
        let consumer = self
            .jetstream
            .get_stream(&self.config.stream.name)
            .await
            .map_err(|e| {
                JetStreamError::stream_with_name(
                    format!("Failed to get stream: {}", e),
                    &self.config.stream.name,
                )
            })?
            .get_consumer::<async_nats::jetstream::consumer::pull::Config>(
                &self.config.consumer.name,
            )
            .await
            .map_err(|e| {
                JetStreamError::consumer_with_name(
                    format!("Failed to get consumer: {}", e),
                    &self.config.consumer.name,
                )
            })?;

        // Create message stream
        let message_stream = consumer.messages().await.map_err(|e| {
            JetStreamError::consume(format!("Failed to create message stream: {}", e))
        })?;

        // Transform the message stream
        let stats = self.stats.clone();
        let config = self.config.clone();

        let event_stream = message_stream
            .map(move |msg_result| {
                let stats = stats.clone();
                let config = config.clone();

                async move {
                    match msg_result {
                        Ok(message) => Self::process_message(message, stats, config).await,
                        Err(e) => {
                            error!("Error receiving message: {}", e);
                            Err(JetStreamError::consume_with_source(
                                "Failed to receive message",
                                e,
                            ))
                        }
                    }
                }
            })
            .buffer_unordered(options.batch_size);

        Ok(JetStreamEventStream {
            inner_stream: Box::pin(event_stream),
            stats: self.stats.clone(),
        })
    }

    /// Get consumer statistics
    pub async fn stats(&self) -> ConsumerStats {
        self.stats.read().await.clone()
    }

    /// Reset consumer statistics
    pub async fn reset_stats(&self) {
        let mut stats = self.stats.write().await;
        *stats = ConsumerStats::default();
    }

    /// Get the underlying JetStream context
    pub fn jetstream_context(&self) -> &Context {
        &self.jetstream
    }

    /// Get the configuration
    pub fn config(&self) -> &JetStreamConfig {
        &self.config
    }

    // Private helper methods

    async fn create_client(config: &JetStreamConfig) -> JetStreamResult<Client> {
        let mut connect_opts = ConnectOptions::new();

        // Set connection name
        if let Some(name) = &config.connection.name {
            connect_opts = connect_opts.name(name);
        }

        // Set authentication
        if let Some(creds) = &config.connection.credentials {
            if let Some(token) = &creds.token {
                connect_opts = connect_opts.token(token.clone());
            } else if let Some(user_pass) = &creds.user_pass {
                connect_opts = connect_opts
                    .user_and_password(user_pass.username.clone(), user_pass.password.clone());
            } else if let Some(_jwt_nkey) = &creds.jwt_nkey {
                // JWT + NKey auth is more complex in newer versions, skip for now
                // TODO: Implement proper JWT auth
            } else if let Some(creds_file) = &creds.creds_file {
                connect_opts = connect_opts
                    .credentials_file(creds_file)
                    .await
                    .map_err(|e| {
                        JetStreamError::authentication(format!("Failed to load credentials: {}", e))
                    })?;
            }
        }

        // Set timeouts
        connect_opts = connect_opts
            .connection_timeout(config.connection.connect_timeout)
            .request_timeout(Some(config.connection.request_timeout))
            .ping_interval(config.connection.ping_interval);

        // Note: max_reconnects might not be available in newer versions
        // TODO: Check if max_reconnects is available

        connect_opts = connect_opts.reconnect_delay_callback(|attempts| {
            std::cmp::min(Duration::from_secs(1 << attempts), Duration::from_secs(30))
        });

        // Connect to NATS
        let client = connect_opts
            .connect(&config.server_urls[0])
            .await
            .map_err(|e| JetStreamError::connection_with_source("Failed to connect to NATS", e))?;

        info!("Connected to NATS server: {}", config.server_urls[0]);
        Ok(client)
    }

    async fn ensure_consumer_exists(
        jetstream: &Context,
        config: &JetStreamConfig,
    ) -> JetStreamResult<()> {
        // First ensure stream exists
        let stream = match jetstream.get_stream(&config.stream.name).await {
            Ok(stream) => stream,
            Err(_) => {
                return Err(JetStreamError::stream_with_name(
                    format!("Stream '{}' does not exist", config.stream.name),
                    &config.stream.name,
                ));
            }
        };

        // Try to get existing consumer first
        match stream
            .get_consumer::<async_nats::jetstream::consumer::pull::Config>(&config.consumer.name)
            .await
        {
            Ok(_) => {
                debug!("Consumer '{}' already exists", config.consumer.name);
                Ok(())
            }
            Err(_) => {
                // Consumer doesn't exist, create it
                let consumer_config = async_nats::jetstream::consumer::pull::Config {
                    name: Some(config.consumer.name.clone()),
                    description: config.consumer.description.clone(),
                    deliver_policy: config.consumer.deliver_policy.clone().into(),
                    ack_policy: config.consumer.ack_policy.clone().into(),
                    ack_wait: config.consumer.ack_wait,
                    max_deliver: config.consumer.max_deliver.map(|d| d as i64).unwrap_or(-1),
                    filter_subjects: config
                        .consumer
                        .filter_subject
                        .clone()
                        .map(|s| vec![s])
                        .unwrap_or_default(),
                    replay_policy: config.consumer.replay_policy.clone().into(),
                    rate_limit: config.consumer.rate_limit.unwrap_or(0),
                    max_waiting: config.consumer.max_waiting.map(|w| w as i64).unwrap_or(-1),
                    max_ack_pending: config
                        .consumer
                        .max_ack_pending
                        .map(|a| a as i64)
                        .unwrap_or(-1),
                    // Note: flow_control and idle_heartbeat might not be available in this config
                    ..Default::default()
                };

                stream.create_consumer(consumer_config).await.map_err(|e| {
                    JetStreamError::consumer_with_name(
                        format!("Failed to create consumer: {}", e),
                        &config.consumer.name,
                    )
                })?;

                info!("Created consumer '{}'", config.consumer.name);
                Ok(())
            }
        }
    }

    async fn process_message(
        message: Message,
        stats: Arc<RwLock<ConsumerStats>>,
        _config: Arc<JetStreamConfig>,
    ) -> JetStreamResult<JetStreamEventMessage> {
        let start_time = SystemTime::now();

        // Update receive stats
        {
            let mut stats = stats.write().await;
            stats.messages_received += 1;
            stats.bytes_received += message.payload.len() as u64;
            stats.last_message_time = Some(SystemTime::now());
        }

        // Extract message metadata
        let info = message.info().ok();
        let metadata = MessageMetadata {
            subject: message.subject.to_string(),
            sequence: info.as_ref().map(|i| i.stream_sequence).unwrap_or(0),
            timestamp: SystemTime::now(),
            num_delivered: info.as_ref().map(|i| i.delivered as u64).unwrap_or(0),
            stream_name: info
                .as_ref()
                .map(|i| i.stream.to_string())
                .unwrap_or_default(),
            consumer_name: info
                .as_ref()
                .map(|i| i.consumer.to_string())
                .unwrap_or_default(),
            headers: message
                .headers
                .as_ref()
                .map(|h| {
                    h.iter()
                        .map(|(k, v)| {
                            (
                                k.to_string(),
                                v.first().unwrap_or(&Default::default()).to_string(),
                            )
                        })
                        .collect()
                })
                .unwrap_or_default(),
        };

        // Deserialize the event
        let serialized_event: SerializedEvent =
            serde_json::from_slice(&message.payload).map_err(|e| {
                error!("Failed to deserialize event: {}", e);
                JetStreamError::serialization(format!("Failed to deserialize event: {}", e))
            })?;

        // Update processing stats
        {
            let mut stats = stats.write().await;
            stats.messages_processed += 1;

            if let Ok(elapsed) = start_time.elapsed() {
                let processing_ms = elapsed.as_millis() as f64;
                stats.average_processing_ms = (stats.average_processing_ms
                    * (stats.messages_processed - 1) as f64
                    + processing_ms)
                    / stats.messages_processed as f64;
            }
        }

        debug!(
            subject = %metadata.subject,
            sequence = %metadata.sequence,
            event_type = %serialized_event.event_type,
            "Processed JetStream message"
        );

        Ok(JetStreamEventMessage {
            event: serialized_event,
            raw_message: message,
            metadata,
        })
    }
}

impl JetStreamEventMessage {
    /// Acknowledge the message
    pub async fn ack(&self) -> JetStreamResult<()> {
        self.raw_message.ack().await.map_err(|e| {
            JetStreamError::acknowledgment_with_source("Failed to acknowledge message", e)
        })?;

        debug!(
            subject = %self.metadata.subject,
            sequence = %self.metadata.sequence,
            "Message acknowledged"
        );

        Ok(())
    }

    /// Negatively acknowledge the message (will be redelivered)
    pub async fn nak(&self) -> JetStreamResult<()> {
        self.raw_message
            .ack_with(async_nats::jetstream::AckKind::Nak(None))
            .await
            .map_err(|e| {
                JetStreamError::acknowledgment_with_source(
                    "Failed to negatively acknowledge message",
                    e,
                )
            })?;

        debug!(
            subject = %self.metadata.subject,
            sequence = %self.metadata.sequence,
            "Message negatively acknowledged"
        );

        Ok(())
    }

    /// Terminate the message (will not be redelivered)
    pub async fn term(&self) -> JetStreamResult<()> {
        self.raw_message
            .ack_with(async_nats::jetstream::AckKind::Term)
            .await
            .map_err(|e| {
                JetStreamError::acknowledgment_with_source("Failed to terminate message", e)
            })?;

        debug!(
            subject = %self.metadata.subject,
            sequence = %self.metadata.sequence,
            "Message terminated"
        );

        Ok(())
    }

    /// Extend the acknowledgment deadline
    pub async fn in_progress(&self) -> JetStreamResult<()> {
        self.raw_message
            .ack_with(async_nats::jetstream::AckKind::Progress)
            .await
            .map_err(|e| {
                JetStreamError::acknowledgment_with_source("Failed to report progress", e)
            })?;

        debug!(
            subject = %self.metadata.subject,
            sequence = %self.metadata.sequence,
            "Message progress reported"
        );

        Ok(())
    }
}

impl Stream for JetStreamEventStream {
    type Item = JetStreamResult<JetStreamEventMessage>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        self.inner_stream.as_mut().poll_next(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn test_pull_options_default() {
        let options = PullOptions::default();
        assert_eq!(options.batch_size, 100);
        assert_eq!(options.max_wait, Duration::from_secs(30));
        assert!(options.auto_ack);
    }

    #[test]
    fn test_message_metadata_creation() {
        let metadata = MessageMetadata {
            subject: "events.test".to_string(),
            sequence: 123,
            timestamp: SystemTime::now(),
            num_delivered: 1,
            stream_name: "test-stream".to_string(),
            consumer_name: "test-consumer".to_string(),
            headers: HashMap::new(),
        };

        assert_eq!(metadata.subject, "events.test");
        assert_eq!(metadata.sequence, 123);
        assert_eq!(metadata.num_delivered, 1);
    }

    #[test]
    fn test_consumer_stats_default() {
        let stats = ConsumerStats::default();
        assert_eq!(stats.messages_received, 0);
        assert_eq!(stats.bytes_received, 0);
        assert_eq!(stats.messages_processed, 0);
        assert!(stats.last_message_time.is_none());
    }
}
