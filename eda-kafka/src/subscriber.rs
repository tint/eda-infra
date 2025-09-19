//! Kafka 事件订阅器实现

use crate::config::KafkaConfig;
use crate::error::{KafkaError, KafkaResult};
use eda_core::prelude::*;
use futures::stream::StreamExt;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::message::Headers;
use rdkafka::{Message, TopicPartitionList};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, mpsc};
use tokio::time::interval;
use tracing::{debug, error, info, instrument, warn};

/// Kafka 事件订阅器
pub struct KafkaEventSubscriber {
    /// 内部消费者
    consumer: Arc<StreamConsumer>,
    /// 配置
    config: KafkaConfig,
    /// 订阅统计
    stats: SubscriberStats,
    /// 停止信号发送器
    shutdown_tx: Option<broadcast::Sender<()>>,
}

/// 订阅统计信息
#[derive(Debug, Default)]
struct SubscriberStats {
    /// 总接收消息数
    total_received: std::sync::atomic::AtomicU64,
    /// 成功处理数
    successful_processed: std::sync::atomic::AtomicU64,
    /// 失败处理数
    failed_processed: std::sync::atomic::AtomicU64,
    /// 提交偏移量次数
    offset_commits: std::sync::atomic::AtomicU64,
}

/// 订阅选项
#[derive(Debug, Clone)]
pub struct SubscribeOptions {
    /// 批处理大小
    pub batch_size: usize,
    /// 批处理超时
    pub batch_timeout: Duration,
    /// 自定义主题列表（覆盖配置中的主题）
    pub topics_override: Option<Vec<String>>,
    /// 从指定偏移量开始消费
    pub start_offset: Option<OffsetPosition>,
    /// 消息处理超时
    pub message_timeout: Duration,
    /// 启用自动提交偏移量
    pub enable_auto_commit: bool,
    /// 手动提交间隔
    pub commit_interval: Duration,
    /// 错误处理策略
    pub error_handling: ErrorHandlingStrategy,
}

/// 偏移量位置
#[derive(Debug, Clone)]
pub enum OffsetPosition {
    /// 从最早的偏移量开始
    Earliest,
    /// 从最新的偏移量开始
    Latest,
    /// 从指定的偏移量开始
    Offset(i64),
    /// 从指定的时间戳开始
    Timestamp(chrono::DateTime<chrono::Utc>),
}

/// 错误处理策略
#[derive(Debug, Clone)]
pub enum ErrorHandlingStrategy {
    /// 跳过错误消息并继续
    Skip,
    /// 重试处理失败的消息
    Retry {
        max_attempts: u32,
        backoff: Duration,
    },
    /// 将错误消息发送到死信队列
    DeadLetter { topic: String },
    /// 停止消费者
    Stop,
}

/// 消费的消息
#[derive(Debug, Clone)]
pub struct ConsumedMessage {
    /// 原始 Kafka 消息
    pub raw_message: MessageInfo,
    /// 解析后的事件
    pub event: SerializedEvent,
    /// 处理上下文
    pub context: MessageContext,
}

/// Kafka 消息信息
#[derive(Debug, Clone)]
pub struct MessageInfo {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub timestamp: Option<chrono::DateTime<chrono::Utc>>,
    pub key: Option<String>,
    pub headers: HashMap<String, String>,
}

/// 消息处理上下文
#[derive(Debug, Clone)]
pub struct MessageContext {
    pub consumer_group: Option<String>,
    pub processing_started: chrono::DateTime<chrono::Utc>,
    pub retry_count: u32,
}

/// 事件流
pub struct EventStream {
    receiver: mpsc::Receiver<KafkaResult<ConsumedMessage>>,
    _shutdown_tx: broadcast::Sender<()>,
}

impl Default for SubscribeOptions {
    fn default() -> Self {
        Self {
            batch_size: 100,
            batch_timeout: Duration::from_millis(100),
            topics_override: None,
            start_offset: None,
            message_timeout: Duration::from_secs(30),
            enable_auto_commit: true,
            commit_interval: Duration::from_secs(5),
            error_handling: ErrorHandlingStrategy::Skip,
        }
    }
}

impl SubscribeOptions {
    /// 创建新的订阅选项
    pub fn new() -> Self {
        Default::default()
    }

    /// 设置批处理配置
    pub fn with_batch_config(mut self, size: usize, timeout: Duration) -> Self {
        self.batch_size = size;
        self.batch_timeout = timeout;
        self
    }

    /// 设置主题覆盖
    pub fn with_topics_override(mut self, topics: Vec<String>) -> Self {
        self.topics_override = Some(topics);
        self
    }

    /// 设置起始偏移量
    pub fn with_start_offset(mut self, offset: OffsetPosition) -> Self {
        self.start_offset = Some(offset);
        self
    }

    /// 设置消息处理超时
    pub fn with_message_timeout(mut self, timeout: Duration) -> Self {
        self.message_timeout = timeout;
        self
    }

    /// 禁用自动提交
    pub fn with_manual_commit(mut self, commit_interval: Duration) -> Self {
        self.enable_auto_commit = false;
        self.commit_interval = commit_interval;
        self
    }

    /// 设置错误处理策略
    pub fn with_error_handling(mut self, strategy: ErrorHandlingStrategy) -> Self {
        self.error_handling = strategy;
        self
    }
}

impl KafkaEventSubscriber {
    /// 创建新的 Kafka 事件订阅器
    pub async fn new(config: KafkaConfig) -> KafkaResult<Self> {
        if config.consumer_group.is_none() {
            return Err(KafkaError::configuration(
                "Consumer group is required for subscriber",
            ));
        }

        let consumer_config = config.to_consumer_config()?;

        debug!("Creating Kafka consumer with config: {:?}", consumer_config);

        let consumer: StreamConsumer = consumer_config
            .create()
            .map_err(|e| KafkaError::client(format!("Failed to create Kafka consumer: {}", e)))?;

        let subscriber = Self {
            consumer: Arc::new(consumer),
            config,
            stats: SubscriberStats::default(),
            shutdown_tx: None,
        };

        // 验证连接
        subscriber
            .health_check()
            .await
            .map_err(|e| KafkaError::connection(format!("Failed to connect to Kafka: {}", e)))?;

        info!("Kafka event subscriber created successfully");
        Ok(subscriber)
    }

    /// 订阅事件流
    #[instrument(skip(self))]
    pub async fn subscribe(&mut self) -> KafkaResult<EventStream> {
        self.subscribe_with_options(SubscribeOptions::default())
            .await
    }

    /// 使用选项订阅事件流
    #[instrument(skip(self, options))]
    pub async fn subscribe_with_options(
        &mut self,
        options: SubscribeOptions,
    ) -> KafkaResult<EventStream> {
        // 确定要订阅的主题
        let topics = if let Some(ref topics_override) = options.topics_override {
            topics_override.clone()
        } else if let Some(ref topic) = self.config.topic {
            vec![topic.clone()]
        } else {
            return Err(KafkaError::configuration(
                "No topics specified in config or options",
            ));
        };

        // 订阅主题
        let topic_refs: Vec<&str> = topics.iter().map(|s| s.as_str()).collect();
        self.consumer
            .subscribe(&topic_refs)
            .map_err(|e| KafkaError::consumer(format!("Failed to subscribe to topics: {}", e)))?;

        info!("Subscribed to topics: {:?}", topics);

        // 设置起始偏移量（如果需要）
        if let Some(ref start_offset) = options.start_offset {
            self.set_start_offset(&topics, start_offset).await?;
        }

        // 创建停止信号
        let (shutdown_tx, _) = broadcast::channel(1);
        self.shutdown_tx = Some(shutdown_tx.clone());

        // 创建消息通道
        let (message_tx, message_rx) = mpsc::channel(options.batch_size * 2);

        // 启动消息处理任务
        let consumer_clone = self.consumer.clone();
        let stats_clone = Arc::clone(&Arc::new(SubscriberStats::default())); // 使用新的统计实例
        let shutdown_rx = shutdown_tx.subscribe();

        tokio::spawn(async move {
            Self::message_processing_loop(
                consumer_clone,
                stats_clone,
                message_tx,
                options,
                shutdown_rx,
            )
            .await;
        });

        Ok(EventStream {
            receiver: message_rx,
            _shutdown_tx: shutdown_tx,
        })
    }

    /// 消息处理循环
    async fn message_processing_loop(
        consumer: Arc<StreamConsumer>,
        stats: Arc<SubscriberStats>,
        message_tx: mpsc::Sender<KafkaResult<ConsumedMessage>>,
        options: SubscribeOptions,
        mut shutdown_rx: broadcast::Receiver<()>,
    ) {
        let mut commit_timer = interval(options.commit_interval);
        let mut message_stream = consumer.stream();

        info!("Starting message processing loop");

        loop {
            tokio::select! {
                // 处理关闭信号
                _ = shutdown_rx.recv() => {
                    info!("Received shutdown signal, stopping message processing");
                    break;
                }

                // 定期提交偏移量（如果禁用自动提交）
                _ = commit_timer.tick(), if !options.enable_auto_commit => {
                    if let Err(e) = consumer.commit_consumer_state(CommitMode::Async) {
                        warn!("Failed to commit consumer state: {}", e);
                    } else {
                        debug!("Consumer state committed");
                        stats.offset_commits.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                }

                // 处理新消息
                message_result = message_stream.next() => {
                    match message_result {
                        Some(Ok(kafka_message)) => {
                            stats.total_received.fetch_add(1, std::sync::atomic::Ordering::Relaxed);

                            match Self::process_kafka_message(kafka_message, &options).await {
                                Ok(consumed_message) => {
                                    stats.successful_processed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);

                                    if let Err(e) = message_tx.send(Ok(consumed_message)).await {
                                        warn!("Failed to send processed message: {}", e);
                                        break;
                                    }
                                }
                                Err(e) => {
                                    stats.failed_processed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);

                                    match options.error_handling {
                                        ErrorHandlingStrategy::Skip => {
                                            warn!("Skipping message due to error: {}", e);
                                        }
                                        ErrorHandlingStrategy::Stop => {
                                            error!("Stopping consumer due to error: {}", e);
                                            let _ = message_tx.send(Err(e)).await;
                                            break;
                                        }
                                        _ => {
                                            // 对于其他策略，发送错误到流中
                                            if let Err(send_err) = message_tx.send(Err(e)).await {
                                                warn!("Failed to send error message: {}", send_err);
                                                break;
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        Some(Err(e)) => {
                            warn!("Kafka consumer error: {}", e);
                            let kafka_error = KafkaError::from(e);
                            if let Err(send_err) = message_tx.send(Err(kafka_error)).await {
                                warn!("Failed to send kafka error: {}", send_err);
                                break;
                            }
                        }
                        None => {
                            info!("Kafka message stream ended");
                            break;
                        }
                    }
                }
            }
        }

        info!("Message processing loop ended");
    }

    /// 处理 Kafka 消息
    async fn process_kafka_message(
        kafka_message: rdkafka::message::BorrowedMessage<'_>,
        _options: &SubscribeOptions,
    ) -> KafkaResult<ConsumedMessage> {
        // 提取消息信息
        let message_info = MessageInfo {
            topic: kafka_message.topic().to_string(),
            partition: kafka_message.partition(),
            offset: kafka_message.offset(),
            timestamp: kafka_message
                .timestamp()
                .to_millis()
                .and_then(|millis| chrono::DateTime::from_timestamp_millis(millis)),
            key: kafka_message
                .key_view::<str>()
                .transpose()
                .map_err(|e| KafkaError::deserialization(format!("Invalid message key: {}", e)))?
                .map(|s| s.to_string()),
            headers: Self::extract_headers(&kafka_message),
        };

        // 解析消息载荷
        let payload = kafka_message
            .payload()
            .ok_or_else(|| KafkaError::deserialization("Empty message payload"))?;

        let event_envelope: serde_json::Value = serde_json::from_slice(payload).map_err(|e| {
            KafkaError::deserialization(format!("Failed to parse message JSON: {}", e))
        })?;

        // 构建序列化事件
        let event = SerializedEvent {
            event_id: event_envelope["event_id"]
                .as_str()
                .ok_or_else(|| KafkaError::deserialization("Missing event_id"))?
                .parse()
                .map_err(|e| {
                    KafkaError::deserialization(format!("Invalid event_id UUID: {}", e))
                })?,
            event_type: event_envelope["event_type"]
                .as_str()
                .ok_or_else(|| KafkaError::deserialization("Missing event_type"))?
                .to_string(),
            aggregate_id: event_envelope["aggregate_id"]
                .as_str()
                .ok_or_else(|| KafkaError::deserialization("Missing aggregate_id"))?
                .parse()
                .map_err(|e| {
                    KafkaError::deserialization(format!("Invalid aggregate_id UUID: {}", e))
                })?,
            sequence_number: event_envelope["sequence_number"]
                .as_u64()
                .ok_or_else(|| KafkaError::deserialization("Missing or invalid sequence_number"))?,
            timestamp: event_envelope["timestamp"]
                .as_str()
                .ok_or_else(|| KafkaError::deserialization("Missing timestamp"))?
                .parse()
                .map_err(|e| {
                    KafkaError::deserialization(format!("Invalid timestamp format: {}", e))
                })?,
            event_version: event_envelope["event_version"]
                .as_u64()
                .ok_or_else(|| KafkaError::deserialization("Missing or invalid event_version"))?
                as u32,
            data: event_envelope["data"].clone(),
            metadata: event_envelope["metadata"].as_object().and_then(|obj| {
                serde_json::from_value(serde_json::Value::Object(obj.clone())).ok()
            }),
        };

        let context = MessageContext {
            consumer_group: None, // 可以从配置中获取
            processing_started: chrono::Utc::now(),
            retry_count: 0,
        };

        Ok(ConsumedMessage {
            raw_message: message_info,
            event,
            context,
        })
    }

    /// 提取消息头部
    fn extract_headers(message: &rdkafka::message::BorrowedMessage<'_>) -> HashMap<String, String> {
        let mut headers = HashMap::new();

        if let Some(header_map) = message.headers() {
            for header in header_map.iter() {
                if let (Ok(key), Some(Ok(value))) = (
                    std::str::from_utf8(header.key.as_bytes()),
                    header.value.map(|v| std::str::from_utf8(v)),
                ) {
                    headers.insert(key.to_string(), value.to_string());
                }
            }
        }

        headers
    }

    /// 设置起始偏移量
    async fn set_start_offset(
        &self,
        topics: &[String],
        offset: &OffsetPosition,
    ) -> KafkaResult<()> {
        let mut topic_partition_list = TopicPartitionList::new();

        // 获取主题的分区信息
        let metadata = self
            .consumer
            .fetch_metadata(Some(&topics[0]), Duration::from_secs(10))
            .map_err(|e| KafkaError::client(format!("Failed to fetch topic metadata: {}", e)))?;

        for topic in topics {
            if let Some(topic_metadata) = metadata.topics().iter().find(|t| t.name() == topic) {
                for partition_metadata in topic_metadata.partitions() {
                    let partition_id = partition_metadata.id();

                    let offset_value = match offset {
                        OffsetPosition::Earliest => rdkafka::Offset::Beginning,
                        OffsetPosition::Latest => rdkafka::Offset::End,
                        OffsetPosition::Offset(o) => rdkafka::Offset::Offset(*o),
                        OffsetPosition::Timestamp(ts) => {
                            rdkafka::Offset::OffsetTail(ts.timestamp_millis())
                        }
                    };

                    topic_partition_list
                        .add_partition_offset(topic, partition_id, offset_value)
                        .map_err(|e| {
                            KafkaError::partition(format!("Failed to add partition offset: {}", e))
                        })?;
                }
            }
        }

        // 分配分区并设置偏移量
        self.consumer
            .assign(&topic_partition_list)
            .map_err(|e| KafkaError::consumer(format!("Failed to assign partitions: {}", e)))?;

        debug!("Set start offset for topics: {:?}", topics);
        Ok(())
    }

    /// 手动提交偏移量
    pub async fn commit(&self) -> KafkaResult<()> {
        self.consumer
            .commit_consumer_state(CommitMode::Sync)
            .map_err(|e| KafkaError::consumer(format!("Failed to commit consumer state: {}", e)))?;

        self.stats
            .offset_commits
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        debug!("Manual commit completed");
        Ok(())
    }

    /// 获取订阅统计信息
    pub fn get_stats(&self) -> SubscriberStatistics {
        SubscriberStatistics {
            total_received: self
                .stats
                .total_received
                .load(std::sync::atomic::Ordering::Relaxed),
            successful_processed: self
                .stats
                .successful_processed
                .load(std::sync::atomic::Ordering::Relaxed),
            failed_processed: self
                .stats
                .failed_processed
                .load(std::sync::atomic::Ordering::Relaxed),
            offset_commits: self
                .stats
                .offset_commits
                .load(std::sync::atomic::Ordering::Relaxed),
        }
    }

    /// 健康检查
    async fn health_check(&self) -> KafkaResult<()> {
        // 获取集群元数据以验证连接
        let metadata = self
            .consumer
            .fetch_metadata(None, Duration::from_secs(10))
            .map_err(|e| KafkaError::connection(format!("Failed to fetch metadata: {}", e)))?;

        if metadata.brokers().is_empty() {
            return Err(KafkaError::connection("No brokers available"));
        }

        debug!("Connected to {} brokers", metadata.brokers().len());
        Ok(())
    }

    /// 停止订阅
    pub fn stop(&mut self) -> KafkaResult<()> {
        if let Some(shutdown_tx) = &self.shutdown_tx {
            shutdown_tx
                .send(())
                .map_err(|_| KafkaError::internal("Failed to send shutdown signal"))?;
        }
        Ok(())
    }
}

impl EventStream {
    /// 异步接收下一个消息
    pub async fn next(&mut self) -> Option<KafkaResult<ConsumedMessage>> {
        self.receiver.recv().await
    }

    /// 尝试接收消息（非阻塞）
    pub fn try_next(
        &mut self,
    ) -> Result<Option<KafkaResult<ConsumedMessage>>, mpsc::error::TryRecvError> {
        self.receiver.try_recv().map(Some)
    }

    /// 将事件流转换为异步迭代器
    pub fn into_stream(self) -> impl futures::Stream<Item = KafkaResult<ConsumedMessage>> {
        futures::stream::unfold(self, |mut stream| async move {
            stream.next().await.map(|item| (item, stream))
        })
    }
}

/// 订阅统计信息
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct SubscriberStatistics {
    pub total_received: u64,
    pub successful_processed: u64,
    pub failed_processed: u64,
    pub offset_commits: u64,
}

#[async_trait::async_trait]
impl HealthCheck for KafkaEventSubscriber {
    async fn health_check(&self) -> HealthStatus {
        match self.health_check().await {
            Ok(_) => {
                let stats = self.get_stats();
                let details = serde_json::json!({
                    "consumer_group": self.config.consumer_group,
                    "total_received": stats.total_received,
                    "successful_processed": stats.successful_processed,
                    "failed_processed": stats.failed_processed,
                    "offset_commits": stats.offset_commits,
                });

                let mut status = HealthStatus::healthy("KafkaEventSubscriber");
                status.details = Some(details);

                // 如果失败率过高，标记为降级
                if stats.total_received > 0 {
                    let failure_rate = stats.failed_processed as f64 / stats.total_received as f64;
                    if failure_rate > 0.1 {
                        status.status = HealthState::Degraded;
                        status.message =
                            Some(format!("High failure rate: {:.2}%", failure_rate * 100.0));
                    }
                }

                status
            }
            Err(e) => HealthStatus::unhealthy("KafkaEventSubscriber", &e.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_subscribe_options_builder() {
        let options = SubscribeOptions::new()
            .with_batch_config(50, Duration::from_millis(200))
            .with_topics_override(vec!["test-topic".to_string()])
            .with_start_offset(OffsetPosition::Earliest)
            .with_message_timeout(Duration::from_secs(60))
            .with_manual_commit(Duration::from_secs(10));

        assert_eq!(options.batch_size, 50);
        assert_eq!(options.batch_timeout, Duration::from_millis(200));
        assert_eq!(
            options.topics_override,
            Some(vec!["test-topic".to_string()])
        );
        assert_eq!(options.message_timeout, Duration::from_secs(60));
        assert!(!options.enable_auto_commit);
        assert_eq!(options.commit_interval, Duration::from_secs(10));
    }

    #[test]
    fn test_error_handling_strategy() {
        let retry_strategy = ErrorHandlingStrategy::Retry {
            max_attempts: 5,
            backoff: Duration::from_millis(500),
        };

        match retry_strategy {
            ErrorHandlingStrategy::Retry {
                max_attempts,
                backoff,
            } => {
                assert_eq!(max_attempts, 5);
                assert_eq!(backoff, Duration::from_millis(500));
            }
            _ => panic!("Expected retry strategy"),
        }
    }

    // 注意：实际的 Kafka 集成测试需要运行的 Kafka 实例
    // 这里我们只测试配置和辅助函数
}
