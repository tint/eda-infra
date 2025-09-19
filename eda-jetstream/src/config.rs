//! # NATS JetStream 配置管理
//!
//! 本模块提供 NATS JetStream 的完整配置体系，包括连接、流、消费者和拉取选项的配置。
//! JetStream 是 NATS 的持久化消息流平台，适合构建事件溯源和事件驱动架构。
//!
//! ## 设计理念
//!
//! ### 1. 分层配置架构
//!
//! **为什么采用分层设计？**
//! - **职责分离**: 每层负责不同的配置关注点（连接 -> 流 -> 消费者 -> 拉取选项）
//! - **可重用性**: 同一连接配置可用于多个流，同一流配置可用于多个消费者
//! - **可维护性**: 修改某层配置不影响其他层，便于调优和故障排查
//! - **渐进式配置**: 可以从简单配置开始，根据需要逐步细化
//!
//! ### 2. JetStream 核心概念映射
//!
//! **Stream（流）**: 消息的持久化存储，类似于 Kafka 的 Topic
//! - 定义消息的生命周期（保留时间、最大消息数等）
//! - 支持多种存储后端（内存、文件）
//! - 提供消息去重和分区能力
//!
//! **Consumer（消费者）**: 消息消费的抽象，定义如何读取流中的消息
//! - 支持持久化和临时消费者
//! - 提供多种投递策略（从头开始、从最新、从指定位置）
//! - 支持消息确认和重试机制
//!
//! **Pull Consumer（拉取消费者）**: 客户端主动拉取消息的模式
//! - 适合批量处理场景
//! - 提供更好的流量控制
//! - 支持多实例负载均衡

use async_nats::jetstream::{
    consumer::{AckPolicy, DeliverPolicy, ReplayPolicy},
    stream::{DiscardPolicy, RetentionPolicy, StorageType},
};
use chrono::{Duration, Utc};
use serde::{Deserialize, Serialize};
use std::time::Duration as StdDuration;

/// # NATS JetStream 主配置
///
/// **设计原则**: 统一的配置入口，将所有必要的配置集中管理
///
/// ## 配置层次结构
///
/// ```text
/// JetStreamConfig
/// |-- server_urls     # NATS cluster URLs
/// |-- connection      # Connection config (auth, timeout, reconnect)
/// |-- stream          # Stream definition (storage, retention, subjects)
/// |-- consumer        # Consumer config (deliver policy, ack mechanism)
/// +-- pull_options    # Pull mode specific params (batch size, timeout)
/// ```
///
/// ## 使用示例
///
/// ```rust
/// use eda_jetstream::JetStreamConfig;
///
/// // 简单配置（使用默认值）
/// let config = JetStreamConfig::new("nats://localhost:4222")
///     .with_stream("events")
///     .with_consumer("processor");
///
/// // 生产环境配置
/// let prod_config = JetStreamConfig::new("nats://nats1:4222,nats2:4222,nats3:4222")
///     .with_stream("prod-events")
///     .with_consumer("prod-processor")
///     .with_creds_file("/path/to/nats.creds")
///     .with_batch_size(500);
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JetStreamConfig {
    /// NATS 服务器 URL 列表
    ///
    /// **设计考虑**: 为什么使用列表？
    /// - **高可用性**: 支持多个 NATS 服务器，客户端自动切换
    /// - **负载均衡**: 客户端会随机选择服务器连接
    /// - **地域亲和性**: 可以按地理位置排列服务器
    ///
    /// 格式示例:
    /// - 单机: `["nats://localhost:4222"]`
    /// - 集群: `["nats://nats1:4222", "nats://nats2:4222", "nats://nats3:4222"]`
    /// - TLS: `["tls://nats.example.com:4222"]`
    pub server_urls: Vec<String>,

    /// 连接相关配置
    ///
    /// 包括认证信息、超时参数、重连策略等，
    /// 这些配置影响 NATS 客户端的连接行为
    pub connection: ConnectionConfig,

    /// JetStream 流配置
    ///
    /// 定义消息流的存储特性和生命周期策略，
    /// 这是 JetStream 的核心概念，相当于 Kafka 的 Topic
    pub stream: StreamConfiguration,

    /// 消费者配置
    ///
    /// 定义如何从流中读取消息，包括投递策略、
    /// 确认机制、重试策略等
    pub consumer: ConsumerConfiguration,

    /// 拉取消费者专用选项
    ///
    /// 针对拉取模式的特定优化，如批处理大小、
    /// 超时设置等，这些参数影响性能和延迟
    pub pull_options: PullConsumerOptions,
}

/// # NATS 连接配置
///
/// **设计目标**: 提供健壮可靠的 NATS 连接，并支持生产环境的各种认证方式
///
/// ## 连接管理策略
///
/// **为什么需要复杂的连接管理？**
/// 1. **网络可靠性**: 分布式环境中网络中断不可避免
/// 2. **服务可用性**: NATS 服务器可能重启或维护
/// 3. **性能优化**: 合理的超时和重连参数可以提高响应速度
/// 4. **资源控制**: 防止连接泄漏和雪崩效应
///
/// ## 认证方式选择
///
/// - **Token**: 适合开发环境，简单但安全性低
/// - **用户名/密码**: 传统方式，适合内部系统
/// - **JWT + NKey**: 高安全性，适合生产环境和多租户场景
/// - **Credentials 文件**: 最佳实践，支持证书轮转和权限管理
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionConfig {
    /// 连接名称（可选）
    ///
    /// 用于识别和调试，在 NATS 监控工具中显示。
    /// 建议命名规则：`{service}-{instance}-{env}`
    /// 例如：`user-service-001-prod`
    pub name: Option<String>,

    /// 认证凭据（可选）
    ///
    /// 支持多种认证方式，根据安全要求选择合适的方式。
    /// `None` 表示使用匿名访问（仅适用于开发环境）
    pub credentials: Option<Credentials>,

    /// 连接超时
    ///
    /// **调优建议**:
    /// - 开发环境: 5-10 秒
    /// - 生产环境: 3-5 秒（快速失败，避免堆积）
    /// - 高延迟网络: 15-30 秒
    pub connect_timeout: StdDuration,

    /// 请求超时
    ///
    /// 单个 RPC 请求的最大等待时间。过短会导致请求失败，
    /// 过长会影响系统响应性。需根据业务复杂度调整。
    pub request_timeout: StdDuration,

    /// Ping 间隔
    ///
    /// 用于检测连接是否正常。过短会增加网络开销，
    /// 过长会延迟发现连接问题。默认 2 分钟是个平衡值。
    pub ping_interval: StdDuration,

    /// 最大重连次数
    ///
    /// **重连策略考虑**:
    /// - `None`: 无限重连（不推荐，可能导致资源泄漏）
    /// - `Some(n)`: 重连 n 次后放弃，适合大部分场景
    /// - 建议值: 10-60，根据系统容错要求调整
    pub max_reconnects: Option<usize>,

    /// 重连延迟
    ///
    /// 两次重连尝试之间的等待时间。客户端会使用指数退研算法，
    /// 这个值是基础延迟。过短会导致“雷击”效应，过长会影响恢复速度。
    pub reconnect_delay: StdDuration,
}

/// Authentication credentials
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Credentials {
    /// User token
    pub token: Option<String>,

    /// Username and password
    pub user_pass: Option<UserPass>,

    /// JWT and NKey
    pub jwt_nkey: Option<JwtNKey>,

    /// Credentials file path
    pub creds_file: Option<String>,
}

/// Username and password authentication
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UserPass {
    pub username: String,
    pub password: String,
}

/// JWT and NKey authentication
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JwtNKey {
    pub jwt: String,
    pub nkey: String,
}

/// Stream configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamConfiguration {
    /// Stream name
    pub name: String,

    /// Subject patterns that the stream listens to
    pub subjects: Vec<String>,

    /// Stream description
    pub description: Option<String>,

    /// Maximum number of messages in the stream
    pub max_messages: Option<i64>,

    /// Maximum age of messages in the stream
    pub max_age: Option<Duration>,

    /// Maximum size of the stream in bytes
    pub max_bytes: Option<i64>,

    /// Storage type (file or memory)
    pub storage_type: StreamStorageType,

    /// Number of stream replicas
    pub replicas: usize,

    /// Message retention policy
    pub retention: StreamRetention,

    /// Discard policy when limits are reached
    pub discard_policy: StreamDiscardPolicy,

    /// Duplicate window for message deduplication
    pub duplicate_window: Option<StdDuration>,
}

/// Consumer configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConsumerConfiguration {
    /// Consumer name (durable name)
    pub name: String,

    /// Consumer description
    pub description: Option<String>,

    /// Delivery policy
    pub deliver_policy: ConsumerDeliverPolicy,

    /// Acknowledgment policy
    pub ack_policy: ConsumerAckPolicy,

    /// Acknowledgment wait time
    pub ack_wait: StdDuration,

    /// Maximum delivery attempts
    pub max_deliver: Option<usize>,

    /// Filter subject
    pub filter_subject: Option<String>,

    /// Replay policy
    pub replay_policy: ConsumerReplayPolicy,

    /// Rate limit in messages per second
    pub rate_limit: Option<u64>,

    /// Sample frequency for sampling
    pub sample_freq: Option<String>,

    /// Maximum waiting requests
    pub max_waiting: Option<usize>,

    /// Maximum acknowledgments pending
    pub max_ack_pending: Option<usize>,

    /// Flow control
    pub flow_control: bool,

    /// Idle heartbeat
    pub idle_heartbeat: Option<StdDuration>,
}

/// Pull consumer specific options
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PullConsumerOptions {
    /// Batch size for pull requests
    pub batch_size: usize,

    /// Maximum wait time for pull requests
    pub max_wait: StdDuration,

    /// Expires time for pull requests
    pub expires: Option<StdDuration>,

    /// No wait mode - return immediately if no messages
    pub no_wait: bool,

    /// Maximum bytes per batch
    pub max_bytes: Option<usize>,

    /// Idle heartbeat interval for long-running pulls
    pub idle_heartbeat: Option<StdDuration>,
}

/// Stream storage types
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum StreamStorageType {
    File,
    Memory,
}

/// Stream retention policies
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum StreamRetention {
    Limits,
    Interest,
    WorkQueue,
}

/// Stream discard policies
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum StreamDiscardPolicy {
    Old,
    New,
}

/// Consumer delivery policies
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ConsumerDeliverPolicy {
    All,
    Last,
    New,
    ByStartSequence(u64),
    ByStartTime(chrono::DateTime<Utc>),
    LastPerSubject,
}

/// Consumer acknowledgment policies
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ConsumerAckPolicy {
    None,
    All,
    Explicit,
}

/// Consumer replay policies
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ConsumerReplayPolicy {
    Instant,
    Original,
}

impl JetStreamConfig {
    /// Create a new JetStream configuration with default values
    pub fn new<S: Into<String>>(server_url: S) -> Self {
        Self {
            server_urls: vec![server_url.into()],
            connection: ConnectionConfig::default(),
            stream: StreamConfiguration::default(),
            consumer: ConsumerConfiguration::default(),
            pull_options: PullConsumerOptions::default(),
        }
    }

    /// Set multiple server URLs
    pub fn with_servers(mut self, urls: Vec<String>) -> Self {
        self.server_urls = urls;
        self
    }

    /// Set connection configuration
    pub fn with_connection(mut self, connection: ConnectionConfig) -> Self {
        self.connection = connection;
        self
    }

    /// Set stream name
    pub fn with_stream<S: Into<String>>(mut self, name: S) -> Self {
        self.stream.name = name.into();
        self
    }

    /// Set stream subjects
    pub fn with_subjects(mut self, subjects: Vec<String>) -> Self {
        self.stream.subjects = subjects;
        self
    }

    /// Set a single subject
    pub fn with_subject<S: Into<String>>(mut self, subject: S) -> Self {
        self.stream.subjects = vec![subject.into()];
        self
    }

    /// Set consumer name
    pub fn with_consumer<S: Into<String>>(mut self, name: S) -> Self {
        self.consumer.name = name.into();
        self
    }

    /// Set pull batch size
    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.pull_options.batch_size = batch_size;
        self
    }

    /// Set authentication token
    pub fn with_token<S: Into<String>>(mut self, token: S) -> Self {
        self.connection.credentials = Some(Credentials {
            token: Some(token.into()),
            user_pass: None,
            jwt_nkey: None,
            creds_file: None,
        });
        self
    }

    /// Set username and password authentication
    pub fn with_user_pass<U: Into<String>, P: Into<String>>(
        mut self,
        username: U,
        password: P,
    ) -> Self {
        self.connection.credentials = Some(Credentials {
            token: None,
            user_pass: Some(UserPass {
                username: username.into(),
                password: password.into(),
            }),
            jwt_nkey: None,
            creds_file: None,
        });
        self
    }

    /// Set credentials file path
    pub fn with_creds_file<S: Into<String>>(mut self, path: S) -> Self {
        self.connection.credentials = Some(Credentials {
            token: None,
            user_pass: None,
            jwt_nkey: None,
            creds_file: Some(path.into()),
        });
        self
    }

    /// Validate the configuration
    pub fn validate(&self) -> Result<(), String> {
        if self.server_urls.is_empty() {
            return Err("At least one server URL is required".to_string());
        }

        if self.stream.name.is_empty() {
            return Err("Stream name is required".to_string());
        }

        if self.stream.subjects.is_empty() {
            return Err("At least one stream subject is required".to_string());
        }

        if self.consumer.name.is_empty() {
            return Err("Consumer name is required".to_string());
        }

        if self.pull_options.batch_size == 0 {
            return Err("Pull batch size must be greater than 0".to_string());
        }

        Ok(())
    }
}

impl Default for ConnectionConfig {
    fn default() -> Self {
        Self {
            name: None,
            credentials: None,
            connect_timeout: StdDuration::from_secs(10),
            request_timeout: StdDuration::from_secs(10),
            ping_interval: StdDuration::from_secs(120),
            max_reconnects: Some(60),
            reconnect_delay: StdDuration::from_secs(2),
        }
    }
}

impl Default for StreamConfiguration {
    fn default() -> Self {
        Self {
            name: "events".to_string(),
            subjects: vec!["events.>".to_string()],
            description: None,
            max_messages: None,
            max_age: None,
            max_bytes: None,
            storage_type: StreamStorageType::File,
            replicas: 1,
            retention: StreamRetention::Limits,
            discard_policy: StreamDiscardPolicy::Old,
            duplicate_window: None,
        }
    }
}

impl Default for ConsumerConfiguration {
    fn default() -> Self {
        Self {
            name: "consumer".to_string(),
            description: None,
            deliver_policy: ConsumerDeliverPolicy::All,
            ack_policy: ConsumerAckPolicy::Explicit,
            ack_wait: StdDuration::from_secs(30),
            max_deliver: Some(3),
            filter_subject: None,
            replay_policy: ConsumerReplayPolicy::Instant,
            rate_limit: None,
            sample_freq: None,
            max_waiting: None,
            max_ack_pending: Some(1000),
            flow_control: true,
            idle_heartbeat: Some(StdDuration::from_secs(30)),
        }
    }
}

impl Default for PullConsumerOptions {
    fn default() -> Self {
        Self {
            batch_size: 100,
            max_wait: StdDuration::from_secs(5),
            expires: Some(StdDuration::from_secs(30)),
            no_wait: false,
            max_bytes: None,
            idle_heartbeat: Some(StdDuration::from_secs(30)),
        }
    }
}

// Conversion functions to async-nats types
impl From<StreamStorageType> for StorageType {
    fn from(storage_type: StreamStorageType) -> Self {
        match storage_type {
            StreamStorageType::File => StorageType::File,
            StreamStorageType::Memory => StorageType::Memory,
        }
    }
}

impl From<StreamRetention> for RetentionPolicy {
    fn from(retention: StreamRetention) -> Self {
        match retention {
            StreamRetention::Limits => RetentionPolicy::Limits,
            StreamRetention::Interest => RetentionPolicy::Interest,
            StreamRetention::WorkQueue => RetentionPolicy::WorkQueue,
        }
    }
}

impl From<StreamDiscardPolicy> for DiscardPolicy {
    fn from(discard_policy: StreamDiscardPolicy) -> Self {
        match discard_policy {
            StreamDiscardPolicy::Old => DiscardPolicy::Old,
            StreamDiscardPolicy::New => DiscardPolicy::New,
        }
    }
}

impl From<ConsumerDeliverPolicy> for DeliverPolicy {
    fn from(deliver_policy: ConsumerDeliverPolicy) -> Self {
        match deliver_policy {
            ConsumerDeliverPolicy::All => DeliverPolicy::All,
            ConsumerDeliverPolicy::Last => DeliverPolicy::Last,
            ConsumerDeliverPolicy::New => DeliverPolicy::New,
            ConsumerDeliverPolicy::ByStartSequence(seq) => DeliverPolicy::ByStartSequence {
                start_sequence: seq,
            },
            ConsumerDeliverPolicy::ByStartTime(time) => {
                let offset_time = time::OffsetDateTime::from_unix_timestamp(time.timestamp())
                    .unwrap_or_else(|_| time::OffsetDateTime::now_utc());
                DeliverPolicy::ByStartTime {
                    start_time: offset_time,
                }
            }
            ConsumerDeliverPolicy::LastPerSubject => DeliverPolicy::LastPerSubject,
        }
    }
}

impl From<ConsumerAckPolicy> for AckPolicy {
    fn from(ack_policy: ConsumerAckPolicy) -> Self {
        match ack_policy {
            ConsumerAckPolicy::None => AckPolicy::None,
            ConsumerAckPolicy::All => AckPolicy::All,
            ConsumerAckPolicy::Explicit => AckPolicy::Explicit,
        }
    }
}

impl From<ConsumerReplayPolicy> for ReplayPolicy {
    fn from(replay_policy: ConsumerReplayPolicy) -> Self {
        match replay_policy {
            ConsumerReplayPolicy::Instant => ReplayPolicy::Instant,
            ConsumerReplayPolicy::Original => ReplayPolicy::Original,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_jetstream_config_builder() {
        let config = JetStreamConfig::new("nats://localhost:4222")
            .with_stream("test-stream")
            .with_subject("test.>")
            .with_consumer("test-consumer")
            .with_batch_size(50)
            .with_token("test-token");

        assert_eq!(config.server_urls, vec!["nats://localhost:4222"]);
        assert_eq!(config.stream.name, "test-stream");
        assert_eq!(config.stream.subjects, vec!["test.>"]);
        assert_eq!(config.consumer.name, "test-consumer");
        assert_eq!(config.pull_options.batch_size, 50);

        if let Some(creds) = config.connection.credentials {
            assert_eq!(creds.token, Some("test-token".to_string()));
        }
    }

    #[test]
    fn test_config_validation() {
        let mut config = JetStreamConfig::new("nats://localhost:4222");
        assert!(config.validate().is_ok());

        // Test empty stream name
        config.stream.name = "".to_string();
        assert!(config.validate().is_err());

        // Test empty subjects
        config.stream.name = "test".to_string();
        config.stream.subjects = vec![];
        assert!(config.validate().is_err());

        // Test empty consumer name
        config.stream.subjects = vec!["test.>".to_string()];
        config.consumer.name = "".to_string();
        assert!(config.validate().is_err());

        // Test zero batch size
        config.consumer.name = "test".to_string();
        config.pull_options.batch_size = 0;
        assert!(config.validate().is_err());
    }
}
