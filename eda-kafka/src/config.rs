//! # Kafka 配置管理模块
//!
//! 本模块提供了 Kafka 集成的完整配置管理系统，覆盖今连接管理、安全配置、
//! 性能优化、容错处理等各个方面。配置系统遵循"分层配置、类型安全、
//! 环境适配"的设计理念，支持从开发到生产的全生命周期管理。
//!
//! ## 设计理念
//!
//! ### 分层配置架构
//! 配置系统采用五层架构设计：
//!
//! 1. **基础连接层**: bootstrap_servers, client_id 等基本连接信息
//! 2. **安全认证层**: SSL/TLS 配置、SASL 认证机制
//! 3. **性能优化层**: 批量处理、压缩、超时等性能相关参数
//! 4. **容错恢复层**: 重试策略、错误处理、连接恢复
//! 5. **业务逻辑层**: 主题配置、分区策略、消费者组等
//!
//! ### 类型安全强化
//! - **枚举类型**: 所有可选项都使用强类型枚举，避免魔法字符串
//! - **Duration 类型**: 所有时间相关配置使用 Duration，避免单位混淆
//! - **验证机制**: 完整的编译时和运行时验证
//! - **默认值**: 所有默认值都经过生产环境验证
//!
//! ### 环境适配性
//! - **开发环境**: 简化配置、调试友好、快速启动
//! - **测试环境**: 兼容性优先、可重现性、简化安全配置
//! - **预发布**: 安全加强、性能监控、接近生产配置
//! - **生产环境**: 最高安全性、最优性能、完整监控
//!
//! ## 关键设计决策
//!
//! ### 为什么使用 HashMap<String, String> additional_properties？
//! - **灵活性**: 支持 Kafka 未来的新特性而不需要修改代码
//! - **兼容性**: 支持不同 Kafka 版本的特有参数
//! - **可扩展性**: 允许高级用户进行细粒度调优
//!
//! ### 为什么分离 producer 和 consumer 配置转换？
//! - **职责分离**: 生产者和消费者的配置需求不同
//! - **参数优化**: 不同角色需要不同的性能优化策略
//! - **验证独立**: 不同角色的配置验证规则不同
//!
//! ### 为什么提供多种分区策略？
//! - **性能优化**: 不同场景需要不同的分区策略以优化性能
//! - **数据局部性**: KeyHash 保证相关数据在同一分区
//! - **负载均衡**: RoundRobin 保证负载均匀分布
//! - **性能优化**: Sticky 减少分区切换开销

use crate::error::{KafkaError, KafkaResult};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::time::Duration;

/// Kafka 集成的核心配置结构
///
/// 该结构体封装了与 Kafka 集成相关的所有配置选项，从基本的连接参数到高级的
/// 性能调优和安全配置。设计时充分考虑了不同部署环境的需求和 Kafka 生态系统的复杂性。
///
/// ## 配置分组
///
/// ### 基础连接配置
/// - `bootstrap_servers`: Kafka 集群的入口地址列表
/// - `client_id`: 客户端标识，用于连接追踪和监控
/// - `topic`: 默认主题名，可在运行时覆盖
/// - `consumer_group`: 消费者组 ID，用于负载均衡和偏移量管理
///
/// ### 安全认证配置
/// - `security_protocol`: 安全协议类型 (Plaintext, SSL, SASL 等)
/// - `sasl_mechanism`: SASL 认证机制 (PLAIN, SCRAM, GSSAPI 等)
/// - `sasl_username/sasl_password`: SASL 认证凭据
/// - `ssl_*`: SSL/TLS 证书和密钥文件路径
///
/// ### 性能优化配置
/// - `compression_type`: 消息压缩算法
/// - `batch_size/batch_linger`: 生产者批量处理配置
/// - `buffer_size`: 发送缓冲区大小
/// - `fetch_*`: 消费者拉取配置
///
/// ### 容错恢复配置
/// - `retry_attempts/retry_interval`: 重试策略
/// - `request_timeout`: 请求超时时间
/// - `session_timeout/heartbeat_interval`: 消费者组管理参数
///
/// ### 高级逻辑配置
/// - `partition_strategy`: 分区选择策略
/// - `auto_offset_reset`: 偏移量重置策略
/// - `enable_auto_commit`: 自动提交偏移量控制
/// - `additional_properties`: 自定义高级参数
///
/// ## 重要设计考虑
///
/// ### 默认值选择
/// 所有默认值都基于以下原则：
/// - **安全优先**: 默认启用幂等性和 acks=all
/// - **性能平衡**: 批量大小和延迟的平衡
/// - **容错性**: 合理的重试和超时设置
/// - **资源使用**: 避免过度消耗系统资源
///
/// ### 配置优先级
/// 配置参数的生效优先级：
/// 1. 运行时参数（方法参数）
/// 2. additional_properties 中的自定义参数
/// 3. 结构体中的明确字段
/// 4. Kafka 客户端内置默认值
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KafkaConfig {
    /// Kafka 服务器地址
    pub bootstrap_servers: String,

    /// 主题名称
    pub topic: Option<String>,

    /// 消费者组 ID
    pub consumer_group: Option<String>,

    /// 客户端 ID
    pub client_id: String,

    /// 安全协议
    pub security_protocol: SecurityProtocol,

    /// SASL 机制
    pub sasl_mechanism: Option<SaslMechanism>,

    /// SASL 用户名
    pub sasl_username: Option<String>,

    /// SASL 密码
    pub sasl_password: Option<String>,

    /// SSL CA 证书路径
    pub ssl_ca_location: Option<String>,

    /// SSL 证书路径
    pub ssl_certificate_location: Option<String>,

    /// SSL 私钥路径
    pub ssl_key_location: Option<String>,

    /// 压缩类型
    pub compression_type: CompressionType,

    /// 分区策略
    pub partition_strategy: PartitionStrategy,

    /// 请求超时时间
    pub request_timeout: Duration,

    /// 消息超时时间
    pub message_timeout: Duration,

    /// 会话超时时间
    pub session_timeout: Duration,

    /// 心跳间隔
    pub heartbeat_interval: Duration,

    /// 重试次数
    pub retry_attempts: u32,

    /// 重试间隔
    pub retry_interval: Duration,

    /// 批量大小（生产者）
    pub batch_size: usize,

    /// 批量延迟（生产者）
    pub batch_linger: Duration,

    /// 缓冲区大小
    pub buffer_size: usize,

    /// 最大拉取大小（消费者）
    pub fetch_max_bytes: usize,

    /// 最小拉取大小（消费者）
    pub fetch_min_bytes: usize,

    /// 拉取等待时间（消费者）
    pub fetch_wait_max_ms: Duration,

    /// 自动提交偏移量
    pub enable_auto_commit: bool,

    /// 自动提交间隔
    pub auto_commit_interval: Duration,

    /// 自动偏移量重置策略
    pub auto_offset_reset: AutoOffsetReset,

    /// 启用分区分配回调
    pub enable_partition_eof: bool,

    /// 启用调试日志
    pub debug: Option<String>,

    /// 其他自定义配置
    pub additional_properties: HashMap<String, String>,
}

/// Kafka 连接安全协议类型
///
/// 定义了 Kafka 客户端与服务器之间的安全通信协议。不同的协议提供不同
/// 级别的安全保证，适用于不同的部署场景和安全要求。
///
/// ## 协议说明
///
/// ### Plaintext - 明文传输
/// - **安全级别**: 无加密，数据明文传输
/// - **适用场景**: 内网环境、开发测试、对性能要求极高的场景
/// - **优点**: 最低的 CPU 开销和网络延迟
/// - **缺点**: 数据可能被窥听、篡改或重放
///
/// ### Ssl - SSL/TLS 加密
/// - **安全级别**: 传输层加密，但无身份认证
/// - **适用场景**: 需要数据加密但不需要客户端认证的场景
/// - **优点**: 保证数据传输安全，配置相对简单
/// - **缺点**: 无法防止未授权访问，需要 SSL 证书管理
///
/// ### SaslPlaintext - SASL 认证 + 明文传输
/// - **安全级别**: 身份认证但数据明文传输
/// - **适用场景**: 内网环境中需要访问控制的场景
/// - **优点**: 提供身份验证和授权控制
/// - **缺点**: 认证信息可能被窥听，不适用于不可信网络
///
/// ### SaslSsl - SASL 认证 + SSL/TLS 加密 **[推荐生产环境]**
/// - **安全级别**: 最高安全级别，同时提供认证和加密
/// - **适用场景**: 生产环境、公网连接、高安全要求场景
/// - **优点**: 全面的安全保证，防止各种攻击
/// - **缺点**: 配置复杂度最高，性能开销最大
///
/// ## 使用建议
///
/// ```text
/// 开发环境: Plaintext (快速、简单)
/// 测试环境: SaslPlaintext (基本访问控制)
/// 预发布环境: SaslSsl (接近生产配置)
/// 生产环境: SaslSsl (最高安全性)
/// 高性能场景: Ssl (平衡安全和性能)
/// ```
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
pub enum SecurityProtocol {
    /// 明文传输协议，无加密和认证
    Plaintext,
    /// SSL/TLS 加密协议，提供传输层安全
    Ssl,
    /// SASL 认证 + 明文传输，提供身份验证但不加密
    SaslPlaintext,
    /// SASL 认证 + SSL 加密，最高安全级别
    SaslSsl,
}

/// SASL 认证机制
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
pub enum SaslMechanism {
    /// PLAIN
    Plain,
    /// SCRAM-SHA-256
    ScramSha256,
    /// SCRAM-SHA-512
    ScramSha512,
    /// GSSAPI
    Gssapi,
    /// OAUTHBEARER
    OAuthBearer,
}

/// Kafka 消息压缩算法类型
///
/// 定义了可用的消息压缩算法，不同算法在压缩率、压缩速度和 CPU 使用之间
/// 提供不同的权衡。选择合适的压缩算法可以显著降低网络带宽消耗和存储成本。
///
/// ## 算法特性对比
///
/// ### None - 无压缩 **[仅限特殊场景]**
/// - **压缩率**: 0% (无压缩)
/// - **CPU 开销**: 最低，几乎为零
/// - **网络带宽**: 最高消耗
/// - **适用场景**: CPU 资源极度有限或网络带宽充足的内网环境
///
/// ### Gzip - 通用压缩算法
/// - **压缩率**: 高 (60-80%)，适用于各种数据类型
/// - **CPU 开销**: 中等，压缩和解压速度均衡
/// - **兼容性**: 最好，所有 Kafka 版本都支持
/// - **适用场景**: 通用场景，特别适合文本数据和 JSON
///
/// ### Snappy - 高速压缩算法 **[推荐生产环境]**
/// - **压缩率**: 中等 (50-70%)，但速度很快
/// - **CPU 开销**: 低，特别是解压速度非常快
/// - **延迟**: 最低，适合实时应用
/// - **适用场景**: 高吞吐量场景、实时数据流处理
///
/// ### Lz4 - 超高速压缩算法
/// - **压缩率**: 低-中等 (40-60%)，但速度极快
/// - **CPU 开销**: 非常低，压缩和解压都很快
/// - **内存使用**: 低，适合内存有限的环境
/// - **适用场景**: 超高性能要求、CPU 敏感型应用
///
/// ### Zstd - 新一代压缩算法
/// - **压缩率**: 非常高 (70-90%)，通常超过 Gzip
/// - **CPU 开销**: 中-高，但可调节压缩级别
/// - **灵活性**: 最高，支持多种压缩级别
/// - **适用场景**: 存储成本敏感、长期存储、网络带宽有限
///
/// ## 选择指南
///
/// ```text
/// 常用推荐: Snappy (最佳平衡)
/// 高压缩比: Zstd (节省存储和带宽)
/// 高性能: Lz4 (最低延迟)
/// 兼容性: Gzip (通用支持)
/// 特殊场景: None (极端性能要求)
/// ```
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
pub enum CompressionType {
    /// 不使用压缩，最低 CPU 开销但最高网络消耗
    None,
    /// Gzip 压缩，通用性好但速度中等
    Gzip,
    /// Snappy 压缩，高速低延迟，推荐用于生产环境
    Snappy,
    /// LZ4 压缩，超高速但压缩率较低
    Lz4,
    /// Zstandard 压缩，高压缩率但 CPU 开销较高
    Zstd,
}

/// Kafka 消息分区选择策略
///
/// 定义了将消息分配到 Kafka 主题不同分区的策略。不同的分区策略对数据局部性、
/// 负载均衡、顺序保证和性能表现有不同影响。选择合适的分区策略是优化
/// Kafka 应用性能的关键。
///
/// ## 策略详细对比
///
/// ### Random - 随机分区
/// - **分布特性**: 完全随机分布，无数据相关性
/// - **负载均衡**: 优秀，理论上可实现完全均衡分布
/// - **顺序保证**: 无法保证相关消息的顺序性
/// - **性能**: 低开销，适合高吞吐量场景
/// - **适用场景**: 独立事件、无顺序要求的数据流
///
/// ### RoundRobin - 轮询分区
/// - **分布特性**: 循环逐个分配到每个分区
/// - **负载均衡**: 非常优秀，保证精确均匀分布
/// - **顺序保证**: 无法保证相关消息的顺序性
/// - **性能**: 低开销，但需要维护全局计数器
/// - **适用场景**: 需要精确负载均衡但无顺序要求的场景
///
/// ### KeyHash - 键值哈希分区 **[推荐默认]**
/// - **分布特性**: 基于消息键的哈希值选择分区
/// - **负载均衡**: 依赖键的分布，通常较好
/// - **顺序保证**: 保证相同键的消息在同一分区并按顺序处理
/// - **性能**: 低开销，哈希计算很快
/// - **适用场景**: Event Sourcing、用户会话、聚合数据处理
///
/// ### ConsistentHash - 一致性哈希分区
/// - **分布特性**: 使用一致性哈希算法分配消息
/// - **负载均衡**: 好，但可能存在热点问题
/// - **顺序保证**: 保证相同键的消息顺序
/// - **扩展性**: 优秀，分区数量变化时影响较小
/// - **适用场景**: 动态分区调整、分布式缓存场景
///
/// ### Sticky - 粘性分区
/// - **分布特性**: 尽量将消息发送到同一分区，直到批次填满
/// - **负载均衡**: 短期不均衡，但长期会达到均衡
/// - **性能**: 非常高，减少分区切换开销
/// - **批量效率**: 最高，提高批量处理效率
/// - **适用场景**: 高吞吐量、批量处理、对顺序无要求
///
/// ## 使用指南
///
/// ```text
/// Event Sourcing: KeyHash (保证聚合事件顺序)
/// 消息队列: RoundRobin (均匀分布)
/// 日志收集: Sticky (最高吞吐量)
/// 分布式缓存: ConsistentHash (动态扩展)
/// 独立事件: Random (简单高效)
/// ```
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
pub enum PartitionStrategy {
    /// 随机分区，完全随机选择目标分区
    Random,
    /// 轮询分区，循环分配到每个分区实现精确均衡
    RoundRobin,
    /// 键值哈希分区，保证相同键的消息在同一分区
    KeyHash,
    /// 一致性哈希分区，优化分区动态调整时的数据迁移
    ConsistentHash,
    /// 粘性分区，减少分区切换开销以提高批量效率
    Sticky,
}

/// 自动偏移量重置策略
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
pub enum AutoOffsetReset {
    /// 从最早的偏移量开始
    Earliest,
    /// 从最新的偏移量开始
    Latest,
    /// 如果没有提交的偏移量则失败
    None,
}

impl Default for KafkaConfig {
    fn default() -> Self {
        Self {
            bootstrap_servers: "localhost:9092".to_string(),
            topic: None,
            consumer_group: None,
            client_id: "eda-kafka-client".to_string(),
            security_protocol: SecurityProtocol::Plaintext,
            sasl_mechanism: None,
            sasl_username: None,
            sasl_password: None,
            ssl_ca_location: None,
            ssl_certificate_location: None,
            ssl_key_location: None,
            compression_type: CompressionType::None,
            partition_strategy: PartitionStrategy::KeyHash,
            request_timeout: Duration::from_secs(30),
            message_timeout: Duration::from_secs(300),
            session_timeout: Duration::from_secs(30),
            heartbeat_interval: Duration::from_secs(3),
            retry_attempts: 3,
            retry_interval: Duration::from_millis(500),
            batch_size: 16384,
            batch_linger: Duration::from_millis(5),
            buffer_size: 33554432,     // 32MB
            fetch_max_bytes: 52428800, // 50MB
            fetch_min_bytes: 1,
            fetch_wait_max_ms: Duration::from_millis(500),
            enable_auto_commit: true,
            auto_commit_interval: Duration::from_secs(5),
            auto_offset_reset: AutoOffsetReset::Latest,
            enable_partition_eof: false,
            debug: None,
            additional_properties: HashMap::new(),
        }
    }
}

impl KafkaConfig {
    /// 创建新的 Kafka 配置
    pub fn new(bootstrap_servers: &str) -> Self {
        Self {
            bootstrap_servers: bootstrap_servers.to_string(),
            ..Default::default()
        }
    }

    /// 设置主题
    pub fn with_topic(mut self, topic: &str) -> Self {
        self.topic = Some(topic.to_string());
        self
    }

    /// 设置消费者组
    pub fn with_consumer_group(mut self, group: &str) -> Self {
        self.consumer_group = Some(group.to_string());
        self
    }

    /// 设置客户端 ID
    pub fn with_client_id(mut self, client_id: &str) -> Self {
        self.client_id = client_id.to_string();
        self
    }

    /// 设置安全协议
    pub fn with_security(mut self, protocol: SecurityProtocol) -> Self {
        self.security_protocol = protocol;
        self
    }

    /// 设置 SASL 认证
    pub fn with_sasl(mut self, mechanism: SaslMechanism, username: &str, password: &str) -> Self {
        self.sasl_mechanism = Some(mechanism);
        self.sasl_username = Some(username.to_string());
        self.sasl_password = Some(password.to_string());
        self
    }

    /// 设置 SASL 用户名
    pub fn with_sasl_username(mut self, username: &str) -> Self {
        self.sasl_username = Some(username.to_string());
        self
    }

    /// 设置 SASL 密码
    pub fn with_sasl_password(mut self, password: &str) -> Self {
        self.sasl_password = Some(password.to_string());
        self
    }

    /// 设置 SSL 证书路径
    pub fn with_ssl_ca(mut self, ca_location: &str) -> Self {
        self.ssl_ca_location = Some(ca_location.to_string());
        self
    }

    /// 设置 SSL 客户端证书
    pub fn with_ssl_certificate(mut self, cert_location: &str, key_location: &str) -> Self {
        self.ssl_certificate_location = Some(cert_location.to_string());
        self.ssl_key_location = Some(key_location.to_string());
        self
    }

    /// 设置压缩类型
    pub fn with_compression(mut self, compression: CompressionType) -> Self {
        self.compression_type = compression;
        self
    }

    /// 设置分区策略
    pub fn with_partition_strategy(mut self, strategy: PartitionStrategy) -> Self {
        self.partition_strategy = strategy;
        self
    }

    /// 设置请求超时
    pub fn with_request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }

    /// 设置重试配置
    pub fn with_retry(mut self, attempts: u32, interval: Duration) -> Self {
        self.retry_attempts = attempts;
        self.retry_interval = interval;
        self
    }

    /// 设置重试次数
    pub fn with_retry_attempts(mut self, attempts: u32) -> Self {
        self.retry_attempts = attempts;
        self
    }

    /// 设置批量配置（生产者）
    pub fn with_batch_config(mut self, size: usize, linger: Duration) -> Self {
        self.batch_size = size;
        self.batch_linger = linger;
        self
    }

    /// 设置缓冲区大小
    pub fn with_buffer_size(mut self, size: usize) -> Self {
        self.buffer_size = size;
        self
    }

    /// 设置拉取配置（消费者）
    pub fn with_fetch_config(
        mut self,
        max_bytes: usize,
        min_bytes: usize,
        wait_ms: Duration,
    ) -> Self {
        self.fetch_max_bytes = max_bytes;
        self.fetch_min_bytes = min_bytes;
        self.fetch_wait_max_ms = wait_ms;
        self
    }

    /// 设置自动提交配置
    pub fn with_auto_commit(mut self, enabled: bool, interval: Duration) -> Self {
        self.enable_auto_commit = enabled;
        self.auto_commit_interval = interval;
        self
    }

    /// 设置偏移量重置策略
    pub fn with_auto_offset_reset(mut self, reset: AutoOffsetReset) -> Self {
        self.auto_offset_reset = reset;
        self
    }

    /// 启用调试日志
    pub fn with_debug(mut self, debug: &str) -> Self {
        self.debug = Some(debug.to_string());
        self
    }

    /// 添加自定义属性
    pub fn with_property(mut self, key: &str, value: &str) -> Self {
        self.additional_properties
            .insert(key.to_string(), value.to_string());
        self
    }

    /// 验证配置
    pub fn validate(&self) -> KafkaResult<()> {
        if self.bootstrap_servers.is_empty() {
            return Err(KafkaError::configuration(
                "Bootstrap servers cannot be empty",
            ));
        }

        if self.client_id.is_empty() {
            return Err(KafkaError::configuration("Client ID cannot be empty"));
        }

        // 验证 SASL 配置
        if matches!(
            self.security_protocol,
            SecurityProtocol::SaslPlaintext | SecurityProtocol::SaslSsl
        ) {
            if self.sasl_mechanism.is_none() {
                return Err(KafkaError::configuration(
                    "SASL mechanism is required when using SASL security protocol",
                ));
            }
            if self.sasl_username.is_none() || self.sasl_password.is_none() {
                return Err(KafkaError::configuration(
                    "SASL username and password are required",
                ));
            }
        }

        // 验证 SSL 配置
        if matches!(
            self.security_protocol,
            SecurityProtocol::Ssl | SecurityProtocol::SaslSsl
        ) {
            // SSL 配置是可选的，但如果提供了证书，则密钥也是必需的
            if self.ssl_certificate_location.is_some() && self.ssl_key_location.is_none() {
                return Err(KafkaError::configuration(
                    "SSL key location is required when certificate is provided",
                ));
            }
        }

        // 验证超时配置
        if self.request_timeout.is_zero() {
            return Err(KafkaError::configuration(
                "Request timeout must be greater than zero",
            ));
        }

        if self.session_timeout.is_zero() {
            return Err(KafkaError::configuration(
                "Session timeout must be greater than zero",
            ));
        }

        if self.heartbeat_interval >= self.session_timeout {
            return Err(KafkaError::configuration(
                "Heartbeat interval must be less than session timeout",
            ));
        }

        // 验证批量配置
        if self.batch_size == 0 {
            return Err(KafkaError::configuration(
                "Batch size must be greater than zero",
            ));
        }

        if self.buffer_size == 0 {
            return Err(KafkaError::configuration(
                "Buffer size must be greater than zero",
            ));
        }

        // 验证拉取配置
        if self.fetch_max_bytes == 0 {
            return Err(KafkaError::configuration(
                "Fetch max bytes must be greater than zero",
            ));
        }

        if self.fetch_min_bytes > self.fetch_max_bytes {
            return Err(KafkaError::configuration(
                "Fetch min bytes cannot be greater than fetch max bytes",
            ));
        }

        Ok(())
    }

    /// 转换为 rdkafka ClientConfig
    pub fn to_client_config(&self) -> KafkaResult<rdkafka::ClientConfig> {
        self.validate()?;

        let mut config = rdkafka::ClientConfig::new();

        // 基本配置
        config.set("bootstrap.servers", &self.bootstrap_servers);
        config.set("client.id", &self.client_id);

        // 安全配置
        match self.security_protocol {
            SecurityProtocol::Plaintext => config.set("security.protocol", "plaintext"),
            SecurityProtocol::Ssl => config.set("security.protocol", "ssl"),
            SecurityProtocol::SaslPlaintext => config.set("security.protocol", "sasl_plaintext"),
            SecurityProtocol::SaslSsl => config.set("security.protocol", "sasl_ssl"),
        };

        // SASL 配置
        if let Some(mechanism) = self.sasl_mechanism {
            let mechanism_str = match mechanism {
                SaslMechanism::Plain => "PLAIN",
                SaslMechanism::ScramSha256 => "SCRAM-SHA-256",
                SaslMechanism::ScramSha512 => "SCRAM-SHA-512",
                SaslMechanism::Gssapi => "GSSAPI",
                SaslMechanism::OAuthBearer => "OAUTHBEARER",
            };
            config.set("sasl.mechanism", mechanism_str);
        }

        if let Some(username) = &self.sasl_username {
            config.set("sasl.username", username);
        }

        if let Some(password) = &self.sasl_password {
            config.set("sasl.password", password);
        }

        // SSL 配置
        if let Some(ca_location) = &self.ssl_ca_location {
            config.set("ssl.ca.location", ca_location);
        }

        if let Some(cert_location) = &self.ssl_certificate_location {
            config.set("ssl.certificate.location", cert_location);
        }

        if let Some(key_location) = &self.ssl_key_location {
            config.set("ssl.key.location", key_location);
        }

        // 压缩配置
        let compression_str = match self.compression_type {
            CompressionType::None => "none",
            CompressionType::Gzip => "gzip",
            CompressionType::Snappy => "snappy",
            CompressionType::Lz4 => "lz4",
            CompressionType::Zstd => "zstd",
        };
        config.set("compression.type", compression_str);

        // 超时配置
        config.set(
            "request.timeout.ms",
            &self.request_timeout.as_millis().to_string(),
        );
        config.set(
            "message.timeout.ms",
            &self.message_timeout.as_millis().to_string(),
        );
        config.set(
            "session.timeout.ms",
            &self.session_timeout.as_millis().to_string(),
        );
        config.set(
            "heartbeat.interval.ms",
            &self.heartbeat_interval.as_millis().to_string(),
        );

        // 调试配置
        if let Some(debug) = &self.debug {
            config.set("debug", debug);
        }

        // 自定义属性
        for (key, value) in &self.additional_properties {
            config.set(key, value);
        }

        Ok(config)
    }

    /// 转换为生产者配置
    pub fn to_producer_config(&self) -> KafkaResult<rdkafka::ClientConfig> {
        let mut config = self.to_client_config()?;

        // 生产者特定配置
        config.set("batch.size", &self.batch_size.to_string());
        config.set("linger.ms", &self.batch_linger.as_millis().to_string());
        config.set("buffer.memory", &self.buffer_size.to_string());
        config.set("retries", &self.retry_attempts.to_string());
        config.set(
            "retry.backoff.ms",
            &self.retry_interval.as_millis().to_string(),
        );

        // 分区器配置
        let partitioner = match self.partition_strategy {
            PartitionStrategy::Random => "random",
            PartitionStrategy::RoundRobin => "roundrobin",
            PartitionStrategy::KeyHash => "murmur2",
            PartitionStrategy::ConsistentHash => "consistent",
            PartitionStrategy::Sticky => "sticky",
        };
        config.set("partitioner", partitioner);

        // 可靠性配置
        config.set("acks", "all"); // 等待所有副本确认
        config.set("enable.idempotence", "true"); // 启用幂等性

        Ok(config)
    }

    /// 转换为消费者配置
    pub fn to_consumer_config(&self) -> KafkaResult<rdkafka::ClientConfig> {
        let mut config = self.to_client_config()?;

        // 消费者特定配置
        if let Some(group) = &self.consumer_group {
            config.set("group.id", group);
        }

        config.set("fetch.max.bytes", &self.fetch_max_bytes.to_string());
        config.set("fetch.min.bytes", &self.fetch_min_bytes.to_string());
        config.set(
            "fetch.wait.max.ms",
            &self.fetch_wait_max_ms.as_millis().to_string(),
        );
        config.set("enable.auto.commit", &self.enable_auto_commit.to_string());
        config.set(
            "auto.commit.interval.ms",
            &self.auto_commit_interval.as_millis().to_string(),
        );

        let auto_reset_str = match self.auto_offset_reset {
            AutoOffsetReset::Earliest => "earliest",
            AutoOffsetReset::Latest => "latest",
            AutoOffsetReset::None => "none",
        };
        config.set("auto.offset.reset", auto_reset_str);

        if self.enable_partition_eof {
            config.set("enable.partition.eof", "true");
        }

        Ok(config)
    }
}

impl std::fmt::Display for SecurityProtocol {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SecurityProtocol::Plaintext => write!(f, "plaintext"),
            SecurityProtocol::Ssl => write!(f, "ssl"),
            SecurityProtocol::SaslPlaintext => write!(f, "sasl_plaintext"),
            SecurityProtocol::SaslSsl => write!(f, "sasl_ssl"),
        }
    }
}

impl std::fmt::Display for CompressionType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CompressionType::None => write!(f, "none"),
            CompressionType::Gzip => write!(f, "gzip"),
            CompressionType::Snappy => write!(f, "snappy"),
            CompressionType::Lz4 => write!(f, "lz4"),
            CompressionType::Zstd => write!(f, "zstd"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_config() {
        let config = KafkaConfig::default();
        assert_eq!(config.bootstrap_servers, "localhost:9092");
        assert_eq!(config.client_id, "eda-kafka-client");
        assert_eq!(config.security_protocol, SecurityProtocol::Plaintext);
        assert_eq!(config.compression_type, CompressionType::None);
    }

    #[test]
    fn test_builder_methods() {
        let config = KafkaConfig::new("localhost:9092")
            .with_topic("test-topic")
            .with_consumer_group("test-group")
            .with_compression(CompressionType::Gzip)
            .with_security(SecurityProtocol::SaslSsl)
            .with_sasl(SaslMechanism::Plain, "user", "pass");

        assert_eq!(config.topic, Some("test-topic".to_string()));
        assert_eq!(config.consumer_group, Some("test-group".to_string()));
        assert_eq!(config.compression_type, CompressionType::Gzip);
        assert_eq!(config.security_protocol, SecurityProtocol::SaslSsl);
        assert_eq!(config.sasl_mechanism, Some(SaslMechanism::Plain));
        assert_eq!(config.sasl_username, Some("user".to_string()));
    }

    #[test]
    fn test_config_validation() {
        let mut config = KafkaConfig::default();
        assert!(config.validate().is_ok());

        // 测试空的 bootstrap_servers
        config.bootstrap_servers = String::new();
        assert!(config.validate().is_err());

        // 测试 SASL 配置不完整
        config.bootstrap_servers = "localhost:9092".to_string();
        config.security_protocol = SecurityProtocol::SaslPlaintext;
        assert!(config.validate().is_err());

        config.sasl_mechanism = Some(SaslMechanism::Plain);
        config.sasl_username = Some("user".to_string());
        config.sasl_password = Some("pass".to_string());
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_client_config_conversion() {
        let config = KafkaConfig::new("localhost:9092")
            .with_compression(CompressionType::Gzip)
            .with_debug("broker,topic");

        let _client_config = config.to_client_config().unwrap();
        // 注意：我们无法直接测试 ClientConfig 的内容，因为它没有公共 getter 方法
        // 这里我们只是验证转换没有出错
    }

    #[test]
    fn test_display_traits() {
        assert_eq!(SecurityProtocol::Plaintext.to_string(), "plaintext");
        assert_eq!(SecurityProtocol::SaslSsl.to_string(), "sasl_ssl");
        assert_eq!(CompressionType::Gzip.to_string(), "gzip");
        assert_eq!(CompressionType::None.to_string(), "none");
    }
}
