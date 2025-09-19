//! Kafka 扩展错误类型定义

use thiserror::Error;

/// Kafka 扩展结果类型
pub type KafkaResult<T> = Result<T, KafkaError>;

/// Kafka 扩展错误类型
#[derive(Debug, Error)]
pub enum KafkaError {
    /// Kafka 客户端错误
    #[error("Kafka client error: {message}")]
    Client { message: String },

    /// 连接错误
    #[error("Connection error: {message}")]
    Connection { message: String },

    /// 配置错误
    #[error("Configuration error: {message}")]
    Configuration { message: String },

    /// 序列化错误
    #[error("Serialization error: {message}")]
    Serialization { message: String },

    /// 反序列化错误
    #[error("Deserialization error: {message}")]
    Deserialization { message: String },

    /// 主题不存在错误
    #[error("Topic '{topic}' does not exist")]
    TopicNotFound { topic: String },

    /// 分区错误
    #[error("Partition error: {message}")]
    Partition { message: String },

    /// 消费者组错误
    #[error("Consumer group error: {message}")]
    ConsumerGroup { message: String },

    /// 生产者错误
    #[error("Producer error: {message}")]
    Producer { message: String },

    /// 消费者错误
    #[error("Consumer error: {message}")]
    Consumer { message: String },

    /// 超时错误
    #[error("Timeout error: operation timed out after {timeout_ms}ms")]
    Timeout { timeout_ms: u64 },

    /// 认证错误
    #[error("Authentication error: {message}")]
    Authentication { message: String },

    /// 授权错误
    #[error("Authorization error: {message}")]
    Authorization { message: String },

    /// 重试耗尽错误
    #[error("Retry exhausted after {attempts} attempts: {last_error}")]
    RetryExhausted { attempts: u32, last_error: String },

    /// 内部错误
    #[error("Internal error: {message}")]
    Internal { message: String },

    /// 其他错误
    #[error("Other error: {0}")]
    Other(#[from] Box<dyn std::error::Error + Send + Sync>),
}

impl KafkaError {
    /// 创建客户端错误
    pub fn client(message: impl Into<String>) -> Self {
        Self::Client {
            message: message.into(),
        }
    }

    /// 创建连接错误
    pub fn connection(message: impl Into<String>) -> Self {
        Self::Connection {
            message: message.into(),
        }
    }

    /// 创建配置错误
    pub fn configuration(message: impl Into<String>) -> Self {
        Self::Configuration {
            message: message.into(),
        }
    }

    /// 创建序列化错误
    pub fn serialization(message: impl Into<String>) -> Self {
        Self::Serialization {
            message: message.into(),
        }
    }

    /// 创建反序列化错误
    pub fn deserialization(message: impl Into<String>) -> Self {
        Self::Deserialization {
            message: message.into(),
        }
    }

    /// 创建主题不存在错误
    pub fn topic_not_found(topic: impl Into<String>) -> Self {
        Self::TopicNotFound {
            topic: topic.into(),
        }
    }

    /// 创建分区错误
    pub fn partition(message: impl Into<String>) -> Self {
        Self::Partition {
            message: message.into(),
        }
    }

    /// 创建消费者组错误
    pub fn consumer_group(message: impl Into<String>) -> Self {
        Self::ConsumerGroup {
            message: message.into(),
        }
    }

    /// 创建生产者错误
    pub fn producer(message: impl Into<String>) -> Self {
        Self::Producer {
            message: message.into(),
        }
    }

    /// 创建消费者错误
    pub fn consumer(message: impl Into<String>) -> Self {
        Self::Consumer {
            message: message.into(),
        }
    }

    /// 创建超时错误
    pub fn timeout(timeout_ms: u64) -> Self {
        Self::Timeout { timeout_ms }
    }

    /// 创建认证错误
    pub fn authentication(message: impl Into<String>) -> Self {
        Self::Authentication {
            message: message.into(),
        }
    }

    /// 创建授权错误
    pub fn authorization(message: impl Into<String>) -> Self {
        Self::Authorization {
            message: message.into(),
        }
    }

    /// 创建重试耗尽错误
    pub fn retry_exhausted(attempts: u32, last_error: impl Into<String>) -> Self {
        Self::RetryExhausted {
            attempts,
            last_error: last_error.into(),
        }
    }

    /// 创建内部错误
    pub fn internal(message: impl Into<String>) -> Self {
        Self::Internal {
            message: message.into(),
        }
    }

    /// 检查是否为可重试错误
    pub fn is_retryable(&self) -> bool {
        match self {
            KafkaError::Connection { .. } => true,
            KafkaError::Timeout { .. } => true,
            KafkaError::Producer { .. } => true,
            KafkaError::Consumer { .. } => true,
            KafkaError::Client { .. } => true,
            _ => false,
        }
    }

    /// 检查是否为致命错误
    pub fn is_fatal(&self) -> bool {
        match self {
            KafkaError::Configuration { .. } => true,
            KafkaError::Authentication { .. } => true,
            KafkaError::Authorization { .. } => true,
            KafkaError::TopicNotFound { .. } => true,
            _ => false,
        }
    }
}

/// 从 rdkafka 错误转换
impl From<rdkafka::error::KafkaError> for KafkaError {
    fn from(err: rdkafka::error::KafkaError) -> Self {
        use rdkafka::error::KafkaError as RdKafkaError;

        match err {
            RdKafkaError::ClientConfig(_, msg, _, _) => KafkaError::configuration(msg),
            RdKafkaError::ClientCreation(msg) => KafkaError::client(msg),
            RdKafkaError::MessageProduction(rdkafka::error::RDKafkaErrorCode::RequestTimedOut) => {
                KafkaError::timeout(30000) // 默认30秒超时
            }
            RdKafkaError::MessageProduction(code) => {
                KafkaError::producer(format!("Message production failed: {:?}", code))
            }
            RdKafkaError::MessageConsumption(code) => {
                KafkaError::consumer(format!("Message consumption failed: {:?}", code))
            }
            RdKafkaError::MetadataFetch(code) => match code {
                rdkafka::error::RDKafkaErrorCode::UnknownTopic => {
                    KafkaError::topic_not_found("Unknown topic")
                }
                _ => KafkaError::client(format!("Metadata fetch failed: {:?}", code)),
            },
            RdKafkaError::PartitionEOF(partition) => {
                KafkaError::partition(format!("Reached end of partition {}", partition))
            }
            RdKafkaError::Seek(msg) => KafkaError::consumer(format!("Seek failed: {}", msg)),
            RdKafkaError::SetPartitionOffset(code) => {
                KafkaError::partition(format!("Set partition offset failed: {:?}", code))
            }
            RdKafkaError::StoreOffset(code) => {
                KafkaError::consumer(format!("Store offset failed: {:?}", code))
            }
            RdKafkaError::Subscription(msg) => {
                KafkaError::consumer(format!("Subscription error: {}", msg))
            }
            RdKafkaError::NoMessageReceived => {
                KafkaError::timeout(5000) // 5秒超时
            }
            _ => KafkaError::client(format!("Kafka error: {:?}", err)),
        }
    }
}

/// 从 serde_json 错误转换
impl From<serde_json::Error> for KafkaError {
    fn from(err: serde_json::Error) -> Self {
        if err.is_syntax() || err.is_data() {
            KafkaError::deserialization(err.to_string())
        } else {
            KafkaError::serialization(err.to_string())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_error_creation() {
        let err = KafkaError::client("test error");
        assert!(matches!(err, KafkaError::Client { .. }));
        assert_eq!(err.to_string(), "Kafka client error: test error");
    }

    #[test]
    fn test_retryable_errors() {
        let connection_err = KafkaError::connection("connection lost");
        let timeout_err = KafkaError::timeout(5000);
        let auth_err = KafkaError::authentication("invalid credentials");

        assert!(connection_err.is_retryable());
        assert!(timeout_err.is_retryable());
        assert!(!auth_err.is_retryable());
    }

    #[test]
    fn test_fatal_errors() {
        let config_err = KafkaError::configuration("invalid config");
        let auth_err = KafkaError::authentication("invalid credentials");
        let connection_err = KafkaError::connection("connection lost");

        assert!(config_err.is_fatal());
        assert!(auth_err.is_fatal());
        assert!(!connection_err.is_fatal());
    }

    #[test]
    fn test_serde_json_error_conversion() {
        let json_err = serde_json::from_str::<serde_json::Value>("invalid json");
        assert!(json_err.is_err());

        let kafka_err: KafkaError = json_err.unwrap_err().into();
        assert!(matches!(kafka_err, KafkaError::Deserialization { .. }));
    }
}
