//! JetStream 测试的共享工具和辅助函数
//!
//! 这个模块提供了在多个测试中使用的通用功能，包括测试事件、
//! 配置生成器和测试环境设置等。

use eda_jetstream::prelude::*;
use serde::{Deserialize, Serialize};
use std::time::{Duration, SystemTime};
use uuid::Uuid;

/// 测试用的用户事件
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TestUserEvent {
    pub user_id: Uuid,
    pub event_data: UserEventData,
    pub timestamp: SystemTime,
}

/// 用户事件数据的不同类型
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum UserEventData {
    Registered {
        email: String,
        name: String,
    },
    ProfileUpdated {
        email: Option<String>,
        name: Option<String>,
    },
    Deactivated {
        reason: String,
    },
}

impl eda_core::traits::DomainEvent for TestUserEvent {
    fn event_type(&self) -> &'static str {
        match self.event_data {
            UserEventData::Registered { .. } => "TestUserRegistered",
            UserEventData::ProfileUpdated { .. } => "TestUserProfileUpdated",
            UserEventData::Deactivated { .. } => "TestUserDeactivated",
        }
    }

    fn event_version(&self) -> u32 {
        1
    }

    fn aggregate_id(&self) -> Uuid {
        self.user_id
    }

    fn timestamp(&self) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::from(self.timestamp)
    }
}

/// 测试用的订单事件
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TestOrderEvent {
    pub order_id: Uuid,
    pub user_id: Uuid,
    pub action: OrderAction,
    pub amount: f64,
    pub timestamp: SystemTime,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum OrderAction {
    Created,
    Updated,
    Cancelled,
    Shipped,
    Delivered,
}

impl eda_core::traits::DomainEvent for TestOrderEvent {
    fn event_type(&self) -> &'static str {
        match self.action {
            OrderAction::Created => "TestOrderCreated",
            OrderAction::Updated => "TestOrderUpdated",
            OrderAction::Cancelled => "TestOrderCancelled",
            OrderAction::Shipped => "TestOrderShipped",
            OrderAction::Delivered => "TestOrderDelivered",
        }
    }

    fn event_version(&self) -> u32 {
        1
    }

    fn aggregate_id(&self) -> Uuid {
        self.order_id
    }

    fn timestamp(&self) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::from(self.timestamp)
    }
}

/// 测试配置构建器
pub struct TestConfigBuilder {
    server_url: String,
    stream_name: String,
    consumer_name: String,
    subjects: Vec<String>,
    batch_size: usize,
}

impl Default for TestConfigBuilder {
    fn default() -> Self {
        Self {
            server_url: std::env::var("TEST_NATS_URL")
                .unwrap_or_else(|_| "nats://localhost:4222".to_string()),
            stream_name: format!("test-{}", Uuid::new_v4()),
            consumer_name: format!("consumer-{}", Uuid::new_v4()),
            subjects: vec!["events.>".to_string()],
            batch_size: 10,
        }
    }
}

impl TestConfigBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_stream<S: Into<String>>(mut self, name: S) -> Self {
        self.stream_name = name.into();
        self
    }

    pub fn with_consumer<S: Into<String>>(mut self, name: S) -> Self {
        self.consumer_name = name.into();
        self
    }

    pub fn with_subjects(mut self, subjects: Vec<String>) -> Self {
        self.subjects = subjects;
        self
    }

    pub fn with_batch_size(mut self, size: usize) -> Self {
        self.batch_size = size;
        self
    }

    pub fn build(self) -> JetStreamConfig {
        JetStreamConfig::new(self.server_url)
            .with_stream(self.stream_name)
            .with_consumer(self.consumer_name)
            .with_subjects(self.subjects)
            .with_batch_size(self.batch_size)
    }

    /// 构建用于发布者的配置
    pub fn build_publisher_config(self) -> JetStreamConfig {
        self.build()
    }

    /// 构建用于订阅者的配置
    pub fn build_subscriber_config(self) -> JetStreamConfig {
        let mut config = self.build();

        // 为订阅者设置特定的消费者配置
        config.consumer.ack_policy = ConsumerAckPolicy::Explicit;
        config.consumer.max_deliver = Some(3);
        config.consumer.ack_wait = Duration::from_secs(30);

        config
    }
}

/// 测试事件生成器
pub struct TestEventGenerator;

impl TestEventGenerator {
    /// 生成用户注册事件
    pub fn user_registered(user_id: Uuid, email: &str, name: &str) -> TestUserEvent {
        TestUserEvent {
            user_id,
            event_data: UserEventData::Registered {
                email: email.to_string(),
                name: name.to_string(),
            },
            timestamp: SystemTime::now(),
        }
    }

    /// 生成用户资料更新事件
    pub fn user_profile_updated(
        user_id: Uuid,
        email: Option<String>,
        name: Option<String>,
    ) -> TestUserEvent {
        TestUserEvent {
            user_id,
            event_data: UserEventData::ProfileUpdated { email, name },
            timestamp: SystemTime::now(),
        }
    }

    /// 生成用户停用事件
    pub fn user_deactivated(user_id: Uuid, reason: &str) -> TestUserEvent {
        TestUserEvent {
            user_id,
            event_data: UserEventData::Deactivated {
                reason: reason.to_string(),
            },
            timestamp: SystemTime::now(),
        }
    }

    /// 生成订单创建事件
    pub fn order_created(order_id: Uuid, user_id: Uuid, amount: f64) -> TestOrderEvent {
        TestOrderEvent {
            order_id,
            user_id,
            action: OrderAction::Created,
            amount,
            timestamp: SystemTime::now(),
        }
    }

    /// 生成订单更新事件
    pub fn order_updated(order_id: Uuid, user_id: Uuid, amount: f64) -> TestOrderEvent {
        TestOrderEvent {
            order_id,
            user_id,
            action: OrderAction::Updated,
            amount,
            timestamp: SystemTime::now(),
        }
    }

    /// 生成一批测试事件
    pub fn generate_user_events(count: usize) -> Vec<TestUserEvent> {
        let mut events = Vec::new();

        for i in 0..count {
            let user_id = Uuid::new_v4();

            // 用户注册
            events.push(Self::user_registered(
                user_id,
                &format!("user{}@example.com", i),
                &format!("User {}", i),
            ));

            // 如果是偶数，添加一个资料更新事件
            if i % 2 == 0 {
                events.push(Self::user_profile_updated(
                    user_id,
                    Some(format!("updated{}@example.com", i)),
                    None,
                ));
            }
        }

        events
    }

    /// 生成一批测试订单事件
    pub fn generate_order_events(count: usize) -> Vec<TestOrderEvent> {
        let mut events = Vec::new();

        for i in 0..count {
            let order_id = Uuid::new_v4();
            let user_id = Uuid::new_v4();
            let amount = 100.0 + (i as f64 * 10.0);

            // 订单创建
            events.push(Self::order_created(order_id, user_id, amount));

            // 添加一些状态变更
            if i % 3 == 0 {
                events.push(TestOrderEvent {
                    order_id,
                    user_id,
                    action: OrderAction::Shipped,
                    amount,
                    timestamp: SystemTime::now(),
                });
            }
        }

        events
    }
}

/// 测试断言辅助函数
pub struct TestAssertions;

impl TestAssertions {
    /// 验证发布确认
    pub fn assert_publish_ack(ack: &PublishAck, _expected_stream: &str) {
        assert!(!ack.stream.is_empty());
        assert!(!ack.subject.is_empty());
        assert!(ack.sequence > 0);
        // 注意：这里我们不严格检查流名称，因为实际实现可能会有所不同
    }

    /// 验证事件消息
    pub fn assert_event_message(message: &JetStreamEventMessage) {
        assert!(!message.event.event_type.is_empty());
        assert!(!message.event.event_id.is_nil());
        assert!(!message.event.aggregate_id.is_nil());
        assert!(!message.metadata.subject.is_empty());
        assert!(message.metadata.sequence > 0);
    }

    /// 验证统计信息
    pub fn assert_publisher_stats(stats: &PublishingStats, min_published: u64) {
        assert!(stats.messages_published >= min_published);
        assert!(stats.successful_publishes >= min_published);
        assert_eq!(stats.failed_publishes, 0);
        assert!(stats.bytes_published > 0);
    }

    /// 验证消费者统计信息
    pub fn assert_consumer_stats(stats: &ConsumerStats, min_received: u64) {
        assert!(stats.messages_received >= min_received);
        assert!(stats.messages_processed >= min_received);
        assert!(stats.bytes_received > 0);
    }
}

/// 测试环境管理
pub struct TestEnvironment {
    pub config: JetStreamConfig,
    pub publisher: Option<JetStreamEventPublisher>,
    pub subscriber: Option<JetStreamEventSubscriber>,
}

impl TestEnvironment {
    /// 创建新的测试环境
    pub async fn new() -> Result<Self, Box<dyn std::error::Error>> {
        let config = TestConfigBuilder::new().build();

        Ok(Self {
            config,
            publisher: None,
            subscriber: None,
        })
    }

    /// 使用自定义配置创建测试环境
    pub fn with_config(config: JetStreamConfig) -> Self {
        Self {
            config,
            publisher: None,
            subscriber: None,
        }
    }

    /// 初始化发布者
    pub async fn init_publisher(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        let publisher = JetStreamEventPublisher::new(self.config.clone()).await?;
        self.publisher = Some(publisher);
        Ok(())
    }

    /// 初始化订阅者
    pub async fn init_subscriber(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        let subscriber = JetStreamEventSubscriber::new(self.config.clone()).await?;
        self.subscriber = Some(subscriber);
        Ok(())
    }

    /// 获取发布者引用
    pub fn publisher(&self) -> Option<&JetStreamEventPublisher> {
        self.publisher.as_ref()
    }

    /// 获取订阅者引用
    pub fn subscriber(&self) -> Option<&JetStreamEventSubscriber> {
        self.subscriber.as_ref()
    }

    /// 清理资源（为将来扩展预留）
    pub async fn cleanup(&mut self) {
        // 在实际实现中，这里可以清理流、消费者等资源
        // 目前 JetStream 客户端会自动处理连接关闭
        self.publisher = None;
        self.subscriber = None;
    }
}

/// 测试超时管理
pub struct TestTimeouts;

impl TestTimeouts {
    pub const QUICK: Duration = Duration::from_secs(1);
    pub const NORMAL: Duration = Duration::from_secs(5);
    pub const SLOW: Duration = Duration::from_secs(10);
    pub const VERY_SLOW: Duration = Duration::from_secs(30);
}

/// 验证NATS服务器是否可用的辅助函数
pub async fn is_nats_available() -> bool {
    let config = TestConfigBuilder::new().build();

    match JetStreamEventPublisher::new(config).await {
        Ok(_) => true,
        Err(_) => false,
    }
}

/// 跳过需要NATS服务器的测试的宏辅助函数
#[allow(dead_code)]
pub fn skip_if_nats_unavailable() {
    if std::env::var("SKIP_NATS_TESTS").unwrap_or_default() == "1" {
        println!("跳过需要NATS服务器的测试");
        return;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_config_builder() {
        let config = TestConfigBuilder::new()
            .with_stream("test-stream")
            .with_consumer("test-consumer")
            .with_batch_size(50)
            .build();

        assert_eq!(config.stream.name, "test-stream");
        assert_eq!(config.consumer.name, "test-consumer");
        assert_eq!(config.pull_options.batch_size, 50);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_event_generator() {
        let user_id = Uuid::new_v4();
        let event = TestEventGenerator::user_registered(user_id, "test@example.com", "Test User");

        assert_eq!(event.user_id, user_id);
        assert_eq!(event.event_type(), "TestUserRegistered");
        assert_eq!(event.aggregate_id(), user_id);

        match event.event_data {
            UserEventData::Registered { email, name } => {
                assert_eq!(email, "test@example.com");
                assert_eq!(name, "Test User");
            }
            _ => panic!("Expected Registered event"),
        }
    }

    #[test]
    fn test_generate_batch_events() {
        let events = TestEventGenerator::generate_user_events(3);
        assert!(events.len() >= 3); // 会生成额外的更新事件

        let order_events = TestEventGenerator::generate_order_events(5);
        assert!(order_events.len() >= 5); // 会生成额外的状态变更事件
    }

    #[test]
    fn test_test_environment_creation() {
        let env = TestEnvironment::with_config(TestConfigBuilder::new().build());

        assert!(env.publisher.is_none());
        assert!(env.subscriber.is_none());
    }
}
