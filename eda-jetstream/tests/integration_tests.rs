//! NATS JetStream 扩展包集成测试
//!
//! 这些测试验证 JetStream 发布者、订阅者、配置管理等核心功能。
//! 运行测试需要一个运行的 NATS 服务器实例。

mod common;

use common::*;
use eda_jetstream::prelude::*;
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use std::time::{Duration, SystemTime};
use tokio::time::timeout;
use uuid::Uuid;

/// 测试用的领域事件
#[derive(Debug, Clone, Serialize, Deserialize)]
struct UserRegistered {
    user_id: Uuid,
    email: String,
    name: String,
    registered_at: SystemTime,
}

impl eda_core::traits::DomainEvent for UserRegistered {
    fn event_type(&self) -> &'static str {
        "UserRegistered"
    }

    fn event_version(&self) -> u32 {
        1
    }

    fn aggregate_id(&self) -> Uuid {
        self.user_id
    }

    fn timestamp(&self) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::from(self.registered_at)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct UserProfileUpdated {
    user_id: Uuid,
    email: Option<String>,
    name: Option<String>,
    updated_at: SystemTime,
}

impl eda_core::traits::DomainEvent for UserProfileUpdated {
    fn event_type(&self) -> &'static str {
        "UserProfileUpdated"
    }

    fn event_version(&self) -> u32 {
        1
    }

    fn aggregate_id(&self) -> Uuid {
        self.user_id
    }

    fn timestamp(&self) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::from(self.updated_at)
    }
}

/// 获取测试配置
fn get_test_config() -> JetStreamConfig {
    let nats_url =
        std::env::var("TEST_NATS_URL").unwrap_or_else(|_| "nats://localhost:4222".to_string());

    JetStreamConfig::new(nats_url)
        .with_stream("test-events")
        .with_subject("events.>")
        .with_consumer("test-consumer")
        .with_batch_size(10)
}

#[tokio::test]
#[ignore] // 需要运行的 NATS JetStream 实例
async fn test_jetstream_publisher_basic_operations() {
    // 这个测试需要一个运行的 NATS 服务器和 JetStream
    // 您可以使用以下命令启动一个测试服务器：
    // docker run -d --name nats-test -p 4222:4222 -p 8222:8222 nats:latest -js -m 8222

    let config = get_test_config();

    // 创建发布者
    let publisher = JetStreamEventPublisher::new(config.clone())
        .await
        .expect("Failed to create publisher");

    let user_id = Uuid::new_v4();

    // 创建测试事件
    let user_registered = UserRegistered {
        user_id,
        email: "test@example.com".to_string(),
        name: "Test User".to_string(),
        registered_at: SystemTime::now(),
    };

    // 测试发布事件
    let ack = publisher
        .publish(&user_registered)
        .await
        .expect("Failed to publish event");

    assert_eq!(ack.stream, "test-events");
    assert!(ack.subject.contains("UserRegistered"));

    // 测试发布到特定主题
    let specific_subject = "events.user.registered";
    let ack2 = publisher
        .publish_to_subject(
            specific_subject,
            &user_registered,
            PublishOptions::default(),
        )
        .await
        .expect("Failed to publish to specific subject");

    assert_eq!(ack2.subject, specific_subject);

    // 测试批量发布
    let user_registered2 = UserRegistered {
        user_id: Uuid::new_v4(),
        email: "batch@example.com".to_string(),
        name: "Batch User".to_string(),
        registered_at: SystemTime::now(),
    };

    let events = vec![
        (
            "events.user.registered1".to_string(),
            user_registered.clone(),
        ),
        ("events.user.registered2".to_string(), user_registered2),
    ];

    let batch_acks = publisher
        .publish_batch(events)
        .await
        .expect("Failed to publish batch");

    assert_eq!(batch_acks.len(), 2);

    // 验证统计信息
    let stats = publisher.stats().await;
    assert!(stats.messages_published >= 3);
    assert!(stats.successful_publishes >= 3);
    assert_eq!(stats.failed_publishes, 0);

    println!("✅ JetStream 发布者基础操作测试通过");
}

#[tokio::test]
#[ignore] // 需要运行的 NATS JetStream 实例
async fn test_jetstream_subscriber_basic_operations() {
    let config = get_test_config();

    // 创建发布者和订阅者
    let publisher = JetStreamEventPublisher::new(config.clone())
        .await
        .expect("Failed to create publisher");

    let subscriber = JetStreamEventSubscriber::new(config)
        .await
        .expect("Failed to create subscriber");

    // 创建拉取订阅流
    let mut event_stream = subscriber
        .pull_subscribe_with_options(PullOptions {
            batch_size: 5,
            max_wait: Duration::from_secs(5),
            auto_ack: false,
            max_retries: 3,
            retry_delay: Duration::from_secs(1),
        })
        .await
        .expect("Failed to create pull subscription");

    let user_id = Uuid::new_v4();

    // 发布一些测试事件
    let events = vec![
        UserRegistered {
            user_id,
            email: "subscriber@example.com".to_string(),
            name: "Subscriber Test".to_string(),
            registered_at: SystemTime::now(),
        },
        UserRegistered {
            user_id: Uuid::new_v4(),
            email: "subscriber2@example.com".to_string(),
            name: "Another User".to_string(),
            registered_at: SystemTime::now(),
        },
    ];

    for event in events {
        publisher
            .publish(&event)
            .await
            .expect("Failed to publish event");
    }

    // 等待一小段时间让消息传播
    tokio::time::sleep(Duration::from_millis(100)).await;

    // 消费消息
    let mut received_count = 0;
    let timeout_duration = Duration::from_secs(10);

    while received_count < 2 {
        match timeout(timeout_duration, event_stream.next()).await {
            Ok(Some(Ok(event_message))) => {
                // 验证事件内容
                assert_eq!(event_message.event.event_type, "UserRegistered");
                assert!(event_message.metadata.subject.contains("events."));
                assert!(event_message.metadata.sequence > 0);

                // 手动确认消息
                event_message
                    .ack()
                    .await
                    .expect("Failed to acknowledge message");

                received_count += 1;
            }
            Ok(Some(Err(e))) => {
                panic!("Error receiving message: {}", e);
            }
            Ok(None) => {
                println!("Stream ended unexpectedly");
                break;
            }
            Err(_) => {
                println!("Timeout waiting for messages, received: {}", received_count);
                break;
            }
        }
    }

    assert!(
        received_count > 0,
        "Should have received at least one message"
    );

    // 验证统计信息
    let stats = subscriber.stats().await;
    assert!(stats.messages_received >= received_count);
    assert!(stats.messages_processed >= received_count);
    assert!(stats.messages_acked >= received_count);

    println!(
        "✅ JetStream 订阅者基础操作测试通过 (收到 {} 条消息)",
        received_count
    );
}

#[tokio::test]
#[ignore] // 需要运行的 NATS JetStream 实例
async fn test_jetstream_message_acknowledgment() {
    let config = get_test_config();

    let publisher = JetStreamEventPublisher::new(config.clone())
        .await
        .expect("Failed to create publisher");

    let subscriber = JetStreamEventSubscriber::new(config)
        .await
        .expect("Failed to create subscriber");

    let mut event_stream = subscriber
        .pull_subscribe()
        .await
        .expect("Failed to create subscription");

    // 发布测试事件
    let test_event = UserRegistered {
        user_id: Uuid::new_v4(),
        email: "ack@example.com".to_string(),
        name: "Ack Test".to_string(),
        registered_at: SystemTime::now(),
    };

    publisher
        .publish(&test_event)
        .await
        .expect("Failed to publish event");

    // 等待消息
    tokio::time::sleep(Duration::from_millis(50)).await;

    if let Ok(Some(Ok(event_message))) = timeout(Duration::from_secs(5), event_stream.next()).await
    {
        // 测试正常确认
        event_message.ack().await.expect("Failed to ack message");
        println!("✅ 消息确认测试通过");

        // 注意：NAK 和 TERM 的测试需要更复杂的设置，因为已确认的消息不会再次传递
        // 在实际应用中，这些功能在消息处理失败时使用
    } else {
        panic!("Failed to receive test message");
    }
}

#[tokio::test]
#[ignore] // 需要运行的 NATS JetStream 实例
async fn test_jetstream_error_handling() {
    // 测试无效配置
    let invalid_config = JetStreamConfig::new("invalid://url:999")
        .with_stream("") // 空流名称
        .with_consumer(""); // 空消费者名称

    assert!(invalid_config.validate().is_err());

    // 测试连接到不存在的服务器
    let unreachable_config = JetStreamConfig::new("nats://nonexistent:4222");
    let publisher_result = JetStreamEventPublisher::new(unreachable_config).await;
    assert!(publisher_result.is_err());

    println!("✅ JetStream 错误处理测试通过");
}

#[tokio::test]
async fn test_jetstream_config_validation() {
    // 测试默认配置
    let config = JetStreamConfig::new("nats://localhost:4222");
    assert!(config.validate().is_ok());

    // 测试空服务器 URL
    let mut config = get_test_config();
    config.server_urls = vec![];
    assert!(config.validate().is_err());

    // 测试空流名称
    config.server_urls = vec!["nats://localhost:4222".to_string()];
    config.stream.name = "".to_string();
    assert!(config.validate().is_err());

    // 测试空主题
    config.stream.name = "test".to_string();
    config.stream.subjects = vec![];
    assert!(config.validate().is_err());

    // 测试空消费者名称
    config.stream.subjects = vec!["test.>".to_string()];
    config.consumer.name = "".to_string();
    assert!(config.validate().is_err());

    // 测试零批次大小
    config.consumer.name = "test".to_string();
    config.pull_options.batch_size = 0;
    assert!(config.validate().is_err());

    // 测试构建器方法
    let builder_config = JetStreamConfig::new("nats://localhost:4222")
        .with_stream("custom-stream")
        .with_subjects(vec!["custom.>".to_string(), "events.*".to_string()])
        .with_consumer("custom-consumer")
        .with_batch_size(50)
        .with_token("test-token")
        .with_user_pass("user", "pass")
        .with_creds_file("/path/to/creds");

    assert_eq!(builder_config.stream.name, "custom-stream");
    assert_eq!(builder_config.stream.subjects, vec!["custom.>", "events.*"]);
    assert_eq!(builder_config.consumer.name, "custom-consumer");
    assert_eq!(builder_config.pull_options.batch_size, 50);

    // 验证最后设置的认证方式（creds_file）
    if let Some(creds) = &builder_config.connection.credentials {
        assert_eq!(creds.creds_file, Some("/path/to/creds".to_string()));
        assert!(creds.token.is_none()); // 应该被后面的设置覆盖
        assert!(creds.user_pass.is_none()); // 应该被后面的设置覆盖
    }

    assert!(builder_config.validate().is_ok());

    println!("✅ JetStream 配置验证测试通过");
}

#[tokio::test]
async fn test_publish_options() {
    let options = PublishOptions::default();
    assert!(options.headers.is_none());
    assert!(options.message_id.is_none());
    assert!(options.timeout.is_some());
    assert_eq!(options.timeout.unwrap(), Duration::from_secs(30));

    let custom_options = PublishOptions {
        headers: Some(
            [("content-type".to_string(), "application/json".to_string())]
                .into_iter()
                .collect(),
        ),
        message_id: Some("test-message-123".to_string()),
        timeout: Some(Duration::from_secs(60)),
        ..Default::default()
    };

    assert!(custom_options.headers.is_some());
    assert_eq!(
        custom_options.message_id.as_ref().unwrap(),
        "test-message-123"
    );
    assert_eq!(custom_options.timeout.unwrap(), Duration::from_secs(60));

    println!("✅ 发布选项测试通过");
}

#[tokio::test]
async fn test_pull_options() {
    let options = PullOptions::default();
    assert_eq!(options.batch_size, 100);
    assert_eq!(options.max_wait, Duration::from_secs(30));
    assert!(options.auto_ack);
    assert_eq!(options.max_retries, 3);

    let custom_options = PullOptions {
        batch_size: 20,
        max_wait: Duration::from_secs(10),
        auto_ack: false,
        max_retries: 5,
        retry_delay: Duration::from_secs(3),
    };

    assert_eq!(custom_options.batch_size, 20);
    assert!(!custom_options.auto_ack);
    assert_eq!(custom_options.max_retries, 5);

    println!("✅ 拉取选项测试通过");
}

/// 用于运行需要真实 NATS JetStream 实例的测试的辅助函数
///
/// 使用方法:
/// ```bash
/// # 启动测试服务器
/// docker run -d --name nats-test \
///   -p 4222:4222 -p 8222:8222 \
///   nats:latest -js -m 8222
///
/// # 运行测试 (移除 ignore 标记)
/// TEST_NATS_URL=nats://localhost:4222 cargo test -- --ignored
///
/// # 清理
/// docker stop nats-test && docker rm nats-test
/// ```
#[allow(dead_code)]
fn setup_test_nats_instructions() {
    println!("要运行集成测试，请：");
    println!("1. 启动测试 NATS 服务器:");
    println!("   docker run -d --name nats-test \\");
    println!("     -p 4222:4222 -p 8222:8222 \\");
    println!("     nats:latest -js -m 8222");
    println!();
    println!("2. 设置环境变量并运行测试:");
    println!("   TEST_NATS_URL=nats://localhost:4222 cargo test -- --ignored");
    println!();
    println!("3. 清理:");
    println!("   docker stop nats-test && docker rm nats-test");
}
