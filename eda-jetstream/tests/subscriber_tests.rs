//! JetStream 订阅者专项测试
//!
//! 这些测试专门针对 JetStream 订阅者的功能，包括消息消费、
//! 确认处理、统计信息、批量处理等。

mod common;

use common::*;
use eda_jetstream::prelude::*;
use futures::StreamExt;
use std::time::{Duration, Instant};
use tokio::time::timeout;
use uuid::Uuid;

#[tokio::test]
#[ignore] // 需要运行的 NATS JetStream 实例
async fn test_subscriber_creation_and_configuration() {
    let config = TestConfigBuilder::new()
        .with_stream("subscriber-test-stream")
        .with_consumer("subscriber-test-consumer")
        .build_subscriber_config();

    // 测试订阅者创建
    let subscriber = JetStreamEventSubscriber::new(config.clone())
        .await
        .expect("Failed to create subscriber");

    // 验证配置
    let sub_config = subscriber.config();
    assert_eq!(sub_config.stream.name, "subscriber-test-stream");
    assert_eq!(sub_config.consumer.name, "subscriber-test-consumer");
    assert_eq!(sub_config.consumer.ack_policy, ConsumerAckPolicy::Explicit);
    assert_eq!(sub_config.consumer.max_deliver, Some(3));

    // 验证初始统计信息
    let stats = subscriber.stats().await;
    assert_eq!(stats.messages_received, 0);
    assert_eq!(stats.messages_processed, 0);
    assert_eq!(stats.messages_acked, 0);
    assert_eq!(stats.bytes_received, 0);
    assert!(stats.last_message_time.is_none());

    println!("✅ 订阅者创建和配置测试通过");
}

#[tokio::test]
#[ignore] // 需要运行的 NATS JetStream 实例
async fn test_basic_message_consumption() {
    let config = TestConfigBuilder::new()
        .with_stream("basic-consumption-stream")
        .with_consumer("basic-consumer")
        .build_subscriber_config();

    // 创建发布者和订阅者
    let publisher = JetStreamEventPublisher::new(config.clone())
        .await
        .expect("Failed to create publisher");

    let subscriber = JetStreamEventSubscriber::new(config)
        .await
        .expect("Failed to create subscriber");

    // 发布测试事件
    let test_events = vec![
        TestEventGenerator::user_registered(Uuid::new_v4(), "basic1@example.com", "Basic User 1"),
        TestEventGenerator::user_registered(Uuid::new_v4(), "basic2@example.com", "Basic User 2"),
    ];

    for event in &test_events {
        publisher
            .publish(event)
            .await
            .expect("Failed to publish event");
    }

    // 等待消息传播
    tokio::time::sleep(Duration::from_millis(100)).await;

    // 创建拉取订阅
    let mut event_stream = subscriber
        .pull_subscribe()
        .await
        .expect("Failed to create pull subscription");

    let mut received_events = Vec::new();
    let timeout_duration = Duration::from_secs(10);

    // 消费消息
    while received_events.len() < test_events.len() {
        match timeout(timeout_duration, event_stream.next()).await {
            Ok(Some(Ok(event_message))) => {
                // 验证事件消息
                TestAssertions::assert_event_message(&event_message);
                assert_eq!(event_message.event.event_type, "TestUserRegistered");

                // 确认消息
                event_message.ack().await.expect("Failed to ack message");

                received_events.push(event_message);
            }
            Ok(Some(Err(e))) => {
                panic!("Error receiving message: {}", e);
            }
            Ok(None) => {
                println!("Stream ended unexpectedly");
                break;
            }
            Err(_) => {
                println!("Timeout waiting for messages");
                break;
            }
        }
    }

    assert_eq!(received_events.len(), test_events.len());

    // 验证统计信息
    let stats = subscriber.stats().await;
    assert_eq!(stats.messages_received, test_events.len() as u64);
    assert_eq!(stats.messages_processed, test_events.len() as u64);
    assert_eq!(stats.messages_acked, test_events.len() as u64);
    assert!(stats.bytes_received > 0);
    assert!(stats.last_message_time.is_some());

    println!(
        "✅ 基础消息消费测试通过 (处理了 {} 条消息)",
        received_events.len()
    );
}

#[tokio::test]
#[ignore] // 需要运行的 NATS JetStream 实例
async fn test_pull_subscription_with_options() {
    let config = TestConfigBuilder::new()
        .with_stream("pull-options-stream")
        .with_consumer("pull-options-consumer")
        .build_subscriber_config();

    let publisher = JetStreamEventPublisher::new(config.clone())
        .await
        .expect("Failed to create publisher");

    let subscriber = JetStreamEventSubscriber::new(config)
        .await
        .expect("Failed to create subscriber");

    // 发布一批事件
    let events = TestEventGenerator::generate_user_events(5);
    for event in &events {
        publisher.publish(event).await.expect("Failed to publish");
    }

    tokio::time::sleep(Duration::from_millis(100)).await;

    // 使用自定义拉取选项
    let pull_options = PullOptions {
        batch_size: 3,
        max_wait: Duration::from_secs(5),
        auto_ack: false, // 手动确认
        max_retries: 2,
        retry_delay: Duration::from_secs(1),
    };

    let mut event_stream = subscriber
        .pull_subscribe_with_options(pull_options)
        .await
        .expect("Failed to create pull subscription");

    let mut received_count = 0;
    let start_time = Instant::now();

    // 消费消息，期望至少收到原始事件数量
    while received_count < events.len() && start_time.elapsed() < Duration::from_secs(15) {
        match timeout(Duration::from_secs(2), event_stream.next()).await {
            Ok(Some(Ok(event_message))) => {
                TestAssertions::assert_event_message(&event_message);

                // 手动确认
                event_message.ack().await.expect("Failed to ack message");
                received_count += 1;

                println!(
                    "处理消息 {}: {}",
                    received_count, event_message.event.event_type
                );
            }
            Ok(Some(Err(e))) => {
                eprintln!("消息处理错误: {}", e);
                break;
            }
            Ok(None) => {
                println!("流结束");
                break;
            }
            Err(_) => {
                println!("等待超时，当前已处理: {}", received_count);
                continue; // 继续尝试
            }
        }
    }

    assert!(
        received_count >= events.len(),
        "应该至少收到 {} 条消息，实际收到 {}",
        events.len(),
        received_count
    );

    println!(
        "✅ 自定义拉取选项测试通过 (处理了 {} 条消息)",
        received_count
    );
}

#[tokio::test]
#[ignore] // 需要运行的 NATS JetStream 实例
async fn test_message_acknowledgment_methods() {
    let config = TestConfigBuilder::new()
        .with_stream("ack-methods-stream")
        .with_consumer("ack-methods-consumer")
        .build_subscriber_config();

    let publisher = JetStreamEventPublisher::new(config.clone())
        .await
        .expect("Failed to create publisher");

    let subscriber = JetStreamEventSubscriber::new(config)
        .await
        .expect("Failed to create subscriber");

    // 发布测试事件
    let test_events = vec![
        TestEventGenerator::user_registered(Uuid::new_v4(), "ack1@example.com", "Ack Test 1"),
        TestEventGenerator::user_registered(Uuid::new_v4(), "ack2@example.com", "Ack Test 2"),
        TestEventGenerator::user_registered(Uuid::new_v4(), "ack3@example.com", "Ack Test 3"),
    ];

    for event in &test_events {
        publisher.publish(event).await.expect("Failed to publish");
    }

    tokio::time::sleep(Duration::from_millis(100)).await;

    let mut event_stream = subscriber
        .pull_subscribe_with_options(PullOptions {
            auto_ack: false,
            batch_size: 1, // 一次处理一个消息以便测试不同的确认方法
            max_wait: Duration::from_secs(2),
            ..Default::default()
        })
        .await
        .expect("Failed to create subscription");

    let mut message_count = 0;

    // 测试不同的确认方法
    while message_count < 3 {
        if let Ok(Some(Ok(event_message))) =
            timeout(Duration::from_secs(5), event_stream.next()).await
        {
            match message_count {
                0 => {
                    // 测试正常确认
                    event_message.ack().await.expect("Failed to ack");
                    println!("消息 {} 已正常确认", message_count + 1);
                }
                1 => {
                    // 测试报告进度（延长确认时间）
                    event_message
                        .in_progress()
                        .await
                        .expect("Failed to report progress");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    event_message
                        .ack()
                        .await
                        .expect("Failed to ack after progress");
                    println!("消息 {} 已报告进度后确认", message_count + 1);
                }
                2 => {
                    // 测试终止消息
                    event_message.term().await.expect("Failed to terminate");
                    println!("消息 {} 已终止", message_count + 1);
                }
                _ => unreachable!(),
            }
            message_count += 1;
        } else {
            println!("等待消息超时或出错");
            break;
        }
    }

    assert_eq!(message_count, 3);
    println!("✅ 消息确认方法测试通过");
}

#[tokio::test]
#[ignore] // 需要运行的 NATS JetStream 实例
async fn test_subscriber_statistics() {
    let config = TestConfigBuilder::new()
        .with_stream("stats-stream")
        .with_consumer("stats-consumer")
        .build_subscriber_config();

    let publisher = JetStreamEventPublisher::new(config.clone())
        .await
        .expect("Failed to create publisher");

    let subscriber = JetStreamEventSubscriber::new(config)
        .await
        .expect("Failed to create subscriber");

    // 初始统计信息应该为空
    let initial_stats = subscriber.stats().await;
    assert_eq!(initial_stats.messages_received, 0);

    // 发布一些事件
    let events = TestEventGenerator::generate_user_events(3);
    for event in &events {
        publisher.publish(event).await.expect("Failed to publish");
    }

    tokio::time::sleep(Duration::from_millis(100)).await;

    let mut event_stream = subscriber
        .pull_subscribe()
        .await
        .expect("Failed to subscribe");

    let mut processed_count = 0;
    let start_time = Instant::now();

    while processed_count < events.len() && start_time.elapsed() < Duration::from_secs(10) {
        if let Ok(Some(Ok(event_message))) =
            timeout(Duration::from_secs(2), event_stream.next()).await
        {
            event_message.ack().await.expect("Failed to ack");
            processed_count += 1;
        }
    }

    // 验证统计信息
    let final_stats = subscriber.stats().await;
    TestAssertions::assert_consumer_stats(&final_stats, processed_count as u64);

    assert!(final_stats.messages_received >= processed_count as u64);
    assert!(final_stats.messages_processed >= processed_count as u64);
    assert!(final_stats.messages_acked >= processed_count as u64);
    assert!(final_stats.average_processing_ms >= 0.0);
    assert!(final_stats.last_message_time.is_some());

    // 测试统计信息重置
    subscriber.reset_stats().await;
    let reset_stats = subscriber.stats().await;

    assert_eq!(reset_stats.messages_received, 0);
    assert_eq!(reset_stats.messages_processed, 0);
    assert_eq!(reset_stats.messages_acked, 0);
    assert_eq!(reset_stats.bytes_received, 0);
    assert!(reset_stats.last_message_time.is_none());

    println!(
        "✅ 订阅者统计信息测试通过 (处理了 {} 条消息)",
        processed_count
    );
}

#[tokio::test]
#[ignore] // 需要运行的 NATS JetStream 实例
async fn test_message_metadata_extraction() {
    let config = TestConfigBuilder::new()
        .with_stream("metadata-stream")
        .with_consumer("metadata-consumer")
        .build_subscriber_config();

    let publisher = JetStreamEventPublisher::new(config.clone())
        .await
        .expect("Failed to create publisher");

    let subscriber = JetStreamEventSubscriber::new(config)
        .await
        .expect("Failed to create subscriber");

    // 发布带有特定主题的事件
    let event = TestEventGenerator::user_registered(
        Uuid::new_v4(),
        "metadata@example.com",
        "Metadata Test User",
    );

    let specific_subject = "events.user.metadata-test";
    publisher
        .publish_to_subject(specific_subject, &event, PublishOptions::default())
        .await
        .expect("Failed to publish event");

    tokio::time::sleep(Duration::from_millis(100)).await;

    let mut event_stream = subscriber
        .pull_subscribe()
        .await
        .expect("Failed to subscribe");

    if let Ok(Some(Ok(event_message))) = timeout(Duration::from_secs(5), event_stream.next()).await
    {
        // 验证消息元数据
        let metadata = &event_message.metadata;

        assert_eq!(metadata.subject, specific_subject);
        assert!(metadata.sequence > 0);
        assert!(metadata.num_delivered > 0);
        assert!(!metadata.stream_name.is_empty());
        assert!(!metadata.consumer_name.is_empty());

        // 验证事件数据
        assert_eq!(event_message.event.event_type, "TestUserRegistered");
        assert!(!event_message.event.event_id.is_nil());
        assert_eq!(event_message.event.aggregate_id, event.user_id);

        event_message.ack().await.expect("Failed to ack");
        println!("✅ 消息元数据提取测试通过");
        println!("  - 主题: {}", metadata.subject);
        println!("  - 序列号: {}", metadata.sequence);
        println!("  - 投递次数: {}", metadata.num_delivered);
        println!("  - 流名称: {}", metadata.stream_name);
        println!("  - 消费者名称: {}", metadata.consumer_name);
    } else {
        panic!("Failed to receive message for metadata test");
    }
}

#[tokio::test]
#[ignore] // 需要运行的 NATS JetStream 实例
async fn test_concurrent_message_processing() {
    let config = TestConfigBuilder::new()
        .with_stream("concurrent-stream")
        .with_consumer("concurrent-consumer")
        .build_subscriber_config();

    let publisher = JetStreamEventPublisher::new(config.clone())
        .await
        .expect("Failed to create publisher");

    let subscriber = JetStreamEventSubscriber::new(config)
        .await
        .expect("Failed to create subscriber");

    // 发布大量事件
    let event_count = 20;
    let events = TestEventGenerator::generate_order_events(event_count);

    for event in &events {
        publisher.publish(event).await.expect("Failed to publish");
    }

    tokio::time::sleep(Duration::from_millis(200)).await;

    // 创建拉取订阅，设置较大的批次大小以支持并发处理
    let mut event_stream = subscriber
        .pull_subscribe_with_options(PullOptions {
            batch_size: 10,
            max_wait: Duration::from_secs(5),
            auto_ack: false,
            ..Default::default()
        })
        .await
        .expect("Failed to create subscription");

    let mut processed_messages = Vec::new();
    let start_time = Instant::now();

    // 并发处理消息
    while processed_messages.len() < events.len() && start_time.elapsed() < Duration::from_secs(20)
    {
        match timeout(Duration::from_secs(3), event_stream.next()).await {
            Ok(Some(Ok(event_message))) => {
                let event_type = event_message.event.event_type.clone();
                let sequence = event_message.metadata.sequence;

                // 模拟一些处理时间
                tokio::time::sleep(Duration::from_millis(10)).await;

                event_message.ack().await.expect("Failed to ack message");
                processed_messages.push((event_type, sequence));

                if processed_messages.len() % 5 == 0 {
                    println!("已处理 {} 条消息", processed_messages.len());
                }
            }
            Ok(Some(Err(e))) => {
                eprintln!("处理消息时出错: {}", e);
                break;
            }
            Ok(None) => {
                println!("流结束");
                break;
            }
            Err(_) => {
                println!("等待消息超时，当前已处理: {}", processed_messages.len());
                continue;
            }
        }
    }

    let processing_duration = start_time.elapsed();

    assert!(
        processed_messages.len() >= events.len(),
        "应该至少处理 {} 条消息，实际处理 {}",
        events.len(),
        processed_messages.len()
    );

    // 验证统计信息
    let stats = subscriber.stats().await;
    assert!(stats.messages_received >= processed_messages.len() as u64);
    assert!(stats.messages_acked >= processed_messages.len() as u64);

    println!("✅ 并发消息处理测试通过");
    println!("  - 处理消息数: {}", processed_messages.len());
    println!("  - 总处理时间: {:?}", processing_duration);
    println!(
        "  - 平均处理速度: {:.2} 消息/秒",
        processed_messages.len() as f64 / processing_duration.as_secs_f64()
    );
}

#[tokio::test]
async fn test_pull_options_default() {
    let options = PullOptions::default();

    assert_eq!(options.batch_size, 100);
    assert_eq!(options.max_wait, Duration::from_secs(30));
    assert!(options.auto_ack);
    assert_eq!(options.max_retries, 3);
    assert_eq!(options.retry_delay, Duration::from_secs(2));

    println!("✅ 拉取选项默认值测试通过");
}

#[tokio::test]
async fn test_consumer_stats_default() {
    let stats = ConsumerStats::default();

    assert_eq!(stats.messages_received, 0);
    assert_eq!(stats.bytes_received, 0);
    assert_eq!(stats.messages_processed, 0);
    assert_eq!(stats.messages_failed, 0);
    assert_eq!(stats.messages_acked, 0);
    assert_eq!(stats.messages_nacked, 0);
    assert_eq!(stats.average_processing_ms, 0.0);
    assert!(stats.last_message_time.is_none());
    assert_eq!(stats.consumer_lag, 0);

    println!("✅ 消费者统计信息默认值测试通过");
}
