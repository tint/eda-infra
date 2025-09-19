//! JetStream 发布者专项测试
//!
//! 这些测试专门针对 JetStream 发布者的功能，包括发布性能、
//! 错误处理、统计信息、批量发布等。

mod common;

use common::*;
use eda_jetstream::prelude::*;
use std::time::{Duration, Instant};
use uuid::Uuid;

#[tokio::test]
#[ignore] // 需要运行的 NATS JetStream 实例
async fn test_publisher_creation_and_configuration() {
    let config = TestConfigBuilder::new()
        .with_stream("publisher-test-stream")
        .with_consumer("publisher-test-consumer")
        .build();

    // 测试发布者创建
    let publisher = JetStreamEventPublisher::new(config.clone())
        .await
        .expect("Failed to create publisher");

    // 验证配置
    let pub_config = publisher.config();
    assert_eq!(pub_config.stream.name, "publisher-test-stream");
    assert_eq!(pub_config.consumer.name, "publisher-test-consumer");

    // 验证初始统计信息
    let stats = publisher.stats().await;
    assert_eq!(stats.messages_published, 0);
    assert_eq!(stats.successful_publishes, 0);
    assert_eq!(stats.failed_publishes, 0);
    assert_eq!(stats.bytes_published, 0);
    assert!(stats.last_publish_time.is_none());

    println!("✅ 发布者创建和配置测试通过");
}

#[tokio::test]
#[ignore] // 需要运行的 NATS JetStream 实例
async fn test_single_event_publishing() {
    let config = TestConfigBuilder::new()
        .with_stream("single-event-stream")
        .build();

    let publisher = JetStreamEventPublisher::new(config)
        .await
        .expect("Failed to create publisher");

    let user_id = Uuid::new_v4();
    let event =
        TestEventGenerator::user_registered(user_id, "single@example.com", "Single Test User");

    let start_time = Instant::now();

    // 发布事件
    let ack = publisher
        .publish(&event)
        .await
        .expect("Failed to publish event");

    let publish_duration = start_time.elapsed();

    // 验证发布确认
    TestAssertions::assert_publish_ack(&ack, "single-event-stream");
    assert!(ack.subject.contains("TestUserRegistered"));

    // 验证统计信息
    let stats = publisher.stats().await;
    assert_eq!(stats.messages_published, 1);
    assert_eq!(stats.successful_publishes, 1);
    assert_eq!(stats.failed_publishes, 0);
    assert!(stats.bytes_published > 0);
    assert!(stats.last_publish_time.is_some());
    assert!(stats.average_latency_ms >= 0.0);

    println!("✅ 单事件发布测试通过 (耗时: {:?})", publish_duration);
}

#[tokio::test]
#[ignore] // 需要运行的 NATS JetStream 实例
async fn test_batch_publishing() {
    let config = TestConfigBuilder::new().with_stream("batch-stream").build();

    let publisher = JetStreamEventPublisher::new(config)
        .await
        .expect("Failed to create publisher");

    // 创建批量事件
    let events = vec![
        (
            "events.user.reg1".to_string(),
            TestEventGenerator::user_registered(
                Uuid::new_v4(),
                "batch1@example.com",
                "Batch User 1",
            ),
        ),
        (
            "events.user.reg2".to_string(),
            TestEventGenerator::user_registered(
                Uuid::new_v4(),
                "batch2@example.com",
                "Batch User 2",
            ),
        ),
        (
            "events.user.reg3".to_string(),
            TestEventGenerator::user_registered(
                Uuid::new_v4(),
                "batch3@example.com",
                "Batch User 3",
            ),
        ),
    ];

    let start_time = Instant::now();

    // 批量发布
    let acks = publisher
        .publish_batch(events)
        .await
        .expect("Failed to publish batch");

    let batch_duration = start_time.elapsed();

    // 验证批量发布结果
    assert_eq!(acks.len(), 3);

    for (i, ack) in acks.iter().enumerate() {
        assert_eq!(ack.subject, format!("events.user.reg{}", i + 1));
        TestAssertions::assert_publish_ack(ack, "batch-stream");
    }

    // 验证统计信息
    let stats = publisher.stats().await;
    assert_eq!(stats.messages_published, 3);
    assert_eq!(stats.successful_publishes, 3);
    assert_eq!(stats.failed_publishes, 0);

    println!("✅ 批量发布测试通过 (3条消息，耗时: {:?})", batch_duration);
}

#[tokio::test]
#[ignore] // 需要运行的 NATS JetStream 实例
async fn test_publish_to_specific_subject() {
    let config = TestConfigBuilder::new()
        .with_stream("specific-subject-stream")
        .with_subjects(vec!["custom.*".to_string(), "events.>".to_string()])
        .build();

    let publisher = JetStreamEventPublisher::new(config)
        .await
        .expect("Failed to create publisher");

    let event = TestEventGenerator::user_registered(
        Uuid::new_v4(),
        "specific@example.com",
        "Specific Subject User",
    );

    // 测试发布到特定主题
    let subjects = vec![
        "custom.user.registered",
        "events.user.created",
        "events.custom.action",
    ];

    for subject in subjects {
        let ack = publisher
            .publish_to_subject(subject, &event, PublishOptions::default())
            .await
            .expect(&format!("Failed to publish to subject: {}", subject));

        assert_eq!(ack.subject, subject);
        TestAssertions::assert_publish_ack(&ack, "specific-subject-stream");
    }

    // 验证统计信息
    let stats = publisher.stats().await;
    assert_eq!(stats.messages_published, 3);
    assert_eq!(stats.successful_publishes, 3);

    println!("✅ 特定主题发布测试通过");
}

#[tokio::test]
#[ignore] // 需要运行的 NATS JetStream 实例
async fn test_publish_with_options() {
    let config = TestConfigBuilder::new()
        .with_stream("options-stream")
        .build();

    let publisher = JetStreamEventPublisher::new(config)
        .await
        .expect("Failed to create publisher");

    let event = TestEventGenerator::user_registered(
        Uuid::new_v4(),
        "options@example.com",
        "Options Test User",
    );

    // 测试带头部信息的发布
    let mut headers = std::collections::HashMap::new();
    headers.insert("content-type".to_string(), "application/json".to_string());
    headers.insert("source".to_string(), "test-suite".to_string());

    let options = PublishOptions {
        headers: Some(headers),
        message_id: Some("test-message-123".to_string()),
        timeout: Some(Duration::from_secs(10)),
        ..Default::default()
    };

    let ack = publisher
        .publish_to_subject("events.user.with-options", &event, options)
        .await
        .expect("Failed to publish with options");

    TestAssertions::assert_publish_ack(&ack, "options-stream");
    assert_eq!(ack.subject, "events.user.with-options");

    println!("✅ 带选项发布测试通过");
}

#[tokio::test]
#[ignore] // 需要运行的 NATS JetStream 实例
async fn test_publish_performance() {
    let config = TestConfigBuilder::new()
        .with_stream("performance-stream")
        .build();

    let publisher = JetStreamEventPublisher::new(config)
        .await
        .expect("Failed to create publisher");

    let event_count = 100;
    let events = TestEventGenerator::generate_user_events(event_count);

    // 性能测试：连续发布
    let start_time = Instant::now();

    let mut successful_publishes = 0;
    for event in events {
        match publisher.publish(&event).await {
            Ok(_) => successful_publishes += 1,
            Err(e) => eprintln!("Failed to publish event: {}", e),
        }
    }

    let total_duration = start_time.elapsed();
    let avg_latency = total_duration.as_millis() as f64 / event_count as f64;

    // 验证性能指标
    assert!(successful_publishes >= event_count); // >= 因为可能生成额外的更新事件
    assert!(avg_latency < 100.0); // 平均延迟应该小于100ms

    // 验证统计信息
    let stats = publisher.stats().await;
    assert!(stats.messages_published >= event_count as u64);
    assert!(stats.successful_publishes >= event_count as u64);
    assert_eq!(stats.failed_publishes, 0);
    assert!(stats.average_latency_ms >= 0.0);

    println!(
        "✅ 性能测试通过 ({}条消息，总耗时: {:?}，平均延迟: {:.2}ms)",
        successful_publishes, total_duration, avg_latency
    );
}

#[tokio::test]
#[ignore] // 需要运行的 NATS JetStream 实例  
async fn test_publish_timeout() {
    let config = TestConfigBuilder::new()
        .with_stream("timeout-stream")
        .build();

    let publisher = JetStreamEventPublisher::new(config)
        .await
        .expect("Failed to create publisher");

    let event = TestEventGenerator::user_registered(
        Uuid::new_v4(),
        "timeout@example.com",
        "Timeout Test User",
    );

    // 测试极短的超时时间 - 这可能会导致超时
    let very_short_timeout = Duration::from_nanos(1);
    let options = PublishOptions {
        timeout: Some(very_short_timeout),
        ..Default::default()
    };

    // 尝试发布 - 可能成功也可能超时，取决于网络延迟
    let result = publisher
        .publish_to_subject("events.user.timeout", &event, options)
        .await;

    // 验证要么成功，要么是超时错误
    match result {
        Ok(_) => println!("发布成功（网络很快）"),
        Err(e) => {
            let error_msg = format!("{}", e);
            // 检查是否是超时相关的错误
            assert!(error_msg.contains("timeout") || error_msg.contains("Timeout"));
            println!("发布超时（符合预期）: {}", e);
        }
    }

    println!("✅ 发布超时测试通过");
}

#[tokio::test]
#[ignore] // 需要运行的 NATS JetStream 实例
async fn test_publisher_statistics_reset() {
    let config = TestConfigBuilder::new()
        .with_stream("stats-reset-stream")
        .build();

    let publisher = JetStreamEventPublisher::new(config)
        .await
        .expect("Failed to create publisher");

    // 发布几个事件以产生统计数据
    for i in 0..5 {
        let event = TestEventGenerator::user_registered(
            Uuid::new_v4(),
            &format!("stats{}@example.com", i),
            &format!("Stats User {}", i),
        );

        publisher
            .publish(&event)
            .await
            .expect("Failed to publish event");
    }

    // 验证统计信息存在
    let stats_before = publisher.stats().await;
    assert!(stats_before.messages_published >= 5);
    assert!(stats_before.successful_publishes >= 5);
    assert!(stats_before.bytes_published > 0);
    assert!(stats_before.last_publish_time.is_some());

    // 重置统计信息
    publisher.reset_stats().await;

    // 验证统计信息已重置
    let stats_after = publisher.stats().await;
    assert_eq!(stats_after.messages_published, 0);
    assert_eq!(stats_after.successful_publishes, 0);
    assert_eq!(stats_after.failed_publishes, 0);
    assert_eq!(stats_after.bytes_published, 0);
    assert_eq!(stats_after.average_latency_ms, 0.0);
    assert!(stats_after.last_publish_time.is_none());

    println!("✅ 发布者统计信息重置测试通过");
}

#[tokio::test]
#[ignore] // 需要运行的 NATS JetStream 实例
async fn test_publish_serialized_event() {
    let config = TestConfigBuilder::new()
        .with_stream("serialized-stream")
        .build();

    let publisher = JetStreamEventPublisher::new(config)
        .await
        .expect("Failed to create publisher");

    // 创建一个预序列化的事件
    let user_id = Uuid::new_v4();
    let event_id = Uuid::new_v4();

    let serialized_event = eda_core::traits::SerializedEvent {
        event_id,
        event_type: "PreSerializedEvent".to_string(),
        aggregate_id: user_id,
        sequence_number: 1,
        timestamp: chrono::Utc::now(),
        event_version: 1,
        data: serde_json::json!({
            "message": "This is a pre-serialized event",
            "value": 42
        }),
        metadata: None,
    };

    let ack = publisher
        .publish_serialized(
            "events.pre-serialized",
            &serialized_event,
            PublishOptions::default(),
        )
        .await
        .expect("Failed to publish serialized event");

    TestAssertions::assert_publish_ack(&ack, "serialized-stream");
    assert_eq!(ack.subject, "events.pre-serialized");

    // 验证统计信息
    let stats = publisher.stats().await;
    assert_eq!(stats.messages_published, 1);
    assert_eq!(stats.successful_publishes, 1);

    println!("✅ 预序列化事件发布测试通过");
}

#[tokio::test]
async fn test_publish_options_default() {
    let options = PublishOptions::default();

    assert!(options.headers.is_none());
    assert!(options.message_id.is_none());
    assert!(options.expected_last_sequence.is_none());
    assert!(options.expected_last_message_id.is_none());
    assert!(options.expected_stream.is_none());
    assert_eq!(options.timeout, Some(Duration::from_secs(30)));

    println!("✅ 发布选项默认值测试通过");
}

#[tokio::test]
async fn test_publishing_stats_default() {
    let stats = PublishingStats::default();

    assert_eq!(stats.messages_published, 0);
    assert_eq!(stats.bytes_published, 0);
    assert_eq!(stats.successful_publishes, 0);
    assert_eq!(stats.failed_publishes, 0);
    assert_eq!(stats.retried_publishes, 0);
    assert_eq!(stats.average_latency_ms, 0.0);
    assert!(stats.last_publish_time.is_none());

    println!("✅ 发布统计信息默认值测试通过");
}

// 辅助函数：创建并发布测试事件
#[allow(dead_code)]
async fn create_and_publish_test_events(
    publisher: &JetStreamEventPublisher,
    count: usize,
) -> Result<Vec<PublishAck>, JetStreamError> {
    let mut acks = Vec::new();

    for i in 0..count {
        let event = TestEventGenerator::user_registered(
            Uuid::new_v4(),
            &format!("test{}@example.com", i),
            &format!("Test User {}", i),
        );

        let ack = publisher.publish(&event).await?;
        acks.push(ack);
    }

    Ok(acks)
}
