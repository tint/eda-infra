//! PostgreSQL 扩展包集成测试

use eda_postgres::prelude::*;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// 测试用的领域事件
#[derive(Debug, Clone, Serialize, Deserialize)]
struct UserCreated {
    user_id: Uuid,
    email: String,
    name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct UserUpdated {
    user_id: Uuid,
    email: Option<String>,
    name: Option<String>,
}

#[tokio::test]
#[ignore] // 需要运行的 PostgreSQL 实例
async fn test_postgres_event_store_basic_operations() {
    // 这个测试需要一个运行的 PostgreSQL 实例
    // 您可以使用以下命令启动一个测试数据库：
    // docker run --name postgres-test -e POSTGRES_PASSWORD=test -e POSTGRES_DB=eda_test -p 5432:5432 -d postgres:15

    let database_url = std::env::var("TEST_DATABASE_URL")
        .unwrap_or_else(|_| "postgresql://postgres:test@localhost:5432/eda_test".to_string());

    let config = PostgresConfig::from_url(&database_url)
        .expect("Valid database URL")
        .with_events_table("test_events")
        .with_auto_migrate(true);

    let store = PostgresEventStore::with_config(config)
        .await
        .expect("Failed to create event store");

    let aggregate_id = Uuid::new_v4();

    // 创建一些测试事件
    let user_created = UserCreated {
        user_id: aggregate_id,
        email: "test@example.com".to_string(),
        name: "Test User".to_string(),
    };

    let user_updated = UserUpdated {
        user_id: aggregate_id,
        email: Some("newemail@example.com".to_string()),
        name: None,
    };

    let events = vec![
        SerializedEvent {
            event_id: Uuid::new_v4(),
            event_type: "UserCreated".to_string(),
            aggregate_id,
            sequence_number: 1,
            timestamp: chrono::Utc::now(),
            event_version: 1,
            data: serde_json::to_value(&user_created).unwrap(),
            metadata: Some(EventMetadata {
                correlation_id: None,
                causation_id: None,
                user_id: None,
                custom: {
                    let mut map = std::collections::HashMap::new();
                    map.insert("source".to_string(), "test".to_string());
                    map.insert("user_agent".to_string(), "integration_test".to_string());
                    map
                },
            }),
        },
        SerializedEvent {
            event_id: Uuid::new_v4(),
            event_type: "UserUpdated".to_string(),
            aggregate_id,
            sequence_number: 2,
            timestamp: chrono::Utc::now(),
            event_version: 1,
            data: serde_json::to_value(&user_updated).unwrap(),
            metadata: None,
        },
    ];

    // 测试追加事件
    let version = store
        .append_events(aggregate_id, None, events.clone())
        .await
        .expect("Failed to append events");

    assert_eq!(version, 2);

    // 测试加载事件
    let stream = store
        .load_events(aggregate_id, None, None)
        .await
        .expect("Failed to load events");

    assert_eq!(stream.events.len(), 2);
    assert_eq!(stream.events[0].event_type, "UserCreated");
    assert_eq!(stream.events[1].event_type, "UserUpdated");

    // 测试获取流版本
    let current_version = store
        .get_stream_version(aggregate_id)
        .await
        .expect("Failed to get stream version");

    assert_eq!(current_version, 2);

    // 测试流存在性检查
    let exists = store
        .stream_exists(aggregate_id)
        .await
        .expect("Failed to check stream existence");

    assert!(exists);

    // 测试获取统计信息
    let stats = store
        .get_statistics()
        .await
        .expect("Failed to get statistics");

    assert!(stats.total_events >= 2);
    assert!(stats.total_streams >= 1);

    // 测试健康检查
    let health = store.health_check().await;
    assert!(health.status == HealthStatus::healthy("PostgresEventStore").status);

    // 清理：删除测试流
    store
        .delete_stream(aggregate_id)
        .await
        .expect("Failed to delete stream");

    // 验证流已被删除
    let exists_after_delete = store
        .stream_exists(aggregate_id)
        .await
        .expect("Failed to check stream existence");

    assert!(!exists_after_delete);

    println!("✅ PostgreSQL 事件存储基础操作测试通过");
}

#[tokio::test]
#[ignore] // 需要运行的 PostgreSQL 实例
async fn test_postgres_event_store_concurrency() {
    let database_url = std::env::var("TEST_DATABASE_URL")
        .unwrap_or_else(|_| "postgresql://postgres:test@localhost:5432/eda_test".to_string());

    let store = PostgresEventStore::new(&database_url)
        .await
        .expect("Failed to create event store");

    let aggregate_id = Uuid::new_v4();

    // 首先添加一个事件
    let initial_event = vec![SerializedEvent {
        event_id: Uuid::new_v4(),
        event_type: "Initial".to_string(),
        aggregate_id,
        sequence_number: 1,
        timestamp: chrono::Utc::now(),
        event_version: 1,
        data: serde_json::json!({"data": "initial"}),
        metadata: None,
    }];

    let version = store
        .append_events(aggregate_id, None, initial_event)
        .await
        .expect("Failed to append initial event");

    assert_eq!(version, 1);

    // 测试乐观并发控制 - 使用正确的预期版本
    let correct_version_event = vec![SerializedEvent {
        event_id: Uuid::new_v4(),
        event_type: "CorrectVersion".to_string(),
        aggregate_id,
        sequence_number: 2,
        timestamp: chrono::Utc::now(),
        event_version: 1,
        data: serde_json::json!({"data": "correct"}),
        metadata: None,
    }];

    let result = store
        .append_events(aggregate_id, Some(1), correct_version_event)
        .await;

    assert!(result.is_ok());
    assert_eq!(result.unwrap(), 2);

    // 测试乐观并发控制 - 使用错误的预期版本
    let wrong_version_event = vec![SerializedEvent {
        event_id: Uuid::new_v4(),
        event_type: "WrongVersion".to_string(),
        aggregate_id,
        sequence_number: 3,
        timestamp: chrono::Utc::now(),
        event_version: 1,
        data: serde_json::json!({"data": "wrong"}),
        metadata: None,
    }];

    let result = store
        .append_events(aggregate_id, Some(1), wrong_version_event) // 预期版本为1，但实际为2
        .await;

    assert!(result.is_err());

    // 验证错误类型
    match result.unwrap_err() {
        InfrastructureError::EventStore(EventStoreError::ConcurrencyConflict {
            expected_version,
            actual_version,
        }) => {
            assert_eq!(expected_version, 1);
            assert_eq!(actual_version, 2);
        }
        _ => panic!("Expected concurrency conflict error"),
    }

    // 清理
    store.delete_stream(aggregate_id).await.unwrap();

    println!("✅ PostgreSQL 事件存储并发控制测试通过");
}

#[tokio::test]
#[ignore] // 需要运行的 PostgreSQL 实例
async fn test_postgres_config_validation() {
    // 测试默认配置
    let config = PostgresConfig::default();
    assert!(config.validate().is_ok());

    // 测试空数据库 URL
    let mut config = PostgresConfig::default();
    config.database_url = "".to_string();
    assert!(config.validate().is_err());

    // 测试无效的连接池配置
    config.database_url = "postgresql://localhost/test".to_string();
    config.max_connections = 0;
    assert!(config.validate().is_err());

    config.max_connections = 10;
    config.min_connections = 20;
    assert!(config.validate().is_err());

    // 测试构建器方法
    let config = PostgresConfig::default()
        .with_events_table("custom_events")
        .with_pool_size(5, 25)
        .with_auto_migrate(false)
        .with_logging(true, LogLevel::Debug)
        .with_ssl_mode(SslMode::Require);

    assert_eq!(config.events_table, "custom_events");
    assert_eq!(config.min_connections, 5);
    assert_eq!(config.max_connections, 25);
    assert!(!config.auto_migrate);
    assert!(config.enable_logging);
    assert!(matches!(config.log_level, LogLevel::Debug));
    assert!(matches!(config.ssl_mode, SslMode::Require));

    println!("✅ PostgreSQL 配置验证测试通过");
}

/// 用于运行需要真实 PostgreSQL 实例的测试的辅助函数
///
/// 使用方法:
/// ```bash
/// # 启动测试数据库
/// docker run --name postgres-test \
///   -e POSTGRES_PASSWORD=test \
///   -e POSTGRES_DB=eda_test \
///   -p 5432:5432 \
///   -d postgres:15
///
/// # 运行测试 (移除 ignore 标记)
/// TEST_DATABASE_URL=postgresql://postgres:test@localhost:5432/eda_test cargo test -- --ignored
///
/// # 清理
/// docker stop postgres-test && docker rm postgres-test
/// ```
#[allow(dead_code)]
fn setup_test_database_instructions() {
    println!("要运行集成测试，请：");
    println!("1. 启动测试数据库:");
    println!("   docker run --name postgres-test \\");
    println!("     -e POSTGRES_PASSWORD=test \\");
    println!("     -e POSTGRES_DB=eda_test \\");
    println!("     -p 5432:5432 \\");
    println!("     -d postgres:15");
    println!();
    println!("2. 设置环境变量并运行测试:");
    println!(
        "   TEST_DATABASE_URL=postgresql://postgres:test@localhost:5432/eda_test cargo test -- --ignored"
    );
    println!();
    println!("3. 清理:");
    println!("   docker stop postgres-test && docker rm postgres-test");
}
