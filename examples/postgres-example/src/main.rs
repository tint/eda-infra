//! PostgreSQL 扩展使用示例
//!
//! 这个示例演示了如何使用 EDA PostgreSQL 扩展来存储和检索事件
//!
//! 使用方法:
//! 1. 启动 PostgreSQL 数据库:
//!    docker run --name eda-postgres \
//!      -e POSTGRES_PASSWORD=password \
//!      -e POSTGRES_DB=eda_events \
//!      -p 5432:5432 \
//!      -d postgres:15
//!
//! 2. 运行示例:
//!    cargo run --bin postgres-example
//!    
//!    或者指定自定义数据库 URL:
//!    cargo run --bin postgres-example -- --database-url postgresql://user:pass@localhost/db

use anyhow::Result;
use chrono::{DateTime, Utc};
use clap::Parser;
use eda_postgres::prelude::*;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tracing::{error, info, warn};
use uuid::Uuid;

/// 命令行参数
#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    /// 数据库连接 URL
    #[arg(
        short,
        long,
        default_value = "postgresql://postgres:password@localhost:5432/eda_events"
    )]
    database_url: String,

    /// 是否启用详细日志
    #[arg(short, long)]
    verbose: bool,

    /// 事件数量
    #[arg(short, long, default_value = "10")]
    count: usize,
}

/// 用户账户聚合的领域事件
#[derive(Debug, Clone, Serialize, Deserialize)]
struct UserAccountCreated {
    pub user_id: Uuid,
    pub email: String,
    pub username: String,
    pub full_name: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct UserProfileUpdated {
    pub user_id: Uuid,
    pub full_name: Option<String>,
    pub email: Option<String>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct UserAccountSuspended {
    pub user_id: Uuid,
    pub reason: String,
    pub suspended_until: Option<DateTime<Utc>>,
    pub suspended_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct UserAccountDeleted {
    pub user_id: Uuid,
    pub deleted_at: DateTime<Utc>,
}

/// 创建示例事件
fn create_sample_events(user_id: Uuid) -> Result<Vec<SerializedEvent>> {
    let mut events = Vec::new();
    let now = Utc::now();

    // 1. 账户创建事件
    let created_event = UserAccountCreated {
        user_id,
        email: "john.doe@example.com".to_string(),
        username: "johndoe".to_string(),
        full_name: "John Doe".to_string(),
        created_at: now,
    };

    events.push(SerializedEvent {
        event_id: Uuid::new_v4(),
        event_type: "UserAccountCreated".to_string(),
        aggregate_id: user_id,
        sequence_number: 1,
        timestamp: now,
        event_version: 1,
        data: serde_json::to_value(&created_event)?,
        metadata: Some(EventMetadata {
            correlation_id: Some(Uuid::new_v4()),
            causation_id: None,
            user_id: Some(user_id),
            custom: {
                let mut map = HashMap::new();
                map.insert("source".to_string(), "registration_service".to_string());
                map.insert("ip_address".to_string(), "192.168.1.100".to_string());
                map
            },
        }),
    });

    // 2. 用户资料更新事件
    let updated_event = UserProfileUpdated {
        user_id,
        full_name: Some("John Smith".to_string()),
        email: Some("john.smith@example.com".to_string()),
        updated_at: now + chrono::Duration::minutes(30),
    };

    events.push(SerializedEvent {
        event_id: Uuid::new_v4(),
        event_type: "UserProfileUpdated".to_string(),
        aggregate_id: user_id,
        sequence_number: 2,
        timestamp: now + chrono::Duration::minutes(30),
        event_version: 1,
        data: serde_json::to_value(&updated_event)?,
        metadata: Some(EventMetadata {
            correlation_id: Some(Uuid::new_v4()),
            causation_id: None,
            user_id: Some(user_id),
            custom: {
                let mut map = HashMap::new();
                map.insert("source".to_string(), "profile_service".to_string());
                map
            },
        }),
    });

    // 3. 账户暂停事件
    let suspended_event = UserAccountSuspended {
        user_id,
        reason: "违反使用条款".to_string(),
        suspended_until: Some(now + chrono::Duration::days(7)),
        suspended_at: now + chrono::Duration::hours(24),
    };

    events.push(SerializedEvent {
        event_id: Uuid::new_v4(),
        event_type: "UserAccountSuspended".to_string(),
        aggregate_id: user_id,
        sequence_number: 3,
        timestamp: now + chrono::Duration::hours(24),
        event_version: 1,
        data: serde_json::to_value(&suspended_event)?,
        metadata: Some(EventMetadata {
            correlation_id: Some(Uuid::new_v4()),
            causation_id: None,
            user_id: Some(Uuid::new_v4()), // 管理员用户
            custom: {
                let mut map = HashMap::new();
                map.insert("source".to_string(), "admin_service".to_string());
                map.insert("admin_id".to_string(), Uuid::new_v4().to_string());
                map
            },
        }),
    });

    Ok(events)
}

/// 演示基本的事件存储操作
async fn demonstrate_basic_operations(store: &PostgresEventStore) -> Result<()> {
    info!("🔍 演示基本事件存储操作");

    let user_id = Uuid::new_v4();
    info!("📝 为用户 {} 创建事件序列", user_id);

    // 创建并保存事件
    let events = create_sample_events(user_id)?;
    info!("💾 保存 {} 个事件到数据库", events.len());

    let version = store.append_events(user_id, None, events.clone()).await?;

    info!("✅ 事件已保存，当前版本: {}", version);

    // 加载事件
    info!("📖 从数据库加载事件");
    let stream = store.load_events(user_id, None, None).await?;

    info!("📚 加载了 {} 个事件:", stream.events.len());
    for (idx, event) in stream.events.iter().enumerate() {
        info!(
            "  {}: {} (序列号: {}, 时间: {})",
            idx + 1,
            event.event_type,
            event.sequence_number,
            event.timestamp.format("%Y-%m-%d %H:%M:%S")
        );

        // 打印元数据
        if let Some(metadata) = &event.metadata {
            if !metadata.custom.is_empty() {
                info!("    元数据: {:?}", metadata.custom);
            }
        }
    }

    // 验证事件内容
    for (_idx, event) in stream.events.iter().enumerate() {
        match event.event_type.as_str() {
            "UserAccountCreated" => {
                let created: UserAccountCreated = serde_json::from_value(event.data.clone())?;
                info!(
                    "  详情: 用户 {} 创建账户，邮箱: {}",
                    created.username, created.email
                );
            }
            "UserProfileUpdated" => {
                let updated: UserProfileUpdated = serde_json::from_value(event.data.clone())?;
                if let Some(name) = &updated.full_name {
                    info!("  详情: 用户资料更新，新姓名: {}", name);
                }
            }
            "UserAccountSuspended" => {
                let suspended: UserAccountSuspended = serde_json::from_value(event.data.clone())?;
                info!("  详情: 账户暂停，原因: {}", suspended.reason);
            }
            _ => {}
        }
    }

    // 获取流版本
    let current_version = store.get_stream_version(user_id).await?;
    info!("🔢 流当前版本: {}", current_version);

    // 检查流是否存在
    let exists = store.stream_exists(user_id).await?;
    info!("✨ 流是否存在: {}", exists);

    Ok(())
}

/// 演示乐观并发控制
async fn demonstrate_concurrency_control(store: &PostgresEventStore) -> Result<()> {
    info!("🔒 演示乐观并发控制");

    let user_id = Uuid::new_v4();

    // 首先创建一个事件
    let initial_event = vec![SerializedEvent {
        event_id: Uuid::new_v4(),
        event_type: "UserAccountCreated".to_string(),
        aggregate_id: user_id,
        sequence_number: 1,
        timestamp: Utc::now(),
        event_version: 1,
        data: serde_json::json!({
            "user_id": user_id,
            "email": "test@example.com",
            "username": "testuser",
            "full_name": "Test User",
            "created_at": Utc::now()
        }),
        metadata: None,
    }];

    let version = store.append_events(user_id, None, initial_event).await?;
    info!("✅ 初始事件已创建，版本: {}", version);

    // 使用正确的预期版本添加新事件
    let correct_version_event = vec![SerializedEvent {
        event_id: Uuid::new_v4(),
        event_type: "UserProfileUpdated".to_string(),
        aggregate_id: user_id,
        sequence_number: 2,
        timestamp: Utc::now(),
        event_version: 1,
        data: serde_json::json!({
            "user_id": user_id,
            "full_name": "Updated Name",
            "updated_at": Utc::now()
        }),
        metadata: None,
    }];

    let result = store
        .append_events(user_id, Some(version), correct_version_event)
        .await;

    match result {
        Ok(new_version) => {
            info!("✅ 使用正确预期版本添加事件成功，新版本: {}", new_version);
        }
        Err(e) => {
            error!("❌ 意外错误: {}", e);
            return Err(e.into());
        }
    }

    // 尝试使用错误的预期版本添加事件
    let wrong_version_event = vec![SerializedEvent {
        event_id: Uuid::new_v4(),
        event_type: "UserAccountDeleted".to_string(),
        aggregate_id: user_id,
        sequence_number: 3,
        timestamp: Utc::now(),
        event_version: 1,
        data: serde_json::json!({
            "user_id": user_id,
            "deleted_at": Utc::now()
        }),
        metadata: None,
    }];

    let result = store
        .append_events(user_id, Some(1), wrong_version_event) // 使用过期的版本号
        .await;

    match result {
        Ok(_) => {
            warn!("🤔 期望的并发冲突没有发生");
        }
        Err(InfrastructureError::EventStore(EventStoreError::ConcurrencyConflict {
            expected_version,
            actual_version,
        })) => {
            info!(
                "✅ 乐观并发控制工作正常: 期望版本 {}, 实际版本 {}",
                expected_version, actual_version
            );
        }
        Err(e) => {
            error!("❌ 意外错误类型: {}", e);
            return Err(e.into());
        }
    }

    Ok(())
}

/// 演示批量操作和统计信息
async fn demonstrate_batch_operations(store: &PostgresEventStore, count: usize) -> Result<()> {
    info!("📊 演示批量操作和统计信息");

    // 创建多个用户的事件
    let mut all_events = Vec::new();
    let mut user_ids = Vec::new();

    for i in 0..count {
        let user_id = Uuid::new_v4();
        user_ids.push(user_id);

        let events = create_sample_events(user_id)?;
        for event in events {
            all_events.push((user_id, event));
        }

        if i % 100 == 0 {
            info!("📝 已生成 {} 个用户的事件", i + 1);
        }
    }

    info!("💾 批量保存 {} 个用户的事件", count);

    // 批量保存事件
    let start = std::time::Instant::now();
    for (user_id, events) in
        all_events
            .into_iter()
            .fold(HashMap::new(), |mut acc, (user_id, event)| {
                acc.entry(user_id).or_insert_with(Vec::new).push(event);
                acc
            })
    {
        store.append_events(user_id, None, events).await?;
    }
    let duration = start.elapsed();

    info!("⏱️  批量保存完成，耗时: {:?}", duration);

    // 获取统计信息
    let stats = store.get_statistics().await?;
    info!("📈 数据库统计信息:");
    info!("  总事件数: {}", stats.total_events);
    info!("  总流数: {}", stats.total_streams);
    if let Some(oldest) = stats.oldest_event_timestamp {
        info!("  最老事件时间: {}", oldest.format("%Y-%m-%d %H:%M:%S"));
    }
    if let Some(newest) = stats.newest_event_timestamp {
        info!("  最新事件时间: {}", newest.format("%Y-%m-%d %H:%M:%S"));
    }

    // 演示流加载
    if !user_ids.is_empty() {
        let sample_user = user_ids[0];
        info!("📖 加载样本用户 {} 的事件", sample_user);

        let stream = store.load_events(sample_user, None, None).await?;
        info!("📚 该用户有 {} 个事件", stream.events.len());

        // 部分加载
        let partial_stream = store.load_events(sample_user, Some(1), Some(2)).await?;
        info!(
            "📑 部分加载 (版本>1, 最多2个): {} 个事件",
            partial_stream.events.len()
        );
    }

    Ok(())
}

/// 演示健康检查
async fn demonstrate_health_check(store: &PostgresEventStore) -> Result<()> {
    info!("🏥 演示健康检查");

    let health = store.health_check().await;

    match health.status {
        HealthState::Healthy => {
            info!("✅ 数据库健康状态: 健康");
        }
        HealthState::Degraded => {
            warn!("⚠️  数据库健康状态: 降级");
        }
        HealthState::Unhealthy => {
            error!("❌ 数据库健康状态: 不健康");
        }
    }

    if let Some(details) = &health.details {
        info!("📋 健康检查详情: {}", details);
    }

    if let Some(message) = &health.message {
        info!("💬 健康检查消息: {}", message);
    }

    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();

    // 设置日志
    let log_level = if args.verbose { "debug" } else { "info" };
    unsafe { std::env::set_var("RUST_LOG", format!("postgres_example={}", log_level)); }
    tracing_subscriber::fmt::init();

    info!("🚀 PostgreSQL 扩展演示开始");
    info!("📊 数据库 URL: {}", args.database_url);
    info!("🔢 事件数量: {}", args.count);

    // 创建 PostgreSQL 配置
    let config = PostgresConfig::from_url(&args.database_url)
        .map_err(|e| {
            error!("❌ 无效的数据库 URL: {}", e);
            anyhow::anyhow!("数据库 URL 解析失败: {}", e)
        })?
        .with_events_table("demo_events")
        .with_pool_size(5, 20)
        .with_auto_migrate(true)
        .with_logging(args.verbose, LogLevel::Info);

    // 连接数据库
    info!("🔗 连接到 PostgreSQL 数据库...");
    let store = PostgresEventStore::with_config(config).await.map_err(|e| {
        error!("❌ 无法连接到数据库: {}", e);
        anyhow::anyhow!("数据库连接失败: {}", e)
    })?;

    info!("✅ 数据库连接成功");

    // 运行演示
    if let Err(e) = demonstrate_health_check(&store).await {
        error!("❌ 健康检查演示失败: {}", e);
    }

    println!();

    if let Err(e) = demonstrate_basic_operations(&store).await {
        error!("❌ 基本操作演示失败: {}", e);
    }

    println!();

    if let Err(e) = demonstrate_concurrency_control(&store).await {
        error!("❌ 并发控制演示失败: {}", e);
    }

    println!();

    if let Err(e) = demonstrate_batch_operations(&store, args.count).await {
        error!("❌ 批量操作演示失败: {}", e);
    }

    println!();
    info!("🎉 PostgreSQL 扩展演示完成");
    info!("💡 提示: 您可以使用数据库客户端查看 'demo_events' 表中的数据");

    Ok(())
}
