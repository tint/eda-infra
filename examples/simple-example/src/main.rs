//! 简单的 EDA 核心包使用示例
//!
//! 展示如何使用轻量级的 eda-core 包来构建基本的事件驱动应用

use eda_core::prelude::*;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// 用户注册事件
#[derive(Debug, Clone, Serialize, Deserialize)]
struct UserRegistered {
    user_id: Uuid,
    email: String,
    name: String,
}

impl DomainEvent for UserRegistered {
    fn event_type(&self) -> &'static str {
        "UserRegistered"
    }

    fn aggregate_id(&self) -> Uuid {
        self.user_id
    }

    fn event_version(&self) -> u32 {
        1
    }
}

/// 用户邮箱更新事件
#[derive(Debug, Clone, Serialize, Deserialize)]
struct UserEmailUpdated {
    user_id: Uuid,
    old_email: String,
    new_email: String,
}

impl DomainEvent for UserEmailUpdated {
    fn event_type(&self) -> &'static str {
        "UserEmailUpdated"
    }

    fn aggregate_id(&self) -> Uuid {
        self.user_id
    }

    fn event_version(&self) -> u32 {
        1
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("🚀 EDA Core 轻量级示例启动");
    println!("============================");

    // 创建内存事件存储 - 零配置！
    let event_store = eda_core::memory::InMemoryEventStore::new();

    // 创建用户 ID
    let user_id = Uuid::new_v4();
    println!("👤 创建用户: {}", user_id);

    // 创建和存储用户注册事件
    let user_registered = UserRegistered {
        user_id,
        email: "john@example.com".to_string(),
        name: "John Doe".to_string(),
    };

    // 序列化事件
    let serialized_event = SerializedEvent::from_domain_event(user_registered, 1)?;

    // 存储事件
    println!("💾 存储用户注册事件...");
    let version = event_store
        .append_events(user_id, None, vec![serialized_event])
        .await?;

    println!("✅ 事件已存储，版本: {}", version);

    // 创建和存储邮箱更新事件
    let email_updated = UserEmailUpdated {
        user_id,
        old_email: "john@example.com".to_string(),
        new_email: "john.doe@example.com".to_string(),
    };

    let serialized_event = SerializedEvent::from_domain_event(email_updated, 2)?;

    println!("📧 更新用户邮箱...");
    let version = event_store
        .append_events(user_id, Some(1), vec![serialized_event])
        .await?;

    println!("✅ 邮箱更新事件已存储，版本: {}", version);

    // 加载事件流
    println!("📖 加载事件流...");
    let stream = event_store.load_events(user_id, None, None).await?;

    println!("📋 事件流包含 {} 个事件:", stream.events.len());
    for (index, event) in stream.events.iter().enumerate() {
        println!(
            "  {}. {} (版本 {})",
            index + 1,
            event.event_type,
            event.sequence_number
        );
    }

    // 健康检查
    println!("🏥 执行健康检查...");
    let health = event_store.health_check().await;
    println!("💚 存储状态: {:?}", health.status);

    // 获取统计信息
    let stats = event_store.get_statistics().await?;
    println!("📊 统计信息:");
    println!("  • 总事件数: {}", stats.total_events);
    println!("  • 总流数: {}", stats.total_streams);

    println!("============================");
    println!("🎉 示例完成！");
    println!("💡 核心包依赖极轻，编译快速，适合开发和测试");

    Ok(())
}
