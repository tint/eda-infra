//! # EDA PostgreSQL Extension
//!
//! PostgreSQL 实现的 EDA 基础设施扩展包。
//!
//! ## 特性
//!
//! - **生产就绪**: 完整的 PostgreSQL 事件存储实现
//! - **ACID 保证**: 利用 PostgreSQL 的事务特性
//! - **乐观并发控制**: 防止并发写入冲突
//! - **自动迁移**: 自动创建必需的数据库架构
//! - **连接池**: 高效的连接管理
//! - **健康检查**: 内置监控和诊断
//!
//! ## 快速开始
//!
//! ```rust,no_run
//! use eda_core::prelude::*;
//! use eda_postgres::PostgresEventStore;
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
//!     // 连接到 PostgreSQL
//!     let store = PostgresEventStore::new(
//!         "postgresql://user:password@localhost/events"
//!     ).await?;
//!     
//!     // 使用与核心包完全相同的 API
//!     let events = vec![/* your events */];
//!     let version = store.append_events(
//!         uuid::Uuid::new_v4(),
//!         None,
//!         events
//!     ).await?;
//!     
//!     Ok(())
//! }
//! ```

pub mod config;
pub mod event_store;

// Re-export for convenience
pub use config::{LogLevel, PostgresConfig, SslMode};
pub use event_store::PostgresEventStore;

// Re-export core types for convenience
pub use eda_core::prelude::*;

/// 预设模块，用于方便导入常用类型
pub mod prelude {
    pub use super::{LogLevel, PostgresConfig, PostgresEventStore, SslMode};
    pub use eda_core::prelude::*;
}
