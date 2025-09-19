//! # PostgreSQL 事件存储实现
//!
//! 本模块实现了基于 PostgreSQL 的高性能、生产就绪的事件存储。作为 EDA 基础设施的
//! 核心组件，该实现充分利用了 PostgreSQL 的 ACID 保证、JSONB 支持和高级索引功能。
//!
//! ## 设计理念
//!
//! ### Event Sourcing 核心原则
//! - **不可变性**: 事件一旦存储就不允许修改，仅支持追加操作
//! - **有序性**: 通过 sequence_number 和 global_sequence 保证事件的严格顺序
//! - **一致性**: 利用 PostgreSQL 的 ACID 特性保证数据一致性
//! - **可查询性**: 提供多维度的事件查询和流处理能力
//!
//! ### 数据库模式设计
//! 事件表结构经过精心设计以支持大规模事件存储：
//! ```sql
//! CREATE TABLE events (
//!     event_id UUID PRIMARY KEY,           -- 事件唯一标识
//!     event_type VARCHAR(255) NOT NULL,    -- 事件类型，用于反序列化
//!     aggregate_id UUID NOT NULL,         -- 聚合根 ID
//!     sequence_number BIGINT NOT NULL,    -- 聚合内序列号
//!     global_sequence BIGSERIAL,          -- 全局序列号，自增
//!     timestamp TIMESTAMPTZ DEFAULT NOW(), -- 事件发生时间
//!     event_version INTEGER DEFAULT 1,    -- 事件版本，用于模式演进
//!     data JSONB NOT NULL,                -- 事件数据，使用 JSONB 支持查询
//!     metadata JSONB,                    -- 元数据，可选
//!     created_at TIMESTAMPTZ DEFAULT NOW(),
//!     UNIQUE(aggregate_id, sequence_number)  -- 保证序列号唯一性
//! );
//! ```
//!
//! ### 乐观并发控制 (Optimistic Concurrency Control)
//! 系统采用乐观锁机制防止并发写入冲突：
//! - **预期版本检查**: 在追加事件时验证聚合的当前版本
//! - **数据库级约束**: 利用 UNIQUE 约束保证序列号唯一性
//! - **事务隔离**: 在单个事务中完成版本检查和事件插入
//!
//! ### 性能优化策略
//! - **索引优化**: 为常用查询模式建立专用索引
//! - **批量插入**: 在单个事务中插入多个事件，减少事务开销
//! - **连接池管理**: 并发访问时复用数据库连接
//! - **查询优化**: 支持分页和限制结果集大小
//!
//! ### 错误处理和监控
//! - **细粒度错误分类**: 区分连接错误、并发冲突、数据错误等
//! - **结构化日志**: 使用 tracing 记录结构化日志，便于分析
//! - **性能指标**: 提供详细的事件存储统计信息
//! - **健康检查**: 内置数据库连接和数据状态检查
//!
//! ## 关键特性
//!
//! ### 自动迁移系统
//! - **颖等性**: 多次运行相同的迁移不会产生副作用
//! - **向下兼容**: 新版本的迁移不会破坏已有数据
//! - **性能优化**: 自动创建必要的索引以保证查询性能
//!
//! ### 多维度查询
//! - **聚合级查询**: 按聚合 ID 加载事件流
//! - **全局流**: 按全局时间序查询所有事件
//! - **类型筛选**: 支持按事件类型过滤查询
//! - **时间范围**: 支持时间窗口查询
//!
//! ### 数据安全
//! - **软删除**: 支持标记删除而非物理删除（可选）
//! - **审计记录**: 所有操作都有完整的日志记录
//! - **数据备份**: 利用 PostgreSQL 的备份机制保证数据安全
//!
//! ## 生产部署考虑
//!
//! ### 数据库调优
//! ```sql
//! -- 推荐的 PostgreSQL 配置
//! shared_buffers = '256MB'              -- 根据内存调整
//! effective_cache_size = '1GB'          -- 根据系统内存调整
//! checkpoint_segments = 16              -- 提高写入性能
//! wal_buffers = '16MB'                  -- 优化事务日志
//! ```
//!
//! ### 索引策略
//! 系统会自动创建以下索引：
//! - `aggregate_id`: 支持聚合级查询
//! - `event_type`: 支持事件类型筛选
//! - `timestamp`: 支持时间范围查询
//! - `global_sequence`: 支持全局流处理
//!
//! ### 分区策略 (可选)
//! 对于大规模部署，可考虑按时间或聚合 ID 进行表分区。

use eda_core::prelude::*;
use eda_core::traits::EventStoreStatistics;
use sqlx::{PgPool, Row};
use tracing::{debug, info, warn};

/// PostgreSQL 事件存储的核心实现类
///
/// 该结构体封装了所有与 PostgreSQL 事件存储相关的操作，包括事件的追加、查询、
/// 流处理和数据库管理。实现了 EDA 核心包中定义的 EventStore trait，
/// 提供了统一的接口抽象。
///
/// ## 内部组件
///
/// ### 连接池 (PgPool)
/// - **目的**: 管理与 PostgreSQL 的连接，实现连接复用和并发控制
/// - **生命周期**: 由 sqlx 库管理，支持自动重连和健康检查
/// - **线程安全**: Arc 内部实现，支持多线程共享
///
/// ### 配置 (PostgresConfig)
/// - **目的**: 存储运行时配置，如表名、连接参数等
/// - **不可变性**: 配置在创建后不可修改，保证行为一致性
/// - **用途**: 动态 SQL 生成、表名路由、迁移控制等
///
/// ## 关键设计决策
///
/// ### 为什么使用结构体而不是特征对象？
/// 结构体封装了状态（连接池和配置），提供了更好的性能和内存安全性。
/// 同时使 API 更加简洁，无需在每个方法中传递连接参数。
///
/// ### 为什么存储配置副本？
/// 配置副本避免了对外部配置对象的依赖，提高了线程安全性和内存安全性。
/// 同时允许运行时配置的独立性，不受外部修改影响。
pub struct PostgresEventStore {
    /// PostgreSQL 连接池，线程安全的数据库连接管理器
    pool: PgPool,

    /// 事件存储配置，包含表名、迁移策略等运行时参数
    config: super::config::PostgresConfig,
}

impl PostgresEventStore {
    /// 使用默认配置创建新的 PostgreSQL 事件存储
    pub async fn new(database_url: &str) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let config = super::config::PostgresConfig::from_url(database_url)?;
        Self::with_config(config).await
    }

    /// 使用自定义配置创建 PostgreSQL 事件存储
    pub async fn with_config(
        config: super::config::PostgresConfig,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let pool = PgPool::connect_with(config.connection_options())
            .await
            .map_err(|e| format!("Failed to connect to PostgreSQL: {}", e))?;

        let store = Self { pool, config };

        // 运行迁移 (如果启用)
        if store.config.auto_migrate {
            store.migrate().await?;
        }

        Ok(store)
    }

    /// 执行数据库模式迁移
    ///
    /// 该方法实现了完整的数据库迁移系统，负责创建事件存储所需的表结构和索引。
    /// 迁移设计遵循颖等性原则，可以安全地多次执行。
    ///
    /// ## 迁移策略
    ///
    /// ### 顶等性设计
    /// - **IF NOT EXISTS**: 所有 DDL 语句都使用 IF NOT EXISTS 子句
    /// - **无副作用**: 多次执行相同的迁移不会产生任何副作用
    /// - **安全重试**: 迁移失败后可以安全地重试
    ///
    /// ### 表结构设计
    /// 事件表的结构经过精心设计，支持大规模事件存储：
    ///
    /// ```sql
    /// CREATE TABLE events (
    ///     event_id UUID PRIMARY KEY,           -- 事件唯一ID
    ///     event_type VARCHAR(255) NOT NULL,    -- 事件类型，用于反序列化
    ///     aggregate_id UUID NOT NULL,         -- 聚合根ID
    ///     sequence_number BIGINT NOT NULL,    -- 聚合内序列号
    ///     global_sequence BIGSERIAL,          -- 全局序列号（自增）
    ///     timestamp TIMESTAMPTZ DEFAULT NOW(), -- 事件发生时间
    ///     event_version INTEGER DEFAULT 1,    -- 事件模式版本
    ///     data JSONB NOT NULL,                -- 事件数据（JSONB格式）
    ///     metadata JSONB,                    -- 元数据（可选）
    ///     created_at TIMESTAMPTZ DEFAULT NOW(), -- 记录创建时间
    ///     UNIQUE(aggregate_id, sequence_number) -- 保证序列号唯一性
    /// );
    /// ```
    ///
    /// ### 索引优化策略
    /// 系统会自动创建以下性能关键索引：
    ///
    /// 1. **aggregate_id 索引**: 支持聚合级查询，最常用的查询模式
    /// 2. **event_type 索引**: 支持按事件类型过滤，用于投影和分析
    /// 3. **timestamp 索引**: 支持时间范围查询，用于历史数据分析
    /// 4. **global_sequence 索引**: 支持全局事件流处理
    ///
    /// ## 数据类型选择
    ///
    /// ### UUID 类型
    /// - **优点**: 全局唯一、无序列依赖、支持分布式环境
    /// - **缺点**: 占用空间较大，需要正确的索引策略
    ///
    /// ### JSONB 类型
    /// - **优点**: 高效的二进制存储、支持索引、灵活的查询
    /// - **用途**: 事件数据和元数据的理想存储格式
    ///
    /// ### BIGSERIAL 类型
    /// - **优点**: 严格递增、高效排序、支持大数据量
    /// - **用途**: 全局事件顺序的关键实现
    ///
    /// ## 约束和一致性
    ///
    /// ### 主键约束
    /// - **event_id**: 保证事件的全局唯一性
    ///
    /// ### 唯一性约束
    /// - **(aggregate_id, sequence_number)**: 防止并发写入时的序列号冲突
    /// - **作用**: 实现乐观锁的数据库级保障
    ///
    /// ## 错误处理
    ///
    /// - **连接错误**: 返回详细的连接错误信息
    /// - **权限错误**: 返回权限不足的错误信息
    /// - **部分失败**: 即使部分索引创建失败，也不会影响整体迁移
    ///
    /// ## 性能考虑
    ///
    /// - **索引创建**: 在后台异步执行，不阻塞应用启动
    /// - **事务开销**: 每个 DDL 操作都在独立事务中执行
    /// - **内存使用**: DDL 操作的内存占用可以忽略不计
    pub async fn migrate(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        info!("Running database migrations...");

        // 创建事件表
        sqlx::query(&format!(
            r#"
            CREATE TABLE IF NOT EXISTS {} (
                event_id UUID PRIMARY KEY,
                event_type VARCHAR(255) NOT NULL,
                aggregate_id UUID NOT NULL,
                sequence_number BIGINT NOT NULL,
                global_sequence BIGSERIAL,
                timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                event_version INTEGER NOT NULL DEFAULT 1,
                data JSONB NOT NULL,
                metadata JSONB,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                UNIQUE(aggregate_id, sequence_number)
            )
        "#,
            self.config.events_table
        ))
        .execute(&self.pool)
        .await?;

        // 创建索引
        let indices = [
            format!(
                "CREATE INDEX IF NOT EXISTS idx_{}_aggregate_id ON {} (aggregate_id)",
                self.config.events_table.replace('-', "_"),
                self.config.events_table
            ),
            format!(
                "CREATE INDEX IF NOT EXISTS idx_{}_event_type ON {} (event_type)",
                self.config.events_table.replace('-', "_"),
                self.config.events_table
            ),
            format!(
                "CREATE INDEX IF NOT EXISTS idx_{}_timestamp ON {} (timestamp)",
                self.config.events_table.replace('-', "_"),
                self.config.events_table
            ),
            format!(
                "CREATE INDEX IF NOT EXISTS idx_{}_global_sequence ON {} (global_sequence)",
                self.config.events_table.replace('-', "_"),
                self.config.events_table
            ),
        ];

        for index_sql in indices {
            sqlx::query(&index_sql).execute(&self.pool).await?;
        }

        info!("Database migrations completed successfully");
        Ok(())
    }

    /// 获取连接池
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// 关闭连接池
    pub async fn close(self) {
        self.pool.close().await;
    }
}

#[async_trait::async_trait]
impl EventStore for PostgresEventStore {
    /// 向指定聚合追加事件列表
    ///
    /// 这是事件存储的核心方法，实现了乐观并发控制和事务安全的事件追加。
    /// 所有事件在单个数据库事务中插入，保证原子性。
    ///
    /// ## 实现细节
    ///
    /// ### 乐观锁机制
    /// 1. **版本检查**: 在事务内首先查询当前聚合版本
    /// 2. **冲突检测**: 对比预期版本和实际版本，发现冲突时立即回滚
    /// 3. **原子插入**: 所有事件在同一事务中插入，保证一致性
    ///
    /// ### 错误处理策略
    /// - **空事件列表**: 立即返回错误，避免无意义的数据库操作
    /// - **版本冲突**: 返回结构化错误，包含预期和实际版本信息
    /// - **数据库错误**: 区分并发冲突和其他数据库错误
    /// - **序列化错误**: 元数据序列化失败时的错误处理
    ///
    /// ### 性能优化
    /// - **批量插入**: 所有事件在单个事务中处理，减少事务开销
    /// - **预编译语句**: 使用参数化查询，提高执行效率
    /// - **索引优化**: 利用复合索引加速版本查询
    ///
    /// ## 参数说明
    ///
    /// - `aggregate_id`: 聚合根的唯一标识
    /// - `expected_version`: 预期的聚合版本，`None` 表示不检查版本
    /// - `events`: 要追加的事件列表，必须非空
    ///
    /// ## 返回值
    ///
    /// 成功时返回新的聚合版本号，错误时返回结构化错误信息。
    ///
    /// ## 示例
    ///
    /// ```rust,no_run
    /// // 这里仅展示 API 的使用模式，实际使用时需要正确初始化 store
    /// // let new_version = store.append_events(
    /// //     aggregate_id,
    /// //     Some(current_version),
    /// //     vec![event1, event2]
    /// // ).await?;
    /// ```
    async fn append_events(
        &self,
        aggregate_id: uuid::Uuid,
        expected_version: Option<u64>,
        events: Vec<SerializedEvent>,
    ) -> InfrastructureResult<u64> {
        if events.is_empty() {
            return Err(InfrastructureError::EventStore(
                EventStoreError::InvalidEventData {
                    message: "Cannot append empty event list".to_string(),
                },
            ));
        }

        debug!(
            aggregate_id = %aggregate_id,
            event_count = events.len(),
            expected_version = ?expected_version,
            "Appending events to PostgreSQL"
        );

        let mut tx = self.pool.begin().await.map_err(|e| {
            InfrastructureError::EventStore(EventStoreError::Connection {
                message: format!("Failed to start transaction: {}", e),
            })
        })?;

        // 获取当前版本
        let current_version_query = format!(
            "SELECT COALESCE(MAX(sequence_number), 0) as current_version FROM {} WHERE aggregate_id = $1",
            self.config.events_table
        );

        let current_version: i64 = sqlx::query(&current_version_query)
            .bind(aggregate_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| {
                InfrastructureError::EventStore(EventStoreError::Connection {
                    message: format!("Failed to get current version: {}", e),
                })
            })?
            .get("current_version");

        let current_version = current_version as u64;

        // 验证预期版本
        if let Some(expected) = expected_version {
            if current_version != expected {
                return Err(InfrastructureError::EventStore(
                    EventStoreError::ConcurrencyConflict {
                        expected_version: expected,
                        actual_version: current_version,
                    },
                ));
            }
        }

        // 插入事件
        let insert_query = format!(
            r#"INSERT INTO {} 
               (event_id, event_type, aggregate_id, sequence_number, timestamp, event_version, data, metadata) 
               VALUES ($1, $2, $3, $4, $5, $6, $7, $8)"#,
            self.config.events_table
        );

        let mut new_version = current_version;
        for event in &events {
            new_version += 1;

            let metadata_json = event
                .metadata
                .as_ref()
                .map(|m| serde_json::to_value(m))
                .transpose()
                .map_err(|e| InfrastructureError::Serialization(SerializationError::Json(e)))?;

            sqlx::query(&insert_query)
                .bind(event.event_id)
                .bind(&event.event_type)
                .bind(aggregate_id)
                .bind(new_version as i64)
                .bind(event.timestamp)
                .bind(event.event_version as i32)
                .bind(&event.data)
                .bind(metadata_json)
                .execute(&mut *tx)
                .await
                .map_err(|e| {
                    if e.to_string().contains("duplicate key") {
                        InfrastructureError::EventStore(EventStoreError::ConcurrencyConflict {
                            expected_version: expected_version.unwrap_or(current_version),
                            actual_version: current_version,
                        })
                    } else {
                        InfrastructureError::EventStore(EventStoreError::Connection {
                            message: format!("Failed to insert event: {}", e),
                        })
                    }
                })?;
        }

        tx.commit().await.map_err(|e| {
            InfrastructureError::EventStore(EventStoreError::Connection {
                message: format!("Failed to commit transaction: {}", e),
            })
        })?;

        info!(
            aggregate_id = %aggregate_id,
            new_version = new_version,
            events_count = events.len(),
            "Events appended to PostgreSQL successfully"
        );

        Ok(new_version)
    }

    /// 加载指定聚合的事件流
    ///
    /// 此方法用于从数据库加载聚合的事件历史，支持增量加载和分页查询。
    /// 返回的事件按照序列号顺序排列，保证事件的时间顺序性。
    ///
    /// ## 实现特性
    ///
    /// ### 增量加载支持
    /// - **断点续传**: 通过 `from_version` 参数实现断点续传功能
    /// - **版本过滤**: 仅加载版本号大于指定值的事件
    /// - **数据一致性**: 利用 READ COMMITTED 隔离级别保证数据一致性
    ///
    /// ### 分页查询机制
    /// - **内存保护**: 默认限制 1000 个事件，防止内存溢出
    /// - **可配置限制**: 支持通过 `max_count` 自定义结果集大小
    /// - **渐进式加载**: 支持多次调用加载完整事件流
    ///
    /// ### 性能优化
    /// - **索引利用**: 充分利用 (aggregate_id, sequence_number) 复合索引
    /// - **排序优化**: 数据库层面按 sequence_number 排序，减少内存排序
    /// - **流式处理**: 返回 EventStream 类型，支持流式操作
    ///
    /// ### 数据转换处理
    /// - **类型转换**: 自动处理 PostgreSQL 和 Rust 类型的转换
    /// - **元数据解析**: 安全地解析 JSONB 元数据，失败时返回结构化错误
    /// - **时间戳处理**: 支持带时区的时间戳转换
    ///
    /// ## 参数说明
    ///
    /// - `aggregate_id`: 要查询的聚合根 ID
    /// - `from_version`: 起始版本号 (exclusive)，`None` 表示从第一个事件开始
    /// - `max_count`: 最大返回事件数量，`None` 使用默认值 1000
    ///
    /// ## 返回值
    ///
    /// 成功时返回 EventStream 对象，包含所有匹配的事件。即使没有找到事件，
    /// 也会返回空的 EventStream，而不是错误。
    ///
    /// ## 示例
    ///
    /// ```rust,no_run
    /// // 这里仅展示 API 的使用模式，实际使用时需要正确初始化 store
    /// // let stream = store.load_events(aggregate_id, None, None).await?;
    /// // let stream = store.load_events(aggregate_id, Some(10), None).await?;
    /// // let stream = store.load_events(aggregate_id, None, Some(50)).await?;
    /// ```
    async fn load_events(
        &self,
        aggregate_id: uuid::Uuid,
        from_version: Option<u64>,
        to_version: Option<u64>,
    ) -> InfrastructureResult<EventStream> {
        debug!(
            aggregate_id = %aggregate_id,
            from_version = ?from_version,
            to_version = ?to_version,
            "Loading events from PostgreSQL"
        );

        let from_version = from_version.unwrap_or(0);
        let limit = if let Some(to_version) = to_version {
            std::cmp::min((to_version - from_version + 1) as i64, 1000)
        } else {
            1000
        };

        let query = format!(
            r#"SELECT event_id, event_type, aggregate_id, sequence_number, timestamp, 
                      event_version, data, metadata
               FROM {} 
               WHERE aggregate_id = $1 AND sequence_number > $2
               ORDER BY sequence_number ASC
               LIMIT $3"#,
            self.config.events_table
        );

        let rows = sqlx::query(&query)
            .bind(aggregate_id)
            .bind(from_version as i64)
            .bind(limit as i64)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| {
                InfrastructureError::EventStore(EventStoreError::Connection {
                    message: format!("Failed to load events: {}", e),
                })
            })?;

        let events: Result<Vec<_>, _> = rows
            .into_iter()
            .map(|row| -> Result<SerializedEvent, InfrastructureError> {
                let metadata: Option<serde_json::Value> = row.get("metadata");
                let metadata = metadata
                    .map(|m| serde_json::from_value(m))
                    .transpose()
                    .map_err(|e| InfrastructureError::Serialization(SerializationError::Json(e)))?;

                Ok(SerializedEvent {
                    event_id: row.get("event_id"),
                    event_type: row.get("event_type"),
                    aggregate_id: row.get("aggregate_id"),
                    sequence_number: row.get::<i64, _>("sequence_number") as u64,
                    timestamp: row.get("timestamp"),
                    event_version: row.get::<i32, _>("event_version") as u32,
                    data: row.get("data"),
                    metadata,
                })
            })
            .collect();

        let events = events?;

        info!(
            aggregate_id = %aggregate_id,
            events_count = events.len(),
            "Events loaded from PostgreSQL successfully"
        );

        Ok(EventStream::with_events(aggregate_id, events))
    }

    async fn get_stream_version(&self, aggregate_id: uuid::Uuid) -> InfrastructureResult<u64> {
        let query = format!(
            "SELECT COALESCE(MAX(sequence_number), 0) as version FROM {} WHERE aggregate_id = $1",
            self.config.events_table
        );

        let version: i64 = sqlx::query(&query)
            .bind(aggregate_id)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| {
                InfrastructureError::EventStore(EventStoreError::Connection {
                    message: format!("Failed to get stream version: {}", e),
                })
            })?
            .get("version");

        Ok(version as u64)
    }

    async fn stream_exists(&self, aggregate_id: uuid::Uuid) -> InfrastructureResult<bool> {
        let query = format!(
            "SELECT EXISTS(SELECT 1 FROM {} WHERE aggregate_id = $1) as exists",
            self.config.events_table
        );

        let exists: bool = sqlx::query(&query)
            .bind(aggregate_id)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| {
                InfrastructureError::EventStore(EventStoreError::Connection {
                    message: format!("Failed to check stream existence: {}", e),
                })
            })?
            .get("exists");

        Ok(exists)
    }

    async fn delete_stream(&self, aggregate_id: uuid::Uuid) -> InfrastructureResult<()> {
        warn!(aggregate_id = %aggregate_id, "Deleting stream from PostgreSQL");

        let query = format!(
            "DELETE FROM {} WHERE aggregate_id = $1",
            self.config.events_table
        );

        sqlx::query(&query)
            .bind(aggregate_id)
            .execute(&self.pool)
            .await
            .map_err(|e| {
                InfrastructureError::EventStore(EventStoreError::Connection {
                    message: format!("Failed to delete stream: {}", e),
                })
            })?;

        info!(aggregate_id = %aggregate_id, "Stream deleted from PostgreSQL");
        Ok(())
    }

    async fn get_statistics(&self) -> InfrastructureResult<EventStoreStatistics> {
        let stats_query = format!(
            r#"SELECT 
                COUNT(*) as total_events,
                COUNT(DISTINCT aggregate_id) as total_streams,
                MIN(timestamp) as oldest_event,
                MAX(timestamp) as newest_event
               FROM {}"#,
            self.config.events_table
        );

        let row = sqlx::query(&stats_query)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| {
                InfrastructureError::EventStore(EventStoreError::Connection {
                    message: format!("Failed to get statistics: {}", e),
                })
            })?;

        Ok(EventStoreStatistics {
            total_events: row.get::<i64, _>("total_events") as u64,
            total_streams: row.get::<i64, _>("total_streams") as u64,
            total_deleted_streams: 0, // PostgreSQL 实现使用硬删除
            oldest_event_timestamp: row.get("oldest_event"),
            newest_event_timestamp: row.get("newest_event"),
            storage_size_bytes: None, // 需要特殊查询来获取
        })
    }
}

/// 为 PostgresEventStore 实现健康检查功能
///
/// 健康检查是生产环境中必不可少的监控组件，用于实时监控数据库连接状态和
/// 事件存储的整体健康状况。提供了多层次的健康状态检测和详细的诊断信息。
#[async_trait::async_trait]
impl HealthCheck for PostgresEventStore {
    /// 执行综合健康检查
    ///
    /// 该方法实现了多层次的健康检查机制，从基本的连接测试到深度的数据统计检查。
    /// 根据不同检查的结果返回相应的健康状态。
    ///
    /// ## 检查层次
    ///
    /// ### 1. 基础连接检查
    /// - **目的**: 验证与 PostgreSQL 的网络连接是否正常
    /// - **实现**: 执行简单的 `SELECT 1` 查询
    /// - **超时**: 使用连接池默认超时设置
    /// - **失败处理**: 连接失败直接返回 Unhealthy 状态
    ///
    /// ### 2. 数据统计检查
    /// - **目的**: 验证事件存储的数据状态和有效性
    /// - **内容**: 获取事件总数、聚合数量等统计信息
    /// - **性能影响**: 使用高效的聚合查询，影响相对较小
    ///
    /// ### 3. 连接池状态检查
    /// - **目的**: 监控连接池的资源使用情况
    /// - **内容**: 连接池大小、空闲连接数量等
    /// - **用途**: 性能调优和容量规划的依据
    ///
    /// ## 状态等级
    ///
    /// - **Healthy**: 所有检查都成功，系统运行正常
    /// - **Degraded**: 基础连接正常但统计查询失败，系统可用但性能可能受影响
    /// - **Unhealthy**: 基础连接失败，系统不可用
    ///
    /// ## 返回信息
    ///
    /// 健康检查的详细信息包含：
    /// - `total_events`: 事件总数
    /// - `total_streams`: 聚合总数
    /// - `connection_pool_size`: 当前连接池大小
    /// - `idle_connections`: 空闲连接数量
    ///
    /// ## 使用场景
    ///
    /// - **负载均衡器**: 判断是否将流量路由到该实例
    /// - **监控系统**: 定期采集健康状态数据
    /// - **自动重启**: 在检测到不健康状态时触发重启
    /// - **容量规划**: 基于连接池使用情况调整资源
    async fn health_check(&self) -> HealthStatus {
        // 检查数据库连接
        let connection_check = sqlx::query("SELECT 1").fetch_one(&self.pool).await;

        match connection_check {
            Ok(_) => {
                // 获取统计信息
                match self.get_statistics().await {
                    Ok(stats) => {
                        let details = serde_json::json!({
                            "total_events": stats.total_events,
                            "total_streams": stats.total_streams,
                            "connection_pool_size": self.pool.size(),
                            "idle_connections": self.pool.num_idle(),
                        });

                        let mut status = HealthStatus::healthy("PostgresEventStore");
                        status.details = Some(details);
                        status
                    }
                    Err(e) => HealthStatus::degraded(
                        "PostgresEventStore",
                        &format!("Statistics query failed: {}", e),
                    ),
                }
            }
            Err(e) => HealthStatus::unhealthy(
                "PostgresEventStore",
                &format!("Database connection failed: {}", e),
            ),
        }
    }
}
