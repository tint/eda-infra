# PostgreSQL 事件存储适配器

本文档介绍如何在 EDA 基础设施库中使用 PostgreSQL 事件存储适配器。

## 概述

PostgreSQL 适配器提供了一个生产就绪的事件存储实现，具有以下特性：

- **ACID 保证**: 利用 PostgreSQL 的事务特性确保数据一致性
- **乐观并发控制**: 防止并发写入冲突
- **自动模式迁移**: 自动创建必要的数据库表和索引
- **连接池管理**: 高效的数据库连接管理
- **健康检查**: 内置健康状态监控
- **性能优化**: 针对事件存储场景优化的查询
- **可配置**: 灵活的配置选项

## 依赖项

在 `Cargo.toml` 中启用 `postgres` 特性：

```toml
[dependencies]
eda-infra = { version = "0.1", features = ["postgres"] }
```

## 数据库设置

### 1. 安装 PostgreSQL

```bash
# macOS
brew install postgresql
brew services start postgresql

# Ubuntu/Debian
sudo apt-get install postgresql postgresql-contrib
sudo systemctl start postgresql

# Docker
docker run --name postgres -e POSTGRES_PASSWORD=password -p 5432:5432 -d postgres
```

### 2. 创建数据库

```bash
# 连接到 PostgreSQL
psql -h localhost -U postgres

# 创建数据库
CREATE DATABASE eda_events;

# 创建用户（可选）
CREATE USER eda_user WITH PASSWORD 'secure_password';
GRANT ALL PRIVILEGES ON DATABASE eda_events TO eda_user;
```

## 基本使用

### 简单连接

```rust
use eda_infra::prelude::*;

#[tokio::main]
async fn main() -> Result<()> {
    let database_url = "postgresql://postgres:password@localhost/eda_events";
    let event_store = PostgresEventStore::new(database_url).await?;
    
    // 使用事件存储...
    
    Ok(())
}
```

### 高级配置

```rust
use eda_infra::prelude::*;

#[tokio::main]
async fn main() -> Result<()> {
    let event_store = PostgresEventStoreBuilder::new("postgresql://localhost/eda_events")
        .max_connections(20)           // 最大连接数
        .connect_timeout(30)           // 连接超时（秒）
        .auto_migrate(true)            // 自动迁移
        .events_table("custom_events") // 自定义表名
        .log_queries(true)             // 启用查询日志
        .build()
        .await?;
    
    Ok(())
}
```

## 事件操作

### 存储事件

```rust
let user_id = Uuid::new_v4();

// 创建领域事件
#[derive(Clone, Debug, Serialize, Deserialize)]
struct UserRegistered {
    user_id: Uuid,
    email: String,
}

impl DomainEvent for UserRegistered {
    fn event_type(&self) -> &'static str { "UserRegistered" }
    fn aggregate_id(&self) -> Uuid { self.user_id }
}

let event = UserRegistered {
    user_id,
    email: "user@example.com".to_string(),
};

// 序列化并存储事件
let serialized_event = SerializedEvent::from_domain_event(event, 1)?;
let version = event_store
    .append_events(user_id, None, vec![serialized_event])
    .await?;

println!("Events stored with version: {}", version);
```

### 加载事件

```rust
// 加载特定聚合的事件
let events = event_store
    .load_events(user_id, None, None)
    .await?;

println!("Loaded {} events", events.events.len());

// 从特定版本开始加载
let events_from_v2 = event_store
    .load_events(user_id, Some(2), Some(100))
    .await?;

// 加载全局事件流
let all_events = event_store
    .load_all_events(StreamPosition::at(0), Some(1000))
    .await?;
```

### 乐观并发控制

```rust
// 获取当前版本
let current_version = event_store.get_stream_version(user_id).await?;

// 使用期望版本添加事件
let new_event = SerializedEvent::from_domain_event(some_event, current_version + 1)?;

match event_store.append_events(user_id, Some(current_version), vec![new_event]).await {
    Ok(new_version) => {
        println!("Events appended successfully. New version: {}", new_version);
    }
    Err(InfrastructureError::EventStore(EventStoreError::ConcurrencyConflict { .. })) => {
        println!("Concurrency conflict detected. Please retry.");
    }
    Err(e) => {
        println!("Error: {}", e);
    }
}
```

## 数据库架构

### Events 表

```sql
CREATE TABLE events (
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
);

-- 性能索引
CREATE INDEX idx_events_aggregate_id ON events (aggregate_id);
CREATE INDEX idx_events_event_type ON events (event_type);
CREATE INDEX idx_events_timestamp ON events (timestamp);
CREATE INDEX idx_events_global_sequence ON events (global_sequence);
```

### Snapshots 表

```sql
CREATE TABLE snapshots (
    aggregate_id UUID NOT NULL,
    aggregate_type VARCHAR(255) NOT NULL,
    version BIGINT NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    data JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (aggregate_id, version)
);

-- 性能索引
CREATE INDEX idx_snapshots_aggregate_type ON snapshots (aggregate_type);
CREATE INDEX idx_snapshots_timestamp ON snapshots (timestamp);
```

## 配置选项

| 选项 | 默认值 | 描述 |
|------|--------|------|
| `database_url` | - | PostgreSQL 连接字符串 |
| `max_connections` | 10 | 连接池最大连接数 |
| `connect_timeout_secs` | 30 | 连接超时时间（秒） |
| `auto_migrate` | true | 是否自动运行数据库迁移 |
| `events_table` | "events" | 事件表名 |
| `snapshots_table` | "snapshots" | 快照表名 |
| `log_queries` | false | 是否记录查询日志 |

## 连接字符串格式

```
postgresql://[user[:password]@][host][:port][/dbname][?param1=value1&...]
```

示例：
- `postgresql://localhost/mydb`
- `postgresql://user:password@localhost:5432/mydb`
- `postgresql://localhost/mydb?sslmode=require`
- `postgresql://user:password@host1:5432,host2:5432/mydb?target_session_attrs=read-write`

## 环境变量

可以使用以下环境变量：

```bash
export DATABASE_URL="postgresql://postgres:password@localhost/eda_events"
export RUST_LOG="info"
```

## 监控和健康检查

```rust
// 健康检查
let health = event_store.health_check().await;
if health.status == HealthState::Healthy {
    println!("Event store is healthy");
} else {
    println!("Event store is unhealthy: {:?}", health.message);
}

// 获取统计信息
let stats = event_store.get_statistics().await?;
println!("Total events: {}", stats.total_events);
println!("Total streams: {}", stats.total_streams);
```

## 生产部署建议

### 性能优化

1. **连接池配置**
   ```rust
   .max_connections(50)  // 根据应用负载调整
   .connect_timeout(10)
   ```

2. **索引优化**
   - 确保已创建必要的索引
   - 考虑为特定查询模式添加复合索引

3. **查询优化**
   - 使用 `max_count` 限制结果集大小
   - 实施分页机制

### 可靠性

1. **连接池监控**
   ```rust
   // 定期检查健康状态
   let health = event_store.health_check().await;
   ```

2. **错误处理**
   ```rust
   match event_store.append_events(id, version, events).await {
       Ok(v) => { /* 成功处理 */ }
       Err(InfrastructureError::EventStore(EventStoreError::Connection { .. })) => {
           // 连接错误 - 重试或故障转移
       }
       Err(InfrastructureError::EventStore(EventStoreError::ConcurrencyConflict { .. })) => {
           // 并发冲突 - 重新加载状态并重试
       }
       Err(e) => {
           // 其他错误
       }
   }
   ```

3. **数据库备份**
   - 定期备份 PostgreSQL 数据库
   - 考虑流复制以实现高可用性

### 安全性

1. **连接安全**
   ```
   postgresql://user:password@host:5432/db?sslmode=require
   ```

2. **权限最小化**
   - 为应用创建专用数据库用户
   - 只授予必要的权限

3. **敏感数据保护**
   - 使用环境变量存储连接字符串
   - 考虑对敏感事件数据进行加密

## 故障排除

### 常见问题

1. **连接失败**
   ```
   Error: Connection { message: "Failed to connect to PostgreSQL: ..." }
   ```
   - 检查 PostgreSQL 服务是否运行
   - 验证连接字符串
   - 检查网络连接和防火墙设置

2. **权限错误**
   ```
   Error: Database("permission denied for relation events")
   ```
   - 确保用户有表的读写权限
   - 运行 `GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO your_user;`

3. **迁移失败**
   ```
   Error: Database("Migration failed: ...")
   ```
   - 检查用户是否有创建表的权限
   - 手动运行迁移 SQL

## 示例

查看 `examples/postgres_example.rs` 获取完整的使用示例。

运行示例：

```bash
# 设置数据库 URL
export DATABASE_URL="postgresql://postgres:password@localhost/eda_example"

# 运行示例
cargo run --example postgres_example --features postgres
```

## 最佳实践

1. **事件设计**
   - 保持事件小而专注
   - 使用版本化的事件结构
   - 包含足够的元数据用于调试

2. **聚合设计**
   - 限制聚合大小（建议 < 1000 事件）
   - 使用快照减少重放时间
   - 考虑聚合分割策略

3. **查询优化**
   - 使用适当的批处理大小
   - 实施分页以避免大结果集
   - 监控查询性能

4. **错误处理**
   - 实施重试机制
   - 使用断路器模式
   - 记录详细的错误信息

5. **监控**
   - 监控连接池使用情况
   - 跟踪查询性能
   - 设置健康检查告警