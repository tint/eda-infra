//! # EDA Core Traits - 核心抽象定义
//!
//! 本模块定义了事件驱动架构的所有核心抽象，这些 trait 构成了整个 EDA 系统的基础。
//! 每个 trait 都经过精心设计，以支持不同的基础设施实现。

use crate::error::InfrastructureResult;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use uuid::Uuid;

// ================================================================================================
// 领域事件相关 (Domain Events)
// ================================================================================================

/// # 领域事件 trait
///
/// **设计理念**: 领域事件是事件溯源系统的核心，代表领域中发生的重要事实
///
/// ## 为什么这么设计？
///
/// 1. **不可变性**: 事件一旦发生就不能更改，这保证了历史的完整性
/// 2. **自描述性**: 每个事件包含足够的信息来完全描述发生的事情
/// 3. **时间顺序**: 事件按时间顺序排列，形成了系统状态的完整历史
/// 4. **版本化**: 支持事件模式的演进，确保向后兼容性
///
/// ## 关键方法解释
///
/// - `event_type()`: 事件类型标识，用于反序列化和事件处理路由
/// - `aggregate_id()`: 标识事件所属的聚合根，确保事件的归属性
/// - `event_version()`: 支持事件模式演进，处理不同版本的事件结构
/// - `timestamp()`: 事件发生的精确时间，用于排序和时间查询
/// - `metadata()`: 扩展信息，如相关ID、用户ID、来源系统等
#[async_trait]
pub trait DomainEvent: Send + Sync + Clone {
    /// 获取事件类型标识
    ///
    /// 这个方法返回的字符串用于：
    /// - 事件的序列化/反序列化
    /// - 事件处理器的路由
    /// - 事件存储的索引和查询
    fn event_type(&self) -> &'static str;

    /// 获取事件版本
    ///
    /// 版本化支持事件模式的演进：
    /// - 新字段添加时递增版本号
    /// - 旧版本事件仍然可以被正确处理
    /// - 支持平滑的系统升级
    fn event_version(&self) -> u32;

    /// 获取聚合根ID
    ///
    /// 聚合根ID用于：
    /// - 确定事件的归属
    /// - 事件流的分区
    /// - 并发控制和一致性保证
    fn aggregate_id(&self) -> Uuid;

    /// 获取事件时间戳
    ///
    /// 默认实现返回当前UTC时间
    /// 某些场景可能需要重写（如导入历史事件）
    fn timestamp(&self) -> DateTime<Utc> {
        Utc::now()
    }

    /// 获取事件ID
    ///
    /// 默认生成新的UUID，某些场景可能需要重写
    fn event_id(&self) -> Uuid {
        Uuid::new_v4()
    }

    /// 获取事件元数据
    ///
    /// 元数据包含上下文信息，如：
    /// - 相关ID (correlation_id): 追踪业务流程
    /// - 因果ID (causation_id): 追踪命令-事件关系
    /// - 用户ID: 审计和权限控制
    /// - 自定义属性: 扩展信息
    fn metadata(&self) -> Option<EventMetadata> {
        None
    }
}

/// # 事件元数据
///
/// **设计目的**: 提供事件的上下文信息，支持分布式系统中的追踪和审计
///
/// ## 字段说明
///
/// - `correlation_id`: 业务流程追踪ID，跨越多个服务的同一业务流程使用相同ID
/// - `causation_id`: 因果关系ID，标识导致此事件的命令或上级事件
/// - `user_id`: 触发事件的用户ID，用于审计和权限控制
/// - `custom`: 自定义属性，允许添加特定于业务的元数据
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct EventMetadata {
    /// 关联ID - 用于追踪分布式业务流程
    pub correlation_id: Option<Uuid>,
    /// 因果ID - 追踪命令和事件的因果关系
    pub causation_id: Option<Uuid>,
    /// 用户ID - 用于审计和权限控制
    pub user_id: Option<Uuid>,
    /// 自定义属性 - 扩展的元数据
    pub custom: HashMap<String, String>,
}

impl Default for EventMetadata {
    fn default() -> Self {
        Self {
            correlation_id: None,
            causation_id: None,
            user_id: None,
            custom: HashMap::new(),
        }
    }
}

/// # 序列化事件
///
/// **设计思考**: 为什么需要单独的序列化事件结构？
///
/// 1. **存储优化**: 原始领域事件可能包含方法，不适合直接序列化
/// 2. **版本控制**: 提供统一的版本化机制，无需每个事件单独实现
/// 3. **元数据统一**: 所有事件都有统一的元数据结构
/// 4. **序列化稳定性**: 避免因为领域事件结构变化影响存储格式
///
/// ## 存储策略
///
/// - `sequence_number`: 在聚合内的序列号，用于排序和乐观锁
/// - `data`: JSON 格式存储事件数据，支持模式演进
/// - 所有时间戳使用 UTC，避免时区问题
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SerializedEvent {
    /// 事件唯一标识
    pub event_id: Uuid,
    /// 事件类型标识
    pub event_type: String,
    /// 所属聚合根ID
    pub aggregate_id: Uuid,
    /// 在聚合内的序列号
    pub sequence_number: u64,
    /// 事件发生时间戳 (UTC)
    pub timestamp: DateTime<Utc>,
    /// 事件版本号
    pub event_version: u32,
    /// 事件数据 (JSON)
    pub data: serde_json::Value,
    /// 事件元数据
    pub metadata: Option<EventMetadata>,
}

impl SerializedEvent {
    /// 从领域事件创建序列化事件
    pub fn from_domain_event<E: DomainEvent + Serialize>(
        event: E,
        sequence_number: u64,
    ) -> Result<Self, serde_json::Error> {
        let data = serde_json::to_value(&event)?;

        Ok(Self {
            event_id: event.event_id(),
            event_type: event.event_type().to_string(),
            aggregate_id: event.aggregate_id(),
            sequence_number,
            timestamp: event.timestamp(),
            event_version: event.event_version(),
            data,
            metadata: event.metadata(),
        })
    }

    /// 反序列化为具体的领域事件类型
    pub fn to_domain_event<E: for<'de> Deserialize<'de>>(&self) -> Result<E, serde_json::Error> {
        serde_json::from_value(self.data.clone())
    }
}

/// # 事件信封
///
/// **传输层抽象**: 用于事件传输时包装事件和额外信息
///
/// ## 设计目的
///
/// 在分布式事件系统中，单纯的事件数据往往不够，我们需要额外的上下文信息：
/// - **路由信息**: 分区键用于消息队列的路由决策
/// - **元数据**: 跨服务的追踪信息、用户上下文等
/// - **传输控制**: 优先级、TTL、重试策略等
///
/// ## 使用场景
///
/// - **消息队列发布**: 在发布到 Kafka、NATS 等消息中间件时使用
/// - **跨边界通信**: 微服务间的事件通信
/// - **批量处理**: 将多个事件及其元数据打包传输
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventEnvelope<E: DomainEvent> {
    /// 实际的领域事件
    pub event: E,
    /// 事件元数据
    pub metadata: EventMetadata,
    /// 分区键 (用于消息队列路由)
    pub partition_key: Option<String>,
}

impl<E: DomainEvent> EventEnvelope<E> {
    /// 创建新的事件信封
    pub fn new(event: E) -> Self {
        Self {
            event,
            metadata: EventMetadata::default(),
            partition_key: None,
        }
    }

    /// 设置元数据
    pub fn with_metadata(mut self, metadata: EventMetadata) -> Self {
        self.metadata = metadata;
        self
    }

    /// 设置分区键
    pub fn with_partition_key(mut self, key: String) -> Self {
        self.partition_key = Some(key);
        self
    }
}

// ================================================================================================
// 命令相关 (Commands)
// ================================================================================================

/// # 命令 trait
///
/// **CQRS 设计理念**: 命令代表改变系统状态的意图，是 CQRS 中的 "C"（Command）
///
/// ## 命令 vs 事件
///
/// - **命令**: 表示意图，可能失败，未来时态（"RegisterUser"）
/// - **事件**: 表示事实，已经发生，过去时态（"UserRegistered"）
///
/// ## 命令的生命周期
///
/// 1. 客户端发送命令
/// 2. 命令验证和业务规则检查
/// 3. 生成领域事件
/// 4. 事件持久化
/// 5. 返回执行结果
///
/// 这种设计确保了业务操作的原子性和一致性
#[async_trait]
pub trait Command: Send + Sync + Clone {
    /// 命令类型标识
    fn command_type(&self) -> &'static str;

    /// 目标聚合根ID
    fn aggregate_id(&self) -> Uuid;

    /// 命令ID（用于幂等性控制）
    fn command_id(&self) -> Uuid {
        Uuid::new_v4()
    }

    /// 预期的聚合版本（乐观锁）
    fn expected_version(&self) -> Option<u64> {
        None
    }
}

/// # 命令执行结果
///
/// **设计考量**: 为什么需要结构化的命令结果？
///
/// 1. **版本控制**: 返回新的版本号，支持乐观并发控制
/// 2. **事件追踪**: 返回产生的事件，支持 Saga 模式
/// 3. **扩展性**: `metadata` 字段支持返回额外信息
#[derive(Debug, Clone)]
pub struct CommandExecutionResult {
    /// 执行后的聚合版本
    pub version: u64,
    /// 产生的事件列表
    pub events: Vec<SerializedEvent>,
    /// 执行的元数据
    pub metadata: HashMap<String, String>,
}

// ================================================================================================
// 聚合根相关 (Aggregate Root)
// ================================================================================================

/// # 聚合根 trait
///
/// **DDD 核心概念**: 聚合根是聚合的入口点，负责维护聚合的一致性边界
///
/// ## 为什么需要聚合根？
///
/// 1. **一致性边界**: 定义了强一致性的范围
/// 2. **封装性**: 聚合内部的变化只能通过聚合根进行
/// 3. **事务边界**: 一个事务只能修改一个聚合
/// 4. **并发控制**: 通过版本号实现乐观锁
///
/// ## 事件溯源中的聚合根
///
/// 聚合根不存储状态，而是通过重放事件来重建状态：
/// - `apply_event()`: 将单个事件应用到聚合状态
/// - `load_from_events()`: 从事件流重建聚合状态
/// - 这种设计确保了状态变化的可追踪性
#[async_trait]
pub trait AggregateRoot: Send + Sync + Sized {
    /// 聚合类型标识
    fn aggregate_type() -> &'static str;

    /// 获取聚合ID
    fn aggregate_id(&self) -> Uuid;

    /// 获取当前版本号
    fn version(&self) -> u64;

    /// 应用单个事件到聚合状态
    ///
    /// 这个方法是事件溯源的核心：
    /// - 必须是纯函数，相同事件总是产生相同结果
    /// - 不能有副作用，只能修改聚合内部状态
    /// - 必须是幂等的，多次应用相同事件不会产生不同结果
    fn apply_event(&mut self, event: &SerializedEvent);

    /// 从事件流重建聚合状态
    ///
    /// 默认实现按顺序应用所有事件：
    /// 1. 创建空聚合实例
    /// 2. 按序列号排序事件
    /// 3. 逐个应用事件
    async fn load_from_events(events: Vec<SerializedEvent>) -> InfrastructureResult<Self>
    where
        Self: Default,
    {
        let mut aggregate = Self::default();

        // 按序列号排序，确保事件应用顺序正确
        let mut sorted_events = events;
        sorted_events.sort_by_key(|e| e.sequence_number);

        for event in sorted_events {
            aggregate.apply_event(&event);
        }

        Ok(aggregate)
    }
}

// ================================================================================================
// 事件存储相关 (Event Store)
// ================================================================================================

/// # 事件存储 trait
///
/// **核心基础设施**: 事件存储是事件溯源系统的核心，负责事件的持久化和查询
///
/// ## 设计考量
///
/// ### 1. 乐观并发控制
/// `expected_version` 参数实现乐观锁：
/// - `None`: 期望流不存在（首次创建）
/// - `Some(n)`: 期望当前版本为 n
/// - 版本不匹配时抛出 `ConcurrencyConflict` 错误
///
/// ### 2. 原子性保证
/// `append_events` 必须是原子操作：
/// - 要么所有事件都成功保存
/// - 要么全部失败，不能部分成功
/// - 返回新的版本号
///
/// ### 3. 查询能力
/// - 支持按聚合ID查询完整事件流
/// - 支持版本范围查询（用于增量更新）
/// - 支持检查流是否存在（用于业务逻辑）
#[async_trait]
pub trait EventStore: Send + Sync {
    /// 追加事件到聚合流
    ///
    /// ## 参数说明
    /// - `aggregate_id`: 目标聚合的ID
    /// - `expected_version`: 期望的当前版本（乐观锁）
    /// - `events`: 要追加的事件列表
    ///
    /// ## 返回值
    /// - 成功: 返回新的版本号
    /// - 失败: 返回相应的错误（并发冲突、存储错误等）
    async fn append_events(
        &self,
        aggregate_id: Uuid,
        expected_version: Option<u64>,
        events: Vec<SerializedEvent>,
    ) -> InfrastructureResult<u64>;

    /// 加载聚合的事件流
    ///
    /// ## 参数说明
    /// - `aggregate_id`: 聚合ID
    /// - `from_version`: 起始版本（None = 从头开始）
    /// - `to_version`: 结束版本（None = 到最新版本）
    ///
    /// ## 使用场景
    /// - 重建聚合状态：`load_events(id, None, None)`
    /// - 增量更新：`load_events(id, Some(last_version), None)`
    /// - 历史查询：`load_events(id, Some(1), Some(10))`
    async fn load_events(
        &self,
        aggregate_id: Uuid,
        from_version: Option<u64>,
        to_version: Option<u64>,
    ) -> InfrastructureResult<EventStream>;

    /// 获取聚合当前版本
    ///
    /// 用于乐观锁和版本检查，比加载完整事件流更高效
    async fn get_stream_version(&self, aggregate_id: Uuid) -> InfrastructureResult<u64>;

    /// 检查事件流是否存在
    ///
    /// 用于业务逻辑判断，避免加载不必要的事件
    async fn stream_exists(&self, aggregate_id: Uuid) -> InfrastructureResult<bool>;

    /// 删除事件流（谨慎使用）
    ///
    /// ## 注意事项
    /// - 这是危险操作，会导致数据丢失
    /// - 主要用于测试环境或符合 GDPR 的数据删除要求
    /// - 生产环境建议使用软删除或快照清理
    async fn delete_stream(&self, aggregate_id: Uuid) -> InfrastructureResult<()>;

    /// 获取事件存储统计信息
    ///
    /// 用于监控和运维，了解存储状况
    async fn get_statistics(&self) -> InfrastructureResult<EventStoreStatistics>;
}

/// # 事件流结构
///
/// **设计说明**: 封装查询结果，提供额外的元信息
#[derive(Debug, Clone)]
pub struct EventStream {
    /// 聚合ID
    pub aggregate_id: Uuid,
    /// 事件列表（按序列号排序）
    pub events: Vec<SerializedEvent>,
    /// 流的版本号
    pub version: u64,
}

impl EventStream {
    /// 创建新的空事件流
    pub fn new(aggregate_id: Uuid) -> Self {
        Self {
            aggregate_id,
            events: Vec::new(),
            version: 0,
        }
    }

    /// 使用给定事件创建事件流
    pub fn with_events(aggregate_id: Uuid, events: Vec<SerializedEvent>) -> Self {
        let version = events.last().map(|e| e.sequence_number).unwrap_or(0);
        Self {
            aggregate_id,
            events,
            version,
        }
    }

    /// 添加事件到流中
    pub fn append(&mut self, event: SerializedEvent) {
        self.version = self.version.max(event.sequence_number);
        self.events.push(event);
    }

    /// 检查流是否为空
    pub fn is_empty(&self) -> bool {
        self.events.is_empty()
    }

    /// 获取事件数量
    pub fn len(&self) -> usize {
        self.events.len()
    }
}

/// # 事件存储统计信息
///
/// 用于监控和运维分析
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventStoreStatistics {
    /// 总事件数
    pub total_events: u64,
    /// 总流数
    pub total_streams: u64,
    /// 已删除的流数
    pub total_deleted_streams: u64,
    /// 最旧事件的时间戳
    pub oldest_event_timestamp: Option<DateTime<Utc>>,
    /// 最新事件的时间戳
    pub newest_event_timestamp: Option<DateTime<Utc>>,
    /// 存储大小 (字节)
    pub storage_size_bytes: Option<u64>,
}

// ================================================================================================
// 流位置定义 (Stream Position)
// ================================================================================================

/// # 流位置标识
///
/// **设计目的**: 支持不同类型的位置标识，适应不同的存储后端
///
/// ## 位置类型说明
///
/// - `Beginning`: 从流的开始位置
/// - `End`: 从流的最新位置
/// - `Version(n)`: 从指定版本号
/// - `Timestamp(t)`: 从指定时间点（如果存储支持）
/// - `Custom(s)`: 自定义位置标识（存储特定的格式）
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct StreamPosition {
    /// 序列号
    pub sequence_number: u64,
}

impl StreamPosition {
    /// 创建起始位置
    pub fn start() -> Self {
        Self { sequence_number: 0 }
    }

    /// 创建指定位置
    pub fn at(sequence_number: u64) -> Self {
        Self { sequence_number }
    }

    /// 获取下一个位置
    pub fn next(&self) -> Self {
        Self {
            sequence_number: self.sequence_number + 1,
        }
    }
}

impl std::fmt::Display for StreamPosition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.sequence_number)
    }
}

// ================================================================================================
// 事件总线相关 (Event Bus)
// ================================================================================================

/// # 事件总线 trait
///
/// **发布-订阅模式**: 事件总线实现了事件的异步分发，支持事件驱动架构
///
/// ## 设计理念
///
/// ### 1. 解耦原则
/// - 事件发布者不需要知道事件消费者
/// - 新的事件处理器可以动态添加
/// - 系统的扩展性和可维护性得到提升
///
/// ### 2. 异步处理
/// - 事件发布是异步的，不阻塞业务流程
/// - 支持事件的批量处理
/// - 错误处理和重试机制
///
/// ### 3. 可靠性
/// - 至少一次投递语义
/// - 支持死信队列
/// - 事件的持久化和恢复
#[async_trait]
pub trait EventBus: Send + Sync {
    /// 发布单个事件
    ///
    /// ## 参数
    /// - `event`: 要发布的事件
    ///
    /// ## 语义
    /// - 异步发布，不保证立即处理
    /// - 至少一次投递语义
    /// - 失败时可能抛出异常或返回错误
    async fn publish(&self, event: SerializedEvent) -> InfrastructureResult<()>;

    /// 批量发布事件
    ///
    /// ## 优势
    /// - 更高的吞吐量
    /// - 减少网络往返
    /// - 原子性：要么全部成功，要么全部失败
    async fn publish_batch(&self, events: Vec<SerializedEvent>) -> InfrastructureResult<()>;

    /// 订阅事件类型
    ///
    /// ## 参数
    /// - `event_type`: 事件类型模式（支持通配符）
    /// - `handler`: 事件处理函数
    ///
    /// ## 注意事项
    /// - 处理函数必须是幂等的
    /// - 处理失败时会重试
    /// - 长时间运行的处理应该考虑超时
    async fn subscribe<F>(&self, event_type: &str, handler: F) -> InfrastructureResult<()>
    where
        F: Fn(SerializedEvent) -> InfrastructureResult<()> + Send + Sync + 'static;
}

// ================================================================================================
// 健康检查相关 (Health Check)
// ================================================================================================

/// # 健康检查 trait
///
/// **可观测性设计**: 为系统提供健康状态监控能力
///
/// ## 健康检查的重要性
///
/// 1. **运维监控**: Kubernetes、Docker Swarm 等容器编排工具依赖健康检查
/// 2. **负载均衡**: 不健康的实例会从负载均衡器中摘除
/// 3. **故障排查**: 快速定位问题组件
/// 4. **自动恢复**: 配合重启策略实现自愈
#[async_trait]
pub trait HealthCheck: Send + Sync {
    /// 执行健康检查
    ///
    /// ## 检查内容
    /// - 数据库连接状态
    /// - 消息队列连接状态
    /// - 依赖服务可用性
    /// - 资源使用情况
    ///
    /// ## 返回值
    /// - `Healthy`: 所有检查通过
    /// - `Degraded`: 部分功能受影响，但核心功能正常
    /// - `Unhealthy`: 核心功能不可用
    async fn health_check(&self) -> HealthStatus;
}

/// # 健康状态
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HealthStatus {
    /// 组件名称
    pub component: String,
    /// 健康状态
    pub status: HealthState,
    /// 状态消息
    pub message: Option<String>,
    /// 检查时间
    pub timestamp: DateTime<Utc>,
    /// 详细信息
    pub details: Option<serde_json::Value>,
}

impl HealthStatus {
    /// 创建健康状态
    pub fn healthy(component: &str) -> Self {
        Self {
            component: component.to_string(),
            status: HealthState::Healthy,
            message: None,
            timestamp: Utc::now(),
            details: None,
        }
    }

    /// 创建降级状态
    pub fn degraded(component: &str, message: &str) -> Self {
        Self {
            component: component.to_string(),
            status: HealthState::Degraded,
            message: Some(message.to_string()),
            timestamp: Utc::now(),
            details: None,
        }
    }

    /// 创建不健康状态
    pub fn unhealthy(component: &str, message: &str) -> Self {
        Self {
            component: component.to_string(),
            status: HealthState::Unhealthy,
            message: Some(message.to_string()),
            timestamp: Utc::now(),
            details: None,
        }
    }
}

/// # 健康状态枚举
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum HealthState {
    /// 健康
    Healthy,
    /// 降级（部分功能受影响）
    Degraded,
    /// 不健康
    Unhealthy,
}

// ================================================================================================
// 命令处理相关 (Command Handling)
// ================================================================================================

/// # 命令总线 trait
///
/// **CQRS 实现**: 命令总线负责将命令路由到相应的处理器
#[async_trait]
pub trait CommandBus: Send + Sync {
    /// 发送命令
    async fn send<C: Command>(&self, command: C) -> InfrastructureResult<CommandExecutionResult>;
}

/// # 命令处理器 trait
///
/// **单一职责**: 每个命令处理器只处理一种类型的命令
#[async_trait]
pub trait CommandHandler<C: Command>: Send + Sync {
    /// 处理命令
    async fn handle(&self, command: C) -> InfrastructureResult<CommandExecutionResult>;
}

// ================================================================================================
// 投影相关 (Projections)
// ================================================================================================

/// # 投影 trait
///
/// **CQRS 读取模型**: 投影将事件流转换为优化的读取模型
///
/// ## 设计考量
///
/// 1. **读写分离**: 写模型优化事务，读模型优化查询
/// 2. **最终一致性**: 投影更新可能有延迟，但最终会一致
/// 3. **可重建性**: 投影可以从事件流重新构建
#[async_trait]
pub trait Projection: Send + Sync {
    /// 投影名称
    fn projection_name(&self) -> &str;

    /// 处理事件，更新投影
    async fn handle_event(&self, event: &SerializedEvent) -> InfrastructureResult<()>;

    /// 获取投影状态
    async fn get_status(&self) -> InfrastructureResult<ProjectionStatus>;

    /// 重置投影（重新构建）
    async fn reset(&self) -> InfrastructureResult<()>;
}

/// # 投影状态
#[derive(Debug, Clone, PartialEq)]
pub struct ProjectionStatus {
    /// 投影名称
    pub name: String,
    /// 最后处理的事件位置
    pub position: StreamPosition,
    /// 状态
    pub state: ProjectionState,
    /// 最后更新时间
    pub last_updated: DateTime<Utc>,
}

/// # 投影状态枚举
#[derive(Debug, Clone, PartialEq)]
pub enum ProjectionState {
    /// 运行中
    Running,
    /// 已停止
    Stopped,
    /// 错误状态
    Faulted(String),
}

/// # 投影管理器 trait
#[async_trait]
pub trait ProjectionManager: Send + Sync {
    /// 启动投影
    async fn start_projection(&self, name: &str) -> InfrastructureResult<()>;

    /// 停止投影
    async fn stop_projection(&self, name: &str) -> InfrastructureResult<()>;

    /// 获取所有投影状态
    async fn get_all_projections(&self) -> InfrastructureResult<Vec<ProjectionStatus>>;
}

// ================================================================================================
// Saga 相关 (Saga Pattern)
// ================================================================================================

/// # Saga 管理器 trait
///
/// **分布式事务**: Saga 模式处理跨多个聚合的长运行业务流程
#[async_trait]
pub trait SagaManager: Send + Sync {
    /// 启动 Saga
    async fn start_saga<T: Serialize + Send + Sync>(
        &self,
        saga_type: &str,
        data: T,
    ) -> InfrastructureResult<Uuid>;

    /// 处理 Saga 事件
    async fn handle_event(&self, event: &SerializedEvent) -> InfrastructureResult<()>;

    /// 获取 Saga 状态
    async fn get_saga_state(&self, saga_id: Uuid) -> InfrastructureResult<Option<SagaState>>;
}

/// # Saga 状态
#[derive(Debug, Clone, PartialEq)]
pub struct SagaState {
    /// Saga ID
    pub saga_id: Uuid,
    /// Saga 类型
    pub saga_type: String,
    /// 当前步骤
    pub current_step: String,
    /// Saga 数据
    pub data: serde_json::Value,
    /// 状态
    pub status: SagaStatus,
    /// 创建时间
    pub created_at: DateTime<Utc>,
    /// 更新时间
    pub updated_at: DateTime<Utc>,
}

/// # Saga 状态枚举
#[derive(Debug, Clone, PartialEq)]
pub enum SagaStatus {
    /// 运行中
    Running,
    /// 已完成
    Completed,
    /// 补偿中
    Compensating,
    /// 已补偿
    Compensated,
    /// 失败
    Failed(String),
}

/// # Saga 上下文
#[derive(Debug, Clone)]
pub struct SagaContext {
    /// Saga ID
    pub saga_id: Uuid,
    /// 相关 ID
    pub correlation_id: Uuid,
    /// Saga 数据
    pub data: serde_json::Value,
}

// ================================================================================================
// 快照相关 (Snapshots)
// ================================================================================================

/// # 快照 trait
///
/// **性能优化**: 快照用于避免重放大量历史事件，提高聚合加载性能
///
/// ## 使用场景
///
/// 1. **长生命周期聚合**: 事件数量很多的聚合
/// 2. **频繁访问**: 经常需要加载的聚合
/// 3. **大型聚合**: 重建成本较高的复杂聚合
///
/// ## 策略
///
/// - 每 N 个事件创建一次快照
/// - 定期清理旧快照
/// - 快照 + 增量事件的混合加载
pub trait Snapshot: Send + Sync + Clone {
    /// 快照版本号
    fn version(&self) -> u64;

    /// 聚合ID
    fn aggregate_id(&self) -> Uuid;

    /// 快照时间戳
    fn timestamp(&self) -> DateTime<Utc>;
}
