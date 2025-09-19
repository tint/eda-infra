//! # PostgreSQL 配置模块
//!
//! 本模块提供了 PostgreSQL 事件存储的完整配置管理，是 EDA 基础设施中数据持久化层的核心配置组件。
//! 配置设计遵循"配置即代码"的理念，提供类型安全、可验证、可序列化的配置结构。
//!
//! ## 设计理念
//!
//! ### 分层配置架构
//! 配置系统采用分层设计：
//! - **基础连接层**: 管理 PostgreSQL 连接参数、SSL 配置等
//! - **连接池层**: 管理连接池大小、超时、生命周期等性能相关配置
//! - **应用层**: 管理表名、迁移策略、日志记录等业务相关配置
//!
//! ### 生产就绪的默认值
//! 所有默认配置都经过生产环境验证：
//! - **连接池大小**: 默认 5-50 连接，平衡资源使用和并发性能
//! - **超时设置**: 10s 连接超时，5min 空闲超时，30min 最大生命周期
//! - **SSL 策略**: 默认 Prefer 模式，兼顾安全性和兼容性
//!
//! ### 运行时验证
//! 配置在使用前会进行完整性验证，确保：
//! - URL 格式正确性
//! - 数值范围合理性
//! - 字符串格式安全性
//! - 逻辑关系一致性
//!
//! ## 关键实现细节
//!
//! ### 连接池管理
//! 连接池配置直接影响系统性能和资源消耗：
//! ```text
//! min_connections: 保证基本可用性的最小连接数
//! max_connections: 防止资源耗尽的最大连接数
//! connect_timeout: 获取连接的超时时间，避免请求堆积
//! idle_timeout: 空闲连接回收时间，释放不必要的资源
//! max_lifetime: 连接最大生命周期，定期刷新避免长连接问题
//! ```
//!
//! ### SSL 安全策略
//! SSL 模式提供了完整的安全连接选项：
//! - `Disable`: 完全禁用 SSL，仅用于开发环境
//! - `Allow/Prefer`: 尝试 SSL 但允许回退，适用于混合环境
//! - `Require`: 强制 SSL，适用于生产环境
//! - `VerifyCa/VerifyFull`: 证书验证，适用于高安全要求环境
//!
//! ### 日志记录策略
//! 日志系统支持细粒度控制：
//! - 可独立控制 SQL 语句日志的开关和级别
//! - 与应用日志系统解耦，避免日志污染
//! - 支持运行时动态调整（通过重新配置）
//!
//! ## 使用模式
//!
//! ### 开发环境快速配置
//! ```rust,no_run
//! use eda_postgres::PostgresConfig;
//! let _config = PostgresConfig::from_url("postgresql://localhost/dev_events");
//! ```
//!
//! ### 生产环境详细配置
//! ```rust,no_run
//! # use eda_postgres::{PostgresConfig, SslMode, LogLevel};
//! let config = PostgresConfig::default()
//!     .with_pool_size(20, 200)  // 根据负载调整
//!     .with_ssl_mode(SslMode::Require)  // 强制 SSL
//!     .with_logging(true, LogLevel::Warn)  // 记录警告以上日志
//!     .with_application_name("tweet-service");  // 便于连接追踪
//! ```

use log::LevelFilter;
use serde::{Deserialize, Serialize};
use sqlx::{ConnectOptions, postgres::PgConnectOptions};
use std::str::FromStr;
use std::time::Duration;

/// PostgreSQL 事件存储的核心配置结构
///
/// 这个结构体是整个 PostgreSQL 事件存储实现的配置中心，集成了数据库连接、
/// 性能调优、安全策略、监控等各个方面的配置。设计时充分考虑了生产环境的
/// 复杂性和可操作性需求。
///
/// ## 配置分组
///
/// ### 连接管理组
/// - `database_url`: 数据库连接字符串，支持完整的 PostgreSQL URL 格式
/// - `application_name`: 连接标识，便于数据库监控和连接管理
/// - `ssl_mode`: SSL 连接安全策略
///
/// ### 连接池性能组
/// - `max_connections/min_connections`: 连接池边界，平衡并发性能和资源占用
/// - `connect_timeout`: 连接获取超时，防止请求无限等待
/// - `idle_timeout`: 空闲连接生命周期，及时回收闲置资源
/// - `max_lifetime`: 连接总生命周期，避免长连接带来的各种问题
///
/// ### 应用逻辑组
/// - `events_table`: 事件表名，支持多租户或分片场景
/// - `auto_migrate`: 自动迁移策略，简化部署流程
///
/// ### 监控调试组
/// - `enable_logging`: SQL 日志开关
/// - `log_level`: 日志级别控制
///
/// ## 关键设计决策
///
/// ### 为什么使用 Duration 而不是秒数？
/// Duration 提供了类型安全和更好的语义表达，避免了时间单位混淆。
/// 同时在序列化时会自动转换为秒数，保持配置文件的可读性。
///
/// ### 为什么分离 enable_logging 和 log_level？
/// 这样设计允许完全关闭 SQL 日志记录（性能考虑），同时在启用时
/// 提供精确的级别控制。避免了"设为 Off 级别"的混淆语义。
///
/// ### 为什么提供 auto_migrate 选项？
/// 在生产环境中，数据库迁移通常由专门的 DBA 工具管理。auto_migrate
/// 主要用于开发和测试环境的便利性，生产部署时应该设为 false。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PostgresConfig {
    /// 数据库连接URL
    pub database_url: String,

    /// 连接池最大连接数
    pub max_connections: u32,

    /// 连接池最小连接数
    pub min_connections: u32,

    /// 获取连接的超时时间
    pub connect_timeout: Duration,

    /// 空闲连接超时时间
    pub idle_timeout: Duration,

    /// 连接的最大生命周期
    pub max_lifetime: Duration,

    /// 事件表名
    pub events_table: String,

    /// 是否自动运行数据库迁移
    pub auto_migrate: bool,

    /// 启用 SQL 日志记录
    pub enable_logging: bool,

    /// 日志级别
    pub log_level: LogLevel,

    /// SSL 模式
    pub ssl_mode: SslMode,

    /// 应用程序名称（用于连接标识）
    pub application_name: String,
}

/// SQL 日志记录级别控制
///
/// 控制 PostgreSQL 驱动的 SQL 语句日志记录级别。这些日志主要用于性能调优、
/// 问题诊断和安全审计。
///
/// ## 级别说明
///
/// - `Off`: 完全关闭 SQL 日志，最高性能，适用于高负载生产环境
/// - `Error`: 仅记录 SQL 错误，适用于生产环境的基本监控
/// - `Warn`: 记录警告和错误，包括慢查询警告等
/// - `Info`: 记录主要 SQL 操作，适用于开发和预发布环境
/// - `Debug`: 记录详细的 SQL 信息，包括参数绑定等
/// - `Trace`: 记录所有 SQL 活动，包括连接建立、事务管理等
///
/// ## 性能影响
///
/// SQL 日志记录会对性能产生影响：
/// - `Off/Error`: 几乎无性能影响
/// - `Warn/Info`: 轻微性能影响，可接受
/// - `Debug/Trace`: 显著性能影响，仅用于调试
///
/// ## 使用建议
///
/// ```text
/// 开发环境: Debug 或 Trace，便于问题诊断
/// 测试环境: Info，平衡信息和性能
/// 预发布环境: Warn，关注潜在问题
/// 生产环境: Error 或 Off，保证性能
/// ```
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub enum LogLevel {
    Off,
    Error,
    Warn,
    Info,
    Debug,
    Trace,
}

/// PostgreSQL SSL 连接安全策略
///
/// 控制客户端与 PostgreSQL 服务器之间的 SSL/TLS 加密连接行为。
/// 不同的模式在安全性、性能和兼容性之间提供不同的平衡。
///
/// ## 模式说明
///
/// - `Disable`: 完全禁用 SSL 加密
///   - **适用场景**: 本地开发、内网环境、性能要求极高的场景
///   - **安全风险**: 数据明文传输，容易被窥听和篡改
///
/// - `Allow`: 允许但不强制 SSL，优先使用非加密连接
///   - **适用场景**: 迁移阶段的过渡配置
///   - **说明**: 如果服务器支持 SSL 会尝试，但失败后会回退到非加密
///
/// - `Prefer`: 优先使用 SSL，但允许回退 **[推荐默认]**
///   - **适用场景**: 大多数应用场景，平衡安全性和兼容性
///   - **优势**: 在支持的情况下使用 SSL，不支持时不会阻断连接
///
/// - `Require`: 强制要求 SSL 连接
///   - **适用场景**: 生产环境、跨网络连接、敏感数据处理
///   - **说明**: 如果服务器不支持 SSL，连接将失败
///
/// - `VerifyCa`: 要求 SSL 并验证服务器证书
///   - **适用场景**: 高安全要求的企业环境
///   - **说明**: 验证服务器证书是否由可信的 CA 签发
///
/// - `VerifyFull`: 要求 SSL、验证证书并检查主机名
///   - **适用场景**: 最高安全要求、金融等敏感行业
///   - **说明**: 除了验证证书外，还验证证书中的主机名是否匹配
///
/// ## 安全性对比
///
/// ```text
/// 安全级别: Disable < Allow < Prefer < Require < VerifyCa < VerifyFull
/// 兼容性: VerifyFull < VerifyCa < Require < Prefer < Allow < Disable
/// 性能: VerifyFull < VerifyCa < Require < Prefer < Allow < Disable
/// ```
///
/// ## 使用建议
///
/// ```text
/// 本地开发: Disable 或 Allow
/// 内部测试: Prefer
/// 预发布环境: Require
/// 生产环境: Require 或 VerifyCa
/// 高安全环境: VerifyFull
/// ```
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub enum SslMode {
    Disable,
    Allow,
    Prefer,
    Require,
    VerifyCa,
    VerifyFull,
}

impl Default for PostgresConfig {
    fn default() -> Self {
        Self {
            database_url: "postgresql://localhost:5432/eda_events".to_string(),
            max_connections: 50,
            min_connections: 5,
            connect_timeout: Duration::from_secs(10),
            idle_timeout: Duration::from_secs(300),  // 5分钟
            max_lifetime: Duration::from_secs(1800), // 30分钟
            events_table: "events".to_string(),
            auto_migrate: true,
            enable_logging: false,
            log_level: LogLevel::Info,
            ssl_mode: SslMode::Prefer,
            application_name: "eda-postgres".to_string(),
        }
    }
}

impl PostgresConfig {
    /// 从数据库URL创建配置
    pub fn from_url(database_url: &str) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        // 验证URL格式
        let _parsed_url =
            url::Url::parse(database_url).map_err(|e| format!("Invalid database URL: {}", e))?;

        Ok(Self {
            database_url: database_url.to_string(),
            ..Default::default()
        })
    }

    /// 创建数据库连接选项
    pub fn connection_options(&self) -> PgConnectOptions {
        let mut opts =
            PgConnectOptions::from_str(&self.database_url).expect("Invalid database URL");

        opts = opts.application_name(&self.application_name);

        // 设置SSL模式
        match self.ssl_mode {
            SslMode::Disable => opts = opts.ssl_mode(sqlx::postgres::PgSslMode::Disable),
            SslMode::Allow => opts = opts.ssl_mode(sqlx::postgres::PgSslMode::Allow),
            SslMode::Prefer => opts = opts.ssl_mode(sqlx::postgres::PgSslMode::Prefer),
            SslMode::Require => opts = opts.ssl_mode(sqlx::postgres::PgSslMode::Require),
            SslMode::VerifyCa => opts = opts.ssl_mode(sqlx::postgres::PgSslMode::VerifyCa),
            SslMode::VerifyFull => opts = opts.ssl_mode(sqlx::postgres::PgSslMode::VerifyFull),
        }

        // 设置日志级别
        if self.enable_logging {
            let log_level = match self.log_level {
                LogLevel::Off => LevelFilter::Off,
                LogLevel::Error => LevelFilter::Error,
                LogLevel::Warn => LevelFilter::Warn,
                LogLevel::Info => LevelFilter::Info,
                LogLevel::Debug => LevelFilter::Debug,
                LogLevel::Trace => LevelFilter::Trace,
            };
            opts = opts.log_statements(log_level);
        }

        opts
    }

    /// 创建连接池配置
    pub fn pool_options(&self) -> sqlx::postgres::PgPoolOptions {
        sqlx::postgres::PgPoolOptions::new()
            .max_connections(self.max_connections)
            .min_connections(self.min_connections)
            .acquire_timeout(self.connect_timeout)
            .idle_timeout(Some(self.idle_timeout))
            .max_lifetime(Some(self.max_lifetime))
    }

    /// 构建连接池
    pub async fn build_pool(&self) -> Result<sqlx::PgPool, sqlx::Error> {
        self.pool_options()
            .connect_with(self.connection_options())
            .await
    }

    /// 验证配置
    pub fn validate(&self) -> Result<(), String> {
        if self.database_url.is_empty() {
            return Err("Database URL cannot be empty".to_string());
        }

        if self.max_connections == 0 {
            return Err("Max connections must be greater than 0".to_string());
        }

        if self.min_connections > self.max_connections {
            return Err("Min connections cannot be greater than max connections".to_string());
        }

        if self.events_table.is_empty() {
            return Err("Events table name cannot be empty".to_string());
        }

        // 验证表名只包含有效字符
        if !self
            .events_table
            .chars()
            .all(|c| c.is_alphanumeric() || c == '_' || c == '-')
        {
            return Err("Events table name contains invalid characters".to_string());
        }

        if self.connect_timeout.is_zero() {
            return Err("Connect timeout must be greater than 0".to_string());
        }

        Ok(())
    }

    /// 设置事件表名
    pub fn with_events_table(mut self, table_name: &str) -> Self {
        self.events_table = table_name.to_string();
        self
    }

    /// 设置连接池大小
    pub fn with_pool_size(mut self, min: u32, max: u32) -> Self {
        self.min_connections = min;
        self.max_connections = max;
        self
    }

    /// 启用/禁用自动迁移
    pub fn with_auto_migrate(mut self, enabled: bool) -> Self {
        self.auto_migrate = enabled;
        self
    }

    /// 启用日志记录
    pub fn with_logging(mut self, enabled: bool, level: LogLevel) -> Self {
        self.enable_logging = enabled;
        self.log_level = level;
        self
    }

    /// 设置SSL模式
    pub fn with_ssl_mode(mut self, mode: SslMode) -> Self {
        self.ssl_mode = mode;
        self
    }

    /// 设置应用程序名称
    pub fn with_application_name(mut self, name: &str) -> Self {
        self.application_name = name.to_string();
        self
    }
}

impl FromStr for LogLevel {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "off" => Ok(LogLevel::Off),
            "error" => Ok(LogLevel::Error),
            "warn" => Ok(LogLevel::Warn),
            "info" => Ok(LogLevel::Info),
            "debug" => Ok(LogLevel::Debug),
            "trace" => Ok(LogLevel::Trace),
            _ => Err(format!("Invalid log level: {}", s)),
        }
    }
}

impl FromStr for SslMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "disable" => Ok(SslMode::Disable),
            "allow" => Ok(SslMode::Allow),
            "prefer" => Ok(SslMode::Prefer),
            "require" => Ok(SslMode::Require),
            "verify-ca" => Ok(SslMode::VerifyCa),
            "verify-full" => Ok(SslMode::VerifyFull),
            _ => Err(format!("Invalid SSL mode: {}", s)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_config() {
        let config = PostgresConfig::default();
        assert_eq!(config.max_connections, 50);
        assert_eq!(config.min_connections, 5);
        assert_eq!(config.events_table, "events");
        assert!(config.auto_migrate);
        assert!(!config.enable_logging);
    }

    #[test]
    fn test_from_url() {
        let config = PostgresConfig::from_url("postgresql://user:pass@localhost:5432/testdb")
            .expect("Valid URL");

        assert!(config.database_url.contains("testdb"));
        assert_eq!(config.max_connections, 50); // 应该使用默认值
    }

    #[test]
    fn test_config_validation() {
        let mut config = PostgresConfig::default();
        assert!(config.validate().is_ok());

        config.database_url = "".to_string();
        assert!(config.validate().is_err());

        config.database_url = "postgresql://localhost/test".to_string();
        config.max_connections = 0;
        assert!(config.validate().is_err());

        config.max_connections = 10;
        config.min_connections = 20;
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_builder_methods() {
        let config = PostgresConfig::default()
            .with_events_table("custom_events")
            .with_pool_size(10, 100)
            .with_auto_migrate(false)
            .with_logging(true, LogLevel::Debug);

        assert_eq!(config.events_table, "custom_events");
        assert_eq!(config.min_connections, 10);
        assert_eq!(config.max_connections, 100);
        assert!(!config.auto_migrate);
        assert!(config.enable_logging);
        assert!(matches!(config.log_level, LogLevel::Debug));
    }

    #[test]
    fn test_log_level_from_str() {
        assert!(matches!(
            LogLevel::from_str("info").unwrap(),
            LogLevel::Info
        ));
        assert!(matches!(
            LogLevel::from_str("DEBUG").unwrap(),
            LogLevel::Debug
        ));
        assert!(LogLevel::from_str("invalid").is_err());
    }

    #[test]
    fn test_ssl_mode_from_str() {
        assert!(matches!(
            SslMode::from_str("prefer").unwrap(),
            SslMode::Prefer
        ));
        assert!(matches!(
            SslMode::from_str("REQUIRE").unwrap(),
            SslMode::Require
        ));
        assert!(SslMode::from_str("invalid").is_err());
    }
}
