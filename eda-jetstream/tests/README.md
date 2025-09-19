# EDA JetStream 测试指南

这个目录包含了 `eda-jetstream` 库的全面测试套件。

## 测试文件结构

```
tests/
├── README.md           # 本文件，测试指南
├── common.rs           # 共享测试工具和辅助函数
├── integration_tests.rs # 完整的集成测试
├── publisher_tests.rs   # 发布者专项测试
└── subscriber_tests.rs  # 订阅者专项测试
```

## 测试类型

### 单元测试（无需外部依赖）
这些测试验证配置、数据结构和基本逻辑，不需要运行的 NATS 服务器：

```bash
# 运行所有单元测试
cargo test

# 运行特定的单元测试
cargo test test_jetstream_config_validation
cargo test test_publish_options_default
cargo test test_consumer_stats_default
```

### 集成测试（需要 NATS JetStream）
这些测试需要一个运行的 NATS JetStream 实例，使用 `#[ignore]` 标记：

```bash
# 1. 启动 NATS JetStream 测试服务器
docker run -d --name nats-test \
  -p 4222:4222 -p 8222:8222 \
  nats:latest -js -m 8222

# 2. 运行集成测试
TEST_NATS_URL=nats://localhost:4222 cargo test -- --ignored

# 3. 清理测试服务器
docker stop nats-test && docker rm nats-test
```

## 测试模块说明

### `common.rs` - 测试工具模块
提供了测试中使用的共享功能：

- **`TestConfigBuilder`**: 构建测试配置的便利工具
- **`TestEventGenerator`**: 生成各种测试事件
- **`TestUserEvent` / `TestOrderEvent`**: 测试用的领域事件
- **`TestAssertions`**: 通用断言辅助函数
- **`TestEnvironment`**: 测试环境管理

### `integration_tests.rs` - 集成测试
验证发布者和订阅者的端到端交互：

- JetStream 发布者基础操作
- JetStream 订阅者消息消费
- 消息确认机制
- 错误处理
- 配置验证

### `publisher_tests.rs` - 发布者测试
专门测试发布者功能：

- 发布者创建和配置
- 单事件发布
- 批量发布
- 发布到特定主题
- 发布选项和头部信息
- 性能测试
- 统计信息管理
- 预序列化事件发布

### `subscriber_tests.rs` - 订阅者测试
专门测试订阅者功能：

- 订阅者创建和配置
- 基础消息消费
- 自定义拉取选项
- 消息确认方法（ack, nak, term, progress）
- 统计信息管理
- 消息元数据提取
- 并发消息处理

## 运行特定测试

### 运行发布者测试
```bash
# 不需要 NATS 的测试
cargo test --test publisher_tests test_publish_options_default
cargo test --test publisher_tests test_publishing_stats_default

# 需要 NATS 的测试
TEST_NATS_URL=nats://localhost:4222 cargo test --test publisher_tests -- --ignored
```

### 运行订阅者测试
```bash
# 不需要 NATS 的测试
cargo test --test subscriber_tests test_pull_options_default
cargo test --test subscriber_tests test_consumer_stats_default

# 需要 NATS 的测试
TEST_NATS_URL=nats://localhost:4222 cargo test --test subscriber_tests -- --ignored
```

### 运行集成测试
```bash
# 配置验证测试
cargo test --test integration_tests test_jetstream_config_validation

# 完整集成测试（需要 NATS）
TEST_NATS_URL=nats://localhost:4222 cargo test --test integration_tests -- --ignored
```

## 环境变量

- `TEST_NATS_URL`: NATS 服务器连接 URL（默认: `nats://localhost:4222`）
- `SKIP_NATS_TESTS`: 设置为 `1` 可跳过所有需要 NATS 的测试

## 测试最佳实践

1. **单元测试优先**: 为所有不依赖外部服务的逻辑编写单元测试
2. **隔离测试**: 每个集成测试使用唯一的流和消费者名称
3. **清理资源**: 测试完成后清理 NATS 资源（虽然客户端会自动清理连接）
4. **超时处理**: 设置合适的超时时间以避免测试挂起
5. **并发安全**: 确保并发运行的测试不会相互干扰

## Docker Compose 支持

您也可以使用 Docker Compose 来管理测试环境：

```yaml
# docker-compose.test.yml
version: '3.8'
services:
  nats:
    image: nats:latest
    command: ["-js", "-m", "8222"]
    ports:
      - "4222:4222"
      - "8222:8222"
```

```bash
# 启动测试环境
docker-compose -f docker-compose.test.yml up -d

# 运行测试
TEST_NATS_URL=nats://localhost:4222 cargo test -- --ignored

# 清理
docker-compose -f docker-compose.test.yml down
```

## 测试覆盖率

运行测试覆盖率分析：

```bash
# 安装 tarpaulin（如果未安装）
cargo install cargo-tarpaulin

# 生成覆盖率报告
cargo tarpaulin --out html
```

## 故障排除

### NATS 连接问题
- 确保 NATS 服务器正在运行并监听正确的端口
- 检查防火墙设置
- 验证 `TEST_NATS_URL` 环境变量

### 测试超时
- 增加测试超时时间
- 检查网络延迟
- 确保有足够的系统资源

### 资源泄露
- 确保所有流和消费者都正确清理
- 监控 NATS 服务器的内存使用

## 贡献指南

添加新测试时：

1. 将不依赖外部服务的测试添加为常规测试
2. 将需要 NATS 的测试标记为 `#[ignore]`
3. 使用 `common.rs` 中的辅助函数
4. 为每个测试使用唯一的流和消费者名称
5. 添加适当的文档和注释

## 测试统计

- **总测试文件**: 4
- **总代码行数**: ~1900 行
- **单元测试数**: ~20
- **集成测试数**: ~15
- **覆盖的功能**: 发布、订阅、配置、错误处理、统计信息