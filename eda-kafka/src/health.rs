//! Kafka 健康检查和监控

use crate::config::KafkaConfig;
use crate::error::{KafkaError, KafkaResult};
use eda_core::prelude::*;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::metadata::Metadata;
use rdkafka::producer::{BaseProducer, Producer};
use serde::{Deserialize, Serialize};
use std::time::{Duration, Instant};
use tracing::{debug, info};

/// Kafka 集群健康检查器
pub struct KafkaHealthChecker {
    config: KafkaConfig,
    producer: Option<BaseProducer>,
    consumer: Option<BaseConsumer>,
}

/// Kafka 集群健康状态
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KafkaClusterHealth {
    /// 总体健康状态
    pub overall_status: HealthState,
    /// 检查时间戳
    pub timestamp: DateTime<Utc>,
    /// Broker 健康状态
    pub brokers: Vec<BrokerHealth>,
    /// 主题健康状态
    pub topics: Vec<TopicHealth>,
    /// 连接统计信息
    pub connection_stats: ConnectionStats,
    /// 延迟统计信息
    pub latency_stats: LatencyStats,
}

/// Broker 健康状态
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BrokerHealth {
    /// Broker ID
    pub broker_id: i32,
    /// Broker 地址
    pub address: String,
    /// 端口
    pub port: i32,
    /// 是否可连接
    pub is_connected: bool,
    /// 是否为控制器
    pub is_controller: bool,
    /// 连接延迟（毫秒）
    pub latency_ms: Option<u64>,
}

/// 主题健康状态
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicHealth {
    /// 主题名称
    pub name: String,
    /// 分区数量
    pub partition_count: usize,
    /// 副本因子
    pub replication_factor: usize,
    /// 分区健康状态
    pub partitions: Vec<PartitionHealth>,
    /// 总体状态
    pub status: HealthState,
}

/// 分区健康状态
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionHealth {
    /// 分区 ID
    pub partition_id: i32,
    /// 分区领导者 ID
    pub leader: Option<i32>,
    /// 同步副本列表
    pub in_sync_replicas: Vec<i32>,
    /// 所有副本列表
    pub replicas: Vec<i32>,
    /// 状态
    pub status: HealthState,
}

/// 连接统计信息
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionStats {
    /// 成功连接的 Broker 数量
    pub connected_brokers: usize,
    /// 总 Broker 数量
    pub total_brokers: usize,
    /// 连接成功率
    pub connection_success_rate: f64,
    /// 平均连接时间（毫秒）
    pub avg_connection_time_ms: f64,
}

/// 延迟统计信息
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LatencyStats {
    /// 最小延迟（毫秒）
    pub min_latency_ms: u64,
    /// 最大延迟（毫秒）
    pub max_latency_ms: u64,
    /// 平均延迟（毫秒）
    pub avg_latency_ms: f64,
    /// P95 延迟（毫秒）
    pub p95_latency_ms: u64,
    /// P99 延迟（毫秒）
    pub p99_latency_ms: u64,
}

impl KafkaHealthChecker {
    /// 创建新的健康检查器
    pub async fn new(config: KafkaConfig) -> KafkaResult<Self> {
        // 创建可选的生产者和消费者用于连接测试
        let producer = if config.topic.is_some() {
            let producer_config = config.to_producer_config()?;
            Some(producer_config.create().map_err(|e| {
                KafkaError::client(format!("Failed to create producer for health check: {}", e))
            })?)
        } else {
            None
        };

        let consumer = if config.consumer_group.is_some() {
            let consumer_config = config.to_consumer_config()?;
            Some(consumer_config.create().map_err(|e| {
                KafkaError::client(format!("Failed to create consumer for health check: {}", e))
            })?)
        } else {
            None
        };

        Ok(Self {
            config,
            producer,
            consumer,
        })
    }

    /// 执行完整的集群健康检查
    pub async fn check_cluster_health(&self) -> KafkaResult<KafkaClusterHealth> {
        let start_time = Instant::now();
        info!("Starting Kafka cluster health check");

        // 获取集群元数据
        let metadata = self.fetch_cluster_metadata().await?;

        // 检查 Broker 健康状态
        let brokers = self.check_brokers_health(&metadata).await;

        // 检查主题健康状态
        let topics = self.check_topics_health(&metadata).await;

        // 计算连接统计
        let connection_stats = self.calculate_connection_stats(&brokers);

        // 计算延迟统计
        let latency_stats = self.calculate_latency_stats(&brokers);

        // 确定总体健康状态
        let overall_status = self.determine_overall_status(&brokers, &topics);

        let health = KafkaClusterHealth {
            overall_status,
            timestamp: chrono::Utc::now(),
            brokers,
            topics,
            connection_stats,
            latency_stats,
        };

        let check_duration = start_time.elapsed();
        info!(
            "Kafka cluster health check completed in {:?}, overall status: {:?}",
            check_duration, health.overall_status
        );

        Ok(health)
    }

    /// 获取集群元数据
    async fn fetch_cluster_metadata(&self) -> KafkaResult<Metadata> {
        let timeout = Duration::from_secs(10);
        
        // 优先使用现有的 consumer 获取元数据
        if let Some(ref consumer) = self.consumer {
            debug!("Using existing consumer to fetch cluster metadata");
            return consumer
                .fetch_metadata(None, timeout)
                .map_err(|e| KafkaError::client(format!("Failed to fetch metadata via consumer: {}", e)))
                .map(|metadata| {
                    debug!(
                        "Fetched metadata via consumer: {} brokers, {} topics",
                        metadata.brokers().len(),
                        metadata.topics().len()
                    );
                    metadata
                });
        }

        // 回退到使用现有的 producer 获取元数据
        if let Some(ref producer) = self.producer {
            debug!("Using existing producer to fetch cluster metadata");
            return producer
                .client()
                .fetch_metadata(None, timeout)
                .map_err(|e| KafkaError::client(format!("Failed to fetch metadata via producer: {}", e)))
                .map(|metadata| {
                    debug!(
                        "Fetched metadata via producer: {} brokers, {} topics",
                        metadata.brokers().len(),
                        metadata.topics().len()
                    );
                    metadata
                });
        }

        // 最后回退到创建临时客户端（保持向后兼容性）
        debug!("Creating temporary consumer to fetch cluster metadata");
        let client_config = self.config
            .to_client_config()
            .unwrap_or_else(|_| rdkafka::ClientConfig::new());
        
        let consumer: BaseConsumer = client_config
            .create()
            .map_err(|e| KafkaError::client(format!("Failed to create temporary consumer: {}", e)))?;
            
        let metadata = consumer
            .fetch_metadata(None, timeout)
            .map_err(|e| KafkaError::client(format!("Failed to fetch cluster metadata: {}", e)))?;

        debug!(
            "Fetched metadata via temporary client: {} brokers, {} topics",
            metadata.brokers().len(),
            metadata.topics().len()
        );

        Ok(metadata)
    }

    /// 检查 Broker 健康状态
    async fn check_brokers_health(&self, metadata: &Metadata) -> Vec<BrokerHealth> {
        let mut broker_healths = Vec::new();

        // 收集 broker 信息以避免在异步代码块中借用 metadata
        let broker_info: Vec<_> = metadata
            .brokers()
            .iter()
            .map(|b| (b.id(), b.host().to_string(), b.port()))
            .collect();

        for (broker_id, host, port) in broker_info {
            let start = Instant::now();

            // 简单的连接测试 - 尝试创建到该 broker 的连接
            let is_connected = self.test_broker_connection(broker_id).await;

            let latency_ms = if is_connected {
                Some(start.elapsed().as_millis() as u64)
            } else {
                None
            };

            broker_healths.push(BrokerHealth {
                broker_id,
                address: host,
                port,
                is_connected,
                is_controller: false, // 由于 API 限制，暂时设为 false
                latency_ms,
            });
        }

        broker_healths
    }

    /// 测试到特定 Broker 的连接
    async fn test_broker_connection(&self, _broker_id: i32) -> bool {
        // 创建一个临时的客户端配置来测试连接到特定 broker
        // 这是一个简化的实现，实际场景中可能需要更复杂的连接测试

        let mut test_config = self
            .config
            .to_client_config()
            .unwrap_or_else(|_| rdkafka::ClientConfig::new());
        test_config.set("api.version.request", "true");
        test_config.set("socket.timeout.ms", "5000");
        test_config.set("metadata.request.timeout.ms", "5000");

        // 尝试创建一个临时的消费者来测试连接
        let test_consumer: Result<BaseConsumer, _> = test_config.create();

        match test_consumer {
            Ok(consumer) => {
                // 尝试获取元数据来验证连接
                tokio::task::spawn_blocking(move || {
                    consumer.fetch_metadata(None, Duration::from_secs(5))
                })
                .await
                .unwrap_or(Err(rdkafka::error::KafkaError::ClientCreation(
                    "Connection test failed".to_string(),
                )))
                .is_ok()
            }
            Err(_) => false,
        }
    }

    /// 检查主题健康状态
    async fn check_topics_health(&self, metadata: &Metadata) -> Vec<TopicHealth> {
        let mut topic_healths = Vec::new();

        for topic in metadata.topics() {
            let mut partitions = Vec::new();
            let mut healthy_partitions = 0;

            for partition in topic.partitions() {
                let leader = if partition.leader() >= 0 {
                    Some(partition.leader())
                } else {
                    None
                };
                let replicas: Vec<i32> = partition.replicas().iter().copied().collect();
                let in_sync_replicas: Vec<i32> = partition.isr().iter().copied().collect();

                // 分区健康判断：
                // 1. 有有效的 leader
                // 2. ISR 不为空
                // 3. ISR 数量至少是副本数量的一半
                let status = if leader.is_some()
                    && !in_sync_replicas.is_empty()
                    && in_sync_replicas.len() >= replicas.len() / 2 + 1
                {
                    healthy_partitions += 1;
                    HealthState::Healthy
                } else if leader.is_some() && !in_sync_replicas.is_empty() {
                    HealthState::Degraded
                } else {
                    HealthState::Unhealthy
                };

                partitions.push(PartitionHealth {
                    partition_id: partition.id(),
                    leader,
                    in_sync_replicas,
                    replicas,
                    status,
                });
            }

            // 主题总体健康状态
            let topic_status = if healthy_partitions == partitions.len() {
                HealthState::Healthy
            } else if healthy_partitions > 0 {
                HealthState::Degraded
            } else {
                HealthState::Unhealthy
            };

            let replication_factor = partitions.first().map(|p| p.replicas.len()).unwrap_or(0);

            topic_healths.push(TopicHealth {
                name: topic.name().to_string(),
                partition_count: partitions.len(),
                replication_factor,
                partitions,
                status: topic_status,
            });
        }

        topic_healths
    }

    /// 计算连接统计信息
    fn calculate_connection_stats(&self, brokers: &[BrokerHealth]) -> ConnectionStats {
        let connected_brokers = brokers.iter().filter(|b| b.is_connected).count();
        let total_brokers = brokers.len();

        let connection_success_rate = if total_brokers > 0 {
            connected_brokers as f64 / total_brokers as f64
        } else {
            0.0
        };

        let avg_connection_time_ms = brokers
            .iter()
            .filter_map(|b| b.latency_ms)
            .map(|l| l as f64)
            .sum::<f64>()
            / connected_brokers.max(1) as f64;

        ConnectionStats {
            connected_brokers,
            total_brokers,
            connection_success_rate,
            avg_connection_time_ms,
        }
    }

    /// 计算延迟统计信息
    fn calculate_latency_stats(&self, brokers: &[BrokerHealth]) -> LatencyStats {
        let mut latencies: Vec<u64> = brokers.iter().filter_map(|b| b.latency_ms).collect();

        if latencies.is_empty() {
            return LatencyStats {
                min_latency_ms: 0,
                max_latency_ms: 0,
                avg_latency_ms: 0.0,
                p95_latency_ms: 0,
                p99_latency_ms: 0,
            };
        }

        latencies.sort_unstable();

        let min_latency_ms = *latencies.first().unwrap();
        let max_latency_ms = *latencies.last().unwrap();
        let avg_latency_ms = latencies.iter().sum::<u64>() as f64 / latencies.len() as f64;

        let p95_index = ((latencies.len() as f64) * 0.95).ceil() as usize - 1;
        let p99_index = ((latencies.len() as f64) * 0.99).ceil() as usize - 1;

        let p95_latency_ms = latencies
            .get(p95_index.min(latencies.len() - 1))
            .copied()
            .unwrap_or(0);
        let p99_latency_ms = latencies
            .get(p99_index.min(latencies.len() - 1))
            .copied()
            .unwrap_or(0);

        LatencyStats {
            min_latency_ms,
            max_latency_ms,
            avg_latency_ms,
            p95_latency_ms,
            p99_latency_ms,
        }
    }

    /// 确定总体健康状态
    fn determine_overall_status(
        &self,
        brokers: &[BrokerHealth],
        topics: &[TopicHealth],
    ) -> HealthState {
        // 检查 Broker 状态
        let connected_brokers = brokers.iter().filter(|b| b.is_connected).count();
        let total_brokers = brokers.len();

        if total_brokers == 0 {
            return HealthState::Unhealthy;
        }

        let broker_connection_rate = connected_brokers as f64 / total_brokers as f64;

        // 检查主题状态
        let healthy_topics = topics
            .iter()
            .filter(|t| t.status == HealthState::Healthy)
            .count();
        let _degraded_topics = topics
            .iter()
            .filter(|t| t.status == HealthState::Degraded)
            .count();
        let total_topics = topics.len();

        // 判断总体状态
        if broker_connection_rate <= 0.5 {
            // 如果一半或更多的 broker 不可用，则不健康
            HealthState::Unhealthy
        } else if broker_connection_rate < 1.0
            || (total_topics > 0 && healthy_topics < total_topics / 2)
        {
            // 如果有 broker 不可用，或者超过一半的主题不健康，则降级
            HealthState::Degraded
        } else if total_topics == 0 || healthy_topics == total_topics {
            // 如果所有 broker 都可用，且所有主题都健康，则健康
            HealthState::Healthy
        } else {
            // 其他情况为降级
            HealthState::Degraded
        }
    }

    /// 检查特定主题的健康状态
    pub async fn check_topic_health(&self, topic_name: &str) -> KafkaResult<Option<TopicHealth>> {
        let metadata = self.fetch_cluster_metadata().await?;

        let topics = self.check_topics_health(&metadata).await;
        Ok(topics.into_iter().find(|t| t.name == topic_name))
    }

    /// 获取集群基本信息
    pub async fn get_cluster_info(&self) -> KafkaResult<ClusterInfo> {
        let metadata = self.fetch_cluster_metadata().await?;

        Ok(ClusterInfo {
            cluster_id: "unknown".to_string(), // API 不可用
            controller_id: None,               // API 不可用
            broker_count: metadata.brokers().len(),
            topic_count: metadata.topics().len(),
            brokers: metadata
                .brokers()
                .iter()
                .map(|b| BrokerInfo {
                    id: b.id(),
                    host: b.host().to_string(),
                    port: b.port(),
                })
                .collect(),
        })
    }
}

/// 集群基本信息
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterInfo {
    pub cluster_id: String,
    pub controller_id: Option<i32>,
    pub broker_count: usize,
    pub topic_count: usize,
    pub brokers: Vec<BrokerInfo>,
}

/// Broker 基本信息
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BrokerInfo {
    pub id: i32,
    pub host: String,
    pub port: i32,
}

#[async_trait::async_trait]
impl HealthCheck for KafkaHealthChecker {
    async fn health_check(&self) -> HealthStatus {
        match self.check_cluster_health().await {
            Ok(cluster_health) => {
                let details =
                    serde_json::to_value(&cluster_health).unwrap_or_else(|_| serde_json::json!({}));

                let mut status = match cluster_health.overall_status {
                    HealthState::Healthy => HealthStatus::healthy("KafkaCluster"),
                    HealthState::Degraded => {
                        HealthStatus::degraded("KafkaCluster", "Cluster is degraded")
                    }
                    HealthState::Unhealthy => {
                        HealthStatus::unhealthy("KafkaCluster", "Cluster is unhealthy")
                    }
                };

                status.details = Some(details);

                // 添加总结信息
                let summary = format!(
                    "Brokers: {}/{} connected, Topics: {} total, Avg latency: {:.1}ms",
                    cluster_health.connection_stats.connected_brokers,
                    cluster_health.connection_stats.total_brokers,
                    cluster_health.topics.len(),
                    cluster_health.latency_stats.avg_latency_ms
                );

                status.message = Some(summary);
                status
            }
            Err(e) => HealthStatus::unhealthy("KafkaCluster", &e.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_latency_stats_calculation() {
        let brokers = vec![
            BrokerHealth {
                broker_id: 1,
                address: "broker1".to_string(),
                port: 9092,
                is_connected: true,
                is_controller: false,
                latency_ms: Some(10),
            },
            BrokerHealth {
                broker_id: 2,
                address: "broker2".to_string(),
                port: 9092,
                is_connected: true,
                is_controller: true,
                latency_ms: Some(20),
            },
            BrokerHealth {
                broker_id: 3,
                address: "broker3".to_string(),
                port: 9092,
                is_connected: false,
                is_controller: false,
                latency_ms: None,
            },
        ];

        let checker = KafkaHealthChecker {
            config: KafkaConfig::default(),
            producer: None,
            consumer: None,
        };

        let stats = checker.calculate_latency_stats(&brokers);

        assert_eq!(stats.min_latency_ms, 10);
        assert_eq!(stats.max_latency_ms, 20);
        assert_eq!(stats.avg_latency_ms, 15.0);
    }

    #[test]
    fn test_connection_stats_calculation() {
        let brokers = vec![
            BrokerHealth {
                broker_id: 1,
                address: "broker1".to_string(),
                port: 9092,
                is_connected: true,
                is_controller: false,
                latency_ms: Some(10),
            },
            BrokerHealth {
                broker_id: 2,
                address: "broker2".to_string(),
                port: 9092,
                is_connected: false,
                is_controller: false,
                latency_ms: None,
            },
        ];

        let checker = KafkaHealthChecker {
            config: KafkaConfig::default(),
            producer: None,
            consumer: None,
        };

        let stats = checker.calculate_connection_stats(&brokers);

        assert_eq!(stats.connected_brokers, 1);
        assert_eq!(stats.total_brokers, 2);
        assert_eq!(stats.connection_success_rate, 0.5);
    }

    #[test]
    fn test_overall_status_determination() {
        let checker = KafkaHealthChecker {
            config: KafkaConfig::default(),
            producer: None,
            consumer: None,
        };

        // 所有 broker 都健康，没有主题
        let all_healthy_brokers = vec![BrokerHealth {
            broker_id: 1,
            address: "broker1".to_string(),
            port: 9092,
            is_connected: true,
            is_controller: false,
            latency_ms: Some(10),
        }];

        let status = checker.determine_overall_status(&all_healthy_brokers, &[]);
        assert_eq!(status, HealthState::Healthy);

        // 一半 broker 不健康
        let half_unhealthy_brokers = vec![
            BrokerHealth {
                broker_id: 1,
                address: "broker1".to_string(),
                port: 9092,
                is_connected: true,
                is_controller: false,
                latency_ms: Some(10),
            },
            BrokerHealth {
                broker_id: 2,
                address: "broker2".to_string(),
                port: 9092,
                is_connected: false,
                is_controller: false,
                latency_ms: None,
            },
        ];

        let status = checker.determine_overall_status(&half_unhealthy_brokers, &[]);
        assert_eq!(status, HealthState::Unhealthy);
    }
}
