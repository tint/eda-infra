//! Health monitoring and diagnostics for NATS JetStream
//!
//! This module provides comprehensive health checks for JetStream components,
//! including connection health, stream health, and consumer health monitoring.

use crate::{config::JetStreamConfig, error::JetStreamError, error::JetStreamResult};
use async_nats::jetstream::Context;
use async_nats::{Client, ConnectOptions};
use async_trait::async_trait;
use eda_core::prelude::{HealthCheck, HealthState, HealthStatus as CoreHealthStatus};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tracing::{debug, info};

/// JetStream health monitor
pub struct JetStreamHealthMonitor {
    /// JetStream context
    jetstream: Context,

    /// NATS client
    client: Client,

    /// Configuration
    config: Arc<JetStreamConfig>,
}

/// Overall health status
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum HealthStatus {
    /// All components are healthy
    Healthy,

    /// Some components have issues but system is operational
    Degraded,

    /// System is not operational
    Unhealthy,
}

/// Detailed health report
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthReport {
    /// Overall health status
    pub status: HealthStatus,

    /// Health check timestamp
    pub timestamp: SystemTime,

    /// Connection health details
    pub connection: ConnectionHealth,

    /// JetStream account health
    pub jetstream: JetStreamHealth,

    /// Stream health details
    pub stream: StreamHealth,

    /// Consumer health details
    pub consumer: ConsumerHealth,

    /// Additional health metrics
    pub metrics: HealthMetrics,
}

/// Connection health information
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionHealth {
    /// Connection status
    pub status: HealthStatus,

    /// Server information
    pub server_info: Option<ServerInfo>,

    /// Round-trip time to server
    pub rtt_ms: Option<f64>,

    /// Last connection time
    pub connected_at: Option<SystemTime>,

    /// Number of reconnections
    pub reconnect_count: u64,

    /// Connection errors
    pub errors: Vec<String>,
}

/// JetStream account health
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JetStreamHealth {
    /// JetStream availability status
    pub status: HealthStatus,

    /// Account statistics
    pub account_stats: Option<AccountStats>,

    /// JetStream errors
    pub errors: Vec<String>,
}

/// Stream health information
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamHealth {
    /// Stream status
    pub status: HealthStatus,

    /// Stream information
    pub stream_info: Option<StreamInfo>,

    /// Stream configuration status
    pub config_status: String,

    /// Stream errors
    pub errors: Vec<String>,
}

/// Consumer health information
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConsumerHealth {
    /// Consumer status
    pub status: HealthStatus,

    /// Consumer information
    pub consumer_info: Option<ConsumerInfo>,

    /// Consumer lag (pending messages)
    pub lag: Option<u64>,

    /// Consumer errors
    pub errors: Vec<String>,
}

/// Health metrics
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthMetrics {
    /// System uptime
    pub uptime: Duration,

    /// Memory usage statistics
    pub memory_usage: Option<MemoryStats>,

    /// Performance metrics
    pub performance: PerformanceMetrics,
}

/// Server information
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerInfo {
    /// Server ID
    pub server_id: String,

    /// Server name
    pub server_name: String,

    /// Server version
    pub version: String,

    /// Server host
    pub host: String,

    /// Server port
    pub port: u16,

    /// JetStream enabled
    pub jetstream: bool,
}

/// JetStream account statistics
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccountStats {
    /// Memory usage
    pub memory: u64,

    /// Storage usage
    pub storage: u64,

    /// Number of streams
    pub streams: u64,

    /// Number of consumers
    pub consumers: u64,

    /// API requests
    pub api_requests: u64,

    /// API errors
    pub api_errors: u64,
}

/// Stream information
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamInfo {
    /// Stream name
    pub name: String,

    /// Number of messages in stream
    pub messages: u64,

    /// Total bytes in stream
    pub bytes: u64,

    /// First sequence number
    pub first_seq: u64,

    /// Last sequence number
    pub last_seq: u64,

    /// Number of subjects
    pub num_subjects: usize,

    /// Stream state
    pub state: String,
}

/// Consumer information
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConsumerInfo {
    /// Consumer name
    pub name: String,

    /// Delivered sequence
    pub delivered: u64,

    /// Acknowledged sequence
    pub ack_floor: u64,

    /// Number of pending messages
    pub num_pending: u64,

    /// Number of redelivered messages
    pub num_redelivered: u64,

    /// Consumer state
    pub state: String,
}

/// Memory usage statistics
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemoryStats {
    /// Memory usage in bytes
    pub mem: u64,

    /// Core memory usage
    pub cores: u64,

    /// Garbage collection runs
    pub gc_runs: u64,
}

/// Performance metrics
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PerformanceMetrics {
    /// Messages per second
    pub messages_per_sec: f64,

    /// Bytes per second
    pub bytes_per_sec: f64,

    /// Average latency in milliseconds
    pub avg_latency_ms: f64,

    /// 99th percentile latency
    pub p99_latency_ms: f64,
}

impl JetStreamHealthMonitor {
    /// Create a new health monitor
    pub async fn new(config: JetStreamConfig) -> JetStreamResult<Self> {
        // Validate configuration
        config.validate().map_err(JetStreamError::configuration)?;

        // Create NATS connection
        let client = Self::create_client(&config).await?;

        // Get JetStream context
        let jetstream = async_nats::jetstream::new(client.clone());

        Ok(Self {
            jetstream,
            client,
            config: Arc::new(config),
        })
    }

    /// Perform a comprehensive health check
    pub async fn check_health(&self) -> JetStreamResult<HealthReport> {
        let start_time = SystemTime::now();

        debug!("Starting comprehensive health check");

        // Check connection health
        let connection_health = self.check_connection_health().await;

        // Check JetStream health
        let jetstream_health = self.check_jetstream_health().await;

        // Check stream health
        let stream_health = self.check_stream_health().await;

        // Check consumer health
        let consumer_health = self.check_consumer_health().await;

        // Collect metrics
        let metrics = self.collect_metrics(start_time).await;

        // Determine overall status
        let overall_status = self.determine_overall_status(
            &connection_health,
            &jetstream_health,
            &stream_health,
            &consumer_health,
        );

        let report = HealthReport {
            status: overall_status,
            timestamp: SystemTime::now(),
            connection: connection_health,
            jetstream: jetstream_health,
            stream: stream_health,
            consumer: consumer_health,
            metrics,
        };

        info!(
            status = ?report.status,
            duration_ms = start_time.elapsed().unwrap_or_default().as_millis(),
            "Health check completed"
        );

        Ok(report)
    }

    /// Check connection health
    pub async fn check_connection_health(&self) -> ConnectionHealth {
        let mut errors = Vec::new();

        // Check if connection is alive
        let status = if self.client.connection_state() == async_nats::connection::State::Connected {
            // Get server info (it's not async in newer version)
            let server_info = self.client.server_info();
            // Measure RTT
            let start = SystemTime::now();
            match self.client.flush().await {
                Ok(_) => {
                    let rtt = start.elapsed().unwrap_or_default().as_secs_f64() * 1000.0;

                    ConnectionHealth {
                        status: HealthStatus::Healthy,
                        server_info: Some(ServerInfo {
                            server_id: server_info.server_id,
                            server_name: server_info.server_name,
                            version: server_info.version,
                            host: server_info.host,
                            port: server_info.port,
                            jetstream: false, // JetStream info not directly available
                        }),
                        rtt_ms: Some(rtt),
                        connected_at: Some(SystemTime::now()), // Approximation
                        reconnect_count: 0,                    // Would need to track this
                        errors,
                    }
                }
                Err(e) => {
                    errors.push(format!("Flush failed: {}", e));
                    ConnectionHealth {
                        status: HealthStatus::Degraded,
                        server_info: None,
                        rtt_ms: None,
                        connected_at: None,
                        reconnect_count: 0,
                        errors,
                    }
                }
            }
        } else {
            errors.push("Connection is not active".to_string());
            ConnectionHealth {
                status: HealthStatus::Unhealthy,
                server_info: None,
                rtt_ms: None,
                connected_at: None,
                reconnect_count: 0,
                errors,
            }
        };

        status
    }

    /// Check JetStream health
    pub async fn check_jetstream_health(&self) -> JetStreamHealth {
        let mut errors = Vec::new();

        // JetStream basic health check
        // Note: account_info() is not available in newer versions
        // We'll do a basic check by trying to list streams
        match self.jetstream.streams().next().await {
            Some(Ok(_)) => JetStreamHealth {
                status: HealthStatus::Healthy,
                account_stats: Some(AccountStats {
                    memory: 0,       // Not available
                    storage: 0,      // Not available
                    streams: 0,      // Would need to count
                    consumers: 0,    // Would need to count
                    api_requests: 0, // Not available
                    api_errors: 0,   // Not available
                }),
                errors,
            },
            Some(Err(e)) => {
                errors.push(format!("Failed to get JetStream stream info: {}", e));
                JetStreamHealth {
                    status: HealthStatus::Unhealthy,
                    account_stats: None,
                    errors,
                }
            }
            None => {
                JetStreamHealth {
                    status: HealthStatus::Healthy,
                    account_stats: Some(AccountStats {
                        memory: 0,       // Not available
                        storage: 0,      // Not available
                        streams: 0,      // No streams found
                        consumers: 0,    // No consumers
                        api_requests: 0, // Not available
                        api_errors: 0,   // Not available
                    }),
                    errors,
                }
            }
        }
    }

    /// Check stream health
    pub async fn check_stream_health(&self) -> StreamHealth {
        let mut errors = Vec::new();

        match self.jetstream.get_stream(&self.config.stream.name).await {
            Ok(mut stream) => {
                match stream.info().await {
                    Ok(info) => StreamHealth {
                        status: HealthStatus::Healthy,
                        stream_info: Some(StreamInfo {
                            name: info.config.name.clone(),
                            messages: info.state.messages,
                            bytes: info.state.bytes,
                            first_seq: info.state.first_sequence,
                            last_seq: info.state.last_sequence,
                            num_subjects: 0, // subjects field might not be available
                            state: "active".to_string(),
                        }),
                        config_status: "valid".to_string(),
                        errors,
                    },
                    Err(e) => {
                        errors.push(format!("Failed to get stream info: {}", e));
                        StreamHealth {
                            status: HealthStatus::Degraded,
                            stream_info: None,
                            config_status: "unknown".to_string(),
                            errors,
                        }
                    }
                }
            }
            Err(e) => {
                errors.push(format!(
                    "Stream '{}' not found: {}",
                    self.config.stream.name, e
                ));
                StreamHealth {
                    status: HealthStatus::Unhealthy,
                    stream_info: None,
                    config_status: "missing".to_string(),
                    errors,
                }
            }
        }
    }

    /// Check consumer health
    pub async fn check_consumer_health(&self) -> ConsumerHealth {
        let mut errors = Vec::new();

        match self.jetstream.get_stream(&self.config.stream.name).await {
            Ok(stream) => {
                match stream
                    .get_consumer::<async_nats::jetstream::consumer::pull::Config>(
                        &self.config.consumer.name,
                    )
                    .await
                {
                    Ok(mut consumer) => match consumer.info().await {
                        Ok(info) => {
                            let lag = if info.num_pending > 0 {
                                Some(info.num_pending as u64)
                            } else {
                                None
                            };

                            let status = if info.num_pending > 1000 {
                                HealthStatus::Degraded
                            } else {
                                HealthStatus::Healthy
                            };

                            ConsumerHealth {
                                status,
                                consumer_info: Some(ConsumerInfo {
                                    name: info.name.clone(),
                                    delivered: info.delivered.stream_sequence,
                                    ack_floor: info.ack_floor.stream_sequence,
                                    num_pending: info.num_pending as u64,
                                    num_redelivered: info.num_redelivered as u64,
                                    state: "active".to_string(),
                                }),
                                lag,
                                errors,
                            }
                        }
                        Err(e) => {
                            errors.push(format!("Failed to get consumer info: {}", e));
                            ConsumerHealth {
                                status: HealthStatus::Degraded,
                                consumer_info: None,
                                lag: None,
                                errors,
                            }
                        }
                    },
                    Err(e) => {
                        errors.push(format!(
                            "Consumer '{}' not found: {}",
                            self.config.consumer.name, e
                        ));
                        ConsumerHealth {
                            status: HealthStatus::Unhealthy,
                            consumer_info: None,
                            lag: None,
                            errors,
                        }
                    }
                }
            }
            Err(e) => {
                errors.push(format!("Stream not accessible: {}", e));
                ConsumerHealth {
                    status: HealthStatus::Unhealthy,
                    consumer_info: None,
                    lag: None,
                    errors,
                }
            }
        }
    }

    /// Collect health metrics
    pub async fn collect_metrics(&self, start_time: SystemTime) -> HealthMetrics {
        let uptime = start_time.elapsed().unwrap_or_default();

        HealthMetrics {
            uptime,
            memory_usage: None, // Would need system info
            performance: PerformanceMetrics {
                messages_per_sec: 0.0, // Would need to track over time
                bytes_per_sec: 0.0,    // Would need to track over time
                avg_latency_ms: 0.0,   // Would need to track over time
                p99_latency_ms: 0.0,   // Would need to track over time
            },
        }
    }

    /// Determine overall health status
    fn determine_overall_status(
        &self,
        connection: &ConnectionHealth,
        jetstream: &JetStreamHealth,
        stream: &StreamHealth,
        consumer: &ConsumerHealth,
    ) -> HealthStatus {
        let statuses = [
            &connection.status,
            &jetstream.status,
            &stream.status,
            &consumer.status,
        ];

        if statuses.iter().any(|s| **s == HealthStatus::Unhealthy) {
            HealthStatus::Unhealthy
        } else if statuses.iter().any(|s| **s == HealthStatus::Degraded) {
            HealthStatus::Degraded
        } else {
            HealthStatus::Healthy
        }
    }

    async fn create_client(config: &JetStreamConfig) -> JetStreamResult<Client> {
        let mut connect_opts = ConnectOptions::new();

        // Set connection name
        if let Some(name) = &config.connection.name {
            connect_opts = connect_opts.name(name);
        }

        // Set authentication
        if let Some(creds) = &config.connection.credentials {
            if let Some(token) = &creds.token {
                connect_opts = connect_opts.token(token.clone());
            } else if let Some(user_pass) = &creds.user_pass {
                connect_opts = connect_opts
                    .user_and_password(user_pass.username.clone(), user_pass.password.clone());
            } else if let Some(_jwt_nkey) = &creds.jwt_nkey {
                // JWT + NKey auth is more complex in newer versions, skip for now
                // TODO: Implement proper JWT auth
            } else if let Some(creds_file) = &creds.creds_file {
                connect_opts = connect_opts
                    .credentials_file(creds_file)
                    .await
                    .map_err(|e| {
                        JetStreamError::authentication(format!("Failed to load credentials: {}", e))
                    })?;
            }
        }

        // Set timeouts
        connect_opts = connect_opts
            .connection_timeout(config.connection.connect_timeout)
            .request_timeout(Some(config.connection.request_timeout))
            .ping_interval(config.connection.ping_interval);

        // Note: max_reconnects might not be available in newer versions
        // TODO: Check if max_reconnects is available

        connect_opts = connect_opts.reconnect_delay_callback(|attempts| {
            std::cmp::min(Duration::from_secs(1 << attempts), Duration::from_secs(30))
        });

        // Connect to NATS
        let client = connect_opts
            .connect(&config.server_urls[0])
            .await
            .map_err(|e| JetStreamError::connection_with_source("Failed to connect to NATS", e))?;

        info!(
            "Connected to NATS server for health monitoring: {}",
            config.server_urls[0]
        );
        Ok(client)
    }
}

#[async_trait]
impl HealthCheck for JetStreamHealthMonitor {
    async fn health_check(&self) -> CoreHealthStatus {
        match self.check_health().await {
            Ok(report) => {
                let state = match report.status {
                    crate::health::HealthStatus::Healthy => HealthState::Healthy,
                    crate::health::HealthStatus::Degraded => HealthState::Degraded,
                    crate::health::HealthStatus::Unhealthy => HealthState::Unhealthy,
                };
                CoreHealthStatus {
                    component: "jetstream".to_string(),
                    status: state,
                    message: None,
                    timestamp: chrono::Utc::now(),
                    details: None,
                }
            }
            Err(_) => CoreHealthStatus::unhealthy("jetstream", "Health check failed"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_health_status_ordering() {
        assert_ne!(HealthStatus::Healthy, HealthStatus::Degraded);
        assert_ne!(HealthStatus::Degraded, HealthStatus::Unhealthy);
        assert_ne!(HealthStatus::Healthy, HealthStatus::Unhealthy);
    }

    #[test]
    fn test_server_info_creation() {
        let info = ServerInfo {
            server_id: "test".to_string(),
            server_name: "test-server".to_string(),
            version: "2.9.0".to_string(),
            host: "localhost".to_string(),
            port: 4222,
            jetstream: true,
        };

        assert_eq!(info.server_id, "test");
        assert!(info.jetstream);
    }

    #[test]
    fn test_performance_metrics_default() {
        let metrics = PerformanceMetrics {
            messages_per_sec: 0.0,
            bytes_per_sec: 0.0,
            avg_latency_ms: 0.0,
            p99_latency_ms: 0.0,
        };

        assert_eq!(metrics.messages_per_sec, 0.0);
        assert_eq!(metrics.avg_latency_ms, 0.0);
    }
}
