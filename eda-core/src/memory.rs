//! Memory module

use crate::error::{EventStoreError, InfrastructureResult};
use crate::traits::{
    Command, CommandBus, CommandExecutionResult, EventBus, EventStore, EventStoreStatistics,
    EventStream, HealthCheck, HealthStatus, SerializedEvent,
};
use async_trait::async_trait;
use dashmap::DashMap;
use std::collections::HashMap;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use tokio::sync::RwLock;
use tracing::{debug, info, warn};
use uuid::Uuid;

/// 内存命令总线实现
#[derive(Debug, Clone)]
pub struct InMemoryCommandBus;

impl InMemoryCommandBus {
    pub fn new() -> Self {
        Self
    }
}

#[async_trait]
impl CommandBus for InMemoryCommandBus {
    async fn send<C: Command + Clone>(
        &self,
        _command: C,
    ) -> InfrastructureResult<CommandExecutionResult> {
        // 简单实现：返回成功结果
        Ok(CommandExecutionResult {
            version: 1,
            events: Vec::new(),
            metadata: HashMap::new(),
        })
    }
}

#[async_trait]
impl HealthCheck for InMemoryCommandBus {
    async fn health_check(&self) -> HealthStatus {
        HealthStatus::healthy("InMemoryCommandBus")
    }
}

/// 内存事件总线实现
#[derive(Debug, Clone)]
pub struct InMemoryEventBus;

impl InMemoryEventBus {
    pub fn new() -> Self {
        Self
    }
}

#[async_trait]
impl EventBus for InMemoryEventBus {
    async fn publish(&self, _event: SerializedEvent) -> InfrastructureResult<()> {
        // 简单实现：暂时什么都不做
        Ok(())
    }

    async fn publish_batch(&self, _events: Vec<SerializedEvent>) -> InfrastructureResult<()> {
        // 简单实现：暂时什么都不做
        Ok(())
    }

    async fn subscribe<F>(&self, _event_type: &str, _handler: F) -> InfrastructureResult<()>
    where
        F: Fn(SerializedEvent) -> InfrastructureResult<()> + Send + Sync + 'static,
    {
        // 简单实现：暂时什么都不做
        Ok(())
    }
}

#[async_trait]
impl HealthCheck for InMemoryEventBus {
    async fn health_check(&self) -> HealthStatus {
        HealthStatus::healthy("InMemoryEventBus")
    }
}

/// 内存事件存储实现
#[derive(Debug, Clone)]
pub struct InMemoryEventStore {
    streams: Arc<DashMap<Uuid, StreamData>>,
    global_events: Arc<RwLock<Vec<SerializedEvent>>>,
    next_sequence_number: Arc<AtomicU64>,
}

#[derive(Debug, Clone)]
struct StreamData {
    version: u64,
    events: Vec<SerializedEvent>,
    deleted: bool,
}

impl Default for InMemoryEventStore {
    fn default() -> Self {
        Self::new()
    }
}

impl InMemoryEventStore {
    /// 创建新的内存事件存储
    pub fn new() -> Self {
        Self {
            streams: Arc::new(DashMap::new()),
            global_events: Arc::new(RwLock::new(Vec::new())),
            next_sequence_number: Arc::new(AtomicU64::new(1)),
        }
    }

    fn next_global_sequence(&self) -> u64 {
        self.next_sequence_number.fetch_add(1, Ordering::SeqCst)
    }

    fn validate_expected_version(
        &self,
        current_version: u64,
        expected_version: Option<u64>,
    ) -> Result<(), EventStoreError> {
        if let Some(expected) = expected_version {
            if current_version != expected {
                return Err(EventStoreError::ConcurrencyConflict {
                    expected_version: expected,
                    actual_version: current_version,
                });
            }
        }
        Ok(())
    }
}

#[async_trait]
impl EventStore for InMemoryEventStore {
    async fn append_events(
        &self,
        aggregate_id: Uuid,
        expected_version: Option<u64>,
        mut events: Vec<SerializedEvent>,
    ) -> InfrastructureResult<u64> {
        if events.is_empty() {
            return Err(EventStoreError::InvalidEventData {
                message: "Cannot append empty event list".to_string(),
            }
            .into());
        }

        debug!(aggregate_id = %aggregate_id, event_count = events.len(), "Appending events");

        let mut current_version = 0;

        if let Some(mut stream_data) = self.streams.get_mut(&aggregate_id) {
            if stream_data.deleted {
                return Err(EventStoreError::StreamNotFound { aggregate_id }.into());
            }

            current_version = stream_data.version;
            self.validate_expected_version(current_version, expected_version)?;

            for event in &mut events {
                current_version += 1;
                event.sequence_number = current_version;
            }

            stream_data.events.extend(events.clone());
            stream_data.version = current_version;
        } else {
            self.validate_expected_version(0, expected_version)?;

            for (index, event) in events.iter_mut().enumerate() {
                current_version = (index + 1) as u64;
                event.sequence_number = current_version;
            }

            let stream_data = StreamData {
                version: current_version,
                events: events.clone(),
                deleted: false,
            };

            self.streams.insert(aggregate_id, stream_data);
        }

        // 添加到全局事件流
        let mut global_events = self.global_events.write().await;
        for event in &mut events {
            event.sequence_number = self.next_global_sequence();
        }
        global_events.extend(events);

        info!(aggregate_id = %aggregate_id, new_version = current_version, "Events appended");
        Ok(current_version)
    }

    async fn load_events(
        &self,
        aggregate_id: Uuid,
        from_version: Option<u64>,
        to_version: Option<u64>,
    ) -> InfrastructureResult<EventStream> {
        debug!(aggregate_id = %aggregate_id, "Loading events");

        let stream_data = self
            .streams
            .get(&aggregate_id)
            .ok_or(EventStoreError::StreamNotFound { aggregate_id })?;

        if stream_data.deleted {
            return Err(EventStoreError::StreamNotFound { aggregate_id }.into());
        }

        let from_version = from_version.unwrap_or(0);
        let mut events = stream_data
            .events
            .iter()
            .skip(from_version as usize)
            .cloned()
            .collect::<Vec<_>>();

        if let Some(to_version) = to_version {
            let max_count = (to_version - from_version + 1) as usize;
            events.truncate(max_count);
        }

        Ok(EventStream::with_events(aggregate_id, events))
    }

    async fn get_stream_version(&self, aggregate_id: Uuid) -> InfrastructureResult<u64> {
        let stream_data = self
            .streams
            .get(&aggregate_id)
            .ok_or(EventStoreError::StreamNotFound { aggregate_id })?;

        if stream_data.deleted {
            return Err(EventStoreError::StreamNotFound { aggregate_id }.into());
        }

        Ok(stream_data.version)
    }

    async fn stream_exists(&self, aggregate_id: Uuid) -> InfrastructureResult<bool> {
        Ok(self
            .streams
            .get(&aggregate_id)
            .map(|stream| !stream.deleted)
            .unwrap_or(false))
    }

    async fn delete_stream(&self, aggregate_id: Uuid) -> InfrastructureResult<()> {
        let mut stream_data = self
            .streams
            .get_mut(&aggregate_id)
            .ok_or(EventStoreError::StreamNotFound { aggregate_id })?;

        if stream_data.deleted {
            return Ok(());
        }

        stream_data.deleted = true;
        warn!(aggregate_id = %aggregate_id, "Stream deleted");
        Ok(())
    }

    async fn get_statistics(&self) -> InfrastructureResult<EventStoreStatistics> {
        let global_events = self.global_events.read().await;
        let total_events = global_events.len() as u64;
        let total_streams = self.streams.len() as u64;
        let total_deleted_streams = self
            .streams
            .iter()
            .filter(|entry| entry.value().deleted)
            .count() as u64;

        let oldest_event_timestamp = global_events.first().map(|event| event.timestamp);
        let newest_event_timestamp = global_events.last().map(|event| event.timestamp);

        Ok(EventStoreStatistics {
            total_events,
            total_streams,
            total_deleted_streams,
            oldest_event_timestamp,
            newest_event_timestamp,
            storage_size_bytes: None,
        })
    }
}

#[async_trait]
impl HealthCheck for InMemoryEventStore {
    async fn health_check(&self) -> HealthStatus {
        let statistics = match self.get_statistics().await {
            Ok(stats) => stats,
            Err(e) => {
                return HealthStatus::unhealthy(
                    "InMemoryEventStore",
                    &format!("Failed to get statistics: {}", e),
                );
            }
        };

        let details = serde_json::json!({
            "total_events": statistics.total_events,
            "total_streams": statistics.total_streams,
            "total_deleted_streams": statistics.total_deleted_streams,
        });

        let mut status = HealthStatus::healthy("InMemoryEventStore");
        status.details = Some(details);
        status
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;

    use super::*;
    use crate::traits::EventMetadata;

    async fn create_test_event(aggregate_id: Uuid, event_type: &str) -> SerializedEvent {
        SerializedEvent {
            event_id: Uuid::new_v4(),
            event_type: event_type.to_string(),
            aggregate_id,
            sequence_number: 0,
            timestamp: Utc::now(),
            event_version: 1,
            data: serde_json::json!({"test": "data"}),
            metadata: Some(EventMetadata::default()),
        }
    }

    #[tokio::test]
    async fn test_append_and_load_events() {
        let store = InMemoryEventStore::new();
        let aggregate_id = Uuid::new_v4();

        let events = vec![
            create_test_event(aggregate_id, "Event1").await,
            create_test_event(aggregate_id, "Event2").await,
        ];

        let version = store
            .append_events(aggregate_id, None, events.clone())
            .await
            .unwrap();

        assert_eq!(version, 2);

        let stream = store.load_events(aggregate_id, None, None).await.unwrap();

        assert_eq!(stream.events.len(), 2);
        assert_eq!(stream.version, 2);
    }

    #[tokio::test]
    async fn test_concurrency_conflict() {
        let store = InMemoryEventStore::new();
        let aggregate_id = Uuid::new_v4();

        let events = vec![create_test_event(aggregate_id, "Event1").await];
        store
            .append_events(aggregate_id, None, events)
            .await
            .unwrap();

        let events = vec![create_test_event(aggregate_id, "Event2").await];
        let result = store.append_events(aggregate_id, Some(0), events).await;

        assert!(matches!(
            result,
            Err(crate::error::InfrastructureError::EventStore(
                crate::error::EventStoreError::ConcurrencyConflict { .. }
            ))
        ));
    }
}
