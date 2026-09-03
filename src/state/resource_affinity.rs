//! Shared ownership for asynchronous API resources.

use async_trait::async_trait;
use dashmap::DashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[async_trait]
pub trait ResourceAffinityStore: Send + Sync + std::fmt::Debug {
    async fn get(&self, scope: &str, resource_id: &str) -> Result<Option<String>, String>;
    async fn put(
        &self,
        scope: &str,
        resource_id: &str,
        worker_url: &str,
        ttl: Duration,
    ) -> Result<(), String>;
    async fn delete(&self, scope: &str, resource_id: &str) -> Result<(), String>;
}

#[derive(Debug, Default)]
pub struct MemoryResourceAffinityStore {
    entries: DashMap<String, (String, Instant)>,
}

impl MemoryResourceAffinityStore {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn key(scope: &str, resource_id: &str) -> String {
        format!("{scope}:{resource_id}")
    }
}

#[async_trait]
impl ResourceAffinityStore for MemoryResourceAffinityStore {
    async fn get(&self, scope: &str, resource_id: &str) -> Result<Option<String>, String> {
        let key = Self::key(scope, resource_id);
        let value = self.entries.get(&key).and_then(|entry| {
            let (worker, expires_at) = entry.value();
            (*expires_at > Instant::now()).then(|| worker.clone())
        });
        if value.is_none() {
            self.entries.remove(&key);
        }
        Ok(value)
    }

    async fn put(
        &self,
        scope: &str,
        resource_id: &str,
        worker_url: &str,
        ttl: Duration,
    ) -> Result<(), String> {
        self.entries.insert(
            Self::key(scope, resource_id),
            (worker_url.to_string(), Instant::now() + ttl),
        );
        Ok(())
    }

    async fn delete(&self, scope: &str, resource_id: &str) -> Result<(), String> {
        self.entries.remove(&Self::key(scope, resource_id));
        Ok(())
    }
}

#[derive(Clone)]
pub struct RedisResourceAffinityStore {
    connection: redis::aio::ConnectionManager,
    key_prefix: String,
}

impl std::fmt::Debug for RedisResourceAffinityStore {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RedisResourceAffinityStore")
            .field("key_prefix", &self.key_prefix)
            .finish_non_exhaustive()
    }
}

impl RedisResourceAffinityStore {
    pub async fn connect(url: &str) -> Result<Arc<Self>, String> {
        let client = redis::Client::open(url).map_err(|error| error.to_string())?;
        let connection = client
            .get_connection_manager()
            .await
            .map_err(|error| error.to_string())?;
        Ok(Arc::new(Self {
            connection,
            key_prefix: "vllm-router:resource-affinity".to_string(),
        }))
    }

    fn key(&self, scope: &str, resource_id: &str) -> String {
        format!("{}:{scope}:{resource_id}", self.key_prefix)
    }
}

#[async_trait]
impl ResourceAffinityStore for RedisResourceAffinityStore {
    async fn get(&self, scope: &str, resource_id: &str) -> Result<Option<String>, String> {
        use redis::AsyncCommands;
        let mut connection = self.connection.clone();
        connection
            .get(self.key(scope, resource_id))
            .await
            .map_err(|error| error.to_string())
    }

    async fn put(
        &self,
        scope: &str,
        resource_id: &str,
        worker_url: &str,
        ttl: Duration,
    ) -> Result<(), String> {
        use redis::AsyncCommands;
        let mut connection = self.connection.clone();
        connection
            .set_ex::<_, _, ()>(
                self.key(scope, resource_id),
                worker_url,
                ttl.as_secs().max(1),
            )
            .await
            .map_err(|error| error.to_string())
    }

    async fn delete(&self, scope: &str, resource_id: &str) -> Result<(), String> {
        use redis::AsyncCommands;
        let mut connection = self.connection.clone();
        connection
            .del::<_, usize>(self.key(scope, resource_id))
            .await
            .map(|_| ())
            .map_err(|error| error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn isolates_scopes_and_expires_entries() {
        let store = MemoryResourceAffinityStore::default();
        store
            .put(
                "tenant-a",
                "job-1",
                "http://worker-a",
                Duration::from_secs(1),
            )
            .await
            .unwrap();
        assert_eq!(
            store.get("tenant-a", "job-1").await.unwrap().as_deref(),
            Some("http://worker-a")
        );
        assert_eq!(store.get("tenant-b", "job-1").await.unwrap(), None);
        store
            .put("tenant-a", "expired", "http://worker-a", Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(store.get("tenant-a", "expired").await.unwrap(), None);
    }
}
