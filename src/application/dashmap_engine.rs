use std::future::Future;
use std::sync::Arc;

use bytes::Bytes;

use crate::application::engine::{EngineValue, KvEngine};
use crate::application::use_cases::{EngineStats, KvUseCase};
use crate::domain::entities::storage::StorageClass;
use crate::shared::error::KvResult;

#[derive(Clone)]
pub struct DashMapEngine {
    use_case: Arc<KvUseCase>,
}

impl DashMapEngine {
    pub fn new(use_case: Arc<KvUseCase>) -> Self {
        Self { use_case }
    }

    pub fn use_case(&self) -> &Arc<KvUseCase> {
        &self.use_case
    }
}

// The trait requires an explicit `Send` future; native async trait methods
// cannot express that bound without weakening multithreaded server spawning.
#[allow(clippy::manual_async_fn)]
impl KvEngine for DashMapEngine {
    fn get<'operation>(
        &'operation mut self,
        key: &'operation [u8],
    ) -> impl Future<Output = KvResult<Option<EngineValue>>> + Send + 'operation {
        async move {
            self.use_case
                .get(key)
                .await
                .map(|value| value.map(Into::into))
        }
    }

    fn set<'operation>(
        &'operation mut self,
        key: &'operation [u8],
        value: &'operation [u8],
        ttl_ms: Option<u64>,
        class: StorageClass,
    ) -> impl Future<Output = KvResult<()>> + Send + 'operation {
        async move {
            self.use_case
                .set(
                    Bytes::copy_from_slice(key),
                    Bytes::copy_from_slice(value),
                    ttl_ms,
                    class,
                )
                .await
        }
    }

    fn delete<'operation>(
        &'operation mut self,
        key: &'operation [u8],
    ) -> impl Future<Output = KvResult<bool>> + Send + 'operation {
        async move { self.use_case.delete(key).await }
    }

    fn exists<'operation>(
        &'operation mut self,
        key: &'operation [u8],
    ) -> impl Future<Output = KvResult<bool>> + Send + 'operation {
        async move { self.use_case.get(key).await.map(|value| value.is_some()) }
    }

    fn set_policy<'operation>(
        &'operation mut self,
        key: &'operation [u8],
        class: StorageClass,
    ) -> impl Future<Output = KvResult<bool>> + Send + 'operation {
        async move { self.use_case.set_policy(key, class).await }
    }

    fn stats(&mut self) -> EngineStats {
        self.use_case.stats()
    }
}
