use std::future::Future;

use bytes::Bytes;

use crate::application::use_cases::EngineStats;
use crate::domain::entities::storage::StorageClass;
use crate::shared::error::KvResult;

/// Common semantic contract for connection-local engine handles.
///
/// Implementations keep static dispatch so each runtime can preserve its own
/// ownership and scheduling model without a boxed future on every operation.
pub trait KvEngine {
    /// Whether each operation can yield cooperatively while work is in progress.
    ///
    /// The TCP server applies its operation timer only when cancellation can be
    /// observed at an await point. Socket read/write deadlines remain enforced
    /// independently for every engine.
    const GET_FUTURES_CAN_YIELD: bool = true;
    const SET_FUTURES_CAN_YIELD: bool = true;
    const DELETE_FUTURES_CAN_YIELD: bool = true;
    const EXISTS_FUTURES_CAN_YIELD: bool = true;

    fn get<'operation>(
        &'operation mut self,
        key: &'operation [u8],
    ) -> impl Future<Output = KvResult<Option<Bytes>>> + Send + 'operation;

    fn set<'operation>(
        &'operation mut self,
        key: &'operation [u8],
        value: &'operation [u8],
        ttl_ms: Option<u64>,
        class: StorageClass,
    ) -> impl Future<Output = KvResult<()>> + Send + 'operation;

    fn delete<'operation>(
        &'operation mut self,
        key: &'operation [u8],
    ) -> impl Future<Output = KvResult<bool>> + Send + 'operation;

    fn exists<'operation>(
        &'operation mut self,
        key: &'operation [u8],
    ) -> impl Future<Output = KvResult<bool>> + Send + 'operation;

    fn set_policy<'operation>(
        &'operation mut self,
        key: &'operation [u8],
        class: StorageClass,
    ) -> impl Future<Output = KvResult<bool>> + Send + 'operation;

    fn stats(&mut self) -> EngineStats;
}
