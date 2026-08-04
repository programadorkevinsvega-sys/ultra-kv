use std::fmt;
use std::future::Future;
use std::ops::Deref;

use bytes::Bytes;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use wincode::config::Config;
use wincode::io::{Reader, Writer};
use wincode::{ReadResult, SchemaRead, SchemaWrite, WriteResult};

use crate::application::use_cases::EngineStats;
use crate::domain::entities::storage::StorageClass;
use crate::shared::error::{KvError, KvResult};
use crate::shared::packed_hot_value::PackedHotValue;

#[derive(Clone)]
pub struct EngineValue(EngineValueInner);

#[derive(Clone)]
enum EngineValueInner {
    Bytes(Bytes),
    PackedHot(PackedHotValue),
}

impl EngineValue {
    pub(crate) fn from_packed_hot(value: PackedHotValue) -> Self {
        Self(EngineValueInner::PackedHot(value))
    }

    pub fn into_bytes(self) -> Bytes {
        match self.0 {
            EngineValueInner::Bytes(value) => value,
            EngineValueInner::PackedHot(value) => Bytes::copy_from_slice(value.as_ref()),
        }
    }
}

impl From<Bytes> for EngineValue {
    fn from(value: Bytes) -> Self {
        Self(EngineValueInner::Bytes(value))
    }
}

impl AsRef<[u8]> for EngineValue {
    fn as_ref(&self) -> &[u8] {
        match &self.0 {
            EngineValueInner::Bytes(value) => value.as_ref(),
            EngineValueInner::PackedHot(value) => value.as_ref(),
        }
    }
}

impl Deref for EngineValue {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        self.as_ref()
    }
}

impl fmt::Debug for EngineValue {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("EngineValue")
            .field(&self.as_ref())
            .finish()
    }
}

impl PartialEq for EngineValue {
    fn eq(&self, other: &Self) -> bool {
        self.as_ref() == other.as_ref()
    }
}

impl Eq for EngineValue {}

impl PartialEq<Bytes> for EngineValue {
    fn eq(&self, other: &Bytes) -> bool {
        self.as_ref() == other.as_ref()
    }
}

impl PartialEq<EngineValue> for Bytes {
    fn eq(&self, other: &EngineValue) -> bool {
        self.as_ref() == other.as_ref()
    }
}

impl Serialize for EngineValue {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_bytes(self.as_ref())
    }
}

impl<'de> Deserialize<'de> for EngineValue {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Bytes::deserialize(deserializer).map(Self::from)
    }
}

// SAFETY: EngineValue uses the same length-prefixed byte schema as Bytes and
// always initializes the destination with an owned Bytes value on decode.
unsafe impl<'de, C: Config> SchemaRead<'de, C> for EngineValue {
    type Dst = Self;

    fn read(
        reader: impl Reader<'de>,
        dst: &mut std::mem::MaybeUninit<Self::Dst>,
    ) -> ReadResult<()> {
        dst.write(<Bytes as SchemaRead<'de, C>>::get(reader)?.into());
        Ok(())
    }
}

// SAFETY: size_of and write delegate to the canonical byte-slice schema, so
// the encoded protocol remains byte-for-byte compatible with Bytes.
unsafe impl<C: Config> SchemaWrite<C> for EngineValue {
    type Src = Self;

    fn size_of(value: &Self::Src) -> WriteResult<usize> {
        <[u8] as SchemaWrite<C>>::size_of(value.as_ref())
    }

    fn write(writer: impl Writer, value: &Self::Src) -> WriteResult<()> {
        <[u8] as SchemaWrite<C>>::write(writer, value.as_ref())
    }
}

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
    const GET_HAS_IMMEDIATE_PATH: bool = false;
    const SET_FUTURES_CAN_YIELD: bool = true;
    const DELETE_FUTURES_CAN_YIELD: bool = true;
    const EXISTS_FUTURES_CAN_YIELD: bool = true;

    fn get<'operation>(
        &'operation mut self,
        key: &'operation [u8],
    ) -> impl Future<Output = KvResult<Option<EngineValue>>> + Send + 'operation;

    /// Executes GET synchronously when `GET_HAS_IMMEDIATE_PATH` is true.
    ///
    /// This keeps the targeted HOT wire path free of future construction while
    /// preserving the asynchronous contract required by storage-backed engines.
    fn get_immediate(&mut self, _key: &[u8]) -> KvResult<Option<EngineValue>> {
        Err(KvError::InvalidData(
            "engine advertised no immediate GET implementation",
        ))
    }

    /// Provides scoped access to an immediate GET result.
    ///
    /// HOT overrides this method so the targeted TCP path can encode the value
    /// while holding the DashMap read guard, avoiding an owned value clone.
    fn get_immediate_with_value<R>(
        &mut self,
        key: &[u8],
        consume: impl FnOnce(Option<&[u8]>) -> R,
    ) -> KvResult<R> {
        let value = self.get_immediate(key)?;
        Ok(consume(value.as_ref().map(AsRef::as_ref)))
    }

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

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use bytes::Bytes;

    use super::EngineValue;
    use crate::infrastructure::protocol::{decode, encode};
    use crate::interfaces::dto::engine_messages::EngineResponse;
    use crate::shared::packed_hot_value::PackedHotValue;

    #[test]
    fn packed_and_bytes_values_have_identical_wire_encoding() {
        let bytes_response = EngineResponse::Value {
            value: Some(Bytes::from_static(b"binary\0value").into()),
        };
        let packed_response = EngineResponse::Value {
            value: Some(EngineValue::from_packed_hot(PackedHotValue::new(
                b"key",
                b"binary\0value",
                None,
            ))),
        };

        let bytes_frame = encode(&bytes_response).expect("encode Bytes-backed value");
        let packed_frame = encode(&packed_response).expect("encode packed HOT value");
        assert_eq!(packed_frame, bytes_frame);

        let decoded: EngineResponse =
            decode(packed_frame.as_ref()).expect("decode packed value frame");
        assert_eq!(decoded, bytes_response);
    }

    #[test]
    fn into_bytes_preserves_both_backing_representations() {
        let expected = Bytes::from_static(b"value");
        assert_eq!(EngineValue::from(expected.clone()).into_bytes(), expected);

        let packed = EngineValue::from_packed_hot(PackedHotValue::new(b"key", b"value", None));
        assert_eq!(packed.into_bytes(), expected);
    }
}
