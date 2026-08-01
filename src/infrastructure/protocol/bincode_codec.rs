use bytes::Bytes;
use bytes::BytesMut;
use std::io::Write;
use wincode::config::Configuration;
use wincode::io::std_write::WriteAdapter;
use wincode::{SchemaRead, SchemaWrite};

use crate::shared::error::{KvError, KvResult};

pub const MAX_PROTOCOL_FRAME_BYTES: usize = 8 * 1024 * 1024;
pub const PROTOCOL_ENVELOPE_RESERVE_BYTES: usize = 128;

type ProtocolConfig = Configuration<true, MAX_PROTOCOL_FRAME_BYTES>;

struct BytesMutWriter<'buf> {
    inner: &'buf mut BytesMut,
}

impl<'buf> Write for BytesMutWriter<'buf> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if buf.len() > MAX_PROTOCOL_FRAME_BYTES.saturating_sub(self.inner.len()) {
            return Err(std::io::Error::other("frame exceeds protocol limit"));
        }
        self.inner.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub fn encode_into<T>(value: &T, out: &mut BytesMut) -> KvResult<()>
where
    T: SchemaWrite<ProtocolConfig, Src = T> + ?Sized,
{
    out.clear();
    let writer = WriteAdapter::new(BytesMutWriter { inner: out });
    if let Err(err) = wincode::config::serialize_into(writer, value, protocol_config()) {
        out.clear();
        return Err(err.into());
    }
    Ok(())
}

pub fn encode<T>(value: &T) -> KvResult<Bytes>
where
    T: SchemaWrite<ProtocolConfig, Src = T> + ?Sized,
{
    let mut out = BytesMut::new();
    encode_into(value, &mut out)?;
    Ok(out.freeze())
}

pub fn decode<'buf, T>(frame: &'buf [u8]) -> KvResult<T>
where
    T: SchemaRead<'buf, ProtocolConfig, Dst = T>,
{
    if frame.is_empty() {
        return Err(KvError::Protocol("empty frame"));
    }
    if frame.len() > MAX_PROTOCOL_FRAME_BYTES {
        return Err(KvError::Protocol("frame exceeds protocol limit"));
    }

    wincode::config::deserialize_exact(frame, protocol_config()).map_err(KvError::from)
}

const fn protocol_config() -> ProtocolConfig {
    Configuration::<true, MAX_PROTOCOL_FRAME_BYTES>::new()
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]
    use std::io::Write;

    use bytes::Bytes;
    use bytes::BytesMut;
    use wincode::{SchemaRead, SchemaWrite};

    use super::{BytesMutWriter, MAX_PROTOCOL_FRAME_BYTES, decode, encode, encode_into};

    #[cfg(not(miri))]
    use proptest::prelude::*;

    #[derive(Debug, SchemaWrite, SchemaRead, PartialEq)]
    struct Msg {
        key: Bytes,
        value: Bytes,
    }

    #[cfg(not(miri))]
    proptest! {
        #[test]
        fn random_payload_never_panics(input in proptest::collection::vec(any::<u8>(), 0..4096)) {
            drop(decode::<Msg>(&input));
        }
    }

    #[cfg(miri)]
    #[test]
    fn random_payload_never_panics_miri_smoke() {
        let input = vec![0u8; 32];
        drop(decode::<Msg>(&input));
    }

    #[test]
    fn roundtrip() -> Result<(), Box<dyn std::error::Error>> {
        let msg = Msg {
            key: Bytes::from_static(b"k"),
            value: Bytes::from_static(b"v"),
        };
        let encoded = encode(&msg)?;
        let decoded: Msg = decode(encoded.as_ref())?;
        assert_eq!(decoded, msg);
        Ok(())
    }

    #[test]
    fn writer_flush_and_oversized_encoding_are_bounded() {
        let mut bytes = BytesMut::new();
        let mut writer = BytesMutWriter { inner: &mut bytes };
        writer.flush().expect("in-memory flush");

        let oversized = vec![0_u8; MAX_PROTOCOL_FRAME_BYTES + 1];
        assert!(encode_into(&oversized, &mut bytes).is_err());
        assert!(bytes.is_empty());

        bytes.resize(MAX_PROTOCOL_FRAME_BYTES, 0);
        let mut full_writer = BytesMutWriter { inner: &mut bytes };
        assert!(full_writer.write(&[1]).is_err());
        assert_eq!(bytes.len(), MAX_PROTOCOL_FRAME_BYTES);
    }
}
