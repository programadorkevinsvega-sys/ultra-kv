use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::application::engine::EngineValue;
use crate::infrastructure::protocol::{
    V2_MAX_PIPELINE_BYTES, V2_MAX_PIPELINE_OPS, V2_RESPONSE_HEADER_BYTES, V2_SET_PREFIX_BYTES,
    V2Opcode, V2RequestMode, V2Status, append_v2_request_header, append_v2_set_payload,
    try_decode_v2_response_header,
};
use crate::interfaces::dto::engine_messages::{EngineErrorCode, EngineRequest, EngineResponse};
use crate::interfaces::dto::messages::DetailedEngineStats;
use crate::interfaces::dto::v2_wire::{
    decode_v2_detailed_stats_payload, decode_v2_error_payload, decode_v2_stats_payload,
};
use crate::shared::engine_target::EngineTarget;
use crate::shared::error::{KvError, KvResult};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EngineStatsResponse {
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub promotions: u64,
    pub disk_reads: u64,
    pub disk_writes: u64,
    pub items: usize,
}

pub struct KvClient {
    stream: TcpStream,
    target: EngineTarget,
    request_mode: V2RequestMode,
    next_request_id: u64,
    read_buffer: BytesMut,
    write_buffer: BytesMut,
    pending_request_ids: Vec<u64>,
    usable: bool,
}

#[derive(Clone, Copy)]
enum V2RequestRef<'request> {
    Ping,
    Get(&'request [u8]),
    Set {
        key: &'request [u8],
        value: &'request [u8],
        ttl_ms: Option<u64>,
    },
    Del(&'request [u8]),
    Exists(&'request [u8]),
    Stats,
    DetailedStats,
}

impl V2RequestRef<'_> {
    const fn opcode(self) -> V2Opcode {
        match self {
            Self::Ping => V2Opcode::Ping,
            Self::Get(_) => V2Opcode::Get,
            Self::Set { .. } => V2Opcode::Set,
            Self::Del(_) => V2Opcode::Del,
            Self::Exists(_) => V2Opcode::Exists,
            Self::Stats => V2Opcode::Stats,
            Self::DetailedStats => V2Opcode::DetailedStats,
        }
    }
}

impl<'request> From<&'request EngineRequest> for V2RequestRef<'request> {
    fn from(request: &'request EngineRequest) -> Self {
        match request {
            EngineRequest::Ping => Self::Ping,
            EngineRequest::Get { key } => Self::Get(key),
            EngineRequest::Set { key, value, ttl_ms } => Self::Set {
                key,
                value,
                ttl_ms: *ttl_ms,
            },
            EngineRequest::Del { key } => Self::Del(key),
            EngineRequest::Exists { key } => Self::Exists(key),
            EngineRequest::Stats => Self::Stats,
            EngineRequest::DetailedStats => Self::DetailedStats,
        }
    }
}

impl KvClient {
    pub async fn connect(addr: &str, target: EngineTarget) -> KvResult<Self> {
        Self::connect_with_mode(addr, target, V2RequestMode::Direct).await
    }

    pub async fn connect_gateway(addr: &str, target: EngineTarget) -> KvResult<Self> {
        Self::connect_with_mode(addr, target, V2RequestMode::Gateway(target)).await
    }

    async fn connect_with_mode(
        addr: &str,
        target: EngineTarget,
        request_mode: V2RequestMode,
    ) -> KvResult<Self> {
        let stream = TcpStream::connect(addr).await?;
        stream.set_nodelay(true)?;
        Ok(Self {
            stream,
            target,
            request_mode,
            next_request_id: 1,
            read_buffer: BytesMut::with_capacity(8 * 1024),
            write_buffer: BytesMut::with_capacity(8 * 1024),
            pending_request_ids: Vec::new(),
            usable: true,
        })
    }

    pub fn target(&self) -> EngineTarget {
        self.target
    }

    pub async fn ping(&mut self) -> KvResult<()> {
        parse_ping_response(self.send_ref(V2RequestRef::Ping).await?)
    }

    pub async fn set(&mut self, key: Bytes, value: Bytes, ttl_ms: Option<u64>) -> KvResult<()> {
        self.set_ref(&key, &value, ttl_ms).await
    }

    pub(crate) async fn set_ref(
        &mut self,
        key: &[u8],
        value: &[u8],
        ttl_ms: Option<u64>,
    ) -> KvResult<()> {
        parse_ack_response(
            self.send_ref(V2RequestRef::Set { key, value, ttl_ms })
                .await?,
            "set",
        )
    }

    pub async fn get(&mut self, key: Bytes) -> KvResult<Option<Bytes>> {
        self.get_ref(&key).await
    }

    pub(crate) async fn get_ref(&mut self, key: &[u8]) -> KvResult<Option<Bytes>> {
        parse_get_response(self.send_ref(V2RequestRef::Get(key)).await?)
    }

    pub async fn del(&mut self, key: Bytes) -> KvResult<bool> {
        self.del_ref(&key).await
    }

    pub(crate) async fn del_ref(&mut self, key: &[u8]) -> KvResult<bool> {
        parse_del_response(self.send_ref(V2RequestRef::Del(key)).await?)
    }

    pub async fn exists(&mut self, key: Bytes) -> KvResult<bool> {
        self.exists_ref(&key).await
    }

    pub(crate) async fn exists_ref(&mut self, key: &[u8]) -> KvResult<bool> {
        parse_exists_response(self.send_ref(V2RequestRef::Exists(key)).await?)
    }

    pub async fn stats(&mut self) -> KvResult<EngineStatsResponse> {
        parse_stats_response(self.send_ref(V2RequestRef::Stats).await?)
    }

    pub async fn detailed_stats(&mut self) -> KvResult<DetailedEngineStats> {
        parse_detailed_stats_response(self.send_ref(V2RequestRef::DetailedStats).await?)
    }

    pub async fn execute_pipeline(
        &mut self,
        requests: &[EngineRequest],
        responses: &mut Vec<EngineResponse>,
    ) -> KvResult<()> {
        self.ensure_usable()?;
        responses.clear();
        if requests.is_empty() {
            return Err(KvError::InvalidRequest("v2 pipeline must not be empty"));
        }
        if requests.len() > V2_MAX_PIPELINE_OPS {
            return Err(KvError::InvalidRequest(
                "v2 pipeline exceeds the operation limit",
            ));
        }

        self.write_buffer.clear();
        self.pending_request_ids.clear();
        self.pending_request_ids.reserve(requests.len());
        for request in requests {
            let request_id = take_request_id(&mut self.next_request_id)?;
            append_request_frame(
                &mut self.write_buffer,
                self.request_mode,
                request_id,
                request.into(),
            )?;
            if self.write_buffer.len() > V2_MAX_PIPELINE_BYTES {
                let actual = self.write_buffer.len();
                self.write_buffer.clear();
                self.pending_request_ids.clear();
                return Err(KvError::ProtocolPipelineTooLarge {
                    actual,
                    maximum: V2_MAX_PIPELINE_BYTES,
                });
            }
            self.pending_request_ids.push(request_id);
        }

        if let Err(error) = self.stream.write_all(&self.write_buffer).await {
            self.mark_unusable();
            return Err(KvError::Io(error));
        }
        self.write_buffer.clear();
        responses.reserve(requests.len());
        self.pending_request_ids.reverse();
        for request in requests {
            let Some(request_id) = self.pending_request_ids.pop() else {
                self.mark_unusable();
                responses.clear();
                return Err(KvError::Protocol(
                    "native v2 pipeline lost request correlation state",
                ));
            };
            match self
                .receive_response(request_id, V2RequestRef::from(request).opcode())
                .await
            {
                Ok(response) => responses.push(response),
                Err(error) => {
                    self.mark_unusable();
                    responses.clear();
                    return Err(error);
                }
            }
        }
        self.pending_request_ids.clear();
        Ok(())
    }

    async fn send_ref(&mut self, request: V2RequestRef<'_>) -> KvResult<EngineResponse> {
        self.ensure_usable()?;
        let result = self.send_inner(request).await;
        if result.as_ref().is_err_and(connection_is_broken) {
            self.mark_unusable();
        }
        result
    }

    async fn send_inner(&mut self, request: V2RequestRef<'_>) -> KvResult<EngineResponse> {
        let request_id = take_request_id(&mut self.next_request_id)?;
        self.write_buffer.clear();
        append_request_frame(
            &mut self.write_buffer,
            self.request_mode,
            request_id,
            request,
        )?;
        self.stream.write_all(&self.write_buffer).await?;
        self.write_buffer.clear();
        self.receive_response(request_id, request.opcode()).await
    }

    async fn receive_response(
        &mut self,
        expected_request_id: u64,
        opcode: V2Opcode,
    ) -> KvResult<EngineResponse> {
        loop {
            if let Some(header) = try_decode_v2_response_header(&self.read_buffer)?
                && header.frame_len <= self.read_buffer.len()
            {
                if header.request_id != expected_request_id {
                    return Err(KvError::ProtocolResponseRequestIdMismatch {
                        expected: expected_request_id,
                        actual: header.request_id,
                    });
                }
                let frame = self.read_buffer.split_to(header.frame_len).freeze();
                let payload = frame.slice(V2_RESPONSE_HEADER_BYTES..);
                return decode_response(opcode, header.status, payload);
            }
            if self.stream.read_buf(&mut self.read_buffer).await? == 0 {
                return Err(KvError::Closed);
            }
        }
    }

    fn ensure_usable(&self) -> KvResult<()> {
        if self.usable {
            Ok(())
        } else {
            Err(KvError::Closed)
        }
    }

    fn mark_unusable(&mut self) {
        self.usable = false;
        self.write_buffer.clear();
        self.pending_request_ids.clear();
    }
}

fn connection_is_broken(error: &KvError) -> bool {
    !matches!(
        error,
        KvError::RemoteEngine { .. }
            | KvError::InvalidRequest(_)
            | KvError::ClientPoolSaturated { .. }
    )
}

fn append_request_frame(
    output: &mut BytesMut,
    mode: V2RequestMode,
    request_id: u64,
    request: V2RequestRef<'_>,
) -> KvResult<()> {
    match request {
        V2RequestRef::Ping => append_empty_request(output, mode, V2Opcode::Ping, request_id),
        V2RequestRef::Get(key) => append_key_request(output, mode, V2Opcode::Get, request_id, key),
        V2RequestRef::Set { key, value, ttl_ms } => {
            let payload_len = V2_SET_PREFIX_BYTES
                .checked_add(key.len())
                .and_then(|len| len.checked_add(value.len()))
                .ok_or(KvError::Protocol("native v2 SET payload length overflow"))?;
            append_v2_request_header(output, mode, V2Opcode::Set, request_id, payload_len)?;
            append_v2_set_payload(output, key, value, ttl_ms)?;
            Ok(())
        }
        V2RequestRef::Del(key) => append_key_request(output, mode, V2Opcode::Del, request_id, key),
        V2RequestRef::Exists(key) => {
            append_key_request(output, mode, V2Opcode::Exists, request_id, key)
        }
        V2RequestRef::Stats => append_empty_request(output, mode, V2Opcode::Stats, request_id),
        V2RequestRef::DetailedStats => {
            append_empty_request(output, mode, V2Opcode::DetailedStats, request_id)
        }
    }
}

fn append_empty_request(
    output: &mut BytesMut,
    mode: V2RequestMode,
    opcode: V2Opcode,
    request_id: u64,
) -> KvResult<()> {
    append_v2_request_header(output, mode, opcode, request_id, 0)
}

fn append_key_request(
    output: &mut BytesMut,
    mode: V2RequestMode,
    opcode: V2Opcode,
    request_id: u64,
    key: &[u8],
) -> KvResult<()> {
    append_v2_request_header(output, mode, opcode, request_id, key.len())?;
    output.extend_from_slice(key);
    Ok(())
}

fn decode_response(opcode: V2Opcode, status: V2Status, payload: Bytes) -> KvResult<EngineResponse> {
    if status == V2Status::Error {
        return Err(decode_v2_error_payload(&payload)?);
    }
    match (opcode, status) {
        (V2Opcode::Ping, V2Status::Ok) if payload.is_empty() => Ok(EngineResponse::Pong),
        (V2Opcode::Set, V2Status::Ok) if payload.is_empty() => Ok(EngineResponse::Ack),
        (V2Opcode::Get, V2Status::NotFound) if payload.is_empty() => {
            Ok(EngineResponse::Value { value: None })
        }
        (V2Opcode::Get, V2Status::Value) => Ok(EngineResponse::Value {
            value: Some(payload.into()),
        }),
        (V2Opcode::Del, V2Status::True) if payload.is_empty() => {
            Ok(EngineResponse::Deleted { existed: true })
        }
        (V2Opcode::Del, V2Status::False) if payload.is_empty() => {
            Ok(EngineResponse::Deleted { existed: false })
        }
        (V2Opcode::Exists, V2Status::True) if payload.is_empty() => {
            Ok(EngineResponse::Exists { exists: true })
        }
        (V2Opcode::Exists, V2Status::False) if payload.is_empty() => {
            Ok(EngineResponse::Exists { exists: false })
        }
        (V2Opcode::Stats, V2Status::Stats) => {
            let (hits, misses, items) = decode_v2_stats_payload(&payload)?;
            Ok(EngineResponse::Stats {
                hits,
                misses,
                items,
            })
        }
        (V2Opcode::DetailedStats, V2Status::DetailedStats) => Ok(EngineResponse::DetailedStats {
            stats: Box::new(decode_v2_detailed_stats_payload(&payload)?),
        }),
        _ => Err(KvError::Protocol(
            "unexpected native v2 response for operation",
        )),
    }
}

fn take_request_id(next_request_id: &mut u64) -> KvResult<u64> {
    let request_id = *next_request_id;
    if request_id == 0 {
        return Err(KvError::ProtocolRequestIdExhausted);
    }
    *next_request_id = request_id.wrapping_add(1);
    Ok(request_id)
}

fn parse_ping_response(response: EngineResponse) -> KvResult<()> {
    match response {
        EngineResponse::Pong => Ok(()),
        EngineResponse::Error { code, message } => remote_error(code, message),
        _ => Err(KvError::Protocol("unexpected engine response for ping")),
    }
}

fn parse_ack_response(response: EngineResponse, operation: &'static str) -> KvResult<()> {
    match response {
        EngineResponse::Ack => Ok(()),
        EngineResponse::Error { code, message } => remote_error(code, message),
        _ if operation == "set" => Err(KvError::Protocol("unexpected engine response for set")),
        _ => Err(KvError::Protocol("unexpected engine acknowledgement")),
    }
}

fn parse_get_response(response: EngineResponse) -> KvResult<Option<Bytes>> {
    match response {
        EngineResponse::Value { value } => Ok(value.map(EngineValue::into_bytes)),
        EngineResponse::Error { code, message } => remote_error(code, message),
        _ => Err(KvError::Protocol("unexpected engine response for get")),
    }
}

fn parse_del_response(response: EngineResponse) -> KvResult<bool> {
    match response {
        EngineResponse::Deleted { existed } => Ok(existed),
        EngineResponse::Error { code, message } => remote_error(code, message),
        _ => Err(KvError::Protocol("unexpected engine response for del")),
    }
}

fn parse_exists_response(response: EngineResponse) -> KvResult<bool> {
    match response {
        EngineResponse::Exists { exists } => Ok(exists),
        EngineResponse::Error { code, message } => remote_error(code, message),
        _ => Err(KvError::Protocol("unexpected engine response for exists")),
    }
}

fn parse_stats_response(response: EngineResponse) -> KvResult<EngineStatsResponse> {
    match response {
        EngineResponse::Stats {
            hits,
            misses,
            items,
        } => Ok(EngineStatsResponse {
            hits,
            misses,
            items,
            ..EngineStatsResponse::default()
        }),
        EngineResponse::Error { code, message } => remote_error(code, message),
        _ => Err(KvError::Protocol("unexpected engine response for stats")),
    }
}

fn parse_detailed_stats_response(response: EngineResponse) -> KvResult<DetailedEngineStats> {
    match response {
        EngineResponse::DetailedStats { stats } => Ok(*stats),
        EngineResponse::Error { code, message } => remote_error(code, message),
        _ => Err(KvError::Protocol(
            "unexpected engine response for detailed_stats",
        )),
    }
}

fn remote_error<T>(code: EngineErrorCode, message: String) -> KvResult<T> {
    Err(KvError::RemoteEngine {
        code: code.as_u16(),
        message,
    })
}

#[cfg(test)]
mod tests {
    use bytes::{Bytes, BytesMut};
    use tokio::net::TcpListener;

    use super::{
        KvClient, V2RequestRef, append_request_frame, decode_response, parse_ack_response,
        parse_del_response, parse_detailed_stats_response, parse_exists_response,
        parse_get_response, parse_ping_response, parse_stats_response, take_request_id,
    };
    use crate::infrastructure::protocol::{
        V2Opcode, V2RequestMode, V2Status, try_decode_v2_request_header,
    };
    use crate::interfaces::dto::engine_messages::{EngineErrorCode, EngineRequest, EngineResponse};
    use crate::interfaces::dto::messages::DetailedEngineStats;
    use crate::shared::engine_target::EngineTarget;
    use crate::shared::error::KvError;

    #[tokio::test]
    async fn direct_and_gateway_connections_enable_tcp_nodelay_and_select_wire_mode() {
        for gateway in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
            let endpoint = listener.local_addr().expect("address").to_string();
            let (client, accepted) = tokio::join!(
                async {
                    if gateway {
                        KvClient::connect_gateway(&endpoint, EngineTarget::Hot).await
                    } else {
                        KvClient::connect(&endpoint, EngineTarget::Hot).await
                    }
                },
                listener.accept()
            );
            let client = client.expect("connect client");
            let (accepted, _) = accepted.expect("accept client");
            assert!(client.stream.nodelay().expect("TCP_NODELAY"));
            assert_eq!(
                client.request_mode,
                if gateway {
                    V2RequestMode::Gateway(EngineTarget::Hot)
                } else {
                    V2RequestMode::Direct
                }
            );
            drop(accepted);
        }
    }

    #[test]
    fn request_encoder_uses_raw_key_and_no_target_on_direct_endpoints() {
        let request = EngineRequest::Get {
            key: Bytes::from_static(b"key"),
        };
        let mut output = BytesMut::new();
        append_request_frame(
            &mut output,
            V2RequestMode::Direct,
            7,
            V2RequestRef::from(&request),
        )
        .expect("GET");
        let header = try_decode_v2_request_header(&output, V2RequestMode::Direct)
            .expect("decode")
            .expect("header");
        assert_eq!(header.target, None);
        assert_eq!(header.opcode, V2Opcode::Get);
        assert_eq!(&output[header.frame_len - 3..], b"key");
    }

    #[test]
    fn request_id_sequence_uses_the_last_value_then_fails_closed() {
        let mut next = 1;
        assert_eq!(take_request_id(&mut next).expect("first ID"), 1);
        next = u64::MAX;
        assert_eq!(take_request_id(&mut next).expect("last ID"), u64::MAX);
        assert!(matches!(
            take_request_id(&mut next),
            Err(KvError::ProtocolRequestIdExhausted)
        ));
    }

    #[test]
    fn v2_response_decoder_maps_status_without_wincode() {
        assert_eq!(
            decode_response(V2Opcode::Get, V2Status::NotFound, Bytes::new(),).expect("miss"),
            EngineResponse::Value { value: None }
        );
        assert!(
            decode_response(V2Opcode::Ping, V2Status::Value, Bytes::from_static(b"bad")).is_err()
        );
    }

    fn assert_remote_error<T>(result: Result<T, KvError>) {
        assert!(matches!(
            result,
            Err(KvError::RemoteEngine { code: 2, ref message }) if message == "unavailable"
        ));
    }

    #[test]
    fn public_response_parsers_preserve_compatibility() {
        let remote = || EngineResponse::Error {
            code: EngineErrorCode::ENGINE_UNAVAILABLE,
            message: String::from("unavailable"),
        };
        assert!(parse_ping_response(EngineResponse::Pong).is_ok());
        assert_remote_error(parse_ping_response(remote()));
        assert!(parse_ack_response(EngineResponse::Ack, "set").is_ok());
        assert!(parse_get_response(EngineResponse::Value { value: None }).is_ok());
        assert!(parse_del_response(EngineResponse::Deleted { existed: true }).expect("del"));
        assert!(parse_exists_response(EngineResponse::Exists { exists: true }).expect("exists"));
        assert!(
            parse_stats_response(EngineResponse::Stats {
                hits: 1,
                misses: 2,
                items: 3
            })
            .is_ok()
        );
        assert!(
            parse_detailed_stats_response(EngineResponse::DetailedStats {
                stats: Box::new(DetailedEngineStats::default())
            })
            .is_ok()
        );
    }
}
