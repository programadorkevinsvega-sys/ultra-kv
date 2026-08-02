use std::mem::size_of;

use bytes::{Bytes, BytesMut};
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio_util::codec::{Framed, LengthDelimitedCodec};

use crate::application::engine::EngineValue;
use crate::infrastructure::protocol::{
    MAX_PROTOCOL_FRAME_BYTES, V1_MAX_PIPELINE_BYTES, V1_MAX_PIPELINE_OPS, decode,
    decode_v1_envelope, encode_into, encode_v1_envelope,
};
use crate::interfaces::dto::engine_messages::{EngineErrorCode, EngineRequest, EngineResponse};
use crate::interfaces::dto::messages::DetailedEngineStats;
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
    framed: Framed<TcpStream, LengthDelimitedCodec>,
    target: EngineTarget,
    next_request_id: u64,
    payload_buffer: BytesMut,
    frame_buffer: BytesMut,
    pending_request_ids: Vec<u64>,
    usable: bool,
}

impl KvClient {
    pub async fn connect(addr: &str, target: EngineTarget) -> KvResult<Self> {
        let stream = TcpStream::connect(addr).await?;
        stream.set_nodelay(true)?;
        let codec = LengthDelimitedCodec::builder()
            .max_frame_length(MAX_PROTOCOL_FRAME_BYTES)
            .new_codec();
        Ok(Self {
            framed: Framed::new(stream, codec),
            target,
            next_request_id: 1,
            payload_buffer: BytesMut::with_capacity(2_048),
            frame_buffer: BytesMut::with_capacity(2_048),
            pending_request_ids: Vec::new(),
            usable: true,
        })
    }

    pub fn target(&self) -> EngineTarget {
        self.target
    }

    pub async fn ping(&mut self) -> KvResult<()> {
        parse_ping_response(self.send(EngineRequest::Ping).await?)
    }

    pub async fn set(&mut self, key: Bytes, value: Bytes, ttl_ms: Option<u64>) -> KvResult<()> {
        parse_ack_response(
            self.send(EngineRequest::Set { key, value, ttl_ms }).await?,
            "set",
        )
    }

    pub async fn get(&mut self, key: Bytes) -> KvResult<Option<Bytes>> {
        parse_get_response(self.send(EngineRequest::Get { key }).await?)
    }

    pub async fn del(&mut self, key: Bytes) -> KvResult<bool> {
        parse_del_response(self.send(EngineRequest::Del { key }).await?)
    }

    pub async fn exists(&mut self, key: Bytes) -> KvResult<bool> {
        parse_exists_response(self.send(EngineRequest::Exists { key }).await?)
    }

    pub async fn stats(&mut self) -> KvResult<EngineStatsResponse> {
        parse_stats_response(self.send(EngineRequest::Stats).await?)
    }

    pub async fn detailed_stats(&mut self) -> KvResult<DetailedEngineStats> {
        parse_detailed_stats_response(self.send(EngineRequest::DetailedStats).await?)
    }

    pub async fn execute_pipeline(
        &mut self,
        requests: &[EngineRequest],
        responses: &mut Vec<EngineResponse>,
    ) -> KvResult<()> {
        self.ensure_usable()?;
        responses.clear();
        if requests.is_empty() {
            return Err(KvError::InvalidRequest("v1 pipeline must not be empty"));
        }
        if requests.len() > V1_MAX_PIPELINE_OPS {
            return Err(KvError::InvalidRequest(
                "v1 pipeline exceeds the operation limit",
            ));
        }

        responses.reserve(requests.len());
        self.pending_request_ids.clear();
        self.pending_request_ids.reserve(requests.len());
        let initial_write_len = self.framed.write_buffer().len();
        let max_frame_bytes = self.framed.codec().max_frame_length();

        for request in requests {
            let request_id = match take_request_id(&mut self.next_request_id) {
                Ok(request_id) => request_id,
                Err(error) => {
                    self.framed.write_buffer_mut().truncate(initial_write_len);
                    self.pending_request_ids.clear();
                    return Err(error);
                }
            };
            let prepare_result = prepare_pipeline_frame(
                request,
                self.target,
                request_id,
                PipelineFrameBuffers {
                    payload: &mut self.payload_buffer,
                    frame: &mut self.frame_buffer,
                    write: self.framed.write_buffer_mut(),
                },
                PipelineFrameLimits {
                    max_frame_bytes,
                    initial_write_len,
                },
            );
            if let Err(error) = prepare_result {
                self.framed.write_buffer_mut().truncate(initial_write_len);
                self.pending_request_ids.clear();
                return Err(error);
            }
            self.pending_request_ids.push(request_id);
        }

        if let Err(error) = self.framed.flush().await {
            self.usable = false;
            self.pending_request_ids.clear();
            return Err(KvError::Io(error));
        }
        for index in 0..self.pending_request_ids.len() {
            let expected_request_id = self.pending_request_ids[index];
            let response = self.receive_response(expected_request_id).await;
            match response {
                Ok(response) => responses.push(response),
                Err(error) => {
                    self.usable = false;
                    self.pending_request_ids.clear();
                    responses.clear();
                    return Err(error);
                }
            }
        }
        self.pending_request_ids.clear();
        Ok(())
    }

    async fn send(&mut self, request: EngineRequest) -> KvResult<EngineResponse> {
        self.ensure_usable()?;
        let result = self.send_inner(request).await;
        if result.is_err() {
            self.usable = false;
        }
        result
    }

    async fn send_inner(&mut self, request: EngineRequest) -> KvResult<EngineResponse> {
        let request_id = take_request_id(&mut self.next_request_id)?;
        encode_into(&request, &mut self.payload_buffer)?;
        encode_v1_envelope(
            self.target,
            request_id,
            0,
            self.payload_buffer.as_ref(),
            &mut self.frame_buffer,
        )?;
        let frame = self.frame_buffer.split().freeze();
        self.framed.send(frame).await.map_err(KvError::Io)?;

        self.receive_response(request_id).await
    }

    async fn receive_response(&mut self, request_id: u64) -> KvResult<EngineResponse> {
        let response_frame = self.framed.next().await.ok_or(KvError::Closed)??;
        let envelope = decode_v1_envelope(response_frame.as_ref())?;
        validate_response_header(
            self.target,
            request_id,
            envelope.target,
            envelope.request_id,
        )?;
        decode::<EngineResponse>(envelope.payload)
    }

    fn ensure_usable(&self) -> KvResult<()> {
        if self.usable {
            Ok(())
        } else {
            Err(KvError::Closed)
        }
    }
}

struct PipelineFrameBuffers<'buffer> {
    payload: &'buffer mut BytesMut,
    frame: &'buffer mut BytesMut,
    write: &'buffer mut BytesMut,
}

struct PipelineFrameLimits {
    max_frame_bytes: usize,
    initial_write_len: usize,
}

fn prepare_pipeline_frame(
    request: &EngineRequest,
    target: EngineTarget,
    request_id: u64,
    buffers: PipelineFrameBuffers<'_>,
    limits: PipelineFrameLimits,
) -> KvResult<()> {
    encode_into(request, buffers.payload)?;
    encode_v1_envelope(
        target,
        request_id,
        0,
        buffers.payload.as_ref(),
        buffers.frame,
    )?;
    if buffers.frame.len() > limits.max_frame_bytes {
        return Err(KvError::ProtocolPayloadTooLarge {
            actual: buffers.frame.len(),
            maximum: limits.max_frame_bytes,
        });
    }
    let frame_length =
        u32::try_from(buffers.frame.len()).map_err(|_| KvError::ProtocolPayloadTooLarge {
            actual: buffers.frame.len(),
            maximum: u32::MAX as usize,
        })?;
    let encoded_frame_bytes = size_of::<u32>().saturating_add(buffers.frame.len());
    let pipeline_bytes = buffers
        .write
        .len()
        .saturating_sub(limits.initial_write_len)
        .saturating_add(encoded_frame_bytes);
    if pipeline_bytes > V1_MAX_PIPELINE_BYTES {
        return Err(KvError::ProtocolPipelineTooLarge {
            actual: pipeline_bytes,
            maximum: V1_MAX_PIPELINE_BYTES,
        });
    }
    buffers.write.reserve(encoded_frame_bytes);
    buffers.write.extend_from_slice(&frame_length.to_be_bytes());
    buffers.write.extend_from_slice(buffers.frame.as_ref());
    Ok(())
}

fn take_request_id(next_request_id: &mut u64) -> KvResult<u64> {
    let request_id = *next_request_id;
    if request_id == 0 {
        return Err(KvError::ProtocolRequestIdExhausted);
    }
    *next_request_id = request_id.wrapping_add(1);
    Ok(request_id)
}

fn validate_response_header(
    expected_target: EngineTarget,
    expected_request_id: u64,
    actual_target: EngineTarget,
    actual_request_id: u64,
) -> KvResult<()> {
    if actual_target != expected_target {
        return Err(KvError::ProtocolResponseTargetMismatch {
            expected: expected_target.as_u8(),
            actual: actual_target.as_u8(),
        });
    }
    if actual_request_id != expected_request_id {
        return Err(KvError::ProtocolResponseRequestIdMismatch {
            expected: expected_request_id,
            actual: actual_request_id,
        });
    }
    Ok(())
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
    use bytes::Bytes;
    use tokio::net::TcpListener;

    use super::{
        KvClient, parse_ack_response, parse_del_response, parse_detailed_stats_response,
        parse_exists_response, parse_get_response, parse_ping_response, parse_stats_response,
        take_request_id, validate_response_header,
    };
    use crate::interfaces::dto::engine_messages::{EngineErrorCode, EngineResponse};
    use crate::interfaces::dto::messages::DetailedEngineStats;
    use crate::shared::engine_target::EngineTarget;
    use crate::shared::error::KvError;

    fn assert_remote_error<T>(result: Result<T, KvError>) {
        assert!(matches!(
            result,
            Err(KvError::RemoteEngine { code: 2, ref message })
                if message == "unavailable"
        ));
    }

    fn assert_protocol_error<T>(result: Result<T, KvError>, expected: &'static str) {
        assert!(matches!(
            result,
            Err(KvError::Protocol(message)) if message == expected
        ));
    }

    #[tokio::test]
    async fn connect_enables_tcp_nodelay() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind client test listener");
        let address = listener.local_addr().expect("client test address");
        let endpoint = address.to_string();
        let (client, accepted) = tokio::join!(
            KvClient::connect(&endpoint, EngineTarget::Hot),
            listener.accept()
        );
        let client = client.expect("connect client");
        let (accepted, _) = accepted.expect("accept client");

        assert!(client.framed.get_ref().nodelay().expect("read TCP_NODELAY"));
        drop(accepted);
    }

    #[test]
    fn request_id_sequence_uses_the_last_value_then_fails_closed() {
        let mut next = 1;
        assert_eq!(take_request_id(&mut next).expect("first ID"), 1);
        assert_eq!(next, 2);

        next = u64::MAX;
        assert_eq!(take_request_id(&mut next).expect("last ID"), u64::MAX);
        assert_eq!(next, 0);
        assert!(matches!(
            take_request_id(&mut next),
            Err(KvError::ProtocolRequestIdExhausted)
        ));
    }

    #[test]
    fn response_header_rejects_target_and_request_id_mismatch() {
        assert!(validate_response_header(EngineTarget::Hot, 7, EngineTarget::Hot, 7).is_ok());
        assert!(matches!(
            validate_response_header(EngineTarget::Hot, 7, EngineTarget::Warm, 7),
            Err(KvError::ProtocolResponseTargetMismatch {
                expected: 1,
                actual: 2
            })
        ));
        assert!(matches!(
            validate_response_header(EngineTarget::Hot, 7, EngineTarget::Hot, 8),
            Err(KvError::ProtocolResponseRequestIdMismatch {
                expected: 7,
                actual: 8
            })
        ));
    }

    #[test]
    fn every_engine_response_parser_handles_success_error_and_wrong_variant() {
        let remote = || EngineResponse::Error {
            code: EngineErrorCode::ENGINE_UNAVAILABLE,
            message: String::from("unavailable"),
        };

        assert!(parse_ping_response(EngineResponse::Pong).is_ok());
        assert_remote_error(parse_ping_response(remote()));
        assert_protocol_error(
            parse_ping_response(EngineResponse::Ack),
            "unexpected engine response for ping",
        );

        assert!(parse_ack_response(EngineResponse::Ack, "set").is_ok());
        assert_remote_error(parse_ack_response(remote(), "set"));
        assert_protocol_error(
            parse_ack_response(EngineResponse::Pong, "set"),
            "unexpected engine response for set",
        );
        assert_protocol_error(
            parse_ack_response(EngineResponse::Pong, "other"),
            "unexpected engine acknowledgement",
        );

        assert_eq!(
            parse_get_response(EngineResponse::Value {
                value: Some(Bytes::from_static(b"value").into()),
            })
            .expect("get"),
            Some(Bytes::from_static(b"value"))
        );
        assert_remote_error(parse_get_response(remote()));
        assert_protocol_error(
            parse_get_response(EngineResponse::Pong),
            "unexpected engine response for get",
        );

        assert!(parse_del_response(EngineResponse::Deleted { existed: true }).expect("del"));
        assert_remote_error(parse_del_response(remote()));
        assert_protocol_error(
            parse_del_response(EngineResponse::Pong),
            "unexpected engine response for del",
        );

        assert!(!parse_exists_response(EngineResponse::Exists { exists: false }).expect("exists"));
        assert_remote_error(parse_exists_response(remote()));
        assert_protocol_error(
            parse_exists_response(EngineResponse::Pong),
            "unexpected engine response for exists",
        );

        let stats = parse_stats_response(EngineResponse::Stats {
            hits: 1,
            misses: 2,
            items: 3,
        })
        .expect("stats");
        assert_eq!((stats.hits, stats.misses, stats.items), (1, 2, 3));
        assert_remote_error(parse_stats_response(remote()));
        assert_protocol_error(
            parse_stats_response(EngineResponse::Pong),
            "unexpected engine response for stats",
        );

        assert!(
            parse_detailed_stats_response(EngineResponse::DetailedStats {
                stats: Box::new(DetailedEngineStats::default()),
            })
            .is_ok()
        );
        assert_remote_error(parse_detailed_stats_response(remote()));
        assert_protocol_error(
            parse_detailed_stats_response(EngineResponse::Pong),
            "unexpected engine response for detailed_stats",
        );
    }
}
