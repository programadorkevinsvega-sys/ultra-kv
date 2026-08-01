use bytes::{Bytes, BytesMut};
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio_util::codec::{Framed, LengthDelimitedCodec};

use crate::application::engine::EngineValue;
use crate::domain::entities::storage::StorageClass;
use crate::infrastructure::protocol::{MAX_PROTOCOL_FRAME_BYTES, decode, encode_into};
use crate::interfaces::dto::messages::{DetailedEngineStats, Request, Response};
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
    out_buffer: BytesMut,
}

impl KvClient {
    pub async fn connect(addr: &str) -> KvResult<Self> {
        let stream = TcpStream::connect(addr).await?;
        let codec = LengthDelimitedCodec::builder()
            .max_frame_length(MAX_PROTOCOL_FRAME_BYTES)
            .new_codec();
        Ok(Self {
            framed: Framed::new(stream, codec),
            out_buffer: BytesMut::with_capacity(2048),
        })
    }

    pub async fn ping(&mut self) -> KvResult<()> {
        parse_ping_response(self.send(Request::Ping).await?)
    }

    pub async fn set(
        &mut self,
        key: Bytes,
        value: Bytes,
        ttl_ms: Option<u64>,
        class: StorageClass,
    ) -> KvResult<()> {
        parse_ack_response(
            self.send(Request::Set {
                key,
                value,
                ttl_ms,
                class,
            })
            .await?,
            "set",
        )
    }

    pub async fn get(&mut self, key: Bytes) -> KvResult<Option<Bytes>> {
        parse_get_response(self.send(Request::Get { key }).await?)
    }

    pub async fn del(&mut self, key: Bytes) -> KvResult<bool> {
        parse_del_response(self.send(Request::Del { key }).await?)
    }

    pub async fn set_policy(&mut self, key: Bytes, class: StorageClass) -> KvResult<()> {
        parse_ack_response(
            self.send(Request::SetPolicy { key, class }).await?,
            "set_policy",
        )
    }

    pub async fn stats(&mut self) -> KvResult<EngineStatsResponse> {
        parse_stats_response(self.send(Request::Stats).await?)
    }

    pub async fn detailed_stats(&mut self) -> KvResult<DetailedEngineStats> {
        parse_detailed_stats_response(self.send(Request::DetailedStats).await?)
    }

    async fn send(&mut self, request: Request) -> KvResult<Response> {
        encode_into(&request, &mut self.out_buffer)?;
        let payload = self.out_buffer.split().freeze();
        self.framed.send(payload).await.map_err(KvError::Io)?;

        let response_frame = self.framed.next().await.ok_or(KvError::Closed)??;
        decode::<Response>(response_frame.as_ref())
    }
}

fn parse_ping_response(response: Response) -> KvResult<()> {
    match response {
        Response::Pong => Ok(()),
        Response::Error { message } => Err(KvError::Message(message)),
        _ => Err(KvError::Protocol("unexpected response for ping")),
    }
}

fn parse_ack_response(response: Response, operation: &'static str) -> KvResult<()> {
    match response {
        Response::Ack => Ok(()),
        Response::Error { message } => Err(KvError::Message(message)),
        _ if operation == "set" => Err(KvError::Protocol("unexpected response for set")),
        _ => Err(KvError::Protocol("unexpected response for set_policy")),
    }
}

fn parse_get_response(response: Response) -> KvResult<Option<Bytes>> {
    match response {
        Response::Value { value } => Ok(value.map(EngineValue::into_bytes)),
        Response::Error { message } => Err(KvError::Message(message)),
        _ => Err(KvError::Protocol("unexpected response for get")),
    }
}

fn parse_del_response(response: Response) -> KvResult<bool> {
    match response {
        Response::Deleted { existed } => Ok(existed),
        Response::Error { message } => Err(KvError::Message(message)),
        _ => Err(KvError::Protocol("unexpected response for del")),
    }
}

fn parse_stats_response(response: Response) -> KvResult<EngineStatsResponse> {
    match response {
        Response::Stats {
            hits,
            misses,
            evictions,
            promotions,
            disk_reads,
            disk_writes,
            items,
        } => Ok(EngineStatsResponse {
            hits,
            misses,
            evictions,
            promotions,
            disk_reads,
            disk_writes,
            items,
        }),
        Response::Error { message } => Err(KvError::Message(message)),
        _ => Err(KvError::Protocol("unexpected response for stats")),
    }
}

fn parse_detailed_stats_response(response: Response) -> KvResult<DetailedEngineStats> {
    match response {
        Response::DetailedStats { stats } => Ok(stats),
        Response::Error { message } => Err(KvError::Message(message)),
        _ => Err(KvError::Protocol("unexpected response for detailed_stats")),
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]
    #[cfg(unix)]
    use std::os::fd::AsRawFd;

    use bytes::Bytes;
    use futures_util::StreamExt;
    use tokio::net::TcpListener;
    #[cfg(unix)]
    use tokio::sync::oneshot;
    use tokio::task::JoinHandle;
    use tokio_util::codec::{Framed, LengthDelimitedCodec};

    use super::{
        KvClient, parse_ack_response, parse_del_response, parse_detailed_stats_response,
        parse_get_response, parse_ping_response, parse_stats_response,
    };
    use crate::domain::entities::storage::StorageClass;
    use crate::infrastructure::protocol::MAX_PROTOCOL_FRAME_BYTES;
    use crate::interfaces::dto::messages::{DetailedEngineStats, Response};
    #[cfg(unix)]
    use crate::shared::error::KvError;

    #[test]
    fn every_sdk_response_parser_handles_success_remote_error_and_wrong_variant() {
        assert!(parse_ping_response(Response::Pong).is_ok());
        assert!(parse_ping_response(remote_error()).is_err());
        assert!(parse_ping_response(Response::Ack).is_err());

        for operation in ["set", "set_policy"] {
            assert!(parse_ack_response(Response::Ack, operation).is_ok());
            assert!(parse_ack_response(remote_error(), operation).is_err());
            assert!(parse_ack_response(Response::Pong, operation).is_err());
        }

        assert_eq!(
            parse_get_response(Response::Value {
                value: Some(Bytes::from_static(b"value").into()),
            })
            .expect("get response"),
            Some(Bytes::from_static(b"value"))
        );
        assert!(parse_get_response(remote_error()).is_err());
        assert!(parse_get_response(Response::Pong).is_err());

        assert!(parse_del_response(Response::Deleted { existed: true }).expect("delete response"));
        assert!(parse_del_response(remote_error()).is_err());
        assert!(parse_del_response(Response::Pong).is_err());

        let stats = Response::Stats {
            hits: 1,
            misses: 2,
            evictions: 3,
            promotions: 4,
            disk_reads: 5,
            disk_writes: 6,
            items: 7,
        };
        assert_eq!(
            parse_stats_response(stats).expect("stats response").items,
            7
        );
        assert!(parse_stats_response(remote_error()).is_err());
        assert!(parse_stats_response(Response::Pong).is_err());

        let detailed = DetailedEngineStats::default();
        assert!(parse_detailed_stats_response(Response::DetailedStats { stats: detailed }).is_ok());
        assert!(parse_detailed_stats_response(remote_error()).is_err());
        assert!(parse_detailed_stats_response(Response::Pong).is_err());
    }

    #[tokio::test]
    async fn every_sdk_operation_propagates_closed_transport_and_encoding_failures()
    -> Result<(), Box<dyn std::error::Error>> {
        let (mut client, server) = client_closed_after_one_request().await?;
        assert!(client.ping().await.is_err());
        server.await?;
        assert!(client.ping().await.is_err());
        assert!(
            client
                .set(
                    Bytes::new(),
                    Bytes::from(vec![0_u8; MAX_PROTOCOL_FRAME_BYTES + 1]),
                    None,
                    StorageClass::Hot,
                )
                .await
                .is_err()
        );

        let (mut client, server) = client_closed_after_one_request().await?;
        assert!(client.get(Bytes::from_static(b"key")).await.is_err());
        server.await?;

        let (mut client, server) = client_closed_after_one_request().await?;
        assert!(client.del(Bytes::from_static(b"key")).await.is_err());
        server.await?;

        let (mut client, server) = client_closed_after_one_request().await?;
        assert!(
            client
                .set_policy(Bytes::from_static(b"key"), StorageClass::Cold)
                .await
                .is_err()
        );
        server.await?;

        let (mut client, server) = client_closed_after_one_request().await?;
        assert!(client.stats().await.is_err());
        server.await?;

        let (mut client, server) = client_closed_after_one_request().await?;
        assert!(client.detailed_stats().await.is_err());
        server.await?;

        #[cfg(unix)]
        {
            let (mut client, server) = client_reset_by_peer().await?;
            let mut observed_send_error = false;
            for _ in 0..8 {
                if matches!(client.ping().await, Err(KvError::Io(_))) {
                    observed_send_error = true;
                    break;
                }
                tokio::task::yield_now().await;
            }
            assert!(
                observed_send_error,
                "TCP reset must reach the SDK send path"
            );
            server.await?;
        }
        Ok(())
    }

    async fn client_closed_after_one_request()
    -> Result<(KvClient, JoinHandle<()>), Box<dyn std::error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?.to_string();
        let server = tokio::spawn(async move {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let mut framed = Framed::new(stream, LengthDelimitedCodec::new());
            let _ = framed.next().await;
        });
        Ok((KvClient::connect(address.as_str()).await?, server))
    }

    #[cfg(unix)]
    async fn client_reset_by_peer() -> Result<(KvClient, JoinHandle<()>), Box<dyn std::error::Error>>
    {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?.to_string();
        let (reset_tx, reset_rx) = oneshot::channel();
        let server = tokio::spawn(async move {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let linger = libc::linger {
                l_onoff: 1,
                l_linger: 0,
            };
            // SAFETY: `stream` owns a live socket fd and `linger` has the exact
            // layout/size required by SO_LINGER for the duration of this call.
            let result = unsafe {
                libc::setsockopt(
                    stream.as_raw_fd(),
                    libc::SOL_SOCKET,
                    libc::SO_LINGER,
                    std::ptr::from_ref(&linger).cast(),
                    std::mem::size_of::<libc::linger>() as libc::socklen_t,
                )
            };
            assert_eq!(result, 0, "configure TCP reset fixture");
            drop(stream);
            let _ = reset_tx.send(());
        });
        let client = KvClient::connect(address.as_str()).await?;
        reset_rx.await?;
        Ok((client, server))
    }

    fn remote_error() -> Response {
        Response::Error {
            message: "remote failure".to_string(),
        }
    }
}
