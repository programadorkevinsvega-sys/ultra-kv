#![cfg_attr(coverage_nightly, feature(coverage_attribute))]
#![cfg_attr(coverage_nightly, allow(unused_features))]

use bytes::Bytes;
use ultra_kv::EngineTarget;
use ultra_kv::sdk::client::KvClient;

const DEFAULT_ADDR: &str = "127.0.0.1:6380";
const DEFAULT_KEY_SUFFIX: &str = "default";
const PRIVATE_VALUE: &[u8] = b"telemetry-smoke-private-value";

struct SmokeConfig {
    addr: String,
    key_suffix: String,
}

impl SmokeConfig {
    fn from_args(mut args: impl Iterator<Item = String>) -> Result<Self, &'static str> {
        let addr = args.next().unwrap_or_else(|| DEFAULT_ADDR.to_string());
        let key_suffix = args
            .next()
            .unwrap_or_else(|| DEFAULT_KEY_SUFFIX.to_string());
        if args.next().is_some() {
            return Err("usage: telemetry_smoke [host:port] [key-suffix]");
        }
        Ok(Self { addr, key_suffix })
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    run_from_args(std::env::args().skip(1)).await
}

async fn run_from_args(
    args: impl Iterator<Item = String>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let config = SmokeConfig::from_args(args)?;
    run_smoke(config.addr.as_str(), config.key_suffix.as_str()).await
}

async fn run_smoke(
    addr: &str,
    key_suffix: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let key = Bytes::from(format!("telemetry-smoke-{key_suffix}"));
    let value = Bytes::from_static(PRIVATE_VALUE);

    let mut client = KvClient::connect(addr, EngineTarget::Hot).await?;
    client.ping().await?;
    client.set(key.clone(), value.clone(), None).await?;
    if client.get(key.clone()).await?.as_ref() != Some(&value) {
        return Err("telemetry smoke GET returned an unexpected value".into());
    }
    let _stats = client.stats().await?;
    if !client.del(key).await? {
        return Err("telemetry smoke DELETE did not find the inserted key".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]
    use bytes::BytesMut;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::task::JoinHandle;
    use ultra_kv::infrastructure::protocol::{
        V2_DIRECT_REQUEST_HEADER_BYTES, V2Opcode, V2RequestMode, V2Status, parse_v2_set_payload,
        try_decode_v2_request_header,
    };
    use ultra_kv::interfaces::dto::v2_wire::{
        append_v2_empty_response, append_v2_error_response, append_v2_response,
        append_v2_stats_response,
    };
    use ultra_kv::{EngineErrorCode, KvError, KvResult};

    use super::{
        DEFAULT_ADDR, DEFAULT_KEY_SUFFIX, PRIVATE_VALUE, SmokeConfig, run_from_args, run_smoke,
    };

    #[derive(Clone, Copy)]
    enum ScriptMode {
        Success,
        UnexpectedGet,
        MissingDelete,
        FailAt(usize),
    }

    enum ScriptRequest<'payload> {
        Ping,
        Set {
            key: &'payload [u8],
            value: &'payload [u8],
            ttl_ms: Option<u64>,
        },
        Get(&'payload [u8]),
        Stats,
        Del(&'payload [u8]),
        Unsupported,
    }

    #[test]
    fn arguments_have_defaults_and_reject_extras() {
        let defaults = SmokeConfig::from_args(std::iter::empty()).expect("default arguments");
        assert_eq!(defaults.addr, DEFAULT_ADDR);
        assert_eq!(defaults.key_suffix, DEFAULT_KEY_SUFFIX);

        let explicit =
            SmokeConfig::from_args(["127.0.0.1:7000", "run-1"].into_iter().map(str::to_string))
                .expect("explicit arguments");
        assert_eq!(explicit.addr, "127.0.0.1:7000");
        assert_eq!(explicit.key_suffix, "run-1");

        assert!(SmokeConfig::from_args(["a", "b", "c"].into_iter().map(str::to_string)).is_err());

        let mut response = BytesMut::new();
        let terminal = append_scripted_response(
            ScriptMode::Success,
            0,
            1,
            ScriptRequest::Stats,
            &mut response,
        )
        .expect("synthetic response");
        assert_eq!(response[8], V2Status::Error as u8);
        assert!(terminal);
    }

    #[tokio::test]
    async fn transactional_smoke_executes_the_complete_native_sequence()
    -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let (addr, server) = scripted_server(ScriptMode::Success).await?;

        run_from_args([addr, "success".to_string()].into_iter()).await?;
        server.await??;
        assert!(
            run_from_args(["a", "b", "c"].into_iter().map(str::to_string))
                .await
                .is_err()
        );
        Ok(())
    }

    #[tokio::test]
    async fn transactional_smoke_rejects_an_unexpected_get_value()
    -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let (addr, server) = scripted_server(ScriptMode::UnexpectedGet).await?;

        let error = run_smoke(addr.as_str(), "unexpected-get")
            .await
            .expect_err("wrong GET value must fail");
        assert!(
            error
                .to_string()
                .contains("GET returned an unexpected value")
        );
        server.await??;
        Ok(())
    }

    #[tokio::test]
    async fn transactional_smoke_rejects_a_missing_delete()
    -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let (addr, server) = scripted_server(ScriptMode::MissingDelete).await?;

        let error = run_smoke(addr.as_str(), "missing-delete")
            .await
            .expect_err("missing DELETE must fail");
        assert!(error.to_string().contains("DELETE did not find"));
        server.await??;
        Ok(())
    }

    #[tokio::test]
    async fn transactional_smoke_propagates_every_transport_stage_failure()
    -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        assert!(run_smoke("127.0.0.1:1", "failure").await.is_err());

        for stage in 0..=4 {
            let (addr, server) = scripted_server(ScriptMode::FailAt(stage)).await?;
            assert!(
                run_smoke(addr.as_str(), "failure").await.is_err(),
                "stage {stage} must fail"
            );
            server.await??;
        }
        Ok(())
    }

    async fn scripted_server(
        mode: ScriptMode,
    ) -> Result<
        (
            String,
            JoinHandle<Result<(), Box<dyn std::error::Error + Send + Sync>>>,
        ),
        Box<dyn std::error::Error + Send + Sync>,
    > {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?.to_string();
        let task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await?;
            let mut stage = 0usize;

            loop {
                let mut header_bytes = [0_u8; V2_DIRECT_REQUEST_HEADER_BYTES];
                stream.read_exact(&mut header_bytes).await?;
                let header = try_decode_v2_request_header(&header_bytes, V2RequestMode::Direct)?
                    .expect("complete native v2 request header");
                let mut payload = vec![0_u8; header.payload_len];
                stream.read_exact(&mut payload).await?;
                let request = decode_script_request(header.opcode, &payload)?;
                let mut response = BytesMut::new();
                let terminal = append_scripted_response(
                    mode,
                    stage,
                    header.request_id,
                    request,
                    &mut response,
                )?;
                stream.write_all(&response).await?;
                if terminal {
                    break;
                }
                stage += 1;
            }
            Ok(())
        });
        Ok((addr, task))
    }

    fn decode_script_request(opcode: V2Opcode, payload: &[u8]) -> KvResult<ScriptRequest<'_>> {
        match opcode {
            V2Opcode::Ping if payload.is_empty() => Ok(ScriptRequest::Ping),
            V2Opcode::Set => {
                let set = parse_v2_set_payload(payload)?;
                Ok(ScriptRequest::Set {
                    key: set.key,
                    value: set.value,
                    ttl_ms: set.ttl_ms,
                })
            }
            V2Opcode::Get => Ok(ScriptRequest::Get(payload)),
            V2Opcode::Stats if payload.is_empty() => Ok(ScriptRequest::Stats),
            V2Opcode::Del => Ok(ScriptRequest::Del(payload)),
            V2Opcode::Exists | V2Opcode::DetailedStats | V2Opcode::Ping | V2Opcode::Stats => {
                Ok(ScriptRequest::Unsupported)
            }
        }
    }

    fn append_scripted_response(
        mode: ScriptMode,
        stage: usize,
        request_id: u64,
        request: ScriptRequest<'_>,
        output: &mut BytesMut,
    ) -> KvResult<bool> {
        let expected_key = format!(
            "telemetry-smoke-{}",
            match mode {
                ScriptMode::Success => "success",
                ScriptMode::UnexpectedGet => "unexpected-get",
                ScriptMode::MissingDelete => "missing-delete",
                ScriptMode::FailAt(_) => "failure",
            }
        );
        if matches!(mode, ScriptMode::FailAt(failing_stage) if stage == failing_stage) {
            append_v2_error_response(
                output,
                request_id,
                &KvError::RemoteEngine {
                    code: EngineErrorCode::ENGINE_UNAVAILABLE.as_u16(),
                    message: format!("injected telemetry smoke failure at stage {stage}"),
                },
            )?;
            return Ok(true);
        }
        match (stage, request) {
            (0, ScriptRequest::Ping) => {
                append_v2_empty_response(output, request_id, V2Status::Ok)?;
                Ok(false)
            }
            (
                1,
                ScriptRequest::Set {
                    key,
                    value,
                    ttl_ms: None,
                },
            ) if key == expected_key.as_bytes() && value == PRIVATE_VALUE => {
                append_v2_empty_response(output, request_id, V2Status::Ok)?;
                Ok(false)
            }
            (2, ScriptRequest::Get(key)) if key == expected_key.as_bytes() => {
                let value = match mode {
                    ScriptMode::UnexpectedGet => b"wrong".as_slice(),
                    ScriptMode::Success | ScriptMode::MissingDelete | ScriptMode::FailAt(_) => {
                        PRIVATE_VALUE
                    }
                };
                append_v2_response(output, request_id, V2Status::Value, value)?;
                Ok(matches!(mode, ScriptMode::UnexpectedGet))
            }
            (3, ScriptRequest::Stats) => {
                append_v2_stats_response(output, request_id, 1, 0, 1)?;
                Ok(false)
            }
            (4, ScriptRequest::Del(key)) if key == expected_key.as_bytes() => {
                let status = if matches!(mode, ScriptMode::MissingDelete) {
                    V2Status::False
                } else {
                    V2Status::True
                };
                append_v2_empty_response(output, request_id, status)?;
                Ok(true)
            }
            _ => {
                append_v2_error_response(
                    output,
                    request_id,
                    &KvError::RemoteEngine {
                        code: EngineErrorCode::INVALID_REQUEST.as_u16(),
                        message: "unexpected synthetic request sequence".to_string(),
                    },
                )?;
                Ok(true)
            }
        }
    }
}
