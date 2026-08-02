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
    use bytes::Bytes;
    use futures_util::{SinkExt, StreamExt};
    use tokio::net::TcpListener;
    use tokio::task::JoinHandle;
    use tokio_util::codec::{Framed, LengthDelimitedCodec};
    use ultra_kv::infrastructure::protocol::{
        decode, decode_v1_envelope, encode, encode_v1_envelope,
    };
    use ultra_kv::{EngineErrorCode, EngineRequest, EngineResponse};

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

        let (response, terminal) = scripted_response(ScriptMode::Success, 0, EngineRequest::Stats);
        assert!(matches!(response, EngineResponse::Error { .. }));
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
            let (stream, _) = listener.accept().await?;
            let mut framed = Framed::new(stream, LengthDelimitedCodec::new());
            let mut stage = 0usize;

            while let Some(frame) = framed.next().await {
                let frame = frame?;
                let envelope = decode_v1_envelope(frame.as_ref())?;
                let request = decode::<EngineRequest>(envelope.payload)?;
                let (response, terminal) = scripted_response(mode, stage, request);
                let payload = encode(&response)?;
                let mut response_frame = bytes::BytesMut::new();
                encode_v1_envelope(
                    envelope.target,
                    envelope.request_id,
                    0,
                    payload.as_ref(),
                    &mut response_frame,
                )?;
                framed.send(response_frame.freeze()).await?;
                if terminal {
                    break;
                }
                stage += 1;
            }
            Ok(())
        });
        Ok((addr, task))
    }

    fn scripted_response(
        mode: ScriptMode,
        stage: usize,
        request: EngineRequest,
    ) -> (EngineResponse, bool) {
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
            return (
                EngineResponse::Error {
                    code: EngineErrorCode::ENGINE_UNAVAILABLE,
                    message: format!("injected telemetry smoke failure at stage {stage}"),
                },
                true,
            );
        }
        match (stage, request) {
            (0, EngineRequest::Ping) => (EngineResponse::Pong, false),
            (
                1,
                EngineRequest::Set {
                    key,
                    value,
                    ttl_ms: None,
                },
            ) if key.as_ref() == expected_key.as_bytes() && value.as_ref() == PRIVATE_VALUE => {
                (EngineResponse::Ack, false)
            }
            (2, EngineRequest::Get { key }) if key.as_ref() == expected_key.as_bytes() => {
                let value = match mode {
                    ScriptMode::UnexpectedGet => Bytes::from_static(b"wrong"),
                    ScriptMode::Success | ScriptMode::MissingDelete | ScriptMode::FailAt(_) => {
                        Bytes::from_static(PRIVATE_VALUE)
                    }
                };
                (
                    EngineResponse::Value {
                        value: Some(value.into()),
                    },
                    matches!(mode, ScriptMode::UnexpectedGet),
                )
            }
            (3, EngineRequest::Stats) => (
                EngineResponse::Stats {
                    hits: 1,
                    misses: 0,
                    items: 1,
                },
                false,
            ),
            (4, EngineRequest::Del { key }) if key.as_ref() == expected_key.as_bytes() => (
                EngineResponse::Deleted {
                    existed: !matches!(mode, ScriptMode::MissingDelete),
                },
                true,
            ),
            _ => (
                EngineResponse::Error {
                    code: EngineErrorCode::INVALID_REQUEST,
                    message: "unexpected synthetic request sequence".to_string(),
                },
                true,
            ),
        }
    }
}
