use napi::{Error, Status};
use ultra_kv::KvError;

pub fn into_napi_error(error: KvError) -> Error {
    match error {
        KvError::Io(source) => {
            Error::new(Status::GenericFailure, format!("io error: {source}"))
        }
        KvError::InvalidConfig(message) => {
            Error::new(Status::InvalidArg, format!("invalid config: {message}"))
        }
        KvError::InvalidRequest(message) => {
            Error::new(Status::InvalidArg, format!("invalid request: {message}"))
        }
        KvError::Protocol(message) => {
            Error::new(Status::GenericFailure, format!("protocol error: {message}"))
        }
        KvError::RemoteEngine { code, message } => Error::new(
            Status::GenericFailure,
            format!("remote engine error {code}: {message}"),
        ),
        KvError::ClientPoolSaturated {
            target,
            timeout_ms,
        } => Error::new(
            Status::GenericFailure,
            format!("client pool for {target} saturated after {timeout_ms} ms"),
        ),
        KvError::ClientPoolInvariant { target } => Error::new(
            Status::GenericFailure,
            format!("client pool invariant violation for {target}"),
        ),
        KvError::Closed => Error::new(Status::GenericFailure, "server closed"),
        KvError::Message(message) => Error::new(Status::GenericFailure, message),
        other => Error::new(Status::GenericFailure, other.to_string()),
    }
}
