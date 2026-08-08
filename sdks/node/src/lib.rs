mod client;
mod error;

use napi_derive::napi;

pub use client::{ConnectionConfig, UltraKvClient};

#[napi]
pub fn create_client(config: ConnectionConfig) -> UltraKvClient {
    UltraKvClient::new(config)
}

#[napi]
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
