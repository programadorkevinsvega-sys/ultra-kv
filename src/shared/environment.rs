use std::env;
use std::io;
use std::path::PathBuf;

use crate::shared::error::{KvError, KvResult};

/// Loads operator configuration without overriding already exported variables.
///
/// `ULTRA_KV_ENV_FILE` is an explicit contract: when present, a missing or
/// malformed file is fatal. Without it, the conventional repository `.env` is
/// optional so fully exported production environments remain supported.
pub fn load_dotenv() -> KvResult<()> {
    if let Some(path) = env::var_os("ULTRA_KV_ENV_FILE").map(PathBuf::from) {
        return dotenvy::from_path(&path).map_err(|error| {
            KvError::Message(format!(
                "failed to load ULTRA_KV_ENV_FILE {}: {error}",
                path.display()
            ))
        });
    }

    match dotenvy::dotenv() {
        Ok(_) => Ok(()),
        Err(dotenvy::Error::Io(error)) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(dotenvy::Error::Io(error)) => Err(KvError::Io(error)),
        Err(error) => Err(KvError::Message(format!("dotenv error: {error}"))),
    }
}
