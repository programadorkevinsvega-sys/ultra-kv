use std::env;
use std::net::SocketAddr;
use std::path::PathBuf;

use crate::domain::entities::node::{NodeId, NodeIdentity, NodeState};
use crate::shared::environment::load_dotenv;
use crate::shared::error::{KvError, KvResult};

/// Configuration for cluster mode, loaded from environment variables.
///
/// When `enabled` is false, UltraKV runs as a single-node server and none
/// of the other cluster fields are used. All cluster variables must be
/// present and valid when cluster mode is enabled.
#[derive(Debug, Clone)]
pub struct ClusterConfig {
    /// Whether cluster mode is active. Default: false.
    pub enabled: bool,
    /// Persistent node identifier. Generated once and persisted to disk.
    pub node_id: NodeId,
    /// VPC-private bind address for inter-node RPC.
    pub private_addr: SocketAddr,
    /// Client-facing address advertised in MOVED/ASK redirections.
    pub client_addr: SocketAddr,
    /// Seed addresses for cluster join. At least one required for new nodes.
    pub seeds: Vec<SocketAddr>,
    /// Region identifier for locality-aware routing.
    pub region: String,
    /// Availability zone within the region.
    pub zone: String,
    /// Relative capacity weight (1-1000) for slot distribution.
    pub capacity_weight: u16,
    /// Heartbeat interval in milliseconds.
    pub heartbeat_interval_ms: u64,
    /// Heartbeat timeout before marking a node as down.
    pub heartbeat_timeout_ms: u64,
    /// Number of TCP connections per remote node for RPC.
    pub rpc_pool_size: usize,
    /// RPC request timeout in milliseconds.
    pub rpc_timeout_ms: u64,
    /// Path to the node identity file for persistent node ID.
    pub node_id_path: PathBuf,
}

impl ClusterConfig {
    /// Loads cluster configuration from the environment.
    ///
    /// Returns a disabled configuration when `ULTRA_KV_CLUSTER_ENABLED` is
    /// absent or `false`. All other fields are only validated when enabled.
    pub fn from_env() -> KvResult<Self> {
        load_dotenv()?;

        let enabled = env::var("ULTRA_KV_CLUSTER_ENABLED")
            .map(|value| value.eq_ignore_ascii_case("true"))
            .unwrap_or(false);

        if !enabled {
            return Ok(Self::disabled());
        }

        let data_path = env::var("ULTRA_KV_DATA_PATH")
            .unwrap_or_else(|_not_present| "data".into());
        let node_id_path = PathBuf::from(&data_path).join("cluster_node_id");

        let node_id = load_or_generate_node_id(&node_id_path)?;

        let private_addr = parse_required_addr(
            "ULTRA_KV_CLUSTER_PRIVATE_ADDR",
            "0.0.0.0:7380",
        )?;

        let client_addr = parse_required_addr(
            "ULTRA_KV_CLUSTER_CLIENT_ADDR",
            "0.0.0.0:6379",
        )?;

        let seeds = parse_seed_list()?;

        let region = env::var("ULTRA_KV_CLUSTER_REGION")
            .unwrap_or_else(|_not_present| "default".into());
        if region.is_empty() {
            return Err(KvError::InvalidConfig(
                "ULTRA_KV_CLUSTER_REGION must not be empty",
            ));
        }

        let zone = env::var("ULTRA_KV_CLUSTER_ZONE")
            .unwrap_or_else(|_not_present| "default".into());
        if zone.is_empty() {
            return Err(KvError::InvalidConfig(
                "ULTRA_KV_CLUSTER_ZONE must not be empty",
            ));
        }

        let capacity_weight = parse_u16_range(
            "ULTRA_KV_CLUSTER_CAPACITY_WEIGHT",
            100,
            1,
            1000,
        )?;

        let heartbeat_interval_ms = parse_u64(
            "ULTRA_KV_CLUSTER_HEARTBEAT_INTERVAL_MS",
            1000,
        )?;
        if heartbeat_interval_ms == 0 {
            return Err(KvError::InvalidConfig(
                "ULTRA_KV_CLUSTER_HEARTBEAT_INTERVAL_MS must be at least 1",
            ));
        }

        let heartbeat_timeout_ms = parse_u64(
            "ULTRA_KV_CLUSTER_HEARTBEAT_TIMEOUT_MS",
            5000,
        )?;
        if heartbeat_timeout_ms <= heartbeat_interval_ms {
            return Err(KvError::InvalidConfig(
                "ULTRA_KV_CLUSTER_HEARTBEAT_TIMEOUT_MS must exceed HEARTBEAT_INTERVAL_MS",
            ));
        }

        let rpc_pool_size = parse_usize_range(
            "ULTRA_KV_CLUSTER_RPC_POOL_SIZE",
            4,
            1,
            128,
        )?;

        let rpc_timeout_ms = parse_u64(
            "ULTRA_KV_CLUSTER_RPC_TIMEOUT_MS",
            2000,
        )?;
        if rpc_timeout_ms == 0 {
            return Err(KvError::InvalidConfig(
                "ULTRA_KV_CLUSTER_RPC_TIMEOUT_MS must be at least 1",
            ));
        }

        Ok(Self {
            enabled,
            node_id,
            private_addr,
            client_addr,
            seeds,
            region,
            zone,
            capacity_weight,
            heartbeat_interval_ms,
            heartbeat_timeout_ms,
            rpc_pool_size,
            rpc_timeout_ms,
            node_id_path,
        })
    }

    /// Returns a disabled cluster configuration for single-node mode.
    fn disabled() -> Self {
        Self {
            enabled: false,
            node_id: NodeId::from_raw(0),
            private_addr: "0.0.0.0:7380".parse().expect("valid default addr"),
            client_addr: "0.0.0.0:6379".parse().expect("valid default addr"),
            seeds: Vec::new(),
            region: "default".into(),
            zone: "default".into(),
            capacity_weight: 100,
            heartbeat_interval_ms: 1000,
            heartbeat_timeout_ms: 5000,
            rpc_pool_size: 4,
            rpc_timeout_ms: 2000,
            node_id_path: PathBuf::from("data/cluster_node_id"),
        }
    }

    /// Builds the `NodeIdentity` for this node from the loaded configuration.
    pub fn local_identity(&self) -> NodeIdentity {
        NodeIdentity {
            id: self.node_id,
            rpc_addr: self.private_addr,
            client_addr: self.client_addr,
            region: self.region.clone(),
            zone: self.zone.clone(),
            capacity_weight: self.capacity_weight,
            state: NodeState::Joining,
            joined_at_ms: current_time_ms(),
        }
    }

    /// Validates that the configuration is internally consistent.
    pub fn validate(&self) -> KvResult<()> {
        if !self.enabled {
            return Ok(());
        }
        let identity = self.local_identity();
        identity.validate().map_err(KvError::InvalidData)?;
        Ok(())
    }
}

/// Loads an existing node ID from disk or generates and persists a new one.
///
/// This ensures the node retains the same identity across restarts.
fn load_or_generate_node_id(path: &std::path::Path) -> KvResult<NodeId> {
    match std::fs::read_to_string(path) {
        Ok(contents) => {
            let raw = u128::from_str_radix(contents.trim(), 16).map_err(|parse_error| {
                KvError::Message(format!(
                    "invalid node ID in {}: {parse_error}",
                    path.display()
                ))
            })?;
            if raw == 0 {
                return Err(KvError::InvalidConfig(
                    "persisted node ID must not be zero",
                ));
            }
            Ok(NodeId::from_raw(raw))
        }
        Err(io_error) if io_error.kind() == std::io::ErrorKind::NotFound => {
            let node_id = NodeId::generate();
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            std::fs::write(path, format!("{node_id}\n"))?;
            Ok(node_id)
        }
        Err(io_error) => Err(KvError::Io(io_error)),
    }
}

fn parse_required_addr(key: &'static str, default: &str) -> KvResult<SocketAddr> {
    let value = env::var(key).unwrap_or_else(|_not_present| default.into());
    value.parse().map_err(|parse_error| {
        KvError::Message(format!("{key} has invalid address '{value}': {parse_error}"))
    })
}

fn parse_seed_list() -> KvResult<Vec<SocketAddr>> {
    let value = match env::var("ULTRA_KV_CLUSTER_SEEDS") {
        Ok(value) if !value.is_empty() => value,
        _ => return Ok(Vec::new()),
    };
    let mut seeds = Vec::new();
    for raw_addr in value.split(',') {
        let trimmed = raw_addr.trim();
        if trimmed.is_empty() {
            continue;
        }
        let addr: SocketAddr = trimmed.parse().map_err(|parse_error| {
            KvError::Message(format!(
                "ULTRA_KV_CLUSTER_SEEDS contains invalid address '{trimmed}': {parse_error}"
            ))
        })?;
        seeds.push(addr);
    }
    Ok(seeds)
}

fn parse_u16_range(
    key: &'static str,
    default: u16,
    min: u16,
    max: u16,
) -> KvResult<u16> {
    let value = match env::var(key) {
        Ok(raw) => raw.trim().parse::<u16>().map_err(|parse_error| {
            KvError::Message(format!("{key} is not a valid u16: {parse_error}"))
        })?,
        Err(_) => default,
    };
    if value < min || value > max {
        return Err(KvError::Message(format!(
            "{key} must be between {min} and {max}, got {value}"
        )));
    }
    Ok(value)
}

fn parse_u64(key: &'static str, default: u64) -> KvResult<u64> {
    match env::var(key) {
        Ok(raw) => raw.trim().parse::<u64>().map_err(|parse_error| {
            KvError::Message(format!("{key} is not a valid u64: {parse_error}"))
        }),
        Err(_) => Ok(default),
    }
}

fn parse_usize_range(
    key: &'static str,
    default: usize,
    min: usize,
    max: usize,
) -> KvResult<usize> {
    let value = match env::var(key) {
        Ok(raw) => raw.trim().parse::<usize>().map_err(|parse_error| {
            KvError::Message(format!("{key} is not a valid usize: {parse_error}"))
        })?,
        Err(_) => default,
    };
    if value < min || value > max {
        return Err(KvError::Message(format!(
            "{key} must be between {min} and {max}, got {value}"
        )));
    }
    Ok(value)
}

fn current_time_ms() -> u64 {
    match std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
        Ok(duration) => duration.as_millis().min(u128::from(u64::MAX)) as u64,
        Err(_clock_error) => 0,
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use std::path::PathBuf;

    use super::{ClusterConfig, load_or_generate_node_id};
    use crate::domain::entities::node::NodeId;

    #[test]
    fn disabled_config_has_sensible_defaults() {
        let config = ClusterConfig::disabled();
        assert!(!config.enabled);
        assert_eq!(config.capacity_weight, 100);
        assert_eq!(config.heartbeat_interval_ms, 1000);
        assert_eq!(config.heartbeat_timeout_ms, 5000);
        assert_eq!(config.rpc_pool_size, 4);
        assert_eq!(config.rpc_timeout_ms, 2000);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn disabled_config_local_identity_uses_zero_node_id() {
        let config = ClusterConfig::disabled();
        let identity = config.local_identity();
        assert_eq!(identity.id, NodeId::from_raw(0));
    }

    #[test]
    fn node_id_persists_and_reloads_from_disk() {
        let temp_dir = tempfile::tempdir().unwrap();
        let id_path = temp_dir.path().join("node_id");

        // First call generates a new ID.
        let first_id = load_or_generate_node_id(&id_path).unwrap();
        assert_ne!(first_id.as_raw(), 0);

        // Second call reads the same ID from disk.
        let second_id = load_or_generate_node_id(&id_path).unwrap();
        assert_eq!(first_id, second_id);

        // Verify the file content matches.
        let content = std::fs::read_to_string(&id_path).unwrap();
        let parsed = u128::from_str_radix(content.trim(), 16).unwrap();
        assert_eq!(parsed, first_id.as_raw());
    }

    #[test]
    fn node_id_rejects_zero_from_file() {
        let temp_dir = tempfile::tempdir().unwrap();
        let id_path = temp_dir.path().join("node_id");
        std::fs::write(&id_path, "0\n").unwrap();

        let result = load_or_generate_node_id(&id_path);
        assert!(result.is_err());
        let error_message = result.unwrap_err().to_string();
        assert!(error_message.contains("zero"));
    }

    #[test]
    fn node_id_rejects_invalid_hex() {
        let temp_dir = tempfile::tempdir().unwrap();
        let id_path = temp_dir.path().join("node_id");
        std::fs::write(&id_path, "not-hex\n").unwrap();

        let result = load_or_generate_node_id(&id_path);
        assert!(result.is_err());
    }

    #[test]
    fn node_id_creates_parent_directories() {
        let temp_dir = tempfile::tempdir().unwrap();
        let id_path = temp_dir.path().join("deep").join("nested").join("node_id");

        let id = load_or_generate_node_id(&id_path).unwrap();
        assert_ne!(id.as_raw(), 0);
        assert!(id_path.exists());
    }

    #[test]
    fn parse_seed_list_handles_all_formats() {
        // Empty / absent.
        unsafe { std::env::remove_var("ULTRA_KV_CLUSTER_SEEDS") };
        let seeds = super::parse_seed_list().unwrap();
        assert!(seeds.is_empty());

        // Multiple valid seeds.
        unsafe {
            std::env::set_var(
                "ULTRA_KV_CLUSTER_SEEDS",
                "10.0.1.1:7380, 10.0.1.2:7380, 10.0.1.3:7380",
            );
        }
        let seeds = super::parse_seed_list().unwrap();
        assert_eq!(seeds.len(), 3);
        unsafe { std::env::remove_var("ULTRA_KV_CLUSTER_SEEDS") };

        // Invalid address.
        unsafe { std::env::set_var("ULTRA_KV_CLUSTER_SEEDS", "not-an-address") };
        let result = super::parse_seed_list();
        assert!(result.is_err());
        unsafe { std::env::remove_var("ULTRA_KV_CLUSTER_SEEDS") };
    }

    #[test]
    fn parse_u16_range_validates_bounds() {
        unsafe { std::env::set_var("TEST_U16_RANGE", "500") };
        let value = super::parse_u16_range("TEST_U16_RANGE", 100, 1, 1000).unwrap();
        assert_eq!(value, 500);
        unsafe { std::env::remove_var("TEST_U16_RANGE") };

        unsafe { std::env::set_var("TEST_U16_RANGE", "0") };
        assert!(super::parse_u16_range("TEST_U16_RANGE", 100, 1, 1000).is_err());
        unsafe { std::env::remove_var("TEST_U16_RANGE") };

        unsafe { std::env::set_var("TEST_U16_RANGE", "1001") };
        assert!(super::parse_u16_range("TEST_U16_RANGE", 100, 1, 1000).is_err());
        unsafe { std::env::remove_var("TEST_U16_RANGE") };

        // Uses default when absent.
        unsafe { std::env::remove_var("TEST_U16_RANGE_ABSENT") };
        let value = super::parse_u16_range("TEST_U16_RANGE_ABSENT", 42, 1, 100).unwrap();
        assert_eq!(value, 42);
    }

    #[test]
    fn cluster_config_validates_identity_when_enabled() {
        let mut config = ClusterConfig::disabled();
        config.enabled = true;
        config.node_id = NodeId::from_raw(1);
        config.region = "us-east-1".into();
        config.zone = "us-east-1a".into();
        config.capacity_weight = 100;
        config.node_id_path = PathBuf::from("/tmp/test");
        assert!(config.validate().is_ok());

        config.capacity_weight = 0;
        assert!(config.validate().is_err());
    }
}
