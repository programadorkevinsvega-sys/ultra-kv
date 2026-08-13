use thiserror::Error;

pub type KvResult<T> = Result<T, KvError>;

#[derive(Debug, Error)]
pub enum KvError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("encode error: {0}")]
    Encode(#[from] wincode::WriteError),
    #[error("decode error: {0}")]
    Decode(#[from] wincode::ReadError),
    #[error("invalid data: {0}")]
    InvalidData(&'static str),
    #[error("invalid config: {0}")]
    InvalidConfig(&'static str),
    #[error("invalid request: {0}")]
    InvalidRequest(&'static str),
    #[error("{0}")]
    Message(String),
    #[error("protocol error: {0}")]
    Protocol(&'static str),
    #[error("protocol frame has {actual} bytes; at least {minimum} are required")]
    ProtocolFrameTooShort { actual: usize, minimum: usize },
    #[error("protocol payload has {actual} bytes; maximum is {maximum}")]
    ProtocolPayloadTooLarge { actual: usize, maximum: usize },
    #[error("protocol pipeline has {actual} encoded bytes; maximum is {maximum}")]
    ProtocolPipelineTooLarge { actual: usize, maximum: usize },
    #[error("unsupported protocol version {version}")]
    UnsupportedProtocolVersion { version: u8 },
    #[error("unknown engine target ID {target_id}")]
    UnknownEngineTarget { target_id: u8 },
    #[error("protocol request ID must be non-zero")]
    ProtocolRequestIdZero,
    #[error("protocol request ID space is exhausted for this connection")]
    ProtocolRequestIdExhausted,
    #[error("unsupported protocol flags 0x{flags:04x}")]
    UnsupportedProtocolFlags { flags: u16 },
    #[error("protocol payload length mismatch: declared {declared}, actual {actual}")]
    ProtocolPayloadLengthMismatch { declared: usize, actual: usize },
    #[error("protocol checksum mismatch: expected {expected:#010x}, actual {actual:#010x}")]
    ProtocolChecksumMismatch { expected: u32, actual: u32 },
    #[error("protocol response target mismatch: expected {expected}, actual {actual}")]
    ProtocolResponseTargetMismatch { expected: u8, actual: u8 },
    #[error("protocol response request ID mismatch: expected {expected}, actual {actual}")]
    ProtocolResponseRequestIdMismatch { expected: u64, actual: u64 },
    #[error("remote engine error {code}: {message}")]
    RemoteEngine { code: u16, message: String },
    #[error("SDK pool for {target} is saturated after {timeout_ms} ms")]
    ClientPoolSaturated {
        target: &'static str,
        timeout_ms: u64,
    },
    #[error("SDK pool for {target} violated its slot ownership invariant")]
    ClientPoolInvariant { target: &'static str },
    #[error("WARM queue partition {partition} is full")]
    WarmQueueFull { partition: usize },
    #[error("WARM queue partition {partition} admission timed out after {timeout_ms} ms")]
    WarmEnqueueTimeout { partition: usize, timeout_ms: u64 },
    #[error("WARM pipeline is degraded")]
    WarmPipelineDegraded,
    #[error("WARM pipeline is closed")]
    WarmPipelineClosed,
    #[error("WARM pipeline did not drain within {timeout_ms} ms")]
    WarmDrainTimeout { timeout_ms: u64 },
    #[error(
        "WARM sequence {sequence} for the requested key was not persisted within {timeout_ms} ms"
    )]
    WarmPersistenceTimeout { sequence: u64, timeout_ms: u64 },
    #[error("storage shutdown timed out during {stage} after {timeout_ms} ms")]
    StorageShutdownTimeout {
        stage: &'static str,
        timeout_ms: u64,
    },
    #[error("WARM writes require an explicitly configured persistence pipeline")]
    WarmPipelineRequired,
    #[error("WARM command estimated size {estimated_bytes} exceeds batch limit {max_batch_bytes}")]
    WarmCommandTooLarge {
        estimated_bytes: usize,
        max_batch_bytes: usize,
    },
    #[error("WARM reservation belongs to a different key partition")]
    WarmPartitionMismatch,
    #[error("direct I/O is unsupported during {operation}: errno {errno}")]
    DirectIoUnsupported { operation: &'static str, errno: i32 },
    #[error("direct I/O buffer allocation failed for {bytes} bytes aligned to {alignment}")]
    DirectIoBufferAllocation { bytes: usize, alignment: usize },
    #[error("direct I/O buffer pool is exhausted")]
    DirectIoBufferPoolExhausted,
    #[error("direct I/O buffer acquisition timed out after {timeout_ms} ms")]
    DirectIoBufferAcquireTimeout { timeout_ms: u64 },
    #[error("direct I/O buffer requires {required} bytes but only {available} are available")]
    DirectIoBufferTooSmall { required: usize, available: usize },
    #[error("direct I/O append expected logical offset {expected}, got {actual}")]
    DirectIoLogicalOffsetMismatch { expected: u64, actual: u64 },
    #[error("direct I/O submission queue is full")]
    DirectIoSubmissionQueueFull,
    #[error("direct I/O {operation} submitted no request")]
    DirectIoMissingSubmission { operation: &'static str },
    #[error("direct I/O {operation} submit failed: {source}")]
    DirectIoSubmit {
        operation: &'static str,
        #[source]
        source: std::io::Error,
    },
    #[error(
        "direct I/O {operation} wait failed after the request was synchronously cancelled: {source}"
    )]
    DirectIoWaitCancelled {
        operation: &'static str,
        #[source]
        source: std::io::Error,
    },
    #[error("direct I/O ring recovery failed during {operation}: {source}")]
    DirectIoRingRecovery {
        operation: &'static str,
        #[source]
        source: std::io::Error,
    },
    #[error("direct I/O ring is unavailable during {operation}")]
    DirectIoRingUnavailable { operation: &'static str },
    #[error("direct I/O {operation} CQE failed with errno {errno}")]
    DirectIoCompletion { operation: &'static str, errno: i32 },
    #[error("direct I/O {operation} returned no CQE")]
    DirectIoMissingCompletion { operation: &'static str },
    #[error("direct I/O CQE correlation mismatch: expected {expected}, got {actual}")]
    DirectIoCompletionMismatch { expected: u64, actual: u64 },
    #[error("direct I/O {operation} returned unexpected completion result {result}")]
    DirectIoUnexpectedCompletion {
        operation: &'static str,
        result: i32,
    },
    #[error("direct I/O {operation} exhausted {retries} EAGAIN retries")]
    DirectIoEagainExhausted {
        operation: &'static str,
        retries: usize,
    },
    #[error("direct I/O short read completed {completed} bytes but required {required}")]
    DirectIoShortRead { required: usize, completed: usize },
    #[error("direct I/O short write completed {completed} bytes, not aligned to {alignment}")]
    DirectIoUnalignedShortWrite { completed: usize, alignment: usize },
    #[error("cache capacity {max_entries} is exhausted by non-evictable records")]
    CacheCapacityExhausted { max_entries: usize },
    #[error("cache memory budget {max_bytes} bytes is exhausted by non-evictable records")]
    CacheMemoryCapacityExhausted { max_bytes: u64 },
    #[error("cluster slot {slot} is owned by node {owner_addr}, not this node (MOVED)")]
    ClusterSlotNotOwned { slot: u16, owner_addr: String },
    #[error("cluster node {node_id} is unreachable")]
    ClusterNodeUnreachable { node_id: String },
    #[error(
        "cluster shard map is stale: local version {local_version}, remote version {remote_version}"
    )]
    ClusterShardMapStale {
        local_version: u64,
        remote_version: u64,
    },
    #[error("cluster is not ready to serve requests")]
    ClusterNotReady,
    #[error("cluster slot {slot} is being migrated")]
    ClusterMigrationInProgress { slot: u16 },
    #[error("cluster RPC to node {node_id} timed out after {timeout_ms} ms")]
    ClusterRpcTimeout { node_id: String, timeout_ms: u64 },
    #[error("cluster RPC to node {node_id} failed: {message}")]
    ClusterRpcError { node_id: String, message: String },
    #[error("server closed")]
    Closed,
}
