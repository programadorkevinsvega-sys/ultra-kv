#![no_main]

use libfuzzer_sys::fuzz_target;
use ultra_kv::infrastructure::disk::{
    AlignedBufferPool, DirectIoConfig, DirectIoFallbackPolicy,
};

fuzz_target!(|data: &[u8]| {
    if data.len() < 8 {
        return;
    }
    let alignment = 1usize << (9 + usize::from(data[0] % 8));
    let buffer_count = usize::from(data[1] % 8) + 1;
    let alignment_units = usize::from(u16::from_le_bytes([data[2], data[3]]) % 64) + 2;
    let buffer_bytes = alignment.saturating_mul(alignment_units);
    let max_batch_bytes = usize::from(u16::from_le_bytes([data[4], data[5]]))
        .min(buffer_bytes.saturating_sub(alignment));
    let config = DirectIoConfig {
        queue_depth: u32::from(data[6]) + 1,
        alignment,
        buffer_count,
        buffer_bytes,
        max_eagain_retries: usize::from(data[7] % 16),
        fallback: DirectIoFallbackPolicy::Deny,
    };
    let Ok(config) = config.validate(max_batch_bytes) else {
        return;
    };
    let pool = AlignedBufferPool::new(config).unwrap_or_else(|error| {
        panic!("validated bounded direct I/O pool failed allocation: {error}")
    });
    let mut leases = Vec::with_capacity(buffer_count);
    for _ in 0..buffer_count {
        let lease = pool
            .try_acquire()
            .unwrap_or_else(|error| panic!("configured buffer unavailable: {error}"));
        assert_eq!(lease.pointer_alignment(), 0);
        leases.push(lease);
    }
    assert!(pool.try_acquire().is_err());
    drop(leases);
    assert_eq!(
        pool.free_buffers()
            .unwrap_or_else(|error| panic!("pool metrics unavailable: {error}")),
        buffer_count
    );
});
