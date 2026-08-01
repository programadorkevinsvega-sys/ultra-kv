use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::hint::black_box;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock};

use bytes::{Bytes, BytesMut};
use ultra_kv::EngineTarget;
use ultra_kv::KvEngine;
use ultra_kv::domain::entities::record::ValueRecord;
use ultra_kv::domain::entities::storage::StorageClass;
use ultra_kv::domain::ports::cache_repository::{CacheLookup, CacheRepository};
use ultra_kv::domain::ports::local_ram_engine::LocalRamEngineConfig;
use ultra_kv::infrastructure::disk::{AlignedBufferPool, DirectIoConfig, DirectIoFallbackPolicy};
use ultra_kv::infrastructure::memory::{DashMapCacheRepository, HotEngine};
use ultra_kv::infrastructure::protocol::{decode_v2_envelope, encode_v2_envelope};

struct CountingAllocator;

static ALLOC_COUNTER: AtomicUsize = AtomicUsize::new(0);
static ALLOC_TEST_MUTEX: OnceLock<Mutex<()>> = OnceLock::new();

thread_local! {
    static COUNT_ALLOCATIONS: Cell<bool> = const { Cell::new(false) };
}

#[global_allocator]
static GLOBAL_ALLOCATOR: CountingAllocator = CountingAllocator;

fn count_allocation() {
    let _ = COUNT_ALLOCATIONS.try_with(|enabled| {
        if enabled.get() {
            ALLOC_COUNTER.fetch_add(1, Ordering::Relaxed);
        }
    });
}

// SAFETY: This allocator delegates all memory operations to the process-global
// System allocator and only increments an atomic counter for observability.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count_allocation();
        // SAFETY: Delegated directly to the standard System allocator with the same layout.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: Delegated directly to the standard System allocator using the original pointer/layout.
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        count_allocation();
        // SAFETY: Delegated directly to the standard System allocator with valid pointer/layout/new size.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

fn start_allocation_measurement() {
    ALLOC_COUNTER.store(0, Ordering::Relaxed);
    COUNT_ALLOCATIONS.with(|enabled| enabled.set(true));
}

fn finish_allocation_measurement() -> usize {
    COUNT_ALLOCATIONS.with(|enabled| enabled.set(false));
    ALLOC_COUNTER.load(Ordering::Relaxed)
}

fn allocation_guard() -> std::sync::MutexGuard<'static, ()> {
    let lock = ALLOC_TEST_MUTEX.get_or_init(|| Mutex::new(()));
    match lock.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

#[test]
fn hot_path_get_has_zero_allocations_after_warmup() {
    let guard = allocation_guard();
    let cache = DashMapCacheRepository::new();
    let key = Bytes::from_static(b"alloc-key");
    let record = ValueRecord {
        value: Bytes::from_static(b"alloc-value"),
        class: StorageClass::Hot,
        expires_at_ms: None,
    };

    cache.set(key.clone(), record.clone());

    for idx in 0..1_024 {
        black_box(idx);
        drop(cache.lookup(&key, u64::MAX));
    }

    start_allocation_measurement();

    for idx in 0..10_000 {
        black_box(idx);
        let got = cache.lookup(&key, u64::MAX);
        assert!(matches!(got, CacheLookup::Hit(_)));
        black_box(got);
    }

    assert_eq!(finish_allocation_measurement(), 0);
    drop(guard);
}

#[test]
fn hot_path_set_update_has_zero_allocations_after_warmup() {
    let guard = allocation_guard();
    let cache = DashMapCacheRepository::new();
    let key = Bytes::from_static(b"alloc-set-key");
    let record = ValueRecord {
        value: Bytes::from_static(b"alloc-set-value"),
        class: StorageClass::Hot,
        expires_at_ms: None,
    };

    cache.set(key.clone(), record.clone());

    for idx in 0..1_024 {
        black_box(idx);
        cache.set(key.clone(), record.clone());
    }

    start_allocation_measurement();

    for idx in 0..10_000 {
        black_box(idx);
        cache.set(key.clone(), record.clone());
        black_box(());
    }

    // Some allocators/libraries do one-time lazy init on first measured touch.
    // Reset again and assert the steady-state hot path.
    let _ = finish_allocation_measurement();
    start_allocation_measurement();
    for idx in 0..10_000 {
        black_box(idx);
        cache.set(key.clone(), record.clone());
        black_box(());
    }

    assert_eq!(finish_allocation_measurement(), 0);
    drop(guard);
}

#[tokio::test(flavor = "current_thread")]
async fn autonomous_dashmap_hot_get_has_zero_allocations_after_warmup() {
    let mut engine = HotEngine::new(LocalRamEngineConfig {
        max_key_bytes: 64,
        max_value_bytes: 1_024,
        max_ttl_ms: 60_000,
        max_entries: 64,
        max_memory_bytes: 1024 * 1024,
        metrics_enabled: false,
    })
    .expect("autonomous HOT engine");
    engine
        .set(b"alloc-key", b"alloc-value", None, StorageClass::Hot)
        .await
        .expect("seed HOT record");

    for _ in 0..1_024 {
        black_box(engine.get_now(b"alloc-key").expect("warm-up get"));
    }
    let guard = allocation_guard();
    start_allocation_measurement();
    for _ in 0..10_000 {
        let value = engine.get_now(b"alloc-key").expect("measured get");
        assert!(value.is_some());
        black_box(value);
    }

    assert_eq!(finish_allocation_measurement(), 0);
    drop(guard);
}

#[test]
fn direct_io_buffer_pool_reuse_has_zero_allocations_after_warmup() {
    let guard = allocation_guard();
    let pool = AlignedBufferPool::new(DirectIoConfig {
        queue_depth: 8,
        alignment: 4_096,
        buffer_count: 2,
        buffer_bytes: 8_192,
        max_eagain_retries: 2,
        fallback: DirectIoFallbackPolicy::Deny,
    })
    .expect("direct I/O pool");

    for _ in 0..128 {
        let mut lease = pool.try_acquire().expect("warm-up lease");
        black_box(&mut lease.as_mut_slice()[..4_096]);
    }
    start_allocation_measurement();

    for _ in 0..10_000 {
        let mut lease = pool.try_acquire().expect("measured lease");
        let buffer = &mut lease.as_mut_slice()[..4_096];
        buffer[0] = black_box(7);
        black_box(buffer);
    }

    assert_eq!(finish_allocation_measurement(), 0);
    drop(guard);
}

#[test]
fn protocol_v2_borrowed_routing_has_zero_allocations_after_warmup() {
    let guard = allocation_guard();
    let mut frame = BytesMut::new();
    encode_v2_envelope(
        EngineTarget::Hot,
        1,
        0,
        b"borrowed-routing-payload",
        &mut frame,
    )
    .expect("encode protocol v2 frame");

    for _ in 0..1_024 {
        black_box(decode_v2_envelope(frame.as_ref()).expect("warm-up decode"));
    }
    start_allocation_measurement();

    for _ in 0..10_000 {
        let envelope = decode_v2_envelope(frame.as_ref()).expect("measured decode");
        black_box(envelope.target);
        black_box(envelope.request_id);
        black_box(envelope.payload);
    }

    assert_eq!(finish_allocation_measurement(), 0);
    drop(guard);
}
