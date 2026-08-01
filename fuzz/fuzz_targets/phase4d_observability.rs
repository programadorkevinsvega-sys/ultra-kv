#![no_main]

use std::array;

use libfuzzer_sys::fuzz_target;
use ultra_kv::{
    PercentileSnapshot, PolicyAlertThresholds, PolicyMetricsSnapshot, StorageClass,
    StorageClassMetricsSnapshot, TransitionMetricsSnapshot,
};

const CLASSES: [StorageClass; 4] = [
    StorageClass::Hot,
    StorageClass::Warm,
    StorageClass::Cold,
    StorageClass::Persistent,
];

fn percentile(seed: u64) -> PercentileSnapshot {
    let p50 = seed;
    let p90 = p50.saturating_add(seed.rotate_left(7) & 0xff);
    let p99 = p90.saturating_add(seed.rotate_left(13) & 0xff);
    let p99_9 = p99.saturating_add(seed.rotate_left(19) & 0xff);
    let p99_99 = p99_9.saturating_add(seed.rotate_left(23) & 0xff);
    let max = p99_99.saturating_add(seed.rotate_left(29) & 0xff);
    PercentileSnapshot {
        samples: u64::from(seed != 0),
        p50,
        p90,
        p99,
        p99_9,
        p99_99,
        max,
    }
}

fuzz_target!(|data: &[u8]| {
    if data.len() < 8 {
        return;
    }
    let seed = u64::from_le_bytes(data[..8].try_into().unwrap_or([0; 8]));
    let snapshot = PolicyMetricsSnapshot {
        classes: array::from_fn(|index| StorageClassMetricsSnapshot {
            class: CLASSES[index],
            accepted: seed.rotate_left(index as u32),
            rejected: seed.rotate_right(index as u32),
            queued: seed & 0xff,
            persisted: seed & 0xffff,
            promoted: 0,
            demoted: 0,
            deleted: 0,
            expired: 0,
            durable_acks: seed & 0xf,
            ack_latency_ns: percentile(seed.saturating_add(index as u64)),
        }),
        transitions: array::from_fn(|index| TransitionMetricsSnapshot {
            source: CLASSES[index / CLASSES.len()],
            target: CLASSES[index % CLASSES.len()],
            completed: seed & 0xff,
            failed: seed.rotate_left(index as u32) & 0xff,
            latency_ns: percentile(seed.saturating_add(index as u64)),
        }),
    };
    let thresholds = PolicyAlertThresholds {
        ack_p99_ns: array::from_fn(|index| {
            seed.rotate_left((index * 11) as u32).saturating_add(1)
        }),
        transition_p99_ns: seed.rotate_right(9).saturating_add(1),
    };
    let alerts = snapshot
        .evaluate_latency_alerts(thresholds)
        .unwrap_or_else(|error| panic!("positive thresholds rejected: {error}"));
    assert!(alerts.len() <= snapshot.classes.len() + snapshot.transitions.len());
});
