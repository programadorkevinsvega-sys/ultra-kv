#![no_main]

use libfuzzer_sys::fuzz_target;
use ultra_kv::{WarmBatchAdmission, WarmBatchBudget, stable_warm_partition};

fuzz_target!(|data: &[u8]| {
    if data.len() < 4 {
        return;
    }

    let max_ops = usize::from(data[0]).saturating_add(1);
    let max_bytes = usize::from(u16::from_le_bytes([data[1], data[2]])).saturating_add(1);
    let partitions = usize::from(data[3]).saturating_add(1);
    let _ = stable_warm_partition(&data[4..], partitions.min(256));

    let mut budget = match WarmBatchBudget::new(max_ops, max_bytes) {
        Ok(budget) => budget,
        Err(_) => return,
    };
    for byte in &data[4..] {
        let command_bytes = usize::from(*byte).saturating_add(1);
        match budget.try_admit(command_bytes) {
            Ok(WarmBatchAdmission::Accepted) => {
                assert!(budget.operations() <= max_ops);
                assert!(budget.bytes() <= max_bytes);
            }
            Ok(WarmBatchAdmission::Full) => {
                budget = WarmBatchBudget::new(max_ops, max_bytes)
                    .unwrap_or_else(|_| unreachable!("validated non-zero limits"));
            }
            Err(_) => return,
        }
    }
});
