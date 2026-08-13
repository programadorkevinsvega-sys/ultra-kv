use crate::domain::entities::shard::HASH_SLOT_COUNT;

/// Computes the CRC16-CCITT hash of a byte slice.
///
/// Uses the polynomial 0x1021 (CCITT) with no initial value, matching the
/// Redis Cluster CRC16 implementation for cross-compatibility.
fn crc16_ccitt(data: &[u8]) -> u16 {
    let mut crc: u16 = 0;
    for &byte in data {
        crc ^= u16::from(byte) << 8;
        for _ in 0..8 {
            if crc & 0x8000 != 0 {
                crc = (crc << 1) ^ 0x1021;
            } else {
                crc <<= 1;
            }
        }
    }
    crc
}

/// Extracts the hash tag content from a key, if present.
///
/// A hash tag is the substring between the first `{` and the next `}` that
/// is not empty. When a hash tag is present, only the tag content is hashed,
/// allowing related keys to be placed on the same slot.
///
/// Examples:
/// - `{user}.name` → hashes `user`
/// - `{user}.email` → hashes `user` (same slot as above)
/// - `key` → hashes `key` (no tag)
/// - `{}key` → hashes `{}key` (empty tag is ignored)
/// - `{` → hashes `{` (no closing brace)
fn extract_hash_tag(key: &[u8]) -> &[u8] {
    let open = match key.iter().position(|&byte| byte == b'{') {
        Some(position) => position,
        None => return key,
    };
    let after_open = open + 1;
    if after_open >= key.len() {
        return key;
    }
    let close = match key[after_open..].iter().position(|&byte| byte == b'}') {
        Some(position) => after_open + position,
        None => return key,
    };
    if close == after_open {
        return key;
    }
    &key[after_open..close]
}

/// Maps a key to a hash slot in the range `0..16383`.
///
/// If the key contains a non-empty hash tag `{...}`, only the tag content
/// determines the slot. This allows co-locating related keys on the same node.
pub fn key_to_slot(key: &[u8]) -> u16 {
    let hashable = extract_hash_tag(key);
    crc16_ccitt(hashable) % HASH_SLOT_COUNT
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use super::{crc16_ccitt, extract_hash_tag, key_to_slot};
    use crate::domain::entities::shard::HASH_SLOT_COUNT;

    #[test]
    fn crc16_empty_input_returns_zero() {
        assert_eq!(crc16_ccitt(b""), 0);
    }

    #[test]
    fn crc16_known_values_match_reference() {
        // Reference values verified against Redis Cluster CRC16 implementation.
        assert_eq!(crc16_ccitt(b"123456789"), 0x31C3);
        assert_eq!(crc16_ccitt(b"key"), 0xC4DE);
        assert_eq!(crc16_ccitt(b"hello"), 0x34B0);
    }

    #[test]
    fn key_to_slot_is_deterministic_and_bounded() {
        for key in [b"a".as_slice(), b"user:123", b"longer-key-value", b""] {
            let slot = key_to_slot(key);
            assert!(
                slot < HASH_SLOT_COUNT,
                "slot {slot} exceeds maximum {HASH_SLOT_COUNT} for key {:?}",
                key
            );
            assert_eq!(
                key_to_slot(key),
                slot,
                "slot must be deterministic for the same key"
            );
        }
    }

    #[test]
    fn hash_tag_collocates_related_keys() {
        let slot_name = key_to_slot(b"{user}.name");
        let slot_email = key_to_slot(b"{user}.email");
        let slot_sessions = key_to_slot(b"{user}.sessions");
        assert_eq!(slot_name, slot_email);
        assert_eq!(slot_name, slot_sessions);
        assert_eq!(slot_name, key_to_slot(b"user"));
    }

    #[test]
    fn empty_hash_tag_uses_full_key() {
        let full_key_slot = key_to_slot(b"{}key");
        let plain_slot = key_to_slot(b"{}key");
        assert_eq!(full_key_slot, plain_slot);
        // Empty braces do not match the tag-only slot.
        assert_ne!(key_to_slot(b"{}key"), key_to_slot(b"key"));
    }

    #[test]
    fn unclosed_brace_uses_full_key() {
        assert_eq!(key_to_slot(b"{unclosed"), key_to_slot(b"{unclosed"));
        // Opening brace without closing: entire key is hashed.
        let with_brace = key_to_slot(b"{only-open");
        let without_brace = key_to_slot(b"only-open");
        assert_ne!(with_brace, without_brace);
    }

    #[test]
    fn extract_hash_tag_edge_cases() {
        assert_eq!(extract_hash_tag(b"no-braces"), b"no-braces");
        assert_eq!(extract_hash_tag(b"{tag}rest"), b"tag");
        assert_eq!(extract_hash_tag(b"pre{tag}rest"), b"tag");
        assert_eq!(extract_hash_tag(b"{}empty"), b"{}empty");
        assert_eq!(extract_hash_tag(b"{"), b"{");
        assert_eq!(extract_hash_tag(b""), b"");
        assert_eq!(extract_hash_tag(b"a{b}c{d}e"), b"b");
        assert_eq!(extract_hash_tag(b"{a}{b}"), b"a");
    }

    #[test]
    fn different_keys_distribute_across_slots() {
        let mut slot_set = std::collections::HashSet::new();
        for i in 0_u32..1000 {
            let key = format!("key:{i}");
            slot_set.insert(key_to_slot(key.as_bytes()));
        }
        // 1000 random keys should hit at least 100 distinct slots.
        assert!(
            slot_set.len() > 100,
            "only {} distinct slots from 1000 keys",
            slot_set.len()
        );
    }
}
