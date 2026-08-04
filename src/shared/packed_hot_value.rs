use std::alloc::{Layout, alloc, dealloc, handle_alloc_error};
use std::fmt;
use std::hash::{Hash, Hasher};
use std::ops::Deref;
use std::ptr::NonNull;
use std::slice;
use std::sync::atomic::{AtomicU32, Ordering, fence};

const REFERENCE_COUNT_OFFSET: usize = 0;
const KEY_LENGTH_OFFSET: usize = 4;
const VALUE_LENGTH_OFFSET: usize = 8;
const FLAGS_OFFSET: usize = 12;
const VALUE_POINTER_OFFSET: usize = 16;
const BASE_HEADER_BYTES: usize = 24;
const TTL_HEADER_BYTES: usize = 32;
const TTL_DEADLINE_OFFSET: usize = BASE_HEADER_BYTES;
const HAS_TTL: u32 = 1;
const CONTROL_ALIGNMENT: usize = 8;
const MAX_REFERENCE_COUNT: u32 = i32::MAX as u32;

/// Immutable HOT key/value storage with a thin, intrusive reference count.
///
/// The control allocation contains lengths, the value pointer, optional TTL,
/// and the key bytes. Value bytes use their own exact-size allocation so a
/// 256-byte payload stays in mimalloc's 256-byte class instead of the 320-byte
/// class required by a fused 19-byte key and value.
pub(crate) struct PackedHotValue {
    control: NonNull<u8>,
}

// SAFETY: construction fully initializes immutable key/value metadata before
// publication. The only mutable field is the atomic reference count. The last
// owner releases both allocations after an Acquire fence.
unsafe impl Send for PackedHotValue {}
// SAFETY: all bytes and metadata are immutable after construction, and shared
// ownership is coordinated by the atomic reference count.
unsafe impl Sync for PackedHotValue {}

impl PackedHotValue {
    pub(crate) fn new(key: &[u8], value: &[u8], expires_at_ms: Option<u64>) -> Self {
        let key_len = u32::try_from(key.len()).expect("validated HOT key length fits u32");
        let value_len = u32::try_from(value.len()).expect("validated HOT value length fits u32");
        let header_bytes = if expires_at_ms.is_some() {
            TTL_HEADER_BYTES
        } else {
            BASE_HEADER_BYTES
        };
        let control_layout = control_layout(header_bytes, key.len());
        let control = allocate(control_layout);
        let value_layout = byte_layout(value.len());
        let value_pointer = if value.is_empty() {
            NonNull::<u8>::dangling()
        } else {
            let pointer = allocate(value_layout);
            // SAFETY: pointer references value.len() writable bytes and the
            // source is a distinct initialized slice of the same length.
            unsafe {
                pointer
                    .as_ptr()
                    .copy_from_nonoverlapping(value.as_ptr(), value.len())
            };
            pointer
        };

        // SAFETY: control points to a fresh allocation with the layout derived
        // above. Every write is aligned for its type and remains in bounds.
        unsafe {
            control
                .as_ptr()
                .add(REFERENCE_COUNT_OFFSET)
                .cast::<AtomicU32>()
                .write(AtomicU32::new(1));
            control
                .as_ptr()
                .add(KEY_LENGTH_OFFSET)
                .cast::<u32>()
                .write(key_len);
            control
                .as_ptr()
                .add(VALUE_LENGTH_OFFSET)
                .cast::<u32>()
                .write(value_len);
            control
                .as_ptr()
                .add(FLAGS_OFFSET)
                .cast::<u32>()
                .write(if expires_at_ms.is_some() { HAS_TTL } else { 0 });
            control
                .as_ptr()
                .add(VALUE_POINTER_OFFSET)
                .cast::<NonNull<u8>>()
                .write(value_pointer);
            if let Some(deadline) = expires_at_ms {
                control
                    .as_ptr()
                    .add(TTL_DEADLINE_OFFSET)
                    .cast::<u64>()
                    .write(deadline);
            }
            control
                .as_ptr()
                .add(header_bytes)
                .copy_from_nonoverlapping(key.as_ptr(), key.len());
        }

        Self { control }
    }

    pub(crate) fn key(&self) -> &[u8] {
        let header_bytes = self.header_bytes();
        let key_len = self.key_len();
        // SAFETY: construction allocated header_bytes + key_len bytes and the
        // immutable key occupies exactly this trailing region.
        unsafe { slice::from_raw_parts(self.control.as_ptr().add(header_bytes), key_len) }
    }

    pub(crate) fn value(&self) -> &[u8] {
        let value_len = self.value_len();
        // SAFETY: non-empty values point to a live immutable allocation owned
        // by this control block. A dangling non-null pointer is valid for len 0.
        unsafe { slice::from_raw_parts(self.value_pointer().as_ptr(), value_len) }
    }

    pub(crate) fn is_expired(&self, now_ms: u64) -> bool {
        self.expires_at_ms()
            .is_some_and(|deadline| now_ms >= deadline)
    }

    pub(crate) fn has_ttl(&self) -> bool {
        self.flags() & HAS_TTL != 0
    }

    pub(crate) fn same_allocation(&self, other: &Self) -> bool {
        self.control == other.control
    }

    #[cfg(test)]
    pub(crate) fn requested_control_bytes(&self) -> usize {
        self.header_bytes().saturating_add(self.key_len())
    }

    #[cfg(test)]
    pub(crate) fn reference_count_for_test(&self) -> u32 {
        self.reference_count().load(Ordering::Relaxed)
    }

    fn expires_at_ms(&self) -> Option<u64> {
        if !self.has_ttl() {
            return None;
        }
        // SAFETY: TTL records allocate the extended header and initialize the
        // aligned u64 deadline at TTL_DEADLINE_OFFSET.
        Some(unsafe {
            self.control
                .as_ptr()
                .add(TTL_DEADLINE_OFFSET)
                .cast::<u64>()
                .read()
        })
    }

    fn reference_count(&self) -> &AtomicU32 {
        // SAFETY: the first field is an initialized AtomicU32 and the control
        // allocation is aligned to CONTROL_ALIGNMENT.
        unsafe {
            &*self
                .control
                .as_ptr()
                .add(REFERENCE_COUNT_OFFSET)
                .cast::<AtomicU32>()
        }
    }

    fn key_len(&self) -> usize {
        self.read_u32(KEY_LENGTH_OFFSET) as usize
    }

    fn value_len(&self) -> usize {
        self.read_u32(VALUE_LENGTH_OFFSET) as usize
    }

    fn flags(&self) -> u32 {
        self.read_u32(FLAGS_OFFSET)
    }

    fn read_u32(&self, offset: usize) -> u32 {
        // SAFETY: all u32 metadata offsets are aligned, initialized, and live
        // for as long as at least one PackedHotValue owns the control block.
        unsafe { self.control.as_ptr().add(offset).cast::<u32>().read() }
    }

    fn value_pointer(&self) -> NonNull<u8> {
        // SAFETY: the aligned pointer field is initialized during construction.
        unsafe {
            self.control
                .as_ptr()
                .add(VALUE_POINTER_OFFSET)
                .cast::<NonNull<u8>>()
                .read()
        }
    }

    fn header_bytes(&self) -> usize {
        if self.has_ttl() {
            TTL_HEADER_BYTES
        } else {
            BASE_HEADER_BYTES
        }
    }
}

impl Clone for PackedHotValue {
    fn clone(&self) -> Self {
        let previous = self.reference_count().fetch_add(1, Ordering::Relaxed);
        if previous >= MAX_REFERENCE_COUNT {
            std::process::abort();
        }
        Self {
            control: self.control,
        }
    }
}

impl Drop for PackedHotValue {
    fn drop(&mut self) {
        if self.reference_count().fetch_sub(1, Ordering::Release) != 1 {
            return;
        }
        fence(Ordering::Acquire);

        let value_len = self.value_len();
        let value_pointer = self.value_pointer();
        let control_layout = control_layout(self.header_bytes(), self.key_len());
        // SAFETY: this is the final reference. Both pointers were allocated by
        // allocate with these exact layouts and have not been deallocated yet.
        unsafe {
            if value_len != 0 {
                dealloc(value_pointer.as_ptr(), byte_layout(value_len));
            }
            dealloc(self.control.as_ptr(), control_layout);
        }
    }
}

impl Deref for PackedHotValue {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        self.value()
    }
}

impl AsRef<[u8]> for PackedHotValue {
    fn as_ref(&self) -> &[u8] {
        self.value()
    }
}

impl fmt::Debug for PackedHotValue {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PackedHotValue")
            .field("key_len", &self.key_len())
            .field("value_len", &self.value_len())
            .field("has_ttl", &self.has_ttl())
            .finish_non_exhaustive()
    }
}

impl PartialEq for PackedHotValue {
    fn eq(&self, other: &Self) -> bool {
        self.value() == other.value()
    }
}

impl Eq for PackedHotValue {}

pub(crate) struct PackedHotKey(pub(crate) PackedHotValue);

impl std::borrow::Borrow<[u8]> for PackedHotKey {
    fn borrow(&self) -> &[u8] {
        self.0.key()
    }
}

impl Hash for PackedHotKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.key().hash(state);
    }
}

impl PartialEq for PackedHotKey {
    fn eq(&self, other: &Self) -> bool {
        self.0.key() == other.0.key()
    }
}

impl Eq for PackedHotKey {}

fn control_layout(header_bytes: usize, key_len: usize) -> Layout {
    Layout::from_size_align(header_bytes.saturating_add(key_len), CONTROL_ALIGNMENT)
        .expect("validated HOT key length produces a valid control layout")
}

fn byte_layout(len: usize) -> Layout {
    Layout::array::<u8>(len).expect("validated HOT value length produces a valid byte layout")
}

fn allocate(layout: Layout) -> NonNull<u8> {
    // SAFETY: layout is non-zero and valid. Allocation failure is handled by
    // the standard process-level allocation error handler, matching Vec/Bytes.
    let pointer = unsafe { alloc(layout) };
    NonNull::new(pointer).unwrap_or_else(|| handle_alloc_error(layout))
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use std::mem::size_of;
    use std::sync::Arc;
    use std::thread;

    use super::{PackedHotKey, PackedHotValue};

    #[test]
    fn packed_owner_is_pointer_sized_and_preserves_binary_slices() {
        assert_eq!(size_of::<PackedHotValue>(), size_of::<usize>());
        assert_eq!(size_of::<PackedHotKey>(), size_of::<usize>());

        let value = PackedHotValue::new(&[0, 255, 1], &[2, 0, 255, 3], None);
        assert_eq!(value.key(), &[0, 255, 1]);
        assert_eq!(value.value(), &[2, 0, 255, 3]);
        assert_eq!(value.requested_control_bytes(), 27);
        assert!(!value.has_ttl());
        assert!(!value.is_expired(u64::MAX));
    }

    #[test]
    fn optional_ttl_uses_only_the_extended_control_header() {
        let key = [b'k'; 19];
        let permanent = PackedHotValue::new(&key, &[7; 256], None);
        let expiring = PackedHotValue::new(&key, &[7; 256], Some(42));

        assert_eq!(permanent.requested_control_bytes(), 43);
        assert_eq!(expiring.requested_control_bytes(), 51);
        assert!(!expiring.is_expired(41));
        assert!(expiring.is_expired(42));
        assert!(expiring.is_expired(u64::MAX));
    }

    #[test]
    fn empty_values_have_a_valid_zero_length_view() {
        let value = PackedHotValue::new(b"empty", b"", None);
        assert_eq!(value.value(), b"");
        assert_eq!(value.as_ref(), b"");
    }

    #[test]
    fn clones_keep_both_allocations_alive_until_the_last_drop() {
        let original = PackedHotValue::new(b"key", b"value", None);
        let clone = original.clone();
        assert!(original.same_allocation(&clone));
        drop(original);
        assert_eq!(clone.key(), b"key");
        assert_eq!(clone.value(), b"value");
    }

    #[test]
    fn immutable_clones_are_safe_to_read_across_threads() {
        let value = Arc::new(PackedHotValue::new(b"key", &[9; 256], None));
        let workers = (0..8)
            .map(|_| {
                let value = Arc::clone(&value);
                thread::spawn(move || {
                    for _ in 0..1_000 {
                        let clone = value.as_ref().clone();
                        assert_eq!(clone.key(), b"key");
                        assert_eq!(clone.value(), &[9; 256]);
                    }
                })
            })
            .collect::<Vec<_>>();

        for worker in workers {
            worker.join().expect("packed value reader");
        }
    }
}
