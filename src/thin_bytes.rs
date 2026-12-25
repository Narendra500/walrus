use std::{
    alloc::{self, Layout},
    borrow::Borrow,
    cmp::Ordering as CmpOrdering,
    fmt,
    hash::{Hash, Hasher},
    mem::{align_of, size_of},
    ops::Deref,
    ptr::{self, NonNull},
    slice,
    sync::atomic::{self, AtomicU32, Ordering},
};

use bytes::Bytes;

/// Allocation header placed immediately before the byte payload in a single heap allocation.
///
/// Using `AtomicU32` + `u32` keeps the header to 8 bytes (4-byte aligned), so payloads of
/// 1..=8 bytes fit in jemalloc's 16-byte size class instead of rounding up to 32 bytes.
#[repr(C)]
struct Header {
    refcount: AtomicU32,
    len: u32,
}

const MAX_REFCOUNT: u32 = i32::MAX as u32;

// Header is 8 bytes, and payload immediately follows `Header` with no padding
// because `align_of::<u8>() == 1`.
const _: () = assert!(size_of::<Header>() == 8);
const _: () = assert!(align_of::<Header>() >= align_of::<u8>());

/// Shared static sentinel for empty `ThinBytes` so empty values never allocate or mutate atomics.
static EMPTY_HEADER: Header = Header {
    refcount: AtomicU32::new(0),
    len: 0,
};

/// Single-allocation, reference-counted, 8-byte (thin-pointer) immutable byte slice.
///
/// Heap layout for non-empty instances: `[Header][u8; len]`.
/// Empty instances point to a static sentinel and perform zero heap allocations.
#[repr(transparent)]
pub struct ThinBytes {
    /// Base pointer to the allocation (`NonNull<u8>` preserves full allocation provenance
    /// under Stacked/Tree Borrows).
    ptr: NonNull<u8>,
}

// SAFETY: `Header.refcount` is synchronized atomically and the payload bytes are immutable
// after initialization.
unsafe impl Send for ThinBytes {}
unsafe impl Sync for ThinBytes {}

impl ThinBytes {
    /// Returns a zero-allocation empty `ThinBytes`.
    #[inline]
    pub fn empty() -> Self {
        let ptr = (&raw const EMPTY_HEADER).cast::<u8>() as *mut u8;
        // SAFETY: `EMPTY_HEADER` is a static item, so its address is always non-null.
        Self {
            ptr: unsafe { NonNull::new_unchecked(ptr) },
        }
    }

    /// Copies `slice` into a single heap allocation prefixed with a reference-counted header.
    /// Returns the static empty sentinel without allocating when `slice.is_empty()`.
    pub fn from_slice(slice: &[u8]) -> Self {
        if slice.is_empty() {
            return Self::empty();
        }

        let len = slice.len();
        let len_u32 = u32::try_from(len).expect("ThinBytes length exceeds u32::MAX");
        let (layout, data_offset) = layout_for(len);

        // SAFETY: `layout.size() > 0` because `size_of::<Header>() > 0`.
        let raw = unsafe { alloc::alloc(layout) };
        let Some(ptr) = NonNull::new(raw) else {
            alloc::handle_alloc_error(layout);
        };

        unsafe {
            let header = ptr.as_ptr().cast::<Header>();
            (&raw mut (*header).refcount).write(AtomicU32::new(1));
            (&raw mut (*header).len).write(len_u32);

            let dst = ptr.as_ptr().add(data_offset);
            ptr::copy_nonoverlapping(slice.as_ptr(), dst, len);
        }

        Self { ptr }
    }

    #[inline]
    fn is_empty_sentinel(&self) -> bool {
        ptr::eq(self.ptr.as_ptr().cast::<Header>(), &raw const EMPTY_HEADER)
    }

    #[inline]
    fn header_ptr(&self) -> *const Header {
        self.ptr.as_ptr().cast::<Header>()
    }

    /// Returns the number of bytes stored.
    #[inline]
    pub fn len(&self) -> usize {
        if self.is_empty_sentinel() {
            return 0;
        }
        // SAFETY: `self.ptr` points to an initialized `Header` for the lifetime of `&self`.
        unsafe { (&raw const (*self.header_ptr()).len).read() as usize }
    }

    /// Returns `true` if no bytes are stored.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.is_empty_sentinel()
    }

    /// Returns the stored bytes as a slice.
    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        if self.is_empty_sentinel() {
            return &[];
        }
        // SAFETY: For non-sentinel instances, `self.ptr` owns full provenance over
        // `[Header][u8; len]`, and the payload bytes are initialized and immutable.
        unsafe {
            let len = (&raw const (*self.header_ptr()).len).read() as usize;
            let data = self.ptr.as_ptr().add(size_of::<Header>());
            slice::from_raw_parts(data, len)
        }
    }
}

/// Computes the padded allocation `Layout` and payload byte offset for a payload of `len` bytes.
#[inline]
fn layout_for(len: usize) -> (Layout, usize) {
    let header = Layout::new::<Header>();
    let payload = Layout::array::<u8>(len).expect("ThinBytes length overflow");
    let (layout, data_offset) = header.extend(payload).expect("ThinBytes layout overflow");
    (layout.pad_to_align(), data_offset)
}

impl Clone for ThinBytes {
    #[inline]
    fn clone(&self) -> Self {
        if self.is_empty_sentinel() {
            return Self { ptr: self.ptr };
        }

        // SAFETY: Non-sentinel `self.ptr` points to a live `Header` with at least one owner.
        let refcount = unsafe { &*(&raw const (*self.header_ptr()).refcount) };
        let prev = refcount.fetch_add(1, Ordering::Relaxed);
        if prev > MAX_REFCOUNT {
            std::process::abort();
        }

        Self { ptr: self.ptr }
    }
}

impl Drop for ThinBytes {
    #[inline]
    fn drop(&mut self) {
        if self.is_empty_sentinel() {
            return;
        }

        // SAFETY: Non-sentinel `self.ptr` points to a live `Header`.
        let refcount = unsafe { &*(&raw const (*self.header_ptr()).refcount) };
        if refcount.fetch_sub(1, Ordering::Release) != 1 {
            return;
        }

        // Synchronize with all preceding `Release` decrements on other threads before deallocating.
        atomic::fence(Ordering::Acquire);

        // SAFETY: We hold the sole remaining reference; reconstruct the exact allocation layout.
        unsafe {
            let len = (&raw const (*self.header_ptr()).len).read() as usize;
            let (layout, _) = layout_for(len);
            alloc::dealloc(self.ptr.as_ptr(), layout);
        }
    }
}

impl Default for ThinBytes {
    #[inline]
    fn default() -> Self {
        Self::empty()
    }
}

impl Deref for ThinBytes {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

impl AsRef<[u8]> for ThinBytes {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl Borrow<[u8]> for ThinBytes {
    #[inline]
    fn borrow(&self) -> &[u8] {
        self.as_slice()
    }
}

impl PartialEq for ThinBytes {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        ptr::eq(self.ptr.as_ptr(), other.ptr.as_ptr()) || self.as_slice() == other.as_slice()
    }
}

impl Eq for ThinBytes {}

impl PartialEq<[u8]> for ThinBytes {
    #[inline]
    fn eq(&self, other: &[u8]) -> bool {
        self.as_slice() == other
    }
}

impl PartialEq<&[u8]> for ThinBytes {
    #[inline]
    fn eq(&self, other: &&[u8]) -> bool {
        self.as_slice() == *other
    }
}

impl PartialOrd for ThinBytes {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

impl Ord for ThinBytes {
    #[inline]
    fn cmp(&self, other: &Self) -> CmpOrdering {
        self.as_slice().cmp(other.as_slice())
    }
}

impl Hash for ThinBytes {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_slice().hash(state);
    }
}

impl fmt::Debug for ThinBytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&Bytes::copy_from_slice(self.as_slice()), f)
    }
}

impl From<&[u8]> for ThinBytes {
    #[inline]
    fn from(value: &[u8]) -> Self {
        Self::from_slice(value)
    }
}

impl From<&str> for ThinBytes {
    #[inline]
    fn from(value: &str) -> Self {
        Self::from_slice(value.as_bytes())
    }
}

impl From<Vec<u8>> for ThinBytes {
    #[inline]
    fn from(value: Vec<u8>) -> Self {
        Self::from_slice(&value)
    }
}

impl From<String> for ThinBytes {
    #[inline]
    fn from(value: String) -> Self {
        Self::from_slice(value.as_bytes())
    }
}

impl From<Bytes> for ThinBytes {
    #[inline]
    fn from(value: Bytes) -> Self {
        Self::from_slice(&value)
    }
}

impl From<ThinBytes> for Bytes {
    #[inline]
    fn from(value: ThinBytes) -> Self {
        Bytes::copy_from_slice(value.as_slice())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::thread;

    #[test]
    fn size_and_niche() {
        assert_eq!(size_of::<Header>(), 8);
        assert_eq!(size_of::<ThinBytes>(), size_of::<usize>());
        assert_eq!(size_of::<Option<ThinBytes>>(), size_of::<usize>());
        // 8-byte header + 5-byte payload ("value") = 13 B, padded to 4 B align = 16 B.
        assert_eq!(layout_for(5).0.size(), 16);
    }

    #[test]
    fn empty_sentinel_no_alloc() {
        let a = ThinBytes::empty();
        let b = ThinBytes::from_slice(&[]);
        let c = a.clone();
        assert!(a.is_empty());
        assert_eq!(a.len(), 0);
        assert_eq!(a.as_slice(), b"");
        assert_eq!(a, b);
        assert_eq!(b, c);
        assert!(ptr::eq(a.ptr.as_ptr(), b.ptr.as_ptr()));
    }

    #[test]
    fn roundtrip_clone_borrow_hash_ord() {
        let a = ThinBytes::from_slice(b"hello walrus");
        let b = a.clone();
        let c = ThinBytes::from("hello world");

        assert_eq!(a.len(), 12);
        assert_eq!(&*a, b"hello walrus");
        assert_eq!(a, b);
        assert_ne!(a, c);
        assert!(a < c);

        let mut map = HashMap::new();
        map.insert(a.clone(), 42);
        assert_eq!(map.get(b"hello walrus".as_slice()), Some(&42));
        assert_eq!(map.get(b"missing".as_slice()), None);
    }

    #[test]
    fn multithreaded_clone_and_drop() {
        let shared = ThinBytes::from_slice(b"concurrent payload with enough bytes");
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let s = shared.clone();
                thread::spawn(move || {
                    for _ in 0..500 {
                        let c = s.clone();
                        assert_eq!(c.as_slice(), b"concurrent payload with enough bytes");
                    }
                })
            })
            .collect();

        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(shared.as_slice(), b"concurrent payload with enough bytes");
    }

    #[test]
    fn from_and_into_bytes() {
        let raw = Bytes::from_static(b"walrus");
        let tb = ThinBytes::from(raw);
        let back: Bytes = tb.into();
        assert_eq!(back, Bytes::from_static(b"walrus"));
    }

    #[test]
    fn various_lengths_for_alignment() {
        for len in 1..=65 {
            let src: Vec<u8> = (0..len).map(|i| (i & 0xff) as u8).collect();
            let tb = ThinBytes::from_slice(&src);
            assert_eq!(tb.len(), len);
            assert_eq!(tb.as_slice(), src.as_slice());
        }
    }
}
