use ahash;
use dashmap::{
    DashMap,
    mapref::one::{Ref, RefMut},
};
use futures::{StreamExt, stream::FuturesUnordered};
use std::{
    collections::BTreeSet,
    fmt,
    hash::{Hash, Hasher},
    mem::size_of,
    ops::Deref,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::{
    sync::Notify,
    time::{self, Duration, Instant},
};

use crate::{
    chunked_vector::ChunkedVec, errors::WalrusError, frame::Frame, parse, thin_bytes::ThinBytes,
};

/// Maximum payload length stored inline inside `Data` without heap allocation.
pub const INLINE_CAP: usize = 14;

/// Fixed-capacity inline byte buffer (15 bytes, align 1) for Small String Optimization inside
/// the 16-byte `Data` enum.
#[derive(Clone, Copy)]
pub struct InlineBytes {
    len: u8,
    buf: [u8; INLINE_CAP],
}

impl InlineBytes {
    /// Creates an `InlineBytes` containing a copy of `slice`.
    ///
    /// # Panics
    /// Panics if `slice.len() > INLINE_CAP`.
    #[inline]
    pub fn new(slice: &[u8]) -> Self {
        assert!(slice.len() <= INLINE_CAP, "slice exceeds INLINE_CAP");
        let mut buf = [0u8; INLINE_CAP];
        buf[..slice.len()].copy_from_slice(slice);
        Self {
            len: slice.len() as u8,
            buf,
        }
    }

    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        &self.buf[..self.len as usize]
    }
}

impl Deref for InlineBytes {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

impl AsRef<[u8]> for InlineBytes {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl PartialEq for InlineBytes {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl Eq for InlineBytes {}

impl Hash for InlineBytes {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_slice().hash(state);
    }
}

impl fmt::Debug for InlineBytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&bytes::Bytes::copy_from_slice(self.as_slice()), f)
    }
}

/// Data stored in an entry.
#[derive(Clone, Debug)]
pub enum Data {
    InlineBytes(InlineBytes),
    InlineString(InlineBytes),
    Bytes(ThinBytes),
    Array(Box<ChunkedVec<Data>>),
    String(ThinBytes),
    Integer(i64),
    Double(f64),
}

const _: () = assert!(size_of::<Data>() == 16);

impl PartialEq for Data {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Data::InlineBytes(a), Data::InlineBytes(b)) => a == b,
            (Data::InlineBytes(a), Data::Bytes(b)) => a.as_slice() == b.as_slice(),
            (Data::Bytes(a), Data::InlineBytes(b)) => a.as_slice() == b.as_slice(),
            (Data::Bytes(a), Data::Bytes(b)) => a == b,
            (Data::InlineString(a), Data::InlineString(b)) => a == b,
            (Data::InlineString(a), Data::String(b)) => a.as_slice() == b.as_slice(),
            (Data::String(a), Data::InlineString(b)) => a.as_slice() == b.as_slice(),
            (Data::String(a), Data::String(b)) => a == b,
            (Data::Integer(a), Data::Integer(b)) => a == b,
            (Data::Double(a), Data::Double(b)) => a == b,
            (Data::Array(a), Data::Array(b)) => a == b,
            _ => false,
        }
    }
}

/// Single entry in key-value store.
pub(crate) struct Entry {
    pub(crate) data: Data,
    pub(crate) expires_at: Option<Instant>,
}

/// State of the Db.
struct State {
    /// Dashmap using ahash hashing algorithm providing better performance compared to SipHash.
    entries: DashMap<ThinBytes, Entry, ahash::RandomState>,

    /// Tracks key's Time To Live.
    /// Binary Tree Set is used to the value expiring next.
    /// It is possible to have two values expire at same instant.
    /// A unique key is used to break these ties.
    /// std::sync::Mutex is used here as its cheaper to just wait for BTreeSet operation than wait
    /// for context switiching if using tokio::sync::Mutex
    expirations: Mutex<BTreeSet<(Instant, ThinBytes)>>,

    /// Indicates if Db instance is shutting down. Background tasks are signaled to exit
    /// when this is true.
    shutdown: AtomicBool,

    /// Map of keys to Notification triggers.
    blocking_keys: DashMap<ThinBytes, Arc<Notify>>,
}

/// Shared state.
struct Shared {
    state: State,
    /// Notifies the background task handling entry expiration.
    /// The background task waits to be notified, then checks for expired values
    /// or the shutdown signal.
    background_task: Notify,
}

/// Shared across all connections.
/// When `Db` instance is created a background task is created to expire values after the
/// requested duration has elapsed. This task terminates when `Db` instance is dropped.
#[derive(Clone)]
pub struct Db {
    shared: Arc<Shared>,
}

/// Wrapper around `Db` instance, allows for cleanup of the `Db` by signalling the background
/// purge task to shutdown when this struct is dropped.
pub(crate) struct DbDropGuard {
    db: Db,
}

impl Data {
    /// Construct a byte value, storing inline when `slice.len() <= INLINE_CAP`.
    #[inline]
    pub fn from_bytes(slice: &[u8]) -> Data {
        if slice.len() <= INLINE_CAP {
            Data::InlineBytes(InlineBytes::new(slice))
        } else {
            Data::Bytes(ThinBytes::from_slice(slice))
        }
    }

    /// Construct a simple-string value, storing inline when `slice.len() <= INLINE_CAP`.
    #[inline]
    pub fn from_string(slice: &[u8]) -> Data {
        if slice.len() <= INLINE_CAP {
            Data::InlineString(InlineBytes::new(slice))
        } else {
            Data::String(ThinBytes::from_slice(slice))
        }
    }

    /// Borrow the underlying byte slice for any byte or string variant (inline or heap).
    #[inline]
    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Data::InlineBytes(b) | Data::InlineString(b) => Some(b.as_slice()),
            Data::Bytes(b) | Data::String(b) => Some(b.as_slice()),
            Data::Integer(_) | Data::Double(_) | Data::Array(_) => None,
        }
    }

    /// Try to convert `Frame` to `Vec<Data>`.
    pub(crate) fn frame_to_data_vec(frame: Frame) -> Result<Vec<Data>, WalrusError> {
        match frame {
            Frame::Array(arr) => arr
                .into_iter()
                .map(Data::try_from)
                .collect::<Result<Vec<_>, _>>()
                .map_err(Into::into),
            other => Ok(vec![Data::try_from(other)?]),
        }
    }
}

impl Db {
    /// Create a new empty `Db` instance.
    pub fn new() -> Db {
        let shared = Arc::new(Shared {
            state: State {
                entries: DashMap::with_capacity_and_hasher_and_shard_amount(
                    512,
                    ahash::RandomState::new(),
                    64,
                ),
                expirations: Mutex::new(BTreeSet::new()),
                shutdown: AtomicBool::new(false),
                blocking_keys: DashMap::new(),
            },
            background_task: Notify::new(),
        });

        // Start the background task for purging expired keys passing shared Db state.
        tokio::spawn(purge_expired_tasks(shared.clone()));

        Db { shared }
    }

    /// Get the value associated with a key.
    ///
    /// Returns `None` if no value is associated with the key.
    pub fn get(&self, key: &[u8]) -> Option<Data> {
        // clone here is shallow as data is stored using `ThinBytes`.
        self.shared
            .state
            .entries
            .get(key)
            .map(|entry| entry.data.clone())
    }

    pub(crate) fn get_mut(&self, key: &[u8]) -> Option<RefMut<'_, ThinBytes, Entry>> {
        self.shared.state.entries.get_mut(key)
    }

    pub(crate) fn get_ref(&self, key: &[u8]) -> Option<Ref<'_, ThinBytes, Entry>> {
        self.shared.state.entries.get(key)
    }

    /// Insert key value pair into db.
    /// Optional expire determines the duration until the key expires.
    /// If key already exists, its old value is replaced in place without reallocating the key.
    pub(crate) fn set(&self, key: &[u8], value: Data, expire: Option<Duration>) {
        let mut notify = false;

        let expires_at = expire.map(|duration| {
            // Calculate the instant at which key will expire.
            let when = Instant::now() + duration;

            // Set notify to true if new key will expire earlier than current scheduled next
            // expiration.
            notify = self
                .shared
                .state
                .next_expiration()
                .map(|expiration| when < expiration)
                .unwrap_or(true);

            when
        });

        // Update existing entries in place to avoid allocating a new `ThinBytes` key.
        // Drop DashMap guards before locking `expirations` to avoid deadlock with
        // `purge_expired_keys`.
        let (prev_expires_at, stored_key) =
            if let Some(mut entry) = self.shared.state.entries.get_mut(key) {
                let prev_exp = entry.expires_at;
                entry.data = value;
                entry.expires_at = expires_at;
                let key_for_exp = if prev_exp.is_some() || expires_at.is_some() {
                    Some(entry.key().clone())
                } else {
                    None
                };
                (prev_exp, key_for_exp)
            } else {
                let owned_key = ThinBytes::from_slice(key);
                let key_for_exp = expires_at.map(|_| owned_key.clone());
                let prev = self.shared.state.entries.insert(
                    owned_key,
                    Entry {
                        data: value,
                        expires_at,
                    },
                );
                let prev_exp = prev.and_then(|p| p.expires_at);
                let key_for_exp = match (key_for_exp, prev_exp) {
                    (Some(k), _) => Some(k),
                    (None, Some(_)) => Some(ThinBytes::from_slice(key)),
                    (None, None) => None,
                };
                (prev_exp, key_for_exp)
            };

        // If prev entry was present then remove its expiration to avoid stale entries.
        if let (Some(when), Some(k)) = (prev_expires_at, &stored_key) {
            self.shared
                .state
                .expirations
                .lock()
                .unwrap()
                .remove(&(when, k.clone()));
        }

        // Track the expiration of new entry.
        if let (Some(when), Some(k)) = (expires_at, stored_key) {
            self.shared
                .state
                .expirations
                .lock()
                .unwrap()
                .insert((when, k));
        }

        // Notify the background task if it needs to update its state to reflect new expiration.
        if notify {
            self.shared.background_task.notify_one();
        }
    }

    /// Pop the first element of an array.
    /// Returns `None` if the array is empty or key does not exist.
    /// Returns `Err` if key holds a non-array value.
    pub(crate) fn pop_front(&self, key: &[u8]) -> Result<Option<Data>, WalrusError> {
        let mut remove = false;
        let data = {
            let maybe_entry = self.shared.state.entries.get_mut(key);
            if let Some(mut entry) = maybe_entry {
                match entry.data {
                    Data::Array(ref mut arr) => {
                        let data = arr.pop_front();
                        if arr.is_empty() {
                            remove = true;
                        }
                        Ok(data)
                    }
                    _ => Err(WalrusError::WrongType),
                }
            } else {
                return Ok(None);
            }
        };

        if remove {
            self.shared.state.entries.remove(key);
        }

        data
    }

    /// Pop the last element of an array.
    /// Returns `None` if the array is empty or key does not exist.
    /// Returns `Err` if key holds a non-array value.
    pub(crate) fn pop_back(&self, key: &[u8]) -> Result<Option<Data>, WalrusError> {
        let mut remove = false;
        let data = {
            let maybe_entry = self.shared.state.entries.get_mut(key);
            if let Some(mut entry) = maybe_entry {
                match entry.data {
                    Data::Array(ref mut arr) => {
                        let data = arr.pop_back();
                        if arr.is_empty() {
                            remove = true;
                        }
                        Ok(data)
                    }
                    _ => Err(
                        "WRONGTYPE Operation against a key holding the wrong kind of value".into(),
                    ),
                }
            } else {
                return Ok(None);
            }
        };

        if remove {
            self.shared.state.entries.remove(key);
        }

        data
    }

    /// Notify a connection waiting on a key.
    pub(crate) fn notify_blocked(&self, key: &[u8]) {
        if let Some(notify) = self.shared.state.blocking_keys.get(key) {
            notify.notify_one();
        }
    }

    /// Get or create a notifier for a key.
    pub(crate) fn get_or_create_notifier(&self, key: &[u8]) -> Arc<Notify> {
        if let Some(notify) = self.shared.state.blocking_keys.get(key) {
            return notify.clone();
        }
        self.shared
            .state
            .blocking_keys
            .entry(ThinBytes::from_slice(key))
            .or_insert_with(|| Arc::new(Notify::new()))
            .clone()
    }

    /// Signals the background task to shutdown.
    fn shutdown_purge_task(&self) {
        // Set state.shutdown to `true` signaling the background task to shutdown.
        // Ordering::Relaxed cause exact CPU instruction ordering relative to other variables
        // doesn't matter.
        self.shared.state.shutdown.store(true, Ordering::Relaxed);

        self.shared.background_task.notify_one();
    }
}

impl DbDropGuard {
    /// Create a new `DbDropGuard` instance, this wraps a `Db` instance.
    /// Dropping DbDropGuard will shutdown the `Db`'s background purge task.
    pub(crate) fn new() -> DbDropGuard {
        DbDropGuard { db: Db::new() }
    }

    /// Get the shared `Db`. Since Db has Arc internally -- cloning it is same as cloning
    /// Arc so it only increments the ref count.
    pub(crate) fn get_db(&self) -> Db {
        self.db.clone()
    }
}

impl Drop for DbDropGuard {
    fn drop(&mut self) {
        // Signal the `Db` instance to shutdown the background task that purges expired keys.
        self.db.shutdown_purge_task();
    }
}

impl State {
    /// Get the `Instant` of next expiration if any.
    fn next_expiration(&self) -> Option<Instant> {
        self.expirations
            .lock()
            .unwrap()
            .iter()
            .next()
            .map(|expiration| expiration.0)
    }
}

impl Shared {
    /// Purge all expired keys and return the `Instant` at which the next key will expire.
    /// Background task will sleep until this instant.
    fn purge_expired_keys(&self) -> Option<Instant> {
        if self.state.shutdown.load(Ordering::Relaxed) {
            // The database is shutting down. The background task should exit.
            return None;
        }

        // Find all keys scheduled to expire before `now`.
        let now = Instant::now();

        loop {
            let mut expirations = self.state.expirations.lock().unwrap();
            if let Some(&(when, ref key)) = expirations.iter().next() {
                if when > now {
                    // Done purging, `when` is the instant at which the next key will expire.
                    // The worker task will wait until this instant.
                    return Some(when);
                }

                let key_clone = key.clone();
                let when_clone = when;

                // Remove from expirations set first.
                expirations.remove(&(when_clone, key_clone.clone()));

                // Drop the lock before operating on DashMap entries to avoid deadlock.
                drop(expirations);

                // Remove the expired entry from DashMap.
                self.state.entries.remove(&key_clone);
            } else {
                return None;
            }
        }
    }

    /// Returns `true` if database is shutting down.
    fn is_shutdown(&self) -> bool {
        self.state.shutdown.load(Ordering::Relaxed)
    }
}

/// Executed by background tasks.
///
/// Wait to be notified. On notification purge any expired keys from the
/// shared state. If `shutdown` is set, terminate the task.
async fn purge_expired_tasks(shared: Arc<Shared>) {
    while !shared.is_shutdown() {
        // Purges all expired keys, the function returns the instant at which next
        // key will expire. The worker must wait until the instant has passed or is
        // notified.
        if let Some(when) = shared.purge_expired_keys() {
            tokio::select! {
                _ = time::sleep_until(when) => {},
                _ = shared.background_task.notified() => {},
            }
        } else {
            // No keys expiring in the future, wait to be notified.
            shared.background_task.notified().await;
        }
    }

    println!("Purge background task shutdown")
}

/// Wait on any of the notifiers to be notified.
pub(crate) async fn wait_on_any(notifiers: &[Arc<Notify>]) {
    let mut futures: FuturesUnordered<_> = notifiers.iter().map(|n| n.notified()).collect();

    if futures.is_empty() {
        return;
    }

    futures.next().await;
}

/// Takes a byte slice and chooses the most optimal representation of the data.
/// Uses `InlineBytes` for non-numeric values up to `INLINE_CAP` bytes and allocates
/// `ThinBytes` only for longer non-numeric payloads.
///
/// # example
/// b'123' will be represented as `Data::Integer(123)`.
/// b'123.456' will be represented as `Data::Double(123.456)`.
pub(crate) fn optimize_storage(bytes: &[u8]) -> Data {
    if let Some(i) = parse::extract_i64_strict(bytes) {
        Data::Integer(i)
    } else if let Some(f) = parse::extract_f64(bytes) {
        Data::Double(f)
    } else {
        Data::from_bytes(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn data_size_and_sso_equality() {
        assert_eq!(size_of::<Data>(), 16);

        let short_inline = Data::from_bytes(b"value");
        assert!(matches!(short_inline, Data::InlineBytes(_)));
        assert_eq!(short_inline.as_bytes(), Some(b"value".as_slice()));

        let short_heap = Data::Bytes(ThinBytes::from_slice(b"value"));
        assert_eq!(short_inline, short_heap);
        assert_eq!(short_heap, short_inline);

        let exact = Data::from_string(b"0123456789abcd");
        assert!(matches!(exact, Data::InlineString(_)));
        assert_eq!(exact, Data::String(ThinBytes::from_slice(b"0123456789abcd")));
        assert_ne!(exact, Data::from_bytes(b"0123456789abcd"));

        let long = Data::from_bytes(b"0123456789abcde");
        assert!(matches!(long, Data::Bytes(_)));
        assert_eq!(long.as_bytes(), Some(b"0123456789abcde".as_slice()));

        let empty = Data::from_bytes(b"");
        assert!(matches!(empty, Data::InlineBytes(_)));
        assert_eq!(empty.as_bytes(), Some(b"".as_slice()));
    }
}
