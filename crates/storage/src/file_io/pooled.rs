// Copyright 2026 Nowledge
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Bounded LRU descriptor pool for immutable read-only artifact files.
//!
//! Each logical [`PooledFile`] retains its path, expected byte length, and
//! cross-platform [`NativeIdentity`]. Native descriptors are cached up to the
//! pool's capacity and evicted least-recently-used outside the pool mutex so
//! long-lived readers over many immutable segments stay within a hard FD cap.
//!
//! Before closing an evicted descriptor, an optional eviction-pin factory is
//! invoked and the path's native identity is verified:
//! - If the file is still linked at `path`, the returned RAII pin guard is
//!   retained on [`PooledFile`] until drop, preventing concurrent in-process
//!   cleanup from unlinking the path while its descriptor is evicted.
//! - If the file was already unlinked while its descriptor was open, the pin is
//!   dropped and the open descriptor is retained directly on [`PooledFile`]
//!   until that reader drops (preserving Unix unlinked-inode snapshot reads).

use super::{File, FileBacking, OpenOptions};
use crate::native_file_identity::{self, NativeIdentity};
use std::any::Any;
use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

static NEXT_POOLED_FILE_ID: AtomicU64 = AtomicU64::new(1);

/// Callback invoked right before a pooled descriptor is evicted to acquire a
/// caller-defined RAII guard (e.g. a generation cleanup pin) released on drop.
///
/// The callback receives `is_still_linked`, which verifies that `path` still
/// refers to the pooled file's native identity. Callers synchronizing with
/// in-process cleanup MUST execute pin acquisition and `is_still_linked()`
/// atomically against cleanup's `protects() + unlink()` check, returning
/// `Some(guard)` only when `is_still_linked()` returned `true` (so the guard
/// protects `path` until [`PooledFile`] drops) and `None` when the file was
/// already unlinked (so [`PooledFile`] retains the open descriptor directly).
pub type PooledEvictionPinFactory =
    Arc<dyn Fn(&dyn Fn() -> bool) -> Option<Box<dyn Any + Send + Sync>> + Send + Sync>;

struct CachedEntry {
    file: Arc<File>,
    owner: Weak<PooledFile>,
    last_used: u64,
}

impl std::fmt::Debug for CachedEntry {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CachedEntry")
            .field("last_used", &self.last_used)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
struct PoolInner {
    capacity: usize,
    tick: AtomicU64,
    entries: Mutex<HashMap<u64, CachedEntry>>,
}

/// Shared bounded LRU pool of open read-only native descriptors.
#[derive(Debug, Clone)]
pub struct ReadOnlyFilePool {
    inner: Arc<PoolInner>,
}

impl ReadOnlyFilePool {
    /// Creates a pool holding at most `capacity.max(1)` cached open handles.
    pub fn new(capacity: usize) -> Self {
        Self {
            inner: Arc::new(PoolInner {
                capacity: capacity.max(1),
                tick: AtomicU64::new(1),
                entries: Mutex::new(HashMap::new()),
            }),
        }
    }

    /// Configured maximum number of cached open handles.
    pub fn capacity(&self) -> usize {
        self.inner.capacity
    }

    /// Number of open handles currently cached in this pool.
    pub fn open_handle_count(&self) -> usize {
        self.inner
            .entries
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .len()
    }

    fn next_tick(&self) -> u64 {
        self.inner.tick.fetch_add(1, Ordering::Relaxed)
    }

    fn insert(&self, id: u64, owner: &Arc<PooledFile>, file: Arc<File>) {
        let (replaced_files, evicted) = {
            let mut entries = self
                .inner
                .entries
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let tick = self.next_tick();
            let mut replaced_files = Vec::new();
            let mut evicted = Vec::new();
            if let Some(previous) = entries.insert(
                id,
                CachedEntry {
                    file,
                    owner: Arc::downgrade(owner),
                    last_used: tick,
                },
            ) {
                // `id` remains cached in the pool with a live descriptor, so
                // just drop the superseded handle outside the mutex.
                replaced_files.push(previous.file);
            }
            while entries.len() > self.inner.capacity {
                // Prefer evicting an idle handle (strong_count == 1) with the
                // oldest access tick; fall back to the globally oldest entry
                // other than the one we just inserted.
                let victim = entries
                    .iter()
                    .filter(|(key, entry)| **key != id && Arc::strong_count(&entry.file) == 1)
                    .min_by_key(|(_, entry)| entry.last_used)
                    .or_else(|| {
                        entries
                            .iter()
                            .filter(|(key, _)| **key != id)
                            .min_by_key(|(_, entry)| entry.last_used)
                    })
                    .map(|(key, _)| *key);
                let Some(victim) = victim else {
                    break;
                };
                if let Some(removed) = entries.remove(&victim) {
                    if let Some(pooled) = removed.owner.upgrade() {
                        // Install the handoff handle BEFORE releasing `entries`
                        // so a concurrent `PooledFile::get()` never sees a gap
                        // between pool removal and `on_evicted` completion.
                        // Lock order is strictly `pool.entries` -> `pooled.eviction`.
                        pooled.begin_eviction(&removed.file);
                        evicted.push((pooled, removed.file));
                    } else {
                        replaced_files.push(removed.file);
                    }
                }
            }
            (replaced_files, evicted)
        };
        // Finalize evictions and drop closed descriptors outside the pool mutex.
        drop(replaced_files);
        for (pooled, file) in evicted {
            pooled.on_evicted(file);
        }
    }

    fn get(&self, id: u64) -> Option<Arc<File>> {
        let mut entries = self
            .inner
            .entries
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let entry = entries.get_mut(&id)?;
        entry.last_used = self.next_tick();
        Some(Arc::clone(&entry.file))
    }

    fn remove(&self, id: u64) {
        let removed = {
            let mut entries = self
                .inner
                .entries
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            entries.remove(&id).map(|entry| entry.file)
        };
        drop(removed);
    }
}

struct EvictionState {
    /// RAII guard acquired when this file was evicted while still linked on disk.
    pin: Option<Box<dyn Any + Send + Sync>>,
    /// Retained native handle if the file had already been unlinked before eviction.
    unlinked_handle: Option<Arc<File>>,
    /// Short-lived handoff handle installed while holding `pool.entries` right
    /// before pool removal and cleared once `on_evicted` commits either `pin`
    /// or `unlinked_handle`, closing the inter-thread eviction handoff window.
    evicting_handle: Option<Arc<File>>,
    evicting_count: usize,
}

pub(super) struct PooledFile {
    id: u64,
    pool: ReadOnlyFilePool,
    path: PathBuf,
    expected_len: u64,
    identity: NativeIdentity,
    cursor: Mutex<u64>,
    pin_factory: Option<PooledEvictionPinFactory>,
    eviction: Mutex<EvictionState>,
}

impl std::fmt::Debug for PooledFile {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PooledFile")
            .field("id", &self.id)
            .field("path", &self.path)
            .field("expected_len", &self.expected_len)
            .finish_non_exhaustive()
    }
}

impl Drop for PooledFile {
    fn drop(&mut self) {
        self.pool.remove(self.id);
    }
}

impl PooledFile {
    pub(super) fn byte_length(&self) -> u64 {
        self.expected_len
    }

    pub(super) fn cursor(&self) -> &Mutex<u64> {
        &self.cursor
    }

    fn begin_eviction(&self, file: &Arc<File>) {
        let mut state = self
            .eviction
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        state.evicting_count = state.evicting_count.saturating_add(1);
        if state.unlinked_handle.is_none() {
            state.evicting_handle = Some(Arc::clone(file));
        }
    }

    fn on_evicted(&self, evicted_file: Arc<File>) {
        let already_pinned = {
            let mut state = self
                .eviction
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if state.unlinked_handle.is_some() {
                state.evicting_count = state.evicting_count.saturating_sub(1);
                if state.evicting_count == 0 {
                    state.evicting_handle = None;
                }
                drop(state);
                drop(evicted_file);
                return;
            }
            state.pin.is_some()
        };

        // Run pin acquisition + path-link check OUTSIDE both `pool.entries` and
        // `self.eviction` so external cleanup locks never nest with pool locks.
        let is_still_linked = || matches!(evicted_file.matches_native_path(&self.path), Ok(true));
        let (still_linked, acquired_pin) = if !already_pinned {
            if let Some(factory) = &self.pin_factory {
                let pin = factory(&is_still_linked);
                (pin.is_some(), pin)
            } else {
                (is_still_linked(), None)
            }
        } else {
            (is_still_linked(), None)
        };

        let (drop_file, drop_pin) = {
            let mut state = self
                .eviction
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            state.evicting_count = state.evicting_count.saturating_sub(1);
            if state.evicting_count == 0 {
                state.evicting_handle = None;
            }
            if state.unlinked_handle.is_some() {
                (Some(evicted_file), acquired_pin)
            } else if still_linked {
                let unused_pin = if state.pin.is_none() {
                    state.pin = acquired_pin;
                    None
                } else {
                    acquired_pin
                };
                (Some(evicted_file), unused_pin)
            } else {
                // File was already unlinked on disk before we pinned it; retain
                // the open descriptor directly on this reader and drop any pin.
                state.unlinked_handle = Some(evicted_file);
                (None, acquired_pin)
            }
        };
        drop(drop_file);
        drop(drop_pin);
    }

    fn retained_handle(&self) -> Option<Arc<File>> {
        let state = self
            .eviction
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        state
            .unlinked_handle
            .as_ref()
            .or(state.evicting_handle.as_ref())
            .map(Arc::clone)
    }

    pub(super) fn get(self: &Arc<Self>) -> io::Result<Arc<File>> {
        if let Some(cached) = self.pool.get(self.id) {
            return Ok(cached);
        }
        if let Some(handle) = self.retained_handle() {
            return Ok(handle);
        }
        let file = match OpenOptions::new().read(true).open(&self.path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                // A concurrent eviction may have finished handing off an
                // already-unlinked handle while this thread was opening `path`.
                if let Some(handle) = self.retained_handle() {
                    return Ok(handle);
                }
                return Err(error);
            }
            Err(error) => return Err(error),
        };
        let actual_len = file.metadata()?.len();
        if actual_len != self.expected_len {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "pooled read-only file '{}' length changed: expected {}, got {}",
                    self.path.display(),
                    self.expected_len,
                    actual_len
                ),
            ));
        }
        let actual_identity = file.with_native(native_file_identity::of_file)?;
        if actual_identity != self.identity {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "pooled read-only file '{}' native identity changed",
                    self.path.display()
                ),
            ));
        }
        let file = Arc::new(file);
        self.pool.insert(self.id, self, Arc::clone(&file));
        Ok(file)
    }
}

impl File {
    /// Opens an immutable read-only file backed by `pool`.
    ///
    /// Verifies `expected_len` immediately, records its cross-platform native
    /// identity, and caches the descriptor under `pool`'s LRU limit. When
    /// evicted, `pin_factory` (if provided) acquires an RAII guard before
    /// closing the descriptor; subsequent reads reopen the path and fail closed
    /// if either the length or native file identity changed.
    pub fn open_pooled_read_only(
        pool: &ReadOnlyFilePool,
        path: impl AsRef<Path>,
        expected_len: u64,
    ) -> io::Result<Self> {
        Self::open_pooled_read_only_with_pin(pool, path, expected_len, None)
    }

    pub fn open_pooled_read_only_with_pin(
        pool: &ReadOnlyFilePool,
        path: impl AsRef<Path>,
        expected_len: u64,
        pin_factory: Option<PooledEvictionPinFactory>,
    ) -> io::Result<Self> {
        let path = path.as_ref();
        let file = OpenOptions::new().read(true).open(path)?;
        let actual_len = file.metadata()?.len();
        if actual_len != expected_len {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "pooled read-only file '{}' length mismatch: expected {}, got {}",
                    path.display(),
                    expected_len,
                    actual_len
                ),
            ));
        }
        let identity = file.with_native(native_file_identity::of_file)?;
        let id = NEXT_POOLED_FILE_ID.fetch_add(1, Ordering::Relaxed);
        let pooled = Arc::new(PooledFile {
            id,
            pool: pool.clone(),
            path: path.to_path_buf(),
            expected_len,
            identity,
            cursor: Mutex::new(0),
            pin_factory,
            eviction: Mutex::new(EvictionState {
                pin: None,
                unlinked_handle: None,
                evicting_handle: None,
                evicting_count: 0,
            }),
        });
        pool.insert(id, &pooled, Arc::new(file));
        Ok(Self {
            backing: FileBacking::Pooled(pooled),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::file_descriptors::ProjectFileDescriptors;
    use crate::io::read_exact_at;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(label: &str) -> Self {
            let path = std::env::temp_dir().join(format!(
                "hawdb-pooled-file-{label}-{}",
                hawdb_core::generate_uuidv7().unwrap()
            ));
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn pooled_file_bounds_open_handles_and_reopens_evicted_entries() {
        let dir = TempDir::new("bounds");
        let _project = ProjectFileDescriptors::acquire(&dir.0, 64).unwrap();
        let pool = ReadOnlyFilePool::new(4);
        let mut files = Vec::new();
        for idx in 0..16usize {
            let path = dir.0.join(format!("seg_{idx:02}.dat"));
            let payload = format!("segment-payload-{idx:04}-0123456789abcdef");
            std::fs::write(&path, payload.as_bytes()).unwrap();
            let file = File::open_pooled_read_only(&pool, &path, payload.len() as u64).unwrap();
            assert!(
                pool.open_handle_count() <= 4,
                "pool exceeded cap: {}",
                pool.open_handle_count()
            );
            files.push((file, payload));
        }
        assert_eq!(pool.open_handle_count(), 4);
        for (file, expected) in &files {
            let mut buf = vec![0u8; expected.len()];
            read_exact_at(file, &mut buf, 0).unwrap();
            assert_eq!(buf.as_slice(), expected.as_bytes());
            assert!(pool.open_handle_count() <= 4);
        }
        drop(files);
        assert_eq!(pool.open_handle_count(), 0);
    }

    #[test]
    fn pooled_file_fails_closed_when_evicted_file_replaced_or_truncated() {
        let dir = TempDir::new("replaced");
        let _project = ProjectFileDescriptors::acquire(&dir.0, 64).unwrap();
        let pool = ReadOnlyFilePool::new(1);

        let first_path = dir.0.join("first.dat");
        let second_path = dir.0.join("second.dat");
        std::fs::write(&first_path, b"hello world!").unwrap();
        std::fs::write(&second_path, b"other bytes!").unwrap();

        let first = File::open_pooled_read_only(&pool, &first_path, 12).unwrap();
        // Opening `second` evicts `first` from the 1-slot pool.
        let _second = File::open_pooled_read_only(&pool, &second_path, 12).unwrap();

        // Replace `first` with a different inode of identical length.
        let replacement = dir.0.join("first.new");
        std::fs::write(&replacement, b"HELLO WORLD!").unwrap();
        std::fs::rename(&replacement, &first_path).unwrap();

        let mut buf = [0u8; 12];
        let err = read_exact_at(&first, &mut buf, 0).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn pooled_file_eviction_pin_is_raii_and_already_unlinked_files_stay_readable() {
        let dir = TempDir::new("eviction-pin");
        let _project = ProjectFileDescriptors::acquire(&dir.0, 64).unwrap();
        let pool = ReadOnlyFilePool::new(1);

        let active_pins = Arc::new(AtomicUsize::new(0));
        struct CountingPin(Arc<AtomicUsize>);
        impl Drop for CountingPin {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }
        let make_pin = |counter: Arc<AtomicUsize>| -> PooledEvictionPinFactory {
            Arc::new(move |is_still_linked| {
                counter.fetch_add(1, Ordering::SeqCst);
                let guard = CountingPin(Arc::clone(&counter));
                if is_still_linked() {
                    Some(Box::new(guard))
                } else {
                    drop(guard);
                    None
                }
            })
        };

        let linked_path = dir.0.join("linked.dat");
        let other_path = dir.0.join("other.dat");
        std::fs::write(&linked_path, b"linked-data!").unwrap();
        std::fs::write(&other_path, b"other-bytes!").unwrap();

        let linked = File::open_pooled_read_only_with_pin(
            &pool,
            &linked_path,
            12,
            Some(make_pin(Arc::clone(&active_pins))),
        )
        .unwrap();
        assert_eq!(active_pins.load(Ordering::SeqCst), 0);

        // Evict `linked` while it is still linked on disk -> acquires pin.
        let _other = File::open_pooled_read_only(&pool, &other_path, 12).unwrap();
        assert_eq!(active_pins.load(Ordering::SeqCst), 1);

        // Reopen and read through `linked`.
        let mut buf = [0u8; 12];
        read_exact_at(&linked, &mut buf, 0).unwrap();
        assert_eq!(&buf, b"linked-data!");

        // Dropping `linked` releases its RAII pin automatically.
        drop(linked);
        assert_eq!(active_pins.load(Ordering::SeqCst), 0);

        // Now test Unix unlinked-before-eviction retention.
        #[cfg(unix)]
        {
            let unlinked_path = dir.0.join("unlinked.dat");
            std::fs::write(&unlinked_path, b"unlinked-ok!").unwrap();
            let unlinked = File::open_pooled_read_only_with_pin(
                &pool,
                &unlinked_path,
                12,
                Some(make_pin(Arc::clone(&active_pins))),
            )
            .unwrap();
            std::fs::remove_file(&unlinked_path).unwrap();
            // Evict `unlinked` -> detects unlink, drops unused pin, retains handle.
            let mut other_buf = [0u8; 12];
            read_exact_at(&_other, &mut other_buf, 0).unwrap();
            assert_eq!(active_pins.load(Ordering::SeqCst), 0);
            let mut read_back = [0u8; 12];
            read_exact_at(&unlinked, &mut read_back, 0).unwrap();
            assert_eq!(&read_back, b"unlinked-ok!");
            drop(unlinked);
        }
    }

    #[cfg(unix)]
    #[test]
    fn pooled_file_concurrent_eviction_handoff_and_synchronized_unlink_never_races() {
        use std::sync::atomic::AtomicBool;
        use std::sync::Barrier;

        let dir = TempDir::new("concurrent-evict-unlink");
        let _project = ProjectFileDescriptors::acquire(&dir.0, 64).unwrap();
        let pool = ReadOnlyFilePool::new(2);
        let unlink_lock = Arc::new(Mutex::new(()));

        struct PinGuard {
            pinned: Arc<AtomicBool>,
        }
        impl Drop for PinGuard {
            fn drop(&mut self) {
                self.pinned.store(false, Ordering::SeqCst);
            }
        }

        // Repeat across 40 files to hammer both the eviction handoff window and
        // the synchronized pin/unlink race under concurrent reader threads.
        for round in 0..40usize {
            let target_path = dir.0.join(format!("target_{round:02}.dat"));
            let evictor_a = dir.0.join(format!("evict_a_{round:02}.dat"));
            let evictor_b = dir.0.join(format!("evict_b_{round:02}.dat"));
            let payload = format!("round-{round:02}-payload-0123456789");
            std::fs::write(&target_path, payload.as_bytes()).unwrap();
            std::fs::write(&evictor_a, b"evictor-a-00").unwrap();
            std::fs::write(&evictor_b, b"evictor-b-00").unwrap();

            let pinned = Arc::new(AtomicBool::new(false));
            let lock_for_pin = Arc::clone(&unlink_lock);
            let pinned_for_pin = Arc::clone(&pinned);
            let pin_factory: PooledEvictionPinFactory = Arc::new(move |is_still_linked| {
                let _guard = lock_for_pin.lock().unwrap();
                pinned_for_pin.store(true, Ordering::SeqCst);
                let pin = PinGuard {
                    pinned: Arc::clone(&pinned_for_pin),
                };
                if is_still_linked() {
                    Some(Box::new(pin))
                } else {
                    drop(pin);
                    None
                }
            });

            let target = Arc::new(
                File::open_pooled_read_only_with_pin(
                    &pool,
                    &target_path,
                    payload.len() as u64,
                    Some(pin_factory),
                )
                .unwrap(),
            );
            let fa = File::open_pooled_read_only(&pool, &evictor_a, 12).unwrap();
            let fb = File::open_pooled_read_only(&pool, &evictor_b, 12).unwrap();

            let barrier = Arc::new(Barrier::new(3));
            let reader_target = Arc::clone(&target);
            let reader_payload = payload.clone();
            let b1 = Arc::clone(&barrier);
            let reader_thread = std::thread::spawn(move || {
                b1.wait();
                let mut buf = vec![0u8; reader_payload.len()];
                for _ in 0..64 {
                    read_exact_at(&reader_target, &mut buf, 0).unwrap();
                    assert_eq!(buf.as_slice(), reader_payload.as_bytes());
                }
            });

            let lock_for_cleanup = Arc::clone(&unlink_lock);
            let pinned_for_cleanup = Arc::clone(&pinned);
            let path_for_cleanup = target_path.clone();
            let b2 = Arc::clone(&barrier);
            let cleanup_thread = std::thread::spawn(move || {
                b2.wait();
                let _guard = lock_for_cleanup.lock().unwrap();
                if !pinned_for_cleanup.load(Ordering::SeqCst) {
                    let _ = std::fs::remove_file(&path_for_cleanup);
                }
            });

            barrier.wait();
            // Force repeated evictions while reader & cleanup race.
            let mut scratch = [0u8; 12];
            for _ in 0..32 {
                read_exact_at(&fa, &mut scratch, 0).unwrap();
                read_exact_at(&fb, &mut scratch, 0).unwrap();
            }

            reader_thread.join().unwrap();
            cleanup_thread.join().unwrap();
            let mut final_buf = vec![0u8; payload.len()];
            read_exact_at(&target, &mut final_buf, 0).unwrap();
            assert_eq!(final_buf.as_slice(), payload.as_bytes());
            drop(target);
            drop(fa);
            drop(fb);
            assert!(!pinned.load(Ordering::SeqCst));
        }
    }
}
