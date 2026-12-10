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

use std::fmt;
use std::ops::Deref;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

// Packed pin state: low 2 bits hold lifecycle tag, upper bits hold external
// SegmentBytes handle count.
const STATE_UNPINNED: usize = 0;
const STATE_PINNED: usize = 1;
const STATE_RELEASING: usize = 2;
const STATE_ACQUIRING: usize = 3;
const STATE_TAG_MASK: usize = 0b11;
const HANDLE_COUNT_SHIFT: u32 = 2;
const HANDLE_COUNT_ONE: usize = 1 << HANDLE_COUNT_SHIFT;

/// Immutable owned bytes whose cached payload remains pinned across every clone.
/// The backing allocation is never exported; use `to_vec` for a detached copy.
pub struct SegmentBytes {
    payload: Arc<SegmentPayload>,
}

#[derive(Debug)]
pub(super) struct SegmentPayload {
    bytes: Box<[u8]>,
    pin: Option<ResidentPin>,
}

#[derive(Debug)]
struct ResidentPin {
    shard_pinned_bytes: Arc<AtomicU64>,
    state: AtomicUsize,
}

impl SegmentPayload {
    pub(super) fn cached(bytes: Vec<u8>, shard_pinned_bytes: Arc<AtomicU64>) -> Arc<Self> {
        Arc::new(Self {
            // Discard spare Vec capacity only after admission has succeeded;
            // the resident payload budget accounts for this exact byte extent.
            bytes: bytes.into_boxed_slice(),
            pin: Some(ResidentPin {
                shard_pinned_bytes,
                state: AtomicUsize::new(STATE_UNPINNED),
            }),
        })
    }

    pub(super) fn data(&self) -> &[u8] {
        &self.bytes
    }

    /// Called under the owning shard read or write lock. Updates
    /// `shard_pinned_bytes` on the `0 -> 1` external-handle transition without
    /// requiring `SegmentBytes::drop` to acquire any shard lock, and serializes
    /// concurrent `UNPINNED -> PINNED` readers via `STATE_ACQUIRING`.
    pub(super) fn lease(self: &Arc<Self>) -> SegmentBytes {
        let payload = Arc::clone(self);
        let pin = self.pin.as_ref().expect("resident payload has pin state");
        loop {
            let cur = pin.state.load(Ordering::Acquire);
            match cur & STATE_TAG_MASK {
                STATE_UNPINNED => {
                    debug_assert_eq!(cur, STATE_UNPINNED);
                    // Only one reader may claim the UNPINNED -> ACQUIRING
                    // transition; charge pinned_bytes before publishing PINNED.
                    if pin
                        .state
                        .compare_exchange_weak(
                            STATE_UNPINNED,
                            STATE_ACQUIRING,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        )
                        .is_ok()
                    {
                        pin.shard_pinned_bytes
                            .fetch_add(self.bytes.len() as u64, Ordering::SeqCst);
                        pin.state
                            .store(HANDLE_COUNT_ONE | STATE_PINNED, Ordering::Release);
                        return SegmentBytes { payload };
                    }
                }
                STATE_PINNED => {
                    debug_assert!(cur >= HANDLE_COUNT_ONE);
                    let next = cur
                        .checked_add(HANDLE_COUNT_ONE)
                        .expect("segment pin handle count overflow");
                    if pin
                        .state
                        .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                    {
                        return SegmentBytes { payload };
                    }
                }
                STATE_RELEASING | STATE_ACQUIRING => {
                    // A concurrent final drop or initial acquire is executing
                    // two wait-free atomics (fetch_add/sub + store).
                    std::hint::spin_loop();
                }
                _ => unreachable!("invalid segment pin state tag"),
            }
        }
    }

    /// Called under the owning shard lock. Treats both `PINNED` and in-flight
    /// `RELEASING` transitions as pinned so eviction never races ahead of a
    /// final drop's `pinned_bytes` decrement.
    pub(super) fn is_pinned(&self) -> bool {
        self.pin
            .as_ref()
            .expect("resident payload has pin state")
            .state
            .load(Ordering::Acquire)
            != STATE_UNPINNED
    }
}

impl SegmentBytes {
    /// Whether these bytes are a lease on a cache-resident payload, so holding
    /// them pins memory the cache already charges to its capacity. Detached
    /// bytes (admission refused, or no cache) are owned by this handle alone.
    pub(crate) fn is_cache_resident(&self) -> bool {
        self.payload.pin.is_some()
    }

    /// Bytes this handle pins in the cache when it is a cache lease.
    pub(crate) fn resident_charge(&self) -> u64 {
        self.payload.bytes.len() as u64
    }
}

impl Clone for SegmentBytes {
    fn clone(&self) -> Self {
        let payload = Arc::clone(&self.payload);
        if let Some(pin) = &payload.pin {
            let prev = pin.state.fetch_add(HANDLE_COUNT_ONE, Ordering::Relaxed);
            debug_assert_eq!(prev & STATE_TAG_MASK, STATE_PINNED);
            debug_assert!(prev >= HANDLE_COUNT_ONE);
            if prev.checked_add(HANDLE_COUNT_ONE).is_none() {
                std::process::abort();
            }
        }
        Self { payload }
    }
}

impl Drop for SegmentBytes {
    fn drop(&mut self) {
        let Some(pin) = &self.payload.pin else {
            return;
        };
        // Fast path for the common unshared handle (count == 1 -> RELEASING).
        if pin
            .state
            .compare_exchange(
                HANDLE_COUNT_ONE | STATE_PINNED,
                STATE_RELEASING,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
        {
            pin.shard_pinned_bytes
                .fetch_sub(self.payload.bytes.len() as u64, Ordering::SeqCst);
            pin.state.store(STATE_UNPINNED, Ordering::Release);
            return;
        }
        loop {
            let cur = pin.state.load(Ordering::Acquire);
            debug_assert_eq!(cur & STATE_TAG_MASK, STATE_PINNED);
            debug_assert!(cur >= HANDLE_COUNT_ONE);
            let is_last = cur == (HANDLE_COUNT_ONE | STATE_PINNED);
            let next = if is_last {
                STATE_RELEASING
            } else {
                cur - HANDLE_COUNT_ONE
            };
            if pin
                .state
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                if is_last {
                    pin.shard_pinned_bytes
                        .fetch_sub(self.payload.bytes.len() as u64, Ordering::SeqCst);
                    pin.state.store(STATE_UNPINNED, Ordering::Release);
                }
                return;
            }
        }
    }
}

impl From<Vec<u8>> for SegmentBytes {
    fn from(bytes: Vec<u8>) -> Self {
        Self {
            payload: Arc::new(SegmentPayload {
                bytes: bytes.into_boxed_slice(),
                pin: None,
            }),
        }
    }
}

impl From<Box<[u8]>> for SegmentBytes {
    fn from(bytes: Box<[u8]>) -> Self {
        Self {
            payload: Arc::new(SegmentPayload { bytes, pin: None }),
        }
    }
}

impl Deref for SegmentBytes {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.payload.bytes
    }
}

impl AsRef<[u8]> for SegmentBytes {
    fn as_ref(&self) -> &[u8] {
        self
    }
}

impl PartialEq for SegmentBytes {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.payload, &other.payload) || self.as_ref() == other.as_ref()
    }
}

impl Eq for SegmentBytes {}

impl fmt::Debug for SegmentBytes {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.as_ref().fmt(formatter)
    }
}

#[cfg(test)]
mod tests;
