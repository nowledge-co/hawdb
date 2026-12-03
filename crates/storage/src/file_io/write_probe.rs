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

//! Test hook that records the sequential writes and syncs of native files
//! opened on this thread, and can fail the Nth write with `StorageFull`
//! (#2163). Files are selected by file-name suffix when they are opened, so
//! only handles opened while the probe is armed are observed.

use std::cell::RefCell;
use std::io;
use std::path::Path;

/// One observed operation on a probed file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NativeWriteEvent {
    /// A write call that returned this many bytes.
    Write(usize),
    /// The injected failure of a write call requesting this many bytes.
    Failed(usize),
    /// `sync_all` or `sync_data`.
    Sync,
}

struct State {
    file_name_suffix: String,
    fail_write: Option<usize>,
    writes: usize,
    events: Vec<NativeWriteEvent>,
}

thread_local! {
    static PROBE: RefCell<Option<State>> = const { RefCell::new(None) };
}

/// Armed while alive; dropping it disarms the probe on this thread.
#[must_use]
pub struct NativeWriteProbe(());

impl NativeWriteProbe {
    /// Observes files whose name ends with `file_name_suffix`. With
    /// `fail_write = Some(n)`, the `n`-th (1-based) write call across those
    /// files fails with `io::ErrorKind::StorageFull` and writes nothing; later
    /// writes succeed again.
    pub fn arm(file_name_suffix: &str, fail_write: Option<usize>) -> Self {
        PROBE.with(|probe| {
            let mut probe = probe.borrow_mut();
            assert!(probe.is_none(), "a native write probe is already armed");
            *probe = Some(State {
                file_name_suffix: file_name_suffix.to_owned(),
                fail_write,
                writes: 0,
                events: Vec::new(),
            });
        });
        Self(())
    }

    pub fn events(&self) -> Vec<NativeWriteEvent> {
        PROBE.with(|probe| {
            probe
                .borrow()
                .as_ref()
                .map(|state| state.events.clone())
                .unwrap_or_default()
        })
    }
}

impl Drop for NativeWriteProbe {
    fn drop(&mut self) {
        PROBE.with(|probe| probe.borrow_mut().take());
    }
}

pub(super) fn selects(path: &Path) -> bool {
    PROBE.with(|probe| {
        probe.borrow().as_ref().is_some_and(|state| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.ends_with(&state.file_name_suffix))
        })
    })
}

pub(super) fn write(
    requested: usize,
    write: impl FnOnce() -> io::Result<usize>,
) -> io::Result<usize> {
    let fail = PROBE.with(|probe| {
        let mut probe = probe.borrow_mut();
        let Some(state) = probe.as_mut() else {
            return false;
        };
        state.writes += 1;
        let fail = state.fail_write == Some(state.writes);
        if fail {
            state.events.push(NativeWriteEvent::Failed(requested));
        }
        fail
    });
    if fail {
        return Err(io::Error::new(
            io::ErrorKind::StorageFull,
            "injected native write failure",
        ));
    }
    let written = write()?;
    PROBE.with(|probe| {
        if let Some(state) = probe.borrow_mut().as_mut() {
            state.events.push(NativeWriteEvent::Write(written));
        }
    });
    Ok(written)
}

pub(super) fn sync() {
    PROBE.with(|probe| {
        if let Some(state) = probe.borrow_mut().as_mut() {
            state.events.push(NativeWriteEvent::Sync);
        }
    });
}
