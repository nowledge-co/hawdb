// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;

#[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
#[derive(Debug)]
pub(super) struct PrefixSealProbe {
    pub(super) sealed: std::sync::mpsc::Sender<u64>,
    pub(super) resume: Mutex<std::sync::mpsc::Receiver<()>>,
}

#[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
impl PrefixSealProbe {
    pub(super) fn observe(&self, epoch: u64) -> Result<()> {
        self.sealed.send(epoch).map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Execution(format!("checkpoint seal observer stopped: {error}"))
            })
        })?;
        self.resume
            .lock()
            .map_err(|_| Control::poisoned())?
            // Bounds only a broken run: a test may hold the owner while it
            // commits most of a live-overlay envelope (#2065).
            .recv_timeout(Duration::from_secs(600))
            .map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Execution(format!("checkpoint seal observer stopped: {error}"))
                })
            })
    }
}

#[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
#[derive(Debug)]
pub(super) struct OwnerPauseProbe {
    pub(super) paused: std::sync::mpsc::Sender<()>,
    pub(super) resume: Mutex<std::sync::mpsc::Receiver<()>>,
}

#[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
#[derive(Debug)]
pub(super) struct RetryWaitProbe {
    pub(super) waiting: std::sync::mpsc::Sender<()>,
    pub(super) woken: std::sync::mpsc::Sender<bool>,
}

#[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
impl OwnerPauseProbe {
    pub(super) fn observe(&self) {
        self.paused.send(()).expect("owner pause observer stopped");
        self.resume
            .lock()
            .expect("owner pause observer poisoned")
            .recv_timeout(Duration::from_secs(15))
            .expect("owner pause observer stopped");
    }
}

#[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
pub(in crate::api) struct HandoffPauseForTest {
    pub(super) observed: std::sync::mpsc::Receiver<()>,
    pub(super) resume: std::sync::mpsc::Sender<()>,
}

#[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
impl HandoffPauseForTest {
    pub(in crate::api) fn wait(
        &self,
        remaining: Duration,
    ) -> std::result::Result<(), std::sync::mpsc::RecvTimeoutError> {
        self.observed.recv_timeout(remaining)
    }
}

#[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
impl Drop for HandoffPauseForTest {
    fn drop(&mut self) {
        let _ = self.resume.send(());
    }
}
