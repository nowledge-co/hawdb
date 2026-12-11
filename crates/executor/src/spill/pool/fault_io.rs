// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! One-shot faults over real temporary files; never installed in production.

use super::*;
use hawdb_storage_contracts::spill_io::SpillRandomRead;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};

#[derive(Debug, Clone, Copy)]
#[repr(u8)]
pub(crate) enum Fault {
    Write = 1,
    Flush,
    OpenRead,
    Read,
    Seek,
    Delete,
}

#[derive(Debug, Default)]
struct State {
    fault: AtomicU8,
    fired: AtomicUsize,
    open: AtomicUsize,
}

impl State {
    fn check(&self, fault: Fault) -> io::Result<()> {
        if self
            .fault
            .compare_exchange(fault as u8, 0, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            self.fired.fetch_add(1, Ordering::SeqCst);
            Err(io::Error::new(
                if matches!(fault, Fault::Write | Fault::Flush) {
                    io::ErrorKind::StorageFull
                } else {
                    io::ErrorKind::Other
                },
                "injected graph spill IO failure",
            ))
        } else {
            Ok(())
        }
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct FaultIo(Arc<State>);

impl FaultIo {
    pub(crate) fn arm(&self, fault: Fault) {
        assert_eq!(self.0.fault.swap(fault as u8, Ordering::SeqCst), 0);
    }

    pub(crate) fn assert_fired_and_closed(&self) {
        assert_eq!(self.0.fired.load(Ordering::SeqCst), 1);
        assert_eq!(self.0.fault.load(Ordering::SeqCst), 0);
        assert_eq!(self.0.open.load(Ordering::SeqCst), 0);
    }

    pub(crate) fn context(&self) -> SpillIoContext {
        SpillIoContext::new(self.clone())
    }

    fn file(&self, file: std::fs::File) -> FaultFile {
        self.0.open.fetch_add(1, Ordering::SeqCst);
        FaultFile {
            file,
            state: self.0.clone(),
        }
    }
}

struct FaultFile {
    file: std::fs::File,
    state: Arc<State>,
}

impl Drop for FaultFile {
    fn drop(&mut self) {
        self.state.open.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Read for FaultFile {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        self.state.check(Fault::Read)?;
        self.file.read(bytes)
    }
}

impl Seek for FaultFile {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.state.check(Fault::Seek)?;
        self.file.seek(position)
    }
}

impl Write for FaultFile {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.state.check(Fault::Write)?;
        self.file.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.state.check(Fault::Flush)?;
        self.file.flush()
    }
}

impl SpillIoBackend for FaultIo {
    fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        StdSpillIoBackend.create_dir_all(path)
    }

    fn canonicalize(&self, path: &Path) -> io::Result<PathBuf> {
        StdSpillIoBackend.canonicalize(path)
    }

    fn open_create_new_write(&self, path: &Path) -> io::Result<Box<dyn Write + Send>> {
        Ok(Box::new(
            self.file(
                std::fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(path)?,
            ),
        ))
    }

    fn open_read(&self, path: &Path) -> io::Result<Box<dyn Read + Send>> {
        self.0.check(Fault::OpenRead)?;
        Ok(Box::new(self.file(std::fs::File::open(path)?)))
    }

    fn supports_random_read(&self) -> bool {
        true
    }

    fn random_reader_heap_bytes(&self) -> Option<usize> {
        Some(std::mem::size_of::<FaultFile>())
    }

    fn open_random_read(&self, path: &Path) -> io::Result<Box<dyn SpillRandomRead>> {
        self.0.check(Fault::OpenRead)?;
        Ok(Box::new(self.file(std::fs::File::open(path)?)))
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<io::Result<SpillDirEntry>>> {
        StdSpillIoBackend.read_dir(path)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.0.check(Fault::Delete)?;
        StdSpillIoBackend.remove_file(path)
    }

    fn reserve_descriptors(
        &self,
        _count: usize,
    ) -> io::Result<(SpillDescriptorReservation, SpillIoContext)> {
        Ok((SpillDescriptorReservation::noop(), self.context()))
    }
}
