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

//! Storage-neutral temporary spill file and descriptor-reservation contracts.
//!
//! Embedded HawDB backs this with its project-wide `FileOpenContext` and
//! `ProjectFileDescriptors` admission/power-loss machinery; standalone and
//! Cloud deployments can supply a disposable local NVMe backend without
//! pulling in the embedded storage engine.

use std::any::Any;
use std::ffi::OsString;
use std::fmt;
use std::io::{self, Read, Seek, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;

/// RAII reservation of file-descriptor slots for multi-way spill merges.
pub struct SpillDescriptorReservation {
    _guard: Box<dyn Any>,
}

impl fmt::Debug for SpillDescriptorReservation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SpillDescriptorReservation")
            .finish_non_exhaustive()
    }
}

impl SpillDescriptorReservation {
    pub fn new<T: 'static>(guard: T) -> Self {
        Self {
            _guard: Box::new(guard),
        }
    }

    pub fn noop() -> Self {
        Self::new(())
    }
}

/// Metadata for one directory entry observed during spill orphan cleanup.
#[derive(Debug, Clone)]
pub struct SpillDirEntry {
    pub path: PathBuf,
    pub file_name: OsString,
    pub is_file: bool,
    pub len: u64,
    pub modified: Option<SystemTime>,
}

/// Random-access reader whose lifetime retains backend descriptor ownership.
pub trait SpillRandomRead: Read + Seek + Send {}

impl<T: Read + Seek + Send> SpillRandomRead for T {}

/// Backend contract for temporary operator spill files and descriptor budgets.
pub trait SpillIoBackend:
    fmt::Debug + Send + Sync + std::panic::UnwindSafe + std::panic::RefUnwindSafe
{
    fn create_dir_all(&self, path: &Path) -> io::Result<()>;

    fn canonicalize(&self, path: &Path) -> io::Result<PathBuf>;

    fn open_create_new_write(&self, path: &Path) -> io::Result<Box<dyn Write + Send>>;

    fn open_read(&self, path: &Path) -> io::Result<Box<dyn Read + Send>>;

    /// Optional capability for exact external graph indexes. Existing custom
    /// sequential backends retain their behavior without implementing it.
    fn supports_random_read(&self) -> bool {
        false
    }

    /// Heap owned by the returned reader, excluding shared backend state.
    /// An unreported footprint cannot participate in elastic graph admission.
    fn random_reader_heap_bytes(&self) -> Option<usize> {
        None
    }

    fn open_random_read(&self, _path: &Path) -> io::Result<Box<dyn SpillRandomRead>> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "random spill reads unavailable",
        ))
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<io::Result<SpillDirEntry>>>;

    fn remove_file(&self, path: &Path) -> io::Result<()>;

    fn reserve_descriptors(
        &self,
        count: usize,
    ) -> io::Result<(SpillDescriptorReservation, SpillIoContext)>;
}

/// Cloneable handle to a temporary spill file and descriptor-admission backend.
#[derive(Debug, Clone)]
pub struct SpillIoContext {
    backend: Arc<dyn SpillIoBackend>,
}

impl SpillIoContext {
    pub fn new<B: SpillIoBackend + 'static>(backend: B) -> Self {
        Self {
            backend: Arc::new(backend),
        }
    }

    pub fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        self.backend.create_dir_all(path)
    }

    pub fn canonicalize(&self, path: &Path) -> io::Result<PathBuf> {
        self.backend.canonicalize(path)
    }

    pub fn open_create_new_write(&self, path: &Path) -> io::Result<Box<dyn Write + Send>> {
        self.backend.open_create_new_write(path)
    }

    pub fn open_read(&self, path: &Path) -> io::Result<Box<dyn Read + Send>> {
        self.backend.open_read(path)
    }

    pub fn supports_random_read(&self) -> bool {
        self.backend.supports_random_read()
    }

    pub fn random_reader_heap_bytes(&self) -> Option<usize> {
        self.backend.random_reader_heap_bytes()
    }

    pub fn open_random_read(&self, path: &Path) -> io::Result<Box<dyn SpillRandomRead>> {
        self.backend.open_random_read(path)
    }

    pub fn read_dir(&self, path: &Path) -> io::Result<Vec<io::Result<SpillDirEntry>>> {
        self.backend.read_dir(path)
    }

    pub fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.backend.remove_file(path)
    }

    pub fn reserve_descriptors(
        &self,
        count: usize,
    ) -> io::Result<(SpillDescriptorReservation, SpillIoContext)> {
        self.backend.reserve_descriptors(count)
    }
}
