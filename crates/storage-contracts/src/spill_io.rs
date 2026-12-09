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
use std::io::{self, Read, Write};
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

/// Backend contract for temporary operator spill files and descriptor budgets.
pub trait SpillIoBackend:
    fmt::Debug + Send + Sync + std::panic::UnwindSafe + std::panic::RefUnwindSafe
{
    fn create_dir_all(&self, path: &Path) -> io::Result<()>;

    fn canonicalize(&self, path: &Path) -> io::Result<PathBuf>;

    fn open_create_new_write(&self, path: &Path) -> io::Result<Box<dyn Write + Send>>;

    fn open_read(&self, path: &Path) -> io::Result<Box<dyn Read + Send>>;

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
