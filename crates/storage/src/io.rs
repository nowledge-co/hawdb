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

//! Positioned file reads shared by storage and other internal workspace crates.

use std::fs::File;
use std::io::{self, ErrorKind};

/// Fill a buffer from an absolute file offset, retrying interrupted short reads.
///
/// The range must have a representable exclusive end. On error, the buffer may
/// contain a partial read and must not be consumed as a complete payload.
/// Unix preserves the file cursor; Windows uses `seek_read`, which moves it.
pub fn read_exact_at(
    file: &impl PositionedReadFile,
    buffer: &mut [u8],
    offset: u64,
) -> io::Result<()> {
    file.read_exact_at(buffer, offset)
}

/// Read a managed file while admitting any cold immutable identity validation.
/// Returns the validation bytes in addition to the selected buffer's length.
pub(crate) fn read_exact_at_admitted(
    file: &crate::file_io::File,
    buffer: &mut [u8],
    offset: u64,
    admit_validation: impl FnMut(u64) -> io::Result<()>,
    admit_page: impl FnOnce() -> io::Result<()>,
) -> io::Result<u64> {
    file.with_native_admitted(admit_validation, |native| {
        // Acquire the native lease first: descriptor admission must not be
        // mistaken for payload I/O. Charge the slot before its first read.
        admit_page()?;
        read_native_exact_at(native, buffer, offset)
    })
    .map(|((), validation_bytes)| validation_bytes)
}

/// Internal positioned IO contract shared by native and admitted file handles.
pub trait PositionedReadFile {
    fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> io::Result<()>;
}

impl<T: PositionedReadFile + ?Sized> PositionedReadFile for std::sync::Arc<T> {
    fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> io::Result<()> {
        (**self).read_exact_at(buffer, offset)
    }
}

impl PositionedReadFile for File {
    fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> io::Result<()> {
        read_native_exact_at(self, buffer, offset)
    }
}

impl PositionedReadFile for crate::file_io::File {
    fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> io::Result<()> {
        self.with_native(|file| read_native_exact_at(file, buffer, offset))
    }
}

/// Perform one positioned read; the caller controls short-read/EINTR retries.
pub(crate) fn read_native_at_once(
    file: &File,
    buffer: &mut [u8],
    offset: u64,
) -> io::Result<usize> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.read_at(buffer, offset)
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        file.seek_read(buffer, offset)
    }
    #[cfg(not(any(unix, windows)))]
    {
        use std::io::{Read, Seek, SeekFrom};
        let _guard = POSITIONED_READ_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let mut file = file;
        file.seek(SeekFrom::Start(offset))?;
        file.read(buffer)
    }
}

#[cfg(any(test, not(any(unix, windows))))]
static POSITIONED_READ_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn read_native_exact_at(file: &File, buffer: &mut [u8], offset: u64) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        read_exact_with(buffer, offset, |buffer, offset| {
            file.read_at(buffer, offset)
        })
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        read_exact_with(buffer, offset, |buffer, offset| {
            file.seek_read(buffer, offset)
        })
    }
    #[cfg(not(any(unix, windows)))]
    {
        read_exact_at_fallback(file, buffer, offset)
    }
}

fn read_exact_with(
    mut buffer: &mut [u8],
    mut offset: u64,
    mut read_at: impl FnMut(&mut [u8], u64) -> io::Result<usize>,
) -> io::Result<()> {
    let length = u64::try_from(buffer.len()).map_err(|_| invalid_range())?;
    offset.checked_add(length).ok_or_else(invalid_range)?;
    while !buffer.is_empty() {
        match read_at(buffer, offset) {
            Ok(0) => {
                return Err(io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "failed to fill whole buffer",
                ));
            }
            Ok(read) => {
                // The complete range was checked before I/O. File reads cannot
                // return more bytes than the remaining buffer can hold.
                offset += read as u64;
                buffer = &mut buffer[read..];
            }
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

fn invalid_range() -> io::Error {
    io::Error::new(ErrorKind::InvalidInput, "read range end overflows u64")
}

#[cfg(any(test, not(any(unix, windows))))]
fn read_exact_at_fallback(file: &File, buffer: &mut [u8], offset: u64) -> io::Result<()> {
    use std::io::{Read, Seek, SeekFrom};
    // Cloning a File can share its cursor. Serialize the whole sequence across
    // callers of this helper when the platform has no positioned-read API.
    let _guard = POSITIONED_READ_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let mut file = file;
    read_exact_with(buffer, offset, |buffer, offset| {
        file.seek(SeekFrom::Start(offset))?;
        file.read(buffer)
    })
}

/// Read-only positioned file handle optimized for concurrent physical reads.
///
/// On Windows, synchronous `File` handles (`FileExt::seek_read`) acquire the
/// kernel `FileObject->Lock` mutex for the duration of each `ReadFile`, which
/// serializes concurrent threads issuing physical NVMe/disk I/O on a shared
/// handle. `OverlappedReadFile` opens the file with
/// `FILE_FLAG_OVERLAPPED | FILE_FLAG_RANDOM_ACCESS` and uses a thread-local
/// reusable Win32 event per thread so concurrent positioned reads execute in
/// parallel in the kernel.
///
/// On Unix, `pread` (`FileExt::read_at`) is already lockless across threads, so
/// this is a zero-overhead wrapper over `std::fs::File`.
#[derive(Debug)]
pub struct OverlappedReadFile {
    file: File,
}

impl OverlappedReadFile {
    /// Opens an existing file read-only for concurrent positioned reads.
    pub fn open(path: impl AsRef<std::path::Path>) -> io::Result<Self> {
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;

            const FILE_SHARE_READ: u32 = 0x0000_0001;
            const FILE_SHARE_WRITE: u32 = 0x0000_0002;
            const FILE_SHARE_DELETE: u32 = 0x0000_0004;
            const FILE_FLAG_OVERLAPPED: u32 = 0x4000_0000;
            const FILE_FLAG_RANDOM_ACCESS: u32 = 0x1000_0000;

            let file = std::fs::OpenOptions::new()
                .read(true)
                .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
                .custom_flags(FILE_FLAG_OVERLAPPED | FILE_FLAG_RANDOM_ACCESS)
                .open(path)?;
            Ok(Self { file })
        }
        #[cfg(not(windows))]
        {
            let file = File::open(path)?;
            Ok(Self { file })
        }
    }

    pub fn metadata(&self) -> io::Result<std::fs::Metadata> {
        self.file.metadata()
    }
}

impl PositionedReadFile for OverlappedReadFile {
    fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> io::Result<()> {
        #[cfg(windows)]
        {
            read_exact_with(buffer, offset, |chunk, chunk_offset| {
                read_windows_overlapped_once(&self.file, chunk, chunk_offset)
            })
        }
        #[cfg(not(windows))]
        {
            read_native_exact_at(&self.file, buffer, offset)
        }
    }
}

#[cfg(windows)]
fn read_windows_overlapped_once(file: &File, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
    use std::ffi::c_void;
    use std::os::windows::io::AsRawHandle;

    const ERROR_HANDLE_EOF: i32 = 38;
    const ERROR_IO_PENDING: i32 = 997;

    #[repr(C)]
    struct Overlapped {
        _internal: usize,
        _internal_high: usize,
        _offset: u32,
        _offset_high: u32,
        _event: *mut c_void,
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn CreateEventW(
            security_attributes: *mut c_void,
            manual_reset: i32,
            initial_state: i32,
            name: *const u16,
        ) -> *mut c_void;
        fn ResetEvent(event: *mut c_void) -> i32;
        fn CloseHandle(handle: *mut c_void) -> i32;
        fn ReadFile(
            file: *mut c_void,
            buffer: *mut c_void,
            bytes_to_read: u32,
            bytes_read: *mut u32,
            overlapped: *mut Overlapped,
        ) -> i32;
        fn GetOverlappedResult(
            file: *mut c_void,
            overlapped: *mut Overlapped,
            bytes_transferred: *mut u32,
            wait: i32,
        ) -> i32;
    }

    struct ThreadEvent(*mut c_void);
    impl Drop for ThreadEvent {
        fn drop(&mut self) {
            if !self.0.is_null() {
                // SAFETY: ThreadEvent exclusively owns the manual-reset Win32 Event handle.
                unsafe {
                    CloseHandle(self.0);
                }
            }
        }
    }

    thread_local! {
        static OVERLAPPED_EVENT: std::cell::RefCell<Option<ThreadEvent>> =
            const { std::cell::RefCell::new(None) };
    }

    let event = OVERLAPPED_EVENT.with(|slot| -> io::Result<*mut c_void> {
        let mut guard = slot.borrow_mut();
        if let Some(existing) = guard.as_ref() {
            // SAFETY: existing.0 is a valid thread-local Event handle.
            if unsafe { ResetEvent(existing.0) } == 0 {
                return Err(io::Error::last_os_error());
            }
            return Ok(existing.0);
        }
        // SAFETY: Creates an unnamed manual-reset non-signaled Event handle.
        let handle = unsafe { CreateEventW(std::ptr::null_mut(), 1, 0, std::ptr::null()) };
        if handle.is_null() {
            return Err(io::Error::last_os_error());
        }
        *guard = Some(ThreadEvent(handle));
        Ok(handle)
    })?;

    let to_read = u32::try_from(buffer.len()).unwrap_or(u32::MAX);
    let mut overlapped = Overlapped {
        _internal: 0,
        _internal_high: 0,
        _offset: offset as u32,
        _offset_high: (offset >> 32) as u32,
        _event: event,
    };
    let mut bytes_read: u32 = 0;
    // SAFETY: `buffer` and `overlapped` live until either `ReadFile` completes
    // synchronously or `GetOverlappedResult(..., wait=TRUE)` finishes.
    let ok = unsafe {
        ReadFile(
            file.as_raw_handle(),
            buffer.as_mut_ptr().cast(),
            to_read,
            &mut bytes_read,
            &mut overlapped,
        )
    };
    if ok != 0 {
        return Ok(bytes_read as usize);
    }
    let error = io::Error::last_os_error();
    match hawdb_core::error::native_os_error(&error) {
        Some(ERROR_HANDLE_EOF) => Ok(0),
        Some(ERROR_IO_PENDING) => {
            let mut transferred: u32 = 0;
            // SAFETY: Waits synchronously until the pending I/O completes so
            // `buffer` and `overlapped` remain pinned on this stack frame.
            let done = unsafe {
                GetOverlappedResult(file.as_raw_handle(), &mut overlapped, &mut transferred, 1)
            };
            if done != 0 {
                Ok(transferred as usize)
            } else {
                let result_error = io::Error::last_os_error();
                if hawdb_core::error::native_os_error(&result_error) == Some(ERROR_HANDLE_EOF) {
                    Ok(0)
                } else {
                    Err(result_error)
                }
            }
        }
        _ => Err(error),
    }
}

#[cfg(test)]
#[path = "io/tests.rs"]
mod tests;
