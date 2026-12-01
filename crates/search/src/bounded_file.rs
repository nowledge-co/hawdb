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

use crate::error::{HawDBError, Result};
use hawdb_storage::file_io::File;
use std::io::{self, Read};
use std::path::Path;

const READ_BUFFER_BYTES: usize = 8192;

pub(crate) fn read_bounded_file(path: &Path, max_bytes: u64) -> Result<Vec<u8>> {
    read_file(path, max_bytes, None)
}

pub(crate) fn read_bounded_open_file(file: File, name: &str, max_bytes: u64) -> Result<Vec<u8>> {
    read_open_file(file, Path::new(name), max_bytes, None)
}

/// Read an immutable artifact whose exact length is bound by its manifest.
///
/// Reserving that admitted length once avoids geometric reallocations. On some
/// allocators repeated reallocations leave resident pages after the Vec drops.
/// Mutable markers and files without a bound length retain progressive growth.
pub(crate) fn read_bound_file(path: &Path, expected_bytes: u64, name: &str) -> Result<Vec<u8>> {
    read_file(path, expected_bytes, Some((expected_bytes, name)))
}

fn read_file(path: &Path, max_bytes: u64, expected_bytes: Option<(u64, &str)>) -> Result<Vec<u8>> {
    // Admission and reading must refer to the same opened file, even if its
    // pathname is replaced while a generation is being published.
    let file = File::open(path)?;
    read_open_file(file, path, max_bytes, expected_bytes)
}

fn read_open_file(
    mut file: File,
    path: &Path,
    max_bytes: u64,
    expected_bytes: Option<(u64, &str)>,
) -> Result<Vec<u8>> {
    let length = file.metadata()?.len();
    crate::out_of_core::manifest_limit::admit_read(path, length)?;
    if length > max_bytes {
        return Err(HawDBError::Storage(format!(
            "search artifact {} requires {length} bytes, exceeding {max_bytes}",
            path.display()
        )));
    }
    if let Some((expected, name)) = expected_bytes
        && length != expected
    {
        return Err(HawDBError::Storage(format!(
            "{name} length or checksum mismatch"
        )));
    }
    let length = usize::try_from(length).map_err(|_| {
        HawDBError::Storage(format!(
            "search artifact {} length does not fit in memory",
            path.display()
        ))
    })?;
    #[cfg(test)]
    tests::after_admission(path);
    let bytes = match expected_bytes {
        Some(_) => read_admitted_bytes_with_capacity(&mut file, length, path, length)?,
        None => read_admitted_bytes(&mut file, length, path)?,
    };
    #[cfg(test)]
    tests::after_read(path);
    Ok(bytes)
}

fn read_admitted_bytes(reader: &mut impl Read, length: usize, path: &Path) -> Result<Vec<u8>> {
    read_admitted_bytes_with_capacity(reader, length, path, 0)
}

fn read_admitted_bytes_with_capacity(
    reader: &mut impl Read,
    length: usize,
    path: &Path,
    initial_capacity: usize,
) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    reserve(&mut bytes, initial_capacity, path)?;
    let mut buffer = [0u8; READ_BUFFER_BYTES];
    while bytes.len() < length {
        let count = buffer.len().min(length - bytes.len());
        reader.read_exact(&mut buffer[..count])?;
        let needed = bytes.len() + count;
        if needed > bytes.capacity() {
            // Grow with data actually read, without quadratic reallocations or
            // reserving the entire caller budget for a small or truncated file.
            let capacity = needed.max(bytes.capacity().saturating_mul(2)).min(length);
            let additional = capacity - bytes.len();
            reserve(&mut bytes, additional, path)?;
        }
        bytes.extend_from_slice(&buffer[..count]);
    }
    // Probe outside the admitted length separately. Growing files must fail,
    // not cause allocation or reading toward the (possibly much larger) limit.
    loop {
        match reader.read(&mut buffer[..1]) {
            Ok(0) => return Ok(bytes),
            Ok(_) => {
                return Err(HawDBError::Storage(format!(
                    "search artifact {} grew beyond its admitted {length} bytes",
                    path.display()
                )));
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error.into()),
        }
    }
}

fn reserve(bytes: &mut Vec<u8>, additional: usize, path: &Path) -> Result<()> {
    bytes.try_reserve_exact(additional).map_err(|error| {
        HawDBError::or_stop(&error, || {
            HawDBError::Storage(format!(
                "search artifact {} allocation failed: {error}",
                path.display()
            ))
        })
    })
}

#[cfg(test)]
pub(crate) mod tests;
