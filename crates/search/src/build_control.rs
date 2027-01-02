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

//! Cooperative controls for one mutable projection build, never its readers.

use crate::error::{HawDBError, Result};
use hawdb_core::RuntimeTaskContext;
use hawdb_integrity::Crc32cHasher;
use std::io::{self, Write};

pub(crate) mod json;
pub(crate) mod temporary;

pub(crate) fn checkpoint(context: &RuntimeTaskContext) -> Result<()> {
    #[cfg(test)]
    observation::record();
    context.checkpoint().map_err(HawDBError::RuntimeTaskStopped)
}

/// Constructs a typed, non-retryable [`HawDBError::ResourceBudgetExceeded`]
/// for a configured static build/compaction budget refusal while preserving
/// the original diagnostic message (#1936).
pub(crate) struct ConfiguredBudgetRefusal<'a> {
    pub resource: hawdb_core::ResourceBudgetKind,
    pub scope: hawdb_core::ResourceBudgetScope,
    pub owner: &'a str,
    pub requested: u64,
    pub used: u64,
    pub budget: u64,
    pub budget_option: hawdb_core::ResourceBudgetOption,
    pub message: String,
}

impl ConfiguredBudgetRefusal<'_> {
    pub(crate) fn into_error(self) -> HawDBError {
        hawdb_core::ResourceBudgetError {
            resource: self.resource,
            scope: self.scope,
            owner: self.owner.into(),
            memory_class: None,
            requested: self.requested,
            used: self.used,
            budget: self.budget,
            budget_option: self.budget_option,
            message: self.message,
            retryable: false,
        }
        .into()
    }
}

pub(crate) fn yield_checkpoint(context: &RuntimeTaskContext) -> Result<()> {
    #[cfg(test)]
    observation::record();
    context.yield_checkpoint()
}

pub(crate) fn write_checksummed(
    writer: &mut impl Write,
    bytes: &[u8],
    context: Option<&RuntimeTaskContext>,
) -> io::Result<u64> {
    let mut writer = CheckedWriter::new(writer, context);
    let mut digest = Crc32cHasher::new();
    for chunk in bytes.chunks(8192) {
        writer.write_all(chunk)?;
        digest.update(chunk);
    }
    writer.checkpoint()?;
    Ok(digest.finish())
}

pub(crate) struct CheckedWriter<'a, W> {
    writer: &'a mut W,
    context: Option<&'a RuntimeTaskContext>,
}

impl<'a, W> CheckedWriter<'a, W> {
    pub(crate) fn new(writer: &'a mut W, context: Option<&'a RuntimeTaskContext>) -> Self {
        Self { writer, context }
    }

    fn checkpoint(&self) -> io::Result<()> {
        self.context
            .map_or(Ok(()), checkpoint)
            .map_err(io::Error::other)
    }
}

impl<W: Write> Write for CheckedWriter<'_, W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.checkpoint()?;
        self.writer.write(&bytes[..bytes.len().min(8192)])
    }

    fn flush(&mut self) -> io::Result<()> {
        self.checkpoint()?;
        self.writer.flush()
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) mod observation;

#[cfg(test)]
pub(crate) mod read_observation;
