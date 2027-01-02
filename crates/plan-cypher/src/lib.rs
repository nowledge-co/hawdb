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

#![cfg_attr(not(test), warn(clippy::print_stdout, clippy::print_stderr))]

#[doc(hidden)]
pub mod execution_reports;
mod logical;
mod output_schema;
pub use output_schema::logical_output_columns;
mod physical;
mod root;

pub use hawdb_cypher::ListPosition;
pub use hawdb_vector_planning::vector::*;
pub use logical::*;
pub use physical::*;
pub use root::*;

#[cfg(test)]
mod schema_tests;

#[cfg(test)]
mod corpus_support;
#[cfg(test)]
mod migration_corpus_tests;
