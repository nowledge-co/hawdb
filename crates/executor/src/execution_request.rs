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

//! Storage-neutral inputs for one executor invocation.

use crate::result_delivery::OutputLimits;
use crate::ExecutionMemoryConfig;
use hawdb_core::{RuntimeTaskContext, Value};
use hawdb_plan_cypher::PhysicalPlan;
use std::collections::BTreeMap;

#[derive(Clone, Copy)]
pub struct ExecutionRequest<'a> {
    plan: &'a PhysicalPlan,
    parameters: &'a BTreeMap<String, Value>,
    output_limits: OutputLimits,
    output_columns: Option<&'a [String]>,
    memory: &'a ExecutionMemoryConfig,
    task_context: Option<&'a RuntimeTaskContext>,
    host_scorer: Option<&'a dyn crate::scoring::HostScorerProvider>,
    statement_clock: Option<hawdb_core::temporal::OffsetDateTime>,
    csv_import: Option<&'a crate::load_csv::CsvImportPolicy>,
    capture_process_memory: bool,
}

impl<'a> ExecutionRequest<'a> {
    pub fn new(
        plan: &'a PhysicalPlan,
        parameters: &'a BTreeMap<String, Value>,
        memory: &'a ExecutionMemoryConfig,
    ) -> Self {
        Self {
            plan,
            parameters,
            output_limits: OutputLimits::default(),
            output_columns: None,
            memory,
            task_context: None,
            host_scorer: None,
            statement_clock: None,
            csv_import: None,
            capture_process_memory: true,
        }
    }

    /// Controls whether execution captures start/end OS process-memory
    /// snapshots (`getrusage`, `/proc/self/statm`, or Mach `task_info`).
    ///
    /// Defaults to `true` so direct executor and profiled callers keep
    /// populated resident-memory metrics; unprofiled query facades can disable
    /// it to avoid per-query OS syscalls.
    #[doc(hidden)]
    pub fn with_process_memory_sampling(mut self, enabled: bool) -> Self {
        self.capture_process_memory = enabled;
        self
    }

    #[doc(hidden)]
    pub fn capture_process_memory(self) -> bool {
        self.capture_process_memory
    }

    /// Allows `LOAD CSV` sources beneath the policy's import directory.
    pub fn with_csv_import(
        mut self,
        csv_import: Option<&'a crate::load_csv::CsvImportPolicy>,
    ) -> Self {
        self.csv_import = csv_import;
        self
    }

    pub fn csv_import(self) -> Option<&'a crate::load_csv::CsvImportPolicy> {
        self.csv_import
    }

    /// Preserve the logical projection independently of physical rewrites.
    pub fn with_output_columns(mut self, columns: Option<&'a [String]>) -> Self {
        self.output_columns = columns;
        self
    }

    pub fn output_columns(self) -> Option<&'a [String]> {
        self.output_columns
    }

    pub fn with_output_limits(
        mut self,
        max_rows: Option<usize>,
        max_payload_bytes: Option<usize>,
    ) -> Self {
        self.output_limits = OutputLimits {
            max_rows,
            max_payload_bytes,
        };
        self
    }

    pub fn with_optional_task_context(
        mut self,
        task_context: Option<&'a RuntimeTaskContext>,
    ) -> Self {
        self.task_context = task_context;
        self
    }

    pub fn with_task_context(mut self, task_context: &'a RuntimeTaskContext) -> Self {
        self.task_context = Some(task_context);
        self
    }

    /// The statement instant that planning observed. Execution pins it, so
    /// that clock reads evaluated per row (`datetime({timezone: '+01:00'})`)
    /// observe the same instant as clock reads bound during planning.
    pub fn with_statement_clock(mut self, instant: hawdb_core::temporal::OffsetDateTime) -> Self {
        self.statement_clock = Some(instant);
        self
    }

    pub fn statement_clock(self) -> Option<hawdb_core::temporal::OffsetDateTime> {
        self.statement_clock
    }

    pub fn plan(self) -> &'a PhysicalPlan {
        self.plan
    }

    pub fn parameters(self) -> &'a BTreeMap<String, Value> {
        self.parameters
    }

    pub fn output_limits(self) -> OutputLimits {
        self.output_limits
    }

    pub fn memory(self) -> &'a ExecutionMemoryConfig {
        self.memory
    }

    pub fn task_context(self) -> Option<&'a RuntimeTaskContext> {
        self.task_context
    }

    #[doc(hidden)]
    pub fn with_optional_host_scorer(
        mut self,
        scorer: Option<&'a dyn crate::scoring::HostScorerProvider>,
    ) -> Self {
        self.host_scorer = scorer;
        self
    }

    #[doc(hidden)]
    pub fn host_scorer(self) -> Option<&'a dyn crate::scoring::HostScorerProvider> {
        self.host_scorer
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_preserves_storage_neutral_execution_inputs() {
        let plan = PhysicalPlan::EmptyExec;
        let parameters = BTreeMap::from([("limit".to_string(), Value::Int(7))]);
        let memory = ExecutionMemoryConfig::default();
        let task_context = RuntimeTaskContext::default();

        let request = ExecutionRequest::new(&plan, &parameters, &memory)
            .with_output_limits(Some(4), Some(1024))
            .with_task_context(&task_context);

        assert!(matches!(request.plan(), PhysicalPlan::EmptyExec));
        assert!(std::ptr::eq(request.parameters(), &parameters));
        assert_eq!(request.output_limits().max_rows, Some(4));
        assert_eq!(request.output_limits().max_payload_bytes, Some(1024));
        assert!(std::ptr::eq(request.memory(), &memory));
        assert!(std::ptr::eq(request.task_context().unwrap(), &task_context));
    }
}
