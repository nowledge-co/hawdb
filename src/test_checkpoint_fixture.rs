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

use crate::{Database, Value};

/// Captured and planned keys are separately charged during a checkpoint.
/// Keep the live overlay below its limit while making those charges exceed the floor.
pub(crate) fn add_checkpoint_key_delta(db: &mut Database) {
    db.query_sql("CREATE TABLE admission_rows (id TEXT PRIMARY KEY, body TEXT)")
        .unwrap();
    db.checkpoint().unwrap();
    let suffix = "k".repeat(1500);
    let body = Value::String("r".repeat(16));
    for chunk in (0..20_000_i64).collect::<Vec<_>>().chunks(512) {
        let mut tx = db.begin_transaction().unwrap();
        for &id in chunk {
            tx.query_sql_with_params(
                "INSERT INTO admission_rows (id, body) VALUES ($1, $2)",
                &[Value::String(format!("{id:08}{suffix}")), body.clone()],
            )
            .unwrap();
        }
        tx.commit().unwrap();
    }
}
