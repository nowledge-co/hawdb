// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Stream the canonical typed JSON into SHA-256. Scratch is bounded by one
//! row's keys and one value, rather than a second complete result payload.
use hawdb::QueryOutput;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, io::Write};

struct HashWriter(Sha256);

impl Write for HashWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub fn digest(output: &QueryOutput) -> String {
    let mut writer = HashWriter(Sha256::new());
    writer.0.update(b"{\"columns\":");
    serde_json::to_writer(&mut writer, output.rows.schema().columns()).expect("column JSON");
    writer.0.update(b",\"rows\":[");
    for (row_index, row) in output.rows.iter().enumerate() {
        if row_index != 0 {
            writer.0.update(b",");
        }
        writer.0.update(b"{");
        let values = row.iter().collect::<BTreeMap<_, _>>();
        for (column_index, (key, value)) in values.into_iter().enumerate() {
            if column_index != 0 {
                writer.0.update(b",");
            }
            serde_json::to_writer(&mut writer, key).expect("column name JSON");
            writer.0.update(b":");
            serde_json::to_writer(&mut writer, &query_workloads::typed_value_json(value))
                .expect("typed value JSON");
        }
        writer.0.update(b"}");
    }
    writer.0.update(b"]}");
    writer
        .0
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}
