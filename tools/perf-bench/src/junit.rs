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

//! JUnit XML reporter for Prow `${ARTIFACTS}/junit-hawdb-perf.xml`.

use std::fmt::Write;

#[derive(Debug, Clone)]
pub struct JunitCase {
    pub name: String,
    pub classname: String,
    pub time_secs: f64,
    pub failure_message: Option<String>,
    pub system_out: Option<String>,
}

fn escape_xml(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            c => out.push(c),
        }
    }
    out
}

/// Renders a standard JUnit `<testsuites>` XML document from the evaluated cases.
pub fn render_junit_xml(suite_name: &str, cases: &[JunitCase]) -> String {
    let total = cases.len();
    let failures = cases.iter().filter(|c| c.failure_message.is_some()).count();
    let total_time: f64 = cases.iter().map(|c| c.time_secs).sum();

    let mut xml = String::new();
    let _ = writeln!(xml, r#"<?xml version="1.0" encoding="UTF-8"?>"#);
    let _ = writeln!(
        xml,
        r#"<testsuites tests="{total}" failures="{failures}" errors="0" time="{total_time:.3}">"#,
    );
    let _ = writeln!(
        xml,
        r#"  <testsuite name="{}" tests="{total}" failures="{failures}" errors="0" time="{total_time:.3}">"#,
        escape_xml(suite_name)
    );
    for c in cases {
        let _ = write!(
            xml,
            r#"    <testcase name="{}" classname="{}" time="{:.3}""#,
            escape_xml(&c.name),
            escape_xml(&c.classname),
            c.time_secs
        );
        if c.failure_message.is_none() && c.system_out.is_none() {
            let _ = writeln!(xml, "/>");
            continue;
        }
        let _ = writeln!(xml, ">");
        if let Some(msg) = &c.failure_message {
            let _ = writeln!(xml, r#"      <failure message="{}"/>"#, escape_xml(msg));
        }
        if let Some(out) = &c.system_out {
            let _ = writeln!(xml, r#"      <system-out>{}</system-out>"#, escape_xml(out));
        }
        let _ = writeln!(xml, "    </testcase>");
    }
    let _ = writeln!(xml, "  </testsuite>");
    let _ = writeln!(xml, "</testsuites>");
    xml
}
