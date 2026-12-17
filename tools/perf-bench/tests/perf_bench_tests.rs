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

use hawdb_perf_bench::corpus::{generate_corpus, Scale, EMBEDDING_DIM};
use hawdb_perf_bench::junit::{render_junit_xml, JunitCase};
use hawdb_perf_bench::metrics::disk_planes_deduped;
use hawdb_perf_bench::runner::{run_benchmark, RunConfig};
use std::fs;

#[test]
fn corpus_is_deterministic_and_has_bilingual_and_long_queries() {
    let a = generate_corpus(Scale::K1, 42);
    let b = generate_corpus(Scale::K1, 42);
    assert_eq!(a.docs.len(), 1_000);
    assert_eq!(a.queries.len(), 110);
    assert_eq!(a.burst_ops.len(), 125);
    assert_eq!(a.docs[0].embedding.len(), EMBEDDING_DIM);
    assert_eq!(a.docs[0].embedding, b.docs[0].embedding);
    assert_eq!(a.docs[7].text, b.docs[7].text);

    let has_cjk = a
        .docs
        .iter()
        .any(|d| d.text.chars().any(|c| c as u32 >= 0x4E00));
    assert!(has_cjk, "corpus must include CJK characters");
    let long_queries = a.queries.iter().filter(|q| q.expect_long_query).count();
    assert!(long_queries >= 5, "expected >64-term queries");
    let measured = a.queries.iter().find(|q| !q.is_warmup).unwrap();
    assert_eq!(measured.gt_vec_unfiltered.len(), 10);
    assert_eq!(measured.gt_vec_role_user.len(), 10);
    assert!(!measured.gt_vec_thread_id.is_empty());
}

#[test]
fn disk_planes_deduplicate_hardlinks_across_dirs() {
    let root = std::env::temp_dir().join(format!("perf_bench_planes_{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(root.join("graph")).unwrap();
    fs::create_dir_all(root.join("search_projection")).unwrap();
    fs::create_dir_all(root.join("relational")).unwrap();

    let g_file = root.join("graph/wal.bin");
    fs::write(&g_file, vec![1u8; 4096]).unwrap();
    let s_file = root.join("search_projection/seg.bin");
    fs::write(&s_file, vec![2u8; 8192]).unwrap();
    // Hardlink inside search_projection must not double-count bytes.
    fs::hard_link(&s_file, root.join("search_projection/seg_link.bin")).unwrap();
    let r_file = root.join("relational/pages.bin");
    fs::write(&r_file, vec![3u8; 2048]).unwrap();

    let planes = disk_planes_deduped(&root);
    assert_eq!(planes.graph_bytes, 4096);
    assert_eq!(planes.search_bytes, 8192);
    assert_eq!(planes.relational_bytes, 2048);
    assert_eq!(planes.total_bytes, 4096 + 8192 + 2048);
    assert_eq!(planes.unique_files, 3);
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn junit_xml_escapes_and_counts_failures() {
    let xml = render_junit_xml(
        "hawdb-perf",
        &[
            JunitCase {
                name: "ok".into(),
                classname: "c".into(),
                time_secs: 1.25,
                failure_message: None,
                system_out: Some("val < 10 & good".into()),
            },
            JunitCase {
                name: "bad".into(),
                classname: "c".into(),
                time_secs: 0.5,
                failure_message: Some("x > y & \"bad\"".into()),
                system_out: None,
            },
        ],
    );
    assert!(xml.contains(r#"tests="2" failures="1" errors="0""#));
    assert!(xml.contains("val &lt; 10 &amp; good"));
    assert!(xml.contains("x &gt; y &amp; &quot;bad&quot;"));
}

#[test]
fn end_to_end_1k_smoke_emits_valid_json_and_junit() {
    let workdir = std::env::temp_dir().join(format!("perf_bench_smoke_{}", std::process::id()));
    let _ = fs::remove_dir_all(&workdir);
    let cfg = RunConfig {
        scale: Scale::K1,
        rounds: 1,
        idle_secs: 0,
        seed: 5206540328311312453,
        hawdb_commit: "smoke-test".to_string(),
        workdir: workdir.clone(),
    };
    let (out, cases, all_ok) = run_benchmark(&cfg);
    assert!(all_ok, "expected all smoke assertions to pass: {cases:?}");
    assert_eq!(out.meta.vector_source, "synthetic-deterministic");
    assert_eq!(out.meta.embedding_dim, 1024);
    assert!(out.meta.disk_deduped_inodes);
    assert_eq!(out.meta.storage_format, "CompactDeduplicated");
    assert_eq!(out.rounds.len(), 1);
    let xml = render_junit_xml("hawdb-perf", &cases);
    assert!(xml.contains(r#"failures="0""#));
    let json_val = serde_json::to_value(&out).unwrap();
    assert_eq!(json_val["meta"]["doc_count"], 1000);
    let _ = fs::remove_dir_all(&workdir);
}
