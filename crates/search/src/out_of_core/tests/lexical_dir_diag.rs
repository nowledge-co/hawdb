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

//! Bounded resident memory of the lexical posting-block directory (#1775).

use super::*;

fn make_doc(idx: usize, body_bytes: usize) -> SearchDocument {
    let mut body = String::with_capacity(body_bytes + 16);
    let mut state = (idx as u64)
        .wrapping_mul(0x9e3779b97f4a7c15)
        .wrapping_add(1);
    while body.len() < body_bytes {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let tok = state % 50_000;
        if !body.is_empty() {
            body.push(' ');
        }
        use std::fmt::Write;
        let _ = write!(body, "w{tok:05x}");
    }
    body.truncate(body_bytes);
    SearchDocument {
        id: format!("memory:{idx:06}"),
        title: format!("Title {idx}"),
        content: body.clone(),
        embedding: None,
        metadata: BTreeMap::from([
            ("content".into(), body),
            ("title".into(), format!("Title {idx}")),
            (
                "space_id".into(),
                if idx.is_multiple_of(2) { "team" } else { "ops" }.into(),
            ),
        ]),
    }
}

fn measure_generation(docs: usize, body_bytes: usize) -> (usize, usize, usize, usize) {
    let root = test_dir(&format!("lex-dir-bound-{docs}-{body_bytes}"));
    let _ = fs::remove_dir_all(&root);
    let mut writer = SearchOutOfCoreGenerationWriter::create(&root, Default::default()).unwrap();
    for i in 0..docs {
        writer.push(make_doc(i, body_bytes)).unwrap();
    }
    writer.finish().unwrap();

    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let mut lex_manifest_bytes = 0u64;
    let mut doc_blocks = 0usize;
    let mut post_blocks = 0usize;
    let mut paged_segs = 0usize;
    let mut anchors = 0usize;
    let mut after_retained = 0usize;
    let mut before_inline_estimate = 0usize;
    for seg in &reader.segments {
        let retained = seg.lexical_projection.retained_capacity_bytes();
        after_retained += retained;
        let (_, _, db, ptb, inl, scap, slen, is_paged, ac) =
            seg.lexical_projection.diag_block_stats();
        doc_blocks += db;
        post_blocks += ptb;
        paged_segs += usize::from(is_paged);
        anchors += ac;
        let (all_inline, all_str) = seg.lexical_projection.all_blocks_size_for_test();
        let seg_before_baseline = retained
            .saturating_sub(
                seg.lexical_projection
                    .posting_directory_retained_bytes_for_test(),
            )
            .saturating_sub(inl)
            .saturating_sub(scap)
            .saturating_add(all_inline)
            .saturating_add(all_str);
        before_inline_estimate += seg_before_baseline;
        let _ = slen;
    }
    for seg in &reader.manifest.segments {
        lex_manifest_bytes += seg.lexical_manifest_len;
    }
    // Sanity-check a real search against the paged directory.
    let output = reader
        .search_with_options("w00000", None, SearchMode::Text, options(10, None))
        .unwrap();
    let _ = output.result.hits.len();
    eprintln!(
        "docs={docs} body={body_bytes} segs={} paged_segs={paged_segs} anchors={anchors} \
         lex_manifest={lex_manifest_bytes}B ({:.2} B/doc) doc_blocks={doc_blocks} post_blocks={post_blocks} \
         before_inline={before_inline_estimate}B ({:.2} B/doc) after_paged={after_retained}B ({:.2} B/doc)",
        reader.segments.len(),
        lex_manifest_bytes as f64 / docs as f64,
        before_inline_estimate as f64 / docs as f64,
        after_retained as f64 / docs as f64,
    );
    drop(reader);
    fs::remove_dir_all(root).unwrap();
    (paged_segs, anchors, before_inline_estimate, after_retained)
}

#[test]
#[ignore = "100k docs scaling benchmark for #1775; run explicitly in release"]
fn measure_100k_lexical_block_directory_scaling() {
    for body in [400, 3200] {
        let (paged, _, before, after) = measure_generation(100_000, body);
        assert!(paged > 0);
        assert!(after < before, "after={after} before={before}");
    }
}
