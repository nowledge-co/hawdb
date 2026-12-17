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

//! Process resource sampling (`RssAnon`, `RssFile`, `VmHWM`, CPU time) and
//! inode-deduplicated disk plane accounting (`graph`, `relational`, `search`, `total`).

use serde::Serialize;
use std::collections::HashSet;
use std::path::Path;

#[derive(Debug, Default, Clone, Copy, Serialize)]
pub struct ProcStatus {
    pub rss_kib: u64,
    pub hwm_kib: u64,
    pub rss_anon_kib: u64,
    pub rss_file_kib: u64,
    pub rss_shmem_kib: u64,
    pub threads: usize,
}

#[derive(Debug, Default, Clone, Copy, Serialize)]
pub struct DiskPlanes {
    pub graph_bytes: u64,
    pub relational_bytes: u64,
    pub search_bytes: u64,
    pub total_bytes: u64,
    pub unique_files: usize,
}

pub fn read_proc_status() -> ProcStatus {
    let text = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let mut s = ProcStatus::default();
    for line in text.lines() {
        let parse_val = |rest: &str| -> u64 {
            rest.split_whitespace()
                .next()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0)
        };
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            s.rss_kib = parse_val(rest);
        } else if let Some(rest) = line.strip_prefix("VmHWM:") {
            s.hwm_kib = parse_val(rest);
        } else if let Some(rest) = line.strip_prefix("RssAnon:") {
            s.rss_anon_kib = parse_val(rest);
        } else if let Some(rest) = line.strip_prefix("RssFile:") {
            s.rss_file_kib = parse_val(rest);
        } else if let Some(rest) = line.strip_prefix("RssShmem:") {
            s.rss_shmem_kib = parse_val(rest);
        } else if let Some(rest) = line.strip_prefix("Threads:") {
            s.threads = parse_val(rest) as usize;
        }
    }
    s
}

pub fn read_cpu_ns() -> u64 {
    #[cfg(unix)]
    {
        let mut ts = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: `ts` is a valid mutable stack `timespec` passed to POSIX clock_gettime.
        if unsafe { libc::clock_gettime(libc::CLOCK_PROCESS_CPUTIME_ID, &mut ts) } == 0 {
            (ts.tv_sec as u64) * 1_000_000_000 + (ts.tv_nsec as u64)
        } else {
            0
        }
    }
    #[cfg(not(unix))]
    {
        0
    }
}

fn walk_dedup(dir: &Path, seen: &mut HashSet<(u64, u64)>) -> (usize, u64) {
    #[cfg(unix)]
    use std::os::unix::fs::MetadataExt;

    let mut files = 0usize;
    let mut bytes = 0u64;
    let Ok(rd) = std::fs::read_dir(dir) else {
        return (0, 0);
    };
    for entry in rd.flatten() {
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if meta.is_file() {
            #[cfg(unix)]
            let is_new = seen.insert((meta.dev(), meta.ino()));
            #[cfg(not(unix))]
            let is_new = true;
            if is_new {
                files += 1;
                bytes += meta.len();
            }
        } else if meta.is_dir() {
            let (f, b) = walk_dedup(&entry.path(), seen);
            files += f;
            bytes += b;
        }
    }
    (files, bytes)
}

/// Computes inode-deduplicated byte sizes split by plane under `db_dir`.
///
/// A shared `seen` set guarantees hardlinked files are counted exactly once
/// across the whole store.
pub fn disk_planes_deduped(db_dir: &Path) -> DiskPlanes {
    let mut seen: HashSet<(u64, u64)> = HashSet::new();
    let mut total_files = 0usize;

    let (gf, graph_bytes) = walk_dedup(&db_dir.join("graph"), &mut seen);
    total_files += gf;

    let (sf, search_bytes) = walk_dedup(&db_dir.join("search_projection"), &mut seen);
    total_files += sf;

    let (rf, mut relational_bytes) = walk_dedup(&db_dir.join("relational"), &mut seen);
    total_files += rf;

    // Any remaining files/subdirs directly under db_dir belong to relational/metadata planes.
    if let Ok(rd) = std::fs::read_dir(db_dir) {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        for entry in rd.flatten() {
            let name = entry.file_name();
            if name == "graph" || name == "search_projection" || name == "relational" {
                continue;
            }
            let Ok(meta) = entry.metadata() else {
                continue;
            };
            if meta.is_dir() {
                let (ef, eb) = walk_dedup(&entry.path(), &mut seen);
                total_files += ef;
                relational_bytes += eb;
            } else if meta.is_file() {
                #[cfg(unix)]
                let is_new = seen.insert((meta.dev(), meta.ino()));
                #[cfg(not(unix))]
                let is_new = true;
                if is_new {
                    total_files += 1;
                    relational_bytes += meta.len();
                }
            }
        }
    }

    DiskPlanes {
        graph_bytes,
        relational_bytes,
        search_bytes,
        total_bytes: graph_bytes + relational_bytes + search_bytes,
        unique_files: total_files,
    }
}

pub fn pct(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

pub fn median(vals: &[f64]) -> f64 {
    if vals.is_empty() {
        return 0.0;
    }
    let mut s = vals.to_vec();
    s.sort_by(|a, b| a.total_cmp(b));
    let mid = s.len() / 2;
    if s.len() % 2 == 1 {
        s[mid]
    } else {
        (s[mid - 1] + s[mid]) / 2.0
    }
}

pub fn r2(x: f64) -> f64 {
    (x * 100.0).round() / 100.0
}

pub fn r3(x: f64) -> f64 {
    (x * 1000.0).round() / 1000.0
}

pub fn r4(x: f64) -> f64 {
    (x * 10000.0).round() / 10000.0
}
