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

use super::*;
use std::fs;
#[cfg(unix)]
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};

static SEQUENCE: AtomicU64 = AtomicU64::new(0);

fn temp_root(label: &str) -> std::path::PathBuf {
    let root = std::env::temp_dir().join(format!(
        "hawdb-stage-sweep-{label}-{}-{}",
        std::process::id(),
        SEQUENCE.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir_all(&root).unwrap();
    root
}

fn make_stage(root: &Path, name: &str) {
    fs::create_dir_all(root.join(name).join("inner")).unwrap();
    fs::write(root.join(name).join("inner/f"), b"x").unwrap();
}

fn at(seconds: u64) -> SystemTime {
    std::time::UNIX_EPOCH + Duration::from_secs(seconds)
}

#[test]
fn decision_requires_quiet_tree_and_positive_evidence() {
    let now = at(1_000_000);
    let old = Some(at(1_000_000 - 7200));
    let fresh = Some(at(1_000_000 - 10));
    let grace = Duration::from_secs(3600);
    let birth = Some(at(500_000));
    let running = |started| ProcessState::Running { started };
    let cases = [
        // (state, birth, newest, expected)
        (ProcessState::Gone, birth, old, Verdict::Sweep),
        (ProcessState::Gone, None, old, Verdict::Sweep),
        (ProcessState::Gone, birth, fresh, Verdict::Keep),
        (ProcessState::Gone, birth, None, Verdict::Keep),
        // Newest time in the future (clock step): keep.
        (
            ProcessState::Gone,
            birth,
            Some(at(2_000_000)),
            Verdict::Keep,
        ),
        (ProcessState::Unknown, birth, old, Verdict::Keep),
        // Live owner that started before the stage was born: keep.
        (running(Some(at(400_000))), birth, old, Verdict::Keep),
        // Within the slop: keep.
        (running(Some(at(500_030))), birth, old, Verdict::Keep),
        // Pid reused by a process that started after the stage was born.
        (running(Some(at(600_000))), birth, old, Verdict::Sweep),
        (running(Some(at(600_000))), birth, fresh, Verdict::Keep),
        (running(Some(at(600_000))), None, old, Verdict::Keep),
        (running(None), birth, old, Verdict::Keep),
    ];
    for (index, (state, birth, newest, expected)) in cases.into_iter().enumerate() {
        assert_eq!(
            decide(state, birth, newest, now, grace),
            expected,
            "case {index}"
        );
    }
}

#[test]
fn stat_start_time_parsing_handles_hostile_comm() {
    // Fields after `comm`: state is index 0; starttime (field 22) is index 19.
    let tail = "S 1 1 1 0 -1 0 0 0 0 0 0 0 0 0 20 0 1 0 12345 0 0";
    let stat = format!("42 (we) ird) {tail}");
    // 12345 ticks at 100 Hz after boot at t=1000: 1123.45 s.
    let started = linux_start_time(&stat, 1000, 100).unwrap();
    assert_eq!(started, at(1123) + Duration::from_millis(450));
    assert_eq!(linux_start_time("42 (short) S 1", 1000, 100), None);
    assert_eq!(linux_start_time("garbage", 1000, 100), None);
}

#[test]
fn filetime_conversion_matches_the_unix_epoch() {
    assert_eq!(
        filetime_to_system_time(0x019D_B1DE, 0xD53E_8000),
        Some(at(0))
    );
    assert_eq!(filetime_to_system_time(0, 0), None);
}

#[test]
fn stage_names_parse_strictly() {
    assert_eq!(
        generation_stage_owner_pid(".search-generation.12.3.stage"),
        Some(12)
    );
    for bad in [
        ".search-generation.12.stage",
        ".search-generation.x.3.stage",
        ".search-generation.12.3.stage.keep",
        ".search-generation..3.stage",
        "search-generation.12.3.stage",
        ".search-generation.12.3.4.stage",
    ] {
        assert_eq!(generation_stage_owner_pid(bad), None, "{bad}");
    }
}

/// With a probe that calls every pid dead, only well-formed real directories
/// that no selector names and that are not ours are removed.
#[test]
fn sweep_removes_only_unreferenced_foreign_stage_directories() {
    let root = temp_root("selection");
    let dead = 4_194_303u32;
    let own = std::process::id();
    let names = [
        format!(".search-generation.{dead}.1.stage"),
        format!(".search-generation.{dead}.2.stage"),
        format!(".search-generation.{own}.7.stage"),
        ".search-generation.notapid.4.stage".to_string(),
        format!(".search-generation.{dead}.5.stage.keep"),
        format!(".search-generation.{dead}.3.stage"),
    ];
    for name in &names {
        make_stage(&root, name);
    }
    // The previous selector and the active selector each protect a stage.
    fs::write(root.join(PREVIOUS_MANIFEST_FILE), names[1].as_bytes()).unwrap();
    fs::write(root.join(OUT_OF_CORE_MANIFEST_FILE), names[5].as_bytes()).unwrap();
    let active_before = fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    fs::write(root.join("search_projection.hawdb"), b"current").unwrap();
    #[cfg(unix)]
    {
        // A symlink named like a dead stage is never followed or removed.
        let outside = root.join("outside");
        fs::create_dir_all(&outside).unwrap();
        fs::write(outside.join("precious"), b"y").unwrap();
        std::os::unix::fs::symlink(
            &outside,
            root.join(format!(".search-generation.{dead}.9.stage")),
        )
        .unwrap();
    }

    let now = SystemTime::now() + Duration::from_secs(5);
    sweep_with(&root, Duration::ZERO, now, |_| ProcessState::Gone);

    assert!(!root.join(&names[0]).exists(), "dead stage removed");
    assert!(
        root.join(&names[1]).exists(),
        "previous-selector stage kept"
    );
    assert!(root.join(&names[2]).exists(), "own stage kept");
    assert!(root.join(&names[3]).exists(), "malformed name kept");
    assert!(root.join(&names[4]).exists(), "suffix mismatch kept");
    assert!(root.join(&names[5]).exists(), "active-selector stage kept");
    assert_eq!(
        fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        active_before
    );
    assert_eq!(
        fs::read(root.join("search_projection.hawdb")).unwrap(),
        b"current"
    );
    #[cfg(unix)]
    {
        assert!(
            root.join("outside/precious").exists(),
            "symlink target untouched"
        );
        assert!(
            fs::symlink_metadata(root.join(format!(".search-generation.{dead}.9.stage")))
                .unwrap()
                .file_type()
                .is_symlink()
        );
    }
    // Idempotent.
    sweep_with(&root, Duration::ZERO, now, |_| ProcessState::Gone);
    assert!(root.join(&names[2]).exists());
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn sweep_keeps_everything_when_liveness_is_unknown_or_tree_is_fresh() {
    let root = temp_root("keep");
    let name = ".search-generation.4194303.1.stage";
    make_stage(&root, name);
    let later = SystemTime::now() + Duration::from_secs(5);
    sweep_with(&root, Duration::ZERO, later, |_| ProcessState::Unknown);
    assert!(root.join(name).exists(), "unknown liveness keeps");
    // Real clock and default grace: a freshly written stage of a dead pid stays.
    sweep_dead_generation_stages(&root);
    assert!(root.join(name).exists(), "fresh tree keeps");
    fs::remove_dir_all(root).unwrap();
}

/// Kills and reaps the child by its own handle, also when an assertion fails.
#[cfg(unix)]
struct Reaper(Child);

#[cfg(unix)]
impl Reaper {
    fn finish(&mut self) {
        self.0.kill().unwrap();
        self.0.wait().unwrap();
    }
}

#[cfg(unix)]
impl Drop for Reaper {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[cfg(unix)]
fn backdate(path: &Path, age: Duration) {
    let when = SystemTime::now() - age;
    let metadata = fs::symlink_metadata(path).unwrap();
    if metadata.is_dir() {
        for entry in fs::read_dir(path).unwrap() {
            backdate(&entry.unwrap().path(), age);
        }
    }
    fs::File::open(path).unwrap().set_modified(when).unwrap();
}

/// A really live process is never judged dead, whatever the grace; once it is
/// killed and reaped, the same stage is swept.
#[cfg(unix)]
#[test]
fn live_child_stage_survives_until_the_child_is_reaped() {
    let root = temp_root("live");
    let mut child = Reaper(
        Command::new("sleep")
            .arg("30")
            .stdin(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let name = format!(".search-generation.{}.1.stage", child.0.id());
    make_stage(&root, &name);
    let later = SystemTime::now() + Duration::from_secs(5);
    sweep_with(&root, Duration::ZERO, later, probe_process);
    assert!(root.join(&name).exists(), "stage of a live process kept");
    // Also under the default policy with an old tree.
    backdate(&root.join(&name), Duration::from_secs(7200));
    sweep_dead_generation_stages(&root);
    assert!(root.join(&name).exists(), "stage of a live process kept");

    child.finish();
    sweep_dead_generation_stages(&root);
    assert!(
        !root.join(&name).exists(),
        "stage of a reaped process swept"
    );
    fs::remove_dir_all(root).unwrap();
}

/// A child builds its own stage and is SIGKILLed mid-build. Reopen's recovery
/// removes the stage but touches nothing the selectors reference.
#[cfg(unix)]
#[test]
fn killed_writer_stage_is_removed_by_recovery_and_selected_content_is_untouched() {
    let root = temp_root("crash");
    let script = r#"d=".search-generation.$$.1.stage"; mkdir -p "$d/inner" && echo partial > "$d/inner/f" && : > ready && exec sleep 30"#;
    let mut child = Reaper(
        Command::new("sh")
            .args(["-c", script])
            .current_dir(&root)
            .stdin(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let started = std::time::Instant::now();
    while !root.join("ready").exists() {
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "child never became ready"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    let pid = child.0.id();
    let crashed = format!(".search-generation.{pid}.1.stage");
    let referenced = format!(".search-generation.{pid}.2.stage");
    assert!(root.join(&crashed).join("inner/f").exists());
    make_stage(&root, &referenced);
    // The active selector names one stage; its content must survive.
    fs::write(root.join(OUT_OF_CORE_MANIFEST_FILE), referenced.as_bytes()).unwrap();
    fs::write(root.join("search_projection.hawdb"), b"selected").unwrap();

    child.finish();
    backdate(&root.join(&crashed), Duration::from_secs(7200));
    backdate(&root.join(&referenced), Duration::from_secs(7200));

    sweep_dead_generation_stages(&root);
    assert!(!root.join(&crashed).exists(), "crashed stage removed");
    assert!(
        root.join(&referenced).join("inner/f").exists(),
        "selected stage kept"
    );
    assert_eq!(
        fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        referenced.as_bytes()
    );
    assert_eq!(
        fs::read(root.join("search_projection.hawdb")).unwrap(),
        b"selected"
    );

    // The real unregistered open (which holds the publication lease): without
    // any selector it removes the leftover.
    // (The placeholder snapshot is not a real one, so drop it before opening.)
    fs::remove_file(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    fs::remove_file(root.join("search_projection.hawdb")).unwrap();
    crate::SearchIndex::open(&root).unwrap();
    assert!(
        !root.join(&referenced).exists(),
        "open-time recovery sweeps it"
    );
    fs::remove_dir_all(root).unwrap();
}
