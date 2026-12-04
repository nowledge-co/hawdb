// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, Ordering};

const CASE_PROTOCOL: &str = "shiro-wal-tail-case-v1";
static NEXT_CASE: AtomicU64 = AtomicU64::new(0);

/// Editable inputs, never paths to an existing database. Replay always builds a
/// fresh synthetic database and modifies only its own WAL.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WalTailCase {
    pub seed: u64,
    pub checkpoint: bool,
    pub out_of_core: bool,
    pub relaxed: bool,
    pub payload_bytes: usize,
    pub batch_operations: u64,
    pub cut_mode: u64,
}

impl WalTailCase {
    pub fn generate(seed: u64) -> Self {
        Self {
            seed,
            checkpoint: seed & 8 != 0,
            out_of_core: seed & 16 != 0,
            relaxed: seed & 32 != 0,
            payload_bytes: 32 * 1024 + (seed.rotate_right(13) as usize % (64 * 1024)),
            batch_operations: 2 + seed % 3,
            cut_mode: seed % 8,
        }
    }

    pub fn json(&self) -> JsonValue {
        json!({"protocol": CASE_PROTOCOL, "seed": self.seed, "checkpoint": self.checkpoint,
            "out_of_core": self.out_of_core, "relaxed": self.relaxed,
            "payload_bytes": self.payload_bytes, "batch_operations": self.batch_operations,
            "cut_mode": self.cut_mode})
    }

    pub fn parse(value: &JsonValue) -> Result<Self, String> {
        let object = value.as_object().ok_or("WAL case must be an object")?;
        let fields = [
            "protocol",
            "seed",
            "checkpoint",
            "out_of_core",
            "relaxed",
            "payload_bytes",
            "batch_operations",
            "cut_mode",
        ];
        if object.len() != fields.len() || fields.iter().any(|key| !object.contains_key(*key)) {
            return Err("WAL case has missing or unknown fields".into());
        }
        if value["protocol"] != CASE_PROTOCOL {
            return Err("unsupported WAL case protocol".into());
        }
        let number = |key: &str| {
            value[key]
                .as_u64()
                .ok_or_else(|| format!("{key} must be an unsigned integer"))
        };
        let boolean = |key: &str| {
            value[key]
                .as_bool()
                .ok_or_else(|| format!("{key} must be a boolean"))
        };
        let case = Self {
            seed: number("seed")?,
            checkpoint: boolean("checkpoint")?,
            out_of_core: boolean("out_of_core")?,
            relaxed: boolean("relaxed")?,
            payload_bytes: usize::try_from(number("payload_bytes")?)
                .map_err(|_| "payload size overflow")?,
            batch_operations: number("batch_operations")?,
            cut_mode: number("cut_mode")?,
        };
        case.validate()?;
        Ok(case)
    }

    fn validate(&self) -> Result<(), String> {
        if !(32 * 1024..=1024 * 1024).contains(&self.payload_bytes)
            || !(2..=8).contains(&self.batch_operations)
            || self.cut_mode > 7
        {
            return Err(
                "WAL case requires 32 KiB..1 MiB payload, 2..8 batch operations and cut_mode 0..7"
                    .into(),
            );
        }
        Ok(())
    }
}

/// Retains case.json, trace.json, WAL bytes, quarantine and failure.json on
/// failure or panic. The caller supplies a local artifact root, never a database.
pub fn replay_wal_tail_case(case: &WalTailCase, artifacts: &Path) -> Result<JsonValue, String> {
    case.validate()?;
    fs::create_dir_all(artifacts).map_err(|e| e.to_string())?;
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|e| e.to_string())?
        .as_nanos();
    let path = artifacts.join(format!(
        "wal-tail-{}-{nonce}-{}",
        std::process::id(),
        NEXT_CASE.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir(&path).map_err(|e| e.to_string())?;
    fs::write(
        path.join("case.json"),
        serde_json::to_vec_pretty(&case.json()).map_err(|e| e.to_string())?,
    )
    .map_err(|e| e.to_string())?;
    finish_case(&path, case, || run_case(&path.join("database"), case))
}

fn finish_case(
    path: &Path,
    case: &WalTailCase,
    run: impl FnOnce() -> Result<JsonValue, Box<dyn Error>>,
) -> Result<JsonValue, String> {
    let outcome = catch_unwind(AssertUnwindSafe(run));
    let (signature, detail) = match outcome {
        Ok(Ok(report)) => {
            fs::remove_dir_all(path).map_err(|e| format!("successful WAL case cleanup: {e}"))?;
            return Ok(report);
        }
        Ok(Err(error)) => {
            let signature = if let Some(failure) = error.downcast_ref::<RecoveryFailure>() {
                format!("{}_{}", failure.stage, failure.cause.code())
            } else {
                error
                    .downcast_ref::<Violation>()
                    .map_or("infrastructure".into(), |v| v.0.to_string())
            };
            (signature, error.to_string())
        }
        Err(_) => ("panic".into(), "WAL recovery oracle panicked".into()),
    };
    let report = json!({"success": false, "case": case.json(), "failure_signature": signature,
        "detail": detail, "artifact_directory": path,
        "replay_case": path.join("case.json")});
    fs::write(
        path.join("failure.json"),
        serde_json::to_vec_pretty(&report).map_err(|e| e.to_string())?,
    )
    .map_err(|e| format!("cannot persist failure report in {}: {e}", path.display()))?;
    Ok(report)
}

#[derive(Debug)]
struct RecoveryFailure {
    stage: &'static str,
    cause: hawdb::HawDBError,
}

impl std::fmt::Display for RecoveryFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.stage, self.cause)
    }
}
impl Error for RecoveryFailure {}

pub(super) fn recovery_step<T>(
    stage: &'static str,
    result: Result<T, hawdb::HawDBError>,
) -> Result<T, Box<dyn Error>> {
    use hawdb::HawDBError::*;
    result.map_err(|cause| -> Box<dyn Error> {
        match cause {
            StorageIntegrity(_)
            | UnsupportedStorageFormat(_)
            | Execution(_)
            | Parse(_)
            | Semantic(_)
            | Constraint { .. }
            | Schema { .. }
            | ReadOnly { .. }
            | WalRecoveryIo {
                kind: std::io::ErrorKind::InvalidData | std::io::ErrorKind::UnexpectedEof,
                ..
            } => Box::new(RecoveryFailure { stage, cause }),
            // Untyped Storage also wraps native filesystem errors. Only shrink
            // a failure when the engine supplies an identifiable contract cause.
            _ => Box::new(cause),
        }
    })
}

#[derive(Debug)]
pub(super) struct Violation(pub &'static str);
impl std::fmt::Display for Violation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl Error for Violation {}

/// Bounded reduction preserving the exact invariant failure signature. Generic
/// infrastructure failures and panics are retained, never treated as shrinkable
/// semantic mismatches. Every failed candidate keeps its own evidence directory.
pub fn shrink_wal_tail_case(case: WalTailCase, artifacts: &Path) -> Result<JsonValue, String> {
    shrink_with(case, |candidate| replay_wal_tail_case(candidate, artifacts))
}

fn shrink_with(
    mut case: WalTailCase,
    mut run: impl FnMut(&WalTailCase) -> Result<JsonValue, String>,
) -> Result<JsonValue, String> {
    let initial = run(&case)?;
    let signature = initial["failure_signature"]
        .as_str()
        .ok_or("case does not reproduce a failure")?
        .to_owned();
    if signature == "infrastructure" || signature == "panic" {
        return Err("only invariant failures can be shrunk".into());
    }
    let mut evidence = initial;
    let mut attempts = 0;
    loop {
        let mut candidates = Vec::new();
        if case.batch_operations > 2 {
            let mut smaller = case.clone();
            smaller.batch_operations -= 1;
            candidates.push(smaller);
        }
        if case.payload_bytes > 32 * 1024 {
            let mut smaller = case.clone();
            smaller.payload_bytes = (case.payload_bytes / 2).max(32 * 1024);
            candidates.push(smaller);
        }
        if case.cut_mode != 0 {
            let mut smaller = case.clone();
            smaller.cut_mode = 0;
            candidates.push(smaller);
        }
        let mut reduced = false;
        for candidate in candidates {
            if attempts >= 32 {
                break;
            }
            attempts += 1;
            let report = run(&candidate)?;
            if report["success"] == false && report["failure_signature"] == signature {
                case = candidate;
                evidence = report;
                reduced = true;
                break;
            }
        }
        if !reduced || attempts >= 32 {
            break;
        }
    }
    Ok(
        json!({"case": case.json(), "attempts": attempts, "failure_signature": signature, "evidence": evidence}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn editable_cases_validate_and_round_trip() {
        for seed in 0..64 {
            let case = WalTailCase::generate(seed);
            assert_eq!(WalTailCase::parse(&case.json()).unwrap(), case);
        }
        let mut invalid = WalTailCase::generate(0).json();
        invalid["payload_bytes"] = json!(u64::MAX);
        assert!(WalTailCase::parse(&invalid).is_err());
        let mut invalid = WalTailCase::generate(0).json();
        invalid["database"] = json!("foreign");
        assert!(WalTailCase::parse(&invalid).is_err());
    }

    #[test]
    fn shrinking_retains_the_original_failure_not_any_error() {
        let mut case = WalTailCase::generate(7);
        case.payload_bytes = 128 * 1024;
        case.batch_operations = 8;
        let report = shrink_with(case, |case| Ok(json!({"success": false,
            "failure_signature": if case.batch_operations < 3 { "other_failure" } else { "partial_batch" }}))).unwrap();
        assert_eq!(report["case"]["batch_operations"], 3);
        assert_eq!(report["case"]["payload_bytes"], 32 * 1024);
        assert_eq!(report["case"]["cut_mode"], 0);
        assert!(shrink_with(WalTailCase::generate(0), |_| Ok(
            json!({"success": false, "failure_signature": "infrastructure"})
        ))
        .is_err());
    }

    #[test]
    fn recovery_errors_shrink_by_stage_and_fixture_io_does_not() {
        let path = std::env::temp_dir().join(format!(
            "shiro-classify-{}-{}",
            std::process::id(),
            NEXT_CASE.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        for stage in ["repair_open", "strict_reopen"] {
            let mut case = WalTailCase::generate(7);
            case.batch_operations = 5;
            let report = shrink_with(case, |candidate| {
                finish_case(&path, candidate, || {
                    recovery_step(
                        stage,
                        Err(hawdb::HawDBError::StorageIntegrity("damaged WAL".into())),
                    )
                })
            })
            .unwrap();
            assert_eq!(report["case"]["batch_operations"], 2);
            assert_eq!(
                report["failure_signature"],
                format!(
                    "{}_{}",
                    stage,
                    hawdb::HawDBError::StorageIntegrity(String::new()).code()
                )
            );
            assert!(report["evidence"]["detail"]
                .as_str()
                .unwrap()
                .contains("damaged WAL"));
        }
        assert!(
            shrink_with(WalTailCase::generate(0), |candidate| finish_case(
                &path,
                candidate,
                || {
                    let error = fs::File::open(path.join("missing")).unwrap_err();
                    recovery_step("strict_reopen", Err(error.into()))
                }
            ))
            .unwrap_err()
            .contains("only invariant failures")
        );
        fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn failure_and_panic_preserve_original_evidence() {
        for panic in [false, true] {
            let path = std::env::temp_dir().join(format!(
                "shiro-evidence-{}-{}",
                std::process::id(),
                NEXT_CASE.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&path).unwrap();
            fs::write(path.join("wal"), b"original bytes").unwrap();
            let report = finish_case(&path, &WalTailCase::generate(0), || {
                assert!(!panic, "negative control");
                Err(Box::new(Violation("partial_batch")))
            })
            .unwrap();
            assert_eq!(report["success"], false);
            assert_eq!(fs::read(path.join("wal")).unwrap(), b"original bytes");
            assert!(path.join("failure.json").exists());
            fs::remove_dir_all(path).unwrap();
        }
    }
}
