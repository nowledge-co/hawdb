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

//! Durable records of a projection's externally owned kinds (#1814).
//!
//! A host that supplies the documents of some kinds itself (its own text,
//! metadata and embeddings) must keep graph changefeed catch-up from
//! re-deriving and replacing them. Two sidecar files in the projection
//! directory, beside the existing `.reindex_needed` markers, carry this:
//!
//! - [`MARKER`] records the set passed at open;
//! - [`ROWS_MARKER`] records whether the host must (re)supply its rows, fenced
//!   by a projection incarnation and an epoch within that incarnation.
//!
//! Neither is a selector manifest field: readers from 0.31 through 0.33
//! refuse unknown manifest fields, while they ignore these files (they parse
//! as no artifact, do not start with the `search_` prefix that headless-root
//! checks refuse, and match no scratch pattern), so the projection stays
//! readable after a downgrade.
//!
//! Recovery rule: when no set record exists, a maintenance open records the
//! requested set and creates the rows-required fence, because nothing proves
//! the host's rows are present (a new projection, or a record removed out of
//! band). When a record exists and differs from the requested set, the open
//! is refused with [`HawDBError::SearchProjectionOwnershipMismatch`]; nothing
//! diverges silently between, for example, a preparation flow and a runtime.
//! An unparsable record is the typed, non-poisoning
//! [`HawDBError::SearchProjectionOwnershipMarkerCorrupt`]; [`reset`] rewrites
//! both records with a fresh incarnation.

use crate::SearchProjectionKind;
use hawdb_core::{HawDBError, Result, Uuid};
use std::collections::BTreeSet;
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// File name of the set record inside the projection directory.
pub const MARKER: &str = ".externally_owned_search_kinds";
/// File name of the rows-required state inside the projection directory.
pub const ROWS_MARKER: &str = ".externally_owned_rows_required";
/// File name binding a search projection directory to its owning graph database
/// identity for pre-ready startup storage format migration verification.
pub const GRAPH_BINDING_MARKER: &str = ".search_projection.graph_binding";
const HEADER: &str = "hawdb externally owned search kinds v1";
const ROWS_HEADER: &str = "hawdb externally owned rows v2";
const GRAPH_BINDING_HEADER: &str = "hawdb search projection graph binding v1";
/// Headers, six kind names, an incarnation, an epoch and their separators fit comfortably.
const MAX_MARKER_BYTES: u64 = 4096;

/// Whether `name` is a record or one of its write temporaries. Generation
/// cleanup never treats these as candidates.
pub(crate) fn is_record_name(name: &str) -> bool {
    [MARKER, ROWS_MARKER, GRAPH_BINDING_MARKER]
        .iter()
        .any(|marker| {
            name.strip_prefix(marker)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with(".tmp."))
        })
}

/// The fencing token the host must acknowledge after supplying its externally
/// owned rows.
///
/// `incarnation` identifies one durable ownership-state lifetime. `epoch` only
/// grows within that incarnation. A rebuild into a different projection or an
/// explicit recovery reset receives a fresh incarnation, so an acknowledgement
/// retained from an older projection can never clear the new requirement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExternallyOwnedRowsToken {
    pub incarnation: Uuid,
    pub epoch: u64,
}

/// Whether the host must (re)supply the documents of its externally owned
/// kinds in one projection incarnation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExternallyOwnedRowsState {
    pub token: ExternallyOwnedRowsToken,
    pub required: bool,
}

impl ExternallyOwnedRowsState {
    /// The token the host must acknowledge, while rows are required.
    pub fn required_token(self) -> Option<ExternallyOwnedRowsToken> {
        self.required.then_some(self.token)
    }

    /// The next raised state in this incarnation.
    fn raised(self, projection: &Path) -> Result<Self> {
        let epoch = self.token.epoch.checked_add(1).ok_or_else(|| {
            malformed(
                projection,
                ROWS_MARKER,
                "has exhausted its acknowledgement epoch",
            )
        })?;
        Ok(Self {
            token: ExternallyOwnedRowsToken {
                incarnation: self.token.incarnation,
                epoch,
            },
            required: true,
        })
    }
}

/// Reads the recorded set, or `None` when the projection has no record.
pub fn read_recorded_kinds(projection: &Path) -> Result<Option<BTreeSet<SearchProjectionKind>>> {
    let Some(text) = read_bounded(projection, MARKER)? else {
        return Ok(None);
    };
    let mut lines = text.lines();
    if lines.next() != Some(HEADER) {
        return Err(malformed(projection, MARKER, "has an unknown header"));
    }
    let mut kinds = BTreeSet::new();
    for line in lines.filter(|line| !line.is_empty()) {
        let kind = SearchProjectionKind::from_name(line)
            .ok_or_else(|| malformed(projection, MARKER, "names an unknown kind"))?;
        if !kinds.insert(kind) {
            return Err(malformed(projection, MARKER, "repeats a kind"));
        }
    }
    Ok(Some(kinds))
}

/// Reads the rows-required state, or `None` when the file is absent.
pub fn read_rows_state(projection: &Path) -> Result<Option<ExternallyOwnedRowsState>> {
    let Some(text) = read_bounded(projection, ROWS_MARKER)? else {
        return Ok(None);
    };
    let bad = |problem| malformed(projection, ROWS_MARKER, problem);
    let mut lines = text.lines();
    if lines.next() != Some(ROWS_HEADER) {
        return Err(bad("has an unknown header"));
    }
    let incarnation = lines
        .next()
        .and_then(|line| line.strip_prefix("incarnation "))
        .and_then(|value| value.parse::<Uuid>().ok())
        .filter(|value| !value.is_nil())
        .ok_or_else(|| bad("has no valid incarnation"))?;
    let epoch = lines
        .next()
        .and_then(|line| line.strip_prefix("epoch "))
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|value| *value > 0)
        .ok_or_else(|| bad("has no epoch"))?;
    let required = match lines.next() {
        Some("required") => true,
        Some("restored") => false,
        _ => return Err(bad("has no state")),
    };
    if lines.any(|line| !line.is_empty()) {
        return Err(bad("has trailing lines"));
    }
    Ok(Some(ExternallyOwnedRowsState {
        token: ExternallyOwnedRowsToken { incarnation, epoch },
        required,
    }))
}

/// Durably writes `state`.
pub fn write_rows_state(projection: &Path, state: ExternallyOwnedRowsState) -> Result<()> {
    let text = format!(
        "{ROWS_HEADER}\nincarnation {}\nepoch {}\n{}\n",
        state.token.incarnation,
        state.token.epoch,
        if state.required {
            "required"
        } else {
            "restored"
        }
    );
    write_durably(projection, ROWS_MARKER, &text)
}

/// Raises the rows-required fence and returns its new token.
///
/// An absent state starts a fresh projection incarnation. Callers opening an
/// already-owned projection must use [`require_rows_state`] first so a removed
/// sidecar cannot look like an unowned projection.
pub fn raise_rows_required(projection: &Path) -> Result<ExternallyOwnedRowsToken> {
    let raised = match read_rows_state(projection)? {
        Some(state) => state.raised(projection)?,
        None => new_rows_state()?,
    };
    write_rows_state(projection, raised)?;
    Ok(raised.token)
}

/// Requires the state of a projection that already records externally owned
/// kinds. Missing state is corruption, never an implicit restored state.
pub fn require_rows_state(projection: &Path) -> Result<ExternallyOwnedRowsState> {
    read_rows_state(projection)?.ok_or_else(|| malformed(projection, ROWS_MARKER, "is missing"))
}

/// Rewrites both records from `kinds` regardless of their current content,
/// creating a fresh projection incarnation. This is the explicit recovery for
/// an unreadable or missing record
/// ([`HawDBError::SearchProjectionOwnershipMarkerCorrupt`]).
pub fn reset(
    projection: &Path,
    kinds: &BTreeSet<SearchProjectionKind>,
) -> Result<ExternallyOwnedRowsToken> {
    let state = new_rows_state()?;
    write_rows_state(projection, state)?;
    write_record(projection, kinds)?;
    Ok(state.token)
}

/// Clears the requirement only if `token` is still the required fence.
///
/// Returns `false`, changing nothing, when no rows are required or `token` is
/// stale because a later raise or a different projection incarnation replaced
/// it.
pub fn acknowledge_rows_restored(
    projection: &Path,
    token: ExternallyOwnedRowsToken,
) -> Result<bool> {
    let state = require_rows_state(projection)?;
    if state.required_token() != Some(token) {
        return Ok(false);
    }
    write_rows_state(
        projection,
        ExternallyOwnedRowsState {
            token,
            required: false,
        },
    )?;
    Ok(true)
}

/// Compares the requested set with the record and, when `may_record` and no
/// record exists, durably records a non-empty requested set after creating or
/// raising the rows-required fence.
///
/// An empty request against an absent record writes nothing, so projections
/// that never opt in keep their exact directory contents.
pub fn reconcile(
    projection: &Path,
    requested: &BTreeSet<SearchProjectionKind>,
    may_record: bool,
) -> Result<()> {
    match read_recorded_kinds(projection)? {
        Some(recorded) if &recorded == requested => {
            if requested.is_empty() {
                Ok(())
            } else {
                require_rows_state(projection).map(|_| ())
            }
        }
        Some(recorded) => Err(HawDBError::SearchProjectionOwnershipMismatch {
            projection: projection.to_path_buf(),
            recorded: names(&recorded),
            requested: names(requested),
        }),
        None if requested.is_empty() || !may_record => Ok(()),
        None => {
            // Raise first: a crash before the set is recorded raises again.
            raise_rows_required(projection)?;
            write_record(projection, requested)
        }
    }
}

/// Observes the ownership of a projection opened with a non-empty
/// `requested` set, after [`reconcile`] accepted that open.
///
/// Returns the rows state when the record equals `requested`, and
/// [`HawDBError::SearchProjectionOwnershipMismatch`] when it differs. Without
/// a record it returns `Ok(None)` for an open that could not record
/// (`recorded_at_open` false: the projection is not opted in yet, and a later
/// writable open may record it), and the typed corruption error for an open
/// that recorded or verified the set, because the record was then removed
/// out of band and the rows must never look restored.
pub fn observe(
    projection: &Path,
    requested: &BTreeSet<SearchProjectionKind>,
    recorded_at_open: bool,
) -> Result<Option<ExternallyOwnedRowsState>> {
    match read_recorded_kinds(projection)? {
        Some(recorded) if &recorded == requested => require_rows_state(projection).map(Some),
        Some(recorded) => Err(HawDBError::SearchProjectionOwnershipMismatch {
            projection: projection.to_path_buf(),
            recorded: names(&recorded),
            requested: names(requested),
        }),
        None if recorded_at_open => Err(malformed(projection, MARKER, "is missing")),
        None => Ok(None),
    }
}

fn new_rows_state() -> Result<ExternallyOwnedRowsState> {
    Ok(ExternallyOwnedRowsState {
        token: ExternallyOwnedRowsToken {
            incarnation: hawdb_core::generate_uuidv7()?,
            epoch: 1,
        },
        required: true,
    })
}

/// Durably records `kinds` without consulting an existing record.
pub fn write_record(projection: &Path, kinds: &BTreeSet<SearchProjectionKind>) -> Result<()> {
    let mut text = String::from(HEADER);
    for kind in kinds {
        text.push('\n');
        text.push_str(kind.as_str());
    }
    text.push('\n');
    write_durably(projection, MARKER, &text)
}

/// Reads the owning graph database identity recorded for `projection`, or
/// `Ok(None)` when no graph binding has been recorded yet.
pub fn read_graph_binding(projection: &Path) -> Result<Option<String>> {
    let Some(text) = read_bounded(projection, GRAPH_BINDING_MARKER)? else {
        return Ok(None);
    };
    parse_graph_binding(projection, &text).map(Some)
}

/// Reads the owning graph database identity through a captured
/// [`hawdb_storage::file_io::SourceDirectory`] handle without re-resolving
/// `projection` by pathname, or `Ok(None)` when absent.
pub fn read_graph_binding_in_directory(
    directory: &hawdb_storage::file_io::SourceDirectory,
    projection: &Path,
) -> Result<Option<String>> {
    let Some(text) = read_bounded_in_directory(directory, projection, GRAPH_BINDING_MARKER)? else {
        return Ok(None);
    };
    parse_graph_binding(projection, &text).map(Some)
}

fn parse_graph_binding(projection: &Path, text: &str) -> Result<String> {
    let bad = |problem| malformed(projection, GRAPH_BINDING_MARKER, problem);
    let mut lines = text.lines();
    if lines.next() != Some(GRAPH_BINDING_HEADER) {
        return Err(bad("has an unknown header"));
    }
    let owner = lines
        .next()
        .and_then(|line| line.strip_prefix("owner "))
        .filter(|value| !value.is_empty())
        .ok_or_else(|| bad("has no graph owner identity"))?;
    if lines.any(|line| !line.is_empty()) {
        return Err(bad("has unexpected trailing lines"));
    }
    Ok(owner.to_string())
}

/// Outcome of attempting to durably record `.search_projection.graph_binding`
/// when absent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GraphBindingRecordOutcome {
    /// This call durably created `.search_projection.graph_binding` for the
    /// requested owner.
    Recorded,
    /// `.search_projection.graph_binding` was already bound to the same owner.
    AlreadyBoundToSameOwner,
}

fn unrelated_graph_binding_error(
    projection: &Path,
    recorded: &str,
    expected_owner: &str,
) -> HawDBError {
    HawDBError::Execution(format!(
        "search projection {} is bound to graph database `{recorded}` and cannot be migrated or adopted using unrelated graph lease `{expected_owner}`",
        projection.display()
    ))
}

/// Requires that `projection` has a durable graph binding matching
/// `expected_owner`. Refuses both mismatched graph owners (unrelated lease A
/// targeting projection B) and unverified legacy external projections with no
/// recorded graph binding.
pub fn require_verified_graph_binding(projection: &Path, expected_owner: &str) -> Result<()> {
    verify_graph_binding(projection, expected_owner, read_graph_binding(projection)?)
}

/// Requires that the captured directory `directory` has a durable graph
/// binding matching `expected_owner`, pinning verification to the locked
/// directory inode rather than re-resolving `projection` by pathname (#2386).
pub fn require_verified_graph_binding_in_directory(
    directory: &hawdb_storage::file_io::SourceDirectory,
    projection: &Path,
    expected_owner: &str,
) -> Result<()> {
    verify_graph_binding(
        projection,
        expected_owner,
        read_graph_binding_in_directory(directory, projection)?,
    )
}

fn verify_graph_binding(
    projection: &Path,
    expected_owner: &str,
    recorded: Option<String>,
) -> Result<()> {
    match recorded {
        Some(recorded) if recorded == expected_owner => Ok(()),
        Some(recorded) => Err(unrelated_graph_binding_error(
            projection,
            &recorded,
            expected_owner,
        )),
        None => Err(HawDBError::Execution(format!(
            "search projection {} has no verified graph binding for `{expected_owner}`; rebuild the projection from its owning graph or run explicit host-authorized legacy adoption (`adopt_legacy_search_projection_binding`) before startup storage format migration",
            projection.display()
        ))),
    }
}

/// Durably binds `projection` to `owner` when no binding exists yet, using
/// atomic no-replace publication (`hard_link`) and verifying the winner.
///
/// Never overwrites an existing binding: returns
/// [`GraphBindingRecordOutcome::AlreadyBoundToSameOwner`] if already bound to
/// `owner`, and refuses with an error without modifying disk if bound to any
/// different owner.
pub fn record_graph_binding_if_absent(
    projection: &Path,
    owner: &str,
) -> Result<GraphBindingRecordOutcome> {
    // Ownership bindings are crash-critical metadata and must not wait for a
    // deferred projection checkpoint sync (#2720).
    record_graph_binding_with_sync(
        projection,
        owner,
        hawdb_storage::durability::sync_directory_now,
    )
}

fn record_graph_binding_with_sync(
    projection: &Path,
    owner: &str,
    sync_directory: impl FnOnce(&Path) -> std::io::Result<()>,
) -> Result<GraphBindingRecordOutcome> {
    if owner.is_empty() || owner.contains('\n') || owner.contains('\r') {
        return Err(HawDBError::Semantic(
            "search projection graph binding owner identity must be non-empty single-line text"
                .into(),
        ));
    }
    let outcome = match read_graph_binding(projection)? {
        Some(existing) if existing == owner => GraphBindingRecordOutcome::AlreadyBoundToSameOwner,
        Some(existing) => return Err(unrelated_graph_binding_error(projection, &existing, owner)),
        None => publish_graph_binding(projection, owner)?,
    };
    // A visible link can precede the winner's directory sync or survive a
    // failed sync. Every successful caller must complete its own barrier.
    sync_directory(projection)?;
    Ok(outcome)
}

fn publish_graph_binding(projection: &Path, owner: &str) -> Result<GraphBindingRecordOutcome> {
    let text = format!("{GRAPH_BINDING_HEADER}\nowner {owner}\n");
    let owned = create_exclusive_temp(projection, GRAPH_BINDING_MARKER, &text)?;
    let target = projection.join(GRAPH_BINDING_MARKER);
    let outcome = match hawdb_storage::file_io::hard_link(&owned.path, &target) {
        Ok(()) => GraphBindingRecordOutcome::Recorded,
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {
            GraphBindingRecordOutcome::AlreadyBoundToSameOwner
        }
        Err(error) => return Err(error.into()),
    };
    drop(owned);
    match read_graph_binding(projection)? {
        Some(winner) if winner == owner => Ok(outcome),
        Some(winner) => Err(unrelated_graph_binding_error(projection, &winner, owner)),
        None => Err(malformed(
            projection,
            GRAPH_BINDING_MARKER,
            match outcome {
                GraphBindingRecordOutcome::Recorded => "disappeared immediately after publication",
                GraphBindingRecordOutcome::AlreadyBoundToSameOwner => {
                    "absent after concurrent publication race"
                }
            },
        )),
    }
}

fn read_bounded(projection: &Path, name: &str) -> Result<Option<String>> {
    let file = match hawdb_storage::file_io::File::open(projection.join(name)) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    read_bounded_file(file, projection, name)
}

fn read_bounded_in_directory(
    directory: &hawdb_storage::file_io::SourceDirectory,
    projection: &Path,
    name: &str,
) -> Result<Option<String>> {
    let file = match directory.open_child(&directory.operation_context(), name) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    read_bounded_file(file, projection, name)
}

fn read_bounded_file(
    file: hawdb_storage::file_io::File,
    projection: &Path,
    name: &str,
) -> Result<Option<String>> {
    let mut text = String::new();
    file.take(MAX_MARKER_BYTES + 1).read_to_string(&mut text)?;
    if text.len() as u64 > MAX_MARKER_BYTES {
        return Err(malformed(projection, name, "exceeds its size bound"));
    }
    Ok(Some(text))
}

const MAX_TEMP_ATTEMPTS: usize = 64;

static TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);

#[cfg(test)]
thread_local! {
    static TEMP_SUBDIR_OVERRIDE: std::cell::RefCell<Option<String>> =
        const { std::cell::RefCell::new(None) };
    static TEMP_SEQUENCE_OVERRIDE: std::cell::Cell<Option<u64>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(crate) struct TempSubdirOverrideGuard;

#[cfg(test)]
impl TempSubdirOverrideGuard {
    pub(crate) fn set(subdir: String) -> Self {
        TEMP_SUBDIR_OVERRIDE.with(|cell| {
            *cell.borrow_mut() = Some(subdir);
        });
        Self
    }
}

#[cfg(test)]
impl Drop for TempSubdirOverrideGuard {
    fn drop(&mut self) {
        TEMP_SUBDIR_OVERRIDE.with(|cell| {
            *cell.borrow_mut() = None;
        });
    }
}

/// Owned temporary file created exclusively by this call. Only removes the path
/// on drop while still armed, never deleting pre-existing files on `AlreadyExists`.
struct OwnedTempFile {
    path: PathBuf,
    active: bool,
}

impl OwnedTempFile {
    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for OwnedTempFile {
    fn drop(&mut self) {
        if self.active {
            let _ = hawdb_storage::file_io::remove_file(&self.path);
        }
    }
}

fn next_temp_sequence() -> u64 {
    #[cfg(test)]
    if let Some(sequence) = TEMP_SEQUENCE_OVERRIDE.with(|cell| {
        cell.get().inspect(|current| {
            cell.set(Some(current.wrapping_add(1)));
        })
    }) {
        return sequence;
    }
    TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed)
}

fn temp_path(projection: &Path, name: &str, pid: u32, sequence: u64) -> PathBuf {
    #[cfg(test)]
    if let Some(parent) = TEMP_SUBDIR_OVERRIDE.with(|cell| cell.borrow().clone()) {
        return projection
            .join(parent)
            .join(format!("{name}.tmp.{pid}.{sequence}"));
    }
    projection.join(format!("{name}.tmp.{pid}.{sequence}"))
}

fn create_exclusive_temp(projection: &Path, name: &str, text: &str) -> Result<OwnedTempFile> {
    let pid = std::process::id();
    let mut last_exists: Option<std::io::Error> = None;
    for _ in 0..MAX_TEMP_ATTEMPTS {
        let sequence = next_temp_sequence();
        let temporary = temp_path(projection, name, pid, sequence);
        match hawdb_storage::file_io::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)
        {
            Ok(mut file) => {
                let owned = OwnedTempFile {
                    path: temporary,
                    active: true,
                };
                file.write_all(text.as_bytes())?;
                // Ownership/fence markers must be durable immediately even when
                // AtCheckpoint holds a live DeferredSyncScope (#2720).
                file.sync_all_forced()?;
                drop(file);
                return Ok(owned);
            }
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {
                // Never delete or truncate a pre-existing temporary not created
                // by this call; allocate a fresh sequence instead.
                last_exists = Some(error);
            }
            Err(error) => return Err(error.into()),
        }
    }
    Err(last_exists
        .unwrap_or_else(|| {
            std::io::Error::new(
                ErrorKind::AlreadyExists,
                format!("exhausted exclusive temporary names for marker {name}"),
            )
        })
        .into())
}

fn write_durably(projection: &Path, name: &str, text: &str) -> Result<()> {
    let target = projection.join(name);
    let mut owned = create_exclusive_temp(projection, name, text)?;
    hawdb_storage::durability::durable_replace_file_now(&owned.path, &target)?;
    owned.disarm();
    Ok(())
}

fn names(kinds: &BTreeSet<SearchProjectionKind>) -> Vec<String> {
    kinds.iter().map(|kind| kind.as_str().to_string()).collect()
}

fn malformed(projection: &Path, name: &str, problem: &str) -> HawDBError {
    HawDBError::SearchProjectionOwnershipMarkerCorrupt {
        projection: projection.to_path_buf(),
        marker: name.to_string(),
        message: problem.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    struct TempSequenceOverrideGuard;

    impl TempSequenceOverrideGuard {
        fn set(start: u64) -> Self {
            TEMP_SEQUENCE_OVERRIDE.with(|cell| cell.set(Some(start)));
            Self
        }
    }

    impl Drop for TempSequenceOverrideGuard {
        fn drop(&mut self) {
            TEMP_SEQUENCE_OVERRIDE.with(|cell| cell.set(None));
        }
    }

    fn directory(name: &str) -> std::path::PathBuf {
        let path = std::env::temp_dir().join(format!(
            "hawdb-projection-ownership-{name}-{}",
            hawdb_core::generate_uuidv7().unwrap()
        ));
        fs::create_dir(&path).unwrap();
        path
    }

    fn required_token(root: &Path) -> ExternallyOwnedRowsToken {
        require_rows_state(root).unwrap().required_token().unwrap()
    }

    #[test]
    fn records_once_and_refuses_a_different_set() {
        let root = directory("record");
        let owned = BTreeSet::from([SearchProjectionKind::Memory, SearchProjectionKind::Entity]);
        reconcile(&root, &BTreeSet::new(), true).unwrap();
        assert!(
            !root.join(MARKER).exists(),
            "an empty request writes nothing"
        );
        reconcile(&root, &owned, false).unwrap();
        assert!(!root.join(MARKER).exists(), "a reader open writes nothing");
        reconcile(&root, &owned, true).unwrap();
        assert_eq!(
            fs::read_to_string(root.join(MARKER)).unwrap(),
            format!("{HEADER}\nmemory\nentity\n")
        );
        // Nothing proves the host's rows are present yet.
        let first = required_token(&root);
        assert_eq!(first.epoch, 1);
        reconcile(&root, &owned, true).unwrap();
        for requested in [
            BTreeSet::new(),
            BTreeSet::from([SearchProjectionKind::Memory]),
        ] {
            let error = reconcile(&root, &requested, true).unwrap_err();
            assert_eq!(
                error,
                HawDBError::SearchProjectionOwnershipMismatch {
                    projection: root.clone(),
                    recorded: vec!["memory".into(), "entity".into()],
                    requested: names(&requested),
                }
            );
        }
        assert_eq!(read_recorded_kinds(&root).unwrap(), Some(owned.clone()));
        // A record removed out of band is restored and raises a newer epoch.
        fs::remove_file(root.join(MARKER)).unwrap();
        reconcile(&root, &owned, true).unwrap();
        assert_eq!(read_recorded_kinds(&root).unwrap(), Some(owned));
        let second = required_token(&root);
        assert_eq!(second.incarnation, first.incarnation);
        assert_eq!(second.epoch, 2);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn acknowledgement_clears_only_the_current_token() {
        let root = directory("acknowledge");
        assert_eq!(read_rows_state(&root).unwrap(), None);
        let first = raise_rows_required(&root).unwrap();
        let second = raise_rows_required(&root).unwrap();
        assert_eq!(second.incarnation, first.incarnation);
        assert_eq!(second.epoch, 2);
        assert!(
            !acknowledge_rows_restored(&root, first).unwrap(),
            "a stale token changes nothing"
        );
        assert_eq!(required_token(&root), second);
        assert!(acknowledge_rows_restored(&root, second).unwrap());
        assert_eq!(
            read_rows_state(&root).unwrap(),
            Some(ExternallyOwnedRowsState {
                token: second,
                required: false
            })
        );
        assert!(!acknowledge_rows_restored(&root, second).unwrap());
        let third = raise_rows_required(&root).unwrap();
        assert_eq!(third.incarnation, second.incarnation);
        assert_eq!(third.epoch, 3, "epochs never repeat in an incarnation");
        for text in [
            "epoch 1\nrequired\n",
            &format!("{ROWS_HEADER}\nincarnation x\nepoch 1\nrequired\n"),
            &format!(
                "{ROWS_HEADER}\nincarnation {}\nepoch x\nrequired\n",
                first.incarnation
            ),
            &format!(
                "{ROWS_HEADER}\nincarnation {}\nepoch 1\nmaybe\n",
                first.incarnation
            ),
        ] {
            fs::write(root.join(ROWS_MARKER), text).unwrap();
            assert!(matches!(
                read_rows_state(&root),
                Err(HawDBError::SearchProjectionOwnershipMarkerCorrupt { .. })
            ));
        }
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn missing_rows_state_fails_closed_and_reset_rejects_the_old_token() {
        let root = directory("missing-rows");
        let owned = BTreeSet::from([SearchProjectionKind::Memory]);
        reconcile(&root, &owned, true).unwrap();
        let old = required_token(&root);
        fs::remove_file(root.join(ROWS_MARKER)).unwrap();
        assert!(matches!(
            reconcile(&root, &owned, true),
            Err(HawDBError::SearchProjectionOwnershipMarkerCorrupt { ref marker, .. }) if marker == ROWS_MARKER
        ));

        let replacement = reset(&root, &owned).unwrap();
        assert_ne!(replacement.incarnation, old.incarnation);
        assert_eq!(replacement.epoch, 1);
        assert!(!acknowledge_rows_restored(&root, old).unwrap());
        assert_eq!(required_token(&root), replacement);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn reset_rewrites_unreadable_records_with_a_fresh_incarnation() {
        let root = directory("reset");
        let owned = BTreeSet::from([SearchProjectionKind::Memory]);
        let old = reset(&root, &owned).unwrap();
        assert!(acknowledge_rows_restored(&root, old).unwrap());
        fs::write(root.join(ROWS_MARKER), "garbage").unwrap();
        assert!(matches!(
            reconcile(&root, &owned, true),
            Err(HawDBError::SearchProjectionOwnershipMarkerCorrupt { ref marker, .. }) if marker == ROWS_MARKER
        ));
        let replacement = reset(&root, &owned).unwrap();
        assert_ne!(replacement.incarnation, old.incarnation);
        assert_eq!(replacement.epoch, 1);
        assert_eq!(read_recorded_kinds(&root).unwrap(), Some(owned.clone()));
        assert_eq!(required_token(&root), replacement);
        assert!(!acknowledge_rows_restored(&root, old).unwrap());
        let next = reset(&root, &owned).unwrap();
        assert_ne!(next.incarnation, replacement.incarnation);
        assert_eq!(next.epoch, 1);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn acknowledgement_identity_does_not_depend_on_incarnation_order() {
        let root = directory("non-monotonic-incarnation");
        let old = ExternallyOwnedRowsToken {
            incarnation: Uuid::from_u128(2),
            epoch: 1,
        };
        let replacement = ExternallyOwnedRowsToken {
            // A lower UUID models an identity created after clock rollback.
            incarnation: Uuid::from_u128(1),
            epoch: 1,
        };
        write_rows_state(
            &root,
            ExternallyOwnedRowsState {
                token: replacement,
                required: true,
            },
        )
        .unwrap();

        assert!(!acknowledge_rows_restored(&root, old).unwrap());
        assert_eq!(required_token(&root), replacement);
        assert!(acknowledge_rows_restored(&root, replacement).unwrap());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn observe_follows_the_record_written_after_open() {
        let root = directory("observe");
        let owned = BTreeSet::from([SearchProjectionKind::Memory]);
        // A reader open of an unrecorded projection is not opted in yet.
        reconcile(&root, &owned, false).unwrap();
        assert_eq!(observe(&root, &owned, false).unwrap(), None);
        assert!(matches!(
            observe(&root, &owned, true),
            Err(HawDBError::SearchProjectionOwnershipMarkerCorrupt { ref marker, .. }) if marker == MARKER
        ));
        // A writer records the set later; the reader sees its fence.
        reconcile(&root, &owned, true).unwrap();
        let state = observe(&root, &owned, false).unwrap().unwrap();
        assert_eq!(state.required_token(), Some(required_token(&root)));
        let other = BTreeSet::from([SearchProjectionKind::Entity]);
        assert!(matches!(
            observe(&root, &other, false),
            Err(HawDBError::SearchProjectionOwnershipMismatch { .. })
        ));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn refuses_a_malformed_record() {
        let root = directory("malformed");
        for text in [
            "memory\n",
            &format!("{HEADER}\nmemories\n"),
            &format!("{HEADER}\nmemory\nmemory\n"),
        ] {
            fs::write(root.join(MARKER), text).unwrap();
            assert!(matches!(
                reconcile(&root, &BTreeSet::new(), true),
                Err(HawDBError::SearchProjectionOwnershipMarkerCorrupt { .. })
            ));
        }
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn graph_binding_retry_requires_a_successful_directory_sync() {
        let root = directory("binding-sync-retry");
        let selector = root.join(crate::out_of_core::OUT_OF_CORE_MANIFEST_FILE);
        fs::write(&selector, b"original selector").unwrap();
        let owner = "branch:proj-a:main";
        for _ in 0..2 {
            let error = record_graph_binding_with_sync(&root, owner, |directory| {
                assert_eq!(directory, root);
                Err(std::io::Error::other("injected binding sync failure"))
            })
            .unwrap_err();
            assert!(error.to_string().contains("injected binding sync failure"));
            assert_eq!(read_graph_binding(&root).unwrap().as_deref(), Some(owner));
            assert_eq!(fs::read(&selector).unwrap(), b"original selector");
        }
        assert_eq!(
            record_graph_binding_if_absent(&root, owner).unwrap(),
            GraphBindingRecordOutcome::AlreadyBoundToSameOwner
        );
        assert_eq!(read_graph_binding(&root).unwrap().as_deref(), Some(owner));
        assert_eq!(fs::read(&selector).unwrap(), b"original selector");
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn concurrent_graph_binding_adoption_with_different_owners_elects_one_winner() {
        use std::sync::{Arc, Barrier};

        let root = Arc::new(directory("concurrent-graph-binding"));
        let owner_a = "branch:proj-a:main";
        let owner_b = "branch:proj-b:main";
        let threads_per_owner = 4usize;
        let barrier = Arc::new(Barrier::new(threads_per_owner * 2));

        let mut handles = Vec::with_capacity(threads_per_owner * 2);
        for idx in 0..(threads_per_owner * 2) {
            let root = Arc::clone(&root);
            let barrier = Arc::clone(&barrier);
            let owner = if idx % 2 == 0 { owner_a } else { owner_b };
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                (owner, record_graph_binding_if_absent(&root, owner))
            }));
        }

        let results: Vec<(&str, Result<GraphBindingRecordOutcome>)> = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect();

        let winner = read_graph_binding(&root)
            .unwrap()
            .expect("exactly one winner must publish .search_projection.graph_binding");
        assert!(
            winner == owner_a || winner == owner_b,
            "unexpected winner identity: {winner}"
        );

        let mut recorded_count = 0usize;
        let mut same_owner_count = 0usize;
        let mut refused_count = 0usize;
        for (owner, outcome) in results {
            if owner == winner {
                match outcome.expect("winning owner calls must succeed") {
                    GraphBindingRecordOutcome::Recorded => recorded_count += 1,
                    GraphBindingRecordOutcome::AlreadyBoundToSameOwner => same_owner_count += 1,
                }
            } else {
                let err = outcome.expect_err("losing owner calls must be refused");
                assert!(
                    err.to_string().contains("unrelated graph lease"),
                    "expected unrelated graph lease refusal for losing owner {owner}, got: {err:?}"
                );
                refused_count += 1;
            }
        }
        assert_eq!(recorded_count, 1, "exactly one call must win publication");
        assert_eq!(same_owner_count, threads_per_owner - 1);
        assert_eq!(refused_count, threads_per_owner);

        // No temporary files may remain behind after the concurrent race.
        let mut entries: Vec<String> = fs::read_dir(&*root)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        entries.sort();
        assert_eq!(entries, vec![GRAPH_BINDING_MARKER.to_string()]);
        fs::remove_dir_all(&*root).unwrap();
    }

    #[test]
    fn pre_existing_temp_sentinel_is_preserved_and_never_deleted_on_success_or_failure() {
        let root = directory("temp-sentinel");
        let pid = std::process::id();
        let sentinel_bytes = b"pre-existing-sentinel-owned-by-another-caller";

        // 1. A pre-existing sentinel at the first candidate temp name for
        //    both kinds-marker writes (`write_durably`) and graph-binding
        //    publication (`record_graph_binding_if_absent`) must never be
        //    truncated or deleted; the call advances to a fresh exclusive temp.
        {
            let _seq = TempSequenceOverrideGuard::set(100);
            let kinds_sentinel = root.join(format!("{MARKER}.tmp.{pid}.100"));
            fs::write(&kinds_sentinel, sentinel_bytes).unwrap();

            let owned = BTreeSet::from([SearchProjectionKind::Memory]);
            write_record(&root, &owned).unwrap();
            assert_eq!(read_recorded_kinds(&root).unwrap(), Some(owned));
            assert_eq!(
                fs::read(&kinds_sentinel).unwrap(),
                sentinel_bytes,
                "pre-existing sentinel for kinds marker must stay intact"
            );
        }

        {
            let _seq = TempSequenceOverrideGuard::set(200);
            let binding_sentinel = root.join(format!("{GRAPH_BINDING_MARKER}.tmp.{pid}.200"));
            fs::write(&binding_sentinel, sentinel_bytes).unwrap();

            assert_eq!(
                record_graph_binding_if_absent(&root, "branch:proj-a:main").unwrap(),
                GraphBindingRecordOutcome::Recorded
            );
            assert_eq!(
                read_graph_binding(&root).unwrap().as_deref(),
                Some("branch:proj-a:main")
            );
            assert_eq!(
                fs::read(&binding_sentinel).unwrap(),
                sentinel_bytes,
                "pre-existing sentinel for graph binding marker must stay intact"
            );
        }

        // 2. When every candidate temp path is occupied by pre-existing
        //    sentinels, the write fails with AlreadyExists and deletes NONE of
        //    the pre-existing sentinels.
        {
            let exhaust_root = directory("temp-sentinel-exhaust");
            let _seq = TempSequenceOverrideGuard::set(500);
            let mut sentinels = Vec::with_capacity(MAX_TEMP_ATTEMPTS);
            for offset in 0..MAX_TEMP_ATTEMPTS {
                let path = exhaust_root.join(format!("{MARKER}.tmp.{pid}.{}", 500 + offset as u64));
                fs::write(&path, sentinel_bytes).unwrap();
                sentinels.push(path);
            }
            let err = write_record(
                &exhaust_root,
                &BTreeSet::from([SearchProjectionKind::Memory]),
            )
            .unwrap_err();
            assert!(
                matches!(err, HawDBError::Storage(_))
                    && err.to_string().to_lowercase().contains("exists"),
                "expected AlreadyExists storage error when all candidate temp names are taken, got: {err:?}"
            );
            for sentinel in &sentinels {
                assert_eq!(
                    fs::read(sentinel).unwrap(),
                    sentinel_bytes,
                    "failed write must never remove pre-existing sentinel {}",
                    sentinel.display()
                );
            }
            fs::remove_dir_all(exhaust_root).unwrap();
        }

        // 3. When publication fails AFTER creating this call's own temporary
        //    (target blocked by a directory), ONLY this call's created
        //    temporary is removed while a pre-existing sentinel remains intact.
        {
            let fail_root = directory("temp-sentinel-publish-fail");
            let _seq = TempSequenceOverrideGuard::set(700);
            fs::create_dir(fail_root.join(MARKER)).unwrap();
            let sentinel = fail_root.join(format!("{MARKER}.tmp.{pid}.700"));
            fs::write(&sentinel, sentinel_bytes).unwrap();

            assert!(
                write_record(&fail_root, &BTreeSet::from([SearchProjectionKind::Memory])).is_err()
            );
            assert_eq!(
                fs::read(&sentinel).unwrap(),
                sentinel_bytes,
                "pre-existing sentinel must survive publish failure"
            );
            assert!(
                !fail_root.join(format!("{MARKER}.tmp.{pid}.701")).exists(),
                "owned temporary created by this failing call must be cleaned up"
            );
            fs::remove_dir_all(fail_root).unwrap();
        }

        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn ownership_and_binding_markers_bypass_deferred_sync_scope() {
        let root = directory("deferred-sync-bypass");
        let scope = hawdb_storage::durability::DeferredSyncScope::register(&root).unwrap();
        let owned = BTreeSet::from([SearchProjectionKind::Memory, SearchProjectionKind::Entity]);

        reconcile(&root, &owned, true).unwrap();
        assert_eq!(scope.pending(), (0, 0));
        assert_eq!(read_recorded_kinds(&root).unwrap(), Some(owned.clone()));
        let first = require_rows_state(&root).unwrap();
        assert!(first.required);

        let raised = raise_rows_required(&root).unwrap();
        assert_eq!(scope.pending(), (0, 0));
        assert_eq!(raised.epoch, first.token.epoch + 1);

        assert!(acknowledge_rows_restored(&root, raised).unwrap());
        assert_eq!(scope.pending(), (0, 0));
        assert!(!require_rows_state(&root).unwrap().required);

        let reset_token = reset(&root, &owned).unwrap();
        assert_eq!(scope.pending(), (0, 0));
        assert_eq!(
            require_rows_state(&root).unwrap().required_token(),
            Some(reset_token)
        );

        assert_eq!(
            record_graph_binding_if_absent(&root, "graph:owner-a").unwrap(),
            GraphBindingRecordOutcome::Recorded
        );
        assert_eq!(scope.pending(), (0, 0));
        assert_eq!(
            read_graph_binding(&root).unwrap().as_deref(),
            Some("graph:owner-a")
        );

        drop(scope);
        fs::remove_dir_all(root).unwrap();
    }
}
