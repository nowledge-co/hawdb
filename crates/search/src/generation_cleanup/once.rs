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

//! One writer needs cleanup counts, not an immediately discarded retry queue.

use super::{CleanupCandidate, SearchProjectionCleanupOptions, SearchProjectionGenerations};
use crate::build_control::checkpoint;
use crate::build_memory::{directory, BuildMemory};
use crate::Result;
use hawdb_core::RuntimeTaskContext;
use hawdb_executor::QueryMemoryLease;
#[cfg(test)]
use hawdb_storage::file_io as fs;
use std::io;
use std::path::Path;

pub(crate) struct PreparedCleanup {
    // Reserve before publication; the complete synchronous pass uses no fresh
    // admission even if another owner fills the root after the commit fence.
    memory: Option<QueryMemoryLease>,
    verification_memory: BuildMemory,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct CleanupResult {
    pub(crate) deleted_files: usize,
    pub(crate) pending_files: usize,
    pub(crate) retry_required: bool,
    /// The active closure could not be proven intact; nothing was deleted.
    pub(crate) closure_unverified: bool,
}

pub(crate) struct PublicationCleanupContext<'a, 'admission> {
    pub root: &'a Path,
    pub options: SearchProjectionCleanupOptions,
    pub task: &'a RuntimeTaskContext,
    pub publication: &'a crate::out_of_core::SearchProjectionPublishLease,
    pub analyzer: &'a crate::SearchAnalyzerLexicon,
    pub admission: Option<&'a crate::build_memory::read::ReadAdmission<'admission>>,
    pub keep_previous: bool,
}

struct PolicyWindowContext<'a> {
    root: &'a Path,
    generations: SearchProjectionGenerations,
    options: SearchProjectionCleanupOptions,
    task: &'a RuntimeTaskContext,
    source: Option<super::source::CleanupSource<'a>>,
    keep_previous: bool,
}

impl PreparedCleanup {
    pub(crate) fn prepare(
        root: &Path,
        memory: &BuildMemory,
        task: &RuntimeTaskContext,
    ) -> Result<Self> {
        let _descriptor_operation =
            hawdb_storage::file_descriptors::FileOpenContext::for_path(root)?
                .internal_operation()?;
        checkpoint(task)?;
        #[cfg(test)]
        evidence::run(evidence::Point::BeforeAdmission, memory);
        let bytes = directory::scan_bytes(root)?;
        // Cleanup is optional. A denied pass is observable as a scan requiring
        // retry; it must not convert an otherwise successful commit into failure.
        Ok(Self {
            memory: memory.spool.reserve(bytes).ok(),
            verification_memory: memory.clone(),
        })
    }

    /// Fast-path for synchronous post-publication cleanup immediately after a
    /// verified commit under `publication`. Scans the captured directory once
    /// against `published` to check whether any candidate file is actually
    /// obsolete before paying for full closure re-verification. If any obsolete
    /// file (or uncertain standalone vector artifact) exists, delegates to
    /// complete `VerifiedRetention::verify`.
    /// (`[`[`Self::run_under_publication_with_previous_retention`]`]`)
    pub(crate) fn run_under_publication_after_publish(
        self,
        context: PublicationCleanupContext<'_, '_>,
        published: &crate::out_of_core::PublishedCleanupHint,
    ) -> CleanupResult {
        let PublicationCleanupContext {
            root,
            task,
            publication,
            keep_previous,
            ..
        } = context;
        let descriptor_operation = hawdb_storage::file_descriptors::FileOpenContext::for_path(root)
            .and_then(|context| context.internal_operation());
        let Ok(_descriptor_operation) = descriptor_operation else {
            return CleanupResult {
                retry_required: true,
                ..Default::default()
            };
        };
        if self.memory.is_none() || task.checkpoint().is_err() {
            return CleanupResult {
                retry_required: true,
                ..Default::default()
            };
        }
        let rabitq = published.generations.rabitq_generations.last().copied();
        // The previous selector's closure stays reachable for open-time fallback.
        let mut retained = crate::out_of_core::PublishedArtifactGenerations {
            active_generation: published.generations.active_generation,
            lexical_generations: published.generations.lexical_generations.clone(),
            out_of_core_generations: published.generations.out_of_core_generations.clone(),
            mutation_run_generations: published.generations.mutation_run_generations.clone(),
            rabitq_generations: published.generations.rabitq_generations.clone(),
        };
        crate::out_of_core::recovery::merge_previous_closure(root, &mut retained);
        let generations = SearchProjectionGenerations {
            lexical: published.generations.lexical_generations.last().copied(),
            out_of_core: Some(published.generations.active_generation),
            retained_lexical: retained.lexical_generations,
            retained_out_of_core: retained.out_of_core_generations,
            retained_mutation_runs: retained.mutation_run_generations,
            rabitq,
            retained_rabitq: retained.rabitq_generations,
            rabitq_remove_all: published.resident_snapshot_absent,
            out_of_core_discovery_failed: false,
            rabitq_discovery_failed: !published.resident_snapshot_absent
                && (!published.has_resident_snapshot || rabitq.is_none()),
            unnumbered_resident_aliases_obsolete: false,
            reclaim_unreferenced_previous: false,
        };
        let check_aliases = published.resident_snapshot_absent && !publication.has_readers();
        let mut needs_full_cleanup = false;
        let scan = publication.with_captured_directory(|directory| {
            directory
                .visit_children(&directory.operation_context(), usize::MAX, |name| {
                    if needs_full_cleanup {
                        return Ok(());
                    }
                    if task.checkpoint().is_err() {
                        return Err(io::Error::new(
                            io::ErrorKind::Interrupted,
                            "cleanup cancelled",
                        ));
                    }
                    let Some(candidate) = CleanupCandidate::parse(name) else {
                        if check_aliases
                            && crate::out_of_core::is_resident_compatibility_alias(name)
                        {
                            needs_full_cleanup = true;
                        }
                        return Ok(());
                    };
                    if candidate.is_obsolete_with_previous_retention(&generations, keep_previous)
                        || (generations.rabitq_discovery_failed
                            && candidate.kind == super::CleanupArtifactKind::RaBitQ)
                    {
                        needs_full_cleanup = true;
                    }
                    Ok(())
                })
                .map_err(crate::HawDBError::from)
        });
        if scan.is_err() || task.checkpoint().is_err() {
            return CleanupResult {
                retry_required: true,
                ..Default::default()
            };
        }
        if !needs_full_cleanup {
            return CleanupResult::default();
        }
        drop(_descriptor_operation);
        self.run_under_publication_with_previous_retention(context)
    }

    /// Post-publication cleanup outside the publish lease (#2379): checks
    /// obsolescence and runs any uncached closure verification off-lease, then
    /// briefly takes the cleanup lease only to re-read the active/previous/synced
    /// closures and unlink obsolete files while respecting live reader pins.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn run_off_lease_after_publish(
        self,
        root: &Path,
        options: SearchProjectionCleanupOptions,
        task: &RuntimeTaskContext,
        analyzer: &crate::SearchAnalyzerLexicon,
        published: &crate::out_of_core::PublishedCleanupHint,
        keep_previous: bool,
    ) -> CleanupResult {
        let descriptor_operation = hawdb_storage::file_descriptors::FileOpenContext::for_path(root)
            .and_then(|context| context.internal_operation());
        let Ok(_descriptor_operation) = descriptor_operation else {
            return CleanupResult {
                retry_required: true,
                ..Default::default()
            };
        };
        if self.memory.is_none() || task.checkpoint().is_err() {
            return CleanupResult {
                retry_required: true,
                ..Default::default()
            };
        }
        let rabitq = published.generations.rabitq_generations.last().copied();
        let mut retained = crate::out_of_core::PublishedArtifactGenerations {
            active_generation: published.generations.active_generation,
            lexical_generations: published.generations.lexical_generations.clone(),
            out_of_core_generations: published.generations.out_of_core_generations.clone(),
            mutation_run_generations: published.generations.mutation_run_generations.clone(),
            rabitq_generations: published.generations.rabitq_generations.clone(),
        };
        crate::out_of_core::recovery::merge_previous_closure(root, &mut retained);
        let generations = SearchProjectionGenerations {
            lexical: published.generations.lexical_generations.last().copied(),
            out_of_core: Some(published.generations.active_generation),
            retained_lexical: retained.lexical_generations,
            retained_out_of_core: retained.out_of_core_generations,
            retained_mutation_runs: retained.mutation_run_generations,
            rabitq,
            retained_rabitq: retained.rabitq_generations,
            rabitq_remove_all: published.resident_snapshot_absent,
            out_of_core_discovery_failed: false,
            rabitq_discovery_failed: !published.resident_snapshot_absent
                && (!published.has_resident_snapshot || rabitq.is_none()),
            unnumbered_resident_aliases_obsolete: false,
            reclaim_unreferenced_previous: false,
        };
        let mut needs_full_cleanup = false;
        let scan_entries = hawdb_storage::file_io::read_dir(root);
        let Ok(entries) = scan_entries else {
            return CleanupResult {
                retry_required: true,
                ..Default::default()
            };
        };
        for entry in entries {
            if task.checkpoint().is_err() {
                return CleanupResult {
                    retry_required: true,
                    ..Default::default()
                };
            }
            let Ok(entry) = entry else {
                return CleanupResult {
                    retry_required: true,
                    ..Default::default()
                };
            };
            let file_name = entry.file_name();
            let Some(name) = file_name.to_str() else {
                continue;
            };
            let Some(candidate) = CleanupCandidate::parse(name) else {
                if published.resident_snapshot_absent
                    && crate::out_of_core::is_resident_compatibility_alias(name)
                {
                    needs_full_cleanup = true;
                    break;
                }
                continue;
            };
            if candidate.is_obsolete_with_previous_retention(&generations, keep_previous)
                || (generations.rabitq_discovery_failed
                    && candidate.kind == super::CleanupArtifactKind::RaBitQ)
            {
                needs_full_cleanup = true;
                break;
            }
        }
        if !needs_full_cleanup {
            return CleanupResult::default();
        }
        drop(_descriptor_operation);

        let Ok(true) = crate::out_of_core::recovery::verify_current_closure_for_cleanup(root, task)
        else {
            return CleanupResult {
                retry_required: true,
                closure_unverified: true,
                ..Default::default()
            };
        };
        let Ok(publication) =
            crate::out_of_core::SearchProjectionPublishLease::acquire_for_cleanup_with_context(
                root,
                &self.verification_memory,
                task,
            )
        else {
            return CleanupResult {
                retry_required: true,
                ..Default::default()
            };
        };
        let memory = self.verification_memory.clone();
        let active_permit = memory.current_host_admission();
        let governed =
            active_permit
                .as_deref()
                .map(|permit| crate::build_memory::read::ReadAdmission {
                    memory: &memory,
                    task,
                    permit: crate::build_memory::read::ReadPermit::Governed(permit),
                });
        self.run_under_publication_with_previous_retention(PublicationCleanupContext {
            root,
            options,
            task,
            publication: &publication,
            analyzer,
            admission: governed.as_ref(),
            keep_previous,
        })
    }

    #[cfg(test)]
    pub(crate) fn run_under_publication(
        self,
        root: &Path,
        options: SearchProjectionCleanupOptions,
        task: &RuntimeTaskContext,
        publication: &crate::out_of_core::SearchProjectionPublishLease,
        analyzer: &crate::SearchAnalyzerLexicon,
        admission: Option<&crate::build_memory::read::ReadAdmission<'_>>,
    ) -> CleanupResult {
        self.run_under_publication_with_previous_retention(PublicationCleanupContext {
            root,
            options,
            task,
            publication,
            analyzer,
            admission,
            keep_previous: true,
        })
    }

    pub(crate) fn run_under_publication_with_previous_retention(
        self,
        context: PublicationCleanupContext<'_, '_>,
    ) -> CleanupResult {
        let PublicationCleanupContext {
            root,
            options,
            task,
            publication,
            analyzer,
            admission,
            keep_previous,
        } = context;
        let descriptor_operation = hawdb_storage::file_descriptors::FileOpenContext::for_path(root)
            .and_then(|context| context.internal_operation());
        let Ok(_descriptor_operation) = descriptor_operation else {
            return CleanupResult {
                retry_required: true,
                ..Default::default()
            };
        };
        let memory = self.verification_memory.clone();
        let active_permit = memory.current_host_admission();
        let governed =
            active_permit
                .as_deref()
                .map(|permit| crate::build_memory::read::ReadAdmission {
                    memory: &memory,
                    task,
                    permit: crate::build_memory::read::ReadPermit::Governed(permit),
                });
        let synchronous = (!task.has_resource_controllers() && task.memory_reservation().is_some())
            .then_some(crate::build_memory::read::ReadAdmission {
                memory: &memory,
                task,
                permit: crate::build_memory::read::ReadPermit::Synchronous(publication),
            });
        let admission = admission.or(governed.as_ref()).or(synchronous.as_ref());
        super::source::VerifiedRetention::verify(
            root,
            publication,
            analyzer,
            options,
            task,
            admission,
        )
        .and_then(|verified| {
            verified.with_source(|source, generations| {
                let effective_keep_previous =
                    keep_previous && !generations.reclaim_unreferenced_previous;
                self.run_with_policy_window(
                    PolicyWindowContext {
                        root,
                        generations,
                        options,
                        task,
                        source: Some(source),
                        keep_previous: effective_keep_previous,
                    },
                    |name| source.remove(name),
                )
            })
        })
        .unwrap_or(CleanupResult {
            retry_required: true,
            closure_unverified: true,
            ..Default::default()
        })
    }

    #[cfg(test)]
    pub(crate) fn run_with_bound_test_generations(
        self,
        root: &Path,
        generations: SearchProjectionGenerations,
        options: SearchProjectionCleanupOptions,
        task: &RuntimeTaskContext,
        publication: &crate::out_of_core::SearchProjectionPublishLease,
    ) -> CleanupResult {
        publication
            .with_cleanup_source(root, |source| {
                self.run_with_policy(root, generations, options, task, Some(source), |name| {
                    source.remove(name)
                })
            })
            .unwrap_or(CleanupResult {
                retry_required: true,
                ..Default::default()
            })
    }

    #[cfg(test)]
    pub(crate) fn run(
        self,
        root: &Path,
        generations: SearchProjectionGenerations,
        options: SearchProjectionCleanupOptions,
        task: &RuntimeTaskContext,
    ) -> CleanupResult {
        self.run_with_remover(root, generations, options, task, |path| {
            fs::remove_file(path)
        })
    }

    #[cfg(test)]
    fn run_with_remover(
        self,
        root: &Path,
        generations: SearchProjectionGenerations,
        options: SearchProjectionCleanupOptions,
        task: &RuntimeTaskContext,
        mut remove: impl FnMut(&Path) -> io::Result<()>,
    ) -> CleanupResult {
        self.run_with_policy(root, generations, options, task, None, |name| {
            remove(&root.join(name))
        })
    }

    #[cfg(test)]
    fn run_with_policy(
        self,
        root: &Path,
        generations: SearchProjectionGenerations,
        options: SearchProjectionCleanupOptions,
        task: &RuntimeTaskContext,
        source: Option<super::source::CleanupSource<'_>>,
        remove: impl FnMut(&str) -> io::Result<()>,
    ) -> CleanupResult {
        self.run_with_policy_window(
            PolicyWindowContext {
                root,
                generations,
                options,
                task,
                source,
                keep_previous: true,
            },
            remove,
        )
    }

    fn run_with_policy_window(
        self,
        context: PolicyWindowContext<'_>,
        mut remove: impl FnMut(&str) -> io::Result<()>,
    ) -> CleanupResult {
        let PolicyWindowContext {
            root,
            generations,
            options,
            task,
            source,
            keep_previous,
        } = context;
        let descriptor_operation = hawdb_storage::file_descriptors::FileOpenContext::for_path(root)
            .and_then(|context| context.internal_operation());
        let Ok(_descriptor_operation) = descriptor_operation else {
            return CleanupResult {
                retry_required: true,
                ..Default::default()
            };
        };
        let mut result = CleanupResult {
            retry_required: generations.out_of_core_discovery_failed,
            ..Default::default()
        };
        if self.memory.is_none() || task.checkpoint().is_err() {
            result.retry_required = true;
            return result;
        }
        let mut attempts = 0;
        let scan = super::source::visit_names(root, source, &mut |name| {
            if task.checkpoint().is_err() {
                return Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "cleanup cancelled",
                ));
            }
            let Some(candidate) = CleanupCandidate::parse(name) else {
                if super::is_obsolete_unnumbered_alias(name, &generations) {
                    if attempts == options.max_delete_attempts.get() {
                        result.defer(options);
                        return Ok(());
                    }
                    let removal = match source {
                        Some(source) => match source.try_remove_unnumbered_alias(|| remove(name)) {
                            Some(outcome) => outcome,
                            None => {
                                result.defer(options);
                                return Ok(());
                            }
                        },
                        None => remove(name),
                    };
                    attempts += 1;
                    match removal {
                        Ok(()) => result.deleted_files = result.deleted_files.saturating_add(1),
                        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                        Err(_) => result.defer(options),
                    }
                }
                return Ok(());
            };
            if generations.rabitq_discovery_failed
                && candidate.kind == super::CleanupArtifactKind::RaBitQ
            {
                result.retry_required = true;
            }
            if !candidate.is_obsolete_with_previous_retention(&generations, keep_previous) {
                return Ok(());
            }
            if attempts == options.max_delete_attempts.get() {
                result.defer(options);
                return Ok(());
            }
            let removal = match source {
                Some(source) => match source.try_remove_if_unprotected(&candidate, || remove(name))
                {
                    Some(outcome) => outcome,
                    None => {
                        result.defer(options);
                        return Ok(());
                    }
                },
                None => remove(name),
            };
            attempts += 1;
            match removal {
                Ok(()) => result.deleted_files = result.deleted_files.saturating_add(1),
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(_) => result.defer(options),
            }
            Ok(())
        });
        if scan.is_err() {
            result.retry_required = true;
        }
        // A cancellation arriving during the last successful unlink still
        // reports a retry, without undoing its completed deletion count.
        if task.checkpoint().is_err() {
            result.retry_required = true;
        }
        result
    }
}

impl CleanupResult {
    fn defer(&mut self, options: SearchProjectionCleanupOptions) {
        self.pending_files = self
            .pending_files
            .saturating_add(1)
            .min(options.max_pending_files.get());
        self.retry_required = true;
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) mod evidence {
    use crate::build_memory::BuildMemory;
    use std::cell::RefCell;
    type Callback = Box<dyn FnOnce(&BuildMemory)>;
    #[derive(Clone, Copy)]
    pub(crate) enum Point {
        BeforeAdmission,
        AfterCommit,
        AfterInitialPartition,
    }
    thread_local! { static CALLBACKS: RefCell<[Option<Callback>; 3]> = RefCell::new([None, None, None]); }
    pub(crate) struct Guard {
        point: Point,
        previous: Option<Callback>,
    }
    impl Drop for Guard {
        fn drop(&mut self) {
            CALLBACKS.with(|slots| slots.borrow_mut()[self.point as usize] = self.previous.take());
        }
    }
    pub(crate) fn at(point: Point, callback: impl FnOnce(&BuildMemory) + 'static) -> Guard {
        let previous =
            CALLBACKS.with(|slots| slots.borrow_mut()[point as usize].replace(Box::new(callback)));
        Guard { point, previous }
    }
    pub(crate) fn run(point: Point, memory: &BuildMemory) {
        let callback = CALLBACKS.with(|slots| slots.borrow_mut()[point as usize].take());
        if let Some(callback) = callback {
            callback(memory);
        }
    }
}
