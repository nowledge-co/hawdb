// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::DiskAnnSearchReport;
use hawdb_core::RuntimeTaskContext;

pub(super) struct FilteredFeedback {
    initial_visits: usize,
    initial_scores: usize,
    eligible_count: usize,
    exact_work: usize,
}

fn remaining_work(
    report: &DiskAnnSearchReport,
    max_work: usize,
    task: Option<&RuntimeTaskContext>,
) -> usize {
    let used = report
        .visited_nodes
        .saturating_add(report.id_lookup_steps)
        .saturating_add(report.seed_steps);
    task.and_then(RuntimeTaskContext::remaining_work)
        .unwrap_or(usize::MAX)
        .min(max_work.saturating_sub(used))
}

impl FilteredFeedback {
    pub fn new(
        nodes: usize,
        eligible_count: usize,
        ordinal_ids: bool,
        report: &DiskAnnSearchReport,
    ) -> Self {
        Self {
            initial_visits: report.visited_nodes,
            initial_scores: report.distance_comparisons,
            eligible_count,
            // Missing IDs and repeated seeds only reduce this conservative bound.
            exact_work: super::exact::filtered_work(nodes, eligible_count, ordinal_ids),
        }
    }

    pub fn should_scan(
        &self,
        report: &DiskAnnSearchReport,
        max_work: usize,
        task: Option<&RuntimeTaskContext>,
    ) -> bool {
        let visits = report.visited_nodes.saturating_sub(self.initial_visits);
        let scores = report
            .distance_comparisons
            .saturating_sub(self.initial_scores);
        // Require actual poor traversal yield, not merely a selective predicate.
        // Avoid turning a short traversal into an arbitrarily large exact scan,
        // and require the estimate to fit both local and shared parent headroom.
        visits >= 32
            && scores.saturating_mul(8) <= visits
            && self.eligible_count <= visits.saturating_mul(4)
            && self.exact_work <= remaining_work(report, max_work, task)
    }

    /// Returns `false` when `should_scan` is provably unable to fire during an
    /// expansion visiting at most `max_degree` additional neighbors, allowing
    /// the caller to score admitted neighbors in 4-way SIMD batches with zero
    /// change to traversal decisions, scores, or exact-fallback boundaries.
    pub fn can_fire_within_degree(
        &self,
        report: &DiskAnnSearchReport,
        max_degree: usize,
        max_work: usize,
        task: Option<&RuntimeTaskContext>,
    ) -> bool {
        let visits_max = report
            .visited_nodes
            .saturating_sub(self.initial_visits)
            .saturating_add(max_degree);
        let scores = report
            .distance_comparisons
            .saturating_sub(self.initial_scores);
        visits_max >= 32
            && scores.saturating_mul(8) <= visits_max
            && self.eligible_count <= visits_max.saturating_mul(4)
            && self.exact_work <= remaining_work(report, max_work, task)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn triggered_feedback_and_report() -> (FilteredFeedback, DiskAnnSearchReport) {
        let initial = DiskAnnSearchReport::default();
        // `ordinal_ids = true` gives `exact_work = eligible_count * 2 = 64`.
        let feedback = FilteredFeedback::new(1_000, 32, true, &initial);
        assert_eq!(feedback.exact_work, 64);
        let report = DiskAnnSearchReport {
            visited_nodes: 32,
            distance_comparisons: 4, // 4 * 8 == 32
            ..DiskAnnSearchReport::default()
        };
        (feedback, report)
    }

    #[test]
    fn tighter_parent_budget_blocks_switch_and_unconstrained_parent_allows_it() {
        let (feedback, report) = triggered_feedback_and_report();
        // Without a task work limit, local headroom (1_000 - 32 = 968) allows switch.
        let unconstrained = RuntimeTaskContext::default();
        assert!(feedback.should_scan(&report, 1_000, None));
        assert!(feedback.should_scan(&report, 1_000, Some(&unconstrained)));
        assert!(feedback.can_fire_within_degree(&report, 8, 1_000, Some(&unconstrained)));

        // Exact boundary on parent remaining work.
        let exact_parent = RuntimeTaskContext::default().with_work_limit(64);
        assert!(feedback.should_scan(&report, 1_000, Some(&exact_parent)));
        assert!(feedback.can_fire_within_degree(&report, 8, 1_000, Some(&exact_parent)));

        // Tighter parent blocks switch even though local `max_work` fits easily.
        let tighter_parent = RuntimeTaskContext::default().with_work_limit(63);
        assert!(!feedback.should_scan(&report, 1_000, Some(&tighter_parent)));
        assert!(!feedback.can_fire_within_degree(&report, 8, 1_000, Some(&tighter_parent)));

        // Local limit still binds when parent is looser.
        let looser_parent = RuntimeTaskContext::default().with_work_limit(500);
        assert!(!feedback.should_scan(&report, 95, Some(&looser_parent)));
        assert!(feedback.should_scan(&report, 96, Some(&looser_parent)));
    }

    #[test]
    fn nested_and_intersected_shared_budgets_use_tightest_ancestor_headroom() {
        let (feedback, report) = triggered_feedback_and_report();

        // Nested child with looser limit still respects tighter ancestor.
        let outer = RuntimeTaskContext::default().with_work_limit(63);
        let inner = outer.child().with_work_limit(500);
        assert!(!feedback.should_scan(&report, 1_000, Some(&inner)));
        assert!(!feedback.can_fire_within_degree(&report, 8, 1_000, Some(&inner)));

        // Intersected (`constrained_by`) dual-parent budget checks both parents.
        let left = RuntimeTaskContext::default().with_work_limit(100);
        let right = RuntimeTaskContext::default().with_work_limit(64);
        let joined = left.constrained_by(&right).unwrap();
        assert!(feedback.should_scan(&report, 1_000, Some(&joined)));
        assert!(feedback.can_fire_within_degree(&report, 8, 1_000, Some(&joined)));

        // Charging one unit on either shared parent drops headroom below exact_work.
        right.charge_work(1).unwrap();
        assert_eq!(joined.remaining_work(), Some(63));
        assert!(!feedback.should_scan(&report, 1_000, Some(&joined)));
        assert!(!feedback.can_fire_within_degree(&report, 8, 1_000, Some(&joined)));
    }

    #[test]
    fn concurrent_parent_consumption_lowers_headroom_and_preserves_charges() {
        let (feedback, report) = triggered_feedback_and_report();
        let parent = RuntimeTaskContext::default().with_work_limit(80);
        let child = parent.child().with_work_limit(1_000);
        let sibling = parent.child();
        assert!(feedback.should_scan(&report, 1_000, Some(&child)));

        // Sibling concurrently consumes 17 units from the shared parent.
        let worker = std::thread::spawn(move || {
            sibling.charge_work(17).unwrap();
        });
        worker.join().unwrap();

        assert_eq!(parent.work_units(), 17);
        assert_eq!(child.remaining_work(), Some(63));
        assert!(!feedback.should_scan(&report, 1_000, Some(&child)));
        assert!(!feedback.can_fire_within_degree(&report, 8, 1_000, Some(&child)));
        // Shared parent work charge stays intact and is not reset by refusal to switch.
        assert_eq!(parent.work_units(), 17);
    }
}
