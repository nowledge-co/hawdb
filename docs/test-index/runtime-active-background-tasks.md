# Runtime governor lists active Background tasks

Owner: `runtime::active_background_tests` (hawdb-qos); `embedded_store::admission_wait_tests::handle_lists_active_background_tasks`
Lane: `//crates/qos:hawdb_qos_tests` (existing qos unit lane); `//:hawdb_unit_general_tests` (existing required native general lane)
Replay: `cargo test --locked -p hawdb-qos --lib active_background`; `cargo test --locked -p hawdb --lib handle_lists_active_background_tasks`

`RuntimeGovernor::active_background_tasks()` (and the
`EmbeddedStore`/`EmbeddedGraph`/`EmbeddedStoreHandle::active_background_tasks`
pass-throughs) returns, oldest first, each admitted Background-pool permit as
`ActiveBackgroundTask { label, kind, started_at, elapsed }`. The label comes
from `RuntimeWorkRequest::with_label` at HawDB's own Background admissions
(`automatic_checkpoint`, `search_compaction`, `search_delta`,
`search_catch_up`, `search_consumer`, `optimizer_statistics`,
`graph_analytics`, `embedded_typed_maintenance`, `storage_background`) and
defaults to the kind's name. Entries are recorded and removed under the
governor's existing state lock at admission and release; admission behaviour
is unchanged.

The qos cases assert that Foreground permits are not listed, labelled and
unlabelled holders are listed oldest first with a stable start and a
non-decreasing elapsed time, a released holder disappears, the admission and
completion counts balance, and a paused maintenance owner (no permit) is not
listed while its resume lists it again. The handle case lists a held
`search_delta` permit through `EmbeddedStoreHandle` and nothing after release.
