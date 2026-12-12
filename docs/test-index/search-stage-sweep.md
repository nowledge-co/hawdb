# Stage directories of dead generation writers are swept at open, never those of live ones (#2361)

Owner: `out_of_core::stage_sweep::tests`; `consumer::tests::registered_open_sweeps_dead_writer_stages_and_keeps_live_ones`; `consumer::tests::registered_open_does_not_sweep_a_replaced_root` (hawdb-search)
Lane: `//crates/search:hawdb_search_tests` (existing search unit lane)
Replay: `cargo test --locked -p hawdb-search --lib stage_sweep`; `cargo test --locked -p hawdb-search --lib registered_open`

A crash leaves `.search-generation.<pid>.<seq>.stage` directories that nothing
removed. `recover_resident_aliases` (called under the publication lease at open)
(unregistered open) and `SearchIndex::open_under_lease` (registered native reopen, only while the path still designates the leased directory) now remove one only on positive evidence: owner pid gone, or reused by a process
that started after the stage was born; tree quiet for one hour; no active or
previous selector names it; real directory (symlinks never followed). Anything
ambiguous keeps the directory. Pure cases (decision table, `/proc` stat and
FILETIME parsing) run on every platform; the live-child and SIGKILL cases
spawn `sleep`/`sh`, stop them through their `Child` handle, and are `cfg(unix)`.
No slow paths; the cases take well under a second.
