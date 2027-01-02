# Append checkpoint capture and verified reopen

Owner: `hawdb-storage` append_table::checkpoint and append_table::segment
Lane: storage library tests under the ordinary checked profile
Replay: `cargo test --locked -p hawdb-storage --lib append_table::`

Check nonoverlapping transaction ranges, mixed partitions, duplicate keys,
cancellation, admitted memory, primitive row byte equivalence and large-row
fallback. Verify directory reuse against both artifact and body digests,
including truncation and the bounded capture threshold. Reopen continues
to check the entire immutable binding on every new mount.

The host namespace boundary is also covered by
`cargo test --locked -p hawdb --test branch_project_open synced_namespace_anchor`.
Prepare an existing stable parent once with
`DatabaseConfig::default().with_synced_namespace_anchor(&parent)?` and reuse
the configuration across opens. Include preparation in cold-start timings.
The host must keep the ancestor chain unchanged. Default opens still sync the
whole chain. Directory flushes on Windows require writable handles and do
not by themselves qualify hardware power-loss safety.
