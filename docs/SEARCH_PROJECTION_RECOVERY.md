# Search projection open-time verification and fallback

Phase A of search-projection integrity. No on-disk format change and no change
to any fsync.

## Behaviour

`hawdb_search::projection_recovery::recover_out_of_core_projection(root, options)`
runs before a host opens the projection, under the root's publication lease:

1. Every artifact of the active selector's closure is checked for existence
   and exact length. Control files (descriptor, layout, lexical manifest,
   mutation runs) are always hashed against the selector's sha256. Payload
   files (segment, metadata, vector, lexical, RaBitQ) are hashed when their
   total size is within `verify_budget_bytes` (default 256 MiB) or
   `force_full_verify` is set. Above the budget they are length-checked only;
   their per-block, per-range and per-row checksums still run on every read.
2. A damaged active generation falls back to the previous complete
   generation, `search_projection.out_of_core.manifest.prev.hawdb`, which must
   verify the same way. The previous selector is reinstated with a durable
   replace; the damaged selector is kept as `<selector>.corrupt.<ms>`; closure
   files newer than the restored generation are renamed to the ordinary
   `.corrupt.<ms>` quarantine name so a later publication cannot collide with
   them, and cleanup deletes them once a verified closure is active.
3. If the projection records externally owned kinds, whose documents the
   graph change log cannot replay, the rows-required fence is raised so the
   host re-pushes them.
4. If the previous selector is absent, damaged or its closure was reclaimed,
   the result is `Unrecoverable` and nothing is changed. The host rebuilds
   from the graph (`rebuild_out_of_core_search_projection`).

After a fallback the projection is simply older than the graph: the host's
ordinary change-log catch-up replays the commits after its epoch, including
deletes.

A selector written by a newer HawDB is a typed refusal
(`UnsupportedStorageFormat`), never damage; nothing is changed.

## Previous selector

A publication whose closure differs from the active one hard-links the
selector it replaces to the previous-selector name before the new selector is
renamed into place. The link entry is made durable by the directory sync the
selector replace already performs. A metadata-only epoch advance reuses the
closure and leaves the previous selector alone. Generation cleanup retains the
previous selector's closure.

The closure that is verified (and later retained by cleanup) is computed from
the files the selector itself lists, per segment (`descriptor_file`,
`layout_file`, `lexical_manifest_file`, `payload_file`, `metadata_payload_file`,
`vector_payload_file`, the RaBitQ artifact when listed) and per mutation run,
never from name patterns, so a later layout change that renames or adds listed
files changes the closure with the selector. (The lexical artifact name is
derived from the segment's recorded lexical generation, as every reader does.)

The `.prev` selector is read with the same reader-version gate as the active
one (`min_reader_version`, checked before the body is decoded). A `.prev` that
needs a newer reader is explicitly rejected with `UnsupportedStorageFormat`: it
is never read as data, never treated as damage, nothing is rewritten and no
fallback happens. Test: `a_previous_selector_from_a_newer_writer_is_rejected_not_read_as_data`.

## Runtime read failures

A block, row, range or lexical-block checksum failure (or structural check)
while a derived artifact is read is the typed `HawDBError::SearchProjectionIntegrity
{ detail, artifact }` (code `search_projection_integrity`, `is_retryable() ==
false`, does not poison the handle). `artifact` names the damaged artifact
(`kind`, and `path` when known; either may be empty). The host marks the
generation bad and falls back or rebuilds. Open-time length/checksum refusals
are unchanged.

## Clean-shutdown marker

`mark_clean_shutdown` / `take_clean_shutdown_marker` write and read-and-clear
`search_projection.clean_shutdown.hawdb`. A host treats an absent marker as an
unclean shutdown and sets `force_full_verify`. The marker's absence never
prevents opening.

## Stage directories

`.search-generation.<pid>.<seq>.stage` directories of a dead writer process
are removed at open (Linux, via `/proc`) when no selector names them.
