# Power-loss cuts at checkpoint alias mounts and direct producer links (#2011, #1941)

Owner: `api::tests::power_loss::interrupted_admission_alias_mount_keeps_authoritative_schema_and_data`; `api::tests::power_loss::shared_inode_admission_needs_no_alias_mount_and_every_reopen_cut_recovers`; `api::tests::power_loss::object_reclamation::shared_checkpoint_publication_cuts_preserve_atomicity_and_child`
Lane: weekly branch power-loss qualification in `.github/workflows/ci.yml` (`remaining` shard of `scripts/branch-power-loss-shard.py`, `--all-features`); no new lane, timeout or feature
Replay: `cargo test --locked -p hawdb --features test-support --lib -- api::tests::power_loss::interrupted_admission_alias_mount_keeps_authoritative_schema_and_data api::tests::power_loss::shared_inode_admission_needs_no_alias_mount_and_every_reopen_cut_recovers api::tests::power_loss::object_reclamation::shared_checkpoint_publication_cuts_preserve_atomicity_and_child --exact --test-threads=1`

Two optimizations removed the IO these cases waited for. They did not remove a
recovery step, but the old cuts were never reached (#2011, #1941).

- Since #1928 a sealed checkpoint producer shares its inode with the
  published object, so reopening `main` binds the existing alias and makes no
  hardlink under `branches/<main>/data`. The alias-mount case now seeds its
  database with `hawdb_storage::immutable_object::set_sealed_inode_sharing_disabled`
  (test-support only, thread-local, reset by a guard). That is the copying
  fallback, and every pre-#1928 database has this layout. Reopen must again
  relink each producer, and the original Before/After hardlink cut and its
  assertions apply unchanged.
- The shared-inode case pins the new behavior. A reopen of a shared layout
  makes no hardlink under `data/`. A cut at every IO event of that reopen
  (each `IoEvent`, Before and After) keeps the committed epoch and the
  atomic schema/relational/graph transaction under the default, complete,
  reversed and isolated persistence plans, and on a second open. The sweep
  makes at most `SHARED_REOPEN_CUTS_PER_EVENT` (8) cuts per event and
  boundary. Reopen performs at most four events of any one kind today, so
  the cap bounds runtime only if admission grows more IO. A sweep that
  reaches no cut fails.
- Since #1961, Unix publishes a verified producer by linking it directly into
  `objects/checkpoint-artifact`, with no `.staging` link. The `stage` cut is
  therefore `#[cfg(not(unix))]`. On Unix the `direct` cut replaces it and
  cuts Before and After every direct producer link (bounded by
  `DIRECT_LINK_CUTS`, 16; the fixture publishes four). The baseline,
  atomicity, child-isolation and reopen assertions are the same as for the
  other cuts.

Reverting either new Unix cut to its old event (a `.staging` hardlink, or a
reopen without the copied layout) fails the case with "checkpoint publication
cut must be reached" or "actual checkpoint alias mount". The pinned shared
reopen fails if reopen relinks an alias.
