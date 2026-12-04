# Windows power-loss runtime and bounded checkpoint directories (#2171)

Owner: api::tests::power_loss::checkpoint_leftovers::repeated_checkpoints_keep_the_branch_directory_bounded
Lane: `//:hawdb_unit_general_tests` (existing root lane); Weekly Platform CI "Branch Power Loss" (every OS; Windows `remaining` shard)
Replay: `cargo test --locked -p hawdb --all-features --lib -- api::tests::power_loss::checkpoint_leftovers::repeated_checkpoints_keep_the_branch_directory_bounded --exact --nocapture`

Forty manual checkpoints rewrite the same graph and SQL rows (a spilled body
each round) and the test counts the files and bytes under the branch
directory after each one. After round 10 the file count may grow by at most
eight and the bytes may at most double; the failure lists the file kinds
(digits folded) that grew. It holds on Linux and Windows (62 files from
round 2 to 40 on both), so superseded checkpoint files are reclaimed on
Windows.

Crash images (`ImageEngine::materialize`) are written without a sync per
file: they are fixtures reopened in the same process, which never loses
power, and those syncs were about 43% of the fsyncs of a slow
`checkpoint_leftovers` case. The database under test keeps its own syncs.

The two `checkpoint_leftovers` cases that cut every `Rename` event are bounded
to 64 cuts on Windows (`WINDOWS_RENAME_CUTS`): the recorder models no Windows
namespace barrier, so renames stay pending and each later checkpoint observes
still-pending renames of earlier overflow extents; an unbounded sweep never
ends there (#2184). A Windows probe saw every distinct file kind within the
first 58 cuts. Every cut still reopens the image, checks the graph and SQL
rows and runs the next checkpoint, and the per-kind coverage assertion still
applies. Linux and macOS sweep every cut as before (~76).

When a recorder image refuses bytes it prints the file count, files with
unsynced changes, pending operations and the largest files, so a budget
failure shows what filled the image.

`shared_inode_admission_needs_no_alias_mount_and_every_reopen_cut_recovers`
skips only its no-relink assertion on Windows: reopen there relinks every
checkpoint alias because the same-file reuse check in `mount_alias` is
unix-only (#2186). Its reopen-cut recovery half runs on every platform. It had
never run on Windows before the shard split, because the old `remaining`
shard always timed out first.
