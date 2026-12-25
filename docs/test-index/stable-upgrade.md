# Stable database upgrade

Owner: `scripts/compatibility/check.sh` and `scripts/compatibility/upgrade.rs`
Lane: GitHub Actions `backward-compatibility.yml` on manual dispatch and before native/Bun, Node, PyPI publication and Android staging. Native release PRs also exercise the check.
Replay: `git fetch origin tag v0.56.0 && bash scripts/compatibility/check.sh`

The pinned v0.56.0 writer creates a SQL table, commits rows before and after
a checkpoint and exports a logical dump. The candidate reads both rows
from the native database and from a separate import, writes a third row to
each, checkpoints, reopens and checks ordered values. The same Rust consumer
must compile against both revisions with default features and locked dependencies.
Two sequential Cargo builds dominate cold runs. No network database is required.
The fixture does not exercise every model, extension, binding or crash mode.
When a future format requires migration, exercise its explicit upgrade procedure
here and retain the prior-version fixture and its data assertions.
