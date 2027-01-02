# A begin or autocommit write fenced at checkpoint capacity honours its caller's admission wait (#2177)

Owner: `api::automatic_checkpoint::tests::headroom::begin_wait`
Lane: `//:hawdb_unit_checkpoint_headroom_controls_tests` (existing exclusive headroom controls lane, default features)
Replay: `cargo test --locked -p hawdb --features test-support --lib automatic_checkpoint::tests::headroom::begin_wait`

Since #2172 a writer fenced at the automatic checkpoint's capacity barrier
waits while the drain makes progress, up to `CAPACITY_WAIT_TOTAL_LIMIT`
(30 s). A commit under a task already ended that wait at the task's wait
deadline, but beginning a transaction (and autocommit writes) took the
publication barrier with no task, so only the 30 s bound applied even to a
caller with a 3 s admission wait.

Every case holds the capacity fence on a real durable database (owner
suspended, phase `Preparing`, debt at the capacity boundary) under a frozen
policy clock, so no engine limit expires by itself; in deadline tests a helper thread reports
drain progress every 50 ms, each renewing the capacity wait.

- `first_embedded_sql_read_after_reopen_avoids_writer_capacity` holds the
  fence without progress and sets the test wait limit to zero. A direct
  embedded SELECT sees the latest committed row before and after a refused
  transaction begin. Only the begin increments the fence wait counter.
- `begin_fenced_at_checkpoint_capacity_returns_busy_at_the_admission_wait`:
  `begin_transaction_with_context` and
  `begin_transaction_with_isolation_and_context` under
  `with_admission_wait(3 s)` (bound to a governor permit) return the
  retryable `BranchBusy { resource: "automatic checkpoint capacity", waited:
  Some(_) }` no earlier than the task's wait deadline and within 5 s of slack,
  with renewals counted. Afterwards no transaction pins a snapshot, a read
  runs while the fence is still up, the owner records no headroom demand and
  only the test's suspension, and the governor holds exactly the task's
  permit, then nothing once it is dropped. After a real checkpoint a new
  begin commits. Reverting either begin to the task-less barrier waits past
  the 20 s stuck bound and fails.
- `commit_fenced_at_checkpoint_capacity_returns_busy_at_the_admission_wait`
  pins the same for a `DatabaseTransaction::commit` begun before the fence:
  busy at the deadline, nothing applied, a later write succeeds. Reverting
  `commit_with_live_headroom` to `FrontendWait::new(None)` fails it.
- `begin_without_a_task_is_bounded_by_the_total_capacity_wait`: a task-less
  `begin_transaction` keeps waiting through progress every 4 s of policy
  time and at 30 s minus 1 ns, and is refused busy exactly at 30 s (one
  counted refusal). With a 3000 s total bound it fails.
- `autocommit_writes_fenced_at_checkpoint_capacity_return_busy_at_the_admission_wait`:
  a Cypher mutation, Cypher schema DDL and a `project_graph` registration
  through `query_request`, SQL DML through `query_sql_request` (its
  autocommit transaction) and SQL Strict Append DDL, each under
  `with_admission_wait(3 s)`, return busy at the deadline. Reverting any of
  the four call sites (Cypher mutation/schema write, Cypher write procedure,
  SQL autocommit begin, Strict Append batch) to the task-less barrier fails
  it.

The family takes about 15 s.
