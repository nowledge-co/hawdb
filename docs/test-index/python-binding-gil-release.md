# Python binding releases the GIL while the engine waits (#2163)

Owner: `bindings/python/tests/test_transactions.py::test_transaction_begin_releases_the_gil_while_the_engine_waits`
Lane: `//bindings/python:hawdb_python_tests` (existing Python binding lane) and the Python Bindings workflow `pytest tests` step (existing)
Replay: `cd bindings/python && maturin develop --release --locked && pytest tests/test_transactions.py -k releases_the_gil`

`Database.transaction()` called `begin_transaction` holding the GIL, so a
writer waiting at an automatic checkpoint's capacity fence (up to 5 s) froze
every Python thread ([#2163](https://github.com/nowledge-co/hawdb/issues/2163)).
The test reopens a durable project with 20,000 committed rows, whose deferred
branch recovery then runs inside the first `db.transaction()` (the same begin
path as the fence wait), while a second Python thread appends timestamps with a
1 ms switch interval. It requires the begin to take more than 20 ms and the
other thread to run during its first half; with the GIL held the other thread
only resumes after the call returns, so the test fails without the change.
`open`, `read_transaction()`, `rollback` and `close` now also release the GIL;
statements, `commit`, `checkpoint` and retained cursors already did. No new
lane, fixture size class or timeout.
