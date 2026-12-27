# Copyright 2026 Nowledge
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Multi-threaded concurrent transaction tests for ``ConcurrentDatabase`` (#1457)."""

import threading

import pytest

import hawdb


def test_concurrent_reads_from_multiple_threads(tmp_path):
    with hawdb.open_concurrent(tmp_path / "db") as db:
        db.execute_sql("CREATE TABLE items (id BIGINT PRIMARY KEY, val BIGINT)")
        db.execute_sql("INSERT INTO items (id, val) VALUES (1, 42)")

        barrier = threading.Barrier(4)
        results = []
        errors = []
        lock = threading.Lock()

        def worker():
            try:
                barrier.wait()
                with db.read_transaction() as rtx:
                    rows = rtx.execute_sql("SELECT val FROM items WHERE id = 1").fetchall()
                with lock:
                    results.append(rows[0]["val"])
            except Exception as exc:  # pragma: no cover - surfaced below
                with lock:
                    errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        assert not errors
        assert results == [42, 42, 42, 42]


def test_optimistic_write_conflict_and_retry_convergence():
    with hawdb.open_concurrent() as db:
        db.execute("CREATE (:Counter {id: 1, value: 0})")

        tx1 = db.transaction(mode="optimistic")
        tx2 = db.transaction(mode="optimistic")
        assert tx1.mode == "optimistic"
        assert tx2.mode == "optimistic"

        tx1.execute("MATCH (c:Counter {id: 1}) SET c.value = 10")
        tx2.execute("MATCH (c:Counter {id: 1}) SET c.value = 20")

        tx1.commit()
        with pytest.raises(hawdb.exceptions.ConflictError) as exc_info:
            tx2.commit()
        assert exc_info.value.retryable is True

        with db.transaction(mode="optimistic") as retry:
            retry.execute("MATCH (c:Counter {id: 1}) SET c.value = 30")

        rows = db.execute("MATCH (c:Counter {id: 1}) RETURN c.value AS value").fetchall()
        assert rows == [{"value": 30}]


def test_multithreaded_optimistic_increments_converge():
    with hawdb.open_concurrent() as db:
        db.execute("CREATE (:Counter {id: 1, value: 0})")

        num_threads = 4
        increments_per_thread = 5
        barrier = threading.Barrier(num_threads)
        errors = []
        conflicts = 0
        lock = threading.Lock()

        def worker():
            nonlocal conflicts
            try:
                barrier.wait()
                for _ in range(increments_per_thread):
                    while True:
                        try:
                            with db.transaction(mode="optimistic") as tx:
                                row = tx.execute(
                                    "MATCH (c:Counter {id: 1}) RETURN c.value AS v"
                                ).fetchone()
                                tx.execute(
                                    "MATCH (c:Counter {id: 1}) SET c.value = $next",
                                    {"next": row["v"] + 1},
                                )
                            break
                        except hawdb.exceptions.ConflictError as exc:
                            assert exc.retryable is True
                            with lock:
                                conflicts += 1
            except Exception as exc:  # pragma: no cover - surfaced below
                with lock:
                    errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(num_threads)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        assert not errors
        rows = db.execute("MATCH (c:Counter {id: 1}) RETURN c.value AS value").fetchall()
        assert rows == [{"value": num_threads * increments_per_thread}]


def test_cross_thread_transaction_and_read_transaction_raise_runtime_error():
    with hawdb.open_concurrent() as db:
        tx = db.transaction(mode="optimistic")
        rtx = db.read_transaction()
        seen = {}

        def other():
            for name, fn in [
                ("tx_execute", lambda: tx.execute("RETURN 1")),
                ("tx_commit", lambda: tx.commit()),
                ("rtx_execute", lambda: rtx.execute("RETURN 1")),
                ("rtx_close", lambda: rtx.close()),
            ]:
                with pytest.raises(RuntimeError, match="thread that created it"):
                    fn()
                seen[name] = True

        thread = threading.Thread(target=other)
        thread.start()
        thread.join()

        assert len(seen) == 4
        tx.rollback()
        rtx.close()


def test_executemany_rolls_back_on_error():
    with hawdb.open_concurrent() as db:
        db.execute_sql("CREATE TABLE t (id BIGINT PRIMARY KEY)")
        tx = db.transaction(mode="pessimistic")
        with pytest.raises(hawdb.exceptions.Error):
            tx.executemany_sql("INSERT INTO t (id) VALUES ($1)", [[1], [1]])
        with pytest.raises(RuntimeError, match="closed"):
            tx.commit()
        assert db.execute_sql("SELECT id FROM t").row_count == 0


def test_close_allows_in_flight_transaction_to_commit():
    db = hawdb.open_concurrent()
    tx = db.transaction(mode="pessimistic")
    tx.execute("CREATE (:Item {id: 1})")
    db.close()
    assert not db.is_open
    with pytest.raises(RuntimeError, match="closed"):
        db.execute("RETURN 1")
    tx.commit()


def test_invalid_transaction_options_raise_value_error():
    with hawdb.open_concurrent() as db:
        with pytest.raises(ValueError, match="invalid transaction mode"):
            db.transaction(mode="bogus")
        with pytest.raises(ValueError, match="invalid isolation level"):
            db.transaction(isolation="read_uncommitted")
