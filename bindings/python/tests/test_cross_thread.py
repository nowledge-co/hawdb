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

"""Cross-thread handle use raises RuntimeError instead of a PyO3 panic (#1456)."""

from __future__ import annotations

import threading

import pytest

import hawdb


def test_database_and_read_transaction_refuse_other_thread() -> None:
    db = hawdb.open()
    rtx = db.read_transaction()
    errors: list[tuple[str, BaseException]] = []
    reprs: list[str] = []

    def use_from_other_thread() -> None:
        calls = [
            ("path", lambda: db.path),
            ("is_open", lambda: db.is_open),
            ("execute", lambda: db.execute("RETURN 1")),
            ("explain", lambda: db.explain("RETURN 1")),
            ("execute_sql", lambda: db.execute_sql("SELECT 1")),
            ("executemany", lambda: db.executemany("RETURN 1", [])),
            ("executemany_sql", lambda: db.executemany_sql("SELECT 1", [])),
            ("transaction", db.transaction),
            ("read_transaction", db.read_transaction),
            ("checkpoint", db.checkpoint),
            (
                "settle_pending_schema_checkpoints",
                db.settle_pending_schema_checkpoints,
            ),
            ("close", db.close),
            ("rtx.execute", lambda: rtx.execute("RETURN 1")),
            ("rtx.execute_sql", lambda: rtx.execute_sql("SELECT 1")),
            ("rtx.close", rtx.close),
        ]
        for name, call in calls:
            try:
                call()
            except BaseException as error:  # noqa: BLE001
                errors.append((name, error))
        reprs.extend([repr(db), repr(rtx)])

    worker = threading.Thread(target=use_from_other_thread)
    worker.start()
    worker.join()

    assert len(errors) == 15
    for name, error in errors:
        assert isinstance(error, RuntimeError), (name, error)
        assert "must be used from the thread that created it" in str(error), (
            name,
            error,
        )
    assert all("open" in text for text in reprs)
    assert db.is_open
    assert rtx.execute("RETURN 1 AS ok").row_count == 1
    rtx.close()
    db.close()


def test_transaction_refuses_other_thread_and_stays_usable_on_owner() -> None:
    db = hawdb.open()
    tx = db.transaction()
    errors: list[tuple[str, BaseException]] = []

    def use_from_other_thread() -> None:
        calls = [
            ("execute", lambda: tx.execute("RETURN 1")),
            ("execute_sql", lambda: tx.execute_sql("SELECT 1")),
            ("executemany", lambda: tx.executemany("RETURN 1", [])),
            ("executemany_sql", lambda: tx.executemany_sql("SELECT 1", [])),
            ("commit", tx.commit),
            ("rollback", tx.rollback),
        ]
        for name, call in calls:
            try:
                call()
            except BaseException as error:  # noqa: BLE001
                errors.append((name, error))

    worker = threading.Thread(target=use_from_other_thread)
    worker.start()
    worker.join()

    assert len(errors) == 6
    for name, error in errors:
        assert isinstance(error, RuntimeError), (name, error)
        assert "must be used from the thread that created it" in str(error), (
            name,
            error,
        )
    tx.execute("CREATE (:Item {id: 1})")
    tx.commit()
    assert db.execute("MATCH (n:Item) RETURN n.id").row_count == 1
    db.close()


def test_handle_dropped_after_owner_thread_exit_does_not_panic() -> None:
    holder: list[tuple[hawdb.Database, hawdb.Transaction]] = []

    def open_on_worker() -> None:
        db = hawdb.open()
        tx = db.transaction()
        holder.append((db, tx))

    owner = threading.Thread(target=open_on_worker)
    owner.start()
    owner.join()

    db, tx = holder.pop()
    with pytest.raises(
        RuntimeError, match="must be used from the thread that created it"
    ):
        db.execute("RETURN 1")
    with pytest.raises(
        RuntimeError, match="must be used from the thread that created it"
    ):
        tx.execute("RETURN 1")
    del tx
    del db
