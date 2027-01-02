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

"""PEP 249 connections and cursors over ``execute_sql``.

The layer has no backend-specific code, so most cases run in memory. Engine
transaction semantics also run on a file database, and durability, read-only
and branch cases use one directly.
"""

import datetime
import gc
import inspect
import pickle
import sys
import threading
import time
import tracemalloc
from collections import deque

import pytest

import hawdb
from hawdb import dbapi

CREATE = "CREATE TABLE items (id BIGINT PRIMARY KEY, name TEXT)"
INSERT = "INSERT INTO items (id, name) VALUES ($1, $2)"
# 2026-11-14T00:00:00.25Z, a quarter second past midnight UTC.
TICKS = 1_794_614_400.25

PEP249_ERRORS = [
    dbapi.InterfaceError, dbapi.DatabaseError, dbapi.DataError,
    dbapi.OperationalError, dbapi.IntegrityError, dbapi.InternalError,
    dbapi.ProgrammingError, dbapi.NotSupportedError,
]

# The PEP 249 class each error from the binding gains.
PEP249_CLASS = {
    hawdb.exceptions.Error: dbapi.DatabaseError,
    hawdb.exceptions.ParseError: dbapi.ProgrammingError,
    hawdb.exceptions.SemanticError: dbapi.ProgrammingError,
    hawdb.exceptions.StorageError: dbapi.DatabaseError,
    hawdb.exceptions.IntegrityError: dbapi.InternalError,
    hawdb.exceptions.DescriptorError: dbapi.OperationalError,
    hawdb.exceptions.ExecutionError: dbapi.DatabaseError,
    hawdb.exceptions.ResourceBudgetError: dbapi.OperationalError,
    hawdb.exceptions.ConflictError: dbapi.OperationalError,
    hawdb.exceptions.CapabilityError: dbapi.NotSupportedError,
    hawdb.exceptions.BranchError: dbapi.OperationalError,
    hawdb.exceptions.AdmissionError: dbapi.OperationalError,
    hawdb.exceptions.TaskStoppedError: dbapi.OperationalError,
    hawdb.exceptions.RetainedError: dbapi.DatabaseError,
    hawdb.exceptions.BackpressureError: dbapi.OperationalError,
    RuntimeError: dbapi.InternalError,
}


def pep249_classes(error):
    """The PEP 249 classes ``error`` is an instance of, in a fixed order."""
    return [pep for pep in PEP249_ERRORS if isinstance(error, pep)]


@pytest.fixture(params=["file", "memory"])
def connect(request, tmp_path):
    """``hawdb.connect`` on each backend; every connection closes at teardown."""
    connections = []

    def factory(**kwargs):
        path = None if request.param == "memory" else tmp_path / "db"
        connection = hawdb.connect(path, **kwargs)
        connections.append(connection)
        return connection

    yield factory
    for connection in connections:
        connection.close()


@pytest.fixture
def connection():
    """An in-memory connection, for checks that do not depend on the backend."""
    connection = hawdb.connect()
    yield connection
    connection.close()


def ids(connection):
    cursor = connection.cursor()
    return [row[0] for row in cursor.execute("SELECT id FROM items ORDER BY id")]


def accepts(executemany, container):
    try:
        executemany("SELECT 1", container)
    except TypeError:
        return False
    return True


def test_module_interface():
    assert (dbapi.apilevel, dbapi.threadsafety, dbapi.paramstyle) == (
        "2.0", 1, "numeric_dollar",
    )
    assert hawdb.connect is dbapi.connect is dbapi.Connection
    assert dbapi.Error is hawdb.exceptions.Error
    # InterfaceError and DatabaseError are siblings; the rest are database errors.
    assert not issubclass(dbapi.InterfaceError, dbapi.DatabaseError)
    for pep in PEP249_ERRORS[2:]:
        assert issubclass(pep, dbapi.DatabaseError)
    assert issubclass(dbapi.Warning, Exception)
    assert not issubclass(dbapi.Warning, dbapi.Error)
    names = [
        "Warning", "Error", "InterfaceError", "DatabaseError", "DataError",
        "OperationalError", "IntegrityError", "InternalError",
        "ProgrammingError", "NotSupportedError",
    ]
    for name in names:
        assert getattr(dbapi.Connection, name) is getattr(dbapi, name)
        if name != "Warning":
            assert issubclass(getattr(dbapi, name), dbapi.Error)
    # The engine's IntegrityError reports damaged storage, not a constraint.
    assert dbapi.IntegrityError is not hawdb.exceptions.IntegrityError


def test_connect_takes_the_options_of_open():
    def shape(callable_, skip=()):
        return [
            (parameter.name, parameter.kind, parameter.default)
            for parameter in inspect.signature(callable_).parameters.values()
            if parameter.name not in skip
        ]

    assert shape(hawdb.connect, skip=("autocommit",)) == shape(hawdb.open)


def test_namespace_anchor_survives_commit_close_and_read_only_reopen(tmp_path):
    path = tmp_path / "anchored"
    with hawdb.connect(path, namespace_durability_anchor=tmp_path) as connection:
        cursor = connection.cursor()
        cursor.execute(CREATE)
        cursor.execute(INSERT, [1, "anchored"])
    with hawdb.connect(
        path, read_only=True, namespace_durability_anchor=tmp_path
    ) as connection:
        assert connection.cursor().execute("SELECT id, name FROM items").fetchall() == [
            (1, "anchored")
        ]


def test_insert_with_parameters_and_fetch_tuples(connection):
    cursor = connection.cursor()
    assert cursor.connection is connection
    cursor.execute(CREATE)
    assert cursor.execute(INSERT, [1, "one"]) is cursor
    cursor.execute(INSERT, (2, None))
    cursor.execute("SELECT name, id FROM items")
    assert [column[0] for column in cursor.description] == ["name", "id"]
    assert cursor.rowcount == 2
    assert sorted(cursor.fetchall(), key=repr) == [("one", 1), (None, 2)]

    cursor.execute("SELECT id FROM items WHERE id >= $1 ORDER BY id", [1])
    assert cursor.arraysize == 1
    assert cursor.fetchmany() == [(1,)]
    assert cursor.fetchone() == (2,)
    assert cursor.fetchone() is None
    assert cursor.fetchmany(5) == []
    assert cursor.fetchall() == []

    cursor.execute("SELECT id FROM items ORDER BY id")
    for size, error in [(-1, ValueError), (1.0, TypeError)]:
        with pytest.raises(error):
            cursor.fetchmany(size)
    cursor.arraysize = 2
    assert cursor.fetchmany() == [(1,), (2,)]
    cursor.execute("SELECT id FROM items ORDER BY id")
    assert list(cursor) == [(1,), (2,)]
    cursor.setinputsizes([None, None])
    cursor.setoutputsize(10, 0)


def test_description_type_codes_come_from_python_values(connection):
    cursor = connection.cursor()
    cursor.execute(
        "CREATE TABLE kinds (id BIGINT PRIMARY KEY, label TEXT,"
        " score DOUBLE PRECISION, data BYTEA, flag BOOLEAN, missing TEXT)"
    )
    insert = (
        "INSERT INTO kinds (id, label, score, data, flag, missing)"
        " VALUES ($1, $2, $3, $4, $5, $6)"
    )
    cursor.executemany(insert, [
        (1, None, 1.5, b"x", True, None),
        (2, "two", None, None, False, None),
    ])
    cursor.execute("SELECT id, label, score, data, flag, missing FROM kinds")
    description = cursor.description
    assert [column[0] for column in description] == [
        "id", "label", "score", "data", "flag", "missing",
    ]
    assert [column[1] for column in description] == [int, str, float, bytes, bool, None]
    assert all(column[2:] == (None,) * 5 for column in description)

    id_code, label_code, score_code, data_code, flag_code, _ = (
        column[1] for column in description
    )
    assert id_code == dbapi.NUMBER and score_code == dbapi.NUMBER
    assert label_code == dbapi.STRING and data_code == dbapi.BINARY
    assert flag_code != dbapi.NUMBER and label_code != dbapi.NUMBER
    assert label_code != dbapi.DATETIME and id_code != dbapi.ROWID
    assert dbapi.Binary(bytearray(b"x")) == b"x"


@pytest.mark.parametrize("autocommit", [False, True])
def test_description_type_codes_cover_the_whole_result_before_fetching(
    connection, autocommit
):
    # Rows convert as they are fetched; the type codes must not depend on it.
    connection.autocommit = autocommit
    cursor = connection.cursor()
    cursor.execute(
        "CREATE TABLE late (id BIGINT PRIMARY KEY, label TEXT, at TIMESTAMP,"
        " missing TEXT)"
    )
    last = 2 * dbapi._FETCH_CHUNK + 5
    cursor.executemany(
        "INSERT INTO late (id, label, at, missing) VALUES ($1, $2, $3, $4)",
        [
            (i, "x", datetime.datetime(2026, 1, 1), None) if i == last
            else (i, None, None, None)
            for i in range(last + 1)
        ],
    )
    cursor.execute("SELECT id, label, at, missing FROM late ORDER BY id")
    codes = [column[1] for column in cursor.description]
    assert codes == [int, str, datetime.datetime, None]
    assert cursor.rowcount == last + 1
    assert cursor.fetchone() == (0, None, None, None)
    assert [column[1] for column in cursor.description] == codes
    rows = cursor.fetchall()
    assert len(rows) == last
    assert rows[-1] == (last, "x", datetime.datetime(2026, 1, 1), None)
    connection.commit()


def test_cursor_keeps_no_fetched_row_and_releases_the_result(connection, monkeypatch):
    results = []
    execute = connection._execute

    def recording(*args):
        result = execute(*args)
        results.append(result)
        return result

    monkeypatch.setattr(connection, "_execute", recording)
    cursor = connection.cursor()
    cursor.execute(CREATE)
    cursor.executemany(INSERT, [(i, str(i)) for i in range(dbapi._FETCH_CHUNK + 1)])
    cursor.execute("SELECT id, name FROM items ORDER BY id")
    result = results[-1]
    # `results`, `result` and getrefcount's argument, plus the cursor.
    assert sys.getrefcount(result) == 4
    row = cursor.fetchone()
    # Only `row` and getrefcount's argument refer to the tuple.
    assert sys.getrefcount(row) == 2
    assert row == (0, "0")
    rest = cursor.fetchmany(dbapi._FETCH_CHUNK)
    # `rest`, the loop variable and getrefcount's argument.
    assert [sys.getrefcount(item) for item in rest] == [3] * len(rest)
    assert sys.getrefcount(result) == 4
    assert cursor.fetchall() == []
    assert sys.getrefcount(result) == 3  # exhausted: the cursor let go
    cursor.execute("SELECT id FROM items WHERE id = $1", [1])
    held = results[-1]
    cursor.execute("SELECT id FROM items WHERE id = $1", [2])
    assert sys.getrefcount(held) == 3  # a new statement releases the old result
    last = results[-1]
    assert sys.getrefcount(last) == 4
    cursor.close()
    assert sys.getrefcount(last) == 3
    connection.rollback()


def test_execute_and_fetchall_hold_one_python_copy_of_the_rows(connection):
    """Peak Python memory is the fetched list plus a chunk, not dicts and tuples."""
    count = 20_000
    cursor = connection.cursor()
    cursor.execute(
        "CREATE TABLE wide (id BIGINT PRIMARY KEY, name TEXT, score DOUBLE PRECISION)"
    )
    cursor.executemany(
        "INSERT INTO wide (id, name, score) VALUES ($1, $2, $3)",
        [(i, f"name-{i:08d}", i / 2) for i in range(count)],
    )
    connection.commit()
    gc.collect()
    tracemalloc.start()
    try:
        base = tracemalloc.get_traced_memory()[0]
        cursor.execute("SELECT id, name, score FROM wide")
        executed, execute_peak = tracemalloc.get_traced_memory()
        rows = cursor.fetchall()
        held, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert len(rows) == count
    # Before rows were converted per fetch, `execute` alone built a dict and
    # a tuple per row (several MiB here) and the peak was about three times
    # the returned list.
    assert execute_peak - base < 256 * 1024
    assert executed - base < 64 * 1024
    assert peak - base < (held - base) * 1.25
    connection.rollback()


@pytest.mark.parametrize("autocommit", [False, True])
def test_catalog_description_and_tuple_order(connection, autocommit):
    connection.autocommit = autocommit
    cursor = connection.cursor()
    cursor.execute(CREATE)
    for statement, columns, expected in [
        (
            "SELECT data_type, column_name FROM information_schema.columns"
            " WHERE table_name = $1 ORDER BY ordinal_position",
            ["data_type", "column_name"],
            [("bigint", "id"), ("text", "name")],
        ),
        (
            "SELECT tablename, schemaname FROM pg_catalog.pg_tables"
            " WHERE tablename = $1",
            ["tablename", "schemaname"],
            [("items", "public")],
        ),
    ]:
        for name, rows in [("items", expected), ("missing", [])]:
            cursor.execute(statement, (name,))
            assert [column[0] for column in cursor.description] == columns
            assert cursor.fetchall() == rows
    cursor.execute("SELECT * FROM information_schema.tables WHERE table_name = 'items'")
    assert [column[0] for column in cursor.description] == [
        "table_catalog", "table_schema", "table_name", "table_type",
        "self_referencing_column_name", "reference_generation",
        "user_defined_type_catalog", "user_defined_type_schema", "user_defined_type_name",
        "is_insertable_into", "is_typed", "commit_action",
    ]
    assert cursor.fetchone()[1:4] == ("public", "items", "BASE TABLE")


@pytest.mark.parametrize("analyze", [False, True])
def test_sql_explain_description_and_tuple_order(connection, analyze):
    cursor = connection.cursor()
    cursor.execute(CREATE)
    cursor.execute(INSERT, (1, "one"))
    keyword = "EXPLAIN ANALYZE" if analyze else "EXPLAIN"
    cursor.execute(f"{keyword} SELECT name, id FROM items WHERE id = 1")
    columns = (
        ["id", "estRows", "actRows", "task", "access object",
         "execution info", "operator info", "memory", "disk"]
        if analyze else ["id", "estRows", "task", "access object", "operator info"]
    )
    assert [column[0] for column in cursor.description] == columns
    rows = cursor.fetchall()
    assert rows
    assert all(isinstance(row[0], str) for row in rows)
    assert all(row[columns.index("task")] == "root" for row in rows)


def test_type_objects_hash_by_identity():
    assert {dbapi.NUMBER: "number", dbapi.STRING: "string"}[dbapi.NUMBER] == "number"
    assert hash(dbapi.ROWID) == hash(dbapi.ROWID)
    # A set holds the type objects themselves, so compare a type code with ==.
    assert int == dbapi.NUMBER and int not in {dbapi.NUMBER}


def test_statements_without_result_columns(connection):
    cursor = connection.cursor()
    for statement, parameters, rowcount in [(CREATE, None, -1), (INSERT, [1, "one"], 1)]:
        cursor.execute(statement, parameters)
        assert (cursor.description, cursor.rowcount) == (None, rowcount)
        assert cursor.fetchone() is None
        assert cursor.fetchall() == []


@pytest.mark.parametrize("autocommit", [True, False])
def test_rowcount_reports_affected_rows(connect, autocommit):
    connection = connect(autocommit=autocommit)
    cursor = connection.cursor()
    cursor.execute(CREATE)
    assert cursor.rowcount == -1
    cursor.execute(
        "INSERT INTO items (id, name) VALUES ($1, 'a'), ($2, 'b'), ($3, 'c')", [1, 2, 3]
    )
    assert cursor.rowcount == 3
    cursor.execute("UPDATE items SET name = $1 WHERE id >= $2", ["z", 2])
    assert cursor.rowcount == 2
    cursor.execute("UPDATE items SET name = 'none' WHERE id = 99")
    assert cursor.rowcount == 0
    cursor.execute("DELETE FROM items WHERE id = $1", [1])
    assert cursor.rowcount == 1
    cursor.execute(
        "INSERT INTO items (id, name) VALUES ($1, 'x'), ($2, 'y') "
        "ON CONFLICT (id) DO NOTHING RETURNING id",
        [2, 4],
    )
    # The conflicting row is neither counted nor returned.
    assert (cursor.rowcount, cursor.fetchall()) == (1, [(4,)])
    cursor.execute("SELECT id FROM items ORDER BY id")
    assert cursor.rowcount == 3
    cursor.execute("CREATE TABLE other (id BIGINT PRIMARY KEY)")
    assert cursor.rowcount == -1
    cursor.executemany(INSERT, [(5, "e"), (6, "f")])
    assert cursor.rowcount == -1
    connection.commit()
    assert ids(connection) == [2, 3, 4, 5, 6]


def test_query_result_reports_affected_rows():
    with hawdb.open() as db:
        assert db.execute_sql(CREATE).affected_rows is None
        assert db.execute_sql(INSERT, [1, "one"]).affected_rows == 1
        assert db.execute_sql("SELECT id FROM items").affected_rows is None
        assert db.execute("CREATE (:Item {id: 1})").affected_rows is None
        with db.transaction() as tx:
            assert tx.execute_sql("UPDATE items SET name = 'two' WHERE id = 1").affected_rows == 1
            assert tx.execute_sql("SELECT id FROM items").affected_rows is None
        with db.read_transaction() as tx:
            assert tx.execute_sql("SELECT id FROM items").affected_rows is None


def test_empty_key_lookup_still_describes_its_columns(connection):
    cursor = connection.cursor()
    cursor.execute(CREATE)
    cursor.execute("SELECT id, name FROM items WHERE id = $1", [1])
    assert cursor.fetchall() == []
    assert cursor.description is not None
    assert [column[0] for column in cursor.description] == ["id", "name"]


def test_rows_follow_the_select_list(connection):
    cursor = connection.cursor()
    cursor.execute(CREATE)
    cursor.execute(INSERT, [1, "one"])
    cursor.execute("SELECT name, id FROM items WHERE id = $1", [1])
    assert cursor.fetchone() == ("one", 1)


def test_fetch_without_a_result_raises_programming_error(connection):
    cursor = connection.cursor()
    with pytest.raises(dbapi.ProgrammingError):
        cursor.fetchone()
    cursor.execute(CREATE)
    cursor.execute(INSERT, [1, "one"])
    # A failed execute discards the previous result.
    for statement, parameters, error in [
        ("SELECT id FROM missing", None, hawdb.exceptions.SemanticError),
        ("SELECT id FROM items WHERE id = $1", {"id": 1}, TypeError),
    ]:
        cursor.execute("SELECT id FROM items")
        with pytest.raises(error):
            cursor.execute(statement, parameters)
        with pytest.raises(dbapi.ProgrammingError):
            cursor.fetchall()


@pytest.mark.parametrize("parameters", ["12", b"12", bytearray(b"12"), {"1": 1}, 7])
def test_parameters_must_be_a_positional_sequence(connection, parameters):
    cursor = connection.cursor()
    with pytest.raises(TypeError, match="by position") as caught:
        cursor.execute(CREATE, parameters)
    assert isinstance(caught.value, dbapi.ProgrammingError)


@pytest.mark.parametrize(
    "container",
    [None, "", b"", bytearray(), {}, [], (), range(0), memoryview(b""), deque()],
    ids=repr,
)
def test_batch_containers_follow_the_binding_rule(connection, container):
    native = hawdb.open()
    try:
        expected = accepts(native.executemany_sql, container)
    finally:
        native.close()
    assert accepts(connection.cursor().executemany, container) == expected
    # A rejected container never reached the transaction, so it is not aborted.
    connection.commit()


@pytest.mark.parametrize("placeholder", ["?", "%s", ":id"])
def test_other_placeholders_are_not_rewritten(connection, placeholder):
    cursor = connection.cursor()
    cursor.execute(CREATE)
    with pytest.raises(connection.Error):
        cursor.execute(f"SELECT id FROM items WHERE id = {placeholder}", [1])


@pytest.mark.parametrize(
    "statement,parameters,native,pep",
    [
        ("SELEC 1", None, hawdb.exceptions.ParseError, dbapi.ProgrammingError),
        ("SELECT id FROM missing", None, hawdb.exceptions.SemanticError,
         dbapi.ProgrammingError),
        ("SELECT $1, $2", [1], hawdb.exceptions.SemanticError, dbapi.ProgrammingError),
        ("SELECT $1", [object()], TypeError, dbapi.ProgrammingError),
        ("SELECT $1", [2**70], OverflowError, dbapi.DataError),
        ("SELECT $1", ["\ud800"], UnicodeEncodeError, dbapi.DataError),
    ],
    ids=["syntax", "unknown table", "missing parameter", "unsupported type",
         "integer overflow", "invalid text"],
)
def test_errors_keep_their_types_and_gain_pep249_classes(
    connection, statement, parameters, native, pep
):
    with pytest.raises(native) as caught:
        connection.cursor().execute(statement, parameters)
    assert pep249_classes(caught.value) == [connection.DatabaseError, pep]


@pytest.mark.parametrize("autocommit", [True, False], ids=["autocommit", "transaction"])
@pytest.mark.parametrize(
    "parameters,kind,pep",
    [
        ([1, "again"], "constraint", dbapi.IntegrityError),
        ([2, None], "constraint", dbapi.IntegrityError),
        ([3, 3], "schema", dbapi.DataError),
    ],
    ids=["duplicate key", "not null", "wrong type"],
)
def test_relational_refusals_gain_integrity_and_data_errors(
    connect, autocommit, parameters, kind, pep
):
    connection = connect(autocommit=autocommit)
    cursor = connection.cursor()
    cursor.execute("CREATE TABLE items (id BIGINT PRIMARY KEY, name TEXT NOT NULL)")
    cursor.execute(INSERT, [1, "one"])
    connection.commit()
    # Each keeps the engine type of its path: storage in autocommit, execution
    # in a transaction.
    native = (
        hawdb.exceptions.StorageError if autocommit else hawdb.exceptions.ExecutionError
    )
    with pytest.raises(pep) as caught:
        cursor.execute(INSERT, parameters)
    error = caught.value
    assert type(error.__context__) is native
    assert isinstance(error, native)
    assert (error.kind, error.retryable) == (kind, False)
    # Not an OperationalError that a retry loop would repeat, nor the engine's
    # IntegrityError, which reports damaged storage.
    assert pep249_classes(error) == [dbapi.DatabaseError, pep]
    assert not isinstance(error, hawdb.exceptions.IntegrityError)
    # The failed statement leaves the transaction usable.
    cursor.execute(INSERT, [4, "four"])
    connection.commit()
    assert ids(connection) == [1, 4]


@pytest.mark.parametrize("autocommit", [True, False], ids=["autocommit", "transaction"])
@pytest.mark.parametrize(
    "parameters,kind,pep",
    [
        (["s1", 1, "again"], "constraint", dbapi.IntegrityError),
        (["s1", 2, None], "constraint", dbapi.IntegrityError),
        (["s1", 3, 3], "schema", dbapi.DataError),
    ],
    ids=["duplicate order key", "not null", "wrong type"],
)
def test_append_table_refusals_gain_integrity_and_data_errors(
    connect, autocommit, parameters, kind, pep
):
    connection = connect(autocommit=autocommit)
    cursor = connection.cursor()
    cursor.execute(
        "CREATE TABLE events ("
        "stream_id TEXT NOT NULL, sequence BIGINT NOT NULL, payload TEXT NOT NULL"
        ") WITH (storage_mode = 'strict_append', partition_key = 'stream_id', "
        "order_key = 'sequence')"
    )
    insert = "INSERT INTO events (stream_id, sequence, payload) VALUES ($1, $2, $3)"
    cursor.execute(insert, ["s1", 1, "one"])
    connection.commit()
    # Strict append INSERT stages through the transaction path in both modes.
    native = hawdb.exceptions.ExecutionError
    with pytest.raises(pep) as caught:
        cursor.execute(insert, parameters)
    error = caught.value
    assert type(error.__context__) is native
    assert isinstance(error, native)
    assert (error.kind, error.retryable) == (kind, False)
    assert pep249_classes(error) == [dbapi.DatabaseError, pep]
    assert not isinstance(error, hawdb.exceptions.IntegrityError)


@pytest.mark.parametrize("native", [hawdb.exceptions.StorageError,
                                    hawdb.exceptions.ExecutionError])
def test_only_relational_kinds_pick_integrity_and_data_errors(native):
    for kind, pep in [("constraint", dbapi.IntegrityError), ("schema", dbapi.DataError)]:
        error = native("message")
        error.kind, error.retryable = kind, False
        translated = dbapi._pep249(error, statement=False)
        assert isinstance(translated, native)
        assert pep249_classes(translated) == [dbapi.DatabaseError, pep]
        assert translated.kind == kind
    # Other kinds, a missing kind and a subclass keep their documented classes.
    for kind in ["execution", "wal_recovery_io", "unsupported_storage_format", None, 1]:
        error = native("message")
        if kind is not None:
            error.kind = kind
        assert pep249_classes(dbapi._pep249(error, statement=False)) == [
            dbapi.DatabaseError
        ]
    for subclass in [hawdb.exceptions.IntegrityError, hawdb.exceptions.DescriptorError,
                     hawdb.exceptions.ResourceBudgetError]:
        error = subclass("message")
        error.kind = "constraint"
        assert pep249_classes(dbapi._pep249(error, statement=False)) == [
            pep for pep in PEP249_ERRORS if issubclass(PEP249_CLASS[subclass], pep)
        ]


def test_a_busy_path_is_an_operational_error(tmp_path):
    path = tmp_path / "db"
    with hawdb.connect(path) as holder:
        holder.cursor().execute(CREATE)
        with hawdb.connect(path, autocommit=True) as other:
            with pytest.raises(hawdb.exceptions.BranchError, match="busy") as caught:
                other.cursor().execute("SELECT id FROM items")
    assert pep249_classes(caught.value) == [dbapi.DatabaseError, dbapi.OperationalError]


def test_translated_errors_keep_attributes_and_pickle():
    with hawdb.connect() as connection:
        cursor = connection.cursor()
        cursor.execute(CREATE)
        cursor.executemany(INSERT, [(1, "a"), (2, "b")])
        with pytest.raises(hawdb.exceptions.ExecutionError) as caught:
            cursor.execute(INSERT, [1, "duplicate"])
    error = caught.value
    assert (error.kind, error.retryable) == ("constraint", False)
    assert pep249_classes(error) == [dbapi.DatabaseError, dbapi.IntegrityError]
    # The binding's own error stays reachable for debugging.
    assert type(error.__context__) is hawdb.exceptions.ExecutionError
    restored = pickle.loads(pickle.dumps(error))
    assert type(restored) is type(error)
    assert (restored.args, restored.kind) == (error.args, "constraint")


def test_translated_work_budget_errors_keep_attributes_and_pickle():
    with hawdb.connect(max_read_result_rows=1) as connection:
        cursor = connection.cursor()
        cursor.execute(CREATE)
        cursor.executemany(INSERT, [(1, "a"), (2, "b")])
        with pytest.raises(hawdb.exceptions.ResourceBudgetError) as caught:
            cursor.execute("SELECT id FROM items")
    error = caught.value
    assert (error.resource, error.scope, error.owner) == (
        "work_units", "query", "relational SQL"
    )
    assert (error.budget_option, error.budget) == ("max_intermediate_rows", 1)
    assert pep249_classes(error) == [dbapi.DatabaseError, dbapi.OperationalError]
    assert type(error.__context__) is hawdb.exceptions.ResourceBudgetError
    restored = pickle.loads(pickle.dumps(error))
    assert type(restored) is type(error)
    assert restored.args == error.args
    assert vars(restored) == vars(error)


@pytest.mark.parametrize("native", list(PEP249_CLASS), ids=lambda native: native.__name__)
def test_every_binding_error_maps_to_its_pep249_class(native):
    error = native("message")
    error.detail = "kept"
    translated = dbapi._pep249(error, statement=False)
    assert isinstance(translated, native)
    expected = PEP249_CLASS[native]
    assert pep249_classes(translated) == [
        pep for pep in PEP249_ERRORS if issubclass(expected, pep)
    ]
    assert (translated.args, translated.detail) == (("message",), "kept")


def test_the_mapping_covers_every_engine_error():
    engine = {
        value for value in vars(hawdb.exceptions).values()
        if isinstance(value, type) and issubclass(value, BaseException)
    }
    assert engine == set(PEP249_CLASS) - {RuntimeError}


def test_a_retryable_execution_error_is_operational():
    error = hawdb.exceptions.ExecutionError("projection is busy")
    error.kind, error.retryable = "projection_busy", True
    translated = dbapi._pep249(error, statement=False)
    assert pep249_classes(translated) == [dbapi.DatabaseError, dbapi.OperationalError]
    assert translated.retryable


def test_an_admission_refusal_is_operational_and_keeps_its_code():
    error = hawdb.exceptions.AdmissionError(
        "runtime admission cpu_saturated: requested 1, available 0"
    )
    error.code, error.retryable = "cpu_saturated", True
    translated = dbapi._pep249(error, statement=True)
    assert isinstance(translated, hawdb.exceptions.AdmissionError)
    assert pep249_classes(translated) == [dbapi.DatabaseError, dbapi.OperationalError]
    assert (translated.code, translated.retryable) == ("cpu_saturated", True)


def fill_wide_rows(cursor, rows):
    """``rows`` rows of 100 kB each, committed in batches under the WAL record limit."""
    cursor.execute("CREATE TABLE wide (id BIGINT PRIMARY KEY, v TEXT)")
    value = "x" * 100_000
    for start in range(0, rows, 50):
        cursor.executemany(
            "INSERT INTO wide (id, v) VALUES ($1, $2)",
            [(row, value) for row in range(start, min(start + 50, rows))],
        )


def test_a_large_select_keeps_the_default_read_ceiling():
    # About 20 MB: above the runtime's 16 MiB profile default, within the
    # 64 MiB max_read_result_payload_bytes that SQL has always had.
    with hawdb.connect(autocommit=True) as connection:
        cursor = connection.cursor()
        fill_wide_rows(cursor, 200)
        for autocommit in (True, False):
            connection.autocommit = autocommit
            cursor.execute("SELECT id, v FROM wide")
            rows = cursor.fetchall()
            assert len(rows) == 200
            assert all(len(row[1]) == 100_000 for row in rows)
            connection.commit()


def test_a_result_over_the_read_ceiling_names_its_option():
    with hawdb.connect(autocommit=True, max_read_result_payload_bytes=1_000_000) as connection:
        cursor = connection.cursor()
        fill_wide_rows(cursor, 20)
        for autocommit in (True, False):
            connection.autocommit = autocommit
            with pytest.raises(dbapi.OperationalError) as caught:
                cursor.execute("SELECT id, v FROM wide")
            error = caught.value
            assert isinstance(error, hawdb.exceptions.ResourceBudgetError)
            assert pep249_classes(error) == [dbapi.DatabaseError, dbapi.OperationalError]
            assert (error.resource, error.budget, error.budget_option) == (
                "result_payload_bytes", 1_000_000, "max_read_result_payload_bytes",
            )
            assert (error.requested, error.used) == (None, None)
            connection.rollback()
            # A smaller read still succeeds within the ceiling.
            cursor.execute("SELECT id FROM wide WHERE id < 2")
            assert cursor.fetchall() == [(0,), (1,)]
            connection.commit()


def test_a_search_projection_mismatch_stays_a_database_error_with_its_kind():
    error = hawdb.exceptions.StorageError("storage error: resident search snapshot")
    error.kind, error.projection, error.retryable = (
        "search_projection_mismatch", "/data/search", False
    )
    translated = dbapi._pep249(error, statement=False)
    assert isinstance(translated, hawdb.exceptions.StorageError)
    assert pep249_classes(translated) == [dbapi.DatabaseError]
    assert (translated.kind, translated.projection, translated.retryable) == (
        "search_projection_mismatch", "/data/search", False
    )


def test_built_in_errors_gain_classes_only_from_statements():
    for error, pep in [
        (TypeError("type"), dbapi.ProgrammingError),
        (ValueError("value"), dbapi.DataError),
        (OverflowError("range"), dbapi.DataError),
    ]:
        assert dbapi._pep249(error, statement=False) is error
        translated = dbapi._pep249(error, statement=True)
        assert isinstance(translated, type(error)) and isinstance(translated, pep)
    # Only exact types map, so a subclass such as RecursionError passes through.
    recursion = RecursionError("deep")
    assert dbapi._pep249(recursion, statement=True) is recursion
    with pytest.raises(ValueError, match="requires a database path") as caught:
        hawdb.connect(None, True)
    assert not isinstance(caught.value, dbapi.Error)


def test_errors_leave_no_reference_cycle():
    # A cycle through a traceback would leave the unsendable native objects in
    # it to the garbage collector, which may run on another thread.
    connection = hawdb.connect()
    cursor = connection.cursor()
    cursor.execute(CREATE)
    closed = hawdb.connect()
    closed.close()

    def fail():
        for call in [
            lambda: cursor.execute("SELEC 1"),
            lambda: cursor.executemany(INSERT, [(1, object())]),
            closed.commit,  # an error the connection raises unchanged
        ]:
            try:
                call()
            except dbapi.Error:
                pass

    gc.collect()
    gc.disable()
    try:
        fail()
        unreachable = gc.collect()
    finally:
        gc.enable()
        connection.close()
    assert unreachable == 0


def test_an_error_that_cannot_be_rebuilt_is_raised_unchanged(monkeypatch):
    # As if a binding error gained a constructor that refuses its own args.
    class Refusing(hawdb.exceptions.ParseError, dbapi.ProgrammingError):
        def __init__(self, message, position):
            super().__init__(message, position)

    monkeypatch.setitem(dbapi._ENGINE_ERRORS, hawdb.exceptions.ParseError, Refusing)
    connection = hawdb.connect()
    cursor = connection.cursor()

    def fail():
        try:
            cursor.execute("SELEC 1")
        except dbapi.Error as error:
            return error

    gc.collect()
    gc.disable()
    try:
        error = fail()
        unreachable = gc.collect()
    finally:
        gc.enable()
        connection.close()
    assert type(error) is hawdb.exceptions.ParseError
    # The failed construction is neither chained to it nor left in a cycle.
    assert error.__context__ is None
    assert unreachable == 0


def test_commit_publishes_and_rollback_discards(connect):
    connection = connect()
    assert not connection.autocommit
    cursor = connection.cursor()
    cursor.execute(CREATE)
    cursor.execute(INSERT, [1, "kept"])
    connection.commit()
    cursor.execute(INSERT, [2, "dropped"])
    cursor.execute("CREATE TABLE scratch (id BIGINT PRIMARY KEY)")
    assert ids(connection) == [1, 2]
    connection.rollback()
    assert ids(connection) == [1]
    with pytest.raises(hawdb.exceptions.SemanticError):
        cursor.execute("SELECT id FROM scratch")
    connection.rollback()
    connection.commit()  # nothing is open, so nothing happens
    assert ids(connection) == [1]


def test_failed_execute_keeps_earlier_statements_staged(connect):
    connection = connect()
    cursor = connection.cursor()
    cursor.execute(CREATE)
    cursor.execute(INSERT, [1, "staged"])
    with pytest.raises(hawdb.exceptions.SemanticError):
        cursor.execute("SELECT id FROM missing")
    with pytest.raises(hawdb.exceptions.ExecutionError, match="duplicate primary key"):
        cursor.execute("INSERT INTO items (id, name) VALUES (2, 'b'), (1, 'dup')")
    connection.commit()
    assert ids(connection) == [1]


def test_failed_executemany_aborts_until_rollback(connect):
    connection = connect()
    cursor = connection.cursor()
    cursor.execute(CREATE)
    connection.commit()
    refused = [
        lambda: cursor.execute(INSERT, [4, "d"]),
        lambda: cursor.executemany(INSERT, [(4, "d")]),
        connection.commit,
    ]
    # Engine, value and row-shape failures inside the batch.
    for rows, error, pep in [
        ([(2, "b"), (2, "duplicate")], hawdb.exceptions.ExecutionError,
         dbapi.IntegrityError),
        ([(2, "b"), (3, object())], TypeError, dbapi.ProgrammingError),
        ([(2, "b"), "not a row"], TypeError, dbapi.ProgrammingError),
    ]:
        cursor.execute(INSERT, [1, "before the batch"])
        with pytest.raises(error) as caught:
            cursor.executemany(INSERT, rows)
        assert isinstance(caught.value, pep)
        for call in refused:
            with pytest.raises(dbapi.OperationalError, match="rollback"):
                call()
        connection.rollback()
        # Nothing staged before the failed batch survives.
        assert ids(connection) == []
    cursor.execute(INSERT, [5, "after"])
    connection.commit()
    assert ids(connection) == [5]


def test_close_rolls_back_and_commit_survives_reopen(tmp_path):
    path = tmp_path / "db"
    connection = hawdb.connect(path)
    cursor = connection.cursor()
    cursor.execute(CREATE)
    cursor.execute(INSERT, [1, "committed"])
    connection.commit()
    cursor.execute(INSERT, [2, "uncommitted"])
    connection.close()
    connection.close()
    with hawdb.connect(path) as connection:
        assert ids(connection) == [1]


def test_context_manager_commits_or_rolls_back_then_closes(tmp_path):
    path = tmp_path / "db"
    with hawdb.connect(path) as connection:
        connection.cursor().execute(CREATE)
        connection.cursor().execute(INSERT, [1, "kept"])
    with pytest.raises(dbapi.InterfaceError):
        connection.cursor()
    with pytest.raises(ValueError, match="boom"):
        with hawdb.connect(path) as connection:
            connection.cursor().execute(INSERT, [2, "lost"])
            raise ValueError("boom")
    # An error leaving an aborted block propagates unchanged.
    with pytest.raises(TypeError):
        with hawdb.connect(path) as connection:
            connection.cursor().executemany(INSERT, [(3, object())])
    # A clean exit refuses to commit the work a failed batch discarded.
    with pytest.raises(dbapi.OperationalError):
        with hawdb.connect(path) as connection:
            cursor = connection.cursor()
            cursor.execute(INSERT, [4, "lost"])
            try:
                cursor.executemany(INSERT, [(5, object())])
            except TypeError:
                pass
    with pytest.raises(dbapi.InterfaceError):
        connection.cursor()
    with hawdb.connect(path) as connection:
        assert ids(connection) == [1]


def test_autocommit_runs_each_statement_on_its_own():
    with hawdb.connect(autocommit=True) as connection:
        assert connection.autocommit
        cursor = connection.cursor()
        cursor.execute(CREATE)
        cursor.execute(INSERT, [1, "one"])
        connection.rollback()
        assert ids(connection) == [1]
        with pytest.raises(hawdb.exceptions.ExecutionError):
            cursor.executemany(INSERT, [(2, "b"), (3, "c"), (1, "duplicate")])
        # One engine transaction, not a loop of autocommits: no row survived.
        assert ids(connection) == [1]
        assert cursor.executemany(INSERT, [(2, "b"), [3, "c"]]) is cursor
        assert (cursor.description, cursor.rowcount, cursor.fetchall()) == (None, -1, [])
        connection.commit()
        assert ids(connection) == [1, 2, 3]


def test_autocommit_changes_between_transactions(connection):
    cursor = connection.cursor()
    cursor.execute(CREATE)
    with pytest.raises(dbapi.ProgrammingError, match="between transactions"):
        connection.autocommit = True
    connection.commit()
    connection.autocommit = True
    cursor.execute(INSERT, [1, "one"])
    connection.rollback()  # nothing is open in autocommit
    connection.autocommit = False
    cursor.execute(INSERT, [2, "two"])
    connection.rollback()
    assert ids(connection) == [1]
    with pytest.raises(TypeError):
        cursor.executemany(INSERT, [(3, object())])
    # An aborted connection is still in its transaction until rollback().
    with pytest.raises(dbapi.ProgrammingError, match="between transactions"):
        connection.autocommit = True
    connection.rollback()
    connection.autocommit = True
    assert connection.autocommit


def test_executemany_stages_in_the_connection_transaction(connection):
    cursor = connection.cursor()
    cursor.execute(CREATE)
    connection.commit()
    cursor.executemany(INSERT, [(1, "a"), [2, "b"]])
    cursor.executemany(INSERT, [])
    assert ids(connection) == [1, 2]
    connection.rollback()
    assert ids(connection) == []
    cursor.executemany(INSERT, ((3, "c"),))
    connection.commit()
    assert ids(connection) == [3]


@pytest.mark.parametrize(
    "operation,rows",
    [
        (INSERT, "12"),
        (INSERT, bytearray(b"12")),
        (INSERT, {"id": 1}),
        (INSERT, None),
        (INSERT.encode(), [(2, "b")]),
        (None, [(2, "b")]),
    ],
)
def test_wrong_batch_arguments_leave_the_transaction_open(connection, operation, rows):
    cursor = connection.cursor()
    cursor.execute(CREATE)
    cursor.execute(INSERT, [1, "staged"])
    with pytest.raises(TypeError) as caught:
        cursor.executemany(operation, rows)
    assert isinstance(caught.value, dbapi.ProgrammingError)
    connection.commit()
    assert ids(connection) == [1]


def test_aborted_connection_still_closes(connection):
    cursor = connection.cursor()
    cursor.execute(CREATE)
    with pytest.raises(TypeError):
        cursor.executemany(INSERT, [(1, object())])
    connection.close()
    with pytest.raises(dbapi.InterfaceError):
        connection.rollback()


def test_read_only_connection_runs_in_autocommit(tmp_path):
    path = tmp_path / "db"
    with hawdb.connect(path) as connection:
        connection.cursor().execute(CREATE)
        connection.cursor().execute(INSERT, [1, "one"])
    with hawdb.connect(path, True) as connection:
        assert connection.autocommit
        connection.autocommit = True
        with pytest.raises(dbapi.NotSupportedError, match="read-only"):
            connection.autocommit = False
        assert ids(connection) == [1]
        connection.commit()
        with pytest.raises(hawdb.exceptions.ExecutionError, match="read-only"):
            connection.cursor().execute(INSERT, [2, "two"])
        connection.rollback()


def test_branch_commands_need_an_autocommit_connection(tmp_path):
    path = tmp_path / "db"
    with hawdb.connect(path) as connection:
        with pytest.raises(hawdb.exceptions.BranchError, match="explicit transaction"):
            connection.cursor().execute("USE BRANCH main")
    with hawdb.connect(path, autocommit=True) as connection:
        connection.cursor().execute("USE BRANCH main")


def test_closed_connection_and_cursor_raise_interface_error(connection):
    with connection.cursor() as cursor:
        cursor.execute(CREATE)
    cursor.close()
    for call in [lambda: cursor.execute(CREATE), cursor.fetchone]:
        with pytest.raises(dbapi.InterfaceError, match="cursor is closed"):
            call()
    other = connection.cursor()
    connection.close()
    connection.close()
    calls = [
        connection.cursor, connection.commit, connection.rollback,
        lambda: setattr(connection, "autocommit", True),
        lambda: other.execute(CREATE), lambda: other.executemany(INSERT, []),
        other.fetchall,
    ]
    for call in calls:
        with pytest.raises(dbapi.InterfaceError, match="connection is closed"):
            call()


def test_connection_stays_on_its_thread(connection):
    cursor = connection.cursor()
    calls = [
        connection.cursor, connection.commit, connection.rollback,
        connection.close, lambda: cursor.execute(CREATE),
        lambda: setattr(connection, "autocommit", True),
    ]
    errors = []

    def use_elsewhere():
        for call in calls:
            try:
                call()
            except dbapi.ProgrammingError as error:
                errors.append(error)

    thread = threading.Thread(target=use_elsewhere)
    thread.start()
    thread.join()
    assert len(errors) == len(calls)
    cursor.execute(CREATE)


def test_a_thread_that_reuses_the_owner_ident_is_refused():
    opened = []

    def open_and_close():
        connection = hawdb.connect()
        connection.close()
        opened.append(connection)

    owner = threading.Thread(target=open_and_close)
    owner.start()
    owner.join()
    connection = opened.pop()
    errors = []

    def use():
        try:
            connection.cursor()
        except dbapi.Error as error:
            errors.append(error)

    # Idents are reused once their thread ends; try until one is.
    for _ in range(20):
        user = threading.Thread(target=use)
        user.start()
        user.join()
        if user.ident == owner.ident:
            break
    else:
        pytest.skip("no new thread reused the owner's ident")
    # A guard keyed on the ident would let it through to "connection is closed".
    assert all(isinstance(error, dbapi.ProgrammingError) for error in errors)


@pytest.mark.filterwarnings("ignore:pandas only supports SQLAlchemy:UserWarning")
def test_pandas_read_sql(connection):
    pandas = pytest.importorskip("pandas")
    cursor = connection.cursor()
    cursor.execute(CREATE)
    cursor.executemany(INSERT, [(1, "a"), (2, "b")])
    frame = pandas.read_sql(
        "SELECT id, name FROM items WHERE id >= $1", connection, params=[2]
    )
    assert frame.to_dict("records") == [{"id": 2, "name": "b"}]


def test_cursors_return_sql_timestamps_as_datetimes(connection):
    utc = datetime.timezone.utc
    plus_two = datetime.timezone(datetime.timedelta(hours=2))
    cursor = connection.cursor()
    cursor.execute(
        "CREATE TABLE stamps (id BIGINT PRIMARY KEY, at TIMESTAMP, seen TIMESTAMPTZ,"
        " label TEXT)"
    )
    cursor.executemany(
        "INSERT INTO stamps (id, at, seen, label) VALUES ($1, $2, $3, $4)",
        [
            (
                1,
                datetime.datetime(2026, 11, 5, 12, 0, 0, 654321),
                datetime.datetime(2026, 11, 5, 14, 0, 0, 1, tzinfo=plus_two),
                "a",
            ),
            (2, None, None, "b"),
        ],
    )
    cursor.execute("SELECT at, seen, label FROM stamps ORDER BY id")
    first, second = cursor.fetchall()
    assert first[0] == datetime.datetime(2026, 11, 5, 12, 0, 0, 654321)
    assert first[0].tzinfo is None
    assert first[1] == datetime.datetime(2026, 11, 5, 12, 0, 0, 1, tzinfo=utc)
    assert first[1].tzinfo is utc
    assert second == (None, None, "b")
    at_code, seen_code, label_code = (column[1] for column in cursor.description)
    assert at_code == dbapi.DATETIME and seen_code == dbapi.DATETIME
    assert label_code != dbapi.DATETIME
    # Round trip: a returned value binds back to the same row.
    cursor.execute("SELECT id FROM stamps WHERE seen = $1", [first[1]])
    assert cursor.fetchall() == [(1,)]
    # Strings that look like tagged dicts are left alone; only values convert.
    cursor.execute("SELECT label FROM stamps WHERE id = $1", [1])
    assert cursor.fetchone() == ("a",)
    connection.commit()


def test_cursor_timestamp_conversion_keeps_unrepresentable_values():
    assert dbapi._sql_value({"$localdatetime": "+12345-01-01T00:00:00"}) == {
        "$localdatetime": "+12345-01-01T00:00:00"
    }
    assert dbapi._sql_value({"$datetime": "2026-01-01T00:00:00.1234567Z"}) == {
        "$datetime": "2026-01-01T00:00:00.1234567Z"
    }
    assert dbapi._sql_value({"$date": "2026-01-01"}) == {"$date": "2026-01-01"}
    assert dbapi._sql_value({"$localdatetime": "2026-01-01T00:00:00Z"}) == {
        "$localdatetime": "2026-01-01T00:00:00Z"
    }
    assert dbapi._sql_value({"a": 1, "b": 2}) == {"a": 1, "b": 2}
    assert dbapi._sql_value(
        {"$datetime": "2026-01-01T00:00:00+02:00"}
    ) == datetime.datetime(2025, 12, 31, 22, tzinfo=datetime.timezone.utc)
    # Offset digits are not fractional digits: six fractional digits plus an
    # offset are still exact in Python.
    assert dbapi._sql_value(
        {"$datetime": "2026-01-01T00:00:00.123456+02:00"}
    ) == datetime.datetime(
        2025, 12, 31, 22, 0, 0, 123456, tzinfo=datetime.timezone.utc
    )
    assert dbapi._sql_value({"$datetime": "2026-01-01T00:00:00.1234567+02:00"}) == {
        "$datetime": "2026-01-01T00:00:00.1234567+02:00"
    }


def test_temporal_constructors_follow_pep_249():
    utc = datetime.timezone.utc
    assert dbapi.Date is datetime.date and dbapi.Time is datetime.time
    assert dbapi.Timestamp is datetime.datetime
    assert dbapi.Timestamp(2026, 11, 14, 3, 4, 5) == datetime.datetime(
        2026, 11, 14, 3, 4, 5
    )
    stamp = dbapi.TimestampFromTicks(TICKS)
    assert stamp == datetime.datetime(2026, 11, 14, 0, 0, 0, 250000, tzinfo=utc)
    assert stamp.tzinfo is utc
    assert dbapi.TimestampFromTicks(0) == datetime.datetime(1970, 1, 1, tzinfo=utc)
    # Instants before 1970 work on every platform, unlike fromtimestamp().
    assert dbapi.TimestampFromTicks(-1.5) == datetime.datetime(
        1969, 12, 31, 23, 59, 58, 500000, tzinfo=utc
    )
    date, moment = dbapi.DateFromTicks(TICKS), dbapi.TimeFromTicks(TICKS)
    assert type(date) is datetime.date and date == datetime.date(2026, 11, 14)
    assert moment == datetime.time(0, 0, 0, 250000) and moment.tzinfo is None
    assert dbapi.DateFromTicks(-1) == datetime.date(1969, 12, 31)
    assert dbapi.TimeFromTicks(-1) == datetime.time(23, 59, 59)

    class Day:  # an integer that timedelta refuses, such as numpy.int64
        def __index__(self):
            return 86_400

    assert dbapi.DateFromTicks(Day()) == datetime.date(1970, 1, 2)
    with pytest.raises(TypeError):
        dbapi.TimestampFromTicks("0")
    with pytest.raises(OverflowError):
        dbapi.TimestampFromTicks(1e300)


@pytest.mark.skipif(not hasattr(time, "tzset"), reason="time.tzset is POSIX-only")
def test_from_ticks_constructors_ignore_the_local_time_zone(monkeypatch):
    # A POSIX TZ string needs no tz database: "XYZ+8" is eight hours behind
    # UTC, where TICKS is still 2026-11-13.
    monkeypatch.setenv("TZ", "XYZ+8")
    time.tzset()
    try:
        assert time.localtime(TICKS).tm_mday == 13
        assert dbapi.TimestampFromTicks(TICKS) == datetime.datetime(
            2026, 11, 14, 0, 0, 0, 250000, tzinfo=datetime.timezone.utc
        )
        assert dbapi.DateFromTicks(TICKS) == datetime.date(2026, 11, 14)
        assert dbapi.TimeFromTicks(TICKS) == datetime.time(0, 0, 0, 250000)
    finally:
        monkeypatch.undo()
        time.tzset()


@pytest.mark.parametrize("autocommit", [False, True])
def test_temporal_constructors_bind_as_sql_timestamps(connection, autocommit):
    utc = datetime.timezone.utc
    connection.autocommit = autocommit
    cursor = connection.cursor()
    cursor.execute(
        "CREATE TABLE ticks (id BIGINT PRIMARY KEY, at TIMESTAMP, seen TIMESTAMPTZ)"
    )
    insert = "INSERT INTO ticks (id, at, seen) VALUES ($1, $2, $3)"
    stamp = dbapi.TimestampFromTicks(TICKS)
    wall = dbapi.Timestamp(2026, 11, 14, 3, 4, 5, 678901)
    cursor.execute(insert, [1, stamp, stamp])
    cursor.execute(insert, [2, wall, wall])
    # An aware value stores its UTC wall-clock time in a TIMESTAMP column,
    # and a naive one is read as UTC in a TIMESTAMPTZ column.
    cursor.execute("SELECT at, seen FROM ticks ORDER BY id")
    assert cursor.fetchall() == [
        (stamp.replace(tzinfo=None), stamp),
        (wall, wall.replace(tzinfo=utc)),
    ]
    cursor.execute("SELECT id FROM ticks WHERE seen = $1", [stamp])
    assert cursor.fetchall() == [(1,)]
    cursor.execute("SELECT id FROM ticks WHERE at = $1", [stamp.replace(tzinfo=None)])
    assert cursor.fetchall() == [(1,)]
    with pytest.raises(dbapi.ProgrammingError, match="incompatible"):
        cursor.execute("SELECT id FROM ticks WHERE at = $1", [stamp])
    # SQL has no DATE or TIME values.
    for value in (
        dbapi.Date(2026, 11, 14),
        dbapi.Time(3, 4, 5),
        dbapi.DateFromTicks(TICKS),
        dbapi.TimeFromTicks(TICKS),
    ):
        with pytest.raises(dbapi.ProgrammingError, match="DATE, TIME") as caught:
            cursor.execute("INSERT INTO ticks (id, at) VALUES ($1, $2)", [3, value])
        assert isinstance(caught.value, hawdb.exceptions.SemanticError)
    # The refusals staged nothing, and in a transaction they left it usable.
    connection.commit()
    cursor.execute("SELECT count(*) FROM ticks")
    assert cursor.fetchone() == (2,)
