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

"""The hand-written ``_hawdb.pyi`` stubs and the runtime signatures must not
drift. PyO3 publishes ``__text_signature__``, so ``inspect.signature`` reports
the real callable parameters; comparing both sides fails a binding change that
lands without the matching stub update.
"""

import ast
import inspect
from pathlib import Path

import pytest

import hawdb

STUB_PATH = Path(hawdb.__file__).with_name("_hawdb.pyi")

SIGNATURES = [
    ("open", hawdb.open),
    ("probe_storage", hawdb.probe_storage),
    ("Database.__init__", hawdb.Database),
    ("Database.execute", hawdb.Database.execute),
    ("Database.explain", hawdb.Database.explain),
    ("Database.execute_sql", hawdb.Database.execute_sql),
    ("Database.executemany", hawdb.Database.executemany),
    ("Database.executemany_sql", hawdb.Database.executemany_sql),
    ("Database.execute_retained", hawdb.Database.execute_retained),
    ("Database.retained_snapshot_copy", hawdb.Database.retained_snapshot_copy),
    ("RetainedOptions.__init__", hawdb.RetainedOptions),
    ("RetainedCursor.__arrow_c_schema__", hawdb.RetainedCursor.__arrow_c_schema__),
    ("RetainedCursor.__arrow_c_stream__", hawdb.RetainedCursor.__arrow_c_stream__),
    ("RetainedBatch.__arrow_c_schema__", hawdb.RetainedBatch.__arrow_c_schema__),
    ("RetainedBatch.__arrow_c_array__", hawdb.RetainedBatch.__arrow_c_array__),
    ("RetainedCursor.next_batch", hawdb.RetainedCursor.next_batch),
    ("RetainedCursor.schema_copy", hawdb.RetainedCursor.schema_copy),
    ("RetainedCursor.profile_copy", hawdb.RetainedCursor.profile_copy),
    ("RetainedCursor.close", hawdb.RetainedCursor.close),
    ("RetainedBatch.column", hawdb.RetainedBatch.column),
    ("RetainedBatch.selection", hawdb.RetainedBatch.selection),
    ("RetainedBatch.retain", hawdb.RetainedBatch.retain),
    ("RetainedBatch.value_copy", hawdb.RetainedBatch.value_copy),
    ("RetainedBatch.close", hawdb.RetainedBatch.close),
    ("RetainedBuffer.retain", hawdb.RetainedBuffer.retain),
    ("RetainedBuffer.selection", hawdb.RetainedBuffer.selection),
    ("RetainedBuffer.validity", hawdb.RetainedBuffer.validity),
    ("RetainedBuffer.provenance_copy", hawdb.RetainedBuffer.provenance_copy),
    ("RetainedBuffer.close", hawdb.RetainedBuffer.close),
    ("Database.transaction", hawdb.Database.transaction),
    ("Database.read_transaction", hawdb.Database.read_transaction),
    ("Database.checkpoint", hawdb.Database.checkpoint),
    (
        "Database.settle_pending_schema_checkpoints",
        hawdb.Database.settle_pending_schema_checkpoints,
    ),
    ("Database.create_vector_index", hawdb.Database.create_vector_index),
    ("Database.open_vector_index", hawdb.Database.open_vector_index),
    ("Database.vector_index_status", hawdb.Database.vector_index_status),
    ("Database.unregister_vector_index", hawdb.Database.unregister_vector_index),
    ("Database.catch_up_vector_index", hawdb.Database.catch_up_vector_index),
    ("Database.rebuild_vector_index", hawdb.Database.rebuild_vector_index),
    ("Database.vector_search", hawdb.Database.vector_search),
    ("Database.query_vector_index", hawdb.Database.query_vector_index),
    ("Database.query_vector_index_sql", hawdb.Database.query_vector_index_sql),
    ("Database.build_search_projection", hawdb.Database.build_search_projection),
    ("Database.rebuild_search_projection", hawdb.Database.rebuild_search_projection),
    ("Database.fulltext_search", hawdb.Database.fulltext_search),
    ("Database.hybrid_search", hawdb.Database.hybrid_search),
    ("Database.retrieve_knowledge", hawdb.Database.retrieve_knowledge),
    ("VectorIndex.close", hawdb.VectorIndex.close),
    ("SearchProjection.__init__", hawdb.SearchProjection),
    ("SearchProjection.upsert_document", hawdb.SearchProjection.upsert_document),
    ("SearchProjection.search", hawdb.SearchProjection.search),
    ("SearchProjection.close", hawdb.SearchProjection.close),
    ("Database.close", hawdb.Database.close),
    ("Transaction.execute", hawdb.Transaction.execute),
    ("Transaction.execute_sql", hawdb.Transaction.execute_sql),
    ("Transaction.executemany", hawdb.Transaction.executemany),
    ("Transaction.executemany_sql", hawdb.Transaction.executemany_sql),
    ("Transaction.commit", hawdb.Transaction.commit),
    ("Transaction.rollback", hawdb.Transaction.rollback),
    ("ReadTransaction.execute", hawdb.ReadTransaction.execute),
    ("ReadTransaction.execute_sql", hawdb.ReadTransaction.execute_sql),
    ("ReadTransaction.close", hawdb.ReadTransaction.close),
    ("open_concurrent", hawdb.open_concurrent),
    ("ConcurrentDatabase.__init__", hawdb.ConcurrentDatabase),
    ("ConcurrentDatabase.commit_epoch", hawdb.ConcurrentDatabase.commit_epoch),
    ("ConcurrentDatabase.execute", hawdb.ConcurrentDatabase.execute),
    ("ConcurrentDatabase.execute_sql", hawdb.ConcurrentDatabase.execute_sql),
    ("ConcurrentDatabase.transaction", hawdb.ConcurrentDatabase.transaction),
    ("ConcurrentDatabase.read_transaction", hawdb.ConcurrentDatabase.read_transaction),
    ("ConcurrentDatabase.checkpoint", hawdb.ConcurrentDatabase.checkpoint),
    ("ConcurrentDatabase.close", hawdb.ConcurrentDatabase.close),
    ("ConcurrentTransaction.execute", hawdb.ConcurrentTransaction.execute),
    ("ConcurrentTransaction.execute_sql", hawdb.ConcurrentTransaction.execute_sql),
    ("ConcurrentTransaction.executemany", hawdb.ConcurrentTransaction.executemany),
    ("ConcurrentTransaction.executemany_sql", hawdb.ConcurrentTransaction.executemany_sql),
    ("ConcurrentTransaction.commit", hawdb.ConcurrentTransaction.commit),
    ("ConcurrentTransaction.rollback", hawdb.ConcurrentTransaction.rollback),
    ("ConcurrentReadTransaction.execute", hawdb.ConcurrentReadTransaction.execute),
    (
        "ConcurrentReadTransaction.execute_sql",
        hawdb.ConcurrentReadTransaction.execute_sql,
    ),
    ("ConcurrentReadTransaction.close", hawdb.ConcurrentReadTransaction.close),
    ("QueryCounters.contains_updates", hawdb.QueryCounters.contains_updates),
    ("QueryResult.fetchone", hawdb.QueryResult.fetchone),
    ("QueryResult.fetchmany", hawdb.QueryResult.fetchmany),
    ("QueryResult.fetchall", hawdb.QueryResult.fetchall),
    ("QueryResult.fetchmany_tuples", hawdb.QueryResult.fetchmany_tuples),
    ("QueryResult.to_arrow", hawdb.QueryResult.to_arrow),
    ("QueryResult.to_pandas", hawdb.QueryResult.to_pandas),
    ("QueryResult.to_polars", hawdb.QueryResult.to_polars),
    ("QueryResult._first_non_null", hawdb.QueryResult._first_non_null),
    ("QueryResult._repr_html_", hawdb.QueryResult._repr_html_),
    ("QueryResult._display_rows", hawdb.QueryResult._display_rows),
]


def _stub_params(qualname):
    """Return the stub's parameter names and defaulted-parameter count."""
    cls_name, _, func_name = qualname.rpartition(".")
    tree = ast.parse(STUB_PATH.read_text())
    scope = tree.body
    if cls_name:
        cls = next(
            node
            for node in scope
            if isinstance(node, ast.ClassDef) and node.name == cls_name
        )
        scope = cls.body
    func = next(
        node
        for node in scope
        if isinstance(node, ast.FunctionDef) and node.name == func_name
    )
    args = func.args
    names = [
        arg.arg for arg in (*args.posonlyargs, *args.args, *args.kwonlyargs)
    ]
    defaulted = len(args.defaults) + sum(
        default is not None for default in args.kw_defaults
    )
    return names, defaulted


@pytest.mark.parametrize("qualname,obj", SIGNATURES, ids=[name for name, _ in SIGNATURES])
def test_stub_signature_matches_runtime(qualname, obj):
    stub_names, stub_defaulted = _stub_params(qualname)
    params = list(inspect.signature(obj).parameters.values())
    runtime_names = [param.name for param in params]
    runtime_defaulted = sum(
        param.default is not inspect.Parameter.empty for param in params
    )

    # Stub methods spell `self`; the runtime call signature does not.
    stub_names = [name for name in stub_names if name != "self"]
    runtime_names = [name for name in runtime_names if name != "self"]

    assert runtime_names == stub_names
    assert runtime_defaulted == stub_defaulted
