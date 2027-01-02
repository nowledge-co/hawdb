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

"""HawDB Python bindings: embed the database directly from Python."""

from hawdb._hawdb import (
    ConcurrentDatabase,
    ConcurrentReadTransaction,
    ConcurrentTransaction,
    Database,
    QueryCounters,
    QueryResult,
    ReadTransaction,
    RetainedOptions,
    RetainedCursor,
    RetainedBatch,
    RetainedBuffer,
    RetainedNodeCursor,
    RetainedNodeView,
    SearchProjection,
    Transaction,
    VectorIndex,
    __version__,
    capabilities,
    open,
    open_concurrent,
    probe_storage,
    restore_upgrade_backup,
    upgrade_status,
)
from hawdb._hawdb import exceptions


def __getattr__(name):
    # `hawdb.pydantic` needs the optional extra, so it loads on first use, and
    # so do `hawdb.dbapi` and its `connect`, which `import hawdb` does not need.
    # `hawdb.magic` is deliberately absent: importing it registers IPython
    # magics, so only an explicit import or `%load_ext` may load it.
    if name in ("dbapi", "pydantic"):
        import importlib

        return importlib.import_module(f"hawdb.{name}")
    if name == "connect":
        from hawdb.dbapi import connect

        return connect
    raise AttributeError(f"module 'hawdb' has no attribute {name!r}")


def __dir__():
    return sorted({*globals(), "connect", "dbapi"})


__all__ = [
    "ConcurrentDatabase",
    "ConcurrentReadTransaction",
    "ConcurrentTransaction",
    "Database",
    "QueryCounters",
    "QueryResult",
    "ReadTransaction",
    "RetainedOptions",
    "RetainedCursor",
    "RetainedBatch",
    "RetainedBuffer",
    "RetainedNodeCursor",
    "RetainedNodeView",
    "SearchProjection",
    "Transaction",
    "VectorIndex",
    "capabilities",
    "connect",
    "exceptions",
    "open",
    "open_concurrent",
    "probe_storage",
    "restore_upgrade_backup",
    "upgrade_status",
    "__version__",
]
