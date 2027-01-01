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

import os
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple, Union

# Optional packages, imported at run time only by the QueryResult methods
# that return their types.
import pandas
import polars
import pyarrow

from hawdb import exceptions as exceptions

__version__: str

class QueryCounters:
    """How many write operations one Cypher statement executed.

    Counts write operations executed, not data changed: ``SET n.p = v`` counts
    1 in ``properties_set`` even when ``n.p`` already equals ``v``. A read-only
    statement or one whose pattern matched nothing reports all zeros, but
    ``properties_set == 0`` does not imply that nothing matched. SQL
    statements and ``Transaction.commit()`` report all zeros.
    ``labels_removed``, ``indexes_removed`` and ``constraints_removed`` stay 0
    until the Cypher dialect parses ``REMOVE`` and ``DROP``.
    """

    @property
    def nodes_created(self) -> int: ...
    @property
    def nodes_deleted(self) -> int: ...
    @property
    def relationships_created(self) -> int: ...
    @property
    def relationships_deleted(self) -> int: ...
    @property
    def properties_set(self) -> int: ...
    @property
    def labels_added(self) -> int: ...
    @property
    def labels_removed(self) -> int: ...
    @property
    def indexes_added(self) -> int: ...
    @property
    def indexes_removed(self) -> int: ...
    @property
    def constraints_added(self) -> int: ...
    @property
    def constraints_removed(self) -> int: ...
    def contains_updates(self) -> bool:
        """Whether the statement executed any write counted here."""

class QueryResult:
    """Rows of one statement result, converted to Python as they are fetched.

    Each fetch returns new objects that the result does not keep.
    """

    @property
    def columns(self) -> List[str]: ...
    @property
    def row_count(self) -> int: ...
    @property
    def affected_rows(self) -> Optional[int]:
        """Rows changed by a SQL INSERT, UPDATE or DELETE; None otherwise."""
    @property
    def counters(self) -> QueryCounters:
        """Write operations the Cypher statement executed; all zero for reads."""
    def fetchone(self) -> Optional[Dict[str, Any]]: ...
    def fetchmany(self, size: int = 1) -> List[Dict[str, Any]]: ...
    def fetchall(self) -> List[Dict[str, Any]]: ...
    def fetchmany_tuples(self, size: int = 1) -> List[Tuple[Any, ...]]:
        """Up to ``size`` rows from the shared cursor, as tuples in column order."""
    def to_arrow(self) -> pyarrow.Table:
        """Every row as a ``pyarrow.Table``, without moving the cursor.

        Needs ``hawdb[arrow]``. Column types come from the values; a column
        that mixes kinds of values raises ``TypeError``.
        """
    def to_pandas(self) -> pandas.DataFrame:
        """``to_arrow().to_pandas()`` with exact integers; needs ``hawdb[pandas]``.

        Integer columns use pandas' nullable ``Int64`` dtype, and integers in
        nested values stay Python integers.
        """
    def to_polars(self) -> polars.DataFrame:
        """``polars.from_arrow(to_arrow())``; needs ``hawdb[polars]``.

        A column that needs ``decimal256``, which Polars cannot import,
        raises ``TypeError``.
        """
    def _first_non_null(self, column: int) -> Any: ...
    def _repr_html_(self) -> str: ...
    def _display_rows(
        self, start: int = 0, stop: Optional[int] = None
    ) -> List[Dict[str, Any]]: ...
    def __len__(self) -> int: ...
    def __iter__(self) -> "QueryResult": ...
    def __next__(self) -> Dict[str, Any]: ...

class Database:
    """An open HawDB database."""

    def __init__(
        self, path: Optional[Union[str, "os.PathLike[str]"]] = None, read_only: bool = False,
        *, max_read_result_rows: Optional[int] = None,
        max_read_result_payload_bytes: Optional[int] = None,
        namespace_durability_anchor: Optional[Union[str, "os.PathLike[str]"]] = None,
        release_mapped_pages_after_search: bool = False,
        storage_upgrade_policy: Optional[str] = None,
        upgrade_backup_dir: Optional[Union[str, "os.PathLike[str]"]] = None,
    ) -> None: ...
    @property
    def path(self) -> Optional[str]: ...
    @property
    def is_open(self) -> bool: ...
    def execute(
        self, cypher: str, params: Optional[Dict[str, Any]] = None
    ) -> QueryResult: ...
    def explain(
        self, cypher: str, params: Optional[Dict[str, Any]] = None
    ) -> str: ...
    def execute_sql(
        self, sql: str, params: Optional[List[Any]] = None
    ) -> QueryResult:
        """Admitted like `execute`: a saturated runtime raises AdmissionError."""
    def executemany(self, cypher: str, rows: Sequence[Dict[str, Any]]) -> None: ...
    def executemany_sql(self, sql: str, rows: Sequence[Sequence[Any]]) -> None: ...
    def execute_retained(
        self, cypher: str, params: Optional[Dict[str, Any]] = None,
        *, options: Optional["RetainedOptions"] = None,
    ) -> "RetainedCursor": ...
    def retained_snapshot_copy(self) -> Optional[Dict[str, int]]: ...
    def execute_retained_node(
        self, cypher: str, params: Optional[Dict[str, Any]] = None,
        *, options: Optional["RetainedOptions"] = None,
    ) -> "RetainedNodeCursor": ...
    def transaction(self) -> "Transaction": ...
    def read_transaction(self) -> "ReadTransaction": ...
    def checkpoint(self) -> None:
        """Blocks until a checkpoint of the committed state is durable."""
    def settle_pending_schema_checkpoints(self) -> bool:
        """Publishes a pending schema checkpoint now; False when none is pending."""
    def create_vector_index(
        self,
        name: str,
        directory: Union[str, "os.PathLike[str]"],
        *,
        table: str,
        column: Optional[str] = None,
        property: Optional[str] = None,
        distance: str = "cosine",
        backend: str = "diskann",
        max_idle_commits: int = 100,
        memory_bytes: Optional[int] = None,
        max_documents: Optional[int] = None,
        max_generation_bytes: Optional[int] = None,
        max_degree: int = 32,
        build_beam: int = 128,
        alpha_milli: int = 1200,
        bit_width: int = 4,
        segment_rows: int = 1024,
        transform_seed: int = 0,
    ) -> "VectorIndex": ...
    def open_vector_index(
        self,
        name: str,
        directory: Union[str, "os.PathLike[str]"],
        *,
        memory_bytes: Optional[int] = None,
    ) -> "VectorIndex":
        """Reopens a vector index within ``memory_bytes`` (default 64 MiB).

        The open index keeps its segment descriptors resident. At 100,000
        rows of 768 dimensions with a BIGINT primary key they needed about
        164 MB, so the default is enough for roughly 40,000 such rows.
        """
    def vector_index_status(self, name: str) -> Dict[str, Any]: ...
    def unregister_vector_index(self, name: str) -> None: ...
    def catch_up_vector_index(
        self,
        index: "VectorIndex",
        *,
        distance: Optional[str] = None,
        backend: Optional[str] = None,
        memory_bytes: Optional[int] = None,
        max_documents: Optional[int] = None,
        max_generation_bytes: Optional[int] = None,
        max_degree: Optional[int] = None,
        build_beam: Optional[int] = None,
        alpha_milli: Optional[int] = None,
        bit_width: Optional[int] = None,
        segment_rows: Optional[int] = None,
        transform_seed: Optional[int] = None,
    ) -> Dict[str, Any]: ...
    def rebuild_vector_index(
        self,
        index: "VectorIndex",
        *,
        distance: Optional[str] = None,
        backend: Optional[str] = None,
        memory_bytes: Optional[int] = None,
        max_documents: Optional[int] = None,
        max_generation_bytes: Optional[int] = None,
        max_degree: Optional[int] = None,
        build_beam: Optional[int] = None,
        alpha_milli: Optional[int] = None,
        bit_width: Optional[int] = None,
        segment_rows: Optional[int] = None,
        transform_seed: Optional[int] = None,
    ) -> None: ...
    def vector_search(
        self,
        index: "VectorIndex",
        embedding: Sequence[float],
        *,
        top_k: int = 10,
        candidates: int = 64,
        permit_memory_bytes: int = 67_108_864,
        permit_result_bytes: int = 1_048_576,
    ) -> List[Dict[str, Any]]: ...
    def query_vector_index(
        self,
        index: "VectorIndex",
        cypher: str,
        params: Optional[Dict[str, Any]] = None,
        *,
        permit_memory_bytes: int = 67_108_864,
        permit_result_bytes: int = 1_048_576,
        index_working_bytes: int = 16_777_216,
        index_result_bytes: int = 262_144,
    ) -> List[Dict[str, Any]]: ...
    def query_vector_index_sql(
        self,
        index: "VectorIndex",
        sql: str,
        params: Optional[List[Any]] = None,
        *,
        permit_memory_bytes: int = 67_108_864,
        permit_result_bytes: int = 1_048_576,
        index_working_bytes: int = 16_777_216,
        index_result_bytes: int = 262_144,
    ) -> List[Dict[str, Any]]: ...
    def build_search_projection(
        self, *, max_rows: Optional[int] = None
    ) -> "SearchProjection": ...
    def rebuild_search_projection(
        self, projection: "SearchProjection", *, max_rows: Optional[int] = None
    ) -> Dict[str, Any]: ...
    def fulltext_search(
        self,
        query_text: str,
        *,
        limit: int = 10,
        offset: int = 0,
        metadata_filters: Optional[Dict[str, str]] = None,
    ) -> List[Dict[str, Any]]: ...
    def hybrid_search(
        self,
        query_text: str = "",
        query_embedding: Optional[Sequence[float]] = None,
        *,
        mode: str = "hybrid",
        limit: int = 10,
        offset: int = 0,
        rank_window: Optional[int] = None,
        vector_weight: float = 1.0,
        text_weight: float = 1.0,
        metadata_filters: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]: ...
    def retrieve_knowledge(
        self,
        query_text: str = "",
        query_embedding: Optional[Sequence[float]] = None,
        *,
        limit: int = 10,
        offset: int = 0,
        rank_window: Optional[int] = None,
        vector_weight: float = 1.0,
        text_weight: float = 1.0,
        metadata_filters: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]: ...
    def close(self) -> None: ...
    def __enter__(self) -> "Database": ...
    def __exit__(self, *args: object) -> bool: ...

class VectorIndex:
    """An open persistent vector index handle backed by a registered consumer."""

    @property
    def name(self) -> str: ...
    @property
    def directory(self) -> str: ...
    @property
    def is_open(self) -> bool: ...
    @property
    def document_count(self) -> int: ...
    @property
    def source_epoch(self) -> Optional[int]: ...
    @property
    def dimension(self) -> Optional[int]: ...
    @property
    def distance(self) -> Optional[str]: ...
    @property
    def backend(self) -> Optional[str]: ...
    @property
    def target_kind(self) -> Optional[str]: ...
    @property
    def target_table(self) -> Optional[str]: ...
    @property
    def target_field(self) -> Optional[str]: ...
    def close(self) -> None: ...
    def __enter__(self) -> "VectorIndex": ...
    def __exit__(self, *args: object) -> bool: ...

class SearchProjection:
    """An in-memory search projection over canonical graph nodes."""

    def __init__(self) -> None: ...
    @property
    def is_open(self) -> bool: ...
    @property
    def document_count(self) -> int: ...
    def upsert_document(
        self,
        id: str,
        title: str,
        content: str,
        *,
        embedding: Optional[Sequence[float]] = None,
        metadata: Optional[Dict[str, str]] = None,
    ) -> None: ...
    def search(
        self,
        query_text: str = "",
        query_embedding: Optional[Sequence[float]] = None,
        *,
        mode: str = "hybrid",
        limit: int = 10,
        offset: int = 0,
        rank_window: Optional[int] = None,
        vector_weight: float = 1.0,
        text_weight: float = 1.0,
        metadata_filters: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]: ...
    def close(self) -> None: ...
    def __enter__(self) -> "SearchProjection": ...
    def __exit__(self, *args: object) -> bool: ...

class Transaction:
    """An open multi-statement transaction on a Database."""

    def execute(
        self, cypher: str, params: Optional[Dict[str, Any]] = None
    ) -> QueryResult: ...
    def execute_sql(
        self, sql: str, params: Optional[List[Any]] = None
    ) -> QueryResult:
        """Admitted like `Database.execute_sql`; a refusal leaves the transaction open."""
    def executemany(self, cypher: str, rows: Sequence[Dict[str, Any]]) -> None: ...
    def executemany_sql(self, sql: str, rows: Sequence[Sequence[Any]]) -> None: ...
    def commit(self) -> QueryResult: ...
    def rollback(self) -> None: ...
    def __enter__(self) -> "Transaction": ...
    def __exit__(self, *args: object) -> bool: ...

class ReadTransaction:
    """A stable read-only scope on a Database."""

    def execute(
        self, cypher: str, params: Optional[Dict[str, Any]] = None
    ) -> QueryResult: ...
    def execute_sql(
        self, sql: str, params: Optional[List[Any]] = None
    ) -> QueryResult: ...
    def close(self) -> None: ...
    def __enter__(self) -> "ReadTransaction": ...
    def __exit__(self, *args: object) -> bool: ...

def open(
    path: Optional[Union[str, "os.PathLike[str]"]] = None, read_only: bool = False,
    *, max_read_result_rows: Optional[int] = None,
    max_read_result_payload_bytes: Optional[int] = None,
    namespace_durability_anchor: Optional[Union[str, "os.PathLike[str]"]] = None,
    release_mapped_pages_after_search: bool = False,
    storage_upgrade_policy: Optional[str] = None,
    upgrade_backup_dir: Optional[Union[str, "os.PathLike[str]"]] = None,
) -> Database:
    """Open a database. `max_read_result_payload_bytes=None` keeps the 64 MiB
    default, which is also the admitted runtime result budget; it never removes
    the ceiling or falls back to the runtime's 16 MiB profile default."""
def capabilities() -> Mapping[str, bool]:
    """Engine capabilities compiled into this extension (read-only)."""

class RetainedNodeCursor:
    def next_node(self) -> Optional["RetainedNodeView"]: ...
    def close(self) -> None: ...
    @property
    def status(self) -> str: ...
    @property
    def access_path(self) -> str: ...
    def __iter__(self) -> "RetainedNodeCursor": ...
    def __next__(self) -> "RetainedNodeView": ...

class RetainedNodeView:
    """Immutable byte/scalar fields support read-only memoryview."""
    def field(self, name: str) -> Optional["RetainedNodeView"]: ...
    def item(self, index: int) -> "RetainedNodeView": ...
    def scalar_copy(self) -> Any: ...
    def retain(self) -> "RetainedNodeView": ...
    def close(self) -> None: ...
    @property
    def kind(self) -> str: ...
    @property
    def status(self) -> str: ...

class RetainedOptions:
    def __init__(self, *, batch_rows: Optional[int] = None,
                 batch_bytes: Optional[int] = None, outstanding_batches: Optional[int] = None,
                 require_source_reuse: bool = False, writable: bool = False,
                 max_result_rows: Optional[int] = None) -> None: ...

class RetainedCursor:
    def __arrow_c_schema__(self) -> Any: ...
    def __arrow_c_stream__(self, requested_schema: Optional[Any] = None) -> Any: ...
    @property
    def status(self) -> str: ...
    @property
    def column_count(self) -> int: ...
    def next_batch(self) -> Optional["RetainedBatch"]: ...
    def close(self) -> None: ...
    def schema_copy(self) -> List[Dict[str, Any]]: ...
    def profile_copy(self) -> Dict[str, Any]: ...
    def __iter__(self) -> "RetainedCursor": ...
    def __next__(self) -> "RetainedBatch": ...

class RetainedBatch:
    def __arrow_c_schema__(self) -> Any: ...
    def __arrow_c_array__(self, requested_schema: Optional[Any] = None) -> tuple[Any, Any]: ...
    @property
    def row_count(self) -> int: ...
    @property
    def physical_rows(self) -> int: ...
    @property
    def column_count(self) -> int: ...
    @property
    def status(self) -> str: ...
    def close(self) -> None: ...
    def retain(self) -> "RetainedBatch": ...
    def column(self, index: int, *, writable: bool = False, dtype: Optional[str] = None) -> "RetainedBuffer": ...
    def selection(self) -> "RetainedBuffer": ...
    def value_copy(self, column: int, row: int) -> Any: ...

class RetainedBuffer:
    @property
    def row_count(self) -> int: ...
    @property
    def physical_rows(self) -> int: ...
    @property
    def status(self) -> str: ...
    def close(self) -> None: ...
    def retain(self) -> "RetainedBuffer": ...
    def selection(self) -> "RetainedBuffer": ...
    def validity(self) -> Optional["RetainedBuffer"]: ...
    def provenance_copy(self) -> Dict[str, int]: ...

def probe_storage(path: Union[str, "os.PathLike[str]"]) -> Dict[str, Any]:
    """Inspect a HawDB storage directory using read-only file access only."""

def upgrade_status(
    path: Union[str, "os.PathLike[str]"],
    backup_dir: Optional[Union[str, "os.PathLike[str]"]] = None,
) -> Dict[str, Any]:
    """Read-only pre-upgrade inspection built on `probe_storage`."""

def restore_upgrade_backup(
    backup_path: Union[str, "os.PathLike[str]"],
    destination: Union[str, "os.PathLike[str]"],
) -> Dict[str, Any]:
    """Restore a verified pre-upgrade backup and run a read-only scrub pass."""

class ConcurrentDatabase:
    """A thread-safe HawDB handle supporting concurrent transactions from multiple threads."""

    def __init__(
        self,
        path: Optional[Union[str, "os.PathLike[str]"]] = None,
        read_only: bool = False,
        *,
        max_read_result_rows: Optional[int] = None,
        max_read_result_payload_bytes: Optional[int] = None,
        namespace_durability_anchor: Optional[Union[str, "os.PathLike[str]"]] = None,
        release_mapped_pages_after_search: bool = False,
        storage_upgrade_policy: Optional[str] = None,
        upgrade_backup_dir: Optional[Union[str, "os.PathLike[str]"]] = None,
    ) -> None: ...
    @property
    def path(self) -> Optional[str]: ...
    @property
    def is_open(self) -> bool: ...
    def commit_epoch(self) -> int: ...
    def execute(
        self, cypher: str, params: Optional[Mapping[str, Any]] = None
    ) -> QueryResult: ...
    def execute_sql(
        self, sql: str, params: Optional[List[Any]] = None
    ) -> QueryResult: ...
    def transaction(
        self,
        *,
        mode: str = "pessimistic",
        lock_timeout_ms: Optional[int] = None,
        isolation: Optional[str] = None,
    ) -> "ConcurrentTransaction": ...
    def read_transaction(self) -> "ConcurrentReadTransaction": ...
    def checkpoint(self) -> None: ...
    def close(self) -> None: ...
    def __enter__(self) -> "ConcurrentDatabase": ...
    def __exit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> bool: ...

class ConcurrentTransaction:
    """A per-thread multi-statement transaction on a ``ConcurrentDatabase``."""

    @property
    def transaction_id(self) -> int: ...
    @property
    def base_commit_epoch(self) -> int: ...
    @property
    def mode(self) -> str: ...
    def execute(
        self, cypher: str, params: Optional[Mapping[str, Any]] = None
    ) -> QueryResult: ...
    def execute_sql(
        self, sql: str, params: Optional[List[Any]] = None
    ) -> QueryResult: ...
    def executemany(
        self, cypher: str, rows: Sequence[Mapping[str, Any]]
    ) -> None: ...
    def executemany_sql(
        self, sql: str, rows: Sequence[Sequence[Any]]
    ) -> None: ...
    def commit(self) -> QueryResult: ...
    def rollback(self) -> None: ...
    def __enter__(self) -> "ConcurrentTransaction": ...
    def __exit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> bool: ...

class ConcurrentReadTransaction:
    """A per-thread snapshot-pinned read-only transaction on a ``ConcurrentDatabase``."""

    def execute(
        self, cypher: str, params: Optional[Mapping[str, Any]] = None
    ) -> QueryResult: ...
    def execute_sql(
        self, sql: str, params: Optional[List[Any]] = None
    ) -> QueryResult: ...
    def close(self) -> None: ...
    def __enter__(self) -> "ConcurrentReadTransaction": ...
    def __exit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> bool: ...

def open_concurrent(
    path: Optional[Union[str, "os.PathLike[str]"]] = None,
    read_only: bool = False,
    *,
    max_read_result_rows: Optional[int] = None,
    max_read_result_payload_bytes: Optional[int] = None,
    namespace_durability_anchor: Optional[Union[str, "os.PathLike[str]"]] = None,
    release_mapped_pages_after_search: bool = False,
    storage_upgrade_policy: Optional[str] = None,
    upgrade_backup_dir: Optional[Union[str, "os.PathLike[str]"]] = None,
) -> ConcurrentDatabase:
    """Open a thread-safe ``ConcurrentDatabase`` supporting concurrent transactions."""
