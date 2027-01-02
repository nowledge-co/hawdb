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

"""The knowledge graph of one RAGFlow dataset, in an embedded HawDB database.

RAGFlow's GraphRAG (``rag/graphrag`` in RAGFlow v0.27.3) extracts one
NetworkX subgraph per document, merges it into the dataset's graph, and keeps
the whole graph as one JSON chunk in its document engine. This store keeps that
graph in HawDB instead::

    (:Entity {name, seq, entity_type, description, source_id, attributes,
              stored_bytes})
    -[:RELATION {seq, weight, description, keywords, source_id, attributes,
                 stored_bytes}]->(:Entity)
    (:Document {doc_id, seq})
    (:RAGFlowGraph {key, version, next_seq, written, clearing, importing,
                    generation})

``name`` is the NetworkX node, which RAGFlow keys by entity name. A graph edge
is undirected, so the store keeps one relationship per pair of entities,
directed from the name that sorts first, as RAGFlow's ``get_from_to`` orders
the pair. ``source_id`` is the list of documents RAGFlow records on each node
and edge. ``attributes`` holds every other node or edge attribute as one JSON
object, so a graph reads back with the attributes it was written with, except
``rank`` and ``pagerank``: RAGFlow derives those from the whole graph on every
merge, so the store keeps neither, and ``get_graph`` sets ``rank`` to the
degree as RAGFlow's merge does. ``Document`` nodes record which documents the
graph holds, in merge order, as RAGFlow's ``graph.graph["source_id"]``.
``seq`` keeps the order entities, relations and documents were added in.
``stored_bytes`` estimates a row's stored text, for paging. ``written``
estimates the bytes written since the last checkpoint. ``clearing`` and
``importing`` mark a ``clear`` or an ``import_graph`` that spans several
transactions and has not finished. ``generation`` is a random value that the
store's first write sets and every ``clear`` replaces, so that
``import_graph`` can refuse a graph read from elsewhere before the store was
created or cleared.

Chunk text, chunk embeddings and the entity and relation chunks RAGFlow
retrieves stay in RAGFlow's document engine.

Every statement is parameterized: names, ids and values bind as parameters,
and statement text comes only from the constants below.

``merge_subgraph`` writes one extracted subgraph in one transaction, with the
merge rules of RAGFlow's ``graph_merge``. ``n_hop_paths`` replaces RAGFlow's
NetworkX ``n_neighbor`` walk with a bounded Cypher traversal.
``document_change`` names what documents contributed, so that RAGFlow can
write the chunks of a merge that committed here before RAGFlow failed.
``remove_document`` removes one document in one transaction; ``clear``
deletes the graph and ``drop`` the whole database.

HawDB refuses an intermediate row of more than 16 MiB, and a two-hop
traversal holds three entities and two relations in one, so the store refuses
an entity above ``MAX_ENTITY_BYTES`` and a relation above
``MAX_RELATION_BYTES``. HawDB splits multi-operation transactions larger than
one 16 MiB WAL record across atomic WAL chunks, and refuses any single WAL
operation over 16 MiB or any transaction that takes more than 100,000 version
entries; a merge, a document removal, or a single graph edit that exceeds
those limits fails without writing anything.

A store opened on a path opens the database for each call, on the calling
thread, and closes it before returning, so RAGFlow's thread pool and its API
and task executor processes can share one database. Direct read-only handles
can share the database with a store read. Writes and drops require exclusive
ownership. Conflicting calls retry until ``busy_timeout``.
Every call also holds an advisory lock on the file ``<path>.lock`` next to
the database while it uses the database, and ``drop`` holds it while it
deletes the database, so that no store in another process opens or creates a
database that is being deleted. ``drop`` renames and deletes the database
directory while it holds the database, so that a handle opened with
``hawdb.open`` instead of a store cannot take it once ``drop`` has checked
that none holds it.
Each open loads the graph and replays the WAL written since the last
checkpoint, so such a store runs ``CHECKPOINT`` after it has written about
``_CHECKPOINT_BYTES`` since the last one, and after ``clear``.
"""

from __future__ import annotations

import contextlib
import dataclasses
import errno
import json
import logging
import math
import os
import re
import secrets
import shutil
import stat
import threading
import time
import traceback
from collections.abc import Callable, Iterable, Iterator, Sequence
from typing import Any, TypeVar

import hawdb
import networkx as nx
from hawdb.exceptions import BranchError
from hawdb.exceptions import Error as HawDBError

if os.name == "nt":
    import msvcrt
else:
    import fcntl

logger = logging.getLogger(__name__)

# RAGFlow's GRAPH_FIELD_SEP, between the descriptions graph_merge joins.
GRAPH_FIELD_SEP = "<SEP>"

ENTITY_LABEL = "Entity"
RELATION_TYPE = "RELATION"
DOCUMENT_LABEL = "Document"
META_LABEL = "RAGFlowGraph"

# The layout version this module writes and reads.
FORMAT_VERSION = 1

# An entity may store at most this many bytes of UTF-8, and a relation at most
# MAX_RELATION_BYTES. A two-hop traversal holds three entities and two
# relations in one intermediate row: 3 * 4 MiB + 2 * 1 MiB stays inside the
# 16 MiB HawDB allows.
MAX_ENTITY_BYTES = 4 << 20
MAX_RELATION_BYTES = 1 << 20

# n_hop_paths returns at most this many paths for an entity by default, the
# heaviest first.
DEFAULT_MAX_PATHS = 1000

# A call on a path waits at most this many seconds for another process to
# finish with the database.
DEFAULT_BUSY_TIMEOUT = 60.0

# RAGFlow recomputes these node attributes from the whole graph.
DERIVED_NODE_ATTRIBUTES = frozenset({"rank", "pagerank"})

# The order in which RAGFlow's extractors write node and edge attributes.
_NODE_ORDER = ("entity_name", "entity_type", "description", "source_id")
_EDGE_ORDER = ("src_id", "tgt_id", "description", "keywords", "weight", "source_id")

# A statement that looks up entities or relations by name takes at most this
# many names or pairs.
_NAME_PAGE = 1000

# A page of entities or relations read back by name holds at most this many
# rows and estimated bytes, inside the 64 MiB a statement in a transaction
# returns.
_READ_PAGE_ROWS = 500
_READ_PAGE_BYTES = 8 << 20

# get_graph reads entities and relations in ranges of seq. Each range is one
# scan, so a range holds many rows: at most this many, and this many
# estimated bytes.
_RANGE_ROWS = 50_000
_RANGE_BYTES = 16 << 20

# A write statement takes at most this many rows and estimated bytes.
_STATEMENT_ROWS = 2000
_STATEMENT_BYTES = 4 << 20

# An edit that may span transactions, apply_change or import_graph, writes at
# most this many rows and estimated bytes per transaction, keeping each
# transaction inside a single 16 MiB WAL chunk and the 100,000 version entries
# of a HawDB transaction.
_TRANSACTION_ROWS = 5000
_TRANSACTION_BYTES = 8 << 20

# Deleting an entity, a relation or a document takes about three version
# entries, so clear() deletes at most this many per transaction.
_DELETE_ROWS = 25_000

# Every open replays the WAL written since the last checkpoint, and HawDB
# checkpoints by itself only when the WAL nears 70% of 1 GiB. A store on a
# path therefore runs CHECKPOINT once it has written about this many bytes
# since the last one, counting each row's stored bytes and _ROW_WRITE_BYTES.
_CHECKPOINT_BYTES = 16 << 20
_ROW_WRITE_BYTES = 256

# A file every HawDB database directory holds; drop() deletes only a directory
# that holds it.
_DATABASE_FILE = "manifest.hawdb"

# Every store on a path holds an advisory lock on the file at the path plus
# this suffix while it uses the database, and drop() while it deletes it. The
# file lies outside the database directory, so it guards the deletion too.
_LOCK_SUFFIX = ".lock"

# drop() renames the database directory to the path plus this suffix and a
# random token before it deletes the files, so that a drop that stops partway
# leaves no partly deleted database at the path. Before the rename, it records
# the token and the directory's identity in the lock file, and the next drop
# deletes the directory it recorded and nothing else.
_DROPPING_SUFFIX = ".dropping-"
_BRANCH_ID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")
_TOKEN = re.compile(r"[0-9a-f]{32}")
# The lock file holds nothing, or the record of a drop, which is far shorter.
_RECORD_LIMIT = 4096

_CONSTRAINTS = ((ENTITY_LABEL, "name"), (DOCUMENT_LABEL, "doc_id"), (META_LABEL, "key"))
_SQL_UNIQUE = (
    "SELECT property_name FROM system.constraints WHERE subject_kind = 'node' "
    "AND subject_name = $1 AND constraint_kind = 'node_property_unique'"
)
_SQL_INDEXES = (
    "SELECT property_names FROM system.indexes WHERE subject_kind = 'node' "
    "AND subject_name = $1 AND index_kind = 'equality'"
)

_META = (
    "MATCH (g:RAGFlowGraph {key: 'graph'}) "
    "RETURN g.version AS version, g.next_seq AS next_seq, g.written AS written, "
    "g.clearing AS clearing, g.importing AS importing, "
    "g.generation AS generation"
)
_CREATE_META = (
    "CREATE (:RAGFlowGraph {key: 'graph', version: $version, "
    "next_seq: $next_seq, written: $written, clearing: $clearing, "
    "importing: $importing, generation: $generation})"
)
_SET_META = (
    "MATCH (g:RAGFlowGraph {key: 'graph'}) "
    "SET g.next_seq = $next_seq, g.written = $written, g.importing = $importing"
)
_START_CLEARING = (
    "MATCH (g:RAGFlowGraph {key: 'graph'}) "
    "SET g.clearing = true, g.generation = $generation"
)
# Keeps written, the bytes written since the last checkpoint, and the
# generation.
_FINISH_CLEARING = (
    "MATCH (g:RAGFlowGraph {key: 'graph'}) "
    "SET g.next_seq = 0, g.clearing = false, g.importing = false"
)
_SET_IMPORTING = "MATCH (g:RAGFlowGraph {key: 'graph'}) SET g.importing = $importing"
_RESET_WRITTEN = "MATCH (g:RAGFlowGraph {key: 'graph'}) SET g.written = 0"
_CHECKPOINT = "CHECKPOINT"

_DOCUMENTS = "MATCH (d:Document) RETURN d.doc_id AS doc_id, d.seq AS seq"
_ANY_DOCUMENT = "MATCH (d:Document) RETURN d.doc_id AS doc_id LIMIT 1"
_DOCUMENTS_IN = (
    "MATCH (d:Document) WHERE d.doc_id IN $doc_ids RETURN d.doc_id AS doc_id"
)
_CREATE_DOCUMENTS = (
    "UNWIND $rows AS row CREATE (:Document {doc_id: row.doc_id, seq: row.seq})"
)
_DELETE_DOCUMENT = "MATCH (d:Document {doc_id: $doc_id}) DELETE d"
_DELETE_DOCUMENT_RANGE = (
    "MATCH (d:Document) WHERE d.seq >= $low AND d.seq <= $high DELETE d"
)

_ENTITY_COLUMNS = (
    "n.name AS name, n.seq AS seq, n.entity_type AS entity_type, "
    "n.description AS description, n.source_id AS source_id, "
    "n.attributes AS attributes, n.stored_bytes AS stored_bytes"
)
_ENTITY_LISTING = "MATCH (n:Entity) RETURN n.seq AS seq, n.stored_bytes AS stored_bytes"
_ENTITY_RANGE = (
    f"MATCH (n:Entity) WHERE n.seq >= $low AND n.seq <= $high RETURN {_ENTITY_COLUMNS}"
)
_ENTITY_SIZES_IN = (
    "MATCH (n:Entity) WHERE n.name IN $names "
    "RETURN n.name AS name, n.seq AS seq, n.stored_bytes AS stored_bytes"
)
_ENTITIES_IN = f"MATCH (n:Entity) WHERE n.name IN $names RETURN {_ENTITY_COLUMNS}"
_ENTITY_DEGREES_IN = (
    "MATCH (n:Entity) WHERE n.name IN $names OPTIONAL MATCH (n)-[r:RELATION]-(:Entity) "
    "RETURN n.name AS name, count(r) AS degree"
)
_CREATE_ENTITIES = (
    "UNWIND $rows AS row CREATE (:Entity {name: row.name, seq: row.seq, "
    "entity_type: row.entity_type, description: row.description, "
    "source_id: row.source_id, attributes: row.attributes, "
    "stored_bytes: row.stored_bytes})"
)
_UPDATE_ENTITIES = (
    "UNWIND $rows AS row MATCH (n:Entity {name: row.name}) "
    "SET n.entity_type = row.entity_type, n.description = row.description, "
    "n.source_id = row.source_id, n.attributes = row.attributes, "
    "n.stored_bytes = row.stored_bytes"
)
# HawDB checks every relationship of the graph for each node it deletes, so
# deleting entities costs time in proportion to the relations the graph still
# holds; clear() deletes every relation before any entity.
_DELETE_ENTITIES = "MATCH (n:Entity) WHERE n.name IN $names DETACH DELETE n"
_DELETE_ENTITY_RANGE = (
    "MATCH (n:Entity) WHERE n.seq >= $low AND n.seq <= $high DETACH DELETE n"
)

_RELATION_COLUMNS = (
    "s.name AS source, t.name AS target, r.seq AS seq, r.weight AS weight, "
    "r.description AS description, r.keywords AS keywords, "
    "r.source_id AS source_id, r.attributes AS attributes, "
    "r.stored_bytes AS stored_bytes"
)
_RELATION_LISTING = (
    "MATCH (:Entity)-[r:RELATION]->(:Entity) "
    "RETURN r.seq AS seq, r.stored_bytes AS stored_bytes"
)
# HawDB 0.36.0 evaluates a lower bound on a relationship property, such as
# r.seq >= $low, in time that grows with the relations it rejects and the size
# of the graph: on a graph of 60,000 entities and 120,000 relations, a range
# that starts halfway took 26 seconds. NOT r.seq < $low selects the same
# relations in a fraction of a second, so relation ranges use it.
_RELATION_RANGE = (
    "MATCH (s:Entity)-[r:RELATION]->(t:Entity) "
    "WHERE NOT r.seq < $low AND r.seq <= $high "
    f"RETURN {_RELATION_COLUMNS}"
)
_RELATION_SIZES_FROM = (
    "MATCH (s:Entity)-[r:RELATION]->(t:Entity) WHERE s.name IN $names "
    "RETURN s.name AS source, t.name AS target, r.seq AS seq, "
    "r.stored_bytes AS stored_bytes"
)
_RELATION_SIZES_TO = (
    "MATCH (s:Entity)-[r:RELATION]->(t:Entity) WHERE t.name IN $names "
    "RETURN s.name AS source, t.name AS target, r.seq AS seq, "
    "r.stored_bytes AS stored_bytes"
)
_RELATION_SIZES_BETWEEN = (
    "UNWIND $pairs AS pair MATCH (s:Entity {name: pair.source}) "
    "MATCH (s)-[r:RELATION]->(t:Entity) WHERE t.name = pair.target "
    "RETURN s.name AS source, t.name AS target, r.seq AS seq, "
    "r.stored_bytes AS stored_bytes"
)
_RELATIONS_BETWEEN = (
    "UNWIND $pairs AS pair MATCH (s:Entity {name: pair.source}) "
    "MATCH (s)-[r:RELATION]->(t:Entity) WHERE t.name = pair.target "
    f"RETURN {_RELATION_COLUMNS}"
)
_CREATE_RELATIONS = (
    "UNWIND $rows AS row MATCH (s:Entity {name: row.source}) "
    "MATCH (t:Entity {name: row.target}) "
    "CREATE (s)-[:RELATION {seq: row.seq, weight: row.weight, "
    "description: row.description, keywords: row.keywords, "
    "source_id: row.source_id, attributes: row.attributes, "
    "stored_bytes: row.stored_bytes}]->(t)"
)
_UPDATE_RELATIONS = (
    "UNWIND $rows AS row MATCH (s:Entity {name: row.source}) "
    "MATCH (s)-[r:RELATION]->(t:Entity) WHERE t.name = row.target "
    "SET r.weight = row.weight, r.description = row.description, "
    "r.keywords = row.keywords, r.source_id = row.source_id, "
    "r.attributes = row.attributes, r.stored_bytes = row.stored_bytes"
)
# HawDB deletes a relationship only through a pattern filtered by property
# equality or comparison, not by a list of pairs, so the store marks the pairs
# it deletes and then deletes the marked relations, in one transaction.
_MARK_RELATIONS = (
    "UNWIND $rows AS row MATCH (s:Entity {name: row.source}) "
    "MATCH (s)-[r:RELATION]->(t:Entity) WHERE t.name = row.target SET r.doomed = true"
)
_DELETE_MARKED_RELATIONS = (
    "MATCH (:Entity)-[r:RELATION]->(:Entity) WHERE r.doomed = true DELETE r"
)
_DELETE_RELATION_RANGE = (
    "MATCH (:Entity)-[r:RELATION]->(:Entity) "
    "WHERE NOT r.seq < $low AND r.seq <= $high DELETE r"
)

_ENTITIES_OF_DOCUMENT = (
    "MATCH (n:Entity) WHERE $doc_id IN n.source_id "
    "RETURN n.name AS name, size([x IN n.source_id WHERE x <> $doc_id]) AS remaining"
)
_RELATIONS_OF_DOCUMENT = (
    "MATCH (s:Entity)-[r:RELATION]->(t:Entity) WHERE $doc_id IN r.source_id "
    "RETURN s.name AS source, t.name AS target, "
    "size([x IN r.source_id WHERE x <> $doc_id]) AS remaining"
)
_STRIP_ENTITIES = (
    "MATCH (n:Entity) WHERE $doc_id IN n.source_id "
    "SET n.source_id = [x IN n.source_id WHERE x <> $doc_id]"
)
_STRIP_RELATIONS = (
    "MATCH (:Entity)-[r:RELATION]->(:Entity) WHERE $doc_id IN r.source_id "
    "SET r.source_id = [x IN r.source_id WHERE x <> $doc_id]"
)
# The store never writes an empty source_id, so after a document leaves every
# source_id, the relations it leaves empty are those this deletes.
_DELETE_EMPTY_RELATIONS = (
    "MATCH (:Entity)-[r:RELATION]->(:Entity) WHERE r.source_id = $empty DELETE r"
)

# The paths of n_hop_paths, as RAGFlow's n_neighbor walks them: a path never
# steps straight back over the node it came from, and stops at a node it has
# already visited. The heaviest paths come first, then by name.
_PATHS = {
    1: (
        "MATCH (a:Entity {name: $name})-[r1:RELATION]-(b:Entity) "
        "RETURN b.name AS b, r1.weight AS w1 "
        "ORDER BY coalesce(w1, 0) DESC, b "
        "LIMIT $limit"
    ),
    2: (
        "MATCH (a:Entity {name: $name})-[r1:RELATION]-(b:Entity) "
        "OPTIONAL MATCH (b)-[r2:RELATION]-(c:Entity) "
        "WHERE b.name <> $name AND c.name <> $name "
        "RETURN b.name AS b, r1.weight AS w1, c.name AS c, r2.weight AS w2 "
        "ORDER BY coalesce(w1, 0) + coalesce(w2, 0) DESC, b, c "
        "LIMIT $limit"
    ),
}

_WRONG_THREAD = (
    "a HawDBGraphStore over an open hawdb.Database runs on the thread that "
    "opened the database; open the store on a path to call it from any thread"
)

_T = TypeVar("_T")


class WrongThreadError(RuntimeError):
    """A store over an open database was called from another thread."""


class StoreBusyError(TimeoutError):
    """Another process held the database or its lock file past ``busy_timeout``."""


class StoreFormatError(RuntimeError):
    """The database holds a layout this store does not read, or an unfinished edit.

    An unfinished edit is a ``clear`` or an ``import_graph`` that stopped
    partway; calling it again finishes it.
    """


class StaleImportError(RuntimeError):
    """``import_graph`` was given a generation that the store no longer has.

    The store was cleared, dropped or created after ``generation`` returned
    it, so a graph read from elsewhere before then may be one that was deleted
    since, or the store may now hold a graph that another call wrote.
    """


@dataclasses.dataclass
class GraphChange:
    """What a call changed, with the fields of RAGFlow's ``GraphChange``.

    Edges are ``(lesser name, greater name)`` pairs, as RAGFlow's
    ``get_from_to`` orders them.
    """

    removed_nodes: set[str] = dataclasses.field(default_factory=set)
    added_updated_nodes: set[str] = dataclasses.field(default_factory=set)
    removed_edges: set[tuple[str, str]] = dataclasses.field(default_factory=set)
    added_updated_edges: set[tuple[str, str]] = dataclasses.field(default_factory=set)


class HawDBGraphStore:
    """The knowledge graph of one RAGFlow dataset in one HawDB database.

    ``database`` is a path, or an open ``hawdb.Database`` the store uses as it
    is and never closes. A store on a path opens the database for each call
    and creates it on the first write. A store on an open database runs only
    on the thread that opened it, since a ``hawdb.Database`` is bound to that
    thread.

    ``max_paths`` bounds the paths ``n_hop_paths`` returns for one entity.
    ``busy_timeout`` is how long a call on a path waits for another process to
    finish with the database: to close it, and to release the lock file next
    to it.
    """

    def __init__(
        self,
        database: hawdb.Database | str | os.PathLike[str],
        *,
        max_paths: int = DEFAULT_MAX_PATHS,
        busy_timeout: float = DEFAULT_BUSY_TIMEOUT,
    ) -> None:
        _check_positive_int(max_paths, "max_paths")
        if isinstance(busy_timeout, bool) or not isinstance(busy_timeout, (int, float)):
            raise TypeError("busy_timeout must be a number of seconds")
        if not busy_timeout >= 0:
            raise ValueError("busy_timeout must not be negative")
        self._max_paths = max_paths
        self._busy_timeout = float(busy_timeout)
        if isinstance(database, hawdb.Database):
            self._database: hawdb.Database | None = database
            self._path: str | None = None
            self._owner = threading.local()
            self._owner.created_here = True
            self._schema_ready = False
        elif isinstance(database, (str, os.PathLike)):
            path = os.fspath(database)
            if not isinstance(path, str) or not path:
                raise ValueError("the database path must be a non-empty string path")
            self._database = None
            self._path = os.path.abspath(path)
        else:
            raise TypeError("database must be a path or a hawdb.Database")

    def __repr__(self) -> str:
        target = "an open database" if self._path is None else repr(self._path)
        return f"HawDBGraphStore({target})"

    @property
    def path(self) -> str | None:
        """The database path, or None for a store over an open database."""
        return self._path

    def merge_subgraph(self, subgraph: nx.Graph) -> GraphChange:
        """Merge one extracted subgraph in one transaction.

        ``subgraph`` is what RAGFlow's ``generate_subgraph`` returns: nodes
        named by entity, each with a ``description`` string and a
        ``source_id`` list, edges with the same two attributes and usually a
        ``weight`` and ``keywords``, and the extracted documents in
        ``subgraph.graph["source_id"]``. The merge follows RAGFlow's
        ``graph_merge``: a new entity or relation is added as it is; an
        existing entity appends the new description after ``<SEP>`` and the
        new ``source_id`` entries, and keeps its other attributes; an existing
        relation also adds the new weight and appends the new keywords.

        A subgraph whose documents the graph already holds is not merged
        again, and the call returns an empty change. Otherwise it returns
        every node and edge of the subgraph as added or updated, as
        ``graph_merge`` reports them.
        """
        documents = _documents_of(subgraph)
        entities = _subgraph_entities(subgraph)
        relations = _subgraph_relations(subgraph, entities)
        change = GraphChange(
            added_updated_nodes=set(entities),
            added_updated_edges=set(relations),
        )

        def write(database: hawdb.Database) -> tuple[GraphChange, int]:
            with database.transaction() as tx:
                meta = _meta(tx)
                _check_meta(meta)
                present = [
                    row["doc_id"]
                    for row in tx.execute(
                        _DOCUMENTS_IN, {"doc_ids": documents}
                    ).fetchall()
                ]
                if present:
                    if set(present) == set(documents):
                        return GraphChange(), 0
                    raise ValueError(
                        "the graph already holds some documents of this subgraph: "
                        + ", ".join(sorted(_brief(doc) for doc in present))
                    )
                next_seq = meta["next_seq"] if meta else 0
                stored = _read_entities(tx, list(entities))
                entity_creates, entity_updates = [], []
                for name, attrs in entities.items():
                    old = stored.get(name)
                    if old is None:
                        row = _entity_row(name, attrs)
                        row["seq"] = next_seq
                        next_seq += 1
                        entity_creates.append(row)
                        continue
                    merged = _node_attributes(old)
                    merged["description"] += GRAPH_FIELD_SEP + attrs["description"]
                    merged["source_id"] = merged["source_id"] + list(attrs["source_id"])
                    row = _entity_row(name, merged)
                    row["seq"] = old["seq"]
                    entity_updates.append(row)
                existing = _read_relations(tx, list(relations))
                relation_creates, relation_updates = [], []
                for pair, attrs in relations.items():
                    old = existing.get(pair)
                    if old is None:
                        row = _relation_row(pair, attrs)
                        row["seq"] = next_seq
                        next_seq += 1
                        relation_creates.append(row)
                        continue
                    merged = _edge_attributes(old)
                    weight = merged.get("weight", 0)
                    keywords = merged.get("keywords", [])
                    try:
                        merged["weight"] = weight + attrs.get("weight", 0)
                        merged["keywords"] = keywords + attrs.get("keywords", [])
                    except TypeError as error:
                        raise ValueError(
                            f"cannot merge relation {_brief(pair)}: {error}"
                        ) from None
                    merged["description"] += GRAPH_FIELD_SEP + attrs["description"]
                    merged["source_id"] = merged["source_id"] + list(attrs["source_id"])
                    row = _relation_row(pair, merged)
                    row["seq"] = old["seq"]
                    relation_updates.append(row)
                document_rows = []
                for doc in documents:
                    document_rows.append({"doc_id": doc, "seq": next_seq})
                    next_seq += 1
                rows = (
                    entity_creates
                    + entity_updates
                    + relation_creates
                    + relation_updates
                    + document_rows
                )
                _execute_rows(tx, _CREATE_ENTITIES, entity_creates)
                _execute_rows(tx, _UPDATE_ENTITIES, entity_updates)
                _execute_rows(tx, _CREATE_RELATIONS, relation_creates)
                _execute_rows(tx, _UPDATE_RELATIONS, relation_updates)
                _execute_rows(tx, _CREATE_DOCUMENTS, document_rows)
                written = _update_meta(tx, meta, next_seq, _written(rows))
            return change, written

        return self._write(write)

    def apply_change(self, graph: nx.Graph, change: Any) -> None:
        """Write a change RAGFlow made to the whole graph, such as entity resolution.

        ``change`` has the fields of RAGFlow's ``GraphChange``. Every node and
        edge it names is written as ``graph`` now has it, or deleted if
        ``graph`` no longer has it, and so is every edge of a node it names,
        including edges RAGFlow moved onto a merged node without naming them.
        The graph's documents stay as they are.

        An edit that fits commits in one transaction. A larger one commits in
        several, writing entities and relations before deleting any, and
        calling again with the same graph and change completes it.
        """
        removed_nodes = _names(change.removed_nodes, "removed_nodes")
        updated_nodes = _names(change.added_updated_nodes, "added_updated_nodes")
        removed_edges = _pairs(change.removed_edges, "removed_edges")
        updated_edges = _pairs(change.added_updated_edges, "added_updated_edges")
        self._apply(
            graph,
            removed_nodes | updated_nodes,
            removed_edges | updated_edges,
            documents=None,
        )

    def import_graph(self, graph: nx.Graph, *, generation: str | None = None) -> None:
        """Write a whole RAGFlow graph, such as one kept in RAGFlow's document engine.

        The store must not hold any document yet. Nodes and edges without a
        ``description`` or a ``source_id`` are skipped, as RAGFlow's
        ``tidy_graph`` purges them before a merge, and so are those whose
        ``source_id`` is empty, as RAGFlow deletes their chunks when it next
        removes a document.

        ``generation`` is what ``generation()`` returned before the graph was
        read. If the store has been cleared, dropped or created since, the
        call raises ``StaleImportError`` and writes nothing, and on a missing
        path it creates no database. None imports without that check.

        An import that fits commits in one transaction. A larger one commits
        in several, and the store marks the graph as being imported until the
        last of them, which writes the last documents of
        ``graph.graph["source_id"]``. While an import is unfinished,
        ``holds_graph`` returns False and every other call except ``clear``
        and ``drop`` raises ``StoreFormatError``; calling ``import_graph``
        again deletes what the unfinished import wrote and starts over.
        Importing a graph without nodes or documents writes nothing, except
        that it discards an unfinished import.
        """
        if generation is not None and not isinstance(generation, str):
            raise TypeError("generation must be a string generation() returned")
        documents = list(
            dict.fromkeys(
                _string_list(
                    graph.graph.get("source_id", []), "graph.graph['source_id']"
                )
            )
        )
        tidy = nx.Graph()
        tidy.graph.update(graph.graph)
        skipped = 0
        for name, attrs in graph.nodes(data=True):
            if "description" in attrs and attrs.get("source_id"):
                tidy.add_node(name, **attrs)
            else:
                skipped += 1
        for source, target, attrs in graph.edges(data=True):
            if (
                tidy.has_node(source)
                and tidy.has_node(target)
                and "description" in attrs
                and attrs.get("source_id")
            ):
                tidy.add_edge(source, target, **{"keywords": [], **attrs})
            else:
                skipped += 1
        if skipped:
            logger.warning(
                "import_graph skipped %d nodes and edges without a description "
                "or a document",
                skipped,
            )
        self._apply(
            tidy,
            set(_names(tidy.nodes, "graph nodes")),
            {_pair(source, target) for source, target in tidy.edges},
            documents=documents,
            generation=generation,
        )

    def n_hop_paths(
        self,
        names: Iterable[str],
        *,
        n_hop: int = 2,
        max_paths: int | None = None,
    ) -> dict[str, list[dict[str, list[Any]]]]:
        """The paths of up to ``n_hop`` edges from each entity, like ``n_neighbor``.

        Each path is ``{"path": [name, ...], "weights": [...]}``, with one
        weight per edge, 0 for an edge without one: the structure RAGFlow
        stores as an entity chunk's ``n_hop_with_weight``. A path never steps
        straight back over the node it came from, ends where it reaches a node
        it has already visited, and ends early at a node with no other edge.

        One bounded statement per entity returns at most ``max_paths`` paths,
        the store's default if None, the heaviest first, then by name.
        RAGFlow's walk keeps every path. An entity the graph does not hold has
        no paths. ``n_hop`` is 1 or 2; RAGFlow walks 2.
        """
        if isinstance(n_hop, bool) or n_hop not in _PATHS:
            raise ValueError("n_hop must be 1 or 2")
        limit = self._max_paths if max_paths is None else max_paths
        _check_positive_int(limit, "max_paths")
        wanted = list(dict.fromkeys(_names(list(names), "names", ordered=True)))
        statement = _PATHS[n_hop]

        def read(snapshot: Any) -> dict[str, list[dict[str, list[Any]]]]:
            _check_meta(_meta(snapshot))
            paths: dict[str, list[dict[str, list[Any]]]] = {}
            for name in wanted:
                rows = snapshot.execute(
                    statement, {"name": name, "limit": limit + 1}
                ).fetchall()
                if len(rows) > limit:
                    logger.warning(
                        "entity %s has more than %d paths of %d hops; "
                        "kept the %d heaviest",
                        _brief(name),
                        limit,
                        n_hop,
                        limit,
                    )
                    rows = rows[:limit]
                paths[name] = [_path(name, row) for row in rows]
            return paths

        return self._read(read, empty=lambda: {name: [] for name in wanted})

    def get_graph(self) -> nx.Graph | None:
        """The whole graph, as RAGFlow's ``get_graph`` returns it, or None if empty.

        Nodes and edges come in the order they were added, with the
        attributes they were written with, and ``rank`` set to each node's
        degree. ``graph.graph["source_id"]`` lists the documents in merge
        order. The graph is read in ranges of ``seq``, inside one read
        snapshot.
        """

        def read(snapshot: Any) -> nx.Graph | None:
            _check_meta(_meta(snapshot))
            documents = _document_ids(snapshot)
            entities = sorted(snapshot.execute(_ENTITY_LISTING).fetchall(), key=_seq)
            if not documents and not entities:
                return None
            graph = nx.Graph()
            graph.graph["source_id"] = documents
            for low, high in _seq_ranges(entities, _RANGE_ROWS, _RANGE_BYTES):
                rows = snapshot.execute(
                    _ENTITY_RANGE, {"low": low, "high": high}
                ).fetchall()
                for row in sorted(rows, key=_seq):
                    graph.add_node(row["name"], **_node_attributes(row))
            relations = sorted(snapshot.execute(_RELATION_LISTING).fetchall(), key=_seq)
            for low, high in _seq_ranges(relations, _RANGE_ROWS, _RANGE_BYTES):
                rows = snapshot.execute(
                    _RELATION_RANGE, {"low": low, "high": high}
                ).fetchall()
                for row in sorted(rows, key=_seq):
                    graph.add_edge(
                        row["source"], row["target"], **_edge_attributes(row)
                    )
            for name, degree in graph.degree:
                graph.nodes[name]["rank"] = int(degree)
            return graph

        return self._read(read, empty=lambda: None)

    def document_ids(self) -> list[str]:
        """The documents the graph holds, in merge order."""

        def read(snapshot: Any) -> list[str]:
            _check_meta(_meta(snapshot))
            return _document_ids(snapshot)

        return self._read(read, empty=list)

    def holds_graph(self) -> bool:
        """Whether the store holds a graph: a document, and no unfinished import.

        RAGFlow imports a dataset's graph into a store that holds none. An
        ``import_graph`` that stopped partway holds no graph until
        ``import_graph`` runs again, whereas a foreign layout or an unfinished
        ``clear`` raises ``StoreFormatError``, as in every other call.
        """

        def read(snapshot: Any) -> bool:
            meta = _meta(snapshot)
            if _import_unfinished(meta):
                return False
            _check_meta(meta)
            return bool(snapshot.execute(_ANY_DOCUMENT).fetchall())

        return self._read(read, empty=lambda: False)

    def generation(self) -> str:
        """The store's generation, a random value that every ``clear`` replaces.

        The store's first write sets it. A process that imports a graph read
        from elsewhere, as RAGFlow does from its document engine, reads the
        generation before it reads the graph, and passes it to
        ``import_graph``, which refuses the graph if the store has been
        cleared, dropped or created since. A store without a database, or one
        never written, has the generation "".
        """

        def read(snapshot: Any) -> str:
            meta = _meta(snapshot)
            _check_version(meta)
            return _generation_of(meta)

        return self._read(read, empty=lambda: "")

    def contains_document(self, doc_id: str) -> bool:
        """Whether the graph holds ``doc_id``, as RAGFlow's ``does_graph_contains``."""
        _check_text(doc_id, "doc_id")

        def read(snapshot: Any) -> bool:
            _check_meta(_meta(snapshot))
            return bool(
                snapshot.execute(_DOCUMENTS_IN, {"doc_ids": [doc_id]}).fetchall()
            )

        return self._read(read, empty=lambda: False)

    def document_change(self, doc_ids: Iterable[str]) -> GraphChange:
        """Every entity and relation whose ``source_id`` names one of ``doc_ids``.

        The change names them as added or updated. RAGFlow writes the entity
        and relation chunks of what a change names: if a merge committed here
        and RAGFlow failed before it wrote those chunks, this change names
        them again, so they can be written.
        """
        wanted = list(dict.fromkeys(_names(list(doc_ids), "doc_ids", ordered=True)))

        def read(snapshot: Any) -> GraphChange:
            _check_meta(_meta(snapshot))
            change = GraphChange()
            for doc_id in wanted:
                for row in snapshot.execute(
                    _ENTITIES_OF_DOCUMENT, {"doc_id": doc_id}
                ).fetchall():
                    change.added_updated_nodes.add(row["name"])
                for row in snapshot.execute(
                    _RELATIONS_OF_DOCUMENT, {"doc_id": doc_id}
                ).fetchall():
                    change.added_updated_edges.add((row["source"], row["target"]))
            return change

        return self._read(read, empty=GraphChange)

    def remove_document(self, doc_id: str) -> GraphChange:
        """Remove one document from the graph in one transaction.

        As RAGFlow removes a document from its entity and relation chunks,
        ``doc_id`` leaves every ``source_id``, and an entity or relation left
        without one is deleted, with the relations of a deleted entity.
        Descriptions and weights keep what the document contributed, as they
        do in the graph RAGFlow rebuilds after a removal.
        """
        _check_text(doc_id, "doc_id")

        def write(database: hawdb.Database) -> tuple[GraphChange, int]:
            with database.transaction() as tx:
                meta = _meta(tx)
                _check_meta(meta)
                entities = tx.execute(
                    _ENTITIES_OF_DOCUMENT, {"doc_id": doc_id}
                ).fetchall()
                relations = tx.execute(
                    _RELATIONS_OF_DOCUMENT, {"doc_id": doc_id}
                ).fetchall()
                present = bool(
                    tx.execute(_DOCUMENTS_IN, {"doc_ids": [doc_id]}).fetchall()
                )
                if not entities and not relations and not present:
                    return GraphChange(), 0
                emptied = sorted(
                    row["name"] for row in entities if row["remaining"] == 0
                )
                change = GraphChange(
                    removed_nodes=set(emptied),
                    added_updated_nodes={row["name"] for row in entities}
                    - set(emptied),
                )
                # A deleted entity takes its relations with it, including
                # any the document did not name.
                change.removed_edges = _incident_relations(tx, emptied)
                for row in relations:
                    pair = (row["source"], row["target"])
                    if row["remaining"] == 0:
                        change.removed_edges.add(pair)
                    elif pair not in change.removed_edges:
                        change.added_updated_edges.add(pair)
                if entities:
                    tx.execute(_STRIP_ENTITIES, {"doc_id": doc_id})
                if relations:
                    tx.execute(_STRIP_RELATIONS, {"doc_id": doc_id})
                if any(row["remaining"] == 0 for row in relations):
                    tx.execute(_DELETE_EMPTY_RELATIONS, {"empty": []})
                for names in _pages(emptied, _NAME_PAGE):
                    tx.execute(_DELETE_ENTITIES, {"names": names})
                if present:
                    tx.execute(_DELETE_DOCUMENT, {"doc_id": doc_id})
                touched = len(entities) + len(relations) + len(change.removed_edges) + 1
                written = _update_meta(
                    tx,
                    meta,
                    meta["next_seq"] if meta else 0,
                    _ROW_WRITE_BYTES * touched,
                )
            return change, written

        return self._write(write, if_missing=GraphChange)

    def clear(self) -> None:
        """Delete the whole graph.

        A large graph is deleted over several transactions: relations first,
        then entities, then documents. The store first marks the graph as
        being cleared, so until a later call to ``clear`` finishes, every other
        call raises ``StoreFormatError`` instead of reading or extending a
        partly deleted graph. Clearing also discards an unfinished
        ``import_graph``.

        Every clear gives the store a new ``generation``. A store on a missing
        path creates its database to record it, so that an import of a graph
        read before the clear is refused there too.
        """

        def write(database: hawdb.Database) -> tuple[None, int]:
            # Checkpoint after deleting a graph, so that later opens do not
            # replay the deletes.
            deleted = _delete_graph(database, generation=_new_token())
            return None, _CHECKPOINT_BYTES if deleted else 0

        self._write(write)

    def drop(self) -> None:
        """Delete the database on the store's path, with every file in it.

        RAGFlow drops a dataset's store when it deletes the dataset, whereas
        ``clear`` deletes the graph and keeps the database. The store deletes
        only a directory that holds the ``manifest.hawdb`` file of a HawDB
        database, and only while no other handle, in this process or another,
        holds the database: it waits up to ``busy_timeout`` for one to close
        it, and then raises ``StoreBusyError`` without deleting anything. It
        holds the lock file of the path meanwhile, so no store in another
        process opens or creates the database while it is deleted.

        The store takes the database itself and, while it holds it, renames
        the directory to ``<path>.dropping-<random hex>`` and deletes that
        directory; then it closes the database. HawDB finds a database by its
        path when a handle takes it, so a handle that had not taken the
        database before the rename, such as one opened with ``hawdb.open``
        instead of a store, cannot take it afterwards. On a system that
        refuses to rename the directory of an open database, as Windows may,
        the call raises that ``OSError`` and deletes nothing.

        Before the rename, the store records the new name and the identity of
        the directory in the lock file. A drop that stops after the rename
        leaves nothing at the path, and the next drop deletes the directory
        the record names, if it is still the same directory, and nothing else.
        The call raises ``StoreFormatError`` and deletes nothing if the lock
        file holds anything but such a record, if the new name is taken, or if
        the directory at a recorded name is another one.

        After the rename and after the deletion, the store syncs the parent
        directory. A file system that cannot sync a directory is ignored. Any
        other failure leaves the record in the lock file. The next drop
        finishes that sync, even when the renamed directory is already gone,
        and only then clears the record.
        """
        if self._path is None:
            raise TypeError("only a store opened on a path can drop its database")
        path = self._path
        # Refuse a path that is no database before creating its lock file.
        if os.path.lexists(path):
            _check_database_directory(path)

        def attempt(lock: _LifecycleLock) -> None:
            record = lock.read_drop()
            if record is not None:
                # An earlier drop stopped after renaming the database.
                _delete_renamed(path, record, resume=True)
                lock.record_drop(None)
            if os.path.lexists(path):
                _check_database_directory(path)
                _with_exclusive_database(path, lambda: _retire(path, lock))
                lock.record_drop(None)
            lock.delete_on_release = True

        self._locked(attempt, create=False, absent=lambda: None)

    def _apply(
        self,
        graph: nx.Graph,
        names: set[str],
        pairs: set[tuple[str, str]],
        *,
        documents: list[str] | None,
        generation: str | None = None,
    ) -> None:
        # documents is None for apply_change, and the graph's documents for
        # import_graph, which generation fences.
        upsert_names = sorted(name for name in names if graph.has_node(name))
        delete_names = sorted(name for name in names if not graph.has_node(name))
        incident = {
            _pair(name, other)
            for name in upsert_names
            for other in graph.neighbors(name)
        }
        upsert_pairs = sorted(
            {pair for pair in pairs if graph.has_edge(*pair)} | incident
        )
        entity_rows = {
            name: _entity_row(name, graph.nodes[name]) for name in upsert_names
        }
        relation_rows = {
            pair: _relation_row(pair, graph.edges[pair]) for pair in upsert_pairs
        }

        def write(database: hawdb.Database) -> tuple[None, int]:
            deleted = 0
            if documents is not None:
                # Nothing else writes the database while this call holds it, so
                # the generation checked here before an unfinished import is
                # deleted is still the stored one when the graph is written.
                with database.read_transaction() as snapshot:
                    meta = _meta(snapshot)
                    unfinished = _import_unfinished(meta)
                    _check_generation(meta, generation)
                if unfinished:
                    # An earlier import stopped partway: delete what it wrote
                    # and start over, in the same generation.
                    deleted = _delete_graph(database, generation=None)
            # Checkpoint after deleting what an unfinished import wrote.
            restart = _CHECKPOINT_BYTES if deleted else 0
            with database.transaction() as tx:
                meta = _meta(tx)
                _check_meta(meta)
                if documents is not None and tx.execute(_ANY_DOCUMENT).fetchall():
                    raise ValueError(
                        "import_graph needs a store that holds no document"
                    )
                endpoints = sorted(
                    {name for pair in upsert_pairs for name in pair} - set(entity_rows)
                )
                stored = {
                    row["name"]: row
                    for row in _entity_sizes(
                        tx, upsert_names + delete_names + endpoints
                    )
                }
                for name in endpoints:
                    if name not in stored:
                        if not graph.has_node(name):
                            raise ValueError(
                                f"edge endpoint {_brief(name)} is in neither "
                                "the graph nor the store"
                            )
                        entity_rows[name] = _entity_row(name, graph.nodes[name])
                existing = {
                    (row["source"], row["target"]): row
                    for row in _relation_sizes(tx, sorted(set(upsert_pairs) | pairs))
                }
                doomed = {name: 0 for name in delete_names if name in stored}
                for row in _entity_degrees(tx, list(doomed)):
                    doomed[row["name"]] = row["degree"]
                delete_pairs = sorted(
                    pair
                    for pair in (
                        {pair for pair in pairs if pair in existing}
                        | _incident_relations(tx, list(entity_rows))
                    )
                    if pair not in relation_rows and not doomed.keys() & set(pair)
                )
                next_seq = meta["next_seq"] if meta else 0
                steps: list[tuple[str, list[dict[str, Any]]]] = []
                creates, updates = [], []
                for name, row in entity_rows.items():
                    if name in stored:
                        row["seq"] = stored[name]["seq"]
                        updates.append(row)
                    else:
                        row["seq"] = next_seq
                        next_seq += 1
                        creates.append(row)
                steps += [(_CREATE_ENTITIES, creates), (_UPDATE_ENTITIES, updates)]
                creates, updates = [], []
                for pair, row in relation_rows.items():
                    if pair in existing:
                        row["seq"] = existing[pair]["seq"]
                        updates.append(row)
                    else:
                        row["seq"] = next_seq
                        next_seq += 1
                        creates.append(row)
                steps += [(_CREATE_RELATIONS, creates), (_UPDATE_RELATIONS, updates)]
                # Marking and deleting a relation writes it twice.
                steps.append(
                    (
                        _MARK_RELATIONS,
                        [
                            {"source": s, "target": t, "cost": 2}
                            for s, t in delete_pairs
                        ],
                    )
                )
                # Deleting an entity also deletes its relations, so it costs
                # one row for itself and one for each of them.
                steps.append(
                    (
                        _DELETE_ENTITIES,
                        [
                            {"name": name, "cost": 1 + degree}
                            for name, degree in doomed.items()
                        ],
                    )
                )
                if documents is not None:
                    rows = []
                    for doc in documents:
                        rows.append({"doc_id": doc, "seq": next_seq})
                        next_seq += 1
                    steps.append((_CREATE_DOCUMENTS, rows))
                batches = _transaction_batches(steps)
                if documents is not None and not any(items for _, items in steps):
                    # Importing an empty graph writes nothing.
                    return None, restart
                # An import over several transactions is unfinished until the
                # last of them, which writes the last documents.
                importing = documents is not None and len(batches) > 1
                written = _update_meta(
                    tx,
                    meta,
                    next_seq,
                    sum(_written(items) for _, items in steps),
                    importing=importing,
                )
                _run_steps(tx, batches[0])
            for number, batch in enumerate(batches[1:], start=2):
                with database.transaction() as tx:
                    _run_steps(tx, batch)
                    if importing and number == len(batches):
                        tx.execute(_SET_IMPORTING, {"importing": False})
            return None, written + restart

        if_missing: Callable[[], None] | None = None
        if documents is not None and generation:
            # A store that had a generation was dropped since.
            if_missing = _refuse_stale_import
        elif documents is not None and not (documents or names or pairs):
            # An empty import creates no database on a missing path.
            if_missing = _write_nothing
        self._write(write, if_missing=if_missing)

    def _write(
        self,
        operation: Callable[[hawdb.Database], tuple[_T, int]],
        *,
        if_missing: Callable[[], _T] | None = None,
    ) -> _T:
        # operation returns its result and the bytes written since the last
        # checkpoint. A store over an open database leaves checkpoints to
        # HawDB, which checkpoints a database that stays open by itself. On a
        # missing path, if_missing() is the result if it is given, and
        # otherwise the call creates the database.
        if self._database is not None:
            self._check_thread()
            if not self._schema_ready:
                _ensure_schema(self._database)
                self._schema_ready = True
            return operation(self._database)[0]

        def write_then_checkpoint(database: hawdb.Database) -> _T:
            # Drop also needs a writable handle, but must never install a schema.
            assert self._path is not None
            if self._path not in _SCHEMA_READY:
                _ensure_schema(database)
                _SCHEMA_READY.add(self._path)
            result, written = operation(database)
            if written >= _CHECKPOINT_BYTES:
                try:
                    database.execute(_CHECKPOINT)
                    with database.transaction() as tx:
                        tx.execute(_RESET_WRITTEN)
                except HawDBError as error:
                    # The write committed; the next one checkpoints again.
                    logger.warning("CHECKPOINT of %s failed: %s", self._path, error)
            return result

        return self._with_file(
            write_then_checkpoint, read_only=False, if_missing=if_missing
        )

    def _read(self, operation: Callable[[Any], _T], *, empty: Callable[[], _T]) -> _T:
        def in_snapshot(database: hawdb.Database) -> _T:
            with database.read_transaction() as snapshot:
                return operation(snapshot)

        if self._database is not None:
            self._check_thread()
            return in_snapshot(self._database)
        return self._with_file(in_snapshot, read_only=True, if_missing=empty)

    def _with_file(
        self,
        operation: Callable[[hawdb.Database], _T],
        *,
        read_only: bool,
        if_missing: Callable[[], _T] | None,
    ) -> _T:
        # Runs operation on the database at the path, or returns if_missing()
        # if there is none and if_missing is given.
        assert self._path is not None
        path = self._path

        def attempt(_lock: _LifecycleLock) -> _T:
            if not os.path.exists(path):
                if if_missing is not None:
                    return if_missing()
                # Another process may have dropped the database, so the one
                # this call creates needs its schema.
                _SCHEMA_READY.discard(path)
            return _call_on(path, read_only, operation)

        return self._locked(attempt, create=if_missing is None, absent=if_missing)

    def _locked(
        self,
        attempt: Callable[[_LifecycleLock], _T],
        *,
        create: bool,
        absent: Callable[[], _T] | None,
    ) -> _T:
        # Runs attempt while holding the lock file of the path, and runs it
        # again while it raises BranchError because another process holds the
        # database, until busy_timeout. Unless create is set, the lock file is
        # created only next to a database, and a path with neither returns
        # absent() without locking.
        assert self._path is not None
        lock = _LifecycleLock(self._path)
        deadline = time.monotonic() + self._busy_timeout
        delay = 0.01
        with _path_lock(self._path):
            while True:
                try:
                    locked = lock.acquire(deadline, create=create)
                except _LockTimeout:
                    raise self._busy_error() from None
                if not locked:
                    assert absent is not None
                    return absent()
                busy = None
                try:
                    return attempt(lock)
                except _RetiredBusy as error:
                    busy = error
                except BranchError as error:
                    if not str(error).startswith("branch is busy"):
                        raise
                    busy = error
                finally:
                    lock.release()
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise self._busy_error() from busy
                time.sleep(min(delay, remaining))
                delay = min(delay * 2, 1.0)

    def _busy_error(self) -> StoreBusyError:
        return StoreBusyError(
            f"another process held {self._path} for more than "
            f"{self._busy_timeout:g} seconds"
        )

    def _check_thread(self) -> None:
        if not getattr(self._owner, "created_here", False):
            raise WrongThreadError(_WRONG_THREAD)


def _call_on(
    path: str, read_only: bool, operation: Callable[[hawdb.Database], _T]
) -> _T:
    # A hawdb.Database, open or closed, must be freed on the thread that opened
    # it. An exception escaping this call can be freed on any thread, for
    # instance by RAGFlow's event loop after its thread pool raised it, so drop
    # the references its frames hold before it leaves.
    database = hawdb.open(path, read_only=read_only)
    try:
        return operation(database)
    except BaseException as error:
        traceback.clear_frames(error.__traceback__)
        raise
    finally:
        database.close()
        del database


_PATH_LOCKS: dict[str, threading.Lock] = {}
_PATH_LOCKS_GUARD = threading.Lock()
_SCHEMA_READY: set[str] = set()


def _path_lock(path: str) -> threading.Lock:
    with _PATH_LOCKS_GUARD:
        return _PATH_LOCKS.setdefault(path, threading.Lock())


class _RetiredBusy(Exception):
    """The retired directory still has a HawDB owner."""


class _LockTimeout(Exception):
    """The lock file stayed locked until the deadline."""


class _LifecycleLock:
    """The advisory lock on the lock file next to a database.

    Every store on the path holds it while it uses the database, and
    ``drop`` while it deletes the database. An advisory file lock excludes
    other processes and other open files of the same process, and the system
    releases it when a process exits. The file is empty, except while a drop
    that renamed the database has not finished: then it holds the record of
    that rename.
    """

    def __init__(self, path: str) -> None:
        self._database = path
        self._path = path + _LOCK_SUFFIX
        self._fd: int | None = None
        # Set by drop once it has deleted the database, so that releasing the
        # lock also deletes the lock file.
        self.delete_on_release = False

    def acquire(self, deadline: float, *, create: bool) -> bool:
        """Lock the lock file, and return False if there is nothing to lock.

        Unless ``create`` is set, a lock file is created only next to a
        database, and a path with neither returns False. Raises
        ``_LockTimeout`` if the file stays locked until ``deadline``.
        """
        delay = 0.01
        while True:
            fd = self._open(create)
            if fd is None:
                return False
            try:
                locked = _try_lock(fd)
                if locked and _is_file_at(fd, self._path):
                    self._fd, fd = fd, None
                    self.delete_on_release = False
                    return True
                if locked:
                    # A drop deleted the lock file while this call waited for
                    # it, so lock the file now at the path.
                    _unlock(fd)
                    continue
            finally:
                # Closes the file unless this call now holds its lock.
                if fd is not None:
                    os.close(fd)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise _LockTimeout
            time.sleep(min(delay, remaining))
            delay = min(delay * 2, 1.0)

    def release(self) -> None:
        fd, self._fd = self._fd, None
        assert fd is not None
        delete = self.delete_on_release
        try:
            if delete and os.name != "nt":
                # A call that then locks the file it opened earlier finds that
                # it is no longer at the path.
                with contextlib.suppress(FileNotFoundError):
                    os.unlink(self._path)
            _unlock(fd)
        finally:
            # Closing the file releases the lock even if a step above failed.
            os.close(fd)
        if delete and os.name == "nt":
            # Windows deletes no file another process has open; a call that
            # waits for the lock keeps the file.
            with contextlib.suppress(OSError):
                os.unlink(self._path)

    def read_drop(self) -> dict[str, Any] | None:
        """The record of a drop that renamed the database and did not finish, or None.

        Raises ``StoreFormatError`` if the lock file holds anything else, such
        as a file of that name that some other program wrote.
        """
        assert self._fd is not None
        os.lseek(self._fd, 0, os.SEEK_SET)
        data = b""
        while len(data) <= _RECORD_LIMIT:
            chunk = os.read(self._fd, _RECORD_LIMIT + 1 - len(data))
            if not chunk:
                break
            data += chunk
        if not data:
            return None
        record = None
        if len(data) <= _RECORD_LIMIT:
            with contextlib.suppress(ValueError, RecursionError):
                record = json.loads(data.decode("utf-8"))
        if not self._is_drop_record(record):
            raise StoreFormatError(
                f"{self._path} holds something other than the record of a drop "
                "of this store, so the store does not drop the database"
            )
        return record

    def record_drop(self, record: dict[str, Any] | None) -> None:
        """Replace what the lock file holds with ``record``, or nothing, and sync it."""
        assert self._fd is not None
        data = b"" if record is None else json.dumps(record, sort_keys=True).encode()
        os.ftruncate(self._fd, 0)
        os.lseek(self._fd, 0, os.SEEK_SET)
        written = 0
        while written < len(data):
            written += os.write(self._fd, data[written:])
        os.fsync(self._fd)

    def _is_drop_record(self, record: Any) -> bool:
        if not isinstance(record, dict) or set(record) != {
            "renamed_to",
            "device",
            "inode",
        }:
            return False
        prefix = os.path.basename(self._database) + _DROPPING_SUFFIX
        renamed_to = record["renamed_to"]
        return (
            isinstance(renamed_to, str)
            and renamed_to.startswith(prefix)
            and _TOKEN.fullmatch(renamed_to[len(prefix) :]) is not None
            and all(
                isinstance(record[key], int) and not isinstance(record[key], bool)
                for key in ("device", "inode")
            )
        )

    def _open(self, create: bool) -> int | None:
        flags = os.O_RDWR | os.O_CREAT
        if create:
            os.makedirs(os.path.dirname(self._path), exist_ok=True)
            return os.open(self._path, flags, 0o644)
        try:
            return os.open(self._path, os.O_RDWR)
        except FileNotFoundError:
            if not os.path.lexists(self._database):
                return None
        # A database without a lock file yet, such as one only HawDB opened.
        return os.open(self._path, flags, 0o644)


if os.name == "nt":

    def _try_lock(fd: int) -> bool:
        os.lseek(fd, 0, os.SEEK_SET)
        try:
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
        except OSError:
            return False
        return True

    def _unlock(fd: int) -> None:
        os.lseek(fd, 0, os.SEEK_SET)
        msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)

else:

    def _try_lock(fd: int) -> bool:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return False
        return True

    def _unlock(fd: int) -> None:
        fcntl.flock(fd, fcntl.LOCK_UN)


def _is_file_at(fd: int, path: str) -> bool:
    try:
        named = os.stat(path)
    except FileNotFoundError:
        return False
    held = os.fstat(fd)
    return (named.st_dev, named.st_ino) == (held.st_dev, held.st_ino)


def _with_exclusive_database(path: str, operation: Callable[[], None]) -> None:
    # The lifecycle lock only coordinates stores. A writable handle takes the
    # exclusive HawDB lease on its first statement, including against raw readers.
    def run(database: hawdb.Database) -> None:
        database.execute(_META).fetchall()
        operation()

    _call_on(path, False, run)


def _check_database_directory(path: str) -> None:
    if os.path.islink(path) or not os.path.isfile(os.path.join(path, _DATABASE_FILE)):
        raise StoreFormatError(
            f"{path} is not a HawDB database, so the store does not delete it"
        )


def _retire(path: str, lock: _LifecycleLock) -> None:
    # Rename and delete the directory while holding the exclusive lease:
    # HawDB finds a database by its path when a handle takes it, so a handle
    # that takes it by the old path afterwards finds nothing there, and one
    # that opens the new name is refused until the directory is gone. The
    # lock file holds the record of the rename from before the rename until
    # the drop has deleted the renamed directory.
    identity = os.lstat(path)
    renamed_to = os.path.basename(path) + _DROPPING_SUFFIX + _new_token()
    renamed = os.path.join(os.path.dirname(path), renamed_to)
    if os.path.lexists(renamed):
        raise StoreFormatError(
            f"{renamed} exists already, so the store does not rename {path} to it"
        )
    record = {
        "renamed_to": renamed_to,
        "device": identity.st_dev,
        "inode": identity.st_ino,
    }
    lock.record_drop(record)
    try:
        os.rename(path, renamed)
    except OSError:
        # Nothing was renamed, so a later drop has nothing to finish.
        lock.record_drop(None)
        raise
    _sync_directory(os.path.dirname(path))
    _delete_renamed(path, record)


def _delete_renamed(
    path: str, record: dict[str, Any], *, resume: bool = False
) -> None:
    parent = os.path.dirname(path)
    renamed = os.path.join(parent, record["renamed_to"])

    def check_identity() -> None:
        found = os.lstat(renamed)
        if not stat.S_ISDIR(found.st_mode) or (found.st_dev, found.st_ino) != (
            record["device"],
            record["inode"],
        ):
            raise StoreFormatError(
                f"{renamed} is not the directory a drop of {path} renamed, "
                "so the store does not delete it"
            )

    try:
        check_identity()
    except FileNotFoundError:
        # Already gone. Finish the parent barrier before clearing the record.
        _sync_directory(parent)
        return

    with contextlib.ExitStack() as owners:
        manifest = os.path.join(renamed, _DATABASE_FILE)
        try:
            os.lstat(manifest)
        except FileNotFoundError:
            pass
        else:
            _check_database_directory(renamed)
            if resume:
                _lock_retired_branches(renamed, owners)
                check_identity()
            os.unlink(manifest)
        # Repeat the barrier if a previous attempt stopped just after unlink.
        _sync_directory(renamed)
        if os.name == "nt":
            # Windows cannot unlink open files. With the manifest gone, new
            # readers can no longer open the retired database.
            owners.close()
        shutil.rmtree(renamed)
        _sync_directory(parent)


def _lock_retired_branches(renamed: str, owners: contextlib.ExitStack) -> None:
    # Older drops could remove the catalog before the manifest. A retired
    # directory has a recorded identity, but may no longer support queries.
    # DatabaseDirectoryLease locks each branch, not just the project root.
    branches = os.path.join(renamed, "branches")
    try:
        info = os.lstat(branches)
    except FileNotFoundError:
        return
    if not stat.S_ISDIR(info.st_mode):
        raise StoreFormatError(f"{branches} is not a branch directory")
    with os.scandir(branches) as entries:
        for entry in entries:
            # Skip shared storage such as branches/objects.
            if not _BRANCH_ID.fullmatch(entry.name):
                continue
            if not entry.is_dir(follow_symlinks=False):
                raise StoreFormatError(f"{entry.path} is not a branch directory")
            owner = os.path.join(entry.path, "owner.hawdb.lock")
            flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0)
            fd = os.open(owner, flags, 0o600)
            owners.callback(os.close, fd)
            if not _try_lock(fd):
                raise _RetiredBusy
            if not _is_file_at(fd, owner) or os.path.islink(owner):
                raise StoreFormatError(f"{owner} changed during drop")


# A directory sync a file system does not support. PostgreSQL ignores EINVAL
# and EBADF for a directory opened read-only; ENOTSUP and EOPNOTSUPP are the
# same refusal. EIO and every other error mean the rename or the deletion is
# not durable yet.
_UNSUPPORTED_DIRSYNC = {errno.EINVAL, errno.ENOTSUP, errno.EBADF}
if hasattr(errno, "EOPNOTSUPP"):
    _UNSUPPORTED_DIRSYNC.add(errno.EOPNOTSUPP)


def _sync_directory(directory: str) -> None:
    """Make a rename or a deletion in ``directory`` durable.

    Windows has no directory sync. A file system that reports it cannot sync
    a directory is ignored. Any other error, including ``EIO`` from opening or
    syncing the directory, is raised so the drop record stays for a retry.
    """
    if os.name == "nt":
        return
    try:
        fd = os.open(directory, os.O_RDONLY)
    except OSError as error:
        if error.errno in _UNSUPPORTED_DIRSYNC:
            return
        raise
    try:
        os.fsync(fd)
    except OSError as error:
        if error.errno not in _UNSUPPORTED_DIRSYNC:
            raise
    finally:
        os.close(fd)


def _ensure_schema(database: hawdb.Database) -> None:
    for label, key in _CONSTRAINTS:
        unique = {
            row["property_name"]
            for row in database.execute_sql(_SQL_UNIQUE, [label]).fetchall()
        }
        if key not in unique:
            database.execute(f"CREATE CONSTRAINT ON :{label}({key}) ASSERT UNIQUE")
        indexed = {
            tuple(row["property_names"])
            for row in database.execute_sql(_SQL_INDEXES, [label]).fetchall()
        }
        if (key,) not in indexed:
            database.execute(f"CREATE INDEX ON :{label}({key})")


def _meta(tx: Any) -> dict[str, Any] | None:
    rows = tx.execute(_META).fetchall()
    return rows[0] if rows else None


def _check_version(meta: dict[str, Any] | None) -> None:
    if meta is not None and meta["version"] != FORMAT_VERSION:
        raise StoreFormatError(
            f"the database holds RAGFlow graph layout {meta['version']!r}; "
            f"this store reads layout {FORMAT_VERSION}"
        )


def _check_meta(meta: dict[str, Any] | None) -> None:
    if meta is None:
        return
    _check_version(meta)
    if meta["importing"]:
        raise StoreFormatError(
            "an earlier import_graph() into this store did not finish; call "
            "import_graph() again to start it over, or clear()"
        )
    if meta["clearing"]:
        raise StoreFormatError(
            "an earlier clear() of this graph did not finish; call clear() again"
        )


def _import_unfinished(meta: dict[str, Any] | None) -> bool:
    # Whether an import_graph stopped partway, including while it deleted what
    # an earlier one wrote.
    _check_version(meta)
    return meta is not None and bool(meta["importing"])


def _generation_of(meta: dict[str, Any] | None) -> str:
    generation = None if meta is None else meta["generation"]
    return generation if isinstance(generation, str) else ""


def _check_generation(meta: dict[str, Any] | None, expected: str | None) -> None:
    if expected is not None and expected != _generation_of(meta):
        _refuse_stale_import()


def _refuse_stale_import() -> None:
    raise StaleImportError(
        "the store was cleared, dropped or created after generation() "
        "returned the generation given, so import_graph() wrote nothing"
    )


def _write_nothing() -> None:
    return None


def _new_token() -> str:
    # A random generation, or the token of a drop's new directory name.
    return secrets.token_hex(16)


def _update_meta(
    tx: Any,
    meta: dict[str, Any] | None,
    next_seq: int,
    written: int,
    *,
    importing: bool = False,
) -> int:
    # Records the next seq, the bytes written since the last checkpoint and
    # whether an import is under way, and returns the bytes.
    _check_meta(meta)
    total = written + ((meta["written"] or 0) if meta else 0)
    if meta is None:
        tx.execute(
            _CREATE_META,
            {
                "version": FORMAT_VERSION,
                "next_seq": next_seq,
                "written": total,
                "clearing": False,
                "importing": importing,
                "generation": _new_token(),
            },
        )
    else:
        tx.execute(
            _SET_META, {"next_seq": next_seq, "written": total, "importing": importing}
        )
    return total


def _delete_graph(database: hawdb.Database, *, generation: str | None) -> int:
    # Deletes every relation, entity and document over several transactions.
    # The meta node marks the graph as being cleared until the last one, and
    # takes the generation given in the first; None keeps the generation, as
    # an import that starts over does. Returns how many it deleted.
    with database.transaction() as tx:
        meta = _meta(tx)
        _check_version(meta)
        if generation is None:
            generation = _new_token() if meta is None else meta["generation"]
        if meta is None:
            tx.execute(
                _CREATE_META,
                {
                    "version": FORMAT_VERSION,
                    "next_seq": 0,
                    "written": 0,
                    "clearing": True,
                    "importing": False,
                    "generation": generation,
                },
            )
        else:
            tx.execute(_START_CLEARING, {"generation": generation})
        relations = sorted(tx.execute(_RELATION_LISTING).fetchall(), key=_seq)
        entities = sorted(tx.execute(_ENTITY_LISTING).fetchall(), key=_seq)
        documents = sorted(tx.execute(_DOCUMENTS).fetchall(), key=_seq)
    for listing, statement in (
        (relations, _DELETE_RELATION_RANGE),
        (entities, _DELETE_ENTITY_RANGE),
        (documents, _DELETE_DOCUMENT_RANGE),
    ):
        for low, high in _seq_ranges(listing, _DELETE_ROWS, None):
            with database.transaction() as tx:
                tx.execute(statement, {"low": low, "high": high})
    with database.transaction() as tx:
        tx.execute(_FINISH_CLEARING)
    return len(relations) + len(entities) + len(documents)


def _written(rows: list[dict[str, Any]]) -> int:
    return sum(row.get("stored_bytes", 0) + _ROW_WRITE_BYTES for row in rows)


def _document_ids(tx: Any) -> list[str]:
    return [
        row["doc_id"] for row in sorted(tx.execute(_DOCUMENTS).fetchall(), key=_seq)
    ]


def _entity_sizes(tx: Any, names: list[str]) -> list[dict[str, Any]]:
    rows = []
    for page in _pages(list(dict.fromkeys(names)), _NAME_PAGE):
        rows.extend(tx.execute(_ENTITY_SIZES_IN, {"names": page}).fetchall())
    return rows


def _read_entities(tx: Any, names: list[str]) -> dict[str, dict[str, Any]]:
    stored = {}
    for page in _byte_pages(_entity_sizes(tx, names)):
        for row in tx.execute(
            _ENTITIES_IN, {"names": [item["name"] for item in page]}
        ).fetchall():
            stored[row["name"]] = row
    return stored


def _relation_sizes(tx: Any, pairs: Sequence[tuple[str, str]]) -> list[dict[str, Any]]:
    rows = []
    for page in _pages(list(pairs), _NAME_PAGE):
        rows.extend(
            tx.execute(
                _RELATION_SIZES_BETWEEN,
                {
                    "pairs": [
                        {"source": source, "target": target} for source, target in page
                    ]
                },
            ).fetchall()
        )
    return rows


def _read_relations(
    tx: Any, pairs: list[tuple[str, str]]
) -> dict[tuple[str, str], dict[str, Any]]:
    existing = {}
    for page in _byte_pages(_relation_sizes(tx, pairs)):
        bound = [{"source": item["source"], "target": item["target"]} for item in page]
        for row in tx.execute(_RELATIONS_BETWEEN, {"pairs": bound}).fetchall():
            existing[(row["source"], row["target"])] = row
    return existing


def _entity_degrees(tx: Any, names: list[str]) -> list[dict[str, Any]]:
    rows = []
    for page in _pages(names, _NAME_PAGE):
        rows.extend(tx.execute(_ENTITY_DEGREES_IN, {"names": page}).fetchall())
    return rows


def _incident_relations(tx: Any, names: list[str]) -> set[tuple[str, str]]:
    pairs = set()
    for page in _pages(names, _NAME_PAGE):
        for statement in (_RELATION_SIZES_FROM, _RELATION_SIZES_TO):
            for row in tx.execute(statement, {"names": page}).fetchall():
                pairs.add((row["source"], row["target"]))
    return pairs


def _seq_ranges(
    rows: list[dict[str, Any]], max_rows: int, max_bytes: int | None
) -> list[tuple[int, int]]:
    # rows come sorted by seq. Each range spans at most max_rows of them and,
    # unless max_bytes is None, at most max_bytes estimated bytes.
    ranges: list[tuple[int, int]] = []
    count = size = 0
    for row in rows:
        row_size = (row.get("stored_bytes") or 0) if max_bytes is not None else 0
        if count and (
            count == max_rows or (max_bytes is not None and size + row_size > max_bytes)
        ):
            count = size = 0
        if count == 0:
            ranges.append((row["seq"], row["seq"]))
        else:
            ranges[-1] = (ranges[-1][0], row["seq"])
        count += 1
        size += row_size
    return ranges


def _transaction_batches(
    steps: list[tuple[str, list[dict[str, Any]]]],
) -> list[list[tuple[str, list[dict[str, Any]]]]]:
    batches: list[list[tuple[str, list[dict[str, Any]]]]] = [[]]
    rows = size = 0
    for statement, items in steps:
        for item in items:
            item_rows = item.get("cost", 1)
            item_size = item.get("stored_bytes", 64)
            if rows and (
                rows + item_rows > _TRANSACTION_ROWS
                or size + item_size > _TRANSACTION_BYTES
            ):
                batches.append([])
                rows = size = 0
            batch = batches[-1]
            if not batch or batch[-1][0] != statement:
                batch.append((statement, []))
            batch[-1][1].append(item)
            rows += item_rows
            size += item_size
    return batches


def _run_steps(tx: Any, steps: list[tuple[str, list[dict[str, Any]]]]) -> None:
    for statement, items in steps:
        if statement == _MARK_RELATIONS:
            _execute_rows(tx, statement, items)
            tx.execute(_DELETE_MARKED_RELATIONS)
        elif statement == _DELETE_ENTITIES:
            for page in _pages([item["name"] for item in items], _NAME_PAGE):
                tx.execute(statement, {"names": page})
        else:
            _execute_rows(tx, statement, items)


def _execute_rows(tx: Any, statement: str, rows: list[dict[str, Any]]) -> None:
    chunk: list[dict[str, Any]] = []
    size = 0
    for row in rows:
        row_size = row.get("stored_bytes", 64)
        if chunk and (
            len(chunk) == _STATEMENT_ROWS or size + row_size > _STATEMENT_BYTES
        ):
            tx.execute(statement, {"rows": chunk})
            chunk, size = [], 0
        chunk.append(row)
        size += row_size
    if chunk:
        tx.execute(statement, {"rows": chunk})


def _pages(items: list[_T], size: int) -> Iterator[list[_T]]:
    for start in range(0, len(items), size):
        yield items[start : start + size]


def _byte_pages(rows: list[dict[str, Any]]) -> Iterator[list[dict[str, Any]]]:
    page: list[dict[str, Any]] = []
    size = 0
    for row in rows:
        row_size = row["stored_bytes"] or 0
        if page and (
            len(page) == _READ_PAGE_ROWS or size + row_size > _READ_PAGE_BYTES
        ):
            yield page
            page, size = [], 0
        page.append(row)
        size += row_size
    if page:
        yield page


def _seq(row: dict[str, Any]) -> int:
    return row["seq"]


def _path(name: str, row: dict[str, Any]) -> dict[str, list[Any]]:
    path = [name, row["b"]]
    weights = [_weight(row["w1"])]
    if row.get("c") is not None:
        path.append(row["c"])
        weights.append(_weight(row["w2"]))
    return {"path": path, "weights": weights}


def _weight(value: Any) -> Any:
    return 0 if value is None else value


def _documents_of(subgraph: nx.Graph) -> list[str]:
    documents = subgraph.graph.get("source_id")
    if not documents:
        raise ValueError(
            "a subgraph names its documents in subgraph.graph['source_id']"
        )
    return list(dict.fromkeys(_string_list(documents, "subgraph.graph['source_id']")))


def _subgraph_entities(subgraph: nx.Graph) -> dict[str, dict[str, Any]]:
    if subgraph.is_directed() or subgraph.is_multigraph():
        raise ValueError("a RAGFlow subgraph is an undirected networkx.Graph")
    entities = {}
    for name, attrs in subgraph.nodes(data=True):
        _check_text(name, "an entity name")
        _entity_row(name, attrs)
        entities[name] = attrs
    return entities


def _subgraph_relations(
    subgraph: nx.Graph,
    entities: dict[str, dict[str, Any]],
) -> dict[tuple[str, str], dict[str, Any]]:
    relations = {}
    for source, target, attrs in subgraph.edges(data=True):
        pair = _pair(source, target)
        _relation_row(pair, attrs)
        relations[pair] = attrs
    return relations


def _entity_row(name: str, attrs: dict[str, Any]) -> dict[str, Any]:
    what = f"entity {_brief(name)}"
    description = attrs.get("description")
    if not isinstance(description, str):
        raise ValueError(f"{what} needs a description string")
    source_id = _source_ids(attrs.get("source_id"), what)
    entity_type = attrs.get("entity_type")
    typed = {"description", "source_id"}
    if isinstance(entity_type, str):
        typed.add("entity_type")
    else:
        entity_type = None
    attributes = _attributes(
        {
            key: value
            for key, value in attrs.items()
            if key not in typed and key not in DERIVED_NODE_ATTRIBUTES
        },
        what,
    )
    stored_bytes = (
        _size(name)
        + _size(entity_type or "")
        + _size(description)
        + _list_size(source_id)
        + _size(attributes or "")
    )
    if stored_bytes > MAX_ENTITY_BYTES:
        raise ValueError(
            f"{what} would store {stored_bytes} bytes, more than the "
            f"{MAX_ENTITY_BYTES} a two-hop traversal can hold"
        )
    return {
        "name": name,
        "entity_type": entity_type,
        "description": description,
        "source_id": source_id,
        "attributes": attributes,
        "stored_bytes": stored_bytes,
    }


def _relation_row(pair: tuple[str, str], attrs: dict[str, Any]) -> dict[str, Any]:
    what = f"relation {_brief(pair)}"
    description = attrs.get("description")
    if not isinstance(description, str):
        raise ValueError(f"{what} needs a description string")
    source_id = _source_ids(attrs.get("source_id"), what)
    typed = {"description", "source_id"}
    weight = attrs.get("weight")
    if _is_number(weight):
        typed.add("weight")
    else:
        weight = None
    keywords = attrs.get("keywords")
    if isinstance(keywords, list) and all(
        isinstance(keyword, str) for keyword in keywords
    ):
        typed.add("keywords")
    else:
        keywords = None
    attributes = _attributes(
        {key: value for key, value in attrs.items() if key not in typed}, what
    )
    stored_bytes = (
        _size(pair[0])
        + _size(pair[1])
        + _size(description)
        + _list_size(keywords or [])
        + _list_size(source_id)
        + _size(attributes or "")
    )
    if stored_bytes > MAX_RELATION_BYTES:
        raise ValueError(
            f"{what} would store {stored_bytes} bytes, more than the "
            f"{MAX_RELATION_BYTES} allowed"
        )
    return {
        "source": pair[0],
        "target": pair[1],
        "weight": weight,
        "description": description,
        "keywords": keywords,
        "source_id": source_id,
        "attributes": attributes,
        "stored_bytes": stored_bytes,
    }


def _node_attributes(row: dict[str, Any]) -> dict[str, Any]:
    typed = {"description": row["description"], "source_id": list(row["source_id"])}
    if row["entity_type"] is not None:
        typed["entity_type"] = row["entity_type"]
    return _ordered(_NODE_ORDER, typed, _load(row["attributes"]))


def _edge_attributes(row: dict[str, Any]) -> dict[str, Any]:
    typed = {"description": row["description"], "source_id": list(row["source_id"])}
    if row["weight"] is not None:
        typed["weight"] = row["weight"]
    if row["keywords"] is not None:
        typed["keywords"] = list(row["keywords"])
    return _ordered(_EDGE_ORDER, typed, _load(row["attributes"]))


def _ordered(
    order: tuple[str, ...], typed: dict[str, Any], extra: dict[str, Any]
) -> dict[str, Any]:
    attrs = {}
    for key in order:
        if key in typed:
            attrs[key] = typed.pop(key)
        elif key in extra:
            attrs[key] = extra.pop(key)
    attrs.update(typed)
    attrs.update(extra)
    return attrs


def _attributes(extra: dict[str, Any], what: str) -> str | None:
    if not extra:
        return None
    try:
        return json.dumps(extra, ensure_ascii=False, allow_nan=False)
    except (TypeError, ValueError) as error:
        raise ValueError(f"the attributes of {what} are not JSON: {error}") from None


def _load(attributes: str | None) -> dict[str, Any]:
    return json.loads(attributes) if attributes else {}


def _string_list(value: Any, what: str) -> list[str]:
    if not isinstance(value, (list, tuple)) or not all(
        isinstance(item, str) for item in value
    ):
        raise ValueError(f"{what} must be a list of strings")
    return list(value)


def _source_ids(value: Any, what: str) -> list[str]:
    # RAGFlow deletes a graph chunk left without documents, and so does
    # remove_document, so an entity or relation always names one.
    source_id = _string_list(value, f"the source_id of {what}")
    if not source_id:
        raise ValueError(f"the source_id of {what} must name at least one document")
    return source_id


def _names(values: Iterable[Any], what: str, *, ordered: bool = False) -> Any:
    names = list(values) if ordered else set(values)
    for name in names:
        _check_text(name, f"every name in {what}")
    return names


def _pairs(values: Iterable[Any], what: str) -> set[tuple[str, str]]:
    pairs = set()
    for value in values:
        if not isinstance(value, tuple) or len(value) != 2:
            raise ValueError(f"every edge in {what} must be a pair of names")
        _check_text(value[0], f"every name in {what}")
        _check_text(value[1], f"every name in {what}")
        pairs.add(_pair(*value))
    return pairs


def _pair(source: str, target: str) -> tuple[str, str]:
    return (source, target) if source < target else (target, source)


def _check_text(value: Any, what: str) -> None:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{what} must be a non-empty string")


def _check_positive_int(value: Any, what: str) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{what} must be a positive integer")


def _is_number(value: Any) -> bool:
    return (
        not isinstance(value, bool)
        and isinstance(value, (int, float))
        and math.isfinite(value)
    )


def _size(text: str) -> int:
    return len(text.encode("utf-8"))


def _list_size(items: list[str]) -> int:
    return sum(_size(item) + 8 for item in items)


def _brief(value: Any) -> str:
    text = repr(value)
    return text if len(text) <= 80 else text[:77] + "..."
