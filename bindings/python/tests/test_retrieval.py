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

"""End-to-end tests for Python retrieval bindings (vector index, full-text, hybrid)."""

import threading

import pytest

import hawdb


def test_vector_index_node_property_lifecycle_and_cypher(tmp_path):
    if not hawdb.capabilities()["vector_search"]:
        pytest.skip("vector_search capability not compiled")

    db_path = tmp_path / "db"
    idx_dir = tmp_path / "idx_doc"
    with hawdb.open(db_path) as db:
        db.execute("CREATE NODE TABLE Document")
        db.execute("CREATE PROPERTY ON NODE TABLE Document(embedding) TYPE VECTOR(2)")
        for doc_id, coords in [(1, [1.0, 0.0]), (2, [0.0, 1.0]), (3, [-1.0, 0.0])]:
            db.execute(
                "CREATE (:Document {id: $id, embedding: $embedding})",
                {"id": doc_id, "embedding": {"$vector": coords}},
            )

        with db.create_vector_index(
            "doc_emb",
            idx_dir,
            table="Document",
            property="embedding",
            distance="cosine",
            backend="diskann",
        ) as index:
            assert index.is_open
            assert index.name == "doc_emb"
            assert index.document_count == 3
            assert index.dimension == 2
            assert index.distance == "cosine"
            assert index.backend == "diskann"
            assert index.target_kind == "node_property"
            assert index.target_table == "Document"
            assert index.target_field == "embedding"

            status = db.vector_index_status("doc_emb")
            assert status["state"] == "active"

            hits = db.vector_search(index, [1.0, 0.0], top_k=2, candidates=8)
            assert len(hits) == 2
            assert abs(hits[0]["distance"]) < 1e-6

            rows = db.query_vector_index(
                index,
                "CALL vector_index_search('doc_emb', $q, candidates := 8, topK := 2) "
                "YIELD node AS n, distance RETURN n.id AS id, distance ORDER BY distance, id",
                {"q": {"$vector": [1.0, 0.0]}},
            )
            assert [row["id"] for row in rows] == [1, 2]

            db.execute(
                "CREATE (:Document {id: $id, embedding: $embedding})",
                {"id": 4, "embedding": {"$vector": [0.99, 0.01]}},
            )
            report = db.catch_up_vector_index(index)
            assert report["upserted_vectors"] == 1
            assert index.document_count == 4

            db.rebuild_vector_index(index)

        with db.open_vector_index("doc_emb", idx_dir) as reopened:
            assert reopened.document_count == 4

        db.unregister_vector_index("doc_emb")
        with pytest.raises(hawdb.exceptions.ExecutionError):
            db.vector_index_status("doc_emb")


def test_vector_index_sql_column_and_sql_query(tmp_path):
    if not hawdb.capabilities()["vector_search"]:
        pytest.skip("vector_search capability not compiled")

    db_path = tmp_path / "db"
    idx_dir = tmp_path / "idx_sql"
    with hawdb.open(db_path) as db:
        db.execute_sql("CREATE TABLE items (id BIGINT PRIMARY KEY, embedding VECTOR(2))")
        for row_id, coords in [(1, [1.0, 0.0]), (2, [0.0, 1.0])]:
            db.execute_sql(
                "INSERT INTO items (id, embedding) VALUES ($1, $2)",
                [row_id, {"$vector": coords}],
            )

        with db.create_vector_index(
            "items_emb",
            idx_dir,
            table="items",
            column="embedding",
            distance="euclidean",
            backend="rabitq",
            transform_seed=42,
        ) as index:
            assert index.target_kind == "sql_column"
            assert index.backend == "rabitq"
            assert index.distance == "euclidean"

            rows = db.query_vector_index_sql(
                index,
                "SELECT id, distance FROM vector_index_search('items_emb', $1, candidates => 2, top_k => 2) "
                "ORDER BY distance, id",
                [{"$vector": [1.0, 0.0]}],
            )
            assert [row["id"] for row in rows] == [1, 2]


def test_fulltext_hybrid_and_retrieve_knowledge():
    caps = hawdb.capabilities()
    if not caps["full_text_search"]:
        pytest.skip("full_text_search capability not compiled")

    with hawdb.open() as db:
        db.execute(
            "CREATE (:Memory {id: 'm1', title: 'Graph storage', "
            "content: 'Native adjacency lists in HawDB'})"
        )
        db.execute(
            "CREATE (:Memory {id: 'm2', title: 'Vector indexing', "
            "content: 'DiskANN and RaBitQ approximate search'})"
        )

        with db.build_search_projection() as projection:
            assert projection.is_open
            assert projection.document_count == 2

            res = projection.search("adjacency", mode="text", limit=5)
            assert [hit["external_id"] for hit in res["hits"]] == ["m1"]

            db.execute(
                "CREATE (:Memory {id: 'm3', title: 'Hybrid retrieval', "
                "content: 'RRF fusion combines BM25 and vectors'})"
            )
            summary = db.rebuild_search_projection(projection)
            assert summary["indexed_documents"] == 3

        ft_hits = db.fulltext_search("fusion", limit=5)
        assert [hit["external_id"] for hit in ft_hits] == ["m3"]

        rk = db.retrieve_knowledge("DiskANN", limit=5)
        assert [hit["external_id"] for hit in rk["hits"]] == ["m2"]

    if caps["vector_search"]:
        with hawdb.SearchProjection() as hybrid:
            hybrid.upsert_document(
                "both", "Graph retrieval", "Hybrid ranking evidence", embedding=[1.0, 0.0]
            )
            hybrid.upsert_document(
                "vec_only", "Embedding", "Vector candidate", embedding=[0.9, 0.1]
            )
            hybrid.upsert_document(
                "txt_only", "Graph retrieval", "Graph graph", embedding=[0.0, 1.0]
            )
            hy_res = hybrid.search("graph", [1.0, 0.0], mode="hybrid", limit=10)
            first = hy_res["hits"][0]
            assert first["id"] == "both"
            assert first["vector_rank"] == 1
            assert first["rrf_score"] > 0.0
            assert first["vector_score"] > 0.99
            assert first["text_score"] > 0.0


def test_retrieval_handles_reject_cross_thread_use():
    caps = hawdb.capabilities()
    if not (caps["full_text_search"] or caps["vector_search"]):
        pytest.skip("search capability not compiled")

    with hawdb.open() as db:
        with db.build_search_projection() as projection:
            errors = []

            def worker():
                try:
                    _ = projection.document_count
                except RuntimeError as exc:
                    errors.append(exc)

            thread = threading.Thread(target=worker)
            thread.start()
            thread.join()
            assert len(errors) == 1
            assert "thread" in str(errors[0])


def test_invalid_retrieval_arguments(tmp_path):
    with hawdb.open() as db:
        if hawdb.capabilities()["vector_search"]:
            with pytest.raises(ValueError):
                db.create_vector_index(
                    "bad",
                    tmp_path / "idx",
                    table="Document",
                    column="col",
                    property="prop",
                )
            with pytest.raises(ValueError):
                db.create_vector_index(
                    "bad",
                    tmp_path / "idx",
                    table="Document",
                    property="embedding",
                    distance="manhattan",
                )
            with pytest.raises(ValueError):
                db.create_vector_index(
                    "bad",
                    tmp_path / "idx",
                    table="Document",
                    property="embedding",
                    backend="hnsw",
                )

        if hawdb.capabilities()["full_text_search"]:
            with pytest.raises(ValueError):
                db.hybrid_search("test", mode="unknown")
            with pytest.raises(ValueError):
                db.hybrid_search("test", mode="text", vector_weight=-1.0)
