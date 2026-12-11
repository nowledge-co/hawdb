# Copyright 2026 Nowledge
# SPDX-License-Identifier: Apache-2.0
"""Generate explicit Cypher fixtures and independent typed result digests."""
import argparse
import hashlib
import json
import pathlib


def typed(value):
    if value is None:
        return {"type": "null"}
    if isinstance(value, int):
        return {"type": "int", "value": value}
    if isinstance(value, str):
        return {"type": "string", "value": value}
    if isinstance(value, list):
        return {"type": "list", "values": [typed(item) for item in value]}
    raise TypeError(value)


def digest(columns, rows):
    assert all(len(row) == len(columns) for row in rows)
    value = {"columns": columns, "rows": [
        {key: typed(item) for key, item in zip(columns, row)}
        for row in rows
    ]}
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


def generate(rows, width, concurrency, iterations):
    payload = "x" * width
    setup = []
    for start in range(0, rows, 64):
        nodes = [f"(:Probe {{id: {index}, score: {rows - index}, bucket: {index % 8}, payload: '{payload}'}})"
                 for index in range(start, min(rows, start + 64))]
        setup.append("CREATE " + ", ".join(nodes))
    sorted_rows = [(index, rows - index, payload) for index in reversed(range(rows))]
    workloads = {
        "scan": (f"MATCH (n:Probe) WHERE n.id = {rows - 1} RETURN n.id AS id, n.payload AS payload",
                 ["id", "payload"], [(rows - 1, payload)]),
        "sort": ("MATCH (n:Probe) RETURN n.id AS id, n.score AS score, n.payload AS payload ORDER BY n.score, n.id",
                 ["id", "score", "payload"], sorted_rows),
        "topn": ("MATCH (n:Probe) RETURN n.id AS id, n.score AS score, n.payload AS payload ORDER BY n.score, n.id LIMIT 10",
                 ["id", "score", "payload"], sorted_rows[:10]),
        "distinct": ("MATCH (n:Probe) RETURN DISTINCT n.bucket AS bucket ORDER BY bucket",
                     ["bucket"], [(index,) for index in range(min(rows, 8))]),
        "aggregate": ("MATCH (n:Probe) RETURN n.bucket AS bucket, count(*) AS total ORDER BY bucket",
                      ["bucket", "total"], [(index, len(range(index, rows, 8))) for index in range(min(rows, 8))]),
        "join": ("MATCH (a:Probe), (b:Probe) WHERE a.id = b.id RETURN a.id AS id, b.score AS score ORDER BY id",
                 ["id", "score"], [(index, rows - index) for index in range(rows)]),
    }
    manifests = {name: {
        "setup": setup, "queries": [query], "concurrency": concurrency,
        "iterations": iterations, "warmup_iterations": 2, "timeout_ms": 30000,
        "blocking_bytes": 1048576, "pool_bytes": 1073741824,
        "initial_bytes": 65536, "hard_bytes": 67108864,
        "expected_sha256": [digest(columns, expected)],
    } for name, (query, columns, expected) in workloads.items()}
    mixed = dict(manifests["sort"])
    mixed["queries"] = manifests["sort"]["queries"] + manifests["scan"]["queries"]
    mixed["expected_sha256"] = manifests["sort"]["expected_sha256"] + manifests["scan"]["expected_sha256"]
    if concurrency > 1:
        mixed["worker_queries"] = [0] + [1] * (concurrency - 1)
    manifests["mixed"] = mixed
    if rows > 1:
        graph = dict(manifests["scan"])
        graph["setup"] = setup + [
            f"MATCH (a:Probe {{id: {index}}}), (b:Probe {{id: {(index + 1) % rows}}}) CREATE (a)-[:LINK]->(b)"
            for index in range(rows)
        ]
        graph["queries"] = [f"MATCH (a:Probe {{id: 0}}), (b:Probe {{id: {rows - 1}}}) MATCH p = shortestPath((a)-[:LINK*1..{rows}]->(b)) RETURN properties(nodes(p), 'id') AS ids"]
        graph["expected_sha256"] = [digest(["ids"], [(list(range(rows)),)])]
        manifests["graph"] = graph
    return manifests


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("output", type=pathlib.Path)
    parser.add_argument("--rows", type=int, default=128)
    parser.add_argument("--width", type=int, default=32)
    parser.add_argument("--concurrency", type=int, default=1)
    parser.add_argument("--iterations", type=int, default=100)
    args = parser.parse_args()
    if min(args.rows, args.concurrency, args.iterations) <= 0 or args.width < 0:
        parser.error("rows, concurrency and iterations must be positive; width nonnegative")
    args.output.mkdir()
    for name, manifest in generate(args.rows, args.width, args.concurrency, args.iterations).items():
        with (args.output / f"{name}.json").open("x") as output:
            json.dump(manifest, output, indent=2)
            output.write("\n")


if __name__ == "__main__":
    main()
