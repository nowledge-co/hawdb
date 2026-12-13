# Copyright 2026 Nowledge
# SPDX-License-Identifier: Apache-2.0
"""Generate explicit Cypher fixtures and independent typed result digests."""
import argparse
from collections import Counter
import hashlib
import json
import pathlib


MAX_SHORTEST_PATH_HOPS = 256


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


def batched_bridges(target):
    # Preserve ascending discovery order on both sides of the shortest path.
    for start in range(1, target, 64):
        bridges = list(range(start, min(start + 64, target)))
        yield (f"UNWIND {bridges} AS bridge MATCH (a:Probe {{id: 0}}), "
               "(b:Probe {id: bridge}) CREATE (a)-[:LINK]->(b)")
        yield (f"UNWIND {bridges} AS bridge MATCH (b:Probe {{id: bridge}}), "
               f"(c:Probe {{id: {target}}}) CREATE (b)-[:LINK]->(c)")


def generate(rows, width, concurrency, iterations, shape="plain", graph_topology="cycle"):
    body = "x" * width
    payload = [body, [1, None, 2]] if shape == "nested" else body
    literal = f"['{body}', [1, NULL, 2]]" if shape == "nested" else f"'{body}'"
    def score(index):
        return 0 if shape == "skew" and index < rows * 7 // 8 else rows - index
    def bucket(index):
        return 0 if shape == "skew" and index < rows * 7 // 8 else index % 8
    groups = Counter(bucket(index) for index in range(rows))
    setup = []
    for start in range(0, rows, 64):
        nodes = [f"(:Probe {{id: {index}, score: {score(index)}, bucket: {bucket(index)}, payload: {literal}}})"
                 for index in range(start, min(rows, start + 64))]
        setup.append("CREATE " + ", ".join(nodes))
    sorted_rows = sorted([(index, score(index), payload) for index in range(rows)], key=lambda row: (row[1], row[0]))
    workloads = {
        "scan": (f"MATCH (n:Probe) WHERE n.id = {rows - 1} RETURN n.id AS id, n.payload AS payload",
                 ["id", "payload"], [(rows - 1, payload)]),
        "sort": ("MATCH (n:Probe) RETURN n.id AS id, n.score AS score, n.payload AS payload ORDER BY n.score, n.id",
                 ["id", "score", "payload"], sorted_rows),
        "topn": ("MATCH (n:Probe) RETURN n.id AS id, n.score AS score, n.payload AS payload ORDER BY n.score, n.id LIMIT 10",
                 ["id", "score", "payload"], sorted_rows[:10]),
        "distinct": ("MATCH (n:Probe) RETURN DISTINCT n.bucket AS bucket ORDER BY bucket",
                     ["bucket"], [(index,) for index in sorted(groups)]),
        "aggregate": ("MATCH (n:Probe) RETURN n.bucket AS bucket, count(*) AS total ORDER BY bucket",
                      ["bucket", "total"], sorted(groups.items())),
        "join": ("MATCH (a:Probe), (b:Probe) WHERE a.id = b.id RETURN a.id AS id, b.score AS score ORDER BY id",
                 ["id", "score"], [(index, score(index)) for index in range(rows)]),
    }
    workloads["multi_join"] = (
        "MATCH (a:Probe), (b:Probe), (c:Probe) WHERE a.id = b.id AND b.id = c.id RETURN a.id AS id, c.score AS score ORDER BY id",
        ["id", "score"], [(index, score(index)) for index in range(rows)],
    )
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
        graph["setup"] = setup + ["CREATE INDEX ON :Probe(id)"]
        if graph_topology in ("fanout", "batched-fanout") and rows >= 3:
            edges = []
            if graph_topology == "batched-fanout":
                graph["setup"].extend(batched_bridges(rows - 1))
            else:
                edges = [(0, index) for index in range(1, rows - 1)]
                edges += [(index, rows - 1) for index in range(1, rows - 1)]
            edges += [(rows - 1, 0), (0, 1)]
            expected_path = [0, 1, rows - 1]
        else:
            # Keep the last node as the target and stay within the engine's
            # bounded shortest-path contract even for larger data fixtures.
            expected_path = list(range(min(rows - 1, MAX_SHORTEST_PATH_HOPS))) + [rows - 1]
            edges = list(zip(expected_path, expected_path[1:])) + [(rows - 1, 0)]
        graph["setup"] += [
            f"MATCH (a:Probe {{id: {left}}}), (b:Probe {{id: {right}}}) CREATE (a)-[:LINK]->(b)"
            for left, right in edges
        ]
        hop_limit = len(expected_path) - 1
        graph["queries"] = [f"MATCH (a:Probe {{id: 0}}), (b:Probe {{id: {rows - 1}}}) MATCH p = shortestPath((a)-[:LINK*1..{hop_limit}]->(b)) RETURN properties(nodes(p), 'id') AS ids"]
        graph["expected_sha256"] = [digest(["ids"], [(expected_path,)])]
        manifests["graph"] = graph
    return manifests


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("output", type=pathlib.Path)
    parser.add_argument("--rows", type=int, default=128)
    parser.add_argument("--width", type=int, default=32)
    parser.add_argument("--concurrency", type=int, default=1)
    parser.add_argument("--iterations", type=int, default=100)
    parser.add_argument("--shape", choices=("plain", "nested", "skew"), default="plain")
    parser.add_argument("--graph-topology", choices=("cycle", "fanout", "batched-fanout"), default="cycle")
    parser.add_argument("--blocking-bytes", type=int, default=1048576)
    parser.add_argument("--pool-bytes", type=int, default=1073741824)
    parser.add_argument("--hard-bytes", type=int, default=67108864)
    parser.add_argument("--initial-bytes", type=int, default=65536)
    args = parser.parse_args()
    if min(args.rows, args.concurrency, args.iterations) <= 0 or args.width < 0:
        parser.error("rows, concurrency and iterations must be positive; width nonnegative")
    if min(args.blocking_bytes, args.pool_bytes, args.hard_bytes, args.initial_bytes) <= 0 or args.initial_bytes > args.hard_bytes:
        parser.error("budgets must be positive and initial cannot exceed hard")
    args.output.mkdir()
    for name, manifest in generate(args.rows, args.width, args.concurrency, args.iterations, args.shape, args.graph_topology).items():
        manifest.update(blocking_bytes=args.blocking_bytes, pool_bytes=args.pool_bytes,
                        hard_bytes=args.hard_bytes, initial_bytes=args.initial_bytes)
        with (args.output / f"{name}.json").open("x") as output:
            json.dump(manifest, output, indent=2)
            output.write("\n")


if __name__ == "__main__":
    main()
