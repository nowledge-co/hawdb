# Workload integration plan

Only the SNB-derived friendship subset, synthetic star and reopen measurements
are implemented. Keep future scenarios manual, independent and library-first.
Use the existing scenario manifest, exact parameter bindings, per-trial samples
and fail-closed comparison. Version the manifest when adding new result types.
Maintain separate fixtures for different schemas. Freeze source revision,
license, file hashes, conversion rules, excluded rows and query coverage.
Do not redistribute third-party inputs until data and query rights are checked.

## P1 ? LSQB

Use the [nine upstream patterns](https://github.com/ldbc/lsqb) with the
projected foreign-key layout. Start with the example scale and add SF1 once
counts agree. The current Person/KNOWS projection drops required labels.
Create a separate import plan retaining edge direction, types and multiplicity.
Map each upstream query to one parameterized Cypher statement. Freeze expected
counts from an independent reference implementation and verify all nine IDs.
Record plan fingerprint, estimated and observed cardinality where available,
query memory, spills and wall time. Compare plan changes at equal cardinality.
Report unsupported patterns explicitly and never score incomplete coverage.

## P1 ? Concurrent Graph

Reuse the persistent graph, with a fresh writable copy per run. Use embedded
ConcurrentDatabase sessions and a start barrier. Freeze per-client traces of
neighborhood reads, new edges and property updates. Test disjoint partitions
and a shared hot hub at 1, 2, 4 and 8 clients, first read-only and then 95/5
and 80/20 read/write mixes. Record successful commits per second, end-to-end
p99 including retries, conflict categories, retry exhaustion and WAL growth.
Keep synchronous commits. Retry only known aborts. Reconcile unique operation
IDs against a same-transaction ledger and graph invariants after reopen.
Schedules need not yield identical order. Unknown outcomes fail qualification.

## P1 ? WDBench

Pin a [Wikidata truthy dump](https://www.wikidata.org/wiki/Wikidata:Database_download)
and select deterministic neighborhoods with stable QIDs and direct predicates.
Record boundary cuts. Compare only against an RDF oracle over that exact slice.
Start with stars, chains and joins from [WDBench](https://github.com/MillenniumDB/WDBench).
Document set versus bag semantics, repeated edges and missing bindings.
Support paths only where endpoint semantics agree. Track per-pattern p95,
intermediate row growth, timeouts and unsupported queries. Keep an explicit
mapping from original query IDs to translated forms.

## P1 ? GraphRAG retrieval

Freeze corpus, chunk IDs, graph edges, embeddings, queries and supporting
evidence sets from a licensed multi-hop corpus. Review the [dataset notices](https://github.com/microsoft/graphrag-benchmarking-datasets/blob/main/NOTICE.md)
before selection. Use fixed query vectors and a fixed candidate budget.
Compare lexical, vector, hybrid, hybrid plus one hop and hybrid plus two hops.
Time seed retrieval, expansion, deduplication and final evidence selection
separately. Report evidence Recall@20, complete evidence-set hits, nDCG,
p99, expansion ratio and peak memory. Require zero cross-Space leakage,
stable tie-breaking and exact evidence IDs for deterministic controls.
No LLM or external embedding call belongs in the timed path.

## P2 ? FinBench

Pin the [transaction workload](https://ldbcouncil.org/benchmarks/finbench/)
and its parameter generator. Start with time-windowed transfers between
accounts, high-degree bounded expansion and a transfer plus risk read in a
single transaction. Validate timestamps, truncation order and edge identity
against a reference before timing. Reuse the concurrency ledger and test
isolation separately. Measure hot-account aborts, commit p99 and matched
edges per accepted result. Keep derived subsets separate from official scores.
