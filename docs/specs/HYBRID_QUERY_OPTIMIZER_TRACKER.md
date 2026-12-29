# Hybrid query optimizer tracker

[Parent issue #2961](https://github.com/nowledge-co/hawdb/issues/2961) tracks implementation
and live status. This proposal covers vector retrieval with structured filters,
full-text ranking, or both. It changes no runtime defaults.

## Delivery order

| Priority | Issue | Deliverable | Depends on |
| --- | --- | --- | --- |
| P0 | [#2962](https://github.com/nowledge-co/hawdb/issues/2962) | Benchmark hybrid plans and expose execution diagnostics | None |
| P0 | [#2963](https://github.com/nowledge-co/hawdb/issues/2963) | Cost exact prefilter, filtered ANN and vector-first plans | #2962 |
| P0 | [#2964](https://github.com/nowledge-co/hawdb/issues/2964) | Share eligibility across vector and BM25 scans and defer hydration | #2962 |
| P1 | [#2965](https://github.com/nowledge-co/hawdb/issues/2965) | Resume vector scans across residual filtering and LIMIT | #2962, #2963 |
| P1 | [#2966](https://github.com/nowledge-co/hawdb/issues/2966) | Adapt vector and BM25 depth under explicit fusion semantics | #2962, #2965 |
| P2 | [#2967](https://github.com/nowledge-co/hawdb/issues/2967) | Estimate local filter pass rates for vector neighborhoods | #2962, #2963 |
| P2 | [#2968](https://github.com/nowledge-co/hawdb/issues/2968) | Evaluate learned hybrid plan selection against the analytical baseline | #2962, #2963, #2967 |

Start with reproducible comparisons. The first cost model can compare exact and
filtered graph paths before vector-first refill is available. The statistics work
can proceed independently of fusion. The last task can conclude with a decision
to keep the analytical planner.

## Which plans are legal?

| Query contract | Candidate plans | Correctness check |
| --- | --- | --- |
| Exact nearest neighbors with a filter | Scan eligible vectors or exhaustively score and filter before truncation | Match exhaustive IDs, order, ties and scores |
| Approximate nearest neighbors with a filter | Exact scan, filtered graph traversal, or vector-first with batched eligibility probes and refill | Enforce every hard predicate and measure recall against the exact eligible set |
| Mandatory text match | Use the complete matching ID set as a semi-join when affordable, or test membership while retrieving | A truncated BM25 ranking cannot stand in for all matches |
| Soft lexical signal | Fuse independently ranked streams over the same eligible domain | Keep vector-only and text-only hits eligible |
| Text reranking of vector hits | Score the specified vector candidate set | Preserve its declared cutoff and scoring function |

For example, a space filter may retain 10% of a corpus and almost none of the
nearest neighbors. A planner that assumes independent predicates will predict
about 100 probes for ten hits. Test this estimate against the observed survival
rate before using it to size the next batch. A budget stop must remain
distinguishable from exhausting all eligible rows.

## Reuse and execution boundaries

- Reuse [filtered DiskANN](FILTERED_DISKANN_SPEC.md), including its adaptive
  exact completion. Compare the cost of starting traversal with scanning a small
  eligible set immediately. Include ID mapping, random reads and reranking.
- Pin visibility, policy and projection generation for both legs. Share only
  equivalent predicates. Preserve missing-key defaults and recheck residuals
  before deciding that enough hits survived. Delay large payload reads when
  neither filtering nor scoring needs them.
- Treat SQLite as an external producer of eligible IDs in a host fixture.
  Require evidence that each mapping and snapshot is compatible before reuse.
  Fall back to the verified host path if available, otherwise report the mismatch.
  No production SQLite dependency is proposed.
- Preserve [vector scoring](../SEARCH_VECTOR_SCORING.md) and each caller's
  fusion contract. For complete weighted reciprocal rank fusion, bound both
  unseen documents and missing contributions to known documents. Require
  proof of final ordering and any exposed scores. An approximate graph
  frontier alone cannot certify an exact ranking. Changing an intentionally
  truncated window or a host scoring formula needs separate approval.

## Evidence for rollout

Compare legal forced plans with automatic selection on identical snapshots.
Vary filter cardinality and vector correlation independently. Include small
and large inputs, cold and warm caches, missing metadata, ties, deep lexical
matches, cancellation and budget exhaustion. Record revision, hardware, seed,
profile, query, parameters and sample counts with the replay command.

Report planner time, p50/p95/p99, peak admitted memory, distance evaluations,
posting visits, bytes read, hydration batches and refill rounds. Pair latency
with recall, underfill and exact agreement where applicable. Separate engine
measurements from host results. Define acceptable quality and resource limits
before changing defaults.

## Research references

- [VBASE](https://www.usenix.org/conference/osdi23/presentation/zhang-qianxi) motivates resumable similarity operators.
- [ACORN](https://arxiv.org/abs/2403.04871) explores predicate-aware graph traversal on HNSW.
- [Filtered ANN system analysis](https://arxiv.org/abs/2602.11443) motivates measuring local and global selectivity.
- [Filtered ANN cost estimation](https://arxiv.org/abs/2602.06721) explores correlation-aware estimates.
- [Exact adaptive hybrid retrieval](https://arxiv.org/abs/2608.07152) studies complete-list fusion under provable bounds.
