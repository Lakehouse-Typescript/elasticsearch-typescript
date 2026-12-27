# Bulk indexing benchmark

Run the local benchmark with a document count and batch size:

```sh
npm run bench:bulk -- 10000 1000
```

The benchmark uses a temporary data directory, small four-field documents,
`refresh=false`, and the normal server durability settings. Its output includes
the runtime and machine details, request latency percentiles, encoded request
bytes, and end-to-end documents per second. Keep those settings and the
reported environment together when comparing runs.

Long runs also report throughput and memory in windows of at least 10,000
documents. Set `BENCH_PROGRESS=1` to print each window as it completes. The
benchmark refreshes and verifies the final document count after timing.

Two 10,000-document runs on 2026-12-20 measured 436 and 613 documents per
second on Node.js 24.16.0, Linux x64, and a 12th Gen Intel Core i9-12900HK
with 20 logical cores. This establishes an observed local range for later
comparisons.

A 10,000-document run after shard-log batching measured 884 documents per
second on the same machine. Request latency was 1,072.72 ms at the median and
1,417.90 ms at p95.

Three subsequent runs after event-log and node-metrics optimizations measured
939, 1,604, and 1,663 documents per second on the same machine and runtime.

Three sequential runs on 2026-12-21 measured 5,638, 5,683, and 5,349
documents per second with the same 10,000-document, 1,000-document batch
workload. Request latency was 159.77–162.54 ms at the median and 289.06–345.96
ms at p95.

The proposed local milestones are 1,000 documents per second, followed by
5,000 documents per second. Run the same workload on an idle host when
evaluating changes, and use the reported environment to compare results.

## Compare runs

Build the package and save each run as JSON.

```sh
npm run build
node benchmarks/bulk-indexing.mjs > baseline.json
node benchmarks/bulk-indexing.mjs > candidate.json
node benchmarks/compare-bulk.mjs baseline.json candidate.json
```

The comparison reports median throughput and p95 latency across runs. Add
`--max-regression-percent=20` to return a failure when throughput falls by more
than 20%. The comparison checks that the workload and recorded environment match.

## Search window benchmark

Build the package, then run the in-memory search benchmark with a document count and iteration count.

```sh
npm run build
node benchmarks/search-window.mjs 200000 15
```

Pass a second build's `dist` directory as the last argument to alternate both builds and check identical hits, totals and scores.

```sh
node benchmarks/search-window.mjs 200000 15 ../baseline/dist
```

The benchmark searches four synthetic shards. It measures match-all scoring, field sorting, cursor pagination,
a two-field sort with tracked scores, and a size-zero count. It excludes indexing, storage, HTTP and four warm-up runs per query.
