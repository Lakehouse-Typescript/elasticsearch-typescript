import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { compareBulkBenchmarks } from "../benchmarks/compare-bulk.mjs";

function benchmark(throughput = [100, 110, 90]) {
  return {
    documents: 1000,
    operations: 1000,
    batchSize: 100,
    runCount: throughput.length,
    requestCount: 10,
    requestBytes: 50000,
    refresh: false,
    nodeVersion: "v24.0.0",
    platform: "linux-x64",
    cpuModel: "test CPU",
    cpuLogicalCores: 8,
    runs: throughput.map((documentsPerSecond) => ({
      documentsPerSecond,
      requestLatencyMs: { p95: 10 },
    })),
  };
}

test("compares median throughput and latency with an optional threshold", () => {
  const candidate = benchmark([70, 80, 90]);
  candidate.runs[0].requestLatencyMs.p95 = 15;
  candidate.runs[1].requestLatencyMs.p95 = 15;
  const result = compareBulkBenchmarks(benchmark(), candidate, 15);
  assert.equal(result.throughputChangePercent, -20);
  assert.equal(result.p95LatencyChangePercent, 50);
  assert.equal(result.passed, false);
  assert.equal(compareBulkBenchmarks(benchmark(), candidate, 20).passed, true);
  assert.equal(compareBulkBenchmarks(benchmark(), candidate).passed, undefined);
});

test("rejects different workloads and incomplete samples", () => {
  assert.throws(() => compareBulkBenchmarks(benchmark(), { ...benchmark(), batchSize: 200 }), /batchSize/);
  assert.throws(() => compareBulkBenchmarks(benchmark(), { ...benchmark(), runs: [] }), /one entry per run/);
  assert.throws(() => compareBulkBenchmarks(benchmark(), benchmark(), -1), /between 0 and 100/);
  const invalid = benchmark();
  invalid.runs[0].requestLatencyMs.p95 = 0;
  assert.throws(() => compareBulkBenchmarks(benchmark(), invalid), /positive throughput and p95/);
});

test("reports threshold failures through the command exit status", async () => {
  const directory = await mkdtemp(join(tmpdir(), "bulk-comparison-test-"));
  try {
    const baseline = join(directory, "baseline.json");
    const candidate = join(directory, "candidate.json");
    await writeFile(baseline, JSON.stringify(benchmark()));
    await writeFile(candidate, JSON.stringify(benchmark([50, 50, 50])));
    const script = fileURLToPath(new URL("../benchmarks/compare-bulk.mjs", import.meta.url));
    const run = (threshold) => spawnSync(process.execPath, [script, baseline, candidate, threshold], {
      encoding: "utf8",
    });
    assert.equal(run("--max-regression-percent=25").status, 1);
    assert.equal(run("--max-regression-percent=75").status, 0);
    assert.equal(run("--invalid").status, 2);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
