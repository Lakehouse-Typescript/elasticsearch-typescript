import { readFile } from "node:fs/promises";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";

const workloadFields = [
  "documents", "operations", "batchSize", "runCount", "requestCount", "requestBytes",
  "refresh", "nodeVersion", "platform", "cpuModel", "cpuLogicalCores",
];

function median(values) {
  const sorted = [...values].sort((left, right) => left - right);
  const middle = Math.floor(sorted.length / 2);
  return sorted.length % 2 === 0
    ? (sorted[middle - 1] + sorted[middle]) / 2
    : sorted[middle];
}

function samples(benchmark) {
  if (!benchmark || !Number.isSafeInteger(benchmark.runCount) || benchmark.runCount < 1 ||
      !Array.isArray(benchmark.runs) || benchmark.runs.length !== benchmark.runCount) {
    throw new TypeError("Expected a bulk benchmark with one entry per run");
  }
  for (const field of workloadFields) {
    if (benchmark[field] === undefined || benchmark[field] === null) {
      throw new TypeError(`Missing benchmark field ${field}`);
    }
  }
  for (const run of benchmark.runs) {
    if (!Number.isFinite(run?.documentsPerSecond) || run.documentsPerSecond <= 0 ||
        !Number.isFinite(run?.requestLatencyMs?.p95) || run.requestLatencyMs.p95 <= 0) {
      throw new TypeError("Expected positive throughput and p95 latency for every run");
    }
  }
  return {
    documentsPerSecond: median(benchmark.runs.map((run) => run.documentsPerSecond)),
    p95LatencyMs: median(benchmark.runs.map((run) => run.requestLatencyMs.p95)),
  };
}

export function compareBulkBenchmarks(baseline, candidate, maxRegressionPercent) {
  const before = samples(baseline);
  const after = samples(candidate);
  for (const field of workloadFields) {
    if (baseline[field] !== candidate[field]) {
      throw new Error(`Benchmark field ${field} differs between runs`);
    }
  }
  if (maxRegressionPercent !== undefined &&
      (!Number.isFinite(maxRegressionPercent) || maxRegressionPercent < 0 || maxRegressionPercent > 100)) {
    throw new RangeError("maxRegressionPercent must be between 0 and 100");
  }
  const throughputChange = (after.documentsPerSecond - before.documentsPerSecond) / before.documentsPerSecond * 100;
  const latencyChange = (after.p95LatencyMs - before.p95LatencyMs) / before.p95LatencyMs * 100;
  const round = (value) => Number(value.toFixed(2));
  return {
    baseline: before,
    candidate: after,
    throughputChangePercent: round(throughputChange),
    p95LatencyChangePercent: round(latencyChange),
    ...(maxRegressionPercent === undefined ? {} : {
      maxRegressionPercent,
      passed: throughputChange >= -maxRegressionPercent,
    }),
  };
}

async function main(args) {
  const [baselinePath, candidatePath, threshold, ...extra] = args;
  if (!baselinePath || !candidatePath || extra.length ||
      (threshold !== undefined && !/^--max-regression-percent=\d+(?:\.\d+)?$/.test(threshold))) {
    throw new Error("Usage · node benchmarks/compare-bulk.mjs baseline.json candidate.json [--max-regression-percent=20]");
  }
  const [baseline, candidate] = await Promise.all(
    [baselinePath, candidatePath].map(async (path) => JSON.parse(await readFile(path, "utf8"))),
  );
  const thresholdValue = threshold === undefined ? undefined : Number(threshold.split("=")[1]);
  const result = compareBulkBenchmarks(baseline, candidate, thresholdValue);
  console.log(JSON.stringify(result, null, 2));
  if (result.passed === false) process.exitCode = 1;
}

if (process.argv[1] && fileURLToPath(import.meta.url) === resolve(process.argv[1])) {
  main(process.argv.slice(2)).catch((error) => {
    console.error(error.message);
    process.exitCode = 2;
  });
}
