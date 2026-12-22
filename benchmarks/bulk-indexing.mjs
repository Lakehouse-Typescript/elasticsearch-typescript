import { mkdtemp, rm } from "node:fs/promises";
import { arch, cpus, loadavg, platform, tmpdir } from "node:os";
import { join } from "node:path";
import { performance } from "node:perf_hooks";

import { listenElasticsearchServer } from "../dist/index.js";

function positiveInteger(value, name, fallback) {
  if (value === undefined) return fallback;
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < 1) {
    throw new RangeError(`${name} must be a positive safe integer`);
  }
  return parsed;
}

function median(values) {
  const ordered = [...values].sort((left, right) => left - right);
  const middle = Math.floor(ordered.length / 2);
  return ordered.length % 2 === 0
    ? (ordered[middle - 1] + ordered[middle]) / 2
    : ordered[middle];
}

function percentile(values, fraction) {
  const ordered = [...values].sort((left, right) => left - right);
  return ordered[Math.min(ordered.length - 1, Math.ceil(ordered.length * fraction) - 1)];
}

const documentCount = positiveInteger(process.argv[2], "documentCount", 10_000);
const batchSize = positiveInteger(process.argv[3], "batchSize", 1_000);
const runCount = positiveInteger(process.argv[4], "runCount", 3);
const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-bulk-benchmark-"));
let server;

async function runBulk(baseUrl, indexName, run) {
  let requestCount = 0;
  let requestBytes = 0;
  const requestLatenciesMs = [];
  const windows = [];
  let peakRssBytes = process.memoryUsage().rss;
  let windowDocuments = 0;
  const loadAverageAtStart = loadavg();
  const startedAt = performance.now();
  let windowStartedAt = startedAt;
  for (let offset = 0; offset < documentCount; offset += batchSize) {
    const count = Math.min(batchSize, documentCount - offset);
    const lines = [];
    for (let position = 0; position < count; position += 1) {
      const id = offset + position;
      lines.push(JSON.stringify({ index: { _index: indexName, _id: String(id) } }));
      lines.push(JSON.stringify({
        account_id: id % 1_000,
        amount_cents: id * 37 % 250_000,
        currency: "USD",
        sequence: id,
      }));
    }
    const body = `${lines.join("\n")}\n`;
    requestBytes += Buffer.byteLength(body);
    const requestStartedAt = performance.now();
    const response = await fetch(`${baseUrl}/_bulk?refresh=false`, {
      method: "POST",
      headers: { "content-type": "application/x-ndjson" },
      body,
    });
    const result = await response.json();
    if (!response.ok || result.errors || result.items?.length !== count) {
      throw new Error(`Bulk run ${run} request ${requestCount + 1} failed: ${JSON.stringify(result)}`);
    }
    requestCount += 1;
    requestLatenciesMs.push(performance.now() - requestStartedAt);
    peakRssBytes = Math.max(peakRssBytes, process.memoryUsage().rss);
    windowDocuments += count;
    if (windowDocuments >= Math.max(10_000, batchSize) || offset + count === documentCount) {
      const elapsedMs = performance.now() - windowStartedAt;
      const window = {
        documents: windowDocuments,
        elapsedMs: Math.round(elapsedMs),
        documentsPerSecond: Math.round(windowDocuments * 1_000 / elapsedMs),
        rssBytes: process.memoryUsage().rss,
      };
      windows.push(window);
      if (process.env.BENCH_PROGRESS) console.error(JSON.stringify({ run, ...window }));
      windowDocuments = 0;
      windowStartedAt = performance.now();
    }
  }
  const elapsedMs = performance.now() - startedAt;
  const refresh = await fetch(`${baseUrl}/${indexName}/_refresh`, { method: "POST" });
  if (!refresh.ok) throw new Error(`Refresh failed: ${refresh.status}`);
  const countResponse = await fetch(`${baseUrl}/${indexName}/_count`);
  const countResult = await countResponse.json();
  if (!countResponse.ok || countResult.count !== documentCount) {
    throw new Error(`Expected ${documentCount} documents, received ${JSON.stringify(countResult)}`);
  }
  const requestsPerSecond = documentCount * 1_000 / elapsedMs;
  return {
    run,
    indexName,
    elapsedMs: Math.round(elapsedMs),
    documentsPerSecond: Math.round(requestsPerSecond),
    requestCount,
    requestBytes,
    peakRssBytes,
    windows,
    requestLatencyMs: {
      median: Number(median(requestLatenciesMs).toFixed(2)),
      p95: Number(percentile(requestLatenciesMs, 0.95).toFixed(2)),
    },
    requestLatenciesMs,
    loadAverageAtStart,
    loadAverageAtEnd: loadavg(),
  };
}

try {
  server = await listenElasticsearchServer({
    dataPath,
    host: "127.0.0.1",
    port: 0,
    transportHost: "127.0.0.1",
    transportPort: 0,
    securityEnabled: false,
    httpTls: false,
    transportTls: false,
  });
  const address = server.address();
  if (!address || typeof address === "string") {
    throw new Error("Elasticsearch server did not expose its bound address");
  }
  const baseUrl = `http://127.0.0.1:${address.port}`;
  const runs = [];
  for (let run = 1; run <= runCount; run += 1) {
    runs.push(await runBulk(baseUrl, `bulk-benchmark-${run}`, run));
  }
  const requestLatenciesMs = runs.flatMap(({ requestLatenciesMs: samples }) => samples);
  const reportedRuns = runs.map(({ requestLatenciesMs: _samples, ...run }) => run);
  console.log(JSON.stringify({
    documents: documentCount,
    operations: documentCount,
    batchSize,
    runCount,
    requestCount: runs[0].requestCount,
    requestBytes: runs[0].requestBytes,
    refresh: false,
    nodeVersion: process.version,
    platform: `${platform()}-${arch()}`,
    cpuModel: cpus()[0]?.model,
    cpuLogicalCores: cpus().length,
    elapsedMs: Math.round(median(runs.map(({ elapsedMs }) => elapsedMs))),
    documentsPerSecond: Math.round(median(runs.map(({ documentsPerSecond }) => documentsPerSecond))),
    requestLatencyMs: {
      median: Number(median(requestLatenciesMs).toFixed(2)),
      p95: Number(percentile(requestLatenciesMs, 0.95).toFixed(2)),
    },
    loadAverageAtStart: runs[0].loadAverageAtStart,
    loadAverageAtEnd: runs.at(-1).loadAverageAtEnd,
    runs: reportedRuns,
  }, null, 2));
} finally {
  if (server) {
    await new Promise((resolve, reject) => {
      server.close((error) => error ? reject(error) : resolve());
    });
  }
  await rm(dataPath, { recursive: true, force: true });
}
