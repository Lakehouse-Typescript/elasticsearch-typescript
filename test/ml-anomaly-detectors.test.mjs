import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { processMlAnomalyInput } from "../dist/core/ml-anomaly.js";
import { listenElasticsearchServer } from "../dist/index.js";

async function close(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

async function request(baseUrl, path, method = "GET", body) {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: { "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  return { status: response.status, body: await response.json() };
}

function processDetector(functionName, values, fieldName, bucketIndexes = values.map((_, index) => index)) {
  const detector = { function: functionName, ...(fieldName ? { field_name: fieldName } : {}) };
  const countFunction = ["count", "high_count", "low_count", "non_zero_count", "high_non_zero_count", "low_non_zero_count"]
    .includes(functionName);
  const job = {
    id: "detector-test",
    create_time: 0,
    state: "opened",
    config: {
      analysis_config: {
        bucket_span: "1h",
        detectors: [detector],
        ...(countFunction ? { summary_count_field_name: "events" } : {}),
      },
      data_description: { time_field: "timestamp", time_format: "epoch_ms" },
    },
  };
  const input = values.map((value, index) => ({
    timestamp: bucketIndexes[index] * 3_600_000,
    ...(countFunction ? { events: value } : { [fieldName ?? "value"]: value }),
  }));
  return processMlAnomalyInput(job, input, 1_000);
}

test("ML high and low count detectors score only anomalies in their configured direction", () => {
  const normalBuckets = Array(8).fill(5);
  const high = processDetector("high_count", [...normalBuckets, 40]);
  assert.deepEqual(high.delta.records.map((record) => [record.timestamp, record.function, record.anomaly_type]), [
    [28_800_000, "high_count", "spike"],
  ]);

  const low = processDetector("low_count", [...normalBuckets, 0]);
  assert.deepEqual(low.delta.records.map((record) => [record.timestamp, record.function, record.anomaly_type]), [
    [28_800_000, "low_count", "dip"],
  ]);

  assert.equal(processDetector("high_count", [...normalBuckets, 0]).delta.records.length, 0);
  assert.equal(processDetector("low_count", [...normalBuckets, 40]).delta.records.length, 0);
  assert.equal(processDetector("high_count", [...normalBuckets.slice(0, 7), 100]).delta.records.length, 0);
});

test("ML count detectors score missing buckets as zero and return them chronologically", () => {
  const indexes = [...Array(8).keys(), 9];
  const result = processDetector("low_count", [...Array(8).fill(5), 5], undefined, indexes);

  assert.deepEqual(result.delta.records.map((record) => [record.timestamp, record.actual, record.anomaly_type]), [
    [28_800_000, [0], "dip"],
  ]);
  assert.equal(result.response.empty_bucket_count, 1);
  assert.equal(result.response.latest_empty_bucket_timestamp, 28_800_000);
  assert.equal(result.delta.buckets.find((bucket) => bucket.timestamp === 28_800_000)?.event_count, 0);
  assert.deepEqual(result.delta.buckets.map((bucket) => bucket.timestamp), [...Array(10).keys()].map((bucket) => bucket * 3_600_000));
});

test("ML empty-bucket statistics include gaps for metric-only jobs", () => {
  const indexes = [...Array(8).keys(), 9];
  const result = processDetector("mean", [...Array(9).fill(5)], "value", indexes);

  assert.equal(result.response.empty_bucket_count, 1);
  assert.equal(result.response.latest_empty_bucket_timestamp, 28_800_000);
  assert.equal(result.delta.buckets.find((bucket) => bucket.timestamp === 28_800_000)?.event_count, 0);
  assert.equal(result.delta.records.some((record) => record.timestamp === 28_800_000), false);
});

test("ML empty-bucket statistics count missing intervals once across detectors", () => {
  const job = {
    id: "multi-detector-gap-test",
    create_time: 0,
    state: "opened",
    config: {
      analysis_config: {
        bucket_span: "1h",
        detectors: [{ function: "low_count" }, { function: "high_count" }],
        summary_count_field_name: "events",
      },
      data_description: { time_field: "timestamp", time_format: "epoch_ms" },
    },
  };
  const input = [...Array(8)].map((_, bucket) => ({ timestamp: bucket * 3_600_000, events: 5 }));
  input.push({ timestamp: 9 * 3_600_000, events: 5 });
  const result = processMlAnomalyInput(job, input, 1_000);

  assert.equal(result.response.empty_bucket_count, 1);
  assert.equal(result.delta.buckets.find((bucket) => bucket.timestamp === 28_800_000)?.event_count, 0);
});

test("ML non-zero count detectors ignore zero buckets when updating their baseline", () => {
  const result = processDetector("high_non_zero_count", [5, 5, 5, 0, 5, 40]);
  assert.deepEqual(result.delta.records.map((record) => [record.timestamp, record.anomaly_type]), [[18_000_000, "spike"]]);
  assert.equal(result.delta.modelStateUpdates["[0,{}]"].count, 5);
  assert.equal(result.delta.buckets.find((bucket) => bucket.timestamp === 10_800_000)?.event_count, 0);

  const low = processDetector("low_non_zero_count", [5, 5, 5, 0, 5, 40]);
  assert.equal(low.delta.records.length, 0);
  assert.equal(low.delta.modelStateUpdates["[0,{}]"].count, 5);
  assert.equal(processDetector("high_non_zero_count", [5, 5, 5, 0, 40]).delta.records.length, 0);
});

test("ML high and low detector variants also constrain existing metric aggregations", () => {
  const normalBuckets = Array(8).fill(5);
  const high = processDetector("high_mean", [...normalBuckets, 40], "value");
  assert.equal(high.delta.records[0]?.anomaly_type, "spike");

  const low = processDetector("low_sum", [...normalBuckets, 0], "value");
  assert.equal(low.delta.records[0]?.anomaly_type, "dip");

  assert.equal(processDetector("high_mean", [...normalBuckets, 0], "value").delta.records.length, 0);
  assert.equal(processDetector("low_sum", [...normalBuckets, 40], "value").delta.records.length, 0);
});

test("ML non-null sum detectors warm up from four non-empty buckets", () => {
  const result = processDetector("high_non_null_sum", [5, 5, 5, 5, 40], "value");
  assert.deepEqual(result.delta.records.map((record) => [record.timestamp, record.function, record.anomaly_type]), [
    [14_400_000, "high_non_null_sum", "spike"],
  ]);

  const tooLittleData = processDetector("high_non_null_sum", [5, 5, 5, 40], "value");
  assert.equal(tooLittleData.delta.records.length, 0);
});

test("ML median and variance detectors aggregate each bucket before directional scoring", () => {
  const pairedBaseline = Array.from({ length: 8 }, () => [2, 8]).flat();
  const medianValues = [...pairedBaseline, 1, 99];
  const medianBuckets = Array.from({ length: 8 }, (_, bucket) => [bucket, bucket]).flat().concat([8, 8]);
  const median = processDetector("high_median", medianValues, "value", medianBuckets);
  assert.deepEqual(median.delta.records.map((record) => [record.actual, record.anomaly_type]), [[[50], "spike"]]);

  const varianceValues = [...Array.from({ length: 4 }, () => [0, 2]).flat(), 0, 10];
  const varianceBuckets = Array.from({ length: 4 }, (_, bucket) => [bucket, bucket]).flat().concat([4, 4]);
  const highVariance = processDetector("high_varp", varianceValues, "value", varianceBuckets);
  assert.deepEqual(highVariance.delta.records.map((record) => [record.actual, record.anomaly_type]), [[[25], "spike"]]);

  const lowVariance = processDetector("low_varp", [0, 2, 0, 2, 0, 2, 0, 2, 0, 0], "value", varianceBuckets);
  assert.deepEqual(lowVariance.delta.records.map((record) => [record.actual, record.anomaly_type]), [[[0], "dip"]]);
});

test("ML HTTP data and results APIs persist synthesized empty buckets", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-typescript-ml-"));
  const server = await listenElasticsearchServer({
    dataPath,
    clusterName: "ml-gap-test",
    host: "127.0.0.1",
    port: 0,
    transportHost: "127.0.0.1",
    transportPort: 0,
    securityEnabled: false,
    httpTls: false,
    transportTls: false,
  });

  try {
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    const baseUrl = `http://127.0.0.1:${address.port}`;
    const jobId = "ml-empty-bucket-http";
    const job = await request(baseUrl, `/_ml/anomaly_detectors/${jobId}`, "PUT", {
      analysis_config: {
        bucket_span: "1h",
        detectors: [{ function: "low_count" }],
        summary_count_field_name: "events",
      },
      data_description: { time_field: "timestamp", time_format: "epoch_ms" },
    });
    assert.equal(job.status, 200, JSON.stringify(job.body));
    const opened = await request(baseUrl, `/_ml/anomaly_detectors/${jobId}/_open`, "POST", {});
    assert.equal(opened.status, 200, JSON.stringify(opened.body));

    const input = [...Array(8)].map((_, bucket) => ({ timestamp: bucket * 3_600_000, events: 5 }));
    const firstBatch = await request(baseUrl, `/_ml/anomaly_detectors/${jobId}/_data`, "POST", input);
    assert.equal(firstBatch.status, 200, JSON.stringify(firstBatch.body));
    assert.equal(firstBatch.body.empty_bucket_count, 0);

    const posted = await request(baseUrl, `/_ml/anomaly_detectors/${jobId}/_data`, "POST", [
      { timestamp: 9 * 3_600_000, events: 5 },
    ]);
    assert.equal(posted.status, 200, JSON.stringify(posted.body));
    assert.equal(posted.body.empty_bucket_count, 1);
    assert.equal(posted.body.latest_empty_bucket_timestamp, 28_800_000);

    const records = await request(baseUrl, `/_ml/anomaly_detectors/${jobId}/results/records`);
    assert.equal(records.status, 200, JSON.stringify(records.body));
    assert.deepEqual(records.body.records.map((record) => [record.timestamp, record.actual, record.anomaly_type]), [
      [28_800_000, [0], "dip"],
    ]);

    const buckets = await request(baseUrl, `/_ml/anomaly_detectors/${jobId}/results/buckets`);
    assert.equal(buckets.status, 200, JSON.stringify(buckets.body));
    assert.deepEqual(buckets.body.buckets.map((bucket) => bucket.timestamp), [...Array(10).keys()].map((bucket) => bucket * 3_600_000));
    const stats = await request(baseUrl, `/_ml/anomaly_detectors/${jobId}/_stats`);
    assert.equal(stats.status, 200, JSON.stringify(stats.body));
    assert.equal(stats.body.jobs[0].data.empty_bucket_count, 1);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
