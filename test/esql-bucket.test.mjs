import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";

async function close(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

async function request(baseUrl, path, method, body) {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: { "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  return { status: response.status, body: await response.json() };
}

test("ES|QL BUCKET groups numeric and date values and fills requested empty buckets", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-bucket-"));
  const server = await listenElasticsearchServer({
    dataPath,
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
    const created = await request(baseUrl, "/bucket-events", "PUT", {
      mappings: { properties: {
        "@timestamp": { type: "date" },
        "@timestamp_nanos": { type: "date_nanos" },
        category: { type: "keyword" },
        value: { type: "double" },
      } },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));
    for (const [id, timestamp, category, value] of [
      ["a", "2024-01-01T00:15:00Z", "alpha", 0.5],
      ["b", "2024-01-01T00:45:00Z", "alpha", 2.2],
      ["c", "2024-01-01T02:15:00Z", "beta", 9.4],
    ]) {
      const indexed = await request(baseUrl, `/bucket-events/_doc/${id}?refresh=true`, "PUT", {
        "@timestamp": timestamp,
        "@timestamp_nanos": timestamp.replace("Z", ".123456789Z"),
        category,
        value,
      });
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    const numericInterval = await request(baseUrl, "/_query", "POST", {
      query: "FROM bucket-events | STATS count = COUNT(*), maximum = MAX(value) BY bucket = BUCKET(value, 2) | SORT bucket",
    });
    assert.equal(numericInterval.status, 200, JSON.stringify(numericInterval.body));
    assert.deepEqual(numericInterval.body.values, [
      [1, 0.5, 0],
      [1, 2.2, 2],
      [1, 9.4, 8],
    ]);

    const automaticNumericInterval = await request(baseUrl, "/_query", "POST", {
      query: "FROM bucket-events | STATS count = COUNT(*) BY bucket = BUCKET(value, 4, 0, 10) | SORT bucket",
    });
    assert.equal(automaticNumericInterval.status, 200, JSON.stringify(automaticNumericInterval.body));
    assert.deepEqual(automaticNumericInterval.body.values, [[2, 0], [1, 5]]);

    const emptyBuckets = await request(baseUrl, "/_query", "POST", {
      query: 'FROM bucket-events | STATS count = COUNT(*), maximum = MAX(value) BY bucket = BUCKET(@timestamp, 4, "2024-01-01T00:00:00Z", "2024-01-01T04:00:00Z", {include_empty_buckets: true}) | SORT bucket',
    });
    assert.equal(emptyBuckets.status, 200, JSON.stringify(emptyBuckets.body));
    assert.deepEqual(emptyBuckets.body.values, [
      [2, 2.2, "2024-01-01T00:00:00.000Z"],
      [0, null, "2024-01-01T01:00:00.000Z"],
      [1, 9.4, "2024-01-01T02:00:00.000Z"],
      [0, null, "2024-01-01T03:00:00.000Z"],
    ]);

    const boundedDateInterval = await request(baseUrl, "/_query", "POST", {
      query: 'FROM bucket-events | STATS count = COUNT(*) BY bucket = BUCKET(@timestamp, 1 hour, "2024-01-01T00:00:00Z", "2024-01-01T04:00:00Z", {include_empty_buckets: true}) | SORT bucket',
    });
    assert.equal(boundedDateInterval.status, 200, JSON.stringify(boundedDateInterval.body));
    assert.deepEqual(boundedDateInterval.body.values, [
      [2, "2024-01-01T00:00:00.000Z"],
      [0, "2024-01-01T01:00:00.000Z"],
      [1, "2024-01-01T02:00:00.000Z"],
      [0, "2024-01-01T03:00:00.000Z"],
    ]);

    const dateIntervals = await request(baseUrl, "/_query", "POST", {
      query: 'SET time_zone = "America/Los_Angeles"; FROM bucket-events | STATS count = COUNT(*) BY bucket = BUCKET(@timestamp, 1 hour) | SORT bucket',
    });
    assert.equal(dateIntervals.status, 200, JSON.stringify(dateIntervals.body));
    assert.deepEqual(dateIntervals.body.values, [
      [2, "2023-12-31T16:00:00.000-08:00"],
      [1, "2023-12-31T18:00:00.000-08:00"],
    ]);

    const calendarDateInterval = await request(baseUrl, "/_query", "POST", {
      query: "FROM bucket-events | STATS count = COUNT(*) BY bucket = BUCKET(@timestamp, 1 month) | SORT bucket",
    });
    assert.equal(calendarDateInterval.status, 200, JSON.stringify(calendarDateInterval.body));
    assert.deepEqual(calendarDateInterval.body.values, [[3, "2024-01-01T00:00:00.000Z"]]);

    const nanosecondDates = await request(baseUrl, "/_query", "POST", {
      query: "FROM bucket-events | STATS count = COUNT(*) BY bucket = BUCKET(@timestamp_nanos, 1 hour) | SORT bucket",
    });
    assert.equal(nanosecondDates.status, 200, JSON.stringify(nanosecondDates.body));
    assert.deepEqual(nanosecondDates.body.values, [
      [2, "2024-01-01T00:00:00.000000000Z"],
      [1, "2024-01-01T02:00:00.000000000Z"],
    ]);

    const emptyWithoutRows = await request(baseUrl, "/_query", "POST", {
      query: 'FROM bucket-events | WHERE value < 0 | STATS count = COUNT(*), maximum = MAX(value) BY bucket = BUCKET(@timestamp, 2, "2024-01-01T00:00:00Z", "2024-01-01T02:00:00Z", {include_empty_buckets: true}) | SORT bucket',
    });
    assert.equal(emptyWithoutRows.status, 200, JSON.stringify(emptyWithoutRows.body));
    assert.deepEqual(emptyWithoutRows.body.values, [
      [0, null, "2024-01-01T00:00:00.000Z"],
      [0, null, "2024-01-01T01:00:00.000Z"],
    ]);

    const emptyByCategory = await request(baseUrl, "/_query", "POST", {
      query: 'FROM bucket-events | STATS count = COUNT(*) BY category, bucket = BUCKET(@timestamp, 4, "2024-01-01T00:00:00Z", "2024-01-01T04:00:00Z", {include_empty_buckets: true}) | SORT category, bucket',
    });
    assert.equal(emptyByCategory.status, 200, JSON.stringify(emptyByCategory.body));
    assert.deepEqual(emptyByCategory.body.values, [
      [2, "alpha", "2024-01-01T00:00:00.000Z"],
      [0, "alpha", "2024-01-01T01:00:00.000Z"],
      [0, "alpha", "2024-01-01T02:00:00.000Z"],
      [0, "alpha", "2024-01-01T03:00:00.000Z"],
      [0, "beta", "2024-01-01T00:00:00.000Z"],
      [0, "beta", "2024-01-01T01:00:00.000Z"],
      [1, "beta", "2024-01-01T02:00:00.000Z"],
      [0, "beta", "2024-01-01T03:00:00.000Z"],
    ]);

    const missingRange = await request(baseUrl, "/_query", "POST", {
      query: "FROM bucket-events | STATS count = COUNT(*) BY BUCKET(@timestamp, 1 hour, {include_empty_buckets: true})",
    });
    assert.equal(missingRange.status, 400, JSON.stringify(missingRange.body));

    const inlineStats = await request(baseUrl, "/_query", "POST", {
      query: 'FROM bucket-events | INLINE STATS count = COUNT(*) BY BUCKET(@timestamp, 2, "2024-01-01T00:00:00Z", "2024-01-01T02:00:00Z", {include_empty_buckets: true})',
    });
    assert.equal(inlineStats.status, 400, JSON.stringify(inlineStats.body));

    const outsideStats = await request(baseUrl, "/_query", "POST", {
      query: "FROM bucket-events | EVAL bucket = BUCKET(@timestamp, 1 hour)",
    });
    assert.equal(outsideStats.status, 400, JSON.stringify(outsideStats.body));
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("ES|QL BUCKET expands histogram values and estimates counts by range", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-histogram-bucket-"));
  const server = await listenElasticsearchServer({
    dataPath,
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
    const created = await request(baseUrl, "/bucket-histograms", "PUT", {
      mappings: { properties: {
        category: { type: "keyword" },
        score: { type: "double" },
        td: { type: "tdigest" },
        duplicate_td: { type: "tdigest" },
        exp: { type: "exponential_histogram" },
        exp_merged: { type: "exponential_histogram" },
        wide_td: { type: "tdigest" },
      } },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));
    for (const [id, document] of [
      ["a", {
        category: "blue",
        score: 10,
        td: { centroids: [0.5, 2.5, 6.5], counts: [10, 20, 10], min: 0, max: 7 },
        duplicate_td: { centroids: [0.5, 0.5, 1.5], counts: [1, 2, 1], min: 0.5, max: 1.5 },
        exp: {
          scale: 0,
          zero: { threshold: 0.5, count: 4 },
          negative: { indices: [0, 1], counts: [3, 2] },
          positive: { indices: [0, 1, 3], counts: [6, 2, 5] },
          min: -3,
          max: 5.5,
        },
        exp_merged: {
          scale: 0,
          zero: { threshold: 0.5, count: 4 },
          negative: { indices: [0, 1], counts: [3, 2] },
          positive: { indices: [0, 1, 3], counts: [6, 2, 5] },
          min: -3,
          max: 5.5,
        },
        wide_td: { centroids: [0, 20_001], counts: [1, 1], min: 0, max: 20_001 },
      }],
      ["b", {
        category: "blue",
        score: 30,
        td: { centroids: [1.25, 3.25], counts: [2, 3], min: 1.25, max: 3.25 },
        exp_merged: {
          scale: 1,
          zero: { threshold: 0.5, count: 0 },
          positive: { indices: [0], counts: [20] },
          min: 1,
          max: 2,
        },
      }],
      ["c", {
        category: "green",
        score: 50,
        td: { centroids: [], counts: [] },
      }],
    ]) {
      const indexed = await request(baseUrl, `/bucket-histograms/_doc/${id}?refresh=true`, "PUT", document);
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    const digestBuckets = await request(baseUrl, "/_query", "POST", {
      query: 'FROM bucket-histograms | WHERE category == "blue" | STATS count = COUNT(td, bucket) BY category, bucket = BUCKET(td, 2) | SORT RANGE_MIN(bucket)',
    });
    assert.equal(digestBuckets.status, 200, JSON.stringify(digestBuckets.body));
    assert.deepEqual(digestBuckets.body.columns.map(({ name, type }) => [name, type]), [
      ["count", "long"], ["category", "keyword"], ["bucket", "double_range"],
    ]);
    assert.deepEqual(digestBuckets.body.values, [
      [18, "blue", "0.0..2.0"],
      [13, "blue", "2.0..4.0"],
      [7, "blue", "4.0..6.0"],
      [7, "blue", "6.0..8.0"],
    ]);

    const digestDocumentBuckets = await request(baseUrl, "/_query", "POST", {
      query: 'FROM bucket-histograms | WHERE category == "blue" | STATS documents = COUNT(*) BY bucket = BUCKET(td, 2) | SORT RANGE_MIN(bucket)',
    });
    assert.equal(digestDocumentBuckets.status, 200, JSON.stringify(digestDocumentBuckets.body));
    assert.deepEqual(digestDocumentBuckets.body.values, [
      [2, "0.0..2.0"], [2, "2.0..4.0"], [1, "4.0..6.0"], [1, "6.0..8.0"],
    ]);

    const digestTotal = await request(baseUrl, "/_query", "POST", {
      query: "FROM bucket-histograms | STATS count = COUNT(td)",
    });
    assert.equal(digestTotal.status, 200, JSON.stringify(digestTotal.body));
    assert.deepEqual(digestTotal.body.values, [[45]]);

    const digestAggregates = await request(baseUrl, "/_query", "POST", {
      query: 'FROM bucket-histograms | WHERE category == "blue" | STATS total = SUM(td), average = AVG(td), minimum = MIN(td), maximum = MAX(td), median = MEDIAN(td), p90 = PERCENTILE(td, 90)',
    });
    assert.equal(digestAggregates.status, 200, JSON.stringify(digestAggregates.body));
    assert.deepEqual(digestAggregates.body.columns.map(({ name, type }) => [name, type]), [
      ["total", "double"], ["average", "double"], ["minimum", "double"], ["maximum", "double"], ["median", "double"], ["p90", "double"],
    ]);
    const digestAggregateValues = digestAggregates.body.values[0];
    assert.equal(digestAggregateValues[0], 132.25);
    assert.ok(Math.abs(digestAggregateValues[1] - (132.25 / 45)) < 1e-12);
    assert.deepEqual(digestAggregateValues.slice(2), [0, 7, 2.532608695652174, 6.5625]);

    const numericPercentiles = await request(baseUrl, "/_query", "POST", {
      query: 'FROM bucket-histograms | WHERE category == "blue" | STATS p25 = PERCENTILE(score, 25), p50 = PERCENTILE(score, 50), p100 = PERCENTILE(score, 100)',
    });
    assert.equal(numericPercentiles.status, 200, JSON.stringify(numericPercentiles.body));
    assert.deepEqual(numericPercentiles.body.values, [[10, 20, 30]]);

    const automaticDigestBuckets = await request(baseUrl, "/_query", "POST", {
      query: 'FROM bucket-histograms | WHERE category == "blue" | STATS count = COUNT(td, bucket) BY bucket = BUCKET(td, 4, 0, 10) | SORT RANGE_MIN(bucket)',
    });
    assert.equal(automaticDigestBuckets.status, 200, JSON.stringify(automaticDigestBuckets.body));
    assert.deepEqual(automaticDigestBuckets.body.values, [[34, "0.0..5.0"], [11, "5.0..10.0"]]);

    const emptyDigest = await request(baseUrl, "/_query", "POST", {
      query: 'FROM bucket-histograms | WHERE category == "green" | STATS total = COUNT(td), in_bucket = COUNT(td, bucket), documents = COUNT(*) BY bucket = BUCKET(td, 2)',
    });
    assert.equal(emptyDigest.status, 200, JSON.stringify(emptyDigest.body));
    assert.deepEqual(emptyDigest.body.values, [[0, null, 1, null]]);

    const duplicateDigestCentroids = await request(baseUrl, "/_query", "POST", {
      query: "FROM bucket-histograms | WHERE duplicate_td IS NOT NULL | STATS count = COUNT(duplicate_td, bucket) BY bucket = BUCKET(duplicate_td, 1) | SORT RANGE_MIN(bucket)",
    });
    assert.equal(duplicateDigestCentroids.status, 200, JSON.stringify(duplicateDigestCentroids.body));
    assert.deepEqual(duplicateDigestCentroids.body.values, [[3, "0.0..1.0"], [1, "1.0..2.0"]]);

    const exponentialBuckets = await request(baseUrl, "/_query", "POST", {
      query: "FROM bucket-histograms | WHERE exp IS NOT NULL | STATS count = COUNT(exp, bucket) BY bucket = BUCKET(exp, 1) | SORT RANGE_MIN(bucket)",
    });
    assert.equal(exponentialBuckets.status, 200, JSON.stringify(exponentialBuckets.body));
    assert.deepEqual(exponentialBuckets.body.values, [
      [2, "-3.0..-2.0"],
      [3, "-2.0..-1.0"],
      [4, "0.0..1.0"],
      [6, "1.0..2.0"],
      [2, "2.0..3.0"],
      [5, "5.0..6.0"],
    ]);

    const exponentialAggregates = await request(baseUrl, "/_query", "POST", {
      query: "FROM bucket-histograms | STATS total = SUM(exp), average = AVG(exp), minimum = MIN(exp), maximum = MAX(exp), median = MEDIAN(exp), p90 = PERCENTILE(exp, 90)",
    });
    assert.equal(exponentialAggregates.status, 200, JSON.stringify(exponentialAggregates.body));
    const exponentialAggregateValues = exponentialAggregates.body.values[0];
    assert.equal(exponentialAggregateValues[0], 31.5);
    assert.ok(Math.abs(exponentialAggregateValues[1] - (31.5 / 22)) < 1e-12);
    assert.deepEqual(exponentialAggregateValues.slice(2), [-3, 5.5, 1.3333333333333333, 5.5]);
    const mergedExponentialPercentile = await request(baseUrl, "/_query", "POST", {
      query: "FROM bucket-histograms | STATS p50 = PERCENTILE(exp_merged, 50)",
    });
    assert.equal(mergedExponentialPercentile.status, 200, JSON.stringify(mergedExponentialPercentile.body));
    assert.deepEqual(mergedExponentialPercentile.body.values, [[1.3333333333333333]]);

    const invalidPercentile = await request(baseUrl, "/_query", "POST", {
      query: "FROM bucket-histograms | STATS p = PERCENTILE(td, 101)",
    });
    assert.equal(invalidPercentile.status, 400, JSON.stringify(invalidPercentile.body));
    const nonConstantPercentile = await request(baseUrl, "/_query", "POST", {
      query: "FROM bucket-histograms | STATS p = PERCENTILE(td, category)",
    });
    assert.equal(nonConstantPercentile.status, 400, JSON.stringify(nonConstantPercentile.body));

    const emptyBuckets = await request(baseUrl, "/_query", "POST", {
      query: "FROM bucket-histograms | STATS count = COUNT(*) BY bucket = BUCKET(td, 4, 0, 10, {include_empty_buckets: true})",
    });
    assert.equal(emptyBuckets.status, 400, JSON.stringify(emptyBuckets.body));

    const excessiveDigestBuckets = await request(baseUrl, "/_query", "POST", {
      query: "FROM bucket-histograms | STATS count = COUNT(*) BY bucket = BUCKET(wide_td, 1)",
    });
    assert.equal(excessiveDigestBuckets.status, 400, JSON.stringify(excessiveDigestBuckets.body));
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
