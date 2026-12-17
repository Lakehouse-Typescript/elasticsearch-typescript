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

test("ES|QL PROMQL evaluates instant and range expressions as pipeline tables", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-promql-"));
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
    const index = await request(baseUrl, "/metrics-demo", "PUT", {
      settings: { "index.mode": "time_series", "index.routing_path": ["labels.instance"] },
      mappings: { properties: {
        "@timestamp": { type: "date" },
        labels: { properties: { instance: { type: "keyword", time_series_dimension: true } } },
        metrics: { properties: { requests_total: { type: "double", time_series_metric: "counter" } } },
      } },
    });
    assert.equal(index.status, 200, JSON.stringify(index.body));
    for (const [id, timestamp, instance, value] of [
      ["a0", "2024-01-01T00:00:00Z", "a", 10],
      ["a1", "2024-01-01T00:01:00Z", "a", 20],
      ["a2", "2024-01-01T00:02:00Z", "a", 30],
      ["b0", "2024-01-01T00:00:00Z", "b", 5],
      ["b1", "2024-01-01T00:01:00Z", "b", 15],
      ["b2", "2024-01-01T00:02:00Z", "b", 25],
    ]) {
      const indexed = await request(baseUrl, `/metrics-demo/_doc/${id}?refresh=true`, "PUT", {
        "@timestamp": timestamp,
        labels: { instance },
        metrics: { requests_total: value },
      });
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }
    const historicalMetric = await request(baseUrl, "/metrics-demo/_doc/old0?refresh=true", "PUT", {
      "@timestamp": "2023-12-01T00:00:00Z",
      labels: { instance: "old" },
      metrics: { requests_total: 1 },
    });
    assert.equal(historicalMetric.status, 201, JSON.stringify(historicalMetric.body));

    const instant = await request(baseUrl, "/_query", "POST", {
      query: 'PROMQL index=metrics-demo time="2024-01-01T00:01:00Z" total=(sum(requests_total)) | EVAL doubled = total * 2 | KEEP step, total, doubled',
      include_execution_metadata: true,
    });
    assert.equal(instant.status, 200, JSON.stringify(instant.body));
    assert.deepEqual(instant.body.columns, [
      { name: "step", type: "date" },
      { name: "total", type: "double" },
      { name: "doubled", type: "double" },
    ]);
    assert.deepEqual(instant.body.values, [["2024-01-01T00:01:00.000Z", 35, 70]]);
    assert.equal(instant.body._clusters.details["elasticsearch-ts"].indices, "metrics-demo");

    const range = await request(baseUrl, "/_query", "POST", {
      query: 'PROMQL index=metrics-demo start="2024-01-01T00:00:00Z" end="2024-01-01T00:02:00Z" step=1m total=(sum(requests_total)) | SORT step',
    });
    assert.equal(range.status, 200, JSON.stringify(range.body));
    assert.deepEqual(range.body.values, [
      [15, "2024-01-01T00:00:00.000Z"],
      [35, "2024-01-01T00:01:00.000Z"],
      [55, "2024-01-01T00:02:00.000Z"],
    ]);

    const sparseRange = await request(baseUrl, "/_query", "POST", {
      query: 'PROMQL index=metrics-demo start="2024-01-01T00:00:00Z" end="2024-01-01T00:02:00Z" step=30s raw=(requests_total)',
    });
    assert.equal(sparseRange.status, 200, JSON.stringify(sparseRange.body));
    assert.deepEqual(sparseRange.body.values.map((row) => row.slice(0, 2)), [
      [10, "2024-01-01T00:00:00.000Z"],
      [5, "2024-01-01T00:00:00.000Z"],
      [20, "2024-01-01T00:01:00.000Z"],
      [15, "2024-01-01T00:01:00.000Z"],
      [30, "2024-01-01T00:02:00.000Z"],
      [25, "2024-01-01T00:02:00.000Z"],
    ]);

    const collapsedRange = await request(baseUrl, "/_query", "POST", {
      query: 'PROMQL index=metrics-demo start="2024-01-01T00:00:00Z" end="2024-01-01T00:02:00Z" step=1m total=(sum(requests_total)) | TS_COLLAPSE',
    });
    assert.equal(collapsedRange.status, 200, JSON.stringify(collapsedRange.body));
    assert.deepEqual(collapsedRange.body.columns, [
      { name: "total", type: "double" },
      { name: "step", type: "date" },
    ]);
    assert.deepEqual(collapsedRange.body.values, [[
      [15, 35, 55],
      ["2024-01-01T00:00:00.000Z", "2024-01-01T00:01:00.000Z", "2024-01-01T00:02:00.000Z"],
    ]]);

    const collapsedSparseSeries = await request(baseUrl, "/_query", "POST", {
      query: 'PROMQL index=metrics-demo start="2024-01-01T00:00:00Z" end="2024-01-01T00:02:00Z" step=1m per_instance=(rate(requests_total[2m])) | TS_COLLAPSE | SORT instance',
    });
    assert.equal(collapsedSparseSeries.status, 200, JSON.stringify(collapsedSparseSeries.body));
    assert.deepEqual(collapsedSparseSeries.body.values, [
      [[1 / 6, 1 / 6], ["2024-01-01T00:01:00.000Z", "2024-01-01T00:02:00.000Z"], "a"],
      [[1 / 8, 1 / 6], ["2024-01-01T00:01:00.000Z", "2024-01-01T00:02:00.000Z"], "b"],
    ]);

    const instantIncrease = await request(baseUrl, "/_query", "POST", {
      query: 'PROMQL index=metrics-demo time="2024-01-01T00:01:00Z" scrape_interval=2m total=(increase(requests_total)) | SORT instance',
    });
    assert.equal(instantIncrease.status, 200, JSON.stringify(instantIncrease.body));
    assert.deepEqual(instantIncrease.body.values, [
      [20, "2024-01-01T00:01:00.000Z", "a"],
      [15, "2024-01-01T00:01:00.000Z", "b"],
    ]);

    const steppedIncrease = await request(baseUrl, "/_query", "POST", {
      query: 'PROMQL index=metrics-demo start="2024-01-01T00:02:00Z" end="2024-01-01T00:02:00Z" step=1m scrape_interval=3m total=(increase(requests_total)) | SORT instance',
    });
    assert.equal(steppedIncrease.status, 200, JSON.stringify(steppedIncrease.body));
    assert.deepEqual(steppedIncrease.body.values, [
      [30, "2024-01-01T00:02:00.000Z", "a"],
      [25, "2024-01-01T00:02:00.000Z", "b"],
    ]);

    const explicitRange = await request(baseUrl, "/_query", "POST", {
      query: 'PROMQL index=metrics-demo time="2024-01-01T00:02:00Z" scrape_interval=3m total=(sum_over_time(requests_total[1m])) | SORT instance',
    });
    assert.equal(explicitRange.status, 200, JSON.stringify(explicitRange.body));
    assert.deepEqual(explicitRange.body.values, [
      [30, "2024-01-01T00:02:00.000Z", "a"],
      [25, "2024-01-01T00:02:00.000Z", "b"],
    ]);

    const labels = await request(baseUrl, "/_query", "POST", {
      query: 'PROMQL time="2024-01-01T00:01:00Z" requests=(requests_total) | SORT instance',
      filter: { term: { "labels.instance": "a" } },
    });
    assert.equal(labels.status, 200, JSON.stringify(labels.body));
    assert.deepEqual(labels.body.values, [[20, "2024-01-01T00:01:00.000Z", "a"]]);

    const cappedMetadataRange = new URLSearchParams({
      start: "2024-01-01T00:00:00Z",
      end: "2024-01-03T00:00:00Z",
    });
    const cappedSeries = await request(baseUrl, `/_prometheus/metrics-demo/api/v1/series?${new URLSearchParams({
      "match[]": "requests_total",
      start: "2024-01-01T00:00:00Z",
      end: "2024-01-03T00:00:00Z",
    })}`, "GET");
    assert.equal(cappedSeries.status, 200, JSON.stringify(cappedSeries.body));
    assert.deepEqual(cappedSeries.body.data, []);

    const expandedMetadataRange = await request(baseUrl, "/_cluster/settings", "PUT", {
      persistent: { "esql.query.metrics_info_max_time_range": "3d" },
    });
    assert.equal(expandedMetadataRange.status, 200, JSON.stringify(expandedMetadataRange.body));
    const expandedLabels = await request(baseUrl, `/_prometheus/metrics-demo/api/v1/labels?${cappedMetadataRange}`, "GET");
    assert.equal(expandedLabels.status, 200, JSON.stringify(expandedLabels.body));
    assert.deepEqual(expandedLabels.body.data, ["__name__", "instance"]);
    const expandedSeries = await request(baseUrl, `/_prometheus/metrics-demo/api/v1/series?${new URLSearchParams({
      "match[]": "requests_total",
      start: "2024-01-01T00:00:00Z",
      end: "2024-01-03T00:00:00Z",
    })}`, "GET");
    assert.equal(expandedSeries.status, 200, JSON.stringify(expandedSeries.body));
    assert.deepEqual(expandedSeries.body.data.map(({ instance }) => instance), ["a", "b"]);
    const expandedMetricNames = await request(baseUrl, `/_prometheus/metrics-demo/api/v1/label/__name__/values?${cappedMetadataRange}`, "GET");
    assert.equal(expandedMetricNames.status, 200, JSON.stringify(expandedMetricNames.body));
    assert.deepEqual(expandedMetricNames.body.data, ["requests_total"]);

    const unlimitedMetadataRange = await request(baseUrl, "/_cluster/settings", "PUT", {
      persistent: { "esql.query.metrics_info_max_time_range": "-1" },
    });
    assert.equal(unlimitedMetadataRange.status, 200, JSON.stringify(unlimitedMetadataRange.body));
    const unlimitedSeries = await request(baseUrl, `/_prometheus/metrics-demo/api/v1/series?${new URLSearchParams({
      "match[]": "requests_total",
      start: "2023-12-01T00:00:00Z",
      end: "2024-01-03T00:00:00Z",
    })}`, "GET");
    assert.equal(unlimitedSeries.status, 200, JSON.stringify(unlimitedSeries.body));
    assert.deepEqual(unlimitedSeries.body.data.map(({ instance }) => instance), ["a", "b", "old"]);

    const restoreMetadataRange = await request(baseUrl, "/_cluster/settings", "PUT", {
      persistent: { "esql.query.metrics_info_max_time_range": null },
    });
    assert.equal(restoreMetadataRange.status, 200, JSON.stringify(restoreMetadataRange.body));

    const unsupportedRest = await request(baseUrl, `/_prometheus/metrics-demo/api/v1/query?${new URLSearchParams({
      query: "resets(requests_total[5m])",
      time: "2024-01-01T00:01:00Z",
    })}`, "GET");
    assert.equal(unsupportedRest.status, 422, JSON.stringify(unsupportedRest.body));
    assert.equal(unsupportedRest.body.errorType, "execution");
    assert.match(unsupportedRest.body.error, /PromQL function \[resets\] is not supported/);

    const queryRange = await request(baseUrl, `/_prometheus/metrics-demo/api/v1/query_range?${new URLSearchParams({
      query: "requests_total",
      start: "2024-01-01T00:00:00Z",
      end: "2024-01-01T00:02:00Z",
      step: "30s",
    })}`, "GET");
    assert.equal(queryRange.status, 200, JSON.stringify(queryRange.body));
    assert.equal(queryRange.body.data.resultType, "matrix");
    const expectedTimestamps = [
      Date.parse("2024-01-01T00:00:00Z") / 1000,
      Date.parse("2024-01-01T00:01:00Z") / 1000,
      Date.parse("2024-01-01T00:02:00Z") / 1000,
    ];
    for (const series of queryRange.body.data.result) {
      assert.deepEqual(series.values.map(([sampleTimestamp]) => sampleTimestamp), expectedTimestamps);
    }

    const rangeVectorInstant = await request(baseUrl, `/_prometheus/metrics-demo/api/v1/query?${new URLSearchParams({
      query: "requests_total[1m]",
      time: "2024-01-01T00:01:00Z",
    })}`, "GET");
    assert.equal(rangeVectorInstant.status, 422, JSON.stringify(rangeVectorInstant.body));
    assert.match(rangeVectorInstant.body.error, /instant queries cannot return a range vector/);

    const lookbackDelta = await request(baseUrl, `/_prometheus/metrics-demo/api/v1/query?${new URLSearchParams({
      query: "requests_total",
      time: "2024-01-01T00:01:00Z",
      lookback_delta: "1m",
    })}`, "GET");
    assert.equal(lookbackDelta.status, 400, JSON.stringify(lookbackDelta.body));
    assert.match(lookbackDelta.body.error, /lookback_delta.*not supported/);

    for (const query of [
      "PROMQL index=metrics-demo total=(sum(requests_total))",
      'PROMQL index=metrics-demo time="2024-01-01T00:01:00Z" step=1m total=(sum(requests_total))',
      'PROMQL index=metrics-demo start="2024-01-01T00:00:00Z" end="2024-01-01T00:01:00Z" buckets=0 total=(sum(requests_total))',
      'PROMQL index=metrics-demo time="2024-01-01T00:01:00Z" total=(sum())',
      'PROMQL index=metrics-demo time="2024-01-01T00:01:00Z" total=(resets(requests_total[5m]))',
      "FROM metrics-demo | TS_COLLAPSE",
      'PROMQL index=metrics-demo time="2024-01-01T00:01:00Z" total=(sum(requests_total)) | WHERE step > "2024-01-01T00:00:00Z" | TS_COLLAPSE',
      'PROMQL index=metrics-demo time="2024-01-01T00:01:00Z" total=(sum(requests_total)) | TS_COLLAPSE invalid',
    ]) {
      const invalid = await request(baseUrl, "/_query", "POST", { query });
      assert.equal(invalid.status, 400, `${query}: ${JSON.stringify(invalid.body)}`);
    }

    const nineBranchQuery = Array.from({ length: 9 }, () => "requests_total").join(" or ");
    const defaultLimitEsql = await request(baseUrl, "/_query", "POST", {
      query: `PROMQL index=metrics-demo time="2024-01-01T00:01:00Z" total=(${nineBranchQuery})`,
    });
    assert.equal(defaultLimitEsql.status, 400, JSON.stringify(defaultLimitEsql.body));
    const defaultLimitRest = await request(baseUrl, `/_prometheus/metrics-demo/api/v1/query?${new URLSearchParams({
      query: nineBranchQuery,
      time: "2024-01-01T00:01:00Z",
    })}`, "GET");
    assert.equal(defaultLimitRest.status, 400, JSON.stringify(defaultLimitRest.body));

    const branchLimit = await request(baseUrl, "/_cluster/settings", "PUT", {
      persistent: { "esql.query.max_branch_count_per_merge": 9 },
    });
    assert.equal(branchLimit.status, 200, JSON.stringify(branchLimit.body));
    const configuredLimitEsql = await request(baseUrl, "/_query", "POST", {
      query: `PROMQL index=metrics-demo time="2024-01-01T00:01:00Z" total=(${nineBranchQuery})`,
    });
    assert.equal(configuredLimitEsql.status, 200, JSON.stringify(configuredLimitEsql.body));
    const configuredLimitRest = await request(baseUrl, `/_prometheus/metrics-demo/api/v1/query?${new URLSearchParams({
      query: nineBranchQuery,
      time: "2024-01-01T00:01:00Z",
    })}`, "GET");
    assert.equal(configuredLimitRest.status, 200, JSON.stringify(configuredLimitRest.body));

    const defaultTimeoutSettings = await request(baseUrl, "/_cluster/settings?flat_settings=true&include_defaults=true", "GET");
    assert.equal(defaultTimeoutSettings.status, 200, JSON.stringify(defaultTimeoutSettings.body));
    assert.equal(defaultTimeoutSettings.body.defaults["xpack.prometheus.query.timeout"], "2m");

    const invalidTimeout = await request(baseUrl, `/_prometheus/metrics-demo/api/v1/query?${new URLSearchParams({
      query: "requests_total",
      timeout: "0",
    })}`, "GET");
    assert.equal(invalidTimeout.status, 400, JSON.stringify(invalidTimeout.body));
    assert.equal(invalidTimeout.body.errorType, "bad_data");

    const timeoutCap = await request(baseUrl, "/_cluster/settings", "PUT", {
      persistent: { "xpack.prometheus.query.timeout": "0.001ms" },
    });
    assert.equal(timeoutCap.status, 200, JSON.stringify(timeoutCap.body));
    const cappedInstantTimeout = await request(baseUrl, `/_prometheus/metrics-demo/api/v1/query?${new URLSearchParams({
      query: "requests_total",
      timeout: "30",
    })}`, "GET");
    assert.equal(cappedInstantTimeout.status, 503, JSON.stringify(cappedInstantTimeout.body));
    assert.equal(cappedInstantTimeout.body.errorType, "timeout");

    const cappedRangeTimeout = await request(baseUrl, `/_prometheus/metrics-demo/api/v1/query_range?${new URLSearchParams({
      query: "requests_total",
      start: "2024-01-01T00:00:00Z",
      end: "2024-01-01T00:02:00Z",
      step: "30s",
    })}`, "GET");
    assert.equal(cappedRangeTimeout.status, 503, JSON.stringify(cappedRangeTimeout.body));
    assert.equal(cappedRangeTimeout.body.errorType, "timeout");

    const disableTimeoutCap = await request(baseUrl, "/_cluster/settings", "PUT", {
      persistent: { "xpack.prometheus.query.timeout": -1 },
    });
    assert.equal(disableTimeoutCap.status, 200, JSON.stringify(disableTimeoutCap.body));
    const uncappedNoTimeout = await request(baseUrl, `/_prometheus/metrics-demo/api/v1/query?${new URLSearchParams({
      query: "requests_total",
      time: "2024-01-01T00:01:00Z",
    })}`, "GET");
    assert.equal(uncappedNoTimeout.status, 200, JSON.stringify(uncappedNoTimeout.body));

    const restoreTimeoutDefault = await request(baseUrl, "/_cluster/settings", "PUT", {
      persistent: { "xpack.prometheus.query.timeout": null },
    });
    assert.equal(restoreTimeoutDefault.status, 200, JSON.stringify(restoreTimeoutDefault.body));
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
