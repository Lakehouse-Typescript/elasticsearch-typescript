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

test("ES|QL TS WITHOUT groups by remaining dimensions and emits the time-series identity", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-ts-without-"));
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
    const created = await request(baseUrl, "/metrics-without", "PUT", {
      settings: { "index.mode": "time_series", "index.routing_path": ["cluster", "pod", "region"] },
      mappings: { properties: {
        "@timestamp": { type: "date" },
        cluster: { type: "keyword", time_series_dimension: true },
        pod: { type: "keyword", time_series_dimension: true },
        region: { type: "keyword", time_series_dimension: true },
        deployment: { type: "keyword" },
        cpu: { type: "double", time_series_metric: "gauge" },
      } },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));

    for (const [id, cluster, pod, region, cpu] of [
      ["prod-one", "prod", "one", "us", 10],
      ["prod-two", "prod", "two", "us", 20],
      ["staging-one", "staging", "one", "us", 30],
      ["staging-two", "staging", "two", "eu", 40],
    ]) {
      const indexed = await request(baseUrl, `/metrics-without/_doc/${id}?refresh=true`, "PUT", {
        "@timestamp": "2024-01-01T00:00:20Z",
        cluster,
        pod,
        region,
        deployment: "stable",
        cpu,
      });
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    const exceptPod = await request(baseUrl, "/_query", "POST", {
      query: "TS metrics-without | STATS total = SUM(cpu) BY WITHOUT(pod) | SORT total, _timeseries",
    });
    assert.equal(exceptPod.status, 200, JSON.stringify(exceptPod.body));
    assert.deepEqual(exceptPod.body.columns.map(({ name }) => name), ["total", "_timeseries"]);
    assert.deepEqual(exceptPod.body.values, [
      [30, '{"cluster":"prod","region":"us"}'],
      [30, '{"cluster":"staging","region":"us"}'],
      [40, '{"cluster":"staging","region":"eu"}'],
    ]);

    const exceptPodAndRegion = await request(baseUrl, "/_query", "POST", {
      query: "TS metrics-without | STATS total = SUM(cpu) BY WITHOUT(pod, region) | SORT total, _timeseries",
    });
    assert.equal(exceptPodAndRegion.status, 200, JSON.stringify(exceptPodAndRegion.body));
    assert.deepEqual(exceptPodAndRegion.body.values, [
      [30, '{"cluster":"prod"}'],
      [70, '{"cluster":"staging"}'],
    ]);

    const allDimensions = await request(baseUrl, "/_query", "POST", {
      query: "TS metrics-without | STATS total = SUM(cpu) BY WITHOUT() | SORT total",
    });
    assert.equal(allDimensions.status, 200, JSON.stringify(allDimensions.body));
    assert.deepEqual(allDimensions.body.values, [
      [10, '{"cluster":"prod","pod":"one","region":"us"}'],
      [20, '{"cluster":"prod","pod":"two","region":"us"}'],
      [30, '{"cluster":"staging","pod":"one","region":"us"}'],
      [40, '{"cluster":"staging","pod":"two","region":"eu"}'],
    ]);

    const aliased = await request(baseUrl, "/_query", "POST", {
      query: "TS metrics-without | STATS total = SUM(cpu) BY dims = WITHOUT(pod) | SORT total, dims",
    });
    assert.equal(aliased.status, 200, JSON.stringify(aliased.body));
    assert.deepEqual(aliased.body.columns.map(({ name }) => name), ["total", "dims"]);
    assert.deepEqual(aliased.body.values, exceptPod.body.values);

    const multipleAliases = await request(baseUrl, "/_query", "POST", {
      query: "TS metrics-without | STATS total = SUM(cpu) BY cluster_pod = WITHOUT(region), cluster_region = WITHOUT(pod) | SORT total, cluster_pod, cluster_region",
    });
    assert.equal(multipleAliases.status, 200, JSON.stringify(multipleAliases.body));
    assert.deepEqual(multipleAliases.body.columns.map(({ name }) => name), ["total", "cluster_pod", "cluster_region"]);
    assert.deepEqual(multipleAliases.body.values, [
      [10, '{"cluster":"prod","pod":"one"}', '{"cluster":"prod","region":"us"}'],
      [20, '{"cluster":"prod","pod":"two"}', '{"cluster":"prod","region":"us"}'],
      [30, '{"cluster":"staging","pod":"one"}', '{"cluster":"staging","region":"us"}'],
      [40, '{"cluster":"staging","pod":"two"}', '{"cluster":"staging","region":"eu"}'],
    ]);

    const bucketed = await request(baseUrl, "/_query", "POST", {
      query: "TS metrics-without | STATS total = SUM(cpu) BY WITHOUT(pod), bucket = TBUCKET(1 minute) | SORT total, _timeseries",
    });
    assert.equal(bucketed.status, 200, JSON.stringify(bucketed.body));
    assert.deepEqual(bucketed.body.columns.map(({ name }) => name), ["total", "_timeseries", "bucket"]);
    assert.deepEqual(bucketed.body.values, [
      [30, '{"cluster":"prod","region":"us"}', "2024-01-01T00:00:00.000Z"],
      [30, '{"cluster":"staging","region":"us"}', "2024-01-01T00:00:00.000Z"],
      [40, '{"cluster":"staging","region":"eu"}', "2024-01-01T00:00:00.000Z"],
    ]);

    const bareAggregation = await request(baseUrl, "/_query", "POST", {
      query: "TS metrics-without | STATS AVG_OVER_TIME(cpu) BY WITHOUT()",
    });
    assert.equal(bareAggregation.status, 200, JSON.stringify(bareAggregation.body));
    assert.deepEqual(bareAggregation.body.values, [
      [10, '{"cluster":"prod","pod":"one","region":"us"}'],
      [20, '{"cluster":"prod","pod":"two","region":"us"}'],
      [30, '{"cluster":"staging","pod":"one","region":"us"}'],
      [40, '{"cluster":"staging","pod":"two","region":"eu"}'],
    ]);

    const ordinaryStats = await request(baseUrl, "/_query", "POST", {
      query: "FROM metrics-without | STATS total = SUM(cpu) BY WITHOUT(pod)",
    });
    assert.equal(ordinaryStats.status, 400, JSON.stringify(ordinaryStats.body));
    assert.match(ordinaryStats.body.error.reason, /WITHOUT is only supported in time-series queries/);

    const laterStats = await request(baseUrl, "/_query", "POST", {
      query: "TS metrics-without | STATS total = SUM(cpu) BY cluster | STATS max_total = MAX(total) BY WITHOUT(cluster)",
    });
    assert.equal(laterStats.status, 400, JSON.stringify(laterStats.body));
    assert.match(laterStats.body.error.reason, /WITHOUT is only supported in time-series queries/);

    const computedDimension = await request(baseUrl, "/_query", "POST", {
      query: "TS metrics-without | STATS total = SUM(cpu) BY WITHOUT(LOWER(pod))",
    });
    assert.equal(computedDimension.status, 400, JSON.stringify(computedDimension.body));
    assert.match(computedDimension.body.error.reason, /WITHOUT requires field names as arguments/);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
