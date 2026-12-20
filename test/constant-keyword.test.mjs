import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine } from "../dist/core/engine.js";
import { listenElasticsearchServer } from "../dist/index.js";

async function request(baseUrl, path, method = "GET", body) {
  const response = await fetch(baseUrl + path, {
    method,
    headers: { "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  return { status: response.status, body: await response.json() };
}

async function closeServer(server) {
  server.closeAllConnections?.();
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

test("constant_keyword fields provide index-wide values for reads and learn one immutable value", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-constant-keyword-"));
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
  t.after(async () => {
    await closeServer(server);
    await rm(dataPath, { recursive: true, force: true });
  });
  let baseUrl = "http://127.0.0.1:" + server.address().port;

  const configured = await request(baseUrl, "/configured", "PUT", {
    settings: { number_of_shards: 1, number_of_replicas: 0 },
    mappings: { properties: {
      region: { type: "constant_keyword", value: "eu" },
    } },
  });
  assert.equal(configured.status, 200, JSON.stringify(configured.body));
  for (const [id, source] of [["without-field", { message: "first" }], ["with-field", { region: "eu", message: "second" }]]) {
    const indexed = await request(baseUrl, "/configured/_doc/" + id, "PUT", source);
    assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
  }

  const configuredSearch = await request(baseUrl, "/configured/_search", "POST", {
    size: 10,
    query: { term: { region: "eu" } },
    fields: ["region"],
    docvalue_fields: ["region"],
    sort: [{ region: "asc" }],
    aggregations: { regions: { terms: { field: "region" } } },
  });
  assert.equal(configuredSearch.status, 200, JSON.stringify(configuredSearch.body));
  assert.equal(configuredSearch.body.hits.total.value, 2);
  assert.deepEqual(configuredSearch.body.hits.hits.map((hit) => hit.fields.region), [["eu"], ["eu"]]);
  assert.deepEqual(configuredSearch.body.hits.hits.map((hit) => hit.sort[0]), ["eu", "eu"]);
  assert.deepEqual(configuredSearch.body.aggregations.regions.buckets.map((bucket) => [bucket.key, bucket.doc_count]), [["eu", 2]]);
  const missingSourceHit = configuredSearch.body.hits.hits.find((hit) => hit._id === "without-field");
  assert.equal(Object.hasOwn(missingSourceHit._source, "region"), false);

  const exists = await request(baseUrl, "/configured/_search", "POST", {
    query: { exists: { field: "region" } },
  });
  assert.equal(exists.status, 200, JSON.stringify(exists.body));
  assert.equal(exists.body.hits.total.value, 2);
  for (const query of [
    { match: { region: "eu" } },
    { prefix: { region: "e" } },
    { wildcard: { region: "e*" } },
    { range: { region: { gte: "eu", lte: "eu" } } },
  ]) {
    const matched = await request(baseUrl, "/configured/_search", "POST", { query });
    assert.equal(matched.status, 200, JSON.stringify(matched.body));
    assert.equal(matched.body.hits.total.value, 2, JSON.stringify(query));
  }
  const script = await request(baseUrl, "/configured/_search", "POST", {
    query: { script: { script: { source: "doc['region'].value == 'eu'" } } },
  });
  assert.equal(script.status, 200, JSON.stringify(script.body));
  assert.equal(script.body.hits.total.value, 2);

  const wrongConfiguredValue = await request(baseUrl, "/configured/_doc/wrong", "PUT", { region: "us" });
  assert.equal(wrongConfiguredValue.status, 400, JSON.stringify(wrongConfiguredValue.body));
  const explicitNull = await request(baseUrl, "/configured/_doc/null", "PUT", { region: null });
  assert.equal(explicitNull.status, 400, JSON.stringify(explicitNull.body));

  const inferred = await request(baseUrl, "/inferred", "PUT", {
    settings: { number_of_shards: 1, number_of_replicas: 0 },
    mappings: { properties: { region: { type: "constant_keyword" } } },
  });
  assert.equal(inferred.status, 200, JSON.stringify(inferred.body));
  const early = await request(baseUrl, "/inferred/_doc/early", "PUT", { message: "before value is learned" });
  assert.equal(early.status, 201, JSON.stringify(early.body));
  const beforeLearning = await request(baseUrl, "/inferred/_search", "POST", {
    query: { exists: { field: "region" } },
  });
  assert.equal(beforeLearning.body.hits.total.value, 0);
  for (const [id, source] of [["learn", { region: "us" }], ["late", { message: "after value is learned" }]]) {
    const indexed = await request(baseUrl, "/inferred/_doc/" + id, "PUT", source);
    assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
  }

  const inferredMapping = await request(baseUrl, "/inferred/_mapping");
  assert.equal(inferredMapping.body.inferred.mappings.properties.region.value, "us");
  const inferredSearch = await request(baseUrl, "/inferred/_search", "POST", {
    query: { term: { region: "us" } },
    sort: [{ region: "asc" }],
    aggs: { regions: { terms: { field: "region" } } },
  });
  assert.equal(inferredSearch.status, 200, JSON.stringify(inferredSearch.body));
  assert.equal(inferredSearch.body.hits.total.value, 3);
  assert.deepEqual(inferredSearch.body.aggregations.regions.buckets.map((bucket) => [bucket.key, bucket.doc_count]), [["us", 3]]);

  const changedMappingValue = await request(baseUrl, "/inferred/_mapping", "PUT", {
    properties: { region: { type: "constant_keyword", value: "ca" } },
  });
  assert.equal(changedMappingValue.status, 400, JSON.stringify(changedMappingValue.body));
  const changedFieldType = await request(baseUrl, "/inferred/_mapping", "PUT", {
    properties: { region: { type: "keyword" } },
  });
  assert.equal(changedFieldType.status, 400, JSON.stringify(changedFieldType.body));
  const removedField = await request(baseUrl, "/inferred/_mapping", "PUT", {
    properties: { region: null },
  });
  assert.equal(removedField.status, 400, JSON.stringify(removedField.body));
  const wrongInferredValue = await request(baseUrl, "/inferred/_doc/wrong", "PUT", { region: "ca" });
  assert.equal(wrongInferredValue.status, 400, JSON.stringify(wrongInferredValue.body));
  const validAfterFailures = await request(baseUrl, "/inferred/_count", "POST", {});
  assert.equal(validAfterFailures.status, 200, JSON.stringify(validAfterFailures.body));
  assert.equal(validAfterFailures.body.count, 3);

});

test("inferred constant_keyword values survive an engine restart", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-constant-keyword-recovery-"));
  let engine = await ElasticsearchEngine.open(dataPath, "constant-keyword-recovery", undefined, join(dataPath, "config"));
  t.after(async () => {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  });

  await engine.createIndex("events", {
    settings: { number_of_shards: 1, number_of_replicas: 0 },
    mappings: { properties: { tenant: { type: "constant_keyword" } } },
  });
  await engine.indexDocument("events", "early", { message: "before the value is learned" });
  await engine.indexDocument("events", "learn", { tenant: "north" });
  await engine.close();
  engine = await ElasticsearchEngine.open(dataPath, "constant-keyword-recovery", undefined, join(dataPath, "config"));

  assert.equal(engine.getIndex("events").mappings.properties.tenant.value, "north");
  const result = engine.search("events", { query: { term: { tenant: "north" } } });
  assert.equal(result.hits.total.value, 2);
});
