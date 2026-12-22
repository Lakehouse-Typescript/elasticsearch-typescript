import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine, listenElasticsearchServer } from "../dist/index.js";

async function request(baseUrl, path, method = "GET", body, authorization) {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: { "content-type": "application/json", ...(authorization ? { authorization } : {}) },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  return { status: response.status, body: await response.json() };
}

async function startServer(dataPath, clusterName) {
  return listenElasticsearchServer({
    dataPath,
    clusterName,
    host: "127.0.0.1",
    port: 0,
    transportHost: "127.0.0.1",
    transportPort: 0,
    securityEnabled: false,
    httpTls: false,
    transportTls: false,
  });
}

async function closeServer(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

test("data stream failure stores capture mapping and ingest failures and support the failure selector", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-failure-store-"));
  let server = await startServer(dataPath, "data-stream-failure-store-test");
  t.after(async () => {
    await closeServer(server);
    await rm(dataPath, { recursive: true, force: true });
  });
  let baseUrl = `http://127.0.0.1:${server.address().port}`;

  assert.equal((await request(baseUrl, "/_index_template/failure-store-template", "PUT", {
    index_patterns: ["failure-store-*"],
    data_stream: {},
    template: {
      data_stream_options: { failure_store: { enabled: true } },
      settings: { number_of_shards: 1, number_of_replicas: 0 },
      mappings: { properties: {
        "@timestamp": { type: "date" },
        count: { type: "long" },
      } },
    },
  })).status, 200);
  assert.equal((await request(baseUrl, "/_ingest/pipeline/failure-store-fail", "PUT", {
    processors: [{ fail: { message: "pipeline rejected source" }, tag: "source-check" }],
  })).status, 200);
  assert.equal((await request(baseUrl, "/_data_stream/failure-store-events", "PUT")).status, 200);

  const mappingFailure = await request(baseUrl, "/failure-store-events/_create/invalid?refresh=true", "PUT", {
    "@timestamp": "2026-12-19T00:00:00Z",
    count: "not-a-number",
  });
  assert.equal(mappingFailure.status, 201, JSON.stringify(mappingFailure.body));
  assert.equal(mappingFailure.body.failure_store, "used");
  assert.match(mappingFailure.body._index, /^\.fs-failure-store-events-/u);
  assert.equal(mappingFailure.body._shards.total, 1);

  const failureIndexSettings = await request(baseUrl, `/${mappingFailure.body._index}/_settings?flat_settings=true`);
  assert.equal(failureIndexSettings.body[mappingFailure.body._index].settings["index.auto_expand_replicas"], "0-1");
  const failureIndexHealth = await request(baseUrl, `/_cluster/health/${mappingFailure.body._index}`);
  assert.equal(failureIndexHealth.body.status, "green");
  assert.equal(failureIndexHealth.body.active_shards, 1);
  assert.equal(failureIndexHealth.body.unassigned_shards, 0);

  const pipelineFailure = await request(baseUrl, "/failure-store-events/_create/pipeline?pipeline=failure-store-fail&refresh=true", "PUT", {
    "@timestamp": "2026-12-19T00:00:00Z",
    count: 4,
  });
  assert.equal(pipelineFailure.status, 201, JSON.stringify(pipelineFailure.body));
  assert.equal(pipelineFailure.body.failure_store, "used");

  const failures = await request(baseUrl, "/failure-store-events::failures/_search");
  assert.equal(failures.status, 200, JSON.stringify(failures.body));
  assert.equal(failures.body.hits.total.value, 2);
  const mappingDocument = failures.body.hits.hits.find((hit) => hit._source.document.id === "invalid");
  assert.equal(mappingDocument._source.document.index, "failure-store-events");
  assert.equal(mappingDocument._source.document.source.count, "not-a-number");
  const pipelineDocument = failures.body.hits.hits.find((hit) => hit._source.document.id === "pipeline");
  assert.equal(pipelineDocument._source.error.pipeline, "failure-store-fail");
  assert.deepEqual(pipelineDocument._source.error.pipeline_trace, ["failure-store-fail"]);
  assert.equal(pipelineDocument._source.error.processor_tag, "source-check");
  assert.equal(pipelineDocument._source.error.processor_type, "fail");

  assert.equal((await request(baseUrl, "/failure-store-events/_create/conflict", "PUT", {
    "@timestamp": "2026-12-19T00:00:00Z",
    count: 9,
  })).status, 201);
  const versionConflict = await request(baseUrl, "/failure-store-events/_create/conflict", "PUT", {
    "@timestamp": "2026-12-19T00:00:00Z",
    count: "not-a-number",
  });
  assert.equal(versionConflict.status, 409);
  assert.equal(versionConflict.body.error.failure_store, undefined);

  const dataStream = await request(baseUrl, "/_data_stream/failure-store-events");
  assert.equal(dataStream.body.data_streams[0].failure_store.enabled, true);
  assert.equal(dataStream.body.data_streams[0].failure_store.indices.length, 1);

  const rollover = await request(baseUrl, "/failure-store-events::failures/_rollover", "POST", {});
  assert.equal(rollover.status, 200, JSON.stringify(rollover.body));
  assert.equal(rollover.body.rolled_over, true);
  assert.match(rollover.body.new_index, /^\.fs-failure-store-events-/u);

  const customFailureIndex = await request(baseUrl, "/failure-store-custom", "PUT", {});
  assert.equal(customFailureIndex.status, 200);
  const modified = await request(baseUrl, "/_data_stream/_modify", "POST", { actions: [{
    add_backing_index: { data_stream: "failure-store-events", index: "failure-store-custom", failure_store: true },
  }] });
  assert.equal(modified.status, 200, JSON.stringify(modified.body));
  const attachedIndexSettings = await request(baseUrl, "/failure-store-custom/_settings?flat_settings=true");
  assert.equal(attachedIndexSettings.body["failure-store-custom"].settings["index.auto_expand_replicas"], undefined);
  const afterModify = await request(baseUrl, "/_data_stream/failure-store-events");
  assert.equal(afterModify.body.data_streams[0].failure_store.indices.at(-1).index_name, "failure-store-custom");

  await closeServer(server);
  server = await startServer(dataPath, "data-stream-failure-store-test");
  baseUrl = `http://127.0.0.1:${server.address().port}`;
  const recovered = await request(baseUrl, "/failure-store-events::failures/_search");
  assert.equal(recovered.status, 200, JSON.stringify(recovered.body));
  assert.equal(recovered.body.hits.total.value, 2);
  const recoveredStream = await request(baseUrl, "/_data_stream/failure-store-events");
  assert.equal(recoveredStream.body.data_streams[0].failure_store.indices.at(-1).index_name, "failure-store-custom");
});

test("data stream failure-store options report disabled failures and can be updated", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-failure-options-"));
  const server = await startServer(dataPath, "data-stream-failure-options-test");
  t.after(async () => {
    await closeServer(server);
    await rm(dataPath, { recursive: true, force: true });
  });
  const baseUrl = `http://127.0.0.1:${server.address().port}`;

  assert.equal((await request(baseUrl, "/_index_template/failure-options-template", "PUT", {
    index_patterns: ["failure-options-*"],
    data_stream: {},
    template: {
      settings: { number_of_shards: 1, number_of_replicas: 0 },
      mappings: { properties: {
        "@timestamp": { type: "date" },
        count: { type: "long" },
      } },
    },
  })).status, 200);
  assert.equal((await request(baseUrl, "/_data_stream/failure-options-events", "PUT")).status, 200);
  const defaultLifecycle = await request(baseUrl, "/_data_stream/failure-options-events");
  assert.deepEqual(defaultLifecycle.body.data_streams[0].failure_store.lifecycle, {
    enabled: true,
    effective_retention: "30d",
    retention_determined_by: "default_failures_retention",
  });

  const disabled = await request(baseUrl, "/failure-options-events/_create/invalid", "PUT", {
    "@timestamp": "2026-12-19T00:00:00Z",
    count: "not-a-number",
  });
  assert.equal(disabled.status, 400);
  assert.equal(disabled.body.error.failure_store, "not_enabled");

  assert.equal((await request(baseUrl, "/_data_stream/failure-options-events/_options", "PUT", {
    failure_store: { enabled: true },
  })).status, 200);
  const enabled = await request(baseUrl, "/failure-options-events/_create/invalid-enabled", "PUT", {
    "@timestamp": "2026-12-19T00:00:00Z",
    count: "not-a-number",
  });
  assert.equal(enabled.status, 201, JSON.stringify(enabled.body));
  assert.equal(enabled.body.failure_store, "used");

  assert.equal((await request(baseUrl, "/_data_stream/failure-options-events/_options", "DELETE")).status, 200);
  const reset = await request(baseUrl, "/_data_stream/failure-options-events/_options");
  assert.deepEqual(reset.body.data_streams[0].options, {});

  assert.equal((await request(baseUrl, "/_cluster/settings", "PUT", {
    persistent: {
      "data_streams.failure_store.enabled": ["failure-options-*"],
      "data_streams.lifecycle.retention.failures_default": "15d",
      "data_streams.lifecycle.retention.max": "20d",
    },
  })).status, 200);
  const configuredDefaultLifecycle = await request(baseUrl, "/_data_stream/failure-options-events");
  assert.deepEqual(configuredDefaultLifecycle.body.data_streams[0].failure_store.lifecycle, {
    enabled: true,
    effective_retention: "15d",
    retention_determined_by: "default_failures_retention",
  });

  assert.equal((await request(baseUrl, "/_cluster/settings", "PUT", {
    persistent: { "data_streams.lifecycle.retention.max": "10d" },
  })).status, 200);
  const cappedLifecycle = await request(baseUrl, "/_data_stream/failure-options-events");
  assert.deepEqual(cappedLifecycle.body.data_streams[0].failure_store.lifecycle, {
    enabled: true,
    effective_retention: "10d",
    retention_determined_by: "max_global_retention",
  });

  assert.equal((await request(baseUrl, "/_data_stream/failure-options-events/_options", "PUT", {
    failure_store: { enabled: true, lifecycle: { data_retention: "5d" } },
  })).status, 200);
  const configuredLifecycle = await request(baseUrl, "/_data_stream/failure-options-events");
  assert.deepEqual(configuredLifecycle.body.data_streams[0].failure_store.lifecycle, {
    data_retention: "5d",
    enabled: true,
    effective_retention: "5d",
    retention_determined_by: "data_stream_configuration",
  });

  const clusterEnabled = await request(baseUrl, "/failure-options-events/_create/cluster-enabled", "PUT", {
    "@timestamp": "2026-12-19T00:00:00Z",
    count: "not-a-number",
  });
  assert.equal(clusterEnabled.status, 201, JSON.stringify(clusterEnabled.body));
  assert.equal(clusterEnabled.body.failure_store, "used");
  assert.equal((await request(baseUrl, "/_data_stream/failure-options-events/_options", "PUT", {
    failure_store: { enabled: false, lifecycle: { enabled: false } },
  })).status, 200);
  const explicitlyDisabled = await request(baseUrl, "/failure-options-events/_create/cluster-overridden", "PUT", {
    "@timestamp": "2026-12-19T00:00:00Z",
    count: "not-a-number",
  });
  assert.equal(explicitlyDisabled.status, 400);
  assert.equal(explicitlyDisabled.body.error.failure_store, "not_enabled");
  const disabledLifecycle = await request(baseUrl, "/_data_stream/failure-options-events");
  assert.deepEqual(disabledLifecycle.body.data_streams[0].failure_store.lifecycle, {
    data_retention: "5d",
    enabled: false,
  });
});

test("failure-store lifecycle expires rolled-over indices while the main data stream lifecycle is disabled", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-failure-retention-"));
  const configPath = join(dataPath, "config");
  await mkdir(configPath, { recursive: true });
  const engine = await ElasticsearchEngine.open(dataPath, "failure-retention-test", undefined, configPath);
  t.after(async () => {
    await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  });

  await engine.putIndexTemplate("failure-retention-template", {
    index_patterns: ["failure-retention-events"],
    data_stream: {},
    template: {
      lifecycle: { enabled: false },
      data_stream_options: {
        failure_store: { enabled: true, lifecycle: { data_retention: 0 } },
      },
      settings: { number_of_shards: 1, number_of_replicas: 0 },
      mappings: { properties: {
        "@timestamp": { type: "date" },
        count: { type: "long" },
      } },
    },
  });
  const stream = await engine.createDataStream("failure-retention-events");
  const failure = await engine.indexDocument(stream.name, "invalid", {
    "@timestamp": new Date().toISOString(),
    count: "invalid",
  });
  assert.equal(failure.failure_store, "used");
  const expiredIndex = failure._index;
  assert.equal(engine.getIndex(expiredIndex).settings["index.auto_expand_replicas"], "0-1");
  assert.equal(engine.health(expiredIndex, 1).status, "green");
  assert.equal(engine.health(expiredIndex, 1).active_shards, 1);
  assert.equal(engine.health(expiredIndex, 1).active_shards_percent_as_number, 100);
  assert.equal(engine.health(expiredIndex, 2).status, "green");
  assert.equal(engine.health(expiredIndex, 2).active_shards, 2);
  assert.equal(engine.health(expiredIndex, 2).active_shards_percent_as_number, 100);
  const rollover = await engine.rolloverDataStreamFailureStore(stream.name);
  assert.equal(rollover.rolledOver, true);
  await engine.putSettings(expiredIndex, { "index.lifecycle.origination_date": Date.now() - 1_000 });

  await engine.runDataStreamLifecycleIteration();

  const updated = engine.getDataStreams(stream.name)[0];
  assert.equal(updated.failureStore.indices.includes(expiredIndex), false);
  assert.equal(updated.failureStore.indices.length, 1);
  assert.equal(engine.getIndex(updated.failureStore.indices[0]).name, updated.failureStore.indices[0]);
});

test("a regular-index pipeline reroute preserves its source for a data stream failure store", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-rerouted-failure-store-"));
  const server = await startServer(dataPath, "rerouted-data-stream-failure-store-test");
  t.after(async () => {
    await closeServer(server);
    await rm(dataPath, { recursive: true, force: true });
  });
  const baseUrl = `http://127.0.0.1:${server.address().port}`;

  assert.equal((await request(baseUrl, "/_index_template/rerouted-failure-template", "PUT", {
    index_patterns: ["rerouted-failure-*"],
    data_stream: {},
    template: {
      data_stream_options: { failure_store: { enabled: true } },
      mappings: { properties: {
        "@timestamp": { type: "date" },
        count: { type: "long" },
      } },
    },
  })).status, 200);
  assert.equal((await request(baseUrl, "/_ingest/pipeline/route-to-failure-stream", "PUT", {
    processors: [{ reroute: { destination: "rerouted-failure-events" } }],
  })).status, 200);
  assert.equal((await request(baseUrl, "/_data_stream/rerouted-failure-events", "PUT")).status, 200);
  assert.equal((await request(baseUrl, "/ordinary-index", "PUT")).status, 200);

  const failure = await request(
    baseUrl,
    "/ordinary-index/_create/routed?pipeline=route-to-failure-stream&refresh=true",
    "PUT",
    { "@timestamp": "2026-12-21T00:00:00Z", count: "not-a-number" },
  );
  assert.equal(failure.status, 201, JSON.stringify(failure.body));
  assert.equal(failure.body.failure_store, "used");

  const failures = await request(baseUrl, "/rerouted-failure-events::failures/_search");
  assert.equal(failures.status, 200, JSON.stringify(failures.body));
  assert.equal(failures.body.hits.total.value, 1);
  assert.equal(failures.body.hits.hits[0]._source.document.index, "rerouted-failure-events");
  assert.equal(failures.body.hits.hits[0]._source.document.source.count, "not-a-number");
});

test("failure-store searches require the read_failure_store privilege", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-failure-auth-"));
  const server = await listenElasticsearchServer({
    dataPath,
    clusterName: "data-stream-failure-auth-test",
    host: "127.0.0.1",
    port: 0,
    transportHost: "127.0.0.1",
    transportPort: 0,
    securityEnabled: true,
    elasticPassword: "test-password",
    httpTls: false,
  });
  t.after(async () => {
    await closeServer(server);
    await rm(dataPath, { recursive: true, force: true });
  });
  const baseUrl = `http://127.0.0.1:${server.address().port}`;
  const basic = (username) => `Basic ${Buffer.from(`${username}:test-password`).toString("base64")}`;
  const requestAs = (username, path, method = "GET", body) => request(baseUrl, path, method, body, basic(username));

  assert.equal((await requestAs("elastic", "/_index_template/failure-auth-template", "PUT", {
    index_patterns: ["failure-auth-*"],
    data_stream: {},
    template: {
      data_stream_options: { failure_store: { enabled: true } },
      settings: { number_of_shards: 1, number_of_replicas: 0 },
      mappings: { dynamic: "strict", properties: { "@timestamp": { type: "date" } } },
    },
  })).status, 200);
  assert.equal((await requestAs("elastic", "/_data_stream/failure-auth-events", "PUT")).status, 200);
  const indexed = await requestAs("elastic", "/failure-auth-events/_create/invalid", "PUT", {
    "@timestamp": "2026-12-19T00:00:00Z",
    unexpected: "strict mapping failure",
  });
  assert.equal(indexed.status, 201, JSON.stringify(indexed.body));

  for (const [roleName, privilege] of [["failure-reader-role", "read_failure_store"], ["ordinary-reader-role", "read"]]) {
    assert.equal((await requestAs("elastic", `/_security/role/${roleName}`, "PUT", {
      indices: [{ names: ["failure-auth-events"], privileges: [privilege] }],
    })).status, 200);
    const username = roleName.replace("-role", "");
    assert.equal((await requestAs("elastic", `/_security/user/${username}`, "PUT", {
      password: "test-password",
      roles: [roleName],
    })).status, 200);
  }

  const failureReader = await requestAs("failure-reader", "/failure-auth-events::failures/_search");
  assert.equal(failureReader.status, 200, JSON.stringify(failureReader.body));
  assert.equal(failureReader.body.hits.total.value, 1);
  const ordinaryReader = await requestAs("ordinary-reader", "/failure-auth-events::failures/_search");
  assert.equal(ordinaryReader.status, 403);
});
