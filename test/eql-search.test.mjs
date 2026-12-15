import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";
import { murmur3Hash } from "../dist/core/routing.js";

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

test("EQL samples match events without timestamps", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-eql-sample-"));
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
    const index = "eql-sample-without-timestamp";
    const created = await request(baseUrl, `/${index}`, "PUT", {
      mappings: { properties: {
        host: { type: "keyword" },
        kind: { type: "keyword" },
      } },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));

    for (const [id, kind] of [["1", "start"], ["2", "finish"]]) {
      const indexed = await request(baseUrl, `/${index}/_doc/${id}?refresh=true`, "PUT", { host: "alpha", kind });
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    const result = await request(baseUrl, `/${index}/_eql/search`, "POST", {
      query: 'sample by host [any where kind == "start"] [any where kind == "finish"]',
    });
    assert.equal(result.status, 200, JSON.stringify(result.body));
    assert.equal(result.body.is_partial, false);
    assert.equal(result.body.is_running, false);
    assert.equal(result.body.hits.total.value, 1);
    assert.deepEqual(result.body.hits.sequences[0].join_keys, ["alpha"]);
    assert.deepEqual(result.body.hits.sequences[0].events.map((event) => event._id), ["1", "2"]);

    const runtimeIndex = "eql-runtime-fields";
    const runtimeCreated = await request(baseUrl, `/${runtimeIndex}`, "PUT", {
      mappings: { properties: { "@timestamp": { type: "date" }, raw_status: { type: "keyword" } } },
    });
    assert.equal(runtimeCreated.status, 200, JSON.stringify(runtimeCreated.body));
    const runtimeIndexed = await request(baseUrl, `/${runtimeIndex}/_doc/1?refresh=true`, "PUT", {
      "@timestamp": "2026-01-02T00:00:00Z",
      raw_status: "up",
    });
    assert.equal(runtimeIndexed.status, 201, JSON.stringify(runtimeIndexed.body));

    const runtimeResult = await request(baseUrl, `/${runtimeIndex}/_eql/search`, "POST", {
      query: 'any where derived_status == "up"',
      runtime_mappings: {
        derived_status: { type: "keyword", script: "emit(doc['raw_status'].value)" },
      },
      fields: ["derived_status", { field: "@timestamp", format: "epoch_millis" }],
    });
    assert.equal(runtimeResult.status, 200, JSON.stringify(runtimeResult.body));
    assert.equal(runtimeResult.body.hits.total.value, 1);
    assert.deepEqual(runtimeResult.body.hits.events[0]._source, {
      "@timestamp": "2026-01-02T00:00:00Z",
      raw_status: "up",
    });
    assert.deepEqual(runtimeResult.body.hits.events[0].fields, {
      derived_status: ["up"],
      "@timestamp": ["1767312000000"],
    });
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("EQL validates mapped fields and comparison constraints", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-eql-validation-"));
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
    const index = "eql-mapping-validation";
    const created = await request(baseUrl, `/${index}`, "PUT", {
      mappings: { properties: {
        "@timestamp": { type: "date" },
        event: { properties: { category: { type: "keyword" } } },
        status: { type: "keyword" },
        other_status: { type: "keyword" },
        message: { type: "text", fields: { keyword: { type: "keyword" } } },
        status_alias: { type: "alias", path: "status" },
        details: { type: "nested", properties: { value: { type: "keyword" } } },
      } },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));
    const indexed = await request(baseUrl, `/${index}/_doc/1?refresh=true`, "PUT", {
      "@timestamp": "2026-01-02T00:00:00Z",
      event: { category: "process" },
      status: "ready",
      other_status: "ready",
      message: "hello",
      details: [{ value: "hidden" }],
    });
    assert.equal(indexed.status, 201, JSON.stringify(indexed.body));

    const search = (query, options = {}) => request(baseUrl, `/${index}/_eql/search`, "POST", { query, ...options });
    const missingField = await search('any where absent_field == "x"');
    assert.equal(missingField.status, 400, JSON.stringify(missingField.body));
    assert.match(missingField.body.error.reason, /field \[absent_field\] is not mapped/);

    const optionalField = await search("any where ?absent_field == null");
    assert.equal(optionalField.status, 200, JSON.stringify(optionalField.body));
    assert.equal(optionalField.body.hits.total.value, 1);

    const textField = await search('any where message == "hello"');
    assert.equal(textField.status, 400, JSON.stringify(textField.body));
    assert.match(textField.body.error.reason, /does not support text field \[message\]/);

    const fieldComparison = await search("any where status == other_status");
    assert.equal(fieldComparison.status, 400, JSON.stringify(fieldComparison.body));
    assert.match(fieldComparison.body.error.reason, /cannot compare one field with another field/);

    const nestedField = await search('any where details.value == "hidden"');
    assert.equal(nestedField.status, 400, JSON.stringify(nestedField.body));
    assert.match(nestedField.body.error.reason, /does not support nested field \[details.value\]/);

    const validField = await search('process where status == "ready"', { fields: ["message.keyword", "status_alias"] });
    assert.equal(validField.status, 200, JSON.stringify(validField.body));
    assert.equal(validField.body.hits.total.value, 1);
    assert.deepEqual(validField.body.hits.events[0].fields, {
      "message.keyword": ["hello"],
      status_alias: ["ready"],
    });

    const multiFieldQuery = await search('any where message.keyword == "hello"');
    assert.equal(multiFieldQuery.status, 200, JSON.stringify(multiFieldQuery.body));
    assert.equal(multiFieldQuery.body.hits.total.value, 1);

    const aliasQuery = await search('any where status_alias == "ready"');
    assert.equal(aliasQuery.status, 200, JSON.stringify(aliasQuery.body));
    assert.equal(aliasQuery.body.hits.total.value, 1);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("EQL pages across shards and reports partial results after a shard failure", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-eql-shards-"));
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
    const index = "eql-shard-scrolls";
    const created = await request(baseUrl, `/${index}`, "PUT", {
      settings: { number_of_shards: 2, number_of_replicas: 0 },
      mappings: { properties: {
        "@timestamp": { type: "date" },
        status: { type: "keyword" },
        host: { type: "keyword" },
        kind: { type: "keyword" },
      } },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));
    const ids = [[], []];
    for (let candidate = 0; ids[0].length < 4 || ids[1].length < 2; candidate += 1) {
      const id = `event-${candidate}`;
      const hash = murmur3Hash(id);
      const shard = ((hash % 2) + 2) % 2;
      if (ids[shard].length < (shard === 0 ? 4 : 2)) ids[shard].push(id);
    }
    const documents = [
      { id: ids[0][0], timestamp: "2026-01-02T00:00:00Z", host: "alpha", kind: "start" },
      { id: ids[0][1], timestamp: "2026-01-02T00:00:01Z", host: "alpha", kind: "finish" },
      { id: ids[0][2], timestamp: "2026-01-02T00:00:02Z", host: "beta", kind: "start" },
      { id: ids[0][3], timestamp: "2026-01-02T00:00:03Z", host: "gamma", kind: "other" },
      { id: ids[1][0], timestamp: "2026-01-02T00:00:04Z", host: "delta", kind: "start" },
      { id: ids[1][1], timestamp: "2026-01-02T00:00:05Z", host: "delta", kind: "finish" },
    ];
    for (const document of documents) {
      const indexed = await request(baseUrl, `/${index}/_doc/${document.id}?refresh=true`, "PUT", {
        "@timestamp": document.timestamp,
        status: "ready",
        host: document.host,
        kind: document.kind,
      });
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    const paged = await request(baseUrl, `/${index}/_eql/search`, "POST", {
      query: 'any where status == "ready"',
      fetch_size: 1,
      fields: ["status"],
      size: 10,
    });
    assert.equal(paged.status, 200, JSON.stringify(paged.body));
    assert.equal(paged.body.hits.total.value, 6);
    assert.deepEqual(paged.body.hits.events.map((event) => event._id), documents.map(({ id }) => id));

    const localNodes = await request(baseUrl, "/_nodes/_local", "GET");
    const localNode = Object.values(localNodes.body.nodes)[0];
    assert.ok(localNode?.name);
    const rerouted = await request(baseUrl, "/_cluster/reroute", "POST", {
      commands: [{ cancel: { index, shard: 1, node: localNode.name, allow_primary: true } }],
    });
    assert.equal(rerouted.status, 200, JSON.stringify(rerouted.body));

    const partialEvent = await request(baseUrl, `/${index}/_eql/search`, "POST", {
      query: 'any where status == "ready"',
      fetch_size: 1,
    });
    assert.equal(partialEvent.status, 200, JSON.stringify(partialEvent.body));
    assert.equal(partialEvent.body.is_partial, true);
    assert.equal(partialEvent.body.hits.total.relation, "gte");
    assert.equal(partialEvent.body.hits.events.length, 4);
    assert.equal(partialEvent.body.shard_failures.length, 1);
    assert.equal(partialEvent.body.shard_failures[0].shard, 1);

    const sequenceQuery = 'sequence by host [any where kind == "start"] [any where kind == "finish"]';
    const partialSequence = await request(baseUrl, `/${index}/_eql/search`, "POST", {
      query: sequenceQuery,
      fetch_size: 1,
    });
    assert.equal(partialSequence.status, 200, JSON.stringify(partialSequence.body));
    assert.equal(partialSequence.body.is_partial, true);
    assert.equal(partialSequence.body.hits.total.value, 0);
    assert.deepEqual(partialSequence.body.hits.sequences, []);

    const allowedPartialSequence = await request(baseUrl, `/${index}/_eql/search`, "POST", {
      query: sequenceQuery,
      fetch_size: 1,
      allow_partial_sequence_results: true,
    });
    assert.equal(allowedPartialSequence.status, 200, JSON.stringify(allowedPartialSequence.body));
    assert.equal(allowedPartialSequence.body.is_partial, true);
    assert.equal(allowedPartialSequence.body.hits.total.value, 1);
    assert.deepEqual(allowedPartialSequence.body.hits.sequences[0].events.map((event) => event._id), [ids[0][0], ids[0][1]]);

    const rejectedPartialSearch = await request(baseUrl, `/${index}/_eql/search`, "POST", {
      query: 'any where status == "ready"',
      allow_partial_search_results: false,
    });
    assert.equal(rejectedPartialSearch.status, 503, JSON.stringify(rejectedPartialSearch.body));
    assert.equal(rejectedPartialSearch.body.error.type, "search_phase_execution_exception");
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("EQL pages through remote shard scrolls in a two-node cluster", async () => {
  const dataPaths = await Promise.all([
    mkdtemp(join(tmpdir(), "elasticsearch-ts-eql-node-one-")),
    mkdtemp(join(tmpdir(), "elasticsearch-ts-eql-node-two-")),
  ]);
  const servers = [];
  const startNode = async (dataPath, discoverySeedHosts = []) => {
    const server = await listenElasticsearchServer({
      dataPath,
      clusterName: "eql-shard-fanout-test",
      host: "127.0.0.1",
      port: 0,
      transportHost: "127.0.0.1",
      transportPort: 0,
      discoverySeedHosts,
      securityEnabled: false,
      httpTls: false,
      transportTls: false,
    });
    servers.push(server);
    return `http://127.0.0.1:${server.address().port}`;
  };
  try {
    const firstUrl = await startNode(dataPaths[0]);
    const localNodes = await request(firstUrl, "/_nodes/_local", "GET");
    const firstNode = Object.values(localNodes.body.nodes)[0];
    assert.ok(firstNode?.transport_address);
    const secondUrl = await startNode(dataPaths[1], [firstNode.transport_address]);

    let clusterJoined = false;
    for (let attempt = 0; attempt < 100; attempt += 1) {
      try {
        const state = await request(firstUrl, "/_cluster/state", "GET");
        const coordination = state.body.metadata?.cluster_coordination;
        if (Object.keys(state.body.nodes ?? {}).length === 2
          && coordination?.last_committed_config?.length === 2
          && coordination?.last_accepted_config?.length === 2
          && state.body.master_node) {
          clusterJoined = true;
          break;
        }
      } catch {}
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    assert.equal(clusterJoined, true, "two-node cluster should form before the search");

    const index = "eql-remote-scrolls";
    const created = await request(firstUrl, `/${index}`, "PUT", {
      settings: { number_of_shards: 2, number_of_replicas: 0 },
      mappings: { properties: {
        "@timestamp": { type: "date" },
        status: { type: "keyword" },
      } },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));

    const routing = await request(firstUrl, `/_cluster/state/routing_table/${index}`, "GET");
    assert.equal(routing.status, 200, JSON.stringify(routing.body));
    const shardRouting = routing.body.routing_table.indices[index].shards;
    const primaryNodes = Object.values(shardRouting).map((copies) => copies.find((copy) => copy.primary)?.node);
    assert.equal(new Set(primaryNodes).size, 2, "the primary shards should be assigned to both nodes");

    const ids = [[], []];
    for (let candidate = 0; ids[0].length < 3 || ids[1].length < 3; candidate += 1) {
      const id = `remote-event-${candidate}`;
      const hash = murmur3Hash(id);
      const shard = ((hash % 2) + 2) % 2;
      if (ids[shard].length < 3) ids[shard].push(id);
    }
    const allIds = [...ids[0], ...ids[1]];
    for (let position = 0; position < allIds.length; position += 1) {
      const indexed = await request(firstUrl, `/${index}/_doc/${allIds[position]}?refresh=true`, "PUT", {
        "@timestamp": new Date(Date.UTC(2026, 0, 2, 0, 0, position)).toISOString(),
        status: "ready",
      });
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    const result = await request(firstUrl, `/${index}/_eql/search`, "POST", {
      query: 'any where status == "ready"',
      fetch_size: 1,
      size: 10,
    });
    assert.equal(result.status, 200, JSON.stringify(result.body));
    assert.equal(result.body.is_partial, false);
    assert.equal(result.body.hits.total.value, 6);
    assert.equal(result.body.hits.events.length, 6);
  } finally {
    await Promise.all(servers.filter((server) => server.listening).map(close));
    await Promise.all(dataPaths.map((dataPath) => rm(dataPath, { recursive: true, force: true })));
  }
});
