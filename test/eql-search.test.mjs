import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";
import { ElasticsearchEngine } from "../dist/core/engine.js";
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

async function bulkRequest(baseUrl, path, body) {
  const response = await fetch(`${baseUrl}${path}`, {
    method: "POST",
    headers: { "content-type": "application/x-ndjson" },
    body,
  });
  return { status: response.status, body: await response.json() };
}

function decodeAsyncExecutionId(id) {
  const bytes = Buffer.from(id, "base64url");
  let offset = 0;
  const readVInt = () => {
    let value = 0;
    let shift = 0;
    while (offset < bytes.length) {
      const byte = bytes[offset++];
      value |= (byte & 0x7f) << shift;
      if ((byte & 0x80) === 0) return value;
      shift += 7;
    }
    throw new Error("truncated async execution ID");
  };
  const readString = () => {
    const length = readVInt();
    const value = bytes.subarray(offset, offset + length).toString("utf8");
    offset += length;
    return value;
  };
  const values = [readString(), readString()];
  assert.equal(offset, bytes.length);
  return values;
}

async function requestWithClusterQuorumRetry(baseUrl, path, method, body) {
  let result;
  for (let attempt = 0; attempt < 100; attempt += 1) {
    result = await request(baseUrl, path, method, body);
    if (result.status !== 503 || result.body.error?.type !== "master_not_discovered_exception") return result;
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  return result;
}

async function waitForEqlCompletion(baseUrl, id) {
  let status;
  for (let attempt = 0; attempt < 100; attempt += 1) {
    status = await request(baseUrl, `/_eql/search/status/${id}`, "GET");
    if (status.status === 200 && status.body.is_running === false) return status;
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  return status;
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

    for (const [id, kind, host] of [
      ["1", "start", "alpha"], ["2", "finish", "alpha"],
      ["3", "start", "beta"], ["4", "finish", "beta"],
    ]) {
      const indexed = await request(baseUrl, `/${index}/_doc/${id}?refresh=true`, "PUT", { host, kind });
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    const sampleQuery = 'sample by host [any where kind == "start"] [any where kind == "finish"]';
    const result = await request(baseUrl, `/${index}/_eql/search`, "POST", {
      query: sampleQuery,
    });
    assert.equal(result.status, 200, JSON.stringify(result.body));
    assert.equal(result.body.is_partial, false);
    assert.equal(result.body.is_running, false);
    assert.equal(result.body.hits.total.value, 2);
    assert.deepEqual(result.body.hits.sequences[0].join_keys, ["alpha"]);
    assert.deepEqual(result.body.hits.sequences[0].events.map((event) => event._id), ["1", "2"]);

    const samplePipe = await request(baseUrl, `/${index}/_eql/search`, "POST", {
      query: `${sampleQuery} | head 1`,
    });
    assert.equal(samplePipe.status, 400, JSON.stringify(samplePipe.body));
    assert.match(samplePipe.body.error.reason, /Samples do not support pipes yet/);

    const sampleBulkLines = [];
    for (let sample = 0; sample < 101; sample += 1) {
      for (const kind of ["start", "finish"]) {
        const id = `gamma-${kind}-${sample}`;
        sampleBulkLines.push(JSON.stringify({ index: { _index: index, _id: id } }));
        sampleBulkLines.push(JSON.stringify({ host: "gamma", kind }));
      }
    }
    const sampleBulk = await bulkRequest(baseUrl, `/${index}/_bulk?refresh=true`, `${sampleBulkLines.join("\n")}\n`);
    assert.equal(sampleBulk.status, 200, JSON.stringify(sampleBulk.body));
    assert.equal(sampleBulk.body.errors, false);
    const expandedSamples = await request(baseUrl, `/${index}/_eql/search`, "POST", {
      query: 'sample by host [any where host == "gamma" and kind == "start"] [any where host == "gamma" and kind == "finish"]',
      max_samples_per_key: 101,
      size: 101,
    });
    assert.equal(expandedSamples.status, 200, JSON.stringify(expandedSamples.body));
    assert.equal(expandedSamples.body.hits.total.value, 101);
    assert.equal(expandedSamples.body.hits.sequences.length, 101);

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

test("EQL rejects pipes that Elasticsearch 9.6 has not implemented", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-eql-unsupported-pipes-"));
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
    const baseUrl = `http://127.0.0.1:${server.address().port}`;
    for (const pipe of ["filter true", "sort host", "unique host", "unique_count host", "count"]) {
      const name = pipe.split(/\s+/, 1)[0];
      const result = await request(baseUrl, "/missing-index/_eql/search", "POST", {
        query: `any where true | ${pipe}`,
      });
      assert.equal(result.status, 400, JSON.stringify(result.body));
      assert.match(result.body.error.reason, new RegExp(`Pipe \\[${name}\\] is not supported`));
    }

    const sequencePipe = await request(baseUrl, "/missing-index/_eql/search", "POST", {
      query: 'sequence [any where true] [any where true] | filter events[1].host == "alpha"',
    });
    assert.equal(sequencePipe.status, 400, JSON.stringify(sequencePipe.body));
    assert.match(sequencePipe.body.error.reason, /Pipe \[filter\] is not supported/);

    const samplePipe = await request(baseUrl, "/missing-index/_eql/search", "POST", {
      query: "sample by host [any where true] [any where true] | head 1",
    });
    assert.equal(samplePipe.status, 400, JSON.stringify(samplePipe.body));
    assert.match(samplePipe.body.error.reason, /Samples do not support pipes yet/);

    const unknownPipe = await request(baseUrl, "/missing-index/_eql/search", "POST", {
      query: "any where true | unknown true",
    });
    assert.equal(unknownPipe.status, 400, JSON.stringify(unknownPipe.body));
    assert.match(unknownPipe.body.error.reason, /Unrecognized pipe \[unknown\]/);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("EQL head and tail pipes select event and sequence results", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-eql-head-tail-pipes-"));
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
    const baseUrl = `http://127.0.0.1:${server.address().port}`;
    const index = "eql-head-tail-pipes";
    const created = await request(baseUrl, `/${index}`, "PUT", {
      mappings: { properties: {
        "@timestamp": { type: "date" },
        host: { type: "keyword" },
        kind: { type: "keyword" },
      } },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));

    const documents = [
      ["alpha-start", "2026-01-02T00:00:00Z", "alpha", "start"],
      ["alpha-finish-1", "2026-01-02T00:00:01Z", "alpha", "finish"],
      ["alpha-finish-2", "2026-01-02T00:00:02Z", "alpha", "finish"],
      ["beta-start", "2026-01-02T00:00:03Z", "beta", "start"],
      ["beta-finish", "2026-01-02T00:00:04Z", "beta", "finish"],
    ];
    for (const [id, timestamp, host, kind] of documents) {
      const indexed = await request(baseUrl, `/${index}/_doc/${id}?refresh=true`, "PUT", {
        "@timestamp": timestamp,
        host,
        kind,
      });
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    for (const [position, expected] of [["head", "alpha-finish-1"], ["tail", "beta-finish"]]) {
      const result = await request(baseUrl, `/${index}/_eql/search`, "POST", {
        query: `any where kind == "finish" | ${position} 1`,
      });
      assert.equal(result.status, 200, JSON.stringify(result.body));
      assert.deepEqual(result.body.hits.events.map((event) => event._id), [expected]);
    }

    for (const [position, expected] of [
      ["head", ["alpha-start", "alpha-finish-1"]],
      ["tail", ["beta-start", "beta-finish"]],
    ]) {
      const result = await request(baseUrl, `/${index}/_eql/search`, "POST", {
        query: `sequence by host [any where kind == "start"] [any where kind == "finish"] | ${position} 1`,
      });
      assert.equal(result.status, 200, JSON.stringify(result.body));
      assert.deepEqual(result.body.hits.sequences[0].events.map((event) => event._id), expected);
    }
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("EQL substring uses exclusive end positions and negative offsets", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-eql-substring-"));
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
    const baseUrl = `http://127.0.0.1:${server.address().port}`;
    const index = "eql-substring-semantics";
    const created = await request(baseUrl, `/${index}`, "PUT", {
      mappings: { properties: {
        "@timestamp": { type: "date" },
        path: { type: "keyword" },
      } },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));
    for (const [id, path] of [["1", "cmd.exe"], ["2", "explorer.dll"]]) {
      const indexed = await request(baseUrl, `/${index}/_doc/${id}?refresh=true`, "PUT", {
        "@timestamp": `2026-01-02T00:00:0${id}Z`, path,
      });
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    const query = (condition) => request(baseUrl, `/${index}/_eql/search`, "POST", { query: `any where ${condition}` });
    const exclusiveEnd = await query('substring(path, 0, 3) == "cmd"');
    assert.equal(exclusiveEnd.status, 200, JSON.stringify(exclusiveEnd.body));
    assert.deepEqual(exclusiveEnd.body.hits.events.map((event) => event._id), ["1"]);

    const negativeOffsets = await query('substring(path, -4, -1) == ".ex"');
    assert.equal(negativeOffsets.status, 200, JSON.stringify(negativeOffsets.body));
    assert.deepEqual(negativeOffsets.body.hits.events.map((event) => event._id), ["1"]);

    const fractionalOffsets = await query('substring(path, 2.9, 5.9) == "d.e"');
    assert.equal(fractionalOffsets.status, 200, JSON.stringify(fractionalOffsets.body));
    assert.deepEqual(fractionalOffsets.body.hits.events.map((event) => event._id), ["1"]);

    const outOfRange = await query('substring(path, 30) == ""');
    assert.equal(outOfRange.status, 200, JSON.stringify(outOfRange.body));
    assert.deepEqual(outOfRange.body.hits.events.map((event) => event._id), ["1", "2"]);

    const nullStart = await query('substring("sample", null) == "sample"');
    assert.equal(nullStart.status, 200, JSON.stringify(nullStart.body));
    assert.deepEqual(nullStart.body.hits.events.map((event) => event._id), ["1", "2"]);

    const invalidPosition = await query('substring(path, "2") == "d.exe"');
    assert.equal(invalidPosition.status, 400, JSON.stringify(invalidPosition.body));
    assert.match(invalidPosition.body.error.reason, /start position must be a number/);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("EQL applies wildcard and unavailable-index request options", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-eql-index-options-"));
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
    const baseUrl = `http://127.0.0.1:${server.address().port}`;
    for (const [name, hidden] of [["eql-options-visible", false], ["eql-options-hidden", true], ["eql-options-closed", false]]) {
      const created = await request(baseUrl, `/${name}`, "PUT", {
        settings: { number_of_shards: 1, number_of_replicas: 0, ...(hidden ? { "index.hidden": true } : {}) },
        mappings: { properties: {
          "@timestamp": { type: "date" },
          status: { type: "keyword" },
        } },
      });
      assert.equal(created.status, 200, JSON.stringify(created.body));
      const indexed = await request(baseUrl, `/${name}/_doc/one`, "PUT", {
        "@timestamp": "2026-01-02T00:00:00Z",
        status: "ready",
      });
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }
    const closed = await request(baseUrl, "/eql-options-closed/_close", "POST");
    assert.equal(closed.status, 200, JSON.stringify(closed.body));

    const path = "/eql-options-*/_eql/search";
    const defaultResult = await request(baseUrl, path, "POST", { query: 'any where status == "ready"' });
    assert.equal(defaultResult.status, 200, JSON.stringify(defaultResult.body));
    assert.deepEqual(defaultResult.body.hits.events.map(({ _index }) => _index), ["eql-options-visible"]);

    const invalidFetchSize = await request(baseUrl, path, "POST", {
      query: 'any where status == "ready"',
      fetch_size: 1,
    });
    assert.equal(invalidFetchSize.status, 400, JSON.stringify(invalidFetchSize.body));
    assert.match(invalidFetchSize.body.error.reason, /fetch_size.*between 2 and 2147483647/);

    for (const options of [
      { size: 10_001 },
      { max_samples_per_key: 101 },
    ]) {
      const accepted = await request(baseUrl, path, "POST", {
        query: 'any where status == "ready"',
        ...options,
      });
      assert.equal(accepted.status, 200, JSON.stringify(accepted.body));
    }

    const oversizedFetchSize = await request(baseUrl, path, "POST", {
      query: 'any where status == "ready"',
      fetch_size: 10_001,
    });
    assert.equal(oversizedFetchSize.status, 400, JSON.stringify(oversizedFetchSize.body));
    assert.match(oversizedFetchSize.body.error.reason, /result window.*10000/);

    for (const options of [
      { size: "1" },
      { size: null },
      { fetch_size: "2" },
      { max_samples_per_key: "1" },
      { size: 2_147_483_648 },
    ]) {
      const rejected = await request(baseUrl, path, "POST", {
        query: 'any where status == "ready"',
        ...options,
      });
      assert.equal(rejected.status, 400, JSON.stringify(rejected.body));
    }

    const expanded = await request(baseUrl, `${path}?expand_wildcards=open%2Chidden`, "POST", {
      query: 'any where status == "ready"',
    });
    assert.equal(expanded.status, 200, JSON.stringify(expanded.body));
    assert.deepEqual(expanded.body.hits.events.map(({ _index }) => _index).sort(), ["eql-options-hidden", "eql-options-visible"]);

    const closedWildcard = await request(baseUrl, `${path}?expand_wildcards=all`, "POST", {
      query: 'any where status == "ready"',
    });
    assert.equal(closedWildcard.status, 400, JSON.stringify(closedWildcard.body));
    assert.equal(closedWildcard.body.error.type, "index_closed_exception");

    const ignoredMissing = await request(baseUrl, "/eql-options-missing/_eql/search", "POST", {
      query: 'any where status == "ready"',
    });
    assert.equal(ignoredMissing.status, 200, JSON.stringify(ignoredMissing.body));
    assert.deepEqual(ignoredMissing.body.hits.events, []);

    const strictMissing = await request(baseUrl, "/eql-options-missing/_eql/search?ignore_unavailable=false", "POST", {
      query: 'any where status == "ready"',
    });
    assert.equal(strictMissing.status, 404, JSON.stringify(strictMissing.body));

    const missingWildcard = await request(baseUrl, "/eql-absent-*/_eql/search?allow_no_indices=false", "POST", {
      query: 'any where status == "ready"',
    });
    assert.equal(missingWildcard.status, 404, JSON.stringify(missingWildcard.body));

    const shortKeepAlive = await request(baseUrl, "/eql-options-visible/_eql/search", "POST", {
      query: 'any where status == "ready"',
      keep_alive: "59s",
    });
    assert.equal(shortKeepAlive.status, 400, JSON.stringify(shortKeepAlive.body));
    assert.equal(shortKeepAlive.body.error.type, "action_request_validation_exception");
    assert.equal(shortKeepAlive.body.error.reason,
      "Validation Failed: 1: [keep_alive] must be greater than 1 minute, got:59s;");

    const minimumKeepAlive = await request(baseUrl, "/eql-options-visible/_eql/search", "POST", {
      query: 'any where status == "ready"',
      keep_alive: "1m",
    });
    assert.equal(minimumKeepAlive.status, 200, JSON.stringify(minimumKeepAlive.body));
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("EQL treats missing and until events as exclusive sequence boundaries", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-eql-sequence-boundaries-"));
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
    const baseUrl = `http://127.0.0.1:${server.address().port}`;
    const index = "eql-sequence-boundaries";
    const created = await request(baseUrl, `/${index}`, "PUT", {
      mappings: { properties: {
        "@timestamp": { type: "date" },
        user: { type: "keyword" },
        kind: { type: "keyword" },
      } },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));

    const documents = [
      { id: "signal-before", timestamp: "2026-01-02T00:00:00Z", kind: "signal" },
      { id: "signal-after", timestamp: "2026-01-02T00:00:02Z", kind: "signal" },
      { id: "sequence-start", timestamp: "2026-01-02T00:00:03Z", kind: "start" },
      { id: "sequence-end", timestamp: "2026-01-02T00:00:04Z", kind: "finish" },
    ];
    for (const document of documents) {
      const indexed = await request(baseUrl, `/${index}/_doc/${document.id}?refresh=true`, "PUT", {
        "@timestamp": document.timestamp,
        user: "alpha",
        kind: document.kind,
      });
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    const missingEvent = await request(baseUrl, `/${index}/_eql/search`, "POST", {
      query: 'sequence by user with maxspan=10s [any where kind == "signal"] ![any where kind == "signal"] [any where kind == "signal"]',
    });
    assert.equal(missingEvent.status, 200, JSON.stringify(missingEvent.body));
    assert.equal(missingEvent.body.hits.total.value, 1);
    assert.deepEqual(missingEvent.body.hits.sequences[0].events.map((event) => event.missing ? "missing" : event._id), [
      "signal-before",
      "missing",
      "signal-after",
    ]);

    const untilEvent = await request(baseUrl, `/${index}/_eql/search`, "POST", {
      query: 'sequence by user [any where kind == "start"] [any where kind == "finish"] until [any where kind == "finish"]',
    });
    assert.equal(untilEvent.status, 200, JSON.stringify(untilEvent.body));
    assert.equal(untilEvent.body.hits.total.value, 1);
    assert.deepEqual(untilEvent.body.hits.sequences[0].events.map((event) => event._id), [
      "sequence-start",
      "sequence-end",
    ]);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("EQL sorts missing tiebreaker values after populated values", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-eql-tiebreaker-"));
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
    const index = "eql-tiebreaker-order";
    const created = await request(baseUrl, `/${index}`, "PUT", {
      mappings: { properties: {
        "@timestamp": { type: "date" },
        event: { properties: { sequence: { type: "long" } } },
        sort_value: { type: "keyword" },
        status: { type: "keyword" },
      } },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));

    const timestamp = "2026-01-02T00:00:00Z";
    const documents = [
      { id: "a-missing", source: { "@timestamp": timestamp, sort_value: "b", status: "ready" } },
      { id: "b-two", source: { "@timestamp": timestamp, event: { sequence: 2 }, sort_value: "A", status: "ready" } },
      { id: "c-one", source: { "@timestamp": timestamp, event: { sequence: 1 }, sort_value: "B", status: "ready" } },
      { id: "d-null", source: { "@timestamp": timestamp, event: { sequence: null }, sort_value: "a", status: "ready" } },
    ];
    for (const document of documents) {
      const indexed = await request(baseUrl, `/${index}/_doc/${document.id}?refresh=true`, "PUT", document.source);
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    const result = await request(baseUrl, `/${index}/_eql/search`, "POST", {
      query: 'any where status == "ready"',
      tiebreaker_field: "event.sequence",
    });
    assert.equal(result.status, 200, JSON.stringify(result.body));
    assert.deepEqual(result.body.hits.events.map((event) => event._id), ["c-one", "b-two", "a-missing", "d-null"]);

    const stringTiebreaker = await request(baseUrl, `/${index}/_eql/search`, "POST", {
      query: 'any where status == "ready"',
      tiebreaker_field: "sort_value",
      case_sensitive: false,
    });
    assert.equal(stringTiebreaker.status, 200, JSON.stringify(stringTiebreaker.body));
    assert.deepEqual(stringTiebreaker.body.hits.events.map((event) => event._id), ["b-two", "c-one", "d-null", "a-missing"]);

    const validHexNumber = await request(baseUrl, `/${index}/_eql/search`, "POST", {
      query: 'any where number("0x2a") == 42',
    });
    assert.equal(validHexNumber.status, 200, JSON.stringify(validHexNumber.body));
    assert.equal(validHexNumber.body.hits.total.value, documents.length);

    const invalidNumber = await request(baseUrl, `/${index}/_eql/search`, "POST", {
      query: 'any where number("42suffix") == 42',
    });
    assert.equal(invalidNumber.status, 200, JSON.stringify(invalidNumber.body));
    assert.equal(invalidNumber.body.hits.total.value, 0);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("EQL preserves date_nanos order and maxspan precision", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-eql-date-nanos-"));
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
    const index = "eql-date-nanos-order";
    const created = await request(baseUrl, `/${index}`, "PUT", {
      mappings: { properties: {
        "@timestamp": { type: "date_nanos" },
        host: { type: "keyword" },
        kind: { type: "keyword" },
        status: { type: "keyword" },
      } },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));

    const documents = [
      { id: "a-late", source: { "@timestamp": "2026-01-02T00:00:00.123456789Z", status: "ready" } },
      { id: "z-early", source: { "@timestamp": "2026-01-02T00:00:00.123456123Z", status: "ready" } },
      { id: "alpha-start", source: { "@timestamp": "2026-01-02T00:00:01.000000000Z", host: "alpha", kind: "start" } },
      { id: "alpha-finish", source: { "@timestamp": "2026-01-02T00:00:01.001000000Z", host: "alpha", kind: "finish" } },
      { id: "beta-start", source: { "@timestamp": "2026-01-02T00:00:02.000000000Z", host: "beta", kind: "start" } },
      { id: "beta-finish", source: { "@timestamp": "2026-01-02T00:00:02.001000001Z", host: "beta", kind: "finish" } },
      { id: "micro-start", source: { "@timestamp": "2026-01-02T00:00:03.000000000Z", host: "micro", kind: "micro-start" } },
      { id: "micro-finish", source: { "@timestamp": "2026-01-02T00:00:03.000001000Z", host: "micro", kind: "micro-finish" } },
      { id: "nano-start", source: { "@timestamp": "2026-01-02T00:00:04.000000000Z", host: "nano", kind: "nano-start" } },
      { id: "nano-finish", source: { "@timestamp": "2026-01-02T00:00:04.000000001Z", host: "nano", kind: "nano-finish" } },
    ];
    for (const document of documents) {
      const indexed = await request(baseUrl, `/${index}/_doc/${document.id}?refresh=true`, "PUT", document.source);
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    const events = await request(baseUrl, `/${index}/_eql/search`, "POST", {
      query: 'any where status == "ready"',
    });
    assert.equal(events.status, 200, JSON.stringify(events.body));
    assert.deepEqual(events.body.hits.events.map((event) => event._id), ["z-early", "a-late"]);

    const sequence = await request(baseUrl, `/${index}/_eql/search`, "POST", {
      query: 'sequence by host with maxspan=1ms [any where kind == "start"] [any where kind == "finish"]',
    });
    assert.equal(sequence.status, 200, JSON.stringify(sequence.body));
    assert.equal(sequence.body.hits.total.value, 1, JSON.stringify(sequence.body));
    assert.deepEqual(sequence.body.hits.sequences[0].events.map((event) => event._id), ["alpha-start", "alpha-finish"]);

    const microsecondSequence = await request(baseUrl, `/${index}/_eql/search`, "POST", {
      query: 'sequence by host with maxspan=1micros [any where kind == "micro-start"] [any where kind == "micro-finish"]',
    });
    assert.equal(microsecondSequence.status, 200, JSON.stringify(microsecondSequence.body));
    assert.deepEqual(microsecondSequence.body.hits.sequences[0].events.map((event) => event._id), ["micro-start", "micro-finish"]);

    const nanosecondSequence = await request(baseUrl, `/${index}/_eql/search`, "POST", {
      query: 'sequence by host with maxspan=1nanos [any where kind == "nano-start"] [any where kind == "nano-finish"]',
    });
    assert.equal(nanosecondSequence.status, 200, JSON.stringify(nanosecondSequence.body));
    assert.deepEqual(nanosecondSequence.body.hits.sequences[0].events.map((event) => event._id), ["nano-start", "nano-finish"]);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("EQL rejects invalid timestamp and tiebreaker field values", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-eql-invalid-sort-values-"));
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
    const baseUrl = `http://127.0.0.1:${server.address().port}`;
    const createIndex = async (name, mappings) => {
      const created = await request(baseUrl, `/${name}`, "PUT", { mappings: { properties: mappings } });
      assert.equal(created.status, 200, JSON.stringify(created.body));
    };
    const indexDocument = async (index, id, source) => {
      const indexed = await request(baseUrl, `/${index}/_doc/${id}?refresh=true`, "PUT", source);
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    };

    await createIndex("eql-multivalued-timestamp", {
      "@timestamp": { type: "date" },
      status: { type: "keyword" },
    });
    await indexDocument("eql-multivalued-timestamp", "1", {
      "@timestamp": ["2026-01-02T00:00:00Z", "2026-01-02T00:00:01Z"],
      status: "ready",
    });
    const multivaluedTimestamp = await request(baseUrl, "/eql-multivalued-timestamp/_eql/search", "POST", {
      query: 'any where status == "ready"',
    });
    assert.equal(multivaluedTimestamp.status, 400, JSON.stringify(multivaluedTimestamp.body));
    assert.equal(multivaluedTimestamp.body.error.type, "invalid_argument_exception");
    assert.equal(multivaluedTimestamp.body.error.reason,
      "Expected timestamp field [@timestamp] to be mapped as [date] or [date_nanos] and to hold a single value but got [[2026-01-02T00:00:00Z, 2026-01-02T00:00:01Z]]");

    await createIndex("eql-multivalued-tiebreaker", {
      "@timestamp": { type: "date" },
      sort_value: { type: "long" },
      status: { type: "keyword" },
    });
    await indexDocument("eql-multivalued-tiebreaker", "1", {
      "@timestamp": "2026-01-02T00:00:00Z",
      sort_value: [1, 2],
      status: "ready",
    });
    const multivaluedTiebreaker = await request(baseUrl, "/eql-multivalued-tiebreaker/_eql/search", "POST", {
      query: 'any where status == "ready"',
      tiebreaker_field: "sort_value",
    });
    assert.equal(multivaluedTiebreaker.status, 400, JSON.stringify(multivaluedTiebreaker.body));
    assert.equal(multivaluedTiebreaker.body.error.type, "invalid_argument_exception");
    assert.equal(multivaluedTiebreaker.body.error.reason,
      "Expected tiebreaker field [sort_value] to hold a single comparable value but got [[1, 2]]");

    await createIndex("eql-invalid-timestamp-mapping", {
      "@timestamp": { type: "keyword" },
      status: { type: "keyword" },
    });
    await indexDocument("eql-invalid-timestamp-mapping", "1", {
      "@timestamp": "2026-01-02T00:00:00Z",
      status: "ready",
    });
    const invalidTimestampMapping = await request(baseUrl, "/eql-invalid-timestamp-mapping/_eql/search", "POST", {
      query: 'any where status == "ready"',
    });
    assert.equal(invalidTimestampMapping.status, 400, JSON.stringify(invalidTimestampMapping.body));
    assert.equal(invalidTimestampMapping.body.error.type, "invalid_argument_exception");
    assert.equal(invalidTimestampMapping.body.error.reason,
      "Expected timestamp field [@timestamp] to be mapped as [date] or [date_nanos] and to hold a single value but got [2026-01-02T00:00:00Z]");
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
        user: { type: "keyword" },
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
    assert.equal(missingField.body.error.type, "verification_exception");
    assert.equal(missingField.body.error.reason, "Found 1 problem\nline 1:11: Unknown column [absent_field]");

    const suggestedField = await search('any where statuss == "ready"');
    assert.equal(suggestedField.status, 400, JSON.stringify(suggestedField.body));
    assert.equal(suggestedField.body.error.type, "verification_exception");
    assert.equal(suggestedField.body.error.reason, "Found 1 problem\nline 1:11: Unknown column [statuss], did you mean [status]?");

    const suggestedSequenceField = await search(
      'sequence with maxspan=10d [network where used == "ADMIN"] [network where id == 123]',
    );
    assert.equal(suggestedSequenceField.status, 400, JSON.stringify(suggestedSequenceField.body));
    assert.equal(suggestedSequenceField.body.error.type, "verification_exception");
    assert.equal(suggestedSequenceField.body.error.reason,
      "Found 1 problem\nline 1:42: Unknown column [used], did you mean [user]?");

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
      fetch_size: 2,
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
      fetch_size: 2,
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
      fetch_size: 2,
    });
    assert.equal(partialSequence.status, 200, JSON.stringify(partialSequence.body));
    assert.equal(partialSequence.body.is_partial, true);
    assert.equal(partialSequence.body.hits.total.value, 0);
    assert.deepEqual(partialSequence.body.hits.sequences, []);

    const allowedPartialSequence = await request(baseUrl, `/${index}/_eql/search`, "POST", {
      query: sequenceQuery,
      fetch_size: 2,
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

test("EQL async results survive a server restart", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-eql-async-restart-"));
  let server;
  try {
    const startServer = () => listenElasticsearchServer({
      dataPath,
      host: "127.0.0.1",
      port: 0,
      transportHost: "127.0.0.1",
      transportPort: 0,
      securityEnabled: false,
      httpTls: false,
      transportTls: false,
    });
    server = await startServer();
    const baseUrl = `http://127.0.0.1:${server.address().port}`;
    const malformedId = await request(baseUrl, "/_eql/search/not-an-async-id", "GET");
    assert.equal(malformedId.status, 400, JSON.stringify(malformedId.body));
    assert.equal(malformedId.body.error.type, "illegal_argument_exception");
    const index = "eql-async-restart";
    const created = await request(baseUrl, `/${index}`, "PUT", {
      mappings: { properties: {
        "@timestamp": { type: "date" },
        status: { type: "keyword" },
      } },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));
    const indexed = await request(baseUrl, `/${index}/_doc/one?refresh=true`, "PUT", {
      "@timestamp": "2026-01-02T00:00:00Z",
      status: "ready",
    });
    assert.equal(indexed.status, 201, JSON.stringify(indexed.body));

    const submitted = await request(baseUrl, `/${index}/_eql/search`, "POST", {
      query: 'any where status == "ready"',
      wait_for_completion_timeout: "0ms",
      keep_on_completion: true,
    });
    assert.equal(submitted.status, 200, JSON.stringify(submitted.body));
    assert.equal(typeof submitted.body.id, "string");
    const completed = await waitForEqlCompletion(baseUrl, submitted.body.id);
    assert.equal(completed.status, 200, JSON.stringify(completed.body));
    assert.equal(completed.body.is_running, false);

    await close(server);
    server = await startServer();
    const restartedUrl = `http://127.0.0.1:${server.address().port}`;
    const restored = await request(restartedUrl, `/_eql/search/${submitted.body.id}`, "GET");
    assert.equal(restored.status, 200, JSON.stringify(restored.body));
    assert.equal(restored.body.hits.total.value, 1, JSON.stringify(restored.body));
    assert.deepEqual(restored.body.hits.events.map((event) => event._id), ["one"]);
    const restoredStatus = await request(restartedUrl, `/_eql/search/status/${submitted.body.id}`, "GET");
    assert.equal(restoredStatus.status, 200, JSON.stringify(restoredStatus.body));
    assert.equal(restoredStatus.body.is_running, false);
  } finally {
    if (server?.listening) await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("EQL pages through remote shard scrolls in a two-node cluster", async (t) => {
  const { promise: holdShard, resolve: releaseShard } = Promise.withResolvers();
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
    const activeIndex = "eql-active-task-routing";
    const activeCreated = await request(firstUrl, `/${activeIndex}`, "PUT", {
      settings: { number_of_shards: 2, number_of_replicas: 0 },
      mappings: { properties: {
        "@timestamp": { type: "date" },
        status: { type: "keyword" },
      } },
    });
    assert.equal(activeCreated.status, 200, JSON.stringify(activeCreated.body));
    const activeDocuments = 24;
    const activeBulkBody = Array.from({ length: activeDocuments }, (_, position) => [
      JSON.stringify({ index: { _id: `active-${position}` } }),
      JSON.stringify({
        "@timestamp": new Date(Date.UTC(2026, 0, 2, 0, 0, position)).toISOString(),
        status: "ready",
      }),
    ].join("\n")).join("\n") + "\n";
    let activeBulk;
    for (let attempt = 0; attempt < 20; attempt += 1) {
      activeBulk = await bulkRequest(firstUrl, `/${activeIndex}/_bulk?refresh=true`, activeBulkBody);
      if (activeBulk.status === 200 && activeBulk.body.errors === false) break;
      const retryable = activeBulk.body.items?.some((item) => {
        const error = item.index?.error;
        return error?.type === "shard_recovery_exception" || error?.type === "unavailable_shards_exception";
      });
      if (!retryable) break;
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
    assert.equal(activeBulk.status, 200, JSON.stringify(activeBulk.body));
    assert.equal(activeBulk.body.errors, false, JSON.stringify(activeBulk.body.items?.find((item) => item.index?.error)));

    const localNodes = await request(firstUrl, "/_nodes/_local", "GET");
    const firstNode = Object.values(localNodes.body.nodes)[0];
    const firstNodeId = Object.keys(localNodes.body.nodes)[0];
    assert.ok(firstNode?.transport_address);
    assert.equal(typeof firstNodeId, "string");
    const secondUrl = await startNode(dataPaths[1], [firstNode.transport_address]);

    let clusterJoined = false;
    let stableClusterSamples = 0;
    for (let attempt = 0; attempt < 100; attempt += 1) {
      try {
        const [state, health, secondState, secondHealth] = await Promise.all([
          request(firstUrl, "/_cluster/state", "GET"),
          request(firstUrl, "/_cluster/health", "GET"),
          request(secondUrl, "/_cluster/state", "GET"),
          request(secondUrl, "/_cluster/health", "GET"),
        ]);
        const coordination = state.body.metadata?.cluster_coordination;
        const secondCoordination = secondState.body.metadata?.cluster_coordination;
        const isStable = Object.keys(state.body.nodes ?? {}).length === 2
          && Object.keys(secondState.body.nodes ?? {}).length === 2
          && coordination?.last_committed_config?.length === 2
          && coordination?.last_accepted_config?.length === 2
          && secondCoordination?.last_committed_config?.length === 2
          && secondCoordination?.last_accepted_config?.length === 2
          && state.body.master_node
          && state.body.master_node === secondState.body.master_node
          && health.body.status === "green"
          && secondHealth.body.status === "green";
        stableClusterSamples = isStable ? stableClusterSamples + 1 : 0;
        if (stableClusterSamples >= 10) {
          clusterJoined = true;
          break;
        }
      } catch {
        stableClusterSamples = 0;
      }
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    assert.equal(clusterJoined, true, "two-node cluster should stabilize before writes");

    const index = "eql-remote-scrolls";
    const created = await requestWithClusterQuorumRetry(firstUrl, `/${index}`, "PUT", {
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
      const indexed = await requestWithClusterQuorumRetry(firstUrl, `/${index}/_doc/${allIds[position]}?refresh=true`, "PUT", {
        "@timestamp": new Date(Date.UTC(2026, 0, 2, 0, 0, position)).toISOString(),
        status: "ready",
      });
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    const result = await request(firstUrl, `/${index}/_eql/search`, "POST", {
      query: 'any where status == "ready"',
      fetch_size: 2,
      size: 10,
    });
    assert.equal(result.status, 200, JSON.stringify(result.body));
    assert.equal(result.body.is_partial, false);
    assert.equal(result.body.hits.total.value, 6);
    assert.equal(result.body.hits.events.length, 6);

    const asyncResult = await request(firstUrl, `/${index}/_eql/search`, "POST", {
      query: 'any where status == "ready"',
      fetch_size: 2,
      wait_for_completion_timeout: "0ms",
    });
    assert.equal(asyncResult.status, 200, JSON.stringify(asyncResult.body));
    assert.equal(typeof asyncResult.body.id, "string");
    const [asyncDocumentId, asyncTaskId] = decodeAsyncExecutionId(asyncResult.body.id);
    assert.match(asyncDocumentId, /^[0-9a-f-]{36}$/u);
    assert.equal(asyncTaskId.slice(0, asyncTaskId.lastIndexOf(":")), firstNodeId);
    assert.match(asyncTaskId.slice(asyncTaskId.lastIndexOf(":") + 1), /^\d+$/u);
    const asyncPath = `/_eql/search/${asyncResult.body.id}`;
    const deleted = await request(firstUrl, asyncPath, "DELETE");
    assert.deepEqual(deleted.body, { acknowledged: true });
    const missing = await request(firstUrl, asyncPath, "GET");
    assert.equal(missing.status, 404, JSON.stringify(missing.body));

    // Hold only this search open while the other node polls and cancels it.
    const searchShard = ElasticsearchEngine.prototype.searchShard;
    t.mock.method(ElasticsearchEngine.prototype, "searchShard", async function (name, ...args) {
      if (name === activeIndex) await holdShard;
      return searchShard.call(this, name, ...args);
    });
    const activeSearch = await request(firstUrl, `/${activeIndex}/_eql/search`, "POST", {
      query: 'any where status == "ready"',
      fetch_size: 10,
      size: 1,
      result_position: "tail",
      wait_for_completion_timeout: "0ms",
    });
    assert.equal(activeSearch.status, 200, JSON.stringify(activeSearch.body));
    const activePath = `/_eql/search/${activeSearch.body.id}`;
    const activeTasks = await request(firstUrl, "/_tasks?actions=indices:data/read/eql&group_by=none", "GET");
    assert.equal(activeTasks.status, 200, JSON.stringify(activeTasks.body));
    const activeTask = activeTasks.body.tasks.find((task) => task.action === "indices:data/read/eql");
    assert.ok(activeTask, JSON.stringify(activeTasks.body));
    assert.equal(activeTask.node, firstNodeId);
    const inspectedTask = await request(firstUrl, `/_tasks/${activeTask.node}:${activeTask.id}`, "GET");
    assert.equal(inspectedTask.status, 200, JSON.stringify(inspectedTask.body));
    assert.equal(inspectedTask.body.task.action, "indices:data/read/eql");
    const activeStatus = await request(secondUrl, `/_eql/search/status/${activeSearch.body.id}`, "GET");
    assert.equal(activeStatus.status, 200, JSON.stringify(activeStatus.body));
    assert.equal(activeStatus.body.is_running, true, JSON.stringify(activeStatus.body));
    const activePoll = await request(secondUrl, `${activePath}?wait_for_completion_timeout=0ms`, "GET");
    assert.equal(activePoll.status, 200, JSON.stringify(activePoll.body));
    assert.equal(activePoll.body.is_running, true, JSON.stringify(activePoll.body));
    const activeDelete = await request(secondUrl, activePath, "DELETE");
    assert.deepEqual(activeDelete.body, { acknowledged: true });
    releaseShard();
    const activeMissing = await request(firstUrl, activePath, "GET");
    assert.equal(activeMissing.status, 404, JSON.stringify(activeMissing.body));

    const retained = await request(firstUrl, `/${index}/_eql/search`, "POST", {
      query: 'any where status == "ready"',
      fetch_size: 2,
      wait_for_completion_timeout: "0ms",
    });
    assert.equal(retained.status, 200, JSON.stringify(retained.body));
    const retainedId = retained.body.id;
    const retainedPath = `/_eql/search/${retainedId}`;
    const remoteActiveStatus = await request(secondUrl, `/_eql/search/status/${retainedId}`, "GET");
    assert.equal(remoteActiveStatus.status, 200, JSON.stringify(remoteActiveStatus.body));
    const remoteActivePoll = await request(secondUrl, `${retainedPath}?wait_for_completion_timeout=0ms`, "GET");
    assert.equal(remoteActivePoll.status, 200, JSON.stringify(remoteActivePoll.body));
    assert.equal(remoteActivePoll.body.id, retainedId);
    const completed = await waitForEqlCompletion(firstUrl, retainedId);
    assert.equal(completed.status, 200, JSON.stringify(completed.body));
    assert.equal(completed.body.is_running, false);

    let remoteResult;
    for (let attempt = 0; attempt < 100; attempt += 1) {
      remoteResult = await request(secondUrl, retainedPath, "GET");
      if (remoteResult.status === 200) break;
      await new Promise((resolve) => setTimeout(resolve, 25));
    }
    assert.equal(remoteResult.status, 200, JSON.stringify(remoteResult.body));
    assert.equal(remoteResult.body.hits.total.value, 6);
    const remoteStatus = await request(secondUrl, `/_eql/search/status/${retainedId}`, "GET");
    assert.equal(remoteStatus.status, 200, JSON.stringify(remoteStatus.body));
    assert.equal(remoteStatus.body.is_running, false);

    const remoteDelete = await request(secondUrl, retainedPath, "DELETE");
    assert.deepEqual(remoteDelete.body, { acknowledged: true });
    const deletedStatus = await request(firstUrl, `/_eql/search/status/${retainedId}`, "GET");
    assert.equal(deletedStatus.status, 404, JSON.stringify(deletedStatus.body));
  } finally {
    releaseShard();
    await Promise.all(servers.filter((server) => server.listening).map(close));
    await Promise.all(dataPaths.map((dataPath) => rm(dataPath, { recursive: true, force: true })));
  }
});
