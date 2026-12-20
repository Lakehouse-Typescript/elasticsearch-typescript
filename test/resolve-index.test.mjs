import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";
import {
  decodeResolveIndexResponse,
  decodeResolveIndexRequestPayload,
  encodeResolveIndexRequestPayload,
  encodeResolveIndexResponsePayload,
} from "../dist/core/resolve-index-transport.js";

test("Resolve Index request payload uses the Elasticsearch 9.6 wire layout", () => {
  const expected = Buffer.from("0103666f6f02020701000000", "hex");
  const encoded = encodeResolveIndexRequestPayload(["foo"], {}, 9_610_006);
  assert.deepEqual(encoded, expected);
  assert.deepEqual(decodeResolveIndexRequestPayload(expected, 9_610_006), {
    names: ["foo"],
    options: {
      ignoreUnavailable: false,
      allowNoIndices: true,
      expandOpen: true,
      expandClosed: false,
      expandHidden: false,
      modes: [],
    },
  });

  const preCrossProjectMode = Buffer.from("0103666f6f02020701000101", "hex");
  assert.deepEqual(encodeResolveIndexRequestPayload(["foo"], { modes: ["time_series"] }, 9_190_000), preCrossProjectMode);
  assert.deepEqual(decodeResolveIndexRequestPayload(preCrossProjectMode, 9_190_000).options.modes, ["time_series"]);

  const legacyVersion = 9_140_000;
  const legacyResponsePayload = encodeResolveIndexResponsePayload({
    indices: [{ name: "legacy-index", attributes: ["open"], mode: "time_series" }],
    aliases: [],
    data_streams: [],
  }, legacyVersion);
  const legacyResponse = decodeResolveIndexResponse({
    requestId: 1n,
    status: 1,
    transportVersion: legacyVersion,
    variableHeaderLength: 2,
    message: Buffer.concat([Buffer.from([0, 0]), legacyResponsePayload]),
  });
  assert.deepEqual(legacyResponse.indices, [{ name: "legacy-index", attributes: ["open"] }]);
});

async function request(baseUrl, path, method = "GET", body) {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: { "content-type": "application/json" },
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

test("resolve index handles local index abstractions, exclusions, and wildcard options", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-resolve-index-"));
  const server = await startServer(dataPath, "resolve-index-local-test");
  t.after(async () => {
    await closeServer(server);
    await rm(dataPath, { recursive: true, force: true });
  });
  const baseUrl = `http://127.0.0.1:${server.address().port}`;

  const created = await request(baseUrl, "/app-products", "PUT", {
    settings: { number_of_shards: 1, number_of_replicas: 0 },
  });
  assert.equal(created.status, 200, JSON.stringify(created.body));
  const addedAlias = await request(baseUrl, "/app-products/_alias/app-catalog", "PUT");
  assert.equal(addedAlias.status, 200, JSON.stringify(addedAlias.body));
  const hidden = await request(baseUrl, "/hidden-index", "PUT", {
    settings: { number_of_shards: 1, number_of_replicas: 0, "index.hidden": true },
  });
  assert.equal(hidden.status, 200, JSON.stringify(hidden.body));
  const closed = await request(baseUrl, "/closed-index", "PUT", {
    settings: { number_of_shards: 1, number_of_replicas: 0 },
  });
  assert.equal(closed.status, 200, JSON.stringify(closed.body));
  const closedAlias = await request(baseUrl, "/closed-index/_alias/closed-catalog", "PUT");
  assert.equal(closedAlias.status, 200, JSON.stringify(closedAlias.body));
  const closedIndex = await request(baseUrl, "/closed-index/_close", "POST");
  assert.equal(closedIndex.status, 200, JSON.stringify(closedIndex.body));
  const timeSeries = await request(baseUrl, "/metrics-ts", "PUT", {
    settings: { "index.mode": "time_series", "index.routing_path": ["host"] },
    mappings: { properties: {
      "@timestamp": { type: "date" },
      host: { type: "keyword", time_series_dimension: true },
    } },
  });
  assert.equal(timeSeries.status, 200, JSON.stringify(timeSeries.body));
  const template = await request(baseUrl, "/_index_template/resolve-events-template", "PUT", {
    index_patterns: ["resolve-events"],
    data_stream: {},
    template: { mappings: { properties: { "@timestamp": { type: "date" } } } },
  });
  assert.equal(template.status, 200, JSON.stringify(template.body));
  const stream = await request(baseUrl, "/_data_stream/resolve-events", "PUT");
  assert.equal(stream.status, 200, JSON.stringify(stream.body));

  const alias = await request(baseUrl, "/_resolve/index/app-catalog");
  assert.equal(alias.status, 200, JSON.stringify(alias.body));
  assert.deepEqual(alias.body.indices, [{
    name: "app-products",
    aliases: ["app-catalog"],
    attributes: ["open"],
    mode: "standard",
  }]);
  assert.deepEqual(alias.body.aliases, [{ name: "app-catalog", indices: ["app-products"] }]);

  const defaultWildcard = await request(baseUrl, "/_resolve/index/*");
  assert.equal(defaultWildcard.status, 200, JSON.stringify(defaultWildcard.body));
  assert.ok(defaultWildcard.body.indices.some((index) => index.name === "app-products"));
  assert.ok(defaultWildcard.body.indices.some((index) => index.data_stream === "resolve-events"));
  assert.ok(!defaultWildcard.body.indices.some((index) => index.name === "hidden-index"));
  assert.ok(defaultWildcard.body.indices.some((index) => index.name === "closed-index"));
  assert.ok(defaultWildcard.body.aliases.some((item) => item.name === "closed-catalog"));
  assert.equal(defaultWildcard.body.data_streams.length, 1);
  assert.equal(defaultWildcard.body.data_streams[0].name, "resolve-events");
  assert.equal(defaultWildcard.body.data_streams[0].timestamp_field, "@timestamp");
  assert.match(defaultWildcard.body.data_streams[0].backing_indices[0], /^\.ds-resolve-events-/u);
  const dotPrefixedWildcard = await request(baseUrl, "/_resolve/index/.ds-resolve-events-*");
  assert.equal(dotPrefixedWildcard.status, 200, JSON.stringify(dotPrefixedWildcard.body));
  assert.equal(dotPrefixedWildcard.body.indices.length, 1);
  assert.match(dotPrefixedWildcard.body.indices[0].name, /^\.ds-resolve-events-/u);

  const allWildcard = await request(baseUrl, "/_resolve/index/*?expand_wildcards=all");
  assert.equal(allWildcard.status, 200, JSON.stringify(allWildcard.body));
  assert.ok(allWildcard.body.indices.some((index) => index.name === "hidden-index"));
  assert.ok(allWildcard.body.indices.some((index) => index.name === "closed-index"));

  const excluded = await request(baseUrl, "/_resolve/index/app-*,-app-products");
  assert.equal(excluded.status, 200, JSON.stringify(excluded.body));
  assert.ok(excluded.body.indices.some((index) => index.name === "app-products"));
  assert.ok(excluded.body.aliases.some((item) => item.name === "app-catalog"));
  const reIncluded = await request(baseUrl, "/_resolve/index/app-products,-app-products,app-products");
  assert.deepEqual(reIncluded.body.indices.map((index) => index.name), ["app-products"]);

  const modeFiltered = await request(baseUrl, "/_resolve/index/app-products?mode=time_series");
  assert.deepEqual(modeFiltered.body, { indices: [], aliases: [], data_streams: [] });
  const disallowedModeFiltered = await request(baseUrl,
    "/_resolve/index/metrics-*?mode=standard&allow_no_indices=false");
  assert.equal(disallowedModeFiltered.status, 200, JSON.stringify(disallowedModeFiltered.body));
  assert.deepEqual(disallowedModeFiltered.body, { indices: [], aliases: [], data_streams: [] });
  const exclusionResult = await request(baseUrl,
    "/_resolve/index/app-products,-app-products?allow_no_indices=false");
  assert.equal(exclusionResult.status, 200, JSON.stringify(exclusionResult.body));
  assert.deepEqual(exclusionResult.body, { indices: [], aliases: [], data_streams: [] });
  const openWildcardWithClosedAlias = await request(baseUrl,
    "/_resolve/index/closed-*?expand_wildcards=open");
  assert.equal(openWildcardWithClosedAlias.status, 200, JSON.stringify(openWildcardWithClosedAlias.body));
  assert.deepEqual(openWildcardWithClosedAlias.body.aliases, [{ name: "closed-catalog", indices: ["closed-index"] }]);
  assert.deepEqual(openWildcardWithClosedAlias.body.indices.map((index) => index.name), ["closed-index"]);
  const timeSeriesMode = await request(baseUrl, "/_resolve/index/metrics-ts?mode=time_series");
  assert.equal(timeSeriesMode.status, 200, JSON.stringify(timeSeriesMode.body));
  assert.deepEqual(timeSeriesMode.body.indices.map((index) => index.mode), ["time_series"]);
  const invalidMode = await request(baseUrl, "/_resolve/index/app-products?mode=unknown");
  assert.equal(invalidMode.status, 400);
  const ignoredMissing = await request(baseUrl, "/_resolve/index/missing-index?ignore_unavailable=true");
  assert.equal(ignoredMissing.status, 200, JSON.stringify(ignoredMissing.body));
  assert.deepEqual(ignoredMissing.body, { indices: [], aliases: [], data_streams: [] });
  const disallowedEmptyWildcard = await request(baseUrl, "/_resolve/index/missing-*-pattern?allow_no_indices=false");
  assert.equal(disallowedEmptyWildcard.status, 404, JSON.stringify(disallowedEmptyWildcard.body));
});

test("resolve index uses the native transport action for remote clusters", async (t) => {
  const dataPaths = await Promise.all([
    mkdtemp(join(tmpdir(), "elasticsearch-ts-resolve-index-remote-")),
    mkdtemp(join(tmpdir(), "elasticsearch-ts-resolve-index-local-")),
  ]);
  const servers = [];
  const start = async (dataPath, clusterName) => {
    const server = await startServer(dataPath, clusterName);
    servers.push(server);
    return `http://127.0.0.1:${server.address().port}`;
  };
  t.after(async () => {
    for (const server of servers.reverse()) await closeServer(server);
    await Promise.all(dataPaths.map((dataPath) => rm(dataPath, { recursive: true, force: true })));
  });

  const remoteUrl = await start(dataPaths[0], "resolve-index-remote-test");
  const localUrl = await start(dataPaths[1], "resolve-index-local-peer-test");
  const createdIndex = await request(remoteUrl, "/remote-products", "PUT", {
    settings: { number_of_shards: 1, number_of_replicas: 0 },
  });
  assert.equal(createdIndex.status, 200, JSON.stringify(createdIndex.body));
  const addedAlias = await request(remoteUrl, "/remote-products/_alias/remote-catalog", "PUT");
  assert.equal(addedAlias.status, 200, JSON.stringify(addedAlias.body));
  const template = await request(remoteUrl, "/_index_template/remote-events-template", "PUT", {
    index_patterns: ["remote-events"],
    data_stream: {},
    template: { mappings: { properties: { "@timestamp": { type: "date" } } } },
  });
  assert.equal(template.status, 200, JSON.stringify(template.body));
  const stream = await request(remoteUrl, "/_data_stream/remote-events", "PUT");
  assert.equal(stream.status, 200, JSON.stringify(stream.body));

  const remoteNodes = await request(remoteUrl, "/_nodes/_local");
  const remoteNode = Object.values(remoteNodes.body.nodes)[0];
  assert.equal(typeof remoteNode?.transport_address, "string");
  const configured = await request(localUrl, "/_cluster/settings", "PUT", {
    persistent: { "cluster.remote.warehouse.seeds": [remoteNode.transport_address] },
  });
  assert.equal(configured.status, 200, JSON.stringify(configured.body));

  const remoteIndex = await request(localUrl, "/_resolve/index/warehouse:remote-products");
  assert.equal(remoteIndex.status, 200, JSON.stringify(remoteIndex.body));
  assert.equal(remoteIndex.body.indices[0].name, "warehouse:remote-products");
  assert.equal(remoteIndex.body.indices[0].mode, "standard");

  const remoteAlias = await request(localUrl, "/_resolve/index/warehouse:remote-catalog");
  assert.equal(remoteAlias.status, 200, JSON.stringify(remoteAlias.body));
  assert.deepEqual(remoteAlias.body.aliases, [{ name: "warehouse:remote-catalog", indices: ["remote-products"] }]);
  assert.equal(remoteAlias.body.indices[0].name, "warehouse:remote-products");

  const remoteStream = await request(localUrl, "/_resolve/index/warehouse:remote-events");
  assert.equal(remoteStream.status, 200, JSON.stringify(remoteStream.body));
  assert.equal(remoteStream.body.data_streams[0].name, "warehouse:remote-events");
  assert.match(remoteStream.body.indices[0].name, /^warehouse:\.ds-remote-events-/u);
  assert.equal(remoteStream.body.indices[0].data_stream, "remote-events");

  const unavailableRemote = await request(localUrl, "/_resolve/index/warehouse:missing-index");
  assert.equal(unavailableRemote.status, 404, JSON.stringify(unavailableRemote.body));
  assert.equal(unavailableRemote.body.error.type, "index_not_found_exception");
  const ignoredRemote = await request(localUrl, "/_resolve/index/warehouse:missing-index?ignore_unavailable=true");
  assert.equal(ignoredRemote.status, 200, JSON.stringify(ignoredRemote.body));
  assert.deepEqual(ignoredRemote.body, { indices: [], aliases: [], data_streams: [] });
  const disallowedRemoteWildcard = await request(localUrl,
    "/_resolve/index/warehouse:missing-*-pattern?allow_no_indices=false");
  assert.equal(disallowedRemoteWildcard.status, 404, JSON.stringify(disallowedRemoteWildcard.body));
  const excludedRemoteTarget = await request(localUrl,
    "/_resolve/index/warehouse:remote-products,warehouse:-remote-products?allow_no_indices=false");
  assert.equal(excludedRemoteTarget.status, 200, JSON.stringify(excludedRemoteTarget.body));
  assert.deepEqual(excludedRemoteTarget.body, { indices: [], aliases: [], data_streams: [] });
});
