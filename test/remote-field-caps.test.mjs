import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";

function basic(username, password) {
  return `Basic ${Buffer.from(`${username}:${password}`).toString("base64")}`;
}

async function request(baseUrl, path, method = "GET", body, authorization) {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: {
      "content-type": "application/json",
      ...(authorization ? { authorization } : {}),
    },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  return { status: response.status, body: await response.json() };
}

async function close(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

test("field capabilities merge local and remote mappings across cluster aliases", async () => {
  const [remoteDataPath, localDataPath] = await Promise.all([
    mkdtemp(join(tmpdir(), "elasticsearch-ts-remote-field-caps-remote-")),
    mkdtemp(join(tmpdir(), "elasticsearch-ts-remote-field-caps-local-")),
  ]);
  const servers = [];
  const startServer = async (dataPath, clusterName) => {
    const server = await listenElasticsearchServer({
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
    servers.push(server);
    return `http://127.0.0.1:${server.address().port}`;
  };

  try {
    const remoteUrl = await startServer(remoteDataPath, "field-caps-remote");
    const localUrl = await startServer(localDataPath, "field-caps-local");
    const remoteCreated = await request(remoteUrl, "/remote-catalog", "PUT", {
      mappings: {
        properties: {
          shared: { type: "keyword" },
          message: { type: "text", fields: { raw: { type: "keyword" } } },
          remote_only: { type: "keyword" },
        },
        runtime: { runtime_flag: { type: "boolean", script: "emit(true)" } },
      },
    });
    assert.equal(remoteCreated.status, 200, JSON.stringify(remoteCreated.body));
    const localCreated = await request(localUrl, "/local-catalog", "PUT", {
      mappings: { properties: { shared: { type: "long" }, local_only: { type: "boolean" } } },
    });
    assert.equal(localCreated.status, 200, JSON.stringify(localCreated.body));

    const remoteNodes = await request(remoteUrl, "/_nodes/_local");
    const remoteNode = Object.values(remoteNodes.body.nodes)[0];
    assert.equal(typeof remoteNode?.transport_address, "string");
    const configured = await request(localUrl, "/_cluster/settings", "PUT", {
      persistent: { "cluster.remote.warehouse.seeds": [remoteNode.transport_address] },
    });
    assert.equal(configured.status, 200, JSON.stringify(configured.body));
    const response = await request(localUrl,
      "/local-catalog,warehouse:remote-catalog/_field_caps",
      "POST",
      {
        fields: ["shared", "message*", "runtime_flag", "query_only"],
        runtime_mappings: { query_only: { type: "keyword", script: "emit('request')" } },
      });
    assert.equal(response.status, 200, JSON.stringify(response.body));
    assert.deepEqual(response.body.indices, ["local-catalog", "warehouse:remote-catalog"]);
    assert.deepEqual(response.body.fields.shared.long.indices, ["local-catalog"]);
    assert.deepEqual(response.body.fields.shared.keyword.indices, ["warehouse:remote-catalog"]);
    assert.equal(response.body.fields.message.text.inference, false);
    assert.equal(response.body.fields["message"].text.indices, undefined);
    assert.equal(response.body.fields["message.raw"].keyword.indices, undefined);
    assert.equal(response.body.fields.runtime_flag.boolean.indices, undefined);
    assert.equal(response.body.fields.query_only.keyword.indices, undefined);

    const unmapped = await request(localUrl,
      "/local-catalog,warehouse:remote-catalog/_field_caps?fields=local_only,remote_only&include_unmapped=true");
    assert.equal(unmapped.status, 200, JSON.stringify(unmapped.body));
    assert.deepEqual(unmapped.body.fields.local_only.boolean.indices, ["local-catalog"]);
    assert.deepEqual(unmapped.body.fields.local_only.unmapped.indices, ["warehouse:remote-catalog"]);
    assert.deepEqual(unmapped.body.fields.remote_only.keyword.indices, ["warehouse:remote-catalog"]);
    assert.deepEqual(unmapped.body.fields.remote_only.unmapped.indices, ["local-catalog"]);

    const onlyUnmapped = await request(localUrl,
      "/local-catalog,warehouse:remote-catalog/_field_caps?fields=local_only,remote_only&include_unmapped=true&types=unmapped");
    assert.equal(onlyUnmapped.status, 200, JSON.stringify(onlyUnmapped.body));
    assert.deepEqual(Object.keys(onlyUnmapped.body.fields.local_only), ["unmapped"]);
    assert.deepEqual(Object.keys(onlyUnmapped.body.fields.remote_only), ["unmapped"]);
    assert.equal(onlyUnmapped.body.fields.local_only.unmapped.indices, undefined);
    assert.equal(onlyUnmapped.body.fields.remote_only.unmapped.indices, undefined);

    const filteredWithUnmapped = await request(localUrl,
      "/local-catalog,warehouse:remote-catalog/_field_caps?fields=shared&include_unmapped=true&types=keyword");
    assert.equal(filteredWithUnmapped.status, 200, JSON.stringify(filteredWithUnmapped.body));
    assert.deepEqual(filteredWithUnmapped.body.fields.shared.keyword.indices, ["warehouse:remote-catalog"]);
    assert.deepEqual(filteredWithUnmapped.body.fields.shared.unmapped.indices, ["local-catalog"]);

    const filteredTypes = await request(localUrl,
      "/local-catalog,warehouse:remote-catalog/_field_caps?fields=shared&types=keyword");
    assert.equal(filteredTypes.status, 200, JSON.stringify(filteredTypes.body));
    assert.deepEqual(Object.keys(filteredTypes.body.fields.shared), ["keyword"]);
    assert.equal(filteredTypes.body.fields.shared.keyword.indices, undefined);
  } finally {
    for (const server of servers.reverse()) await close(server);
    await Promise.all([
      rm(remoteDataPath, { recursive: true, force: true }),
      rm(localDataPath, { recursive: true, force: true }),
    ]);
  }
});

test("remote field capabilities require matching remote index privileges", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-remote-field-caps-security-"));
  const localPassword = "field-caps-test-password";
  const server = await listenElasticsearchServer({
    dataPath,
    clusterName: "field-caps-security-local",
    host: "127.0.0.1",
    port: 0,
    transportHost: "127.0.0.1",
    transportPort: 0,
    securityEnabled: true,
    elasticPassword: localPassword,
    httpTls: false,
  });
  const baseUrl = `http://127.0.0.1:${server.address().port}`;
  const admin = basic("elastic", localPassword);
  try {
    const index = await request(baseUrl, "/remote-catalog", "PUT", {
      mappings: { properties: {
        "@timestamp": { type: "date" },
        remote_field: { type: "keyword" },
      } },
    }, admin);
    assert.equal(index.status, 200, JSON.stringify(index.body));
    const indexed = await request(baseUrl, "/remote-catalog/_doc/1?refresh=true", "PUT", {
      "@timestamp": "2026-01-02T00:00:00Z",
      remote_field: "ready",
    }, admin);
    assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    const nodes = await request(baseUrl, "/_nodes/_local", "GET", undefined, admin);
    const transportAddress = Object.values(nodes.body.nodes)[0]?.transport_address;
    assert.equal(typeof transportAddress, "string");
    const configured = await request(baseUrl, "/_cluster/settings", "PUT", {
      persistent: { "cluster.remote.warehouse.seeds": [transportAddress] },
    }, admin);
    assert.equal(configured.status, 200, JSON.stringify(configured.body));
    const role = await request(baseUrl, "/_security/role/remote-field-caps-reader", "PUT", {
      remote_indices: [{
        clusters: ["warehouse"],
        names: ["remote-catalog"],
        privileges: ["read", "read_cross_cluster", "view_index_metadata"],
      }],
    }, admin);
    assert.equal(role.status, 200, JSON.stringify(role.body));
    const user = await request(baseUrl, "/_security/user/remote-field-caps-reader", "PUT", {
      password: localPassword,
      roles: ["remote-field-caps-reader"],
    }, admin);
    assert.equal(user.status, 200, JSON.stringify(user.body));

    const deniedRole = await request(baseUrl, "/_security/role/local-only-field-caps-reader", "PUT", {
      indices: [{ names: ["local-catalog"], privileges: ["read"] }],
    }, admin);
    assert.equal(deniedRole.status, 200, JSON.stringify(deniedRole.body));
    const deniedUser = await request(baseUrl, "/_security/user/local-only-field-caps-reader", "PUT", {
      password: localPassword,
      roles: ["local-only-field-caps-reader"],
    }, admin);
    assert.equal(deniedUser.status, 200, JSON.stringify(deniedUser.body));

    const forbidden = await request(baseUrl, "/warehouse:remote-catalog/_field_caps", "GET", undefined,
      basic("local-only-field-caps-reader", localPassword));
    assert.equal(forbidden.status, 403, JSON.stringify(forbidden.body));
    assert.match(JSON.stringify(forbidden.body), /remote index privileges/);
    const forbiddenEql = await request(baseUrl, "/warehouse:remote-catalog/_eql/search", "POST", {
      query: 'any where remote_field == "ready"',
    }, basic("local-only-field-caps-reader", localPassword));
    assert.equal(forbiddenEql.status, 403, JSON.stringify(forbiddenEql.body));
    const forbiddenEsql = await request(baseUrl, "/_query", "POST", {
      query: "FROM warehouse:remote-catalog | LIMIT 1",
    }, basic("local-only-field-caps-reader", localPassword));
    assert.equal(forbiddenEsql.status, 403, JSON.stringify(forbiddenEsql.body));
    const forbiddenSearch = await request(baseUrl, "/warehouse:remote-catalog/_search", "POST", {},
      basic("local-only-field-caps-reader", localPassword));
    assert.equal(forbiddenSearch.status, 403, JSON.stringify(forbiddenSearch.body));

    const allowed = await request(baseUrl, "/warehouse:remote-catalog/_field_caps", "GET", undefined,
      basic("remote-field-caps-reader", localPassword));
    assert.equal(allowed.status, 200, JSON.stringify(allowed.body));
    assert.deepEqual(allowed.body.indices, ["warehouse:remote-catalog"]);
    assert.equal(allowed.body.fields.remote_field.keyword.indices, undefined);
    const allowedEql = await request(baseUrl, "/warehouse:remote-catalog/_eql/search", "POST", {
      query: 'any where remote_field == "ready"',
    }, basic("remote-field-caps-reader", localPassword));
    assert.equal(allowedEql.status, 200, JSON.stringify(allowedEql.body));
    assert.equal(allowedEql.body.hits.events[0]._index, "warehouse:remote-catalog");
    const invalidEql = await request(baseUrl, "/warehouse:remote-catalog/_eql/search", "POST", {
      query: 'any where unknown_remote_field == "ready"',
    }, basic("remote-field-caps-reader", localPassword));
    assert.equal(invalidEql.status, 502, JSON.stringify(invalidEql.body));
    assert.equal(invalidEql.body.error.type, "remote_transport_action_exception");
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
