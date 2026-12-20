import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";

async function request(baseUrl, path, method = "GET", body) {
  const response = await fetch(baseUrl + path, {
    method,
    headers: { "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  return { status: response.status, body: await response.json() };
}

async function close(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

test("Search, count, and ES|QL read from a TypeScript remote cluster", async () => {
  const [remoteDataPath, localDataPath] = await Promise.all([
    mkdtemp(join(tmpdir(), "elasticsearch-ts-search-remote-")),
    mkdtemp(join(tmpdir(), "elasticsearch-ts-search-local-")),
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
    return "http://127.0.0.1:" + server.address().port;
  };

  try {
    const remoteUrl = await startServer(remoteDataPath, "remote-search-target");
    const localUrl = await startServer(localDataPath, "remote-search-coordinator");
    const index = "remote-search-events";
    const created = await request(remoteUrl, "/" + index, "PUT", {
      settings: { number_of_shards: 1, number_of_replicas: 0 },
      mappings: {
        properties: {
          category: { type: "keyword" },
          message: { type: "text" },
          rank: { type: "integer" },
        },
      },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));

    for (const [id, category, message, rank] of [
      ["1", "alpha", "first event", 2],
      ["2", "alpha", "second event", 3],
      ["3", "beta", "other event", 1],
    ]) {
      const indexed = await request(remoteUrl, "/" + index + "/_doc/" + id + "?refresh=true", "PUT", {
        category,
        message,
        rank,
      });
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    const nodes = await request(remoteUrl, "/_nodes/_local");
    const remoteNode = Object.values(nodes.body.nodes)[0];
    assert.equal(typeof remoteNode?.transport_address, "string");
    const configured = await request(localUrl, "/_cluster/settings", "PUT", {
      persistent: { "cluster.remote.warehouse.seeds": [remoteNode.transport_address] },
    });
    assert.equal(configured.status, 200, JSON.stringify(configured.body));

    const search = await request(localUrl, "/warehouse:" + index + "/_search", "POST", {
      query: { term: { category: "alpha" } },
      from: 1,
      size: 1,
      track_total_hits: true,
    });
    assert.equal(search.status, 200, JSON.stringify(search.body));
    assert.equal(search.body.hits.total.value, 2);
    assert.equal(search.body.hits.total.relation, "eq");
    assert.equal(search.body.hits.hits.length, 1);
    assert.equal(search.body.hits.hits[0]._index, "warehouse:" + index);

    const sorted = await request(localUrl, "/warehouse:" + index + "/_search", "POST", {
      query: { term: { category: "alpha" } },
      sort: [{ rank: "desc" }],
      size: 10,
    });
    assert.equal(sorted.status, 200, JSON.stringify(sorted.body));
    assert.deepEqual(sorted.body.hits.hits.map((hit) => hit._id), ["2", "1"]);
    assert.deepEqual(sorted.body.hits.hits.map((hit) => hit.sort), [[3], [2]]);

    const count = await request(localUrl, "/warehouse:" + index + "/_count", "POST", {
      query: { term: { category: "alpha" } },
    });
    assert.equal(count.status, 200, JSON.stringify(count.body));
    assert.equal(count.body.count, 2);

    const esql = await request(localUrl, "/_query", "POST", {
      query: "FROM warehouse:" + index + " | KEEP category, message",
    });
    assert.equal(esql.status, 200, JSON.stringify(esql.body));
    assert.deepEqual(esql.body.values, [
      ["alpha", "first event"],
      ["alpha", "second event"],
      ["beta", "other event"],
    ]);
  } finally {
    for (const server of servers.reverse()) await close(server);
    await Promise.all([
      rm(remoteDataPath, { recursive: true, force: true }),
      rm(localDataPath, { recursive: true, force: true }),
    ]);
  }
});
