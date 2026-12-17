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

async function requestWithClusterQuorumRetry(baseUrl, path, method, body) {
  let result;
  for (let attempt = 0; attempt < 30; attempt += 1) {
    result = await request(baseUrl, path, method, body);
    if (result.status !== 503 || result.body.error?.type !== "master_not_discovered_exception") return result;
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  return result;
}

test("SQL streams sorted rows and reduces aggregates across remote shard owners", async () => {
  const dataPaths = await Promise.all([
    mkdtemp(join(tmpdir(), "elasticsearch-ts-sql-node-one-")),
    mkdtemp(join(tmpdir(), "elasticsearch-ts-sql-node-two-")),
  ]);
  const servers = [];
  const startNode = async (dataPath, discoverySeedHosts = []) => {
    const server = await listenElasticsearchServer({
      dataPath,
      clusterName: "sql-shard-fanout-test",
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
    await startNode(dataPaths[1], [firstNode.transport_address]);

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
    assert.equal(clusterJoined, true, "two-node cluster should form before SQL execution");

    const index = "sql-shard-fanout";
    const created = await request(firstUrl, `/${index}`, "PUT", {
      settings: { number_of_shards: 2, number_of_replicas: 0 },
      mappings: { properties: {
        position: { type: "integer" },
        team: { type: "keyword" },
        score: { type: "integer" },
        vector: { type: "dense_vector", dims: 2 },
      } },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));

    const routing = await request(firstUrl, `/_cluster/state/routing_table/${index}`, "GET");
    assert.equal(routing.status, 200, JSON.stringify(routing.body));
    const shardRouting = routing.body.routing_table.indices[index].shards;
    const primaryNodes = Object.values(shardRouting).map((copies) => copies.find((copy) => copy.primary)?.node);
    assert.equal(new Set(primaryNodes).size, 2, "the primary shards should be assigned to both nodes");

    const ids = [[], []];
    for (let candidate = 0; ids[0].length < 4 || ids[1].length < 4; candidate += 1) {
      const id = `row-${candidate}`;
      const hash = murmur3Hash(id);
      const shard = ((hash % 2) + 2) % 2;
      if (ids[shard].length < 4) ids[shard].push(id);
    }
    for (let position = 0; position < 8; position += 1) {
      const shard = position % 2;
      const id = ids[shard][Math.floor(position / 2)];
      const indexed = await requestWithClusterQuorumRetry(firstUrl, `/${index}/_doc/${id}?refresh=true`, "PUT", {
        position,
        team: position % 2 === 0 ? "red" : "blue",
        score: position + 1,
        ...(position < 4 ? { vector: [[1, 0], [0, 1], [0.99, 0.1], [0.95, 0.2]][position] } : {}),
      });
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    const retrieverSearch = await request(firstUrl, `/${index}/_search`, "POST", {
      retriever: { standard: { query: { match_all: {} }, sort: { position: "asc" } } },
      size: 8,
    });
    assert.equal(retrieverSearch.status, 200, JSON.stringify(retrieverSearch.body));
    assert.equal(retrieverSearch.body._shards.successful, 2, JSON.stringify(retrieverSearch.body._shards));
    assert.deepEqual(retrieverSearch.body.hits.hits.map(({ _source }) => _source.position), [0, 1, 2, 3, 4, 5, 6, 7]);
    const diversifiedSearch = await request(firstUrl, `/${index}/_search`, "POST", {
      retriever: {
        diversify: {
          retriever: { standard: { query: { match_all: {} }, sort: { position: "asc" } } },
          type: "mmr",
          field: "vector",
          query_vector: [1, 0],
          lambda: 0.3,
          rank_window_size: 8,
          size: 2,
        },
      },
      size: 2,
    });
    assert.equal(diversifiedSearch.status, 200, JSON.stringify(diversifiedSearch.body));
    assert.deepEqual(diversifiedSearch.body.hits.hits.map(({ _source }) => _source.position), [0, 1]);

    const firstPage = await request(firstUrl, "/_sql", "POST", {
      query: `SELECT position FROM "${index}" ORDER BY position`,
      fetch_size: 2,
    });
    assert.equal(firstPage.status, 200, JSON.stringify(firstPage.body));
    const rows = [...firstPage.body.rows];
    let cursor = firstPage.body.cursor;
    while (cursor) {
      const page = await request(firstUrl, "/_sql", "POST", { cursor });
      assert.equal(page.status, 200, JSON.stringify(page.body));
      rows.push(...page.body.rows);
      cursor = page.body.cursor;
    }
    assert.deepEqual(rows, [[0], [1], [2], [3], [4], [5], [6], [7]]);

    const aggregate = await request(firstUrl, "/_sql", "POST", {
      query: `SELECT team, SUM(score) AS total FROM "${index}" GROUP BY team ORDER BY team`,
    });
    assert.equal(aggregate.status, 200, JSON.stringify(aggregate.body));
    assert.deepEqual(aggregate.body.rows, [["blue", 20], ["red", 16]]);

    const closeCandidate = await request(firstUrl, "/_sql", "POST", {
      query: `SELECT position FROM "${index}" ORDER BY position`,
      fetch_size: 1,
    });
    assert.equal(closeCandidate.status, 200, JSON.stringify(closeCandidate.body));
    assert.equal(typeof closeCandidate.body.cursor, "string");
    const closedCursor = await request(firstUrl, "/_sql/close", "POST", { cursor: closeCandidate.body.cursor });
    assert.deepEqual(closedCursor.body, { succeeded: true });
    const unknownCursor = await request(firstUrl, "/_sql/close", "POST", { cursor: "unknown-sql-cursor" });
    assert.deepEqual(unknownCursor.body, { succeeded: false });

    const expiringPage = await request(firstUrl, "/_sql", "POST", {
      query: `SELECT position FROM "${index}" ORDER BY position`,
      fetch_size: 1,
      page_timeout: "3s",
    });
    assert.equal(expiringPage.status, 200, JSON.stringify(expiringPage.body));
    assert.equal(typeof expiringPage.body.cursor, "string");
    await new Promise((resolve) => setTimeout(resolve, 3_100));
    const expiredPage = await request(firstUrl, "/_sql", "POST", { cursor: expiringPage.body.cursor });
    assert.equal(expiredPage.status, 404, JSON.stringify(expiredPage.body));

    const currentRouting = await request(firstUrl, `/_cluster/state/routing_table/${index}`, "GET");
    assert.equal(currentRouting.status, 200, JSON.stringify(currentRouting.body));
    const currentPrimaryNode = currentRouting.body.routing_table.indices[index].shards["1"]
      .find((copy) => copy.primary && copy.state === "STARTED")?.node;
    assert.ok(currentPrimaryNode, JSON.stringify(currentRouting.body));
    const nodeNames = new Map(Object.entries((await request(firstUrl, "/_nodes", "GET")).body.nodes)
      .map(([id, node]) => [id, node.name]));
    const canceledNode = nodeNames.get(currentPrimaryNode);
    assert.ok(canceledNode);
    const rerouted = await request(firstUrl, "/_cluster/reroute", "POST", {
      commands: [{ cancel: { index, shard: 1, node: canceledNode, allow_primary: true } }],
    });
    assert.equal(rerouted.status, 200, JSON.stringify(rerouted.body));
    const canceledRouting = await request(firstUrl, `/_cluster/state/routing_table/${index}`, "GET");
    assert.equal(canceledRouting.body.routing_table.indices[index].shards["1"].some((copy) => copy.primary && copy.state === "UNASSIGNED"), true,
      JSON.stringify(canceledRouting.body));

    const rejectedPartial = await request(firstUrl, "/_sql", "POST", {
      query: `SELECT position FROM "${index}" ORDER BY position`,
    });
    assert.equal(rejectedPartial.status, 503, JSON.stringify(rejectedPartial.body));

    const allowedPartial = await request(firstUrl, "/_sql", "POST", {
      query: `SELECT position FROM "${index}" ORDER BY position`,
      allow_partial_search_results: true,
    });
    assert.equal(allowedPartial.status, 200, JSON.stringify(allowedPartial.body));
    assert.equal(Object.hasOwn(allowedPartial.body, "is_partial"), false);
    assert.equal(Object.hasOwn(allowedPartial.body, "is_running"), false);
    assert.deepEqual(allowedPartial.body.rows, [[0], [2], [4], [6]]);
  } finally {
    await Promise.all(servers.filter((server) => server.listening).map(close));
    await Promise.all(dataPaths.map((dataPath) => rm(dataPath, { recursive: true, force: true })));
  }
});
