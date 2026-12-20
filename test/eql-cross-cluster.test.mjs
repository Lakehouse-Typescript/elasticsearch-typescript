import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";

async function request(baseUrl, path, method = "GET", body) {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: { "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  return { status: response.status, body: await response.json() };
}

async function close(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

test("EQL searches a single remote TypeScript cluster over native transport", async () => {
  const [remoteDataPath, localDataPath] = await Promise.all([
    mkdtemp(join(tmpdir(), "elasticsearch-ts-eql-remote-")),
    mkdtemp(join(tmpdir(), "elasticsearch-ts-eql-local-")),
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
    const remoteUrl = await startServer(remoteDataPath, "eql-cross-cluster-remote");
    const localUrl = await startServer(localDataPath, "eql-cross-cluster-local");
    const index = "remote-eql-events";
    const created = await request(remoteUrl, `/${index}`, "PUT", {
      settings: { number_of_shards: 1, number_of_replicas: 0 },
      mappings: { properties: {
        "@timestamp": { type: "date" },
        host: { type: "keyword" },
        process: { type: "keyword" },
        user: { type: "keyword" },
        status: { type: "keyword" },
        message: { type: "text" },
        details: { type: "text" },
      } },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));
    for (const [id, timestamp, status, process, user, message] of [
      ["start", "2026-01-02T00:00:00Z", "start", "node-agent", "user03", "elasticsearch node booted"],
      ["finish", "2026-01-02T00:00:01Z", "finish", "worker", "user06", "elasticsearc node stopped"],
    ]) {
      const indexed = await request(remoteUrl, `/${index}/_doc/${id}?refresh=true`, "PUT", {
        "@timestamp": timestamp,
        host: "alpha",
        process,
        user,
        status,
        message,
        details: id === "start" ? "node booted" : "worker stopped",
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

    const events = await request(localUrl, "/warehouse:remote-eql-events/_eql/search", "POST", {
      query: 'any where status == "finish"',
      fields: ["host"],
    });
    assert.equal(events.status, 200, JSON.stringify(events.body));
    assert.equal(events.body.hits.total.value, 1);
    assert.equal(events.body.hits.events[0]._index, "warehouse:remote-eql-events");
    assert.deepEqual(events.body.hits.events[0].fields, { host: ["alpha"] });

    const filteredEvents = await request(localUrl, "/warehouse:remote-eql-events/_eql/search", "POST", {
      query: "any where true",
      filter: { term: { status: "finish" } },
    });
    assert.equal(filteredEvents.status, 200, JSON.stringify(filteredEvents.body));
    assert.equal(filteredEvents.body.hits.total.value, 1);
    assert.equal(filteredEvents.body.hits.events[0]._id, "finish");

    for (const [filter, expectedIds] of [
      [{ prefix: { host: "alp" } }, ["start", "finish"]],
      [{ wildcard: { process: { value: "NODE-*", case_insensitive: true } } }, ["start"]],
      [{ regexp: { user: { value: "user03.*" } } }, ["start"]],
      [{ regexp: { user: { value: "user03.*", flags: "INTERSECTION|EMPTY|ANYSTRING|INTERVAL" } } }, ["start"]],
      [{ fuzzy: { message: { value: "elasticsearch", fuzziness: "AUTO", prefix_length: 3 } } }, ["start", "finish"]],
      [{ fuzzy: { message: { value: "nude", fuzziness: "AUTO:5,8" } } }, []],
      [{ fuzzy: { message: { value: "elasticsaerch", fuzziness: 1 } } }, ["start"]],
      [{ fuzzy: { message: { value: "elasticsaerch", fuzziness: 1, transpositions: false } } }, []],
      [{ ids: { values: ["finish"] } }, ["finish"]],
      [{ match: { message: { query: "elasticsearch" } } }, ["start"]],
      [{ match: { message: { query: "elasticsaerch", fuzziness: 1 } } }, ["start"]],
      [{ match: { message: { query: "elasticsaerch", fuzziness: 1, fuzzy_transpositions: false } } }, []],
      [{ match_phrase: { message: { query: "node booted" } } }, ["start"]],
      [{ match_bool_prefix: { message: { query: "node boot", operator: "and" } } }, ["start"]],
      [{ match_bool_prefix: { message: { query: "elasticsaerch boot", fuzziness: 1, operator: "and" } } }, ["start"]],
      [{ match_phrase_prefix: { message: { query: "node boo" } } }, ["start"]],
      [{ multi_match: { query: "elasticsaerch booted", fields: ["message"], type: "best_fields", fuzziness: 1, operator: "and" } }, ["start"]],
      [{ multi_match: { query: "elasticsaerch booted", fields: ["message"], type: "best_fields", fuzziness: 1, fuzzy_transpositions: false, operator: "and" } }, []],
      [{ multi_match: { query: "elasticsaerch boot", fields: ["message"], type: "bool_prefix", fuzziness: 1, operator: "and" } }, ["start"]],
      [{ multi_match: { query: "elasticsearch booted", fields: ["message", "details"], type: "cross_fields", operator: "and" } }, ["start"]],
      [{ combined_fields: { query: "elasticsearch booted", fields: ["message", "details"], operator: "and" } }, ["start"]],
      [{ query_string: { query: "status:start AND message:booted" } }, ["start"]],
      [{ simple_query_string: { query: "booted", fields: ["message"] } }, ["start"]],
      [{ simple_query_string: { query: "node+booted", fields: ["message"], flags: 129 } }, ["start"]],
    ]) {
      const filtered = await request(localUrl, "/warehouse:remote-eql-events/_eql/search", "POST", {
        query: "any where true",
        filter,
      });
      assert.equal(filtered.status, 200, JSON.stringify({ filter, body: filtered.body }));
      assert.equal(filtered.body.hits.total.value, expectedIds.length, JSON.stringify({ filter, expectedIds, body: filtered.body }));
      assert.deepEqual(filtered.body.hits.events.map((event) => event._id), expectedIds);
    }

    const sequences = await request(localUrl, "/warehouse:remote-eql-events/_eql/search", "POST", {
      query: 'sequence by host [any where status == "start"] [any where status == "finish"]',
    });
    assert.equal(sequences.status, 200, JSON.stringify(sequences.body));
    assert.equal(sequences.body.hits.total.value, 1);
    assert.deepEqual(sequences.body.hits.sequences[0].events.map((event) => event._index), [
      "warehouse:remote-eql-events",
      "warehouse:remote-eql-events",
    ]);

    const separateRoundtrips = await request(localUrl,
      "/warehouse:remote-eql-events/_eql/search?ccs_minimize_roundtrips=false",
      "POST",
      { query: 'any where status == "finish"' });
    assert.equal(separateRoundtrips.status, 200, JSON.stringify(separateRoundtrips.body));
    assert.equal(separateRoundtrips.body.hits.events[0]._index, "warehouse:remote-eql-events");
  } finally {
    for (const server of servers.reverse()) await close(server);
    await Promise.all([
      rm(remoteDataPath, { recursive: true, force: true }),
      rm(localDataPath, { recursive: true, force: true }),
    ]);
  }
});
