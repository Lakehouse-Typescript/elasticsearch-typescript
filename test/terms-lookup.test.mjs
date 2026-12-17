import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";
import { ElasticsearchEngine } from "../dist/core/engine.js";
import { shardForDocument } from "../dist/core/routing.js";

function expectStatus(action, statusCode, message) {
  assert.throws(action, (error) => {
    assert.equal(error.statusCode, statusCode);
    if (message) assert.match(error.message, message);
    return true;
  });
}

test("terms lookup reads nested source values with routing across search, count, and delete-by-query", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-terms-lookup-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "terms-lookup-test", undefined, join(dataPath, "config"));
    await engine.createIndex("terms-source", {
      settings: { number_of_shards: 2, number_of_replicas: 0 },
    });
    await engine.createIndex("terms-target", {
      settings: { number_of_shards: 1, number_of_replicas: 0 },
      mappings: { properties: { tag: { type: "keyword" } } },
    });

    const sourceId = "lookup-doc";
    const sourceMetadata = engine.getIndex("terms-source");
    const defaultShard = shardForDocument(sourceMetadata, sourceId);
    const routing = Array.from({ length: 32 }, (_, index) => `custom-${index}`)
      .find((candidate) => shardForDocument(sourceMetadata, sourceId, candidate) !== defaultShard);
    assert.ok(routing, "fixture routing selects a different shard than the document ID");
    await engine.indexDocument("terms-source", sourceId, {
      membership: { groups: [{ values: ["red", "blue"] }, { values: ["green"] }] },
      scalar: "solo",
    }, { routing });

    for (const [id, tag] of [["red", "red"], ["blue", "blue"], ["green", "green"], ["amber", "amber"], ["solo", "solo"]]) {
      await engine.indexDocument("terms-target", id, { tag });
    }

    const query = {
      terms: {
        tag: {
          index: "terms-source",
          id: sourceId,
          path: "membership.groups.values",
          routing,
        },
        boost: 2,
      },
    };
    const result = engine.search("terms-target", { query, size: 10 });
    assert.deepEqual(result.hits.hits.map(({ _id }) => _id).sort(), ["blue", "green", "red"]);
    assert.equal(result.hits.hits[0]._score, 2);
    assert.equal(engine.count("terms-target", query), 3);
    assert.equal(engine.documentsMatchingQuery("terms-target", query).length, 3);
    const deleted = await engine.deleteByQuery("terms-target", query);
    assert.equal(deleted.deleted, 3);
    assert.equal(engine.count("terms-target"), 2);

    const scalarQuery = {
      terms: { tag: { index: "terms-source", id: sourceId, path: "scalar", routing } },
    };
    assert.deepEqual(engine.search("terms-target", { query: scalarQuery }).hits.hits.map(({ _id }) => _id), ["solo"]);
    expectStatus(() => engine.search("terms-target", {
      query: { terms: { tag: { index: "terms-source", id: sourceId, path: "scalar" } } },
    }), 404, /document/u);
    await engine.createIndex("empty-target", { settings: { number_of_replicas: 0 } });
    const missingLookup = { terms: { tag: { index: "terms-source", id: "missing", path: "scalar" } } };
    expectStatus(() => engine.search("empty-target", { query: missingLookup }), 404, /document/u);
    expectStatus(() => engine.count("empty-target", missingLookup), 404, /document/u);
  } finally {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("terms lookup enforces max_terms_count and requires enabled _source", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-terms-lookup-limits-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "terms-lookup-limits-test", undefined, join(dataPath, "config"));
    await engine.createIndex("source", { settings: { number_of_replicas: 0 } });
    await engine.indexDocument("source", "values", { tags: ["a", "b", "c"] });
    await engine.createIndex("limited", {
      settings: { index: { number_of_replicas: 0, max_terms_count: 2 } },
      mappings: { properties: { tag: { type: "keyword" } } },
    });
    await engine.indexDocument("limited", "one", { tag: "a" });

    const lookup = { terms: { tag: { index: "source", id: "values", path: "tags" } } };
    expectStatus(() => engine.search("limited", { query: lookup }), 400, /index.max_terms_count/u);
    expectStatus(() => engine.search("limited", {
      query: { terms: { tag: ["a", "b", "c"] } },
    }), 400, /index.max_terms_count/u);

    await engine.createIndex("source-disabled", {
      settings: { number_of_replicas: 0 },
      mappings: { _source: { enabled: false } },
    });
    await engine.indexDocument("source-disabled", "values", { tags: ["a"] });
    expectStatus(() => engine.search("limited", {
      query: { terms: { tag: { index: "source-disabled", id: "values", path: "tags" } } },
    }), 400, /_source/u);
  } finally {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("terms lookup enforces read privileges for its source index over HTTP", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-terms-lookup-security-"));
  const server = await listenElasticsearchServer({
    dataPath,
    clusterName: "terms-lookup-security-test",
    host: "127.0.0.1",
    port: 0,
    transportHost: "127.0.0.1",
    transportPort: 0,
    securityEnabled: true,
    elasticPassword: "test-password",
    httpTls: false,
  });
  try {
    const base = `http://127.0.0.1:${server.address().port}`;
    const basic = (name) => `Basic ${Buffer.from(`${name}:test-password`).toString("base64")}`;
    const request = async (path, method, body, user = "elastic") => {
      const response = await fetch(base + path, {
        method,
        headers: { authorization: basic(user), "content-type": "application/json" },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }),
      });
      return { status: response.status, body: await response.json() };
    };

    assert.equal((await request("/lookup-source", "PUT", {})).status, 200);
    assert.equal((await request("/lookup-target", "PUT", {
      mappings: { properties: { tag: { type: "keyword" } } },
    })).status, 200);
    assert.equal((await request("/lookup-source/_doc/keys", "PUT", { tags: ["red"] })).status, 201);
    assert.equal((await request("/lookup-target/_doc/red", "PUT", { tag: "red" })).status, 201);
    assert.equal((await request("/_security/role/target-reader", "PUT", {
      indices: [{ names: ["lookup-target"], privileges: ["read"] }],
    })).status, 200);
    assert.equal((await request("/_security/user/target-reader", "PUT", {
      password: "test-password",
      roles: ["target-reader"],
    })).status, 200);

    const query = {
      query: {
        terms: {
          tag: { index: "lookup-source", id: "keys", path: "tags" },
        },
      },
    };
    const denied = await request("/lookup-target/_search", "POST", query, "target-reader");
    assert.equal(denied.status, 403, JSON.stringify(denied.body));

    assert.equal((await request("/_security/role/target-reader", "PUT", {
      indices: [
        { names: ["lookup-target"], privileges: ["read"] },
        { names: ["lookup-source"], privileges: ["read"] },
      ],
    })).status, 200);
    const allowed = await request("/lookup-target/_search", "POST", query, "target-reader");
    assert.equal(allowed.status, 200, JSON.stringify(allowed.body));
    assert.equal(allowed.body.hits.total.value, 1);
  } finally {
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(dataPath, { recursive: true, force: true });
  }
});
