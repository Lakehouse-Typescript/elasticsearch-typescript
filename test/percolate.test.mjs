import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine } from "../dist/core/engine.js";
import { shardForDocument } from "../dist/core/routing.js";
import { listenElasticsearchServer } from "../dist/index.js";

function expectStatus(action, statusCode, message) {
  assert.throws(action, (error) => {
    assert.equal(error.statusCode, statusCode);
    if (message) assert.match(error.message, message);
    return true;
  });
}

test("percolate matches inline and multiple documents and returns document slots", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-percolate-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "percolate-test", undefined, join(dataPath, "config"));
    await engine.createIndex("saved-rules", {
      settings: { number_of_replicas: 0 },
      mappings: {
        properties: {
          category: { type: "keyword" },
          message: { type: "text" },
          query: { type: "percolator" },
        },
      },
    });
    await engine.indexDocument("saved-rules", "bonsai", { query: { match: { message: "bonsai tree" } } });
    await engine.indexDocument("saved-rules", "garden", { query: { term: { category: "garden" } } });
    await engine.indexDocument("saved-rules", "train", { query: { match: { message: "train station" } } });

    const inline = engine.search("saved-rules", {
      query: { percolate: { field: "query", document: { message: "A bonsai tree in the office" } } },
    });
    assert.deepEqual(inline.hits.hits.map(({ _id }) => _id), ["bonsai"]);
    assert.deepEqual(inline.hits.hits[0].fields._percolator_document_slot, [0]);

    const multiple = engine.search("saved-rules", {
      query: {
        percolate: {
          field: "query",
          documents: [
            { message: "bonsai tree" },
            { category: "garden" },
            { message: "train station" },
          ],
        },
      },
      size: 10,
    });
    assert.deepEqual(Object.fromEntries(multiple.hits.hits.map((hit) => [hit._id, hit.fields._percolator_document_slot])), {
      bonsai: [0],
      garden: [1],
      train: [2],
    });

    const named = engine.search("saved-rules", {
      query: {
        bool: {
          should: [
            { percolate: { field: "query", document: { message: "bonsai tree" }, name: "bonsai_input" } },
            { percolate: { field: "query", document: { message: "train station" }, name: "train_input" } },
          ],
        },
      },
      size: 10,
    });
    const namedHits = Object.fromEntries(named.hits.hits.map((hit) => [hit._id, hit.fields]));
    assert.deepEqual(namedHits.bonsai._percolator_document_slot_bonsai_input, [0]);
    assert.equal(namedHits.bonsai._percolator_document_slot_train_input, undefined);
    assert.deepEqual(namedHits.train._percolator_document_slot_train_input, [0]);
    assert.equal(namedHits.train._percolator_document_slot_bonsai_input, undefined);

    const query = { percolate: { field: "query", document: { message: "bonsai tree" } } };
    assert.equal(engine.count("saved-rules", query), 1);
    assert.deepEqual(engine.documentsMatchingQuery("saved-rules", query).map(({ _id }) => _id), ["bonsai"]);
    const updated = await engine.updateByQuery("saved-rules", query, { matched: true });
    assert.equal(updated.updated, 1);
    assert.equal(engine.search("saved-rules", { query }).hits.hits[0]._source.matched, true);
    const reindexed = await engine.reindex("saved-rules", "matched-rules", query);
    assert.equal(reindexed.total, 1);
    const deleted = await engine.deleteByQuery("saved-rules", query);
    assert.equal(deleted.deleted, 1);
    assert.deepEqual(engine.search("saved-rules", { query }).hits.hits, []);
  } finally {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("percolate honors the dynamic expensive-query cluster setting", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-percolate-expensive-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "percolate-expensive-test", undefined, join(dataPath, "config"));
    await engine.createIndex("rules", {
      settings: { number_of_replicas: 0 },
      mappings: { properties: { query: { type: "percolator" } } },
    });
    await engine.indexDocument("rules", "all", { query: { match_all: {} } });
    const query = { percolate: { field: "query", document: { message: "hello" } } };

    assert.equal(engine.getEffectiveClusterSetting("search.allow_expensive_queries"), true);
    await engine.updateClusterSettings({ persistent: { "search.allow_expensive_queries": false } });
    const disabledMessage = /search\.allow_expensive_queries.*false/u;
    expectStatus(() => engine.search("rules", { query }), 400, disabledMessage);
    expectStatus(() => engine.count("rules", query), 400, disabledMessage);
    expectStatus(() => engine.documentsMatchingQuery("rules", query), 400, disabledMessage);
    await assert.rejects(engine.deleteByQuery("rules", query), (error) => {
      assert.equal(error.statusCode, 400);
      assert.match(error.message, disabledMessage);
      return true;
    });
    await assert.rejects(engine.updateByQuery("rules", query, { matched: true }), (error) => {
      assert.equal(error.statusCode, 400);
      assert.match(error.message, disabledMessage);
      return true;
    });
    await assert.rejects(engine.reindex("rules", "reindexed-rules", query), (error) => {
      assert.equal(error.statusCode, 400);
      assert.match(error.message, disabledMessage);
      return true;
    });
    assert.equal(engine.search("rules", { query: { match_all: {} } }).hits.total.value, 1);

    await engine.updateClusterSettings({ transient: { "search.allow_expensive_queries": true } });
    assert.equal(engine.count("rules", query), 1);
    await engine.updateClusterSettings({ transient: { "search.allow_expensive_queries": null } });
    expectStatus(() => engine.search("rules", { query }), 400, disabledMessage);
    await engine.updateClusterSettings({ persistent: { "search.allow_expensive_queries": null } });
    assert.equal(engine.search("rules", { query }).hits.total.value, 1);

    await assert.rejects(engine.updateClusterSettings({ persistent: { "search.allow_expensive_queries": "sometimes" } }), (error) => {
      assert.equal(error.statusCode, 400);
      assert.match(error.message, /invalid value.*search\.allow_expensive_queries/u);
      return true;
    });
  } finally {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("percolate candidate pruning preserves boolean, term, phrase, and fallback matches", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-percolate-candidates-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "percolate-candidates-test", undefined, join(dataPath, "config"));
    await engine.createIndex("rules", {
      settings: { number_of_replicas: 0 },
      mappings: {
        properties: {
          category: { type: "keyword" },
          message: { type: "text" },
          year: { type: "integer" },
          query: { type: "percolator" },
        },
      },
    });
    const savedQueries = {
      exact_term: { term: { category: "garden" } },
      analyzed_match: { match: { message: { query: "bonsai tree", operator: "and" } } },
      phrase: { match_phrase: { message: "bonsai tree" } },
      required_boolean: {
        bool: {
          must: [{ term: { category: "garden" } }],
          should: [{ match: { message: "bonsai" } }, { range: { year: { gte: 2020 } } }],
          minimum_should_match: 1,
        },
      },
      minimum_should_match: {
        bool: {
          should: [
            { term: { category: "garden" } },
            { match: { message: "bonsai" } },
            { range: { year: { gte: 2024 } } },
          ],
          minimum_should_match: 2,
        },
      },
      disjunction_max: {
        dis_max: { queries: [{ term: { category: "orchard" } }, { match: { message: "bonsai" } }] },
      },
      constant_score: { constant_score: { filter: { range: { year: { gte: 2020 } } } } },
      unsupported_fuzzy: { match: { message: { query: "bonsai", fuzziness: 1 } } },
      unsupported_prefix: { prefix: { category: "gar" } },
    };
    for (const [id, query] of Object.entries(savedQueries)) {
      await engine.indexDocument("rules", id, { query });
    }

    const result = engine.search("rules", {
      query: {
        percolate: {
          field: "query",
          documents: [
            { category: "garden", message: "A bonsai tree", year: 2024 },
            { category: "orchard", message: "bonzai tree", year: 2022 },
          ],
        },
      },
      size: 20,
    });
    const slotsByRule = Object.fromEntries(result.hits.hits.map((hit) => [hit._id, hit.fields._percolator_document_slot]));
    assert.deepEqual(slotsByRule, {
      exact_term: [0],
      analyzed_match: [0],
      phrase: [0],
      required_boolean: [0],
      minimum_should_match: [0],
      disjunction_max: [0, 1],
      constant_score: [0, 1],
      unsupported_fuzzy: [0, 1],
      unsupported_prefix: [0],
    });
  } finally {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("percolate can read a stored document with routing and checks its version", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-percolate-stored-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "percolate-stored-test", undefined, join(dataPath, "config"));
    await engine.createIndex("saved-rules", {
      settings: { number_of_replicas: 0 },
      mappings: { properties: { message: { type: "text" }, query: { type: "percolator" } } },
    });
    await engine.indexDocument("saved-rules", "bonsai", { query: { match: { message: "bonsai tree" } } });
    await engine.createIndex("events", {
      settings: { number_of_shards: 2, number_of_replicas: 0 },
      mappings: { properties: { message: { type: "text" } } },
    });
    const id = "event-1";
    const defaultShard = shardForDocument(engine.getIndex("events"), id);
    const routing = Array.from({ length: 32 }, (_, index) => `route-${index}`)
      .find((candidate) => shardForDocument(engine.getIndex("events"), id, candidate) !== defaultShard);
    assert.ok(routing, "fixture routing selects a different shard than the document ID");
    await engine.indexDocument("events", id, { message: "bonsai tree in the office" }, { routing });

    const query = { percolate: { field: "query", index: "events", id, routing, version: 1 } };
    assert.deepEqual(engine.search("saved-rules", { query }).hits.hits.map(({ _id }) => _id), ["bonsai"]);
    expectStatus(() => engine.search("saved-rules", {
      query: { percolate: { field: "query", index: "events", id, routing, version: 2 } },
    }), 409, /version/u);

    await engine.createIndex("empty-rules", {
      settings: { number_of_replicas: 0 },
      mappings: { properties: { query: { type: "percolator" } } },
    });
    expectStatus(() => engine.search("empty-rules", {
      query: { percolate: { field: "query", index: "events", id: "missing" } },
    }), 404, /document/u);
  } finally {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("percolate validates its mapped field and input shape", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-percolate-validation-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "percolate-validation-test", undefined, join(dataPath, "config"));
    await engine.createIndex("rules", {
      settings: { number_of_replicas: 0 },
      mappings: { properties: { message: { type: "text" }, query: { type: "percolator" } } },
    });
    await engine.indexDocument("rules", "rule", { query: { match_all: {} } });

    expectStatus(() => engine.search("rules", {
      query: { percolate: { field: "message", document: { message: "hello" } } },
    }), 400, /mapped as \[percolator\]/u);
    expectStatus(() => engine.search("rules", {
      query: { percolate: { field: "query", document: [], documents: [] } },
    }), 400, /either \[document\] or \[documents\]/u);
    expectStatus(() => engine.search("rules", {
      query: { percolate: { field: "query", documents: [null] } },
    }), 400, /array of objects/u);
    expectStatus(() => engine.search("rules", {
      query: { percolate: { field: "query", document: { message: "hello" }, index: "rules", id: "rule" } },
    }), 400, /stored-document options or inline documents/u);
    expectStatus(() => engine.search("rules", {
      query: { percolate: { field: "query", index: "rules", id: "rule", version: 0 } },
    }), 400, /positive integer/u);

    await engine.createIndex("strict-rules", {
      settings: { number_of_replicas: 0 },
      mappings: { properties: { query: { type: "percolator" } } },
    });
    await assert.rejects(
      engine.indexDocument("strict-rules", "bad", { query: { match: { unknown_field: "value" } } }),
      (error) => {
        assert.equal(error.statusCode, 400);
        assert.match(error.message, /unknown_field.*not mapped/u);
        return true;
      },
    );

    await engine.createIndex("permissive-rules", {
      settings: { index: { number_of_replicas: 0, percolator: { map_unmapped_fields_as_text: true } } },
      mappings: { properties: { query: { type: "percolator" } } },
    });
    await engine.indexDocument("permissive-rules", "allowed", { query: { match: { unknown_field: "value" } } });
    assert.deepEqual(engine.search("permissive-rules", {
      query: { percolate: { field: "query", document: { unknown_field: "a value" } } },
    }).hits.hits.map(({ _id }) => _id), ["allowed"]);
  } finally {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("percolate stored-document lookup respects index read privileges over HTTP", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-percolate-security-"));
  const server = await listenElasticsearchServer({
    dataPath,
    clusterName: "percolate-security-test",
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

    assert.equal((await request("/rules", "PUT", {
      mappings: { properties: { message: { type: "text" }, query: { type: "percolator" } } },
    })).status, 200);
    assert.equal((await request("/events", "PUT", {
      mappings: { properties: { message: { type: "text" } } },
    })).status, 200);
    assert.equal((await request("/rules/_doc/bonsai", "PUT", {
      query: { match: { message: "bonsai tree" } },
    })).status, 201);
    assert.equal((await request("/events/_doc/event", "PUT", { message: "bonsai tree" })).status, 201);
    assert.equal((await request("/_security/role/rules-reader", "PUT", {
      indices: [{ names: ["rules"], privileges: ["read"] }],
    })).status, 200);
    assert.equal((await request("/_security/user/rules-reader", "PUT", {
      password: "test-password",
      roles: ["rules-reader"],
    })).status, 200);

    const query = { query: { percolate: { field: "query", index: "events", id: "event" } } };
    const denied = await request("/rules/_search", "POST", query, "rules-reader");
    assert.equal(denied.status, 403, JSON.stringify(denied.body));

    assert.equal((await request("/_security/role/rules-reader", "PUT", {
      indices: [
        { names: ["rules"], privileges: ["read"] },
        { names: ["events"], privileges: ["read"] },
      ],
    })).status, 200);
    const allowed = await request("/rules/_search", "POST", query, "rules-reader");
    assert.equal(allowed.status, 200, JSON.stringify(allowed.body));
    assert.equal(allowed.body.hits.total.value, 1);

    const disabled = await request("/_cluster/settings", "PUT", {
      persistent: { "search.allow_expensive_queries": false },
    });
    assert.equal(disabled.status, 200, JSON.stringify(disabled.body));
    const blocked = await request("/rules/_search", "POST", query, "rules-reader");
    assert.equal(blocked.status, 400, JSON.stringify(blocked.body));
    assert.match(blocked.body.error.reason, /search\.allow_expensive_queries.*false/u);
    const restored = await request("/_cluster/settings", "PUT", {
      persistent: { "search.allow_expensive_queries": null },
    });
    assert.equal(restored.status, 200, JSON.stringify(restored.body));
  } finally {
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(dataPath, { recursive: true, force: true });
  }
});
