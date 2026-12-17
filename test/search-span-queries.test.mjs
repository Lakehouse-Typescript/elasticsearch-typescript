import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";
import { ElasticsearchEngine } from "../dist/core/engine.js";

function expectBadRequest(action, message) {
  assert.throws(action, (error) => {
    assert.equal(error.statusCode, 400);
    if (message) assert.match(error.message, message);
    return true;
  });
}

async function close(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

test("span queries compose analyzed token positions across the Query DSL and REST API", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-span-"));
  let engine;
  let server;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "span-test", undefined, join(dataPath, "config"));
    await engine.createIndex("span-documents", {
      settings: { number_of_shards: 1, number_of_replicas: 0 },
      mappings: {
        properties: {
          body: { type: "text", position_increment_gap: 100 },
          alternate: { type: "text" },
          comments: { type: "nested", properties: { text: { type: "text" } } },
        },
      },
    });
    const documents = [
      ["one", { body: "red blue green", alternate: "red blue green", comments: [{ text: "red" }, { text: "blue" }] }],
      ["two", { body: "red quick blue", alternate: "red blue green", comments: [{ text: "red blue" }] }],
      ["three", { body: "blue red", alternate: "red blue green", comments: [{ text: "blue red" }] }],
      ["four", { body: ["red", "blue"], alternate: "red blue green", comments: [{ text: "red" }, { text: "blue" }] }],
      ["five", { body: "green red blue", alternate: "red blue green", comments: [{ text: "green red blue" }] }],
    ];
    for (const [id, source] of documents) await engine.indexDocument("span-documents", id, source);

    const ids = (query) => engine.search("span-documents", { query, size: 10 }).hits.hits.map(({ _id }) => _id).sort();
    assert.deepEqual(ids({ span_term: { body: "blue" } }), ["five", "four", "one", "three", "two"]);
    assert.deepEqual(ids({
      span_or: { clauses: [{ span_term: { body: "green" } }, { span_term: { body: "red" } }] },
    }), ["five", "four", "one", "three", "two"]);
    assert.deepEqual(ids({
      span_near: {
        clauses: [{ span_term: { body: "red" } }, { span_term: { body: "blue" } }],
        slop: 0,
        in_order: true,
      },
    }), ["five", "one"]);
    assert.deepEqual(ids({
      span_near: {
        clauses: [{ span_term: { body: "blue" } }, { span_term: { body: "red" } }],
        slop: 0,
        in_order: false,
      },
    }), ["five", "one", "three"]);
    assert.deepEqual(ids({ span_first: { match: { span_term: { body: "red" } }, end: 1 } }), ["four", "one", "two"]);
    assert.deepEqual(ids({
      span_not: {
        include: { span_term: { body: "red" } },
        exclude: { span_term: { body: "blue" } },
        post: 1,
      },
    }), ["four", "three", "two"]);
    assert.deepEqual(ids({
      span_multi: { match: { prefix: { body: { value: "gr" } } } },
    }), ["five", "one"]);
    assert.deepEqual(ids({
      span_near: {
        clauses: [
          { span_term: { body: "red" } },
          { span_field_masking: { query: { span_term: { alternate: "blue" } }, field: "body" } },
        ],
        slop: 0,
        in_order: true,
      },
    }), ["four", "one", "two"]);

    const containingQuery = {
      span_containing: {
        big: {
          span_near: {
            clauses: [{ span_term: { body: "red" } }, { span_term: { body: "blue" } }],
            slop: 1,
            in_order: true,
          },
        },
        little: { span_term: { body: "blue" } },
      },
    };
    const withinQuery = {
      span_within: {
        big: containingQuery.span_containing.big,
        little: { span_term: { body: "blue" } },
      },
    };
    assert.deepEqual(ids(containingQuery), ["five", "one", "two"]);
    assert.deepEqual(ids(withinQuery), ["five", "one", "two"]);

    assert.deepEqual(ids({
      span_near: {
        clauses: [{ span_term: { body: "red" } }, { span_term: { body: "blue" } }],
        slop: 99,
        in_order: true,
      },
    }), ["five", "one", "two"]);
    assert.deepEqual(ids({
      span_near: {
        clauses: [{ span_term: { body: "red" } }, { span_term: { body: "blue" } }],
        slop: 100,
        in_order: true,
      },
    }), ["five", "four", "one", "two"]);

    assert.deepEqual(ids({ span_multi: { match: { wildcard: { body: "gr*" } } } }), ["five", "one"]);
    assert.deepEqual(ids({ span_multi: { match: { regexp: { body: "gr.*" } } } }), ["five", "one"]);
    assert.deepEqual(ids({ span_multi: { match: { fuzzy: { body: { value: "gren", fuzziness: 1 } } } } }), ["five", "one"]);
    assert.deepEqual(ids({ span_multi: { match: { term: { body: "green" } } } }), ["five", "one"]);
    assert.deepEqual(ids({ span_multi: { match: { prefix: { body: { value: "GR", case_insensitive: true } } } } }), ["five", "one"]);
    assert.deepEqual(ids({
      span_multi: { match: { range: { body: { gte: "green", lte: "green" } } } },
    }), ["five", "one"]);

    const nested = ids({
      nested: {
        path: "comments",
        query: {
          span_near: {
            clauses: [{ span_term: { "comments.text": "red" } }, { span_term: { "comments.text": "blue" } }],
            slop: 0,
            in_order: true,
          },
        },
      },
    });
    assert.deepEqual(nested, ["five", "two"]);

    expectBadRequest(() => engine.search("span-documents", {
      query: { span_near: { clauses: [{ span_term: { body: "red" } }, { span_term: { alternate: "blue" } }] } },
    }), /same field/u);
    expectBadRequest(() => engine.search("span-documents", {
      query: {
        span_near: {
          clauses: [
            { span_term: { body: { value: "red", boost: 2 } } },
            { span_term: { body: "blue" } },
          ],
        },
      },
    }), /outer span query/u);

    const baseline = engine.search("span-documents", { query: { span_term: { body: "blue" } }, size: 10 });
    const boosted = engine.search("span-documents", {
      query: { span_term: { body: { value: "blue", boost: 3 } } },
      size: 10,
    });
    const baselineScore = baseline.hits.hits.find(({ _id }) => _id === "one")._score;
    const boostedScore = boosted.hits.hits.find(({ _id }) => _id === "one")._score;
    assert.equal(boostedScore, baselineScore * 3);

    await engine.close();
    engine = undefined;
    server = await listenElasticsearchServer({
      dataPath,
      clusterName: "span-test",
      host: "127.0.0.1",
      port: 0,
      transportHost: "127.0.0.1",
      transportPort: 0,
      securityEnabled: false,
      httpTls: false,
      transportTls: false,
    });
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    const response = await fetch(`http://127.0.0.1:${address.port}/span-documents/_search`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query: containingQuery }),
    });
    const body = await response.json();
    assert.equal(response.status, 200, JSON.stringify(body));
    assert.deepEqual(body.hits.hits.map(({ _id }) => _id).sort(), ["five", "one", "two"]);
  } finally {
    if (server) await close(server);
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});
