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

test("intervals query composes analyzed terms, positional filters, and script filters", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-intervals-"));
  let engine;
  let server;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "intervals-test", undefined, join(dataPath, "config"));
    await engine.createIndex("intervals", {
      settings: { number_of_shards: 1, number_of_replicas: 0 },
      mappings: { properties: { message: { type: "text" }, status: { type: "keyword" } } },
    });
    const documents = [
      ["one", "my favorite food is cold porridge"],
      ["two", "when it is cold my favorite food is porridge"],
      ["three", "my favorite food is hot salty porridge"],
      ["four", "my favorite food is hot porridge"],
      ["five", "my fancy food is porridge"],
    ];
    for (const [id, message] of documents) await engine.indexDocument("intervals", id, { message, status: "ready" });

    const ids = (query) => engine.search("intervals", { query, size: 10 }).hits.hits.map(({ _id }) => _id).sort();
    assert.deepEqual(ids({ intervals: { message: { match: { query: "favorite food", ordered: true, max_gaps: 0 } } } }), ["four", "one", "three", "two"]);
    assert.deepEqual(ids({ intervals: { message: { match: { query: "my food", ordered: true, max_gaps: 0 } } } }), []);

    const orderedAlternatives = ids({
      intervals: {
        message: {
          all_of: {
            ordered: true,
            max_gaps: -1,
            intervals: [
              { match: { query: "my favorite food", ordered: true, max_gaps: 0 } },
              { any_of: { intervals: [{ match: { query: "hot porridge" } }, { match: { query: "cold porridge" } }] } },
            ],
          },
        },
      },
    });
    assert.deepEqual(orderedAlternatives, ["four", "one", "three"]);

    assert.deepEqual(ids({ intervals: { message: { prefix: { prefix: "por" } } } }), ["five", "four", "one", "three", "two"]);
    assert.deepEqual(ids({ intervals: { message: { wildcard: { pattern: "por*ge" } } } }), ["five", "four", "one", "three", "two"]);
    assert.deepEqual(ids({ intervals: { message: { regexp: { pattern: "por.*ge" } } } }), ["five", "four", "one", "three", "two"]);
    assert.deepEqual(ids({ intervals: { message: { fuzzy: { term: "porridge", fuzziness: 0 } } } }), ["five", "four", "one", "three", "two"]);
    assert.deepEqual(ids({ intervals: { message: { range: { gte: "cold", lte: "dog" } } } }), ["one", "two"]);

    const filtered = ids({
      intervals: {
        message: {
          match: {
            query: "hot porridge",
            ordered: true,
            max_gaps: 3,
            filter: { not_containing: { match: { query: "salty" } } },
          },
        },
      },
    });
    assert.deepEqual(filtered, ["four"]);

    const positionalFilter = ids({
      intervals: {
        message: {
          match: {
            query: "favorite food",
            ordered: true,
            max_gaps: 0,
            filter: { script: { source: "interval.start > 1 && interval.gaps == 0" } },
          },
        },
      },
    });
    assert.deepEqual(positionalFilter, ["two"]);

    const boost = engine.search("intervals", {
      query: { intervals: { message: { match: { query: "porridge" } }, boost: 3 } },
      size: 5,
    });
    const baseline = engine.search("intervals", { query: { match: { message: "porridge" } }, size: 5 });
    const boostedById = Object.fromEntries(boost.hits.hits.map(({ _id, _score }) => [_id, _score]));
    const baselineById = Object.fromEntries(baseline.hits.hits.map(({ _id, _score }) => [_id, _score]));
    assert.equal(boostedById.one, baselineById.one * 3);
    expectBadRequest(() => engine.search("intervals", {
      query: { intervals: { status: { match: { query: "ready" } } } },
    }), /text fields/u);
    expectBadRequest(() => engine.search("intervals", {
      query: { intervals: { message: { all_of: { intervals: [] } } } },
    }), /non-empty/u);

    await engine.close();
    engine = undefined;
    server = await listenElasticsearchServer({
      dataPath,
      clusterName: "intervals-test",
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
    const response = await fetch(`http://127.0.0.1:${address.port}/intervals/_search`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query: { intervals: { message: { match: { query: "favorite food", max_gaps: 0 } } } } }),
    });
    const body = await response.json();
    assert.equal(response.status, 200, JSON.stringify(body));
    assert.equal(body.hits.total.value, 4);
  } finally {
    if (server) await close(server);
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});
