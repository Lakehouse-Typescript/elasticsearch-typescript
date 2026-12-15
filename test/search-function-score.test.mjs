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

test("function_score supports Elasticsearch 9.6 functions, filters, score modes, and HTTP search", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-function-score-"));
  let engine;
  let server;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "function-score-test", undefined, join(dataPath, "config"));
    await engine.createIndex("function-score", {
      settings: { number_of_shards: 1, number_of_replicas: 0 },
      mappings: {
        properties: {
          kind: { type: "keyword" },
          rating: { type: "double" },
          points: { type: "double" },
          published: { type: "date" },
          location: { type: "geo_point" },
        },
      },
    });
    await engine.indexDocument("function-score", "a", {
      kind: "target", rating: 4, points: [2, 9], published: "2026-01-01T00:00:00Z", location: [0, 0],
    });
    await engine.indexDocument("function-score", "b", {
      kind: "target", rating: 1, points: [8], published: "2026-01-08T00:00:00Z", location: [0, 10],
    });
    await engine.indexDocument("function-score", "c", {
      kind: "other", rating: 2, points: [1], published: "2026-01-03T00:00:00Z", location: [0, 5],
    });

    const scoreModes = new Map([
      ["multiply", 8], ["sum", 6], ["avg", 1], ["first", 2], ["max", 4], ["min", 2],
    ]);
    for (const [scoreMode, expected] of scoreModes) {
      const result = engine.search("function-score", {
        size: 3,
        query: {
          function_score: {
            query: { match_all: {} },
            functions: [{ weight: 2 }, { weight: 4 }],
            score_mode: scoreMode,
            boost_mode: "replace",
          },
        },
      });
      const score = result.hits.hits.find(({ _id }) => _id === "a")._score;
      assert.equal(score, expected, scoreMode);
    }

    const boostModeExpected = new Map([
      ["multiply", 2], ["replace", 2], ["sum", 3], ["avg", 1.5], ["max", 2], ["min", 1],
    ]);
    for (const [boostMode, expected] of boostModeExpected) {
      const result = engine.search("function-score", {
        size: 1,
        query: {
          function_score: {
            query: { match_all: {} },
            weight: 2,
            boost_mode: boostMode,
          },
        },
      });
      assert.equal(result.hits.hits[0]._score, expected, boostMode);
    }

    const filtered = engine.search("function-score", {
      size: 3,
      query: {
        function_score: {
          query: { term: { kind: "target" } },
          functions: [
            { filter: { range: { rating: { gte: 2 } } }, weight: 2 },
            { field_value_factor: { field: "rating", factor: 0.5, modifier: "square" }, weight: 3 },
          ],
          score_mode: "sum",
          boost_mode: "sum",
          max_boost: 10,
        },
      },
    });
    assert.deepEqual(
      filtered.hits.hits.map(({ _id, _score }) => [_id, _score]),
      [["a", 11], ["b", 1.75]],
    );

    const capped = engine.search("function-score", {
      size: 3,
      query: {
        function_score: { query: { match_all: {} }, weight: 2, boost_mode: "replace", max_boost: 1.5, min_score: 1.5 },
      },
    });
    assert.deepEqual(capped.hits.hits.map(({ _score }) => _score), [1.5, 1.5, 1.5]);
    const minScoreFiltered = engine.search("function-score", {
      size: 3,
      query: {
        function_score: { query: { match_all: {} }, weight: 2, boost_mode: "replace", max_boost: 1.5, min_score: 1.6 },
      },
    });
    assert.equal(minScoreFiltered.hits.hits.length, 0);

    const factors = engine.search("function-score", {
      size: 3,
      query: {
        function_score: {
          query: { match_all: {} },
          field_value_factor: { field: "points", modifier: "none" },
          boost_mode: "replace",
        },
      },
    });
    assert.deepEqual(Object.fromEntries(factors.hits.hits.map(({ _id, _score }) => [_id, _score])), { a: 2, b: 8, c: 1 });
    const missingFactor = engine.search("function-score", {
      size: 1,
      query: {
        function_score: {
          query: { match_all: {} },
          field_value_factor: { field: "unmapped_number", missing: 7, factor: 2 },
          boost_mode: "replace",
        },
      },
    });
    assert.equal(missingFactor.hits.hits[0]._score, 14);

    const scripted = engine.search("function-score", {
      size: 3,
      query: {
        function_score: {
          query: { match_all: {} },
          script_score: { script: { source: "doc['rating'].value * params.factor + _score", params: { factor: 2 } } },
          boost_mode: "replace",
        },
      },
    });
    assert.deepEqual(Object.fromEntries(scripted.hits.hits.map(({ _id, _score }) => [_id, _score])), { a: 9, b: 3, c: 5 });

    const gaussian = engine.search("function-score", {
      size: 3,
      query: {
        function_score: {
          query: { match_all: {} },
          gauss: { rating: { origin: 0, scale: 10, decay: 0.5 } },
          boost_mode: "replace",
        },
      },
    });
    const gaussianById = Object.fromEntries(gaussian.hits.hits.map(({ _id, _score }) => [_id, _score]));
    assert.ok(gaussianById.b > gaussianById.a);
    assert.ok(gaussianById.c > gaussianById.a);

    const numericMultiValue = engine.search("function-score", {
      size: 3,
      query: {
        function_score: {
          query: { match_all: {} },
          linear: { points: { origin: 0, scale: 10, decay: 0.5 }, multi_value_mode: "max" },
          boost_mode: "replace",
        },
      },
    });
    assert.ok(numericMultiValue.hits.hits.find(({ _id }) => _id === "b")._score
      > numericMultiValue.hits.hits.find(({ _id }) => _id === "a")._score);

    const dateDecay = engine.search("function-score", {
      size: 3,
      query: {
        function_score: {
          query: { match_all: {} },
          gauss: { published: { origin: "2026-01-01T00:00:00Z", scale: "7d", decay: 0.5 } },
          boost_mode: "replace",
        },
      },
    });
    const dateScores = Object.fromEntries(dateDecay.hits.hits.map(({ _id, _score }) => [_id, _score]));
    assert.equal(dateScores.a, 1);
    assert.equal(dateScores.b, 0.5);

    const geoDecay = engine.search("function-score", {
      size: 3,
      query: {
        function_score: {
          query: { match_all: {} },
          exp: { location: { origin: [0, 0], scale: "1000km", decay: 0.5 } },
          boost_mode: "replace",
        },
      },
    });
    const geoScores = Object.fromEntries(geoDecay.hits.hits.map(({ _id, _score }) => [_id, _score]));
    assert.equal(geoScores.a, 1);
    assert.ok(geoScores.a > geoScores.c && geoScores.c > geoScores.b);

    const seededOne = engine.search("function-score", {
      size: 3,
      query: { function_score: { random_score: { seed: "stable" }, boost_mode: "replace" } },
    });
    const seededTwo = engine.search("function-score", {
      size: 3,
      query: { function_score: { random_score: { seed: "stable" }, boost_mode: "replace" } },
    });
    const scoresById = (result) => Object.fromEntries(result.hits.hits.map(({ _id, _score }) => [_id, _score]));
    assert.deepEqual(scoresById(seededOne), scoresById(seededTwo));
    const seededField = engine.search("function-score", {
      size: 3,
      query: { function_score: { random_score: { seed: 42, field: "points" }, boost_mode: "replace" } },
    });
    assert.ok(seededField.hits.hits.every(({ _score }) => _score >= 0 && _score < 1));
    const unseededOne = engine.search("function-score", {
      size: 3,
      query: { function_score: { random_score: {}, boost_mode: "replace" } },
    });
    await new Promise((resolve) => setTimeout(resolve, 10));
    const unseededTwo = engine.search("function-score", {
      size: 3,
      query: { function_score: { random_score: {}, boost_mode: "replace" } },
    });
    assert.notDeepEqual(scoresById(unseededOne), scoresById(unseededTwo));

    expectBadRequest(() => engine.search("function-score", {
      query: { function_score: { query: { match_all: {} }, score_mode: "unknown" } },
    }), /score_mode/u);
    expectBadRequest(() => engine.search("function-score", {
      query: { function_score: { functions: [{ weight: -1 }] } },
    }), /weight/u);
    expectBadRequest(() => engine.search("function-score", {
      query: { function_score: { field_value_factor: { field: "kind" } } },
    }), /must be numeric/u);

    await engine.close();
    engine = undefined;
    server = await listenElasticsearchServer({
      dataPath,
      clusterName: "function-score-test",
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
    const response = await fetch(`http://127.0.0.1:${address.port}/function-score/_search`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        size: 1,
        query: { function_score: { query: { term: { kind: "target" } }, weight: 5, boost_mode: "replace" } },
      }),
    });
    const body = await response.json();
    assert.equal(response.status, 200, JSON.stringify(body));
    assert.equal(body.hits.hits[0]._score, 5);
  } finally {
    if (server) await close(server);
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});
