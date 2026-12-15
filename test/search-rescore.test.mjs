import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";
import { ElasticsearchEngine } from "../dist/core/engine.js";
import { murmur3Hash } from "../dist/core/routing.js";

async function close(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

async function request(baseUrl, path, body) {
  const response = await fetch(`${baseUrl}${path}`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });
  const text = await response.text();
  return { status: response.status, body: text ? JSON.parse(text) : undefined };
}

function expectBadRequest(action, message) {
  assert.throws(action, (error) => {
    assert.equal(error.statusCode, 400);
    if (message) assert.match(error.message, message);
    return true;
  });
}

function regressionTree(featureName, threshold, highScore, lowScore) {
  return {
    trained_model: {
      tree: {
        target_type: "regression",
        feature_names: [featureName],
        tree_structure: [
          { node_index: 0, split_feature: 0, left_child: 1, right_child: 2, threshold, decision_type: "gte", default_left: false },
          { node_index: 1, leaf_value: highScore },
          { node_index: 2, leaf_value: lowScore },
        ],
      },
    },
  };
}

test("query, script, and learning-to-rank rescorers preserve Elasticsearch shard and score semantics", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-search-rescore-"));
  let engine;
  let server;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "search-rescore-test", undefined, join(dataPath, "config"));
    await engine.createIndex("rescore-main", {
      settings: { number_of_shards: 1, number_of_replicas: 0 },
      mappings: { properties: { kind: { type: "keyword" }, likes: { type: "integer" } } },
    });
    for (const [id, kind, likes] of [["first", "first", 10], ["second", "second", 3], ["other", "other", 1]]) {
      await engine.indexDocument("rescore-main", id, { kind, likes });
    }

    const modeScores = new Map([
      ["total", 11],
      ["multiply", 24],
      ["avg", 5.5],
      ["max", 8],
      ["min", 3],
    ]);
    for (const [scoreMode, expectedScore] of modeScores) {
      const response = engine.search("rescore-main", {
        query: { match_all: {} },
        size: 3,
        rescore: {
          window_size: 10,
          query: {
            rescore_query: {
              constant_score: {
                filter: { term: { kind: "first" } },
                boost: 2,
              },
            },
            query_weight: 3,
            rescore_query_weight: 4,
            score_mode: scoreMode,
          },
        },
      });
      const scoresById = Object.fromEntries(response.hits.hits.map(({ _id, _score }) => [_id, _score]));
      assert.equal(scoresById.first, expectedScore, scoreMode);
      assert.equal(scoresById.second, 3, `${scoreMode} non-match`);
      assert.equal(scoresById.other, 3, `${scoreMode} non-match`);
    }

    const scripted = engine.search("rescore-main", {
      query: { match_all: {} },
      size: 3,
      rescore: {
        window_size: 2,
        script: {
          script: {
            source: "doc['likes'].value * params.multiplier + _score",
            params: { multiplier: 0.1 },
          },
        },
      },
    });
    assert.deepEqual(
      scripted.hits.hits.map(({ _id, _score }) => [_id, _score]),
      [["first", 2], ["second", 1.3], ["other", 1]],
    );

    const stages = engine.search("rescore-main", {
      query: { match_all: {} },
      size: 3,
      rescore: [
        {
          window_size: 10,
          query: {
            rescore_query: {
              constant_score: { filter: { term: { kind: "first" } }, boost: 4 },
            },
          },
        },
        {
          window_size: 2,
          query: {
            rescore_query: {
              constant_score: { filter: { term: { kind: "second" } }, boost: 2 },
            },
            query_weight: 2,
            rescore_query_weight: 3,
          },
        },
        {
          window_size: 2,
          script: {
            script: { source: "_score * params.factor", params: { factor: 2 } },
          },
        },
      ],
    });
    assert.deepEqual(
      Object.fromEntries(stages.hits.hits.map(({ _id, _score }) => [_id, _score])),
      { first: 20, second: 16, other: 2 },
    );

    const postFiltered = engine.search("rescore-main", {
      query: { match_all: {} },
      post_filter: { term: { kind: "second" } },
      size: 3,
      aggs: { kinds: { terms: { field: "kind" } } },
      rescore: {
        window_size: 1,
        query: { rescore_query: { match_all: { boost: 5 } } },
      },
    });
    assert.equal(postFiltered.hits.hits.length, 1);
    assert.equal(postFiltered.hits.hits[0]._id, "second");
    assert.equal(postFiltered.hits.hits[0]._score, 6);
    assert.deepEqual(postFiltered.aggregations.kinds.buckets.map(({ key }) => key).sort(), ["first", "other", "second"]);

    const paged = engine.search("rescore-main", {
      query: { match_all: {} },
      size: 1,
      rescore: { query: { rescore_query: { term: { kind: "second" } } } },
    });
    assert.equal(paged.hits.hits[0]._id, "second");

    const scoreSort = engine.search("rescore-main", {
      query: { match_all: {} },
      sort: "_score",
      rescore: { query: { rescore_query: { match_all: { boost: 2 } } } },
    });
    assert.ok(scoreSort.hits.hits.length > 0);
    const stringFieldSort = engine.search("rescore-main", {
      query: { match_all: {} },
      sort: "kind",
      size: 3,
    });
    assert.deepEqual(stringFieldSort.hits.hits.map(({ _id }) => _id), ["first", "other", "second"]);

    expectBadRequest(() => engine.search("rescore-main", {
      query: { match_all: {} },
      sort: [{ kind: "asc" }],
      rescore: { query: { rescore_query: { match_all: {} } } },
    }), /sorting by \[_score\]/u);
    expectBadRequest(() => engine.search("rescore-main", {
      query: { match_all: {} },
      scroll: "1m",
      rescore: { query: { rescore_query: { match_all: {} } } },
    }), /not allowed in a scroll context/u);
    expectBadRequest(() => engine.search("rescore-main", {
      retriever: {},
      rescore: { query: { rescore_query: { match_all: {} } } },
    }), /cannot specify \[retriever\] and \[rescore\]/u);

    const invalidRescores = [
      { window_size: 0, query: { rescore_query: { match_all: {} } } },
      { query: { rescore_query: { match_all: {} }, score_mode: "sum" } },
      { query: { score_mode: "total" } },
      { script: { script: { source: "!" } } },
      { script: { script: { source: "-1" } } },
      { learning_to_rank: { model_id: "model" } },
    ];
    for (const rescore of invalidRescores) {
      expectBadRequest(() => engine.search("rescore-main", { rescore }));
    }

    await engine.createIndex("rescore-capped", {
      settings: {
        number_of_shards: 1,
        number_of_replicas: 0,
        "index.max_result_window": 20,
        "index.max_rescore_window": 1,
      },
    });
    expectBadRequest(() => engine.search("rescore-capped", {
      rescore: { window_size: 2, query: { rescore_query: { match_all: {} } } },
    }), /index\.max_rescore_window/u);

    await engine.createIndex("rescore-fallback", {
      settings: { number_of_shards: 1, number_of_replicas: 0, "index.max_result_window": 20 },
    });
    expectBadRequest(() => engine.search("rescore-fallback", {
      rescore: { window_size: 21, query: { rescore_query: { match_all: {} } } },
    }), /index\.max_rescore_window/u);

    await engine.createIndex("rescore-shards", {
      settings: { number_of_shards: 2, number_of_replicas: 0 },
      mappings: { properties: { kind: { type: "keyword" } } },
    });
    const idsByShard = [[], []];
    for (let candidate = 0; idsByShard.some((ids) => ids.length < 2); candidate += 1) {
      const id = `shard-${candidate}`;
      const hash = murmur3Hash(id);
      const shard = ((hash % 2) + 2) % 2;
      if (idsByShard[shard].length < 2) idsByShard[shard].push(id);
    }
    const firstPerShard = new Set();
    for (const ids of idsByShard) {
      for (const [position, id] of ids.entries()) {
        const kind = position === 0 ? "boost" : "ordinary";
        if (kind === "boost") firstPerShard.add(id);
        await engine.indexDocument("rescore-shards", id, { kind });
      }
    }
    const perShard = engine.search("rescore-shards", {
      query: { match_all: {} },
      size: 4,
      rescore: {
        window_size: 1,
        query: {
          rescore_query: {
            constant_score: { filter: { term: { kind: "boost" } }, boost: 5 },
          },
        },
      },
    });
    const topIds = perShard.hits.hits.slice(0, 2).map(({ _id }) => _id);
    assert.deepEqual(new Set(topIds), firstPerShard);

    await engine.createIndex("rescore-ltr-main", {
      settings: { number_of_shards: 1, number_of_replicas: 0 },
      mappings: { properties: { kind: { type: "keyword" } } },
    });
    await engine.indexDocument("rescore-ltr-main", "first", { kind: "first" });
    await engine.indexDocument("rescore-ltr-main", "second", { kind: "second" });
    await engine.indexDocument("rescore-ltr-main", "third", { kind: "third" });
    await engine.createIndex("rescore-ltr-shards", {
      settings: { number_of_shards: 2, number_of_replicas: 0 },
      mappings: { properties: { kind: { type: "keyword" } } },
    });
    const ltrIdsByShard = [[], []];
    for (let candidate = 0; ltrIdsByShard.some((ids) => ids.length < 3); candidate += 1) {
      const id = `ltr-shard-${candidate}`;
      const hash = murmur3Hash(id);
      const shard = ((hash % 2) + 2) % 2;
      if (ltrIdsByShard[shard].length < 3) ltrIdsByShard[shard].push(id);
    }
    for (const ids of ltrIdsByShard) {
      for (const [position, id] of ids.entries()) {
        await engine.indexDocument("rescore-ltr-shards", id, { kind: position === 2 ? "second" : "first" });
      }
    }

    await engine.putMlTrainedModel("rescore-ltr-model", {
      model_type: "tree_ensemble",
      inference_config: {
        learning_to_rank: {
          default_params: { kind: "second" },
          feature_extractors: [
            {
              query_extractor: {
                feature_name: "kind_match",
                query: { constant_score: { filter: { term: { kind: "{{kind}}" } }, boost: 1 } },
              },
            },
          ],
        },
      },
      definition: {
        trained_model: {
          tree: {
            target_type: "regression",
            feature_names: ["kind_match"],
            tree_structure: [
              { node_index: 0, split_feature: 0, left_child: 1, right_child: 2, threshold: 0.5, decision_type: "gte", default_left: false },
              { node_index: 1, leaf_value: 10 },
              { node_index: 2, leaf_value: -5 },
            ],
          },
        },
      },
    });
    expectBadRequest(() => engine.search("rescore-ltr-main", {
      query: { match_all: {} },
      size: 1,
      rescore: { window_size: 1, learning_to_rank: { model_id: "rescore-ltr-model" } },
    }), /must be deployed/u);
    await engine.startMlTrainedModelDeployment("rescore-ltr-model", {});
    await engine.putMlTrainedModelAlias("rescore-ltr-model", "rescore-ltr-alias");

    const defaultParams = engine.search("rescore-ltr-main", {
      query: { match_all: {} },
      size: 2,
      rescore: { window_size: 2, learning_to_rank: { model_id: "rescore-ltr-alias" } },
    });
    assert.deepEqual(
      defaultParams.hits.hits.map(({ _id, _score }) => [_id, _score]),
      [["second", 10], ["first", -5]],
    );
    const overriddenParams = engine.search("rescore-ltr-main", {
      query: { match_all: {} },
      size: 2,
      rescore: { window_size: 2, learning_to_rank: { model_id: "rescore-ltr-model", params: { kind: "first" } } },
    });
    assert.deepEqual(
      overriddenParams.hits.hits.map(({ _id, _score }) => [_id, _score]),
      [["first", 10], ["second", -5]],
    );
    const perShardLtr = engine.search("rescore-ltr-shards", {
      query: { match_all: {} },
      size: 1,
      rescore: { window_size: 2, learning_to_rank: { model_id: "rescore-ltr-model" } },
    });
    assert.equal(perShardLtr.hits.hits[0]._score, -5);
    expectBadRequest(() => engine.search("rescore-ltr-main", {
      from: 1,
      size: 2,
      rescore: { window_size: 2, learning_to_rank: { model_id: "rescore-ltr-model" } },
    }), /at least the value of \[from \+ size: 3\]/u);
    expectBadRequest(() => engine.search("rescore-ltr-main", {
      size: 1,
      rescore: [
        { window_size: 1, learning_to_rank: { model_id: "rescore-ltr-model" } },
        { window_size: 2, query: { rescore_query: { match_all: {} } } },
      ],
    }), /unable to add a rescorer/u);
    expectBadRequest(() => engine.search("rescore-ltr-main", {
      size: 1,
      rescore: { learning_to_rank: { model_id: "rescore-ltr-model" } },
    }), /requires \[window_size\]/u);
    expectBadRequest(() => engine.search("rescore-ltr-main", {
      size: 1,
      rescore: { window_size: 1, learning_to_rank: { model_id: "rescore-ltr-model", params: [] } },
    }), /\[params\] must be an object/u);

    await engine.putMlTrainedModel("rescore-ltr-default-score-model", {
      model_type: "tree_ensemble",
      inference_config: {
        learning_to_rank: {
          feature_extractors: [
            {
              query_extractor: {
                feature_name: "kind_match",
                query: { constant_score: { filter: { term: { kind: "{{missing_kind}}" } }, boost: 1 } },
                default_score: 2,
              },
            },
          ],
        },
      },
      definition: regressionTree("kind_match", 0.5, 10, -5),
    });
    await engine.startMlTrainedModelDeployment("rescore-ltr-default-score-model", {});
    const defaultScore = engine.search("rescore-ltr-main", {
      query: { match_all: {} },
      size: 2,
      rescore: { window_size: 2, learning_to_rank: { model_id: "rescore-ltr-default-score-model" } },
    });
    assert.deepEqual(defaultScore.hits.hits.map(({ _score }) => _score), [10, 10]);

    await engine.putMlTrainedModel("rescore-ltr-field-model", {
      model_type: "tree_ensemble",
      inference_config: { learning_to_rank: {} },
      definition: regressionTree("likes", 5, 20, -2),
    });
    await engine.startMlTrainedModelDeployment("rescore-ltr-field-model", {});
    const fieldValues = engine.search("rescore-main", {
      query: { match_all: {} },
      size: 3,
      rescore: { window_size: 3, learning_to_rank: { model_id: "rescore-ltr-field-model" } },
    });
    assert.deepEqual(fieldValues.hits.hits.map(({ _id, _score }) => [_id, _score]), [
      ["first", 20],
      ["other", -2],
      ["second", -2],
    ]);
    await engine.putMlTrainedModel("rescore-ltr-mapped-field-model", {
      model_type: "tree_ensemble",
      default_field_map: { likes: "mapped_likes" },
      input: { field_names: ["likes"] },
      inference_config: { learning_to_rank: {} },
      definition: regressionTree("mapped_likes", 5, 20, -2),
    });
    await engine.startMlTrainedModelDeployment("rescore-ltr-mapped-field-model", {});
    const mappedFieldValues = engine.search("rescore-main", {
      query: { match_all: {} },
      size: 3,
      rescore: { window_size: 3, learning_to_rank: { model_id: "rescore-ltr-mapped-field-model" } },
    });
    assert.equal(mappedFieldValues.hits.hits[0]._id, "first");
    assert.equal(mappedFieldValues.hits.hits[0]._score, 20);

    await engine.close();
    engine = undefined;
    server = await listenElasticsearchServer({
      dataPath,
      clusterName: "search-rescore-test",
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
    const http = await request(`http://127.0.0.1:${address.port}`, "/rescore-main/_search", {
      query: { match_all: {} },
      size: 1,
      rescore: {
        window_size: 2,
        script: { script: { source: "doc['likes'].value + _score" } },
      },
    });
    assert.equal(http.status, 200, JSON.stringify(http.body));
    assert.equal(http.body.hits.hits[0]._id, "first");
    assert.equal(http.body.hits.hits[0]._score, 11);
    const ltrHttp = await request(`http://127.0.0.1:${address.port}`, "/rescore-ltr-main/_search", {
      query: { match_all: {} },
      size: 1,
      rescore: { window_size: 1, learning_to_rank: { model_id: "rescore-ltr-model", params: { kind: "first" } } },
    });
    assert.equal(ltrHttp.status, 200, JSON.stringify(ltrHttp.body));
    assert.equal(ltrHttp.body.hits.hits[0]._id, "first");
    assert.equal(ltrHttp.body.hits.hits[0]._score, 10);
  } finally {
    if (server) await close(server);
    await engine?.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});
