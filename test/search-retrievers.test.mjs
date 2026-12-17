import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";
import { ElasticsearchEngine } from "../dist/core/engine.js";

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

test("standard and kNN retrievers use search queries, filtering, sorting, and REST routing", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-search-retrievers-"));
  let engine;
  let server;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "search-retrievers-test", undefined, join(dataPath, "config"));
    await engine.createIndex("retriever-main", {
      settings: { number_of_shards: 1, number_of_replicas: 0 },
      mappings: {
        properties: {
          kind: { type: "keyword" },
          likes: { type: "integer" },
          vector: { type: "dense_vector", dims: 2, index: true, similarity: "cosine" },
        },
      },
    });
    await engine.indexDocument("retriever-main", "a", { kind: "alpha", likes: 1, vector: [1, 0] });
    await engine.indexDocument("retriever-main", "b", { kind: "alpha", likes: 2, vector: [0.9, 0.1] });
    await engine.indexDocument("retriever-main", "c", { kind: "beta", likes: 3, vector: [-1, 0] });

    const standard = engine.search("retriever-main", {
      retriever: {
        standard: {
          query: { term: { kind: "alpha" } },
          filter: { range: { likes: { gte: 2 } } },
        },
      },
      size: 10,
    });
    assert.deepEqual(standard.hits.hits.map(({ _id }) => _id), ["b"]);

    const firstPage = engine.search("retriever-main", {
      retriever: { standard: { query: { match_all: {} }, sort: { likes: "asc" } } },
      size: 1,
    });
    assert.equal(firstPage.hits.hits[0]._id, "a");
    const secondPage = engine.search("retriever-main", {
      retriever: {
        standard: {
          query: { match_all: {} },
          sort: { likes: "asc" },
          search_after: firstPage.hits.hits[0].sort,
        },
      },
      size: 1,
    });
    assert.equal(secondPage.hits.hits[0]._id, "b");

    const minScore = engine.search("retriever-main", {
      retriever: { standard: { query: { match_all: {} }, min_score: 2 } },
      size: 10,
    });
    assert.equal(minScore.hits.total.value, 0);

    const rescoreDefinition = {
      window_size: 3,
      query: {
        rescore_query: { constant_score: { filter: { term: { kind: "beta" } }, boost: 5 } },
        query_weight: 1,
        rescore_query_weight: 1,
      },
    };
    const rescoredStandard = engine.search("retriever-main", {
      retriever: {
        rescorer: {
          retriever: { standard: { query: { match_all: {} } } },
          rescore: rescoreDefinition,
        },
      },
      size: 3,
    });
    assert.deepEqual(rescoredStandard.hits.hits.map(({ _id }) => _id), ["c", "a", "b"]);
    const filteredRescorer = engine.search("retriever-main", {
      retriever: {
        rescorer: {
          retriever: { standard: { query: { match_all: {} } } },
          filter: { term: { kind: "alpha" } },
          rescore: rescoreDefinition,
        },
      },
      size: 3,
    });
    assert.deepEqual(filteredRescorer.hits.hits.map(({ _id }) => _id), ["a", "b"]);

    const knnOptions = { field: "vector", query_vector: [1, 0], k: 2, num_candidates: 2 };
    const directKnn = engine.search("retriever-main", { knn: knnOptions, size: 2 });
    const knnRetriever = engine.search("retriever-main", {
      retriever: { knn: knnOptions },
      size: 2,
    });
    assert.deepEqual(
      knnRetriever.hits.hits.map(({ _id, _score }) => [_id, _score]),
      directKnn.hits.hits.map(({ _id, _score }) => [_id, _score]),
    );
    const filteredKnn = engine.search("retriever-main", {
      retriever: {
        knn: {
          ...knnOptions,
          k: 1,
          num_candidates: 1,
          pre_filter: [{ term: { kind: "beta" } }],
        },
      },
      size: 1,
    });
    assert.deepEqual(filteredKnn.hits.hits.map(({ _id }) => _id), ["c"]);
    const rescoredKnn = engine.search("retriever-main", {
      retriever: {
        rescorer: {
          retriever: { knn: { ...knnOptions, k: 3, num_candidates: 3 } },
          rescore: rescoreDefinition,
        },
      },
      size: 3,
    });
    assert.equal(rescoredKnn.hits.hits[0]._id, "c");

    const diversified = engine.search("retriever-main", {
      retriever: {
        diversify: {
          retriever: { standard: { query: { match_all: {} } } },
          type: "mmr",
          field: "vector",
          query_vector: [1, 0],
          lambda: 0.3,
          rank_window_size: 3,
          size: 2,
        },
      },
      size: 2,
    });
    assert.deepEqual(diversified.hits.hits.map(({ _id }) => _id), ["a", "c"]);
    const filteredDiversify = engine.search("retriever-main", {
      retriever: {
        diversify: {
          retriever: { standard: { query: { match_all: {} } } },
          type: "mmr",
          field: "vector",
          query_vector: [1, 0],
          lambda: 0.3,
          rank_window_size: 3,
          size: 2,
          filter: { term: { kind: "alpha" } },
        },
      },
      size: 2,
    });
    assert.deepEqual(filteredDiversify.hits.hits.map(({ _id }) => _id), ["a", "b"]);
    const diversifiedKnn = engine.search("retriever-main", {
      retriever: {
        diversify: {
          retriever: { knn: { ...knnOptions, k: 3, num_candidates: 3 } },
          type: "mmr",
          field: "vector",
          query_vector: [1, 0],
          lambda: 0.3,
          rank_window_size: 3,
          size: 2,
        },
      },
      size: 2,
    });
    assert.deepEqual(diversifiedKnn.hits.hits.map(({ _id }) => _id), ["a", "c"]);

    expectBadRequest(() => engine.search("retriever-main", {
      retriever: {
        rescorer: {
          retriever: { standard: { query: { match_all: {} } } },
          rescore: { window_size: 1, query: { rescore_query: { match_all: {} } } },
        },
      },
      size: 2,
    }), /window_size: 1.*size: 2/u);

    expectBadRequest(() => engine.search("retriever-main", {
      retriever: {
        diversify: {
          retriever: { standard: { query: { match_all: {} } } },
          type: "mmr",
          field: "vector",
          rank_window_size: 2,
          size: 1,
        },
      },
      size: 1,
    }), /lambda/u);
    expectBadRequest(() => engine.search("retriever-main", {
      retriever: {
        diversify: {
          retriever: { standard: { query: { match_all: {} } } },
          type: "mmr",
          field: "vector",
          query_vector: [1, 0],
          lambda: 0.3,
          rank_window_size: 1,
        },
      },
      size: 2,
    }), /rank_window_size/u);
    expectBadRequest(() => engine.search("retriever-main", {
      retriever: {
        diversify: {
          retriever: { standard: { query: { match_all: {} } } },
          type: "mmr",
          field: "vector",
          query_vector: [1, 0],
          query_vector_builder: { text_embedding: { model_text: "ignored" } },
          lambda: 0.3,
          rank_window_size: 2,
        },
      },
      size: 2,
    }), /but not both/u);

    expectBadRequest(() => engine.search("retriever-main", {
      query: { match_all: {} },
      retriever: { standard: {} },
    }), /both \[query\] and \[retriever\]/u);
    expectBadRequest(() => engine.search("retriever-main", {
      retriever: { rrf: { retrievers: [] } },
    }), /unsupported \[rrf\] retriever/u);

    await engine.close();
    engine = undefined;
    server = await listenElasticsearchServer({
      dataPath,
      clusterName: "search-retrievers-test",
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
    const http = await request(`http://127.0.0.1:${address.port}`, "/retriever-main/_search", {
      retriever: { standard: { query: { term: { kind: "beta" } } } },
      size: 1,
    });
    assert.equal(http.status, 200, JSON.stringify(http.body));
    assert.equal(http.body.hits.hits[0]._id, "c");
    const rescorerHttp = await request(`http://127.0.0.1:${address.port}`, "/retriever-main/_search", {
      retriever: {
        rescorer: {
          retriever: { standard: { query: { match_all: {} } } },
          rescore: rescoreDefinition,
        },
      },
      size: 3,
    });
    assert.equal(rescorerHttp.status, 200, JSON.stringify(rescorerHttp.body));
    assert.deepEqual(rescorerHttp.body.hits.hits.map(({ _id }) => _id), ["c", "a", "b"]);
    const diversifyHttp = await request(`http://127.0.0.1:${address.port}`, "/retriever-main/_search", {
      retriever: {
        diversify: {
          retriever: { standard: { query: { match_all: {} } } },
          type: "mmr",
          field: "vector",
          query_vector: [1, 0],
          lambda: 0.3,
          rank_window_size: 3,
          size: 2,
        },
      },
      size: 2,
    });
    assert.equal(diversifyHttp.status, 200, JSON.stringify(diversifyHttp.body));
    assert.deepEqual(diversifyHttp.body.hits.hits.map(({ _id }) => _id), ["a", "c"]);
  } finally {
    if (engine) await engine.close();
    if (server) await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
