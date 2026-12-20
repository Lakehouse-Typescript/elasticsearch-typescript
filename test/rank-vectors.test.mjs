import assert from "node:assert/strict";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";
import { ElasticsearchEngine } from "../dist/core/engine.js";

async function closeServer(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

async function httpJson(baseUrl, path, method, body) {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: { "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  return { response, body: await response.json() };
}

async function openEngine(name) {
  const dataPath = await mkdtemp(join(tmpdir(), `elasticsearch-ts-${name}-`));
  const engine = await ElasticsearchEngine.open(dataPath, name, undefined, join(dataPath, "config"));
  return { dataPath, engine };
}

function expectApiError(action, statusCode, message) {
  assert.throws(action, (error) => {
    assert.equal(error.statusCode, statusCode);
    if (message) assert.match(error.message, message);
    return true;
  });
}

test("rank_vectors validates mappings and values behind its Enterprise license gate", async () => {
  const { dataPath, engine } = await openEngine("rank-vector-mapping");
  try {
    await assert.rejects(
      engine.createIndex("rank-basic", { mappings: { properties: { vectors: { type: "rank_vectors" } } } }),
      (error) => error.statusCode === 403 && /non-compliant for \[rank_vectors\]/u.test(error.message),
    );

    await engine.startTrialLicense(true, "enterprise");
    await assert.rejects(
      engine.createIndex("rank-invalid-dims", { mappings: { properties: { vectors: { type: "rank_vectors", dims: 4097 } } } }),
      (error) => error.statusCode === 400 && /invalid dimensions/u.test(error.message),
    );
    await assert.rejects(
      engine.createIndex("rank-invalid-bit-dims", { mappings: { properties: { vectors: { type: "rank_vectors", element_type: "bit", dims: 7 } } } }),
      (error) => error.statusCode === 400 && /invalid dimensions/u.test(error.message),
    );
    await assert.rejects(
      engine.createIndex("rank-invalid-element", { mappings: { properties: { vectors: { type: "rank_vectors", element_type: "float16" } } } }),
      (error) => error.statusCode === 400 && /unsupported element_type/u.test(error.message),
    );

    await engine.createIndex("rank-validation", {
      mappings: { properties: { vectors: { type: "rank_vectors" } } },
    });
    await engine.indexDocument("rank-validation", "valid", { vectors: [[1, 2], [3, 4]] });
    assert.equal(engine.getMappings("rank-validation")["rank-validation"].mappings.properties.vectors.dims, 2);

    await assert.rejects(
      engine.indexDocument("rank-validation", "wrong-dimensions", { vectors: [[1, 2], [3]] }),
      (error) => error.statusCode === 400 && /equal dimensions/u.test(error.message),
    );
    await assert.rejects(
      engine.indexDocument("rank-validation", "too-many-vectors", { vectors: Array.from({ length: 8193 }, () => [1, 2]) }),
      (error) => error.statusCode === 400 && /8192/u.test(error.message),
    );

    const basic = await engine.startBasicLicense(true);
    assert.equal(basic.basic_was_started, true);
    expectApiError(() => engine.search("rank-validation", {
      query: { script_score: {
        query: { match_all: {} },
        script: { source: "maxSimDotProduct(params.query_vector, 'vectors')", params: { query_vector: [[1, 2]] } },
      } },
    }), 403, /non-compliant for \[rank_vectors\]/u);
  } finally {
    await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("rank_vectors supports MaxSim scoring and vector-aware hit retrieval", async () => {
  const { dataPath, engine } = await openEngine("rank-vector-search");
  try {
    await engine.startTrialLicense(true, "enterprise");
    await engine.createIndex("rank-float", {
      mappings: { properties: {
        title: { type: "keyword" },
        vectors: { type: "rank_vectors", dims: 2 },
      } },
    });
    await engine.indexDocument("rank-float", "one", { title: "one", vectors: [[1, 0], [0, 2]] });
    await engine.indexDocument("rank-float", "two", { title: "two", vectors: [[2, 0], [0, -1]] });

    const ranked = engine.search("rank-float", {
      size: 10,
      fields: ["vectors"],
      query: { script_score: {
        query: { match_all: {} },
        script: { source: "maxSimDotProduct(params.query_vector, 'vectors')", params: { query_vector: [[1, 0], [0, 1]] } },
      } },
    });
    assert.deepEqual(ranked.hits.hits.map(({ _id, _score }) => [_id, _score]), [["one", 3], ["two", 2]]);
    assert.deepEqual(ranked.hits.hits[0]._source, { title: "one" });
    assert.deepEqual(ranked.hits.hits[0].fields.vectors, [[[1, 0], [0, 2]]]);

    const sourceWithVectors = engine.search("rank-float", {
      size: 1,
      _source: { exclude_vectors: false },
      query: { term: { title: "one" } },
    });
    assert.deepEqual(sourceWithVectors.hits.hits[0]._source.vectors, [[1, 0], [0, 2]]);
    assert.deepEqual(engine.getDocument("rank-float", "one")._source, { title: "one" });
    assert.deepEqual(engine.getDocument("rank-float", "one", undefined, { exclude_vectors: false })._source.vectors, [[1, 0], [0, 2]]);

    expectApiError(() => engine.search("rank-float", {
      query: { script_score: {
        query: { term: { title: "one" } },
        script: { source: "maxSimDotProduct(params.query_vector, 'vectors')", params: { query_vector: [[-1, -1]] } },
      } },
    }), 400, /non-negative/u);

    await engine.createIndex("rank-bfloat", {
      mappings: { properties: { vectors: { type: "rank_vectors", element_type: "bfloat16", dims: 2 } } },
    });
    await engine.indexDocument("rank-bfloat", "one", { vectors: [[0.3333, 1]] });
    const bfloatScore = engine.search("rank-bfloat", {
      size: 1,
      query: { script_score: {
        query: { match_all: {} },
        script: { source: "maxSimDotProduct(params.query_vector, 'vectors')", params: { query_vector: [[1, 1]] } },
      } },
    });
    assert.equal(bfloatScore.hits.hits[0]._score, 1.333984375);

    await engine.createIndex("rank-byte", {
      mappings: { properties: { vectors: { type: "rank_vectors", element_type: "byte", dims: 2 } } },
    });
    await engine.indexDocument("rank-byte", "one", { vectors: [[1, 2], [3, 4]] });
    const byteScore = engine.search("rank-byte", {
      size: 1,
      query: { script_score: {
        query: { match_all: {} },
        script: { source: "maxSimDotProduct(params.query_vector, 'vectors')", params: { query_vector: [[2, 1]] } },
      } },
    });
    assert.equal(byteScore.hits.hits[0]._score, 10);
    const byteHamming = engine.search("rank-byte", {
      size: 1,
      query: { script_score: {
        query: { match_all: {} },
        script: { source: "maxSimInvHamming(params.query_vector, 'vectors')", params: { query_vector: [[1, 2]] } },
      } },
    });
    assert.equal(byteHamming.hits.hits[0]._score, 1);
    expectApiError(() => engine.search("rank-byte", {
      query: { script_score: {
        query: { match_all: {} },
        script: { source: "maxSimDotProduct(params.query_vector, 'vectors')", params: { query_vector: [[0.5, 1]] } },
      } },
    }), 400, /byte query vectors/u);
    await assert.rejects(
      engine.indexDocument("rank-byte", "invalid-byte", { vectors: [[128, 0]] }),
      (error) => error.statusCode === 400 && /valid \[byte\] values/u.test(error.message),
    );

    await engine.createIndex("rank-bit", {
      mappings: { properties: { vectors: { type: "rank_vectors", element_type: "bit" } } },
    });
    await engine.indexDocument("rank-bit", "one", { vectors: [127, -127] });
    await engine.indexDocument("rank-bit", "two", { vectors: "ff00" });
    assert.equal(engine.getMappings("rank-bit")["rank-bit"].mappings.properties.vectors.dims, 16);
    const hamming = engine.search("rank-bit", {
      size: 2,
      query: { script_score: {
        query: { match_all: {} },
        script: { source: "maxSimInvHamming(params.query_vector, 'vectors')", params: { query_vector: ["7f81"] } },
      } },
    });
    assert.deepEqual(hamming.hits.hits.map(({ _id, _score }) => [_id, _score]), [["one", 1], ["two", 0.8125]]);

    const bitDot = engine.search("rank-bit", {
      size: 2,
      query: { script_score: {
        query: { match_all: {} },
        script: { source: "maxSimDotProduct(params.query_vector, 'vectors')", params: { query_vector: [[1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]] } },
      } },
    });
    assert.deepEqual(bitDot.hits.hits.map(({ _id, _score }) => [_id, _score]), [["one", 60], ["two", 36]]);

    await engine.indexDocument("rank-float", "missing", { title: "missing" });
    expectApiError(() => engine.search("rank-float", {
      query: { script_score: {
        query: { match_all: {} },
        script: { source: "maxSimDotProduct(params.query_vector, 'vectors')", params: { query_vector: [[1, 0]] } },
      } },
    }), 400, /doesn't have a value for a rank-vectors field/u);

    expectApiError(() => engine.search("rank-float", {
      query: { script: { script: {
        source: "maxSimDotProduct(params.query_vector, 'vectors')",
        params: { query_vector: [[1, 0]] },
      } } },
    }), 400, /only available in \[score\] context/u);
  } finally {
    await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("rank_vectors works through the Elasticsearch HTTP API", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-rank-vector-http-"));
  const server = await listenElasticsearchServer({
    dataPath,
    host: "127.0.0.1",
    port: 0,
    transportHost: "127.0.0.1",
    transportPort: 0,
    securityEnabled: false,
    httpTls: false,
    transportTls: false,
  });
  try {
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    const baseUrl = `http://127.0.0.1:${address.port}`;
    const trial = await httpJson(baseUrl, "/_license/start_trial?type=enterprise&acknowledge=true", "POST", {});
    assert.equal(trial.response.status, 200, JSON.stringify(trial.body));

    const created = await httpJson(baseUrl, "/rank-http", "PUT", {
      mappings: { properties: {
        title: { type: "keyword" },
        vectors: { type: "rank_vectors", dims: 2 },
      } },
    });
    assert.equal(created.response.status, 200, JSON.stringify(created.body));
    const indexed = await httpJson(baseUrl, "/rank-http/_doc/one?refresh=true", "PUT", {
      title: "one",
      vectors: [[1, 0], [0, 2]],
    });
    assert.ok([200, 201].includes(indexed.response.status), JSON.stringify(indexed.body));

    const searched = await httpJson(baseUrl, "/rank-http/_search", "POST", {
      fields: ["vectors"],
      query: { script_score: {
        query: { match_all: {} },
        script: { source: "maxSimDotProduct(params.query_vector, 'vectors')", params: { query_vector: [[1, 0], [0, 1]] } },
      } },
    });
    assert.equal(searched.response.status, 200, JSON.stringify(searched.body));
    assert.equal(searched.body.hits.hits[0]._score, 3);
    assert.deepEqual(searched.body.hits.hits[0]._source, { title: "one" });
    assert.deepEqual(searched.body.hits.hits[0].fields.vectors, [[[1, 0], [0, 2]]]);

    const fetched = await httpJson(baseUrl, "/rank-http/_doc/one", "GET");
    assert.equal(fetched.response.status, 200, JSON.stringify(fetched.body));
    assert.deepEqual(fetched.body._source, { title: "one" });
  } finally {
    await closeServer(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("rank_vectors are stored outside _source by default and rehydrated across recovery", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-rank-vector-storage-"));
  let engine = await ElasticsearchEngine.open(dataPath, "rank-vector-storage", undefined, join(dataPath, "config"));
  try {
    await engine.startTrialLicense(true, "enterprise");
    await engine.createIndex("rank-storage", {
      settings: { number_of_shards: 1, number_of_replicas: 0 },
      mappings: { properties: {
        title: { type: "keyword" },
        vectors: { type: "rank_vectors", dims: 2 },
      } },
    });
    await engine.indexDocument("rank-storage", "one", { title: "stored", vectors: [[0.333333333, 1]] });

    const persistedDocument = (event) => event.type === "put-document" && event.index === "rank-storage";
    const eventLines = (await readFile(join(dataPath, "translog", "events.jsonl"), "utf8"))
      .trim().split("\n").map((line) => JSON.parse(line));
    const loggedDocument = eventLines.find(persistedDocument).document;
    assert.deepEqual(loggedDocument.source, { title: "stored" });
    assert.deepEqual(loggedDocument.rankVectorValues.vectors.vectors, [[Math.fround(0.333333333), 1]]);

    const indexUuid = engine.getIndex("rank-storage").uuid;
    const shardPath = join(dataPath, "shards", Buffer.from(indexUuid).toString("hex"), "0");
    for (const filename of ["translog.jsonl", "history.jsonl"]) {
      const events = (await readFile(join(shardPath, filename), "utf8")).trim().split("\n")
        .map((line) => JSON.parse(line));
      const storedEvent = events.find(persistedDocument);
      assert.deepEqual(storedEvent.document.source, { title: "stored" });
      assert.ok(storedEvent.document.rankVectorValues.vectors.vectors.length > 0);
    }

    await assert.rejects(
      engine.putSettings("rank-storage", { "index.mapping.exclude_source_vectors": false }),
      /only be set at index creation/u,
    );
    await engine.createIndex("rank-source-retained", {
      settings: {
        number_of_shards: 1,
        number_of_replicas: 0,
        "index.mapping.exclude_source_vectors": false,
      },
      mappings: { properties: { vectors: { type: "rank_vectors", dims: 2 } } },
    });
    await engine.indexDocument("rank-source-retained", "one", { vectors: [[0.333333333, 1]] });
    const retainedDocument = eventLines.concat((await readFile(join(dataPath, "translog", "events.jsonl"), "utf8"))
      .trim().split("\n").map((line) => JSON.parse(line)))
      .find((event) => event.type === "put-document" && event.index === "rank-source-retained")?.document;
    assert.ok(retainedDocument?.source.vectors);
    assert.equal(retainedDocument?.rankVectorValues, undefined);
    assert.deepEqual(engine.getDocument("rank-source-retained", "one")._source.vectors, [[0.333333333, 1]]);

    await engine.flush("rank-storage");
    const snapshot = JSON.parse(await readFile(join(shardPath, "snapshot.json"), "utf8")).snapshot;
    assert.deepEqual(snapshot.documents[0].source, { title: "stored" });
    assert.deepEqual(snapshot.documents[0].rankVectorValues.vectors.vectors, [[Math.fround(0.333333333), 1]]);

    await engine.compactEventLog();
    const checkpointLines = (await readFile(join(dataPath, "translog", "events.jsonl"), "utf8"))
      .trim().split("\n").map((line) => JSON.parse(line));
    const checkpointDocument = checkpointLines.find((line) => line.document?.id === "one" && line.document?.rankVectorValues);
    assert.deepEqual(checkpointDocument.document.source, { title: "stored" });

    const expectedVector = Math.fround(0.333333333);
    await engine.close();
    engine = await ElasticsearchEngine.open(dataPath, "rank-vector-storage", undefined, join(dataPath, "config"));
    assert.deepEqual(engine.getDocument("rank-storage", "one")._source, { title: "stored" });
    assert.deepEqual(
      engine.getDocument("rank-storage", "one", undefined, { exclude_vectors: false })._source.vectors,
      [[expectedVector, 1]],
    );
    const topHits = engine.search("rank-storage", {
      size: 0,
      aggs: { documents: { top_hits: { size: 1, _source: { exclude_vectors: false } } } },
    });
    assert.deepEqual(topHits.aggregations.documents.hits.hits[0]._source.vectors, [[expectedVector, 1]]);
    const scored = engine.search("rank-storage", {
      size: 1,
      query: { script_score: {
        query: { match_all: {} },
        script: { source: "maxSimDotProduct(params.query_vector, 'vectors')", params: { query_vector: [[1, 0]] } },
      } },
    });
    assert.equal(scored.hits.hits[0]._score, expectedVector);
    assert.deepEqual(engine.getDocument("rank-source-retained", "one")._source.vectors, [[0.333333333, 1]]);
  } finally {
    await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});
