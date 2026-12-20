import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";

async function close(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

async function request(baseUrl, path, method, body) {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: { "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  return { status: response.status, body: await response.json(), headers: response.headers };
}

function rowsByColumn(result) {
  return result.values.map((values) => Object.fromEntries(result.columns.map((column, position) => [column.name, values[position]])));
}

test("ES|QL SCORE returns indexed full-text scores and runtime text scores", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-score-"));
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
    const created = await request(baseUrl, "/score-items", "PUT", {
      mappings: { properties: {
        book_id: { type: "keyword" },
        title: { type: "text" },
        embedding: { type: "dense_vector", dims: 2, similarity: "cosine" },
      } },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));
    for (const [id, title, embedding] of [
      ["1", "Ring journey", [1, 0]],
      ["2", "ring ring", [0, 1]],
      ["3", "Long road", [-1, 0]],
    ]) {
      const indexed = await request(baseUrl, `/score-items/_doc/${id}?refresh=true`, "PUT", { book_id: id, title, embedding });
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    const indexMetadata = await request(baseUrl, "/_query", "POST", {
      query: "FROM score-items METADATA _source, _index_mode | SORT book_id | LIMIT 1 | KEEP _source, _index_mode",
      drop_null_columns: false,
    });
    assert.equal(indexMetadata.status, 200, JSON.stringify(indexMetadata.body));
    assert.deepEqual(indexMetadata.body.columns, [
      { name: "_source", type: "_source" },
      { name: "_index_mode", type: "keyword" },
    ]);
    assert.deepEqual(indexMetadata.body.values, [[
      { book_id: "1", title: "Ring journey" },
      "standard",
    ]]);

    const expectedSearch = await request(baseUrl, "/score-items/_search", "POST", {
      query: { match: { title: { query: "ring", lenient: true } } },
      size: 10,
      track_total_hits: true,
    });
    assert.equal(expectedSearch.status, 200, JSON.stringify(expectedSearch.body));
    const expectedScores = new Map(expectedSearch.body.hits.hits.map((hit) => [hit._source.book_id, hit._score]));

    const scored = await request(baseUrl, "/_query", "POST", {
      query: 'FROM score-items | EVAL title_score=SCORE(MATCH(title, "ring")) | KEEP book_id, title_score | SORT book_id',
      drop_null_columns: false,
    });
    assert.equal(scored.status, 200, JSON.stringify(scored.body));
    const scoredRows = rowsByColumn(scored.body);
    assert.deepEqual(scoredRows.map(({ book_id }) => book_id), ["1", "2", "3"]);
    for (const row of scoredRows) assert.equal(row.title_score, expectedScores.get(row.book_id) ?? 0);

    const combined = await request(baseUrl, "/_query", "POST", {
      query: 'FROM score-items | EVAL title_score=SCORE(MATCH(title, "ring") OR MATCH(title, "journey")) | KEEP book_id, title_score | SORT book_id',
      drop_null_columns: false,
    });
    assert.equal(combined.status, 200, JSON.stringify(combined.body));
    const journeySearch = await request(baseUrl, "/score-items/_search", "POST", {
      query: { match: { title: { query: "journey", lenient: true } } },
      size: 10,
      track_total_hits: true,
    });
    assert.equal(journeySearch.status, 200, JSON.stringify(journeySearch.body));
    const journeyScores = new Map(journeySearch.body.hits.hits.map((hit) => [hit._source.book_id, hit._score]));
    assert.deepEqual(rowsByColumn(combined.body).map(({ title_score }) => title_score), [
      (expectedScores.get("1") ?? 0) + (journeyScores.get("1") ?? 0),
      expectedScores.get("2") ?? 0,
      0,
    ]);

    for (const [name, expression, searchQuery] of [
      ["phrase", 'MATCH_PHRASE(title, "ring journey")', { match_phrase: { title: "ring journey" } }],
      ["query string", 'QSTR("title:ring")', { query_string: { query: "title:ring" } }],
      ["KQL", 'KQL("title:ring")', { match: { title: { query: "ring", operator: "and" } } }],
    ]) {
      const expected = await request(baseUrl, "/score-items/_search", "POST", {
        query: searchQuery,
        size: 10,
        track_total_hits: true,
      });
      assert.equal(expected.status, 200, `${name}: ${JSON.stringify(expected.body)}`);
      const expectedById = new Map(expected.body.hits.hits.map((hit) => [hit._source.book_id, hit._score]));
      const result = await request(baseUrl, "/_query", "POST", {
        query: `FROM score-items | EVAL score=SCORE(${expression}) | KEEP book_id, score | SORT book_id`,
        drop_null_columns: false,
      });
      assert.equal(result.status, 200, `${name}: ${JSON.stringify(result.body)}`);
      for (const row of rowsByColumn(result.body)) assert.equal(row.score, expectedById.get(row.book_id) ?? 0, name);
    }

    const expectedKnn = await request(baseUrl, "/score-items/_search", "POST", {
      knn: { field: "embedding", query_vector: [1, 0], k: 2, num_candidates: 4 },
      size: 2,
    });
    assert.equal(expectedKnn.status, 200, JSON.stringify(expectedKnn.body));
    const expectedKnnById = new Map(expectedKnn.body.hits.hits.map((hit) => [hit._source.book_id, hit._score]));
    const knnScored = await request(baseUrl, "/_query", "POST", {
      query: 'FROM score-items | EVAL vector_score=SCORE(KNN(embedding, [1, 0], {"k":2})) | KEEP book_id, vector_score | SORT book_id',
      drop_null_columns: false,
    });
    assert.equal(knnScored.status, 200, JSON.stringify(knnScored.body));
    for (const row of rowsByColumn(knnScored.body)) assert.equal(row.vector_score, expectedKnnById.get(row.book_id) ?? 0);

    const runtimeKnnScored = await request(baseUrl, "/_query", "POST", {
      query: 'FROM score-items | EVAL runtime_embedding=embedding | EVAL vector_score=SCORE(KNN(runtime_embedding, [1, 0], {"k":1})) | KEEP book_id, vector_score | SORT book_id',
      drop_null_columns: false,
    });
    assert.equal(runtimeKnnScored.status, 200, JSON.stringify(runtimeKnnScored.body));
    assert.deepEqual(rowsByColumn(runtimeKnnScored.body), [
      { book_id: "1", vector_score: 1 },
      { book_id: "2", vector_score: 0.5 },
      { book_id: "3", vector_score: 0 },
    ]);

    const runtimeKnnFiltered = await request(baseUrl, "/_query", "POST", {
      query: 'FROM score-items | EVAL runtime_embedding=embedding | WHERE KNN(runtime_embedding, [1, 0], {"k":1}) | KEEP book_id | SORT book_id',
      drop_null_columns: false,
    });
    assert.equal(runtimeKnnFiltered.status, 200, JSON.stringify(runtimeKnnFiltered.body));
    assert.deepEqual(rowsByColumn(runtimeKnnFiltered.body), [
      { book_id: "1" },
      { book_id: "2" },
      { book_id: "3" },
    ]);

    const dimensionWarnings = await request(baseUrl, "/_query", "POST", {
      query: 'FROM score-items | EVAL runtime_embedding=CASE(book_id=="3", TO_DENSE_VECTOR([1]), embedding) | WHERE KNN(runtime_embedding, [1, 0], {"similarity_function":"cosine"}) | KEEP book_id | SORT book_id',
      drop_null_columns: false,
    });
    assert.equal(dimensionWarnings.status, 200, JSON.stringify(dimensionWarnings.body));
    assert.deepEqual(rowsByColumn(dimensionWarnings.body), [{ book_id: "1" }, { book_id: "2" }]);
    const dimensionWarningHeader = dimensionWarnings.headers.get("warning") ?? "";
    assert.ok(dimensionWarningHeader.includes("[KNN]") && dimensionWarningHeader.includes("different dimensions"), dimensionWarningHeader);

    const dotProductWarnings = await request(baseUrl, "/_query", "POST", {
      query: 'FROM score-items | EVAL runtime_embedding=CASE(book_id=="3", TO_DENSE_VECTOR([1, 1]), embedding) | WHERE KNN(runtime_embedding, [1, 0], {"similarity_function":"dot_product"}) | KEEP book_id | SORT book_id',
      drop_null_columns: false,
    });
    assert.equal(dotProductWarnings.status, 200, JSON.stringify(dotProductWarnings.body));
    assert.deepEqual(rowsByColumn(dotProductWarnings.body), [{ book_id: "1" }, { book_id: "2" }]);
    const dotProductWarningHeader = dotProductWarnings.headers.get("warning") ?? "";
    assert.ok(dotProductWarningHeader.includes("[KNN]") && dotProductWarningHeader.includes("non-unit vectors"), dotProductWarningHeader);

    const runtime = await request(baseUrl, "/_query", "POST", {
      query: 'ROW title="ring ring" | EVAL title_score=SCORE(MATCH(title, "ring ring"))',
      drop_null_columns: false,
    });
    assert.equal(runtime.status, 200, JSON.stringify(runtime.body));
    assert.equal(runtime.body.values[0][1], 2);

    const invalid = await request(baseUrl, "/_query", "POST", {
      query: "FROM score-items | EVAL title_score=SCORE(title)",
      drop_null_columns: false,
    });
    assert.equal(invalid.status, 400, JSON.stringify(invalid.body));
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
