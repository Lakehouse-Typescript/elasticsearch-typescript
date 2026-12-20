import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";

async function request(baseUrl, path, body, method = "POST") {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });
  return { status: response.status, body: await response.json() };
}

async function closeServer(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

async function startServer(t) {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-painless-execute-"));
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
  t.after(async () => {
    await closeServer(server);
    await rm(dataPath, { recursive: true, force: true });
  });
  return `http://127.0.0.1:${server.address().port}`;
}

test("Painless execute endpoint accepts the Elasticsearch 9.6 contexts", async (t) => {
  const baseUrl = await startServer(t);
  const trial = await request(baseUrl, "/_license/start_trial?type=enterprise&acknowledge=true", {});
  assert.equal(trial.status, 200, JSON.stringify(trial.body));
  const index = await request(baseUrl, "/events", {
    settings: {
      number_of_replicas: 0,
      analysis: {
        normalizer: {
          fold_lower: { type: "custom", filter: ["lowercase", "asciifolding"] },
        },
        analyzer: {
          english_stop: { type: "custom", tokenizer: "standard", filter: ["lowercase", "english_stop"] },
          two_words: { type: "custom", tokenizer: "standard", filter: ["two_words"] },
          stop_then_limit: { type: "custom", tokenizer: "standard", filter: ["english_stop", "two_words"] },
          limit_then_stop: { type: "custom", tokenizer: "standard", filter: ["two_words", "english_stop"] },
        },
        filter: {
          english_stop: { type: "stop", stopwords: ["the"] },
          two_words: { type: "limit", max_token_count: 2 },
        },
      },
    },
    mappings: {
      properties: {
        score: { type: "integer" },
        ratio: { type: "double" },
        active: { type: "boolean" },
        ip: { type: "ip" },
        tag: { type: "keyword" },
        tags: { type: "keyword" },
        normalized_tags: { type: "keyword", normalizer: "lowercase" },
        folded_tag: { type: "keyword", normalizer: "fold_lower" },
        created: { type: "date" },
        precise: { type: "date_nanos" },
        point: { type: "geo_point" },
        shape: { type: "geo_shape" },
        vectors: { type: "rank_vectors", dims: 2 },
        optional: { type: "keyword" },
        ignored: { type: "keyword", doc_values: false },
        title: { type: "text" },
        body: { type: "text", fielddata: true },
        token_length: { type: "token_count", analyzer: "standard" },
        stop_positions: { type: "token_count", analyzer: "english_stop" },
        stop_words_removed: { type: "token_count", analyzer: "english_stop", enable_position_increments: false },
        trailing_positions: { type: "token_count", analyzer: "english_stop" },
        trailing_words_removed: { type: "token_count", analyzer: "english_stop", enable_position_increments: false },
        nullable_length: { type: "token_count", analyzer: "standard", null_value: 7 },
        multiple_lengths: { type: "token_count", analyzer: "standard" },
        hidden_length: { type: "token_count", analyzer: "standard", doc_values: false },
        limited_positions: { type: "token_count", analyzer: "two_words" },
        stop_before_limit_positions: { type: "token_count", analyzer: "stop_then_limit" },
        limit_before_stop_positions: { type: "token_count", analyzer: "limit_then_stop" },
        limit_before_stop_without_positions: { type: "token_count", analyzer: "limit_then_stop", enable_position_increments: false },
        exact_limit_terminal_positions: { type: "token_count", analyzer: "stop_then_limit" },
      },
      runtime: {
        computed: { type: "long", script: { source: "emit(doc['score'].value * 2);" } },
      },
    },
  }, "PUT");
  assert.equal(index.status, 200, JSON.stringify(index.body));

  const contextSetup = {
    index: "events",
    document: {
      score: "7",
      ratio: 1.25,
      active: "true",
      ip: "2001:db8::1",
      tag: "ready",
      tags: ["zulu", "alpha", "alpha"],
      normalized_tags: ["Alpha", "alpha"],
      folded_tag: "BÀR",
      created: "2026-01-02T03:04:05.000Z",
      precise: ["2026-01-02T03:04:05.123456789Z", "2026-01-02T03:04:05.123456788Z"],
      point: { lat: 51.5, lon: -0.1 },
      shape: "POINT (2 3)",
      vectors: [[1, 0], [0, 2]],
      ignored: "not in doc values",
      title: "not in doc values",
      body: "The quick brown fox Écho",
      token_length: "The quick brown fox",
      stop_positions: "The quick brown fox",
      stop_words_removed: "The quick brown fox",
      trailing_positions: "quick the",
      trailing_words_removed: "quick the",
      nullable_length: null,
      multiple_lengths: ["one two", "one"],
      hidden_length: "hidden value",
      limited_positions: "one two three four",
      stop_before_limit_positions: "the one two three",
      limit_before_stop_positions: "the one two three",
      limit_before_stop_without_positions: "the one two three",
      exact_limit_terminal_positions: "one two the",
      unmapped: "not in the index mapping",
    },
  };
  const execute = (context, source, extra = {}) => request(baseUrl, "/_scripts/painless/_execute", {
    script: { source },
    context,
    context_setup: contextSetup,
    ...extra,
  });

  const testContext = await request(baseUrl, "/_scripts/painless/_execute", {
    script: { source: "params.answer", params: { answer: 42 } },
  });
  assert.equal(testContext.status, 200, JSON.stringify(testContext.body));
  assert.equal(testContext.body.result, "42");

  const listView = await request(baseUrl, "/_scripts/painless/_execute", {
    script: { source: "def list = new ArrayList([1, 2, 3]); def view = list.subList(1, 3); view.add(1, 9); return [list, view];" },
  });
  assert.equal(listView.status, 200, JSON.stringify(listView.body));
  assert.equal(listView.body.result, "[[1, 2, 9, 3], [2, 9, 3]]");

  const expectedDateMillis = Date.parse(contextSetup.document.created);
  const fieldAccess = await execute(
    "filter",
    `doc['score'].value == 7 && doc['ratio'].value == 1.25 && doc['active'].value && doc['ip'].value == '2001:db8::1' && doc['tags'].size() == 2 && doc['tags'].get(0) == 'alpha' && doc['normalized_tags'].size() == 1 && doc['normalized_tags'].value == 'alpha' && doc['folded_tag'].value == 'bar' && doc['body'].size() == 5 && doc['body'].get(0) == 'brown' && doc['body'].get(1) == 'fox' && doc['created'].value.toEpochMilli() == ${expectedDateMillis} && doc['point'].value.getLat() == 51.5 && doc['point'].value.getLon() == -0.1 && doc['shape'].getBoundingBox().topLeft().getLat() == 3 && doc['computed'].value == 14 && doc['token_length'].value == 4 && doc['stop_positions'].value == 4 && doc['stop_words_removed'].value == 3 && doc['trailing_positions'].value == 2 && doc['trailing_words_removed'].value == 1 && doc['nullable_length'].value == 7 && doc['multiple_lengths'].size() == 2 && doc['multiple_lengths'].get(0) == 1 && doc['multiple_lengths'].get(1) == 2 && doc['limited_positions'].value == 2 && doc['stop_before_limit_positions'].value == 3 && doc['limit_before_stop_positions'].value == 2 && doc['limit_before_stop_without_positions'].value == 1 && doc['exact_limit_terminal_positions'].value == 2 && doc['optional'].size() == 0 && !doc.containsKey('ignored') && !doc.containsKey('title') && !doc.containsKey('hidden_length') && !doc.containsKey('unmapped')`,
  );
  assert.equal(fieldAccess.status, 200, JSON.stringify(fieldAccess.body));
  assert.equal(fieldAccess.body.result, true);

  const firstDocument = await request(baseUrl, "/events/_doc/1?refresh=true", {
    score: 1,
    token_length: "The quick brown fox",
    stop_positions: "The quick brown fox",
    stop_words_removed: "The quick brown fox",
    trailing_positions: "quick the",
    trailing_words_removed: "quick the",
    nullable_length: null,
    multiple_lengths: ["one two", "one"],
    hidden_length: "hidden value",
  }, "PUT");
  assert.equal(firstDocument.status, 201, JSON.stringify(firstDocument.body));
  const secondDocument = await request(baseUrl, "/events/_doc/2?refresh=true", {
    score: 2,
    token_length: "quick fox",
    stop_positions: "quick fox",
    stop_words_removed: "quick fox",
    trailing_positions: "quick fox",
    trailing_words_removed: "quick fox",
    nullable_length: 1,
    multiple_lengths: ["one two three"],
    hidden_length: "visible to indexed queries",
  }, "PUT");
  assert.equal(secondDocument.status, 201, JSON.stringify(secondDocument.body));

  const term = await request(baseUrl, "/events/_search", { query: { term: { token_length: 4 } } });
  assert.equal(term.status, 200, JSON.stringify(term.body));
  assert.equal(term.body.hits.total.value, 1);
  assert.equal(term.body.hits.hits[0]._id, "1");
  assert.equal(term.body.hits.hits[0]._source.token_length, "The quick brown fox");

  const range = await request(baseUrl, "/events/_search", {
    query: { range: { token_length: { gte: 2, lte: 2 } } },
  });
  assert.equal(range.status, 200, JSON.stringify(range.body));
  assert.equal(range.body.hits.total.value, 1);
  assert.equal(range.body.hits.hits[0]._id, "2");

  const sortedAndAggregated = await request(baseUrl, "/events/_search", {
    size: 2,
    sort: [{ token_length: "asc" }],
    aggs: {
      lengths: { terms: { field: "token_length", size: 10 } },
      average_length: { avg: { field: "token_length" } },
    },
  });
  assert.equal(sortedAndAggregated.status, 200, JSON.stringify(sortedAndAggregated.body));
  assert.deepEqual(sortedAndAggregated.body.hits.hits.map((hit) => [hit._id, hit.sort[0]]), [["2", 2], ["1", 4]]);
  assert.deepEqual(sortedAndAggregated.body.aggregations.lengths.buckets.map((bucket) => [bucket.key, bucket.doc_count]), [[2, 1], [4, 1]]);
  assert.equal(sortedAndAggregated.body.aggregations.average_length.value, 3);

  const missingAnalyzer = await request(baseUrl, "/invalid-token-count", {
    mappings: { properties: { words: { type: "token_count" } } },
  }, "PUT");
  assert.equal(missingAnalyzer.status, 400, JSON.stringify(missingAnalyzer.body));
  assert.match(missingAnalyzer.body.error.reason, /Analyzer must be set for field \[words\]/u);

  const dateNanos = await execute(
    "filter",
    "doc['precise'].size() == 2 && doc['precise'].value.nano == 123456788 && doc['precise'].get(1).getNano() == 123456789 && doc['precise'].get(1).toEpochMilli() == 1767323045123 && doc['precise'].get(1).toEpochSecond() == 1767323045 && doc['precise'].get(1).toString() == '2026-01-02T03:04:05.123456789Z'",
  );
  assert.equal(dateNanos.status, 200, JSON.stringify(dateNanos.body));
  assert.equal(dateNanos.body.result, true);

  const score = await execute("score", "doc['score'].value * _score", { context_setup: { ...contextSetup, query: { match_all: { boost: 2 } } } });
  assert.equal(score.status, 200, JSON.stringify(score.body));
  assert.equal(score.body.result, 14);

  const exactLong = await fetch(`${baseUrl}/_scripts/painless/_execute`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      script: { source: "emit(new Random(0L).nextLong());" },
      context: "long_field",
      context_setup: contextSetup,
    }),
  });
  assert.equal(exactLong.status, 200);
  assert.equal(await exactLong.text(), '{"result":[-4962768465676381896]}');

  const vectorScore = await request(baseUrl, "/_scripts/painless/_execute", {
    script: {
      source: "maxSimDotProduct(params.query_vector, 'vectors')",
      params: { query_vector: [[1, 0], [0, 1]] },
    },
    context: "score",
    context_setup: { ...contextSetup, query: { match_all: {} } },
  });
  assert.equal(vectorScore.status, 200, JSON.stringify(vectorScore.body));
  assert.equal(vectorScore.body.result, 3);

  const contexts = [
    ["boolean_field", "emit(doc['active'].value);", [true]],
    ["date_field", "emit(doc['created'].value.toEpochMilli());", ["2026-01-02T03:04:05.000Z"]],
    ["double_field", "emit(doc['ratio'].value);", [1.25]],
    ["geo_point_field", "emit(doc['point'].value.getLat(), doc['point'].value.getLon());", [{ type: "Point", coordinates: [-0.1, 51.5] }]],
    ["ip_field", "emit(doc['ip'].value);", ["2001:db8::1"]],
    ["keyword_field", "emit(doc['tag'].value);", ["ready"]],
    ["long_field", "emit(doc['score'].value);", [7]],
    ["long_field", "emit(doc['token_length'].value);", [4]],
    ["composite_field", "emit('score', doc['score'].value);", { score: [7] }],
  ];
  for (const [context, source, result] of contexts) {
    const response = await execute(context, source);
    assert.equal(response.status, 200, `${context}: ${JSON.stringify(response.body)}`);
    assert.deepEqual(response.body.result, result, context);
  }
});

test("Painless execute endpoint rejects contexts outside the 9.6 API", async (t) => {
  const baseUrl = await startServer(t);
  for (const context of ["aggs", "update", "bucket_script", "bucket_selector", "geometry_field"]) {
    const response = await request(baseUrl, "/_scripts/painless/_execute", {
      script: { source: "return true;" },
      context,
    });
    assert.equal(response.status, 400, context);
    assert.match(response.body.error.reason, new RegExp(`unsupported Painless execution context \\[${context}\\]`, "u"));
  }
});
