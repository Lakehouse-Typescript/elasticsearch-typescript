import assert from "node:assert/strict";
import test from "node:test";

import { createInvertedIndex, indexDocument } from "../dist/core/inverted-index.js";
import { searchIndices } from "../dist/core/query.js";

function shards(count = 240) {
  const metadata = {
    name: "events", settings: { "index.number_of_shards": 3 }, aliases: {},
    mappings: { properties: { rank: { type: "integer" }, kind: { type: "keyword" }, seq: { type: "integer" } } },
  };
  const states = Array.from({ length: 3 }, (_, shardId) => ({
    metadata, shardId, documents: new Map(), invertedIndex: createInvertedIndex(),
  }));
  for (let seq = 0; seq < count; seq++) {
    const state = states[seq % 3];
    const id = String(seq);
    const source = { seq, kind: seq === 0 ? "best" : seq % 4 ? "ok" : "low", ...(seq % 7 ? { rank: (seq * 17) % 13 } : {}) };
    state.documents.set(id, { id, source, version: 1, primaryTerm: 1, seqNo: seq, indexedAt: "" });
    indexDocument(state.invertedIndex, id, source, metadata.mappings);
  }
  return states;
}

test("small search windows match a full sort across shards, ties, missing values and offsets", () => {
  const states = shards();
  const search = (request) => searchIndices(states, request).hits;
  for (const sort of [undefined, ["rank"], [{ rank: { order: "desc", missing: "_first" } }, "seq"]]) {
    const all = search({ sort, size: 240 });
    for (const from of [0, 5, 21]) {
      const page = search({ sort, from, size: 7 });
      assert.deepEqual(page.hits, all.hits.slice(from, from + 7));
      assert.deepEqual(page.total, { value: 240, relation: "eq" });
      assert.equal(page.max_score, 1);
    }
  }
});

test("min_score applies before totals and tracked max_score includes hits before search_after", () => {
  const states = shards();
  const query = { bool: { should: [
    { term: { kind: { value: "best", boost: 9 } } },
    { term: { kind: { value: "ok", boost: 2 } } },
    { term: { kind: "low" } },
  ] } };
  const search = (options) => searchIndices(states, {
    query, min_score: 2, sort: ["seq"], track_scores: true, size: 4, ...options,
  }).hits;
  const page = search({ search_after: [19] });
  assert.deepEqual(page.hits.map((hit) => hit._id), ["21", "22", "23", "25"]);
  assert.deepEqual(page.total, { value: 181, relation: "eq" });
  assert.equal(page.max_score, 9);
  assert.equal(search({ search_after: [19], track_scores: false }).max_score, 2);
  assert.deepEqual(search({ search_after: [239], track_total_hits: 12 }), {
    total: { value: 12, relation: "gte" }, max_score: 9, hits: [],
  });
  assert.deepEqual(search({ size: 0, sort: undefined }), { total: page.total, max_score: null, hits: [] });
  assert.deepEqual(search({ min_score: 10 }), { total: { value: 0, relation: "eq" }, max_score: null, hits: [] });
});

test("an explicit match_all count reads shard sizes without visiting documents", () => {
  const states = shards();
  for (const { documents } of states) {
    documents.keys = documents.values = () => assert.fail("count scanned documents");
  }
  const result = searchIndices(states, { query: { match_all: {} }, size: 0 });
  assert.deepEqual(result.hits, { total: { value: 240, relation: "eq" }, max_score: null, hits: [] });
});

test("a zero-sized window still validates sort values", () => {
  const states = shards();
  assert.throws(() => searchIndices(states, {
    size: 0, sort: [{ _script: { type: "unknown", script: "return 1" } }],
  }), /requires a \[type\]/);
});

test("selective queries use the full-sort order when few hits qualify for the page", () => {
  const [state] = shards(0);
  for (const [seq, rank] of [2, 10, null, 12, 13].entries()) {
    const id = String(seq);
    const source = rank === null ? {} : { rank };
    state.documents.set(id, { id, source, version: 1, primaryTerm: 1, seqNo: seq, indexedAt: "" });
    indexDocument(state.invertedIndex, id, source, state.metadata.mappings);
  }
  const request = {
    query: { ids: { values: ["0", "1", "2"] } },
    sort: [{ rank: { order: "asc", missing: "11" } }],
  };
  const all = searchIndices([state], { ...request, size: 5 }).hits;
  const first = searchIndices([state], { ...request, size: 1 }).hits;
  assert.equal(all.hits[0]._id, "0");
  assert.deepEqual(first.hits, all.hits.slice(0, 1));
  assert.deepEqual(first.total, { value: 3, relation: "eq" });
});

test("PIT pages preserve every hit across the heap and full-sort boundary", () => {
  const states = shards();
  const request = { pit: { id: "snapshot" }, sort: ["rank"] };
  const all = searchIndices(states, { ...request, size: 240 }).hits;
  const collected = [];
  for (let from = 0; from <= 240; from += 10) {
    const page = searchIndices(states, { ...request, size: 10, search_after: collected.at(-1)?.sort }).hits;
    assert.deepEqual(page.total, all.total);
    assert.deepEqual(page.hits, all.hits.slice(from, from + 10));
    collected.push(...page.hits);
  }
  assert.deepEqual(collected, all.hits);
});

test("aggregations see all matches before post_filter limits the hits", () => {
  const states = shards();
  const result = searchIndices(states, {
    size: 1,
    sort: ["seq"],
    post_filter: { term: { kind: "low" } },
    aggs: { count: { value_count: { field: "seq" } } },
  });
  assert.equal(result.aggregations.count.value, 240);
  assert.deepEqual(result.hits.total, { value: 59, relation: "eq" });
  assert.deepEqual(result.hits.hits.map((hit) => hit._id), ["4"]);
});
