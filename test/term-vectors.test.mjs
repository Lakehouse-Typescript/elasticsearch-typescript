import assert from "node:assert/strict";
import test from "node:test";
import { Client } from "@elastic/elasticsearch";
import { createElasticsearchTestServer } from "../dist/testing/index.js";
import { buildTermVectors } from "../dist/core/termvectors.js";

const settings = {
  analysis: {
    analyzer: {
      clean: { type: "custom", tokenizer: "standard", filter: ["lowercase", "stops"], position_increment_gap: 4 },
    },
    filter: { stops: { type: "stop", stopwords: ["the"] } },
  },
};
const mappings = {
  properties: {
    body: { type: "text", analyzer: "clean", position_increment_gap: 7 },
    title: { type: "text", analyzer: "clean" },
    tag: { type: "keyword" },
  },
};

test("official client exports array gaps, stop word holes and UTF-16 offsets across term vector APIs", async (t) => {
  const server = await createElasticsearchTestServer();
  const client = new Client({ node: server.url });
  t.after(async () => { await client.close(); await server.close(); });
  const index = "articles";
  await client.indices.create({ index, mappings, settings });
  const response = await client.bulk({
    index,
    refresh: true,
    operations: [
      { index: { _id: "one" } },
      { body: ["red the star the", "fox red"], title: ["red", "", "the", "fox"], tag: "__proto__" },
      { index: { _id: "two" } },
      { body: "red fox" },
    ],
  });
  assert.equal(response.errors, false);

  const batch = await client.mtermvectors({
    index, ids: ["one", "two", "missing"], fields: ["body", "title", "tag"],
    positions: true, offsets: true, field_statistics: false, term_statistics: false,
  });
  assert.deepEqual(batch.docs.map((item) => item.found), [true, true, false]);
  const fields = batch.docs[0].term_vectors;
  assert.deepEqual(fields.body, { terms: {
    red: { term_freq: 2, tokens: [
      { position: 0, start_offset: 0, end_offset: 3 },
      { position: 12, start_offset: 21, end_offset: 24 },
    ] },
    star: { term_freq: 1, tokens: [{ position: 2, start_offset: 8, end_offset: 12 }] },
    fox: { term_freq: 1, tokens: [{ position: 11, start_offset: 17, end_offset: 20 }] },
  } });
  assert.deepEqual(fields.title.terms.fox.tokens, [{ position: 14, start_offset: 9, end_offset: 12 }]);
  assert.equal(Object.hasOwn(fields.tag.terms, "__proto__"), true);

  const single = await client.termvectors({
    index, id: "one", fields: ["body"], term_statistics: true, offsets: false, positions: false,
  });
  assert.deepEqual(single.term_vectors.body.field_statistics, { doc_count: 2, sum_doc_freq: 5, sum_ttf: 6 });
  assert.deepEqual(single.term_vectors.body.terms.red, { term_freq: 2, doc_freq: 2, ttf: 3 });

  const artificial = await client.termvectors({
    index, doc: { body: ["𐐀 the", "red"] }, fields: ["body"], field_statistics: false,
  });
  assert.deepEqual(artificial.term_vectors.body.terms.red.tokens, [{ position: 9, start_offset: 7, end_offset: 10 }]);

  const shared = await client.transport.request({
    method: "POST", path: "/articles/_mtermvectors",
    body: {
      parameters: { fields: ["body"], offsets: false, field_statistics: false },
      docs: [{ _id: "one" }, { _id: "two", offsets: true }],
    },
  });
  assert.deepEqual(Object.keys(shared.docs[0].term_vectors), ["body"]);
  assert.deepEqual(shared.docs[0].term_vectors.body.terms.fox.tokens, [{ position: 11 }]);
  assert.deepEqual(shared.docs[1].term_vectors.body.terms.fox.tokens, [{ position: 1, start_offset: 4, end_offset: 7 }]);

  for (const [max_gaps, expected] of [[7, []], [8, ["one"]]]) {
    const search = await client.search({
      index, query: { intervals: { body: { match: { query: "star fox", ordered: true, max_gaps } } } },
    });
    assert.deepEqual(search.hits.hits.map((hit) => hit._id), expected);
  }
});

test("position-only requests leave the shard untouched and filters still consult its statistics", () => {
  let scans = 0;
  const documents = { *[Symbol.iterator]() {
    scans += 1;
    yield { source: { body: "red fox" } };
    yield { source: { body: "red star" } };
  } };
  const options = { fields: ["body"], field_statistics: false, offsets: false };
  const vectors = (extra) => buildTermVectors({ body: "red fox" }, documents, { mappings, settings }, { ...options, ...extra });
  assert.deepEqual(vectors().body.terms.fox.tokens, [{ position: 1 }]);
  assert.equal(scans, 0);
  assert.deepEqual(Object.keys(vectors({ filter: { min_doc_freq: 2 } }).body.terms), ["red"]);
  assert.equal(scans, 1);
  assert.equal(vectors({ term_statistics: true }).body.terms.red.doc_freq, 2);
  assert.equal(scans, 2);
});
