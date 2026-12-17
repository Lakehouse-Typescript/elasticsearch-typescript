import assert from "node:assert/strict";
import test from "node:test";

import { searchIndices } from "../dist/core/query.js";
import { createInvertedIndex } from "../dist/core/inverted-index.js";

const mappings = { properties: { tag: { type: "keyword" } } };
const metadata = {
  name: "restored-keywords",
  settings: { "index.number_of_shards": 1 },
  mappings,
  aliases: {},
};

function document(id, sourceTag, docValues, seqNo) {
  return {
    id,
    source: { tag: sourceTag },
    docValues,
    version: 1,
    seqNo,
    primaryTerm: 1,
    indexedAt: "2026-01-01T00:00:00.000Z",
  };
}

function searchState(documents) {
  return {
    metadata,
    shardId: 0,
    documents: new Map(documents.map((entry) => [entry.id, entry])),
    invertedIndex: createInvertedIndex(),
  };
}

test("restored keyword DocValues drive sorting, docvalue_fields, and terms aggregations", () => {
  const documents = [
    document("source-z", "zeta", { tag: ["alpha"] }, 0),
    document("source-a", "alpha", { tag: ["zeta"] }, 1),
    document("source-list", ["delta", "gamma"], { tag: ["beta", "gamma"] }, 2),
    document("source-ignored", "ignored-above-limit", {}, 3),
  ];
  const result = searchIndices([searchState(documents)], {
    query: { match_all: {} },
    size: 10,
    sort: [{ tag: "asc" }],
    docvalue_fields: ["tag"],
    aggs: { tags: { terms: { field: "tag", order: { _key: "asc" } } } },
  });

  assert.deepEqual(result.hits.hits.map(({ _id, sort, fields }) => ({ _id, sort, fields })), [
    { _id: "source-z", sort: ["alpha"], fields: { tag: ["alpha"] } },
    { _id: "source-list", sort: ["beta"], fields: { tag: ["beta", "gamma"] } },
    { _id: "source-a", sort: ["zeta"], fields: { tag: ["zeta"] } },
    { _id: "source-ignored", sort: [null], fields: { tag: [] } },
  ]);
  assert.deepEqual(result.aggregations.tags.buckets.map(({ key, doc_count }) => ({ key, doc_count })), [
    { key: "alpha", doc_count: 1 },
    { key: "beta", doc_count: 1 },
    { key: "gamma", doc_count: 1 },
    { key: "zeta", doc_count: 1 },
  ]);
});

test("ordinary fields continue reading source and nested aggregations retain nested source scope", () => {
  const ordinaryDocument = {
    id: "ordinary",
    source: { tag: "source-value" },
    version: 1,
    seqNo: 0,
    primaryTerm: 1,
    indexedAt: "2026-01-01T00:00:00.000Z",
  };
  const ordinary = searchIndices([searchState([ordinaryDocument])], {
    query: { match_all: {} },
    fields: ["tag"],
    sort: [{ tag: "asc" }],
  });
  assert.deepEqual(ordinary.hits.hits[0]?.sort, ["source-value"]);
  assert.deepEqual(ordinary.hits.hits[0]?.fields, { tag: ["source-value"] });

  const nestedMappings = { properties: {
    children: { type: "nested", properties: { tag: { type: "keyword" } } },
  } };
  const nestedMetadata = { ...metadata, name: "restored-nested", mappings: nestedMappings };
  const nestedDocument = {
    ...ordinaryDocument,
    id: "nested",
    source: { children: [{ tag: "nested-source" }] },
    docValues: { "children.tag": ["root-docvalue"] },
  };
  const nestedResult = searchIndices([{
    ...searchState([nestedDocument]),
    metadata: nestedMetadata,
  }], {
    query: { match_all: {} },
    aggs: {
      children: {
        nested: { path: "children" },
        aggs: { tags: { terms: { field: "children.tag" } } },
      },
    },
  });
  assert.deepEqual(nestedResult.aggregations.children.tags.buckets.map(({ key }) => key), ["nested-source"]);
});
