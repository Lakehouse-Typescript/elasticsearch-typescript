import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { ElasticsearchEngine } from "../dist/core/engine.js";
import { createInvertedIndex, hasIndexedFieldOverlap, indexDocument } from "../dist/core/inverted-index.js";

test("inferred fields overlap indexed fields and their ancestors or descendants", () => {
  const index = createInvertedIndex();
  indexDocument(index, "one", { profile: { name: "Ada" }, status: "active" });
  assert.equal(hasIndexedFieldOverlap(index, ["new_field"]), false);
  assert.equal(hasIndexedFieldOverlap(index, ["profile.name"]), true);
  assert.equal(hasIndexedFieldOverlap(index, ["profile"]), true);
  assert.equal(hasIndexedFieldOverlap(index, ["status.detail"]), true);
  assert.equal(hasIndexedFieldOverlap(index, ["profile_other"]), false);
});

test("dynamic additions match full rebuilds through updates and recovery", async () => {
  const path = await mkdtemp(join(tmpdir(), "elastic-dynamic-mapping-"));
  let engine = await ElasticsearchEngine.open(path);
  const settings = { "index.number_of_shards": 2, "index.number_of_replicas": 0 };
  const documents = [
    ["a", { title: "red apple", items: [{}, { label: "previous" }] }],
    ["b", { title: "green pear", category: "fruit", items: [{ label: "new" }] }],
    ["c", { title: "blue berry", details: { count: 3, note: "fresh" } }],
    ["a", { title: "red cherry", category: "stone", details: { count: 4 } }],
  ];
  const queries = [
    { match_all: {} }, { match: { title: "red" } }, { term: { category: "fruit" } },
    { match: { "items.label": "new" } }, { term: { "details.count": 4 } },
  ];
  function results(index) {
    return queries.map((query) => engine.search(index, { query, size: 20 }).hits.hits
      .map(({ _id, _score, _source }) => ({ _id, _score, _source })).sort((a, b) => a._id.localeCompare(b._id)));
  }
  try {
    await engine.createIndex("incremental", { settings });
    await engine.createIndex("reference", { settings });
    for (const [generation, [id, source]] of documents.entries()) {
      await engine.indexDocument("incremental", id, source);
      await engine.indexDocument("reference", id, source);
      await engine.putMapping("reference", { _meta: { generation } });
      assert.deepEqual(results("incremental"), results("reference"));
    }
    await engine.deleteDocument("incremental", "c");
    await engine.deleteDocument("reference", "c");
    assert.deepEqual(results("incremental"), results("reference"));
    await engine.close();
    engine = await ElasticsearchEngine.open(path);
    assert.deepEqual(results("incremental"), results("reference"));
  } finally {
    await engine.close();
    await rm(path, { recursive: true, force: true });
  }
});
