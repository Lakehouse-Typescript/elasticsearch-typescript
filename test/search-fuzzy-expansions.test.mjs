import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine } from "../dist/core/engine.js";

test("fuzzy queries rank and cap field-wide term expansions", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-fuzzy-expansions-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "fuzzy-expansions-test", undefined, join(dataPath, "config"));
    await engine.createIndex("fuzzy-expansions", {
      settings: { number_of_replicas: 0 },
      mappings: { properties: { title: { type: "text" }, ranked_title: { type: "text" } } },
    });
    for (const [id, title, rankedTitle] of [
      ["abce", "abce", "abce"],
      ["abcf", "abcf", "abcf"],
      ["abxy", "abxy", "abxy"],
      ["short", "x", undefined],
      ["near-short", "xya", undefined],
      ["numeric-exact", "1234", undefined],
      ["numeric-close", "1235", undefined],
      ["numeric-far", "9999", undefined],
      ["apple", "white apple", undefined],
      ["apricot", "white apricot", undefined],
      ["azalea", "white azalea", undefined],
      ["rank-2", "neutral", "abce"],
      ["rank-3", "neutral", "abce"],
      ["rank-4", "neutral", "abce"],
    ]) {
      await engine.indexDocument("fuzzy-expansions", id, { title, ...(rankedTitle === undefined ? {} : { ranked_title: rankedTitle }) });
    }
    const ids = (query) => engine.search("fuzzy-expansions", { query }).hits.hits.map((hit) => hit._id).sort();

    assert.deepEqual(ids({ fuzzy: { title: { value: "abcd", fuzziness: 2, max_expansions: 1 } } }), ["abce"]);
    assert.deepEqual(ids({ match: { title: { query: "abcd", fuzziness: 2, max_expansions: 1 } } }), ["abce"]);
    assert.deepEqual(ids({ multi_match: { query: "abcd", fields: ["title"], fuzziness: 2, max_expansions: 1 } }), ["abce"]);

    const ranked = engine.search("fuzzy-expansions", {
      query: { fuzzy: { ranked_title: { value: "abcd", fuzziness: 2 } } },
    }).hits.hits;
    const scoreById = new Map(ranked.map((hit) => [hit._id, hit._score]));
    assert.equal(ranked.length, 6);
    assert.equal(scoreById.get("abce"), scoreById.get("abcf"));
    assert.ok(scoreById.get("abce") > scoreById.get("abxy"));
    assert.deepEqual(ids({ fuzzy: { title: { value: "xyz", fuzziness: 2 } } }), ["near-short"]);
    assert.deepEqual(ids({ fuzzy: { title: { value: "1234", fuzziness: 1 } } }), ["numeric-close", "numeric-exact"]);

    assert.deepEqual(ids({ fuzzy: { title: { value: "abcd", fuzziness: 2, max_expansions: 1, rewrite: "top_terms_2" } } }), ["abce", "abcf"]);
    assert.deepEqual(ids({ fuzzy: { title: { value: "abcd", fuzziness: 2, max_expansions: 1, rewrite: "constant_score" } } }), ["abce", "abcf", "abxy"]);
    const constantScores = engine.search("fuzzy-expansions", {
      query: { fuzzy: { title: { value: "abcd", fuzziness: 2, rewrite: "constant_score" } } },
    }).hits.hits.map((hit) => hit._score);
    assert.equal(new Set(constantScores).size, 1);

    const phrasePrefixQuery = { match_phrase_prefix: { title: { query: "white ap", max_expansions: 2 } } };
    assert.deepEqual(ids(phrasePrefixQuery), ["apple", "apricot"]);
    assert.deepEqual(ids({ multi_match: { query: "white ap", fields: ["title"], type: "phrase_prefix", max_expansions: 2 } }), ["apple", "apricot"]);
  } finally {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});
