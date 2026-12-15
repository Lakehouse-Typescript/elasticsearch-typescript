import assert from "node:assert/strict";
import test from "node:test";

import { compileLuceneRegex } from "../dist/core/lucene-regex.js";

test("Lucene completion regex supports intersection and complement", () => {
  const intersection = compileLuceneRegex("aaa.+&.+bbb", new Set(["INTERSECTION"]), 1_000);
  assert.equal(intersection.testPrefix("aaabbb"), true);
  assert.equal(intersection.testPrefix("aaaccc"), false);

  const complement = compileLuceneRegex(".+&~(a.*)", new Set(["INTERSECTION", "COMPLEMENT"]), 1_000);
  assert.equal(complement.testPrefix("cafe"), true);
  assert.equal(complement.testPrefix("apricot"), false);
});

test("Lucene completion regex supports intervals, quoted strings, and empty-language operators", () => {
  const interval = compileLuceneRegex("item<09-12>", new Set(["INTERVAL"]), 1_000);
  assert.equal(interval.testPrefix("item10"), true);
  assert.equal(interval.testPrefix("item13"), false);

  const quoted = compileLuceneRegex(String.fromCharCode(34) + "a.*b" + String.fromCharCode(34), new Set(), 1_000);
  assert.equal(quoted.testPrefix("a.*b"), true);
  assert.equal(quoted.testPrefix("axxb"), false);

  const emptyLanguage = compileLuceneRegex("#", new Set(["EMPTY"]), 1_000);
  assert.equal(emptyLanguage.testPrefix("anything"), false);
});

test("Lucene completion regex enforces its determinized-state limit", () => {
  assert.throws(
    () => compileLuceneRegex("cafe.*", new Set(["ANYSTRING", "COMPLEMENT", "EMPTY", "INTERSECTION", "INTERVAL"]), 1),
    /max_determinized_states/u,
  );
});
