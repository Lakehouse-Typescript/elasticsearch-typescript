import assert from "node:assert/strict";
import test from "node:test";

import { compileLuceneRegex } from "../dist/core/lucene-regex.js";
import { compileSafeRegex } from "../dist/core/safe-regex.js";
import { executePainlessScript } from "../dist/core/painless.js";
import { matchGrokPattern } from "../dist/core/grok.js";

test("regular expressions have bounded repetition and linear matching", () => {
  assert.throws(() => compileLuceneRegex("a{0,1000}", new Set(), 10000));
  const expression = compileSafeRegex("(a+)+$");
  assert.equal(expression.test("a".repeat(10000) + "!"), false);
  assert.equal(expression.test("aaa"), true);
});

test("Painless concatenates string operands in order", () => {
  assert.equal(executePainlessScript('return "a" + "-" + "b";'), "a-b");
});

test("grok reports UTF-16 offsets for repeated captures", () => {
  const result = matchGrokPattern("%{WORD:first} %{WORD:second}", "😀 cat cat");
  assert.deepEqual(result?.fields.first, [{ match: "cat", offset: 3, length: 3 }]);
  assert.deepEqual(result?.fields.second, [{ match: "cat", offset: 7, length: 3 }]);
});
