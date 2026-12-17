import assert from "node:assert/strict";
import test from "node:test";

import { executePainlessScript } from "../dist/core/painless.js";

test("Painless list callbacks accept expression, typed, and block lambdas", () => {
  assert.equal(executePainlessScript("def values = [3, 1, 2]; values.sort((left, right) -> left - right); return values;"), "[1, 2, 3]");
  assert.equal(executePainlessScript("def values = [1, 2, 3, 4]; values.removeIf((int value) -> { value % 2 == 0; }); values.replaceAll(value -> value * 10); return values;"), "[10, 30]");
  assert.equal(executePainlessScript("def values = [1, 2, 3]; def doubled = new ArrayList(); values.forEach(value -> doubled.add(value * 2)); return doubled;"), "[2, 4, 6]");
});

test("Painless method references can provide collection comparators and constructors", () => {
  assert.equal(executePainlessScript("def create = ArrayList::new; def values = create([3, 1, 2]); values.sort(Integer::compare); return values;"), "[1, 2, 3]");
  assert.equal(executePainlessScript("def values = ['c', 'a', 'b']; values.sort(String::compareTo); return values;"), "[a, b, c]");
});

test("Painless collection callbacks cover sets and maps", () => {
  assert.equal(executePainlessScript("def values = new HashSet([1, 2, 3, 4]); values.removeIf(value -> value > 2); return values;"), "[1, 2]");
  assert.equal(executePainlessScript("def values = new HashMap(); values.put('first', 2); values.replaceAll((key, value) -> value * 3); return values.get('first');"), "6");
  assert.equal(executePainlessScript("def values = new HashMap(); def pairs = new ArrayList(); values.put('first', 2); values.forEach((key, value) -> pairs.add(key + value)); return pairs;"), "[first2]");
});
