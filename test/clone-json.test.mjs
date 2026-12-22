import assert from "node:assert/strict";
import test from "node:test";
import { cloneJsonData } from "../dist/core/clone-json.js";

test("JSON data copies mutable containers and retains shared references", () => {
  const shared = { values: [1, "large text"] };
  const source = { first: shared, second: shared, sparse: [, "value"] };
  source.self = source;
  Object.defineProperty(source, "__proto__", { value: { safe: true }, enumerable: true });
  const result = cloneJsonData(source);
  assert.deepEqual(result, structuredClone(source));
  assert.equal(result.first, result.second);
  assert.equal(result.self, result);
  assert.notEqual(result.first, shared);
  assert.equal(Object.getPrototypeOf(result), Object.prototype);
  result.first.values.push(2);
  assert.equal(shared.values.length, 2);
});

test("non-JSON values and accessors use structured cloning", () => {
  let reads = 0;
  const source = { get date() { reads += 1; return new Date("2024-01-01T00:00:00Z"); }, bytes: new Uint8Array([1, 2]) };
  const result = cloneJsonData(source);
  assert.equal(reads, 1);
  assert.ok(result.date instanceof Date);
  assert.deepEqual(result.bytes, new Uint8Array([1, 2]));
  assert.notEqual(result.bytes, source.bytes);
  assert.throws(() => cloneJsonData({ value: () => 1 }), { name: "DataCloneError" });
});
