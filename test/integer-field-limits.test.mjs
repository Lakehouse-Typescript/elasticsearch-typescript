import assert from "node:assert/strict";
import test from "node:test";
import { validateIndexedSource } from "../dist/core/indexed-source.js";
import { parseJsonWithNumberTokens } from "../dist/core/json-number-tokens.js";

for (const [type, bits] of [["byte", 8n], ["short", 16n], ["integer", 32n], ["long", 64n], ["unsigned_long", 64n]]) {
  test(type + " accepts both endpoints and rejects overflow in arrays", () => {
    const min = type === "unsigned_long" ? 0n : -(1n << (bits - 1n));
    const max = min + (1n << bits) - 1n;
    const mappings = { properties: { n: { type } } };
    const validate = (n) => validateIndexedSource(parseJsonWithNumberTokens(`{"n":[0,${n}]}`), mappings);
    for (const n of [min, max]) {
      validate(n);
      validate('"' + n + '"');
    }
    for (const n of [min - 1n, max + 1n]) {
      assert.throws(() => validate(n), /failed to parse field/);
      assert.throws(() => validate('"' + n + '"'), /failed to parse field/);
    }
  });
}
