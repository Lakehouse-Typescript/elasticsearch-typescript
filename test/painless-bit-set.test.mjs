import assert from "node:assert/strict";
import test from "node:test";

import { executePainlessScript } from "../dist/core/painless.js";

test("Painless BitSet tracks Java word capacity and bit-array encodings", () => {
  assert.equal(
    executePainlessScript("BitSet bits = new BitSet(); def initial = bits.size(); bits.set(0); bits.set(63); bits.set(64); bits.set(129); return [initial, bits.size(), bits.length(), bits.cardinality(), bits, bits.toByteArray(), bits.toLongArray()];"),
    "[64, 256, 130, 4, {0, 63, 64, 129}, [1, 0, 0, 0, 0, 0, 0, -128, 1, 0, 0, 0, 0, 0, 0, 0, 2], [-9223372036854775807, 1, 2]]",
  );
  assert.equal(
    executePainlessScript("def empty = new BitSet(0); def sized = new BitSet(128); sized.set(129); return [empty.size(), sized.size(), new BitSet(1).size()];"),
    "[0, 256, 64]",
  );
  assert.equal(
    executePainlessScript("def bits = BitSet.valueOf(new long[] {1L, -9223372036854775808L, 2L}); return [bits, bits.size(), bits.toLongArray(), bits.toByteArray()];"),
    "[{0, 127, 129}, 192, [1, -9223372036854775808, 2], [1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, -128, 2]]",
  );
});

test("Painless BitSet applies half-open ranges and bitwise set operations", () => {
  assert.equal(
    executePainlessScript("def bits = new BitSet(128); bits.set(2, 66); bits.clear(4, 64); bits.flip(63, 67); bits.set(10, 12, false); bits.clear(100, 200); return [bits, bits.size(), bits.length(), bits.cardinality(), bits.nextSetBit(4), bits.nextClearBit(2), bits.previousSetBit(100), bits.previousClearBit(63), bits.previousSetBit(-1)];"),
    "[{2, 3, 63, 66}, 128, 67, 4, 63, 4, 66, 62, -1]",
  );
  assert.equal(
    executePainlessScript("def left = new BitSet(); left.set(0, 4); def right = new BitSet(); right.set(2, 6); def intersection = left.clone(); intersection.and(right); def difference = left.clone(); difference.andNot(right); def union = left.clone(); union.or(right); def symmetric = left.clone(); symmetric.xor(right); return [intersection, difference, union, symmetric, left.intersects(right), new BitSet().isEmpty()];"),
    "[{2, 3}, {0, 1}, {0, 1, 2, 3, 4, 5}, {0, 1, 4, 5}, true, true]",
  );
});

test("Painless BitSet clone and boundary errors follow Java behavior", () => {
  assert.equal(
    executePainlessScript("def bits = new BitSet(); bits.set(4); def copy = bits.clone(); copy.flip(4); copy.flip(5); return [bits, copy, bits.nextClearBit(0), bits.previousSetBit(100)];"),
    "[{4}, {5}, 0, 4]",
  );
  assert.throws(() => executePainlessScript("new BitSet(-1); return 0;"), /NegativeArraySizeException/u);
  assert.throws(() => executePainlessScript("new BitSet().set(-1); return 0;"), /IndexOutOfBoundsException/u);
  assert.throws(() => executePainlessScript("new BitSet().set(3, 2); return 0;"), /IndexOutOfBoundsException/u);
  assert.throws(() => executePainlessScript("new BitSet().nextSetBit(-1); return 0;"), /IndexOutOfBoundsException/u);
});
