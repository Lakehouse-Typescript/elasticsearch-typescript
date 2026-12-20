import assert from "node:assert/strict";
import test from "node:test";

import {
  decodePortableRoaringBitmap,
  encodePortableRoaringBitmap,
  emptyPortableRoaringBitmap,
  integerForRoaringBitmap,
  unionPortableRoaringBitmaps,
} from "../dist/core/roaring-bitmap.js";

const intFixture = "OjAAAAEAAAAAAAIAEAAAAAEAAwAFAA==";
const longFixture = "AQAAAAAAAAAAAAAAOjAAAAEAAAAAAAIAEAAAAAEAAwAFAA==";

test("portable 32-bit Roaring bitmap round-trips the Elasticsearch integer fixture", () => {
  const bitmap = decodePortableRoaringBitmap(intFixture, "integer");
  assert.equal(bitmap.has(1n), true);
  assert.equal(bitmap.has(3n), true);
  assert.equal(bitmap.has(5n), true);
  assert.equal(bitmap.has(2n), false);
  assert.equal(bitmap.hasNegativeValues, false);
  assert.equal(encodePortableRoaringBitmap([1n, 3n, 5n], "integer"), intFixture);
});

test("portable 64-bit Roaring bitmap accepts the Elasticsearch long fixture", () => {
  const bitmap = decodePortableRoaringBitmap(longFixture, "long");
  assert.equal(bitmap.has(1n), true);
  assert.equal(bitmap.has(3n), true);
  assert.equal(bitmap.has(5n), true);
  assert.equal(bitmap.has(4_294_967_297n), false);
  assert.equal(bitmap.hasNegativeValues, false);
  assert.equal(encodePortableRoaringBitmap([1n, 3n, 5n], "long"), longFixture);
});

test("portable Roaring decoding supports run containers", () => {
  const bytes = Buffer.from("3b30010002000002000200630005000a00e803010000006300", "hex");
  const bitmap = decodePortableRoaringBitmap(bytes.toString("base64"), "integer");
  assert.equal(bitmap.has(5n), true);
  assert.equal(bitmap.has(10n), true);
  assert.equal(bitmap.has(1_000n), true);
  assert.equal(bitmap.has(131_072n), true);
  assert.equal(bitmap.has(131_171n), true);
  assert.equal(bitmap.has(131_172n), false);
});

test("portable Roaring encoding selects run containers for dense ranges", () => {
  const values = Array.from({ length: 100 }, (_, value) => BigInt(value + 50));
  const encoded = encodePortableRoaringBitmap(values, "integer");
  const bytes = Buffer.from(encoded, "base64");
  assert.equal(bytes.readUInt16LE(0), 12_347);
  const bitmap = decodePortableRoaringBitmap(encoded, "integer");
  assert.equal(bitmap.has(50n), true);
  assert.equal(bitmap.has(149n), true);
  assert.equal(bitmap.has(150n), false);
});

test("portable Roaring decoding supports bitset containers", () => {
  const bytes = Buffer.alloc(16 + 8_192);
  bytes.writeUInt32LE(12_346, 0);
  bytes.writeUInt32LE(1, 4);
  bytes.writeUInt16LE(0, 8);
  bytes.writeUInt16LE(4_096, 10);
  bytes.writeUInt32LE(16, 12);
  for (let value = 0; value < 4_097; value += 1) bytes[16 + (value >>> 3)] |= 1 << (value & 7);
  const bitmap = decodePortableRoaringBitmap(bytes.toString("base64"), "integer");
  assert.equal(bitmap.has(0n), true);
  assert.equal(bitmap.has(4_096n), true);
  assert.equal(bitmap.has(4_097n), false);
});

test("portable Roaring encoding keeps long values exact and unions shard bitmaps", () => {
  const largeValue = 9_007_199_254_740_993n;
  const left = encodePortableRoaringBitmap([1n, largeValue], "long");
  const right = encodePortableRoaringBitmap([largeValue, 4_294_967_297n], "long");
  const merged = decodePortableRoaringBitmap(unionPortableRoaringBitmaps([left, right], "long"), "long");
  assert.equal(merged.has(1n), true);
  assert.equal(merged.has(largeValue), true);
  assert.equal(merged.has(4_294_967_297n), true);
  assert.equal(merged.has(largeValue - 1n), false);
});

test("portable Roaring validation rejects malformed, wrong-width, and negative-valued bitmaps", () => {
  assert.equal(emptyPortableRoaringBitmap("integer"), "OjAAAAAAAAA=");
  assert.equal(emptyPortableRoaringBitmap("long"), "AAAAAAAAAAA=");
  assert.throws(() => decodePortableRoaringBitmap(longFixture, "integer"), /cookie/u);
  assert.throws(() => decodePortableRoaringBitmap("not-base64", "integer"), /base64/u);

  const integerBytes = Buffer.alloc(18);
  integerBytes.writeUInt32LE(12_346, 0);
  integerBytes.writeUInt32LE(1, 4);
  integerBytes.writeUInt16LE(32_768, 8);
  integerBytes.writeUInt16LE(0, 10);
  integerBytes.writeUInt32LE(16, 12);
  integerBytes.writeUInt16LE(0, 16);
  assert.equal(decodePortableRoaringBitmap(integerBytes.toString("base64"), "integer").hasNegativeValues, true);

  const negativeLongBytes = Buffer.alloc(30);
  negativeLongBytes.writeBigUInt64LE(1n, 0);
  negativeLongBytes.writeUInt32LE(2_147_483_648, 8);
  negativeLongBytes.writeUInt32LE(12_346, 12);
  negativeLongBytes.writeUInt32LE(1, 16);
  negativeLongBytes.writeUInt16LE(0, 20);
  negativeLongBytes.writeUInt16LE(0, 22);
  negativeLongBytes.writeUInt32LE(16, 24);
  negativeLongBytes.writeUInt16LE(0, 28);
  const negativeLong = negativeLongBytes.toString("base64");
  assert.equal(decodePortableRoaringBitmap(negativeLong, "long").hasNegativeValues, true);
  assert.equal(integerForRoaringBitmap("9007199254740993"), 9_007_199_254_740_993n);
});
