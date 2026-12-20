import assert from "node:assert/strict";
import test from "node:test";

import { executePainlessScript } from "../dist/core/painless.js";

test("Painless Random matches the seeded Java integer sequence", () => {
  assert.equal(
    executePainlessScript("Random random = new Random(0L); return [random.nextInt(), random.nextInt(), random.nextInt()];"),
    "[-1155484576, -723955400, 1033096058]",
  );
  assert.equal(
    executePainlessScript("Random random = new Random(0L); return [random.nextInt(16), random.nextInt(10), random.nextInt(2147483647)];"),
    "[11, 8, 516548029]",
  );
  assert.equal(
    executePainlessScript("Random random = new Random(0L); def first = random.nextInt(); random.setSeed(0L); return random.nextInt() == first;"),
    "true",
  );
  assert.equal(
    executePainlessScript("Random random = new Random(1234567890123456789L); return [random.nextInt(), random.nextInt(1000000), random.nextDouble()];"),
    "[1298577122, 799928, 0.19205267610637933]",
  );
  assert.equal(
    executePainlessScript("Random random = new Random(-4962768465676381896L); return [random.nextInt(), random.nextInt(1000000)];"),
    "[1118589937, 468959]",
  );
  assert.throws(() => executePainlessScript("new Random(0L).nextInt(0); return 0;"), /positive int/u);
});

test("Painless Random matches Java boolean, float, double, long, and Gaussian behavior", () => {
  assert.equal(
    executePainlessScript("Random random = new Random(0L); return [random.nextBoolean(), random.nextFloat(), random.nextDouble()];"),
    "[true, 0.8314409852027893, 0.24053641567148587]",
  );
  assert.equal(
    executePainlessScript("Random random = new Random(0L); return random.nextLong() == -4962768465676381896L;"),
    "true",
  );
  assert.equal(
    executePainlessScript("Random random = new Random(0L); return random.nextLong();"),
    "-4962768465676381896",
  );
  assert.equal(executePainlessScript("return 9007199254740992L == 9007199254740993L;"), "false");
  const gaussian = executePainlessScript("Random random = new Random(0L); return [random.nextGaussian(), random.nextGaussian()];", { context: "aggs" });
  assert.ok(Math.abs(gaussian[0] - 0.8025330637390305) < 1e-15);
  assert.ok(Math.abs(gaussian[1] + 0.9015460884175122) < 1e-15);
  assert.equal(
    executePainlessScript("Random random = new Random(0L); def first = random.nextGaussian(); random.setSeed(0L); return random.nextGaussian() == first;"),
    "true",
  );
});

test("Painless Random fills byte arrays using Java's byte ordering and signed values", () => {
  assert.equal(
    executePainlessScript("Random random = new Random(0L); byte[] bytes = new byte[]{0, 0, 0, 0, 0, 0, 0, 0, 0}; random.nextBytes(bytes); return bytes;"),
    "[96, -76, 32, -69, 56, 81, -39, -44, 122]",
  );
  assert.throws(() => executePainlessScript("Random random = new Random(0L); random.nextBytes(1); return 0;"), /byte array/u);
});

test("Painless Collections.shuffle uses Java's seeded Fisher-Yates order", () => {
  assert.equal(
    executePainlessScript("Random random = new Random(0L); def values = new ArrayList([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]); Collections.shuffle(values, random); return values;"),
    "[5, 9, 10, 7, 4, 6, 3, 2, 8, 1]",
  );
  assert.equal(
    executePainlessScript("def values = new ArrayList([1, 2, 3, 4, 5]); Collections.shuffle(values); return values.size() == 5 && values.containsAll([1, 2, 3, 4, 5]);"),
    "true",
  );
  assert.throws(() => executePainlessScript("Collections.shuffle([1, 2], new ArrayList()); return 0;"), /Random instance/u);
});

test("Painless Random keeps generator state opaque", () => {
  assert.equal(executePainlessScript("Random random = new Random(0L); return random.seed;"), "null");
  assert.equal(executePainlessScript("Random random = new Random(0L); return random['__painlessRandom'];"), "null");
  assert.throws(() => executePainlessScript("Random random = new Random(0L); random.seed = 12; return 0;"), /Random state cannot be changed/u);
  assert.throws(() => executePainlessScript("Random random = new Random(0L); for (int value : random) {} return 0;"), /not iterable/u);
});
