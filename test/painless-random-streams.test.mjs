import assert from "node:assert/strict";
import test from "node:test";

import { executePainlessScript } from "../dist/core/painless.js";

test("Painless Random creates Java-compatible finite primitive streams", () => {
  assert.equal(
    executePainlessScript("Random random = new Random(0L); return random.ints(5).toArray();"),
    "[-1155484576, -723955400, 1033096058, -1690734402, -1557280266]",
  );
  assert.equal(
    executePainlessScript("Random random = new Random(0L); return random.ints(5, 1, 10).toArray();"),
    "[7, 8, 5, 3, 9]",
  );
  assert.equal(
    executePainlessScript("Random random = new Random(0L); return random.longs(3).toArray();"),
    "[-4962768465676381896, 4437113781045784766, -6688467811848818630]",
  );
  assert.equal(
    executePainlessScript("Random random = new Random(0L); return random.longs(3, -100L, 100L).toArray();"),
    "[-40, 83, -7]",
  );
  assert.equal(
    executePainlessScript("Random random = new Random(0L); return random.longs(5, -9223372036854775808L, 0L).toArray();"),
    "[-4962768465676381896, -4786258255808991042, -6688467811848818630, -8292973307042192125, -7423979211207825555]",
  );
  assert.equal(
    executePainlessScript("Random random = new Random(0L); return random.doubles(3).toArray();"),
    "[0.730967787376657, 0.24053641567148587, 0.6374174253501083]",
  );
  assert.equal(
    executePainlessScript("Random random = new Random(0L); return random.doubles(3, -2, 2).toArray();"),
    "[0.9238711495066281, -1.0378543373140565, 0.549669701400433]",
  );
});

test("Painless Random streams apply lazy intermediate operations in order", () => {
  assert.equal(
    executePainlessScript("Random random = new Random(0L); return random.ints(10).skip(2).limit(3).map(value -> value % 10).filter(value -> value >= 0).toArray();"),
    "[8]",
  );
  assert.equal(
    executePainlessScript("Random random = new Random(0L); def values = new ArrayList(); random.ints(3).forEach(value -> values.add(value)); return values;"),
    "[-1155484576, -723955400, 1033096058]",
  );
  assert.equal(
    executePainlessScript("Random random = new Random(0L); return random.ints(6).boxed().distinct().sorted().toArray();"),
    "[-1690734402, -1557280266, -1155484576, -723955400, 1033096058, 1327362106]",
  );
});

test("Painless Random stream terminals preserve Java consumption and validation behavior", () => {
  assert.equal(
    executePainlessScript("Random random = new Random(0L); def count = random.ints(5).count(); return [count, random.nextInt()];"),
    "[5, -1155484576]",
  );
  assert.equal(
    executePainlessScript("Random random = new Random(0L); def count = random.ints(5).filter(value -> true).count(); return [count, random.nextInt()];"),
    "[5, 1327362106]",
  );
  assert.equal(
    executePainlessScript("Random random = new Random(0L); def sum = random.ints(10).limit(1).sum(); return [sum, random.nextInt()];"),
    "[-1155484576, -723955400]",
  );
  assert.equal(
    executePainlessScript("Random random = new Random(0L); def sum = random.ints(10).limit(0).sum(); return [sum, random.nextInt()];"),
    "[0, -1155484576]",
  );
  assert.throws(() => executePainlessScript("new Random(0L).ints(-1); return 0;"), /stream size must not be negative/u);
  assert.throws(() => executePainlessScript("new Random(0L).ints(1, 4, 4); return 0;"), /must be less than bound/u);
  assert.throws(() => executePainlessScript("def stream = new Random(0L).ints(1); stream.count(); stream.count(); return 0;"), /already been operated upon/u);
});

test("Painless Random streams return Java-style optionals and exact long reductions", () => {
  assert.equal(executePainlessScript("Random random = new Random(0L); return random.ints(3).min().getAsInt();"), "-1155484576");
  assert.equal(executePainlessScript("Random random = new Random(0L); return random.ints(3).max().orElse(-1);"), "1033096058");
  assert.equal(executePainlessScript("Random random = new Random(0L); return random.doubles(3).average().orElse(-1.0);"), "0.5363072094660838");
  assert.equal(executePainlessScript("Random random = new Random(0L); return random.longs(2).sum();"), "-525654684630597130");
  assert.equal(executePainlessScript("Random random = new Random(0L); return random.longs(2).reduce((left, right) -> left + right).getAsLong();"), "-525654684630597130");
  assert.equal(executePainlessScript("Random random = new Random(0L); return random.ints(3).filter(value -> value > 0).findFirst().orElse(-1);"), "1033096058");
  assert.equal(executePainlessScript("Random random = new Random(0L); return random.ints(0).findFirst().isPresent();"), "false");
  assert.equal(executePainlessScript("Random random = new Random(0L); return random.ints(4).anyMatch(value -> value == 1033096058);"), "true");
  assert.equal(executePainlessScript("Random random = new Random(0L); def values = new ArrayList(); random.ints(3).findFirst().ifPresent(value -> values.add(value)); return values;"), "[-1155484576]");
});
