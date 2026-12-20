import assert from "node:assert/strict";
import test from "node:test";

import { executePainlessScript } from "../dist/core/painless.js";

test("Painless Math preserves IEEE remainder and signed floating-point behavior", () => {
  assert.equal(executePainlessScript("return [Math.IEEEremainder(5.3, 2.0), Math.IEEEremainder(3.0, 2.0), Math.IEEEremainder(-3.0, 2.0)];"), "[-0.7000000000000002, -1, 1]");
  assert.equal(executePainlessScript("return Math.IEEEremainder(1.0, 1.0 / 0.0);"), "1");
  assert.equal(executePainlessScript("return Math.copySign(1.5, -0.0);"), "-1.5");
  assert.equal(executePainlessScript("return [Math.expm1(0.5), Math.log1p(-0.5)];"), "[0.6487212707001282, -0.6931471805599453]");
});

test("Painless Math next-value and spacing methods cover IEEE-754 boundaries", () => {
  assert.equal(executePainlessScript("return [Math.nextDown(1.0), Math.nextUp(1.0), Math.nextAfter(1.0, 2.0)];"), "[0.9999999999999999, 1.0000000000000002, 1.0000000000000002]");
  assert.equal(executePainlessScript("return Math.nextDown(0.0) == -5e-324;"), "true");
  assert.equal(executePainlessScript("return Math.nextUp(0.0) == 5e-324;"), "true");
  assert.equal(executePainlessScript("return Math.copySign(1.0, Math.rint(-0.5));"), "-1");
  assert.equal(executePainlessScript("return [Math.ulp(1.0), Math.ulp(0.0), Math.ulp(1.0 / 0.0)];"), "[2.220446049250313e-16, 5e-324, Infinity]");
});

test("Painless Math rounds to even, saturates long results, and scales by powers of two", () => {
  assert.equal(executePainlessScript("return [Math.rint(-2.5), Math.rint(-1.5), Math.rint(0.5), Math.rint(2.5)];"), "[-2, -2, 0, 2]");
  assert.equal(executePainlessScript("return [Math.round(-1.5), Math.round(2.5), Math.round(9.223372036854776e18), Math.round(-9.223372036854776e18)];"), "[-1, 3, 9223372036854775807, -9223372036854775808]");
  assert.equal(executePainlessScript("return [Math.scalb(1.5, -1), Math.scalb(1.5, 1023), Math.scalb(1.5, 1024), Math.scalb(5e-324, 1023)];"), "[0.75, 1.348269851146737e+308, Infinity, 4.440892098500626e-16]");
});

test("Painless StrictMath shares the Elasticsearch 9.6 allowlisted methods", () => {
  assert.equal(executePainlessScript("return [StrictMath.PI, StrictMath.E, StrictMath.nextUp(1.0), StrictMath.log1p(1.0)];"), "[3.141592653589793, 2.718281828459045, 1.0000000000000002, 0.6931471805599453]");
  assert.equal(executePainlessScript("def step = StrictMath::nextDown; return step(1.0);"), "0.9999999999999999");
  assert.throws(() => executePainlessScript("Math.nextUp(); return 0;"), /Math\.nextUp requires 1 argument/u);
  assert.throws(() => executePainlessScript("Math.unavailable(1.0); return 0;"), /Math method \[unavailable\] is not available/u);
});
