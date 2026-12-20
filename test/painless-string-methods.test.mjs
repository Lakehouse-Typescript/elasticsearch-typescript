import assert from "node:assert/strict";
import test from "node:test";

import { executePainlessScript } from "../dist/core/painless.js";

test("Painless String methods use Java UTF-16 and code-point indexing", () => {
  assert.equal(executePainlessScript("return 'A😀B'.length();"), "4");
  assert.equal(executePainlessScript("return 'A😀B'.charAt(1);"), "55357");
  assert.equal(executePainlessScript("return 'A😀B'.codePointAt(1);"), "128512");
  assert.equal(executePainlessScript("return 'A😀B'.codePointBefore(3);"), "128512");
  assert.equal(executePainlessScript("return 'A😀B'.codePointCount(1, 3);"), "1");
  assert.equal(executePainlessScript("return 'A😀B'.offsetByCodePoints(1, 2);"), "4");
  assert.equal(executePainlessScript("return 'A😀B'.toCharArray();"), "[65, 55357, 56832, 66]");
});

test("Painless String comparisons and region matching follow Java semantics", () => {
  assert.equal(executePainlessScript("return 'cab'.compareTo('cat');"), "-18");
  assert.equal(executePainlessScript("return 'CaT'.compareToIgnoreCase('cat');"), "0");
  assert.equal(executePainlessScript("return 'CaT'.equalsIgnoreCase('cat');"), "true");
  assert.equal(executePainlessScript("return 'xxAbCdyy'.regionMatches(2, 'AbCd', 0, 4);"), "true");
  assert.equal(executePainlessScript("return 'xxAbCdyy'.regionMatches(true, 2, 'aBcD', 0, 4);"), "true");
  assert.equal(executePainlessScript("return 'hello world'.startsWith('world', 6);"), "true");
  assert.equal(executePainlessScript("return 'hello world'.startsWith('world', -1);"), "false");
});

test("Painless String token splitting and character copying preserve delimiters", () => {
  assert.equal(executePainlessScript("def parts = 'a,b,c,'.splitOnToken(',', 2); return parts.size() == 2 && parts[0] == 'a' && parts[1] == 'b,c,';"), "true");
  assert.equal(executePainlessScript("def parts = 'a--b----'.splitOnToken('--'); return parts.size() == 4 && parts[0] == 'a' && parts[1] == 'b' && parts[2] == '' && parts[3] == '';"), "true");
  assert.equal(executePainlessScript("def chars = [0, 0, 0]; 'ABCD'.getChars(1, 3, chars, 1); return chars;"), "[0, 66, 67]");
});

test("Painless String case conversion and trim honor explicit Java behavior", () => {
  assert.equal(executePainlessScript("return 'Iİ'.toLowerCase(Locale.ROOT);"), "ii̇");
  assert.equal(executePainlessScript("return '\\u0000\u0020 hello \u0020'.trim();"), "hello");
});
