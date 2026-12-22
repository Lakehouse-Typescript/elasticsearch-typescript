import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { readCompleteLogLines, Utf8LogLineDecoder } from "../dist/core/durable-log.js";

test("log lines decode across UTF-8 and chunk boundaries", () => {
  const lines = [];
  const decoder = new Utf8LogLineDecoder((line) => lines.push(line));
  const text = `café\n\n${"界".repeat(100_000)}\nlast`;
  const bytes = Buffer.from(text);
  for (let offset = 0; offset < bytes.length; offset += 7) decoder.push(bytes.subarray(offset, offset + 7));
  assert.equal(decoder.finish(), true);
  assert.deepEqual(lines, ["café", "", "界".repeat(100_000)]);
});

test("recovery truncates an incomplete UTF-8 tail at the last complete line", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "elastic-log-lines-"));
  context.after(() => rm(directory, { recursive: true, force: true }));
  const path = join(directory, "events.jsonl");
  const complete = Buffer.from(`café\n${"界".repeat(100_000)}\n`);
  await writeFile(path, Buffer.concat([complete, Buffer.from([0xe2, 0x82])]));
  const lines = [];
  assert.equal(await readCompleteLogLines(path, (line, number) => lines.push([line.length, number])), true);
  assert.deepEqual(lines, [[4, 1], [100_000, 2]]);
  assert.deepEqual(await readFile(path), complete);
});
