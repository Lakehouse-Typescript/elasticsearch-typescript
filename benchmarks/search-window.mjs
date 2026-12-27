import assert from "node:assert/strict";
import { arch, cpus, platform } from "node:os";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";

const documents = Number(process.argv[2] ?? 200_000);
const iterations = Number(process.argv[3] ?? 15);
const baseline = process.argv[4];
if (!Number.isSafeInteger(documents) || documents < 100 || !Number.isSafeInteger(iterations) || iterations < 1) {
  throw new RangeError("Expected at least 100 documents and a positive iteration count");
}

async function build(name, directory) {
  const { searchIndices } = await import(new URL("core/query.js", directory));
  const { createInvertedIndex } = await import(new URL("core/inverted-index.js", directory));
  const metadata = {
    name: "events", settings: { "index.number_of_shards": 4 }, aliases: {},
    mappings: { properties: { rank: { type: "integer" }, category: { type: "integer" } } },
  };
  // Match-all searches read documents directly. Keep indexing and storage out of the timed work.
  const shards = Array.from({ length: 4 }, (_, shardId) => ({
    metadata, shardId, documents: new Map(), invertedIndex: createInvertedIndex(),
  }));
  for (let i = 0; i < documents; i++) {
    const id = String(i);
    const source = { rank: i * 48_271 % 1_000_003, category: i % 13 };
    shards[i % shards.length].documents.set(id, { id, source, version: 1, seqNo: i, primaryTerm: 1, indexedAt: "" });
  }
  return { name, search: (request) => searchIndices(shards, request).hits };
}

const builds = [await build("current", new URL("../dist/", import.meta.url))];
if (baseline) builds.push(await build("baseline", pathToFileURL(resolve(baseline) + "/")));

const queries = {
  score: { size: 10 },
  sorted: { size: 10, sort: [{ rank: "desc" }] },
  cursor: { size: 10, sort: ["rank"], search_after: [500_000] },
  tracked: { size: 10, from: 10, sort: ["category", "rank"], track_scores: true },
  count: { size: 0, query: { match_all: {} } },
};
const results = {};
for (const [name, request] of Object.entries(queries)) {
  const expected = builds[0].search(request);
  assert.equal(expected.total.value, documents);
  assert.equal(expected.hits.length, request.size);
  const samples = Object.fromEntries(builds.map(({ name }) => [name, []]));
  for (let i = -4; i < iterations; i++) {
    for (const { name, search } of builds) {
      const start = performance.now();
      const hits = search(request);
      const elapsed = performance.now() - start;
      assert.deepEqual(hits, expected);
      if (i >= 0) samples[name].push(elapsed);
    }
    builds.reverse();
  }
  results[name] = {};
  for (const [buildName, times] of Object.entries(samples)) {
    times.sort((a, b) => a - b);
    results[name][buildName] = { p50Ms: times[Math.ceil(iterations / 2) - 1], p95Ms: times[Math.ceil(iterations * 0.95) - 1] };
  }
}
console.log(JSON.stringify({ node: process.version, platform: platform(), arch: arch(), cpu: cpus()[0]?.model,
  documents, shards: 4, iterations, results }, null, 2));
