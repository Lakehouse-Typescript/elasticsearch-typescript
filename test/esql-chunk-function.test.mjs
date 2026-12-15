import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";

async function close(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

async function query(baseUrl, queryText) {
  const response = await fetch(`${baseUrl}/_query`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query: queryText }),
  });
  return { status: response.status, body: await response.json() };
}

test("ES|QL CHUNK supports sentence, word, recursive, and none strategies", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-chunk-"));
  const server = await listenElasticsearchServer({
    dataPath,
    host: "127.0.0.1",
    port: 0,
    transportHost: "127.0.0.1",
    transportPort: 0,
    securityEnabled: false,
    httpTls: false,
    transportTls: false,
  });
  try {
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    const baseUrl = `http://127.0.0.1:${address.port}`;

    const sentenceOne = "One two three four five six seven eight nine ten.";
    const sentenceTwo = "Eleven twelve thirteen fourteen fifteen sixteen seventeen eighteen nineteen twenty.";
    const sentenceThree = "Word21 word22 word23 word24 word25 word26 word27 word28 word29 word30.";
    const sentences = await query(baseUrl, `ROW value = ${JSON.stringify(`${sentenceOne} ${sentenceTwo} ${sentenceThree}`)} | EVAL chunks = CHUNK(value, {"strategy": "sentence", "max_chunk_size": 20, "sentence_overlap": 1})`);
    assert.equal(sentences.status, 200, JSON.stringify(sentences.body));
    assert.deepEqual(sentences.body.values[0][1], [`${sentenceOne} ${sentenceTwo}`, `${sentenceTwo} ${sentenceThree}`]);

    const longSentenceWords = Array.from({ length: 23 }, (_, index) => `word${index + 1}`);
    const longSentence = await query(baseUrl, `ROW value = ${JSON.stringify(longSentenceWords.join(" "))} | EVAL chunks = CHUNK(value, {"strategy": "sentence", "max_chunk_size": 20, "sentence_overlap": 0})`);
    assert.equal(longSentence.status, 200, JSON.stringify(longSentence.body));
    assert.deepEqual(longSentence.body.values[0][1], [longSentenceWords.slice(0, 20).join(" "), longSentenceWords.slice(11).join(" ")]);

    const wordText = "one two three four five six seven eight nine ten eleven twelve thirteen";
    const words = await query(baseUrl, `ROW value = ${JSON.stringify(wordText)} | EVAL chunks = CHUNK(value, {"strategy": "word", "max_chunk_size": 10, "overlap": 2})`);
    assert.equal(words.status, 200, JSON.stringify(words.body));
    assert.deepEqual(words.body.values[0][1], [
      "one two three four five six seven eight nine ten",
      "nine ten eleven twelve thirteen",
    ]);

    const recursiveText = "one two three four five six seven eight nine ten; eleven twelve thirteen fourteen fifteen sixteen seventeen eighteen nineteen twenty";
    const recursive = await query(baseUrl, `ROW value = ${JSON.stringify(recursiveText)} | EVAL chunks = CHUNK(value, {"strategy": "recursive", "max_chunk_size": 10, "separators": [";"]})`);
    assert.equal(recursive.status, 200, JSON.stringify(recursive.body));
    assert.deepEqual(recursive.body.values[0][1], [
      "one two three four five six seven eight nine ten",
      "; eleven twelve thirteen fourteen fifteen sixteen seventeen eighteen nineteen twenty",
    ]);

    const groupedText = "one two three four five six seven eight nine ten\n\neleven twelve thirteen fourteen fifteen sixteen seventeen eighteen nineteen twenty";
    const groupedRecursive = await query(baseUrl, `ROW value = "${groupedText}" | EVAL chunks = CHUNK(value, {"strategy": "recursive", "max_chunk_size": 10, "separator_group": "plaintext"})`);
    assert.equal(groupedRecursive.status, 200, JSON.stringify(groupedRecursive.body));
    assert.deepEqual(groupedRecursive.body.values[0][1], [
      "one two three four five six seven eight nine ten",
      "eleven twelve thirteen fourteen fifteen sixteen seventeen eighteen nineteen twenty",
    ]);

    const noChunking = await query(baseUrl, `ROW value = ${JSON.stringify("  keep this whole  ")} | EVAL chunked = CHUNK(value, {"strategy": "none"}), defaults = CHUNK(value)`);
    assert.equal(noChunking.status, 200, JSON.stringify(noChunking.body));
    assert.deepEqual(noChunking.body.values[0], ["  keep this whole  ", "keep this whole", "keep this whole"]);

    const defaultWords = Array.from({ length: 301 }, (_, index) => `word${index + 1}`);
    const defaultChunking = await query(baseUrl, `ROW value = ${JSON.stringify(defaultWords.join(" "))} | EVAL chunks = CHUNK(value)`);
    assert.equal(defaultChunking.status, 200, JSON.stringify(defaultChunking.body));
    assert.equal(defaultChunking.body.values[0][1].length, 2);
    assert.equal(defaultChunking.body.values[0][1][0].split(" ").length, 300);
    assert.equal(defaultChunking.body.values[0][1][1].split(" ").length, 21);
    assert.equal(defaultChunking.body.values[0][1][1].split(" ")[0], "word281");

    const multipleValues = await query(baseUrl, 'ROW value = ["first", "second"] | EVAL chunks = CHUNK(value, {"strategy": "none"}), missing = CHUNK(NULL)');
    assert.equal(multipleValues.status, 200, JSON.stringify(multipleValues.body));
    assert.deepEqual(multipleValues.body.values[0], [["first", "second"], ["first", "second"], null]);

    const invalidSettings = await query(baseUrl, 'ROW value = "content" | EVAL chunks = CHUNK(value, {"strategy": "none", "max_chunk_size": 10})');
    assert.equal(invalidSettings.status, 400);
    const zeroWordOverlap = await query(baseUrl, 'ROW value = "content" | EVAL chunks = CHUNK(value, {"strategy": "word", "max_chunk_size": 10, "overlap": 0})');
    assert.equal(zeroWordOverlap.status, 400);
    const nonConstantSettings = await query(baseUrl, 'ROW value = "content", size = 10 | EVAL chunks = CHUNK(value, {"strategy": "word", "max_chunk_size": size, "overlap": 1})');
    assert.equal(nonConstantSettings.status, 400);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
