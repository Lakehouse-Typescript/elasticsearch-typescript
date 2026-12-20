import assert from "node:assert/strict";
import { mkdtemp, readFile, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { CcrRestoreFileStore } from "../dist/core/ccr-restore-store.js";
import { readLuceneCommittedDocuments } from "../dist/core/lucene-committed-documents.js";
import { createInvertedIndex } from "../dist/core/inverted-index.js";
import { searchIndices } from "../dist/core/query.js";
import {
  writeEmptyLuceneCommit,
  writeLuceneStoredDocumentsCommit,
} from "../dist/core/lucene-commit-writer.js";

const restoredIndexMetadata = {
  name: "follower-index",
  uuid: "follower-index-uuid",
  createdAt: new Date(0).toISOString(),
  state: "open",
  settings: { "index.number_of_shards": 1 },
  mappings: {},
  aliases: {},
};
const storedSegmentFiles = [
  "_0.fdm",
  "_0.fdt",
  "_0.fdx",
  "_0.fnm",
  "_0.si",
  "_0_Lucene90_0.dvd",
  "_0_Lucene90_0.dvm",
  "_0_Lucene90_0.dvs",
  "segments_1",
];

async function restoreStoredSegmentFixture(dataPath, fixtureName, sessionUuid, numDocs, commitUserData) {
  const fixtureDirectory = new URL(`./fixtures/lucene-10.5.2/${fixtureName}/`, import.meta.url);
  const contents = new Map(await Promise.all(storedSegmentFiles.map(async (name) => [
    name,
    await readFile(new URL(name, fixtureDirectory)),
  ])));
  const files = storedSegmentFiles.map((name) => {
    const content = contents.get(name);
    assert.ok(content);
    return {
      name,
      length: content.length,
      checksum: content.readBigUInt64BE(content.length - 8).toString(36),
      writtenBy: "10.5.2",
      hash: content,
      writerUuid: Buffer.alloc(16),
    };
  });
  const offsets = new Map(storedSegmentFiles.map((name) => [name, 0]));
  const restored = await new CcrRestoreFileStore(dataPath).restore(
    "follower-index-uuid",
    0,
    { indexName: "leader-index", indexUuid: "leader-index-uuid", shardId: 0 },
    {
      sessionUuid,
      node: {},
      files,
      commitUserData,
      numDocs,
      mappingVersion: 1,
    },
    async (fileName, size = Number.MAX_SAFE_INTEGER) => {
      const content = contents.get(fileName);
      assert.ok(content);
      const offset = offsets.get(fileName);
      assert.notEqual(offset, undefined);
      const bytes = content.subarray(offset, offset + size);
      offsets.set(fileName, offset + bytes.length);
      return { offset, bytes };
    },
  );
  return readLuceneCommittedDocuments(restored, restoredIndexMetadata, 0);
}

async function restoreGeneratedSegment(dataPath, sessionUuid, generated, commitUserData, mappings = {}) {
  const files = generated.files.map(({ content, ...metadata }) => metadata);
  const offsets = new Map(files.map(({ name }) => [name, 0]));
  const restored = await new CcrRestoreFileStore(dataPath).restore(
    "follower-index-uuid",
    0,
    { indexName: "leader-index", indexUuid: "leader-index-uuid", shardId: 0 },
    {
      sessionUuid,
      node: {},
      files,
      commitUserData,
      numDocs: generated.numDocs,
      mappingVersion: 1,
    },
    async (fileName, size = Number.MAX_SAFE_INTEGER) => {
      const file = generated.files.find(({ name }) => name === fileName);
      assert.ok(file);
      const offset = offsets.get(fileName);
      assert.notEqual(offset, undefined);
      const bytes = file.content.subarray(offset, offset + size);
      offsets.set(fileName, offset + bytes.length);
      return { offset, bytes };
    },
  );
  return readLuceneCommittedDocuments(restored, { ...restoredIndexMetadata, mappings }, 0);
}

async function loadLuceneSegmentFixture(fixtureName, numDocs) {
  const fixtureDirectory = new URL(`./fixtures/lucene-10.5.2/${fixtureName}/`, import.meta.url);
  const names = (await readdir(fixtureDirectory)).filter((name) => !["write.lock", "README.md"].includes(name)).sort();
  const files = await Promise.all(names.map(async (name) => {
    const content = await readFile(new URL(name, fixtureDirectory));
    return {
      name,
      content,
      length: content.length,
      checksum: content.readBigUInt64BE(content.length - 8).toString(36),
      writtenBy: "10.5.2",
      hash: content,
      writerUuid: Buffer.alloc(16),
    };
  }));
  return { files, numDocs };
}

function readLuceneDocValuesTypes(fieldInfos) {
  const cursor = { offset: 4 };
  const readVInt = () => {
    let value = 0;
    let shift = 0;
    for (;;) {
      const byte = fieldInfos[cursor.offset++];
      assert.notEqual(byte, undefined);
      value |= (byte & 0x7f) << shift;
      if ((byte & 0x80) === 0) return value;
      shift += 7;
    }
  };
  const readString = () => {
    const length = readVInt();
    const value = fieldInfos.toString("utf8", cursor.offset, cursor.offset + length);
    cursor.offset += length;
    return value;
  };

  const codecLength = readVInt();
  cursor.offset += codecLength + 4 + 16;
  const suffixLength = readVInt();
  cursor.offset += suffixLength;
  const fieldCount = readVInt();
  const types = new Map();
  for (let fieldIndex = 0; fieldIndex < fieldCount; fieldIndex += 1) {
    const name = readString();
    readVInt();
    cursor.offset += 2;
    types.set(name, fieldInfos[cursor.offset++]);
    cursor.offset += 1 + 8;
    const attributeCount = readVInt();
    for (let attribute = 0; attribute < attributeCount; attribute += 1) {
      readString();
      readString();
    }
    const pointDimensions = readVInt();
    if (pointDimensions > 0) {
      readVInt();
      readVInt();
    }
    readVInt();
    cursor.offset += 2;
  }
  return types;
}

test("generated empty Lucene commits pass CCR file validation and restore parsing", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-empty-commit-"));
  t.after(() => rm(dataPath, { recursive: true, force: true }));

  const commitUserData = {
    history_uuid: "leader-index-uuid-0",
    local_checkpoint: "-1",
    max_seq_no: "-1",
    max_unsafe_auto_id_timestamp: "-1",
  };
  const generated = writeEmptyLuceneCommit(commitUserData);
  let nextOffset = 0;
  const restored = await new CcrRestoreFileStore(dataPath).restore(
    "follower-index-uuid",
    0,
    { indexName: "leader-index", indexUuid: "leader-index-uuid", shardId: 0 },
    {
      sessionUuid: "empty-shard-session",
      node: {},
      files: [generated.file],
      commitUserData,
      numDocs: 0,
      mappingVersion: 1,
    },
    async (_fileName, size = generated.file.length) => {
      const offset = nextOffset;
      const bytes = generated.file.content.subarray(offset, offset + size);
      nextOffset += bytes.length;
      return { offset, bytes };
    },
  );

  const result = await readLuceneCommittedDocuments(restored, restoredIndexMetadata, 0);

  assert.deepEqual(result, { nextSequenceNumber: 0, primaryTerm: 1, documents: [] });
  assert.equal(restored.files[0].name, "segments_1");
});

test("Lucene 10.5.2 stored-field commits restore through the TypeScript reader", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-lucene-segment-"));
  t.after(() => rm(dataPath, { recursive: true, force: true }));
  const result = await restoreStoredSegmentFixture(
    dataPath,
    "minimal-stored-commit",
    "lucene-10.5.2-stored-fields-session",
    1,
    {
      history_uuid: "leader-index-uuid-0",
      local_checkpoint: "0",
      max_seq_no: "0",
      max_unsafe_auto_id_timestamp: "-1",
    },
  );

  assert.equal(result.nextSequenceNumber, 1);
  assert.equal(result.primaryTerm, 1);
  assert.deepEqual(result.documents.map(({ id, source, seqNo, primaryTerm, version }) => ({
    id,
    source,
    seqNo,
    primaryTerm,
    version,
  })), [{ id: "doc-1", source: { x: 1 }, seqNo: 0, primaryTerm: 1, version: 1 }]);
});

test("Lucene 10.5.2 stored-fields dictionaries restore multiple documents and sequence gaps", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-lucene-multi-segment-"));
  t.after(() => rm(dataPath, { recursive: true, force: true }));

  const result = await restoreStoredSegmentFixture(
    dataPath,
    "two-doc-stored-commit",
    "lucene-10.5.2-two-doc-stored-fields-session",
    2,
    {
      history_uuid: "leader-index-uuid-0",
      local_checkpoint: "5",
      max_seq_no: "5",
      max_unsafe_auto_id_timestamp: "-1",
    },
  );

  assert.equal(result.nextSequenceNumber, 6);
  assert.deepEqual(result.documents.map(({ id, source, seqNo, primaryTerm, version }) => ({
    id,
    source,
    seqNo,
    primaryTerm,
    version,
  })), [
    { id: "doc-0", source: { x: 0 }, seqNo: 0, primaryTerm: 1, version: 1 },
    { id: "doc-1", source: { x: 1 }, seqNo: 5, primaryTerm: 1, version: 2 },
  ]);
});

test("generated Lucene 10.5.2 stored-field commits restore populated shards", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-generated-segment-"));
  t.after(() => rm(dataPath, { recursive: true, force: true }));
  const commitUserData = {
    history_uuid: "leader-index-uuid-0",
    local_checkpoint: "5",
    max_seq_no: "5",
    max_unsafe_auto_id_timestamp: "-1",
  };
  const generated = writeLuceneStoredDocumentsCommit([
    { id: "doc-0", source: { x: 0 }, version: 1, seqNo: 0, primaryTerm: 1 },
    { id: "doc-1", source: { x: 1 }, version: 2, seqNo: 5, primaryTerm: 1 },
  ], commitUserData);
  assert.equal(generated.numDocs, 2);
  assert.ok(generated.files.some(({ name }) => name === "segments_1"));
  assert.ok(generated.files.some(({ name }) => name === "_0.si"));

  const result = await restoreGeneratedSegment(
    dataPath,
    "generated-two-doc-segment-session",
    generated,
    commitUserData,
  );
  assert.equal(result.nextSequenceNumber, 6);
  assert.equal(result.primaryTerm, 1);
  assert.deepEqual(result.documents.map(({ id, source, seqNo, primaryTerm, version }) => ({
    id,
    source,
    seqNo,
    primaryTerm,
    version,
  })), [
    { id: "doc-0", source: { x: 0 }, seqNo: 0, primaryTerm: 1, version: 1 },
    { id: "doc-1", source: { x: 1 }, seqNo: 5, primaryTerm: 1, version: 2 },
  ]);
});

test("Lucene stored _source omits rank vectors and CCR restoration rehydrates them", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-lucene-rank-vectors-"));
  t.after(() => rm(dataPath, { recursive: true, force: true }));
  const source = { title: "stored", vectors: [[0.333333333, 1]] };
  const rankVectorValues = {
    vectors: { elementType: "float", dimensions: 2, vectors: [[Math.fround(0.333333333), 1]] },
  };
  const commitUserData = {
    history_uuid: "leader-index-uuid-0",
    local_checkpoint: "0",
    max_seq_no: "0",
    max_unsafe_auto_id_timestamp: "-1",
  };
  const generated = writeLuceneStoredDocumentsCommit([{
    id: "doc-0",
    source,
    rankVectorValues,
    version: 1,
    seqNo: 0,
    primaryTerm: 1,
  }], commitUserData, { properties: { vectors: { type: "rank_vectors", dims: 2 } } });
  const storedFields = generated.files.find(({ name }) => name === "_0.fdt")?.content;
  assert.ok(storedFields);
  assert.ok(storedFields.includes(Buffer.from(JSON.stringify({ title: "stored" }))));
  assert.ok(!storedFields.includes(Buffer.from(JSON.stringify(source))));

  const restored = await restoreGeneratedSegment(
    dataPath,
    "generated-rank-vector-segment-session",
    generated,
    commitUserData,
    { properties: { vectors: { type: "rank_vectors", dims: 2 } } },
  );
  assert.deepEqual(restored.documents[0].source, { title: "stored", vectors: rankVectorValues.vectors.vectors });
  assert.deepEqual(restored.documents[0].rankVectorValues, rankVectorValues);
});

test("generated Lucene commits include searchable text, keyword, and multi-field postings", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-generated-postings-"));
  t.after(() => rm(dataPath, { recursive: true, force: true }));
  const documents = [
    { id: "doc-a", source: { title: "The quick brown fox", tag: "News", label: "Blue sky" }, version: 1, seqNo: 0, primaryTerm: 1 },
    { id: "doc-b", source: { title: "Quick blue fox", tag: "news", label: "Green sky" }, version: 1, seqNo: 1, primaryTerm: 1 },
    { id: "doc-c", source: { title: "Brown bear", tag: "News", label: "Blue water" }, version: 1, seqNo: 2, primaryTerm: 1 },
  ];
  const mappings = { properties: {
    title: { type: "text" },
    tag: { type: "keyword" },
    label: { type: "text", fields: { raw: { type: "keyword" } } },
  } };
  const commitUserData = {
    history_uuid: "leader-index-uuid-0",
    local_checkpoint: "2",
    max_seq_no: "2",
    max_unsafe_auto_id_timestamp: "-1",
  };
  const generated = writeLuceneStoredDocumentsCommit(documents, commitUserData, mappings);
  const names = new Set(generated.files.map(({ name }) => name));
  for (const extension of ["doc", "pos", "tim", "tip", "tmd", "psm"]) {
    assert.ok(names.has(`_0_Lucene104_0.${extension}`));
  }
  const fieldInfos = generated.files.find(({ name }) => name === "_0.fnm")?.content;
  assert.ok(fieldInfos);
  for (const fieldName of ["title", "tag", "label", "label.raw", "_id"]) {
    assert.ok(fieldInfos.includes(Buffer.from(fieldName)));
  }

  const restored = await restoreGeneratedSegment(
    dataPath,
    "generated-mapped-postings-session",
    generated,
    commitUserData,
  );
  assert.equal(restored.documents.length, 3);
  assert.equal(restored.documents[1].source.title, "Quick blue fox");
});

test("generated mapped keyword fields use Lucene sorted-set DocValues", async (t) => {
  const documents = [
    { id: "doc-0", source: { tag: ["Blue", "Green", "Blue"], category: "shared", title: "First", only_dv: "z" }, version: 1, seqNo: 0, primaryTerm: 1 },
    { id: "doc-1", source: { tag: "Blue", title: "Second", only_dv: "a" }, version: 1, seqNo: 1, primaryTerm: 1 },
  ];
  const userData = {
    history_uuid: "lucene-sorted-doc-values-session",
    local_checkpoint: "1",
    max_seq_no: "1",
    max_unsafe_auto_id_timestamp: "-1",
  };
  const mappings = { properties: {
    tag: { type: "keyword" },
    category: { type: "constant_keyword", value: "shared" },
    title: { type: "text", fields: { raw: { type: "keyword" } } },
    only_dv: { type: "keyword", index: false },
  } };
  const generated = writeLuceneStoredDocumentsCommit(documents, userData, mappings);
  const fieldInfos = generated.files.find(({ name }) => name === "_0.fnm")?.content;
  const docValues = generated.files.find(({ name }) => name === "_0_Lucene90_0.dvm")?.content;
  const docValuesData = generated.files.find(({ name }) => name === "_0_Lucene90_0.dvd")?.content;
  assert.ok(fieldInfos);
  assert.ok(docValues);
  assert.ok(docValuesData);

  const types = readLuceneDocValuesTypes(fieldInfos);
  for (const field of ["tag", "title.raw", "only_dv"]) {
    assert.equal(types.get(field), 4, `${field} uses the Lucene SORTED_SET field type`);
  }
  assert.equal(types.has("category"), false, "constant_keyword values are represented by their mapping");
  assert.equal(types.get("title"), 0);
  assert.equal(types.get("_seq_no"), 1);
  assert.throws(() => writeLuceneStoredDocumentsCommit([{
    ...documents[0],
    source: { ...documents[0].source, category: "other" },
  }], { ...userData, local_checkpoint: "0", max_seq_no: "0" }, mappings), /constant_keyword/);

  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-sorted-set-values-"));
  t.after(() => rm(dataPath, { recursive: true, force: true }));
  const restored = await restoreGeneratedSegment(dataPath, "sorted-set-values-session", generated, userData, mappings);
  assert.deepEqual(restored.documents[0].docValues, {
    tag: ["Blue", "Green"],
    "title.raw": ["First"],
    only_dv: ["z"],
  });
  assert.deepEqual(restored.documents[1].docValues, {
    tag: ["Blue"],
    "title.raw": ["Second"],
    only_dv: ["a"],
  });
});

test("best-compression stored fields write and restore Zstandard chunks", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-zstd-stored-fields-"));
  t.after(() => rm(dataPath, { recursive: true, force: true }));
  const documents = [
    { id: "doc-a", source: { message: "repeated text for compression", ordinal: 1 }, version: 1, seqNo: 0, primaryTerm: 1 },
    { id: "doc-b", source: { message: "repeated text for compression", ordinal: 2 }, version: 1, seqNo: 1, primaryTerm: 1 },
  ];
  const commitUserData = {
    history_uuid: "lucene-zstd-session",
    local_checkpoint: "1",
    max_seq_no: "1",
    max_unsafe_auto_id_timestamp: "-1",
  };
  const generated = writeLuceneStoredDocumentsCommit(documents, commitUserData, {}, { "index.codec": "best_compression" });
  const storedFields = generated.files.find(({ name }) => name === "_0.fdt")?.content;
  const segmentInfo = generated.files.find(({ name }) => name === "_0.si")?.content;
  assert.ok(storedFields?.includes(Buffer.from("ZstdStoredFields814")));
  assert.ok(segmentInfo?.includes(Buffer.from("BEST_COMPRESSION")));

  const restored = await restoreGeneratedSegment(dataPath, "lucene-zstd-session", generated, commitUserData);
  assert.deepEqual(restored.documents.map(({ id, source }) => ({ id, source })), documents.map(({ id, source }) => ({ id, source })));
});

test("Lucene sorted-set DocValues decode terms across dictionary blocks", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-sorted-set-blocks-"));
  t.after(() => rm(dataPath, { recursive: true, force: true }));
  const documents = Array.from({ length: 130 }, (_, seqNo) => ({
    id: `term-${seqNo}`,
    source: { tag: `category-${String(seqNo).padStart(3, "0")}` },
    version: 1,
    seqNo,
    primaryTerm: 1,
  }));
  const userData = {
    history_uuid: "lucene-sorted-set-term-blocks",
    local_checkpoint: "129",
    max_seq_no: "129",
    max_unsafe_auto_id_timestamp: "-1",
  };
  const mappings = { properties: { tag: { type: "keyword" } } };
  const generated = writeLuceneStoredDocumentsCommit(documents, userData, mappings);
  const restored = await restoreGeneratedSegment(dataPath, "sorted-set-term-blocks-session", generated, userData, mappings);
  assert.deepEqual(restored.documents[0].docValues?.tag, ["category-000"]);
  assert.deepEqual(restored.documents[64].docValues?.tag, ["category-064"]);
  assert.deepEqual(restored.documents[129].docValues?.tag, ["category-129"]);
});

test("Lucene 10.5.2 sorted-set DocValues restore from an Apache Lucene segment", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-lucene-sorted-set-fixture-"));
  t.after(() => rm(dataPath, { recursive: true, force: true }));
  const userData = {
    history_uuid: "external-lucene-dv-fixture",
    local_checkpoint: "129",
    max_seq_no: "129",
    max_unsafe_auto_id_timestamp: "-1",
  };
  const fixture = await loadLuceneSegmentFixture("sorted-set-commit", 130);
  const mappings = { properties: { tag: { type: "keyword" } } };
  const restored = await restoreGeneratedSegment(dataPath, "external-lucene-dv-session", fixture, userData, mappings);
  assert.deepEqual(restored.documents[0].docValues?.tag, ["common-prefix-000"]);
  assert.deepEqual(restored.documents[2].docValues?.tag, ["common-prefix-001", "common-prefix-002"]);
  assert.deepEqual(restored.documents[129].docValues?.tag, ["common-prefix-129"]);

  const searchResult = searchIndices([{
    metadata: { ...restoredIndexMetadata, mappings },
    shardId: 0,
    documents: new Map(restored.documents.map((document) => [document.id, document])),
    invertedIndex: createInvertedIndex(),
  }], {
    query: { match_all: {} },
    size: 130,
    sort: [{ tag: "asc" }],
    docvalue_fields: ["tag"],
    aggs: { tags: { terms: { field: "tag", order: { _key: "asc" } } } },
  });
  const multiValueHit = searchResult.hits.hits.find(({ _id }) => _id === "lucene-2");
  assert.deepEqual(multiValueHit?.fields?.tag, ["common-prefix-001", "common-prefix-002"]);
  assert.deepEqual(searchResult.hits.hits.slice(0, 3).map(({ sort }) => sort?.[0]), [
    "common-prefix-000",
    "common-prefix-001",
    "common-prefix-001",
  ]);
  assert.equal(searchResult.aggregations?.tags?.buckets.find(({ key }) => key === "common-prefix-001")?.doc_count, 2,
    JSON.stringify(searchResult.aggregations));
});

test("Lucene sorted-set DocValues decode dense and multi-block sparse document sets", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-sorted-set-doc-sets-"));
  t.after(() => rm(dataPath, { recursive: true, force: true }));
  const documents = Array.from({ length: 65_537 }, (_, seqNo) => ({
    id: `doc-${seqNo}`,
    source: {
      ...(seqNo < 5_000 ? { dense: "present" } : {}),
      ...(seqNo === 2 ? { sparse: "first" } : {}),
      ...(seqNo === 65_536 ? { sparse: "last" } : {}),
    },
    version: 1,
    seqNo,
    primaryTerm: 1,
  }));
  const checkpoint = String(documents.length - 1);
  const userData = {
    history_uuid: "lucene-sorted-set-document-sets",
    local_checkpoint: checkpoint,
    max_seq_no: checkpoint,
    max_unsafe_auto_id_timestamp: "-1",
  };
  const mappings = {
    properties: {
      dense: { type: "keyword" },
      sparse: { type: "keyword" },
    },
  };
  const generated = writeLuceneStoredDocumentsCommit(documents, userData, mappings);
  const restored = await restoreGeneratedSegment(dataPath, "sorted-set-doc-sets-session", generated, userData, mappings);
  assert.deepEqual(restored.documents.find(({ id }) => id === "doc-4999")?.docValues?.dense, ["present"]);
  assert.deepEqual(restored.documents.find(({ id }) => id === "doc-2")?.docValues?.sparse, ["first"]);
  assert.deepEqual(restored.documents.find(({ id }) => id === "doc-65536")?.docValues?.sparse, ["last"]);
  assert.equal(restored.documents.find(({ id }) => id === "doc-0")?.docValues?.sparse, undefined);
});

test("generated Lucene text positions match Lucene 10.5.2 packed blocks", () => {
  const documents = Array.from({ length: 300 }, (_, seqNo) => ({
    id: `position-${seqNo}`,
    source: { text: "alpha beta alpha" },
    version: 1,
    seqNo,
    primaryTerm: 1,
  }));
  const generated = writeLuceneStoredDocumentsCommit(documents, {
    history_uuid: "lucene-position-block-session",
    local_checkpoint: "299",
    max_seq_no: "299",
    max_unsafe_auto_id_timestamp: "-1",
  }, { properties: { text: { type: "text" } } });
  const positions = generated.files.find(({ name }) => name === "_0_Lucene104_0.pos")?.content;
  assert.ok(positions);
  assert.ok(positions.includes(Buffer.from(
    "0200000000aaaaaaaa00000000aaaaaaaa00000000aaaaaaaa00000000aaaaaaaa00000000aaaaaaaa00000000aaaaaaaa00000000aaaaaaaa00000000aaaaaaaa",
    "hex",
  )));
});

test("generated stored-field commits index chunks and retain routed large sources", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-generated-chunks-"));
  t.after(() => rm(dataPath, { recursive: true, force: true }));
  const documents = Array.from({ length: 128 }, (_, seqNo) => ({
    id: `doc-${seqNo}`,
    source: { seqNo, large: seqNo === 127 ? "x".repeat(180_000) : "small" },
    version: 1,
    seqNo,
    primaryTerm: 2,
    ...(seqNo === 127 ? { routing: "route-127" } : {}),
  }));
  const checkpoint = String(documents.length - 1);
  const commitUserData = {
    history_uuid: "leader-index-uuid-0",
    local_checkpoint: checkpoint,
    max_seq_no: checkpoint,
    max_unsafe_auto_id_timestamp: "-1",
  };
  const generated = writeLuceneStoredDocumentsCommit(documents, commitUserData);
  const result = await restoreGeneratedSegment(
    dataPath,
    "generated-large-chunk-segment-session",
    generated,
    commitUserData,
  );
  assert.equal(result.documents.length, 128);
  assert.equal(result.documents[127].routing, "route-127");
  assert.equal(result.documents[127].source.large.length, 180_000);
  assert.equal(result.documents[127].seqNo, 127);
});
