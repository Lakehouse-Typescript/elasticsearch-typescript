import assert from "node:assert/strict";
import test from "node:test";

import { createInvertedIndex } from "../dist/core/inverted-index.js";
import { searchIndices } from "../dist/core/query.js";
import { buildVectorIndexSegment, searchHnswVectorField, vectorSimilarity } from "../dist/core/vector-index.js";

test("HNSW search retains top candidates and deterministic tie ordering at large fanout", () => {
  const count = 1_200;
  const nodes = new Map();
  const activeNodeByDocument = new Map();
  for (let position = 0; position < count; position += 1) {
    const key = `node-${String(position).padStart(4, "0")}`;
    const documentId = `doc-${String(position).padStart(4, "0")}`;
    const node = {
      key,
      documentId,
      vector: [position % 32 / 32, 0],
      level: 0,
      neighbors: new Map([[0, new Set()]]),
    };
    nodes.set(key, node);
    activeNodeByDocument.set(documentId, key);
  }
  const entryPoint = nodes.get("node-0000");
  for (const key of nodes.keys()) {
    if (key !== entryPoint.key) entryPoint.neighbors.get(0).add(key);
  }

  const index = {
    similarity: "dot_product",
    elementType: "float",
    dimensions: 2,
    indexType: "hnsw",
    quantizationBits: 0,
    maxConnections: 16,
    efConstruction: 100,
    maxLevel: 0,
    nextNodeKey: count,
    entryPoint: entryPoint.key,
    nodes,
    activeNodeByDocument,
  };
  const query = [1, 0];
  const maximum = 96;
  const expected = [...nodes.values()]
    .map((node) => ({
      documentId: node.documentId,
      key: node.key,
      score: vectorSimilarity(query, node.vector, "dot_product", "float", 2).score,
    }))
    .sort((left, right) => right.score - left.score || left.key.localeCompare(right.key))
    .slice(0, maximum);

  const actual = searchHnswVectorField(index, query, maximum);

  assert.deepEqual(actual.map(({ documentId }) => documentId), expected.map(({ documentId }) => documentId));
  assert.deepEqual(actual.map(({ score }) => score), expected.map(({ score }) => score));
});

test("HNSW search keeps global top k across 2,048 small segments", () => {
  const mappings = {
    properties: {
      vector: {
        type: "dense_vector",
        dims: 2,
        similarity: "l2_norm",
        index_options: { type: "hnsw" },
      },
    },
  };
  const documents = [];
  const vectorSegments = [];
  let sequenceNumber = 0;
  for (let segmentPosition = 0; segmentPosition < 2_048; segmentPosition += 1) {
    const segmentDocuments = Array.from({ length: 4 }, (_, offset) => {
      const position = segmentPosition * 4 + offset;
      return {
        id: `doc-${String(position).padStart(6, "0")}`,
        source: { vector: [position + 1, 0] },
        seqNo: sequenceNumber++,
        version: 1,
        primaryTerm: 1,
        indexedAt: "2026-01-01T00:00:00.000Z",
      };
    });
    documents.push(...segmentDocuments);
    const segment = buildVectorIndexSegment(segmentDocuments, mappings);
    assert.ok(segment);
    vectorSegments.push(segment);
  }
  const invertedIndex = createInvertedIndex();
  invertedIndex.vectorSegments = vectorSegments;
  const result = searchIndices([{
    metadata: { name: "many-leaves", settings: {}, mappings, aliases: {} },
    shardId: 0,
    documents: new Map(documents.map((document) => [document.id, document])),
    invertedIndex,
  }], {
    knn: { field: "vector", query_vector: [0, 0], k: 4, num_candidates: 4 },
    size: 4,
  });

  assert.deepEqual(result.hits.hits.map(({ _id }) => _id), ["doc-000000", "doc-000001", "doc-000002", "doc-000003"]);
});
