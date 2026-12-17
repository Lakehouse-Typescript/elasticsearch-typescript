import assert from "node:assert/strict";
import test from "node:test";

import { searchHnswVectorField, vectorSimilarity } from "../dist/core/vector-index.js";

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
