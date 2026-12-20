import assert from "node:assert/strict";
import test from "node:test";

import { createInvertedIndex } from "../dist/core/inverted-index.js";
import { searchIndices } from "../dist/core/query.js";
import {
  buildVectorIndexSegment,
  diskBbqSearchBudgets,
  searchDiskBbqVectorField,
  SharedMinCompetitiveScore,
} from "../dist/core/vector-index.js";

const mappings = {
  properties: {
    vector: {
      type: "dense_vector",
      dims: 2,
      similarity: "l2_norm",
      index_options: { type: "bbq_disk", bits: 2, cluster_size: 8 },
    },
  },
};

function makeDocuments(prefix, count, sequenceStart, offset) {
  return Array.from({ length: count }, (_, position) => ({
    id: `${prefix}-${String(position).padStart(4, "0")}`,
    source: { vector: [offset + position / 1_000, (position % 7) / 10_000] },
    version: 1,
    seqNo: sequenceStart + position,
    primaryTerm: 1,
    indexedAt: "2026-01-01T00:00:00.000Z",
  }));
}

test("Disk-BBQ search budgets match the 9.6 per-leaf and shard formulas", () => {
  assert.deepEqual(diskBbqSearchBudgets(10, [3]), {
    maximumRescoreOversample: 3,
    shardMergeBudget: 30,
    leafCollectorBudgets: [60],
  });
  assert.deepEqual(diskBbqSearchBudgets(10, [1.02]), {
    maximumRescoreOversample: 1.02,
    shardMergeBudget: 11,
    leafCollectorBudgets: [22],
  });
  assert.deepEqual(diskBbqSearchBudgets(10, [0.5]), {
    maximumRescoreOversample: 0.5,
    shardMergeBudget: 10,
    leafCollectorBudgets: [20],
  });
  assert.deepEqual(diskBbqSearchBudgets(10, [3, 0.5]), {
    maximumRescoreOversample: 3,
    shardMergeBudget: 30,
    leafCollectorBudgets: [60, 20],
  });
  assert.deepEqual(diskBbqSearchBudgets(10, [3, 0.5], 0), {
    maximumRescoreOversample: 0,
    shardMergeBudget: 10,
    leafCollectorBudgets: [20, 20],
  });
});

test("shared minimum competitive scores are monotonic and read-only views cannot publish", () => {
  const shared = SharedMinCompetitiveScore.create();
  const readOnly = shared.readOnly();
  assert.equal(shared.canPublish, true);
  assert.equal(readOnly.canPublish, false);
  assert.equal(shared.get(), Number.NEGATIVE_INFINITY);

  readOnly.publish(0.8);
  assert.equal(shared.get(), Number.NEGATIVE_INFINITY);
  shared.publish(0.6);
  assert.equal(readOnly.get(), 0.6);
  shared.publish(0.4);
  assert.equal(shared.get(), 0.6);
  shared.publish(0.9);
  assert.equal(readOnly.get(), 0.9);
  assert.equal(readOnly.readOnly(), readOnly);
});

test("Disk-BBQ leaf searches retain score ties at the shared cutoff", () => {
  const documents = makeDocuments("cutoff", 32, 0, 0.001);
  documents[1].source.vector = [...documents[0].source.vector];
  const segment = buildVectorIndexSegment(documents, mappings);
  assert.ok(segment);
  const fieldIndex = segment.diskBbqFields.get("vector");
  assert.ok(fieldIndex);
  const candidates = searchDiskBbqVectorField(fieldIndex, [0, 0], 64, 4, 100, undefined, 64);
  const minimumCompetitiveScore = candidates[0].score;
  const retainedTies = candidates.filter(({ score }) => score === minimumCompetitiveScore);
  const pruned = searchDiskBbqVectorField(fieldIndex, [0, 0], 64, 4, 100, undefined, 64, minimumCompetitiveScore);

  assert.ok(retainedTies.length >= 2);
  assert.deepEqual(pruned, candidates.filter(({ score }) => score >= minimumCompetitiveScore));
});

test("Disk-BBQ bounded collectors match full sorted results with overspill duplicates", () => {
  const documents = makeDocuments("heap", 512, 0, 0.001).map((document, position) => ({
    ...document,
    source: {
      vector: [
        ((position * 997) % 1009) / 1009,
        ((position * 733) % 1013) / 1013,
      ],
    },
  }));
  const segment = buildVectorIndexSegment(documents, mappings);
  assert.ok(segment);
  const fieldIndex = segment.diskBbqFields.get("vector");
  assert.ok(fieldIndex);
  assert.ok([...fieldIndex.vectors.values()].some((representations) => representations.length > 1));
  const allCandidates = searchDiskBbqVectorField(fieldIndex, [0.1, 0.2], 512, 10, 100, undefined, 512);
  const maximum = 24;
  const sharedScore = SharedMinCompetitiveScore.create();
  const boundedCandidates = searchDiskBbqVectorField(fieldIndex, [0.1, 0.2], maximum, 10, 100, undefined, 512, sharedScore);

  assert.deepEqual(boundedCandidates, allCandidates.slice(0, maximum));
  assert.equal(boundedCandidates.length, maximum);
  assert.equal(sharedScore.get(), boundedCandidates.at(-1).score);
});

test("Disk-BBQ bounded heaps keep deterministic document ordering at a tied cutoff", () => {
  const documents = Array.from({ length: 64 }, (_, position) => ({
    id: `tie-${String(position).padStart(4, "0")}`,
    seqNo: position,
    source: { vector: [0.25, 0.25] },
  }));
  const segment = buildVectorIndexSegment(documents, mappings);
  assert.ok(segment);
  const fieldIndex = segment.diskBbqFields.get("vector");
  assert.ok(fieldIndex);
  const allCandidates = searchDiskBbqVectorField(fieldIndex, [0, 0], 64, 8, 100, undefined, 64);
  const boundedCandidates = searchDiskBbqVectorField(fieldIndex, [0, 0], 24, 8, 100, undefined, 64);

  assert.equal(new Set(allCandidates.map(({ score }) => score)).size, 1);
  assert.deepEqual(boundedCandidates, allCandidates.slice(0, 24));
});

test("Disk-BBQ searches merge candidates across 128 vector segments", () => {
  const documents = [];
  const segments = [];
  let nextSequenceNumber = 0;
  for (let segmentPosition = 0; segmentPosition < 128; segmentPosition += 1) {
    const segmentDocumentCount = segmentPosition === 0 ? 32 : 8;
    const segmentDocuments = makeDocuments(
      `segment-${String(segmentPosition).padStart(3, "0")}`,
      segmentDocumentCount,
      nextSequenceNumber,
      segmentPosition === 0 ? 0.001 : 0.1 + segmentPosition / 1_000,
    );
    nextSequenceNumber += segmentDocumentCount;
    documents.push(...segmentDocuments);
    const segment = buildVectorIndexSegment(segmentDocuments, mappings);
    assert.ok(segment);
    segment.diskBbqFields.get("vector").rescoreOversample = segmentPosition === 0 ? 3 : 0.5;
    segments.push(segment);
  }
  const invertedIndex = createInvertedIndex();
  invertedIndex.vectorSegments = segments;
  const result = searchIndices([{
    metadata: { name: "multi-leaf", settings: {}, mappings, aliases: {} },
    shardId: 0,
    documents: new Map(documents.map((document) => [document.id, document])),
    invertedIndex,
  }], {
    knn: { field: "vector", query_vector: [0, 0], k: 4, num_candidates: 4, visit_percentage: 100 },
    size: 4,
  });

  const expected = [...documents]
    .map((document) => ({ id: document.id, distance: Math.hypot(...document.source.vector) }))
    .sort((left, right) => left.distance - right.distance || left.id.localeCompare(right.id))
    .slice(0, 4)
    .map(({ id }) => id);
  assert.deepEqual(result.hits.hits.map(({ _id }) => _id), expected);
  assert.equal(new Set(result.hits.hits.map(({ _id }) => _id)).size, 4);
});
