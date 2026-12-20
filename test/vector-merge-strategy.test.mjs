import assert from "node:assert/strict";
import test from "node:test";
import { Worker } from "node:worker_threads";

import { createInvertedIndex } from "../dist/core/inverted-index.js";
import {
  buildVectorIndexSegment,
  mergeVectorSegments,
  restoreDiskBbqVectorFields,
  selectDiskBbqMergeStrategy,
  searchDiskBbqVectorField,
  serializeDiskBbqVectorFields,
  vectorMergeTrainingProfiles,
} from "../dist/core/vector-index.js";

const mappings = {
  properties: {
    embedding: {
      type: "dense_vector",
      dims: 2,
      similarity: "l2_norm",
      index_options: { type: "bbq_disk", bits: 2, cluster_size: 8 },
    },
  },
};

function makeDocuments(prefix, count, sequenceStart, vectorAt) {
  return Array.from({ length: count }, (_, position) => ({
    id: `${prefix}-${String(position).padStart(4, "0")}`,
    seqNo: sequenceStart + position,
    source: { embedding: vectorAt(position) },
  }));
}

function centroidSignature(segment) {
  return [...segment.diskBbqFields.get("embedding").clusters.values()]
    .map(({ centroid }) => centroid)
    .sort((left, right) => left[0] - right[0] || left[1] - right[1]);
}

async function buildInMergeWorker(id, documents, diskBbqMergeProfiles) {
  const worker = new Worker(new URL("../dist/core/vector-merge-worker.js", import.meta.url));
  try {
    return await new Promise((resolve, reject) => {
      worker.once("message", resolve);
      worker.once("error", reject);
      worker.postMessage({ id, documents, mappings, diskBbqMergeProfiles });
    });
  } finally {
    await worker.terminate();
  }
}

test("Disk-BBQ tiered merge strategy follows the Elasticsearch 9.6 thresholds", () => {
  assert.equal(selectDiskBbqMergeStrategy([94, 33], [40, 4], 32), "FULL_REBUILD");
  assert.equal(selectDiskBbqMergeStrategy([800, 200], [40, 10], 32), "INSERTION");
  assert.equal(selectDiskBbqMergeStrategy([600, 400], [20, 12], 32), "CONCATENATION");
  assert.equal(selectDiskBbqMergeStrategy([600, 400], [20, 11], 32), "FULL_REBUILD");
  assert.throws(() => selectDiskBbqMergeStrategy([1], [], 32), RangeError);
});

test("small Disk-BBQ segments use exact centroid scans without building a centroid graph", () => {
  const vectorAt = (position) => [
    (position * 997) % 1009 / 1009,
    (position * 733) % 1013 / 1013,
  ];
  const documents = makeDocuments("small-graph", 512, 0, vectorAt);
  const segment = buildVectorIndexSegment(documents, mappings);
  assert.ok(segment);
  const fieldIndex = segment.diskBbqFields.get("embedding");
  assert.ok(fieldIndex);
  assert.ok(fieldIndex.clusters.size > 1 && fieldIndex.clusters.size < 10_000);
  assert.equal(fieldIndex.centroidGraph.activeNodeByDocument.size, 0);
  assert.ok([...fieldIndex.vectors.values()].some((vectors) => vectors.length > 1));

  const expected = searchDiskBbqVectorField(fieldIndex, [0.1, 0.2], 24, 10, 100, undefined, 64);
  const index = createInvertedIndex();
  index.vectorSegments = [segment];
  const serialized = serializeDiskBbqVectorFields(index);
  assert.ok(serialized);
  assert.equal(restoreDiskBbqVectorFields(index, serialized), true);
  const restoredField = index.vectorSegments[0].diskBbqFields.get("embedding");
  assert.ok(restoredField);
  assert.equal(restoredField.centroidGraph.activeNodeByDocument.size, 0);
  assert.deepEqual(searchDiskBbqVectorField(restoredField, [0.1, 0.2], 24, 10, 100, undefined, 64), expected);
});

test("partial exact centroid selection preserves deterministic nearest results", () => {
  const vectorAt = (position) => [
    (position * 997) % 1009 / 1009,
    (position * 733) % 1013 / 1013,
  ];
  const segment = buildVectorIndexSegment(makeDocuments("nearest", 2048, 0, vectorAt), mappings);
  assert.ok(segment);
  const fieldIndex = segment.diskBbqFields.get("embedding");
  assert.ok(fieldIndex);
  assert.ok(fieldIndex.clusters.size > 128);
  assert.deepEqual(
    searchDiskBbqVectorField(fieldIndex, [0.1, 0.2], 10, 10, 50, undefined, 64).map(({ documentId }) => documentId),
    [
      "nearest-0665",
      "nearest-1924",
      "nearest-0495",
      "nearest-1421",
      "nearest-1251",
      "nearest-0835",
      "nearest-1338",
      "nearest-0162",
      "nearest-1508",
      "nearest-1591",
    ],
  );
});

test("background and force merges use live source centroids when rebuilding a vector segment", async () => {
  const vectorAt = (position) => [
    (position * 997) % 1009 / 1009,
    (position * 733) % 1013 / 1013,
  ];
  const originalDocuments = makeDocuments("a", 400, 0, vectorAt);
  const incomingDocuments = makeDocuments("b", 100, 400, vectorAt);
  const documents = [...originalDocuments, ...incomingDocuments];
  const originalSegment = buildVectorIndexSegment(originalDocuments, mappings);
  const incomingSegment = buildVectorIndexSegment(incomingDocuments, mappings);
  assert.ok(originalSegment);
  assert.ok(incomingSegment);

  const profiles = vectorMergeTrainingProfiles([originalSegment, incomingSegment], documents);
  const fieldProfiles = profiles.embedding;
  assert.ok(fieldProfiles);
  assert.equal(fieldProfiles[0].vectorCount, originalDocuments.length);
  assert.ok(fieldProfiles[0].centroids.length >= 32);
  const partiallyLiveProfile = vectorMergeTrainingProfiles([originalSegment], originalDocuments.slice(1)).embedding;
  assert.equal(partiallyLiveProfile[0].vectorCount, originalDocuments.length - 1);
  assert.equal(
    partiallyLiveProfile[0].centroids.reduce((sum, { documentCount }) => sum + documentCount, 0),
    originalDocuments.length - 1,
  );
  assert.equal(selectDiskBbqMergeStrategy(
    fieldProfiles.map(({ vectorCount }) => vectorCount),
    fieldProfiles.map(({ centroids }) => centroids.length),
    8,
  ), "INSERTION");

  const workerResult = await buildInMergeWorker(1, documents, profiles);
  assert.equal(workerResult.merged, true);
  const seededExpected = workerResult.mergedSegment;
  const fullRebuild = buildVectorIndexSegment(documents, mappings);
  const index = createInvertedIndex();
  index.vectorSegments = [originalSegment, incomingSegment];

  assert.equal(mergeVectorSegments(index, documents, mappings, 1), true);
  assert.equal(index.vectorSegments.length, 1);
  const mergedSegment = index.vectorSegments[0];
  assert.ok(mergedSegment);
  assert.equal(mergedSegment.diskBbqFields.get("embedding")?.vectors.size, documents.length);
  assert.deepEqual(centroidSignature(mergedSegment), centroidSignature(seededExpected));
  assert.notDeepEqual(centroidSignature(mergedSegment), centroidSignature(fullRebuild));
});
