import assert from "node:assert/strict";
import test from "node:test";

import { vectorMergeWorkerLimit } from "../dist/core/engine.js";
import { planVectorSegmentMerge, shouldMergeVectorSegments, vectorMergeSourceDocumentsAreCurrent } from "../dist/core/vector-index.js";

test("background vector merging uses a processor-derived concurrency limit", () => {
  assert.equal(vectorMergeWorkerLimit(1), 1);
  assert.equal(vectorMergeWorkerLimit(2), 1);
  assert.equal(vectorMergeWorkerLimit(8), 4);
  assert.equal(vectorMergeWorkerLimit(20), 10);
  assert.throws(() => vectorMergeWorkerLimit(0), RangeError);
  assert.throws(() => vectorMergeWorkerLimit(1.5), RangeError);
});

test("vector merge source checks allow unrelated writes and reject changed source documents", () => {
  const expected = [["selected-a", 3], ["selected-b", 8]];
  const currentDocuments = new Map([
    ["selected-a", { seqNo: 3 }],
    ["selected-b", { seqNo: 8 }],
    ["unrelated", { seqNo: 12 }],
  ]);

  assert.equal(vectorMergeSourceDocumentsAreCurrent(expected, currentDocuments), true);
  currentDocuments.set("selected-b", { seqNo: 13 });
  assert.equal(vectorMergeSourceDocumentsAreCurrent(expected, currentDocuments), false);
  currentDocuments.delete("selected-a");
  assert.equal(vectorMergeSourceDocumentsAreCurrent(expected, currentDocuments), false);
});

test("vector merge trigger honors delete pressure below the segment-count limit", () => {
  const policy = {
    type: "tiered",
    mergesEnabled: true,
    segmentsPerTier: 8,
    maxMergeAtOnce: 16,
    maxMergedSegmentBytes: 10_000_000,
    floorSegmentBytes: 16,
    mergeFactor: 32,
    deletesPctAllowed: 20,
    maxMergeAtOnceExplicit: 30,
    expungeDeletesAllowedPct: 10,
  };
  const makeSegment = (documentCount, liveDocumentCount, estimatedBytes) => ({
    documentSequenceNumbers: new Map(Array.from({ length: documentCount }, (_, position) => [`doc-${position}`, position])),
    vectorFields: new Map(),
    diskBbqFields: new Map(),
    scalarQuantizedFlatFields: new Map(),
    liveDocumentCount,
    estimatedBytes,
  });
  const staleSegment = makeSegment(100, 70, 1_000);
  const healthySegment = makeSegment(100, 80, 1_000);

  assert.equal(shouldMergeVectorSegments([staleSegment], policy), true);
  assert.equal(shouldMergeVectorSegments([healthySegment], policy), false);
  assert.equal(shouldMergeVectorSegments([staleSegment], { ...policy, mergesEnabled: false }), false);

  const plan = planVectorSegmentMerge([staleSegment], policy);
  assert.deepEqual(plan.mergePositions, [0]);
  assert.deepEqual(plan.vectorSegmentOrder, [null]);
});
