import assert from "node:assert/strict";
import test from "node:test";

import { vectorMergeSourceDocumentsAreCurrent } from "../dist/core/vector-index.js";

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
