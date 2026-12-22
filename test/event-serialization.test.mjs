import assert from "node:assert/strict";
import test from "node:test";
import { serializeStoreEvent, storeEventForPersistence } from "../dist/core/rank-vector-storage.js";

test("serializes document events with the same persisted content", () => {
  const event = {
    type: "put-document", index: "orders",
    document: { id: "1", source: { name: "order", nested: { vectors: [[1, 2]], value: 3 } } },
  };
  const vectorEvent = structuredClone(event);
  vectorEvent.document.rankVectorValues = {
    "nested.vectors": { elementType: "float", dimensions: 2, vectors: [[1, 2]] },
  };
  for (const value of [event, vectorEvent, { type: "delete-document", index: "orders", id: "1" }]) {
    const original = structuredClone(value);
    assert.equal(serializeStoreEvent(value), JSON.stringify(storeEventForPersistence(value)));
    assert.deepEqual(value, original);
  }
});
