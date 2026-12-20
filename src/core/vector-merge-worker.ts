import { parentPort } from "node:worker_threads";
import { buildVectorIndexSegment, type DiskBbqMergeTrainingProfiles, type VectorSegmentDocument } from "./vector-index.js";

interface VectorMergeRequest {
  id: number;
  documents: VectorSegmentDocument[];
  mappings: Record<string, unknown>;
  diskBbqMergeProfiles?: DiskBbqMergeTrainingProfiles;
}

const parent = parentPort;
if (!parent) throw new Error("vector merge worker requires a parent port");

parent.on("message", (request: VectorMergeRequest) => {
  try {
    const mergedSegment = buildVectorIndexSegment(request.documents, request.mappings, {
      diskBbqMergeProfiles: request.diskBbqMergeProfiles ?? {},
    });
    if (!mergedSegment) throw new Error("selected vector merge documents produced no vectors");
    parent.postMessage({
      id: request.id,
      merged: true,
      mergedSegment,
    });
  } catch (error) {
    parent.postMessage({ id: request.id, error: error instanceof Error ? error.message : String(error) });
  }
});
