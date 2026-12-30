import {
  sealVectorSegment, serializeDiskBbqVectorFields, storedDenseVector,
  vectorSegmentDescriptors,
} from "../vector-index.js";
import { cloneStoredDocument } from "../rank-vector-storage.js";
import type { IndexShardState, LuceneSegmentState, StoredDocument } from "../types.js";
import { getFieldValue, objectRecord } from "./fields.js";

export function prepareVectorShardSnapshot(
  index: IndexShardState["invertedIndex"],
  shardDocuments: Iterable<StoredDocument>,
  mappings: Record<string, unknown>,
  onSegmentSealed?: () => void,
): {
  diskBbqVectors: string | undefined;
  vectorSegments: Array<Array<[string, number]>>;
} {
  const documents = [...shardDocuments];
  if (sealVectorSegment(index, documents, mappings)) onSegmentSealed?.();
  const diskBbqVectors = serializeDiskBbqVectorFields(index);
  return {
    diskBbqVectors,
    vectorSegments: vectorSegmentDescriptors(index),
  };
}

export function appendLuceneSegmentDocument(shard: IndexShardState, document: StoredDocument): void {
  let segment = shard.luceneSegments.find((candidate) => candidate.generation === shard.activeLuceneSegmentGeneration);
  if (!segment) {
    const generation = shard.nextLuceneSegmentGeneration;
    shard.nextLuceneSegmentGeneration += 1;
    segment = { generation, documents: [], committed: false, search: true };
    shard.luceneSegments.push(segment);
    shard.activeLuceneSegmentGeneration = generation;
  }
  segment.documents.push(cloneStoredDocument(document));
}

export function sealActiveLuceneSegment(shard: IndexShardState): void {
  const active = shard.luceneSegments.find((segment) => segment.generation === shard.activeLuceneSegmentGeneration);
  if (active) active.search = true;
  shard.activeLuceneSegmentGeneration = undefined;
}

export function luceneSegmentsForSnapshot(shard: IndexShardState): LuceneSegmentState[] {
  return shard.luceneSegments.map((segment) => ({
    ...segment,
    documents: segment.documents.map(cloneStoredDocument),
    committed: true,
  }));
}

export function markLuceneSegmentsCommitted(shard: IndexShardState): void {
  for (const segment of shard.luceneSegments) segment.committed = true;
  sealActiveLuceneSegment(shard);
}

export function createLuceneSegmentsFromDocuments(
  startingGeneration: number,
  documents: Iterable<StoredDocument>,
  committed: boolean,
): { segments: LuceneSegmentState[]; nextGeneration: number } {
  const storedDocuments = [...documents].map(cloneStoredDocument);
  if (storedDocuments.length === 0) return { segments: [], nextGeneration: startingGeneration };
  return {
    segments: [{
      generation: startingGeneration,
      documents: storedDocuments,
      committed,
      search: true,
    }],
    nextGeneration: startingGeneration + 1,
  };
}

export function restoreLuceneSegments(shard: IndexShardState, segments: LuceneSegmentState[] | undefined, nextGeneration?: number): void {
  if (segments === undefined) {
    const restored = createLuceneSegmentsFromDocuments(0, shard.documents.values(), true);
    shard.luceneSegments = restored.segments;
    shard.nextLuceneSegmentGeneration = restored.nextGeneration;
  } else {
    shard.luceneSegments = segments.map((segment) => ({
      ...segment,
      documents: segment.documents.map(cloneStoredDocument),
    }));
    const maximumGeneration = shard.luceneSegments.reduce((maximum, segment) => Math.max(maximum, segment.generation), -1);
    shard.nextLuceneSegmentGeneration = Math.max(nextGeneration ?? 0, maximumGeneration + 1);
  }
  shard.activeLuceneSegmentGeneration = undefined;
}

export function replaceLuceneSegmentsWithDocuments(shard: IndexShardState, documents: Iterable<StoredDocument>, committed = false): void {
  const replacement = createLuceneSegmentsFromDocuments(shard.nextLuceneSegmentGeneration, documents, committed);
  shard.luceneSegments = replacement.segments;
  shard.nextLuceneSegmentGeneration = replacement.nextGeneration;
  shard.activeLuceneSegmentGeneration = undefined;
}

export function mergeLuceneSegments(shard: IndexShardState, maxNumSegments: number, onlyExpungeDeletes: boolean): void {
  sealActiveLuceneSegment(shard);
  const isLiveDocument = (document: StoredDocument): boolean => shard.documents.get(document.id)?.seqNo === document.seqNo;
  if (onlyExpungeDeletes) {
    const hasDeletedDocuments = shard.luceneSegments.some((segment) => segment.documents.some((document) => !isLiveDocument(document)));
    if (!hasDeletedDocuments) return;
    const merged = shard.luceneSegments
      .map((segment) => segment.documents.filter(isLiveDocument))
      .filter((documents) => documents.length > 0);
    const replacement: LuceneSegmentState[] = [];
    for (const documents of merged) {
      const next = createLuceneSegmentsFromDocuments(shard.nextLuceneSegmentGeneration, documents, false);
      replacement.push(...next.segments);
      shard.nextLuceneSegmentGeneration = next.nextGeneration;
    }
    shard.luceneSegments = replacement;
    shard.activeLuceneSegmentGeneration = undefined;
    return;
  }

  const targetSegmentCount = maxNumSegments === -1 ? 1 : maxNumSegments;
  const liveDocuments = [...shard.documents.values()].sort((left, right) => left.id.localeCompare(right.id));
  if (shard.luceneSegments.length <= targetSegmentCount
    && shard.luceneSegments.every((segment) => segment.documents.every(isLiveDocument))) return;
  const count = Math.min(targetSegmentCount, liveDocuments.length);
  const replacement: LuceneSegmentState[] = [];
  for (let segmentIndex = 0; segmentIndex < count; segmentIndex += 1) {
    const start = Math.floor(segmentIndex * liveDocuments.length / count);
    const end = Math.floor((segmentIndex + 1) * liveDocuments.length / count);
    const next = createLuceneSegmentsFromDocuments(shard.nextLuceneSegmentGeneration, liveDocuments.slice(start, end), false);
    replacement.push(...next.segments);
    shard.nextLuceneSegmentGeneration = next.nextGeneration;
  }
  shard.luceneSegments = replacement;
  shard.activeLuceneSegmentGeneration = undefined;
}

function luceneVectorFormatName(indexType: string): string | undefined {
  switch (indexType) {
    case "hnsw": return "ES93HnswVectorsFormat";
    case "int8_hnsw":
    case "int4_hnsw": return "ES94HnswScalarQuantizedVectorsFormat";
    case "bbq_hnsw": return "ES93HnswBinaryQuantizedVectorsFormat";
    case "flat": return "ES93FlatVectorFormat";
    case "int8_flat":
    case "int4_flat": return "ES94ScalarQuantizedVectorsFormat";
    case "bbq_flat": return "ES93BinaryQuantizedVectorsFormat";
    case "bbq_disk": return "ES950DiskBBQVectorsFormat";
    default: return undefined;
  }
}

export function vectorFormatAttributesForSegment(
  documents: StoredDocument[],
  mappings: Record<string, unknown>,
): Record<string, string> {
  const fieldsByFormat = new Map<string, Set<string>>();
  const visit = (properties: Record<string, unknown>, prefix = ""): void => {
    for (const [field, rawMapping] of Object.entries(properties)) {
      const mapping = objectRecord(rawMapping);
      if (!mapping) continue;
      const path = prefix ? `${prefix}.${field}` : field;
      if (mapping.type === "dense_vector") {
        if (mapping.index === false) continue;
        const elementType = String(mapping.element_type ?? "float");
        const dimensions = Number(mapping.dims);
        const hasVector = documents.some((document) => storedDenseVector(
          getFieldValue(document.source, path),
          elementType,
          Number.isSafeInteger(dimensions) && dimensions > 0 ? dimensions : undefined,
        ) !== undefined);
        if (!hasVector) continue;
        const indexOptions = objectRecord(mapping.index_options);
        const formatName = luceneVectorFormatName(String(indexOptions?.type ?? "hnsw"));
        if (!formatName) continue;
        const fields = fieldsByFormat.get(formatName) ?? new Set<string>();
        fields.add(path);
        fieldsByFormat.set(formatName, fields);
      } else {
        const nestedProperties = objectRecord(mapping.properties);
        if (nestedProperties) visit(nestedProperties, path);
      }
    }
  };
  const rootProperties = objectRecord(mappings.properties);
  if (rootProperties) visit(rootProperties);
  return Object.fromEntries([...fieldsByFormat]
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([format, fields]) => [format, `[${[...fields].sort().join(", ")}]`]));
}
