import type { CcrRestoredShardCommit } from "./ccr-restore-store.js";
import { readLuceneFieldInfos } from "./lucene-field-info.js";
import { readLuceneLiveDocs } from "./lucene-live-docs.js";
import { readLuceneNumericDocValues, readLuceneSortedSetDocValues } from "./lucene-numeric-doc-values.js";
import { LuceneSegmentDirectory } from "./lucene-segment-directory.js";
import { readLuceneRestoredSegmentInfos } from "./lucene-segment-info.js";
import { readLuceneStoredFieldsChunkIndex } from "./lucene-stored-fields-index.js";
import { readLuceneStoredFieldsChunk, type LuceneStoredDocumentFields } from "./lucene-stored-fields.js";
import { primaryShardCount, shardForDocument } from "./routing.js";
import type { DocumentSource, IndexMetadata, StoredDocument } from "./types.js";
import { isStoredRankVectorValuesMap, restoreStoredDocumentSource } from "./rank-vector-storage.js";

export interface LuceneCommittedDocuments {
  nextSequenceNumber: number;
  primaryTerm: number;
  documents: StoredDocument[];
}

interface DocumentCandidate {
  id: string;
  segmentName: string;
  sourceType?: string;
  sourceValue?: string | Buffer | number | bigint;
  routing?: string;
  version: number;
  seqNo: number;
  primaryTerm: number;
  tombstone: boolean;
  docValues: Record<string, string[]>;
  rankVectorValues?: StoredDocument["rankVectorValues"];
}

function setting(settings: Record<string, unknown>, name: string): unknown {
  if (settings[name] !== undefined) return settings[name];
  let value: unknown = settings;
  for (const segment of name.split(".")) {
    if (value === null || typeof value !== "object" || Array.isArray(value)) return undefined;
    value = (value as Record<string, unknown>)[segment];
  }
  return value;
}

function record(value: unknown): Record<string, unknown> | undefined {
  if (value === null || typeof value !== "object" || Array.isArray(value)) return undefined;
  return value as Record<string, unknown>;
}

function enabled(value: unknown): boolean {
  return value === true || value === "true";
}

function keywordDocValueFields(mappings: Record<string, unknown>): Set<string> {
  const fields = new Set<string>();
  const visit = (mapping: Record<string, unknown>, path: string): void => {
    if (path && mapping.type === "keyword" && mapping.doc_values !== false) fields.add(path);
    const properties = record(mapping.properties) ?? {};
    for (const [name, value] of Object.entries(properties)) {
      const child = record(value);
      if (child) visit(child, path ? `${path}.${name}` : name);
    }
    const multiFields = record(mapping.fields) ?? {};
    for (const [name, value] of Object.entries(multiFields)) {
      const child = record(value);
      if (child) visit(child, path ? `${path}.${name}` : name);
    }
  };
  visit(mappings, "");
  return fields;
}

export function assertLuceneCcrRestoreSupported(metadata: IndexMetadata): void {
  const sourceMapping = record(metadata.mappings._source);
  const sourceMode = setting(metadata.settings, "index.mapping.source.mode") ?? sourceMapping?.mode;
  if (sourceMapping?.enabled === false || sourceMode === "disabled") {
    throw new Error("CCR shard restore requires enabled, stored [_source]");
  }
  if (sourceMode !== undefined && sourceMode !== "stored") {
    throw new Error(`CCR shard restore supports stored [_source], not [${String(sourceMode)}]`);
  }
  const indexMode = setting(metadata.settings, "index.mode");
  if (typeof indexMode === "string" && indexMode !== "standard") {
    throw new Error(`CCR shard restore supports standard index mode, not [${indexMode}]`);
  }
  if (enabled(setting(metadata.settings, "index.slice.enabled"))) {
    throw new Error("CCR shard restore does not support sliced index identities");
  }
  const idMapping = record(metadata.mappings._id);
  const columnarIdDefault = enabled(setting(metadata.settings, "index.mapping.use_columnar_id_mode_by_default"));
  if (idMapping?.mode === "columnar" || (columnarIdDefault && idMapping?.mode !== "document")) {
    throw new Error("CCR shard restore requires stored [_id] fields");
  }
  if (enabled(record(metadata.mappings._routing)?.doc_values)) {
    throw new Error("CCR shard restore does not support [_routing] stored in doc values");
  }
}

export function ccrRestoreNextSequenceNumber(commit: CcrRestoredShardCommit): number {
  const checkpoint = commit.commitUserData.local_checkpoint;
  if (checkpoint === undefined || !/^-?\d+$/.test(checkpoint)) {
    throw new Error("CCR restore commit is missing a valid [local_checkpoint]");
  }
  const localCheckpoint = Number(checkpoint);
  if (!Number.isSafeInteger(localCheckpoint) || localCheckpoint < -1 || localCheckpoint === Number.MAX_SAFE_INTEGER) {
    throw new Error(`CCR restore commit has invalid [local_checkpoint] [${checkpoint}]`);
  }
  const maxSequenceNumber = commit.commitUserData.max_seq_no;
  if (maxSequenceNumber === undefined || !/^-?\d+$/.test(maxSequenceNumber)) {
    throw new Error("CCR restore commit is missing a valid [max_seq_no]");
  }
  const maxSeqNo = Number(maxSequenceNumber);
  if (!Number.isSafeInteger(maxSeqNo) || maxSeqNo < localCheckpoint) {
    throw new Error(`CCR restore commit has invalid [max_seq_no] [${maxSequenceNumber}]`);
  }
  return localCheckpoint + 1;
}

function decodeUid(bytes: Buffer): string {
  if (bytes.length === 0) throw new Error("Lucene stored [_id] is empty");
  const marker = bytes[0]!;
  if (marker === 0xfe) {
    if (bytes.length < 2) throw new Error("Lucene stored [_id] has an empty numeric encoding");
    let id = "";
    for (let index = 1; index < bytes.length; index += 1) {
      const value = bytes[index]!;
      const high = value >>> 4;
      const low = value & 0x0f;
      if (high > 9) throw new Error("Lucene stored [_id] has an invalid numeric encoding");
      id += String.fromCharCode(48 + high);
      if (index === bytes.length - 1 && low === 0x0f) continue;
      if (low > 9) throw new Error("Lucene stored [_id] has an invalid numeric encoding");
      id += String.fromCharCode(48 + low);
    }
    if (!id) throw new Error("Lucene stored [_id] decodes to an empty ID");
    return id;
  }
  if (marker === 0xff) {
    if (bytes.length === 1) throw new Error("Lucene stored [_id] has an empty UTF-8 encoding");
    try {
      const id = new TextDecoder("utf-8", { fatal: true }).decode(bytes.subarray(1));
      if (!id) throw new Error("empty ID");
      return id;
    } catch {
      throw new Error("Lucene stored [_id] has an invalid UTF-8 encoding");
    }
  }
  if (marker === 0xfd) {
    if (bytes.length < 2 || bytes[1]! < 0xfd) throw new Error("Lucene stored [_id] has an invalid base64 escape");
    return bytes.subarray(1).toString("base64url");
  }
  return bytes.toString("base64url");
}

function oneField(fields: LuceneStoredDocumentFields, name: string) {
  const values = fields.fields.get(name) ?? [];
  if (values.length > 1) throw new Error(`Lucene stored document [${fields.docId}] has multiple [${name}] fields`);
  return values[0];
}

function requiredNumeric(
  values: Map<string, Map<number, bigint>>,
  field: string,
  docId: number,
  minimum: number,
): number {
  const value = values.get(field)?.get(docId);
  if (value === undefined || value < BigInt(minimum) || value > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new Error(`Lucene document [${docId}] has invalid [${field}] metadata`);
  }
  return Number(value);
}

function decodeSource(candidate: DocumentCandidate): DocumentSource {
  if (candidate.sourceType !== "binary" || !Buffer.isBuffer(candidate.sourceValue)) {
    throw new Error(`Lucene document for [_id] [${candidate.id}] in segment [${candidate.segmentName}] has no binary stored [_source]`);
  }
  let source: unknown;
  try {
    const json = new TextDecoder("utf-8", { fatal: true }).decode(candidate.sourceValue);
    source = JSON.parse(json) as unknown;
  } catch {
    throw new Error(`Lucene document for [_id] [${candidate.id}] in segment [${candidate.segmentName}] has non-JSON stored [_source]`);
  }
  if (source === null || typeof source !== "object" || Array.isArray(source)) {
    throw new Error(`Lucene document for [_id] [${candidate.id}] in segment [${candidate.segmentName}] has a non-object stored [_source]`);
  }
  return source as DocumentSource;
}

function candidateFromStoredDocument(
  fields: LuceneStoredDocumentFields,
  segmentName: string,
  numericValues: Map<string, Map<number, bigint>>,
  sortedSetValues: Map<string, Map<number, string[]>>,
): DocumentCandidate | undefined {
  const tombstoneValue = numericValues.get("_tombstone")?.get(fields.docId);
  const tombstone = tombstoneValue !== undefined && tombstoneValue !== 0n;
  const sourceField = oneField(fields, "_source");
  if (!sourceField && !tombstone) return undefined;
  if (sourceField && tombstone) throw new Error(`Lucene document [${fields.docId}] is both a source document and a tombstone`);

  const storedId = oneField(fields, "_id");
  if (!storedId && tombstone) return undefined;
  if (!storedId || storedId.type !== "binary" || !Buffer.isBuffer(storedId.value)) {
    throw new Error(`Lucene document [${fields.docId}] in segment [${segmentName}] has no binary stored [_id]`);
  }
  const id = decodeUid(storedId.value);
  const storedRouting = oneField(fields, "_routing");
  if (storedRouting && storedRouting.type !== "string") {
    throw new Error(`Lucene document [${fields.docId}] has an unsupported stored [_routing] value`);
  }
  const storedRankVectorValues = oneField(fields, "_rank_vector_values");
  let rankVectorValues: StoredDocument["rankVectorValues"];
  if (storedRankVectorValues) {
    if (storedRankVectorValues.type !== "binary" || !Buffer.isBuffer(storedRankVectorValues.value)) {
      throw new Error(`Lucene document [${fields.docId}] in segment [${segmentName}] has unsupported [_rank_vector_values]`);
    }
    try {
      const parsed: unknown = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(storedRankVectorValues.value));
      if (!isStoredRankVectorValuesMap(parsed)) throw new Error("invalid rank-vector values");
      rankVectorValues = parsed;
    } catch {
      throw new Error(`Lucene document [${fields.docId}] in segment [${segmentName}] has invalid [_rank_vector_values]`);
    }
  }
  const seqNo = requiredNumeric(numericValues, "_seq_no", fields.docId, 0);
  const primaryTerm = requiredNumeric(numericValues, "_primary_term", fields.docId, 1);
  const version = requiredNumeric(numericValues, "_version", fields.docId, 0);
  const docValues = Object.fromEntries([...sortedSetValues].flatMap(([name, valuesByDocument]) => {
    const values = valuesByDocument.get(fields.docId);
    return values === undefined ? [] : [[name, values]];
  }));
  return {
    id,
    segmentName,
    ...(sourceField ? { sourceType: sourceField.type, sourceValue: sourceField.value } : {}),
    ...(storedRouting ? { routing: storedRouting.value as string } : {}),
    version,
    seqNo,
    primaryTerm,
    tombstone,
    docValues,
    ...(rankVectorValues === undefined ? {} : { rankVectorValues }),
  };
}

function preferCandidate(current: DocumentCandidate, candidate: DocumentCandidate): boolean {
  if (candidate.seqNo !== current.seqNo) return candidate.seqNo > current.seqNo;
  if (candidate.tombstone !== current.tombstone) {
    throw new Error(`CCR restore found conflicting documents for [_id] [${candidate.id}] at sequence number [${candidate.seqNo}]`);
  }
  throw new Error(`CCR restore found duplicate documents for [_id] [${candidate.id}] at sequence number [${candidate.seqNo}]`);
}

export async function readLuceneCommittedDocuments(
  commit: CcrRestoredShardCommit,
  metadata: IndexMetadata,
  shardId: number,
): Promise<LuceneCommittedDocuments> {
  const nextSequenceNumber = ccrRestoreNextSequenceNumber(commit);
  const segments = await readLuceneRestoredSegmentInfos(commit);
  const candidates = new Map<string, DocumentCandidate>();
  let liveDocumentCount = 0;
  let primaryTerm = 1;

  for (const segment of segments) {
    const directory = await LuceneSegmentDirectory.open(commit, segment);
    try {
      const [fieldInfos, liveDocs, chunkIndex] = await Promise.all([
        (async () => {
          const fieldFile = await directory.openFile(`${segment.name}.fnm`);
          return readLuceneFieldInfos(fieldFile.name, await fieldFile.readAll(), segment);
        })(),
        readLuceneLiveDocs(directory, segment),
        readLuceneStoredFieldsChunkIndex(directory, segment),
      ]);
      const numericValues = await readLuceneNumericDocValues(directory, segment, fieldInfos);
      const sortedSetValues = await readLuceneSortedSetDocValues(
        directory,
        segment,
        fieldInfos,
        keywordDocValueFields(metadata.mappings),
      );
      const storedFieldsFile = await directory.openFile(`${segment.name}.fdt`);
      for (let chunkNumber = 0; chunkNumber < chunkIndex.chunkCount; chunkNumber += 1) {
        const documents = await readLuceneStoredFieldsChunk(storedFieldsFile, chunkIndex, chunkNumber, fieldInfos);
        for (const fields of documents) {
          if (!liveDocs.isLive(fields.docId)) continue;
          liveDocumentCount += 1;
          const documentPrimaryTerm = numericValues.get("_primary_term")?.get(fields.docId);
          if (documentPrimaryTerm !== undefined) {
            if (documentPrimaryTerm < 1n || documentPrimaryTerm > BigInt(Number.MAX_SAFE_INTEGER)) {
              throw new Error(`Lucene document [${fields.docId}] has invalid [_primary_term] metadata`);
            }
            primaryTerm = Math.max(primaryTerm, Number(documentPrimaryTerm));
          }
          const candidate = candidateFromStoredDocument(fields, segment.name, numericValues, sortedSetValues);
          if (!candidate) continue;
          const current = candidates.get(candidate.id);
          if (!current || preferCandidate(current, candidate)) candidates.set(candidate.id, candidate);
        }
      }
    } finally {
      await directory.close();
    }
  }

  if (liveDocumentCount !== commit.numDocs) {
    throw new Error(`CCR restore commit reports [${commit.numDocs}] live documents but its segments contain [${liveDocumentCount}]`);
  }
  const documents: StoredDocument[] = [];
  for (const candidate of candidates.values()) {
    if (candidate.tombstone) continue;
    const source = decodeSource(candidate);
    const routedShard = shardForDocument(metadata, candidate.id, candidate.routing);
    if (routedShard !== shardId) {
      throw new Error(`CCR restored document [${candidate.id}] routes to shard [${routedShard}], expected [${shardId}]`);
    }
    documents.push(restoreStoredDocumentSource({
      id: candidate.id,
      shardId,
      source,
      ...(candidate.rankVectorValues === undefined ? {} : { rankVectorValues: candidate.rankVectorValues }),
      version: candidate.version,
      seqNo: candidate.seqNo,
      primaryTerm: candidate.primaryTerm,
      docValues: candidate.docValues,
      indexedAt: commit.createdAt,
      ...(candidate.routing === undefined ? {} : { routing: candidate.routing }),
    }));
  }
  if (primaryShardCount(metadata) <= shardId) throw new Error(`CCR follower index [${metadata.name}] has no shard [${shardId}]`);
  return { nextSequenceNumber, primaryTerm, documents };
}
