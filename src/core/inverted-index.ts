import type { DocumentSource, IndexedFieldDocument, InvertedField, InvertedIndex } from "./types.js";
import { analyzedTokens } from "./analysis.js";
import { indexDenseVectorFields, removeVectorDocument } from "./vector-index.js";

export function createInvertedIndex(): InvertedIndex {
  return { fields: new Map(), vectorFields: new Map() };
}

export function tokenize(value: unknown): string[] {
  return String(value ?? "").toLocaleLowerCase().match(/[\p{L}\p{N}_]+/gu) ?? [];
}

function isMappedField(mappings: Record<string, unknown> | undefined, path: string): boolean {
  if (!mappings) return true;
  let mapping: Record<string, unknown> = mappings;
  let dynamic = mapping.dynamic ?? true;
  for (const segment of path.split(".")) {
    const properties = mapping.properties !== null && typeof mapping.properties === "object" && !Array.isArray(mapping.properties)
      ? mapping.properties as Record<string, unknown>
      : {};
    const field = properties[segment];
    if (field === undefined) return dynamic !== false;
    if (field !== null && typeof field === "object" && !Array.isArray(field)) {
      mapping = field as Record<string, unknown>;
      dynamic = mapping.dynamic ?? dynamic;
    } else {
      return true;
    }
  }
  return true;
}

function isDenseVectorField(mappings: Record<string, unknown> | undefined, path: string): boolean {
  if (!mappings) return false;
  let mapping: Record<string, unknown> = mappings;
  for (const segment of path.split(".")) {
    const properties = mapping.properties !== null && typeof mapping.properties === "object" && !Array.isArray(mapping.properties)
      ? mapping.properties as Record<string, unknown>
      : {};
    const field = properties[segment];
    if (field === null || typeof field !== "object" || Array.isArray(field)) return false;
    mapping = field as Record<string, unknown>;
  }
  return mapping.type === "dense_vector";
}

function isGeoPointField(mappings: Record<string, unknown> | undefined, path: string): boolean {
  if (!mappings) return false;
  let mapping: Record<string, unknown> = mappings;
  for (const segment of path.split(".")) {
    const properties = mapping.properties !== null && typeof mapping.properties === "object" && !Array.isArray(mapping.properties)
      ? mapping.properties as Record<string, unknown>
      : {};
    const field = properties[segment];
    if (field === null || typeof field !== "object" || Array.isArray(field)) return false;
    mapping = field as Record<string, unknown>;
  }
  return mapping.type === "geo_point";
}

function isGeoShapeField(mappings: Record<string, unknown> | undefined, path: string): boolean {
  if (!mappings) return false;
  let mapping: Record<string, unknown> = mappings;
  for (const segment of path.split(".")) {
    const properties = mapping.properties !== null && typeof mapping.properties === "object" && !Array.isArray(mapping.properties)
      ? mapping.properties as Record<string, unknown>
      : {};
    const field = properties[segment];
    if (field === null || typeof field !== "object" || Array.isArray(field)) return false;
    mapping = field as Record<string, unknown>;
  }
  return mapping.type === "geo_shape";
}

function isCompletionField(mappings: Record<string, unknown> | undefined, path: string): boolean {
  if (!mappings) return false;
  let mapping: Record<string, unknown> = mappings;
  for (const segment of path.split(".")) {
    const properties = mapping.properties !== null && typeof mapping.properties === "object" && !Array.isArray(mapping.properties)
      ? mapping.properties as Record<string, unknown>
      : {};
    const fields = mapping.fields !== null && typeof mapping.fields === "object" && !Array.isArray(mapping.fields)
      ? mapping.fields as Record<string, unknown>
      : {};
    const field = properties[segment] ?? fields[segment];
    if (field === null || typeof field !== "object" || Array.isArray(field)) return false;
    mapping = field as Record<string, unknown>;
  }
  return mapping.type === "completion";
}

function mappedField(mappings: Record<string, unknown> | undefined, path: string): Record<string, unknown> | undefined {
  if (!mappings) return undefined;
  let mapping = mappings;
  for (const segment of path.split(".")) {
    const properties = mapping.properties !== null && typeof mapping.properties === "object" && !Array.isArray(mapping.properties)
      ? mapping.properties as Record<string, unknown>
      : {};
    const field = properties[segment];
    if (field === null || typeof field !== "object" || Array.isArray(field)) return undefined;
    mapping = field as Record<string, unknown>;
  }
  return mapping;
}

function collectFields(
  value: unknown,
  path: string,
  fields: Map<string, IndexedFieldDocument>,
  mappings?: Record<string, unknown>,
  settings?: Record<string, unknown>,
): void {
  if (path && (isDenseVectorField(mappings, path) || isGeoPointField(mappings, path)
    || isGeoShapeField(mappings, path) || isCompletionField(mappings, path))) return;
  if (Array.isArray(value)) {
    for (const entry of value) collectFields(entry, path, fields, mappings, settings);
    return;
  }
  if (value !== null && typeof value === "object") {
    for (const [key, entry] of Object.entries(value as Record<string, unknown>)) {
      collectFields(entry, path ? `${path}.${key}` : key, fields, mappings, settings);
    }
    return;
  }
  if (!path || value === null || value === undefined || !isMappedField(mappings, path)) return;
  const field = fields.get(path) ?? { terms: new Map<string, number>(), exactValues: new Set<string>(), length: 0 };
  const encoded = JSON.stringify(value);
  if (encoded !== undefined) field.exactValues.add(encoded);
  const mapping = mappedField(mappings, path);
  const type = String(mapping?.type ?? "text");
  const analyzer = String(mapping?.analyzer ?? (["keyword", "constant_keyword", "wildcard"].includes(type) ? "keyword" : "standard"));
  const valueTokens = analyzedTokens(String(value), analyzer, [], settings).map((entry) => entry.token);
  field.length += valueTokens.length;
  for (const term of valueTokens) field.terms.set(term, (field.terms.get(term) ?? 0) + 1);
  fields.set(path, field);
}

function addToPosting(index: Map<string, Set<string>>, key: string, id: string): void {
  const posting = index.get(key) ?? new Set<string>();
  posting.add(id);
  index.set(key, posting);
}

function removeFromPosting(index: Map<string, Set<string>>, key: string, id: string): void {
  const posting = index.get(key);
  if (!posting) return;
  posting.delete(id);
  if (posting.size === 0) index.delete(key);
}

export function indexDocument(
  index: InvertedIndex,
  id: string,
  source: DocumentSource,
  mappings?: Record<string, unknown>,
  settings?: Record<string, unknown>,
): void {
  removeDocument(index, id);
  const collected = new Map<string, IndexedFieldDocument>();
  collectFields(source, "", collected, mappings, settings);
  for (const [path, document] of collected) {
    const field: InvertedField = index.fields.get(path) ?? {
      postings: new Map(),
      exactPostings: new Map(),
      documents: new Map(),
      totalLength: 0,
    };
    field.documents.set(id, document);
    field.totalLength += document.length;
    for (const term of document.terms.keys()) addToPosting(field.postings, term, id);
    for (const value of document.exactValues) addToPosting(field.exactPostings, value, id);
    index.fields.set(path, field);
  }
  indexDenseVectorFields(index, id, source, mappings);
}

export function removeDocument(index: InvertedIndex, id: string): void {
  removeVectorDocument(index, id);
  for (const [path, field] of index.fields) {
    const document = field.documents.get(id);
    if (!document) continue;
    field.documents.delete(id);
    field.totalLength -= document.length;
    for (const term of document.terms.keys()) removeFromPosting(field.postings, term, id);
    for (const value of document.exactValues) removeFromPosting(field.exactPostings, value, id);
    if (field.documents.size === 0) index.fields.delete(path);
  }
}

export function termFrequency(index: InvertedIndex | undefined, field: string, term: string, id: string): number {
  return index?.fields.get(field)?.documents.get(id)?.terms.get(term) ?? 0;
}

export function documentFrequency(index: InvertedIndex | undefined, field: string, term: string): number | undefined {
  return index?.fields.get(field)?.postings.get(term)?.size;
}

export function averageFieldLength(index: InvertedIndex | undefined, field: string): number | undefined {
  const fieldIndex = index?.fields.get(field);
  if (!fieldIndex || fieldIndex.documents.size === 0) return undefined;
  return fieldIndex.totalLength / fieldIndex.documents.size;
}

export function fieldLength(index: InvertedIndex | undefined, field: string, id: string): number | undefined {
  return index?.fields.get(field)?.documents.get(id)?.length;
}

export function postingsForTerm(index: InvertedIndex, field: string, term: string): Set<string> | undefined {
  return index.fields.get(field)?.postings.get(term);
}

export function postingsForValue(index: InvertedIndex, field: string, value: unknown): Set<string> | undefined {
  const encoded = JSON.stringify(value);
  return encoded === undefined ? undefined : index.fields.get(field)?.exactPostings.get(encoded);
}

export function allIndexedIds(index: InvertedIndex): Set<string> {
  const ids = new Set<string>();
  for (const field of index.fields.values()) for (const id of field.documents.keys()) ids.add(id);
  return ids;
}
