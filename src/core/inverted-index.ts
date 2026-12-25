import type { DocumentSource, IndexedFieldDocument, InvertedField, InvertedIndex } from "./types.js";
import { indexedSource } from "./indexed-source.js";
import { hasCustomTokenization, indexedTerms } from "./analysis.js";
import { ownValue } from "./safe-path.js";
import { indexDenseVectorFields, removeVectorDocument } from "./vector-index.js";
import { parseGeoPoints } from "./geo.js";
import { geoShapeFromPoints, parseGeoShape, removeGeoShapeFieldDocument, setGeoShapeFieldDocument } from "./geo-shape.js";

export function createInvertedIndex(): InvertedIndex {
  return {
    fields: new Map(),
    geoShapeFields: new Map(),
    vectorFields: new Map(),
    diskBbqFields: new Map(),
    scalarQuantizedFlatFields: new Map(),
    vectorSegments: [],
    vectorDocumentSequenceNumbers: new Map(),
    vectorSegmentOwners: new Map(),
    unmappedFields: new Set(),
  };
}

export function hasIndexedFieldOverlap(index: InvertedIndex, addedFields: readonly string[]): boolean {
  const fields: Iterable<string>[] = [
    index.fields.keys(), index.unmappedFields, index.geoShapeFields.keys(), index.vectorFields.keys(),
    index.diskBbqFields.keys(), index.scalarQuantizedFlatFields.keys(),
  ];
  for (const segment of index.vectorSegments) {
    fields.push(segment.vectorFields.keys(), segment.diskBbqFields.keys(), segment.scalarQuantizedFlatFields.keys());
  }
  for (const paths of fields) {
    for (const path of paths) {
      if (addedFields.some((added) => path === added || path.startsWith(`${added}.`) || added.startsWith(`${path}.`))) {
        return true;
      }
    }
  }
  return false;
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
    const multiFields = mapping.fields !== null && typeof mapping.fields === "object" && !Array.isArray(mapping.fields)
      ? mapping.fields as Record<string, unknown>
      : {};
    const field = ownValue(properties, segment) ?? ownValue(multiFields, segment);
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
    const field = ownValue(properties, segment);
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
    const field = ownValue(properties, segment);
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
    const field = ownValue(properties, segment);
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
    const field = ownValue(properties, segment) ?? ownValue(fields, segment);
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
    const fields = mapping.fields !== null && typeof mapping.fields === "object" && !Array.isArray(mapping.fields)
      ? mapping.fields as Record<string, unknown>
      : {};
    const field = ownValue(properties, segment) ?? ownValue(fields, segment);
    if (field === null || typeof field !== "object" || Array.isArray(field)) return undefined;
    mapping = field as Record<string, unknown>;
  }
  return mapping;
}

interface FieldTarget {
  /** Whether a structure other than the posting lists holds the field. */
  separate: boolean;
  mapped: boolean;
  mapping: Record<string, unknown> | undefined;
}

function findFieldTarget(mappings: Record<string, unknown> | undefined, path: string): FieldTarget {
  const mapping = mappedField(mappings, path);
  return {
    separate: isDenseVectorField(mappings, path) || isGeoPointField(mappings, path)
      || isGeoShapeField(mappings, path) || isCompletionField(mappings, path)
      || mapping?.type === "semantic_text" || mapping?.type === "semantic" || mapping?.type === "sparse_vector",
    mapped: isMappedField(mappings, path),
    mapping,
  };
}

/** Mappings are never changed in place, so what they say about a path is only looked up for the first document. */
const fieldTargets = new WeakMap<Record<string, unknown>, Map<string, FieldTarget>>();

function fieldTarget(mappings: Record<string, unknown> | undefined, path: string): FieldTarget {
  if (!mappings) return findFieldTarget(mappings, path);
  let targets = fieldTargets.get(mappings);
  if (!targets) fieldTargets.set(mappings, targets = new Map());
  let target = targets.get(path);
  if (!target) {
    if (targets.size >= 10_000) targets.clear();
    targets.set(path, target = findFieldTarget(mappings, path));
  }
  return target;
}

function collectFieldValue(
  value: unknown,
  path: string,
  fields: Map<string, IndexedFieldDocument>,
  mapping: Record<string, unknown> | undefined,
  settings?: Record<string, unknown>,
  customTokenization = false,
): void {
  const ignoreAbove = Number(mapping?.ignore_above);
  const ignored = typeof value === "string" && Number.isSafeInteger(ignoreAbove) && ignoreAbove >= 0 && value.length > ignoreAbove;
  if (!ignored) {
    const field = fields.get(path) ?? { terms: new Map<string, number>(), exactValues: new Set<string>(), length: 0 };
    const encoded = JSON.stringify(value);
    if (encoded !== undefined) field.exactValues.add(encoded);
    const type = String(mapping?.type ?? "text");
    const analyzer = String(mapping?.analyzer ?? (["keyword", "constant_keyword", "wildcard"].includes(type) ? "keyword" : "standard"));
    const valueTokens = typeof value === "number" && Number.isSafeInteger(value) && value >= 0
      && mapping?.analyzer === undefined && !customTokenization
      ? [String(value)]
      : indexedTerms(String(value), analyzer, settings);
    field.length += valueTokens.length;
    for (const term of valueTokens) field.terms.set(term, (field.terms.get(term) ?? 0) + 1);
    fields.set(path, field);
  }
  const children = mapping?.fields;
  if (children === null || typeof children !== "object" || Array.isArray(children)) return;
  for (const [name, child] of Object.entries(children as Record<string, unknown>)) {
    if (child !== null && typeof child === "object" && !Array.isArray(child)) {
      collectFieldValue(value, path + "." + name, fields, child as Record<string, unknown>, settings, customTokenization);
    }
  }
}

function collectFields(
  value: unknown,
  path: string,
  fields: Map<string, IndexedFieldDocument>,
  mappings?: Record<string, unknown>,
  settings?: Record<string, unknown>,
  customTokenization = false,
): void {
  const target = path ? fieldTarget(mappings, path) : undefined;
  if (target?.separate) return;
  if (Array.isArray(value)) {
    for (const entry of value) collectFields(entry, path, fields, mappings, settings, customTokenization);
    return;
  }
  if (value !== null && typeof value === "object") {
    for (const [key, entry] of Object.entries(value as Record<string, unknown>)) {
      collectFields(entry, path ? `${path}.${key}` : key, fields, mappings, settings, customTokenization);
    }
    return;
  }
  if (!target?.mapped || value === null || value === undefined) return;
  collectFieldValue(value, path, fields, target.mapping, settings, customTokenization);
}

function addToPosting(index: Map<string, Set<string>>, key: string, id: string): void {
  let posting = index.get(key);
  if (!posting) index.set(key, posting = new Set());
  posting.add(id);
}

function removeFromPosting(index: Map<string, Set<string>>, key: string, id: string): void {
  const posting = index.get(key);
  if (!posting) return;
  posting.delete(id);
  if (posting.size === 0) index.delete(key);
}

function sourceFieldValue(source: DocumentSource, path: string): unknown {
  const segments = path.split(".");
  const read = (current: unknown, position: number): unknown => {
    if (position === segments.length) return current;
    if (Array.isArray(current)) {
      return current.flatMap((entry) => {
        const value = read(entry, position);
        return value === undefined ? [] : [value];
      });
    }
    if (current === null || typeof current !== "object") return undefined;
    const object = current as Record<string, unknown>;
    return Object.hasOwn(object, segments[position]!) ? read(object[segments[position]!], position + 1) : undefined;
  };
  return read(source, 0);
}

function indexGeoShapeFields(
  index: InvertedIndex,
  id: string,
  source: DocumentSource,
  mappings: Record<string, unknown> | undefined,
): void {
  if (!mappings) return;
  const visit = (mapping: Record<string, unknown>, prefix = ""): void => {
    const properties = mapping.properties !== null && typeof mapping.properties === "object" && !Array.isArray(mapping.properties)
      ? mapping.properties as Record<string, unknown>
      : {};
    for (const [name, rawField] of Object.entries(properties)) {
      if (rawField === null || typeof rawField !== "object" || Array.isArray(rawField)) continue;
      const field = rawField as Record<string, unknown>;
      const path = prefix ? prefix + "." + name : name;
      if (field.type === "geo_shape" || field.type === "geo_point") {
        const sourceValue = sourceFieldValue(source, path);
        const value = (sourceValue === null || sourceValue === undefined) && field.null_value !== undefined
          ? field.null_value
          : sourceValue;
        if (value === undefined || value === null) continue;
        try {
          const shape = field.type === "geo_point"
            ? geoShapeFromPoints(parseGeoPoints(value, {
              coerce: field.ignore_malformed === true,
              ignoreMalformed: field.ignore_malformed === true,
              ignoreZ: field.ignore_z_value !== false,
            }))
            : parseGeoShape(value, {
              coerce: field.coerce === true,
              ignoreZ: field.ignore_z_value !== false,
              orientation: field.orientation,
            });
          setGeoShapeFieldDocument(index.geoShapeFields, path, id, shape, source);
        } catch {
          continue;
        }
        continue;
      }
      if (field.properties !== null && typeof field.properties === "object" && !Array.isArray(field.properties)) {
        visit(field, path);
      }
    }
  };
  visit(mappings);
}

export function indexDocument(
  index: InvertedIndex,
  id: string,
  source: DocumentSource,
  mappings?: Record<string, unknown>,
  settings?: Record<string, unknown>,
  sequenceNumber = -1,
): void {
  removeDocument(index, id);
  // Vectors and shapes are indexed from the same values that a search compares them with.
  const indexed = indexedSource(source, mappings, settings);
  source = indexed.source;
  for (const path of indexed.unmapped) index.unmappedFields.add(path);
  const collected = new Map<string, IndexedFieldDocument>();
  collectFields(source, "", collected, mappings, settings, hasCustomTokenization(settings));
  for (const [path, document] of collected) {
    const field: InvertedField = index.fields.get(path) ?? {
      postings: new Map(),
      exactPostings: new Map(),
      documents: new Map(),
      totalLength: 0,
      revision: 0,
    };
    field.documents.set(id, document);
    field.totalLength += document.length;
    for (const term of document.terms.keys()) addToPosting(field.postings, term, id);
    const values = field.exactPostings.size;
    for (const value of document.exactValues) addToPosting(field.exactPostings, value, id);
    if (field.exactPostings.size !== values) field.revision += 1;
    index.fields.set(path, field);
  }
  indexGeoShapeFields(index, id, source, mappings);
  indexDenseVectorFields(index, id, source, mappings, sequenceNumber);
}

export function removeDocument(index: InvertedIndex, id: string): void {
  removeVectorDocument(index, id);
  removeGeoShapeFieldDocument(index.geoShapeFields, id);
  for (const [path, field] of index.fields) {
    const document = field.documents.get(id);
    if (!document) continue;
    field.documents.delete(id);
    field.totalLength -= document.length;
    for (const term of document.terms.keys()) removeFromPosting(field.postings, term, id);
    const values = field.exactPostings.size;
    for (const value of document.exactValues) removeFromPosting(field.exactPostings, value, id);
    if (field.exactPostings.size !== values) field.revision += 1;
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
