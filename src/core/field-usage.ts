import { ownValue } from "./safe-path.js";
import type { SearchIndexState, SearchRequest } from "./types.js";

export type FieldUsageStructure =
  | "terms"
  | "postings"
  | "proximity"
  | "positions"
  | "term_frequencies"
  | "offsets"
  | "payloads"
  | "stored_fields"
  | "doc_values"
  | "points"
  | "norms"
  | "term_vectors"
  | "knn_vectors";

export interface FieldUsageCounter {
  any: number;
  inverted_index: {
    terms: number;
    postings: number;
    proximity: number;
    positions: number;
    term_frequencies: number;
    offsets: number;
    payloads: number;
  };
  stored_fields: number;
  doc_values: number;
  points: number;
  norms: number;
  term_vectors: number;
  knn_vectors: number;
}

export type FieldUsageAccesses = Map<string, Set<FieldUsageStructure>>;

const numericFieldTypes = new Set([
  "byte", "short", "integer", "long", "unsigned_long", "half_float", "float", "double", "scaled_float", "date", "date_nanos",
]);

const docValueFieldTypes = new Set([
  "keyword", "constant_keyword", "wildcard", "ip", "version", "boolean", "byte", "short", "integer", "long", "unsigned_long",
  "half_float", "float", "double", "scaled_float", "date", "date_nanos", "geo_point", "geo_shape", "flattened", "histogram",
]);

function asObject(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function mappingForField(mappings: Record<string, unknown>, path: string): Record<string, unknown> | undefined {
  let mapping = mappings;
  for (const segment of path.split(".")) {
    const properties = asObject(mapping.properties) ?? {};
    const fields = asObject(mapping.fields) ?? {};
    const child = asObject(ownValue(properties, segment) ?? ownValue(fields, segment));
    if (!child) return undefined;
    mapping = child;
  }
  return mapping;
}

function hasDocValues(mapping: Record<string, unknown>): boolean {
  const type = String(mapping.type ?? "");
  return mapping.doc_values === true || mapping.doc_values !== false && docValueFieldTypes.has(type);
}

function globMatches(pattern: string, value: string): boolean {
  const source = [...pattern].map((character) => character === "*"
    ? ".*"
    : character === "?"
      ? "."
      : ".+^${}()|[]\\".includes(character) ? `\\${character}` : character).join("");
  const expression = new RegExp(`^${source}$`);
  return expression.test(value);
}

function collectMappedFieldNames(mappings: Record<string, unknown>, prefix = ""): string[] {
  const properties = asObject(mappings.properties) ?? {};
  return Object.entries(properties).flatMap(([name, rawMapping]) => {
    const mapping = asObject(rawMapping);
    if (!mapping) return [];
    const path = prefix ? `${prefix}.${name}` : name;
    const nested = collectMappedFieldNames(mapping, path);
    const multiFields = Object.entries(asObject(mapping.fields) ?? {}).flatMap(([multiName, rawMulti]) => {
      const field = asObject(rawMulti);
      if (!field) return [];
      const fieldPath = `${path}.${multiName}`;
      return [fieldPath, ...collectMappedFieldNames(field, fieldPath)];
    });
    return [path, ...nested, ...multiFields];
  });
}

function recordAccess(
  index: SearchIndexState,
  usages: FieldUsageAccesses,
  field: string,
  structures: FieldUsageStructure[],
): void {
  if (!field || field.startsWith("_")) return;
  const mapping = mappingForField(index.metadata.mappings, field);
  if (!mapping || mapping.index === false && !structures.includes("doc_values")) return;
  const access = usages.get(field) ?? new Set<FieldUsageStructure>();
  for (const structure of structures) access.add(structure);
  usages.set(field, access);
}

function recordInvertedIndexAccess(
  index: SearchIndexState,
  usages: FieldUsageAccesses,
  field: string,
  scored: boolean,
): void {
  const mapping = mappingForField(index.metadata.mappings, field);
  if (!mapping || mapping.index === false) return;
  const structures: FieldUsageStructure[] = ["terms", "postings"];
  if (scored) structures.push("term_frequencies", "norms");
  recordAccess(index, usages, field, structures);
}

function queryFields(value: unknown): Record<string, unknown> {
  return asObject(value) ?? {};
}

function fieldNamesFromQueryString(options: Record<string, unknown>, mappings: Record<string, unknown>): string[] {
  const configured = options.fields;
  if (Array.isArray(configured)) return configured.map((field) => String(field).split("^")[0] ?? "");
  if (typeof configured === "string") return configured.split(",").map((field) => field.trim().split("^")[0] ?? "").filter(Boolean);
  return collectMappedFieldNames(mappings).filter((field) => {
    const mapping = mappingForField(mappings, field);
    return mapping?.type === "text" || mapping?.type === "keyword" || mapping?.type === "match_only_text";
  });
}

function collectQueryAccesses(index: SearchIndexState, query: unknown, usages: FieldUsageAccesses): void {
  if (Array.isArray(query)) {
    for (const clause of query) collectQueryAccesses(index, clause, usages);
    return;
  }
  const object = asObject(query);
  if (!object) return;
  for (const [name, rawBody] of Object.entries(object)) {
    const body = asObject(rawBody);
    if (["term", "terms", "terms_set", "prefix", "wildcard", "regexp", "fuzzy", "range"].includes(name)) {
      for (const field of Object.keys(queryFields(rawBody))) {
        const mapping = mappingForField(index.metadata.mappings, field);
        if (name === "range" && mapping && numericFieldTypes.has(String(mapping.type))) {
          recordAccess(index, usages, field, ["points"]);
        } else {
          recordInvertedIndexAccess(index, usages, field, false);
        }
      }
      continue;
    }
    if (name === "exists") {
      const field = body?.field === undefined ? "" : String(body.field);
      if (field) recordInvertedIndexAccess(index, usages, field, false);
      continue;
    }
    if (["match", "match_phrase", "match_phrase_prefix", "match_bool_prefix", "multi_match"].includes(name)) {
      if (name === "multi_match") {
        const options = body ?? {};
        const fields = fieldNamesFromQueryString(options, index.metadata.mappings);
        for (const field of fields) recordInvertedIndexAccess(index, usages, field, true);
      } else {
        for (const field of Object.keys(queryFields(rawBody))) {
          if (name === "match_phrase" || name === "match_phrase_prefix") {
            const mapping = mappingForField(index.metadata.mappings, field);
            if (mapping?.type === "text" || mapping?.type === "match_only_text") {
              recordAccess(index, usages, field, ["terms", "postings", "proximity", "positions"]);
            } else {
              recordInvertedIndexAccess(index, usages, field, false);
            }
          } else recordInvertedIndexAccess(index, usages, field, true);
        }
      }
      continue;
    }
    if (name === "query_string" || name === "simple_query_string") {
      const options = body ?? {};
      for (const field of fieldNamesFromQueryString(options, index.metadata.mappings)) recordInvertedIndexAccess(index, usages, field, true);
      continue;
    }
    if (name === "knn" || name === "dense_vector") {
      const field = body?.field === undefined ? "" : String(body.field);
      const mapping = field ? mappingForField(index.metadata.mappings, field) : undefined;
      if (field && mapping?.type === "dense_vector" && mapping.index !== false) recordAccess(index, usages, field, ["knn_vectors"]);
      const filter = body?.filter;
      if (filter !== undefined) collectQueryAccesses(index, filter, usages);
      continue;
    }
    if (name === "geo_distance" || name === "geo_bounding_box" || name === "geo_polygon" || name === "geo_shape") {
      for (const field of Object.keys(queryFields(rawBody))) {
        const mapping = mappingForField(index.metadata.mappings, field);
        if (mapping?.type === "geo_point" || mapping?.type === "geo_shape") recordAccess(index, usages, field, ["points"]);
      }
      continue;
    }
    if (["bool", "constant_score", "nested", "dis_max", "boosting", "function_score", "script_score", "pinned", "rule"].includes(name)) {
      collectQueryAccesses(index, rawBody, usages);
      continue;
    }
    if (Array.isArray(rawBody)) {
      for (const clause of rawBody) collectQueryAccesses(index, clause, usages);
    } else if (body) {
      for (const child of Object.values(body)) collectQueryAccesses(index, child, usages);
    }
  }
}

function requestedFieldNames(value: unknown): string[] {
  const entries = Array.isArray(value) ? value : value === undefined ? [] : [value];
  return entries.flatMap((entry) => {
    if (typeof entry === "string") return [entry];
    const object = asObject(entry);
    return object?.field === undefined ? [] : [String(object.field)];
  });
}

function collectAggregationAccesses(
  index: SearchIndexState,
  definitions: unknown,
  usages: FieldUsageAccesses,
): void {
  const aggregations = asObject(definitions);
  if (!aggregations) return;
  for (const definitionValue of Object.values(aggregations)) {
    const definition = asObject(definitionValue);
    if (!definition) continue;
    const aggregation = Object.entries(definition).find(([key]) => !["aggs", "aggregations", "meta"].includes(key));
    const options = asObject(aggregation?.[1]);
    const field = options?.field === undefined ? "" : String(options.field);
    const mapping = field ? mappingForField(index.metadata.mappings, field) : undefined;
    if (field && mapping && hasDocValues(mapping)) recordAccess(index, usages, field, ["doc_values"]);
    collectAggregationAccesses(index, definition.aggs ?? definition.aggregations, usages);
  }
}

function recordDocValueFields(index: SearchIndexState, usages: FieldUsageAccesses, fields: string[]): void {
  const mappedNames = collectMappedFieldNames(index.metadata.mappings);
  for (const selector of fields) {
    const matched = selector.includes("*") || selector.includes("?")
      ? mappedNames.filter((field) => globMatches(selector, field))
      : [selector];
    for (const field of matched) {
      const mapping = mappingForField(index.metadata.mappings, field);
      if (mapping && hasDocValues(mapping)) recordAccess(index, usages, field, ["doc_values"]);
      if (mapping?.store === true) recordAccess(index, usages, field, ["stored_fields"]);
    }
  }
}

export function searchFieldUsage(index: SearchIndexState, request: SearchRequest): FieldUsageAccesses {
  const usages: FieldUsageAccesses = new Map();
  collectQueryAccesses(index, request.query, usages);
  collectQueryAccesses(index, request.retriever, usages);
  for (const rawKnn of Array.isArray(request.knn) ? request.knn : request.knn === undefined ? [] : [request.knn]) {
    const knn = asObject(rawKnn);
    const field = knn?.field === undefined ? "" : String(knn.field);
    const mapping = field ? mappingForField(index.metadata.mappings, field) : undefined;
    if (field && mapping?.type === "dense_vector" && mapping.index !== false) recordAccess(index, usages, field, ["knn_vectors"]);
    if (knn?.filter !== undefined) collectQueryAccesses(index, knn.filter, usages);
  }
  const sortEntries = Array.isArray(request.sort) ? request.sort : request.sort === undefined ? [] : [request.sort];
  for (const entry of sortEntries) {
    for (const field of Object.keys(asObject(entry) ?? {})) {
      const mapping = mappingForField(index.metadata.mappings, field);
      if (mapping && hasDocValues(mapping)) recordAccess(index, usages, field, ["doc_values"]);
    }
  }
  collectAggregationAccesses(index, request.aggs ?? request.aggregations, usages);
  recordDocValueFields(index, usages, requestedFieldNames(request.docvalue_fields));
  recordDocValueFields(index, usages, requestedFieldNames(request.fields));
  return usages;
}

export function emptyFieldUsageCounter(): FieldUsageCounter {
  return {
    any: 0,
    inverted_index: { terms: 0, postings: 0, proximity: 0, positions: 0, term_frequencies: 0, offsets: 0, payloads: 0 },
    stored_fields: 0,
    doc_values: 0,
    points: 0,
    norms: 0,
    term_vectors: 0,
    knn_vectors: 0,
  };
}

export function incrementFieldUsageCounter(counter: FieldUsageCounter, structures: Set<FieldUsageStructure>): void {
  counter.any += 1;
  for (const structure of structures) {
    if (structure === "terms" || structure === "postings" || structure === "proximity" || structure === "positions"
      || structure === "term_frequencies" || structure === "offsets" || structure === "payloads") {
      counter.inverted_index[structure] += 1;
    } else {
      counter[structure] += 1;
    }
  }
}

export function sumFieldUsageCounters(counters: Iterable<FieldUsageCounter>): Omit<FieldUsageCounter, "any"> & { any: string } {
  const total = emptyFieldUsageCounter();
  for (const counter of counters) {
    total.any += counter.any;
    for (const key of Object.keys(total.inverted_index) as Array<keyof FieldUsageCounter["inverted_index"]>) {
      total.inverted_index[key] += counter.inverted_index[key];
    }
    total.stored_fields += counter.stored_fields;
    total.doc_values += counter.doc_values;
    total.points += counter.points;
    total.norms += counter.norms;
    total.term_vectors += counter.term_vectors;
    total.knn_vectors += counter.knn_vectors;
  }
  return { ...total, any: String(total.any) };
}
