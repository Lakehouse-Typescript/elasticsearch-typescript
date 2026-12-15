import { badRequest } from "./errors.js";
import { aggregateDocuments, matchesStoredQuery } from "./query.js";
import type { DocumentSource, StoredDocument } from "./types.js";

export interface SecurityQueryRecord {
  id: string;
  source: DocumentSource;
}

export interface SecurityQuerySort {
  field: string;
  order: "asc" | "desc";
}

export interface SecurityQueryOptions {
  query?: unknown;
  from: number;
  size: number;
  sort?: unknown;
  searchAfter?: unknown;
  aggregations?: unknown;
  matchAsKeyword?: boolean;
  queryableFields: readonly string[];
  sortableFields: readonly string[];
}

export interface SecurityQueryHit<T extends SecurityQueryRecord> {
  record: T;
  sortValues?: unknown[];
}

export interface SecurityQueryResult<T extends SecurityQueryRecord> {
  total: number;
  hits: SecurityQueryHit<T>[];
  aggregations?: Record<string, unknown>;
}

function asRecord(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function fieldIsAllowed(field: string, fields: readonly string[]): boolean {
  const normalized = field.replace(/\^\d+(?:\.\d+)?$/, "");
  return fields.some((allowed) => allowed === "*" || normalized === allowed
    || allowed.endsWith(".*") && normalized.startsWith(allowed.slice(0, -1)));
}

function validateField(field: string, fields: readonly string[]): void {
  if (!fieldIsAllowed(field, fields)) throw badRequest(`security query field [${field}] is not searchable`);
}

function queryClauses(value: unknown): unknown[] {
  return Array.isArray(value) ? value : value === undefined ? [] : [value];
}

function validateSecurityQuery(query: unknown, fields: readonly string[], depth = 0): void {
  if (depth > 20) throw badRequest("security query exceeds the maximum nesting depth");
  const clause = asRecord(query);
  if (!clause || Object.keys(clause).length !== 1) throw badRequest("security query must contain exactly one query type");
  const [[name, body]] = Object.entries(clause) as [[string, unknown]];
  if (name === "match_all" || name === "match_none") {
    if (!asRecord(body) || Object.keys(asRecord(body)!).some((key) => key !== "boost" && key !== "_name")) {
      throw badRequest(`[${name}] query must be an object`);
    }
    return;
  }
  if (name === "bool") {
    const bool = asRecord(body);
    if (!bool) throw badRequest("[bool] query must be an object");
    const allowed = new Set(["must", "filter", "should", "must_not", "minimum_should_match", "boost", "_name"]);
    const unknown = Object.keys(bool).find((key) => !allowed.has(key));
    if (unknown) throw badRequest(`unknown [bool] query field [${unknown}]`);
    for (const key of ["must", "filter", "should", "must_not"]) {
      for (const nested of queryClauses(bool[key])) validateSecurityQuery(nested, fields, depth + 1);
    }
    return;
  }
  if (["term", "terms", "match", "prefix", "wildcard", "range"].includes(name)) {
    const entries = asRecord(body);
    if (!entries || Object.keys(entries).length === 0) throw badRequest(`[${name}] query must contain fields`);
    for (const field of Object.keys(entries)) validateField(field, fields);
    return;
  }
  if (name === "exists") {
    const options = asRecord(body);
    if (typeof options?.field !== "string") throw badRequest("[exists] query requires a [field]");
    validateField(options.field, fields);
    return;
  }
  if (name === "ids") {
    const options = asRecord(body);
    if (!(typeof options?.values === "string" || Array.isArray(options?.values) && options.values.every((value) => typeof value === "string"))) {
      throw badRequest("[ids] query requires [values] as a string or an array of strings");
    }
    return;
  }
  if (name === "simple_query_string") {
    const options = asRecord(body);
    if (typeof options?.query !== "string") throw badRequest("[simple_query_string] query requires a [query] string");
    if (options.fields !== undefined) {
      if (!Array.isArray(options.fields) || !options.fields.every((field) => typeof field === "string")) {
        throw badRequest("[simple_query_string.fields] must be an array of field names");
      }
      for (const field of options.fields as string[]) if (field.replace(/\^\d+(?:\.\d+)?$/, "") !== "*") validateField(field, fields);
    }
    return;
  }
  throw badRequest(`security query type [${name}] is not supported`);
}

export function validateDocumentSecurityQuery(query: unknown): unknown {
  const parsed: unknown = typeof query === "string" ? JSON.parse(query) : query;
  validateSecurityQuery(parsed, ["*"]);
  return parsed;
}

const SECURITY_AGGREGATION_TYPES = new Set([
  "terms", "range", "date_range", "missing", "cardinality", "value_count", "composite", "filter", "filters",
]);

function validateSecurityAggregations(value: unknown, fields: readonly string[], depth = 0): void {
  if (depth > 20) throw badRequest("security aggregations exceed the maximum nesting depth");
  const definitions = asRecord(value);
  if (!definitions) throw badRequest("security [aggregations] must be an object");
  for (const [name, rawDefinition] of Object.entries(definitions)) {
    const definition = asRecord(rawDefinition);
    if (!definition) throw badRequest(`security aggregation [${name}] must be an object`);
    const aggregationEntries = Object.entries(definition).filter(([key]) => !["aggs", "aggregations", "meta"].includes(key));
    if (aggregationEntries.length !== 1) throw badRequest(`security aggregation [${name}] must contain exactly one aggregation type`);
    const [[type, rawOptions]] = aggregationEntries as [[string, unknown]];
    if (!SECURITY_AGGREGATION_TYPES.has(type)) throw badRequest(`security aggregation type [${type}] is not supported`);
    const options = asRecord(rawOptions);
    if (!options) throw badRequest(`security aggregation [${type}] options must be an object`);
    if (["terms", "range", "date_range", "missing", "cardinality", "value_count"].includes(type)) {
      if (typeof options.field !== "string") throw badRequest(`security aggregation [${type}] requires a [field]`);
      validateField(options.field, fields);
    }
    if (type === "filter") validateSecurityQuery(rawOptions, fields);
    if (type === "filters") {
      const filters = asRecord(options.filters);
      if (!filters) throw badRequest("security [filters] aggregation requires a [filters] object");
      for (const filter of Object.values(filters)) validateSecurityQuery(filter, fields);
    }
    if (type === "composite") {
      if (!Array.isArray(options.sources) || options.sources.length === 0) {
        throw badRequest("security [composite] aggregation requires a non-empty [sources] array");
      }
      for (const source of options.sources) {
        const sourceRecord = asRecord(source);
        if (!sourceRecord || Object.keys(sourceRecord).length !== 1) throw badRequest("security composite sources must identify one source");
        const [[, rawSource]] = Object.entries(sourceRecord) as [[string, unknown]];
        const sourceTypes = asRecord(rawSource);
        if (!sourceTypes || Object.keys(sourceTypes).length !== 1) throw badRequest("security composite sources must identify one source type");
        const [[sourceType, rawSourceOptions]] = Object.entries(sourceTypes) as [[string, unknown]];
        const sourceOptions = asRecord(rawSourceOptions);
        if (!sourceOptions || !["terms", "range", "histogram", "date_histogram"].includes(sourceType)) {
          throw badRequest(`security composite source [${sourceType}] is not supported`);
        }
        if (typeof sourceOptions.field !== "string") throw badRequest(`security composite source [${sourceType}] requires a [field]`);
        validateField(sourceOptions.field, fields);
      }
    }
    const children = definition.aggs ?? definition.aggregations;
    if (children !== undefined) validateSecurityAggregations(children, fields, depth + 1);
  }
}

function normalizeSecurityQuery(query: unknown, fields: readonly string[], keywordMatch = false): unknown {
  const clause = asRecord(query);
  if (!clause || Object.keys(clause).length !== 1) return query;
  const [[name, body]] = Object.entries(clause) as [[string, unknown]];
  if (name === "bool") {
    const bool = asRecord(body);
    if (!bool) return query;
    return { bool: Object.fromEntries(Object.entries(bool).map(([key, value]) => [
      key,
      ["must", "filter", "should", "must_not"].includes(key)
        ? (Array.isArray(value) ? value.map((nested) => normalizeSecurityQuery(nested, fields, keywordMatch)) : normalizeSecurityQuery(value, fields, keywordMatch))
        : value,
    ])) };
  }
  if (name === "ids") {
    const options = asRecord(body);
    if (typeof options?.values === "string") return { ids: { ...options, values: [options.values] } };
    return query;
  }
  if (name === "simple_query_string") {
    const options = asRecord(body);
    if (!options) return query;
    const configuredFields = Array.isArray(options.fields) ? options.fields as string[] : [...fields];
    const safeFields = configuredFields.flatMap((field) => field.replace(/\^\d+(?:\.\d+)?$/, "") === "*" ? [...fields] : [field]);
    return { simple_query_string: { ...options, fields: safeFields } };
  }
  if (name === "match" && keywordMatch) {
    const matches = asRecord(body);
    if (!matches || Object.values(matches).some((value) => asRecord(value)?.analyzer !== undefined)) return query;
    const terms = Object.fromEntries(Object.entries(matches).map(([field, rawOptions]) => {
      const options = asRecord(rawOptions);
      if (!options || options.analyzer !== undefined) return [field, rawOptions];
      const { query: value, ...termOptions } = options;
      return [field, { value: value ?? rawOptions, ...termOptions }];
    }));
    return { term: terms };
  }
  return query;
}

function normalizeSort(value: unknown, fields: readonly string[]): SecurityQuerySort[] {
  if (value === undefined) return [];
  const values = Array.isArray(value) ? value : [value];
  return values.map((entry): SecurityQuerySort => {
    if (typeof entry === "string") {
      const field = entry.startsWith("-") ? entry.slice(1) : entry;
      validateField(field, fields);
      return { field, order: entry.startsWith("-") ? "desc" : "asc" };
    }
    const options = asRecord(entry);
    if (!options || Object.keys(options).length !== 1) throw badRequest("security query [sort] entries must identify one field");
    const [field, rawOptions] = Object.entries(options)[0]!;
    validateField(field, fields);
    const order = typeof rawOptions === "string" ? rawOptions : asRecord(rawOptions)?.order ?? "asc";
    if (order !== "asc" && order !== "desc") throw badRequest("security query sort [order] must be [asc] or [desc]");
    return { field, order };
  });
}

function fieldValues(source: DocumentSource, field: string): unknown[] {
  if (field === "_doc") return [];
  let values: unknown[] = [source];
  for (const segment of field.split(".")) {
    values = values.flatMap((value) => {
      if (Array.isArray(value)) return value.flatMap((item) => {
        const object = asRecord(item);
        return object && Object.hasOwn(object, segment) ? [object[segment]] : [];
      });
      const object = asRecord(value);
      return object && Object.hasOwn(object, segment) ? [object[segment]] : [];
    });
  }
  return values.flatMap((value) => Array.isArray(value) ? value : [value]);
}

function compareValues(left: unknown, right: unknown): number {
  if (left === right) return 0;
  if (left === undefined || left === null) return 1;
  if (right === undefined || right === null) return -1;
  if (typeof left === "number" && typeof right === "number") return left < right ? -1 : 1;
  if (typeof left === "boolean" && typeof right === "boolean") return Number(left) - Number(right);
  if (typeof left === "object" || typeof right === "object") {
    const leftValue = JSON.stringify(left);
    const rightValue = JSON.stringify(right);
    return leftValue < rightValue ? -1 : leftValue > rightValue ? 1 : 0;
  }
  const leftValue = String(left);
  const rightValue = String(right);
  return leftValue < rightValue ? -1 : leftValue > rightValue ? 1 : 0;
}

function selectedSortValue(values: unknown[], order: "asc" | "desc"): unknown {
  if (values.length === 0) return null;
  return values.reduce((selected, value) => {
    const comparison = compareValues(value, selected);
    return order === "asc" ? comparison < 0 ? value : selected : comparison > 0 ? value : selected;
  });
}

function compareSortValues(left: unknown[], right: unknown[], sorting: SecurityQuerySort[]): number {
  for (let index = 0; index < sorting.length; index += 1) {
    const sort = sorting[index]!;
    const comparison = compareValues(left[index], right[index]);
    if (comparison !== 0) return sort.order === "asc" ? comparison : -comparison;
  }
  return 0;
}

export function searchSecurityRecords<T extends SecurityQueryRecord>(
  records: T[],
  options: SecurityQueryOptions,
): SecurityQueryResult<T> {
  const query = options.query ?? { match_all: {} };
  validateSecurityQuery(query, options.queryableFields);
  const normalizedQuery = normalizeSecurityQuery(query, options.queryableFields, options.matchAsKeyword === true);
  if (options.aggregations !== undefined) validateSecurityAggregations(options.aggregations, options.queryableFields);
  if (!Number.isSafeInteger(options.from) || options.from < 0) throw badRequest("security query [from] must be a non-negative integer");
  if (!Number.isSafeInteger(options.size) || options.size < 0) throw badRequest("security query [size] must be a non-negative integer");
  if (options.searchAfter !== undefined && !Array.isArray(options.searchAfter)) {
    throw badRequest("security query [search_after] must be an array");
  }
  if (options.searchAfter !== undefined && options.from > 0) {
    throw badRequest("security query [from] must be [0] when using [search_after]");
  }
  const sorting = normalizeSort(options.sort, options.sortableFields);
  if (options.searchAfter !== undefined && sorting.length === 0) {
    throw badRequest("security query [search_after] requires [sort]");
  }
  if (Array.isArray(options.searchAfter) && options.searchAfter.length !== sorting.length) {
    throw badRequest(`security query [search_after] requires [${sorting.length}] sort values`);
  }
  if (options.searchAfter === undefined && options.from + options.size > 10_000) {
    throw badRequest("security query result window is too large; use [search_after]");
  }
  const documents: StoredDocument[] = records.map(({ id, source }) => ({
    id,
    source,
    version: 1,
    seqNo: 0,
    primaryTerm: 1,
    indexedAt: "",
  }));
  const matches = records.flatMap((record, index) => matchesStoredQuery(documents[index]!, normalizedQuery, documents)
    ? [{ record, position: index, sortValues: sorting.map(({ field, order }) => field === "_doc"
      ? index
      : selectedSortValue(fieldValues(record.source, field), order)) }]
    : []);
  if (sorting.length > 0) matches.sort((left, right) => compareSortValues(left.sortValues, right.sortValues, sorting));
  const selected = Array.isArray(options.searchAfter)
    ? matches.filter((hit) => compareSortValues(hit.sortValues, options.searchAfter as unknown[], sorting) > 0)
    : matches.slice(options.from);
  const page = selected.slice(0, options.size);
  const matchedDocuments = matches.map(({ record }) => ({
    id: record.id,
    source: record.source,
    version: 1,
    seqNo: 0,
    primaryTerm: 1,
    indexedAt: "",
  } satisfies StoredDocument));
  return {
    total: matches.length,
    hits: page.map((hit) => ({
      record: hit.record,
      ...(sorting.length > 0 ? { sortValues: hit.sortValues } : {}),
    })),
    ...(asRecord(options.aggregations) ? { aggregations: aggregateDocuments(asRecord(options.aggregations)!, matchedDocuments) } : {}),
  };
}
