import { isIP } from "node:net";
import { indexedDocument, indexedDocumentList, indexedDocumentReader, indexedDocuments, indexedFieldValue, indexedSource, ignoredFields, originalSource, setOriginalSource } from "./indexed-source.js";
import { inferMappings } from "./dynamic-mapping.js";
import { compileQueryPlan } from "./query-plan.js";
import { formatIpAddressValue, ipAddressValue, parseIpAddress, parseIpCidr } from "./ip-address.js";
import type { DocumentSource, MlTrainedModelRecord, NestedSearchHitIdentity, SearchIndexState, SearchHit, SearchInnerHits, SearchRequest, SearchResult, StoredDocument, StoredScriptDefinition, VectorIndexSegment } from "./types.js";
import { cloneStoredJson } from "./clone-json.js";
import { ApiError, badRequest, notFound, parsingError } from "./errors.js";
import { inferMlTrainedModel } from "./ml-trained-model.js";
import { timeSeriesIdForDocument } from "./time-series-id.js";
import { dateFieldFormats, dateMillis, dateQueryInterval, type DateInterval } from "./date-query.js";
import {
  attachExactIntegerTokens,
  attachJsonNumberTokens,
  jsonNumberTokensAtPath,
  exactIntegerValues,
  hasUnsafeIntegerToken,
  jsonNumberTokensFor,
  type JsonNumberTokens,
} from "./json-number-tokens.js";
import { esqlQuantizeSpatialPoint, esqlShapeCentroidTerm } from "./esql-spatial.js";
import { epochNanoseconds, formatJavaDate, parseJavaDate, timeZoneOffsetMilliseconds, zonedLocalDateTimeToEpoch } from "./esql-dates.js";
import { intervalsQueryScore, spanQueryScore } from "./intervals.js";
import { evaluateParentJoinQuery, parentJoinChildrenForAggregation } from "./parent-join.js";
import { analyzedTokenPositionCount, analyzedTokens, indexedTokenVariants, normalizeKeywordValue, queryTokenVariants, type IndexDocuments, type SearchIndexAnalysisContext, type SynonymAnalysisContext } from "./analysis.js";
import { executePainlessScript, validatePainlessScript, type PainlessExecutionContext } from "./painless.js";
import { parseRankVectorField, type RankVectorFieldValues } from "./rank-vectors.js";
import { compareText } from "./text-order.js";
import { isSafePathSegment, ownValue, safePathSegments, setSafePathValue } from "./safe-path.js";
import { filterSource } from "./source-filter.js";
import { runSuggesters } from "./suggest.js";
import { renderSearchTemplateSource } from "./templates.js";
import { encodeGeohash, geoDistanceMeters, parseDistanceMeters, parseGeoPoints, pointInPolygon, type GeoPoint } from "./geo.js";
import { convertEsqlSpatialGridValue, encodeEsqlSpatialGridPoint, esqlSpatialGridCells, stringifyEsqlSpatialGrid } from "./esql-spatial-grid.js";
import { geoShapeFieldCandidates, geoShapeFromPoints, geoShapeIsEmpty, geoShapePoints, geoShapeToGeoJson, geoShapeToWkt, indexedGeoShape, matchesGeoShapeRelation, parseGeoShape, type GeoShapeGeometry, type GeoShapeRelation } from "./geo-shape.js";
import {
  floatToBfloat16Bits,
  diskBbqSearchBudgets,
  isUnitVector,
  isHnswIndexType,
  numericVector,
  searchDiskBbqVectorField,
  searchHnswVectorField,
  searchScalarQuantizedFlatVectorField,
  SharedMinCompetitiveScore,
  storedDenseVector,
  vectorSquaredMagnitude,
  vectorSimilarity,
  type VectorScore,
} from "./vector-index.js";
import { compileQueryLuceneRegex } from "./lucene-regex.js";
import {
  createHDRBuckets,
  createTDigestState,
  hdrPercentiles,
  hdrRanks,
  mergeHDRBuckets,
  mergeTDigestStates,
  percentileKey,
  tdigestMedianAbsoluteDeviation,
  tdigestPercentiles,
  tdigestRanks,
  type HDRBucket,
  type TDigestState,
} from "./percentile.js";
import {
  decodePortableRoaringBitmap,
  emptyPortableRoaringBitmap,
  encodePortableRoaringBitmap,
  integerForRoaringBitmap,
  unionPortableRoaringBitmaps,
  type DecodedPortableRoaringBitmap,
  type RoaringBitmapWidth,
} from "./roaring-bitmap.js";
import {
  averageFieldLength,
  documentFrequency,
  fieldLength,
  postingsForTerm,
  termFrequency,
  tokenize,
} from "./inverted-index.js";

export { vectorSimilarity, type VectorScore } from "./vector-index.js";
import { AggregationBucketBudget, validateAggregationDepth } from "./aggregation-budget.js";

type PercolatorCandidateRequirement =
  | { kind: "always" }
  | { kind: "never" }
  | { kind: "all"; children: PercolatorCandidateRequirement[] }
  | { kind: "any"; children: PercolatorCandidateRequirement[] }
  | { kind: "at_least"; minimum: number; children: PercolatorCandidateRequirement[] }
  | { kind: "field_values"; field: string; values: unknown[]; caseInsensitive: boolean; text: boolean }
  | { kind: "field_exists"; field: string }
  | { kind: "token_any"; field: string; tokens: string[] };

const ALWAYS_PERCOLATOR_CANDIDATE: PercolatorCandidateRequirement = { kind: "always" };
const NEVER_PERCOLATOR_CANDIDATE: PercolatorCandidateRequirement = { kind: "never" };
const aggregationBudgetKey = Symbol("aggregationBucketBudget");
type AggregationContext = SynonymAnalysisContext & { [aggregationBudgetKey]?: AggregationBucketBudget };

function withAggregationBudget(context: AggregationContext, limit?: number): AggregationContext {
  return context[aggregationBudgetKey] ? context : { ...context, [aggregationBudgetKey]: new AggregationBucketBudget(limit) };
}

function aggregationBudget(context: AggregationContext): AggregationBucketBudget {
  return context[aggregationBudgetKey]!;
}
const bitmapTermsCache = new WeakMap<object, Map<RoaringBitmapWidth, DecodedPortableRoaringBitmap>>();
const percolatorRequirementCache = new WeakMap<object, Map<string, PercolatorCandidateRequirement>>();
const percolatorCandidateDocumentCache = new WeakMap<object, WeakMap<object, Map<string, WeakMap<object, Set<StoredDocument>>>>>();
const percolatorCacheObjectIds = new WeakMap<object, number>();
let nextPercolatorCacheObjectId = 1;

interface MatchResult {
  matched: boolean;
  score: number;
  inner_hits?: Record<string, SearchInnerHits>;
  fields?: Record<string, unknown[]>;
}

interface Candidate {
  index: string;
  shardId: number;
  document: StoredDocument;
  runtimeSource?: DocumentSource | undefined;
  score: number;
  sortValues: unknown[];
  inner_hits?: Record<string, SearchInnerHits> | undefined;
  fields?: Record<string, unknown[]> | undefined;
}

interface InnerHitCandidate {
  index: string;
  shardId: number;
  document: StoredDocument;
  querySource: DocumentSource;
  source: DocumentSource;
  score: number;
  nested?: NestedSearchHitIdentity;
  inner_hits?: Record<string, SearchInnerHits>;
}

function asObject(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : undefined;
}

function mergeInnerHits(...sources: Array<Record<string, SearchInnerHits> | undefined>): Record<string, SearchInnerHits> | undefined {
  const merged: Record<string, SearchInnerHits> = {};
  for (const source of sources) {
    for (const [name, result] of Object.entries(source ?? {})) {
      if (Object.hasOwn(merged, name)) throw badRequest(`inner_hit definition with the name [${name}] is defined more than once`);
      merged[name] = result;
    }
  }
  return Object.keys(merged).length > 0 ? merged : undefined;
}

function mergeQueryFields(...sources: Array<Record<string, unknown[]> | undefined>): Record<string, unknown[]> | undefined {
  const merged: Record<string, unknown[]> = {};
  for (const source of sources) {
    for (const [field, values] of Object.entries(source ?? {})) {
      const target = ownValue(merged, field) ?? (merged[field] = []);
      for (const value of values) {
        if (!target.some((current) => JSON.stringify(current) === JSON.stringify(value))) target.push(value);
      }
    }
  }
  return Object.keys(merged).length > 0 ? merged : undefined;
}

export function fieldValue(source: DocumentSource, path: string): unknown {
  if (!path.includes(".")) return Object.hasOwn(source, path) ? source[path] : undefined;
  let current: unknown = source;
  for (const segment of path.split(".")) {
    if (Array.isArray(current)) return current.flatMap((entry) => {
      const child = asObject(entry);
      return child && Object.hasOwn(child, segment) ? [child[segment]] : [];
    });
    const object = asObject(current);
    if (!object || !Object.hasOwn(object, segment)) return undefined;
    current = object[segment];
  }
  return current;
}

function termsLookupReference(value: unknown): { index: string; id: string; path: string; routing?: string } | undefined {
  const options = asObject(value);
  if (!options || !["index", "id", "path"].some((field) => Object.hasOwn(options, field))) return undefined;
  const unsupported = Object.keys(options).find((field) => !["index", "id", "path", "routing"].includes(field));
  if (unsupported) throw badRequest(`terms lookup has unknown field [${unsupported}]`);
  for (const field of ["index", "id", "path"] as const) {
    if (typeof options[field] !== "string" || options[field].length === 0) {
      throw badRequest(`terms lookup requires a non-empty [${field}]`);
    }
  }
  if (options.routing !== undefined && (typeof options.routing !== "string" || options.routing.length === 0)) {
    throw badRequest("terms lookup [routing] must be a non-empty string");
  }
  return {
    index: options.index as string,
    id: options.id as string,
    path: options.path as string,
    ...(options.routing === undefined ? {} : { routing: options.routing as string }),
  };
}

function sourceFieldNames(value: unknown, prefix = ""): string[] {
  const object = asObject(value);
  if (object) return Object.entries(object).flatMap(([key, child]) => sourceFieldNames(child, prefix ? `${prefix}.${key}` : key));
  if (Array.isArray(value)) {
    const objects = value.filter((entry) => asObject(entry));
    return objects.length > 0 ? objects.flatMap((entry) => sourceFieldNames(entry, prefix)) : prefix ? [prefix] : [];
  }
  return prefix ? [prefix] : [];
}

export function flatten(value: unknown): unknown[] {
  return Array.isArray(value) ? value.flatMap(flatten) : [value];
}

function minimumNumber(values: Iterable<number>): number {
  let minimum = Infinity;
  for (const value of values) if (value < minimum) minimum = value;
  return minimum;
}

function maximumNumber(values: Iterable<number>): number {
  let maximum = -Infinity;
  for (const value of values) if (value > maximum) maximum = value;
  return maximum;
}

function tokens(value: unknown): string[] {
  return tokenize(value);
}

function valuesEqual(left: unknown, right: unknown): boolean {
  if (left === right) return true;
  if (typeof left === "number" && typeof right === "number") return left === right;
  return String(left) === String(right);
}

const noIndexSettings: Record<string, unknown> = {};

function compareValues(left: unknown, right: unknown): number {
  if (left === right) return 0;
  if (left === undefined || left === null) return -1;
  if (right === undefined || right === null) return 1;
  if (typeof left === "bigint" && typeof right === "bigint") return left < right ? -1 : 1;
  if (typeof left === "bigint" && typeof right === "number" && Number.isSafeInteger(right)) {
    const rightInteger = BigInt(right);
    return left < rightInteger ? -1 : left > rightInteger ? 1 : 0;
  }
  if (typeof right === "bigint" && typeof left === "number" && Number.isSafeInteger(left)) {
    const leftInteger = BigInt(left);
    return leftInteger < right ? -1 : leftInteger > right ? 1 : 0;
  }
  if (typeof left === "number" && typeof right === "number") return left - right;
  const leftString = String(left);
  const rightString = String(right);
  const isoDate = /^\d{4}-\d{2}-\d{2}(?:[Tt ][0-9]{2}:[0-9]{2}(?::[0-9]{2}(?:\.[0-9]+)?)?(?:[Zz]|[+-][0-9]{2}:?[0-9]{2})?)?$/;
  if (isoDate.test(leftString) && isoDate.test(rightString)) {
    const leftDate = dateMillis(leftString);
    const rightDate = dateMillis(rightString);
    if (Number.isFinite(leftDate) && Number.isFinite(rightDate)) return leftDate - rightDate;
  }
  return compareText(leftString, rightString);
}

/** The values of addresses that were compared before. A sort compares each of them many times. */
const comparedAddresses = new Map<string, bigint | undefined>();

function comparableAddress(value: unknown): bigint | undefined {
  if (typeof value !== "string") return undefined;
  const known = comparedAddresses.get(value);
  if (known !== undefined || comparedAddresses.has(value)) return known;
  if (comparedAddresses.size >= 100_000) comparedAddresses.clear();
  const address = parseIpAddress(value);
  const result = address && ipAddressValue(address);
  comparedAddresses.set(value, result);
  return result;
}

/** Compares two addresses by their value. Anything that is no address is compared as usual. */
function compareIpValues(left: unknown, right: unknown): number {
  if (left === right) return 0;
  const first = comparableAddress(left);
  const second = comparableAddress(right);
  if (first === undefined || second === undefined) return compareValues(left, right);
  return first < second ? -1 : first > second ? 1 : 0;
}

/** Compares two values of a `long` field. Those beyond 2^53 can be strings, which keep all of their digits. */
function compareLongValues(left: unknown, right: unknown): number {
  if (typeof left === "number" && typeof right === "number") return left - right;
  if ((typeof left === "bigint" || typeof left === "number") && (typeof right === "bigint" || typeof right === "number")) {
    return left < right ? -1 : left > right ? 1 : 0;
  }
  const [first, second] = [left, right].map((value) => typeof value === "number" && Number.isInteger(value) ? BigInt(value) : matchIntegerValue(value));
  if (first === undefined || second === undefined) return compareValues(left, right);
  return first < second ? -1 : first > second ? 1 : 0;
}

const normalizedSearchTerms = new WeakMap<object, Map<string, string>>();

/** A query on a keyword field with a normalizer looks for the normalized form, which is what the field holds. */
export function searchTerm<T>(value: T, mapping: Record<string, unknown> | undefined, settings: Record<string, unknown> = noIndexSettings): T | string {
  if (mapping?.type !== "keyword" || typeof mapping.normalizer !== "string" || typeof value !== "string") return value;
  let terms = normalizedSearchTerms.get(settings);
  if (!terms) normalizedSearchTerms.set(settings, terms = new Map());
  const key = `${mapping.normalizer}\u0000${value}`;
  let normalized = terms.get(key);
  if (normalized === undefined) {
    if (terms.size >= 10_000) terms.clear();
    terms.set(key, normalized = normalizeKeywordValue(value, mapping.normalizer, settings));
  }
  return normalized;
}

/** Like `searchTerm`, but keeps the wildcards of a pattern. */
function searchPattern(pattern: string, mapping: Record<string, unknown> | undefined, settings: Record<string, unknown> | undefined): string {
  if (mapping?.type !== "keyword" || typeof mapping.normalizer !== "string") return pattern;
  return pattern.split(/([*?]|\\.)/s).map((part) => /^(?:[*?]|\\.)$/s.test(part) ? part : searchTerm(part, mapping, settings)).join("");
}

const dateIntervals = new Map<string, DateInterval>();

/** Resolves a date from a query once, because the same value is compared with every document. */
export function dateInterval(value: unknown, now: number, format: unknown, timeZone: string | undefined): DateInterval {
  const key = JSON.stringify([value, typeof value === "string" && value.trim().startsWith("now") ? now : 0, format, timeZone]);
  let interval = dateIntervals.get(key);
  if (!interval) {
    interval = dateQueryInterval(value, { now, format, ...(timeZone === undefined ? {} : { timeZone }) });
    if (dateIntervals.size >= 1_000) dateIntervals.clear();
    dateIntervals.set(key, interval);
  }
  return interval;
}

/**
 * Compares a document value with a query value by the field's type. `options` are those of a `range` query.
 * A date equals a query date when it lies within the time span that the query date covers.
 */
function compareMappedValues(
  left: unknown,
  right: unknown,
  mapping: Record<string, unknown> | undefined,
  now = Date.now(),
  options: Record<string, unknown> = {},
): number {
  if (mapping?.type === "ip") {
    const leftAddress = typeof left === "string" ? parseIpAddress(left) : undefined;
    const rightAddress = typeof right === "string" ? parseIpAddress(right) : undefined;
    if (!rightAddress) throw badRequest(`invalid IP address [${String(right)}]`);
    if (!leftAddress) return Number.NaN;
    const first = ipAddressValue(leftAddress);
    const second = ipAddressValue(rightAddress);
    return first < second ? -1 : first > second ? 1 : 0;
  }
  if (mapping?.type === "date" || mapping?.type === "date_nanos") {
    const interval = dateInterval(right, now, options.format ?? mapping.format,
      typeof options.time_zone === "string" ? options.time_zone : undefined);
    const nanos = mapping.type === "date_nanos";
    const actual = nanos ? dateFeatureValueNanos(left) : dateMillis(left);
    if (actual === undefined || Number.isNaN(actual)) return Number.NaN;
    return actual < (nanos ? interval.fromNanos : interval.from) ? -1 : actual > (nanos ? interval.toNanos : interval.to) ? 1 : 0;
  }
  if (mapping?.type === "long" || mapping?.type === "unsigned_long") {
    const leftInteger = matchIntegerValue(left);
    const rightInteger = matchIntegerValue(right);
    if (leftInteger !== undefined && rightInteger !== undefined) {
      return leftInteger < rightInteger ? -1 : leftInteger > rightInteger ? 1 : 0;
    }
  }
  if (["byte", "short", "integer", "long", "unsigned_long", "half_float", "float", "double", "scaled_float", "token_count"].includes(String(mapping?.type))) {
    const leftNumber = Number(left);
    const rightNumber = Number(right);
    if (Number.isFinite(leftNumber) && Number.isFinite(rightNumber)) return leftNumber - rightNumber;
  }
  return compareValues(left, right);
}

const wholeNumberTypes = new Set(["byte", "short", "integer", "long", "unsigned_long", "token_count"]);
const decimalTypes = new Set(["half_float", "float", "double", "scaled_float"]);

/** Whether equal values of a field can be written differently, such as `1.5` and `"1.50"`. */
function hasTypedEquality(mapping: Record<string, unknown> | undefined): boolean {
  const type = String(mapping?.type);
  return type === "date" || type === "date_nanos" || wholeNumberTypes.has(type) || decimalTypes.has(type);
}

/** Whether a document value equals the value of a term-level query, by the field's type. */
function mappedValuesEqual(actual: unknown, expected: unknown, mapping: Record<string, unknown> | undefined, now?: number): boolean {
  if (mapping?.type === "date" || mapping?.type === "date_nanos") {
    return expected !== null && expected !== undefined && compareMappedValues(actual, expected, mapping, now) === 0;
  }
  if (valuesEqual(actual, expected)) return true;
  if (!hasTypedEquality(mapping)) return false;
  const type = String(mapping?.type);
  const scalingFactor = type === "scaled_float" ? Number(mapping?.scaling_factor) : 0;
  if (scalingFactor > 0) return Math.round(Number(actual) * scalingFactor) === Math.round(Number(expected) * scalingFactor);
  // A number beyond the safe range has already lost digits, so it can only be compared as a double.
  if (decimalTypes.has(type) || typeof expected === "number" && !Number.isSafeInteger(expected)) {
    return ["number", "bigint", "string"].includes(typeof expected) && String(expected).trim() !== "" && Number(actual) === Number(expected);
  }
  const expectedInteger = matchIntegerValue(expected);
  return expectedInteger !== undefined && matchIntegerValue(actual) === expectedInteger;
}

/** Restores the exact digits of the `long` values that a JavaScript number has rounded. */
function exactDocumentValues(document: StoredDocument, values: unknown[], mapping: Record<string, unknown> | undefined, sourceField: string): unknown[] {
  if (mapping?.type !== "long" && mapping?.type !== "unsigned_long") return values;
  const tokens = document.sourceNumberTokens && ownValue(document.sourceNumberTokens, sourceField);
  return exactIntegerValues(values, tokens);
}

function matchesIpQuery(actual: unknown, expected: unknown): boolean {
  if (typeof expected !== "string") throw badRequest(`invalid IP address [${String(expected)}]`);
  const network = expected.includes("/") ? parseIpCidr(expected) : undefined;
  const address = network ? undefined : parseIpAddress(expected);
  if (!network && !address) throw badRequest(`invalid IP address [${expected}]`);
  const candidate = typeof actual === "string" ? parseIpAddress(actual) : undefined;
  if (!candidate) return false;
  const value = ipAddressValue(candidate);
  return network ? value >= network.lower && value <= network.upper : value === ipAddressValue(address!);
}

interface UnindexedFieldStatistics {
  documentFrequencies: Map<string, number>;
  averageLength: number;
}

const unindexedFieldStatistics = new WeakMap<StoredDocument[], Map<string, UnindexedFieldStatistics>>();

function unindexedFieldStatisticsFor(
  documents: StoredDocument[],
  field: string,
): UnindexedFieldStatistics {
  const byField = unindexedFieldStatistics.get(documents) ?? new Map<string, UnindexedFieldStatistics>();
  const cached = byField.get(field);
  if (cached) return cached;
  const documentFrequencies = new Map<string, number>();
  let totalLength = 0;
  for (const document of documents) {
    const fieldTokens = flatten(fieldValue(document.source, field)).flatMap(tokens);
    totalLength += fieldTokens.length;
    for (const token of new Set(fieldTokens)) {
      documentFrequencies.set(token, (documentFrequencies.get(token) ?? 0) + 1);
    }
  }
  const statistics = { documentFrequencies, averageLength: documents.length ? totalLength / documents.length : 1 };
  byField.set(field, statistics);
  unindexedFieldStatistics.set(documents, byField);
  return statistics;
}

function termScore(
  field: string,
  term: string,
  document: StoredDocument,
  allDocuments: StoredDocument[],
  invertedIndex?: SearchIndexState["invertedIndex"],
  blendedDocumentFrequency?: number,
): number {
  const indexedField = invertedIndex?.fields.get(field);
  const indexedDocument = indexedField?.documents.get(document.id);
  const documentTokens = indexedField ? [] : flatten(fieldValue(document.source, field)).flatMap(tokens);
  const frequency = indexedField ? termFrequency(invertedIndex, field, term, document.id) : documentTokens.filter((token) => token === term).length;
  if (frequency === 0) return 0;
  const statistics = indexedField ? undefined : unindexedFieldStatisticsFor(allDocuments, field);
  const docFrequency = blendedDocumentFrequency ?? (indexedField
    ? documentFrequency(invertedIndex, field, term) ?? 0
    : statistics?.documentFrequencies.get(term) ?? 0);
  const documentCount = indexedField?.documents.size ?? allDocuments.length;
  const averageLength = indexedField
    ? averageFieldLength(invertedIndex, field) ?? 1
    : statistics?.averageLength ?? 1;
  const length = indexedDocument?.length ?? documentTokens.length;
  const inverseDocumentFrequency = Math.log(1 + (documentCount - docFrequency + 0.5) / (docFrequency + 0.5));
  const k1 = 1.2;
  const b = 0.75;
  const normalization = k1 * (1 - b + b * length / Math.max(averageLength, 1));
  return inverseDocumentFrequency * (frequency * (k1 + 1)) / (frequency + normalization);
}

export function phraseMatches(actual: string[], query: string[], slop = 0): boolean {
  if (query.length === 0) return false;
  for (let start = 0; start < actual.length; start += 1) {
    if (actual[start] !== query[0]) continue;
    let position = start;
    let distance = 0;
    let matched = true;
    for (const term of query.slice(1)) {
      let next = position + 1;
      while (next < actual.length && actual[next] !== term && next - position - 1 <= slop) next += 1;
      if (next >= actual.length || actual[next] !== term) {
        matched = false;
        break;
      }
      distance += next - position - 1;
      if (distance > slop) {
        matched = false;
        break;
      }
      position = next;
    }
    if (matched) return true;
  }
  return false;
}

function phrasePrefixMatches(actual: string[], query: string[], slop = 0, allowedPrefixes?: ReadonlySet<string>): boolean {
  if (query.length === 0) return false;
  const prefix = query.at(-1)!;
  const matchesPrefix = (term: string | undefined): boolean => term !== undefined
    && term.startsWith(prefix)
    && (allowedPrefixes === undefined || allowedPrefixes.has(term));
  if (query.length === 1) return actual.some(matchesPrefix);
  for (let start = 0; start < actual.length; start += 1) {
    if (actual[start] !== query[0]) continue;
    let position = start;
    let distance = 0;
    let matched = true;
    for (const term of query.slice(1, -1)) {
      let next = position + 1;
      while (next < actual.length && actual[next] !== term && next - position - 1 <= slop) next += 1;
      if (next >= actual.length || actual[next] !== term) {
        matched = false;
        break;
      }
      distance += next - position - 1;
      position = next;
    }
    if (!matched) continue;
    for (let next = position + 1; next < actual.length && next - position - 1 <= slop; next += 1) {
      if (matchesPrefix(actual[next]) && distance + next - position - 1 <= slop) return true;
    }
  }
  return false;
}

function minimumFromSpecifier(count: number, specifier: string): number | undefined {
  if (/^-?\d+$/.test(specifier)) {
    const parsed = Number(specifier);
    return parsed < 0 ? count + parsed : parsed;
  }
  const percentage = /^(-?\d+)%$/.exec(specifier);
  if (!percentage) return undefined;
  const value = Number(percentage[1]);
  const amount = Math.floor(count * Math.abs(value) / 100);
  return value < 0 ? count - amount : amount;
}

export function minimumShouldMatch(count: number, value: unknown, fallback: number, minimum = 0): number {
  if (count <= 0) return 0;
  if (value === undefined || value === null) return Math.max(minimum, fallback);
  const text = String(value).trim();
  let resolved: number | undefined;
  if (text.includes("<")) {
    const conditions = text.split(/\s+/).map((condition) => {
      const match = /^(\d+)<(.+)$/.exec(condition);
      return match ? { threshold: Number(match[1]), specifier: match[2]! } : undefined;
    });
    if (conditions.some((condition) => !condition)
      || conditions.some((condition, index) => condition!.threshold <= 0
        || (index > 0 && condition!.threshold <= conditions[index - 1]!.threshold))) {
      throw badRequest(`invalid minimum_should_match value [${text}]`);
    }
    const parsedConditions = conditions as Array<{ threshold: number; specifier: string }>;
    for (let index = 0; index < parsedConditions.length; index += 1) {
      const condition = parsedConditions[index]!;
      const next = parsedConditions[index + 1];
      if (count <= condition.threshold) {
        resolved = count;
        break;
      }
      if (!next || count <= next.threshold) {
        resolved = minimumFromSpecifier(count, condition.specifier);
        break;
      }
    }
  } else {
    resolved = minimumFromSpecifier(count, text);
  }
  if (resolved === undefined || !Number.isFinite(resolved)) {
    throw badRequest(`invalid minimum_should_match value [${text}]`);
  }
  return Math.max(minimum, Math.min(count, Math.floor(resolved)));
}

function editDistance(left: string, right: string, maximum: number, transpositions = true): number {
  const leftCodePoints = Array.from(left);
  const rightCodePoints = Array.from(right);
  if (Math.abs(leftCodePoints.length - rightCodePoints.length) > maximum) return maximum + 1;
  let previous = Array.from({ length: rightCodePoints.length + 1 }, (_, index) => index);
  let previousPrevious: number[] | undefined;
  for (let leftIndex = 1; leftIndex <= leftCodePoints.length; leftIndex += 1) {
    const current = [leftIndex];
    let rowMinimum = current[0]!;
    for (let rightIndex = 1; rightIndex <= rightCodePoints.length; rightIndex += 1) {
      const cost = leftCodePoints[leftIndex - 1] === rightCodePoints[rightIndex - 1] ? 0 : 1;
      let distance = Math.min(
        current[rightIndex - 1]! + 1,
        previous[rightIndex]! + 1,
        previous[rightIndex - 1]! + cost,
      );
      if (transpositions && leftIndex > 1 && rightIndex > 1
        && leftCodePoints[leftIndex - 1] === rightCodePoints[rightIndex - 2]
        && leftCodePoints[leftIndex - 2] === rightCodePoints[rightIndex - 1]) {
        distance = Math.min(distance, (previousPrevious?.[rightIndex - 2] ?? maximum + 1) + 1);
      }
      current[rightIndex] = distance;
      rowMinimum = Math.min(rowMinimum, distance);
    }
    if (rowMinimum > maximum) return maximum + 1;
    previousPrevious = previous;
    previous = current;
  }
  return previous[rightCodePoints.length]!;
}

export function fuzzyDistance(value: unknown, term: string): number {
  const option = String(value ?? "AUTO").toUpperCase();
  const autoFuzziness = /^AUTO(?::(\d+),(\d+))?$/.exec(option);
  if (autoFuzziness) {
    const low = autoFuzziness[1] === undefined ? 3 : Number(autoFuzziness[1]);
    const high = autoFuzziness[2] === undefined ? 6 : Number(autoFuzziness[2]);
    if (low > high || high > 0x7fff_ffff) throw badRequest(`invalid fuzziness value [${option}]`);
    const termLength = Array.from(term).length;
    return termLength < low ? 0 : termLength < high ? 1 : 2;
  }
  const parsed = Number(option);
  if (Number.isInteger(parsed) && parsed >= 0 && parsed <= 2) return parsed;
  throw badRequest(`fuzziness must be one of [0, 1, 2, AUTO] but was [${option}]`);
}

interface FuzzyTermExpansion {
  term: string;
  similarity: number;
}

interface FuzzyExpansionRewrite {
  maxTerms: number | undefined;
  constantScore: boolean;
  boostOnly: boolean;
  blendTermFrequencies: boolean;
}

const fuzzyExpansionCache = new WeakMap<StoredDocument[], Map<string, FuzzyTermExpansion[]>>();
const fieldTermVocabularyCache = new WeakMap<StoredDocument[], Map<string, string[]>>();
const prefixExpansionCache = new WeakMap<StoredDocument[], Map<string, string[]>>();

export function fuzzyExpansionRewrite(rewrite: unknown, maxExpansions: unknown): FuzzyExpansionRewrite {
  const max = Number(maxExpansions ?? 50);
  if (!Number.isSafeInteger(max) || max < 1) {
    throw badRequest("fuzzy [max_expansions] must be a positive integer");
  }
  if (rewrite === undefined || rewrite === null) {
    return { maxTerms: max, constantScore: false, boostOnly: false, blendTermFrequencies: true };
  }
  if (typeof rewrite !== "string") throw badRequest("fuzzy [rewrite] must be a string");
  if (["constant_score", "constant_score_boolean", "constant_score_blended"].includes(rewrite)) {
    return { maxTerms: undefined, constantScore: true, boostOnly: false, blendTermFrequencies: false };
  }
  if (rewrite === "scoring_boolean") {
    return { maxTerms: undefined, constantScore: false, boostOnly: false, blendTermFrequencies: false };
  }
  const topTerms = /^(top_terms|top_terms_boost|top_terms_blended_freqs)_(\d+)$/u.exec(rewrite);
  if (!topTerms) throw badRequest(`Failed to parse rewrite_method [${rewrite}]`);
  const topLimit = Number(topTerms[2]);
  if (!Number.isSafeInteger(topLimit) || topLimit < 1) {
    throw badRequest(`Failed to parse rewrite_method [${rewrite}]`);
  }
  return {
    maxTerms: topLimit,
    constantScore: false,
    boostOnly: topTerms[1] === "top_terms_boost",
    blendTermFrequencies: topTerms[1] === "top_terms_blended_freqs",
  };
}

function compareTermBytes(left: string, right: string): number {
  return Buffer.compare(Buffer.from(left, "utf8"), Buffer.from(right, "utf8"));
}

function fieldTermVocabulary(
  field: string,
  allDocuments: StoredDocument[],
  invertedIndex: SearchIndexState["invertedIndex"] | undefined,
  context: SynonymAnalysisContext,
  currentDocument?: StoredDocument,
): string[] {
  const indexedField = invertedIndex?.fields.get(field);
  if (indexedField) {
    const vocabularyByField = fieldTermVocabularyCache.get(allDocuments) ?? new Map<string, string[]>();
    const cached = vocabularyByField.get(field);
    if (cached) return cached;
    const vocabulary = [...indexedField.postings.keys()];
    vocabularyByField.set(field, vocabulary);
    fieldTermVocabularyCache.set(allDocuments, vocabularyByField);
    return vocabulary;
  }
  return [...new Set([
    ...allDocuments.flatMap((candidate) => analyzedDocumentTokens(candidate.source, field, context)),
    ...(currentDocument ? analyzedDocumentTokens(currentDocument.source, field, context) : []),
  ])];
}

export function fuzzyTermExpansions(
  field: string,
  queryTerm: string,
  options: FuzzyExpansionRewrite,
  maxDistance: number,
  prefixLength: number,
  transpositions: boolean,
  allDocuments: StoredDocument[],
  invertedIndex: SearchIndexState["invertedIndex"] | undefined,
  context: SynonymAnalysisContext,
  currentDocument?: StoredDocument,
): FuzzyTermExpansion[] {
  const key = JSON.stringify([field, queryTerm, options.maxTerms, options.constantScore, maxDistance, prefixLength, transpositions]);
  const expansionsForSearch = fuzzyExpansionCache.get(allDocuments) ?? new Map<string, FuzzyTermExpansion[]>();
  const cached = expansionsForSearch.get(key);
  if (cached) return cached;
  const queryCodePoints = Array.from(queryTerm);
  const queryPrefix = queryCodePoints.slice(0, prefixLength).join("");
  const candidates = fieldTermVocabulary(field, allDocuments, invertedIndex, context, currentDocument)
    .flatMap((term) => {
      const termCodePoints = Array.from(term);
      if (termCodePoints.slice(0, prefixLength).join("") !== queryPrefix) return [];
      const distance = editDistance(term, queryTerm, maxDistance, transpositions);
      const minimumLength = Math.min(termCodePoints.length, queryCodePoints.length);
      if (distance > maxDistance || distance >= minimumLength) return [];
      return [{ term, similarity: distance === 0 ? 1 : 1 - distance / minimumLength }];
    })
    .sort((left, right) => right.similarity - left.similarity || compareTermBytes(left.term, right.term));
  const selected = options.maxTerms === undefined ? candidates : candidates.slice(0, options.maxTerms);
  expansionsForSearch.set(key, selected);
  fuzzyExpansionCache.set(allDocuments, expansionsForSearch);
  return selected;
}

function prefixTermExpansions(
  field: string,
  prefix: string,
  maxExpansions: unknown,
  allDocuments: StoredDocument[],
  invertedIndex: SearchIndexState["invertedIndex"] | undefined,
  context: SynonymAnalysisContext,
  currentDocument?: StoredDocument,
): string[] {
  const max = Number(maxExpansions ?? 50);
  if (!Number.isSafeInteger(max) || max < 1) {
    throw badRequest("match_phrase_prefix [max_expansions] must be a positive integer");
  }
  const cacheKey = JSON.stringify([field, prefix, max, allDocuments.length === 0 ? currentDocument?.id : undefined]);
  const expansionsForSearch = prefixExpansionCache.get(allDocuments) ?? new Map<string, string[]>();
  const cached = expansionsForSearch.get(cacheKey);
  if (cached) return cached;
  const prefixCodePoints = Array.from(prefix);
  const selected = fieldTermVocabulary(field, allDocuments, invertedIndex, context, currentDocument)
    .filter((term) => Array.from(term).slice(0, prefixCodePoints.length).join("") === prefix)
    .sort(compareTermBytes)
    .slice(0, max);
  expansionsForSearch.set(cacheKey, selected);
  prefixExpansionCache.set(allDocuments, expansionsForSearch);
  return selected;
}

function fuzzyExpansionScore(
  expansions: FuzzyTermExpansion[],
  actualTerms: string[],
  field: string,
  document: StoredDocument,
  allDocuments: StoredDocument[],
  invertedIndex: SearchIndexState["invertedIndex"] | undefined,
  rewrite: FuzzyExpansionRewrite,
): number {
  const actual = new Set(actualTerms);
  const matches = expansions.filter(({ term }) => actual.has(term));
  if (matches.length === 0) return 0;
  if (rewrite.constantScore) return 1;
  if (rewrite.boostOnly) return matches.reduce((sum, expansion) => sum + expansion.similarity, 0);
  const blendedDocumentFrequency = rewrite.blendTermFrequencies
    ? Math.max(...expansions.map(({ term }) => {
      const indexedField = invertedIndex?.fields.get(field);
      return indexedField
        ? documentFrequency(invertedIndex, field, term) ?? 0
        : allDocuments.reduce((count, candidate) =>
          count + Number(flatten(fieldValue(candidate.source, field)).flatMap(tokens).includes(term)), 0);
    }))
    : undefined;
  return matches.reduce((sum, expansion) => sum + termScore(
    field,
    expansion.term,
    document,
    allDocuments,
    invertedIndex,
    blendedDocumentFrequency,
  ) * expansion.similarity, 0);
}

export function queryFieldEntries(value: unknown): Array<{ field: string; boost: number }> {
  const options = asObject(value) ?? {};
  const fields = Array.isArray(options.fields) ? options.fields.map(String) : [];
  return fields.map((entry) => {
    const match = /^(.*?)(?:\^(\d+(?:\.\d+)?))?$/.exec(entry)!;
    return { field: match[1]!, boost: Number(match[2] ?? 1) };
  });
}

type GlobCharacter = { kind: "literal" | "star" | "any"; value?: string };

function globCharacters(pattern: string): GlobCharacter[] {
  if (pattern.length > 512) throw badRequest("wildcard patterns must not exceed [512] characters");
  const characters: GlobCharacter[] = [];
  const rawCharacters = Array.from(pattern);
  for (let index = 0; index < rawCharacters.length; index += 1) {
    const character = rawCharacters[index]!;
    const next = rawCharacters[index + 1];
    if (character === "\\" && next !== undefined && ["*", "?", "\\"].includes(next)) {
      characters.push({ kind: "literal", value: next });
      index += 1;
    } else if (character === "*") characters.push({ kind: "star" });
    else if (character === "?") characters.push({ kind: "any" });
    else characters.push({ kind: "literal", value: character });
  }
  return characters;
}

/** Prepares a wildcard pattern that is compared with many values. */
export function compiledGlob(pattern: string): (value: string) => boolean {
  const characters = globCharacters(pattern);
  const inner = characters.slice(characters[0]?.kind === "star" ? 1 : 0, characters.length > 1 && characters.at(-1)!.kind === "star" ? -1 : undefined);
  const text = inner.map(({ value }) => value ?? "").join("");
  // Half of a surrogate pair is found inside other characters, so such a pattern is compared by code point.
  if (inner.every(({ kind }) => kind === "literal") && !/[\ud800-\udfff]/.test(text)) {
    const open = characters[0]?.kind === "star";
    const openEnd = characters.length > 1 && characters.at(-1)!.kind === "star";
    if (open) return inner.length === 0 ? () => true : openEnd ? (value) => value.includes(text) : (value) => value.endsWith(text);
    return openEnd ? (value) => value.startsWith(text) : (value) => value === text;
  }
  return (value) => globMatchesCharacters(characters, value);
}

function globMatches(pattern: string, value: string, caseInsensitive = false): boolean {
  if (pattern.length > 512) throw badRequest("wildcard patterns must not exceed [512] characters");
  if (caseInsensitive) {
    pattern = pattern.toLocaleLowerCase();
    value = value.toLocaleLowerCase();
  }
  return globMatchesCharacters(globCharacters(pattern), value);
}

function globMatchesCharacters(patternCharacters: GlobCharacter[], value: string): boolean {
  const valueCharacters = Array.from(value);
  if (patternCharacters.length * valueCharacters.length > 10_000_000) {
    throw badRequest("wildcard pattern and field value exceed the matching complexity limit");
  }
  let patternIndex = 0;
  let valueIndex = 0;
  let lastStar = -1;
  let starValueIndex = 0;
  while (valueIndex < valueCharacters.length) {
    if (patternIndex < patternCharacters.length
      && (patternCharacters[patternIndex]!.kind === "any"
        || (patternCharacters[patternIndex]!.kind === "literal" && patternCharacters[patternIndex]!.value === valueCharacters[valueIndex]))) {
      patternIndex += 1;
      valueIndex += 1;
    } else if (patternCharacters[patternIndex]?.kind === "star") {
      lastStar = patternIndex;
      patternIndex += 1;
      starValueIndex = valueIndex;
    } else if (lastStar >= 0) {
      patternIndex = lastStar + 1;
      valueIndex = ++starValueIndex;
    } else return false;
  }
  while (patternCharacters[patternIndex]?.kind === "star") patternIndex += 1;
  return patternIndex === patternCharacters.length;
}

function queryRegexpFlags(value: unknown): ReadonlySet<string> {
  const all = new Set(["ANYSTRING", "COMPLEMENT", "EMPTY", "INTERSECTION", "INTERVAL"]);
  if (value === undefined || value === null || value === "") return all;
  if (typeof value !== "string") throw badRequest("regexp [flags] must be a string");
  const flags = new Set<string>();
  for (const name of value.split("|")) {
    if (name.length === 0) continue;
    const flag = name.toUpperCase();
    if (flag === "ALL") return all;
    if (flag === "NONE") continue;
    if (!all.has(flag)) throw badRequest("Unknown regexp flag [" + name + "]");
    flags.add(flag);
  }
  return flags;
}

function fieldsMatching(source: DocumentSource, pattern: string): string[] {
  return sourceFieldNames(source).filter((field) => globMatches(pattern, field));
}

export function parseQueryString(query: unknown, options: Record<string, unknown>): unknown {
  const text = String(query ?? "").trim();
  if (!text || text === "*:*" || text === "*") return { match_all: {} };
  const defaultOperator = String(options.default_operator ?? "OR").toUpperCase() === "AND" ? "AND" : "OR";
  const configuredFields = Array.isArray(options.fields) ? options.fields.map(String) : [];
  const defaultField = String(options.default_field ?? (configuredFields.length ? "" : "*"));
  const tokensInQuery: string[] = [];
  for (let offset = 0; offset < text.length;) {
    const character = text[offset]!;
    if (/\s/u.test(character)) {
      offset += 1;
      continue;
    }
    if (character === "(" || character === ")" || character === "^") {
      tokensInQuery.push(character);
      offset += 1;
      continue;
    }
    if (text.startsWith("&&", offset) || text.startsWith("||", offset)) {
      tokensInQuery.push(text.slice(offset, offset + 2));
      offset += 2;
      continue;
    }
    if (character === "[" || character === "{") {
      let end = offset + 1;
      let quoted = false;
      let escaped = false;
      while (end < text.length) {
        const next = text[end]!;
        if (!escaped && next === '"') quoted = !quoted;
        else if (!quoted && !escaped && (next === "]" || next === "}")) break;
        if (!escaped && next === "\\") escaped = true;
        else escaped = false;
        end += 1;
      }
      if (end >= text.length) throw badRequest("query_string contains an unterminated range");
      tokensInQuery.push(text.slice(offset, end + 1));
      offset = end + 1;
      continue;
    }
    if (character === '"' || character === "/") {
      let end = offset + 1;
      let escaped = false;
      while (end < text.length) {
        const next = text[end]!;
        if (!escaped && next === character) break;
        if (!escaped && next === "\\") escaped = true;
        else escaped = false;
        end += 1;
      }
      if (end >= text.length) throw badRequest(`query_string contains an unterminated ${character === '"' ? "phrase" : "regular expression"}`);
      tokensInQuery.push(text.slice(offset, end + 1));
      offset = end + 1;
      continue;
    }
    if (character === "+" || character === "-" || character === "!") {
      tokensInQuery.push(character);
      offset += 1;
      continue;
    }
    let end = offset;
    while (end < text.length) {
      const next = text[end]!;
      if (/\s/u.test(next) || next === "(" || next === ")" || next === "^" || next === "[" || next === "{"
        || next === '"' || next === "/" || next === "!") break;
      if ((text.startsWith("&&", end) || text.startsWith("||", end)) && end > offset) break;
      if (next === "\\" && end + 1 < text.length) {
        end += 2;
        continue;
      }
      end += 1;
    }
    if (end === offset) {
      tokensInQuery.push(character);
      offset += 1;
    } else {
      tokensInQuery.push(text.slice(offset, end));
      offset = end;
    }
  }
  const fieldsForTerm = (field: string | undefined): string[] => field
    ? [field]
    : configuredFields.length > 0 ? configuredFields : [defaultField || "*"];
  const buildClause = (field: string | undefined, rawTerm: string): unknown => {
    let term = rawTerm;
    const phrase = term.startsWith('"') && term.endsWith('"');
    if (phrase) term = term.slice(1, -1).replaceAll('\\"', '"').replaceAll("\\\\", "\\");
    if (!phrase && field === "_exists_") return { exists: { field: term } };
    if (!phrase && term === "*") return field && field !== "*" ? { exists: { field } } : { match_all: {} };
    const range = !phrase ? /^([\[{])([\s\S]*)([\]}])$/u.exec(term) : undefined;
    const oneSidedRange = !phrase && field ? /^(>=|>|<=|<)(.+)$/u.exec(term) : undefined;
    if (range || oneSidedRange) {
      const bounds: Record<string, string> = {};
      if (range) {
        const rangeParts = /^\s*("(?:\\.|[^"\\])*"|\S+)\s+TO\s+("(?:\\.|[^"\\])*"|\S+)\s*$/iu.exec(range[2]!);
        if (!rangeParts) throw badRequest("query_string range must use [lower TO upper] syntax");
        const unquote = (value: string): string => value.startsWith('"') && value.endsWith('"')
          ? value.slice(1, -1).replace(/\\(.)/gsu, "$1")
          : value.replace(/\\(.)/gsu, "$1");
        const lower = unquote(rangeParts[1]!);
        const upper = unquote(rangeParts[2]!);
        if (lower !== "*") bounds[range[1] === "[" ? "gte" : "gt"] = lower;
        if (upper !== "*") bounds[range[3] === "]" ? "lte" : "lt"] = upper;
      } else {
        const operator = oneSidedRange![1]!;
        bounds[operator === ">=" ? "gte" : operator === ">" ? "gt" : operator === "<=" ? "lte" : "lt"] =
          oneSidedRange![2]!.replace(/\\(.)/gsu, "$1");
      }
      const queries = fieldsForTerm(field).map((entry) => {
        const { field: target, boost } = queryFieldEntries({ fields: [entry] })[0]!;
        const query = Object.keys(bounds).length === 0 ? { exists: { field: target } } : { range: { [target]: bounds } };
        return boost === 1 ? query : { function_score: { query, boost } };
      });
      return queries.length === 1 ? queries[0] : { bool: { should: queries, minimum_should_match: 1 } };
    }
    const regexp = !phrase ? /^\/(.*)\/$/u.exec(term) : undefined;
    if (regexp) term = regexp[1]!;
    else if (!phrase) term = term.replaceAll("\\\\", "");
    if (!term) return { match_none: {} };
    const analyzer = typeof options.analyzer === "string" ? { analyzer: options.analyzer } : {};
    const explicitFields = fieldsForTerm(field);
    if (regexp) {
      const queries = explicitFields.map((entry) => {
        const { field: target, boost } = queryFieldEntries({ fields: [entry] })[0]!;
        return { regexp: { [target]: { value: term, boost } } };
      });
      return queries.length === 1 ? queries[0] : { bool: { should: queries, minimum_should_match: 1 } };
    }
    const fuzzy = !phrase ? /^(.*)~(\d*)$/.exec(term) : undefined;
    if (fuzzy) term = fuzzy[1]!;
    const wildcard = !phrase && /[*?]/.test(term);
    if (wildcard) {
      const queries = explicitFields.map((entry) => {
        const { field: target, boost } = queryFieldEntries({ fields: [entry] })[0]!;
        const value = term.endsWith("*") && !term.slice(0, -1).includes("*") && !term.includes("?")
          ? { prefix: { [target]: { value: term.slice(0, -1), boost } } }
          : { wildcard: { [target]: { value: term, boost } } };
        return value;
      });
      return queries.length === 1 ? queries[0] : { bool: { should: queries, minimum_should_match: 1 } };
    }
    if (fuzzy) {
      const fuzzyValue = {
        value: term,
        fuzziness: fuzzy[2] ? Number(fuzzy[2]) : options.fuzziness ?? "AUTO",
        ...(Number.isSafeInteger(options.fuzzy_prefix_length) ? { prefix_length: options.fuzzy_prefix_length } : {}),
        ...(Number.isSafeInteger(options.fuzzy_max_expansions) ? { max_expansions: options.fuzzy_max_expansions } : {}),
        ...(typeof options.fuzzy_transpositions === "boolean" ? { transpositions: options.fuzzy_transpositions } : {}),
      };
      const queries = explicitFields.map((entry) => {
        const { field: target, boost } = queryFieldEntries({ fields: [entry] })[0]!;
        return { fuzzy: { [target]: { ...fuzzyValue, boost } } };
      });
      return queries.length === 1 ? queries[0] : { bool: { should: queries, minimum_should_match: 1 } };
    }
    if (explicitFields.some((entry) => entry.includes("^")) || explicitFields.length > 1 || explicitFields[0] === "*") {
      return { multi_match: { query: term, fields: explicitFields, type: phrase ? "phrase" : "best_fields", ...analyzer } };
    }
    const target = queryFieldEntries({ fields: explicitFields })[0]?.field ?? explicitFields[0]!;
    const analyzedQuery = Object.keys(analyzer).length > 0 ? { query: term, ...analyzer } : term;
    return phrase ? { match_phrase: { [target]: analyzedQuery } } : { match: { [target]: analyzedQuery } };
  };
  const unescape = (value: string): string => value.replace(/\\(.)/gsu, "$1");
  const fieldColon = (value: string): number => {
    let escaped = false;
    for (let position = 0; position < value.length; position += 1) {
      if (!escaped && value[position] === ":") return position;
      if (!escaped && value[position] === "\\") escaped = true;
      else escaped = false;
    }
    return -1;
  };
  const applyBoost = (clause: unknown): unknown => {
    if (tokensInQuery[cursor] !== "^") return clause;
    cursor += 1;
    const rawBoost = tokensInQuery[cursor];
    if (!rawBoost || !/^(?:\d+(?:\.\d*)?|\.\d+)$/u.test(rawBoost)) {
      throw badRequest("query_string boost requires a positive number");
    }
    const boost = Number(rawBoost);
    if (!Number.isFinite(boost) || boost <= 0) throw badRequest("query_string boost requires a positive number");
    cursor += 1;
    return { function_score: { query: clause, boost } };
  };
  type QueryStringClause = { query: unknown; required: boolean; prohibited: boolean };
  const buildBoolean = (clauses: QueryStringClause[]): unknown => {
    if (clauses.length === 0) return { match_none: {} };
    const must = clauses.filter((clause) => clause.required && !clause.prohibited).map((clause) => clause.query);
    const should = clauses.filter((clause) => !clause.required && !clause.prohibited).map((clause) => clause.query);
    const mustNot = clauses.filter((clause) => clause.prohibited).map((clause) => clause.query);
    if (must.length === 0 && should.length === 0) must.push({ match_all: {} });
    if (must.length === 1 && should.length === 0 && mustNot.length === 0) return must[0];
    return {
      bool: {
        ...(must.length ? { must } : {}),
        ...(should.length ? { should } : {}),
        ...(mustNot.length ? { must_not: mustNot } : {}),
      },
    };
  };
  let cursor = 0;
  const parseGroup = (fieldScope?: string, nested = false): unknown => {
    const clauses: QueryStringClause[] = [];
    let pendingConjunction: "AND" | "OR" | undefined;
    let pendingModifier: "required" | "prohibited" | undefined;
    let pendingField: string | undefined;
    const append = (queryClause: unknown): void => {
      const previous = clauses.at(-1);
      if (previous && pendingConjunction === "AND" && !previous.prohibited) previous.required = true;
      if (previous && defaultOperator === "AND" && pendingConjunction === "OR" && !previous.prohibited) previous.required = false;
      const prohibited = pendingModifier === "prohibited";
      const required = !prohibited && (pendingModifier === "required"
        || (defaultOperator === "OR" ? pendingConjunction === "AND" : pendingConjunction !== "OR"));
      clauses.push({ query: queryClause, required, prohibited });
      pendingConjunction = undefined;
      pendingModifier = undefined;
    };

    while (cursor < tokensInQuery.length) {
      const rawToken = tokensInQuery[cursor]!;
      if (rawToken === ")") {
        if (!nested) throw badRequest("query_string contains an unmatched closing parenthesis");
        if (pendingConjunction !== undefined) throw badRequest(`query_string operator [${pendingConjunction}] is missing a clause`);
        if (pendingModifier !== undefined) throw badRequest("query_string modifier is missing a clause");
        cursor += 1;
        if (pendingField) throw badRequest(`query_string field [${pendingField}] has no query`);
        return buildBoolean(clauses);
      }
      if (rawToken === "(") {
        cursor += 1;
        const scopedField = pendingField ?? fieldScope;
        pendingField = undefined;
        const nestedQuery = parseGroup(scopedField, true);
        append(applyBoost(nestedQuery));
        continue;
      }
      if (rawToken === "AND" || rawToken === "&&" || rawToken === "OR" || rawToken === "||") {
        if (clauses.length === 0 || pendingConjunction !== undefined) {
          throw badRequest(`query_string operator [${rawToken}] is missing a preceding clause`);
        }
        pendingConjunction = rawToken === "AND" || rawToken === "&&" ? "AND" : "OR";
        cursor += 1;
        continue;
      }
      if (rawToken === "NOT" || rawToken === "!") {
        pendingModifier = "prohibited";
        cursor += 1;
        continue;
      }
      if (rawToken === "+" || rawToken === "-") {
        pendingModifier = rawToken === "+" ? "required" : "prohibited";
        cursor += 1;
        continue;
      }
      if (rawToken === "^") throw badRequest("query_string boost must follow a clause");
      if (rawToken === "*:*") {
        cursor += 1;
        append(applyBoost({ match_all: {} }));
        continue;
      }

      let token = rawToken;
      let field = pendingField ?? fieldScope;
      if (token.startsWith("+") || token.startsWith("-")) {
        pendingModifier = token[0] === "+" ? "required" : "prohibited";
        token = token.slice(1);
      }
      const colon = fieldColon(token);
      if (colon > 0) {
        field = unescape(token.slice(0, colon));
        token = token.slice(colon + 1);
      }
      if (field && !token) {
        pendingField = field;
        cursor += 1;
        continue;
      }
      if (!token) {
        cursor += 1;
        continue;
      }
      const clause = token === "*:*" ? { match_all: {} } : buildClause(field, unescape(token));
      pendingField = undefined;
      cursor += 1;
      append(applyBoost(clause));
    }
    if (nested) throw badRequest("query_string contains an unmatched opening parenthesis");
    if (pendingField) throw badRequest(`query_string field [${pendingField}] has no query`);
    if (pendingConjunction !== undefined) throw badRequest(`query_string operator [${pendingConjunction}] is missing a clause`);
    return buildBoolean(clauses);
  };
  let parsed = parseGroup();
  const parsedObject = asObject(parsed);
  const bool = asObject(parsedObject?.bool);
  if (bool && Array.isArray(bool.should) && options.minimum_should_match !== undefined) {
    parsed = { bool: { ...bool, minimum_should_match: options.minimum_should_match } };
  }
  return parsed;
}

export function queryFieldTargets(query: unknown): string[] {
  const fields = new Set<string>();
  const fieldKeyedQueries = new Set([
    "combined_fields", "fuzzy", "intervals", "match", "match_bool_prefix", "match_phrase", "match_phrase_prefix",
    "multi_match", "prefix", "range", "regexp", "span_term", "term", "terms", "wildcard",
  ]);
  const visit = (value: unknown): void => {
    if (Array.isArray(value)) {
      value.forEach(visit);
      return;
    }
    const object = asObject(value);
    if (!object) return;
    for (const [name, body] of Object.entries(object)) {
      if (name === "exists" || name === "bitmap_terms") {
        const field = asObject(body)?.field;
        if (typeof field === "string") fields.add(field);
      } else if (fieldKeyedQueries.has(name)) {
        const options = asObject(body);
        if (name === "combined_fields" || name === "multi_match") {
          if (Array.isArray(options?.fields)) {
            for (const field of options.fields) if (typeof field === "string") fields.add(field);
          }
        } else if (options) {
          for (const field of Object.keys(options)) fields.add(field);
        }
      } else if (name !== "match_all" && name !== "match_none") visit(body);
    }
  };
  visit(query);
  return [...fields];
}

export function queryStringFieldTargets(query: unknown, options: Record<string, unknown>): string[] {
  return queryFieldTargets(parseQueryString(query, options));
}

const simpleQueryStringFlagNames = [
  "AND", "NOT", "OR", "PREFIX", "PHRASE", "PRECEDENCE", "ESCAPE", "WHITESPACE", "FUZZY", "NEAR", "SLOP",
] as const;

const simpleQueryStringFlagMasks: Partial<Record<typeof simpleQueryStringFlagNames[number], number>> = {
  AND: 1 << 0,
  NOT: 1 << 1,
  OR: 1 << 2,
  PREFIX: 1 << 3,
  PHRASE: 1 << 4,
  PRECEDENCE: 1 << 5,
  ESCAPE: 1 << 6,
  WHITESPACE: 1 << 7,
  FUZZY: 1 << 8,
  NEAR: 1 << 9,
  SLOP: 1 << 9,
};

function simpleQueryStringFlags(value: unknown): Set<string> {
  const all = new Set<string>(simpleQueryStringFlagNames);
  if (value === undefined || value === null || value === "") return all;
  if (typeof value === "number") {
    if (!Number.isInteger(value) || value < -0x8000_0000 || value > 0x7fff_ffff) {
      throw badRequest("simple_query_string [flags] must be a string or 32-bit integer");
    }
    if (value < 0) return all;
    const flags = new Set<string>();
    for (const name of simpleQueryStringFlagNames) {
      const mask = simpleQueryStringFlagMasks[name]!;
      if ((value & mask) !== 0) flags.add(name);
    }
    return flags;
  }
  if (typeof value !== "string") throw badRequest("simple_query_string [flags] must be a string");
  const flags = new Set<string>();
  for (const name of value.split("|")) {
    if (name.length === 0) continue;
    const flag = name.toUpperCase();
    if (flag === "NONE") return new Set();
    if (flag === "ALL") return all;
    if (!all.has(flag as typeof simpleQueryStringFlagNames[number])) {
      throw badRequest(`Unknown simple_query_string flag [${name}]`);
    }
    if (flag === "SLOP") flags.add("NEAR");
    else flags.add(flag);
  }
  return flags;
}

function simpleQueryStringClause(
  kind: "term" | "phrase" | "prefix" | "fuzzy",
  value: string,
  fields: Array<{ field: string; boost: number }>,
  options: Record<string, unknown>,
  defaultOperator: "and" | "or",
  slop = 0,
): unknown {
  const analyzer = typeof options.analyzer === "string" ? { analyzer: options.analyzer } : {};
  const globalBoost = Number(options.boost ?? 1);
  if (kind === "term" || kind === "phrase") {
    const suffix = kind === "phrase" && typeof options.quote_field_suffix === "string"
      ? options.quote_field_suffix
      : "";
    const fieldNames = fields.map(({ field, boost }) => {
      const name = `${field}${suffix}`;
      return boost === 1 ? name : `${name}^${boost}`;
    });
    return {
      multi_match: {
        query: value,
        fields: fieldNames,
        type: kind === "phrase" ? "phrase" : String(options.type ?? "best_fields"),
        ...(kind === "term" ? { operator: defaultOperator } : { slop }),
        ...analyzer,
        ...(Number.isFinite(globalBoost) ? { boost: globalBoost } : {}),
      },
    };
  }
  const queries = fields.map(({ field, boost }) => {
    const fieldBoost = boost * (Number.isFinite(globalBoost) ? globalBoost : 1);
    if (kind === "prefix") {
      return { prefix: { [field]: { value, boost: fieldBoost } } };
    }
    return {
      fuzzy: {
        [field]: {
          value,
          fuzziness: slop,
          prefix_length: Number(options.fuzzy_prefix_length ?? 0),
          max_expansions: Number(options.fuzzy_max_expansions ?? 50),
          transpositions: options.fuzzy_transpositions !== false,
          boost: fieldBoost,
        },
      },
    };
  });
  if (queries.length === 1) return queries[0];
  return { dis_max: { queries, tie_breaker: 0 } };
}

export function parseSimpleQueryString(
  query: unknown,
  options: Record<string, unknown>,
  context: SynonymAnalysisContext,
): unknown {
  const text = String(query ?? "");
  const flags = simpleQueryStringFlags(options.flags);
  const operatorValue = String(options.default_operator ?? "OR").toUpperCase();
  if (operatorValue !== "OR" && operatorValue !== "AND") {
    throw badRequest(`simple_query_string [default_operator] must be [OR] or [AND], received [${operatorValue}]`);
  }
  const defaultOperator = operatorValue === "AND" ? "and" : "or";
  if (text.trim() === "*") return { match_all: {} };
  if (!text.trim()) return { match_none: {} };

  const configuredFields = options.fields === undefined
    ? searchIndexSetting(context.settings ?? {}, "index.query.default_field") ?? "*"
    : options.fields;
  if (options.fields !== undefined && (!Array.isArray(options.fields) || options.fields.some((field) => typeof field !== "string"))) {
    throw badRequest("simple_query_string [fields] must be an array of strings");
  }
  const fields = queryFieldEntries({ fields: Array.isArray(configuredFields) ? configuredFields : [configuredFields] });
  const resolvedFields = fields.length > 0 ? fields : [{ field: "*", boost: 1 }];
  const minimumShouldMatch = options.minimum_should_match;
  const isBoundary = (character: string): boolean =>
    (character === "+" && flags.has("AND"))
      || (character === "|" && flags.has("OR"))
      || (character === '"' && flags.has("PHRASE"))
      || ((character === "(" || character === ")") && flags.has("PRECEDENCE"))
      || (/\s/u.test(character) && flags.has("WHITESPACE"));
  const decodeEscaped = (value: string): string => {
    if (!flags.has("ESCAPE")) return value;
    return value.replace(/\\(.)/gsu, "$1");
  };
  const parseSegment = (segment: string, depth = 0): unknown | undefined => {
    if (depth > 64) throw badRequest("simple_query_string precedence nesting exceeds [64] levels");
    let index = 0;
    let top: unknown | undefined;
    let currentOperator: "and" | "or" | undefined;
    let negationCount = 0;
    const append = (rawClause: unknown): void => {
      const clause = negationCount % 2 === 1 ? { bool: { must_not: [rawClause] } } : rawClause;
      if (top === undefined) top = clause;
      else {
        const operation = currentOperator ?? defaultOperator;
        top = operation === "and"
          ? { bool: { must: [top, clause] } }
          : { bool: { should: [top, clause], minimum_should_match: 1 } };
      }
      currentOperator = undefined;
      negationCount = 0;
    };
    const parseFuzziness = (start: number): { value: number; next: number } => {
      let next = start + 1;
      let raw = "";
      while (next < segment.length && !isBoundary(segment[next]!)) {
        raw += segment[next]!;
        next += 1;
      }
      const parsed = raw.length === 0 ? 2 : Number.parseInt(raw, 10);
      return { value: Number.isFinite(parsed) ? Math.min(2, Math.max(0, parsed)) : 0, next };
    };
    const matchingParenthesis = (start: number): number => {
      let nesting = 1;
      let escaped = false;
      for (let position = start + 1; position < segment.length; position += 1) {
        const character = segment[position]!;
        if (!escaped && character === "\\" && flags.has("ESCAPE")) {
          escaped = true;
          continue;
        }
        if (!escaped && character === "(") nesting += 1;
        else if (!escaped && character === ")") {
          nesting -= 1;
          if (nesting === 0) return position;
        }
        escaped = false;
      }
      return -1;
    };

    while (index < segment.length) {
      const character = segment[index]!;
      if (character === "(" && flags.has("PRECEDENCE")) {
        const close = matchingParenthesis(index);
        if (close < 0) {
          index += 1;
          continue;
        }
        const nested = parseSegment(segment.slice(index + 1, close), depth + 1);
        if (nested !== undefined) append(nested);
        index = close + 1;
        continue;
      }
      if (character === ")" && flags.has("PRECEDENCE")) {
        index += 1;
        continue;
      }
      if (character === "+" && flags.has("AND")) {
        if (currentOperator === undefined && top !== undefined) currentOperator = "and";
        negationCount = 0;
        index += 1;
        continue;
      }
      if (character === "|" && flags.has("OR")) {
        if (currentOperator === undefined && top !== undefined) currentOperator = "or";
        negationCount = 0;
        index += 1;
        continue;
      }
      if (character === "-" && flags.has("NOT")) {
        negationCount += 1;
        index += 1;
        continue;
      }
      if (/\s/u.test(character) && flags.has("WHITESPACE")) {
        negationCount = 0;
        index += 1;
        continue;
      }
      if (character === '"' && flags.has("PHRASE")) {
        let close = index + 1;
        let escaped = false;
        while (close < segment.length) {
          if (!escaped && segment[close] === "\\" && flags.has("ESCAPE")) {
            escaped = true;
            close += 1;
            continue;
          }
          if (!escaped && segment[close] === '"') break;
          escaped = false;
          close += 1;
        }
        if (close >= segment.length) {
          index += 1;
          negationCount = 0;
          continue;
        }
        const phrase = decodeEscaped(segment.slice(index + 1, close));
        let slop = 0;
        index = close + 1;
        if (flags.has("NEAR") && segment[index] === "~") {
          const parsed = parseFuzziness(index);
          slop = parsed.value;
          index = parsed.next;
        }
        if (phrase.length > 0) append(simpleQueryStringClause("phrase", phrase, resolvedFields, options, defaultOperator, slop));
        else negationCount = 0;
        continue;
      }

      let token = "";
      let prefix = false;
      let fuzzy: number | undefined;
      while (index < segment.length) {
        const next = segment[index]!;
        if (next === "\\" && flags.has("ESCAPE")) {
          if (index + 1 < segment.length) {
            token += segment[index + 1]!;
            index += 2;
            prefix = false;
            continue;
          }
          index += 1;
          break;
        }
        if (isBoundary(next)) break;
        if (token.length > 0 && next === "~" && flags.has("FUZZY")) {
          const parsed = parseFuzziness(index);
          fuzzy = parsed.value;
          index = parsed.next;
          break;
        }
        prefix = token.length > 0 && next === "*" && flags.has("PREFIX");
        token += next;
        index += 1;
      }
      if (token.length === 0) {
        index += 1;
        negationCount = 0;
        continue;
      }
      const clause = fuzzy !== undefined
        ? simpleQueryStringClause("fuzzy", token, resolvedFields, options, defaultOperator, fuzzy)
        : prefix
          ? simpleQueryStringClause("prefix", token.slice(0, -1), resolvedFields, options, defaultOperator)
          : simpleQueryStringClause("term", token, resolvedFields, options, defaultOperator);
      append(clause);
    }
    return top;
  };

  let parsed = parseSegment(text);
  if (parsed === undefined) return { match_none: {} };
  const parsedObject = asObject(parsed);
  const bool = asObject(parsedObject?.bool);
  if (bool && Array.isArray(bool.should) && minimumShouldMatch !== undefined) {
    parsed = { bool: { ...bool, minimum_should_match: minimumShouldMatch } };
  }
  return parsed;
}

interface VectorCandidate extends Candidate {
  rawSimilarity: number;
  similarity: string;
}

interface VectorSourceCandidate {
  document: StoredDocument;
  vector?: SemanticVectorValue;
  approximate?: VectorScore;
}

/** Returns the discarded item, if any, so a collector can reuse its storage. */
function retainTopCandidates<T>(
  heap: T[],
  candidate: T,
  maximum: number,
  compare: (left: T, right: T) => number,
): T | undefined {
  if (maximum < 1) return candidate;
  if (heap.length < maximum) {
    heap.push(candidate);
    let position = heap.length - 1;
    while (position > 0) {
      const parent = Math.floor((position - 1) / 2);
      if (compare(heap[position]!, heap[parent]!) <= 0) break;
      [heap[position], heap[parent]] = [heap[parent]!, heap[position]!];
      position = parent;
    }
    return;
  }
  const discarded = heap[0]!;
  if (compare(candidate, discarded) >= 0) return candidate;
  heap[0] = candidate;
  let position = 0;
  while (true) {
    const left = position * 2 + 1;
    const right = left + 1;
    let worst = position;
    if (left < heap.length && compare(heap[left]!, heap[worst]!) > 0) worst = left;
    if (right < heap.length && compare(heap[right]!, heap[worst]!) > 0) worst = right;
    if (worst === position) break;
    [heap[position], heap[worst]] = [heap[worst]!, heap[position]!];
    position = worst;
  }
  return discarded;
}

function compareVectorCandidate(left: VectorCandidate, right: VectorCandidate): number {
  return right.score - left.score || left.document.id.localeCompare(right.document.id);
}

function analysisContext(
  index: SearchIndexState,
  mappings = index.metadata.mappings,
  storedScripts?: ReadonlyMap<string, StoredScriptDefinition>,
  resolveGeoShape?: SynonymAnalysisContext["resolveGeoShape"],
  now = Date.now(),
  resolveTermsLookup?: SynonymAnalysisContext["resolveTermsLookup"],
  resolvePercolateDocument?: SynonymAnalysisContext["resolvePercolateDocument"],
  allowExpensiveQueries = true,
): SynonymAnalysisContext {
  return {
    now,
    mappings,
    settings: index.metadata.settings,
    indexName: index.metadata.name,
    indexAliases: Object.keys(index.metadata.aliases ?? {}),
    ...(index.synonymSets ? { synonymSets: index.synonymSets } : {}),
    ...(storedScripts ? { storedScripts } : {}),
    ...(resolveGeoShape ? { resolveGeoShape } : {}),
    ...(resolveTermsLookup ? { resolveTermsLookup } : {}),
    ...(resolvePercolateDocument ? { resolvePercolateDocument } : {}),
    allowExpensiveQueries,
    geoShapeIndexEnabled: mappings === index.metadata.mappings,
  };
}

function resolvedAnalysisContext(context: SynonymAnalysisContext, mappings?: Record<string, unknown>): SynonymAnalysisContext {
  const resolvedMappings = context.mappings ?? mappings;
  return { ...context, ...(resolvedMappings ? { mappings: resolvedMappings } : {}) };
}

function uniqueTokenPaths(paths: string[][]): string[][] {
  const seen = new Set<string>();
  return paths.filter((path) => {
    const key = JSON.stringify(path);
    if (seen.has(key)) return false;
    seen.add(key);
    return true;
  });
}

export function analyzedDocumentTokens(source: DocumentSource, field: string, context: SynonymAnalysisContext): string[] {
  return flatten(fieldValue(source, sourceFieldPath(context.mappings, field))).flatMap((value) =>
    indexedTokenVariants(String(value ?? ""), field, context).flat());
}

/**
 * Remembers what a function finds for a path in a mapping, because queries look the same few paths up for every document.
 * Mappings are never changed in place: an update replaces them.
 */
function rememberedByPath<Result>(
  find: (mappings: Record<string, unknown>, path: string) => Result,
): (mappings: Record<string, unknown>, path: string) => Result {
  const resultsByMappings = new WeakMap<Record<string, unknown>, Map<string, Result>>();
  return (mappings, path) => {
    let results = resultsByMappings.get(mappings);
    if (!results) resultsByMappings.set(mappings, results = new Map());
    const known = results.get(path);
    if (known !== undefined || results.has(path)) return known as Result;
    if (results.size >= 10_000) results.clear();
    const result = find(mappings, path);
    results.set(path, result);
    return result;
  };
}

const rememberedFieldMapping = rememberedByPath((mappings, path) => findFieldMapping(mappings, path));
const rememberedVectorFieldNames = rememberedByPath((mappings, prefix) => vectorFieldNames(mappings, prefix));
const rememberedSourceFieldPath = rememberedByPath((mappings, path) => findSourceFieldPath(mappings, path));

export function fieldMapping(mappings: Record<string, unknown> | undefined, path: string): Record<string, unknown> | undefined {
  return mappings && rememberedFieldMapping(mappings, path);
}

function findFieldMapping(
  mappings: Record<string, unknown>,
  path: string,
  aliases = new Set<string>(),
): Record<string, unknown> | undefined {
  const runtimeMapping = asObject(asObject(mappings.runtime)?.[path]);
  if (runtimeMapping) return runtimeMapping;
  let mapping: Record<string, unknown> = mappings;
  for (const segment of path.split(".")) {
    const properties = asObject(mapping.properties) ?? {};
    const fields = asObject(mapping.fields) ?? {};
    const child = Object.hasOwn(properties, segment) ? asObject(properties[segment])
      : Object.hasOwn(fields, segment) ? asObject(fields[segment]) : undefined;
    if (!child) return undefined;
    mapping = child;
  }
  if (mapping.type === "alias" && typeof mapping.path === "string") {
    if (aliases.has(path)) return undefined;
    aliases.add(path);
    return findFieldMapping(mappings, mapping.path, aliases);
  }
  return mapping;
}

function canonicalMatchIp(value: unknown): string | undefined {
  if (typeof value !== "string") return undefined;
  const version = isIP(value);
  if (version === 4) return value.split(".").map((segment) => String(Number(segment))).join(".");
  if (version !== 6) return undefined;
  try {
    return new URL(`http://[${value}]/`).hostname.slice(1, -1).toLowerCase();
  } catch {
    return undefined;
  }
}

function matchIntegerValue(value: unknown): bigint | undefined {
  if (typeof value === "bigint") return value;
  if (typeof value === "number") return Number.isSafeInteger(value) ? BigInt(value) : undefined;
  if (typeof value !== "string" || !/^-?\d+$/.test(value.trim())) return undefined;
  try {
    return BigInt(value.trim());
  } catch {
    return undefined;
  }
}

function matchScalarValue(value: unknown, type: string, now: number): string | number | bigint | boolean | undefined {
  if (value === null || value === undefined) return undefined;
  if (["byte", "short", "integer", "long", "unsigned_long", "token_count"].includes(type)) {
    const parsed = matchIntegerValue(value);
    if (parsed === undefined) return undefined;
    const bounds: Record<string, [bigint, bigint]> = {
      byte: [-128n, 127n],
      short: [-32_768n, 32_767n],
      integer: [-2_147_483_648n, 2_147_483_647n],
      long: [-9_223_372_036_854_775_808n, 9_223_372_036_854_775_807n],
      unsigned_long: [0n, 18_446_744_073_709_551_615n],
      token_count: [-2_147_483_648n, 2_147_483_647n],
    };
    const [minimum, maximum] = bounds[type]!;
    return parsed >= minimum && parsed <= maximum ? parsed : undefined;
  }
  if (["half_float", "float", "double", "scaled_float"].includes(type)) {
    const parsed = typeof value === "number" ? value : typeof value === "string" && value.trim() !== "" ? Number(value) : Number.NaN;
    return Number.isFinite(parsed) ? parsed : undefined;
  }
  if (type === "date") {
    try {
      return parseDateMathOrigin(value, now);
    } catch {
      return undefined;
    }
  }
  if (type === "date_nanos") {
    try {
      return dateFeatureValueNanos(value) ?? parseDateFeatureOriginNanos(value, now);
    } catch {
      return undefined;
    }
  }
  if (type === "boolean") {
    if (typeof value === "boolean") return value;
    if (typeof value !== "string") return undefined;
    const normalized = value.trim().toLowerCase();
    return normalized === "true" ? true : normalized === "false" ? false : undefined;
  }
  if (type === "ip") return canonicalMatchIp(value);
  if (type === "constant_keyword") {
    return typeof value === "string" || typeof value === "number" || typeof value === "boolean" ? String(value) : undefined;
  }
  if (type === "version") return typeof value === "string" ? value : undefined;
  return undefined;
}

function matchScalarField(
  queryValue: unknown,
  field: string,
  options: Record<string, unknown> | undefined,
  source: DocumentSource,
  mappings: Record<string, unknown> | undefined,
  now: number,
  settings: Record<string, unknown> = {},
  document?: StoredDocument,
): boolean | undefined {
  const mapping = fieldMapping(mappings, field);
  const type = String(mapping?.type ?? "");
  if (![
    "byte", "short", "integer", "long", "unsigned_long", "half_float", "float", "double", "scaled_float", "token_count",
    "date", "date_nanos", "boolean", "ip", "version", "constant_keyword",
  ].includes(type)) return undefined;
  if (options?.lenient !== undefined && typeof options.lenient !== "boolean") {
    throw badRequest("match query [lenient] must be a boolean");
  }
  const typedMatch = type === "date" || type === "date_nanos" || wholeNumberTypes.has(type) && typeof queryValue === "number" && Number.isInteger(queryValue);
  let expected: unknown;
  if (typedMatch) {
    try {
      expected = type.startsWith("date") ? dateInterval(queryValue, now, mapping!.format, undefined) : queryValue;
    } catch {
      expected = undefined;
    }
  } else expected = matchScalarValue(queryValue, type, now);
  if (expected === undefined) {
    if (options?.lenient === true) return false;
    throw badRequest(`match query value [${String(queryValue)}] cannot be parsed for field [${field}] of type [${type}]`);
  }
  const sourceField = sourceFieldPath(mappings, field);
  const values = type === "token_count"
    ? tokenCountValues(fieldValue(source, sourceField), mapping!, settings)
    : flatten(type === "constant_keyword" || type === "date"
      ? mappedSourceFieldValue(source, mappings, field, settings)
      : fieldValue(source, sourceField));
  if (typedMatch) {
    const actualValues = document ? exactDocumentValues(document, values, mapping, sourceField) : values;
    return actualValues.some((value) => mappedValuesEqual(value, queryValue, mapping, now));
  }
  return (document ? exactDocumentValues(document, values, mapping, sourceField) : values).some((value) => matchScalarValue(value, type, now) === expected);
}

type SemanticVectorValue = number[] | Record<string, number>;

const sparseVectorQueryCache = new WeakMap<object, WeakMap<object, Map<string, Record<string, number>>>>();
const weightedTokensQueryOptionsCache = new WeakMap<object, Map<string, Record<string, unknown>>>();

function sparseVector(value: unknown): Record<string, number> | undefined {
  const object = asObject(value);
  if (!object || Object.keys(object).length === 0
    || Object.values(object).some((weight) => typeof weight !== "number" || !Number.isFinite(weight))) return undefined;
  return object as Record<string, number>;
}

function sparseVectorValuesForDocument(
  document: StoredDocument,
  field: string,
  mapping: Record<string, unknown>,
  mappings: Record<string, unknown> | undefined,
): Record<string, number>[] {
  if (mapping.type === "semantic_text") {
    const inference = document.inferenceFields?.[field];
    if (inference?.taskType === "text_embedding") throw badRequest(`sparse_vector query requires sparse embeddings on field [${field}]`);
    return (inference?.chunks ?? []).flatMap(({ embeddings }) => {
      const vector = sparseVector(embeddings);
      return vector ? [vector] : [];
    });
  }
  const value = fieldValue(document.source, sourceFieldPath(mappings, field));
  const vectors = flatten(value).flatMap((entry) => {
    const vector = sparseVector(entry);
    return vector ? [vector] : [];
  });
  if (mapping.type === "rank_features") {
    return vectors.map((vector) => Object.fromEntries(
      Object.entries(vector).map(([term, weight]) => [term, quantizeRankFeatureValue(weight)]),
    ));
  }
  if (mapping.type !== "sparse_vector" || vectors.length < 2) return vectors;
  const merged: Record<string, number> = {};
  for (const vector of vectors) {
    for (const [term, weight] of Object.entries(vector)) merged[term] = Math.max(merged[term] ?? -Infinity, weight);
  }
  return [merged];
}

function sparseVectorFrequencyStats(
  field: string,
  documents: StoredDocument[],
  mapping: Record<string, unknown>,
  mappings: Record<string, unknown> | undefined,
): { frequencies: Map<string, number>; averageFrequency: number } {
  const frequencies = new Map<string, number>();
  for (const document of documents) {
    const documentTerms = new Set(sparseVectorValuesForDocument(document, field, mapping, mappings).flatMap(Object.keys));
    for (const term of documentTerms) frequencies.set(term, (frequencies.get(term) ?? 0) + 1);
  }
  const totalFrequency = [...frequencies.values()].reduce((sum, frequency) => sum + frequency, 0);
  return { frequencies, averageFrequency: frequencies.size === 0 ? 0 : totalFrequency / frequencies.size };
}

function sparseVectorPruningConfig(
  value: unknown,
  field: string,
  allowOnlyScorePrunedTokens: boolean,
): { tokensFreqRatioThreshold: number; tokensWeightThreshold: number; onlyScorePrunedTokens: boolean } {
  const options = value === undefined ? {} : asObject(value);
  if (!options) throw badRequest(`[${field}] [pruning_config] must be an object`);
  const allowed = allowOnlyScorePrunedTokens
    ? ["tokens_freq_ratio_threshold", "tokens_weight_threshold", "only_score_pruned_tokens"]
    : ["tokens_freq_ratio_threshold", "tokens_weight_threshold"];
  const unsupported = Object.keys(options).find((name) => !allowed.includes(name));
  if (unsupported) throw badRequest(`[${field}] [pruning_config] does not support [${unsupported}]`);
  const frequencyRatio = options.tokens_freq_ratio_threshold ?? 5;
  if (typeof frequencyRatio !== "number" || !Number.isSafeInteger(frequencyRatio) || frequencyRatio < 1 || frequencyRatio > 100) {
    throw badRequest(`[${field}] [pruning_config.tokens_freq_ratio_threshold] must be an integer between [1] and [100]`);
  }
  const weightThreshold = options.tokens_weight_threshold ?? 0.4;
  if (typeof weightThreshold !== "number" || !Number.isFinite(weightThreshold) || weightThreshold < 0 || weightThreshold > 1) {
    throw badRequest(`[${field}] [pruning_config.tokens_weight_threshold] must be between [0] and [1]`);
  }
  const onlyScorePrunedTokens = options.only_score_pruned_tokens ?? false;
  if (typeof onlyScorePrunedTokens !== "boolean") {
    throw badRequest(`[${field}] [pruning_config.only_score_pruned_tokens] must be a boolean`);
  }
  return { tokensFreqRatioThreshold: frequencyRatio, tokensWeightThreshold: weightThreshold, onlyScorePrunedTokens };
}

function sparseVectorQueryTerms(
  options: Record<string, unknown>,
  allDocuments: StoredDocument[],
  mappings: Record<string, unknown> | undefined,
  field: string,
  mapping: Record<string, unknown>,
): Record<string, number> {
  const rawVector = sparseVector(options.query_vector);
  if (!rawVector || Object.values(rawVector).some((weight) => weight <= 0)) {
    throw badRequest("sparse_vector [query_vector] must contain positive finite token weights");
  }
  const indexOptions = asObject(mapping.index_options) ?? {};
  const fieldIndexOptions = mapping.type === "semantic_text"
    ? asObject(indexOptions.sparse_vector) ?? {}
    : indexOptions;
  const pruningRequested = options.prune ?? fieldIndexOptions.prune ?? true;
  if (typeof pruningRequested !== "boolean") throw badRequest("sparse_vector [prune] must be a boolean");
  if (options.pruning_config !== undefined && pruningRequested === false) {
    throw badRequest("sparse_vector [pruning_config] requires [prune] to be true");
  }
  if (!pruningRequested) return rawVector;
  const configValue = options.pruning_config ?? fieldIndexOptions.pruning_config;
  const config = sparseVectorPruningConfig(configValue, "sparse_vector", true);
  const queryObject = asObject(options) ?? {};
  let byDocuments = sparseVectorQueryCache.get(queryObject);
  if (!byDocuments) {
    byDocuments = new WeakMap<object, Map<string, Record<string, number>>>();
    sparseVectorQueryCache.set(queryObject, byDocuments);
  }
  let byField = byDocuments.get(allDocuments);
  if (!byField) {
    byField = new Map<string, Record<string, number>>();
    byDocuments.set(allDocuments, byField);
  }
  const cacheKey = `${field}\u0000${JSON.stringify([config.tokensFreqRatioThreshold, config.tokensWeightThreshold, config.onlyScorePrunedTokens, rawVector])}`;
  const cached = byField.get(cacheKey);
  if (cached) return cached;
  const { frequencies, averageFrequency } = sparseVectorFrequencyStats(field, allDocuments, mapping, mappings);
  const pruned: Record<string, number> = {};
  const retained: Record<string, number> = {};
  for (const [term, weight] of Object.entries(rawVector)) {
    const isPruned = (frequencies.get(term) ?? 0) > averageFrequency * config.tokensFreqRatioThreshold
      && weight < config.tokensWeightThreshold;
    if (isPruned) pruned[term] = weight;
    else retained[term] = weight;
  }
  const result = config.onlyScorePrunedTokens ? pruned : retained;
  byField.set(cacheKey, result);
  return result;
}

function sparseVectorQueryClause(
  body: unknown,
  document: StoredDocument,
  allDocuments: StoredDocument[],
  mappings: Record<string, unknown> | undefined,
  allowRankFeatures = false,
): MatchResult {
  const options = asObject(body) ?? {};
  const allowed = new Set(["field", "inference_id", "query", "query_vector", "prune", "pruning_config", "boost", "_name"]);
  const unsupported = Object.keys(options).find((name) => !allowed.has(name));
  if (unsupported) throw badRequest(`sparse_vector query does not support [${unsupported}]`);
  const field = options.field;
  if (typeof field !== "string" || field.length === 0) throw badRequest("sparse_vector query requires a non-empty [field]");
  if (options._name !== undefined && typeof options._name !== "string") throw badRequest("sparse_vector [_name] must be a string");
  if (options.inference_id !== undefined || options.query !== undefined) {
    throw badRequest("sparse_vector [query] and [inference_id] must be resolved by the search API before query evaluation");
  }
  if (options.query_vector === undefined) throw badRequest("sparse_vector query requires [query_vector] or an inference-generated query");
  const mapping = fieldMapping(mappings, field);
  const supportedMappings = allowRankFeatures
    ? ["sparse_vector", "rank_features"]
    : ["sparse_vector", "semantic_text"];
  if (!mapping || !supportedMappings.includes(String(mapping.type))) {
    throw badRequest(`field [${field}] must be mapped as [${supportedMappings.join("] or [")}] for a sparse vector query`);
  }
  const queryVector = sparseVectorQueryTerms(options, allDocuments, mappings, field, mapping);
  if (Object.keys(queryVector).length === 0) return { matched: false, score: 0 };
  const vectors = sparseVectorValuesForDocument(document, field, mapping, mappings);
  let score = 0;
  for (const vector of vectors) {
    let current = 0;
    for (const [term, weight] of Object.entries(queryVector)) current += weight * (vector[term] ?? 0);
    score = Math.max(score, current);
  }
  const boost = options.boost ?? 1;
  if (typeof boost !== "number" || !Number.isFinite(boost) || boost < 0) {
    throw badRequest("sparse_vector [boost] must be a non-negative finite number");
  }
  return score > 0 ? { matched: true, score: score * boost } : { matched: false, score: 0 };
}

function weightedTokensQueryClause(
  body: unknown,
  document: StoredDocument,
  allDocuments: StoredDocument[],
  mappings: Record<string, unknown> | undefined,
): MatchResult {
  const fields = asObject(body) ?? {};
  const entries = Object.entries(fields);
  if (entries.length !== 1) throw badRequest("weighted_tokens query requires exactly one field");
  const [field, rawOptions] = entries[0]!;
  const options = asObject(rawOptions);
  if (!options) throw badRequest(`weighted_tokens query for [${field}] must be an object`);
  const allowed = new Set(["tokens", "pruning_config", "boost", "_name"]);
  const unsupported = Object.keys(options).find((name) => !allowed.has(name));
  if (unsupported) throw badRequest(`weighted_tokens query does not support [${unsupported}]`);
  const tokens = sparseVector(options.tokens);
  if (!tokens || Object.values(tokens).some((weight) => weight <= 0)) {
    throw badRequest("weighted_tokens [tokens] must contain positive finite token weights");
  }
  let normalizedByField = weightedTokensQueryOptionsCache.get(fields);
  if (!normalizedByField) {
    normalizedByField = new Map<string, Record<string, unknown>>();
    weightedTokensQueryOptionsCache.set(fields, normalizedByField);
  }
  let normalized = normalizedByField.get(field);
  if (!normalized) {
    normalized = {
      field,
      query_vector: tokens,
      prune: options.pruning_config === undefined ? false : true,
      ...(options.pruning_config === undefined ? {} : { pruning_config: options.pruning_config }),
      ...(options.boost === undefined ? {} : { boost: options.boost }),
      ...(options._name === undefined ? {} : { _name: options._name }),
    };
    normalizedByField.set(field, normalized);
  }
  return sparseVectorQueryClause(normalized, document, allDocuments, mappings, true);
}

function semanticVectorSimilarity(
  query: SemanticVectorValue,
  vector: SemanticVectorValue,
  similarity: string,
  elementType = "float",
  dimensions = Array.isArray(query) ? query.length : 0,
): VectorScore | undefined {
  if (Array.isArray(query) && Array.isArray(vector)) {
    return vectorSimilarity(query, vector, similarity, elementType, dimensions);
  }
  if (Array.isArray(query) || Array.isArray(vector)) return undefined;
  let dot = 0;
  for (const [term, weight] of Object.entries(query)) dot += weight * (vector[term] ?? 0);
  return { rawSimilarity: dot, score: dot + 1 };
}

export function sourceFieldPath(mappings: Record<string, unknown> | undefined, path: string): string {
  return mappings ? rememberedSourceFieldPath(mappings, path) : path;
}

function findSourceFieldPath(mappings: Record<string, unknown>, path: string, aliases = new Set<string>()): string {
  if (Object.hasOwn(asObject(mappings.runtime) ?? {}, path)) return path;
  let mapping: Record<string, unknown> = mappings;
  const sourceSegments: string[] = [];
  let usedMultiField = false;
  for (const segment of path.split(".")) {
    const properties = asObject(mapping.properties) ?? {};
    const fields = asObject(mapping.fields) ?? {};
    if (Object.hasOwn(properties, segment)) {
      const child = asObject(properties[segment]);
      if (!child) return path;
      sourceSegments.push(segment);
      mapping = child;
    } else if (Object.hasOwn(fields, segment)) {
      const child = asObject(fields[segment]);
      if (!child) return path;
      usedMultiField = true;
      mapping = child;
    } else {
      return path;
    }
  }
  if (mapping.type === "alias" && typeof mapping.path === "string") {
    if (aliases.has(path)) return path;
    aliases.add(path);
    return findSourceFieldPath(mappings, mapping.path, aliases);
  }
  return usedMultiField ? sourceSegments.join(".") : path;
}

function tokenCountValues(
  raw: unknown,
  mapping: Record<string, unknown>,
  settings: Record<string, unknown> = {},
): number[] {
  if (raw === undefined) return [];
  const inputs = raw === null
    ? mapping.null_value === undefined ? [] : [{ value: mapping.null_value, analyze: false }]
    : flatten(raw).flatMap((value) => value === null
      ? mapping.null_value === undefined ? [] : [{ value: mapping.null_value, analyze: false }]
      : value === undefined ? [] : [{ value, analyze: true }]);
  return inputs.flatMap(({ value, analyze }) => {
    if (!analyze) {
      const number = typeof value === "number" ? value : Number(value);
      return Number.isInteger(number) && number >= -2_147_483_648 && number <= 2_147_483_647 ? [number] : [];
    }
    return [analyzedTokenPositionCount(
      String(value),
      String(mapping.analyzer ?? "standard"),
      settings,
      mapping.enable_position_increments !== false,
    )];
  });
}

/** Converts dates to epoch milliseconds, so that every format sorts, compares, and aggregates alike. */
function dateSourceValue(value: unknown, format: unknown): unknown {
  if (Array.isArray(value)) return value.map((entry) => dateSourceValue(entry, format));
  const timestamp = dateMillis(value, format);
  return Number.isNaN(timestamp) ? value : timestamp;
}

/**
 * Reads the indexed values of a field from a search view. A field with multi-fields keeps its raw value there,
 * because each of them converts it differently, so those are converted here.
 */
function mappedRawValue(
  source: DocumentSource,
  mappings: Record<string, unknown> | undefined,
  field: string,
  mapping: Record<string, unknown> | undefined,
  settings: Record<string, unknown> | undefined,
): unknown {
  const path = sourceFieldPath(mappings, field);
  const raw = fieldValue(source, path);
  return raw !== undefined && mapping && (mapping.fields !== undefined || path !== field) && !mappingIsRuntimeField(mappings!, field)
    ? indexedFieldValue(raw, mapping, settings) : raw;
}

export function mappedSourceFieldValue(
  source: DocumentSource,
  mappings: Record<string, unknown> | undefined,
  field: string,
  settings: Record<string, unknown> = noIndexSettings,
): unknown {
  const mapping = fieldMapping(mappings, field);
  const raw = mappedRawValue(source, mappings, field, mapping, settings);
  const runtimeMapping = asObject(asObject(mappings?.runtime)?.[field]);
  if (runtimeMapping) {
    if (runtimeMapping.script !== undefined) return raw;
    const type = String(runtimeMapping.type ?? "");
    if (["byte", "short", "integer", "long", "unsigned_long", "half_float", "float", "double", "scaled_float"].includes(type)) {
      const values = flatten(raw).flatMap((value) => {
        if (value === null || value === undefined) return [];
        const number = typeof value === "number" ? value : typeof value === "string" && value.trim() !== "" ? Number(value) : Number.NaN;
        return Number.isFinite(number) ? [number] : [];
      });
      return Array.isArray(raw) ? values : values[0];
    }
    if (type === "boolean") {
      const values = flatten(raw).flatMap((value) => {
        if (typeof value === "boolean") return [value];
        if (typeof value !== "string") return [];
        const normalized = value.trim().toLowerCase();
        return normalized === "true" ? [true] : normalized === "false" ? [false] : [];
      });
      return Array.isArray(raw) ? values : values[0];
    }
    return type === "date" ? dateSourceValue(raw, runtimeMapping.format) : raw;
  }
  if (mapping?.type === "date") return dateSourceValue(raw, mapping.format);
  if (mapping?.type === "constant_keyword") {
    return mapping.value === undefined ? [] : [String(mapping.value)];
  }
  return mapping?.type === "token_count" && !Object.hasOwn(asObject(mappings?.runtime) ?? {}, field)
    ? tokenCountValues(raw, mapping, settings)
    : raw;
}

function bitmapTermsValue(options: Record<string, unknown>, width: RoaringBitmapWidth): DecodedPortableRoaringBitmap {
  const cached = bitmapTermsCache.get(options)?.get(width);
  if (cached) return cached;
  if (typeof options.value !== "string") throw badRequest("[bitmap_terms] query requires a [value]");
  let bitmap: DecodedPortableRoaringBitmap;
  try {
    bitmap = decodePortableRoaringBitmap(options.value, width);
  } catch {
    throw badRequest(width === "integer"
      ? "[bitmap_terms] query value is not a valid serialized RoaringBitmap"
      : "[bitmap_terms] query value is not a valid serialized 64-bit RoaringBitmap in the portable format");
  }
  if (bitmap.hasNegativeValues) {
    throw badRequest(width === "integer"
      ? "[bitmap_terms] query on [integer] field only supports non-negative values (0 to 2147483647)"
      : "[bitmap_terms] query on [long] field only supports non-negative values (0 to 9223372036854775807)");
  }
  const values = bitmapTermsCache.get(options) ?? new Map<RoaringBitmapWidth, DecodedPortableRoaringBitmap>();
  values.set(width, bitmap);
  bitmapTermsCache.set(options, values);
  return bitmap;
}

function validateBitmapTermsQueries(query: unknown, mappings: Record<string, unknown> | undefined): void {
  const visit = (candidate: unknown): void => {
    if (Array.isArray(candidate)) {
      candidate.forEach(visit);
      return;
    }
    const object = asObject(candidate);
    if (!object) return;
    const rawOptions = object.bitmap_terms;
    if (rawOptions !== undefined) {
      const options = asObject(rawOptions);
      if (!options) throw badRequest("[bitmap_terms] query must be an object");
      const unsupported = Object.keys(options).find((key) => !["field", "value", "boost", "_name"].includes(key));
      if (unsupported) throw badRequest(`[bitmap_terms] query does not support [${unsupported}]`);
      if (typeof options.field !== "string" || options.field.trim().length === 0) {
        throw badRequest("[bitmap_terms] query requires a [field]");
      }
      if (typeof options.value !== "string") throw badRequest("[bitmap_terms] query requires a [value]");
      if (options._name !== undefined && typeof options._name !== "string") {
        throw badRequest("[bitmap_terms] query [_name] must be a string");
      }
      if (!Number.isFinite(Number(options.boost ?? 1))) {
        throw badRequest("[bitmap_terms] query [boost] must be a finite number");
      }
      const mapping = fieldMapping(mappings, options.field);
      if (!mapping) return;
      if (mappingIsRuntimeField(mappings, options.field)
        || !["integer", "long"].includes(String(mapping.type)) || mapping.index === false) {
        throw badRequest(`[bitmap_terms] query is not supported on field [${options.field}]: only supported on [integer] and [long] fields indexed with points or terms`);
      }
      bitmapTermsValue(options, mapping.type as RoaringBitmapWidth);
    }
    Object.values(object).forEach(visit);
  };
  visit(query);
}

function docValueFieldPath(mappings: Record<string, unknown> | undefined, path: string, aliases = new Set<string>()): string {
  if (!mappings || Object.hasOwn(asObject(mappings.runtime) ?? {}, path)) return path;
  let mapping: Record<string, unknown> = mappings;
  for (const segment of path.split(".")) {
    const properties = asObject(mapping.properties) ?? {};
    const fields = asObject(mapping.fields) ?? {};
    const child = Object.hasOwn(properties, segment) ? asObject(properties[segment])
      : Object.hasOwn(fields, segment) ? asObject(fields[segment]) : undefined;
    if (!child) return path;
    mapping = child;
  }
  if (mapping.type === "alias" && typeof mapping.path === "string") {
    if (aliases.has(path)) return path;
    aliases.add(path);
    return docValueFieldPath(mappings, mapping.path, aliases);
  }
  return path;
}

export function mappedFieldNames(mappings: Record<string, unknown> | undefined, prefix = ""): string[] {
  if (!mappings) return [];
  const propertyNames = Object.entries(asObject(mappings.properties) ?? {}).flatMap(([name, rawMapping]) => {
    const mapping = asObject(rawMapping);
    if (!mapping) return [];
    const path = prefix ? `${prefix}.${name}` : name;
    const isObject = mapping.type === "object" || mapping.type === "nested"
      || mapping.type === undefined && asObject(mapping.properties) !== undefined;
    return [
      ...(isObject ? [] : [path]),
      ...mappedFieldNames(mapping, path),
    ];
  });
  const multiFieldNames = Object.entries(asObject(mappings.fields) ?? {}).flatMap(([name, rawMapping]) => {
    const mapping = asObject(rawMapping);
    if (!mapping) return [];
    const path = prefix ? `${prefix}.${name}` : name;
    return [path, ...mappedFieldNames(mapping, path)];
  });
  const runtimeNames = prefix ? [] : Object.keys(asObject(mappings.runtime) ?? {});
  return [...propertyNames, ...multiFieldNames, ...runtimeNames];
}

function mappedDateFields(mappings: Record<string, unknown> | undefined, prefix = ""): string[] {
  const properties = asObject(mappings?.properties) ?? {};
  const mappedProperties = Object.entries(properties).flatMap(([field, raw]) => {
    const mapping = asObject(raw);
    if (!mapping) return [];
    const path = prefix ? `${prefix}.${field}` : field;
    return [
      ...(mapping.type === "date" || mapping.type === "date_nanos" ? [path] : []),
      ...mappedDateFields(mapping, path),
    ];
  });
  if (prefix) return mappedProperties;
  const runtime = asObject(mappings?.runtime) ?? {};
  return [...mappedProperties, ...Object.entries(runtime).flatMap(([field, raw]) => {
    const mapping = asObject(raw);
    return mapping?.type === "date" || mapping?.type === "date_nanos" ? [field] : [];
  })];
}

function mappedDateNanosFields(mappings: Record<string, unknown> | undefined): string[] {
  return mappedFieldNames(mappings).filter((field) => fieldMapping(mappings, field)?.type === "date_nanos");
}

const PAINLESS_DOC_VALUE_TYPES = new Set([
  "byte", "short", "integer", "long", "unsigned_long", "half_float", "float", "double", "scaled_float", "token_count",
  "boolean", "date", "date_nanos", "ip", "keyword", "constant_keyword", "wildcard", "version", "geo_point", "geo_shape",
  "text", "match_only_text",
]);

export function painlessDocValuesForDocument(
  document: DocumentSource,
  mappings: Record<string, unknown> | undefined,
  resolveStoredScript?: (id: string) => StoredScriptDefinition | undefined,
  settings: Record<string, unknown> = {},
  sourceNumberTokens?: JsonNumberTokens,
): { values: Record<string, unknown[]>; dateFields: string[]; dateNanosFields: string[]; rankVectorFields: Record<string, RankVectorFieldValues> } {
  const values: Record<string, unknown[]> = {};
  const dateFields: string[] = [];
  const dateNanosFields: string[] = [];
  const runtimeDefinitions = asObject(mappings?.runtime) ?? {};
  const runtimeEvaluationStates = new Map<string, "evaluating" | "evaluated">();
  const evaluateRuntimeField = (field: string, runtimeMapping: Record<string, unknown>, type: string): void => {
    if (Object.hasOwn(values, field)) return;
    const state = runtimeEvaluationStates.get(field);
    if (state === "evaluating") throw badRequest(`runtime field [${field}] has a cyclic dependency`);
    if (state === "evaluated") return;
    runtimeEvaluationStates.set(field, "evaluating");
    try {
      const onScriptError = runtimeFieldScriptErrorMode(field, runtimeMapping);
      const script = typeof runtimeMapping.script === "string" ? { source: runtimeMapping.script } : asObject(runtimeMapping.script);
      const stored = typeof script?.id === "string" ? resolveStoredScript?.(script.id) : undefined;
      if (typeof script?.id === "string" && !stored) throw badRequest(`stored script [${script.id}] not found`);
      const language = typeof script?.lang === "string" ? script.lang : stored?.lang ?? "painless";
      const source = typeof script?.source === "string" ? script.source : typeof stored?.source === "string" ? stored.source : undefined;
      if (script && language !== "painless") throw badRequest(`runtime field [${field}] uses unsupported script language [${language}]`);
      if (!script || !source) {
        values[field] = [];
      } else {
        try {
          const result = executePainlessScript(source, {
            context: runtimeScriptContext(type),
            fieldName: field,
            document,
            source: document,
            params: asObject(script.params) ?? {},
            mappedDocValues: values,
            resolveDocField,
            dateFields,
            dateNanosFields,
          });
          values[field] = result === undefined || result === null ? [] : Array.isArray(result) ? result : [result];
        } catch (error) {
          if (onScriptError !== "continue" || !(error instanceof ApiError) || error.type !== "script_exception") throw error;
          values[field] = [];
        }
      }
      if ((type === "date" || type === "date_nanos") && !dateFields.includes(field)) dateFields.push(field);
      if (type === "date_nanos" && !dateNanosFields.includes(field)) dateNanosFields.push(field);
      runtimeEvaluationStates.set(field, "evaluated");
    } catch (error) {
      runtimeEvaluationStates.delete(field);
      throw error;
    }
  };
  const resolveDocField = (field: string): { values: unknown[]; dateField: boolean; dateNanosField: boolean } | undefined => {
    if (Object.hasOwn(values, field)) {
      return {
        values: values[field]!,
        dateField: dateFields.includes(field),
        dateNanosField: dateNanosFields.includes(field),
      };
    }
    const runtimeMapping = asObject(runtimeDefinitions[field]);
    if (!runtimeMapping) return undefined;
    const type = String(runtimeMapping.type ?? "");
    if (!PAINLESS_DOC_VALUE_TYPES.has(type)) return undefined;
    const isTextField = type === "text" || type === "match_only_text";
    const isTextFielddata = isTextField && runtimeMapping.fielddata === true;
    if ((isTextField && !isTextFielddata) || (runtimeMapping.doc_values === false && !isTextFielddata)) return undefined;
    if (runtimeMapping.script !== undefined) evaluateRuntimeField(field, runtimeMapping, type);
    return {
      values: values[field] ?? [],
      dateField: dateFields.includes(field),
      dateNanosField: dateNanosFields.includes(field),
    };
  };
  const fields = mappedFieldNames(mappings).sort((left, right) => {
    const leftHasScript = asObject(runtimeDefinitions[left])?.script !== undefined;
    const rightHasScript = asObject(runtimeDefinitions[right])?.script !== undefined;
    return Number(leftHasScript) - Number(rightHasScript);
  });
  for (const field of fields) {
    const mapping = fieldMapping(mappings, field);
    const type = String(mapping?.type ?? "");
    const isTextField = type === "text" || type === "match_only_text";
    const isTextFielddata = isTextField && mapping?.fielddata === true;
    if (!mapping
      || (isTextField && !isTextFielddata)
      || (mapping.doc_values === false && !isTextFielddata)
      || !PAINLESS_DOC_VALUE_TYPES.has(type)) continue;

    const runtimeMapping = asObject(asObject(mappings?.runtime)?.[field]);
    if (runtimeMapping?.script !== undefined) {
      evaluateRuntimeField(field, runtimeMapping, type);
      continue;
    }

    const sourcePath = sourceFieldPath(mappings, field);
    let raw = fieldValue(document, sourcePath);
    const sourceNumberValues = jsonNumberTokensAtPath(sourceNumberTokens, sourcePath)?.[""] ?? [];
    let sourceNumberIndex = 0;
    const sourceValueTokens = raw === null
      ? mapping.null_value === undefined ? [] : [undefined]
      : flatten(raw).map((value) => {
        if (typeof value !== "number") return undefined;
        return sourceNumberValues[sourceNumberIndex++];
      });
    const sourceValues = raw === null
      ? mapping.null_value === undefined ? [] : [mapping.null_value]
      : flatten(raw).map((value) => value === null ? mapping.null_value : value);
    let fieldValues: unknown[];
    if (type === "geo_shape") {
      const rawShapes = raw === undefined || raw === null ? []
        : Array.isArray(raw) && raw.every((value) => value === null || typeof value === "string" || asObject(value) !== undefined)
          ? raw.filter((value) => value !== null)
          : [raw];
      try {
        fieldValues = rawShapes.map((shape) => {
          parseGeoShape(shape);
          return shape;
        });
      } catch (error) {
        throw badRequest(error instanceof Error ? error.message : `failed to read geo_shape field [${field}]`);
      }
    } else if (type === "geo_point") {
      try {
        if (raw === null && mapping.null_value !== undefined) raw = mapping.null_value;
        fieldValues = raw === undefined || raw === null ? [] : parseGeoPoints(raw, {
          coerce: mapping.ignore_malformed === true,
          ignoreMalformed: mapping.ignore_malformed === true,
          ignoreZ: mapping.ignore_z_value !== false,
        }).map((point) => ({ __painlessGeoPoint: true, lat: point.lat, lon: point.lon }));
      } catch (error) {
        throw badRequest(error instanceof Error ? error.message : `failed to read geo_point field [${field}]`);
      }
    } else {
      fieldValues = type === "constant_keyword"
        ? mapping.value === undefined ? [] : [String(mapping.value)]
        : type === "token_count"
        ? tokenCountValues(raw, mapping, settings)
        : isTextFielddata
        ? sourceValues.flatMap((value) => value === null || value === undefined
          ? []
          : analyzedTokens(String(value), String(mapping.analyzer ?? "standard"), [], settings).map((token) => token.token))
        : sourceValues.flatMap((value, index) => {
        if (value === null || value === undefined) return [];
        if (type === "long" || type === "unsigned_long") {
          let exact: bigint | undefined;
          if (typeof value === "bigint") exact = value;
          else {
            const token = sourceValueTokens[index];
            const text = typeof token === "string" && /^-?\d+$/u.test(token)
              ? token
              : typeof value === "string" && /^\s*[+-]?\d+\s*$/u.test(value)
                ? value.trim()
                : undefined;
            if (text !== undefined) {
              try {
                exact = BigInt(text);
              } catch {
                exact = undefined;
              }
            } else {
              const number = typeof value === "number" ? value : Number(value);
              if (Number.isFinite(number) && Number.isInteger(number)) exact = BigInt(number);
            }
          }
          const minimum = type === "long" ? -9_223_372_036_854_775_808n : 0n;
          const maximum = type === "long" ? 9_223_372_036_854_775_807n : 18_446_744_073_709_551_615n;
          if (exact === undefined || exact < minimum || exact > maximum) return [];
          return [type === "unsigned_long" ? BigInt.asIntN(64, exact) : exact];
        }
        if (["byte", "short", "integer", "long", "unsigned_long", "half_float", "float", "double", "scaled_float"].includes(type)) {
          const number = typeof value === "number" ? value : typeof value === "string" && value.trim() !== "" ? Number(value) : Number.NaN;
          return Number.isFinite(number) ? [number] : [];
        }
        if (type === "boolean") {
          if (typeof value === "boolean") return [value];
          if (typeof value === "string") {
            const normalized = value.trim().toLowerCase();
            if (normalized === "true") return [true];
            if (normalized === "false") return [false];
          }
          return [];
        }
        if (["keyword", "constant_keyword", "wildcard", "version"].includes(type)) {
          if (typeof value !== "string" && typeof value !== "number" && typeof value !== "boolean") return [];
          const text = String(value);
          const ignoreAbove = Number(mapping.ignore_above);
          return Number.isSafeInteger(ignoreAbove) && ignoreAbove >= 0 && text.length > ignoreAbove
            ? []
            : [normalizeKeywordValue(text, typeof mapping.normalizer === "string" ? mapping.normalizer : undefined, settings)];
        }
        if (type === "ip") {
          const normalized = canonicalMatchIp(value);
          return normalized === undefined ? [] : [normalized];
        }
        return [value];
        });
    }
    if (["date", "date_nanos"].includes(type)) dateFields.push(field);
    if (type === "date_nanos") dateNanosFields.push(field);
    if (type === "long") {
      fieldValues.sort((left, right) => {
        const leftLong = BigInt(String(left));
        const rightLong = BigInt(String(right));
        return leftLong < rightLong ? -1 : leftLong > rightLong ? 1 : 0;
      });
    } else if (type === "unsigned_long") {
      fieldValues.sort((left, right) => {
        const leftUnsigned = BigInt.asUintN(64, BigInt(String(left)));
        const rightUnsigned = BigInt.asUintN(64, BigInt(String(right)));
        return leftUnsigned < rightUnsigned ? -1 : leftUnsigned > rightUnsigned ? 1 : 0;
      });
    } else if (["byte", "short", "integer", "half_float", "float", "double", "scaled_float", "token_count"].includes(type)) {
      fieldValues.sort((left, right) => Number(left) - Number(right));
    } else if (type === "date_nanos") {
      fieldValues.sort((left, right) => {
        const leftNanos = epochNanoseconds(left, "UTC");
        const rightNanos = epochNanoseconds(right, "UTC");
        if (leftNanos === null || rightNanos === null) return dateMillis(left) - dateMillis(right);
        return leftNanos < rightNanos ? -1 : leftNanos > rightNanos ? 1 : 0;
      });
    } else if (type === "date") {
      fieldValues.sort((left, right) => dateMillis(left) - dateMillis(right));
    } else if (["text", "match_only_text"].includes(type)) {
      fieldValues.sort((left, right) => Buffer.compare(Buffer.from(String(left), "utf8"), Buffer.from(String(right), "utf8")));
    } else if (type !== "geo_point" && type !== "geo_shape") {
      fieldValues.sort((left, right) => String(left).localeCompare(String(right)));
    }
    if (["ip", "keyword", "constant_keyword", "wildcard", "version", "text", "match_only_text"].includes(type)) {
      fieldValues = [...new Set(fieldValues)];
    }
    values[field] = fieldValues;
  }
  const rankVectorDocument: StoredDocument = {
    id: "_execute",
    source: document,
    version: 1,
    seqNo: 0,
    primaryTerm: 1,
    indexedAt: "",
  };
  return { values, dateFields, dateNanosFields, rankVectorFields: rankVectorFieldsForDocument(rankVectorDocument, mappings) };
}

interface PainlessScriptInput {
  source: string;
  params: Record<string, unknown>;
}

function painlessScriptInput(raw: unknown, context: SynonymAnalysisContext): PainlessScriptInput {
  const script = typeof raw === "string" ? { source: raw } : asObject(raw);
  if (!script) throw badRequest("Painless script must be a source string or script object");
  const stored = typeof script.id === "string" ? context.storedScripts?.get(script.id) : undefined;
  if (typeof script.id === "string" && !stored) throw badRequest(`stored script [${script.id}] not found`);
  const language = typeof script.lang === "string" ? script.lang : stored?.lang ?? "painless";
  if (language !== "painless" || stored && stored.lang !== "painless") throw badRequest(`script language [${language}] is not available in Query DSL`);
  const source = typeof script.source === "string" ? script.source : typeof stored?.source === "string" ? stored.source : undefined;
  if (!source) throw badRequest("Painless script requires a source or stored script ID");
  return { source, params: asObject(script.params) ?? {} };
}

function runQueryScript(
  raw: unknown,
  scriptContext: PainlessExecutionContext | "terms_set",
  document: StoredDocument,
  context: SynonymAnalysisContext,
  score = 1,
  extraParams: Record<string, unknown> = {},
  fieldName?: string,
  aggregationValue?: unknown,
  mappingsOverride?: Record<string, unknown>,
  settingsOverride?: Record<string, unknown>,
): unknown {
  const script = painlessScriptInput(raw, context);
  const mappings = mappingsOverride ?? context.mappings;
  const settings = settingsOverride ?? context.settings;
  const docValues = mappings === undefined ? undefined : painlessDocValuesForDocument(
    document.source,
    mappings,
    (id) => context.storedScripts?.get(id),
    settings,
    document.sourceNumberTokens ?? jsonNumberTokensFor(document.source),
  );
  return executePainlessScript(script.source, {
    context: scriptContext,
    ...(fieldName === undefined ? {} : { fieldName }),
    ...(aggregationValue === undefined ? {} : { aggregationValue }),
    params: { ...script.params, ...extraParams },
    document: document.source,
    source: originalSource(document.source),
    ...(docValues === undefined ? {} : {
      mappedDocValues: docValues.values,
      dateFields: docValues.dateFields,
      dateNanosFields: docValues.dateNanosFields,
    }),
    rankVectorFields: rankVectorFieldsForDocument(document, mappings),
    geoShapeFields: Object.fromEntries(mappedFieldNames(context.mappings).flatMap((field) => {
      if (fieldMapping(context.mappings, field)?.type !== "geo_shape") return [];
      const value = fieldValue(document.source, sourceFieldPath(context.mappings, field));
      const values = flatten(value).filter((entry) => entry !== undefined && entry !== null);
      return values.length > 0 ? [[field, values]] : [];
    })),
    geoPointFields: Object.fromEntries(mappedFieldNames(context.mappings).flatMap((field) => {
      const mapping = fieldMapping(context.mappings, field);
      if (mapping?.type !== "geo_point") return [];
      let value = fieldValue(document.source, sourceFieldPath(context.mappings, field));
      if ((value === undefined || value === null) && mapping.null_value !== undefined) value = mapping.null_value;
      const values = value === undefined || value === null ? [] : parseGeoPoints(value, {
        coerce: mapping.ignore_malformed === true,
        ignoreMalformed: mapping.ignore_malformed === true,
        ignoreZ: mapping.ignore_z_value !== false,
      }).map((point) => ({ __painlessGeoPoint: true, lat: point.lat, lon: point.lon }));
      return [[field, values]];
    })),
    score,
  });
}

function nonNegativeScriptScore(value: unknown): number {
  const score = Number(value);
  if (!Number.isFinite(score) || score < 0) {
    throw badRequest(`script score must be a finite non-negative number, found [${String(value)}]`);
  }
  return score;
}

function runtimeScriptContext(type: unknown): PainlessExecutionContext {
  if (type === "boolean") return "boolean_field";
  if (type === "date" || type === "date_nanos") return "date_field";
  if (["double", "float", "half_float", "scaled_float"].includes(String(type))) return "double_field";
  if (["long", "integer", "short", "byte"].includes(String(type))) return "long_field";
  if (["keyword", "constant_keyword", "wildcard"].includes(String(type))) return "keyword_field";
  if (type === "ip") return "ip_field";
  if (type === "geo_point") return "geo_point_field";
  if (type === "geo_shape") return "geometry_field";
  if (type === "composite") return "composite_field";
  throw badRequest(`runtime field type [${String(type)}] is not supported`);
}

function runtimeFieldScriptErrorMode(field: string, mapping: Record<string, unknown>): "fail" | "continue" {
  const mode = mapping.on_script_error;
  if (mode === undefined || mode === "fail") return "fail";
  if (mode === "continue") return "continue";
  throw new ApiError(400, "mapper_parsing_exception", `Unknown value [${String(mode)}] for field [on_script_error] - accepted values are [fail, continue]`);
}

function setRuntimeFieldValue(source: DocumentSource, path: string, value: unknown): void {
  setSafePathValue(source, path, value, { emptyPathMessage: "runtime field name must not be empty" });
}

function runtimeMappingsForIndex(
  mappings: Record<string, unknown>,
  runtimeMappings: Record<string, unknown>,
): Record<string, unknown> {
  const result = structuredClone(mappings);
  const existingRuntime = asObject(result.runtime) ?? {};
  result.runtime = { ...existingRuntime, ...structuredClone(runtimeMappings) };
  return result;
}

function runtimeSourceForDocument(
  document: StoredDocument,
  runtimeMappings: Record<string, unknown>,
  mappings: Record<string, unknown>,
  context: SynonymAnalysisContext,
): DocumentSource {
  const source = structuredClone(document.source);
  setOriginalSource(source, document.source);
  for (const [name, rawDefinition] of Object.entries(runtimeMappings)) {
    const definition = asObject(rawDefinition);
    if (!definition) throw badRequest(`runtime mapping [${name}] must be an object`);
    const onScriptError = runtimeFieldScriptErrorMode(name, definition);
    if (definition.script === undefined) {
      // A runtime field without a script reads the document itself, even where the mapping leaves the field out.
      const value = fieldValue(originalSource(document.source), name);
      if (value !== undefined && isSafePathSegment(name)) setRuntimeFieldValue(source, name, structuredClone(value));
      continue;
    }
    const scriptContext = runtimeScriptContext(definition.type);
    try {
      const result = runQueryScript(
        definition.script,
        scriptContext,
        { ...document, source },
        { ...context, mappings },
        1,
        {},
        name,
      );
      if (result === undefined || result === null || Array.isArray(result) && result.length === 0) continue;
      setRuntimeFieldValue(source, name, result);
    } catch (error) {
      if (onScriptError !== "continue" || !(error instanceof ApiError) || error.type !== "script_exception") throw error;
    }
  }
  return source;
}

function vectorOptions(index: SearchIndexState, rawOptions: unknown, allowUnindexed: boolean): {
  field: string;
  queryVector: SemanticVectorValue;
  similarity: string;
  mapping: Record<string, unknown>;
} {
  const options = asObject(rawOptions) ?? {};
  const field = String(options.field ?? "");
  if (!field) throw badRequest("kNN search requires a vector field");
  if (options.query_vector_builder !== undefined) throw badRequest("query_vector_builder requires an inference service");
  const mapping = fieldMapping(index.metadata.mappings, field);
  if (!mapping || !["dense_vector", "semantic_text", "semantic"].includes(String(mapping.type))) {
    throw badRequest(`field [${field}] is not mapped as [dense_vector], [semantic_text], or [semantic]`);
  }
  if (!allowUnindexed && mapping.type === "dense_vector" && mapping.index === false) throw badRequest(`field [${field}] is not indexed for kNN search`);
  const semanticDenseOptions = mapping.type === "semantic"
    ? asObject(asObject(mapping.index_options)?.dense_vector) ?? {}
    : {};
  const storedInference = mapping.type === "semantic" || mapping.type === "semantic_text"
    ? [...index.documents.values()].map((document) => document.inferenceFields?.[field]).find(Boolean)
    : undefined;
  const elementType = String(semanticDenseOptions.element_type ?? storedInference?.elementType
    ?? (mapping.type === "semantic" ? "bfloat16" : mapping.element_type ?? "float"));
  const dimensions = Number(mapping.dims);
  const knownDimensions = Number.isSafeInteger(dimensions) && dimensions > 0 ? dimensions : undefined;
  const queryVector = numericVector(options.query_vector, elementType, knownDimensions)
    ?? (mapping.type === "semantic_text" ? sparseVector(options.query_vector) : undefined);
  if (!queryVector) throw badRequest("query_vector must be a non-empty vector array or encoded vector string");
  const sparse = !Array.isArray(queryVector);
  if (sparse && mapping.type !== "semantic_text") throw badRequest("sparse query vectors require a [semantic_text] field");
  if (Array.isArray(queryVector) && ["byte", "bit"].includes(elementType)
    && !queryVector.every((value) => Number.isInteger(value) && value >= -128 && value <= 127)) {
    throw badRequest(`query_vector for [${elementType}] fields must contain integers between [-128] and [127]`);
  }
  const vectorLength = elementType === "bit" ? dimensions / 8 : dimensions;
  if (Array.isArray(queryVector) && Number.isFinite(dimensions) && dimensions > 0 && queryVector.length !== vectorLength) {
    throw badRequest(`query_vector has [${queryVector.length}] dimensions but field [${field}] has [${dimensions}]`);
  }
  const similarity = String(options.similarity_function ?? storedInference?.similarity ?? mapping.similarity
    ?? (sparse ? "dot_product" : elementType === "bit" ? "l2_norm" : "cosine"));
  if (!["cosine", "dot_product", "l2_norm", "max_inner_product"].includes(similarity)) {
    throw badRequest(`unsupported dense_vector similarity [${similarity}]`);
  }
  if (Array.isArray(queryVector) && elementType === "bit" && similarity !== "l2_norm") throw badRequest("bit vectors only support [l2_norm] similarity");
  const queryMagnitudeSquared = Array.isArray(queryVector) ? vectorSquaredMagnitude(queryVector) : undefined;
  if (queryMagnitudeSquared === 0 && similarity === "cosine") throw badRequest("query_vector cannot be a zero vector with [cosine] similarity");
  if (queryMagnitudeSquared !== undefined && similarity === "dot_product" && elementType !== "byte") {
    if (!isUnitVector(queryVector as number[], elementType)) {
      throw badRequest("query_vector must have unit length for [dot_product] similarity");
    }
  }
  return { field, queryVector, similarity, mapping };
}

function passesSimilarityThreshold(rawSimilarity: number, similarity: string, threshold: unknown): boolean {
  if (threshold === undefined || threshold === null) return true;
  const value = Number(threshold);
  if (!Number.isFinite(value)) return true;
  return similarity === "l2_norm" ? rawSimilarity <= value : rawSimilarity >= value;
}

function vectorSearchCandidates(
  indices: SearchIndexState[],
  rawOptions: unknown,
  defaultK: number,
  allowUnindexed = false,
  storedScripts?: ReadonlyMap<string, StoredScriptDefinition>,
  now = Date.now(),
): VectorCandidate[] {
  const options = asObject(rawOptions) ?? {};
  const normalizedDefaultK = Number.isFinite(defaultK) ? Math.max(1, Math.floor(defaultK)) : 10;
  const requestedK = Number(options.k ?? normalizedDefaultK);
  if (!Number.isSafeInteger(requestedK) || requestedK < 1 || requestedK > 10_000) {
    throw badRequest("k must be a positive integer no greater than [10000]");
  }
  const k = requestedK;
  const requestedNumCandidates = options.num_candidates === undefined
    ? Math.min(10_000, Math.max(k, Math.ceil(k * 1.5)))
    : Number(options.num_candidates);
  if (!Number.isSafeInteger(requestedNumCandidates) || requestedNumCandidates < k || requestedNumCandidates > 10_000) {
    throw badRequest(`num_candidates must be an integer between [${k}] and [10000]`);
  }
  if (options.visit_percentage !== undefined
    && (typeof options.visit_percentage !== "number" || !Number.isFinite(options.visit_percentage)
      || options.visit_percentage < 0 || options.visit_percentage > 100)) {
    throw badRequest("visit_percentage must be a number between [0] and [100]");
  }
  const candidates: VectorCandidate[] = [];
  for (const index of indices) {
    const configuration = vectorOptions(index, options, allowUnindexed);
    const filters = toClauses(options.filter);
    const documents = filters.length === 0 ? undefined : [...index.documents.values()];
    const filterContext = documents === undefined ? undefined : analysisContext(index, index.metadata.mappings, storedScripts, undefined, now);
    const eligibleDocuments = documents === undefined ? undefined : documents.filter((document) => filters.every((filter) => matchClause(
      filter,
      document,
      documents,
      index.invertedIndex,
      index.metadata.mappings,
      filterContext!,
    ).matched));
    const eligibleIds = eligibleDocuments === undefined ? undefined : new Set(eligibleDocuments.map((document) => document.id));
    const documentById = index.documents;
    const indexOptions = asObject(configuration.mapping.index_options) ?? {};
    const indexType = String(indexOptions.type ?? "hnsw");
    const vectorSegments: VectorIndexSegment[] = [...index.invertedIndex.vectorSegments];
    if (index.invertedIndex.vectorDocumentSequenceNumbers.size > 0) {
      vectorSegments.push({
        documentSequenceNumbers: index.invertedIndex.vectorDocumentSequenceNumbers,
        vectorFields: index.invertedIndex.vectorFields,
        diskBbqFields: index.invertedIndex.diskBbqFields,
        scalarQuantizedFlatFields: index.invertedIndex.scalarQuantizedFlatFields,
        liveDocumentCount: index.invertedIndex.vectorDocumentSequenceNumbers.size,
      });
    }
    const segmentEligibility = (segment: VectorIndexSegment) => (documentId: string): boolean => {
      const document = documentById.get(documentId);
      return document !== undefined
        && document.seqNo === segment.documentSequenceNumbers.get(documentId)
        && (eligibleIds === undefined || eligibleIds.has(documentId));
    };
    const canUseIndexedVectorSearch = !allowUnindexed
      && Array.isArray(configuration.queryVector)
      && configuration.mapping.index !== false
      && (eligibleIds === undefined || eligibleIds.size > 0);
    const hnswSegments = canUseIndexedVectorSearch && isHnswIndexType(indexType)
      ? vectorSegments.flatMap((segment) => {
        const fieldIndex = segment.vectorFields.get(configuration.field);
        return fieldIndex && fieldIndex.similarity === configuration.similarity
          ? [{ fieldIndex, isEligibleDocument: segmentEligibility(segment) }]
          : [];
      })
      : [];
    const diskBbqSegments = canUseIndexedVectorSearch && indexType === "bbq_disk"
      ? vectorSegments.flatMap((segment) => {
        const fieldIndex = segment.diskBbqFields.get(configuration.field);
        return fieldIndex && fieldIndex.similarity === configuration.similarity
          ? [{ fieldIndex, isEligibleDocument: segmentEligibility(segment) }]
          : [];
      })
      : [];
    const scalarQuantizedFlatSegments = canUseIndexedVectorSearch && (indexType === "int8_flat" || indexType === "int4_flat")
      ? vectorSegments.flatMap((segment) => {
        const fieldIndex = segment.scalarQuantizedFlatFields.get(configuration.field);
        return fieldIndex && fieldIndex.similarity === configuration.similarity
          ? [{ fieldIndex, isEligibleDocument: segmentEligibility(segment) }]
          : [];
      })
      : [];
    const useHnsw = hnswSegments.length > 0;
    const useDiskBbq = diskBbqSegments.length > 0;
    const useScalarQuantizedFlat = scalarQuantizedFlatSegments.length > 0;
    const explicitRescore = asObject(options.rescore_vector);
    if (options.rescore_vector !== undefined && (!explicitRescore
      || Object.keys(explicitRescore).some((key) => key !== "oversample")
      || typeof explicitRescore.oversample !== "number"
      || !Number.isFinite(explicitRescore.oversample)
      || explicitRescore.oversample < 1 && explicitRescore.oversample !== 0
      || explicitRescore.oversample > 10)) {
      throw badRequest("rescore_vector requires an [oversample] value greater than or equal to [1] or exactly [0], up to [10]");
    }
    const mappingRescore = asObject(indexOptions.rescore_vector);
    const diskBbqBudgets = useDiskBbq
      ? diskBbqSearchBudgets(
        k,
        diskBbqSegments.map(({ fieldIndex }) => fieldIndex.rescoreOversample),
        explicitRescore?.oversample === undefined ? undefined : Number(explicitRescore.oversample),
      )
      : undefined;
    const quantizedHnsw = hnswSegments.some(({ fieldIndex }) => fieldIndex.quantizationBits > 0);
    const rescoreOversample = explicitRescore?.oversample === undefined
      ? useDiskBbq
        ? diskBbqBudgets?.maximumRescoreOversample ?? Number(mappingRescore?.oversample ?? 0)
        : mappingRescore?.oversample === undefined ? indexType === "bbq_hnsw" ? 3 : 0 : Number(mappingRescore.oversample)
      : Number(explicitRescore.oversample);
    const rescoreEnabled = (quantizedHnsw || useDiskBbq) && rescoreOversample > 0;
    const searchNumCandidates = rescoreEnabled
      ? Math.min(10_000, Math.max(requestedNumCandidates, Math.ceil(k * rescoreOversample)))
      : requestedNumCandidates;
    const rescoreWindow = diskBbqBudgets?.shardMergeBudget ?? (rescoreEnabled
      ? Math.min(searchNumCandidates, Math.max(k, Math.ceil(k * rescoreOversample)))
      : k);
    const visitPercentage = Number(options.visit_percentage ?? indexOptions.default_visit_percentage ?? 0);
    const vectorSourceCandidates = function* (): Generator<VectorSourceCandidate> {
      if (useHnsw) {
        const rescoreHnsw = quantizedHnsw && rescoreEnabled;
        const approximateCandidates: Array<{ documentId: string; score: number; rawSimilarity: number }> = [];
        const compareApproximateCandidates = (
          left: { documentId: string; score: number },
          right: { documentId: string; score: number },
        ): number => right.score - left.score || left.documentId.localeCompare(right.documentId);
        for (const { fieldIndex: segmentIndex, isEligibleDocument } of hnswSegments) {
          for (const candidate of searchHnswVectorField(
            segmentIndex,
            configuration.queryVector as number[],
            searchNumCandidates,
            isEligibleDocument,
            !rescoreHnsw && options.similarity !== undefined && options.similarity !== null,
          )) {
            if (!rescoreHnsw
              && !passesSimilarityThreshold(candidate.rawSimilarity, configuration.similarity, options.similarity)) continue;
            retainTopCandidates(approximateCandidates, candidate, rescoreHnsw ? rescoreWindow : k, compareApproximateCandidates);
          }
        }
        for (const { documentId, score, rawSimilarity } of approximateCandidates) {
          const document = documentById.get(documentId);
          if (!document) continue;
          if (rescoreHnsw) {
            const vector = storedDenseVector(
              fieldValue(document.source, configuration.field),
              String(configuration.mapping.element_type ?? "float"),
              Number(configuration.mapping.dims),
            );
            if (vector) yield { document, vector };
          } else {
            yield { document, approximate: { score, rawSimilarity } };
          }
        }
        return;
      }
      if (useDiskBbq) {
        const approximateCandidates: Array<{ documentId: string; score: number; rawSimilarity: number }> = [];
        const compareApproximateCandidates = (
          left: { documentId: string; score: number },
          right: { documentId: string; score: number },
        ): number => right.score - left.score || left.documentId.localeCompare(right.documentId);
        const hasSimilarityThreshold = !rescoreEnabled && options.similarity !== undefined && options.similarity !== null;
        const sharedMinCompetitiveScore = diskBbqSegments.length > 1 && !hasSimilarityThreshold
          ? SharedMinCompetitiveScore.create()
          : undefined;
        const maximumLeafCollectorBudget = diskBbqBudgets!.leafCollectorBudgets.reduce(
          (maximum, budget) => Math.max(maximum, budget),
          0,
        );
        for (let segmentPosition = 0; segmentPosition < diskBbqSegments.length; segmentPosition += 1) {
          const { fieldIndex: segmentIndex, isEligibleDocument } = diskBbqSegments[segmentPosition]!;
          const leafCollectorBudget = diskBbqBudgets!.leafCollectorBudgets[segmentPosition]!;
          const leafMinCompetitiveScore = sharedMinCompetitiveScore === undefined
            ? undefined
            : leafCollectorBudget < maximumLeafCollectorBudget
              ? sharedMinCompetitiveScore.readOnly()
              : sharedMinCompetitiveScore;
          const leafCandidates = searchDiskBbqVectorField(
            segmentIndex,
            configuration.queryVector as number[],
            leafCollectorBudget,
            k,
            visitPercentage,
            isEligibleDocument,
            searchNumCandidates,
            leafMinCompetitiveScore,
          );
          for (const candidate of leafCandidates) {
            if (!rescoreEnabled
              && !passesSimilarityThreshold(candidate.rawSimilarity, configuration.similarity, options.similarity)) continue;
            retainTopCandidates(approximateCandidates, candidate, rescoreWindow, compareApproximateCandidates);
          }
        }
        for (const { documentId, score, rawSimilarity } of approximateCandidates) {
          const document = documentById.get(documentId);
          if (!document) continue;
          const vector = storedDenseVector(fieldValue(document.source, configuration.field), String(configuration.mapping.element_type ?? "float"), Number(configuration.mapping.dims));
          if (!vector) continue;
          yield !rescoreEnabled
            ? { document, vector, approximate: { score, rawSimilarity } }
            : { document, vector };
        }
        return;
      }
      if (useScalarQuantizedFlat) {
        const indexedDocumentIds = new Set<string>();
        for (const { fieldIndex: segmentIndex, isEligibleDocument } of scalarQuantizedFlatSegments) {
          for (const candidate of searchScalarQuantizedFlatVectorField(
            segmentIndex,
            configuration.queryVector as number[],
            isEligibleDocument,
          )) {
            const document = documentById.get(candidate.documentId);
            if (!document) continue;
            const vector = storedDenseVector(
              fieldValue(document.source, configuration.field),
              String(configuration.mapping.element_type ?? "float"),
              Number(configuration.mapping.dims),
            );
            if (!vector) continue;
            indexedDocumentIds.add(candidate.documentId);
            yield {
              document,
              vector,
              approximate: { score: candidate.score, rawSimilarity: candidate.rawSimilarity },
            };
          }
        }
        for (const document of eligibleDocuments ?? index.documents.values()) {
          if (indexedDocumentIds.has(document.id)) continue;
          const vector = storedDenseVector(
            fieldValue(document.source, configuration.field),
            String(configuration.mapping.element_type ?? "float"),
            Number(configuration.mapping.dims),
          );
          if (vector) yield { document, vector };
        }
        return;
      }
      if (configuration.mapping.type === "semantic_text" || configuration.mapping.type === "semantic") {
        for (const document of eligibleDocuments ?? index.documents.values()) {
          const inference = document.inferenceFields?.[configuration.field];
          const vectors = inference?.chunks.map((chunk) => chunk.embeddings) ?? [];
          let best: { vector: SemanticVectorValue; score: number } | undefined;
          for (const vector of vectors) {
            const score = semanticVectorSimilarity(
              configuration.queryVector,
              vector,
              configuration.similarity,
              inference?.elementType ?? "float",
              Array.isArray(configuration.queryVector) ? configuration.queryVector.length : 0,
            )?.score;
            if (score !== undefined && (best === undefined || score > best.score)) best = { vector, score };
          }
          if (best) yield { document, vector: best.vector };
        }
        return;
      }
      for (const document of eligibleDocuments ?? index.documents.values()) {
        const vector = storedDenseVector(fieldValue(document.source, configuration.field), String(configuration.mapping.element_type ?? "float"), Number(configuration.mapping.dims));
        if (vector) yield { document, vector };
      }
    };
    const shardCandidates: VectorCandidate[] = [];
    for (const { document, vector, approximate } of vectorSourceCandidates()) {
      if (!vector && !approximate) continue;
      const result = approximate ?? (vector ? semanticVectorSimilarity(
        configuration.queryVector,
        vector,
        configuration.similarity,
        String(configuration.mapping.element_type ?? "float"),
        Number(configuration.mapping.dims ?? (Array.isArray(configuration.queryVector) ? configuration.queryVector.length : 0)),
      ) : undefined);
      if (!result) continue;
      if (!passesSimilarityThreshold(result.rawSimilarity, configuration.similarity, options.similarity)) continue;
      retainTopCandidates(shardCandidates, {
        index: index.metadata.name,
        shardId: index.shardId,
        document,
        score: result.score,
        rawSimilarity: result.rawSimilarity,
        similarity: configuration.similarity,
        sortValues: [],
      }, k, compareVectorCandidate);
    }
    candidates.push(...shardCandidates);
  }
  candidates.sort((left, right) => right.score - left.score
    || left.index.localeCompare(right.index)
    || left.shardId - right.shardId
    || left.document.id.localeCompare(right.document.id));
  return candidates.slice(0, k);
}

function parseQueryGeoPoints(value: unknown, validationMethod: unknown): GeoPoint[] {
  const method = String(validationMethod ?? "strict").toLowerCase();
  if (!["strict", "coerce", "ignore_malformed"].includes(method)) throw badRequest(`unsupported geo validation method [${method}]`);
  try {
    return parseGeoPoints(value, {
      coerce: method === "coerce" || method === "ignore_malformed",
      ignoreMalformed: method === "ignore_malformed",
    });
  } catch (error) {
    throw badRequest(error instanceof Error ? error.message : String(error));
  }
}

function applyDateMath(timestamp: number, expression: string): number {
  if (!expression) return timestamp;
  const parsed = /^((?:[+-]\d+(?:ms|s|m|h|d|w|M|y))*)(?:\/(ms|s|m|h|d|w|M|y))?$/.exec(expression);
  if (!parsed) throw badRequest(`invalid date math expression [${expression}]`);
  let current = timestamp;
  const operations = parsed[1] ?? "";
  const operationPattern = /([+-])(\d+)(ms|s|m|h|d|w|M|y)/g;
  let consumed = "";
  for (const match of operations.matchAll(operationPattern)) {
    consumed += match[0];
    const amount = Number(match[2]) * (match[1] === "-" ? -1 : 1);
    const unit = match[3];
    const date = new Date(current);
    if (unit === "M" || unit === "y") {
      const day = date.getUTCDate();
      date.setUTCDate(1);
      if (unit === "M") date.setUTCMonth(date.getUTCMonth() + amount);
      else date.setUTCFullYear(date.getUTCFullYear() + amount);
      const finalDay = new Date(Date.UTC(date.getUTCFullYear(), date.getUTCMonth() + 1, 0)).getUTCDate();
      date.setUTCDate(Math.min(day, finalDay));
    }
    else {
      const factors: Record<string, number> = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000, w: 604_800_000 };
      current += amount * factors[unit!]!;
      continue;
    }
    current = date.getTime();
  }
  if (consumed !== operations) throw badRequest(`invalid date math expression [${expression}]`);
  const rounding = parsed[2];
  if (!rounding) return current;
  const date = new Date(current);
  if (rounding === "ms") return current;
  if (rounding === "s") date.setUTCMilliseconds(0);
  else if (rounding === "m") date.setUTCSeconds(0, 0);
  else if (rounding === "h") date.setUTCMinutes(0, 0, 0);
  else if (rounding === "d") date.setUTCHours(0, 0, 0, 0);
  else if (rounding === "w") {
    date.setUTCHours(0, 0, 0, 0);
    date.setUTCDate(date.getUTCDate() - (date.getUTCDay() + 6) % 7);
  } else if (rounding === "M") {
    date.setUTCDate(1);
    date.setUTCHours(0, 0, 0, 0);
  } else if (rounding === "y") {
    date.setUTCMonth(0, 1);
    date.setUTCHours(0, 0, 0, 0);
  }
  return date.getTime();
}

function parseDateMathOrigin(value: unknown, now = Date.now()): number {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (typeof value !== "string" || value.trim().length === 0) throw badRequest("distance_feature [origin] must be a date value");
  const text = value.trim();
  const separator = text.indexOf("||");
  const base = separator >= 0 ? text.slice(0, separator) : text;
  const expression = separator >= 0 ? text.slice(separator + 2) : "";
  let timestamp: number;
  if (base === "now") timestamp = now;
  else if (base.startsWith("now")) timestamp = applyDateMath(now, base.slice(3));
  else if (/^-?\d{10,}$/.test(base)) timestamp = Number(base);
  else timestamp = dateMillis(base);
  if (!Number.isFinite(timestamp)) throw badRequest(`distance_feature [origin] contains an invalid date [${text}]`);
  return applyDateMath(timestamp, expression);
}

function parseDateFeaturePivot(value: unknown): number {
  const text = String(value ?? "").trim();
  const match = /^(\d+(?:\.\d+)?)(nanos|ns|micros|us|ms|s|m|h|d|w)$/.exec(text);
  if (!match) throw badRequest(`distance_feature [pivot] [${text}] must be a positive time unit`);
  const factors: Record<string, number> = {
    nanos: 0.000001,
    ns: 0.000001,
    micros: 0.001,
    us: 0.001,
    ms: 1,
    s: 1_000,
    m: 60_000,
    h: 3_600_000,
    d: 86_400_000,
    w: 604_800_000,
  };
  const milliseconds = Number(match[1]) * factors[match[2]!]!;
  if (!Number.isFinite(milliseconds) || milliseconds <= 0) throw badRequest("distance_feature [pivot] must be greater than zero");
  return milliseconds;
}

function dateFeatureValueNanos(value: unknown): bigint | undefined {
  if (typeof value === "number") return Number.isFinite(value) ? BigInt(Math.trunc(value)) * 1_000_000n : undefined;
  if (typeof value !== "string" || value.length === 0) return undefined;
  const timestampMillis = dateFeatureValueMillis(value);
  if (timestampMillis === undefined) return undefined;
  const fraction = /[T ]\d{2}:\d{2}:\d{2}\.(\d+)/.exec(value)?.[1];
  if (!fraction) return BigInt(timestampMillis) * 1_000_000n;
  const fractionNanos = BigInt((fraction + "000000000").slice(0, 9));
  const fractionMillis = Number((fraction + "000").slice(0, 3));
  return BigInt(timestampMillis - fractionMillis) * 1_000_000n + fractionNanos;
}

function parseDateFeatureOriginNanos(value: unknown, now: number): bigint {
  if (typeof value === "number" && Number.isFinite(value)) return BigInt(Math.trunc(value)) * 1_000_000n;
  if (typeof value !== "string") throw badRequest("distance_feature [origin] must be a date value");
  if (!value.includes("||") && !value.startsWith("now")) {
    const timestamp = dateFeatureValueNanos(value);
    if (timestamp !== undefined) return timestamp;
  }
  const timestampMillis = parseDateMathOrigin(value, now);
  const base = value.split("||", 1)[0]!;
  const fraction = /[T ]\d{2}:\d{2}:\d{2}\.(\d+)/.exec(base)?.[1];
  if (!fraction) return BigInt(Math.trunc(timestampMillis)) * 1_000_000n;
  const fractionNanos = BigInt((fraction + "000000000").slice(0, 9));
  const fractionMillis = BigInt(Number((fraction + "000").slice(0, 3)));
  const residualNanos = fractionNanos - fractionMillis * 1_000_000n;
  return BigInt(Math.trunc(timestampMillis)) * 1_000_000n + residualNanos;
}

function dateFeatureValueMillis(value: unknown): number | undefined {
  if (typeof value === "number") return Number.isFinite(value) ? value : undefined;
  if (typeof value !== "string" || value.length === 0) return undefined;
  const timestamp = /^-?\d{10,}$/.test(value) ? Number(value) : dateMillis(value);
  return Number.isFinite(timestamp) ? timestamp : undefined;
}

function distanceFeatureClause(
  body: unknown,
  document: StoredDocument,
  mappings: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
): MatchResult {
  const options = asObject(body) ?? {};
  const field = String(options.field ?? "");
  if (!field) throw badRequest("distance_feature query requires a [field]");
  if (options.origin === undefined) throw badRequest("distance_feature query requires an [origin]");
  if (options.pivot === undefined) throw badRequest("distance_feature query requires a [pivot]");
  const mapping = fieldMapping(mappings, field);
  const type = String(mapping?.type ?? "");
  if (!mapping || !["date", "date_nanos", "geo_point"].includes(type)) {
    throw badRequest(`field [${field}] must be mapped as [date], [date_nanos], or [geo_point] for a [distance_feature] query`);
  }
  if (mapping?.index === false) throw badRequest(`field [${field}] must be indexed for a [distance_feature] query`);
  if (mapping?.doc_values === false) throw badRequest(`field [${field}] must have doc values for a [distance_feature] query`);
  const boost = Number(options.boost ?? 1);
  if (!Number.isFinite(boost) || boost < 0) throw badRequest("distance_feature [boost] must be a non-negative number");
  let pivot: number;
  let origin: number | bigint | GeoPoint;
  try {
    if (type === "geo_point") {
      pivot = parseDistanceMeters(options.pivot);
      if (!Number.isFinite(pivot)) throw new Error("distance_feature [pivot] must be a finite distance");
      const points = parseGeoPoints(options.origin, { ignoreZ: mapping.ignore_z_value !== false });
      if (points.length !== 1) throw new Error("origin must contain exactly one geopoint");
      origin = points[0]!;
    } else if (type === "date_nanos") {
      pivot = parseDateFeaturePivot(options.pivot) * 1_000_000;
      origin = parseDateFeatureOriginNanos(options.origin, context.now ?? Date.now());
    } else {
      pivot = parseDateFeaturePivot(options.pivot);
      origin = parseDateMathOrigin(options.origin, context.now ?? Date.now());
    }
  } catch (error) {
    if (error instanceof ApiError) throw error;
    throw badRequest(error instanceof Error ? error.message : String(error));
  }
  if (pivot <= 0) throw badRequest("distance_feature [pivot] must be greater than zero");

  const sourceField = sourceFieldPath(mappings, field);
  const rawValue = fieldValue(document.source, sourceField);
  const value = (rawValue === null && mapping.null_value !== undefined) ? mapping.null_value : rawValue;
  let distance: number | undefined;
  if (type === "geo_point") {
    if (value !== undefined && value !== null) {
      try {
        const points = parseGeoPoints(value, {
          coerce: mapping.ignore_malformed === true,
          ignoreMalformed: mapping.ignore_malformed === true,
          ignoreZ: mapping.ignore_z_value !== false,
        });
        if (points.length > 0) distance = Math.min(...points.map((point) => geoDistanceMeters(origin as GeoPoint, point)));
      } catch {
        distance = undefined;
      }
    }
  } else if (type === "date_nanos") {
    const timestamps = flatten(value).map(dateFeatureValueNanos).filter((timestamp): timestamp is bigint => timestamp !== undefined);
    if (timestamps.length > 0) {
      const originNanos = origin as bigint;
      distance = Math.min(...timestamps.map((timestamp) => Number(timestamp >= originNanos ? timestamp - originNanos : originNanos - timestamp)));
    }
  } else {
    const timestamps = flatten(value).map(dateFeatureValueMillis).filter((timestamp): timestamp is number => timestamp !== undefined);
    if (timestamps.length > 0) distance = Math.min(...timestamps.map((timestamp) => Math.abs((origin as number) - timestamp)));
  }
  if (distance === undefined) return { matched: false, score: 0 };
  return { matched: true, score: boost * pivot / (pivot + distance) };
}

interface RankFeatureTarget {
  mapping: Record<string, unknown>;
  path: string;
  feature?: string;
}

function rankFeatureTarget(mappings: Record<string, unknown> | undefined, path: string): RankFeatureTarget | undefined {
  const mapping = fieldMapping(mappings, path);
  if (mapping?.type === "rank_feature") return { mapping, path };
  const segments = path.split(".");
  for (let prefixLength = segments.length - 1; prefixLength > 0; prefixLength -= 1) {
    const parentPath = segments.slice(0, prefixLength).join(".");
    const parentMapping = fieldMapping(mappings, parentPath);
    if (parentMapping?.type === "rank_features") {
      return { mapping: parentMapping, path: parentPath, feature: segments.slice(prefixLength).join(".") };
    }
  }
  return undefined;
}

function quantizeRankFeatureValue(value: number): number {
  if (!Number.isFinite(value) || value <= 0) return value;
  const exponent = Math.floor(Math.log2(value));
  const quantum = 2 ** (exponent - 8);
  if (quantum === 0 || !Number.isFinite(quantum)) return value;
  const quantized = Math.round(value / quantum) * quantum;
  return quantized > 0 && Number.isFinite(quantized) ? quantized : value;
}

function rankFeatureValue(
  document: StoredDocument,
  target: RankFeatureTarget,
  mappings: Record<string, unknown> | undefined,
): number | undefined {
  const sourcePath = sourceFieldPath(mappings, target.path);
  const value = fieldValue(document.source, sourcePath);
  const featureValue = target.feature === undefined ? value : asObject(value)?.[target.feature];
  return typeof featureValue === "number" && Number.isFinite(featureValue) && featureValue > 0
    ? quantizeRankFeatureValue(featureValue)
    : undefined;
}

const rankFeaturePivotCache = new WeakMap<StoredDocument[], Map<string, number>>();

function defaultRankFeaturePivot(
  allDocuments: StoredDocument[],
  target: RankFeatureTarget,
  mappings: Record<string, unknown> | undefined,
): number {
  let pivots = rankFeaturePivotCache.get(allDocuments);
  if (!pivots) {
    pivots = new Map<string, number>();
    rankFeaturePivotCache.set(allDocuments, pivots);
  }
  const cacheKey = `${target.path}.${target.feature ?? ""}`;
  const cached = pivots.get(cacheKey);
  if (cached !== undefined) return cached;
  let logTotal = 0;
  let count = 0;
  for (const document of allDocuments) {
    const value = rankFeatureValue(document, target, mappings);
    if (value === undefined) continue;
    logTotal += Math.log(value);
    count += 1;
  }
  const pivot = count === 0 ? 1 : quantizeRankFeatureValue(Math.exp(logTotal / count));
  pivots.set(cacheKey, pivot);
  return pivot;
}

function rankFeatureClause(
  body: unknown,
  document: StoredDocument,
  allDocuments: StoredDocument[],
  mappings: Record<string, unknown> | undefined,
): MatchResult {
  const options = asObject(body) ?? {};
  if (typeof options.field !== "string" || options.field.length === 0) throw badRequest("rank_feature query requires a [field]");
  const target = rankFeatureTarget(mappings, options.field);
  if (!target) throw badRequest(`field [${options.field}] must be mapped as [rank_feature] or [rank_features] for a [rank_feature] query`);
  const functionNames = ["saturation", "log", "sigmoid", "linear"]
    .filter((name) => Object.hasOwn(options, name));
  if (functionNames.length > 1) throw badRequest("rank_feature query accepts only one scoring function");
  if (functionNames.some((name) => !asObject(options[name]))) throw badRequest("rank_feature scoring functions must be objects");
  const allowed = new Set(["field", "boost", "_name", ...functionNames]);
  const unknown = Object.keys(options).find((name) => !allowed.has(name));
  if (unknown) throw badRequest(`rank_feature query does not support [${unknown}]`);
  const boost = Number(options.boost ?? 1);
  if (!Number.isFinite(boost) || boost < 0) throw badRequest("rank_feature [boost] must be a non-negative number");

  const value = rankFeatureValue(document, target, mappings);
  if (value === undefined) return { matched: false, score: 0 };
  const positiveScoreImpact = target.mapping.positive_score_impact !== false;
  const functionName = functionNames[0] ?? "saturation";
  const functionOptions = asObject(options[functionName]) ?? {};
  let featureScore: number;
  if (functionName === "linear") {
    if (Object.keys(functionOptions).length > 0) throw badRequest("rank_feature [linear] does not accept parameters");
    featureScore = positiveScoreImpact ? value : quantizeRankFeatureValue(1 / value);
  } else if (functionName === "log") {
    if (!positiveScoreImpact) throw badRequest("rank_feature [log] only supports fields with positive score impact");
    const scalingFactor = Number(functionOptions.scaling_factor);
    if (!Number.isFinite(scalingFactor) || scalingFactor <= 0) {
      throw badRequest("rank_feature [log] requires a positive [scaling_factor]");
    }
    if (Object.keys(functionOptions).some((name) => name !== "scaling_factor")) throw badRequest("rank_feature [log] only accepts [scaling_factor]");
    featureScore = Math.log(scalingFactor + value);
  } else {
    const isSigmoid = functionName === "sigmoid";
    const pivotValue = functionOptions.pivot;
    const pivot = pivotValue === undefined && !isSigmoid
      ? defaultRankFeaturePivot(allDocuments, target, mappings)
      : Number(pivotValue);
    if (!Number.isFinite(pivot) || pivot <= 0) throw badRequest(`rank_feature [${functionName}] requires a positive [pivot]`);
    let exponent = 1;
    if (isSigmoid) {
      exponent = Number(functionOptions.exponent);
      if (!Number.isFinite(exponent) || exponent <= 0) throw badRequest("rank_feature [sigmoid] requires a positive [exponent]");
      if (Object.keys(functionOptions).some((name) => name !== "pivot" && name !== "exponent")) {
        throw badRequest("rank_feature [sigmoid] only accepts [pivot] and [exponent]");
      }
    } else if (Object.keys(functionOptions).some((name) => name !== "pivot")) {
      throw badRequest("rank_feature [saturation] only accepts [pivot]");
    }
    const logRatio = exponent * (Math.log(value) - Math.log(pivot));
    const positiveScore = logRatio >= 0
      ? 1 / (1 + Math.exp(-logRatio))
      : Math.exp(logRatio) / (1 + Math.exp(logRatio));
    featureScore = positiveScoreImpact ? positiveScore : 1 - positiveScore;
  }
  const score = featureScore * boost;
  if (!Number.isFinite(score)) throw badRequest("rank_feature query produced a non-finite score");
  return { matched: true, score };
}

function requireGeoPointMapping(
  mappings: Record<string, unknown> | undefined,
  field: string,
  ignoreUnmapped: boolean,
): Record<string, unknown> | undefined {
  const mapping = fieldMapping(mappings, field);
  if (mappings && (!mapping || mapping.type !== "geo_point")) {
    if (ignoreUnmapped) return undefined;
    throw badRequest(`field [${field}] is not mapped as [geo_point]`);
  }
  return mapping;
}

function documentGeoPoints(document: StoredDocument, field: string, mapping?: Record<string, unknown>): GeoPoint[] {
  const sourceValue = fieldValue(document.source, field);
  const value = (sourceValue === null || sourceValue === undefined) && mapping?.null_value !== undefined
    ? mapping.null_value
    : sourceValue;
  if (value === undefined || value === null) return [];
  try {
    const ignoreMalformed = mapping?.ignore_malformed === true;
    return parseGeoPoints(value, {
      coerce: ignoreMalformed,
      ignoreMalformed,
      ignoreZ: mapping?.ignore_z_value !== false,
    });
  } catch {
    return [];
  }
}

function requireGeoShapeMapping(
  mappings: Record<string, unknown> | undefined,
  field: string,
  ignoreUnmapped: boolean,
): Record<string, unknown> | undefined {
  const mapping = fieldMapping(mappings, field);
  if (mappings && (!mapping || !["geo_point", "geo_shape"].includes(String(mapping.type)))) {
    if (ignoreUnmapped) return undefined;
    throw badRequest(`field [${field}] is not mapped as [geo_shape] or [geo_point]`);
  }
  if (mapping?.index === false && mapping.doc_values === false) {
    throw new ApiError(400, "query_shard_exception",
      `failed to create query: Cannot search on field [${field}] since it is not indexed nor has doc values.`);
  }
  return mapping;
}

function documentGeoShape(
  document: StoredDocument,
  field: string,
  mapping?: Record<string, unknown>,
): GeoShapeGeometry | undefined {
  const sourceValue = fieldValue(document.source, field);
  const value = (sourceValue === null || sourceValue === undefined) && mapping?.null_value !== undefined
    ? mapping.null_value
    : sourceValue;
  if (value === undefined || value === null) return undefined;
  if (mapping?.type === "geo_point") {
    return geoShapeFromPoints(parseGeoPoints(value, {
      coerce: mapping.ignore_malformed === true,
      ignoreMalformed: mapping.ignore_malformed === true,
      ignoreZ: mapping.ignore_z_value !== false,
    }));
  }
  if (mapping === undefined) {
    try { return geoShapeFromPoints(parseGeoPoints(value)); } catch { /* Try the geo_shape formats below. */ }
  }
  return parseGeoShape(value, {
    coerce: mapping?.coerce === true,
    ignoreZ: mapping?.ignore_z_value !== false,
    orientation: mapping?.orientation,
  });
}

interface GeoShapeQueryPlan {
  shape: GeoShapeGeometry;
  candidateIds?: Set<string>;
}

function geometryHasLineForWithin(geometry: GeoShapeGeometry, isRoot = true): boolean {
  if (isRoot && geoShapeIsEmpty(geometry)) return false;
  switch (geometry.type) {
    case "LineString": return true;
    case "MultiLineString": return geometry.coordinates.some((line) => line.length > 0);
    case "GeometryCollection": return !geoShapeIsEmpty(geometry)
      && geometry.geometries.some((part) => geometryHasLineForWithin(part, false));
    default: return false;
  }
}

function validateGeoShapeStrategy(strategy: unknown, relation: GeoShapeRelation): void {
  if (strategy === undefined) return;
  if (strategy !== "term" && strategy !== "recursive") {
    throw badRequest(`Unknown strategy [${String(strategy)}]`);
  }
  if (strategy === "term" && relation !== "intersects") {
    throw badRequest(`strategy [term] only supports relation [intersects] found relation [${relation}]`);
  }
}

const geoShapeQueryPlanCache = new WeakMap<
  SynonymAnalysisContext,
  WeakMap<object, WeakMap<object, Map<string, GeoShapeQueryPlan>>>
>();

function geoShapeQueryPlan(
  body: unknown,
  field: string,
  fieldOptions: Record<string, unknown>,
  rawValue: unknown,
  relation: GeoShapeRelation,
  mappings: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
  invertedIndex?: SearchIndexState["invertedIndex"],
): GeoShapeQueryPlan {
  const build = (): GeoShapeQueryPlan => {
    let shape: GeoShapeGeometry;
    if (fieldOptions.indexed_shape !== undefined) {
      const reference = asObject(fieldOptions.indexed_shape);
      if (!reference || typeof reference.id !== "string" || reference.id.length === 0) {
        throw badRequest("geo_shape [indexed_shape] requires a document [id]");
      }
      if (reference.index !== undefined && typeof reference.index !== "string") throw badRequest("geo_shape [indexed_shape] [index] must be a string");
      if (reference.path !== undefined && typeof reference.path !== "string") throw badRequest("geo_shape [indexed_shape] [path] must be a string");
      if (reference.routing !== undefined && typeof reference.routing !== "string") throw badRequest("geo_shape [indexed_shape] [routing] must be a string");
      if (!context.resolveGeoShape) throw badRequest("geo_shape [indexed_shape] requires a searchable index context");
      shape = context.resolveGeoShape({
        index: (reference.index as string | undefined) ?? "shapes",
        id: reference.id,
        path: (reference.path as string | undefined) ?? "shape",
        ...(reference.routing ? { routing: reference.routing } : {}),
      });
    } else {
      const value = fieldOptions.shape ?? ("type" in fieldOptions && "coordinates" in fieldOptions ? fieldOptions : rawValue);
      try {
        shape = parseGeoShape(value, { ignoreZ: fieldOptions.ignore_z_value !== false });
      } catch (error) {
        throw badRequest(error instanceof Error ? error.message : String(error));
      }
    }
    if (relation === "within" && geometryHasLineForWithin(shape)) {
      throw new ApiError(400, "query_shard_exception", `Exception creating query on Field [${field}] found an unsupported shape Line`);
    }
    const fieldIndex = context.geoShapeIndexEnabled === false ? undefined : invertedIndex?.geoShapeFields.get(field);
    return {
      shape,
      ...(fieldIndex ? { candidateIds: geoShapeFieldCandidates(fieldIndex, shape) } : {}),
    };
  };
  const bodyObject = asObject(body);
  if (!bodyObject || !invertedIndex) return build();
  const byBody = geoShapeQueryPlanCache.get(context) ?? new WeakMap<object, WeakMap<object, Map<string, GeoShapeQueryPlan>>>();
  geoShapeQueryPlanCache.set(context, byBody);
  const byIndex = byBody.get(bodyObject) ?? new WeakMap<object, Map<string, GeoShapeQueryPlan>>();
  byBody.set(bodyObject, byIndex);
  const plans = byIndex.get(invertedIndex) ?? new Map<string, GeoShapeQueryPlan>();
  byIndex.set(invertedIndex, plans);
  const cached = plans.get(field);
  if (cached) return cached;
  const plan = build();
  plans.set(field, plan);
  return plan;
}

function geoShapeClause(
  body: unknown,
  document: StoredDocument,
  mappings: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
  invertedIndex?: SearchIndexState["invertedIndex"],
): MatchResult {
  const options = asObject(body) ?? {};
  const optionNames = ["relation", "ignore_unmapped", "ignore_z_value", "boost", "_name", "strategy"];
  const fields = geoFieldEntries(options, optionNames);
  if (fields.length === 0) throw badRequest("geo_shape query requires a geo_shape or geo_point field");
  const ignoreUnmapped = options.ignore_unmapped === true;
  for (const [field, rawValue] of fields) {
    const mapping = requireGeoShapeMapping(mappings, field, ignoreUnmapped);
    if (!mapping && mappings) continue;
    const fieldOptions = asObject(rawValue) ?? {};
    const relationValue = String(fieldOptions.relation ?? options.relation ?? "intersects").toLowerCase();
    if (!["intersects", "contains", "within", "disjoint"].includes(relationValue)) {
      throw badRequest(`unsupported geo_shape relation [${relationValue}]`);
    }
    const relation = relationValue as GeoShapeRelation;
    validateGeoShapeStrategy(fieldOptions.strategy, relation);
    const plan = geoShapeQueryPlan(body, field, fieldOptions, rawValue, relation, mappings, context, invertedIndex);
    const indexedEntry = context.geoShapeIndexEnabled === false ? undefined : indexedGeoShape(invertedIndex?.geoShapeFields, field, document.id);
    let indexedShape = indexedEntry?.source === document.source ? indexedEntry.shape : undefined;
    if (!indexedShape) {
      try {
        indexedShape = documentGeoShape(document, field, mapping);
      } catch (error) {
        if (mapping?.ignore_malformed === true) continue;
        throw badRequest(`field [${field}] contains an invalid geo_shape: ${error instanceof Error ? error.message : String(error)}`);
      }
    }
    if (!indexedShape) continue;
    const couldIntersect = plan.candidateIds?.has(document.id);
    if (plan.candidateIds && relation === "disjoint" && !couldIntersect) {
      return { matched: true, score: Number(fieldOptions.boost ?? options.boost ?? 1) };
    }
    if (plan.candidateIds && relation !== "disjoint" && !couldIntersect) continue;
    if (matchesGeoShapeRelation(indexedShape, plan.shape, relation)) {
      return { matched: true, score: Number(fieldOptions.boost ?? options.boost ?? 1) };
    }
  }
  return { matched: false, score: 0 };
}

function validateGeoShapeQuery(body: unknown, context: SynonymAnalysisContext): void {
  const options = asObject(body) ?? {};
  const optionNames = ["relation", "ignore_unmapped", "ignore_z_value", "boost", "_name", "strategy"];
  const fields = geoFieldEntries(options, optionNames);
  if (fields.length === 0) throw badRequest("geo_shape query requires a geo_shape or geo_point field");
  const ignoreUnmapped = options.ignore_unmapped === true;
  for (const [field, rawValue] of fields) {
    const mapping = requireGeoShapeMapping(context.mappings, field, ignoreUnmapped);
    if (!mapping && context.mappings) continue;
    const fieldOptions = asObject(rawValue) ?? {};
    const relationValue = String(fieldOptions.relation ?? options.relation ?? "intersects").toLowerCase();
    if (!["intersects", "contains", "within", "disjoint"].includes(relationValue)) {
      throw badRequest(`unsupported geo_shape relation [${relationValue}]`);
    }
    const relation = relationValue as GeoShapeRelation;
    validateGeoShapeStrategy(fieldOptions.strategy, relation);
    geoShapeQueryPlan(body, field, fieldOptions, rawValue, relation, context.mappings, context);
  }
}

function geoFieldEntries(options: Record<string, unknown>, optionNames: string[]): Array<[string, unknown]> {
  return Object.entries(options).filter(([field]) => !optionNames.includes(field));
}

function geoDistanceClause(body: unknown, document: StoredDocument, mappings?: Record<string, unknown>): MatchResult {
  const options = asObject(body) ?? {};
  let radius: number;
  try { radius = parseDistanceMeters(options.distance); }
  catch (error) { throw badRequest(error instanceof Error ? error.message : String(error)); }
  const distanceType = String(options.distance_type ?? "arc").toLowerCase();
  if (distanceType !== "arc" && distanceType !== "plane") throw badRequest(`unsupported geo distance type [${distanceType}]`);
  const fields = geoFieldEntries(options, ["distance", "distance_type", "validation_method", "ignore_unmapped", "boost", "_name"]);
  if (fields.length === 0) throw badRequest("geo_distance query requires a geo_point or geo_shape field and origin");
  const ignoreUnmapped = options.ignore_unmapped === true;
  const origins = fields.flatMap(([, value]) => parseQueryGeoPoints(value, options.validation_method));
  if (origins.length === 0) return { matched: false, score: 0 };
  let originCircles: GeoShapeGeometry[] | undefined;
  for (const [field] of fields) {
    const mapping = requireGeoShapeMapping(mappings, field, ignoreUnmapped);
    if (!mapping && mappings) continue;
    if (mapping?.type === "geo_shape") {
      let shape: GeoShapeGeometry | undefined;
      try { shape = documentGeoShape(document, field, mapping); } catch { /* Malformed source values are not indexed shapes. */ }
      originCircles ??= geoDistanceCircles(options, origins, radius);
      if (shape && originCircles.some((circle) => matchesGeoShapeRelation(shape!, circle, "intersects"))) {
        return { matched: true, score: Number(options.boost ?? 1) };
      }
      continue;
    }
    const points = documentGeoPoints(document, field, mapping);
    if (points.some((point) => origins.some((origin) => geoDistanceMeters(point, origin, distanceType) <= radius))) {
      return { matched: true, score: Number(options.boost ?? 1) };
    }
  }
  return { matched: false, score: 0 };
}

const geoDistanceCircleCache = new WeakMap<object, { key: string; circles: GeoShapeGeometry[] }>();

function geoDistanceCircles(options: Record<string, unknown>, origins: GeoPoint[], radius: number): GeoShapeGeometry[] {
  const key = JSON.stringify([radius, origins]);
  const cached = geoDistanceCircleCache.get(options);
  if (cached?.key === key) return cached.circles;
  const circles = origins.map((origin) => geoDistanceCircle(origin, radius));
  geoDistanceCircleCache.set(options, { key, circles });
  return circles;
}

function geoDistanceCircle(origin: GeoPoint, radiusMeters: number): GeoShapeGeometry {
  if (radiusMeters === 0) return { type: "Point", coordinates: origin };
  const earthRadiusMeters = 6_371_008.8;
  const angularDistance = radiusMeters / earthRadiusMeters;
  const latitude = origin.lat * Math.PI / 180;
  const longitude = origin.lon * Math.PI / 180;
  const ring = Array.from({ length: 129 }, (_, index) => {
    const bearing = 2 * Math.PI * index / 128;
    const destinationLatitude = Math.asin(
      Math.sin(latitude) * Math.cos(angularDistance)
      + Math.cos(latitude) * Math.sin(angularDistance) * Math.cos(bearing),
    );
    const destinationLongitude = longitude + Math.atan2(
      Math.sin(bearing) * Math.sin(angularDistance) * Math.cos(latitude),
      Math.cos(angularDistance) - Math.sin(latitude) * Math.sin(destinationLatitude),
    );
    return { lon: destinationLongitude * 180 / Math.PI, lat: destinationLatitude * 180 / Math.PI };
  });
  ring[128] = { ...ring[0]! };
  const minimumLongitude = Math.min(...ring.map((point) => point.lon));
  const maximumLongitude = Math.max(...ring.map((point) => point.lon));
  if (minimumLongitude >= -180 && maximumLongitude <= 180) {
    return { type: "Polygon", coordinates: [ring] };
  }
  const dateline = maximumLongitude > 180 ? 180 : -180;
  const clipRing = (keepWest: boolean): GeoPoint[] => {
    const inside = (point: GeoPoint): boolean => keepWest
      ? point.lon <= dateline
      : point.lon >= dateline;
    const intersection = (start: GeoPoint, end: GeoPoint): GeoPoint => {
      const ratio = (dateline - start.lon) / (end.lon - start.lon);
      return { lon: dateline, lat: start.lat + (end.lat - start.lat) * ratio };
    };
    const clipped: GeoPoint[] = [];
    let previous = ring.at(-1)!;
    for (const current of ring) {
      const previousInside = inside(previous);
      const currentInside = inside(current);
      if (currentInside) {
        if (!previousInside) clipped.push(intersection(previous, current));
        clipped.push(current);
      } else if (previousInside) {
        clipped.push(intersection(previous, current));
      }
      previous = current;
    }
    const openRing = clipped.filter((point, index) => index === 0
      || Math.abs(point.lon - clipped[index - 1]!.lon) > 1e-10
      || Math.abs(point.lat - clipped[index - 1]!.lat) > 1e-10);
    if (openRing.length > 0
      && (Math.abs(openRing[0]!.lon - openRing.at(-1)!.lon) > 1e-10
        || Math.abs(openRing[0]!.lat - openRing.at(-1)!.lat) > 1e-10)) openRing.push({ ...openRing[0]! });
    return openRing;
  };
  const pieces = [
    { coordinates: clipRing(true), shift: dateline === -180 ? 360 : 0 },
    { coordinates: clipRing(false), shift: dateline === 180 ? -360 : 0 },
  ]
    .filter(({ coordinates }) => coordinates.length >= 4)
    .map(({ coordinates, shift }) => {
      return {
        type: "Polygon" as const,
        coordinates: [coordinates.map((point) => ({ ...point, lon: point.lon + shift }))],
      };
    });
  return { type: "GeometryCollection", geometries: pieces };
}

interface GeoBoundingBox {
  top: number;
  bottom: number;
  left: number;
  right: number;
}

function geoBoundingBox(value: unknown, validationMethod: unknown): GeoBoundingBox {
  const options = asObject(value) ?? {};
  if (typeof options.wkt === "string") {
    const match = /^BBOX\s*\(\s*(-?\d+(?:\.\d+)?)\s*,\s*(-?\d+(?:\.\d+)?)\s*,\s*(-?\d+(?:\.\d+)?)\s*,\s*(-?\d+(?:\.\d+)?)\s*\)$/i.exec(options.wkt);
    if (!match) throw badRequest("geo_bounding_box wkt must use BBOX(left, right, top, bottom)");
    return { left: Number(match[1]), right: Number(match[2]), top: Number(match[3]), bottom: Number(match[4]) };
  }
  if (["top", "bottom", "left", "right"].every((key) => Number.isFinite(Number(options[key])))) {
    return { top: Number(options.top), bottom: Number(options.bottom), left: Number(options.left), right: Number(options.right) };
  }
  const topLeft = options.top_left;
  const bottomRight = options.bottom_right;
  const topRight = options.top_right;
  const bottomLeft = options.bottom_left;
  if (topLeft !== undefined && bottomRight !== undefined) {
    const [top, bottom] = [parseQueryGeoPoints(topLeft, validationMethod)[0], parseQueryGeoPoints(bottomRight, validationMethod)[0]];
    if (!top || !bottom) throw badRequest("geo_bounding_box requires valid top_left and bottom_right points");
    return { top: top.lat, bottom: bottom.lat, left: top.lon, right: bottom.lon };
  }
  if (topRight !== undefined && bottomLeft !== undefined) {
    const [top, bottom] = [parseQueryGeoPoints(topRight, validationMethod)[0], parseQueryGeoPoints(bottomLeft, validationMethod)[0]];
    if (!top || !bottom) throw badRequest("geo_bounding_box requires valid top_right and bottom_left points");
    return { top: top.lat, bottom: bottom.lat, left: bottom.lon, right: top.lon };
  }
  throw badRequest("geo_bounding_box requires two opposite corners or top, bottom, left, and right");
}

function compositeGeoTileBounds(value: unknown, aggregationName: string, sourceName: string): GeoBoundingBox {
  let bounds: GeoBoundingBox;
  try {
    bounds = geoBoundingBox(value, "strict");
  } catch (error) {
    throw badRequest(`[composite] aggregation [${aggregationName}] geotile source [${sourceName}] has invalid [bounds]: ${error instanceof Error ? error.message : String(error)}`);
  }
  if (![bounds.top, bounds.bottom, bounds.left, bounds.right].every(Number.isFinite)
    || bounds.top < bounds.bottom
    || bounds.top > 90
    || bounds.bottom < -90
    || bounds.left < -180
    || bounds.left > 180
    || bounds.right < -180
    || bounds.right > 180) {
    throw badRequest(`[composite] aggregation [${aggregationName}] geotile source [${sourceName}] has invalid [bounds]`);
  }
  return bounds;
}

function compositeGeoTileId(value: unknown, aggregationName: string, sourceName: string): bigint {
  if (typeof value !== "string") {
    throw badRequest(`[composite] aggregation [${aggregationName}] geotile source [${sourceName}] keys must use zoom/x/y strings`);
  }
  const gridId = convertEsqlSpatialGridValue(value, "geotile");
  if (typeof gridId !== "bigint") {
    throw badRequest(`[composite] aggregation [${aggregationName}] geotile source [${sourceName}] has an invalid key [${value}]`);
  }
  return gridId;
}

function compositeGeoTileIntersectsBounds(key: string, bounds: GeoBoundingBox): boolean {
  const gridId = convertEsqlSpatialGridValue(key, "geotile");
  if (typeof gridId !== "bigint") return false;
  const bits = gridId < 0n ? gridId + (1n << 64n) : gridId;
  const precision = Number((bits >> 58n) & 63n);
  const coordinateMask = (1n << 29n) - 1n;
  const x = Number((bits >> 29n) & coordinateMask);
  const y = Number(bits & coordinateMask);
  const tiles = 2 ** precision;
  const west = x / tiles * 360 - 180;
  const east = (x + 1) / tiles * 360 - 180;
  const latitude = (tileY: number): number => Math.atan(Math.sinh(Math.PI * (1 - 2 * tileY / tiles))) * 180 / Math.PI;
  const north = latitude(y);
  const south = latitude(y + 1);
  if (north <= bounds.bottom || south >= bounds.top) return false;
  return bounds.left <= bounds.right
    ? east > bounds.left && west < bounds.right
    : east > bounds.left || west < bounds.right;
}

function geoBoundingBoxShapes(box: GeoBoundingBox): GeoShapeGeometry[] {
  const createShape = (left: number, right: number): GeoShapeGeometry => {
    const topLeft = { lon: left, lat: box.top };
    const topRight = { lon: right, lat: box.top };
    const bottomRight = { lon: right, lat: box.bottom };
    const bottomLeft = { lon: left, lat: box.bottom };
    if (left === right && box.top === box.bottom) return { type: "Point", coordinates: topLeft };
    if (left === right || box.top === box.bottom) {
      return { type: "LineString", coordinates: [topLeft, bottomRight] };
    }
    return { type: "Polygon", coordinates: [[topLeft, topRight, bottomRight, bottomLeft, topLeft]] };
  };
  return box.left <= box.right
    ? [createShape(box.left, box.right)]
    : [createShape(box.left, 180), createShape(-180, box.right)];
}

function pointWithinBox(point: GeoPoint, box: GeoBoundingBox): boolean {
  if (point.lat > box.top || point.lat < box.bottom) return false;
  return box.left <= box.right
    ? point.lon >= box.left && point.lon <= box.right
    : point.lon >= box.left || point.lon <= box.right;
}

function geoBoundingBoxClause(body: unknown, document: StoredDocument, mappings?: Record<string, unknown>): MatchResult {
  const options = asObject(body) ?? {};
  const fields = geoFieldEntries(options, ["type", "validation_method", "ignore_unmapped", "boost", "_name"]);
  if (fields.length === 0) throw badRequest("geo_bounding_box query requires a geo_point field");
  const ignoreUnmapped = options.ignore_unmapped === true;
  for (const [field, rawBox] of fields) {
    const mapping = requireGeoShapeMapping(mappings, field, ignoreUnmapped);
    if (!mapping && mappings) continue;
    const box = geoBoundingBox(rawBox, options.validation_method);
    if (mapping?.type === "geo_shape") {
      let shape: GeoShapeGeometry | undefined;
      try { shape = documentGeoShape(document, field, mapping); } catch { /* Malformed source values are not indexed shapes. */ }
      if (shape && geoBoundingBoxShapes(box).some((queryShape) => matchesGeoShapeRelation(shape!, queryShape, "intersects"))) {
        return { matched: true, score: Number(options.boost ?? 1) };
      }
    } else if (documentGeoPoints(document, field, mapping).some((point) => pointWithinBox(point, box))) {
      return { matched: true, score: Number(options.boost ?? 1) };
    }
  }
  return { matched: false, score: 0 };
}

function geoPolygonClause(body: unknown, document: StoredDocument, mappings?: Record<string, unknown>): MatchResult {
  const options = asObject(body) ?? {};
  const fields = geoFieldEntries(options, ["validation_method", "ignore_unmapped", "boost", "_name"]);
  if (fields.length === 0) throw badRequest("geo_polygon query requires a geo_point field and polygon points");
  const ignoreUnmapped = options.ignore_unmapped === true;
  for (const [field, rawPolygon] of fields) {
    const mapping = requireGeoPointMapping(mappings, field, ignoreUnmapped);
    if (!mapping && mappings) continue;
    const polygonOptions = asObject(rawPolygon) ?? {};
    const polygon = parseQueryGeoPoints(polygonOptions.points, options.validation_method);
    if (polygon.length < 3) throw badRequest("geo_polygon requires at least three points");
    if (documentGeoPoints(document, field, mapping).some((point) => pointInPolygon(point, polygon))) {
      return { matched: true, score: Number(options.boost ?? 1) };
    }
  }
  return { matched: false, score: 0 };
}

function nestedSource(path: string, value: Record<string, unknown>): DocumentSource {
  const source: DocumentSource = {};
  setSafePathValue(source, path, value, { cloneValue: structuredClone });
  return source;
}

interface NestedFieldScope {
  path: string;
  parent: string;
  includeInParent: boolean;
  includeInRoot: boolean;
}

export type QueryMatchContext = SynonymAnalysisContext & { nestedQueryPath?: string };
const nestedFieldScopes = new WeakMap<Record<string, unknown>, NestedFieldScope[]>();
const queryContainers = new Set([
  "bool", "nested", "constant_score", "dis_max", "boosting", "script_score", "function_score",
  "has_child", "has_parent", "__query_rules", "combined_fields",
]);

function nestedScopes(mappings: Record<string, unknown>): NestedFieldScope[] {
  const cached = nestedFieldScopes.get(mappings);
  if (cached) return cached;
  const result: NestedFieldScope[] = [];
  const visit = (mapping: Record<string, unknown>, prefix: string, parent: string): void => {
    for (const [name, raw] of Object.entries(asObject(mapping.properties) ?? {})) {
      const field = asObject(raw);
      if (!field) continue;
      const path = prefix ? prefix + "." + name : name;
      if (field.type === "nested") {
        result.push({ path, parent, includeInParent: field.include_in_parent === true, includeInRoot: field.include_in_root === true });
      }
      visit(field, path, field.type === "nested" ? path : parent);
    }
  };
  visit(mappings, "", "");
  nestedFieldScopes.set(mappings, result);
  return result;
}

function omitNestedPath(value: unknown, segments: string[], position = 0): unknown {
  if (Array.isArray(value)) {
    const mapped = value.map((entry) => omitNestedPath(entry, segments, position));
    return mapped.some((entry, index) => entry !== value[index]) ? mapped : value;
  }
  const object = asObject(value);
  const segment = segments[position];
  if (!object || segment === undefined || !Object.hasOwn(object, segment)) return value;
  if (position === segments.length - 1) {
    const copy = { ...object };
    delete copy[segment];
    return copy;
  }
  const child = omitNestedPath(object[segment], segments, position + 1);
  return child === object[segment] ? value : { ...object, [segment]: child };
}

function visibleNestedSource(source: DocumentSource, mappings: Record<string, unknown>, scope = ""): DocumentSource {
  let result = source;
  for (const field of nestedScopes(mappings)) {
    if (scope === field.path || scope.startsWith(field.path + ".")) continue;
    if (field.includeInParent && field.parent === scope || field.includeInRoot && scope === "") continue;
    result = omitNestedPath(result, field.path.split(".")) as DocumentSource;
  }
  if (result !== source) setOriginalSource(result, source);
  return result;
}

/** Whether a mapping has nested objects, which are documents of their own. */
export function hasNestedFields(mappings: Record<string, unknown>): boolean {
  return nestedScopes(mappings).length > 0;
}

/** Whether a field lies in a nested object that the root document does not include. */
function isNestedField(mappings: Record<string, unknown>, field: string): boolean {
  return nestedScopes(mappings).some((scope) => field.startsWith(`${scope.path}.`) && !scope.includeInRoot);
}

const documentSets = new WeakMap<StoredDocument[], Set<StoredDocument>>();

function documentSet(documents: StoredDocument[]): Set<StoredDocument> {
  let set = documentSets.get(documents);
  if (!set) documentSets.set(documents, set = new Set(documents));
  return set;
}

const nestedDocumentsByPath = new WeakMap<StoredDocument[], Map<string, StoredDocument[]>>();

function nestedDocuments(documents: StoredDocument[], path: string): StoredDocument[] {
  const byPath = nestedDocumentsByPath.get(documents) ?? new Map<string, StoredDocument[]>();
  const cached = byPath.get(path);
  if (cached) return cached;
  const nested = documents.flatMap((parent) => flatten(fieldValue(parent.source, path)).flatMap((value) => {
    const object = asObject(value);
    return object ? [{ ...parent, source: nestedSource(path, object) }] : [];
  }));
  byPath.set(path, nested);
  nestedDocumentsByPath.set(documents, byPath);
  return nested;
}

interface NestedCandidate {
  querySource: DocumentSource;
  source: DocumentSource;
  identity: NestedSearchHitIdentity;
}

function appendNestedIdentity(
  identity: NestedSearchHitIdentity | undefined,
  field: string,
  offset: number,
): NestedSearchHitIdentity {
  if (!identity) return { field, offset };
  return {
    ...identity,
    _nested: appendNestedIdentity(identity._nested, field, offset),
  };
}

function nestedCandidates(
  document: StoredDocument,
  path: string,
  mappings?: Record<string, unknown>,
): NestedCandidate[] {
  let candidates: Array<{ value: Record<string, unknown>; identity?: NestedSearchHitIdentity }> = [{ value: document.source }];
  const prefix: string[] = [];
  for (const segment of path.split(".")) {
    prefix.push(segment);
    const isNestedPath = fieldMapping(mappings, prefix.join("."))?.type === "nested";
    const next: typeof candidates = [];
    for (const candidate of candidates) {
      const raw = candidate.value[segment];
      const values = Array.isArray(raw)
        ? raw.map((value, offset) => ({ value, offset }))
        : [{ value: raw, offset: 0 }];
      for (const { value, offset } of values) {
        const object = asObject(value);
        if (!object) continue;
        next.push({
          value: object,
          ...(isNestedPath
            ? { identity: appendNestedIdentity(candidate.identity, segment, offset) }
            : candidate.identity ? { identity: candidate.identity } : {}),
        });
      }
    }
    candidates = next;
    if (candidates.length === 0) return [];
  }
  return candidates.map(({ value, identity }) => ({
    querySource: nestedSource(path, value),
    source: structuredClone(originalSource(value)),
    identity: identity ?? { field: path.split(".").at(-1)!, offset: 0 },
  }));
}

function nestedClause(
  body: unknown,
  document: StoredDocument,
  allDocuments: StoredDocument[],
  mappings?: Record<string, unknown>,
  context?: SynonymAnalysisContext,
): MatchResult {
  const options = asObject(body) ?? {};
  const path = String(options.path ?? "");
  if (!path || options.query === undefined) throw badRequest("nested query requires path and query");
  const mapping = fieldMapping(mappings, path);
  if (mappings && (!mapping || mapping.type !== "nested")) {
    if (options.ignore_unmapped === true) return { matched: false, score: 0 };
    throw badRequest(`nested query path [${path}] is not mapped as [nested]`);
  }
  const scoreMode = String(options.score_mode ?? "avg");
  if (!["none", "avg", "sum", "max", "min"].includes(scoreMode)) throw badRequest(`unsupported nested score_mode [${scoreMode}]`);
  const nested = nestedDocuments(allDocuments, path);
  const matchingCandidates: InnerHitCandidate[] = [];
  for (const nestedCandidate of nestedCandidates(document, path, mappings)) {
    const child: StoredDocument = { ...document, source: nestedCandidate.querySource };
    const result = matchClause(options.query, child, nested, undefined, mappings, { ...context, nestedQueryPath: path });
    if (!result.matched) continue;
    matchingCandidates.push({
      index: context?.indexName ?? "",
      shardId: Number(document.shardId ?? 0),
      document,
      querySource: nestedCandidate.querySource,
      source: nestedCandidate.source,
      score: result.score,
      nested: nestedCandidate.identity,
      ...(result.inner_hits ? { inner_hits: result.inner_hits } : {}),
    });
  }
  if (matchingCandidates.length === 0) return { matched: false, score: 0 };
  const matchingScores = matchingCandidates.map(({ score }) => score);
  let score = 1;
  if (scoreMode === "avg") score = matchingScores.reduce((sum, value) => sum + value, 0) / matchingScores.length;
  else if (scoreMode === "sum") score = matchingScores.reduce((sum, value) => sum + value, 0);
  else if (scoreMode === "max") score = Math.max(...matchingScores);
  else if (scoreMode === "min") score = Math.min(...matchingScores);
  else if (scoreMode === "none") score = 0;
  const innerHits = options.inner_hits === undefined
    ? undefined
    : renderInnerHits(path, options.inner_hits, matchingCandidates, options.query, mappings, context?.settings);
  return {
    matched: true,
    score: score * Number(options.boost ?? 1),
    ...(innerHits ? { inner_hits: { [innerHits.name]: innerHits.result } } : {}),
  };
}

interface MoreLikeThisInput {
  text?: string;
  source?: DocumentSource;
  sourceMappings?: Record<string, unknown>;
  sourceAnalysisContext?: SynonymAnalysisContext;
  id?: string;
  index?: string;
  routing?: string;
  fields?: unknown;
  perFieldAnalyzer?: Record<string, unknown>;
}

interface MoreLikeThisTerm {
  field: string;
  term: string;
  selectionScore: number;
  fieldBoost: number;
}

interface CompiledMoreLikeThis {
  terms: MoreLikeThisTerm[];
  inputDocuments: Set<string>;
  minimumShouldMatch: number;
  boost: number;
  boostTerms: number;
  bestTermScore: number;
  include: boolean;
}

const moreLikeThisCache = new WeakMap<StoredDocument[], WeakMap<object, CompiledMoreLikeThis>>();

function mappedMoreLikeThisFields(mappings: Record<string, unknown> | undefined): string[] {
  const fields: string[] = [];
  const visitField = (raw: unknown, path: string): void => {
    const mapping = asObject(raw);
    if (!mapping) return;
    if (["text", "keyword"].includes(String(mapping.type))) fields.push(path);
    for (const [name, child] of Object.entries(asObject(mapping.fields) ?? {})) visitField(child, `${path}.${name}`);
    for (const [name, child] of Object.entries(asObject(mapping.properties) ?? {})) visitField(child, `${path}.${name}`);
  };
  for (const [name, child] of Object.entries(asObject(mappings?.properties) ?? {})) visitField(child, name);
  for (const [name, child] of Object.entries(asObject(mappings?.runtime) ?? {})) visitField(child, name);
  return [...new Set(fields)];
}

function moreLikeThisFields(
  rawFields: unknown,
  options: Record<string, unknown>,
  documents: StoredDocument[],
  mappings: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
): Array<{ field: string; boost: number }> {
  let configuredFields = rawFields;
  if (configuredFields === undefined) {
    const defaultField = searchIndexSetting(context.settings ?? {}, "index.query.default_field");
    configuredFields = defaultField === undefined ? ["*"] : Array.isArray(defaultField) ? defaultField : [defaultField];
  }
  if (!Array.isArray(configuredFields) || configuredFields.length === 0
    || configuredFields.some((field) => typeof field !== "string")) {
    throw badRequest("more_like_this [fields] must be a non-empty array of strings");
  }
  const failOnUnsupportedField = options.fail_on_unsupported_field !== false;
  const entries = (configuredFields as string[]).map((field) => ({ field, boost: 1 }));
  const mappedFields = mappedMoreLikeThisFields(mappings);
  const availableFields = mappedFields.length > 0
    ? mappedFields
    : [...new Set(documents.flatMap((candidate) => sourceFieldNames(candidate.source)))];
  const result = new Map<string, number>();
  for (const entry of entries) {
    const wildcard = /[*?]/.test(entry.field);
    const matches = wildcard ? availableFields.filter((field) => globMatches(entry.field, field)) : [entry.field];
    if (matches.length === 0) {
      if (failOnUnsupportedField && !wildcard) throw badRequest(`more_like_this field [${entry.field}] is not mapped as [text] or [keyword]`);
      continue;
    }
    for (const field of matches) {
      const mapping = fieldMapping(mappings, field);
      const supported = mapping === undefined
        || (["text", "keyword"].includes(String(mapping.type)) && mapping.index !== false);
      if (!supported) {
        if (failOnUnsupportedField && !wildcard) {
          throw badRequest(`more_like_this field [${field}] must be indexed and mapped as [text] or [keyword]`);
        }
        continue;
      }
      result.set(field, (result.get(field) ?? 0) + entry.boost);
    }
  }
  if (result.size === 0 && failOnUnsupportedField && entries.some(({ field }) => !/[*?]/.test(field))) {
    throw badRequest("more_like_this requires at least one indexed [text] or [keyword] field");
  }
  return [...result].map(([field, boost]) => ({ field, boost }));
}

function moreLikeThisInputs(
  rawInputs: unknown,
  parameter: "like" | "unlike",
  allDocuments: StoredDocument[],
  context: SynonymAnalysisContext,
): MoreLikeThisInput[] {
  if (rawInputs === undefined) {
    if (parameter === "like") throw badRequest("more_like_this query requires [like]");
    return [];
  }
  const inputs = Array.isArray(rawInputs) ? rawInputs : [rawInputs];
  if (inputs.length === 0) {
    if (parameter === "like") throw badRequest("more_like_this [like] must not be empty");
    return [];
  }
  return inputs.map((rawInput) => {
    if (typeof rawInput === "string") return { text: rawInput };
    const input = asObject(rawInput);
    if (!input) throw badRequest(`more_like_this [${parameter}] entries must be strings or document objects`);
    const allowed = new Set(["_index", "_id", "doc", "fields", "per_field_analyzer", "routing", "version", "version_type"]);
    const unknown = Object.keys(input).find((name) => !allowed.has(name));
    if (unknown) throw badRequest(`more_like_this [${parameter}] document does not support [${unknown}]`);
    if (input._index !== undefined && typeof input._index !== "string") {
      throw badRequest(`more_like_this [${parameter}] document [_index] must be a string`);
    }
    if (input.routing !== undefined && typeof input.routing !== "string") {
      throw badRequest(`more_like_this [${parameter}] document [routing] must be a string`);
    }
    const fields = input.fields;
    if (input.version !== undefined && (!Number.isSafeInteger(input.version) || typeof input.version !== "number")) {
      throw badRequest(`more_like_this [${parameter}] document [version] must be an integer`);
    }
    if (input.version_type !== undefined
      && (typeof input.version_type !== "string" || !["internal", "external", "external_gte", "force"].includes(input.version_type))) {
      throw badRequest(`more_like_this [${parameter}] document [version_type] must be [internal], [external], [external_gte], or [force]`);
    }
    const perFieldAnalyzer = asObject(input.per_field_analyzer);
    if (input.per_field_analyzer !== undefined && !perFieldAnalyzer) {
      throw badRequest(`more_like_this [${parameter}] [per_field_analyzer] must be an object`);
    }
    if (perFieldAnalyzer && Object.values(perFieldAnalyzer).some((value) => typeof value !== "string")) {
      throw badRequest(`more_like_this [${parameter}] [per_field_analyzer] values must be strings`);
    }
    if (input.doc !== undefined) {
      if (input._id !== undefined) throw badRequest(`more_like_this [${parameter}] document must include either [doc] or [_id]`);
      const source = asObject(input.doc);
      if (!source) throw badRequest(`more_like_this [${parameter}] [doc] must be an object`);
      return {
        source,
        ...(fields === undefined ? {} : { fields }),
        ...(perFieldAnalyzer ? { perFieldAnalyzer } : {}),
      };
    }
    if (input._id !== undefined) {
      if (typeof input._id !== "string" || input._id.length === 0) {
        throw badRequest(`more_like_this [${parameter}] document [_id] must be a non-empty string`);
      }
      const indexName = typeof input._index === "string" ? input._index : context.indexName;
      const documents = indexName === undefined
        ? allDocuments
        : context.documentsByIndex?.get(indexName) ?? (indexName === context.indexName ? allDocuments : undefined);
      const document = documents?.find((candidate) => candidate.id === input._id
        && (candidate.routing ?? candidate.id) === (typeof input.routing === "string" ? input.routing : input._id)
        && (typeof input.version !== "number" || input.version < 0 || candidate.version === input.version));
      const sourceContext = indexName === undefined ? undefined : context.indexAnalysisContextsByName?.get(indexName);
      return {
        ...(document ? { source: document.source } : {}),
        ...(sourceContext && indexName !== undefined
          ? { sourceMappings: sourceContext.mappings, sourceAnalysisContext: { ...context, ...sourceContext, indexName } }
          : {}),
        id: input._id,
        ...(indexName === undefined ? {} : { index: indexName }),
        ...(typeof input.routing === "string" ? { routing: input.routing } : {}),
        ...(fields === undefined ? {} : { fields }),
        ...(perFieldAnalyzer ? { perFieldAnalyzer } : {}),
      };
    }
    throw badRequest(`more_like_this [${parameter}] document must include [doc] or [_id]`);
  });
}

function moreLikeThisTextValues(input: MoreLikeThisInput, field: string, mappings: Record<string, unknown> | undefined): string[] {
  if (input.text !== undefined) return [input.text];
  if (!input.source) return [];
  const sourceMappings = input.sourceMappings ?? mappings;
  return flatten(fieldValue(input.source, sourceFieldPath(sourceMappings, field)))
    .filter((value) => value !== null && value !== undefined)
    .map((value) => String(value));
}

function moreLikeThisTokens(
  text: string,
  field: string,
  input: MoreLikeThisInput,
  options: Record<string, unknown>,
  mappings: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
): string[] {
  const sourceMappings = input.sourceMappings ?? mappings;
  const sourceContext = input.sourceAnalysisContext ?? context;
  const mapping = fieldMapping(sourceMappings, field);
  const mappedAnalyzer = input.source ? mapping?.analyzer : mapping?.search_analyzer ?? mapping?.analyzer;
  const analyzer = input.perFieldAnalyzer?.[field]
    ?? (input.text !== undefined ? options.analyzer : undefined)
    ?? mappedAnalyzer
    ?? options.analyzer
    ?? (mapping?.type === "keyword" ? "keyword" : "standard");
  if (analyzer !== undefined && typeof analyzer !== "string") throw badRequest("more_like_this [analyzer] must be a string");
  const tokenOptions = analyzer === undefined ? {} : { analyzer };
  const analysisContext = resolvedAnalysisContext(sourceContext, sourceMappings);
  const normalized = analyzer === "keyword" ? searchTerm(text, mapping, analysisContext.settings) : text;
  return queryTokenVariants(normalized, field, tokenOptions, analysisContext)[0] ?? [];
}

function addMoreLikeThisTerms(
  inputs: MoreLikeThisInput[],
  fieldOptions: unknown,
  options: Record<string, unknown>,
  mappings: Record<string, unknown> | undefined,
  documents: StoredDocument[],
  context: SynonymAnalysisContext,
  counts: Map<string, Map<string, number>>,
): void {
  for (const input of inputs) {
    const inputFields = Array.isArray(input.fields) && input.fields.length === 0 ? undefined : input.fields;
    const fields = moreLikeThisFields(inputFields ?? fieldOptions, options, documents, mappings, context);
    for (const { field } of fields) {
      const terms = counts.get(field) ?? new Map<string, number>();
      for (const text of moreLikeThisTextValues(input, field, mappings)) {
        for (const term of moreLikeThisTokens(text, field, input, options, mappings, context)) {
          terms.set(term, (terms.get(term) ?? 0) + 1);
        }
      }
      counts.set(field, terms);
    }
  }
}

function moreLikeThisDocumentFrequency(
  field: string,
  term: string,
  documents: StoredDocument[],
  invertedIndex: SearchIndexState["invertedIndex"] | undefined,
  context: SynonymAnalysisContext,
): number {
  const indexedFrequency = documentFrequency(invertedIndex, field, term);
  if (indexedFrequency !== undefined) return indexedFrequency;
  return documents.reduce((count, candidate) => count + Number(
    analyzedDocumentTokens(candidate.source, field, resolvedAnalysisContext(context)).includes(term),
  ), 0);
}

function moreLikeThisFieldDocumentCount(
  field: string,
  documents: StoredDocument[],
  invertedIndex: SearchIndexState["invertedIndex"] | undefined,
  context: SynonymAnalysisContext,
): number {
  const indexedDocuments = invertedIndex?.fields.get(field)?.documents;
  if (indexedDocuments) return indexedDocuments.size;
  return documents.reduce((count, candidate) => count + Number(
    analyzedDocumentTokens(candidate.source, field, resolvedAnalysisContext(context)).length > 0,
  ), 0);
}

function compileMoreLikeThis(
  body: unknown,
  allDocuments: StoredDocument[],
  invertedIndex: SearchIndexState["invertedIndex"] | undefined,
  mappings: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
): CompiledMoreLikeThis {
  const options = asObject(body) ?? {};
  let queryCache = moreLikeThisCache.get(allDocuments);
  if (!queryCache) {
    queryCache = new WeakMap<object, CompiledMoreLikeThis>();
    moreLikeThisCache.set(allDocuments, queryCache);
  }
  const cached = queryCache.get(options);
  if (cached) return cached;
  const allowed = new Set([
    "fields", "like", "unlike", "max_query_terms", "min_term_freq", "min_doc_freq", "max_doc_freq",
    "min_word_length", "max_word_length", "stop_words", "analyzer", "minimum_should_match",
    "fail_on_unsupported_field", "boost_terms", "include", "boost", "_name",
  ]);
  const unknown = Object.keys(options).find((name) => !allowed.has(name));
  if (unknown) throw badRequest(`more_like_this query does not support [${unknown}]`);
  const nonNegativeInteger = (name: string, fallback: number): number => {
    const value = Number(options[name] ?? fallback);
    if (!Number.isSafeInteger(value) || value < 0) throw badRequest(`more_like_this [${name}] must be a non-negative integer`);
    return value;
  };
  const maxQueryTerms = Number(options.max_query_terms ?? 25);
  if (!Number.isSafeInteger(maxQueryTerms) || maxQueryTerms < 1 || maxQueryTerms > 10_000) {
    throw badRequest("more_like_this [max_query_terms] must be an integer between [1] and [10000]");
  }
  const minTermFreq = nonNegativeInteger("min_term_freq", 2);
  const minDocFreq = nonNegativeInteger("min_doc_freq", 5);
  const maxDocFreq = nonNegativeInteger("max_doc_freq", 2_147_483_647);
  const minWordLength = nonNegativeInteger("min_word_length", 0);
  const maxWordLength = nonNegativeInteger("max_word_length", 0);
  const boost = Number(options.boost ?? 1);
  const boostTerms = Number(options.boost_terms ?? 0);
  if (!Number.isFinite(boost) || boost < 0) throw badRequest("more_like_this [boost] must be a non-negative number");
  if (!Number.isFinite(boostTerms) || boostTerms < 0) throw badRequest("more_like_this [boost_terms] must be a non-negative number");
  if (options.analyzer !== undefined && typeof options.analyzer !== "string") throw badRequest("more_like_this [analyzer] must be a string");
  if (options.include !== undefined && typeof options.include !== "boolean") throw badRequest("more_like_this [include] must be a boolean");
  if (options.fail_on_unsupported_field !== undefined && typeof options.fail_on_unsupported_field !== "boolean") {
    throw badRequest("more_like_this [fail_on_unsupported_field] must be a boolean");
  }
  if (options.stop_words !== undefined && (!Array.isArray(options.stop_words) || options.stop_words.some((word) => typeof word !== "string"))) {
    throw badRequest("more_like_this [stop_words] must be an array of strings");
  }
  const likeInputs = moreLikeThisInputs(options.like, "like", allDocuments, context);
  const unlikeInputs = moreLikeThisInputs(options.unlike, "unlike", allDocuments, context);
  const defaultFields = options.fields === undefined
    ? searchIndexSetting(context.settings ?? {}, "index.query.default_field")
    : undefined;
  const defaultFieldList = defaultFields === undefined ? ["*"] : Array.isArray(defaultFields) ? defaultFields.map(String) : [String(defaultFields)];
  const hasFreeTextWithoutFields = [...likeInputs, ...unlikeInputs].some((input) => input.text !== undefined && input.fields === undefined);
  if (hasFreeTextWithoutFields && defaultFieldList.length === 1 && defaultFieldList[0] === "*") {
    throw badRequest("more_like_this cannot infer a field for free text when [index.query.default_field] is [*]; set [fields] or configure a default field");
  }
  const inputDocuments = new Set(likeInputs.flatMap((input) => input.id === undefined ? [] : [input.id]));
  const excludedTerms = new Set<string>();
  const unlikeCounts = new Map<string, Map<string, number>>();
  addMoreLikeThisTerms(unlikeInputs, options.fields, options, mappings, allDocuments, context, unlikeCounts);
  for (const [field, terms] of unlikeCounts) for (const term of terms.keys()) excludedTerms.add(`${field}\u0000${term}`);

  const termCounts = new Map<string, Map<string, number>>();
  addMoreLikeThisTerms(likeInputs, options.fields, options, mappings, allDocuments, context, termCounts);
  const stopWords = new Set((options.stop_words as string[] | undefined) ?? []);
  const selectedTerms: MoreLikeThisTerm[] = [];
  for (const [field, terms] of termCounts) {
    const fieldBoost = moreLikeThisFields(options.fields, options, allDocuments, mappings, context).find((entry) => entry.field === field)?.boost ?? 1;
    const documentCount = Math.max(1, moreLikeThisFieldDocumentCount(field, allDocuments, invertedIndex, context));
    for (const [term, frequency] of terms) {
      if (frequency < minTermFreq || stopWords.has(term)
        || term.length < minWordLength || (maxWordLength > 0 && term.length > maxWordLength)
        || excludedTerms.has(`${field}\u0000${term}`)) continue;
      const docFreq = moreLikeThisDocumentFrequency(field, term, allDocuments, invertedIndex, context);
      if (docFreq === 0 || docFreq < minDocFreq || docFreq > maxDocFreq) continue;
      const inverseDocumentFrequency = Math.log(1 + (documentCount - docFreq + 0.5) / (docFreq + 0.5));
      selectedTerms.push({ field, term, selectionScore: frequency * inverseDocumentFrequency, fieldBoost });
    }
  }
  selectedTerms.sort((left, right) => right.selectionScore - left.selectionScore
    || left.field.localeCompare(right.field)
    || left.term.localeCompare(right.term));
  const terms = selectedTerms.slice(0, maxQueryTerms);
  const minimumShouldMatch = terms.length === 0
    ? 0
    : minimumShouldMatchFromMlt(terms.length, options.minimum_should_match);
  const compiled: CompiledMoreLikeThis = {
    terms,
    inputDocuments,
    minimumShouldMatch,
    boost,
    boostTerms,
    bestTermScore: terms[0]?.selectionScore ?? 1,
    include: options.include === true,
  };
  queryCache.set(options, compiled);
  return compiled;
}

function minimumShouldMatchFromMlt(count: number, configured: unknown): number {
  return minimumShouldMatch(count, configured ?? "30%", 1, 1);
}

function moreLikeThisClause(
  body: unknown,
  document: StoredDocument,
  allDocuments: StoredDocument[],
  invertedIndex: SearchIndexState["invertedIndex"] | undefined,
  mappings: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
): MatchResult {
  const compiled = compileMoreLikeThis(body, allDocuments, invertedIndex, mappings, context);
  if (!compiled.include && compiled.inputDocuments.has(document.id)) return { matched: false, score: 0 };
  if (compiled.terms.length === 0) return { matched: false, score: 0 };
  let matchingTerms = 0;
  let score = 0;
  for (const selected of compiled.terms) {
    const indexedTerms = invertedIndex?.fields.get(selected.field)?.documents.get(document.id)?.terms;
    const actualTerms = indexedTerms ? [...indexedTerms.keys()] : analyzedDocumentTokens(document.source, selected.field, resolvedAnalysisContext(context, mappings));
    if (!actualTerms.includes(selected.term)) continue;
    matchingTerms += 1;
    const scoreBoost = compiled.boostTerms === 0
      ? 1
      : compiled.boostTerms * selected.selectionScore / compiled.bestTermScore;
    score += termScore(selected.field, selected.term, document, allDocuments, invertedIndex) * selected.fieldBoost * scoreBoost;
  }
  if (matchingTerms < compiled.minimumShouldMatch) return { matched: false, score: 0 };
  return { matched: true, score: score * compiled.boost };
}

const functionScoreNames = ["weight", "script_score", "random_score", "field_value_factor", "gauss", "exp", "linear"] as const;
type FunctionScoreName = typeof functionScoreNames[number];

interface FunctionScoreEntry {
  name: FunctionScoreName;
  definition: unknown;
  filter: unknown;
  weight: number;
}

const functionScoreTopLevelNames = new Set([
  "query", "functions", "score_mode", "boost_mode", "max_boost", "min_score", "boost", "_name", ...functionScoreNames,
]);

function javaStringHash(value: string): number {
  let hash = 0;
  for (let index = 0; index < value.length; index += 1) hash = (Math.imul(hash, 31) + value.charCodeAt(index)) | 0;
  return hash;
}

function javaLongHash(value: number): number {
  const integer = BigInt(Math.trunc(value));
  return Number(BigInt.asIntN(32, integer ^ (integer >> 32n)));
}

function mixScoreHash(value: number): number {
  let hash = value | 0;
  hash ^= hash >>> 16;
  hash = Math.imul(hash, 0x85ebca6b);
  hash ^= hash >>> 13;
  hash = Math.imul(hash, 0xc2b2ae35);
  hash ^= hash >>> 16;
  return hash | 0;
}

function scoreTimeValue(value: unknown, defaultMilliseconds: number): number {
  if (typeof value === "number" && Number.isFinite(value)) return value * defaultMilliseconds;
  const text = String(value ?? "").trim();
  const match = /^(-?\d+(?:\.\d+)?)(nanos?|micros?|us|μs|ms|s|sec|seconds?|m|min|minutes?|h|hours?|d|days?|w|weeks?)?$/i.exec(text);
  if (!match) throw badRequest(`invalid time value [${text}]`);
  const amount = Number(match[1]);
  const unit = (match[2] ?? "").toLowerCase();
  const multiplier = unit.startsWith("nano") ? 0.000001
    : unit.startsWith("micro") || unit === "us" || unit === "μs" ? 0.001
      : unit === "ms" ? 1
        : unit === "s" || unit.startsWith("sec") ? 1_000
          : unit === "m" || unit.startsWith("min") ? 60_000
            : unit === "h" || unit.startsWith("hour") ? 3_600_000
              : unit === "w" || unit.startsWith("week") ? 604_800_000
                : unit === "d" || unit.startsWith("day") ? 86_400_000
                  : defaultMilliseconds;
  return amount * multiplier;
}

function scoreDateValue(value: unknown, now: number): number | undefined {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (typeof value !== "string" || value.length === 0) return undefined;
  const timestamp = /^-?\d+(?:\.\d+)?$/.test(value) ? Number(value) : parseDateMathOrigin(value, now);
  return Number.isFinite(timestamp) ? timestamp : undefined;
}

function functionScoreEntries(options: Record<string, unknown>): FunctionScoreEntry[] {
  if (options.functions !== undefined) {
    if (!Array.isArray(options.functions)) throw badRequest("function_score [functions] must be an array");
    const directFunction = functionScoreNames.find((name) => name !== "weight" && Object.hasOwn(options, name));
    if (directFunction || options.weight !== undefined) throw badRequest("function_score cannot combine [functions] with a top-level score function");
    return options.functions.map((rawFunction) => {
      const definition = asObject(rawFunction);
      if (!definition) throw badRequest("function_score function entries must be objects");
      if (definition.filter !== undefined && !asObject(definition.filter)) throw badRequest("function_score function [filter] must be a query object");
      const allowed = new Set(["filter", "weight", "_name", ...functionScoreNames]);
      const unsupported = Object.keys(definition).find((name) => !allowed.has(name));
      if (unsupported) throw badRequest(`function_score function entry does not support [${unsupported}]`);
      const names = functionScoreNames.filter((name) => name !== "weight" && Object.hasOwn(definition, name));
      if (names.length > 1) throw badRequest("function_score function entry must contain only one score function");
      if (names.length === 0 && definition.weight === undefined) throw badRequest("function_score function entry is missing a score function");
      const weight = Number(definition.weight ?? 1);
      if (!Number.isFinite(weight) || weight < 0) throw badRequest("function_score [weight] must be a non-negative number");
      return {
        name: names[0] ?? "weight",
        definition: names.length === 0 ? 1 : definition[names[0]!],
        filter: definition.filter ?? { match_all: {} },
        weight,
      };
    });
  }

  const names = functionScoreNames.filter((name) => name !== "weight" && Object.hasOwn(options, name));
  if (names.length > 1 || names.length > 0 && options.weight !== undefined) {
    throw badRequest("function_score must contain only one top-level score function");
  }
  if (names.length === 0 && options.weight === undefined) return [];
  const weight = Number(names.length === 0 ? options.weight : asObject(options[names[0]!])?.weight ?? 1);
  if (!Number.isFinite(weight) || weight < 0) throw badRequest("function_score [weight] must be a non-negative number");
  return [{
    name: names[0] ?? "weight",
    definition: names.length === 0 ? 1 : options[names[0]!],
    filter: { match_all: {} },
    weight,
  }];
}

function functionScoreValue(
  entry: FunctionScoreEntry,
  document: StoredDocument,
  allDocuments: StoredDocument[],
  mappings: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
  queryScore: number,
): number {
  if (entry.name === "weight") return Number(entry.definition);
  const options = asObject(entry.definition) ?? {};
  if (entry.name === "script_score") {
    const unsupported = Object.keys(options).find((name) => name !== "script");
    if (unsupported) throw badRequest(`function_score script_score does not support [${unsupported}]`);
    if (options.script === undefined) throw badRequest("function_score [script_score] requires a [script]");
    return nonNegativeScriptScore(runQueryScript(options.script, "score", document, context, queryScore));
  }
  if (entry.name === "field_value_factor") {
    const fieldOptions = asObject(entry.definition) ?? {};
    const unsupported = Object.keys(fieldOptions).find((name) => !["field", "factor", "modifier", "missing"].includes(name));
    if (unsupported) throw badRequest(`field_value_factor does not support [${unsupported}]`);
    if (typeof fieldOptions.field !== "string" || fieldOptions.field.length === 0) throw badRequest("field_value_factor requires a [field]");
    const field = fieldOptions.field;
    const mapping = fieldMapping(mappings, field);
    const numericTypes = new Set(["byte", "short", "integer", "long", "unsigned_long", "half_float", "float", "double", "scaled_float", "token_count"]);
    if (mapping && !numericTypes.has(String(mapping.type))) throw badRequest(`field_value_factor field [${field}] must be numeric`);
    if (!mapping && fieldOptions.missing === undefined) throw badRequest(`field_value_factor field [${field}] is not mapped and no [missing] value was provided`);
    const values = flatten(mappedSourceFieldValue(document.source, mappings, field, context.settings))
      .filter((value) => value !== undefined && value !== null)
      .map(Number)
      .filter(Number.isFinite)
      .sort((left, right) => left - right);
    const rawValue = values[0] ?? (fieldOptions.missing === undefined ? undefined : Number(fieldOptions.missing));
    if (rawValue === undefined || !Number.isFinite(rawValue)) throw badRequest(`field_value_factor field [${field}] has no value`);
    const value = rawValue * Number(fieldOptions.factor ?? 1);
    const modifiers: Record<string, (input: number) => number> = {
      none: (input) => input,
      log: (input) => Math.log10(input),
      log1p: (input) => Math.log10(input + 1),
      log2p: (input) => Math.log10(input + 2),
      ln: (input) => Math.log(input),
      ln1p: (input) => Math.log1p(input),
      ln2p: (input) => Math.log1p(input + 1),
      square: (input) => input ** 2,
      sqrt: (input) => Math.sqrt(input),
      reciprocal: (input) => 1 / input,
    };
    const modifier = String(fieldOptions.modifier ?? "none").toLowerCase();
    const applyModifier = modifiers[modifier];
    if (!applyModifier) throw badRequest(`field_value_factor modifier [${modifier}] is not supported`);
    const score = applyModifier(value);
    if (!Number.isFinite(score) || score < 0) throw badRequest(`field_value_factor produced an invalid score [${score}]`);
    return score;
  }
  if (entry.name === "random_score") {
    const randomOptions = asObject(entry.definition) ?? {};
    const unsupported = Object.keys(randomOptions).find((name) => !["seed", "field"].includes(name));
    if (unsupported) throw badRequest(`random_score does not support [${unsupported}]`);
    if (randomOptions.field !== undefined && (typeof randomOptions.field !== "string" || randomOptions.field.length === 0)) {
      throw badRequest("random_score [field] must be a non-empty string");
    }
    const hasSeed = randomOptions.seed !== undefined;
    if (hasSeed && !(typeof randomOptions.seed === "string" || typeof randomOptions.seed === "number" && Number.isSafeInteger(randomOptions.seed))) {
      throw badRequest("random_score [seed] must be an integer or string");
    }
    const seed = hasSeed
      ? typeof randomOptions.seed === "string" ? javaStringHash(randomOptions.seed) : Number(randomOptions.seed) | 0
      : javaLongHash(context.now ?? Date.now());
    const indexSalt = (javaStringHash(context.indexName ?? "") << 10) | Number(document.shardId ?? 0);
    let valueHash: number;
    if (!hasSeed) {
      const documentPosition = allDocuments.findIndex((candidate) => candidate.id === document.id);
      valueHash = documentPosition >= 0 ? documentPosition : javaStringHash(document.id);
    } else {
      const field = String(randomOptions.field ?? "_seq_no");
      if (field === "_seq_no") valueHash = document.seqNo;
      else {
        const mapping = fieldMapping(mappings, field);
        if (mappings && !mapping) throw badRequest(`random_score field [${field}] is not mapped`);
        const values = flatten(fieldValue(document.source, sourceFieldPath(mappings, field))).filter((value) => value !== undefined && value !== null);
        valueHash = values.length === 0 ? 0 : typeof values[0] === "number" ? Number(values[0]) | 0 : javaStringHash(String(values[0]));
      }
    }
    return (mixScoreHash(valueHash ^ mixScoreHash(seed ^ indexSalt)) >>> 8) / 0x01000000;
  }
  if (entry.name === "gauss" || entry.name === "exp" || entry.name === "linear") {
    const decayOptions = asObject(entry.definition) ?? {};
    const fields = Object.entries(decayOptions).filter(([name]) => name !== "multi_value_mode");
    if (fields.length !== 1) throw badRequest(`${entry.name} requires exactly one mapped field`);
    const [field, rawParameters] = fields[0]!;
    const parameters = asObject(rawParameters);
    if (!parameters) throw badRequest(`${entry.name} field [${field}] parameters must be an object`);
    const unsupported = Object.keys(parameters).find((name) => !["origin", "scale", "offset", "decay"].includes(name));
    if (unsupported) throw badRequest(`${entry.name} does not support parameter [${unsupported}]`);
    const mapping = fieldMapping(mappings, field);
    if (!mapping) throw badRequest(`${entry.name} field [${field}] is not mapped`);
    const mappingType = String(mapping.type);
    const dateField = mappingType === "date" || mappingType === "date_nanos";
    const geoField = mappingType === "geo_point";
    const numericTypes = new Set(["byte", "short", "integer", "long", "unsigned_long", "half_float", "float", "double", "scaled_float", "token_count"]);
    if (!dateField && !geoField && !numericTypes.has(mappingType)) throw badRequest(`${entry.name} field [${field}] must be numeric, a date, or a geo point`);
    let scale: number;
    try {
      scale = dateField ? scoreTimeValue(parameters.scale, 86_400_000)
        : geoField ? parseDistanceMeters(parameters.scale)
          : Number(parameters.scale);
    } catch (error) {
      throw badRequest(error instanceof Error ? error.message : `${entry.name} scale is invalid`);
    }
    if (!Number.isFinite(scale) || scale <= 0) throw badRequest(`${entry.name} scale must be greater than zero`);
    const decay = Number(parameters.decay ?? 0.5);
    if (!Number.isFinite(decay) || decay <= 0 || decay >= 1) throw badRequest(`${entry.name} decay must be in the range (0, 1)`);
    const now = context.now ?? Date.now();
    let origin: number | GeoPoint | undefined;
    try {
      origin = geoField
        ? parameters.origin === undefined ? { lat: 0, lon: 0 } : parseGeoPoints(parameters.origin)[0]
        : dateField ? parameters.origin === undefined ? now : scoreDateValue(parameters.origin, now)
          : parameters.origin === undefined ? undefined : Number(parameters.origin);
    } catch (error) {
      throw badRequest(error instanceof Error ? error.message : `${entry.name} origin is invalid`);
    }
    if (origin === undefined || origin === null || typeof origin === "number" && !Number.isFinite(origin)) {
      throw badRequest(`${entry.name} requires a valid [origin]`);
    }
    if (!geoField && typeof origin !== "number") throw badRequest(`${entry.name} requires a numeric or date [origin]`);
    let offset: number;
    try {
      offset = dateField ? scoreTimeValue(parameters.offset ?? "0d", 86_400_000)
        : geoField ? parseDistanceMeters(parameters.offset ?? "0m")
          : Number(parameters.offset ?? 0);
    } catch (error) {
      throw badRequest(error instanceof Error ? error.message : `${entry.name} offset is invalid`);
    }
    if (!Number.isFinite(offset) || offset < 0) throw badRequest(`${entry.name} offset must be non-negative`);
    const rawValue = mappedSourceFieldValue(document.source, mappings, field, context.settings);
    const distances = geoField
      ? parseGeoPoints(rawValue).flatMap((point) => origin && typeof origin === "object" ? [geoDistanceMeters(origin as GeoPoint, point)] : [])
      : flatten(rawValue).flatMap((value) => {
        const number = dateField ? scoreDateValue(value, now) : typeof value === "number" ? value : Number(value);
        return number !== undefined && Number.isFinite(number) ? [Math.abs(number - Number(origin))] : [];
      });
    if (distances.length === 0) return 0;
    const multiValueMode = String(decayOptions.multi_value_mode ?? "min");
    if (!["min", "max", "avg", "sum"].includes(multiValueMode)) throw badRequest(`unsupported multi_value_mode [${multiValueMode}]`);
    const adjusted = distances.map((distance) => Math.max(0, distance - offset));
    const distance = multiValueMode === "min" ? Math.min(...adjusted)
      : multiValueMode === "max" ? Math.max(...adjusted)
        : multiValueMode === "sum" ? adjusted.reduce((sum, value) => sum + value, 0)
          : adjusted.reduce((sum, value) => sum + value, 0) / adjusted.length;
    const score = entry.name === "gauss" ? Math.exp(Math.log(decay) * (distance / scale) ** 2)
      : entry.name === "exp" ? Math.exp(Math.log(decay) * distance / scale)
        : Math.max(0, 1 - distance * (1 - decay) / scale);
    if (!Number.isFinite(score) || score < 0) throw badRequest(`${entry.name} produced an invalid score [${score}]`);
    return score;
  }
  throw badRequest(`function_score function [${entry.name}] is not supported`);
}

function functionScoreClause(
  body: unknown,
  document: StoredDocument,
  allDocuments: StoredDocument[],
  invertedIndex: SearchIndexState["invertedIndex"] | undefined,
  mappings: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
): MatchResult {
  const options = asObject(body) ?? {};
  const unsupported = Object.keys(options).find((name) => !functionScoreTopLevelNames.has(name));
  if (unsupported) throw badRequest(`function_score does not support [${unsupported}]`);
  const scoreMode = String(options.score_mode ?? "multiply");
  const boostMode = String(options.boost_mode ?? "multiply");
  if (!["multiply", "sum", "avg", "first", "max", "min"].includes(scoreMode)) throw badRequest(`function_score score_mode [${scoreMode}] is not supported`);
  if (!["multiply", "replace", "sum", "avg", "max", "min"].includes(boostMode)) throw badRequest(`function_score boost_mode [${boostMode}] is not supported`);
  const maxBoost = Number(options.max_boost ?? Number.MAX_VALUE);
  if (!Number.isFinite(maxBoost) || maxBoost < 0) throw badRequest("function_score [max_boost] must be a non-negative number");
  const minScore = options.min_score === undefined ? undefined : Number(options.min_score);
  if (minScore !== undefined && !Number.isFinite(minScore)) throw badRequest("function_score [min_score] must be a finite number");
  const entries = functionScoreEntries(options);
  const query = options.query ?? { match_all: {} };
  if (!asObject(query)) throw badRequest("function_score [query] must be a query object");
  const queryResult = matchClause(query, document, allDocuments, invertedIndex, mappings, context);
  if (!queryResult.matched) return { matched: false, score: 0 };
  const matches: Array<{ score: number; weight: number }> = [];
  const matchedFields: Array<Record<string, unknown[]> | undefined> = [queryResult.fields];
  for (const entry of entries) {
    const filterResult = matchClause(entry.filter, document, allDocuments, invertedIndex, mappings, context);
    if (!filterResult.matched) continue;
    matchedFields.push(filterResult.fields);
    const score = functionScoreValue(entry, document, allDocuments, mappings, context, queryResult.score) * entry.weight;
    if (!Number.isFinite(score) || score < 0) throw badRequest(`function_score function [${entry.name}] returned an invalid score [${score}]`);
    matches.push({ score, weight: entry.weight });
  }
  let functionScore = 1;
  if (matches.length > 0) {
    const scores = matches.map(({ score }) => score);
    if (scoreMode === "multiply") functionScore = scores.reduce((total, score) => total * score, 1);
    else if (scoreMode === "sum") functionScore = scores.reduce((total, score) => total + score, 0);
    else if (scoreMode === "avg") {
      const weight = matches.reduce((total, entry) => total + entry.weight, 0);
      if (weight !== 0) functionScore = scores.reduce((total, score) => total + score, 0) / weight;
    } else if (scoreMode === "first") functionScore = scores[0]!;
    else if (scoreMode === "max") functionScore = Math.max(...scores);
    else if (scoreMode === "min") functionScore = Math.min(...scores);
  }
  const cappedScore = Math.min(functionScore, maxBoost);
  const combinedScore = boostMode === "multiply" ? queryResult.score * cappedScore
    : boostMode === "replace" ? cappedScore
      : boostMode === "sum" ? queryResult.score + cappedScore
        : boostMode === "avg" ? (queryResult.score + cappedScore) / 2
          : boostMode === "max" ? Math.max(queryResult.score, cappedScore)
            : Math.min(queryResult.score, cappedScore);
  if (!Number.isFinite(combinedScore) || combinedScore < 0) throw badRequest(`function_score returned an invalid score [${combinedScore}]`);
  if (minScore !== undefined && combinedScore < minScore) return { matched: false, score: 0 };
  const fields = mergeQueryFields(...matchedFields);
  return {
    matched: true,
    score: combinedScore * Number(options.boost ?? 1),
    ...(queryResult.inner_hits ? { inner_hits: queryResult.inner_hits } : {}),
    ...(fields ? { fields } : {}),
  };
}

function percolatorCacheObjectId(value: object | undefined): number {
  if (!value) return 0;
  const existing = percolatorCacheObjectIds.get(value);
  if (existing !== undefined) return existing;
  const next = nextPercolatorCacheObjectId++;
  percolatorCacheObjectIds.set(value, next);
  return next;
}

function percolatorCandidateContextKey(
  field: string,
  mappings: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
): string {
  return [field, percolatorCacheObjectId(mappings), percolatorCacheObjectId(context.settings),
    percolatorCacheObjectId(context.synonymSets)].join(":");
}

function combinePercolatorCandidates(
  kind: "all" | "any",
  children: PercolatorCandidateRequirement[],
): PercolatorCandidateRequirement {
  if (kind === "all") {
    if (children.some((child) => child.kind === "never")) return NEVER_PERCOLATOR_CANDIDATE;
    const remaining = children.filter((child) => child.kind !== "always");
    if (remaining.length === 0) return ALWAYS_PERCOLATOR_CANDIDATE;
    if (remaining.length === 1) return remaining[0]!;
    return { kind, children: remaining };
  }
  if (children.some((child) => child.kind === "always")) return ALWAYS_PERCOLATOR_CANDIDATE;
  const remaining = children.filter((child) => child.kind !== "never");
  if (remaining.length === 0) return NEVER_PERCOLATOR_CANDIDATE;
  if (remaining.length === 1) return remaining[0]!;
  return { kind, children: remaining };
}

function atLeastPercolatorCandidates(
  minimum: number,
  children: PercolatorCandidateRequirement[],
): PercolatorCandidateRequirement {
  const required = Math.max(0, Math.floor(minimum));
  if (required === 0) return ALWAYS_PERCOLATOR_CANDIDATE;
  const alwaysCount = children.filter((child) => child.kind === "always").length;
  const remaining = children.filter((child) => child.kind !== "always" && child.kind !== "never");
  const remainingMinimum = required - alwaysCount;
  if (remainingMinimum <= 0) return ALWAYS_PERCOLATOR_CANDIDATE;
  if (remainingMinimum > remaining.length) return NEVER_PERCOLATOR_CANDIDATE;
  if (remaining.length === 1 && remainingMinimum === 1) return remaining[0]!;
  return { kind: "at_least", minimum: remainingMinimum, children: remaining };
}

function compilePercolatorCandidateRequirement(
  query: unknown,
  mappings: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
): PercolatorCandidateRequirement {
  const object = asObject(query);
  if (!object) return ALWAYS_PERCOLATOR_CANDIDATE;
  const clauses = Object.entries(object);
  if (clauses.length !== 1) return ALWAYS_PERCOLATOR_CANDIDATE;
  const [name, body] = clauses[0]!;
  if (name === "match_all") return ALWAYS_PERCOLATOR_CANDIDATE;
  if (name === "match_none") return NEVER_PERCOLATOR_CANDIDATE;
  if (name === "bitmap_terms") return ALWAYS_PERCOLATOR_CANDIDATE;
  if (name === "term" || name === "terms") {
    const fields = asObject(body);
    if (!fields) return ALWAYS_PERCOLATOR_CANDIDATE;
    const entries = Object.entries(fields).filter(([field]) => name !== "terms" || field !== "boost");
    const requirements = entries.map(([field, expected]) => {
      if (name === "terms" && termsLookupReference(expected)) return ALWAYS_PERCOLATOR_CANDIDATE;
      const options = asObject(expected);
      const wanted = options && "value" in options ? options.value : expected;
      const values = name === "terms" && Array.isArray(wanted) ? flatten(wanted) : [wanted];
      const mapping = fieldMapping(mappings, field);
      if (name === "term" && mapping?.type === "rank_features") return ALWAYS_PERCOLATOR_CANDIDATE;
      if (hasTypedEquality(mapping)) return { kind: "field_exists" as const, field: sourceFieldPath(mappings, field) };
      return {
        kind: "field_values" as const,
        field: sourceFieldPath(mappings, field),
        values: values.map((value) => searchTerm(value, mapping, context.settings)),
        caseInsensitive: options?.case_insensitive === true,
        text: mapping?.type === "text",
      };
    });
    return combinePercolatorCandidates("all", requirements);
  }
  if (name === "match" || name === "match_phrase") {
    const fields = asObject(body);
    if (!fields) return ALWAYS_PERCOLATOR_CANDIDATE;
    const fieldRequirements: PercolatorCandidateRequirement[] = [];
    const analysis = resolvedAnalysisContext(context, mappings);
    for (const [field, rawQuery] of Object.entries(fields)) {
      const options = asObject(rawQuery);
      if (name === "match" && (options?.fuzziness !== undefined || hasTypedEquality(fieldMapping(mappings, field)))) return ALWAYS_PERCOLATOR_CANDIDATE;
      const queryText = options && "query" in options ? options.query : rawQuery;
      const queryPaths = queryTokenVariants(queryText, field, options ?? {}, analysis);
      if (queryPaths.every((path) => path.length === 0)) {
        if (options?.zero_terms_query === "all") return ALWAYS_PERCOLATOR_CANDIDATE;
        continue;
      }
      const pathRequirements = queryPaths.filter((path) => path.length > 0).map((path) => {
        const tokensForPath = path.map((token) => ({ kind: "token_any" as const, field, tokens: [token] }));
        if (name === "match_phrase") return combinePercolatorCandidates("all", tokensForPath);
        const operator = String(options?.operator ?? "or").toLowerCase();
        const minimum = minimumShouldMatch(path.length, options?.minimum_should_match, operator === "and" ? path.length : 1, 1);
        return atLeastPercolatorCandidates(minimum, tokensForPath);
      });
      fieldRequirements.push(combinePercolatorCandidates("any", pathRequirements));
    }
    return combinePercolatorCandidates("any", fieldRequirements);
  }
  if (name === "match_bool_prefix" || name === "match_phrase_prefix") return ALWAYS_PERCOLATOR_CANDIDATE;
  if (name === "exists") {
    const field = asObject(body)?.field;
    return typeof field === "string" && field.length > 0
      ? { kind: "field_exists", field }
      : ALWAYS_PERCOLATOR_CANDIDATE;
  }
  if (name === "range") {
    const fields = asObject(body);
    if (!fields) return ALWAYS_PERCOLATOR_CANDIDATE;
    const requirements = Object.entries(fields).map(([field, bounds]) => asObject(bounds)
      ? { kind: "field_exists" as const, field: sourceFieldPath(mappings, field) }
      : ALWAYS_PERCOLATOR_CANDIDATE);
    return combinePercolatorCandidates("all", requirements);
  }
  if (name === "bool") {
    const bool = asObject(body) ?? {};
    const must = toClauses(bool.must);
    const filter = toClauses(bool.filter);
    const should = toClauses(bool.should);
    const minimum = minimumShouldMatch(
      should.length,
      bool.minimum_should_match,
      must.length + filter.length > 0 ? 0 : should.length > 0 ? 1 : 0,
      must.length + filter.length === 0 && should.length > 0 ? 1 : 0,
    );
    const requirements = [...must, ...filter].map((clause) =>
      compilePercolatorCandidateRequirement(clause, mappings, context));
    if (minimum > 0) {
      requirements.push(atLeastPercolatorCandidates(
        minimum,
        should.map((clause) => compilePercolatorCandidateRequirement(clause, mappings, context)),
      ));
    }
    return combinePercolatorCandidates("all", requirements);
  }
  if (name === "constant_score") {
    return compilePercolatorCandidateRequirement(asObject(body)?.filter, mappings, context);
  }
  if (name === "boosting") {
    return compilePercolatorCandidateRequirement(asObject(body)?.positive, mappings, context);
  }
  if (name === "script_score" || name === "function_score") {
    const innerQuery = asObject(body)?.query;
    return innerQuery === undefined
      ? ALWAYS_PERCOLATOR_CANDIDATE
      : compilePercolatorCandidateRequirement(innerQuery, mappings, context);
  }
  if (name === "dis_max") {
    const queries = toClauses(asObject(body)?.queries);
    return combinePercolatorCandidates("any", queries.map((clause) =>
      compilePercolatorCandidateRequirement(clause, mappings, context)));
  }
  return ALWAYS_PERCOLATOR_CANDIDATE;
}

function percolatorCandidateRequirement(
  query: unknown,
  mappings: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
): PercolatorCandidateRequirement {
  const object = asObject(query);
  if (!object) return ALWAYS_PERCOLATOR_CANDIDATE;
  const key = percolatorCandidateContextKey("", mappings, context);
  const cached = percolatorRequirementCache.get(object)?.get(key);
  if (cached) return cached;
  let requirement: PercolatorCandidateRequirement;
  try {
    requirement = compilePercolatorCandidateRequirement(query, mappings, context);
  } catch {
    requirement = ALWAYS_PERCOLATOR_CANDIDATE;
  }
  const requirements = percolatorRequirementCache.get(object) ?? new Map<string, PercolatorCandidateRequirement>();
  requirements.set(key, requirement);
  percolatorRequirementCache.set(object, requirements);
  return requirement;
}

function percolatorCandidateMayMatch(
  requirement: PercolatorCandidateRequirement,
  source: DocumentSource,
  context: SynonymAnalysisContext,
  tokenCache: Map<string, string[]>,
): boolean {
  try {
    switch (requirement.kind) {
      case "always": return true;
      case "never": return false;
      case "all": return requirement.children.every((child) =>
        percolatorCandidateMayMatch(child, source, context, tokenCache));
      case "any": return requirement.children.some((child) =>
        percolatorCandidateMayMatch(child, source, context, tokenCache));
      case "at_least": return requirement.children.filter((child) =>
        percolatorCandidateMayMatch(child, source, context, tokenCache)).length >= requirement.minimum;
      case "field_exists": {
        const value = fieldValue(source, requirement.field);
        return value !== undefined && value !== null;
      }
      case "field_values": {
        const actualValues = flatten(fieldValue(source, requirement.field));
        if (requirement.text) {
          const actualTerms = tokenCache.get(requirement.field) ?? analyzedDocumentTokens(source, requirement.field, context);
          tokenCache.set(requirement.field, actualTerms);
          return actualTerms.some((actual) => requirement.values.some((value) => requirement.caseInsensitive
            ? actual.toLocaleLowerCase() === String(value ?? "").toLocaleLowerCase()
            : actual === String(value ?? "")));
        }
        return actualValues.some((actual) => requirement.values.some((value) =>
          requirement.caseInsensitive && typeof actual === "string" && typeof value === "string"
            ? actual.toLowerCase() === value.toLowerCase()
            : valuesEqual(actual, value)));
      }
      case "token_any": {
        const actualTerms = tokenCache.get(requirement.field) ?? analyzedDocumentTokens(source, requirement.field, context);
        tokenCache.set(requirement.field, actualTerms);
        return requirement.tokens.some((token) => actualTerms.includes(token));
      }
    }
  } catch {
    return true;
  }
}

function percolatorCandidateDocuments(
  queryOptions: Record<string, unknown>,
  documents: StoredDocument[],
  source: DocumentSource,
  field: string,
  mappings: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
): Set<StoredDocument> {
  const key = percolatorCandidateContextKey(field, mappings, context);
  const byDocuments = percolatorCandidateDocumentCache.get(queryOptions) ?? new WeakMap<object, Map<string, WeakMap<object, Set<StoredDocument>>>>();
  percolatorCandidateDocumentCache.set(queryOptions, byDocuments);
  const byContext = byDocuments.get(documents) ?? new Map<string, WeakMap<object, Set<StoredDocument>>>();
  byDocuments.set(documents, byContext);
  const bySource = byContext.get(key) ?? new WeakMap<object, Set<StoredDocument>>();
  byContext.set(key, bySource);
  const cached = bySource.get(source);
  if (cached) return cached;

  const candidates = new Set<StoredDocument>();
  const storedField = sourceFieldPath(mappings, field);
  const tokenCache = new Map<string, string[]>();
  for (const rule of documents) {
    const storedQueries = flatten(fieldValue(rule.source, storedField))
      .filter((storedQuery) => asObject(storedQuery) !== undefined);
    if (storedQueries.some((storedQuery) => percolatorCandidateMayMatch(
      percolatorCandidateRequirement(storedQuery, mappings, context),
      source,
      context,
      tokenCache,
    ))) candidates.add(rule);
  }
  bySource.set(source, candidates);
  return candidates;
}

const metadataQueryClauses = new Set([
  "term", "terms", "match", "match_phrase", "prefix", "wildcard", "regexp", "range", "fuzzy", "exists",
]);
const metadataFields = new Set(["_id", "_index", "_routing", "_ignored"]);
const metadataQueryMappings = { properties: { metadata: { type: "keyword" } } };

function renamedMetadataQuery(name: string, body: unknown, field: string): Record<string, unknown> {
  if (name === "exists") return { exists: { field: "metadata" } };
  const { [field]: expected, ...options } = body as Record<string, unknown>;
  return { [name]: { ...options, metadata: name === "terms" && Array.isArray(expected) ? expected.map(String) : expected } };
}

/** The metadata field that a query searches, which is part of the document's identity and not of its source. */
export function metadataQueryField(name: string, body: unknown): string | undefined {
  if (!metadataQueryClauses.has(name)) return undefined;
  const options = asObject(body);
  if (!options) return undefined;
  if (name === "exists") return typeof options.field === "string" && metadataFields.has(options.field) ? options.field : undefined;
  for (const field in options) if (field.charCodeAt(0) === 95 && metadataFields.has(field)) return field;
  return undefined;
}

/** The names that a query on `_index` can use for an index: its own, its aliases, and the data stream that it belongs to. */
function indexQueryNames(indexName: string | undefined, aliases: readonly string[] | undefined): string[] {
  if (indexName === undefined) return [];
  const stream = /^\.ds-(.+)-\d{4}\.\d{2}\.\d{2}-\d{6}$/.exec(indexName)?.[1];
  return [indexName, ...aliases ?? [], ...(stream === undefined ? [] : [stream])];
}

function matchMetadataField(
  name: string,
  body: unknown,
  field: string,
  document: StoredDocument,
  context: QueryMatchContext,
): MatchResult {
  const value = field === "_id" ? document.id
    : field === "_index" ? indexQueryNames(context.indexName, context.indexAliases)
      : field === "_routing" ? document.routing : ignoredFields(document.source);
  if (field === "_id" && !["term", "terms", "match", "match_phrase", "exists"].includes(name)) {
    throw new ApiError(400, "query_shard_exception", name === "range"
      ? "failed to create query: Field [_id] of type [_id] does not support range queries"
      : `failed to create query: Can only use ${name} queries on keyword, text and wildcard fields - not on [_id] which is of type [_id]`);
  }
  const metadata: StoredDocument = { ...document, source: value === undefined ? {} : { metadata: value } };
  delete metadata.sourceNumberTokens;
  delete metadata.docValues;
  const { settings: _settings, ...rest } = context;
  const result = matchClause(renamedMetadataQuery(name, body, field), metadata, [metadata], undefined, metadataQueryMappings, { ...rest, mappings: metadataQueryMappings });
  const options = asObject(asObject(body)?.[field]);
  return { matched: result.matched, score: result.matched ? Number(options?.boost ?? asObject(body)?.boost ?? 1) : 0 };
}

const percolatedMappingsBySource = new WeakMap<object, { mappings: Record<string, unknown>; inferred: Record<string, unknown> }>();

function percolatedDocumentMappings(
  source: DocumentSource,
  mappings: Record<string, unknown> | undefined,
): Record<string, unknown> | undefined {
  if (!mappings) return undefined;
  const cached = percolatedMappingsBySource.get(source);
  if (cached?.mappings === mappings) return cached.inferred;
  const inferred = inferMappings(mappings, source).mappings;
  percolatedMappingsBySource.set(source, { mappings, inferred });
  return inferred;
}

export function matchClause(
  query: unknown,
  document: StoredDocument,
  allDocuments: StoredDocument[],
  invertedIndex?: SearchIndexState["invertedIndex"],
  mappings?: Record<string, unknown>,
  context: QueryMatchContext = { ...(mappings ? { mappings } : {}) },
): MatchResult {
  const object = asObject(query);
  if (!object) return { matched: true, score: 1 };
  const clauses = Object.entries(object);
  if (clauses.length === 0) return { matched: true, score: 1 };

  for (const [name, body] of clauses) {
    const metadataField = metadataQueryField(name, body);
    if (metadataField !== undefined) return matchMetadataField(name, body, metadataField, document, context);
    if (mappings && !queryContainers.has(name)) {
      const source = visibleNestedSource(document.source, mappings, context.nestedQueryPath);
      if (source !== document.source) {
        document = { ...document, source };
        invertedIndex = undefined;
      }
    }
    if (name === "match_all") return { matched: true, score: Number(asObject(body)?.boost ?? 1) };
    if (name === "match_none") return { matched: false, score: 0 };
    if (name === "percolate") {
      if (context.allowExpensiveQueries === false) {
        throw badRequest("queries cannot be executed when [search.allow_expensive_queries] is set to [false]");
      }
      const options = asObject(body);
      if (!options) throw badRequest("percolate query must be an object");
      const supported = new Set([
        "field", "name", "document", "documents", "index", "id", "routing", "preference", "version", "boost", "_name",
      ]);
      const unsupported = Object.keys(options).find((field) => !supported.has(field));
      if (unsupported) throw badRequest(`percolate query does not support [${unsupported}]`);
      if (typeof options.field !== "string" || options.field.length === 0) {
        throw badRequest("percolate query requires a non-empty [field]");
      }
      if (fieldMapping(mappings, options.field)?.type !== "percolator") {
        throw badRequest(`field [${options.field}] is not mapped as [percolator]`);
      }
      if (options.name !== undefined && typeof options.name !== "string") {
        throw badRequest("percolate query [name] must be a string");
      }
      const hasDocument = Object.hasOwn(options, "document");
      const hasDocuments = Object.hasOwn(options, "documents");
      const hasIndex = Object.hasOwn(options, "index");
      const hasId = Object.hasOwn(options, "id");
      const hasStoredReference = hasIndex || hasId;
      const hasInlineDocument = hasDocument || hasDocuments;
      if (hasDocument && hasDocuments) throw badRequest("percolate query accepts either [document] or [documents], not both");
      if (hasStoredReference && hasInlineDocument) {
        throw badRequest("percolate query accepts stored-document options or inline documents, not both");
      }
      if (Number(hasStoredReference) + Number(hasInlineDocument) !== 1) {
        throw badRequest("percolate query requires either [document], [documents], or [index] and [id]");
      }
      let documentSources: Array<{ source: Record<string, unknown>; slot: number }>;
      if (hasStoredReference) {
        if (typeof options.index !== "string" || options.index.length === 0
          || typeof options.id !== "string" || options.id.length === 0) {
          throw badRequest("percolate query requires non-empty [index] and [id] for stored documents");
        }
        if (options.routing !== undefined && (typeof options.routing !== "string" || options.routing.length === 0)) {
          throw badRequest("percolate query [routing] must be a non-empty string");
        }
        if (options.preference !== undefined && typeof options.preference !== "string") {
          throw badRequest("percolate query [preference] must be a string");
        }
        if (options.version !== undefined && (!Number.isSafeInteger(options.version) || Number(options.version) < 1)) {
          throw badRequest("percolate query [version] must be a positive integer");
        }
        if (!context.resolvePercolateDocument) {
          throw badRequest("percolate query stored-document lookup is unavailable in this query context");
        }
        const resolved = context.resolvePercolateDocument({
          index: options.index,
          id: options.id,
          ...(typeof options.routing === "string" ? { routing: options.routing } : {}),
          ...(typeof options.preference === "string" ? { preference: options.preference } : {}),
          ...(typeof options.version === "number" ? { version: options.version } : {}),
        });
        if (typeof options.version === "number" && resolved.version !== options.version) {
          throw new ApiError(409, "version_conflict_engine_exception",
            `document [${options.id}] has version [${resolved.version}] but version [${options.version}] was requested`);
        }
        documentSources = [{ source: resolved.source, slot: 0 }];
      } else if (hasDocument) {
        const source = asObject(options.document);
        if (!source) throw badRequest("percolate query [document] must be an object");
        documentSources = [{ source, slot: 0 }];
      } else {
        if (!Array.isArray(options.documents) || options.documents.some((source) => !asObject(source))) {
          throw badRequest("percolate query [documents] must be an array of objects");
        }
        documentSources = options.documents.map((source, slot) => ({ source: source as Record<string, unknown>, slot }));
      }
      if (hasStoredReference && (hasDocument || hasDocuments)
        || !hasStoredReference && (options.routing !== undefined || options.preference !== undefined || options.version !== undefined)) {
        throw badRequest("percolate query stored-document options require [index] and [id] without inline documents");
      }
      // The documents are mapped like indexed ones, and fields that the index does not know are added for this query only.
      const percolatedMappings = new Map(documentSources.map(({ source, slot }) => [slot, percolatedDocumentMappings(source, mappings)]));
      documentSources = documentSources.map(({ source, slot }) => ({
        source: indexedSource(source, percolatedMappings.get(slot), context.settings).source, slot,
      }));
      const boost = Number(options.boost ?? 1);
      if (!Number.isFinite(boost) || boost < 0) throw badRequest("percolate query [boost] must be a non-negative finite number");
      const storedQueries = flatten(fieldValue(document.source, sourceFieldPath(mappings, options.field)))
        .filter((storedQuery) => asObject(storedQuery) !== undefined);
      const candidateDocumentsBySlot = new Map(documentSources.map(({ source, slot }) => [slot, percolatorCandidateDocuments(
        options,
        allDocuments,
        source,
        options.field as string,
        mappings,
        context,
      )]));
      const slots: number[] = [];
      let score = 0;
      for (const { source, slot } of documentSources) {
        const percolatedDocument: StoredDocument = {
          id: `percolate:${slot}`,
          source,
          version: 1,
          seqNo: slot,
          primaryTerm: 1,
          indexedAt: "",
        };
        let matched = false;
        const candidateDocuments = candidateDocumentsBySlot.get(slot);
        if (candidateDocuments && !candidateDocuments.has(document) && documentSet(allDocuments).has(document)) continue;
        for (const storedQuery of storedQueries) {
          const documentMappings = percolatedMappings.get(slot);
          const result = matchClause(storedQuery, percolatedDocument, [percolatedDocument], undefined, documentMappings,
            documentMappings === mappings ? context : { ...context, mappings: documentMappings! });
          if (!result.matched) continue;
          matched = true;
          score = Math.max(score, result.score);
        }
        if (matched) slots.push(slot);
      }
      if (slots.length === 0) return { matched: false, score: 0 };
      const slotField = `_percolator_document_slot${options.name ? `_${options.name}` : ""}`;
      return {
        matched: true,
        score: score * boost,
        fields: { [slotField]: slots },
      };
    }
    if (name === "script") {
      const options = asObject(body) ?? {};
      const result = runQueryScript(options.script, "filter", document, context);
      if (typeof result !== "boolean") throw badRequest(`script query must return a boolean, found [${typeof result}]`);
      return { matched: result, score: result ? Number(options.boost ?? 1) : 0 };
    }
    if (name === "script_score") {
      const options = asObject(body) ?? {};
      const innerQuery = options.query;
      if (innerQuery === undefined) throw badRequest("script_score query requires a [query]");
      const inner = matchClause(innerQuery, document, allDocuments, invertedIndex, mappings, context);
      if (!inner.matched) return { matched: false, score: 0 };
      const score = nonNegativeScriptScore(runQueryScript(options.script, "score", document, context, inner.score));
      const boostedScore = nonNegativeScriptScore(score * Number(options.boost ?? 1));
      if (options.min_score !== undefined && boostedScore < Number(options.min_score)) return { matched: false, score: 0 };
      return {
        matched: true,
        score: boostedScore,
        ...(inner.inner_hits ? { inner_hits: inner.inner_hits } : {}),
        ...(inner.fields ? { fields: inner.fields } : {}),
      };
    }
    if (name === "function_score") return functionScoreClause(body, document, allDocuments, invertedIndex, mappings, context);
    if (name === "has_child" || name === "has_parent" || name === "parent_id") {
      return evaluateParentJoinQuery(
        name,
        body,
        document,
        allDocuments,
        mappings,
        (innerQuery, relatedDocument) => matchClause(innerQuery, relatedDocument, allDocuments, invertedIndex, mappings, context),
        (defaultName, definition, matches) => renderInnerHits(defaultName, definition, matches.map(({ document: related, score, inner_hits }) => ({
          index: context.indexName ?? "",
          shardId: Number(related.shardId ?? 0),
          document: related,
          querySource: related.source,
          source: originalSource(related.source),
          score,
          ...(inner_hits ? { inner_hits } : {}),
        })), asObject(body)?.query, mappings, context.settings).result,
      );
    }
    if (name === "intervals") {
      const score = intervalsQueryScore(
        body,
        document,
        mappings,
        context,
        (field, term) => termScore(field, term, document, allDocuments, invertedIndex),
        (rawScript, interval) => {
          const script = typeof rawScript === "string" ? { source: rawScript } : asObject(rawScript);
          if (!script) throw badRequest("interval filter [script] must be a Painless script");
          const stored = typeof script.id === "string" ? context.storedScripts?.get(script.id) : undefined;
          const source = typeof script.source === "string" ? script.source : typeof stored?.source === "string" ? stored.source : undefined;
          if (!source) throw badRequest("interval filter [script] requires a source or stored script ID");
          const rewritten = source.replace(/(?<![\w.])interval\.(start|end|gaps)\b/g, "params.interval.$1");
          const result = runQueryScript({ ...script, source: rewritten }, "filter", document, context, 1, { interval });
          if (typeof result !== "boolean") throw badRequest(`interval filter [script] must return a boolean, found [${typeof result}]`);
          return result;
        },
      );
      return score === undefined ? { matched: false, score: 0 } : { matched: true, score };
    }
    if (name.startsWith("span_")) {
      const score = spanQueryScore(
        { [name]: body },
        document,
        mappings,
        context,
        (field, term) => termScore(field, term, document, allDocuments, invertedIndex),
      );
      return score === undefined ? { matched: false, score: 0 } : { matched: true, score };
    }
    if (name === "sparse_vector") return sparseVectorQueryClause(body, document, allDocuments, mappings);
    if (name === "weighted_tokens") return weightedTokensQueryClause(body, document, allDocuments, mappings);
    if (name === "text_expansion") {
      throw badRequest("text_expansion query requires an inference endpoint and must be resolved by the search API");
    }
    if (name === "__query_rules") {
      const options = asObject(body) ?? {};
      const matchesDocument = (raw: unknown): boolean => {
        const target = asObject(raw);
        return target !== undefined
          && target._id === document.id
          && (target._index === undefined || target._index === context.indexName);
      };
      if (toClauses(options.excluded_docs).some(matchesDocument)) return { matched: false, score: 0 };
      const pinnedPosition = toClauses(options.pinned_docs).findIndex(matchesDocument);
      if (pinnedPosition >= 0) return { matched: true, score: 1_000_000_000_000_000 - pinnedPosition * 1_000_000_000 };
      const organic = matchClause(options.organic, document, allDocuments, invertedIndex, mappings, context);
      return {
        matched: organic.matched,
        score: organic.score * Number(options.boost ?? 1),
        ...(organic.inner_hits ? { inner_hits: organic.inner_hits } : {}),
      };
    }
    if (name === "knn" || name === "dense_vector") {
      const options = asObject(body) ?? {};
      const field = String(options.field ?? "");
      const mapping = fieldMapping(mappings, field);
      const storedInference = mapping?.type === "semantic" || mapping?.type === "semantic_text"
        ? document.inferenceFields?.[field]
        : undefined;
      const semanticDenseOptions = mapping?.type === "semantic"
        ? asObject(asObject(mapping.index_options)?.dense_vector) ?? {}
        : {};
      const elementType = String(semanticDenseOptions.element_type ?? storedInference?.elementType
        ?? (mapping?.type === "semantic" ? "bfloat16" : mapping?.element_type ?? "float"));
      const dimensions = Number(mapping?.dims);
      const knownDimensions = Number.isSafeInteger(dimensions) && dimensions > 0 ? dimensions : undefined;
      const queryVector = numericVector(options.query_vector, elementType, knownDimensions)
        ?? (mapping?.type === "semantic_text" ? sparseVector(options.query_vector) : undefined);
      if (!field || !queryVector || (mappings && (!mapping || !["dense_vector", "semantic_text", "semantic"].includes(String(mapping.type))))) {
        return { matched: false, score: 0 };
      }
      if (Array.isArray(queryVector) && ["byte", "bit"].includes(elementType)
        && !queryVector.every((value) => Number.isInteger(value) && value >= -128 && value <= 127)) return { matched: false, score: 0 };
      if (name === "knn" && mapping?.type === "dense_vector" && mapping.index === false) return { matched: false, score: 0 };
      const vectorLength = elementType === "bit" ? dimensions / 8 : dimensions;
      if (Array.isArray(queryVector) && Number.isFinite(dimensions) && dimensions > 0 && queryVector.length !== vectorLength) return { matched: false, score: 0 };
      const sparse = !Array.isArray(queryVector);
      const similarity = String(options.similarity_function ?? storedInference?.similarity ?? mapping?.similarity
        ?? (sparse ? "dot_product" : elementType === "bit" ? "l2_norm" : "cosine"));
      if (!["cosine", "dot_product", "l2_norm", "max_inner_product"].includes(similarity)) return { matched: false, score: 0 };
      if (Array.isArray(queryVector) && elementType === "bit" && similarity !== "l2_norm") return { matched: false, score: 0 };
      const queryMagnitudeSquared = Array.isArray(queryVector) ? vectorSquaredMagnitude(queryVector) : undefined;
      if (similarity === "cosine" && queryMagnitudeSquared === 0) return { matched: false, score: 0 };
      if (queryMagnitudeSquared !== undefined && similarity === "dot_product" && elementType !== "byte") {
        if (!isUnitVector(queryVector as number[], elementType)) return { matched: false, score: 0 };
      }
      const vectors: SemanticVectorValue[] = mapping?.type === "semantic_text" || mapping?.type === "semantic"
        ? document.inferenceFields?.[field]?.chunks.map((chunk) => chunk.embeddings) ?? []
        : [storedDenseVector(fieldValue(document.source, field), elementType, dimensions)].filter((vector): vector is number[] => vector !== undefined);
      const results = vectors.flatMap((vector) => {
        const result = semanticVectorSimilarity(
          queryVector,
          vector,
          similarity,
          elementType,
          Number(mapping?.dims ?? (Array.isArray(queryVector) ? queryVector.length : 0)),
        );
        return result === undefined ? [] : [result];
      });
      const result = results.reduce<typeof results[number] | undefined>((best, candidate) =>
        best === undefined || candidate.score > best.score ? candidate : best, undefined);
      if (!result) return { matched: false, score: 0 };
      if (name === "knn") {
        const filters = toClauses(options.filter);
        if (filters.some((filter) => !matchClause(filter, document, allDocuments, invertedIndex, mappings, context).matched)) return { matched: false, score: 0 };
        if (!passesSimilarityThreshold(result.rawSimilarity, similarity, options.similarity)) return { matched: false, score: 0 };
      }
      return { matched: true, score: result.score * Number(options.boost ?? 1) };
    }
    if (name === "geo_distance") return geoDistanceClause(body, document, mappings);
    if (name === "distance_feature") return distanceFeatureClause(body, document, mappings, context);
    if (name === "rank_feature") {
      const indexDocuments = context.indexName ? context.documentsByIndex?.get(context.indexName) : undefined;
      return rankFeatureClause(body, document, indexDocuments ?? allDocuments, mappings);
    }
    if (name === "more_like_this") return moreLikeThisClause(body, document, allDocuments, invertedIndex, mappings, context);
    if (name === "geo_bounding_box") return geoBoundingBoxClause(body, document, mappings);
    if (name === "geo_polygon") return geoPolygonClause(body, document, mappings);
    if (name === "geo_shape") return geoShapeClause(body, document, mappings, context, invertedIndex);
    if (name === "bitmap_terms") {
      const options = asObject(body);
      if (!options) throw badRequest("[bitmap_terms] query must be an object");
      const unsupported = Object.keys(options).find((key) => !["field", "value", "boost", "_name"].includes(key));
      if (unsupported) throw badRequest(`[bitmap_terms] query does not support [${unsupported}]`);
      if (typeof options.field !== "string" || options.field.trim().length === 0) {
        throw badRequest("[bitmap_terms] query requires a [field]");
      }
      if (typeof options.value !== "string") throw badRequest("[bitmap_terms] query requires a [value]");
      if (options._name !== undefined && typeof options._name !== "string") {
        throw badRequest("[bitmap_terms] query [_name] must be a string");
      }
      const queryBoost = Number(options.boost ?? 1);
      if (!Number.isFinite(queryBoost)) throw badRequest("[bitmap_terms] query [boost] must be a finite number");
      const field = options.field;
      const mapping = fieldMapping(mappings, field);
      if (!mapping) return { matched: false, score: 0 };
      if (mappingIsRuntimeField(mappings, field) || !["integer", "long"].includes(String(mapping.type)) || mapping.index === false) {
        throw badRequest(`[bitmap_terms] query is not supported on field [${field}]: only supported on [integer] and [long] fields indexed with points or terms`);
      }
      const width = mapping.type as RoaringBitmapWidth;
      const bitmap = bitmapTermsValue(options, width);
      const sourceField = sourceFieldPath(mappings, field);
      const matched = flatten(fieldValue(document.source, sourceField)).some((value) => {
        const numeric = integerForRoaringBitmap(value);
        return numeric !== undefined && numeric >= 0n && bitmap.has(numeric);
      });
      return { matched, score: matched ? queryBoost : 0 };
    }
    if (name === "term" || name === "terms") {
      const fields = asObject(body);
      if (!fields) return { matched: false, score: 0 };
      const queryBoost = name === "terms" && fields.boost !== undefined ? Number(fields.boost) : 1;
      if (!Number.isFinite(queryBoost)) throw badRequest("terms query [boost] must be a finite number");
      const fieldEntries = Object.entries(fields).filter(([field]) => name !== "terms" || field !== "boost");
      if (name === "terms" && fieldEntries.length !== 1) {
        throw badRequest("terms query requires exactly one field and an optional [boost]");
      }
      let score = 0;
      for (const [field, expected] of fieldEntries) {
        if (fieldMapping(mappings, field)?.type === "semantic") {
          throw badRequest(`semantic field [${field}] does not support [${name}] queries`);
        }
        const options = asObject(expected);
        const lookup = name === "terms" ? termsLookupReference(expected) : undefined;
        const wanted = lookup
          ? context.resolveTermsLookup?.(lookup)
          : options && "value" in options ? options.value : expected;
        if (lookup && !context.resolveTermsLookup) {
          throw badRequest("terms lookup is unavailable in this query context");
        }
        const mapping = fieldMapping(mappings, field);
        const wantedValues = (name === "terms" && Array.isArray(wanted) ? flatten(wanted) : [wanted])
          .map((value) => searchTerm(value, mapping, context.settings));
        if (name === "terms") {
          const maximum = termsQueryMaximum(context);
          if (wantedValues.length > maximum) {
            throw badRequest(`terms query contains [${wantedValues.length}] terms, exceeding [index.max_terms_count] [${maximum}]`);
          }
        }
        const sourceField = sourceFieldPath(mappings, field);
        if (name === "term" && mapping?.type === "rank_features") {
          if (typeof wanted !== "string") return { matched: false, score: 0 };
          const features = asObject(fieldValue(document.source, sourceField));
          const featureValue = features?.[wanted];
          if (typeof featureValue !== "number" || !Number.isFinite(featureValue) || featureValue <= 0) {
            return { matched: false, score: 0 };
          }
          score += quantizeRankFeatureValue(featureValue) * Number(options?.boost ?? 1);
          continue;
        }
        const actualValues = exactDocumentValues(document,
          flatten(mappedSourceFieldValue(document.source, mappings, field, context.settings)), mapping, sourceField);
        const caseInsensitive = options?.case_insensitive === true;
        const matched = mapping?.type === "ip"
          ? actualValues.some((actual) => wantedValues.some((value) => matchesIpQuery(actual, value)))
          : mapping?.type === "text"
          ? (() => {
            const indexedTerms = invertedIndex?.fields.get(field)?.documents.get(document.id)?.terms;
            const actualTerms = indexedTerms ? [...indexedTerms.keys()] : analyzedDocumentTokens(document.source, sourceField, context);
            return actualTerms.some((actual) => wantedValues.some((value) => caseInsensitive
              ? actual.toLocaleLowerCase() === String(value ?? "").toLocaleLowerCase()
              : actual === String(value ?? "")));
          })()
          : actualValues.some((actual) => wantedValues.some((value) => caseInsensitive && typeof actual === "string" && typeof value === "string"
            ? actual.toLowerCase() === value.toLowerCase()
            : mappedValuesEqual(actual, value, mapping, context.now)));
        if (!matched) return { matched: false, score: 0 };
        score += name === "terms" ? 1 : Number(options?.boost ?? 1);
      }
      return { matched: true, score: score * queryBoost };
    }
    if (name === "terms_set") {
      const fields = asObject(body);
      const entries = Object.entries(fields ?? {});
      if (entries.length !== 1) throw badRequest("terms_set requires exactly one field");
      const [field, rawOptions] = entries[0]!;
      if (fieldMapping(mappings, field)?.type === "semantic") {
        throw badRequest(`semantic field [${field}] does not support [terms_set] queries`);
      }
      const options = asObject(rawOptions);
      const terms = options?.terms;
      if (!Array.isArray(terms) || terms.length === 0) throw badRequest("terms_set requires a non-empty [terms] array");
      const uniqueTerms = [...new Map(terms.map((term) => [JSON.stringify(term), term])).values()];
      const selectors = ["minimum_should_match", "minimum_should_match_field", "minimum_should_match_script"]
        .filter((key) => options?.[key] !== undefined);
      if (selectors.length !== 1) throw badRequest("terms_set requires exactly one minimum_should_match selector");
      let requiredMatches: number;
      if (selectors[0] === "minimum_should_match") {
        requiredMatches = minimumShouldMatch(uniqueTerms.length, options!.minimum_should_match, 1, 1);
      } else if (selectors[0] === "minimum_should_match_field") {
        const configuredField = String(options!.minimum_should_match_field);
        const configuredValue = fieldValue(document.source, configuredField);
        if (configuredValue === undefined || configuredValue === null || !Number.isFinite(Number(configuredValue))) {
          return { matched: false, score: 0 };
        }
        requiredMatches = Math.max(0, Math.min(uniqueTerms.length, Math.floor(Number(configuredValue))));
      } else {
        const minimum = runQueryScript(
          options!.minimum_should_match_script,
          "terms_set",
          document,
          context,
          1,
          { num_terms: uniqueTerms.length },
        );
        const configuredValue = Number(minimum);
        if (!Number.isSafeInteger(configuredValue)) throw badRequest("terms_set minimum_should_match_script must return an integer");
        requiredMatches = Math.max(0, Math.floor(configuredValue));
      }
      const mapping = fieldMapping(mappings, field);
      const actualValues = exactDocumentValues(document,
        flatten(mappedSourceFieldValue(document.source, mappings, field, context.settings)), mapping, sourceFieldPath(mappings, field));
      const matches = uniqueTerms.map((term) => searchTerm(term, mapping, context.settings))
        .filter((term) => actualValues.some((actual) => mappedValuesEqual(actual, term, mapping, context.now))).length;
      return { matched: matches >= requiredMatches, score: matches * Number(options?.boost ?? 1) };
    }
    if (name === "match" || name === "match_phrase" || name === "match_bool_prefix" || name === "match_phrase_prefix") {
      const fields = asObject(body);
      if (!fields) return { matched: false, score: 0 };
      let totalScore = 0;
      let anyMatch = false;
      for (const [field, rawQuery] of Object.entries(fields)) {
        const options = asObject(rawQuery);
        const queryText = options && "query" in options ? options.query : rawQuery;
        const scalarMatch = name === "match"
          ? matchScalarField(queryText, field, options, document.source, mappings, context.now ?? Date.now(), context.settings, document)
          : undefined;
        if (scalarMatch !== undefined) {
          if (!scalarMatch) continue;
          anyMatch = true;
          totalScore += Number(options?.boost ?? 1);
          continue;
        }
        const queryPaths = queryTokenVariants(queryText, field, options ?? {}, resolvedAnalysisContext(context, mappings));
        const actualTokens = analyzedDocumentTokens(document.source, field, resolvedAnalysisContext(context, mappings));
        if (queryPaths.every((path) => path.length === 0)) {
          if (options?.zero_terms_query === "all") {
            anyMatch = true;
            totalScore += Number(options.boost ?? 1);
          }
          continue;
        }
        const operator = String(options?.operator ?? "or").toLowerCase();
        const prefixMode = name === "match_bool_prefix" || name === "match_phrase_prefix";
        let bestScore = 0;
        for (const queryTokens of queryPaths) {
          if (queryTokens.length === 0) continue;
          const fuzzyRewrite = options?.fuzzy_rewrite === undefined || options.fuzzy_rewrite === null
            ? undefined
            : fuzzyExpansionRewrite(options.fuzzy_rewrite, options.max_expansions);
          const fuzzyExpansionsByToken = queryTokens.map((token, tokenIndex) => {
            const canUseFuzziness = (name === "match" || (name === "match_bool_prefix" && tokenIndex < queryTokens.length - 1))
              && options?.fuzziness !== undefined;
            const distance = canUseFuzziness ? fuzzyDistance(options.fuzziness, token) : 0;
            if (!canUseFuzziness || distance === 0) return undefined;
            const prefixLength = Number(options?.prefix_length ?? 0);
            if (!Number.isSafeInteger(prefixLength) || prefixLength < 0) {
              throw badRequest(`${name} [prefix_length] must be a non-negative integer`);
            }
            return fuzzyTermExpansions(
              field,
              token,
              fuzzyRewrite ?? fuzzyExpansionRewrite(undefined, options?.max_expansions),
              distance,
              prefixLength,
              options?.fuzzy_transpositions !== false,
              allDocuments,
              invertedIndex,
              resolvedAnalysisContext(context, mappings),
              document,
            );
          });
          const queryTokenMatches = queryTokens.map((token, tokenIndex) => {
            const expansions = fuzzyExpansionsByToken[tokenIndex];
            return expansions
              ? expansions.some(({ term }) => actualTokens.includes(term))
              : actualTokens.includes(token);
          });
          // [minimum_should_match] only counts optional terms, and [and] leaves none.
          const optional = minimumShouldMatch(queryTokens.length, options?.minimum_should_match, 1, 1);
          const minimum = operator === "and" ? queryTokens.length : optional;
          const prefix = queryTokens.at(-1)!;
          const allowedPhrasePrefixTerms = name === "match_phrase_prefix"
            ? new Set(prefixTermExpansions(
              field,
              prefix,
              options?.max_expansions,
              allDocuments,
              invertedIndex,
              resolvedAnalysisContext(context, mappings),
              document,
            ))
            : undefined;
          const prefixMatches = prefixMode
            ? actualTokens.filter((token) => token.startsWith(prefix)
              && (allowedPhrasePrefixTerms === undefined || allowedPhrasePrefixTerms.has(token)))
            : [];
          const prefixCount = prefixMatches.length > 0 ? 1 : 0;
          const matchedTokenCount = queryTokenMatches.filter(Boolean).length;
          const matched = name === "match_phrase"
            ? phraseMatches(actualTokens, queryTokens, Number(options?.slop ?? 0))
            : name === "match_phrase_prefix"
              ? phrasePrefixMatches(actualTokens, queryTokens, Number(options?.slop ?? 0), allowedPhrasePrefixTerms)
            : name === "match_bool_prefix"
              ? queryTokenMatches.slice(0, -1).filter(Boolean).length + prefixCount >= minimum
              : matchedTokenCount >= minimum;
          if (!matched) continue;
          anyMatch = true;
          const queryTermIndexes = prefixMode ? queryTokens.map((_, index) => index).slice(0, -1) : queryTokens.map((_, index) => index);
          const exactScore = queryTermIndexes.reduce((sum, index) => {
            const expansions = fuzzyExpansionsByToken[index];
            return sum + (expansions
              ? fuzzyExpansionScore(
                expansions,
                actualTokens,
                field,
                document,
                allDocuments,
                invertedIndex,
                fuzzyRewrite ?? fuzzyExpansionRewrite(undefined, options?.max_expansions),
              )
              : termScore(field, queryTokens[index]!, document, allDocuments, invertedIndex));
          }, 0);
          const prefixScore = prefixMode
            ? Math.max(0, ...prefixMatches.map((term) => termScore(field, term, document, allDocuments, invertedIndex)))
            : 0;
          bestScore = Math.max(bestScore, exactScore + prefixScore);
        }
        if (bestScore > 0) totalScore += bestScore * Number(options?.boost ?? 1);
      }
      return { matched: anyMatch, score: totalScore || (anyMatch ? 1 : 0) };
    }
    if (name === "combined_fields") {
      const options = asObject(body) ?? {};
      if (typeof options.query !== "string" || !Array.isArray(options.fields) || options.fields.length === 0) {
        throw badRequest("combined_fields requires a [query] string and a non-empty [fields] array");
      }
      const invalidBoost = options.fields.map(String).find((field) => {
        const match = /\^(\d+(?:\.\d+)?)$/.exec(field);
        return match && Number(match[1]) < 1;
      });
      if (invalidBoost) throw badRequest("combined_fields field boosts must be greater than or equal to [1.0]");
      return matchClause({ multi_match: { ...options, type: "cross_fields" } }, document, allDocuments, invertedIndex, mappings, context);
    }
    if (name === "multi_match") {
      const options = asObject(body) ?? {};
      const rawQueryTokens = tokens(options.query);
      const type = String(options.type ?? "best_fields").toLowerCase();
      if (!["best_fields", "most_fields", "cross_fields", "phrase", "phrase_prefix", "bool_prefix"].includes(type)) {
        throw badRequest(`multi_match [type] [${type}] is not supported`);
      }
      const rawOperator = options.operator ?? "or";
      if (typeof rawOperator !== "string" || !["or", "and"].includes(rawOperator.toLowerCase())) {
        throw badRequest("multi_match [operator] must be [or] or [and]");
      }
      const operator = rawOperator.toLowerCase();
      const hasFuzziness = options.fuzziness !== undefined && options.fuzziness !== null;
      if (hasFuzziness && ["cross_fields", "phrase", "phrase_prefix"].includes(type)) {
        throw badRequest(`multi_match [fuzziness] is not allowed for [${type}]`);
      }
      const fuzzyRewrite = hasFuzziness || options.fuzzy_rewrite !== undefined && options.fuzzy_rewrite !== null
        ? fuzzyExpansionRewrite(options.fuzzy_rewrite, options.max_expansions)
        : undefined;
      if (type === "bool_prefix" && Number(options.slop ?? 0) !== 0) {
        throw badRequest("multi_match [slop] is not allowed for [bool_prefix]");
      }
      if (options.fuzzy_transpositions !== undefined && typeof options.fuzzy_transpositions !== "boolean") {
        throw badRequest("multi_match [fuzzy_transpositions] must be a boolean");
      }
      const fuzzyTranspositions = options.fuzzy_transpositions !== false;
      const fuzzyPrefixLength = Number(options.prefix_length ?? 0);
      if (!Number.isSafeInteger(fuzzyPrefixLength) || fuzzyPrefixLength < 0) {
        throw badRequest("multi_match [prefix_length] must be a non-negative integer");
      }
      const fields = queryFieldEntries(body);
      const availableFields = mappings ? [...new Set([...sourceFieldNames(document.source), ...mappedFieldNames(mappings)])] : sourceFieldNames(document.source);
      const requestedFields = fields.length > 0
        ? fields
        : (options.default_field ? [{ field: String(options.default_field), boost: 1 }] : availableFields.map((field) => ({ field, boost: 1 })));
      const expandedFields = requestedFields.flatMap(({ field, boost }) => {
        return availableFields.filter((candidate) => globMatches(field, candidate)).map((candidate) => ({ field: candidate, boost }));
      });
      if (rawQueryTokens.length === 0) return { matched: options.zero_terms_query === "all", score: options.zero_terms_query === "all" ? 1 : 0 };
      if (type === "cross_fields") {
        const fieldTokens = expandedFields.map(({ field }) => analyzedDocumentTokens(document.source, field, resolvedAnalysisContext(context, mappings)));
        const queryPaths = uniqueTokenPaths(expandedFields.flatMap(({ field }) => queryTokenVariants(options.query, field, options, resolvedAnalysisContext(context, mappings))));
        let bestScore = 0;
        for (const queryTokens of queryPaths) {
          const fallbackMinimum = operator === "and" ? queryTokens.length : 1;
          const minimum = minimumShouldMatch(queryTokens.length, options.minimum_should_match, fallbackMinimum, 1);
          const matchedTerms = queryTokens.filter((term) => fieldTokens.some((values) => values.includes(term)));
          if (matchedTerms.length < minimum) continue;
          const score = matchedTerms.reduce((sum, term) => sum + expandedFields.reduce((fieldScore, entry, position) =>
            fieldScore + (fieldTokens[position]?.includes(term) ? termScore(entry.field, term, document, allDocuments, invertedIndex) * entry.boost : 0), 0), 0);
          bestScore = Math.max(bestScore, score);
        }
        return { matched: bestScore > 0, score: bestScore * Number(options.boost ?? 1) || (bestScore > 0 ? 1 : 0) };
      }
      const fieldResults = expandedFields.map(({ field, boost }) => {
        const actualTokens = analyzedDocumentTokens(document.source, field, resolvedAnalysisContext(context, mappings));
        const queryPaths = queryTokenVariants(options.query, field, options, resolvedAnalysisContext(context, mappings));
        let bestScore = 0;
        for (const queryTokens of queryPaths) {
          const fuzzyExpansionsByToken = queryTokens.map((term, tokenIndex) => {
            const canUseFuzziness = hasFuzziness && type !== "phrase" && type !== "phrase_prefix"
              && (type !== "bool_prefix" || tokenIndex < queryTokens.length - 1);
            const distance = canUseFuzziness ? fuzzyDistance(options.fuzziness, term) : 0;
            if (!canUseFuzziness || distance === 0) return undefined;
            return fuzzyTermExpansions(
              field,
              term,
              fuzzyRewrite ?? fuzzyExpansionRewrite(undefined, options.max_expansions),
              distance,
              fuzzyPrefixLength,
              fuzzyTranspositions,
              allDocuments,
              invertedIndex,
              resolvedAnalysisContext(context, mappings),
              document,
            );
          });
          const queryTokenMatches = queryTokens.map((term, tokenIndex) => {
            const expansions = fuzzyExpansionsByToken[tokenIndex];
            return expansions
              ? expansions.some(({ term: expandedTerm }) => actualTokens.includes(expandedTerm))
              : actualTokens.includes(term);
          });
          const matchedTokens = queryTokens.filter((_, index) => queryTokenMatches[index]);
          const fallbackMinimum = operator === "and" ? queryTokens.length : 1;
          const minimum = minimumShouldMatch(queryTokens.length, options.minimum_should_match, fallbackMinimum, 1);
          const phrasePrefixTerms = type === "phrase_prefix" && queryTokens.length > 0
            ? new Set(prefixTermExpansions(
              field,
              queryTokens.at(-1)!,
              options.max_expansions,
              allDocuments,
              invertedIndex,
              resolvedAnalysisContext(context, mappings),
              document,
            ))
            : undefined;
          let matched = false;
          let matchedCount = matchedTokens.length;
          if (type === "phrase") matched = phraseMatches(actualTokens, queryTokens, Number(options.slop ?? 0));
          else if (type === "phrase_prefix") matched = phrasePrefixMatches(actualTokens, queryTokens, Number(options.slop ?? 0), phrasePrefixTerms);
          else if (type === "bool_prefix") {
            const prefix = queryTokens.at(-1)!;
            const exactCount = queryTokenMatches.slice(0, -1).filter(Boolean).length;
            const prefixMatch = actualTokens.some((term) => term.startsWith(prefix));
            matchedCount = exactCount + Number(prefixMatch);
            matched = matchedCount >= minimum;
          } else matched = matchedCount >= minimum;
          if (!matched) continue;
          const scoreTermIndexes = type === "bool_prefix"
            ? queryTokens.map((_, index) => index).filter((index) => index < queryTokens.length - 1 && queryTokenMatches[index])
            : queryTokens.map((_, index) => index).filter((index) => queryTokenMatches[index]);
          const score = scoreTermIndexes.reduce((sum, index) => {
            const expansions = fuzzyExpansionsByToken[index];
            return sum + (expansions
              ? fuzzyExpansionScore(
                expansions,
                actualTokens,
                field,
                document,
                allDocuments,
                invertedIndex,
                fuzzyRewrite ?? fuzzyExpansionRewrite(undefined, options.max_expansions),
              )
              : termScore(field, queryTokens[index]!, document, allDocuments, invertedIndex));
          }, 0) * boost;
          bestScore = Math.max(bestScore, score || 1);
        }
        return { matched: bestScore > 0, score: bestScore };
      }).filter((result) => result.matched);
      if (fieldResults.length === 0) return { matched: false, score: 0 };
      const scores = fieldResults.map((result) => result.score);
      const best = Math.max(...scores);
      const score = type === "most_fields" ? scores.reduce((sum, value) => sum + value, 0) : best + Number(options.tie_breaker ?? 0) * (scores.reduce((sum, value) => sum + value, 0) - best);
      return { matched: true, score: score * Number(options.boost ?? 1) || 1 };
    }
    if (name === "fuzzy") {
      const fields = asObject(body);
      if (!fields) return { matched: false, score: 0 };
      let bestScore = 0;
      for (const [field, rawValue] of Object.entries(fields)) {
        if (fieldMapping(mappings, field)?.type === "semantic") {
          throw badRequest(`semantic field [${field}] does not support [fuzzy] queries`);
        }
        const options = asObject(rawValue);
        const termValue = options && "value" in options ? options.value : rawValue;
        const queryTerm = tokens(termValue)[0] ?? String(termValue ?? "").toLowerCase();
        const distanceLimit = fuzzyDistance(options?.fuzziness, queryTerm);
        const prefixLength = Number(options?.prefix_length ?? 0);
        if (!Number.isSafeInteger(prefixLength) || prefixLength < 0) {
          throw badRequest("fuzzy [prefix_length] must be a non-negative integer");
        }
        const rewrite = fuzzyExpansionRewrite(options?.rewrite, options?.max_expansions);
        const expansions = fuzzyTermExpansions(
          field,
          queryTerm,
          rewrite,
          distanceLimit,
          prefixLength,
          options?.transpositions !== false,
          allDocuments,
          invertedIndex,
          resolvedAnalysisContext(context, mappings),
          document,
        );
        const actualTerms = analyzedDocumentTokens(document.source, field, resolvedAnalysisContext(context, mappings));
        let fieldScore = fuzzyExpansionScore(
          expansions,
          actualTerms,
          field,
          document,
          allDocuments,
          invertedIndex,
          rewrite,
        );
        const values = fieldsMatching(document.source, field).flatMap((target) => flatten(fieldValue(document.source, target)));
        if (distanceLimit === 0 && values.some((value) => valuesEqual(value, termValue))) {
          fieldScore = Math.max(fieldScore, 1);
        }
        bestScore = Math.max(bestScore, fieldScore * Number(options?.boost ?? 1));
      }
      return { matched: bestScore > 0, score: bestScore || 0 };
    }
    if (name === "regexp") {
      const fields = asObject(body);
      if (!fields) return { matched: false, score: 0 };
      for (const [field, rawValue] of Object.entries(fields)) {
        if (fieldMapping(mappings, field)?.type === "semantic") {
          throw badRequest(`semantic field [${field}] does not support [regexp] queries`);
        }
        const options = asObject(rawValue);
        const pattern = String(options && "value" in options ? options.value : rawValue);
        if (options?.case_insensitive !== undefined && typeof options.case_insensitive !== "boolean") {
          throw badRequest("regexp [case_insensitive] must be a boolean");
        }
        const caseInsensitive = options?.case_insensitive === true;
        const maximumStates = Number(options?.max_determinized_states ?? 10_000);
        if (!Number.isSafeInteger(maximumStates) || maximumStates < 1) {
          throw badRequest("regexp [max_determinized_states] must be a positive integer");
        }
        const flags = queryRegexpFlags(options?.flags);
        const targetFields = /[*?]/.test(field)
          ? (mappings ? mappedFieldNames(mappings) : sourceFieldNames(document.source)).filter((target) => globMatches(field, target))
          : [field];
        const matched = targetFields.some((target) => {
          const mapping = fieldMapping(mappings, target);
          const normalized = searchTerm(pattern, mapping, context.settings);
          const expression = compileQueryLuceneRegex(caseInsensitive ? normalized.toLowerCase() : normalized, flags, maximumStates);
          const sourceValues = flatten(mappedRawValue(document.source, mappings, target, mapping, context.settings))
            .filter((value) => value !== undefined && value !== null);
          const indexedValues = mapping?.type === "text"
            ? sourceValues.flatMap((value) => indexedTokenVariants(String(value), target, context).flat())
            : sourceValues.map(String);
          return indexedValues.some((value) => expression.test(caseInsensitive ? value.toLowerCase() : value));
        });
        if (matched) {
          return { matched: true, score: Number(options?.boost ?? 1) };
        }
      }
      return { matched: false, score: 0 };
    }
    if (name === "query_string" || name === "simple_query_string") {
      const options = asObject(body) ?? {};
      const parsed = name === "simple_query_string"
        ? parseSimpleQueryString(options.query, options, context)
        : parseQueryString(options.query, options);
      const executable = name === "simple_query_string" && context.allowExpensiveQueries === false && options.lenient === true
        ? rewriteLenientSimpleQuery(parsed, context)
        : parsed;
      return matchClause(executable, document, allDocuments, invertedIndex, mappings, context);
    }
    if (name === "range") {
      const fields = asObject(body);
      if (!fields) return { matched: false, score: 0 };
      for (const [field, bounds] of Object.entries(fields)) {
        if (fieldMapping(mappings, field)?.type === "semantic") {
          throw badRequest(`semantic field [${field}] does not support [range] queries`);
        }
        const options = asObject(bounds);
        if (!options) return { matched: false, score: 0 };
        const mapping = fieldMapping(mappings, field);
        const actualValues = exactDocumentValues(document,
          flatten(mappedSourceFieldValue(document.source, mappings, field, context.settings)), mapping, sourceFieldPath(mappings, field))
          .filter((value) => value !== undefined && value !== null);
        if (actualValues.length === 0) return { matched: false, score: 0 };
        const checks: Array<[string, (comparison: number) => boolean]> = [
          ["gt", (comparison) => comparison > 0],
          ["gte", (comparison) => comparison >= 0],
          ["lt", (comparison) => comparison < 0],
          ["lte", (comparison) => comparison <= 0],
        ];
        const satisfiesBounds = (actual: unknown): boolean => checks.every(([bound, accepts]) =>
          !Object.hasOwn(options, bound) || accepts(compareMappedValues(actual, searchTerm(options[bound], mapping, context.settings), mapping, context.now, options)));
        if (!actualValues.some(satisfiesBounds)) {
          return { matched: false, score: 0 };
        }
      }
      return { matched: true, score: 1 };
    }
    if (name === "exists") {
      const field = String(asObject(body)?.field ?? "");
      if (fieldMapping(mappings, field)?.type === "semantic") {
        throw badRequest(`semantic field [${field}] does not support [exists] queries`);
      }
      const value = mappedSourceFieldValue(document.source, mappings, field, context.settings);
      return { matched: hasFieldValue(value), score: 1 };
    }
    if (name === "prefix" || name === "wildcard") {
      const fields = asObject(body);
      if (!fields) return { matched: false, score: 0 };
      for (const [field, rawPattern] of Object.entries(fields)) {
        const options = asObject(rawPattern);
        const pattern = String(options && "value" in options ? options.value : rawPattern);
        const targetFields = /[*?]/.test(field)
          ? (mappings ? mappedFieldNames(mappings) : sourceFieldNames(document.source)).filter((target) => globMatches(field, target))
          : [field];
        for (const target of targetFields) {
          if (fieldMapping(mappings, target)?.type === "semantic") {
            throw badRequest(`semantic field [${target}] does not support [${name}] queries`);
          }
        }
        const matched = targetFields.some((target) => {
          const mapping = fieldMapping(mappings, target);
          const sourceValues = flatten(mappedSourceFieldValue(document.source, mappings, target, context.settings))
            .filter((value) => value !== undefined && value !== null);
          const indexedValues = name === "prefix" && mapping?.type === "text"
            ? sourceValues.flatMap((value) => indexedTokenVariants(String(value), target, context).flat())
            : sourceValues;
          const values = indexedValues.map(String);
          if (name === "wildcard") {
            const normalized = searchPattern(pattern, mapping, context.settings);
            return values.some((value) => globMatches(normalized, value, options?.case_insensitive === true));
          }
          const normalized = searchTerm(pattern, mapping, context.settings);
          return values.some((value) => options?.case_insensitive === true
            ? value.toLowerCase().startsWith(normalized.toLowerCase())
            : value.startsWith(normalized));
        });
        if (!matched) return { matched: false, score: 0 };
      }
      return { matched: true, score: 1 };
    }
    if (name === "ids") {
      const ids = asObject(body)?.values;
      return { matched: [ids ?? []].flat().some((id) => String(id) === document.id), score: 1 };
    }
    if (name === "dis_max") {
      const options = asObject(body) ?? {};
      const queries = toClauses(options.queries);
      const results = queries.map((clause) => matchClause(clause, document, allDocuments, invertedIndex, mappings, context)).filter((result) => result.matched);
      if (results.length === 0) return { matched: false, score: 0 };
      const tieBreaker = Number(options.tie_breaker ?? 0);
      if (!Number.isFinite(tieBreaker) || tieBreaker < 0 || tieBreaker > 1) throw badRequest("dis_max tie_breaker must be between 0 and 1");
      const scores = results.map((result) => result.score);
      const best = Math.max(...scores);
      const total = scores.reduce((sum, score) => sum + score, 0);
      const innerHits = mergeInnerHits(...results.map((result) => result.inner_hits));
      const fields = mergeQueryFields(...results.map((result) => result.fields));
      return {
        matched: true,
        score: (best + tieBreaker * (total - best)) * Number(options.boost ?? 1),
        ...(innerHits ? { inner_hits: innerHits } : {}),
        ...(fields ? { fields } : {}),
      };
    }
    if (name === "boosting") {
      const options = asObject(body) ?? {};
      const positive = matchClause(options.positive, document, allDocuments, invertedIndex, mappings, context);
      if (!positive.matched) return { matched: false, score: 0 };
      const negativeBoost = Number(options.negative_boost);
      if (!Number.isFinite(negativeBoost) || negativeBoost < 0 || negativeBoost > 1) throw badRequest("boosting negative_boost must be between 0 and 1");
      const negative = matchClause(options.negative, document, allDocuments, invertedIndex, mappings, context);
      const score = positive.score * (negative.matched ? negativeBoost : 1) * Number(options.boost ?? 1);
      return {
        matched: true,
        score,
        ...(positive.inner_hits ? { inner_hits: positive.inner_hits } : {}),
        ...(positive.fields ? { fields: positive.fields } : {}),
      };
    }
    if (name === "nested") return nestedClause(body, document, allDocuments, mappings, context);
    if (name === "bool") {
      const bool = asObject(body) ?? {};
      const must = toClauses(bool.must);
      const filter = toClauses(bool.filter);
      const should = toClauses(bool.should);
      const mustNot = toClauses(bool.must_not);
      let score = 0;
      const innerHitSets: Array<Record<string, SearchInnerHits> | undefined> = [];
      const queryFieldSets: Array<Record<string, unknown[]> | undefined> = [];
      for (const clause of [...must, ...filter]) {
        const result = matchClause(clause, document, allDocuments, invertedIndex, mappings, context);
        if (!result.matched) return { matched: false, score: 0 };
        if (must.includes(clause)) score += result.score;
        innerHitSets.push(result.inner_hits);
        queryFieldSets.push(result.fields);
      }
      if (mustNot.some((clause) => matchClause(clause, document, allDocuments, invertedIndex, mappings, context).matched)) return { matched: false, score: 0 };
      const shouldMatches = should.map((clause) => matchClause(clause, document, allDocuments, invertedIndex, mappings, context)).filter((result) => result.matched);
      innerHitSets.push(...shouldMatches.map((result) => result.inner_hits));
      queryFieldSets.push(...shouldMatches.map((result) => result.fields));
      const defaultMinimum = must.length + filter.length > 0 ? 0 : should.length > 0 ? 1 : 0;
      const minimum = minimumShouldMatch(should.length, bool.minimum_should_match, defaultMinimum,
        must.length + filter.length === 0 && should.length > 0 ? 1 : 0);
      if (shouldMatches.length < minimum) return { matched: false, score: 0 };
      score += shouldMatches.reduce((sum, result) => sum + result.score, 0);
      const innerHits = mergeInnerHits(...innerHitSets);
      const fields = mergeQueryFields(...queryFieldSets);
      return {
        matched: true,
        score: score || 1,
        ...(innerHits ? { inner_hits: innerHits } : {}),
        ...(fields ? { fields } : {}),
      };
    }
    if (name === "constant_score") {
      const constant = asObject(body) ?? {};
      const result = matchClause(constant.filter, document, allDocuments, invertedIndex, mappings, context);
      return {
        matched: result.matched,
        score: Number(constant.boost ?? 1),
        ...(result.inner_hits ? { inner_hits: result.inner_hits } : {}),
        ...(result.fields ? { fields: result.fields } : {}),
      };
    }
    throw parsingError("unknown query [" + name + "]");
  }
  return { matched: false, score: 0 };
}

export function toClauses(value: unknown): unknown[] {
  if (value === undefined || value === null) return [];
  return Array.isArray(value) ? value : [value];
}

function intersect(left: Set<string>, right: Set<string>): Set<string> {
  const result = new Set<string>();
  for (const id of left) if (right.has(id)) result.add(id);
  return result;
}

function union(sets: Set<string>[]): Set<string> {
  const result = new Set<string>();
  for (const set of sets) for (const id of set) result.add(id);
  return result;
}

/** Finds the documents that may hold a value. Long values are compared as doubles here, so matches must be checked again. */
function valueCandidates(index: SearchIndexState, field: string, expected: unknown): Set<string> {
  const mapping = fieldMapping(index.metadata.mappings, field);
  const long = mapping?.type === "long" || mapping?.type === "unsigned_long";
  expected = searchTerm(expected, mapping, index.metadata.settings);
  const result = new Set<string>();
  for (const [encoded, ids] of index.invertedIndex.fields.get(field)?.exactPostings ?? []) {
    let actual: unknown;
    try { actual = JSON.parse(encoded) as unknown; } catch { continue; }
    if (mapping?.type === "date") actual = dateSourceValue(actual, mapping.format);
    if (mappedValuesEqual(actual, expected, mapping) || long && Number(actual) === Number(expected)) for (const id of ids) result.add(id);
  }
  return result;
}

/** Types of which the inverted index lists every document with a value. It holds others under the names of their parts, or not at all. */
const postedFieldTypes = new Set([
  "keyword", "wildcard", "version", "text", "match_only_text", "search_as_you_type", "token_count", "boolean", "ip", "date", "date_nanos",
  "byte", "short", "integer", "long", "unsigned_long", "half_float", "float", "double", "scaled_float", "binary", "rank_feature", "join",
]);

/** The documents with a value in a field, or undefined when only the documents themselves can tell. */
export function documentsWithField(index: SearchIndexState, mappings: Record<string, unknown>, field: string): ReadonlyMap<string, unknown> | undefined {
  const mapping = fieldMapping(mappings, field);
  if (mapping && !postedFieldTypes.has(String(mapping.type)) && mapping.type !== "semantic") return undefined;
  return index.invertedIndex.fields.get(docValueFieldPath(mappings, field))?.documents ?? new Map();
}

/** Whether a field has a value. An object without values in any of its fields does not count. */
export function hasFieldValue(value: unknown): boolean {
  if (value === undefined || value === null) return false;
  if (typeof value !== "object") return true;
  return (Array.isArray(value) ? value : Object.values(value)).some(hasFieldValue);
}

export function candidateIds(query: unknown, index: SearchIndexState, defaultK = 10): Set<string> | undefined {
  const object = asObject(query);
  if (!object) return undefined;
  const [name, body] = Object.entries(object)[0] ?? [];
  if (name === "match_all") return new Set(index.documents.keys());
  if (name === "match_none") return new Set();
  if (name === "knn") return new Set(vectorSearchCandidates([index], body, defaultK).map((candidate) => candidate.document.id));
  if (name === "ids") {
    const values = asObject(body)?.values;
    return Array.isArray(values) ? new Set(values.map(String).filter((id) => index.documents.has(id))) : new Set();
  }
  if (name === "bitmap_terms") return undefined;
  const metadataField = metadataQueryField(name ?? "", body);
  if (metadataField === "_id" && name === "terms" && Array.isArray(asObject(body)!._id)) {
    return new Set((asObject(body)!._id as unknown[]).map(String).filter((id) => index.documents.has(id)));
  }
  if (metadataField !== undefined) return new Set(index.documents.keys());
  if (name === "term" || name === "terms") {
    const fields = asObject(body);
    if (!fields) return undefined;
    let result: Set<string> | undefined;
    for (const [field, expected] of Object.entries(fields).filter(([field]) => name !== "terms" || field !== "boost")) {
      if (fieldMapping(index.metadata.mappings, field)?.type === "semantic") {
        throw badRequest(`semantic field [${field}] does not support [${name}] queries`);
      }
      if (name === "terms" && termsLookupReference(expected)) return undefined;
      const options = asObject(expected);
      if (options?.case_insensitive === true) return undefined;
      const wanted = options && "value" in options ? options.value : expected;
      const values = name === "terms" && Array.isArray(wanted) ? wanted : [wanted];
      const mapping = fieldMapping(index.metadata.mappings, field);
      if (mapping?.type === "constant_keyword") return undefined;
      if (mapping?.type === "ip") return undefined;
      if (sourceFieldPath(index.metadata.mappings, field) !== field && mapping?.type !== "text") return undefined;
      const current = union(values.map((value) => mapping?.type === "text"
        ? new Set(postingsForTerm(index.invertedIndex, field, String(value ?? "")) ?? [])
        : valueCandidates(index, field, value)));
      result = result === undefined ? current : intersect(result, current);
    }
    return result ?? new Set();
  }
  if (name === "terms_set") {
    const fields = asObject(body);
    const entries = Object.entries(fields ?? {});
    if (entries.length !== 1) return undefined;
    const [field, rawOptions] = entries[0]!;
    if (fieldMapping(index.metadata.mappings, field)?.type === "semantic") {
      throw badRequest(`semantic field [${field}] does not support [terms_set] queries`);
    }
    const options = asObject(rawOptions);
    const mapping = fieldMapping(index.metadata.mappings, field);
    const terms = options?.terms;
    if (!Array.isArray(terms) || options?.minimum_should_match_field !== undefined
      || options?.minimum_should_match_script !== undefined) return undefined;
    if (mapping?.type === "constant_keyword") return undefined;
    if (minimumShouldMatch(terms.length, options?.minimum_should_match, 1, 1) === 0) return undefined;
    return union(terms.map((term) => valueCandidates(index, field, term)));
  }
  if (name === "match_phrase") return undefined;
  if (name === "match") {
    const fields = asObject(body);
    if (!fields) return undefined;
    const fieldResults: Set<string>[] = [];
    for (const [field, rawQuery] of Object.entries(fields)) {
      const options = asObject(rawQuery);
      const mapping = fieldMapping(index.metadata.mappings, field);
      // The match itself checks typed values, and reports the ones that the field cannot hold.
      if (mapping?.type === "constant_keyword" || hasTypedEquality(mapping)) return undefined;
      if (options?.fuzziness !== undefined) return undefined;
      const queryText = options && "query" in options ? options.query : rawQuery;
      const queryPaths = queryTokenVariants(queryText, field, options ?? {}, analysisContext(index));
      const andMode = String(options?.operator ?? "or").toLowerCase() === "and";
      const alternatives = queryPaths.map((queryTokens) => {
        const postings = queryTokens.map((term) => new Set(postingsForTerm(index.invertedIndex, field, term) ?? []));
        if (postings.length === 0) return new Set<string>();
        return andMode ? postings.slice(1).reduce(intersect, postings[0]!) : union(postings);
      });
      fieldResults.push(union(alternatives));
    }
    return union(fieldResults);
  }
  if (name === "exists") {
    const field = String(asObject(body)?.field ?? "");
    const mapping = fieldMapping(index.metadata.mappings, field);
    if (mapping?.type === "constant_keyword") {
      return mapping.value === undefined ? new Set() : new Set(index.documents.keys());
    }
    const documents = documentsWithField(index, index.metadata.mappings, field);
    return documents && new Set(documents.keys());
  }
  if (name === "prefix" || name === "wildcard") {
    const fields = asObject(body);
    if (!fields) return undefined;
    let result: Set<string> | undefined;
    for (const [field, rawPattern] of Object.entries(fields)) {
      const options = asObject(rawPattern);
      const mapping = fieldMapping(index.metadata.mappings, field);
      if (/[*?]/u.test(field) || sourceFieldPath(index.metadata.mappings, field) !== field
        || mapping?.type === "constant_keyword" || mapping?.type === "text" || mapping?.normalizer !== undefined) return undefined;
      if (options?.case_insensitive === true) return undefined;
      const pattern = String(options && "value" in options ? options.value : rawPattern);
      const matches: Set<string>[] = [];
      for (const [encoded, ids] of index.invertedIndex.fields.get(field)?.exactPostings ?? []) {
        let value: unknown;
        try { value = JSON.parse(encoded) as unknown; } catch { continue; }
        const text = String(value ?? "");
        const matched = name === "prefix"
          ? text.startsWith(pattern)
          : globMatches(pattern, text);
        if (matched) matches.push(new Set(ids));
      }
      const current = union(matches);
      result = result === undefined ? current : intersect(result, current);
    }
    return result ?? new Set();
  }
  if (name === "range") {
    const fields = asObject(body);
    if (!fields) return undefined;
    let result: Set<string> | undefined;
    for (const [field, rawBounds] of Object.entries(fields)) {
      const bounds = asObject(rawBounds);
      if (!bounds) return undefined;
      if (Object.values(bounds).some((value) => typeof value === "string" && (value.startsWith("now") || value.includes("||")))) return undefined;
      const mapping = fieldMapping(index.metadata.mappings, field);
      if (mapping?.type === "constant_keyword") return undefined;
      if (sourceFieldPath(index.metadata.mappings, field) !== field) return undefined;
      const normalizedBounds = Object.fromEntries(Object.entries(bounds)
        .map(([name, value]) => [name, searchTerm(value, mapping, index.metadata.settings)]));
      const matches: Set<string>[] = [];
      for (const [encoded, ids] of index.invertedIndex.fields.get(field)?.exactPostings ?? []) {
        let value: unknown;
        try { value = JSON.parse(encoded) as unknown; } catch { continue; }
        if (mapping?.type === "date") value = dateSourceValue(value, mapping.format);
        if (typeof value === "number" && !Number.isSafeInteger(value) && (mapping?.type === "long" || mapping?.type === "unsigned_long")) {
          matches.push(new Set(ids));
          continue;
        }
        const checks: Array<[string, (comparison: number) => boolean]> = [
          ["gt", (comparison) => comparison > 0],
          ["gte", (comparison) => comparison >= 0],
          ["lt", (comparison) => comparison < 0],
          ["lte", (comparison) => comparison <= 0],
        ];
        if (value !== undefined && value !== null && checks.every(([bound, accepts]) => !Object.hasOwn(bounds, bound) || accepts(compareMappedValues(value, normalizedBounds[bound], mapping, undefined, bounds)))) {
          matches.push(new Set(ids));
        }
      }
      const current = union(matches);
      result = result === undefined ? current : intersect(result, current);
    }
    return result ?? new Set();
  }
  if (name === "bool") {
    const bool = asObject(body) ?? {};
    const must = toClauses(bool.must);
    const filter = toClauses(bool.filter);
    const should = toClauses(bool.should);
    const mustNot = toClauses(bool.must_not);
    const required = [...must, ...filter];
    const minimum = minimumShouldMatch(should.length, bool.minimum_should_match,
      required.length === 0 && should.length > 0 ? 1 : 0,
      required.length === 0 && should.length > 0 ? 1 : 0);
    let result: Set<string> | undefined;
    for (const clause of required) {
      const current = candidateIds(clause, index, defaultK);
      if (current === undefined) return undefined;
      result = result === undefined ? current : intersect(result, current);
    }
    if (minimum > 0 && should.length > 0) {
      const shouldSets = should.map((clause) => candidateIds(clause, index, defaultK));
      if (shouldSets.some((set) => set === undefined)) return undefined;
      const current = union(shouldSets as Set<string>[]);
      result = result === undefined ? current : intersect(result, current);
    }
    if (result === undefined) result = new Set(index.documents.keys());
    // Candidate sets may be supersets, so exclusions are evaluated per document.
    return result;
  }
  if (name === "constant_score") return candidateIds(asObject(body)?.filter, index, defaultK);
  return undefined;
}

function candidateDocuments(query: unknown, index: SearchIndexState, defaultK = 10): StoredDocument[] {
  const ids = candidateIds(query, index, defaultK);
  if (!ids) return [...index.documents.values()];
  return [...ids].flatMap((id) => {
    const document = index.documents.get(id);
    return document ? [document] : [];
  });
}

function vectorFieldNames(mappings: Record<string, unknown> | undefined, prefix = ""): string[] {
  if (!mappings) return [];
  const properties = asObject(mappings.properties) ?? {};
  return Object.entries(properties).flatMap(([field, rawMapping]) => {
    const mapping = asObject(rawMapping);
    if (!mapping) return [];
    const path = prefix ? `${prefix}.${field}` : field;
    return mapping.type === "dense_vector" || mapping.type === "sparse_vector" || mapping.type === "rank_vectors"
      ? [path]
      : vectorFieldNames(mapping, path);
  });
}

function rankVectorFieldNames(mappings: Record<string, unknown> | undefined, prefix = ""): string[] {
  if (!mappings) return [];
  return Object.entries(asObject(mappings.properties) ?? {}).flatMap(([field, rawMapping]) => {
    const mapping = asObject(rawMapping);
    if (!mapping) return [];
    const path = prefix ? `${prefix}.${field}` : field;
    return mapping.type === "rank_vectors" ? [path] : rankVectorFieldNames(mapping, path);
  });
}

function rankVectorFieldsForDocument(
  document: StoredDocument,
  mappings?: Record<string, unknown>,
): Record<string, RankVectorFieldValues> {
  const fields: Record<string, RankVectorFieldValues> = {};
  for (const path of rankVectorFieldNames(mappings)) {
    const mapping = fieldMapping(mappings, path);
    const rawValue = fieldValue(document.source, sourceFieldPath(mappings, path));
    const elementType = String(mapping?.element_type ?? "float") as RankVectorFieldValues["elementType"];
    const dimensions = mapping?.dims === undefined ? 0 : Number(mapping.dims);
    if (Object.hasOwn(document.rankVectorValues ?? {}, path)) {
      const stored = document.rankVectorValues?.[path];
      fields[path] = stored ?? { elementType, dimensions, vectors: [] };
      continue;
    }
    if (rawValue === undefined || rawValue === null) {
      fields[path] = { elementType, dimensions, vectors: [] };
      continue;
    }
    const values = parseRankVectorField(rawValue, elementType, dimensions || undefined);
    fields[path] = values ?? { elementType, dimensions, vectors: [] };
  }
  return fields;
}

/** Removes a field, also below lists of objects and under names that contain dots. */
function removeField(source: DocumentSource, path: string): void {
  if (Object.hasOwn(source, path)) delete source[path];
  for (let dot = path.indexOf("."); dot >= 0; dot = path.indexOf(".", dot + 1)) {
    const name = path.slice(0, dot);
    if (!Object.hasOwn(source, name)) continue;
    for (const value of flatten(source[name])) {
      const child = asObject(value);
      if (child) removeField(child, path.slice(dot + 1));
    }
  }
}

export function shouldExcludeVectorSource(settings: Record<string, unknown>): boolean {
  const flat = settings["index.mapping.exclude_source_vectors"];
  const index = asObject(settings.index);
  const mapping = asObject(index?.mapping);
  const configured = flat ?? mapping?.exclude_source_vectors;
  return configured === undefined || configured === true || configured === "true";
}

function requestedFields(value: unknown): Array<{ field: string; format?: string }> {
  const entries = Array.isArray(value) ? value : value === undefined ? [] : [value];
  return entries.flatMap((entry) => {
    if (typeof entry === "string") return [{ field: entry }];
    const object = asObject(entry);
    return object?.field === undefined ? [] : [{ field: String(object.field), ...(object.format === undefined ? {} : { format: String(object.format) }) }];
  });
}

function vectorBinaryValue(vector: number[], elementType: string): string {
  if (elementType === "byte" || elementType === "bit") return Buffer.from(vector.map((value) => value & 0xff)).toString("base64");
  if (elementType === "bfloat16") {
    const bytes = Buffer.alloc(vector.length * 2);
    vector.forEach((value, index) => bytes.writeUInt16BE(floatToBfloat16Bits(value), index * 2));
    return bytes.toString("base64");
  }
  const bytes = Buffer.alloc(vector.length * 4);
  vector.forEach((value, index) => bytes.writeFloatBE(value, index * 4));
  return bytes.toString("base64");
}

/** Formats a document date like the mapping, or like `format` when the request sets one. */
function formattedDateFieldValue(value: unknown, mappingFormat: unknown, format?: string): unknown {
  const timestamp = dateMillis(value, mappingFormat);
  if (!Number.isFinite(timestamp)) return value;
  return formatJavaDate(new Date(timestamp), (format ?? String(mappingFormat ?? "strict_date_optional_time")).split("||")[0]!.trim(), "Search API");
}

function fieldsForHit(
  source: DocumentSource,
  fieldsSelector: unknown,
  docValueSelector: unknown,
  mappings?: Record<string, unknown>,
  docValues?: Record<string, string[]>,
  inferenceFields?: StoredDocument["inferenceFields"],
  settings?: Record<string, unknown>,
  sourceNumberTokens?: StoredDocument["sourceNumberTokens"],
): Record<string, unknown[]> | undefined {
  const selectors = [
    ...requestedFields(fieldsSelector).map((selector) => ({ ...selector, docValueField: false })),
    ...requestedFields(docValueSelector).map((selector) => ({ ...selector, docValueField: true })),
  ];
  if (selectors.length === 0) return undefined;
  const available = new Set([...sourceFieldNames(source), ...mappedFieldNames(mappings)]);
  const requestsTimeSeriesId = selectors.some(({ field }) => globMatches(field, "_tsid"));
  const timeSeriesId = requestsTimeSeriesId && settings
    ? timeSeriesIdForDocument(source, mappings ?? {}, settings, sourceNumberTokens)
    : undefined;
  if (timeSeriesId !== undefined) available.add("_tsid");
  const result: Record<string, unknown[]> = {};
  const numberTokens: JsonNumberTokens = Object.create(null);
  for (const selector of selectors) {
    const matchedFields = [...available].filter((field) => globMatches(selector.field, field));
    for (const field of matchedFields) {
      if (field === "_tsid") {
        if (timeSeriesId !== undefined) result[field] = [timeSeriesId];
        continue;
      }
      const mapping = fieldMapping(mappings, field);
      const useDecodedDocValues = selector.docValueField
        && docValues !== undefined
        && mapping?.type === "keyword"
        && mapping.doc_values !== false
        && !Object.hasOwn(asObject(mappings?.runtime) ?? {}, field);
      const docValuePath = docValueFieldPath(mappings, field);
      const value = mapping?.type === "constant_keyword" || Object.hasOwn(asObject(mappings?.runtime) ?? {}, field)
        ? mappedSourceFieldValue(source, mappings, field, settings)
        : useDecodedDocValues
        ? Object.hasOwn(docValues, docValuePath) ? docValues[docValuePath] : []
        : mappedRawValue(source, mappings, field, mapping, settings);
      if (value === undefined) continue;
      if (selector.format === "chunks" && (mapping?.type === "semantic" || mapping?.type === "semantic_text")) {
        const inference = inferenceFields?.[field];
        if (!inference) continue;
        const sourceValues = flatten(fieldValue(source, sourceFieldPath(mappings, field)));
        const chunks = inference.chunks.flatMap((chunk) => {
          const sourceValue = sourceValues[chunk.valueIndex];
          if (typeof sourceValue === "string") return [sourceValue.slice(chunk.startOffset, chunk.endOffset)];
          return sourceValue === undefined || sourceValue === null ? [] : [structuredClone(sourceValue)];
        });
        if (chunks.length > 0) result[field] = chunks;
        continue;
      }
      if (mapping?.type === "dense_vector") {
        const vector = storedDenseVector(value, String(mapping.element_type ?? "float"), Number(mapping.dims));
        if (!vector) continue;
        const elementType = String(mapping.element_type ?? "float");
        result[field] = [selector.format === "binary" ? vectorBinaryValue(vector, elementType) : structuredClone(vector)];
      } else if (mapping?.type === "rank_vectors") {
        const vectors = parseRankVectorField(value, mapping.element_type, mapping.dims === undefined ? undefined : Number(mapping.dims));
        if (!vectors) continue;
        result[field] = [structuredClone(vectors.vectors)];
      } else if (!selector.docValueField && mapping?.type === "geo_shape") {
        const shapeValues = Array.isArray(value)
          && !(value.length >= 2 && value.length <= 3 && value.every((entry) => typeof entry === "number"))
          ? flatten(value) : [value];
        const geometries = shapeValues.filter((entry) => entry !== undefined && entry !== null).map((entry) => parseGeoShape(entry, {
          coerce: mapping.coerce === true,
          ignoreZ: mapping.ignore_z_value !== false,
          orientation: mapping.orientation,
        }));
        result[field] = geometries.map((geometry) => selector.format === "wkt" ? geoShapeToWkt(geometry) : geoShapeToGeoJson(geometry));
      } else if (!selector.docValueField && mapping?.type === "geo_point") {
        const points = parseGeoPoints(value, {
          coerce: mapping.ignore_malformed === true,
          ignoreMalformed: mapping.ignore_malformed === true,
          ignoreZ: mapping.ignore_z_value !== false,
        });
        result[field] = points.map((point) => {
          const geometry: GeoShapeGeometry = { type: "Point", coordinates: point };
          return selector.format === "wkt" ? geoShapeToWkt(geometry) : geoShapeToGeoJson(geometry);
        });
      } else {
        const values = flatten(value).filter((entry) => entry !== undefined && entry !== null);
        const valueTokens = sourceNumberTokens && ownValue(sourceNumberTokens, sourceFieldPath(mappings, field));
        if (valueTokens) numberTokens[field] = valueTokens;
        result[field] = values.map((entry) => mapping?.type === "date" || mapping?.type === "date_nanos" && selector.format
          ? formattedDateFieldValue(entry, mapping.format, selector.format)
          : structuredClone(entry));
      }
    }
  }
  attachExactIntegerTokens(result, numberTokens);
  return Object.keys(result).length > 0 ? result : undefined;
}

/**
 * An option of a search that reads a whole table. Its value is a set. Pages may exceed the result window, and a hit in
 * the set has the stored document as its `_source` rather than a copy, so the caller must not change that.
 */
export const wholeTable = Symbol("whole table");
export type WholeTableRequest = SearchRequest & { [wholeTable]?: WeakSet<SearchHit> };

export function sourceForHit(
  source: DocumentSource,
  selector: SearchRequest["_source"],
  mappings?: Record<string, unknown>,
  excludeVectorsByDefault = true,
  inferenceFields?: StoredDocument["inferenceFields"],
  rankVectorValues?: StoredDocument["rankVectorValues"],
  sourceNumberTokens?: StoredDocument["sourceNumberTokens"],
): DocumentSource | undefined {
  if (selector === false) return undefined;
  const patterns = (value: unknown): string[] => value === undefined ? [] : [value].flat().map(String);
  const filters = asObject(selector);
  const includes = filters ? patterns(filters.includes) : typeof selector === "boolean" ? [] : patterns(selector);
  const excludes = patterns(filters?.excludes);
  const result: DocumentSource = includes.length === 0 && excludes.length === 0
    ? cloneStoredJson(source)
    : filterSource(cloneStoredJson(source), includes, excludes);
  const excludeVectors = filters?.exclude_vectors === undefined
    ? excludeVectorsByDefault
    : filters.exclude_vectors === true;
  if (excludeVectors && mappings) for (const field of rememberedVectorFieldNames(mappings, "")) removeField(result, field);
  else {
    for (const [field, values] of Object.entries(rankVectorValues ?? {})) {
      if (fieldValue(result, field) === undefined) continue;
      setSafePathValue(result, field, values === null ? null : values.vectors, { cloneValue: structuredClone });
    }
    if (inferenceFields && Object.keys(inferenceFields).length > 0) {
      result._inference_fields = Object.fromEntries(Object.entries(inferenceFields).map(([field, inference]) => [field, {
        inference: {
          inference_id: inference.inferenceId,
          model_settings: { service: inference.service, task_type: inference.taskType },
          chunks: {
            [field]: inference.chunks.map((chunk) => ({
              start_offset: chunk.startOffset,
              end_offset: chunk.endOffset,
              embeddings: structuredClone(chunk.embeddings),
            })),
          },
        },
      }]));
    }
  }
  attachExactIntegerTokens(result, sourceNumberTokens);
  return result;
}

function highlightTerms(query: unknown, field?: string, terms = new Set<string>()): Set<string> {
  const object = asObject(query);
  if (!object) return terms;
  for (const [name, body] of Object.entries(object)) {
    if (["match", "match_phrase", "match_phrase_prefix", "match_bool_prefix", "term", "terms", "terms_set", "fuzzy"].includes(name)) {
      const fields = asObject(body) ?? {};
      for (const [queryField, rawValue] of Object.entries(fields)) {
        if (field && field !== queryField) continue;
        const options = asObject(rawValue);
        const value = options && "query" in options ? options.query : options && "terms" in options
          ? options.terms : options && "value" in options ? options.value : rawValue;
        for (const term of flatten(Array.isArray(value) ? value : [value]).flatMap(tokens)) terms.add(term);
      }
    } else if (name === "multi_match" || name === "combined_fields") {
      const options = asObject(body) ?? {};
      const fields = queryFieldEntries(body);
      const fieldMatches = !field || fields.length === 0 || fields.some(({ field: pattern }) => {
        return globMatches(pattern, field);
      });
      if (fieldMatches) for (const term of tokens(options.query)) terms.add(term);
    } else if (name === "bool") {
      const bool = asObject(body) ?? {};
      for (const key of ["must", "filter", "should"]) {
        for (const clause of toClauses(bool[key])) highlightTerms(clause, field, terms);
      }
    } else if (name === "constant_score") {
      highlightTerms(asObject(body)?.filter, field, terms);
    } else if (name === "dis_max") {
      for (const clause of toClauses(asObject(body)?.queries)) highlightTerms(clause, field, terms);
    } else if (name === "boosting") {
      highlightTerms(asObject(body)?.positive, field, terms);
    } else if (name === "nested") {
      highlightTerms(asObject(body)?.query, field, terms);
    } else if (name === "query_string" || name === "simple_query_string") {
      const options = asObject(body) ?? {};
      const parsed = name === "simple_query_string"
        ? parseSimpleQueryString(options.query, options, {})
        : parseQueryString(options.query, options);
      highlightTerms(parsed, field, terms);
    }
  }
  return terms;
}

function htmlEncode(value: string): string {
  return value.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;").replaceAll('"', "&quot;").replaceAll("'", "&#x27;");
}

function semanticQueryVectors(value: unknown, field: string, vectors: unknown[] = []): unknown[] {
  if (Array.isArray(value)) {
    for (const entry of value) semanticQueryVectors(entry, field, vectors);
    return vectors;
  }
  const object = asObject(value);
  if (!object) return vectors;
  if (object.field === field && object.query_vector !== undefined) vectors.push(object.query_vector);
  for (const [key, entry] of Object.entries(object)) {
    if (key !== "query_vector") semanticQueryVectors(entry, field, vectors);
  }
  return vectors;
}

function isMatchAllQuery(query: unknown): boolean {
  const object = asObject(query);
  return object !== undefined && Object.keys(object).length === 1 && object.match_all !== undefined;
}

function semanticHighlightForField(
  source: DocumentSource,
  field: string,
  fieldOptions: Record<string, unknown>,
  mappings: Record<string, unknown> | undefined,
  inferenceFields: StoredDocument["inferenceFields"] | undefined,
  highlightQuery: unknown,
  extraQueries: unknown[],
  hasExplicitHighlightQuery: boolean,
): string[] | undefined {
  const mapping = fieldMapping(mappings, field);
  if (mapping?.type !== "semantic" && mapping?.type !== "semantic_text") return undefined;
  const inference = inferenceFields?.[field];
  if (!inference) return undefined;
  const sourceValues = flatten(fieldValue(source, sourceFieldPath(mappings, field)));
  const candidates = inference.chunks.flatMap((chunk, position) => {
    const sourceValue = sourceValues[chunk.valueIndex];
    if (typeof sourceValue === "string") {
      return [{ position, value: sourceValue.slice(chunk.startOffset, chunk.endOffset), embedding: chunk.embeddings }];
    }
    const input = asObject(sourceValue);
    if (typeof input?.value === "string") {
      return [{ position, value: input.value, embedding: chunk.embeddings }];
    }
    return [];
  });
  if (candidates.length === 0) return undefined;

  const querySources = hasExplicitHighlightQuery
    ? [highlightQuery]
    : [highlightQuery, ...extraQueries];
  const rawVectors = querySources.flatMap((query) => semanticQueryVectors(query, field));
  const elementType = inference.elementType
    ?? String(asObject(asObject(mapping.index_options)?.dense_vector)?.element_type ?? "float");
  const queryVector = rawVectors.map((raw) => Array.isArray(raw) || typeof raw === "string"
    ? numericVector(raw, elementType)
    : sparseVector(raw)).find((vector): vector is SemanticVectorValue => vector !== undefined);
  const similarity = inference.similarity ?? (queryVector && !Array.isArray(queryVector) ? "dot_product" : "cosine");
  const dimensions = candidates.find((candidate) => Array.isArray(candidate.embedding))?.embedding.length
    ?? (Array.isArray(queryVector) ? queryVector.length : 0);
  const ranked = queryVector === undefined || isMatchAllQuery(highlightQuery)
    ? candidates
    : candidates.map((candidate) => ({
      ...candidate,
      score: semanticVectorSimilarity(
        queryVector,
        candidate.embedding,
        similarity,
        elementType,
        dimensions,
      )?.rawSimilarity ?? Number.NEGATIVE_INFINITY,
    }));
  if (queryVector !== undefined && fieldOptions.order === "score" && !isMatchAllQuery(highlightQuery)) {
    ranked.sort((left, right) => Number("score" in right ? right.score : 0) - Number("score" in left ? left.score : 0)
      || left.position - right.position);
  }
  return ranked.map(({ value }) => value);
}

function highlightForHit(
  source: DocumentSource,
  query: unknown,
  rawHighlight: unknown,
  mappings?: Record<string, unknown>,
  inferenceFields?: StoredDocument["inferenceFields"],
  extraQueries: unknown[] = [],
): Record<string, string[]> | undefined {
  const highlight = asObject(rawHighlight);
  if (!highlight) return undefined;
  const fields = asObject(highlight?.fields);
  if (!fields) return undefined;
  const globalPreTags = Array.isArray(highlight.pre_tags) ? highlight.pre_tags.map(String) : ["<em>"];
  const globalPostTags = Array.isArray(highlight.post_tags) ? highlight.post_tags.map(String) : ["</em>"];
  const result: Record<string, string[]> = {};
  for (const [field, rawOptions] of Object.entries(fields)) {
    const fieldOptions = asObject(rawOptions) ?? {};
    const explicitHighlightQuery = fieldOptions.highlight_query ?? highlight.highlight_query;
    const highlightQuery = explicitHighlightQuery ?? query;
    const mapping = fieldMapping(mappings, field);
    if (fieldOptions.type === "semantic"
      || (fieldOptions.type === undefined && (mapping?.type === "semantic" || mapping?.type === "semantic_text"))) {
      const fragments = semanticHighlightForField(
        source,
        field,
        fieldOptions,
        mappings,
        inferenceFields,
        highlightQuery,
        extraQueries,
        explicitHighlightQuery !== undefined,
      );
      if (fragments && fragments.length > 0) {
        const count = Math.max(0, Math.floor(Number(fieldOptions.number_of_fragments ?? highlight.number_of_fragments ?? 5)));
        result[field] = count === 0 ? fragments : fragments.slice(0, count);
      }
      continue;
    }
    const terms = [...highlightTerms(highlightQuery, field)].sort((left, right) => right.length - left.length);
    if (terms.length === 0 && highlight.require_field_match !== false) continue;
    const fallbackTerms = terms.length ? terms : [...highlightTerms(highlightQuery)].sort((left, right) => right.length - left.length);
    if (fallbackTerms.length === 0) continue;
    const expression = new RegExp(`(?<![\\p{L}\\p{N}_])(?:${fallbackTerms.map((term) => term.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")).join("|")})(?![\\p{L}\\p{N}_])`, "giu");
    const preTag = (Array.isArray(fieldOptions.pre_tags) ? fieldOptions.pre_tags.map(String) : globalPreTags)[0] ?? "<em>";
    const postTag = (Array.isArray(fieldOptions.post_tags) ? fieldOptions.post_tags.map(String) : globalPostTags)[0] ?? "</em>";
    const fragmentSize = Math.max(0, Math.floor(Number(fieldOptions.fragment_size ?? highlight.fragment_size ?? 100)));
    const fragmentCount = Math.max(0, Math.floor(Number(fieldOptions.number_of_fragments ?? highlight.number_of_fragments ?? 5)));
    const fragments: string[] = [];
    for (const rawValue of flatten(fieldValue(source, field))) {
      if (typeof rawValue !== "string") continue;
      const text = fieldOptions.encoder === "html" || highlight.encoder === "html" ? htmlEncode(rawValue) : rawValue;
      expression.lastIndex = 0;
      const matches = [...text.matchAll(expression)];
      if (matches.length === 0) {
        const noMatchSize = Number(fieldOptions.no_match_size ?? highlight.no_match_size ?? 0);
        if (noMatchSize > 0 && fragmentCount > 0) fragments.push(text.slice(0, noMatchSize));
        continue;
      }
      if (fragmentSize === 0 || fragmentCount === 0) {
        fragments.push(text.replace(expression, (match) => `${preTag}${match}${postTag}`));
      } else {
        for (const match of matches) {
          if (fragments.length >= fragmentCount) break;
          const start = Math.max(0, match.index! - Math.floor(fragmentSize / 2));
          const end = Math.min(text.length, start + fragmentSize);
          const snippet = text.slice(start, end).replace(expression, (matched) => `${preTag}${matched}${postTag}`);
          fragments.push(`${start > 0 ? "…" : ""}${snippet}${end < text.length ? "…" : ""}`);
        }
      }
      if (fragments.length >= fragmentCount && fragmentCount > 0) break;
    }
    if (fragments.length > 0) result[field] = fragments.slice(0, fragmentCount || undefined);
  }
  return Object.keys(result).length ? result : undefined;
}

function renderInnerHits(
  defaultName: string,
  rawDefinition: unknown,
  candidates: InnerHitCandidate[],
  query: unknown,
  mappings?: Record<string, unknown>,
  settings?: Record<string, unknown>,
): { name: string; result: SearchInnerHits } {
  const definition = asObject(rawDefinition);
  if (!definition) throw badRequest("[inner_hits] must be an object");
  const supported = new Set([
    "name", "ignore_unmapped", "from", "size", "sort", "_source", "fields", "docvalue_fields",
    "highlight", "version", "seq_no_primary_term", "track_scores",
  ]);
  const unsupported = Object.keys(definition).find((key) => !supported.has(key));
  if (unsupported) throw badRequest(`[inner_hits] does not support [${unsupported}] yet`);
  if (definition.name !== undefined && (typeof definition.name !== "string" || definition.name.length === 0)) {
    throw badRequest("[inner_hits] [name] must be a non-empty string");
  }
  for (const key of ["ignore_unmapped", "version", "seq_no_primary_term", "track_scores"] as const) {
    if (definition[key] !== undefined && typeof definition[key] !== "boolean") {
      throw badRequest(`[inner_hits] [${key}] must be a boolean`);
    }
  }
  const from = definition.from === undefined ? 0 : Number(definition.from);
  const size = definition.size === undefined ? 3 : Number(definition.size);
  if (!Number.isSafeInteger(from) || from < 0) throw badRequest("[inner_hits] [from] must be a non-negative integer");
  if (!Number.isSafeInteger(size) || size < 0) throw badRequest("[inner_hits] [size] must be a non-negative integer");
  const configuredWindow = settings ? searchIndexSetting(settings, "index.max_inner_result_window") : undefined;
  const maxWindow = configuredWindow === undefined ? 100 : Number(configuredWindow);
  if (!Number.isSafeInteger(maxWindow) || maxWindow < 1) {
    throw badRequest("index setting [index.max_inner_result_window] must be a positive integer");
  }
  if (from + size > maxWindow) {
    throw badRequest(`[inner_hits] from + size must be less than or equal to [${maxWindow}] but was [${from + size}]`);
  }
  if (definition.sort !== undefined
    && typeof definition.sort !== "string"
    && !Array.isArray(definition.sort)
    && !asObject(definition.sort)) {
    throw badRequest("[inner_hits] [sort] must be a string, object, or array");
  }
  const sorting = normalizeSort(definition.sort);
  if (sorting.length === 0) sorting.push({ field: "_score", order: "desc" });
  const sorted = candidates.map((candidate, ordinal) => {
    const searchCandidate: Candidate = {
      index: candidate.index,
      shardId: candidate.shardId,
      document: candidate.document,
      runtimeSource: candidate.querySource,
      score: candidate.score,
      sortValues: sorting.map((entry) => sortValue(entry, {
        index: candidate.index,
        shardId: candidate.shardId,
        document: candidate.document,
        runtimeSource: candidate.querySource,
        score: candidate.score,
        sortValues: [],
      }, undefined, mappings, settings, { nestedPath: "*" })),
    };
    return { candidate, searchCandidate, ordinal };
  });
  sorted.sort((left, right) => compareSortValues(left.searchCandidate.sortValues, right.searchCandidate.sortValues, sorting)
    || left.ordinal - right.ordinal);
  const selected = sorted.slice(from, from + size);
  const hits: SearchHit[] = selected.map(({ candidate, searchCandidate }) => {
    const hit: SearchHit = {
      _index: candidate.index,
      _id: candidate.document.id,
      _score: candidate.score,
    };
    attachJsonNumberTokens(hit, candidate.document.sourceNumberTokens);
    if (candidate.nested) hit._nested = candidate.nested;
    else if (candidate.document.routing !== undefined) hit._routing = candidate.document.routing;
    const source = sourceForHit(
      candidate.source,
      definition._source === undefined ? true : definition._source as SearchRequest["_source"],
      mappings,
      undefined,
      undefined,
      undefined,
      candidate.nested ? undefined : candidate.document.sourceNumberTokens,
    );
    if (source !== undefined) hit._source = source;
    const fields = fieldsForHit(candidate.querySource, definition.fields, definition.docvalue_fields, mappings, undefined, undefined, settings,
      candidate.document.sourceNumberTokens);
    if (fields) hit.fields = fields;
    const highlight = highlightForHit(candidate.querySource, query, definition.highlight);
    if (highlight) hit.highlight = highlight;
    if (definition.version === true) hit._version = candidate.document.version;
    if (definition.seq_no_primary_term === true) {
      hit._seq_no = candidate.document.seqNo;
      hit._primary_term = candidate.document.primaryTerm;
    }
    if (definition.sort !== undefined) hit.sort = searchCandidate.sortValues.map(displayedSortValue);
    if (candidate.inner_hits) hit.inner_hits = candidate.inner_hits;
    return hit;
  });
  return {
    name: String(definition.name ?? defaultName),
    result: {
      hits: {
        total: { value: candidates.length, relation: "eq" },
        max_score: candidates.length > 0 ? maximumNumber(candidates.map(({ score }) => score)) : null,
        hits,
      },
    },
  };
}

interface SearchSortField {
  field: string;
  order: "asc" | "desc";
  missing?: unknown;
  mode?: string;
  unmappedType?: unknown;
  nested?: Record<string, unknown>;
  script?: { source: unknown; type: string };
  /** Set when the sorted field holds addresses, which are ordered by their value. */
  ip?: boolean;
  /** Set for a `long` field, whose values can be numbers and strings of digits. */
  long?: boolean;
  dateNanos?: boolean;
  geoDistance?: { field: string; points: GeoPoint[]; metersPerUnit: number; distanceType: string; ignoreUnmapped: boolean };
}

const geoDistanceSortOptions = new Set(["order", "unit", "mode", "distance_type", "ignore_unmapped", "nested", "validation_method"]);

function geoDistanceSort(options: Record<string, unknown>): NonNullable<SearchSortField["geoDistance"]> {
  const targets = Object.entries(options).filter(([name]) => !geoDistanceSortOptions.has(name));
  if (targets.length !== 1) throw badRequest("Trying to reset fieldName, geo distance sort requires exactly one [field]");
  const [field, location] = targets[0]!;
  try {
    return {
      field,
      points: parseGeoPoints(location),
      metersPerUnit: parseDistanceMeters(`1${String(options.unit ?? "m")}`),
      distanceType: String(options.distance_type ?? "arc"),
      ignoreUnmapped: options.ignore_unmapped === true,
    };
  } catch (error) {
    throw badRequest(error instanceof Error ? error.message : String(error));
  }
}

/** Parse the instant once per candidate, keeping the original cursor for the next request. */
class DateNanosSortKey {
  constructor(readonly source: unknown, readonly instant: bigint) {}
}

function dateNanosSortKey(value: unknown): unknown {
  const instant = dateFeatureValueNanos(value);
  return instant === undefined ? value : new DateNanosSortKey(value, instant);
}

function compareSortKeys(left: unknown, right: unknown): number {
  if (left instanceof DateNanosSortKey && right instanceof DateNanosSortKey) {
    return left.instant < right.instant ? -1 : left.instant > right.instant ? 1 : 0;
  }
  return compareValues(left instanceof DateNanosSortKey ? left.source : left, right instanceof DateNanosSortKey ? right.source : right);
}

/** JSON has no infinity, so the distance of a document without a location is written as text. */
function displayedSortValue(value: unknown): unknown {
  if (value instanceof DateNanosSortKey) return value.source;
  return value === Number.POSITIVE_INFINITY ? "Infinity" : value;
}

function normalizeSort(sort: unknown): SearchSortField[] {
  const entries = Array.isArray(sort) ? sort : sort === undefined ? [] : [sort];
  return entries.flatMap((entry) => {
    if (typeof entry === "string") return [{ field: entry, order: entry === "_score" ? "desc" as const : "asc" as const }];
    const object = asObject(entry);
    if (!object) return [];
    return Object.entries(object).map(([field, order]) => {
      const options = asObject(order);
      const requestedOrder = options?.order ?? (typeof order === "string" ? order : undefined);
      const fallbackOrder = field === "_score" ? "desc" : "asc";
      const normalizedOrder = requestedOrder === undefined ? fallbackOrder : String(requestedOrder).toLowerCase();
      return {
        field,
        order: normalizedOrder === "asc" ? "asc" as const : "desc" as const,
        ...(options && Object.hasOwn(options, "missing") ? { missing: options.missing } : {}),
        ...(typeof options?.mode === "string" ? { mode: options.mode } : {}),
        ...(options?.unmapped_type === undefined ? {} : { unmappedType: options.unmapped_type }),
        ...(asObject(options?.nested) ? { nested: asObject(options!.nested)! } : {}),
        ...(field === "_script" && options ? { script: { source: options.script, type: String(options.type ?? "") } } : {}),
        ...(field === "_geo_distance" && options ? { geoDistance: geoDistanceSort(options) } : {}),
      };
    });
  });
}

/** Tells values apart like `aggregationValueKey`, but uses most strings and numbers as they are. */
function aggregationMapKey(value: unknown): unknown {
  return typeof value === "string" && value.charCodeAt(0) !== 0 || typeof value === "number" && Number.isFinite(value)
    ? value : `\u0000${aggregationValueKey(value)}`;
}

function uniqueValues(values: unknown[]): unknown[] {
  if (values.length < 2) return [...values];
  const seen = new Set<string>();
  return values.filter((value) => {
    const key = aggregationValueKey(value);
    if (seen.has(key)) return false;
    seen.add(key);
    return true;
  });
}

function aggregationValueKey(value: unknown): string {
  if (value === null) return "null";
  if (value === undefined) return "undefined";
  if (typeof value === "bigint") return `bigint:${value}`;
  if (typeof value === "string") return `string:${JSON.stringify(value)}`;
  if (typeof value === "number") return `number:${JSON.stringify(value) ?? String(value)}`;
  if (typeof value === "boolean") return `boolean:${value}`;
  if (Array.isArray(value)) return `array:[${value.map(aggregationValueKey).join(",")}]`;
  if (value instanceof Date) return `date:${value.toISOString()}`;
  const object = asObject(value);
  if (object) {
    return `object:{${Object.entries(object).map(([key, entry]) => `${JSON.stringify(key)}=${aggregationValueKey(entry)}`).join(",")}}`;
  }
  return `${typeof value}:${String(value)}`;
}

type AggregationFieldValueResolver = (document: StoredDocument, field: string) => unknown;

interface PercentileAggregationMethod {
  method: "tdigest" | "hdr";
  compression: number;
  significantDigits: number;
}

function percentileAggregationMethod(
  options: Record<string, unknown>,
  aggregationName: string,
  aggregationType: "median_absolute_deviation" | "percentiles" | "percentile_ranks",
): PercentileAggregationMethod {
  if (aggregationType === "median_absolute_deviation") {
    if (options.hdr !== undefined || options.tdigest !== undefined) {
      throw badRequest(`[${aggregationType}] aggregation [${aggregationName}] does not support [hdr] or [tdigest] options`);
    }
    const compression = options.compression ?? 1000;
    if (typeof compression !== "number" || !Number.isFinite(compression) || compression <= 0) {
      throw badRequest(`[${aggregationType}] aggregation [${aggregationName}] [compression] must be greater than 0`);
    }
    return { method: "tdigest", compression, significantDigits: 3 };
  }

  if (options.hdr !== undefined && options.tdigest !== undefined) {
    throw badRequest(`[${aggregationType}] aggregation [${aggregationName}] cannot use both [hdr] and [tdigest]`);
  }
  if (options.hdr !== undefined) {
    const hdr = asObject(options.hdr);
    if (!hdr) throw badRequest(`[${aggregationType}] aggregation [${aggregationName}] [hdr] must be an object`);
    const significantDigits = hdr.number_of_significant_value_digits ?? 3;
    if (typeof significantDigits !== "number" || !Number.isInteger(significantDigits) || significantDigits < 0 || significantDigits > 5) {
      throw badRequest(`[${aggregationType}] aggregation [${aggregationName}] [number_of_significant_value_digits] must be an integer between 0 and 5`);
    }
    return { method: "hdr", compression: 100, significantDigits };
  }

  const tdigest = options.tdigest === undefined ? undefined : asObject(options.tdigest);
  if (options.tdigest !== undefined && !tdigest) {
    throw badRequest(`[${aggregationType}] aggregation [${aggregationName}] [tdigest] must be an object`);
  }
  const compression = tdigest?.compression ?? 100;
  if (typeof compression !== "number" || !Number.isFinite(compression) || compression < 0) {
    throw badRequest(`[${aggregationType}] aggregation [${aggregationName}] [compression] must be greater than or equal to 0`);
  }
  return { method: "tdigest", compression, significantDigits: 3 };
}

function percentileAggregationPercents(options: Record<string, unknown>, aggregationName: string): number[] {
  const rawPercents = options.percents ?? [1, 5, 25, 50, 75, 95, 99];
  if (!Array.isArray(rawPercents) || rawPercents.some((percent) => typeof percent !== "number" || !Number.isFinite(percent) || percent < 0 || percent > 100)) {
    throw badRequest(`[percentiles] aggregation [${aggregationName}] [percents] must contain numbers between 0 and 100`);
  }
  return rawPercents;
}

function percentileAggregationTargets(options: Record<string, unknown>, aggregationName: string): number[] {
  const rawTargets = options.values ?? [];
  if (!Array.isArray(rawTargets) || rawTargets.some((value) => typeof value !== "number" || !Number.isFinite(value))) {
    throw badRequest(`[percentile_ranks] aggregation [${aggregationName}] [values] must contain finite numbers`);
  }
  return rawTargets;
}

function percentileAggregationResult(
  values: Record<string, number | null>,
  percents: number[],
  options: Record<string, unknown>,
  aggregationName: string,
): Record<string, unknown> {
  if (options.keyed !== undefined && typeof options.keyed !== "boolean") {
    throw badRequest(`[percentiles] aggregation [${aggregationName}] [keyed] must be a boolean`);
  }
  return {
    values: options.keyed === false
      ? percents.map((key) => ({ key, value: values[String(key)] ?? null }))
      : Object.fromEntries(percents.map((key) => [percentileKey(key), values[String(key)] ?? null])),
  };
}

function percentileAggregationTDigestStates(partials: Record<string, unknown>[], compression: number): TDigestState[] {
  return partials.flatMap((partial) => {
    const state = asObject(partial[internalShardAggregationStateKey]);
    const tdigest = asObject(state?.tdigest);
    const centroids = Array.isArray(tdigest?.centroids)
      ? tdigest.centroids.flatMap((raw) => {
        const centroid = asObject(raw);
        return centroid && typeof centroid.mean === "number" && Number.isFinite(centroid.mean)
          && typeof centroid.count === "number" && Number.isSafeInteger(centroid.count) && centroid.count > 0
          ? [{ mean: centroid.mean, count: centroid.count }]
          : [];
      })
      : [];
    if (tdigest && typeof tdigest.count === "number" && Number.isSafeInteger(tdigest.count)
      && (tdigest.min === null || typeof tdigest.min === "number")
      && (tdigest.max === null || typeof tdigest.max === "number")) {
      return [{
        centroids,
        count: tdigest.count,
        min: tdigest.min as number | null,
        max: tdigest.max as number | null,
      }];
    }
    const values = Array.isArray(state?.values) ? state.values.map(Number).filter(Number.isFinite) : [];
    return values.length > 0 ? [createTDigestState(values, compression)] : [];
  });
}

function percentileAggregationHDRStates(partials: Record<string, unknown>[], significantDigits: number): HDRBucket[][] {
  return partials.flatMap((partial) => {
    const state = asObject(partial[internalShardAggregationStateKey]);
    const buckets = Array.isArray(state?.hdr_buckets)
      ? state.hdr_buckets.flatMap((raw) => {
        const bucket = asObject(raw);
        return bucket && typeof bucket.lower === "number" && Number.isFinite(bucket.lower)
          && typeof bucket.upper === "number" && Number.isFinite(bucket.upper)
          && typeof bucket.count === "number" && Number.isSafeInteger(bucket.count) && bucket.count > 0
          ? [{ lower: bucket.lower, upper: bucket.upper, count: bucket.count }]
          : [];
      })
      : undefined;
    if (buckets) return [buckets];
    const values = Array.isArray(state?.values) ? state.values.map(Number).filter(Number.isFinite) : [];
    return values.length > 0 ? [createHDRBuckets(values, significantDigits)] : [];
  });
}

interface NestedAggregationDocumentScope {
  root: StoredDocument;
  path: string;
  identity: NestedSearchHitIdentity;
  source: DocumentSource;
  ancestors: Map<string, StoredDocument>;
  mappings?: Record<string, unknown>;
}

/** Field types whose values an aggregation reads from the source as they are, or as a timestamp. */
const plainAggregationTypes = new Set(["long", "integer", "short", "byte", "double", "float", "half_float", "scaled_float", "keyword", "boolean", "ip", "date"]);

/** What an aggregation knows about each document, such as its mappings. */
export interface DocumentValues<Value> {
  get(document: StoredDocument): Value | undefined;
  set(document: StoredDocument, value: Value): unknown;
}

/** Holds one value for all documents of a search that reads a single index, and only the exceptions one by one. */
class SharedDocumentValues<Value> implements DocumentValues<Value> {
  readonly #shared: Value;
  #exceptions: WeakMap<StoredDocument, Value> | undefined;

  constructor(shared: Value) {
    this.#shared = shared;
  }

  get(document: StoredDocument): Value {
    return this.#exceptions?.get(document) ?? this.#shared;
  }

  set(document: StoredDocument, value: Value): void {
    if (value !== this.#shared || this.#exceptions?.has(document)) (this.#exceptions ??= new WeakMap()).set(document, value);
  }
}

interface AggregationExecutionScope {
  maxBuckets?: number | undefined;
  nestedScopes: WeakMap<StoredDocument, NestedAggregationDocumentScope>;
  nestedDocumentsByRoot: WeakMap<StoredDocument, Map<string, StoredDocument>>;
  mappingsByDocument?: DocumentValues<Record<string, unknown>>;
  mappingsByIndex?: ReadonlyMap<string, Record<string, unknown>>;
  indexByDocument?: DocumentValues<string>;
  settingsByIndex?: ReadonlyMap<string, Record<string, unknown>>;
  contextsByIndex?: ReadonlyMap<string, SynonymAnalysisContext>;
  /** The score that each document has in the query. */
  scores?: Pick<DocumentValues<number>, "get">;
  query?: unknown;
  /** Aggregation types and fields that `requireAggregatableFields` has accepted. */
  checkedFields?: Set<string>;
}

export interface AggregationDocumentContext {
  maxBuckets?: number | undefined;
  mappingsByDocument?: DocumentValues<Record<string, unknown>>;
  mappingsByIndex?: ReadonlyMap<string, Record<string, unknown>>;
  indexByDocument?: DocumentValues<string>;
  settingsByIndex?: ReadonlyMap<string, Record<string, unknown>>;
  storedScripts?: ReadonlyMap<string, StoredScriptDefinition>;
}

function nestedIdentitySegments(identity: NestedSearchHitIdentity | undefined): Array<[string, number]> {
  if (!identity) return [];
  return [[identity.field, identity.offset], ...nestedIdentitySegments(identity._nested)];
}

function nestedIdentityKey(identity: NestedSearchHitIdentity): string {
  return nestedIdentitySegments(identity).map((segment) => JSON.stringify(segment)).join("\u0001");
}

function nestedIdentityHasPrefix(identity: NestedSearchHitIdentity, prefix: NestedSearchHitIdentity): boolean {
  const identitySegments = nestedIdentitySegments(identity);
  const prefixSegments = nestedIdentitySegments(prefix);
  return prefixSegments.length <= identitySegments.length
    && prefixSegments.every(([field, offset], position) => {
      const segment = identitySegments[position];
      return segment !== undefined && segment[0] === field && segment[1] === offset;
    });
}

function nestedAggregationDocument(
  root: StoredDocument,
  path: string,
  candidate: NestedCandidate,
  executionScope: AggregationExecutionScope,
  mappings?: Record<string, unknown>,
): StoredDocument {
  let rootCache = executionScope.nestedDocumentsByRoot.get(root);
  if (!rootCache) {
    rootCache = new Map();
    executionScope.nestedDocumentsByRoot.set(root, rootCache);
  }
  const cacheKey = `${path}\u0000${nestedIdentityKey(candidate.identity)}`;
  const cached = rootCache.get(cacheKey);
  if (cached) return cached;

  const document: StoredDocument = { ...root, source: candidate.querySource };
  rootCache.set(cacheKey, document);
  const scope: NestedAggregationDocumentScope = {
    root,
    path,
    identity: candidate.identity,
    source: candidate.source,
    ancestors: new Map(),
    ...(mappings ? { mappings } : {}),
  };
  executionScope.nestedScopes.set(document, scope);
  if (mappings) executionScope.mappingsByDocument?.set(document, mappings);

  const pathSegments = path.split(".");
  const prefix: string[] = [];
  for (const segment of pathSegments.slice(0, -1)) {
    prefix.push(segment);
    const ancestorPath = prefix.join(".");
    if (fieldMapping(mappings, ancestorPath)?.type !== "nested") continue;
    const ancestorCandidate = nestedCandidates(root, ancestorPath, mappings)
      .find((entry) => nestedIdentityHasPrefix(candidate.identity, entry.identity));
    if (!ancestorCandidate) continue;
    const ancestorDocument = nestedAggregationDocument(root, ancestorPath, ancestorCandidate, executionScope, mappings);
    scope.ancestors.set(ancestorPath, ancestorDocument);
  }
  return document;
}

function aggregationMappingsForDocument(
  document: StoredDocument,
  executionScope: AggregationExecutionScope,
): Record<string, unknown> | undefined {
  const direct = executionScope.mappingsByDocument?.get(document);
  if (direct) return direct;
  const nestedScope = executionScope.nestedScopes.get(document);
  return nestedScope?.mappings ?? (nestedScope ? executionScope.mappingsByDocument?.get(nestedScope.root) : undefined);
}

interface GeoBoundsState {
  top: number | null;
  bottom: number | null;
  pos_left: number | null;
  pos_right: number | null;
  neg_left: number | null;
  neg_right: number | null;
}

function emptyGeoBoundsState(): GeoBoundsState {
  return { top: null, bottom: null, pos_left: null, pos_right: null, neg_left: null, neg_right: null };
}

function addGeoBoundsPoint(state: GeoBoundsState, point: GeoPoint): void {
  state.top = state.top === null ? point.lat : Math.max(state.top, point.lat);
  state.bottom = state.bottom === null ? point.lat : Math.min(state.bottom, point.lat);
  if (point.lon >= 0) {
    state.pos_left = state.pos_left === null ? point.lon : Math.min(state.pos_left, point.lon);
    state.pos_right = state.pos_right === null ? point.lon : Math.max(state.pos_right, point.lon);
  } else {
    state.neg_left = state.neg_left === null ? point.lon : Math.min(state.neg_left, point.lon);
    state.neg_right = state.neg_right === null ? point.lon : Math.max(state.neg_right, point.lon);
  }
}

function mergeGeoBoundsState(target: GeoBoundsState, source: Partial<GeoBoundsState>): void {
  if (typeof source.top === "number" && Number.isFinite(source.top)) {
    target.top = target.top === null ? source.top : Math.max(target.top, source.top);
  }
  if (typeof source.bottom === "number" && Number.isFinite(source.bottom)) {
    target.bottom = target.bottom === null ? source.bottom : Math.min(target.bottom, source.bottom);
  }
  for (const key of ["pos_left", "neg_left"] as const) {
    const value = source[key];
    if (typeof value === "number" && Number.isFinite(value)) {
      target[key] = target[key] === null ? value : Math.min(target[key]!, value);
    }
  }
  for (const key of ["pos_right", "neg_right"] as const) {
    const value = source[key];
    if (typeof value === "number" && Number.isFinite(value)) {
      target[key] = target[key] === null ? value : Math.max(target[key]!, value);
    }
  }
}

function geoBoundsResult(state: GeoBoundsState, wrapLongitude: boolean): { bounds: Record<string, unknown> | null } {
  if (state.top === null || state.bottom === null) return { bounds: null };
  let left: number;
  let right: number;
  if (state.pos_left === null) {
    left = state.neg_left!;
    right = state.neg_right!;
  } else if (state.neg_left === null) {
    left = state.pos_left;
    right = state.pos_right!;
  } else if (wrapLongitude) {
    const unwrappedWidth = state.pos_right! - state.neg_left;
    const wrappedWidth = (180 - state.pos_left) - (-180 - state.neg_right!);
    if (unwrappedWidth <= wrappedWidth) {
      left = state.neg_left;
      right = state.pos_right!;
    } else {
      left = state.pos_left;
      right = state.neg_right!;
    }
  } else {
    left = state.neg_left;
    right = state.pos_right!;
  }
  return {
    bounds: {
      top_left: { lat: state.top, lon: left },
      bottom_right: { lat: state.bottom, lon: right },
    },
  };
}

function geoBoundsMappings(
  field: string,
  documents: StoredDocument[],
  executionScope: AggregationExecutionScope,
): Array<{ mappings: Record<string, unknown>; mapping: Record<string, unknown> }> {
  const mappingSets = new Set<Record<string, unknown>>(executionScope.mappingsByIndex?.values() ?? []);
  for (const document of documents) {
    const mappings = aggregationMappingsForDocument(document, executionScope);
    if (mappings) mappingSets.add(mappings);
  }
  const fields: Array<{ mappings: Record<string, unknown>; mapping: Record<string, unknown> }> = [];
  for (const mappings of mappingSets) {
    const mapping = fieldMapping(mappings, field);
    if (!mapping) continue;
    if (mapping.type !== "geo_point" && mapping.type !== "geo_shape") {
      throw badRequest(`field [${field}] of type [${String(mapping.type ?? "object")}] is not supported for [geo_bounds] aggregation`);
    }
    if (mapping.doc_values === false) {
      throw badRequest(`field [${field}] does not have doc values required for [geo_bounds] aggregation`);
    }
    fields.push({ mappings, mapping });
  }
  return fields;
}

function geoBoundsPointsForValue(value: unknown, mapping: Record<string, unknown> | undefined): GeoPoint[] {
  if (mapping?.type === "geo_point") {
    return parseGeoPoints(value, {
      coerce: mapping.ignore_malformed === true,
      ignoreMalformed: mapping.ignore_malformed === true,
      ignoreZ: mapping.ignore_z_value !== false,
    });
  }
  if (mapping?.type === "geo_shape") {
    return geoShapePoints(parseGeoShape(value, {
      coerce: mapping.coerce === true,
      ignoreZ: mapping.ignore_z_value !== false,
      orientation: mapping.orientation,
    }));
  }
  return parseGeoPoints(value);
}

type GeoCentroidDimension = 0 | 1 | 2;

interface GeoCentroidAccumulator {
  dimension: GeoCentroidDimension | null;
  count: number;
  weightedLatitude: CompensatedSumState;
  weightedLongitude: CompensatedSumState;
  weight: CompensatedSumState;
}

function emptyGeoCentroidAccumulator(): GeoCentroidAccumulator {
  return {
    dimension: null,
    count: 0,
    weightedLatitude: { sum: 0, compensation: 0 },
    weightedLongitude: { sum: 0, compensation: 0 },
    weight: { sum: 0, compensation: 0 },
  };
}

function addGeoCentroidValue(
  state: GeoCentroidAccumulator,
  dimension: GeoCentroidDimension,
  latitude: number,
  longitude: number,
  weight: number,
  count = 1,
): void {
  if (!Number.isFinite(latitude) || !Number.isFinite(longitude) || !Number.isFinite(weight) || weight <= 0 || count <= 0) return;
  if (state.dimension !== null && dimension < state.dimension) return;
  if (state.dimension === null || dimension > state.dimension) {
    state.dimension = dimension;
    state.count = 0;
    state.weightedLatitude = { sum: 0, compensation: 0 };
    state.weightedLongitude = { sum: 0, compensation: 0 };
    state.weight = { sum: 0, compensation: 0 };
  }
  addCompensatedSum(state.weightedLatitude, latitude * weight);
  addCompensatedSum(state.weightedLongitude, longitude * weight);
  addCompensatedSum(state.weight, weight);
  state.count += count;
}

function mergeGeoCentroidState(state: GeoCentroidAccumulator, source: Record<string, unknown>): void {
  const dimension = source.dimension;
  const count = finiteNumber(source.count);
  const weight = finiteNumber(source.weight);
  const latitude = finiteNumber(source.weighted_latitude);
  const longitude = finiteNumber(source.weighted_longitude);
  if ((dimension !== 0 && dimension !== 1 && dimension !== 2) || count <= 0 || weight <= 0) return;
  if (state.dimension !== null && dimension < state.dimension) return;
  if (state.dimension === null || dimension > state.dimension) {
    state.dimension = dimension;
    state.count = 0;
    state.weightedLatitude = { sum: 0, compensation: 0 };
    state.weightedLongitude = { sum: 0, compensation: 0 };
    state.weight = { sum: 0, compensation: 0 };
  }
  addCompensatedSum(state.weightedLatitude, latitude);
  addCompensatedSum(state.weightedLongitude, longitude);
  addCompensatedSum(state.weight, weight);
  state.count += count;
}

function geoCentroidResult(state: GeoCentroidAccumulator): Record<string, unknown> {
  if (state.count === 0 || state.weight.sum <= 0) return { count: 0 };
  return {
    location: {
      lat: state.weightedLatitude.sum / state.weight.sum,
      lon: state.weightedLongitude.sum / state.weight.sum,
    },
    count: state.count,
  };
}

function geoCentroidMappings(
  field: string,
  documents: StoredDocument[],
  executionScope: AggregationExecutionScope,
): Array<{ mappings: Record<string, unknown>; mapping: Record<string, unknown> }> {
  const mappingSets = new Set<Record<string, unknown>>(executionScope.mappingsByIndex?.values() ?? []);
  for (const document of documents) {
    const mappings = aggregationMappingsForDocument(document, executionScope);
    if (mappings) mappingSets.add(mappings);
  }
  const fields: Array<{ mappings: Record<string, unknown>; mapping: Record<string, unknown> }> = [];
  for (const mappings of mappingSets) {
    const mapping = fieldMapping(mappings, field);
    if (!mapping) continue;
    if (mapping.type !== "geo_point" && mapping.type !== "geo_shape") {
      throw badRequest(`field [${field}] of type [${String(mapping.type ?? "object")}] is not supported for [geo_centroid] aggregation`);
    }
    if (mapping.doc_values === false) {
      throw badRequest(`field [${field}] does not have doc values required for [geo_centroid] aggregation`);
    }
    fields.push({ mappings, mapping });
  }
  return fields;
}

function addGeoCentroidFieldValue(
  state: GeoCentroidAccumulator,
  value: unknown,
  mapping: Record<string, unknown> | undefined,
): void {
  if (mapping?.type === "geo_point") {
    const points = parseGeoPoints(value, {
      coerce: mapping.ignore_malformed === true,
      ignoreMalformed: mapping.ignore_malformed === true,
      ignoreZ: mapping.ignore_z_value !== false,
    });
    for (const point of points) {
      const docValuePoint = esqlQuantizeSpatialPoint(point, false);
      addGeoCentroidValue(state, 0, docValuePoint.lat, docValuePoint.lon, 1);
    }
    return;
  }
  if (mapping?.type === "geo_shape") {
    const visit = (shapeValue: unknown): void => {
      if (Array.isArray(shapeValue) && !(shapeValue.length >= 2 && shapeValue.length <= 3
        && shapeValue.every((entry) => typeof entry === "number"))) {
        for (const child of shapeValue) visit(child);
        return;
      }
      const geometry = parseGeoShape(shapeValue, {
        coerce: mapping.coerce === true,
        ignoreZ: mapping.ignore_z_value !== false,
        orientation: mapping.orientation,
      });
      const term = esqlShapeCentroidTerm(geometry, false);
      if (term) addGeoCentroidValue(state, term.dimension, term.y, term.x, term.weight);
    };
    visit(value);
    return;
  }
  for (const point of parseGeoPoints(value)) addGeoCentroidValue(state, 0, point.lat, point.lon, 1);
}

function roaringBitmapAggregationFieldWidth(
  field: string,
  documents: StoredDocument[],
  executionScope: AggregationExecutionScope,
): RoaringBitmapWidth | undefined {
  const mappings = new Set<Record<string, unknown>>(executionScope.mappingsByIndex?.values() ?? []);
  for (const document of documents) {
    const documentMappings = aggregationMappingsForDocument(document, executionScope);
    if (documentMappings) mappings.add(documentMappings);
  }
  const widths = new Set<RoaringBitmapWidth>();
  for (const mappingSet of mappings) {
    if (Object.hasOwn(asObject(mappingSet.runtime) ?? {}, field)) {
      throw badRequest(`[roaring_bitmap] aggregation does not support runtime field [${field}]`);
    }
    const mapping = fieldMapping(mappingSet, field);
    if (!mapping) continue;
    if (mapping.type !== "integer" && mapping.type !== "long") {
      throw badRequest(`[roaring_bitmap] aggregation is not supported on field [${field}]: only supported on [integer] and [long] fields`);
    }
    widths.add(mapping.type);
  }
  if (widths.size > 1) {
    throw badRequest(`[roaring_bitmap] aggregation field [${field}] must have the same type on all searched indices`);
  }
  return widths.values().next().value as RoaringBitmapWidth | undefined;
}

function roaringBitmapAggregationInteger(value: unknown, width: RoaringBitmapWidth, field: string): bigint {
  const integer = integerForRoaringBitmap(value);
  const maximum = width === "integer" ? 2_147_483_647n : 9_223_372_036_854_775_807n;
  if (integer === undefined) {
    throw badRequest(`[roaring_bitmap] aggregation field [${field}] must contain integer values`);
  }
  if (integer < 0n || integer > maximum) {
    throw badRequest(width === "integer"
      ? `[roaring_bitmap] aggregation field [${field}] only supports non-negative values (0 to 2147483647)`
      : `[roaring_bitmap] aggregation field [${field}] only supports non-negative values (0 to 9223372036854775807)`);
  }
  return integer;
}

function aggregationIndexForDocument(
  document: StoredDocument,
  executionScope: AggregationExecutionScope,
): string | undefined {
  const direct = executionScope.indexByDocument?.get(document);
  if (direct) return direct;
  const nestedScope = executionScope.nestedScopes.get(document);
  return nestedScope ? executionScope.indexByDocument?.get(nestedScope.root) : undefined;
}

function aggregationScriptContextForDocument(
  document: StoredDocument,
  executionScope: AggregationExecutionScope,
  context: SynonymAnalysisContext,
): SynonymAnalysisContext {
  const mappings = aggregationMappingsForDocument(document, executionScope);
  const indexName = aggregationIndexForDocument(document, executionScope);
  const settings = indexName ? executionScope.settingsByIndex?.get(indexName) : undefined;
  return {
    ...context,
    ...(mappings === undefined ? {} : { mappings }),
    ...(settings === undefined ? {} : { settings }),
  };
}

function valuesForField(
  documents: StoredDocument[],
  field: string,
  resolveFieldValue: AggregationFieldValueResolver = (document, name) => fieldValue(document.source, name),
): unknown[] {
  const values: unknown[] = [];
  for (const document of documents) {
    const value = resolveFieldValue(document, field);
    if (Array.isArray(value)) for (const entry of flatten(value)) values.push(entry);
    else values.push(value);
  }
  return values;
}

function numericValues(
  documents: StoredDocument[],
  field: string,
  resolveFieldValue?: AggregationFieldValueResolver,
): number[] {
  return valuesForField(documents, field, resolveFieldValue).map(Number).filter(Number.isFinite);
}

function aggregationNumericValues(
  options: Record<string, unknown>,
  documents: StoredDocument[],
  field: string,
  context: SynonymAnalysisContext,
  resolveFieldValue: AggregationFieldValueResolver,
  executionScope: AggregationExecutionScope,
): number[] {
  if (options.script === undefined) return numericValues(documents, field, resolveFieldValue);
  return documents.flatMap((document) => {
    const scriptContext = aggregationScriptContextForDocument(document, executionScope, context);
    const result = runQueryScript(options.script, "aggs", document, scriptContext);
    return flatten(result)
      .filter((value) => value !== undefined && value !== null)
      .map(Number)
      .filter(Number.isFinite);
  });
}

interface CompensatedSumState {
  sum: number;
  compensation: number;
}

function addCompensatedSum(state: CompensatedSumState, value: number): void {
  const adjustedValue = value - state.compensation;
  const nextSum = state.sum + adjustedValue;
  state.compensation = (nextSum - state.sum) - adjustedValue;
  state.sum = nextSum;
}

function compensatedSum(values: Iterable<number>): number {
  const state: CompensatedSumState = { sum: 0, compensation: 0 };
  for (const value of values) addCompensatedSum(state, value);
  return state.sum;
}

interface WeightedAvgValueSource {
  field?: string;
  script?: unknown;
  missing?: unknown;
  hasMissing: boolean;
}

function weightedAvgNumericValues(
  source: WeightedAvgValueSource,
  document: StoredDocument,
  context: SynonymAnalysisContext,
  resolveFieldValue: AggregationFieldValueResolver,
): number[] {
  const rawValues = source.field !== undefined
    ? resolveFieldValue(document, source.field)
    : runQueryScript(source.script, "double_field", document, context);
  const values = flatten(rawValues).filter((value) => value !== undefined && value !== null).map(Number).filter(Number.isFinite);
  if (values.length > 0 || !source.hasMissing) return values;
  return flatten(source.missing).filter((value) => value !== undefined && value !== null).map(Number).filter(Number.isFinite);
}

function rareTermsFilter(filter: unknown, name: string, filterName: "include" | "exclude"): (value: unknown) => boolean {
  if (filter === undefined) return () => true;
  if (typeof filter === "string") {
    const expression = compileQueryLuceneRegex(filter);
    return (value) => expression.test(String(value));
  }
  if (Array.isArray(filter)) {
    const values = new Set(filter.map((candidate) => JSON.stringify(candidate)));
    return (value) => values.has(JSON.stringify(value));
  }
  throw badRequest(`[rare_terms] aggregation [${name}] [${filterName}] must be a string or an array`);
}

function multiTermsKeyCompare(left: unknown, right: unknown): number {
  const leftValues = Array.isArray(left) ? left : [];
  const rightValues = Array.isArray(right) ? right : [];
  for (let index = 0; index < Math.max(leftValues.length, rightValues.length); index += 1) {
    const comparison = compareValues(leftValues[index], rightValues[index]);
    if (comparison !== 0) return comparison;
  }
  return leftValues.length - rightValues.length;
}

function multiTermsOrderCriteria(value: unknown): Array<{ field: string; direction: number }> {
  const objectValue = asObject(value);
  const definitions = Array.isArray(value)
    ? value
    : objectValue
      ? Object.entries(objectValue).map(([field, direction]) => ({ [field]: direction }))
      : value === undefined
        ? [{ _count: "desc" }]
        : [value];
  const criteria = definitions.flatMap((definition) => {
    const entries = Object.entries(asObject(definition) ?? {});
    if (entries.length !== 1) throw badRequest("multi_terms [order] entries must contain exactly one field");
    const [field, rawDirection] = entries[0]!;
    const direction = String(rawDirection).toLowerCase();
    if (direction !== "asc" && direction !== "desc") {
      throw badRequest("multi_terms [order] direction must be [asc] or [desc]");
    }
    return [{ field, direction: direction === "asc" ? 1 : -1 }];
  });
  return criteria.length > 0 ? criteria : [{ field: "_count", direction: -1 }];
}

function multiTermsOrderValue(bucket: Record<string, unknown>, field: string): unknown {
  if (field === "_key") return bucket.key;
  if (field === "_count") return bucket.doc_count ?? (Array.isArray(bucket.documents) ? bucket.documents.length : 0);
  const inner = field.indexOf(">");
  if (inner > 0) {
    const parent = asObject(bucket[field.slice(0, inner)]) ?? asObject(asObject(bucket.childAggregations)?.[field.slice(0, inner)]);
    return parent ? multiTermsOrderValue(parent, field.slice(inner + 1)) : undefined;
  }
  const separator = field.indexOf(".");
  const aggregationName = separator < 0 ? field : field.slice(0, separator);
  const metricName = separator < 0 ? undefined : field.slice(separator + 1);
  const aggregation = asObject(bucket[aggregationName!])
    ?? asObject(asObject(bucket.childAggregations)?.[aggregationName!]);
  if (!aggregation) return undefined;
  if (metricName) {
    if (metricName.startsWith("values.")) {
      return asObject(aggregation.values)?.[metricName.slice("values.".length)];
    }
    const top = Array.isArray(aggregation.top) ? asObject(aggregation.top[0]) : undefined;
    const metrics = asObject(top?.metrics);
    return aggregation[metricName] ?? metrics?.[metricName];
  }
  return aggregation.value ?? aggregation.doc_count;
}

function compareMultiTermsBuckets(
  left: Record<string, unknown>,
  right: Record<string, unknown>,
  criteria: Array<{ field: string; direction: number }>,
): number {
  for (const criterion of criteria) {
    const comparison = criterion.field === "_key"
      ? multiTermsKeyCompare(left.key, right.key)
      : compareValues(multiTermsOrderValue(left, criterion.field), multiTermsOrderValue(right, criterion.field));
    if (comparison !== 0) return comparison * criterion.direction;
  }
  return multiTermsKeyCompare(left.key, right.key);
}

function multiTermsDateTimestamp(value: unknown): number | undefined {
  if (typeof value === "number") return Number.isFinite(value) ? value : undefined;
  if (typeof value !== "string") return undefined;
  const timestamp = /^-?\d+(?:\.\d+)?$/u.test(value) ? Number(value) : dateMillis(value);
  return Number.isFinite(timestamp) ? timestamp : undefined;
}

function multiTermsTimeZoneOffset(timestamp: number, timeZone: string | number | undefined): number {
  if (timeZone === undefined) return 0;
  if (typeof timeZone === "number") return timeZone * 3_600_000;
  const fixedOffset = /^(?:Z|([+-])(\d{2}):?(\d{2}))$/iu.exec(timeZone);
  if (fixedOffset) {
    if (!fixedOffset[1]) return 0;
    const hours = Number(fixedOffset[2]);
    const minutePart = Number(fixedOffset[3]);
    if (hours > 18 || minutePart > 59 || hours === 18 && minutePart !== 0) {
      throw badRequest(`invalid multi_terms time_zone [${timeZone}]`);
    }
    const minutes = hours * 60 + minutePart;
    return (fixedOffset[1] === "+" ? 1 : -1) * minutes * 60_000;
  }
  const date = new Date(timestamp);
  const parts = new Intl.DateTimeFormat("en-US", {
    timeZone,
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hourCycle: "h23",
  }).formatToParts(date);
  const values = Object.fromEntries(parts.map((part) => [part.type, part.value]));
  const localAsUtc = Date.UTC(Number(values.year), Number(values.month) - 1, Number(values.day), Number(values.hour), Number(values.minute), Number(values.second));
  return localAsUtc - Math.floor(timestamp / 1_000) * 1_000;
}

function formatMultiTermsDateKey(value: unknown, format: string | undefined, timeZone: string | number | undefined): string {
  const timestamp = multiTermsDateTimestamp(value);
  if (timestamp === undefined) return String(value);
  if (format?.toLowerCase() === "epoch_millis" || format?.toLowerCase() === "epoch_second") {
    return formatJavaDate(new Date(timestamp), format, "Search API");
  }
  const offset = multiTermsTimeZoneOffset(timestamp, timeZone);
  const formatted = formatJavaDate(new Date(timestamp + offset), format ?? "strict_date_optional_time", "Search API");
  if (offset === 0) return formatted;
  const token = /([XxZOz]+)$/u.exec(format ?? "X")?.[1];
  if (!token || !formatted.endsWith("Z")) return formatted;
  const sign = offset < 0 ? "-" : "+";
  const totalMinutes = Math.abs(Math.trunc(offset / 60_000));
  const hours = String(Math.floor(totalMinutes / 60)).padStart(2, "0");
  const minutes = String(totalMinutes % 60).padStart(2, "0");
  const zone = token[0] === "z" ? `UTC${sign}${hours}:${minutes}`
    : token[0] === "O" ? `GMT${sign}${hours}:${minutes}`
      : token[0] === "Z" && token.length < 4 ? `${sign}${hours}${minutes}`
        : token[0] === "X" && token.length === 1 ? `${sign}${hours}`
          : token.length === 1 ? `${sign}${hours}` : `${sign}${hours}:${minutes}`;
  return `${formatted.slice(0, -1)}${zone}`;
}

function statsFor(values: number[]): Record<string, number | null> {
  if (values.length === 0) return { count: 0, min: null, max: null, avg: null, sum: 0 };
  const sum = values.reduce((total, value) => total + value, 0);
  return { count: values.length, min: minimumNumber(values), max: maximumNumber(values), avg: sum / values.length, sum };
}

const dateHistogramTimeZoneFormatters = new Map<string, Intl.DateTimeFormat>();

function dateHistogramFixedOffset(timeZone: string): number | undefined {
  if (/^(?:Z|UTC)$/iu.test(timeZone)) return 0;
  const match = /^([+-])(\d{2}):?(\d{2})$/u.exec(timeZone);
  if (!match) return undefined;
  const hours = Number(match[2]);
  const minutes = Number(match[3]);
  if (hours > 18 || minutes > 59 || hours === 18 && minutes !== 0) {
    throw badRequest(`date_histogram has invalid [time_zone] [${timeZone}]`);
  }
  return (match[1] === "+" ? 1 : -1) * (hours * 60 + minutes) * 60_000;
}

function dateHistogramTimeZoneOffset(timestamp: number, timeZone: string): number {
  const fixedOffset = dateHistogramFixedOffset(timeZone);
  if (fixedOffset !== undefined) return fixedOffset;
  let formatter = dateHistogramTimeZoneFormatters.get(timeZone);
  if (!formatter) {
    try {
      formatter = new Intl.DateTimeFormat("en-US", {
        timeZone,
        year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23",
      });
    } catch {
      throw badRequest(`date_histogram has invalid [time_zone] [${timeZone}]`);
    }
    dateHistogramTimeZoneFormatters.set(timeZone, formatter);
  }
  return timeZoneOffsetMilliseconds(timestamp, timeZone);
}

function dateHistogramLocalDate(timestamp: number, timeZone: string): Date {
  return new Date(timestamp + dateHistogramTimeZoneOffset(timestamp, timeZone));
}

function dateHistogramToUtc(localDate: Date, timeZone: string, preferredOffset?: number): number {
  return zonedLocalDateTimeToEpoch(localDate, timeZone, preferredOffset);
}

interface DateHistogramInterval {
  width?: number;
  unit?: "second" | "minute" | "hour" | "day" | "week" | "month" | "quarter" | "year";
}

const calendarIntervals = new Map<string, DateHistogramInterval>();
const fixedIntervals = new Map<string, DateHistogramInterval>();

function dateHistogramInterval(interval: string, calendar: boolean): DateHistogramInterval {
  const intervals = calendar ? calendarIntervals : fixedIntervals;
  let parsed = intervals.get(interval);
  if (!parsed) {
    parsed = parseDateHistogramInterval(interval, calendar);
    if (intervals.size >= 1_000) intervals.clear();
    intervals.set(interval, parsed);
  }
  return parsed;
}

function parseDateHistogramInterval(interval: string, calendar: boolean): DateHistogramInterval {
  const fixedUnits: Record<string, number> = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000 };
  if (!calendar) {
    const match = /^(\d+)(ms|s|m|h|d)$/u.exec(interval);
    const width = match ? Number(match[1]) * fixedUnits[match[2]!]! : NaN;
    if (!Number.isSafeInteger(width) || width <= 0) throw badRequest(`date_histogram has invalid [fixed_interval] [${interval}]`);
    return { width };
  }
  const units: Record<string, "second" | "minute" | "hour" | "day" | "week" | "month" | "quarter" | "year"> = {
    second: "second", "1s": "second", minute: "minute", "1m": "minute", hour: "hour", "1h": "hour", day: "day", "1d": "day",
    week: "week", "1w": "week", month: "month", "1M": "month", quarter: "quarter", "1q": "quarter",
    year: "year", "1y": "year", years: "year", months: "month",
  };
  const unit = units[interval];
  if (!unit) throw badRequest(`date_histogram has invalid [calendar_interval] [${interval}]`);
  return { unit };
}

function parseDateHistogramOffset(value: unknown): number {
  if (value === undefined) return 0;
  if (typeof value === "number" && Number.isSafeInteger(value)) return value;
  if (typeof value !== "string") throw badRequest("date_histogram [offset] must be a time value or integer number of milliseconds");
  const match = /^([+-])?(\d+)(ms|s|m|h|d)$/u.exec(value);
  if (!match) throw badRequest(`date_histogram has invalid [offset] [${value}]`);
  const widths: Record<string, number> = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000 };
  const offset = Number(match[2]) * widths[match[3]!]! * (match[1] === "-" ? -1 : 1);
  if (!Number.isSafeInteger(offset)) throw badRequest(`date_histogram has invalid [offset] [${value}]`);
  return offset;
}

function parseDateHistogramBound(value: unknown, name: string, timeZone = "UTC", format?: string): number {
  if (typeof value === "number" && Number.isSafeInteger(value)) return value;
  if (typeof value === "string") {
    const formats = (format ?? "strict_date_optional_time||epoch_millis").split("||").map((pattern) => pattern.trim());
    for (const pattern of formats) {
      if (pattern === "epoch_millis" || pattern === "epoch_second") {
        if (!/^-?\d+$/u.test(value)) continue;
        const numericValue = Number(value) * (pattern === "epoch_second" ? 1_000 : 1);
        if (Number.isSafeInteger(numericValue)) return numericValue;
        continue;
      }
      const parsed = parseJavaDate(value, pattern, { api_name: "date_histogram", time_zone: timeZone });
      if (parsed !== null) return parsed.getTime();
    }
    if (format === undefined) {
      const parsed = dateMillis(value);
      if (Number.isFinite(parsed)) return parsed;
    }
  }
  throw badRequest(`date_histogram [${name}] bounds must contain valid date values`);
}

function parseDateHistogramBounds(value: unknown, name: "extended_bounds" | "hard_bounds", timeZone = "UTC", format?: string): { min?: number; max?: number } | undefined {
  if (value === undefined) return undefined;
  const bounds = asObject(value);
  if (!bounds || Object.keys(bounds).some((key) => key !== "min" && key !== "max")
    || bounds.min === undefined && bounds.max === undefined) {
    throw badRequest(`date_histogram [${name}] must contain [min] and/or [max] bounds`);
  }
  const min = bounds.min === undefined ? undefined : parseDateHistogramBound(bounds.min, name, timeZone, format);
  const max = bounds.max === undefined ? undefined : parseDateHistogramBound(bounds.max, name, timeZone, format);
  if (min !== undefined && max !== undefined && min > max) throw badRequest(`date_histogram [${name}] [min] must not exceed [max]`);
  return { ...(min === undefined ? {} : { min }), ...(max === undefined ? {} : { max }) };
}

export function dateHistogramBucketKeyAsString(key: number, options: Record<string, unknown>, timeZone: string): string {
  const format = typeof options.format === "string" ? options.format.split("||", 1)[0]!.trim() : "strict_date_optional_time";
  return formatJavaDate(new Date(key), format, "Search API", timeZone);
}

function dateHistogramOrder(options: Record<string, unknown>, name: string): { field: string; direction: "asc" | "desc" } {
  if (options.order === undefined) return { field: "_key", direction: "asc" };
  const entries = Object.entries(asObject(options.order) ?? {});
  if (entries.length !== 1) throw badRequest(`[date_histogram] aggregation [${name}] [order] must contain one sort field`);
  const [field, rawDirection] = entries[0]!;
  const direction = String(rawDirection).toLowerCase();
  if (direction !== "asc" && direction !== "desc") throw badRequest(`[date_histogram] aggregation [${name}] [order] must use [asc] or [desc]`);
  return { field, direction };
}

function histogramBounds(value: unknown, name: string): { min?: number; max?: number } | undefined {
  if (value === undefined) return undefined;
  const bounds = asObject(value);
  if (!bounds || Object.keys(bounds).some((key) => key !== "min" && key !== "max")
    || bounds.min === undefined && bounds.max === undefined) {
    throw badRequest(`[histogram] aggregation [${name}] bounds must contain [min] and/or [max]`);
  }
  const parseBound = (bound: unknown, field: "min" | "max"): number | undefined => {
    if (bound === undefined || bound === null) return undefined;
    if (typeof bound !== "number" || !Number.isFinite(bound)) {
      throw badRequest(`[histogram] aggregation [${name}] bounds [${field}] must be a finite number`);
    }
    return bound;
  };
  const min = parseBound(bounds.min, "min");
  const max = parseBound(bounds.max, "max");
  if (min !== undefined && max !== undefined && min > max) {
    throw badRequest(`[histogram] aggregation [${name}] bounds [min] must not exceed [max]`);
  }
  return { ...(min === undefined ? {} : { min }), ...(max === undefined ? {} : { max }) };
}

function histogramOrder(
  options: Record<string, unknown>,
  name: string,
  children?: Record<string, unknown>,
): { field: string; direction: "asc" | "desc" } {
  if (options.order === undefined) return { field: "_key", direction: "asc" };
  const entries = Object.entries(asObject(options.order) ?? {});
  if (entries.length !== 1) throw badRequest(`[histogram] aggregation [${name}] [order] must contain one sort field`);
  const [field, rawDirection] = entries[0]!;
  const direction = String(rawDirection).toLowerCase();
  if (direction !== "asc" && direction !== "desc") {
    throw badRequest(`[histogram] aggregation [${name}] [order] must use [asc] or [desc]`);
  }
  const childMetric = asObject(children?.[field]);
  const childType = childMetric ? Object.keys(childMetric).find((key) => !["meta", "aggs", "aggregations"].includes(key)) : undefined;
  if (field !== "_key" && field !== "_count" && !["sum", "min", "max", "avg", "stats", "value_count"].includes(String(childType))) {
    throw badRequest(`[histogram] aggregation [${name}] [order] references an unknown metric [${field}]`);
  }
  return { field, direction };
}

function formatHistogramKey(key: number, pattern: string): string {
  const [integerPattern = "", fractionPattern = ""] = pattern.split(".", 2);
  const minimumFractionDigits = [...fractionPattern].filter((character) => character === "0").length;
  const maximumFractionDigits = [...fractionPattern].filter((character) => character === "0" || character === "#").length;
  return new Intl.NumberFormat("en-US", {
    useGrouping: integerPattern.includes(","),
    minimumFractionDigits,
    maximumFractionDigits: Math.max(minimumFractionDigits, maximumFractionDigits),
  }).format(key);
}

function dateHistogramOrderValue(bucket: Record<string, unknown>, field: string): unknown {
  if (field === "_key") return bucket.key;
  if (field === "_count") return bucket.doc_count;
  const metric = asObject(bucket[field]);
  return metric && Object.hasOwn(metric, "value") ? metric.value : undefined;
}

function sortDateHistogramBuckets(
  buckets: Record<string, unknown>[],
  order: { field: string; direction: "asc" | "desc" },
): Record<string, unknown>[] {
  const sign = order.direction === "asc" ? 1 : -1;
  return buckets.sort((left, right) => {
    const comparison = compareValues(dateHistogramOrderValue(left, order.field), dateHistogramOrderValue(right, order.field));
    if (comparison !== 0) return sign * comparison;
    const keyComparison = compareValues(left.key, right.key);
    return keyComparison;
  });
}

function dateBucket(epoch: number, interval: string, calendar: boolean, timeZone = "UTC", offset = 0): number {
  const parsed = dateHistogramInterval(interval, calendar);
  const zoneOffset = dateHistogramTimeZoneOffset(epoch, timeZone);
  const shifted = new Date(epoch + zoneOffset - offset);
  if (!calendar) {
    const rounded = Math.floor(shifted.getTime() / parsed.width!) * parsed.width! + offset;
    return dateHistogramToUtc(new Date(rounded), timeZone, zoneOffset);
  }
  const unit = parsed.unit!;
  if (unit === "year") shifted.setUTCMonth(0, 1);
  else if (unit === "quarter") shifted.setUTCMonth(Math.floor(shifted.getUTCMonth() / 3) * 3, 1);
  else if (unit === "month") shifted.setUTCDate(1);
  else if (unit === "week") {
    const days = Math.floor(Date.UTC(shifted.getUTCFullYear(), shifted.getUTCMonth(), shifted.getUTCDate()) / 86_400_000);
    shifted.setTime((4 + Math.floor((days - 4) / 7) * 7) * 86_400_000);
  } else if (unit === "day") shifted.setUTCHours(0, 0, 0, 0);
  else if (unit === "hour") shifted.setUTCMinutes(0, 0, 0);
  else if (unit === "minute") shifted.setUTCSeconds(0, 0);
  else shifted.setUTCMilliseconds(0);
  if (unit === "year" || unit === "quarter" || unit === "month" || unit === "week") shifted.setUTCHours(0, 0, 0, 0);
  shifted.setTime(shifted.getTime() + offset);
  return dateHistogramToUtc(shifted, timeZone, zoneOffset);
}

export function dateHistogramBucketKey(epoch: number, interval: string, calendar: boolean, timeZone = "UTC", offset = 0): number {
  return dateBucket(epoch, interval, calendar, timeZone, offset);
}

function nextDateBucket(epoch: number, interval: string, calendar: boolean, timeZone = "UTC", offset = 0): number {
  const parsed = dateHistogramInterval(interval, calendar);
  if (!calendar) return epoch + parsed.width!;
  const local = dateHistogramLocalDate(epoch, timeZone);
  const shifted = new Date(local.getTime() - offset);
  const unit = parsed.unit!;
  if (unit === "year") shifted.setUTCFullYear(shifted.getUTCFullYear() + 1);
  else if (unit === "quarter") shifted.setUTCMonth(shifted.getUTCMonth() + 3);
  else if (unit === "month") shifted.setUTCMonth(shifted.getUTCMonth() + 1);
  else if (unit === "week") shifted.setUTCDate(shifted.getUTCDate() + 7);
  else if (unit === "day") shifted.setUTCDate(shifted.getUTCDate() + 1);
  else if (unit === "hour") shifted.setUTCHours(shifted.getUTCHours() + 1);
  else if (unit === "minute") shifted.setUTCMinutes(shifted.getUTCMinutes() + 1);
  else shifted.setUTCSeconds(shifted.getUTCSeconds() + 1);
  shifted.setTime(shifted.getTime() + offset);
  return dateHistogramToUtc(shifted, timeZone, dateHistogramTimeZoneOffset(epoch, timeZone));
}

const aggregationTermsKeyTypeSymbol = Symbol.for("elasticsearch-typescript.search-aggregation-key-type");
const aggregationEmptyChildKeyTypesSymbol = Symbol.for("elasticsearch-typescript.search-aggregation-empty-child-key-types");

type AggregationTermsKeyType = "sterms" | "lterms" | "dterms" | "umterms";

function aggregationTermsKeyType(
  field: string,
  documents: StoredDocument[],
  executionScope: AggregationExecutionScope,
  resolveFieldValue: AggregationFieldValueResolver,
): AggregationTermsKeyType {
  const mappings = [...(executionScope.mappingsByIndex?.values() ?? [])];
  const mappedFields = mappings.map((entry) => fieldMapping(entry, field)).filter((entry) => entry !== undefined);
  const keyTypeForMapping = (mapping: Record<string, unknown>): AggregationTermsKeyType | undefined => {
    const type = String(mapping.type ?? "");
    if (["keyword", "constant_keyword", "wildcard", "text", "match_only_text", "ip", "version", "annotated_text"].includes(type)) return "sterms";
    if (["byte", "short", "integer", "long", "unsigned_long", "date", "date_nanos", "boolean"].includes(type)) return "lterms";
    if (["half_float", "float", "double", "scaled_float"].includes(type)) return "dterms";
    return undefined;
  };
  const mappedKeyTypes = new Set(mappedFields.map(keyTypeForMapping).filter((entry): entry is AggregationTermsKeyType => entry !== undefined));
  if (mappedKeyTypes.size === 1) return [...mappedKeyTypes][0]!;

  const observedKeyTypes = new Set<AggregationTermsKeyType>();
  for (const document of documents) {
    for (const value of flatten(resolveFieldValue(document, field))) {
      if (typeof value === "string") observedKeyTypes.add("sterms");
      else if (typeof value === "number" && Number.isFinite(value)) {
        observedKeyTypes.add(Number.isSafeInteger(value) ? "lterms" : "dterms");
      } else if (typeof value === "boolean") observedKeyTypes.add("lterms");
    }
  }
  if (observedKeyTypes.size === 1) return [...observedKeyTypes][0]!;
  if (mappedFields.length > 0) return keyTypeForMapping(mappedFields[0]!) ?? "sterms";
  return observedKeyTypes.size === 0 ? "umterms" : "sterms";
}

function aggregationEmptyChildKeyTypes(
  definitions: Record<string, unknown> | undefined,
  documents: StoredDocument[],
  executionScope: AggregationExecutionScope,
  resolveFieldValue: AggregationFieldValueResolver,
): Record<string, unknown> {
  const result: Record<string, unknown> = {};
  for (const [name, rawDefinition] of Object.entries(definitions ?? {})) {
    const definition = asObject(rawDefinition);
    if (!definition) continue;
    const entry = Object.entries(definition).find(([key]) => !["aggs", "aggregations", "meta"].includes(key));
    if (entry?.[0] !== "terms" && entry?.[0] !== "date_histogram" && entry?.[0] !== "histogram") continue;
    const options = asObject(entry[1]) ?? {};
    if (entry[0] === "terms") {
      result[name] = aggregationTermsKeyType(String(options.field ?? ""), documents, executionScope, resolveFieldValue);
      continue;
    }
    result[name] = aggregationEmptyChildKeyTypes(
      asObject(definition.aggs ?? definition.aggregations),
      documents,
      executionScope,
      resolveFieldValue,
    );
  }
  return result;
}

function aggregationFieldMapping(
  field: string,
  documents: StoredDocument[],
  scope: AggregationExecutionScope,
): Record<string, unknown> | undefined {
  for (const document of documents) {
    const nestedMapping = scope.nestedScopes.get(document)?.mappings;
    const mappedFields = scope.mappingsByDocument?.get(document);
    const indexName = scope.indexByDocument?.get(document);
    const indexMappings = indexName === undefined ? undefined : scope.mappingsByIndex?.get(indexName);
    const mapping = fieldMapping(nestedMapping ?? mappedFields ?? indexMappings, field);
    if (mapping !== undefined) return mapping;
  }
  for (const mappings of scope.mappingsByIndex?.values() ?? []) {
    const mapping = fieldMapping(mappings, field);
    if (mapping !== undefined) return mapping;
  }
  return undefined;
}

function parseRangeDateValue(value: unknown, name: string, timeZone: string, format: string | undefined): number {
  if (typeof value === "number" && Number.isSafeInteger(value)) {
    if (format?.split("||").map((pattern) => pattern.trim()).includes("epoch_second")) return value * 1_000;
    return value;
  }
  if (value instanceof Date) return value.getTime();
  if (typeof value === "string") {
    for (const pattern of (format ?? "strict_date_optional_time||epoch_millis").split("||").map((entry) => entry.trim())) {
      if (pattern === "epoch_millis" || pattern === "epoch_second") {
        if (!/^-?\d+$/u.test(value)) continue;
        const timestamp = Number(value) * (pattern === "epoch_second" ? 1_000 : 1);
        if (Number.isSafeInteger(timestamp)) return timestamp;
        continue;
      }
      const parsed = parseJavaDate(value, pattern, { api_name: "range", time_zone: timeZone });
      if (parsed !== null) return parsed.getTime();
    }
    if (format === undefined) {
      const parsed = dateMillis(value);
      if (Number.isFinite(parsed)) return parsed;
    }
  }
  throw badRequest(`[${name}] range bounds must contain valid date values`);
}

function parseRangeNumber(value: unknown, name: string, format: string | undefined): number {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (typeof value === "string") {
    const normalized = format?.includes(",") ? value.replaceAll(",", "") : value;
    const parsed = Number(normalized);
    if (Number.isFinite(parsed)) return parsed;
  }
  throw badRequest(`[${name}] range bounds must contain finite numeric values`);
}

function formatRangeBoundary(
  value: number,
  format: string | undefined,
  dateField: boolean,
  timeZone: string,
): string | undefined {
  if (!Number.isFinite(value)) return undefined;
  if (dateField) {
    const pattern = (format ?? "strict_date_optional_time||epoch_millis").split("||", 1)[0]!.trim();
    if (pattern === "epoch_millis") return String(Math.trunc(value));
    if (pattern === "epoch_second") return String(Math.trunc(value / 1_000));
    return formatJavaDate(new Date(value), pattern, "Search API", timeZone);
  }
  if (format !== undefined) return formatHistogramKey(value, format);
  if (Number.isInteger(value) && Math.abs(value) < 1e21) return `${value}.0`;
  return String(value);
}

function annotateEmptyTermsResultTypes(
  results: Record<string, unknown>,
  definitions: Record<string, unknown>,
  documents: StoredDocument[],
  executionScope: AggregationExecutionScope,
  resolveFieldValue: AggregationFieldValueResolver,
): void {
  for (const [name, rawDefinition] of Object.entries(definitions)) {
    const definition = asObject(rawDefinition);
    if (!definition) continue;
    const entry = Object.entries(definition).find(([key]) => !["aggs", "aggregations", "meta"].includes(key));
    const options = entry ? asObject(entry[1]) : undefined;
    const result = asObject(results[name]);
    // The aggregations inside a bucket were annotated when they ran, and an annotation cannot be replaced.
    if (entry?.[0] === "terms" && result && Array.isArray(result.buckets) && result.buckets.length === 0
      && !Object.hasOwn(result, aggregationTermsKeyTypeSymbol)) {
      Object.defineProperty(result, aggregationTermsKeyTypeSymbol, {
        value: aggregationTermsKeyType(String(options?.field ?? ""), documents, executionScope, resolveFieldValue),
      });
    }
    const children = asObject(definition.aggs ?? definition.aggregations);
    if (!children || !result) continue;
    if ((entry?.[0] === "date_histogram" || entry?.[0] === "histogram") && !Object.hasOwn(result, aggregationEmptyChildKeyTypesSymbol)) {
      Object.defineProperty(result, aggregationEmptyChildKeyTypesSymbol, {
        value: aggregationEmptyChildKeyTypes(children, documents, executionScope, resolveFieldValue),
      });
    }
    const rawBuckets = result.buckets;
    const buckets = Array.isArray(rawBuckets)
      ? rawBuckets.map(asObject).filter((bucket): bucket is Record<string, unknown> => bucket !== undefined)
      : Object.values(asObject(rawBuckets) ?? {}).map(asObject).filter((bucket): bucket is Record<string, unknown> => bucket !== undefined);
    for (const bucket of buckets) annotateEmptyTermsResultTypes(bucket, children, documents, executionScope, resolveFieldValue);
  }
}

/** Aggregations whose values may come from a `script`, with `_value` when they also name a field. */
const scriptedValueAggregations = new Set([
  "terms", "sum", "avg", "min", "max", "stats", "extended_stats", "value_count", "cardinality",
]);

function scriptedAggregationValues(
  script: unknown,
  scriptedField: string | undefined,
  resolveValue: AggregationFieldValueResolver,
  executionScope: AggregationExecutionScope,
  context: SynonymAnalysisContext,
): AggregationFieldValueResolver {
  const contexts = new Map<Record<string, unknown> | undefined, SynonymAnalysisContext>();
  return (document, field) => {
    if (field !== (scriptedField ?? "")) return resolveValue(document, field);
    const mappings = aggregationMappingsForDocument(document, executionScope);
    let scriptContext = contexts.get(mappings);
    if (!scriptContext) contexts.set(mappings, scriptContext = aggregationScriptContextForDocument(document, executionScope, context));
    if (scriptedField === undefined) return runQueryScript(script, "aggs", document, scriptContext);
    return flatten(resolveValue(document, field)).filter((value) => value !== undefined && value !== null)
      .map((value) => runQueryScript(script, "aggs", document, scriptContext, 1, {}, undefined, value));
  };
}

const sourceOnlyAggregations = new Set(["significant_text", "top_hits", "geo_bounds", "geo_centroid", "geohash_grid", "geotile_grid", "geohex_grid"]);
const numericAggregations = new Set([
  "sum", "avg", "min", "max", "stats", "extended_stats", "percentiles", "percentile_ranks", "median_absolute_deviation",
  "histogram", "date_histogram", "range", "date_range", "boxplot",
]);
const nonNumericFieldTypes = new Set([
  "text", "match_only_text", "keyword", "constant_keyword", "wildcard", "version", "ip", "geo_point", "geo_shape", "flattened",
  "dense_vector", "sparse_vector", "completion", "search_as_you_type",
]);

function fielddataError(field: string, mapping: Record<string, unknown>, indexName: string | undefined): ApiError | undefined {
  const type = String(mapping.type);
  if ((type === "text" || type === "match_only_text") && mapping.fielddata !== true) {
    return badRequest(`Fielddata is disabled on [${field}] in [${indexName ?? ""}]. Text fields are not optimised for operations that require `
      + "per-document field data like aggregations and sorting, so these operations are disabled by default. Please use a keyword field instead. "
      + `Alternatively, set fielddata=true on [${field}] in order to load field data by uninverting the inverted index. `
      + "Note that this can use significant memory.");
  }
  return mapping.doc_values === false && type !== "text" && type !== "token_count"
    ? badRequest(`Can't load fielddata on [${field}] because fielddata is unsupported on fields of type [${type}]. Use doc values instead.`)
    : undefined;
}

/** Fails like Elasticsearch when an aggregation needs values that its field does not keep. */
function requireAggregatableFields(
  type: string,
  options: Record<string, unknown>,
  documents: StoredDocument[],
  executionScope: AggregationExecutionScope,
): void {
  if (sourceOnlyAggregations.has(type) || !executionScope.mappingsByIndex) return;
  const listed = type === "multi_terms" && Array.isArray(options.terms) ? options.terms.map((entry) => asObject(entry)?.field)
    : type === "composite" && Array.isArray(options.sources)
      ? options.sources.map((source) => asObject(Object.values(asObject(Object.values(asObject(source) ?? {})[0]) ?? {})[0])?.field)
      : [options.field];
  for (const field of listed) {
    if (typeof field !== "string" || field === "") continue;
    if (field === "_id") {
      throw badRequest("Fielddata access on the _id field is disallowed, you can re-enable it by updating the dynamic cluster setting: indices.id_field_data.enabled");
    }
    const key = `${type}\u0000${field}`;
    const checked = executionScope.checkedFields ??= new Set();
    if (checked.has(key)) continue;
    checked.add(key);
    const scopes: Array<[string | undefined, Record<string, unknown> | undefined]> = [...executionScope.mappingsByIndex];
    if (documents[0]) {
      scopes.push([aggregationIndexForDocument(documents[0], executionScope), aggregationMappingsForDocument(documents[0], executionScope)]);
    }
    for (const [indexName, mappings] of scopes) {
      const mapping = fieldMapping(mappings, field);
      if (!mapping || mappingIsRuntimeField(mappings, field)) continue;
      const error = fielddataError(field, mapping, indexName);
      if (error) throw error;
      if (numericAggregations.has(type) && nonNumericFieldTypes.has(String(mapping.type)) && mapping.type !== "text") {
        throw badRequest(`Field [${field}] of type [${String(mapping.type)}] is not supported for aggregation [${type}]`);
      }
    }
  }
}

/** Tests documents against the query of a filter, with the mappings and the nested scope of each document. */
function aggregationFilter(
  query: unknown,
  documents: StoredDocument[],
  executionScope: AggregationExecutionScope,
  context: SynonymAnalysisContext,
): (document: StoredDocument) => boolean {
  let previous: { mappings: unknown; path: string | undefined; context: SynonymAnalysisContext } | undefined;
  return (document) => {
    const mappings = aggregationMappingsForDocument(document, executionScope);
    const path = executionScope.nestedScopes.get(document)?.path;
    if (!previous || previous.mappings !== mappings || previous.path !== path) {
      const indexName = aggregationIndexForDocument(document, executionScope);
      previous = {
        mappings, path, context: {
          ...aggregationScriptContextForDocument(document, executionScope, context),
          ...(indexName === undefined ? {} : { ...executionScope.contextsByIndex?.get(indexName), indexName }),
          ...(mappings === undefined ? {} : { mappings }),
          ...(path === undefined ? {} : { nestedQueryPath: path }),
        } as SynonymAnalysisContext,
      };
    }
    return matchClause(query, document, documents, undefined, mappings, previous.context).matched;
  };
}

function attachAggregationMetadata(results: Record<string, unknown>, definitions: Record<string, unknown>): void {
  for (const [name, definition] of Object.entries(definitions)) {
    const metadata = asObject(asObject(definition)?.meta);
    const result = asObject(results[name]);
    if (metadata && result && result.meta === undefined) result.meta = metadata;
  }
}

/** How the results of a metric are written as text: with the format of the request, or of the date field. */
interface MetricFormat {
  format?: string | undefined;
  date?: boolean;
}

function metricString(value: number | null | undefined, { format, date }: MetricFormat): string | undefined {
  if (value === null || value === undefined) return undefined;
  return date ? formatRangeBoundary(value, format, true, "UTC") : formattedPipelineValue(value, format);
}

function singleMetric(value: number | null, format: MetricFormat): Record<string, unknown> {
  const text = metricString(value, format);
  return { value, ...(text === undefined ? {} : { value_as_string: text }) };
}

function metricStrings(values: Record<string, unknown>, format: MetricFormat): Record<string, string> {
  if (values.count === 0) return {};
  return Object.fromEntries(["min", "max", "avg", "sum"].flatMap((name) => {
    const text = metricString(values[name] as number | null, format);
    return text === undefined ? [] : [[`${name}_as_string`, text]];
  }));
}

function shardMetricFormat(partials: Array<Record<string, unknown>>, options: Record<string, unknown>): MetricFormat {
  for (const partial of partials) {
    const format = asObject(asObject(partial[internalShardAggregationStateKey])?.value_format);
    if (format) return format as MetricFormat;
  }
  return typeof options.format === "string" ? { format: options.format } : {};
}

function termsFilter(options: Record<string, unknown>, name: string, mapping: Record<string, unknown> | undefined): (value: unknown) => boolean {
  const { include, exclude } = options;
  if (include === undefined && exclude === undefined) return () => true;
  const date = mapping?.type === "date" || mapping?.type === "date_nanos";
  const comparable = (value: unknown): string => typeof value === "boolean" ? String(Number(value))
    : mapping?.type === "boolean" && (value === "true" || value === "false") ? String(Number(value === "true"))
    : date && typeof value === "string" ? String(parseRangeDateValue(value, "terms", "UTC", typeof mapping.format === "string" ? mapping.format : undefined))
    : String(value);
  const partition = asObject(include);
  if (partition) {
    const { partition: number, num_partitions: count } = partition;
    if (!Number.isSafeInteger(count) || Number(count) < 1) throw badRequest("Missing [num_partitions] parameter for partition-based include");
    if (!Number.isSafeInteger(number) || Number(number) < 0 || Number(number) >= Number(count)) {
      throw badRequest(`Partition number must be >= 0 and < num_partitions, which is ${String(count)}`);
    }
    if (exclude !== undefined) throw badRequest("Cannot specify any excludes when using a partition-based include");
    return (value) => (javaStringHash(comparable(value)) >>> 0) % Number(count) === number;
  }
  const matcher = (filter: unknown, filterName: string): ((value: unknown) => boolean) | undefined => {
    if (filter === undefined) return undefined;
    if (Array.isArray(filter)) {
      const values = new Set(filter.map(comparable));
      return (value) => values.has(comparable(value));
    }
    if (typeof filter !== "string") throw badRequest(`Unrecognized token in ${filterName} [${typeof filter}]`);
    if (mapping && (mapping.type === "boolean" || date || mapping.type === "ip" || !nonNumericFieldTypes.has(String(mapping.type)))) {
      throw badRequest(`Aggregation [${name}] cannot support regular expression style include/exclude settings as they can only be applied to string fields. `
        + "Use an array of values for include/exclude clauses");
    }
    const expression = compileQueryLuceneRegex(filter);
    return (value) => expression.test(String(value));
  };
  const included = matcher(include, "include");
  const excluded = matcher(exclude, "exclude");
  return (value) => (included?.(value) ?? true) && !(excluded?.(value) ?? false);
}

const termsOptions = new Set([
  "field", "script", "missing", "format", "value_type", "size", "shard_size", "min_doc_count", "shard_min_doc_count", "order", "include",
  "exclude", "collect_mode", "execution_hint", "show_term_doc_count_error",
]);

function topHitsWindow(options: Record<string, unknown>, name: string, settings?: Record<string, unknown>): { from: number; size: number } {
  const from = Number(options.from ?? 0);
  const size = Number(options.size ?? 3);
  if (!Number.isSafeInteger(from) || from < 0) throw badRequest(`[from] must be greater than or equal to 0. Found [${String(options.from)}] in [${name}]`);
  if (!Number.isSafeInteger(size) || size < 0) throw badRequest(`[size] must be greater than or equal to 0. Found [${String(options.size)}] in [${name}]`);
  const maximum = Number(settings ? searchIndexSetting(settings, "index.max_inner_result_window") ?? 100 : 100);
  if (settings && from + size > maximum) {
    throw badRequest(`Top hits result window is too large, the top hits aggregator [${name}]'s from + size must be less than or equal to: `
      + `[${maximum}] but was [${from + size}]. This limit can be set by changing the [index.max_inner_result_window] index level setting.`);
  }
  return { from, size };
}

function topHitsAggregation(
  name: string,
  options: Record<string, unknown>,
  documents: StoredDocument[],
  executionScope: AggregationExecutionScope,
  context: SynonymAnalysisContext,
  includeShardAggregationState: boolean,
): Record<string, unknown> {
  const sorting = normalizeSort(options.sort);
  const scored = sorting.length === 0 || options.track_scores === true || sorting.some(({ field }) => field === "_score");
  const entries = documents.map((document) => {
    const indexName = aggregationIndexForDocument(document, executionScope);
    const nestedScope = executionScope.nestedScopes.get(document);
    const score = executionScope.scores?.get(nestedScope?.root ?? document);
    const candidate: Candidate = { index: indexName ?? "", shardId: Number(document.shardId ?? 0), document, score: score ?? 0, sortValues: [] };
    if (sorting.length > 0) {
      const scriptContext = aggregationScriptContextForDocument(document, executionScope, context);
      candidate.sortValues = sorting.map((entry) => sortValue(entry, candidate, undefined, scriptContext.mappings, scriptContext.settings,
        { context: scriptContext, nestedPath: nestedScope?.path }));
    }
    return { candidate, score, nestedScope };
  });
  if (sorting.length > 0) entries.sort((left, right) => compareSortValues(left.candidate.sortValues, right.candidate.sortValues, sorting));
  else if (executionScope.scores) entries.sort((left, right) => (right.score ?? 0) - (left.score ?? 0));
  const settingsByIndex = executionScope.settingsByIndex;
  const { from, size } = topHitsWindow(options, name, settingsByIndex?.size ? settingsByIndex.values().next().value : undefined);
  const scores = scored ? entries.flatMap(({ score }) => score === undefined ? [] : [score]) : [];
  return {
    hits: {
      total: { value: documents.length, relation: "eq" },
      max_score: scores.length > 0 ? maximumNumber(scores) : null,
      hits: entries.slice(includeShardAggregationState ? 0 : from, from + size).map(({ candidate, score, nestedScope }) => {
        const { document } = candidate;
        const mappings = aggregationMappingsForDocument(document, executionScope);
        const settings = settingsByIndex?.get(candidate.index);
        const source = sourceForHit(
          originalSource(nestedScope?.source ?? document.source),
          options._source === undefined ? true : options._source as SearchRequest["_source"],
          mappings,
          settings ? shouldExcludeVectorSource(settings) : true,
          document.inferenceFields,
          document.rankVectorValues,
          nestedScope ? undefined : document.sourceNumberTokens,
        );
        const fields = fieldsForHit(document.source, options.fields, options.docvalue_fields, mappings, undefined, document.inferenceFields, settings,
          nestedScope ? undefined : document.sourceNumberTokens);
        const highlight = options.highlight === undefined ? undefined
          : highlightForHit(document.source, executionScope.query, options.highlight, mappings, document.inferenceFields);
        return {
          ...(candidate.index ? { _index: candidate.index } : {}),
          _id: document.id,
          ...(nestedScope ? { _nested: nestedScope.identity } : {}),
          ...(options.version === true ? { _version: document.version } : {}),
          ...(options.seq_no_primary_term === true ? { _seq_no: document.seqNo, _primary_term: document.primaryTerm } : {}),
          _score: scored ? score ?? null : null,
          ...(document.routing === undefined ? {} : { _routing: document.routing }),
          ...(source === undefined ? {} : { _source: source }),
          ...(fields ? { fields } : {}),
          ...(highlight ? { highlight } : {}),
          ...(sorting.length > 0 ? { sort: candidate.sortValues.map(displayedSortValue) } : {}),
        };
      }),
    },
    ...(includeShardAggregationState ? { [internalShardAggregationStateKey]: { unskipped: true } } : {}),
  };
}

/** Reads the `order` of a terms aggregation. Ties are always broken by the key. */
function termsBucketComparator(
  options: Record<string, unknown>,
  children: Record<string, unknown> | undefined,
  ip: boolean,
): { compare: (left: Record<string, unknown>, right: Record<string, unknown>) => number; usesChildren: boolean } {
  const criteria = multiTermsOrderCriteria(options.order);
  for (const { field } of criteria) {
    if (field === "_key" || field === "_count") continue;
    const target = field.split(/[.>[]/, 1)[0]!;
    const childType = aggregationDefinition(children?.[target])?.type;
    if (childType === undefined || pipelineAggregationTypes.has(childType)) {
      throw new ApiError(400, "aggregation_execution_exception", `Invalid aggregation order path [${field}]. The provided aggregation [${target}] `
        + "either does not exist, or is a pipeline aggregation and cannot be used to sort the buckets.");
    }
  }
  const empty = (value: unknown): boolean => value === undefined || value === null || Number.isNaN(value);
  const compareKeys = ip ? compareIpValues : compareValues;
  return {
    usesChildren: criteria.some(({ field }) => field !== "_key" && field !== "_count"),
    compare: (left, right) => {
      for (const { field, direction } of criteria) {
        const leftValue = multiTermsOrderValue(left, field);
        const rightValue = multiTermsOrderValue(right, field);
        if (empty(leftValue) || empty(rightValue)) {
          if (empty(leftValue) !== empty(rightValue)) return empty(leftValue) ? 1 : -1;
          continue;
        }
        const comparison = (field === "_key" ? compareKeys : compareValues)(leftValue, rightValue) * direction;
        if (comparison !== 0) return comparison;
      }
      return compareKeys(left.key, right.key);
    },
  };
}

function runAggregations(
  definitions: Record<string, unknown>,
  documents: StoredDocument[],
  allDocuments: StoredDocument[] = documents,
  context: SynonymAnalysisContext = {},
  resolveValue: AggregationFieldValueResolver = (document, field) => fieldValue(document.source, field),
  includeShardAggregationState = false,
  aggregationScope?: AggregationExecutionScope,
  currentNestedPath: string | null = null,
  currentBucketDocCount?: number,
  currentParentIsMultiBucket = false,
): Record<string, unknown> {
  if (!(context as AggregationContext)[aggregationBudgetKey]) {
    validateAggregationDepth(definitions);
    validateRoaringBitmapAggregationPlacement(definitions);
    validateAggregationTypes(definitions);
  }
  context = withAggregationBudget(context, aggregationScope?.maxBuckets);
  const budget = aggregationBudget(context);
  const executionScope = aggregationScope ?? {
    nestedScopes: new WeakMap<StoredDocument, NestedAggregationDocumentScope>(),
    nestedDocumentsByRoot: new WeakMap<StoredDocument, Map<string, StoredDocument>>(),
  };
  validateRoaringBitmapAggregationPlacement(definitions);
  const results: Record<string, unknown> = {};
  for (const [name, rawDefinition] of Object.entries(definitions)) {
    const definition = asObject(rawDefinition) ?? {};
    const [type, rawOptions] = Object.entries(definition).find(([key]) => !["aggs", "aggregations", "meta"].includes(key)) ?? [];
    const options = asObject(rawOptions) ?? {};
    const field = String(options.field ?? "");
    const children = asObject(definition.aggs ?? definition.aggregations);
    if (type !== undefined) requireAggregatableFields(type, options, documents, executionScope);
    const resolveFieldValue = options.script !== undefined && scriptedValueAggregations.has(type ?? "")
      ? scriptedAggregationValues(options.script, typeof options.field === "string" ? field : undefined, resolveValue, executionScope, context)
      : resolveValue;
    const withChildren = (
      base: Record<string, unknown>,
      bucketDocs: StoredDocument[],
      childNestedPath: string | null = currentNestedPath,
    ): Record<string, unknown> => {
      if (multiBucketAggregationTypes.has(type ?? "")) budget.consume();
      return {
      ...base,
      ...(children ? runAggregations(
        children,
        bucketDocs,
        allDocuments,
        context,
        resolveValue,
        includeShardAggregationState,
        executionScope,
        childNestedPath,
        typeof base.doc_count === "number" ? finiteNumber(base.doc_count) : bucketDocs.length,
        multiBucketAggregationTypes.has(type ?? ""),
      ) : {}),
      };
    };

    if (type === "nested") {
      const path = typeof options.path === "string" ? options.path : "";
      if (!path) throw badRequest(`[nested] aggregation [${name}] requires a [path]`);
      const unsupported = Object.keys(options).find((key) => key !== "path");
      if (unsupported) throw badRequest(`[nested] aggregation does not support [${unsupported}]`);
      if (currentNestedPath !== null && !path.startsWith(`${currentNestedPath}.`)) {
        throw badRequest(`[nested] aggregation path [${path}] must be below the current nested path [${currentNestedPath}]`);
      }
      const nestedDocumentsForAggregation = new Set<StoredDocument>();
      for (const document of documents) {
        const currentScope = executionScope.nestedScopes.get(document);
        const root = currentScope?.root ?? document;
        const mappings = aggregationMappingsForDocument(root, executionScope);
        if (fieldMapping(mappings, path)?.type !== "nested") continue;
        const candidates = nestedCandidates(root, path, mappings);
        for (const candidate of candidates) {
          if (currentScope && !nestedIdentityHasPrefix(candidate.identity, currentScope.identity)) continue;
          nestedDocumentsForAggregation.add(nestedAggregationDocument(root, path, candidate, executionScope, mappings));
        }
      }
      const metadata = asObject(definition.meta);
      results[name] = withChildren({
        doc_count: nestedDocumentsForAggregation.size,
        ...(metadata === undefined ? {} : { meta: metadata }),
      }, [...nestedDocumentsForAggregation], path);
      continue;
    }

    if (type === "reverse_nested") {
      const unsupported = Object.keys(options).find((key) => key !== "path");
      if (unsupported) throw badRequest(`[reverse_nested] aggregation does not support [${unsupported}]`);
      if (currentNestedPath === null) throw badRequest(`[reverse_nested] aggregation [${name}] must be defined inside a [nested] aggregation`);
      if (options.path !== undefined && typeof options.path !== "string") {
        throw badRequest(`[reverse_nested] aggregation [${name}] [path] must be a string`);
      }
      const targetPath = options.path === undefined ? null : options.path;
      if (targetPath === "") throw badRequest(`[reverse_nested] aggregation [${name}] [path] must be a non-empty string`);
      if (targetPath !== null && !currentNestedPath.startsWith(`${targetPath}.`)) {
        throw badRequest(`[reverse_nested] path [${targetPath}] must be an ancestor nested path of [${currentNestedPath}]`);
      }
      if (targetPath !== null) {
        const nestedMappings = allDocuments.map((document) => aggregationMappingsForDocument(document, executionScope))
          .filter((mappings): mappings is Record<string, unknown> => fieldMapping(mappings, currentNestedPath)?.type === "nested");
        if (nestedMappings.some((mappings) => fieldMapping(mappings, targetPath)?.type !== "nested")) {
          throw badRequest(`[reverse_nested] path [${targetPath}] is not a nested ancestor of [${currentNestedPath}]`);
        }
      }
      const parentDocuments = new Set<StoredDocument>();
      for (const document of documents) {
        const nestedScope = executionScope.nestedScopes.get(document);
        if (!nestedScope) continue;
        const parent = targetPath === null ? nestedScope.root : nestedScope.ancestors.get(targetPath);
        if (parent) parentDocuments.add(parent);
      }
      const metadata = asObject(definition.meta);
      results[name] = withChildren({
        doc_count: parentDocuments.size,
        ...(metadata === undefined ? {} : { meta: metadata }),
      }, [...parentDocuments], targetPath);
      continue;
    }

    if (type === "children") {
      const unsupported = Object.keys(options).find((key) => key !== "type");
      if (unsupported) throw badRequest(`[children] aggregation does not support [${unsupported}]`);
      const childType = typeof options.type === "string" ? options.type : "";
      if (!childType) throw badRequest(`[children] aggregation [${name}] requires a [type]`);
      const childDocuments = new Set<StoredDocument>();
      for (const parent of documents) {
        const mappings = aggregationMappingsForDocument(parent, executionScope);
        const childrenForParent = parentJoinChildrenForAggregation(
          childType,
          [parent],
          allDocuments,
          mappings,
          (left, right) => {
            const leftIndex = aggregationIndexForDocument(left, executionScope);
            const rightIndex = aggregationIndexForDocument(right, executionScope);
            return leftIndex === undefined || rightIndex === undefined || leftIndex === rightIndex;
          },
        );
        childrenForParent.forEach((child) => childDocuments.add(child));
      }
      const metadata = asObject(definition.meta);
      results[name] = withChildren({
        doc_count: childDocuments.size,
        ...(metadata === undefined ? {} : { meta: metadata }),
      }, [...childDocuments]);
      continue;
    }

    if (type === "multi_terms") {
      const allowedOptions = new Set([
        "terms", "size", "shard_size", "min_doc_count", "shard_min_doc_count", "show_term_doc_count_error", "order", "collect_mode",
      ]);
      const unsupported = Object.keys(options).find((key) => !allowedOptions.has(key));
      if (unsupported) throw badRequest(`[multi_terms] aggregation does not support [${unsupported}]`);
      const rawSources = Array.isArray(options.terms) ? options.terms : [];
      if (rawSources.length < 2) {
        throw badRequest(`[multi_terms] aggregation [${name}] requires at least [2] fields or scripts`);
      }
      if (rawSources.length > 128) {
        throw badRequest(`[multi_terms] aggregation [${name}] supports at most [128] fields or scripts`);
      }
      const sources = rawSources.map((rawSource, index) => {
        const source = asObject(rawSource);
        if (!source) throw badRequest(`[multi_terms] aggregation [${name}] term source [${index}] must be an object`);
        const unsupportedSourceOption = Object.keys(source).find((key) => ![
          "field", "missing", "script", "value_type", "format", "time_zone",
        ].includes(key));
        if (unsupportedSourceOption) {
          throw badRequest(`[multi_terms] aggregation [${name}] term source [${index}] does not support [${unsupportedSourceOption}]`);
        }
        const field = typeof source.field === "string" && source.field.length > 0 ? source.field : undefined;
        const hasScript = source.script !== undefined;
        if (field === undefined && !hasScript) {
          throw badRequest(`[multi_terms] aggregation [${name}] term source [${index}] requires [field] or [script]`);
        }
        if (field !== undefined && hasScript) {
          throw badRequest(`[multi_terms] aggregation [${name}] term source [${index}] cannot contain both [field] and [script]`);
        }
        if (source.format !== undefined && typeof source.format !== "string") {
          throw badRequest(`[multi_terms] aggregation [${name}] term source [${index}] [format] must be a string`);
        }
        if (source.time_zone !== undefined && typeof source.time_zone !== "string" && typeof source.time_zone !== "number") {
          throw badRequest(`[multi_terms] aggregation [${name}] term source [${index}] [time_zone] must be a string or integer offset`);
        }
        if (typeof source.time_zone === "number" && (!Number.isSafeInteger(source.time_zone) || Math.abs(source.time_zone) > 18)) {
          throw badRequest(`[multi_terms] aggregation [${name}] term source [${index}] [time_zone] must be an integer offset between [-18] and [18]`);
        }
        if (typeof source.time_zone === "string") {
          try {
            multiTermsTimeZoneOffset(Date.now(), source.time_zone);
          } catch {
            throw badRequest(`[multi_terms] aggregation [${name}] term source [${index}] has invalid [time_zone] [${source.time_zone}]`);
          }
        }
        if (source.value_type !== undefined && typeof source.value_type !== "string") {
          throw badRequest(`[multi_terms] aggregation [${name}] term source [${index}] [value_type] must be a string`);
        }
        let scriptContext: PainlessExecutionContext | undefined;
        if (hasScript) {
          const valueType = typeof source.value_type === "string" ? source.value_type.toLowerCase() : "";
          const contextTypes: Record<string, PainlessExecutionContext> = {
            string: "keyword_field", keyword: "keyword_field", long: "long_field", integer: "long_field", short: "long_field", byte: "long_field",
            double: "double_field", float: "double_field", half_float: "double_field", scaled_float: "double_field",
            date: "date_field", date_nanos: "date_field", boolean: "boolean_field", ip: "ip_field",
          };
          scriptContext = contextTypes[valueType];
          if (!scriptContext) {
            throw badRequest(`[multi_terms] aggregation [${name}] script term source [${index}] requires a supported [value_type]`);
          }
        }
        return {
          field,
          script: source.script,
          scriptContext,
          missing: source.missing,
          hasMissing: Object.hasOwn(source, "missing"),
          format: typeof source.format === "string" ? source.format : undefined,
          timeZone: typeof source.time_zone === "string" || typeof source.time_zone === "number" ? source.time_zone : undefined,
          valueType: typeof source.value_type === "string" ? source.value_type.toLowerCase() : undefined,
        };
      });
      const readPositiveInteger = (option: string, defaultValue: number): number => {
        const value = options[option] ?? defaultValue;
        if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 1) {
          throw badRequest(`[multi_terms] aggregation [${name}] [${option}] must be a positive integer`);
        }
        return value;
      };
      const size = readPositiveInteger("size", 10);
      if (options.shard_size !== undefined) readPositiveInteger("shard_size", size);
      const minimumDocumentCount = options.min_doc_count;
      if (minimumDocumentCount !== undefined
        && (typeof minimumDocumentCount !== "number" || !Number.isSafeInteger(minimumDocumentCount) || minimumDocumentCount < 1)) {
        throw badRequest(`[multi_terms] aggregation [${name}] [min_doc_count] must be a positive integer`);
      }
      const minimumShardDocumentCount = options.shard_min_doc_count;
      if (minimumShardDocumentCount !== undefined
        && (typeof minimumShardDocumentCount !== "number" || !Number.isSafeInteger(minimumShardDocumentCount) || minimumShardDocumentCount < 0)) {
        throw badRequest(`[multi_terms] aggregation [${name}] [shard_min_doc_count] must be a non-negative integer`);
      }
      if (options.show_term_doc_count_error !== undefined && typeof options.show_term_doc_count_error !== "boolean") {
        throw badRequest(`[multi_terms] aggregation [${name}] [show_term_doc_count_error] must be a boolean`);
      }
      if (options.collect_mode !== undefined && !["depth_first", "breadth_first"].includes(String(options.collect_mode))) {
        throw badRequest(`[multi_terms] aggregation [${name}] [collect_mode] must be [depth_first] or [breadth_first]`);
      }
      const orderCriteria = multiTermsOrderCriteria(options.order);
      const buckets = new Map<string, {
        key: unknown[];
        key_as_string?: string;
        documents: StoredDocument[];
        childAggregations?: Record<string, unknown>;
      }>();
      for (const document of documents) {
        const nestedScope = executionScope.nestedScopes.get(document);
        const root = nestedScope?.root ?? document;
        const mappings = aggregationMappingsForDocument(root, executionScope);
        const scriptContext = aggregationScriptContextForDocument(document, executionScope, context);
        let combinations: unknown[][] = [[]];
        const keyTypes: Array<string | undefined> = [];
        for (const source of sources) {
          const mappingType = source.valueType ?? (source.field ? fieldMapping(mappings, source.field)?.type : undefined);
          keyTypes.push(typeof mappingType === "string" ? mappingType : undefined);
          const rawValues = source.field
            ? resolveFieldValue(document, source.field)
            : runQueryScript(source.script, source.scriptContext!, document, scriptContext);
          let values = uniqueValues(flatten(rawValues).filter((value) => value !== undefined && value !== null));
          if (values.length === 0 && source.hasMissing) {
            values = uniqueValues(flatten(source.missing).filter((value) => value !== undefined));
          }
          if (mappingType === "date" || mappingType === "date_nanos") {
            values = values.map((value) => multiTermsDateTimestamp(value) ?? value);
          }
          if (values.length === 0) {
            combinations = [];
            break;
          }
          combinations = combinations.flatMap((combination) => values.map((value) => [...combination, value]));
        }
        const documentKeys = new Set<string>();
        for (const key of combinations) {
          const encoded = aggregationValueKey(key);
          if (documentKeys.has(encoded)) continue;
          documentKeys.add(encoded);
          const keyAsString = key.map((value, index) => {
            const source = sources[index]!;
            const type = keyTypes[index];
            if (type === "date" || type === "date_nanos") return formatMultiTermsDateKey(value, source.format, source.timeZone);
            return String(value);
          }).join("|");
          const bucket = buckets.get(encoded) ?? { key, key_as_string: keyAsString, documents: [] };
          if (bucket.documents.at(-1) !== document) bucket.documents.push(document);
          buckets.set(encoded, bucket);
        }
      }
      const minimum = includeShardAggregationState ? 0 : Number(options.min_doc_count ?? 1);
      const aggregateForSort = Boolean(children) && orderCriteria.some(({ field: orderField }) => orderField !== "_key" && orderField !== "_count");
      const ordered = [...buckets.values()]
        .filter((bucket) => bucket.documents.length >= minimum)
        .map((bucket) => ({
          ...bucket,
          childAggregations: aggregateForSort
            ? runAggregations(children!, bucket.documents, allDocuments, context, resolveValue, includeShardAggregationState, executionScope, currentNestedPath, bucket.documents.length, true)
            : undefined,
        }))
        .sort((left, right) => compareMultiTermsBuckets(left, right, orderCriteria));
      const selected = includeShardAggregationState ? ordered : ordered.slice(0, size);
      budget.consume(selected.length);
      const showBucketError = options.show_term_doc_count_error === true;
      results[name] = {
        doc_count_error_upper_bound: 0,
        sum_other_doc_count: includeShardAggregationState ? 0 : ordered.slice(size).reduce((sum, bucket) => sum + bucket.documents.length, 0),
        buckets: selected.map((bucket) => ({
          key: bucket.key,
          ...(typeof bucket.key_as_string === "string" ? { key_as_string: bucket.key_as_string } : {}),
          doc_count: bucket.documents.length,
          ...(showBucketError ? { doc_count_error_upper_bound: 0 } : {}),
          ...(bucket.childAggregations ?? (children
            ? runAggregations(children, bucket.documents, allDocuments, context, resolveValue, includeShardAggregationState, executionScope, currentNestedPath, bucket.documents.length, true)
            : {})),
        })),
      };
      continue;
    }

    if (type === "significant_terms") {
      const allowed = new Set(["field", "size", "shard_size", "min_doc_count", "shard_min_doc_count", "include", "exclude", "background_filter", "jlh", "execution_hint"]);
      const unsupported = Object.keys(options).find((key) => !allowed.has(key));
      if (unsupported) throw badRequest(`[significant_terms] aggregation [${name}] does not support [${unsupported}]`);
      if (!field || typeof options.field !== "string") throw badRequest(`[significant_terms] aggregation [${name}] requires a [field]`);
      const positiveInteger = (value: unknown, fallback: number, minimum: number, option: string): number => {
        const parsed = value ?? fallback;
        if (typeof parsed !== "number" || !Number.isSafeInteger(parsed) || parsed < minimum) {
          throw badRequest(`[significant_terms] [${option}] must be an integer >= ${minimum}`);
        }
        return parsed;
      };
      const size = positiveInteger(options.size, 10, 1, "size");
      positiveInteger(options.shard_size, size, 1, "shard_size");
      const minDocCount = positiveInteger(options.min_doc_count, 3, 0, "min_doc_count");
      const shardMinimum = positiveInteger(options.shard_min_doc_count, 0, 0, "shard_min_doc_count");
      if (options.jlh !== undefined && (!asObject(options.jlh) || Object.keys(asObject(options.jlh)!).length !== 0)) {
        throw badRequest(`[significant_terms] [jlh] must be an empty object`);
      }
      const included = rareTermsFilter(options.include, name, "include");
      const excluded = options.exclude === undefined ? () => false : rareTermsFilter(options.exclude, name, "exclude");
      const backgroundFilter = options.background_filter;
      if (backgroundFilter !== undefined && !asObject(backgroundFilter)) throw badRequest(`[significant_terms] [background_filter] must be a query object`);
      const background = backgroundFilter === undefined ? allDocuments : allDocuments.filter((document) => {
        const mappings = aggregationMappingsForDocument(document, executionScope);
        const indexName = aggregationIndexForDocument(document, executionScope);
        const settings = indexName ? executionScope.settingsByIndex?.get(indexName) : undefined;
        return matchesStoredQuery(document, backgroundFilter, allDocuments, mappings, { ...context, ...(mappings ? { mappings } : {}), ...(settings ? { settings } : {}) });
      });
      const valueCache = new WeakMap<StoredDocument, unknown[]>();
      const valuesFor = (document: StoredDocument): unknown[] => {
        const cached = valueCache.get(document);
        if (cached) return cached;
        const mappings = aggregationMappingsForDocument(document, executionScope);
        const mapping = fieldMapping(mappings, field);
        if (!mapping) return [];
        const raw = flatten(resolveFieldValue(document, field)).filter((value) => value !== undefined && value !== null);
        const indexName = aggregationIndexForDocument(document, executionScope);
        const settings = indexName ? executionScope.settingsByIndex?.get(indexName) ?? {} : {};
        const values = mapping.type === "text"
          ? raw.flatMap((value) => analyzedTokens(String(value), String(mapping.analyzer ?? "standard"), [], settings).map((token) => token.token)) : raw;
        const unique = uniqueValues(values).filter((value) => included(value) && !excluded(value));
        valueCache.set(document, unique);
        return unique;
      };
      const backgroundCounts = new Map<string, number>();
      for (const document of background) for (const value of valuesFor(document)) {
        const key = aggregationValueKey(value);
        backgroundCounts.set(key, (backgroundCounts.get(key) ?? 0) + 1);
      }
      const foreground = new Map<string, { key: unknown; documents: StoredDocument[] }>();
      for (const document of documents) for (const value of valuesFor(document)) {
        const key = aggregationValueKey(value);
        const bucket = foreground.get(key) ?? { key: value, documents: [] };
        bucket.documents.push(document);
        foreground.set(key, bucket);
      }
      const selected = [...foreground.entries()].flatMap(([encoded, bucket]) => {
        const count = bucket.documents.length;
        if (count < Math.max(minDocCount, shardMinimum) || !background.length || !documents.length) return [];
        const bgCount = backgroundCounts.get(encoded) ?? 0;
        const foregroundFrequency = count / documents.length;
        const backgroundFrequency = bgCount ? bgCount / background.length : 1 / background.length;
        const score = Math.max(0, foregroundFrequency - backgroundFrequency) * foregroundFrequency / backgroundFrequency;
        return score > 0 ? [{ ...bucket, bgCount, score }] : [];
      }).sort((left, right) => right.score - left.score || right.documents.length - left.documents.length || compareValues(left.key, right.key)).slice(0, size);
      const metadata = asObject(definition.meta);
      results[name] = {
        doc_count: documents.length, bg_count: background.length,
        buckets: selected.map((bucket) => withChildren({ key: bucket.key, doc_count: bucket.documents.length, bg_count: bucket.bgCount, score: bucket.score }, bucket.documents)),
        ...(metadata === undefined ? {} : { meta: metadata }),
      };
      continue;
    }
    if (type === "terms") {
      const unsupported = Object.keys(options).find((key) => !termsOptions.has(key));
      if (unsupported) throw new ApiError(400, "x_content_parse_exception", `[terms] unknown field [${unsupported}]`);
      const size = Number(options.size ?? 10);
      if (!Number.isSafeInteger(size) || size < 1) throw badRequest(`[size] must be greater than 0. Found [${String(options.size)}] in [${name}]`);
      const mapping = aggregationFieldMapping(field, documents, executionScope);
      const dateField = mapping?.type === "date";
      const keyFormat = typeof options.format === "string" ? options.format : typeof mapping?.format === "string" ? mapping.format : undefined;
      const accepts = termsFilter(options, name, mapping);
      const { compare, usesChildren } = termsBucketComparator(options, children, mapping?.type === "ip");
      const missingValues = uniqueValues(flatten(options.missing).filter((value) => value !== undefined && value !== null)
        .map((value) => dateField ? parseRangeDateValue(value, type, "UTC", keyFormat) : value));
      const buckets = new Map<unknown, { key: unknown; documents: StoredDocument[] }>();
      const add = (value: unknown, document?: StoredDocument) => {
        const key = aggregationMapKey(value);
        const bucket = buckets.get(key);
        if (bucket) {
          if (document) bucket.documents.push(document);
        } else if (accepts(value)) buckets.set(key, { key: value, documents: document ? [document] : [] });
      };
      for (const document of documents) {
        const raw = resolveFieldValue(document, field);
        if (raw != null && !Array.isArray(raw)) {
          add(raw, document);
          continue;
        }
        const values = uniqueValues(flatten(raw).filter((value) => value != null));
        for (const value of values.length ? values : missingValues) add(value, document);
      }
      const minimum = Number(options.min_doc_count ?? 1);
      if (minimum === 0 && currentNestedPath === null) {
        // Terms that only other documents have get an empty bucket.
        for (const document of allDocuments) for (const value of flatten(resolveFieldValue(document, field))) if (value != null) add(value);
      }
      const childAggregations = (bucketDocuments: StoredDocument[]) => children ? runAggregations(children, bucketDocuments, allDocuments,
        context, resolveValue, includeShardAggregationState, executionScope, currentNestedPath, bucketDocuments.length, true) : {};
      const ordered = [...buckets.values()]
        .filter((bucket) => includeShardAggregationState || bucket.documents.length >= minimum)
        .map(({ key, documents: bucketDocuments }) => ({
          key: typeof key === "boolean" ? Number(key) : key,
          boolean: typeof key === "boolean",
          documents: bucketDocuments,
          ...(usesChildren ? { childAggregations: childAggregations(bucketDocuments) } : {}),
        }))
        .sort(compare);
      const selected = includeShardAggregationState ? ordered : ordered.slice(0, size);
      budget.consume(selected.length);
      results[name] = {
        doc_count_error_upper_bound: 0,
        sum_other_doc_count: includeShardAggregationState ? 0 : ordered.slice(size).reduce((sum, bucket) => sum + bucket.documents.length, 0),
        buckets: selected.map((bucket) => {
          const keyAsString = bucket.boolean ? String(bucket.key === 1)
            : typeof bucket.key !== "number" ? undefined
              : dateField ? formatRangeBoundary(bucket.key, keyFormat, true, "UTC") : formattedPipelineValue(bucket.key, keyFormat);
          return {
            key: bucket.key,
            ...(keyAsString === undefined ? {} : { key_as_string: keyAsString }),
            doc_count: bucket.documents.length,
            ...(options.show_term_doc_count_error === true ? { doc_count_error_upper_bound: 0 } : {}),
            ...(bucket.childAggregations ?? childAggregations(bucket.documents)),
          };
        }),
        ...(includeShardAggregationState && mapping?.type === "ip" ? { [internalShardAggregationStateKey]: { ip: true } } : {}),
      };
      continue;
    }

    if (type === "rare_terms") {
      const allowedOptions = new Set(["field", "max_doc_count", "precision", "include", "exclude", "missing"]);
      const unsupported = Object.keys(options).find((key) => !allowedOptions.has(key));
      if (unsupported) throw badRequest(`[rare_terms] aggregation [${name}] does not support [${unsupported}]`);
      if (typeof options.field !== "string" || options.field.trim().length === 0) {
        throw badRequest(`[rare_terms] aggregation [${name}] requires a [field]`);
      }
      const maximumDocumentCount = options.max_doc_count ?? 1;
      if (typeof maximumDocumentCount !== "number" || !Number.isSafeInteger(maximumDocumentCount) || maximumDocumentCount < 1) {
        throw badRequest(`[rare_terms] aggregation [${name}] [max_doc_count] must be a positive integer`);
      }
      const precision = options.precision ?? 0.001;
      if (typeof precision !== "number" || !Number.isFinite(precision) || precision < 0.00001 || precision > 1) {
        throw badRequest(`[rare_terms] aggregation [${name}] [precision] must be between [0.00001] and [1]`);
      }
      if (options.include !== undefined && typeof options.include !== "string" && !Array.isArray(options.include)) {
        throw badRequest(`[rare_terms] aggregation [${name}] [include] must be a string or an array`);
      }
      if (options.exclude !== undefined && typeof options.exclude !== "string" && !Array.isArray(options.exclude)) {
        throw badRequest(`[rare_terms] aggregation [${name}] [exclude] must be a string or an array`);
      }
      const included = rareTermsFilter(options.include, name, "include");
      const excluded = options.exclude === undefined ? () => false : rareTermsFilter(options.exclude, name, "exclude");
      const buckets = new Map<string, { key: unknown; documents: StoredDocument[] }>();
      for (const document of documents) {
        const rawValues = flatten(resolveFieldValue(document, options.field)).filter((value) => value !== undefined && value !== null);
        const values = uniqueValues(rawValues);
        if (values.length === 0 && Object.hasOwn(options, "missing")) values.push(options.missing);
        for (const value of values) {
          if (!included(value) || excluded(value)) continue;
          const encoded = aggregationValueKey(value);
          const bucket = buckets.get(encoded) ?? { key: value, documents: [] };
          if (bucket.documents.at(-1) !== document) bucket.documents.push(document);
          buckets.set(encoded, bucket);
        }
      }
      const ordered = [...buckets.values()]
        .filter((bucket) => bucket.documents.length <= maximumDocumentCount)
        .sort((left, right) => left.documents.length - right.documents.length || compareValues(left.key, right.key));
      results[name] = {
        buckets: ordered.map((bucket) => withChildren({ key: bucket.key, doc_count: bucket.documents.length }, bucket.documents)),
      };
      continue;
    }

    if (type === "weighted_avg") {
      if (children) throw badRequest(`[weighted_avg] aggregation [${name}] cannot have sub-aggregations`);
      const allowedOptions = new Set(["value", "weight", "format", "value_type"]);
      const unsupported = Object.keys(options).find((key) => !allowedOptions.has(key));
      if (unsupported) throw badRequest(`[weighted_avg] aggregation [${name}] does not support [${unsupported}]`);
      if (options.format !== undefined && typeof options.format !== "string") {
        throw badRequest(`[weighted_avg] aggregation [${name}] [format] must be a string`);
      }
      const numericValueTypes = new Set(["byte", "short", "integer", "long", "float", "double", "number", "numeric"]);
      if (options.value_type !== undefined
        && (typeof options.value_type !== "string" || !numericValueTypes.has(options.value_type))) {
        throw badRequest(`[weighted_avg] aggregation [${name}] [value_type] must be numeric`);
      }
      const parseSource = (sourceName: "value" | "weight"): WeightedAvgValueSource => {
        const source = asObject(options[sourceName]);
        if (!source) throw badRequest(`[weighted_avg] aggregation [${name}] requires [${sourceName}] to be an object`);
        const unsupportedSourceOption = Object.keys(source).find((key) => !["field", "script", "missing"].includes(key));
        if (unsupportedSourceOption) {
          throw badRequest(`[weighted_avg] aggregation [${name}] [${sourceName}] does not support [${unsupportedSourceOption}]`);
        }
        const field = typeof source.field === "string" && source.field.length > 0 ? source.field : undefined;
        if (source.field !== undefined && field === undefined) {
          throw badRequest(`[weighted_avg] aggregation [${name}] [${sourceName}.field] must be a non-empty string`);
        }
        const hasScript = source.script !== undefined;
        if ((field !== undefined) === hasScript) {
          throw badRequest(`[weighted_avg] aggregation [${name}] [${sourceName}] requires either [field] or [script]`);
        }
        if (field !== undefined) {
          const numericMappingTypes = new Set([
            "byte", "short", "integer", "long", "unsigned_long", "half_float", "float", "double", "scaled_float", "token_count",
          ]);
          for (const document of documents) {
            const mapping = fieldMapping(aggregationMappingsForDocument(document, executionScope), field);
            if (typeof mapping?.type === "string" && !numericMappingTypes.has(mapping.type)) {
              throw badRequest(`[weighted_avg] aggregation [${name}] [${sourceName}] field [${field}] must be numeric`);
            }
          }
        }
        if (hasScript) {
          const script = typeof source.script === "string" ? undefined : asObject(source.script);
          if (source.script !== undefined && typeof source.script !== "string" && !script) {
            throw badRequest(`[weighted_avg] aggregation [${name}] [${sourceName}.script] must be a source string or script object`);
          }
          if (script?.params !== undefined && !asObject(script.params)) {
            throw badRequest(`[weighted_avg] aggregation [${name}] [${sourceName}.script.params] must be an object`);
          }
          painlessScriptInput(source.script, context);
        }
        return {
          ...(field === undefined ? {} : { field }),
          ...(hasScript ? { script: source.script } : {}),
          ...(Object.hasOwn(source, "missing") ? { missing: source.missing } : {}),
          hasMissing: Object.hasOwn(source, "missing"),
        };
      };
      const valueSource = parseSource("value");
      const weightSource = parseSource("weight");
      const weightedValueTotal: CompensatedSumState = { sum: 0, compensation: 0 };
      const weightTotal: CompensatedSumState = { sum: 0, compensation: 0 };
      for (const document of documents) {
        const scriptContext = aggregationScriptContextForDocument(document, executionScope, context);
        const values = weightedAvgNumericValues(valueSource, document, scriptContext, resolveFieldValue);
        const weights = weightedAvgNumericValues(weightSource, document, scriptContext, resolveFieldValue);
        if (values.length === 0 || weights.length === 0) continue;
        if (weights.length > 1) {
          throw badRequest("[weighted_avg] encountered more than one weight for a single document; use a script to combine multiple weights-per-doc into a single value");
        }
        const weight = weights[0]!;
        for (const value of values) {
          addCompensatedSum(weightedValueTotal, value * weight);
          addCompensatedSum(weightTotal, weight);
        }
      }
      const weightedValueSum = weightedValueTotal.sum;
      const weightSum = weightTotal.sum;
      const value = weightSum === 0 ? null : weightedValueSum / weightSum;
      const valueAsString = value === null || typeof options.format !== "string"
        ? undefined
        : formattedPipelineValue(value, options.format);
      results[name] = {
        value,
        ...(valueAsString === undefined ? {} : { value_as_string: valueAsString }),
        ...(includeShardAggregationState ? {
          [internalShardAggregationStateKey]: { weighted_value_sum: weightedValueSum, weight_sum: weightSum },
        } : {}),
      };
      continue;
    }

    if (type === "roaring_bitmap") {
      if (children) throw badRequest(`[roaring_bitmap] aggregation [${name}] does not support sub-aggregations`);
      const unsupported = Object.keys(options).find((key) => key !== "field" && key !== "missing");
      if (unsupported) throw badRequest(`[roaring_bitmap] aggregation does not support [${unsupported}]`);
      if (typeof options.field !== "string" || options.field.trim().length === 0) {
        throw badRequest(`[roaring_bitmap] aggregation [${name}] requires a [field]`);
      }
      const width = roaringBitmapAggregationFieldWidth(options.field, allDocuments, executionScope);
      if (!width) {
        results[name] = { value: null };
        continue;
      }
      const missing = options.missing === undefined
        ? undefined
        : roaringBitmapAggregationInteger(options.missing, width, options.field);
      const values = new Set<bigint>();
      for (const document of documents) {
        const rawValues = valuesForField([document], options.field, resolveFieldValue)
          .filter((value) => value !== undefined && value !== null);
        if (rawValues.length === 0 && missing !== undefined) {
          values.add(missing);
          continue;
        }
        for (const value of rawValues) values.add(roaringBitmapAggregationInteger(value, width, options.field));
      }
      const bitmap = encodePortableRoaringBitmap(values, width);
      results[name] = {
        value: bitmap,
        ...(includeShardAggregationState ? { [internalShardAggregationStateKey]: { bitmap, width } } : {}),
      };
      continue;
    }

    if (type === "geo_bounds") {
      if (children) throw badRequest(`[geo_bounds] aggregation [${name}] cannot accept sub-aggregations`);
      const allowedOptions = new Set(["field", "missing", "value_type", "valueType", "wrap_longitude"]);
      const unsupported = Object.keys(options).find((key) => !allowedOptions.has(key));
      if (unsupported) throw badRequest(`[geo_bounds] aggregation does not support [${unsupported}]`);
      if (typeof options.field !== "string" || options.field.trim().length === 0) {
        throw badRequest(`[geo_bounds] aggregation [${name}] requires a [field]`);
      }
      const valueType = options.value_type ?? options.valueType;
      if (valueType !== undefined && typeof valueType !== "string") {
        throw badRequest(`[geo_bounds] aggregation [${name}] [value_type] must be a string`);
      }
      const valueTypes = new Set([
        "string", "double", "float", "number", "numeric", "long", "integer", "short", "byte", "date", "ip", "boolean",
      ]);
      if (typeof valueType === "string" && !valueTypes.has(valueType)) {
        throw badRequest(`Unknown value type [${valueType}]`);
      }
      if (options.wrap_longitude !== undefined && typeof options.wrap_longitude !== "boolean") {
        throw badRequest(`[geo_bounds] aggregation [${name}] [wrap_longitude] must be a boolean`);
      }
      const fieldMappings = geoBoundsMappings(options.field, allDocuments, executionScope);
      const hasMappingContext = (executionScope.mappingsByIndex?.size ?? 0) > 0
        || allDocuments.some((document) => aggregationMappingsForDocument(document, executionScope) !== undefined);
      const state = emptyGeoBoundsState();
      if (!(hasMappingContext && fieldMappings.length === 0)) {
        let missingPoints: GeoPoint[] = [];
        if (Object.hasOwn(options, "missing")) {
          try {
            missingPoints = parseGeoPoints(options.missing);
          } catch (error) {
            throw badRequest(error instanceof Error ? error.message : String(error));
          }
        }
        for (const document of documents) {
          const mappings = aggregationMappingsForDocument(document, executionScope);
          const mapping = fieldMapping(mappings, options.field);
          if (hasMappingContext && !mapping) continue;
          let value = resolveFieldValue(document, options.field);
          if ((value === undefined || value === null) && mapping?.null_value !== undefined) value = mapping.null_value;
          let points: GeoPoint[];
          try {
            points = value === undefined || value === null
              ? []
              : geoBoundsPointsForValue(value, mapping);
          } catch (error) {
            throw badRequest(error instanceof Error ? error.message : String(error));
          }
          if (points.length === 0 && Object.hasOwn(options, "missing")) points = missingPoints;
          for (const point of points) addGeoBoundsPoint(state, point);
        }
      }
      results[name] = {
        ...geoBoundsResult(state, options.wrap_longitude !== false),
        ...(includeShardAggregationState ? { [internalShardAggregationStateKey]: state } : {}),
      };
      continue;
    }

    if (type === "geo_centroid") {
      if (children) throw badRequest(`[geo_centroid] aggregation [${name}] cannot accept sub-aggregations`);
      const allowedOptions = new Set(["field", "script", "missing", "value_type", "valueType"]);
      const unsupported = Object.keys(options).find((key) => !allowedOptions.has(key));
      if (unsupported) throw badRequest(`[geo_centroid] aggregation does not support [${unsupported}]`);
      const field = typeof options.field === "string" && options.field.trim().length > 0 ? options.field : undefined;
      if (options.field !== undefined && field === undefined) {
        throw badRequest(`[geo_centroid] aggregation [${name}] [field] must be a non-empty string`);
      }
      const hasScript = options.script !== undefined;
      if (field === undefined && !hasScript) {
        throw badRequest(`[geo_centroid] aggregation [${name}] requires a [field] or [script]`);
      }
      if (Object.hasOwn(options, "value_type") && Object.hasOwn(options, "valueType")) {
        throw badRequest(`[geo_centroid] aggregation [${name}] cannot specify both [value_type] and [valueType]`);
      }
      const rawValueType = options.value_type ?? options.valueType;
      if (rawValueType !== undefined && typeof rawValueType !== "string") {
        throw badRequest(`[geo_centroid] aggregation [${name}] [value_type] must be a string`);
      }
      const valueType = typeof rawValueType === "string" ? rawValueType.toLowerCase() : undefined;
      const supportedValueTypes = new Set([
        "string", "double", "float", "number", "numeric", "long", "integer", "short", "byte", "date", "ip", "boolean",
      ]);
      if (valueType !== undefined && !supportedValueTypes.has(valueType)) {
        throw badRequest(`Unknown value type [${rawValueType}]`);
      }
      if (valueType !== undefined) {
        throw badRequest(`[geo_centroid] aggregation does not support [value_type] [${valueType}]`);
      }
      const fieldMappings = field === undefined ? [] : geoCentroidMappings(field, allDocuments, executionScope);
      const hasMappingContext = (executionScope.mappingsByIndex?.size ?? 0) > 0
        || allDocuments.some((document) => aggregationMappingsForDocument(document, executionScope) !== undefined);
      const state = emptyGeoCentroidAccumulator();
      if (!(field !== undefined && hasMappingContext && fieldMappings.length === 0)) {
        let missingPoints: GeoPoint[] = [];
        if (Object.hasOwn(options, "missing")) {
          try {
            missingPoints = parseGeoPoints(options.missing);
          } catch (error) {
            throw badRequest(error instanceof Error ? error.message : String(error));
          }
        }
        for (const document of documents) {
          const mappings = aggregationMappingsForDocument(document, executionScope);
          const mapping = field === undefined ? undefined : fieldMapping(mappings, field);
          if (field !== undefined && hasMappingContext && !mapping) continue;
          const documentState = emptyGeoCentroidAccumulator();
          try {
            if (hasScript) {
              const scriptContext = mappings ? { ...context, mappings } : context;
              let scriptInputs: unknown[];
              if (field === undefined) {
                scriptInputs = [undefined];
              } else {
                let value = resolveFieldValue(document, field);
                if ((value === undefined || value === null) && mapping?.null_value !== undefined) value = mapping.null_value;
                if (value === undefined || value === null) {
                  scriptInputs = [];
                } else if (mapping?.type === "geo_point") {
                  scriptInputs = parseGeoPoints(value, {
                    coerce: mapping.ignore_malformed === true,
                    ignoreMalformed: mapping.ignore_malformed === true,
                    ignoreZ: mapping.ignore_z_value !== false,
                  }).map((point) => ({ __painlessGeoPoint: true, lat: point.lat, lon: point.lon }));
                } else {
                  scriptInputs = [value];
                }
              }
              for (const scriptInput of scriptInputs) {
                const result = runQueryScript(options.script, "aggs", document, scriptContext, 1, {}, undefined, scriptInput);
                if (result !== undefined && result !== null) addGeoCentroidFieldValue(documentState, result, mapping);
              }
            } else {
              const value = resolveFieldValue(document, field!);
              const mappedValue = (value === undefined || value === null) && mapping?.null_value !== undefined
                ? mapping.null_value
                : value;
              if (mappedValue !== undefined && mappedValue !== null) addGeoCentroidFieldValue(documentState, mappedValue, mapping);
            }
          } catch (error) {
            throw badRequest(error instanceof Error ? error.message : String(error));
          }
          if (documentState.count === 0 && Object.hasOwn(options, "missing")) {
            for (const point of missingPoints) addGeoCentroidValue(documentState, 0, point.lat, point.lon, 1);
          }
          if (documentState.dimension !== null) {
            mergeGeoCentroidState(state, {
              dimension: documentState.dimension,
              count: documentState.count,
              weighted_latitude: documentState.weightedLatitude.sum,
              weighted_longitude: documentState.weightedLongitude.sum,
              weight: documentState.weight.sum,
            });
          }
        }
      }
      results[name] = {
        ...geoCentroidResult(state),
        ...(includeShardAggregationState ? {
          [internalShardAggregationStateKey]: {
            dimension: state.dimension,
            count: state.count,
            weighted_latitude: state.weightedLatitude.sum,
            weighted_longitude: state.weightedLongitude.sum,
            weight: state.weight.sum,
          },
        } : {}),
      };
      continue;
    }

    if (type === "top_metrics") {
      if (children) throw badRequest(`[top_metrics] aggregation [${name}] cannot have sub-aggregations`);
      const unsupported = Object.keys(options).find((key) => !["metrics", "sort", "size"].includes(key));
      if (unsupported) throw badRequest(`[top_metrics] aggregation [${name}] does not support [${unsupported}]`);

      const rawMetrics = Array.isArray(options.metrics) ? options.metrics : [options.metrics];
      if (rawMetrics.length === 0 || rawMetrics.some((metric) => !asObject(metric))) {
        throw badRequest(`[top_metrics] aggregation [${name}] requires [metrics]`);
      }
      const metricFields = rawMetrics.map((rawMetric, index) => {
        const metric = asObject(rawMetric)!;
        const unknown = Object.keys(metric).find((key) => !["field", "missing"].includes(key));
        if (unknown) throw badRequest(`[top_metrics] aggregation [${name}] metric [${index}] does not support [${unknown}]`);
        if (typeof metric.field !== "string" || metric.field.trim().length === 0) {
          throw badRequest(`[top_metrics] aggregation [${name}] metric [${index}] requires a [field]`);
        }
        return { field: metric.field, missing: metric.missing, hasMissing: Object.hasOwn(metric, "missing") };
      });
      const sortDefinitions: unknown[] = Array.isArray(options.sort) ? options.sort : options.sort === undefined ? [] : [options.sort];
      const sortEntries: Array<[string, unknown]> = [];
      for (const entry of sortDefinitions) {
        if (typeof entry === "string") {
          sortEntries.push([entry, entry === "_score" ? "desc" : "asc"]);
          continue;
        }
        const object = asObject(entry);
        if (object) sortEntries.push(...Object.entries(object));
      }
      if (sortEntries.length !== 1 || typeof sortEntries[0]![0] !== "string" || sortEntries[0]![0].startsWith("_")) {
        throw badRequest(`[top_metrics] aggregation [${name}] requires a single field in [sort]`);
      }
      const sortField = sortEntries[0]![0] as string;
      const rawSortOptions = sortEntries[0]![1];
      const sortOptions = asObject(rawSortOptions);
      const unsupportedSortOption = sortOptions && Object.keys(sortOptions).find((key) => !["order", "missing", "mode"].includes(key));
      if (unsupportedSortOption) {
        throw badRequest(`[top_metrics] aggregation [${name}] sort does not support [${unsupportedSortOption}]`);
      }
      const rawOrder = sortOptions?.order ?? rawSortOptions;
      const order = rawOrder === undefined ? "asc" : String(rawOrder).toLowerCase();
      if (order !== "asc" && order !== "desc") {
        throw badRequest(`[top_metrics] aggregation [${name}] sort order must be [asc] or [desc]`);
      }
      const sortMode = sortOptions?.mode === undefined ? (order === "asc" ? "min" : "max") : String(sortOptions.mode).toLowerCase();
      if (!["min", "max", "sum", "avg", "median"].includes(sortMode)) {
        throw badRequest(`[top_metrics] aggregation [${name}] sort mode [${sortMode}] is not supported`);
      }
      const configuredMaximums = [...(executionScope.settingsByIndex?.values() ?? [])]
        .map((settings) => searchIndexSetting(settings, "index.top_metrics_max_size"))
        .filter((value) => value !== undefined && value !== null)
        .map(Number);
      for (const maximum of configuredMaximums) {
        if (!Number.isSafeInteger(maximum) || maximum < 1) {
          throw badRequest("index setting [index.top_metrics_max_size] must be a positive integer");
        }
      }
      const maximumSize = configuredMaximums.length === 0
        ? 10
        : configuredMaximums.reduce((minimum, maximum) => Math.min(minimum, maximum), 2_147_483_647);
      const size = options.size === undefined ? 1 : options.size;
      if (typeof size !== "number" || !Number.isSafeInteger(size) || size < 1 || size > maximumSize) {
        throw badRequest(`[top_metrics] aggregation [${name}] [size] must be between 1 and ${maximumSize}`);
      }

      const allowedMetricTypes = new Set([
        "boolean", "ip", "keyword", "constant_keyword", "date", "date_nanos", "byte", "short", "integer", "long",
        "unsigned_long", "half_float", "float", "double", "scaled_float", "token_count",
      ]);
      const allowedSortTypes = new Set([
        "date", "date_nanos", "byte", "short", "integer", "long", "unsigned_long", "half_float", "float", "double", "scaled_float", "token_count",
      ]);
      const numericTypes = new Set([
        "byte", "short", "integer", "long", "unsigned_long", "half_float", "float", "double", "scaled_float", "token_count",
      ]);
      for (const document of documents) {
        const mappings = aggregationMappingsForDocument(document, executionScope);
        const sortMapping = fieldMapping(mappings, sortField);
        if (typeof sortMapping?.type === "string" && !allowedSortTypes.has(sortMapping.type)) {
          throw badRequest(`[top_metrics] aggregation [${name}] cannot sort on field [${sortField}] of type [${sortMapping.type}]`);
        }
        if (sortMapping && ["sum", "avg", "median"].includes(sortMode) && !numericTypes.has(String(sortMapping.type))) {
          throw badRequest(`[top_metrics] aggregation [${name}] sort mode [${sortMode}] requires a numeric field`);
        }
        for (const metric of metricFields) {
          const mapping = fieldMapping(mappings, metric.field);
          if (typeof mapping?.type === "string" && !allowedMetricTypes.has(mapping.type)) {
            throw badRequest(`[top_metrics] aggregation [${name}] cannot return field [${metric.field}] of type [${mapping.type}]`);
          }
        }
      }

      const sortValues = new Map<StoredDocument, unknown>();
      for (const document of documents) {
        const values = flatten(resolveFieldValue(document, sortField)).filter((value) => value !== undefined && value !== null);
        let value: unknown;
        if (values.length === 0) {
          value = sortOptions?.missing === "_first" || sortOptions?.missing === "_last"
            ? undefined
            : sortOptions?.missing;
        }
        else if (["sum", "avg", "median"].includes(sortMode)) {
          const numbers = values.map(Number).filter(Number.isFinite).sort((left, right) => left - right);
          const middle = Math.floor(numbers.length / 2);
          value = sortMode === "sum" ? numbers.reduce((sum, number) => sum + number, 0)
            : sortMode === "avg" ? numbers.reduce((sum, number) => sum + number, 0) / numbers.length
              : numbers.length === 0 ? undefined : numbers.length % 2 ? numbers[middle] : (numbers[middle - 1]! + numbers[middle]!) / 2;
        } else {
          value = values.reduce((best, current) => (sortMode === "max" ? compareValues(current, best) > 0 : compareValues(current, best) < 0) ? current : best);
        }
        sortValues.set(document, value);
      }
      const compareTopMetrics = (left: StoredDocument, right: StoredDocument): number => {
        const leftValue = sortValues.get(left);
        const rightValue = sortValues.get(right);
        const leftMissing = leftValue === undefined || leftValue === null;
        const rightMissing = rightValue === undefined || rightValue === null;
        if (leftMissing !== rightMissing) {
          const missingFirst = sortOptions?.missing === "_first";
          return leftMissing === missingFirst ? -1 : 1;
        }
        if (leftMissing) return left.id.localeCompare(right.id);
        return compareValues(leftValue, rightValue) * (order === "asc" ? 1 : -1) || left.id.localeCompare(right.id);
      };
      const top = [...documents].sort(compareTopMetrics).slice(0, size).map((document) => {
        const values: Record<string, unknown> = {};
        const mappings = aggregationMappingsForDocument(document, executionScope);
        const normalizeDate = (value: unknown, mapping: Record<string, unknown> | undefined): unknown => {
          if ((mapping?.type === "date" || mapping?.type === "date_nanos") && typeof value === "number" && Number.isFinite(value)) {
            return new Date(value).toISOString();
          }
          if ((mapping?.type === "date" || mapping?.type === "date_nanos") && typeof value === "string") {
            const timestamp = dateMillis(value);
            if (Number.isFinite(timestamp)) return new Date(timestamp).toISOString();
          }
          return value;
        };
        const sortValue = normalizeDate(sortValues.get(document), fieldMapping(mappings, sortField));
        for (const metric of metricFields) {
          const rawValues = flatten(resolveFieldValue(document, metric.field)).filter((value) => value !== undefined && value !== null);
          const mapping = fieldMapping(mappings, metric.field);
          let value: unknown = rawValues[0];
          if (value === undefined && metric.hasMissing) value = metric.missing;
          if (value !== undefined) {
            values[metric.field] = normalizeDate(value, mapping);
          }
        }
        return { sort: [sortValue ?? null], metrics: values };
      });
      results[name] = { top };
      continue;
    }

    if (type === "value_count") {
      const valuesByDocument = documents.map((document) =>
        flatten(resolveFieldValue(document, field)).filter((value) => value !== undefined && value !== null));
      const missingCount = Object.hasOwn(options, "missing") && options.missing !== undefined && options.missing !== null
        ? valuesByDocument.filter((values) => values.length === 0).length
        : 0;
      results[name] = { value: valuesByDocument.reduce((count, values) => count + values.length, missingCount) };
      continue;
    }
    if (["sum", "avg", "min", "max", "stats", "extended_stats"].includes(type ?? "")) {
      const hasMissing = Object.hasOwn(options, "missing") && options.missing !== undefined && options.missing !== null;
      const mapping = aggregationFieldMapping(field, documents, executionScope);
      const dateField = mapping?.type === "date" || mapping?.type === "date_nanos";
      const dateFormat = typeof mapping?.format === "string" ? mapping.format : undefined;
      const values: number[] = [];
      for (const document of documents) {
        const raw = resolveFieldValue(document, field);
        if (typeof raw === "number") {
          if (Number.isFinite(raw)) values.push(raw);
          continue;
        }
        const items = flatten(raw).filter((value) => value != null);
        for (const value of !items.length && hasMissing ? [options.missing] : items) {
          const number = dateField && !(items.length && typeof value === "number")
            ? parseRangeDateValue(value, type!, "UTC", dateFormat) : Number(value);
          if (Number.isFinite(number)) values.push(number);
        }
      }
      const stats = statsFor(values);
      const valueFormat: MetricFormat = { format: typeof options.format === "string" ? options.format : dateFormat, date: dateField };
      const formatState = includeShardAggregationState && (dateField || valueFormat.format !== undefined)
        ? { value_format: { ...(valueFormat.format === undefined ? {} : { format: valueFormat.format }), date: dateField } } : undefined;
      if (type === "stats") {
        results[name] = {
          ...stats, ...metricStrings(stats as unknown as Record<string, unknown>, valueFormat),
          ...(formatState ? { [internalShardAggregationStateKey]: formatState } : {}),
        };
      } else if (type === "sum") {
        results[name] = {
          ...singleMetric(stats.sum ?? 0, valueFormat),
          ...(formatState ? { [internalShardAggregationStateKey]: formatState } : {}),
        };
      } else if (type === "avg") {
        results[name] = {
          ...singleMetric(stats.avg ?? null, valueFormat),
          ...(includeShardAggregationState ? { [internalShardAggregationStateKey]: { sum: stats.sum, count: values.length, ...formatState } } : {}),
        };
      } else if (type === "min" || type === "max") {
        results[name] = singleMetric((type === "min" ? stats.min : stats.max) ?? null, valueFormat);
      }
      else {
        const variance = values.length ? values.reduce((sum, value) => sum + (value - Number(stats.avg)) ** 2, 0) / values.length : null;
        const standardDeviation = variance === null ? null : Math.sqrt(variance);
        results[name] = {
          ...stats,
          sum_of_squares: values.reduce((sum, value) => sum + value * value, 0),
          variance,
          variance_population: variance,
          variance_sampling: values.length > 1 ? values.reduce((sum, value) => sum + (value - Number(stats.avg)) ** 2, 0) / (values.length - 1) : null,
          std_deviation: standardDeviation,
          std_deviation_population: standardDeviation,
          std_deviation_sampling: values.length > 1 ? Math.sqrt(values.reduce((sum, value) => sum + (value - Number(stats.avg)) ** 2, 0) / (values.length - 1)) : null,
          std_deviation_bounds: standardDeviation === null ? null : {
            upper: Number(stats.avg) + 2 * standardDeviation,
            lower: Number(stats.avg) - 2 * standardDeviation,
          },
          ...(includeShardAggregationState ? {
            __internal_shard_aggregation_state: {
              sum: stats.sum,
              count: values.length,
              sum_of_squares: values.reduce((sum, value) => sum + value * value, 0),
              squared_deviation_sum: values.reduce((sum, value) => sum + (value - Number(stats.avg)) ** 2, 0),
            },
          } : {}),
        };
      }
      continue;
    }
    if (type === "cardinality") {
      const values = uniqueValues(valuesForField(documents, field, resolveFieldValue).filter((value) => value !== undefined && value !== null));
      results[name] = {
        value: values.length,
        ...(includeShardAggregationState ? { __internal_shard_aggregation_state: { values } } : {}),
      };
      continue;
    }
    if (type === "matrix_stats") {
      const fields = Array.isArray(options.fields) && options.fields.every((value) => typeof value === "string")
        ? options.fields as string[]
        : [];
      if (fields.length === 0 || fields.some((value) => value.length === 0) || new Set(fields).size !== fields.length) {
        throw badRequest(`[matrix_stats] aggregation [${name}] requires a non-empty list of unique field names`);
      }
      const allowedOptions = new Set(["fields", "mode", "missing", "sql_metric"]);
      const unsupported = Object.keys(options).find((key) => !allowedOptions.has(key));
      if (unsupported) throw badRequest(`[matrix_stats] aggregation does not support [${unsupported}]`);
      const mode = options.mode === undefined ? "avg" : options.mode;
      if (typeof mode !== "string" || !["avg", "min", "max", "sum", "median"].includes(mode)) {
        throw badRequest(`[matrix_stats] aggregation [${name}] has invalid [mode] [${String(mode)}]`);
      }
      const missing = options.missing === undefined ? {} : asObject(options.missing);
      if (!missing) throw badRequest(`[matrix_stats] aggregation [${name}] [missing] must be an object`);
      const sqlMetric = options.sql_metric;
      if (sqlMetric !== undefined && !["kurtosis", "skewness"].includes(String(sqlMetric))) {
        throw badRequest(`[matrix_stats] aggregation [${name}] has invalid [sql_metric] [${String(sqlMetric)}]`);
      }
      const rows: Array<Record<string, number>> = [];
      for (const document of documents) {
        const row: Record<string, number> = {};
        for (const name of fields) {
          const values = flatten(resolveFieldValue(document, name))
            .filter((value) => value !== null && value !== undefined)
            .map(Number)
            .filter(Number.isFinite);
          let value: number | undefined;
          if (values.length === 0 && Object.hasOwn(missing, name)) {
            const configuredMissing = Number(missing[name]);
            if (!Number.isFinite(configuredMissing)) throw badRequest(`[matrix_stats] aggregation [${name}] missing value must be numeric`);
            value = configuredMissing;
          } else if (values.length > 0) {
            if (mode === "avg") value = values.reduce((sum, current) => sum + current, 0) / values.length;
            else if (mode === "sum") value = values.reduce((sum, current) => sum + current, 0);
            else if (mode === "min") value = minimumNumber(values);
            else if (mode === "max") value = maximumNumber(values);
            else value = percentileValues([...values].sort((left, right) => left - right), [50])["50"] ?? undefined;
          }
          if (value !== undefined && Number.isFinite(value)) row[name] = value;
        }
        if (Object.keys(row).length > 0) rows.push(row);
      }
      results[name] = {
        ...matrixStatsResult(rows, fields, typeof sqlMetric === "string" ? sqlMetric : undefined),
        ...(includeShardAggregationState ? { [internalShardAggregationStateKey]: { rows } } : {}),
      };
      continue;
    }
    if (type === "median_absolute_deviation") {
      const values = aggregationNumericValues(options, documents, field, context, resolveFieldValue, executionScope);
      const method = percentileAggregationMethod(options, name, "median_absolute_deviation");
      const state = createTDigestState(values, method.compression);
      results[name] = {
        value: tdigestMedianAbsoluteDeviation(state, method.compression),
        ...(includeShardAggregationState ? { [internalShardAggregationStateKey]: { tdigest: state } } : {}),
      };
      continue;
    }
    if (type === "percentiles") {
      const values = aggregationNumericValues(options, documents, field, context, resolveFieldValue, executionScope);
      const percents = percentileAggregationPercents(options, name);
      const method = percentileAggregationMethod(options, name, "percentiles");
      if (method.method === "hdr" && values.some((value) => value < 0)) {
        throw badRequest("Negative values are not supported by HDR aggregation");
      }
      const tdigest = method.method === "tdigest" ? createTDigestState(values, method.compression) : undefined;
      const hdrBuckets = method.method === "hdr" ? createHDRBuckets(values, method.significantDigits) : undefined;
      results[name] = {
        ...percentileAggregationResult(tdigest
          ? tdigestPercentiles(tdigest, percents)
          : hdrPercentiles(hdrBuckets ?? [], percents), percents, options, name),
        ...(includeShardAggregationState ? {
          [internalShardAggregationStateKey]: tdigest ? { tdigest } : { hdr_buckets: hdrBuckets },
        } : {}),
      };
      continue;
    }
    if (type === "percentile_ranks") {
      const values = aggregationNumericValues(options, documents, field, context, resolveFieldValue, executionScope);
      const rawTargets = percentileAggregationTargets(options, name);
      const method = percentileAggregationMethod(options, name, "percentile_ranks");
      if (method.method === "hdr" && values.some((value) => value < 0)) {
        throw badRequest("Negative values are not supported by HDR aggregation");
      }
      if (options.keyed !== undefined && typeof options.keyed !== "boolean") {
        throw badRequest(`[percentile_ranks] aggregation [${name}] [keyed] must be a boolean`);
      }
      const tdigest = method.method === "tdigest" ? createTDigestState(values, method.compression) : undefined;
      const hdrBuckets = method.method === "hdr" ? createHDRBuckets(values, method.significantDigits) : undefined;
      const rankValues = tdigest
        ? tdigestRanks(tdigest, rawTargets)
        : hdrRanks(hdrBuckets ?? [], rawTargets, method.significantDigits);
      const ranks = rawTargets.map((target, position) => [target, rankValues[position]!] as const);
      results[name] = {
        values: options.keyed === false
          ? ranks.map(([key, value]) => ({ key, value }))
          : Object.fromEntries(ranks.map(([key, value]) => [percentileKey(key), value])),
        ...(includeShardAggregationState ? {
          [internalShardAggregationStateKey]: tdigest ? { tdigest } : { hdr_buckets: hdrBuckets },
        } : {}),
      };
      continue;
    }
    if (type === "geohash_grid") {
      const unsupported = Object.keys(options).find((key) => !["field", "precision", "size", "shard_size", "bounds"].includes(key));
      if (unsupported) throw badRequest(`[geohash_grid] aggregation [${name}] does not support [${unsupported}]`);
      if (!field || typeof options.field !== "string") throw badRequest(`[geohash_grid] aggregation [${name}] requires a [field]`);
      const mapping = aggregationFieldMapping(field, allDocuments, executionScope);
      if (mapping && !["geo_point", "geo_shape"].includes(String(mapping.type))) throw badRequest(`field [${field}] is not mapped as [geo_point] or [geo_shape]`);
      if (mapping?.doc_values === false) throw badRequest(`field [${field}] does not have doc values`);
      let precision = Number(options.precision ?? 5);
      if (typeof options.precision === "string" && /[a-z]/iu.test(options.precision)) {
        let distance: number;
        try { distance = parseDistanceMeters(options.precision); } catch { throw badRequest(`[geohash_grid] invalid [precision]`); }
        const diagonals = [7_080_000, 1_400_000, 221_000, 43_700, 6_930, 1_370, 216, 42.7, 6.8, 1.34, 0.211, 0.0415];
        precision = diagonals.findIndex((diagonal) => diagonal <= distance) + 1;
      }
      if (!Number.isInteger(precision) || precision < 1 || precision > 12) throw badRequest(`[geohash_grid] [precision] must be between 1 and 12`);
      const size = options.size ?? 10_000;
      const shardSize = options.shard_size ?? size;
      if (typeof size !== "number" || !Number.isSafeInteger(size) || size < 1
        || typeof shardSize !== "number" || !Number.isSafeInteger(shardSize) || shardSize < 1) {
        throw badRequest(`[geohash_grid] [size] and [shard_size] must be positive integers`);
      }
      const bounds = options.bounds === undefined ? undefined : geoBoundingBox(options.bounds, "STRICT");
      if (bounds && (bounds.top > 90 || bounds.bottom < -90 || bounds.top < bounds.bottom
        || bounds.left < -180 || bounds.left > 180 || bounds.right < -180 || bounds.right > 180)) {
        throw badRequest(`[geohash_grid] invalid [bounds]`);
      }
      const boundsShapes = bounds ? geoBoundingBoxShapes(bounds) : [undefined];
      const buckets = new Map<string, StoredDocument[]>();
      for (const document of documents) {
        const documentMapping = fieldMapping(aggregationMappingsForDocument(document, executionScope), field);
        if (!documentMapping) continue;
        const value = resolveFieldValue(document, field);
        if (value === undefined || value === null) continue;
        const keys = new Set<string>();
        if (documentMapping.type === "geo_point" && !bounds) {
          for (const point of parseGeoPoints(value, { ignoreMalformed: documentMapping.ignore_malformed === true })) keys.add(encodeGeohash(point, precision));
        } else {
          const geometry = documentMapping.type === "geo_shape"
            ? parseGeoShape(value, { coerce: documentMapping.coerce === true, ignoreZ: documentMapping.ignore_z_value !== false, orientation: documentMapping.orientation })
            : geoShapeFromPoints(parseGeoPoints(value, { ignoreMalformed: documentMapping.ignore_malformed === true }));
          for (const boundsShape of boundsShapes) {
            const cells = esqlSpatialGridCells(geometry, "geohash", precision, boundsShape);
            if (cells.truncated) throw badRequest(`[geohash_grid] shape exceeds the supported cell count`);
            for (const cell of cells.values) keys.add(String(stringifyEsqlSpatialGrid(cell, "geohash")));
          }
        }
        for (const key of keys) {
          const bucket = buckets.get(key) ?? [];
          bucket.push(document);
          buckets.set(key, bucket);
        }
      }
      const selected = [...buckets.entries()].sort(([leftKey, left], [rightKey, right]) => right.length - left.length || leftKey.localeCompare(rightKey)).slice(0, size);
      const metadata = asObject(definition.meta);
      results[name] = {
        buckets: selected.map(([key, bucket]) => withChildren({ key, doc_count: bucket.length }, bucket)),
        ...(metadata === undefined ? {} : { meta: metadata }),
      };
      continue;
    }
    if (type === "ip_range") {
      const unsupported = Object.keys(options).find((key) => !["field", "ranges", "keyed", "missing"].includes(key));
      if (unsupported) throw badRequest(`[ip_range] aggregation [${name}] does not support [${unsupported}]`);
      if (!field || typeof options.field !== "string") throw badRequest(`[ip_range] aggregation [${name}] requires a [field]`);
      const mapping = aggregationFieldMapping(field, allDocuments, executionScope);
      if (mapping && mapping.type !== "ip") throw badRequest(`field [${field}] is not mapped as [ip]`);
      if (options.keyed !== undefined && typeof options.keyed !== "boolean") throw badRequest(`[ip_range] [keyed] must be a boolean`);
      if (!Array.isArray(options.ranges) || options.ranges.length === 0) throw badRequest(`No [ranges] specified for the [${name}] aggregation`);
      const parseAddress = (value: unknown): bigint | undefined => {
        if (value === undefined || value === null) return undefined;
        const address = typeof value === "string" ? parseIpAddress(value) : undefined;
        if (!address) throw badRequest(`invalid IP address [${String(value)}]`);
        return ipAddressValue(address);
      };
      const missing = parseAddress(options.missing);
      const ranges = options.ranges.map((rawRange) => {
        const range = asObject(rawRange);
        if (!range || Object.keys(range).some((key) => !["key", "from", "to", "mask"].includes(key))) {
          throw badRequest(`[ip_range] aggregation [${name}] contains an invalid range`);
        }
        if (range.key !== undefined && typeof range.key !== "string") throw badRequest(`[ip_range] [key] must be a string`);
        let from: bigint | undefined;
        let to: bigint | undefined;
        if (range.mask !== undefined) {
          const network = typeof range.mask === "string" ? parseIpCidr(range.mask) : undefined;
          if (!network || range.from !== undefined || range.to !== undefined) throw badRequest(`[ip_range] invalid [mask]`);
          from = network.lower;
          to = network.upper === (1n << 128n) - 1n ? undefined : network.upper + 1n;
        } else {
          from = parseAddress(range.from);
          to = parseAddress(range.to);
        }
        const key = typeof range.key === "string" ? range.key : typeof range.mask === "string" ? range.mask
          : `${from === undefined ? "*" : formatIpAddressValue(from)}-${to === undefined ? "*" : formatIpAddressValue(to)}`;
        return { from, to, key };
      }).sort((left, right) => left.from === right.from ? 0 : left.from === undefined ? -1 : right.from === undefined ? 1 : left.from < right.from ? -1 : 1);
      const buckets = ranges.map(({ from, to, key }) => {
        const selected = documents.filter((document) => {
          const values = flatten(resolveFieldValue(document, field)).filter((value) => value !== undefined && value !== null);
          const addresses = values.length ? values.map(parseAddress) : [missing];
          return addresses.some((address) => address !== undefined && (from === undefined || address >= from) && (to === undefined || address < to));
        });
        const bucket = withChildren({
          ...(options.keyed === true ? {} : { key }),
          ...(from === undefined ? {} : { from: formatIpAddressValue(from) }),
          ...(to === undefined ? {} : { to: formatIpAddressValue(to) }),
          doc_count: selected.length,
        }, selected);
        return { key, bucket };
      });
      const metadata = asObject(definition.meta);
      results[name] = {
        buckets: options.keyed === true ? Object.fromEntries(buckets.map(({ key, bucket }) => [key, bucket])) : buckets.map(({ bucket }) => bucket),
        ...(metadata === undefined ? {} : { meta: metadata }),
      };
      continue;
    }
    if (type === "range" || type === "date_range") {
      const allowedOptions = new Set(["field", "ranges", "keyed", "format", "missing", ...(type === "date_range" ? ["time_zone"] : [])]);
      const unsupportedOption = Object.keys(options).find((key) => !allowedOptions.has(key));
      if (unsupportedOption !== undefined) throw badRequest(`[${type}] aggregation [${name}] does not support [${unsupportedOption}]`);
      if (!field) throw badRequest(`[${type}] aggregation [${name}] requires a non-empty [field]`);
      if (options.format !== undefined && (typeof options.format !== "string" || options.format.length === 0)) {
        throw badRequest(`[${type}] aggregation [${name}] [format] must be a non-empty string`);
      }
      if (options.keyed !== undefined && typeof options.keyed !== "boolean") {
        throw badRequest(`[${type}] aggregation [${name}] [keyed] must be a boolean`);
      }
      if (!Array.isArray(options.ranges) || options.ranges.length === 0) {
        throw badRequest(`No [ranges] specified for the [${name}] aggregation`);
      }
      const mapping = aggregationFieldMapping(field, documents, executionScope);
      const dateField = type === "date_range" || mapping?.type === "date" || mapping?.type === "date_nanos";
      const format = typeof options.format === "string"
        ? options.format
        : typeof mapping?.format === "string" ? mapping.format : undefined;
      const documentDateFormat = typeof mapping?.format === "string" ? mapping.format : undefined;
      let timeZone = "UTC";
      if (type === "date_range" && options.time_zone !== undefined) {
        if (typeof options.time_zone !== "string" || options.time_zone.length === 0) {
          throw badRequest(`[date_range] aggregation [${name}] [time_zone] must be a non-empty string`);
        }
        try { new Intl.DateTimeFormat("en-US", { timeZone: options.time_zone }); }
        catch { throw badRequest(`[date_range] aggregation [${name}] has invalid [time_zone] [${options.time_zone}]`); }
        timeZone = options.time_zone;
      }
      const parseBound = (value: unknown): number | undefined => {
        if (value === undefined) return undefined;
        return dateField
          ? parseRangeDateValue(value, type, timeZone, format)
          : parseRangeNumber(value, type, format);
      };
      const parsedRanges = options.ranges.map((rawRange, index) => {
        const range = asObject(rawRange);
        if (!range) throw badRequest(`[${type}] aggregation [${name}] range [${index}] must be an object`);
        const unsupportedRangeOption = Object.keys(range).find((key) => !["key", "from", "to"].includes(key));
        if (unsupportedRangeOption !== undefined) {
          throw badRequest(`[${type}] aggregation [${name}] range [${index}] does not support [${unsupportedRangeOption}]`);
        }
        if (range.key !== undefined && typeof range.key !== "string") {
          throw badRequest(`[${type}] aggregation [${name}] range [${index}] [key] must be a string`);
        }
        const from = parseBound(range.from);
        const to = parseBound(range.to);
        return { range, from: from ?? Number.NEGATIVE_INFINITY, to: to ?? Number.POSITIVE_INFINITY, index };
      }).sort((left, right) => left.from - right.from || left.to - right.to || left.index - right.index);
      const missing = Object.hasOwn(options, "missing") ? options.missing : undefined;
      const missingValue = Object.hasOwn(options, "missing")
        ? dateField ? parseRangeDateValue(missing, type, timeZone, format) : parseRangeNumber(missing, type, format)
        : undefined;
      const buckets = parsedRanges.map(({ range, from, to }) => {
        const selected = documents.filter((document) => {
          const fieldValues = flatten(resolveFieldValue(document, field)).filter((value) => value !== undefined && value !== null);
          const values = fieldValues.length > 0 ? fieldValues : Object.hasOwn(options, "missing") ? [missing] : [];
          return values.some((value) => {
            const numericValue = Object.hasOwn(options, "missing") && fieldValues.length === 0
              ? missingValue!
              : dateField ? typeof value === "number" ? value : parseRangeDateValue(value, type, "UTC", documentDateFormat)
                : parseRangeNumber(value, type, format);
            return numericValue >= from && numericValue < to;
          });
        });
        const fromAsString = formatRangeBoundary(from, format, dateField, timeZone);
        const toAsString = formatRangeBoundary(to, format, dateField, timeZone);
        const key = typeof range.key === "string" ? range.key : `${fromAsString ?? "*"}-${toAsString ?? "*"}`;
        const formatted = dateField || format !== undefined;
        const bucket = withChildren({
          key,
          ...(Number.isFinite(from) ? { from } : {}),
          ...(fromAsString === undefined || !formatted ? {} : { from_as_string: fromAsString }),
          ...(Number.isFinite(to) ? { to } : {}),
          ...(toAsString === undefined || !formatted ? {} : { to_as_string: toAsString }),
          doc_count: selected.length,
        }, selected);
        if (options.keyed === true) delete bucket.key;
        return { key, bucket };
      });
      const bucketsResult = options.keyed === true
        ? Object.fromEntries(buckets.map(({ key, bucket }) => [key, bucket]))
        : buckets.map(({ bucket }) => bucket);
      const metadata = asObject(definition.meta);
      results[name] = {
        buckets: bucketsResult,
        ...(metadata === undefined ? {} : { meta: metadata }),
      };
      continue;
    }
    if (type === "composite") {
      if (Object.keys(options).some((key) => !["sources", "size", "after"].includes(key))) {
        const unsupported = Object.keys(options).find((key) => !["sources", "size", "after"].includes(key));
        throw badRequest(`[composite] aggregation [${name}] does not support [${unsupported}]`);
      }
      if (!Array.isArray(options.sources) || options.sources.length === 0) {
        throw badRequest(`[composite] aggregation [${name}] requires a non-empty [sources] array`);
      }
      const sourceDefinitions = options.sources.flatMap((rawSource) => {
        const source = asObject(rawSource);
        if (!source || Object.keys(source).length !== 1) throw badRequest(`[composite] aggregation [${name}] sources must each contain one named source`);
        const [sourceName, rawSourceDefinition] = Object.entries(source)[0] ?? [];
        const sourceDefinition = asObject(rawSourceDefinition);
        if (!sourceName || !sourceDefinition || Object.keys(sourceDefinition).length !== 1) {
          throw badRequest(`[composite] aggregation [${name}] source definitions must use one supported source type`);
        }
        const [sourceType, rawSourceOptions] = Object.entries(sourceDefinition)[0] ?? [];
        const sourceOptions = asObject(rawSourceOptions);
        if (!sourceOptions || !["terms", "histogram", "date_histogram", "geotile_grid"].includes(sourceType ?? "")) {
          throw badRequest(`[composite] aggregation [${name}] source [${sourceType ?? ""}] is not supported`);
        }
        return [{ name: sourceName, type: sourceType!, options: sourceOptions }];
      });
      const geoTileParameters = new Map<string, { precision: number; bounds?: GeoBoundingBox }>();
      const geoTileMappings = new Map<string, Record<string, unknown> | undefined>();
      const compositeFields = new Map<string, string | undefined>();
      const compositeValueTypes = new Map<string, string | undefined>();
      const compositeMappings = new Map<string, Record<string, unknown> | undefined>();
      for (const source of sourceDefinitions) {
        const commonOptions = ["field", "script", "value_type", "valueType", "order", "missing_bucket", "missing_order"];
        const allowedOptions = source.type === "terms"
          ? commonOptions
          : source.type === "histogram"
            ? [...commonOptions, "interval"]
            : source.type === "date_histogram"
              ? [...commonOptions, "fixed_interval", "calendar_interval", "time_zone", "offset", "format"]
              : [...commonOptions, "precision", "bounds"];
        const unsupported = Object.keys(source.options).find((key) => !allowedOptions.includes(key));
        if (unsupported !== undefined) {
          throw badRequest(`[composite] aggregation [${name}] source [${source.name}] does not support [${unsupported}]`);
        }
        if (Object.hasOwn(source.options, "value_type") && Object.hasOwn(source.options, "valueType")) {
          throw badRequest(`[composite] aggregation [${name}] source [${source.name}] cannot specify both [value_type] and [valueType]`);
        }
        if (source.options.order !== undefined && source.options.order !== "asc" && source.options.order !== "desc") {
          throw badRequest(`[composite] aggregation [${name}] source [${source.name}] [order] must be [asc] or [desc]`);
        }
        if (source.options.missing_bucket !== undefined && typeof source.options.missing_bucket !== "boolean") {
          throw badRequest(`[composite] aggregation [${name}] source [${source.name}] [missing_bucket] must be a boolean`);
        }
        if (source.options.missing_order !== undefined && !["default", "first", "last"].includes(String(source.options.missing_order))) {
          throw badRequest(`[composite] aggregation [${name}] source [${source.name}] [missing_order] must be [default], [first], or [last]`);
        }
        if (source.options.missing_order !== undefined && source.options.missing_order !== "default" && source.options.missing_bucket !== true) {
          throw badRequest(`[composite] aggregation [${name}] source [${source.name}] [missing_order] requires [missing_bucket]`);
        }
        let field: string | undefined;
        if (source.options.field !== undefined) {
          if (typeof source.options.field !== "string" || source.options.field.trim().length === 0) {
            throw badRequest(`[composite] aggregation [${name}] source [${source.name}] [field] must be a non-empty string`);
          }
          field = source.options.field;
        }
        if (field === undefined && source.options.script === undefined) {
          throw badRequest(`[composite] aggregation [${name}] source [${source.name}] requires a [field] or [script]`);
        }
        if (source.type === "geotile_grid" && source.options.script !== undefined) {
          throw badRequest("value source of type [geopoint] is not supported by scripts");
        }
        if (source.options.script !== undefined) {
          try {
            painlessScriptInput(source.options.script, context);
          } catch (error) {
            throw badRequest(error instanceof Error ? error.message : String(error));
          }
        }
        const rawValueType = source.options.value_type ?? source.options.valueType;
        if (rawValueType !== undefined && (typeof rawValueType !== "string" || ![
          "string", "byte", "short", "integer", "long", "float", "double", "number", "numeric", "date", "ip", "boolean",
        ].includes(rawValueType.toLowerCase()))) {
          throw badRequest(`[composite] aggregation [${name}] source [${source.name}] has an unsupported [value_type]`);
        }
        const normalizedValueType = typeof rawValueType === "string" ? rawValueType.toLowerCase() : undefined;
        if (source.type === "terms" && ["geo_point", "range"].includes(normalizedValueType ?? "")) {
          throw badRequest(`[composite] aggregation [${name}] terms source [${source.name}] does not support [value_type] [${normalizedValueType}]`);
        }
        if ((source.type === "histogram" || source.type === "date_histogram")
          && ["string", "ip", "geo_point", "boolean", "range"].includes(normalizedValueType ?? "")) {
          throw badRequest(`[composite] aggregation [${name}] ${source.type} source [${source.name}] does not support [value_type] [${normalizedValueType}]`);
        }
        if (source.type === "geotile_grid" && normalizedValueType !== undefined && normalizedValueType !== "geo_point") {
          throw badRequest(`[composite] aggregation [${name}] geotile source [${source.name}] requires [value_type] [geo_point]`);
        }
        compositeFields.set(source.name, field);
        compositeValueTypes.set(source.name, normalizedValueType);
        const mapping = field === undefined ? undefined : aggregationFieldMapping(field, documents, executionScope);
        compositeMappings.set(source.name, mapping);
        if (source.type === "histogram") {
          const interval = source.options.interval;
          if (typeof interval !== "number" || !Number.isFinite(interval) || interval <= 0) {
            throw badRequest(`[composite] aggregation [${name}] histogram source [${source.name}] requires a positive finite [interval]`);
          }
        }
        if (source.type === "date_histogram" && (source.options.fixed_interval === undefined) === (source.options.calendar_interval === undefined)) {
          throw badRequest(`[composite] aggregation [${name}] date histogram source [${source.name}] must specify exactly one interval`);
        }
        if (source.type !== "geotile_grid") continue;
        if (mapping !== undefined && mapping.type !== "geo_point"
          && !(source.options.script !== undefined && normalizedValueType === "geo_point")) {
          throw badRequest(`field [${field}] is not mapped as [geo_point]`);
        }
        geoTileMappings.set(source.name, mapping);
        const precision = Number(source.options.precision ?? 7);
        if (!Number.isInteger(precision) || precision < 0 || precision > 29) {
          throw badRequest(`[composite] aggregation [${name}] geotile source [${source.name}] [precision] must be an integer between 0 and 29`);
        }
        const bounds = source.options.bounds === undefined
          ? undefined
          : compositeGeoTileBounds(source.options.bounds, name, source.name);
        geoTileParameters.set(source.name, { precision, ...(bounds === undefined ? {} : { bounds }) });
      }
      const sourceNames = sourceDefinitions.map((source) => source.name);
      if (sourceNames.length !== new Set(sourceNames).size) throw badRequest(`[composite] aggregation [${name}] source names must be unique`);
      const bucketDocuments = new Map<string, { key: Record<string, unknown>; documents: StoredDocument[] }>();
      for (const document of documents) {
        let combinations: Array<Record<string, unknown>> = [{}];
        for (const source of sourceDefinitions) {
          const field = compositeFields.get(source.name);
          const script = source.options.script;
          const mapping = compositeMappings.get(source.name);
          let values: unknown[];
          let scriptedGeoPoints: GeoPoint[] | undefined;
          if (script !== undefined) {
            const scriptContext = aggregationScriptContextForDocument(document, executionScope, context);
            let inputs: unknown[];
            if (field === undefined) {
              inputs = [undefined];
            } else if (source.type === "geotile_grid" && mapping?.type === "geo_point") {
              inputs = parseGeoPoints(resolveFieldValue(document, field), {
                coerce: mapping.ignore_malformed === true,
                ignoreMalformed: mapping.ignore_malformed === true,
                ignoreZ: mapping.ignore_z_value !== false,
              }).map((point) => ({ __painlessGeoPoint: true, lat: point.lat, lon: point.lon }));
            } else {
              inputs = flatten(resolveFieldValue(document, field)).filter((value) => value !== undefined && value !== null);
            }
            const scriptResults = inputs.flatMap((input) => {
              return [runQueryScript(
                script,
                "aggs",
                document,
                scriptContext,
                1,
                {},
                undefined,
                input,
              )];
            });
            if (source.type === "geotile_grid") {
              try {
                scriptedGeoPoints = scriptResults.flatMap((result) => result === undefined || result === null ? [] : parseGeoPoints(result));
              } catch (error) {
                throw badRequest(error instanceof Error ? error.message : String(error));
              }
              values = [];
            } else {
              values = flatten(scriptResults).filter((value) => value !== undefined && value !== null);
              const valueType = compositeValueTypes.get(source.name) ?? mapping?.type;
              if (source.type === "histogram" && valueType === "date") {
                values = values.map((value) => {
                  if (typeof value === "number" && Number.isFinite(value)) return value;
                  const timestamp = dateMillis(value);
                  return Number.isFinite(timestamp) ? timestamp : undefined;
                }).filter((value) => value !== undefined);
              }
              if (source.type === "terms") {
                if (valueType === undefined && field === undefined || ["string", "keyword", "constant_keyword", "wildcard", "text", "match_only_text", "ip"].includes(String(valueType))) {
                  values = values.map(String);
                } else if (["byte", "short", "integer", "long", "unsigned_long", "float", "half_float", "double", "scaled_float", "number", "numeric"].includes(String(valueType))) {
                  values = values.map((value) => typeof value === "number" ? value : Number(value)).filter((value) => Number.isFinite(value));
                } else if (valueType === "date" || valueType === "date_nanos") {
                  values = values.map((value) => {
                    if (typeof value === "number" && Number.isFinite(value)) return value;
                    const timestamp = dateMillis(value);
                    return Number.isFinite(timestamp) ? timestamp : undefined;
                  }).filter((value) => value !== undefined);
                } else if (valueType === "boolean") {
                  values = values.map((value) => value === true || value === 1 || value === "true");
                }
              }
            }
          } else {
            values = field === undefined ? [] : flatten(resolveFieldValue(document, field));
          }
          let keys: unknown[];
          if (source.type === "terms") {
            keys = uniqueValues(values.filter((value) => value !== undefined && value !== null));
            if (source.options.missing_bucket === true && keys.length === 0) keys = [null];
          } else if (source.type === "histogram") {
            const interval = Number(source.options.interval);
            const numericValues = values.filter((value) => value !== undefined && value !== null).map(Number).filter(Number.isFinite);
            keys = Number.isFinite(interval) && interval > 0
              ? uniqueValues(numericValues.map((value) => Math.floor(value / interval) * interval))
              : [];
            if (keys.length === 0 && source.options.missing_bucket === true) keys = [null];
          } else if (source.type === "date_histogram") {
            const interval = String(source.options.fixed_interval ?? source.options.calendar_interval ?? "1d");
            const calendar = source.options.fixed_interval === undefined;
            const timeZone = typeof source.options.time_zone === "string" ? source.options.time_zone : "UTC";
            const offset = parseDateHistogramOffset(source.options.offset);
            keys = uniqueValues(values.flatMap((value) => {
              const epoch = dateMillis(value);
              return Number.isFinite(epoch) ? [dateBucket(epoch, interval, calendar, timeZone, offset)] : [];
            }));
            if (keys.length === 0 && source.options.missing_bucket === true) keys = [null];
          } else {
            const parameters = geoTileParameters.get(source.name)!;
            const points = scriptedGeoPoints ?? (field === undefined ? [] : documentGeoPoints(document, field, geoTileMappings.get(source.name)));
            keys = uniqueValues(points.flatMap((point) => {
              const gridId = encodeEsqlSpatialGridPoint(point, "geotile", parameters.precision);
              const key = stringifyEsqlSpatialGrid(gridId, "geotile");
              if (typeof key !== "string" || parameters.bounds && !compositeGeoTileIntersectsBounds(key, parameters.bounds)) return [];
              return [key];
            }));
            if (keys.length === 0 && source.options.missing_bucket === true) keys = [null];
          }
          combinations = combinations.flatMap((combination) => keys.map((key) => ({ ...combination, [source.name]: key })));
          if (combinations.length === 0) break;
        }
        for (const key of combinations) {
          const encoded = aggregationValueKey(key);
          const bucket = bucketDocuments.get(encoded) ?? { key, documents: [] };
          if (bucket.documents.at(-1) !== document) bucket.documents.push(document);
          bucketDocuments.set(encoded, bucket);
        }
      }
      const normalizeSourceValue = (value: unknown, source: typeof sourceDefinitions[number]): unknown => {
        if (value === null) return value;
        if (source.type === "geotile_grid") return compositeGeoTileId(value, name, source.name);
        if (source.type !== "date_histogram") return value;
        const timeZone = typeof source.options.time_zone === "string" ? source.options.time_zone : "UTC";
        const format = typeof source.options.format === "string" ? source.options.format : undefined;
        return parseDateHistogramBound(value, source.name, timeZone, format);
      };
      const compareKeys = (left: Record<string, unknown>, right: Record<string, unknown>): number => {
        for (const source of sourceDefinitions) {
          const leftValue = normalizeSourceValue(left[source.name], source);
          const rightValue = normalizeSourceValue(right[source.name], source);
          if (leftValue === null || leftValue === undefined || rightValue === null || rightValue === undefined) {
            if (leftValue === rightValue) continue;
            const order = String(source.options.order ?? "asc").toLowerCase();
            const missingOrder = String(source.options.missing_order ?? "default").toLowerCase();
            const missingFirst = missingOrder === "first" || missingOrder === "default" && order === "asc";
            return leftValue === null || leftValue === undefined ? (missingFirst ? -1 : 1) : (missingFirst ? 1 : -1);
          }
          const comparison = source.type === "geotile_grid"
            ? (leftValue as bigint) < (rightValue as bigint) ? -1 : (leftValue as bigint) > (rightValue as bigint) ? 1 : 0
            : compareValues(leftValue, rightValue);
          if (comparison !== 0) return String(source.options.order ?? "asc").toLowerCase() === "desc" ? -comparison : comparison;
        }
        return 0;
      };
      const ordered = [...bucketDocuments.values()].sort((left, right) => compareKeys(left.key, right.key));
      const after = asObject(options.after);
      if (options.after !== undefined && (!after || Object.keys(after).length !== sourceDefinitions.length
        || sourceDefinitions.some((source) => !Object.hasOwn(after, source.name)))) {
        throw badRequest(`[composite] aggregation [${name}] [after] must contain one value for every source`);
      }
      const remaining = after ? ordered.filter((bucket) => compareKeys(bucket.key, after) > 0) : ordered;
      const rawSize = Number(options.size ?? 10);
      if (!Number.isSafeInteger(rawSize) || rawSize < 1) throw badRequest("composite aggregation [size] must be a positive integer");
      const size = rawSize;
      const selected = includeShardAggregationState ? remaining : remaining.slice(0, size);
      budget.consume(selected.length);
      const metadata = asObject(definition.meta);
      results[name] = {
        buckets: selected.map((bucket) => ({
          key: bucket.key,
          doc_count: bucket.documents.length,
      ...(children ? runAggregations(children, bucket.documents, allDocuments, context, resolveValue, includeShardAggregationState, executionScope, currentNestedPath, bucket.documents.length, true) : {}),
        })),
        ...(selected.length > 0 ? { after_key: selected.at(-1)!.key } : {}),
        ...(metadata === undefined ? {} : { meta: metadata }),
      };
      continue;
    }
    if (type === "histogram") {
      const unsupported = Object.keys(options).find((key) => ![
        "field", "interval", "offset", "keyed", "min_doc_count", "order", "format", "missing", "extended_bounds", "hard_bounds",
      ].includes(key));
      if (unsupported) throw badRequest(`[histogram] aggregation [${name}] does not support [${unsupported}]`);
      if (!field) throw badRequest(`[histogram] aggregation [${name}] requires a non-empty [field]`);
      const interval = options.interval;
      if (typeof interval !== "number" || !Number.isFinite(interval) || interval <= 0) {
        throw badRequest(`[histogram] aggregation [${name}] [interval] must be a positive finite number`);
      }
      const offset = options.offset ?? 0;
      if (typeof offset !== "number" || !Number.isFinite(offset)) {
        throw badRequest(`[histogram] aggregation [${name}] [offset] must be a finite number`);
      }
      const keyed = options.keyed ?? false;
      if (typeof keyed !== "boolean") throw badRequest(`[histogram] aggregation [${name}] [keyed] must be a boolean`);
      const minDocCount = options.min_doc_count ?? 0;
      if (typeof minDocCount !== "number" || !Number.isSafeInteger(minDocCount) || minDocCount < 0) {
        throw badRequest(`[histogram] aggregation [${name}] [min_doc_count] must be a non-negative integer`);
      }
      if (options.format !== undefined && (typeof options.format !== "string" || options.format.length === 0)) {
        throw badRequest(`[histogram] aggregation [${name}] [format] must be a non-empty string`);
      }
      const order = histogramOrder(options, name, children);
      const extendedBounds = histogramBounds(options.extended_bounds, name);
      const hardBounds = histogramBounds(options.hard_bounds, name);
      if (hardBounds && extendedBounds
        && (hardBounds.min !== undefined && extendedBounds.min !== undefined && hardBounds.min > extendedBounds.min
          || hardBounds.max !== undefined && extendedBounds.max !== undefined && hardBounds.max < extendedBounds.max)) {
        throw badRequest(`[histogram] aggregation [${name}] extended bounds must be inside hard bounds`);
      }
      const buckets = new Map<number, StoredDocument[]>();
      for (const document of documents) {
        let values = numericValues([document], field, resolveFieldValue);
        if (values.length === 0 && Object.hasOwn(options, "missing") && options.missing !== null) {
          const missing = Number(options.missing);
          if (!Number.isFinite(missing)) throw badRequest(`[histogram] aggregation [${name}] [missing] must be a finite number`);
          values = [missing];
        }
        for (const value of values) {
          const key = Math.floor((value - offset) / interval) * interval + offset;
          if (!Number.isFinite(key)
            || hardBounds?.min !== undefined && key < hardBounds.min
            || hardBounds?.max !== undefined && key > hardBounds.max) continue;
          if (!buckets.has(key)) budget.ensure(buckets.size + 1);
          const bucket = buckets.get(key) ?? [];
          if (bucket.at(-1) !== document) bucket.push(document);
          buckets.set(key, bucket);
        }
      }
      if (minDocCount === 0) {
        const dataKeys = [...buckets.keys()];
        const rangeMinimum = minimumNumber([
          ...(dataKeys.length > 0 ? [minimumNumber(dataKeys)] : []),
          ...(extendedBounds?.min === undefined ? [] : [extendedBounds.min]),
        ]);
        const rangeMaximum = maximumNumber([
          ...(dataKeys.length > 0 ? [maximumNumber(dataKeys)] : []),
          ...(extendedBounds?.max === undefined ? [] : [extendedBounds.max]),
        ]);
        if (rangeMinimum !== Number.POSITIVE_INFINITY && rangeMaximum !== Number.NEGATIVE_INFINITY) {
          const firstOrdinal = Math.floor((rangeMinimum - offset) / interval);
          const lastOrdinal = Math.floor((rangeMaximum - offset) / interval);
          if (!Number.isSafeInteger(firstOrdinal) || !Number.isSafeInteger(lastOrdinal)) throw badRequest("histogram bounds exceed the supported range");
          budget.ensureRange(lastOrdinal - firstOrdinal + 1);
          for (let ordinal = firstOrdinal; ordinal <= lastOrdinal; ordinal += 1) {
            const key = ordinal * interval + offset;
            if (Number.isFinite(key)
              && (hardBounds?.min === undefined || key >= hardBounds.min)
              && (hardBounds?.max === undefined || key <= hardBounds.max)
              && !buckets.has(key)) buckets.set(key, []);
          }
        }
      }
      const bucketRows = [...buckets.entries()]
        .filter(([, bucketDocs]) => includeShardAggregationState || bucketDocs.length >= minDocCount)
        .map(([key, bucketDocs]) => {
          const bucket = withChildren({ key, doc_count: bucketDocs.length }, bucketDocs);
          if (typeof options.format === "string") bucket.key_as_string = formatHistogramKey(key, options.format);
          return bucket;
        });
      const sortedBuckets = includeShardAggregationState
        ? bucketRows.sort((left, right) => compareValues(left.key, right.key))
        : sortDateHistogramBuckets(bucketRows, order);
      const metadata = asObject(definition.meta);
      const histogramResult: Record<string, unknown> = {
        buckets: keyed
          ? Object.fromEntries(sortedBuckets.map((bucket) => [String(bucket.key_as_string ?? bucket.key), bucket]))
          : sortedBuckets,
        ...(metadata === undefined ? {} : { meta: metadata }),
      };
      if (children) {
        Object.defineProperty(histogramResult, aggregationEmptyChildKeyTypesSymbol, {
          configurable: true,
          value: aggregationEmptyChildKeyTypes(children, documents, executionScope, resolveFieldValue),
        });
      }
      results[name] = histogramResult;
      continue;
    }
    if (type === "date_histogram") {
      const fixed = options.fixed_interval;
      const calendarInterval = options.calendar_interval;
      if ((fixed === undefined) === (calendarInterval === undefined)) {
        throw badRequest(`[date_histogram] aggregation [${name}] must specify exactly one of [fixed_interval] or [calendar_interval]`);
      }
      const interval = String(fixed ?? calendarInterval);
      const calendar = fixed === undefined;
      dateHistogramInterval(interval, calendar);
      const timeZone = options.time_zone === undefined ? "UTC" : options.time_zone;
      if (typeof timeZone !== "string" || timeZone.length === 0) throw badRequest(`[date_histogram] aggregation [${name}] [time_zone] must be a non-empty string`);
      dateHistogramTimeZoneOffset(0, timeZone);
      const offset = parseDateHistogramOffset(options.offset);
      const minDocCount = options.min_doc_count ?? 0;
      if (typeof minDocCount !== "number" || !Number.isSafeInteger(minDocCount) || minDocCount < 0) {
        throw badRequest(`[date_histogram] aggregation [${name}] [min_doc_count] must be a non-negative integer`);
      }
      if (options.keyed !== undefined && typeof options.keyed !== "boolean") {
        throw badRequest(`[date_histogram] aggregation [${name}] [keyed] must be a boolean`);
      }
      const order = dateHistogramOrder(options, name);
      if (order.field !== "_key" && order.field !== "_count" && !children?.[order.field]) {
        throw badRequest(`[date_histogram] aggregation [${name}] [order] references an unknown sub-aggregation [${order.field}]`);
      }
      const mappedFormat = aggregationFieldMapping(field, documents, executionScope)?.format;
      const dateFormat = typeof options.format === "string" ? options.format : typeof mappedFormat === "string" ? mappedFormat : undefined;
      const keyOptions = dateFormat === undefined ? options : { ...options, format: dateFormat };
      const extendedBounds = parseDateHistogramBounds(options.extended_bounds, "extended_bounds", timeZone, dateFormat);
      const hardBounds = parseDateHistogramBounds(options.hard_bounds, "hard_bounds", timeZone, dateFormat);
      const allowedOptions = new Set([
        "field", "fixed_interval", "calendar_interval", "format", "time_zone", "offset", "min_doc_count",
        "extended_bounds", "hard_bounds", "keyed", "order", "missing",
      ]);
      const unsupported = Object.keys(options).find((key) => !allowedOptions.has(key));
      if (unsupported) throw badRequest(`[date_histogram] aggregation [${name}] does not support [${unsupported}]`);
      const buckets = new Map<number, StoredDocument[]>();
      for (const document of documents) {
        const present = flatten(resolveFieldValue(document, field)).filter((value) => value !== undefined && value !== null);
        const values = present.length > 0 ? present : options.missing === undefined ? [] : [options.missing];
        for (const value of values) {
          const epoch = dateMillis(value);
          if (!Number.isFinite(epoch)) continue;
          const key = dateBucket(epoch, interval, calendar, timeZone, offset);
          const hardMin = hardBounds?.min === undefined ? undefined : dateBucket(hardBounds.min, interval, calendar, timeZone);
          const hardMax = hardBounds?.max === undefined ? undefined : dateBucket(hardBounds.max, interval, calendar, timeZone);
          if (hardMin !== undefined && key < hardMin || hardMax !== undefined && key > hardMax) continue;
          if (!buckets.has(key)) budget.ensure(buckets.size + 1);
          const bucket = buckets.get(key) ?? [];
          if (bucket.at(-1) !== document) bucket.push(document);
          buckets.set(key, bucket);
        }
      }
      if (minDocCount === 0) {
        const extendedMin = extendedBounds?.min === undefined ? undefined : dateBucket(extendedBounds.min, interval, calendar, timeZone) + offset;
        const extendedMax = extendedBounds?.max === undefined ? undefined : dateBucket(extendedBounds.max, interval, calendar, timeZone) + offset;
        const dataMin = buckets.size > 0 ? minimumNumber(buckets.keys()) : undefined;
        const dataMax = buckets.size > 0 ? maximumNumber(buckets.keys()) : undefined;
        const rangeMin = minimumNumber([dataMin, extendedMin].filter((value): value is number => value !== undefined));
        const rangeMax = maximumNumber([dataMax, extendedMax].filter((value): value is number => value !== undefined));
        const minKey = rangeMin;
        const maxKey = rangeMax;
        let bucketSteps = 0;
        for (let key = minKey; key <= maxKey;) {
          budget.ensureRange(++bucketSteps);
          if (!buckets.has(key)) {
            budget.ensure(buckets.size + 1);
            buckets.set(key, []);
          }
          const nextKey = nextDateBucket(key, interval, calendar, timeZone, offset);
          if (nextKey <= key) break;
          key = nextKey;
        }
      }
      const rows = [...buckets.entries()]
        .filter(([, bucketDocs]) => includeShardAggregationState || bucketDocs.length >= minDocCount)
        .map(([key, bucketDocs]) => withChildren({ key, key_as_string: dateHistogramBucketKeyAsString(key, keyOptions, timeZone), doc_count: bucketDocs.length }, bucketDocs));
      sortDateHistogramBuckets(rows, order);
      results[name] = {
        buckets: options.keyed === true
          ? Object.fromEntries(rows.map((bucket) => [String(bucket.key_as_string), bucket]))
          : rows,
        ...(includeShardAggregationState && dateFormat !== undefined
          ? { [internalShardAggregationStateKey]: { value_format: { format: dateFormat, date: true } } } : {}),
      };
      continue;
    }
    if (type === "filter") {
      const selected = documents.filter(aggregationFilter(rawOptions, documents, executionScope, context));
      const metadata = asObject(definition.meta);
      results[name] = {
        ...withChildren({ doc_count: selected.length }, selected),
        ...(metadata === undefined ? {} : { meta: metadata }),
      };
      continue;
    }
    if (type === "filters") {
      const rawFilters = options.filters;
      const keyedInput = !Array.isArray(rawFilters);
      const filters = Array.isArray(rawFilters)
        ? rawFilters.map((filter, index) => [String(index), filter] as const)
        : Object.entries(asObject(rawFilters) ?? {}).sort(([left], [right]) => left < right ? -1 : left > right ? 1 : 0);
      if (filters.length === 0) throw badRequest(`[filters] aggregation [${name}] requires at least one filter`);
      if (!keyedInput && !Array.isArray(rawFilters)) throw badRequest(`[filters] aggregation [${name}] [filters] must be an object or array`);
      const otherBucket = options.other_bucket ?? false;
      if (typeof otherBucket !== "boolean") throw badRequest(`[filters] aggregation [${name}] [other_bucket] must be a boolean`);
      const otherBucketKey = options.other_bucket_key ?? "_other_";
      if (typeof otherBucketKey !== "string") throw badRequest(`[filters] aggregation [${name}] [other_bucket_key] must be a string`);
      const keyedBucket = options.keyed ?? true;
      if (typeof keyedBucket !== "boolean") throw badRequest(`[filters] aggregation [${name}] [keyed] must be a boolean`);
      const bucketValues = filters.map(([key, filter]) => {
        if (!asObject(filter)) throw badRequest(`[filters] aggregation [${name}] filter [${key}] must be a query object`);
        const selected = documents.filter(aggregationFilter(filter, documents, executionScope, context));
        return [key, selected] as const;
      });
      if (otherBucket) {
        const matched = new Set(bucketValues.flatMap(([, selected]) => selected));
        const other = documents.filter((document) => !matched.has(document));
        bucketValues.push([otherBucketKey, other] as const);
      }
      const renderBucket = (key: string, selected: StoredDocument[]) => ({
        ...(keyedInput && !keyedBucket ? { key } : {}),
        ...withChildren({ doc_count: selected.length }, selected),
      });
      const metadata = asObject(definition.meta);
      results[name] = {
        buckets: keyedInput && keyedBucket
          ? Object.fromEntries(bucketValues.map(([key, selected]) => [key, renderBucket(key, selected)]))
          : bucketValues.map(([key, selected]) => renderBucket(key, selected)),
        ...(metadata === undefined ? {} : { meta: metadata }),
      };
      continue;
    }
    if (type === "global") {
      const metadata = asObject(definition.meta);
      results[name] = withChildren({
        doc_count: allDocuments.length,
        ...(metadata === undefined ? {} : { meta: metadata }),
      }, allDocuments);
      continue;
    }
    if (type === "missing") {
      const selected = documents.filter((document) => valuesForField([document], field, resolveFieldValue).every((value) => value === undefined || value === null));
      const metadata = asObject(definition.meta);
      results[name] = withChildren({
        doc_count: selected.length,
        ...(metadata === undefined ? {} : { meta: metadata }),
      }, selected);
      continue;
    }
    if (type === "top_hits") {
      results[name] = topHitsAggregation(name, options, documents, executionScope, context, includeShardAggregationState);
      continue;
    }
  }
  const finalResults = includeShardAggregationState ? results : applyPipelineAggregations(
    applyParentBucketPipelines(results, definitions),
    definitions,
    context,
    currentBucketDocCount,
    currentParentIsMultiBucket,
  );
  annotateEmptyTermsResultTypes(finalResults, definitions, allDocuments, executionScope, resolveValue);
  attachAggregationMetadata(finalResults, definitions);
  return finalResults;
}

const internalShardAggregationStateKey = "__internal_shard_aggregation_state";

function aggregationDefinition(
  rawDefinition: unknown,
): { type: string; options: Record<string, unknown>; children?: Record<string, unknown> } | undefined {
  const definition = asObject(rawDefinition);
  if (!definition) return undefined;
  const types = Object.entries(definition).filter(([key]) => !["aggs", "aggregations", "meta"].includes(key));
  if (types.length !== 1) return undefined;
  const [type, rawOptions] = types[0]!;
  const children = asObject(definition.aggs ?? definition.aggregations);
  return { type, options: asObject(rawOptions) ?? {}, ...(children ? { children } : {}) };
}

function validateRoaringBitmapAggregationPlacement(definitions: Record<string, unknown>): boolean {
  const multiBucketTypes = new Set([
    "adjacency_matrix", "auto_date_histogram", "categorize_text", "composite", "date_histogram", "date_range",
    "filters", "geo_distance", "geohash_grid", "geohex_grid", "geotile_grid", "histogram", "ip_prefix",
    "ip_range", "multi_terms", "rare_terms", "range", "significant_terms", "significant_text", "terms", "time_series",
  ]);
  const samplingTypes = new Set(["diversified_sampler", "random_sampler", "sampler"]);
  const visit = (children: Record<string, unknown>, insideMultiBucket: boolean, insideSampling: boolean): boolean => {
    for (const rawDefinition of Object.values(children)) {
      const parsed = aggregationDefinition(rawDefinition);
      if (!parsed) continue;
      if (parsed.type === "roaring_bitmap" && insideMultiBucket) {
        throw badRequest("[roaring_bitmap] aggregation cannot be placed inside a multi-bucket aggregation");
      }
      if (parsed.type === "roaring_bitmap" && insideSampling) {
        throw badRequest("[roaring_bitmap] aggregation does not support sampling");
      }
      if (parsed.children && !visit(
        parsed.children,
        insideMultiBucket || multiBucketTypes.has(parsed.type),
        insideSampling || samplingTypes.has(parsed.type),
      )) return false;
    }
    return true;
  };
  visit(definitions, false, false);
  return true;
}

export function supportsAggregationShardReduction(definitions: Record<string, unknown>): boolean {
  try {
    validateAggregationDepth(definitions);
    validateRoaringBitmapAggregationPlacement(definitions);
  } catch {
    return false;
  }
  const supportedTypes = new Set([
    "terms", "multi_terms", "value_count", "sum", "avg", "min", "max", "stats", "extended_stats", "weighted_avg", "cardinality", "geo_bounds", "geo_centroid",
    "matrix_stats", "median_absolute_deviation", "percentile_ranks", "percentiles", "range", "date_range", "composite", "histogram", "date_histogram", "filter", "filters",
    "global", "missing", "top_hits", "nested", "reverse_nested", "children", "roaring_bitmap",
    "avg_bucket", "bucket_script", "bucket_selector", "bucket_sort", "cumulative_sum", "derivative", "serial_diff", "extended_stats_bucket", "max_bucket", "min_bucket", "percentiles_bucket", "stats_bucket", "sum_bucket",
  ]);
  for (const rawDefinition of Object.values(definitions)) {
    const parsed = aggregationDefinition(rawDefinition);
    if (!parsed || !supportedTypes.has(parsed.type)) return false;
    if (parsed.type === "roaring_bitmap" && parsed.children) return false;
    if (parsed.type === "geo_centroid" && parsed.children) return false;
    if (pipelineAggregationTypes.has(parsed.type) && parsed.children) return false;
    if (parsed.children && !supportsAggregationShardReduction(parsed.children)) return false;
    if (parsed.type === "composite") {
      const sources = Array.isArray(parsed.options.sources) ? parsed.options.sources : [];
      for (const rawSource of sources) {
        const source = asObject(rawSource);
        const [sourceName, rawSourceDefinition] = Object.entries(source ?? {})[0] ?? [];
        const sourceDefinition = asObject(rawSourceDefinition);
        const [sourceType, rawSourceOptions] = Object.entries(sourceDefinition ?? {})[0] ?? [];
        if (!sourceName || !["terms", "histogram", "date_histogram", "geotile_grid"].includes(String(sourceType))
          || !asObject(rawSourceOptions)) return false;
      }
    }
    if (parsed.type === "multi_terms") {
      const sources = Array.isArray(parsed.options.terms) ? parsed.options.terms : [];
      if (sources.length < 2 || sources.length > 128) return false;
      for (const rawSource of sources) {
        const source = asObject(rawSource);
        if (!source) return false;
        const hasField = typeof source.field === "string" && source.field.length > 0;
        const hasScript = source.script !== undefined;
        if (hasField === hasScript || hasScript && typeof source.value_type !== "string") return false;
      }
    }
    if (parsed.type === "nested" && (typeof parsed.options.path !== "string" || parsed.options.path.length === 0)) return false;
    if (parsed.type === "reverse_nested" && parsed.options.path !== undefined && typeof parsed.options.path !== "string") return false;
    if (parsed.type === "children" && (typeof parsed.options.type !== "string" || parsed.options.type.length === 0)) return false;
  }
  return true;
}

function aggregationRows(partialAggregations: Record<string, unknown>[], name: string): Record<string, unknown>[] {
  return partialAggregations.flatMap((aggregation) => {
    const value = asObject(aggregation[name]);
    return value ? [value] : [];
  });
}

function finiteNumber(value: unknown, fallback = 0): number {
  const number = Number(value);
  return Number.isFinite(number) ? number : fallback;
}

function aggregationBucketRows(value: unknown): Record<string, unknown>[] {
  const buckets = asObject(value)?.buckets;
  if (Array.isArray(buckets)) return buckets.map(asObject).filter((bucket): bucket is Record<string, unknown> => bucket !== undefined);
  const keyed = asObject(buckets);
  return keyed ? Object.entries(keyed).flatMap(([key, rawBucket]) => {
    const bucket = asObject(rawBucket);
    return bucket ? [Object.hasOwn(bucket, "key") ? bucket : { ...bucket, key }] : [];
  }) : [];
}

const siblingPipelineAggregationTypes = new Set([
  "avg_bucket", "extended_stats_bucket", "max_bucket", "min_bucket", "percentiles_bucket", "stats_bucket", "sum_bucket",
]);
const parentBucketPipelineAggregationTypes = new Set(["bucket_script", "bucket_selector"]);
const pipelineAggregationTypes = new Set([...siblingPipelineAggregationTypes, ...parentBucketPipelineAggregationTypes, "bucket_sort", "cumulative_sum", "derivative", "serial_diff"]);
const supportedAggregationTypes = new Set([
  "terms", "multi_terms", "rare_terms", "value_count", "sum", "avg", "min", "max", "stats", "extended_stats",
  "weighted_avg", "cardinality", "geo_bounds", "geo_centroid", "matrix_stats", "median_absolute_deviation",
  "percentile_ranks", "percentiles", "range", "date_range", "composite", "histogram", "date_histogram", "filter",
  "filters", "global", "missing", "top_hits", "top_metrics", "nested", "reverse_nested", "children", "roaring_bitmap", "ip_range", "geohash_grid", "significant_terms",
]);

function validateAggregationTypes(definitions: Record<string, unknown>): void {
  for (const [name, definition] of Object.entries(definitions)) {
    const parsed = aggregationDefinition(definition);
    if (!parsed) throw new ApiError(400, "parsing_exception", `Invalid aggregation definition [${name}]`);
    if (!supportedAggregationTypes.has(parsed.type) && !pipelineAggregationTypes.has(parsed.type)) {
      throw new ApiError(400, "parsing_exception", `Unknown aggregation type [${parsed.type}] for [${name}]`);
    }
    if (parsed.children) validateAggregationTypes(parsed.children);
  }
}
const multiBucketAggregationTypes = new Set([
  "composite", "date_histogram", "date_range", "filters", "histogram", "multi_terms", "range", "terms", "ip_range", "geohash_grid", "significant_terms",
]);
const bucketSelectorDecisionField = "__internal_bucket_selector_keep";

interface PipelinePathNode {
  value: unknown;
  docCount?: number;
  gapPolicyApplies?: boolean;
}

function pipelinePathSegment(value: string): { name: string; bucketKey?: string; metric?: string } {
  const match = /^([^.[\]]+)(?:\[(?:"([^"]*)"|'([^']*)'|([^\]]+))\])?(?:\.([^.]+))?$/u.exec(value);
  if (!match) throw badRequest(`invalid aggregation buckets_path segment [${value}]`);
  const bucketKey = match[2] ?? match[3] ?? match[4];
  return {
    name: match[1]!,
    ...(bucketKey === undefined ? {} : { bucketKey }),
    ...(match[5] === undefined ? {} : { metric: match[5] }),
  };
}

function pipelineMetricValue(value: unknown): unknown {
  const object = asObject(value);
  return object && Object.hasOwn(object, "value") ? object.value : value;
}

function pipelinePathNodes(
  aggregations: Record<string, unknown>,
  path: string,
  currentBucketDocCount?: number,
  missingAggregationNames?: ReadonlySet<string>,
): PipelinePathNode[] {
  const segments = path.split(">");
  if (segments.length === 0 || segments.some((segment) => segment.trim().length === 0)) {
    throw badRequest("aggregation [buckets_path] must be a non-empty path");
  }
  let nodes: PipelinePathNode[] = [{
    value: aggregations,
    ...(currentBucketDocCount === undefined ? {} : { docCount: currentBucketDocCount }),
  }];
  for (const rawSegment of segments) {
    const segment = pipelinePathSegment(rawSegment.trim());
    const next: PipelinePathNode[] = [];
    for (const node of nodes) {
      const parent = asObject(node.value);
      if (!parent) continue;
      if (segment.name === "_count" && segment.metric === undefined) {
        next.push({
          value: parent.doc_count ?? node.docCount,
          gapPolicyApplies: false,
          ...(node.docCount === undefined ? {} : { docCount: node.docCount }),
        });
        continue;
      }
      const aggregation = asObject(parent[segment.name]);
      if (!aggregation) {
        if (missingAggregationNames?.has(segment.name)) {
          next.push({ value: undefined, ...(node.docCount === undefined ? {} : { docCount: node.docCount }) });
          continue;
        }
        throw badRequest(`aggregation [${segment.name}] not found for buckets_path [${path}]`);
      }
      const hasBuckets = Object.hasOwn(aggregation, "buckets");
      const buckets = hasBuckets ? aggregationBucketRows(aggregation) : [];
      if (segment.metric === "_bucket_count") {
        next.push({
          value: buckets.length,
          gapPolicyApplies: false,
          ...(node.docCount === undefined ? {} : { docCount: node.docCount }),
        });
        continue;
      }
      if (segment.bucketKey !== undefined && !hasBuckets) {
        const values = asObject(aggregation.values);
        const value = values && Object.hasOwn(values, segment.bucketKey)
          ? values[segment.bucketKey]
          : aggregation[segment.bucketKey];
        next.push({ value: pipelineMetricValue(value), ...(node.docCount === undefined ? {} : { docCount: node.docCount }) });
        continue;
      }
      if (hasBuckets) {
        const selectedBuckets = segment.bucketKey === undefined
          ? buckets
          : buckets.filter((bucket) => String(bucket.key) === segment.bucketKey);
        if (segment.metric === undefined) {
          if (selectedBuckets.length === 0 && segment.bucketKey !== undefined) next.push({ value: undefined, docCount: 0 });
          else selectedBuckets.forEach((bucket) => next.push({ value: bucket, docCount: finiteNumber(bucket.doc_count) }));
          continue;
        }
        if (segment.metric === "_count") {
          if (selectedBuckets.length === 0 && segment.bucketKey !== undefined) next.push({ value: undefined, docCount: 0 });
          else selectedBuckets.forEach((bucket) => next.push({
            value: bucket.doc_count,
            docCount: finiteNumber(bucket.doc_count),
            gapPolicyApplies: false,
          }));
          continue;
        }
        if (selectedBuckets.length === 0 && segment.bucketKey !== undefined) next.push({ value: undefined, docCount: 0 });
        else selectedBuckets.forEach((bucket) => {
          next.push({ value: pipelineMetricValue(bucket[segment.metric!]), docCount: finiteNumber(bucket.doc_count) });
        });
        continue;
      }
      const rawValue = segment.metric === undefined
        ? aggregation.value ?? aggregation.doc_count ?? aggregation
        : aggregation[segment.metric];
      const docCount = typeof aggregation.doc_count === "number" ? aggregation.doc_count : node.docCount;
      next.push({ value: pipelineMetricValue(rawValue), ...(docCount === undefined ? {} : { docCount }) });
    }
    nodes = next;
  }
  return nodes;
}

function pipelineNumericValues(nodes: PipelinePathNode[], gapPolicy: string): number[] {
  const values: number[] = [];
  for (const node of nodes) {
    const value = node.value;
    const numeric = value === null || value === undefined ? Number.NaN : Number(value);
    const hasValue = Number.isFinite(numeric);
    if (node.gapPolicyApplies === false) {
      if (hasValue) values.push(numeric);
      else if (gapPolicy === "insert_zeros") values.push(0);
      continue;
    }
    const isGap = !hasValue || node.docCount === 0;
    if (gapPolicy === "insert_zeros") values.push(isGap ? 0 : numeric);
    else if (gapPolicy === "keep_values" && hasValue) values.push(numeric);
    else if (gapPolicy === "skip" && hasValue && node.docCount !== 0) values.push(numeric);
  }
  return values;
}

function pipelineBucketPaths(rawPaths: unknown, name: string, type: string): Array<[string, string]> {
  const entries = Array.isArray(rawPaths)
    ? rawPaths.map((path, position) => [`_value${position}`, path] as const)
    : Object.entries(asObject(rawPaths) ?? {});
  if (entries.length === 0 || entries.some(([key, path]) => typeof key !== "string"
    || key.length === 0 || typeof path !== "string" || path.trim().length === 0)) {
    throw badRequest(`[${type}] aggregation [${name}] requires [buckets_path] with non-empty paths`);
  }
  return entries as Array<[string, string]>;
}

function pipelineBucketPathValue(node: PipelinePathNode, gapPolicy: string): number | undefined {
  const value = node.value;
  const numeric = value === null || value === undefined ? Number.NaN : Number(value);
  const hasValue = Number.isFinite(numeric);
  if (node.gapPolicyApplies === false) {
    if (hasValue) return numeric;
    return gapPolicy === "insert_zeros" ? 0 : undefined;
  }
  const isGap = !hasValue || node.docCount === 0;
  if (gapPolicy === "insert_zeros") return isGap ? 0 : numeric;
  if (gapPolicy === "keep_values") return hasValue ? numeric : undefined;
  return hasValue && !isGap ? numeric : undefined;
}

interface BucketSortClause {
  field: string;
  order: "asc" | "desc";
}

interface ParentBucketRow {
  key?: string;
  bucket: Record<string, unknown>;
}

function bucketSortClauses(rawSort: unknown, name: string): BucketSortClause[] {
  if (rawSort === undefined) return [];
  const clauses = Array.isArray(rawSort) ? rawSort : [rawSort];
  return clauses.map((rawClause) => {
    if (typeof rawClause === "string" && rawClause.length > 0) {
      return { field: rawClause, order: "asc" };
    }
    const clause = asObject(rawClause);
    const [field, rawOptions] = Object.entries(clause ?? {})[0] ?? [];
    if (!field || Object.keys(clause ?? {}).length !== 1) {
      throw badRequest(`[bucket_sort] aggregation [${name}] [sort] must contain field-based sort clauses`);
    }
    if (rawOptions === null) {
      throw badRequest(`[bucket_sort] aggregation [${name}] has invalid sort options for [${field}]`);
    }
    const sortOptions = asObject(rawOptions);
    const order = typeof rawOptions === "string" ? rawOptions : sortOptions?.order ?? "asc";
    if (order !== "asc" && order !== "desc") {
      throw badRequest(`[bucket_sort] aggregation [${name}] has invalid sort order [${String(order)}]`);
    }
    return { field, order };
  });
}

function bucketSortValue(
  bucket: Record<string, unknown>,
  field: string,
  gapPolicy: string,
  name: string,
): unknown {
  if (field === "_key") return bucket.key;
  const docCount = finiteNumber(bucket.doc_count);
  const nodes = pipelinePathNodes(bucket, field, docCount);
  if (nodes.length !== 1) {
    throw badRequest(`[bucket_sort] aggregation [${name}] sort path [${field}] must resolve to one value`);
  }
  const node = nodes[0]!;
  if (node.value !== null && node.value !== undefined && typeof node.value !== "number") {
    throw badRequest(`[bucket_sort] aggregation [${name}] sort path [${field}] must resolve to a numeric value`);
  }
  const numeric = node.value === null || node.value === undefined ? Number.NaN : Number(node.value);
  const hasValue = Number.isFinite(numeric);
  if (node.gapPolicyApplies === false) {
    if (hasValue) return numeric;
    return gapPolicy === "insert_zeros" ? 0 : undefined;
  }
  const isGap = !hasValue || node.docCount === 0;
  if (gapPolicy === "insert_zeros") return isGap ? 0 : numeric;
  if (gapPolicy === "keep_values") return hasValue ? numeric : undefined;
  return hasValue && !isGap ? numeric : undefined;
}

function compareBucketSortValues(left: unknown, right: unknown): number {
  if (left === right) return 0;
  if (left === undefined || left === null) return 1;
  if (right === undefined || right === null) return -1;
  if (typeof left === "number" && typeof right === "number") return left - right;
  if (typeof left === "string" && typeof right === "string") return left < right ? -1 : 1;
  return compareValues(left, right);
}

function sortParentBucketRows(rows: ParentBucketRow[], options: Record<string, unknown>, name: string): ParentBucketRow[] {
  const allowedOptions = new Set(["sort", "from", "size", "gap_policy"]);
  const unsupported = Object.keys(options).find((key) => !allowedOptions.has(key));
  if (unsupported) throw badRequest(`[bucket_sort] aggregation [${name}] does not support [${unsupported}]`);
  const clauses = bucketSortClauses(options.sort, name);
  const rawFrom = options.from ?? 0;
  if (typeof rawFrom !== "number" || !Number.isSafeInteger(rawFrom) || rawFrom < 0) {
    throw badRequest(`[bucket_sort] aggregation [${name}] [from] must be a non-negative integer`);
  }
  const rawSize = options.size;
  if (rawSize !== undefined && (typeof rawSize !== "number" || !Number.isSafeInteger(rawSize) || rawSize <= 0)) {
    throw badRequest(`[bucket_sort] aggregation [${name}] [size] must be a positive integer`);
  }
  if (clauses.length === 0 && rawSize === undefined && rawFrom === 0) {
    throw badRequest(`[bucket_sort] aggregation [${name}] is configured to perform nothing`);
  }
  if (options.gap_policy !== undefined && typeof options.gap_policy !== "string") {
    throw badRequest(`[bucket_sort] aggregation [${name}] [gap_policy] must be a string`);
  }
  const gapPolicy = typeof options.gap_policy === "string" ? options.gap_policy : "skip";
  if (!["skip", "insert_zeros", "keep_values"].includes(gapPolicy)) {
    throw badRequest(`[bucket_sort] aggregation [${name}] has invalid [gap_policy] [${gapPolicy}]`);
  }
  let orderedRows = rows;
  if (clauses.length > 0) {
    const sortableRows = rows.map((row) => ({
      ...row,
      values: clauses.map((clause) => bucketSortValue(row.bucket, clause.field, gapPolicy, name)),
    })).filter((row) => row.values.some((value) => value !== undefined));
    sortableRows.sort((left, right) => {
      for (const [position, clause] of clauses.entries()) {
        const leftValue = left.values[position];
        const rightValue = right.values[position];
        const comparison = compareBucketSortValues(leftValue, rightValue);
        if (comparison !== 0) {
          return leftValue === undefined || leftValue === null || rightValue === undefined || rightValue === null
            ? comparison
            : clause.order === "desc" ? -comparison : comparison;
        }
      }
      return 0;
    });
    orderedRows = sortableRows;
  }
  return orderedRows.slice(rawFrom, rawSize === undefined ? undefined : rawFrom + rawSize)
    .map(({ key, bucket }) => ({ ...(key === undefined ? {} : { key }), bucket }));
}

function cumulativeSumParentBucketRows(
  rows: ParentBucketRow[],
  options: Record<string, unknown>,
  name: string,
): ParentBucketRow[] {
  const allowedOptions = new Set(["buckets_path", "format"]);
  const unsupported = Object.keys(options).find((key) => !allowedOptions.has(key));
  if (unsupported) throw badRequest(`[cumulative_sum] aggregation [${name}] does not support [${unsupported}]`);
  const paths = typeof options.buckets_path === "string"
    ? [options.buckets_path]
    : Array.isArray(options.buckets_path) && options.buckets_path.every((path) => typeof path === "string")
      ? options.buckets_path as string[]
      : [];
  if (paths.length !== 1 || paths[0]!.trim().length === 0) {
    throw badRequest(`[cumulative_sum] aggregation [${name}] requires one non-empty [buckets_path]`);
  }
  if (options.format !== undefined && typeof options.format !== "string") {
    throw badRequest(`[cumulative_sum] aggregation [${name}] [format] must be a string`);
  }
  const format = typeof options.format === "string" ? options.format : undefined;
  let sum = 0;
  return rows.map((row) => {
    const nodes = pipelinePathNodes(row.bucket, paths[0]!, finiteNumber(row.bucket.doc_count));
    if (nodes.length !== 1) {
      throw badRequest(`[cumulative_sum] aggregation [${name}] [buckets_path] [${paths[0]}] must resolve to one value`);
    }
    const increment = pipelineBucketPathValue(nodes[0]!, "insert_zeros");
    if (increment !== undefined && Number.isFinite(increment)) sum += increment;
    const valueAsString = formattedPipelineValue(sum, format);
    return {
      ...row,
      bucket: {
        ...row.bucket,
        [name]: { value: sum, ...(valueAsString === undefined ? {} : { value_as_string: valueAsString }) },
      },
    };
  });
}

function serialDiffParentBucketRows(
  rows: ParentBucketRow[],
  options: Record<string, unknown>,
  name: string,
): ParentBucketRow[] {
  const allowedOptions = new Set(["buckets_path", "gap_policy", "format", "lag"]);
  const unsupported = Object.keys(options).find((key) => !allowedOptions.has(key));
  if (unsupported) throw badRequest(`[serial_diff] aggregation [${name}] does not support [${unsupported}]`);
  const paths = typeof options.buckets_path === "string"
    ? [options.buckets_path]
    : Array.isArray(options.buckets_path) && options.buckets_path.every((path) => typeof path === "string")
      ? options.buckets_path as string[]
      : [];
  if (paths.length === 0 || paths[0]!.trim().length === 0) {
    throw badRequest(`[serial_diff] aggregation [${name}] requires a non-empty [buckets_path]`);
  }
  const gapPolicy = options.gap_policy === undefined ? "skip" : options.gap_policy;
  if (typeof gapPolicy !== "string" || !["skip", "insert_zeros", "keep_values"].includes(gapPolicy)) {
    throw badRequest(`[serial_diff] aggregation [${name}] has invalid [gap_policy] [${String(gapPolicy)}]`);
  }
  if (options.format !== undefined && typeof options.format !== "string") {
    throw badRequest(`[serial_diff] aggregation [${name}] [format] must be a string`);
  }
  const rawLag = options.lag ?? 1;
  if (typeof rawLag !== "number" || !Number.isSafeInteger(rawLag) || rawLag <= 0) {
    throw badRequest(`[serial_diff] aggregation [${name}] [lag] must be a positive integer`);
  }
  if (rawLag >= rows.length) return rows;
  const format = typeof options.format === "string" ? options.format : undefined;
  const previousValues: Array<number | undefined> = [];
  return rows.map((row, position) => {
    const nodes = pipelinePathNodes(row.bucket, paths[0]!, finiteNumber(row.bucket.doc_count));
    if (nodes.length !== 1) {
      throw badRequest(`[serial_diff] aggregation [${name}] [buckets_path] [${paths[0]}] must resolve to one value`);
    }
    const node = nodes[0]!;
    if (node.value !== null && node.value !== undefined && typeof node.value !== "number") {
      throw badRequest(`[serial_diff] aggregation [${name}] buckets_path [${paths[0]}] must resolve to a numeric value`);
    }
    const currentValue = pipelineBucketPathValue(node, gapPolicy);
    const previousValue = position >= rawLag ? previousValues[position - rawLag] : undefined;
    const bucket = { ...row.bucket };
    if (currentValue !== undefined && previousValue !== undefined) {
      const value = currentValue - previousValue;
      const valueAsString = formattedPipelineValue(value, format);
      bucket[name] = { value, ...(valueAsString === undefined ? {} : { value_as_string: valueAsString }) };
    }
    previousValues.push(currentValue);
    return { ...row, bucket };
  });
}

function derivativeUnitMillis(unit: unknown, name: string): number | undefined {
  if (unit === undefined) return undefined;
  if (typeof unit !== "string" || unit.length === 0) {
    throw badRequest(`[derivative] aggregation [${name}] [unit] must be a time unit`);
  }
  const calendarUnits: Record<string, number> = {
    year: 31_556_952_000,
    "1y": 31_556_952_000,
    years: 31_556_952_000,
    quarter: 7_889_238_000,
    "1q": 7_889_238_000,
    month: 2_629_746_000,
    "1M": 2_629_746_000,
    months: 2_629_746_000,
    week: 604_800_000,
    "1w": 604_800_000,
    day: 86_400_000,
    "1d": 86_400_000,
    hour: 3_600_000,
    "1h": 3_600_000,
    minute: 60_000,
    "1m": 60_000,
    second: 1_000,
    "1s": 1_000,
  };
  const calendarMillis = calendarUnits[unit];
  if (calendarMillis !== undefined) return calendarMillis;
  const duration = /^(\d+)(ms|s|m|h|d|w)$/u.exec(unit);
  if (!duration) throw badRequest(`[derivative] aggregation [${name}] has invalid [unit] [${unit}]`);
  const amount = Number(duration[1]);
  const unitMillis: Record<string, number> = {
    ms: 1,
    s: 1_000,
    m: 60_000,
    h: 3_600_000,
    d: 86_400_000,
    w: 604_800_000,
  };
  const baseUnitMillis = unitMillis[duration[2]!];
  if (baseUnitMillis === undefined) throw badRequest(`[derivative] aggregation [${name}] has invalid [unit] [${unit}]`);
  const millis = amount * baseUnitMillis;
  if (!Number.isSafeInteger(millis) || millis <= 0) {
    throw badRequest(`[derivative] aggregation [${name}] has invalid [unit] [${unit}]`);
  }
  return millis;
}

function derivativeOutputValue(
  value: number,
  normalizationFactor: number | undefined,
  format: string | undefined,
): Record<string, unknown> {
  const result = pipelineOutputValue(value, format);
  if (normalizationFactor === undefined || normalizationFactor <= 0) return result;
  const normalizedValue = value / normalizationFactor;
  return {
    ...result,
    normalized_value: Number.isFinite(normalizedValue) ? normalizedValue : null,
    ...(Number.isFinite(normalizedValue) && format !== undefined
      ? { normalized_value_as_string: formattedPipelineValue(normalizedValue, format) }
      : {}),
  };
}

function derivativeParentBucketRows(
  rows: ParentBucketRow[],
  options: Record<string, unknown>,
  name: string,
  missingAggregationNames: ReadonlySet<string>,
): ParentBucketRow[] {
  const allowedOptions = new Set(["buckets_path", "gap_policy", "format", "unit"]);
  const unsupported = Object.keys(options).find((key) => !allowedOptions.has(key));
  if (unsupported) throw badRequest(`[derivative] aggregation [${name}] does not support [${unsupported}]`);
  const paths = typeof options.buckets_path === "string"
    ? [options.buckets_path]
    : Array.isArray(options.buckets_path) && options.buckets_path.every((path) => typeof path === "string")
      ? options.buckets_path as string[]
      : [];
  if (paths.length !== 1 || paths[0]!.trim().length === 0) {
    throw badRequest(`[derivative] aggregation [${name}] requires one non-empty [buckets_path]`);
  }
  const gapPolicy = options.gap_policy === undefined ? "skip" : options.gap_policy;
  if (typeof gapPolicy !== "string" || !["skip", "insert_zeros", "keep_values"].includes(gapPolicy)) {
    throw badRequest(`[derivative] aggregation [${name}] has invalid [gap_policy] [${String(gapPolicy)}]`);
  }
  if (options.format !== undefined && typeof options.format !== "string") {
    throw badRequest(`[derivative] aggregation [${name}] [format] must be a string`);
  }
  const format = typeof options.format === "string" ? options.format : undefined;
  const unitMillis = derivativeUnitMillis(options.unit, name);
  let previousValue: number | undefined;
  let previousKey: number | undefined;
  return rows.map((row) => {
    const nodes = pipelinePathNodes(row.bucket, paths[0]!, finiteNumber(row.bucket.doc_count), missingAggregationNames);
    if (nodes.length !== 1) {
      throw badRequest(`[derivative] aggregation [${name}] [buckets_path] [${paths[0]}] must resolve to one value`);
    }
    const node = nodes[0]!;
    if (node.value !== null && node.value !== undefined && typeof node.value !== "number") {
      throw badRequest(`[derivative] aggregation [${name}] [buckets_path] [${paths[0]}] must resolve to a numeric value`);
    }
    const currentValue = pipelineBucketPathValue(node, gapPolicy);
    const currentKey = row.bucket.key;
    if (typeof currentKey !== "number" || !Number.isFinite(currentKey)) {
      throw badRequest(`[derivative] aggregation [${name}] parent bucket must have a numeric key`);
    }
    const bucket = { ...row.bucket };
    if (currentValue !== undefined && previousValue !== undefined) {
      const value = currentValue - previousValue;
      const normalizationFactor = unitMillis === undefined || previousKey === undefined
        ? undefined
        : (currentKey - previousKey) / unitMillis;
      bucket[name] = derivativeOutputValue(value, normalizationFactor, format);
    }
    previousValue = currentValue;
    previousKey = currentKey;
    return { ...row, bucket };
  });
}

function applyParentBucketPipelines(
  results: Record<string, unknown>,
  definitions: Record<string, unknown>,
): Record<string, unknown> {
  for (const [name, rawDefinition] of Object.entries(definitions)) {
    const parsed = aggregationDefinition(rawDefinition);
    if (!parsed?.children) continue;
    const pipelines = Object.entries(parsed.children).flatMap(([pipelineName, pipelineDefinition]) => {
      const child = aggregationDefinition(pipelineDefinition);
      return child && ["bucket_selector", "bucket_sort", "cumulative_sum", "derivative", "serial_diff"].includes(child.type)
        ? [{ name: pipelineName, type: child.type, options: child.options }]
        : [];
    });
    if (pipelines.length === 0) continue;
    if (pipelines.some((pipeline) => pipeline.type === "bucket_sort") && !multiBucketAggregationTypes.has(parsed.type)) {
      const sort = pipelines.find((pipeline) => pipeline.type === "bucket_sort")!;
      throw badRequest(`[bucket_sort] aggregation [${sort.name}] must be inside a multi-bucket aggregation`);
    }
    const cumulativeSum = pipelines.find((pipeline) => pipeline.type === "cumulative_sum");
    if (cumulativeSum && !["histogram", "date_histogram"].includes(parsed.type)) {
      throw badRequest(`[cumulative_sum] aggregation [${cumulativeSum.name}] must have a histogram or date_histogram parent`);
    }
    if (cumulativeSum && parsed.options.min_doc_count !== undefined && parsed.options.min_doc_count !== 0) {
      throw badRequest(`[cumulative_sum] parent histogram must have [min_doc_count] of [0]`);
    }
    const derivative = pipelines.find((pipeline) => pipeline.type === "derivative");
    if (derivative && !["histogram", "date_histogram"].includes(parsed.type)) {
      throw badRequest(`[derivative] aggregation [${derivative.name}] must have a histogram or date_histogram parent`);
    }
    if (derivative && parsed.options.min_doc_count !== undefined && parsed.options.min_doc_count !== 0) {
      throw badRequest(`[derivative] parent histogram must have [min_doc_count] of [0]`);
    }
    const serialDiff = pipelines.find((pipeline) => pipeline.type === "serial_diff");
    if (serialDiff && !["histogram", "date_histogram"].includes(parsed.type)) {
      throw badRequest(`[serial_diff] aggregation [${serialDiff.name}] must have a histogram or date_histogram parent`);
    }
    const aggregation = asObject(results[name]);
    const rawBuckets = aggregation?.buckets;
    const rows: ParentBucketRow[] = Array.isArray(rawBuckets)
      ? rawBuckets.map(asObject).flatMap((bucket) => bucket ? [{ bucket }] : [])
      : Object.entries(asObject(rawBuckets) ?? {}).flatMap(([key, rawBucket]) => {
        const bucket = asObject(rawBucket);
        return bucket ? [{ key, bucket }] : [];
      });
    if (!aggregation || !Array.isArray(rawBuckets) && !asObject(rawBuckets)) {
      const pipeline = pipelines[0]!;
      throw badRequest(`[${pipeline.type}] aggregation [${pipeline.name}] must be inside a multi-bucket aggregation`);
    }
    let selectedRows = rows;
    const missingPipelineMetrics = new Set(pipelines
      .filter((pipeline) => !["bucket_selector", "bucket_sort"].includes(pipeline.type))
      .map((pipeline) => pipeline.name));
    for (const pipeline of pipelines) {
      if (pipeline.type === "bucket_selector") {
        selectedRows = selectedRows.flatMap((row) => {
          const result = asObject(row.bucket[pipeline.name]);
          if (typeof result?.[bucketSelectorDecisionField] !== "boolean") {
            throw badRequest(`[bucket_selector] aggregation [${pipeline.name}] must be inside a multi-bucket aggregation`);
          }
          if (result[bucketSelectorDecisionField] !== true) return [];
          const bucket = { ...row.bucket };
          delete bucket[pipeline.name];
          return [{ ...row, bucket }];
        });
      } else if (pipeline.type === "bucket_sort") {
        selectedRows = sortParentBucketRows(selectedRows, pipeline.options, pipeline.name);
      } else if (pipeline.type === "cumulative_sum") {
        selectedRows = cumulativeSumParentBucketRows(selectedRows, pipeline.options, pipeline.name);
      } else if (pipeline.type === "derivative") {
        selectedRows = derivativeParentBucketRows(selectedRows, pipeline.options, pipeline.name, missingPipelineMetrics);
      } else {
        selectedRows = serialDiffParentBucketRows(selectedRows, pipeline.options, pipeline.name);
      }
    }
    results[name] = {
      ...aggregation,
      buckets: Array.isArray(rawBuckets)
        ? selectedRows.map((row) => row.bucket)
        : Object.fromEntries(selectedRows.flatMap((row) => row.key === undefined ? [] : [[row.key, row.bucket]])),
    };
  }
  return results;
}

function formattedPipelineValue(value: number, format: string | undefined): string | undefined {
  if (format === undefined) return undefined;
  const pattern = format.trim();
  const numericPattern = pattern.replace(/[^0#,.%]/gu, "");
  const fraction = numericPattern.split(".")[1]?.replace(/[^0#]/gu, "") ?? "";
  const minimumFractionDigits = [...fraction].filter((digit) => digit === "0").length;
  const maximumFractionDigits = Math.min(20, fraction.length);
  const integerPattern = numericPattern.split(".")[0] ?? "0";
  const minimumIntegerDigits = Math.max(1, [...integerPattern].filter((digit) => digit === "0").length);
  const percentage = pattern.includes("%");
  return `${new Intl.NumberFormat("en-US", {
    useGrouping: pattern.includes(","),
    minimumIntegerDigits,
    minimumFractionDigits: Math.min(20, minimumFractionDigits),
    maximumFractionDigits: Math.max(minimumFractionDigits, maximumFractionDigits),
  }).format(percentage ? value * 100 : value)}${percentage ? "%" : ""}`;
}

function pipelineOutputValue(value: number | null, format: string | undefined): Record<string, unknown> {
  return {
    value,
    ...(value === null ? {} : formattedPipelineValue(value, format) === undefined
      ? {}
      : { value_as_string: formattedPipelineValue(value, format) }),
  };
}

function formattedPipelineStats(
  stats: Record<string, number | null>,
  format: string | undefined,
): Record<string, unknown> {
  if (format === undefined || stats.count === 0) return stats;
  return {
    ...stats,
    min_as_string: formattedPipelineValue(stats.min!, format),
    max_as_string: formattedPipelineValue(stats.max!, format),
    avg_as_string: formattedPipelineValue(stats.avg!, format),
    sum_as_string: formattedPipelineValue(stats.sum!, format),
  };
}

function applyPipelineAggregations(
  results: Record<string, unknown>,
  definitions: Record<string, unknown>,
  context: SynonymAnalysisContext,
  currentBucketDocCount: number | undefined,
  parentIsMultiBucket: boolean,
): Record<string, unknown> {
  for (const [name, rawDefinition] of Object.entries(definitions)) {
    const parsed = aggregationDefinition(rawDefinition);
    if (!parsed || !pipelineAggregationTypes.has(parsed.type)) continue;
    const { type, options, children } = parsed;
    if (children) throw badRequest(`[${type}] aggregation [${name}] cannot have sub-aggregations`);
    if (type === "bucket_sort" || type === "cumulative_sum" || type === "derivative" || type === "serial_diff") {
      if (!parentIsMultiBucket) {
        throw badRequest(`[${type}] aggregation [${name}] must be inside a multi-bucket aggregation`);
      }
      continue;
    }
    if (parentBucketPipelineAggregationTypes.has(type)) {
      if (!parentIsMultiBucket) throw badRequest(`[${type}] aggregation [${name}] must be inside a multi-bucket aggregation`);
      const allowedOptions = new Set(["buckets_path", "script", "gap_policy"]);
      if (type === "bucket_script") allowedOptions.add("format");
      const unsupported = Object.keys(options).find((key) => !allowedOptions.has(key));
      if (unsupported) throw badRequest(`[${type}] aggregation [${name}] does not support [${unsupported}]`);
      const paths = pipelineBucketPaths(options.buckets_path, name, type);
      const gapPolicy = typeof options.gap_policy === "string" ? options.gap_policy : "skip";
      if (!["skip", "insert_zeros", "keep_values"].includes(gapPolicy)) {
        throw badRequest(`[${type}] aggregation [${name}] has invalid [gap_policy] [${gapPolicy}]`);
      }
      if (options.format !== undefined && typeof options.format !== "string") {
        throw badRequest(`[${type}] aggregation [${name}] [format] must be a string`);
      }
      const scriptObject = typeof options.script === "string" ? undefined : asObject(options.script);
      if (scriptObject?.params !== undefined && !asObject(scriptObject.params)) {
        throw badRequest(`[${type}] aggregation [${name}] [script.params] must be an object`);
      }
      const script = painlessScriptInput(options.script, context);
      const params: Record<string, unknown> = {};
      let skipBucket = false;
      for (const [variable, path] of paths) {
        const nodes = pipelinePathNodes(results, path, currentBucketDocCount);
        if (nodes.length !== 1) {
          throw badRequest(`[${type}] aggregation [${name}] [buckets_path] [${path}] must resolve to one numeric value`);
        }
        const value = pipelineBucketPathValue(nodes[0]!, gapPolicy);
        if (value === undefined) {
          skipBucket = true;
          break;
        }
        params[variable] = value;
      }
      if (skipBucket) {
        if (type === "bucket_selector") results[name] = { [bucketSelectorDecisionField]: true };
        continue;
      }
      const output = executePainlessScript(script.source, {
        context: type === "bucket_script" ? "bucket_script" : "bucket_selector",
        params: { ...script.params, ...params },
      });
      if (type === "bucket_selector") {
        results[name] = { [bucketSelectorDecisionField]: output };
      } else if (output !== null && output !== undefined) {
        results[name] = pipelineOutputValue(typeof output === "number" && Number.isFinite(output) ? output : null, typeof options.format === "string" ? options.format : undefined);
      }
      continue;
    }
    const allowedOptions = new Set(["buckets_path", "gap_policy", "format"]);
    if (type === "extended_stats_bucket") allowedOptions.add("sigma");
    if (type === "percentiles_bucket") {
      allowedOptions.add("percents");
      allowedOptions.add("keyed");
    }
    const unsupported = Object.keys(options).find((key) => !allowedOptions.has(key));
    if (unsupported) throw badRequest(`[${type}] aggregation [${name}] does not support [${unsupported}]`);
    const paths = typeof options.buckets_path === "string"
      ? [options.buckets_path]
      : Array.isArray(options.buckets_path) && options.buckets_path.every((path) => typeof path === "string")
        ? options.buckets_path as string[]
        : [];
    if (paths.length === 0 || paths[0]!.trim().length === 0) {
      throw badRequest(`[${type}] aggregation [${name}] requires [buckets_path]`);
    }
    const gapPolicy = typeof options.gap_policy === "string" ? options.gap_policy : "skip";
    if (!["skip", "insert_zeros", "keep_values"].includes(gapPolicy)) {
      throw badRequest(`[${type}] aggregation [${name}] has invalid [gap_policy] [${gapPolicy}]`);
    }
    if (options.format !== undefined && typeof options.format !== "string") {
      throw badRequest(`[${type}] aggregation [${name}] [format] must be a string`);
    }
    const format = typeof options.format === "string" ? options.format : undefined;
    const values = pipelineNumericValues(pipelinePathNodes(results, paths[0]!), gapPolicy);
    if (type === "sum_bucket") {
      const value = values.reduce((sum, current) => sum + current, 0);
      results[name] = pipelineOutputValue(value, format);
    } else if (type === "avg_bucket") {
      const value = values.length > 0 ? values.reduce((sum, current) => sum + current, 0) / values.length : null;
      results[name] = pipelineOutputValue(value, format);
    } else if (type === "min_bucket" || type === "max_bucket") {
      const value = values.length === 0 ? null : type === "min_bucket" ? minimumNumber(values) : maximumNumber(values);
      results[name] = pipelineOutputValue(value, format);
    } else if (type === "stats_bucket" || type === "extended_stats_bucket") {
      const stats = statsFor(values);
      if (type === "stats_bucket") {
        results[name] = formattedPipelineStats(stats, format);
        continue;
      }
      const average = typeof stats.avg === "number" ? stats.avg : null;
      const sumOfSquares = values.reduce((sum, value) => sum + value * value, 0);
      const squaredDeviationSum = average === null ? 0 : values.reduce((sum, value) => sum + (value - average) ** 2, 0);
      const variance = values.length === 0 ? null : squaredDeviationSum / values.length;
      const sampleVariance = values.length > 1 ? squaredDeviationSum / (values.length - 1) : null;
      const standardDeviation = variance === null ? null : Math.sqrt(variance);
      const sigma = options.sigma === undefined ? 2 : Number(options.sigma);
      if (!Number.isFinite(sigma) || sigma < 0) throw badRequest(`[extended_stats_bucket] aggregation [${name}] [sigma] must be non-negative`);
      results[name] = {
        ...formattedPipelineStats(stats, format),
        sum_of_squares: sumOfSquares,
        variance,
        variance_population: variance,
        variance_sampling: sampleVariance,
        std_deviation: standardDeviation,
        std_deviation_population: standardDeviation,
        std_deviation_sampling: sampleVariance === null ? null : Math.sqrt(sampleVariance),
        std_deviation_bounds: average === null || standardDeviation === null ? null : {
          upper: average + sigma * standardDeviation,
          lower: average - sigma * standardDeviation,
        },
      };
    } else {
      const rawPercents = options.percents ?? [1, 5, 25, 50, 75, 95, 99];
      if (!Array.isArray(rawPercents) || rawPercents.some((percent) => typeof percent !== "number" || !Number.isFinite(percent) || percent < 0 || percent > 100)) {
        throw badRequest(`[percentiles_bucket] aggregation [${name}] [percents] must contain numbers from [0] to [100]`);
      }
      if (options.keyed !== undefined && typeof options.keyed !== "boolean") {
        throw badRequest(`[percentiles_bucket] aggregation [${name}] [keyed] must be a boolean`);
      }
      values.sort((left, right) => left - right);
      const percentileValuesByKey = Object.fromEntries(rawPercents.map((percent) => {
        if (values.length === 0) return [String(percent), null];
        const index = Math.round((percent / 100) * (values.length - 1));
        return [String(percent), values[index]!];
      }));
      if (options.keyed === false) {
        results[name] = {
          values: rawPercents.map((percent) => {
            const value = percentileValuesByKey[String(percent)] ?? null;
            return {
              key: percent,
              value,
              ...(value === null ? {} : formattedPipelineValue(value, format) === undefined
                ? {}
                : { value_as_string: formattedPipelineValue(value, format) }),
            };
          }),
        };
      } else {
        const formattedPercentileValues: Record<string, unknown> = {};
        for (const percent of rawPercents) {
          const value = percentileValuesByKey[String(percent)] ?? null;
          const key = percentileKey(percent);
          formattedPercentileValues[key] = value;
          if (value !== null) {
            const valueAsString = formattedPipelineValue(value, format);
            if (valueAsString !== undefined) formattedPercentileValues[`${key}_as_string`] = valueAsString;
          }
        }
        results[name] = { values: formattedPercentileValues };
      }
    }
  }
  return results;
}

function mergeAggregationBucketRows(
  bucketLists: Record<string, unknown>[][],
  children: Record<string, unknown> | undefined,
  bucketKey: (bucket: Record<string, unknown>) => string,
  context: SynonymAnalysisContext,
): Record<string, unknown>[] {
  const grouped = new Map<string, Record<string, unknown>[]>();
  for (const buckets of bucketLists) {
    for (const bucket of buckets) {
      const key = bucketKey(bucket);
      if (!grouped.has(key)) aggregationBudget(context).consume();
      const rows = grouped.get(key) ?? [];
      rows.push(bucket);
      grouped.set(key, rows);
    }
  }
  return [...grouped.values()].map((rows) => {
    const docCount = rows.reduce((sum, bucket) => sum + finiteNumber(bucket.doc_count), 0);
    return {
      ...rows[0],
      doc_count: docCount,
      ...(children ? reduceAggregations(children, rows, context, docCount, true) : {}),
    };
  });
}

function mergeAggregationBucketRowsByPosition(
  bucketLists: Record<string, unknown>[][],
  children: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
): Record<string, unknown>[] {
  const count = bucketLists.reduce((max, buckets) => Math.max(max, buckets.length), 0);
  aggregationBudget(context).consume(count);
  return Array.from({ length: count }, (_, position) => bucketLists
    .flatMap((buckets) => buckets[position] ? [buckets[position]!] : []))
    .filter((rows) => rows.length > 0)
    .map((rows) => {
      const docCount = rows.reduce((sum, bucket) => sum + finiteNumber(bucket.doc_count), 0);
      return {
        ...rows[0],
        doc_count: docCount,
        ...(children ? reduceAggregations(children, rows, context, docCount, true) : {}),
      };
    });
}

function percentileValues(values: number[], percents: number[]): Record<string, number | null> {
  return Object.fromEntries(percents.map((percent) => {
    if (values.length === 0) return [String(percent), null];
    const position = Math.max(0, Math.min(values.length - 1, (percent / 100) * (values.length - 1)));
    const lower = Math.floor(position);
    const upper = Math.ceil(position);
    return [String(percent), values[lower]! + (values[upper]! - values[lower]!) * (position - lower)];
  }));
}

function medianAbsoluteDeviation(values: number[]): number | null {
  if (values.length === 0) return null;
  const sorted = [...values].sort((left, right) => left - right);
  const median = percentileValues(sorted, [50])["50"];
  if (median === null || median === undefined) return null;
  const deviations = sorted.map((value) => Math.abs(value - median)).sort((left, right) => left - right);
  return percentileValues(deviations, [50])["50"] ?? null;
}

function matrixStatsResult(
  rows: Array<Record<string, number>>,
  fields: string[],
  sqlMetric?: string,
): Record<string, unknown> {
  const statistics = fields.flatMap((name) => {
    const values = rows.flatMap((row) => row[name] === undefined ? [] : [row[name]!]);
    if (values.length === 0) return [];
    const count = values.length;
    const mean = values.reduce((sum, value) => sum + value, 0) / count;
    const centered = values.map((value) => value - mean);
    const sumOfSquares = centered.reduce((sum, value) => sum + value ** 2, 0);
    const sumOfCubes = centered.reduce((sum, value) => sum + value ** 3, 0);
    const sumOfFourthPowers = centered.reduce((sum, value) => sum + value ** 4, 0);
    const variance = sumOfSquares / (count - 1);
    const skewness = Math.sqrt(count) * sumOfCubes / Math.pow(sumOfSquares, 1.5);
    const kurtosis = count * sumOfFourthPowers / (sumOfSquares ** 2);
    const covariance: Record<string, number> = {};
    const correlation: Record<string, number> = {};
    for (const otherName of fields) {
      const pairs = rows.flatMap((row) => row[name] === undefined || row[otherName] === undefined
        ? []
        : [[row[name]!, row[otherName]!] as const]);
      if (name === otherName) {
        covariance[otherName] = variance;
        correlation[otherName] = 1;
      } else if (pairs.length > 1) {
        const leftMean = pairs.reduce((sum, pair) => sum + pair[0], 0) / pairs.length;
        const rightMean = pairs.reduce((sum, pair) => sum + pair[1], 0) / pairs.length;
        const pairVarianceLeft = pairs.reduce((sum, pair) => sum + (pair[0] - leftMean) ** 2, 0) / (pairs.length - 1);
        const pairVarianceRight = pairs.reduce((sum, pair) => sum + (pair[1] - rightMean) ** 2, 0) / (pairs.length - 1);
        const covarianceValue = pairs.reduce((sum, pair) => sum + (pair[0] - leftMean) * (pair[1] - rightMean), 0) / (pairs.length - 1);
        covariance[otherName] = covarianceValue;
        correlation[otherName] = covarianceValue / Math.sqrt(pairVarianceLeft * pairVarianceRight);
      }
    }
    return [{ name, count, mean, variance, skewness, kurtosis, covariance, correlation }];
  });
  const result: Record<string, unknown> = {
    doc_count: rows.length,
    fields: statistics,
  };
  if (sqlMetric && statistics.length === 1) {
    result.value = (statistics[0] as Record<string, unknown> | undefined)?.[sqlMetric] ?? null;
  }
  return result;
}

export function reduceAggregations(
  definitions: Record<string, unknown>,
  shardAggregations: Array<Record<string, unknown> | undefined>,
  context: SynonymAnalysisContext = {},
  currentBucketDocCount?: number,
  currentParentIsMultiBucket = false,
  maxBuckets?: number,
): Record<string, unknown> {
  if (!(context as AggregationContext)[aggregationBudgetKey]) validateAggregationDepth(definitions);
  context = withAggregationBudget(context, maxBuckets);
  const budget = aggregationBudget(context);
  const results: Record<string, unknown> = {};
  const availableAggregations = shardAggregations.filter((aggregation): aggregation is Record<string, unknown> => aggregation !== undefined);
  for (const [name, rawDefinition] of Object.entries(definitions)) {
    const parsed = aggregationDefinition(rawDefinition);
    if (!parsed) continue;
    const { type, options, children } = parsed;
    if (pipelineAggregationTypes.has(type)) continue;
    const partials = aggregationRows(availableAggregations, name);

    if (type === "roaring_bitmap") {
      const shardBitmaps = partials.flatMap((partial) => {
        const state = asObject(partial[internalShardAggregationStateKey]);
        return typeof state?.bitmap === "string"
          && (state.width === "integer" || state.width === "long")
          ? [{ bitmap: state.bitmap, width: state.width as RoaringBitmapWidth }]
          : [];
      });
      if (shardBitmaps.length === 0) {
        results[name] = { value: null };
        continue;
      }
      const widths = new Set(shardBitmaps.map(({ width }) => width));
      if (widths.size > 1) {
        throw badRequest(`[roaring_bitmap] aggregation field [${String(options.field ?? "")}] must have the same type on all searched indices`);
      }
      const width = shardBitmaps[0]!.width;
      results[name] = { value: unionPortableRoaringBitmaps(shardBitmaps.map(({ bitmap }) => bitmap), width) };
      continue;
    }

    if (type === "geo_bounds") {
      const state = emptyGeoBoundsState();
      for (const partial of partials) {
        const shardState = asObject(partial[internalShardAggregationStateKey]);
        if (shardState) mergeGeoBoundsState(state, shardState as Partial<GeoBoundsState>);
      }
      results[name] = geoBoundsResult(state, options.wrap_longitude !== false);
      continue;
    }

    if (type === "geo_centroid") {
      const state = emptyGeoCentroidAccumulator();
      for (const partial of partials) {
        const shardState = asObject(partial[internalShardAggregationStateKey]);
        if (shardState) mergeGeoCentroidState(state, shardState);
      }
      results[name] = geoCentroidResult(state);
      continue;
    }

    if (type === "value_count") {
      results[name] = { value: partials.reduce((sum, partial) => sum + finiteNumber(partial.value), 0) };
      continue;
    }
    if (type === "sum") {
      results[name] = singleMetric(partials.reduce((sum, partial) => sum + finiteNumber(partial.value), 0), shardMetricFormat(partials, options));
      continue;
    }
    if (type === "avg") {
      const states = partials.map((partial) => asObject(partial[internalShardAggregationStateKey]) ?? {});
      const count = states.reduce((sum, state) => sum + finiteNumber(state.count), 0);
      const total = states.reduce((sum, state) => sum + finiteNumber(state.sum), 0);
      results[name] = singleMetric(count === 0 ? null : total / count, shardMetricFormat(partials, options));
      continue;
    }
    if (type === "weighted_avg") {
      const states = partials.map((partial) => asObject(partial[internalShardAggregationStateKey]) ?? {});
      const weightedValueSum = compensatedSum(states.map((state) => finiteNumber(state.weighted_value_sum)));
      const weightSum = compensatedSum(states.map((state) => finiteNumber(state.weight_sum)));
      const value = weightSum === 0 ? null : weightedValueSum / weightSum;
      const valueAsString = value === null || typeof options.format !== "string"
        ? undefined
        : formattedPipelineValue(value, options.format);
      results[name] = {
        value,
        ...(valueAsString === undefined ? {} : { value_as_string: valueAsString }),
      };
      continue;
    }
    if (type === "min" || type === "max") {
      const values = partials.flatMap((partial) => partial.value === null || partial.value === undefined ? [] : [Number(partial.value)])
        .filter(Number.isFinite);
      const value = values.length === 0 ? null : type === "min" ? minimumNumber(values) : maximumNumber(values);
      const valueAsString = partials.find((partial) => partial.value === value && typeof partial.value_as_string === "string")?.value_as_string;
      results[name] = { value, ...(valueAsString === undefined ? {} : { value_as_string: valueAsString }) };
      continue;
    }
    if (type === "stats") {
      const count = partials.reduce((sum, partial) => sum + finiteNumber(partial.count), 0);
      const total = partials.reduce((sum, partial) => sum + finiteNumber(partial.sum), 0);
      const minima = partials.flatMap((partial) => partial.min === null || partial.min === undefined ? [] : [Number(partial.min)])
        .filter(Number.isFinite);
      const maxima = partials.flatMap((partial) => partial.max === null || partial.max === undefined ? [] : [Number(partial.max)])
        .filter(Number.isFinite);
      const stats = {
        count,
        min: minima.length === 0 ? null : minimumNumber(minima),
        max: maxima.length === 0 ? null : maximumNumber(maxima),
        avg: count === 0 ? null : total / count,
        sum: total,
      };
      results[name] = { ...stats, ...metricStrings(stats, shardMetricFormat(partials, options)) };
      continue;
    }
    if (type === "extended_stats") {
      const states = partials.map((partial) => ({
        partial,
        state: asObject(partial[internalShardAggregationStateKey]) ?? {},
      }));
      const count = states.reduce((sum, entry) => sum + finiteNumber(entry.state.count, finiteNumber(entry.partial.count)), 0);
      const total = states.reduce((sum, entry) => sum + finiteNumber(entry.state.sum, finiteNumber(entry.partial.sum)), 0);
      const sumOfSquares = states.reduce((sum, entry) => sum + finiteNumber(entry.state.sum_of_squares, finiteNumber(entry.partial.sum_of_squares)), 0);
      const average = count === 0 ? null : total / count;
      const squaredDeviationSum = average === null ? 0 : states.reduce((sum, entry) => {
        const shardCount = finiteNumber(entry.state.count, finiteNumber(entry.partial.count));
        if (shardCount === 0) return sum;
        const shardSum = finiteNumber(entry.state.sum, finiteNumber(entry.partial.sum));
        const shardAverage = shardSum / shardCount;
        const shardDeviation = finiteNumber(entry.state.squared_deviation_sum);
        return sum + shardDeviation + shardCount * (shardAverage - average) ** 2;
      }, 0);
      const variance = count === 0 ? null : Math.max(0, squaredDeviationSum / count);
      const samplingVariance = count > 1 ? Math.max(0, squaredDeviationSum / (count - 1)) : null;
      const standardDeviation = variance === null ? null : Math.sqrt(variance);
      const minima = states.flatMap(({ partial }) => partial.min === null || partial.min === undefined ? [] : [Number(partial.min)])
        .filter(Number.isFinite);
      const maxima = states.flatMap(({ partial }) => partial.max === null || partial.max === undefined ? [] : [Number(partial.max)])
        .filter(Number.isFinite);
      results[name] = {
        count,
        min: minima.length === 0 ? null : minimumNumber(minima),
        max: maxima.length === 0 ? null : maximumNumber(maxima),
        avg: average,
        sum: total,
        sum_of_squares: sumOfSquares,
        variance,
        variance_population: variance,
        variance_sampling: samplingVariance,
        std_deviation: standardDeviation,
        std_deviation_population: standardDeviation,
        std_deviation_sampling: samplingVariance === null ? null : Math.sqrt(samplingVariance),
        std_deviation_bounds: standardDeviation === null || average === null ? null : {
          upper: average + 2 * standardDeviation,
          lower: average - 2 * standardDeviation,
        },
      };
      continue;
    }
    if (type === "cardinality") {
      const values = partials.flatMap((partial) => {
        const state = asObject(partial[internalShardAggregationStateKey]);
        return Array.isArray(state?.values) ? state.values : [];
      });
      results[name] = { value: uniqueValues(values).length };
      continue;
    }
    if (type === "matrix_stats") {
      const fields = Array.isArray(options.fields) ? options.fields.map(String) : [];
      const rows = partials.flatMap((partial) => {
        const state = asObject(partial[internalShardAggregationStateKey]);
        return Array.isArray(state?.rows)
          ? state.rows.map(asObject).filter((row): row is Record<string, unknown> => row !== undefined)
            .map((row) => Object.fromEntries(Object.entries(row).map(([field, value]) => [field, Number(value)])))
          : [];
      }) as Array<Record<string, number>>;
      results[name] = matrixStatsResult(rows, fields, typeof options.sql_metric === "string" ? options.sql_metric : undefined);
      continue;
    }
    if (type === "median_absolute_deviation") {
      const method = percentileAggregationMethod(options, name, "median_absolute_deviation");
      const states = percentileAggregationTDigestStates(partials, method.compression);
      const merged = mergeTDigestStates(states, method.compression);
      results[name] = { value: tdigestMedianAbsoluteDeviation(merged, method.compression) };
      continue;
    }
    if (type === "multi_terms") {
      const buckets = mergeAggregationBucketRows(
        partials.map(aggregationBucketRows),
        children,
        (bucket) => aggregationValueKey(bucket.key),
        context,
      );
      const minimum = Number(options.min_doc_count ?? 1);
      const eligible = buckets.filter((bucket) => finiteNumber(bucket.doc_count) >= minimum);
      const orderCriteria = multiTermsOrderCriteria(options.order);
      eligible.sort((left, right) => compareMultiTermsBuckets(left, right, orderCriteria));
      const sizeValue = options.size ?? 10;
      if (typeof sizeValue !== "number" || !Number.isSafeInteger(sizeValue) || sizeValue < 1) {
        throw badRequest(`[multi_terms] aggregation [${name}] [size] must be a positive integer`);
      }
      const showBucketError = options.show_term_doc_count_error === true;
      const selected = eligible.slice(0, sizeValue).map((bucket) => ({
        ...bucket,
        ...(showBucketError ? { doc_count_error_upper_bound: 0 } : {}),
      }));
      results[name] = {
        doc_count_error_upper_bound: 0,
        sum_other_doc_count: eligible.slice(sizeValue).reduce((sum, bucket) => sum + finiteNumber(bucket.doc_count), 0),
        buckets: selected,
      };
      continue;
    }
    if (type === "percentiles") {
      const percents = percentileAggregationPercents(options, name);
      const method = percentileAggregationMethod(options, name, "percentiles");
      if (method.method === "hdr") {
        const buckets = mergeHDRBuckets(percentileAggregationHDRStates(partials, method.significantDigits));
        results[name] = percentileAggregationResult(hdrPercentiles(buckets, percents), percents, options, name);
      } else {
        const states = percentileAggregationTDigestStates(partials, method.compression);
        results[name] = percentileAggregationResult(
          tdigestPercentiles(mergeTDigestStates(states, method.compression), percents),
          percents,
          options,
          name,
        );
      }
      continue;
    }
    if (type === "percentile_ranks") {
      const targets = percentileAggregationTargets(options, name);
      const method = percentileAggregationMethod(options, name, "percentile_ranks");
      const rankValues = method.method === "hdr"
        ? hdrRanks(mergeHDRBuckets(percentileAggregationHDRStates(partials, method.significantDigits)), targets, method.significantDigits)
        : tdigestRanks(
          mergeTDigestStates(percentileAggregationTDigestStates(partials, method.compression), method.compression),
          targets,
        );
      const ranks = targets.map((target, position) => [target, rankValues[position]!] as const);
      results[name] = {
        values: options.keyed === false
          ? ranks.map(([key, value]) => ({ key, value }))
          : Object.fromEntries(ranks.map(([key, value]) => [percentileKey(key), value])),
      };
      continue;
    }
    if (type === "terms") {
      const buckets = mergeAggregationBucketRows(partials.map(aggregationBucketRows), children, (bucket) => aggregationValueKey(bucket.key), context);
      const minimum = Number(options.min_doc_count ?? 1);
      const eligible = buckets.filter((bucket) => finiteNumber(bucket.doc_count) >= minimum)
        .sort(termsBucketComparator(options, children, partials.some((partial) => asObject(partial[internalShardAggregationStateKey])?.ip === true)).compare);
      const size = Math.max(0, Math.floor(Number(options.size ?? 10)));
      results[name] = {
        doc_count_error_upper_bound: 0,
        sum_other_doc_count: eligible.slice(size).reduce((sum, bucket) => sum + finiteNumber(bucket.doc_count), 0),
        buckets: eligible.slice(0, size),
      };
      continue;
    }
    if (type === "range" || type === "date_range") {
      const bucketLists = partials.map(aggregationBucketRows);
      const rows = options.keyed === true
        ? mergeAggregationBucketRows(bucketLists, children, (bucket) => String(bucket.key), context)
        : mergeAggregationBucketRowsByPosition(bucketLists, children, context);
      const buckets = options.keyed === true
        ? Object.fromEntries(rows.map((bucket) => [String(bucket.key), Object.fromEntries(Object.entries(bucket).filter(([key]) => key !== "key"))]))
        : rows;
      const metadata = asObject(asObject(rawDefinition)?.meta);
      results[name] = {
        buckets,
        ...(metadata === undefined ? {} : { meta: metadata }),
      };
      continue;
    }
    if (type === "filters") {
      const rawFilters = options.filters;
      const keyedInput = !Array.isArray(rawFilters);
      const filterEntries = Array.isArray(rawFilters)
        ? rawFilters.map((filter, index) => [String(index), filter] as const)
        : Object.entries(asObject(rawFilters) ?? {}).sort(([left], [right]) => left < right ? -1 : left > right ? 1 : 0);
      const bucketNames = filterEntries.map(([key]) => key);
      const otherBucket = options.other_bucket === true;
      const otherBucketKey = String(options.other_bucket_key ?? "_other_");
      if (otherBucket) bucketNames.push(otherBucketKey);
      const keyedBucket = options.keyed !== false;
      const bucketsByShard = partials.map((partial) => partial.buckets);
      const renderedBuckets = bucketNames.map((bucketName, bucketIndex) => {
        const rows = bucketsByShard.flatMap((partialBuckets) => {
          let rawBucket: unknown;
          if (Array.isArray(partialBuckets)) {
            rawBucket = keyedInput
              ? partialBuckets.find((candidate) => asObject(candidate)?.key === bucketName) ?? partialBuckets[bucketIndex]
              : partialBuckets[bucketIndex];
          } else if (asObject(partialBuckets)) {
            const keyed = partialBuckets as Record<string, unknown>;
            rawBucket = keyed[bucketName] ?? Object.values(keyed).find((candidate) => asObject(candidate)?.key === bucketName);
          }
          const row = asObject(rawBucket);
          return row ? [row] : [];
        });
        const docCount = rows.reduce((sum, row) => sum + finiteNumber(row.doc_count), 0);
        const bucket = {
          ...(keyedInput && !keyedBucket ? { key: bucketName } : {}),
          doc_count: docCount,
          ...(children ? reduceAggregations(children, rows, context, docCount, true) : {}),
        };
        return [bucketName, bucket] as const;
      });
      const metadata = asObject(asObject(rawDefinition)?.meta);
      results[name] = {
        buckets: keyedInput && keyedBucket
          ? Object.fromEntries(renderedBuckets)
          : renderedBuckets.map(([, bucket]) => bucket),
        ...(metadata === undefined ? {} : { meta: metadata }),
      };
      continue;
    }
    if (type === "filter" || type === "global" || type === "missing"
      || type === "nested" || type === "reverse_nested" || type === "children") {
      const docCount = partials.reduce((sum, partial) => sum + finiteNumber(partial.doc_count), 0);
      const metadata = asObject(asObject(rawDefinition)?.meta);
      results[name] = {
        doc_count: docCount,
        ...(children ? reduceAggregations(children, partials, context, docCount) : {}),
        ...(metadata === undefined ? {} : { meta: metadata }),
      };
      continue;
    }
    if (type === "histogram" || type === "date_histogram") {
      const rows = mergeAggregationBucketRows(partials.map(aggregationBucketRows), children, (bucket) => String(bucket.key), context);
      if (type === "histogram") {
        const interval = options.interval;
        if (typeof interval !== "number" || !Number.isFinite(interval) || interval <= 0) {
          throw badRequest(`[histogram] aggregation [${name}] [interval] must be a positive finite number`);
        }
        const offset = options.offset ?? 0;
        if (typeof offset !== "number" || !Number.isFinite(offset)) throw badRequest(`[histogram] aggregation [${name}] [offset] must be a finite number`);
        const keyed = options.keyed ?? false;
        if (typeof keyed !== "boolean") throw badRequest(`[histogram] aggregation [${name}] [keyed] must be a boolean`);
        const minDocCount = options.min_doc_count ?? 0;
        if (typeof minDocCount !== "number" || !Number.isSafeInteger(minDocCount) || minDocCount < 0) {
          throw badRequest(`[histogram] aggregation [${name}] [min_doc_count] must be a non-negative integer`);
        }
        const extendedBounds = histogramBounds(options.extended_bounds, name);
        const hardBounds = histogramBounds(options.hard_bounds, name);
        if (hardBounds && extendedBounds
          && (hardBounds.min !== undefined && extendedBounds.min !== undefined && hardBounds.min > extendedBounds.min
            || hardBounds.max !== undefined && extendedBounds.max !== undefined && hardBounds.max < extendedBounds.max)) {
          throw badRequest(`[histogram] aggregation [${name}] extended bounds must be inside hard bounds`);
        }
        const byKey = new Map<number, Record<string, unknown>>();
        for (const row of rows) {
          const key = Number(row.key);
          if (Number.isFinite(key)) byKey.set(key, { ...row, key });
        }
        for (const key of byKey.keys()) {
          if (hardBounds?.min !== undefined && key < hardBounds.min || hardBounds?.max !== undefined && key > hardBounds.max) byKey.delete(key);
        }
        if (minDocCount === 0) {
          const observedKeys = [...byKey.keys()];
          const rangeMinimum = minimumNumber([
            ...(observedKeys.length > 0 ? [minimumNumber(observedKeys)] : []),
            ...(extendedBounds?.min === undefined ? [] : [extendedBounds.min]),
          ]);
          const rangeMaximum = maximumNumber([
            ...(observedKeys.length > 0 ? [maximumNumber(observedKeys)] : []),
            ...(extendedBounds?.max === undefined ? [] : [extendedBounds.max]),
          ]);
          if (rangeMinimum !== Number.POSITIVE_INFINITY && rangeMaximum !== Number.NEGATIVE_INFINITY) {
            const firstOrdinal = Math.floor((rangeMinimum - offset) / interval);
            const lastOrdinal = Math.floor((rangeMaximum - offset) / interval);
            if (!Number.isSafeInteger(firstOrdinal) || !Number.isSafeInteger(lastOrdinal)) throw badRequest("histogram bounds exceed the supported range");
            budget.ensureRange(lastOrdinal - firstOrdinal + 1);
            for (let ordinal = firstOrdinal; ordinal <= lastOrdinal; ordinal += 1) {
              const key = ordinal * interval + offset;
              if (Number.isFinite(key)
                && (hardBounds?.min === undefined || key >= hardBounds.min)
                && (hardBounds?.max === undefined || key <= hardBounds.max)
                && !byKey.has(key)) {
                budget.consume();
                byKey.set(key, {
                  key,
                  doc_count: 0,
                  ...(children ? reduceAggregations(children, [], context, 0, true) : {}),
                });
              }
            }
          }
        }
        let histogramRows = [...byKey.values()].filter((row) => finiteNumber(row.doc_count) >= minDocCount);
        if (typeof options.format === "string") {
          histogramRows = histogramRows.map((row) => ({ ...row, key_as_string: formatHistogramKey(Number(row.key), options.format as string) }));
        }
        const order = histogramOrder(options, name, children);
        histogramRows = sortDateHistogramBuckets(histogramRows, order);
        const metadata = asObject(asObject(rawDefinition)?.meta);
        results[name] = {
          buckets: keyed
            ? Object.fromEntries(histogramRows.map((row) => [String(row.key_as_string ?? row.key), row]))
            : histogramRows,
          ...(metadata === undefined ? {} : { meta: metadata }),
        };
        continue;
      }
      if (type === "date_histogram") {
        const fixed = options.fixed_interval;
        const calendarInterval = options.calendar_interval;
        if ((fixed === undefined) === (calendarInterval === undefined)) {
          throw badRequest(`[date_histogram] aggregation [${name}] must specify exactly one of [fixed_interval] or [calendar_interval]`);
        }
        const interval = String(fixed ?? calendarInterval);
        const calendar = options.fixed_interval === undefined;
        dateHistogramInterval(interval, calendar);
        const timeZone = options.time_zone === undefined ? "UTC" : options.time_zone;
        if (typeof timeZone !== "string" || timeZone.length === 0) throw badRequest(`[date_histogram] aggregation [${name}] [time_zone] must be a non-empty string`);
        dateHistogramTimeZoneOffset(0, timeZone);
        if (options.keyed !== undefined && typeof options.keyed !== "boolean") {
          throw badRequest(`[date_histogram] aggregation [${name}] [keyed] must be a boolean`);
        }
        const offset = parseDateHistogramOffset(options.offset);
        const minDocCount = options.min_doc_count ?? 0;
        if (typeof minDocCount !== "number" || !Number.isSafeInteger(minDocCount) || minDocCount < 0) {
          throw badRequest(`[date_histogram] aggregation [${name}] [min_doc_count] must be a non-negative integer`);
        }
        const dateFormat = shardMetricFormat(partials, options).format;
        const keyOptions = dateFormat === undefined ? options : { ...options, format: dateFormat };
        const extendedBounds = parseDateHistogramBounds(options.extended_bounds, "extended_bounds", timeZone, dateFormat);
        const hardBounds = parseDateHistogramBounds(options.hard_bounds, "hard_bounds", timeZone, dateFormat);
        const byKey = new Map(rows.map((row) => [Number(row.key), row]));
        for (const bucket of byKey.values()) bucket.key_as_string = dateHistogramBucketKeyAsString(Number(bucket.key), keyOptions, timeZone);
        if (minDocCount === 0) {
          const extendedMin = extendedBounds?.min === undefined ? undefined : dateBucket(extendedBounds.min, interval, calendar, timeZone) + offset;
          const extendedMax = extendedBounds?.max === undefined ? undefined : dateBucket(extendedBounds.max, interval, calendar, timeZone) + offset;
          const dataMin = byKey.size > 0 ? minimumNumber(byKey.keys()) : undefined;
          const dataMax = byKey.size > 0 ? maximumNumber(byKey.keys()) : undefined;
          const rangeMin = minimumNumber([dataMin, extendedMin].filter((value): value is number => value !== undefined));
          const rangeMax = maximumNumber([dataMax, extendedMax].filter((value): value is number => value !== undefined));
          const minKey = rangeMin;
          const maxKey = rangeMax;
          let bucketSteps = 0;
          for (let key = minKey; key <= maxKey;) {
            budget.ensureRange(++bucketSteps);
            if (!byKey.has(key)) {
              budget.consume();
              byKey.set(key, {
                key,
                key_as_string: dateHistogramBucketKeyAsString(key, keyOptions, timeZone),
                doc_count: 0,
                ...(children ? reduceAggregations(children, [], context, 0, true) : {}),
              });
            }
            const nextKey = nextDateBucket(key, interval, calendar, timeZone, offset);
            if (nextKey <= key) break;
            key = nextKey;
          }
        }
        for (const [key, bucket] of byKey) if (finiteNumber(bucket.doc_count) < minDocCount) byKey.delete(key);
        const ordered = sortDateHistogramBuckets([...byKey.values()], dateHistogramOrder(options, name));
        rows.length = 0;
        for (const row of ordered) rows.push(row);
        results[name] = {
          buckets: options.keyed === true
            ? Object.fromEntries(rows.map((bucket) => [String(bucket.key_as_string), bucket]))
            : rows,
        };
        continue;
      }
      results[name] = { buckets: rows };
      continue;
    }
    if (type === "composite") {
      const sourceDefinitions = (Array.isArray(options.sources) ? options.sources : []).flatMap((rawSource) => {
        const source = asObject(rawSource);
        const [sourceName, rawSourceDefinition] = Object.entries(source ?? {})[0] ?? [];
        const sourceDefinition = asObject(rawSourceDefinition);
        const [sourceType, rawSourceOptions] = Object.entries(sourceDefinition ?? {})[0] ?? [];
        const sourceOptions = asObject(rawSourceOptions);
        return sourceName && sourceType && sourceOptions ? [{ name: sourceName, type: sourceType, options: sourceOptions }] : [];
      });
      const normalizeCompositeKey = (rawKey: unknown): Record<string, unknown> => {
        const key = asObject(rawKey) ?? {};
        return Object.fromEntries(sourceDefinitions.map((source) => {
          const value = key[source.name];
          if (value === null || source.type !== "date_histogram") return [source.name, value];
          const timeZone = typeof source.options.time_zone === "string" ? source.options.time_zone : "UTC";
          const format = typeof source.options.format === "string" ? source.options.format : undefined;
          return [source.name, parseDateHistogramBound(value, source.name, timeZone, format)];
        }));
      };
      const compareKeys = (left: Record<string, unknown>, right: Record<string, unknown>): number => {
        for (const source of sourceDefinitions) {
          const leftValue = left[source.name];
          const rightValue = right[source.name];
          if (leftValue === null || leftValue === undefined || rightValue === null || rightValue === undefined) {
            if (leftValue === rightValue) continue;
            const order = String(source.options.order ?? "asc").toLowerCase();
            const missingOrder = String(source.options.missing_order ?? "default").toLowerCase();
            const missingFirst = missingOrder === "first" || missingOrder === "default" && order === "asc";
            return leftValue === null || leftValue === undefined ? (missingFirst ? -1 : 1) : (missingFirst ? 1 : -1);
          }
          const comparison = source.type === "geotile_grid"
            ? (() => {
              const leftGrid = compositeGeoTileId(leftValue, name, source.name);
              const rightGrid = compositeGeoTileId(rightValue, name, source.name);
              return leftGrid < rightGrid ? -1 : leftGrid > rightGrid ? 1 : 0;
            })()
            : compareValues(leftValue, rightValue);
          if (comparison !== 0) return String(source.options.order ?? "asc").toLowerCase() === "desc" ? -comparison : comparison;
        }
        return 0;
      };
      const normalizedPartials = partials.map((partial) => ({
        ...partial,
        buckets: aggregationBucketRows(partial).map((bucket) => ({ ...bucket, key: normalizeCompositeKey(bucket.key) })),
      }));
      const rows = mergeAggregationBucketRows(normalizedPartials.map(aggregationBucketRows), children, (bucket) => aggregationValueKey(bucket.key), context);
      const rawAfter = asObject(options.after);
      const after = rawAfter === undefined ? undefined : normalizeCompositeKey(rawAfter);
      const remaining = rows.filter((bucket) => !after || compareKeys(asObject(bucket.key) ?? {}, after) > 0)
        .sort((left, right) => compareKeys(asObject(left.key) ?? {}, asObject(right.key) ?? {}));
      const rawSize = Number(options.size ?? 10);
      if (!Number.isSafeInteger(rawSize) || rawSize < 1) throw badRequest("composite aggregation [size] must be a positive integer");
      const selected = remaining.slice(0, rawSize);
      const formatCompositeKey = (key: unknown): Record<string, unknown> => {
        const rawKey = asObject(key) ?? {};
        return Object.fromEntries(sourceDefinitions.map((source) => {
          const value = rawKey[source.name];
          if (value === null || source.type !== "date_histogram" || typeof source.options.format !== "string") {
            return [source.name, value];
          }
          const timeZone = typeof source.options.time_zone === "string" ? source.options.time_zone : "UTC";
          return [source.name, dateHistogramBucketKeyAsString(Number(value), source.options, timeZone)];
        }));
      };
      const metadata = asObject(asObject(rawDefinition)?.meta);
      results[name] = {
        buckets: selected.map((bucket) => ({ ...bucket, key: formatCompositeKey(bucket.key) })),
        ...(selected.length > 0 ? { after_key: formatCompositeKey(selected.at(-1)!.key) } : {}),
        ...(metadata === undefined ? {} : { meta: metadata }),
      };
      continue;
    }
    if (type === "top_hits") {
      const hitResults = partials.map((partial) => asObject(partial.hits) ?? {});
      const total = hitResults.reduce((sum, hits) => sum + finiteNumber(asObject(hits.total)?.value), 0);
      const scores = hitResults.flatMap((hits) => typeof hits.max_score === "number" ? [hits.max_score] : []);
      const allHits = hitResults.flatMap((hits) => Array.isArray(hits.hits) ? hits.hits as Array<Record<string, unknown>> : []);
      const sorting = normalizeSort(options.sort);
      allHits.sort((left, right) => sorting.length > 0
        ? compareSortValues((left.sort ?? []) as unknown[], (right.sort ?? []) as unknown[], sorting)
        : finiteNumber(right._score) - finiteNumber(left._score));
      // Shards keep the hits before [from], because only the merged order shows which hits come first.
      const from = partials.some((partial) => asObject(partial[internalShardAggregationStateKey])?.unskipped === true) ? topHitsWindow(options, name).from : 0;
      results[name] = {
        hits: {
          total: { value: total, relation: "eq" },
          max_score: scores.length > 0 ? maximumNumber(scores) : null,
          hits: allHits.slice(from, from + topHitsWindow(options, name).size),
        },
      };
    }
  }
  const finalResults = applyPipelineAggregations(
    applyParentBucketPipelines(results, definitions),
    definitions,
    context,
    currentBucketDocCount,
    currentParentIsMultiBucket,
  );
  attachAggregationMetadata(finalResults, definitions);
  return finalResults;
}

export function finalizeHistogramAggregations(
  definitions: Record<string, unknown> | undefined,
  aggregations: Record<string, unknown>,
  maxBuckets?: number,
): Record<string, unknown> {
  if (definitions) validateAggregationDepth(definitions);
  const budget = new AggregationBucketBudget(maxBuckets);
  const finalizeChildren = (
    childDefinitions: Record<string, unknown> | undefined,
    values: Record<string, unknown>,
  ): Record<string, unknown> => {
    if (!childDefinitions) return values;
    const result = { ...values };
    for (const [name, rawDefinition] of Object.entries(childDefinitions)) {
      const definition = asObject(rawDefinition);
      const aggregation = asObject(result[name]);
      if (!definition || !aggregation) continue;
      const entry = Object.entries(definition).find(([key]) => !["aggs", "aggregations", "meta"].includes(key));
      if (!entry) continue;
      const [type, rawOptions] = entry;
      const options = asObject(rawOptions) ?? {};
      if (multiBucketAggregationTypes.has(type)) {
        const buckets = aggregation.buckets;
        budget.consume(Array.isArray(buckets) ? buckets.length : Object.keys(asObject(buckets) ?? {}).length);
      }
      const children = asObject(definition.aggs ?? definition.aggregations);
      const metadata = asObject(definition.meta);
      if (type === "composite") {
        const reduced = reduceAggregations({ [name]: rawDefinition }, [{ [name]: aggregation }], {}, undefined, false, maxBuckets);
        const composite = asObject(reduced[name]);
        result[name] = composite ? finalizeChildren(children, composite) : aggregation;
        continue;
      }
      if (type === "histogram") {
        const interval = options.interval;
        if (typeof interval !== "number" || !Number.isFinite(interval) || interval <= 0) {
          throw badRequest(`[histogram] aggregation [${name}] [interval] must be a positive finite number`);
        }
        const offset = options.offset ?? 0;
        if (typeof offset !== "number" || !Number.isFinite(offset)) throw badRequest(`[histogram] aggregation [${name}] [offset] must be a finite number`);
        const keyed = options.keyed ?? false;
        if (typeof keyed !== "boolean") throw badRequest(`[histogram] aggregation [${name}] [keyed] must be a boolean`);
        const minDocCount = options.min_doc_count ?? 0;
        if (typeof minDocCount !== "number" || !Number.isSafeInteger(minDocCount) || minDocCount < 0) {
          throw badRequest(`[histogram] aggregation [${name}] [min_doc_count] must be a non-negative integer`);
        }
        const extendedBounds = histogramBounds(options.extended_bounds, name);
        const hardBounds = histogramBounds(options.hard_bounds, name);
        if (hardBounds && extendedBounds
          && (hardBounds.min !== undefined && extendedBounds.min !== undefined && hardBounds.min > extendedBounds.min
            || hardBounds.max !== undefined && extendedBounds.max !== undefined && hardBounds.max < extendedBounds.max)) {
          throw badRequest(`[histogram] aggregation [${name}] extended bounds must be inside hard bounds`);
        }
        const byKey = new Map<number, Record<string, unknown>>();
        for (const bucket of aggregationBucketRows(aggregation)) {
          const key = Number(bucket.key);
          if (!Number.isFinite(key)
            || hardBounds?.min !== undefined && key < hardBounds.min
            || hardBounds?.max !== undefined && key > hardBounds.max) continue;
          byKey.set(key, { ...bucket, key });
        }
        if (minDocCount === 0) {
          const observedKeys = [...byKey.keys()];
          const rangeMinimum = minimumNumber([
            ...(observedKeys.length > 0 ? [minimumNumber(observedKeys)] : []),
            ...(extendedBounds?.min === undefined ? [] : [extendedBounds.min]),
          ]);
          const rangeMaximum = maximumNumber([
            ...(observedKeys.length > 0 ? [maximumNumber(observedKeys)] : []),
            ...(extendedBounds?.max === undefined ? [] : [extendedBounds.max]),
          ]);
          if (rangeMinimum !== Number.POSITIVE_INFINITY && rangeMaximum !== Number.NEGATIVE_INFINITY) {
            const firstOrdinal = Math.floor((rangeMinimum - offset) / interval);
            const lastOrdinal = Math.floor((rangeMaximum - offset) / interval);
            if (!Number.isSafeInteger(firstOrdinal) || !Number.isSafeInteger(lastOrdinal)) throw badRequest("histogram bounds exceed the supported range");
            budget.ensureRange(lastOrdinal - firstOrdinal + 1);
            const emptyChildren = children ? reduceAggregations(children, [], {}, 0, true, maxBuckets) : {};
            for (let ordinal = firstOrdinal; ordinal <= lastOrdinal; ordinal += 1) {
              const key = ordinal * interval + offset;
              if (Number.isFinite(key)
                && (hardBounds?.min === undefined || key >= hardBounds.min)
                && (hardBounds?.max === undefined || key <= hardBounds.max)
                && !byKey.has(key)) {
                budget.consume();
                byKey.set(key, { key, doc_count: 0, ...emptyChildren });
              }
            }
          }
        }
        let rows = [...byKey.values()].filter((bucket) => finiteNumber(bucket.doc_count) >= minDocCount);
        if (typeof options.format === "string") {
          rows = rows.map((bucket) => ({ ...bucket, key_as_string: formatHistogramKey(Number(bucket.key), options.format as string) }));
        }
        rows = sortDateHistogramBuckets(rows, histogramOrder(options, name, children));
        rows = rows.map((bucket) => ({ ...bucket, ...finalizeChildren(children, bucket) }));
        const resultMetadata = metadata ?? asObject(aggregation.meta);
        result[name] = {
          ...aggregation,
          buckets: keyed
            ? Object.fromEntries(rows.map((bucket) => [String(bucket.key_as_string ?? bucket.key), bucket]))
            : rows,
          ...(resultMetadata === undefined ? {} : { meta: resultMetadata }),
        };
        continue;
      }
      const rawBuckets = aggregation.buckets;
      if (Array.isArray(rawBuckets) && children) {
        const buckets = rawBuckets.map((bucket) => {
          const row = asObject(bucket);
          return row ? { ...row, ...finalizeChildren(children, row) } : bucket;
        });
        result[name] = { ...aggregation, buckets, ...(metadata === undefined ? {} : { meta: metadata }) };
      } else if (asObject(rawBuckets) && children) {
        const buckets = Object.fromEntries(Object.entries(asObject(rawBuckets)!).map(([key, rawBucket]) => {
          const row = asObject(rawBucket);
          return [key, row ? { ...row, ...finalizeChildren(children, row) } : rawBucket];
        }));
        result[name] = { ...aggregation, buckets, ...(metadata === undefined ? {} : { meta: metadata }) };
      } else if (children) {
        result[name] = { ...aggregation, ...finalizeChildren(children, aggregation), ...(metadata === undefined ? {} : { meta: metadata }) };
      } else if (metadata !== undefined) {
        result[name] = { ...aggregation, meta: metadata };
      }
    }
    return result;
  };

  return finalizeChildren(definitions, aggregations);
}

/** Sorting and collapse must agree on the value of a key, including a long indexed as a decimal string. */
function sortFieldValues(document: StoredDocument, mappings: Record<string, unknown> | undefined, field: string, value: unknown): unknown[] {
  const values = flatten(value);
  const mapping = fieldMapping(mappings, field);
  if (mapping?.type !== "long" && mapping?.type !== "unsigned_long") return values;
  const exact = exactDocumentValues(document, values, mapping, sourceFieldPath(mappings, field));
  return exact.map((entry) => typeof entry === "string" ? matchIntegerValue(entry) ?? entry : entry);
}

function sortValue(
  sorting: SearchSortField,
  candidate: Candidate,
  shardDocOrder?: ReadonlyMap<string, number>,
  mappings?: Record<string, unknown>,
  settings: Record<string, unknown> = {},
  scope: { context?: SynonymAnalysisContext; nestedPath?: string | undefined } = {},
): unknown {
  const { field } = sorting;
  if (field === "_score") return candidate.score;
  if (field === "_id") return candidate.document.id;
  if (field === "_index") return candidate.index;
  if (field === "_doc") return candidate.document.seqNo;
  if (field === "_shard_doc") return shardDocOrder?.get(candidate.document.id) ?? -1;
  const document = candidate.runtimeSource === undefined ? candidate.document : { ...candidate.document, source: candidate.runtimeSource };
  if (sorting.script) {
    const { source, type } = sorting.script;
    if (type !== "number" && type !== "string" && type !== "version") throw badRequest(`[_script] sort requires a [type] of [number], [string] or [version], but was [${type}]`);
    const value = runQueryScript(source, "aggs", document, {
      ...scope.context, ...(mappings ? { mappings } : {}), settings,
    }, candidate.score);
    return type === "number" ? Number(value) : String(value);
  }
  // The values of a nested object belong to a document of its own, which only the [nested] option looks into.
  const sources = sorting.nested ? nestedSortSources(sorting.nested, document, mappings, settings, scope.context) : [document.source];
  if (sorting.geoDistance) return geoDistanceSortValue(sorting, sources, mappings);
  const mapping = fieldMapping(mappings, field);
  const nanos = sorting.dateNanos || mapping?.type === "date_nanos";
  if (sorting.nested || mappings && scope.nestedPath === undefined && isNestedField(mappings, field)) {
    const values = sorting.nested ? sources.flatMap((source) => flatten(mappedSourceFieldValue(source, mappings, field, settings))) : [];
    return selectSortValue(sorting, values, nanos);
  }
  if (mapping?.type === "semantic") throw badRequest(`semantic field [${field}] does not support sorting`);
  const useDecodedDocValues = candidate.runtimeSource === undefined
    && candidate.document.docValues !== undefined
    && mapping?.type === "keyword"
    && mapping.doc_values !== false
    && !Object.hasOwn(asObject(mappings?.runtime) ?? {}, field);
  const docValuePath = docValueFieldPath(mappings, field);
  const value = mapping?.type === "token_count" && mapping.doc_values === false
    ? []
    : useDecodedDocValues
    ? Object.hasOwn(candidate.document.docValues!, docValuePath) ? candidate.document.docValues![docValuePath] : []
    : mappedSourceFieldValue(candidate.runtimeSource ?? candidate.document.source, mappings, field, settings);
  return selectSortValue(sorting, sortFieldValues(document, mappings, field, value), nanos);
}

/** Prepares `sortValue` for the documents of one shard. A field with a single value is read without looking its mapping up again. */
function sortValueReader(
  sorting: SearchSortField,
  shardDocOrder: ReadonlyMap<string, number> | undefined,
  mappings: Record<string, unknown> | undefined,
  settings: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
): (candidate: Candidate) => unknown {
  const scope = { context };
  const read = (candidate: Candidate): unknown => sortValue(sorting, candidate, shardDocOrder, mappings, settings, scope);
  const { field } = sorting;
  if (field === "_score") return (candidate) => candidate.score;
  const mapping = fieldMapping(mappings, field);
  if (!mappings || !mapping || sorting.script || sorting.geoDistance || sorting.nested || sortableMetadataFields.has(field)
    || sorting.mode !== undefined && sorting.mode !== "min" && sorting.mode !== "max"
    || mapping.fields !== undefined || ["semantic", "token_count", "constant_keyword"].includes(String(mapping.type))
    || sourceFieldPath(mappings, field) !== field || mappingIsRuntimeField(mappings, field) || isNestedField(mappings, field)) return read;
  const long = mapping.type === "long" || mapping.type === "unsigned_long";
  return (candidate) => {
    if (candidate.document.docValues !== undefined) return read(candidate);
    const value = fieldValue(candidate.runtimeSource ?? candidate.document.source, field);
    if (typeof value !== "string" && typeof value !== "number") return read(candidate);
    if (long && !Number.isSafeInteger(value)) return read(candidate);
    if (sorting.dateNanos) return dateNanosSortKey(value);
    return mapping.type === "date" ? dateSourceValue(value, mapping.format) : value;
  };
}

// Use a stable full sort when the requested window covers at least a quarter of the hits.
const fullSortLimit = (size: number): number => size * 4;

/** Keep the best hits as they arrive. Count and score every match, including hits before the cursor. */
function createSearchWindow(
  size: number,
  compare: (left: Candidate, right: Candidate) => number,
  afterCursor: (candidate: Candidate) => boolean,
) {
  type Entry = Candidate & { position: number };
  const heap: Entry[] = [];
  let buffered: Entry[] | undefined = [];
  const stableCompare = (left: Entry, right: Entry): number => compare(left, right) || left.position - right.position;
  let spare: Entry | undefined;
  let total = 0;
  let bestScore = -Infinity;
  return {
    get total() { return total; },
    get maxScore() { return total ? bestScore : null; },
    sorted: () => buffered ? buffered.sort(compare).slice(0, size) : heap.sort(stableCompare),
    add(
      index: SearchIndexState,
      readers: Array<(candidate: Candidate) => unknown> | undefined,
      original: StoredDocument,
      document: StoredDocument,
      score: number,
      result?: MatchResult,
    ) {
      total++;
      if (score > bestScore) bestScore = score;
      if (!readers) return;

      // Reuse a rejected or evicted entry and its sort keys.
      const entry = spare ?? {
        index: index.metadata.name, shardId: index.shardId, document: original, score, sortValues: [], position: total,
      };
      entry.index = index.metadata.name;
      entry.shardId = index.shardId;
      entry.document = original;
      entry.runtimeSource = document.source === original.source ? undefined : document.source;
      entry.score = score;
      entry.position = total;
      entry.inner_hits = result?.inner_hits;
      entry.fields = result?.fields;
      for (let i = 0; i < readers.length; i++) entry.sortValues[i] = readers[i]!(entry);
      if (size === 0 || !afterCursor(entry)) {
        spare = entry;
        return;
      }
      // Match firstCandidates' choice of algorithm based on hits after the cursor.
      // A selective query can have very few hits even on a large index.
      if (buffered) {
        if (buffered.length < fullSortLimit(size)) {
          buffered.push(entry);
          spare = undefined;
          return;
        }
        for (const hit of buffered) retainTopCandidates(heap, hit, size, stableCompare);
        buffered = undefined;
      }
      spare = retainTopCandidates(heap, entry, size, stableCompare);
    },
  };
}

/** The first `count` candidates in order. Finds them without sorting the others. */
function firstCandidates(candidates: Candidate[], count: number, compare: (left: Candidate, right: Candidate) => number): Candidate[] {
  if (fullSortLimit(count) >= candidates.length) return [...candidates].sort(compare).slice(0, count);
  // Equal candidates keep their order, as they do in a stable sort.
  const comparePositions = (left: number, right: number): number => compare(candidates[left]!, candidates[right]!) || left - right;
  const first: number[] = [];
  for (let position = 0; position < candidates.length; position += 1) retainTopCandidates(first, position, count, comparePositions);
  return first.sort(comparePositions).map((position) => candidates[position]!);
}

const sortableMetadataFields = new Set(["_score", "_doc", "_shard_doc", "_id", "_index", "_script", "_geo_distance", "_ignored", "_seq_no"]);

function requireSortableFields(sorting: SearchSortField[], mappings: Array<[string, Record<string, unknown>]>): void {
  for (const entry of sorting) {
    const { field, unmappedType } = entry;
    if (sortableMetadataFields.has(field) || mappings.length === 0) continue;
    const mapped = mappings.flatMap(([index, definition]) => {
      const mapping = fieldMapping(definition, field);
      return mapping ? [{ index, mapping, runtime: mappingIsRuntimeField(definition, field) }] : [];
    });
    if (mapped.length === 0 && unmappedType === undefined) {
      throw new ApiError(400, "query_shard_exception", `No mapping found for [${field}] in order to sort on`);
    }
    if (mapped.some(({ mapping }) => mapping.type === "ip")) entry.ip = true;
    if (mapped.some(({ mapping }) => mapping.type === "date_nanos")) entry.dateNanos = true;
    if (mapped.some(({ mapping }) => mapping.type === "long" || mapping.type === "unsigned_long")) entry.long = true;
    for (const { index, mapping, runtime } of mapped) {
      const error = runtime ? undefined : fielddataError(field, mapping, index);
      if (error) throw error;
    }
  }
}

function nestedSortSources(
  nested: Record<string, unknown>,
  document: StoredDocument,
  mappings: Record<string, unknown> | undefined,
  settings: Record<string, unknown>,
  context: SynonymAnalysisContext | undefined,
): DocumentSource[] {
  const inner = asObject(nested.nested);
  const definition = inner && nested.filter === undefined ? inner : nested;
  const path = String(definition.path ?? "");
  if (mappings && fieldMapping(mappings, path)?.type !== "nested") {
    throw new ApiError(400, "query_shard_exception", `[nested] failed to find nested object under path [${path}]`);
  }
  const sources = nestedCandidates(document, path, mappings).map(({ querySource }) => querySource);
  if (definition.filter === undefined) return sources;
  const documents = sources.map((source): StoredDocument => ({ ...document, source }));
  return documents.filter((candidate) => matchClause(definition.filter, candidate, documents, undefined, mappings, {
    ...context, ...(mappings ? { mappings } : {}), settings, nestedQueryPath: path,
  }).matched).map(({ source }) => source);
}

function geoDistanceSortValue(
  sorting: SearchSortField,
  sources: DocumentSource[],
  mappings: Record<string, unknown> | undefined,
): number {
  const { field, points, metersPerUnit, distanceType, ignoreUnmapped } = sorting.geoDistance!;
  const mapping = fieldMapping(mappings, field);
  if (mappings && mapping?.type !== "geo_point") {
    if (ignoreUnmapped) return Number.POSITIVE_INFINITY;
    throw badRequest(`failed to find mapper for [${field}] for geo distance based sort`);
  }
  const distances = sources.flatMap((source) => {
    const value = fieldValue(source, sourceFieldPath(mappings, field)) ?? mapping?.null_value;
    if (value === undefined || value === null) return [];
    return parseGeoPoints(value, { coerce: true, ignoreMalformed: true, ignoreZ: true })
      .flatMap((point) => points.map((target) => geoDistanceMeters(target, point, distanceType) / metersPerUnit));
  });
  return distances.length === 0 ? Number.POSITIVE_INFINITY : selectSortValue(sorting, distances) as number;
}

/** Picks the value of a field with several values that decides the position of the document. */
function selectSortValue(sorting: SearchSortField, candidates: unknown[], nanos = false): unknown {
  const values = candidates.filter((entry) => entry !== null && entry !== undefined)
    .map((entry) => typeof entry === "boolean" ? Number(entry) : entry);
  if (values.length === 0) {
    return sorting.missing === undefined || sorting.missing === "_first" || sorting.missing === "_last"
      ? null : nanos ? dateNanosSortKey(sorting.missing) : sorting.missing;
  }
  const mode = sorting.mode ?? (sorting.order === "asc" ? "min" : "max");
  if (["sum", "avg", "median"].includes(mode)) {
    const numbers = values.map(Number).filter(Number.isFinite).sort((a, b) => a - b);
    if (numbers.length === 0) return null;
    if (mode === "median") {
      const middle = Math.floor(numbers.length / 2);
      return numbers.length % 2 ? numbers[middle] : (numbers[middle - 1]! + numbers[middle]!) / 2;
    }
    const sum = numbers.reduce((total, number) => total + number, 0);
    return mode === "avg" ? sum / numbers.length : sum;
  }
  const keys = nanos ? values.map(dateNanosSortKey) : values;
  return keys.reduce((best, entry) => (mode === "max" ? compareSortKeys(entry, best) > 0 : compareSortKeys(entry, best) < 0) ? entry : best);
}

function compareSortValues(left: unknown[], right: unknown[], sorting: SearchSortField[]): number {
  for (let position = 0; position < sorting.length; position += 1) {
    if (sorting[position]!.geoDistance) {
      const [first, second] = [Number(left[position]), Number(right[position])];
      if (first === second) continue;
      return (first < second ? -1 : 1) * (sorting[position]!.order === "asc" ? 1 : -1);
    }
    const leftMissing = left[position] === undefined || left[position] === null;
    const rightMissing = right[position] === undefined || right[position] === null;
    if (leftMissing !== rightMissing) {
      return (leftMissing ? -1 : 1) * (sorting[position]?.missing === "_first" ? 1 : -1);
    }
    if (leftMissing) continue;
    const direction = sorting[position]?.order === "asc" ? 1 : -1;
    const difference = (sorting[position]?.ip ? compareIpValues : sorting[position]?.long ? compareLongValues : compareSortKeys)(left[position], right[position]);
    if (difference !== 0) return difference * direction;
  }
  return 0;
}

/** The coordinator receives the displayed sort values from each shard, including the original timestamp text. */
export function shardSortKeys(sort: unknown, mappings: Record<string, unknown>[]) {
  const nanos = normalizeSort(sort).map(({ field }) => mappings.some((mapping) => fieldMapping(mapping, field)?.type === "date_nanos"));
  if (!nanos.some(Boolean)) return (values: unknown[]) => values;
  return (values: unknown[]) => values.map((value, position) => nanos[position] ? dateNanosSortKey(value) : value);
}

export function compareSearchSortValues(left: unknown[], right: unknown[], sort: unknown): number {
  const sorting = normalizeSort(sort).map((entry, position) => ({
    ...entry,
    // The mapping is not known here, so values that are both addresses are taken for the values of an ip field.
    ip: [left[position], right[position]].every((value) => typeof value === "string" && parseIpAddress(value) !== undefined),
    // Likewise, a number is only compared with a string of digits when both belong to a long field.
    long: typeof left[position] !== typeof right[position],
  }));
  if (sorting.length === 0) sorting.push({ field: "_score", order: "desc", ip: false, long: false });
  return compareSortValues(left, right, sorting);
}

function searchIndexSetting(settings: Record<string, unknown>, name: string): unknown {
  if (Object.hasOwn(settings, name)) return settings[name];
  let value: unknown = settings;
  for (const segment of name.split(".")) {
    const object = asObject(value);
    if (!object || !Object.hasOwn(object, segment)) return undefined;
    value = object[segment];
  }
  return value;
}

export function termsQueryMaximum(context: SynonymAnalysisContext): number {
  const configured = searchIndexSetting(context.settings ?? {}, "index.max_terms_count");
  const maximum = configured === undefined ? 65_536 : Number(configured);
  if (!Number.isSafeInteger(maximum) || maximum < 1) {
    throw badRequest("index setting [index.max_terms_count] must be a positive integer");
  }
  return maximum;
}

const searchedFieldClauses = new Set([
  "term", "terms", "terms_set", "match", "match_phrase", "match_phrase_prefix", "match_bool_prefix", "prefix", "wildcard", "regexp", "fuzzy", "range",
]);

function requireSearchableField(field: string, mappings: Record<string, unknown> | undefined): void {
  const mapping = fieldMapping(mappings, field);
  if (mapping?.index !== false && mapping?.index !== "false") return;
  const text = mapping.type === "text" || mapping.type === "match_only_text";
  if (!text && mapping.doc_values !== false) return;
  throw new ApiError(400, "query_shard_exception", `failed to create query: Cannot search on field [${field}] since it is not indexed${text ? "." : " nor has doc values."}`);
}

export function validateTermsLookups(query: unknown, context: SynonymAnalysisContext): void {
  const visit = (candidate: unknown): void => {
    if (Array.isArray(candidate)) {
      candidate.forEach(visit);
      return;
    }
    const object = asObject(candidate);
    if (!object) return;
    for (const [name, body] of Object.entries(object)) {
      const options = searchedFieldClauses.has(name) ? asObject(body) : undefined;
      if (options) for (const field of Object.keys(options)) requireSearchableField(field, context.mappings);
    }
    const fields = asObject(object.terms);
    if (fields) {
      const entries = Object.entries(fields).filter(([field]) => field !== "boost");
      if (entries.length === 1) {
        const maximum = termsQueryMaximum(context);
        const [, expected] = entries[0]!;
        const lookup = termsLookupReference(expected);
        if (lookup && !context.resolveTermsLookup) {
          throw badRequest("terms lookup is unavailable in this query context");
        }
        const options = asObject(expected);
        const wanted = lookup
          ? context.resolveTermsLookup!(lookup)
          : options && "value" in options ? options.value : expected;
        const count = Array.isArray(wanted) ? flatten(wanted).length : 1;
        if (count > maximum) {
          throw badRequest(`terms query contains [${count}] terms, exceeding [index.max_terms_count] [${maximum}]`);
        }
      }
    }
    Object.values(object).forEach(visit);
  };
  visit(query);
}

const expensiveQueryFieldClauses = new Set([
  "bitmap_terms", "term", "terms", "terms_set", "match", "match_phrase", "match_phrase_prefix", "match_bool_prefix",
  "multi_match", "combined_fields", "exists", "range", "prefix", "wildcard", "regexp", "fuzzy",
  "geo_distance", "geo_bounding_box", "geo_polygon", "geo_shape", "distance_feature", "rank_feature",
  "rank_features", "more_like_this", "knn", "dense_vector", "intervals",
]);

const docValuesScanFieldTypes = new Set([
  "byte", "short", "integer", "long", "unsigned_long", "half_float", "float", "double", "scaled_float", "token_count",
  "date", "date_nanos", "boolean", "ip", "geo_point", "keyword",
]);

function expensiveQueryDisabled(context: SynonymAnalysisContext): never {
  throw badRequest("queries cannot be executed when [search.allow_expensive_queries] is set to [false]");
}

function mappingIsRuntimeField(mappings: Record<string, unknown> | undefined, field: string): boolean {
  return Object.hasOwn(asObject(mappings?.runtime) ?? {}, field);
}

function queryFieldMappings(field: string, mappings: Record<string, unknown> | undefined): Array<{ field: string; mapping?: Record<string, unknown> }> {
  const names = /[*?]/.test(field)
    ? mappedFieldNames(mappings).filter((candidate) => globMatches(field, candidate))
    : [field];
  return names.map((name) => ({ field: name, ...(fieldMapping(mappings, name) ? { mapping: fieldMapping(mappings, name)! } : {}) }));
}

function queryFields(name: string, body: unknown, context: SynonymAnalysisContext): string[] {
  const options = asObject(body) ?? {};
  if (name === "exists") return typeof options.field === "string" ? [options.field] : [];
  if (["knn", "dense_vector", "distance_feature", "rank_feature"].includes(name)) {
    return typeof options.field === "string" ? [options.field] : [];
  }
  if (name === "multi_match" || name === "combined_fields") {
    const explicit = queryFieldEntries(body).map(({ field }) => field);
    if (explicit.length > 0) return explicit;
    const configured = options.default_field ?? searchIndexSetting(context.settings ?? {}, "index.query.default_field") ?? "*";
    return (Array.isArray(configured) ? configured : [configured]).map(String);
  }
  if (name === "more_like_this") {
    if (Array.isArray(options.fields)) return options.fields.map(String);
    return ["*"];
  }
  if (!expensiveQueryFieldClauses.has(name)) return [];
  const ignored = new Set([
    "boost", "_name", "field", "query", "value", "values", "fuzziness", "prefix_length", "max_expansions",
    "fuzzy_transpositions", "fuzzy_rewrite", "case_insensitive", "rewrite", "relation", "ignore_unmapped",
    "ignore_z_value", "strategy", "distance", "distance_type", "unit", "validation_method", "coerce",
    "type", "default_field", "fields", "analyzer", "operator", "minimum_should_match", "slop", "zero_terms_query",
  ]);
  return Object.keys(options).filter((field) => !ignored.has(field));
}

function indexPrefixesRange(mapping: Record<string, unknown> | undefined): { min: number; max: number } | undefined {
  if (mapping?.type !== "text") return undefined;
  const prefixes = asObject(mapping.index_prefixes);
  if (!prefixes) return undefined;
  const min = Number(prefixes.min_chars ?? 2);
  const max = Number(prefixes.max_chars ?? 5);
  if (!Number.isInteger(min) || !Number.isInteger(max) || min < 1 || max < min) return undefined;
  return { min, max };
}

function prefixLengthSupported(mapping: Record<string, unknown> | undefined, length: number, includeMinMinusOne: boolean): boolean {
  const range = indexPrefixesRange(mapping);
  return range !== undefined && length >= (includeMinMinusOne ? range.min - 1 : range.min) && length <= range.max;
}

function fieldQueryIsExpensive(name: string, body: unknown, context: SynonymAnalysisContext): boolean {
  const mappings = context.mappings;
  const options = asObject(body) ?? {};
  const fields = queryFields(name, body, context);
  if (fields.some((field) => queryFieldMappings(field, mappings).some(({ field: mappedName, mapping }) =>
    mappingIsRuntimeField(mappings, mappedName)
      || mapping !== undefined && mapping.index === false && mapping.doc_values !== false && docValuesScanFieldTypes.has(String(mapping.type))))) {
    return true;
  }
  if (name === "range") {
    return fields.some((field) => queryFieldMappings(field, mappings).some(({ mapping }) =>
      mapping?.type === "text" || mapping?.type === "keyword"));
  }
  if (name === "fuzzy" || name === "regexp" || name === "wildcard" || name === "prefix") {
    return fields.some((field) => queryFieldMappings(field, mappings).some(({ mapping }) => {
      if (mapping?.type === "wildcard") return false;
      if (name !== "prefix") return true;
      const raw = options[field];
      const fieldOptions = asObject(raw);
      const prefix = String(fieldOptions && "value" in fieldOptions ? fieldOptions.value : raw ?? "");
      return !prefixLengthSupported(mapping, prefix.length, true);
    }));
  }
  if (name === "match" || name === "multi_match" || name === "match_bool_prefix") {
    const fuzzyFields = fields.filter((field) => name === "multi_match"
      ? options.fuzziness !== undefined
      : asObject(options[field])?.fuzziness !== undefined);
    if (fuzzyFields.some((field) => queryFieldMappings(field, mappings).some(({ mapping }) => mapping?.type !== "wildcard"))) {
      return true;
    }
  }
  if (name === "match_bool_prefix" || name === "multi_match" && options.type === "bool_prefix") {
    const explicitFields = fields.length > 0 ? fields : ["*"];
    return explicitFields.some((field) => queryFieldMappings(field, mappings).some(({ field: mappedName, mapping }) => {
      if (mappingIsRuntimeField(mappings, mappedName)) return true;
      if (mapping?.type === "wildcard") return false;
      const rawFieldQuery = name === "match_bool_prefix" ? options[field] : options;
      const fieldOptions = asObject(rawFieldQuery) ?? {};
      const queryText = fieldOptions.query ?? rawFieldQuery ?? "";
      let paths: string[][];
      try {
        paths = queryTokenVariants(queryText, mappedName, fieldOptions, resolvedAnalysisContext(context, mappings));
      } catch {
        paths = [];
      }
      const finalLengths = paths.map((path) => path.at(-1)?.length ?? 0).filter((length) => length > 0);
      return finalLengths.some((length) => !prefixLengthSupported(mapping, length, false));
    }));
  }
  return false;
}

function queryChildren(name: string, body: unknown): unknown[] {
  const options = asObject(body) ?? {};
  if (name === "bool") return [options.must, options.filter, options.should, options.must_not].filter((value) => value !== undefined);
  if (["constant_score", "nested", "script_score"].includes(name)) return [options.filter ?? options.query].filter((value) => value !== undefined);
  if (name === "boosting") return [options.positive, options.negative].filter((value) => value !== undefined);
  if (name === "dis_max") return options.queries === undefined ? [] : [options.queries];
  if (["has_child", "has_parent"].includes(name)) return options.query === undefined ? [] : [options.query];
  if (name === "function_score") {
    return [
      ...(options.query === undefined ? [] : [options.query]),
      ...(Array.isArray(options.functions) ? options.functions.flatMap((entry) => {
        const filter = asObject(entry)?.filter;
        return filter === undefined ? [] : [filter];
      }) : []),
    ];
  }
  if (name === "__query_rules") return options.organic === undefined ? [] : [options.organic];
  if (name === "knn" && options.filter !== undefined) return [options.filter];
  if (["span_multi"].includes(name)) return options.match === undefined ? [] : [options.match];
  if (["span_near", "span_or"].includes(name)) return options.clauses === undefined ? [] : [options.clauses];
  if (["span_not"].includes(name)) return [options.include, options.exclude].filter((value) => value !== undefined);
  if (name === "span_first") return options.match === undefined ? [] : [options.match];
  if (name === "span_field_masking") return options.query === undefined ? [] : [options.query];
  if (["span_containing", "span_within"].includes(name)) return [options.big, options.little].filter((value) => value !== undefined);
  return [];
}

const supportedQueryTypes = new Set([
  "match_all", "match_none", "percolate", "script", "script_score", "function_score", "has_child", "has_parent", "parent_id",
  "intervals", "span_containing", "span_field_masking", "span_first", "span_multi", "span_near", "span_not", "span_or", "span_term", "span_within",
  "sparse_vector", "weighted_tokens", "text_expansion", "__query_rules", "knn", "dense_vector", "geo_distance",
  "distance_feature", "rank_feature", "more_like_this", "geo_bounding_box", "geo_polygon", "geo_shape",
  "bitmap_terms", "term", "terms", "terms_set", "match", "match_phrase", "match_bool_prefix", "match_phrase_prefix",
  "combined_fields", "multi_match", "fuzzy", "regexp", "query_string", "simple_query_string", "range", "exists",
  "prefix", "wildcard", "ids", "dis_max", "boosting", "nested", "bool", "constant_score",
]);

function validateQueryTypes(query: unknown): void {
  const structure = [{ value: query, depth: 0 }];
  while (structure.length > 0) {
    const current = structure.pop()!;
    if (current.depth > 128) throw badRequest("query nesting exceeds [128] levels");
    if (current.value === null || typeof current.value !== "object") continue;
    for (const child of Object.values(current.value)) structure.push({ value: child, depth: current.depth + 1 });
  }
  const pending = [{ query, depth: 0 }];
  while (pending.length > 0) {
    const current = pending.pop()!;
    if (current.depth > 128) throw badRequest("query nesting exceeds [128] levels");
    if (Array.isArray(current.query)) {
      for (const child of current.query) pending.push({ query: child, depth: current.depth + 1 });
      continue;
    }
    const object = asObject(current.query);
    if (!object) continue;
    const [first, second] = Object.keys(object);
    if (second !== undefined) throw parsingError(`[${first}] malformed query, expected [END_OBJECT] but found [FIELD_NAME]`);
    for (const [name, body] of Object.entries(object)) {
      if (!supportedQueryTypes.has(name)) throw parsingError("unknown query [" + name + "]");
      for (const child of queryChildren(name, body)) pending.push({ query: child, depth: current.depth + 1 });
    }
  }
}

function rewriteLenientSimpleQuery(query: unknown, context: SynonymAnalysisContext): unknown {
  if (Array.isArray(query)) return query.map((child) => rewriteLenientSimpleQuery(child, context));
  const object = asObject(query);
  if (!object) return query;
  const result: Record<string, unknown> = {};
  for (const [name, body] of Object.entries(object)) {
    if (["prefix", "fuzzy"].includes(name) && fieldQueryIsExpensive(name, body, context)) {
      result.match_none = {};
      continue;
    }
    const options = asObject(body);
    if (name === "bool" && options) {
      result[name] = Object.fromEntries(Object.entries(options).map(([key, value]) => [
        key,
        ["must", "filter", "should", "must_not"].includes(key) ? rewriteLenientSimpleQuery(value, context) : value,
      ]));
    } else if (name === "dis_max" && options) {
      result[name] = { ...options, ...(options.queries === undefined ? {} : { queries: rewriteLenientSimpleQuery(options.queries, context) }) };
    } else {
      result[name] = body;
    }
  }
  return result;
}

export function validateExpensiveQueries(query: unknown, context: SynonymAnalysisContext): void {
  validateBitmapTermsQueries(query, context.mappings);
  if (context.allowExpensiveQueries !== false) return;
  const visit = (candidate: unknown): void => {
    if (Array.isArray(candidate)) {
      candidate.forEach(visit);
      return;
    }
    const object = asObject(candidate);
    if (!object) return;
    for (const [name, body] of Object.entries(object)) {
      const options = asObject(body) ?? {};
      if (["script", "script_score", "percolate", "nested", "has_child", "has_parent", "parent_id"].includes(name)) {
        expensiveQueryDisabled(context);
      }
      if (fieldQueryIsExpensive(name, body, context)) expensiveQueryDisabled(context);
      if (name === "query_string" || name === "simple_query_string") {
        const parsed = name === "simple_query_string"
          ? parseSimpleQueryString(options.query, options, context)
          : parseQueryString(options.query, options);
        const queryToCheck = name === "simple_query_string" && options.lenient === true
          ? rewriteLenientSimpleQuery(parsed, context)
          : parsed;
        visit(queryToCheck);
        continue;
      }
      for (const child of queryChildren(name, body)) visit(child);
    }
  };
  visit(query);
}

export function validatePercolateQueries(query: unknown, context: SynonymAnalysisContext): void {
  validateQueryTypes(query);
  validateExpensiveQueries(query, context);
  const visit = (candidate: unknown): void => {
    if (Array.isArray(candidate)) {
      candidate.forEach(visit);
      return;
    }
    const object = asObject(candidate);
    if (!object) return;
    if (Object.hasOwn(object, "geo_shape")) validateGeoShapeQuery(object.geo_shape, context);
    if (Object.hasOwn(object, "percolate")) {
      const options = asObject(object.percolate);
      const field = typeof options?.field === "string" ? options.field : undefined;
      const source: DocumentSource = {};
      if (field) setSafePathValue(source, sourceFieldPath(context.mappings, field), { match_none: {} });
      const document: StoredDocument = { id: "percolate:validation", source, version: 1, seqNo: 0, primaryTerm: 1, indexedAt: "" };
      matchClause(object, document, [document], undefined, context.mappings, context);
      return;
    }
    Object.values(object).forEach(visit);
  };
  visit(query);
}

type QueryRescoreScoreMode = "avg" | "max" | "min" | "multiply" | "total";

interface QueryRescoreDefinition {
  type: "query";
  windowSize: number;
  query: unknown;
  queryWeight: number;
  rescoreQueryWeight: number;
  scoreMode: QueryRescoreScoreMode;
}

interface ScriptRescoreDefinition {
  type: "script";
  windowSize: number;
  script: unknown;
}

interface LearningToRankQueryFeature {
  featureName: string;
  query: unknown;
  defaultScore: number;
}

interface LearningToRankRescoreDefinition {
  type: "learning_to_rank";
  windowSize: number;
  model: MlTrainedModelRecord;
  params: Record<string, unknown>;
  queryFeatures: LearningToRankQueryFeature[];
}

type RescoreDefinition = QueryRescoreDefinition | ScriptRescoreDefinition | LearningToRankRescoreDefinition;

function ltrModelFeatureNames(model: MlTrainedModelRecord): string[] {
  const definition = asObject(model.config.definition);
  const trainedModel = asObject(definition?.trained_model);
  const modelDefinition = asObject(trainedModel?.tree) ?? asObject(trainedModel?.ensemble);
  return Array.isArray(modelDefinition?.feature_names)
    ? modelDefinition.feature_names.filter((name): name is string => typeof name === "string")
    : [];
}

function resolveLearningToRankModel(
  modelId: string,
  trainedModels?: ReadonlyMap<string, MlTrainedModelRecord>,
): MlTrainedModelRecord {
  const model = trainedModels?.get(modelId)
    ?? [...(trainedModels?.values() ?? [])].find((candidate) => candidate.aliases.includes(modelId));
  if (!model) throw notFound("resource_not_found_exception", `trained model [${modelId}] not found`);
  if (model.deployment?.state !== "started") {
    throw badRequest(`trained model [${model.model_id}] must be deployed before it can be used for learning-to-rank rescore`);
  }
  if (model.config.model_type !== "tree_ensemble") {
    throw badRequest(`trained model deployment runtime [${String(model.config.model_type ?? "unknown")}] is not available in this TypeScript server`);
  }
  const modelDefinition = asObject(asObject(model.config.definition)?.trained_model);
  const tree = asObject(modelDefinition?.tree) ?? asObject(modelDefinition?.ensemble);
  const targetType = tree?.target_type ?? modelDefinition?.target_type ?? "regression";
  if (targetType !== "regression") {
    throw badRequest(`learning-to-rank rescore requires a regression model but [${model.model_id}] has target type [${String(targetType)}]`);
  }
  const inferenceConfig = asObject(model.config.inference_config);
  const learningToRankConfig = asObject(inferenceConfig?.learning_to_rank);
  if (!learningToRankConfig) {
    throw badRequest(`trained model [${model.model_id}] must use [learning_to_rank] inference config for rescore`);
  }
  return model;
}

function mergeLtrDefaults(defaults: Record<string, unknown>, params: Record<string, unknown>): Record<string, unknown> {
  const merged: Record<string, unknown> = { ...defaults };
  for (const [key, value] of Object.entries(params)) {
    const defaultValue = asObject(defaults[key]);
    const paramValue = asObject(value);
    merged[key] = defaultValue && paramValue ? mergeLtrDefaults(defaultValue, paramValue) : value;
  }
  return merged;
}

function templateParameterValue(params: Record<string, unknown>, name: string): unknown {
  let value: unknown = params;
  for (const segment of name.split(".")) {
    const object = asObject(value);
    if (!object || !Object.hasOwn(object, segment)) return undefined;
    value = object[segment];
  }
  return value;
}

function hasMissingLtrTemplateParameter(source: string, params: Record<string, unknown>): boolean {
  const tags = /{{{([\s\S]*?)}}}|{{([\s\S]*?)}}/g;
  let sectionDepth = 0;
  for (let match = tags.exec(source); match; match = tags.exec(source)) {
    const tag = (match[1] ?? match[2] ?? "").trim();
    if (!tag || tag[0] === "!") continue;
    if (tag[0] === "#" || tag[0] === "^") {
      const sectionName = tag.slice(1).trim().split(/\s+/, 1)[0] ?? "";
      if (sectionName.toLowerCase() === "tojson") {
        const closing = new RegExp(`{{\\s*\\/\\s*${sectionName}\\s*}}`, "i");
        const sectionEnd = closing.exec(source.slice(tags.lastIndex));
        if (sectionEnd) {
          const variable = source.slice(tags.lastIndex, tags.lastIndex + sectionEnd.index).trim();
          if (variable && templateParameterValue(params, variable) === undefined) return true;
        }
      }
      sectionDepth += 1;
      continue;
    }
    if (tag[0] === "/") {
      sectionDepth = Math.max(0, sectionDepth - 1);
      continue;
    }
    if (sectionDepth > 0 || tag[0] === ">" || tag[0] === "&") continue;
    if (templateParameterValue(params, tag) === undefined) return true;
  }
  return false;
}

function normalizeLearningToRankDefinition(
  definition: Record<string, unknown>,
  windowSize: number,
  trainedModels?: ReadonlyMap<string, MlTrainedModelRecord>,
): LearningToRankRescoreDefinition {
  const rawRescorer = asObject(definition.learning_to_rank);
  if (!rawRescorer) throw badRequest("learning-to-rank rescorer requires a [learning_to_rank] object");
  const unknownRescorerField = Object.keys(rawRescorer).find((key) => !["model_id", "params"].includes(key));
  if (unknownRescorerField) throw badRequest(`learning-to-rank rescorer has unknown field [${unknownRescorerField}]`);
  if (typeof rawRescorer.model_id !== "string" || rawRescorer.model_id.length === 0) {
    throw badRequest("learning-to-rank rescorer requires a non-empty [model_id]");
  }
  const params = rawRescorer.params === undefined ? {} : asObject(rawRescorer.params);
  if (!params) throw badRequest("learning-to-rank rescorer [params] must be an object");
  const model = resolveLearningToRankModel(rawRescorer.model_id, trainedModels);
  const inferenceConfig = asObject(model.config.inference_config)!;
  const ltrConfig = asObject(inferenceConfig.learning_to_rank)!;
  const rawDefaults = ltrConfig.default_params === undefined ? {} : asObject(ltrConfig.default_params);
  if (!rawDefaults) throw badRequest("learning-to-rank [default_params] must be an object");
  const mergedParams = mergeLtrDefaults(rawDefaults, params);
  const rawFeatures = ltrConfig.feature_extractors === undefined ? [] : ltrConfig.feature_extractors;
  if (!Array.isArray(rawFeatures)) throw badRequest("learning-to-rank [feature_extractors] must be an array");
  const seenFeatureNames = new Set<string>();
  const queryFeatures = rawFeatures.map((rawFeature) => {
    const feature = asObject(rawFeature);
    if (!feature || Object.keys(feature).length !== 1 || !Object.hasOwn(feature, "query_extractor")) {
      throw badRequest("learning-to-rank feature extractors must contain a [query_extractor]");
    }
    const extractor = asObject(feature.query_extractor);
    if (!extractor) throw badRequest("learning-to-rank [query_extractor] must be an object");
    const unknownExtractorField = Object.keys(extractor).find((key) => !["feature_name", "query", "default_score"].includes(key));
    if (unknownExtractorField) throw badRequest(`learning-to-rank query extractor has unknown field [${unknownExtractorField}]`);
    if (typeof extractor.feature_name !== "string" || extractor.feature_name.length === 0) {
      throw badRequest("learning-to-rank query extractor requires a non-empty [feature_name]");
    }
    if (seenFeatureNames.has(extractor.feature_name)) {
      throw badRequest("learning-to-rank [feature_extractors] contains duplicate [feature_name] values");
    }
    seenFeatureNames.add(extractor.feature_name);
    if (!asObject(extractor.query)) throw badRequest(`learning-to-rank query extractor [${extractor.feature_name}] requires a [query] object`);
    const defaultScore = extractor.default_score === undefined ? 0 : extractor.default_score;
    if (typeof defaultScore !== "number" || !Number.isFinite(defaultScore) || defaultScore < 0) {
      throw badRequest(`learning-to-rank query extractor [${extractor.feature_name}] [default_score] must be a non-negative number`);
    }
    const source = JSON.stringify(extractor.query);
    const query = source.includes("{{") && hasMissingLtrTemplateParameter(source, mergedParams)
      ? defaultScore > 0 ? { match_all: { boost: defaultScore } } : { match_none: {} }
      : source.includes("{{") ? renderSearchTemplateSource(extractor.query, mergedParams) : extractor.query;
    return { featureName: extractor.feature_name, query, defaultScore };
  });
  return { type: "learning_to_rank", windowSize, model, params: mergedParams, queryFeatures };
}

function normalizeRescoreDefinitions(
  value: unknown,
  storedScripts?: ReadonlyMap<string, StoredScriptDefinition>,
  trainedModels?: ReadonlyMap<string, MlTrainedModelRecord>,
): RescoreDefinition[] {
  if (value === undefined) return [];
  const entries = Array.isArray(value) ? value : [value];
  return entries.map((rawDefinition) => {
    const definition = asObject(rawDefinition);
    if (!definition) throw badRequest("rescore definition must be an object");
    const rescorerTypes = Object.keys(definition).filter((key) => ["query", "script", "learning_to_rank"].includes(key));
    if (rescorerTypes.length === 0) throw badRequest("rescore definition requires a [query], [script], or [learning_to_rank] rescorer");
    if (rescorerTypes.length > 1) throw badRequest("a rescore definition can contain only one rescorer type");
    const unknownDefinitionField = Object.keys(definition).find((key) => !["window_size", ...rescorerTypes].includes(key));
    if (unknownDefinitionField) throw badRequest(`rescore definition has unknown field [${unknownDefinitionField}]`);
    const rescorerType = rescorerTypes[0]!;
    if (rescorerType === "learning_to_rank" && !Object.hasOwn(definition, "window_size")) {
      throw badRequest("learning-to-rank rescorer requires [window_size]");
    }
    const windowSize = Object.hasOwn(definition, "window_size") ? definition.window_size : 10;
    if (typeof windowSize !== "number" || !Number.isSafeInteger(windowSize) || windowSize < 1) {
      throw badRequest("rescore [window_size] must be a positive integer");
    }
    if (rescorerType === "learning_to_rank") {
      return normalizeLearningToRankDefinition(definition, windowSize, trainedModels);
    }
    if (rescorerType === "script") {
      const scriptDefinition = asObject(definition.script);
      if (!scriptDefinition) throw badRequest("script rescorer requires a [script] object");
      const unknownScriptField = Object.keys(scriptDefinition).find((key) => key !== "script");
      if (unknownScriptField) throw badRequest(`script rescorer has unknown field [${unknownScriptField}]`);
      if (!Object.hasOwn(scriptDefinition, "script") || scriptDefinition.script === undefined) {
        throw badRequest("script rescorer requires a [script] definition");
      }
      const script = painlessScriptInput(scriptDefinition.script, { ...(storedScripts ? { storedScripts } : {}) });
      validatePainlessScript(script.source);
      return { type: "script", windowSize, script: scriptDefinition.script };
    }
    const queryDefinition = asObject(definition.query);
    if (!queryDefinition) throw badRequest("rescore definition requires a [query] object");
    const unknownQueryField = Object.keys(queryDefinition).find((key) => ![
      "rescore_query",
      "query_weight",
      "rescore_query_weight",
      "score_mode",
    ].includes(key));
    if (unknownQueryField) throw badRequest(`rescore [query] has unknown field [${unknownQueryField}]`);
    if (!Object.hasOwn(queryDefinition, "rescore_query") || queryDefinition.rescore_query === undefined) {
      throw badRequest("rescore [query] requires a [rescore_query]");
    }
    if (!asObject(queryDefinition.rescore_query)) throw badRequest("rescore [rescore_query] must be an object");
    const queryWeight = Object.hasOwn(queryDefinition, "query_weight") ? queryDefinition.query_weight : 1;
    const rescoreQueryWeight = Object.hasOwn(queryDefinition, "rescore_query_weight") ? queryDefinition.rescore_query_weight : 1;
    if (typeof queryWeight !== "number" || !Number.isFinite(queryWeight)) {
      throw badRequest("rescore [query_weight] must be a finite number");
    }
    if (typeof rescoreQueryWeight !== "number" || !Number.isFinite(rescoreQueryWeight)) {
      throw badRequest("rescore [rescore_query_weight] must be a finite number");
    }
    const scoreMode = Object.hasOwn(queryDefinition, "score_mode") ? queryDefinition.score_mode : "total";
    if (typeof scoreMode !== "string" || !["avg", "max", "min", "multiply", "total"].includes(scoreMode)) {
      throw badRequest("rescore [score_mode] must be one of [avg, max, min, multiply, total]");
    }
    return {
      type: "query",
      windowSize,
      query: queryDefinition.rescore_query,
      queryWeight,
      rescoreQueryWeight,
      scoreMode: scoreMode as QueryRescoreScoreMode,
    };
  });
}

function isRescoreSortCompatible(sort: unknown): boolean {
  if (sort === undefined || Array.isArray(sort) && sort.length === 0) return true;
  const entries = Array.isArray(sort) ? sort : [sort];
  if (entries.length !== 1) return false;
  const entry = entries[0];
  if (typeof entry === "string") return entry === "_score";
  const object = asObject(entry);
  if (!object || Object.keys(object).length !== 1 || !Object.hasOwn(object, "_score")) return false;
  const order = asObject(object._score)?.order ?? object._score ?? "desc";
  return String(order).toLowerCase() === "desc";
}

function rescoreWindowLimit(index: SearchIndexState): number {
  const maxRescoreWindow = searchIndexSetting(index.metadata.settings, "index.max_rescore_window");
  const settingName = maxRescoreWindow === undefined ? "index.max_result_window" : "index.max_rescore_window";
  const configured = maxRescoreWindow ?? searchIndexSetting(index.metadata.settings, "index.max_result_window") ?? 10_000;
  const parsed = Number(configured);
  if (!Number.isSafeInteger(parsed) || parsed < 1) {
    throw badRequest(`index setting [${settingName}] on [${index.metadata.name}] must be a positive integer`);
  }
  return parsed;
}

function rescoreScore(mode: QueryRescoreScoreMode, originalScore: number, rescoreScoreValue: number): number {
  switch (mode) {
    case "avg": return (originalScore + rescoreScoreValue) / 2;
    case "max": return Math.max(originalScore, rescoreScoreValue);
    case "min": return Math.min(originalScore, rescoreScoreValue);
    case "multiply": return originalScore * rescoreScoreValue;
    case "total": return originalScore + rescoreScoreValue;
  }
}

export function moreLikeThisReferenceIndices(value: unknown): Set<string> {
  const indices = new Set<string>();
  const visit = (candidate: unknown): void => {
    if (Array.isArray(candidate)) {
      candidate.forEach(visit);
      return;
    }
    const object = asObject(candidate);
    if (!object) return;
    if (Object.hasOwn(object, "more_like_this")) {
      const options = asObject(object.more_like_this);
      for (const name of ["like", "unlike"]) {
        const inputs = options?.[name];
        for (const input of Array.isArray(inputs) ? inputs : [inputs]) {
          const item = asObject(input);
          if (typeof item?._index === "string") indices.add(item._index);
        }
      }
      return;
    }
    Object.values(object).forEach(visit);
  };
  visit(value);
  return indices;
}

export function termsLookupReferenceIndices(value: unknown): Set<string> {
  const indices = new Set<string>();
  const visit = (candidate: unknown): void => {
    if (Array.isArray(candidate)) {
      candidate.forEach(visit);
      return;
    }
    const object = asObject(candidate);
    if (!object) return;
    const composite = asObject(object.composite);
    if (composite && Array.isArray(composite.sources)) {
      for (const [key, nested] of Object.entries(object)) {
        if (key === "composite") {
          for (const [compositeKey, compositeValue] of Object.entries(composite)) {
            if (compositeKey !== "sources") visit(compositeValue);
          }
        } else {
          visit(nested);
        }
      }
      return;
    }
    const fields = asObject(object.terms);
    for (const [field, expected] of Object.entries(fields ?? {})) {
      if (field === "boost") continue;
      const reference = termsLookupReference(expected);
      if (reference) indices.add(reference.index);
    }
    Object.values(object).forEach(visit);
  };
  visit(value);
  return indices;
}

function collapseField(request: SearchRequest, indices: SearchIndexState[]): string | undefined {
  if (request.collapse === undefined) return undefined;
  const collapse = asObject(request.collapse);
  if (!collapse || typeof collapse.field !== "string" || !collapse.field) {
    throw badRequest("[collapse] requires a [field]");
  }
  const unsupported = Object.keys(collapse).find((key) => key !== "field");
  if (unsupported) throw badRequest(`[collapse] does not support [${unsupported}]`);
  const supported = new Set([
    "keyword", "constant_keyword", "byte", "short", "integer", "long", "unsigned_long", "half_float", "float", "double", "scaled_float", "date", "date_nanos", "ip", "boolean",
  ]);
  for (const index of indices) {
    const mapping = fieldMapping(index.metadata.mappings, collapse.field);
    if (!mapping) throw badRequest(`no mapping found for [${collapse.field}] in order to collapse on`);
    if (!supported.has(String(mapping.type)) || mapping.doc_values === false) {
      throw badRequest(`cannot collapse on field [${collapse.field}] of type [${String(mapping.type)}]`);
    }
  }
  return collapse.field;
}

/** The values that a hit of a vector search shows in `fields`, and that its sort and aggregations read. */
function indexedCandidateSource(document: StoredDocument, index: SearchIndexState | undefined): { runtimeSource?: DocumentSource } {
  const { source } = index ? indexedDocument(document, index.metadata.mappings, index.metadata.settings) : document;
  return source === document.source ? {} : { runtimeSource: source };
}

export function searchIndices(
  indices: SearchIndexState[],
  request: SearchRequest,
  storedScripts?: ReadonlyMap<string, StoredScriptDefinition>,
  resolveGeoShape?: SynonymAnalysisContext["resolveGeoShape"],
  includeShardAggregationState = false,
  rankFeatureDocumentsByIndex?: IndexDocuments,
  indexAnalysisContextsByName?: ReadonlyMap<string, SearchIndexAnalysisContext>,
  trainedModels?: ReadonlyMap<string, MlTrainedModelRecord>,
  resolveTermsLookup?: SynonymAnalysisContext["resolveTermsLookup"],
  resolvePercolateDocument?: SynonymAnalysisContext["resolvePercolateDocument"],
  allowExpensiveQueries = true,
  maxBuckets?: number,
): SearchResult {
  const startedAt = performance.now();
  const searchNow = Date.now();
  const indicesByName = new Map(indices.map((index) => [index.metadata.name, index]));
  const indicesByShardKey = new Map(indices.map((index) => [`${index.metadata.name}\u0000${index.shardId}`, index]));
  const collapsedField = collapseField(request, indices);
  const rescores = normalizeRescoreDefinitions(request.rescore, storedScripts, trainedModels);
  if (rescores.length > 0) {
    if (request.scroll !== undefined) throw badRequest("using [rescore] is not allowed in a scroll context");
    if (!isRescoreSortCompatible(request.sort)) {
      throw badRequest("rescore requires sorting by [_score] in descending order");
    }
    const checkedIndices = new Set<string>();
    for (const index of indices) {
      if (checkedIndices.has(index.metadata.name)) continue;
      checkedIndices.add(index.metadata.name);
      const maximumWindow = rescoreWindowLimit(index);
      for (const rescore of rescores) {
        if (rescore.windowSize > maximumWindow) {
          throw badRequest(`rescore window [${rescore.windowSize}] exceeds [index.max_rescore_window] [${maximumWindow}] on [${index.metadata.name}]`);
        }
      }
    }
  }
  const fromValue = Number(request.from ?? 0);
  const sizeValue = Number(request.size ?? 10);
  if (!Number.isSafeInteger(fromValue) || fromValue < 0) throw badRequest("[from] must be a non-negative integer");
  if (!Number.isSafeInteger(sizeValue) || sizeValue < 0) throw badRequest("[size] must be a non-negative integer");
  const from = fromValue;
  const size = sizeValue;
  const minScore = request.min_score;
  if (minScore !== undefined && (typeof minScore !== "number" || !Number.isFinite(minScore))) {
    throw badRequest("[min_score] must be a finite number");
  }
  for (let position = 0; position < rescores.length; position += 1) {
    const rescore = rescores[position]!;
    if (rescore.type !== "learning_to_rank") continue;
    const pageWindow = from + size;
    if (rescore.windowSize < pageWindow) {
      throw badRequest(`rescorer [window_size] is too small and should be at least the value of [from + size: ${pageWindow}] but was [${rescore.windowSize}]`);
    }
    for (const nextRescore of rescores.slice(position + 1)) {
      if (rescore.windowSize < nextRescore.windowSize) {
        throw badRequest(`unable to add a rescorer with [window_size: ${nextRescore.windowSize}] because a rescorer of type [learning_to_rank] with a smaller [window_size: ${rescore.windowSize}] has been added before`);
      }
    }
  }
  const resultWindow = indices.reduce((minimum, index) => {
    const configured = searchIndexSetting(index.metadata.settings, "index.max_result_window");
    if (configured === undefined) return minimum;
    const parsed = Number(configured);
    if (!Number.isSafeInteger(parsed) || parsed < 1) {
      throw badRequest(`index setting [index.max_result_window] on [${index.metadata.name}] must be a positive integer`);
    }
    return Math.min(minimum, parsed);
  }, 10_000);
  const storedHits = (request as WholeTableRequest)[wholeTable];
  if (from + size > resultWindow && !storedHits) {
    throw badRequest(`result window is too large, from + size must be less than or equal to [${resultWindow}] but was [${from + size}]`);
  }
  const knnSearches = request.knn === undefined ? [] : Array.isArray(request.knn) ? request.knn : [request.knn];
  for (const rawKnn of knnSearches) {
    const knn = asObject(rawKnn);
    const field = knn?.field;
    if (typeof field !== "string") continue;
    for (const index of indices) {
      const mapping = fieldMapping(index.metadata.mappings, field);
      if (mapping?.type === "semantic_text" || mapping?.type === "semantic") {
        throw badRequest(`top-level [knn] search does not support [${mapping.type}] field [${field}]. Use a [knn] query clause instead`);
      }
    }
  }
  const query = request.query ?? (knnSearches.length > 0 ? { match_none: {} } : { match_all: {} });
  const runtimeMappings = request.runtime_mappings === undefined ? {} : asObject(request.runtime_mappings);
  if (!runtimeMappings) throw badRequest("runtime_mappings must be an object");
  const hasRuntimeMappings = Object.keys(runtimeMappings).length > 0;
  const hasIndexRuntimeMappings = indices.some((index) => Object.keys(asObject(index.metadata.mappings.runtime) ?? {}).length > 0);
  const hasRuntimeFields = hasRuntimeMappings || hasIndexRuntimeMappings;
  for (const [name, rawDefinition] of Object.entries(runtimeMappings)) {
    const definition = asObject(rawDefinition);
    if (!definition) throw badRequest(`runtime mapping [${name}] must be an object`);
    runtimeFieldScriptErrorMode(name, definition);
    runtimeScriptContext(definition.type);
    if (definition.script !== undefined) {
      validatePainlessScript(painlessScriptInput(definition.script, { ...(storedScripts ? { storedScripts } : {}) }).source);
    }
  }
  for (const index of indices) {
    const mappings = hasRuntimeMappings ? runtimeMappingsForIndex(index.metadata.mappings, runtimeMappings) : index.metadata.mappings;
    const context = analysisContext(index, mappings, storedScripts, resolveGeoShape, searchNow, resolveTermsLookup, resolvePercolateDocument, allowExpensiveQueries);
    validateTermsLookups(query, context);
    validatePercolateQueries(query, context);
    if (request.post_filter !== undefined) validateTermsLookups(request.post_filter, context);
    if (request.post_filter !== undefined) validatePercolateQueries(request.post_filter, context);
    for (const rawKnn of knnSearches) {
      const knn = asObject(rawKnn);
      if (knn?.filter !== undefined) validateTermsLookups(knn.filter, context);
      if (knn?.filter !== undefined) validatePercolateQueries(knn.filter, context);
    }
    for (const rescore of rescores) {
      if (rescore.type === "query") {
        validateTermsLookups(rescore.query, context);
        validatePercolateQueries(rescore.query, context);
      }
      else if (rescore.type === "learning_to_rank") {
        for (const feature of rescore.queryFeatures) {
          validateTermsLookups(feature.query, context);
          validatePercolateQueries(feature.query, context);
        }
      }
    }
  }
  const queryObject = asObject(query);
  const directKnn = queryObject?.knn;
  const documentsByShard = new Map<string, StoredDocument[]>();
  // Most queries only read the documents that they match, so the others are collected when something asks for them.
  const shardDocuments = (index: SearchIndexState): StoredDocument[] => {
    const key = `${index.metadata.name}\u0000${index.shardId}`;
    let documents = documentsByShard.get(key);
    if (!documents) {
      documents = indexedDocuments(index.documents.values(), index.metadata.mappings, index.metadata.settings);
      documentsByShard.set(key, documents);
    }
    return documents;
  };
  let everyDocument: StoredDocument[] | undefined;
  const allDocuments = (): StoredDocument[] => everyDocument ??= pureKnnRequest ? []
    : indices.length === 1 ? shardDocuments(indices[0]!) : indices.flatMap(shardDocuments);
  const runtimeMappingsByIndex = new Map<string, Record<string, unknown>>();
  const sharedMetadata = !hasRuntimeFields && indices.every(({ metadata }) => metadata === indices[0]!.metadata) ? indices[0]?.metadata : undefined;
  const aggregationMappingsByDocument: DocumentValues<Record<string, unknown>> = sharedMetadata
    ? new SharedDocumentValues(sharedMetadata.mappings) : new WeakMap();
  const aggregationIndexByDocument: DocumentValues<string> = sharedMetadata
    ? new SharedDocumentValues(sharedMetadata.name) : new WeakMap();
  const hasAggregations = request.aggs !== undefined || request.aggregations !== undefined;
  // Unfiltered size-zero searches need totals and aggregation inputs, but no scored hits.
  const collectAll = size === 0 && !hasRuntimeFields &&
    (request.query === undefined || !hasAggregations && isMatchAllQuery(query)) &&
    !knnSearches.length && !rescores.length && minScore === undefined &&
    request.post_filter === undefined && !collapsedField && request.search_after === undefined &&
    request.sort === undefined && request.pit === undefined;
  const pureKnnRequest = !hasRuntimeFields
    && !hasAggregations
    && request.pit === undefined
    && (knnSearches.length > 0 && request.knn !== undefined && request.query === undefined
      || knnSearches.length === 0 && directKnn !== undefined && Object.keys(queryObject ?? {}).length === 1);
  for (const index of indices) {
    const key = `${index.metadata.name}\u0000${index.shardId}`;
    const mappings = hasRuntimeMappings ? runtimeMappingsForIndex(index.metadata.mappings, runtimeMappings) : index.metadata.mappings;
    for (const [name, rawDefinition] of Object.entries(asObject(mappings.runtime) ?? {})) {
      const definition = asObject(rawDefinition);
      if (!definition) throw badRequest(`runtime mapping [${name}] must be an object`);
      runtimeFieldScriptErrorMode(name, definition);
    }
    runtimeMappingsByIndex.set(key, mappings);
    if (pureKnnRequest) continue;
    const scriptContext = analysisContext(index, mappings, storedScripts, resolveGeoShape, searchNow, resolveTermsLookup, resolvePercolateDocument, allowExpensiveQueries);
    const runtimeDefinitions = asObject(mappings.runtime) ?? {};
    const prepareSource = Object.keys(runtimeDefinitions).length > 0;
    // One index shares its mappings with all of its documents.
    if (!prepareSource && (!hasAggregations || sharedMetadata)) continue;
    const documents = shardDocuments(index);
    for (let position = 0; position < documents.length; position++) {
      const document = documents[position]!;
      if (hasAggregations) {
        aggregationMappingsByDocument.set(document, index.metadata.mappings);
        aggregationIndexByDocument.set(document, index.metadata.name);
      }
      if (!prepareSource) continue;
      const prepared = {
        ...document,
        source: runtimeSourceForDocument(document, runtimeDefinitions, mappings, scriptContext),
      };
      documents[position] = prepared;
      if (hasAggregations) {
        aggregationMappingsByDocument.set(prepared, mappings);
        aggregationIndexByDocument.set(prepared, index.metadata.name);
      }
    }
  }
  const collectedDocuments = new Map<string, StoredDocument[]>();
  const indexRankFeatureDocuments: IndexDocuments = {
    has: (name) => rankFeatureDocumentsByIndex?.has(name) === true || indicesByName.has(name),
    get: (name) => {
      if (rankFeatureDocumentsByIndex?.has(name)) return rankFeatureDocumentsByIndex.get(name);
      let documents = collectedDocuments.get(name);
      if (!documents && indicesByName.has(name)) {
        documents = indices.filter((index) => index.metadata.name === name).flatMap(shardDocuments);
        collectedDocuments.set(name, documents);
      }
      return documents;
    },
  };
  const sorting = normalizeSort(request.sort);
  if (sorting.length === 0) sorting.push(request.pit === undefined ? { field: "_score", order: "desc" } : { field: "_shard_doc", order: "asc" });
  else if (request.pit !== undefined && !sorting.some(({ field }) => field === "_shard_doc")) sorting.push({ field: "_shard_doc", order: "asc" });
  requireSortableFields(sorting, indices.map((index) => [
    index.metadata.name, runtimeMappingsByIndex.get(`${index.metadata.name}\u0000${index.shardId}`) ?? index.metadata.mappings,
  ]));
  const shardDocOrder = new Map<string, Map<string, number>>();
  if (sorting.some(({ field }) => field === "_shard_doc")) {
    let nextShardDoc = 0;
    for (const index of indices) {
      const order = new Map<string, number>();
      for (const id of index.documents.keys()) order.set(id, nextShardDoc++);
      shardDocOrder.set(`${index.metadata.name}\u0000${index.shardId}`, order);
    }
  }
  const sortContext: SynonymAnalysisContext = { now: searchNow, ...(storedScripts ? { storedScripts } : {}) };
  const sortReaders = (key: string): Array<(candidate: Candidate) => unknown> => {
    const metadata = indicesByShardKey.get(key)?.metadata;
    const mappings = runtimeMappingsByIndex.get(key) ?? metadata?.mappings;
    return sorting.map((entry) => sortValueReader(entry, shardDocOrder.get(key), mappings, metadata?.settings, sortContext));
  };
  const compareCandidates = (left: Candidate, right: Candidate): number => compareSortValues(left.sortValues, right.sortValues, sorting)
    || left.index.localeCompare(right.index)
    || left.shardId - right.shardId
    || left.document.id.localeCompare(right.document.id);

  if (request.search_after !== undefined && !Array.isArray(request.search_after)) throw badRequest("search_after must be an array of sort values");
  if (request.search_after !== undefined && from > 0) throw badRequest("from must be [0] when using search_after");
  if (collapsedField && request.search_after !== undefined
    && (sorting.length !== 1 || sorting[0]?.field !== collapsedField)) {
    throw badRequest("search_after with collapse requires sorting on the collapse field without secondary sorts");
  }
  if (Array.isArray(request.search_after) && request.search_after.length !== sorting.length) {
    throw badRequest(`search_after requires [${sorting.length}] sort values`);
  }
  const searchAfter = Array.isArray(request.search_after) ? request.search_after.map((value, position) => {
    const sort = sorting[position]!;
    if (sort.dateNanos) return dateNanosSortKey(value);
    if (typeof value === "boolean") return Number(value);
    if (typeof value !== "string") return value;
    if (sort.long) return matchIntegerValue(value) ?? value;
    const mapping = indices.map((index) => fieldMapping(index.metadata.mappings, sort.field)).find((entry) => entry !== undefined);
    if (mapping?.type === "date") return dateSourceValue(value, mapping.format);
    if (decimalTypes.has(String(mapping?.type)) || wholeNumberTypes.has(String(mapping?.type)) || sort.script?.type === "number" || sort.field === "_score") {
      return Number(value);
    }
    return value;
  }) : undefined;
  const afterCursor = (candidate: Candidate): boolean =>
    !searchAfter || compareSortValues(candidate.sortValues, searchAfter, sorting) > 0;

  // Bound collection when no later stage can change a match or needs every match.
  const documentCount = indices.reduce((total, index) => total + index.documents.size, 0);
  const windowSize = size === 0 ? 0 : from + size;
  const needsSortValues = size > 0 || request.sort !== undefined || collapsedField !== undefined;
  const collectWindow = !collectAll && !hasAggregations && !collapsedField && request.post_filter === undefined
    && !rescores.length && !knnSearches.length && directKnn === undefined
    && fullSortLimit(windowSize) < documentCount;
  const page = collectWindow ? createSearchWindow(windowSize, compareCandidates, afterCursor) : undefined;
  const matches: Candidate[] = [];
  const defaultK = Number(request.size ?? 10);
  for (const index of indices) {
    if (pureKnnRequest) continue;
    const key = `${index.metadata.name}\u0000${index.shardId}`;
    if (collectAll) continue;
    const mappings = runtimeMappingsByIndex.get(key) ?? index.metadata.mappings;
    const matchContext = {
      ...analysisContext(index, mappings, storedScripts, resolveGeoShape, searchNow, resolveTermsLookup, resolvePercolateDocument, allowExpensiveQueries),
      documentsByIndex: indexRankFeatureDocuments,
      ...(indexAnalysisContextsByName ? { indexAnalysisContextsByName } : {}),
    };
    const readers = page && needsSortValues ? sortReaders(key) : undefined;
    const addMatch = (original: StoredDocument, document: StoredDocument, score: number, result?: MatchResult): void => {
      if (page) {
        if (minScore === undefined || score >= minScore) page.add(index, readers, original, document, score, result);
        return;
      }
      const { inner_hits, fields } = result ?? {};
      matches.push({
        index: index.metadata.name,
        shardId: index.shardId,
        document: original,
        ...(document.source === original.source ? {} : { runtimeSource: document.source }),
        score,
        sortValues: [],
        ...(inner_hits ? { inner_hits } : {}),
        ...(fields ? { fields } : {}),
      });
    };
    const plan = compileQueryPlan(query, index, mappings, matchContext, () => shardDocuments(index), defaultK);
    if (plan) {
      const indexed = indexedDocumentReader(index.metadata.mappings, index.metadata.settings);
      for (const id of plan.ids()) {
        const original = index.documents.get(id);
        if (!original) continue;
        const document = indexed(original);
        const score = plan.score(document);
        if (score !== undefined) addMatch(original, document, score);
      }
      continue;
    }
    const documents = shardDocuments(index);
    const hasRuntimeDefinitions = Object.keys(asObject(mappings.runtime) ?? {}).length > 0;
    const candidates = hasRuntimeDefinitions
      ? documents
      : indexedDocuments(candidateDocuments(query, index, defaultK), index.metadata.mappings, index.metadata.settings);
    for (const document of candidates) {
      const result = matchClause(query, document, documents, index.invertedIndex, mappings, matchContext);
      if (result.matched) addMatch(index.documents.get(document.id) ?? document, document, result.score, result);
    }
  }
  const candidateKey = (candidate: { index: string; shardId: number; document: StoredDocument }): string =>
    `${candidate.index}\u0000${candidate.shardId}\u0000${candidate.document.id}`;
  // Only a vector search can find a document again.
  const candidatesByKey = new Map<string, Candidate>(knnSearches.length > 0 ? matches.map((candidate) => [candidateKey(candidate), candidate]) : []);
  for (const rawKnn of knnSearches) {
    const options = asObject(rawKnn) ?? {};
    const boost = Number(options.boost ?? 1);
    for (const candidate of vectorSearchCandidates(indices, rawKnn, defaultK, false, storedScripts, searchNow)) {
      const key = `${candidate.index}\u0000${candidate.shardId}\u0000${candidate.document.id}`;
      const existing = candidatesByKey.get(key);
      if (existing) existing.score += candidate.score * boost;
      else candidatesByKey.set(key, {
        index: candidate.index,
        shardId: candidate.shardId,
        document: candidate.document,
        ...indexedCandidateSource(candidate.document, indicesByShardKey.get(`${candidate.index}\u0000${candidate.shardId}`)),
        score: candidate.score * boost,
        sortValues: [],
      });
    }
  }
  if (pureKnnRequest && knnSearches.length === 0 && directKnn !== undefined) {
    const options = asObject(directKnn) ?? {};
    const boost = Number(options.boost ?? 1);
    for (const candidate of vectorSearchCandidates(indices, directKnn, defaultK, false, storedScripts, searchNow)) {
      const key = `${candidate.index}\u0000${candidate.shardId}\u0000${candidate.document.id}`;
      candidatesByKey.set(key, {
        index: candidate.index,
        shardId: candidate.shardId,
        document: candidate.document,
        ...indexedCandidateSource(candidate.document, indicesByShardKey.get(`${candidate.index}\u0000${candidate.shardId}`)),
        score: candidate.score * boost,
        sortValues: [],
      });
    }
  }
  let candidates = candidatesByKey.size > 0 ? [...candidatesByKey.values()] : matches;
  if (minScore !== undefined) candidates = candidates.filter((candidate) => candidate.score >= minScore);
  const aggregationCandidates = request.aggs !== undefined || request.aggregations !== undefined ? [...candidates] : [];
  if (request.post_filter !== undefined) {
    const matchingCandidates = candidates.filter((candidate) => {
      const key = `${candidate.index}\u0000${candidate.shardId}`;
      const index = indicesByShardKey.get(key);
      if (!index) return false;
      const mappings = runtimeMappingsByIndex.get(key) ?? index.metadata.mappings;
      const documents = shardDocuments(index);
      const document = candidate.runtimeSource
        ? { ...candidate.document, source: candidate.runtimeSource }
        : candidate.document;
      const context = {
        ...analysisContext(index, mappings, storedScripts, resolveGeoShape, searchNow, resolveTermsLookup, resolvePercolateDocument, allowExpensiveQueries),
        documentsByIndex: indexRankFeatureDocuments,
        ...(indexAnalysisContextsByName ? { indexAnalysisContextsByName } : {}),
      };
      return matchClause(request.post_filter, document, documents, index.invertedIndex, mappings, context).matched;
    });
    candidates = matchingCandidates;
  }
  for (const rescore of rescores) {
    const candidatesByShard = new Map<string, Candidate[]>();
    for (const candidate of candidates) {
      const key = `${candidate.index}\u0000${candidate.shardId}`;
      const shardCandidates = candidatesByShard.get(key);
      if (shardCandidates) shardCandidates.push(candidate);
      else candidatesByShard.set(key, [candidate]);
    }
    const ltrRetainedCandidates = rescore.type === "learning_to_rank" ? new Set<Candidate>() : undefined;
    for (const [key, shardCandidates] of candidatesByShard) {
      const index = indicesByShardKey.get(key);
      if (!index) continue;
      const mappings = runtimeMappingsByIndex.get(key) ?? index.metadata.mappings;
      const documents = shardDocuments(index);
      const context = {
        ...analysisContext(index, mappings, storedScripts, resolveGeoShape, searchNow, resolveTermsLookup, resolvePercolateDocument, allowExpensiveQueries),
        documentsByIndex: indexRankFeatureDocuments,
        ...(indexAnalysisContextsByName ? { indexAnalysisContextsByName } : {}),
      };
      shardCandidates.sort((left, right) => right.score - left.score
        || left.document.seqNo - right.document.seqNo
        || left.document.id.localeCompare(right.document.id));
      if (rescore.type === "learning_to_rank") {
        const featureNames = ltrModelFeatureNames(rescore.model);
        const defaultFieldMap = asObject(rescore.model.config.default_field_map) ?? {};
        const fieldMapEntries = Object.entries(defaultFieldMap).filter((entry): entry is [string, string] => typeof entry[1] === "string");
        const queryFeatureNames = new Set(rescore.queryFeatures.map((feature) => feature.featureName));
        const windowCandidates = shardCandidates.slice(0, rescore.windowSize);
        for (const candidate of windowCandidates) {
          const document = candidate.runtimeSource
            ? { ...candidate.document, source: candidate.runtimeSource }
            : candidate.document;
          const featureValues: Record<string, unknown> = {};
          for (const feature of rescore.queryFeatures) {
            const result = matchClause(feature.query, document, documents, index.invertedIndex, mappings, context);
            if (result.matched) setSafePathValue(featureValues, feature.featureName, result.score);
          }
          for (const featureName of featureNames) {
            if (queryFeatureNames.has(featureName)) continue;
            const sourceField = fieldMapEntries.find(([, target]) => target === featureName)?.[0] ?? featureName;
            if (!fieldMapping(mappings, sourceField)) continue;
            const rawValue = fieldValue(document.source, sourceFieldPath(mappings, sourceField));
            const value = Array.isArray(rawValue) ? rawValue[0] : rawValue;
            if (value !== undefined && value !== null) {
              setSafePathValue(featureValues, featureName, value);
              if (sourceField !== featureName) setSafePathValue(featureValues, sourceField, value);
            }
          }
          try {
            const inference = inferMlTrainedModel(rescore.model, [featureValues], { regression: { field_map: {} } });
            const score = inference.inference_results[0]?.predicted_value;
            if (typeof score === "number" && Number.isFinite(score)) candidate.score = score;
          } catch {
            // Elasticsearch keeps the first-pass score when an individual model inference fails.
          }
          ltrRetainedCandidates!.add(candidate);
        }
        continue;
      }
      for (let position = 0; position < shardCandidates.length; position += 1) {
        const candidate = shardCandidates[position]!;
        const document = candidate.runtimeSource
          ? { ...candidate.document, source: candidate.runtimeSource }
          : candidate.document;
        if (rescore.type === "script") {
          if (position >= rescore.windowSize) continue;
          const score = runQueryScript(rescore.script, "score", document, context, candidate.score);
          if (typeof score !== "number" || score < 0 || Number.isNaN(score)) {
            throw badRequest(`script rescorer returned an invalid score [${String(score)}] for document [${candidate.document.id}]. Score must be non-negative`);
          }
          candidate.score = score;
          continue;
        }
        const weightedQueryScore = candidate.score * rescore.queryWeight;
        if (position >= rescore.windowSize) {
          candidate.score = weightedQueryScore;
          continue;
        }
        const result = matchClause(rescore.query, document, documents, index.invertedIndex, mappings, context);
        const weightedRescoreScore = result.score * rescore.rescoreQueryWeight;
        candidate.score = result.matched
          ? rescoreScore(rescore.scoreMode, weightedQueryScore, weightedRescoreScore)
          : weightedQueryScore;
      }
    }
    if (ltrRetainedCandidates) candidates = candidates.filter((candidate) => ltrRetainedCandidates.has(candidate));
  }
  if (knnSearches.length === 0 && directKnn !== undefined && Object.keys(asObject(query) ?? {}).length === 1) {
    const knnOptions = asObject(directKnn) ?? {};
    const requestedK = Number(knnOptions.k ?? defaultK);
    const limit = Number.isFinite(requestedK) ? Math.max(0, Math.floor(requestedK)) : 10;
    candidates.sort((left, right) => right.score - left.score
      || left.index.localeCompare(right.index)
      || left.shardId - right.shardId
      || left.document.id.localeCompare(right.document.id));
    candidates.splice(limit);
  }

  // Even a size-zero request must still evaluate explicit sorts that can fail.
  if (!page && needsSortValues) {
    const readersByShard = new Map<string, Array<(candidate: Candidate) => unknown>>();
    let readers: Array<(candidate: Candidate) => unknown> | undefined;
    let previous: Candidate | undefined;
    for (const candidate of candidates) {
      if (!readers || previous!.index !== candidate.index || previous!.shardId !== candidate.shardId) {
        const key = `${candidate.index}\u0000${candidate.shardId}`;
        readers = readersByShard.get(key);
        if (!readers) {
          readers = sortReaders(key);
          readersByShard.set(key, readers);
        }
      }
      previous = candidate;
      candidate.sortValues = readers.map((read) => read(candidate));
    }
  }
  const limit = request.track_total_hits === false
    ? 10_000
    : typeof request.track_total_hits === "number" ? Math.max(0, request.track_total_hits) : Number.POSITIVE_INFINITY;
  const exactTotal = collectAll ? documentCount : page?.total ?? candidates.length;
  const totalValue = Math.min(exactTotal, limit);
  const collapsedCandidates = collapsedField ? (() => {
    const groups = new Set<string>();
    return [...candidates].sort(compareCandidates).filter((candidate) => {
      const index = indicesByName.get(candidate.index);
      const mappings = runtimeMappingsByIndex.get(`${candidate.index}\u0000${candidate.shardId}`) ?? index?.metadata.mappings;
      const raw = mappedSourceFieldValue(
        candidate.runtimeSource ?? candidate.document.source, mappings, collapsedField, index?.metadata.settings,
      );
      const values = uniqueValues(sortFieldValues(candidate.document, mappings, collapsedField, raw)
        .filter((value) => value !== undefined && value !== null));
      if (values.length > 1) throw badRequest(`cannot collapse on multi-valued field [${collapsedField}]`);
      const key = aggregationValueKey(values[0]);
      if (groups.has(key)) return false;
      groups.add(key);
      return true;
    });
  })() : candidates;
  const pageCandidates = searchAfter ? collapsedCandidates.filter(afterCursor) : collapsedCandidates;
  const window = size === 0 ? [] : page ? page.sorted()
    : collapsedField ? pageCandidates.slice(0, windowSize) : firstCandidates(pageCandidates, windowSize, compareCandidates);
  const selected = window.slice(from);
  const hits: SearchHit[] = selected.map((candidate) => {
    const index = indicesByName.get(candidate.index);
    const { inferenceFields, rankVectorValues, sourceNumberTokens } = candidate.document;
    const stored = storedHits !== undefined && request._source === undefined && index !== undefined
      && !inferenceFields && !rankVectorValues && !(sourceNumberTokens && hasUnsafeIntegerToken(sourceNumberTokens)) && rememberedVectorFieldNames(index.metadata.mappings, "").length === 0;
    const source = stored ? candidate.document.source : sourceForHit(
      candidate.document.source,
      request._source,
      index?.metadata.mappings,
      index ? shouldExcludeVectorSource(index.metadata.settings) : true,
      candidate.document.inferenceFields,
      candidate.document.rankVectorValues,
      candidate.document.sourceNumberTokens,
    );
    const hit: SearchHit = {
      _index: candidate.index,
      _id: candidate.document.id,
      _score: candidate.score,
      _version: candidate.document.version,
      _seq_no: candidate.document.seqNo,
      _primary_term: candidate.document.primaryTerm,
      sort: candidate.sortValues.map(displayedSortValue),
    };
    if (candidate.document.routing !== undefined) hit._routing = candidate.document.routing;
    if (source !== undefined) hit._source = source;
    if (stored) storedHits.add(hit);
    const mappings = runtimeMappingsByIndex.get(`${candidate.index}\u0000${candidate.shardId}`) ?? index?.metadata.mappings;
    const searchSource = candidate.runtimeSource ?? candidate.document.source;
    const ignored = ignoredFields(searchSource);
    if (ignored.length > 0) hit._ignored = ignored;
    const fields = fieldsForHit(
      searchSource,
      request.fields,
      // Each group is identified by the value that its hits share.
      collapsedField === undefined ? request.docvalue_fields
        : [...(Array.isArray(request.docvalue_fields) ? request.docvalue_fields : []), collapsedField],
      mappings,
      candidate.runtimeSource === undefined ? candidate.document.docValues : undefined,
      candidate.document.inferenceFields,
      index?.metadata.settings,
      candidate.document.sourceNumberTokens,
    );
    const responseFields = candidate.fields ? mergeQueryFields(fields, candidate.fields) : fields;
    if (responseFields) hit.fields = responseFields;
    const highlight = highlightForHit(
      searchSource,
      query,
      request.highlight,
      mappings,
      candidate.document.inferenceFields,
      [request.knn, request.retriever],
    );
    if (highlight) hit.highlight = highlight;
    if (candidate.inner_hits) hit.inner_hits = candidate.inner_hits;
    return hit;
  });
  // Later pages report the best score of the whole result, not of their own hits.
  const scored = request.track_scores === true ? candidates : window;
  let maxScore: number | null = null;
  if (size > 0 && page && request.track_scores === true) maxScore = page.maxScore;
  else if (size > 0 && scored.length) {
    maxScore = -Infinity;
    for (const { score } of scored) if (score > maxScore) maxScore = score;
  }
  const result: SearchResult = {
    took: Math.max(0, Math.floor(performance.now() - startedAt)),
    timed_out: false,
    _shards: { total: indices.length, successful: indices.length, skipped: 0, failed: 0 },
    hits: {
      total: { value: totalValue, relation: exactTotal > totalValue ? "gte" : "eq" },
      max_score: maxScore,
      hits,
    },
  };
  if (request.suggest !== undefined) {
    const collateEvaluator = (source: unknown, suggestion: string, params: Record<string, unknown>): boolean => {
      const collateQuery = renderSearchTemplateSource(source, params);
      for (const index of indices) {
        const key = `${index.metadata.name}\u0000${index.shardId}`;
        const documents = shardDocuments(index);
        const mappings = runtimeMappingsByIndex.get(key) ?? index.metadata.mappings;
        const context = {
          ...analysisContext(index, mappings, storedScripts, resolveGeoShape, searchNow, resolveTermsLookup, resolvePercolateDocument, allowExpensiveQueries),
          documentsByIndex: indexRankFeatureDocuments,
          ...(indexAnalysisContextsByName ? { indexAnalysisContextsByName } : {}),
        };
        if (documents.some((document) => matchClause(
          collateQuery,
          document,
          allDocuments().length > 0 ? allDocuments() : documents,
          index.invertedIndex,
          mappings,
          context,
        ).matched)) return true;
      }
      return false;
    };
    result.suggest = runSuggesters(indices, request.suggest, request._source, collateEvaluator);
  }
  const aggregationDefinitions = request.aggs ?? request.aggregations;
  if (aggregationDefinitions) {
    const validateSemanticAggregationFields = (definitions: Record<string, unknown>): void => {
      for (const rawDefinition of Object.values(definitions)) {
        const definition = asObject(rawDefinition);
        if (!definition) continue;
        const aggregationEntry = Object.entries(definition).find(([key]) => !["aggs", "aggregations", "meta"].includes(key));
        const aggregationOptions = aggregationEntry ? asObject(aggregationEntry[1]) : undefined;
        const field = aggregationOptions?.field;
        if (typeof field === "string" && indices.some((index) => fieldMapping(index.metadata.mappings, field)?.type === "semantic")) {
          throw badRequest(`semantic field [${field}] does not support aggregations`);
        }
        const children = asObject(definition.aggs ?? definition.aggregations);
        if (children) validateSemanticAggregationFields(children);
      }
    };
    validateAggregationDepth(aggregationDefinitions);
    validateSemanticAggregationFields(aggregationDefinitions);
    const aggregationDocumentsWithRuntimeSource = new WeakSet<StoredDocument>();
    const aggregationExecutionScope: AggregationExecutionScope = {
      maxBuckets,
      nestedScopes: new WeakMap<StoredDocument, NestedAggregationDocumentScope>(),
      nestedDocumentsByRoot: new WeakMap<StoredDocument, Map<string, StoredDocument>>(),
      mappingsByDocument: aggregationMappingsByDocument,
      mappingsByIndex: new Map(indices.map((index) => [
        index.metadata.name,
        runtimeMappingsByIndex.get(`${index.metadata.name}\u0000${index.shardId}`) ?? index.metadata.mappings,
      ])),
      indexByDocument: aggregationIndexByDocument,
      settingsByIndex: new Map(indices.map((index) => [index.metadata.name, index.metadata.settings])),
      contextsByIndex: new Map(indices.map((index) => [index.metadata.name, analysisContext(
        index, runtimeMappingsByIndex.get(`${index.metadata.name}\u0000${index.shardId}`), storedScripts, resolveGeoShape, searchNow,
        resolveTermsLookup, resolvePercolateDocument, allowExpensiveQueries,
      )])),
      // Only [top_hits] reads scores.
      scores: { get: (document) => collectAll ? 1 : (scores ??= new WeakMap(aggregationDocuments.map((entry, position) =>
        [entry, aggregationCandidates[position]!.score]))).get(document) },
      query,
    };
    let scores: WeakMap<StoredDocument, number> | undefined;
    const aggregationDocuments = collectAll ? allDocuments() : aggregationCandidates.map((candidate) => {
      const document = candidate.runtimeSource
        ? { ...candidate.document, source: candidate.runtimeSource }
        : candidate.document;
      if (candidate.runtimeSource) aggregationDocumentsWithRuntimeSource.add(document);
      const index = indicesByName.get(candidate.index);
      const mappings = runtimeMappingsByIndex.get(`${candidate.index}\u0000${candidate.shardId}`) ?? index?.metadata.mappings;
      if (mappings) aggregationMappingsByDocument.set(document, mappings);
      aggregationIndexByDocument.set(document, candidate.index);
      return document;
    });
    // Fields whose values are those of the source are found once per mapping and field for this request.
    const plainFields = new WeakMap<object, Map<string, Record<string, unknown> | null>>();
    const resolveAggregationFieldValue: AggregationFieldValueResolver = (document, field) => {
      if (field === "_index") return aggregationIndexForDocument(document, aggregationExecutionScope);
      if (field === "_routing") return document.routing;
      const mappings = aggregationMappingsByDocument.get(document);
      if (mappings) {
        let fields = plainFields.get(mappings);
        if (!fields) plainFields.set(mappings, fields = new Map());
        let plain = fields.get(field);
        if (plain === undefined) {
          const mapping = fieldMapping(mappings, field);
          plain = mapping && !Object.hasOwn(asObject(mappings.runtime) ?? {}, field) && plainAggregationTypes.has(String(mapping.type))
            && mapping.fields === undefined && !isNestedField(mappings, field) && sourceFieldPath(mappings, field) === field
            ? mapping : null;
          fields.set(field, plain);
        }
        if (plain !== null && (plain.type !== "keyword" || document.docValues === undefined)) {
          const value = fieldValue(document.source, field);
          return plain.type === "date" ? dateSourceValue(value, plain.format) : value;
        }
      }
      // Nested objects are documents of their own, so their fields have no value in the document around them.
      if (mappings && !aggregationExecutionScope.nestedScopes.has(document) && isNestedField(mappings, field)) return [];
      const mapping = fieldMapping(mappings, field);
      const useDecodedDocValues = !aggregationDocumentsWithRuntimeSource.has(document)
        && !aggregationExecutionScope.nestedScopes.has(document)
        && document.docValues !== undefined
        && mapping?.type === "keyword"
        && mapping.doc_values !== false
        && !Object.hasOwn(asObject(mappings?.runtime) ?? {}, field);
      if (useDecodedDocValues) {
        const docValuePath = docValueFieldPath(mappings, field);
        return Object.hasOwn(document.docValues!, docValuePath) ? document.docValues![docValuePath] : [];
      }
      const indexName = aggregationIndexForDocument(document, aggregationExecutionScope);
      const settings = indexName ? aggregationExecutionScope.settingsByIndex?.get(indexName) : undefined;
      return mappedSourceFieldValue(document.source, mappings, field, settings);
    };
    result.aggregations = runAggregations(aggregationDefinitions, aggregationDocuments, allDocuments(), {
      now: searchNow,
      ...(storedScripts ? { storedScripts } : {}),
      ...(resolveGeoShape ? { resolveGeoShape } : {}),
    }, resolveAggregationFieldValue, includeShardAggregationState, aggregationExecutionScope);
  }
  return result;
}

export function scoreQuery(
  source: DocumentSource,
  id: string,
  query: unknown,
  mappings?: Record<string, unknown>,
  context: SynonymAnalysisContext = { ...(mappings ? { mappings } : {}) },
): number {
  const document = indexedDocument({ id, source, version: 1, seqNo: 0, primaryTerm: 1, indexedAt: "" }, mappings, context.settings);
  const result = matchClause(query, document, [document], undefined, mappings, context);
  return result.matched ? result.score : 0;
}

export function matchesQuery(
  source: DocumentSource,
  id: string,
  query: unknown,
  documents: StoredDocument[],
  mappings?: Record<string, unknown>,
  context: SynonymAnalysisContext = { ...(mappings ? { mappings } : {}) },
): boolean {
  const currentDocument = documents.find((document) => document.id === id && document.source === source)
    ?? { id, source, version: 1, seqNo: 0, primaryTerm: 1, indexedAt: "" };
  return matchClause(query, currentDocument, documents, undefined, mappings, context).matched;
}

export function matchesStoredQuery(
  document: StoredDocument,
  query: unknown,
  documents: StoredDocument[],
  mappings?: Record<string, unknown>,
  context: SynonymAnalysisContext = { ...(mappings ? { mappings } : {}) },
): boolean {
  return matchClause(query, indexedDocument(document, mappings, context.settings),
    indexedDocumentList(documents, mappings, context.settings), undefined, mappings, context).matched;
}

export function aggregateDocuments(
  definitions: Record<string, unknown>,
  documents: StoredDocument[],
  documentContext: AggregationDocumentContext = {},
): Record<string, unknown> {
  const executionScope: AggregationExecutionScope = {
    nestedScopes: new WeakMap<StoredDocument, NestedAggregationDocumentScope>(),
    nestedDocumentsByRoot: new WeakMap<StoredDocument, Map<string, StoredDocument>>(),
    ...documentContext,
  };
  return runAggregations(
    definitions,
    documents,
    documents,
    documentContext.storedScripts === undefined ? {} : { storedScripts: documentContext.storedScripts },
    undefined,
    false,
    executionScope,
  );
}
