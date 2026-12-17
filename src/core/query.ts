import { isIP } from "node:net";
import type { DocumentSource, MlTrainedModelRecord, NestedSearchHitIdentity, SearchIndexState, SearchHit, SearchInnerHits, SearchRequest, SearchResult, StoredDocument, StoredScriptDefinition, VectorIndexSegment } from "./types.js";
import { ApiError, badRequest, notFound } from "./errors.js";
import { inferMlTrainedModel } from "./ml-trained-model.js";
import { formatJavaDate } from "./esql.js";
import { intervalsQueryScore, spanQueryScore } from "./intervals.js";
import { evaluateParentJoinQuery, parentJoinChildrenForAggregation } from "./parent-join.js";
import { indexedTokenVariants, queryTokenVariants, type SearchIndexAnalysisContext, type SynonymAnalysisContext } from "./analysis.js";
import { executePainlessScript, validatePainlessScript, type PainlessExecutionContext } from "./painless.js";
import { safePathSegments, setSafePathValue } from "./safe-path.js";
import { runSuggesters } from "./suggest.js";
import { renderSearchTemplateSource } from "./templates.js";
import { geoDistanceMeters, parseDistanceMeters, parseGeoPoints, pointInPolygon, type GeoPoint } from "./geo.js";
import { geoShapeFieldCandidates, geoShapeFromPoints, indexedGeoShape, matchesGeoShapeRelation, parseGeoShape, type GeoShapeGeometry, type GeoShapeRelation } from "./geo-shape.js";
import {
  floatToBfloat16Bits,
  isUnitVector,
  isHnswIndexType,
  numericVector,
  searchDiskBbqVectorField,
  searchHnswVectorField,
  searchScalarQuantizedFlatVectorField,
  storedDenseVector,
  vectorSquaredMagnitude,
  vectorSimilarity,
  type VectorScore,
} from "./vector-index.js";
import { compileQueryLuceneRegex } from "./lucene-regex.js";
import {
  averageFieldLength,
  documentFrequency,
  fieldLength,
  postingsForTerm,
  termFrequency,
  tokenize,
} from "./inverted-index.js";

export { vectorSimilarity, type VectorScore } from "./vector-index.js";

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
  runtimeSource?: DocumentSource;
  score: number;
  sortValues: unknown[];
  inner_hits?: Record<string, SearchInnerHits>;
  fields?: Record<string, unknown[]>;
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
      const target = merged[field] ?? (merged[field] = []);
      for (const value of values) {
        if (!target.some((current) => JSON.stringify(current) === JSON.stringify(value))) target.push(value);
      }
    }
  }
  return Object.keys(merged).length > 0 ? merged : undefined;
}

function fieldValue(source: DocumentSource, path: string): unknown {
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

function flatten(value: unknown): unknown[] {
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

function compareValues(left: unknown, right: unknown): number {
  if (left === right) return 0;
  if (left === undefined || left === null) return -1;
  if (right === undefined || right === null) return 1;
  if (typeof left === "number" && typeof right === "number") return left - right;
  const leftString = String(left);
  const rightString = String(right);
  const isoDate = /^\d{4}-\d{2}-\d{2}(?:[Tt ][0-9]{2}:[0-9]{2}(?::[0-9]{2}(?:\.[0-9]+)?)?(?:[Zz]|[+-][0-9]{2}:?[0-9]{2})?)?$/;
  if (isoDate.test(leftString) && isoDate.test(rightString)) {
    const leftDate = Date.parse(leftString);
    const rightDate = Date.parse(rightString);
    if (Number.isFinite(leftDate) && Number.isFinite(rightDate)) return leftDate - rightDate;
  }
  return leftString.localeCompare(rightString);
}

function compareMappedValues(left: unknown, right: unknown, mapping: Record<string, unknown> | undefined, now = Date.now()): number {
  if (mapping?.type === "date" || mapping?.type === "date_nanos") {
    return parseDateMathOrigin(left, now) - parseDateMathOrigin(right, now);
  }
  if (["byte", "short", "integer", "long", "unsigned_long", "half_float", "float", "double", "scaled_float"].includes(String(mapping?.type))) {
    const leftNumber = Number(left);
    const rightNumber = Number(right);
    if (Number.isFinite(leftNumber) && Number.isFinite(rightNumber)) return leftNumber - rightNumber;
  }
  return compareValues(left, right);
}

function termScore(field: string, term: string, document: StoredDocument, allDocuments: StoredDocument[], invertedIndex?: SearchIndexState["invertedIndex"]): number {
  const indexedField = invertedIndex?.fields.get(field);
  const indexedDocument = indexedField?.documents.get(document.id);
  const documentTokens = indexedField ? [] : flatten(fieldValue(document.source, field)).flatMap(tokens);
  const frequency = indexedField ? termFrequency(invertedIndex, field, term, document.id) : documentTokens.filter((token) => token === term).length;
  if (frequency === 0) return 0;
  const docFrequency = indexedField
    ? documentFrequency(invertedIndex, field, term) ?? 0
    : allDocuments.reduce((count, candidate) => count + (flatten(fieldValue(candidate.source, field)).flatMap(tokens).includes(term) ? 1 : 0), 0);
  const documentCount = indexedField?.documents.size ?? allDocuments.length;
  const averageLength = indexedField
    ? averageFieldLength(invertedIndex, field) ?? 1
    : allDocuments.length === 0
      ? 1
      : allDocuments.reduce((sum, candidate) => sum + flatten(fieldValue(candidate.source, field)).flatMap(tokens).length, 0) / allDocuments.length;
  const length = indexedDocument?.length ?? documentTokens.length;
  const inverseDocumentFrequency = Math.log(1 + (documentCount - docFrequency + 0.5) / (docFrequency + 0.5));
  const k1 = 1.2;
  const b = 0.75;
  const normalization = k1 * (1 - b + b * length / Math.max(averageLength, 1));
  return inverseDocumentFrequency * (frequency * (k1 + 1)) / (frequency + normalization);
}

function phraseMatches(actual: string[], query: string[], slop = 0): boolean {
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

function phrasePrefixMatches(actual: string[], query: string[], slop = 0): boolean {
  if (query.length === 0) return false;
  const prefix = query.at(-1)!;
  if (query.length === 1) return actual.some((term) => term.startsWith(prefix));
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
      if (actual[next]?.startsWith(prefix) && distance + next - position - 1 <= slop) return true;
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

function minimumShouldMatch(count: number, value: unknown, fallback: number, minimum = 0): number {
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

function editDistance(left: string, right: string, maximum: number): number {
  if (Math.abs(left.length - right.length) > maximum) return maximum + 1;
  let previous = Array.from({ length: right.length + 1 }, (_, index) => index);
  for (let leftIndex = 1; leftIndex <= left.length; leftIndex += 1) {
    const current = [leftIndex];
    let rowMinimum = current[0]!;
    for (let rightIndex = 1; rightIndex <= right.length; rightIndex += 1) {
      const cost = left[leftIndex - 1] === right[rightIndex - 1] ? 0 : 1;
      const distance = Math.min(
        current[rightIndex - 1]! + 1,
        previous[rightIndex]! + 1,
        previous[rightIndex - 1]! + cost,
      );
      current[rightIndex] = distance;
      rowMinimum = Math.min(rowMinimum, distance);
    }
    if (rowMinimum > maximum) return maximum + 1;
    previous = current;
  }
  return previous[right.length]!;
}

function fuzzyDistance(value: unknown, term: string): number {
  if (typeof value === "number" && Number.isFinite(Number(term))) return String(value) === term ? 0 : 3;
  const option = String(value ?? "AUTO").toUpperCase();
  if (option === "AUTO") return term.length <= 2 ? 0 : term.length <= 5 ? 1 : 2;
  const parsed = Number(option);
  return Number.isFinite(parsed) ? Math.max(0, Math.min(2, Math.floor(parsed))) : 2;
}

function queryFieldEntries(value: unknown): Array<{ field: string; boost: number }> {
  const options = asObject(value) ?? {};
  const fields = Array.isArray(options.fields) ? options.fields.map(String) : [];
  return fields.map((entry) => {
    const match = /^(.*?)(?:\^(\d+(?:\.\d+)?))?$/.exec(entry)!;
    return { field: match[1]!, boost: Number(match[2] ?? 1) };
  });
}

function globMatches(pattern: string, value: string, caseInsensitive = false): boolean {
  if (pattern.length > 512) throw badRequest("wildcard patterns must not exceed [512] characters");
  if (caseInsensitive) {
    pattern = pattern.toLocaleLowerCase();
    value = value.toLocaleLowerCase();
  }
  const patternCharacters: Array<{ kind: "literal" | "star" | "any"; value?: string }> = [];
  const rawPatternCharacters = Array.from(pattern);
  for (let index = 0; index < rawPatternCharacters.length; index += 1) {
    const character = rawPatternCharacters[index]!;
    const next = rawPatternCharacters[index + 1];
    if (character === "\\" && next !== undefined && ["*", "?", "\\"].includes(next)) {
      patternCharacters.push({ kind: "literal", value: next });
      index += 1;
    } else if (character === "*") patternCharacters.push({ kind: "star" });
    else if (character === "?") patternCharacters.push({ kind: "any" });
    else patternCharacters.push({ kind: "literal", value: character });
  }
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

function parseQueryString(query: unknown, options: Record<string, unknown>): unknown {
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
      if (name === "exists") {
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

function simpleQueryStringFlags(value: unknown): Set<string> {
  const all = new Set<string>(simpleQueryStringFlagNames);
  if (value === undefined || value === null || value === "") return all;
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
    flags.add(flag);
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

function parseSimpleQueryString(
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

function retainTopCandidates<T>(
  heap: T[],
  candidate: T,
  maximum: number,
  compare: (left: T, right: T) => number,
): void {
  if (maximum < 1) return;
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
  if (compare(candidate, heap[0]!) >= 0) return;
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

function analyzedDocumentTokens(source: DocumentSource, field: string, context: SynonymAnalysisContext): string[] {
  return flatten(fieldValue(source, field)).flatMap((value) =>
    indexedTokenVariants(String(value ?? ""), field, context).flat());
}

function fieldMapping(
  mappings: Record<string, unknown> | undefined,
  path: string,
  aliases = new Set<string>(),
): Record<string, unknown> | undefined {
  if (!mappings) return undefined;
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
    return fieldMapping(mappings, mapping.path, aliases);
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
  if (["byte", "short", "integer", "long", "unsigned_long"].includes(type)) {
    const parsed = matchIntegerValue(value);
    if (parsed === undefined) return undefined;
    const bounds: Record<string, [bigint, bigint]> = {
      byte: [-128n, 127n],
      short: [-32_768n, 32_767n],
      integer: [-2_147_483_648n, 2_147_483_647n],
      long: [-9_223_372_036_854_775_808n, 9_223_372_036_854_775_807n],
      unsigned_long: [0n, 18_446_744_073_709_551_615n],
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
): boolean | undefined {
  const type = String(fieldMapping(mappings, field)?.type ?? "");
  if (![
    "byte", "short", "integer", "long", "unsigned_long", "half_float", "float", "double", "scaled_float",
    "date", "date_nanos", "boolean", "ip", "version",
  ].includes(type)) return undefined;
  if (options?.lenient !== undefined && typeof options.lenient !== "boolean") {
    throw badRequest("match query [lenient] must be a boolean");
  }
  const expected = matchScalarValue(queryValue, type, now);
  if (expected === undefined) {
    if (options?.lenient === true) return false;
    throw badRequest(`match query value [${String(queryValue)}] cannot be parsed for field [${field}] of type [${type}]`);
  }
  const sourceField = sourceFieldPath(mappings, field);
  return flatten(fieldValue(source, sourceField)).some((value) => matchScalarValue(value, type, now) === expected);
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

function sourceFieldPath(mappings: Record<string, unknown> | undefined, path: string, aliases = new Set<string>()): string {
  if (!mappings || Object.hasOwn(asObject(mappings.runtime) ?? {}, path)) return path;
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
    return sourceFieldPath(mappings, mapping.path, aliases);
  }
  return usedMultiField ? sourceSegments.join(".") : path;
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

function mappedFieldNames(mappings: Record<string, unknown> | undefined, prefix = ""): string[] {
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
): unknown {
  const script = painlessScriptInput(raw, context);
  return executePainlessScript(script.source, {
    context: scriptContext,
    params: { ...script.params, ...extraParams },
    document: document.source,
    source: document.source,
    dateFields: mappedDateFields(context.mappings),
    score,
  });
}

function runtimeScriptContext(type: unknown): PainlessExecutionContext {
  if (type === "boolean") return "boolean_field";
  if (type === "date" || type === "date_nanos") return "date_field";
  if (["double", "float", "half_float", "scaled_float"].includes(String(type))) return "double_field";
  if (["long", "integer", "short", "byte"].includes(String(type))) return "long_field";
  if (["keyword", "constant_keyword", "wildcard"].includes(String(type))) return "keyword_field";
  if (type === "ip") return "ip_field";
  if (type === "geo_point") return "geo_point_field";
  if (type === "composite") return "composite_field";
  throw badRequest(`runtime field type [${String(type)}] is not supported`);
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
  for (const [name, rawDefinition] of Object.entries(runtimeMappings)) {
    const definition = asObject(rawDefinition);
    if (!definition) throw badRequest(`runtime mapping [${name}] must be an object`);
    if (definition.script === undefined) continue;
    const scriptContext = runtimeScriptContext(definition.type);
    const result = runQueryScript(
      definition.script,
      scriptContext,
      { ...document, source },
      { ...context, mappings },
    );
    if (result === undefined || result === null || Array.isArray(result) && result.length === 0) continue;
    setRuntimeFieldValue(source, name, result);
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
    const diskBbqIndex = diskBbqSegments[0]?.fieldIndex;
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
    const quantizedHnsw = hnswSegments.some(({ fieldIndex }) => fieldIndex.quantizationBits > 0);
    const rescoreOversample = explicitRescore?.oversample === undefined
      ? useDiskBbq
        ? diskBbqIndex?.rescoreOversample ?? Number(mappingRescore?.oversample ?? 0)
        : mappingRescore?.oversample === undefined ? indexType === "bbq_hnsw" ? 3 : 0 : Number(mappingRescore.oversample)
      : Number(explicitRescore.oversample);
    const rescoreEnabled = (quantizedHnsw || useDiskBbq) && rescoreOversample > 0;
    const searchNumCandidates = rescoreEnabled
      ? Math.min(10_000, Math.max(requestedNumCandidates, Math.ceil(k * rescoreOversample)))
      : requestedNumCandidates;
    const rescoreWindow = rescoreEnabled
      ? Math.min(searchNumCandidates, Math.max(k, Math.ceil(k * rescoreOversample)))
      : k;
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
        for (const { fieldIndex: segmentIndex, isEligibleDocument } of diskBbqSegments) {
          for (const candidate of searchDiskBbqVectorField(
            segmentIndex,
            configuration.queryVector as number[],
            searchNumCandidates,
            k,
            visitPercentage,
            isEligibleDocument,
          )) {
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
  else timestamp = Date.parse(base);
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
  const timestamp = /^-?\d{10,}$/.test(value) ? Number(value) : Date.parse(value);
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

const geoShapeQueryPlanCache = new WeakMap<
  SynonymAnalysisContext,
  WeakMap<object, WeakMap<object, Map<string, GeoShapeQueryPlan>>>
>();

function geoShapeQueryPlan(
  body: unknown,
  field: string,
  fieldOptions: Record<string, unknown>,
  rawValue: unknown,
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
    const plan = geoShapeQueryPlan(body, field, fieldOptions, rawValue, mappings, context, invertedIndex);
    const indexedEntry = context.geoShapeIndexEnabled === false ? undefined : indexedGeoShape(invertedIndex?.geoShapeFields, field, document.id);
    let indexedShape = indexedEntry?.source === document.source ? indexedEntry.shape : undefined;
    if (!indexedShape) {
      try {
        indexedShape = documentGeoShape(document, field, mapping);
      } catch (error) {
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
  if (fields.length === 0) throw badRequest("geo_distance query requires a geo_point field and origin");
  const ignoreUnmapped = options.ignore_unmapped === true;
  const origins = fields.flatMap(([, value]) => parseQueryGeoPoints(value, options.validation_method));
  if (origins.length === 0) return { matched: false, score: 0 };
  for (const [field] of fields) {
    const mapping = requireGeoPointMapping(mappings, field, ignoreUnmapped);
    if (!mapping && mappings) continue;
    const points = documentGeoPoints(document, field, mapping);
    if (points.some((point) => origins.some((origin) => geoDistanceMeters(point, origin, distanceType) <= radius))) {
      return { matched: true, score: Number(options.boost ?? 1) };
    }
  }
  return { matched: false, score: 0 };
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
    const mapping = requireGeoPointMapping(mappings, field, ignoreUnmapped);
    if (!mapping && mappings) continue;
    const box = geoBoundingBox(rawBox, options.validation_method);
    if (documentGeoPoints(document, field, mapping).some((point) => pointWithinBox(point, box))) {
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

function nestedDocuments(documents: StoredDocument[], path: string): StoredDocument[] {
  return documents.flatMap((parent) => flatten(fieldValue(parent.source, path)).flatMap((value) => {
    const object = asObject(value);
    return object ? [{ ...parent, source: nestedSource(path, object) }] : [];
  }));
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
    source: structuredClone(value),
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
    const result = matchClause(options.query, child, nested, undefined, mappings, context);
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
  const mappedAnalyzer = input.source
    ? mapping?.analyzer ?? mapping?.normalizer
    : mapping?.search_analyzer ?? mapping?.analyzer ?? mapping?.normalizer;
  const analyzer = input.perFieldAnalyzer?.[field]
    ?? (input.text !== undefined ? options.analyzer : undefined)
    ?? mappedAnalyzer
    ?? options.analyzer
    ?? (mapping?.type === "keyword" ? "keyword" : "standard");
  if (analyzer !== undefined && typeof analyzer !== "string") throw badRequest("more_like_this [analyzer] must be a string");
  const tokenOptions = analyzer === undefined ? {} : { analyzer };
  return queryTokenVariants(text, field, tokenOptions, resolvedAnalysisContext(sourceContext, sourceMappings))[0] ?? [];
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
    return Number(runQueryScript(options.script, "score", document, context, queryScore));
  }
  if (entry.name === "field_value_factor") {
    const fieldOptions = asObject(entry.definition) ?? {};
    const unsupported = Object.keys(fieldOptions).find((name) => !["field", "factor", "modifier", "missing"].includes(name));
    if (unsupported) throw badRequest(`field_value_factor does not support [${unsupported}]`);
    if (typeof fieldOptions.field !== "string" || fieldOptions.field.length === 0) throw badRequest("field_value_factor requires a [field]");
    const field = fieldOptions.field;
    const mapping = fieldMapping(mappings, field);
    const numericTypes = new Set(["byte", "short", "integer", "long", "unsigned_long", "half_float", "float", "double", "scaled_float"]);
    if (mapping && !numericTypes.has(String(mapping.type))) throw badRequest(`field_value_factor field [${field}] must be numeric`);
    if (!mapping && fieldOptions.missing === undefined) throw badRequest(`field_value_factor field [${field}] is not mapped and no [missing] value was provided`);
    const values = flatten(fieldValue(document.source, sourceFieldPath(mappings, field)))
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
    const numericTypes = new Set(["byte", "short", "integer", "long", "unsigned_long", "half_float", "float", "double", "scaled_float"]);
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
    const rawValue = fieldValue(document.source, sourceFieldPath(mappings, field));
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
      return {
        kind: "field_values" as const,
        field: sourceFieldPath(mappings, field),
        values,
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
      if (name === "match" && options?.fuzziness !== undefined) return ALWAYS_PERCOLATOR_CANDIDATE;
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

function matchClause(
  query: unknown,
  document: StoredDocument,
  allDocuments: StoredDocument[],
  invertedIndex?: SearchIndexState["invertedIndex"],
  mappings?: Record<string, unknown>,
  context: SynonymAnalysisContext = { ...(mappings ? { mappings } : {}) },
): MatchResult {
  const object = asObject(query);
  if (!object) return { matched: true, score: 1 };
  const clauses = Object.entries(object);
  if (clauses.length === 0) return { matched: true, score: 1 };

  for (const [name, body] of clauses) {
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
        if (candidateDocuments && allDocuments.includes(document) && !candidateDocuments.has(document)) continue;
        for (const storedQuery of storedQueries) {
          const result = matchClause(storedQuery, percolatedDocument, [percolatedDocument], undefined, mappings, context);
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
      const score = runQueryScript(options.script, "score", document, context, inner.score);
      const boostedScore = Number(score) * Number(options.boost ?? 1);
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
          source: related.source,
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
        const wantedValues = name === "terms" && Array.isArray(wanted) ? flatten(wanted) : [wanted];
        if (name === "terms") {
          const maximum = termsQueryMaximum(context);
          if (wantedValues.length > maximum) {
            throw badRequest(`terms query contains [${wantedValues.length}] terms, exceeding [index.max_terms_count] [${maximum}]`);
          }
        }
        const mapping = fieldMapping(mappings, field);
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
        const actualValues = flatten(fieldValue(document.source, sourceField));
        const caseInsensitive = options?.case_insensitive === true;
        const matched = mapping?.type === "text"
          ? (() => {
            const indexedTerms = invertedIndex?.fields.get(field)?.documents.get(document.id)?.terms;
            const actualTerms = indexedTerms ? [...indexedTerms.keys()] : analyzedDocumentTokens(document.source, sourceField, context);
            return actualTerms.some((actual) => wantedValues.some((value) => caseInsensitive
              ? actual.toLocaleLowerCase() === String(value ?? "").toLocaleLowerCase()
              : actual === String(value ?? "")));
          })()
          : actualValues.some((actual) => wantedValues.some((value) => caseInsensitive && typeof actual === "string" && typeof value === "string"
            ? actual.toLowerCase() === value.toLowerCase()
            : valuesEqual(actual, value)));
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
      const actualValues = flatten(fieldValue(document.source, field));
      const matches = uniqueTerms.filter((term) => actualValues.some((actual) => valuesEqual(actual, term))).length;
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
          ? matchScalarField(queryText, field, options, document.source, mappings, context.now ?? Date.now())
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
          const matchedTokens = queryTokens.filter((token) => {
            const distance = name === "match" && options?.fuzziness !== undefined ? fuzzyDistance(options.fuzziness, token) : 0;
            if (distance === 0) return actualTokens.includes(token);
            const prefixLength = Math.max(0, Math.floor(Number(options?.prefix_length ?? 0)));
            return actualTokens.some((actual) => actual.slice(0, prefixLength) === token.slice(0, prefixLength)
              && editDistance(actual, token, distance) <= distance);
          });
          const minimum = minimumShouldMatch(queryTokens.length, options?.minimum_should_match, operator === "and" ? queryTokens.length : 1, 1);
          const prefix = queryTokens.at(-1)!;
          const prefixMatches = prefixMode ? actualTokens.filter((token) => token.startsWith(prefix)) : [];
          const prefixCount = prefixMatches.length > 0 ? 1 : 0;
          const matched = name === "match_phrase"
            ? phraseMatches(actualTokens, queryTokens, Number(options?.slop ?? 0))
            : name === "match_phrase_prefix"
              ? phrasePrefixMatches(actualTokens, queryTokens, Number(options?.slop ?? 0))
            : name === "match_bool_prefix"
              ? matchedTokens.filter((token) => token !== prefix).length + prefixCount >= minimum
              : matchedTokens.length >= minimum;
          if (!matched) continue;
          anyMatch = true;
          const queryTerms = prefixMode ? queryTokens.slice(0, -1) : queryTokens;
          const exactScore = queryTerms.reduce((sum, term) => sum + termScore(field, term, document, allDocuments, invertedIndex), 0);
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
      const type = String(options.type ?? "best_fields");
      const operator = String(options.operator ?? "or").toLowerCase();
      const fields = queryFieldEntries(body);
      const requestedFields = fields.length > 0
        ? fields
        : (options.default_field ? [{ field: String(options.default_field), boost: 1 }] : sourceFieldNames(document.source).map((field) => ({ field, boost: 1 })));
      const expandedFields = requestedFields.flatMap(({ field, boost }) => {
        return sourceFieldNames(document.source).filter((candidate) => globMatches(field, candidate)).map((candidate) => ({ field: candidate, boost }));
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
          const matchedTokens = queryTokens.filter((term) => actualTokens.includes(term));
          const fallbackMinimum = operator === "and" ? queryTokens.length : 1;
          const minimum = minimumShouldMatch(queryTokens.length, options.minimum_should_match, fallbackMinimum, 1);
          let matched = false;
          let matchedCount = matchedTokens.length;
          if (type === "phrase") matched = phraseMatches(actualTokens, queryTokens, Number(options.slop ?? 0));
          else if (type === "phrase_prefix") matched = phrasePrefixMatches(actualTokens, queryTokens, Number(options.slop ?? 0));
          else if (type === "bool_prefix") {
            const prefix = queryTokens.at(-1)!;
            const exactCount = matchedTokens.filter((term) => term !== prefix).length;
            const prefixMatch = actualTokens.some((term) => term.startsWith(prefix));
            matchedCount = exactCount + Number(prefixMatch);
            matched = matchedCount >= minimum;
          } else matched = matchedCount >= minimum;
          if (!matched) continue;
          const score = matchedTokens.reduce((sum, term) => sum + termScore(field, term, document, allDocuments, invertedIndex), 0) * boost;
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
        const prefixLength = Math.max(0, Math.floor(Number(options?.prefix_length ?? 0)));
        const values = fieldsMatching(document.source, field).flatMap((target) => flatten(fieldValue(document.source, target)));
        const matchedTerms = values.flatMap(tokens).filter((term) =>
          term.slice(0, prefixLength) === queryTerm.slice(0, prefixLength) && editDistance(term, queryTerm, distanceLimit) <= distanceLimit
        );
        for (const term of matchedTerms) bestScore = Math.max(bestScore, termScore(field, term, document, allDocuments, invertedIndex));
        if (distanceLimit === 0 && values.some((value) => valuesEqual(value, termValue))) bestScore = Math.max(bestScore, Number(options?.boost ?? 1));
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
        const expression = compileQueryLuceneRegex(
          caseInsensitive ? pattern.toLowerCase() : pattern,
          flags,
          maximumStates,
        );
        const targetFields = /[*?]/.test(field)
          ? (mappings ? mappedFieldNames(mappings) : sourceFieldNames(document.source)).filter((target) => globMatches(field, target))
          : [field];
        const values = targetFields.flatMap((target) => {
          const mapping = fieldMapping(mappings, target);
          const sourceValues = flatten(fieldValue(document.source, sourceFieldPath(mappings, target)))
            .filter((value) => value !== undefined && value !== null);
          const indexedValues = mapping?.type === "text"
            ? sourceValues.flatMap((value) => indexedTokenVariants(String(value), target, context).flat())
            : sourceValues.map(String);
          return indexedValues;
        });
        if (values.some((value) => expression.test(caseInsensitive ? value.toLowerCase() : value))) {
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
        const actual = fieldValue(document.source, sourceFieldPath(mappings, field));
        if (actual === undefined || actual === null) return { matched: false, score: 0 };
        const mapping = fieldMapping(mappings, field);
        const checks: Array<[string, (comparison: number) => boolean]> = [
          ["gt", (comparison) => comparison > 0],
          ["gte", (comparison) => comparison >= 0],
          ["lt", (comparison) => comparison < 0],
          ["lte", (comparison) => comparison <= 0],
        ];
        for (const [bound, accepts] of checks) {
          if (Object.hasOwn(options, bound) && !accepts(compareMappedValues(actual, options[bound], mapping, context.now))) return { matched: false, score: 0 };
        }
      }
      return { matched: true, score: 1 };
    }
    if (name === "exists") {
      const field = String(asObject(body)?.field ?? "");
      if (fieldMapping(mappings, field)?.type === "semantic") {
        throw badRequest(`semantic field [${field}] does not support [exists] queries`);
      }
      const value = fieldValue(document.source, field);
      return { matched: flatten(value).some((entry) => entry !== undefined && entry !== null), score: 1 };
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
        const values = targetFields.flatMap((target) => {
          const mapping = fieldMapping(mappings, target);
          const sourceField = sourceFieldPath(mappings, target);
          const sourceValues = flatten(fieldValue(document.source, sourceField));
          const indexedValues = name === "prefix" && mapping?.type === "text"
            ? sourceValues.flatMap((value) => indexedTokenVariants(String(value ?? ""), target, context).flat())
            : sourceValues;
          return indexedValues.map((value) => String(value ?? ""));
        });
        if (name === "prefix") {
          if (!values.some((value) => options?.case_insensitive === true
            ? value.toLowerCase().startsWith(pattern.toLowerCase())
            : value.startsWith(pattern))) return { matched: false, score: 0 };
        } else {
          if (!values.some((value) => globMatches(pattern, value, options?.case_insensitive === true))) return { matched: false, score: 0 };
        }
      }
      return { matched: true, score: 1 };
    }
    if (name === "ids") {
      const ids = asObject(body)?.values;
      return { matched: Array.isArray(ids) && ids.includes(document.id), score: 1 };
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
  }
  return { matched: false, score: 0 };
}

function toClauses(value: unknown): unknown[] {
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

function valueCandidates(index: SearchIndexState, field: string, expected: unknown): Set<string> {
  const result = new Set<string>();
  for (const [encoded, ids] of index.invertedIndex.fields.get(field)?.exactPostings ?? []) {
    let actual: unknown;
    try { actual = JSON.parse(encoded) as unknown; } catch { continue; }
    if (valuesEqual(actual, expected)) for (const id of ids) result.add(id);
  }
  return result;
}

function candidateIds(query: unknown, index: SearchIndexState, defaultK = 10): Set<string> | undefined {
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
    const terms = options?.terms;
    if (!Array.isArray(terms) || options?.minimum_should_match_field !== undefined
      || options?.minimum_should_match_script !== undefined) return undefined;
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
    return new Set(index.invertedIndex.fields.get(field)?.documents.keys() ?? []);
  }
  if (name === "prefix" || name === "wildcard") {
    const fields = asObject(body);
    if (!fields) return undefined;
    let result: Set<string> | undefined;
    for (const [field, rawPattern] of Object.entries(fields)) {
      const options = asObject(rawPattern);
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
      if (sourceFieldPath(index.metadata.mappings, field) !== field) return undefined;
      const matches: Set<string>[] = [];
      for (const [encoded, ids] of index.invertedIndex.fields.get(field)?.exactPostings ?? []) {
        let value: unknown;
        try { value = JSON.parse(encoded) as unknown; } catch { continue; }
        const checks: Array<[string, (comparison: number) => boolean]> = [
          ["gt", (comparison) => comparison > 0],
          ["gte", (comparison) => comparison >= 0],
          ["lt", (comparison) => comparison < 0],
          ["lte", (comparison) => comparison <= 0],
        ];
        if (value !== undefined && value !== null && checks.every(([bound, accepts]) => !Object.hasOwn(bounds, bound) || accepts(compareMappedValues(value, bounds[bound], mapping)))) {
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
    return mapping.type === "dense_vector" || mapping.type === "sparse_vector" ? [path] : vectorFieldNames(mapping, path);
  });
}

function removeField(source: DocumentSource, path: string): void {
  const segments = path.split(".");
  let current: Record<string, unknown> = source;
  for (const segment of segments.slice(0, -1)) {
    const child = asObject(current[segment]);
    if (!child) return;
    current = child;
  }
  delete current[segments.at(-1)!];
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

function formattedDateFieldValue(value: unknown, format: string): unknown {
  let timestamp: number;
  if (value instanceof Date) timestamp = value.getTime();
  else if (typeof value === "number") timestamp = value;
  else if (typeof value === "string") {
    timestamp = /^-?\d+(?:\.\d+)?$/.test(value) ? Number(value) : Date.parse(value);
  } else return value;
  if (!Number.isFinite(timestamp)) return value;
  return formatJavaDate(new Date(timestamp), format, "Search API");
}

function fieldsForHit(
  source: DocumentSource,
  fieldsSelector: unknown,
  docValueSelector: unknown,
  mappings?: Record<string, unknown>,
  docValues?: Record<string, string[]>,
  inferenceFields?: StoredDocument["inferenceFields"],
): Record<string, unknown[]> | undefined {
  const selectors = [
    ...requestedFields(fieldsSelector).map((selector) => ({ ...selector, docValueField: false })),
    ...requestedFields(docValueSelector).map((selector) => ({ ...selector, docValueField: true })),
  ];
  if (selectors.length === 0) return undefined;
  const available = new Set([...sourceFieldNames(source), ...mappedFieldNames(mappings)]);
  const result: Record<string, unknown[]> = {};
  for (const selector of selectors) {
    const matchedFields = [...available].filter((field) => globMatches(selector.field, field));
    for (const field of matchedFields) {
      const mapping = fieldMapping(mappings, field);
      const useDecodedDocValues = selector.docValueField
        && docValues !== undefined
        && mapping?.type === "keyword"
        && mapping.doc_values !== false
        && !Object.hasOwn(asObject(mappings?.runtime) ?? {}, field);
      const docValuePath = docValueFieldPath(mappings, field);
      const value = useDecodedDocValues
        ? Object.hasOwn(docValues, docValuePath) ? docValues[docValuePath] : []
        : fieldValue(source, sourceFieldPath(mappings, field));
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
      } else {
        const values = flatten(value).filter((entry) => entry !== undefined && entry !== null);
        result[field] = values.map((entry) => mapping && (mapping.type === "date" || mapping.type === "date_nanos") && selector.format
          ? formattedDateFieldValue(entry, selector.format)
          : structuredClone(entry));
      }
    }
  }
  return Object.keys(result).length > 0 ? result : undefined;
}

export function sourceForHit(
  source: DocumentSource,
  selector: SearchRequest["_source"],
  mappings?: Record<string, unknown>,
  excludeVectorsByDefault = true,
  inferenceFields?: StoredDocument["inferenceFields"],
): DocumentSource | undefined {
  if (selector === false) return undefined;
  let includes: string[] = [];
  let excludes: string[] = [];
  if (typeof selector === "string") includes = [selector];
  else if (Array.isArray(selector)) includes = selector;
  else if (selector !== null && typeof selector === "object") {
    includes = selector.includes ?? [];
    excludes = selector.excludes ?? [];
  }
  let result: DocumentSource = includes.length === 0 ? structuredClone(source) : {};
  for (const path of includes) {
    const value = fieldValue(source, path);
    if (value === undefined) continue;
    setSafePathValue(result, path, value, { cloneValue: structuredClone });
  }
  for (const path of excludes) {
    const segments = path.split(".");
    let target: Record<string, unknown> = result;
    for (const segment of segments.slice(0, -1)) {
      const child = asObject(target[segment]);
      if (!child) break;
      target = child;
    }
    delete target[segments.at(-1)!];
  }
  const selectorObject = asObject(selector);
  const excludeVectors = selectorObject?.exclude_vectors === undefined
    ? excludeVectorsByDefault
    : selectorObject.exclude_vectors === true;
  if (excludeVectors) for (const field of vectorFieldNames(mappings)) removeField(result, field);
  else if (inferenceFields && Object.keys(inferenceFields).length > 0) {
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

function isMatchAllHighlightQuery(query: unknown): boolean {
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
  const ranked = queryVector === undefined || isMatchAllHighlightQuery(highlightQuery)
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
  if (queryVector !== undefined && fieldOptions.order === "score" && !isMatchAllHighlightQuery(highlightQuery)) {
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
      }, undefined, mappings)),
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
    if (candidate.nested) hit._nested = candidate.nested;
    else if (candidate.document.routing !== undefined) hit._routing = candidate.document.routing;
    const source = sourceForHit(candidate.source, definition._source === undefined ? true : definition._source as SearchRequest["_source"], mappings);
    if (source !== undefined) hit._source = source;
    const fields = fieldsForHit(candidate.querySource, definition.fields, definition.docvalue_fields, mappings);
    if (fields) hit.fields = fields;
    const highlight = highlightForHit(candidate.querySource, query, definition.highlight);
    if (highlight) hit.highlight = highlight;
    if (definition.version === true) hit._version = candidate.document.version;
    if (definition.seq_no_primary_term === true) {
      hit._seq_no = candidate.document.seqNo;
      hit._primary_term = candidate.document.primaryTerm;
    }
    if (definition.sort !== undefined) hit.sort = searchCandidate.sortValues;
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
      };
    });
  });
}

function uniqueValues(values: unknown[]): unknown[] {
  const seen = new Set<string>();
  return values.filter((value) => {
    const key = JSON.stringify(value);
    if (seen.has(key)) return false;
    seen.add(key);
    return true;
  });
}

type AggregationFieldValueResolver = (document: StoredDocument, field: string) => unknown;

interface NestedAggregationDocumentScope {
  root: StoredDocument;
  path: string;
  identity: NestedSearchHitIdentity;
  source: DocumentSource;
  ancestors: Map<string, StoredDocument>;
  mappings?: Record<string, unknown>;
}

interface AggregationExecutionScope {
  nestedScopes: WeakMap<StoredDocument, NestedAggregationDocumentScope>;
  nestedDocumentsByRoot: WeakMap<StoredDocument, Map<string, StoredDocument>>;
  mappingsByDocument?: WeakMap<object, Record<string, unknown>>;
  indexByDocument?: WeakMap<StoredDocument, string>;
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

function aggregationIndexForDocument(
  document: StoredDocument,
  executionScope: AggregationExecutionScope,
): string | undefined {
  const direct = executionScope.indexByDocument?.get(document);
  if (direct) return direct;
  const nestedScope = executionScope.nestedScopes.get(document);
  return nestedScope ? executionScope.indexByDocument?.get(nestedScope.root) : undefined;
}

function valuesForField(
  documents: StoredDocument[],
  field: string,
  resolveFieldValue: AggregationFieldValueResolver = (document, name) => fieldValue(document.source, name),
): unknown[] {
  return documents.flatMap((document) => flatten(resolveFieldValue(document, field)));
}

function numericValues(
  documents: StoredDocument[],
  field: string,
  resolveFieldValue?: AggregationFieldValueResolver,
): number[] {
  return valuesForField(documents, field, resolveFieldValue).map(Number).filter(Number.isFinite);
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
  const [aggregationName, metricName] = field.split(".", 2);
  const aggregation = asObject(bucket[aggregationName!])
    ?? asObject(asObject(bucket.childAggregations)?.[aggregationName!]);
  if (!aggregation) return undefined;
  if (metricName) return aggregation[metricName];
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
  const timestamp = /^-?\d+(?:\.\d+)?$/u.test(value) ? Number(value) : Date.parse(value);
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

function dateBucket(epoch: number, interval: string, calendar: boolean): number {
  if (!calendar || /^\d+(?:ms|s|m|h|d|w)$/.test(interval)) {
    const match = interval.match(/^(\d+)(ms|s|m|h|d|w)$/);
    const unit = match?.[2];
    const amount = Number(match?.[1] ?? 1);
    const widths: Record<string, number> = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000, w: 604_800_000 };
    const width = (widths[unit ?? "d"] ?? widths.d!) * amount;
    return Math.floor(epoch / width) * width;
  }
  const date = new Date(epoch);
  if (["month", "1M", "M"].includes(interval)) {
    date.setUTCDate(1);
    date.setUTCHours(0, 0, 0, 0);
  } else if (["year", "1y", "y"].includes(interval)) {
    date.setUTCMonth(0, 1);
    date.setUTCHours(0, 0, 0, 0);
  } else {
    date.setUTCHours(0, 0, 0, 0);
  }
  return date.getTime();
}

function nextDateBucket(epoch: number, interval: string, calendar: boolean): number {
  const fixedInterval = /^(\d+)(ms|s|m|h|d|w)$/u.exec(interval);
  if (!calendar || fixedInterval) {
    const amount = Number(fixedInterval?.[1] ?? 1);
    const widths: Record<string, number> = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000, w: 604_800_000 };
    return epoch + amount * (widths[fixedInterval?.[2] ?? "d"] ?? widths.d!);
  }
  const date = new Date(epoch);
  if (["month", "1M", "M"].includes(interval)) date.setUTCMonth(date.getUTCMonth() + 1);
  else if (["year", "1y", "y"].includes(interval)) date.setUTCFullYear(date.getUTCFullYear() + 1);
  else date.setUTCDate(date.getUTCDate() + 1);
  return date.getTime();
}

function runAggregations(
  definitions: Record<string, unknown>,
  documents: StoredDocument[],
  allDocuments: StoredDocument[] = documents,
  context: SynonymAnalysisContext = {},
  resolveFieldValue: AggregationFieldValueResolver = (document, field) => fieldValue(document.source, field),
  includeShardAggregationState = false,
  aggregationScope?: AggregationExecutionScope,
  currentNestedPath: string | null = null,
  currentBucketDocCount?: number,
  currentParentIsMultiBucket = false,
): Record<string, unknown> {
  const executionScope = aggregationScope ?? {
    nestedScopes: new WeakMap<StoredDocument, NestedAggregationDocumentScope>(),
    nestedDocumentsByRoot: new WeakMap<StoredDocument, Map<string, StoredDocument>>(),
  };
  const results: Record<string, unknown> = {};
  for (const [name, rawDefinition] of Object.entries(definitions)) {
    const definition = asObject(rawDefinition) ?? {};
    const [type, rawOptions] = Object.entries(definition).find(([key]) => !["aggs", "aggregations", "meta"].includes(key)) ?? [];
    const options = asObject(rawOptions) ?? {};
    const field = String(options.field ?? "");
    const children = asObject(definition.aggs ?? definition.aggregations);
    const withChildren = (
      base: Record<string, unknown>,
      bucketDocs: StoredDocument[],
      childNestedPath: string | null = currentNestedPath,
    ): Record<string, unknown> => ({
      ...base,
      ...(children ? runAggregations(
        children,
        bucketDocs,
        allDocuments,
        context,
        resolveFieldValue,
        includeShardAggregationState,
        executionScope,
        childNestedPath,
        typeof base.doc_count === "number" ? finiteNumber(base.doc_count) : bucketDocs.length,
        multiBucketAggregationTypes.has(type ?? ""),
      ) : {}),
    });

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
      results[name] = withChildren({ doc_count: nestedDocumentsForAggregation.size }, [...nestedDocumentsForAggregation], path);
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
      results[name] = withChildren({ doc_count: parentDocuments.size }, [...parentDocuments], targetPath);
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
      results[name] = withChildren({ doc_count: childDocuments.size }, [...childDocuments]);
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
        let combinations: unknown[][] = [[]];
        const keyTypes: Array<string | undefined> = [];
        for (const source of sources) {
          const mappingType = source.valueType ?? (source.field ? fieldMapping(mappings, source.field)?.type : undefined);
          keyTypes.push(typeof mappingType === "string" ? mappingType : undefined);
          const rawValues = source.field
            ? resolveFieldValue(document, source.field)
            : runQueryScript(source.script, source.scriptContext!, document, context);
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
          const encoded = JSON.stringify(key);
          if (documentKeys.has(encoded)) continue;
          documentKeys.add(encoded);
          const keyAsString = key.map((value, index) => {
            const source = sources[index]!;
            const type = keyTypes[index];
            if (type === "date" || type === "date_nanos") return formatMultiTermsDateKey(value, source.format, source.timeZone);
            return String(value);
          }).join("|");
          const bucket = buckets.get(encoded) ?? { key, key_as_string: keyAsString, documents: [] };
          if (!bucket.documents.includes(document)) bucket.documents.push(document);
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
            ? runAggregations(children!, bucket.documents, allDocuments, context, resolveFieldValue, includeShardAggregationState, executionScope, currentNestedPath, bucket.documents.length, true)
            : undefined,
        }))
        .sort((left, right) => compareMultiTermsBuckets(left, right, orderCriteria));
      const selected = includeShardAggregationState ? ordered : ordered.slice(0, size);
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
            ? runAggregations(children, bucket.documents, allDocuments, context, resolveFieldValue, includeShardAggregationState, executionScope, currentNestedPath, bucket.documents.length, true)
            : {})),
        })),
      };
      continue;
    }

    if (type === "terms") {
      const buckets = new Map<string, { key: unknown; documents: StoredDocument[] }>();
      for (const document of documents) {
        for (const value of uniqueValues(flatten(resolveFieldValue(document, field)))) {
          if (value === undefined || value === null) continue;
          const key = JSON.stringify(value);
          const bucket = buckets.get(key) ?? { key: value, documents: [] };
          bucket.documents.push(document);
          buckets.set(key, bucket);
        }
      }
      const minimum = includeShardAggregationState ? 0 : Number(options.min_doc_count ?? 1);
      const orderObject = asObject(options.order) ?? { _count: "desc" };
      const [orderField, orderValue] = Object.entries(orderObject)[0] ?? ["_count", "desc"];
      const direction = String(orderValue).toLowerCase() === "asc" ? 1 : -1;
      const aggregateForSort = Boolean(children) && orderField !== "_key" && orderField !== "_count";
      const ordered = [...buckets.values()]
        .filter((bucket) => bucket.documents.length >= minimum)
        .map((bucket) => ({
          ...bucket,
          childAggregations: aggregateForSort ? runAggregations(children!, bucket.documents, allDocuments, context, resolveFieldValue, includeShardAggregationState, executionScope, currentNestedPath, bucket.documents.length, true) : undefined,
        }))
        .sort((left, right) => {
          if (orderField === "_key") return compareValues(left.key, right.key) * direction;
          if (orderField === "_count") return (left.documents.length - right.documents.length) * direction;
          const leftAggregation = asObject(left.childAggregations?.[orderField]);
          const rightAggregation = asObject(right.childAggregations?.[orderField]);
          if (leftAggregation && rightAggregation && "value" in leftAggregation && "value" in rightAggregation) {
            return compareValues(leftAggregation.value, rightAggregation.value) * direction;
          }
          return compareValues(left.key, right.key);
        });
      const size = Math.max(0, Math.floor(Number(options.size ?? 10)));
      const selected = includeShardAggregationState ? ordered : ordered.slice(0, size);
      results[name] = {
        doc_count_error_upper_bound: 0,
        sum_other_doc_count: includeShardAggregationState ? 0 : ordered.slice(size).reduce((sum, bucket) => sum + bucket.documents.length, 0),
        buckets: selected.map((bucket) => ({
          key: bucket.key,
          doc_count: bucket.documents.length,
          ...(bucket.childAggregations ?? (children ? runAggregations(children, bucket.documents, allDocuments, context, resolveFieldValue, includeShardAggregationState, executionScope, currentNestedPath, bucket.documents.length, true) : {})),
        })),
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
        const values = weightedAvgNumericValues(valueSource, document, context, resolveFieldValue);
        const weights = weightedAvgNumericValues(weightSource, document, context, resolveFieldValue);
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

    if (type === "value_count") {
      results[name] = { value: valuesForField(documents, field, resolveFieldValue).filter((value) => value !== undefined && value !== null).length };
      continue;
    }
    if (["sum", "avg", "min", "max", "stats", "extended_stats"].includes(type ?? "")) {
      const values = numericValues(documents, field, resolveFieldValue);
      const stats = statsFor(values);
      if (type === "stats") results[name] = stats;
      else if (type === "sum") results[name] = { value: stats.sum };
      else if (type === "avg") results[name] = {
        value: stats.avg,
        ...(includeShardAggregationState ? { __internal_shard_aggregation_state: { sum: stats.sum, count: values.length } } : {}),
      };
      else if (type === "min") results[name] = { value: stats.min };
      else if (type === "max") results[name] = { value: stats.max };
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
    if (type === "percentiles") {
      const values = numericValues(documents, field, resolveFieldValue).sort((left, right) => left - right);
      const percents = Array.isArray(options.percents) ? options.percents.map(Number) : [1, 5, 25, 50, 75, 95, 99];
      const percentileValues = Object.fromEntries(percents.map((percent) => {
        if (values.length === 0) return [String(percent), null];
        const position = Math.max(0, Math.min(values.length - 1, (percent / 100) * (values.length - 1)));
        const lower = Math.floor(position);
        const upper = Math.ceil(position);
        return [String(percent), values[lower]! + (values[upper]! - values[lower]!) * (position - lower)];
      }));
      results[name] = {
        values: percentileValues,
        ...(includeShardAggregationState ? { __internal_shard_aggregation_state: { values } } : {}),
      };
      continue;
    }
    if (type === "range") {
      const ranges = Array.isArray(options.ranges) ? options.ranges.map(asObject).filter((item): item is Record<string, unknown> => item !== undefined) : [];
      const buckets = ranges.map((range) => {
        const selected = documents.filter((document) => flatten(resolveFieldValue(document, field)).some((value) => {
          if (value === undefined || value === null) return false;
          const above = range.from === undefined || compareValues(value, range.from) >= 0;
          const below = range.to === undefined || compareValues(value, range.to) < 0;
          return above && below;
        }));
        return withChildren({
          key: range.key ?? `${range.from ?? "*"}-${range.to ?? "*"}`,
          ...(range.from === undefined ? {} : { from: range.from }),
          ...(range.to === undefined ? {} : { to: range.to }),
          doc_count: selected.length,
        }, selected);
      });
      results[name] = options.keyed === true
        ? { buckets: Object.fromEntries(buckets.map((bucket) => [String(bucket.key), bucket])) }
        : { buckets };
      continue;
    }
    if (type === "date_range") {
      const ranges = Array.isArray(options.ranges) ? options.ranges.map(asObject).filter((item): item is Record<string, unknown> => item !== undefined) : [];
      const buckets = ranges.map((range) => {
        const bound = (value: unknown): number | undefined => {
          if (value === undefined) return undefined;
          if (typeof value === "number") return value;
          if (typeof value === "string" && /^-?\d+(?:\.\d+)?$/.test(value)) return Number(value);
          const epoch = Date.parse(String(value));
          if (!Number.isFinite(epoch)) throw badRequest(`date_range aggregation has an invalid date bound [${String(value)}]`);
          return epoch;
        };
        const from = bound(range.from);
        const to = bound(range.to);
        const selected = documents.filter((document) => flatten(resolveFieldValue(document, field)).some((value) => {
          if (value === undefined || value === null) return false;
          const epoch = typeof value === "number" ? value : Date.parse(String(value));
          return Number.isFinite(epoch) && (from === undefined || epoch >= from) && (to === undefined || epoch < to);
        }));
        return withChildren({
          key: range.key ?? `${range.from ?? "*"}-${range.to ?? "*"}`,
          ...(from === undefined ? {} : { from }),
          ...(typeof range.from === "string" && from !== undefined ? { from_as_string: range.from } : {}),
          ...(to === undefined ? {} : { to }),
          ...(typeof range.to === "string" && to !== undefined ? { to_as_string: range.to } : {}),
          doc_count: selected.length,
        }, selected);
      });
      results[name] = options.keyed === true
        ? { buckets: Object.fromEntries(buckets.map((bucket) => [String(bucket.key), bucket])) }
        : { buckets };
      continue;
    }
    if (type === "composite") {
      const sources = Array.isArray(options.sources) ? options.sources.map(asObject).filter((source): source is Record<string, unknown> => source !== undefined) : [];
      const sourceDefinitions = sources.flatMap((source) => {
        const [sourceName, rawSource] = Object.entries(source)[0] ?? [];
        const sourceObject = asObject(rawSource);
        const [sourceType, rawSourceOptions] = Object.entries(sourceObject ?? {})[0] ?? [];
        const sourceOptions = asObject(rawSourceOptions);
        return sourceName && sourceType && sourceOptions ? [{ name: sourceName, type: sourceType, options: sourceOptions }] : [];
      });
      const bucketDocuments = new Map<string, { key: Record<string, unknown>; documents: StoredDocument[] }>();
      for (const document of documents) {
        let combinations: Array<Record<string, unknown>> = [{}];
        for (const source of sourceDefinitions) {
          const values = flatten(resolveFieldValue(document, String(source.options.field ?? "")));
          let keys: unknown[];
          if (source.type === "terms") {
            keys = uniqueValues(values.filter((value) => value !== undefined && value !== null));
            if (source.options.missing_bucket === true && keys.length === 0) keys = [null];
          } else if (source.type === "histogram") {
            const interval = Number(source.options.interval);
            const offset = Number(source.options.offset ?? 0);
            keys = Number.isFinite(interval) && interval > 0
              ? uniqueValues(values.map(Number).filter(Number.isFinite).map((value) => Math.floor((value - offset) / interval) * interval + offset))
              : [];
          } else if (source.type === "date_histogram") {
            const interval = String(source.options.fixed_interval ?? source.options.calendar_interval ?? "1d");
            const calendar = source.options.fixed_interval === undefined;
            keys = uniqueValues(values.flatMap((value) => {
              const epoch = typeof value === "number" ? value : Date.parse(String(value));
              return Number.isFinite(epoch) ? [dateBucket(epoch, interval, calendar)] : [];
            }));
          } else if (source.type === "range") {
            const ranges = Array.isArray(source.options.ranges) ? source.options.ranges.map(asObject).filter((range): range is Record<string, unknown> => range !== undefined) : [];
            keys = ranges.flatMap((range) => values.some((value) => value !== undefined && value !== null
              && (range.from === undefined || compareValues(value, range.from) >= 0)
              && (range.to === undefined || compareValues(value, range.to) < 0))
              ? [range.key ?? `${range.from ?? "*"}-${range.to ?? "*"}`]
              : []);
          } else {
            throw badRequest(`composite aggregation source [${source.type}] is not supported`);
          }
          combinations = combinations.flatMap((combination) => keys.map((key) => ({ ...combination, [source.name]: key })));
          if (combinations.length === 0) break;
        }
        for (const key of combinations) {
          const encoded = JSON.stringify(key);
          const bucket = bucketDocuments.get(encoded) ?? { key, documents: [] };
          if (!bucket.documents.includes(document)) bucket.documents.push(document);
          bucketDocuments.set(encoded, bucket);
        }
      }
      const compareKeys = (left: Record<string, unknown>, right: Record<string, unknown>): number => {
        for (const source of sourceDefinitions) {
          const comparison = compareValues(left[source.name], right[source.name]);
          if (comparison !== 0) return String(source.options.order ?? "asc") === "desc" ? -comparison : comparison;
        }
        return 0;
      };
      const ordered = [...bucketDocuments.values()].sort((left, right) => compareKeys(left.key, right.key));
      const after = asObject(options.after);
      const remaining = after ? ordered.filter((bucket) => compareKeys(bucket.key, after) > 0) : ordered;
      const rawSize = Number(options.size ?? 10);
      if (!Number.isSafeInteger(rawSize) || rawSize < 0) throw badRequest("composite aggregation [size] must be a non-negative integer");
      const size = rawSize;
      const selected = includeShardAggregationState ? remaining : remaining.slice(0, size);
      results[name] = {
        buckets: selected.map((bucket) => ({
          key: bucket.key,
          doc_count: bucket.documents.length,
      ...(children ? runAggregations(children, bucket.documents, allDocuments, context, resolveFieldValue, includeShardAggregationState, executionScope, currentNestedPath, bucket.documents.length, true) : {}),
        })),
        ...(selected.length > 0 && remaining.length > selected.length ? { after_key: selected.at(-1)!.key } : {}),
      };
      continue;
    }
    if (type === "histogram") {
      const interval = Number(options.interval);
      if (!Number.isFinite(interval) || interval <= 0) {
        results[name] = { buckets: [] };
        continue;
      }
      const offset = Number(options.offset ?? 0);
      const buckets = new Map<number, StoredDocument[]>();
      for (const document of documents) {
        for (const value of numericValues([document], field, resolveFieldValue)) {
          const key = Math.floor((value - offset) / interval) * interval + offset;
          const bucket = buckets.get(key) ?? [];
          if (!bucket.includes(document)) bucket.push(document);
          buckets.set(key, bucket);
        }
      }
      const minKey = buckets.size ? minimumNumber(buckets.keys()) : undefined;
      const maxKey = buckets.size ? maximumNumber(buckets.keys()) : undefined;
      if ((options.min_doc_count ?? 0) === 0 && minKey !== undefined && maxKey !== undefined) {
        for (let key = minKey; key <= maxKey; key += interval) if (!buckets.has(key)) buckets.set(key, []);
      }
      results[name] = {
        buckets: [...buckets.entries()].sort(([left], [right]) => left - right).map(([key, bucketDocs]) => withChildren({ key, doc_count: bucketDocs.length }, bucketDocs)),
      };
      continue;
    }
    if (type === "date_histogram") {
      const fixed = options.fixed_interval;
      const calendarInterval = options.calendar_interval;
      const interval = String(fixed ?? calendarInterval ?? "1d");
      const calendar = fixed === undefined;
      const buckets = new Map<number, StoredDocument[]>();
      for (const document of documents) {
        for (const value of flatten(resolveFieldValue(document, field))) {
          const epoch = typeof value === "number" ? value : Date.parse(String(value));
          if (!Number.isFinite(epoch)) continue;
          const key = dateBucket(epoch, interval, calendar);
          const bucket = buckets.get(key) ?? [];
          if (!bucket.includes(document)) bucket.push(document);
          buckets.set(key, bucket);
        }
      }
      if ((options.min_doc_count ?? 0) === 0 && buckets.size > 0) {
        const minKey = minimumNumber(buckets.keys());
        const maxKey = maximumNumber(buckets.keys());
        for (let key = minKey; key <= maxKey;) {
          if (!buckets.has(key)) buckets.set(key, []);
          const nextKey = nextDateBucket(key, interval, calendar);
          if (nextKey <= key) break;
          key = nextKey;
        }
      }
      results[name] = {
        buckets: [...buckets.entries()].sort(([left], [right]) => left - right).map(([key, bucketDocs]) => withChildren({ key, key_as_string: new Date(key).toISOString(), doc_count: bucketDocs.length }, bucketDocs)),
      };
      continue;
    }
    if (type === "filter") {
      const selected = documents.filter((document) => matchesStoredQuery(document, rawOptions, documents, undefined, context));
      results[name] = withChildren({ doc_count: selected.length }, selected);
      continue;
    }
    if (type === "filters") {
      const filters = asObject(options.filters) ?? {};
      const buckets = Object.fromEntries(Object.entries(filters).map(([key, filter]) => {
        const selected = documents.filter((document) => matchesStoredQuery(document, filter, documents, undefined, context));
        return [key, withChildren({ doc_count: selected.length }, selected)];
      }));
      if (options.other_bucket === true) {
        const matched = new Set(Object.values(filters).flatMap((filter) => documents.filter((document) => matchesStoredQuery(document, filter, documents, undefined, context))));
        const other = documents.filter((document) => !matched.has(document));
        buckets[String(options.other_bucket_key ?? "_other_")] = withChildren({ doc_count: other.length }, other);
      }
      results[name] = { buckets };
      continue;
    }
    if (type === "global") {
      results[name] = withChildren({ doc_count: allDocuments.length }, allDocuments);
      continue;
    }
    if (type === "missing") {
      const selected = documents.filter((document) => valuesForField([document], field, resolveFieldValue).every((value) => value === undefined || value === null));
      results[name] = withChildren({ doc_count: selected.length }, selected);
      continue;
    }
    if (type === "top_hits") {
      const size = Math.max(0, Math.min(100, Math.floor(Number(options.size ?? 3))));
      results[name] = {
        hits: {
          total: { value: documents.length, relation: "eq" },
          max_score: null,
          hits: documents.slice(0, size).map((document) => {
            const nestedScope = executionScope.nestedScopes.get(document);
            const mappings = aggregationMappingsForDocument(document, executionScope);
            const hit: Record<string, unknown> = { _id: document.id, _score: null };
            const indexName = aggregationIndexForDocument(document, executionScope);
            if (indexName) hit._index = indexName;
            if (nestedScope) hit._nested = nestedScope.identity;
            const source = sourceForHit(
              nestedScope?.source ?? document.source,
              options._source === undefined ? true : options._source as SearchRequest["_source"],
              mappings,
              true,
              document.inferenceFields,
            );
            if (source !== undefined) hit._source = source;
            if (options.version === true) hit._version = document.version;
            if (options.seq_no_primary_term === true) {
              hit._seq_no = document.seqNo;
              hit._primary_term = document.primaryTerm;
            }
            return hit;
          }),
        },
      };
      continue;
    }
  }
  if (includeShardAggregationState) return results;
  return applyPipelineAggregations(
    applyParentBucketPipelines(results, definitions),
    definitions,
    context,
    currentBucketDocCount,
    currentParentIsMultiBucket,
  );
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

export function supportsAggregationShardReduction(definitions: Record<string, unknown>): boolean {
  const supportedTypes = new Set([
    "terms", "multi_terms", "value_count", "sum", "avg", "min", "max", "stats", "extended_stats", "weighted_avg", "cardinality",
    "percentiles", "range", "date_range", "composite", "histogram", "date_histogram", "filter", "filters",
    "global", "missing", "top_hits", "nested", "reverse_nested", "children",
    "avg_bucket", "bucket_script", "bucket_selector", "bucket_sort", "cumulative_sum", "derivative", "serial_diff", "extended_stats_bucket", "max_bucket", "min_bucket", "percentiles_bucket", "stats_bucket", "sum_bucket",
  ]);
  for (const rawDefinition of Object.values(definitions)) {
    const parsed = aggregationDefinition(rawDefinition);
    if (!parsed || !supportedTypes.has(parsed.type)) return false;
    if (pipelineAggregationTypes.has(parsed.type) && parsed.children) return false;
    if (parsed.children && !supportsAggregationShardReduction(parsed.children)) return false;
    if (parsed.type === "composite") {
      const sources = Array.isArray(parsed.options.sources) ? parsed.options.sources : [];
      for (const rawSource of sources) {
        const source = asObject(rawSource);
        const [sourceName, rawSourceDefinition] = Object.entries(source ?? {})[0] ?? [];
        const sourceDefinition = asObject(rawSourceDefinition);
        const [sourceType, rawSourceOptions] = Object.entries(sourceDefinition ?? {})[0] ?? [];
        if (!sourceName || !["terms", "histogram", "date_histogram", "range"].includes(String(sourceType))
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
  return keyed ? Object.values(keyed).map(asObject).filter((bucket): bucket is Record<string, unknown> => bucket !== undefined) : [];
}

const siblingPipelineAggregationTypes = new Set([
  "avg_bucket", "extended_stats_bucket", "max_bucket", "min_bucket", "percentiles_bucket", "stats_bucket", "sum_bucket",
]);
const parentBucketPipelineAggregationTypes = new Set(["bucket_script", "bucket_selector"]);
const pipelineAggregationTypes = new Set([...siblingPipelineAggregationTypes, ...parentBucketPipelineAggregationTypes, "bucket_sort", "cumulative_sum", "derivative", "serial_diff"]);
const multiBucketAggregationTypes = new Set([
  "composite", "date_histogram", "date_range", "filters", "histogram", "multi_terms", "range", "terms",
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
          const key = Number.isInteger(percent) ? `${percent}.0` : String(percent);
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
  const count = Math.max(0, ...bucketLists.map((buckets) => buckets.length));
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

export function reduceAggregations(
  definitions: Record<string, unknown>,
  shardAggregations: Array<Record<string, unknown> | undefined>,
  context: SynonymAnalysisContext = {},
  currentBucketDocCount?: number,
  currentParentIsMultiBucket = false,
): Record<string, unknown> {
  const results: Record<string, unknown> = {};
  const availableAggregations = shardAggregations.filter((aggregation): aggregation is Record<string, unknown> => aggregation !== undefined);
  for (const [name, rawDefinition] of Object.entries(definitions)) {
    const parsed = aggregationDefinition(rawDefinition);
    if (!parsed) continue;
    const { type, options, children } = parsed;
    if (pipelineAggregationTypes.has(type)) continue;
    const partials = aggregationRows(availableAggregations, name);

    if (type === "value_count") {
      results[name] = { value: partials.reduce((sum, partial) => sum + finiteNumber(partial.value), 0) };
      continue;
    }
    if (type === "sum") {
      results[name] = { value: partials.reduce((sum, partial) => sum + finiteNumber(partial.value), 0) };
      continue;
    }
    if (type === "avg") {
      const states = partials.map((partial) => asObject(partial[internalShardAggregationStateKey]) ?? {});
      const count = states.reduce((sum, state) => sum + finiteNumber(state.count), 0);
      const total = states.reduce((sum, state) => sum + finiteNumber(state.sum), 0);
      results[name] = { value: count === 0 ? null : total / count };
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
      results[name] = { value: values.length === 0 ? null : type === "min" ? minimumNumber(values) : maximumNumber(values) };
      continue;
    }
    if (type === "stats") {
      const count = partials.reduce((sum, partial) => sum + finiteNumber(partial.count), 0);
      const total = partials.reduce((sum, partial) => sum + finiteNumber(partial.sum), 0);
      const minima = partials.flatMap((partial) => partial.min === null || partial.min === undefined ? [] : [Number(partial.min)])
        .filter(Number.isFinite);
      const maxima = partials.flatMap((partial) => partial.max === null || partial.max === undefined ? [] : [Number(partial.max)])
        .filter(Number.isFinite);
      results[name] = {
        count,
        min: minima.length === 0 ? null : minimumNumber(minima),
        max: maxima.length === 0 ? null : maximumNumber(maxima),
        avg: count === 0 ? null : total / count,
        sum: total,
      };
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
    if (type === "multi_terms") {
      const buckets = mergeAggregationBucketRows(
        partials.map(aggregationBucketRows),
        children,
        (bucket) => JSON.stringify(bucket.key) ?? String(bucket.key),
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
      const values = partials.flatMap((partial) => {
        const state = asObject(partial[internalShardAggregationStateKey]);
        return Array.isArray(state?.values) ? state.values.map(Number).filter(Number.isFinite) : [];
      }).sort((left, right) => left - right);
      const percents = Array.isArray(options.percents) ? options.percents.map(Number) : [1, 5, 25, 50, 75, 95, 99];
      results[name] = { values: percentileValues(values, percents) };
      continue;
    }
    if (type === "terms") {
      const buckets = mergeAggregationBucketRows(partials.map(aggregationBucketRows), children, (bucket) => JSON.stringify(bucket.key) ?? String(bucket.key), context);
      const minimum = Number(options.min_doc_count ?? 1);
      const eligible = buckets.filter((bucket) => finiteNumber(bucket.doc_count) >= minimum);
      const orderObject = asObject(options.order) ?? { _count: "desc" };
      const [orderField, orderValue] = Object.entries(orderObject)[0] ?? ["_count", "desc"];
      const direction = String(orderValue).toLowerCase() === "asc" ? 1 : -1;
      eligible.sort((left, right) => {
        if (orderField === "_key") return compareValues(left.key, right.key) * direction;
        if (orderField === "_count") return (finiteNumber(left.doc_count) - finiteNumber(right.doc_count)) * direction
          || compareValues(left.key, right.key);
        const leftMetric = asObject(left[orderField]);
        const rightMetric = asObject(right[orderField]);
        if (leftMetric && rightMetric && "value" in leftMetric && "value" in rightMetric) {
          return compareValues(leftMetric.value, rightMetric.value) * direction || compareValues(left.key, right.key);
        }
        return compareValues(left.key, right.key);
      });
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
      results[name] = options.keyed === true
        ? { buckets: Object.fromEntries(rows.map((bucket) => [String(bucket.key), bucket])) }
        : { buckets: rows };
      continue;
    }
    if (type === "filters") {
      const bucketsByShard = partials.map((partial) => asObject(partial.buckets) ?? {});
      const bucketNames = [...new Set(bucketsByShard.flatMap((buckets) => Object.keys(buckets)))];
      const buckets = Object.fromEntries(bucketNames.map((bucketName) => {
        const rows = bucketsByShard.flatMap((partialBuckets) => {
          const row = asObject(partialBuckets[bucketName]);
          return row ? [row] : [];
        });
        const docCount = rows.reduce((sum, row) => sum + finiteNumber(row.doc_count), 0);
        return [bucketName, {
          doc_count: docCount,
          ...(children ? reduceAggregations(children, rows, context, docCount, true) : {}),
        }];
      }));
      results[name] = { buckets };
      continue;
    }
    if (type === "filter" || type === "global" || type === "missing"
      || type === "nested" || type === "reverse_nested" || type === "children") {
      const docCount = partials.reduce((sum, partial) => sum + finiteNumber(partial.doc_count), 0);
      results[name] = {
        doc_count: docCount,
        ...(children ? reduceAggregations(children, partials, context, docCount) : {}),
      };
      continue;
    }
    if (type === "histogram" || type === "date_histogram") {
      const rows = mergeAggregationBucketRows(partials.map(aggregationBucketRows), children, (bucket) => String(bucket.key), context);
      if (type === "histogram" && (options.min_doc_count ?? 0) === 0 && rows.length > 0) {
        const interval = Number(options.interval);
        if (Number.isFinite(interval) && interval > 0) {
          const offset = Number(options.offset ?? 0);
          const byKey = new Map(rows.map((row) => [Number(row.key), row]));
          const minKey = minimumNumber(byKey.keys());
          const maxKey = maximumNumber(byKey.keys());
          for (let key = minKey; key <= maxKey; key += interval) {
            if (!byKey.has(key)) {
              byKey.set(key, {
                key: Math.floor((key - offset) / interval) * interval + offset,
                doc_count: 0,
                ...(children ? reduceAggregations(children, [], context, 0, true) : {}),
              });
            }
          }
          rows.splice(0, rows.length, ...[...byKey.values()].sort((left, right) => Number(left.key) - Number(right.key)));
        }
      }
      if (type === "date_histogram" && (options.min_doc_count ?? 0) === 0 && rows.length > 0) {
        const interval = String(options.fixed_interval ?? options.calendar_interval ?? "1d");
        const calendar = options.fixed_interval === undefined;
        const byKey = new Map(rows.map((row) => [Number(row.key), row]));
        const minKey = minimumNumber(byKey.keys());
        const maxKey = maximumNumber(byKey.keys());
        for (let key = minKey; key <= maxKey;) {
          if (!byKey.has(key)) {
            byKey.set(key, {
              key,
              key_as_string: new Date(key).toISOString(),
              doc_count: 0,
              ...(children ? reduceAggregations(children, [], context, 0, true) : {}),
            });
          }
          const nextKey = nextDateBucket(key, interval, calendar);
          if (nextKey <= key) break;
          key = nextKey;
        }
        rows.splice(0, rows.length, ...[...byKey.values()].sort((left, right) => Number(left.key) - Number(right.key)));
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
        return sourceName && sourceType && sourceOptions ? [{ name: sourceName, options: sourceOptions }] : [];
      });
      const compareKeys = (left: Record<string, unknown>, right: Record<string, unknown>): number => {
        for (const source of sourceDefinitions) {
          const comparison = compareValues(left[source.name], right[source.name]);
          if (comparison !== 0) return String(source.options.order ?? "asc") === "desc" ? -comparison : comparison;
        }
        return 0;
      };
      const rows = mergeAggregationBucketRows(partials.map(aggregationBucketRows), children, (bucket) => JSON.stringify(bucket.key) ?? String(bucket.key), context);
      const after = asObject(options.after);
      const remaining = rows.filter((bucket) => !after || compareKeys(asObject(bucket.key) ?? {}, after) > 0)
        .sort((left, right) => compareKeys(asObject(left.key) ?? {}, asObject(right.key) ?? {}));
      const rawSize = Number(options.size ?? 10);
      if (!Number.isSafeInteger(rawSize) || rawSize < 0) throw badRequest("composite aggregation [size] must be a non-negative integer");
      const selected = remaining.slice(0, rawSize);
      results[name] = {
        buckets: selected,
        ...(selected.length > 0 && remaining.length > selected.length ? { after_key: selected.at(-1)!.key } : {}),
      };
      continue;
    }
    if (type === "top_hits") {
      const hitResults = partials.map((partial) => asObject(partial.hits) ?? {});
      const total = hitResults.reduce((sum, hits) => sum + finiteNumber(asObject(hits.total)?.value), 0);
      const allHits = hitResults.flatMap((hits) => Array.isArray(hits.hits) ? hits.hits : []);
      const size = Math.max(0, Math.min(100, Math.floor(Number(options.size ?? 3))));
      const scores = hitResults.flatMap((hits) => typeof hits.max_score === "number" ? [hits.max_score] : []);
      results[name] = {
        hits: {
          total: { value: total, relation: "eq" },
          max_score: scores.length > 0 ? maximumNumber(scores) : null,
          hits: allHits.slice(0, size),
        },
      };
    }
  }
  return applyPipelineAggregations(
    applyParentBucketPipelines(results, definitions),
    definitions,
    context,
    currentBucketDocCount,
    currentParentIsMultiBucket,
  );
}

function sortValue(
  sorting: SearchSortField,
  candidate: Candidate,
  shardDocOrder?: Map<string, number>,
  mappings?: Record<string, unknown>,
): unknown {
  const { field } = sorting;
  if (field === "_score") return candidate.score;
  if (field === "_id") return candidate.document.id;
  if (field === "_doc") return candidate.document.seqNo;
  if (field === "_shard_doc") return shardDocOrder?.get(`${candidate.index}\u0000${candidate.shardId}\u0000${candidate.document.id}`) ?? -1;
  const mapping = fieldMapping(mappings, field);
  if (mapping?.type === "semantic") throw badRequest(`semantic field [${field}] does not support sorting`);
  const useDecodedDocValues = candidate.runtimeSource === undefined
    && candidate.document.docValues !== undefined
    && mapping?.type === "keyword"
    && mapping.doc_values !== false
    && !Object.hasOwn(asObject(mappings?.runtime) ?? {}, field);
  const docValuePath = docValueFieldPath(mappings, field);
  const value = useDecodedDocValues
    ? Object.hasOwn(candidate.document.docValues!, docValuePath) ? candidate.document.docValues![docValuePath] : []
    : fieldValue(candidate.runtimeSource ?? candidate.document.source, sourceFieldPath(mappings, field));
  const values = flatten(value).filter((entry) => entry !== null && entry !== undefined);
  if (values.length === 0) {
    return sorting.missing === undefined || sorting.missing === "_first" || sorting.missing === "_last"
      ? null : sorting.missing;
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
  return values.reduce((best, entry) => (mode === "max" ? compareValues(entry, best) > 0 : compareValues(entry, best) < 0) ? entry : best);
}

function compareSortValues(left: unknown[], right: unknown[], sorting: SearchSortField[]): number {
  for (let position = 0; position < sorting.length; position += 1) {
    const leftMissing = left[position] === undefined || left[position] === null;
    const rightMissing = right[position] === undefined || right[position] === null;
    if (leftMissing !== rightMissing) {
      return (leftMissing ? -1 : 1) * (sorting[position]?.missing === "_first" ? 1 : -1);
    }
    if (leftMissing) continue;
    const direction = sorting[position]?.order === "asc" ? 1 : -1;
    const difference = compareValues(left[position], right[position]);
    if (difference !== 0) return difference * direction;
  }
  return 0;
}

export function compareSearchSortValues(left: unknown[], right: unknown[], sort: unknown): number {
  const sorting = normalizeSort(sort);
  if (sorting.length === 0) sorting.push({ field: "_score", order: "desc" });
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

function termsQueryMaximum(context: SynonymAnalysisContext): number {
  const configured = searchIndexSetting(context.settings ?? {}, "index.max_terms_count");
  const maximum = configured === undefined ? 65_536 : Number(configured);
  if (!Number.isSafeInteger(maximum) || maximum < 1) {
    throw badRequest("index setting [index.max_terms_count] must be a positive integer");
  }
  return maximum;
}

export function validateTermsLookups(query: unknown, context: SynonymAnalysisContext): void {
  const visit = (candidate: unknown): void => {
    if (Array.isArray(candidate)) {
      candidate.forEach(visit);
      return;
    }
    const object = asObject(candidate);
    if (!object) return;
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
  "term", "terms", "terms_set", "match", "match_phrase", "match_phrase_prefix", "match_bool_prefix",
  "multi_match", "combined_fields", "exists", "range", "prefix", "wildcard", "regexp", "fuzzy",
  "geo_distance", "geo_bounding_box", "geo_polygon", "geo_shape", "distance_feature", "rank_feature",
  "rank_features", "more_like_this", "knn", "dense_vector", "intervals",
]);

const docValuesScanFieldTypes = new Set([
  "byte", "short", "integer", "long", "unsigned_long", "half_float", "float", "double", "scaled_float",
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
  if (name === "knn" && options.filter !== undefined) return [options.filter];
  if (["span_multi"].includes(name)) return options.match === undefined ? [] : [options.match];
  if (["span_near", "span_or"].includes(name)) return options.clauses === undefined ? [] : [options.clauses];
  if (["span_not"].includes(name)) return [options.include, options.exclude].filter((value) => value !== undefined);
  if (name === "span_first") return options.match === undefined ? [] : [options.match];
  if (name === "span_field_masking") return options.query === undefined ? [] : [options.query];
  if (["span_containing", "span_within"].includes(name)) return [options.big, options.little].filter((value) => value !== undefined);
  return [];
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
  validateExpensiveQueries(query, context);
  const visit = (candidate: unknown): void => {
    if (Array.isArray(candidate)) {
      candidate.forEach(visit);
      return;
    }
    const object = asObject(candidate);
    if (!object) return;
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

export function searchIndices(
  indices: SearchIndexState[],
  request: SearchRequest,
  storedScripts?: ReadonlyMap<string, StoredScriptDefinition>,
  resolveGeoShape?: SynonymAnalysisContext["resolveGeoShape"],
  includeShardAggregationState = false,
  rankFeatureDocumentsByIndex?: ReadonlyMap<string, StoredDocument[]>,
  indexAnalysisContextsByName?: ReadonlyMap<string, SearchIndexAnalysisContext>,
  trainedModels?: ReadonlyMap<string, MlTrainedModelRecord>,
  resolveTermsLookup?: SynonymAnalysisContext["resolveTermsLookup"],
  resolvePercolateDocument?: SynonymAnalysisContext["resolvePercolateDocument"],
  allowExpensiveQueries = true,
): SearchResult {
  const startedAt = performance.now();
  const searchNow = Date.now();
  const indicesByName = new Map(indices.map((index) => [index.metadata.name, index]));
  const indicesByShardKey = new Map(indices.map((index) => [`${index.metadata.name}\u0000${index.shardId}`, index]));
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
  if (from + size > resultWindow) {
    throw badRequest(`result window is too large, from + size must be less than or equal to [${resultWindow}] but was [${from + size}]`);
  }
  const knnSearches = request.knn === undefined ? [] : Array.isArray(request.knn) ? request.knn : [request.knn];
  const query = request.query ?? (knnSearches.length > 0 ? { match_none: {} } : { match_all: {} });
  const runtimeMappings = request.runtime_mappings === undefined ? {} : asObject(request.runtime_mappings);
  if (!runtimeMappings) throw badRequest("runtime_mappings must be an object");
  const hasRuntimeMappings = Object.keys(runtimeMappings).length > 0;
  for (const [name, rawDefinition] of Object.entries(runtimeMappings)) {
    const definition = asObject(rawDefinition);
    if (!definition) throw badRequest(`runtime mapping [${name}] must be an object`);
    runtimeScriptContext(definition.type);
    if (definition.script === undefined) throw badRequest(`runtime mapping [${name}] requires a script`);
    validatePainlessScript(painlessScriptInput(definition.script, { ...(storedScripts ? { storedScripts } : {}) }).source);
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
  const runtimeDocumentsByIndex = new Map<string, StoredDocument[]>();
  const runtimeMappingsByIndex = new Map<string, Record<string, unknown>>();
  const allDocuments: StoredDocument[] = [];
  const aggregationMappingsByDocument = new WeakMap<object, Record<string, unknown>>();
  const aggregationIndexByDocument = new WeakMap<StoredDocument, string>();
  const hasAggregations = request.aggs !== undefined || request.aggregations !== undefined;
  const pureKnnRequest = !hasRuntimeMappings
    && !hasAggregations
    && request.pit === undefined
    && (knnSearches.length > 0 && request.knn !== undefined && request.query === undefined
      || knnSearches.length === 0 && directKnn !== undefined && Object.keys(queryObject ?? {}).length === 1);
  for (const index of indices) {
    const key = `${index.metadata.name}\u0000${index.shardId}`;
    const mappings = hasRuntimeMappings ? runtimeMappingsForIndex(index.metadata.mappings, runtimeMappings) : index.metadata.mappings;
    runtimeMappingsByIndex.set(key, mappings);
    if (pureKnnRequest) continue;
    const scriptContext = analysisContext(index, mappings, storedScripts, resolveGeoShape, searchNow, resolveTermsLookup, resolvePercolateDocument, allowExpensiveQueries);
    const documents = [...index.documents.values()].map((document) => {
      aggregationMappingsByDocument.set(document, index.metadata.mappings);
      aggregationIndexByDocument.set(document, index.metadata.name);
      const prepared = {
        ...document,
        source: hasRuntimeMappings ? runtimeSourceForDocument(document, runtimeMappings, mappings, scriptContext) : document.source,
      };
      aggregationMappingsByDocument.set(prepared, mappings);
      aggregationIndexByDocument.set(prepared, index.metadata.name);
      return prepared;
    });
    runtimeDocumentsByIndex.set(key, documents);
    for (const document of documents) allDocuments.push(document);
  }
  const indexRankFeatureDocuments = new Map(rankFeatureDocumentsByIndex ?? []);
  const suppliedRankFeatureIndices = new Set(rankFeatureDocumentsByIndex?.keys() ?? []);
  for (const index of indices) {
    if (suppliedRankFeatureIndices.has(index.metadata.name)) continue;
    const key = `${index.metadata.name}\u0000${index.shardId}`;
    const documents = runtimeDocumentsByIndex.get(key) ?? [...index.documents.values()];
    const existing = indexRankFeatureDocuments.get(index.metadata.name);
    if (existing) for (const document of documents) existing.push(document);
    else indexRankFeatureDocuments.set(index.metadata.name, [...documents]);
  }
  const candidatesByKey = new Map<string, Candidate>();
  const defaultK = Number(request.size ?? 10);
  for (const index of indices) {
    if (pureKnnRequest) continue;
    const key = `${index.metadata.name}\u0000${index.shardId}`;
    const documents = runtimeDocumentsByIndex.get(key) ?? [...index.documents.values()];
    const originalDocuments = index.documents;
    const documentsById = new Map(documents.map((document) => [document.id, document]));
    const mappings = runtimeMappingsByIndex.get(key) ?? index.metadata.mappings;
    const candidates = hasRuntimeMappings
      ? documents
      : candidateDocuments(query, index, defaultK).map((document) => documentsById.get(document.id) ?? document);
    const matchContext = {
      ...analysisContext(index, mappings, storedScripts, resolveGeoShape, searchNow, resolveTermsLookup, resolvePercolateDocument, allowExpensiveQueries),
      documentsByIndex: indexRankFeatureDocuments,
      ...(indexAnalysisContextsByName ? { indexAnalysisContextsByName } : {}),
    };
    for (const document of candidates) {
      const result = matchClause(query, document, documents, index.invertedIndex, mappings, matchContext);
      if (result.matched) {
        const original = originalDocuments.get(document.id) ?? document;
        const candidate = {
          index: index.metadata.name,
          shardId: index.shardId,
          document: original,
          ...(hasRuntimeMappings ? { runtimeSource: document.source } : {}),
          score: result.score,
          sortValues: [],
          ...(result.inner_hits ? { inner_hits: result.inner_hits } : {}),
          ...(result.fields ? { fields: result.fields } : {}),
        };
        candidatesByKey.set(`${candidate.index}\u0000${candidate.shardId}\u0000${document.id}`, candidate);
      }
    }
  }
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
        score: candidate.score * boost,
        sortValues: [],
      });
    }
  }
  let candidates = [...candidatesByKey.values()];
  if (minScore !== undefined) candidates = candidates.filter((candidate) => candidate.score >= minScore);
  const aggregationCandidates = request.aggs !== undefined || request.aggregations !== undefined ? [...candidates] : [];
  if (request.post_filter !== undefined) {
    const matchingCandidates = candidates.filter((candidate) => {
      const key = `${candidate.index}\u0000${candidate.shardId}`;
      const index = indicesByShardKey.get(key);
      if (!index) return false;
      const mappings = runtimeMappingsByIndex.get(key) ?? index.metadata.mappings;
      const documents = runtimeDocumentsByIndex.get(key) ?? [...index.documents.values()];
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
      const documents = runtimeDocumentsByIndex.get(key) ?? [...index.documents.values()];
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

  const sorting = normalizeSort(request.sort);
  if (sorting.length === 0) sorting.push(request.pit === undefined ? { field: "_score", order: "desc" } : { field: "_shard_doc", order: "asc" });
  else if (request.pit !== undefined && !sorting.some(({ field }) => field === "_shard_doc")) sorting.push({ field: "_shard_doc", order: "asc" });
  const shardDocOrder = new Map<string, number>();
  if (sorting.some(({ field }) => field === "_shard_doc")) {
    let nextShardDoc = 0;
    for (const index of indices) {
      for (const document of index.documents.values()) shardDocOrder.set(`${index.metadata.name}\u0000${index.shardId}\u0000${document.id}`, nextShardDoc++);
    }
  }
  for (const candidate of candidates) {
    const mappings = runtimeMappingsByIndex.get(`${candidate.index}\u0000${candidate.shardId}`)
      ?? indicesByName.get(candidate.index)?.metadata.mappings;
    candidate.sortValues = sorting.map((entry) => sortValue(entry, candidate, shardDocOrder, mappings));
  }
  candidates.sort((left, right) => {
    return compareSortValues(left.sortValues, right.sortValues, sorting)
      || left.index.localeCompare(right.index)
      || left.shardId - right.shardId
      || left.document.id.localeCompare(right.document.id);
  });

  if (request.search_after !== undefined && !Array.isArray(request.search_after)) throw badRequest("search_after must be an array of sort values");
  if (request.search_after !== undefined && from > 0) throw badRequest("from must be [0] when using search_after");
  if (Array.isArray(request.search_after) && request.search_after.length !== sorting.length) {
    throw badRequest(`search_after requires [${sorting.length}] sort values`);
  }
  const limit = request.track_total_hits === false
    ? 10_000
    : typeof request.track_total_hits === "number" ? Math.max(0, request.track_total_hits) : Number.POSITIVE_INFINITY;
  const exactTotal = candidates.length;
  const totalValue = Math.min(exactTotal, limit);
  const pageCandidates = Array.isArray(request.search_after)
    ? candidates.filter((candidate) => compareSortValues(candidate.sortValues, request.search_after!, sorting) > 0)
    : candidates;
  const selected = pageCandidates.slice(from, from + size);
  const hits: SearchHit[] = selected.map((candidate) => {
    const index = indicesByName.get(candidate.index);
    const source = sourceForHit(
      candidate.document.source,
      request._source,
      index?.metadata.mappings,
      index ? shouldExcludeVectorSource(index.metadata.settings) : true,
      candidate.document.inferenceFields,
    );
    const hit: SearchHit = {
      _index: candidate.index,
      _id: candidate.document.id,
      _score: candidate.score,
      _version: candidate.document.version,
      _seq_no: candidate.document.seqNo,
      _primary_term: candidate.document.primaryTerm,
      sort: candidate.sortValues,
    };
    if (source !== undefined) hit._source = source;
    const mappings = runtimeMappingsByIndex.get(`${candidate.index}\u0000${candidate.shardId}`) ?? index?.metadata.mappings;
    const searchSource = candidate.runtimeSource ?? candidate.document.source;
    const fields = fieldsForHit(
      searchSource,
      request.fields,
      request.docvalue_fields,
      mappings,
      candidate.runtimeSource === undefined ? candidate.document.docValues : undefined,
      candidate.document.inferenceFields,
    );
    const responseFields = mergeQueryFields(fields, candidate.fields);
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
  const scored = selected.map((candidate) => candidate.score);
  const maxScore = scored.length ? maximumNumber(scored) : null;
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
        const documents = runtimeDocumentsByIndex.get(key) ?? [...index.documents.values()];
        const mappings = runtimeMappingsByIndex.get(key) ?? index.metadata.mappings;
        const context = {
          ...analysisContext(index, mappings, storedScripts, resolveGeoShape, searchNow, resolveTermsLookup, resolvePercolateDocument, allowExpensiveQueries),
          documentsByIndex: indexRankFeatureDocuments,
          ...(indexAnalysisContextsByName ? { indexAnalysisContextsByName } : {}),
        };
        if (documents.some((document) => matchClause(
          collateQuery,
          document,
          allDocuments.length > 0 ? allDocuments : documents,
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
    validateSemanticAggregationFields(aggregationDefinitions);
    const aggregationDocumentsWithRuntimeSource = new WeakSet<StoredDocument>();
    const aggregationExecutionScope: AggregationExecutionScope = {
      nestedScopes: new WeakMap<StoredDocument, NestedAggregationDocumentScope>(),
      nestedDocumentsByRoot: new WeakMap<StoredDocument, Map<string, StoredDocument>>(),
      mappingsByDocument: aggregationMappingsByDocument,
      indexByDocument: aggregationIndexByDocument,
    };
    const aggregationDocuments = aggregationCandidates.map((candidate) => {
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
    const resolveAggregationFieldValue: AggregationFieldValueResolver = (document, field) => {
      const mappings = aggregationMappingsByDocument.get(document);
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
      return fieldValue(document.source, sourceFieldPath(mappings, field));
    };
    result.aggregations = runAggregations(aggregationDefinitions, aggregationDocuments, allDocuments, {
      now: searchNow,
      ...(storedScripts ? { storedScripts } : {}),
      ...(resolveGeoShape ? { resolveGeoShape } : {}),
    }, resolveAggregationFieldValue, includeShardAggregationState, aggregationExecutionScope);
  }
  return result;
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
  return matchesStoredQuery(currentDocument, query, documents, mappings, context);
}

export function matchesStoredQuery(
  document: StoredDocument,
  query: unknown,
  documents: StoredDocument[],
  mappings?: Record<string, unknown>,
  context: SynonymAnalysisContext = { ...(mappings ? { mappings } : {}) },
): boolean {
  return matchClause(query, document, documents, undefined, mappings, context).matched;
}

export function aggregateDocuments(definitions: Record<string, unknown>, documents: StoredDocument[]): Record<string, unknown> {
  return runAggregations(definitions, documents);
}
