import { indexedTermsMatchSearch, mappingAtPath, queryTokenVariants } from "./analysis.js";
import { dateMillis } from "./date-query.js";
import { tokenize } from "./inverted-index.js";
import {
  analyzedDocumentTokens, candidateIds, compiledGlob, dateInterval, documentsWithField, fieldMapping, fieldValue, flatten, fuzzyDistance,
  fuzzyExpansionRewrite, fuzzyTermExpansions, hasFieldValue, hasNestedFields, mappedFieldNames, mappedSourceFieldValue, matchClause, metadataQueryField, minimumShouldMatch,
  parseQueryString, parseSimpleQueryString, phraseMatches, queryFieldEntries, searchTerm, sourceFieldPath, termsQueryMaximum, toClauses,
  type QueryMatchContext,
} from "./query.js";
import type { IndexedFieldDocument, InvertedField, SearchIndexState, StoredDocument } from "./types.js";
import { numericValueRange, valuePostings, valuePostingsWhere, type NumericRange } from "./value-dictionary.js";

/*
 * `matchClause` interprets a query again for every document. A plan does that work once per shard: it resolves fields,
 * analyzes text and looks up postings, and is left with little to do for each document. It must find the same documents
 * with the same scores. So it only covers what it understands completely: `compileQueryPlan` returns undefined for
 * anything else, including every invalid query, and the caller falls back to `matchClause`.
 */

type JsonObject = Record<string, unknown>;
type Postings = ReadonlySet<string>;

export interface QueryPlan {
  /** At most this many documents match. Infinite when only the documents themselves can tell. */
  cost: number;
  /** The documents that may match, each of them once. */
  ids: () => Iterable<string>;
  /** The score of a document, or undefined when it does not match. */
  score: (document: StoredDocument) => number | undefined;
}

interface PlanScope {
  index: SearchIndexState;
  mappings: JsonObject;
  context: QueryMatchContext;
  /** All documents of the shard. Few queries need them, so they are only collected on demand. */
  documents: () => StoredDocument[];
  defaultK: number;
}

/** Thrown while compiling a clause that needs the interpreter. */
const unsupported = Symbol("unsupported query");

const textTypes = new Set(["text", "match_only_text", "keyword"]);
const integerTypes = new Set(["byte", "short", "integer", "long"]);
const decimalTypes = new Set(["half_float", "float", "double"]);
const literalTypes = new Set(["keyword", "wildcard", "version", "boolean"]);

/** Clauses that the interpreter can check for a plan, because their result is only a score. */
const interpretedClauses = new Set([
  "term", "terms", "terms_set", "match", "match_phrase", "match_phrase_prefix", "match_bool_prefix", "multi_match", "combined_fields",
  "prefix", "wildcard", "regexp", "fuzzy", "range", "exists", "geo_distance", "geo_bounding_box", "geo_polygon", "geo_shape",
]);

function asObject(value: unknown): JsonObject | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as JsonObject : undefined;
}

function hasOnly(options: JsonObject, allowed: readonly string[]): boolean {
  return Object.keys(options).every((key) => allowed.includes(key));
}

function finiteNumber(value: unknown, fallback: number): number {
  const number = Number(value ?? fallback);
  if (!Number.isFinite(number)) throw unsupported;
  return number;
}

/** The only field of a clause such as `{"term": {"status": "active"}}`. */
function singleField(body: unknown): [string, unknown] {
  const entries = Object.entries(asObject(body) ?? {});
  if (entries.length !== 1) throw unsupported;
  return entries[0]!;
}

function* unionOf(sets: readonly Postings[]): Iterable<string> {
  const seen = new Set<string>();
  for (const set of sets) for (const id of set) {
    if (seen.has(id)) continue;
    seen.add(id);
    yield id;
  }
}

function unionIds(sets: readonly Postings[]): () => Iterable<string> {
  return sets.length === 1 ? () => sets[0]! : () => unionOf(sets);
}

function totalSize(sets: readonly Postings[]): number {
  let size = 0;
  for (const set of sets) size += set.size;
  return size;
}

const nothing: QueryPlan = { cost: 0, ids: () => [], score: () => undefined };

/** Matches exactly the documents in any of the posting lists. */
function postingsPlan(sets: readonly Postings[], score: number): QueryPlan {
  if (sets.length === 0) return nothing;
  if (sets.length === 1) {
    const only = sets[0]!;
    return { cost: only.size, ids: () => only, score: (document) => only.has(document.id) ? score : undefined };
  }
  let merged: Set<string> | undefined;
  return {
    cost: totalSize(sets),
    ids: unionIds(sets),
    score: (document) => {
      if (sets.length <= 4) return sets.some((set) => set.has(document.id)) ? score : undefined;
      if (!merged) {
        merged = new Set();
        for (const set of sets) for (const id of set) merged.add(id);
      }
      return merged.has(document.id) ? score : undefined;
    },
  };
}

function allDocuments(scope: PlanScope): Pick<QueryPlan, "cost" | "ids"> {
  return { cost: scope.index.documents.size, ids: () => scope.index.documents.keys() };
}

const emptyDocument: StoredDocument = { id: "", source: {}, version: 0, seqNo: 0, primaryTerm: 0, indexedAt: "" };

/** Lets the interpreter check each document. `narrowed` lists the documents that can match, when they are known. */
function interpretedPlan(query: JsonObject, scope: PlanScope, narrowed?: readonly Postings[]): QueryPlan {
  const { index, mappings, context } = scope;
  // Another clause may rule out all documents, but an invalid clause must fail regardless.
  matchClause(query, emptyDocument, scope.documents(), index.invertedIndex, mappings, context);
  let candidates: Pick<QueryPlan, "cost" | "ids">;
  if (narrowed) candidates = { cost: totalSize(narrowed), ids: unionIds(narrowed) };
  else {
    const ids = candidateIds(query, index, scope.defaultK);
    candidates = ids ? { cost: ids.size, ids: () => ids } : { ...allDocuments(scope), cost: Number.POSITIVE_INFINITY };
  }
  return {
    ...candidates,
    score: (document) => {
      const result = matchClause(query, document, scope.documents(), index.invertedIndex, mappings, context);
      return result.matched ? result.score : undefined;
    },
  };
}

/** A field whose values are in the index as the search sees them, and that no other field converts differently. */
function plainField(field: string, scope: PlanScope): JsonObject | undefined {
  const mapping = fieldMapping(scope.mappings, field);
  return mapping && mapping.fields === undefined && sourceFieldPath(scope.mappings, field) === field ? mapping : undefined;
}

/** Whether the values that the index holds for a keyword-like field are exactly those that a search compares. */
function hasLiteralPostings(field: string, scope: PlanScope): boolean {
  const mapping = fieldMapping(scope.mappings, field);
  if (!mapping || !literalTypes.has(String(mapping.type))) return false;
  if (plainField(field, scope)) return true;
  // The index holds the values of the parent field, which a normalizer or a limit would still change.
  if (mapping.type !== "keyword" || mapping.normalizer !== undefined) return false;
  const path = sourceFieldPath(scope.mappings, field);
  const parentType = String(fieldMapping(scope.mappings, path)?.type);
  if (path === field) return mapping.ignore_above === undefined;
  return field.startsWith(`${path}.`) && (mapping.ignore_above === undefined || parentType === "text" || parentType === "keyword");
}

/** Whether the terms that the index holds for a text field are the tokens that a search would find in the document. */
function hasSearchableTerms(field: string, scope: PlanScope): boolean {
  const mapping = fieldMapping(scope.mappings, field);
  if (!mapping || !textTypes.has(String(mapping.type)) || mappingAtPath(scope.mappings, field) !== mapping) return false;
  if (mapping.ignore_above !== undefined && (mapping.fields !== undefined || mapping.type !== "keyword")) return false;
  if (mapping.type === "keyword" && mapping.fields !== undefined && mapping.normalizer !== undefined) return false;
  return indexedTermsMatchSearch(mapping, scope.context.settings);
}

function rangePlan(field: string, range: NumericRange, format: unknown, date: boolean, score: number, scope: PlanScope): QueryPlan {
  const { from, to, fromInclusive, toInclusive } = range;
  const contains = (value: unknown): boolean => {
    if (Array.isArray(value)) return value.some(contains);
    if (value === null || value === undefined) return false;
    let number = date ? dateMillis(value, format) : Number(value);
    if (date && Number.isNaN(number)) number = dateMillis(value);
    return (fromInclusive ? number >= from : number > from) && (toInclusive ? number <= to : number < to);
  };
  const indexed = scope.index.invertedIndex.fields.get(field);
  if (!indexed) return nothing;
  let sets: Postings[] | undefined;
  const postings = (): Postings[] => sets ??= numericValueRange(indexed, range, date ? { format } : undefined);
  return {
    get cost() { return totalSize(postings()); },
    ids: () => unionIds(postings())(),
    score: (document) => contains(fieldValue(document.source, field)) ? score : undefined,
  };
}

/** Documents with one of the values, when equal values always look the same in the index. */
function valuesPlan(field: string, values: unknown[], score: number, scope: PlanScope): QueryPlan | undefined {
  const mapping = fieldMapping(scope.mappings, field);
  const type = String(mapping?.type);
  const indexed = scope.index.invertedIndex.fields.get(field);
  if (hasLiteralPostings(field, scope)) {
    if (!indexed) return nothing;
    const sets = values.flatMap((value) => valuePostings(indexed, String(searchTerm(value, mapping, scope.context.settings))));
    return postingsPlan([...new Set(sets)], score);
  }
  if (!plainField(field, scope)) return undefined;
  if (type === "date" && values.length === 1) {
    const [value] = values;
    if (value === null || value === undefined) return undefined;
    const { from, to } = dateInterval(value, scope.context.now ?? Date.now(), mapping!.format, undefined);
    return rangePlan(field, { from, to, fromInclusive: true, toInclusive: true }, mapping!.format, true, score, scope);
  }
  const integer = integerTypes.has(type);
  if (!integer && !decimalTypes.has(type)) return undefined;
  const sets: Postings[] = [];
  for (const value of values) {
    if (typeof value !== "number" && typeof value !== "string") return undefined;
    if (typeof value === "string" && !(integer ? /^-?\d+$/ : /\S/).test(value.trim())) continue;
    const number = Number(value);
    // Beyond 2^53 only the digits in the document can tell two integers apart.
    if (integer && typeof value === "string" && !Number.isSafeInteger(number)
      || type === "long" && Math.abs(number) > Number.MAX_SAFE_INTEGER) return undefined;
    const found = Number.isFinite(number) ? indexed?.exactPostings.get(JSON.stringify(number)) : undefined;
    if (found && !sets.includes(found)) sets.push(found);
  }
  return postingsPlan(sets, score);
}

function compileTerm(query: JsonObject, name: string, scope: PlanScope): QueryPlan {
  let queryBoost = 1;
  let body = asObject(query[name]);
  if (name === "terms" && body && Object.hasOwn(body, "boost")) {
    queryBoost = Number(body.boost);
    if (!Number.isFinite(queryBoost)) throw unsupported;
    const { boost: _boost, ...fields } = body;
    body = fields;
  }
  const [field, expected] = singleField(body);
  const options = asObject(expected);
  if (name === "terms" ? !Array.isArray(expected) : options && (!hasOnly(options, ["value", "boost"]) || !("value" in options))) {
    return interpretedPlan(query, scope);
  }
  const values = name === "terms" ? flatten(expected) : [options ? options.value : expected];
  if (name === "term" && (Array.isArray(values[0]) || asObject(values[0]))) return interpretedPlan(query, scope);
  if (name === "terms" && values.length > termsQueryMaximum(scope.context)) throw unsupported;
  const score = name === "terms" ? queryBoost : finiteNumber(options?.boost ?? undefined, 1);
  const mapping = fieldMapping(scope.mappings, field);
  if (mapping?.type === "text" && mapping.ignore_above === undefined && field !== "" && !isAlias(field, scope)) {
    const indexed = scope.index.invertedIndex.fields.get(field);
    const sets = values.flatMap((value) => indexed?.postings.get(String(value ?? "")) ?? []);
    return postingsPlan([...new Set(sets)], score);
  }
  return valuesPlan(field, values, score, scope) ?? interpretedPlan(query, scope);
}

function isAlias(field: string, scope: PlanScope): boolean {
  const path = sourceFieldPath(scope.mappings, field);
  return path !== field && !field.startsWith(`${path}.`);
}

function compileRange(query: JsonObject, scope: PlanScope): QueryPlan {
  const [field, bounds] = singleField(query.range);
  const options = asObject(bounds);
  const mapping = plainField(field, scope);
  const type = String(mapping?.type);
  if (!options || !mapping || !hasOnly(options, ["gt", "gte", "lt", "lte", "format", "time_zone", "boost"])) return interpretedPlan(query, scope);
  const date = type === "date";
  if (!date && !integerTypes.has(type) && !decimalTypes.has(type)) return interpretedPlan(query, scope);
  if (!["gt", "gte", "lt", "lte"].some((bound) => Object.hasOwn(options, bound))) return interpretedPlan(query, scope);
  const range: NumericRange = { from: Number.NEGATIVE_INFINITY, to: Number.POSITIVE_INFINITY, fromInclusive: true, toInclusive: true };
  for (const bound of ["gt", "gte", "lt", "lte"] as const) {
    if (!Object.hasOwn(options, bound)) continue;
    const value = options[bound];
    if (typeof value !== "number" && (typeof value !== "string" || value.trim() === "")) return interpretedPlan(query, scope);
    let lowest: number;
    let highest: number;
    if (date) {
      const interval = dateInterval(value, scope.context.now ?? Date.now(), options.format ?? mapping.format,
        typeof options.time_zone === "string" ? options.time_zone : undefined);
      lowest = interval.from;
      highest = interval.to;
    } else {
      lowest = highest = Number(value);
      if (!Number.isFinite(lowest) || type === "long" && Math.abs(lowest) > Number.MAX_SAFE_INTEGER) return interpretedPlan(query, scope);
    }
    if (bound === "gt" || bound === "gte") {
      const from = bound === "gt" ? highest : lowest;
      const inclusive = bound === "gte";
      if (from > range.from || from === range.from && !inclusive) Object.assign(range, { from, fromInclusive: inclusive });
    } else {
      const to = bound === "lt" ? lowest : highest;
      const inclusive = bound === "lte";
      if (to < range.to || to === range.to && !inclusive) Object.assign(range, { to, toInclusive: inclusive });
    }
  }
  return rangePlan(field, range, mapping.format, date, 1, scope);
}

type TermScorer = (entry: IndexedFieldDocument) => number;

/** The BM25 score of a term, computed in the same order as `termScore` so that both give the very same number. */
function termScorer(field: InvertedField, term: string, documentFrequency = field.postings.get(term)?.size ?? 0): TermScorer {
  const documentCount = field.documents.size;
  const averageLength = Math.max(documentCount === 0 ? 1 : field.totalLength / documentCount, 1);
  const inverseDocumentFrequency = Math.log(1 + (documentCount - documentFrequency + 0.5) / (documentFrequency + 0.5));
  const k1 = 1.2;
  const b = 0.75;
  return (entry) => {
    const frequency = entry.terms.get(term);
    if (frequency === undefined || frequency === 0) return 0;
    const normalization = k1 * (1 - b + b * entry.length / averageLength);
    return inverseDocumentFrequency * (frequency * (k1 + 1)) / (frequency + normalization);
  };
}

interface TokenPath {
  tokens: string[];
  minimum: number;
  scorers: TermScorer[];
}

function tokenPaths(
  text: unknown,
  field: string,
  indexed: InvertedField,
  options: JsonObject,
  scope: PlanScope,
  requireAll = false,
): TokenPath[] {
  const operator = String(options.operator ?? "or").toLowerCase();
  return queryTokenVariants(text, field, {}, scope.context).map((tokens) => {
    const minimum = minimumShouldMatch(tokens.length, options.minimum_should_match, operator === "and" ? tokens.length : 1, 1);
    return {
      tokens,
      minimum: requireAll && operator === "and" ? tokens.length : minimum,
      scorers: tokens.map((token) => termScorer(indexed, token)),
    };
  });
}

/** The documents that can hold `minimum` of the tokens. */
function tokenCandidates(indexed: InvertedField, { tokens, minimum }: Pick<TokenPath, "tokens" | "minimum">): Postings[] {
  const sets: Postings[] = [];
  for (const token of new Set(tokens)) {
    const postings = indexed.postings.get(token);
    if (postings) sets.push(postings);
    else if (minimum >= tokens.length) return [];
  }
  if (sets.length < 2 || minimum < tokens.length) return sets;
  return [sets.reduce((smallest, set) => set.size < smallest.size ? set : smallest)];
}

function compileMatch(query: JsonObject, scope: PlanScope): QueryPlan {
  const [field, raw] = singleField(query.match);
  const options = asObject(raw) ?? { query: raw };
  const mapping = fieldMapping(scope.mappings, field);
  if (!("query" in options) || !hasOnly(options, ["query", "operator", "minimum_should_match", "boost"])) return narrowedTextPlan(query, "match", scope);
  const boost = finiteNumber(options.boost ?? undefined, 1);
  const type = String(mapping?.type);
  const value = options.query;
  if (type === "date" && (typeof value === "number" || typeof value === "string")
    || integerTypes.has(type) && (typeof value === "number" && Number.isInteger(value) || typeof value === "string" && /^-?\d{1,9}$/.test(value))
    || decimalTypes.has(type) && (typeof value === "number" || typeof value === "string" && value.trim() !== "" && Number.isFinite(Number(value)))
    || type === "boolean" && typeof value === "boolean") {
    const plan = type !== "byte" && type !== "short" && plainField(field, scope) && valuesPlan(field, [value], boost || 1, scope);
    if (plan) return plan;
  }
  if (!hasSearchableTerms(field, scope)) return interpretedPlan(query, scope);
  const indexed = scope.index.invertedIndex.fields.get(field);
  if (!indexed) return nothing;
  // [minimum_should_match] only counts optional terms, and [and] leaves none.
  const paths = tokenPaths(options.query, field, indexed, options, scope, true).filter(({ tokens }) => tokens.length > 0);
  if (paths.length === 0) return nothing;
  const sets = paths.flatMap((path) => tokenCandidates(indexed, path));
  if (sets.length === 0) return nothing;
  return {
    cost: totalSize(sets),
    ids: unionIds([...new Set(sets)]),
    score: (document) => {
      const entry = indexed.documents.get(document.id);
      if (!entry) return undefined;
      let matched = false;
      let bestScore = 0;
      for (const { minimum, scorers } of paths) {
        let count = 0;
        let sum = 0;
        for (const scorer of scorers) {
          const score = scorer(entry);
          if (score > 0) count += 1;
          sum += score;
        }
        if (count < minimum) continue;
        matched = true;
        bestScore = Math.max(bestScore, sum);
      }
      if (!matched) return undefined;
      return (bestScore > 0 ? bestScore * boost : 0) || 1;
    },
  };
}

function compileMatchPhrase(query: JsonObject, scope: PlanScope): QueryPlan {
  const [field, raw] = singleField(query.match_phrase);
  const options = asObject(raw) ?? { query: raw };
  if (!("query" in options) || !hasOnly(options, ["query", "slop", "boost"])) return interpretedPlan(query, scope);
  if (!hasSearchableTerms(field, scope)) return interpretedPlan(query, scope);
  const boost = finiteNumber(options.boost ?? undefined, 1);
  const slop = finiteNumber(options.slop ?? undefined, 0);
  const indexed = scope.index.invertedIndex.fields.get(field);
  if (!indexed) return nothing;
  const paths = tokenPaths(options.query, field, indexed, {}, scope).filter(({ tokens }) => tokens.length > 0);
  const sets = paths.flatMap(({ tokens }) => tokenCandidates(indexed, { tokens, minimum: tokens.length }));
  if (sets.length === 0) return nothing;
  return {
    cost: totalSize(sets),
    ids: unionIds([...new Set(sets)]),
    score: (document) => {
      const entry = indexed.documents.get(document.id);
      if (!entry) return undefined;
      let actual: string[] | undefined;
      let matched = false;
      let bestScore = 0;
      for (const { tokens, scorers } of paths) {
        if (!tokens.every((token) => entry.terms.has(token))) continue;
        // The index does not store positions, so the text decides whether the terms form the phrase.
        actual ??= analyzedDocumentTokens(document.source, field, scope.context);
        if (!phraseMatches(actual, tokens, slop)) continue;
        matched = true;
        let sum = 0;
        for (const scorer of scorers) sum += scorer(entry);
        bestScore = Math.max(bestScore, sum);
      }
      if (!matched) return undefined;
      return (bestScore > 0 ? bestScore * boost : 0) || 1;
    },
  };
}

function termsWithPrefix(indexed: InvertedField, prefix: string): Postings[] {
  const sets: Postings[] = [];
  for (const [term, postings] of indexed.postings) if (term.startsWith(prefix)) sets.push(postings);
  return sets;
}

const narrowedOptions = [
  "query", "fields", "type", "operator", "slop", "boost", "tie_breaker", "minimum_should_match",
  "max_expansions", "fuzziness", "prefix_length", "fuzzy_transpositions",
];

/** Leaves a text query to the interpreter, but only for the documents that hold one of its terms. */
function narrowedTextPlan(query: JsonObject, name: string, scope: PlanScope): QueryPlan {
  const body = asObject(query[name]);
  if (!body) throw unsupported;
  const multiple = name === "multi_match";
  const [field, raw] = multiple ? ["", body] : singleField(body);
  const options = asObject(raw) ?? { query: raw };
  if (!("query" in options) || !hasOnly(options, narrowedOptions)) return interpretedPlan(query, scope);
  const fields = multiple ? queryFieldEntries(body).map((entry) => entry.field) : [field];
  if (fields.length === 0 || !fields.every((entry) => hasSearchableTerms(entry, scope))) return interpretedPlan(query, scope);
  // The interpreter reports invalid options for any document, not only for those that hold a term.
  minimumShouldMatch(1, options.minimum_should_match, 1);
  const rewrite = fuzzyExpansionRewrite(undefined, options.max_expansions);
  const type = String(options.type ?? "best_fields").toLowerCase();
  const fuzzy = options.fuzziness !== undefined && options.fuzziness !== null;
  const prefixLength = Number(options.prefix_length ?? 0);
  if (!Number.isSafeInteger(prefixLength) || prefixLength < 0
    || options.fuzzy_transpositions !== undefined && typeof options.fuzzy_transpositions !== "boolean"
    || multiple && (!["best_fields", "most_fields", "cross_fields", "phrase", "phrase_prefix", "bool_prefix"].includes(type)
      || !["or", "and"].includes(String(options.operator ?? "or").toLowerCase())
      || fuzzy && ["cross_fields", "phrase", "phrase_prefix"].includes(type)
      || type === "bool_prefix" && options.slop !== undefined)) throw unsupported;
  const prefix = name === "match_phrase_prefix" || name === "match_bool_prefix" || multiple && type.endsWith("_prefix");
  // [cross_fields] looks for the terms of one field in all others, whose analyzers may differ.
  const paths = fields.flatMap((entry) => queryTokenVariants(options.query, entry, {}, scope.context));
  if (paths.length === 0 || paths.some((tokens) => tokens.length === 0)) return interpretedPlan(query, scope);
  const sets = new Set<Postings>();
  for (const entry of fields) {
    const indexed = scope.index.invertedIndex.fields.get(entry);
    if (!indexed) continue;
    const add = (term: string): void => {
      const postings = indexed.postings.get(term);
      if (postings) sets.add(postings);
    };
    for (const tokens of paths) {
      for (const token of tokens) {
        add(token);
        const distance = fuzzy ? fuzzyDistance(options.fuzziness, token) : 0;
        if (distance > 0) for (const { term } of fuzzyTermExpansions(entry, token, rewrite, distance, prefixLength,
          options.fuzzy_transpositions !== false, scope.documents(), scope.index.invertedIndex, scope.context)) add(term);
      }
      if (prefix) for (const postings of termsWithPrefix(indexed, tokens.at(-1)!)) sets.add(postings);
    }
  }
  return interpretedPlan(query, scope, [...sets]);
}

function compileMultiMatch(query: JsonObject, scope: PlanScope): QueryPlan {
  const options = asObject(query.multi_match);
  if (!options) throw unsupported;
  const type = String(options.type ?? "best_fields").toLowerCase();
  if (tokenize(options.query).length === 0) return interpretedPlan(query, scope);
  if (options.operator !== undefined && options.operator !== null && typeof options.operator !== "string"
    || !["or", "and"].includes(String(options.operator ?? "or").toLowerCase())) throw unsupported;
  if (type !== "best_fields" && type !== "most_fields"
    || !hasOnly(options, ["query", "fields", "type", "operator", "tie_breaker", "boost", "minimum_should_match"])) return narrowedTextPlan(query, "multi_match", scope);
  const available = new Set(mappedFieldNames(scope.mappings));
  const entries = queryFieldEntries(options);
  if (entries.length === 0 || entries.some(({ field }) => !available.has(field) || !hasSearchableTerms(field, scope))) return interpretedPlan(query, scope);
  const boost = finiteNumber(options.boost ?? undefined, 1);
  const tieBreaker = finiteNumber(options.tie_breaker ?? undefined, 0);
  const fields: Array<{ indexed: InvertedField; paths: TokenPath[]; boost: number }> = [];
  const sets = new Set<Postings>();
  for (const entry of entries) {
    const indexed = scope.index.invertedIndex.fields.get(entry.field);
    if (!indexed) continue;
    const paths = tokenPaths(options.query, entry.field, indexed, options, scope);
    if (paths.some(({ tokens }) => tokens.length === 0)) return interpretedPlan(query, scope);
    for (const path of paths) for (const set of tokenCandidates(indexed, path)) sets.add(set);
    fields.push({ indexed, paths, boost: entry.boost });
  }
  if (sets.size === 0) return nothing;
  return {
    cost: totalSize([...sets]),
    ids: unionIds([...sets]),
    score: (document) => {
      let best = Number.NEGATIVE_INFINITY;
      let total = 0;
      let matched = false;
      for (const field of fields) {
        const entry = field.indexed.documents.get(document.id);
        if (!entry) continue;
        let fieldScore = 0;
        for (const { minimum, scorers } of field.paths) {
          let count = 0;
          let sum = 0;
          for (const scorer of scorers) {
            const score = scorer(entry);
            if (score > 0) count += 1;
            sum += score;
          }
          if (count >= minimum) fieldScore = Math.max(fieldScore, sum * field.boost || 1);
        }
        if (fieldScore <= 0) continue;
        matched = true;
        total += fieldScore;
        best = Math.max(best, fieldScore);
      }
      if (!matched) return undefined;
      return (type === "most_fields" ? total : best + tieBreaker * (total - best)) * boost || 1;
    },
  };
}

function compilePattern(query: JsonObject, name: "prefix" | "wildcard", scope: PlanScope): QueryPlan {
  const [field, raw] = singleField(query[name]);
  const options = asObject(raw);
  if (/[*?]/.test(field) || options && (!("value" in options) || !hasOnly(options, ["value", "boost"]))) return interpretedPlan(query, scope);
  const pattern = String(options ? options.value : raw);
  const mapping = fieldMapping(scope.mappings, field);
  const indexed = scope.index.invertedIndex.fields.get(field);
  if (name === "prefix" && mapping?.type === "text") {
    if (!hasSearchableTerms(field, scope)) return interpretedPlan(query, scope);
    return indexed ? postingsPlan(termsWithPrefix(indexed, pattern), 1) : nothing;
  }
  if (mapping?.type !== "keyword" || mapping.normalizer !== undefined || !hasLiteralPostings(field, scope)) return interpretedPlan(query, scope);
  const matches = name === "prefix" ? (value: string) => value.startsWith(pattern) : compiledGlob(pattern);
  if (!indexed) return nothing;
  return postingsPlan(valuePostingsWhere(indexed, matches), 1);
}

function compileFuzzy(query: JsonObject, scope: PlanScope): QueryPlan {
  const [field, raw] = singleField(query.fuzzy);
  const options = asObject(raw) ?? { value: raw };
  if (!("value" in options)
    || !hasOnly(options, ["value", "fuzziness", "prefix_length", "max_expansions", "transpositions", "rewrite", "boost"])) return interpretedPlan(query, scope);
  if (!hasSearchableTerms(field, scope)) return interpretedPlan(query, scope);
  const queryTerm = tokenize(options.value)[0] ?? String(options.value ?? "").toLowerCase();
  const distance = fuzzyDistance(options.fuzziness, queryTerm);
  const prefixLength = Number(options.prefix_length ?? 0);
  const indexed = scope.index.invertedIndex.fields.get(field);
  if (distance === 0 || !Number.isSafeInteger(prefixLength) || prefixLength < 0) return interpretedPlan(query, scope);
  const rewrite = fuzzyExpansionRewrite(options.rewrite, options.max_expansions);
  const boost = finiteNumber(options.boost ?? undefined, 1);
  if (!indexed) return nothing;
  const expansions = fuzzyTermExpansions(field, queryTerm, rewrite, distance, prefixLength, options.transpositions !== false,
    scope.documents(), scope.index.invertedIndex, scope.context);
  const frequency = (term: string): number => indexed.postings.get(term)?.size ?? 0;
  const blended = rewrite.blendTermFrequencies ? Math.max(...expansions.map(({ term }) => frequency(term))) : undefined;
  const terms = expansions.map(({ term, similarity }) => ({ term, similarity, scorer: termScorer(indexed, term, blended ?? frequency(term)) }));
  const sets = terms.flatMap(({ term }) => indexed.postings.get(term) ?? []);
  if (sets.length === 0) return nothing;
  return {
    cost: totalSize(sets),
    ids: unionIds(sets),
    score: (document) => {
      const entry = indexed.documents.get(document.id);
      if (!entry) return undefined;
      let sum = 0;
      for (const { term, similarity, scorer } of terms) {
        if (!entry.terms.has(term)) continue;
        if (rewrite.constantScore) {
          sum = 1;
          break;
        }
        sum += rewrite.boostOnly ? similarity : scorer(entry) * similarity;
      }
      const score = sum * boost;
      return score > 0 ? score : undefined;
    },
  };
}

function compileExists(query: JsonObject, scope: PlanScope): QueryPlan {
  const field = String(asObject(query.exists)?.field ?? "");
  const mapping = fieldMapping(scope.mappings, field);
  const documents = documentsWithField(scope.index, scope.mappings, field);
  if (!mapping || !documents || mapping.type === "constant_keyword" || mapping.type === "semantic") return interpretedPlan(query, scope);
  const plain = plainField(field, scope) && mapping.type !== "token_count";
  return {
    cost: documents.size,
    ids: () => documents.keys(),
    score: (document) => {
      const value = plain ? fieldValue(document.source, field)
        : mappedSourceFieldValue(document.source, scope.mappings, field, scope.context.settings);
      return hasFieldValue(value) ? 1 : undefined;
    },
  };
}

function compileIds(query: JsonObject, scope: PlanScope): QueryPlan {
  const values = asObject(query.ids)?.values;
  if (!Array.isArray(values)) throw unsupported;
  return postingsPlan([new Set(values.map(String).filter((id) => scope.index.documents.has(id)))], 1);
}

function unionOfPlans(plans: readonly QueryPlan[]): Pick<QueryPlan, "cost" | "ids"> {
  if (plans.length === 1) return plans[0]!;
  let cost = 0;
  for (const plan of plans) cost += plan.cost;
  return {
    cost,
    ids: function* () {
      const seen = new Set<string>();
      for (const plan of plans) for (const id of plan.ids()) {
        if (seen.has(id)) continue;
        seen.add(id);
        yield id;
      }
    },
  };
}

function compileBool(query: JsonObject, scope: PlanScope): QueryPlan {
  const bool = asObject(query.bool) ?? {};
  const compileAll = (clauses: unknown): QueryPlan[] => toClauses(clauses).map((clause) => compile(clause, scope));
  const must = compileAll(bool.must);
  const filter = compileAll(bool.filter);
  const should = compileAll(bool.should);
  const mustNot = compileAll(bool.must_not);
  const required = [...must, ...filter];
  const minimum = minimumShouldMatch(should.length, bool.minimum_should_match,
    required.length > 0 ? 0 : should.length > 0 ? 1 : 0, required.length === 0 && should.length > 0 ? 1 : 0);
  let lead: Pick<QueryPlan, "cost" | "ids"> = allDocuments(scope);
  if (required.length > 0) {
    const cheapest = required.reduce((best, plan) => plan.cost < best.cost ? plan : best);
    if (cheapest.cost !== Number.POSITIVE_INFINITY) lead = cheapest;
  }
  if (minimum > 0) {
    const either = unionOfPlans(should);
    if (either.cost < lead.cost) lead = either;
  }
  return {
    cost: lead.cost,
    ids: lead.ids,
    score: (document) => {
      for (const plan of filter) if (plan.score(document) === undefined) return undefined;
      let score = 0;
      for (const plan of must) {
        const result = plan.score(document);
        if (result === undefined) return undefined;
        score += result;
      }
      for (const plan of mustNot) if (plan.score(document) !== undefined) return undefined;
      let matches = 0;
      let optional = 0;
      for (const plan of should) {
        const result = plan.score(document);
        if (result === undefined) continue;
        matches += 1;
        optional += result;
      }
      if (matches < minimum) return undefined;
      return score + optional || 1;
    },
  };
}

function compileDisMax(query: JsonObject, scope: PlanScope): QueryPlan {
  const options = asObject(query.dis_max) ?? {};
  const plans = toClauses(options.queries).map((clause) => compile(clause, scope));
  const tieBreaker = Number(options.tie_breaker ?? 0);
  if (!Number.isFinite(tieBreaker) || tieBreaker < 0 || tieBreaker > 1) throw unsupported;
  const boost = finiteNumber(options.boost ?? undefined, 1);
  return {
    ...unionOfPlans(plans),
    score: (document) => {
      let best = Number.NEGATIVE_INFINITY;
      let total = 0;
      let matched = false;
      for (const plan of plans) {
        const result = plan.score(document);
        if (result === undefined) continue;
        matched = true;
        total += result;
        best = Math.max(best, result);
      }
      return matched ? (best + tieBreaker * (total - best)) * boost : undefined;
    },
  };
}

function compile(clause: unknown, scope: PlanScope): QueryPlan {
  const query = asObject(clause);
  const names = Object.keys(query ?? {});
  // The interpreter only looks at the first clause of an object that has several.
  if (!query || names.length !== 1) throw unsupported;
  const name = names[0]!;
  const body = query[name];
  if (metadataQueryField(name, body) !== undefined) return interpretedPlan(query, scope);
  switch (name) {
    case "match_all": {
      const score = finiteNumber(asObject(body)?.boost ?? undefined, 1);
      return { ...allDocuments(scope), score: () => score };
    }
    case "match_none": return nothing;
    case "ids": return compileIds(query, scope);
    case "term": case "terms": return compileTerm(query, name, scope);
    case "range": return compileRange(query, scope);
    case "match": return compileMatch(query, scope);
    case "match_phrase": return compileMatchPhrase(query, scope);
    case "match_phrase_prefix": case "match_bool_prefix": return narrowedTextPlan(query, name, scope);
    case "multi_match": return compileMultiMatch(query, scope);
    case "prefix": case "wildcard": return compilePattern(query, name, scope);
    case "fuzzy": return compileFuzzy(query, scope);
    case "exists": return compileExists(query, scope);
    case "bool": return compileBool(query, scope);
    case "dis_max": return compileDisMax(query, scope);
    case "constant_score": {
      const options = asObject(body) ?? {};
      const { cost, ids, score: matches } = compile(options.filter, scope);
      const score = finiteNumber(options.boost ?? undefined, 1);
      return { cost, ids, score: (document) => matches(document) === undefined ? undefined : score };
    }
    case "query_string": {
      const options = asObject(body) ?? {};
      return compile(parseQueryString(options.query, options), scope);
    }
    case "simple_query_string": {
      const options = asObject(body) ?? {};
      if (scope.context.allowExpensiveQueries === false) throw unsupported;
      return compile(parseSimpleQueryString(options.query, options, scope.context), scope);
    }
    default:
      if (!interpretedClauses.has(name)) throw unsupported;
      return interpretedPlan(query, scope);
  }
}

/**
 * Prepares a query for one shard, or returns undefined when `matchClause` has to evaluate it.
 * Errors are left to `matchClause` as well, so that an invalid query fails in the same way as before.
 */
export function compileQueryPlan(
  query: unknown,
  index: SearchIndexState,
  mappings: Record<string, unknown>,
  context: QueryMatchContext,
  documents: () => StoredDocument[],
  defaultK: number,
): QueryPlan | undefined {
  // Fields of nested objects are hidden from the document around them, and runtime fields are not in the index.
  if (hasNestedFields(mappings) || Object.keys(asObject(mappings.runtime) ?? {}).length > 0) return undefined;
  try {
    return compile(query, { index, mappings, context, documents, defaultK });
  } catch {
    return undefined;
  }
}
