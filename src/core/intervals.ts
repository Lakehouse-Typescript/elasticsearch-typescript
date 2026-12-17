import { analyzedTokens, queryTokenVariants, type SynonymAnalysisContext } from "./analysis.js";
import { badRequest } from "./errors.js";
import { compileLuceneRegex } from "./lucene-regex.js";
import type { StoredDocument } from "./types.js";

interface IntervalTerm {
  field: string;
  term: string;
  boost?: number;
}

interface TextInterval {
  field: string;
  start: number;
  end: number;
  positions: number[];
  terms: IntervalTerm[];
}

interface IntervalToken {
  token: string;
  position: number;
  positionLength: number;
}

const maximumRuleIntervals = 20_000;
const maximumTermExpansion = 4_096;

type IntervalScriptEvaluator = (script: unknown, interval: { start: number; end: number; gaps: number }) => boolean;
type IntervalTermScorer = (field: string, term: string) => number;

function asObject(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function flatten(value: unknown): unknown[] {
  return Array.isArray(value) ? value.flatMap(flatten) : [value];
}

function fieldValue(source: Record<string, unknown>, path: string): unknown {
  let current: unknown = source;
  for (const segment of path.split(".")) {
    if (Array.isArray(current)) {
      current = current.flatMap((entry) => {
        const object = asObject(entry);
        return object && Object.hasOwn(object, segment) ? [object[segment]] : [];
      });
      continue;
    }
    const object = asObject(current);
    if (!object || !Object.hasOwn(object, segment)) return undefined;
    current = object[segment];
  }
  return current;
}

function fieldMapping(mappings: Record<string, unknown> | undefined, path: string, aliases = new Set<string>()): Record<string, unknown> | undefined {
  if (!mappings) return undefined;
  const runtime = asObject(asObject(mappings.runtime)?.[path]);
  if (runtime) return runtime;
  let current = mappings;
  for (const segment of path.split(".")) {
    const properties = asObject(current.properties) ?? {};
    const fields = asObject(current.fields) ?? {};
    const child = asObject(Object.hasOwn(properties, segment) ? properties[segment] : fields[segment]);
    if (!child) return undefined;
    current = child;
  }
  if (current.type === "alias" && typeof current.path === "string") {
    if (aliases.has(path)) return undefined;
    aliases.add(path);
    return fieldMapping(mappings, current.path, aliases);
  }
  return current;
}

function sourceFieldPath(mappings: Record<string, unknown> | undefined, path: string, aliases = new Set<string>()): string {
  if (!mappings) return path;
  let current = mappings;
  for (const segment of path.split(".")) {
    const properties = asObject(current.properties) ?? {};
    const fields = asObject(current.fields) ?? {};
    const child = asObject(Object.hasOwn(properties, segment) ? properties[segment] : fields[segment]);
    if (!child) return path;
    current = child;
  }
  if (current.type !== "alias" || typeof current.path !== "string" || aliases.has(path)) return path;
  aliases.add(path);
  return sourceFieldPath(mappings, current.path, aliases);
}

function makeInterval(parts: TextInterval[]): TextInterval {
  const positions = [...new Set(parts.flatMap((part) => part.positions))].sort((left, right) => left - right);
  return {
    field: parts[0]?.field ?? "",
    start: Math.min(...parts.map((part) => part.start)),
    end: Math.max(...parts.map((part) => part.end)),
    positions,
    terms: parts.flatMap((part) => part.terms),
  };
}

function intervalGaps(interval: TextInterval): number {
  return Math.max(0, interval.end - interval.start + 1 - interval.positions.length);
}

function maximumGaps(value: unknown): number {
  if (value === undefined) return -1;
  if (typeof value !== "number") throw badRequest("interval [max_gaps] must be an integer greater than or equal to [-1]");
  const parsed = value;
  if (!Number.isSafeInteger(parsed) || parsed < -1) throw badRequest("interval [max_gaps] must be an integer greater than or equal to [-1]");
  return parsed;
}

function onlyKeys(options: Record<string, unknown>, allowed: string[], name: string): void {
  const unsupported = Object.keys(options).find((key) => !allowed.includes(key));
  if (unsupported) throw badRequest(`${name} does not support [${unsupported}]`);
}

function normalizeQueryTerm(value: unknown, field: string, analyzer: unknown, context: SynonymAnalysisContext): string | undefined {
  if (typeof value !== "string") throw badRequest("interval term values must be strings");
  if (analyzer !== undefined && typeof analyzer !== "string") throw badRequest("interval [analyzer] must be a string");
  const paths = queryTokenVariants(value, field, analyzer === undefined ? {} : { analyzer }, context);
  return paths[0]?.[0];
}

function documentTokens(
  document: StoredDocument,
  field: string,
  analyzerOverride: unknown,
  mappings: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
): IntervalToken[] {
  if (analyzerOverride !== undefined && typeof analyzerOverride !== "string") throw badRequest("interval [analyzer] must be a string");
  const mapping = fieldMapping(mappings, field);
  const analyzer = String(analyzerOverride ?? mapping?.analyzer ?? "standard");
  const values = flatten(fieldValue(document.source, sourceFieldPath(mappings, field)))
    .filter((value) => value !== undefined && value !== null);
  const positionGap = Number(mapping?.position_increment_gap ?? 100);
  let positionOffset = 0;
  const result: IntervalToken[] = [];
  for (const value of values) {
    const tokens = analyzedTokens(String(value), analyzer, [], context.settings ?? {}, context.synonymSets);
    for (const token of tokens) {
      result.push({
        token: token.token,
        position: token.position + positionOffset,
        positionLength: token.positionLength,
      });
    }
    if (tokens.length > 0) positionOffset = Math.max(...tokens.map((token) => token.position + token.positionLength - 1)) + positionOffset + positionGap + 1;
  }
  return result;
}

function tokenInterval(token: IntervalToken, field: string): TextInterval {
  const positions = Array.from({ length: Math.max(1, token.positionLength) }, (_, index) => token.position + index);
  return {
    field,
    start: token.position,
    end: token.position + Math.max(1, token.positionLength) - 1,
    positions,
    terms: [{ field, term: token.token }],
  };
}

function matchingTokenIntervals(tokens: IntervalToken[], predicate: (token: string) => boolean, field: string): TextInterval[] {
  const expandedTerms = new Set(tokens.filter(({ token }) => predicate(token)).map(({ token }) => token));
  if (expandedTerms.size > maximumTermExpansion) {
    throw badRequest(`[intervals] rule on field [${field}] expanded to too many terms; use a more selective pattern`);
  }
  return tokens.filter(({ token }) => predicate(token)).map((token) => tokenInterval(token, field));
}

function matchPathIntervals(
  path: string[],
  tokens: IntervalToken[],
  field: string,
  ordered: boolean,
  maxGaps: number,
): TextInterval[] {
  if (path.length === 0) return [];
  const occurrences = path.map((term) => tokens.filter((token) => token.token === term));
  if (occurrences.some((matches) => matches.length === 0)) return [];
  const results: TextInterval[] = [];
  const selected: IntervalToken[] = [];
  const used = new Set<IntervalToken>();
  let expansions = 0;
  const visit = (index: number): void => {
    if (results.length >= maximumRuleIntervals || expansions >= maximumRuleIntervals) {
      throw badRequest("interval rule produced too many matching intervals");
    }
    if (index === path.length) {
      const interval = makeInterval(selected.map((token) => tokenInterval(token, field)));
      if (maxGaps < 0 || intervalGaps(interval) <= maxGaps) results.push(interval);
      return;
    }
    for (const token of occurrences[index]!) {
      expansions += 1;
      if (expansions > maximumRuleIntervals) throw badRequest("interval rule produced too many matching intervals");
      if (used.has(token)) continue;
      const previous = selected.at(-1);
      if (ordered && previous && token.position < previous.position + Math.max(1, previous.positionLength)) continue;
      used.add(token);
      selected.push(token);
      visit(index + 1);
      selected.pop();
      used.delete(token);
    }
  };
  visit(0);
  return results;
}

function editDistance(left: string, right: string, transpositions: boolean, limit: number): number {
  if (Math.abs(left.length - right.length) > limit) return limit + 1;
  const rows = Array.from({ length: left.length + 1 }, (_, index) => index);
  let previousPrevious: number[] | undefined;
  for (let row = 1; row <= right.length; row += 1) {
    const current = [row];
    let minimum = row;
    for (let column = 1; column <= left.length; column += 1) {
      const cost = left[column - 1] === right[row - 1] ? 0 : 1;
      let distance = Math.min(current[column - 1]! + 1, rows[column]! + 1, rows[column - 1]! + cost);
      if (transpositions && previousPrevious && row > 1 && column > 1
        && left[column - 1] === right[row - 2] && left[column - 2] === right[row - 1]) {
        distance = Math.min(distance, previousPrevious[column - 2]! + cost);
      }
      current.push(distance);
      minimum = Math.min(minimum, distance);
    }
    if (minimum > limit) return limit + 1;
    previousPrevious = [...rows];
    rows.splice(0, rows.length, ...current);
  }
  return rows[left.length]!;
}

function fuzzyLimit(value: unknown, term: string): number {
  if (value === undefined || String(value).toUpperCase() === "AUTO") return term.length <= 2 ? 0 : term.length <= 5 ? 1 : 2;
  if (typeof value === "string") {
    const automatic = /^AUTO:(\d+),(\d+)$/i.exec(value);
    if (automatic) {
      const low = Number(automatic[1]);
      const high = Number(automatic[2]);
      if (low > high) throw badRequest("interval fuzzy [fuzziness] AUTO thresholds must be ordered");
      return term.length <= low ? 0 : term.length <= high ? 1 : 2;
    }
  }
  const parsed = Number(value);
  if (!Number.isInteger(parsed) || parsed < 0 || parsed > 2) throw badRequest("interval fuzzy [fuzziness] must be between [0] and [2]");
  return parsed;
}

function intervalGlob(pattern: string): RegExp {
  const escaped = pattern.replace(/[.+^${}()|[\]\\]/g, "\\$&").replace(/\*/g, ".*").replace(/\?/g, ".");
  return new RegExp(`^(?:${escaped})$`, "u");
}

function combineIntervalGroups(groups: TextInterval[][], ordered: boolean, maxGaps: number): TextInterval[] {
  if (groups.length === 0 || groups.some((group) => group.length === 0)) return [];
  const results: TextInterval[] = [];
  const selected: TextInterval[] = [];
  let expansions = 0;
  const visit = (index: number): void => {
    if (results.length >= maximumRuleIntervals || expansions >= maximumRuleIntervals) {
      throw badRequest("interval rule combination produced too many matching intervals");
    }
    if (index === groups.length) {
      const interval = makeInterval(selected);
      const internalGaps = selected.reduce((sum, part) => sum + intervalGaps(part), 0);
      const betweenGaps = Math.max(0, intervalGaps(interval) - internalGaps);
      if (maxGaps < 0 || betweenGaps <= maxGaps) results.push(interval);
      return;
    }
    for (const interval of groups[index]!) {
      expansions += 1;
      if (expansions > maximumRuleIntervals) throw badRequest("interval rule combination produced too many matching intervals");
      const previous = selected.at(-1);
      if (ordered && previous && interval.start <= previous.end) continue;
      selected.push(interval);
      visit(index + 1);
      selected.pop();
    }
  };
  visit(0);
  return results;
}

function intervalRelations(input: TextInterval, other: TextInterval, type: string): boolean {
  if (type === "after") return input.start > other.end;
  if (type === "before") return input.end < other.start;
  if (type === "containing") return input.start <= other.start && input.end >= other.end;
  if (type === "contained_by") return input.start >= other.start && input.end <= other.end;
  return input.start <= other.end && other.start <= input.end;
}

function applyIntervalFilter(
  intervals: TextInterval[],
  rawFilter: unknown,
  field: string,
  document: StoredDocument,
  mappings: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
  evaluateScript: IntervalScriptEvaluator,
  depth: number,
): TextInterval[] {
  const filter = asObject(rawFilter);
  if (!filter || Object.keys(filter).length !== 1) throw badRequest("interval filter must contain exactly one rule");
  const [type, rule] = Object.entries(filter)[0]!;
  if (type === "script") {
    const script = asObject(rule)?.script ?? rule;
    return intervals.filter((interval) => evaluateScript(script, {
      start: interval.start,
      end: interval.end,
      gaps: intervalGaps(interval),
    }));
  }
  if (!["after", "before", "containing", "contained_by", "not_containing", "not_contained_by", "not_overlapping", "overlapping"].includes(type)) {
    throw badRequest(`interval filter [${type}] is not supported`);
  }
  const filterIntervals = buildIntervalRule(rule, field, document, mappings, context, evaluateScript, depth + 1);
  const positiveType = type.startsWith("not_") ? type.slice(4) : type;
  return intervals.filter((interval) => {
    const matches = filterIntervals.some((other) => intervalRelations(interval, other, positiveType));
    return type.startsWith("not_") ? !matches : matches;
  });
}

function buildIntervalRule(
  rawRule: unknown,
  field: string,
  document: StoredDocument,
  mappings: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
  evaluateScript: IntervalScriptEvaluator,
  depth = 0,
): TextInterval[] {
  if (depth > 24) throw badRequest("interval rule nesting exceeds the supported depth");
  const rule = asObject(rawRule);
  if (!rule || Object.keys(rule).length !== 1) throw badRequest("each intervals rule must contain exactly one rule type");
  const [type, rawOptions] = Object.entries(rule)[0]!;
  const options = asObject(rawOptions);
  if (!options) throw badRequest(`interval rule [${type}] must be an object`);
  if (type === "match") {
    onlyKeys(options, ["query", "max_gaps", "ordered", "analyzer", "filter", "use_field"], "interval match");
    if (typeof options.query !== "string") throw badRequest("interval match requires a string [query]");
    if (options.ordered !== undefined && typeof options.ordered !== "boolean") throw badRequest("interval match [ordered] must be a boolean");
    if (options.use_field !== undefined && typeof options.use_field !== "string") throw badRequest("interval match [use_field] must be a string");
    if (options.analyzer !== undefined && typeof options.analyzer !== "string") throw badRequest("interval match [analyzer] must be a string");
    const maxGaps = maximumGaps(options.max_gaps);
    const searchField = String(options.use_field ?? field);
    const documentTerms = documentTokens(document, searchField, options.analyzer, mappings, context);
    const queryPaths = queryTokenVariants(options.query, searchField, options.analyzer === undefined ? {} : { analyzer: options.analyzer }, context);
    const intervals = queryPaths.flatMap((path) => matchPathIntervals(path, documentTerms, searchField, options.ordered === true, maxGaps));
    return options.filter === undefined
      ? intervals
      : applyIntervalFilter(intervals, options.filter, field, document, mappings, context, evaluateScript, depth);
  }
  if (type === "all_of" || type === "any_of") {
    const allowed = type === "all_of" ? ["intervals", "max_gaps", "ordered", "filter"] : ["intervals", "filter"];
    onlyKeys(options, allowed, `interval ${type}`);
    if (!Array.isArray(options.intervals) || options.intervals.length === 0) throw badRequest(`interval ${type} requires a non-empty [intervals] array`);
    if (type === "all_of" && options.ordered !== undefined && typeof options.ordered !== "boolean") throw badRequest("interval all_of [ordered] must be a boolean");
    const children = options.intervals.map((child) => buildIntervalRule(child, field, document, mappings, context, evaluateScript, depth + 1));
    const intervals = type === "any_of"
      ? children.flat()
      : combineIntervalGroups(children, options.ordered === true, maximumGaps(options.max_gaps));
    return options.filter === undefined
      ? intervals
      : applyIntervalFilter(intervals, options.filter, field, document, mappings, context, evaluateScript, depth);
  }

  const searchField = String(options.use_field ?? field);
  if (options.use_field !== undefined && typeof options.use_field !== "string") throw badRequest(`interval ${type} [use_field] must be a string`);
  if (options.analyzer !== undefined && typeof options.analyzer !== "string") throw badRequest(`interval ${type} [analyzer] must be a string`);
  const tokens = documentTokens(document, searchField, options.analyzer, mappings, context);
  let intervals: TextInterval[];
  if (type === "prefix") {
    onlyKeys(options, ["prefix", "analyzer", "use_field"], "interval prefix");
    const prefix = normalizeQueryTerm(options.prefix, searchField, options.analyzer, context) ?? String(options.prefix).toLowerCase();
    intervals = matchingTokenIntervals(tokens, (token) => token.startsWith(prefix), searchField);
  } else if (type === "wildcard") {
    onlyKeys(options, ["pattern", "analyzer", "use_field"], "interval wildcard");
    if (typeof options.pattern !== "string") throw badRequest("interval wildcard requires a string [pattern]");
    const pattern = options.pattern.toLocaleLowerCase();
    const expression = intervalGlob(pattern);
    intervals = matchingTokenIntervals(tokens, (token) => expression.test(token), searchField);
  } else if (type === "regexp") {
    onlyKeys(options, ["pattern", "analyzer", "use_field"], "interval regexp");
    if (typeof options.pattern !== "string" || options.pattern.length > 1000) throw badRequest("interval regexp requires a pattern shorter than 1000 characters");
    let expression: { test(value: string): boolean };
    try {
      const maximumStates = Number(context.settings?.["index.max_determinized_states"] ?? 10_000);
      expression = compileLuceneRegex(options.pattern.toLocaleLowerCase(), new Set(), maximumStates);
    } catch (error) {
      throw badRequest(error instanceof Error ? error.message : "interval regexp pattern is invalid");
    }
    intervals = matchingTokenIntervals(tokens, (token) => expression.test(token), searchField);
  } else if (type === "fuzzy") {
    onlyKeys(options, ["term", "prefix_length", "transpositions", "fuzziness", "analyzer", "use_field"], "interval fuzzy");
    const term = normalizeQueryTerm(options.term, searchField, options.analyzer, context);
    if (!term) throw badRequest("interval fuzzy requires a non-empty [term]");
    const prefixLength = Number(options.prefix_length ?? 0);
    if (!Number.isSafeInteger(prefixLength) || prefixLength < 0) throw badRequest("interval fuzzy [prefix_length] must be a non-negative integer");
    if (options.transpositions !== undefined && typeof options.transpositions !== "boolean") throw badRequest("interval fuzzy [transpositions] must be a boolean");
    const limit = fuzzyLimit(options.fuzziness, term);
    intervals = matchingTokenIntervals(tokens, (token) => token.slice(0, prefixLength) === term.slice(0, prefixLength)
      && editDistance(token, term, options.transpositions !== false, limit) <= limit, searchField);
  } else if (type === "range") {
    onlyKeys(options, ["gt", "gte", "lt", "lte", "analyzer", "use_field"], "interval range");
    if (options.gt === undefined && options.gte === undefined || options.lt === undefined && options.lte === undefined) {
      throw badRequest("interval range requires one lower bound and one upper bound");
    }
    const lowerRaw = options.gt ?? options.gte;
    const upperRaw = options.lt ?? options.lte;
    const lower = normalizeQueryTerm(lowerRaw, searchField, options.analyzer, context);
    const upper = normalizeQueryTerm(upperRaw, searchField, options.analyzer, context);
    if (!lower || !upper) throw badRequest("interval range bounds must contain a term");
    intervals = matchingTokenIntervals(tokens, (token) => {
      const aboveLower = options.gt !== undefined ? token > lower : token >= lower;
      const belowUpper = options.lt !== undefined ? token < upper : token <= upper;
      return aboveLower && belowUpper;
    }, searchField);
  } else {
    throw badRequest(`interval rule [${type}] is not supported`);
  }
  return intervals;
}

export function intervalsQueryScore(
  body: unknown,
  document: StoredDocument,
  mappings: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
  scoreTerm: IntervalTermScorer,
  evaluateScript: IntervalScriptEvaluator,
): number | undefined {
  const options = asObject(body) ?? {};
  const fieldEntries = Object.entries(options).filter(([name]) => name !== "boost" && name !== "_name");
  if (fieldEntries.length !== 1) throw badRequest("intervals query requires exactly one field");
  const [field, rule] = fieldEntries[0]!;
  const boost = Number(options.boost ?? 1);
  if (!Number.isFinite(boost) || boost < 0) throw badRequest("intervals query [boost] must be a non-negative number");
  const mapping = fieldMapping(mappings, field);
  if (mappings && !mapping) return undefined;
  if (mapping && !["text", "match_only_text"].includes(String(mapping.type))) {
    throw badRequest(`Can only use interval queries on text fields, field [${field}] is [${String(mapping.type)}]`);
  }
  const intervals = buildIntervalRule(rule, field, document, mappings, context, evaluateScript);
  if (intervals.length === 0) return undefined;
  const bestScore = Math.max(...intervals.map((interval) => interval.terms.reduce((sum, term) => sum + scoreTerm(term.field, term.term), 0)));
  return (bestScore || 1) * boost;
}

interface SpanQueryResult {
  intervals: TextInterval[];
  fields: Set<string>;
  boost: number;
}

type SpanTermScorer = (field: string, term: string) => number;

const spanQueryTypes = new Set([
  "span_containing", "span_field_masking", "span_first", "span_multi", "span_near", "span_not", "span_or", "span_term", "span_within",
]);

function spanQueryBoost(value: unknown, name: string, allowBoost: boolean): number {
  if (value === undefined) return 1;
  if (!allowBoost) throw badRequest("only the outer span query can include a boost");
  if (typeof value !== "number" || !Number.isFinite(value) || value < 0) {
    throw badRequest(`[${name}] boost must be a non-negative finite number`);
  }
  return value;
}

function spanQueryOptions(value: unknown, name: string): Record<string, unknown> {
  const options = asObject(value);
  if (!options) throw badRequest(`[${name}] query must be an object`);
  if (options._name !== undefined && typeof options._name !== "string") throw badRequest(`[${name}] [_name] must be a string`);
  return options;
}

function checkSpanFields(fields: Set<string>, name: string): void {
  if (fields.size > 1) throw badRequest(`[${name}] clauses must use the same field; use [span_field_masking] to combine fields`);
}

function spanFieldTokens(
  field: string,
  document: StoredDocument,
  mappings: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
): IntervalToken[] {
  const mapping = fieldMapping(mappings, field);
  if (mappings && !mapping) return [];
  if (mapping && !["text", "match_only_text"].includes(String(mapping.type))) {
    throw badRequest(`Can only use span queries on text fields, field [${field}] is [${String(mapping.type)}]`);
  }
  if (mapping && mapping.index_options !== undefined && String(mapping.index_options) !== "positions"
    && mapping.type !== "match_only_text") {
    throw badRequest(`span queries require positions on field [${field}]`);
  }
  if (mapping?.index === false) return [];
  return documentTokens(document, field, undefined, mappings, context);
}

function spanTermIntervals(
  field: string,
  term: string,
  document: StoredDocument,
  mappings: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
  termBoost = 1,
): TextInterval[] {
  const tokens = spanFieldTokens(field, document, mappings, context);
  return matchingTokenIntervals(tokens, (token) => token === term, field).map((interval) => ({
    ...interval,
    ...(termBoost === 1 ? {} : { terms: interval.terms.map((entry) => ({ ...entry, boost: termBoost })) }),
  }));
}

function fieldValueOptions(value: unknown): Record<string, unknown> | undefined {
  return asObject(value);
}

function scalarQueryValue(value: unknown, name: string): string {
  if (value === undefined || value === null || typeof value === "object") throw badRequest(`[${name}] requires a scalar term value`);
  return String(value);
}

function spanRegexpFlags(value: unknown): ReadonlySet<string> {
  const supported = new Set(["ANYSTRING", "COMPLEMENT", "EMPTY", "INTERSECTION", "INTERVAL"]);
  if (value === undefined || value === null || value === "") return supported;
  if (typeof value !== "string") throw badRequest("span_multi regexp [flags] must be a string");
  const flags = new Set<string>();
  for (const name of value.split("|")) {
    if (name.length === 0) continue;
    const flag = name.toUpperCase();
    if (flag === "ALL") return supported;
    if (flag === "NONE") continue;
    if (!supported.has(flag)) throw badRequest(`Unknown regexp flag [${name}]`);
    flags.add(flag);
  }
  return flags;
}

function spanMultiIntervals(
  rawMatch: unknown,
  document: StoredDocument,
  mappings: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
): { intervals: TextInterval[]; field: string } {
  const match = asObject(rawMatch);
  if (!match || Object.keys(match).length !== 1) throw badRequest("span_multi [match] must contain exactly one multi-term query");
  const [type, rawQuery] = Object.entries(match)[0]!;
  if (!["term", "range", "prefix", "wildcard", "regexp", "fuzzy"].includes(type)) {
    throw badRequest(`span_multi does not support query [${type}]`);
  }
  const query = asObject(rawQuery);
  if (!query) throw badRequest(`span_multi [${type}] query must be an object`);
  const fieldEntries = Object.entries(query).filter(([name]) => name !== "boost" && name !== "_name");
  if (fieldEntries.length !== 1) throw badRequest(`span_multi [${type}] query requires exactly one field`);
  const [field, rawFieldOptions] = fieldEntries[0]!;
  const fieldOptions = fieldValueOptions(rawFieldOptions) ?? {};
  const allowedOptions: Record<string, string[]> = {
    term: ["value", "term", "boost", "case_insensitive"],
    range: ["gt", "gte", "lt", "lte", "from", "to", "include_lower", "include_upper", "boost", "format", "relation", "time_zone"],
    prefix: ["value", "boost", "rewrite", "case_insensitive"],
    wildcard: ["value", "boost", "rewrite", "case_insensitive"],
    regexp: ["value", "boost", "rewrite", "case_insensitive", "flags", "max_determinized_states"],
    fuzzy: ["value", "fuzziness", "prefix_length", "max_expansions", "transpositions", "boost", "rewrite"],
  };
  onlyKeys(fieldOptions, allowedOptions[type]!, `span_multi [${type}]`);
  const queryBoost = spanQueryBoost(fieldOptions.boost ?? query.boost, `span_multi ${type}`, true);
  const tokens = spanFieldTokens(field, document, mappings, context);
  const caseInsensitive = fieldOptions.case_insensitive === true;
  if (fieldOptions.case_insensitive !== undefined && typeof fieldOptions.case_insensitive !== "boolean") {
    throw badRequest(`span_multi [${type}] [case_insensitive] must be a boolean`);
  }
  let predicate: (token: string) => boolean;
  if (type === "term") {
    const value = scalarQueryValue(fieldOptions.value ?? fieldOptions.term ?? rawFieldOptions, "span_multi term");
    const expected = caseInsensitive ? value.toLocaleLowerCase() : value;
    predicate = (token) => (caseInsensitive ? token.toLocaleLowerCase() : token) === expected;
  } else if (type === "prefix") {
    const prefix = scalarQueryValue(fieldOptions.value ?? rawFieldOptions, "span_multi prefix");
    const expected = caseInsensitive ? prefix.toLocaleLowerCase() : prefix;
    predicate = (token) => (caseInsensitive ? token.toLocaleLowerCase() : token).startsWith(expected);
  } else if (type === "wildcard") {
    const pattern = scalarQueryValue(fieldOptions.value ?? rawFieldOptions, "span_multi wildcard");
    const expression = intervalGlob(caseInsensitive ? pattern.toLocaleLowerCase() : pattern);
    predicate = (token) => expression.test(caseInsensitive ? token.toLocaleLowerCase() : token);
  } else if (type === "regexp") {
    const pattern = scalarQueryValue(fieldOptions.value ?? rawFieldOptions, "span_multi regexp");
    const maximumStates = Number(fieldOptions.max_determinized_states ?? context.settings?.["index.max_determinized_states"] ?? 10_000);
    if (!Number.isSafeInteger(maximumStates) || maximumStates < 1) throw badRequest("span_multi regexp [max_determinized_states] must be a positive integer");
    let expression: { test(value: string): boolean };
    try {
      expression = compileLuceneRegex(caseInsensitive ? pattern.toLocaleLowerCase() : pattern, spanRegexpFlags(fieldOptions.flags), maximumStates);
    } catch (error) {
      throw badRequest(error instanceof Error ? error.message : "span_multi regexp pattern is invalid");
    }
    predicate = (token) => expression.test(caseInsensitive ? token.toLocaleLowerCase() : token);
  } else if (type === "fuzzy") {
    const term = scalarQueryValue(fieldOptions.value ?? rawFieldOptions, "span_multi fuzzy");
    const prefixLength = Number(fieldOptions.prefix_length ?? 0);
    if (!Number.isSafeInteger(prefixLength) || prefixLength < 0) throw badRequest("span_multi fuzzy [prefix_length] must be a non-negative integer");
    if (fieldOptions.transpositions !== undefined && typeof fieldOptions.transpositions !== "boolean") {
      throw badRequest("span_multi fuzzy [transpositions] must be a boolean");
    }
    const limit = fuzzyLimit(fieldOptions.fuzziness, term);
    predicate = (token) => token.slice(0, prefixLength) === term.slice(0, prefixLength)
      && editDistance(token, term, fieldOptions.transpositions !== false, limit) <= limit;
  } else {
    const lowerValue = fieldOptions.gt ?? fieldOptions.gte ?? fieldOptions.from;
    const upperValue = fieldOptions.lt ?? fieldOptions.lte ?? fieldOptions.to;
    if (lowerValue === undefined && upperValue === undefined) throw badRequest("span_multi range requires a lower or upper bound");
    const lower = lowerValue === undefined ? undefined : scalarQueryValue(lowerValue, "span_multi range");
    const upper = upperValue === undefined ? undefined : scalarQueryValue(upperValue, "span_multi range");
    if (fieldOptions.include_lower !== undefined && typeof fieldOptions.include_lower !== "boolean") {
      throw badRequest("span_multi range [include_lower] must be a boolean");
    }
    if (fieldOptions.include_upper !== undefined && typeof fieldOptions.include_upper !== "boolean") {
      throw badRequest("span_multi range [include_upper] must be a boolean");
    }
    const lowerInclusive = fieldOptions.gt === undefined && fieldOptions.include_lower !== false;
    const upperInclusive = fieldOptions.lt === undefined && fieldOptions.include_upper !== false;
    predicate = (token) => {
      const aboveLower = lower === undefined || (lowerInclusive ? token >= lower : token > lower);
      const belowUpper = upper === undefined || (upperInclusive ? token <= upper : token < upper);
      return aboveLower && belowUpper;
    };
  }
  const intervals = matchingTokenIntervals(tokens, predicate, field).map((interval) => ({
    ...interval,
    ...(queryBoost === 1 ? {} : { terms: interval.terms.map((entry) => ({ ...entry, boost: queryBoost })) }),
  }));
  return { intervals, field };
}

function buildSpanQuery(
  rawQuery: unknown,
  document: StoredDocument,
  mappings: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
  depth: number,
  allowBoost: boolean,
): SpanQueryResult {
  if (depth > 24) throw badRequest("span query nesting exceeds the supported depth");
  const query = asObject(rawQuery);
  if (!query || Object.keys(query).length !== 1) throw badRequest("each span query must contain exactly one query type");
  const [name, rawBody] = Object.entries(query)[0]!;
  if (!spanQueryTypes.has(name)) throw badRequest(`[${name}] is not a span query`);
  const options = spanQueryOptions(rawBody, name);

  if (name === "span_term") {
    const fields = Object.entries(options).filter(([key]) => key !== "boost" && key !== "_name");
    if (fields.length !== 1) throw badRequest("span_term query requires exactly one field");
    const [field, rawTerm] = fields[0]!;
    const termOptions = fieldValueOptions(rawTerm);
    if (termOptions) onlyKeys(termOptions, ["value", "term", "boost", "_name"], "span_term field");
    const term = scalarQueryValue(termOptions?.value ?? termOptions?.term ?? rawTerm, "span_term");
    const bodyBoost = spanQueryBoost(options.boost, name, allowBoost);
    const valueBoost = spanQueryBoost(termOptions?.boost, name, allowBoost);
    return {
      intervals: spanTermIntervals(field, term, document, mappings, context),
      fields: new Set([field]),
      boost: bodyBoost * valueBoost,
    };
  }

  const boost = spanQueryBoost(options.boost, name, allowBoost);
  if (name === "span_multi") {
    onlyKeys(options, ["match", "boost", "_name"], name);
    if (options.match === undefined) throw badRequest("span_multi query requires [match]");
    const result = spanMultiIntervals(options.match, document, mappings, context);
    return { intervals: result.intervals, fields: new Set([result.field]), boost };
  }
  if (name === "span_field_masking") {
    onlyKeys(options, ["query", "field", "boost", "_name"], name);
    if (options.query === undefined || typeof options.field !== "string" || options.field.length === 0) {
      throw badRequest("span_field_masking query requires [query] and a non-empty [field]");
    }
    const child = buildSpanQuery(options.query, document, mappings, context, depth + 1, false);
    spanFieldTokens(options.field, document, mappings, context);
    return {
      intervals: child.intervals.map((interval) => ({ ...interval, field: options.field as string })),
      fields: new Set([options.field]),
      boost,
    };
  }
  if (name === "span_near" || name === "span_or") {
    onlyKeys(options, name === "span_near" ? ["clauses", "slop", "in_order", "boost", "_name"] : ["clauses", "boost", "_name"], name);
    if (!Array.isArray(options.clauses) || options.clauses.length === 0) throw badRequest(`[${name}] query requires a non-empty [clauses] array`);
    const children = options.clauses.map((clause) => buildSpanQuery(clause, document, mappings, context, depth + 1, false));
    const fields = new Set(children.flatMap((child) => [...child.fields]));
    checkSpanFields(fields, name);
    if (name === "span_or") {
      return { intervals: children.flatMap((child) => child.intervals), fields, boost };
    }
    const slop = options.slop ?? 0;
    if (typeof slop !== "number" || !Number.isSafeInteger(slop) || slop < 0) throw badRequest("span_near [slop] must be a non-negative integer");
    if (options.in_order !== undefined && typeof options.in_order !== "boolean") throw badRequest("span_near [in_order] must be a boolean");
    const ordered = options.in_order === true;
    const intervals: TextInterval[] = [];
    const selected: TextInterval[] = [];
    let expansions = 0;
    const visit = (index: number): void => {
      if (intervals.length >= maximumRuleIntervals || expansions >= maximumRuleIntervals) {
        throw badRequest("span_near query produced too many matching spans");
      }
      if (index === children.length) {
        const orderedSpans = ordered ? selected : [...selected].sort((left, right) => left.start - right.start || left.end - right.end);
        let gaps = 0;
        for (let position = 1; position < orderedSpans.length; position += 1) {
          const previous = orderedSpans[position - 1]!;
          const current = orderedSpans[position]!;
          if (current.start <= previous.end) return;
          gaps += current.start - previous.end - 1;
        }
        if (gaps <= slop) intervals.push(makeInterval([...selected]));
        return;
      }
      for (const interval of children[index]!.intervals) {
        expansions += 1;
        if (expansions > maximumRuleIntervals) throw badRequest("span_near query produced too many matching spans");
        if (ordered && selected.length > 0 && interval.start <= selected.at(-1)!.end) continue;
        if (selected.some((current) => interval.start <= current.end && current.start <= interval.end)) continue;
        selected.push(interval);
        visit(index + 1);
        selected.pop();
      }
    };
    visit(0);
    return { intervals, fields, boost };
  }
  if (name === "span_first") {
    onlyKeys(options, ["match", "end", "boost", "_name"], name);
    if (options.match === undefined) throw badRequest("span_first query requires [match]");
    const end = options.end;
    if (typeof end !== "number" || !Number.isSafeInteger(end) || end < 0) {
      throw badRequest("span_first [end] must be a non-negative integer");
    }
    const child = buildSpanQuery(options.match, document, mappings, context, depth + 1, false);
    return { ...child, intervals: child.intervals.filter((interval) => interval.end < end), boost };
  }
  if (name === "span_not") {
    onlyKeys(options, ["include", "exclude", "pre", "post", "dist", "boost", "_name"], name);
    if (options.include === undefined || options.exclude === undefined) throw badRequest("span_not query requires [include] and [exclude]");
    const include = buildSpanQuery(options.include, document, mappings, context, depth + 1, false);
    const exclude = buildSpanQuery(options.exclude, document, mappings, context, depth + 1, false);
    const fields = new Set([...include.fields, ...exclude.fields]);
    checkSpanFields(fields, name);
    const distance = (value: unknown, name: string): number => {
      if (value === undefined) return 0;
      if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) throw badRequest(`span_not [${name}] must be a non-negative integer`);
      return value;
    };
    const pre = options.dist === undefined ? distance(options.pre, "pre") : distance(options.dist, "dist");
    const post = options.dist === undefined ? distance(options.post, "post") : distance(options.dist, "dist");
    const intervals = include.intervals.filter((interval) => !exclude.intervals.some((excluded) =>
      excluded.start <= interval.end + post && excluded.end >= interval.start - pre));
    return { intervals, fields: include.fields, boost };
  }
  if (name === "span_containing" || name === "span_within") {
    onlyKeys(options, ["big", "little", "boost", "_name"], name);
    if (options.big === undefined || options.little === undefined) throw badRequest(`[${name}] query requires [big] and [little]`);
    const big = buildSpanQuery(options.big, document, mappings, context, depth + 1, false);
    const little = buildSpanQuery(options.little, document, mappings, context, depth + 1, false);
    const fields = new Set([...big.fields, ...little.fields]);
    checkSpanFields(fields, name);
    if (name === "span_containing") {
      return {
        intervals: big.intervals.filter((outer) => little.intervals.some((inner) => outer.start <= inner.start && outer.end >= inner.end)),
        fields: big.fields,
        boost,
      };
    }
    return {
      intervals: little.intervals.filter((inner) => big.intervals.some((outer) => outer.start <= inner.start && outer.end >= inner.end)),
      fields: little.fields,
      boost,
    };
  }
  throw badRequest(`unsupported span query [${name}]`);
}

export function spanQueryScore(
  query: unknown,
  document: StoredDocument,
  mappings: Record<string, unknown> | undefined,
  context: SynonymAnalysisContext,
  scoreTerm: SpanTermScorer,
): number | undefined {
  const result = buildSpanQuery(query, document, mappings, context, 0, true);
  if (result.intervals.length === 0) return undefined;
  const bestScore = Math.max(...result.intervals.map((interval) => interval.terms.reduce(
    (sum, term) => sum + scoreTerm(term.field, term.term) * (term.boost ?? 1),
    0,
  )));
  return (bestScore || 1) * result.boost;
}
