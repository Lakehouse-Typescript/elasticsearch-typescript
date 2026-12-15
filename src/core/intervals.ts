import { analyzedTokens, queryTokenVariants, type SynonymAnalysisContext } from "./analysis.js";
import { badRequest } from "./errors.js";
import { compileLuceneRegex } from "./lucene-regex.js";
import type { StoredDocument } from "./types.js";

interface IntervalTerm {
  field: string;
  term: string;
}

interface TextInterval {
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
