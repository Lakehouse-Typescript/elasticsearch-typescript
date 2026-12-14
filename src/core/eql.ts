import { performance } from "node:perf_hooks";
import { badRequest, ApiError } from "./errors.js";
import { evaluateEqlWhere } from "./esql.js";
import type { ElasticsearchEngine } from "./engine.js";
import type { SearchHit, SearchRequest } from "./types.js";

export interface EqlSearchOptions {
  query: string;
  size?: number;
  case_sensitive?: boolean;
  event_category_field?: string;
  timestamp_field?: string;
  tiebreaker_field?: string;
  fetch_size?: number;
  filter?: unknown;
  fields?: unknown;
  result_position?: "head" | "tail";
  max_samples_per_key?: number;
  allow_no_indices?: boolean;
}

export interface EqlEventHit {
  _index: string;
  _id: string;
  _source: Record<string, unknown>;
  fields?: Record<string, unknown[]>;
}

export interface EqlSequenceHit {
  events: Array<EqlEventHit | { missing: true }>;
  join_keys?: unknown[];
}

export interface EqlSearchResult {
  took: number;
  timed_out: false;
  hits: {
    total: { value: number; relation: "eq" };
    events?: EqlEventHit[];
    sequences?: EqlSequenceHit[];
  };
}

interface EventClause {
  category: string;
  condition: string;
  by: string[];
  runs: number;
  missing: boolean;
}

interface EqlPipe {
  kind: "head" | "tail";
  size: number;
}

interface ParsedEqlQuery {
  kind: "event" | "sequence" | "sample";
  event?: EventClause;
  clauses: EventClause[];
  by: string[];
  maxspan?: number;
  until?: EventClause;
  pipes: EqlPipe[];
}

interface EqlDocument {
  index: string;
  id: string;
  source: Record<string, unknown>;
  timestamp: number;
  tiebreaker?: unknown;
}

interface PendingSequence {
  events: Array<{ clauseIndex: number; document: EqlDocument; index: number }>;
  startTimestamp: number;
  joinKeys: unknown[];
}

function readPath(source: Record<string, unknown>, path: string): unknown {
  let current: unknown = source;
  for (const segment of path.split(".")) {
    if (Array.isArray(current)) {
      current = current.flatMap((entry) => {
        if (entry === null || typeof entry !== "object") return [];
        const child = (entry as Record<string, unknown>)[segment];
        return child === undefined ? [] : [child];
      });
      continue;
    }
    if (current === null || typeof current !== "object" || !(segment in current)) return undefined;
    current = (current as Record<string, unknown>)[segment];
  }
  return current;
}

function unquote(value: string): string {
  const trimmed = value.trim();
  if (trimmed.startsWith("`") && trimmed.endsWith("`")) return trimmed.slice(1, -1).replaceAll("``", "`");
  return trimmed;
}

function splitFields(value: string): string[] {
  return value.split(",").map((field) => field.trim()).filter(Boolean).map((field) => field.startsWith("?") ? `?${unquote(field.slice(1))}` : unquote(field));
}

function findFirstBracket(value: string, start = 0): number {
  let quote = "";
  for (let position = start; position < value.length; position += 1) {
    const character = value[position]!;
    if (quote) {
      if (quote === '"""' && value.startsWith('"""', position)) {
        quote = "";
        position += 2;
      } else if (character === "\\") position += 1;
      else if (quote.length === 1 && character === quote) quote = "";
    } else if (value.startsWith('"""', position)) {
      quote = '"""';
      position += 2;
    } else if (character === '"' || character === "'" || character === String.fromCharCode(96)) quote = character;
    else if (character === "[") return position;
  }
  return -1;
}

function matchingBracket(value: string, open: number): number {
  let quote = "";
  let depth = 0;
  for (let position = open; position < value.length; position += 1) {
    const character = value[position]!;
    if (quote) {
      if (quote === '"""' && value.startsWith('"""', position)) {
        quote = "";
        position += 2;
      } else if (character === "\\") position += 1;
      else if (quote.length === 1 && character === quote) quote = "";
      continue;
    }
    if (value.startsWith('"""', position)) {
      quote = '"""';
      position += 2;
    } else if (character === '"' || character === "'" || character === String.fromCharCode(96)) quote = character;
    else if (character === "[") depth += 1;
    else if (character === "]" && --depth === 0) return position;
  }
  throw badRequest("EQL query contains an unterminated event clause");
}

function parseDuration(value: string): number {
  const match = /^(\d+(?:\.\d+)?)(ms|s|m|h|d)$/.exec(value.trim());
  if (!match) throw badRequest(`EQL maxspan has an invalid duration [${value}]`);
  const factor = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000 }[match[2] as "ms" | "s" | "m" | "h" | "d"];
  return Number(match[1]) * factor;
}

function parseEventClause(value: string): EventClause {
  const match = /^\s*("""[\s\S]*?"""|"(?:\\.|[^"])*"|[A-Za-z_*][A-Za-z0-9_.-]*|\x60(?:\x60\x60|[^\x60])+\x60)\s+where\s+([\s\S]+?)\s*$/i.exec(value);
  if (!match || !match[2]?.trim()) throw badRequest("EQL event clauses require an event category and a WHERE condition");
  let category = match[1]!;
  if (category.startsWith('"""') && category.endsWith('"""')) {
    category = category.slice(3, -3);
  } else if (category.startsWith('"') && category.endsWith('"')) {
    category = category.slice(1, -1).replace(/\\"/g, '"').replace(/\\\\/g, "\\");
  } else {
    category = unquote(category);
  }
  const clause = { category, condition: match[2]!.trim(), by: [], runs: 1, missing: false };
  evaluateEqlWhere(clause.condition, {});
  return clause;
}

function parsePrefixModifiers(value: string): { by: string[]; maxspan?: number } {
  const maxspanMatch = /\bwith\s+maxspan\s*=\s*([^\s]+)/i.exec(value);
  const byMatch = /\bby\s+([\s\S]*?)(?=\s+with\s+|$)/i.exec(value);
  return {
    by: byMatch ? splitFields(byMatch[1]!) : [],
    ...(maxspanMatch ? { maxspan: parseDuration(maxspanMatch[1]!) } : {}),
  };
}

function parseClauseSuffix(value: string, clause: EventClause): EventClause {
  const byMatch = /\bby\s+([\s\S]*?)(?=\s+with\s+|$)/i.exec(value);
  const runsMatch = /\bwith\s+runs\s*=\s*(\d+)/i.exec(value);
  const runs = runsMatch ? Number(runsMatch[1]) : 1;
  if (!Number.isSafeInteger(runs) || runs < 1 || runs > 100) throw badRequest("EQL with runs must be between 1 and 100");
  return { ...clause, by: byMatch ? splitFields(byMatch[1]!) : [], runs };
}

function parseCompositeQuery(query: string, kind: "sequence" | "sample"): ParsedEqlQuery {
  const firstBracket = findFirstBracket(query);
  if (firstBracket < 0) throw badRequest("EQL " + kind + " queries require event clauses in brackets");
  const prefix = query.slice(0, firstBracket).trim();
  const modifierText = prefix.replace(new RegExp("^" + kind + "\\b", "i"), "").trim();
  const modifiers = parsePrefixModifiers(modifierText);
  const clauses: EventClause[] = [];
  let until: EventClause | undefined;
  let position = firstBracket;
  while (position < query.length) {
    while (/\s/.test(query[position] ?? "")) position += 1;
    if (position >= query.length) break;
    const untilMatch = /^until\b/i.exec(query.slice(position));
    if (untilMatch) {
      position += untilMatch[0].length;
      while (/\s/.test(query[position] ?? "")) position += 1;
      if (query[position] !== "[") throw badRequest("EQL until requires an event clause in brackets");
      const end = matchingBracket(query, position);
      until = parseEventClause(query.slice(position + 1, end));
      position = end + 1;
      if (query.slice(position).trim()) throw badRequest("EQL until must be the final sequence clause");
      break;
    }
    let missing = false;
    if (query[position] === "!") {
      missing = true;
      position += 1;
      while (/\s/.test(query[position] ?? "")) position += 1;
    }
    if (query[position] !== "[") throw badRequest("EQL " + kind + " query contains unexpected text [" + query.slice(position).trim() + "]");
    const end = matchingBracket(query, position);
    const rawClause = query.slice(position + 1, end).trim();
    let suffixEnd = end + 1;
    while (suffixEnd < query.length) {
      if (query[suffixEnd] === "[" || query[suffixEnd] === "!") break;
      if (/^until\b/i.test(query.slice(suffixEnd))) break;
      suffixEnd += 1;
    }
    const suffix = query.slice(end + 1, suffixEnd).trim();
    const clause = parseClauseSuffix(suffix, parseEventClause(rawClause));
    if (missing && clause.runs !== 1) throw badRequest("EQL missing-event clauses cannot use [with runs]");
    if (kind === "sample" && (missing || clause.runs !== 1)) throw badRequest("EQL sample queries do not support missing events or [with runs]");
    for (let run = 0; run < clause.runs; run += 1) clauses.push({ ...clause, runs: 1, missing });
    position = suffixEnd;
  }
  const positiveClauses = clauses.filter((clause) => !clause.missing);
  if (positiveClauses.length === 0) throw badRequest("EQL " + kind + " queries require at least one positive event clause");
  if (kind === "sample" && clauses.length > 5) throw badRequest("EQL sample queries support at most five event clauses");
  if (kind === "sample" && modifiers.maxspan !== undefined) throw badRequest("EQL sample queries do not support [with maxspan]");
  if (kind === "sample" && modifiers.by.length === 0 && clauses.every((clause) => clause.by.length === 0)) {
    throw badRequest("EQL sample queries require at least one BY field");
  }
  if (kind === "sequence" && clauses.some((clause) => clause.missing) && modifiers.maxspan === undefined) {
    throw badRequest("EQL sequence queries with missing-event clauses require [with maxspan]");
  }
  if (until && kind !== "sequence") throw badRequest("EQL until is only available for sequence queries");
  return { kind, clauses, by: modifiers.by, pipes: [], ...(modifiers.maxspan === undefined ? {} : { maxspan: modifiers.maxspan }), ...(until ? { until } : {}) };
}

function splitEqlPipes(query: string): string[] {
  const parts: string[] = [];
  let start = 0;
  let quote = "";
  let depth = 0;
  for (let position = 0; position < query.length; position += 1) {
    const character = query[position]!;
    if (quote) {
      if (quote === '"""' && query.startsWith('"""', position)) {
        quote = "";
        position += 2;
      } else if (character === "\\") position += 1;
      else if (quote.length === 1 && character === quote) {
        if (quote === String.fromCharCode(96) && query[position + 1] === quote) position += 1;
        else quote = "";
      }
      continue;
    }
    if (query.startsWith('"""', position)) {
      quote = '"""';
      position += 2;
    } else if (character === '"' || character === "'" || character === String.fromCharCode(96)) quote = character;
    else if (character === "(" || character === "[") depth += 1;
    else if (character === ")" || character === "]") depth = Math.max(0, depth - 1);
    else if (character === "|" && depth === 0 && query[position - 1] !== "|" && query[position + 1] !== "|") {
      parts.push(query.slice(start, position).trim());
      start = position + 1;
    }
  }
  parts.push(query.slice(start).trim());
  return parts;
}

function parseEqlQuery(query: string): ParsedEqlQuery {
  const trimmed = query.trim().replace(/;\s*$/, "");
  if (!trimmed) throw badRequest("EQL query must be a non-empty string");
  const parts = splitEqlPipes(trimmed);
  const queryText = parts.shift()!;
  const pipes = parts.map((part) => {
    const match = /^(head|tail)\s+(\d+)$/i.exec(part);
    if (!match) throw badRequest("EQL supports [head] and [tail] pipes with an integer size");
    const size = Number(match[2]);
    if (!Number.isSafeInteger(size) || size < 0 || size > 100_000) throw badRequest("EQL pipe size must be between 0 and 100000");
    return { kind: match[1]!.toLowerCase() as "head" | "tail", size };
  });
  const composite = /^(sequence|sample)\b/i.exec(queryText);
  const parsed = composite
    ? parseCompositeQuery(queryText, composite[1]!.toLowerCase() as "sequence" | "sample")
    : { kind: "event" as const, event: parseEventClause(queryText), clauses: [], by: [] };
  if (parsed.kind === "sample" && pipes.length > 0) throw badRequest("EQL pipes are not supported for sample queries");
  return { ...parsed, pipes };
}

function stableValue(value: unknown): string {
  return JSON.stringify(value === undefined ? null : value);
}

function keyValues(document: EqlDocument, fields: string[]): { values: unknown[]; key: string } | undefined {
  const values: unknown[] = [];
  for (const rawField of fields) {
    const optional = rawField.startsWith("?");
    const field = optional ? rawField.slice(1) : rawField;
    const value = readPath(document.source, field);
    if ((value === undefined || value === null) && !optional) return undefined;
    values.push(value ?? null);
  }
  return { values, key: stableValue(values) };
}

function sameString(left: unknown, right: unknown, caseSensitive: boolean): boolean {
  const leftValues = Array.isArray(left) ? left.flatMap((entry) => Array.isArray(entry) ? entry : [entry]) : [left];
  const rightValues = Array.isArray(right) ? right.flatMap((entry) => Array.isArray(entry) ? entry : [entry]) : [right];
  return leftValues.some((leftValue) => rightValues.some((rightValue) => {
    if (leftValue === null || leftValue === undefined || rightValue === null || rightValue === undefined) return false;
    const leftText = String(leftValue);
    const rightText = String(rightValue);
    return caseSensitive ? leftText === rightText : leftText.toLocaleLowerCase() === rightText.toLocaleLowerCase();
  }));
}

function matchesClause(
  document: EqlDocument,
  clause: EventClause,
  options: EqlSearchOptions,
): boolean {
  if (clause.category.toLowerCase() !== "any") {
    const category = readPath(document.source, options.event_category_field ?? "event.category");
    if (!sameString(category, clause.category, options.case_sensitive ?? false)) return false;
  }
  return evaluateEqlWhere(clause.condition, document.source, options.case_sensitive ?? false);
}

function documentTimestamp(document: SearchHit, timestampField: string): number {
  const source = document._source ?? {};
  const value = readPath(source, timestampField);
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (typeof value === "string") {
    const timestamp = Date.parse(value);
    if (Number.isFinite(timestamp)) return timestamp;
  }
  return Number.NaN;
}

function flattenSource(value: unknown, prefix = ""): Array<{ name: string; value: unknown }> {
  if (Array.isArray(value)) return value.flatMap((entry) => flattenSource(entry, prefix));
  if (value !== null && typeof value === "object") {
    return Object.entries(value as Record<string, unknown>).flatMap(([key, child]) => flattenSource(child, prefix ? `${prefix}.${key}` : key));
  }
  return prefix ? [{ name: prefix, value }] : [];
}

function fieldPatterns(value: unknown): string[] {
  const fields = Array.isArray(value) ? value : value === undefined ? [] : [value];
  return fields.flatMap((field) => {
    if (typeof field === "string") return [field];
    if (field && typeof field === "object" && typeof (field as Record<string, unknown>).field === "string") {
      return [(field as Record<string, unknown>).field as string];
    }
    throw badRequest("EQL [fields] must contain field names or field objects");
  });
}

function wildcardMatch(pattern: string, value: string): boolean {
  const regexMeta = ".+^$()|[]{}" + "\\";
  const escaped = [...pattern].map((character) => {
    if (character === "*") return ".*";
    if (character === "?") return ".";
    return regexMeta.includes(character) ? "\\" + character : character;
  }).join("");
  return new RegExp("^" + escaped + "$").test(value);
}

function eventHit(document: EqlDocument, options: EqlSearchOptions): EqlEventHit {
  const hit: EqlEventHit = { _index: document.index, _id: document.id, _source: document.source };
  const patterns = fieldPatterns(options.fields);
  if (patterns.length > 0) {
    const fields: Record<string, unknown[]> = {};
    for (const { name, value } of flattenSource(document.source)) {
      if (!patterns.some((pattern) => wildcardMatch(pattern, name))) continue;
      (fields[name] ??= []).push(value);
    }
    if (Object.keys(fields).length > 0) hit.fields = fields;
  }
  return hit;
}

function compareDocuments(left: EqlDocument, right: EqlDocument, caseSensitive: boolean): number {
  if (left.timestamp !== right.timestamp) return left.timestamp - right.timestamp;
  if (left.tiebreaker !== undefined && right.tiebreaker !== undefined) {
    if (typeof left.tiebreaker === "number" && typeof right.tiebreaker === "number" && left.tiebreaker !== right.tiebreaker) {
      return left.tiebreaker - right.tiebreaker;
    }
    const leftValue = String(left.tiebreaker);
    const rightValue = String(right.tiebreaker);
    const compared = caseSensitive ? leftValue.localeCompare(rightValue) : leftValue.toLocaleLowerCase().localeCompare(rightValue.toLocaleLowerCase());
    if (compared !== 0) return compared;
  }
  return left.index.localeCompare(right.index) || left.id.localeCompare(right.id);
}

function normalizeDocuments(hits: SearchHit[], options: EqlSearchOptions): EqlDocument[] {
  const timestampField = options.timestamp_field ?? "@timestamp";
  return hits.flatMap((hit) => {
    const source = hit._source;
    if (!source) return [];
    const timestamp = documentTimestamp(hit, timestampField);
    if (!Number.isFinite(timestamp)) return [];
    const tiebreaker = options.tiebreaker_field ? readPath(source, options.tiebreaker_field) : undefined;
    return [{ index: hit._index, id: hit._id, source, timestamp, ...(tiebreaker === undefined ? {} : { tiebreaker }) }];
  }).sort((left, right) => compareDocuments(left, right, options.case_sensitive ?? false));
}

function fetchDocuments(engine: ElasticsearchEngine, indices: string, options: EqlSearchOptions): EqlDocument[] {
  const filter = options.filter === undefined ? [] : Array.isArray(options.filter) ? options.filter : [options.filter];
  const request: SearchRequest = {
    query: filter.length > 0 ? { bool: { filter } } : { match_all: {} },
    size: options.fetch_size ?? 1_000,
    scroll: "1m",
    _source: true,
    track_total_hits: true,
  };
  let result;
  try {
    result = engine.search(indices, request);
  } catch (error) {
    if (options.allow_no_indices !== false && error instanceof ApiError && error.statusCode === 404 && error.type === "index_not_found_exception") return [];
    throw error;
  }
  const hits = [...result.hits.hits];
  const scrollId = result._scroll_id;
  try {
    while (scrollId && hits.length < result.hits.total.value) {
      const page = engine.scroll(scrollId, "1m");
      if (page.hits.hits.length === 0) break;
      hits.push(...page.hits.hits);
      if (hits.length > 1_000_000) throw badRequest("EQL search exceeds the maximum event count [1000000]");
    }
  } finally {
    if (scrollId) engine.clearScroll(scrollId);
  }
  return normalizeDocuments(hits, options);
}

function takeResults<T>(results: T[], size: number, position: "head" | "tail"): T[] {
  if (size === 0) return [];
  return position === "head" ? results.slice(0, size) : results.slice(Math.max(0, results.length - size));
}

function resultBase(started: number, count: number): Pick<EqlSearchResult, "took" | "timed_out" | "hits"> {
  return { took: Math.max(0, Math.round(performance.now() - started)), timed_out: false, hits: { total: { value: count, relation: "eq" } } };
}

function applyEqlPipes<T>(values: T[], pipes: EqlPipe[]): T[] {
  let result = values;
  for (const pipe of pipes) {
    if (pipe.size === 0) result = [];
    else if (pipe.kind === "head") result = result.slice(0, pipe.size);
    else result = result.slice(Math.max(0, result.length - pipe.size));
  }
  return result;
}

function executeEventQuery(
  docs: EqlDocument[],
  query: ParsedEqlQuery,
  options: EqlSearchOptions,
  started: number,
): EqlSearchResult {
  const matches = applyEqlPipes(docs.filter((document) => matchesClause(document, query.event!, options)), query.pipes);
  const size = options.size ?? 10;
  const selected = takeResults(matches, size, options.result_position ?? "tail");
  return { ...resultBase(started, matches.length), hits: { total: { value: matches.length, relation: "eq" }, events: selected.map((document) => eventHit(document, options)) } };
}

function sequenceFields(query: ParsedEqlQuery, clause: EventClause): string[] {
  return [...query.by, ...clause.by];
}

function executeSequenceQuery(
  docs: EqlDocument[],
  query: ParsedEqlQuery,
  options: EqlSearchOptions,
  started: number,
): EqlSearchResult {
  const matches = docs.map((document) => query.clauses.map((clause) => matchesClause(document, clause, options)));
  const positive = query.clauses.flatMap((clause, clauseIndex) =>
    clause.missing ? [] : [{ clause, clauseIndex }]);
  const pending = new Map<number, Map<string, PendingSequence>>(
    positive.slice(0, -1).map(({ clauseIndex }) => [clauseIndex, new Map<string, PendingSequence>()]),
  );
  const terminal = new Map<string, PendingSequence>();
  const sequences: EqlSequenceHit[] = [];
  const firstPositive = positive[0]!;
  const lastPositive = positive[positive.length - 1]!;
  const firstMissing = query.clauses.flatMap((clause, index) =>
    clause.missing && index < firstPositive.clauseIndex ? [index] : []);
  const trailingMissing = query.clauses.flatMap((clause, index) =>
    clause.missing && index > lastPositive.clauseIndex ? [index] : []);

  const keyFor = (document: EqlDocument, clause: EventClause) =>
    keyValues(document, sequenceFields(query, clause));

  const renderSequence = (sequence: PendingSequence): EqlSequenceHit => {
    const selected = new Map(sequence.events.map((entry) => [entry.clauseIndex, entry.document]));
    const events: Array<EqlEventHit | { missing: true }> = [];
    for (let clauseIndex = 0; clauseIndex < query.clauses.length; clauseIndex += 1) {
      const clause = query.clauses[clauseIndex]!;
      if (clause.missing) events.push({ missing: true });
      else {
        const document = selected.get(clauseIndex);
        if (document) events.push(eventHit(document, options));
      }
    }
    return {
      events,
      ...(sequence.joinKeys.length > 0 ? { join_keys: sequence.joinKeys } : {}),
    };
  };

  const sameMissingKey = (document: EqlDocument, clauseIndex: number, sequence: PendingSequence): boolean => {
    const clause = query.clauses[clauseIndex]!;
    const missingKey = keyFor(document, clause);
    const sequenceKey = keyFor(sequence.events[sequence.events.length - 1]!.document, clause);
    return missingKey !== undefined && sequenceKey?.key === missingKey.key;
  };

  const invalidateUntil = (document: EqlDocument, docIndex: number): void => {
    if (!query.until || !matchesClause(document, query.until, options)) return;
    const fields = [...query.by, ...query.until.by];
    const untilKey = keyValues(document, fields);
    for (const [clauseIndex, states] of pending) {
      const nextPosition = positive.findIndex((entry) => entry.clauseIndex === clauseIndex) + 1;
      const nextClauseIndex = positive[nextPosition]?.clauseIndex;
      if (nextClauseIndex === undefined) continue;
      for (const [stateKey, sequence] of states) {
        const previous = sequence.events[sequence.events.length - 1]!;
        if (docIndex <= previous.index) continue;
        if (query.maxspan !== undefined && document.timestamp - sequence.startTimestamp > query.maxspan) continue;
        if (fields.length === 0) {
          states.delete(stateKey);
          continue;
        }
        const previousKey = keyValues(previous.document, fields);
        if (untilKey && previousKey?.key === untilKey.key) states.delete(stateKey);
      }
    }
  };

  for (let docIndex = 0; docIndex < docs.length; docIndex += 1) {
    const document = docs[docIndex]!;
    for (const states of pending.values()) {
      for (const [stateKey, sequence] of states) {
        if (query.maxspan !== undefined && document.timestamp - sequence.startTimestamp > query.maxspan) states.delete(stateKey);
      }
    }

    invalidateUntil(document, docIndex);

    for (let clauseIndex = 0; clauseIndex < query.clauses.length; clauseIndex += 1) {
      const missingClause = query.clauses[clauseIndex]!;
      if (!missingClause.missing || !matches[docIndex]![clauseIndex]) continue;
      const nextPositivePosition = positive.findIndex((entry) => entry.clauseIndex > clauseIndex);
      if (nextPositivePosition < 0) {
        for (const [stateKey, sequence] of terminal) {
          const previous = sequence.events[sequence.events.length - 1]!;
          const deadline = sequence.startTimestamp + (query.maxspan ?? 0);
          if (docIndex > previous.index && document.timestamp <= deadline && sameMissingKey(document, clauseIndex, sequence)) {
            terminal.delete(stateKey);
          }
        }
        continue;
      }
      if (nextPositivePosition === 0) continue;
      const previousClauseIndex = positive[nextPositivePosition - 1]!.clauseIndex;
      const states = pending.get(previousClauseIndex);
      if (!states) continue;
      for (const [stateKey, sequence] of states) {
        const previous = sequence.events[sequence.events.length - 1]!;
        if (docIndex > previous.index && sameMissingKey(document, clauseIndex, sequence)) states.delete(stateKey);
      }
    }

    for (let positivePosition = positive.length - 1; positivePosition >= 0; positivePosition -= 1) {
      const { clause, clauseIndex } = positive[positivePosition]!;
      if (!matches[docIndex]![clauseIndex]) continue;
      const key = keyFor(document, clause);
      if (!key) continue;
      if (positivePosition === 0) {
        if (firstMissing.length > 0) {
          const earliest = document.timestamp - (query.maxspan ?? 0);
          const hasEarlierMissing = firstMissing.some((missingIndex) =>
            docs.slice(0, docIndex).some((prior, priorIndex) =>
              prior.timestamp >= earliest && matches[priorIndex]![missingIndex]
              && keyFor(prior, query.clauses[missingIndex]!)?.key === keyFor(document, query.clauses[missingIndex]!)?.key));
          if (hasEarlierMissing) continue;
        }
        const sequence: PendingSequence = {
          events: [{ clauseIndex, document, index: docIndex }],
          startTimestamp: document.timestamp,
          joinKeys: key.values,
        };
        if (positive.length === 1) {
          if (trailingMissing.length > 0) terminal.set(key.key, sequence);
          else sequences.push(renderSequence(sequence));
        } else {
          pending.get(clauseIndex)!.set(key.key, sequence);
        }
        continue;
      }

      const previousClauseIndex = positive[positivePosition - 1]!.clauseIndex;
      const previous = pending.get(previousClauseIndex)?.get(key.key);
      if (!previous) continue;
      if (query.maxspan !== undefined && document.timestamp - previous.startTimestamp > query.maxspan) {
        pending.get(previousClauseIndex)!.delete(key.key);
        continue;
      }
      const sequence: PendingSequence = {
        events: [...previous.events, { clauseIndex, document, index: docIndex }],
        startTimestamp: previous.startTimestamp,
        joinKeys: previous.joinKeys,
      };
      if (positivePosition === positive.length - 1) {
        if (trailingMissing.length > 0) terminal.set(key.key, sequence);
        else sequences.push(renderSequence(sequence));
      } else {
        pending.get(clauseIndex)!.set(key.key, sequence);
      }
    }
  }

  for (const sequence of terminal.values()) sequences.push(renderSequence(sequence));
  const piped = applyEqlPipes(sequences, query.pipes);
  const selected = takeResults(piped, options.size ?? 10, options.result_position ?? "tail");
  return { ...resultBase(started, piped.length), hits: { total: { value: piped.length, relation: "eq" }, sequences: selected } };
}

function executeSampleQuery(
  docs: EqlDocument[],
  query: ParsedEqlQuery,
  options: EqlSearchOptions,
  started: number,
): EqlSearchResult {
  const groups = new Map<string, { joinKeys: unknown[]; events: EqlDocument[][] }>();
  const maxSamples = Math.max(1, Math.min(100, options.max_samples_per_key ?? 1));
  for (const document of docs) {
    for (let position = 0; position < query.clauses.length; position += 1) {
      const clause = query.clauses[position]!;
      if (!matchesClause(document, clause, options)) continue;
      const key = keyValues(document, sequenceFields(query, clause));
      if (!key || key.values.length === 0) continue;
      let group = groups.get(key.key);
      if (!group) {
        group = { joinKeys: key.values, events: query.clauses.map(() => []) };
        groups.set(key.key, group);
      }
      if (group.events[position]!.length < maxSamples) group.events[position]!.push(document);
    }
  }
  const samples: EqlSequenceHit[] = [];
  for (const group of groups.values()) {
    if (group.events.some((events) => events.length === 0)) continue;
    const count = Math.min(maxSamples, ...group.events.map((events) => events.length));
    for (let position = 0; position < count; position += 1) {
      samples.push({ events: group.events.map((events) => eventHit(events[position]!, options)), join_keys: group.joinKeys });
    }
  }
  const selected = takeResults(samples, options.size ?? 10, options.result_position ?? "tail");
  return { ...resultBase(started, samples.length), hits: { total: { value: samples.length, relation: "eq" }, sequences: selected } };
}

export function validateEqlQuery(query: string): void {
  parseEqlQuery(query);
}

export function executeEql(
  engine: ElasticsearchEngine,
  indices: string,
  options: EqlSearchOptions,
): EqlSearchResult {
  const started = performance.now();
  const query = parseEqlQuery(options.query);
  const docs = fetchDocuments(engine, indices, options);
  if (query.kind === "event") return executeEventQuery(docs, query, options, started);
  if (query.kind === "sample") return executeSampleQuery(docs, query, options, started);
  return executeSequenceQuery(docs, query, options, started);
}
