import { performance } from "node:perf_hooks";
import { indexedSource } from "./indexed-source.js";
import { badRequest, ApiError } from "./errors.js";
import { dateMillis } from "./date-query.js";
import { epochNanoseconds, esqlDateFieldValue, evaluateEqlWhere, eqlFieldReferences } from "./esql.js";
import type { ElasticsearchEngine } from "./engine.js";
import type { ResolveIndexOptions } from "./resolve-index.js";
import { setOwnValue, setSafePathValue } from "./safe-path.js";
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
  runtime_mappings?: Record<string, unknown>;
  result_position?: "head" | "tail";
  max_samples_per_key?: number;
  allow_no_indices?: boolean;
  index_options?: ResolveIndexOptions;
  allow_partial_search_results?: boolean;
  allow_partial_sequence_results?: boolean;
  ccs_minimize_roundtrips?: boolean;
}

export interface EqlShardFailure {
  index?: string;
  shard?: number;
  node?: string;
  primary?: boolean;
  status?: number;
  reason: { type: string; reason: string };
}

export interface EqlSearchShardData {
  hits: SearchHit[];
  is_partial: boolean;
  took?: number;
  shard_failures?: EqlShardFailure[];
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
  is_partial: boolean;
  is_running: boolean;
  timed_out: boolean;
  hits: {
    total: { value: number; relation: "eq" | "gte" };
    events?: EqlEventHit[];
    sequences?: EqlSequenceHit[];
  };
  shard_failures?: EqlShardFailure[];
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
  maxspan?: bigint;
  until?: EventClause;
  pipes: EqlPipe[];
}

interface EqlDocument {
  index: string;
  id: string;
  source: Record<string, unknown>;
  querySource: Record<string, unknown>;
  /** The queried fields that are mapped as `date`. */
  dateFields: ReadonlySet<string>;
  fields?: Record<string, unknown[]>;
  timestamp: bigint;
  tiebreaker?: unknown;
}

interface PendingSequence {
  events: Array<{ clauseIndex: number; document: EqlDocument; index: number }>;
  startTimestamp: bigint;
  joinKeys: unknown[];
}

function asObject(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function eqlMappingAtPath(
  mappings: Record<string, unknown>,
  path: string,
  aliases = new Set<string>(),
): { mapping: Record<string, unknown>; nested: boolean } | undefined {
  const runtime = asObject(asObject(mappings.runtime)?.[path]);
  if (runtime) return { mapping: runtime, nested: false };
  let current = mappings;
  let nested = false;
  for (const segment of path.split(".")) {
    const properties = asObject(current.properties) ?? {};
    const fields = asObject(current.fields) ?? {};
    const child = asObject(Object.hasOwn(properties, segment) ? properties[segment] : fields[segment]);
    if (!child) return undefined;
    if (child.type === "nested") nested = true;
    current = child;
  }
  if (current.type === "alias" && typeof current.path === "string") {
    if (aliases.has(path)) return undefined;
    aliases.add(path);
    const target = eqlMappingAtPath(mappings, current.path, aliases);
    return target ? { mapping: target.mapping, nested: nested || target.nested } : undefined;
  }
  return { mapping: current, nested };
}

interface EqlMappingContext {
  mappingsByIndex: Map<string, Record<string, unknown>>;
  settingsByIndex: Map<string, Record<string, unknown>>;
  queryFields: string[];
}

function collectEqlMappedFields(mappings: Record<string, unknown>, names = new Set<string>()): Set<string> {
  const visit = (container: Record<string, unknown>, prefix: string): void => {
    const properties = asObject(container.properties) ?? {};
    for (const [name, rawMapping] of Object.entries(properties)) {
      const mapping = asObject(rawMapping);
      if (!mapping) continue;
      const path = prefix ? `${prefix}.${name}` : name;
      if (mapping.type !== "object" && mapping.type !== "nested" || Object.keys(asObject(mapping.properties) ?? {}).length === 0) {
        names.add(path);
      }
      visit(mapping, path);
      const fields = asObject(mapping.fields) ?? {};
      for (const [fieldName, rawField] of Object.entries(fields)) {
        const field = asObject(rawField);
        if (!field) continue;
        const fieldPath = `${path}.${fieldName}`;
        names.add(fieldPath);
        visit(field, fieldPath);
      }
    }
  };
  visit(mappings, "");
  for (const name of Object.keys(asObject(mappings.runtime) ?? {})) names.add(name);
  return names;
}

function eqlIdentifierAt(value: string, start: number): { name: string; end: number } | undefined {
  const segments: string[] = [];
  let position = start;
  while (position < value.length) {
    if (value[position] === String.fromCharCode(96)) {
      position += 1;
      let segment = "";
      let closed = false;
      while (position < value.length) {
        if (value[position] === String.fromCharCode(96) && value[position + 1] === String.fromCharCode(96)) {
          segment += String.fromCharCode(96);
          position += 2;
        } else if (value[position] === String.fromCharCode(96)) {
          position += 1;
          closed = true;
          break;
        } else segment += value[position++]!;
      }
      if (!closed) return undefined;
      segments.push(segment);
    } else {
      const match = /^[A-Za-z0-9_]+/.exec(value.slice(position));
      if (!match) return undefined;
      segments.push(match[0]);
      position += match[0].length;
    }
    if (value[position] !== ".") break;
    position += 1;
  }
  return segments.length > 0 ? { name: segments.join("."), end: position } : undefined;
}

function findEqlIdentifierPosition(value: string, field: string): number | undefined {
  let quote = "";
  for (let position = 0; position < value.length; position += 1) {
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
      continue;
    }
    if (character === '"' || character === "'") {
      quote = character;
      continue;
    }
    const start = character === "?" ? position + 1 : position;
    const identifier = eqlIdentifierAt(value, start);
    if (!identifier) continue;
    if (identifier.name === field) return start;
    position = identifier.end - 1;
  }
  return undefined;
}

function eqlEditDistance(left: string, right: string): number {
  const previous = Array.from({ length: right.length + 1 }, (_, index) => index);
  for (let leftIndex = 0; leftIndex < left.length; leftIndex += 1) {
    let diagonal = previous[0]!;
    previous[0] = leftIndex + 1;
    for (let rightIndex = 0; rightIndex < right.length; rightIndex += 1) {
      const above = previous[rightIndex + 1]!;
      previous[rightIndex + 1] = Math.min(
        above + 1,
        previous[rightIndex]! + 1,
        diagonal + (left[leftIndex] === right[rightIndex] ? 0 : 1),
      );
      diagonal = above;
    }
  }
  return previous[right.length]!;
}

function unknownEqlFieldError(
  source: string,
  field: string,
  mappings: Record<string, unknown>[],
  position?: number,
): ApiError {
  const fieldPosition = position ?? findEqlIdentifierPosition(source, field) ?? 0;
  const before = source.slice(0, fieldPosition);
  const line = before.split("\n").length;
  const column = fieldPosition - before.lastIndexOf("\n");
  const candidates = new Set<string>();
  for (const root of mappings) collectEqlMappedFields(root, candidates);
  const limit = Math.max(1, Math.floor(field.length / 3));
  const ranked = [...candidates]
    .filter((candidate) => candidate !== field)
    .map((candidate) => ({ candidate, distance: eqlEditDistance(field, candidate) }))
    .filter((entry) => entry.distance <= limit)
    .sort((left, right) => left.distance - right.distance || left.candidate.localeCompare(right.candidate));
  const suggestion = ranked.length > 0 && (ranked.length === 1 || ranked[0]!.distance < ranked[1]!.distance)
    ? `, did you mean [${ranked[0]!.candidate}]?`
    : "";
  return new ApiError(400, "verification_exception",
    `Found 1 problem\nline ${line}:${column}: Unknown column [${field}]${suggestion}`);
}

function validateEqlMappings(
  engine: ElasticsearchEngine,
  indices: string,
  options: EqlSearchOptions,
  query: ParsedEqlQuery,
): EqlMappingContext | undefined {
  let indexMappings: Record<string, unknown>;
  try {
    indexMappings = engine.getMappings(indices, eqlIndexOptions(options));
  } catch (error) {
    if (eqlIndexOptions(options).ignoreUnavailable === true && options.allow_no_indices !== false && error instanceof ApiError
      && error.statusCode === 404 && error.type === "index_not_found_exception") return undefined;
    throw error;
  }
  const mappingsByIndex = new Map<string, Record<string, unknown>>();
  const settingsByIndex = new Map<string, Record<string, unknown>>();
  for (const [index, entry] of Object.entries(indexMappings)) {
    settingsByIndex.set(index, engine.getIndex(index).settings);
    const mappings = asObject(asObject(entry)?.mappings);
    if (mappings) mappingsByIndex.set(index, {
      ...mappings,
      runtime: { ...asObject(mappings.runtime), ...options.runtime_mappings },
    });
  }
  const mappingRoots = [...mappingsByIndex.values()];
  if (mappingRoots.length === 0) return { mappingsByIndex, settingsByIndex, queryFields: [] };

  const conditions = [query.event, ...query.clauses, query.until].flatMap((clause) => clause ? [clause.condition] : []);
  const references = new Map<string, boolean>();
  const fieldPositions = new Map<string, number>();
  for (const condition of conditions) {
    for (const reference of eqlFieldReferences(condition)) {
      references.set(reference.name, (references.get(reference.name) ?? true) && reference.optional);
      if (!fieldPositions.has(reference.name)) {
        const conditionPosition = options.query.indexOf(condition);
        const fieldPosition = findEqlIdentifierPosition(condition, reference.name);
        if (conditionPosition >= 0 && fieldPosition !== undefined) fieldPositions.set(reference.name, conditionPosition + fieldPosition);
      }
    }
  }
  const fieldGroups = [query.by, ...query.clauses.map((clause) => clause.by), ...(query.until ? [query.until.by] : [])];
  for (const fields of fieldGroups) for (const rawField of fields) {
    const optional = rawField.startsWith("?");
    const field = optional ? rawField.slice(1) : rawField;
    references.set(field, (references.get(field) ?? true) && optional);
    if (!fieldPositions.has(field)) {
      const fieldPosition = findEqlIdentifierPosition(options.query, field);
      if (fieldPosition !== undefined) fieldPositions.set(field, fieldPosition);
    }
  }

  const resolve = (field: string): Array<{ mapping: Record<string, unknown>; nested: boolean }> =>
    mappingRoots.flatMap((mappings) => {
      const resolved = eqlMappingAtPath(mappings, field);
      return resolved ? [resolved] : [];
    });
  const validateField = (field: string, optional: boolean): Array<{ mapping: Record<string, unknown>; nested: boolean }> => {
    const resolved = resolve(field);
    if (resolved.length === 0 && !optional) {
      throw unknownEqlFieldError(options.query, field, mappingRoots, fieldPositions.get(field));
    }
    if (resolved.some((entry) => entry.nested)) throw badRequest(`EQL does not support nested field [${field}]`);
    if (resolved.some((entry) => entry.mapping.type === "text")) throw badRequest(`EQL does not support text field [${field}]`);
    return resolved;
  };
  for (const [field, optional] of references) validateField(field, optional);

  if (query.kind !== "sample") {
    const field = options.timestamp_field ?? "@timestamp";
    if (resolve(field).length === 0) throw unknownEqlFieldError(options.query, field, mappingRoots);
  }
  const eventCategoryRequired = [query.event, ...query.clauses, query.until]
    .some((clause) => clause !== undefined && clause.category.toLowerCase() !== "any");
  const queryFields = new Set(references.keys());
  if (eventCategoryRequired) {
    const field = options.event_category_field ?? "event.category";
    const resolved = validateField(field, false);
    queryFields.add(field);
    if (resolved.some((entry) => !["keyword", "constant_keyword", "wildcard"].includes(String(entry.mapping.type)))) {
      throw badRequest(`EQL event category field [${field}] must be mapped as a keyword field`);
    }
  }
  if (query.kind !== "sample") queryFields.add(options.timestamp_field ?? "@timestamp");
  if (options.tiebreaker_field) queryFields.add(options.tiebreaker_field);
  return { mappingsByIndex, settingsByIndex, queryFields: [...queryFields] };
}

function eqlSourceFieldPath(
  mappings: Record<string, unknown>,
  path: string,
  aliases = new Set<string>(),
): string | undefined {
  if (Object.hasOwn(asObject(mappings.runtime) ?? {}, path)) return undefined;
  let mapping = mappings;
  const sourceSegments: string[] = [];
  let usedMultiField = false;
  for (const segment of path.split(".")) {
    const properties = asObject(mapping.properties) ?? {};
    const fields = asObject(mapping.fields) ?? {};
    const isProperty = Object.hasOwn(properties, segment);
    const child = asObject(isProperty ? properties[segment] : fields[segment]);
    if (!child) return undefined;
    if (isProperty) sourceSegments.push(segment);
    else usedMultiField = true;
    mapping = child;
  }
  if (mapping.type === "alias" && typeof mapping.path === "string") {
    if (aliases.has(path)) return undefined;
    aliases.add(path);
    return eqlSourceFieldPath(mappings, mapping.path, aliases);
  }
  return usedMultiField ? sourceSegments.join(".") : path;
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

function parseDuration(value: string): bigint {
  const match = /^(\d+(?:\.\d+)?)(nanos|micros|ms|s|m|h|d)$/.exec(value.trim());
  if (!match) throw badRequest(`EQL maxspan has an invalid duration [${value}]`);
  const factor = {
    nanos: 1n,
    micros: 1_000n,
    ms: 1_000_000n,
    s: 1_000_000_000n,
    m: 60_000_000_000n,
    h: 3_600_000_000_000n,
    d: 86_400_000_000_000n,
  }[match[2] as "nanos" | "micros" | "ms" | "s" | "m" | "h" | "d"];
  const [whole, fraction = ""] = match[1]!.split(".");
  const denominator = 10n ** BigInt(fraction.length);
  const scaled = BigInt(`${whole}${fraction}`) * factor;
  const rounded = scaled / denominator;
  return scaled % denominator * 2n >= denominator ? rounded + 1n : rounded;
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

function parsePrefixModifiers(value: string): { by: string[]; maxspan?: bigint } {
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
  const composite = /^(sequence|sample)\b/i.exec(queryText);
  const parsed = composite
    ? parseCompositeQuery(queryText, composite[1]!.toLowerCase() as "sequence" | "sample")
    : { kind: "event" as const, event: parseEventClause(queryText), clauses: [], by: [] };
  if (parsed.kind === "sample" && parts.length > 0) throw badRequest("Samples do not support pipes yet");
  const pipes = parts.map((part) => {
    const match = /^(head|tail)\s+(\d+)$/i.exec(part);
    if (!match) {
      const pipeName = /^([A-Za-z_][A-Za-z0-9_]*)/.exec(part)?.[1] ?? part;
      if (["count", "filter", "sort", "unique", "unique_count"].includes(pipeName.toLowerCase())) {
        throw badRequest(`Pipe [${pipeName}] is not supported`);
      }
      throw badRequest(`Unrecognized pipe [${pipeName}]`);
    }
    const size = Number(match[2]);
    if (!Number.isSafeInteger(size) || size < 0 || size > 100_000) throw badRequest("EQL pipe size must be between 0 and 100000");
    return { kind: match[1]!.toLowerCase() as "head" | "tail", size };
  });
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
    const value = readPath(document.querySource, field);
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
    const category = readPath(document.querySource, options.event_category_field ?? "event.category");
    if (!sameString(category, clause.category, options.case_sensitive ?? false)) return false;
  }
  return evaluateEqlWhere(clause.condition, document.querySource, options.case_sensitive ?? false, document.dateFields);
}

function eqlValueForError(value: unknown): string {
  if (value === undefined || value === null) return "null";
  if (Array.isArray(value)) return `[${value.map(eqlValueForError).join(", ")}]`;
  if (typeof value === "object") return JSON.stringify(value);
  return String(value);
}

function invalidEqlTimestamp(timestampField: string, value: unknown): ApiError {
  return new ApiError(400, "invalid_argument_exception",
    `Expected timestamp field [${timestampField}] to be mapped as [date] or [date_nanos] and to hold a single value but got [${eqlValueForError(value)}]`);
}

function epochMillisecondsAsNanoseconds(value: number): bigint | undefined {
  if (!Number.isFinite(value)) return undefined;
  const match = /^([+-]?)(\d+)(?:\.(\d+))?(?:e([+-]?\d+))?$/iu.exec(String(value));
  if (!match) return undefined;
  const sign = match[1] === "-" ? -1n : 1n;
  const digits = BigInt(`${match[2]}${match[3] ?? ""}`) * sign;
  const decimalPlaces = (match[3]?.length ?? 0) - Number(match[4] ?? 0);
  const nanosecondShift = 6 - decimalPlaces;
  return nanosecondShift >= 0
    ? digits * (10n ** BigInt(nanosecondShift))
    : digits / (10n ** BigInt(-nanosecondShift));
}

function documentTimestamp(source: Record<string, unknown>, timestampField: string, mappings?: Record<string, unknown>): bigint {
  const rawValue = readPath(source, timestampField);
  const mapping = mappings ? eqlMappingAtPath(mappings, timestampField)?.mapping : undefined;
  if (mapping && !["date", "date_nanos"].includes(String(mapping.type))) {
    throw invalidEqlTimestamp(timestampField, rawValue);
  }
  if (Array.isArray(rawValue)) throw invalidEqlTimestamp(timestampField, rawValue);
  const value = rawValue;
  if (mapping?.type === "date_nanos") {
    const timestamp = typeof value === "number"
      ? epochMillisecondsAsNanoseconds(value)
      : epochNanoseconds(value, "UTC") ?? undefined;
    if (timestamp !== undefined) return timestamp;
    throw invalidEqlTimestamp(timestampField, rawValue);
  }
  const timestamp = dateMillis(value, mapping?.format);
  if (Number.isFinite(timestamp)) return BigInt(Math.trunc(timestamp)) * 1_000_000n;
  throw invalidEqlTimestamp(timestampField, rawValue);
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
    const fields = Object.fromEntries(Object.entries(document.fields ?? {})
      .filter(([name]) => patterns.some((pattern) => wildcardMatch(pattern, name))));
    if (Object.keys(fields).length > 0) hit.fields = fields;
  }
  return hit;
}

function compareDocuments(left: EqlDocument, right: EqlDocument): number {
  if (left.timestamp !== right.timestamp) return left.timestamp < right.timestamp ? -1 : 1;
  const leftHasTiebreaker = left.tiebreaker !== undefined && left.tiebreaker !== null;
  const rightHasTiebreaker = right.tiebreaker !== undefined && right.tiebreaker !== null;
  if (leftHasTiebreaker !== rightHasTiebreaker) return leftHasTiebreaker ? -1 : 1;
  if (leftHasTiebreaker && rightHasTiebreaker) {
    if (typeof left.tiebreaker === "number" && typeof right.tiebreaker === "number" && left.tiebreaker !== right.tiebreaker) {
      return left.tiebreaker - right.tiebreaker;
    }
    const leftValue = String(left.tiebreaker);
    const rightValue = String(right.tiebreaker);
    const compared = Buffer.compare(Buffer.from(leftValue), Buffer.from(rightValue));
    if (compared !== 0) return compared;
  }
  return left.index.localeCompare(right.index) || left.id.localeCompare(right.id);
}

function normalizeDocuments(
  hits: SearchHit[],
  options: EqlSearchOptions,
  mappingContext: EqlMappingContext,
  allowMissingTimestamps = false,
): EqlDocument[] {
  const timestampField = options.timestamp_field ?? "@timestamp";
  const documents = hits.flatMap((hit) => {
    const source = hit._source;
    if (!source) return [];
    const mappings = mappingContext.mappingsByIndex.get(hit._index);
    const querySource = structuredClone(indexedSource(source, mappings, mappingContext.settingsByIndex.get(hit._index)).source);
    for (const name of Object.keys(options.runtime_mappings ?? {})) {
      const values = hit.fields?.[name];
      if (values !== undefined) setSafePathValue(querySource, name, values);
    }
    if (mappings) for (const field of mappingContext.queryFields) {
      if (readPath(querySource, field) !== undefined) continue;
      const sourcePath = eqlSourceFieldPath(mappings, field);
      if (!sourcePath) continue;
      const value = readPath(querySource, sourcePath);
      if (value !== undefined) setSafePathValue(querySource, field, value);
    }
    const timestamp = allowMissingTimestamps ? 0n : documentTimestamp(querySource, timestampField, mappings);
    const dateFields = new Set<string>();
    if (mappings) for (const field of mappingContext.queryFields) {
      const mapping = eqlMappingAtPath(mappings, field)?.mapping;
      const value = mapping?.type === "date" ? readPath(querySource, field) : undefined;
      if (value === undefined || value === null) continue;
      dateFields.add(field);
      setOwnValue(querySource, field, esqlDateFieldValue(value, mapping!.format));
    }
    const tiebreaker = options.tiebreaker_field ? readPath(querySource, options.tiebreaker_field) : undefined;
    if (Array.isArray(tiebreaker) || (tiebreaker !== null && typeof tiebreaker === "object")) {
      throw new ApiError(400, "invalid_argument_exception",
        `Expected tiebreaker field [${options.tiebreaker_field}] to hold a single comparable value but got [${eqlValueForError(tiebreaker)}]`);
    }
    return [{
      index: hit._index,
      id: hit._id,
      source,
      querySource,
      dateFields,
      ...(hit.fields === undefined ? {} : { fields: hit.fields }),
      timestamp,
      ...(tiebreaker === undefined ? {} : { tiebreaker }),
    }];
  });
  return allowMissingTimestamps ? documents : documents.sort(compareDocuments);
}

function eqlFetchRequest(options: EqlSearchOptions): SearchRequest {
  const filter = options.filter === undefined ? [] : Array.isArray(options.filter) ? options.filter : [options.filter];
  const runtimeMappings = options.runtime_mappings ?? {};
  const runtimeFieldNames = Object.keys(runtimeMappings);
  fieldPatterns(options.fields);
  const requestedFieldSelectors = options.fields === undefined ? [] : Array.isArray(options.fields) ? options.fields : [options.fields];
  const fieldSelectors = [...runtimeFieldNames, ...requestedFieldSelectors];
  const request: SearchRequest = {
    query: filter.length > 0 ? { bool: { filter } } : { match_all: {} },
    size: options.fetch_size ?? 1_000,
    sort: [{ _shard_doc: "asc" }],
    scroll: "1m",
    _source: true,
    track_total_hits: true,
    ...(runtimeFieldNames.length > 0 ? { runtime_mappings: runtimeMappings } : {}),
    ...(fieldSelectors.length > 0 ? { fields: fieldSelectors } : {}),
  };
  return request;
}

export function eqlIndexOptions(options: EqlSearchOptions): ResolveIndexOptions {
  const configured = options.index_options ?? {};
  return {
    allowNoIndices: options.allow_no_indices ?? configured.allowNoIndices ?? true,
    ignoreUnavailable: configured.ignoreUnavailable ?? true,
    expandOpen: configured.expandOpen ?? true,
    expandClosed: configured.expandClosed ?? false,
    expandHidden: configured.expandHidden ?? false,
    ...(configured.forbidClosed === undefined ? {} : { forbidClosed: configured.forbidClosed }),
  };
}

export function prepareEqlSearchRequest(
  engine: ElasticsearchEngine,
  indices: string,
  options: EqlSearchOptions,
): SearchRequest {
  const query = parseEqlQuery(options.query);
  validateEqlMappings(engine, indices, options, query);
  return eqlFetchRequest(options);
}

function fetchDocuments(
  engine: ElasticsearchEngine,
  indices: string,
  options: EqlSearchOptions,
  query: ParsedEqlQuery,
  allowMissingTimestamps = false,
  suppliedHits?: SearchHit[],
): EqlDocument[] {
  const mappingContext = validateEqlMappings(engine, indices, options, query);
  if (!mappingContext) return [];
  const request = eqlFetchRequest(options);
  let hits: SearchHit[];
  if (suppliedHits !== undefined) {
    hits = [...suppliedHits];
  } else {
    let result;
    try {
      result = engine.search(indices, request, eqlIndexOptions(options));
    } catch (error) {
      if (eqlIndexOptions(options).ignoreUnavailable === true && options.allow_no_indices !== false
        && error instanceof ApiError && error.statusCode === 404 && error.type === "index_not_found_exception") return [];
      throw error;
    }
    hits = [...result.hits.hits];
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
  }
  if (hits.length > 1_000_000) throw badRequest("EQL search exceeds the maximum event count [1000000]");
  return normalizeDocuments(hits, options, mappingContext, allowMissingTimestamps);
}

function takeResults<T>(results: T[], size: number, position: "head" | "tail"): T[] {
  if (size === 0) return [];
  return position === "head" ? results.slice(0, size) : results.slice(Math.max(0, results.length - size));
}

function resultBase(started: number, count: number): Pick<EqlSearchResult, "took" | "is_partial" | "is_running" | "timed_out" | "hits"> {
  return {
    took: Math.max(0, Math.round(performance.now() - started)),
    is_partial: false,
    is_running: false,
    timed_out: false,
    hits: { total: { value: count, relation: "eq" } },
  };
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
  const maxspanNanos = query.maxspan;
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
        if (maxspanNanos !== undefined && document.timestamp - sequence.startTimestamp > maxspanNanos) continue;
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
        if (maxspanNanos !== undefined && document.timestamp - sequence.startTimestamp > maxspanNanos) states.delete(stateKey);
      }
    }

    for (let positivePosition = positive.length - 1; positivePosition >= 0; positivePosition -= 1) {
      const { clause, clauseIndex } = positive[positivePosition]!;
      if (!matches[docIndex]![clauseIndex]) continue;
      const key = keyFor(document, clause);
      if (!key) continue;
      if (positivePosition === 0) {
        if (firstMissing.length > 0) {
          const earliest = document.timestamp - (maxspanNanos ?? 0n);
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
      if (maxspanNanos !== undefined && document.timestamp - previous.startTimestamp > maxspanNanos) {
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

    for (let clauseIndex = 0; clauseIndex < query.clauses.length; clauseIndex += 1) {
      const missingClause = query.clauses[clauseIndex]!;
      if (!missingClause.missing || !matches[docIndex]![clauseIndex]) continue;
      const nextPositivePosition = positive.findIndex((entry) => entry.clauseIndex > clauseIndex);
      if (nextPositivePosition < 0) {
        for (const [stateKey, sequence] of terminal) {
          const previous = sequence.events[sequence.events.length - 1]!;
          const deadline = sequence.startTimestamp + (maxspanNanos ?? 0n);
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

    invalidateUntil(document, docIndex);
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
  const maxSamples = Math.min(docs.length, options.max_samples_per_key ?? 1);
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
  return { ...resultBase(started, samples.length), hits: { total: { value: samples.length, relation: "eq" }, sequences: takeResults(samples, options.size ?? 10, options.result_position ?? "tail") } };
}

export function validateEqlQuery(query: string): void {
  parseEqlQuery(query);
}

export function isEqlSequenceQuery(query: string): boolean {
  return parseEqlQuery(query).kind === "sequence";
}

export function executeEql(
  engine: ElasticsearchEngine,
  indices: string,
  options: EqlSearchOptions,
  shardData?: EqlSearchShardData,
): EqlSearchResult {
  const started = performance.now();
  const query = parseEqlQuery(options.query);
  const docs = fetchDocuments(engine, indices, options, query, query.kind === "sample", shardData?.hits);
  const result = query.kind === "event"
    ? executeEventQuery(docs, query, options, started)
    : query.kind === "sample"
      ? executeSampleQuery(docs, query, options, started)
      : executeSequenceQuery(docs, query, options, started);
  return shardData === undefined ? result : {
    ...result,
    took: result.took + (shardData.took ?? 0),
    is_partial: shardData.is_partial,
    ...(shardData.is_partial ? {
      hits: { ...result.hits, total: { ...result.hits.total, relation: "gte" as const } },
    } : {}),
    ...(shardData.shard_failures === undefined || shardData.shard_failures.length === 0
      ? {} : { shard_failures: shardData.shard_failures }),
  };
}
