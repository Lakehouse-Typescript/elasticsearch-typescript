import { badRequest } from "./errors.js";
import { indexedDocument } from "./indexed-source.js";
import { analyzedTokens } from "./analysis.js";
import { compileLuceneRegex } from "./lucene-regex.js";
import { ownValue } from "./safe-path.js";
import { encodeGeohash, geohashLevelsForPrecision, geohashNeighbors, parseGeoPoints, type GeoPoint } from "./geo.js";
import type { SearchIndexState, SearchRequest } from "./types.js";

interface SuggestToken {
  text: string;
  term: string;
  offset: number;
  length: number;
  shingle?: boolean;
}

interface ShardTermDictionary {
  documentCount: number;
  frequencies: Map<string, number>;
}

function asObject(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function integerOption(options: Record<string, unknown>, name: string, fallback: number, minimum: number, maximum = Number.MAX_SAFE_INTEGER): number {
  const value = options[name] === undefined ? fallback : Number(options[name]);
  if (!Number.isSafeInteger(value) || value < minimum || value > maximum) {
    throw badRequest(`term suggester [${name}] must be an integer between [${minimum}] and [${maximum}]`);
  }
  return value;
}

function numberOption(options: Record<string, unknown>, name: string, fallback: number, minimum: number, maximum: number): number {
  const value = options[name] === undefined ? fallback : Number(options[name]);
  if (!Number.isFinite(value) || value < minimum || value > maximum) {
    throw badRequest(`term suggester [${name}] must be a number between [${minimum}] and [${maximum}]`);
  }
  return value;
}

function frequencyThreshold(value: unknown, fallback: number, documentCount: number, name: string): number {
  const rawValue = value === undefined ? fallback : value;
  if (typeof rawValue === "string" && rawValue.endsWith("%")) {
    const percentage = Number(rawValue.slice(0, -1));
    if (!Number.isFinite(percentage) || percentage < 0 || percentage > 100) {
      throw badRequest(`term suggester [${name}] must be a non-negative frequency or percentage`);
    }
    return documentCount * percentage / 100;
  }
  const number = Number(rawValue);
  if (!Number.isFinite(number) || number < 0) {
    throw badRequest(`term suggester [${name}] must be a non-negative frequency or percentage`);
  }
  return number >= 1 ? number : documentCount * number;
}

function suggestionTokens(text: string): SuggestToken[] {
  const tokens: SuggestToken[] = [];
  for (const match of text.matchAll(/[\p{L}\p{N}_]+/gu)) {
    const tokenText = match[0];
    const offset = match.index;
    tokens.push({ text: tokenText, term: tokenText.toLocaleLowerCase(), offset, length: tokenText.length });
  }
  return tokens;
}

function indexedTerms(indices: SearchIndexState[], fieldName: string): ShardTermDictionary[] {
  const shards: ShardTermDictionary[] = [];
  for (const index of indices) {
    const field = index.invertedIndex.fields.get(fieldName);
    if (!field) continue;
    shards.push({
      documentCount: field.documents.size,
      frequencies: new Map([...field.postings].map(([term, posting]) => [term, posting.size])),
    });
  }
  return shards;
}

function levenshtein(left: string, right: string): number {
  const leftCharacters = Array.from(left);
  const rightCharacters = Array.from(right);
  let previous = Array.from({ length: rightCharacters.length + 1 }, (_, index) => index);
  for (let leftIndex = 1; leftIndex <= leftCharacters.length; leftIndex += 1) {
    const current = [leftIndex];
    for (let rightIndex = 1; rightIndex <= rightCharacters.length; rightIndex += 1) {
      const cost = leftCharacters[leftIndex - 1] === rightCharacters[rightIndex - 1] ? 0 : 1;
      current[rightIndex] = Math.min(
        current[rightIndex - 1]! + 1,
        previous[rightIndex]! + 1,
        previous[rightIndex - 1]! + cost,
      );
    }
    previous = current;
  }
  return previous[rightCharacters.length]!;
}

function damerauLevenshtein(left: string, right: string): number {
  const leftCharacters = Array.from(left);
  const rightCharacters = Array.from(right);
  const matrix = Array.from(
    { length: leftCharacters.length + 1 },
    () => Array.from({ length: rightCharacters.length + 1 }, () => 0),
  );
  for (let leftIndex = 0; leftIndex <= leftCharacters.length; leftIndex += 1) matrix[leftIndex]![0] = leftIndex;
  for (let rightIndex = 0; rightIndex <= rightCharacters.length; rightIndex += 1) matrix[0]![rightIndex] = rightIndex;
  for (let leftIndex = 1; leftIndex <= leftCharacters.length; leftIndex += 1) {
    for (let rightIndex = 1; rightIndex <= rightCharacters.length; rightIndex += 1) {
      const cost = leftCharacters[leftIndex - 1] === rightCharacters[rightIndex - 1] ? 0 : 1;
      matrix[leftIndex]![rightIndex] = Math.min(
        matrix[leftIndex - 1]![rightIndex]! + 1,
        matrix[leftIndex]![rightIndex - 1]! + 1,
        matrix[leftIndex - 1]![rightIndex - 1]! + cost,
      );
      if (leftIndex > 1 && rightIndex > 1
        && leftCharacters[leftIndex - 1] === rightCharacters[rightIndex - 2]
        && leftCharacters[leftIndex - 2] === rightCharacters[rightIndex - 1]) {
        matrix[leftIndex]![rightIndex] = Math.min(
          matrix[leftIndex]![rightIndex]!,
          matrix[leftIndex - 2]![rightIndex - 2]! + cost,
        );
      }
    }
  }
  return matrix[leftCharacters.length]![rightCharacters.length]!;
}

interface CompletionInput {
  text: string;
  weight: number;
  contexts?: Record<string, unknown>;
}

interface CompletionContextMapping {
  name: string;
  type: "category" | "geo";
  path?: string;
  precision?: number;
  default?: unknown;
}

interface CompletionContextClause {
  type: "category" | "geo";
  context: string | { lat: number; lon: number };
  boost: number;
  prefix?: boolean;
  precision?: number;
  neighborPrecisions?: number[];
}

interface CompletionOption {
  text: string;
  index: string;
  id: string;
  score: number;
  queryQuality: number;
  source: Record<string, unknown>;
}

interface CompletionQuery {
  type: "prefix" | "regex";
  value: string;
}

interface CompletionFuzzyOptions {
  fuzziness: number | { low: number; high: number };
  transpositions: boolean;
  minLength: number;
  prefixLength: number;
  unicodeAware: boolean;
}

interface CompletionRegexOptions {
  flags: Set<string>;
  maxDeterminizedStates: number;
}

function fieldMapping(mappings: Record<string, unknown>, path: string): Record<string, unknown> | undefined {
  let current: Record<string, unknown> = mappings;
  for (const segment of path.split(".")) {
    const properties = asObject(current.properties) ?? {};
    const fields = asObject(current.fields) ?? {};
    const child = ownValue(properties, segment) ?? ownValue(fields, segment);
    const mapping = asObject(child);
    if (!mapping) return undefined;
    current = mapping;
  }
  return current;
}

function fieldValue(source: Record<string, unknown>, path: string): unknown {
  const segments = path.split(".");
  const read = (current: unknown, position: number): unknown => {
    if (position === segments.length) return current;
    if (Array.isArray(current)) return current.flatMap((entry) => {
      const value = read(entry, position);
      return value === undefined ? [] : [value];
    });
    const object = asObject(current);
    if (!object || !(segments[position]! in object)) return undefined;
    return read(object[segments[position]!], position + 1);
  };
  return read(source, 0);
}

function flatten(value: unknown): unknown[] {
  return Array.isArray(value) ? value.flatMap(flatten) : [value];
}

function completionContextMappings(mapping: Record<string, unknown>, field: string): CompletionContextMapping[] {
  if (mapping.contexts === undefined) return [];
  if (!Array.isArray(mapping.contexts) || mapping.contexts.length > 10) {
    throw badRequest(`completion field [${field}] [contexts] must be an array with at most [10] entries`);
  }
  const names = new Set<string>();
  return mapping.contexts.map((rawContext, index) => {
    const context = asObject(rawContext);
    if (!context || typeof context.name !== "string" || context.name.length === 0
      || (context.type !== "category" && context.type !== "geo")) {
      throw badRequest(`completion field [${field}] [contexts][${index}] requires a non-empty [name] and a [category] or [geo] type`);
    }
    if (names.has(context.name)) throw badRequest(`completion field [${field}] has duplicate context name [${context.name}]`);
    names.add(context.name);
    if (context.path !== undefined && (typeof context.path !== "string" || context.path.length === 0)) {
      throw badRequest(`completion field [${field}] context [${context.name}] [path] must be a non-empty string`);
    }
    const supportedOptions = context.type === "category"
      ? new Set(["name", "type", "path", "default"])
      : new Set(["name", "type", "path", "precision"]);
    const unknownOption = Object.keys(context).find((key) => !supportedOptions.has(key));
    if (unknownOption) throw badRequest(`completion field [${field}] context [${context.name}] has unknown parameter [${unknownOption}]`);
    if (context.type === "category") {
      if (context.default !== undefined && typeof context.default !== "string" && typeof context.default !== "number") {
        throw badRequest(`completion field [${field}] category context [${context.name}] [default] must be a string or number`);
      }
      return {
        name: context.name,
        type: context.type,
        ...(context.path === undefined ? {} : { path: context.path }),
        ...(context.default === undefined ? {} : { default: String(context.default) }),
      };
    }
    if (context.default !== undefined) {
      throw badRequest(`completion field [${field}] geo context [${context.name}] does not support [default]`);
    }
    let precision: number;
    try {
      precision = geohashLevelsForPrecision(context.precision ?? 6);
    } catch (error) {
      throw badRequest(`completion field [${field}] geo context [${context.name}] has invalid [precision]: ${error instanceof Error ? error.message : String(error)}`);
    }
    return {
      name: context.name,
      type: context.type,
      ...(context.path === undefined ? {} : { path: context.path }),
      precision,
    };
  });
}

export function validateCompletionContextMappings(mappings: Record<string, unknown>): void {
  const visit = (mapping: Record<string, unknown>, prefix = ""): void => {
    const properties = asObject(mapping.properties) ?? {};
    const fields = asObject(mapping.fields) ?? {};
    for (const [field, rawFieldMapping] of [...Object.entries(properties), ...Object.entries(fields)]) {
      const fieldMapping = asObject(rawFieldMapping);
      if (!fieldMapping) continue;
      const path = prefix ? `${prefix}.${field}` : field;
      if (fieldMapping.type === "completion") completionContextMappings(fieldMapping, path);
      if (fieldMapping.properties !== undefined || fieldMapping.fields !== undefined) visit(fieldMapping, path);
    }
  };
  visit(mappings);
}

function categoryContextValues(value: unknown, field: string, name: string): string[] {
  const values = flatten(value);
  const categories: string[] = [];
  for (const entry of values) {
    if (typeof entry === "string" && entry.length > 0) categories.push(entry);
    else if (typeof entry === "number" && Number.isFinite(entry)) categories.push(String(entry));
    else if (entry !== undefined && entry !== null) {
      throw badRequest(`completion field [${field}] category context [${name}] values must be strings or numbers`);
    }
  }
  return [...new Set(categories)];
}

function geoContextValues(value: unknown, precision: number, field: string, name: string): string[] {
  try {
    return [...new Set(parseGeoPoints(value).map((point) => encodeGeohash(point, precision)))];
  } catch (error) {
    throw badRequest(`completion field [${field}] geo context [${name}] contains an invalid point: ${error instanceof Error ? error.message : String(error)}`);
  }
}

function indexedCompletionContexts(
  mappings: CompletionContextMapping[],
  input: CompletionInput,
  source: Record<string, unknown>,
  field: string,
): Map<string, Set<string>> {
  const rawContexts = input.contexts ?? {};
  const unknownContext = Object.keys(rawContexts).find((name) => !mappings.some((mapping) => mapping.name === name));
  if (unknownContext) throw badRequest(`completion field [${field}] has no context mapping named [${unknownContext}]`);
  const resolved = new Map<string, Set<string>>();
  for (const mapping of mappings) {
    const values = new Set<string>();
    const explicit = rawContexts[mapping.name];
    if (explicit !== undefined) {
      for (const value of mapping.type === "category"
        ? categoryContextValues(explicit, field, mapping.name)
        : geoContextValues(explicit, mapping.precision!, field, mapping.name)) values.add(value);
    }
    if (mapping.path !== undefined) {
      const pathValue = fieldValue(source, mapping.path);
      if (pathValue !== undefined) {
        for (const value of mapping.type === "category"
          ? categoryContextValues(pathValue, field, mapping.name)
          : geoContextValues(pathValue, mapping.precision!, field, mapping.name)) values.add(value);
      }
    }
    if (values.size === 0 && mapping.default !== undefined) values.add(String(mapping.default));
    if (values.size === 0) {
      throw badRequest(`completion field [${field}] requires an indexed value for context [${mapping.name}]`);
    }
    resolved.set(mapping.name, values);
  }
  return resolved;
}

export function validateCompletionContextDocument(mappings: Record<string, unknown>, source: Record<string, unknown>): void {
  const visit = (mapping: Record<string, unknown>, prefix = ""): void => {
    const properties = asObject(mapping.properties) ?? {};
    const fields = asObject(mapping.fields) ?? {};
    for (const [field, rawFieldMapping] of [...Object.entries(properties), ...Object.entries(fields)]) {
      const fieldMapping = asObject(rawFieldMapping);
      if (!fieldMapping) continue;
      const path = prefix ? `${prefix}.${field}` : field;
      if (fieldMapping.type === "completion") {
        const contexts = completionContextMappings(fieldMapping, path);
        const value = fieldValue(source, path);
        for (const candidate of flatten(value)) {
          const object = asObject(candidate);
          if (object?.contexts !== undefined && !asObject(object.contexts)) {
            throw badRequest(`field [${path}] completion [contexts] must be an object`);
          }
          if (object?.contexts !== undefined && contexts.length === 0) {
            throw badRequest(`field [${path}] completion value has contexts but the field has no context mappings`);
          }
        }
        if (contexts.length > 0) {
          for (const input of completionInputs(value)) indexedCompletionContexts(contexts, input, source, path);
        }
      }
      if (fieldMapping.properties !== undefined || fieldMapping.fields !== undefined) visit(fieldMapping, path);
    }
  };
  visit(mappings);
}

function contextClauses(
  mappings: CompletionContextMapping[],
  rawContexts: unknown,
  field: string,
): Map<string, CompletionContextClause[]> {
  if (mappings.length === 0) {
    if (rawContexts !== undefined) throw badRequest(`completion suggester field [${field}] does not have context mappings`);
    return new Map();
  }
  const values = asObject(rawContexts);
  if (!values || Object.keys(values).length === 0) throw badRequest(`completion suggester field [${field}] requires [contexts]`);
  const unknownContext = Object.keys(values).find((name) => !mappings.some((mapping) => mapping.name === name));
  if (unknownContext) throw badRequest(`completion suggester field [${field}] has no context mapping named [${unknownContext}]`);
  const clausesByName = new Map<string, CompletionContextClause[]>();
  for (const mapping of mappings) {
    const rawValue = values[mapping.name];
    if (rawValue === undefined) continue;
    const isGeoPointTuple = mapping.type === "geo" && Array.isArray(rawValue)
      && rawValue.length >= 2 && rawValue.length <= 3
      && rawValue.every((value) => typeof value === "number" && Number.isFinite(value));
    const entries = Array.isArray(rawValue) && !isGeoPointTuple ? rawValue : [rawValue];
    const clauses: CompletionContextClause[] = [];
    for (const entry of entries) {
      const object = asObject(entry);
      const wrapped = object !== undefined && Object.hasOwn(object, "context");
      const context = wrapped ? object!.context : entry;
      const supportedOptions = mapping.type === "category"
        ? new Set(["context", "boost", "prefix"])
        : new Set(["context", "boost", "precision", "neighbours"]);
      const unknownOption = wrapped ? Object.keys(object!).find((key) => !supportedOptions.has(key)) : undefined;
      if (unknownOption) throw badRequest(`completion suggester context [${mapping.name}] has unknown parameter [${unknownOption}]`);
      const rawBoost = wrapped ? object!.boost : undefined;
      const boost = rawBoost === undefined ? 1 : rawBoost;
      if (typeof boost !== "number" || !Number.isFinite(boost) || boost < 0) {
        throw badRequest(`completion suggester context [${mapping.name}] [boost] must be a non-negative number`);
      }
      if (mapping.type === "category") {
        if ((typeof context !== "string" && typeof context !== "number") || (typeof context === "number" && !Number.isFinite(context))) {
          throw badRequest(`completion suggester category context [${mapping.name}] requires a string or number [context]`);
        }
        const prefix = wrapped && object!.prefix !== undefined ? object!.prefix : false;
        if (typeof prefix !== "boolean") throw badRequest(`completion suggester category context [${mapping.name}] [prefix] must be a boolean`);
        clauses.push({ type: mapping.type, context: String(context), boost, prefix });
        continue;
      }

      let precision = mapping.precision!;
      if (wrapped && object!.precision !== undefined) {
        try {
          precision = geohashLevelsForPrecision(object!.precision);
        } catch (error) {
          throw badRequest(`completion suggester geo context [${mapping.name}] has invalid [precision]: ${error instanceof Error ? error.message : String(error)}`);
        }
      }
      if (precision > mapping.precision!) {
        throw badRequest(`completion suggester geo context [${mapping.name}] [precision] cannot exceed mapping precision [${mapping.precision}]`);
      }
      let neighborPrecisions = [mapping.precision!];
      if (wrapped && object!.neighbours !== undefined) {
        if (object!.neighbours === false) neighborPrecisions = [];
        else {
          if (!Array.isArray(object!.neighbours)) {
            throw badRequest(`completion suggester geo context [${mapping.name}] [neighbours] must be an array`);
          }
          const rawPrecisions = object!.neighbours;
          try {
            neighborPrecisions = rawPrecisions.map((value) => geohashLevelsForPrecision(value));
          } catch (error) {
            throw badRequest(`completion suggester geo context [${mapping.name}] has invalid [neighbours]: ${error instanceof Error ? error.message : String(error)}`);
          }
          if (neighborPrecisions.some((value) => value > mapping.precision!)) {
            throw badRequest(`completion suggester geo context [${mapping.name}] [neighbours] cannot exceed mapping precision [${mapping.precision}]`);
          }
        }
      }
      let points: GeoPoint[];
      try {
        points = parseGeoPoints(context);
      } catch (error) {
        throw badRequest(`completion suggester geo context [${mapping.name}] has an invalid [context]: ${error instanceof Error ? error.message : String(error)}`);
      }
      if (points.length === 0) throw badRequest(`completion suggester geo context [${mapping.name}] requires a point [context]`);
      for (const point of points) {
        clauses.push({
          type: mapping.type,
          context: point,
          boost,
          precision,
          neighborPrecisions,
        });
      }
    }
    if (clauses.length > 0) clausesByName.set(mapping.name, clauses);
  }
  if (clausesByName.size === 0) throw badRequest(`completion suggester field [${field}] requires at least one mapped context`);
  return clausesByName;
}

function contextBoost(
  mappings: CompletionContextMapping[],
  indexed: Map<string, Set<string>>,
  clauses: Map<string, CompletionContextClause[]>,
): number | undefined {
  if (mappings.length === 0) return 1;
  let bestBoost: number | undefined;
  for (const mapping of mappings) {
    const indexedValues = indexed.get(mapping.name) ?? new Set<string>();
    for (const clause of clauses.get(mapping.name) ?? []) {
      let matched = false;
      if (clause.type === "category") {
        const category = clause.context as string;
        matched = [...indexedValues].some((value) => clause.prefix ? value.startsWith(category) : value === category);
      } else {
        const point = clause.context as GeoPoint;
        const precision = clause.precision!;
        const searchHashes = new Set([encodeGeohash(point, precision)]);
        for (const neighborPrecision of clause.neighborPrecisions ?? []) {
          const neighborCenter = encodeGeohash(point, neighborPrecision);
          searchHashes.add(neighborCenter);
          for (const neighbor of geohashNeighbors(neighborCenter)) searchHashes.add(neighbor);
        }
        matched = [...indexedValues].some((value) => [...searchHashes].some((hash) =>
          value.startsWith(hash) || hash.startsWith(value)));
      }
      if (matched) bestBoost = Math.max(bestBoost ?? 0, clause.boost);
    }
  }
  return bestBoost;
}

function completionInputs(value: unknown): CompletionInput[] {
  const inputs: CompletionInput[] = [];
  const add = (rawInput: unknown, rawWeight: unknown, rawContexts?: unknown): void => {
    const values = typeof rawInput === "string" ? [rawInput] : rawInput;
    if (!Array.isArray(values) || values.length === 0 || !values.every((entry) => typeof entry === "string")) return;
    const weight = rawWeight === undefined ? 1 : Number(rawWeight);
    if (!Number.isSafeInteger(weight) || weight < 1) return;
    const contexts = asObject(rawContexts);
    for (const text of values as string[]) {
      if (text.length > 0) inputs.push({ text, weight, ...(contexts ? { contexts } : {}) });
    }
  };
  for (const candidate of flatten(value)) {
    if (typeof candidate === "string") add(candidate, undefined);
    else {
      const object = asObject(candidate);
      if (object && "input" in object) add(object.input, object.weight, object.contexts);
    }
  }
  return inputs;
}

function normalizeCompletionText(value: string, analyzerValue: unknown, preserveSeparators: boolean): string {
  const analyzer = String(analyzerValue ?? "simple");
  let normalized: string;
  switch (analyzer) {
    case "simple":
    case "standard":
      normalized = suggestionTokens(value).map((token) => token.term).join(" ");
      break;
    case "whitespace":
      normalized = value.trim().toLocaleLowerCase().split(/\s+/u).filter(Boolean).join(" ");
      break;
    case "keyword":
      normalized = value.toLocaleLowerCase();
      break;
    default:
      throw badRequest(`completion suggester analyzer [${analyzer}] is not supported`);
  }
  return preserveSeparators ? normalized : normalized.replace(/[^\p{L}\p{N}_]/gu, "");
}

function completionFuzzyOptions(value: unknown): CompletionFuzzyOptions | undefined {
  if (value === undefined || value === false) return undefined;
  if (value !== true && !asObject(value)) throw badRequest("completion suggester [fuzzy] must be a boolean or object");
  const options = value === true ? {} : asObject(value)!;
  const supported = new Set(["fuzziness", "transpositions", "min_length", "prefix_length", "unicode_aware", "max_determinized_states"]);
  const unknown = Object.keys(options).find((key) => !supported.has(key));
  if (unknown) throw badRequest(`completion suggester [fuzzy] does not support [${unknown}]`);
  let fuzziness: CompletionFuzzyOptions["fuzziness"] = 1;
  if (options.fuzziness !== undefined) {
    if (typeof options.fuzziness === "number" || typeof options.fuzziness === "string" && /^\d+$/u.test(options.fuzziness)) {
      const edits = Number(options.fuzziness);
      if (!Number.isSafeInteger(edits) || edits < 0 || edits > 2) throw badRequest("completion suggester [fuzzy][fuzziness] must be between [0] and [2]");
      fuzziness = edits;
    } else if (typeof options.fuzziness === "string") {
      const automatic = /^AUTO(?::(\d+),(\d+))?$/iu.exec(options.fuzziness);
      if (!automatic) throw badRequest("completion suggester [fuzzy][fuzziness] must be an integer from [0] to [2] or [AUTO]");
      const low = automatic[1] === undefined ? 3 : Number(automatic[1]);
      const high = automatic[2] === undefined ? 6 : Number(automatic[2]);
      if (low < 0 || high < low) throw badRequest("completion suggester [fuzzy][fuzziness] has invalid AUTO thresholds");
      fuzziness = { low, high };
    } else {
      throw badRequest("completion suggester [fuzzy][fuzziness] must be an integer from [0] to [2] or [AUTO]");
    }
  }
  const transpositions = options.transpositions ?? true;
  const unicodeAware = options.unicode_aware ?? false;
  if (typeof transpositions !== "boolean") throw badRequest("completion suggester [fuzzy][transpositions] must be a boolean");
  if (typeof unicodeAware !== "boolean") throw badRequest("completion suggester [fuzzy][unicode_aware] must be a boolean");
  integerOption(options, "max_determinized_states", 10_000, 0);
  return {
    fuzziness,
    transpositions,
    minLength: integerOption(options, "min_length", 3, 0),
    prefixLength: integerOption(options, "prefix_length", 1, 0),
    unicodeAware,
  };
}

function completionRegexOptions(value: unknown): CompletionRegexOptions {
  const options = value === undefined ? {} : asObject(value);
  if (!options) throw badRequest("completion suggester [regex] options must be an object");
  const supported = new Set(["flags", "max_determinized_states"]);
  const unknown = Object.keys(options).find((key) => !supported.has(key));
  if (unknown) throw badRequest(`completion suggester [regex] does not support [${unknown}]`);
  const rawFlags = options.flags ?? "ALL";
  const available = ["ANYSTRING", "COMPLEMENT", "EMPTY", "INTERSECTION", "INTERVAL"];
  const flags = new Set<string>();
  if (typeof rawFlags === "number") {
    if (!Number.isSafeInteger(rawFlags) || rawFlags < 0) throw badRequest("completion suggester [regex][flags] must be a non-negative integer or supported flag name");
    if (rawFlags === 0xffff) available.forEach((flag) => flags.add(flag));
    else {
      const bits: Record<string, number> = { INTERSECTION: 1, COMPLEMENT: 2, EMPTY: 4, ANYSTRING: 8, INTERVAL: 16 };
      for (const flag of available) if ((rawFlags & bits[flag]!) !== 0) flags.add(flag);
    }
  } else if (typeof rawFlags === "string") {
    const names = rawFlags.length === 0 ? ["ALL"] : rawFlags.split("|").map((flag) => flag.trim().toUpperCase()).filter(Boolean);
    if (names.length === 0 || names.some((flag) => flag !== "ALL" && flag !== "NONE" && !available.includes(flag))) {
      throw badRequest("completion suggester [regex][flags] contains an unsupported flag");
    }
    if (names.includes("ALL") && names.length !== 1 || names.includes("NONE") && names.length !== 1) {
      throw badRequest("completion suggester [regex][flags] cannot combine [ALL] or [NONE] with other flags");
    }
    if (names.includes("ALL")) available.forEach((flag) => flags.add(flag));
    else if (!names.includes("NONE")) names.forEach((flag) => flags.add(flag));
  } else {
    throw badRequest("completion suggester [regex][flags] must be a non-negative integer or supported flag name");
  }
  return { flags, maxDeterminizedStates: integerOption(options, "max_determinized_states", 10_000, 1) };
}

function completionRegexMatcher(pattern: string, options: CompletionRegexOptions): { testPrefix(value: string): boolean } {
  return compileLuceneRegex(pattern, options.flags, options.maxDeterminizedStates);
}

function completionCharacters(text: string, unicodeAware: boolean): string[] {
  return unicodeAware ? Array.from(text) : text.split("");
}

function completionEditDistance(left: string[], right: string[], transpositions: boolean): number {
  const matrix = Array.from({ length: left.length + 1 }, () => Array.from({ length: right.length + 1 }, () => 0));
  for (let row = 0; row <= left.length; row += 1) matrix[row]![0] = row;
  for (let column = 0; column <= right.length; column += 1) matrix[0]![column] = column;
  for (let row = 1; row <= left.length; row += 1) {
    for (let column = 1; column <= right.length; column += 1) {
      const cost = left[row - 1] === right[column - 1] ? 0 : 1;
      matrix[row]![column] = Math.min(
        matrix[row - 1]![column]! + 1,
        matrix[row]![column - 1]! + 1,
        matrix[row - 1]![column - 1]! + cost,
      );
      if (transpositions && row > 1 && column > 1 && left[row - 1] === right[column - 2] && left[row - 2] === right[column - 1]) {
        matrix[row]![column] = Math.min(matrix[row]![column]!, matrix[row - 2]![column - 2]! + cost);
      }
    }
  }
  return matrix[left.length]![right.length]!;
}

function completionFuzzyMatch(query: string, candidate: string, options: CompletionFuzzyOptions): { matched: boolean; quality: number } {
  const queryCharacters = completionCharacters(query, options.unicodeAware);
  const candidateCharacters = completionCharacters(candidate, options.unicodeAware);
  if (queryCharacters.length < options.minLength) {
    return candidate.startsWith(query) ? { matched: true, quality: 0 } : { matched: false, quality: 0 };
  }
  const maximumEdits = typeof options.fuzziness === "number"
    ? options.fuzziness
    : queryCharacters.length < options.fuzziness.low ? 0
      : queryCharacters.length < options.fuzziness.high ? 1 : 2;
  const fixedPrefixLength = Math.min(options.prefixLength, queryCharacters.length);
  if (queryCharacters.slice(0, fixedPrefixLength).join("") !== candidateCharacters.slice(0, fixedPrefixLength).join("")) {
    return { matched: false, quality: 0 };
  }
  let bestQuality = Number.NEGATIVE_INFINITY;
  const minimumLength = Math.max(fixedPrefixLength, queryCharacters.length - maximumEdits);
  const maximumLength = Math.min(candidateCharacters.length, queryCharacters.length + maximumEdits);
  for (let length = minimumLength; length <= maximumLength; length += 1) {
    const candidatePrefix = candidateCharacters.slice(0, length);
    const distance = completionEditDistance(queryCharacters, candidatePrefix, options.transpositions);
    if (distance > maximumEdits) continue;
    let sharedPrefix = 0;
    while (sharedPrefix < queryCharacters.length && queryCharacters[sharedPrefix] === candidatePrefix[sharedPrefix]) sharedPrefix += 1;
    bestQuality = Math.max(bestQuality, sharedPrefix - distance);
  }
  return Number.isFinite(bestQuality) ? { matched: true, quality: bestQuality } : { matched: false, quality: 0 };
}

function sourceForSuggestion(source: Record<string, unknown>, selector: SearchRequest["_source"]): Record<string, unknown> | undefined {
  if (selector === false) return undefined;
  const options = asObject(selector);
  const includes = typeof selector === "string" ? [selector]
    : Array.isArray(selector) ? selector
      : Array.isArray(options?.includes) ? options.includes.filter((entry): entry is string => typeof entry === "string") : [];
  const excludes = Array.isArray(options?.excludes) ? options.excludes.filter((entry): entry is string => typeof entry === "string") : [];
  const result: Record<string, unknown> = includes.length === 0 ? structuredClone(source) : {};
  for (const path of includes) {
    if (path.includes("*") || path.includes("?")) continue;
    const value = fieldValue(source, path);
    if (value === undefined) continue;
    const segments = path.split(".");
    let target = result;
    for (const segment of segments.slice(0, -1)) {
      const child = asObject(target[segment]) ?? {};
      target[segment] = child;
      target = child;
    }
    target[segments.at(-1)!] = structuredClone(value);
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
  return result;
}

function completionSuggestions(
  indices: SearchIndexState[],
  query: CompletionQuery,
  rawOptions: unknown,
  sourceSelector: SearchRequest["_source"],
): Record<string, unknown>[] {
  const options = asObject(rawOptions) ?? {};
  const supportedOptions = new Set(["field", "size", "shard_size", "skip_duplicates", "contexts", "fuzzy", "regex", "analyzer", "prefix"]);
  const unknownOption = Object.keys(options).find((key) => !supportedOptions.has(key));
  if (unknownOption) throw badRequest(`completion suggester does not support option [${unknownOption}]`);
  const field = options.field;
  if (typeof field !== "string" || field.length === 0) throw badRequest("completion suggester requires a [field]");
  const size = options.size === undefined ? 5 : Number(options.size);
  if (!Number.isSafeInteger(size) || size < 0) throw badRequest("completion suggester [size] must be a non-negative integer");
  const skipDuplicates = options.skip_duplicates ?? false;
  if (typeof skipDuplicates !== "boolean") throw badRequest("completion suggester [skip_duplicates] must be a boolean");
  const fuzzyOptions = completionFuzzyOptions(options.fuzzy);
  if (query.type === "regex" && fuzzyOptions) throw badRequest("completion suggester cannot use [fuzzy] options with [regex]");
  const regexOptions = query.type === "regex" ? completionRegexOptions(options.regex) : undefined;
  const regexMatcher = query.type === "regex" ? completionRegexMatcher(query.value, regexOptions!) : undefined;
  const candidates: CompletionOption[] = [];
  for (const index of indices) {
    const mapping = fieldMapping(index.metadata.mappings, field);
    if (!mapping) continue;
    if (mapping.type !== "completion") {
      throw badRequest(`completion suggester field [${field}] is not mapped as type [completion]`);
    }
    const contextMappings = completionContextMappings(mapping, field);
    const queryContexts = contextClauses(contextMappings, options.contexts, field);
    const preserveSeparators = mapping.preserve_separators !== false;
    const maxInputLength = Number(mapping.max_input_length ?? 50);
    if (!Number.isSafeInteger(maxInputLength) || maxInputLength < 1) {
      throw badRequest(`completion field [${field}] has an invalid [max_input_length]`);
    }
    const inputAnalyzer = mapping.analyzer ?? "simple";
    const searchAnalyzer = options.analyzer ?? mapping.search_analyzer ?? inputAnalyzer;
    const normalizedQuery = query.type === "prefix" ? normalizeCompletionText(query.value, searchAnalyzer, preserveSeparators) : undefined;
    for (const stored of index.documents.values()) {
      const document = indexedDocument(stored, index.metadata.mappings, index.metadata.settings);
      const inputs = completionInputs(fieldValue(document.source, field));
      const bestByText = new Map<string, { input: CompletionInput; score: number; queryQuality: number }>();
      for (const input of inputs) {
        const clipped = Array.from(input.text).slice(0, maxInputLength).join("");
        const normalizedInput = normalizeCompletionText(clipped, inputAnalyzer, preserveSeparators);
        let queryQuality = 0;
        if (query.type === "prefix") {
          if (fuzzyOptions) {
            const match = completionFuzzyMatch(normalizedQuery!, normalizedInput, fuzzyOptions);
            if (!match.matched) continue;
            queryQuality = match.quality;
          } else if (!normalizedInput.startsWith(normalizedQuery!)) {
            continue;
          }
        } else if (!regexMatcher!.testPrefix(normalizedInput)) {
          continue;
        }
        const boost = contextBoost(
          contextMappings,
          indexedCompletionContexts(contextMappings, input, document.source, field),
          queryContexts,
        );
        if (boost === undefined) continue;
        const score = input.weight * boost;
        const previous = bestByText.get(clipped);
        if (!previous || queryQuality > previous.queryQuality || queryQuality === previous.queryQuality && score > previous.score) {
          bestByText.set(clipped, { input: { ...input, text: clipped }, score, queryQuality });
        }
      }
      for (const { input, score, queryQuality } of bestByText.values()) {
        candidates.push({
          text: input.text,
          index: index.metadata.name,
          id: document.id,
          score,
          queryQuality,
          source: stored.source,
        });
      }
    }
  }
  candidates.sort((left, right) => right.queryQuality - left.queryQuality || right.score - left.score
    || left.text.localeCompare(right.text)
    || left.index.localeCompare(right.index)
    || left.id.localeCompare(right.id));
  const seen = new Set<string>();
  const selected = candidates.filter((candidate) => {
    if (!skipDuplicates) return true;
    if (seen.has(candidate.text)) return false;
    seen.add(candidate.text);
    return true;
  }).slice(0, size);
  return [{
    text: query.value,
    offset: 0,
    length: query.value.length,
    options: selected.map((candidate) => {
      const source = sourceForSuggestion(candidate.source, sourceSelector);
      return {
        text: candidate.text,
        _index: candidate.index,
        _id: candidate.id,
        _score: candidate.score,
        ...(source === undefined ? {} : { _source: source }),
      };
    }),
  }];
}

function termSuggestions(indices: SearchIndexState[], text: string, rawOptions: unknown): Record<string, unknown>[] {
  const options = asObject(rawOptions) ?? {};
  const field = options.field;
  if (typeof field !== "string" || field.length === 0) throw badRequest("term suggester requires a [field]");
  const analyzer = options.analyzer;
  if (analyzer !== undefined && analyzer !== "standard") {
    throw badRequest(`term suggester analyzer [${String(analyzer)}] is not supported`);
  }
  const mode = String(options.suggest_mode ?? "missing");
  if (!["missing", "popular", "always"].includes(mode)) {
    throw badRequest(`term suggester has an unknown suggest_mode [${mode}]`);
  }
  const sort = String(options.sort ?? "score");
  if (sort !== "score" && sort !== "frequency") throw badRequest(`term suggester has an unknown sort mode [${sort}]`);
  const stringDistance = String(options.string_distance ?? "internal");
  if (!["internal", "damerau_levenshtein", "levenshtein"].includes(stringDistance)) {
    throw badRequest(`term suggester string_distance [${stringDistance}] is not supported`);
  }
  const size = integerOption(options, "size", 5, 0);
  const shardSize = integerOption(options, "shard_size", size, 0);
  const maxInspections = integerOption(options, "max_inspections", 5, 1);
  const maxEdits = integerOption(options, "max_edits", 2, 1, 2);
  const prefixLength = integerOption(options, "prefix_length", 1, 0);
  const minWordLength = integerOption(options, "min_word_length", 4, 0);
  const accuracy = numberOption(options, "accuracy", 0.5, 0, 1);
  const shardDictionaries = indexedTerms(indices, field);
  const maxCandidates = shardSize * maxInspections;
  const totalFrequencies = new Map<string, number>();
  for (const shard of shardDictionaries) {
    for (const [term, frequency] of shard.frequencies) {
      totalFrequencies.set(term, (totalFrequencies.get(term) ?? 0) + frequency);
    }
  }

  return suggestionTokens(text).map((token) => {
    const tokenCharacters = Array.from(token.term);
    const candidateNames = new Set<string>();
    const scores = new Map<string, number>();
    if (tokenCharacters.length >= minWordLength) {
      for (const shard of shardDictionaries) {
        const originalFrequency = shard.frequencies.get(token.term) ?? 0;
        const minDocumentFrequency = frequencyThreshold(options.min_doc_freq, 0, shard.documentCount, "min_doc_freq");
        const maxTermFrequency = frequencyThreshold(options.max_term_freq, 0.01, shard.documentCount, "max_term_freq");
        if ((mode === "missing" && originalFrequency > 0) || originalFrequency > maxTermFrequency) continue;
        const shardCandidates: Array<{ text: string; score: number; frequency: number }> = [];
        for (const [candidateTerm, frequency] of shard.frequencies) {
          if (candidateTerm === token.term || frequency < minDocumentFrequency) continue;
          if (mode === "popular" && frequency <= originalFrequency) continue;
          const candidateCharacters = Array.from(candidateTerm);
          if (Math.abs(tokenCharacters.length - candidateCharacters.length) > maxEdits) continue;
          if (prefixLength > 0
            && tokenCharacters.slice(0, prefixLength).join("") !== candidateCharacters.slice(0, prefixLength).join("")) continue;
          const distance = stringDistance === "levenshtein"
            ? levenshtein(token.term, candidateTerm)
            : damerauLevenshtein(token.term, candidateTerm);
          if (distance < 1 || distance > maxEdits) continue;
          const score = 1 - distance / Math.max(tokenCharacters.length, candidateCharacters.length);
          if (score < accuracy) continue;
          shardCandidates.push({ text: candidateTerm, score, frequency });
        }
        shardCandidates.sort((left, right) => {
          if (sort === "frequency") return right.frequency - left.frequency || right.score - left.score || left.text.localeCompare(right.text);
          return right.score - left.score || right.frequency - left.frequency || left.text.localeCompare(right.text);
        });
        for (const candidate of shardCandidates.slice(0, maxCandidates)) {
          candidateNames.add(candidate.text);
          scores.set(candidate.text, candidate.score);
        }
      }
    }
    let optionsForToken = [...candidateNames].map((candidateTerm) => ({
      text: candidateTerm,
      score: scores.get(candidateTerm) ?? 0,
      freq: totalFrequencies.get(candidateTerm) ?? 0,
    }));
    optionsForToken.sort((left, right) => {
      if (sort === "frequency") return right.freq - left.freq || right.score - left.score || left.text.localeCompare(right.text);
      return right.score - left.score || right.freq - left.freq || left.text.localeCompare(right.text);
    });
    optionsForToken = optionsForToken.slice(0, size);
    return {
      text: token.text,
      offset: token.offset,
      length: token.length,
      options: optionsForToken.map(({ text: candidateText, score, freq }) => ({ text: candidateText, score, freq })),
    };
  });
}

type PhraseSmoothing =
  | { type: "stupid_backoff"; discount: number }
  | { type: "laplace"; alpha: number }
  | { type: "linear_interpolation"; trigramLambda: number; bigramLambda: number; unigramLambda: number };

interface PhraseLanguageModel {
  unigramCounts: Map<string, number>;
  gramCounts: Map<string, number>;
  vocabularySize: number;
  termCount: number;
}

interface PhraseShingleSettings {
  minimum: number;
  maximum: number;
  outputUnigrams: boolean;
  separator: string;
}

interface PhraseCandidate {
  text: string;
  distance: number;
  frequency: number;
}

type PhraseCollateEvaluator = (query: unknown, suggestion: string, params: Record<string, unknown>) => boolean;

function mappingAnalyzer(mapping: Record<string, unknown> | undefined, options: Record<string, unknown>): string {
  const analyzer = options.analyzer ?? mapping?.search_analyzer ?? mapping?.analyzer
    ?? (mapping?.type === "keyword" ? "keyword" : "standard");
  if (typeof analyzer !== "string" || analyzer.length === 0) {
    throw badRequest("phrase suggester [analyzer] must be a non-empty string");
  }
  return analyzer;
}

function sourceFieldPath(mappings: Record<string, unknown>, path: string): string {
  let current = mappings;
  const sourceSegments: string[] = [];
  for (const segment of path.split(".")) {
    const properties = asObject(current.properties) ?? {};
    const fields = asObject(current.fields) ?? {};
    if (Object.hasOwn(properties, segment)) {
      const child = asObject(properties[segment]);
      if (!child) return path;
      sourceSegments.push(segment);
      current = child;
    } else if (Object.hasOwn(fields, segment)) {
      const child = asObject(fields[segment]);
      if (!child) return path;
      current = child;
    } else {
      return path;
    }
  }
  return sourceSegments.length > 0 ? sourceSegments.join(".") : path;
}

function analyzedPhraseTokens(
  text: string,
  analyzer: string,
  index?: SearchIndexState,
  includeShingles = false,
): SuggestToken[] {
  const tokens = analyzedTokens(text, analyzer, [], index?.metadata.settings ?? {}, index?.synonymSets)
    .filter((token) => token.type !== "SYNONYM" && (includeShingles || token.type !== "SHINGLE"))
    .sort((left, right) => left.position - right.position || left.start_offset - right.start_offset);
  return tokens.map((token) => ({
    text: text.slice(token.start_offset, token.end_offset),
    term: token.token,
    offset: token.start_offset,
    length: token.end_offset - token.start_offset,
    ...(token.type === "SHINGLE" ? { shingle: true } : {}),
  }));
}

function phraseIndexAnalyzer(index: SearchIndexState, field: string): string {
  const mapping = fieldMapping(index.metadata.mappings, field);
  const analyzer = mapping?.analyzer ?? (mapping?.type === "keyword" ? "keyword" : "standard");
  return typeof analyzer === "string" && analyzer.length > 0 ? analyzer : "standard";
}

function phraseShingleSettings(index: SearchIndexState | undefined, analyzer: string): PhraseShingleSettings | undefined {
  if (!index) return undefined;
  const settings = index.metadata.settings;
  const indexSettings = asObject(settings.index);
  const analysis = asObject(settings.analysis)
    ?? asObject(asObject(indexSettings?.analysis))
    ?? asObject(settings["index.analysis"]);
  const analyzers = asObject(analysis?.analyzer) ?? asObject(settings["analysis.analyzer"])
    ?? asObject(settings["index.analysis.analyzer"]) ?? {};
  const filters = asObject(analysis?.filter) ?? asObject(settings["analysis.filter"])
    ?? asObject(settings["index.analysis.filter"]) ?? {};
  const analyzerDefinition = asObject(analyzers[analyzer]);
  const configuredFilters = Array.isArray(analyzerDefinition?.filter) ? analyzerDefinition.filter : [];
  for (const configured of configuredFilters) {
    const inline = asObject(configured);
    const name = inline ? String(inline.type ?? "") : String(configured);
    const filter = inline ?? asObject(filters[name]);
    if (String(filter?.type ?? name) !== "shingle") continue;
    const minimum = Number(filter?.min_shingle_size ?? 2);
    const maximum = Number(filter?.max_shingle_size ?? 2);
    const outputUnigrams = filter?.output_unigrams ?? true;
    const separator = filter?.token_separator ?? " ";
    if (!Number.isSafeInteger(minimum) || !Number.isSafeInteger(maximum) || minimum < 2 || maximum < minimum
      || typeof outputUnigrams !== "boolean" || typeof separator !== "string") return undefined;
    return { minimum, maximum, outputUnigrams, separator };
  }
  return undefined;
}

function phraseLanguageModel(indices: SearchIndexState[], field: string, separator: string): PhraseLanguageModel {
  const unigramCounts = new Map<string, number>();
  const gramCounts = new Map<string, number>();
  const allTerms = new Set<string>();
  let vocabularySize = 0;
  const addCount = (counts: Map<string, number>, key: string): void => {
    counts.set(key, (counts.get(key) ?? 0) + 1);
  };
  for (const index of indices) {
    const sourcePath = sourceFieldPath(index.metadata.mappings, field);
    const analyzer = phraseIndexAnalyzer(index, field);
    const shingles = phraseShingleSettings(index, analyzer);
    for (const stored of index.documents.values()) {
      const document = indexedDocument(stored, index.metadata.mappings, index.metadata.settings);
      const rawValue = fieldValue(document.source, sourcePath);
      for (const value of flatten(rawValue)) {
        if (typeof value !== "string" && typeof value !== "number" && typeof value !== "boolean") continue;
        const analyzed = analyzedPhraseTokens(String(value), analyzer, index, shingles?.outputUnigrams === false);
        if (shingles?.outputUnigrams === false) {
          for (const token of analyzed) {
            addCount(unigramCounts, token.term);
            addCount(gramCounts, token.term);
            allTerms.add(token.term);
            vocabularySize += 1;
          }
          continue;
        }
        const tokens = analyzed.map((token) => token.term);
        if (!shingles || shingles.outputUnigrams) {
          for (const token of tokens) {
            addCount(unigramCounts, token);
            allTerms.add(token);
            vocabularySize += 1;
          }
        }
        if (shingles) {
          for (let position = 0; position < tokens.length; position += 1) {
            for (let width = shingles.minimum; width <= Math.min(shingles.maximum, tokens.length - position); width += 1) {
              const gram = tokens.slice(position, position + width).join(shingles.separator);
              addCount(gramCounts, gram);
              allTerms.add(gram);
              vocabularySize += 1;
            }
          }
        }
      }
    }
  }
  return { unigramCounts, gramCounts, vocabularySize, termCount: allTerms.size };
}

function phraseSmoothing(rawValue: unknown): PhraseSmoothing {
  if (rawValue === undefined) return { type: "stupid_backoff", discount: 0.4 };
  const smoothing = asObject(rawValue);
  if (!smoothing) throw badRequest("phrase suggester [smoothing] must be an object");
  const entries = Object.entries(smoothing);
  if (entries.length !== 1) throw badRequest("phrase suggester [smoothing] must define exactly one model");
  const [type, rawSettings] = entries[0]!;
  const settings = asObject(rawSettings);
  if (!settings) throw badRequest(`phrase suggester [smoothing][${type}] must be an object`);
  if (type === "stupid_backoff") {
    const unknown = Object.keys(settings).find((key) => key !== "discount");
    if (unknown) throw badRequest(`phrase suggester [smoothing][stupid_backoff] does not support [${unknown}]`);
    return { type, discount: numberOption(settings, "discount", 0.4, 0, Number.MAX_VALUE) };
  }
  if (type === "laplace") {
    const unknown = Object.keys(settings).find((key) => key !== "alpha");
    if (unknown) throw badRequest(`phrase suggester [smoothing][laplace] does not support [${unknown}]`);
    return { type, alpha: numberOption(settings, "alpha", 0.5, 0, Number.MAX_VALUE) };
  }
  if (type === "linear_interpolation" || type === "linear") {
    const supported = new Set(["trigram_lambda", "bigram_lambda", "unigram_lambda"]);
    const unknown = Object.keys(settings).find((key) => !supported.has(key));
    if (unknown) throw badRequest(`phrase suggester [smoothing][linear_interpolation] does not support [${unknown}]`);
    for (const key of supported) {
      if (settings[key] === undefined) throw badRequest(`phrase suggester [smoothing][linear_interpolation] requires [${key}]`);
    }
    const trigramLambda = numberOption(settings, "trigram_lambda", 0, 0, 1);
    const bigramLambda = numberOption(settings, "bigram_lambda", 0, 0, 1);
    const unigramLambda = numberOption(settings, "unigram_lambda", 0, 0, 1);
    if (Math.abs(trigramLambda + bigramLambda + unigramLambda - 1) > 0.001) {
      throw badRequest("phrase suggester linear smoothing lambdas must sum to 1");
    }
    return { type: "linear_interpolation", trigramLambda, bigramLambda, unigramLambda };
  }
  throw badRequest(`phrase suggester has an unknown smoothing model [${type}]`);
}

function phraseWordScore(
  candidate: PhraseCandidate,
  previous: PhraseCandidate[],
  position: number,
  gramSize: number,
  stats: PhraseLanguageModel,
  separator: string,
  smoothing: PhraseSmoothing,
  realWordErrorLikelihood: number,
): number {
  const count = (terms: string[]): number => terms.length === 1
    ? stats.unigramCounts.get(terms[0]!) ?? stats.gramCounts.get(terms[0]!) ?? 0
    : stats.gramCounts.get(terms.join(separator)) ?? 0;
  const unigram = (word: string): number => {
    const frequency = count([word]);
    if (smoothing.type === "laplace") return (smoothing.alpha + frequency)
      / (stats.vocabularySize + smoothing.alpha * stats.termCount || 1);
    return (1 + frequency) / (stats.vocabularySize + stats.termCount || 1);
  };
  let probability: number;
  if (position === 0 || gramSize === 1) {
    probability = unigram(candidate.text);
  } else if (position === 1 || gramSize === 2) {
    const previousWord = previous[position - 1]!.text;
    const bigramCount = count([previousWord, candidate.text]);
    const previousFrequency = count([previousWord]);
    if (smoothing.type === "stupid_backoff") {
      probability = bigramCount < 1 ? smoothing.discount * unigram(candidate.text)
        : bigramCount / (previousFrequency + 1e-11);
    } else if (smoothing.type === "laplace") {
      probability = (smoothing.alpha + bigramCount)
        / (previousFrequency + smoothing.alpha * stats.termCount || 1);
    } else if (bigramCount < 1) {
      probability = smoothing.unigramLambda * unigram(candidate.text);
    } else {
      probability = smoothing.bigramLambda * (bigramCount / (0.5 + previousFrequency))
        + smoothing.unigramLambda * unigram(candidate.text);
    }
  } else {
    const previousWord = previous[position - 1]!.text;
    const previousPreviousWord = previous[position - 2]!.text;
    const bigramCount = count([previousWord, candidate.text]);
    const trigramCount = count([previousPreviousWord, previousWord, candidate.text]);
    const previousFrequency = count([previousWord]);
    if (smoothing.type === "stupid_backoff") {
      if (bigramCount < 1) probability = smoothing.discount * unigram(candidate.text);
      else if (trigramCount < 1) probability = smoothing.discount * bigramCount / (previousFrequency + 1e-11);
      else probability = trigramCount / (bigramCount + 1e-11);
    } else if (smoothing.type === "laplace") {
      probability = (smoothing.alpha + trigramCount)
        / (bigramCount + smoothing.alpha * stats.termCount || 1);
    } else if (trigramCount < 1) {
      const bigramProbability = bigramCount < 1
        ? smoothing.unigramLambda * unigram(candidate.text)
        : smoothing.bigramLambda * (bigramCount / (0.5 + previousFrequency))
          + smoothing.unigramLambda * unigram(candidate.text);
      probability = bigramProbability;
    } else {
      const bigramProbability = smoothing.bigramLambda * (bigramCount / (0.5 + previousFrequency))
        + smoothing.unigramLambda * unigram(candidate.text);
      probability = smoothing.trigramLambda * (trigramCount / (1 + bigramCount)) + bigramProbability;
    }
  }
  const channelScore = candidate.distance === 1 ? realWordErrorLikelihood : candidate.distance;
  return probability > 0 && channelScore > 0 ? Math.log10(channelScore * probability) : Number.NEGATIVE_INFINITY;
}

function detectedPhraseGramSize(index: SearchIndexState | undefined, analyzer: string): number {
  return phraseShingleSettings(index, analyzer)?.maximum ?? 1;
}

function phraseHighlight(
  original: PhraseCandidate[],
  correction: PhraseCandidate[],
  separator: string,
  preTag: string,
  postTag: string,
): string {
  const parts: string[] = [];
  for (let position = 0; position < correction.length;) {
    if (correction[position]!.text === original[position]!.text) {
      parts.push(correction[position]!.text);
      position += 1;
      continue;
    }
    const start = position;
    while (position < correction.length && correction[position]!.text !== original[position]!.text) position += 1;
    parts.push(`${preTag}${correction.slice(start, position).map((candidate) => candidate.text).join(separator)}${postTag}`);
  }
  return parts.join(separator);
}

function phraseWholeTermGeneratorOptions(
  indices: SearchIndexState[],
  field: string,
  text: string,
  generator: Record<string, unknown>,
): PhraseCandidate[] {
  const mode = String(generator.suggest_mode ?? "missing").toLocaleLowerCase();
  if (!["missing", "popular", "always"].includes(mode)) throw badRequest("term suggester has an unknown suggest_mode [" + mode + "]");
  const sort = String(generator.sort ?? "score").toLocaleLowerCase();
  if (sort !== "score" && sort !== "frequency") throw badRequest("term suggester has an unknown sort mode [" + sort + "]");
  const stringDistance = String(generator.string_distance ?? "internal");
  if (!["internal", "damerau_levenshtein", "levenshtein"].includes(stringDistance)) {
    throw badRequest("term suggester string_distance [" + stringDistance + "] is not supported");
  }
  const size = integerOption(generator, "size", 5, 1);
  const shardSize = integerOption(generator, "shard_size", size, 1);
  const maxInspections = integerOption(generator, "max_inspections", 5, 1);
  const maxEdits = integerOption(generator, "max_edits", 2, 1, 2);
  const prefixLength = integerOption(generator, "prefix_length", 1, 0);
  const minWordLength = integerOption(generator, "min_word_length", 4, 0);
  const accuracy = numberOption(generator, "accuracy", 0.5, 0, 1);
  const dictionaries = indexedTerms(indices, field);
  const maxCandidates = shardSize * maxInspections;
  const totalFrequencies = new Map<string, number>();
  for (const shard of dictionaries) {
    for (const [term, frequency] of shard.frequencies) {
      totalFrequencies.set(term, (totalFrequencies.get(term) ?? 0) + frequency);
    }
  }
  const textCharacters = Array.from(text);
  if (textCharacters.length < minWordLength) return [];
  const candidates = new Map<string, PhraseCandidate>();
  for (const shard of dictionaries) {
    const originalFrequency = shard.frequencies.get(text) ?? 0;
    const minDocumentFrequency = frequencyThreshold(generator.min_doc_freq, 0, shard.documentCount, "min_doc_freq");
    const maxTermFrequency = frequencyThreshold(generator.max_term_freq, 0.01, shard.documentCount, "max_term_freq");
    if (mode === "missing" && originalFrequency > 0 || originalFrequency > maxTermFrequency) continue;
    const shardCandidates: PhraseCandidate[] = [];
    for (const [candidateText, frequency] of shard.frequencies) {
      if (candidateText === text || frequency < minDocumentFrequency) continue;
      if (mode === "popular" && frequency <= originalFrequency) continue;
      const candidateCharacters = Array.from(candidateText);
      if (Math.abs(textCharacters.length - candidateCharacters.length) > maxEdits) continue;
      if (prefixLength > 0
        && textCharacters.slice(0, prefixLength).join("") !== candidateCharacters.slice(0, prefixLength).join("")) continue;
      const distance = stringDistance === "levenshtein"
        ? levenshtein(text, candidateText)
        : damerauLevenshtein(text, candidateText);
      if (distance < 1 || distance > maxEdits) continue;
      const score = 1 - distance / Math.max(textCharacters.length, candidateCharacters.length);
      if (score < accuracy) continue;
      shardCandidates.push({ text: candidateText, distance: score, frequency });
    }
    shardCandidates.sort((left, right) => {
      if (sort === "frequency") return right.frequency - left.frequency || right.distance - left.distance || left.text.localeCompare(right.text);
      return right.distance - left.distance || right.frequency - left.frequency || left.text.localeCompare(right.text);
    });
    for (const candidate of shardCandidates.slice(0, maxCandidates)) {
      const previous = candidates.get(candidate.text);
      const frequency = totalFrequencies.get(candidate.text) ?? candidate.frequency;
      if (!previous || candidate.distance > previous.distance) {
        candidates.set(candidate.text, { ...candidate, frequency });
      }
    }
  }
  return [...candidates.values()]
    .sort((left, right) => sort === "frequency"
      ? right.frequency - left.frequency || right.distance - left.distance || left.text.localeCompare(right.text)
      : right.distance - left.distance || right.frequency - left.frequency || left.text.localeCompare(right.text))
    .slice(0, size);
}

function phraseGeneratorOptions(
  indices: SearchIndexState[],
  field: string,
  text: string,
  generator: Record<string, unknown>,
  wholeTerm = false,
): PhraseCandidate[] {
  const sourceField = indices.map((index) => sourceFieldPath(index.metadata.mappings, field)).find((path) => path !== field);
  const hasGeneratorTerms = indexedTerms(indices, field).length > 0;
  const generatorField = hasGeneratorTerms || !sourceField ? field : sourceField;
  const preFilter = generator.pre_filter;
  let candidateInput = text;
  if (preFilter !== undefined) {
    if (typeof preFilter !== "string" || preFilter.length === 0) throw badRequest("phrase suggester direct generator [pre_filter] must be a non-empty analyzer name");
    const index = indices[0];
    const analyzed = analyzedPhraseTokens(text, preFilter, index, wholeTerm);
    if (analyzed.length === 0) return [];
    candidateInput = analyzed[0]!.term;
  }
  const size = integerOption(generator, "size", 5, 1);
  const generatorOptions: Record<string, unknown> = {
    ...generator,
    field: generatorField,
    analyzer: "standard",
    size,
    shard_size: integerOption(generator, "shard_size", size, 1),
  };
  delete generatorOptions.pre_filter;
  delete generatorOptions.post_filter;
  const suggestions = wholeTerm
    ? phraseWholeTermGeneratorOptions(indices, generatorField, candidateInput, generatorOptions)
      .map((candidate) => ({ text: candidate.text, score: candidate.distance, freq: candidate.frequency }))
    : termSuggestions(indices, candidateInput, generatorOptions)[0]?.options;
  if (!Array.isArray(suggestions)) return [];
  const postFilter = generator.post_filter;
  const candidates = new Map<string, PhraseCandidate>();
  for (const rawCandidate of suggestions) {
    const option = asObject(rawCandidate);
    if (!option || typeof option.text !== "string") continue;
    let candidateText = option.text;
    let distance = Number(option.score ?? 0);
    if (postFilter !== undefined) {
      if (typeof postFilter !== "string" || postFilter.length === 0) throw badRequest("phrase suggester direct generator [post_filter] must be a non-empty analyzer name");
      const analyzed = analyzedPhraseTokens(candidateText, postFilter, indices[0], wholeTerm);
      if (analyzed.length === 0) continue;
      candidateText = analyzed[0]!.term;
      if (candidateText !== option.text) distance = 0.95;
    }
    const candidate = { text: candidateText, distance, frequency: Number(option.freq ?? 0) };
    const previous = candidates.get(candidateText);
    if (!previous || candidate.distance > previous.distance || candidate.distance === previous.distance && candidate.frequency > previous.frequency) {
      candidates.set(candidateText, candidate);
    }
  }
  return [...candidates.values()];
}

function phraseSuggestions(
  indices: SearchIndexState[],
  text: string,
  rawOptions: unknown,
  collateEvaluator?: PhraseCollateEvaluator,
): Record<string, unknown>[] {
  const options = asObject(rawOptions) ?? {};
  const supportedOptions = new Set([
    "field", "text", "analyzer", "size", "shard_size", "max_errors", "real_word_error_likelihood", "confidence",
    "token_limit", "gram_size", "separator", "smoothing", "highlight", "direct_generator", "collate", "force_unigrams",
  ]);
  const unknownOption = Object.keys(options).find((key) => !supportedOptions.has(key));
  if (unknownOption) throw badRequest(`phrase suggester does not support option [${unknownOption}]`);
  const field = options.field;
  if (typeof field !== "string" || field.length === 0) throw badRequest("phrase suggester requires a [field]");
  const size = integerOption(options, "size", 5, 0, 1000);
  const shardSize = integerOption(options, "shard_size", size, 0, 1000);
  const confidence = numberOption(options, "confidence", 1, 0, Number.MAX_VALUE);
  const maxErrors = numberOption(options, "max_errors", 0.5, Number.MIN_VALUE, Number.MAX_VALUE);
  const realWordErrorLikelihood = numberOption(options, "real_word_error_likelihood", 0.95, Number.MIN_VALUE, 1);
  const tokenLimit = integerOption(options, "token_limit", 10, 1, 1000);
  const forceUnigrams = options.force_unigrams ?? true;
  if (typeof forceUnigrams !== "boolean") throw badRequest("phrase suggester [force_unigrams] must be a boolean");
  const separator = options.separator === undefined ? " " : options.separator;
  if (typeof separator !== "string" || separator.length === 0) throw badRequest("phrase suggester [separator] must be a non-empty string");
  const highlight = options.highlight === undefined ? undefined : asObject(options.highlight);
  if (options.highlight !== undefined && !highlight) throw badRequest("phrase suggester [highlight] must be an object");
  if (highlight) {
    const unsupported = Object.keys(highlight).find((key) => key !== "pre_tag" && key !== "post_tag");
    if (unsupported) throw badRequest(`phrase suggester [highlight] does not support [${unsupported}]`);
    if (typeof highlight.pre_tag !== "string" || typeof highlight.post_tag !== "string") {
      throw badRequest("phrase suggester [highlight] requires [pre_tag] and [post_tag]");
    }
  }
  const smoothing = phraseSmoothing(options.smoothing);
  let collateQuery: unknown;
  let collateParams: Record<string, unknown> = {};
  let collatePrune = false;
  if (options.collate !== undefined) {
    const collate = asObject(options.collate);
    if (!collate) throw badRequest("phrase suggester [collate] must be an object");
    const unknownCollateOption = Object.keys(collate).find((key) => !["query", "params", "prune"].includes(key));
    if (unknownCollateOption) throw badRequest(`phrase suggester [collate] does not support [${unknownCollateOption}]`);
    const query = asObject(collate.query);
    if (!query || query.source === undefined) throw badRequest("phrase suggester [collate] requires [query.source]");
    collateQuery = query.source;
    if (collate.params !== undefined) {
      const params = asObject(collate.params);
      if (!params) throw badRequest("phrase suggester [collate][params] must be an object");
      collateParams = params;
    }
    if (collate.prune !== undefined && typeof collate.prune !== "boolean") {
      throw badRequest("phrase suggester [collate][prune] must be a boolean");
    }
    collatePrune = collate.prune === true;
    if (!collateEvaluator) throw badRequest("phrase suggester [collate] is unavailable in this search context");
  }
  const mapping = indices.map((index) => fieldMapping(index.metadata.mappings, field)).find((value) => value !== undefined);
  const analyzer = mappingAnalyzer(mapping, options);
  const gramSize = integerOption(options, "gram_size", detectedPhraseGramSize(indices[0], analyzer), 1, 1000);
  const unigramTokens = analyzedPhraseTokens(text, analyzer, indices[0]);
  if (forceUnigrams && unigramTokens.length === 0 && text.length > 0) {
    const analyzed = analyzedTokens(text, analyzer, [], indices[0]?.metadata.settings ?? {}, indices[0]?.synonymSets)
      .filter((token) => token.type !== "SYNONYM");
    if (analyzed.length > 0 && analyzed.every((token) => token.type === "SHINGLE")) {
      throw badRequest("At least one unigram is required but all tokens were ngrams");
    }
  }
  const tokens = forceUnigrams ? unigramTokens : analyzedPhraseTokens(text, analyzer, indices[0], true);
  const baseEntry = { text, offset: 0, length: text.length };
  if (tokens.length === 0 || tokens.length >= tokenLimit || size === 0 || shardSize === 0) {
    return [{ ...baseEntry, options: [] }];
  }
  const rawGenerators = options.direct_generator;
  let generators: Record<string, unknown>[];
  if (rawGenerators === undefined) {
    generators = [{ field }];
  } else {
    if (!Array.isArray(rawGenerators)) throw badRequest("phrase suggester [direct_generator] must be an array");
    generators = rawGenerators.map((rawGenerator, position) => {
      const generator = asObject(rawGenerator);
      if (!generator) throw badRequest(`phrase suggester [direct_generator][${position}] must be an object`);
      const generatorOptions = new Set([
        "field", "size", "shard_size", "suggest_mode", "max_edits", "prefix_length", "min_word_length", "max_inspections",
        "min_doc_freq", "max_term_freq", "accuracy", "string_distance", "sort", "pre_filter", "post_filter",
      ]);
      const unknownGeneratorOption = Object.keys(generator).find((key) => !generatorOptions.has(key));
      if (unknownGeneratorOption) {
        throw badRequest(`phrase suggester [direct_generator][${position}] does not support [${unknownGeneratorOption}]`);
      }
      if (typeof generator.field !== "string" || generator.field.length === 0) {
        throw badRequest(`phrase suggester [direct_generator][${position}] requires a [field]`);
      }
      return generator;
    });
  }
  const candidateSets = tokens.map((token) => {
    const candidates: PhraseCandidate[] = [{ text: token.term, distance: 1, frequency: 0 }];
    const byText = new Map<string, PhraseCandidate>();
    for (const generator of generators) {
      for (const candidate of phraseGeneratorOptions(indices, String(generator.field), token.term, generator, token.shingle === true)) {
        if (candidate.text === token.term) continue;
        const previous = byText.get(candidate.text);
        if (!previous || candidate.distance > previous.distance || candidate.distance === previous.distance && candidate.frequency > previous.frequency) {
          byText.set(candidate.text, candidate);
        }
      }
    }
    const ordered = [...byText.values()].sort((left, right) => right.distance - left.distance
      || right.frequency - left.frequency || left.text.localeCompare(right.text)).slice(0, shardSize);
    candidates.push(...ordered);
    return candidates;
  });
  const stats = phraseLanguageModel(indices, field, separator);
  const originals = tokens.map((token) => ({
    text: token.term,
    distance: 1,
    frequency: stats.unigramCounts.get(token.term) ?? stats.gramCounts.get(token.term) ?? 0,
  }));
  let inputLogScore = 0;
  for (let position = 0; position < originals.length; position += 1) {
    inputLogScore += phraseWordScore(originals[position]!, originals, position, gramSize, stats, separator, smoothing, realWordErrorLikelihood);
  }
  const cutoff = confidence === 0 ? 0 : Math.exp(inputLogScore) * confidence;
  const maxCorrections = Math.max(1, maxErrors >= 1 ? Math.floor(maxErrors) : Math.round(maxErrors * tokens.length));
  const phraseCandidates = new Map<string, { candidates: PhraseCandidate[]; score: number }>();
  const path: PhraseCandidate[] = [];
  let scoredPaths = 0;
  const maximumScoredPaths = 1_000_000;
  const visit = (position: number, corrections: number, logScore: number): void => {
    if (position === candidateSets.length) {
      if (corrections === 0) return;
      const score = Math.exp(logScore);
      if (score <= cutoff) return;
      const key = path.map((candidate) => candidate.text).join(separator);
      const previous = phraseCandidates.get(key);
      if (!previous || score > previous.score) phraseCandidates.set(key, { candidates: [...path], score });
      return;
    }
    for (const candidate of candidateSets[position]!) {
      const changed = candidate.text !== tokens[position]!.term;
      if (changed && corrections >= maxCorrections) continue;
      scoredPaths += 1;
      if (scoredPaths > maximumScoredPaths) throw badRequest("phrase suggester query is too complex; reduce [token_limit], [direct_generator] [size], or [max_errors]");
      path[position] = candidate;
      const score = phraseWordScore(candidate, path, position, gramSize, stats, separator, smoothing, realWordErrorLikelihood);
      if (Number.isFinite(score)) visit(position + 1, corrections + Number(changed), logScore + score);
    }
  };
  visit(0, 0, 0);
  const optionsForPhrase = [...phraseCandidates.values()]
    .sort((left, right) => right.score - left.score || left.candidates.map((candidate) => candidate.text).join(separator)
      .localeCompare(right.candidates.map((candidate) => candidate.text).join(separator)))
    .slice(0, Math.max(size, shardSize))
    .flatMap(({ candidates, score }) => {
      const suggestion = candidates.map((candidate) => candidate.text).join(separator);
      const collateMatch = collateQuery === undefined ? true : collateEvaluator!(collateQuery, suggestion, { ...collateParams, suggestion });
      if (!collateMatch && !collatePrune) return [];
      return [{
        text: suggestion,
        score,
        ...(highlight ? { highlighted: phraseHighlight(originals, candidates, separator, String(highlight.pre_tag), String(highlight.post_tag)) } : {}),
        ...(collateQuery !== undefined && collatePrune ? { collate_match: collateMatch } : {}),
      }];
    })
    .slice(0, size);
  return [{ ...baseEntry, options: optionsForPhrase }];
}

export function runSuggesters(
  indices: SearchIndexState[],
  value: unknown,
  sourceSelector?: SearchRequest["_source"],
  collateEvaluator?: PhraseCollateEvaluator,
): Record<string, unknown> {
  const request = asObject(value);
  if (!request) throw badRequest("search [suggest] must be an object");
  const globalText = request.text;
  if (globalText !== undefined && typeof globalText !== "string") throw badRequest("search [suggest.text] must be a string");
  const suggestions: Record<string, unknown> = {};
  for (const [name, rawDefinition] of Object.entries(request)) {
    if (name === "text") continue;
    const definition = asObject(rawDefinition);
    if (!definition) throw badRequest(`suggestion [${name}] must be an object`);
    const suggesterEntries = Object.entries(definition).filter(([key]) => !["text", "prefix", "regex"].includes(key));
    if (suggesterEntries.length !== 1) throw badRequest(`suggestion [${name}] must define exactly one suggester`);
    const [type, options] = suggesterEntries[0]!;
    const suggesterOptions = asObject(options) ?? {};
    const text = suggesterOptions.text ?? definition.text ?? globalText;
    if (type === "term") {
      if (typeof text !== "string") throw badRequest(`suggestion [${name}] requires [text]`);
      suggestions[name] = termSuggestions(indices, text, suggesterOptions);
      continue;
    }
    if (type === "phrase") {
      if (typeof text !== "string") throw badRequest(`suggestion [${name}] requires [text]`);
      suggestions[name] = phraseSuggestions(indices, text, suggesterOptions, collateEvaluator);
      continue;
    }
    if (type === "completion") {
      if (definition.regex !== undefined) {
        if (typeof definition.regex !== "string") throw badRequest(`suggestion [${name}] [regex] must be a string`);
        if (definition.prefix !== undefined) throw badRequest(`suggestion [${name}] cannot define both [prefix] and [regex]`);
        suggestions[name] = completionSuggestions(indices, { type: "regex", value: definition.regex }, suggesterOptions, sourceSelector);
        continue;
      }
      const prefix = definition.prefix ?? suggesterOptions.prefix ?? text;
      if (typeof prefix !== "string") throw badRequest(`suggestion [${name}] requires [prefix]`);
      suggestions[name] = completionSuggestions(indices, { type: "prefix", value: prefix }, suggesterOptions, sourceSelector);
      continue;
    }
    throw badRequest(`suggester type [${type}] is not supported`);
  }
  return suggestions;
}
