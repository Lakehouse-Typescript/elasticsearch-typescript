import { badRequest } from "./errors.js";
import { solrSynonymMappings } from "./synonyms.js";
import type { StoredDocument, StoredScriptDefinition, SynonymRuleDefinition } from "./types.js";
import type { GeoShapeGeometry } from "./geo-shape.js";

export interface AnalyzedToken {
  token: string;
  start_offset: number;
  end_offset: number;
  type: string;
  position: number;
  positionLength: number;
}

export interface SearchIndexAnalysisContext {
  mappings: Record<string, unknown>;
  settings: Record<string, unknown>;
  synonymSets?: ReadonlyMap<string, SynonymRuleDefinition[]>;
}

function objectValue(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

const defaultStopWords = new Set(["a", "an", "and", "are", "as", "at", "be", "by", "for", "from", "in", "is", "it", "of", "on", "or", "that", "the", "to", "was", "with"]);
const maximumSynonymPaths = 256;
const tokenVariantCache = new WeakMap<object, Map<string, string[][]>>();

export interface SynonymAnalysisContext {
  now?: number;
  documentsByIndex?: ReadonlyMap<string, StoredDocument[]>;
  indexAnalysisContextsByName?: ReadonlyMap<string, SearchIndexAnalysisContext>;
  settings?: Record<string, unknown>;
  mappings?: Record<string, unknown>;
  allowExpensiveQueries?: boolean;
  geoShapeIndexEnabled?: boolean;
  synonymSets?: ReadonlyMap<string, SynonymRuleDefinition[]>;
  indexName?: string;
  storedScripts?: ReadonlyMap<string, StoredScriptDefinition>;
  resolveGeoShape?: (reference: { index: string; id: string; path: string; routing?: string }) => GeoShapeGeometry;
  resolveTermsLookup?: (reference: { index: string; id: string; path: string; routing?: string }) => unknown[];
  resolvePercolateDocument?: (reference: { index: string; id: string; routing?: string; version?: number; preference?: string }) => { index: string; source: Record<string, unknown>; version: number };
}

interface AnalysisFilter {
  name: string;
  definition: Record<string, unknown>;
  type: string;
}

function analysisDefinitions(settings: Record<string, unknown> | undefined, section: "analyzer" | "filter"): Record<string, unknown> {
  if (!settings) return {};
  const index = objectValue(settings.index);
  const analysis = objectValue(settings.analysis)
    ?? objectValue(settings["index.analysis"])
    ?? objectValue(index?.analysis);
  return objectValue(analysis?.[section])
    ?? objectValue(settings[`analysis.${section}`])
    ?? objectValue(settings[`index.analysis.${section}`])
    ?? {};
}

function tokenizerEntries(text: string, tokenizer: string): Array<{ token: string; start: number; end: number }> {
  if (tokenizer === "keyword") return [{ token: text, start: 0, end: text.length }];
  const expression = tokenizer === "whitespace" ? /\S+/gu
    : tokenizer === "simple" ? /[\p{L}]+/gu
      : /[\p{L}\p{N}_]+/gu;
  return [...text.matchAll(expression)].map((match) => ({
    token: match[0],
    start: match.index,
    end: match.index + match[0].length,
  }));
}

function analyzerConfiguration(analyzer: string, settings: Record<string, unknown> | undefined): {
  tokenizer: string;
  filters: unknown[];
} {
  const definitions = analysisDefinitions(settings, "analyzer");
  const custom = objectValue(definitions[analyzer]);
  if (custom) {
    return {
      tokenizer: String(custom.tokenizer ?? "standard"),
      filters: Array.isArray(custom.filter) ? custom.filter : [],
    };
  }
  const tokenizer = ["keyword", "whitespace", "simple"].includes(analyzer) ? analyzer : "standard";
  return { tokenizer, filters: analyzer === "stop" ? ["stop"] : [] };
}

function resolveFilters(filters: unknown[], settings: Record<string, unknown> | undefined): AnalysisFilter[] {
  const definitions = analysisDefinitions(settings, "filter");
  return filters.map((raw) => {
    const inline = objectValue(raw);
    const name = inline ? String(inline.type ?? "") : String(raw);
    const definition = inline ?? objectValue(definitions[name]) ?? { type: name };
    return { name, definition, type: String(definition.type ?? name) };
  });
}

function stopWords(filter: Record<string, unknown>): Set<string> {
  const configured = filter.stopwords ?? filter.stop_words;
  if (configured === "_none_") return new Set();
  if (Array.isArray(configured)) return new Set(configured.map(String).map((word) => word.toLocaleLowerCase()));
  if (typeof configured === "string" && configured !== "_english_") {
    return new Set(configured.split(",").map((word) => word.trim().toLocaleLowerCase()).filter(Boolean));
  }
  return defaultStopWords;
}

function applyBasicFilter(tokens: string[], filter: AnalysisFilter): string[] {
  if (filter.type === "lowercase") return tokens.map((token) => token.toLocaleLowerCase());
  if (filter.type === "stop") {
    const excluded = stopWords(filter.definition);
    return tokens.filter((token) => !excluded.has(token.toLocaleLowerCase()));
  }
  if (filter.type === "shingle") {
    const minimum = Number(filter.definition.min_shingle_size ?? 2);
    const maximum = Number(filter.definition.max_shingle_size ?? 2);
    if (!Number.isSafeInteger(minimum) || !Number.isSafeInteger(maximum) || minimum < 2 || maximum < minimum) {
      throw badRequest("shingle token filter requires [min_shingle_size] and [max_shingle_size] integers where 2 <= min <= max");
    }
    const separator = filter.definition.token_separator === undefined ? " " : filter.definition.token_separator;
    if (typeof separator !== "string") throw badRequest("shingle token filter [token_separator] must be a string");
    const outputUnigrams = filter.definition.output_unigrams ?? true;
    if (typeof outputUnigrams !== "boolean") throw badRequest("shingle token filter [output_unigrams] must be a boolean");
    const outputUnigramsIfNoShingles = filter.definition.output_unigrams_if_no_shingles ?? false;
    if (typeof outputUnigramsIfNoShingles !== "boolean") {
      throw badRequest("shingle token filter [output_unigrams_if_no_shingles] must be a boolean");
    }
    const shingles: string[] = [];
    let foundShingle = false;
    for (let position = 0; position < tokens.length; position += 1) {
      if (outputUnigrams) shingles.push(tokens[position]!);
      for (let size = minimum; size <= maximum && position + size <= tokens.length; size += 1) {
        shingles.push(tokens.slice(position, position + size).join(separator));
        foundShingle = true;
      }
    }
    if (!foundShingle && outputUnigramsIfNoShingles) return tokens;
    return shingles;
  }
  return tokens;
}

function tokenizeSynonymTerm(value: string, tokenizer: string, preceding: AnalysisFilter[]): string[] {
  let tokens = tokenizerEntries(value, tokenizer).map((entry) => entry.token);
  if (tokenizer !== "keyword" || preceding.some((filter) => filter.type === "lowercase")) {
    tokens = tokens.map((token) => token.toLocaleLowerCase());
  }
  for (const filter of preceding) tokens = applyBasicFilter(tokens, filter);
  return tokens;
}

function synonymMappings(
  filter: AnalysisFilter,
  tokenizer: string,
  preceding: AnalysisFilter[],
  context: SynonymAnalysisContext,
): Array<{ input: string[]; output: string[] }> {
  const definition = filter.definition;
  const rawRules: string[] = [];
  if (typeof definition.synonyms_set === "string") {
    if (definition.updateable !== true) throw badRequest("a [synonyms_set] filter requires [updateable: true]");
    const rules = context.synonymSets?.get(definition.synonyms_set);
    if (!rules) throw badRequest(`synonyms set [${definition.synonyms_set}] referenced by analyzer was not found`);
    rawRules.push(...rules.map((rule) => rule.synonyms));
  } else if (Array.isArray(definition.synonyms)) {
    rawRules.push(...definition.synonyms.map(String));
  } else if (typeof definition.synonyms === "string") {
    rawRules.push(definition.synonyms);
  }
  const mappings: Array<{ input: string[]; output: string[] }> = [];
  const lenient = definition.lenient === undefined ? definition.updateable === true : definition.lenient === true;
  for (const rule of rawRules) {
    try {
      for (const mapping of solrSynonymMappings(rule, definition.expand !== false)) {
        const input = tokenizeSynonymTerm(mapping.input, tokenizer, preceding);
        const output = tokenizeSynonymTerm(mapping.output, tokenizer, preceding);
        if (input.length === 0 || output.length === 0) {
          if (!lenient) throw badRequest(`synonym rule [${rule}] has an empty token after analyzer filters`);
          continue;
        }
        mappings.push({ input, output });
      }
    } catch (error) {
      if (!lenient) throw error;
    }
  }
  return mappings;
}

function expandPath(path: string[], mappings: Array<{ input: string[]; output: string[] }>): string[][] {
  const results: string[][] = [];
  const visit = (position: number, prefix: string[]): void => {
    if (results.length >= maximumSynonymPaths) return;
    if (position >= path.length) {
      results.push(prefix);
      return;
    }
    const matching = mappings
      .filter((mapping) => mapping.input.every((token, offset) => path[position + offset] === token))
      .sort((left, right) => Number(JSON.stringify(left.input) !== JSON.stringify(left.output))
        - Number(JSON.stringify(right.input) !== JSON.stringify(right.output)));
    if (matching.length === 0) {
      visit(position + 1, [...prefix, path[position]!]);
      return;
    }
    for (const mapping of matching) visit(position + mapping.input.length, [...prefix, ...mapping.output]);
  };
  visit(0, []);
  return results.length > 0 ? results : [path];
}

function uniquePaths(paths: string[][]): string[][] {
  const seen = new Set<string>();
  return paths.filter((path) => {
    const key = JSON.stringify(path);
    if (seen.has(key)) return false;
    seen.add(key);
    return true;
  }).slice(0, maximumSynonymPaths);
}

function cachedTokenVariants(text: string, analyzer: string, context: SynonymAnalysisContext, mode: "index" | "search"): string[][] {
  const cacheOwner = context.synonymSets ?? context.settings ?? context.mappings;
  if (!cacheOwner) return analyzedTokenVariants(text, analyzer, context);
  let cache = tokenVariantCache.get(cacheOwner);
  if (!cache) {
    cache = new Map();
    tokenVariantCache.set(cacheOwner, cache);
  }
  const key = JSON.stringify([mode, text, analyzer]);
  const cached = cache.get(key);
  if (cached) return cached;
  const paths = analyzedTokenVariants(text, analyzer, context);
  if (cache.size >= 20_000) cache.clear();
  cache.set(key, paths);
  return paths;
}

function tokenVariants(
  text: string,
  analyzer: string,
  context: SynonymAnalysisContext = {},
  extraFilters: unknown = [],
  includeSynonyms = true,
): string[][] {
  const configuration = analyzerConfiguration(analyzer, context.settings);
  const filters = resolveFilters([...configuration.filters, ...(Array.isArray(extraFilters) ? extraFilters : [])], context.settings);
  const entries = tokenizerEntries(text, configuration.tokenizer);
  let paths = [entries.map((entry) => entry.token)];
  if (configuration.tokenizer !== "keyword" || filters.some((filter) => filter.type === "lowercase")) {
    paths = paths.map((path) => path.map((token) => token.toLocaleLowerCase()));
  }
  const preceding: AnalysisFilter[] = [];
  for (const filter of filters) {
    if (filter.type === "synonym" || filter.type === "synonym_graph") {
      if (includeSynonyms) {
        const mappings = synonymMappings(filter, configuration.tokenizer, preceding, context);
        if (mappings.length > 0) paths = uniquePaths(paths.flatMap((path) => expandPath(path, mappings)));
      }
    } else {
      paths = paths.map((path) => applyBasicFilter(path, filter));
      preceding.push(filter);
    }
  }
  return paths;
}

export function analyzedTokenVariants(
  text: string,
  analyzer: string,
  context: SynonymAnalysisContext = {},
  extraFilters: unknown = [],
): string[][] {
  return tokenVariants(text, analyzer, context, extraFilters);
}

function mappingAtPath(mappings: Record<string, unknown> | undefined, path: string): Record<string, unknown> | undefined {
  if (!mappings) return undefined;
  let current: Record<string, unknown> = mappings;
  for (const segment of path.split(".")) {
    const properties = objectValue(current.properties) ?? {};
    const field = objectValue(properties[segment]);
    if (!field) return undefined;
    current = field;
  }
  return current;
}

export function queryTokenVariants(
  text: unknown,
  field: string,
  options: Record<string, unknown>,
  context: SynonymAnalysisContext,
): string[][] {
  const mapping = mappingAtPath(context.mappings, field);
  const analyzer = String(options.analyzer ?? mapping?.search_analyzer ?? mapping?.analyzer ?? (mapping?.type === "keyword" ? "keyword" : "standard"));
  return cachedTokenVariants(String(text ?? ""), analyzer, context, "search");
}

export function indexedTokenVariants(
  text: string,
  field: string,
  context: SynonymAnalysisContext,
): string[][] {
  const mapping = mappingAtPath(context.mappings, field);
  const analyzer = String(mapping?.analyzer ?? (mapping?.type === "keyword" ? "keyword" : "standard"));
  return cachedTokenVariants(text, analyzer, context, "index");
}

export function analyzedTokens(
  text: string,
  analyzer: string,
  filters: unknown,
  settings: Record<string, unknown> = {},
  synonymSets?: ReadonlyMap<string, SynonymRuleDefinition[]>,
): AnalyzedToken[] {
  const context = { settings, ...(synonymSets ? { synonymSets } : {}) };
  const base = tokenVariants(text, analyzer, context, filters, false)[0] ?? [];
  const paths = analyzedTokenVariants(text, analyzer, context, filters);
  const configuration = analyzerConfiguration(analyzer, settings);
  const entries = tokenizerEntries(text, configuration.tokenizer);
  const resolvedFilters = resolveFilters([...configuration.filters, ...(Array.isArray(filters) ? filters : [])], settings);
  const shingleFilter = resolvedFilters.find((filter) => filter.type === "shingle");
  const shingleSeparator = shingleFilter?.definition.token_separator === undefined
    ? " "
    : String(shingleFilter.definition.token_separator);
  const baseArcLengths = new Map<number, number>();
  const pathDifferences = paths.map((path) => {
    let prefix = 0;
    while (prefix < base.length && prefix < path.length && base[prefix] === path[prefix]) prefix += 1;
    let suffix = 0;
    while (suffix < base.length - prefix && suffix < path.length - prefix
      && base[base.length - suffix - 1] === path[path.length - suffix - 1]) suffix += 1;
    const sourceLength = base.length - prefix - suffix;
    const targetLength = path.length - prefix - suffix;
    if (sourceLength === 1 && targetLength > 1) baseArcLengths.set(prefix, Math.max(baseArcLengths.get(prefix) ?? 1, targetLength));
    return { prefix, suffix, sourceLength, targetLength, isBase: JSON.stringify(path) === JSON.stringify(base) };
  });
  const result: AnalyzedToken[] = [];
  const seen = new Set<string>();
  paths.forEach((path, pathIndex) => {
    const difference = pathDifferences[pathIndex]!;
    let nextUnigramPosition = 0;
    path.forEach((token, position) => {
      const key = `${position}\u0000${token}`;
      if (seen.has(key)) return;
      seen.add(key);
      const inSynonymSpan = position >= difference.prefix && position < path.length - difference.suffix
        && difference.targetLength > 0;
      const spanStart = entries[Math.min(difference.prefix, Math.max(entries.length - 1, 0))];
      const spanEndIndex = Math.min(difference.prefix + Math.max(difference.sourceLength, 1) - 1, Math.max(entries.length - 1, 0));
      const spanEnd = entries[spanEndIndex];
      const isShingle = shingleFilter !== undefined && shingleSeparator.length > 0 && token.includes(shingleSeparator);
      const shingleParts = isShingle ? token.split(shingleSeparator) : [];
      const shingleStart = isShingle
        ? entries.findIndex((entry, entryPosition) => shingleParts.every((part, partOffset) =>
          entries[entryPosition + partOffset]?.token.toLocaleLowerCase() === part.toLocaleLowerCase()))
        : -1;
      const unigramStart = !isShingle && shingleFilter !== undefined
        ? entries.findIndex((entry, entryPosition) => entryPosition >= nextUnigramPosition
          && entry.token.toLocaleLowerCase() === token.toLocaleLowerCase())
        : -1;
      const sourcePosition = inSynonymSpan ? position
        : isShingle && shingleStart >= 0 ? shingleStart
          : unigramStart >= 0 ? unigramStart : position;
      if (!isShingle && unigramStart >= 0) nextUnigramPosition = unigramStart + 1;
      const entry = inSynonymSpan
        ? { start: spanStart?.start ?? 0, end: spanEnd?.end ?? text.length }
        : isShingle && shingleStart >= 0
          ? {
            start: entries[shingleStart]!.start,
            end: entries[shingleStart + shingleParts.length - 1]!.end,
          }
          : entries[Math.min(unigramStart >= 0 ? unigramStart : position, Math.max(entries.length - 1, 0))];
      const positionLength = inSynonymSpan && difference.targetLength === 1 && difference.sourceLength > 1
        ? difference.sourceLength
        : difference.isBase ? baseArcLengths.get(position) ?? 1 : 1;
      result.push({
        token,
        start_offset: entry?.start ?? 0,
        end_offset: entry?.end ?? text.length,
        type: inSynonymSpan ? "SYNONYM" : isShingle ? "SHINGLE" : "<ALPHANUM>",
        position: sourcePosition,
        positionLength,
      });
    });
  });
  return result;
}
