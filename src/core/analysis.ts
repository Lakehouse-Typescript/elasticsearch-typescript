import { badRequest } from "./errors.js";
import snowball from "snowball-stemmers";
import { ownValue } from "./safe-path.js";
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

const defaultStopWords = new Set([
  "a", "an", "and", "are", "as", "at", "be", "but", "by", "for", "if", "in", "into", "is", "it",
  "no", "not", "of", "on", "or", "such", "that", "the", "their", "then", "there", "these", "they",
  "this", "to", "was", "will", "with",
]);
const stemmers = new Map<string, { stem(word: string): string }>();
const maximumSynonymPaths = 256;
const tokenVariantCache = new WeakMap<object, Map<string, string[][]>>();

/** The documents of each index. Few queries read them, so they can be collected when one does. */
export interface IndexDocuments {
  has(index: string): boolean;
  get(index: string): StoredDocument[] | undefined;
}

export interface SynonymAnalysisContext {
  now?: number;
  documentsByIndex?: IndexDocuments;
  indexAnalysisContextsByName?: ReadonlyMap<string, SearchIndexAnalysisContext>;
  settings?: Record<string, unknown>;
  mappings?: Record<string, unknown>;
  allowExpensiveQueries?: boolean;
  geoShapeIndexEnabled?: boolean;
  synonymSets?: ReadonlyMap<string, SynonymRuleDefinition[]>;
  indexName?: string;
  /** Other names that a query on `_index` accepts for the index. */
  indexAliases?: readonly string[];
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

function analysisDefinitions(
  settings: Record<string, unknown> | undefined,
  section: "analyzer" | "filter" | "normalizer" | "char_filter" | "tokenizer",
): Record<string, unknown> {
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

export function hasCustomTokenization(settings?: Record<string, unknown>): boolean {
  return Object.keys(analysisDefinitions(settings, "analyzer")).length > 0
    || Object.keys(analysisDefinitions(settings, "tokenizer")).length > 0;
}

function edgeNgramSizes(definition: Record<string, unknown>): { min: number; max: number } {
  const min = Number(definition.min_gram ?? 1);
  const max = Number(definition.max_gram ?? 2);
  if (!Number.isSafeInteger(min) || !Number.isSafeInteger(max) || min < 1 || max < min) {
    throw badRequest("edge_ngram requires positive [min_gram] and [max_gram] with min <= max");
  }
  return { min, max };
}

function edgeNgrams(token: string, definition: Record<string, unknown>): string[] {
  const { min, max } = edgeNgramSizes(definition);
  const characters = [...token];
  const grams: string[] = [];
  for (let length = min; length <= Math.min(max, characters.length); length += 1) {
    grams.push(characters.slice(0, length).join(""));
  }
  if (definition.preserve_original === true && !grams.includes(token)) grams.push(token);
  return grams;
}

const standardTokenPattern = /[\p{L}\p{N}_]+(?:['’＇][\p{L}\p{N}_]+)*/gu;

function tokenizerEntries(text: string, tokenizer: string, settings?: Record<string, unknown>): Array<{ token: string; start: number; end: number }> {
  const definition = objectValue(analysisDefinitions(settings, "tokenizer")[tokenizer]) ?? {};
  const type = String(definition.type ?? tokenizer);
  if (!["standard", "keyword", "whitespace", "simple", "letter", "lowercase", "edge_ngram"].includes(type)) {
    throw badRequest(`Failed to find tokenizer [${tokenizer}]`);
  }
  if (type === "edge_ngram") {
    const tokenChars = Array.isArray(definition.token_chars) ? definition.token_chars.map(String) : [];
    const custom = String(definition.custom_token_chars ?? "");
    const isTokenChar = (character: string): boolean => tokenChars.length === 0
      || tokenChars.some((kind) => kind === "letter" ? /\p{L}/u.test(character)
        : kind === "digit" ? /\p{N}/u.test(character)
          : kind === "whitespace" ? /\s/u.test(character)
            : kind === "punctuation" ? /\p{P}/u.test(character)
              : kind === "symbol" ? /\p{S}/u.test(character) : kind === "custom" && custom.includes(character));
    const entries: Array<{ token: string; start: number; end: number }> = [];
    let segment = "";
    let start = 0;
    let offset = 0;
    const flush = (): void => {
      for (const token of edgeNgrams(segment, definition)) entries.push({ token, start, end: start + token.length });
      segment = "";
    };
    for (const character of text) {
      if (isTokenChar(character)) {
        if (!segment) start = offset;
        segment += character;
      } else if (segment) flush();
      offset += character.length;
    }
    if (segment) flush();
    return entries;
  }
  tokenizer = type === "letter" || type === "lowercase" ? "simple" : type;
  if (tokenizer === "keyword") return [{ token: text, start: 0, end: text.length }];
  const expression = tokenizer === "whitespace" ? /\S+/gu
    : tokenizer === "simple" ? /[\p{L}]+/gu
      : standardTokenPattern;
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
  if ((analyzer === "english" && !custom) || custom?.type === "english") {
    return {
      tokenizer: "standard",
      filters: [
        { type: "stemmer", language: "possessive_english" },
        "lowercase",
        { type: "stop", stopwords: custom?.stopwords ?? "_english_" },
        { type: "keyword_marker", keywords: custom?.stem_exclusion ?? [] },
        { type: "stemmer", language: "english" },
      ],
    };
  }
  if (custom) {
    return {
      tokenizer: String(custom.tokenizer ?? "standard"),
      filters: Array.isArray(custom.filter) ? custom.filter : [],
    };
  }
  if (!["standard", "keyword", "whitespace", "simple", "stop", "edge_ngram"].includes(analyzer)) {
    throw badRequest(`Failed to find global analyzer [${analyzer}]`);
  }
  const tokenizer = ["keyword", "whitespace", "simple", "edge_ngram"].includes(analyzer) ? analyzer : "standard";
  return { tokenizer, filters: analyzer === "stop" ? ["stop"] : [] };
}

function resolveFilters(filters: unknown[], settings: Record<string, unknown> | undefined): AnalysisFilter[] {
  const definitions = analysisDefinitions(settings, "filter");
  return filters.map((raw) => {
    const inline = objectValue(raw);
    const name = inline ? String(inline.type ?? "") : String(raw);
    const definition = inline ?? objectValue(definitions[name]) ?? { type: name };
    const type = String(definition.type ?? name);
    if (!["lowercase", "uppercase", "asciifolding", "trim", "cjk_width", "stop", "porter_stem", "stemmer", "limit", "shingle", "keyword_marker", "synonym", "synonym_graph", "edge_ngram"].includes(type)) {
      throw badRequest(`Failed to find token filter [${name}]`);
    }
    return { name, definition, type };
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

function applyBasicFilter(tokens: string[], filter: AnalysisFilter, marked: ReadonlySet<string> = new Set()): string[] {
  if (filter.type === "edge_ngram") return tokens.flatMap((token) => edgeNgrams(token, filter.definition));
  if (filter.type === "lowercase") return tokens.map((token) => token.toLocaleLowerCase());
  if (filter.type === "uppercase") return tokens.map((token) => token.toLocaleUpperCase());
  if (filter.type === "asciifolding") return tokens.map((token) => token.normalize("NFD").replace(/\p{M}+/gu, "").replaceAll("ß", "ss").replaceAll("ẞ", "SS"));
  if (filter.type === "trim") return tokens.map((token) => token.trim());
  if (filter.type === "cjk_width") return tokens.map((token) => token.normalize("NFKC"));
  if (filter.type === "stop") {
    const excluded = stopWords(filter.definition);
    return tokens.filter((token) => !excluded.has(token.toLocaleLowerCase()));
  }
  if (filter.type === "porter_stem" || filter.type === "stemmer") {
    const language = filter.type === "porter_stem" ? "porter"
      : String(filter.definition.language ?? filter.definition.name ?? "porter").toLowerCase();
    if (language === "possessive_english" || language === "possessiveenglish") {
      return tokens.map((token) => token.replace(/(?:['’＇][sS]|['’＇])$/u, ""));
    }
    const algorithm = language === "english" || language === "porter" ? "porter"
      : language === "porter2" ? "english" : undefined;
    if (!algorithm) return tokens;
    let stemmer = stemmers.get(algorithm);
    if (!stemmer) {
      stemmer = snowball.newStemmer(algorithm);
      stemmers.set(algorithm, stemmer);
    }
    return tokens.map((token) => marked.has(token) ? token : stemmer.stem(token));
  }
  if (filter.type === "limit") {
    const maximum = Number(filter.definition.max_token_count ?? 1);
    if (!Number.isSafeInteger(maximum) || maximum < 1) {
      throw badRequest("limit token filter [max_token_count] must be a positive integer");
    }
    return tokens.slice(0, maximum);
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

function mappingCharacterFilter(value: string, definition: Record<string, unknown>): string {
  if (!Array.isArray(definition.mappings) || !definition.mappings.every((entry) => typeof entry === "string")) {
    throw badRequest("mapping character filter requires [mappings] to be an array of strings");
  }
  const mappings = definition.mappings.map((entry) => {
    const [source, replacement = ""] = String(entry).split(/\s*=>\s*/u, 2);
    return [source!, replacement] as const;
  }).filter(([source]) => source.length > 0).sort((left, right) => right[0].length - left[0].length);
  let output = "";
  for (let index = 0; index < value.length;) {
    const match = mappings.find(([source]) => value.startsWith(source, index));
    if (match) {
      output += match[1];
      index += match[0].length;
    } else {
      const codePoint = value.codePointAt(index)!;
      output += String.fromCodePoint(codePoint);
      index += codePoint > 0xffff ? 2 : 1;
    }
  }
  return output;
}

export function normalizeKeywordValue(
  value: string,
  normalizer: string | undefined,
  settings: Record<string, unknown> = {},
): string {
  if (normalizer === undefined) return value;
  if (normalizer === "lowercase") return value.toLocaleLowerCase();
  const definition = objectValue(analysisDefinitions(settings, "normalizer")[normalizer]);
  if (!definition) throw badRequest(`normalizer [${normalizer}] not found`);

  let normalized = value;
  for (const rawFilter of Array.isArray(definition.char_filter) ? definition.char_filter : []) {
    const name = String(rawFilter);
    const charFilter = objectValue(analysisDefinitions(settings, "char_filter")[name]);
    if (!charFilter) throw badRequest(`character filter [${name}] not found`);
    const type = String(charFilter.type ?? name);
    if (type === "mapping") normalized = mappingCharacterFilter(normalized, charFilter);
    else throw badRequest(`character filter [${name}] is not available for keyword normalizers`);
  }

  const filters = resolveFilters(Array.isArray(definition.filter) ? definition.filter : [], settings);
  for (const filter of filters) {
    if (!["lowercase", "uppercase", "asciifolding", "trim", "cjk_width"].includes(filter.type)) {
      throw badRequest(`token filter [${filter.name}] is not available for keyword normalizers`);
    }
    normalized = applyBasicFilter([normalized], filter)[0] ?? normalized;
  }
  return normalized;
}

const esqlCategorizeDateWords = new Set([
  "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday",
  "Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun",
  "January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December",
  "Jan", "Feb", "Mar", "Apr", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec", "GMT", "UTC",
]);

const esqlCategorizeBuiltInAnalyzers = new Set(["standard", "simple", "whitespace", "keyword", "stop"]);

function firstLineWithLetters(text: string): string {
  const lines = text.split(/\r?\n/u);
  return lines.find((line) => /\p{L}/u.test(line)) ?? "";
}

function esqlCategorizeTokensForTokenizer(text: string, tokenizer: string): string[] {
  if (tokenizer !== "standard") return tokenizerEntries(text, tokenizer).map((entry) => entry.token);
  const expression = /[\p{L}\p{N}_]+(?:[.,][\p{L}\p{N}_]+)*|[\p{L}\p{N}_]+/gu;
  return [...text.matchAll(expression)].map((match) => match[0]);
}

export function esqlCategorizationTokens(
  text: string,
  analyzer: string | undefined,
  settings: Record<string, unknown> = {},
): string[] {
  const defaultAnalyzer = analyzer === undefined;
  if (defaultAnalyzer) {
    return esqlCategorizeTokensForTokenizer(firstLineWithLetters(text), "standard")
      .filter((token) => !esqlCategorizeDateWords.has(token))
      .slice(0, 100);
  }

  const definitions = analysisDefinitions(settings, "analyzer");
  const analyzerDefinition = objectValue(definitions[analyzer]);
  if (!analyzerDefinition && !esqlCategorizeBuiltInAnalyzers.has(analyzer)) {
    throw badRequest(`Failed to find global analyzer [${analyzer}]`);
  }

  const configuration = analyzerConfiguration(analyzer, settings);
  let tokens = esqlCategorizeTokensForTokenizer(text, configuration.tokenizer);
  if (!analyzerDefinition && ["standard", "simple", "stop"].includes(analyzer)) {
    tokens = tokens.map((token) => token.toLocaleLowerCase());
  }

  const filters = resolveFilters(configuration.filters, settings);
  for (const filter of filters) {
    if (filter.type === "limit") {
      const maximum = Number(filter.definition.max_token_count ?? 1);
      if (!Number.isSafeInteger(maximum) || maximum < 1) {
        throw badRequest("limit token filter [max_token_count] must be a positive integer");
      }
      tokens = tokens.slice(0, maximum);
    } else {
      tokens = applyBasicFilter(tokens, filter);
    }
  }
  return tokens.slice(0, 100);
}

function tokenizeSynonymTerm(value: string, tokenizer: string, preceding: AnalysisFilter[], settings?: Record<string, unknown>): string[] {
  let tokens = tokenizerEntries(value, tokenizer, settings).map((entry) => entry.token);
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
        const input = tokenizeSynonymTerm(mapping.input, tokenizer, preceding, context.settings);
        const output = tokenizeSynonymTerm(mapping.output, tokenizer, preceding, context.settings);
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
  configuredFiltersOverride?: unknown[],
): string[][] {
  const configuration = analyzerConfiguration(analyzer, context.settings);
  const configuredFilters = configuredFiltersOverride ?? configuration.filters;
  const filters = resolveFilters([...configuredFilters, ...(Array.isArray(extraFilters) ? extraFilters : [])], context.settings);
  const entries = tokenizerEntries(text, configuration.tokenizer, context.settings);
  let paths = [entries.map((entry) => entry.token)];
  if (configuration.tokenizer !== "keyword" || filters.some((filter) => filter.type === "lowercase")) {
    paths = paths.map((path) => path.map((token) => token.toLocaleLowerCase()));
  }
  const preceding: AnalysisFilter[] = [];
  const marked = new Set<string>();
  for (const filter of filters) {
    if (filter.type === "synonym" || filter.type === "synonym_graph") {
      if (includeSynonyms) {
        const mappings = synonymMappings(filter, configuration.tokenizer, preceding, context);
        if (mappings.length > 0) paths = uniquePaths(paths.flatMap((path) => expandPath(path, mappings)));
      }
    } else {
      if (filter.type === "keyword_marker" && Array.isArray(filter.definition.keywords)) {
        const keywords = new Set(filter.definition.keywords.map(String));
        for (const path of paths) {
          for (const token of path) {
            if (keywords.has(token)) marked.add(token);
          }
        }
      }
      paths = paths.map((path) => applyBasicFilter(path, filter, marked));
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

/** The mapping of a field that is no multi-field. Only these have an analyzer of their own in a search. */
export function mappingAtPath(mappings: Record<string, unknown> | undefined, path: string): Record<string, unknown> | undefined {
  if (!mappings) return undefined;
  let current: Record<string, unknown> = mappings;
  for (const segment of path.split(".")) {
    const field = objectValue(ownValue(objectValue(current.properties) ?? {}, segment))
      ?? objectValue(ownValue(objectValue(current.fields) ?? {}, segment));
    if (!field) return undefined;
    current = field;
  }
  return current;
}

/** Whether the terms that the index holds for a field are the tokens that `indexedTokenVariants` finds. */
export function indexedTermsMatchSearch(mapping: Record<string, unknown>, settings: Record<string, unknown> | undefined): boolean {
  const analyzer = String(mapping.analyzer ?? (mapping.type === "keyword" ? "keyword" : "standard"));
  const { filters } = analyzerConfiguration(analyzer, settings);
  return !resolveFilters(filters, settings).some(({ type }) => type === "synonym" || type === "synonym_graph" || type === "shingle");
}

export function queryTokenVariants(
  text: unknown,
  field: string,
  options: Record<string, unknown>,
  context: SynonymAnalysisContext,
): string[][] {
  const mapping = mappingAtPath(context.mappings, field);
  const analyzer = String(options.analyzer ?? mapping?.search_analyzer ?? mapping?.analyzer ?? (mapping?.type === "keyword" ? "keyword" : "standard"));
  if (options.analyzer === undefined && mapping?.type === "keyword" && typeof mapping.normalizer === "string") {
    text = normalizeKeywordValue(String(text ?? ""), mapping.normalizer, context.settings);
  }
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

/** Whether an analyzer only splits text and lowers its case. Settings are never changed in place. */
const plainAnalyzers = new WeakMap<Record<string, unknown>, Map<string, "standard" | "keyword" | undefined>>();
const defaultSettings: Record<string, unknown> = {};

function plainAnalyzer(analyzer: string, settings: Record<string, unknown>): "standard" | "keyword" | undefined {
  let analyzers = plainAnalyzers.get(settings);
  if (!analyzers) plainAnalyzers.set(settings, analyzers = new Map());
  if (!analyzers.has(analyzer)) {
    const { tokenizer, filters } = analyzerConfiguration(analyzer, settings);
    const plain = filters.length === 0 && !Object.hasOwn(analysisDefinitions(settings, "tokenizer"), tokenizer)
      && (tokenizer === "standard" || tokenizer === "keyword");
    analyzers.set(analyzer, plain ? tokenizer : undefined);
  }
  return analyzers.get(analyzer);
}

/** The terms of `analyzedTokens`, without their positions. */
export function indexedTerms(text: string, analyzer: string, settings: Record<string, unknown> = defaultSettings): string[] {
  const tokenizer = plainAnalyzer(analyzer, settings);
  if (tokenizer === "keyword") return [text];
  if (tokenizer === "standard") return (text.match(standardTokenPattern) ?? []).map((token) => token.toLocaleLowerCase());
  return analyzedTokens(text, analyzer, [], settings).map(({ token }) => token);
}

export function analyzedTokens(
  text: string,
  analyzer: string,
  filters: unknown,
  settings: Record<string, unknown> = {},
  synonymSets?: ReadonlyMap<string, SynonymRuleDefinition[]>,
  configuredFiltersOverride?: unknown[],
): AnalyzedToken[] {
  const context = { settings, ...(synonymSets ? { synonymSets } : {}) };
  const configuration = analyzerConfiguration(analyzer, settings);
  const resolvedFilters = resolveFilters([...(configuredFiltersOverride ?? configuration.filters), ...(Array.isArray(filters) ? filters : [])], settings);
  const entries = tokenizerEntries(text, configuration.tokenizer, settings);
  if (!resolvedFilters.some((filter) => ["synonym", "synonym_graph", "shingle"].includes(filter.type))) {
    let tokens = entries.map((entry, position) => ({
      ...entry,
      position,
      token: configuration.tokenizer !== "keyword" || resolvedFilters.some((filter) => filter.type === "lowercase")
        ? entry.token.toLocaleLowerCase() : entry.token,
    }));
    const marked = new Set<string>();
    for (const filter of resolvedFilters) {
      if (filter.type === "keyword_marker" && Array.isArray(filter.definition.keywords)) {
        const keywords = new Set(filter.definition.keywords.map(String));
        for (const entry of tokens) if (keywords.has(entry.token)) marked.add(entry.token);
      } else if (filter.type === "limit") {
        const limited = applyBasicFilter(tokens.map((entry) => entry.token), filter);
        tokens = tokens.slice(0, limited.length);
      } else {
        tokens = tokens.flatMap((entry) => applyBasicFilter([entry.token], filter, marked)
          .map((token) => ({ ...entry, token })));
      }
    }
    return tokens.map(({ token, start, end, position }) => ({
      token, start_offset: start, end_offset: end, type: "<ALPHANUM>", position, positionLength: 1,
    }));
  }
  const base = tokenVariants(text, analyzer, context, filters, false, configuredFiltersOverride)[0] ?? [];
  const paths = configuredFiltersOverride === undefined
    ? analyzedTokenVariants(text, analyzer, context, filters)
    : tokenVariants(text, analyzer, context, filters, true, configuredFiltersOverride);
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

export function analyzedTokenPositionCount(
  text: string,
  analyzer: string,
  settings: Record<string, unknown> = {},
  enablePositionIncrements = true,
  synonymSets?: ReadonlyMap<string, SynonymRuleDefinition[]>,
): number {
  const configuredFilters = analyzerConfiguration(analyzer, settings).filters;
  const resolvedFilters = resolveFilters(configuredFilters, settings);
  if (resolvedFilters.some((filter) => filter.type === "synonym" || filter.type === "synonym_graph" || filter.type === "shingle")) {
    const countPositionGaps = enablePositionIncrements && resolvedFilters.some((filter) => filter.type === "stop");
    const effectiveFilters = countPositionGaps
      ? configuredFilters.filter((_filter, index) => resolvedFilters[index]?.type !== "stop")
      : configuredFilters;
    const tokens = analyzedTokens(text, analyzer, [], settings, synonymSets, countPositionGaps ? effectiveFilters : undefined);
    return new Set(tokens.map((token) => token.position)).size;
  }

  const tokenizer = analyzerConfiguration(analyzer, settings).tokenizer;
  let tokens = tokenizerEntries(text, tokenizer, settings).map(({ token }) => ({ token, positionIncrement: 1 }));
  if (tokenizer !== "keyword" || resolvedFilters.some((filter) => filter.type === "lowercase")) {
    tokens = tokens.map(({ token, positionIncrement }) => ({ token: token.toLocaleLowerCase(), positionIncrement }));
  }
  let trailingPositionIncrement = 0;
  for (const filter of resolvedFilters) {
    if (filter.type === "stop") {
      const excluded = stopWords(filter.definition);
      let skippedPositionIncrement = 0;
      const remaining = [] as typeof tokens;
      for (const token of tokens) {
        if (excluded.has(token.token.toLocaleLowerCase())) {
          skippedPositionIncrement += token.positionIncrement;
          continue;
        }
        remaining.push({ token: token.token, positionIncrement: token.positionIncrement + skippedPositionIncrement });
        skippedPositionIncrement = 0;
      }
      tokens = remaining;
      trailingPositionIncrement += skippedPositionIncrement;
      continue;
    }
    if (filter.type === "limit") {
      const maximum = Number(filter.definition.max_token_count ?? 1);
      if (!Number.isSafeInteger(maximum) || maximum < 1) {
        throw badRequest("limit token filter [max_token_count] must be a positive integer");
      }
      if (tokens.length >= maximum) {
        tokens = tokens.slice(0, maximum);
        trailingPositionIncrement = 0;
      }
      continue;
    }
    tokens = tokens.flatMap(({ token, positionIncrement }) => {
      const filtered = applyBasicFilter([token], filter);
      if (filtered.length === 0) {
        trailingPositionIncrement += positionIncrement;
        return [];
      }
      return filtered.map((filteredToken, index) => ({ token: filteredToken, positionIncrement: index === 0 ? positionIncrement : 0 }));
    });
  }
  return enablePositionIncrements
    ? tokens.reduce((total, token) => total + token.positionIncrement, trailingPositionIncrement)
    : tokens.reduce((total, token) => total + Math.min(1, token.positionIncrement), 0);
}

/** Positions include trailing stop words and a gap after each value, even an empty one. */
export function analyzedFieldValues(
  values: readonly unknown[],
  analyzer: string,
  mapping: Record<string, unknown> | undefined,
  settings: Record<string, unknown> = defaultSettings,
  synonymSets?: ReadonlyMap<string, SynonymRuleDefinition[]>,
): AnalyzedToken[] {
  const definition = objectValue(analysisDefinitions(settings, "analyzer")[analyzer]);
  const gap = Number(mapping?.position_increment_gap ?? definition?.position_increment_gap ?? 100);
  if (!Number.isSafeInteger(gap) || gap < 0) throw badRequest("[position_increment_gap] must be a non-negative integer");
  const result: AnalyzedToken[] = [];
  let position = 0;
  let offset = 0;
  for (let i = 0; i < values.length; i += 1) {
    const text = String(values[i]);
    if (mapping?.type === "keyword" && text.length > Number(mapping.ignore_above)) continue;
    const tokens = analyzedTokens(text, analyzer, [], settings, synonymSets);
    for (const token of tokens) {
      token.position += position;
      token.start_offset += offset;
      token.end_offset += offset;
      result.push(token);
    }
    if (i + 1 < values.length) {
      position += gap + (plainAnalyzer(analyzer, settings) ? tokens.length
        : analyzedTokenPositionCount(text, analyzer, settings, true, synonymSets));
      offset += text.length + 1;
    }
  }
  return result;
}
