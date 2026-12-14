import { badRequest } from "./errors.js";
import type { SearchIndexState, SearchRequest } from "./types.js";

interface SuggestToken {
  text: string;
  term: string;
  offset: number;
  length: number;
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
  return number > 1 ? number : documentCount * number;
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
}

interface CompletionOption {
  text: string;
  index: string;
  id: string;
  score: number;
  source: Record<string, unknown>;
}

function fieldMapping(mappings: Record<string, unknown>, path: string): Record<string, unknown> | undefined {
  let current: Record<string, unknown> = mappings;
  for (const segment of path.split(".")) {
    const properties = asObject(current.properties) ?? {};
    const fields = asObject(current.fields) ?? {};
    const child = properties[segment] ?? fields[segment];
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

function completionInputs(value: unknown): CompletionInput[] {
  const inputs: CompletionInput[] = [];
  const add = (rawInput: unknown, rawWeight: unknown): void => {
    const values = typeof rawInput === "string" ? [rawInput] : rawInput;
    if (!Array.isArray(values) || values.length === 0 || !values.every((entry) => typeof entry === "string")) return;
    const weight = rawWeight === undefined ? 1 : Number(rawWeight);
    if (!Number.isSafeInteger(weight) || weight < 1) return;
    for (const text of values as string[]) {
      if (text.length > 0) inputs.push({ text, weight });
    }
  };
  for (const candidate of flatten(value)) {
    if (typeof candidate === "string") add(candidate, undefined);
    else {
      const object = asObject(candidate);
      if (object && "input" in object) add(object.input, object.weight);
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
  prefix: string,
  rawOptions: unknown,
  sourceSelector: SearchRequest["_source"],
): Record<string, unknown>[] {
  const options = asObject(rawOptions) ?? {};
  const field = options.field;
  if (typeof field !== "string" || field.length === 0) throw badRequest("completion suggester requires a [field]");
  const size = options.size === undefined ? 5 : Number(options.size);
  if (!Number.isSafeInteger(size) || size < 0) throw badRequest("completion suggester [size] must be a non-negative integer");
  const skipDuplicates = options.skip_duplicates ?? false;
  if (typeof skipDuplicates !== "boolean") throw badRequest("completion suggester [skip_duplicates] must be a boolean");
  const candidates: CompletionOption[] = [];
  for (const index of indices) {
    const mapping = fieldMapping(index.metadata.mappings, field);
    if (!mapping) continue;
    if (mapping.type !== "completion") {
      throw badRequest(`completion suggester field [${field}] is not mapped as type [completion]`);
    }
    const preserveSeparators = mapping.preserve_separators !== false;
    const maxInputLength = Number(mapping.max_input_length ?? 50);
    if (!Number.isSafeInteger(maxInputLength) || maxInputLength < 1) {
      throw badRequest(`completion field [${field}] has an invalid [max_input_length]`);
    }
    const inputAnalyzer = mapping.analyzer ?? "simple";
    const searchAnalyzer = mapping.search_analyzer ?? inputAnalyzer;
    const normalizedPrefix = normalizeCompletionText(prefix, searchAnalyzer, preserveSeparators);
    for (const document of index.documents.values()) {
      const inputs = completionInputs(fieldValue(document.source, field));
      const bestByText = new Map<string, CompletionInput>();
      for (const input of inputs) {
        const clipped = Array.from(input.text).slice(0, maxInputLength).join("");
        const normalizedInput = normalizeCompletionText(clipped, inputAnalyzer, preserveSeparators);
        if (!normalizedInput.startsWith(normalizedPrefix)) continue;
        const previous = bestByText.get(clipped);
        if (!previous || input.weight > previous.weight) bestByText.set(clipped, { text: clipped, weight: input.weight });
      }
      for (const input of bestByText.values()) {
        candidates.push({
          text: input.text,
          index: index.metadata.name,
          id: document.id,
          score: input.weight,
          source: document.source,
        });
      }
    }
  }
  candidates.sort((left, right) => right.score - left.score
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
    text: prefix,
    offset: 0,
    length: prefix.length,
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

export function runSuggesters(indices: SearchIndexState[], value: unknown, sourceSelector?: SearchRequest["_source"]): Record<string, unknown> {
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
    if (type === "completion") {
      const prefix = definition.prefix ?? suggesterOptions.prefix ?? text;
      if (typeof prefix !== "string") throw badRequest(`suggestion [${name}] requires [prefix]`);
      suggestions[name] = completionSuggestions(indices, prefix, suggesterOptions, sourceSelector);
      continue;
    }
    throw badRequest(`suggester type [${type}] is not supported`);
  }
  return suggestions;
}
