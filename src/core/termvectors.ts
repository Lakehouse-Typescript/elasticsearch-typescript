import { analyzedTokens } from "./analysis.js";
import type { DocumentSource, IndexMetadata, StoredDocument } from "./types.js";

export interface TermVectorOptions {
  fields?: string | string[];
  offsets?: boolean;
  positions?: boolean;
  payloads?: boolean;
  term_statistics?: boolean;
  field_statistics?: boolean;
  per_field_analyzer?: Record<string, string>;
  filter?: Record<string, unknown>;
  routing?: string | string[];
}

interface TermVectorField {
  name: string;
  sourceName: string;
  type: "text" | "keyword";
  mapping: Record<string, unknown>;
}

interface TermToken {
  token: string;
  start_offset: number;
  end_offset: number;
  position: number;
}

interface AnalyzerConfig {
  analyzer: string;
  filters?: unknown[];
}

function asObject(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function setting(settings: Record<string, unknown>, path: string): unknown {
  if (settings[path] !== undefined) return settings[path];
  let value: unknown = settings;
  for (const segment of path.split(".")) value = asObject(value)?.[segment];
  return value;
}

function collectMappingFields(mappings: Record<string, unknown>): TermVectorField[] {
  const result: TermVectorField[] = [];
  const visit = (mapping: Record<string, unknown>, prefix: string, sourcePrefix: string): void => {
    const properties = asObject(mapping.properties) ?? {};
    for (const [name, raw] of Object.entries(properties)) {
      const fieldMapping = asObject(raw) ?? {};
      const fieldName = prefix ? `${prefix}.${name}` : name;
      const sourceName = sourcePrefix ? `${sourcePrefix}.${name}` : name;
      const type = fieldMapping.type;
      if ((type === "text" || type === "keyword") && fieldMapping.index !== false) {
        result.push({ name: fieldName, sourceName, type, mapping: fieldMapping });
      }
      const fields = asObject(fieldMapping.fields) ?? {};
      for (const [multiName, multiRaw] of Object.entries(fields)) {
        const multiMapping = asObject(multiRaw) ?? {};
        if ((multiMapping.type === "text" || multiMapping.type === "keyword") && multiMapping.index !== false) {
          result.push({ name: `${fieldName}.${multiName}`, sourceName, type: multiMapping.type, mapping: multiMapping });
        }
      }
      if (type === undefined || type === "object" || type === "nested") {
        visit(fieldMapping, fieldName, sourceName);
      }
    }
  };
  visit(mappings, "", "");
  return result;
}

function sourceValues(source: DocumentSource): Map<string, unknown[]> {
  const values = new Map<string, unknown[]>();
  const visit = (value: unknown, path: string): void => {
    if (Array.isArray(value)) {
      for (const entry of value) visit(entry, path);
      return;
    }
    if (value !== null && typeof value === "object") {
      for (const [key, entry] of Object.entries(value as Record<string, unknown>)) {
        visit(entry, path ? `${path}.${key}` : key);
      }
      return;
    }
    if (!path || value === null || value === undefined) return;
    const entries = values.get(path) ?? [];
    entries.push(value);
    values.set(path, entries);
  };
  visit(source, "");
  return values;
}

function analyzerFor(field: TermVectorField, metadata: IndexMetadata, options: TermVectorOptions): AnalyzerConfig {
  const requested = options.per_field_analyzer?.[field.name] ?? field.mapping.analyzer;
  const name = typeof requested === "string" ? requested : field.type === "keyword" ? "keyword" : "standard";
  if (["standard", "keyword", "whitespace", "simple", "stop"].includes(name)) return { analyzer: name };
  const definitions = asObject(setting(metadata.settings, "index.analysis.analyzer"))
    ?? asObject(setting(metadata.settings, "analysis.analyzer"));
  const definition = asObject(definitions?.[name]);
  if (!definition) return { analyzer: field.type === "keyword" ? "keyword" : "standard" };
  const tokenizer = String(definition.tokenizer ?? "standard");
  const analyzer = ["keyword", "whitespace", "simple"].includes(tokenizer) ? tokenizer : "standard";
  return { analyzer, ...(Array.isArray(definition.filter) ? { filters: definition.filter } : {}) };
}

function tokensForField(valuesBySourcePath: Map<string, unknown[]>, field: TermVectorField, metadata: IndexMetadata, options: TermVectorOptions): TermToken[] {
  const values = valuesBySourcePath.get(field.sourceName) ?? [];
  const analyzer = analyzerFor(field, metadata, options);
  const tokens: TermToken[] = [];
  let positionBase = 0;
  let offsetBase = 0;
  for (const value of values) {
    const text = String(value);
    const ignoreAbove = Number(field.mapping.ignore_above);
    if (field.type === "keyword" && Number.isFinite(ignoreAbove) && text.length > ignoreAbove) continue;
    const analyzed = analyzedTokens(text, analyzer.analyzer, analyzer.filters);
    for (const token of analyzed) {
      tokens.push({
        token: token.token,
        start_offset: token.start_offset + offsetBase,
        end_offset: token.end_offset + offsetBase,
        position: token.position + positionBase,
      });
    }
    positionBase += analyzed.length + 100;
    offsetBase += text.length + 1;
  }
  return tokens;
}

function numberOption(value: unknown, fallback: number): number {
  const number = Number(value);
  return Number.isFinite(number) ? number : fallback;
}

function fieldPatterns(fields: string | string[] | undefined): string[] | undefined {
  if (fields === undefined) return undefined;
  return (Array.isArray(fields) ? fields : fields.split(",")).map((field) => field.trim()).filter(Boolean);
}

function matchesField(name: string, patterns: string[] | undefined): boolean {
  if (!patterns) return true;
  return patterns.some((pattern) => {
    const expression = new RegExp(`^${pattern.replace(/[.+^${}()|[\]\\]/g, "\\$&").replaceAll("*", ".*").replaceAll("?", ".")}$`);
    return expression.test(name);
  });
}

export function buildTermVectors(
  source: DocumentSource,
  shardDocuments: StoredDocument[],
  metadata: IndexMetadata,
  options: TermVectorOptions = {},
): Record<string, unknown> {
  const fields = collectMappingFields(metadata.mappings).filter((field) => matchesField(field.name, fieldPatterns(options.fields)));
  const currentValues = sourceValues(source);
  const shardValues = shardDocuments.map((document) => sourceValues(document.source));
  const output: Record<string, unknown> = {};
  for (const field of fields) {
    const currentTokens = tokensForField(currentValues, field, metadata, options);
    const currentTerms = new Map<string, TermToken[]>();
    for (const token of currentTokens) {
      const terms = currentTerms.get(token.token) ?? [];
      terms.push(token);
      currentTerms.set(token.token, terms);
    }
    const shardTerms = shardValues.map((values) => {
      const terms = new Map<string, number>();
      for (const token of tokensForField(values, field, metadata, options)) {
        terms.set(token.token, (terms.get(token.token) ?? 0) + 1);
      }
      return terms;
    });
    const docCount = shardTerms.filter((terms) => terms.size > 0).length;
    let sumDocFreq = 0;
    let sumTtf = 0;
    const docFrequencies = new Map<string, number>();
    const totalTermFrequencies = new Map<string, number>();
    for (const terms of shardTerms) {
      for (const [term, frequency] of terms) {
        docFrequencies.set(term, (docFrequencies.get(term) ?? 0) + 1);
        totalTermFrequencies.set(term, (totalTermFrequencies.get(term) ?? 0) + frequency);
        sumDocFreq += 1;
        sumTtf += frequency;
      }
    }

    const filter = options.filter;
    const candidates = [...currentTerms.entries()].map(([term, tokens]) => {
      const docFrequency = docFrequencies.get(term) ?? 0;
      const score = tokens.length * Math.log(1 + (docCount + 1) / (docFrequency + 1));
      return { term, tokens, docFrequency, score };
    }).filter(({ term, tokens, docFrequency }) => {
      if (!filter) return true;
      const length = [...term].length;
      return tokens.length >= numberOption(filter.min_term_freq, 1)
        && tokens.length <= numberOption(filter.max_term_freq, Number.POSITIVE_INFINITY)
        && docFrequency >= numberOption(filter.min_doc_freq, 1)
        && docFrequency <= numberOption(filter.max_doc_freq, Number.POSITIVE_INFINITY)
        && length >= numberOption(filter.min_word_length, 0)
        && length <= numberOption(filter.max_word_length, Number.POSITIVE_INFINITY);
    });
    if (filter) candidates.sort((left, right) => right.score - left.score || left.term.localeCompare(right.term));
    const limitedCandidates = filter
      ? candidates.slice(0, Math.max(0, Math.floor(numberOption(filter.max_num_terms, 25))))
      : candidates.sort((left, right) => left.term.localeCompare(right.term));
    const terms: Record<string, unknown> = {};
    for (const candidate of limitedCandidates) {
      const termInfo: Record<string, unknown> = { term_freq: candidate.tokens.length };
      if (options.term_statistics === true) {
        termInfo.doc_freq = candidate.docFrequency;
        termInfo.ttf = totalTermFrequencies.get(candidate.term) ?? 0;
      }
      if (filter) termInfo.score = candidate.score;
      const tokenInfo = candidate.tokens.flatMap((token) => {
        const item: Record<string, number> = {};
        if (options.positions !== false) item.position = token.position;
        if (options.offsets !== false) {
          item.start_offset = token.start_offset;
          item.end_offset = token.end_offset;
        }
        return Object.keys(item).length > 0 ? [item] : [];
      });
      if (tokenInfo.length > 0) termInfo.tokens = tokenInfo;
      terms[candidate.term] = termInfo;
    }
    const fieldInfo: Record<string, unknown> = { terms };
    if (options.field_statistics !== false) {
      fieldInfo.field_statistics = { doc_count: docCount, sum_doc_freq: sumDocFreq, sum_ttf: sumTtf };
    }
    output[field.name] = fieldInfo;
  }
  return output;
}
