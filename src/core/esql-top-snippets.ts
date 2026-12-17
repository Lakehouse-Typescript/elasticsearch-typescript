import { analyzedTokens } from "./analysis.js";
import { badRequest } from "./errors.js";
import { chunkEsqlSentenceText } from "./esql-chunking.js";

export interface EsqlTopSnippetsOptions {
  numSnippets: number;
  numWords: number;
  highlight: boolean;
  preTag: string;
  postTag: string;
  encoder: "default" | "html";
  order: "score" | "none";
  analyzer: string;
}

interface SnippetCandidate {
  text: string;
  position: number;
  termFrequencies: Map<string, number>;
  tokenCount: number;
}

interface ScoredSnippet {
  text: string;
  score: number;
  position: number;
}

const builtInAnalyzers = new Set([
  "arabic", "armenian", "basque", "bengali", "brazilian", "bulgarian", "catalan", "cjk", "classic", "czech",
  "danish", "dutch", "english", "estonian", "fingerprint", "finnish", "french", "galician", "german", "greek",
  "hindi", "hungarian", "indonesian", "irish", "italian", "keyword", "latvian", "lithuanian", "lowercase",
  "norwegian", "pattern", "persian", "portuguese", "romanian", "russian", "simple", "sorani", "spanish", "standard",
  "stop", "swedish", "thai", "turkish", "whitespace",
]);
const MAX_INTEGER = 2_147_483_647;

function objectValue(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function analysisDefinitions(settings: Record<string, unknown>, section: "analyzer"): Record<string, unknown> {
  const index = objectValue(settings.index);
  const analysis = objectValue(settings.analysis)
    ?? objectValue(settings["index.analysis"])
    ?? objectValue(index?.analysis);
  return objectValue(analysis?.[section])
    ?? objectValue(settings[`analysis.${section}`])
    ?? objectValue(settings[`index.analysis.${section}`])
    ?? {};
}

function analyzerAvailable(analyzer: string, settings: Record<string, unknown>): boolean {
  return builtInAnalyzers.has(analyzer.toLowerCase()) || Object.hasOwn(analysisDefinitions(settings, "analyzer"), analyzer);
}

export function esqlTopSnippetsOptions(
  value: unknown,
  settings?: Record<string, unknown>,
  validateAnalyzer = false,
): EsqlTopSnippetsOptions {
  const options = value === undefined ? {} : objectValue(value);
  if (!options) throw badRequest("ES|QL TOP_SNIPPETS options must be a constant object");

  const unsupported = Object.keys(options).find((name) => ![
    "num_snippets", "num_words", "highlight", "pre_tag", "post_tag", "encoder", "order", "analyzer",
  ].includes(name));
  if (unsupported) throw badRequest(`ES|QL TOP_SNIPPETS does not support option [${unsupported}]`);

  const integerOption = (name: "num_snippets" | "num_words", fallback: number, minimum: number): number => {
    const raw = options[name] ?? fallback;
    if (typeof raw !== "number" || !Number.isSafeInteger(raw) || raw < minimum || raw > MAX_INTEGER) {
      throw badRequest(`ES|QL TOP_SNIPPETS [${name}] must be an integer between [${minimum}] and [${MAX_INTEGER}]`);
    }
    return raw;
  };
  const numSnippets = integerOption("num_snippets", 5, 1);
  const numWords = integerOption("num_words", 300, 0);
  const highlight = options.highlight ?? false;
  if (typeof highlight !== "boolean") throw badRequest("ES|QL TOP_SNIPPETS [highlight] must be a boolean");
  const preTag = options.pre_tag ?? "<em>";
  if (typeof preTag !== "string") throw badRequest("ES|QL TOP_SNIPPETS [pre_tag] must be a keyword");
  const postTag = options.post_tag ?? "</em>";
  if (typeof postTag !== "string") throw badRequest("ES|QL TOP_SNIPPETS [post_tag] must be a keyword");
  const encoder = options.encoder ?? "default";
  if (encoder !== "default" && encoder !== "html") {
    throw badRequest("ES|QL TOP_SNIPPETS [encoder] must be [default] or [html]");
  }
  const order = options.order ?? "score";
  if (order !== "score" && order !== "none") throw badRequest("ES|QL TOP_SNIPPETS [order] must be [score] or [none]");
  const analyzer = options.analyzer ?? "standard";
  if (typeof analyzer !== "string" || analyzer.length === 0) {
    throw badRequest("ES|QL TOP_SNIPPETS [analyzer] must be a non-empty keyword");
  }
  if (validateAnalyzer && !analyzerAvailable(analyzer, settings ?? {})) {
    throw badRequest(`ES|QL TOP_SNIPPETS analyzer [${analyzer}] is not registered`);
  }
  if (!highlight && ["pre_tag", "post_tag", "encoder"].some((name) => Object.hasOwn(options, name))) {
    throw badRequest("ES|QL TOP_SNIPPETS [pre_tag], [post_tag], and [encoder] options require [highlight] to be true");
  }

  return { numSnippets, numWords, highlight, preTag, postTag, encoder, order, analyzer };
}

function textValues(value: unknown): string[] {
  if (Array.isArray(value)) return value.flatMap(textValues);
  if (value === null || value === undefined) return [];
  if (typeof value !== "string") throw badRequest("ES|QL TOP_SNIPPETS field must contain string values");
  return [value];
}

function escapeHtml(value: string): string {
  return value.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;").replaceAll("'", "&#x27;");
}

function trimLikeJava(value: string): string {
  return value.replace(/^[\u0000-\u0020]+|[\u0000-\u0020]+$/g, "");
}

function scoredCandidates(
  candidates: SnippetCandidate[],
  queryTerms: string[],
): ScoredSnippet[] {
  if (candidates.length === 0) return [];
  const documentFrequency = new Map<string, number>();
  for (const candidate of candidates) {
    for (const term of new Set(queryTerms)) {
      if (candidate.termFrequencies.has(term)) {
        documentFrequency.set(term, (documentFrequency.get(term) ?? 0) + 1);
      }
    }
  }
  const documentCount = candidates.length;
  const averageLength = candidates.reduce((sum, candidate) => sum + candidate.tokenCount, 0) / documentCount;
  const k1 = 1.2;
  const b = 0.75;
  const scored: ScoredSnippet[] = [];
  for (const candidate of candidates) {
    let score = 0;
    for (const term of queryTerms) {
      const frequency = candidate.termFrequencies.get(term) ?? 0;
      const frequencyAcrossDocuments = documentFrequency.get(term) ?? 0;
      if (frequency === 0 || frequencyAcrossDocuments === 0) continue;
      const inverseDocumentFrequency = Math.log1p(
        (documentCount - frequencyAcrossDocuments + 0.5) / (frequencyAcrossDocuments + 0.5),
      );
      const lengthNorm = averageLength === 0 ? 1 : 1 - b + b * candidate.tokenCount / averageLength;
      score += inverseDocumentFrequency * (frequency * (k1 + 1)) / (frequency + k1 * lengthNorm);
    }
    if (score > 0) scored.push({ text: candidate.text, score, position: candidate.position });
  }
  return scored;
}

function highlightSnippet(
  text: string,
  queryTerms: Set<string>,
  options: EsqlTopSnippetsOptions,
  settings: Record<string, unknown>,
): string {
  const ranges = analyzedTokens(text, options.analyzer, [], settings)
    .filter((token) => queryTerms.has(token.token) && token.end_offset > token.start_offset)
    .map(({ start_offset, end_offset }) => ({ start: start_offset, end: end_offset }))
    .sort((left, right) => left.start - right.start || left.end - right.end)
    .filter((range, index, values) => index === 0 || range.start !== values[index - 1]!.start || range.end !== values[index - 1]!.end);
  const encode = options.encoder === "html" ? escapeHtml : (value: string): string => value;
  let cursor = 0;
  let output = "";
  for (const range of ranges) {
    if (range.start < cursor) continue;
    output += encode(text.slice(cursor, range.start));
    output += options.preTag + encode(text.slice(range.start, range.end)) + options.postTag;
    cursor = range.end;
  }
  return output + encode(text.slice(cursor));
}

export function topSnippets(
  fieldValue: unknown,
  queryValue: unknown,
  rawOptions: unknown,
  settings: Record<string, unknown> = {},
): string | string[] | null {
  const options = esqlTopSnippetsOptions(rawOptions, settings, true);
  if (fieldValue === null || fieldValue === undefined || queryValue === null || queryValue === undefined) return null;
  if (typeof queryValue !== "string") throw badRequest("ES|QL TOP_SNIPPETS query must be a keyword or text value");
  const queryText = queryValue;
  if (!queryText.trim()) return null;
  const values = textValues(fieldValue);
  if (values.length === 0) return null;
  const analyzedQueryTerms = analyzedTokens(queryText, options.analyzer, [], settings).map(({ token }) => token);
  const queryTerms = new Set(analyzedQueryTerms);
  if (queryTerms.size === 0) return null;

  const candidates: SnippetCandidate[] = [];
  let position = 0;
  for (const value of values) {
    for (const chunk of options.numWords === 0 ? [value] : chunkEsqlSentenceText(value, options.numWords)) {
      const termFrequencies = new Map<string, number>();
      const tokens = analyzedTokens(chunk, options.analyzer, [], settings);
      for (const { token } of tokens) termFrequencies.set(token, (termFrequencies.get(token) ?? 0) + 1);
      candidates.push({ text: chunk, position, termFrequencies, tokenCount: tokens.length });
      position += 1;
    }
  }
  const scored = scoredCandidates(candidates, analyzedQueryTerms);
  if (options.order === "score") scored.sort((left, right) => right.score - left.score || left.position - right.position);
  else scored.sort((left, right) => left.position - right.position);
  const snippets = scored.slice(0, options.numSnippets).map(({ text }) => trimLikeJava(options.highlight
    ? highlightSnippet(text, queryTerms, options, settings)
    : text));
  return snippets.length === 0 ? null : snippets.length === 1 ? snippets[0]! : snippets;
}
