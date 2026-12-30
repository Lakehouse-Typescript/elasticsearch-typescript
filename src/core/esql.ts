import { performance } from "node:perf_hooks";
import { indexedSource } from "./indexed-source.js";
import { exactInteger, exactIntegerValues, fieldNumberTokens, stringifyJsonWithBigInts } from "./json-number-tokens.js";
import { compareText } from "./text-order.js";
import { isIP } from "node:net";
import { createHash } from "node:crypto";
import { ApiError, badRequest, notFound } from "./errors.js";
import { analyzedTokens } from "./analysis.js";
import { dateMillis, isPlainUtcTimestamp } from "./date-query.js";
import { cloneStoredJson } from "./clone-json.js";
import { fieldMapping, matchesQuery, queryFieldTargets, queryStringFieldTargets, shouldExcludeVectorSource, sourceForHit, wholeTable, type WholeTableRequest } from "./query.js";
import { compileEsqlKqlQuery } from "./esql-kql.js";
import { detectEsqlChangePoints } from "./esql-change-point.js";
import { EsqlCategorizer, type EsqlCategorizeOptions } from "./esql-categorize.js";
import { chunkEsqlValue, validateEsqlChunkingSettings } from "./esql-chunking.js";
import { esqlTopSnippetsOptions, topSnippets } from "./esql-top-snippets.js";
import { ESQL_FILE_METADATA_COLUMNS } from "./esql-federation.js";
import type {
  EsqlFederationPartitionPredicate,
  EsqlFederationPartitionSpec,
  EsqlFederationTable,
} from "./esql-federation.js";
import { parsePrometheusTime } from "./prometheus.js";
import { evaluatePromQL, parsePromQL, parsePromQLDuration, PromQLExecutionError, PromQLSyntaxError, type PromQLPoint, type PromQLQueryRange, type PromQLValue } from "./promql.js";
import { evaluateEsqlMultivalueCall, isEsqlMultivalueFunction, validateEsqlMultivaluePattern } from "./esql-multivalue.js";
import { compileGrokPattern } from "./grok.js";
import type { ElasticsearchEngine } from "./engine.js";
import { compileSafeRegex } from "./safe-regex.js";
import { compileQueryLuceneRegex } from "./lucene-regex.js";
import { ownValue, safePathSegments, setOwnValue, setSafePathValue } from "./safe-path.js";
import { isUnitVector, numericVector, storedDenseVector, vectorSimilarity } from "./vector-index.js";
import { licenseRank } from "./license.js";
import type { SearchHit, SemanticTextVector } from "./types.js";
import { geoDistanceMeters, parseDistanceMeters, parseGeoPoints, type GeoPoint } from "./geo.js";
import { esqlRegisteredDomainFields, parseEsqlRegisteredDomain } from "./esql-registered-domain.js";
import {
  convertEsqlSpatialGridValue,
  encodeEsqlSpatialGridPoint,
  esqlSpatialGridCells,
  esqlSpatialGridPointMatches,
  esqlSpatialGridShape,
  stringifyEsqlSpatialGrid,
  validateEsqlSpatialGridPrecision,
  type EsqlSpatialGridType,
} from "./esql-spatial-grid.js";
import {
  bufferGeoShape,
  geoShapeFromPoints,
  geoShapeIsEmpty,
  matchesGeoShapeRelation,
  parseCartesianPoints,
  parseCartesianShape,
  parseGeoShape,
  overlayGeoShapes,
  simplifyGeoShape,
  simplifyGeoShapePreserveTopology,
  type GeoShapeBufferOptions,
  type GeoShapeGeometry,
  type GeoShapeOverlayOperation,
  type GeoShapeRelation,
} from "./geo-shape.js";
import { esqlUriPartFields, parseEsqlUriParts } from "./esql-uri-parts.js";
import { esqlUserAgentDefaultParserName, esqlUserAgentOutputFields } from "./esql-user-agent.js";
import { geoIpOutputFields } from "./geoip.js";

export interface EsqlColumn {
  name: string;
  type: string;
}

export interface EsqlResult {
  took: number;
  is_partial: false;
  _shards?: { total: number; successful: number; skipped: number; failed: number };
  columns: EsqlColumn[];
  values: unknown[][];
  all_columns?: EsqlColumn[];
  profile?: Record<string, unknown>;
  _clusters?: Record<string, unknown>;
  warnings?: string[];
}

export interface EsqlExecutionOptions {
  params?: unknown;
  filter?: unknown;
  profile?: boolean;
  includeExecutionMetadata?: boolean;
  timeZone?: string;
  queryName?: string;
  includeFrozen?: boolean;
  allowPartialResults?: boolean;
  maxRows?: number;
  maxFillNullFields?: number;
  maxBranchCountPerMerge?: number;
  metricsInfoMaxTimeRange?: unknown;
  rerankEnabled?: boolean;
  rerankLimit?: number;
  completionEnabled?: boolean;
  completionLimit?: number;
  denseVectorEnabled?: boolean;
  denseVectorLimit?: number;
  denseVectorBatchSize?: number;
  denseVectorBatchSizeExplicit?: boolean;
  denseVectorDefaultInferenceId?: string;
  executeRerank?: (inferenceId: string, query: string, input: string[], timeoutMs: number) => Promise<{
    rerank: Array<{ index: number; relevance_score: number }>;
  }>;
  executeCompletion?: (inferenceId: string, input: string, timeoutMs: number) => Promise<string>;
  executeDenseVector?: (
    inferenceId: string,
    inputType: "text" | "image",
    inputs: string[],
    timeoutMs: number,
  ) => Promise<number[][]>;
  resolveInferenceSimilarity?: (inferenceId: string) => string | undefined;
  executeEmbedding?: (
    inferenceId: string,
    inputType: "text" | "image" | "audio" | "video" | "pdf",
    input: string,
    timeoutMs: number,
  ) => Promise<number[]>;
  executeTextEmbedding?: (inferenceId: string, input: string, timeoutMs: number) => Promise<number[]>;
  executeSemanticTextInference?: (inferenceId: string, input: string, timeoutMs: number) => Promise<SemanticTextVector>;
  semanticTextDefaultInferenceId?: string;
  buildInfo?: { version: string; date: string; hash: string };
  loadPrometheusPoints?: (indexSelector: string, filter?: unknown) => PromQLPoint[];
  loadDataset?: (
    name: string,
    maxRows: number,
    partitionPredicate?: EsqlFederationPartitionPredicate,
    metadataFields?: string[],
  ) => Promise<EsqlFederationTable | undefined>;
}

const utf8Decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

const esqlSourceIndex = Symbol("esqlSourceIndex");
const esqlSourceId = Symbol("esqlSourceId");
const esqlSourceDocument = Symbol("esqlSourceDocument");
const esqlSourceMetadata = Symbol("esqlSourceMetadata");
const esqlDenseVectorMappingsKey = Symbol("esqlDenseVectorMappings");
const esqlMetadataFields = Symbol("esqlMetadataFields");

interface EsqlTable {
  columns: EsqlColumn[];
  rows: Array<Record<string, unknown>>;
  highlightQueries?: Expr[];
  shards?: { total: number; successful: number; skipped: number; failed: number };
  totalRows?: number;
}

interface EsqlSubqueryResult {
  columns: EsqlColumn[];
  values: unknown[][];
  normalized?: boolean;
  scalarValues?: unknown[];
  shards?: EsqlTable["shards"];
}

interface EsqlFromSource {
  kind: "index" | "subquery";
  value: string;
}

interface EsqlRangeValue {
  __esqlRange: true;
  type: "date_range" | "double_range";
  from: number;
  to: number;
}

interface EsqlTimeSpan {
  __esqlTimeSpan: true;
  type: "date_period" | "time_duration";
  count: number;
  unit: "year" | "quarter" | "month" | "week" | "day" | "hour" | "minute" | "second" | "millisecond";
}

type Expr =
  | { kind: "literal"; value: unknown }
  | { kind: "field"; name: string }
  | { kind: "star" }
  | { kind: "list"; values: Expr[] }
  | { kind: "tuple"; values: Expr[] }
  | { kind: "subquery"; query: string }
  | { kind: "map"; entries: Array<{ key: string; value: Expr }> }
  | { kind: "unary"; operator: string; value: Expr }
  | { kind: "binary"; operator: string; left: Expr; right: Expr }
  | { kind: "between"; value: Expr; lower: Expr; upper: Expr; not: boolean }
  | { kind: "is_null"; value: Expr; not: boolean }
  | { kind: "cast"; value: Expr; target: string }
  | { kind: "call"; name: string; args: Expr[] }
  | { kind: "case"; branches: Array<{ when: Expr; then: Expr }>; otherwise?: Expr };

interface ExpressionParseState {
  anonymousParameter: number;
  queryNow?: number;
  timeZone?: string;
  timestampType?: string;
  textEmbeddingCache?: Map<string, Promise<number[]>>;
  embeddingCache?: Map<string, Promise<number[]>>;
  semanticTextInferenceCache?: Map<string, Promise<SemanticTextVector>>;
  fullTextMatcher?: (name: "MATCH" | "QSTR" | "KQL", args: unknown[], row: Record<string, unknown>, expression?: Expr) => boolean;
  fullTextScorer?: (expression: Expr, row: Record<string, unknown>) => number;
  knnScoresByCall?: Map<Expr, WeakMap<Record<string, unknown>, number>>;
  knnWarnings?: Set<string>;
  knnWarningQuery?: string;
  knnWarningPosition?: number;
  vectorInferenceIdsByExpression?: WeakMap<Expr, Set<string>>;
  vectorInferenceIdsByField?: Map<string, Set<string>>;
  runtimeTextAnalyzers?: Map<string, string>;
  computedFields?: Set<string>;
  subqueryResults?: Map<string, EsqlSubqueryResult>;
  spatialShapeLicenseAllowed?: boolean;
  analysisSettingsForRow?: (row: Record<string, unknown>) => Record<string, unknown>;
  analysisSettingsForQuery?: () => Record<string, unknown>;
  spatialGridWarnings?: Set<string>;
  topSnippetsSettingsForRow?: (row: Record<string, unknown>) => Record<string, unknown>;
}

interface ExprToken {
  kind: "word" | "identifier" | "string" | "number" | "symbol" | "parameter" | "identifier_parameter";
  value: string;
  start: number;
  end: number;
}

const esqlSubqueryDepthKey = Symbol("esqlSubqueryDepth");
const esqlQueryNowKey = Symbol("esqlQueryNow");
const esqlIncludeVectorFieldsKey = Symbol("esqlIncludeVectorFields");
type InternalEsqlExecutionOptions = EsqlExecutionOptions & {
  [esqlSubqueryDepthKey]?: number;
  [esqlQueryNowKey]?: number;
  [esqlIncludeVectorFieldsKey]?: boolean;
};

const esqlTimeSeriesFunctionCalls = new Set([
  "ABSENT_OVER_TIME", "AVG_OVER_TIME", "CHANGES", "COUNT_DISTINCT_OVER_TIME", "COUNT_OVER_TIME", "DELTA", "DERIV",
  "FIRST_OVER_TIME", "IDELTA", "INCREASE", "IRATE", "LAST_OVER_TIME", "MAX_OVER_TIME", "MIN_OVER_TIME",
  "PERCENTILE_OVER_TIME", "PRESENT_OVER_TIME", "RATE", "RESETS", "STDDEV_OVER_TIME", "SUM_OVER_TIME", "VARIANCE_OVER_TIME",
]);

function parseEsqlTimeSpan(value: unknown, expectedType?: EsqlTimeSpan["type"]): EsqlTimeSpan | null {
  if (value !== null && typeof value === "object" && !Array.isArray(value)
    && (value as Partial<EsqlTimeSpan>).__esqlTimeSpan === true) {
    const span = value as EsqlTimeSpan;
    return expectedType === undefined || span.type === expectedType ? span : null;
  }
  if (typeof value !== "string") return null;
  const match = /^\s*([+-]?\d+)\s*([a-z]+)\s*$/i.exec(value);
  if (!match) return null;
  const count = Number(match[1]);
  if (!Number.isSafeInteger(count)) return null;
  const alias = match[2]!.toLowerCase();
  const dateUnits: Record<string, EsqlTimeSpan["unit"]> = {
    y: "year", yr: "year", year: "year", years: "year",
    q: "quarter", quarter: "quarter", quarters: "quarter",
    mo: "month", month: "month", months: "month",
    w: "week", week: "week", weeks: "week",
    d: "day", day: "day", days: "day",
  };
  const durationUnits: Record<string, EsqlTimeSpan["unit"]> = {
    h: "hour", hour: "hour", hours: "hour",
    m: "minute", min: "minute", minute: "minute", minutes: "minute",
    s: "second", sec: "second", second: "second", seconds: "second",
    ms: "millisecond", millisecond: "millisecond", milliseconds: "millisecond",
  };
  const dateUnit = dateUnits[alias];
  const durationUnit = durationUnits[alias];
  const type = dateUnit ? "date_period" : durationUnit ? "time_duration" : undefined;
  const unit = dateUnit ?? durationUnit;
  if (!type || !unit || expectedType !== undefined && expectedType !== type) return null;
  return { __esqlTimeSpan: true, type, count, unit };
}

function tokenizeExpression(value: string): ExprToken[] {
  const tokens: ExprToken[] = [];
  for (let position = 0; position < value.length;) {
    const character = value[position]!;
    if (/\s/.test(character)) {
      position += 1;
      continue;
    }
    if (character === "/" && value[position + 1] === "/") {
      position += 2;
      while (position < value.length && value[position] !== "\n") position += 1;
      continue;
    }
    if (character === "/" && value[position + 1] === "*") {
      const end = value.indexOf("*/", position + 2);
      if (end < 0) throw badRequest(`ES|QL has an unterminated comment at position [${position}]`);
      position = end + 2;
      continue;
    }
    if (character === "\"" && value.startsWith("\"\"\"", position)) {
      const start = position;
      position += 3;
      const end = value.indexOf("\"\"\"", position);
      if (end < 0) throw badRequest(`ES|QL has an unterminated triple-quoted value at position [${start}]`);
      tokens.push({ kind: "string", value: value.slice(position, end), start, end: end + 3 });
      position = end + 3;
      continue;
    }
    if (character === "`" || character === "\"" || character === "'") {
      const start = position++;
      let text = "";
      let closed = false;
      while (position < value.length) {
        const current = value[position++]!;
        if (current === character) {
          if (value[position] === character) {
            text += character;
            position += 1;
          } else {
            closed = true;
            break;
          }
        } else if (current === "\\" && position < value.length) {
          text += value[position++]!;
        } else text += current;
      }
      if (!closed) throw badRequest(`ES|QL has an unterminated quoted value at position [${start}]`);
      tokens.push({ kind: character === "`" ? "identifier" : "string", value: text, start, end: position });
      continue;
    }
    if (character === "?") {
      const tokenStart = position;
      const identifier = value[position + 1] === "?";
      position += identifier ? 2 : 1;
      const start = position;
      while (/[A-Za-z0-9_]/.test(value[position] ?? "")) position += 1;
      tokens.push({
        kind: identifier ? "identifier_parameter" : "parameter",
        value: value.slice(start, position),
        start: tokenStart,
        end: position,
      });
      continue;
    }
    if (/[0-9]/.test(character) || (character === "." && /[0-9]/.test(value[position + 1] ?? ""))) {
      const start = position++;
      while (/[0-9.]/.test(value[position] ?? "")) position += 1;
      if (/[eE]/.test(value[position] ?? "")) {
        position += 1;
        if (/[+-]/.test(value[position] ?? "")) position += 1;
        while (/[0-9]/.test(value[position] ?? "")) position += 1;
      }
      const text = value.slice(start, position);
      if (!Number.isFinite(Number(text))) throw badRequest(`ES|QL has an invalid number [${text}]`);
      tokens.push({ kind: "number", value: text, start, end: position });
      continue;
    }
    if (/[A-Za-z_@$#]/.test(character)) {
      const start = position++;
      while (/[A-Za-z0-9_@$#]/.test(value[position] ?? "")) position += 1;
      if (value[position] === "~") position += 1;
      tokens.push({ kind: "word", value: value.slice(start, position), start, end: position });
      continue;
    }
    const two = value.slice(position, position + 2);
    if (["==", "!=", "<=", ">=", "<>", "::", "||"].includes(two)) {
      tokens.push({ kind: "symbol", value: two, start: position, end: position + 2 });
      position += 2;
      continue;
    }
    if ("(),[]{}.+-*/%<>=:;|".includes(character)) {
      tokens.push({ kind: "symbol", value: character, start: position, end: position + 1 });
      position += 1;
      continue;
    }
    throw badRequest(`ES|QL contains an unsupported character [${character}]`);
  }
  return tokens;
}

class ExpressionParser {
  readonly #source: string;
  readonly #tokens: ExprToken[];
  readonly #params: unknown;
  readonly #state: ExpressionParseState;
  #position = 0;

  constructor(value: string, params: unknown, state: ExpressionParseState) {
    this.#source = value;
    this.#tokens = tokenizeExpression(value);
    this.#params = params;
    this.#state = state;
  }

  #current(): ExprToken | undefined {
    return this.#tokens[this.#position];
  }

  #take(): ExprToken {
    const token = this.#current();
    if (!token) throw badRequest("ES|QL expression ended unexpectedly");
    this.#position += 1;
    return token;
  }

  #word(value: string): boolean {
    const token = this.#current();
    return token?.kind === "word" && token.value.toUpperCase() === value;
  }

  #symbol(value: string): boolean {
    return this.#current()?.kind === "symbol" && this.#current()?.value === value;
  }

  #consumeWord(value: string): boolean {
    if (!this.#word(value)) return false;
    this.#position += 1;
    return true;
  }

  #consumeSymbol(value: string): boolean {
    if (!this.#symbol(value)) return false;
    this.#position += 1;
    return true;
  }

  #expectSymbol(value: string): void {
    if (!this.#consumeSymbol(value)) throw badRequest(`ES|QL expected [${value}]`);
  }

  #parameter(name: string, identifier: boolean): unknown {
    const params = this.#params;
    let result: unknown;
    if (Array.isArray(params)) {
      if (name) {
        const position = Number(name);
        if (Number.isSafeInteger(position) && position > 0) result = params[position - 1];
        else {
          const named = params.find((entry) => entry !== null && typeof entry === "object" && !Array.isArray(entry)
            && (entry as Record<string, unknown>).name === name) as Record<string, unknown> | undefined;
          result = named?.value ?? named?.param;
        }
      } else result = params[this.#state.anonymousParameter++];
    } else if (params !== null && typeof params === "object") result = (params as Record<string, unknown>)[name];
    if (result === undefined) throw badRequest(`ES|QL parameter [${name || this.#state.anonymousParameter}] is missing`);
    if (identifier && typeof result !== "string") throw badRequest("ES|QL identifier parameters must be strings");
    if (identifier) return { kind: "field", name: result as string } satisfies Expr;
    if (result === null || typeof result === "string" || typeof result === "number" || typeof result === "boolean" || Array.isArray(result)) {
      return { kind: "literal", value: result } satisfies Expr;
    }
    throw badRequest("ES|QL parameters must be scalar or array values");
  }

  #primary(): Expr {
    if (this.#consumeSymbol("(")) {
      const values = [this.#expression(0)];
      while (this.#consumeSymbol(",")) values.push(this.#expression(0));
      this.#expectSymbol(")");
      return values.length === 1 ? values[0]! : { kind: "tuple", values };
    }
    if (this.#consumeSymbol("[")) {
      const values: Expr[] = [];
      if (!this.#consumeSymbol("]")) {
        do values.push(this.#expression(0)); while (this.#consumeSymbol(","));
        this.#expectSymbol("]");
      }
      return { kind: "list", values };
    }
    if (this.#consumeSymbol("{")) return this.#map();
    const token = this.#take();
    if (token.kind === "number") {
      const value = exactInteger(token.value, Number(token.value));
      if (typeof value === "bigint" && value > maxUnsignedLongValue) throw badRequest("Integer literal exceeds the unsigned long range");
      return { kind: "literal", value };
    }
    if (token.kind === "string") return { kind: "literal", value: token.value };
    if (token.kind === "parameter" || token.kind === "identifier_parameter") {
      return this.#parameter(token.value, token.kind === "identifier_parameter") as Expr;
    }
    if (token.kind === "symbol" && token.value === "*") return { kind: "star" };
    if (token.kind !== "word" && token.kind !== "identifier") {
      throw badRequest(`ES|QL expected a value but found [${token.value}]`);
    }
    const upper = token.value.toUpperCase();
    if (upper === "NULL") return { kind: "literal", value: null };
    if (upper === "TRUE") return { kind: "literal", value: true };
    if (upper === "FALSE") return { kind: "literal", value: false };
    if (upper === "CASE") {
      if (this.#consumeSymbol("(")) return this.#call(token.value);
      return this.#caseExpression();
    }
    if (this.#consumeSymbol("(")) return this.#call(token.value);
    let name = token.value;
    while (this.#consumeSymbol(".")) {
      const segment = this.#take();
      if (segment.kind !== "word" && segment.kind !== "identifier") throw badRequest("ES|QL field path contains an invalid segment");
      name += `.${segment.value}`;
    }
    return { kind: "field", name };
  }

  #map(): Expr {
    const entries: Array<{ key: string; value: Expr }> = [];
    if (this.#consumeSymbol("}")) return { kind: "map", entries };
    do {
      const key = this.#take();
      if (key.kind !== "string" && key.kind !== "word" && key.kind !== "identifier") {
        throw badRequest("ES|QL map keys must be string literals");
      }
      this.#expectSymbol(":");
      entries.push({ key: key.value, value: this.#expression(0) });
    } while (this.#consumeSymbol(","));
    this.#expectSymbol("}");
    return { kind: "map", entries };
  }

  #timeSpanLiteral(): Expr | undefined {
    let position = this.#position;
    let sign = "";
    const signToken = this.#tokens[position];
    if (signToken?.kind === "symbol" && (signToken.value === "+" || signToken.value === "-")) {
      sign = signToken.value;
      position += 1;
    }
    const amount = this.#tokens[position];
    const unit = this.#tokens[position + 1];
    if (amount?.kind !== "number" || unit?.kind !== "word") return undefined;
    const span = parseEsqlTimeSpan(`${sign}${amount.value}${unit.value}`);
    if (!span) throw badRequest(`ES|QL TRANGE contains an invalid time span [${sign}${amount.value} ${unit.value}]`);
    this.#position = position + 2;
    return { kind: "literal", value: span };
  }

  #call(name: string): Expr {
    const args: Expr[] = [];
    const upper = name.toUpperCase();
    if (upper === "CAST") {
      const value = this.#expression(0);
      if (!this.#consumeWord("AS")) throw badRequest("ES|QL CAST requires AS and a target type");
      const target = this.#take();
      if (target.kind !== "word" && target.kind !== "identifier") throw badRequest("ES|QL CAST target type must be an identifier");
      this.#expectSymbol(")");
      return { kind: "cast", value, target: target.value };
    }
    if (upper === "DATE_TRUNC") {
      const interval = this.#expression(6);
      const unit = this.#current();
      if (unit && (unit.kind === "word" || unit.kind === "identifier") && !this.#symbol(",")) {
        this.#take();
        args.push(interval, { kind: "literal", value: unit.value });
        this.#expectSymbol(",");
        args.push(this.#expression(0));
      } else if (this.#consumeSymbol(",")) args.push(interval, this.#expression(0));
      else throw badRequest("ES|QL DATE_TRUNC requires an interval and a date field");
      while (this.#consumeSymbol(",")) args.push(this.#expression(0));
      this.#expectSymbol(")");
      return { kind: "call", name, args };
    }
    if (upper === "TRANGE") {
      if (!this.#consumeSymbol(")")) {
        args.push(this.#timeSpanLiteral() ?? this.#expression(0));
        while (this.#consumeSymbol(",")) args.push(this.#expression(0));
        this.#expectSymbol(")");
      }
      return { kind: "call", name, args };
    }
    if (upper === "TBUCKET") {
      if (!this.#consumeSymbol(")")) {
        args.push(this.#timeSpanLiteral() ?? this.#expression(0));
        while (this.#consumeSymbol(",")) args.push(this.#expression(0));
        this.#expectSymbol(")");
      }
      return { kind: "call", name, args };
    }
    if (upper === "BUCKET") {
      if (!this.#consumeSymbol(")")) {
        args.push(this.#expression(0));
        if (this.#consumeSymbol(",")) {
          args.push(this.#timeSpanLiteral() ?? this.#expression(0));
          while (this.#consumeSymbol(",")) args.push(this.#expression(0));
        }
        this.#expectSymbol(")");
      }
      return { kind: "call", name, args };
    }
    if (esqlTimeSeriesFunctionCalls.has(upper)) {
      if (!this.#consumeSymbol(")")) {
        args.push(this.#expression(0));
        while (this.#consumeSymbol(",")) {
          args.push(["COUNT_DISTINCT_OVER_TIME", "PERCENTILE_OVER_TIME"].includes(upper)
            ? this.#expression(0)
            : this.#timeSpanLiteral() ?? this.#expression(0));
        }
        this.#expectSymbol(")");
      }
      return { kind: "call", name, args };
    }
    if (!this.#consumeSymbol(")")) {
      if (this.#consumeSymbol("*")) args.push({ kind: "star" });
      else do args.push(this.#expression(0)); while (this.#consumeSymbol(","));
      this.#expectSymbol(")");
    }
    return { kind: "call", name, args };
  }

  #caseExpression(): Expr {
    const subject = this.#word("WHEN") ? undefined : this.#expression(0);
    const branches: Array<{ when: Expr; then: Expr }> = [];
    while (this.#consumeWord("WHEN")) {
      const when = this.#expression(0);
      if (!this.#consumeWord("THEN")) throw badRequest("ES|QL CASE requires THEN after each WHEN");
      const then = this.#expression(0);
      branches.push({ when: subject ? { kind: "binary", operator: "==", left: subject, right: when } : when, then });
    }
    const otherwise = this.#consumeWord("ELSE") ? this.#expression(0) : undefined;
    if (!this.#consumeWord("END")) throw badRequest("ES|QL CASE requires END");
    return { kind: "case", branches, ...(otherwise ? { otherwise } : {}) };
  }

  #precedence(operator: string): number {
    const normalized = operator.toUpperCase();
    if (normalized === "OR" || normalized === "||") return 1;
    if (normalized === "AND") return 2;
    if (["==", "!=", "<>", "<", "<=", ">", ">=", ":", "IN", "IN~", "LIKE", "LIKE~", "RLIKE", "REGEX", "REGEX~", "IS", "BETWEEN"].includes(normalized)) return 3;
    if (normalized === "+" || normalized === "-") return 4;
    if (["*", "/", "%"].includes(normalized)) return 5;
    return -1;
  }

  #operator(): string | undefined {
    const token = this.#current();
    if (!token) return undefined;
    if (token.kind === "symbol" && ["==", "!=", "<>", "<", "<=", ">", ">=", ":", "||", "+", "-", "*", "/", "%", "::"].includes(token.value)) return token.value;
    if (token.kind === "word" && ["AND", "OR", "IN", "IN~", "LIKE", "LIKE~", "RLIKE", "REGEX", "REGEX~", "IS", "BETWEEN"].includes(token.value.toUpperCase())) return token.value.toUpperCase();
    if (token.kind === "word" && token.value.toUpperCase() === "NOT") {
      const next = this.#tokens[this.#position + 1];
      if (next?.kind === "word" && ["IN", "IN~", "LIKE", "LIKE~", "REGEX", "REGEX~", "BETWEEN"].includes(next.value.toUpperCase())) return "NOT " + next.value.toUpperCase();
    }
    return undefined;
  }

  #expression(minimum: number): Expr {
    let left: Expr;
    if (this.#consumeWord("NOT")) left = { kind: "unary", operator: "NOT", value: this.#expression(3) };
    else if (this.#consumeSymbol("-")) {
      const value = this.#expression(6);
      if (value.kind === "literal" && typeof value.value === "bigint") {
        if (-value.value < minLongValue) throw badRequest("Integer literal is below the signed long range");
        left = { kind: "literal", value: -value.value };
      } else left = { kind: "unary", operator: "-", value };
    } else if (this.#consumeSymbol("+")) {
      const value = this.#expression(6);
      left = value.kind === "literal" && typeof value.value === "bigint" ? value : { kind: "unary", operator: "+", value };
    }
    else left = this.#primary();

    while (true) {
      const operator = this.#operator();
      if (operator === "::") {
        this.#take();
        const target = this.#take();
        if (target.kind !== "word" && target.kind !== "identifier") throw badRequest("ES|QL cast type must be an identifier");
        left = { kind: "cast", value: left, target: target.value };
        continue;
      }
      if (!operator) break;
      const not = operator.startsWith("NOT ");
      const normalized = not ? operator.slice(4) : operator;
      const precedence = this.#precedence(normalized);
      if (precedence < minimum) break;
      this.#take();
      if (not) this.#take();
      if (normalized === "IS") {
        const isNot = this.#consumeWord("NOT");
        if (!this.#consumeWord("NULL")) throw badRequest("ES|QL IS only supports NULL checks");
        left = { kind: "is_null", value: left, not: isNot };
      } else if (normalized === "BETWEEN") {
        const lower = this.#expression(precedence + 1);
        if (!this.#consumeWord("AND")) throw badRequest("ES|QL BETWEEN requires AND");
        const upper = this.#expression(precedence + 1);
        left = { kind: "between", value: left, lower, upper, not };
      } else {
        let right: Expr;
        if (normalized === "IN" && this.#consumeSymbol("(")) {
          const first = this.#current();
          if (first?.kind === "word" && ["FROM", "ROW", "TS"].includes(first.value.toUpperCase())) {
            let depth = 0;
            let closing = -1;
            for (let index = this.#position; index < this.#tokens.length; index += 1) {
              const token = this.#tokens[index]!;
              if (token.kind !== "symbol") continue;
              if (token.value === "(") depth += 1;
              else if (token.value === ")") {
                if (depth === 0) { closing = index; break; }
                depth -= 1;
              }
            }
            if (closing < 0) throw badRequest("ES|QL IN subquery is missing its closing parenthesis");
            const query = this.#source.slice(first.start, this.#tokens[closing]!.start).trim();
            if (!query) throw badRequest("ES|QL IN subquery requires a query");
            this.#position = closing + 1;
            right = { kind: "subquery", query };
          } else right = this.#parseList();
        } else right = this.#expression(precedence + 1);
        left = { kind: "binary", operator: not ? `NOT ${normalized}` : normalized, left, right };
      }
    }
    return left;
  }

  #parseList(): Expr {
    const values: Expr[] = [];
    if (!this.#consumeSymbol(")")) {
      do values.push(this.#expression(0)); while (this.#consumeSymbol(","));
      this.#expectSymbol(")");
    }
    return { kind: "list", values };
  }

  parse(): Expr {
    const expression = this.#expression(0);
    if (this.#consumeSymbol(";")) {
      if (this.#current()) throw badRequest(`ES|QL has unexpected token [${this.#current()!.value}]`);
    } else if (this.#current()) {
      throw badRequest(`ES|QL has unexpected token [${this.#current()!.value}]`);
    }
    return expression;
  }
}

function fieldValue(row: Record<string, unknown>, name: string): unknown {
  if (Object.hasOwn(row, name)) return row[name];
  let value: unknown = row;
  for (const segment of name.split(".")) {
    if (value === null || typeof value !== "object") return undefined;
    value = (value as Record<string, unknown>)[segment];
  }
  return value;
}

function comparable(value: unknown): string | number | boolean | bigint | null {
  if (value instanceof Date) return value.getTime();
  if (typeof value === "number" || typeof value === "boolean" || typeof value === "string" || typeof value === "bigint" || value === null) return value;
  return value === undefined ? null : stringifyJsonWithBigInts(value);
}

function compare(leftValue: unknown, rightValue: unknown): number {
  const left = comparable(leftValue);
  const right = comparable(rightValue);
  if (left === right) return 0;
  if (left === null) return -1;
  if (right === null) return 1;
  // Relational comparison keeps the integer operand exact when the other value is a Number.
  if ((typeof left === "number" || typeof left === "bigint") && (typeof right === "number" || typeof right === "bigint")) {
    return left < right ? -1 : left > right ? 1 : 0;
  }
  return compareText(String(left), String(right));
}

function compareEsqlSortValues(leftValue: unknown, rightValue: unknown, type: string): number {
  if (leftValue === null || leftValue === undefined) return rightValue === null || rightValue === undefined ? 0 : 1;
  if (rightValue === null || rightValue === undefined) return -1;
  if (type === "date_nanos") {
    const dateNanos = (value: unknown): bigint | undefined => {
      if (typeof value === "bigint") return value;
      if (typeof value === "number") return Number.isSafeInteger(value) ? BigInt(value) : undefined;
      if (value instanceof Date) return Number.isNaN(value.getTime()) ? undefined : BigInt(value.getTime()) * 1_000_000n;
      const text = String(value);
      if (/^[+-]?\d+$/.test(text)) {
        try {
          return BigInt(text);
        } catch {
          return undefined;
        }
      }
      return epochNanoseconds(text, "UTC") ?? undefined;
    };
    const leftNanos = dateNanos(leftValue);
    const rightNanos = dateNanos(rightValue);
    if (leftNanos !== undefined && rightNanos !== undefined) return leftNanos < rightNanos ? -1 : leftNanos > rightNanos ? 1 : 0;
  }
  if (type === "date" || type === "date_nanos") {
    const dateValue = (value: unknown): number | bigint | undefined => {
      if (value instanceof Date) return value.getTime();
      if (typeof value === "number") return value;
      const text = String(value);
      if (/^[+-]?\d+$/.test(text)) {
        try {
          return BigInt(text);
        } catch {
          return undefined;
        }
      }
      const parsed = Date.parse(text);
      return Number.isFinite(parsed) ? parsed : undefined;
    };
    const leftDate = dateValue(leftValue);
    const rightDate = dateValue(rightValue);
    if (typeof leftDate === "bigint" && typeof rightDate === "bigint") return leftDate < rightDate ? -1 : leftDate > rightDate ? 1 : 0;
    if (typeof leftDate === "number" && typeof rightDate === "number") return leftDate < rightDate ? -1 : leftDate > rightDate ? 1 : 0;
  }
  return compare(leftValue, rightValue);
}

function truth(value: unknown): boolean {
  return value === true;
}

function compatibleInSubqueryTypes(left: string, right: string): boolean {
  if (left === "null" || right === "null" || left === right) return true;
  const numeric = new Set(["byte", "short", "integer", "long", "unsigned_long", "half_float", "float", "double", "scaled_float"]);
  if (numeric.has(left) && numeric.has(right)) return true;
  if (["keyword", "text", "version"].includes(left) && ["keyword", "text", "version"].includes(right)) return true;
  if (["date", "date_nanos", "datetime"].includes(left) && ["date", "date_nanos", "datetime"].includes(right)) return true;
  return false;
}

interface ResolvedInSubqueryCandidates {
  values: unknown[];
  columnTypes: string[];
  tuple: boolean;
}

function subqueryCandidates(
  expression: Extract<Expr, { kind: "binary" }>,
  options: ExpressionEvaluationOptions,
): ResolvedInSubqueryCandidates | undefined {
  if (expression.right.kind !== "subquery") return undefined;
  const result = options.subqueryResults?.get(expression.right.query);
  if (!result) throw badRequest("ES|QL subquery results were not prepared before evaluation");
  const leftExpressions = expression.left.kind === "tuple" ? expression.left.values : [expression.left];
  if (result.columns.length !== leftExpressions.length) {
    throw badRequest(`ES|QL IN subquery returned [${result.columns.length}] columns but the left side has [${leftExpressions.length}]`);
  }
  for (let index = 0; index < leftExpressions.length; index += 1) {
    const leftType = inferredExpressionType(leftExpressions[index]!, options.columns ?? []);
    const rightType = result.columns[index]!.type;
    if (!compatibleInSubqueryTypes(leftType, rightType)) {
      throw badRequest(`ES|QL IN subquery has incompatible types [${leftType}] and [${rightType}] at position [${index + 1}]`);
    }
  }
  if (!result.normalized) {
    for (const row of result.values) {
      for (let index = 0; index < row.length; index += 1) {
        row[index] = normalizeInSubqueryValue(row[index], result.columns[index]!.type);
      }
    }
    result.normalized = true;
  }
  const tuple = expression.left.kind === "tuple";
  return {
    values: tuple ? result.values : result.scalarValues ??= result.values.map((row) => row[0]),
    columnTypes: result.columns.map((column) => column.type),
    tuple,
  };
}

function normalizeInSubqueryValue(value: unknown, type: string): unknown {
  if (value === null || value === undefined) return value;
  const normalized = normalizedFieldType(type);
  if (["date", "date_nanos", "datetime"].includes(normalized)) return epochNanoseconds(value, "UTC") ?? value;
  if (["integer", "long", "unsigned_long", "double"].includes(normalized) && typeof value !== "bigint") {
    const number = Number(value);
    return Number.isFinite(number) ? number : value;
  }
  return value;
}

function matchesInSubqueryCandidate(
  left: unknown,
  candidate: unknown,
  resolved: ResolvedInSubqueryCandidates,
): boolean {
  const leftValues = resolved.tuple && Array.isArray(left) ? left : [left];
  const candidateValues = resolved.tuple && Array.isArray(candidate) ? candidate : [candidate];
  if (leftValues.length !== candidateValues.length) return false;
  return leftValues.every((value, index) => value !== null && value !== undefined
    && candidateValues[index] !== null && candidateValues[index] !== undefined
    && compare(
      normalizeInSubqueryValue(value, resolved.columnTypes[index]!),
      candidateValues[index],
    ) === 0);
}

function castValue(value: unknown, target: string): unknown {
  if (value === null || value === undefined) return null;
  switch (target.toLowerCase()) {
    case "keyword":
    case "text":
    case "string":
      return String(value);
    case "long":
      return esqlLongValue(value);
    case "unsigned_long":
      return toEsqlUnsignedLong(value);
    case "integer":
    case "int":
    case "short":
    case "byte": {
      const number = Number(value);
      return Number.isFinite(number) ? Math.trunc(number) : null;
    }
    case "double":
    case "float":
    case "scaled_float": {
      const number = Number(value);
      return Number.isFinite(number) ? number : null;
    }
    case "boolean":
      if (value === "true" || value === 1) return true;
      if (value === "false" || value === 0) return false;
      return typeof value === "boolean" ? value : null;
    case "date":
    case "datetime": {
      const date = value instanceof Date ? value : new Date(String(value));
      return Number.isNaN(date.getTime()) ? null : date.toISOString();
    }
    case "date_nanos": {
      return toDateNanosValue(value, "UTC");
    }
    case "ip":
      return typeof value === "string" ? canonicalIp(value) ?? null : null;
    case "version":
      return toVersionValue(value);
    case "dense_vector": {
      const vector = numericVector(value);
      if (!vector) throw badRequest("ES|QL cannot cast values to [dense_vector]");
      return vector;
    }
    case "aggregate_metric_double":
      return toEsqlAggregateMetricDouble(value);
    case "date_period":
      return parseEsqlTimeSpan(value, "date_period");
    case "time_duration":
      return parseEsqlTimeSpan(value, "time_duration");
    case "tdigest":
      return toEsqlTDigest(value);
    case "exponential_histogram":
      return toEsqlExponentialHistogram(value);
    case "geohash":
    case "geotile":
    case "geohex":
      return convertEsqlSpatialGridValue(value, target as EsqlSpatialGridType);
    case "counter":
    case "gauge":
      return value;
    default:
      throw badRequest(`ES|QL cannot cast values to [${target}]`);
  }
}

function esqlLongValue(value: unknown): unknown {
  if (value === null || value === undefined) return null;
  if (Array.isArray(value)) return value.map(esqlLongValue);
  if (typeof value === "string") {
    const integer = integerFromDecimal(value);
    return integer === null ? null : signedLongInRange(integer);
  }
  if (typeof value === "bigint") return signedLongInRange(value);
  const number = Number(value);
  if (!Number.isFinite(number)) return null;
  const integer = Math.trunc(number);
  return Number.isSafeInteger(integer) ? integer : signedLongInRange(BigInt(integer));
}

const minLongValue = -(1n << 63n);
const maxLongValue = (1n << 63n) - 1n;

function signedLongInRange(value: bigint): number | bigint | null {
  if (value < minLongValue || value > maxLongValue) return null;
  const number = Number(value);
  return Number.isSafeInteger(number) ? number : value;
}

const maxUnsignedLongValue = (1n << 64n) - 1n;

function unsignedLongInRange(value: bigint): bigint | null {
  return value >= 0n && value <= maxUnsignedLongValue ? value : null;
}

function integerFromDecimal(value: string): bigint | null {
  const match = /^([+-]?)(?:(\d+)(?:\.(\d*))?|\.(\d+))(?:[eE]([+-]?\d+))?$/.exec(value.trim());
  if (!match) return null;
  const integerPart = match[2] ?? "0";
  const fractionalPart = match[3] ?? match[4] ?? "";
  const exponent = Number(match[5] ?? "0");
  const digits = `${integerPart}${fractionalPart}`.replace(/^0+/, "");
  if (!digits) return 0n;
  if (!Number.isSafeInteger(exponent)) return exponent > 0 ? null : 0n;
  const scale = fractionalPart.length - exponent;
  let integerDigits: string;
  if (scale <= 0) {
    const zeroCount = -scale;
    if (digits.length + zeroCount > 20) return null;
    integerDigits = digits + "0".repeat(zeroCount);
  } else {
    const integerLength = digits.length - scale;
    integerDigits = integerLength <= 0 ? "0" : digits.slice(0, integerLength);
  }
  if (integerDigits.length > 20) return null;
  const magnitude = BigInt(integerDigits || "0");
  return match[1] === "-" ? -magnitude : magnitude;
}

function unsignedLongFromDecimal(value: string): bigint | null {
  const integer = integerFromDecimal(value);
  return integer === null ? null : unsignedLongInRange(integer);
}

function toEsqlUnsignedLong(value: unknown): unknown {
  if (value === null || value === undefined) return null;
  if (Array.isArray(value)) return value.map(toEsqlUnsignedLong);
  if (typeof value === "boolean") return value ? 1n : 0n;
  if (typeof value === "bigint") return unsignedLongInRange(value);
  if (value instanceof Date) return unsignedLongFromDecimal(String(value.getTime()));
  if (typeof value === "number") {
    return Number.isFinite(value) ? unsignedLongFromDecimal(String(Math.trunc(value))) : null;
  }
  if (typeof value !== "string") return null;
  const parsed = unsignedLongFromDecimal(value);
  if (parsed !== null) return parsed;
  const timestamp = Date.parse(value);
  return Number.isFinite(timestamp) ? unsignedLongFromDecimal(String(Math.trunc(timestamp))) : null;
}

function toEsqlAggregateMetricDouble(value: unknown): unknown {
  if (value === null || value === undefined) return null;
  if (!Array.isArray(value) && typeof value === "object") return value;
  const numbers = (Array.isArray(value) ? value.flat(Infinity) : [value]).flatMap((entry) => {
    const number = typeof entry === "bigint" ? Number(entry) : typeof entry === "number" ? entry : Number.NaN;
    return Number.isFinite(number) ? [number] : [];
  });
  if (numbers.length === 0) return null;
  return {
    min: Math.min(...numbers),
    max: Math.max(...numbers),
    sum: numbers.reduce((total, number) => total + number, 0),
    value_count: numbers.length,
  };
}

function toVersionValue(value: unknown): unknown {
  if (value === null || value === undefined) return null;
  if (Array.isArray(value)) return value.map(toVersionValue);
  if (typeof value !== "string") throw badRequest("ES|QL TO_VERSION requires a keyword, text, or version argument");
  return value;
}

function regexForLike(pattern: string, wildcard = false): RegExp {
  const source = [...pattern].map((character) => {
    if (!wildcard && character === "%") return ".*";
    if (!wildcard && character === "_") return ".";
    if (wildcard && character === "*") return ".*";
    if (wildcard && character === "?") return ".";
    return ".+^${}()|[]\\".includes(character) ? `\\${character}` : character;
  }).join("");
  return compileSafeRegex(`^${source}$`, "su", "LIKE pattern");
}

function stringIndexStart(length: number, start: number): number {
  const position = Math.trunc(start);
  if (position > 0) return Math.min(Math.max(position - 1, 0), length);
  if (position < 0) return Math.min(Math.max(length + position, 0), length);
  return 0;
}

function jsonPathTokens(path: string): Array<string | number> | undefined {
  const source = path.trim();
  if (source.length === 0) return undefined;
  let position = source.startsWith("$") ? 1 : 0;
  const tokens: Array<string | number> = [];
  while (position < source.length) {
    if (source[position] === ".") {
      position += 1;
      const start = position;
      while (position < source.length && source[position] !== "." && source[position] !== "[") position += 1;
      const key = source.slice(start, position);
      if (!/^[A-Za-z0-9_$-]+$/.test(key)) return undefined;
      tokens.push(key);
      continue;
    }
    if (source[position] === "[") {
      position += 1;
      while (/\s/.test(source[position] ?? "")) position += 1;
      const quote = source[position];
      if (quote === "'" || quote === '"') {
        position += 1;
        let key = "";
        let closed = false;
        while (position < source.length) {
          const character = source[position++]!;
          if (character === quote) {
            closed = true;
            break;
          }
          if (character !== "\\") {
            key += character;
            continue;
          }
          if (position >= source.length) return undefined;
          const escaped = source[position++]!;
          if (escaped === "u") {
            const hex = source.slice(position, position + 4);
            if (!/^[0-9A-Fa-f]{4}$/.test(hex)) return undefined;
            key += String.fromCharCode(parseInt(hex, 16));
            position += 4;
          } else key += ({ n: "\n", r: "\r", t: "\t", b: "\b", f: "\f" } as Record<string, string>)[escaped] ?? escaped;
        }
        if (!closed) return undefined;
        while (/\s/.test(source[position] ?? "")) position += 1;
        if (source[position] !== "]") return undefined;
        position += 1;
        tokens.push(key);
        continue;
      }
      const start = position;
      while (/[0-9]/.test(source[position] ?? "")) position += 1;
      if (position === start) return undefined;
      const index = Number(source.slice(start, position));
      while (/\s/.test(source[position] ?? "")) position += 1;
      if (source[position] !== "]") return undefined;
      position += 1;
      tokens.push(index);
      continue;
    }
    if (position === 0) {
      const start = position;
      while (position < source.length && source[position] !== "." && source[position] !== "[") position += 1;
      const key = source.slice(start, position);
      if (!/^[A-Za-z0-9_$-]+$/.test(key)) return undefined;
      tokens.push(key);
      continue;
    }
    return undefined;
  }
  return tokens;
}

function jsonExtractValue(root: unknown, tokens: Array<string | number>): unknown {
  let value = root;
  for (const token of tokens) {
    if (typeof token === "number") {
      if (!Array.isArray(value) || token >= value.length) return undefined;
      value = value[token];
    } else {
      if (value === null || typeof value !== "object" || Array.isArray(value) || !Object.hasOwn(value, token)) return undefined;
      value = (value as Record<string, unknown>)[token];
    }
  }
  return value;
}

function flattenedScalarValues(value: unknown): string[] {
  if (Array.isArray(value)) return value.flatMap(flattenedScalarValues);
  if (value === null || value === undefined || typeof value === "object") return [];
  return [String(value)];
}

function extractFlattenedField(root: unknown, path: string): unknown {
  if (root === null || typeof root !== "object" || Array.isArray(root) || path.includes("[") || path.includes("]")) return null;
  const matches: string[] = [];
  const visit = (value: unknown, prefix: string): void => {
    if (Array.isArray(value)) {
      for (const item of value) visit(item, prefix);
      return;
    }
    if (value === null || typeof value !== "object") {
      if (prefix === path) matches.push(...flattenedScalarValues(value));
      return;
    }
    for (const [key, child] of Object.entries(value as Record<string, unknown>)) {
      const childPath = prefix ? `${prefix}.${key}` : key;
      if (childPath === path) matches.push(...flattenedScalarValues(child));
      if (child !== null && typeof child === "object") visit(child, childPath);
    }
  };
  visit(root, "");
  const unique = [...new Set(matches)].sort((left, right) => Buffer.compare(Buffer.from(left), Buffer.from(right)));
  return unique.length === 0 ? null : unique.length === 1 ? unique[0] : unique;
}

function finiteMathResult(value: number): number | null {
  return Number.isFinite(value) ? value : null;
}

function roundNumber(value: unknown, decimalPlaces: unknown): number | null {
  if (value == null || decimalPlaces == null) return null;
  const number = Number(value);
  if (Number.isNaN(number)) return 0;
  if (!Number.isFinite(number)) return number;
  if (!Number.isInteger(decimalPlaces)) throw badRequest("ES|QL ROUND decimal places must be a whole number");

  const scale = 10 ** Number(decimalPlaces);
  if (scale === 0 || number === 0) return 0;
  if (!Number.isFinite(scale)) return number;
  const scaled = number * scale;
  if (!Number.isFinite(scaled)) return number;
  const sign = scaled >= 0 ? 1 : -1;
  return Math.round(Math.abs(scaled)) / scale * sign;
}

function scalb(value: number, scaleFactor: number): number | null {
  if (!Number.isInteger(scaleFactor)) throw badRequest("ES|QL SCALB scale factor must be a whole number");
  if (!Number.isSafeInteger(scaleFactor) || scaleFactor < -2_147_483_648 || scaleFactor > 2_147_483_647) return null;
  let result = value;
  let remaining = scaleFactor;
  while (remaining > 1023) {
    result *= 2 ** 1023;
    remaining -= 1023;
    if (!Number.isFinite(result)) return null;
  }
  while (remaining < -1022) {
    result *= 2 ** -1022;
    remaining += 1022;
    if (result === 0) return result;
  }
  return finiteMathResult(result * 2 ** remaining);
}

function roundTo(value: unknown, points: unknown[]): unknown {
  if (value == null) return null;
  if (points.length === 0) throw badRequest("ES|QL ROUND_TO requires at least one rounding point");
  if (points.some((point) => point == null)) throw badRequest("ES|QL ROUND_TO rounding points must be non-null constants");

  const toComparable = (item: unknown): number | null => {
    if (typeof item === "number") return item;
    if (item instanceof Date) return item.getTime();
    if (typeof item === "string") {
      const timestamp = Date.parse(item);
      return Number.isFinite(timestamp) ? timestamp : null;
    }
    return null;
  };
  const target = toComparable(value);
  if (target === null) throw badRequest("ES|QL ROUND_TO input must be numeric or a date");
  const normalized = points.map((point) => ({ value: point, comparable: toComparable(point) }));
  if (normalized.some((point) => point.comparable === null)) {
    throw badRequest("ES|QL ROUND_TO rounding points must be numeric or dates");
  }
  normalized.sort((left, right) => left.comparable! - right.comparable!);
  let rounded = normalized[0]!.value;
  for (const point of normalized) {
    if (point.comparable! > target) break;
    rounded = point.value;
  }
  return rounded;
}

function compareConditionalValues(left: unknown, right: unknown): number {
  if ((typeof left === "number" || typeof left === "bigint") && (typeof right === "number" || typeof right === "bigint")) {
    return compare(left, right);
  }
  if (typeof left === "boolean" && typeof right === "boolean") return Number(left) - Number(right);
  if (typeof left === "string" && typeof right === "string") return Buffer.compare(Buffer.from(left, "utf8"), Buffer.from(right, "utf8"));
  throw badRequest("ES|QL conditional function arguments must have matching scalar types");
}

function conditionalExtreme(name: string, values: unknown[], greatest: boolean): unknown {
  if (values.some((value) => value === null || value === undefined)) return null;
  if (values.some(Array.isArray)) throw badRequest(`ES|QL ${name} requires single-valued arguments`);
  return values.slice(1).reduce((current, value) => {
    const comparison = compareConditionalValues(current, value);
    return greatest ? (comparison >= 0 ? current : value) : (comparison <= 0 ? current : value);
  }, values[0]);
}

function esqlDecayNumber(value: unknown, name: string): number {
  const number = typeof value === "bigint" ? Number(value) : typeof value === "number" ? value : Number.NaN;
  if (!Number.isFinite(number)) throw badRequest(`ES|QL DECAY ${name} must be a finite number`);
  return number;
}

function esqlDecayDurationNanoseconds(value: unknown, name: string): bigint {
  const span = parseEsqlTimeSpan(value, "time_duration");
  if (!span) throw badRequest(`ES|QL DECAY ${name} must be a time_duration`);
  const multiplier: Partial<Record<EsqlTimeSpan["unit"], bigint>> = {
    hour: 3_600_000_000_000n,
    minute: 60_000_000_000n,
    second: 1_000_000_000n,
    millisecond: 1_000_000n,
  };
  const unit = multiplier[span.unit];
  if (unit === undefined) throw badRequest(`ES|QL DECAY ${name} contains an invalid time_duration`);
  return BigInt(span.count) * unit;
}

function evaluateEsqlDecay(
  value: unknown,
  valueType: string,
  origin: unknown,
  scale: unknown,
  decayOptions: Record<string, unknown>,
  timeZone: string,
): number | null {
  if (value === null || value === undefined) return null;
  if (Array.isArray(value) && !((value.length === 2 || value.length === 3) && value.every((entry) => typeof entry === "number"))) {
    throw badRequest("ES|QL DECAY requires a single-valued input");
  }

  const decay = decayOptions.decay == null ? 0.5 : esqlDecayNumber(decayOptions.decay, "decay");
  if (decay <= 0 || decay >= 1) throw badRequest("ES|QL DECAY [decay] must be greater than 0 and less than 1");
  const decayType = decayOptions.type == null ? "linear" : String(decayOptions.type).toLowerCase();
  if (!(decayType === "linear" || decayType === "exp" || decayType === "gauss")) {
    throw badRequest(`ES|QL DECAY [type] must be one of [linear, exp, gauss], found [${decayType}]`);
  }

  let distance: number;
  let scaleValue: number;
  let offsetValue: number;
  if (["date", "datetime", "date_nanos"].includes(valueType)) {
    const valueNanos = typeof value === "bigint" ? value : epochNanoseconds(value, timeZone);
    const originNanos = typeof origin === "bigint" ? origin : epochNanoseconds(origin, timeZone);
    if (valueNanos === null || originNanos === null) return null;
    const durationNanos = esqlDecayDurationNanoseconds(scale, "scale");
    const offsetNanos = decayOptions.offset == null ? 0n : esqlDecayDurationNanoseconds(decayOptions.offset, "offset");
    if (durationNanos <= 0n) throw badRequest("ES|QL DECAY scale must be greater than zero");
    if (offsetNanos < 0n) throw badRequest("ES|QL DECAY offset must be non-negative");
    const difference = valueNanos >= originNanos ? valueNanos - originNanos : originNanos - valueNanos;
    distance = Number(difference > offsetNanos ? difference - offsetNanos : 0n);
    scaleValue = Number(durationNanos);
    offsetValue = 0;
  } else if (valueType === "geo_point") {
    const valuePoints = parseGeoPoints(value);
    const originPoints = parseGeoPoints(origin);
    if (valuePoints.length === 0) return null;
    if (valuePoints.length !== 1 || originPoints.length !== 1) throw badRequest("ES|QL DECAY requires a single geo_point value and origin");
    try {
      distance = geoDistanceMeters(originPoints[0]!, valuePoints[0]!);
      scaleValue = parseDistanceMeters(scale);
      offsetValue = decayOptions.offset == null ? 0 : parseDistanceMeters(decayOptions.offset);
    } catch (error) {
      throw badRequest(error instanceof Error ? error.message : "ES|QL DECAY geo_point parameters are invalid");
    }
    distance = Math.max(0, distance - offsetValue);
  } else if (valueType === "cartesian_point") {
    const valuePoints = parseCartesianPoints(value);
    const originPoints = parseCartesianPoints(origin);
    if (valuePoints.length === 0) return null;
    if (valuePoints.length !== 1 || originPoints.length !== 1) throw badRequest("ES|QL DECAY requires a single cartesian_point value and origin");
    distance = Math.hypot(valuePoints[0]!.lon - originPoints[0]!.lon, valuePoints[0]!.lat - originPoints[0]!.lat);
    scaleValue = esqlDecayNumber(scale, "scale");
    offsetValue = decayOptions.offset == null ? 0 : esqlDecayNumber(decayOptions.offset, "offset");
    distance = Math.max(0, distance - offsetValue);
  } else {
    const input = esqlDecayNumber(value, "value");
    const originValue = esqlDecayNumber(origin, "origin");
    scaleValue = esqlDecayNumber(scale, "scale");
    offsetValue = decayOptions.offset == null ? 0 : esqlDecayNumber(decayOptions.offset, "offset");
    distance = Math.max(0, Math.abs(input - originValue) - offsetValue);
  }
  if (!Number.isFinite(scaleValue) || scaleValue <= 0) throw badRequest("ES|QL DECAY scale must be greater than zero");
  if (!Number.isFinite(offsetValue) || offsetValue < 0) throw badRequest("ES|QL DECAY offset must be non-negative");
  if (decayType === "linear") return Math.max(0, 1 - distance * (1 - decay) / scaleValue);
  if (decayType === "exp") return Math.exp(Math.log(decay) * distance / scaleValue);
  return Math.exp(Math.log(decay) * (distance / scaleValue) ** 2);
}

export function dateValue(value: unknown, timeZone = "UTC"): Date | null {
  if (value === null || value === undefined) return null;
  if (value instanceof Date) return new Date(value.getTime());
  if (typeof value === "number") {
    const result = new Date(value);
    return Number.isNaN(result.getTime()) ? null : result;
  }
  const text = String(value);
  const parsed = parseJavaDate(text, null, { time_zone: timeZone });
  if (parsed) return parsed;
  const result = new Date(text);
  return Number.isNaN(result.getTime()) ? null : result;
}

function parseRangeDate(value: unknown): number | null {
  if (value === null || value === undefined || typeof value === "boolean") return null;
  const date = value instanceof Date ? new Date(value.getTime())
    : typeof value === "number" ? new Date(value) : new Date(String(value));
  if (Number.isNaN(date.getTime())) return null;
  if (typeof value === "string") {
    const isoDate = /^(\d{4})-(\d{2})-(\d{2})(?:$|T)/.exec(value);
    if (isoDate) {
      const calendarDate = new Date(0);
      calendarDate.setUTCFullYear(Number(isoDate[1]), Number(isoDate[2]) - 1, Number(isoDate[3]));
      if (calendarDate.getUTCFullYear() !== Number(isoDate[1]) || calendarDate.getUTCMonth() + 1 !== Number(isoDate[2])
        || calendarDate.getUTCDate() !== Number(isoDate[3])) return null;
    }
  }
  return date.getTime();
}

export function epochNanoseconds(value: unknown, timeZone: string): bigint | null {
  if (value === null || value === undefined || typeof value === "boolean") return null;
  if (typeof value === "number") {
    if (!Number.isSafeInteger(value)) return null;
    return BigInt(value) * 1_000_000n;
  }
  if (value instanceof Date) return Number.isNaN(value.getTime()) ? null : BigInt(value.getTime()) * 1_000_000n;
  if (typeof value !== "string") return null;
  const match = /^(\d{4})-(\d{2})-(\d{2})(?:[T ](\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,9}))?)?)?(Z|[+-]\d{2}:?\d{2})?$/i.exec(value);
  if (match) {
    const year = Number(match[1]);
    const month = Number(match[2]);
    const day = Number(match[3]);
    const hour = Number(match[4] ?? 0);
    const minute = Number(match[5] ?? 0);
    const second = Number(match[6] ?? 0);
    const fraction = match[7] ?? "";
    if (month < 1 || month > 12 || day < 1 || day > 31 || hour > 23 || minute > 59 || second > 59) return null;
    const local = new Date(0);
    local.setUTCFullYear(year, month - 1, day);
    local.setUTCHours(hour, minute, second, Number(fraction.padEnd(3, "0").slice(0, 3) || 0));
    if (local.getUTCFullYear() !== year || local.getUTCMonth() !== month - 1 || local.getUTCDate() !== day) return null;
    const zone = match[8];
    let offset = 0;
    if (zone && zone.toUpperCase() !== "Z") {
      const offsetMatch = /^([+-])(\d{2}):?(\d{2})$/.exec(zone)!;
      const minutes = Number(offsetMatch[2]) * 60 + Number(offsetMatch[3]);
      if (Number(offsetMatch[2]) > 18 || Number(offsetMatch[3]) > 59
        || Number(offsetMatch[2]) === 18 && Number(offsetMatch[3]) !== 0) return null;
      offset = (offsetMatch[1] === "+" ? 1 : -1) * minutes * 60_000;
    }
    const milliseconds = zone
      ? local.getTime() - offset
      : zonedLocalDateTimeToEpoch(local, timeZone);
    const submillisecondNanoseconds = BigInt(fraction.padEnd(9, "0").slice(3) || "0");
    return BigInt(milliseconds) * 1_000_000n + submillisecondNanoseconds;
  }
  const milliseconds = Date.parse(value);
  return Number.isNaN(milliseconds) ? null : BigInt(milliseconds) * 1_000_000n;
}

function floorDivide(value: bigint, divisor: bigint): bigint {
  const quotient = value / divisor;
  return value < 0n && value % divisor !== 0n ? quotient - 1n : quotient;
}

function timestampToEpochNanoseconds(value: unknown, timeZone: string, timestampType: string | undefined): bigint | null {
  const parsed = epochNanoseconds(value, timeZone);
  if (parsed === null || timestampType === "date_nanos") return parsed;
  return floorDivide(parsed, 1_000_000n) * 1_000_000n;
}

function nextDouble(value: number): number {
  if (Number.isNaN(value) || value === Number.POSITIVE_INFINITY) return value;
  if (value === 0) return Number.MIN_VALUE;
  const bytes = new ArrayBuffer(8);
  const view = new DataView(bytes);
  view.setFloat64(0, value, false);
  const bits = view.getBigUint64(0, false);
  view.setBigUint64(0, value > 0 ? bits + 1n : bits - 1n, false);
  return view.getFloat64(0, false);
}

function rangeBound(value: unknown, type: EsqlRangeValue["type"]): number | null {
  if (type === "date_range") return parseRangeDate(value);
  if (typeof value === "number") return Number.isNaN(value) ? null : value;
  if (typeof value === "string" && value.trim() !== "") {
    const number = Number(value);
    return Number.isNaN(number) ? null : number;
  }
  return null;
}

function rangeValue(value: unknown, type: EsqlRangeValue["type"]): EsqlRangeValue | null {
  if (value === null || value === undefined) return null;
  if (typeof value === "object" && !Array.isArray(value)) {
    const candidate = value as Record<string, unknown>;
    if (candidate.__esqlRange === true && candidate.type === type
      && typeof candidate.from === "number" && typeof candidate.to === "number"
      && candidate.from < candidate.to) return candidate as unknown as EsqlRangeValue;
    const lowerKey = Object.hasOwn(candidate, "from") ? "from"
      : Object.hasOwn(candidate, "gte") ? "gte" : Object.hasOwn(candidate, "gt") ? "gt" : undefined;
    const upperKey = Object.hasOwn(candidate, "to") ? "to"
      : Object.hasOwn(candidate, "lt") ? "lt" : Object.hasOwn(candidate, "lte") ? "lte" : undefined;
    let from = lowerKey === undefined ? Number.NEGATIVE_INFINITY : rangeBound(candidate[lowerKey], type);
    let to = upperKey === undefined ? Number.POSITIVE_INFINITY : rangeBound(candidate[upperKey], type);
    if (from === null || to === null) return null;
    const lowerExclusive = lowerKey === "gt" || candidate.include_lower === false;
    const upperInclusive = upperKey === "lte" || candidate.include_upper === true;
    if (type === "date_range") {
      if (lowerExclusive) from += 1;
      if (upperInclusive) to += 1;
    } else {
      if (lowerExclusive) from = nextDouble(from);
      if (upperInclusive) to = nextDouble(to);
    }
    return from < to ? { __esqlRange: true, type, from, to } : null;
  }
  if (typeof value !== "string") return null;
  const bounds = value.split("..");
  if (bounds.length !== 2 || bounds.some((bound) => bound.length === 0)) return null;
  const from = rangeBound(bounds[0], type);
  const to = rangeBound(bounds[1], type);
  return from !== null && to !== null && from < to ? { __esqlRange: true, type, from, to } : null;
}

function rangePoint(value: unknown, type: EsqlRangeValue["type"]): number | null {
  if (type === "date_range") return parseRangeDate(value);
  return typeof value === "number" && !Number.isNaN(value) ? value : null;
}

function javaDoubleString(value: number): string {
  if (value === Number.POSITIVE_INFINITY) return "Infinity";
  if (value === Number.NEGATIVE_INFINITY) return "-Infinity";
  if (Object.is(value, -0)) return "-0.0";
  const absolute = Math.abs(value);
  let rendered = String(value);
  if (absolute !== 0 && (absolute < 1e-3 || absolute >= 1e7)) {
    if (!/[eE]/.test(rendered)) {
      const [integer, fraction = ""] = rendered.split(".");
      const digits = `${integer}${fraction}`.replace(/^-/, "");
      const first = digits.search(/[1-9]/);
      const exponent = Number(integer) === 0 ? -(fraction.search(/[1-9]/) + 1) : integer!.replace(/^-/, "").length - 1;
      const significant = digits.slice(first).replace(/0+$/, "");
      rendered = `${value < 0 ? "-" : ""}${significant[0]}.${significant.slice(1) || "0"}E${exponent}`;
    } else {
      const [mantissa, exponent] = rendered.toLowerCase().split("e");
      const normalizedMantissa = mantissa!.includes(".") ? mantissa! : `${mantissa}.0`;
      rendered = `${normalizedMantissa}E${Number(exponent)}`;
    }
  } else if (!rendered.includes(".") && !/[eE]/.test(rendered)) rendered += ".0";
  return rendered;
}

function formatEsqlRange(value: unknown, type: EsqlRangeValue["type"], timeZone = "UTC"): string | null {
  const range = rangeValue(value, type);
  if (!range) return null;
  const format = type === "date_range"
    ? (bound: number) => Number.isFinite(bound) ? formatEsqlDateValue(bound, "date", timeZone) ?? "" : ""
    : javaDoubleString;
  return `${format(range.from)}..${format(range.to)}`;
}

function formatEsqlTimeSpan(value: unknown, type: EsqlTimeSpan["type"]): string | null {
  const span = parseEsqlTimeSpan(value, type);
  if (!span) return null;
  const unit = Math.abs(span.count) === 1 ? span.unit : `${span.unit}s`;
  return `${span.count} ${unit}`;
}

function dateRangeResultBound(bound: number): string | null {
  return Number.isFinite(bound) && Number.isFinite(new Date(bound).getTime()) ? new Date(bound).toISOString() : null;
}

function asEsqlRange(value: unknown): EsqlRangeValue | null {
  if (value !== null && typeof value === "object" && !Array.isArray(value)
    && (value as Partial<EsqlRangeValue>).__esqlRange === true) {
    return value as EsqlRangeValue;
  }
  return rangeValue(value, "date_range") ?? rangeValue(value, "double_range");
}

function esqlScalarRangeType(value: unknown): EsqlRangeValue["type"] | null {
  if (typeof value === "number") return "double_range";
  if (typeof value === "string" && parseRangeDate(value) !== null) return "date_range";
  return null;
}

function addCalendarMonths(value: Date, months: number): Date {
  const monthIndex = value.getUTCFullYear() * 12 + value.getUTCMonth() + months;
  const year = Math.floor(monthIndex / 12);
  const month = ((monthIndex % 12) + 12) % 12;
  const lastDay = new Date(Date.UTC(year, month + 1, 0)).getUTCDate();
  const result = new Date(0);
  result.setUTCFullYear(year, month, Math.min(value.getUTCDate(), lastDay));
  result.setUTCHours(value.getUTCHours(), value.getUTCMinutes(), value.getUTCSeconds(), value.getUTCMilliseconds());
  return result;
}

function fullMonthsBetween(start: Date, end: Date): number {
  if (start.getTime() > end.getTime()) return -fullMonthsBetween(end, start);
  let months = (end.getUTCFullYear() - start.getUTCFullYear()) * 12 + end.getUTCMonth() - start.getUTCMonth();
  if (addCalendarMonths(start, months).getTime() > end.getTime()) months -= 1;
  return months;
}

export function dateDiff(
  unitValue: unknown,
  startValue: unknown,
  endValue: unknown,
  timeZone = "UTC",
  apiName = "ES|QL",
): number | null {
  if ([unitValue, startValue, endValue].some((value) => value === null || value === undefined)) return null;
  if (typeof unitValue !== "string") throw badRequest(`${apiName} DATE_DIFF unit must be a string`);
  const start = dateValue(startValue, timeZone);
  const end = dateValue(endValue, timeZone);
  if (!start || !end) return null;
  const unit = unitValue.toLowerCase();
  const aliases: Record<string, string> = {
    year: "year", years: "year", yy: "year", yyyy: "year",
    quarter: "quarter", quarters: "quarter", qq: "quarter", q: "quarter",
    month: "month", months: "month", mm: "month", m: "month",
    dayofyear: "day", dy: "day", y: "day", day: "day", days: "day", dd: "day", d: "day",
    week: "week", weeks: "week", wk: "week", ww: "week", weekday: "day", weekdays: "day", dw: "day",
    hour: "hour", hours: "hour", hh: "hour", minute: "minute", minutes: "minute", mi: "minute", n: "minute",
    second: "second", seconds: "second", ss: "second", s: "second",
    millisecond: "millisecond", milliseconds: "millisecond", ms: "millisecond",
    microsecond: "microsecond", microseconds: "microsecond", mcs: "microsecond",
    nanosecond: "nanosecond", nanoseconds: "nanosecond", ns: "nanosecond",
  };
  const normalized = aliases[unit];
  if (!normalized) throw badRequest(`${apiName} DATE_DIFF received an unsupported date part [${unitValue}]`);
  if (normalized === "year" || normalized === "quarter" || normalized === "month") {
    const months = fullMonthsBetween(start, end);
    return normalized === "month" ? months : normalized === "quarter" ? Math.trunc(months / 3) : Math.trunc(months / 12);
  }
  const divisor: Record<string, number> = {
    week: 7 * 86_400_000,
    day: 86_400_000,
    hour: 3_600_000,
    minute: 60_000,
    second: 1_000,
    millisecond: 1,
    microsecond: 0.001,
    nanosecond: 0.000001,
  };
  return Math.trunc((end.getTime() - start.getTime()) / divisor[normalized]!);
}

type EsqlDateUnitPart = "year" | "quarter" | "month" | "dayofyear" | "day" | "week" | "weekday"
  | "hour" | "minute" | "second" | "millisecond" | "microsecond" | "nanosecond";

const esqlDateUnitAliases: Record<string, EsqlDateUnitPart> = {
  year: "year", years: "year", yy: "year", yyyy: "year",
  quarter: "quarter", quarters: "quarter", qq: "quarter", q: "quarter",
  month: "month", months: "month", mm: "month", m: "month",
  dayofyear: "dayofyear", dy: "dayofyear", y: "dayofyear",
  day: "day", days: "day", dd: "day", d: "day",
  week: "week", weeks: "week", wk: "week", ww: "week",
  weekday: "weekday", weekdays: "weekday", dw: "weekday",
  hour: "hour", hours: "hour", hh: "hour",
  minute: "minute", minutes: "minute", mi: "minute", n: "minute",
  second: "second", seconds: "second", ss: "second", s: "second",
  millisecond: "millisecond", milliseconds: "millisecond", ms: "millisecond",
  microsecond: "microsecond", microseconds: "microsecond", mcs: "microsecond",
  nanosecond: "nanosecond", nanoseconds: "nanosecond", ns: "nanosecond",
};

const esqlDateUnitNanos: Partial<Record<EsqlDateUnitPart, bigint>> = {
  hour: 3_600_000_000_000n,
  minute: 60_000_000_000n,
  second: 1_000_000_000n,
  millisecond: 1_000_000n,
  microsecond: 1_000n,
  nanosecond: 1n,
};

interface EsqlCalendarDate {
  year: number;
  month: number;
  day: number;
}

function resolveEsqlDateUnit(value: unknown): EsqlDateUnitPart {
  if (typeof value !== "string") throw badRequest("ES|QL DATE_UNIT_COUNT units must be strings");
  const part = esqlDateUnitAliases[value.toLowerCase()];
  if (!part) throw badRequest(`ES|QL DATE_UNIT_COUNT received an unsupported date part [${value}]`);
  return part;
}

function esqlCalendarDateValue(value: EsqlCalendarDate): Date {
  const date = new Date(0);
  date.setUTCFullYear(value.year, value.month - 1, value.day);
  date.setUTCHours(0, 0, 0, 0);
  return date;
}

function shiftEsqlCalendarDate(value: EsqlCalendarDate, days: number): EsqlCalendarDate {
  const date = esqlCalendarDateValue(value);
  date.setUTCDate(date.getUTCDate() + days);
  return { year: date.getUTCFullYear(), month: date.getUTCMonth() + 1, day: date.getUTCDate() };
}

function esqlCalendarDateOrdinal(value: EsqlCalendarDate): number {
  return esqlCalendarDateValue(value).getTime() / 86_400_000;
}

function esqlTimeZoneCalendarDate(timestampNanos: bigint, timeZone: string): EsqlCalendarDate | null {
  const milliseconds = Number(floorDivide(timestampNanos, 1_000_000n));
  const instant = new Date(milliseconds);
  if (Number.isNaN(instant.getTime())) return null;
  const parts = Object.fromEntries(dateTimePartsFormatter(timeZone).formatToParts(instant).map((part) => [part.type, part.value]));
  const year = Number(parts.year);
  const month = Number(parts.month);
  const day = Number(parts.day);
  if (![year, month, day].every(Number.isFinite)) return null;
  return { year, month, day };
}

function esqlCalendarDateEpochNanos(value: EsqlCalendarDate, timeZone: string): bigint {
  return BigInt(zonedLocalDateTimeToEpoch(esqlCalendarDateValue(value), timeZone)) * 1_000_000n;
}

function esqlDateUnitCountConstant(toUnit: EsqlDateUnitPart, fromUnit: EsqlDateUnitPart): bigint | null {
  if (toUnit === fromUnit) return 1n;
  const sourceNanos = esqlDateUnitNanos[fromUnit];
  const targetNanos = esqlDateUnitNanos[toUnit];
  if (sourceNanos !== undefined && targetNanos !== undefined) return sourceNanos / targetNanos;
  if (fromUnit === "week" && ["day", "dayofyear", "weekday"].includes(toUnit)) return 7n;
  if (fromUnit === "year" && toUnit === "month") return 12n;
  if (fromUnit === "year" && toUnit === "quarter") return 4n;
  return null;
}

function esqlDateUnitCount(fromUnit: EsqlDateUnitPart, toUnit: EsqlDateUnitPart, dateValueInput: unknown, timeZone: string): number | bigint | null {
  const timestampNanos = typeof dateValueInput === "bigint"
    ? dateValueInput
    : epochNanoseconds(dateValueInput, timeZone);
  if (timestampNanos === null) return null;

  const constant = esqlDateUnitCountConstant(toUnit, fromUnit);
  if (constant !== null) return constant <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(constant) : constant;
  if (!["day", "week", "month", "year"].includes(fromUnit)) {
    throw badRequest(`ES|QL DATE_UNIT_COUNT does not support [${fromUnit}] as a from_unit`);
  }

  const currentDate = esqlTimeZoneCalendarDate(timestampNanos, timeZone);
  if (!currentDate) return null;
  let intervalStart = currentDate;
  let intervalEnd: EsqlCalendarDate;
  if (fromUnit === "week") {
    const weekday = esqlCalendarDateValue(currentDate).getUTCDay();
    intervalStart = shiftEsqlCalendarDate(currentDate, -((weekday + 6) % 7));
    intervalEnd = shiftEsqlCalendarDate(intervalStart, 7);
  } else if (fromUnit === "month") {
    intervalStart = { year: currentDate.year, month: currentDate.month, day: 1 };
    intervalEnd = { year: currentDate.month === 12 ? currentDate.year + 1 : currentDate.year, month: currentDate.month === 12 ? 1 : currentDate.month + 1, day: 1 };
  } else if (fromUnit === "year") {
    intervalStart = { year: currentDate.year, month: 1, day: 1 };
    intervalEnd = { year: currentDate.year + 1, month: 1, day: 1 };
  } else {
    intervalEnd = shiftEsqlCalendarDate(intervalStart, 1);
  }

  const elapsedNanos = esqlCalendarDateEpochNanos(intervalEnd, timeZone) - esqlCalendarDateEpochNanos(intervalStart, timeZone);
  const unitNanos = esqlDateUnitNanos[toUnit];
  if (unitNanos !== undefined) {
    const count = elapsedNanos / unitNanos;
    return count <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(count) : count;
  }

  const monthDifference = (intervalEnd.year - intervalStart.year) * 12 + intervalEnd.month - intervalStart.month
    - Number(intervalEnd.day < intervalStart.day);
  const count = toUnit === "day" || toUnit === "dayofyear" || toUnit === "weekday"
    ? esqlCalendarDateOrdinal(intervalEnd) - esqlCalendarDateOrdinal(intervalStart)
    : toUnit === "week" ? Math.trunc((esqlCalendarDateOrdinal(intervalEnd) - esqlCalendarDateOrdinal(intervalStart)) / 7)
      : toUnit === "month" ? monthDifference
        : toUnit === "quarter" ? Math.trunc(monthDifference / 3)
          : toUnit === "year" ? Math.trunc(monthDifference / 12)
            : 0;
  return count;
}

function javaDatePatternTokens(pattern: string, apiName = "ES|QL"): Array<{ token: string; literal: boolean }> {
  const tokens: Array<{ token: string; literal: boolean }> = [];
  for (let position = 0; position < pattern.length;) {
    if (pattern[position] === "'") {
      if (pattern[position + 1] === "'") {
        tokens.push({ token: "'", literal: true });
        position += 2;
        continue;
      }
      position += 1;
      let literal = "";
      let closed = false;
      while (position < pattern.length) {
        if (pattern[position] === "'" && pattern[position + 1] === "'") {
          literal += "'";
          position += 2;
        } else if (pattern[position] === "'") {
          position += 1;
          closed = true;
          break;
        } else literal += pattern[position++]!;
      }
      if (!closed) throw badRequest(`${apiName} date pattern contains an unterminated quote`);
      tokens.push({ token: literal, literal: true });
      continue;
    }
    const character = pattern[position]!;
    if (!/[A-Za-z]/.test(character)) {
      tokens.push({ token: character, literal: true });
      position += 1;
      continue;
    }
    let end = position + 1;
    while (pattern[end] === character) end += 1;
    tokens.push({ token: pattern.slice(position, end), literal: false });
    position = end;
  }
  return tokens;
}

function padDatePart(value: number, width: number): string {
  return String(value).padStart(width, "0");
}

const isoDateTimePattern = "yyyy-MM-dd'T'HH:mm:ss.SSSX";
const namedDatePatterns = new Map([
  ["iso8601", isoDateTimePattern],
  ["strict_date_optional_time", isoDateTimePattern],
  ["strict_date_optional_time_nanos", isoDateTimePattern],
  ["strict_date_time", isoDateTimePattern],
  ["date_optional_time", isoDateTimePattern],
  ["date_time", isoDateTimePattern],
  ["strict_date", "yyyy-MM-dd"],
  ["date", "yyyy-MM-dd"],
]);

const parsedDatePatterns = new Map<string, ReturnType<typeof javaDatePatternTokens>>();

function parsedDatePattern(pattern: string, apiName: string): ReturnType<typeof javaDatePatternTokens> {
  let tokens = parsedDatePatterns.get(pattern);
  if (!tokens) {
    tokens = javaDatePatternTokens(pattern, apiName);
    if (parsedDatePatterns.size >= 1_000) parsedDatePatterns.clear();
    parsedDatePatterns.set(pattern, tokens);
  }
  return tokens;
}

const dateNameFormatters = new Map<string, Intl.DateTimeFormat>();

function dateName(date: Date, part: "weekday" | "month", style: "long" | "short", timeZone: string): string {
  const key = `${part}:${style}:${timeZone}`;
  let formatter = dateNameFormatters.get(key);
  if (!formatter) {
    formatter = new Intl.DateTimeFormat("en-US", { [part]: style, timeZone });
    dateNameFormatters.set(key, formatter);
  }
  return formatter.format(date);
}

/** The year, month, day, hour, minute and second of a date in a time zone. */
function dateTimeFields(date: Date, timeZone: string): [number, number, number, number, number, number] {
  // The calendar of `Date` is that of the formatter, which is much slower. Only early years are written differently.
  if (timeZone === "UTC" && date.getUTCFullYear() >= 1_600) {
    return [date.getUTCFullYear(), date.getUTCMonth() + 1, date.getUTCDate(), date.getUTCHours(), date.getUTCMinutes(), date.getUTCSeconds()];
  }
  const values = Object.fromEntries(dateTimePartsFormatter(timeZone).formatToParts(date).map((part) => [part.type, part.value]));
  return [Number(values.year), Number(values.month), Number(values.day), Number(values.hour), Number(values.minute), Number(values.second)];
}

export function formatJavaDate(value: Date, patternValue: unknown, apiName = "ES|QL", timeZone = "UTC"): string {
  const pattern = patternValue == null ? isoDateTimePattern : String(patternValue);
  const patternName = pattern.toLowerCase();
  if (patternName === "epoch_millis") return String(value.getTime());
  if (patternName === "epoch_second") return String(Math.floor(value.getTime() / 1_000));
  const selected = namedDatePatterns.get(patternName) ?? pattern;
  const date = value;
  const fixedOffset = fixedTimeZoneOffsetMilliseconds(timeZone);
  const displayDate = fixedOffset === undefined ? date : new Date(date.getTime() + fixedOffset);
  const formatterTimeZone = fixedOffset === undefined ? timeZone : "UTC";
  const [year, month, day, hour, minute, second] = dateTimeFields(displayDate, formatterTimeZone);
  if (selected === isoDateTimePattern && (timeZone === "UTC" || fixedOffset === 0) && year >= 1_600 && year <= 9_999) return date.toISOString();
  const parts: Record<string, number> = {
    y: year, u: year, M: month, L: month,
    d: day, D: Math.floor((Date.UTC(year, month - 1, day) - Date.UTC(year, 0, 1)) / 86_400_000) + 1, H: hour, k: hour || 24,
    K: hour % 12, h: hour % 12 || 12, m: minute, s: second,
  };
  const offsetMinutes = Math.trunc(timeZoneOffsetMilliseconds(date.getTime(), timeZone) / 60_000);
  const offsetSign = offsetMinutes < 0 ? "-" : "+";
  const offsetHour = padDatePart(Math.floor(Math.abs(offsetMinutes) / 60), 2);
  const offsetMinute = padDatePart(Math.abs(offsetMinutes) % 60, 2);
  const offsetCompact = `${offsetSign}${offsetHour}${offsetMinute}`;
  const offsetColon = `${offsetSign}${offsetHour}:${offsetMinute}`;
  const localizedZoneName = (width: number): string => {
    if (fixedOffset !== undefined) {
      if (offsetMinutes === 0) return "GMT";
      return `GMT${offsetSign}${Number(offsetHour)}${offsetMinute === "00" ? "" : `:${offsetMinute}`}`;
    }
    const zoneName = new Intl.DateTimeFormat("en-US", { timeZone, timeZoneName: width >= 4 ? "long" : "short" })
      .formatToParts(date).find((part) => part.type === "timeZoneName")?.value;
    return zoneName ?? timeZone;
  };
  return parsedDatePattern(selected, apiName).map(({ token, literal }) => {
    if (literal) return token;
    const symbol = token[0]!;
    const width = token.length;
    if (["y", "u"].includes(symbol)) return width === 2 ? padDatePart(parts[symbol]! % 100, 2) : padDatePart(parts[symbol]!, width);
    if (["M", "L"].includes(symbol)) return width >= 3 ? dateName(displayDate, "month", width === 3 ? "short" : "long", formatterTimeZone) : padDatePart(parts[symbol]!, width);
    if (symbol === "E") return dateName(displayDate, "weekday", width >= 4 ? "long" : "short", formatterTimeZone);
    if (["H", "k", "K", "h", "m", "s", "d", "D"].includes(symbol)) return padDatePart(parts[symbol]!, width);
    if (symbol === "S") return padDatePart(displayDate.getUTCMilliseconds(), 3).slice(0, width).padEnd(width, "0");
    if (symbol === "a") return hour < 12 ? "AM" : "PM";
    if (symbol === "X") return offsetMinutes === 0 ? "Z" : width === 1 ? `${offsetSign}${offsetHour}` : width === 2 ? offsetCompact : offsetColon;
    if (symbol === "x") return width === 1 ? `${offsetSign}${offsetHour}` : width === 2 ? offsetCompact : offsetColon;
    if (symbol === "Z") return width >= 4 ? `GMT${offsetColon}` : offsetCompact;
    if (symbol === "O") return `GMT${width === 1 ? `${offsetSign}${Number(offsetHour)}${offsetMinute === "00" ? "" : `:${offsetMinute}`}` : offsetColon}`;
    if (symbol === "V" && width === 2) return timeZone;
    if (symbol === "z") return localizedZoneName(width);
    if (symbol === "G") return "AD";
    if (["e", "c"].includes(symbol)) return width >= 3 ? dateName(displayDate, "weekday", width === 3 ? "short" : "long", formatterTimeZone) : padDatePart((displayDate.getUTCDay() + 6) % 7 + 1, width);
    throw badRequest(`${apiName} date pattern contains unsupported field [${token}]`);
  }).join("");
}

const dateTimePartsFormatters = new Map<string, Intl.DateTimeFormat>();

function fixedTimeZoneOffsetMilliseconds(timeZone: string): number | undefined {
  if (/^Z$/i.test(timeZone)) return 0;
  const fixedOffset = /^([+-])(\d{2}):?(\d{2})$/.exec(timeZone);
  if (!fixedOffset) return undefined;
  const hours = Number(fixedOffset[2]);
  const minutes = Number(fixedOffset[3]);
  if (hours > 18 || minutes > 59 || hours === 18 && minutes !== 0) {
    throw badRequest(`date/time zone has an invalid UTC offset [${timeZone}]`);
  }
  return (fixedOffset[1] === "+" ? 1 : -1) * (hours * 60 + minutes) * 60_000;
}

function dateTimePartsFormatter(timeZone: string): Intl.DateTimeFormat {
  let formatter = dateTimePartsFormatters.get(timeZone);
  if (!formatter) {
    formatter = new Intl.DateTimeFormat("en-US", {
      timeZone,
      year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23",
    });
    dateTimePartsFormatters.set(timeZone, formatter);
  }
  return formatter;
}

const offsetPeriodMilliseconds = 6 * 60 * 60_000;
const offsetPeriodsByTimeZone = new Map<string, Map<number, number | undefined>>();

/** The offset of a named time zone, remembered for each period of six hours in which it does not change. */
export function timeZoneOffsetMilliseconds(timestamp: number, timeZone: string): number {
  if (timeZone === "UTC") return 0;
  const fixedOffset = fixedTimeZoneOffsetMilliseconds(timeZone);
  if (fixedOffset !== undefined) return fixedOffset;
  const period = Math.floor(timestamp / offsetPeriodMilliseconds);
  if (!Number.isFinite(period)) return namedTimeZoneOffsetMilliseconds(timestamp, timeZone);
  let periods = offsetPeriodsByTimeZone.get(timeZone);
  if (!periods) offsetPeriodsByTimeZone.set(timeZone, periods = new Map());
  if (!periods.has(period)) {
    if (periods.size >= 20_000) periods.clear();
    const start = period * offsetPeriodMilliseconds;
    // Before 1973, offsets had seconds and could change at any time.
    const offset = start < 94_694_400_000 ? undefined : namedTimeZoneOffsetMilliseconds(start, timeZone);
    periods.set(period, offset !== undefined && offset === namedTimeZoneOffsetMilliseconds(start + offsetPeriodMilliseconds - 1, timeZone) ? offset : undefined);
  }
  return periods.get(period) ?? namedTimeZoneOffsetMilliseconds(timestamp, timeZone);
}

function namedTimeZoneOffsetMilliseconds(timestamp: number, timeZone: string): number {
  const date = new Date(timestamp);
  const fields = dateTimePartsFormatter(timeZone).formatToParts(date);
  const values = Object.fromEntries(fields.map((field) => [field.type, field.value]));
  const localAsUtc = Date.UTC(Number(values.year), Number(values.month) - 1, Number(values.day), Number(values.hour), Number(values.minute), Number(values.second));
  return localAsUtc - Math.floor(timestamp / 1_000) * 1_000;
}

export function zonedLocalDateTimeToEpoch(localDateTime: Date, timeZone: string, preferredOffset?: number): number {
  const localAsUtc = localDateTime.getTime();
  if (!Number.isFinite(localAsUtc)) throw badRequest("ES|QL TRANGE date period is outside the supported range");
  const fixedOffset = timeZone === "UTC" ? 0 : fixedTimeZoneOffsetMilliseconds(timeZone);
  if (fixedOffset !== undefined) return localAsUtc - fixedOffset;
  const offsets = new Set<number>();
  for (const probe of [localAsUtc - 36 * 60 * 60_000, localAsUtc, localAsUtc + 36 * 60 * 60_000]) {
    offsets.add(timeZoneOffsetMilliseconds(probe, timeZone));
  }
  const candidates = [...offsets].map((offset) => localAsUtc - offset);
  const exact = candidates.filter((candidate) => candidate + timeZoneOffsetMilliseconds(candidate, timeZone) === localAsUtc);
  if (preferredOffset !== undefined) {
    const preferred = exact.find((candidate) => timeZoneOffsetMilliseconds(candidate, timeZone) === preferredOffset);
    if (preferred !== undefined) return preferred;
  }
  if (exact.length > 0) return Math.min(...exact);
  const localValues = candidates.map((candidate) => ({
    candidate,
    local: candidate + timeZoneOffsetMilliseconds(candidate, timeZone),
  }));
  const afterGap = localValues.filter((value) => value.local > localAsUtc).sort((left, right) => left.local - right.local)[0];
  if (afterGap) return afterGap.candidate;
  return localValues.sort((left, right) => right.local - left.local)[0]!.candidate;
}

function subtractDatePeriod(queryNow: number, span: EsqlTimeSpan, timeZone: string): number {
  const offset = timeZoneOffsetMilliseconds(queryNow, timeZone);
  const local = new Date(queryNow + offset);
  if (span.unit === "year" || span.unit === "quarter" || span.unit === "month") {
    const monthCount = span.count * (span.unit === "year" ? 12 : span.unit === "quarter" ? 3 : 1);
    if (!Number.isSafeInteger(monthCount)) throw badRequest("ES|QL TRANGE date period is outside the supported range");
    const adjusted = addCalendarMonths(local, -monthCount);
    return zonedLocalDateTimeToEpoch(adjusted, timeZone, offset);
  }
  const dayCount = span.count * (span.unit === "week" ? 7 : 1);
  if (!Number.isSafeInteger(dayCount)) throw badRequest("ES|QL TRANGE date period is outside the supported range");
  local.setUTCDate(local.getUTCDate() - dayCount);
  return zonedLocalDateTimeToEpoch(local, timeZone, offset);
}

function trangeBoundNanoseconds(value: unknown, type: string, timeZone: string, timestampType?: string): bigint | null {
  let parsed: bigint | null;
  if (type === "long") {
    if (typeof value !== "number" || !Number.isSafeInteger(value)) return null;
    parsed = BigInt(value) * 1_000_000n;
  } else if (type === "date_nanos") {
    if (typeof value === "bigint") parsed = value;
    else if (typeof value === "number") parsed = Number.isSafeInteger(value) ? BigInt(value) : null;
    else parsed = epochNanoseconds(value, timeZone);
  } else parsed = epochNanoseconds(value, timeZone);
  if (parsed === null) return null;
  return timestampType === "date" || type === "date" || type === "keyword"
    ? floorDivide(parsed, 1_000_000n) * 1_000_000n
    : parsed;
}

function formatEsqlDateValue(value: unknown, type: "date" | "date_nanos", timeZone: string): string | null {
  const nanos = typeof value === "bigint" ? value : epochNanoseconds(value, "UTC");
  if (nanos === null) return null;
  const milliseconds = floorDivide(nanos, 1_000_000n);
  const date = new Date(Number(milliseconds));
  if (!Number.isFinite(date.getTime())) return null;
  const parts = Object.fromEntries(dateTimePartsFormatter(timeZone).formatToParts(date).map((part) => [part.type, part.value]));
  const offset = timeZoneOffsetMilliseconds(Number(milliseconds), timeZone);
  const offsetMinutes = Math.trunc(Math.abs(offset) / 60_000);
  const zone = offset === 0 ? "Z"
    : `${offset < 0 ? "-" : "+"}${String(Math.floor(offsetMinutes / 60)).padStart(2, "0")}:${String(offsetMinutes % 60).padStart(2, "0")}`;
  const millisecondFraction = String(date.getUTCMilliseconds()).padStart(3, "0");
  const nanosecondRemainder = nanos - milliseconds * 1_000_000n;
  const fraction = type === "date_nanos"
    ? `${millisecondFraction}${String(nanosecondRemainder).padStart(6, "0")}`
    : millisecondFraction;
  return `${String(parts.year).padStart(4, "0")}-${parts.month}-${parts.day}T${parts.hour}:${parts.minute}:${parts.second}.${fraction}${zone}`;
}

function toDateNanosValue(value: unknown, timeZone: string): bigint | null {
  if (value === null || value === undefined || typeof value === "boolean") return null;
  const maximum = 9_223_372_036_854_775_807n;
  let nanos: bigint | null;
  if (typeof value === "bigint") nanos = value;
  else if (typeof value === "number") {
    if (!Number.isFinite(value) || value < 0 || value >= 9_223_372_036_854_775_808) return null;
    nanos = BigInt(Math.trunc(value));
  } else nanos = epochNanoseconds(value, timeZone);
  return nanos !== null && nanos >= 0n && nanos <= maximum ? nanos : null;
}

function toDateTimeValue(value: unknown, timeZone: string): string | null {
  if (typeof value === "number") {
    const date = new Date(value);
    return Number.isNaN(date.getTime()) ? null : date.toISOString();
  }
  const nanos = epochNanoseconds(value, timeZone);
  if (nanos === null) return null;
  const date = new Date(Number(floorDivide(nanos, 1_000_000n)));
  return Number.isNaN(date.getTime()) ? null : date.toISOString();
}

function evaluateTrange(
  values: unknown[],
  valueTypes: string[],
  timestampValue: unknown,
  options: ExpressionEvaluationOptions,
): boolean | null {
  if (timestampValue === null || timestampValue === undefined) return null;
  const timeZone = options.timeZone ?? "UTC";
  const timestamp = timestampToEpochNanoseconds(timestampValue, timeZone, options.timestampType);
  if (timestamp === null) return null;
  if (values.length === 1) {
    const span = parseEsqlTimeSpan(values[0]);
    if (!span || span.count < 0) throw badRequest("ES|QL TRANGE requires a non-negative date_period or time_duration");
    const queryNow = options.queryNow ?? Date.now();
    const end = BigInt(queryNow) * 1_000_000n;
    let startMilliseconds: number;
    if (span.type === "date_period") startMilliseconds = subtractDatePeriod(queryNow, span, timeZone);
    else {
      const unitMilliseconds: Partial<Record<EsqlTimeSpan["unit"], number>> = {
        hour: 3_600_000, minute: 60_000, second: 1_000, millisecond: 1,
      };
      const multiplier = unitMilliseconds[span.unit];
      if (multiplier === undefined) throw badRequest("ES|QL TRANGE contains an invalid time duration");
      startMilliseconds = queryNow - span.count * multiplier;
    }
    if (!Number.isFinite(startMilliseconds) || !Number.isSafeInteger(startMilliseconds)) {
      throw badRequest("ES|QL TRANGE time span is outside the supported range");
    }
    const start = BigInt(startMilliseconds) * 1_000_000n;
    return timestamp > start && timestamp <= end;
  }
  const type = valueTypes[0];
  const start = trangeBoundNanoseconds(values[0], type ?? "", timeZone, options.timestampType);
  const end = trangeBoundNanoseconds(values[1], type ?? "", timeZone, options.timestampType);
  if (start === null || end === null || start >= end) return null;
  return timestamp > start && timestamp <= end;
}

export function parseJavaDate(value: string, patternValue: unknown, optionsValue?: unknown): Date | null {
  const options = optionsValue !== null && typeof optionsValue === "object" && !Array.isArray(optionsValue)
    ? optionsValue as Record<string, unknown>
    : {};
  const timeZone = typeof options.time_zone === "string" ? options.time_zone : "UTC";
  const locale = typeof options.locale === "string" ? options.locale : "en-US";
  const apiName = typeof options.api_name === "string" ? options.api_name : "ES|QL";
  try {
    if (fixedTimeZoneOffsetMilliseconds(timeZone) === undefined) new Intl.DateTimeFormat(locale, { timeZone });
  } catch {
    throw badRequest(`${apiName} DATE_PARSE options contain an invalid locale or time_zone`);
  }
  const pattern = patternValue == null ? "strict_date_optional_time" : String(patternValue);
  const named = ["iso8601", "strict_date_optional_time", "strict_date_optional_time_nanos", "strict_date_time", "date_optional_time", "date_time"];
  if (named.includes(pattern.toLowerCase())) {
    if (/(?:Z|[+-]\d{2}:?\d{2})$/i.test(value)) {
      const parsed = new Date(value);
      return Number.isNaN(parsed.getTime()) ? null : parsed;
    }
    const localMatch = /^(\d{4})-(\d{2})-(\d{2})(?:[T ](\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,9}))?)?)?$/.exec(value);
    if (!localMatch) return null;
    const local = new Date(0);
    local.setUTCFullYear(Number(localMatch[1]), Number(localMatch[2]) - 1, Number(localMatch[3]));
    local.setUTCHours(Number(localMatch[4] ?? 0), Number(localMatch[5] ?? 0), Number(localMatch[6] ?? 0), Number((localMatch[7] ?? "").padEnd(3, "0").slice(0, 3) || 0));
    if (local.getUTCFullYear() !== Number(localMatch[1]) || local.getUTCMonth() !== Number(localMatch[2]) - 1
      || local.getUTCDate() !== Number(localMatch[3]) || local.getUTCHours() > 23 || local.getUTCMinutes() > 59 || local.getUTCSeconds() > 59) return null;
    const timestamp = local.getTime() - timeZoneOffsetMilliseconds(local.getTime(), timeZone);
    return new Date(timestamp);
  }
  const tokens = javaDatePatternTokens(pattern, apiName);
  const captures: Array<{ token: string; group: string }> = [];
  let source = "^";
  let groupNumber = 0;
  for (const entry of tokens) {
    if (entry.literal) {
      source += entry.token.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
      continue;
    }
    const symbol = entry.token[0]!;
    const width = entry.token.length;
    let fragment: string;
    if (["y", "u"].includes(symbol)) fragment = width === 2 ? "\\d{2}" : width === 1 ? "\\d{1,4}" : `\\d{${width}}`;
    else if (["M", "L"].includes(symbol)) fragment = width >= 3 ? "[\\p{L}.]+" : width === 1 ? "\\d{1,2}" : "\\d{2}";
    else if (["d", "H", "h", "k", "K", "m", "s"].includes(symbol)) fragment = width === 1 ? "\\d{1,2}" : "\\d{2}";
    else if (symbol === "S") fragment = `\\d{1,${Math.max(1, width)}}`;
    else if (["X", "x", "Z", "O"].includes(symbol)) fragment = "Z|[+-]\\d{2}:?\\d{2}";
    else if (symbol === "V" && width === 2) fragment = "[A-Za-z_+-][A-Za-z0-9_+./-]*";
    else if (symbol === "a") fragment = "AM|PM|am|pm";
    else throw badRequest(`${apiName} date pattern contains unsupported parse field [${entry.token}]`);
    const group = `f${groupNumber++}`;
    source += `(?<${group}>${fragment})`;
    captures.push({ token: entry.token, group });
  }
  source += "$";
  const match = compileSafeRegex(source, "u", `${apiName} date pattern`).exec(value);
  if (!match?.groups) return null;
  const fields: Record<"y" | "M" | "d" | "H" | "h" | "k" | "K" | "m" | "s" | "S", number> = {
    y: 1970, M: 1, d: 1, H: 0, h: 12, k: 0, K: 0, m: 0, s: 0, S: 0,
  };
  let offsetText: string | undefined;
  let parsedTimeZone = timeZone;
  let isPm = false;
  for (const capture of captures) {
    const raw = match.groups[capture.group]!;
    const symbol = capture.token[0]!;
    const width = capture.token.length;
    if (["X", "x", "Z", "O"].includes(symbol)) offsetText = raw;
    else if (symbol === "V") parsedTimeZone = raw;
    else if (symbol === "a") isPm = raw.toLowerCase() === "pm";
    else if (["M", "L"] .includes(symbol) && width >= 3) {
      const names = Array.from({ length: 12 }, (_, month) => [month + 1, new Intl.DateTimeFormat(locale, { month: width === 3 ? "short" : "long", timeZone: "UTC" }).format(new Date(Date.UTC(2024, month, 1)))] as const);
      const found = names.find(([, name]) => name.toLowerCase().replace(/\\.$/, "") === raw.toLowerCase().replace(/\\.$/, ""));
      if (!found) return null;
      fields.M = found[0];
    } else {
      const value = Number(raw);
      if (["y", "u"].includes(symbol)) fields.y = width === 2 ? 2000 + value : value;
      else if (["M", "L"].includes(symbol)) fields.M = value;
      else if (symbol === "d") fields.d = value;
      else if (["H", "h", "k", "K"].includes(symbol)) fields[symbol as "H" | "h" | "k" | "K"] = value;
      else if (symbol === "m") fields.m = value;
      else if (symbol === "s") fields.s = value;
      else if (symbol === "S") fields.S = Number((raw + "000").slice(0, 3));
    }
  }
  let hour = fields.H;
  if (captures.some(({ token }) => token[0] === "h")) hour = fields.h % 12 + (isPm ? 12 : 0);
  else if (captures.some(({ token }) => token[0] === "k")) hour = fields.k % 24;
  else if (captures.some(({ token }) => token[0] === "K")) hour = fields.K + (isPm ? 12 : 0);
  if (fields.M < 1 || fields.M > 12 || fields.d < 1 || fields.d > 31 || hour < 0 || hour > 23 || fields.m > 59 || fields.s > 59) return null;
  const local = new Date(0);
  local.setUTCFullYear(fields.y, fields.M - 1, fields.d);
  local.setUTCHours(hour, fields.m, fields.s, fields.S);
  if (local.getUTCFullYear() !== fields.y || local.getUTCMonth() !== fields.M - 1 || local.getUTCDate() !== fields.d) return null;
  if (offsetText) {
    if (/^Z$/i.test(offsetText)) return local;
    const offsetMatch = /^([+-])(\d{2}):?(\d{2})$/.exec(offsetText);
    if (!offsetMatch) return local;
    const hours = Number(offsetMatch[2]);
    const minutes = Number(offsetMatch[3]);
    if (hours > 18 || minutes > 59 || hours === 18 && minutes !== 0) return null;
    const offset = (hours * 60 + minutes) * 60_000 * (offsetMatch[1] === "+" ? 1 : -1);
    return new Date(local.getTime() - offset);
  }
  if (parsedTimeZone !== timeZone && fixedTimeZoneOffsetMilliseconds(parsedTimeZone) === undefined) {
    try {
      new Intl.DateTimeFormat(locale, { timeZone: parsedTimeZone });
    } catch {
      throw badRequest(`${apiName} DATE_PARSE received an invalid time zone [${parsedTimeZone}]`);
    }
  }
  let timestamp = local.getTime() - timeZoneOffsetMilliseconds(local.getTime(), parsedTimeZone);
  timestamp = local.getTime() - timeZoneOffsetMilliseconds(timestamp, parsedTimeZone);
  const result = new Date(timestamp);
  return Number.isNaN(result.getTime()) ? null : result;
}

function validateDateCall(expression: Extract<Expr, { kind: "call" }>): void {
  const name = expression.name.toUpperCase();
  const exact: Record<string, number[]> = {
    DATE_DIFF: [3], DATE_UNIT_COUNT: [3], DATE_EXTRACT: [2], DAY: [1], DAY_NAME: [1], HOUR: [1], MONTH: [1], MONTH_NAME: [1], YEAR: [1],
    TO_DATEPERIOD: [1], TO_TIMEDURATION: [1], TO_DATE_NANOS: [1],
  };
  if (exact[name] && !exact[name]!.includes(expression.args.length)) {
    throw badRequest(`ES|QL ${name} has an invalid number of arguments`);
  }
  if (["TO_DATEPERIOD", "TO_TIMEDURATION"].includes(name) && !isConstantExpression(expression.args[0]!)) {
    throw badRequest(`ES|QL ${name} requires a constant time span`);
  }
  if (name === "DATE_FORMAT" && ![1, 2].includes(expression.args.length)) {
    throw badRequest("ES|QL DATE_FORMAT requires one or two arguments");
  }
  if (name === "DATE_PARSE") {
    if (![1, 2, 3].includes(expression.args.length)) throw badRequest("ES|QL DATE_PARSE requires one to three arguments");
    const optionsIndex = expression.args.length === 2 && expression.args[1]?.kind === "map" ? 1 : expression.args.length === 3 ? 2 : -1;
    if (optionsIndex >= 0) {
      const options = expression.args[optionsIndex]!;
      if (options.kind !== "map" || !isConstantExpression(options)) throw badRequest("ES|QL DATE_PARSE options must be a constant map");
      for (const entry of options.entries) {
        if (!["time_zone", "locale"].includes(entry.key)) throw badRequest(`ES|QL DATE_PARSE does not support option [${entry.key}]`);
        const value = constantExpressionValue(entry.value);
        if (!value.constant || (value.value !== null && typeof value.value !== "string")) {
          throw badRequest(`ES|QL DATE_PARSE option [${entry.key}] must be a constant string`);
        }
      }
    }
  }
}

function validateDateUnitCountTypes(expression: Extract<Expr, { kind: "call" }>, columns: EsqlColumn[]): void {
  if (expression.name.toUpperCase() !== "DATE_UNIT_COUNT") return;
  for (const argument of expression.args.slice(0, 2)) {
    const type = inferredExpressionType(argument, columns);
    if (!["keyword", "text", "null"].includes(type)) {
      throw badRequest("ES|QL DATE_UNIT_COUNT unit arguments must be strings");
    }
  }
  const dateType = inferredExpressionType(expression.args[2]!, columns);
  if (!["date", "date_nanos", "null"].includes(dateType)) {
    throw badRequest("ES|QL DATE_UNIT_COUNT date argument must be [date] or [date_nanos]");
  }
}

function validateToVersionCall(expression: Extract<Expr, { kind: "call" }>, columns?: EsqlColumn[]): void {
  const name = expression.name.toUpperCase();
  if (name !== "TO_VERSION" && name !== "TO_VER") return;
  if (expression.args.length !== 1) throw badRequest(`ES|QL ${name} requires one argument`);
  if (!columns) return;
  const type = inferredExpressionType(expression.args[0]!, columns);
  if (!["keyword", "text", "version", "null"].includes(type)) {
    throw badRequest(`ES|QL ${name} requires a keyword, text, or version argument`);
  }
}

function validateMetricConversionType(name: "TO_COUNTER" | "TO_GAUGE", type: string): void {
  if (type === "null") return;
  const normalized = normalizedFieldType(type);
  const supported = name === "TO_COUNTER"
    ? ["integer", "long", "double", "counter_integer", "counter_long", "counter_double"]
    : ["integer", "long", "double", "counter_integer", "counter_long", "counter_double", "aggregate_metric_double"];
  if (!supported.includes(normalized)) {
    throw badRequest(`ES|QL ${name} does not support input type [${type}]`);
  }
}

function validateMetricConversionCall(expression: Extract<Expr, { kind: "call" }>, columns?: EsqlColumn[]): void {
  const name = expression.name.toUpperCase();
  if (name !== "TO_COUNTER" && name !== "TO_GAUGE") return;
  if (expression.args.length !== 1) throw badRequest(`ES|QL ${name} requires one argument`);
  if (!columns) return;
  validateMetricConversionType(name, inferredExpressionType(expression.args[0]!, columns));
}

function validateMetricConversionCast(expression: Extract<Expr, { kind: "cast" }>, columns: EsqlColumn[]): void {
  const target = expression.target.toLowerCase();
  if (target !== "counter" && target !== "gauge") return;
  validateMetricConversionType(target === "counter" ? "TO_COUNTER" : "TO_GAUGE", inferredExpressionType(expression.value, columns));
}

function validateHistogramConversionType(name: "TO_TDIGEST" | "TO_EXPONENTIAL_HISTOGRAM", type: string): void {
  if (type === "null") return;
  if (!["histogram", "tdigest", "exponential_histogram"].includes(type)) {
    throw badRequest(`ES|QL ${name} does not support input type [${type}]`);
  }
}

function validateHistogramConversionCall(expression: Extract<Expr, { kind: "call" }>, columns?: EsqlColumn[]): void {
  const name = expression.name.toUpperCase();
  if (name !== "TO_TDIGEST" && name !== "TO_EXPONENTIAL_HISTOGRAM") return;
  if (expression.args.length !== 1) throw badRequest(`ES|QL ${name} requires one argument`);
  if (!columns) return;
  validateHistogramConversionType(name, inferredExpressionType(expression.args[0]!, columns));
}

function validateHistogramConversionCast(expression: Extract<Expr, { kind: "cast" }>, columns: EsqlColumn[]): void {
  const target = expression.target.toLowerCase();
  if (target !== "tdigest" && target !== "exponential_histogram") return;
  validateHistogramConversionType(target === "tdigest" ? "TO_TDIGEST" : "TO_EXPONENTIAL_HISTOGRAM", inferredExpressionType(expression.value, columns));
}

function validateScalarConversionType(name: "TO_UNSIGNED_LONG" | "TO_AGGREGATE_METRIC_DOUBLE" | "TO_DENSE_VECTOR", type: string): void {
  if (type === "null") return;
  const supported: Record<typeof name, string[]> = {
    TO_UNSIGNED_LONG: ["boolean", "date", "double", "integer", "keyword", "long", "text", "unsigned_long"],
    TO_AGGREGATE_METRIC_DOUBLE: ["aggregate_metric_double", "double", "integer", "long", "unsigned_long"],
    TO_DENSE_VECTOR: ["double", "integer", "keyword", "long"],
  };
  if (!supported[name].includes(normalizedFieldType(type))) {
    throw badRequest(`ES|QL ${name} does not support input type [${type}]`);
  }
}

function scalarConversionName(name: string): "TO_UNSIGNED_LONG" | "TO_AGGREGATE_METRIC_DOUBLE" | "TO_DENSE_VECTOR" | undefined {
  const upper = name.toUpperCase();
  if (["TO_UNSIGNED_LONG", "TO_ULONG", "TO_UL"].includes(upper)) return "TO_UNSIGNED_LONG";
  if (upper === "TO_AGGREGATE_METRIC_DOUBLE" || upper === "TO_DENSE_VECTOR") return upper;
  return undefined;
}

function validateScalarConversionCall(expression: Extract<Expr, { kind: "call" }>, columns?: EsqlColumn[]): void {
  const name = scalarConversionName(expression.name);
  if (!name) return;
  if (expression.args.length !== 1) throw badRequest(`ES|QL ${expression.name.toUpperCase()} requires one argument`);
  if (!columns) return;
  validateScalarConversionType(name, inferredExpressionType(expression.args[0]!, columns));
}

function validateScalarConversionCast(expression: Extract<Expr, { kind: "cast" }>, columns: EsqlColumn[]): void {
  const target = expression.target.toLowerCase();
  const name = target === "unsigned_long" ? "TO_UNSIGNED_LONG"
    : target === "aggregate_metric_double" ? "TO_AGGREGATE_METRIC_DOUBLE"
      : target === "dense_vector" ? "TO_DENSE_VECTOR" : undefined;
  if (!name) return;
  validateScalarConversionType(name, inferredExpressionType(expression.value, columns));
}

function validateAngleConversionCall(expression: Extract<Expr, { kind: "call" }>, columns?: EsqlColumn[]): void {
  const name = expression.name.toUpperCase();
  if (name !== "TO_DEGREES" && name !== "TO_RADIANS") return;
  if (expression.args.length !== 1) throw badRequest(`ES|QL ${name} requires one argument`);
  if (!columns) return;
  const type = inferredExpressionType(expression.args[0]!, columns);
  if (type !== "null" && !["double", "integer", "long", "unsigned_long"].includes(normalizedFieldType(type))) {
    throw badRequest(`ES|QL ${name} does not support input type [${type}]`);
  }
}

interface EsqlSpatialBounds {
  minX: number;
  maxX: number;
  minY: number;
  maxY: number;
}

const esqlSpatialBoundsSymbol = Symbol("esqlSpatialBounds");

function esqlGeometryPoints(geometry: GeoShapeGeometry): GeoPoint[] {
  switch (geometry.type) {
    case "Point": return geometry.coordinates ? [geometry.coordinates] : [];
    case "LineString":
    case "MultiPoint": return geometry.coordinates;
    case "Polygon": return geometry.coordinates.flat();
    case "MultiLineString": return geometry.coordinates.flat();
    case "MultiPolygon": return geometry.coordinates.flat(2);
    case "GeometryCollection": return geometry.geometries.flatMap(esqlGeometryPoints);
  }
}

function esqlGeometryDimension(geometry: GeoShapeGeometry): number {
  switch (geometry.type) {
    case "Point":
    case "MultiPoint": return 0;
    case "LineString":
    case "MultiLineString": return 1;
    case "Polygon":
    case "MultiPolygon": return 2;
    case "GeometryCollection": return geometry.geometries.reduce(
      (dimension, child) => Math.max(dimension, esqlGeometryDimension(child)),
      0,
    );
  }
}

function esqlGeometryTypeName(geometry: GeoShapeGeometry): string {
  switch (geometry.type) {
    case "Point": return "ST_Point";
    case "MultiPoint": return "ST_MultiPoint";
    case "LineString": return "ST_LineString";
    case "MultiLineString": return "ST_MultiLineString";
    case "Polygon": return "ST_Polygon";
    case "MultiPolygon": return "ST_MultiPolygon";
    case "GeometryCollection": return "ST_GeometryCollection";
  }
}

function esqlGeometryToGeoJson(geometry: GeoShapeGeometry): Record<string, unknown> {
  const coordinates = (points: GeoPoint[]): number[][] => points.map((point) => [point.lon, point.lat]);
  switch (geometry.type) {
    case "Point": return { type: geometry.type, coordinates: geometry.coordinates ? [geometry.coordinates.lon, geometry.coordinates.lat] : [] };
    case "LineString":
    case "MultiPoint": return { type: geometry.type, coordinates: coordinates(geometry.coordinates) };
    case "Polygon":
    case "MultiLineString": return { type: geometry.type, coordinates: geometry.coordinates.map(coordinates) };
    case "MultiPolygon": return { type: geometry.type, coordinates: geometry.coordinates.map((polygon) => polygon.map(coordinates)) };
    case "GeometryCollection": return { type: geometry.type, geometries: geometry.geometries.map(esqlGeometryToGeoJson) };
  }
}

function esqlStringPointValues(value: unknown, cartesian: boolean): GeoPoint[] {
  const values = Array.isArray(value) ? value.flat(Infinity) : [value];
  return values.flatMap((entry) => {
    if (typeof entry !== "string" || !/^\s*POINT(?:\s+[ZM]{1,2})?\s*\(/iu.test(entry)) return [];
    return cartesian ? parseCartesianPoints(entry, { ignoreMalformed: true })
      : parseGeoPoints(entry, { ignoreMalformed: true });
  });
}

function convertEsqlSpatialValue(name: string, value: unknown, inputType: string): unknown {
  if (value == null) return null;
  try {
    if (name === "TO_GEOPOINT") {
      if (inputType === "geo_point") return value;
      const points = inputType === "keyword" || inputType === "text"
        ? esqlStringPointValues(value, false)
        : parseGeoPoints(value, { ignoreMalformed: true });
      if (points.length === 0) return null;
      const asPoint = (point: GeoPoint): Record<string, number> => ({ lat: point.lat, lon: point.lon });
      return points.length === 1 ? asPoint(points[0]!) : points.map(asPoint);
    }
    if (name === "TO_CARTESIANPOINT") {
      if (inputType === "cartesian_point") return value;
      const points = inputType === "keyword" || inputType === "text"
        ? esqlStringPointValues(value, true)
        : parseCartesianPoints(value, { ignoreMalformed: true });
      if (points.length === 0) return null;
      const asPoint = (point: GeoPoint): Record<string, number> => ({ x: point.lon, y: point.lat });
      return points.length === 1 ? asPoint(points[0]!) : points.map(asPoint);
    }
    const cartesian = name === "TO_CARTESIANSHAPE";
    if (name === "TO_GEOSHAPE" && inputType === "geo_shape") return value;
    if (name === "TO_CARTESIANSHAPE" && inputType === "cartesian_shape") return value;
    if (inputType === "geohash" || inputType === "geotile" || inputType === "geohex") {
      const geometry = esqlSpatialGridShape(value, inputType);
      if (geometry === null) return null;
      return Array.isArray(geometry) ? geometry.map(esqlGeometryToGeoJson) : esqlGeometryToGeoJson(geometry);
    }
    if (inputType === "geo_point" || inputType === "cartesian_point") {
      const points = cartesian ? parseCartesianPoints(value, { ignoreMalformed: true })
        : parseGeoPoints(value, { ignoreMalformed: true });
      if (points.length === 0) return null;
      return esqlGeometryToGeoJson(geoShapeFromPoints(points));
    }
    if ((inputType === "keyword" || inputType === "text") && Array.isArray(value)) {
      const shapes = value.flat(Infinity)
        .map((entry) => convertEsqlSpatialValue(name, entry, inputType))
        .filter((entry): entry is Record<string, unknown> => entry !== null && typeof entry === "object");
      return shapes.length === 0 ? null : shapes;
    }
    const geometry = cartesian ? parseCartesianShape(value) : parseGeoShape(value);
    return esqlGeometryToGeoJson(geometry);
  } catch {
    return null;
  }
}

function esqlQuantizeGeoCoordinate(value: number, longitude: boolean): number {
  const range = longitude ? 360 : 180;
  const boundary = range / 2;
  const decodeScale = 1 / (2 ** 32 / range);
  const bounded = value === boundary ? boundary - Number.EPSILON * boundary : value;
  return Math.floor(bounded / decodeScale) * decodeScale;
}

function esqlSpatialCoordinate(value: number, cartesian: boolean, longitude: boolean): number {
  return cartesian ? Math.fround(value) : esqlQuantizeGeoCoordinate(value, longitude);
}

export function esqlQuantizeSpatialPoint(point: GeoPoint, cartesian: boolean): GeoPoint {
  return {
    lon: esqlSpatialCoordinate(point.lon, cartesian, true),
    lat: esqlSpatialCoordinate(point.lat, cartesian, false),
  };
}

function esqlQuantizeGeometry(geometry: GeoShapeGeometry, cartesian: boolean): GeoShapeGeometry {
  const quantizePoints = (points: GeoPoint[]): GeoPoint[] => points.map((point) => esqlQuantizeSpatialPoint(point, cartesian));
  switch (geometry.type) {
    case "Point": return { ...geometry, coordinates: geometry.coordinates ? esqlQuantizeSpatialPoint(geometry.coordinates, cartesian) : null };
    case "LineString":
    case "MultiPoint": return { ...geometry, coordinates: quantizePoints(geometry.coordinates) };
    case "Polygon": return { ...geometry, coordinates: geometry.coordinates.map(quantizePoints) };
    case "MultiLineString": return { ...geometry, coordinates: geometry.coordinates.map(quantizePoints) };
    case "MultiPolygon": return { ...geometry, coordinates: geometry.coordinates.map((polygon) => polygon.map(quantizePoints)) };
    case "GeometryCollection": return { ...geometry, geometries: geometry.geometries.map((child) => esqlQuantizeGeometry(child, cartesian)) };
  }
}

function esqlSpatialGeometry(value: unknown, spatialType?: string, quantize = true): GeoShapeGeometry | null {
  if (value === null || value === undefined) return null;
  const cartesian = spatialType?.startsWith("cartesian_") === true;
  if (spatialType === "geo_point" || spatialType === "cartesian_point") {
    const points = cartesian ? parseCartesianPoints(value, { ignoreMalformed: true })
      : parseGeoPoints(value, { ignoreMalformed: true });
    if (points.length === 0) return null;
    const geometry = geoShapeFromPoints(points);
    return quantize ? esqlQuantizeGeometry(geometry, cartesian) : geometry;
  }
  const geometry = cartesian ? parseCartesianShape(value) : parseGeoShape(value);
  return quantize ? esqlQuantizeGeometry(geometry, cartesian) : geometry;
}

function esqlSpatialDistance(left: GeoPoint[], right: GeoPoint[], cartesian: boolean): number | null {
  if (left.length === 0 || right.length === 0) return null;
  let minimum = Number.POSITIVE_INFINITY;
  for (const leftPoint of left) {
    for (const rightPoint of right) {
      const first = esqlQuantizeSpatialPoint(leftPoint, cartesian);
      const second = esqlQuantizeSpatialPoint(rightPoint, cartesian);
      const deltaX = first.lon - second.lon;
      const deltaY = first.lat - second.lat;
      const distance = cartesian
        ? Math.sqrt(deltaX * deltaX + deltaY * deltaY)
        : 2 * 6_371_008.7714 * Math.asin(Math.min(1, Math.sqrt(
          Math.sin(deltaY * Math.PI / 360) ** 2
          + Math.cos(first.lat * Math.PI / 180) * Math.cos(second.lat * Math.PI / 180) * Math.sin(deltaX * Math.PI / 360) ** 2,
        )));
      minimum = Math.min(minimum, distance);
    }
  }
  return Number.isFinite(minimum) ? minimum : null;
}

function esqlCartesianPoints(value: unknown): GeoPoint[] {
  return parseCartesianPoints(value, { ignoreMalformed: true }).map((point) => esqlQuantizeSpatialPoint(point, true));
}

function esqlBoundsForPoints(points: GeoPoint[], wrapLongitudes = false, cartesian = false): EsqlSpatialBounds | null {
  if (points.length === 0) return null;
  const quantizedPoints = points.map((point) => esqlQuantizeSpatialPoint(point, cartesian));
  const bounds = quantizedPoints.reduce<EsqlSpatialBounds>((current, point) => ({
    minX: Math.min(current.minX, point.lon),
    maxX: Math.max(current.maxX, point.lon),
    minY: Math.min(current.minY, point.lat),
    maxY: Math.max(current.maxY, point.lat),
  }), {
    minX: quantizedPoints[0]!.lon,
    maxX: quantizedPoints[0]!.lon,
    minY: quantizedPoints[0]!.lat,
    maxY: quantizedPoints[0]!.lat,
  });
  if (!wrapLongitudes) return bounds;

  const longitudeExtents = quantizedPoints.reduce((extents, point) => {
    if (point.lon < 0) {
      extents.negativeLeft = Math.min(extents.negativeLeft, point.lon);
      extents.negativeRight = Math.max(extents.negativeRight, point.lon);
    } else {
      extents.positiveLeft = Math.min(extents.positiveLeft, point.lon);
      extents.positiveRight = Math.max(extents.positiveRight, point.lon);
    }
    return extents;
  }, {
    negativeLeft: Number.POSITIVE_INFINITY,
    negativeRight: Number.NEGATIVE_INFINITY,
    positiveLeft: Number.POSITIVE_INFINITY,
    positiveRight: Number.NEGATIVE_INFINITY,
  });
  if (!Number.isFinite(longitudeExtents.negativeLeft) || !Number.isFinite(longitudeExtents.positiveLeft)) return bounds;
  const { negativeLeft, negativeRight, positiveLeft, positiveRight } = longitudeExtents;
  const unwrappedWidth = positiveRight - negativeLeft;
  const wrappedWidth = 360 + negativeRight - positiveLeft;
  if (wrappedWidth < unwrappedWidth) {
    bounds.minX = positiveLeft;
    bounds.maxX = negativeRight;
  } else {
    bounds.minX = negativeLeft;
    bounds.maxX = positiveRight;
  }
  return bounds;
}

function esqlSpatialBounds(value: unknown, fieldType?: string): EsqlSpatialBounds | null {
  if (value === null || value === undefined) return null;
  if (typeof value === "object" && !Array.isArray(value)) {
    const bounds = (value as Record<string | symbol, unknown>)[esqlSpatialBoundsSymbol];
    if (bounds !== null && typeof bounds === "object" && !Array.isArray(bounds)) {
      const candidate = bounds as Record<string, unknown>;
      if ([candidate.minX, candidate.maxX, candidate.minY, candidate.maxY].every((item) => typeof item === "number" && Number.isFinite(item))) {
        return {
          minX: candidate.minX as number,
          maxX: candidate.maxX as number,
          minY: candidate.minY as number,
          maxY: candidate.maxY as number,
        };
      }
    }
  }
  const cartesian = fieldType?.startsWith("cartesian_") === true;
  if (fieldType === "geo_point" || fieldType === "cartesian_point") {
    const points = cartesian ? esqlCartesianPoints(value) : parseGeoPoints(value, { ignoreMalformed: true });
    if (points.length > 0) return esqlBoundsForPoints(points, !cartesian, cartesian);
  }
  try {
    const geometry = cartesian ? parseCartesianShape(value) : parseGeoShape(value);
    return esqlBoundsForPoints(esqlGeometryPoints(geometry), !cartesian, cartesian);
  } catch {
    return null;
  }
}

function esqlSpatialEnvelope(bounds: EsqlSpatialBounds): Record<string, unknown> {
  const envelope: Record<string, unknown> = {
    type: "Envelope",
    coordinates: [[bounds.minX, bounds.maxY], [bounds.maxX, bounds.minY]],
  };
  Object.defineProperty(envelope, esqlSpatialBoundsSymbol, { value: bounds });
  return envelope;
}

function esqlSpatialGridBounds(geometry: GeoShapeGeometry): boolean {
  if (geometry.type !== "Polygon" || geometry.coordinates.length !== 1) return false;
  const ring = geometry.coordinates[0]!;
  if (ring.length !== 5 || ring[0]!.lon !== ring[4]!.lon || ring[0]!.lat !== ring[4]!.lat) return false;
  const longitudes = new Set(ring.slice(0, 4).map((point) => point.lon));
  const latitudes = new Set(ring.slice(0, 4).map((point) => point.lat));
  if (longitudes.size > 2 || latitudes.size > 2) return false;
  return ring.slice(1).every((point, index) => point.lon === ring[index]!.lon || point.lat === ring[index]!.lat);
}

function evaluateCall(
  name: string,
  args: unknown[],
  spatialType?: string,
  rightSpatialType?: string,
  spatialGridWarnings?: Set<string>,
  spatialInputIsConstant = false,
  spatialRightInputIsConstant = false,
): unknown {
  const values = args.map((value) => value instanceof Date ? value.toISOString() : value);
  const upper = name.toUpperCase();
  if (isEsqlMultivalueFunction(upper)) return evaluateEsqlMultivalueCall(upper, values);
  switch (upper) {
    case "TO_VERSION":
    case "TO_VER":
      return toVersionValue(values[0]);
    case "CHUNK":
      if (values.length < 1 || values.length > 2) throw badRequest("ES|QL CHUNK requires one or two arguments");
      return chunkEsqlValue(values[0], values.length === 2, values[1]);
    case "COALESCE":
    case "IFNULL":
      return values.find((value) => value !== null && value !== undefined) ?? null;
    case "CASE":
      if (values.length < 3 || values.length % 2 === 0) throw badRequest("ES|QL CASE requires condition/value pairs and a default value");
      for (let index = 0; index < values.length - 1; index += 2) {
        if (truth(values[index])) return values[index + 1] ?? null;
      }
      return values.at(-1) ?? null;
    case "GREATEST":
      return conditionalExtreme(upper, values, true);
    case "LEAST":
      return conditionalExtreme(upper, values, false);
    case "CLAMP_MIN":
      if (values.length !== 2) throw badRequest("ES|QL CLAMP_MIN requires two arguments");
      return values.some((value) => value == null) ? null
        : compareConditionalValues(values[0], values[1]) < 0 ? values[1] : values[0];
    case "CLAMP_MAX":
      if (values.length !== 2) throw badRequest("ES|QL CLAMP_MAX requires two arguments");
      return values.some((value) => value == null) ? null
        : compareConditionalValues(values[0], values[1]) > 0 ? values[1] : values[0];
    case "CLAMP": {
      if (values.length !== 3) throw badRequest("ES|QL CLAMP requires three arguments");
      if (values.some((value) => value == null)) return null;
      const raised = compareConditionalValues(values[0], values[1]) < 0 ? values[1] : values[0];
      return compareConditionalValues(raised, values[2]) > 0 ? values[2] : raised;
    }
    case "CONCAT":
      return values.some((value) => value === null || value === undefined) ? null : values.map(String).join("");
    case "TO_TEXT":
      if (values.length < 1 || values.length > 2) throw badRequest("ES|QL TO_TEXT requires one or two arguments");
      return values[0] == null ? null : Array.isArray(values[0])
        ? values[0].map((value) => value == null ? null : String(value))
        : String(values[0]);
    case "LOWER":
    case "TO_LOWER": return values[0] == null ? null : String(values[0]).toLowerCase();
    case "UPPER":
    case "TO_UPPER": return values[0] == null ? null : String(values[0]).toUpperCase();
    case "TRIM": return values[0] == null ? null : String(values[0]).trim();
    case "LTRIM": return values[0] == null ? null : String(values[0]).trimStart();
    case "RTRIM": return values[0] == null ? null : String(values[0]).trimEnd();
    case "LENGTH":
    case "STRLEN": return values[0] == null ? null : Array.from(String(values[0])).length;
    case "BYTE_LENGTH": return values[0] == null ? null : Buffer.byteLength(String(values[0]), "utf8");
    case "BIT_LENGTH": return values[0] == null ? null : Buffer.byteLength(String(values[0]), "utf8") * 8;
    case "LEFT": {
      if (values[0] == null || values[1] == null) return null;
      return Array.from(String(values[0])).slice(0, Math.max(0, Math.trunc(Number(values[1])))).join("");
    }
    case "RIGHT": {
      if (values[0] == null || values[1] == null) return null;
      const characters = Array.from(String(values[0]));
      return characters.slice(Math.max(characters.length - Math.trunc(Number(values[1])), 0)).join("");
    }
    case "SUBSTRING": {
      if (values[0] == null || values[1] == null) return null;
      if (values.length > 2 && values[2] == null) return null;
      const characters = Array.from(String(values[0]));
      const start = stringIndexStart(characters.length, Number(values[1]));
      const length = values[2] == null ? characters.length : Math.trunc(Number(values[2]));
      if (length < 0) throw badRequest(`ES|QL SUBSTRING length cannot be negative, found [${length}]`);
      return characters.slice(start, start + length).join("");
    }
    case "LOCATE": {
      if (values[0] == null || values[1] == null || (values.length > 2 && values[2] == null)) return null;
      const characters = Array.from(String(values[0]));
      const start = stringIndexStart(characters.length, Number(values[2] ?? 0));
      const offset = characters.slice(start).join("").indexOf(String(values[1]));
      return offset < 0 ? 0 : start + Array.from(characters.slice(start).join("").slice(0, offset)).length + 1;
    }
    case "REVERSE": return values[0] == null ? null : Array.from(String(values[0])).reverse().join("");
    case "REPEAT": {
      if (values[0] == null || values[1] == null) return null;
      const count = Math.trunc(Number(values[1]));
      if (count < 0) throw badRequest(`ES|QL REPEAT number cannot be negative, found [${count}]`);
      if (!Number.isSafeInteger(count) || Buffer.byteLength(String(values[0]), "utf8") * count > 1_048_576) {
        throw badRequest("ES|QL REPEAT cannot create strings longer than [1048576] bytes");
      }
      return String(values[0]).repeat(count);
    }
    case "SPACE": {
      if (values[0] == null) return null;
      const count = Math.trunc(Number(values[0]));
      if (count < 0) throw badRequest(`ES|QL SPACE number cannot be negative, found [${count}]`);
      if (!Number.isSafeInteger(count) || count > 1_048_576) {
        throw badRequest("ES|QL SPACE cannot create strings longer than [1048576] bytes");
      }
      return " ".repeat(count);
    }
    case "SPLIT": {
      if (values[0] == null || values[1] == null) return null;
      const delimiter = String(values[1]);
      if (Buffer.byteLength(delimiter, "utf8") !== 1) throw badRequest("ES|QL SPLIT delimiter must be single byte");
      return String(values[0]).split(delimiter);
    }
    case "FIELD_EXTRACT": {
      if (values[0] == null || values[1] == null) return null;
      let root = values[0];
      if (typeof root === "string") {
        try {
          root = JSON.parse(root);
        } catch {
          return null;
        }
      }
      return extractFlattenedField(root, String(values[1]));
    }
    case "JSON_EXTRACT": {
      if (values[0] == null || values[1] == null) return null;
      let root = values[0];
      if (typeof root === "string") {
        try {
          root = JSON.parse(root);
        } catch {
          return null;
        }
      }
      const tokens = jsonPathTokens(String(values[1]));
      if (!tokens) return null;
      const value = jsonExtractValue(root, tokens);
      if (value == null) return null;
      return typeof value === "string" ? value : typeof value === "number" || typeof value === "boolean" ? String(value) : stringifyJsonWithBigInts(value);
    }
    case "JSON_STRING": {
      if (values.length < 2 || values.length % 2 !== 0) return null;
      const object: Record<string, unknown> = Object.create(null);
      for (let position = 0; position < values.length; position += 2) {
        const key = values[position];
        if (key == null) return null;
        if (typeof key !== "string") throw badRequest("ES|QL JSON_STRING keys must be strings");
        const value = values[position + 1];
        const render = (item: unknown): unknown => item == null ? null
          : typeof item === "number" || typeof item === "boolean" ? item : String(item);
        object[key] = Array.isArray(value) ? value.flat(Infinity).map(render) : render(value);
      }
      return JSON.stringify(object);
    }
    case "HASH": {
      if (values[0] == null || values[1] == null) return null;
      const requested = String(values[0]).toLowerCase().replace(/[-_]/g, "");
      const algorithm = requested === "sha" ? "sha1" : requested;
      if (!["md5", "sha1", "sha224", "sha256", "sha384", "sha512"].includes(algorithm)) return null;
      try {
        return createHash(algorithm).update(String(values[1]), "utf8").digest("hex");
      } catch {
        return null;
      }
    }
    case "REPLACE": {
      if (values[0] == null || values[1] == null || values[2] == null) return null;
      try {
        const replaced = String(values[0]).replace(compileSafeRegex(String(values[1]), "gu"), String(values[2]));
        return Buffer.byteLength(replaced, "utf8") > 1_048_576 ? null : replaced;
      } catch {
        return null;
      }
    }
    case "TO_BASE64": return values[0] == null ? null : Buffer.from(String(values[0]), "utf8").toString("base64");
    case "FROM_BASE64": {
      if (values[0] == null) return null;
      const encoded = String(values[0]);
      const decoded = Buffer.from(encoded, "base64");
      if (!/^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=|[A-Za-z0-9+/]{2,3})?$/.test(encoded)
        || decoded.toString("base64").replace(/=+$/, "") !== encoded.replace(/=+$/, "")) {
        return null;
      }
      try {
        return utf8Decoder.decode(decoded);
      } catch {
        return null;
      }
    }
    case "URL_DECODE": {
      if (values[0] == null) return null;
      try {
        return decodeURIComponent(String(values[0]).replace(/\+/g, " "));
      } catch {
        return null;
      }
    }
    case "URL_ENCODE":
    case "URL_ENCODE_COMPONENT": {
      if (values[0] == null) return null;
      const encoded = encodeURIComponent(String(values[0])).replace(/[!'()*]/g, (character) => `%${character.charCodeAt(0).toString(16).toUpperCase()}`);
      return upper === "URL_ENCODE" ? encoded.replace(/%20/g, "+") : encoded;
    }
    case "MD5":
    case "SHA1":
    case "SHA256": {
      if (values[0] == null) return null;
      const algorithm = upper === "MD5" ? "md5" : upper === "SHA1" ? "sha1" : "sha256";
      return createHash(algorithm).update(String(values[0]), "utf8").digest("hex");
    }
    case "ABS": return values[0] == null ? null : Math.abs(Number(values[0]));
    case "ACOS": return values[0] == null ? null : finiteMathResult(Math.acos(Number(values[0])));
    case "ACOSH": return values[0] == null ? null : finiteMathResult(Math.acosh(Number(values[0])));
    case "ASIN": return values[0] == null ? null : finiteMathResult(Math.asin(Number(values[0])));
    case "ASINH": return values[0] == null ? null : finiteMathResult(Math.asinh(Number(values[0])));
    case "ATAN": return values[0] == null ? null : finiteMathResult(Math.atan(Number(values[0])));
    case "ATAN2": return values[0] == null || values[1] == null ? null : finiteMathResult(Math.atan2(Number(values[0]), Number(values[1])));
    case "ATANH": return values[0] == null ? null : finiteMathResult(Math.atanh(Number(values[0])));
    case "CBRT": return values[0] == null ? null : finiteMathResult(Math.cbrt(Number(values[0])));
    case "ROUND": return roundNumber(values[0], values.length > 1 ? values[1] : 0);
    case "FLOOR": return values[0] == null ? null : Math.floor(Number(values[0]));
    case "CEIL":
    case "CEILING": return values[0] == null ? null : Math.ceil(Number(values[0]));
    case "SQRT": return values[0] == null ? null : Math.sqrt(Number(values[0]));
    case "POW":
    case "POWER": return values.some((value) => value == null) ? null : Number(values[0]) ** Number(values[1]);
    case "COPY_SIGN": {
      if (values[0] == null || values[1] == null) return null;
      const magnitude = Math.abs(Number(values[0]));
      const sign = Number(values[1]);
      return sign < 0 || Object.is(sign, -0) ? -magnitude : magnitude;
    }
    case "COS": return values[0] == null ? null : finiteMathResult(Math.cos(Number(values[0])));
    case "COSH": return values[0] == null ? null : finiteMathResult(Math.cosh(Number(values[0])));
    case "E": return Math.E;
    case "EXP": return values[0] == null ? null : finiteMathResult(Math.exp(Number(values[0])));
    case "HYPOT": return values[0] == null || values[1] == null ? null : finiteMathResult(Math.hypot(Number(values[0]), Number(values[1])));
    case "LOG": {
      if (values.some((value) => value == null)) return null;
      const number = Number(values.length > 1 ? values[1] : values[0]);
      if (values.length === 1) return number <= 0 ? null : finiteMathResult(Math.log(number));
      const base = Number(values[0]);
      if (base <= 0 || number <= 0 || base === 1) return null;
      return finiteMathResult(Math.log10(number) / Math.log10(base));
    }
    case "LOG10": return values[0] == null || Number(values[0]) <= 0 ? null : finiteMathResult(Math.log10(Number(values[0])));
    case "PI": return Math.PI;
    case "ROUND_TO": return roundTo(values[0], values.slice(1));
    case "SCALB": return values[0] == null || values[1] == null ? null : scalb(Number(values[0]), Number(values[1]));
    case "SIGNUM": return values[0] == null ? null : Math.sign(Number(values[0]));
    case "SIN": return values[0] == null ? null : finiteMathResult(Math.sin(Number(values[0])));
    case "SINH": return values[0] == null ? null : finiteMathResult(Math.sinh(Number(values[0])));
    case "TAN": return values[0] == null ? null : finiteMathResult(Math.tan(Number(values[0])));
    case "TANH": return values[0] == null ? null : finiteMathResult(Math.tanh(Number(values[0])));
    case "TAU": return 2 * Math.PI;
    case "TO_DEGREES":
    case "TO_RADIANS": {
      const convert = (value: unknown): number | null => {
        if (value == null) return null;
        const number = Number(value);
        return finiteMathResult(upper === "TO_DEGREES" ? number * (180 / Math.PI) : number * (Math.PI / 180));
      };
      return Array.isArray(values[0]) ? values[0].map(convert) : convert(values[0]);
    }
    case "TO_STRING": return values[0] == null ? null : String(values[0]);
    case "TO_INTEGER": return values[0] == null || !Number.isFinite(Number(values[0])) ? null : Math.trunc(Number(values[0]));
    case "TO_LONG": return esqlLongValue(values[0]);
    case "TO_DOUBLE":
    case "TO_FLOAT": return values[0] == null || !Number.isFinite(Number(values[0])) ? null : Number(values[0]);
    case "TO_COUNTER":
    case "TO_GAUGE": return values[0] ?? null;
    case "TO_TDIGEST": return toEsqlTDigest(values[0]);
    case "TO_EXPONENTIAL_HISTOGRAM": return toEsqlExponentialHistogram(values[0]);
    case "TO_UNSIGNED_LONG":
    case "TO_ULONG":
    case "TO_UL": return toEsqlUnsignedLong(values[0]);
    case "TO_AGGREGATE_METRIC_DOUBLE": return toEsqlAggregateMetricDouble(values[0]);
    case "TO_DENSE_VECTOR": return castValue(values[0], "dense_vector");
    case "TO_BOOLEAN": return castValue(values[0], "boolean");
    case "TO_DATETIME":
    case "TO_DATE": return castValue(values[0], "date");
    case "TO_DATE_NANOS": {
      return toDateNanosValue(values[0], "UTC");
    }
    case "TO_DATEPERIOD": return parseEsqlTimeSpan(values[0], "date_period");
    case "TO_TIMEDURATION": return parseEsqlTimeSpan(values[0], "time_duration");
    case "TO_DATE_RANGE":
    case "TO_DATERANGE": return rangeValue(values[0], "date_range");
    case "TO_DOUBLE_RANGE":
    case "TO_DOUBLERANGE": return rangeValue(values[0], "double_range");
    case "TO_RANGE": {
      if (values[0] == null || values[1] == null) return null;
      if (typeof values[0] === "number" && typeof values[1] === "number") {
        const from = values[0];
        const to = values[1];
        return !Number.isNaN(from) && !Number.isNaN(to) && from < to ? { __esqlRange: true, type: "double_range", from, to } : null;
      }
      const from = parseRangeDate(values[0]);
      const to = parseRangeDate(values[1]);
      return from !== null && to !== null && from < to ? { __esqlRange: true, type: "date_range", from, to } : null;
    }
    case "RANGE_MIN":
    case "RANGE_MAX": {
      if (values[0] == null) return null;
      const range = asEsqlRange(values[0]);
      if (!range) return null;
      const bound = upper === "RANGE_MIN" ? range.from : range.to;
      return range.type === "date_range" ? dateRangeResultBound(bound) : bound;
    }
    case "RANGE_WITHIN":
    case "RANGE_CONTAINS": {
      if (values[0] == null || values[1] == null) return null;
      const container = upper === "RANGE_WITHIN" ? asEsqlRange(values[1]) : asEsqlRange(values[0]);
      if (!container) return null;
      const candidate = upper === "RANGE_WITHIN" ? values[0] : values[1];
      const candidateRange = asEsqlRange(candidate);
      if (candidateRange) {
        if (candidateRange.type !== container.type) return null;
        return candidateRange.from >= container.from && candidateRange.to <= container.to;
      }
      const point = rangePoint(candidate, container.type);
      return point === null ? null : point >= container.from && point < container.to;
    }
    case "RANGE_INTERSECTS": {
      if (values[0] == null || values[1] == null) return null;
      const leftRange = asEsqlRange(values[0]);
      const rightRange = asEsqlRange(values[1]);
      const type = leftRange?.type ?? rightRange?.type ?? esqlScalarRangeType(values[0]) ?? esqlScalarRangeType(values[1]);
      if (!type) return null;
      if ((leftRange && leftRange.type !== type) || (rightRange && rightRange.type !== type)) return null;
      const leftPoint = leftRange ? null : rangePoint(values[0], type);
      const rightPoint = rightRange ? null : rangePoint(values[1], type);
      if (!leftRange && leftPoint === null || !rightRange && rightPoint === null) return null;
      if (leftRange && rightRange) return leftRange.from < rightRange.to && rightRange.from < leftRange.to;
      if (leftRange) return rightPoint! >= leftRange.from && rightPoint! < leftRange.to;
      if (rightRange) return leftPoint! >= rightRange.from && leftPoint! < rightRange.to;
      return leftPoint === rightPoint;
    }
    case "ST_X":
    case "ST_Y": {
      if (values[0] == null) return null;
      const point = spatialType === "cartesian_point"
        ? esqlCartesianPoints(values[0])[0]
        : parseGeoPoints(values[0], { ignoreMalformed: true })[0];
      const quantized = point ? esqlQuantizeSpatialPoint(point, spatialType === "cartesian_point") : undefined;
      return quantized ? upper === "ST_X" ? quantized.lon : quantized.lat : null;
    }
    case "ST_SIMPLIFY":
    case "ST_SIMPLIFYPRESERVETOPOLOGY": {
      if (values.length !== 2) throw badRequest(`ES|QL ${upper} requires a geometry and a tolerance`);
      if (values[0] == null || values[1] == null) return null;
      if (typeof values[1] !== "number") {
        throw badRequest(`ES|QL tolerance for ${upper.toLowerCase()} must be an integer or floating-point number`);
      }
      if (values[1] < 0) throw badRequest("ES|QL tolerance must not be negative");
      try {
        const geometry = esqlSpatialGeometry(values[0], spatialType, !spatialInputIsConstant);
        if (!geometry) return null;
        const simplified = upper === "ST_SIMPLIFY"
          ? simplifyGeoShape(geometry, values[1])
          : simplifyGeoShapePreserveTopology(geometry, values[1]);
        return esqlGeometryToGeoJson(simplified);
      } catch (error) {
        if (error instanceof ApiError) throw error;
        return null;
      }
    }
    case "ST_BUFFER": {
      if (values.length < 2 || values.length > 3) throw badRequest("ES|QL ST_BUFFER requires a geometry, a distance, and optional options");
      if (values[0] == null || values[1] == null) return null;
      if (typeof values[1] !== "number") throw badRequest("ES|QL ST_BUFFER distance must be numeric");
      try {
        const geometry = esqlSpatialGeometry(values[0], spatialType, !spatialInputIsConstant);
        if (!geometry) return null;
        const options = values[2] == null ? {} : values[2] as GeoShapeBufferOptions;
        return esqlGeometryToGeoJson(bufferGeoShape(geometry, values[1], options));
      } catch (error) {
        if (error instanceof ApiError) throw error;
        return null;
      }
    }
    case "ST_ISEMPTY": {
      if (values[0] == null) return null;
      try {
        const geometry = esqlSpatialGeometry(values[0], spatialType);
        return geometry === null ? null : geoShapeIsEmpty(geometry);
      } catch {
        return null;
      }
    }
    case "ST_UNION":
    case "ST_INTERSECTION":
    case "ST_DIFFERENCE":
    case "ST_SYMDIFFERENCE": {
      if (values.length !== 2) throw badRequest(`ES|QL ${upper} requires two geometry arguments`);
      if (values[0] == null || values[1] == null) return null;
      try {
        const left = esqlSpatialGeometry(values[0], spatialType, !spatialInputIsConstant);
        const right = esqlSpatialGeometry(values[1], rightSpatialType ?? spatialType, !spatialRightInputIsConstant);
        if (!left || !right) return null;
        const operation: GeoShapeOverlayOperation = upper === "ST_UNION" ? "union"
          : upper === "ST_INTERSECTION" ? "intersection"
            : upper === "ST_DIFFERENCE" ? "difference" : "symDifference";
        return esqlGeometryToGeoJson(overlayGeoShapes(left, right, operation));
      } catch (error) {
        if (error instanceof ApiError) throw error;
        return null;
      }
    }
    case "ST_DISTANCE": {
      if (values[0] == null || values[1] == null) return null;
      const cartesian = spatialType === "cartesian_point";
      const left = cartesian ? esqlCartesianPoints(values[0])
        : parseGeoPoints(values[0], { ignoreMalformed: true });
      const right = cartesian ? esqlCartesianPoints(values[1])
        : parseGeoPoints(values[1], { ignoreMalformed: true });
      return esqlSpatialDistance(left, right, cartesian);
    }
    case "ST_GEOHASH":
    case "ST_GEOTILE":
    case "ST_GEOHEX": {
      if (values[0] == null || values[1] == null || values.length > 2 && values[2] == null) return null;
      const gridType = upper === "ST_GEOHASH" ? "geohash" : upper === "ST_GEOTILE" ? "geotile" : "geohex";
      const precision = Number(values[1]);
      try {
        validateEsqlSpatialGridPrecision(gridType, precision);
        const bounds = values[2] === undefined ? undefined : parseGeoShape(values[2]);
        if (spatialType === "geo_point") {
          const points = parseGeoPoints(values[0], { ignoreMalformed: true });
          if (points.length === 0) return null;
          const grids: bigint[] = [];
          for (const point of points) {
            const quantized = esqlQuantizeSpatialPoint(point, false);
            const value = encodeEsqlSpatialGridPoint(quantized, gridType, precision);
            if (!bounds || esqlSpatialGridCells({ type: "Point", coordinates: quantized }, gridType, precision, bounds).values.length > 0) {
              grids.push(value);
            }
          }
          return grids.length === 0 ? null : grids.length === 1 ? grids[0] : grids;
        }
        const geometry = esqlQuantizeGeometry(parseGeoShape(values[0]), false);
        const points = geometry.type === "Point"
          ? geometry.coordinates ? [geometry.coordinates] : []
          : undefined;
        if (points) {
          if (points.length === 0) return null;
          const value = encodeEsqlSpatialGridPoint(points[0]!, gridType, precision);
          return !bounds || esqlSpatialGridCells(geometry, gridType, precision, bounds).values.length > 0 ? value : null;
        }
        const result = esqlSpatialGridCells(geometry, gridType, precision, bounds);
        if (result.truncated) spatialGridWarnings?.add(`${upper} generated more than 10000 grid cells`);
        return result.values.length === 0 ? null : result.values.length === 1 ? result.values[0] : result.values;
      } catch (error) {
        if (error instanceof ApiError) throw error;
        return null;
      }
    }
    case "ST_INTERSECTS":
    case "ST_DISJOINT":
    case "ST_CONTAINS":
    case "ST_WITHIN": {
      if (values[0] == null || values[1] == null) return null;
      const leftIsGrid = spatialType === "geohash" || spatialType === "geotile" || spatialType === "geohex";
      const rightIsGrid = rightSpatialType === "geohash" || rightSpatialType === "geotile" || rightSpatialType === "geohex";
      if (leftIsGrid || rightIsGrid) {
        if (upper !== "ST_INTERSECTS" && upper !== "ST_DISJOINT") {
          throw badRequest(`ES|QL ${upper} does not support geo-grid values`);
        }
        const gridType = (leftIsGrid ? spatialType : rightSpatialType) as EsqlSpatialGridType;
        const pointValue = leftIsGrid ? values[1] : values[0];
        const gridValue = leftIsGrid ? values[0] : values[1];
        const points = parseGeoPoints(pointValue, { ignoreMalformed: true });
          const grids = (Array.isArray(gridValue) ? gridValue.flat(Infinity) : [gridValue]).filter((value) => value !== null && value !== undefined);
        if (points.length === 0 || grids.length === 0) return null;
        const intersects = points.some((point) => {
          const quantized = esqlQuantizeSpatialPoint(point, false);
          return grids.some((grid) => esqlSpatialGridPointMatches(quantized, grid, gridType));
        });
        return upper === "ST_INTERSECTS" ? intersects : !intersects;
      }
      try {
        const left = esqlSpatialGeometry(values[0], spatialType);
        const right = esqlSpatialGeometry(values[1], rightSpatialType ?? spatialType);
        if (!left || !right) return null;
        const relation: GeoShapeRelation = upper === "ST_INTERSECTS" ? "intersects"
          : upper === "ST_DISJOINT" ? "disjoint"
            : upper === "ST_CONTAINS" ? "contains" : "within";
        return matchesGeoShapeRelation(left, right, relation);
      } catch {
        return null;
      }
    }
    case "ST_GEOMETRYTYPE": {
      if (values[0] == null) return null;
      if (spatialType === "geo_point") return parseGeoPoints(values[0], { ignoreMalformed: true }).length > 0 ? "ST_Point" : null;
      if (spatialType === "cartesian_point") return esqlCartesianPoints(values[0]).length > 0 ? "ST_Point" : null;
      try {
        return esqlGeometryTypeName(spatialType?.startsWith("cartesian_") ? parseCartesianShape(values[0]) : parseGeoShape(values[0]));
      } catch {
        return null;
      }
    }
    case "ST_DIMENSION": {
      if (values[0] == null) return null;
      if (spatialType === "geo_point") return parseGeoPoints(values[0], { ignoreMalformed: true }).length > 0 ? 0 : null;
      if (spatialType === "cartesian_point") return esqlCartesianPoints(values[0]).length > 0 ? 0 : null;
      try {
        const geometry = spatialType?.startsWith("cartesian_") ? parseCartesianShape(values[0]) : parseGeoShape(values[0]);
        return esqlGeometryDimension(geometry);
      } catch {
        return null;
      }
    }
    case "ST_NPOINTS": {
      if (values[0] == null) return null;
      if (spatialType === "geo_point") return parseGeoPoints(values[0], { ignoreMalformed: true }).length || null;
      if (spatialType === "cartesian_point") return esqlCartesianPoints(values[0]).length || null;
      try {
        const geometry = spatialType?.startsWith("cartesian_") ? parseCartesianShape(values[0]) : parseGeoShape(values[0]);
        return esqlGeometryPoints(geometry).length;
      } catch {
        return null;
      }
    }
    case "ST_ENVELOPE": {
      const bounds = esqlSpatialBounds(values[0], spatialType);
      return bounds ? esqlSpatialEnvelope(bounds) : null;
    }
    case "ST_XMIN":
    case "ST_XMAX":
    case "ST_YMIN":
    case "ST_YMAX": {
      const bounds = esqlSpatialBounds(values[0], spatialType);
      if (!bounds) return null;
      if (upper === "ST_XMIN") return bounds.minX;
      if (upper === "ST_XMAX") return bounds.maxX;
      if (upper === "ST_YMIN") return bounds.minY;
      return bounds.maxY;
    }
    case "TO_IP": {
      if (values[0] == null) return null;
      if (typeof values[0] !== "string") throw badRequest("ES|QL TO_IP value must be a string");
      return canonicalIp(values[0]) ?? null;
    }
    case "IP_PREFIX": return ipPrefix(values[0], values[1], values[2]);
    case "CIDR_MATCH": {
      if (values.some((value) => value === null || value === undefined)) return null;
      if (typeof values[0] !== "string") throw badRequest("ES|QL CIDR_MATCH address must be an IP value");
      if (values.slice(1).some((value) => typeof value !== "string")) throw badRequest("ES|QL CIDR_MATCH blocks must be strings");
      if (!ipToBigInt(values[0])) return null;
      return values.slice(1).some((block) => cidrContains(values[0] as string, block as string));
    }
    case "STARTS_WITH": return values[0] == null || values[1] == null ? null : String(values[0]).startsWith(String(values[1]));
    case "ENDS_WITH": return values[0] == null || values[1] == null ? null : String(values[0]).endsWith(String(values[1]));
    case "CONTAINS":
    case "STRING_CONTAINS": return values[0] == null || values[1] == null ? null : String(values[0]).includes(String(values[1]));
    case "ARRAY_CONTAINS": return !Array.isArray(values[0]) || values[1] == null
      ? false
      : values[0].some((entry) => compare(entry, values[1]) === 0);
    case "MATCH": {
      if (values[0] == null || values[1] == null) return false;
      const text = String(values[0]).toLocaleLowerCase();
      const terms = String(values[1]).toLocaleLowerCase().split(/\s+/).filter(Boolean);
      return terms.some((term) => text.includes(term));
    }
    case "MATCH_PHRASE": return values[0] == null || values[1] == null ? false
      : String(values[0]).toLocaleLowerCase().includes(String(values[1]).toLocaleLowerCase());
    case "NOW": return new Date();
    case "DATE_TRUNC": {
      let span = parseEsqlTimeSpan(values[0]);
      let dateInput = values[1];
      if (!span) {
        const unitFirst = typeof values[0] === "string";
        span = parseEsqlTimeSpan(`${unitFirst ? 1 : String(values[0])} ${String(values[unitFirst ? 0 : 1])}`);
        dateInput = values[unitFirst ? 1 : 2];
      }
      if (!span || span.count < 1) throw badRequest("ES|QL DATE_TRUNC requires a positive supported interval");
      const date = dateValue(dateInput);
      if (!date) return null;
      return new Date(dateBucketStart(date.getTime(), span, "UTC")).toISOString();
    }
    case "DATE_EXTRACT": {
      const unit = String(values[0] ?? "").toLowerCase();
      const date = dateValue(values[1]);
      if (!date) return null;
      const units: Record<string, number> = {
        year: date.getUTCFullYear(), years: date.getUTCFullYear(), year_of_era: date.getUTCFullYear(),
        quarter: Math.floor(date.getUTCMonth() / 3) + 1, quarter_of_year: Math.floor(date.getUTCMonth() / 3) + 1,
        month: date.getUTCMonth() + 1, months: date.getUTCMonth() + 1, month_of_year: date.getUTCMonth() + 1,
        day: date.getUTCDate(), days: date.getUTCDate(), day_of_month: date.getUTCDate(),
        hour: date.getUTCHours(), hours: date.getUTCHours(), hour_of_day: date.getUTCHours(),
        minute: date.getUTCMinutes(), minutes: date.getUTCMinutes(), minute_of_hour: date.getUTCMinutes(),
        second: date.getUTCSeconds(), seconds: date.getUTCSeconds(), second_of_minute: date.getUTCSeconds(),
        millisecond_of_second: date.getUTCMilliseconds(),
        day_of_week: (date.getUTCDay() + 6) % 7 + 1,
        day_of_year: Math.floor((date.getTime() - Date.UTC(date.getUTCFullYear(), 0, 1)) / 86_400_000) + 1,
      };
      return units[unit] ?? null;
    }
    case "DATE_DIFF": return dateDiff(values[0], values[1], values[2]);
    case "DATE_FORMAT": {
      const pattern = values.length > 1 ? values[0] : null;
      const date = dateValue(values[values.length - 1]);
      if (!date || pattern === null && values.length > 1) return null;
      return formatJavaDate(date, pattern);
    }
    case "DATE_PARSE": {
      const secondIsOptions = values.length === 2 && values[1] !== null && typeof values[1] === "object" && !Array.isArray(values[1]);
      const pattern = values.length === 1 || secondIsOptions ? null : values[0];
      const dateText = String(values[values.length === 1 || secondIsOptions ? 0 : 1] ?? "");
      const options = secondIsOptions ? values[1] : values.length === 3 ? values[2] : undefined;
      if (!dateText || pattern === null && values.length > 1 && !secondIsOptions) return null;
      return parseJavaDate(dateText, pattern, options)?.toISOString() ?? null;
    }
    case "DAY": return dateValue(values[0])?.getUTCDate() ?? null;
    case "HOUR": return dateValue(values[0])?.getUTCHours() ?? null;
    case "MONTH": {
      const date = dateValue(values[0]);
      return date ? date.getUTCMonth() + 1 : null;
    }
    case "YEAR": return dateValue(values[0])?.getUTCFullYear() ?? null;
    case "DAY_NAME": {
      const date = dateValue(values[0]);
      return date ? new Intl.DateTimeFormat("en-US", { weekday: "long", timeZone: "UTC" }).format(date) : null;
    }
    case "MONTH_NAME": {
      const date = dateValue(values[0]);
      return date ? new Intl.DateTimeFormat("en-US", { month: "long", timeZone: "UTC" }).format(date) : null;
    }
    default:
      throw badRequest(`ES|QL function [${name}] is not supported`);
  }
}

interface ExpressionEvaluationOptions {
  eql?: boolean;
  eqlDateFields?: ReadonlySet<string>;
  caseSensitive?: boolean;
  queryNow?: number;
  timeZone?: string;
  timestampType?: string;
  columns?: EsqlColumn[];
  bucketSpecs?: Map<Expr, EsqlBucketSpec>;
  subqueryResults?: Map<string, EsqlSubqueryResult>;
  fullTextMatcher?: (name: "MATCH" | "QSTR" | "KQL", args: unknown[], row: Record<string, unknown>, expression?: Expr) => boolean;
  fullTextScorer?: (expression: Expr, row: Record<string, unknown>) => number;
  spatialShapeLicenseAllowed?: boolean;
  spatialGridWarnings?: Set<string>;
  topSnippetsSettingsForRow?: (row: Record<string, unknown>) => Record<string, unknown>;
}

interface EsqlBucketSpec {
  fieldType: string;
  interval: number | EsqlTimeSpan;
  from?: number | bigint;
  to?: number | bigint;
  includeEmptyBuckets: boolean;
}

function evaluationOptions(state: ExpressionParseState, columns?: EsqlColumn[]): ExpressionEvaluationOptions {
  const timestampType = columns?.find((column) => column.name === "@timestamp")?.type ?? state.timestampType;
  return {
    ...(state.queryNow === undefined ? {} : { queryNow: state.queryNow }),
    ...(state.timeZone === undefined ? {} : { timeZone: state.timeZone }),
    ...(timestampType === undefined ? {} : { timestampType }),
    ...(columns === undefined ? {} : { columns }),
    ...(state.subqueryResults === undefined ? {} : { subqueryResults: state.subqueryResults }),
    ...(state.fullTextMatcher === undefined ? {} : { fullTextMatcher: state.fullTextMatcher }),
    ...(state.fullTextScorer === undefined ? {} : { fullTextScorer: state.fullTextScorer }),
    ...(state.spatialShapeLicenseAllowed === undefined ? {} : { spatialShapeLicenseAllowed: state.spatialShapeLicenseAllowed }),
    ...(state.spatialGridWarnings === undefined ? {} : { spatialGridWarnings: state.spatialGridWarnings }),
    ...(state.topSnippetsSettingsForRow === undefined ? {} : { topSnippetsSettingsForRow: state.topSnippetsSettingsForRow }),
  };
}

const esqlMatchOptions = new Set([
  "analyzer", "auto_generate_synonyms_phrase_query", "fuzziness", "boost", "fuzzy_transpositions", "fuzzy_rewrite",
  "lenient", "max_expansions", "minimum_should_match", "operator", "prefix_length", "zero_terms_query",
]);

function validateEsqlMatchOptions(options: Record<string, unknown>): void {
  const unsupported = Object.keys(options).find((option) => !esqlMatchOptions.has(option));
  if (unsupported) throw badRequest(`ES|QL MATCH does not support option [${unsupported}]`);

  for (const option of ["auto_generate_synonyms_phrase_query", "fuzzy_transpositions", "lenient"]) {
    if (options[option] !== undefined && typeof options[option] !== "boolean") {
      throw badRequest(`ES|QL MATCH [${option}] must be a boolean`);
    }
  }
  for (const option of ["analyzer", "fuzziness", "fuzzy_rewrite"]) {
    const value = options[option];
    if (value !== undefined && typeof value !== "string" && !(option === "fuzziness" && typeof value === "number")) {
      throw badRequest(`ES|QL MATCH [${option}] must be a keyword`);
    }
  }
  if (options.analyzer === "") throw badRequest("ES|QL MATCH [analyzer] must be a non-empty keyword");
  if (options.boost !== undefined && (typeof options.boost !== "number" || !Number.isFinite(options.boost) || options.boost < 0)) {
    throw badRequest("ES|QL MATCH [boost] must be a non-negative number");
  }
  for (const option of ["max_expansions", "prefix_length"]) {
    const value = options[option];
    if (value !== undefined && (typeof value !== "number" || !Number.isSafeInteger(value) || value < (option === "max_expansions" ? 1 : 0))) {
      throw badRequest(`ES|QL MATCH [${option}] must be a ${option === "max_expansions" ? "positive" : "non-negative"} integer`);
    }
  }
  const minimumShouldMatch = options.minimum_should_match;
  if (minimumShouldMatch !== undefined && typeof minimumShouldMatch !== "number" && typeof minimumShouldMatch !== "string") {
    throw badRequest("ES|QL MATCH [minimum_should_match] must be an integer or keyword");
  }
  if (typeof minimumShouldMatch === "number" && !Number.isSafeInteger(minimumShouldMatch)) {
    throw badRequest("ES|QL MATCH [minimum_should_match] must be an integer or keyword");
  }
  if (options.operator !== undefined && (typeof options.operator !== "string" || !["AND", "OR"].includes(options.operator.toUpperCase()))) {
    throw badRequest("ES|QL MATCH [operator] must be [AND] or [OR]");
  }
  if (options.zero_terms_query !== undefined
    && (typeof options.zero_terms_query !== "string" || !["ALL", "NONE"].includes(options.zero_terms_query.toUpperCase()))) {
    throw badRequest("ES|QL MATCH [zero_terms_query] must be [all] or [none]");
  }
}

function validateMatchCall(expression: Extract<Expr, { kind: "call" }>): void {
  if (expression.name.toUpperCase() !== "MATCH") return;
  if (expression.args.length < 2 || expression.args.length > 3) {
    throw badRequest("ES|QL MATCH requires a field, query, and optional options");
  }
  if (!isConstantExpression(expression.args[1]!)) throw badRequest("ES|QL MATCH query must be constant");
  const optionsExpression = expression.args[2];
  if (optionsExpression === undefined) return;
  if (optionsExpression.kind !== "map") throw badRequest("ES|QL MATCH options must be a constant object");
  const options: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
  for (const entry of optionsExpression.entries) {
    const value = constantExpressionValue(entry.value);
    if (!value.constant) throw badRequest(`ES|QL MATCH option [${entry.key}] must be constant`);
    options[entry.key] = value.value;
  }
  validateEsqlMatchOptions(options);
}

function matchExpressionAnalyzer(expression: Expr | undefined, state?: ExpressionParseState): string | undefined {
  if (expression?.kind === "field") return state?.runtimeTextAnalyzers?.get(expression.name);
  if (expression?.kind !== "call" || expression.name.toUpperCase() !== "TO_TEXT") return undefined;
  const options = expression.args[1];
  if (options?.kind !== "map") return undefined;
  const analyzer = options.entries.find(({ key }) => key === "analyzer");
  if (!analyzer) return undefined;
  const value = constantExpressionValue(analyzer.value);
  return value.constant && typeof value.value === "string" ? value.value : undefined;
}

function trackComputedTextField(name: string, expression: Expr, type: string, state: ExpressionParseState): void {
  state.computedFields?.add(name);
  const analyzer = type === "text" ? matchExpressionAnalyzer(expression, state) : undefined;
  if (analyzer === undefined) state.runtimeTextAnalyzers?.delete(name);
  else state.runtimeTextAnalyzers?.set(name, analyzer);
}

function validateToTextCall(expression: Extract<Expr, { kind: "call" }>): void {
  if (expression.name.toUpperCase() !== "TO_TEXT") return;
  if (expression.args.length < 1 || expression.args.length > 2) throw badRequest("ES|QL TO_TEXT requires one or two arguments");
  const optionsExpression = expression.args[1];
  if (optionsExpression === undefined) return;
  if (optionsExpression.kind !== "map") throw badRequest("ES|QL TO_TEXT options must be a constant object");
  for (const entry of optionsExpression.entries) {
    if (entry.key !== "analyzer") throw badRequest(`ES|QL TO_TEXT does not support option [${entry.key}]`);
    const value = constantExpressionValue(entry.value);
    if (!value.constant || typeof value.value !== "string" || value.value.length === 0) {
      throw badRequest("ES|QL TO_TEXT [analyzer] must be a non-empty constant keyword");
    }
  }
}

function expressionValues(value: unknown): unknown[] {
  return Array.isArray(value) ? value.flatMap(expressionValues) : [value];
}

function eqlEqual(left: unknown, right: unknown, caseSensitive: boolean): boolean {
  return expressionValues(left).some((leftValue) => expressionValues(right).some((rightValue) => {
    const leftNull = leftValue === null || leftValue === undefined;
    const rightNull = rightValue === null || rightValue === undefined;
    if (leftNull || rightNull) return leftNull && rightNull;
    if (typeof leftValue !== typeof rightValue) return false;
    if (typeof leftValue === "string" && typeof rightValue === "string" && !caseSensitive) {
      return leftValue.toLocaleLowerCase() === rightValue.toLocaleLowerCase();
    }
    return compare(leftValue, rightValue) === 0;
  }));
}

function eqlPatternMatch(value: unknown, pattern: unknown, kind: "like" | "regex", caseSensitive: boolean): boolean {
  const text = String(value);
  const expression = kind === "like"
    ? regexForLike(caseSensitive ? String(pattern) : String(pattern).toLocaleLowerCase(), true)
    : caseSensitive ? compileQueryLuceneRegex(String(pattern))
      : compileSafeRegex("^(?:" + String(pattern) + ")$", "iu", "EQL regex pattern");
  return expression.test(kind === "like" && !caseSensitive ? text.toLocaleLowerCase() : text);
}

function ipToBigInt(address: string): { version: 4 | 6; value: bigint; bits: number } | undefined {
  const version = isIP(address);
  if (version === 4) {
    const value = address.split(".").reduce((result, part) => (result << 8n) | BigInt(Number(part)), 0n);
    return { version: 4, value, bits: 32 };
  }
  if (version !== 6) return undefined;
  let normalized = address.toLowerCase().split("%", 1)[0]!;
  if (normalized.includes(".")) {
    const lastColon = normalized.lastIndexOf(":");
    const ipv4 = ipToBigInt(normalized.slice(lastColon + 1));
    if (!ipv4 || ipv4.version !== 4) return undefined;
    normalized = normalized.slice(0, lastColon + 1)
      + ((ipv4.value >> 16n) & 0xffffn).toString(16) + ":"
      + (ipv4.value & 0xffffn).toString(16);
  }
  const halves = normalized.split("::");
  if (halves.length > 2) return undefined;
  const left = halves[0] ? halves[0]!.split(":") : [];
  const right = halves.length === 2 && halves[1] ? halves[1]!.split(":") : [];
  const missing = 8 - left.length - right.length;
  if ((halves.length === 1 && missing !== 0) || missing < 0) return undefined;
  const groups = [...left, ...Array(missing).fill("0"), ...right];
  const value = groups.reduce((result, group) => (result << 16n) | BigInt(parseInt(group, 16)), 0n);
  return { version: 6, value, bits: 128 };
}

function cidrContains(address: string, range: string): boolean {
  const parts = range.split("/");
  if (parts.length > 2) return false;
  const network = ipToBigInt(parts[0]!);
  const target = ipToBigInt(address);
  if (!network || !target || network.version !== target.version) return false;
  const prefix = parts[1] === undefined ? network.bits : Number(parts[1]);
  if (!Number.isInteger(prefix) || prefix < 0 || prefix > network.bits) return false;
  const mask = prefix === 0 ? 0n : ((1n << BigInt(prefix)) - 1n) << BigInt(network.bits - prefix);
  return (network.value & mask) === (target.value & mask);
}

function canonicalIp(address: string): string | undefined {
  const parsed = ipToBigInt(address);
  if (!parsed) return undefined;
  return canonicalIpValue(parsed.version, parsed.value);
}

function ipPrefix(address: unknown, ipv4Length: unknown, ipv6Length: unknown): string | null {
  if ([address, ipv4Length, ipv6Length].some((value) => value === null || value === undefined)) return null;
  if (typeof ipv4Length !== "number" || !Number.isInteger(ipv4Length) || ipv4Length < 0 || ipv4Length > 32) {
    throw badRequest(`ES|QL IP_PREFIX IPv4 prefix length must be an integer from 0 to 32, found [${ipv4Length}]`);
  }
  if (typeof ipv6Length !== "number" || !Number.isInteger(ipv6Length) || ipv6Length < 0 || ipv6Length > 128) {
    throw badRequest(`ES|QL IP_PREFIX IPv6 prefix length must be an integer from 0 to 128, found [${ipv6Length}]`);
  }
  if (typeof address !== "string") throw badRequest("ES|QL IP_PREFIX address must be an IP value");
  const parsed = ipToBigInt(address);
  if (!parsed) return null;
  const prefix = parsed.version === 4 ? ipv4Length : ipv6Length;
  const mask = prefix === 0 ? 0n : ((1n << BigInt(prefix)) - 1n) << BigInt(parsed.bits - prefix);
  return canonicalIpValue(parsed.version, parsed.value & mask);
}

function canonicalIpValue(version: 4 | 6, value: bigint): string {
  if (version === 4) return [24n, 16n, 8n, 0n].map((shift) => Number((value >> shift) & 0xffn)).join(".");
  const groups = Array.from({ length: 8 }, (_, index) => ((value >> BigInt((7 - index) * 16)) & 0xffffn).toString(16));
  let bestStart = -1;
  let bestLength = 0;
  for (let position = 0; position < groups.length;) {
    if (groups[position] !== "0") {
      position += 1;
      continue;
    }
    const start = position;
    while (groups[position] === "0") position += 1;
    const length = position - start;
    if (length > bestLength) {
      bestStart = start;
      bestLength = length;
    }
  }
  if (bestLength < 2) return groups.join(":");
  const left = groups.slice(0, bestStart).join(":");
  const right = groups.slice(bestStart + bestLength).join(":");
  return `${left}::${right}`;
}

function validateIpCall(expression: Extract<Expr, { kind: "call" }>): void {
  const name = expression.name.toUpperCase();
  if (name === "CIDR_MATCH" && expression.args.length < 2) {
    throw badRequest("ES|QL CIDR_MATCH requires an IP and at least one CIDR block");
  }
  if (name === "IP_PREFIX" && expression.args.length !== 3) {
    throw badRequest("ES|QL IP_PREFIX requires an IP and IPv4 and IPv6 prefix lengths");
  }
  if (name === "TO_IP" && expression.args.length !== 1) {
    throw badRequest("ES|QL TO_IP requires one argument");
  }
}

function esqlSpatialGridConversionType(name: string): EsqlSpatialGridType | undefined {
  const upper = name.toUpperCase();
  if (upper === "TO_GEOHASH") return "geohash";
  if (upper === "TO_GEOTILE") return "geotile";
  if (upper === "TO_GEOHEX") return "geohex";
  return undefined;
}

function validateSpatialConversionCall(expression: Extract<Expr, { kind: "call" }>, columns?: EsqlColumn[]): void {
  const name = expression.name.toUpperCase();
  const gridType = esqlSpatialGridConversionType(name);
  const supportedTypes: Record<string, string[]> = {
    TO_GEOPOINT: ["geo_point", "keyword", "text", "null"],
    TO_GEOSHAPE: ["geo_point", "geo_shape", "geohash", "geohex", "geotile", "keyword", "text", "null"],
    TO_CARTESIANPOINT: ["cartesian_point", "keyword", "text", "null"],
    TO_CARTESIANSHAPE: ["cartesian_point", "cartesian_shape", "keyword", "text", "null"],
    ...(gridType ? { [name]: [gridType, "keyword", "long", "text", "null"] } : {}),
  };
  const supported = supportedTypes[name];
  if (!supported) return;
  if (expression.args.length !== 1) throw badRequest(`ES|QL ${name} requires one argument`);
  if (!columns) return;
  const inputType = inferredExpressionType(expression.args[0]!, columns);
  if (!supported.includes(inputType)) {
    throw badRequest(`ES|QL ${name} does not support input type [${inputType}]`);
  }
}

function validateSpatialConversionCast(expression: Extract<Expr, { kind: "cast" }>, columns: EsqlColumn[]): void {
  const target = expression.target.toLowerCase();
  if (!(["geohash", "geotile", "geohex"] as string[]).includes(target)) return;
  const supported = [target, "keyword", "long", "text", "null"];
  const inputType = inferredExpressionType(expression.value, columns);
  if (!supported.includes(inputType)) {
    throw badRequest(`ES|QL ${target.toUpperCase()} does not support input type [${inputType}]`);
  }
}

function validateRangeCall(expression: Extract<Expr, { kind: "call" }>, columns?: EsqlColumn[]): void {
  const name = expression.name.toUpperCase();
  if (name === "TRANGE") {
    if (![1, 2].includes(expression.args.length)) throw badRequest("ES|QL TRANGE requires one or two arguments");
    if (expression.args.some((argument) => !isConstantExpression(argument))) {
      throw badRequest("ES|QL TRANGE bounds must be constant");
    }
    const types = expression.args.map((argument) => inferredExpressionType(argument, columns ?? []));
    if (expression.args.length === 1) {
      const type = types[0]!;
      if (!["date_period", "time_duration", "keyword", "text"].includes(type)) {
        throw badRequest("ES|QL TRANGE requires a date_period or time_duration argument");
      }
      const span = parseEsqlTimeSpan(evaluate(expression.args[0]!, {}));
      if (!span || span.count < 0) throw badRequest("ES|QL TRANGE requires a non-negative date_period or time_duration argument");
    } else {
      const supported = ["date", "date_nanos", "keyword", "long"];
      if (!supported.includes(types[0]!) || types[0] !== types[1]) {
        throw badRequest("ES|QL TRANGE requires two matching date, keyword, or long bounds");
      }
      const values = expression.args.map((argument) => evaluate(argument, {}));
      const start = trangeBoundNanoseconds(values[0], types[0]!, "UTC");
      const end = trangeBoundNanoseconds(values[1], types[1]!, "UTC");
      if (start === null || end === null) throw badRequest("ES|QL TRANGE bounds must be valid dates or epoch milliseconds");
      if (start >= end) throw badRequest("ES|QL TRANGE start time must be before end time");
    }
    if (!columns) return;
    const timestamp = columns.find((column) => column.name === "@timestamp");
    if (!timestamp) throw badRequest("ES|QL TRANGE requires an [@timestamp] field");
    if (!["date", "date_nanos"].includes(timestamp.type)) throw badRequest("ES|QL TRANGE requires [@timestamp] to be a date field");
    return;
  }
  const exact: Record<string, number> = {
    TO_DATEPERIOD: 1, TO_TIMEDURATION: 1, TO_DATE_NANOS: 1,
    TO_DATE_RANGE: 1, TO_DATERANGE: 1, TO_DOUBLE_RANGE: 1, TO_DOUBLERANGE: 1,
    TO_RANGE: 2, RANGE_MIN: 1, RANGE_MAX: 1,
    RANGE_CONTAINS: 2, RANGE_INTERSECTS: 2, RANGE_WITHIN: 2,
  };
  const expectedCount = exact[name];
  if (expectedCount === undefined) return;
  if (expression.args.length !== expectedCount) throw badRequest(`ES|QL ${name} requires ${expectedCount} argument${expectedCount === 1 ? "" : "s"}`);
  if (name === "TO_DATEPERIOD" || name === "TO_TIMEDURATION") {
    const argument = expression.args[0]!;
    const expectedType = name === "TO_DATEPERIOD" ? "date_period" : "time_duration";
    if (!isConstantExpression(argument)) throw badRequest(`ES|QL ${name} requires a constant time span`);
    if (!parseEsqlTimeSpan(evaluate(argument, {}), expectedType)) throw badRequest(`ES|QL ${name} requires a valid ${expectedType} value`);
    return;
  }
  if (name === "TO_DATE_NANOS") {
    const type = inferredExpressionType(expression.args[0]!, columns ?? []);
    if (!["date", "date_nanos", "double", "keyword", "long", "text", "unsigned_long"].includes(type)) {
      throw badRequest("ES|QL TO_DATE_NANOS requires a date, date_nanos, double, keyword, long, text, or unsigned_long argument");
    }
    return;
  }
  if (!columns) return;
  const types = expression.args.map((argument) => inferredExpressionType(argument, columns));
  const numeric = (type: string): boolean => ["integer", "long", "double", "float"].includes(type);
  const dateFamily = (type: string): boolean => type === "date" || type === "date_range";
  const numericFamily = (type: string): boolean => type === "double_range" || numeric(type);
  const compatibleScalars = (left: string, right: string): boolean => left === "null" || right === "null"
    || dateFamily(left) && dateFamily(right) || numericFamily(left) && numericFamily(right);
  if (name === "TO_DATEPERIOD") {
    if (!["date_period", "keyword", "text"].includes(types[0]!) || !isConstantExpression(expression.args[0]!)) {
      throw badRequest("ES|QL TO_DATEPERIOD requires a constant date_period, keyword, or text argument");
    }
  } else if (name === "TO_TIMEDURATION") {
    if (!["time_duration", "keyword", "text"].includes(types[0]!) || !isConstantExpression(expression.args[0]!)) {
      throw badRequest("ES|QL TO_TIMEDURATION requires a constant time_duration, keyword, or text argument");
    }
  } else if (name === "TO_DATE_RANGE" || name === "TO_DATERANGE") {
    if (!["date_range", "keyword", "text", "null"].includes(types[0]!)) throw badRequest(`ES|QL ${name} requires a date_range, keyword, or text argument`);
  } else if (name === "TO_DOUBLE_RANGE" || name === "TO_DOUBLERANGE") {
    if (!["double_range", "keyword", "text", "null"].includes(types[0]!)) throw badRequest(`ES|QL ${name} requires a double_range, keyword, or text argument`);
  } else if (name === "TO_RANGE") {
    const datePair = types.every((type) => type === "null" || type === "date") && types.includes("date");
    const numericPair = types.every((type) => type === "null" || numeric(type)) && types.some(numeric);
    if (!datePair && !numericPair) {
      throw badRequest("ES|QL TO_RANGE requires matching date or numeric arguments");
    }
  } else if (name === "RANGE_MIN" || name === "RANGE_MAX") {
    if (!["date_range", "double_range"].includes(types[0]!)) throw badRequest(`ES|QL ${name} requires a date_range or double_range argument`);
  } else if (name === "RANGE_CONTAINS") {
    if (!["date_range", "double_range", "null"].includes(types[0]!) || !compatibleScalars(types[0]!, types[1]!)) {
      throw badRequest("ES|QL RANGE_CONTAINS requires a range followed by a matching date, number, or range");
    }
  } else if (name === "RANGE_WITHIN") {
    if (!["date_range", "double_range", "null"].includes(types[1]!) || !compatibleScalars(types[0]!, types[1]!)) {
      throw badRequest("ES|QL RANGE_WITHIN requires a date or number followed by a matching range");
    }
  } else if (name === "RANGE_INTERSECTS" && !compatibleScalars(types[0]!, types[1]!)) {
    throw badRequest("ES|QL RANGE_INTERSECTS requires matching date or numeric arguments");
  }
}

function validateRangeExpressionTypes(expression: Expr, columns: EsqlColumn[]): void {
  switch (expression.kind) {
    case "call":
      validateMetricConversionCall(expression, columns);
      validateHistogramConversionCall(expression, columns);
      validateScalarConversionCall(expression, columns);
      validateAngleConversionCall(expression, columns);
      validateRangeCall(expression, columns);
      validateToVersionCall(expression, columns);
      expression.args.forEach((argument) => validateRangeExpressionTypes(argument, columns));
      break;
    case "list":
    case "tuple":
      expression.values.forEach((value) => validateRangeExpressionTypes(value, columns));
      break;
    case "map":
      expression.entries.forEach((entry) => validateRangeExpressionTypes(entry.value, columns));
      break;
    case "cast":
      validateMetricConversionCast(expression, columns);
      validateHistogramConversionCast(expression, columns);
      validateScalarConversionCast(expression, columns);
      validateSpatialConversionCast(expression, columns);
      validateRangeExpressionTypes(expression.value, columns);
      break;
    case "unary":
    case "is_null":
      validateRangeExpressionTypes(expression.value, columns);
      break;
    case "binary":
      validateRangeExpressionTypes(expression.left, columns);
      validateRangeExpressionTypes(expression.right, columns);
      break;
    case "between":
      validateRangeExpressionTypes(expression.value, columns);
      validateRangeExpressionTypes(expression.lower, columns);
      validateRangeExpressionTypes(expression.upper, columns);
      break;
    case "case":
      expression.branches.forEach((branch) => {
        validateRangeExpressionTypes(branch.when, columns);
        validateRangeExpressionTypes(branch.then, columns);
      });
      if (expression.otherwise) validateRangeExpressionTypes(expression.otherwise, columns);
      break;
    case "literal":
    case "field":
    case "star":
      break;
  }
}

function evaluateEqlCall(name: string, values: unknown[], caseSensitive: boolean): unknown {
  const upper = name.toUpperCase().replace(/~$/, "");
  const insensitive = name.endsWith("~") || !caseSensitive;
  const text = (value: unknown): string => insensitive ? String(value).toLocaleLowerCase() : String(value);
  if (["STRINGCONTAINS", "STARTSWITH", "ENDSWITH"].includes(upper)) {
    if (values[0] == null || values[1] == null) return null;
    const source = text(values[0]);
    const substring = text(values[1]);
    if (upper === "STRINGCONTAINS") return source.includes(substring);
    if (upper === "STARTSWITH") return source.startsWith(substring);
    return source.endsWith(substring);
  }
  if (upper === "BETWEEN") {
    if (values.slice(0, 3).some((value) => value == null)) return null;
    const source = text(values[0]);
    const left = text(values[1]);
    const right = text(values[2]);
    const start = source.indexOf(left);
    if (start < 0) return "";
    const contentStart = start + left.length;
    const end = values[3] === true ? source.lastIndexOf(right) : source.indexOf(right, contentStart);
    return end < contentStart ? "" : String(values[0]).slice(contentStart, end);
  }
  if (upper === "INDEXOF") {
    if (values[0] == null || values[1] == null || (values.length > 2 && values[2] == null)) return null;
    const source = text(values[0]);
    const substring = text(values[1]);
    const start = Math.max(0, Math.trunc(Number(values[2] ?? 0)));
    if (start > source.length) return null;
    const index = source.indexOf(substring, start);
    return index < 0 ? null : index;
  }
  if (upper === "SUBSTRING") {
    if (values.length < 2 || values.length > 3) throw badRequest("EQL SUBSTRING requires two or three arguments");
    const input = values[0];
    if (input == null) return null;
    if (typeof input !== "string") throw badRequest("EQL SUBSTRING requires a string argument");
    const integerPosition = (value: unknown, label: string): number => {
      if (typeof value === "bigint") return Number(BigInt.asIntN(32, value));
      if (typeof value !== "number") throw badRequest(`EQL SUBSTRING ${label} must be a number`);
      if (Number.isNaN(value)) return 0;
      if (value >= 2_147_483_647) return 2_147_483_647;
      if (value <= -2_147_483_648) return -2_147_483_648;
      return Math.trunc(value);
    };
    const startValue = values[1];
    if (startValue == null) return input;
    let start = integerPosition(startValue, "start position");
    const length = input.length;
    if (start < 0) start += length;
    if (start < 0) start = 0;
    const endValue = values[2];
    let end = endValue == null ? length : integerPosition(endValue, "end position");
    if (end < 0) end += length;
    if (end < 0) end = 0;
    else if (end > length) end = length;
    return start >= end ? "" : input.slice(start, end);
  }
  if (upper === "ISONEOF") {
    if (values[0] == null) return false;
    return values.slice(1).flatMap(expressionValues).some((value) => eqlEqual(values[0], value, !insensitive));
  }
  if (upper === "CIDRMATCH") {
    if (values[0] == null || values.slice(1).some((value) => value == null)) return null;
    return values.slice(1).some((range) => cidrContains(String(values[0]), String(range)));
  }
  if (["ADD", "SUBTRACT", "MULTIPLY", "DIVIDE", "MODULO"].includes(upper)) {
    if (values.length < 2 || values[0] == null || values[1] == null) return null;
    const left = Number(values[0]);
    const right = Number(values[1]);
    if (upper === "ADD") return left + right;
    if (upper === "SUBTRACT") return left - right;
    if (upper === "MULTIPLY") return left * right;
    if (upper === "DIVIDE") {
      if (right === 0) return null;
      const result = left / right;
      return Number.isInteger(left) && Number.isInteger(right) ? Math.floor(result) : result;
    }
    return right === 0 ? null : left % right;
  }
  if (upper === "NUMBER") {
    if (values[0] == null) return null;
    const source = String(values[0]).trim();
    if (!source) return null;
    const sign = source.startsWith("-") ? -1 : 1;
    const unsigned = source.replace(/^[+-]/, "");
    const hasHexPrefix = unsigned.toLowerCase().startsWith("0x");
    const base = values[1] == null ? (hasHexPrefix ? 16 : 10) : Number(values[1]);
    if (!Number.isInteger(base) || base < 2 || base > 36) return null;
    if (base === 10 && !hasHexPrefix
      && /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/u.test(source)) {
      const number = Number(source);
      return Number.isFinite(number) ? number : null;
    }
    if (hasHexPrefix && base !== 16) return null;
    const digits = hasHexPrefix ? unsigned.slice(2) : unsigned;
    if (!digits) return null;
    const alphabet = "0123456789abcdefghijklmnopqrstuvwxyz";
    const validDigits = new Set(alphabet.slice(0, base));
    if ([...digits.toLowerCase()].some((digit) => !validDigits.has(digit))) return null;
    const number = parseInt(digits, base) * sign;
    return Number.isFinite(number) ? number : null;
  }
  if (upper === "STRING") return values[0] == null ? null : String(values[0]);
  return evaluateCall(upper, values);
}

function standardTextTokens(value: string): string[] {
  return [...value.matchAll(/[\p{L}\p{N}_]+/gu)].map((match) => match[0]!.toLocaleLowerCase());
}

function matchesRuntimePhrase(value: unknown, query: unknown, type: string): boolean {
  if (value === null || value === undefined || query === null || query === undefined) return false;
  const queryText = String(query);
  if (type === "keyword") {
    const values = Array.isArray(value) ? value.flat(Infinity) : [value];
    return values.some((item) => item !== null && item !== undefined && String(item) === queryText);
  }
  if (type !== "text") return false;
  const queryTokens = standardTextTokens(queryText);
  if (queryTokens.length === 0) return false;
  const candidates = Array.isArray(value) ? value.flat(Infinity) : [value];
  return candidates.some((candidate) => {
    if (candidate === null || candidate === undefined) return false;
    const tokens = standardTextTokens(String(candidate));
    return tokens.some((_, start) => queryTokens.every((token, offset) => tokens[start + offset] === token));
  });
}

function evaluate(
  expression: Expr,
  row: Record<string, unknown>,
  options: ExpressionEvaluationOptions = {},
): unknown {
  switch (expression.kind) {
    case "literal": return expression.value;
    case "field": return fieldValue(row, expression.name);
    case "star": return expression;
    case "list":
    case "tuple": return expression.values.map((value) => evaluate(value, row, options));
    case "subquery": throw badRequest("ES|QL subqueries can only be used on the right side of IN or NOT IN");
    case "map": {
      const value: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
      for (const entry of expression.entries) value[entry.key] = evaluate(entry.value, row, options);
      return value;
    }
    case "cast": {
      const value = evaluate(expression.value, row, options);
      const target = expression.target.toLowerCase();
      if (target === "date" || target === "datetime") return toDateTimeValue(value, options.timeZone ?? "UTC");
      if (target === "date_nanos") return toDateNanosValue(value, options.timeZone ?? "UTC");
      return castValue(value, expression.target);
    }
    case "case": {
      for (const branch of expression.branches) if (truth(evaluate(branch.when, row, options))) return evaluate(branch.then, row, options);
      return expression.otherwise ? evaluate(expression.otherwise, row, options) : null;
    }
    case "unary": {
      const value = evaluate(expression.value, row, options);
      if (expression.operator === "NOT") return value == null ? null : !truth(value);
      if (value === null || value === undefined) return null;
      if (typeof value === "bigint") return expression.operator === "-" ? -value : value;
      return expression.operator === "-" ? -Number(value) : Number(value);
    }
    case "binary": {
      let left = evaluate(expression.left, row, options);
      const operator = expression.operator.toUpperCase();
      const subquery = ["IN", "NOT IN"].includes(operator) ? subqueryCandidates(expression, options) : undefined;
      let right = subquery === undefined ? evaluate(expression.right, row, options) : subquery.values;
      if (subquery === undefined && dateComparisonOperators.has(operator)
        && (isDateColumn(expression.left, options) || isDateColumn(expression.right, options))) {
        left = esqlDateFieldValue(left);
        right = esqlDateFieldValue(right);
      }
      if (operator === "AND") {
        if (left === false || right === false) return false;
        return left == null || right == null ? null : truth(left) && truth(right);
      }
      if (operator === "OR" || operator === "||") {
        if (left === true || right === true) return true;
        return left == null || right == null ? null : truth(left) || truth(right);
      }
      if (options.eql && (operator === "==" || operator === "!=" || operator === "<>")) {
        const equal = eqlEqual(left, right, options.caseSensitive ?? true);
        return operator === "==" ? equal : !equal;
      }
      if (options.eql && ["IN", "IN~", "NOT IN", "NOT IN~"].includes(operator)) {
        const candidates = Array.isArray(right) ? right : [right];
        const insensitive = operator.endsWith("~") || !(options.caseSensitive ?? true);
        const found = candidates.some((candidate) => eqlEqual(left, candidate, !insensitive));
        return operator.startsWith("NOT ") ? !found : found;
      }
      if (left === null || left === undefined || right === null || right === undefined) return null;
      if (operator === "==") return compare(left, right) === 0;
      if (operator === "!= " || operator === "!=" || operator === "<>") return compare(left, right) !== 0;
      if (operator === "<") return compare(left, right) < 0;
      if (operator === "<=") return compare(left, right) <= 0;
      if (operator === ">") return compare(left, right) > 0;
      if (operator === ">=") return compare(left, right) >= 0;
      if (operator === ":") {
        if (options.eql) {
          return expressionValues(left).some((leftValue) => leftValue !== null && leftValue !== undefined
            && expressionValues(right).some((rightValue) => rightValue !== null && rightValue !== undefined
              && eqlPatternMatch(leftValue, rightValue, "like", false)));
        }
        return String(left).toLowerCase().includes(String(right).toLowerCase());
      }
      if (options.eql && (operator === "LIKE" || operator === "LIKE~" || operator === "NOT LIKE" || operator === "NOT LIKE~")) {
        const patterns = expressionValues(right);
        const caseSensitive = !operator.endsWith("~") && (options.caseSensitive ?? true);
        const matched = expressionValues(left).some((leftValue) => leftValue !== null && leftValue !== undefined
          && patterns.some((pattern) => pattern !== null && pattern !== undefined
            && eqlPatternMatch(leftValue, pattern, "like", caseSensitive)));
        return operator.startsWith("NOT ") ? !matched : matched;
      }
      if (operator === "LIKE") return regexForLike(String(right), true).test(String(left));
      if (operator === "NOT LIKE") return !regexForLike(String(right), true).test(String(left));
      if (options.eql && ["RLIKE", "REGEX", "REGEX~", "NOT REGEX", "NOT REGEX~"].includes(operator)) {
        const patterns = expressionValues(right);
        const caseSensitive = !operator.endsWith("~") && (options.caseSensitive ?? true);
        const matched = expressionValues(left).some((leftValue) => leftValue !== null && leftValue !== undefined
          && patterns.some((pattern) => pattern !== null && pattern !== undefined
            && eqlPatternMatch(leftValue, pattern, "regex", caseSensitive)));
        return operator.startsWith("NOT ") ? !matched : matched;
      }
      if (operator === "RLIKE") return compileQueryLuceneRegex(String(right)).test(String(left));
      if (operator === "IN" || operator === "NOT IN") {
        const values = Array.isArray(right) ? right : [right];
        const found = subquery
          ? values.some((entry) => matchesInSubqueryCandidate(left, entry, subquery))
          : values.some((entry) => entry !== null && compare(left, entry) === 0);
        return operator === "NOT IN" ? !found : found;
      }
      if (operator === "+") return typeof left === "string" || typeof right === "string" ? String(left) + String(right) : Number(left) + Number(right);
      if (operator === "-") return Number(left) - Number(right);
      if (operator === "*") return Number(left) * Number(right);
      if (operator === "/") return Number(right) === 0 ? null : Number(left) / Number(right);
      if (operator === "%") return Number(right) === 0 ? null : Number(left) % Number(right);
      throw badRequest(`ES|QL operator [${expression.operator}] is not supported`);
    }
    case "between": {
      const operands = [expression.value, expression.lower, expression.upper].map((operand) => evaluate(operand, row, options));
      if (operands.some((entry) => entry === null || entry === undefined)) return null;
      const [value, lower, upper] = isDateColumn(expression.value, options)
        ? operands.map((entry) => esqlDateFieldValue(entry)) : operands;
      const inside = compare(value, lower) >= 0 && compare(value, upper) <= 0;
      return expression.not ? !inside : inside;
    }
    case "is_null": {
      const value = evaluate(expression.value, row, options);
      return expression.not ? value !== null && value !== undefined : value === null || value === undefined;
    }
    case "call": {
      const upper = expression.name.toUpperCase();
      if (upper === "DATE_UNIT_COUNT") {
        const values = expression.args.map((argument) => evaluate(argument, row, options));
        if (values.some((value) => value === null || value === undefined)) return null;
        if (options.columns) validateDateUnitCountTypes(expression, options.columns);
        return esqlDateUnitCount(
          resolveEsqlDateUnit(values[1]),
          resolveEsqlDateUnit(values[0]),
          values[2],
          options.timeZone ?? "UTC",
        );
      }
      if (upper === "DECAY") {
        const valueType = validateEsqlDecayTypes(expression, options.columns ?? []);
        const value = evaluate(expression.args[0]!, row, options);
        const decayOptions: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
        const optionsExpression = expression.args[3];
        if (optionsExpression?.kind === "map") {
          for (const entry of optionsExpression.entries) decayOptions[entry.key] = evaluate(entry.value, {}, options);
        }
        return evaluateEsqlDecay(
          value,
          valueType,
          evaluate(expression.args[1]!, {}, options),
          evaluate(expression.args[2]!, {}, options),
          decayOptions,
          options.timeZone ?? "UTC",
        );
      }
      if (upper === "SCORE") {
        if (expression.args.length !== 1) throw badRequest("ES|QL SCORE requires one boolean expression");
        const query = expression.args[0]!;
        const queryType = inferredExpressionType(query, options.columns ?? []);
        if (queryType !== "boolean" && queryType !== "null") {
          throw badRequest(`ES|QL SCORE requires a boolean expression, found [${queryType}]`);
        }
        return options.fullTextScorer?.(query, row) ?? 0;
      }
      if (upper === "NOW") return new Date(options.queryNow ?? Date.now());
      if (["V_COSINE", "V_DOT_PRODUCT", "V_HAMMING", "V_L1_NORM", "V_L2_NORM", "V_MAGNITUDE"].includes(upper)) {
        if (options.columns) validateVectorFunctionTypes(expression, options.columns);
        const indexedVectorElementType = indexedDenseVectorElementType(expression, row);
        return evaluateVectorFunction(
          upper,
          expression.args.map((argument) => evaluate(argument, row, options)),
          indexedVectorElementType,
        );
      }
      if (upper === "BUCKET") {
        const spec = options.bucketSpecs?.get(expression);
        if (!spec) throw badRequest("ES|QL BUCKET can only be used as a direct STATS grouping expression");
        const value = evaluate(expression.args[0]!, row, options);
        return evaluateEsqlBucket(value, spec, options.timeZone ?? "UTC");
      }
      if (upper === "TO_VERSION" || upper === "TO_VER") {
        validateToVersionCall(expression, options.columns ?? []);
        return toVersionValue(evaluate(expression.args[0]!, row, options));
      }
      if (upper === "TO_DATE_NANOS") {
        return toDateNanosValue(evaluate(expression.args[0]!, row, options), options.timeZone ?? "UTC");
      }
      const gridConversionType = esqlSpatialGridConversionType(upper);
      if (gridConversionType) {
        validateSpatialConversionCall(expression, options.columns ?? []);
        return convertEsqlSpatialGridValue(evaluate(expression.args[0]!, row, options), gridConversionType);
      }
      if (["TO_GEOPOINT", "TO_GEOSHAPE", "TO_CARTESIANPOINT", "TO_CARTESIANSHAPE"].includes(upper)) {
        validateSpatialConversionCall(expression, options.columns ?? []);
        const inputType = options.columns
          ? inferredExpressionType(expression.args[0]!, options.columns)
          : inferredExpressionType(expression.args[0]!, []);
        return convertEsqlSpatialValue(upper, evaluate(expression.args[0]!, row, options), inputType);
      }
      if (upper === "TO_DATETIME" || upper === "TO_DATE") {
        return toDateTimeValue(evaluate(expression.args[0]!, row, options), options.timeZone ?? "UTC");
      }
      if (["ST_GEOHASH", "ST_GEOTILE", "ST_GEOHEX"].includes(upper)) {
        if (expression.args.length < 2 || expression.args.length > 3) {
          throw badRequest(`ES|QL ${upper} requires a geometry, precision, and optional bounds`);
        }
        const spatialType = options.columns ? inferredExpressionType(expression.args[0]!, options.columns) : "geo_point";
        if (!options.columns && expression.args[0]?.kind === "map") {
          throw badRequest(`ES|QL ${upper} requires a geo_point or geo_shape expression`);
        }
        if (!["geo_point", "geo_shape"].includes(spatialType)) {
          throw badRequest(`ES|QL ${upper} requires a geo_point or geo_shape expression, found [${spatialType}]`);
        }
        if ((upper === "ST_GEOHEX" || spatialType === "geo_shape") && !options.spatialShapeLicenseAllowed) {
          throw new ApiError(403, "security_exception", `current license is non-compliant for [${upper}]`);
        }
        if (!isConstantExpression(expression.args[1]!)) throw badRequest(`ES|QL ${upper} precision must be constant`);
        const precisionType = inferredExpressionType(expression.args[1]!, options.columns ?? []);
        if (!["integer", "long", "null"].includes(precisionType)) {
          throw badRequest(`ES|QL ${upper} precision must be an integer`);
        }
        const rawPrecision = evaluate(expression.args[1]!, {}, options);
        if (rawPrecision !== null && rawPrecision !== undefined) {
          if (typeof rawPrecision !== "number" || !Number.isSafeInteger(rawPrecision)) {
            throw badRequest(`ES|QL ${upper} precision must be an integer`);
          }
          const gridType = upper === "ST_GEOHASH" ? "geohash" : upper === "ST_GEOTILE" ? "geotile" : "geohex";
          try {
            validateEsqlSpatialGridPrecision(gridType, rawPrecision);
          } catch (error) {
            throw badRequest(error instanceof Error ? error.message : String(error));
          }
        }
        if (expression.args[2]) {
          if (!isConstantExpression(expression.args[2])) throw badRequest(`ES|QL ${upper} bounds must be constant`);
          const boundsType = inferredExpressionType(expression.args[2], options.columns ?? []);
          const literalMap = expression.args[2].kind === "map";
          const literalGeometry = expression.args[2].kind === "literal" && expression.args[2].value !== null
            && typeof expression.args[2].value === "object";
          if (!["geo_shape", "null"].includes(boundsType) && !literalMap && !literalGeometry) {
            throw badRequest(`ES|QL ${upper} bounds must be a geo_shape bounding box`);
          }
          const rawBounds = evaluate(expression.args[2], {}, options);
          if (rawBounds !== null && rawBounds !== undefined) {
            try {
              if (!esqlSpatialGridBounds(parseGeoShape(rawBounds))) {
                throw badRequest(`ES|QL ${upper} bounds must be a geo_shape bounding box`);
              }
            } catch (error) {
              if (error instanceof ApiError) throw error;
              throw badRequest(`ES|QL ${upper} bounds must be a geo_shape bounding box`);
            }
          }
        }
        const values = expression.args.map((argument) => evaluate(argument, row, options));
        return evaluateCall(expression.name, values, spatialType, undefined, options.spatialGridWarnings);
      }
      if (upper === "ST_BUFFER") {
        if (expression.args.length < 2 || expression.args.length > 3) {
          throw badRequest("ES|QL ST_BUFFER requires a geometry, a distance, and optional options");
        }
        const geometryType = options.columns
          ? inferredExpressionType(expression.args[0]!, options.columns)
          : "geo_shape";
        const supportedGeometryTypes = ["geo_point", "geo_shape", "cartesian_point", "cartesian_shape"];
        if (!supportedGeometryTypes.includes(geometryType) && geometryType !== "null") {
          throw badRequest(`ES|QL ST_BUFFER requires a spatial geometry, found [${geometryType}]`);
        }
        const distanceType = inferredExpressionType(expression.args[1]!, options.columns ?? []);
        if (!["double", "float", "long", "integer", "null"].includes(distanceType)) {
          throw badRequest(`ES|QL ST_BUFFER distance must be numeric, found [${distanceType}]`);
        }
        if (expression.args[2]) {
          const optionExpression = expression.args[2];
          if (optionExpression.kind !== "map" || !isConstantExpression(optionExpression)) {
            throw badRequest("ES|QL ST_BUFFER options must be a constant map");
          }
          for (const entry of optionExpression.entries) {
            if (!["quad_segs", "endcap", "join", "mitre_limit"].includes(entry.key)) {
              throw badRequest(`ES|QL ST_BUFFER does not support option [${entry.key}]`);
            }
            const optionValue = constantExpressionValue(entry.value);
            const optionType = inferredExpressionType(entry.value, options.columns ?? []);
            if (!optionValue.constant || optionValue.value !== null && (
              entry.key === "endcap" || entry.key === "join"
                ? typeof optionValue.value !== "string"
                : typeof optionValue.value !== "number"
            )) {
              throw badRequest(`ES|QL ST_BUFFER option [${entry.key}] has an invalid value`);
            }
            if (optionValue.value !== null && entry.key === "quad_segs" && !Number.isInteger(optionValue.value)) {
              throw badRequest("ES|QL ST_BUFFER option [quad_segs] must be an integer");
            }
            if (optionValue.value !== null && entry.key === "endcap" && !["round", "flat", "square"].includes(String(optionValue.value))) {
              throw badRequest("ES|QL ST_BUFFER option [endcap] must be [round], [flat], or [square]");
            }
            if (optionValue.value !== null && entry.key === "join" && !["round", "mitre", "bevel"].includes(String(optionValue.value))) {
              throw badRequest("ES|QL ST_BUFFER option [join] must be [round], [mitre], or [bevel]");
            }
            if (optionValue.value !== null && entry.key === "mitre_limit" && !Number.isFinite(optionValue.value as number)) {
              throw badRequest("ES|QL ST_BUFFER option [mitre_limit] must be finite");
            }
            if (optionType === "unsupported") throw badRequest(`ES|QL ST_BUFFER option [${entry.key}] has an invalid value`);
          }
        }
        const values = expression.args.map((argument) => evaluate(argument, row, options));
        return evaluateCall(expression.name, values, geometryType, undefined, undefined, isConstantExpression(expression.args[0]!));
      }
      if (["ST_UNION", "ST_INTERSECTION", "ST_DIFFERENCE", "ST_SYMDIFFERENCE"].includes(upper)) {
        if (expression.args.length !== 2) throw badRequest(`ES|QL ${upper} requires two geometry arguments`);
        const leftType = options.columns
          ? inferredExpressionType(expression.args[0]!, options.columns)
          : "geo_shape";
        const rightType = options.columns
          ? inferredExpressionType(expression.args[1]!, options.columns)
          : "geo_shape";
        const supportedTypes = ["geo_point", "geo_shape", "cartesian_point", "cartesian_shape"];
        if (!supportedTypes.includes(leftType) || !supportedTypes.includes(rightType)) {
          throw badRequest(`ES|QL ${upper} requires spatial geometry arguments, found [${leftType}] and [${rightType}]`);
        }
        if (leftType.startsWith("cartesian_") !== rightType.startsWith("cartesian_")) {
          throw badRequest(`ES|QL ${upper} requires both arguments to use the same coordinate system, found [${leftType}] and [${rightType}]`);
        }
        return evaluateCall(expression.name, [
          evaluate(expression.args[0]!, row, options),
          evaluate(expression.args[1]!, row, options),
        ], leftType, rightType, undefined,
        isConstantExpression(expression.args[0]!), isConstantExpression(expression.args[1]!));
      }
      if (upper === "ST_SIMPLIFY" || upper === "ST_SIMPLIFYPRESERVETOPOLOGY") {
        if (expression.args.length !== 2) {
          throw badRequest(`ES|QL ${upper} requires a geometry and a tolerance`);
        }
        const geometryType = options.columns
          ? inferredExpressionType(expression.args[0]!, options.columns)
          : "geo_shape";
        const supportedGeometryTypes = ["geo_point", "geo_shape", "cartesian_point", "cartesian_shape"];
        if (!supportedGeometryTypes.includes(geometryType) && geometryType !== "null") {
          throw badRequest(`ES|QL ${upper} requires a spatial geometry, found [${geometryType}]`);
        }
        const toleranceExpression = expression.args[1]!;
        if (!isConstantExpression(toleranceExpression)) {
          throw badRequest(`ES|QL ${upper} tolerance must be constant`);
        }
        const toleranceType = inferredExpressionType(toleranceExpression, options.columns ?? []);
        if (!["double", "float", "long", "integer", "null"].includes(toleranceType)) {
          throw badRequest(`ES|QL ${upper} tolerance must be numeric, found [${toleranceType}]`);
        }
        const tolerance = evaluate(toleranceExpression, {}, options);
        if (tolerance !== null && tolerance !== undefined) {
          if (typeof tolerance !== "number") {
            throw badRequest(`ES|QL tolerance for ${upper.toLowerCase()} must be an integer or floating-point number`);
          }
          if (tolerance < 0) throw badRequest("ES|QL tolerance must not be negative");
        }
        return evaluateCall(expression.name, [evaluate(expression.args[0]!, row, options), tolerance],
          geometryType, undefined, undefined, isConstantExpression(expression.args[0]!));
      }
      if (upper === "ST_DISTANCE") {
        if (expression.args.length !== 2) throw badRequest("ES|QL ST_DISTANCE requires two point arguments");
        if (options.columns) {
          const leftType = inferredExpressionType(expression.args[0]!, options.columns);
          const rightType = inferredExpressionType(expression.args[1]!, options.columns);
          const supportedTypes = ["geo_point", "cartesian_point"];
          if (!supportedTypes.includes(leftType) || !supportedTypes.includes(rightType)) {
            throw badRequest(`ES|QL ST_DISTANCE requires geo_point or cartesian_point arguments, found [${leftType}] and [${rightType}]`);
          }
          if (leftType !== rightType) {
            throw badRequest(`ES|QL ST_DISTANCE requires both arguments to use the same coordinate system, found [${leftType}] and [${rightType}]`);
          }
          return evaluateCall(expression.name, [
            evaluate(expression.args[0]!, row, options),
            evaluate(expression.args[1]!, row, options),
          ], leftType);
        }
        return evaluateCall(expression.name, [
          evaluate(expression.args[0]!, row, options),
          evaluate(expression.args[1]!, row, options),
        ]);
      }
      if (["ST_INTERSECTS", "ST_DISJOINT", "ST_CONTAINS", "ST_WITHIN"].includes(upper)) {
        if (expression.args.length !== 2) throw badRequest(`ES|QL ${upper} requires two geometry arguments`);
        if (options.columns) {
          const leftType = inferredExpressionType(expression.args[0]!, options.columns);
          const rightType = inferredExpressionType(expression.args[1]!, options.columns);
          const gridTypes = ["geohash", "geotile", "geohex"];
          if (gridTypes.includes(leftType) || gridTypes.includes(rightType)) {
            const validGridPair = upper === "ST_INTERSECTS" || upper === "ST_DISJOINT"
              ? leftType === "geo_point" && gridTypes.includes(rightType)
                || rightType === "geo_point" && gridTypes.includes(leftType)
              : false;
            if (!validGridPair) {
              throw badRequest(`ES|QL ${upper} requires a geo_point and a geo-grid value for grid comparisons`);
            }
            return evaluateCall(expression.name, [
              evaluate(expression.args[0]!, row, options),
              evaluate(expression.args[1]!, row, options),
            ], leftType, rightType);
          }
          const supportedTypes = ["geo_point", "geo_shape", "cartesian_point", "cartesian_shape"];
          if (!supportedTypes.includes(leftType) || !supportedTypes.includes(rightType)) {
            throw badRequest(`ES|QL ${upper} requires spatial geometry arguments, found [${leftType}] and [${rightType}]`);
          }
          if (leftType.startsWith("cartesian_") !== rightType.startsWith("cartesian_")) {
            throw badRequest(`ES|QL ${upper} requires both arguments to use the same coordinate system, found [${leftType}] and [${rightType}]`);
          }
          return evaluateCall(expression.name, [
            evaluate(expression.args[0]!, row, options),
            evaluate(expression.args[1]!, row, options),
          ], leftType, rightType);
        }
        return evaluateCall(expression.name, [
          evaluate(expression.args[0]!, row, options),
          evaluate(expression.args[1]!, row, options),
        ]);
      }
      if (upper === "TO_STRING" && expression.args.length === 1 && options.columns) {
        const argumentType = inferredExpressionType(expression.args[0]!, options.columns);
        if (["geohash", "geotile", "geohex"].includes(argumentType)) {
          const value = evaluate(expression.args[0]!, row, options);
          return stringifyEsqlSpatialGrid(value, argumentType as EsqlSpatialGridType);
        }
      }
      if (["ST_X", "ST_Y", "ST_XMIN", "ST_XMAX", "ST_YMIN", "ST_YMAX", "ST_GEOMETRYTYPE", "ST_DIMENSION", "ST_NPOINTS", "ST_ISEMPTY", "ST_ENVELOPE"].includes(upper)) {
        if (expression.args.length !== 1) throw badRequest(`ES|QL ${upper} requires one geometry argument`);
        if (options.columns) {
          const argumentType = inferredExpressionType(expression.args[0]!, options.columns);
          const pointAccessor = upper === "ST_X" || upper === "ST_Y";
          const supportedTypes = pointAccessor
            ? ["geo_point", "cartesian_point"]
            : ["geo_point", "cartesian_point", "geo_shape", "cartesian_shape"];
          if (!supportedTypes.includes(argumentType)) {
            throw badRequest(`ES|QL ${upper} requires a spatial geometry, found [${argumentType}]`);
          }
          return evaluateCall(expression.name, [evaluate(expression.args[0]!, row, options)], argumentType);
        }
        return evaluateCall(expression.name, [evaluate(expression.args[0]!, row, options)]);
      }
      if (upper === "FIELD_EXTRACT") {
        if (expression.args.length !== 2) throw badRequest("ES|QL FIELD_EXTRACT requires two arguments");
        if (options.columns && inferredExpressionType(expression.args[0]!, options.columns) !== "flattened") {
          throw badRequest("ES|QL FIELD_EXTRACT requires a flattened field");
        }
        const path = constantExpressionValue(expression.args[1]!);
        if (!path.constant || typeof path.value !== "string") {
          throw badRequest("ES|QL FIELD_EXTRACT path must be a constant string");
        }
        return evaluateCall(expression.name, [
          evaluate(expression.args[0]!, row, options),
          path.value,
        ]);
      }
      if (upper === "MATCH") {
        if (expression.args.length < 2 || expression.args.length > 3) {
          throw badRequest("ES|QL MATCH requires a field, query, and optional options");
        }
        if (!options.fullTextMatcher) throw badRequest("ES|QL MATCH requires a row-level full-text search context");
        const values = expression.args.map((argument) => evaluate(argument, row, options));
        return options.fullTextMatcher("MATCH", values, row, expression);
      }
      if (upper === "QSTR" || upper === "KQL") {
        if (expression.args.length < 1 || expression.args.length > 2) throw badRequest(`ES|QL ${upper} requires one or two arguments`);
        if (!options.fullTextMatcher) throw badRequest(`ES|QL ${upper} requires a row-level full-text search context`);
        const values = expression.args.map((argument) => evaluate(argument, row, options));
        return options.fullTextMatcher(upper, values, row);
      }
      if (upper === "MATCH_PHRASE") {
        if (expression.args.length < 2 || expression.args.length > 3) {
          throw badRequest("ES|QL MATCH_PHRASE requires two or three arguments");
        }
        const type = inferredExpressionType(expression.args[0]!, options.columns ?? []);
        const field = evaluate(expression.args[0]!, row, options);
        const query = evaluate(expression.args[1]!, row, options);
        return matchesRuntimePhrase(field, query, type);
      }
      if (upper === "TOP_SNIPPETS") {
        if (expression.args.length < 2 || expression.args.length > 3) {
          throw badRequest("ES|QL TOP_SNIPPETS requires a field, query, and optional options");
        }
        const fieldType = inferredExpressionType(expression.args[0]!, options.columns ?? []);
        if (!["keyword", "text", "semantic_text", "null"].includes(fieldType)) {
          throw badRequest(`ES|QL TOP_SNIPPETS field must be [keyword], [text], or [semantic_text], found [${fieldType}]`);
        }
        const queryType = inferredExpressionType(expression.args[1]!, options.columns ?? []);
        if (!["keyword", "text", "null"].includes(queryType)) {
          throw badRequest(`ES|QL TOP_SNIPPETS query must be a keyword or text value, found [${queryType}]`);
        }
        const field = evaluate(expression.args[0]!, row, options);
        const query = evaluate(expression.args[1]!, row, options);
        const rawOptions = expression.args[2] === undefined ? undefined : evaluate(expression.args[2], row, options);
        const settings = options.topSnippetsSettingsForRow?.(row) ?? {};
        return topSnippets(field, query, rawOptions, settings);
      }
      const values = expression.args.map((argument) => evaluate(argument, row, options));
      if (upper === "TRANGE") {
        const types = expression.args.map((argument) => inferredExpressionType(argument, options.columns ?? []));
        return evaluateTrange(values, types, fieldValue(row, "@timestamp"), options);
      }
      return options.eql
        ? evaluateEqlCall(expression.name, values, options.caseSensitive ?? true)
        : evaluateCall(expression.name, values);
    }
  }
}

function constantExpressionValue(expression: Expr): { constant: boolean; value?: unknown } {
  if (expression.kind === "literal") return { constant: true, value: expression.value };
  if (expression.kind === "list") {
    const values = expression.values.map(constantExpressionValue);
    if (values.some((item) => !item.constant)) return { constant: false };
    return { constant: true, value: values.map((item) => item.value) };
  }
  if (expression.kind === "tuple") {
    const values = expression.values.map(constantExpressionValue);
    if (values.some((item) => !item.constant)) return { constant: false };
    return { constant: true, value: values.map((item) => item.value) };
  }
  if (expression.kind === "unary" && (expression.operator === "+" || expression.operator === "-")) {
    const value = constantExpressionValue(expression.value);
    if (value.constant && typeof value.value === "number") {
      return { constant: true, value: expression.operator === "-" ? -value.value : value.value };
    }
  }
  return { constant: false };
}

function isConstantExpression(expression: Expr): boolean {
  switch (expression.kind) {
    case "literal": return true;
    case "list": return expression.values.every(isConstantExpression);
    case "tuple": return expression.values.every(isConstantExpression);
    case "map": return expression.entries.every((entry) => isConstantExpression(entry.value));
    case "unary":
    case "cast":
    case "is_null": return isConstantExpression(expression.value);
    case "binary": return isConstantExpression(expression.left) && isConstantExpression(expression.right);
    case "between": return isConstantExpression(expression.value) && isConstantExpression(expression.lower) && isConstantExpression(expression.upper);
    case "call": return expression.name.toUpperCase() !== "NOW" && expression.args.every(isConstantExpression);
    case "case": return expression.branches.every((branch) => isConstantExpression(branch.when) && isConstantExpression(branch.then))
      && (!expression.otherwise || isConstantExpression(expression.otherwise));
    case "field":
    case "star":
    case "subquery": return false;
  }
}

function isSparklineTimeExpression(expression: Expr): boolean {
  switch (expression.kind) {
    case "literal": return true;
    case "list": return expression.values.every(isSparklineTimeExpression);
    case "tuple": return expression.values.every(isSparklineTimeExpression);
    case "map": return expression.entries.every((entry) => isSparklineTimeExpression(entry.value));
    case "unary":
    case "cast":
    case "is_null": return isSparklineTimeExpression(expression.value);
    case "binary": return isSparklineTimeExpression(expression.left) && isSparklineTimeExpression(expression.right);
    case "between": return isSparklineTimeExpression(expression.value) && isSparklineTimeExpression(expression.lower)
      && isSparklineTimeExpression(expression.upper);
    case "call": return expression.args.every(isSparklineTimeExpression);
    case "case": return expression.branches.every((branch) => isSparklineTimeExpression(branch.when) && isSparklineTimeExpression(branch.then))
      && (!expression.otherwise || isSparklineTimeExpression(expression.otherwise));
    case "field":
    case "star":
    case "subquery": return false;
  }
}

const esqlBucketNumericTypes = new Set([
  "byte", "short", "integer", "long", "unsigned_long", "half_float", "scaled_float", "float", "double",
]);
const esqlBucketHistogramTypes = new Set(["tdigest", "exponential_histogram"]);

function bucketSpan(type: EsqlTimeSpan["type"], count: number, unit: EsqlTimeSpan["unit"]): EsqlTimeSpan {
  return { __esqlTimeSpan: true, type, count, unit };
}

function bucketConstantValue(expression: Expr, label: string, options: ExpressionEvaluationOptions): unknown {
  if (!isConstantExpression(expression)) throw badRequest(`ES|QL BUCKET ${label} must be constant`);
  return evaluate(expression, {}, options);
}

function dateBucketBound(value: unknown, fieldType: string, timeZone: string): bigint | null {
  const timestamp = epochNanoseconds(value, timeZone);
  if (timestamp === null) return null;
  return fieldType === "date" ? floorDivide(timestamp, 1_000_000n) * 1_000_000n : timestamp;
}

function bucketTimeZoneParts(timestamp: number, timeZone: string): Date {
  const offset = timeZoneOffsetMilliseconds(timestamp, timeZone);
  return new Date(timestamp + offset);
}

function dateBucketStart(timestamp: number, span: EsqlTimeSpan, timeZone: string): number {
  if (!Number.isFinite(timestamp) || !Number.isSafeInteger(timestamp)) {
    throw badRequest("ES|QL BUCKET date is outside the supported range");
  }
  const offset = timeZoneOffsetMilliseconds(timestamp, timeZone);
  const local = bucketTimeZoneParts(timestamp, timeZone);
  const count = span.count;
  if (!Number.isSafeInteger(count) || count < 1) throw badRequest("ES|QL BUCKET interval must be positive");
  if (span.type === "time_duration") {
    const unitMilliseconds: Partial<Record<EsqlTimeSpan["unit"], number>> = {
      hour: 3_600_000, minute: 60_000, second: 1_000, millisecond: 1,
    };
    const unit = unitMilliseconds[span.unit];
    if (unit === undefined) throw badRequest("ES|QL BUCKET has an invalid fixed interval");
    const interval = count * unit;
    if (!Number.isSafeInteger(interval) || interval < 1) throw badRequest("ES|QL BUCKET interval is outside the supported range");
    const localRounded = Math.floor(local.getTime() / interval) * interval;
    return zonedLocalDateTimeToEpoch(new Date(localRounded), timeZone, offset);
  }
  if (span.unit === "year") {
    const year = Math.floor(local.getUTCFullYear() / count) * count;
    local.setUTCFullYear(year, 0, 1);
  } else if (span.unit === "quarter" || span.unit === "month") {
    const months = count * (span.unit === "quarter" ? 3 : 1);
    const monthIndex = local.getUTCFullYear() * 12 + local.getUTCMonth();
    const roundedMonthIndex = Math.floor(monthIndex / months) * months;
    local.setUTCFullYear(Math.floor(roundedMonthIndex / 12), ((roundedMonthIndex % 12) + 12) % 12, 1);
  } else if (span.unit === "week") {
    const days = Math.floor(Date.UTC(local.getUTCFullYear(), local.getUTCMonth(), local.getUTCDate()) / 86_400_000);
    const weekStart = 4 + Math.floor((days - 4) / (7 * count)) * 7 * count;
    local.setTime(weekStart * 86_400_000);
  } else if (span.unit === "day") {
    const days = Math.floor(Date.UTC(local.getUTCFullYear(), local.getUTCMonth(), local.getUTCDate()) / 86_400_000);
    local.setTime(Math.floor(days / count) * count * 86_400_000);
  } else {
    throw badRequest("ES|QL BUCKET has an invalid calendar interval");
  }
  local.setUTCHours(0, 0, 0, 0);
  return zonedLocalDateTimeToEpoch(local, timeZone, offset);
}

function advanceDateBucket(timestamp: number, span: EsqlTimeSpan, timeZone: string): number {
  if (span.type === "time_duration") {
    const unitMilliseconds: Partial<Record<EsqlTimeSpan["unit"], number>> = {
      hour: 3_600_000, minute: 60_000, second: 1_000, millisecond: 1,
    };
    const unit = unitMilliseconds[span.unit];
    if (unit === undefined) throw badRequest("ES|QL BUCKET has an invalid fixed interval");
    const next = timestamp + span.count * unit;
    if (!Number.isSafeInteger(next) || next <= timestamp) throw badRequest("ES|QL BUCKET interval is outside the supported range");
    return next;
  }
  const offset = timeZoneOffsetMilliseconds(timestamp, timeZone);
  const local = bucketTimeZoneParts(timestamp, timeZone);
  if (span.unit === "year") local.setUTCFullYear(local.getUTCFullYear() + span.count);
  else if (span.unit === "quarter") local.setUTCMonth(local.getUTCMonth() + span.count * 3);
  else if (span.unit === "month") local.setUTCMonth(local.getUTCMonth() + span.count);
  else if (span.unit === "week") local.setUTCDate(local.getUTCDate() + span.count * 7);
  else if (span.unit === "day") local.setUTCDate(local.getUTCDate() + span.count);
  else throw badRequest("ES|QL BUCKET has an invalid calendar interval");
  const next = zonedLocalDateTimeToEpoch(local, timeZone, offset);
  if (!Number.isSafeInteger(next) || next <= timestamp) throw badRequest("ES|QL BUCKET interval is outside the supported range");
  return next;
}

function numericBucketInterval(from: number, to: number, bucketCount: number): number {
  const raw = (to - from) / bucketCount;
  if (!Number.isFinite(raw) || raw <= 0) throw badRequest("ES|QL BUCKET range is outside the supported numeric range");
  const power = 10 ** Math.ceil(Math.log10(raw));
  const interval = raw < power / 2 ? power / 2 : power;
  if (!Number.isFinite(interval) || interval <= 0) throw badRequest("ES|QL BUCKET could not determine a numeric interval");
  return interval;
}

function autoDateBucketInterval(from: bigint, to: bigint, bucketCount: number, timeZone: string): EsqlTimeSpan {
  const fromMilliseconds = Number(floorDivide(from, 1_000_000n));
  const toMilliseconds = Number(floorDivide(to, 1_000_000n));
  if (!Number.isSafeInteger(fromMilliseconds) || !Number.isSafeInteger(toMilliseconds)) {
    throw badRequest("ES|QL BUCKET date range is outside the supported range");
  }
  const candidates = [
    bucketSpan("time_duration", 1, "millisecond"), bucketSpan("time_duration", 10, "millisecond"),
    bucketSpan("time_duration", 50, "millisecond"), bucketSpan("time_duration", 100, "millisecond"),
    bucketSpan("time_duration", 1, "second"), bucketSpan("time_duration", 5, "second"),
    bucketSpan("time_duration", 10, "second"), bucketSpan("time_duration", 30, "second"),
    bucketSpan("time_duration", 1, "minute"), bucketSpan("time_duration", 5, "minute"),
    bucketSpan("time_duration", 10, "minute"), bucketSpan("time_duration", 30, "minute"),
    bucketSpan("time_duration", 1, "hour"), bucketSpan("time_duration", 3, "hour"),
    bucketSpan("time_duration", 12, "hour"), bucketSpan("date_period", 1, "day"),
    bucketSpan("date_period", 1, "week"), bucketSpan("date_period", 1, "month"),
    bucketSpan("date_period", 1, "year"),
  ];
  for (const candidate of candidates) {
    let current = dateBucketStart(fromMilliseconds, candidate, timeZone);
    let count = 0;
    while (BigInt(current) * 1_000_000n < to) {
      count += 1;
      if (count > bucketCount) break;
      current = advanceDateBucket(current, candidate, timeZone);
    }
    if (count <= bucketCount) return candidate;
  }
  return candidates.at(-1)!;
}

function bucketOptions(expression: Expr | undefined, options: ExpressionEvaluationOptions): boolean {
  if (!expression || expression.kind !== "map") throw badRequest("ES|QL BUCKET options must be a map");
  const keys = new Set<string>();
  let includeEmptyBuckets = false;
  for (const entry of expression.entries) {
    if (keys.has(entry.key)) throw badRequest(`ES|QL BUCKET option [${entry.key}] is specified more than once`);
    keys.add(entry.key);
    if (entry.key !== "include_empty_buckets") throw badRequest(`ES|QL BUCKET option [${entry.key}] is not supported`);
    const value = bucketConstantValue(entry.value, "options", options);
    if (typeof value !== "boolean") throw badRequest("ES|QL BUCKET [include_empty_buckets] must be a boolean");
    includeEmptyBuckets = value;
  }
  return includeEmptyBuckets;
}

function buildEsqlBucketSpec(
  expression: Expr,
  columns: EsqlColumn[],
  options: ExpressionEvaluationOptions,
): EsqlBucketSpec {
  if (expression.kind !== "call" || expression.name.toUpperCase() !== "BUCKET") {
    throw badRequest("ES|QL BUCKET requires a grouping expression");
  }
  if (![2, 4, 5].includes(expression.args.length) || !expression.args[0] || !expression.args[1]) {
    throw badRequest("ES|QL BUCKET requires two arguments or a target count with range bounds");
  }
  const fieldType = inferredExpressionType(expression.args[0], columns);
  const dateField = fieldType === "date" || fieldType === "date_nanos";
  const numericField = esqlBucketNumericTypes.has(fieldType);
  const histogramField = esqlBucketHistogramTypes.has(fieldType);
  if (!dateField && !numericField && !histogramField) {
    throw badRequest(`ES|QL BUCKET requires a date, numeric, or histogram field, found [${fieldType}]`);
  }
  const hasRange = expression.args.length >= 4;
  const includeEmptyBuckets = expression.args.length === 5 ? bucketOptions(expression.args[4], options) : false;
  if (histogramField && includeEmptyBuckets) {
    throw badRequest("ES|QL BUCKET [include_empty_buckets] is not supported for histogram fields");
  }
  const timeZone = options.timeZone ?? "UTC";
  if (!hasRange) {
    const value = bucketConstantValue(expression.args[1], "interval", options);
    if (dateField) {
      const interval = parseEsqlTimeSpan(value);
      if (!interval || interval.count <= 0) throw badRequest("ES|QL BUCKET date interval must be a positive date period or time duration");
      return { fieldType, interval, includeEmptyBuckets };
    }
    const interval = typeof value === "number" ? value : Number.NaN;
    if (!Number.isFinite(interval) || interval <= 0) throw badRequest("ES|QL BUCKET numeric interval must be positive");
    return { fieldType, interval, includeEmptyBuckets };
  }
  const bucketValue = bucketConstantValue(expression.args[1], "interval or target bucket count", options);
  const fromValue = bucketConstantValue(expression.args[2]!, "range start", options);
  const toValue = bucketConstantValue(expression.args[3]!, "range end", options);
  if (dateField) {
    const from = dateBucketBound(fromValue, fieldType, timeZone);
    const to = dateBucketBound(toValue, fieldType, timeZone);
    if (from === null || to === null || from >= to) throw badRequest("ES|QL BUCKET date range must have valid bounds with start before end");
    const explicitInterval = parseEsqlTimeSpan(bucketValue);
    if (explicitInterval) {
      if (explicitInterval.count <= 0) throw badRequest("ES|QL BUCKET date interval must be positive");
      return { fieldType, interval: explicitInterval, from, to, includeEmptyBuckets };
    }
    if (typeof bucketValue !== "number" || !Number.isSafeInteger(bucketValue) || bucketValue < 1) {
      throw badRequest("ES|QL BUCKET date target bucket count must be a positive integer or date interval");
    }
    const interval = autoDateBucketInterval(from, to, bucketValue, timeZone);
    return { fieldType, interval, from, to, includeEmptyBuckets };
  }
  if (typeof bucketValue !== "number" || !Number.isSafeInteger(bucketValue) || bucketValue < 1) {
    throw badRequest("ES|QL BUCKET target bucket count must be a positive integer");
  }
  const from = typeof fromValue === "number" ? fromValue : Number.NaN;
  const to = typeof toValue === "number" ? toValue : Number.NaN;
  if (!Number.isFinite(from) || !Number.isFinite(to) || from >= to) {
    throw badRequest("ES|QL BUCKET numeric range must have finite bounds with start before end");
  }
  return { fieldType, interval: numericBucketInterval(from, to, bucketValue), from, to, includeEmptyBuckets };
}

function numericBucketStart(value: number, interval: number): number {
  const rounded = Math.floor(value / interval) * interval;
  return Number(rounded.toPrecision(15));
}

interface EsqlHistogramCentroid {
  mean: number;
  count: number;
}

interface EsqlExponentialHistogramEntry {
  center: number;
  count: number;
}

function esqlHistogramObject(value: unknown): Record<string, unknown> | null {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : null;
}

function esqlHistogramCentroids(value: unknown): EsqlHistogramCentroid[] {
  const histogram = esqlHistogramObject(value);
  if (!histogram || !Array.isArray(histogram.centroids) || !Array.isArray(histogram.counts)
    || histogram.centroids.length !== histogram.counts.length) return [];
  const counts = histogram.counts as unknown[];
  const centroids = histogram.centroids.flatMap((rawMean, index) => {
    const mean = Number(rawMean);
    const count = Number(counts[index]);
    return Number.isFinite(mean) && Number.isFinite(count) && count > 0 ? [{ mean, count }] : [];
  }).sort((left, right) => left.mean - right.mean);
  const merged: EsqlHistogramCentroid[] = [];
  for (const centroid of centroids) {
    const previous = merged.at(-1);
    if (previous?.mean === centroid.mean) previous.count += centroid.count;
    else merged.push({ ...centroid });
  }
  return merged;
}

function esqlHistogramCount(value: unknown, fieldType: string): number {
  if (fieldType === "tdigest") {
    return esqlHistogramCentroids(value).reduce((total, centroid) => total + centroid.count, 0);
  }
  const histogram = esqlHistogramObject(value);
  if (!histogram) return 0;
  const zero = esqlHistogramObject(histogram.zero);
  const positive = esqlHistogramObject(histogram.positive);
  const negative = esqlHistogramObject(histogram.negative);
  const bucketCounts = [
    ...(Array.isArray(positive?.counts) ? positive.counts : []),
    ...(Array.isArray(negative?.counts) ? negative.counts : []),
    zero?.count ?? 0,
  ];
  return bucketCounts.reduce<number>((total, rawCount) => {
    const count = Number(rawCount);
    return Number.isFinite(count) && count > 0 ? total + count : total;
  }, 0);
}

function tdigestCdf(value: number, centroids: EsqlHistogramCentroid[], minValue: number, maxValue: number): number {
  const totalWeight = centroids.reduce((total, centroid) => total + centroid.count, 0);
  if (totalWeight <= 0 || centroids.length === 0) return 0;
  if (centroids.length === 1) {
    if (value < minValue) return 0;
    if (value > maxValue) return 1;
    return 0.5;
  }
  if (value < minValue) return 0;
  if (value === minValue) {
    const weight = centroids.filter((centroid) => centroid.mean === value).reduce((total, centroid) => total + centroid.count, 0);
    return weight / 2 / totalWeight;
  }
  if (value > maxValue) return 1;
  if (value === maxValue) {
    const weight = [...centroids].reverse().reduce((total, centroid) => centroid.mean === value ? total + centroid.count : total, 0);
    return (totalWeight - weight / 2) / totalWeight;
  }
  const interpolate = (point: number, lower: number, upper: number): number => (point - lower) / (upper - lower);
  const first = centroids[0]!;
  const second = centroids[1]!;
  const leftWidth = (second.mean - first.mean) / 2;
  if (value < first.mean) {
    return Math.max(first.count * interpolate(value, first.mean - leftWidth, first.mean + leftWidth) / totalWeight, 0);
  }
  let weightSoFar = 0;
  for (let index = 0; index < centroids.length - 1; index += 1) {
    const left = centroids[index]!;
    const right = centroids[index + 1]!;
    if (left.mean <= value && value < right.mean) {
      const halfLeftWeight = left.count / 2;
      const weightBetween = halfLeftWeight + right.count / 2;
      const rank = weightSoFar + halfLeftWeight + weightBetween * interpolate(value, left.mean, right.mean);
      return rank / totalWeight;
    }
    weightSoFar += left.count;
  }
  const last = centroids.at(-1)!;
  const previous = centroids.at(-2)!;
  const rightWidth = (last.mean - previous.mean) / 2;
  if (value < last.mean + rightWidth) {
    return (weightSoFar + last.count * interpolate(value, last.mean - rightWidth, last.mean + rightWidth)) / totalWeight;
  }
  return 1;
}

function exponentialHistogramPoint(index: number, scale: number): number {
  const scaleFactor = 2 ** -scale;
  const histogramBase = 2 ** scaleFactor;
  if (!Number.isFinite(histogramBase)) return index >= 0 ? Number.POSITIVE_INFINITY : 0;
  const upperBound = Math.exp(Math.LN2 * (index + 1) * scaleFactor);
  return 2 / (histogramBase + 1) * upperBound;
}

function esqlExponentialHistogramEntries(
  value: unknown,
  bounds?: { min: number; max: number },
): EsqlExponentialHistogramEntry[] {
  const histogram = esqlHistogramObject(value);
  if (!histogram || !Number.isSafeInteger(histogram.scale)) return [];
  const scale = Number(histogram.scale);
  if (scale < -11 || scale > 38) return [];
  const zero = esqlHistogramObject(histogram.zero);
  const positive = esqlHistogramObject(histogram.positive);
  const negative = esqlHistogramObject(histogram.negative);
  const entries: EsqlExponentialHistogramEntry[] = [];
  const readBuckets = (source: Record<string, unknown> | null, sign: number): void => {
    if (!source || !Array.isArray(source.indices) || !Array.isArray(source.counts)
      || source.indices.length !== source.counts.length) return;
    for (let index = 0; index < source.indices.length; index += 1) {
      const bucketIndex = Number(source.indices[index]);
      const count = Number(source.counts[index]);
      if (!Number.isSafeInteger(bucketIndex) || !Number.isFinite(count) || count <= 0) continue;
      entries.push({ center: sign * exponentialHistogramPoint(bucketIndex, scale), count });
    }
  };
  readBuckets(negative, -1);
  if (Number(zero?.count) > 0) entries.push({ center: 0, count: Number(zero!.count) });
  readBuckets(positive, 1);
  if (entries.length === 0) return [];

  const candidateMin = entries.reduce((minimum, entry) => Math.min(minimum, entry.center), Number.POSITIVE_INFINITY);
  const candidateMax = entries.reduce((maximum, entry) => Math.max(maximum, entry.center), Number.NEGATIVE_INFINITY);
  const min = bounds?.min ?? (typeof histogram.min === "number" && Number.isFinite(histogram.min) ? histogram.min : candidateMin);
  const max = bounds?.max ?? (typeof histogram.max === "number" && Number.isFinite(histogram.max) ? histogram.max : candidateMax);
  if (min > max) return [];
  return entries.map(({ center, count }) => ({ center: Math.min(max, Math.max(min, center)), count }))
    .sort((left, right) => left.center - right.center);
}

function esqlHistogramConversionCentroids(value: unknown): EsqlHistogramCentroid[] {
  const histogram = esqlHistogramObject(value);
  if (!histogram) return [];
  if (Array.isArray(histogram.centroids) && Array.isArray(histogram.counts)) return esqlHistogramCentroids(histogram);
  if (Array.isArray(histogram.values) && Array.isArray(histogram.counts)) {
    return esqlHistogramCentroids({ centroids: histogram.values, counts: histogram.counts });
  }
  return esqlExponentialHistogramEntries(value).map(({ center, count }) => ({ mean: center, count }));
}

function esqlHistogramConversionSum(value: unknown, centroids: EsqlHistogramCentroid[]): number {
  const histogram = esqlHistogramObject(value);
  if (typeof histogram?.sum === "number" && Number.isFinite(histogram.sum)) return histogram.sum;
  return centroids.reduce((sum, centroid) => sum + centroid.mean * centroid.count, 0);
}

function toEsqlTDigest(value: unknown): unknown {
  if (value === null || value === undefined) return null;
  const histogram = esqlHistogramObject(value);
  if (!histogram) return null;
  if (Array.isArray(histogram.centroids) && Array.isArray(histogram.counts)) return value;

  const centroids = esqlHistogramConversionCentroids(value);
  const result: Record<string, unknown> = {
    centroids: centroids.map(({ mean }) => mean),
    counts: centroids.map(({ count }) => count),
    sum: esqlHistogramConversionSum(value, centroids),
  };
  const min = typeof histogram.min === "number" && Number.isFinite(histogram.min)
    ? histogram.min : centroids[0]?.mean;
  const max = typeof histogram.max === "number" && Number.isFinite(histogram.max)
    ? histogram.max : centroids.at(-1)?.mean;
  if (min !== undefined) result.min = min;
  if (max !== undefined) result.max = max;
  return result;
}

function toEsqlExponentialHistogram(value: unknown): unknown {
  if (value === null || value === undefined) return null;
  const histogram = esqlHistogramObject(value);
  if (!histogram) return null;
  if (Number.isSafeInteger(histogram.scale)) return value;

  const centroids = esqlHistogramConversionCentroids(value);
  if (centroids.length === 0) return { scale: 38 };
  const scale = 38;
  const scaleFactor = 2 ** scale;
  const positive = new Map<number, number>();
  const negative = new Map<number, number>();
  let zeroCount = 0;
  for (const { mean, count } of centroids) {
    if (mean === 0) {
      zeroCount += count;
      continue;
    }
    const index = Math.ceil(Math.log2(Math.abs(mean)) * scaleFactor) - 1;
    if (!Number.isSafeInteger(index)) continue;
    const buckets = mean < 0 ? negative : positive;
    buckets.set(index, (buckets.get(index) ?? 0) + count);
  }
  const result: Record<string, unknown> = { scale };
  const sum = esqlHistogramConversionSum(value, centroids);
  if (Number.isFinite(sum)) result.sum = sum;
  const min = typeof histogram.min === "number" && Number.isFinite(histogram.min) ? histogram.min : centroids[0]!.mean;
  const max = typeof histogram.max === "number" && Number.isFinite(histogram.max) ? histogram.max : centroids.at(-1)!.mean;
  result.min = min;
  result.max = max;
  if (zeroCount > 0) result.zero = { threshold: 0, count: zeroCount };
  for (const [name, buckets] of [["negative", negative], ["positive", positive]] as const) {
    if (buckets.size === 0) continue;
    const indices = [...buckets.keys()].sort((left, right) => left - right);
    result[name] = { indices, counts: indices.map((index) => buckets.get(index)!) };
  }
  return result;
}

function esqlHistogramBounds(value: unknown, fieldType: string): { min: number; max: number } | null {
  const histogram = esqlHistogramObject(value);
  if (!histogram || esqlHistogramCount(value, fieldType) <= 0) return null;
  if (fieldType === "tdigest") {
    const centroids = esqlHistogramCentroids(value);
    if (centroids.length === 0) return null;
    return {
      min: typeof histogram.min === "number" && Number.isFinite(histogram.min) ? histogram.min : centroids[0]!.mean,
      max: typeof histogram.max === "number" && Number.isFinite(histogram.max) ? histogram.max : centroids.at(-1)!.mean,
    };
  }
  const entries = esqlExponentialHistogramEntries(value);
  if (entries.length === 0) return null;
  return {
    min: typeof histogram.min === "number" && Number.isFinite(histogram.min) ? histogram.min : entries[0]!.center,
    max: typeof histogram.max === "number" && Number.isFinite(histogram.max) ? histogram.max : entries.at(-1)!.center,
  };
}

function esqlHistogramSum(value: unknown, fieldType: string): number | null {
  const histogram = esqlHistogramObject(value);
  if (!histogram || esqlHistogramCount(value, fieldType) <= 0) return null;
  if (typeof histogram.sum === "number" && Number.isFinite(histogram.sum)) return histogram.sum;
  if (fieldType === "tdigest") {
    return esqlHistogramCentroids(value).reduce((sum, centroid) => sum + centroid.mean * centroid.count, 0);
  }
  return esqlExponentialHistogramEntries(value).reduce((sum, entry) => sum + entry.center * entry.count, 0);
}

function esqlHistogramWeightedAverage(left: number, leftWeight: number, right: number, rightWeight: number): number {
  const totalWeight = leftWeight + rightWeight;
  if (totalWeight === 0) return Number.NaN;
  return left + ((right - left) * rightWeight) / totalWeight;
}

function tdigestQuantile(
  percentile: number,
  centroids: EsqlHistogramCentroid[],
  min: number,
  max: number,
): number | null {
  const totalWeight = centroids.reduce((total, centroid) => total + centroid.count, 0);
  if (totalWeight <= 0 || centroids.length === 0) return null;
  if (centroids.length === 1) return centroids[0]!.mean;
  const index = (percentile / 100) * totalWeight;
  if (index < 0) return min;
  if (index >= totalWeight) return max;

  let weightSoFar = centroids[0]!.count / 2;
  const first = centroids[0]!;
  if (first.count > 1 && index < weightSoFar) {
    return esqlHistogramWeightedAverage(min, weightSoFar - index, first.mean, index);
  }
  const last = centroids.at(-1)!;
  if (last.count > 1 && totalWeight - index <= last.count / 2) {
    const denominator = last.count / 2 - 1;
    return denominator <= 0
      ? max
      : max - ((totalWeight - index - 1) / denominator) * (max - last.mean);
  }
  for (let position = 0; position < centroids.length - 1; position += 1) {
    const left = centroids[position]!;
    const right = centroids[position + 1]!;
    const between = (left.count + right.count) / 2;
    if (weightSoFar + between > index) {
      const leftWeight = index - weightSoFar;
      const rightWeight = weightSoFar + between - index;
      return esqlHistogramWeightedAverage(left.mean, rightWeight, right.mean, leftWeight);
    }
    weightSoFar += between;
  }
  const lastWeight = last.count / 2;
  const leftWeight = index - weightSoFar;
  const rightWeight = lastWeight - leftWeight;
  return esqlHistogramWeightedAverage(last.mean, leftWeight, max, rightWeight);
}

function mergedExponentialHistogramEntries(histograms: unknown[]): EsqlExponentialHistogramEntry[] {
  const values = histograms.map((value) => esqlHistogramObject(value))
    .filter((value): value is Record<string, unknown> => value !== null && Number.isSafeInteger(value.scale)
      && Number(value.scale) >= -11 && Number(value.scale) <= 38
      && esqlHistogramCount(value, "exponential_histogram") > 0);
  if (values.length === 0) return [];
  const scale = Math.min(...values.map((value) => Number(value.scale)));
  const buckets = new Map<string, { index: number; sign: number; count: number }>();
  let zeroCount = 0;
  let min = Number.POSITIVE_INFINITY;
  let max = Number.NEGATIVE_INFINITY;
  for (const histogram of values) {
    if (typeof histogram.min === "number" && Number.isFinite(histogram.min)) min = Math.min(min, histogram.min);
    if (typeof histogram.max === "number" && Number.isFinite(histogram.max)) max = Math.max(max, histogram.max);
    const zero = esqlHistogramObject(histogram.zero);
    const rawZeroCount = Number(zero?.count);
    if (Number.isFinite(rawZeroCount) && rawZeroCount > 0) zeroCount += rawZeroCount;
    const divisor = 2 ** (Number(histogram.scale) - scale);
    for (const [name, sign] of [["negative", -1], ["positive", 1]] as const) {
      const source = esqlHistogramObject(histogram[name]);
      if (!source || !Array.isArray(source.indices) || !Array.isArray(source.counts)
        || source.indices.length !== source.counts.length) continue;
      for (let position = 0; position < source.indices.length; position += 1) {
        const index = Number(source.indices[position]);
        const count = Number(source.counts[position]);
        if (!Number.isSafeInteger(index) || !Number.isFinite(count) || count <= 0) continue;
        const rebinnedIndex = Math.floor(index / divisor);
        if (!Number.isSafeInteger(rebinnedIndex)) continue;
        const key = `${sign}:${rebinnedIndex}`;
        const bucket = buckets.get(key);
        if (bucket) bucket.count += count;
        else buckets.set(key, { index: rebinnedIndex, sign, count });
      }
    }
  }
  const entries: EsqlExponentialHistogramEntry[] = [...buckets.values()].map(({ index, sign, count }) => ({
    center: sign * exponentialHistogramPoint(index, scale),
    count,
  }));
  if (zeroCount > 0) entries.push({ center: 0, count: zeroCount });
  if (entries.length === 0) return [];
  const candidateMin = entries.reduce((minimum, entry) => Math.min(minimum, entry.center), Number.POSITIVE_INFINITY);
  const candidateMax = entries.reduce((maximum, entry) => Math.max(maximum, entry.center), Number.NEGATIVE_INFINITY);
  if (!Number.isFinite(min)) min = candidateMin;
  if (!Number.isFinite(max)) max = candidateMax;
  if (min > max) return [];
  return entries.map(({ center, count }) => ({ center: Math.min(max, Math.max(min, center)), count }))
    .sort((left, right) => left.center - right.center);
}

function exponentialHistogramQuantile(percentile: number, histograms: unknown[]): number | null {
  const entries = mergedExponentialHistogramEntries(histograms);
  const totalCount = entries.reduce((total, entry) => total + entry.count, 0);
  if (totalCount <= 0) return null;
  const exactRank = (percentile / 100) * (totalCount - 1);
  const lowerRank = Math.floor(exactRank);
  const upperRank = Math.ceil(exactRank);
  const valueAtRank = (rank: number): number => {
    let count = 0;
    for (const entry of entries) {
      count += entry.count;
      if (rank < count) return entry.center;
    }
    return entries.at(-1)!.center;
  };
  const lower = valueAtRank(lowerRank);
  const upper = valueAtRank(upperRank);
  return lower + (upper - lower) * (exactRank - lowerRank);
}

function aggregateEsqlHistogramMetric(
  aggregate: InlineStatsAggregate,
  rows: Array<Record<string, unknown>>,
  options: ExpressionEvaluationOptions,
  columns: EsqlColumn[],
): number | null {
  if (!aggregate.argument) return null;
  const fieldType = inferredExpressionType(aggregate.argument, columns);
  const histograms = rows.map((row) => evaluate(aggregate.argument!, row, options))
    .filter((value) => esqlHistogramObject(value) !== null);
  const nonEmpty = histograms.filter((value) => esqlHistogramCount(value, fieldType) > 0);
  if (aggregate.operation === "SUM" || aggregate.operation === "AVG") {
    const sum = nonEmpty.reduce<number>((total, histogram) => total + (esqlHistogramSum(histogram, fieldType) ?? 0), 0);
    if (nonEmpty.length === 0) return null;
    const count = nonEmpty.reduce<number>((total, histogram) => total + esqlHistogramCount(histogram, fieldType), 0);
    return aggregate.operation === "SUM" ? sum : count > 0 ? sum / count : null;
  }
  if (aggregate.operation === "MIN" || aggregate.operation === "MAX") {
    const bounds = nonEmpty.flatMap((histogram) => {
      const result = esqlHistogramBounds(histogram, fieldType);
      return result ? [result] : [];
    });
    if (bounds.length === 0) return null;
    return aggregate.operation === "MIN"
      ? Math.min(...bounds.map((bound) => bound.min))
      : Math.max(...bounds.map((bound) => bound.max));
  }
  if (aggregate.operation === "MEDIAN" || aggregate.operation === "PERCENTILE") {
    const percentile = aggregate.operation === "MEDIAN" ? 50 : aggregate.parameter;
    if (percentile === undefined) return null;
    if (fieldType === "exponential_histogram") return exponentialHistogramQuantile(percentile, nonEmpty);
    const centroids = nonEmpty.flatMap((histogram) => esqlHistogramCentroids(histogram))
      .sort((left, right) => left.mean - right.mean);
    const merged: EsqlHistogramCentroid[] = [];
    for (const centroid of centroids) {
      const previous = merged.at(-1);
      if (previous?.mean === centroid.mean) previous.count += centroid.count;
      else merged.push({ ...centroid });
    }
    const bounds = nonEmpty.flatMap((histogram) => {
      const result = esqlHistogramBounds(histogram, fieldType);
      return result ? [result] : [];
    });
    if (bounds.length === 0) return null;
    return tdigestQuantile(
      percentile,
      merged,
      Math.min(...bounds.map((bound) => bound.min)),
      Math.max(...bounds.map((bound) => bound.max)),
    );
  }
  return null;
}

function histogramBucketRanges(value: unknown, fieldType: string, interval: number): EsqlRangeValue[] {
  const bucketIndexes = new Set<number>();
  if (fieldType === "tdigest") {
    const histogram = esqlHistogramObject(value);
    const centroids = esqlHistogramCentroids(value);
    if (centroids.length === 0) return [];
    const min = typeof histogram?.min === "number" && Number.isFinite(histogram.min) ? histogram.min : centroids[0]!.mean;
    const max = typeof histogram?.max === "number" && Number.isFinite(histogram.max) ? histogram.max : centroids.at(-1)!.mean;
    const firstIndex = Math.floor(centroids[0]!.mean / interval);
    const lastIndex = Math.floor(centroids.at(-1)!.mean / interval);
    if (!Number.isFinite(firstIndex) || !Number.isFinite(lastIndex)) return [];
    if (lastIndex - firstIndex > 10_000) {
      throw badRequest(`ES|QL BUCKET T-Digest is too large to create buckets of size [${interval}]`);
    }
    for (let index = firstIndex; index <= lastIndex; index += 1) bucketIndexes.add(index);
    if (min > max) return [];
  } else {
    const entries = esqlExponentialHistogramEntries(value);
    for (const entry of entries) {
      const index = Math.floor(entry.center / interval);
      if (Number.isFinite(index)) bucketIndexes.add(index);
    }
  }
  return [...bucketIndexes].sort((left, right) => left - right).map((index) => ({
    __esqlRange: true,
    type: "double_range",
    from: index * interval,
    to: (index + 1) * interval,
  }));
}

function exponentialHistogramRank(value: number, histogramValue: unknown): number {
  const entries = esqlExponentialHistogramEntries(histogramValue);
  const histogram = esqlHistogramObject(histogramValue);
  if (entries.length === 0 || !histogram) return 0;
  const min = typeof histogram.min === "number" && Number.isFinite(histogram.min)
    ? histogram.min : entries[0]!.center;
  const max = typeof histogram.max === "number" && Number.isFinite(histogram.max)
    ? histogram.max : entries.at(-1)!.center;
  if (value < min) return 0;
  if (value > max) return entries.reduce((total, entry) => total + entry.count, 0);
  return entries.reduce((total, entry) => entry.center < value ? total + entry.count : total, 0);
}

function histogramRangeRanks(value: unknown, fieldType: string, range: EsqlRangeValue): { lower: number; upper: number } {
  if (fieldType === "tdigest") {
    const histogram = esqlHistogramObject(value);
    const centroids = esqlHistogramCentroids(value);
    const total = centroids.reduce((count, centroid) => count + centroid.count, 0);
    if (total === 0 || centroids.length === 0) return { lower: 0, upper: 0 };
    const min = typeof histogram?.min === "number" && Number.isFinite(histogram.min) ? histogram.min : centroids[0]!.mean;
    const max = typeof histogram?.max === "number" && Number.isFinite(histogram.max) ? histogram.max : centroids.at(-1)!.mean;
    return {
      lower: tdigestCdf(range.from, centroids, min, max) * total,
      upper: tdigestCdf(range.to, centroids, min, max) * total,
    };
  }
  return {
    lower: exponentialHistogramRank(range.from, value),
    upper: exponentialHistogramRank(range.to, value),
  };
}

function evaluateEsqlBucket(value: unknown, spec: EsqlBucketSpec, timeZone: string): unknown {
  if (value === null || value === undefined) return null;
  if (esqlBucketHistogramTypes.has(spec.fieldType)) {
    if (typeof spec.interval !== "number") return null;
    const ranges = histogramBucketRanges(value, spec.fieldType, spec.interval);
    return ranges.length === 0 ? null : ranges.length === 1 ? ranges[0] : ranges;
  }
  if (spec.fieldType === "date" || spec.fieldType === "date_nanos") {
    const timestamp = epochNanoseconds(value, timeZone);
    if (timestamp === null || typeof spec.interval === "number") return null;
    const milliseconds = Number(floorDivide(timestamp, 1_000_000n));
    const start = dateBucketStart(milliseconds, spec.interval, timeZone);
    return spec.fieldType === "date_nanos" ? BigInt(start) * 1_000_000n : formatEsqlDateValue(start, "date", timeZone);
  }
  const numeric = typeof value === "number" ? value : typeof value === "bigint" ? Number(value) : Number.NaN;
  return Number.isFinite(numeric) && typeof spec.interval === "number" ? numericBucketStart(numeric, spec.interval) : null;
}

function emptyBucketValues(spec: EsqlBucketSpec, timeZone: string, maxRows: number): unknown[] {
  if (!spec.includeEmptyBuckets || spec.from === undefined || spec.to === undefined) return [];
  const values: unknown[] = [];
  if (typeof spec.from === "number" && typeof spec.to === "number" && typeof spec.interval === "number") {
    for (let value = numericBucketStart(spec.from, spec.interval); value < spec.to; value = numericBucketStart(value + spec.interval, spec.interval)) {
      if (values.length >= maxRows) throw badRequest(`ES|QL BUCKET empty buckets exceed the maximum row count [${maxRows}]`);
      values.push(value);
      if (value + spec.interval <= value) throw badRequest("ES|QL BUCKET interval is outside the supported range");
    }
    return values;
  }
  if (typeof spec.from !== "bigint" || typeof spec.to !== "bigint" || typeof spec.interval === "number") return [];
  let current = dateBucketStart(Number(floorDivide(spec.from, 1_000_000n)), spec.interval, timeZone);
  while (BigInt(current) * 1_000_000n < spec.to) {
    if (values.length >= maxRows) throw badRequest(`ES|QL BUCKET empty buckets exceed the maximum row count [${maxRows}]`);
    values.push(spec.fieldType === "date_nanos" ? BigInt(current) * 1_000_000n : formatEsqlDateValue(current, "date", timeZone));
    current = advanceDateBucket(current, spec.interval, timeZone);
  }
  return values;
}

function parseEsqlInferenceTimeout(value: string, functionName: "TEXT_EMBEDDING" | "EMBEDDING"): number {
  const match = /^(\d+(?:\.\d+)?)(nanos|micros|ms|s|m|h|d)$/i.exec(value.trim());
  if (!match) throw badRequest(`ES|QL ${functionName} [timeout] must be a valid duration such as [30s] or [1m]`);
  const scales: Record<string, number> = {
    nanos: 0.000001,
    micros: 0.001,
    ms: 1,
    s: 1_000,
    m: 60_000,
    h: 3_600_000,
    d: 86_400_000,
  };
  const timeoutMs = Number(match[1]) * scales[match[2]!.toLowerCase()]!;
  if (!Number.isFinite(timeoutMs) || timeoutMs < 0 || timeoutMs > 2_147_483_647) {
    throw badRequest(`ES|QL ${functionName} [timeout] must be between [0ms] and [2147483647ms]`);
  }
  return Math.ceil(timeoutMs);
}

function parseTextEmbeddingTimeout(value: string): number {
  return parseEsqlInferenceTimeout(value, "TEXT_EMBEDDING");
}

async function resolveEmbeddingCall(
  expression: Extract<Expr, { kind: "call" }>,
  state: ExpressionParseState,
  options: EsqlExecutionOptions,
): Promise<Expr> {
  if (expression.args.length < 2 || expression.args.length > 3) {
    throw badRequest("ES|QL EMBEDDING requires value, inference_id, and optional options");
  }
  const [inputExpression, inferenceIdExpression, optionsExpression] = expression.args;
  if (!inputExpression || !isConstantExpression(inputExpression)) {
    throw badRequest("ES|QL EMBEDDING value must be constant");
  }
  const input = evaluate(inputExpression, {});
  if (typeof input !== "string") throw badRequest("ES|QL EMBEDDING value must be a string");
  if (!inferenceIdExpression || !isConstantExpression(inferenceIdExpression)) {
    throw badRequest("ES|QL EMBEDDING inference_id must be constant");
  }
  const inferenceId = evaluate(inferenceIdExpression, {});
  if (typeof inferenceId !== "string") throw badRequest("ES|QL EMBEDDING inference_id must be a string");
  if (!options.executeEmbedding) {
    throw badRequest("ES|QL EMBEDDING requires an inference endpoint configured for the [embedding] task");
  }

  let inputType: "text" | "image" | "audio" | "video" | "pdf" = "text";
  let timeoutMs = 30_000;
  if (optionsExpression !== undefined) {
    if (optionsExpression.kind !== "map" || !isConstantExpression(optionsExpression)) {
      throw badRequest("ES|QL EMBEDDING options must be a constant object");
    }
    for (const entry of optionsExpression.entries) {
      const key = entry.key.toLowerCase();
      if (key !== "type" && key !== "timeout") {
        throw badRequest(`ES|QL EMBEDDING does not support option [${key}]`);
      }
      const value = evaluate(entry.value, {});
      if (typeof value !== "string") throw badRequest(`ES|QL EMBEDDING option [${key}] must be a string`);
      if (key === "type") {
        const normalizedType = value.toLowerCase();
        if (!new Set(["text", "image", "audio", "video", "pdf"]).has(normalizedType)) {
          throw badRequest(`Invalid options for EMBEDDING: Unsupported type [${value}], must be one of [text, image, audio, video, pdf]`);
        }
        inputType = normalizedType as typeof inputType;
      } else {
        timeoutMs = parseEsqlInferenceTimeout(value, "EMBEDDING");
      }
    }
  }

  const cacheKey = JSON.stringify([inferenceId, inputType, input, timeoutMs]);
  const cache = state.embeddingCache ??= new Map<string, Promise<number[]>>();
  let embedding = cache.get(cacheKey);
  if (!embedding) {
    embedding = options.executeEmbedding(inferenceId, inputType, input, timeoutMs);
    cache.set(cacheKey, embedding);
  }
  const vector = await embedding;
  if (!Array.isArray(vector) || vector.length === 0 || vector.some((value) => typeof value !== "number" || !Number.isFinite(value))) {
    throw new ApiError(502, "inference_exception", "embedding inference service returned an invalid dense vector");
  }
  const resolved: Expr = { kind: "literal", value: vector };
  (state.vectorInferenceIdsByExpression ??= new WeakMap()).set(resolved, new Set([inferenceId]));
  return resolved;
}

function esqlVectorInferenceIds(expression: Expr, state: ExpressionParseState, ids = new Set<string>()): Set<string> {
  if (expression.kind === "field") {
    for (const inferenceId of state.vectorInferenceIdsByField?.get(expression.name) ?? []) ids.add(inferenceId);
    return ids;
  }
  if (expression.kind === "literal") {
    for (const inferenceId of state.vectorInferenceIdsByExpression?.get(expression) ?? []) ids.add(inferenceId);
    return ids;
  }
  if (expression.kind === "call") {
    const name = expression.name.toUpperCase();
    if (name === "EMBEDDING" || name === "TEXT_EMBEDDING") {
      const inferenceIdExpression = expression.args[1];
      if (inferenceIdExpression && isConstantExpression(inferenceIdExpression)) {
        const inferenceId = evaluate(inferenceIdExpression, {});
        if (typeof inferenceId === "string") ids.add(inferenceId);
      }
      return ids;
    }
    for (const argument of expression.args) esqlVectorInferenceIds(argument, state, ids);
    return ids;
  }
  if (expression.kind === "case") {
    for (const branch of expression.branches) esqlVectorInferenceIds(branch.then, state, ids);
    if (expression.otherwise) esqlVectorInferenceIds(expression.otherwise, state, ids);
    return ids;
  }
  if (expression.kind === "list" || expression.kind === "tuple") {
    for (const value of expression.values) esqlVectorInferenceIds(value, state, ids);
  } else if (expression.kind === "map") {
    for (const entry of expression.entries) esqlVectorInferenceIds(entry.value, state, ids);
  } else if (expression.kind === "unary" || expression.kind === "cast" || expression.kind === "is_null") {
    esqlVectorInferenceIds(expression.value, state, ids);
  } else if (expression.kind === "binary") {
    esqlVectorInferenceIds(expression.left, state, ids);
    esqlVectorInferenceIds(expression.right, state, ids);
  } else if (expression.kind === "between") {
    esqlVectorInferenceIds(expression.value, state, ids);
    esqlVectorInferenceIds(expression.lower, state, ids);
    esqlVectorInferenceIds(expression.upper, state, ids);
  }
  return ids;
}

function rememberEsqlVectorInferenceIds(field: string, expression: Expr, state: ExpressionParseState): Set<string> {
  const inferenceIds = esqlVectorInferenceIds(expression, state);
  const fields = state.vectorInferenceIdsByField ??= new Map();
  if (inferenceIds.size > 0) fields.set(field, inferenceIds);
  else fields.delete(field);
  return inferenceIds;
}

function inferenceSimilarities(
  inferenceIds: Set<string>,
  options: EsqlExecutionOptions,
): Set<string> {
  return new Set([...inferenceIds]
    .map((inferenceId) => options.resolveInferenceSimilarity?.(inferenceId)?.toLocaleLowerCase("en-US"))
    .filter((similarity): similarity is string => typeof similarity === "string" && similarity.length > 0));
}

async function resolveInferenceCalls(
  expression: Expr,
  state: ExpressionParseState,
  options: EsqlExecutionOptions,
): Promise<Expr> {
  if (expression.kind === "call") {
    const functionName = expression.name.toUpperCase();
    if (functionName === "EMBEDDING") return resolveEmbeddingCall(expression, state, options);
    if (functionName === "TEXT_EMBEDDING") {
      if (expression.args.length < 2 || expression.args.length > 3) {
        throw badRequest("ES|QL TEXT_EMBEDDING requires text, inference_id, and optional options");
      }
      const [textExpression, inferenceIdExpression, optionsExpression] = expression.args;
      if (!textExpression || !isConstantExpression(textExpression)) {
        throw badRequest("ES|QL TEXT_EMBEDDING text must be constant");
      }
      const input = evaluate(textExpression, {});
      if (typeof input !== "string") throw badRequest("ES|QL TEXT_EMBEDDING text must be a string");
      if (!inferenceIdExpression || !isConstantExpression(inferenceIdExpression)) {
        throw badRequest("ES|QL TEXT_EMBEDDING inference_id must be constant");
      }
      const inferenceId = evaluate(inferenceIdExpression, {});
      if (typeof inferenceId !== "string") throw badRequest("ES|QL TEXT_EMBEDDING inference_id must be a string");
      if (!options.executeTextEmbedding) {
        throw badRequest("ES|QL TEXT_EMBEDDING requires an inference endpoint configured for the [text_embedding] task");
      }
      let timeoutMs = 30_000;
      if (optionsExpression !== undefined) {
        if (optionsExpression.kind !== "map" || !isConstantExpression(optionsExpression)) {
          throw badRequest("ES|QL TEXT_EMBEDDING options must be a constant object");
        }
        for (const entry of optionsExpression.entries) {
          const key = entry.key.toLowerCase();
          if (key !== "timeout") throw badRequest(`ES|QL TEXT_EMBEDDING does not support option [${key}]`);
          const timeout = evaluate(entry.value, {});
          if (typeof timeout !== "string") {
            throw badRequest("ES|QL TEXT_EMBEDDING [timeout] must be a duration string");
          }
          timeoutMs = parseTextEmbeddingTimeout(timeout);
        }
      }
      const cacheKey = JSON.stringify([inferenceId, input, timeoutMs]);
      const cache = state.textEmbeddingCache ??= new Map<string, Promise<number[]>>();
      let embedding = cache.get(cacheKey);
      if (!embedding) {
        embedding = options.executeTextEmbedding(inferenceId, input, timeoutMs);
        cache.set(cacheKey, embedding);
      }
      const vector = await embedding;
      if (!Array.isArray(vector) || vector.length === 0 || vector.some((value) => typeof value !== "number" || !Number.isFinite(value))) {
        throw new ApiError(502, "inference_exception", "text_embedding inference service returned an invalid dense vector");
      }
      const resolved: Expr = { kind: "literal", value: vector };
      (state.vectorInferenceIdsByExpression ??= new WeakMap()).set(resolved, new Set([inferenceId]));
      return resolved;
    }
    const args: Expr[] = [];
    for (const argument of expression.args) args.push(await resolveInferenceCalls(argument, state, options));
    return { ...expression, args };
  }
  if (expression.kind === "list" || expression.kind === "tuple") {
    const values: Expr[] = [];
    for (const value of expression.values) values.push(await resolveInferenceCalls(value, state, options));
    return { ...expression, values };
  }
  if (expression.kind === "map") {
    const entries: Array<{ key: string; value: Expr }> = [];
    for (const entry of expression.entries) entries.push({ key: entry.key, value: await resolveInferenceCalls(entry.value, state, options) });
    return { ...expression, entries };
  }
  if (expression.kind === "unary" || expression.kind === "cast" || expression.kind === "is_null") {
    return { ...expression, value: await resolveInferenceCalls(expression.value, state, options) };
  }
  if (expression.kind === "binary") {
    return {
      ...expression,
      left: await resolveInferenceCalls(expression.left, state, options),
      right: await resolveInferenceCalls(expression.right, state, options),
    };
  }
  if (expression.kind === "between") {
    return {
      ...expression,
      value: await resolveInferenceCalls(expression.value, state, options),
      lower: await resolveInferenceCalls(expression.lower, state, options),
      upper: await resolveInferenceCalls(expression.upper, state, options),
    };
  }
  if (expression.kind === "case") {
    const branches: Array<{ when: Expr; then: Expr }> = [];
    for (const branch of expression.branches) {
      branches.push({
        when: await resolveInferenceCalls(branch.when, state, options),
        then: await resolveInferenceCalls(branch.then, state, options),
      });
    }
    return {
      ...expression,
      branches,
      ...(expression.otherwise ? { otherwise: await resolveInferenceCalls(expression.otherwise, state, options) } : {}),
    };
  }
  return expression;
}

function validateMathCall(expression: Extract<Expr, { kind: "call" }>): void {
  const name = expression.name.toUpperCase();
  const unary = ["ACOS", "ACOSH", "ASIN", "ASINH", "ATAN", "ATANH", "CBRT", "COS", "COSH", "EXP", "LOG10", "SIGNUM", "SIN", "SINH", "TAN", "TANH", "TO_DEGREES", "TO_RADIANS"];
  const binary = ["ATAN2", "COPY_SIGN", "HYPOT", "SCALB"];
  if (unary.includes(name) && expression.args.length !== 1) {
    throw badRequest(`ES|QL ${name} requires one argument`);
  }
  if (binary.includes(name) && expression.args.length !== 2) {
    throw badRequest(`ES|QL ${name} requires two arguments`);
  }
  if (["E", "PI", "TAU"].includes(name) && expression.args.length !== 0) {
    throw badRequest(`ES|QL ${name} does not accept arguments`);
  }
  if (name === "LOG" && (expression.args.length < 1 || expression.args.length > 2)) {
    throw badRequest("ES|QL LOG requires one or two arguments");
  }
  if (name === "ROUND_TO") {
    if (expression.args.length < 2) throw badRequest("ES|QL ROUND_TO requires a value and at least one rounding point");
    if (expression.args.slice(1).some((point) => !isConstantExpression(point))) {
      throw badRequest("ES|QL ROUND_TO rounding points must be constant");
    }
  }
}

const esqlDecayNumericTypes = new Set([
  "byte", "short", "integer", "long", "unsigned_long", "half_float", "float", "double", "scaled_float",
]);

function validateEsqlDecayCallSyntax(expression: Extract<Expr, { kind: "call" }>): void {
  if (expression.name.toUpperCase() !== "DECAY") return;
  if (expression.args.length < 3 || expression.args.length > 4) {
    throw badRequest("ES|QL DECAY requires a value, an origin, a scale, and optional options");
  }
  for (const [index, name] of [[1, "origin"], [2, "scale"]] as const) {
    if (!isConstantExpression(expression.args[index]!)) throw badRequest(`ES|QL DECAY [${name}] must be constant`);
  }
  const optionsExpression = expression.args[3];
  if (optionsExpression === undefined) return;
  if (optionsExpression.kind !== "map") throw badRequest("ES|QL DECAY options must be a constant map");
  if (!isConstantExpression(optionsExpression)) throw badRequest("ES|QL DECAY options must be a constant map");
  const seen = new Set<string>();
  for (const entry of optionsExpression.entries) {
    if (!["decay", "offset", "type"].includes(entry.key)) {
      throw badRequest(`ES|QL DECAY does not support option [${entry.key}]`);
    }
    if (seen.has(entry.key)) throw badRequest(`ES|QL DECAY option [${entry.key}] is specified more than once`);
    seen.add(entry.key);
  }
}

function validateEsqlScoreCallSyntax(expression: Extract<Expr, { kind: "call" }>): void {
  if (expression.name.toUpperCase() !== "SCORE") return;
  if (expression.args.length !== 1) throw badRequest("ES|QL SCORE requires one boolean expression");
}

function validateEsqlDecayTypes(expression: Extract<Expr, { kind: "call" }>, columns: EsqlColumn[]): string {
  validateEsqlDecayCallSyntax(expression);
  const valueType = inferredExpressionType(expression.args[0]!, columns);
  if (!esqlDecayNumericTypes.has(valueType) && !["date", "datetime", "date_nanos", "geo_point", "cartesian_point"].includes(valueType)) {
    throw badRequest(`ES|QL DECAY value must be numeric, a date, or a spatial point, found [${valueType}]`);
  }
  const originType = inferredExpressionType(expression.args[1]!, columns);
  const scaleType = inferredExpressionType(expression.args[2]!, columns);
  const options = expression.args[3]?.kind === "map" ? expression.args[3] : undefined;
  const optionTypes = new Map(options?.entries.map((entry) => [entry.key, inferredExpressionType(entry.value, columns)]));
  const numericOrigin = esqlDecayNumericTypes.has(originType);
  if (esqlDecayNumericTypes.has(valueType)) {
    if (!numericOrigin) throw badRequest(`ES|QL DECAY origin must be numeric, found [${originType}]`);
    if (!esqlDecayNumericTypes.has(scaleType)) throw badRequest(`ES|QL DECAY scale must be numeric, found [${scaleType}]`);
    const offsetType = optionTypes.get("offset");
    if (offsetType !== undefined && offsetType !== "null" && !esqlDecayNumericTypes.has(offsetType)) {
      throw badRequest(`ES|QL DECAY offset must be numeric, found [${offsetType}]`);
    }
  } else if (["date", "datetime", "date_nanos"].includes(valueType)) {
    if (!["date", "datetime", "date_nanos"].includes(originType)) {
      throw badRequest(`ES|QL DECAY origin must be a date, found [${originType}]`);
    }
    if (scaleType !== "time_duration") throw badRequest(`ES|QL DECAY scale must be a time_duration, found [${scaleType}]`);
    const offsetType = optionTypes.get("offset");
    if (offsetType !== undefined && offsetType !== "null" && offsetType !== "time_duration") {
      throw badRequest(`ES|QL DECAY offset must be a time_duration, found [${offsetType}]`);
    }
  } else if (valueType === "geo_point") {
    if (originType !== "geo_point") throw badRequest(`ES|QL DECAY origin must be a geo_point, found [${originType}]`);
    if (!(["keyword", "text"].includes(scaleType))) throw badRequest(`ES|QL DECAY scale must be a distance string, found [${scaleType}]`);
    const offsetType = optionTypes.get("offset");
    if (offsetType !== undefined && offsetType !== "null" && !["keyword", "text"].includes(offsetType)) {
      throw badRequest(`ES|QL DECAY offset must be a distance string, found [${offsetType}]`);
    }
  } else {
    if (originType !== "cartesian_point") throw badRequest(`ES|QL DECAY origin must be a cartesian_point, found [${originType}]`);
    if (!esqlDecayNumericTypes.has(scaleType)) throw badRequest(`ES|QL DECAY scale must be numeric, found [${scaleType}]`);
    const offsetType = optionTypes.get("offset");
    if (offsetType !== undefined && offsetType !== "null" && !esqlDecayNumericTypes.has(offsetType)) {
      throw badRequest(`ES|QL DECAY offset must be numeric, found [${offsetType}]`);
    }
  }
  const decayType = optionTypes.get("decay");
  if (decayType !== undefined && decayType !== "null" && decayType !== "double") {
    throw badRequest(`ES|QL DECAY [decay] must be a double, found [${decayType}]`);
  }
  const typeOption = options?.entries.find((entry) => entry.key === "type");
  if (typeOption) {
    const type = inferredExpressionType(typeOption.value, columns);
    if (type !== "keyword" && type !== "null") throw badRequest(`ES|QL DECAY [type] must be a keyword, found [${type}]`);
  }
  return valueType;
}

function validateVectorFunctionCall(expression: Extract<Expr, { kind: "call" }>): void {
  const name = expression.name.toUpperCase();
  const arity = name === "V_MAGNITUDE" ? 1 : ["V_COSINE", "V_DOT_PRODUCT", "V_HAMMING", "V_L1_NORM", "V_L2_NORM"].includes(name) ? 2 : undefined;
  if (arity !== undefined && expression.args.length !== arity) {
    throw badRequest(`ES|QL ${name} requires ${arity} argument${arity === 1 ? "" : "s"}`);
  }
}

function isDenseVectorArgument(expression: Expr, columns: EsqlColumn[]): boolean {
  if (expression.kind === "literal" && expression.value == null) return true;
  if (expression.kind === "list") {
    return expression.values.length > 0 && expression.values.every((value) => {
      const type = inferredExpressionType(value, columns);
      return ["byte", "short", "integer", "long", "unsigned_long", "float", "double"].includes(type);
    });
  }
  if (expression.kind === "literal" && Array.isArray(expression.value)) {
    return expression.value.length > 0 && expression.value.every((value) => typeof value === "number" && Number.isFinite(value));
  }
  if (expression.kind === "call" && ["COALESCE", "IFNULL"].includes(expression.name.toUpperCase())) {
    return expression.args.length > 0 && expression.args.every((argument) => isDenseVectorArgument(argument, columns));
  }
  return inferredExpressionType(expression, columns) === "dense_vector";
}

function validateVectorFunctionTypes(expression: Extract<Expr, { kind: "call" }>, columns: EsqlColumn[]): void {
  validateVectorFunctionCall(expression);
  const name = expression.name.toUpperCase();
  if (name !== "V_MAGNITUDE" && !["V_COSINE", "V_DOT_PRODUCT", "V_HAMMING", "V_L1_NORM", "V_L2_NORM"].includes(name)) return;
  for (const argument of expression.args) {
    if (!isDenseVectorArgument(argument, columns)) {
      throw badRequest(`ES|QL ${name} requires arguments of type [dense_vector]`);
    }
  }
}

function esqlDenseVector(value: unknown, name: string): number[] | null {
  if (value === null || value === undefined) return null;
  const vector = numericVector(value);
  if (!vector) throw badRequest(`ES|QL ${name} requires a non-empty [dense_vector]`);
  return vector;
}

function vectorFloatFma(accumulator: number, left: number, right: number): number {
  return Math.fround(left * right + accumulator);
}

function vectorFloatSum(left: number[], right: number[], operation: "dot" | "l1" | "l2"): number {
  let result = 0;
  for (let index = 0; index < left.length; index += 1) {
    const leftValue = left[index]!;
    const rightValue = right[index]!;
    if (operation === "dot") {
      result = vectorFloatFma(result, leftValue, rightValue);
    } else if (operation === "l1") {
      result = Math.fround(result + Math.fround(Math.abs(Math.fround(leftValue - rightValue))));
    } else {
      const difference = Math.fround(leftValue - rightValue);
      result = vectorFloatFma(result, difference, difference);
    }
  }
  return result;
}

function javaByteValue(value: number): number {
  const integer = value >= 2_147_483_647
    ? 2_147_483_647
    : value <= -2_147_483_648
      ? -2_147_483_648
      : Math.trunc(value);
  return integer & 0xff;
}

function bitCount8(value: number): number {
  let bits = value & 0xff;
  bits -= (bits >>> 1) & 0x55;
  bits = (bits & 0x33) + ((bits >>> 2) & 0x33);
  return (bits + (bits >>> 4)) & 0x0f;
}

function indexedDenseVectorElementType(
  expression: Extract<Expr, { kind: "call" }>,
  row: Record<string, unknown>,
): string | undefined {
  if (expression.args.length !== 2) return undefined;
  const mappings = (row as Record<PropertyKey, unknown>)[esqlDenseVectorMappingsKey] as Map<string, EsqlDenseVectorMapping> | undefined;
  const isVectorLiteral = (argument: Expr): boolean => argument.kind === "list"
    || argument.kind === "literal" && Array.isArray(argument.value);
  for (const [fieldArgument, literalArgument] of [
    [expression.args[0]!, expression.args[1]!],
    [expression.args[1]!, expression.args[0]!],
  ] as const) {
    if (fieldArgument.kind !== "field" || !isVectorLiteral(literalArgument)) continue;
    const mapping = mappings?.get(fieldArgument.name);
    if (mapping?.indexed) return mapping.elementType;
  }
  return undefined;
}

function signedByteValue(value: number): number {
  const byte = javaByteValue(value);
  return byte > 127 ? byte - 256 : byte;
}

function vectorByteIntSum(left: number[], right: number[], operation: "dot" | "l1" | "l2"): number {
  let result = 0;
  for (let index = 0; index < left.length; index += 1) {
    const leftValue = signedByteValue(left[index]!);
    const rightValue = signedByteValue(right[index]!);
    if (operation === "dot") result = (result + leftValue * rightValue) | 0;
    else if (operation === "l1") result = Math.fround(result + Math.abs(leftValue - rightValue));
    else {
      const difference = leftValue - rightValue;
      result = (result + difference * difference) | 0;
    }
  }
  return result;
}

function vectorByteCosine(left: number[], right: number[]): number {
  let dot = 0;
  let leftMagnitude = 0;
  let rightMagnitude = 0;
  for (let index = 0; index < left.length; index += 1) {
    const leftValue = signedByteValue(left[index]!);
    const rightValue = signedByteValue(right[index]!);
    dot = (dot + leftValue * rightValue) | 0;
    leftMagnitude = (leftMagnitude + leftValue * leftValue) | 0;
    rightMagnitude = (rightMagnitude + rightValue * rightValue) | 0;
  }
  return Math.fround(dot / Math.sqrt(leftMagnitude * rightMagnitude));
}

function evaluateVectorFunction(name: string, values: unknown[], indexedVectorElementType?: string): number | null {
  if (values.some((value) => value === null || value === undefined)) return null;
  const left = esqlDenseVector(values[0], name);
  if (!left) return null;
  if (name === "V_MAGNITUDE") {
    return Math.fround(Math.sqrt(vectorFloatSum(left, left, "dot")));
  }
  const right = esqlDenseVector(values[1], name);
  if (!right) return null;
  if (left.length !== right.length) {
    throw badRequest(`vector dimensions differ:${left.length}!=${right.length}`);
  }
  if (name === "V_HAMMING" && (indexedVectorElementType === "float" || indexedVectorElementType === "bfloat16")) {
    throw new ApiError(500, "unsupported_operation_exception", "Hamming distance is not supported for float vectors");
  }
  const byteVectorPushdown = indexedVectorElementType === "byte" || indexedVectorElementType === "bit";
  switch (name) {
    case "V_COSINE": {
      if (byteVectorPushdown) return vectorByteCosine(left, right);
      const dot = vectorFloatSum(left, right, "dot");
      const leftMagnitude = vectorFloatSum(left, left, "dot");
      const rightMagnitude = vectorFloatSum(right, right, "dot");
      return Math.fround(dot / Math.sqrt(leftMagnitude * rightMagnitude));
    }
    case "V_DOT_PRODUCT": return byteVectorPushdown
      ? Math.fround(vectorByteIntSum(left, right, "dot"))
      : vectorFloatSum(left, right, "dot");
    case "V_HAMMING": {
      let distance = 0;
      for (let index = 0; index < left.length; index += 1) {
        distance += bitCount8(javaByteValue(left[index]!) ^ javaByteValue(right[index]!));
      }
      return Math.fround(distance);
    }
    case "V_L1_NORM": return byteVectorPushdown
      ? vectorByteIntSum(left, right, "l1")
      : vectorFloatSum(left, right, "l1");
    case "V_L2_NORM": return Math.fround(Math.sqrt(byteVectorPushdown
      ? vectorByteIntSum(left, right, "l2")
      : vectorFloatSum(left, right, "l2")));
    default: return null;
  }
}

function validateMultivalueCall(expression: Extract<Expr, { kind: "call" }>): void {
  const name = expression.name.toUpperCase();
  if (!isEsqlMultivalueFunction(name)) return;
  const arities: Record<string, number[]> = {
    MV_APPEND: [2],
    MV_AVG: [1],
    MV_CONCAT: [2],
    MV_CONTAINS: [2],
    MV_COUNT: [1],
    MV_DEDUPE: [1],
    MV_DIFFERENCE: [2],
    MV_FIRST: [1],
    MV_GREATER: [2, 3],
    MV_IN_RANGE: [3, 4],
    MV_INTERSECTION: [2],
    MV_INTERSECTS: [2],
    MV_LAST: [1],
    MV_LESS: [2, 3],
    MV_LIKE: [2],
    MV_MAX: [1],
    MV_MEDIAN: [1],
    MV_MEDIAN_ABSOLUTE_DEVIATION: [1],
    MV_MIN: [1],
    MV_PERCENTILE: [2],
    MV_PSERIES_WEIGHTED_SUM: [2],
    MV_RLIKE: [2],
    MV_SLICE: [2, 3],
    MV_SORT: [1, 2],
    MV_SUM: [1],
    MV_UNION: [2],
    MV_ZIP: [2, 3],
  };
  if (!arities[name]!.includes(expression.args.length)) {
    throw badRequest(`ES|QL ${name} has an invalid number of arguments`);
  }

  const constantMap = (index: number, allowedKeys: string[]): void => {
    const map = expression.args[index];
    if (!map || map.kind !== "map") throw badRequest(`ES|QL ${name} options must be a constant map`);
    for (const entry of map.entries) {
      if (!allowedKeys.includes(entry.key)) throw badRequest(`ES|QL ${name} does not support option [${entry.key}]`);
      const value = constantExpressionValue(entry.value);
      if (!value.constant || typeof value.value !== "boolean") {
        throw badRequest(`ES|QL ${name} option [${entry.key}] must be a constant boolean`);
      }
    }
  };
  if (["MV_GREATER", "MV_LESS"].includes(name) && expression.args.length === 3) constantMap(2, ["include_bound"]);
  if (name === "MV_IN_RANGE" && expression.args.length === 4) constantMap(3, ["include_lower", "include_upper"]);
  if (name === "MV_SORT" && expression.args.length === 2) {
    if (!isConstantExpression(expression.args[1]!)) throw badRequest("ES|QL MV_SORT order must be constant");
    const order = evaluate(expression.args[1]!, {});
    if (typeof order !== "string" || !["ASC", "DESC"].includes(order.toUpperCase())) {
      throw badRequest("ES|QL MV_SORT order must be ASC or DESC");
    }
  }
  if (name === "MV_PSERIES_WEIGHTED_SUM") {
    if (!isConstantExpression(expression.args[1]!)) throw badRequest("ES|QL MV_PSERIES_WEIGHTED_SUM p must be constant");
    const p = evaluate(expression.args[1]!, {});
    if (p != null && typeof p !== "number") throw badRequest("ES|QL MV_PSERIES_WEIGHTED_SUM p must be numeric");
  }
  if (["MV_LIKE", "MV_RLIKE"].includes(name)) {
    if (!isConstantExpression(expression.args[1]!)) throw badRequest(`ES|QL ${name} pattern must be constant`);
    const pattern = evaluate(expression.args[1]!, {});
    if (pattern != null && typeof pattern !== "string") throw badRequest(`ES|QL ${name} pattern must be a string`);
    if (typeof pattern === "string") validateEsqlMultivaluePattern(name, pattern);
  }
}

function validateConditionalCall(expression: Extract<Expr, { kind: "call" }>): void {
  const name = expression.name.toUpperCase();
  if (name === "CLAMP" && expression.args.length !== 3) throw badRequest("ES|QL CLAMP requires three arguments");
  if (["CLAMP_MIN", "CLAMP_MAX"].includes(name) && expression.args.length !== 2) {
    throw badRequest(`ES|QL ${name} requires two arguments`);
  }
  if (["GREATEST", "LEAST"].includes(name) && expression.args.length < 1) {
    throw badRequest(`ES|QL ${name} requires at least one argument`);
  }
}

function validateChunkCall(expression: Extract<Expr, { kind: "call" }>): void {
  if (expression.name.toUpperCase() !== "CHUNK") return;
  if (expression.args.length < 1 || expression.args.length > 2) {
    throw badRequest("ES|QL CHUNK requires one or two arguments");
  }
  if (expression.args.length === 1) return;

  const settingsExpression = expression.args[1]!;
  if (settingsExpression.kind !== "map") throw badRequest("ES|QL CHUNK settings must be a constant map");
  const settings: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
  for (const entry of settingsExpression.entries) {
    const value = constantExpressionValue(entry.value);
    if (!value.constant) throw badRequest(`ES|QL CHUNK setting [${entry.key}] must be constant`);
    settings[entry.key] = value.value;
  }
  validateEsqlChunkingSettings(true, settings);
}

function validateTopSnippetsCall(expression: Extract<Expr, { kind: "call" }>): void {
  if (expression.name.toUpperCase() !== "TOP_SNIPPETS") return;
  if (expression.args.length < 2 || expression.args.length > 3) {
    throw badRequest("ES|QL TOP_SNIPPETS requires a field, query, and optional options");
  }
  if (!isConstantExpression(expression.args[1]!)) {
    throw badRequest("ES|QL TOP_SNIPPETS query must be constant");
  }
  const optionsExpression = expression.args[2];
  if (optionsExpression === undefined) return;
  if (optionsExpression.kind !== "map") throw badRequest("ES|QL TOP_SNIPPETS options must be a constant object");
  const options: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
  for (const entry of optionsExpression.entries) {
    const value = constantExpressionValue(entry.value);
    if (!value.constant) throw badRequest(`ES|QL TOP_SNIPPETS option [${entry.key}] must be constant`);
    options[entry.key] = value.value;
  }
  esqlTopSnippetsOptions(options);
}

function validateChunkCalls(expression: Expr): void {
  switch (expression.kind) {
    case "call":
      validateMatchCall(expression);
      validateEsqlScoreCallSyntax(expression);
      validateToTextCall(expression);
      validateMetricConversionCall(expression);
      validateHistogramConversionCall(expression);
      validateScalarConversionCall(expression);
      validateSpatialConversionCall(expression);
      validateChunkCall(expression);
      validateTopSnippetsCall(expression);
      validateToVersionCall(expression);
      validateMathCall(expression);
      validateEsqlDecayCallSyntax(expression);
      validateVectorFunctionCall(expression);
      validateMultivalueCall(expression);
      validateConditionalCall(expression);
      validateDateCall(expression);
      validateIpCall(expression);
      validateRangeCall(expression);
      expression.args.forEach(validateChunkCalls);
      break;
    case "list":
    case "tuple":
      expression.values.forEach(validateChunkCalls);
      break;
    case "map":
      expression.entries.forEach((entry) => validateChunkCalls(entry.value));
      break;
    case "unary":
    case "cast":
    case "is_null":
      validateChunkCalls(expression.value);
      break;
    case "binary":
      validateChunkCalls(expression.left);
      validateChunkCalls(expression.right);
      break;
    case "between":
      validateChunkCalls(expression.value);
      validateChunkCalls(expression.lower);
      validateChunkCalls(expression.upper);
      break;
    case "case":
      expression.branches.forEach((branch) => {
        validateChunkCalls(branch.when);
        validateChunkCalls(branch.then);
      });
      if (expression.otherwise) validateChunkCalls(expression.otherwise);
      break;
    case "literal":
    case "field":
    case "star":
      break;
  }
}

function parseExpression(value: string, params: unknown, state: ExpressionParseState = { anonymousParameter: 0 }): Expr {
  const expression = new ExpressionParser(value, params, state).parse();
  validateChunkCalls(expression);
  return expression;
}

export interface EqlFieldReference {
  name: string;
  optional: boolean;
}

function eqlOptionalFieldAt(value: string, start: number): { name: string; end: number } | undefined {
  const segments: string[] = [];
  let position = start;
  while (position < value.length) {
    if (value[position] === "`") {
      position += 1;
      let segment = "";
      let closed = false;
      while (position < value.length) {
        if (value[position] === "`" && value[position + 1] === "`") {
          segment += "`";
          position += 2;
        } else if (value[position] === "`") {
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

function normalizeEqlOptionalFields(condition: string, optionalFields?: Map<string, number>): string {
  let result = "";
  let quote = "";
  for (let position = 0; position < condition.length; position += 1) {
    const character = condition[position]!;
    if (quote) {
      result += character;
      if (quote === '"""' && condition.startsWith('"""', position)) {
        result += '""';
        position += 2;
        quote = "";
      } else if (character === "\\") {
        result += condition[position + 1] ?? "";
        position += 1;
      } else if (quote.length === 1 && character === quote) {
        if (quote === String.fromCharCode(96) && condition[position + 1] === quote) {
          result += quote;
          position += 1;
        } else quote = "";
      }
      continue;
    }
    if (condition.startsWith('"""', position)) {
      quote = '"""';
      result += '"""';
      position += 2;
      continue;
    }
    if (character === '"' || character === "'" || character === String.fromCharCode(96)) {
      quote = character;
      result += character;
      continue;
    }
    if (character === "?") {
      const optionalField = eqlOptionalFieldAt(condition, position + 1);
      if (optionalField) {
        if (optionalFields) optionalFields.set(optionalField.name, (optionalFields.get(optionalField.name) ?? 0) + 1);
        result += condition.slice(position + 1, optionalField.end);
        position = optionalField.end - 1;
        continue;
      }
    }
    result += character;
  }
  return result;
}

function expressionHasEqlField(expression: Expr): boolean {
  switch (expression.kind) {
    case "field": return true;
    case "list":
    case "tuple": return expression.values.some(expressionHasEqlField);
    case "map": return expression.entries.some((entry) => expressionHasEqlField(entry.value));
    case "unary":
    case "cast":
    case "is_null": return expressionHasEqlField(expression.value);
    case "binary": return expressionHasEqlField(expression.left) || expressionHasEqlField(expression.right);
    case "between": return expressionHasEqlField(expression.value)
      || expressionHasEqlField(expression.lower) || expressionHasEqlField(expression.upper);
    case "case": return expression.branches.some((branch) => expressionHasEqlField(branch.when) || expressionHasEqlField(branch.then))
      || Boolean(expression.otherwise && expressionHasEqlField(expression.otherwise));
    case "call": return expression.args.some(expressionHasEqlField);
    case "literal":
    case "star":
    case "subquery": return false;
  }
}

function validateEqlFieldComparisons(expression: Expr): void {
  const comparisons = new Set([
    "==", "!=", "<>", "<", "<=", ">", ">=", ":", "IN", "IN~", "NOT IN", "NOT IN~",
    "LIKE", "LIKE~", "NOT LIKE", "NOT LIKE~", "RLIKE", "REGEX", "REGEX~", "NOT REGEX", "NOT REGEX~",
  ]);
  switch (expression.kind) {
    case "binary":
      if (comparisons.has(expression.operator.toUpperCase())
        && expressionHasEqlField(expression.left) && expressionHasEqlField(expression.right)) {
        throw badRequest("EQL comparison operators cannot compare one field with another field");
      }
      validateEqlFieldComparisons(expression.left);
      validateEqlFieldComparisons(expression.right);
      break;
    case "list":
    case "tuple": expression.values.forEach(validateEqlFieldComparisons); break;
    case "map": expression.entries.forEach((entry) => validateEqlFieldComparisons(entry.value)); break;
    case "unary":
    case "cast":
    case "is_null": validateEqlFieldComparisons(expression.value); break;
    case "between":
      if (expressionHasEqlField(expression.value)
        && (expressionHasEqlField(expression.lower) || expressionHasEqlField(expression.upper))) {
        throw badRequest("EQL comparison operators cannot compare one field with another field");
      }
      validateEqlFieldComparisons(expression.value);
      validateEqlFieldComparisons(expression.lower);
      validateEqlFieldComparisons(expression.upper);
      break;
    case "case":
      expression.branches.forEach((branch) => {
        validateEqlFieldComparisons(branch.when);
        validateEqlFieldComparisons(branch.then);
      });
      if (expression.otherwise) validateEqlFieldComparisons(expression.otherwise);
      break;
    case "call": expression.args.forEach(validateEqlFieldComparisons); break;
    case "literal":
    case "field":
    case "star": break;
  }
}

function parseEqlCondition(condition: string): { expression: Expr; references: EqlFieldReference[] } {
  const optionalFields = new Map<string, number>();
  const expression = parseExpression(normalizeEqlOptionalFields(condition, optionalFields), undefined);
  validateEqlFieldComparisons(expression);
  const names = new Map<string, number>();
  const collect = (value: Expr): void => {
    switch (value.kind) {
      case "field": names.set(value.name, (names.get(value.name) ?? 0) + 1); break;
      case "list":
      case "tuple": value.values.forEach(collect); break;
      case "map": value.entries.forEach((entry) => collect(entry.value)); break;
      case "unary":
      case "cast":
      case "is_null": collect(value.value); break;
      case "binary": collect(value.left); collect(value.right); break;
      case "between": collect(value.value); collect(value.lower); collect(value.upper); break;
      case "case":
        value.branches.forEach((branch) => { collect(branch.when); collect(branch.then); });
        if (value.otherwise) collect(value.otherwise);
        break;
      case "call": value.args.forEach(collect); break;
      case "literal":
      case "star": break;
    }
  };
  collect(expression);
  return {
    expression,
    references: [...names].map(([name, count]) => ({ name, optional: optionalFields.get(name) === count })),
  };
}

export function eqlFieldReferences(condition: string): EqlFieldReference[] {
  return parseEqlCondition(condition).references;
}

export function evaluateEqlWhere(condition: string, source: Record<string, unknown>, caseSensitive = true, eqlDateFields?: ReadonlySet<string>): boolean {
  const { expression } = parseEqlCondition(condition);
  return truth(evaluate(expression, source, { eql: true, caseSensitive, ...(eqlDateFields === undefined ? {} : { eqlDateFields }) }));
}

function splitTopLevel(value: string, separator: string, preserveEmpty = false): string[] {
  const parts: string[] = [];
  let start = 0;
  let depth = 0;
  let quote = "";
  for (let position = 0; position < value.length; position += 1) {
    const character = value[position]!;
    if (quote) {
      if (quote === "\"\"\"") {
        if (value.startsWith("\"\"\"", position)) {
          quote = "";
          position += 2;
        }
        continue;
      }
      if (character === quote) {
        if (value[position + 1] === quote) position += 1;
        else quote = "";
      } else if (character === "\\") position += 1;
      continue;
    }
    if (character === "\"" && value.startsWith("\"\"\"", position)) {
      quote = "\"\"\"";
      position += 2;
    } else if (character === "'" || character === "\"" || character === "`") quote = character;
    else if (character === "(" || character === "[" || character === "{") depth += 1;
    else if (character === ")" || character === "]" || character === "}") depth -= 1;
    else if (depth === 0 && value.startsWith(separator, position)) {
      parts.push(value.slice(start, position).trim());
      start = position + separator.length;
      position += separator.length - 1;
    }
  }
  parts.push(value.slice(start).trim());
  return preserveEmpty ? parts : parts.filter(Boolean);
}

function findTopLevelKeyword(value: string, keyword: string): number {
  let depth = 0;
  let quote = "";
  for (let position = 0; position <= value.length - keyword.length; position += 1) {
    const character = value[position]!;
    if (quote) {
      if (quote === "\"\"\"") {
        if (value.startsWith("\"\"\"", position)) {
          quote = "";
          position += 2;
        }
        continue;
      }
      if (character === quote) {
        if (value[position + 1] === quote) position += 1;
        else quote = "";
      } else if (character === "\\") position += 1;
      continue;
    }
    if (character === "\"" && value.startsWith("\"\"\"", position)) {
      quote = "\"\"\"";
      position += 2;
    } else if (character === "'" || character === "\"" || character === "`") quote = character;
    else if (character === "(" || character === "[" || character === "{") depth += 1;
    else if (character === ")" || character === "]" || character === "}") depth -= 1;
    else if (depth === 0 && value.slice(position, position + keyword.length).toUpperCase() === keyword
      && (keyword === "="
        ? !/[=!<>]/.test(value[position - 1] ?? "") && value[position + 1] !== "="
        : (position === 0 || !/[A-Za-z0-9_]/.test(value[position - 1]!))
          && (position + keyword.length === value.length || !/[A-Za-z0-9_]/.test(value[position + keyword.length]!)))) return position;
  }
  return -1;
}

function unquoteIdentifier(value: string): string {
  const trimmed = value.trim();
  return trimmed.startsWith("`") && trimmed.endsWith("`") ? trimmed.slice(1, -1).replaceAll("``", "`") : trimmed;
}

function splitAlias(value: string): { expression: string; alias?: string } {
  const position = findTopLevelKeyword(value, "AS");
  if (position < 0) return { expression: value.trim() };
  const expression = value.slice(0, position).trim();
  const alias = unquoteIdentifier(value.slice(position + 2));
  if (!alias) throw badRequest("ES|QL aliases must have a name");
  return { expression, alias };
}

interface ParsedChangePointStage {
  valueField: string;
  keyField: string;
  typeColumn: string;
  pvalueColumn: string;
  groupExpressions: Expr[];
}

function topLevelClauseKeywords(value: string, keywords: string[]): Array<{ keyword: string; position: number }> {
  const clauses: Array<{ keyword: string; position: number }> = [];
  let depth = 0;
  let quote = "";
  for (let position = 0; position < value.length; position += 1) {
    const character = value[position]!;
    if (quote) {
      if (quote === "\"\"\"") {
        if (value.startsWith("\"\"\"", position)) {
          quote = "";
          position += 2;
        }
        continue;
      }
      if (character === quote) {
        if (value[position + 1] === quote) position += 1;
        else quote = "";
      } else if (character === "\\") position += 1;
      continue;
    }
    if (character === "\"" && value.startsWith("\"\"\"", position)) {
      quote = "\"\"\"";
      position += 2;
    } else if (character === "'" || character === "\"" || character === "`") quote = character;
    else if (character === "(" || character === "[" || character === "{") depth += 1;
    else if (character === ")" || character === "]" || character === "}") depth = Math.max(0, depth - 1);
    else if (depth === 0) {
      const keyword = keywords.find((candidate) => value.slice(position, position + candidate.length).toUpperCase() === candidate
        && (position === 0 || !/[A-Za-z0-9_]/.test(value[position - 1]!))
        && (position + candidate.length === value.length || !/[A-Za-z0-9_]/.test(value[position + candidate.length]!)));
      if (keyword) {
        clauses.push({ keyword, position });
        position += keyword.length - 1;
      }
    }
  }
  return clauses;
}

function parseChangePointStage(argument: string, params: unknown, state: ExpressionParseState): ParsedChangePointStage {
  const clauses = topLevelClauseKeywords(argument, ["ON", "AS", "BY"]);
  if (new Set(clauses.map(({ keyword }) => keyword)).size !== clauses.length) {
    throw badRequest("ES|QL CHANGE_POINT accepts ON, AS, and BY clauses once each");
  }
  const clauseOrder = clauses.map(({ keyword }) => ({ ON: 0, AS: 1, BY: 2 }[keyword]!));
  if (clauseOrder.some((rank, index) => index > 0 && rank <= clauseOrder[index - 1]!)) {
    throw badRequest("ES|QL CHANGE_POINT clauses must appear in ON, AS, BY order");
  }
  const valueText = argument.slice(0, clauses[0]?.position ?? argument.length).trim();
  const valueField = unquoteIdentifier(valueText);
  if (!valueField) throw badRequest("ES|QL CHANGE_POINT requires a value field");
  let keyField = "@timestamp";
  let typeColumn = "type";
  let pvalueColumn = "pvalue";
  let groupExpressions: Expr[] = [];
  for (let index = 0; index < clauses.length; index += 1) {
    const clause = clauses[index]!;
    const start = clause.position + clause.keyword.length;
    const end = clauses[index + 1]?.position ?? argument.length;
    const clauseArgument = argument.slice(start, end).trim();
    if (clause.keyword === "ON") {
      keyField = unquoteIdentifier(clauseArgument);
      if (!keyField) throw badRequest("ES|QL CHANGE_POINT ON requires a key field");
    } else if (clause.keyword === "AS") {
      const names = splitTopLevel(clauseArgument, ",", true).map(unquoteIdentifier);
      if (names.length !== 2 || names.some((name) => !name)) {
        throw badRequest("ES|QL CHANGE_POINT AS requires [type_name, pvalue_name]");
      }
      [typeColumn, pvalueColumn] = names as [string, string];
    } else {
      const groups = splitTopLevel(clauseArgument, ",", true);
      if (groups.length === 0 || groups.some((group) => !group)) {
        throw badRequest("ES|QL CHANGE_POINT BY requires at least one grouping expression");
      }
      groupExpressions = groups.map((group) => parseExpression(group, params, state));
    }
  }
  if (typeColumn === pvalueColumn) throw badRequest("ES|QL CHANGE_POINT output columns must have different names");
  return { valueField, keyField, typeColumn, pvalueColumn, groupExpressions };
}

function expressionName(expression: Expr): string {
  if (expression.kind === "field") return expression.name;
  if (expression.kind === "call") return `${expression.name.toLowerCase()}(${expression.args.map(expressionName).join(", ")})`;
  if (expression.kind === "literal") return String(expression.value);
  return "?column?";
}

function inferredExpressionType(expression: Expr, columns: EsqlColumn[]): string {
  if (expression.kind === "field") return columns.find((column) => column.name === expression.name)?.type ?? "keyword";
  if (expression.kind === "tuple" || expression.kind === "subquery") return "unsupported";
  if (expression.kind === "map") return "unsupported";
  if (expression.kind === "list") return expression.values.length === 0 ? "null" : inferredExpressionType(expression.values[0]!, columns);
  if (expression.kind === "literal") {
    if (expression.value !== null && typeof expression.value === "object" && (expression.value as Partial<EsqlTimeSpan>).__esqlTimeSpan === true) {
      return (expression.value as EsqlTimeSpan).type;
    }
    if (typeof expression.value === "boolean") return "boolean";
    if (typeof expression.value === "bigint") return expression.value > maxLongValue ? "unsigned_long" : "long";
    if (typeof expression.value === "number") return Number.isInteger(expression.value) ? "long" : "double";
    return expression.value === null ? "null" : "keyword";
  }
  if (expression.kind === "cast") {
    const target = expression.target.toLowerCase();
    if (target === "counter" || target === "gauge") {
      return metricConversionResultType(target === "counter" ? "TO_COUNTER" : "TO_GAUGE", inferredExpressionType(expression.value, columns));
    }
    if (target === "tdigest" || target === "exponential_histogram") return target;
    return target;
  }
  if (expression.kind === "unary" || expression.kind === "binary") return expression.operator === "AND" || expression.operator === "OR"
    || ["==", "!=", "<>", "<", "<=", ">", ">=", "IN", "NOT IN", "LIKE", "NOT LIKE", "RLIKE", ":"].includes(expression.operator.toUpperCase())
    ? "boolean" : "double";
  if (expression.kind === "between" || expression.kind === "is_null") return "boolean";
  if (expression.kind === "case") return expression.branches.length > 0 ? inferredExpressionType(expression.branches[0]!.then, columns) : "null";
  if (expression.kind === "call") {
    const upper = expression.name.toUpperCase();
    if (upper === "CATEGORIZE") return "keyword";
    if (upper === "DECAY" || upper === "SCORE") return "double";
    if (["V_COSINE", "V_DOT_PRODUCT", "V_HAMMING", "V_L1_NORM", "V_L2_NORM", "V_MAGNITUDE"].includes(upper)) return "double";
    if (upper === "TO_COUNTER" || upper === "TO_GAUGE") {
      const inputType = expression.args[0] ? inferredExpressionType(expression.args[0], columns) : "null";
      return metricConversionResultType(upper, inputType);
    }
    if (upper === "TO_TDIGEST") return "tdigest";
    if (upper === "TO_EXPONENTIAL_HISTOGRAM") return "exponential_histogram";
    const gridConversionType = esqlSpatialGridConversionType(upper);
    if (gridConversionType) return gridConversionType;
    if (scalarConversionName(upper) === "TO_UNSIGNED_LONG") return "unsigned_long";
    if (scalarConversionName(upper) === "TO_AGGREGATE_METRIC_DOUBLE") return "aggregate_metric_double";
    if (scalarConversionName(upper) === "TO_DENSE_VECTOR") return "dense_vector";
    if (upper === "KNN") return "boolean";
    if (upper === "BUCKET") {
      const inputType = expression.args[0] ? inferredExpressionType(expression.args[0], columns) : "keyword";
      if (esqlBucketHistogramTypes.has(inputType)) return "double_range";
      return inputType === "date" || inputType === "date_nanos" ? inputType : "double";
    }
    if (upper === "TEXT_EMBEDDING" || upper === "EMBEDDING") return "dense_vector";
    if (isEsqlMultivalueFunction(upper)) {
      if (["MV_GREATER", "MV_IN_RANGE", "MV_INTERSECTS", "MV_LESS", "MV_LIKE", "MV_RLIKE", "MV_CONTAINS"].includes(upper)) return "boolean";
      if (upper === "MV_COUNT") return "integer";
      if (["MV_AVG", "MV_PSERIES_WEIGHTED_SUM"].includes(upper)) return "double";
      if (upper === "MV_CONCAT" || upper === "MV_ZIP") return "keyword";
      return expression.args.length > 0 ? inferredExpressionType(expression.args[0]!, columns) : "keyword";
    }
    if (["CLAMP", "CLAMP_MIN", "CLAMP_MAX", "GREATEST", "LEAST"].includes(upper)) {
      return expression.args.length > 0 ? inferredExpressionType(expression.args[0]!, columns) : "keyword";
    }
    if (["LENGTH", "STRLEN", "BYTE_LENGTH", "BIT_LENGTH", "LOCATE"].includes(upper)) return "integer";
    if (["COUNT", "COUNT_DISTINCT", "DATE_EXTRACT", "DAY", "HOUR", "MONTH", "YEAR", "TO_LONG"].includes(upper)) return "long";
    if (upper === "DATE_DIFF") return "integer";
    if (upper === "DATE_UNIT_COUNT") return "long";
    if (upper === "TO_INTEGER") return "integer";
    if (["ST_X", "ST_Y", "ST_XMIN", "ST_XMAX", "ST_YMIN", "ST_YMAX"].includes(upper)) return "double";
    if (upper === "ST_BUFFER") {
      const inputType = expression.args[0] ? inferredExpressionType(expression.args[0], columns) : "geo_shape";
      return inputType.startsWith("cartesian_") ? "cartesian_shape" : "geo_shape";
    }
    if (["ST_UNION", "ST_INTERSECTION", "ST_DIFFERENCE", "ST_SYMDIFFERENCE"].includes(upper)) {
      const inputType = expression.args[0] ? inferredExpressionType(expression.args[0], columns) : "geo_shape";
      return inputType.startsWith("cartesian_") ? "cartesian_shape" : "geo_shape";
    }
    if (upper === "ST_SIMPLIFY" || upper === "ST_SIMPLIFYPRESERVETOPOLOGY") {
      const toleranceType = expression.args[1] ? inferredExpressionType(expression.args[1], columns) : "null";
      return toleranceType === "null" ? "null"
        : expression.args[0] ? inferredExpressionType(expression.args[0], columns) : "geo_shape";
    }
    if (upper === "ST_DISTANCE") return "double";
    if (["ST_INTERSECTS", "ST_DISJOINT", "ST_CONTAINS", "ST_WITHIN"].includes(upper)) return "boolean";
    if (upper === "ST_GEOHASH") return "geohash";
    if (upper === "ST_GEOTILE") return "geotile";
    if (upper === "ST_GEOHEX") return "geohex";
    if (upper === "ST_GEOMETRYTYPE") return "keyword";
    if (upper === "ST_ISEMPTY") return "boolean";
    if (upper === "ST_DIMENSION" || upper === "ST_NPOINTS") return "integer";
    if (upper === "ST_ENVELOPE") {
      const inputType = expression.args[0] ? inferredExpressionType(expression.args[0], columns) : "geo_shape";
      return inputType.startsWith("cartesian_") ? "cartesian_shape" : "geo_shape";
    }
    if (upper === "TO_STRING") return "keyword";
    if (upper === "ST_CENTROID_AGG") {
      const inputType = expression.args[0] ? inferredExpressionType(expression.args[0], columns) : "geo_point";
      return inputType.startsWith("cartesian_") ? "cartesian_point" : "geo_point";
    }
    if (upper === "ST_EXTENT_AGG") {
      const inputType = expression.args[0] ? inferredExpressionType(expression.args[0], columns) : "geo_point";
      return inputType.startsWith("cartesian_") ? "cartesian_shape" : "geo_shape";
    }
    if (["ABS", "ACOS", "ACOSH", "ASIN", "ASINH", "ATAN", "ATAN2", "ATANH", "AVG", "CBRT", "COS", "COSH", "E", "EXP", "FLOOR", "CEIL", "CEILING", "HYPOT", "LOG", "LOG10", "PI", "POW", "POWER", "SCALB", "SIGNUM", "SIN", "SINH", "SQRT", "TAU", "TAN", "TANH", "TO_DEGREES", "TO_RADIANS", "SUM", "TO_DOUBLE", "TO_FLOAT"].includes(upper)) return "double";
    if (upper === "ROUND") return expression.args.length > 0 ? inferredExpressionType(expression.args[0]!, columns) : "double";
    if (upper === "COPY_SIGN") return expression.args.length > 0 ? inferredExpressionType(expression.args[0]!, columns) : "double";
    if (upper === "ROUND_TO") return expression.args.length > 0 ? inferredExpressionType(expression.args[0]!, columns) : "double";
    if (upper === "TO_DATE_NANOS") return "date_nanos";
    if (upper === "TO_GEOPOINT") return "geo_point";
    if (upper === "TO_GEOSHAPE") return "geo_shape";
    if (upper === "TO_CARTESIANPOINT") return "cartesian_point";
    if (upper === "TO_CARTESIANSHAPE") return "cartesian_shape";
    if (upper === "TO_TEXT") return "text";
    if (upper === "TO_VERSION" || upper === "TO_VER") return "version";
    if (["NOW", "TO_DATETIME", "TO_DATE", "DATE_TRUNC", "DATE_PARSE"].includes(upper)) return "date";
    if (upper === "TO_DATEPERIOD") return "date_period";
    if (upper === "TO_TIMEDURATION") return "time_duration";
    if (upper === "TRANGE") return "boolean";
    if (["TO_DATE_RANGE", "TO_DATERANGE"].includes(upper)) return "date_range";
    if (["TO_DOUBLE_RANGE", "TO_DOUBLERANGE"].includes(upper)) return "double_range";
    if (upper === "TO_RANGE") {
      const fromType = expression.args[0] ? inferredExpressionType(expression.args[0], columns) : "null";
      const toType = expression.args[1] ? inferredExpressionType(expression.args[1], columns) : "null";
      if (fromType === "null" && toType === "null") return "null";
      return fromType === "date" || fromType === "null" && toType === "date"
        ? "date_range" : "double_range";
    }
    if (["RANGE_MIN", "RANGE_MAX"].includes(upper)) {
      const rangeType = expression.args[0] ? inferredExpressionType(expression.args[0], columns) : "null";
      return rangeType === "date_range" ? "date" : "double";
    }
    if (["RANGE_CONTAINS", "RANGE_INTERSECTS", "RANGE_WITHIN"].includes(upper)) return "boolean";
    if (["TO_IP", "IP_PREFIX"].includes(upper)) return "ip";
    if (["STARTS_WITH", "ENDS_WITH", "CONTAINS", "MATCH", "MATCH_PHRASE", "QSTR", "KQL", "CIDR_MATCH"].includes(upper)) return "boolean";
    if (["CHUNK", "TOP_SNIPPETS", "DATE_FORMAT", "DAY_NAME", "MONTH_NAME", "LOWER", "UPPER", "TO_LOWER", "TO_UPPER", "TRIM", "LTRIM", "RTRIM", "LEFT", "RIGHT", "SUBSTRING", "REVERSE", "REPEAT", "SPACE", "SPLIT", "FIELD_EXTRACT", "JSON_EXTRACT", "JSON_STRING", "TO_BASE64", "FROM_BASE64", "URL_DECODE", "URL_ENCODE", "URL_ENCODE_COMPONENT", "HASH", "REPLACE", "MD5", "SHA1", "SHA256"].includes(upper)) return "keyword";
    if (["CONCAT", "TO_STRING", "COALESCE", "IFNULL"].includes(upper)) return expression.args.length > 0 ? inferredExpressionType(expression.args[0]!, columns) : "keyword";
    if (upper === "CASE") return expression.args.length > 1 ? inferredExpressionType(expression.args[1]!, columns) : "keyword";
  }
  return "keyword";
}

function mappingFieldTypes(mappings: Record<string, unknown>): Map<string, string> {
  const fields = new Map<string, string>();
  const visit = (properties: Record<string, unknown>, prefix = ""): void => {
    for (const [name, raw] of Object.entries(properties)) {
      const definition = raw !== null && typeof raw === "object" && !Array.isArray(raw) ? raw as Record<string, unknown> : {};
      const field = prefix ? `${prefix}.${name}` : name;
      const nested = definition.properties;
      if (nested !== null && typeof nested === "object" && !Array.isArray(nested)) visit(nested as Record<string, unknown>, field);
      else fields.set(field, String(definition.type ?? "object"));
      const multiFields = definition.fields;
      if (multiFields !== null && typeof multiFields === "object" && !Array.isArray(multiFields)) {
        for (const [multiName, multiRaw] of Object.entries(multiFields as Record<string, unknown>)) {
          const multi = multiRaw !== null && typeof multiRaw === "object" && !Array.isArray(multiRaw) ? multiRaw as Record<string, unknown> : {};
          fields.set(`${field}.${multiName}`, String(multi.type ?? "keyword"));
        }
      }
    }
  };
  const properties = mappings.properties;
  if (properties !== null && typeof properties === "object" && !Array.isArray(properties)) visit(properties as Record<string, unknown>);
  return fields;
}

interface EsqlDenseVectorMapping {
  elementType: string;
  indexed: boolean;
  dimensions?: number;
}

function mappingDenseVectorFields(mappings: Record<string, unknown>): Map<string, EsqlDenseVectorMapping> {
  const vectors = new Map<string, EsqlDenseVectorMapping>();
  const visit = (properties: Record<string, unknown>, prefix = ""): void => {
    for (const [name, raw] of Object.entries(properties)) {
      const definition = raw !== null && typeof raw === "object" && !Array.isArray(raw) ? raw as Record<string, unknown> : {};
      const field = prefix ? prefix + "." + name : name;
      if (definition.type === "dense_vector") {
        const dimensions = Number(definition.dims);
        vectors.set(field, {
          elementType: String(definition.element_type ?? "float"),
          indexed: definition.index !== false,
          ...(Number.isSafeInteger(dimensions) && dimensions > 0 ? { dimensions } : {}),
        });
      }
      const nested = definition.properties;
      if (nested !== null && typeof nested === "object" && !Array.isArray(nested)) visit(nested as Record<string, unknown>, field);
      const multiFields = definition.fields;
      if (multiFields !== null && typeof multiFields === "object" && !Array.isArray(multiFields)) {
        visit(multiFields as Record<string, unknown>, field);
      }
    }
  };
  const properties = mappings.properties;
  if (properties !== null && typeof properties === "object" && !Array.isArray(properties)) visit(properties as Record<string, unknown>);
  return vectors;
}

function normalizedFieldType(type: string): string {
  if (["byte", "short", "integer"].includes(type)) return "integer";
  if (["float", "half_float", "scaled_float"].includes(type)) return "double";
  if (type === "point") return "cartesian_point";
  if (type === "shape") return "cartesian_shape";
  if (["constant_keyword", "wildcard"].includes(type)) return "keyword";
  return type;
}

export function esqlColumnsForMappings(mappings: Record<string, unknown>): EsqlColumn[] {
  return [...mappingFieldTypes(mappings)].map(([name, type]) => ({ name, type: normalizedFieldType(type) }));
}

function metricConversionResultType(name: "TO_COUNTER" | "TO_GAUGE", type: string): string {
  const normalized = normalizedFieldType(type);
  if (normalized === "null") return "null";
  if (name === "TO_COUNTER") {
    if (["counter_integer", "counter_long", "counter_double"].includes(normalized)) return normalized;
    if (["integer", "long", "double"].includes(normalized)) return `counter_${normalized}`;
    return normalized;
  }
  if (normalized === "counter_integer") return "integer";
  if (normalized === "counter_long") return "long";
  if (normalized === "counter_double") return "double";
  return normalized;
}

function sourceField(source: Record<string, unknown>, name: string): unknown {
  return fieldValue(source, name);
}

const dateComparisonOperators = new Set(["==", "!=", "<>", "<", "<=", ">", ">=", "IN", "NOT IN", "IN~", "NOT IN~"]);

/** Whether an operand is a `date` column, so that a string on the other side is a date as well. */
function isDateColumn(expression: Expr, options: ExpressionEvaluationOptions): boolean {
  if (expression.kind !== "field") return false;
  if (options.eqlDateFields) return options.eqlDateFields.has(expression.name);
  const type = options.columns?.find((column) => column.name === expression.name)?.type;
  return type === "date" || type === "datetime";
}

/** Reads a document's date in its mapping format, so that expressions only see UTC timestamps. */
export function esqlDateFieldValue(value: unknown, format?: unknown): unknown {
  if (isPlainUtcTimestamp(value)) return value;
  if (Array.isArray(value)) return value.map((entry) => esqlDateFieldValue(entry, format));
  const date = new Date(dateMillis(value, format));
  return Number.isNaN(date.getTime()) ? value : date.toISOString();
}

function serializeEsqlValue(value: unknown, type: string, timeZone = "UTC"): unknown {
  if (Array.isArray(value)) return value.map((entry) => serializeEsqlValue(entry, type, timeZone));
  if (type === "date_range" || type === "double_range") return formatEsqlRange(value, type, timeZone);
  if (type === "date_period" || type === "time_duration") return formatEsqlTimeSpan(value, type);
  if (type === "date") return formatEsqlDateValue(value, "date", timeZone);
  if (type === "date_nanos") return formatEsqlDateValue(value, "date_nanos", timeZone);
  return value;
}

function projectWildcard(columns: EsqlColumn[], pattern: string): EsqlColumn[] {
  const regex = regexForLike(pattern, true);
  return columns.filter((column) => regex.test(column.name));
}

interface EsqlFillNullStage {
  mode: "default" | "explicit" | "noop";
  value?: unknown;
  targets: string[];
}

interface EsqlFillNullTarget {
  column: EsqlColumn;
  explicitlyTargeted: boolean;
}

function parseFillNullStage(argument: string, params: unknown, state: ExpressionParseState): EsqlFillNullStage {
  let onPosition = -1;
  let searchPosition = 0;
  while (searchPosition <= argument.length - 2) {
    const relativePosition = findTopLevelKeyword(argument.slice(searchPosition), "ON");
    if (relativePosition < 0) break;
    const position = searchPosition + relativePosition;
    if (/\s/.test(argument[position - 1] ?? "") && /\s/.test(argument[position + 2] ?? "")) {
      onPosition = position;
      break;
    }
    searchPosition = position + 2;
  }
  if (onPosition < 0) throw badRequest("ES|QL FILLNULL requires a fill value and target columns separated by [ON]");
  const fillText = argument.slice(0, onPosition).trim();
  const targetText = argument.slice(onPosition + 2).trim();
  if (!fillText || !targetText) throw badRequest("ES|QL FILLNULL requires a fill value and at least one target column");

  const targets = splitTopLevel(targetText, ",", true).map(unquoteIdentifier);
  if (targets.length === 0 || targets.some((target) => target.length === 0)) {
    throw badRequest("ES|QL FILLNULL requires at least one target column");
  }
  if (fillText.toUpperCase() === "DEFAULT") return { mode: "default", targets };
  if (fillText.toUpperCase() === "NULL") return { mode: "noop", targets };

  const expression = parseExpression(fillText, params, state);
  const constant = constantExpressionValue(expression);
  if (!constant.constant || expression.kind === "list" || expression.kind === "tuple") {
    throw badRequest("ES|QL FILLNULL fill value must be a literal or query parameter");
  }
  if (constant.value === null) {
    throw badRequest("ES|QL FILLNULL query parameters cannot resolve to NULL; use the NULL keyword for a no-op");
  }
  if (Array.isArray(constant.value)) return { mode: "explicit", value: constant.value, targets };
  if (typeof constant.value !== "string" && typeof constant.value !== "number" && typeof constant.value !== "boolean") {
    throw badRequest("ES|QL FILLNULL fill value must be a number, string, boolean, or query parameter");
  }
  return { mode: "explicit", value: constant.value, targets };
}

function resolveFillNullTargets(table: EsqlTable, targetNames: string[]): EsqlFillNullTarget[] {
  const selected = new Map<string, boolean>();
  for (const name of targetNames) {
    if (name === "*") {
      for (const column of table.columns) {
        if (!column.name.startsWith("_") && !selected.has(column.name)) selected.set(column.name, false);
      }
      continue;
    }
    if (name.includes("*") || name.includes("?")) {
      const matching = table.columns.filter((column) => esqlFieldMatches(name, column.name));
      if (matching.length === 0) assertColumnExists(table.columns, name);
      for (const column of matching) selected.set(column.name, true);
      continue;
    }
    assertColumnExists(table.columns, name);
    selected.set(name, true);
  }
  return table.columns.flatMap((column) => selected.has(column.name)
    ? [{ column, explicitlyTargeted: selected.get(column.name)! }]
    : []);
}

function defaultFillNullValue(type: string): { fillable: boolean; value?: unknown } {
  switch (normalizedFieldType(type)) {
    case "integer":
    case "long":
    case "unsigned_long":
    case "double": return { fillable: true, value: 0 };
    case "keyword":
    case "text": return { fillable: true, value: "" };
    case "boolean": return { fillable: true, value: false };
    default: return { fillable: false };
  }
}

function fillNullValueForType(value: unknown, type: string, state: ExpressionParseState): { fillable: boolean; value?: unknown } {
  const normalized = normalizedFieldType(type);
  if (typeof value === "number") {
    if (!Number.isFinite(value)) return { fillable: false };
    if (normalized === "integer") {
      return Number.isInteger(value) && value >= -2_147_483_648 && value <= 2_147_483_647
        ? { fillable: true, value } : { fillable: false };
    }
    if (normalized === "long") {
      return Number.isSafeInteger(value) ? { fillable: true, value } : { fillable: false };
    }
    if (normalized === "unsigned_long") {
      return Number.isSafeInteger(value) && value >= 0 ? { fillable: true, value } : { fillable: false };
    }
    if (normalized === "double") return { fillable: true, value };
    return { fillable: false };
  }
  if (typeof value === "boolean") return normalized === "boolean" ? { fillable: true, value } : { fillable: false };
  if (typeof value !== "string") return { fillable: false };
  if (normalized === "keyword" || normalized === "text") return { fillable: true, value };
  if (normalized === "boolean") {
    if (/^true$/i.test(value)) return { fillable: true, value: true };
    if (/^false$/i.test(value)) return { fillable: true, value: false };
    return { fillable: false };
  }
  if (normalized === "date" || normalized === "datetime") {
    const converted = toDateTimeValue(value, state.timeZone ?? "UTC");
    return converted === null ? { fillable: false } : { fillable: true, value: converted };
  }
  if (normalized === "date_nanos") {
    const converted = toDateNanosValue(value, state.timeZone ?? "UTC");
    return converted === null ? { fillable: false } : { fillable: true, value: converted };
  }
  if (normalized === "ip") {
    const converted = canonicalIp(value);
    return converted === undefined ? { fillable: false } : { fillable: true, value: converted };
  }
  if (normalized === "version") {
    return { fillable: true, value };
  }
  return { fillable: false };
}

function applyFillNullStage(table: EsqlTable, stage: EsqlFillNullStage, state: ExpressionParseState): { table: EsqlTable; warnings: string[] } {
  const targets = resolveFillNullTargets(table, stage.targets);
  for (const target of targets) {
    if (target.column.type === "unsupported" && target.explicitlyTargeted) {
      throw badRequest(`ES|QL field [${target.column.name}] has an unsupported type`);
    }
  }
  if (stage.mode === "noop") return { table, warnings: [] };
  if (Array.isArray(stage.value)) {
    return { table, warnings: [`multi_value:${stage.value.length}`] };
  }
  const unfillable: string[] = [];
  for (const target of targets) {
    if (target.column.type === "unsupported") {
      unfillable.push(target.column.name);
      continue;
    }
    const fill = stage.mode === "default"
      ? defaultFillNullValue(target.column.type)
      : fillNullValueForType(stage.value, target.column.type, state);
    if (!fill.fillable) {
      unfillable.push(target.column.name);
      continue;
    }
    for (const row of table.rows) {
      if (sourceField(row, target.column.name) === null || sourceField(row, target.column.name) === undefined) {
        row[target.column.name] = fill.value;
      }
    }
  }
  return { table, warnings: unfillable.length > 0 ? [`unfillable:${stage.mode}:${unfillable.join("\u0000")}`] : [] };
}

function warningLocation(query: string, position: number): string {
  const before = query.slice(0, position);
  const line = before.split("\n").length;
  const column = position - before.lastIndexOf("\n");
  return `Line ${line}:${column}: `;
}

function addEsqlKnnWarning(state: ExpressionParseState, detail: string): void {
  const warnings = state.knnWarnings;
  if (!warnings || warnings.size >= 20) return;
  const query = state.knnWarningQuery ?? "";
  const position = state.knnWarningPosition ?? 0;
  warnings.add(`${warningLocation(query, position)}[KNN] ${detail}`);
}

function formatFillNullWarning(query: string, position: number, value: string): string {
  const location = warningLocation(query, position);
  if (value.startsWith("multi_value:")) {
    return `${location}[FILLNULL] fill value must be a single value, found [${value.slice("multi_value:".length)}] values; no columns were filled`;
  }
  const [, mode = "explicit", names = ""] = value.match(/^unfillable:(default|explicit):(.*)$/s) ?? [];
  const fields = names.split("\u0000").filter(Boolean);
  const shown = fields.slice(0, 10);
  const suffix = fields.length > 10 ? `; only the first 10 of ${fields.length} fields are shown` : "";
  return mode === "default"
    ? `${location}[FILLNULL] the following fields have no default fill value for their type and were left unchanged: [${shown.join(", ")}]; provide an explicit value${suffix}`
    : `${location}[FILLNULL] the fill value could not be applied to the following fields, which were left unchanged: [${shown.join(", ")}]${suffix}`;
}

function formatEsqlUriPartsWarning(query: string, position: number, detail: string): string {
  return `${warningLocation(query, position)}[URI_PARTS] ${detail}; the component fields are null`;
}

function formatEsqlRegisteredDomainWarning(query: string, position: number, detail: string): string {
  return `${warningLocation(query, position)}[REGISTERED_DOMAIN] ${detail}; the component fields are null`;
}

function formatEsqlUserAgentWarning(query: string, position: number, detail: string): string {
  return `${warningLocation(query, position)}[USER_AGENT] ${detail}; the component fields are null`;
}

function formatEsqlIpLocationWarning(query: string, position: number, detail: string): string {
  return `${warningLocation(query, position)}[IP_LOCATION] ${detail}; the component fields are null or use the database-unavailable marker`;
}

function parseExpressionAlias(value: string, params: unknown, state?: ExpressionParseState): { expression: Expr; name: string; type: string } {
  const { expression: source, alias } = splitAlias(value);
  const parsed = parseExpression(source, params, state);
  return { expression: parsed, name: alias ?? expressionName(parsed), type: inferredExpressionType(parsed, []) };
}

function splitPipelineParts(value: string): Array<{ text: string; position: number }> {
  const stages: Array<{ text: string; position: number }> = [];
  let start = 0;
  let depth = 0;
  let quote = "";
  const pushStage = (end: number): void => {
    const raw = value.slice(start, end);
    const leadingWhitespace = raw.length - raw.trimStart().length;
    stages.push({ text: raw.trim(), position: start + leadingWhitespace });
  };
  for (let position = 0; position < value.length; position += 1) {
    const character = value[position]!;
    if (quote) {
      if (quote === "\"\"\"") {
        if (value.startsWith("\"\"\"", position)) {
          quote = "";
          position += 2;
        }
        continue;
      }
      if (character === quote) {
        if (value[position + 1] === quote) position += 1;
        else quote = "";
      } else if (character === "\\") position += 1;
      continue;
    }
    if (character === "\"" && value.startsWith("\"\"\"", position)) {
      quote = "\"\"\"";
      position += 2;
    } else if (character === "'" || character === "\"" || character === "`") quote = character;
    else if (character === "(" || character === "[" || character === "{") depth += 1;
    else if (character === ")" || character === "]" || character === "}") depth -= 1;
    else if (character === "|" && depth === 0 && value[position - 1] !== "|" && value[position + 1] !== "|") {
      pushStage(position);
      start = position + 1;
    }
  }
  pushStage(value.length);
  if (stages.some((stage) => stage.text.length === 0)) throw badRequest("ES|QL pipelines cannot contain an empty command");
  return stages;
}

function splitPipeline(value: string): string[] {
  return splitPipelineParts(value).map((stage) => stage.text);
}

function parseNamedExpression(value: string, params: unknown, state: ExpressionParseState): { name: string; expression: Expr } {
  const alias = splitAlias(value);
  if (alias.alias) return { name: alias.alias, expression: parseExpression(alias.expression, params, state) };
  const assignment = findTopLevelKeyword(value, "=");
  if (assignment > 0 && value[assignment - 1] !== "=" && value[assignment + 1] !== "=") {
    const name = unquoteIdentifier(value.slice(0, assignment));
    if (!/^[A-Za-z_$][A-Za-z0-9_$.]*$/.test(name)) throw badRequest(`ES|QL has an invalid field name [${name}]`);
    return { name, expression: parseExpression(value.slice(assignment + 1), params, state) };
  }
  const expression = parseExpression(value, params, state);
  return { name: expressionName(expression), expression };
}

function parenthesizedEsqlQuery(value: string): string | undefined {
  const text = value.trim();
  if (!text.startsWith("(")) return undefined;
  let depth = 0;
  let quote = "";
  for (let position = 0; position < text.length; position += 1) {
    const character = text[position]!;
    if (quote) {
      if (quote === '"""') {
        if (text.startsWith('"""', position)) { quote = ""; position += 2; }
      } else if (character === "\\") position += 1;
      else if (character === quote) {
        if (text[position + 1] === quote) position += 1;
        else quote = "";
      }
      continue;
    }
    if (character === '"' && text.startsWith('"""', position)) { quote = '"""'; position += 2; }
    else if (character === "'" || character === '"' || character === "`" ) quote = character;
    else if (character === "(") depth += 1;
    else if (character === ")") {
      depth -= 1;
      if (depth === 0) {
        if (text.slice(position + 1).trim()) return undefined;
        const query = text.slice(1, position).trim();
        return /^(FROM|ROW|TS)\b/i.test(query) ? query : undefined;
      }
    }
  }
  return undefined;
}

const ESQL_FROM_METADATA_FIELDS = new Set([
  "_id", "_index", "_score", "_version", "_source", "_ignored", "_index_mode", "_tsid", "_size", "_class", "_name",
  ...ESQL_FILE_METADATA_COLUMNS,
]);
const ESQL_FILE_METADATA_COLUMN_SET = new Set<string>(ESQL_FILE_METADATA_COLUMNS);

function esqlMetadataFieldType(field: string): string {
  if (field === "_score") return "double";
  if (["_version", "_file.size", "_file.record_ref"].includes(field)) return "long";
  if (field === "_source") return "_source";
  if (field === "_tsid") return "_tsid";
  if (field === "_size") return "integer";
  if (field === "_file.modified") return "datetime";
  return "keyword";
}

function parseFromCommand(value: string): { indices: string[]; metadata: string[]; sources: EsqlFromSource[] } {
  const metadataPosition = findTopLevelKeyword(value, "METADATA");
  const indexText = (metadataPosition < 0 ? value : value.slice(0, metadataPosition)).trim();
  const entries = splitTopLevel(indexText, ",");
  const sources = entries.map((entry): EsqlFromSource => {
    const subquery = parenthesizedEsqlQuery(entry);
    return subquery === undefined
      ? { kind: "index", value: unquoteIdentifier(entry.trim()) }
      : { kind: "subquery", value: subquery };
  });
  if (sources.length === 0 || sources.some(({ value: source }) => !source)) throw badRequest("ES|QL FROM requires at least one index pattern or subquery");
  const indices = sources.filter((source) => source.kind === "index").map((source) => source.value);
  const metadata = metadataPosition < 0 ? [] : splitTopLevel(value.slice(metadataPosition + "METADATA".length), ",").map(unquoteIdentifier);
  if (metadata.some((field) => !ESQL_FROM_METADATA_FIELDS.has(field))) {
    const unsupported = metadata.find((field) => !ESQL_FROM_METADATA_FIELDS.has(field));
    throw badRequest(`ES|QL metadata field [${unsupported}] is not supported`);
  }
  return { indices, metadata, sources };
}

function subqueriesInExpressionText(value: string): string[] {
  const tokens = tokenizeExpression(value);
  const queries: string[] = [];
  for (let position = 0; position < tokens.length; position += 1) {
    const token = tokens[position]!;
    if (token.kind !== "word" || token.value.toUpperCase() !== "IN") continue;
    const open = tokens[position + 1];
    const source = tokens[position + 2];
    if (open?.kind !== "symbol" || open.value !== "(" || source?.kind !== "word"
      || !["FROM", "ROW", "TS"].includes(source.value.toUpperCase())) continue;
    let depth = 0;
    let closing = -1;
    for (let index = position + 1; index < tokens.length; index += 1) {
      const candidate = tokens[index]!;
      if (candidate.kind !== "symbol") continue;
      if (candidate.value === "(") depth += 1;
      else if (candidate.value === ")") {
        depth -= 1;
        if (depth === 0) { closing = index; break; }
      }
    }
    if (closing < 0) throw badRequest("ES|QL IN subquery is missing its closing parenthesis");
    const query = value.slice(source.start, tokens[closing]!.start).trim();
    if (!query) throw badRequest("ES|QL IN subquery requires a query");
    queries.push(query);
    position = closing;
  }
  return queries;
}

function esqlStageExpressions(
  command: string,
  argument: string,
  params: unknown,
  state: ExpressionParseState,
): Expr[] {
  if (command === "WHERE") return [parseExpression(argument, params, state)];
  if (command === "EVAL") return splitTopLevel(argument, ",").map((part) => parseNamedExpression(part, params, state).expression);
  if (command === "STATS" || command === "INLINE STATS") {
    const byPosition = findTopLevelKeyword(argument, "BY");
    const metricText = (byPosition < 0 ? argument : argument.slice(0, byPosition)).trim();
    const groupText = byPosition < 0 ? "" : argument.slice(byPosition + 2).trim();
    const expressions: Expr[] = [];
    for (const part of splitTopLevel(metricText, ",")) {
      const wherePosition = findTopLevelKeyword(part, "WHERE");
      const projection = (wherePosition < 0 ? part : part.slice(0, wherePosition)).trim();
      if (projection) expressions.push(parseNamedExpression(projection, params, state).expression);
      if (wherePosition >= 0) expressions.push(parseExpression(part.slice(wherePosition + "WHERE".length), params, state));
    }
    if (groupText) {
      for (const group of splitTopLevel(groupText, ",")) expressions.push(parseNamedExpression(group, params, state).expression);
    }
    return expressions;
  }
  return [];
}

function validatePreparedSubqueryExpressions(
  expression: Expr,
  columns: EsqlColumn[],
  state: ExpressionParseState,
): void {
  if (expression.kind === "binary") {
    if (["IN", "NOT IN"].includes(expression.operator.toUpperCase()) && expression.right.kind === "subquery") {
      subqueryCandidates(expression, evaluationOptions(state, columns));
    }
    validatePreparedSubqueryExpressions(expression.left, columns, state);
    if (expression.right.kind !== "subquery") validatePreparedSubqueryExpressions(expression.right, columns, state);
  } else if (expression.kind === "list" || expression.kind === "tuple") {
    expression.values.forEach((value) => validatePreparedSubqueryExpressions(value, columns, state));
  } else if (expression.kind === "map") {
    expression.entries.forEach((entry) => validatePreparedSubqueryExpressions(entry.value, columns, state));
  } else if (expression.kind === "unary" || expression.kind === "cast" || expression.kind === "is_null") {
    validatePreparedSubqueryExpressions(expression.value, columns, state);
  } else if (expression.kind === "between") {
    validatePreparedSubqueryExpressions(expression.value, columns, state);
    validatePreparedSubqueryExpressions(expression.lower, columns, state);
    validatePreparedSubqueryExpressions(expression.upper, columns, state);
  } else if (expression.kind === "case") {
    for (const branch of expression.branches) {
      validatePreparedSubqueryExpressions(branch.when, columns, state);
      validatePreparedSubqueryExpressions(branch.then, columns, state);
    }
    if (expression.otherwise) validatePreparedSubqueryExpressions(expression.otherwise, columns, state);
  } else if (expression.kind === "call") {
    expression.args.forEach((argument) => validatePreparedSubqueryExpressions(argument, columns, state));
  }
}

function validateEsqlStageSubqueries(
  command: string,
  argument: string,
  params: unknown,
  columns: EsqlColumn[],
  state: ExpressionParseState,
): void {
  const validationState = { ...state };
  if (command === "EVAL") {
    const availableColumns = columns.map((column) => ({ ...column }));
    for (const part of splitTopLevel(argument, ",")) {
      const item = parseNamedExpression(part, params, validationState);
      validatePreparedSubqueryExpressions(item.expression, availableColumns, validationState);
      const type = inferredExpressionType(item.expression, availableColumns);
      const existing = availableColumns.find((column) => column.name === item.name);
      if (existing) existing.type = type;
      else availableColumns.push({ name: item.name, type });
    }
    return;
  }
  for (const expression of esqlStageExpressions(command, argument, params, validationState)) {
    validatePreparedSubqueryExpressions(expression, columns, validationState);
  }
}

async function prepareEsqlSubqueries(
  engine: ElasticsearchEngine,
  queryTexts: string[],
  state: ExpressionParseState,
  options: EsqlExecutionOptions,
  depth: number,
): Promise<void> {
  const results = state.subqueryResults ??= new Map<string, EsqlSubqueryResult>();
  for (const query of queryTexts) {
    if (results.has(query)) continue;
    if (depth >= 16) throw badRequest("ES|QL subqueries exceed the maximum nesting depth [16]");
    const nestedOptions: InternalEsqlExecutionOptions = {
      ...options,
      profile: false,
      includeExecutionMetadata: false,
      [esqlSubqueryDepthKey]: depth + 1,
      ...(state.queryNow === undefined ? {} : { [esqlQueryNowKey]: state.queryNow }),
    };
    const result = await executeEsql(engine, query, nestedOptions);
    if (result.values.length > (options.maxRows ?? 1_000_000)) {
      throw badRequest(`ES|QL subquery exceeds the maximum row count [${options.maxRows ?? 1_000_000}]`);
    }
    results.set(query, {
      columns: result.columns.map((column) => ({ ...column })),
      values: result.values.map((row) => [...row]),
      ...(result._shards ? { shards: { ...result._shards } } : {}),
    });
  }
}

const timeSeriesPromQLFunctions = new Map([
  ["ABSENT_OVER_TIME", "absent_over_time"], ["AVG_OVER_TIME", "avg_over_time"], ["CHANGES", "changes"],
  ["COUNT_DISTINCT_OVER_TIME", "count_distinct_over_time"], ["COUNT_OVER_TIME", "count_over_time"], ["DELTA", "delta"], ["DERIV", "deriv"],
  ["FIRST_OVER_TIME", "first_over_time"], ["IDELTA", "idelta"], ["INCREASE", "increase"],
  ["IRATE", "irate"], ["LAST_OVER_TIME", "last_over_time"], ["MAX_OVER_TIME", "max_over_time"],
  ["MIN_OVER_TIME", "min_over_time"], ["PERCENTILE_OVER_TIME", "quantile_over_time"], ["PRESENT_OVER_TIME", "present_over_time"], ["RATE", "rate"],
  ["RESETS", "resets"], ["STDDEV_OVER_TIME", "stddev_over_time"], ["SUM_OVER_TIME", "sum_over_time"],
  ["VARIANCE_OVER_TIME", "stdvar_over_time"],
]);

const timeSeriesOuterAggregations = new Set(["AVG", "COUNT", "MAX", "MEDIAN", "MIN", "SUM"]);

interface ParsedTimeSeriesMetric {
  name: string;
  expression: Extract<Expr, { kind: "call" }>;
  timeSeriesFunction: string;
  field: string;
  outerAggregation?: string;
  parameter?: number;
}

interface ParsedTimeSeriesStats {
  metrics: ParsedTimeSeriesMetric[];
  groups: Array<{
    name: string;
    expression: Expr;
    type: string;
    without?: { excludedFields: string[] };
  }>;
  bucketExpression?: Expr;
  bucketMs?: number;
}

function timeSeriesDurationMilliseconds(value: unknown): number | undefined {
  const span = parseEsqlTimeSpan(value, "time_duration");
  if (!span || span.count <= 0) return undefined;
  const unitMilliseconds: Record<EsqlTimeSpan["unit"], number> = {
    year: 0, quarter: 0, month: 0, week: 7 * 86_400_000, day: 86_400_000,
    hour: 3_600_000, minute: 60_000, second: 1_000, millisecond: 1,
  };
  const milliseconds = span.count * unitMilliseconds[span.unit];
  return Number.isSafeInteger(milliseconds) && milliseconds > 0 ? milliseconds : undefined;
}

function parseTimeSeriesStats(argument: string, params: unknown, state: ExpressionParseState, resolveOptions: boolean): ParsedTimeSeriesStats {
  const byPosition = findTopLevelKeyword(argument, "BY");
  const metricText = (byPosition < 0 ? argument : argument.slice(0, byPosition)).trim();
  const groupText = byPosition < 0 ? "" : argument.slice(byPosition + 2).trim();
  const groups = groupText ? splitTopLevel(groupText, ",").map((part) => {
    const named = parseNamedExpression(part, params, state);
    const expression = named.expression;
    const withoutCalls = expressionCalls(expression, "WITHOUT");
    if (withoutCalls.length > 0 && (expression.kind !== "call" || expression.name.toUpperCase() !== "WITHOUT")) {
      throw badRequest("ES|QL WITHOUT must be used directly as a TS STATS grouping expression");
    }
    if (expression.kind !== "call" || expression.name.toUpperCase() !== "WITHOUT") {
      return { name: named.name, expression, type: inferredExpressionType(expression, []) };
    }
    const excludedFields = expression.args.map((field): string => {
      if (field.kind !== "field") throw badRequest("ES|QL WITHOUT requires field names as arguments");
      return field.name;
    });
    const assignment = findTopLevelKeyword(part, "=");
    const hasAlias = Boolean(splitAlias(part).alias)
      || assignment > 0 && part[assignment - 1] !== "=" && part[assignment + 1] !== "=";
    return {
      name: hasAlias ? named.name : "_timeseries",
      expression,
      type: "keyword",
      without: { excludedFields: [...new Set(excludedFields)] },
    };
  }) : [];
  const bucketGroups = groups.filter(({ expression }) => expression.kind === "call" && expression.name.toUpperCase() === "TBUCKET");
  if (bucketGroups.length > 1) throw badRequest("ES|QL TS STATS supports one TBUCKET grouping expression");
  const bucketExpression = bucketGroups[0]?.expression;
  let bucketMs: number | undefined;
  if (bucketExpression?.kind === "call") {
    if (bucketExpression.args.length !== 1) throw badRequest("ES|QL TS TBUCKET requires one fixed time-duration argument");
    if (resolveOptions) {
      const value = evaluate(bucketExpression.args[0]!, {}, evaluationOptions(state, []));
      bucketMs = timeSeriesDurationMilliseconds(value);
      if (bucketMs === undefined) throw badRequest("ES|QL TS TBUCKET requires a positive fixed time duration");
    }
  }
  const metrics = splitTopLevel(metricText, ",").map((part): ParsedTimeSeriesMetric => {
    const named = parseNamedExpression(part, params, state);
    let expression: Expr = named.expression;
    let outerAggregation: string | undefined;
    if (expression.kind === "call" && timeSeriesOuterAggregations.has(expression.name.toUpperCase())) {
      if (expression.args.length !== 1 || expression.args[0] === undefined) {
        throw badRequest(`ES|QL TS outer aggregation [${expression.name}] requires one metric expression`);
      }
      outerAggregation = expression.name.toUpperCase();
      const inner = expression.args[0];
      expression = inner.kind === "field"
        ? { kind: "call", name: "LAST_OVER_TIME", args: [inner] }
        : inner;
    }
    if (expression.kind !== "call") throw badRequest("ES|QL TS STATS requires a time-series aggregation function");
    const timeSeriesFunction = expression.name.toUpperCase();
    if (!timeSeriesPromQLFunctions.has(timeSeriesFunction)) {
      throw badRequest(`ES|QL TS time-series aggregation [${expression.name}] is not supported`);
    }
    const parameterFunction = ["COUNT_DISTINCT_OVER_TIME", "PERCENTILE_OVER_TIME"].includes(timeSeriesFunction);
    const validArgumentCount = timeSeriesFunction === "PERCENTILE_OVER_TIME"
      ? expression.args.length === 2
      : expression.args.length >= 1 && expression.args.length <= 2;
    if (!validArgumentCount || expression.args[0]?.kind !== "field") {
      throw badRequest(`ES|QL TS ${timeSeriesFunction} requires a metric field and valid optional parameter`);
    }
    let parameter: number | undefined;
    if (parameterFunction && resolveOptions) {
      parameter = expression.args[1] === undefined
        ? timeSeriesFunction === "COUNT_DISTINCT_OVER_TIME" ? 3_000 : undefined
        : Number(evaluate(expression.args[1], {}, evaluationOptions(state, [])));
      if (parameter === undefined) throw badRequest(`ES|QL TS ${timeSeriesFunction} requires a parameter`);
      if (!Number.isFinite(parameter)) throw badRequest(`ES|QL TS ${timeSeriesFunction} parameter must be numeric`);
      if (timeSeriesFunction === "PERCENTILE_OVER_TIME" && (parameter < 0 || parameter > 100)) {
        throw badRequest("ES|QL TS PERCENTILE_OVER_TIME percentile must be between 0 and 100");
      }
      if (timeSeriesFunction === "COUNT_DISTINCT_OVER_TIME" && (!Number.isSafeInteger(parameter) || parameter < 1 || parameter > 40_000)) {
        throw badRequest("ES|QL TS COUNT_DISTINCT_OVER_TIME precision must be an integer between 1 and 40000");
      }
    } else if (expression.args[1] && resolveOptions) {
      const window = timeSeriesDurationMilliseconds(evaluate(expression.args[1], {}, evaluationOptions(state, [])));
      if (window === undefined) throw badRequest(`ES|QL TS ${timeSeriesFunction} window must be a positive time duration`);
    }
    if (!outerAggregation && groups.some(({ expression: group }) =>
      group.kind !== "call" || !["TBUCKET", "WITHOUT"].includes(group.name.toUpperCase()))) {
      throw badRequest("ES|QL TS bare time-series aggregations group by dimensions automatically");
    }
    return {
      name: named.name,
      expression,
      timeSeriesFunction,
      field: (expression.args[0] as Extract<Expr, { kind: "field" }>).name,
      ...(outerAggregation ? { outerAggregation } : {}),
      ...(parameter === undefined ? {} : { parameter }),
    };
  });
  if (metrics.length === 0) throw badRequest("ES|QL TS STATS requires at least one time-series aggregation");
  return { metrics, groups, ...(bucketExpression ? { bucketExpression } : {}), ...(bucketMs ? { bucketMs } : {}) };
}

function validateTimeSeriesSourceStages(stages: EsqlPipelineStage[], state: ExpressionParseState): void {
  const metadataPosition = stages.findIndex(({ command }) => command === "METRICS_INFO" || command === "TS_INFO");
  const firstStatsPosition = stages.findIndex(({ command }, position) => command === "STATS" && (metadataPosition < 0 || position < metadataPosition));
  if (firstStatsPosition < 0) return;
  if (stages.slice(0, firstStatsPosition).some(({ command }) => ["FORK", "ORDER", "SORT"].includes(command))) {
    throw badRequest("ES|QL TS cannot reorder rows before its first STATS command");
  }
  parseTimeSeriesStats(stages[firstStatsPosition]!.argument, undefined, state, false);
}

function validateTimeSeriesInfoStages(sourceCommand: string, stages: EsqlPipelineStage[]): void {
  const positions = stages.flatMap(({ command }, position) => command === "METRICS_INFO" || command === "TS_INFO" ? [position] : []);
  const containsNestedInfo = (branchStages: EsqlPipelineStage[]): boolean => branchStages.some((branchStage) =>
    branchStage.command === "METRICS_INFO" || branchStage.command === "TS_INFO"
    || branchStage.command === "FORK" && parseForkBranches(branchStage.argument).some((branch) => containsNestedInfo(branch.stages)));
  for (const candidate of stages) {
    if (candidate.command === "FORK" && parseForkBranches(candidate.argument).some((branch) => containsNestedInfo(branch.stages))) {
      throw badRequest("ES|QL METRICS_INFO and TS_INFO cannot be used inside FORK branches");
    }
  }
  if (positions.length === 0) return;
  if (sourceCommand !== "TS") throw badRequest("ES|QL METRICS_INFO and TS_INFO can only be used after a TS source command");
  if (positions.length > 1) throw badRequest("ES|QL queries can contain only one METRICS_INFO or TS_INFO command");
  const position = positions[0]!;
  const stage = stages[position]!;
  if (stage.argument.trim()) throw badRequest("ES|QL " + stage.command + " does not accept arguments");
  const blockingCommands = new Set(["DEDUP", "FORK", "LIMIT", "SAMPLE", "SORT", "ORDER", "STATS", "TS_COLLAPSE"]);
  const blocker = stages.slice(0, position).find(({ command }) => blockingCommands.has(command));
  if (blocker) throw badRequest("ES|QL " + stage.command + " must appear before [" + blocker.command + "]");
}

function firstTimeSeriesStatsStage(stages: EsqlPipelineStage[]): EsqlPipelineStage | undefined {
  const metadataPosition = stages.findIndex(({ command }) => command === "METRICS_INFO" || command === "TS_INFO");
  return stages.find(({ command }, position) => command === "STATS" && (metadataPosition < 0 || position < metadataPosition));
}

interface TimeSeriesMetricMapping {
  fieldType: string;
  metricType: string;
}

interface TimeSeriesMappingInfo {
  dimensions: string[];
  metrics: Map<string, TimeSeriesMetricMapping>;
}

interface TimeSeriesMetricMetadata {
  field: string;
  fieldType: string;
  metricType: string;
  unit: string | null;
}

interface TimeRangeConstraint {
  from: number;
  to: number;
  specified: boolean;
}

interface TimeSeriesInfoRow {
  metric_name: string;
  data_stream: string | string[] | null;
  unit: string | null;
  metric_type: string;
  field_type: string;
  dimension_fields: string[];
  dimensions?: string;
}

const timeSeriesInfoColumns: EsqlColumn[] = [
  { name: "metric_name", type: "keyword" },
  { name: "data_stream", type: "keyword" },
  { name: "unit", type: "keyword" },
  { name: "metric_type", type: "keyword" },
  { name: "field_type", type: "keyword" },
  { name: "dimension_fields", type: "keyword" },
];

function timeSeriesMetricMetadata(index: { mappings: Record<string, unknown> }): { dimensions: string[]; metrics: TimeSeriesMetricMetadata[] } {
  const dimensions = new Set<string>();
  const metrics: TimeSeriesMetricMetadata[] = [];
  const visit = (properties: Record<string, unknown>, prefix = ""): void => {
    for (const [name, raw] of Object.entries(properties)) {
      const definition = raw !== null && typeof raw === "object" && !Array.isArray(raw) ? raw as Record<string, unknown> : {};
      const field = prefix ? prefix + "." + name : name;
      if (definition.time_series_dimension === true) dimensions.add(field);
      if (typeof definition.time_series_metric === "string") {
        const meta = definition.meta !== null && typeof definition.meta === "object" && !Array.isArray(definition.meta)
          ? definition.meta as Record<string, unknown>
          : {};
        metrics.push({
          field,
          fieldType: String(definition.type ?? "object"),
          metricType: definition.time_series_metric,
          unit: typeof meta.unit === "string" ? meta.unit : null,
        });
      }
      const nested = definition.properties;
      if (nested !== null && typeof nested === "object" && !Array.isArray(nested)) visit(nested as Record<string, unknown>, field);
    }
  };
  const properties = index.mappings.properties;
  if (properties !== null && typeof properties === "object" && !Array.isArray(properties)) visit(properties as Record<string, unknown>);
  return { dimensions: [...dimensions].sort(), metrics };
}

function emptyTimeRangeConstraint(): TimeRangeConstraint {
  return { from: Number.NEGATIVE_INFINITY, to: Number.POSITIVE_INFINITY, specified: false };
}

function mergeTimeRangeConstraints(left: TimeRangeConstraint, right: TimeRangeConstraint): TimeRangeConstraint {
  return {
    from: Math.max(left.from, right.from),
    to: Math.min(left.to, right.to),
    specified: left.specified || right.specified,
  };
}

function timeRangeBound(value: unknown, queryNow: number): number | null {
  if (typeof value === "string") {
    const match = /^now(?:([+-])(\d+(?:\.\d+)?)(ms|s|m|h|d|w))?(?:\/(s|m|h|d|w))?$/i.exec(value.trim());
    if (match) {
      const multipliers: Record<string, number> = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000, w: 604_800_000 };
      const offset = match[2] && match[3] ? Number(match[2]) * multipliers[match[3]!.toLowerCase()]! : 0;
      let timestamp = queryNow + (match[1] === "-" ? -offset : offset);
      const roundUnit = match[4]?.toLowerCase();
      if (roundUnit === "s") timestamp = Math.floor(timestamp / 1_000) * 1_000;
      else if (roundUnit === "m") timestamp = Math.floor(timestamp / 60_000) * 60_000;
      else if (roundUnit === "h") timestamp = Math.floor(timestamp / 3_600_000) * 3_600_000;
      else if (roundUnit === "d") {
        const date = new Date(timestamp);
        timestamp = Date.UTC(date.getUTCFullYear(), date.getUTCMonth(), date.getUTCDate());
      } else if (roundUnit === "w") {
        const date = new Date(timestamp);
        timestamp = Date.UTC(date.getUTCFullYear(), date.getUTCMonth(), date.getUTCDate() - ((date.getUTCDay() + 6) % 7));
      }
      return Number.isFinite(timestamp) ? timestamp : null;
    }
  }
  return parseRangeDate(value);
}

function timeRangeFromEsqlExpression(expression: Expr, state: ExpressionParseState): TimeRangeConstraint {
  if (expression.kind === "binary" && expression.operator.toUpperCase() === "AND") {
    return mergeTimeRangeConstraints(
      timeRangeFromEsqlExpression(expression.left, state),
      timeRangeFromEsqlExpression(expression.right, state),
    );
  }
  if (expression.kind === "between" && expression.value.kind === "field" && expression.value.name === "@timestamp" && !expression.not) {
    const lower = evaluate(expression.lower, {}, evaluationOptions(state, []));
    const upper = evaluate(expression.upper, {}, evaluationOptions(state, []));
    const from = timeRangeBound(lower, state.queryNow ?? Date.now());
    const to = timeRangeBound(upper, state.queryNow ?? Date.now());
    if (from !== null && to !== null) return { from, to, specified: true };
  }
  if (expression.kind !== "binary" || !["<", "<=", ">", ">=", "=="].includes(expression.operator)) return emptyTimeRangeConstraint();
  let field: Expr = expression.left;
  let value: Expr = expression.right;
  let operator = expression.operator;
  if (field.kind !== "field" || field.name !== "@timestamp") {
    field = expression.right;
    value = expression.left;
    operator = operator === "<" ? ">" : operator === "<=" ? ">=" : operator === ">" ? "<" : operator === ">=" ? "<=" : operator;
  }
  if (field.kind !== "field" || field.name !== "@timestamp") return emptyTimeRangeConstraint();
  const constant = isConstantExpression(value) || value.kind === "call" && value.name.toUpperCase() === "NOW";
  if (!constant) return emptyTimeRangeConstraint();
  let evaluated: unknown;
  try {
    evaluated = evaluate(value, {}, evaluationOptions(state, []));
  } catch {
    return emptyTimeRangeConstraint();
  }
  const timestamp = timeRangeBound(evaluated, state.queryNow ?? Date.now());
  if (timestamp === null) return emptyTimeRangeConstraint();
  if (operator === "==") return { from: timestamp, to: timestamp, specified: true };
  if (operator === ">" || operator === ">=") return { from: timestamp, to: Number.POSITIVE_INFINITY, specified: true };
  return { from: Number.NEGATIVE_INFINITY, to: timestamp, specified: true };
}

function timeRangeFromQueryFilter(filter: unknown, queryNow: number): TimeRangeConstraint {
  if (filter === null || typeof filter !== "object" || Array.isArray(filter)) return emptyTimeRangeConstraint();
  const object = filter as Record<string, unknown>;
  const range = object.range;
  let result = emptyTimeRangeConstraint();
  if (range !== null && typeof range === "object" && !Array.isArray(range)) {
    const timestampRange = (range as Record<string, unknown>)["@timestamp"];
    if (timestampRange !== null && typeof timestampRange === "object" && !Array.isArray(timestampRange)) {
      const bounds = timestampRange as Record<string, unknown>;
      let from = Number.NEGATIVE_INFINITY;
      let to = Number.POSITIVE_INFINITY;
      for (const key of ["gte", "gt", "from"]) {
        if (bounds[key] !== undefined) {
          const bound = timeRangeBound(bounds[key], queryNow);
          if (bound !== null) from = Math.max(from, bound);
        }
      }
      for (const key of ["lte", "lt", "to"]) {
        if (bounds[key] !== undefined) {
          const bound = timeRangeBound(bounds[key], queryNow);
          if (bound !== null) to = Math.min(to, bound);
        }
      }
      if (Number.isFinite(from) || Number.isFinite(to)) result = { from, to, specified: true };
    }
  }
  const bool = object.bool;
  if (bool !== null && typeof bool === "object" && !Array.isArray(bool)) {
    const boolObject = bool as Record<string, unknown>;
    for (const key of ["filter", "must"]) {
      const clauses = Array.isArray(boolObject[key]) ? boolObject[key] as unknown[] : boolObject[key] === undefined ? [] : [boolObject[key]];
      for (const clause of clauses) result = mergeTimeRangeConstraints(result, timeRangeFromQueryFilter(clause, queryNow));
    }
  }
  return result;
}

function timeSeriesInfoLimit(value: unknown): number {
  if (value === -1 || value === "-1") return Number.POSITIVE_INFINITY;
  if (typeof value === "string") {
    const match = /^(\d+(?:\.\d+)?)(ms|s|m|h|d|w)$/.exec(value.trim());
    if (match) {
      const multipliers: Record<string, number> = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000, w: 604_800_000 };
      const milliseconds = Number(match[1]) * multipliers[match[2]!]!;
      if (Number.isFinite(milliseconds) && milliseconds > 0) return milliseconds;
    }
  }
  return 86_400_000;
}

function sourceIndexForEsqlRow(row: Record<string, unknown>): string | undefined {
  return (row as Record<PropertyKey, unknown>)[esqlSourceIndex] as string | undefined;
}

function sourceIdForEsqlRow(row: Record<string, unknown>): string | undefined {
  return (row as Record<PropertyKey, unknown>)[esqlSourceId] as string | undefined;
}

function sourceDocumentForEsqlRow(row: Record<string, unknown>): Record<string, unknown> | undefined {
  return (row as Record<PropertyKey, unknown>)[esqlSourceDocument] as Record<string, unknown> | undefined;
}

function sourceMetadataForEsqlRow(row: Record<string, unknown>): { mappings: Record<string, unknown>; settings: Record<string, unknown> } | undefined {
  return (row as Record<PropertyKey, unknown>)[esqlSourceMetadata] as { mappings: Record<string, unknown>; settings: Record<string, unknown> } | undefined;
}

export function attachEsqlFederationSourceContext(
  row: Record<string, unknown>,
  index: string,
  id: string,
  metadata: { mappings: Record<string, unknown>; settings: Record<string, unknown> },
): void {
  Object.defineProperty(row, esqlSourceIndex, { value: index, enumerable: true });
  Object.defineProperty(row, esqlSourceId, { value: id, enumerable: true });
  Object.defineProperty(row, esqlSourceMetadata, { value: metadata, enumerable: true });
}

function metadataFieldsForEsqlRow(row: Record<string, unknown>): ReadonlySet<string> | undefined {
  return (row as Record<PropertyKey, unknown>)[esqlMetadataFields] as ReadonlySet<string> | undefined;
}

function rowWithEsqlSourceContext(row: Record<string, unknown>, source: Record<string, unknown>): Record<string, unknown> {
  const contextual = structuredClone(row);
  const sourceIndex = sourceIndexForEsqlRow(source);
  const sourceId = sourceIdForEsqlRow(source);
  const sourceDocument = sourceDocumentForEsqlRow(source);
  const sourceMetadata = sourceMetadataForEsqlRow(source);
  const metadataFields = metadataFieldsForEsqlRow(source);
  if (sourceIndex !== undefined) Object.defineProperty(contextual, esqlSourceIndex, { value: sourceIndex, enumerable: true });
  if (sourceId !== undefined) Object.defineProperty(contextual, esqlSourceId, { value: sourceId, enumerable: true });
  if (sourceDocument !== undefined) Object.defineProperty(contextual, esqlSourceDocument, { value: structuredClone(sourceDocument), enumerable: true });
  if (sourceMetadata !== undefined) Object.defineProperty(contextual, esqlSourceMetadata, { value: sourceMetadata, enumerable: true });
  if (metadataFields !== undefined) Object.defineProperty(contextual, esqlMetadataFields, { value: metadataFields, enumerable: true });
  return contextual;
}

function esqlRecord(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : undefined;
}

function createEsqlFullTextMatcher(
  engine: ElasticsearchEngine,
  state: ExpressionParseState,
  columns: EsqlColumn[],
): (name: "MATCH" | "QSTR" | "KQL", args: unknown[], row: Record<string, unknown>, expression?: Expr) => boolean {
  const metadataByIndex = new Map<string, { mappings: Record<string, unknown>; settings: Record<string, unknown> } | undefined>();
  const mappedFieldTypesByIndex = new Map<string, Map<string, string>>();
  const metadataForRow = (row: Record<string, unknown>): { mappings: Record<string, unknown>; settings: Record<string, unknown> } | undefined => {
    const indexName = sourceIndexForEsqlRow(row) ?? (typeof row._index === "string" ? row._index : undefined);
    if (!indexName) return undefined;
    const sourceMetadata = sourceMetadataForEsqlRow(row);
    if (sourceMetadata) {
      metadataByIndex.set(indexName, sourceMetadata);
      return sourceMetadata;
    }
    if (!metadataByIndex.has(indexName)) {
      const index = engine.listReadableIndices(indexName).find((item) => item.name === indexName);
      metadataByIndex.set(indexName, index ? { mappings: index.mappings, settings: index.settings } : undefined);
    }
    return metadataByIndex.get(indexName);
  };
  return (name, args, row, expression) => {
    if (name === "MATCH") {
      if (args.length < 2 || args.length > 3) throw badRequest("ES|QL MATCH requires a field, query, and optional options");
      const target = args[0];
      const queryValue = args[1];
      if (target === null || target === undefined || queryValue === null || queryValue === undefined) return false;
      const options = args[2] === undefined ? {} : esqlRecord(args[2]);
      if (!options) throw badRequest("ES|QL MATCH options must be an object");
      validateEsqlMatchOptions(options);
      const matchOptions = { lenient: true, ...options };
      const fieldExpression = expression?.kind === "call" ? expression.args[0] : undefined;
      const requestedFieldName = fieldExpression?.kind === "field" ? fieldExpression.name : undefined;
      const metadata = metadataForRow(row);
      const indexName = sourceIndexForEsqlRow(row) ?? (typeof row._index === "string" ? row._index : undefined);
      const mappedFieldTypes = metadata && indexName
        ? (mappedFieldTypesByIndex.get(indexName) ?? (() => {
          const fieldTypes = mappingFieldTypes(metadata.mappings);
          mappedFieldTypesByIndex.set(indexName, fieldTypes);
          return fieldTypes;
        })())
        : undefined;
      const mappedType = requestedFieldName && mappedFieldTypes
        ? mappedFieldTypes.get(requestedFieldName)
        : undefined;
      if (mappedType === "semantic") throw badRequest(`ES|QL does not support querying semantic field [${requestedFieldName}]`);
      const sourceDocument = sourceDocumentForEsqlRow(row) ?? row;
      const useMappedField = requestedFieldName !== undefined
        && state.computedFields?.has(requestedFieldName) !== true
        && mappedType !== undefined
        && fieldValue(sourceDocument, requestedFieldName) !== undefined
        && matchExpressionAnalyzer(fieldExpression, state) === undefined;
      const fieldName = useMappedField ? requestedFieldName! : "__esql_runtime_match_value__";
      const query = { match: { [fieldName]: { query: queryValue, ...matchOptions } } };
      const documentSource = useMappedField ? sourceDocument! : { [fieldName]: target };
      const mappings = useMappedField
        ? metadata!.mappings
        : {
          properties: {
            [fieldName]: {
              type: inferredExpressionType(fieldExpression ?? { kind: "literal", value: target }, columns) === "null"
                ? "text"
                : inferredExpressionType(fieldExpression ?? { kind: "literal", value: target }, columns),
              ...(matchExpressionAnalyzer(fieldExpression, state) === undefined ? {} : { analyzer: matchExpressionAnalyzer(fieldExpression, state) }),
            },
          },
        };
      return matchesQuery(documentSource, sourceIdForEsqlRow(row) ?? "", query, [], mappings, {
        mappings,
        ...(metadata ? { settings: metadata.settings } : {}),
        ...(indexName ? { indexName } : {}),
        ...(state.queryNow === undefined ? {} : { now: state.queryNow }),
      });
    }
    if (args.length < 1 || args.length > 2) throw badRequest(`ES|QL ${name} requires one or two arguments`);
    const queryText = args[0];
    if (queryText === null || queryText === undefined) return false;
    if (typeof queryText !== "string") throw badRequest(`ES|QL ${name} query must be a keyword or text value`);
    const options = args[1] === undefined ? {} : esqlRecord(args[1]);
    if (!options) throw badRequest(`ES|QL ${name} options must be an object`);
    const allowedOptions = name === "QSTR"
      ? new Set([
        "default_field", "allow_leading_wildcard", "analyze_wildcard", "analyzer", "auto_generate_synonyms_phrase_query",
        "fuzziness", "boost", "default_operator", "enable_position_increments", "fields", "fuzzy_max_expansions",
        "fuzzy_prefix_length", "fuzzy_transpositions", "lenient", "max_determinized_states", "minimum_should_match",
        "phrase_slop", "quote_analyzer", "quote_field_suffix", "rewrite", "time_zone", "type",
      ])
      : new Set(["case_insensitive", "time_zone", "default_field", "boost"]);
    const unsupported = Object.keys(options).find((option) => !allowedOptions.has(option));
    if (unsupported) throw badRequest(`ES|QL ${name} does not support option [${unsupported}]`);
    const booleanOptions = name === "QSTR"
      ? ["allow_leading_wildcard", "analyze_wildcard", "auto_generate_synonyms_phrase_query", "enable_position_increments", "fuzzy_transpositions", "lenient"]
      : ["case_insensitive"];
    for (const option of booleanOptions) {
      if (options[option] !== undefined && typeof options[option] !== "boolean") {
        throw badRequest(`ES|QL ${name} [${option}] must be a boolean`);
      }
    }
    if (options.default_field !== undefined && typeof options.default_field !== "string") {
      throw badRequest(`ES|QL ${name} [default_field] must be a keyword`);
    }
    if (options.time_zone !== undefined && typeof options.time_zone !== "string") {
      throw badRequest(`ES|QL ${name} [time_zone] must be a keyword`);
    }
    if (options.boost !== undefined && (typeof options.boost !== "number" || !Number.isFinite(options.boost) || options.boost < 0)) {
      throw badRequest(`ES|QL ${name} [boost] must be a non-negative number`);
    }
    if (name === "QSTR" && options.default_operator !== undefined
      && (typeof options.default_operator !== "string" || !["AND", "OR"].includes(options.default_operator.toUpperCase()))) {
      throw badRequest("ES|QL QSTR [default_operator] must be [AND] or [OR]");
    }
    if (name === "QSTR" && options.fields !== undefined
      && (!Array.isArray(options.fields) || options.fields.some((field) => typeof field !== "string"))) {
      throw badRequest("ES|QL QSTR [fields] must be an array of keywords");
    }
    if (name === "QSTR") {
      for (const option of ["analyzer", "fuzziness", "quote_analyzer", "quote_field_suffix", "rewrite", "time_zone"]) {
        if (options[option] !== undefined && typeof options[option] !== "string") {
          throw badRequest(`ES|QL QSTR [${option}] must be a keyword`);
        }
      }
      for (const option of ["fuzzy_max_expansions", "fuzzy_prefix_length", "max_determinized_states", "phrase_slop"]) {
        if (options[option] !== undefined && (typeof options[option] !== "number" || !Number.isSafeInteger(options[option]) || options[option] < 0)) {
          throw badRequest(`ES|QL QSTR [${option}] must be a non-negative integer`);
        }
      }
      if (options.minimum_should_match !== undefined
        && typeof options.minimum_should_match !== "number" && typeof options.minimum_should_match !== "string") {
        throw badRequest("ES|QL QSTR [minimum_should_match] must be a number or keyword");
      }
      if (options.allow_leading_wildcard === false && /(?:^|[\s(:])[*?]/.test(queryText)) {
        throw badRequest("ES|QL QSTR query uses a leading wildcard while [allow_leading_wildcard] is false");
      }
    }
    const metadata = metadataForRow(row);
    const query = name === "KQL" ? compileEsqlKqlQuery(queryText, options, metadata?.mappings, row, columns) : {
      query_string: { query: queryText, ...options },
    };
    const indexName = sourceIndexForEsqlRow(row) ?? (typeof row._index === "string" ? row._index : undefined);
    const mappedFieldTypes = metadata && indexName
      ? (mappedFieldTypesByIndex.get(indexName) ?? (() => {
        const fieldTypes = mappingFieldTypes(metadata.mappings);
        mappedFieldTypesByIndex.set(indexName, fieldTypes);
        return fieldTypes;
      })())
      : undefined;
    const targets = name === "KQL" ? queryFieldTargets(query) : queryStringFieldTargets(queryText, options);
    const unsupportedField = [...(mappedFieldTypes ?? new Map<string, string>())]
      .find(([field, type]) => type === "semantic" && targets.some((target) => esqlQueryTargetMatchesField(target, field)))?.[0];
    if (unsupportedField) throw badRequest(`ES|QL does not support querying semantic field [${unsupportedField}]`);
    const id = sourceIdForEsqlRow(row) ?? String(row._id ?? "");
    return matchesQuery(row, id, query, [], metadata?.mappings, {
      ...(metadata ? { mappings: metadata.mappings, settings: metadata.settings } : {}),
      ...(state.queryNow === undefined ? {} : { now: state.queryNow }),
    });
  };
}

function createEsqlFullTextScorer(
  engine: ElasticsearchEngine,
  state: ExpressionParseState,
  columns: EsqlColumn[],
): (expression: Expr, row: Record<string, unknown>) => number {
  const metadataByIndex = new Map<string, { mappings: Record<string, unknown>; settings: Record<string, unknown> } | undefined>();
  const fieldTypesByIndex = new Map<string, Map<string, string>>();
  const scoresByQuery = new Map<string, Map<string, number>>();
  const evaluation = evaluationOptions(state, columns);
  const metadataForRow = (row: Record<string, unknown>) => {
    const indexName = sourceIndexForEsqlRow(row) ?? (typeof row._index === "string" ? row._index : undefined);
    if (!indexName) return undefined;
    const sourceMetadata = sourceMetadataForEsqlRow(row);
    if (sourceMetadata) {
      metadataByIndex.set(indexName, sourceMetadata);
      return sourceMetadata;
    }
    if (!metadataByIndex.has(indexName)) {
      const index = engine.listReadableIndices(indexName).find((item) => item.name === indexName);
      metadataByIndex.set(indexName, index ? { mappings: index.mappings, settings: index.settings } : undefined);
    }
    return metadataByIndex.get(indexName);
  };
  const searchScores = (indexName: string, query: unknown): Map<string, number> => {
    const cacheKey = `${indexName}\u0000${stableEsqlValue(query)}`;
    const cached = scoresByQuery.get(cacheKey);
    if (cached) return cached;
    const scores = new Map<string, number>();
    const pageSize = 10_000;
    let searchAfter: unknown[] | undefined;
    while (true) {
      const result = engine.search(indexName, {
        query,
        size: pageSize,
        sort: [{ _shard_doc: { order: "asc" } }],
        track_total_hits: true,
        _source: false,
        ...(searchAfter ? { search_after: searchAfter } : {}),
      });
      const hits = result.hits.hits;
      for (const hit of hits) {
        if (typeof hit._score === "number") scores.set(hit._id, hit._score);
      }
      if (hits.length < pageSize) break;
      const next = hits.at(-1)?.sort;
      if (!next || JSON.stringify(next) === JSON.stringify(searchAfter)) break;
      searchAfter = next;
    }
    scoresByQuery.set(cacheKey, scores);
    return scores;
  };
  const rowScore = (indexName: string, query: unknown, row: Record<string, unknown>): number => {
    const id = sourceIdForEsqlRow(row) ?? (typeof row._id === "string" ? row._id : undefined);
    if (!id) return 0;
    return searchScores(indexName, query).get(id) ?? 0;
  };
  const runtimeMatchScore = (
    target: unknown,
    queryValue: unknown,
    options: Record<string, unknown>,
    expression: Expr,
    metadata: { mappings: Record<string, unknown>; settings: Record<string, unknown> } | undefined,
  ): number => {
    const fieldExpression = expression.kind === "call" ? expression.args[0] : undefined;
    const analyzer = typeof options.analyzer === "string"
      ? options.analyzer
      : matchExpressionAnalyzer(fieldExpression, state) ?? "standard";
    const tokensFor = (value: unknown): string[] => {
      const values = Array.isArray(value) ? value.flat(Infinity) : [value];
      return values.flatMap((entry) => {
        if (entry === null || entry === undefined) return [];
        try {
          return analyzedTokens(String(entry), analyzer, [], metadata?.settings ?? {}).map(({ token }) => token);
        } catch {
          return standardTextTokens(String(entry));
        }
      });
    };
    const queryTokens = tokensFor(queryValue);
    if (queryTokens.length === 0) return 0;
    const actualTokens = new Set(tokensFor(target));
    const queryWeights = new Map<string, number>();
    for (const token of queryTokens) queryWeights.set(token, (queryWeights.get(token) ?? 0) + 1);
    const score = [...queryWeights].reduce((total, [token, weight]) => total + (actualTokens.has(token) ? weight : 0), 0);
    const boost = typeof options.boost === "number" ? options.boost : 1;
    return (score || 1) * boost;
  };
  const fullTextCallScore = (expression: Extract<Expr, { kind: "call" }>, row: Record<string, unknown>): number => {
    const name = expression.name.toUpperCase();
    const matcher = state.fullTextMatcher;
    const values = expression.args.map((argument) => evaluate(argument, row, evaluation));
    const indexName = sourceIndexForEsqlRow(row) ?? (typeof row._index === "string" ? row._index : undefined);
    const metadata = metadataForRow(row);
    const id = sourceIdForEsqlRow(row) ?? (typeof row._id === "string" ? row._id : undefined);

    if (name === "MATCH") {
      if (!matcher || !matcher("MATCH", values, row, expression)) return 0;
      const target = values[0];
      const queryValue = values[1];
      if (target === null || target === undefined || queryValue === null || queryValue === undefined) return 0;
      const options = values[2] === undefined ? {} : esqlRecord(values[2]);
      if (!options) throw badRequest("ES|QL MATCH options must be an object");
      const fieldExpression = expression.args[0];
      const requestedFieldName = fieldExpression?.kind === "field" ? fieldExpression.name : undefined;
      const mappedFieldTypes = metadata && indexName
        ? (fieldTypesByIndex.get(indexName) ?? (() => {
          const types = mappingFieldTypes(metadata.mappings);
          fieldTypesByIndex.set(indexName, types);
          return types;
        })())
        : undefined;
      const mappedType = requestedFieldName ? mappedFieldTypes?.get(requestedFieldName) : undefined;
      const sourceDocument = sourceDocumentForEsqlRow(row) ?? row;
      const useMappedField = requestedFieldName !== undefined
        && state.computedFields?.has(requestedFieldName) !== true
        && mappedType !== undefined
        && fieldValue(sourceDocument, requestedFieldName) !== undefined
        && matchExpressionAnalyzer(fieldExpression, state) === undefined;
      if (useMappedField && indexName && id) {
        const query = { match: { [requestedFieldName!]: { query: queryValue, lenient: true, ...options } } };
        return rowScore(indexName, query, row);
      }
      return runtimeMatchScore(target, queryValue, { lenient: true, ...options }, expression, metadata);
    }

    if (name === "MATCH_PHRASE") {
      if (!truth(evaluate(expression, row, evaluation))) return 0;
      const target = values[0];
      const queryValue = values[1];
      const fieldExpression = expression.args[0];
      const requestedFieldName = fieldExpression?.kind === "field" ? fieldExpression.name : undefined;
      const mappedFieldTypes = metadata && indexName
        ? (fieldTypesByIndex.get(indexName) ?? (() => {
          const types = mappingFieldTypes(metadata.mappings);
          fieldTypesByIndex.set(indexName, types);
          return types;
        })())
        : undefined;
      const sourceDocument = sourceDocumentForEsqlRow(row) ?? row;
      const useMappedField = requestedFieldName !== undefined
        && state.computedFields?.has(requestedFieldName) !== true
        && mappedFieldTypes?.has(requestedFieldName) === true
        && fieldValue(sourceDocument, requestedFieldName) !== undefined
        && matchExpressionAnalyzer(fieldExpression, state) === undefined;
      if (useMappedField && indexName && id) {
        return rowScore(indexName, { match_phrase: { [requestedFieldName!]: queryValue } }, row);
      }
      return runtimeMatchScore(target, queryValue, {}, expression, metadata);
    }

    if (name === "QSTR" || name === "KQL") {
      if (!matcher || !matcher(name, values, row)) return 0;
      const queryText = values[0];
      if (typeof queryText !== "string") return 0;
      const options = values[1] === undefined ? {} : esqlRecord(values[1]);
      if (!options) throw badRequest(`ES|QL ${name} options must be an object`);
      const query = name === "KQL"
        ? compileEsqlKqlQuery(queryText, options, metadata?.mappings, row, columns)
        : { query_string: { query: queryText, ...options } };
      if (indexName && id) return rowScore(indexName, query, row);
      return (typeof options.boost === "number" ? options.boost : 1);
    }
    return 0;
  };
  const scoreExpression = (expression: Expr, row: Record<string, unknown>): number => {
    if (expression.kind === "binary") return scoreExpression(expression.left, row) + scoreExpression(expression.right, row);
    if (expression.kind === "unary" || expression.kind === "cast") return scoreExpression(expression.value, row);
    if (expression.kind === "case") {
      for (const branch of expression.branches) {
        if (truth(evaluate(branch.when, row, evaluation))) return scoreExpression(branch.then, row);
      }
      return expression.otherwise ? scoreExpression(expression.otherwise, row) : 0;
    }
    if (expression.kind !== "call") return 0;
    const name = expression.name.toUpperCase();
    if (name === "SCORE") return expression.args.length === 1 ? scoreExpression(expression.args[0]!, row) : 0;
    if (name === "KNN") return state.knnScoresByCall?.get(expression)?.get(row) ?? 0;
    if (["MATCH", "MATCH_PHRASE", "QSTR", "KQL"].includes(name)) return fullTextCallScore(expression, row);
    return 0;
  };
  return scoreExpression;
}

function cloneEsqlRow(row: Record<string, unknown>): Record<string, unknown> {
  const cloned = structuredClone(row);
  const sourceIndex = sourceIndexForEsqlRow(row);
  const sourceId = sourceIdForEsqlRow(row);
  const sourceDocument = sourceDocumentForEsqlRow(row);
  const sourceMetadata = sourceMetadataForEsqlRow(row);
  const metadataFields = metadataFieldsForEsqlRow(row);
  if (sourceIndex !== undefined) Object.defineProperty(cloned, esqlSourceIndex, { value: sourceIndex, enumerable: true });
  if (sourceId !== undefined) Object.defineProperty(cloned, esqlSourceId, { value: sourceId, enumerable: true });
  if (sourceDocument !== undefined) Object.defineProperty(cloned, esqlSourceDocument, { value: structuredClone(sourceDocument), enumerable: true });
  if (sourceMetadata !== undefined) Object.defineProperty(cloned, esqlSourceMetadata, { value: sourceMetadata, enumerable: true });
  if (metadataFields !== undefined) Object.defineProperty(cloned, esqlMetadataFields, { value: metadataFields, enumerable: true });
  return cloned;
}

function executeTimeSeriesInfoStage(
  table: EsqlTable,
  command: "METRICS_INFO" | "TS_INFO",
  indices: Array<{ name: string; mappings: Record<string, unknown> }>,
  engine: ElasticsearchEngine,
  range: TimeRangeConstraint,
  queryNow: number,
  maximumRange: unknown,
): { table: EsqlTable; warnings: string[] } {
  const limitMs = timeSeriesInfoLimit(maximumRange);
  const end = Math.min(range.to, queryNow);
  const cutoff = Number.isFinite(limitMs) ? end - limitMs : Number.NEGATIVE_INFINITY;
  const requestedWidth = end - range.from;
  const narrowed = Number.isFinite(limitMs) && range.specified && requestedWidth > limitMs;
  const from = Math.max(range.from, cutoff);
  const indexMetadata = new Map(indices.map((index) => [index.name, { index, ...timeSeriesMetricMetadata(index) }]));
  const dataStreamsByIndex = new Map<string, string[]>();
  for (const stream of engine.getDataStreams(undefined, { allowNoMatch: true })) {
    for (const name of stream.indices) {
      const streams = dataStreamsByIndex.get(name) ?? [];
      streams.push(stream.name);
      dataStreamsByIndex.set(name, streams);
    }
  }
  interface Builder {
    signature: Omit<TimeSeriesInfoRow, "data_stream" | "dimension_fields" | "dimensions">;
    dataStreams: Set<string>;
    dimensionFields: Set<string>;
    series: Map<string, Record<string, unknown>>;
  }
  const builders = new Map<string, Builder>();
  for (const row of table.rows) {
    const sourceDocument = sourceDocumentForEsqlRow(row) ?? row;
    const timestamp = timeRangeBound(sourceField(sourceDocument, "@timestamp"), queryNow);
    if (timestamp === null || timestamp < from || timestamp > end) continue;
    const indexName = sourceIndexForEsqlRow(row);
    const metadata = indexName === undefined ? undefined : indexMetadata.get(indexName);
    if (!metadata || indexName === undefined) continue;
    const dataStreams = dataStreamsByIndex.get(indexName) ?? [];
    const dimensions = Object.fromEntries(metadata.dimensions.flatMap((field) => {
      const value = sourceField(sourceDocument, field);
      return value === undefined || value === null ? [] : [[field, value]];
    }));
    const dimensionFields = Object.keys(dimensions).sort();
    for (const metric of metadata.metrics) {
      const value = sourceField(sourceDocument, metric.field);
      if (value === undefined || value === null || Array.isArray(value) && value.length === 0) continue;
      const signature = {
        metric_name: metric.field,
        unit: metric.unit,
        metric_type: metric.metricType,
        field_type: metric.fieldType,
      };
      const signatureKey = JSON.stringify([signature.metric_name, signature.unit, signature.metric_type, signature.field_type]);
      const builder = builders.get(signatureKey) ?? {
        signature,
        dataStreams: new Set<string>(),
        dimensionFields: new Set<string>(),
        series: new Map<string, Record<string, unknown>>(),
      };
      for (const stream of dataStreams) builder.dataStreams.add(stream);
      for (const field of dimensionFields) builder.dimensionFields.add(field);
      const seriesKey = JSON.stringify(dimensionFields.map((field) => [field, dimensions[field]]));
      if (!builder.series.has(seriesKey)) builder.series.set(seriesKey, dimensions);
      builders.set(signatureKey, builder);
    }
  }

  const rows: TimeSeriesInfoRow[] = [];
  for (const builder of builders.values()) {
    const streamNames = [...builder.dataStreams].sort();
    const base: TimeSeriesInfoRow = {
      ...builder.signature,
      data_stream: streamNames.length === 0 ? null : streamNames.length === 1 ? streamNames[0]! : streamNames,
      dimension_fields: [...builder.dimensionFields].sort(),
    };
    if (command === "METRICS_INFO") rows.push(base);
    else {
      for (const dimensions of builder.series.values()) rows.push({ ...base, dimensions: JSON.stringify(dimensions) });
    }
  }
  rows.sort((left, right) => left.metric_name.localeCompare(right.metric_name)
    || String(left.unit ?? "").localeCompare(String(right.unit ?? ""))
    || left.metric_type.localeCompare(right.metric_type)
    || left.field_type.localeCompare(right.field_type)
    || String(left.dimensions ?? "").localeCompare(String(right.dimensions ?? "")));
  const columns = command === "TS_INFO"
    ? [...timeSeriesInfoColumns, { name: "dimensions", type: "keyword" }]
    : timeSeriesInfoColumns;
  const warning = narrowed
    ? "METRICS_INFO and TS_INFO are limited to the most recent [" + String(maximumRange ?? "1d") + "]"
    : undefined;
  return {
    table: {
      columns: columns.map((column) => ({ ...column })),
      rows: rows as unknown as Array<Record<string, unknown>>,
      totalRows: rows.length,
    },
    warnings: warning ? [warning] : [],
  };
}

function timeSeriesMappingInfo(indices: Array<{ mappings: Record<string, unknown> }>): TimeSeriesMappingInfo {
  const dimensions = new Set<string>();
  const metrics = new Map<string, TimeSeriesMetricMapping>();
  for (const index of indices) {
    const visit = (properties: Record<string, unknown>, prefix = ""): void => {
      for (const [name, raw] of Object.entries(properties)) {
        const definition = raw !== null && typeof raw === "object" && !Array.isArray(raw) ? raw as Record<string, unknown> : {};
        const field = prefix ? `${prefix}.${name}` : name;
        if (definition.time_series_dimension === true) dimensions.add(field);
        if (typeof definition.time_series_metric === "string") {
          metrics.set(field, {
            fieldType: String(definition.type ?? "object"),
            metricType: definition.time_series_metric,
          });
        }
        const nested = definition.properties;
        if (nested !== null && typeof nested === "object" && !Array.isArray(nested)) visit(nested as Record<string, unknown>, field);
      }
    };
    const properties = index.mappings.properties;
    if (properties !== null && typeof properties === "object" && !Array.isArray(properties)) visit(properties as Record<string, unknown>);
  }
  return { dimensions: [...dimensions].sort(), metrics };
}

function timeSeriesBucketStart(timestamp: number, intervalMs: number): number {
  const epoch = -62_135_596_800_000;
  return epoch + Math.floor((timestamp - epoch) / intervalMs) * intervalMs;
}

function timeSeriesFunctionWindow(expression: Extract<Expr, { kind: "call" }>, params: unknown, state: ExpressionParseState): number | undefined {
  if (["COUNT_DISTINCT_OVER_TIME", "PERCENTILE_OVER_TIME"].includes(expression.name.toUpperCase())) return undefined;
  if (!expression.args[1]) return undefined;
  const window = timeSeriesDurationMilliseconds(evaluate(expression.args[1], {}, evaluationOptions(state, [])));
  if (window === undefined) throw badRequest(`ES|QL TS ${expression.name.toUpperCase()} window must be a positive time duration`);
  return window;
}

function evaluateTimeSeriesFunction(
  name: string,
  points: PromQLPoint[],
  timestamp: number,
  windowMs: number,
  parameter?: number,
): number | null {
  const promqlName = timeSeriesPromQLFunctions.get(name);
  if (!promqlName) throw badRequest(`ES|QL TS time-series aggregation [${name}] is not supported`);
  if (name === "COUNT_DISTINCT_OVER_TIME") {
    const values = points.filter((point) => point.timestamp > timestamp - windowMs && point.timestamp <= timestamp).map(({ value }) => value);
    return new Set(values).size;
  }
  const seconds = Number((windowMs / 1_000).toFixed(6));
  const expressionText = name === "PERCENTILE_OVER_TIME"
    ? `${promqlName}(${Number((parameter ?? 50) / 100).toFixed(8)},__esql_ts_metric[${seconds}s])`
    : `${promqlName}(__esql_ts_metric[${seconds}s])`;
  try {
    const expression = parsePromQL(expressionText);
    const result = evaluatePromQL(expression, points, timestamp, windowMs);
    if (result.type !== "vector") throw badRequest(`ES|QL TS ${name} requires an instant-vector result`);
    const value = result.samples[0]?.value;
    return value === undefined || !Number.isFinite(value) ? null : value;
  } catch (error) {
    if (error instanceof PromQLSyntaxError || error instanceof PromQLExecutionError) throw badRequest(error.message);
    throw error;
  }
}

function aggregateTimeSeriesValues(operation: string, values: number[]): number | null {
  if (operation === "COUNT") return values.length;
  if (values.length === 0) return null;
  if (operation === "SUM") return values.reduce((sum, value) => sum + value, 0);
  if (operation === "AVG") return values.reduce((sum, value) => sum + value, 0) / values.length;
  if (operation === "MIN") return values.reduce((best, value) => Math.min(best, value));
  if (operation === "MAX") return values.reduce((best, value) => Math.max(best, value));
  const sorted = values.slice().sort((left, right) => left - right);
  const middle = Math.floor(sorted.length / 2);
  return sorted.length % 2 ? sorted[middle]! : (sorted[middle - 1]! + sorted[middle]!) / 2;
}

function applyTimeSeriesCollapse(table: EsqlTable): EsqlTable {
  const metricColumn = table.columns.find((column) => column.name !== "step" && column.type === "double");
  const stepColumn = table.columns.find((column) => column.name === "step");
  if (!metricColumn || !stepColumn) {
    throw badRequest("ES|QL TS_COLLAPSE requires a PROMQL result with a metric column and [step]");
  }
  const dimensionColumns = table.columns.filter((column) => column.name !== metricColumn.name && column.name !== stepColumn.name);
  const groups = new Map<string, {
    dimensions: Record<string, unknown>;
    samples: Array<{ timestamp: number; value: unknown; ordinal: number }>;
  }>();
  table.rows.forEach((row, ordinal) => {
    const value = sourceField(row, metricColumn.name);
    if (typeof value !== "number" || !Number.isFinite(value)) return;
    const step = sourceField(row, stepColumn.name);
    const timestamp = step instanceof Date ? step.getTime() : Date.parse(String(step ?? ""));
    if (!Number.isFinite(timestamp)) return;
    const dimensions = Object.fromEntries(dimensionColumns.map(({ name }) => [name, sourceField(row, name) ?? null]));
    const key = JSON.stringify(dimensionColumns.map(({ name }) => stableEsqlValue(dimensions[name])));
    const group = groups.get(key) ?? { dimensions, samples: [] };
    group.samples.push({ timestamp, value, ordinal });
    groups.set(key, group);
  });

  const rows = [...groups.values()].map(({ dimensions, samples }) => {
    samples.sort((left, right) => left.timestamp - right.timestamp || left.ordinal - right.ordinal);
    return {
      ...dimensions,
      [metricColumn.name]: samples.map(({ value }) => value),
      [stepColumn.name]: samples.map(({ timestamp }) => new Date(timestamp)),
    };
  });
  return { ...table, rows, totalRows: rows.length };
}

function executeTimeSeriesStatsStage(
  table: EsqlTable,
  argument: string,
  params: unknown,
  state: ExpressionParseState,
  indices: Array<{ mappings: Record<string, unknown> }>,
): EsqlTable {
  const parsed = parseTimeSeriesStats(argument, params, state, true);
  const mapping = timeSeriesMappingInfo(indices);
  const hasOuterAggregation = parsed.metrics.some((metric) => metric.outerAggregation !== undefined);
  if (parsed.metrics.some((metric) => (metric.outerAggregation !== undefined) !== hasOuterAggregation)) {
    throw badRequest("ES|QL TS STATS cannot mix bare and outer time-series aggregations");
  }
  const outputGroups = new Map<string, { keys: unknown[]; dimensions?: Record<string, unknown>; values: Map<string, number | null> }>();
  const evaluation = evaluationOptions(state, table.columns);
  const hasWithoutGrouping = parsed.groups.some((group) => group.without !== undefined);

  for (const metric of parsed.metrics) {
    assertColumnExists(table.columns, metric.field);
    const metricMapping = mapping.metrics.get(metric.field);
    if (!metricMapping) throw badRequest(`ES|QL TS field [${metric.field}] must be a mapped time-series metric`);
    const counterFunction = ["INCREASE", "IRATE", "RATE", "RESETS"].includes(metric.timeSeriesFunction);
    if (counterFunction && metricMapping.metricType !== "counter") {
      throw badRequest(`ES|QL TS ${metric.timeSeriesFunction} requires a counter metric, but [${metric.field}] is [${metricMapping.metricType}]`);
    }
    if (!counterFunction && !["COUNT_OVER_TIME", "PRESENT_OVER_TIME", "ABSENT_OVER_TIME", "CHANGES", "RESETS"].includes(metric.timeSeriesFunction)
      && !["byte", "short", "integer", "long", "unsigned_long", "half_float", "float", "double", "scaled_float"].includes(metricMapping.fieldType)) {
      throw badRequest(`ES|QL TS ${metric.timeSeriesFunction} requires a numeric metric field`);
    }
    const explicitWindow = timeSeriesFunctionWindow(metric.expression, params, state);
    const series = new Map<string, { dimensions: Record<string, unknown>; firstRow: Record<string, unknown>; points: PromQLPoint[] }>();
    for (const row of table.rows) {
      const rawValue = sourceField(row, metric.field);
      const timestampValue = sourceField(row, "@timestamp");
      const timestamp = timestampValue instanceof Date ? timestampValue.getTime() : Date.parse(String(timestampValue ?? ""));
      const value = Number(rawValue);
      if (!Number.isFinite(timestamp) || rawValue === null || rawValue === undefined || !Number.isFinite(value)) continue;
      const dimensions = Object.fromEntries(mapping.dimensions.flatMap((field) => {
        const dimension = sourceField(row, field);
        return dimension === undefined || dimension === null ? [] : [[field, dimension]];
      }));
      const seriesKey = JSON.stringify(Object.entries(dimensions).sort(([left], [right]) => left.localeCompare(right)));
      const selected = series.get(seriesKey) ?? { dimensions, firstRow: row, points: [] };
      selected.points.push({ timestamp, value, labels: { __name__: "__esql_ts_metric" } });
      series.set(seriesKey, selected);
    }

    const groupedValues = new Map<string, { keys: unknown[]; dimensions?: Record<string, unknown>; values: number[] }>();
    for (const selected of series.values()) {
      selected.points.sort((left, right) => left.timestamp - right.timestamp);
      const firstTimestamp = selected.points[0]!.timestamp;
      const lastTimestamp = selected.points.at(-1)!.timestamp;
      const buckets = parsed.bucketMs === undefined
        ? [undefined]
        : [...new Set(selected.points.map((point) => timeSeriesBucketStart(point.timestamp, parsed.bucketMs!)))].sort((left, right) => left - right);
      for (const bucketStart of buckets) {
        const timestamp = bucketStart === undefined ? lastTimestamp : bucketStart + parsed.bucketMs! - 1;
        const windowMs = explicitWindow ?? parsed.bucketMs ?? Math.max(1, lastTimestamp - firstTimestamp + 1);
        const value = evaluateTimeSeriesFunction(metric.timeSeriesFunction, selected.points, timestamp, windowMs, metric.parameter);
        if (value === null) continue;
        const keys = parsed.groups.map(({ expression, without }) => {
          if (without) {
            const excludedFields = new Set(without.excludedFields);
            return Object.fromEntries(Object.entries(selected.dimensions)
              .filter(([field]) => !excludedFields.has(field))
              .sort(([left], [right]) => left.localeCompare(right)));
          }
          return expression.kind === "call" && expression.name.toUpperCase() === "TBUCKET"
            ? bucketStart === undefined ? null : new Date(bucketStart)
            : evaluate(expression, selected.firstRow, evaluation);
        });
        const key = JSON.stringify(keys.map((entry) => entry === undefined ? { __undefined: true } : entry));
        const grouped = groupedValues.get(key) ?? {
          keys,
          ...(hasOuterAggregation || hasWithoutGrouping ? {} : { dimensions: selected.dimensions }),
          values: [],
        };
        grouped.values.push(value);
        groupedValues.set(key, grouped);
      }
    }
    if (hasOuterAggregation && parsed.groups.length === 0 && groupedValues.size === 0) {
      groupedValues.set("[]", { keys: [], values: [] });
    }
    for (const [key, grouped] of groupedValues) {
      const outputKey = hasOuterAggregation || hasWithoutGrouping
        ? key
        : JSON.stringify([Object.entries(grouped.dimensions ?? {}).sort(([left], [right]) => left.localeCompare(right)), grouped.keys]);
      const output = outputGroups.get(outputKey) ?? {
        keys: grouped.keys,
        ...(grouped.dimensions ? { dimensions: grouped.dimensions } : {}),
        values: new Map<string, number | null>(),
      };
      output.values.set(metric.name, hasOuterAggregation
        ? aggregateTimeSeriesValues(metric.outerAggregation!, grouped.values)
        : grouped.values[0] ?? null);
      outputGroups.set(outputKey, output);
    }
  }

  const bareAggregation = !hasOuterAggregation;
  const includeImplicitTimeSeries = bareAggregation && !hasWithoutGrouping;
  const columns: EsqlColumn[] = [
    ...parsed.metrics.map(({ name, timeSeriesFunction }) => ({
      name,
      type: ["COUNT_DISTINCT_OVER_TIME", "COUNT_OVER_TIME", "CHANGES", "RESETS"].includes(timeSeriesFunction) ? "long" : "double",
    })),
    ...parsed.groups.map((group) => ({
      name: group.name,
      type: group.without ? "keyword" : group.expression.kind === "call" ? "date" : group.type,
    })),
    ...(includeImplicitTimeSeries ? [{ name: "_timeseries", type: "keyword" }] : []),
  ];
  const rows = [...outputGroups.values()].map((output) => {
    const row: Record<string, unknown> = {};
    for (const metric of parsed.metrics) row[metric.name] = output.values.get(metric.name) ?? null;
    parsed.groups.forEach((group, position) => {
      const value = output.keys[position];
      row[group.name] = group.without ? JSON.stringify(value ?? {}) : value ?? null;
    });
    if (includeImplicitTimeSeries) row._timeseries = JSON.stringify(output.dimensions ?? {});
    return row;
  });
  return { columns, rows, ...(table.shards ? { shards: table.shards } : {}), totalRows: rows.length };
}

interface ParsedPromqlSource {
  indexSelector: string;
  resultName: string;
  expression: string;
  parsedExpression: unknown;
  mode: "instant" | "range";
  time?: number;
  start?: number;
  end?: number;
  stepMs?: number;
  buckets: number;
  scrapeIntervalMs: number;
}

function promqlEnvelope(argument: string): { header: string; expression: string } {
  let quote = "";
  let opening = -1;
  let depth = 0;
  let closing = -1;
  for (let position = 0; position < argument.length; position += 1) {
    const character = argument[position]!;
    if (quote) {
      if (character === "\\" && quote !== "`" && position + 1 < argument.length) position += 1;
      else if (character === quote) quote = "";
      continue;
    }
    if (character === "\"" || character === "'" || character === "`") {
      quote = character;
    } else if (character === "(") {
      if (opening < 0) opening = position;
      depth += 1;
    } else if (character === ")") {
      depth -= 1;
      if (depth < 0) throw badRequest("ES|QL PROMQL has unbalanced parentheses");
      if (opening >= 0 && depth === 0) {
        closing = position;
        break;
      }
    }
  }
  if (quote || opening < 0 || closing < 0) throw badRequest("ES|QL PROMQL requires a parenthesized PromQL expression");
  if (argument.slice(closing + 1).trim()) throw badRequest("ES|QL PROMQL contains unexpected text after its expression");
  const expression = argument.slice(opening + 1, closing).trim();
  if (!expression) throw badRequest("ES|QL PROMQL expression must not be empty");
  return { header: argument.slice(0, opening).trim(), expression };
}

function decodePromqlOptionValue(value: string): string {
  if (value.length < 2 || !["\"", "'", "`"].includes(value[0]!)) return value;
  const quote = value[0]!;
  if (value.at(-1) !== quote) throw badRequest("ES|QL PROMQL option contains an unterminated quoted value");
  const raw = value.slice(1, -1);
  if (quote === "`") return raw;
  try {
    return JSON.parse(quote === "\"" ? value : `"${raw.replace(/\\'/g, "'").replace(/"/g, "\\\"")}"`) as string;
  } catch {
    throw badRequest("ES|QL PROMQL option contains an invalid quoted value");
  }
}

function parsePromqlHeader(header: string): { options: Map<string, string>; resultName?: string } {
  const options = new Map<string, string>();
  let resultName: string | undefined;
  for (let position = 0; position < header.length;) {
    while (/\s/.test(header[position] ?? "")) position += 1;
    if (position >= header.length) break;
    const keyMatch = /^[A-Za-z_][A-Za-z0-9_]*/.exec(header.slice(position));
    if (!keyMatch) throw badRequest("ES|QL PROMQL options must use [name=value] syntax");
    const key = keyMatch[0]!;
    position += key.length;
    if (header[position] !== "=") throw badRequest(`ES|QL PROMQL option [${key}] requires [=]`);
    position += 1;
    const valueStart = position;
    const quote = ["\"", "'", "`"].includes(header[position] ?? "") ? header[position]! : "";
    if (quote) {
      position += 1;
      while (position < header.length) {
        const character = header[position]!;
        if (character === "\\" && quote !== "`" && position + 1 < header.length) position += 2;
        else if (character === quote) {
          position += 1;
          break;
        } else position += 1;
      }
      if (header[position - 1] !== quote) throw badRequest("ES|QL PROMQL option contains an unterminated quoted value");
      if (position < header.length && !/\s/.test(header[position]!)) {
        throw badRequest("ES|QL PROMQL option values must be separated by whitespace");
      }
    } else {
      while (position < header.length && !/\s/.test(header[position]!)) position += 1;
    }
    const rawValue = header.slice(valueStart, position);
    if (!rawValue) {
      if (position !== header.length || resultName !== undefined || !/^[A-Za-z_][A-Za-z0-9_]*$/.test(key)) {
        throw badRequest("ES|QL PROMQL result names must precede the parenthesized expression");
      }
      resultName = key;
      break;
    }
    const option = key.toLowerCase();
    if (options.has(option)) throw badRequest(`ES|QL PROMQL option [${option}] can only be specified once`);
    options.set(option, decodePromqlOptionValue(rawValue));
  }
  return { options, ...(resultName === undefined ? {} : { resultName }) };
}

function resolvePromqlOptionValue(value: string, params: unknown, state: ExpressionParseState, resolveParameters: boolean): string {
  if (!/^\?[A-Za-z0-9_]*$/.test(value)) return value;
  if (!resolveParameters) return value;
  const expression = parseExpression(value, params, state);
  const resolved = evaluate(expression, {}, evaluationOptions(state, []));
  if (typeof resolved !== "string" && typeof resolved !== "number") {
    throw badRequest("ES|QL PROMQL option parameters must resolve to strings or numbers");
  }
  return String(resolved);
}

function promqlDurationMilliseconds(value: string, name: string, resolveParameters: boolean): number | undefined {
  if (!resolveParameters && /^\?[A-Za-z0-9_]*$/.test(value)) return undefined;
  let milliseconds: number;
  if (/^[+]?(?:\d+(?:\.\d*)?|\.\d+)$/.test(value)) milliseconds = Number(value) * 1_000;
  else {
    try {
      milliseconds = parsePromQLDuration(value);
    } catch {
      throw badRequest(`ES|QL PROMQL option [${name}] has an invalid duration [${value}]`);
    }
  }
  if (!Number.isFinite(milliseconds) || milliseconds <= 0) {
    throw badRequest(`ES|QL PROMQL option [${name}] must be a positive duration`);
  }
  return milliseconds;
}

function parsePromqlSource(
  argument: string,
  params: unknown,
  state: ExpressionParseState,
  resolveParameters: boolean,
  maxOrOperands = 8,
): ParsedPromqlSource {
  const envelope = promqlEnvelope(argument.trim());
  const parsedHeader = parsePromqlHeader(envelope.header);
  const allowedOptions = new Set(["index", "step", "buckets", "start", "end", "time", "scrape_interval"]);
  const unknownOption = [...parsedHeader.options.keys()].find((name) => !allowedOptions.has(name));
  if (unknownOption) throw badRequest(`ES|QL PROMQL does not support option [${unknownOption}]`);
  const values = new Map([...parsedHeader.options].map(([name, value]) => [
    name,
    resolvePromqlOptionValue(value, params, state, resolveParameters),
  ]));
  const indexSelector = values.get("index") ?? "metrics-*";
  if (!indexSelector) throw badRequest("ES|QL PROMQL option [index] must not be empty");
  const expression = envelope.expression;
  const resolveTime = (name: string): number | undefined => {
    const value = values.get(name);
    return value === undefined || !resolveParameters && /^\?[A-Za-z0-9_]*$/.test(value)
      ? undefined : parsePrometheusTime(value, Date.now());
  };
  const timeSpecified = values.has("time");
  const startSpecified = values.has("start");
  const endSpecified = values.has("end");
  const stepSpecified = values.has("step");
  const time = resolveTime("time");
  const start = resolveTime("start");
  const end = resolveTime("end");
  const stepValue = values.get("step");
  const stepMs = stepValue === undefined ? undefined : promqlDurationMilliseconds(stepValue, "step", resolveParameters);
  const scrapeValue = values.get("scrape_interval") ?? "1m";
  const scrapeIntervalMs = promqlDurationMilliseconds(scrapeValue, "scrape_interval", resolveParameters) ?? 60_000;
  const bucketsValue = values.get("buckets");
  const buckets = bucketsValue === undefined ? 100 : Number(bucketsValue);
  if (bucketsValue !== undefined && (!Number.isSafeInteger(buckets) || buckets < 1 || buckets > 11_000)) {
    if (resolveParameters || !/^\?[A-Za-z0-9_]*$/.test(bucketsValue)) {
      throw badRequest("ES|QL PROMQL option [buckets] must be an integer between 1 and 11000");
    }
  }
  if (timeSpecified) {
    if (startSpecified || endSpecified || stepSpecified || bucketsValue !== undefined) {
      throw badRequest("ES|QL PROMQL option [time] cannot be combined with [start], [end], [step], or [buckets]");
    }
  } else if (startSpecified !== endSpecified) {
    throw badRequest("ES|QL PROMQL options [start] and [end] must be specified together");
  } else if (startSpecified && endSpecified) {
    if (stepSpecified && bucketsValue !== undefined) throw badRequest("ES|QL PROMQL options [step] and [buckets] are mutually exclusive");
    if (start !== undefined && end !== undefined && start > end) throw badRequest("ES|QL PROMQL option [start] must not be after [end]");
    if (!stepSpecified && start !== undefined && end !== undefined && end === start && resolveParameters) {
      throw badRequest("ES|QL PROMQL requires a positive range when [step] is omitted");
    }
  } else if (!stepSpecified || bucketsValue !== undefined) {
    throw badRequest("ES|QL PROMQL requires [time], [step], or both [start] and [end]");
  }
  const bucketStepMs = start !== undefined && end !== undefined && end > start
    ? Math.max(1, Math.ceil((end - start) / buckets))
    : undefined;
  const implicitRangeMs = Math.max(scrapeIntervalMs, stepMs ?? bucketStepMs ?? 0);
  let parsedExpression: unknown;
  try {
    parsedExpression = parsePromQL(expression, implicitRangeMs, maxOrOperands);
  } catch (error) {
    if (error instanceof PromQLSyntaxError) throw badRequest(error.message);
    throw error;
  }
  return {
    indexSelector,
    resultName: parsedHeader.resultName ?? expression,
    expression,
    parsedExpression,
    mode: timeSpecified ? "instant" : "range",
    ...(time === undefined ? {} : { time }),
    ...(start === undefined ? {} : { start }),
    ...(end === undefined ? {} : { end }),
    ...(stepMs === undefined ? {} : { stepMs }),
    buckets: Number.isFinite(buckets) && buckets > 0 ? buckets : 100,
    scrapeIntervalMs,
  };
}

function executePromqlSource(
  source: ParsedPromqlSource,
  options: EsqlExecutionOptions,
  maxRows: number,
): EsqlTable {
  if (!options.loadPrometheusPoints) throw badRequest("ES|QL PROMQL source is not configured");
  const points = options.loadPrometheusPoints(source.indexSelector, options.filter);
  const outputRows: Array<{ timestamp: number; value: number; labels: Record<string, string> }> = [];
  const collect = (timestamp: number, result: PromQLValue): void => {
    if (result.type === "scalar") outputRows.push({ timestamp, value: result.value, labels: {} });
    else if (result.type === "vector") {
      for (const sample of result.samples) outputRows.push({ timestamp, value: sample.value, labels: sample.labels });
    } else {
      throw badRequest("ES|QL PROMQL source requires an instant-vector or scalar result");
    }
    if (outputRows.length > maxRows) throw badRequest(`ES|QL PROMQL result exceeds the maximum row count [${maxRows}]`);
  };
  const lookback = 5 * 60_000;
  const evaluateAt = (timestamp: number, queryRange?: PromQLQueryRange): PromQLValue => {
    try {
      return evaluatePromQL(source.parsedExpression, points, timestamp, lookback, queryRange);
    } catch (error) {
      if (error instanceof PromQLExecutionError) throw badRequest(error.message);
      throw error;
    }
  };
  if (source.mode === "instant") {
    collect(source.time!, evaluateAt(source.time!));
  } else {
    let start = source.start;
    let end = source.end;
    if (start === undefined || end === undefined) {
      if (points.length === 0) {
        return {
          columns: [
            { name: source.resultName, type: "double" },
            { name: "step", type: "date" },
          ],
          rows: [],
          totalRows: 0,
        };
      }
      start = Infinity;
      end = -Infinity;
      for (const point of points) {
        start = Math.min(start, point.timestamp);
        end = Math.max(end, point.timestamp);
      }
    }
    const step = source.stepMs ?? Math.max(1, Math.ceil((end - start) / source.buckets));
    const stepCount = Math.floor((end - start) / step) + 1;
    if (!Number.isSafeInteger(stepCount) || stepCount > 11_000) {
      throw badRequest("ES|QL PROMQL range query exceeds the maximum of 11000 steps");
    }
    for (let position = 0; position < stepCount; position += 1) {
      const timestamp = start + position * step;
      collect(timestamp, evaluateAt(timestamp, { start, end, stepMs: step }));
    }
  }

  const labelNames = [...new Set(outputRows.flatMap((row) => Object.keys(row.labels).filter((name) => name !== "__name__")))].sort();
  if (labelNames.some((name) => name === source.resultName || name === "step") || source.resultName === "step") {
    throw badRequest("ES|QL PROMQL result name conflicts with an output label or [step]");
  }
  const columns = [
    { name: source.resultName, type: "double" },
    { name: "step", type: "date" },
    ...labelNames.map((name) => ({ name, type: "keyword" })),
  ];
  const rows = outputRows.map(({ timestamp, value, labels }) => {
    const row: Record<string, unknown> = {};
    setOwnValue(row, source.resultName, value);
    setOwnValue(row, "step", new Date(timestamp));
    for (const name of labelNames) setOwnValue(row, name, labels[name] ?? null);
    return row;
  });
  return { columns, rows, totalRows: rows.length };
}

function fetchFromTable(
  engine: ElasticsearchEngine,
  indices: string[],
  metadataFields: string[],
  filter: unknown,
  maxRows: number,
  includeSourceIndex = false,
  includeTimeSeriesInfoSource = false,
  includeVectors = false,
): EsqlTable {
  const pattern = indices.join(",");
  const indexMetadata = engine.listReadableIndices(pattern);
  const indexMetadataByName = new Map(indexMetadata.map((metadata) => [metadata.name, metadata]));
  const denseVectorFieldsByIndex = new Map(indexMetadata.map((metadata) => [metadata.name, mappingDenseVectorFields(metadata.mappings)]));
  const loadDenseVectorFields = includeVectors || [...denseVectorFieldsByIndex.values()].some((fields) => fields.size > 0);
  const indexModes = new Map(indexMetadata.map(({ name, settings }) => {
    const flatMode = settings["index.mode"];
    const nestedSettings = settings.index;
    const nestedMode = nestedSettings !== null && typeof nestedSettings === "object" && Object.hasOwn(nestedSettings, "mode")
      ? (nestedSettings as Record<string, unknown>).mode
      : undefined;
    const mode = typeof flatMode === "string" ? flatMode : typeof nestedMode === "string" ? nestedMode : "standard";
    return [name, mode] as const;
  }));
  const infoSourceFieldsByIndex = includeTimeSeriesInfoSource
    ? new Map(indexMetadata.map((metadata) => {
      const timeSeriesMetadata = timeSeriesMetricMetadata(metadata);
      return [metadata.name, [...new Set(["@timestamp", ...timeSeriesMetadata.dimensions, ...timeSeriesMetadata.metrics.map(({ field }) => field)])]];
    }))
    : undefined;
  if (indexMetadata.length === 0) throw notFound("index_not_found_exception", `no such index [${pattern}]`);
  const fieldTypes = new Map<string, string>();
  for (const metadata of indexMetadata) {
    for (const [field, type] of mappingFieldTypes(metadata.mappings)) {
      if (!fieldTypes.has(field)) fieldTypes.set(field, normalizedFieldType(type));
    }
  }
  const integerFieldsByIndex = new Map(indexMetadata.map((metadata) => [metadata.name, [...mappingFieldTypes(metadata.mappings)]
    .filter(([, type]) => type === "long" || type === "unsigned_long")
    .map(([field]) => field)]));
  const dateFieldsByIndex = new Map(indexMetadata.map((metadata) => [metadata.name, [...mappingFieldTypes(metadata.mappings)]
    .filter(([, type]) => type === "date")
    .map(([field]) => [field, fieldMapping(metadata.mappings, field)?.format] as const)]));
  const columns: EsqlColumn[] = [...fieldTypes].map(([name, type]) => ({ name, type }));
  for (const field of metadataFields) {
    const type = esqlMetadataFieldType(field);
    if (!columns.some((column) => column.name === field)) columns.push({ name: field, type });
  }
  const rangeColumns = columns.flatMap(({ name, type }) => type === "date_range" || type === "double_range" ? [{ name, type } as const] : []);
  const rows: Array<Record<string, unknown>> = [];
  let searchAfter: unknown[] | undefined;
  let total = Number.POSITIVE_INFINITY;
  let shards: EsqlTable["shards"];
  while (rows.length < maxRows && rows.length < total) {
    // The first page shows whether the table fits. Each page searches all documents again, so the second reads the rest.
    const pageSize = Math.min(searchAfter ? total : 10_000, maxRows - rows.length);
    const storedHits = new WeakSet<SearchHit>();
    const request: WholeTableRequest = {
      [wholeTable]: storedHits,
      query: filter ?? { match_all: {} },
      size: pageSize,
      sort: [{ _shard_doc: { order: "asc" } }],
      track_total_hits: true,
      ...(metadataFields.includes("_tsid") ? { fields: ["_tsid"] } : {}),
      ...(loadDenseVectorFields ? { _source: { exclude_vectors: false } } : {}),
      ...(searchAfter ? { search_after: searchAfter } : {}),
    };
    const result = engine.search(pattern, request);
    shards ??= result._shards;
    total = result.hits.total.value;
    if (total > maxRows) throw badRequest(`ES|QL source [${pattern}] exceeds the maximum row count [${maxRows}]`);
    for (const hit of result.hits.hits) {
      const metadata = indexMetadataByName.get(hit._index);
      const { source: indexedValues, ignored } = indexedSource(hit._source ?? {}, metadata?.mappings, metadata?.settings);
      // Later stages may change the values of a row, but not those of a stored document.
      const row: Record<string, unknown> = storedHits.has(hit) ? cloneStoredJson(indexedValues) : { ...indexedValues };
      const denseVectorFields = denseVectorFieldsByIndex.get(hit._index);
      if (denseVectorFields) {
        Object.defineProperty(row, esqlDenseVectorMappingsKey, { value: denseVectorFields, enumerable: true });
      }
      for (const [field, mapping] of denseVectorFields ?? []) {
        const value = sourceField(row, field);
        if (value === null || value === undefined) continue;
        const vector = storedDenseVector(value, mapping.elementType, mapping.dimensions);
        if (vector) assignFieldValue(row, field, vector);
      }
      for (const field of integerFieldsByIndex.get(hit._index) ?? []) {
        const value = sourceField(row, field);
        if (value == null || Number.isSafeInteger(value)) continue;
        // Mapped longs can arrive as decimal strings or as exact JSON number tokens.
        const tokens = hit._source && fieldNumberTokens(hit._source, field);
        const restored = exactIntegerValues(Array.isArray(value) ? value : [value], tokens)
          .map((item) => typeof item === "string" && /^[+-]?\d+$/.test(item) ? BigInt(item) : item);
        setOwnValue(row, field, Array.isArray(value) ? restored : restored[0]);
      }
      for (const [field, format] of dateFieldsByIndex.get(hit._index) ?? []) {
        const value = sourceField(row, field);
        if (value === undefined || value === null) continue;
        const date = esqlDateFieldValue(value, format);
        // The row's own key hides the document's value without changing the document.
        if (date !== value || !Object.hasOwn(row, field)) setOwnValue(row, field, date);
      }
      for (const column of rangeColumns) {
        const value = sourceField(row, column.name);
        if (value !== undefined) assignFieldValue(row, column.name, rangeValue(value, column.type));
      }
      if (metadataFields.includes("_id")) row._id = hit._id;
      if (metadataFields.includes("_index")) row._index = hit._index;
      if (metadataFields.includes("_score")) row._score = hit._score;
      if (metadataFields.includes("_version")) row._version = hit._version;
      if (metadataFields.includes("_source")) {
        row._source = metadata
          ? sourceForHit(hit._source ?? {}, undefined, metadata.mappings, shouldExcludeVectorSource(metadata.settings)) ?? null
          : structuredClone(hit._source) ?? null;
      }
      if (metadataFields.includes("_ignored")) row._ignored = ignored.length > 0 ? ignored : null;
      if (metadataFields.includes("_index_mode")) row._index_mode = indexModes.get(hit._index) ?? "standard";
      if (metadataFields.includes("_tsid")) row._tsid = hit.fields?._tsid?.[0] ?? null;
      if (metadataFields.includes("_size")) row._size = hit.fields?._size?.[0] ?? null;
      if (metadataFields.includes("_class")) row._class = "index";
      if (metadataFields.includes("_name")) row._name = hit._index;
      for (const field of metadataFields) {
        if (ESQL_FILE_METADATA_COLUMN_SET.has(field)) row[field] = null;
      }
      if (includeSourceIndex) {
        Object.defineProperty(row, esqlSourceIndex, { value: hit._index, enumerable: true });
        Object.defineProperty(row, esqlSourceId, { value: hit._id, enumerable: true });
      }
      const infoSourceFields = infoSourceFieldsByIndex?.get(hit._index);
      if (infoSourceFields) {
        const sourceDocument: Record<string, unknown> = {};
        for (const field of infoSourceFields) {
          const value = sourceField(row, field);
          if (value !== undefined) setSafePathValue(sourceDocument, field, structuredClone(value));
        }
        Object.defineProperty(row, esqlSourceDocument, { value: sourceDocument, enumerable: true });
      }
      rows.push(row);
    }
    const lastHit = result.hits.hits.at(-1);
    if (!lastHit?.sort || result.hits.hits.length < pageSize) break;
    searchAfter = lastHit.sort;
  }
  if (total > maxRows) throw badRequest(`ES|QL source [${pattern}] exceeds the maximum row count [${maxRows}]`);
  return { columns, rows, ...(shards ? { shards } : {}), totalRows: Number.isFinite(total) ? total : rows.length };
}

const unknownPartitionPredicateValue = Symbol("unknown-partition-predicate-value");

interface EsqlPartitionDateRange {
  __esqlPartitionDateRange: true;
  from: number;
  to: number;
  unit: "epoch_second" | "epoch_millis";
  beforeMilliseconds: number;
  afterMilliseconds: number;
}

function partitionDateRangeForColumn(
  column: string,
  values: Record<string, unknown>,
  columns: ReadonlySet<string>,
  spec: EsqlFederationPartitionSpec | undefined,
): EsqlPartitionDateRange | undefined {
  if (!spec) return undefined;
  const bindings = spec.bindings.filter((binding) => binding.column === column && binding.transform !== "identity"
    && columns.has(binding.key) && Object.hasOwn(values, binding.key));
  const yearBinding = bindings.find((binding) => binding.transform === "year");
  if (!yearBinding) return undefined;
  const numericPart = (transform: "year" | "month" | "day" | "hour"): number | undefined => {
    const binding = bindings.find((candidate) => candidate.transform === transform);
    if (!binding) return undefined;
    const value = values[binding.key];
    if (typeof value === "number" && Number.isSafeInteger(value)) return value;
    if (typeof value === "string" && /^\d+$/.test(value)) {
      const parsed = Number(value);
      return Number.isSafeInteger(parsed) ? parsed : undefined;
    }
    return undefined;
  };
  const year = numericPart("year");
  if (year === undefined) return undefined;
  const monthValue = numericPart("month");
  const dayValue = monthValue === undefined ? undefined : numericPart("day");
  const hourValue = dayValue === undefined ? undefined : numericPart("hour");
  const month = monthValue === undefined ? 1 : monthValue;
  const day = dayValue === undefined ? 1 : dayValue;
  const hour = hourValue ?? 0;
  if (month < 1 || month > 12 || day < 1 || day > 31 || hour < 0 || hour > 23) return undefined;
  const fromDate = new Date(0);
  fromDate.setUTCFullYear(year, month - 1, day);
  fromDate.setUTCHours(hour, 0, 0, 0);
  if (fromDate.getUTCFullYear() !== year || fromDate.getUTCMonth() !== month - 1 || fromDate.getUTCDate() !== day) return undefined;
  const toDate = new Date(fromDate);
  if (hourValue !== undefined) toDate.setUTCHours(toDate.getUTCHours() + 1);
  else if (dayValue !== undefined) toDate.setUTCDate(toDate.getUTCDate() + 1);
  else if (monthValue !== undefined) toDate.setUTCMonth(toDate.getUTCMonth() + 1);
  else toDate.setUTCFullYear(toDate.getUTCFullYear() + 1);
  const unit = yearBinding.unit ?? "epoch_millis";
  const divisor = unit === "epoch_second" ? 1_000 : 1;
  const window = spec.windows.find((candidate) => candidate.column === column);
  return {
    __esqlPartitionDateRange: true,
    from: fromDate.getTime() / divisor,
    to: toDate.getTime() / divisor,
    unit,
    beforeMilliseconds: window?.beforeMilliseconds ?? 0,
    afterMilliseconds: window?.afterMilliseconds ?? 0,
  };
}

function isEsqlPartitionDateRange(value: unknown): value is EsqlPartitionDateRange {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    && (value as Partial<EsqlPartitionDateRange>).__esqlPartitionDateRange === true;
}

function partitionRangeLiteral(value: unknown, unit: EsqlPartitionDateRange["unit"]): number | undefined {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  const timestamp = value instanceof Date ? value.getTime()
    : typeof value === "string" ? parseRangeDate(value)
      : null;
  if (timestamp === null || timestamp === undefined) return undefined;
  return unit === "epoch_second" ? timestamp / 1_000 : timestamp;
}

function partitionRangeCanMatch(
  range: EsqlPartitionDateRange,
  operator: string,
  value: unknown,
): boolean | typeof unknownPartitionPredicateValue {
  if (operator.toUpperCase() === "IN") {
    if (!Array.isArray(value)) return unknownPartitionPredicateValue;
    const after = range.afterMilliseconds / (range.unit === "epoch_second" ? 1_000 : 1);
    const before = range.beforeMilliseconds / (range.unit === "epoch_second" ? 1_000 : 1);
    return value.some((candidate) => {
      const candidatePoint = partitionRangeLiteral(candidate, range.unit);
      return candidatePoint !== undefined && candidatePoint >= range.from - after && candidatePoint < range.to + before;
    });
  }
  if (operator.toUpperCase() === "NOT IN") return true;
  const point = partitionRangeLiteral(value, range.unit);
  if (point === undefined) return unknownPartitionPredicateValue;
  const before = range.beforeMilliseconds / (range.unit === "epoch_second" ? 1_000 : 1);
  const after = range.afterMilliseconds / (range.unit === "epoch_second" ? 1_000 : 1);
  switch (operator.toUpperCase()) {
    case "==":
    case "=": return point >= range.from - after && point < range.to + before;
    case "!=":
    case "<>": return point < range.from - after || point >= range.to + before || range.to - range.from > 1;
    case ">":
    case ">=": return range.to + before > point;
    case "<": return range.from - after < point;
    case "<=": return range.from - after <= point;
    default: return unknownPartitionPredicateValue;
  }
}

function partitionRangeBetween(
  range: EsqlPartitionDateRange,
  lower: unknown,
  upper: unknown,
  not: boolean,
): boolean | typeof unknownPartitionPredicateValue {
  if (not) return unknownPartitionPredicateValue;
  const lowerPoint = partitionRangeLiteral(lower, range.unit);
  const upperPoint = partitionRangeLiteral(upper, range.unit);
  if (lowerPoint === undefined || upperPoint === undefined || lowerPoint > upperPoint) return unknownPartitionPredicateValue;
  const before = range.beforeMilliseconds / (range.unit === "epoch_second" ? 1_000 : 1);
  const after = range.afterMilliseconds / (range.unit === "epoch_second" ? 1_000 : 1);
  return range.to + before > lowerPoint && range.from - after <= upperPoint;
}

function partitionTransformValue(
  expression: Extract<Expr, { kind: "call" }>,
  row: Record<string, unknown>,
  columns: ReadonlySet<string>,
  spec: EsqlFederationPartitionSpec | undefined,
): unknown | typeof unknownPartitionPredicateValue {
  if (!spec) return unknownPartitionPredicateValue;
  let transform: "year" | undefined;
  let column: string | undefined;
  const name = expression.name.toUpperCase();
  if (name === "YEAR" && expression.args[0]?.kind === "field") {
    transform = "year";
    column = expression.args[0].name;
  } else if (name === "DATE_EXTRACT" && expression.args.length === 2
    && expression.args[0]?.kind === "literal" && String(expression.args[0].value).toLowerCase() === "year"
    && expression.args[1]?.kind === "field") {
    transform = "year";
    column = expression.args[1].name;
  }
  if (!transform || !column) return unknownPartitionPredicateValue;
  const binding = spec.bindings.find((candidate) => candidate.column === column && candidate.transform === transform
    && columns.has(candidate.key) && Object.hasOwn(row, candidate.key));
  if (!binding || typeof row[binding.key] !== "number") return unknownPartitionPredicateValue;
  return row[binding.key];
}

function evaluatePartitionPredicateExpression(
  expression: Expr,
  row: Record<string, unknown>,
  partitionColumns: ReadonlySet<string>,
  options: ExpressionEvaluationOptions,
  partitionSpec?: EsqlFederationPartitionSpec,
): unknown | typeof unknownPartitionPredicateValue {
  switch (expression.kind) {
    case "literal": return expression.value;
    case "field": {
      if (partitionColumns.has(expression.name)) {
        return Object.hasOwn(row, expression.name) ? fieldValue(row, expression.name) ?? null : unknownPartitionPredicateValue;
      }
      const identityBinding = partitionSpec?.bindings.find((binding) => binding.column === expression.name
        && binding.transform === "identity" && partitionColumns.has(binding.key) && Object.hasOwn(row, binding.key));
      if (identityBinding) return row[identityBinding.key] ?? null;
      return partitionDateRangeForColumn(expression.name, row, partitionColumns, partitionSpec) ?? unknownPartitionPredicateValue;
    }
    case "unary": {
      const value = evaluatePartitionPredicateExpression(expression.value, row, partitionColumns, options, partitionSpec);
      if (value === unknownPartitionPredicateValue || isEsqlPartitionDateRange(value)) return unknownPartitionPredicateValue;
      if (expression.operator === "NOT") return value === null || value === undefined ? null : !truth(value);
      if (value === null || value === undefined) return null;
      if (typeof value === "bigint") return expression.operator === "-" ? -value : value;
      return expression.operator === "-" ? -Number(value) : Number(value);
    }
    case "binary": {
      const left = evaluatePartitionPredicateExpression(expression.left, row, partitionColumns, options, partitionSpec);
      const right = evaluatePartitionPredicateExpression(expression.right, row, partitionColumns, options, partitionSpec);
      const operator = expression.operator.toUpperCase();
      if (operator === "AND") {
        if (left === false || right === false) return false;
        if (left === unknownPartitionPredicateValue || right === unknownPartitionPredicateValue) {
          return left === null || right === null ? null : unknownPartitionPredicateValue;
        }
        if (left === null || right === null) return null;
        return truth(left) && truth(right);
      } else if (operator === "OR") {
        if (left === true || right === true) return true;
        if (left === unknownPartitionPredicateValue || right === unknownPartitionPredicateValue) return unknownPartitionPredicateValue;
        if (left === null || right === null) return null;
        return truth(left) || truth(right);
      } else {
        if (isEsqlPartitionDateRange(left)) return partitionRangeCanMatch(left, operator, right);
        if (isEsqlPartitionDateRange(right)) {
          const reversed = operator === ">" ? "<" : operator === ">=" ? "<=" : operator === "<" ? ">"
            : operator === "<=" ? ">=" : operator;
          return partitionRangeCanMatch(right, reversed, left);
        }
        if (left === unknownPartitionPredicateValue || right === unknownPartitionPredicateValue) return unknownPartitionPredicateValue;
      }
      if (["==", "=", "!=", "<>", "<", "<=", ">", ">="].includes(operator)) {
        if (left === null || left === undefined || right === null || right === undefined) return null;
        const comparison = compare(left, right);
        if (operator === "==" || operator === "=") return comparison === 0;
        if (operator === "!=" || operator === "<>") return comparison !== 0;
        if (operator === "<") return comparison < 0;
        if (operator === "<=") return comparison <= 0;
        if (operator === ">") return comparison > 0;
        return comparison >= 0;
      }
      if (operator === "IN" || operator === "NOT IN") {
        if (left === null || left === undefined) return null;
        const candidates = Array.isArray(right) ? right : [right];
        const found = candidates.some((candidate) => candidate !== null && candidate !== undefined && compare(left, candidate) === 0);
        return operator === "NOT IN" ? !found : found;
      }
      if (["+", "-", "*", "/", "%"].includes(operator)) {
        if (left === null || right === null || left === undefined || right === undefined) return null;
        if (operator === "+") return typeof left === "string" || typeof right === "string" ? String(left) + String(right) : Number(left) + Number(right);
        if (operator === "-") return Number(left) - Number(right);
        if (operator === "*") return Number(left) * Number(right);
        if (operator === "/") return Number(right) === 0 ? null : Number(left) / Number(right);
        return Number(right) === 0 ? null : Number(left) % Number(right);
      }
      return unknownPartitionPredicateValue;
    }
    case "between": {
      const value = evaluatePartitionPredicateExpression(expression.value, row, partitionColumns, options, partitionSpec);
      const lower = evaluatePartitionPredicateExpression(expression.lower, row, partitionColumns, options, partitionSpec);
      const upper = evaluatePartitionPredicateExpression(expression.upper, row, partitionColumns, options, partitionSpec);
      if (isEsqlPartitionDateRange(value) && lower !== unknownPartitionPredicateValue && upper !== unknownPartitionPredicateValue) {
        return partitionRangeBetween(value, lower, upper, expression.not);
      }
      if (value === unknownPartitionPredicateValue || lower === unknownPartitionPredicateValue || upper === unknownPartitionPredicateValue) {
        return unknownPartitionPredicateValue;
      }
      if ([value, lower, upper].some((entry) => entry === null || entry === undefined)) return null;
      const inside = compare(value, lower) >= 0 && compare(value, upper) <= 0;
      return expression.not ? !inside : inside;
    }
    case "is_null": {
      const value = evaluatePartitionPredicateExpression(expression.value, row, partitionColumns, options, partitionSpec);
      if (value === unknownPartitionPredicateValue) return value;
      if (isEsqlPartitionDateRange(value)) return unknownPartitionPredicateValue;
      return expression.not ? value !== null && value !== undefined : value === null || value === undefined;
    }
    case "cast": {
      const value = evaluatePartitionPredicateExpression(expression.value, row, partitionColumns, options, partitionSpec);
      if (value === unknownPartitionPredicateValue) return value;
      if (isEsqlPartitionDateRange(value)) return unknownPartitionPredicateValue;
      const target = expression.target.toLowerCase();
      if (target === "date" || target === "datetime") return toDateTimeValue(value, options.timeZone ?? "UTC");
      if (target === "date_nanos") return toDateNanosValue(value, options.timeZone ?? "UTC");
      return castValue(value, expression.target);
    }
    case "list":
    case "tuple": {
      const values: unknown[] = [];
      for (const value of expression.values) {
        const evaluated = evaluatePartitionPredicateExpression(value, row, partitionColumns, options, partitionSpec);
        if (evaluated === unknownPartitionPredicateValue || isEsqlPartitionDateRange(evaluated)) {
          return unknownPartitionPredicateValue;
        }
        values.push(evaluated);
      }
      return values;
    }
    case "call": {
      const transformed = partitionTransformValue(expression, row, partitionColumns, partitionSpec);
      if (transformed !== unknownPartitionPredicateValue) return transformed;
      for (const argument of expression.args) {
        const evaluated = evaluatePartitionPredicateExpression(argument, row, partitionColumns, options, partitionSpec);
        if (evaluated === unknownPartitionPredicateValue || isEsqlPartitionDateRange(evaluated)) return unknownPartitionPredicateValue;
      }
      return expression.args.every(isConstantExpression)
        || expression.args.every((argument) => argument.kind === "field" && partitionColumns.has(argument.name))
        ? evaluate(expression, row, options)
        : unknownPartitionPredicateValue;
    }
    case "star":
    case "subquery":
    case "map":
    case "case":
      return unknownPartitionPredicateValue;
  }
}

function initialPartitionPredicate(
  stages: EsqlPipelineStage[],
  params: unknown,
  state: ExpressionParseState,
): EsqlFederationPartitionPredicate | undefined {
  const expressions: Expr[] = [];
  for (const stage of stages) {
    if (stage.command !== "WHERE") break;
    expressions.push(parseExpression(stage.argument, params, { ...state }));
  }
  if (expressions.length === 0) return undefined;
  const options = evaluationOptions(state);
  return (values, columns, partitionSpec) => expressions.every((expression) => {
    try {
      const result = evaluatePartitionPredicateExpression(expression, values, columns, options, partitionSpec);
      return result === unknownPartitionPredicateValue || truth(result);
    } catch {
      return true;
    }
  });
}

async function fetchFromSources(
  engine: ElasticsearchEngine,
  indices: string[],
  metadataFields: string[],
  filter: unknown,
  maxRows: number,
  loadDataset?: EsqlExecutionOptions["loadDataset"],
  includeVectors = false,
  partitionPredicate?: EsqlFederationPartitionPredicate,
  sourceWarnings: string[] = [],
): Promise<EsqlTable> {
  const sources: EsqlTable[] = [];
  const requestedMetadataFields = new Set(metadataFields);
  for (const index of indices) {
    const dataset = await loadDataset?.(index, maxRows, partitionPredicate, metadataFields);
    if (!dataset) {
      sources.push(fetchFromTable(engine, [index], metadataFields, filter, maxRows, true, false, includeVectors));
      continue;
    }
    sourceWarnings.push(...(dataset.warnings ?? []));
    if (dataset.rows.length > maxRows) throw badRequest(`ES|QL source [${index}] exceeds the maximum row count [${maxRows}]`);
    const columns = new Map(dataset.columns.map((column) => [column.name, column.type]));
    const datasetMetadataFields = new Set(dataset.metadataFields ?? []);
    const datasetFileMetadata = new Set(dataset.columns.map(({ name }) => name).filter((name) => ESQL_FILE_METADATA_COLUMN_SET.has(name)));
    for (const field of metadataFields) {
      columns.set(field, esqlMetadataFieldType(field));
    }
    const rows = dataset.rows.slice(0, maxRows).map((source) => {
      const row = { ...source };
      for (const field of metadataFields) {
        if (datasetMetadataFields.has(field)) row[field] = source[field] ?? null;
        else if (field === "_name") row[field] = index;
        else if (field === "_class") row[field] = "index";
        else if (field === "_score") row[field] = 0.0;
        else if (ESQL_FILE_METADATA_COLUMN_SET.has(field) && datasetFileMetadata.has(field)) row[field] = source[field] ?? null;
        else row[field] = null;
      }
      if (requestedMetadataFields.size > 0) {
        Object.defineProperty(row, esqlMetadataFields, { value: requestedMetadataFields, enumerable: true });
      }
      return row;
    });
    sources.push({
      columns: [...columns].map(([name, type]) => ({ name, type })),
      rows,
      totalRows: rows.length,
    });
  }
  const columnTypes = new Map<string, string>();
  const rows: Array<Record<string, unknown>> = [];
  let totalRows = 0;
  let shards: EsqlTable["shards"];
  for (const source of sources) {
    for (const column of source.columns) {
      if (!columnTypes.has(column.name)) columnTypes.set(column.name, column.type);
    }
    if (totalRows + (source.totalRows ?? source.rows.length) > maxRows) {
      throw badRequest(`ES|QL sources exceed the maximum row count [${maxRows}]`);
    }
    for (const row of source.rows) rows.push(row);
    totalRows += source.totalRows ?? source.rows.length;
    shards ??= source.shards;
  }
  return {
    columns: [...columnTypes].map(([name, type]) => ({ name, type })),
    rows,
    ...(shards ? { shards } : {}),
    totalRows: Math.min(totalRows, maxRows),
  };
}

function esqlResultTable(result: EsqlResult): EsqlTable {
  return {
    columns: result.columns.map((column) => ({ ...column })),
    rows: result.values.map((values) => Object.fromEntries(result.columns.map((column, index) => [column.name, values[index] ?? null]))),
    ...(result._shards ? { shards: { ...result._shards } } : {}),
    totalRows: result.values.length,
  };
}

function mergeEsqlSourceTables(tables: EsqlTable[], maxRows: number): EsqlTable {
  const columns = new Map<string, string>();
  const rows: Array<Record<string, unknown>> = [];
  let totalRows = 0;
  let shards: EsqlTable["shards"];
  for (const table of tables) {
    for (const column of table.columns) if (!columns.has(column.name)) columns.set(column.name, column.type);
    totalRows += table.totalRows ?? table.rows.length;
    if (totalRows > maxRows) throw badRequest(`ES|QL sources exceed the maximum row count [${maxRows}]`);
    for (const row of table.rows) rows.push(row);
    if (table.shards) {
      shards = shards
        ? {
          total: shards.total + table.shards.total,
          successful: shards.successful + table.shards.successful,
          skipped: shards.skipped + table.shards.skipped,
          failed: shards.failed + table.shards.failed,
        }
        : { ...table.shards };
    }
  }
  return {
    columns: [...columns].map(([name, type]) => ({ name, type })),
    rows,
    ...(shards ? { shards } : {}),
    totalRows,
  };
}

function setSubqueryMetadata(table: EsqlTable, metadata: string[]): void {
  for (const name of metadata) {
    if (!table.columns.some((column) => column.name === name)) table.columns.push({ name, type: "keyword" });
    for (const row of table.rows) {
      if (name === "_class") row[name] = "subquery";
      else if (name === "_name") row[name] = null;
      else if (!Object.hasOwn(row, name)) row[name] = null;
    }
  }
}

async function fetchFromQuerySources(
  engine: ElasticsearchEngine,
  sources: EsqlFromSource[],
  metadata: string[],
  filter: unknown,
  maxRows: number,
  options: EsqlExecutionOptions,
  depth: number,
  loadDataset?: EsqlExecutionOptions["loadDataset"],
  includeVectors = false,
  partitionPredicate?: EsqlFederationPartitionPredicate,
  sourceWarnings: string[] = [],
): Promise<EsqlTable> {
  const tables: EsqlTable[] = [];
  for (const source of sources) {
    if (source.kind === "index") {
      tables.push(await fetchFromSources(engine, [source.value], metadata, filter, maxRows, loadDataset, includeVectors, partitionPredicate, sourceWarnings));
      continue;
    }
    if (depth >= 16) throw badRequest("ES|QL subqueries exceed the maximum nesting depth [16]");
    const nestedOptions: InternalEsqlExecutionOptions = {
      ...options,
      profile: false,
      includeExecutionMetadata: false,
      [esqlSubqueryDepthKey]: depth + 1,
      [esqlIncludeVectorFieldsKey]: includeVectors || (options as InternalEsqlExecutionOptions)[esqlIncludeVectorFieldsKey] === true,
    };
    const nestedResult = await executeEsql(engine, source.value, nestedOptions);
    sourceWarnings.push(...(nestedResult.warnings ?? []));
    const table = esqlResultTable(nestedResult);
    setSubqueryMetadata(table, metadata);
    tables.push(table);
  }
  return mergeEsqlSourceTables(tables, maxRows);
}

interface ParsedLookupJoin {
  index: string;
  fields?: string[];
  condition?: Expr;
}

function parseLookupJoin(argument: string, params?: unknown, state: ExpressionParseState = { anonymousParameter: 0 }): ParsedLookupJoin {
  const onPosition = findTopLevelKeyword(argument, "ON");
  if (onPosition < 0) throw badRequest("ES|QL LOOKUP JOIN requires [ON] and one or more join fields");
  const index = unquoteIdentifier(argument.slice(0, onPosition).trim());
  if (!index || /[*?,:]/.test(index)) throw badRequest("ES|QL LOOKUP JOIN requires a specific local index or alias");
  const conditionText = argument.slice(onPosition + 2).trim();
  const parts = splitTopLevel(conditionText, ",");
  const parsedParts = parts.map((part) => parseExpression(part, params, state));
  if (parsedParts.length > 0 && parsedParts.every((expression): expression is Extract<Expr, { kind: "field" }> => expression.kind === "field")) {
    const fields = parsedParts.map((expression) => expression.name);
    if (new Set(fields).size !== fields.length) throw badRequest("ES|QL LOOKUP JOIN requires unique join fields");
    return { index, fields };
  }
  if (parts.length !== 1) throw badRequest("ES|QL LOOKUP JOIN predicate conditions cannot be comma-separated");
  return { index, condition: parsedParts[0]! };
}

function lookupIndexMode(settings: Record<string, unknown>): unknown {
  if (settings["index.mode"] !== undefined) return settings["index.mode"];
  const indexSettings = settings.index;
  if (indexSettings !== null && typeof indexSettings === "object" && !Array.isArray(indexSettings)) {
    return (indexSettings as Record<string, unknown>).mode;
  }
  return undefined;
}

function lookupTypesCompatible(left: string, right: string): boolean {
  const numeric = new Set(["byte", "short", "integer", "long", "unsigned_long", "half_float", "float", "double", "scaled_float"]);
  return left === right || numeric.has(left) && numeric.has(right);
}

function rowJoinKey(row: Record<string, unknown>, fields: string[]): string | undefined {
  const values = fields.map((field) => sourceField(row, field));
  if (values.some((value) => value === null || value === undefined || Array.isArray(value) || typeof value === "object")) return undefined;
  return JSON.stringify(values.map(stableEsqlValue));
}

function assignFieldValue(row: Record<string, unknown>, name: string, value: unknown): void {
  safePathSegments(name);
  if (Object.hasOwn(row, name)) {
    setOwnValue(row, name, value);
    return;
  }
  setSafePathValue(row, name, value);
}

function expressionFieldNames(expression: Expr): Set<string> {
  const fields = new Set<string>();
  const visit = (item: Expr): void => {
    switch (item.kind) {
      case "field": fields.add(item.name); break;
      case "list":
      case "tuple": item.values.forEach(visit); break;
      case "map": item.entries.forEach((entry) => visit(entry.value)); break;
      case "unary":
      case "cast":
      case "is_null": visit(item.value); break;
      case "binary": visit(item.left); visit(item.right); break;
      case "between": visit(item.value); visit(item.lower); visit(item.upper); break;
      case "call": item.args.forEach(visit); break;
      case "case":
        item.branches.forEach((branch) => { visit(branch.when); visit(branch.then); });
        if (item.otherwise) visit(item.otherwise);
        break;
      case "literal":
      case "star": break;
    }
  };
  visit(expression);
  return fields;
}

function mergedLookupRow(left: Record<string, unknown>, right: Record<string, unknown>, columns: EsqlColumn[]): Record<string, unknown> {
  const merged = cloneEsqlRow(left);
  for (const column of columns) assignFieldValue(merged, column.name, sourceField(right, column.name) ?? null);
  return merged;
}

function applyLookupJoin(
  engine: ElasticsearchEngine,
  table: EsqlTable,
  parsed: ParsedLookupJoin,
  maxRows: number,
  state: ExpressionParseState,
  options: ExpressionEvaluationOptions = {},
): EsqlTable {
  const { index, fields, condition } = parsed;
  const lookupIndices = engine.listIndices(index);
  if (lookupIndices.some((metadata) => lookupIndexMode(metadata.settings) !== "lookup")) {
    throw badRequest(`ES|QL LOOKUP JOIN index [${index}] must use [index.mode=lookup]`);
  }
  const lookup = fetchFromTable(engine, [index], [], undefined, maxRows, true);
  if ((lookup.totalRows ?? lookup.rows.length) > lookup.rows.length) {
    throw badRequest(`ES|QL LOOKUP JOIN index [${index}] exceeds the maximum row count [${maxRows}]`);
  }
  if (fields) {
    for (const field of fields) {
      assertColumnExists(table.columns, field);
      const left = table.columns.find((column) => column.name === field)!;
      const right = lookup.columns.find((column) => column.name === field);
      if (!right) throw badRequest(`ES|QL LOOKUP JOIN field [${field}] is not available in index [${index}]`);
      if (!lookupTypesCompatible(left.type, right.type)) {
        throw badRequest(`ES|QL LOOKUP JOIN field [${field}] has incompatible types [${left.type}] and [${right.type}]`);
      }
    }
  }
  const joinFields = new Set(fields ?? []);
  const additions = lookup.columns.filter((column) => !joinFields.has(column.name));
  for (const column of additions) {
    if (table.columns.some((existing) => existing.name === column.name)) {
      throw badRequest(`ES|QL LOOKUP JOIN field [${column.name}] already exists; rename it before joining`);
    }
  }
  const rows: Array<Record<string, unknown>> = [];
  if (fields) {
    const matches = new Map<string, Array<Record<string, unknown>>>();
    for (const row of lookup.rows) {
      const key = rowJoinKey(row, fields);
      if (key === undefined) continue;
      const entries = matches.get(key) ?? [];
      entries.push(row);
      matches.set(key, entries);
    }
    for (const row of table.rows) {
      const key = rowJoinKey(row, fields);
      const joinedRows = key === undefined ? undefined : matches.get(key);
      const joined = joinedRows?.length ? joinedRows : [undefined];
      for (const lookupRow of joined) {
        if (rows.length >= maxRows) throw badRequest(`ES|QL LOOKUP JOIN result exceeds the maximum row count [${maxRows}]`);
        const result = cloneEsqlRow(row);
        for (const column of additions) assignFieldValue(result, column.name, lookupRow ? sourceField(lookupRow, column.name) ?? null : null);
        rows.push(result);
      }
    }
  } else if (condition) {
    const leftFields = new Set(table.columns.map((column) => column.name));
    const rightFields = new Set(lookup.columns.map((column) => column.name));
    const conditionFields = expressionFieldNames(condition);
    assertExpressionFields(condition, [...table.columns, ...lookup.columns]);
    for (const field of conditionFields) {
      if (leftFields.has(field) && rightFields.has(field)) {
        throw badRequest(`ES|QL LOOKUP JOIN field [${field}] exists in both tables; rename it before joining`);
      }
    }
    if (![...conditionFields].some((field) => leftFields.has(field)) || ![...conditionFields].some((field) => rightFields.has(field))) {
      throw badRequest("ES|QL LOOKUP JOIN condition must relate fields from both tables");
    }
    const lookupMatcher = createEsqlFullTextMatcher(engine, state, lookup.columns);
    let activeLookupRow: Record<string, unknown> | undefined;
    const conditionOptions: ExpressionEvaluationOptions = {
      ...options,
      fullTextMatcher: (name, args, conditionRow, expression) => {
        if (name === "MATCH") {
          const fieldExpression = expression?.kind === "call" ? expression.args[0] : undefined;
          const matchFields = fieldExpression ? expressionFieldNames(fieldExpression) : new Set<string>();
          if (![...matchFields].some((field) => rightFields.has(field))) {
            if (options.fullTextMatcher) return options.fullTextMatcher(name, args, conditionRow, expression);
            throw badRequest("ES|QL MATCH requires a row-level full-text search context");
          }
        }
        if (!activeLookupRow) throw badRequest("ES|QL LOOKUP JOIN full-text condition requires a lookup row");
        return lookupMatcher(name, args, rowWithEsqlSourceContext(conditionRow, activeLookupRow), expression);
      },
    };
    let comparisons = 0;
    const maxComparisons = Math.max(maxRows, Math.min(10_000_000, maxRows * 100));
    for (const row of table.rows) {
      let matched = false;
      for (const lookupRow of lookup.rows) {
        activeLookupRow = lookupRow;
        comparisons += 1;
        if (comparisons > maxComparisons) throw badRequest(`ES|QL LOOKUP JOIN condition exceeds the comparison limit [${maxComparisons}]`);
        const combined = mergedLookupRow(row, lookupRow, lookup.columns);
        if (!truth(evaluate(condition, combined, conditionOptions))) continue;
        if (rows.length >= maxRows) throw badRequest(`ES|QL LOOKUP JOIN result exceeds the maximum row count [${maxRows}]`);
        rows.push(combined);
        matched = true;
      }
      if (!matched) {
        if (rows.length >= maxRows) throw badRequest(`ES|QL LOOKUP JOIN result exceeds the maximum row count [${maxRows}]`);
        const result = cloneEsqlRow(row);
        for (const column of additions) assignFieldValue(result, column.name, null);
        rows.push(result);
      }
    }
  } else throw badRequest("ES|QL LOOKUP JOIN requires a condition");
  if (rows.length > maxRows) {
    throw badRequest(`ES|QL LOOKUP JOIN result exceeds the maximum row count [${maxRows}]`);
  }
  const shardSources = [table.shards, lookup.shards].filter((shards): shards is NonNullable<EsqlTable["shards"]> => Boolean(shards));
  const shards = shardSources.length === 0 ? undefined : shardSources.reduce((total, current) => ({
    total: total.total + current.total,
    successful: total.successful + current.successful,
    skipped: total.skipped + current.skipped,
    failed: total.failed + current.failed,
  }));
  return {
    columns: [...table.columns, ...additions],
    rows,
    ...(shards ? { shards } : {}),
    totalRows: rows.length,
  };
}

function parseSortItem(value: string, params: unknown, state: ExpressionParseState): {
  expression: Expr;
  descending: boolean;
  nullsFirst?: boolean;
} {
  let source = value.trim();
  let nullsFirst: boolean | undefined;
  const nulls = source.match(/\s+NULLS\s+(FIRST|LAST)\s*$/i);
  if (nulls) {
    nullsFirst = nulls[1]!.toUpperCase() === "FIRST";
    source = source.slice(0, nulls.index).trim();
  }
  const direction = source.match(/\s+(ASC|DESC)\s*$/i);
  const descending = direction?.[1]?.toUpperCase() === "DESC";
  if (direction) source = source.slice(0, direction.index).trim();
  return { expression: parseExpression(source, params, state), descending, ...(nullsFirst === undefined ? {} : { nullsFirst }) };
}

interface TextPatternInput {
  field: string;
  pattern: string;
  appendSeparator: string;
}

interface TextPatternCapture {
  name: string;
  skip: boolean;
  append: boolean;
  group?: string;
}

function parseTextPatternInput(command: string, argument: string): TextPatternInput {
  const match = argument.match(/^(`(?:``|[^`])+`|[A-Za-z_$@][A-Za-z0-9_$.@]*)\s+([\s\S]+)$/);
  if (!match) throw badRequest(`ES|QL ${command} requires an input field and a string pattern`);
  const tokens = tokenizeExpression(match[2]!);
  if (tokens[0]?.kind !== "string") throw badRequest(`ES|QL ${command} pattern must be a string`);
  let appendSeparator = "";
  if (tokens.length > 1) {
    if (command !== "DISSECT" || tokens.length !== 4 || tokens[1]?.value.toUpperCase() !== "APPEND_SEPARATOR"
      || tokens[2]?.value !== "=" || tokens[3]?.kind !== "string") {
      throw badRequest(`ES|QL ${command} has invalid pattern options`);
    }
    appendSeparator = tokens[3]!.value;
  }
  return { field: unquoteIdentifier(match[1]!), pattern: tokens[0].value, appendSeparator };
}

function escapeRegex(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

function compileDissectPattern(pattern: string): { expression: RegExp; captures: TextPatternCapture[] } {
  const captures: TextPatternCapture[] = [];
  let source = "^";
  let position = 0;
  while (position < pattern.length) {
    const marker = pattern.indexOf("%{", position);
    if (marker < 0) {
      source += escapeRegex(pattern.slice(position));
      break;
    }
    source += escapeRegex(pattern.slice(position, marker));
    const end = pattern.indexOf("}", marker + 2);
    if (end < 0) throw badRequest("ES|QL DISSECT pattern contains an unterminated key");
    let rawName = pattern.slice(marker + 2, end);
    const prefix = rawName[0];
    const skip = rawName.length === 0 || prefix === "?";
    const append = prefix === "+";
    if (["?", "+", "&"].includes(prefix ?? "")) rawName = rawName.slice(1);
    const slash = rawName.indexOf("/");
    const name = (slash < 0 ? rawName : rawName.slice(0, slash)).trim();
    captures.push({ name, skip, append });
    source += "([\\s\\S]*?)";
    position = end + 1;
  }
  source += "$";
  return { expression: compileSafeRegex(source, "u", "DISSECT pattern"), captures };
}

function applyTextPattern(table: EsqlTable, command: string, argument: string): EsqlTable {
  const input = parseTextPatternInput(command, argument);
  assertColumnExists(table.columns, input.field);
  const compiled = command === "DISSECT" ? compileDissectPattern(input.pattern) : compileGrokPattern(input.pattern, { errorLabel: "ES|QL" });
  const outputNames = [...new Set(compiled.captures.filter((capture) => !capture.skip && capture.name).map((capture) => capture.name))];
  for (const name of outputNames) {
    if (!/^[A-Za-z_@$][A-Za-z0-9_$.@$]*$/.test(name)) throw badRequest(`ES|QL ${command} contains an invalid output field [${name}]`);
  }
  table.columns = table.columns.filter((column) => !outputNames.includes(column.name));
  table.columns.push(...outputNames.map((name) => ({ name, type: "keyword" })));
  const lastCapture = new Map<string, number>();
  compiled.captures.forEach((capture, position) => {
    if (!capture.skip && capture.name && !capture.append) lastCapture.set(capture.name, position);
  });
  for (const row of table.rows) {
    const original = sourceField(row, input.field);
    const sourceValues = Array.isArray(original) ? original : [original];
    const outputs = new Map(outputNames.map((name) => [name, [] as unknown[]]));
    for (const rawValue of sourceValues) {
      const match = rawValue === null || rawValue === undefined ? null : compiled.expression.exec(String(rawValue));
      const currentValues = new Map<string, unknown>();
      compiled.captures.forEach((capture, position) => {
        if (capture.skip || !capture.name || !outputs.has(capture.name)) return;
        if (!capture.append && lastCapture.get(capture.name) !== position) return;
        let value = (capture.group ? match?.groups?.[capture.group] : match?.[position + 1]) ?? null;
        if (capture.append && value !== null) {
          const previous = currentValues.get(capture.name) ?? row[capture.name];
          if (previous !== undefined && previous !== null) value = `${String(previous)}${input.appendSeparator}${String(value)}`;
        }
        currentValues.set(capture.name, value);
      });
      for (const name of outputNames) outputs.get(name)!.push(currentValues.get(name) ?? null);
    }
    for (const name of outputNames) {
      const values = outputs.get(name)!;
      row[name] = Array.isArray(original) ? values : values[0] ?? null;
    }
  }
  return table;
}

function commandParts(stage: string): { command: string; argument: string } {
  const inlineStats = stage.match(/^INLINE\s+STATS(?:\s+([\s\S]*))?$/i);
  if (inlineStats) return { command: "INLINE STATS", argument: inlineStats[1]?.trim() ?? "" };
  const lookupJoin = stage.match(/^LOOKUP\s+JOIN(?:\s+([\s\S]*))?$/i);
  if (lookupJoin) return { command: "LOOKUP JOIN", argument: lookupJoin[1]?.trim() ?? "" };
  const match = stage.match(/^([A-Za-z_]+)(?:\s+([\s\S]*))?$/);
  if (!match) throw badRequest(`ES|QL command [${stage}] is invalid`);
  return { command: match[1]!.toUpperCase(), argument: match[2]?.trim() ?? "" };
}

interface EsqlPipelineStage {
  command: string;
  argument: string;
  sourcePosition: number;
}

interface ParsedForkBranch {
  stages: EsqlPipelineStage[];
}

function parseForkBranches(argument: string): ParsedForkBranch[] {
  const branches: ParsedForkBranch[] = [];
  let position = 0;
  while (position < argument.length) {
    while (/\s/.test(argument[position] ?? "")) position += 1;
    if (position >= argument.length) break;
    if (argument[position] !== "(") throw badRequest("ES|QL FORK branches must be enclosed in parentheses");
    const contentStart = position + 1;
    let depth = 1;
    let quote = "";
    position = contentStart;
    for (; position < argument.length; position += 1) {
      const character = argument[position]!;
      if (quote) {
        if (quote === "\"\"\"") {
          if (argument.startsWith("\"\"\"", position)) {
            quote = "";
            position += 2;
          }
          continue;
        }
        if (character === quote) {
          if (argument[position + 1] === quote) position += 1;
          else quote = "";
        } else if (character === "\\") position += 1;
        continue;
      }
      if (character === "\"" && argument.startsWith("\"\"\"", position)) {
        quote = "\"\"\"";
        position += 2;
      } else if (character === "'" || character === "\"" || character === "`") quote = character;
      else if (character === "(") depth += 1;
      else if (character === ")") {
        depth -= 1;
        if (depth === 0) break;
      }
    }
    if (depth !== 0 || quote) throw badRequest("ES|QL FORK contains an unterminated branch");
    const branchText = argument.slice(contentStart, position);
    if (!branchText.trim()) throw badRequest("ES|QL FORK branches must contain at least one processing command");
    const stages = splitPipelineParts(branchText).map((part) => ({
      ...commandParts(part.text),
      sourcePosition: contentStart + part.position,
    }));
    branches.push({ stages });
    position += 1;
  }
  if (branches.length < 2) throw badRequest("ES|QL FORK requires at least two branches");
  return branches;
}

interface ParsedFuseStage {
  method: "RRF" | "LINEAR";
  scoreColumn: string;
  groupColumn: string;
  keyColumns: string[];
  rankConstant: number;
  normalizer: "none" | "minmax";
  weights: Record<string, number>;
}

interface ParsedRerankStage {
  outputColumn: string;
  query: string;
  fields: Expr[];
  inferenceId: string;
  timeoutMs: number;
}

interface ParsedCompletionStage {
  outputColumn: string;
  prompt: Expr;
  inferenceId: string;
  timeoutMs: number;
}

interface ParsedDenseVectorStage {
  fields: string[];
  outputColumns: string[];
  inferenceId?: string;
  inputType: "text" | "image";
  timeoutMs: number;
}

interface ParsedMmrStage {
  field: string;
  queryVector?: Expr;
  limit: number;
  lambda: number;
}

function parseRerankTimeout(value: unknown, command: "RERANK" | "COMPLETION" | "DENSE_VECTOR" = "RERANK"): number {
  if (typeof value !== "string") throw badRequest(`ES|QL ${command} [timeout] must be a duration string`);
  const match = /^(\d+(?:\.\d+)?)(ms|s|m|h|d)$/i.exec(value.trim());
  if (!match) throw badRequest(`ES|QL ${command} [timeout] must be a duration such as [30s] or [1m]`);
  const multiplier: Record<string, number> = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000 };
  const timeoutMs = Number(match[1]) * multiplier[match[2]!.toLowerCase()]!;
  if (!Number.isFinite(timeoutMs) || timeoutMs < 1 || timeoutMs > 2_147_483_647) {
    throw badRequest(`ES|QL ${command} [timeout] must be between [1ms] and [2147483647ms]`);
  }
  return Math.ceil(timeoutMs);
}

function parseDenseVectorStage(argument: string, params: unknown, state: ExpressionParseState): ParsedDenseVectorStage {
  let source = argument.trim();
  const withPosition = findTopLevelKeyword(source, "WITH");
  const withText = withPosition < 0 ? undefined : source.slice(withPosition + "WITH".length).trim();
  if (withPosition >= 0) source = source.slice(0, withPosition).trim();

  let outputName: string | undefined;
  let suffix: string | undefined;
  let fieldsText = source;
  const onPosition = findTopLevelKeyword(source, "ON");
  if (onPosition >= 0) {
    const namingClause = source.slice(0, onPosition).trim();
    const assignment = findTopLevelKeyword(namingClause, "=");
    if (assignment < 0) throw badRequest("ES|QL DENSE_VECTOR suffix naming requires [suffix = \"<suffix>\" ON fields]");
    const namingKeyword = unquoteIdentifier(namingClause.slice(0, assignment)).toLocaleLowerCase("en-US");
    if (namingKeyword !== "suffix") {
      throw badRequest(`ES|QL DENSE_VECTOR does not support naming modifier [${namingKeyword}], expected [suffix]`);
    }
    const suffixExpression = parseExpression(namingClause.slice(assignment + 1), params, state);
    const suffixValue = constantExpressionValue(suffixExpression);
    if (!suffixValue.constant || typeof suffixValue.value !== "string") {
      throw badRequest("ES|QL DENSE_VECTOR [suffix] must be a string literal");
    }
    if (suffixValue.value.trim().length === 0) throw badRequest("ES|QL DENSE_VECTOR [suffix] must not be blank");
    suffix = suffixValue.value;
    fieldsText = source.slice(onPosition + "ON".length).trim();
  } else {
    const assignment = findTopLevelKeyword(source, "=");
    if (assignment > 0) {
      const targetText = source.slice(0, assignment).trim();
      const targetExpression = parseExpression(targetText, params, state);
      if (targetExpression.kind !== "field") throw badRequest("ES|QL DENSE_VECTOR output name must be a field name");
      if (targetExpression.name.toLocaleLowerCase("en-US") === "suffix") {
        throw badRequest("ES|QL DENSE_VECTOR [suffix] naming requires [ON <field>, ...]");
      }
      outputName = targetExpression.name;
      fieldsText = source.slice(assignment + 1).trim();
    }
  }

  if (!fieldsText) throw badRequest("ES|QL DENSE_VECTOR requires at least one input field");
  const fields = splitTopLevel(fieldsText, ",").map((fieldText) => {
    const expression = parseExpression(fieldText, params, state);
    if (expression.kind !== "field") throw badRequest(`ES|QL DENSE_VECTOR input must be a field name, found [${fieldText.trim()}]`);
    return expression.name;
  });
  if (fields.length === 0 || fields.some((field) => !field)) throw badRequest("ES|QL DENSE_VECTOR requires at least one input field");
  const uniqueFields = [...new Set(fields)];
  if (outputName !== undefined && uniqueFields.length !== 1) {
    throw badRequest("ES|QL DENSE_VECTOR can name one output column only when embedding one input field; use [suffix = \"...\" ON ...] for multiple fields");
  }
  const outputColumns = outputName !== undefined ? [outputName]
    : uniqueFields.map((field) => `${field}${suffix ?? "_dense_vector"}`);

  let options: Record<string, unknown> = {};
  if (withText !== undefined) {
    if (!withText) throw badRequest("ES|QL DENSE_VECTOR [WITH] requires a constant options object");
    const expression = parseExpression(withText, params, state);
    if (expression.kind !== "map" || !isConstantExpression(expression)) {
      throw badRequest("ES|QL DENSE_VECTOR [WITH] requires a constant options object");
    }
    const value = evaluate(expression, {}, evaluationOptions(state, []));
    if (value === null || typeof value !== "object" || Array.isArray(value)) {
      throw badRequest("ES|QL DENSE_VECTOR [WITH] requires an object");
    }
    options = Object.fromEntries(Object.entries(value as Record<string, unknown>)
      .map(([name, optionValue]) => [name.toLocaleLowerCase("en-US"), optionValue]));
  }
  const unsupportedOption = Object.keys(options).find((name) => !["inference_id", "timeout", "type"].includes(name));
  if (unsupportedOption) throw badRequest(`ES|QL DENSE_VECTOR does not support option [${unsupportedOption}]`);
  const inferenceId = options.inference_id;
  if (inferenceId !== undefined && (typeof inferenceId !== "string" || inferenceId.trim().length === 0)) {
    throw badRequest("ES|QL DENSE_VECTOR [inference_id] must be a non-empty string");
  }
  const inputTypeValue = options.type === undefined ? "text" : options.type;
  if (typeof inputTypeValue !== "string" || !["text", "image"].includes(inputTypeValue.toLocaleLowerCase("en-US"))) {
    throw badRequest("ES|QL DENSE_VECTOR [type] must be [text] or [image]");
  }
  const inputType = inputTypeValue.toLocaleLowerCase("en-US") as "text" | "image";
  return {
    fields: uniqueFields,
    outputColumns,
    ...(typeof inferenceId === "string" ? { inferenceId } : {}),
    inputType,
    timeoutMs: options.timeout === undefined ? 30_000 : parseRerankTimeout(options.timeout, "DENSE_VECTOR"),
  };
}

function parseRerankStage(argument: string, params: unknown, state: ExpressionParseState): ParsedRerankStage {
  let source = argument.trim();
  const withPosition = findTopLevelKeyword(source, "WITH");
  const withText = withPosition < 0 ? undefined : source.slice(withPosition + "WITH".length).trim();
  if (withPosition >= 0) source = source.slice(0, withPosition).trim();
  const onPosition = findTopLevelKeyword(source, "ON");
  if (onPosition < 0) throw badRequest("ES|QL RERANK requires [query] ON [field]");
  const queryAndColumn = source.slice(0, onPosition).trim();
  const fieldsText = source.slice(onPosition + "ON".length).trim();
  let outputColumn = "_score";
  let queryText = queryAndColumn;
  const assignment = findTopLevelKeyword(queryAndColumn, "=");
  if (assignment > 0 && queryAndColumn[assignment - 1] !== "=" && queryAndColumn[assignment + 1] !== "=") {
    outputColumn = unquoteIdentifier(queryAndColumn.slice(0, assignment).trim());
    queryText = queryAndColumn.slice(assignment + 1).trim();
    if (!/^[A-Za-z_$][A-Za-z0-9_$.]*$/.test(outputColumn)) {
      throw badRequest(`ES|QL RERANK has an invalid output column [${outputColumn}]`);
    }
  }
  if (!queryText || !fieldsText) throw badRequest("ES|QL RERANK requires a query and at least one field");
  const queryExpression = parseExpression(queryText, params, state);
  const queryValue = constantExpressionValue(queryExpression);
  if (!queryValue.constant || typeof queryValue.value !== "string" || queryValue.value.length === 0) {
    throw badRequest("ES|QL RERANK query must be a non-empty constant string");
  }
  const fields = splitTopLevel(fieldsText, ",").map((field) => parseExpression(field, params, state));
  if (fields.length === 0) throw badRequest("ES|QL RERANK requires at least one field");

  let options: Record<string, unknown> = {};
  if (withText !== undefined) {
    if (!withText) throw badRequest("ES|QL RERANK [WITH] requires an options object");
    const expression = parseExpression(withText, params, state);
    if (expression.kind !== "map" || !isConstantExpression(expression)) {
      throw badRequest("ES|QL RERANK [WITH] requires a constant object");
    }
    const value = evaluate(expression, {}, evaluationOptions(state, []));
    if (value === null || typeof value !== "object" || Array.isArray(value)) {
      throw badRequest("ES|QL RERANK [WITH] requires an object");
    }
    options = value as Record<string, unknown>;
  }
  const unsupportedOption = Object.keys(options).find((name) => name !== "inference_id" && name !== "timeout");
  if (unsupportedOption) throw badRequest(`ES|QL RERANK does not support option [${unsupportedOption}]`);
  const inferenceId = options.inference_id ?? ".rerank-v1-elasticsearch";
  if (typeof inferenceId !== "string" || inferenceId.length === 0) {
    throw badRequest("ES|QL RERANK [inference_id] must be a non-empty string");
  }
  return {
    outputColumn,
    query: queryValue.value,
    fields,
    inferenceId,
    timeoutMs: options.timeout === undefined ? 30_000 : parseRerankTimeout(options.timeout),
  };
}

function parseCompletionStage(argument: string, params: unknown, state: ExpressionParseState): ParsedCompletionStage {
  let source = argument.trim();
  const withPosition = findTopLevelKeyword(source, "WITH");
  if (withPosition < 0) throw badRequest("ES|QL COMPLETION requires [WITH] and an inference endpoint");
  const withText = source.slice(withPosition + "WITH".length).trim();
  source = source.slice(0, withPosition).trim();
  if (!withText) throw badRequest("ES|QL COMPLETION [WITH] requires an inference endpoint");

  let outputColumn = "completion";
  let promptText = source;
  const assignment = findTopLevelKeyword(source, "=");
  if (assignment > 0 && source[assignment - 1] !== "=" && source[assignment + 1] !== "=") {
    outputColumn = unquoteIdentifier(source.slice(0, assignment).trim());
    promptText = source.slice(assignment + 1).trim();
    if (!/^[A-Za-z_$][A-Za-z0-9_$.]*$/.test(outputColumn)) {
      throw badRequest(`ES|QL COMPLETION has an invalid output column [${outputColumn}]`);
    }
  }
  if (!promptText) throw badRequest("ES|QL COMPLETION requires a prompt expression");
  const prompt = parseExpression(promptText, params, state);

  let options: Record<string, unknown>;
  if (withText.startsWith("{")) {
    const expression = parseExpression(withText, params, state);
    if (expression.kind !== "map" || !isConstantExpression(expression)) {
      throw badRequest("ES|QL COMPLETION [WITH] requires a constant object");
    }
    const value = evaluate(expression, {}, evaluationOptions(state, []));
    if (value === null || typeof value !== "object" || Array.isArray(value)) {
      throw badRequest("ES|QL COMPLETION [WITH] requires an object");
    }
    options = value as Record<string, unknown>;
  } else {
    const isValueExpression = withText.startsWith("\"") || withText.startsWith("'") || withText.startsWith("?");
    const value = isValueExpression
      ? constantExpressionValue(parseExpression(withText, params, state))
      : { constant: true, value: unquoteIdentifier(withText) };
    const inferenceId = value.constant && typeof value.value === "string" ? value.value : undefined;
    options = { inference_id: inferenceId };
  }
  const unsupportedOption = Object.keys(options).find((name) => name !== "inference_id" && name !== "timeout");
  if (unsupportedOption) throw badRequest(`ES|QL COMPLETION does not support option [${unsupportedOption}]`);
  const inferenceId = options.inference_id;
  if (typeof inferenceId !== "string" || inferenceId.length === 0) {
    throw badRequest("ES|QL COMPLETION requires a non-empty [inference_id]");
  }
  return {
    outputColumn,
    prompt,
    inferenceId,
    timeoutMs: options.timeout === undefined ? 120_000 : parseRerankTimeout(options.timeout, "COMPLETION"),
  };
}

function parseMmrStage(argument: string, params: unknown, state: ExpressionParseState): ParsedMmrStage {
  let source = argument.trim();
  const withPosition = findTopLevelKeyword(source, "WITH");
  const withText = withPosition < 0 ? undefined : source.slice(withPosition + "WITH".length).trim();
  if (withPosition >= 0) source = source.slice(0, withPosition).trim();

  const limitPosition = findTopLevelKeyword(source, "LIMIT");
  if (limitPosition < 0) throw badRequest("ES|QL MMR requires [LIMIT] and a positive output limit");
  const limitText = source.slice(limitPosition + "LIMIT".length).trim();
  source = source.slice(0, limitPosition).trim();
  if (!limitText) throw badRequest("ES|QL MMR requires [LIMIT] and a positive output limit");

  const onPosition = findTopLevelKeyword(source, "ON");
  if (onPosition < 0) throw badRequest("ES|QL MMR requires [ON] and a dense vector field");
  const queryVectorText = source.slice(0, onPosition).trim();
  const fieldText = source.slice(onPosition + "ON".length).trim();
  if (!fieldText) throw badRequest("ES|QL MMR requires [ON] and a dense vector field");
  const fieldExpression = parseExpression(fieldText, params, state);
  if (fieldExpression.kind !== "field") throw badRequest("ES|QL MMR [ON] requires a field name");
  const queryVector = queryVectorText ? parseExpression(queryVectorText, params, state) : undefined;

  const limitExpression = parseExpression(limitText, params, state);
  if (!isConstantExpression(limitExpression)) throw badRequest("ES|QL MMR limit must be a positive integer literal");
  const limit = evaluate(limitExpression, {}, evaluationOptions(state, []));
  if (typeof limit !== "number" || !Number.isSafeInteger(limit) || limit < 1 || limit > 2_147_483_647) {
    throw badRequest("ES|QL MMR limit must be a positive integer");
  }

  let lambda = 0.5;
  if (withText !== undefined) {
    if (!withText) throw badRequest("ES|QL MMR [WITH] requires an options object containing [lambda]");
    const expression = parseExpression(withText, params, state);
    if (expression.kind !== "map" || !isConstantExpression(expression)) {
      throw badRequest("ES|QL MMR [WITH] requires a constant options object");
    }
    const options = evaluate(expression, {}, evaluationOptions(state, [])) as Record<string, unknown>;
    const optionEntries = Object.entries(options).map(([name, value]) => [name.toLowerCase(), value] as const);
    const unsupportedOption = optionEntries.find(([name]) => name !== "lambda");
    if (unsupportedOption) throw badRequest(`ES|QL MMR does not support option [${unsupportedOption[0]}]`);
    const lambdaOption = optionEntries.find(([name]) => name === "lambda");
    if (!lambdaOption) throw badRequest("ES|QL MMR [WITH] requires [lambda]");
    if (typeof lambdaOption[1] !== "number" || !Number.isFinite(lambdaOption[1])
      || lambdaOption[1] < 0 || lambdaOption[1] > 1) {
      throw badRequest("ES|QL MMR lambda value must be a number between 0.0 and 1.0");
    }
    lambda = lambdaOption[1];
  }

  return { field: fieldExpression.name, ...(queryVector ? { queryVector } : {}), limit, lambda };
}

function parseFuseStage(argument: string, state: ExpressionParseState): ParsedFuseStage {
  let source = argument.trim();
  let method: ParsedFuseStage["method"] = "RRF";
  const methodMatch = /^(RRF|LINEAR)\b/i.exec(source);
  if (methodMatch) {
    method = methodMatch[1]!.toUpperCase() as ParsedFuseStage["method"];
    source = source.slice(methodMatch[0].length).trim();
  }
  const clauses = ["SCORE BY", "GROUP BY", "KEY BY", "WITH"]
    .flatMap((keyword, order) => {
      const position = findTopLevelKeyword(source, keyword);
      return position < 0 ? [] : [{ keyword, order, position }];
    })
    .sort((left, right) => left.position - right.position);
  if (clauses.length === 0 ? source.length > 0 : source.slice(0, clauses[0]!.position).trim().length > 0) {
    throw badRequest("ES|QL FUSE has invalid syntax");
  }
  if (clauses.some((clause, index) => index > 0 && clause.order <= clauses[index - 1]!.order)) {
    throw badRequest("ES|QL FUSE clauses must be ordered as [SCORE BY], [GROUP BY], [KEY BY], and [WITH]");
  }
  const values = new Map<string, string>();
  clauses.forEach((clause, index) => {
    const start = clause.position + clause.keyword.length;
    const end = clauses[index + 1]?.position ?? source.length;
    const value = source.slice(start, end).trim();
    if (!value) throw badRequest(`ES|QL FUSE [${clause.keyword}] requires a value`);
    values.set(clause.keyword, value);
  });
  const parseIdentifier = (value: string, clause: string): string => {
    const name = unquoteIdentifier(value);
    if (!name || (!value.startsWith("`") && /\s/.test(value))) {
      throw badRequest(`ES|QL FUSE [${clause}] requires a field name`);
    }
    return name;
  };
  const scoreColumn = parseIdentifier(values.get("SCORE BY") ?? "_score", "SCORE BY");
  const groupColumn = parseIdentifier(values.get("GROUP BY") ?? "_fork", "GROUP BY");
  const keyColumns = values.has("KEY BY")
    ? splitTopLevel(values.get("KEY BY")!, ",").map((column) => parseIdentifier(column, "KEY BY"))
    : ["_id", "_index"];
  if (keyColumns.length === 0 || new Set(keyColumns).size !== keyColumns.length) {
    throw badRequest("ES|QL FUSE [KEY BY] requires unique field names");
  }
  let options: Record<string, unknown> = {};
  const withValue = values.get("WITH");
  if (withValue !== undefined) {
    const expression = parseExpression(withValue, undefined, state);
    if (expression.kind !== "map" || !isConstantExpression(expression)) {
      throw badRequest("ES|QL FUSE [WITH] requires a constant object");
    }
    const evaluated = evaluate(expression, {}, evaluationOptions(state, []));
    if (!evaluated || typeof evaluated !== "object" || Array.isArray(evaluated)) {
      throw badRequest("ES|QL FUSE [WITH] requires an object");
    }
    options = evaluated as Record<string, unknown>;
  }
  const allowedOptions = method === "RRF" ? new Set(["rank_constant", "weights"]) : new Set(["normalizer", "weights"]);
  const unsupportedOption = Object.keys(options).find((name) => !allowedOptions.has(name));
  if (unsupportedOption) throw badRequest(`ES|QL FUSE [${method}] does not support option [${unsupportedOption}]`);
  const rankConstant = options.rank_constant ?? 60;
  if (typeof rankConstant !== "number" || !Number.isSafeInteger(rankConstant) || rankConstant < 1) {
    throw badRequest("ES|QL FUSE [rank_constant] must be a positive integer");
  }
  const normalizerValue = String(options.normalizer ?? "none").toLowerCase();
  if (normalizerValue !== "none" && normalizerValue !== "minmax") {
    throw badRequest(`ES|QL FUSE [normalizer] must be [none] or [minmax], found [${normalizerValue}]`);
  }
  const weightsValue = options.weights ?? {};
  if (!weightsValue || typeof weightsValue !== "object" || Array.isArray(weightsValue)) {
    throw badRequest("ES|QL FUSE [weights] must be an object");
  }
  const weights: Record<string, number> = {};
  for (const [group, weight] of Object.entries(weightsValue)) {
    if (typeof weight !== "number" || !Number.isFinite(weight) || weight < 0) {
      throw badRequest(`ES|QL FUSE weight for [${group}] must be a non-negative finite number`);
    }
    weights[group] = weight;
  }
  return {
    method,
    scoreColumn,
    groupColumn,
    keyColumns,
    rankConstant,
    normalizer: normalizerValue,
    weights,
  };
}

interface EsqlEnrichField {
  source: string;
  target: string;
}

interface ParsedEsqlUriPartsStage {
  prefix: string;
  expression: Expr;
}

function parseEsqlUriPartsStage(argument: string, params: unknown, state: ExpressionParseState): ParsedEsqlUriPartsStage {
  const assignment = findTopLevelKeyword(argument, "=");
  if (assignment < 1) throw badRequest("ES|QL URI_PARTS requires [prefix = expression]");
  const prefixExpression = parseExpression(argument.slice(0, assignment), params, state);
  if (prefixExpression.kind !== "field") throw badRequest("ES|QL URI_PARTS prefix must be a field name");
  const expression = parseExpression(argument.slice(assignment + 1), params, state);
  return { prefix: prefixExpression.name, expression };
}

interface ParsedEsqlRegisteredDomainStage {
  prefix: string;
  expression: Expr;
}

function parseEsqlRegisteredDomainStage(
  argument: string,
  params: unknown,
  state: ExpressionParseState,
): ParsedEsqlRegisteredDomainStage {
  const assignment = findTopLevelKeyword(argument, "=");
  if (assignment < 1) throw badRequest("ES|QL REGISTERED_DOMAIN requires [prefix = expression]");
  const prefixExpression = parseExpression(argument.slice(0, assignment), params, state);
  if (prefixExpression.kind !== "field") throw badRequest("ES|QL REGISTERED_DOMAIN prefix must be a field name");
  const expression = parseExpression(argument.slice(assignment + 1), params, state);
  return { prefix: prefixExpression.name, expression };
}

interface ParsedEsqlUserAgentStage {
  prefix: string;
  expression: Expr;
  regexFile: string;
  extractDeviceType: boolean;
  outputFields: ReturnType<typeof esqlUserAgentOutputFields>;
}

interface ParsedEsqlIpLocationStage {
  prefix: string;
  expression: Expr;
  databaseFile: string;
  firstOnly: boolean;
  properties?: string[];
}

function parseEsqlIpLocationStage(argument: string, params: unknown, state: ExpressionParseState): ParsedEsqlIpLocationStage {
  let source = argument.trim();
  const withPosition = findTopLevelKeyword(source, "WITH");
  const optionsText = withPosition < 0 ? undefined : source.slice(withPosition + "WITH".length).trim();
  if (withPosition >= 0) source = source.slice(0, withPosition).trim();

  const assignment = findTopLevelKeyword(source, "=");
  if (assignment < 1) throw badRequest("ES|QL IP_LOCATION requires [prefix = expression]");
  const prefixExpression = parseExpression(source.slice(0, assignment), params, state);
  if (prefixExpression.kind !== "field") throw badRequest("ES|QL IP_LOCATION prefix must be a field name");
  const expression = parseExpression(source.slice(assignment + 1), params, state);

  let databaseFile = "GeoLite2-City.mmdb";
  let firstOnly = true;
  let properties: string[] | undefined;
  if (optionsText !== undefined) {
    if (!optionsText) throw badRequest("ES|QL IP_LOCATION [WITH] requires an options object");
    const optionsExpression = parseExpression(optionsText, params, state);
    if (optionsExpression.kind !== "map" || !isConstantExpression(optionsExpression)) {
      throw badRequest("ES|QL IP_LOCATION [WITH] requires a constant object");
    }
    const optionValues = new Map<string, unknown>();
    for (const entry of optionsExpression.entries) {
      const optionName = entry.key.toLocaleLowerCase("en-US");
      const value = constantExpressionValue(entry.value);
      if (!value.constant) throw badRequest(`IP_LOCATION option [${optionName}] must be a literal`);
      optionValues.set(optionName, value.value);
    }

    const unknownOptions = [...optionValues.keys()].filter((name) => !["database_file", "first_only", "properties"].includes(name));
    if (unknownOptions.length > 0) {
      throw badRequest(`Invalid option${unknownOptions.length > 1 ? "s" : ""} ${unknownOptions.join(", ")} in IP_LOCATION, expected one of [database_file, first_only, properties]`);
    }
    if (optionValues.has("database_file")) {
      const value = optionValues.get("database_file");
      if (typeof value !== "string") throw badRequest("Option [database_file] must be a string literal");
      databaseFile = value;
    }
    if (optionValues.has("first_only")) {
      const value = optionValues.get("first_only");
      if (typeof value !== "boolean") throw badRequest("Option [first_only] must be a boolean literal");
      firstOnly = value;
    }
    if (optionValues.has("properties")) {
      const value = optionValues.get("properties");
      if (!Array.isArray(value) || value.some((property) => typeof property !== "string")) {
        throw badRequest("Option [properties] must be a list of string literals");
      }
      properties = value;
    }
  }

  return {
    prefix: prefixExpression.name,
    expression,
    databaseFile,
    firstOnly,
    ...(properties === undefined ? {} : { properties }),
  };
}

function parseEsqlUserAgentStage(argument: string, params: unknown, state: ExpressionParseState): ParsedEsqlUserAgentStage {
  let source = argument.trim();
  const withPosition = findTopLevelKeyword(source, "WITH");
  const optionsText = withPosition < 0 ? undefined : source.slice(withPosition + "WITH".length).trim();
  if (withPosition >= 0) source = source.slice(0, withPosition).trim();

  const assignment = findTopLevelKeyword(source, "=");
  if (assignment < 1) throw badRequest("ES|QL USER_AGENT requires [prefix = expression]");
  const prefixExpression = parseExpression(source.slice(0, assignment), params, state);
  if (prefixExpression.kind !== "field") throw badRequest("ES|QL USER_AGENT prefix must be a field name");
  const expression = parseExpression(source.slice(assignment + 1), params, state);

  let regexFile = esqlUserAgentDefaultParserName;
  let extractDeviceType = false;
  let properties = ["name", "version", "os", "device"];
  if (optionsText !== undefined) {
    if (!optionsText) throw badRequest("ES|QL USER_AGENT [WITH] requires an options object");
    const optionsExpression = parseExpression(optionsText, params, state);
    if (optionsExpression.kind !== "map" || !isConstantExpression(optionsExpression)) {
      throw badRequest("ES|QL USER_AGENT [WITH] requires a constant object");
    }
    const optionValues = new Map<string, unknown>();
    for (const entry of optionsExpression.entries) {
      const optionName = entry.key.toLocaleLowerCase("en-US");
      if (optionName === "original") continue;
      const value = constantExpressionValue(entry.value);
      if (!value.constant) throw badRequest(`USER_AGENT option [${optionName}] must be a literal`);
      optionValues.set(optionName, value.value);
    }

    const unknownOptions = [...optionValues.keys()].filter((name) => !["regex_file", "extract_device_type", "properties"].includes(name));
    if (unknownOptions.length > 0) {
      throw badRequest(`Invalid option${unknownOptions.length > 1 ? "s" : ""} ${unknownOptions.join(", ")} in USER_AGENT, expected one of [regex_file, extract_device_type, properties]`);
    }

    if (optionValues.has("regex_file")) {
      const value = optionValues.get("regex_file");
      if (typeof value !== "string") throw badRequest("Option [regex_file] must be a string literal");
      regexFile = value;
    }
    if (optionValues.has("extract_device_type")) {
      const value = optionValues.get("extract_device_type");
      if (typeof value !== "boolean") throw badRequest("Option [extract_device_type] must be a boolean literal");
      extractDeviceType = value;
    }
    if (optionValues.has("properties")) {
      const value = optionValues.get("properties");
      if (!Array.isArray(value) || value.some((property) => typeof property !== "string")) {
        throw badRequest("Option [properties] must be a list of string literals");
      }
      properties = value;
    }
  }

  for (const property of properties) {
    if (!["name", "version", "os", "device"].includes(property)) {
      throw badRequest(`Unknown property [${property}] in USER_AGENT, expected one of [name, version, os, device]`);
    }
  }

  return {
    prefix: prefixExpression.name,
    expression,
    regexFile,
    extractDeviceType,
    outputFields: esqlUserAgentOutputFields(properties, extractDeviceType),
  };
}

interface EsqlEnrichStage {
  policy: string;
  matchField?: string;
  fields?: EsqlEnrichField[];
}

function esqlFieldMatches(pattern: string, field: string): boolean {
  const expression = new RegExp(`^${pattern.replace(/[.+^${}()|[\]\\]/g, "\\$&").replaceAll("*", ".*").replaceAll("?", ".")}$`);
  return expression.test(field);
}

function enrichIdentifier(value: string): string {
  const trimmed = value.trim();
  if (trimmed.startsWith("`") && trimmed.endsWith("`")) return unquoteIdentifier(trimmed);
  if (!/^[A-Za-z0-9_.$@*-][A-Za-z0-9_.$@*?-]*$/.test(trimmed)) throw badRequest(`ES|QL ENRICH contains an invalid identifier [${trimmed}]`);
  return trimmed;
}

function parseEnrichStage(argument: string): EsqlEnrichStage {
  const match = /^(\`(?:\`\`|[^\`])+\`|[A-Za-z0-9_.-]+)(?:\s+ON\s+(\`(?:\`\`|[^\`])+\`|[A-Za-z0-9_.$@-]+))?(?:\s+WITH\s+([\s\S]+))?$/i.exec(argument.trim());
  if (!match) throw badRequest("ES|QL ENRICH requires a policy name and optional ON and WITH clauses");
  const policy = enrichIdentifier(match[1]!);
  const fields = match[3] === undefined
    ? undefined
    : splitTopLevel(match[3], ",").map((part) => {
      const assignment = findTopLevelKeyword(part, "=");
      if (assignment < 0) {
        const source = enrichIdentifier(part);
        return { source, target: source };
      }
      const target = enrichIdentifier(part.slice(0, assignment));
      const source = enrichIdentifier(part.slice(assignment + 1));
      return { source, target };
    });
  if (fields?.length === 0) throw badRequest("ES|QL ENRICH WITH requires at least one field");
  return {
    policy,
    ...(match[2] === undefined ? {} : { matchField: enrichIdentifier(match[2]) }),
    ...(fields === undefined ? {} : { fields }),
  };
}

function assertColumnExists(columns: EsqlColumn[], name: string): void {
  if (!columns.some((column) => column.name === name)) throw badRequest(`ES|QL field [${name}] is not available`);
}

function assertExpressionFields(expression: Expr, columns: EsqlColumn[]): void {
  switch (expression.kind) {
    case "field":
      assertColumnExists(columns, expression.name);
      break;
    case "list":
    case "tuple":
      expression.values.forEach((value) => assertExpressionFields(value, columns));
      break;
    case "map":
      expression.entries.forEach((entry) => assertExpressionFields(entry.value, columns));
      break;
    case "unary":
      assertExpressionFields(expression.value, columns);
      break;
    case "cast":
      validateMetricConversionCast(expression, columns);
      validateHistogramConversionCast(expression, columns);
      validateScalarConversionCast(expression, columns);
      validateSpatialConversionCast(expression, columns);
      assertExpressionFields(expression.value, columns);
      break;
    case "binary":
      assertExpressionFields(expression.left, columns);
      assertExpressionFields(expression.right, columns);
      break;
    case "between":
      assertExpressionFields(expression.value, columns);
      assertExpressionFields(expression.lower, columns);
      assertExpressionFields(expression.upper, columns);
      break;
    case "is_null":
      assertExpressionFields(expression.value, columns);
      break;
    case "call":
      validateChunkCall(expression);
      validateDateUnitCountTypes(expression, columns);
      if (expression.name.toUpperCase() === "DECAY") validateEsqlDecayTypes(expression, columns);
      if (expression.name.toUpperCase() === "SCORE") {
        const queryType = inferredExpressionType(expression.args[0]!, columns);
        if (queryType !== "boolean" && queryType !== "null") {
          throw badRequest(`ES|QL SCORE requires a boolean expression, found [${queryType}]`);
        }
      }
      validateVectorFunctionTypes(expression, columns);
      validateMetricConversionCall(expression, columns);
      validateHistogramConversionCall(expression, columns);
      validateScalarConversionCall(expression, columns);
      validateAngleConversionCall(expression, columns);
      validateSpatialConversionCall(expression, columns);
      validateRangeCall(expression, columns);
      validateToVersionCall(expression, columns);
      expression.args.forEach((value) => assertExpressionFields(value, columns));
      break;
    case "case":
      for (const branch of expression.branches) {
        assertExpressionFields(branch.when, columns);
        assertExpressionFields(branch.then, columns);
      }
      if (expression.otherwise) assertExpressionFields(expression.otherwise, columns);
      break;
    case "literal":
    case "star":
    case "subquery":
      break;
  }
}

function parseSampleProbability(argument: string, params: unknown, state: ExpressionParseState): number {
  const expression = parseExpression(argument, params, state);
  if (!isConstantExpression(expression)) {
    throw badRequest("ES|QL SAMPLE probability must be a constant number between 0 and 1");
  }
  const probability = evaluate(expression, {}, evaluationOptions(state, []));
  if (typeof probability !== "number" || !Number.isFinite(probability) || probability <= 0 || probability >= 1) {
    throw badRequest("ES|QL SAMPLE probability must be a constant number between 0 and 1");
  }
  return probability;
}

interface EsqlHighlightOptions {
  preTag: string;
  postTag: string;
  encoder: "default" | "html";
  analyzer?: string;
  numberOfFragments: number;
  fragmentSize: number;
  noMatchSize: number;
  boundaryScanner: "sentence" | "word";
  boundaryScannerLocale?: string;
  order: "none" | "score";
  maxAnalyzedOffset: number;
}

interface ParsedEsqlHighlightStage {
  prefix: string;
  query?: Expr;
  fields?: string[] | "*";
  options: EsqlHighlightOptions;
}

interface EsqlHighlightQuery {
  text: string;
  field?: string;
  analyzer?: string;
}

function esqlHighlightOptionString(value: unknown, name: string): string {
  if (typeof value === "string") return value;
  if (Array.isArray(value) && value.length === 1 && typeof value[0] === "string") return value[0];
  throw badRequest(`ES|QL HIGHLIGHT [${name}] must be a string or a single-element string array`);
}

function parseEsqlHighlightStage(argument: string, params: unknown, state: ExpressionParseState): ParsedEsqlHighlightStage {
  let source = argument.trim();
  let prefix = "highlight_";
  const prefixMatch = /^prefix\s*=\s*((?:"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'))(?:\s+|$)/i.exec(source);
  if (prefixMatch) {
    const prefixValue = constantExpressionValue(parseExpression(prefixMatch[1]!, undefined, state));
    if (!prefixValue.constant || typeof prefixValue.value !== "string") throw badRequest("ES|QL HIGHLIGHT [prefix] must be a quoted string literal");
    prefix = prefixValue.value;
    source = source.slice(prefixMatch[0].length).trim();
  }

  let options: Record<string, unknown> = {};
  const withPosition = findTopLevelKeyword(source, "WITH");
  if (withPosition >= 0) {
    const optionsText = source.slice(withPosition + "WITH".length).trim();
    if (!optionsText) throw badRequest("ES|QL HIGHLIGHT [WITH] requires an options object");
    const expression = parseExpression(optionsText, params, state);
    if (expression.kind !== "map" || !isConstantExpression(expression)) {
      throw badRequest("ES|QL HIGHLIGHT [WITH] requires a constant object");
    }
    const value = evaluate(expression, {}, evaluationOptions(state, []));
    if (value === null || typeof value !== "object" || Array.isArray(value)) throw badRequest("ES|QL HIGHLIGHT [WITH] requires an object");
    options = value as Record<string, unknown>;
    source = source.slice(0, withPosition).trim();
  }

  let fields: string[] | "*" | undefined;
  const onPosition = findTopLevelKeyword(source, "ON");
  if (onPosition >= 0) {
    const fieldText = source.slice(onPosition + "ON".length).trim();
    if (!fieldText) throw badRequest("ES|QL HIGHLIGHT [ON] requires one or more fields");
    const parsedFields = splitTopLevel(fieldText, ",").map((field) => unquoteIdentifier(field));
    if (parsedFields.length === 1 && parsedFields[0] === "*") fields = "*";
    else {
      if (parsedFields.includes("*") || parsedFields.some((field) => field.includes("*") || field.includes("?"))) {
        throw badRequest("ES|QL HIGHLIGHT only supports [ON *] by itself; wildcard patterns are not supported");
      }
      if (parsedFields.some((field) => !field)) throw badRequest("ES|QL HIGHLIGHT [ON] requires one or more fields");
      if (new Set(parsedFields).size !== parsedFields.length) throw badRequest("ES|QL HIGHLIGHT [ON] fields must be unique");
      fields = parsedFields;
    }
    source = source.slice(0, onPosition).trim();
  }

  const query = source ? parseExpression(source, params, state) : undefined;
  const unsupportedOption = Object.keys(options).find((name) => ![
    "pre_tags", "post_tags", "encoder", "analyzer", "number_of_fragments", "fragment_size", "no_match_size",
    "boundary_scanner", "boundary_scanner_locale", "order", "max_analyzed_offset",
  ].includes(name));
  if (unsupportedOption) throw badRequest(`ES|QL HIGHLIGHT does not support option [${unsupportedOption}]`);

  const preTag = esqlHighlightOptionString(options.pre_tags ?? "<em>", "pre_tags");
  const postTag = esqlHighlightOptionString(options.post_tags ?? "</em>", "post_tags");
  if (preTag.length > 256 || postTag.length > 256) throw badRequest("ES|QL HIGHLIGHT tag values cannot exceed 256 characters");
  const encoder = options.encoder ?? "default";
  if (encoder !== "default" && encoder !== "html") throw badRequest("ES|QL HIGHLIGHT [encoder] must be [default] or [html]");
  const analyzer = options.analyzer;
  if (analyzer !== undefined && (typeof analyzer !== "string" || analyzer.length === 0)) {
    throw badRequest("ES|QL HIGHLIGHT [analyzer] must be a non-empty string");
  }
  const nonNegativeInteger = (name: string, defaultValue: number): number => {
    const value = options[name] ?? defaultValue;
    if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) {
      throw badRequest(`ES|QL HIGHLIGHT [${name}] must be a non-negative integer`);
    }
    return value;
  };
  const boundaryScanner = String(options.boundary_scanner ?? "sentence").toLowerCase();
  if (boundaryScanner !== "sentence" && boundaryScanner !== "word") {
    throw badRequest("ES|QL HIGHLIGHT [boundary_scanner] must be [sentence] or [word]");
  }
  if (options.boundary_scanner_locale !== undefined && typeof options.boundary_scanner_locale !== "string") {
    throw badRequest("ES|QL HIGHLIGHT [boundary_scanner_locale] must be a string");
  }
  const order = String(options.order ?? "none").toLowerCase();
  if (order !== "none" && order !== "score") throw badRequest("ES|QL HIGHLIGHT [order] must be [none] or [score]");
  const maxAnalyzedOffset = options.max_analyzed_offset ?? -1;
  if (typeof maxAnalyzedOffset !== "number" || !Number.isSafeInteger(maxAnalyzedOffset)
    || (maxAnalyzedOffset !== -1 && maxAnalyzedOffset < 1)) {
    throw badRequest("ES|QL HIGHLIGHT [max_analyzed_offset] must be a positive integer or [-1]");
  }

  return {
    prefix,
    ...(query ? { query } : {}),
    ...(fields ? { fields } : {}),
    options: {
      preTag,
      postTag,
      encoder,
      ...(typeof analyzer === "string" ? { analyzer } : {}),
      numberOfFragments: nonNegativeInteger("number_of_fragments", 5),
      fragmentSize: nonNegativeInteger("fragment_size", 100),
      noMatchSize: nonNegativeInteger("no_match_size", 0),
      boundaryScanner,
      ...(typeof options.boundary_scanner_locale === "string" ? { boundaryScannerLocale: options.boundary_scanner_locale } : {}),
      order,
      maxAnalyzedOffset,
    },
  };
}

function esqlHighlightFieldName(expression: Expr | undefined): string | undefined {
  if (expression?.kind === "field") return expression.name;
  if (expression?.kind === "literal" && typeof expression.value === "string") return expression.value;
  return undefined;
}

function esqlHighlightText(expression: Expr | undefined): string | undefined {
  if (!expression) return undefined;
  const value = constantExpressionValue(expression);
  if (!value.constant || value.value === null || value.value === undefined) return undefined;
  if (typeof value.value === "string" || typeof value.value === "number") return String(value.value);
  return undefined;
}

function esqlHighlightQueries(expression: Expr, output: EsqlHighlightQuery[] = []): EsqlHighlightQuery[] {
  if (expression.kind === "literal") {
    if (typeof expression.value === "string" && expression.value.length > 0) output.push({ text: expression.value });
    return output;
  }
  if (expression.kind === "unary") {
    if (expression.operator.toUpperCase() === "NOT") return output;
    return esqlHighlightQueries(expression.value, output);
  }
  if (expression.kind === "binary") {
    if (["AND", "OR"].includes(expression.operator.toUpperCase())) {
      esqlHighlightQueries(expression.left, output);
      esqlHighlightQueries(expression.right, output);
    } else if (expression.operator === ":") {
      const field = esqlHighlightFieldName(expression.left);
      const text = esqlHighlightText(expression.right);
      if (text) output.push({ text, ...(field ? { field } : {}) });
    }
    return output;
  }
  if (expression.kind === "call") {
    const name = expression.name.toUpperCase();
    if (["MATCH", "MATCH_PHRASE"].includes(name)) {
      const field = esqlHighlightFieldName(expression.args[0]);
      const text = esqlHighlightText(expression.args[1]);
      let analyzer: string | undefined;
      const options = expression.args[2];
      if (options?.kind === "map") {
        const analyzerValue = options.entries.find(({ key }) => key === "analyzer");
        if (analyzerValue) {
          const value = constantExpressionValue(analyzerValue.value);
          if (value.constant && typeof value.value === "string") analyzer = value.value;
        }
      }
      if (text) output.push({ text, ...(field ? { field } : {}), ...(analyzer ? { analyzer } : {}) });
    } else if (["QSTR", "KQL"].includes(name)) {
      const text = esqlHighlightText(expression.args[0]);
      if (text) output.push({ text });
    }
  }
  return output;
}

function esqlHighlightMapping(mappings: Record<string, unknown> | undefined, field: string): Record<string, unknown> | undefined {
  if (!mappings) return undefined;
  let mapping: Record<string, unknown> = mappings;
  for (const segment of field.split(".")) {
    const properties = mapping.properties !== null && typeof mapping.properties === "object" && !Array.isArray(mapping.properties)
      ? mapping.properties as Record<string, unknown> : {};
    const fields = mapping.fields !== null && typeof mapping.fields === "object" && !Array.isArray(mapping.fields)
      ? mapping.fields as Record<string, unknown> : {};
    const raw = Object.hasOwn(properties, segment) ? properties[segment] : fields[segment];
    if (raw === null || typeof raw !== "object" || Array.isArray(raw)) return undefined;
    mapping = raw as Record<string, unknown>;
  }
  if (mapping.type === "alias" && typeof mapping.path === "string") return esqlHighlightMapping(mappings, mapping.path);
  return mapping;
}

function esqlHighlightEncode(value: string, encoder: EsqlHighlightOptions["encoder"]): string {
  if (encoder === "default") return value;
  return value.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;").replaceAll("'", "&#x27;");
}

function esqlHighlightBoundary(text: string, start: number, end: number, scanner: EsqlHighlightOptions["boundaryScanner"]): [number, number] {
  if (scanner === "word") {
    while (start > 0 && !/\s/.test(text[start - 1]!)) start -= 1;
    while (end < text.length && !/\s/.test(text[end]!)) end += 1;
  } else {
    const before = Math.max(text.lastIndexOf(".", start), text.lastIndexOf("!", start), text.lastIndexOf("?", start));
    if (before >= 0) start = before + 1;
    while (start < end && /\s/.test(text[start]!)) start += 1;
    const endings = [text.indexOf(".", end), text.indexOf("!", end), text.indexOf("?", end)].filter((position) => position >= 0);
    if (endings.length > 0) end = Math.min(...endings) + 1;
  }
  return [Math.max(0, start), Math.min(text.length, end)];
}

function esqlHighlightValue(
  value: unknown,
  terms: Set<string>,
  analyzer: string,
  settings: Record<string, unknown>,
  options: EsqlHighlightOptions,
): string[] | null {
  const values: string[] = [];
  const collect = (item: unknown): void => {
    if (Array.isArray(item)) item.forEach(collect);
    else if (typeof item === "string") values.push(item);
  };
  collect(value);
  const fragments: Array<{ text: string; score: number }> = [];
  for (const text of values) {
    const analysisLimit = Math.min(options.maxAnalyzedOffset < 0 ? 1_000_000 : options.maxAnalyzedOffset, 1_000_000);
    const analyzedText = text.slice(0, analysisLimit);
    const matches = analyzedTokens(analyzedText, analyzer, [], settings)
      .filter((token) => terms.has(token.token) && token.end_offset > token.start_offset)
      .map(({ start_offset, end_offset }) => ({ start: start_offset, end: end_offset }))
      .sort((left, right) => left.start - right.start || left.end - right.end)
      .filter((range, index, ranges) => index === 0 || range.start !== ranges[index - 1]!.start || range.end !== ranges[index - 1]!.end);
    if (matches.length === 0) {
      if (options.noMatchSize > 0 && (options.numberOfFragments > 0 || options.numberOfFragments === 0)) {
        const [, end] = esqlHighlightBoundary(text, 0, Math.min(options.noMatchSize, text.length), options.boundaryScanner);
        fragments.push({ text: esqlHighlightEncode(text.slice(0, end), options.encoder), score: 0 });
      }
      continue;
    }
    const wholeValue = options.numberOfFragments === 0 || options.fragmentSize === 0;
    const selected = wholeValue ? [{ start: 0, end: text.length }] : matches.map(({ start, end }) => {
      const rawStart = Math.max(0, start - Math.floor(options.fragmentSize / 2));
      const rawEnd = Math.min(text.length, rawStart + options.fragmentSize);
      return { start: esqlHighlightBoundary(text, rawStart, rawEnd, options.boundaryScanner)[0], end: esqlHighlightBoundary(text, rawStart, rawEnd, options.boundaryScanner)[1] };
    });
    for (const range of selected) {
      const overlapping = matches.filter((match) => match.start < range.end && match.end > range.start);
      let cursor = range.start;
      let rendered = "";
      for (const match of overlapping) {
        const start = Math.max(cursor, match.start);
        if (start >= range.end) continue;
        rendered += esqlHighlightEncode(text.slice(cursor, start), options.encoder);
        const end = Math.min(range.end, match.end);
        rendered += options.preTag + esqlHighlightEncode(text.slice(start, end), options.encoder) + options.postTag;
        cursor = end;
      }
      rendered += esqlHighlightEncode(text.slice(cursor, range.end), options.encoder);
      fragments.push({ text: `${range.start > 0 ? "…" : ""}${rendered}${range.end < text.length ? "…" : ""}`, score: overlapping.length });
    }
  }
  if (options.order === "score") fragments.sort((left, right) => right.score - left.score);
  const selected = options.numberOfFragments === 0 ? fragments : fragments.slice(0, options.numberOfFragments);
  return selected.length > 0 ? selected.map(({ text }) => text) : null;
}

function applyEsqlHighlightStage(
  engine: ElasticsearchEngine,
  table: EsqlTable,
  argument: string,
  params: unknown,
  state: ExpressionParseState,
): EsqlTable {
  const parsed = parseEsqlHighlightStage(argument, params, state);
  const queries = parsed.query ? esqlHighlightQueries(parsed.query) : (table.highlightQueries ?? []).flatMap((query) => esqlHighlightQueries(query));
  if (parsed.query) assertExpressionFields(parsed.query, table.columns);
  const targetFields = new Set(queries.flatMap(({ field }) => field ? [field] : []));
  let fields: string[];
  if (parsed.fields === "*") fields = table.columns.filter(({ type }) => type === "text" || type === "keyword").map(({ name }) => name);
  else if (parsed.fields) fields = parsed.fields;
  else if (targetFields.size > 0 && !queries.some(({ field }) => field === undefined)) fields = [...targetFields];
  else fields = table.columns.filter(({ type }) => type === "text" || type === "keyword").map(({ name }) => name);
  if (fields.length === 0) throw badRequest("ES|QL HIGHLIGHT requires at least one text or keyword field");
  for (const field of fields) {
    const column = table.columns.find(({ name }) => name === field);
    if (!column) throw badRequest(`ES|QL field [${field}] is not available`);
    if (column.type !== "text" && column.type !== "keyword") throw badRequest(`ES|QL HIGHLIGHT field [${field}] must be [text] or [keyword]`);
  }
  if (parsed.query && parsed.fields && parsed.fields !== "*") {
    for (const field of targetFields) {
      if (!parsed.fields.includes(field)) throw badRequest(`ES|QL HIGHLIGHT query field [${field}] must be included in [ON]`);
    }
  }

  const metadataByIndex = new Map<string, { mappings: Record<string, unknown>; settings: Record<string, unknown> } | undefined>();
  const metadataForRow = (row: Record<string, unknown>): { mappings: Record<string, unknown>; settings: Record<string, unknown> } | undefined => {
    const indexName = sourceIndexForEsqlRow(row);
    if (!indexName) return undefined;
    if (!metadataByIndex.has(indexName)) {
      const metadata = engine.listReadableIndices(indexName).find((index) => index.name === indexName);
      metadataByIndex.set(indexName, metadata ? { mappings: metadata.mappings, settings: metadata.settings } : undefined);
    }
    return metadataByIndex.get(indexName);
  };

  const sourceValues = new Map<string, unknown[]>();
  for (const field of fields) sourceValues.set(field, table.rows.map((row) => sourceField(row, field)));
  for (const field of fields) {
    const outputName = `${parsed.prefix}${field}`;
    const existing = table.columns.find((column) => column.name === outputName);
    if (existing) existing.type = "keyword";
    else table.columns.push({ name: outputName, type: "keyword" });
    for (const [rowIndex, row] of table.rows.entries()) {
      const metadata = metadataForRow(row);
      const mapping = esqlHighlightMapping(metadata?.mappings, field);
      const fieldAnalyzer = parsed.options.analyzer
        ?? (typeof mapping?.analyzer === "string" ? mapping.analyzer : undefined)
        ?? (mapping?.type === "keyword" || table.columns.find((column) => column.name === field)?.type === "keyword" ? "keyword" : "standard");
      const queryAnalyzer = parsed.options.analyzer
        ?? (typeof mapping?.search_analyzer === "string" ? mapping.search_analyzer : undefined)
        ?? fieldAnalyzer;
      const fieldQueries = queries.filter((query) => query.field === undefined || query.field === field);
      const terms = new Set(fieldQueries.flatMap((query) => analyzedTokens(
        query.text,
        query.analyzer ?? queryAnalyzer,
        [],
        metadata?.settings ?? {},
      ).map(({ token }) => token)));
      row[outputName] = esqlHighlightValue(sourceValues.get(field)?.[rowIndex], terms, fieldAnalyzer, metadata?.settings ?? {}, parsed.options);
    }
  }
  return table;
}

function applySimpleStage(table: EsqlTable, command: string, argument: string, params: unknown, state: ExpressionParseState): EsqlTable {
  if (command === "WHERE") {
    const expression = parseExpression(argument, params, state);
    assertExpressionFields(expression, table.columns);
    const options = evaluationOptions(state, table.columns);
    table.rows = table.rows.filter((row) => truth(evaluate(expression, row, options)));
    return table;
  }
  if (command === "EVAL" || command === "ROW") {
    const expressions = splitTopLevel(argument, ",").map((item) => parseNamedExpression(item, params, state));
    if (expressions.length === 0) throw badRequest(`ES|QL ${command} requires at least one expression`);
    if (command === "ROW") {
      const row: Record<string, unknown> = {};
      const columns: EsqlColumn[] = [];
      for (const item of expressions) {
        validateRangeExpressionTypes(item.expression, columns);
        const type = inferredExpressionType(item.expression, columns);
        row[item.name] = evaluate(item.expression, row, evaluationOptions(state, columns));
        columns.push({ name: item.name, type });
        trackComputedTextField(item.name, item.expression, type, state);
      }
      return {
        columns,
        rows: [row],
      };
    }
    for (const item of expressions) {
      assertExpressionFields(item.expression, table.columns);
      const type = inferredExpressionType(item.expression, table.columns);
      const options = evaluationOptions(state, table.columns);
      for (const row of table.rows) row[item.name] = evaluate(item.expression, row, options);
      const existing = table.columns.find((column) => column.name === item.name);
      if (existing) existing.type = type;
      else table.columns.push({ name: item.name, type });
      trackComputedTextField(item.name, item.expression, type, state);
    }
    return table;
  }
  if (command === "KEEP" || command === "DROP") {
    const requested = splitTopLevel(argument, ",").map(unquoteIdentifier);
    if (requested.length === 0) throw badRequest(`ES|QL ${command} requires at least one field`);
    if (command === "KEEP") {
      const selected: EsqlColumn[] = [];
      for (const name of requested) {
        const matching = name === "*" || name.includes("*") || name.includes("?")
          ? projectWildcard(table.columns, name)
          : (assertColumnExists(table.columns, name), table.columns.filter((column) => column.name === name));
        for (const column of matching) if (!selected.some((item) => item.name === column.name)) selected.push(column);
      }
      table.columns = selected;
    } else {
      const removed = new Set(requested.flatMap((name) => name === "*" || name.includes("*") || name.includes("?")
        ? projectWildcard(table.columns, name).map((column) => column.name)
        : (assertColumnExists(table.columns, name), [name])));
      table.columns = table.columns.filter((column) => !removed.has(column.name));
    }
    for (const row of table.rows) {
      for (const name of Object.keys(row)) {
        const retainsFieldOrChild = table.columns.some((column) => column.name === name || column.name.startsWith(`${name}.`));
        if (!retainsFieldOrChild) delete row[name];
      }
    }
    const retained = new Set(table.columns.map(({ name }) => name));
    for (const name of state.computedFields ?? []) if (!retained.has(name)) state.computedFields!.delete(name);
    for (const name of state.runtimeTextAnalyzers?.keys() ?? []) if (!retained.has(name)) state.runtimeTextAnalyzers!.delete(name);
    return table;
  }
  if (command === "RENAME") {
    const renames = splitTopLevel(argument, ",").map((part) => {
      const alias = splitAlias(part);
      const assignment = findTopLevelKeyword(part, "=");
      if (alias.alias) return { from: unquoteIdentifier(alias.expression), to: alias.alias };
      if (assignment > 0) return { from: unquoteIdentifier(part.slice(0, assignment)), to: unquoteIdentifier(part.slice(assignment + 1)) };
      throw badRequest(`ES|QL RENAME requires [field AS new_name]`);
    });
    for (const rename of renames) {
      assertColumnExists(table.columns, rename.from);
      if (table.columns.some((column) => column.name === rename.to)) throw badRequest(`ES|QL field [${rename.to}] already exists`);
      const column = table.columns.find((item) => item.name === rename.from)!;
      column.name = rename.to;
      if (state.computedFields?.delete(rename.from)) state.computedFields.add(rename.to);
      const analyzer = state.runtimeTextAnalyzers?.get(rename.from);
      state.runtimeTextAnalyzers?.delete(rename.from);
      if (analyzer !== undefined) state.runtimeTextAnalyzers?.set(rename.to, analyzer);
      for (const row of table.rows) {
        row[rename.to] = row[rename.from];
        delete row[rename.from];
      }
    }
    return table;
  }
  if (command === "SORT" || command === "ORDER") {
    const sortItems = splitTopLevel(argument, ",").map((item) => parseSortItem(item, params, state));
    for (const item of sortItems) assertExpressionFields(item.expression, table.columns);
    const options = evaluationOptions(state, table.columns);
    table.rows.sort((left, right) => {
      for (const item of sortItems) {
        const leftValue = evaluate(item.expression, left, options);
        const rightValue = evaluate(item.expression, right, options);
        if (leftValue == null || rightValue == null) {
          if (leftValue == null && rightValue == null) continue;
          const nullFirst = item.nullsFirst ?? item.descending;
          return leftValue == null ? (nullFirst ? -1 : 1) : (nullFirst ? 1 : -1);
        }
        const compared = compare(leftValue, rightValue);
        if (compared !== 0) return item.descending ? -compared : compared;
      }
      return 0;
    });
    return table;
  }
  if (command === "DEDUP") {
    if (argument.trim()) throw badRequest("ES|QL DEDUP does not accept arguments");
    const unsupportedTypes = new Set(["aggregate_metric_double", "counter_long", "counter_integer", "counter_double", "date_range"]);
    const unsupported = table.columns.find((column) => unsupportedTypes.has(column.type.toLowerCase()));
    if (unsupported) throw badRequest(`ES|QL DEDUP cannot process field [${unsupported.name}] of type [${unsupported.type}]`);
    const comparedColumns = table.columns.filter((column) => column.type.toLowerCase() !== "unsupported");
    const seen = new Set<string>();
    const rows: Array<Record<string, unknown>> = [];
    for (const row of table.rows) {
      const key = JSON.stringify(comparedColumns.map((column) => stableEsqlValue(sourceField(row, column.name) ?? null)));
      if (seen.has(key)) continue;
      seen.add(key);
      rows.push(row);
    }
    table.rows = rows;
    table.totalRows = rows.length;
    return table;
  }
  if (command === "LIMIT") {
    const value = evaluate(parseExpression(argument, params, state), {}, evaluationOptions(state, table.columns));
    const limit = Number(value);
    if (!Number.isSafeInteger(limit) || limit < 0) throw badRequest("ES|QL LIMIT must be a non-negative integer");
    table.rows = table.rows.slice(0, limit);
    return table;
  }
  if (command === "SAMPLE") {
    const probability = parseSampleProbability(argument, params, state);
    table.rows = table.rows.filter(() => Math.random() < probability);
    return table;
  }
  if (command === "MV_EXPAND") {
    const field = unquoteIdentifier(argument);
    assertColumnExists(table.columns, field);
    const expanded: Array<Record<string, unknown>> = [];
    for (const row of table.rows) {
      const value = sourceField(row, field);
      if (!Array.isArray(value)) {
        expanded.push(row);
        continue;
      }
      for (const entry of value) expanded.push({ ...row, [field]: entry });
    }
    return { ...table, rows: expanded };
  }
  if (command === "DISSECT" || command === "GROK") return applyTextPattern(table, command, argument);
  throw badRequest(`ES|QL command [${command}] is not supported`);
}

function applyChangePointStage(table: EsqlTable, argument: string, params: unknown, state: ExpressionParseState): EsqlTable {
  const parsed = parseChangePointStage(argument, params, state);
  assertColumnExists(table.columns, parsed.valueField);
  assertColumnExists(table.columns, parsed.keyField);
  for (const expression of parsed.groupExpressions) assertExpressionFields(expression, table.columns);
  const valueType = table.columns.find((column) => column.name === parsed.valueField)!.type.toLowerCase();
  if (!["integer", "long", "double", "float"].includes(valueType)) {
    throw badRequest(`ES|QL CHANGE_POINT requires numeric field [${parsed.valueField}], found [${valueType}]`);
  }

  const options = evaluationOptions(state, table.columns);
  const groupTypes = parsed.groupExpressions.map((expression) => inferredExpressionType(expression, table.columns).toLowerCase());
  const keyType = table.columns.find((column) => column.name === parsed.keyField)!.type.toLowerCase();
  const entries = table.rows.map((row, index) => ({
    row,
    index,
    keyValue: sourceField(row, parsed.keyField),
    groupValues: parsed.groupExpressions.map((expression) => evaluate(expression, row, options)),
    value: sourceField(row, parsed.valueField),
  }));
  entries.sort((left, right) => {
    for (let index = 0; index < left.groupValues.length; index += 1) {
      const compared = compareEsqlSortValues(left.groupValues[index], right.groupValues[index], groupTypes[index] ?? "");
      if (compared !== 0) return compared;
    }
    return compareEsqlSortValues(left.keyValue, right.keyValue, keyType) || left.index - right.index;
  });

  const groupEntries = new Map<string, typeof entries>();
  for (const entry of entries) {
    const key = JSON.stringify(entry.groupValues.map((value) => value === undefined ? "undefined" : stableEsqlValue(value)));
    const group = groupEntries.get(key) ?? [];
    group.push(entry);
    groupEntries.set(key, group);
  }

  const setOutputColumn = (name: string, type: string): void => {
    const existing = table.columns.find((column) => column.name === name);
    if (existing) existing.type = type;
    else table.columns.push({ name, type });
    for (const row of table.rows) row[name] = null;
  };
  setOutputColumn(parsed.typeColumn, "keyword");
  setOutputColumn(parsed.pvalueColumn, "double");

  for (const group of groupEntries.values()) {
    const observations = group.slice(0, 1_000).flatMap((entry) => typeof entry.value === "number" && Number.isFinite(entry.value)
      ? [{ entry, value: entry.value }]
      : []);
    const detections = detectEsqlChangePoints(observations.map(({ value }) => value));
    for (const detection of detections) {
      const observation = observations[detection.index];
      if (!observation) continue;
      observation.entry.row[parsed.typeColumn] = detection.type;
      observation.entry.row[parsed.pvalueColumn] = detection.pvalue;
    }
  }

  table.rows = entries.map(({ row }) => row);
  return table;
}

async function applyExpressionStage(
  engine: ElasticsearchEngine,
  table: EsqlTable,
  command: "EVAL" | "ROW",
  argument: string,
  params: unknown,
  state: ExpressionParseState,
  executionOptions: EsqlExecutionOptions,
): Promise<EsqlTable> {
  const expressions = splitTopLevel(argument, ",").map((item) => parseNamedExpression(item, params, state));
  if (expressions.length === 0) throw badRequest(`ES|QL ${command} requires at least one expression`);
  if (command === "ROW") {
    const row: Record<string, unknown> = {};
    const columns: EsqlColumn[] = [];
    for (const item of expressions) {
      validateRangeExpressionTypes(item.expression, columns);
      const originalType = inferredExpressionType(item.expression, columns);
      const expression = await resolveInferenceCalls(item.expression, state, executionOptions);
      const type = originalType === "dense_vector" ? originalType : inferredExpressionType(expression, columns);
      rememberEsqlVectorInferenceIds(item.name, expression, state);
      row[item.name] = evaluate(expression, row, evaluationOptions(state, columns));
      columns.push({ name: item.name, type });
      trackComputedTextField(item.name, expression, type, state);
    }
    return { columns, rows: [row] };
  }
  const hasScoredKnn = expressions.some((item) => expressionCalls(item.expression, "SCORE")
    .some((scoreCall) => scoreCall.args.length > 0 && esqlKnnCalls(scoreCall.args[0]!).length > 0));
  if (hasScoredKnn) state.knnScoresByCall = new Map();
  for (const item of expressions) {
    assertExpressionFields(item.expression, table.columns);
    const originalType = inferredExpressionType(item.expression, table.columns);
    const expression = await resolveInferenceCalls(item.expression, state, executionOptions);
    const scoreCalls = expressionCalls(expression, "SCORE");
    for (const scoreCall of scoreCalls) {
      const knnCalls = scoreCall.args.length > 0 ? esqlKnnCalls(scoreCall.args[0]!) : [];
      for (const call of knnCalls) {
        if (state.knnScoresByCall?.has(call)) continue;
        const result = await evaluateEsqlKnnCall(engine, table, call, state, executionOptions, 10);
        const scoresByRow = new WeakMap<Record<string, unknown>, number>();
        const scoreValues = result.allScores ?? result.scores;
        table.rows.forEach((row, rowIndex) => scoresByRow.set(row, scoreValues.get(rowIndex) ?? 0));
        state.knnScoresByCall?.set(call, scoresByRow);
      }
    }
    const type = originalType === "dense_vector" ? originalType : inferredExpressionType(expression, table.columns);
    rememberEsqlVectorInferenceIds(item.name, expression, state);
    const evaluation = evaluationOptions(state, table.columns);
    for (const row of table.rows) row[item.name] = evaluate(expression, row, evaluation);
    const existing = table.columns.find((column) => column.name === item.name);
    if (existing) existing.type = type;
    else table.columns.push({ name: item.name, type });
    trackComputedTextField(item.name, expression, type, state);
  }
  return table;
}

function stableEsqlValue(value: unknown): string {
  if (value === null || value === undefined) return "null";
  if (typeof value === "string") return `string:${JSON.stringify(value)}`;
  if (typeof value === "number") {
    if (Number.isNaN(value)) return "number:NaN";
    return `number:${Object.is(value, -0) ? "0" : String(value)}`;
  }
  if (typeof value === "boolean") return `boolean:${value}`;
  if (typeof value === "bigint") return `bigint:${value.toString()}`;
  if (value instanceof Date) return `date:${Number.isNaN(value.getTime()) ? "invalid" : value.toISOString()}`;
  if (Array.isArray(value)) return `array:[${value.map(stableEsqlValue).join(",")}]`;
  if (typeof value === "object") {
    const object = value as Record<string, unknown>;
    const entries = Object.keys(object).sort().map((key) => `${JSON.stringify(key)}:${stableEsqlValue(object[key])}`);
    return `object:{${entries.join(",")}}`;
  }
  return `${typeof value}:${String(value)}`;
}

function esqlEnrichType(mappingType: string | undefined, sample: unknown): string {
  if (mappingType) {
    if (["byte", "short", "integer", "long", "unsigned_long"].includes(mappingType)) return "long";
    if (["half_float", "float", "double", "scaled_float"].includes(mappingType)) return "double";
    if (mappingType === "boolean") return "boolean";
    if (["date", "date_nanos"].includes(mappingType)) return "datetime";
    if (mappingType === "ip") return "ip";
    if (mappingType === "geo_point") return "geo_point";
    if (mappingType === "geo_shape") return "geo_shape";
    if (mappingType === "point" || mappingType === "cartesian_point") return "cartesian_point";
    if (mappingType === "shape" || mappingType === "cartesian_shape") return "cartesian_shape";
    return "keyword";
  }
  if (typeof sample === "number") return Number.isInteger(sample) ? "long" : "double";
  if (typeof sample === "boolean") return "boolean";
  return "keyword";
}

function applyEnrichStage(engine: ElasticsearchEngine, table: EsqlTable, argument: string): EsqlTable {
  const stage = parseEnrichStage(argument);
  const policy = engine.getEnrichPolicy(stage.policy);
  if (!policy.execution) throw badRequest(`enrich policy [${stage.policy}] has not been executed`);
  const matchField = stage.matchField ?? policy.config.match_field;
  assertColumnExists(table.columns, matchField);
  const availableFields = policy.execution?.documents.flatMap((document) => Object.keys(document.enrich_values)) ?? policy.config.enrich_fields;
  const uniqueAvailableFields = [...new Set([...policy.config.enrich_fields, ...availableFields])];
  const requestedFields = stage.fields ?? policy.config.enrich_fields.map((field) => ({ source: field, target: field }));
  const expandedFields = requestedFields.flatMap(({ source, target }) => {
    if (!source.includes("*") && !source.includes("?")) return [{ source, target }];
    return uniqueAvailableFields.filter((field) => esqlFieldMatches(source, field)).map((field) => ({
      source: field,
      target: target === source ? field : target.replaceAll("*", field).replaceAll("?", field),
    }));
  });
  if (expandedFields.length === 0) throw badRequest(`ES|QL ENRICH policy [${stage.policy}] does not provide the requested fields`);
  for (const field of expandedFields) {
    if (!uniqueAvailableFields.includes(field.source)) {
      throw badRequest(`ES|QL ENRICH field [${field.source}] is not available in policy [${stage.policy}]`);
    }
  }
  const fieldTypes = engine.enrichPolicyFieldTypes(stage.policy);
  const sampleValues = new Map<string, unknown>();
  for (const row of table.rows) {
    const matches = engine.lookupEnrichPolicy(stage.policy, fieldValue(row, matchField));
    for (const field of expandedFields) {
      const values = matches.map((document) => document.enrich_values[field.source] ?? null);
      row[field.target] = values.length > 1 ? values : values[0] ?? null;
      if (!sampleValues.has(field.source)) sampleValues.set(field.source, values.find((value) => value !== null));
    }
  }
  for (const field of expandedFields) {
    const type = esqlEnrichType(fieldTypes[field.source], sampleValues.get(field.source));
    const column = table.columns.find((candidate) => candidate.name === field.target);
    if (column) column.type = type;
    else table.columns.push({ name: field.target, type });
  }
  return table;
}

function applyEsqlUriPartsStage(
  table: EsqlTable,
  argument: string,
  params: unknown,
  state: ExpressionParseState,
): { table: EsqlTable; warnings: string[] } {
  const stage = parseEsqlUriPartsStage(argument, params, state);
  assertExpressionFields(stage.expression, table.columns);
  const inputType = inferredExpressionType(stage.expression, table.columns);
  if (inputType !== "null" && inputType !== "keyword" && inputType !== "text") {
    throw badRequest(`Input for URI_PARTS must be of type [string] but is [${inputType}]`);
  }
  const options = evaluationOptions(state, table.columns);
  const warningDetails = new Set<string>();
  const recordWarning = (detail: string): void => {
    if (warningDetails.size < 20) warningDetails.add(detail);
  };
  for (const row of table.rows) {
    const input = evaluate(stage.expression, row, options);
    let parts: ReturnType<typeof parseEsqlUriParts> | undefined;
    if (input === null || input === undefined) {
      parts = undefined;
    } else if (Array.isArray(input)) {
      recordWarning("This command doesn't support multi-value input");
    } else if (typeof input !== "string") {
      recordWarning(`Input for URI_PARTS must be a string, found [${typeof input}]`);
    } else {
      try {
        parts = parseEsqlUriParts(input);
      } catch (error) {
        recordWarning(error instanceof Error ? error.message : String(error));
      }
    }

    for (const field of esqlUriPartFields) {
      assignFieldValue(row, `${stage.prefix}.${field.name}`, parts?.[field.name] ?? null);
    }
  }

  for (const field of esqlUriPartFields) {
    const name = `${stage.prefix}.${field.name}`;
    const column = table.columns.find((candidate) => candidate.name === name);
    if (column) column.type = field.type;
    else table.columns.push({ name, type: field.type });
    trackComputedTextField(name, stage.expression, field.type, state);
  }

  return { table, warnings: [...warningDetails] };
}

function applyEsqlRegisteredDomainStage(
  table: EsqlTable,
  argument: string,
  params: unknown,
  state: ExpressionParseState,
): { table: EsqlTable; warnings: string[] } {
  const stage = parseEsqlRegisteredDomainStage(argument, params, state);
  assertExpressionFields(stage.expression, table.columns);
  const inputType = inferredExpressionType(stage.expression, table.columns);
  if (inputType !== "null" && inputType !== "keyword" && inputType !== "text") {
    throw badRequest(`Input for REGISTERED_DOMAIN must be of type [string] but is [${inputType}]`);
  }

  const options = evaluationOptions(state, table.columns);
  const warningDetails = new Set<string>();
  const recordWarning = (detail: string): void => {
    if (warningDetails.size < 20) warningDetails.add(detail);
  };
  for (const row of table.rows) {
    const input = evaluate(stage.expression, row, options);
    let parts: ReturnType<typeof parseEsqlRegisteredDomain> | undefined;
    if (input === null || input === undefined) {
      parts = undefined;
    } else if (Array.isArray(input)) {
      recordWarning("This command doesn't support multi-value input");
    } else if (typeof input !== "string") {
      recordWarning(`Input for REGISTERED_DOMAIN must be a string, found [${typeof input}]`);
    } else {
      parts = parseEsqlRegisteredDomain(input) ?? undefined;
      if (!parts && input.trim() !== "") recordWarning(`Invalid domain [${input}]`);
    }

    for (const field of esqlRegisteredDomainFields) {
      assignFieldValue(row, `${stage.prefix}.${field.name}`, parts?.[field.name] ?? null);
    }
  }

  for (const field of esqlRegisteredDomainFields) {
    const name = `${stage.prefix}.${field.name}`;
    const column = table.columns.find((candidate) => candidate.name === name);
    if (column) column.type = field.type;
    else table.columns.push({ name, type: field.type });
    trackComputedTextField(name, stage.expression, field.type, state);
  }

  return { table, warnings: [...warningDetails] };
}

function applyEsqlIpLocationStage(
  engine: ElasticsearchEngine,
  table: EsqlTable,
  argument: string,
  params: unknown,
  state: ExpressionParseState,
): { table: EsqlTable; warnings: string[] } {
  const stage = parseEsqlIpLocationStage(argument, params, state);
  assertExpressionFields(stage.expression, table.columns);
  const inputType = inferredExpressionType(stage.expression, table.columns);
  if (inputType !== "null" && inputType !== "keyword" && inputType !== "text" && inputType !== "ip") {
    throw badRequest(`Input for IP_LOCATION must be of type [string] or [ip] but is [${inputType}]`);
  }

  let outputFields: ReturnType<typeof geoIpOutputFields>;
  try {
    outputFields = engine.getGeoIpLocationOutputFields(stage.databaseFile, stage.properties);
  } catch (error) {
    const reason = error instanceof Error ? error.message : String(error);
    if (reason.startsWith("unsupported database type")) {
      throw badRequest(`IP location database [${stage.databaseFile}] is not recognized. Use a bundled MaxMind/ipinfo filename (e.g. GeoLite2-City.mmdb, GeoIP2-City.mmdb, asn.mmdb) or register the file via the Manage IP Geolocation Database API.`);
    }
    throw badRequest(reason);
  }

  const options = evaluationOptions(state, table.columns);
  const warningDetails = new Set<string>();
  const recordWarning = (detail: string): void => {
    if (warningDetails.size < 20) warningDetails.add(detail);
  };
  for (const row of table.rows) {
    let input = evaluate(stage.expression, row, options);
    if (Array.isArray(input)) {
      if (input.length === 0) input = null;
      else if (stage.firstOnly) input = input[0];
      else if (input.length > 1) {
        recordWarning("This command doesn't support multi-value input");
        input = undefined;
      } else input = input[0];
    }

    let data: Record<string, unknown> | null | undefined;
    let databaseUnavailable = false;
    if (typeof input === "string") {
      try {
        data = engine.getGeoIpLocationData(stage.databaseFile, input, stage.properties);
        databaseUnavailable = data === undefined;
        if (databaseUnavailable) recordWarning(`IP location database [${stage.databaseFile}] is not available on this node`);
      } catch (error) {
        recordWarning(error instanceof Error ? error.message : String(error));
      }
    } else if (input !== null && input !== undefined) {
      recordWarning(`Input for IP_LOCATION must be a string or IP address, found [${typeof input}]`);
    }

    for (const field of outputFields) {
      const value = data?.[field.name] ?? (databaseUnavailable && field.type === "keyword"
        ? `_ip_location_database_unavailable_${stage.databaseFile}`
        : null);
      assignFieldValue(row, `${stage.prefix}.${field.name}`, value);
    }
  }

  for (const field of outputFields) {
    const name = `${stage.prefix}.${field.name}`;
    const column = table.columns.find((candidate) => candidate.name === name);
    if (column) column.type = field.type;
    else table.columns.push({ name, type: field.type });
    trackComputedTextField(name, stage.expression, field.type, state);
  }

  return { table, warnings: [...warningDetails] };
}

function applyEsqlUserAgentStage(
  engine: ElasticsearchEngine,
  table: EsqlTable,
  argument: string,
  params: unknown,
  state: ExpressionParseState,
): { table: EsqlTable; warnings: string[] } {
  const stage = parseEsqlUserAgentStage(argument, params, state);
  assertExpressionFields(stage.expression, table.columns);
  const inputType = inferredExpressionType(stage.expression, table.columns);
  if (inputType !== "null" && inputType !== "keyword" && inputType !== "text") {
    throw badRequest(`Input for USER_AGENT must be of type [string] but is [${inputType}]`);
  }
  const parser = engine.getUserAgentParser(stage.regexFile);
  if (!parser) throw badRequest(`USER_AGENT regex file [${stage.regexFile}] is not available on this node`);

  const options = evaluationOptions(state, table.columns);
  const warningDetails = new Set<string>();
  const recordWarning = (detail: string): void => {
    if (warningDetails.size < 20) warningDetails.add(detail);
  };
  for (const row of table.rows) {
    const input = evaluate(stage.expression, row, options);
    let details: ReturnType<typeof parser.parseUserAgentInfo> | undefined;
    if (input === null || input === undefined || (typeof input === "string" && input.trim() === "")) {
      details = undefined;
    } else if (Array.isArray(input)) {
      recordWarning("This command doesn't support multi-value input");
    } else if (typeof input !== "string") {
      recordWarning(`Input for USER_AGENT must be a string, found [${typeof input}]`);
    } else {
      details = parser.parseUserAgentInfo(input, stage.extractDeviceType);
    }

    for (const field of stage.outputFields) {
      assignFieldValue(row, `${stage.prefix}.${field.name}`, details?.[field.name] ?? null);
    }
  }

  for (const field of stage.outputFields) {
    const name = `${stage.prefix}.${field.name}`;
    const column = table.columns.find((candidate) => candidate.name === name);
    if (column) column.type = field.type;
    else table.columns.push({ name, type: field.type });
    trackComputedTextField(name, stage.expression, field.type, state);
  }

  return { table, warnings: [...warningDetails] };
}

interface AggregateProjection {
  name: string;
  expression: Expr;
  operation: string;
  argument?: Expr;
  filter?: Expr;
  type: string;
}

interface InlineStatsGroup {
  name: string;
  expression: Expr;
  type: string;
  categorize?: { field: Expr; options: EsqlCategorizeOptions };
}

function parseEsqlCategorizeGroup(
  expression: Extract<Expr, { kind: "call" }>,
  params: unknown,
  state: ExpressionParseState,
  columns: EsqlColumn[],
): { field: Expr; options: EsqlCategorizeOptions } {
  if (expression.args.length < 1 || expression.args.length > 2) {
    throw badRequest("ES|QL CATEGORIZE requires a string field and optional options");
  }
  const field = expression.args[0]!;
  const fieldType = inferredExpressionType(field, columns);
  if (!["keyword", "text", "null"].includes(fieldType)) {
    throw badRequest(`ES|QL CATEGORIZE requires a [keyword] or [text] field, found [${fieldType}]`);
  }

  let analyzer: string | undefined;
  let outputFormat: "regex" | "tokens" = "regex";
  let similarityThreshold = 70;
  const optionsExpression = expression.args[1];
  if (optionsExpression) {
    if (optionsExpression.kind !== "map" || !isConstantExpression(optionsExpression)) {
      throw badRequest("ES|QL CATEGORIZE options must be a constant map");
    }
    const allowed = new Set(["analyzer", "output_format", "similarity_threshold"]);
    for (const entry of optionsExpression.entries) {
      if (!allowed.has(entry.key)) throw badRequest(`ES|QL CATEGORIZE does not support option [${entry.key}]`);
      if (!isConstantExpression(entry.value)) throw badRequest(`ES|QL CATEGORIZE option [${entry.key}] must be constant`);
      const value = evaluate(entry.value, {}, evaluationOptions(state, columns));
      if (entry.key === "analyzer") {
        if (typeof value !== "string" || value.length === 0) {
          throw badRequest("ES|QL CATEGORIZE [analyzer] must be a non-empty keyword");
        }
        analyzer = value;
      } else if (entry.key === "output_format") {
        if (typeof value !== "string") throw badRequest("ES|QL CATEGORIZE [output_format] must be a keyword");
        const normalized = value.toLowerCase();
        if (normalized !== "regex" && normalized !== "tokens") {
          throw badRequest(`invalid output format [${value}], expecting one of [REGEX, TOKENS]`);
        }
        outputFormat = normalized;
      } else {
        if (typeof value !== "number" || !Number.isSafeInteger(value)) {
          throw badRequest("ES|QL CATEGORIZE [similarity_threshold] must be an integer");
        }
        if (value <= 0 || value > 100) {
          throw badRequest(`invalid similarity threshold [${value}], expecting a number between 1 and 100, inclusive`);
        }
        similarityThreshold = value;
      }
    }
  }

  return {
    field,
    options: {
      ...(analyzer === undefined ? {} : { analyzer }),
      outputFormat,
      similarityThreshold,
    },
  };
}

function parseStatsStage(
  table: EsqlTable,
  argument: string,
  params: unknown,
  state: ExpressionParseState,
  validateFields = true,
  maxRows = 1_000_000,
): EsqlTable {
  return parseInlineStatsStage(table, argument, params, state, validateFields, "stats", maxRows);
}

interface InlineStatsAggregate {
  expression: Extract<Expr, { kind: "call" }>;
  operation: string;
  argument?: Expr;
  weightArgument?: Expr;
  sortArgument?: Expr;
  bucket?: Expr;
  parameter?: number;
  limit?: number;
  order?: "asc" | "desc";
  sparkline?: EsqlSparklineSpec;
  type: string;
}

type EsqlSparklineInterval =
  | { kind: "fixed"; nanoseconds: bigint; origin?: bigint }
  | { kind: "calendar_day"; days: number }
  | { kind: "calendar_month"; months: number };

interface EsqlSparklineSpec {
  key: Expr;
  configurationKey: string;
  from: bigint;
  to: bigint;
  interval: EsqlSparklineInterval;
  firstBucket: bigint;
  lastBucket: bigint;
  inner: InlineStatsAggregate;
}

function sparklineCalendarMonth(value: bigint, timeZone: string): bigint {
  const milliseconds = Number(floorDivide(value, 1_000_000n));
  const date = new Date(milliseconds);
  if (!Number.isFinite(date.getTime())) throw badRequest("ES|QL SPARKLINE date range is outside the supported range");
  const parts = Object.fromEntries(dateTimePartsFormatter(timeZone).formatToParts(date).map((part) => [part.type, part.value]));
  const year = Number(parts.year);
  const month = Number(parts.month);
  return BigInt(year * 12 + month - 1);
}

function sparklineCalendarDay(value: bigint, timeZone: string): bigint {
  const milliseconds = Number(floorDivide(value, 1_000_000n));
  const date = new Date(milliseconds);
  if (!Number.isFinite(date.getTime())) throw badRequest("ES|QL SPARKLINE date range is outside the supported range");
  const parts = Object.fromEntries(dateTimePartsFormatter(timeZone).formatToParts(date).map((part) => [part.type, part.value]));
  const calendarDate = new Date(0);
  calendarDate.setUTCFullYear(Number(parts.year), Number(parts.month) - 1, Number(parts.day));
  calendarDate.setUTCHours(0, 0, 0, 0);
  return BigInt(Math.floor(calendarDate.getTime() / 86_400_000));
}

function sparklineBucketIndex(value: bigint, interval: EsqlSparklineInterval, timeZone: string): bigint {
  if (interval.kind === "calendar_month") {
    return floorDivide(sparklineCalendarMonth(value, timeZone), BigInt(interval.months));
  }
  if (interval.kind === "calendar_day") {
    const day = sparklineCalendarDay(value, timeZone);
    return floorDivide(day + BigInt(interval.days === 7 ? 3 : 0), BigInt(interval.days));
  }
  return floorDivide(value - (interval.origin ?? 0n), interval.nanoseconds);
}

function sparklineBucketBounds(
  from: bigint,
  to: bigint,
  interval: EsqlSparklineInterval,
  timeZone: string,
): { first: bigint; last: bigint } {
  return {
    first: sparklineBucketIndex(from, interval, timeZone),
    last: sparklineBucketIndex(to - 1n, interval, timeZone),
  };
}

function chooseSparklineInterval(from: bigint, to: bigint, targetBuckets: number, timeZone: string): {
  interval: EsqlSparklineInterval;
  firstBucket: bigint;
  lastBucket: bigint;
} {
  const millisecond = 1_000_000n;
  const second = 1_000_000_000n;
  const minute = 60n * second;
  const hour = 60n * minute;
  const candidates: EsqlSparklineInterval[] = [
    ...[1, 10, 100].map((value) => ({ kind: "fixed" as const, nanoseconds: BigInt(value) * millisecond })),
    ...[1, 5, 10, 30].map((value) => ({ kind: "fixed" as const, nanoseconds: BigInt(value) * second })),
    ...[1, 5, 10, 30].map((value) => ({ kind: "fixed" as const, nanoseconds: BigInt(value) * minute })),
    ...[1, 3, 12].map((value) => ({ kind: "fixed" as const, nanoseconds: BigInt(value) * hour })),
    { kind: "calendar_day", days: 1 },
    { kind: "calendar_day", days: 7 },
    ...[1, 3, 6, 12].map((months) => ({ kind: "calendar_month" as const, months })),
  ];
  const target = BigInt(targetBuckets);
  for (const interval of candidates) {
    const { first, last } = sparklineBucketBounds(from, to, interval, timeZone);
    if (last - first + 1n <= target) return { interval, firstBucket: first, lastBucket: last };
  }

  const span = to - from;
  const interval: EsqlSparklineInterval = {
    kind: "fixed",
    nanoseconds: (span + target - 1n) / target,
    origin: from,
  };
  const { first, last } = sparklineBucketBounds(from, to, interval, timeZone);
  return { interval, firstBucket: first, lastBucket: last };
}

interface InlineStatsMetric {
  name: string;
  expression: Expr;
  filter?: Expr;
  aggregates: InlineStatsAggregate[];
  type: string;
}

function aggregateEsqlHistogramCount(
  aggregate: InlineStatsAggregate,
  rows: Array<Record<string, unknown>>,
  groups: Array<{ expression: Expr }>,
  keys: unknown[],
  options: ExpressionEvaluationOptions,
  columns: EsqlColumn[],
): number | null {
  if (!aggregate.argument) return rows.length;
  const fieldType = inferredExpressionType(aggregate.argument, columns);
  if (!aggregate.bucket) {
    return Math.trunc(rows.reduce((total, row) => total + esqlHistogramCount(evaluate(aggregate.argument!, row, options), fieldType), 0));
  }
  const bucketPosition = groups.findIndex((group) => group.expression === aggregate.bucket);
  let lowerRank = 0;
  let upperRank = 0;
  let foundRange = false;
  for (const row of rows) {
    const bucketValue = bucketPosition >= 0 ? keys[bucketPosition] : evaluate(aggregate.bucket, row, options);
    const ranges = (Array.isArray(bucketValue) ? bucketValue : [bucketValue])
      .map((value) => rangeValue(value, "double_range"))
      .filter((range): range is EsqlRangeValue => range !== null);
    if (ranges.length === 0) continue;
    foundRange = true;
    const histogramValue = evaluate(aggregate.argument, row, options);
    for (const range of ranges) {
      const ranks = histogramRangeRanks(histogramValue, fieldType, range);
      lowerRank += ranks.lower;
      upperRank += ranks.upper;
    }
  }
  if (!foundRange) return null;
  return Math.max(0, Math.round(upperRank) - Math.round(lowerRank));
}

function inlineStatsMetricType(expression: Expr, columns: EsqlColumn[], aggregates: Map<Expr, InlineStatsAggregate>): string {
  const aggregate = aggregates.get(expression);
  if (aggregate) return aggregate.type;
  if (expression.kind === "case") {
    return expression.branches.length > 0
      ? inlineStatsMetricType(expression.branches[0]!.then, columns, aggregates)
      : expression.otherwise ? inlineStatsMetricType(expression.otherwise, columns, aggregates) : "null";
  }
  if (expression.kind === "call") {
    const name = expression.name.toUpperCase();
    if (["ROUND", "ROUND_TO", "ABS", "ACOS", "ACOSH", "ASIN", "ASINH", "ATAN", "ATAN2", "ATANH", "CBRT", "CEIL", "CEILING", "COS", "COSH", "E", "EXP", "FLOOR", "HYPOT", "LOG", "LOG10", "PI", "POWER", "ROUND", "SCALB", "SIGNUM", "SIN", "SINH", "SQRT", "TAU", "TAN", "TANH", "TRUNC"].includes(name)) return "double";
    if (["TO_INTEGER", "TO_LONG"].includes(name)) return "long";
    if (["COALESCE", "IFNULL"].includes(name) && expression.args.length > 0) {
      return inlineStatsMetricType(expression.args[0]!, columns, aggregates);
    }
  }
  return inferredExpressionType(expression, columns);
}

function expressionCalls(expression: Expr, functionName: string, result: Array<Extract<Expr, { kind: "call" }>> = []): Array<Extract<Expr, { kind: "call" }>> {
  if (expression.kind === "call") {
    if (expression.name.toUpperCase() === functionName) result.push(expression);
    expression.args.forEach((argument) => expressionCalls(argument, functionName, result));
  } else if (expression.kind === "list" || expression.kind === "tuple") {
    expression.values.forEach((value) => expressionCalls(value, functionName, result));
  } else if (expression.kind === "map") {
    expression.entries.forEach((entry) => expressionCalls(entry.value, functionName, result));
  } else if (expression.kind === "unary" || expression.kind === "cast" || expression.kind === "is_null") {
    expressionCalls(expression.value, functionName, result);
  } else if (expression.kind === "binary") {
    expressionCalls(expression.left, functionName, result);
    expressionCalls(expression.right, functionName, result);
  } else if (expression.kind === "between") {
    expressionCalls(expression.value, functionName, result);
    expressionCalls(expression.lower, functionName, result);
    expressionCalls(expression.upper, functionName, result);
  } else if (expression.kind === "case") {
    for (const branch of expression.branches) {
      expressionCalls(branch.when, functionName, result);
      expressionCalls(branch.then, functionName, result);
    }
    if (expression.otherwise) expressionCalls(expression.otherwise, functionName, result);
  }
  return result;
}

function esqlExpressionKey(expression: Expr): string {
  return JSON.stringify(expression, (_key, value: unknown) => typeof value === "bigint" ? { __esqlBigInt: value.toString() } : value);
}

function resolveHistogramCountBuckets(expression: Expr, groups: Array<{ name: string; expression: Expr }>): Expr {
  if (expression.kind === "call") {
    const args = expression.args.map((argument) => resolveHistogramCountBuckets(argument, groups));
    if (expression.name.toUpperCase() === "COUNT" && args[1]) {
      const bucketArgument = args[1];
      const matchingGroup = groups.find((group) => bucketArgument.kind === "field" && group.name === bucketArgument.name)
        ?? groups.find((group) => esqlExpressionKey(group.expression) === esqlExpressionKey(bucketArgument));
      if (matchingGroup) args[1] = matchingGroup.expression;
    }
    return { ...expression, args };
  }
  if (expression.kind === "list" || expression.kind === "tuple") {
    return { ...expression, values: expression.values.map((value) => resolveHistogramCountBuckets(value, groups)) };
  }
  if (expression.kind === "map") {
    return { ...expression, entries: expression.entries.map((entry) => ({ ...entry, value: resolveHistogramCountBuckets(entry.value, groups) })) };
  }
  if (expression.kind === "unary" || expression.kind === "cast" || expression.kind === "is_null") {
    return { ...expression, value: resolveHistogramCountBuckets(expression.value, groups) };
  }
  if (expression.kind === "binary") {
    return {
      ...expression,
      left: resolveHistogramCountBuckets(expression.left, groups),
      right: resolveHistogramCountBuckets(expression.right, groups),
    };
  }
  if (expression.kind === "between") {
    return {
      ...expression,
      value: resolveHistogramCountBuckets(expression.value, groups),
      lower: resolveHistogramCountBuckets(expression.lower, groups),
      upper: resolveHistogramCountBuckets(expression.upper, groups),
    };
  }
  if (expression.kind === "case") {
    return {
      ...expression,
      branches: expression.branches.map((branch) => ({
        when: resolveHistogramCountBuckets(branch.when, groups),
        then: resolveHistogramCountBuckets(branch.then, groups),
      })),
      ...(expression.otherwise ? { otherwise: resolveHistogramCountBuckets(expression.otherwise, groups) } : {}),
    };
  }
  return expression;
}

const esqlCategorizeGroupKeyBrand = Symbol("esql_categorize_group_key");

interface EsqlCategorizeGroupKey {
  [esqlCategorizeGroupKeyBrand]: number | null;
}

function esqlCategorizeGroupKey(categoryId: number | null): EsqlCategorizeGroupKey {
  return { [esqlCategorizeGroupKeyBrand]: categoryId };
}

function isEsqlCategorizeGroupKey(value: unknown): value is EsqlCategorizeGroupKey {
  return value !== null && typeof value === "object" && esqlCategorizeGroupKeyBrand in value;
}

function esqlGroupKey(values: unknown[]): string {
  if (values.every((value) => typeof value === "string" || typeof value === "number")) return JSON.stringify(values);
  return JSON.stringify(values.map((value) => isEsqlCategorizeGroupKey(value)
    ? { __esqlCategorizeGroupKey: value[esqlCategorizeGroupKeyBrand] }
    : value === undefined ? { __undefined: true } : value), (_key, value: unknown) =>
    typeof value === "bigint" ? { __esqlBigInt: value.toString() } : value);
}

function numericMedian(values: number[]): number | null {
  if (values.length === 0) return null;
  const sorted = [...values].sort((left, right) => left - right);
  const middle = Math.floor(sorted.length / 2);
  return sorted.length % 2 === 0 ? (sorted[middle - 1]! + sorted[middle]!) / 2 : sorted[middle]!;
}

function populationVariance(values: number[]): number | null {
  if (values.length === 0) return null;
  let mean = 0;
  let sumSquaredDeltas = 0;
  for (let position = 0; position < values.length; position += 1) {
    const value = values[position]!;
    const delta = value - mean;
    mean += delta / (position + 1);
    sumSquaredDeltas += delta * (value - mean);
  }
  const variance = Math.max(0, sumSquaredDeltas / values.length);
  return Number.isFinite(variance) ? variance : null;
}

function aggregateSparklineBucket(
  aggregate: InlineStatsAggregate,
  rows: Array<Record<string, unknown>>,
  options: ExpressionEvaluationOptions,
  columns: EsqlColumn[],
): number | null {
  if (rows.length === 0) return 0;
  const rawValues = aggregate.operation === "COUNT" && aggregate.argument?.kind === "star"
    ? rows.map(() => 1)
    : rows.map((row) => aggregate.argument ? evaluate(aggregate.argument, row, options) : 1)
      .filter((value) => value !== null && value !== undefined);
  const values = rawValues.flatMap((value) => Array.isArray(value) ? value.flat(Infinity) : [value])
    .filter((value) => value !== null && value !== undefined);
  const numeric = values.map(Number).filter(Number.isFinite);
  if (aggregate.operation === "COUNT") return values.length;
  if (aggregate.operation === "COUNT_DISTINCT") return new Set(values.map(stableEsqlValue)).size;
  if (aggregate.operation === "SUM") return numeric.length > 0 ? numeric.reduce((sum, value) => sum + value, 0) : null;
  if (aggregate.operation === "AVG") return numeric.length > 0 ? numeric.reduce((sum, value) => sum + value, 0) / numeric.length : null;
  if (aggregate.operation === "MIN") return numeric.length > 0 ? numeric.reduce((left, right) => Math.min(left, right)) : null;
  if (aggregate.operation === "MAX") return numeric.length > 0 ? numeric.reduce((left, right) => Math.max(left, right)) : null;
  if (aggregate.operation === "MEDIAN") return numericMedian(numeric);
  if (aggregate.operation === "MEDIAN_ABSOLUTE_DEVIATION") {
    const median = numericMedian(numeric);
    return median === null ? null : numericMedian(numeric.map((value) => Math.abs(value - median)));
  }
  if (aggregate.operation === "VARIANCE" || aggregate.operation === "STD_DEV") {
    const variance = populationVariance(numeric);
    return variance === null ? null : aggregate.operation === "STD_DEV" ? Math.sqrt(variance) : variance;
  }
  if (aggregate.operation === "PERCENTILE") {
    numeric.sort((left, right) => left - right);
    if (numeric.length === 0 || aggregate.parameter === undefined) return null;
    const centroids: EsqlHistogramCentroid[] = [];
    for (const mean of numeric) {
      const previous = centroids.at(-1);
      if (previous?.mean === mean) previous.count += 1;
      else centroids.push({ mean, count: 1 });
    }
    return tdigestQuantile(aggregate.parameter, centroids, numeric[0]!, numeric.at(-1)!);
  }
  if (aggregate.operation === "WEIGHTED_AVG") {
    let totalWeight = 0;
    let weightedTotal = 0;
    for (const row of rows) {
      const rawValue = aggregate.argument ? evaluate(aggregate.argument, row, options) : null;
      const rawWeight = aggregate.weightArgument ? evaluate(aggregate.weightArgument, row, options) : null;
      if (rawValue === null || rawValue === undefined || rawWeight === null || rawWeight === undefined) continue;
      const value = Number(rawValue);
      const weight = Number(rawWeight);
      if (!Number.isFinite(value) || !Number.isFinite(weight)) continue;
      weightedTotal += value * weight;
      totalWeight += weight;
    }
    const average = totalWeight === 0 ? null : weightedTotal / totalWeight;
    return average !== null && Number.isFinite(average) ? average : null;
  }
  if (["EARLIEST", "FIRST", "LAST", "LATEST"].includes(aggregate.operation)) {
    const sortFieldType = aggregate.sortArgument
      ? inferredExpressionType(aggregate.sortArgument, columns)
      : "keyword";
    let selected: { sortValue: unknown; outputValue: number } | undefined;
    for (const row of rows) {
      const rawOutput = aggregate.argument ? evaluate(aggregate.argument, row, options) : null;
      const present = Array.isArray(rawOutput) ? rawOutput.flat(Infinity) : [rawOutput];
      const output = present.map(Number).find(Number.isFinite);
      if (output === undefined) continue;
      const rawSort = aggregate.sortArgument ? evaluate(aggregate.sortArgument, row, options) : null;
      const sortValues = (Array.isArray(rawSort) ? rawSort.flat(Infinity) : [rawSort])
        .filter((value) => value !== null && value !== undefined);
      const sortValue = sortValues.length === 0 ? null : sortValues.reduce((left, right) =>
        compareEsqlSortValues(left, right, sortFieldType) <= 0 ? left : right);
      const comparison = selected ? compareEsqlSortValues(sortValue, selected.sortValue, sortFieldType) : 0;
      const first = aggregate.operation === "FIRST" || aggregate.operation === "EARLIEST";
      if (!selected || (first ? comparison < 0 : comparison >= 0)) selected = { sortValue, outputValue: output };
    }
    return selected?.outputValue ?? null;
  }
  return null;
}

export interface EsqlCentroidTerm {
  dimension: 0 | 1 | 2;
  x: number;
  y: number;
  weight: number;
}

function esqlLineCentroidTerms(points: GeoPoint[]): EsqlCentroidTerm[] {
  const terms: EsqlCentroidTerm[] = [];
  for (let position = 0; position < points.length - 1; position += 1) {
    const left = points[position]!;
    const right = points[position + 1]!;
    const weight = Math.hypot(left.lon - right.lon, left.lat - right.lat);
    if (weight === 0) terms.push({ dimension: 0, x: left.lon, y: left.lat, weight: 1 });
    else terms.push({ dimension: 1, x: (left.lon + right.lon) / 2, y: (left.lat + right.lat) / 2, weight });
  }
  return terms;
}

function esqlRingCentroidTerm(points: GeoPoint[], hole: boolean): EsqlCentroidTerm | null {
  if (points.length < 4) return null;
  let twiceArea = 0;
  let sumX = 0;
  let sumY = 0;
  for (let position = 0; position < points.length - 1; position += 1) {
    const left = points[position]!;
    const right = points[position + 1]!;
    const cross = left.lon * right.lat - right.lon * left.lat;
    twiceArea += cross;
    sumX += cross * (left.lon + right.lon);
    sumY += cross * (left.lat + right.lat);
  }
  if (twiceArea === 0) return null;
  const x = sumX / (3 * twiceArea);
  const y = sumY / (3 * twiceArea);
  const area = Math.abs(twiceArea / 2) * (hole ? -1 : 1);
  return Number.isFinite(x) && Number.isFinite(y) ? { dimension: 2, x, y, weight: area } : null;
}

function esqlPolygonCentroidTerms(rings: GeoPoint[][]): EsqlCentroidTerm[] {
  const ringTerms = rings.flatMap((ring, index) => {
    const term = esqlRingCentroidTerm(ring, index > 0);
    return term ? [term] : [];
  });
  if (ringTerms.reduce((total, term) => total + term.weight, 0) === 0) {
    return esqlLineCentroidTerms(rings[0] ?? []);
  }
  return ringTerms;
}

function esqlShapeCentroidTerms(geometry: GeoShapeGeometry): EsqlCentroidTerm[] {
  switch (geometry.type) {
    case "Point": return geometry.coordinates
      ? [{ dimension: 0, x: geometry.coordinates.lon, y: geometry.coordinates.lat, weight: 1 }]
      : [];
    case "MultiPoint": return geometry.coordinates.map((point) => ({ dimension: 0, x: point.lon, y: point.lat, weight: 1 }));
    case "LineString": return esqlLineCentroidTerms(geometry.coordinates);
    case "MultiLineString": return geometry.coordinates.flatMap(esqlLineCentroidTerms);
    case "Polygon": return esqlPolygonCentroidTerms(geometry.coordinates);
    case "MultiPolygon": return geometry.coordinates.flatMap(esqlPolygonCentroidTerms);
    case "GeometryCollection": return geometry.geometries.flatMap(esqlShapeCentroidTerms);
  }
}

export function esqlShapeCentroidTerm(geometry: GeoShapeGeometry, cartesian: boolean): EsqlCentroidTerm | null {
  const terms = esqlShapeCentroidTerms(geometry);
  if (terms.length === 0) return null;
  const dimension = Math.max(...terms.map((term) => term.dimension)) as EsqlCentroidTerm["dimension"];
  const selected = terms.filter((term) => term.dimension === dimension);
  const weight = selected.reduce((total, term) => total + term.weight, 0);
  if (weight <= 0) return null;
  const x = selected.reduce((total, term) => total + term.x * term.weight, 0) / weight;
  const y = selected.reduce((total, term) => total + term.y * term.weight, 0) / weight;
  return Number.isFinite(x) && Number.isFinite(y) ? {
    dimension,
    x: esqlSpatialCoordinate(x, cartesian, true),
    y: esqlSpatialCoordinate(y, cartesian, false),
    weight,
  } : null;
}

function esqlSpatialAggregate(
  operation: "ST_CENTROID_AGG" | "ST_EXTENT_AGG",
  argument: Expr,
  rows: Array<Record<string, unknown>>,
  options: ExpressionEvaluationOptions,
  columns: EsqlColumn[],
): Record<string, unknown> | null {
  if (rows.length === 0) return null;
  const fieldType = inferredExpressionType(argument, columns);
  const cartesian = fieldType.startsWith("cartesian_");
  const pointField = fieldType === "geo_point" || fieldType === "cartesian_point";
  if (operation === "ST_CENTROID_AGG") {
    const terms = rows.flatMap((row) => {
      const value = evaluate(argument, row, options);
      if (value === null || value === undefined) return [];
      if (pointField) {
        const points = cartesian ? esqlCartesianPoints(value)
          : parseGeoPoints(value, { ignoreMalformed: true }).map((point) => esqlQuantizeSpatialPoint(point, false));
        return points.map((point) => ({
          dimension: 0 as const,
          x: point.lon,
          y: point.lat,
          weight: 1,
        }));
      }
      try {
        const term = esqlShapeCentroidTerm(cartesian ? parseCartesianShape(value) : parseGeoShape(value), cartesian);
        return term ? [term] : [];
      } catch {
        return [];
      }
    });
    if (terms.length === 0) return null;
    const dimension = Math.max(...terms.map((term) => term.dimension));
    const selected = terms.filter((term) => term.dimension === dimension);
    const totalWeight = selected.reduce((total, term) => total + term.weight, 0);
    if (totalWeight <= 0) return null;
    const x = selected.reduce((total, term) => total + term.x * term.weight, 0) / totalWeight;
    const y = selected.reduce((total, term) => total + term.y * term.weight, 0) / totalWeight;
    return Number.isFinite(x) && Number.isFinite(y) ? cartesian ? { x, y } : { lon: x, lat: y } : null;
  }

  const points = rows.flatMap((row) => {
    const value = evaluate(argument, row, options);
    if (value === null || value === undefined) return [];
    if (pointField) return cartesian ? esqlCartesianPoints(value) : parseGeoPoints(value, { ignoreMalformed: true });
    try {
      return esqlGeometryPoints(cartesian ? parseCartesianShape(value) : parseGeoShape(value));
    } catch {
      return [];
    }
  });
  const bounds = esqlBoundsForPoints(points, !cartesian, cartesian);
  return bounds ? esqlSpatialEnvelope(bounds) : null;
}

function evaluateSparkline(
  spec: EsqlSparklineSpec,
  rows: Array<Record<string, unknown>>,
  options: ExpressionEvaluationOptions,
  columns: EsqlColumn[],
): Array<number | null> {
  const timeZone = options.timeZone ?? "UTC";
  const bucketRows = new Map<bigint, Set<Record<string, unknown>>>();
  for (let bucket = spec.firstBucket; bucket <= spec.lastBucket; bucket += 1n) bucketRows.set(bucket, new Set());
  for (const row of rows) {
    const rawKey = evaluate(spec.key, row, options);
    const keyValues = Array.isArray(rawKey) ? rawKey.flat(Infinity) : [rawKey];
    const rowBuckets = new Set<bigint>();
    for (const keyValue of keyValues) {
      const timestamp = epochNanoseconds(keyValue, timeZone);
      if (timestamp === null || timestamp < spec.from || timestamp >= spec.to) continue;
      const bucket = sparklineBucketIndex(timestamp, spec.interval, timeZone);
      if (bucketRows.has(bucket)) rowBuckets.add(bucket);
    }
    for (const bucket of rowBuckets) bucketRows.get(bucket)!.add(row);
  }
  const values: Array<number | null> = [];
  for (let bucket = spec.firstBucket; bucket <= spec.lastBucket; bucket += 1n) {
    const entries = [...(bucketRows.get(bucket) ?? [])];
    values.push(entries.length === 0 ? 0 : aggregateSparklineBucket(spec.inner, entries, options, columns));
  }
  return values;
}

function compareBucketKeyValues(left: unknown, right: unknown, spec: EsqlBucketSpec, timeZone: string): number {
  if (spec.fieldType === "date" || spec.fieldType === "date_nanos") {
    const leftDate = epochNanoseconds(left, timeZone);
    const rightDate = epochNanoseconds(right, timeZone);
    if (leftDate !== null && rightDate !== null) return leftDate < rightDate ? -1 : leftDate > rightDate ? 1 : 0;
  }
  const leftNumber = Number(left);
  const rightNumber = Number(right);
  return leftNumber < rightNumber ? -1 : leftNumber > rightNumber ? 1 : 0;
}

function parseInlineStatsStage(
  table: EsqlTable,
  argument: string,
  params: unknown,
  state: ExpressionParseState,
  validateFields = true,
  outputMode: "inline" | "stats" = "inline",
  maxRows = 1_000_000,
): EsqlTable {
  const byPosition = findTopLevelKeyword(argument, "BY");
  const metricText = (byPosition < 0 ? argument : argument.slice(0, byPosition)).trim();
  const groupText = byPosition < 0 ? "" : argument.slice(byPosition + 2).trim();
  const groups: InlineStatsGroup[] = groupText ? splitTopLevel(groupText, ",").map((part) => {
    const named = parseNamedExpression(part, params, state);
    const expression = named.expression;
    if (expressionCalls(expression, "WITHOUT").length > 0) {
      throw badRequest("ES|QL WITHOUT is only supported in time-series queries (i.e. TS | ...) at the moment");
    }
    if (validateFields) assertExpressionFields(expression, table.columns);
    return {
      expression,
      name: named.name,
      type: expression.kind === "call" && expression.name.toUpperCase() === "CATEGORIZE"
        ? "keyword"
        : inferredExpressionType(expression, table.columns),
    };
  }) : [];
  const categorizeCalls = groups.flatMap((group) => expressionCalls(group.expression, "CATEGORIZE"));
  if (categorizeCalls.length > 0) {
    if (outputMode === "inline") {
      throw badRequest("ES|QL CATEGORIZE is not yet supported with INLINE STATS");
    }
    if (categorizeCalls.length > 1) throw badRequest("ES|QL CATEGORIZE can only be used once in STATS BY");
    const categorizeGroup = groups[0];
    if (!categorizeGroup || categorizeGroup.expression !== categorizeCalls[0]) {
      throw badRequest("ES|QL CATEGORIZE must be the first STATS grouping expression and cannot be nested");
    }
    categorizeGroup.categorize = parseEsqlCategorizeGroup(categorizeCalls[0]!, params, state, table.columns);
  }
  const bucketSpecs = new Map<Expr, EsqlBucketSpec>();
  let emptyBucketPosition = -1;
  let emptyBucketSpec: EsqlBucketSpec | undefined;
  let emptyBucketCount = 0;
  for (let position = 0; position < groups.length; position += 1) {
    const group = groups[position]!;
    const bucketCalls = expressionCalls(group.expression, "BUCKET");
    for (const bucketCall of bucketCalls) {
      if (group.expression !== bucketCall) throw badRequest("ES|QL BUCKET must be a direct STATS grouping expression");
      const includeEmpty = bucketCall.args.length === 5
        ? bucketOptions(bucketCall.args[4], evaluationOptions(state, table.columns))
        : false;
      if (includeEmpty) {
        if (outputMode !== "stats") throw badRequest("ES|QL BUCKET [include_empty_buckets] is only supported in STATS BY");
        emptyBucketCount += 1;
        if (emptyBucketCount > 1) throw badRequest("ES|QL STATS supports one BUCKET with [include_empty_buckets]");
        emptyBucketPosition = position;
      }
      if (table.columns.length > 0) {
        const spec = buildEsqlBucketSpec(bucketCall, table.columns, evaluationOptions(state, table.columns));
        bucketSpecs.set(bucketCall, spec);
        if (includeEmpty) emptyBucketSpec = spec;
      }
    }
  }
  const supportedAggregates = new Set([
    "ABSENT", "AVG", "COUNT", "COUNT_DISTINCT", "EARLIEST", "FIRST", "LAST", "LATEST", "MAX", "MEDIAN",
    "MEDIAN_ABSOLUTE_DEVIATION", "MIN", "PERCENTILE", "PRESENT", "SAMPLE", "STD_DEV", "SUM", "TOP", "VALUES",
    "ST_CENTROID_AGG", "ST_EXTENT_AGG", "VARIANCE", "WEIGHTED_AVG",
  ]);
  const metrics: InlineStatsMetric[] = splitTopLevel(metricText, ",").map((part) => {
    const wherePosition = findTopLevelKeyword(part, "WHERE");
    const projectionText = (wherePosition < 0 ? part : part.slice(0, wherePosition)).trim();
    const filterText = wherePosition < 0 ? "" : part.slice(wherePosition + "WHERE".length).trim();
    if (!projectionText) throw badRequest("ES|QL INLINE STATS requires an aggregate expression");
    if (wherePosition >= 0 && !filterText) throw badRequest("ES|QL INLINE STATS aggregate WHERE requires a condition");
    const parsedNamed = parseNamedExpression(projectionText, params, state);
    const named = { ...parsedNamed, expression: resolveHistogramCountBuckets(parsedNamed.expression, groups) };
    if (expressionCalls(named.expression, "CATEGORIZE").length > 0) {
      throw badRequest("ES|QL CATEGORIZE cannot be used within STATS aggregate expressions");
    }
    const filter = filterText ? parseExpression(filterText, params, state) : undefined;
    if (filter && expressionCalls(filter, "CATEGORIZE").length > 0) {
      throw badRequest("ES|QL CATEGORIZE cannot be used within STATS aggregate filters");
    }
    if (validateFields) {
      assertExpressionFields(named.expression, table.columns);
      if (filter) assertExpressionFields(filter, table.columns);
    }
    const aggregates: InlineStatsAggregate[] = [];
    const visit = (expression: Expr, insideAggregate = false): void => {
      if (expression.kind === "call") {
        const operation = expression.name.toUpperCase();
        if (operation === "BUCKET") throw badRequest("ES|QL BUCKET can only be used in STATS BY");
        if (operation === "SPARKLINE") {
          if (insideAggregate) throw badRequest("ES|QL SPARKLINE does not allow nested aggregate functions");
          if (expression.args.length !== 5) {
            throw badRequest("ES|QL aggregate [SPARKLINE] requires an aggregation, date key, bucket count, start, and end");
          }
          const innerExpression = expression.args[0]!;
          if (innerExpression.kind !== "call" || !supportedAggregates.has(innerExpression.name.toUpperCase())) {
            throw badRequest("ES|QL aggregate [SPARKLINE] requires a supported aggregation as its first argument");
          }
          const previousAggregateCount = aggregates.length;
          visit(innerExpression);
          const inner = aggregates.pop();
          if (!inner || aggregates.length !== previousAggregateCount) {
            throw badRequest("ES|QL aggregate [SPARKLINE] requires one aggregation as its first argument");
          }

          const keyExpression = expression.args[1]!;
          const bucketCountExpression = expression.args[2]!;
          const fromExpression = expression.args[3]!;
          const toExpression = expression.args[4]!;
          for (const child of [keyExpression, bucketCountExpression, fromExpression, toExpression]) visit(child, true);
          const keyType = inferredExpressionType(keyExpression, table.columns);
          if (validateFields && !["date", "date_nanos"].includes(keyType)) {
            throw badRequest("ES|QL aggregate [SPARKLINE] requires a [date] key");
          }
          const sparklineAggregations = new Set([
            "AVG", "COUNT", "COUNT_DISTINCT", "EARLIEST", "FIRST", "LAST", "LATEST", "MAX", "MEDIAN",
            "MEDIAN_ABSOLUTE_DEVIATION", "MIN", "PERCENTILE", "STD_DEV", "SUM", "VARIANCE", "WEIGHTED_AVG",
          ]);
          if (validateFields && (!sparklineAggregations.has(inner.operation) || !["double", "integer", "long"].includes(inner.type))) {
            throw badRequest("ES|QL aggregate [SPARKLINE] requires a numeric aggregation");
          }
          if (!isConstantExpression(bucketCountExpression)) {
            throw badRequest("ES|QL aggregate [SPARKLINE] bucket count must be constant");
          }
          const bucketCountValue = evaluate(bucketCountExpression, {}, evaluationOptions(state, table.columns));
          if (typeof bucketCountValue !== "number" || !Number.isSafeInteger(bucketCountValue) || bucketCountValue <= 0) {
            throw badRequest("ES|QL aggregate [SPARKLINE] bucket count must be a positive integer");
          }
          if (bucketCountValue > 100) {
            throw badRequest("The buckets argument of SPARKLINE must not exceed 100");
          }
          if (!isSparklineTimeExpression(fromExpression) || !isSparklineTimeExpression(toExpression)) {
            throw badRequest("ES|QL aggregate [SPARKLINE] start and end values must be date expressions or constants");
          }
          const boundTypes = [inferredExpressionType(fromExpression, table.columns), inferredExpressionType(toExpression, table.columns)];
          if (boundTypes.some((type) => !["date", "date_nanos", "keyword", "text"].includes(type))) {
            throw badRequest("ES|QL aggregate [SPARKLINE] start and end values must be dates or strings");
          }
          const boundsOptions = evaluationOptions(state, table.columns);
          const fromValue = evaluate(fromExpression, {}, boundsOptions);
          const toValue = evaluate(toExpression, {}, boundsOptions);
          const timeZone = state.timeZone ?? "UTC";
          const from = epochNanoseconds(fromValue, timeZone);
          const to = epochNanoseconds(toValue, timeZone);
          if (from === null || to === null) {
            throw badRequest("ES|QL aggregate [SPARKLINE] start and end values must be valid dates");
          }
          if (from >= to) throw badRequest("ES|QL aggregate [SPARKLINE] start must be earlier than its end");
          const interval = chooseSparklineInterval(from, to, bucketCountValue, timeZone);
          aggregates.push({
            expression,
            operation,
            sparkline: {
              key: keyExpression,
              configurationKey: JSON.stringify([
                esqlExpressionKey(keyExpression),
                bucketCountValue,
                esqlExpressionKey(fromExpression),
                esqlExpressionKey(toExpression),
              ]),
              from,
              to,
              interval: interval.interval,
              firstBucket: interval.firstBucket,
              lastBucket: interval.lastBucket,
              inner,
            },
            type: inner.type,
          });
          return;
        }
        if (supportedAggregates.has(operation)) {
          if (insideAggregate) throw badRequest("ES|QL INLINE STATS does not allow nested aggregate functions");
          const sortExpression = operation === "TOP" ? expression.args[0]
            : operation === "FIRST" || operation === "LAST" ? expression.args[1]
              : operation === "EARLIEST" || operation === "LATEST" ? { kind: "field", name: "@timestamp" } as Expr
                : undefined;
          const outputExpression = operation === "TOP" ? expression.args[3] : undefined;
          const valueExpression = outputExpression ?? expression.args[0];
          if (operation !== "COUNT" && (!valueExpression || valueExpression.kind === "star")) {
            throw badRequest(`ES|QL aggregate [${operation}] requires a field`);
          }
          const weightExpression = operation === "WEIGHTED_AVG" ? expression.args[1] : undefined;
          const limitExpression = operation === "SAMPLE" || operation === "TOP" ? expression.args[1] : undefined;
          const orderExpression = operation === "TOP" ? expression.args[2] : undefined;
          const percentileExpression = operation === "PERCENTILE" ? expression.args[1] : undefined;
          if (operation === "PERCENTILE" && !percentileExpression) {
            throw badRequest("ES|QL aggregate [PERCENTILE] requires a field and a constant percentile");
          }
          const bucketExpression = operation === "COUNT" ? expression.args[1] : undefined;
          const validArgumentCount = operation === "COUNT" ? expression.args.length <= 2
            : operation === "PERCENTILE" || operation === "SAMPLE" || operation === "WEIGHTED_AVG" ? expression.args.length === 2
              : operation === "FIRST" || operation === "LAST" ? expression.args.length === 2
                : operation === "EARLIEST" || operation === "LATEST" ? expression.args.length === 1
              : operation === "TOP" ? [2, 3, 4].includes(expression.args.length)
              : expression.args.length === 1;
          if (!validArgumentCount) {
            throw badRequest(`ES|QL aggregate [${operation}] has an invalid number of arguments`);
          }
          if (valueExpression?.kind === "star" && operation !== "COUNT") throw badRequest(`ES|QL aggregate [${operation}] requires a field`);
          let parameter: number | undefined;
          if (operation === "PERCENTILE") {
            const fieldType = valueExpression ? inferredExpressionType(valueExpression, table.columns) : "null";
            if ((!esqlBucketNumericTypes.has(fieldType) || fieldType === "unsigned_long") && !esqlBucketHistogramTypes.has(fieldType)) {
              throw badRequest("ES|QL aggregate [PERCENTILE] requires a numeric, [tdigest], or [exponential_histogram] field");
            }
            if (!percentileExpression || !isConstantExpression(percentileExpression)) {
              throw badRequest("ES|QL aggregate [PERCENTILE] percentile must be constant");
            }
            const rawPercentile = evaluate(percentileExpression, {}, evaluationOptions(state, table.columns));
            if (typeof rawPercentile !== "number" || !Number.isFinite(rawPercentile) || rawPercentile < 0 || rawPercentile > 100) {
              throw badRequest("ES|QL aggregate [PERCENTILE] percentile must be between 0 and 100");
            }
            parameter = rawPercentile;
          }
          if (["ST_CENTROID_AGG", "ST_EXTENT_AGG"].includes(operation) && validateFields) {
            const fieldType = valueExpression ? inferredExpressionType(valueExpression, table.columns) : "null";
            if (!["geo_point", "geo_shape", "cartesian_point", "cartesian_shape"].includes(fieldType)) {
              throw badRequest(`ES|QL aggregate [${operation}] requires a spatial field, found [${fieldType}]`);
            }
            if (["geo_shape", "cartesian_shape"].includes(fieldType) && !state.spatialShapeLicenseAllowed) {
              throw new ApiError(403, "security_exception", `current license is non-compliant for [${operation}(${expressionName(valueExpression!)})]`);
            }
          }
          if (sortExpression && ["FIRST", "LAST", "EARLIEST", "LATEST"].includes(operation) && validateFields) {
            assertExpressionFields(sortExpression, table.columns);
            const sortFieldType = inferredExpressionType(sortExpression, table.columns);
            if (!["date", "date_nanos", "integer", "long"].includes(sortFieldType)) {
              throw badRequest(`ES|QL aggregate [${operation}] requires a [date], [date_nanos], [integer], or [long] sort field`);
            }
          }
          let limit: number | undefined;
          if (limitExpression) {
            if (!isConstantExpression(limitExpression)) {
              throw badRequest(`ES|QL aggregate [${operation}] limit must be constant`);
            }
            const rawLimit = evaluate(limitExpression, {}, evaluationOptions(state, table.columns));
            if (typeof rawLimit !== "number" || !Number.isSafeInteger(rawLimit) || rawLimit < 0) {
              throw badRequest(`ES|QL aggregate [${operation}] limit must be a non-negative integer`);
            }
            limit = rawLimit;
          }
          let order: "asc" | "desc" = "asc";
          if (orderExpression) {
            if (!isConstantExpression(orderExpression)) {
              throw badRequest("ES|QL aggregate [TOP] order must be constant");
            }
            const rawOrder = evaluate(orderExpression, {}, evaluationOptions(state, table.columns));
            if (typeof rawOrder !== "string" || !["asc", "desc"].includes(rawOrder.toLowerCase())) {
              throw badRequest("ES|QL aggregate [TOP] order must be [asc] or [desc]");
            }
            order = rawOrder.toLowerCase() as "asc" | "desc";
          }
          if (["MEDIAN_ABSOLUTE_DEVIATION", "STD_DEV", "VARIANCE", "WEIGHTED_AVG"].includes(operation)) {
            const fieldType = valueExpression ? inferredExpressionType(valueExpression, table.columns) : "null";
            if (!esqlBucketNumericTypes.has(fieldType)) {
              throw badRequest(`ES|QL aggregate [${operation}] requires a numeric field`);
            }
          }
          if (weightExpression) {
            const weightType = inferredExpressionType(weightExpression, table.columns);
            if (!esqlBucketNumericTypes.has(weightType)) {
              throw badRequest("ES|QL aggregate [WEIGHTED_AVG] weight must be numeric");
            }
          }
          if (bucketExpression) {
            const fieldType = valueExpression ? inferredExpressionType(valueExpression, table.columns) : "null";
            if (!esqlBucketHistogramTypes.has(fieldType)) {
              throw badRequest("ES|QL COUNT with a bucket requires a [tdigest] or [exponential_histogram] field");
            }
            if (inferredExpressionType(bucketExpression, table.columns) !== "double_range") {
              throw badRequest("ES|QL COUNT bucket argument must be a [double_range]");
            }
          }
          const spatialInputType = valueExpression ? inferredExpressionType(valueExpression, table.columns) : "geo_point";
          const spatialOutputType = spatialInputType.startsWith("cartesian_") ? "cartesian" : "geo";
          const type = operation === "ST_CENTROID_AGG" ? `${spatialOutputType}_point`
            : operation === "ST_EXTENT_AGG" ? `${spatialOutputType}_shape`
            : operation === "COUNT" || operation === "COUNT_DISTINCT" ? "long"
            : operation === "ABSENT" || operation === "PRESENT" ? "boolean"
            : operation === "AVG" || operation === "MEDIAN" || operation === "MEDIAN_ABSOLUTE_DEVIATION" || operation === "PERCENTILE"
              || operation === "STD_DEV" || operation === "SUM" || operation === "VARIANCE" || operation === "WEIGHTED_AVG"
              || (esqlBucketHistogramTypes.has(valueExpression ? inferredExpressionType(valueExpression, table.columns) : "")
                && (operation === "MIN" || operation === "MAX")) ? "double"
              : operation === "SAMPLE" || operation === "TOP"
                ? inferredExpressionType(valueExpression!, table.columns) === "text" ? "keyword" : inferredExpressionType(valueExpression!, table.columns)
              : ["EARLIEST", "FIRST", "LAST", "LATEST"].includes(operation)
                ? inferredExpressionType(valueExpression!, table.columns) === "text" ? "keyword" : inferredExpressionType(valueExpression!, table.columns)
              : operation === "VALUES" ? "keyword"
                : valueExpression ? inferredExpressionType(valueExpression, table.columns) : "long";
          aggregates.push({
            expression,
            operation,
            ...(valueExpression ? { argument: valueExpression } : {}),
            ...(weightExpression ? { weightArgument: weightExpression } : {}),
            ...(sortExpression ? { sortArgument: sortExpression } : {}),
            ...(bucketExpression ? { bucket: bucketExpression } : {}),
            ...(parameter === undefined ? {} : { parameter }),
            ...(limit === undefined ? {} : { limit }),
            ...(operation === "TOP" ? { order } : {}),
            type,
          });
          expression.args.forEach((child, position) => {
            if (operation === "COUNT" && position === 1) return;
            if (operation === "PERCENTILE" && position === 1) return;
            visit(child, true);
          });
          return;
        }
        expression.args.forEach((child) => visit(child, insideAggregate));
        return;
      }
      switch (expression.kind) {
        case "list":
        case "tuple": expression.values.forEach((child) => visit(child, insideAggregate)); break;
        case "map": expression.entries.forEach((entry) => visit(entry.value, insideAggregate)); break;
        case "unary":
        case "cast":
        case "is_null": visit(expression.value, insideAggregate); break;
        case "binary": visit(expression.left, insideAggregate); visit(expression.right, insideAggregate); break;
        case "between": visit(expression.value, insideAggregate); visit(expression.lower, insideAggregate); visit(expression.upper, insideAggregate); break;
        case "case":
          for (const branch of expression.branches) { visit(branch.when, insideAggregate); visit(branch.then, insideAggregate); }
          if (expression.otherwise) visit(expression.otherwise, insideAggregate);
          break;
        case "literal":
        case "field":
        case "star": break;
      }
    };
    visit(named.expression);
    if (aggregates.length === 0) throw badRequest("ES|QL INLINE STATS expressions must use an aggregate function");
    const aggregateTypes = new Map<Expr, InlineStatsAggregate>(aggregates.map((item) => [item.expression, item]));
    return {
      name: named.name,
      expression: named.expression,
      ...(filter ? { filter } : {}),
      aggregates,
      type: inlineStatsMetricType(named.expression, table.columns, aggregateTypes),
    };
  });
  if (metrics.length === 0) throw badRequest(`ES|QL ${outputMode === "stats" ? "STATS" : "INLINE STATS"} requires at least one aggregate`);

  let sparklineConfigurationKey: string | undefined;
  for (const metric of metrics) {
    for (const aggregate of metric.aggregates) {
      const configurationKey = aggregate.sparkline?.configurationKey;
      if (configurationKey === undefined) continue;
      if (sparklineConfigurationKey !== undefined && configurationKey !== sparklineConfigurationKey) {
        throw badRequest("All SPARKLINE functions in a single STATS command must share the same timestamp, buckets, from, and to values");
      }
      sparklineConfigurationKey = configurationKey;
    }
  }

  const options: ExpressionEvaluationOptions = { ...evaluationOptions(state, table.columns), bucketSpecs };
  const categorizeGroup = groups.find((group) => group.categorize !== undefined);
  const categorizer = categorizeGroup?.categorize ? new EsqlCategorizer(categorizeGroup.categorize.options) : undefined;
  const validatedAnalysisSettings = new WeakSet<Record<string, unknown>>();
  const queryAnalysisSettings = categorizer ? state.analysisSettingsForQuery?.() ?? {} : {};
  if (categorizer) {
    categorizer.validateAnalyzer(queryAnalysisSettings);
    validatedAnalysisSettings.add(queryAnalysisSettings);
  }
  const categorizedValuesByRow: EsqlCategorizeGroupKey[][] = categorizer && categorizeGroup?.categorize
    ? table.rows.map((row) => {
      const input = evaluate(categorizeGroup.categorize!.field, row, options);
      const inputValues = Array.isArray(input) ? input.flat(Infinity) : [input];
      const settings = state.analysisSettingsForRow?.(row) ?? queryAnalysisSettings;
      if (!validatedAnalysisSettings.has(settings)) {
        categorizer.validateAnalyzer(settings);
        validatedAnalysisSettings.add(settings);
      }
      const categoryIds = inputValues.map((value) => categorizer.categorize(value, settings));
      return [...new Set(categoryIds)].map(esqlCategorizeGroupKey);
    })
    : [];
  const visibleGroupKey = (value: unknown): unknown => isEsqlCategorizeGroupKey(value)
    ? categorizer?.label(value[esqlCategorizeGroupKeyBrand]) ?? null
    : value;
  const grouped = new Map<string, { keys: unknown[]; rows: Array<Record<string, unknown>> }>();
  if (groups.length === 0) grouped.set("[]", { keys: [], rows: [] });
  const histogramBucketPositions = groups.flatMap((group, position) => {
    const spec = group.expression.kind === "call" ? bucketSpecs.get(group.expression) : undefined;
    return spec && esqlBucketHistogramTypes.has(spec.fieldType) ? [position] : [];
  });
  for (const [rowPosition, row] of table.rows.entries()) {
    let keyCombinations: unknown[][] = [[]];
    for (let position = 0; position < groups.length; position += 1) {
      const group = groups[position]!;
      const value = group.categorize
        ? categorizedValuesByRow[rowPosition] ?? []
        : evaluate(group.expression, row, options);
      const alternatives = group.categorize
        ? value as unknown[]
        : histogramBucketPositions.includes(position) && Array.isArray(value) ? value : [value];
      keyCombinations = keyCombinations.flatMap((keys) => alternatives.map((alternative) => [...keys, alternative]));
      if (keyCombinations.length > maxRows) {
        throw badRequest(`ES|QL BUCKET histogram expansion exceeds the maximum row count [${maxRows}]`);
      }
    }
    for (const keys of keyCombinations) {
      const key = esqlGroupKey(keys);
      let bucket = grouped.get(key);
      if (!bucket) {
        if (histogramBucketPositions.length > 0 && grouped.size >= maxRows) {
          throw badRequest(`ES|QL BUCKET histogram expansion exceeds the maximum row count [${maxRows}]`);
        }
        bucket = { keys, rows: [] };
        grouped.set(key, bucket);
      }
      bucket.rows.push(row);
    }
  }

  if (emptyBucketSpec && emptyBucketPosition >= 0) {
    const combinations = new Map<string, unknown[]>();
    if (groups.length === 1) combinations.set("[]", []);
    else {
      for (const { keys } of grouped.values()) {
        const otherKeys = keys.filter((_value, position) => position !== emptyBucketPosition);
        combinations.set(esqlGroupKey(otherKeys), otherKeys);
      }
    }
    const values = emptyBucketValues(emptyBucketSpec, state.timeZone ?? "UTC", maxRows);
    for (const otherKeys of combinations.values()) {
      for (const bucketValue of values) {
        const keys: unknown[] = [];
        let otherPosition = 0;
        for (let position = 0; position < groups.length; position += 1) {
          keys.push(position === emptyBucketPosition ? bucketValue : otherKeys[otherPosition++]);
        }
        const key = esqlGroupKey(keys);
        if (!grouped.has(key)) {
          if (grouped.size >= maxRows) throw badRequest(`ES|QL BUCKET empty buckets exceed the maximum row count [${maxRows}]`);
          grouped.set(key, { keys, rows: [] });
        }
      }
    }
  }

  const columns = outputMode === "stats" ? [] : table.columns.map((column) => ({ ...column }));
  const addOrReplaceColumn = (name: string, type: string): void => {
    const existing = columns.find((column) => column.name === name);
    if (existing) existing.type = type;
    else columns.push({ name, type });
  };
  if (outputMode === "stats") {
    for (const metric of metrics) addOrReplaceColumn(metric.name, metric.type);
    for (const group of groups) addOrReplaceColumn(group.name, group.type);
  } else {
    for (const metric of metrics) addOrReplaceColumn(metric.name, metric.type);
    for (const group of groups) addOrReplaceColumn(group.name, group.type);
  }

  const outputRows: Array<Record<string, unknown>> = [];
  const groupedRows = [...grouped.values()];
  if (emptyBucketSpec && emptyBucketPosition >= 0) {
    groupedRows.sort((left, right) => {
      for (let position = 0; position < groups.length; position += 1) {
        if (position === emptyBucketPosition) continue;
        const comparison = compareEsqlSortValues(visibleGroupKey(left.keys[position]), visibleGroupKey(right.keys[position]), groups[position]!.type);
        if (comparison !== 0) return comparison;
      }
      return compareBucketKeyValues(left.keys[emptyBucketPosition], right.keys[emptyBucketPosition], emptyBucketSpec!, state.timeZone ?? "UTC");
    });
  }
  for (const { keys, rows } of groupedRows) {
    const outputKeys = keys.map(visibleGroupKey);
    const metricResults = new Map<string, unknown>();
    for (const metric of metrics) {
      const aggregateRows = metric.filter ? rows.filter((row) => truth(evaluate(metric.filter!, row, options))) : rows;
      const aggregateValues = new Map<Expr, unknown>();
      for (const aggregate of metric.aggregates) {
        let value: unknown;
        const histogramFieldType = aggregate.argument ? inferredExpressionType(aggregate.argument, table.columns) : "";
        if (aggregate.operation === "SPARKLINE" && aggregate.sparkline) {
          value = evaluateSparkline(aggregate.sparkline, aggregateRows, options, table.columns);
        } else if ((aggregate.operation === "ST_CENTROID_AGG" || aggregate.operation === "ST_EXTENT_AGG") && aggregate.argument) {
          value = esqlSpatialAggregate(aggregate.operation, aggregate.argument, aggregateRows, options, table.columns);
        } else if (aggregate.operation === "COUNT" && aggregate.argument && esqlBucketHistogramTypes.has(histogramFieldType)) {
          value = rows.length === 0 || aggregateRows.length === 0
            ? 0
            : aggregateEsqlHistogramCount(aggregate, aggregateRows, groups, keys, options, table.columns);
        } else if (aggregate.argument && esqlBucketHistogramTypes.has(histogramFieldType)
          && ["SUM", "AVG", "MIN", "MAX", "MEDIAN", "PERCENTILE"].includes(aggregate.operation)) {
          value = aggregateEsqlHistogramMetric(aggregate, aggregateRows, options, table.columns);
        } else {
          const rawValues = aggregate.operation === "COUNT" && aggregate.argument?.kind === "star"
            ? aggregateRows.map(() => 1)
            : aggregateRows.map((row) => aggregate.argument ? evaluate(aggregate.argument, row, options) : 1)
              .filter((item) => item !== null && item !== undefined);
          const values = rawValues.flatMap((item) => Array.isArray(item) ? item.flat(Infinity) : [item])
            .filter((item) => item !== null && item !== undefined);
          const numeric = values.map(Number).filter(Number.isFinite);
          if (aggregate.operation === "ABSENT") value = values.length === 0;
          else if (aggregate.operation === "PRESENT") value = values.length > 0;
          else if (rows.length === 0) value = aggregate.operation === "COUNT" || aggregate.operation === "COUNT_DISTINCT" ? 0 : null;
          else if (aggregate.operation === "COUNT") value = values.length;
          else if (aggregate.operation === "COUNT_DISTINCT") value = new Set(values.map(stableEsqlValue)).size;
          else if (aggregate.operation === "SUM") value = numeric.length ? numeric.reduce((sum, item) => sum + item, 0) : null;
          else if (aggregate.operation === "AVG") value = numeric.length ? numeric.reduce((sum, item) => sum + item, 0) / numeric.length : null;
          else if (aggregate.operation === "WEIGHTED_AVG") {
            let totalWeight = 0;
            let weightedTotal = 0;
            for (const row of aggregateRows) {
              const rawValue = aggregate.argument ? evaluate(aggregate.argument, row, options) : null;
              const rawWeight = aggregate.weightArgument ? evaluate(aggregate.weightArgument, row, options) : null;
              if (rawValue === null || rawValue === undefined || rawWeight === null || rawWeight === undefined) continue;
              const numericValue = Number(rawValue);
              const numericWeight = Number(rawWeight);
              if (!Number.isFinite(numericValue) || !Number.isFinite(numericWeight)) continue;
              weightedTotal += numericValue * numericWeight;
              totalWeight += numericWeight;
            }
            const weightedAverage = totalWeight === 0 ? null : weightedTotal / totalWeight;
            value = weightedAverage !== null && Number.isFinite(weightedAverage) ? weightedAverage : null;
          } else if (aggregate.operation === "SAMPLE") {
            const candidates = aggregateRows.flatMap((row) => {
              const rawValue = aggregate.argument ? evaluate(aggregate.argument, row, options) : null;
              const rowValues = Array.isArray(rawValue) ? rawValue : [rawValue];
              return rowValues.filter((item) => item !== null && item !== undefined);
            });
            if (candidates.length === 0) value = null;
            else {
              const sampled = [...candidates];
              const sampleCount = Math.min(aggregate.limit ?? 0, sampled.length);
              for (let position = 0; position < sampleCount; position += 1) {
                const selected = position + Math.floor(Math.random() * (sampled.length - position));
                [sampled[position], sampled[selected]] = [sampled[selected]!, sampled[position]!];
              }
              value = sampled.slice(0, sampleCount);
            }
          } else if (aggregate.operation === "TOP") {
            const candidates: Array<{ sortValue: unknown; outputValue: unknown; rowPosition: number; valuePosition: number }> = [];
            for (const [rowPosition, row] of aggregateRows.entries()) {
              const rawSortValue = aggregate.sortArgument ? evaluate(aggregate.sortArgument, row, options) : null;
              const rawOutputValue = aggregate.argument ? evaluate(aggregate.argument, row, options) : null;
              const sortValues = Array.isArray(rawSortValue) ? rawSortValue : [rawSortValue];
              const outputValues = Array.isArray(rawOutputValue) ? rawOutputValue : [rawOutputValue];
              for (const [valuePosition, sortValue] of sortValues.entries()) {
                const outputValue = aggregate.sortArgument === aggregate.argument
                  ? sortValue
                  : Array.isArray(rawOutputValue) ? outputValues[valuePosition] : rawOutputValue;
                if (sortValue === null || sortValue === undefined || outputValue === null || outputValue === undefined) continue;
                candidates.push({ sortValue, outputValue, rowPosition, valuePosition });
              }
            }
            if (candidates.length === 0) value = null;
            else {
              candidates.sort((left, right) => {
                const comparison = compare(left.sortValue, right.sortValue);
                const ordered = aggregate.order === "desc" ? -comparison : comparison;
                return ordered || left.rowPosition - right.rowPosition || left.valuePosition - right.valuePosition;
              });
              value = candidates.slice(0, aggregate.limit ?? 0).map(({ outputValue }) => outputValue);
            }
          } else if (["EARLIEST", "FIRST", "LAST", "LATEST"].includes(aggregate.operation)) {
            const sortFieldType = aggregate.sortArgument
              ? inferredExpressionType(aggregate.sortArgument, table.columns)
              : "keyword";
            let selected: { sortValue: unknown; outputValue: unknown } | undefined;
            for (const row of aggregateRows) {
              const outputValue = aggregate.argument ? evaluate(aggregate.argument, row, options) : null;
              const presentValues = Array.isArray(outputValue) ? outputValue.flat(Infinity) : [outputValue];
              if (presentValues.every((item) => item === null || item === undefined)) continue;
              const rawSortValue = aggregate.sortArgument ? evaluate(aggregate.sortArgument, row, options) : null;
              const sortValues = (Array.isArray(rawSortValue) ? rawSortValue.flat(Infinity) : [rawSortValue])
                .filter((item) => item !== null && item !== undefined);
              const sortValue = sortValues.length === 0
                ? null
                : sortValues.reduce((left, right) => compareEsqlSortValues(left, right, sortFieldType) <= 0 ? left : right);
              const comparison = selected ? compareEsqlSortValues(sortValue, selected.sortValue, sortFieldType) : 0;
              const chooseCandidate = !selected
                || aggregate.operation === "FIRST" || aggregate.operation === "EARLIEST"
                  ? !selected || comparison < 0
                  : comparison >= 0;
              if (chooseCandidate) selected = { sortValue, outputValue };
            }
            value = selected?.outputValue ?? null;
          } else if (aggregate.operation === "MIN") value = values.length ? values.reduce((left, right) => compare(left, right) <= 0 ? left : right) : null;
          else if (aggregate.operation === "MAX") value = values.length ? values.reduce((left, right) => compare(left, right) >= 0 ? left : right) : null;
          else if (aggregate.operation === "MEDIAN") {
            numeric.sort((left, right) => left - right);
            const middle = Math.floor(numeric.length / 2);
            value = numeric.length === 0 ? null : numeric.length % 2 === 0
              ? (numeric[middle - 1]! + numeric[middle]!) / 2
              : numeric[middle];
          } else if (aggregate.operation === "MEDIAN_ABSOLUTE_DEVIATION") {
            const median = numericMedian(numeric);
            value = median === null ? null : numericMedian(numeric.map((item) => Math.abs(item - median)));
          } else if (aggregate.operation === "VARIANCE" || aggregate.operation === "STD_DEV") {
            const variance = populationVariance(numeric);
            value = variance === null ? null : aggregate.operation === "STD_DEV" ? Math.sqrt(variance) : variance;
          } else if (aggregate.operation === "PERCENTILE") {
            numeric.sort((left, right) => left - right);
            if (numeric.length === 0 || aggregate.parameter === undefined) value = null;
            else {
              const centroids: EsqlHistogramCentroid[] = [];
              for (const mean of numeric) {
                const previous = centroids.at(-1);
                if (previous?.mean === mean) previous.count += 1;
                else centroids.push({ mean, count: 1 });
              }
              value = tdigestQuantile(aggregate.parameter, centroids, numeric[0]!, numeric.at(-1)!);
            }
          } else {
            const unique = new Map(values.map((item) => [stableEsqlValue(item), item]));
            value = [...unique.values()];
          }
        }
        aggregateValues.set(aggregate.expression, value);
      }
      const resultExpression = replaceInlineStatsAggregates(metric.expression, aggregateValues);
      const value = evaluate(resultExpression, rows[0] ?? {}, options);
      metricResults.set(metric.name, value);
    }
    if (outputMode === "stats") {
      const result: Record<string, unknown> = {};
      for (const metric of metrics) result[metric.name] = metricResults.get(metric.name);
      groups.forEach((group, position) => { result[group.name] = outputKeys[position]; });
      outputRows.push(result);
    } else {
      for (const metric of metrics) {
        for (const row of rows) row[metric.name] = metricResults.get(metric.name);
      }
      for (let position = 0; position < groups.length; position += 1) {
        const group = groups[position]!;
        for (const row of rows) row[group.name] = outputKeys[position];
      }
    }
  }
  return { ...table, columns, rows: outputMode === "stats" ? outputRows : table.rows };
}

function replaceInlineStatsAggregates(expression: Expr, values: Map<Expr, unknown>): Expr {
  const aggregateValue = values.get(expression);
  if (values.has(expression)) return { kind: "literal", value: aggregateValue };
  switch (expression.kind) {
    case "list": return { kind: "list", values: expression.values.map((item) => replaceInlineStatsAggregates(item, values)) };
    case "tuple": return { kind: "tuple", values: expression.values.map((item) => replaceInlineStatsAggregates(item, values)) };
    case "map": return { kind: "map", entries: expression.entries.map((entry) => ({ key: entry.key, value: replaceInlineStatsAggregates(entry.value, values) })) };
    case "unary": return { ...expression, value: replaceInlineStatsAggregates(expression.value, values) };
    case "binary": return { ...expression, left: replaceInlineStatsAggregates(expression.left, values), right: replaceInlineStatsAggregates(expression.right, values) };
    case "between": return { ...expression, value: replaceInlineStatsAggregates(expression.value, values), lower: replaceInlineStatsAggregates(expression.lower, values), upper: replaceInlineStatsAggregates(expression.upper, values) };
    case "is_null": return { ...expression, value: replaceInlineStatsAggregates(expression.value, values) };
    case "cast": return { ...expression, value: replaceInlineStatsAggregates(expression.value, values) };
    case "call": return { ...expression, args: expression.args.map((item) => replaceInlineStatsAggregates(item, values)) };
    case "subquery":
    case "literal":
    case "field":
    case "star": return expression;
    case "case": return {
      ...expression,
      branches: expression.branches.map((branch) => ({ when: replaceInlineStatsAggregates(branch.when, values), then: replaceInlineStatsAggregates(branch.then, values) })),
      ...(expression.otherwise ? { otherwise: replaceInlineStatsAggregates(expression.otherwise, values) } : {}),
    };
  }
}

function validateEsqlTimeZone(timeZone: string): void {
  const fixedOffset = /^(?:Z|([+-])(\d{2}):?(\d{2}))$/i.exec(timeZone);
  if (fixedOffset) {
    if (fixedOffset[1] && (Number(fixedOffset[2]) > 18 || Number(fixedOffset[3]) > 59
      || Number(fixedOffset[2]) === 18 && Number(fixedOffset[3]) !== 0)) {
      throw badRequest("ES|QL [time_zone] must be a valid UTC offset or timezone ID");
    }
    return;
  }
  try {
    new Intl.DateTimeFormat("en-US", { timeZone });
  } catch {
    throw badRequest("ES|QL [time_zone] must be a valid UTC offset or timezone ID");
  }
}

function parseQueryDirectives(query: string): { queryText: string; timeZone?: string } {
  const parts = splitTopLevel(query, ";");
  let position = 0;
  let timeZone: string | undefined;
  while (parts[position]?.toUpperCase().startsWith("SET ")) {
    const directive = commandParts(parts[position]!);
    const separator = directive.argument.indexOf("=");
    if (separator < 0) throw badRequest("ES|QL SET requires a setting assignment");
    const setting = unquoteIdentifier(directive.argument.slice(0, separator)).toLowerCase();
    if (setting !== "time_zone") throw badRequest(`ES|QL SET does not support setting [${setting}]`);
    const valueExpression = parseExpression(directive.argument.slice(separator + 1), undefined);
    const value = constantExpressionValue(valueExpression);
    if (!value.constant || typeof value.value !== "string") throw badRequest("ES|QL SET time_zone requires a constant string");
    validateEsqlTimeZone(value.value);
    timeZone = value.value;
    position += 1;
  }
  const queryText = parts.slice(position).join(";").replace(/;\s*$/, "").trim();
  if (!queryText) throw badRequest("ES|QL query must start with a source command");
  return { queryText, ...(timeZone === undefined ? {} : { timeZone }) };
}

function parseQuery(query: string): { queryText: string; sourceCommand: string; stages: Array<{ command: string; argument: string; sourcePosition: number }>; timeZone?: string } {
  const directives = parseQueryDirectives(query);
  const parts = splitPipelineParts(directives.queryText);
  const source = commandParts(parts[0]!.text);
  if (!["FROM", "ROW", "SHOW", "PROMQL", "TS"].includes(source.command)) {
    throw badRequest("ES|QL queries must start with FROM, ROW, SHOW, PROMQL, or TS");
  }
  const stages = parts.slice(1).map((part) => ({ ...commandParts(part.text), sourcePosition: part.position }));
  if (stages.some(({ command }) => ["FROM", "ROW", "SHOW", "PROMQL", "TS"].includes(command))) {
    throw badRequest("ES|QL source commands can only appear at the start of a query");
  }
  return { queryText: directives.queryText, sourceCommand: parts[0]!.text, stages, ...(directives.timeZone === undefined ? {} : { timeZone: directives.timeZone }) };
}

function validatePromqlCollapseStages(sourceCommand: string, stages: Array<{ command: string; argument: string }>): void {
  const collapsePositions = stages.flatMap(({ command }, position) => command === "TS_COLLAPSE" ? [position] : []);
  if (collapsePositions.length === 0) return;
  if (sourceCommand !== "PROMQL" || collapsePositions.length !== 1 || collapsePositions[0] !== 0) {
    throw badRequest("ES|QL TS_COLLAPSE can only appear immediately after a PROMQL command");
  }
  if (stages[0]!.argument.trim()) throw badRequest("ES|QL TS_COLLAPSE does not accept arguments");
}

const esqlFullTextFunctions = new Set(["DECAY", "KQL", "MATCH", "MATCH_PHRASE", "QSTR", "SCORE", "TOP_SNIPPETS"]);

function containsFullTextSearch(argument: string): boolean {
  const tokens = tokenizeExpression(argument);
  let mapDepth = 0;
  for (let position = 0; position < tokens.length; position += 1) {
    const token = tokens[position]!;
    if (token.kind === "symbol" && token.value === "{") {
      mapDepth += 1;
      continue;
    }
    if (token.kind === "symbol" && token.value === "}") {
      mapDepth = Math.max(0, mapDepth - 1);
      continue;
    }
    if (mapDepth === 0 && token.kind === "symbol" && token.value === ":") return true;
    if (token.kind === "word" && esqlFullTextFunctions.has(token.value.toUpperCase())
      && tokens[position + 1]?.kind === "symbol" && tokens[position + 1]?.value === "(") return true;
  }
  return false;
}

function validateEsqlProcessingCommand(
  command: string,
  argument: string,
  state: ExpressionParseState,
  allowFork = true,
  afterDedup = false,
  immediatelyAfterPromql = false,
  validateSubquery: (query: string) => void = validateEsqlQuerySyntax,
): void {
  const subqueries = subqueriesInExpressionText(argument);
  if (subqueries.length > 0 && command !== "FORK") {
    if (!["WHERE", "EVAL", "STATS", "INLINE STATS"].includes(command)) {
      throw badRequest(`ES|QL IN subqueries are not supported in [${command}]`);
    }
    for (const query of subqueries) validateSubquery(query);
  }
  if (afterDedup && containsFullTextSearch(argument)) {
    throw badRequest("ES|QL full-text search functions cannot appear after DEDUP");
  }
  if (command === "FORK") {
    if (!allowFork) throw badRequest("ES|QL FORK commands cannot be nested inside a FORK branch");
    const branches = parseForkBranches(argument);
    for (const branch of branches) {
      validateFuseLimitRequirements(branch.stages, false);
      let branchAfterDedup = afterDedup;
      for (const stage of branch.stages) {
        if (stage.command === "FROM" || stage.command === "ROW") {
          throw badRequest("ES|QL FORK branches can contain processing commands only");
        }
        validateEsqlProcessingCommand(stage.command, stage.argument, state, false, branchAfterDedup, false, validateSubquery);
        if (stage.command === "DEDUP") branchAfterDedup = true;
      }
    }
  } else if (command === "DEDUP") {
    if (argument.trim()) throw badRequest("ES|QL DEDUP does not accept arguments");
  } else if (command === "METRICS_INFO" || command === "TS_INFO") {
    if (argument.trim()) throw badRequest("ES|QL " + command + " does not accept arguments");
  } else if (command === "CHANGE_POINT") {
    parseChangePointStage(argument, undefined, state);
  } else if (command === "FUSE") parseFuseStage(argument, state);
  else if (command === "MMR") parseMmrStage(argument, undefined, state);
  else if (command === "RERANK") parseRerankStage(argument, undefined, state);
  else if (command === "COMPLETION") parseCompletionStage(argument, undefined, state);
  else if (command === "DENSE_VECTOR") parseDenseVectorStage(argument, undefined, state);
  else if (command === "TS_COLLAPSE") {
    if (!immediatelyAfterPromql) throw badRequest("ES|QL TS_COLLAPSE can only appear immediately after a PROMQL command");
    if (argument.trim()) throw badRequest("ES|QL TS_COLLAPSE does not accept arguments");
  }
  else if (command === "WHERE") parseExpression(argument, undefined, state);
  else if (command === "HIGHLIGHT") parseEsqlHighlightStage(argument, undefined, state);
  else if (command === "EVAL") {
    for (const expression of splitTopLevel(argument, ",")) parseNamedExpression(expression, undefined, state);
  } else if (command === "STATS") {
    parseStatsStage({ columns: [], rows: [] }, argument, undefined, state, false);
  } else if (command === "INLINE STATS") {
    parseInlineStatsStage({ columns: [], rows: [] }, argument, undefined, state, false);
  } else if (command === "DISSECT" || command === "GROK") {
    const input = parseTextPatternInput(command, argument);
    if (command === "DISSECT") compileDissectPattern(input.pattern);
    else compileGrokPattern(input.pattern);
  } else if (command === "LOOKUP JOIN") parseLookupJoin(argument);
  else if (command === "ENRICH") parseEnrichStage(argument);
  else if (command === "URI_PARTS") parseEsqlUriPartsStage(argument, undefined, state);
  else if (command === "REGISTERED_DOMAIN") parseEsqlRegisteredDomainStage(argument, undefined, state);
  else if (command === "IP_LOCATION") parseEsqlIpLocationStage(argument, undefined, state);
  else if (command === "USER_AGENT") parseEsqlUserAgentStage(argument, undefined, state);
  else if (command === "SORT" || command === "ORDER") {
    for (const expression of splitTopLevel(argument, ",")) parseSortItem(expression, undefined, state);
  } else if (command === "LIMIT" || command === "SAMPLE") parseExpression(argument, undefined, state);
  else if (command === "FILLNULL") parseFillNullStage(argument, undefined, state);
  else if (["KEEP", "DROP", "MV_EXPAND"].includes(command)) {
    if (!argument) throw badRequest(`ES|QL ${command} requires a field`);
  } else if (command === "RENAME") {
    for (const expression of splitTopLevel(argument, ",")) splitAlias(expression);
  } else throw badRequest(`ES|QL command [${command}] is not supported`);
}

function validateFuseLimitRequirements(stages: EsqlPipelineStage[], forkBranchesHaveImplicitLimit: boolean): void {
  let limitSeen = false;
  let forkSeen = false;
  for (const stage of stages) {
    if (stage.command === "FUSE" && !limitSeen && !(forkBranchesHaveImplicitLimit && forkSeen)) {
      throw badRequest("ES|QL FUSE requires a preceding LIMIT");
    }
    if (stage.command === "LIMIT") limitSeen = true;
    if (stage.command === "FORK") forkSeen = true;
  }
}

function validateMmrLimitRequirements(stages: EsqlPipelineStage[]): void {
  let limitSeen = false;
  for (const stage of stages) {
    if (stage.command === "MMR" && !limitSeen) {
      throw badRequest("MMR can only be used on a limited number of rows. Consider adding a LIMIT before MMR.");
    }
    if (stage.command === "LIMIT") limitSeen = true;
    if (stage.command === "FORK") {
      for (const branch of parseForkBranches(stage.argument)) validateMmrLimitRequirements(branch.stages);
    }
  }
}

function containsChangePointCommand(stages: EsqlPipelineStage[]): boolean {
  for (const stage of stages) {
    if (stage.command === "CHANGE_POINT") return true;
    if (stage.command === "FORK" && parseForkBranches(stage.argument).some((branch) => containsChangePointCommand(branch.stages))) return true;
  }
  return false;
}

function containsEsqlCategorizeCall(stages: EsqlPipelineStage[]): boolean {
  for (const stage of stages) {
    if (/\bCATEGORIZE\s*\(/i.test(stage.argument)) return true;
    if (stage.command === "FORK" && parseForkBranches(stage.argument).some((branch) => containsEsqlCategorizeCall(branch.stages))) return true;
  }
  return false;
}

function validateEsqlCategorizePlacement(stages: EsqlPipelineStage[]): void {
  for (const stage of stages) {
    if (/\bCATEGORIZE\s*\(/i.test(stage.argument) && !["STATS", "INLINE STATS"].includes(stage.command)) {
      throw badRequest("ES|QL CATEGORIZE can only be used as a STATS grouping expression");
    }
    if (stage.command === "FORK") {
      for (const branch of parseForkBranches(stage.argument)) validateEsqlCategorizePlacement(branch.stages);
    }
  }
}

function requireEsqlCategorizeLicense(engine: ElasticsearchEngine): void {
  const license = engine.getXPackLicenseInformation();
  const type = typeof license.type === "string" ? license.type : undefined;
  if (license.status !== "active" || licenseRank(type) < licenseRank("platinum")) {
    throw new ApiError(403, "security_exception", "current license is non-compliant for [categorize_text_agg]");
  }
}

function requireChangePointLicense(engine: ElasticsearchEngine): void {
  const license = engine.getXPackLicenseInformation();
  const type = typeof license.type === "string" ? license.type : undefined;
  if (license.status !== "active" || licenseRank(type) < licenseRank("platinum")) {
    throw new ApiError(403, "security_exception", "current license is non-compliant for [esql_change_point]");
  }
}

function validateDedupFullTextRestrictions(stages: EsqlPipelineStage[], afterDedup = false): void {
  let dedupSeen = afterDedup;
  for (const stage of stages) {
    if (dedupSeen && containsFullTextSearch(stage.argument)) {
      throw badRequest("ES|QL full-text search functions cannot appear after DEDUP");
    }
    if (stage.command === "FORK") {
      for (const branch of parseForkBranches(stage.argument)) {
        validateDedupFullTextRestrictions(branch.stages, dedupSeen);
      }
    }
    if (stage.command === "DEDUP") dedupSeen = true;
  }
}

function validateEsqlQuerySyntaxAtDepth(query: string, depth: number): void {
  if (depth > 16) throw badRequest("ES|QL subqueries exceed the maximum nesting depth [16]");
  if (typeof query !== "string" || query.trim().length === 0) throw badRequest("ES|QL query must be a non-empty string");
  const parsed = parseQuery(query);
  if (parsed.stages.filter(({ command }) => command === "FORK").length > 1) {
    throw badRequest("ES|QL queries can contain only one FORK command in a pipeline");
  }
  validateFuseLimitRequirements(parsed.stages, true);
  validateMmrLimitRequirements(parsed.stages);
  const source = commandParts(parsed.sourceCommand);
  validatePromqlCollapseStages(source.command, parsed.stages);
  validateTimeSeriesInfoStages(source.command, parsed.stages);
  const state: ExpressionParseState = { anonymousParameter: 0 };
  const firstTimeSeriesStats = source.command === "TS" ? firstTimeSeriesStatsStage(parsed.stages) : undefined;
  if (source.command === "FROM") {
    const parsedFrom = parseFromCommand(source.argument);
    for (const item of parsedFrom.sources) if (item.kind === "subquery") validateEsqlQuerySyntaxAtDepth(item.value, depth + 1);
  }
  else if (source.command === "TS") {
    const parsedFrom = parseFromCommand(source.argument);
    if (parsedFrom.sources.some((item) => item.kind === "subquery")) {
      throw badRequest("ES|QL TS sources do not support FROM subqueries");
    }
    validateTimeSeriesSourceStages(parsed.stages, state);
  }
  else if (source.command === "ROW") {
    for (const expression of splitTopLevel(source.argument, ",")) parseNamedExpression(expression, undefined, state);
  } else if (source.command === "SHOW" && source.argument.trim().toUpperCase() !== "INFO") {
    throw badRequest("ES|QL SHOW only supports [INFO]");
  } else if (source.command === "PROMQL") {
    parsePromqlSource(source.argument, undefined, state, false, Number.MAX_SAFE_INTEGER);
  }
  let afterDedup = false;
  for (const [stagePosition, stage] of parsed.stages.entries()) {
    if (stage === firstTimeSeriesStats) continue;
    validateEsqlProcessingCommand(
      stage.command,
      stage.argument,
      state,
      true,
      afterDedup,
      source.command === "PROMQL" && stagePosition === 0,
      (subquery) => validateEsqlQuerySyntaxAtDepth(subquery, depth + 1),
    );
    if (stage.command === "DEDUP") afterDedup = true;
  }
}

export function validateEsqlQuerySyntax(query: string): void {
  validateEsqlQuerySyntaxAtDepth(query, 0);
}

async function applyForkStage(
  table: EsqlTable,
  argument: string,
  argumentPosition: number,
  maxRows: number,
  maxBranchCount: number,
  applyStage: (table: EsqlTable, stage: EsqlPipelineStage, allowFork: boolean) => Promise<EsqlTable>,
): Promise<EsqlTable> {
  const branches = parseForkBranches(argument);
  if (branches.length > maxBranchCount) {
    throw badRequest(`ES|QL FORK has [${branches.length}] branches, exceeding [esql.query.max_branch_count_per_merge] [${maxBranchCount}]`);
  }
  const branchTables: EsqlTable[] = [];
  for (const branch of branches) {
    let branchTable: EsqlTable = {
      columns: table.columns.map((column) => ({ ...column })),
      rows: table.rows.map(cloneEsqlRow),
      ...(table.highlightQueries ? { highlightQueries: [...table.highlightQueries] } : {}),
      ...(table.shards ? { shards: { ...table.shards } } : {}),
      totalRows: table.rows.length,
    };
    for (const stage of branch.stages) {
      branchTable = await applyStage(branchTable, {
        ...stage,
        sourcePosition: argumentPosition + stage.sourcePosition,
      }, false);
    }
    if (!branch.stages.some(({ command }) => command === "LIMIT")) branchTable.rows = branchTable.rows.slice(0, 1_000);
    if (branchTable.rows.length > maxRows) {
      throw badRequest(`ES|QL FORK branch result exceeds the maximum row count [${maxRows}]`);
    }
    branchTables.push(branchTable);
  }
  const totalRows = branchTables.reduce((count, branch) => count + branch.rows.length, 0);
  if (totalRows > maxRows) throw badRequest(`ES|QL FORK result exceeds the maximum row count [${maxRows}]`);

  const columnsByName = new Map<string, EsqlColumn>();
  const columns: EsqlColumn[] = [];
  const addColumn = (column: EsqlColumn): void => {
    if (column.name === "_fork") return;
    const existing = columnsByName.get(column.name);
    if (existing) {
      if (existing.type !== column.type) {
        throw badRequest(`ES|QL FORK column [${column.name}] has conflicting data types [${existing.type}] and [${column.type}]`);
      }
      return;
    }
    const output = { ...column };
    columnsByName.set(output.name, output);
    columns.push(output);
  };
  for (const column of branchTables[0]!.columns) addColumn(column);
  columns.push({ name: "_fork", type: "keyword" });
  for (const branch of branchTables.slice(1)) {
    for (const column of branch.columns) addColumn(column);
  }

  const rows: Array<Record<string, unknown>> = [];
  branchTables.forEach((branch, branchIndex) => {
    for (const source of branch.rows) {
      const row: Record<string, unknown> = {};
      for (const column of columns) {
        if (column.name === "_fork") row._fork = `fork${branchIndex + 1}`;
        else assignFieldValue(row, column.name, sourceField(source, column.name) ?? null);
      }
      const sourceIndex = sourceIndexForEsqlRow(source);
      const sourceId = sourceIdForEsqlRow(source);
      const sourceDocument = sourceDocumentForEsqlRow(source);
      const sourceMetadata = sourceMetadataForEsqlRow(source);
      if (sourceIndex !== undefined) Object.defineProperty(row, esqlSourceIndex, { value: sourceIndex, enumerable: true });
      if (sourceId !== undefined) Object.defineProperty(row, esqlSourceId, { value: sourceId, enumerable: true });
      if (sourceDocument !== undefined) {
        Object.defineProperty(row, esqlSourceDocument, { value: structuredClone(sourceDocument), enumerable: true });
      }
      if (sourceMetadata !== undefined) Object.defineProperty(row, esqlSourceMetadata, { value: sourceMetadata, enumerable: true });
      rows.push(row);
    }
  });
  return {
    columns,
    rows,
    ...(table.shards ? { shards: { ...table.shards } } : {}),
    totalRows,
  };
}

async function applyRerankStage(
  table: EsqlTable,
  argument: string,
  params: unknown,
  state: ExpressionParseState,
  options: EsqlExecutionOptions,
): Promise<EsqlTable> {
  if (options.rerankEnabled === false) throw badRequest("ES|QL RERANK is disabled by [esql.command.rerank.enabled]");
  if (!options.executeRerank) throw badRequest("ES|QL RERANK requires an inference endpoint configured for the [rerank] task");
  const rerankLimit = options.rerankLimit ?? 1_000;
  if (!Number.isSafeInteger(rerankLimit) || rerankLimit < 1) {
    throw badRequest("ES|QL RERANK row limit must be a positive integer");
  }
  const parsed = parseRerankStage(argument, params, state);
  const rows = table.rows.slice(0, rerankLimit);
  const inputs: Array<{ row: number; text: string }> = [];
  const evaluation = evaluationOptions(state, table.columns);
  for (let rowPosition = 0; rowPosition < rows.length; rowPosition += 1) {
    const row = rows[rowPosition]!;
    for (const field of parsed.fields) {
      const value = evaluate(field, row, evaluation);
      for (const item of expressionValues(value)) {
        if (item === null || item === undefined || item === "") continue;
        if (typeof item !== "string") {
          throw badRequest("ES|QL RERANK fields must evaluate to strings or null values");
        }
        inputs.push({ row: rowPosition, text: item });
      }
    }
  }
  const scores: Array<number | null> = rows.map(() => null);
  for (let offset = 0; offset < inputs.length; offset += 10) {
    const batch = inputs.slice(offset, offset + 10);
    const rerankResponse: { rerank: Array<{ index: number; relevance_score: number }> } = await options.executeRerank(
      parsed.inferenceId,
      parsed.query,
      batch.map(({ text }) => text),
      parsed.timeoutMs,
    );
    for (const result of rerankResponse.rerank) {
      if (!Number.isSafeInteger(result.index) || result.index < 0 || result.index >= batch.length
        || typeof result.relevance_score !== "number" || !Number.isFinite(result.relevance_score)) {
        throw badRequest("ES|QL RERANK inference returned an invalid score result");
      }
      const rowPosition = batch[result.index]!.row;
      scores[rowPosition] = scores[rowPosition] === null
        ? result.relevance_score
        : Math.max(scores[rowPosition]!, result.relevance_score);
    }
  }
  for (let rowPosition = 0; rowPosition < rows.length; rowPosition += 1) {
    assignFieldValue(rows[rowPosition]!, parsed.outputColumn, scores[rowPosition]);
  }
  const columns = table.columns.some(({ name }) => name === parsed.outputColumn)
    ? table.columns.map((column) => column.name === parsed.outputColumn ? { ...column, type: "double" } : { ...column })
    : [...table.columns.map((column) => ({ ...column })), { name: parsed.outputColumn, type: "double" }];
  return {
    ...table,
    columns,
    rows,
    totalRows: rows.length,
  };
}

async function applyCompletionStage(
  table: EsqlTable,
  argument: string,
  params: unknown,
  state: ExpressionParseState,
  options: EsqlExecutionOptions,
): Promise<EsqlTable> {
  if (options.completionEnabled === false) throw badRequest("ES|QL COMPLETION is disabled by [esql.command.completion.enabled]");
  if (!options.executeCompletion) throw badRequest("ES|QL COMPLETION requires an inference endpoint configured for the [completion] task");
  const completionLimit = options.completionLimit ?? 100;
  if (!Number.isSafeInteger(completionLimit) || completionLimit < 1) {
    throw badRequest("ES|QL COMPLETION row limit must be a positive integer");
  }
  const parsed = parseCompletionStage(argument, params, state);
  const rows = table.rows.slice(0, completionLimit);
  const evaluation = evaluationOptions(state, table.columns);
  for (const row of rows) {
    const prompt = evaluate(parsed.prompt, row, evaluation);
    if (prompt === null || prompt === undefined) {
      assignFieldValue(row, parsed.outputColumn, null);
      continue;
    }
    if (typeof prompt !== "string") throw badRequest("ES|QL COMPLETION prompt must evaluate to a string or null value");
    const completion = await options.executeCompletion(parsed.inferenceId, prompt, parsed.timeoutMs);
    if (typeof completion !== "string") throw badRequest("ES|QL COMPLETION inference returned an invalid result");
    assignFieldValue(row, parsed.outputColumn, completion);
  }
  const columns = table.columns.some(({ name }) => name === parsed.outputColumn)
    ? table.columns.map((column) => column.name === parsed.outputColumn ? { ...column, type: "keyword" } : { ...column })
    : [...table.columns.map((column) => ({ ...column })), { name: parsed.outputColumn, type: "keyword" }];
  return {
    ...table,
    columns,
    rows,
    totalRows: rows.length,
  };
}

function denseVectorEndpointTaskSupported(taskType: string, inputType: "text" | "image"): boolean {
  return inputType === "image" ? taskType === "embedding" : taskType === "embedding" || taskType === "text_embedding";
}

function resolveDenseVectorInferenceId(
  engine: ElasticsearchEngine,
  options: EsqlExecutionOptions,
  parsed: ParsedDenseVectorStage,
): { inferenceId: string; taskType: "embedding" | "text_embedding" } {
  const clusterDefault = options.denseVectorDefaultInferenceId
    ?? engine.getEffectiveClusterSetting("esql.command.dense_vector.default_inference_id");
  const configuredDefault = typeof clusterDefault === "string" ? clusterDefault : "";
  const explicitInferenceId = parsed.inferenceId ?? (configuredDefault.length > 0 ? configuredDefault : undefined);
  if (parsed.inputType === "image" && explicitInferenceId === undefined) {
    throw badRequest("Option [type] with value [image] in DENSE_VECTOR requires option [inference_id]");
  }
  if (explicitInferenceId !== undefined) {
    const endpoint = engine.getInferenceEndpoint(explicitInferenceId);
    if (!denseVectorEndpointTaskSupported(endpoint.task_type, parsed.inputType)) {
      const supported = parsed.inputType === "image" ? "[embedding]" : "[text_embedding, embedding]";
      throw badRequest(
        `cannot use inference endpoint [${explicitInferenceId}] with task type [${endpoint.task_type}] within a DENSE_VECTOR command. `
          + `Only inference endpoints with the task type ${supported} are supported`,
      );
    }
    return { inferenceId: explicitInferenceId, taskType: endpoint.task_type as "embedding" | "text_embedding" };
  }

  const candidates = [".jina-embeddings-v5-text-small", ".multilingual-e5-small-elasticsearch"];
  const endpoints = new Map(engine.getInferenceEndpoints().map((endpoint) => [endpoint.inference_id, endpoint]));
  const failures: string[] = [];
  for (const candidate of candidates) {
    const endpoint = endpoints.get(candidate);
    if (!endpoint) {
      failures.push(`[${candidate}]: unresolved inference [${candidate}]`);
      continue;
    }
    if (!denseVectorEndpointTaskSupported(endpoint.task_type, parsed.inputType)) {
      failures.push(`[${candidate}]: task type [${endpoint.task_type}] is not supported`);
      continue;
    }
    return { inferenceId: candidate, taskType: endpoint.task_type as "embedding" | "text_embedding" };
  }
  throw badRequest(
    `no inference endpoint is available for the DENSE_VECTOR command: ${failures.join("; ")}. `
      + "Specify an endpoint using the [inference_id] option.",
  );
}

function formatDenseVectorWarning(query: string, position: number, warning: string): string {
  if (warning.startsWith("multi_value:")) {
    return `${warningLocation(query, position)}[DENSE_VECTOR] input column [${warning.slice("multi_value:".length)}] contained multiple values; only the first value was embedded`;
  }
  return `${warningLocation(query, position)}[DENSE_VECTOR] ${warning}`;
}

async function applyDenseVectorStage(
  engine: ElasticsearchEngine,
  table: EsqlTable,
  argument: string,
  params: unknown,
  state: ExpressionParseState,
  options: EsqlExecutionOptions,
): Promise<{ table: EsqlTable; warnings: string[] }> {
  const enabled = options.denseVectorEnabled
    ?? engine.getEffectiveClusterSetting("esql.command.dense_vector.enabled") !== false;
  if (!enabled) throw badRequest("ES|QL DENSE_VECTOR is disabled by [esql.command.dense_vector.enabled]");
  const limit = options.denseVectorLimit
    ?? Number(engine.getEffectiveClusterSetting("esql.command.dense_vector.limit") ?? 1_000);
  if (!Number.isSafeInteger(limit) || limit < 1) {
    throw badRequest("ES|QL DENSE_VECTOR row limit must be a positive integer");
  }

  const parsed = parseDenseVectorStage(argument, params, state);
  for (const field of parsed.fields) {
    const column = table.columns.find((candidate) => candidate.name === field);
    if (!column) throw badRequest(`Unknown column [${field}]`);
    if (column.type !== "text" && column.type !== "keyword") {
      throw badRequest(`DENSE_VECTOR field [${field}] must be [text] or [keyword], found [${column.type}]`);
    }
  }
  const endpoint = resolveDenseVectorInferenceId(engine, options, parsed);
  for (const outputColumn of parsed.outputColumns) {
    (state.vectorInferenceIdsByField ??= new Map()).set(outputColumn, new Set([endpoint.inferenceId]));
  }
  if (!options.executeDenseVector) {
    throw new ApiError(503, "inference_exception", "DENSE_VECTOR requires a configured embedding inference executor");
  }

  const clusterSettings = engine.getClusterSettings();
  const batchSettingName = "esql.command.dense_vector.batch_size";
  const batchSizeExplicit = options.denseVectorBatchSizeExplicit
    ?? (Object.hasOwn(clusterSettings.transient, batchSettingName)
      || Object.hasOwn(clusterSettings.persistent, batchSettingName));
  const configuredBatchSize = options.denseVectorBatchSize
    ?? Number(engine.getEffectiveClusterSetting(batchSettingName) ?? 20);
  const batchSize = batchSizeExplicit
    ? configuredBatchSize
    : endpoint.inferenceId === ".multilingual-e5-small-elasticsearch" ? 10 : 16;
  if (!Number.isSafeInteger(batchSize) || batchSize < 1 || batchSize > 1_000) {
    throw badRequest("ES|QL DENSE_VECTOR batch size must be between [1] and [1000]");
  }

  const rows = table.rows.slice(0, limit).map(cloneEsqlRow);
  const warnings: string[] = [];
  const warningKeys = new Set<string>();
  const outputValues = parsed.outputColumns.map(() => rows.map((): number[] | null => null));
  const maximumOutstandingRequests = 50;
  for (let fieldIndex = 0; fieldIndex < parsed.fields.length; fieldIndex += 1) {
    const field = parsed.fields[fieldIndex]!;
    const inputs: Array<{ row: number; value: string }> = [];
    for (let rowPosition = 0; rowPosition < rows.length; rowPosition += 1) {
      let value = sourceField(rows[rowPosition]!, field);
      if (Array.isArray(value)) {
        if (value.length > 1) warningKeys.add(`multi_value:${field}`);
        value = value[0] ?? null;
      }
      if (value === null || value === undefined) continue;
      if (typeof value !== "string") {
        throw badRequest(`ES|QL DENSE_VECTOR field [${field}] must evaluate to strings or null values`);
      }
      if (parsed.inputType === "image" && !/^data:[^/]+\/[\w.+-]+;base64,/.test(value.slice(0, 257))) {
        throw badRequest(`ES|QL DENSE_VECTOR image input field [${field}] must contain base64 image data URIs`);
      }
      inputs.push({ row: rowPosition, value });
    }

    const batches = Array.from({ length: Math.ceil(inputs.length / batchSize) }, (_, batchIndex) =>
      inputs.slice(batchIndex * batchSize, (batchIndex + 1) * batchSize));
    let nextBatch = 0;
    await Promise.all(Array.from({ length: Math.min(maximumOutstandingRequests, batches.length) }, async () => {
      while (nextBatch < batches.length) {
        const batchIndex = nextBatch++;
        const batch = batches[batchIndex]!;
        try {
          const vectors = await options.executeDenseVector!(
            endpoint.inferenceId,
            parsed.inputType,
            batch.map(({ value }) => value),
            parsed.timeoutMs,
          );
          if (vectors.length !== batch.length) {
            throw new ApiError(502, "inference_exception", "embedding inference service returned an unexpected number of dense vectors");
          }
          for (let vectorIndex = 0; vectorIndex < vectors.length; vectorIndex += 1) {
            const vector = vectors[vectorIndex];
            if (!Array.isArray(vector) || vector.length === 0
              || vector.some((component) => typeof component !== "number" || !Number.isFinite(component))) {
              throw new ApiError(502, "inference_exception", "embedding inference service returned an invalid dense vector");
            }
            outputValues[fieldIndex]![batch[vectorIndex]!.row] = [...vector];
          }
        } catch (error) {
          const reason = error instanceof Error ? error.message : String(error);
          warnings.push(`inference request for [${field}] failed for [${batch.length}] rows: ${reason}; generated vectors are null`);
        }
      }
    }));
  }
  warnings.push(...warningKeys);

  for (let rowPosition = 0; rowPosition < rows.length; rowPosition += 1) {
    for (let columnIndex = 0; columnIndex < parsed.outputColumns.length; columnIndex += 1) {
      assignFieldValue(rows[rowPosition]!, parsed.outputColumns[columnIndex]!, outputValues[columnIndex]![rowPosition]);
    }
  }
  const columns = table.columns.map((column) => ({ ...column }));
  for (let index = 0; index < parsed.outputColumns.length; index += 1) {
    const name = parsed.outputColumns[index]!;
    const existing = columns.findIndex((column) => column.name === name);
    if (existing >= 0) columns[existing] = { name, type: "dense_vector" };
    else columns.push({ name, type: "dense_vector" });
  }
  return {
    table: {
      ...table,
      columns,
      rows,
      totalRows: rows.length,
    },
    warnings,
  };
}

function vectorMappingOfTypes(
  mappings: Record<string, unknown> | undefined,
  field: string,
  acceptedTypes: ReadonlySet<string>,
): Record<string, unknown> | undefined {
  if (!mappings) return undefined;
  let mapping: Record<string, unknown> = mappings;
  for (const segment of field.split(".")) {
    const properties = mapping.properties !== null && typeof mapping.properties === "object" && !Array.isArray(mapping.properties)
      ? mapping.properties as Record<string, unknown> : {};
    const fields = mapping.fields !== null && typeof mapping.fields === "object" && !Array.isArray(mapping.fields)
      ? mapping.fields as Record<string, unknown> : {};
    const raw = Object.hasOwn(properties, segment) ? properties[segment] : fields[segment];
    if (raw === null || typeof raw !== "object" || Array.isArray(raw)) return undefined;
    mapping = raw as Record<string, unknown>;
  }
  if (mapping.type === "alias" && typeof mapping.path === "string") {
    return vectorMappingOfTypes(mappings, mapping.path, acceptedTypes);
  }
  return acceptedTypes.has(String(mapping.type)) ? mapping : undefined;
}

function denseVectorMapping(mappings: Record<string, unknown> | undefined, field: string): Record<string, unknown> | undefined {
  return vectorMappingOfTypes(mappings, field, new Set(["dense_vector"]));
}

function knnVectorMapping(mappings: Record<string, unknown> | undefined, field: string): Record<string, unknown> | undefined {
  return vectorMappingOfTypes(mappings, field, new Set(["dense_vector", "semantic_text"]));
}

interface ParsedEsqlKnnCall {
  field: Expr;
  query: Expr;
  k: number;
  boost: number;
  minCandidates: number;
  visitPercentage?: number;
  rescoreOversample?: number;
  similarity?: number;
  similarityFunction?: string;
}

interface EsqlKnnCallResult {
  selected: Set<number>;
  scores: Map<number, number>;
  allScores?: Map<number, number>;
}

function parseEsqlKnnCall(expression: Extract<Expr, { kind: "call" }>, defaultK: number): ParsedEsqlKnnCall {
  if (expression.args.length < 2 || expression.args.length > 3) {
    throw badRequest("ES|QL KNN requires a dense vector field, a query vector, and optional options");
  }
  const field = expression.args[0]!;
  const query = expression.args[1]!;
  let values: Record<string, unknown> = {};
  const options = expression.args[2];
  if (options !== undefined) {
    if (options.kind !== "map" || !isConstantExpression(options)) throw badRequest("ES|QL KNN options must be a constant object");
    const evaluated = evaluate(options, {}, {});
    if (evaluated === null || typeof evaluated !== "object" || Array.isArray(evaluated)) {
      throw badRequest("ES|QL KNN options must be an object");
    }
    values = evaluated as Record<string, unknown>;
  }
  const normalized = new Map(Object.entries(values).map(([name, value]) => [name.toLowerCase(), value]));
  const supported = new Set(["k", "boost", "min_candidates", "visit_percentage", "similarity", "rescore_oversample", "similarity_function"]);
  const unsupported = [...normalized.keys()].find((name) => !supported.has(name));
  if (unsupported) throw badRequest(`ES|QL KNN does not support option [${unsupported}]`);
  const rawK = normalized.get("k") ?? defaultK;
  if (typeof rawK !== "number" || !Number.isSafeInteger(rawK) || rawK < 1 || rawK > 10_000) {
    throw badRequest("ES|QL KNN [k] must be a positive integer no greater than [10000]");
  }
  const boost = normalized.get("boost") ?? 1;
  if (typeof boost !== "number" || !Number.isFinite(boost) || boost < 0) throw badRequest("ES|QL KNN [boost] must be a non-negative number");
  const minCandidates = normalized.get("min_candidates") ?? Math.min(10_000, Math.max(rawK, Math.ceil(rawK * 1.5)));
  if (typeof minCandidates !== "number" || !Number.isSafeInteger(minCandidates) || minCandidates < rawK || minCandidates > 10_000) {
    throw badRequest(`ES|QL KNN [min_candidates] must be an integer between [${rawK}] and [10000]`);
  }
  const similarity = normalized.get("similarity");
  if (similarity !== undefined && (typeof similarity !== "number" || !Number.isFinite(similarity))) {
    throw badRequest("ES|QL KNN [similarity] must be a number");
  }
  const visitPercentage = normalized.get("visit_percentage");
  if (visitPercentage !== undefined && (typeof visitPercentage !== "number" || !Number.isFinite(visitPercentage)
    || visitPercentage < 0 || visitPercentage > 100)) {
    throw badRequest("ES|QL KNN [visit_percentage] must be a number between [0] and [100]");
  }
  const oversample = normalized.get("rescore_oversample");
  if (oversample !== undefined && (typeof oversample !== "number" || !Number.isFinite(oversample) || oversample <= 0)) {
    throw badRequest("ES|QL KNN [rescore_oversample] must be a positive number");
  }
  const rawSimilarityFunction = normalized.get("similarity_function");
  const similarityFunction = rawSimilarityFunction === undefined ? undefined
    : typeof rawSimilarityFunction === "string" ? rawSimilarityFunction.toLowerCase() : undefined;
  if (rawSimilarityFunction !== undefined && (!similarityFunction
    || !["cosine", "dot_product", "l2_norm", "max_inner_product"].includes(similarityFunction))) {
    throw badRequest("ES|QL KNN [similarity_function] must be [cosine], [dot_product], [l2_norm], or [max_inner_product]");
  }
  return {
    field,
    query,
    k: rawK,
    boost,
    minCandidates,
    ...(visitPercentage === undefined ? {} : { visitPercentage: visitPercentage as number }),
    ...(oversample === undefined ? {} : { rescoreOversample: oversample as number }),
    ...(similarity === undefined ? {} : { similarity: similarity as number }),
    ...(similarityFunction === undefined ? {} : { similarityFunction }),
  };
}

function esqlKnnCalls(expression: Expr, calls: Array<Extract<Expr, { kind: "call" }>> = []): Array<Extract<Expr, { kind: "call" }>> {
  if (expression.kind === "call") {
    if (expression.name.toUpperCase() === "KNN") calls.push(expression);
    for (const argument of expression.args) esqlKnnCalls(argument, calls);
  } else if (expression.kind === "list" || expression.kind === "tuple") expression.values.forEach((value) => esqlKnnCalls(value, calls));
  else if (expression.kind === "map") expression.entries.forEach((entry) => esqlKnnCalls(entry.value, calls));
  else if (expression.kind === "unary" || expression.kind === "cast" || expression.kind === "is_null") esqlKnnCalls(expression.value, calls);
  else if (expression.kind === "binary") {
    esqlKnnCalls(expression.left, calls);
    esqlKnnCalls(expression.right, calls);
  } else if (expression.kind === "between") {
    esqlKnnCalls(expression.value, calls);
    esqlKnnCalls(expression.lower, calls);
    esqlKnnCalls(expression.upper, calls);
  } else if (expression.kind === "case") {
    for (const branch of expression.branches) {
      esqlKnnCalls(branch.when, calls);
      esqlKnnCalls(branch.then, calls);
    }
    if (expression.otherwise) esqlKnnCalls(expression.otherwise, calls);
  }
  return calls;
}

function esqlMatchCalls(expression: Expr, calls: Array<Extract<Expr, { kind: "call" }>> = []): Array<Extract<Expr, { kind: "call" }>> {
  if (expression.kind === "call") {
    if (expression.name.toUpperCase() === "MATCH") calls.push(expression);
    for (const argument of expression.args) esqlMatchCalls(argument, calls);
  } else if (expression.kind === "list" || expression.kind === "tuple") expression.values.forEach((value) => esqlMatchCalls(value, calls));
  else if (expression.kind === "map") expression.entries.forEach((entry) => esqlMatchCalls(entry.value, calls));
  else if (expression.kind === "unary" || expression.kind === "cast" || expression.kind === "is_null") esqlMatchCalls(expression.value, calls);
  else if (expression.kind === "binary") {
    esqlMatchCalls(expression.left, calls);
    esqlMatchCalls(expression.right, calls);
  } else if (expression.kind === "between") {
    esqlMatchCalls(expression.value, calls);
    esqlMatchCalls(expression.lower, calls);
    esqlMatchCalls(expression.upper, calls);
  } else if (expression.kind === "case") {
    for (const branch of expression.branches) {
      esqlMatchCalls(branch.when, calls);
      esqlMatchCalls(branch.then, calls);
    }
    if (expression.otherwise) esqlMatchCalls(expression.otherwise, calls);
  }
  return calls;
}

function esqlFullTextCalls(expression: Expr, calls: Array<Extract<Expr, { kind: "call" }>> = []): Array<Extract<Expr, { kind: "call" }>> {
  if (expression.kind === "call") {
    if (["MATCH", "QSTR", "KQL"].includes(expression.name.toUpperCase())) calls.push(expression);
    for (const argument of expression.args) esqlFullTextCalls(argument, calls);
  } else if (expression.kind === "list" || expression.kind === "tuple") expression.values.forEach((value) => esqlFullTextCalls(value, calls));
  else if (expression.kind === "map") expression.entries.forEach((entry) => esqlFullTextCalls(entry.value, calls));
  else if (expression.kind === "unary" || expression.kind === "cast" || expression.kind === "is_null") esqlFullTextCalls(expression.value, calls);
  else if (expression.kind === "binary") {
    esqlFullTextCalls(expression.left, calls);
    esqlFullTextCalls(expression.right, calls);
  } else if (expression.kind === "between") {
    esqlFullTextCalls(expression.value, calls);
    esqlFullTextCalls(expression.lower, calls);
    esqlFullTextCalls(expression.upper, calls);
  } else if (expression.kind === "case") {
    for (const branch of expression.branches) {
      esqlFullTextCalls(branch.when, calls);
      esqlFullTextCalls(branch.then, calls);
    }
    if (expression.otherwise) esqlFullTextCalls(expression.otherwise, calls);
  }
  return calls;
}

function esqlExpressionFields(expression: Expr, fields: string[] = []): string[] {
  if (expression.kind === "field") fields.push(expression.name);
  else if (expression.kind === "list" || expression.kind === "tuple") expression.values.forEach((value) => esqlExpressionFields(value, fields));
  else if (expression.kind === "map") expression.entries.forEach((entry) => esqlExpressionFields(entry.value, fields));
  else if (expression.kind === "unary" || expression.kind === "cast" || expression.kind === "is_null") esqlExpressionFields(expression.value, fields);
  else if (expression.kind === "binary") {
    esqlExpressionFields(expression.left, fields);
    esqlExpressionFields(expression.right, fields);
  } else if (expression.kind === "between") {
    esqlExpressionFields(expression.value, fields);
    esqlExpressionFields(expression.lower, fields);
    esqlExpressionFields(expression.upper, fields);
  } else if (expression.kind === "call") expression.args.forEach((argument) => esqlExpressionFields(argument, fields));
  else if (expression.kind === "case") {
    for (const branch of expression.branches) {
      esqlExpressionFields(branch.when, fields);
      esqlExpressionFields(branch.then, fields);
    }
    if (expression.otherwise) esqlExpressionFields(expression.otherwise, fields);
  }
  return fields;
}

function constantEsqlValue(expression: Expr): { constant: true; value: unknown } | { constant: false } {
  if (expression.kind === "literal") return { constant: true, value: expression.value };
  if (expression.kind === "list" || expression.kind === "tuple") {
    const values = expression.values.map(constantEsqlValue);
    return values.every((item) => item.constant)
      ? { constant: true, value: values.map((item) => item.value) }
      : { constant: false };
  }
  if (expression.kind === "map") {
    const value: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
    for (const entry of expression.entries) {
      const item = constantEsqlValue(entry.value);
      if (!item.constant) return { constant: false };
      value[entry.key] = item.value;
    }
    return { constant: true, value };
  }
  if (expression.kind === "unary" && (expression.operator === "+" || expression.operator === "-")) {
    const item = constantEsqlValue(expression.value);
    if (item.constant && typeof item.value === "number") {
      return { constant: true, value: expression.operator === "-" ? -item.value : item.value };
    }
  }
  return { constant: false };
}

function esqlQueryTargetMatchesField(target: string, field: string): boolean {
  const pattern = target.replace(/\^[0-9]+(?:\.[0-9]+)?$/u, "");
  const escaped = pattern.replace(/[.+^${}()|[\]\\]/gu, "\\$&").replace(/\*/gu, ".*").replace(/\?/gu, ".");
  return new RegExp(`^${escaped}$`, "u").test(field);
}

function validateEsqlSemanticMatchFields(
  command: string,
  argument: string,
  params: unknown,
  state: ExpressionParseState,
  columns: EsqlColumn[],
): void {
  if (command !== "WHERE" && command !== "EVAL") return;
  const parseState = { ...state };
  const expressions = command === "WHERE"
    ? [parseExpression(argument, params, parseState)]
    : splitTopLevel(argument, ",").map((item) => parseNamedExpression(item, params, parseState).expression);
  const semanticFields = new Set(columns.filter((column) => column.type === "semantic").map((column) => column.name));
  for (const expression of expressions) {
    for (const call of esqlFullTextCalls(expression)) {
      const name = call.name.toUpperCase();
      if (name === "MATCH") {
        const field = call.args[0] && esqlExpressionFields(call.args[0]).find((name) => semanticFields.has(name));
        if (field) throw badRequest(`ES|QL does not support querying semantic field [${field}]`);
        continue;
      }
      const query = call.args[0] ? constantEsqlValue(call.args[0]) : { constant: false as const };
      const options = call.args[1] ? constantEsqlValue(call.args[1]) : { constant: true as const, value: {} };
      const optionValues = options.constant ? esqlRecord(options.value) : undefined;
      if (!query.constant || typeof query.value !== "string" || !optionValues) continue;
      const targets = name === "QSTR"
        ? queryStringFieldTargets(query.value, optionValues)
        : queryFieldTargets(compileEsqlKqlQuery(query.value, optionValues, undefined, {}, columns));
      const field = [...semanticFields].find((semanticField) => targets.some((target) => esqlQueryTargetMatchesField(target, semanticField)));
      if (field) throw badRequest(`ES|QL does not support querying semantic field [${field}]`);
    }
  }
}

function esqlSemanticTextMapping(mappings: Record<string, unknown>, field: string): Record<string, unknown> | undefined {
  let current: Record<string, unknown> = mappings;
  for (const segment of field.split(".")) {
    const properties = esqlRecord(current.properties);
    const child = properties ? esqlRecord(ownValue(properties, segment)) : undefined;
    if (!child) return undefined;
    current = child;
  }
  return current.type === "semantic_text" ? current : undefined;
}

function esqlIndexSetting(settings: Record<string, unknown>, name: string): unknown {
  if (settings[name] !== undefined) return settings[name];
  let value: unknown = settings;
  for (const segment of name.split(".")) {
    const record = esqlRecord(value);
    if (!record) return undefined;
    value = record[segment];
  }
  return value;
}

function esqlSemanticTextMatchCalls(expression: Expr, columns: EsqlColumn[]): Array<Extract<Expr, { kind: "call" }>> {
  const semanticTextFields = new Set(columns.filter((column) => column.type === "semantic_text").map((column) => column.name));
  return esqlMatchCalls(expression).filter((call) => call.args[0]?.kind === "field" && semanticTextFields.has(call.args[0].name));
}

function replaceEsqlSemanticTextMatchCalls(
  expression: Expr,
  rowIndex: number,
  results: Map<Extract<Expr, { kind: "call" }>, EsqlKnnCallResult>,
): Expr {
  if (expression.kind === "call") {
    const result = results.get(expression);
    if (result) return { kind: "literal", value: result.selected.has(rowIndex) };
    return { ...expression, args: expression.args.map((argument) => replaceEsqlSemanticTextMatchCalls(argument, rowIndex, results)) };
  }
  if (expression.kind === "list" || expression.kind === "tuple") return { ...expression, values: expression.values.map((value) => replaceEsqlSemanticTextMatchCalls(value, rowIndex, results)) };
  if (expression.kind === "map") return {
    ...expression,
    entries: expression.entries.map((entry) => ({ key: entry.key, value: replaceEsqlSemanticTextMatchCalls(entry.value, rowIndex, results) })),
  };
  if (expression.kind === "unary" || expression.kind === "cast" || expression.kind === "is_null") {
    return { ...expression, value: replaceEsqlSemanticTextMatchCalls(expression.value, rowIndex, results) };
  }
  if (expression.kind === "binary") return {
    ...expression,
    left: replaceEsqlSemanticTextMatchCalls(expression.left, rowIndex, results),
    right: replaceEsqlSemanticTextMatchCalls(expression.right, rowIndex, results),
  };
  if (expression.kind === "between") return {
    ...expression,
    value: replaceEsqlSemanticTextMatchCalls(expression.value, rowIndex, results),
    lower: replaceEsqlSemanticTextMatchCalls(expression.lower, rowIndex, results),
    upper: replaceEsqlSemanticTextMatchCalls(expression.upper, rowIndex, results),
  };
  if (expression.kind === "case") return {
    ...expression,
    branches: expression.branches.map((branch) => ({
      when: replaceEsqlSemanticTextMatchCalls(branch.when, rowIndex, results),
      then: replaceEsqlSemanticTextMatchCalls(branch.then, rowIndex, results),
    })),
    ...(expression.otherwise ? { otherwise: replaceEsqlSemanticTextMatchCalls(expression.otherwise, rowIndex, results) } : {}),
  };
  return expression;
}

function esqlSemanticMatchPrefilter(
  expression: Expr,
  semanticCalls: Set<Extract<Expr, { kind: "call" }>>,
): Expr | undefined {
  if (expression.kind === "binary" && expression.operator.toUpperCase() === "AND") {
    const left = esqlSemanticMatchPrefilter(expression.left, semanticCalls);
    const right = esqlSemanticMatchPrefilter(expression.right, semanticCalls);
    if (left && right) return { kind: "binary", operator: "AND", left, right };
    return left ?? right;
  }
  return esqlMatchCalls(expression).some((call) => semanticCalls.has(call)) ? undefined : expression;
}

async function esqlSemanticTextQueryVector(
  inferenceId: string,
  query: string,
  state: ExpressionParseState,
  options: EsqlExecutionOptions,
): Promise<SemanticTextVector> {
  if (!options.executeSemanticTextInference) {
    throw badRequest("ES|QL MATCH on semantic_text fields requires a configured inference endpoint");
  }
  const cacheKey = JSON.stringify([inferenceId, query, 30_000]);
  const cache = state.semanticTextInferenceCache ??= new Map<string, Promise<SemanticTextVector>>();
  let pending = cache.get(cacheKey);
  if (!pending) {
    pending = options.executeSemanticTextInference(inferenceId, query, 30_000);
    cache.set(cacheKey, pending);
  }
  return pending;
}

async function evaluateEsqlSemanticTextMatchCall(
  engine: ElasticsearchEngine,
  table: EsqlTable,
  field: string,
  inferenceIndices: Array<{ name: string; mappings: Record<string, unknown>; settings: Record<string, unknown>; inferenceId: string }>,
  queryVector: SemanticTextVector,
  eligibleRows: Set<number>,
  k: number,
  boost: number,
): Promise<EsqlKnnCallResult> {
  const rowsByIndexAndId = new Map<string, Map<string, number[]>>();
  table.rows.forEach((row, rowIndex) => {
    if (!eligibleRows.has(rowIndex)) return;
    const indexName = sourceIndexForEsqlRow(row);
    const id = sourceIdForEsqlRow(row);
    if (!indexName || !id) return;
    const metadata = inferenceIndices.find((index) => index.name === indexName);
    if (!metadata || !esqlSemanticTextMapping(metadata.mappings, field)) return;
    const byId = rowsByIndexAndId.get(indexName) ?? new Map<string, number[]>();
    const rowIndices = byId.get(id) ?? [];
    rowIndices.push(rowIndex);
    byId.set(id, rowIndices);
    rowsByIndexAndId.set(indexName, byId);
  });

  const candidates: Array<{ rowIndex: number; score: number; index: string; id: string }> = [];
  const numCandidates = Math.min(10_000, Math.max(k, Math.ceil(k * 1.5)));
  for (const index of inferenceIndices) {
    const byId = rowsByIndexAndId.get(index.name);
    if (!byId) continue;
    const ids = [...byId.keys()];
    for (let offset = 0; offset < ids.length; offset += 10_000) {
      const idChunk = ids.slice(offset, offset + 10_000);
      const response = engine.search(index.name, {
        query: {
          knn: {
            field,
            query_vector: queryVector,
            k,
            num_candidates: numCandidates,
            boost,
            filter: { ids: { values: idChunk } },
          },
        },
        size: k,
      });
      for (const hit of response.hits.hits) {
        for (const rowIndex of byId.get(hit._id) ?? []) {
          candidates.push({ rowIndex, score: typeof hit._score === "number" ? hit._score : 0, index: index.name, id: hit._id });
        }
      }
    }
  }
  candidates.sort((left, right) => right.score - left.score || left.index.localeCompare(right.index) || left.id.localeCompare(right.id));
  const selected = new Set<number>();
  const scores = new Map<number, number>();
  for (const candidate of candidates) {
    if (selected.size >= k && !selected.has(candidate.rowIndex)) continue;
    selected.add(candidate.rowIndex);
    scores.set(candidate.rowIndex, candidate.score);
  }
  return { selected, scores };
}

async function applySemanticTextMatchWhereStage(
  engine: ElasticsearchEngine,
  table: EsqlTable,
  expression: Expr,
  params: unknown,
  state: ExpressionParseState,
  options: EsqlExecutionOptions,
  indexPatterns: string[],
  stages: EsqlPipelineStage[],
  stage: EsqlPipelineStage,
  defaultK: number,
): Promise<EsqlTable> {
  assertExpressionFields(expression, table.columns);
  const resolvedExpression = await resolveInferenceCalls(expression, state, options);
  const calls = esqlSemanticTextMatchCalls(resolvedExpression, table.columns);
  const indexMetadata = engine.listReadableIndices(indexPatterns.join(","));
  const inferenceIndicesByField = new Map<string, Array<(typeof indexMetadata)[number] & { inferenceId: string }>>();
  for (const call of calls) {
    const field = (call.args[0] as Extract<Expr, { kind: "field" }>).name;
    if (inferenceIndicesByField.has(field)) continue;
    const indices = indexMetadata.flatMap((index) => {
      const mapping = esqlSemanticTextMapping(index.mappings, field);
      if (!mapping) return [];
      const inferenceId = mapping.search_inference_id ?? mapping.inference_id
        ?? esqlIndexSetting(index.settings, "index.semantic_text.default_inference_id")
        ?? options.semanticTextDefaultInferenceId;
      if (typeof inferenceId !== "string" || inferenceId.length === 0) {
        throw badRequest(`semantic_text field [${field}] requires [inference_id] or [index.semantic_text.default_inference_id]`);
      }
      return [{ ...index, inferenceId }];
    });
    inferenceIndicesByField.set(field, indices);
  }
  const vectorCalls = calls.filter((call) => {
    const field = (call.args[0] as Extract<Expr, { kind: "field" }>).name;
    return (inferenceIndicesByField.get(field)?.length ?? 0) > 0;
  });
  const semanticCalls = new Set(vectorCalls);

  const filterExpressions: Expr[] = [];
  const currentPrefilter = esqlSemanticMatchPrefilter(resolvedExpression, semanticCalls);
  if (currentPrefilter && esqlKnnCalls(currentPrefilter).length === 0) filterExpressions.push(currentPrefilter);
  const stagePosition = stages.indexOf(stage);
  const filterParseState = { ...state };
  for (const following of stages.slice(stagePosition + 1)) {
    if (following.command !== "WHERE") break;
    const filterExpression = parseExpression(following.argument, params, filterParseState);
    if (esqlSemanticTextMatchCalls(filterExpression, table.columns).length > 0 || esqlKnnCalls(filterExpression).length > 0) break;
    filterExpressions.push(filterExpression);
  }
  for (const filterExpression of filterExpressions) assertExpressionFields(filterExpression, table.columns);
  const evaluation = evaluationOptions(state, table.columns);
  const eligibleRows = new Set<number>();
  table.rows.forEach((row, rowIndex) => {
    if (filterExpressions.every((filterExpression) => truth(evaluate(filterExpression, row, evaluation)))) eligibleRows.add(rowIndex);
  });

  const results = new Map<Extract<Expr, { kind: "call" }>, EsqlKnnCallResult>();
  for (const call of vectorCalls) {
    const field = (call.args[0] as Extract<Expr, { kind: "field" }>).name;
    const fieldIndices = inferenceIndicesByField.get(field) ?? [];
    if (fieldIndices.length === 0) continue;
    const inferenceId = fieldIndices[0]!.inferenceId;
    if (fieldIndices.some((index) => index.inferenceId !== inferenceId)) {
      throw badRequest(`semantic_text field [${field}] must use a compatible inference endpoint across all selected indices`);
    }
    const queryValue = constantExpressionValue(call.args[1]!);
    if (!queryValue.constant || typeof queryValue.value !== "string") {
      throw badRequest(`ES|QL MATCH query for semantic_text field [${field}] must be a constant string`);
    }
    const optionsValue = call.args[2] ? constantExpressionValue(call.args[2]) : { constant: true, value: {} };
    const matchOptions = optionsValue.constant && optionsValue.value !== null && typeof optionsValue.value === "object" && !Array.isArray(optionsValue.value)
      ? optionsValue.value as Record<string, unknown>
      : {};
    const boost = typeof matchOptions.boost === "number" ? matchOptions.boost : 1;
    const queryVector = await esqlSemanticTextQueryVector(inferenceId, queryValue.value, state, options);
    results.set(call, await evaluateEsqlSemanticTextMatchCall(
      engine,
      table,
      field,
      fieldIndices,
      queryVector,
      eligibleRows,
      defaultK,
      boost,
    ));
  }

  const knnResults = new Map<Extract<Expr, { kind: "call" }>, EsqlKnnCallResult>();
  for (const call of esqlKnnCalls(resolvedExpression)) {
    knnResults.set(call, await evaluateEsqlKnnCall(engine, table, call, state, options, defaultK));
  }

  const scoreColumn = table.columns.some(({ name }) => name === "_score");
  const rows: Array<Record<string, unknown>> = [];
  table.rows.forEach((row, rowIndex) => {
    const replaced = replaceEsqlKnnCalls(
      replaceEsqlSemanticTextMatchCalls(resolvedExpression, rowIndex, results),
      rowIndex,
      knnResults,
    );
    if (!truth(evaluate(replaced, row, evaluation))) return;
    if (scoreColumn) {
      let score = 0;
      for (const result of results.values()) score += result.scores.get(rowIndex) ?? 0;
      for (const result of knnResults.values()) score += result.scores.get(rowIndex) ?? 0;
      row._score = score;
    }
    rows.push(row);
  });
  return { ...table, rows, totalRows: rows.length };
}

function replaceEsqlKnnCalls(
  expression: Expr,
  rowIndex: number,
  results: Map<Extract<Expr, { kind: "call" }>, EsqlKnnCallResult>,
): Expr {
  if (expression.kind === "call") {
    if (expression.name.toUpperCase() === "KNN") {
      return { kind: "literal", value: results.get(expression)?.selected.has(rowIndex) ?? false };
    }
    return { ...expression, args: expression.args.map((argument) => replaceEsqlKnnCalls(argument, rowIndex, results)) };
  }
  if (expression.kind === "list" || expression.kind === "tuple") return { ...expression, values: expression.values.map((value) => replaceEsqlKnnCalls(value, rowIndex, results)) };
  if (expression.kind === "map") return {
    ...expression,
    entries: expression.entries.map((entry) => ({ key: entry.key, value: replaceEsqlKnnCalls(entry.value, rowIndex, results) })),
  };
  if (expression.kind === "unary" || expression.kind === "cast" || expression.kind === "is_null") {
    return { ...expression, value: replaceEsqlKnnCalls(expression.value, rowIndex, results) };
  }
  if (expression.kind === "binary") return {
    ...expression,
    left: replaceEsqlKnnCalls(expression.left, rowIndex, results),
    right: replaceEsqlKnnCalls(expression.right, rowIndex, results),
  };
  if (expression.kind === "between") return {
    ...expression,
    value: replaceEsqlKnnCalls(expression.value, rowIndex, results),
    lower: replaceEsqlKnnCalls(expression.lower, rowIndex, results),
    upper: replaceEsqlKnnCalls(expression.upper, rowIndex, results),
  };
  if (expression.kind === "case") return {
    ...expression,
    branches: expression.branches.map((branch) => ({
      when: replaceEsqlKnnCalls(branch.when, rowIndex, results),
      then: replaceEsqlKnnCalls(branch.then, rowIndex, results),
    })),
    ...(expression.otherwise ? { otherwise: replaceEsqlKnnCalls(expression.otherwise, rowIndex, results) } : {}),
  };
  return expression;
}

function knnThresholdPasses(rawSimilarity: number, similarity: string, threshold: number | undefined): boolean {
  return threshold === undefined || (similarity === "l2_norm" ? rawSimilarity <= threshold : rawSimilarity >= threshold);
}

async function evaluateEsqlKnnCall(
  engine: ElasticsearchEngine,
  table: EsqlTable,
  call: Extract<Expr, { kind: "call" }>,
  state: ExpressionParseState,
  options: EsqlExecutionOptions,
  defaultK: number,
): Promise<EsqlKnnCallResult> {
  const parsed = parseEsqlKnnCall(call, defaultK);
  const fieldType = inferredExpressionType(parsed.field, table.columns);
  if (fieldType !== "dense_vector" && fieldType !== "semantic_text") {
    throw badRequest("ES|QL KNN field must be a dense vector, a dense-backed semantic_text field, or a dense vector expression");
  }
  assertExpressionFields(parsed.field, table.columns);
  assertExpressionFields(parsed.query, table.columns);
  const queryExpression = await resolveInferenceCalls(parsed.query, state, options);
  const evaluation = evaluationOptions(state, table.columns);
  const queryValues = table.rows.map((row) => evaluate(queryExpression, row, evaluation));
  const firstQuery = queryValues[0];
  if (queryValues.some((value) => stableEsqlValue(value) !== stableEsqlValue(firstQuery))) {
    throw badRequest("ES|QL KNN query vector must be constant");
  }
  const results: Array<{ rowIndex: number; score: number; index: string; id: string }> = [];
  const mappingByIndex = new Map<string, Record<string, unknown> | undefined>();
  const mappingForRow = (row: Record<string, unknown>): Record<string, unknown> | undefined => {
    const indexName = sourceIndexForEsqlRow(row);
    if (!indexName || parsed.field.kind !== "field") return undefined;
    if (!mappingByIndex.has(indexName)) {
      const metadata = engine.listReadableIndices(indexName).find((index) => index.name === indexName);
      mappingByIndex.set(indexName, knnVectorMapping(metadata?.mappings, parsed.field.name));
    }
    return mappingByIndex.get(indexName);
  };
  const mappedField = parsed.field.kind === "field";
  const mappedIndices = new Map<string, Array<{ id: string; rows: number[]; mapping: Record<string, unknown> }>>();
  const exactRows: number[] = [];
  table.rows.forEach((row, rowIndex) => {
    const indexName = sourceIndexForEsqlRow(row);
    const id = sourceIdForEsqlRow(row);
    const mapping = mappingForRow(row);
    if (mappedField && mapping && mapping.index !== false && indexName && id) {
      const indexRows = mappedIndices.get(indexName) ?? [];
      let entry = indexRows.find((candidate) => candidate.id === id);
      if (!entry) {
        entry = { id, rows: [], mapping };
        indexRows.push(entry);
        mappedIndices.set(indexName, indexRows);
      }
      entry.rows.push(rowIndex);
    } else exactRows.push(rowIndex);
  });

  const runtimeVectorExpression = !mappedField || (mappedIndices.size === 0
    && table.rows.every((row) => mappingForRow(row) === undefined));
  let inferredSimilarity: string | undefined;
  if (runtimeVectorExpression) {
    const fieldSimilarities = inferenceSimilarities(esqlVectorInferenceIds(parsed.field, state), options);
    const querySimilarities = inferenceSimilarities(esqlVectorInferenceIds(queryExpression, state), options);
    if (fieldSimilarities.size > 1 || querySimilarities.size > 1) {
      throw badRequest("ES|QL KNN vector expression uses inference endpoints with different similarities");
    }
    const fieldSimilarity = fieldSimilarities.values().next().value;
    const querySimilarity = querySimilarities.values().next().value;
    if (fieldSimilarity && querySimilarity && fieldSimilarity !== querySimilarity) {
      throw badRequest(`ES|QL KNN vector expression and query vector use inference endpoints with different similarities [${fieldSimilarity}] and [${querySimilarity}]`);
    }
    inferredSimilarity = fieldSimilarity ?? querySimilarity;
  }

  for (const [indexName, indexRows] of mappedIndices) {
    const mapping = indexRows[0]!.mapping;
    if (parsed.similarityFunction) throw badRequest("ES|QL KNN [similarity_function] is only supported on dense vector expressions");
    const elementType = String(mapping.element_type ?? "float");
    const queryVector = encodedMmrVector(firstQuery, elementType, false, Number(mapping.dims));
    if (!queryVector) throw badRequest("ES|QL KNN query must be a non-empty vector array or encoded vector string");
    const ids = [...new Set(indexRows.map(({ id }) => id))];
    for (let offset = 0; offset < ids.length; offset += 10_000) {
      const idChunk = ids.slice(offset, offset + 10_000);
      const knn: Record<string, unknown> = {
        field: (parsed.field as Extract<Expr, { kind: "field" }>).name,
        query_vector: queryVector,
        k: parsed.k,
        num_candidates: parsed.minCandidates,
        boost: parsed.boost,
        ...(parsed.visitPercentage === undefined ? {} : { visit_percentage: parsed.visitPercentage }),
        ...(parsed.rescoreOversample === undefined ? {} : { rescore_vector: { oversample: parsed.rescoreOversample } }),
        ...(parsed.similarity === undefined ? {} : { similarity: parsed.similarity }),
        filter: { ids: { values: idChunk } },
      };
      const request: Record<string, unknown> = mapping.type === "semantic_text"
        ? { query: { knn }, size: parsed.k }
        : { knn, size: parsed.k };
      const response = engine.search(indexName, request as Parameters<ElasticsearchEngine["search"]>[1]);
      for (const hit of response.hits.hits) {
        const matchingRows = indexRows.find((candidate) => candidate.id === hit._id)?.rows ?? [];
        for (const rowIndex of matchingRows) {
          results.push({ rowIndex, score: typeof hit._score === "number" ? hit._score : 0, index: indexName, id: hit._id });
        }
      }
    }
  }

  for (const rowIndex of exactRows) {
    const row = table.rows[rowIndex]!;
    const mapping = mappingForRow(row);
    const elementType = String(mapping?.element_type ?? "float");
    const dimensions = Number(mapping?.dims);
    const vector = encodedMmrVector(evaluate(parsed.field, row, evaluation), elementType, false, dimensions);
    const queryVector = encodedMmrVector(firstQuery, elementType, false, dimensions);
    if (!vector || !queryVector) continue;
    if (vector.length !== queryVector.length) {
      addEsqlKnnWarning(state, "vectors with different dimensions from the query vector were filtered");
      continue;
    }
    const similarity = parsed.similarityFunction ?? String(mapping?.similarity ?? inferredSimilarity ?? (elementType === "bit" ? "l2_norm" : "cosine"));
    if (!["cosine", "dot_product", "l2_norm", "max_inner_product"].includes(similarity)
      || elementType === "bit" && similarity !== "l2_norm") {
      throw badRequest(`ES|QL KNN does not support [${similarity}] similarity for [${elementType}] vectors`);
    }
    const queryMagnitudeSquared = queryVector.reduce((sum, value) => sum + value * value, 0);
    if (similarity === "cosine" && queryMagnitudeSquared === 0) throw badRequest("ES|QL KNN cosine query vector must not be zero");
    if (similarity === "dot_product" && elementType !== "byte" && !isUnitVector(queryVector, elementType)) {
      throw badRequest("ES|QL KNN dot_product query vector must have unit length");
    }
    if (similarity === "dot_product" && elementType !== "byte" && !isUnitVector(vector, elementType)) {
      addEsqlKnnWarning(state, "non-unit vectors were filtered for dot_product similarity");
      continue;
    }
    const score = vectorSimilarity(queryVector, vector, similarity, elementType, Number(mapping?.dims ?? queryVector.length));
    if (score && knnThresholdPasses(score.rawSimilarity, similarity, parsed.similarity)) {
      results.push({ rowIndex, score: score.score * parsed.boost, index: sourceIndexForEsqlRow(row) ?? "", id: sourceIdForEsqlRow(row) ?? String(rowIndex) });
    }
  }

  results.sort((left, right) => right.score - left.score || left.index.localeCompare(right.index) || left.id.localeCompare(right.id));
  const selected = new Set<number>();
  const scores = new Map<number, number>();
  const allScores = new Map<number, number>();
  for (const result of results) {
    allScores.set(result.rowIndex, result.score);
    if (!runtimeVectorExpression && selected.size >= parsed.k && !selected.has(result.rowIndex)) continue;
    selected.add(result.rowIndex);
    scores.set(result.rowIndex, result.score);
  }
  return { selected, scores, allScores };
}

async function applyKnnWhereStage(
  engine: ElasticsearchEngine,
  table: EsqlTable,
  argument: string,
  params: unknown,
  state: ExpressionParseState,
  options: EsqlExecutionOptions,
  defaultK: number,
): Promise<EsqlTable> {
  const expression = parseExpression(argument, params, state);
  assertExpressionFields(expression, table.columns);
  const resolved = await resolveInferenceCalls(expression, state, options);
  const calls = esqlKnnCalls(resolved);
  const results = new Map<Extract<Expr, { kind: "call" }>, EsqlKnnCallResult>();
  for (const call of calls) results.set(call, await evaluateEsqlKnnCall(engine, table, call, state, options, defaultK));
  const evaluation = evaluationOptions(state, table.columns);
  const rows: Array<Record<string, unknown>> = [];
  const scoreColumn = table.columns.some(({ name }) => name === "_score");
  table.rows.forEach((row, rowIndex) => {
    const withKnnResults = replaceEsqlKnnCalls(resolved, rowIndex, results);
    if (!truth(evaluate(withKnnResults, row, evaluation))) return;
    if (scoreColumn) {
      let score = Number(sourceField(row, "_score"));
      if (!Number.isFinite(score)) score = 0;
      for (const result of results.values()) score += result.scores.get(rowIndex) ?? 0;
      row._score = score;
    }
    rows.push(row);
  });
  return { ...table, rows, totalRows: rows.length };
}

function encodedMmrVector(value: unknown, elementType: string, stored = false, dimensions?: number): number[] | undefined {
  const decode = stored ? storedDenseVector : numericVector;
  if (Array.isArray(value)) return decode(value, elementType, dimensions);
  if (typeof value !== "string") return undefined;
  if ((elementType === "byte" || elementType === "bit") && /^(?:0x)?(?:[0-9a-f]{2})+$/i.test(value)) {
    return decode(value.startsWith("0x") ? value : `0x${value}`, elementType, dimensions);
  }
  return decode(value, elementType, dimensions);
}

function mmrComparisonScore(query: number[], vector: number[]): number | undefined {
  return vectorSimilarity(query, vector, "max_inner_product", "float")?.score;
}

async function applyMmrStage(
  engine: ElasticsearchEngine,
  table: EsqlTable,
  argument: string,
  params: unknown,
  state: ExpressionParseState,
  options: EsqlExecutionOptions,
): Promise<EsqlTable> {
  const parsed = parseMmrStage(argument, params, state);
  const fieldColumn = table.columns.find(({ name }) => name === parsed.field);
  if (!fieldColumn) throw badRequest(`ES|QL field [${parsed.field}] is not available`);
  if (fieldColumn.type !== "dense_vector") throw badRequest("ES|QL MMR diversify field must be a dense vector field");
  if (parsed.queryVector) assertExpressionFields(parsed.queryVector, table.columns);
  if (parsed.queryVector) parsed.queryVector = await resolveInferenceCalls(parsed.queryVector, state, options);

  const mappingByIndex = new Map<string, Record<string, unknown> | undefined>();
  const mappingForRow = (row: Record<string, unknown>): Record<string, unknown> | undefined => {
    const indexName = sourceIndexForEsqlRow(row);
    if (!indexName) return undefined;
    if (!mappingByIndex.has(indexName)) {
      const metadata = engine.listReadableIndices(indexName).find((index) => index.name === indexName);
      mappingByIndex.set(indexName, denseVectorMapping(metadata?.mappings, parsed.field));
    }
    return mappingByIndex.get(indexName);
  };

  const vectors = table.rows.map((row) => {
    const mapping = mappingForRow(row);
    const elementType = String(mapping?.element_type ?? "float");
    const dimensions = Number(mapping?.dims);
    const vector = encodedMmrVector(sourceField(row, parsed.field), elementType, true, dimensions);
    const expectedLength = Number.isSafeInteger(dimensions) && dimensions > 0
      ? elementType === "bit" ? dimensions / 8 : dimensions
      : undefined;
    return vector && (expectedLength === undefined || vector.length === expectedLength) ? vector : undefined;
  });
  let queryVector: number[] | undefined;
  if (parsed.queryVector && table.rows.length > 0) {
    const evaluation = evaluationOptions(state, table.columns);
    for (const row of table.rows) {
      const mapping = mappingForRow(row);
      const elementType = String(mapping?.element_type ?? "float");
      const vector = encodedMmrVector(evaluate(parsed.queryVector, row, evaluation), elementType, false, Number(mapping?.dims));
      if (!vector) throw badRequest("ES|QL MMR query vector must be a non-empty vector array or encoded vector string");
      if (queryVector && (vector.length !== queryVector.length || vector.some((value, index) => value !== queryVector![index]))) {
        throw badRequest("ES|QL MMR query vector must be constant");
      }
      queryVector ??= vector;
    }
  }

  const candidates = vectors.flatMap((vector, index) => vector ? [{ index, vector }] : []);
  if (candidates.length === 0) return { ...table, rows: [], totalRows: 0 };
  if (queryVector && candidates.some(({ vector }) => vector.length !== queryVector!.length)) {
    throw badRequest(`ES|QL MMR query vector dimensions do not match field [${parsed.field}]`);
  }

  const querySimilarities = vectors.map((vector) => vector && queryVector
    ? mmrComparisonScore(vector, queryVector) ?? Number.NEGATIVE_INFINITY
    : 0);
  let first = candidates[0]!;
  if (queryVector) {
    for (const candidate of candidates.slice(1)) {
      if (querySimilarities[candidate.index]! > querySimilarities[first.index]!) first = candidate;
    }
  }

  const selected = new Set<number>([first.index]);
  let previous = first;
  const maximumSimilarity = new Map<number, number>();
  const resultCount = Math.min(parsed.limit, candidates.length);
  while (selected.size < resultCount) {
    let best: typeof candidates[number] | undefined;
    let bestScore = Number.NEGATIVE_INFINITY;
    for (const candidate of candidates) {
      if (selected.has(candidate.index)) continue;
      const similarity = mmrComparisonScore(previous.vector, candidate.vector);
      if (similarity === undefined) continue;
      const maximum = Math.max(maximumSimilarity.get(candidate.index) ?? Number.NEGATIVE_INFINITY, similarity);
      maximumSimilarity.set(candidate.index, maximum);
      const score = parsed.lambda * querySimilarities[candidate.index]!
        - (1 - parsed.lambda) * maximum;
      if (score > bestScore) {
        best = candidate;
        bestScore = score;
      }
    }
    if (!best) break;
    selected.add(best.index);
    previous = best;
  }

  const rows = table.rows.filter((_, index) => selected.has(index));
  return { ...table, rows, totalRows: rows.length };
}

function applyFuseStage(table: EsqlTable, argument: string, state: ExpressionParseState): EsqlTable {
  const fuse = parseFuseStage(argument, state);
  const requiredColumns = [fuse.scoreColumn, fuse.groupColumn, ...fuse.keyColumns];
  for (const name of requiredColumns) assertColumnExists(table.columns, name);
  const scoreType = table.columns.find((column) => column.name === fuse.scoreColumn)!.type;
  if (!["byte", "short", "integer", "long", "unsigned_long", "half_float", "float", "double", "scaled_float"].includes(scoreType)) {
    throw badRequest(`ES|QL FUSE score column [${fuse.scoreColumn}] must have a numeric type`);
  }
  const columns = table.columns.map((column) => column.name === fuse.scoreColumn ? { ...column, type: "double" } : { ...column });
  type FuseEntry = {
    row: Record<string, unknown>;
    key: string;
    group: string;
    groupMultiple: boolean;
    scoreMultiple: boolean;
    score: number | null;
    fusedScore: number | null;
  };
  const entries: FuseEntry[] = table.rows.map((row) => {
    const keyValues = fuse.keyColumns.map((column) => sourceField(row, column) ?? null);
    const key = JSON.stringify(keyValues) ?? "null";
    const rawGroup = sourceField(row, fuse.groupColumn);
    const groupMultiple = Array.isArray(rawGroup);
    const groupValue = groupMultiple ? null : rawGroup;
    const rawScore = sourceField(row, fuse.scoreColumn);
    const scoreMultiple = Array.isArray(rawScore);
    const scoreValue = scoreMultiple ? null : rawScore;
    const score = scoreValue === null || scoreValue === undefined ? null : Number(scoreValue);
    return {
      row,
      key,
      group: groupValue === null || groupValue === undefined ? "null" : JSON.stringify(groupValue) ?? String(groupValue),
      groupMultiple,
      scoreMultiple,
      score: score !== null && Number.isFinite(score) ? score : null,
      fusedScore: null,
    };
  });
  const rowsByGroup = new Map<string, FuseEntry[]>();
  for (const entry of entries) {
    if (entry.groupMultiple) continue;
    const group = rowsByGroup.get(entry.group) ?? [];
    group.push(entry);
    rowsByGroup.set(entry.group, group);
  }
  const fusedScores = new Map<string, number>();
  if (fuse.method === "RRF") {
    for (const [group, groupEntries] of rowsByGroup) {
      const seenKeys = new Set<string>();
      const weight = fuse.weights[String(JSON.parse(group) ?? "null")] ?? 1;
      groupEntries.forEach((entry, position) => {
        if (entry.scoreMultiple) return;
        if (seenKeys.has(entry.key)) return;
        seenKeys.add(entry.key);
        const contribution = weight / (fuse.rankConstant + position + 1);
        fusedScores.set(entry.key, (fusedScores.get(entry.key) ?? 0) + contribution);
      });
    }
  } else {
    for (const [group, groupEntries] of rowsByGroup) {
      let minimum = Infinity;
      let maximum = -Infinity;
      for (const entry of groupEntries) {
        if (entry.scoreMultiple || entry.score === null) continue;
        minimum = Math.min(minimum, entry.score);
        maximum = Math.max(maximum, entry.score);
      }
      if (minimum === Infinity) minimum = maximum = 0;
      const weight = fuse.weights[String(JSON.parse(group) ?? "null")] ?? 1;
      const seenKeys = new Set<string>();
      for (const entry of groupEntries) {
        if (entry.scoreMultiple || entry.score === null || seenKeys.has(entry.key)) continue;
        seenKeys.add(entry.key);
        const normalized = fuse.normalizer === "minmax"
          ? maximum === minimum ? 0 : (entry.score - minimum) / (maximum - minimum)
          : entry.score;
        fusedScores.set(entry.key, (fusedScores.get(entry.key) ?? 0) + normalized * weight);
      }
    }
  }

  const entriesByKey = new Map<string, FuseEntry[]>();
  for (const entry of entries) {
    const grouped = entriesByKey.get(entry.key) ?? [];
    grouped.push(entry);
    entriesByKey.set(entry.key, grouped);
  }
  const mergedRows = new Map<string, Record<string, unknown>>();
  for (const [key, keyEntries] of entriesByKey) {
    const merged: Record<string, unknown> = {};
    for (const column of table.columns) {
      if (column.name === fuse.scoreColumn) continue;
      const value = keyEntries.map((candidate) => sourceField(candidate.row, column.name))
        .find((candidate) => candidate !== undefined && candidate !== null);
      assignFieldValue(merged, column.name, value ?? null);
    }
    assignFieldValue(merged, fuse.scoreColumn,
      keyEntries.some((entry) => entry.groupMultiple || entry.scoreMultiple) ? null : fusedScores.get(key) ?? null);
    mergedRows.set(key, merged);
  }
  return {
    columns,
    rows: [...mergedRows.values()],
    ...(table.shards ? { shards: { ...table.shards } } : {}),
    totalRows: mergedRows.size,
  };
}

function expandEsqlViews(engine: ElasticsearchEngine, query: string): string {
  let expanded = query.trim().replace(/;\s*$/, "");
  for (let depth = 0; depth < 16; depth += 1) {
    const parts = splitPipeline(expanded);
    const source = commandParts(parts[0]!);
    if (source.command !== "FROM") return expanded;
    const { indices } = parseFromCommand(source.argument);
    if (indices.length !== 1 || indices[0]!.includes("*") || indices[0]!.includes("?")) return expanded;
    const view = engine.listEsqlResources("view", indices[0]!)[0];
    if (!view || typeof view.query !== "string") return expanded;
    expanded = [view.query.trim().replace(/;\s*$/, ""), ...parts.slice(1)].filter(Boolean).join(" | ");
  }
  throw badRequest("ES|QL views exceed the maximum expansion depth");
}

export async function executeEsql(
  engine: ElasticsearchEngine,
  query: string,
  options: EsqlExecutionOptions = {},
): Promise<EsqlResult> {
  if (typeof query !== "string" || query.trim().length === 0) throw badRequest("ES|QL request requires a non-empty [query]");
  const started = performance.now();
  const inheritedOptions = options as InternalEsqlExecutionOptions;
  const queryNow = inheritedOptions[esqlQueryNowKey] ?? Date.now();
  const executionOptions: InternalEsqlExecutionOptions = { ...inheritedOptions, [esqlQueryNowKey]: queryNow };
  const initialQuery = parseQuery(query);
  if (initialQuery.stages.filter(({ command }) => command === "FORK").length > 1) {
    throw badRequest("ES|QL queries can contain only one FORK command in a pipeline");
  }
  const expandedQuery = expandEsqlViews(engine, initialQuery.queryText);
  const expanded = parseQuery(expandedQuery);
  const subqueryDepth = (options as InternalEsqlExecutionOptions)[esqlSubqueryDepthKey] ?? 0;
  validateDedupFullTextRestrictions(expanded.stages);
  validateMmrLimitRequirements(expanded.stages);
  const sourceCommand = expanded.sourceCommand;
  const stages = expanded.stages;
  if (containsChangePointCommand(stages)) requireChangePointLicense(engine);
  if (containsEsqlCategorizeCall(stages)) requireEsqlCategorizeLicense(engine);
  validateEsqlCategorizePlacement(stages);
  const source = commandParts(sourceCommand);
  let indexPatterns: string[] = [];
  validatePromqlCollapseStages(source.command, stages);
  validateTimeSeriesInfoStages(source.command, stages);
  const timeZone = initialQuery.timeZone ?? expanded.timeZone ?? options.timeZone ?? "UTC";
  validateEsqlTimeZone(timeZone);
  const spatialLicense = engine.getXPackLicenseInformation();
  const spatialShapeLicenseAllowed = spatialLicense.status === "active"
    && licenseRank(typeof spatialLicense.type === "string" ? spatialLicense.type : undefined) >= licenseRank("platinum");
  const spatialGridWarnings = new Set<string>();
  const knnWarnings = new Set<string>();
  const topSnippetsSettingsByIndex = new Map<string, Record<string, unknown>>();
  const analysisSettingsByIndex = new Map<string, Record<string, unknown>>();
  const state: ExpressionParseState = {
    anonymousParameter: 0,
    queryNow,
    timeZone,
    knnWarnings,
    knnWarningQuery: expandedQuery,
    topSnippetsSettingsForRow: (row) => {
      const indexName = sourceIndexForEsqlRow(row);
      if (!indexName) return {};
      if (!topSnippetsSettingsByIndex.has(indexName)) {
        const sourceMetadata = sourceMetadataForEsqlRow(row);
        const metadata = sourceMetadata ?? engine.listReadableIndices(indexName).find((index) => index.name === indexName);
        topSnippetsSettingsByIndex.set(indexName, metadata?.settings ?? {});
      }
      return topSnippetsSettingsByIndex.get(indexName)!;
    },
    analysisSettingsForRow: (row) => {
      const indexName = sourceIndexForEsqlRow(row);
      if (!indexName) return {};
      if (!analysisSettingsByIndex.has(indexName)) {
        const sourceMetadata = sourceMetadataForEsqlRow(row);
        const metadata = sourceMetadata ?? engine.listReadableIndices(indexName).find((index) => index.name === indexName);
        analysisSettingsByIndex.set(indexName, metadata?.settings ?? {});
      }
      return analysisSettingsByIndex.get(indexName)!;
    },
    analysisSettingsForQuery: () => {
      const indexPattern = indexPatterns[0];
      if (!indexPattern) return {};
      if (engine.getEsqlDatasetForExecution(indexPattern)) return {};
      const metadata = engine.listReadableIndices(indexPattern)[0];
      if (!metadata) return {};
      if (!analysisSettingsByIndex.has(metadata.name)) analysisSettingsByIndex.set(metadata.name, metadata.settings ?? {});
      return analysisSettingsByIndex.get(metadata.name)!;
    },
    runtimeTextAnalyzers: new Map(),
    computedFields: new Set(),
    subqueryResults: new Map(),
    spatialShapeLicenseAllowed,
    spatialGridWarnings,
  };
  if (source.command === "ROW" && /\b(?:MATCH|QSTR|KQL)\s*\(/i.test(source.argument)) {
    state.fullTextMatcher = createEsqlFullTextMatcher(engine, state, []);
  }
  if (source.command === "ROW" && /\bSCORE\s*\(/i.test(source.argument)) {
    state.fullTextScorer = createEsqlFullTextScorer(engine, state, []);
  }
  const firstTimeSeriesStats = source.command === "TS" ? firstTimeSeriesStatsStage(stages) : undefined;
  const needsVectorFields = (options as InternalEsqlExecutionOptions)[esqlIncludeVectorFieldsKey] === true
    || stages.some(({ command, argument }) => command === "MMR"
      || command === "WHERE" && /\bKNN\s*\(/i.test(argument)
      || command === "EVAL" && /\bSCORE\s*\([\s\S]*?\bKNN\s*\(/i.test(argument)
      || /\bV_(?:COSINE|DOT_PRODUCT|HAMMING|L1_NORM|L2_NORM|MAGNITUDE)\s*\(/i.test(argument));
  const partitionPredicate = initialPartitionPredicate(stages, options.params, state);
  if (source.command === "TS") validateTimeSeriesSourceStages(stages, state);
  const maxRows = options.maxRows ?? 1_000_000;
  if (!Number.isSafeInteger(maxRows) || maxRows < 1 || maxRows > 1_000_000) throw badRequest("ES|QL maximum row count must be between 1 and 1000000");
  const maxFillNullFields = options.maxFillNullFields ?? 1_000;
  if (!Number.isSafeInteger(maxFillNullFields) || maxFillNullFields < 1 || maxFillNullFields > 10_000) {
    throw badRequest("ES|QL maximum FILLNULL field count must be between 1 and 10000");
  }
  const maxBranchCount = options.maxBranchCountPerMerge ?? 8;
  if (!Number.isSafeInteger(maxBranchCount) || maxBranchCount < 1) {
    throw badRequest("ES|QL maximum branch count must be a positive integer");
  }
  let table: EsqlTable;
  const sourceWarnings: string[] = [];
  let timeSeriesIndices: ReturnType<ElasticsearchEngine["listReadableIndices"]> = [];
  if (source.command === "ROW") {
    table = await applyExpressionStage(engine, { columns: [], rows: [] }, "ROW", source.argument, options.params, state, options);
  } else if (source.command === "SHOW") {
    if (source.argument.trim().toUpperCase() !== "INFO") throw badRequest("ES|QL SHOW only supports [INFO]");
    const buildInfo = options.buildInfo ?? {
      version: "9.6.0",
      date: new Date(0).toISOString(),
      hash: "typescript-source",
    };
    table = {
      columns: ["version", "date", "hash"].map((name) => ({ name, type: "keyword" })),
      rows: [{ version: buildInfo.version, date: buildInfo.date, hash: buildInfo.hash }],
    };
  } else if (source.command === "PROMQL") {
    const promqlSource = parsePromqlSource(source.argument, options.params, state, true, maxBranchCount);
    indexPatterns.push(promqlSource.indexSelector);
    table = executePromqlSource(promqlSource, options, maxRows);
  } else if (source.command === "TS") {
    const parsedFrom = parseFromCommand(source.argument);
    if (parsedFrom.sources.some((item) => item.kind === "subquery")) {
      throw badRequest("ES|QL TS sources do not support FROM subqueries");
    }
    const { indices, metadata } = parsedFrom;
    indexPatterns = indices;
    const resolvedIndices = engine.listReadableIndices(indices.join(","));
    if (resolvedIndices.length === 0) throw notFound("index_not_found_exception", `no such index [${indices.join(",")}]`);
    timeSeriesIndices = resolvedIndices.filter((index) => lookupIndexMode(index.settings) === "time_series");
    if (timeSeriesIndices.length === 0) throw badRequest("ES|QL TS requires time-series indices");
    table = fetchFromTable(
      engine,
      timeSeriesIndices.map(({ name }) => name),
      metadata,
      options.filter,
      maxRows,
      true,
      stages.some(({ command }) => command === "METRICS_INFO" || command === "TS_INFO"),
      needsVectorFields,
    );
    table.rows.sort((left, right) => Date.parse(String(sourceField(right, "@timestamp") ?? ""))
      - Date.parse(String(sourceField(left, "@timestamp") ?? "")));
  } else {
    const parsedFrom = parseFromCommand(source.argument);
    const { indices, metadata } = parsedFrom;
    indexPatterns = indices;
    table = await fetchFromQuerySources(
      engine,
      parsedFrom.sources,
      metadata,
      options.filter,
      maxRows,
      executionOptions,
      subqueryDepth,
      options.loadDataset,
      needsVectorFields,
      partitionPredicate,
      sourceWarnings,
    );
  }
  const timestampType = table.columns.find((column) => column.name === "@timestamp")?.type;
  if (timestampType !== undefined) state.timestampType = timestampType;
  const profileStages: Array<{ command: string; took: number }> = [];
  const fillNullWarnings: string[] = [];
  const uriPartsWarnings: string[] = [];
  const registeredDomainWarnings: string[] = [];
  const ipLocationWarnings: string[] = [];
  const userAgentWarnings: string[] = [];
  const denseVectorWarnings: string[] = [];
  const timeSeriesInfoWarnings: string[] = [];
  let fillNullTargetCount = 0;
  const applyStage = async (currentTable: EsqlTable, stage: EsqlPipelineStage, allowFork: boolean): Promise<EsqlTable> => {
    const stageStarted = performance.now();
    state.knnWarningPosition = stage.sourcePosition;
    const stageSubqueries = subqueriesInExpressionText(stage.argument);
    if (stageSubqueries.length > 0) {
      if (!["WHERE", "EVAL", "STATS", "INLINE STATS", "FORK"].includes(stage.command)) {
        throw badRequest(`ES|QL IN subqueries are not supported in [${stage.command}]`);
      }
      await prepareEsqlSubqueries(engine, stageSubqueries, state, executionOptions, subqueryDepth);
      validateEsqlStageSubqueries(stage.command, stage.argument, options.params, currentTable.columns, state);
    }
    const previousFullTextMatcher = state.fullTextMatcher;
    const previousFullTextScorer = state.fullTextScorer;
    if (/\b(?:MATCH|QSTR|KQL)\s*\(/i.test(stage.argument)) {
      state.fullTextMatcher = createEsqlFullTextMatcher(engine, state, currentTable.columns);
      if (/\b(?:MATCH|QSTR|KQL)\s*\(/i.test(stage.argument)) {
        validateEsqlSemanticMatchFields(stage.command, stage.argument, options.params, state, currentTable.columns);
      }
    }
    if (/\b(?:SCORE|MATCH|MATCH_PHRASE|QSTR|KQL)\s*\(/i.test(stage.argument)) {
      state.fullTextScorer = createEsqlFullTextScorer(engine, state, currentTable.columns);
    }
    let nextTable: EsqlTable;
    const semanticMatchCandidateExpression = stage.command === "WHERE" && /\bMATCH\s*\(/i.test(stage.argument)
      ? parseExpression(stage.argument, options.params, { ...state })
      : undefined;
    const semanticMatchExpression = semanticMatchCandidateExpression
      && esqlSemanticTextMatchCalls(semanticMatchCandidateExpression, currentTable.columns).length > 0
      ? parseExpression(stage.argument, options.params, state)
      : undefined;
    const externalSourceScoreExpression = stage.command === "WHERE"
      && currentTable.columns.some(({ name }) => name === "_score")
      && /\b(?:MATCH|MATCH_PHRASE|QSTR|KQL)\s*\(/i.test(stage.argument)
      && !semanticMatchExpression
      ? parseExpression(stage.argument, options.params, state)
      : undefined;
    if (stage.command === "TS_COLLAPSE" && (source.command !== "PROMQL" || stage !== stages[0])) {
      throw badRequest("ES|QL TS_COLLAPSE can only appear immediately after a PROMQL command");
    }
    if (semanticMatchExpression && esqlSemanticTextMatchCalls(semanticMatchExpression, currentTable.columns).length > 0) {
      const nextLimit = stages.slice(stages.indexOf(stage) + 1).find(({ command }) => command === "LIMIT");
      let defaultK = 10;
      if (nextLimit) {
        const limitExpression = parseExpression(nextLimit.argument, options.params, { ...state });
        if (isConstantExpression(limitExpression)) {
          const value = evaluate(limitExpression, {}, evaluationOptions(state, currentTable.columns));
          if (typeof value === "number" && Number.isSafeInteger(value) && value >= 0) defaultK = Math.max(1, Math.min(10_000, value));
        }
      }
      nextTable = await applySemanticTextMatchWhereStage(
        engine,
        currentTable,
        semanticMatchExpression,
        options.params,
        state,
        options,
        indexPatterns,
        stages,
        stage,
        defaultK,
      );
    } else if (stage.command === "WHERE" && /\bKNN\s*\(/i.test(stage.argument)) {
      const nextLimit = stages.slice(stages.indexOf(stage) + 1).find(({ command }) => command === "LIMIT");
      let defaultK = 10;
      if (nextLimit) {
        const limitExpression = parseExpression(nextLimit.argument, options.params, state);
        if (isConstantExpression(limitExpression)) {
          const value = evaluate(limitExpression, {}, evaluationOptions(state, currentTable.columns));
          if (typeof value === "number" && Number.isSafeInteger(value) && value >= 0) defaultK = Math.max(1, Math.min(10_000, value));
        }
      }
      nextTable = await applyKnnWhereStage(engine, currentTable, stage.argument, options.params, state, options, defaultK);
    }
    else if (stage.command === "FORK") {
      if (!allowFork) throw badRequest("ES|QL FORK commands cannot be nested inside a FORK branch");
      const commandPrefix = expandedQuery.slice(stage.sourcePosition).match(/^FORK\s*/i)?.[0].length ?? stage.command.length;
      nextTable = await applyForkStage(
        currentTable,
        stage.argument,
        stage.sourcePosition + commandPrefix,
        maxRows,
        maxBranchCount,
        applyStage,
      );
    } else if (stage.command === "STATS") {
      nextTable = source.command === "TS" && stage === firstTimeSeriesStats
        ? executeTimeSeriesStatsStage(currentTable, stage.argument, options.params, state, timeSeriesIndices)
        : parseStatsStage(currentTable, stage.argument, options.params, state, true, maxRows);
    }
    else if (stage.command === "METRICS_INFO" || stage.command === "TS_INFO") {
      let range = timeRangeFromQueryFilter(options.filter, queryNow);
      const stagePosition = stages.indexOf(stage);
      for (const preceding of stages.slice(0, stagePosition)) {
        if (preceding.command !== "WHERE") continue;
        const expression = parseExpression(preceding.argument, options.params, state);
        range = mergeTimeRangeConstraints(range, timeRangeFromEsqlExpression(expression, state));
      }
      const result = executeTimeSeriesInfoStage(
        currentTable,
        stage.command,
        timeSeriesIndices,
        engine,
        range,
        queryNow,
        options.metricsInfoMaxTimeRange ?? "1d",
      );
      nextTable = result.table;
      timeSeriesInfoWarnings.push(...result.warnings);
    }
    else if (stage.command === "HIGHLIGHT") nextTable = applyEsqlHighlightStage(engine, currentTable, stage.argument, options.params, state);
    else if (stage.command === "INLINE STATS") nextTable = parseInlineStatsStage(currentTable, stage.argument, options.params, state);
    else if (stage.command === "COMPLETION") nextTable = await applyCompletionStage(currentTable, stage.argument, options.params, state, options);
    else if (stage.command === "DENSE_VECTOR") {
      const parsed = await applyDenseVectorStage(engine, currentTable, stage.argument, options.params, state, options);
      nextTable = parsed.table;
      denseVectorWarnings.push(...parsed.warnings
        .map((warning) => formatDenseVectorWarning(expandedQuery, stage.sourcePosition, warning))
        .slice(0, Math.max(0, 20 - denseVectorWarnings.length)));
    }
    else if (stage.command === "RERANK") nextTable = await applyRerankStage(currentTable, stage.argument, options.params, state, options);
    else if (stage.command === "MMR") nextTable = await applyMmrStage(engine, currentTable, stage.argument, options.params, state, options);
    else if (stage.command === "LOOKUP JOIN") {
      const lookup = parseLookupJoin(stage.argument, options.params, state);
      indexPatterns.push(lookup.index);
      nextTable = applyLookupJoin(engine, currentTable, lookup, maxRows, state, evaluationOptions(state, currentTable.columns));
    }
    else if (stage.command === "ENRICH") nextTable = applyEnrichStage(engine, currentTable, stage.argument);
    else if (stage.command === "URI_PARTS") {
      const parsed = applyEsqlUriPartsStage(currentTable, stage.argument, options.params, state);
      nextTable = parsed.table;
      uriPartsWarnings.push(...parsed.warnings
        .map((warning) => formatEsqlUriPartsWarning(expandedQuery, stage.sourcePosition, warning))
        .slice(0, Math.max(0, 20 - uriPartsWarnings.length)));
    }
    else if (stage.command === "REGISTERED_DOMAIN") {
      const parsed = applyEsqlRegisteredDomainStage(currentTable, stage.argument, options.params, state);
      nextTable = parsed.table;
      registeredDomainWarnings.push(...parsed.warnings
        .map((warning) => formatEsqlRegisteredDomainWarning(expandedQuery, stage.sourcePosition, warning))
        .slice(0, Math.max(0, 20 - registeredDomainWarnings.length)));
    }
    else if (stage.command === "IP_LOCATION") {
      const parsed = applyEsqlIpLocationStage(engine, currentTable, stage.argument, options.params, state);
      nextTable = parsed.table;
      ipLocationWarnings.push(...parsed.warnings
        .map((warning) => formatEsqlIpLocationWarning(expandedQuery, stage.sourcePosition, warning))
        .slice(0, Math.max(0, 20 - ipLocationWarnings.length)));
    }
    else if (stage.command === "USER_AGENT") {
      const parsed = applyEsqlUserAgentStage(engine, currentTable, stage.argument, options.params, state);
      nextTable = parsed.table;
      userAgentWarnings.push(...parsed.warnings
        .map((warning) => formatEsqlUserAgentWarning(expandedQuery, stage.sourcePosition, warning))
        .slice(0, Math.max(0, 20 - userAgentWarnings.length)));
    }
    else if (stage.command === "FUSE") nextTable = applyFuseStage(currentTable, stage.argument, state);
    else if (stage.command === "CHANGE_POINT") nextTable = applyChangePointStage(currentTable, stage.argument, options.params, state);
    else if (stage.command === "TS_COLLAPSE") nextTable = applyTimeSeriesCollapse(currentTable);
    else if (stage.command === "FILLNULL") {
      const parsedFillNull = parseFillNullStage(stage.argument, options.params, state);
      const targets = resolveFillNullTargets(currentTable, parsedFillNull.targets);
      fillNullTargetCount += targets.length;
      if (fillNullTargetCount > maxFillNullFields) {
        throw badRequest(`ES|QL query exceeds [esql.query.max_fillnull_fields] limit of [${maxFillNullFields}] fields`);
      }
      const filled = applyFillNullStage(currentTable, parsedFillNull, state);
      nextTable = filled.table;
      fillNullWarnings.push(...filled.warnings.map((warning) => formatFillNullWarning(expandedQuery, stage.sourcePosition, warning)));
    }
    else if (stage.command === "EVAL") nextTable = await applyExpressionStage(engine, currentTable, stage.command, stage.argument, options.params, state, options);
    else nextTable = applySimpleStage(currentTable, stage.command, stage.argument, options.params, state);
    if (externalSourceScoreExpression && state.fullTextScorer) {
      for (const row of nextTable.rows) {
        if (sourceIndexForEsqlRow(row) !== undefined || metadataFieldsForEsqlRow(row)?.has("_score") !== true) continue;
        const currentScore = Number(sourceField(row, "_score"));
        row._score = (Number.isFinite(currentScore) ? currentScore : 0) + state.fullTextScorer(externalSourceScoreExpression, row);
      }
    }
    if (stage.command === "WHERE") {
      if (containsFullTextSearch(stage.argument)) {
        nextTable.highlightQueries = [...(currentTable.highlightQueries ?? []), semanticMatchExpression ?? parseExpression(stage.argument, options.params, state)];
      } else if (currentTable.highlightQueries) nextTable.highlightQueries = [...currentTable.highlightQueries];
      else delete nextTable.highlightQueries;
    } else if (["STATS", "INLINE STATS", "FORK"].includes(stage.command)) {
      delete nextTable.highlightQueries;
    } else if (currentTable.highlightQueries) {
      nextTable.highlightQueries = [...currentTable.highlightQueries];
    }
    if (previousFullTextMatcher) state.fullTextMatcher = previousFullTextMatcher;
    else delete state.fullTextMatcher;
    if (previousFullTextScorer) state.fullTextScorer = previousFullTextScorer;
    else delete state.fullTextScorer;
    profileStages.push({ command: stage.command, took: Math.max(0, Math.round(performance.now() - stageStarted)) });
    return nextTable;
  };
  for (const stage of stages) {
    table = await applyStage(table, stage, true);
  }
  const took = Math.max(0, Math.round(performance.now() - started));
  const warnings = [
    ...sourceWarnings,
    ...spatialGridWarnings,
    ...uriPartsWarnings,
    ...registeredDomainWarnings,
    ...ipLocationWarnings,
    ...userAgentWarnings,
    ...denseVectorWarnings,
    ...knnWarnings,
    ...fillNullWarnings,
    ...timeSeriesInfoWarnings,
  ];
  return {
    took,
    is_partial: false,
    ...(table.shards ? { _shards: table.shards } : {}),
    columns: table.columns,
    values: table.rows.map((row) => table.columns.map((column) => serializeEsqlValue(sourceField(row, column.name) ?? null, column.type, timeZone))),
    ...(warnings.length > 0 ? { warnings } : {}),
    ...(options.profile ? { profile: { query: expandedQuery, took, stages: profileStages } } : {}),
    ...(options.includeExecutionMetadata ? {
      _clusters: {
        total: 1,
        successful: 1,
        running: 0,
        skipped: 0,
        partial: 0,
        failed: 0,
        details: {
          [engine.clusterName]: {
            status: "successful",
            indices: indexPatterns.join(","),
            took,
            ...(table.shards ? { _shards: table.shards } : {}),
          },
        },
      },
    } : {}),
  };
}
