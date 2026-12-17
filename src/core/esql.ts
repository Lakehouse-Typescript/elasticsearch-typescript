import { performance } from "node:perf_hooks";
import { isIP } from "node:net";
import { createHash } from "node:crypto";
import { ApiError, badRequest, notFound } from "./errors.js";
import { analyzedTokens } from "./analysis.js";
import { matchesQuery, queryFieldTargets, queryStringFieldTargets } from "./query.js";
import { compileEsqlKqlQuery } from "./esql-kql.js";
import { detectEsqlChangePoints } from "./esql-change-point.js";
import { chunkEsqlValue, validateEsqlChunkingSettings } from "./esql-chunking.js";
import { esqlTopSnippetsOptions, topSnippets } from "./esql-top-snippets.js";
import type { EsqlFederationTable } from "./esql-federation.js";
import { parsePrometheusTime } from "./prometheus.js";
import { evaluatePromQL, parsePromQL, parsePromQLDuration, PromQLExecutionError, PromQLSyntaxError, type PromQLPoint, type PromQLQueryRange, type PromQLValue } from "./promql.js";
import { evaluateEsqlMultivalueCall, isEsqlMultivalueFunction, validateEsqlMultivaluePattern } from "./esql-multivalue.js";
import { compileGrokPattern } from "./grok.js";
import type { ElasticsearchEngine } from "./engine.js";
import { compileSafeRegex } from "./safe-regex.js";
import { compileQueryLuceneRegex } from "./lucene-regex.js";
import { safePathSegments, setOwnValue, setSafePathValue } from "./safe-path.js";
import { isUnitVector, numericVector, storedDenseVector, vectorSimilarity } from "./vector-index.js";
import { licenseRank } from "./license.js";
import type { SemanticTextVector } from "./types.js";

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
  executeRerank?: (inferenceId: string, query: string, input: string[], timeoutMs: number) => Promise<{
    rerank: Array<{ index: number; relevance_score: number }>;
  }>;
  executeCompletion?: (inferenceId: string, input: string, timeoutMs: number) => Promise<string>;
  executeTextEmbedding?: (inferenceId: string, input: string, timeoutMs: number) => Promise<number[]>;
  executeSemanticTextInference?: (inferenceId: string, input: string, timeoutMs: number) => Promise<SemanticTextVector>;
  semanticTextDefaultInferenceId?: string;
  buildInfo?: { version: string; date: string; hash: string };
  loadPrometheusPoints?: (indexSelector: string, filter?: unknown) => PromQLPoint[];
  loadDataset?: (name: string, maxRows: number) => Promise<EsqlFederationTable | undefined>;
}

const esqlSourceIndex = Symbol("esqlSourceIndex");
const esqlSourceId = Symbol("esqlSourceId");
const esqlSourceDocument = Symbol("esqlSourceDocument");

interface EsqlTable {
  columns: EsqlColumn[];
  rows: Array<Record<string, unknown>>;
  highlightQueries?: Expr[];
  shards?: { total: number; successful: number; skipped: number; failed: number };
  totalRows?: number;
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
  semanticTextInferenceCache?: Map<string, Promise<SemanticTextVector>>;
  fullTextMatcher?: (name: "MATCH" | "QSTR" | "KQL", args: unknown[], row: Record<string, unknown>, expression?: Expr) => boolean;
  runtimeTextAnalyzers?: Map<string, string>;
  computedFields?: Set<string>;
  topSnippetsSettingsForRow?: (row: Record<string, unknown>) => Record<string, unknown>;
}

interface ExprToken {
  kind: "word" | "identifier" | "string" | "number" | "symbol" | "parameter" | "identifier_parameter";
  value: string;
}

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
      tokens.push({ kind: "string", value: value.slice(position, end) });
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
      tokens.push({ kind: character === "`" ? "identifier" : "string", value: text });
      continue;
    }
    if (character === "?") {
      const identifier = value[position + 1] === "?";
      position += identifier ? 2 : 1;
      const start = position;
      while (/[A-Za-z0-9_]/.test(value[position] ?? "")) position += 1;
      tokens.push({
        kind: identifier ? "identifier_parameter" : "parameter",
        value: value.slice(start, position),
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
      tokens.push({ kind: "number", value: text });
      continue;
    }
    if (/[A-Za-z_@$#]/.test(character)) {
      const start = position++;
      while (/[A-Za-z0-9_@$#]/.test(value[position] ?? "")) position += 1;
      if (value[position] === "~") position += 1;
      tokens.push({ kind: "word", value: value.slice(start, position) });
      continue;
    }
    const two = value.slice(position, position + 2);
    if (["==", "!=", "<=", ">=", "<>", "::", "||"].includes(two)) {
      tokens.push({ kind: "symbol", value: two });
      position += 2;
      continue;
    }
    if ("(),[]{}.+-*/%<>=:;".includes(character)) {
      tokens.push({ kind: "symbol", value: character });
      position += 1;
      continue;
    }
    throw badRequest(`ES|QL contains an unsupported character [${character}]`);
  }
  return tokens;
}

class ExpressionParser {
  readonly #tokens: ExprToken[];
  readonly #params: unknown;
  readonly #state: ExpressionParseState;
  #position = 0;

  constructor(value: string, params: unknown, state: ExpressionParseState) {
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
      const value = this.#expression(0);
      this.#expectSymbol(")");
      return value;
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
    if (token.kind === "number") return { kind: "literal", value: Number(token.value) };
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
    else if (this.#consumeSymbol("-")) left = { kind: "unary", operator: "-", value: this.#expression(6) };
    else if (this.#consumeSymbol("+")) left = { kind: "unary", operator: "+", value: this.#expression(6) };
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
        const right = normalized.startsWith("IN") && this.#consumeSymbol("(")
          ? this.#parseList()
          : this.#expression(precedence + 1);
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

function comparable(value: unknown): string | number | boolean | null {
  if (value instanceof Date) return value.getTime();
  if (typeof value === "number" || typeof value === "boolean" || typeof value === "string" || value === null) return value;
  return value === undefined ? null : JSON.stringify(value);
}

function compare(leftValue: unknown, rightValue: unknown): number {
  const left = comparable(leftValue);
  const right = comparable(rightValue);
  if (left === right) return 0;
  if (left === null) return -1;
  if (right === null) return 1;
  if (typeof left === "number" && typeof right === "number") return left < right ? -1 : 1;
  return String(left).localeCompare(String(right));
}

function compareEsqlSortValues(leftValue: unknown, rightValue: unknown, type: string): number {
  if (leftValue === null || leftValue === undefined) return rightValue === null || rightValue === undefined ? 0 : 1;
  if (rightValue === null || rightValue === undefined) return -1;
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

function castValue(value: unknown, target: string): unknown {
  if (value === null || value === undefined) return null;
  switch (target.toLowerCase()) {
    case "keyword":
    case "text":
    case "string":
      return String(value);
    case "integer":
    case "int":
    case "long":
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
    case "date_period":
      return parseEsqlTimeSpan(value, "date_period");
    case "time_duration":
      return parseEsqlTimeSpan(value, "time_duration");
    default:
      throw badRequest(`ES|QL cannot cast values to [${target}]`);
  }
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
  if (typeof left === "number" && typeof right === "number") return left < right ? -1 : left > right ? 1 : 0;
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

export function formatJavaDate(value: Date, patternValue: unknown, apiName = "ES|QL", timeZone = "UTC"): string {
  const pattern = patternValue == null ? "yyyy-MM-dd'T'HH:mm:ss.SSSX" : String(patternValue);
  if (pattern.toLowerCase() === "epoch_millis") return String(value.getTime());
  if (pattern.toLowerCase() === "epoch_second") return String(Math.floor(value.getTime() / 1_000));
  const namedFormats: Record<string, string> = {
    iso8601: "yyyy-MM-dd'T'HH:mm:ss.SSSX",
    strict_date_optional_time: "yyyy-MM-dd'T'HH:mm:ss.SSSX",
    strict_date_optional_time_nanos: "yyyy-MM-dd'T'HH:mm:ss.SSSX",
    strict_date_time: "yyyy-MM-dd'T'HH:mm:ss.SSSX",
    date_optional_time: "yyyy-MM-dd'T'HH:mm:ss.SSSX",
    date_time: "yyyy-MM-dd'T'HH:mm:ss.SSSX",
    strict_date: "yyyy-MM-dd",
    date: "yyyy-MM-dd",
  };
  const selected = namedFormats[pattern.toLowerCase()] ?? pattern;
  const date = value;
  const fixedOffset = fixedTimeZoneOffsetMilliseconds(timeZone);
  const displayDate = fixedOffset === undefined ? date : new Date(date.getTime() + fixedOffset);
  const formatterTimeZone = fixedOffset === undefined ? timeZone : "UTC";
  const localParts = Object.fromEntries(dateTimePartsFormatter(formatterTimeZone).formatToParts(displayDate).map((part) => [part.type, part.value]));
  const year = Number(localParts.year);
  const month = Number(localParts.month);
  const day = Number(localParts.day);
  const hour = Number(localParts.hour);
  const minute = Number(localParts.minute);
  const second = Number(localParts.second);
  const dayOfYear = Math.floor((Date.UTC(year, month - 1, day) - Date.UTC(year, 0, 1)) / 86_400_000) + 1;
  const weekday = new Intl.DateTimeFormat("en-US", { weekday: "long", timeZone: formatterTimeZone }).format(displayDate);
  const monthName = new Intl.DateTimeFormat("en-US", { month: "long", timeZone: formatterTimeZone }).format(displayDate);
  const shortMonthName = new Intl.DateTimeFormat("en-US", { month: "short", timeZone: formatterTimeZone }).format(displayDate);
  const shortWeekday = new Intl.DateTimeFormat("en-US", { weekday: "short", timeZone: formatterTimeZone }).format(displayDate);
  const parts: Record<string, number> = {
    y: year, u: year, M: month, L: month,
    d: day, D: dayOfYear, H: hour, k: hour || 24,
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
  return javaDatePatternTokens(selected, apiName).map(({ token, literal }) => {
    if (literal) return token;
    const symbol = token[0]!;
    const width = token.length;
    if (["y", "u"].includes(symbol)) return width === 2 ? padDatePart(parts[symbol]! % 100, 2) : padDatePart(parts[symbol]!, width);
    if (["M", "L"].includes(symbol)) return width >= 4 ? monthName : width === 3 ? shortMonthName : padDatePart(parts[symbol]!, width);
    if (symbol === "E") return width >= 4 ? weekday : shortWeekday;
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
    if (["e", "c"].includes(symbol)) return width >= 3 ? (width === 3 ? shortWeekday : weekday) : padDatePart((displayDate.getUTCDay() + 6) % 7 + 1, width);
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

function timeZoneOffsetMilliseconds(timestamp: number, timeZone: string): number {
  const fixedOffset = fixedTimeZoneOffsetMilliseconds(timeZone);
  if (fixedOffset !== undefined) return fixedOffset;
  const date = new Date(timestamp);
  const fields = dateTimePartsFormatter(timeZone).formatToParts(date);
  const values = Object.fromEntries(fields.map((field) => [field.type, field.value]));
  const localAsUtc = Date.UTC(Number(values.year), Number(values.month) - 1, Number(values.day), Number(values.hour), Number(values.minute), Number(values.second));
  return localAsUtc - Math.floor(timestamp / 1_000) * 1_000;
}

export function zonedLocalDateTimeToEpoch(localDateTime: Date, timeZone: string, preferredOffset?: number): number {
  const localAsUtc = localDateTime.getTime();
  if (!Number.isFinite(localAsUtc)) throw badRequest("ES|QL TRANGE date period is outside the supported range");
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
    DATE_DIFF: [3], DATE_EXTRACT: [2], DAY: [1], DAY_NAME: [1], HOUR: [1], MONTH: [1], MONTH_NAME: [1], YEAR: [1],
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

function evaluateCall(name: string, args: unknown[]): unknown {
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
      return typeof value === "string" ? value : typeof value === "number" || typeof value === "boolean" ? String(value) : JSON.stringify(value);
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
        return new TextDecoder("utf-8", { fatal: true }).decode(decoded);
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
    case "TO_STRING": return values[0] == null ? null : String(values[0]);
    case "TO_INTEGER":
    case "TO_LONG": return values[0] == null || !Number.isFinite(Number(values[0])) ? null : Math.trunc(Number(values[0]));
    case "TO_DOUBLE":
    case "TO_FLOAT": return values[0] == null || !Number.isFinite(Number(values[0])) ? null : Number(values[0]);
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
      const unitFirst = typeof values[0] === "string";
      const amount = unitFirst ? 1 : Number(values[0] ?? 1);
      const unit = String(values[unitFirst ? 0 : 1] ?? "").toLowerCase().replace(/s$/, "");
      const date = new Date(String(values[unitFirst ? 1 : 2]));
      if (Number.isNaN(date.getTime())) return null;
      const step = Number.isFinite(amount) && amount > 0 ? Math.floor(amount) : 1;
      if (unit === "year") date.setUTCFullYear(Math.floor(date.getUTCFullYear() / step) * step, 0, 1);
      else if (unit === "quarter") date.setUTCMonth(Math.floor(date.getUTCMonth() / (3 * step)) * (3 * step), 1);
      else if (unit === "month") date.setUTCMonth(Math.floor(date.getUTCMonth() / step) * step, 1);
      else if (unit === "week") date.setUTCDate(date.getUTCDate() - ((date.getUTCDay() + 6) % 7));
      else if (unit === "day") date.setUTCHours(0, 0, 0, 0);
      else if (unit === "hour") date.setUTCHours(Math.floor(date.getUTCHours() / step) * step, 0, 0, 0);
      else if (unit === "minute") date.setUTCMinutes(Math.floor(date.getUTCMinutes() / step) * step, 0, 0);
      else if (unit === "second") date.setUTCSeconds(Math.floor(date.getUTCSeconds() / step) * step, 0);
      else if (unit === "millisecond") date.setUTCMilliseconds(Math.floor(date.getUTCMilliseconds() / step) * step);
      else throw badRequest(`ES|QL DATE_TRUNC does not support unit [${values[1]}]`);
      return date.toISOString();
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
  caseSensitive?: boolean;
  queryNow?: number;
  timeZone?: string;
  timestampType?: string;
  columns?: EsqlColumn[];
  fullTextMatcher?: (name: "MATCH" | "QSTR" | "KQL", args: unknown[], row: Record<string, unknown>, expression?: Expr) => boolean;
  topSnippetsSettingsForRow?: (row: Record<string, unknown>) => Record<string, unknown>;
}

function evaluationOptions(state: ExpressionParseState, columns?: EsqlColumn[]): ExpressionEvaluationOptions {
  const timestampType = columns?.find((column) => column.name === "@timestamp")?.type ?? state.timestampType;
  return {
    ...(state.queryNow === undefined ? {} : { queryNow: state.queryNow }),
    ...(state.timeZone === undefined ? {} : { timeZone: state.timeZone }),
    ...(timestampType === undefined ? {} : { timestampType }),
    ...(columns === undefined ? {} : { columns }),
    ...(state.fullTextMatcher === undefined ? {} : { fullTextMatcher: state.fullTextMatcher }),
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
      validateRangeCall(expression, columns);
      validateToVersionCall(expression, columns);
      expression.args.forEach((argument) => validateRangeExpressionTypes(argument, columns));
      break;
    case "list":
      expression.values.forEach((value) => validateRangeExpressionTypes(value, columns));
      break;
    case "map":
      expression.entries.forEach((entry) => validateRangeExpressionTypes(entry.value, columns));
      break;
    case "unary":
    case "cast":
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
    case "list": return expression.values.map((value) => evaluate(value, row, options));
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
      return value == null ? null : expression.operator === "-" ? -Number(value) : Number(value);
    }
    case "binary": {
      const left = evaluate(expression.left, row, options);
      const right = evaluate(expression.right, row, options);
      const operator = expression.operator.toUpperCase();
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
        const found = values.some((entry) => entry !== null && compare(left, entry) === 0);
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
      const value = evaluate(expression.value, row, options);
      const lower = evaluate(expression.lower, row, options);
      const upper = evaluate(expression.upper, row, options);
      if ([value, lower, upper].some((entry) => entry === null || entry === undefined)) return null;
      const inside = compare(value, lower) >= 0 && compare(value, upper) <= 0;
      return expression.not ? !inside : inside;
    }
    case "is_null": {
      const value = evaluate(expression.value, row, options);
      return expression.not ? value !== null && value !== undefined : value === null || value === undefined;
    }
    case "call": {
      const upper = expression.name.toUpperCase();
      if (upper === "NOW") return new Date(options.queryNow ?? Date.now());
      if (upper === "TO_VERSION" || upper === "TO_VER") {
        validateToVersionCall(expression, options.columns ?? []);
        return toVersionValue(evaluate(expression.args[0]!, row, options));
      }
      if (upper === "TO_DATE_NANOS") {
        return toDateNanosValue(evaluate(expression.args[0]!, row, options), options.timeZone ?? "UTC");
      }
      if (upper === "TO_DATETIME" || upper === "TO_DATE") {
        return toDateTimeValue(evaluate(expression.args[0]!, row, options), options.timeZone ?? "UTC");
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
    case "star": return false;
  }
}

function parseTextEmbeddingTimeout(value: string): number {
  const match = /^(\d+(?:\.\d+)?)(nanos|micros|ms|s|m|h|d)$/i.exec(value.trim());
  if (!match) throw badRequest("ES|QL TEXT_EMBEDDING [timeout] must be a valid duration such as [30s] or [1m]");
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
    throw badRequest("ES|QL TEXT_EMBEDDING [timeout] must be between [0ms] and [2147483647ms]");
  }
  return Math.ceil(timeoutMs);
}

async function resolveTextEmbeddingCalls(
  expression: Expr,
  state: ExpressionParseState,
  options: EsqlExecutionOptions,
): Promise<Expr> {
  if (expression.kind === "call") {
    if (expression.name.toUpperCase() === "TEXT_EMBEDDING") {
      if (expression.args.length < 2 || expression.args.length > 3) {
        throw badRequest("ES|QL TEXT_EMBEDDING requires text, inference_id, and optional options");
      }
      const [textExpression, inferenceIdExpression, optionsExpression] = expression.args;
      if (textExpression?.kind !== "literal" || typeof textExpression.value !== "string") {
        throw badRequest("ES|QL TEXT_EMBEDDING text must be a literal string");
      }
      if (inferenceIdExpression?.kind !== "literal" || typeof inferenceIdExpression.value !== "string"
        || inferenceIdExpression.value.length === 0) {
        throw badRequest("ES|QL TEXT_EMBEDDING inference_id must be a non-empty literal string");
      }
      if (!options.executeTextEmbedding) {
        throw badRequest("ES|QL TEXT_EMBEDDING requires an inference endpoint configured for the [text_embedding] task");
      }
      let timeoutMs = 30_000;
      if (optionsExpression !== undefined) {
        if (optionsExpression.kind !== "map") {
          throw badRequest("ES|QL TEXT_EMBEDDING options must be a constant object");
        }
        for (const entry of optionsExpression.entries) {
          const key = entry.key.toLowerCase();
          if (key !== "timeout") throw badRequest(`ES|QL TEXT_EMBEDDING does not support option [${key}]`);
          if (entry.value.kind !== "literal" || typeof entry.value.value !== "string") {
            throw badRequest("ES|QL TEXT_EMBEDDING [timeout] must be a duration string");
          }
          timeoutMs = parseTextEmbeddingTimeout(entry.value.value);
        }
      }
      const cacheKey = JSON.stringify([inferenceIdExpression.value, textExpression.value, timeoutMs]);
      const cache = state.textEmbeddingCache ??= new Map<string, Promise<number[]>>();
      let embedding = cache.get(cacheKey);
      if (!embedding) {
        embedding = options.executeTextEmbedding(inferenceIdExpression.value, textExpression.value, timeoutMs);
        cache.set(cacheKey, embedding);
      }
      const vector = await embedding;
      if (!Array.isArray(vector) || vector.length === 0 || vector.some((value) => typeof value !== "number" || !Number.isFinite(value))) {
        throw new ApiError(502, "inference_exception", "text_embedding inference service returned an invalid dense vector");
      }
      return { kind: "literal", value: vector };
    }
    const args: Expr[] = [];
    for (const argument of expression.args) args.push(await resolveTextEmbeddingCalls(argument, state, options));
    return { ...expression, args };
  }
  if (expression.kind === "list") {
    const values: Expr[] = [];
    for (const value of expression.values) values.push(await resolveTextEmbeddingCalls(value, state, options));
    return { ...expression, values };
  }
  if (expression.kind === "map") {
    const entries: Array<{ key: string; value: Expr }> = [];
    for (const entry of expression.entries) entries.push({ key: entry.key, value: await resolveTextEmbeddingCalls(entry.value, state, options) });
    return { ...expression, entries };
  }
  if (expression.kind === "unary" || expression.kind === "cast" || expression.kind === "is_null") {
    return { ...expression, value: await resolveTextEmbeddingCalls(expression.value, state, options) };
  }
  if (expression.kind === "binary") {
    return {
      ...expression,
      left: await resolveTextEmbeddingCalls(expression.left, state, options),
      right: await resolveTextEmbeddingCalls(expression.right, state, options),
    };
  }
  if (expression.kind === "between") {
    return {
      ...expression,
      value: await resolveTextEmbeddingCalls(expression.value, state, options),
      lower: await resolveTextEmbeddingCalls(expression.lower, state, options),
      upper: await resolveTextEmbeddingCalls(expression.upper, state, options),
    };
  }
  if (expression.kind === "case") {
    const branches: Array<{ when: Expr; then: Expr }> = [];
    for (const branch of expression.branches) {
      branches.push({
        when: await resolveTextEmbeddingCalls(branch.when, state, options),
        then: await resolveTextEmbeddingCalls(branch.then, state, options),
      });
    }
    return {
      ...expression,
      branches,
      ...(expression.otherwise ? { otherwise: await resolveTextEmbeddingCalls(expression.otherwise, state, options) } : {}),
    };
  }
  return expression;
}

function validateMathCall(expression: Extract<Expr, { kind: "call" }>): void {
  const name = expression.name.toUpperCase();
  const unary = ["ACOS", "ACOSH", "ASIN", "ASINH", "ATAN", "ATANH", "CBRT", "COS", "COSH", "EXP", "LOG10", "SIGNUM", "SIN", "SINH", "TAN", "TANH"];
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
      validateToTextCall(expression);
      validateChunkCall(expression);
      validateTopSnippetsCall(expression);
      validateToVersionCall(expression);
      validateMathCall(expression);
      validateMultivalueCall(expression);
      validateConditionalCall(expression);
      validateDateCall(expression);
      validateIpCall(expression);
      validateRangeCall(expression);
      expression.args.forEach(validateChunkCalls);
      break;
    case "list":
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
    case "list": return expression.values.some(expressionHasEqlField);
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
    case "star": return false;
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
    case "list": expression.values.forEach(validateEqlFieldComparisons); break;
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
      case "list": value.values.forEach(collect); break;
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

export function evaluateEqlWhere(condition: string, source: Record<string, unknown>, caseSensitive = true): boolean {
  const { expression } = parseEqlCondition(condition);
  return truth(evaluate(expression, source, { eql: true, caseSensitive }));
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
  if (expression.kind === "map") return "unsupported";
  if (expression.kind === "list") return expression.values.length === 0 ? "null" : inferredExpressionType(expression.values[0]!, columns);
  if (expression.kind === "literal") {
    if (expression.value !== null && typeof expression.value === "object" && (expression.value as Partial<EsqlTimeSpan>).__esqlTimeSpan === true) {
      return (expression.value as EsqlTimeSpan).type;
    }
    if (typeof expression.value === "boolean") return "boolean";
    if (typeof expression.value === "number") return Number.isInteger(expression.value) ? "long" : "double";
    return expression.value === null ? "null" : "keyword";
  }
  if (expression.kind === "cast") return expression.target.toLowerCase();
  if (expression.kind === "unary" || expression.kind === "binary") return expression.operator === "AND" || expression.operator === "OR"
    || ["==", "!=", "<>", "<", "<=", ">", ">=", "IN", "NOT IN", "LIKE", "NOT LIKE", "RLIKE", ":"].includes(expression.operator.toUpperCase())
    ? "boolean" : "double";
  if (expression.kind === "between" || expression.kind === "is_null") return "boolean";
  if (expression.kind === "case") return expression.branches.length > 0 ? inferredExpressionType(expression.branches[0]!.then, columns) : "null";
  if (expression.kind === "call") {
    const upper = expression.name.toUpperCase();
    if (upper === "KNN") return "boolean";
    if (upper === "TEXT_EMBEDDING") return "dense_vector";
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
    if (upper === "TO_INTEGER") return "integer";
    if (["ABS", "ACOS", "ACOSH", "ASIN", "ASINH", "ATAN", "ATAN2", "ATANH", "AVG", "CBRT", "COS", "COSH", "E", "EXP", "FLOOR", "CEIL", "CEILING", "HYPOT", "LOG", "LOG10", "PI", "POW", "POWER", "SCALB", "SIGNUM", "SIN", "SINH", "SQRT", "TAU", "TAN", "TANH", "SUM", "TO_DOUBLE", "TO_FLOAT"].includes(upper)) return "double";
    if (upper === "ROUND") return expression.args.length > 0 ? inferredExpressionType(expression.args[0]!, columns) : "double";
    if (upper === "COPY_SIGN") return expression.args.length > 0 ? inferredExpressionType(expression.args[0]!, columns) : "double";
    if (upper === "ROUND_TO") return expression.args.length > 0 ? inferredExpressionType(expression.args[0]!, columns) : "double";
    if (upper === "TO_DATE_NANOS") return "date_nanos";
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
    if (["STARTS_WITH", "ENDS_WITH", "CONTAINS", "MATCH", "MATCH_PHRASE", "CIDR_MATCH"].includes(upper)) return "boolean";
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

function normalizedFieldType(type: string): string {
  if (["byte", "short", "integer"].includes(type)) return "integer";
  if (["float", "half_float", "scaled_float"].includes(type)) return "double";
  if (["constant_keyword", "wildcard"].includes(type)) return "keyword";
  return type;
}

function sourceField(source: Record<string, unknown>, name: string): unknown {
  return fieldValue(source, name);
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
  if (!constant.constant || expression.kind === "list") {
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

function parseFromCommand(value: string): { indices: string[]; metadata: string[] } {
  const metadataPosition = findTopLevelKeyword(value, "METADATA");
  const indexText = (metadataPosition < 0 ? value : value.slice(0, metadataPosition)).trim();
  const indices = splitTopLevel(indexText, ",").map((index) => unquoteIdentifier(index.trim()));
  if (indices.length === 0 || indices.some((index) => !index)) throw badRequest("ES|QL FROM requires at least one index pattern");
  const metadata = metadataPosition < 0 ? [] : splitTopLevel(value.slice(metadataPosition + "METADATA".length), ",").map(unquoteIdentifier);
  if (metadata.some((field) => !["_id", "_index", "_score", "_version", "_ignored"].includes(field))) {
    const unsupported = metadata.find((field) => !["_id", "_index", "_score", "_version", "_ignored"].includes(field));
    throw badRequest(`ES|QL metadata field [${unsupported}] is not supported`);
  }
  return { indices, metadata };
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
  groups: Array<{ name: string; expression: Expr; type: string }>;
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
    return { name: named.name, expression: named.expression, type: inferredExpressionType(named.expression, []) };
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
    if (!outerAggregation && groups.some(({ expression: group }) => group.kind !== "call" || group.name.toUpperCase() !== "TBUCKET")) {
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

function cloneEsqlRow(row: Record<string, unknown>): Record<string, unknown> {
  const cloned = structuredClone(row);
  const sourceIndex = sourceIndexForEsqlRow(row);
  const sourceId = sourceIdForEsqlRow(row);
  const sourceDocument = sourceDocumentForEsqlRow(row);
  if (sourceIndex !== undefined) Object.defineProperty(cloned, esqlSourceIndex, { value: sourceIndex, enumerable: true });
  if (sourceId !== undefined) Object.defineProperty(cloned, esqlSourceId, { value: sourceId, enumerable: true });
  if (sourceDocument !== undefined) Object.defineProperty(cloned, esqlSourceDocument, { value: structuredClone(sourceDocument), enumerable: true });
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
  if (operation === "MIN") return Math.min(...values);
  if (operation === "MAX") return Math.max(...values);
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
        const keys = parsed.groups.map(({ expression }) => expression.kind === "call" && expression.name.toUpperCase() === "TBUCKET"
          ? bucketStart === undefined ? null : new Date(bucketStart)
          : evaluate(expression, selected.firstRow, evaluation));
        const key = JSON.stringify(keys.map((entry) => entry === undefined ? { __undefined: true } : entry));
        const grouped = groupedValues.get(key) ?? {
          keys,
          ...(hasOuterAggregation ? {} : { dimensions: selected.dimensions }),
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
      const outputKey = hasOuterAggregation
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
  const columns: EsqlColumn[] = [
    ...parsed.metrics.map(({ name, timeSeriesFunction }) => ({
      name,
      type: ["COUNT_DISTINCT_OVER_TIME", "COUNT_OVER_TIME", "CHANGES", "RESETS"].includes(timeSeriesFunction) ? "long" : "double",
    })),
    ...parsed.groups.map((group) => ({ name: group.name, type: group.expression.kind === "call" ? "date" : group.type })),
    ...(bareAggregation ? [{ name: "_timeseries", type: "keyword" }] : []),
  ];
  const rows = [...outputGroups.values()].map((output) => {
    const row: Record<string, unknown> = {};
    for (const metric of parsed.metrics) row[metric.name] = output.values.get(metric.name) ?? null;
    parsed.groups.forEach((group, position) => { row[group.name] = output.keys[position] ?? null; });
    if (bareAggregation) row._timeseries = JSON.stringify(output.dimensions ?? {});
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
  const columns: EsqlColumn[] = [...fieldTypes].map(([name, type]) => ({ name, type }));
  for (const field of metadataFields) {
    const type = field === "_score" ? "double" : field === "_version" ? "long" : "keyword";
    if (!columns.some((column) => column.name === field)) columns.push({ name: field, type });
  }
  const rows: Array<Record<string, unknown>> = [];
  let searchAfter: unknown[] | undefined;
  let total = Number.POSITIVE_INFINITY;
  let shards: EsqlTable["shards"];
  while (rows.length < maxRows && rows.length < total) {
    const pageSize = Math.min(10_000, maxRows - rows.length);
    const result = engine.search(pattern, {
      query: filter ?? { match_all: {} },
      size: pageSize,
      sort: [{ _shard_doc: { order: "asc" } }],
      track_total_hits: true,
      ...(includeVectors ? { _source: { exclude_vectors: false } } : {}),
      ...(searchAfter ? { search_after: searchAfter } : {}),
    });
    shards ??= result._shards;
    total = result.hits.total.value;
    if (total > maxRows) throw badRequest(`ES|QL source [${pattern}] exceeds the maximum row count [${maxRows}]`);
    for (const hit of result.hits.hits) {
      const row: Record<string, unknown> = { ...(hit._source ?? {}) };
      for (const column of columns) {
        if (column.type === "date_range" || column.type === "double_range") {
          const value = sourceField(row, column.name);
          if (value !== undefined) assignFieldValue(row, column.name, rangeValue(value, column.type));
        }
      }
      if (metadataFields.includes("_id")) row._id = hit._id;
      if (metadataFields.includes("_index")) row._index = hit._index;
      if (metadataFields.includes("_score")) row._score = hit._score;
      if (metadataFields.includes("_version")) row._version = hit._version;
      if (metadataFields.includes("_ignored")) row._ignored = [];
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

async function fetchFromSources(
  engine: ElasticsearchEngine,
  indices: string[],
  metadataFields: string[],
  filter: unknown,
  maxRows: number,
  loadDataset?: EsqlExecutionOptions["loadDataset"],
  includeVectors = false,
): Promise<EsqlTable> {
  const sources: EsqlTable[] = [];
  for (const index of indices) {
    const dataset = await loadDataset?.(index, maxRows);
    if (!dataset) {
      sources.push(fetchFromTable(engine, [index], metadataFields, filter, maxRows, true, false, includeVectors));
      continue;
    }
    if (dataset.rows.length > maxRows) throw badRequest(`ES|QL source [${index}] exceeds the maximum row count [${maxRows}]`);
    const columns = new Map(dataset.columns.map((column) => [column.name, column.type]));
    for (const field of metadataFields) {
      columns.set(field, field === "_score" ? "double" : field === "_version" ? "long" : "keyword");
    }
    const rows = dataset.rows.slice(0, maxRows).map((source) => {
      const row = { ...source };
      for (const field of metadataFields) row[field] = field === "_index" ? index : null;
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
  return JSON.stringify(values);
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
      case "list": item.values.forEach(visit); break;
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
  const merged = structuredClone(left);
  for (const column of columns) assignFieldValue(merged, column.name, sourceField(right, column.name) ?? null);
  return merged;
}

function applyLookupJoin(
  engine: ElasticsearchEngine,
  table: EsqlTable,
  parsed: ParsedLookupJoin,
  maxRows: number,
  options: ExpressionEvaluationOptions = {},
): EsqlTable {
  const { index, fields, condition } = parsed;
  const lookupIndices = engine.listIndices(index);
  if (lookupIndices.some((metadata) => lookupIndexMode(metadata.settings) !== "lookup")) {
    throw badRequest(`ES|QL LOOKUP JOIN index [${index}] must use [index.mode=lookup]`);
  }
  const lookup = fetchFromTable(engine, [index], [], undefined, maxRows);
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
    let comparisons = 0;
    const maxComparisons = Math.max(maxRows, Math.min(10_000_000, maxRows * 100));
    for (const row of table.rows) {
      let matched = false;
      for (const lookupRow of lookup.rows) {
        comparisons += 1;
        if (comparisons > maxComparisons) throw badRequest(`ES|QL LOOKUP JOIN condition exceeds the comparison limit [${maxComparisons}]`);
        const combined = mergedLookupRow(row, lookupRow, lookup.columns);
        if (!truth(evaluate(condition, combined, options))) continue;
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

interface ParsedMmrStage {
  field: string;
  queryVector?: Expr;
  limit: number;
  lambda: number;
}

function parseRerankTimeout(value: unknown, command: "RERANK" | "COMPLETION" = "RERANK"): number {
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
      expression.values.forEach((value) => assertExpressionFields(value, columns));
      break;
    case "map":
      expression.entries.forEach((entry) => assertExpressionFields(entry.value, columns));
      break;
    case "unary":
    case "cast":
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
      for (const name of Object.keys(row)) if (!table.columns.some((column) => column.name === name)) delete row[name];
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
      const expression = await resolveTextEmbeddingCalls(item.expression, state, executionOptions);
      const type = inferredExpressionType(expression, columns);
      row[item.name] = evaluate(expression, row, evaluationOptions(state, columns));
      columns.push({ name: item.name, type });
      trackComputedTextField(item.name, expression, type, state);
    }
    return { columns, rows: [row] };
  }
  for (const item of expressions) {
    assertExpressionFields(item.expression, table.columns);
    const expression = await resolveTextEmbeddingCalls(item.expression, state, executionOptions);
    const type = inferredExpressionType(expression, table.columns);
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

interface AggregateProjection {
  name: string;
  expression: Expr;
  operation: string;
  argument?: Expr;
  filter?: Expr;
  type: string;
}

function parseStatsStage(table: EsqlTable, argument: string, params: unknown, state: ExpressionParseState, validateFields = true): EsqlTable {
  return parseInlineStatsStage(table, argument, params, state, validateFields, "stats");
}

interface InlineStatsAggregate {
  expression: Extract<Expr, { kind: "call" }>;
  operation: string;
  argument?: Expr;
  type: string;
}

interface InlineStatsMetric {
  name: string;
  expression: Expr;
  filter?: Expr;
  aggregates: InlineStatsAggregate[];
  type: string;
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

function parseInlineStatsStage(
  table: EsqlTable,
  argument: string,
  params: unknown,
  state: ExpressionParseState,
  validateFields = true,
  outputMode: "inline" | "stats" = "inline",
): EsqlTable {
  const byPosition = findTopLevelKeyword(argument, "BY");
  const metricText = (byPosition < 0 ? argument : argument.slice(0, byPosition)).trim();
  const groupText = byPosition < 0 ? "" : argument.slice(byPosition + 2).trim();
  const groups = groupText ? splitTopLevel(groupText, ",").map((part) => {
    const named = parseNamedExpression(part, params, state);
    const expression = named.expression;
    if (validateFields) assertExpressionFields(expression, table.columns);
    return { expression, name: named.name, type: inferredExpressionType(expression, table.columns) };
  }) : [];
  const supportedAggregates = new Set(["COUNT", "COUNT_DISTINCT", "SUM", "AVG", "MIN", "MAX", "MEDIAN", "VALUES"]);
  const metrics: InlineStatsMetric[] = splitTopLevel(metricText, ",").map((part) => {
    const wherePosition = findTopLevelKeyword(part, "WHERE");
    const projectionText = (wherePosition < 0 ? part : part.slice(0, wherePosition)).trim();
    const filterText = wherePosition < 0 ? "" : part.slice(wherePosition + "WHERE".length).trim();
    if (!projectionText) throw badRequest("ES|QL INLINE STATS requires an aggregate expression");
    if (wherePosition >= 0 && !filterText) throw badRequest("ES|QL INLINE STATS aggregate WHERE requires a condition");
    const named = parseNamedExpression(projectionText, params, state);
    const filter = filterText ? parseExpression(filterText, params, state) : undefined;
    if (validateFields) {
      assertExpressionFields(named.expression, table.columns);
      if (filter) assertExpressionFields(filter, table.columns);
    }
    const aggregates: InlineStatsAggregate[] = [];
    const visit = (expression: Expr, insideAggregate = false): void => {
      if (expression.kind === "call") {
        const operation = expression.name.toUpperCase();
        if (supportedAggregates.has(operation)) {
          if (insideAggregate) throw badRequest("ES|QL INLINE STATS does not allow nested aggregate functions");
          const valueExpression = expression.args[0];
          if (operation !== "COUNT" && (!valueExpression || valueExpression.kind === "star")) {
            throw badRequest(`ES|QL aggregate [${operation}] requires a field`);
          }
          if (expression.args.length > 1) throw badRequest(`ES|QL aggregate [${operation}] accepts one argument`);
          if (valueExpression?.kind === "star" && operation !== "COUNT") throw badRequest(`ES|QL aggregate [${operation}] requires a field`);
          const type = operation === "COUNT" || operation === "COUNT_DISTINCT" ? "long"
            : operation === "AVG" || operation === "SUM" ? "double"
              : operation === "VALUES" ? "keyword"
                : valueExpression ? inferredExpressionType(valueExpression, table.columns) : "long";
          aggregates.push({ expression, operation, ...(valueExpression ? { argument: valueExpression } : {}), type });
          for (const child of expression.args) visit(child, true);
          return;
        }
        expression.args.forEach((child) => visit(child, insideAggregate));
        return;
      }
      switch (expression.kind) {
        case "list": expression.values.forEach((child) => visit(child, insideAggregate)); break;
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

  const options = evaluationOptions(state, table.columns);
  const grouped = new Map<string, { keys: unknown[]; rows: Array<Record<string, unknown>> }>();
  if (groups.length === 0) grouped.set("[]", { keys: [], rows: [] });
  for (const row of table.rows) {
    const keys = groups.map((group) => evaluate(group.expression, row, options));
    const key = JSON.stringify(keys.map((value) => value === undefined ? { __undefined: true } : value));
    const bucket = grouped.get(key) ?? { keys, rows: [] };
    bucket.rows.push(row);
    grouped.set(key, bucket);
  }

  const columns = outputMode === "stats" ? [] : table.columns.map((column) => ({ ...column }));
  const addOrReplaceColumn = (name: string, type: string): void => {
    const existing = columns.find((column) => column.name === name);
    if (existing) existing.type = type;
    else columns.push({ name, type });
  };
  if (outputMode === "stats") {
    for (const group of groups) addOrReplaceColumn(group.name, group.type);
    for (const metric of metrics) addOrReplaceColumn(metric.name, metric.type);
  } else {
    for (const metric of metrics) addOrReplaceColumn(metric.name, metric.type);
    for (const group of groups) addOrReplaceColumn(group.name, group.type);
  }

  const outputRows: Array<Record<string, unknown>> = [];
  for (const { keys, rows } of grouped.values()) {
    const metricResults = new Map<string, unknown>();
    for (const metric of metrics) {
      const aggregateRows = metric.filter ? rows.filter((row) => truth(evaluate(metric.filter!, row, options))) : rows;
      const aggregateValues = new Map<Expr, unknown>();
      for (const aggregate of metric.aggregates) {
        const values = aggregate.operation === "COUNT" && aggregate.argument?.kind === "star"
          ? aggregateRows.map(() => 1)
          : aggregateRows.map((row) => aggregate.argument ? evaluate(aggregate.argument, row, options) : 1)
            .filter((value) => value !== null && value !== undefined);
        const numeric = values.map(Number).filter(Number.isFinite);
        let value: unknown;
        if (aggregate.operation === "COUNT") value = values.length;
        else if (aggregate.operation === "COUNT_DISTINCT") value = new Set(values.map((item) => JSON.stringify(item))).size;
        else if (aggregate.operation === "SUM") value = numeric.length ? numeric.reduce((sum, item) => sum + item, 0) : null;
        else if (aggregate.operation === "AVG") value = numeric.length ? numeric.reduce((sum, item) => sum + item, 0) / numeric.length : null;
        else if (aggregate.operation === "MIN") value = values.length ? values.reduce((left, right) => compare(left, right) <= 0 ? left : right) : null;
        else if (aggregate.operation === "MAX") value = values.length ? values.reduce((left, right) => compare(left, right) >= 0 ? left : right) : null;
        else if (aggregate.operation === "MEDIAN") {
          numeric.sort((left, right) => left - right);
          const middle = Math.floor(numeric.length / 2);
          value = numeric.length === 0 ? null : numeric.length % 2 === 0
            ? (numeric[middle - 1]! + numeric[middle]!) / 2
            : numeric[middle];
        } else {
          const unique = new Map(values.map((item) => [JSON.stringify(item), item]));
          value = [...unique.values()];
        }
        aggregateValues.set(aggregate.expression, value);
      }
      const resultExpression = replaceInlineStatsAggregates(metric.expression, aggregateValues);
      const value = evaluate(resultExpression, rows[0] ?? {}, options);
      metricResults.set(metric.name, value);
    }
    if (outputMode === "stats") {
      const result: Record<string, unknown> = {};
      groups.forEach((group, position) => { result[group.name] = keys[position]; });
      for (const metric of metrics) result[metric.name] = metricResults.get(metric.name);
      outputRows.push(result);
    } else {
      for (const metric of metrics) {
        for (const row of rows) row[metric.name] = metricResults.get(metric.name);
      }
      for (let position = 0; position < groups.length; position += 1) {
        const group = groups[position]!;
        for (const row of rows) row[group.name] = keys[position];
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
    case "map": return { kind: "map", entries: expression.entries.map((entry) => ({ key: entry.key, value: replaceInlineStatsAggregates(entry.value, values) })) };
    case "unary": return { ...expression, value: replaceInlineStatsAggregates(expression.value, values) };
    case "binary": return { ...expression, left: replaceInlineStatsAggregates(expression.left, values), right: replaceInlineStatsAggregates(expression.right, values) };
    case "between": return { ...expression, value: replaceInlineStatsAggregates(expression.value, values), lower: replaceInlineStatsAggregates(expression.lower, values), upper: replaceInlineStatsAggregates(expression.upper, values) };
    case "is_null": return { ...expression, value: replaceInlineStatsAggregates(expression.value, values) };
    case "cast": return { ...expression, value: replaceInlineStatsAggregates(expression.value, values) };
    case "call": return { ...expression, args: expression.args.map((item) => replaceInlineStatsAggregates(item, values)) };
    case "case": return {
      ...expression,
      branches: expression.branches.map((branch) => ({ when: replaceInlineStatsAggregates(branch.when, values), then: replaceInlineStatsAggregates(branch.then, values) })),
      ...(expression.otherwise ? { otherwise: replaceInlineStatsAggregates(expression.otherwise, values) } : {}),
    };
    case "literal":
    case "field":
    case "star": return expression;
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
): void {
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
        validateEsqlProcessingCommand(stage.command, stage.argument, state, false, branchAfterDedup);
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

export function validateEsqlQuerySyntax(query: string): void {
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
  if (source.command === "FROM") parseFromCommand(source.argument);
  else if (source.command === "TS") {
    parseFromCommand(source.argument);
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
    );
    if (stage.command === "DEDUP") afterDedup = true;
  }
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
      if (sourceIndex !== undefined) Object.defineProperty(row, esqlSourceIndex, { value: sourceIndex, enumerable: true });
      if (sourceId !== undefined) Object.defineProperty(row, esqlSourceId, { value: sourceId, enumerable: true });
      if (sourceDocument !== undefined) {
        Object.defineProperty(row, esqlSourceDocument, { value: structuredClone(sourceDocument), enumerable: true });
      }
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

function denseVectorMapping(mappings: Record<string, unknown> | undefined, field: string): Record<string, unknown> | undefined {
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
    return denseVectorMapping(mappings, mapping.path);
  }
  return mapping.type === "dense_vector" ? mapping : undefined;
}

interface ParsedEsqlKnnCall {
  field: Expr;
  query: Expr;
  k: number;
  boost: number;
  minCandidates: number;
  similarity?: number;
  similarityFunction?: string;
}

interface EsqlKnnCallResult {
  selected: Set<number>;
  scores: Map<number, number>;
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
    ...(similarity === undefined ? {} : { similarity: similarity as number }),
    ...(similarityFunction === undefined ? {} : { similarityFunction }),
  };
}

function esqlKnnCalls(expression: Expr, calls: Array<Extract<Expr, { kind: "call" }>> = []): Array<Extract<Expr, { kind: "call" }>> {
  if (expression.kind === "call") {
    if (expression.name.toUpperCase() === "KNN") calls.push(expression);
    for (const argument of expression.args) esqlKnnCalls(argument, calls);
  } else if (expression.kind === "list") expression.values.forEach((value) => esqlKnnCalls(value, calls));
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
  } else if (expression.kind === "list") expression.values.forEach((value) => esqlMatchCalls(value, calls));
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
  } else if (expression.kind === "list") expression.values.forEach((value) => esqlFullTextCalls(value, calls));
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
  else if (expression.kind === "list") expression.values.forEach((value) => esqlExpressionFields(value, fields));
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
  if (expression.kind === "list") {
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
    const child = properties ? esqlRecord(properties[segment]) : undefined;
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
  if (expression.kind === "list") return { ...expression, values: expression.values.map((value) => replaceEsqlSemanticTextMatchCalls(value, rowIndex, results)) };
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
        knn: {
          field,
          query_vector: queryVector,
          k,
          num_candidates: numCandidates,
          boost,
          filter: { ids: { values: idChunk } },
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
  const resolvedExpression = await resolveTextEmbeddingCalls(expression, state, options);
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
  if (expression.kind === "list") return { ...expression, values: expression.values.map((value) => replaceEsqlKnnCalls(value, rowIndex, results)) };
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
  if (fieldType !== "dense_vector") throw badRequest("ES|QL KNN field must be a dense vector field or expression");
  assertExpressionFields(parsed.field, table.columns);
  assertExpressionFields(parsed.query, table.columns);
  const queryExpression = await resolveTextEmbeddingCalls(parsed.query, state, options);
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
      mappingByIndex.set(indexName, denseVectorMapping(metadata?.mappings, parsed.field.name));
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

  for (const [indexName, indexRows] of mappedIndices) {
    const mapping = indexRows[0]!.mapping;
    if (parsed.similarityFunction) throw badRequest("ES|QL KNN [similarity_function] is only supported on dense vector expressions");
    const elementType = String(mapping.element_type ?? "float");
    const queryVector = encodedMmrVector(firstQuery, elementType, false, Number(mapping.dims));
    if (!queryVector) throw badRequest("ES|QL KNN query must be a non-empty vector array or encoded vector string");
    const ids = [...new Set(indexRows.map(({ id }) => id))];
    for (let offset = 0; offset < ids.length; offset += 10_000) {
      const idChunk = ids.slice(offset, offset + 10_000);
      const request: Record<string, unknown> = {
        knn: {
          field: (parsed.field as Extract<Expr, { kind: "field" }>).name,
          query_vector: queryVector,
          k: parsed.k,
          num_candidates: parsed.minCandidates,
          boost: parsed.boost,
          ...(parsed.similarity === undefined ? {} : { similarity: parsed.similarity }),
          filter: { ids: { values: idChunk } },
        },
        size: parsed.k,
      };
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
    if (!vector || !queryVector || vector.length !== queryVector.length) continue;
    const similarity = parsed.similarityFunction ?? String(mapping?.similarity ?? (elementType === "bit" ? "l2_norm" : "cosine"));
    if (!["cosine", "dot_product", "l2_norm", "max_inner_product"].includes(similarity)
      || elementType === "bit" && similarity !== "l2_norm") {
      throw badRequest(`ES|QL KNN does not support [${similarity}] similarity for [${elementType}] vectors`);
    }
    const queryMagnitudeSquared = queryVector.reduce((sum, value) => sum + value * value, 0);
    if (similarity === "cosine" && queryMagnitudeSquared === 0) throw badRequest("ES|QL KNN cosine query vector must not be zero");
    if (similarity === "dot_product" && elementType !== "byte" && !isUnitVector(queryVector, elementType)) {
      throw badRequest("ES|QL KNN dot_product query vector must have unit length");
    }
    const score = vectorSimilarity(queryVector, vector, similarity, elementType, Number(mapping?.dims ?? queryVector.length));
    if (score && knnThresholdPasses(score.rawSimilarity, similarity, parsed.similarity)) {
      results.push({ rowIndex, score: score.score * parsed.boost, index: sourceIndexForEsqlRow(row) ?? "", id: sourceIdForEsqlRow(row) ?? String(rowIndex) });
    }
  }

  results.sort((left, right) => right.score - left.score || left.index.localeCompare(right.index) || left.id.localeCompare(right.id));
  const selected = new Set<number>();
  const scores = new Map<number, number>();
  for (const result of results) {
    if (selected.size >= parsed.k && !selected.has(result.rowIndex)) continue;
    selected.add(result.rowIndex);
    scores.set(result.rowIndex, result.score);
  }
  return { selected, scores };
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
  const resolved = await resolveTextEmbeddingCalls(expression, state, options);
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
  if (parsed.queryVector) parsed.queryVector = await resolveTextEmbeddingCalls(parsed.queryVector, state, options);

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
  const queryNow = Date.now();
  const initialQuery = parseQuery(query);
  if (initialQuery.stages.filter(({ command }) => command === "FORK").length > 1) {
    throw badRequest("ES|QL queries can contain only one FORK command in a pipeline");
  }
  const expandedQuery = expandEsqlViews(engine, initialQuery.queryText);
  const expanded = parseQuery(expandedQuery);
  validateDedupFullTextRestrictions(expanded.stages);
  validateMmrLimitRequirements(expanded.stages);
  const sourceCommand = expanded.sourceCommand;
  const stages = expanded.stages;
  if (containsChangePointCommand(stages)) requireChangePointLicense(engine);
  const source = commandParts(sourceCommand);
  validatePromqlCollapseStages(source.command, stages);
  validateTimeSeriesInfoStages(source.command, stages);
  const timeZone = initialQuery.timeZone ?? expanded.timeZone ?? options.timeZone ?? "UTC";
  validateEsqlTimeZone(timeZone);
  const topSnippetsSettingsByIndex = new Map<string, Record<string, unknown>>();
  const state: ExpressionParseState = {
    anonymousParameter: 0,
    queryNow,
    timeZone,
    topSnippetsSettingsForRow: (row) => {
      const indexName = sourceIndexForEsqlRow(row);
      if (!indexName) return {};
      if (!topSnippetsSettingsByIndex.has(indexName)) {
        const metadata = engine.listReadableIndices(indexName).find((index) => index.name === indexName);
        topSnippetsSettingsByIndex.set(indexName, metadata?.settings ?? {});
      }
      return topSnippetsSettingsByIndex.get(indexName)!;
    },
    runtimeTextAnalyzers: new Map(),
    computedFields: new Set(),
  };
  if (source.command === "ROW" && /\b(?:MATCH|QSTR|KQL)\s*\(/i.test(source.argument)) {
    state.fullTextMatcher = createEsqlFullTextMatcher(engine, state, []);
  }
  const firstTimeSeriesStats = source.command === "TS" ? firstTimeSeriesStatsStage(stages) : undefined;
  const needsVectorFields = stages.some(({ command, argument }) => command === "MMR"
    || command === "WHERE" && /\bKNN\s*\(/i.test(argument));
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
  let indexPatterns: string[] = [];
  let timeSeriesIndices: ReturnType<ElasticsearchEngine["listReadableIndices"]> = [];
  if (source.command === "ROW") {
    table = await applyExpressionStage({ columns: [], rows: [] }, "ROW", source.argument, options.params, state, options);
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
    const { indices, metadata } = parseFromCommand(source.argument);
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
    const { indices, metadata } = parseFromCommand(source.argument);
    indexPatterns = indices;
    table = await fetchFromSources(
      engine,
      indices,
      metadata,
      options.filter,
      maxRows,
      options.loadDataset,
      needsVectorFields,
    );
  }
  const timestampType = table.columns.find((column) => column.name === "@timestamp")?.type;
  if (timestampType !== undefined) state.timestampType = timestampType;
  const profileStages: Array<{ command: string; took: number }> = [];
  const fillNullWarnings: string[] = [];
  const timeSeriesInfoWarnings: string[] = [];
  let fillNullTargetCount = 0;
  const applyStage = async (currentTable: EsqlTable, stage: EsqlPipelineStage, allowFork: boolean): Promise<EsqlTable> => {
    const stageStarted = performance.now();
    const previousFullTextMatcher = state.fullTextMatcher;
    if (/\b(?:MATCH|QSTR|KQL)\s*\(/i.test(stage.argument)) {
      state.fullTextMatcher = createEsqlFullTextMatcher(engine, state, currentTable.columns);
      if (/\b(?:MATCH|QSTR|KQL)\s*\(/i.test(stage.argument)) {
        validateEsqlSemanticMatchFields(stage.command, stage.argument, options.params, state, currentTable.columns);
      }
    }
    let nextTable: EsqlTable;
    const semanticMatchCandidateExpression = stage.command === "WHERE" && /\bMATCH\s*\(/i.test(stage.argument)
      ? parseExpression(stage.argument, options.params, { ...state })
      : undefined;
    const semanticMatchExpression = semanticMatchCandidateExpression
      && esqlSemanticTextMatchCalls(semanticMatchCandidateExpression, currentTable.columns).length > 0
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
        : parseStatsStage(currentTable, stage.argument, options.params, state);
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
    else if (stage.command === "RERANK") nextTable = await applyRerankStage(currentTable, stage.argument, options.params, state, options);
    else if (stage.command === "MMR") nextTable = await applyMmrStage(engine, currentTable, stage.argument, options.params, state, options);
    else if (stage.command === "LOOKUP JOIN") {
      const lookup = parseLookupJoin(stage.argument, options.params, state);
      indexPatterns.push(lookup.index);
      nextTable = applyLookupJoin(engine, currentTable, lookup, maxRows, evaluationOptions(state, currentTable.columns));
    }
    else if (stage.command === "ENRICH") nextTable = applyEnrichStage(engine, currentTable, stage.argument);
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
    else if (stage.command === "EVAL") nextTable = await applyExpressionStage(currentTable, stage.command, stage.argument, options.params, state, options);
    else nextTable = applySimpleStage(currentTable, stage.command, stage.argument, options.params, state);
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
    profileStages.push({ command: stage.command, took: Math.max(0, Math.round(performance.now() - stageStarted)) });
    return nextTable;
  };
  for (const stage of stages) {
    table = await applyStage(table, stage, true);
  }
  const took = Math.max(0, Math.round(performance.now() - started));
  return {
    took,
    is_partial: false,
    ...(table.shards ? { _shards: table.shards } : {}),
    columns: table.columns,
    values: table.rows.map((row) => table.columns.map((column) => serializeEsqlValue(sourceField(row, column.name) ?? null, column.type, timeZone))),
    ...(fillNullWarnings.length > 0 || timeSeriesInfoWarnings.length > 0
      ? { warnings: [...fillNullWarnings, ...timeSeriesInfoWarnings] }
      : {}),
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
