import { performance } from "node:perf_hooks";
import { isIP } from "node:net";
import { badRequest, notFound } from "./errors.js";
import { compileGrokPattern } from "./grok.js";
import type { ElasticsearchEngine } from "./engine.js";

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
}

export interface EsqlExecutionOptions {
  params?: unknown;
  filter?: unknown;
  profile?: boolean;
  includeExecutionMetadata?: boolean;
  queryName?: string;
  includeFrozen?: boolean;
  allowPartialResults?: boolean;
  maxRows?: number;
}

interface EsqlTable {
  columns: EsqlColumn[];
  rows: Array<Record<string, unknown>>;
  shards?: { total: number; successful: number; skipped: number; failed: number };
  totalRows?: number;
}

type Expr =
  | { kind: "literal"; value: unknown }
  | { kind: "field"; name: string }
  | { kind: "star" }
  | { kind: "list"; values: Expr[] }
  | { kind: "unary"; operator: string; value: Expr }
  | { kind: "binary"; operator: string; left: Expr; right: Expr }
  | { kind: "between"; value: Expr; lower: Expr; upper: Expr; not: boolean }
  | { kind: "is_null"; value: Expr; not: boolean }
  | { kind: "cast"; value: Expr; target: string }
  | { kind: "call"; name: string; args: Expr[] }
  | { kind: "case"; branches: Array<{ when: Expr; then: Expr }>; otherwise?: Expr };

interface ExpressionParseState {
  anonymousParameter: number;
}

interface ExprToken {
  kind: "word" | "identifier" | "string" | "number" | "symbol" | "parameter" | "identifier_parameter";
  value: string;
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
    if ("(),[].+-*/%<>=:;".includes(character)) {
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
      } else if (this.#consumeSymbol(",")) args.push(interval, this.#expression(0));
      else throw badRequest("ES|QL DATE_TRUNC requires an interval and a date field");
      while (this.#consumeSymbol(",")) args.push(this.#expression(0));
      this.#expectSymbol(")");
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
    default:
      throw badRequest(`ES|QL cannot cast values to [${target}]`);
  }
}

function regexForLike(pattern: string, wildcard = false): RegExp {
  const source = [...pattern].map((character) => {
    if (character === "%") return ".*";
    if (character === "_") return ".";
    if (wildcard && character === "*") return ".*";
    if (wildcard && character === "?") return ".";
    return ".+^${}()|[]\\".includes(character) ? `\\${character}` : character;
  }).join("");
  return new RegExp(`^${source}$`, "s");
}

function evaluateCall(name: string, args: unknown[]): unknown {
  const values = args.map((value) => value instanceof Date ? value.toISOString() : value);
  const upper = name.toUpperCase();
  switch (upper) {
    case "COALESCE":
    case "IFNULL":
      return values.find((value) => value !== null && value !== undefined) ?? null;
    case "CASE":
      return truth(values[0]) ? (values[1] ?? null) : (values[2] ?? null);
    case "CONCAT":
      return values.some((value) => value === null || value === undefined) ? null : values.map(String).join("");
    case "LOWER": return values[0] == null ? null : String(values[0]).toLowerCase();
    case "UPPER": return values[0] == null ? null : String(values[0]).toUpperCase();
    case "TRIM": return values[0] == null ? null : String(values[0]).trim();
    case "LENGTH":
    case "STRLEN": return values[0] == null ? null : String(values[0]).length;
    case "ABS": return values[0] == null ? null : Math.abs(Number(values[0]));
    case "ROUND": return values[0] == null ? null : Number(Number(values[0]).toFixed(Number(values[1] ?? 0)));
    case "FLOOR": return values[0] == null ? null : Math.floor(Number(values[0]));
    case "CEIL":
    case "CEILING": return values[0] == null ? null : Math.ceil(Number(values[0]));
    case "SQRT": return values[0] == null ? null : Math.sqrt(Number(values[0]));
    case "POW":
    case "POWER": return values.some((value) => value == null) ? null : Number(values[0]) ** Number(values[1]);
    case "TO_STRING": return values[0] == null ? null : String(values[0]);
    case "TO_INTEGER":
    case "TO_LONG": return values[0] == null || !Number.isFinite(Number(values[0])) ? null : Math.trunc(Number(values[0]));
    case "TO_DOUBLE":
    case "TO_FLOAT": return values[0] == null || !Number.isFinite(Number(values[0])) ? null : Number(values[0]);
    case "TO_BOOLEAN": return castValue(values[0], "boolean");
    case "TO_DATETIME":
    case "TO_DATE": return castValue(values[0], "date");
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
      const date = new Date(String(values[1]));
      if (Number.isNaN(date.getTime())) return null;
      const units: Record<string, number> = {
        year: date.getUTCFullYear(), years: date.getUTCFullYear(), month: date.getUTCMonth() + 1, months: date.getUTCMonth() + 1,
        day: date.getUTCDate(), days: date.getUTCDate(), hour: date.getUTCHours(), hours: date.getUTCHours(),
        minute: date.getUTCMinutes(), minutes: date.getUTCMinutes(), second: date.getUTCSeconds(), seconds: date.getUTCSeconds(),
        day_of_week: (date.getUTCDay() + 6) % 7 + 1, day_of_year: Math.floor((date.getTime() - Date.UTC(date.getUTCFullYear(), 0, 1)) / 86_400_000) + 1,
      };
      return units[unit] ?? null;
    }
    default:
      throw badRequest(`ES|QL function [${name}] is not supported`);
  }
}

interface ExpressionEvaluationOptions {
  eql?: boolean;
  caseSensitive?: boolean;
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
    : (() => {
      try {
        return new RegExp("^(?:" + String(pattern) + ")$", caseSensitive ? "" : "i");
      } catch {
        throw badRequest("EQL regex pattern is invalid");
      }
    })();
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
    const base = values[1] == null ? (source.toLowerCase().startsWith("0x") ? 16 : 10) : Number(values[1]);
    if (!Number.isInteger(base) || base < 2 || base > 36) return null;
    if (/^[+-]?(?:\d+\.\d*|\d*\.\d+)(?:[eE][+-]?\d+)?$/.test(source) && base === 10) {
      const number = Number(source);
      return Number.isFinite(number) ? number : null;
    }
    const sign = source.startsWith("-") ? -1 : 1;
    const unsigned = source.replace(/^[+-]/, "").replace(/^0x/i, "");
    const number = parseInt(unsigned, base) * sign;
    return Number.isFinite(number) ? number : null;
  }
  if (upper === "STRING") return values[0] == null ? null : String(values[0]);
  return evaluateCall(upper, values);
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
    case "cast": return castValue(evaluate(expression.value, row, options), expression.target);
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
      if (operator === "LIKE") return regexForLike(String(right)).test(String(left));
      if (operator === "NOT LIKE") return !regexForLike(String(right)).test(String(left));
      if (options.eql && ["RLIKE", "REGEX", "REGEX~", "NOT REGEX", "NOT REGEX~"].includes(operator)) {
        const patterns = expressionValues(right);
        const caseSensitive = !operator.endsWith("~") && (options.caseSensitive ?? true);
        const matched = expressionValues(left).some((leftValue) => leftValue !== null && leftValue !== undefined
          && patterns.some((pattern) => pattern !== null && pattern !== undefined
            && eqlPatternMatch(leftValue, pattern, "regex", caseSensitive)));
        return operator.startsWith("NOT ") ? !matched : matched;
      }
      if (operator === "RLIKE") return new RegExp(String(right)).test(String(left));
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
      const values = expression.args.map((argument) => evaluate(argument, row, options));
      return options.eql
        ? evaluateEqlCall(expression.name, values, options.caseSensitive ?? true)
        : evaluateCall(expression.name, values);
    }
  }
}

function parseExpression(value: string, params: unknown, state: ExpressionParseState = { anonymousParameter: 0 }): Expr {
  return new ExpressionParser(value, params, state).parse();
}

function normalizeEqlOptionalFields(condition: string): string {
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
    if (character === "?" && (/[A-Za-z0-9_]/.test(condition[position + 1] ?? "")
      || condition[position + 1] === String.fromCharCode(96))) continue;
    result += character;
  }
  return result;
}

export function evaluateEqlWhere(condition: string, source: Record<string, unknown>, caseSensitive = true): boolean {
  const expression = parseExpression(normalizeEqlOptionalFields(condition), undefined);
  return truth(evaluate(expression, source, { eql: true, caseSensitive }));
}

function splitTopLevel(value: string, separator: string): string[] {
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
    else if (character === "(" || character === "[") depth += 1;
    else if (character === ")" || character === "]") depth -= 1;
    else if (depth === 0 && value.startsWith(separator, position)) {
      parts.push(value.slice(start, position).trim());
      start = position + separator.length;
      position += separator.length - 1;
    }
  }
  parts.push(value.slice(start).trim());
  return parts.filter(Boolean);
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
    else if (character === "(" || character === "[") depth += 1;
    else if (character === ")" || character === "]") depth -= 1;
    else if (depth === 0 && value.slice(position, position + keyword.length).toUpperCase() === keyword
      && (position === 0 || !/[A-Za-z0-9_]/.test(value[position - 1]!))
      && (position + keyword.length === value.length || !/[A-Za-z0-9_]/.test(value[position + keyword.length]!))) return position;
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

function expressionName(expression: Expr): string {
  if (expression.kind === "field") return expression.name;
  if (expression.kind === "call") return `${expression.name.toLowerCase()}(${expression.args.map(expressionName).join(", ")})`;
  if (expression.kind === "literal") return String(expression.value);
  return "?column?";
}

function inferredExpressionType(expression: Expr, columns: EsqlColumn[]): string {
  if (expression.kind === "field") return columns.find((column) => column.name === expression.name)?.type ?? "keyword";
  if (expression.kind === "literal") {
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
    if (["LENGTH", "STRLEN", "COUNT", "COUNT_DISTINCT", "DATE_EXTRACT", "TO_INTEGER", "TO_LONG"].includes(upper)) return "long";
    if (["ABS", "AVG", "SUM", "ROUND", "FLOOR", "CEIL", "CEILING", "SQRT", "POW", "POWER", "TO_DOUBLE", "TO_FLOAT"].includes(upper)) return "double";
    if (["NOW", "TO_DATETIME", "TO_DATE", "DATE_TRUNC"].includes(upper)) return "date";
    if (["STARTS_WITH", "ENDS_WITH", "CONTAINS", "MATCH", "MATCH_PHRASE"].includes(upper)) return "boolean";
    if (["LOWER", "UPPER", "TRIM", "CONCAT", "TO_STRING", "COALESCE", "IFNULL"].includes(upper)) return expression.args.length > 0 ? inferredExpressionType(expression.args[0]!, columns) : "keyword";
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
  if (["byte", "short", "integer", "unsigned_long"].includes(type)) return "integer";
  if (["float", "half_float", "scaled_float"].includes(type)) return "double";
  if (["constant_keyword", "wildcard", "text"].includes(type)) return "keyword";
  return type;
}

function sourceField(source: Record<string, unknown>, name: string): unknown {
  return fieldValue(source, name);
}

function projectWildcard(columns: EsqlColumn[], pattern: string): EsqlColumn[] {
  const regex = regexForLike(pattern.replaceAll("*", "%").replaceAll("?", "_"));
  return columns.filter((column) => regex.test(column.name));
}

function parseExpressionAlias(value: string, params: unknown, state?: ExpressionParseState): { expression: Expr; name: string; type: string } {
  const { expression: source, alias } = splitAlias(value);
  const parsed = parseExpression(source, params, state);
  return { expression: parsed, name: alias ?? expressionName(parsed), type: inferredExpressionType(parsed, []) };
}

function splitPipeline(value: string): string[] {
  const stages: string[] = [];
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
    else if (character === "(" || character === "[") depth += 1;
    else if (character === ")" || character === "]") depth -= 1;
    else if (character === "|" && depth === 0 && value[position - 1] !== "|" && value[position + 1] !== "|") {
      stages.push(value.slice(start, position).trim());
      start = position + 1;
    }
  }
  stages.push(value.slice(start).trim());
  if (stages.some((stage) => stage.length === 0)) throw badRequest("ES|QL pipelines cannot contain an empty command");
  return stages;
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

function fetchFromTable(
  engine: ElasticsearchEngine,
  indices: string[],
  metadataFields: string[],
  filter: unknown,
  maxRows: number,
): EsqlTable {
  const pattern = indices.join(",");
  const indexMetadata = engine.listIndices(pattern);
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
      ...(searchAfter ? { search_after: searchAfter } : {}),
    });
    shards ??= result._shards;
    total = result.hits.total.value;
    for (const hit of result.hits.hits) {
      const row: Record<string, unknown> = { ...(hit._source ?? {}) };
      if (metadataFields.includes("_id")) row._id = hit._id;
      if (metadataFields.includes("_index")) row._index = hit._index;
      if (metadataFields.includes("_score")) row._score = hit._score;
      if (metadataFields.includes("_version")) row._version = hit._version;
      if (metadataFields.includes("_ignored")) row._ignored = [];
      rows.push(row);
    }
    const lastHit = result.hits.hits.at(-1);
    if (!lastHit?.sort || result.hits.hits.length < pageSize) break;
    searchAfter = lastHit.sort;
  }
  return { columns, rows, ...(shards ? { shards } : {}), totalRows: Number.isFinite(total) ? total : rows.length };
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
  if (Object.hasOwn(row, name)) {
    row[name] = value;
    return;
  }
  const segments = name.split(".");
  let current = row;
  for (const segment of segments.slice(0, -1)) {
    const nested = current[segment];
    if (nested === null || typeof nested !== "object" || Array.isArray(nested)) current[segment] = {};
    current = current[segment] as Record<string, unknown>;
  }
  current[segments.at(-1)!] = value;
}

function expressionFieldNames(expression: Expr): Set<string> {
  const fields = new Set<string>();
  const visit = (item: Expr): void => {
    switch (item.kind) {
      case "field": fields.add(item.name); break;
      case "list": item.values.forEach(visit); break;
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
        const result = structuredClone(row);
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
        if (!truth(evaluate(condition, combined))) continue;
        if (rows.length >= maxRows) throw badRequest(`ES|QL LOOKUP JOIN result exceeds the maximum row count [${maxRows}]`);
        rows.push(combined);
        matched = true;
      }
      if (!matched) {
        if (rows.length >= maxRows) throw badRequest(`ES|QL LOOKUP JOIN result exceeds the maximum row count [${maxRows}]`);
        const result = structuredClone(row);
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
  return { expression: new RegExp(source), captures };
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
  const lookupJoin = stage.match(/^LOOKUP\s+JOIN(?:\s+([\s\S]*))?$/i);
  if (lookupJoin) return { command: "LOOKUP JOIN", argument: lookupJoin[1]?.trim() ?? "" };
  const match = stage.match(/^([A-Za-z_]+)(?:\s+([\s\S]*))?$/);
  if (!match) throw badRequest(`ES|QL command [${stage}] is invalid`);
  return { command: match[1]!.toUpperCase(), argument: match[2]?.trim() ?? "" };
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

function applySimpleStage(table: EsqlTable, command: string, argument: string, params: unknown, state: ExpressionParseState): EsqlTable {
  if (command === "WHERE") {
    const expression = parseExpression(argument, params, state);
    assertExpressionFields(expression, table.columns);
    table.rows = table.rows.filter((row) => truth(evaluate(expression, row)));
    return table;
  }
  if (command === "EVAL" || command === "ROW") {
    const expressions = splitTopLevel(argument, ",").map((item) => parseNamedExpression(item, params, state));
    if (expressions.length === 0) throw badRequest(`ES|QL ${command} requires at least one expression`);
    if (command === "ROW") {
      const row: Record<string, unknown> = {};
      for (const item of expressions) row[item.name] = evaluate(item.expression, row);
      return {
        columns: expressions.map((item) => ({ name: item.name, type: inferredExpressionType(item.expression, []) })),
        rows: [row],
      };
    }
    for (const item of expressions) {
      assertExpressionFields(item.expression, table.columns);
      const type = inferredExpressionType(item.expression, table.columns);
      for (const row of table.rows) row[item.name] = evaluate(item.expression, row);
      const existing = table.columns.find((column) => column.name === item.name);
      if (existing) existing.type = type;
      else table.columns.push({ name: item.name, type });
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
    table.rows.sort((left, right) => {
      for (const item of sortItems) {
        const leftValue = evaluate(item.expression, left);
        const rightValue = evaluate(item.expression, right);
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
  if (command === "LIMIT") {
    const value = evaluate(parseExpression(argument, params, state), {});
    const limit = Number(value);
    if (!Number.isSafeInteger(limit) || limit < 0) throw badRequest("ES|QL LIMIT must be a non-negative integer");
    table.rows = table.rows.slice(0, limit);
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
  type: string;
}

function parseStatsStage(table: EsqlTable, argument: string, params: unknown, state: ExpressionParseState): EsqlTable {
  const byPosition = findTopLevelKeyword(argument, "BY");
  const metricText = (byPosition < 0 ? argument : argument.slice(0, byPosition)).trim();
  const groupText = byPosition < 0 ? "" : argument.slice(byPosition + 2).trim();
  const groups = groupText ? splitTopLevel(groupText, ",").map((part) => {
    const { expression: source, alias } = splitAlias(part);
    const expression = parseExpression(source, params, state);
    assertExpressionFields(expression, table.columns);
    return { expression, name: alias ?? expressionName(expression), type: inferredExpressionType(expression, table.columns) };
  }) : [];
  const metrics: AggregateProjection[] = splitTopLevel(metricText, ",").map((part) => {
    const named = parseNamedExpression(part, params, state);
    const expression = named.expression;
    if (expression.kind !== "call") throw badRequest("ES|QL STATS expressions must use an aggregate function");
    const operation = expression.name.toUpperCase();
    const argumentExpression = expression.args[0];
    const supported = ["COUNT", "COUNT_DISTINCT", "SUM", "AVG", "MIN", "MAX", "MEDIAN", "VALUES"];
    if (!supported.includes(operation)) throw badRequest(`ES|QL aggregate [${operation}] is not supported`);
    if (operation !== "COUNT" && (!argumentExpression || argumentExpression.kind === "star")) {
      throw badRequest(`ES|QL aggregate [${operation}] requires a field`);
    }
    if (expression.args.length > 1) throw badRequest(`ES|QL aggregate [${operation}] accepts one argument`);
    if (argumentExpression && argumentExpression.kind !== "star") assertExpressionFields(argumentExpression, table.columns);
    const type = operation === "COUNT" || operation === "COUNT_DISTINCT" ? "long"
      : operation === "AVG" || operation === "SUM" ? "double"
        : operation === "VALUES" ? "keyword"
          : inferredExpressionType(argumentExpression!, table.columns);
    return { name: named.name, expression, operation, ...(argumentExpression ? { argument: argumentExpression } : {}), type };
  });
  if (groups.length === 0 && metrics.length === 0) throw badRequest("ES|QL STATS requires an aggregate or BY field");
  const grouped = new Map<string, { keys: unknown[]; rows: Array<Record<string, unknown>> }>();
  if (groups.length === 0) grouped.set("[]", { keys: [], rows: table.rows });
  for (const row of table.rows) {
    const keys = groups.map((group) => evaluate(group.expression, row));
    const key = JSON.stringify(keys.map((value) => value === undefined ? { __undefined: true } : value));
    const bucket = grouped.get(key) ?? { keys, rows: [] };
    bucket.rows.push(row);
    grouped.set(key, bucket);
  }
  const rows = [...grouped.values()].map(({ keys, rows: bucketRows }) => {
    const result: Record<string, unknown> = {};
    groups.forEach((group, position) => { result[group.name] = keys[position]; });
    for (const metric of metrics) {
      const values = metric.operation === "COUNT" && metric.argument?.kind === "star"
        ? bucketRows.map(() => 1)
        : bucketRows.map((row) => metric.argument ? evaluate(metric.argument, row) : 1)
          .filter((value) => value !== null && value !== undefined);
      const numeric = values.map(Number).filter(Number.isFinite);
      if (metric.operation === "COUNT") result[metric.name] = values.length;
      else if (metric.operation === "COUNT_DISTINCT") result[metric.name] = new Set(values.map((value) => JSON.stringify(value))).size;
      else if (metric.operation === "SUM") result[metric.name] = numeric.length ? numeric.reduce((sum, value) => sum + value, 0) : null;
      else if (metric.operation === "AVG") result[metric.name] = numeric.length ? numeric.reduce((sum, value) => sum + value, 0) / numeric.length : null;
      else if (metric.operation === "MIN") result[metric.name] = values.length ? values.reduce((left, right) => compare(left, right) <= 0 ? left : right) : null;
      else if (metric.operation === "MAX") result[metric.name] = values.length ? values.reduce((left, right) => compare(left, right) >= 0 ? left : right) : null;
      else if (metric.operation === "MEDIAN") {
        numeric.sort((left, right) => left - right);
        const middle = Math.floor(numeric.length / 2);
        result[metric.name] = numeric.length === 0 ? null : numeric.length % 2 === 0
          ? (numeric[middle - 1]! + numeric[middle]!) / 2
          : numeric[middle];
      } else {
        const unique = new Map(values.map((value) => [JSON.stringify(value), value]));
        result[metric.name] = [...unique.values()];
      }
    }
    return result;
  });
  return {
    columns: [
      ...groups.map(({ name, type }) => ({ name, type })),
      ...metrics.map(({ name, type }) => ({ name, type })),
    ],
    rows,
  };
}

function parseQuery(query: string): { sourceCommand: string; stages: Array<{ command: string; argument: string }> } {
  const parts = splitPipeline(query);
  const source = commandParts(parts[0]!);
  if (source.command !== "FROM" && source.command !== "ROW") throw badRequest("ES|QL queries must start with FROM or ROW");
  const stages = parts.slice(1).map(commandParts);
  if (stages.some(({ command }) => command === "FROM" || command === "ROW")) {
    throw badRequest("ES|QL FROM and ROW commands can only appear at the start of a query");
  }
  return { sourceCommand: parts[0]!, stages };
}

export function validateEsqlQuerySyntax(query: string): void {
  if (typeof query !== "string" || query.trim().length === 0) throw badRequest("ES|QL query must be a non-empty string");
  const parsed = parseQuery(query);
  const source = commandParts(parsed.sourceCommand);
  const state: ExpressionParseState = { anonymousParameter: 0 };
  if (source.command === "FROM") parseFromCommand(source.argument);
  else for (const expression of splitTopLevel(source.argument, ",")) parseNamedExpression(expression, undefined, state);
  for (const stage of parsed.stages) {
    if (stage.command === "WHERE") parseExpression(stage.argument, undefined, state);
    else if (stage.command === "EVAL") {
      for (const expression of splitTopLevel(stage.argument, ",")) parseNamedExpression(expression, undefined, state);
    } else if (stage.command === "STATS") {
      parseStatsStage({ columns: [], rows: [] }, stage.argument, undefined, state);
    } else if (stage.command === "DISSECT" || stage.command === "GROK") {
      const input = parseTextPatternInput(stage.command, stage.argument);
      if (stage.command === "DISSECT") compileDissectPattern(input.pattern);
      else compileGrokPattern(input.pattern);
    } else if (stage.command === "LOOKUP JOIN") {
      parseLookupJoin(stage.argument);
    } else if (stage.command === "ENRICH") {
      parseEnrichStage(stage.argument);
    } else if (stage.command === "SORT" || stage.command === "ORDER") {
      for (const expression of splitTopLevel(stage.argument, ",")) parseSortItem(expression, undefined, state);
    } else if (stage.command === "LIMIT") parseExpression(stage.argument, undefined, state);
    else if (["KEEP", "DROP", "MV_EXPAND"].includes(stage.command)) {
      if (!stage.argument) throw badRequest(`ES|QL ${stage.command} requires a field`);
    } else if (stage.command === "RENAME") {
      for (const expression of splitTopLevel(stage.argument, ",")) splitAlias(expression);
    } else throw badRequest(`ES|QL command [${stage.command}] is not supported`);
  }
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

export function executeEsql(
  engine: ElasticsearchEngine,
  query: string,
  options: EsqlExecutionOptions = {},
): EsqlResult {
  if (typeof query !== "string" || query.trim().length === 0) throw badRequest("ES|QL request requires a non-empty [query]");
  const started = performance.now();
  const expandedQuery = expandEsqlViews(engine, query);
  const { sourceCommand, stages } = parseQuery(expandedQuery);
  const source = commandParts(sourceCommand);
  const state: ExpressionParseState = { anonymousParameter: 0 };
  const maxRows = options.maxRows ?? 100_000;
  if (!Number.isSafeInteger(maxRows) || maxRows < 1 || maxRows > 1_000_000) throw badRequest("ES|QL maximum row count must be between 1 and 1000000");
  let table: EsqlTable;
  let indexPatterns: string[] = [];
  if (source.command === "ROW") {
    table = applySimpleStage({ columns: [], rows: [] }, "ROW", source.argument, options.params, state);
  } else {
    const { indices, metadata } = parseFromCommand(source.argument);
    indexPatterns = indices;
    table = fetchFromTable(engine, indices, metadata, options.filter, maxRows);
  }
  const profileStages: Array<{ command: string; took: number }> = [];
  for (const stage of stages) {
    const stageStarted = performance.now();
    if (stage.command === "STATS") table = parseStatsStage(table, stage.argument, options.params, state);
    else if (stage.command === "LOOKUP JOIN") {
      const lookup = parseLookupJoin(stage.argument, options.params, state);
      indexPatterns.push(lookup.index);
      table = applyLookupJoin(engine, table, lookup, maxRows);
    }
    else if (stage.command === "ENRICH") table = applyEnrichStage(engine, table, stage.argument);
    else table = applySimpleStage(table, stage.command, stage.argument, options.params, state);
    profileStages.push({ command: stage.command, took: Math.max(0, Math.round(performance.now() - stageStarted)) });
  }
  const took = Math.max(0, Math.round(performance.now() - started));
  return {
    took,
    is_partial: false,
    ...(table.shards ? { _shards: table.shards } : {}),
    columns: table.columns,
    values: table.rows.map((row) => table.columns.map((column) => sourceField(row, column.name) ?? null)),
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
