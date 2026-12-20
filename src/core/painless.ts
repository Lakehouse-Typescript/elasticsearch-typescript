import { isIP } from "node:net";
import { randomBytes, randomInt as cryptoRandomInt } from "node:crypto";
import {
  ChronoField as JodaChronoField,
  ChronoUnit as JodaChronoUnit,
  DateTimeFormatter as JodaDateTimeFormatter,
  Duration as JodaDuration,
  Instant as JodaInstant,
  LocalDate as JodaLocalDate,
  LocalDateTime as JodaLocalDateTime,
  LocalTime as JodaLocalTime,
  OffsetDateTime as JodaOffsetDateTime,
  OffsetTime as JodaOffsetTime,
  Period as JodaPeriod,
  ZoneId as JodaZoneId,
  ZoneOffset as JodaZoneOffset,
  ZoneOffsetTransition as JodaZoneOffsetTransition,
  ZoneRules as JodaZoneRules,
  ZoneRulesProvider as JodaZoneRulesProvider,
  ZonedDateTime as JodaZonedDateTime,
} from "@js-joda/core";
import "@js-joda/timezone";
import { ApiError } from "./errors.js";
import { parseRankVectorField, type RankVectorFieldValues } from "./rank-vectors.js";
import { geoShapeBounds, parseGeoShape } from "./geo-shape.js";
import { isSafePathSegment } from "./safe-path.js";
import { compileSafeRegex } from "./safe-regex.js";
import { compileSimplePainlessRegex } from "./lucene-regex.js";

export const PAINLESS_EXECUTION_CONTEXTS = [
  "painless_test",
  "update",
  "bucket_script",
  "bucket_selector",
  "filter",
  "score",
  "aggs",
  "boolean_field",
  "date_field",
  "double_field",
  "geo_point_field",
  "geometry_field",
  "ip_field",
  "keyword_field",
  "long_field",
  "composite_field",
] as const;

export const PAINLESS_EXECUTE_API_CONTEXTS = [
  "painless_test",
  "filter",
  "score",
  "boolean_field",
  "date_field",
  "double_field",
  "geo_point_field",
  "ip_field",
  "keyword_field",
  "long_field",
  "composite_field",
] as const;

export type PainlessExecutionContext = typeof PAINLESS_EXECUTION_CONTEXTS[number];
export type PainlessExecuteApiContext = typeof PAINLESS_EXECUTE_API_CONTEXTS[number];
type PainlessRuntimeContext = PainlessExecutionContext | "terms_set" | "ingest";

type Token = { kind: "number" | "string" | "identifier" | "operator" | "eof"; value: string; position: number };
type Expression =
  | { kind: "literal"; value: unknown }
  | { kind: "name"; name: string }
  | { kind: "unary"; operator: string; operand: Expression; prefix: boolean }
  | { kind: "binary"; operator: string; left: Expression; right: Expression }
  | { kind: "conditional"; condition: Expression; whenTrue: Expression; whenFalse: Expression }
  | { kind: "member"; target: Expression; property: string }
  | { kind: "index"; target: Expression; index: Expression }
  | { kind: "call"; target: Expression; args: Expression[] }
  | { kind: "lambda"; parameters: string[]; expression?: Expression; body?: Statement }
  | { kind: "method_reference"; target: Expression; method: string }
  | { kind: "assignment"; operator: string; target: Expression; value: Expression }
  | { kind: "new"; className: string; args: Expression[]; initializer?: Expression[] };

type Statement =
  | { kind: "block"; statements: Statement[] }
  | { kind: "expression"; expression: Expression }
  | { kind: "declaration"; name: string; initializer?: Expression }
  | { kind: "return"; expression?: Expression }
  | { kind: "if"; condition: Expression; whenTrue: Statement; whenFalse?: Statement }
  | { kind: "while"; condition: Expression; body: Statement; doFirst: boolean }
  | { kind: "for"; initializer?: Statement; condition?: Expression; update?: Expression; body: Statement }
  | { kind: "for_in"; name: string; iterable: Expression; body: Statement }
  | { kind: "break" | "continue" };

const TYPE_NAMES = new Set([
  "def", "var", "boolean", "byte", "short", "char", "int", "long", "float", "double", "String", "Object",
  "Map", "HashMap", "LinkedHashMap", "List", "ArrayList", "Set", "HashSet", "BitSet", "Comparator", "Random", "Collector", "Collectors", "Stream", "IntStream", "LongStream", "DoubleStream", "Spliterator", "IntSummaryStatistics", "LongSummaryStatistics", "DoubleSummaryStatistics", "Clock", "Instant", "Date", "ZonedDateTime", "OffsetDateTime", "OffsetTime", "ZoneId", "ZoneOffset", "ZoneRules", "ZoneRulesProvider", "ZoneOffsetTransition", "ZoneOffsetTransitionRule", "ZoneOffsetTransitionRule.TimeDefinition", "LocalDate", "LocalDateTime", "LocalTime", "Duration", "Period", "Year", "YearMonth", "MonthDay", "Month", "DayOfWeek", "ChronoUnit", "ChronoField", "DateTimeFormatter", "FormatStyle", "GeoBoundingBox",
]);

const OPERATORS = [">>>=", "<<=", ">>=", "===", "!==", "...", "?.", "::", "->", "++", "--", "&&", "||", "==", "!=", "<=", ">=", "<<", ">>>", ">>", "+=", "-=", "*=", "/=", "%=", "&=", "|=", "^=", "?", ":", "+", "-", "*", "/", "%", "!", "~", "<", ">", "=", "&", "|", "^", ".", ",", ";", "(", ")", "[", "]", "{", "}"];

function scriptError(message: string): ApiError {
  return new ApiError(400, "script_exception", message);
}

function popcount8(value: number): number {
  let bits = value & 0xff;
  bits = bits - ((bits >>> 1) & 0x55);
  bits = (bits & 0x33) + ((bits >>> 2) & 0x33);
  return (bits + (bits >>> 4)) & 0x0f;
}

function lex(source: string): Token[] {
  const tokens: Token[] = [];
  let position = 0;
  while (position < source.length) {
    const char = source[position]!;
    if (/\s/.test(char)) {
      position += 1;
      continue;
    }
    if (source.startsWith("//", position)) {
      const end = source.indexOf("\n", position + 2);
      position = end < 0 ? source.length : end + 1;
      continue;
    }
    if (source.startsWith("/*", position)) {
      const end = source.indexOf("*/", position + 2);
      if (end < 0) throw scriptError(`unterminated comment at offset [${position}]`);
      position = end + 2;
      continue;
    }
    if (char === "'" || char === '"') {
      const start = position;
      const delimiter = source.startsWith('"""', position) ? '"""' : char;
      position += delimiter.length;
      let value = "";
      let closed = false;
      while (position < source.length) {
        if (source.startsWith(delimiter, position)) {
          position += delimiter.length;
          closed = true;
          break;
        }
        const next = source[position]!;
        if (next === "\\") {
          position += 1;
          const escaped = source[position];
          if (escaped === undefined) break;
          const replacements: Record<string, string> = { n: "\n", r: "\r", t: "\t", b: "\b", f: "\f", "0": "\0" };
          if (escaped === "u") {
            const digits = source.slice(position + 1, position + 5);
            if (!/^[0-9a-fA-F]{4}$/.test(digits)) throw scriptError(`invalid unicode escape at offset [${position - 1}]`);
            value += String.fromCharCode(Number.parseInt(digits, 16));
            position += 5;
          } else {
            value += replacements[escaped] ?? escaped;
            position += 1;
          }
        } else {
          value += next;
          position += 1;
        }
      }
      if (!closed) throw scriptError(`unterminated string at offset [${start}]`);
      tokens.push({ kind: "string", value, position: start });
      continue;
    }
    const number = /^(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?[fFdDlL]?/.exec(source.slice(position));
    if (number) {
      tokens.push({ kind: "number", value: number[0], position });
      position += number[0].length;
      continue;
    }
    const identifier = /^[A-Za-z_$][A-Za-z0-9_$]*/.exec(source.slice(position));
    if (identifier) {
      tokens.push({ kind: "identifier", value: identifier[0], position });
      position += identifier[0].length;
      continue;
    }
    const operator = OPERATORS.find((candidate) => source.startsWith(candidate, position));
    if (operator) {
      tokens.push({ kind: "operator", value: operator, position });
      position += operator.length;
      continue;
    }
    throw scriptError(`unexpected character [${char}] at offset [${position}]`);
  }
  tokens.push({ kind: "eof", value: "<eof>", position: source.length });
  return tokens;
}

class Parser {
  readonly #tokens: Token[];
  #cursor = 0;

  constructor(source: string) {
    this.#tokens = lex(source);
  }

  parse(): Statement {
    const statements: Statement[] = [];
    while (!this.#is("<eof>")) {
      const before = this.#cursor;
      if (this.#match(";")) continue;
      statements.push(this.#statement());
      if (before === this.#cursor) throw scriptError(`parser made no progress near [${this.#peek().value}]`);
    }
    return { kind: "block", statements };
  }

  #statement(): Statement {
    if (this.#match("{")) {
      const statements: Statement[] = [];
      while (!this.#is("}") && !this.#is("<eof>")) {
        if (this.#match(";")) continue;
        statements.push(this.#statement());
      }
      this.#expect("}");
      return { kind: "block", statements };
    }
    if (this.#match("return")) {
      const expression = this.#is(";") || this.#is("}") || this.#is("<eof>") ? undefined : this.#expression();
      this.#match(";");
      return { kind: "return", ...(expression ? { expression } : {}) };
    }
    if (this.#match("if")) {
      this.#expect("(");
      const condition = this.#expression();
      this.#expect(")");
      const whenTrue = this.#statement();
      const whenFalse = this.#match("else") ? this.#statement() : undefined;
      return { kind: "if", condition, whenTrue, ...(whenFalse ? { whenFalse } : {}) };
    }
    if (this.#match("while")) {
      this.#expect("(");
      const condition = this.#expression();
      this.#expect(")");
      return { kind: "while", condition, body: this.#statement(), doFirst: false };
    }
    if (this.#match("do")) {
      const body = this.#statement();
      this.#expect("while");
      this.#expect("(");
      const condition = this.#expression();
      this.#expect(")");
      this.#match(";");
      return { kind: "while", condition, body, doFirst: true };
    }
    if (this.#match("for")) return this.#forStatement();
    if (this.#match("break")) {
      this.#match(";");
      return { kind: "break" };
    }
    if (this.#match("continue")) {
      this.#match(";");
      return { kind: "continue" };
    }
    if (this.#looksLikeDeclaration()) return this.#declaration(true);
    const expression = this.#expression();
    this.#match(";");
    return { kind: "expression", expression };
  }

  #forStatement(): Statement {
    this.#expect("(");
    if (this.#looksLikeDeclaration()) {
      const nameOffset = this.#declarationNameOffset(0);
      const afterName = this.#tokens[this.#cursor + nameOffset + 1];
      if (afterName?.value === ":") {
        this.#advance(nameOffset);
        const name = this.#expectIdentifier().value;
        this.#expect(":");
        const iterable = this.#expression();
        this.#expect(")");
        return { kind: "for_in", name, iterable, body: this.#statement() };
      }
    }
    const initializer = this.#looksLikeDeclaration()
      ? this.#declaration(false)
      : this.#is(";") ? undefined : { kind: "expression", expression: this.#expression() } satisfies Statement;
    this.#expect(";");
    const condition = this.#is(";") ? undefined : this.#expression();
    this.#expect(";");
    const update = this.#is(")") ? undefined : this.#expression();
    this.#expect(")");
    return { kind: "for", ...(initializer ? { initializer } : {}), ...(condition ? { condition } : {}), ...(update ? { update } : {}), body: this.#statement() };
  }

  #declaration(consumeSemicolon: boolean): Statement {
    const nameOffset = this.#declarationNameOffset(0);
    this.#advance(nameOffset);
    const name = this.#expectIdentifier().value;
    const initializer = this.#match("=") ? this.#expression() : undefined;
    if (consumeSemicolon) this.#match(";");
    return { kind: "declaration", name, ...(initializer ? { initializer } : {}) };
  }

  #looksLikeDeclaration(offset = 0): boolean {
    const token = this.#tokens[this.#cursor + offset];
    return token?.kind === "identifier" && TYPE_NAMES.has(token.value) && this.#tokens[this.#cursor + offset + this.#declarationNameOffset(offset)]?.kind === "identifier";
  }

  #declarationNameOffset(offset: number): number {
    let cursor = this.#cursor + offset + 1;
    if (this.#tokens[cursor]?.value === "<") {
      let depth = 0;
      do {
        const value = this.#tokens[cursor]?.value;
        if (value === "<") depth += 1;
        else if (value === ">") depth -= 1;
        cursor += 1;
      } while (cursor < this.#tokens.length && depth > 0);
    }
    while (this.#tokens[cursor]?.value === "[" && this.#tokens[cursor + 1]?.value === "]") cursor += 2;
    return cursor - this.#cursor - offset;
  }

  #expression(minimum = 1): Expression {
    let left = this.#prefix();
    left = this.#postfix(left);
    while (true) {
      const token = this.#peek();
      if (token.kind !== "operator" && token.kind !== "identifier") break;
      const operator = token.value;
      if (operator === "->") {
        if (left.kind !== "name") throw scriptError(`expected a lambda parameter before [->] at offset [${token.position}]`);
        this.#advance();
        return this.#lambdaBody([left.name]);
      }
      if (operator === "?" && minimum <= 2) {
        this.#advance();
        const whenTrue = this.#expression();
        this.#expect(":");
        left = { kind: "conditional", condition: left, whenTrue, whenFalse: this.#expression(2) };
        continue;
      }
      const precedence = this.#precedence(operator);
      if (precedence < minimum) break;
      this.#advance();
      if (operator === "as") {
        const type = this.#expectIdentifier().value;
        left = { kind: "binary", operator: `as:${type}`, left, right: { kind: "literal", value: type } };
        continue;
      }
      const right = this.#expression(precedence + (this.#isAssignmentOperator(operator) ? 0 : 1));
      left = this.#isAssignmentOperator(operator)
        ? { kind: "assignment", operator, target: left, value: right }
        : { kind: "binary", operator, left, right };
    }
    return left;
  }

  #prefix(): Expression {
    const token = this.#peek();
    if (token.kind === "operator" && ["!", "~", "+", "-", "++", "--"].includes(token.value)) {
      this.#advance();
      return { kind: "unary", operator: token.value, operand: this.#expression(13), prefix: true };
    }
    if (this.#match("new")) return this.#newExpression();
    if (this.#is("(") && this.#parenthesizedLambdaAhead()) return this.#parenthesizedLambda();
    if (this.#match("(")) {
      if (this.#peek().kind === "identifier" && TYPE_NAMES.has(this.#peek().value) && this.#tokens[this.#cursor + 1]?.value === ")") {
        const type = this.#advance().value;
        this.#expect(")");
        return { kind: "unary", operator: `cast:${type}`, operand: this.#expression(13), prefix: true };
      }
      const expression = this.#expression();
      this.#expect(")");
      return expression;
    }
    if (this.#match("[")) {
      if (this.#match("]")) return { kind: "literal", value: [] };
      const first = this.#expression();
      if (this.#match(":")) {
        const entries: Array<[Expression, Expression]> = [[first, this.#expression()]];
        while (this.#match(",")) {
          if (this.#is("]")) break;
          const key = this.#expression();
          this.#expect(":");
          entries.push([key, this.#expression()]);
        }
        this.#expect("]");
        const object: Record<string, unknown> = {};
        for (const [key, value] of entries) {
          setPainlessProperty(object, String(this.#literalExpression(key)), this.#literalExpression(value));
        }
        return { kind: "literal", value: object };
      }
      const values = [first];
      while (this.#match(",")) {
        if (this.#is("]")) break;
        values.push(this.#expression());
      }
      this.#expect("]");
      return { kind: "call", target: { kind: "name", name: "__array" }, args: values };
    }
    if (token.kind === "number") {
      this.#advance();
      if (/[lL]$/u.test(token.value)) {
        const integer = token.value.slice(0, -1);
        if (!/^\d+$/u.test(integer)) throw scriptError(`invalid long literal [${token.value}]`);
        return { kind: "literal", value: BigInt(integer) };
      }
      const numeric = Number(token.value.replace(/[fFdDlL]$/, ""));
      if (!Number.isFinite(numeric)) throw scriptError(`invalid number [${token.value}]`);
      return { kind: "literal", value: numeric };
    }
    if (token.kind === "string") {
      this.#advance();
      return { kind: "literal", value: token.value };
    }
    if (token.kind === "identifier") {
      this.#advance();
      if (token.value === "true") return { kind: "literal", value: true };
      if (token.value === "false") return { kind: "literal", value: false };
      if (token.value === "null") return { kind: "literal", value: null };
      return { kind: "name", name: token.value };
    }
    throw scriptError(`expected an expression at offset [${token.position}]`);
  }

  #parenthesizedLambdaAhead(): boolean {
    let depth = 0;
    for (let cursor = this.#cursor; cursor < this.#tokens.length; cursor += 1) {
      const value = this.#tokens[cursor]?.value;
      if (value === "(") depth += 1;
      else if (value === ")") {
        depth -= 1;
        if (depth === 0) return this.#tokens[cursor + 1]?.value === "->";
      }
    }
    return false;
  }

  #parenthesizedLambda(): Expression {
    this.#expect("(");
    const parameters: string[] = [];
    while (!this.#is(")") && !this.#is("<eof>")) {
      const first = this.#expectIdentifier().value;
      const name = this.#peek().kind === "identifier" ? this.#expectIdentifier().value : first;
      parameters.push(name);
      if (!this.#match(",")) break;
    }
    this.#expect(")");
    this.#expect("->");
    return this.#lambdaBody(parameters);
  }

  #lambdaBody(parameters: string[]): Expression {
    if (this.#is("{")) return { kind: "lambda", parameters, body: this.#statement() };
    return { kind: "lambda", parameters, expression: this.#expression() };
  }

  #newExpression(): Expression {
    const name = this.#expectIdentifier().value;
    let className = name;
    while (this.#match(".")) className += `.${this.#expectIdentifier().value}`;
    if (this.#match("[")) {
      this.#expect("]");
      if (this.#match("{")) {
        const initializer: Expression[] = [];
        while (!this.#is("}") && !this.#is("<eof>")) {
          initializer.push(this.#expression());
          if (!this.#match(",")) break;
        }
        this.#expect("}");
        return { kind: "new", className, args: [], initializer };
      }
      throw scriptError("array dimensions require an initializer");
    }
    this.#expect("(");
    const args: Expression[] = [];
    while (!this.#is(")") && !this.#is("<eof>")) {
      args.push(this.#expression());
      if (!this.#match(",")) break;
    }
    this.#expect(")");
    return { kind: "new", className, args };
  }

  #postfix(initial: Expression): Expression {
    let expression = initial;
    while (true) {
      if (this.#match("::")) {
        expression = { kind: "method_reference", target: expression, method: this.#expectIdentifier().value };
      } else if (this.#match(".")) {
        expression = { kind: "member", target: expression, property: this.#expectIdentifier().value };
      } else if (this.#match("[")) {
        const index = this.#expression();
        this.#expect("]");
        expression = { kind: "index", target: expression, index };
      } else if (this.#match("(")) {
        const args: Expression[] = [];
        while (!this.#is(")") && !this.#is("<eof>")) {
          args.push(this.#expression());
          if (!this.#match(",")) break;
        }
        this.#expect(")");
        expression = { kind: "call", target: expression, args };
      } else if (["++", "--"].includes(this.#peek().value)) {
        expression = { kind: "unary", operator: this.#advance().value, operand: expression, prefix: false };
      } else {
        return expression;
      }
    }
  }

  #precedence(operator: string): number {
    if (["=", "+=", "-=", "*=", "/=", "%=", "&=", "|=", "^="].includes(operator)) return 1;
    if (operator === "||") return 3;
    if (operator === "&&") return 4;
    if (operator === "|") return 5;
    if (operator === "^") return 6;
    if (operator === "&") return 7;
    if (["==", "!=", "===", "!=="].includes(operator)) return 8;
    if (["<", ">", "<=", ">=", "in", "instanceof", "as"].includes(operator)) return 9;
    if (["<<", ">>", ">>>"].includes(operator)) return 10;
    if (["+", "-"].includes(operator)) return 11;
    if (["*", "/", "%"].includes(operator)) return 12;
    return -1;
  }

  #isAssignmentOperator(operator: string): boolean {
    return ["=", "+=", "-=", "*=", "/=", "%=", "&=", "|=", "^="].includes(operator);
  }

  #peek(): Token { return this.#tokens[this.#cursor]!; }
  #is(value: string): boolean {
    const token = this.#peek();
    return token.kind !== "string" && token.kind !== "number" && token.value === value;
  }
  #match(value: string): boolean { if (!this.#is(value)) return false; this.#cursor += 1; return true; }
  #expect(value: string): Token { if (this.#is(value)) return this.#advance(); throw scriptError(`expected [${value}] at offset [${this.#peek().position}]`); }
  #expectIdentifier(): Token { const token = this.#peek(); if (token.kind !== "identifier") throw scriptError(`expected identifier at offset [${token.position}]`); return this.#advance(); }
  #advance(count = 1): Token { const token = this.#peek(); this.#cursor += count; return token; }

  #literalExpression(expression: Expression): unknown {
    if (expression.kind !== "literal") throw scriptError("map literal keys and values must be literal constants");
    return expression.value;
  }
}

interface DocFieldValue {
  readonly __painlessDocField: true;
  readonly values: unknown[];
}

interface PainlessDateValue {
  readonly __painlessDate: true;
  readonly value: Date;
  readonly epochNanoseconds: bigint;
  readonly preserveNanoseconds: boolean;
}

interface PainlessTemporalValue {
  readonly __painlessTemporal: true;
}

type PainlessFormatStyle = "FULL" | "LONG" | "MEDIUM" | "SHORT";

type PainlessClockSource =
  | { readonly kind: "fixed"; readonly epochNanoseconds: bigint; readonly zoneId: string }
  | { readonly kind: "offset"; readonly base: PainlessClockSource; readonly offsetNanoseconds: bigint }
  | { readonly kind: "tick"; readonly base: PainlessClockSource; readonly tickNanoseconds: bigint };

type PainlessTemporalState =
  | { readonly kind: "localDate"; readonly epochDay: number }
  | { readonly kind: "localTime"; readonly nanoOfDay: bigint }
  | { readonly kind: "localDateTime"; readonly epochDay: number; readonly nanoOfDay: bigint }
  | { readonly kind: "duration"; readonly nanoseconds: bigint }
  | { readonly kind: "period"; readonly years: number; readonly months: number; readonly days: number }
  | { readonly kind: "year"; readonly year: number }
  | { readonly kind: "yearMonth"; readonly year: number; readonly month: number }
  | { readonly kind: "monthDay"; readonly month: number; readonly day: number }
  | { readonly kind: "month"; readonly value: number }
  | { readonly kind: "dayOfWeek"; readonly value: number }
  | { readonly kind: "unit"; readonly unit: string }
  | { readonly kind: "clock"; readonly source: PainlessClockSource }
  | { readonly kind: "instant"; readonly epochNanoseconds: bigint }
  | { readonly kind: "zoneId"; readonly id: string }
  | { readonly kind: "zoneOffset"; readonly totalSeconds: number }
  | { readonly kind: "zoneRules"; readonly id: string; readonly rules: JodaZoneRules }
  | { readonly kind: "zoneOffsetTransition"; readonly transition: JodaZoneOffsetTransition }
  | { readonly kind: "zoneOffsetTransitionRule"; readonly month: number; readonly dayOfMonthIndicator: number; readonly dayOfWeek: number | null; readonly nanoOfDay: bigint; readonly midnightEndOfDay: boolean; readonly timeDefinition: "UTC" | "STANDARD" | "WALL"; readonly standardOffset: number; readonly offsetBefore: number; readonly offsetAfter: number }
  | { readonly kind: "timeDefinition"; readonly value: "UTC" | "STANDARD" | "WALL" }
  | { readonly kind: "zonedDateTime"; readonly value: JodaZonedDateTime }
  | { readonly kind: "offsetDateTime"; readonly value: JodaOffsetDateTime }
  | { readonly kind: "offsetTime"; readonly value: JodaOffsetTime }
  | { readonly kind: "formatter"; readonly pattern: string; readonly locale: string; readonly isoKind?: string; readonly zoneId?: string; readonly localizedKind?: "date" | "time" | "dateTime"; readonly localizedDateStyle?: PainlessFormatStyle; readonly localizedTimeStyle?: PainlessFormatStyle };

interface PainlessListView {
  readonly __painlessListView: true;
  readonly list: unknown[];
  readonly offset: number;
  length: number;
  readonly parent?: PainlessListView;
  readonly backing?: PainlessList;
  readonly liveSize?: boolean;
  readonly readOnly?: boolean;
  readonly fixedSize?: boolean;
}

type PainlessList = unknown[] | PainlessListView;

interface PainlessArrayDequeValue {
  readonly __painlessArrayDeque: true;
}

interface PainlessArrayDequeState {
  readonly values: unknown[];
}

interface PainlessBitSetValue {
  readonly __painlessBitSet: true;
}

interface PainlessBitSetState {
  words: bigint[];
  wordsInUse: number;
  sizeIsSticky: boolean;
}

interface PainlessLifoQueueValue {
  readonly __painlessLifoQueue: true;
}

interface PainlessLifoQueueState {
  readonly deque: PainlessArrayDequeValue;
}

type PainlessComparatorValue = Record<string, unknown> & { readonly __painlessComparator: true };

interface PainlessSetView {
  readonly __painlessSetView: true;
  readonly backing?: Set<unknown>;
  readonly mapBacking?: PainlessMap;
  readonly readOnly?: boolean;
}

type PainlessSet = Set<unknown> | PainlessSetView;

interface PainlessMapView {
  readonly __painlessMapView: true;
  readonly backing: Map<unknown, unknown> | Record<string, unknown>;
}

type PainlessMap = Map<unknown, unknown> | Record<string, unknown> | PainlessMapView;

interface PainlessRandomValue {
  readonly __painlessRandom: true;
}

interface PainlessRandomState {
  seed: bigint;
  haveNextGaussian: boolean;
  nextGaussian: number;
}

interface PainlessStreamValue {
  readonly __painlessStream: true;
}

type PainlessStreamPrimitiveKind = "int" | "long" | "double";
type PainlessStreamKind = PainlessStreamPrimitiveKind | "object";

type PainlessStreamSource =
  | {
    readonly sourceKind: "random";
    readonly random: PainlessRandomValue;
    readonly kind: PainlessStreamPrimitiveKind;
    remaining: bigint;
    readonly origin?: number | bigint;
    readonly bound?: number | bigint;
  }
  | {
    readonly sourceKind: "collection";
    readonly kind: PainlessStreamKind;
    readonly values: () => unknown[];
    readonly modificationCount?: () => number;
    readonly characteristics: number;
  }
  | {
    readonly sourceKind: "range";
    readonly kind: PainlessStreamPrimitiveKind;
    remaining: bigint;
    next: bigint;
  }
  | {
    readonly sourceKind: "concat";
    readonly kind: PainlessStreamKind;
    readonly streams: [PainlessStreamState, PainlessStreamState];
  };

type PainlessStreamOperation =
  | { readonly kind: "limit" | "skip"; readonly count: bigint }
  | { readonly kind: "filter"; readonly callback: Record<string, unknown> }
  | { readonly kind: "map"; readonly callback: Record<string, unknown>; readonly valueKind: PainlessStreamKind }
  | { readonly kind: "flatMap"; readonly callback: Record<string, unknown>; readonly valueKind: PainlessStreamKind }
  | { readonly kind: "peek"; readonly callback: Record<string, unknown> }
  | { readonly kind: "distinct" }
  | { readonly kind: "sorted"; readonly comparator?: Record<string, unknown> };

interface PainlessStreamState {
  readonly source: PainlessStreamSource;
  readonly operations: PainlessStreamOperation[];
  readonly kind: PainlessStreamKind;
  linked: boolean;
  consumed: boolean;
}

interface PainlessOptionalValue {
  readonly __painlessOptional: true;
}

interface PainlessOptionalState {
  readonly kind: PainlessStreamKind;
  readonly present: boolean;
  readonly value?: unknown;
}

interface PainlessExceptionValue {
  readonly __painlessException: true;
}

interface PainlessExceptionState {
  readonly name: string;
  readonly message?: string;
}

interface PainlessBase64Value {
  readonly __painlessBase64: true;
}

interface PainlessBase64State {
  readonly kind: "encoder" | "decoder";
  readonly alphabet: "standard" | "url" | "mime";
  readonly padding: boolean;
  readonly lineLength?: number;
  readonly lineSeparator?: number[];
}

interface PainlessCollectorValue {
  readonly __painlessCollector: true;
}

interface PainlessCollectorState {
  readonly kind: string;
  readonly args: unknown[];
  readonly identityFinish?: boolean;
}

interface PainlessCollectorFunctionValue {
  readonly __painlessCollectorFunction: true;
}

interface PainlessCollectorFunctionState {
  readonly collector: PainlessCollectorValue;
  readonly method: "supplier" | "accumulator" | "combiner" | "finisher";
}

interface PainlessCollectorAccumulatorValue {
  readonly __painlessCollectorAccumulator: true;
}

interface PainlessCollectorAccumulatorState {
  readonly collector: PainlessCollectorValue;
  readonly values: unknown[];
}

interface PainlessStreamBuilderValue {
  readonly __painlessStreamBuilder: true;
}

interface PainlessStreamBuilderState {
  readonly kind: PainlessStreamKind;
  readonly values: unknown[];
  built: boolean;
}

interface PainlessSpliteratorValue {
  readonly __painlessSpliterator: true;
}

interface PainlessSpliteratorState {
  readonly streamState?: PainlessStreamState;
  readonly characteristics: number;
  readonly comparator?: Record<string, unknown>;
  iterator?: IterableIterator<unknown>;
  items?: unknown[];
  index: number;
}

interface PainlessSummaryStatisticsValue {
  readonly __painlessSummaryStatistics: true;
}

interface PainlessSummaryStatisticsState {
  readonly kind: PainlessStreamPrimitiveKind;
  count: bigint;
  sum: number | bigint;
  min: number | bigint;
  max: number | bigint;
}

type PainlessIteratorSource =
  | { kind: "list"; list: PainlessList }
  | { kind: "set"; set: PainlessSet }
  | { kind: "stream"; stream: PainlessStreamState; iterator?: IterableIterator<unknown>; buffered?: IteratorResult<unknown> }
  | { kind: "snapshot"; items: unknown[] };

interface PainlessIteratorValue {
  readonly __painlessIterator: true;
  readonly kind: "iterator" | "enumeration" | "listIterator";
  readonly source: PainlessIteratorSource;
  index: number;
  lastReturned: number;
  lastValue?: unknown;
  expectedModCount?: number;
  streamKind?: PainlessStreamKind;
  reverse?: boolean;
}

const painlessReadOnlyCollections = new WeakSet<object>();
const painlessTemporalStates = new WeakMap<PainlessTemporalValue, PainlessTemporalState>();
const painlessListModificationCounts = new WeakMap<unknown[], number>();
const painlessSetModificationCounts = new WeakMap<Set<unknown>, number>();
const painlessMapModificationCounts = new WeakMap<object, number>();
const painlessRandomStates = new WeakMap<PainlessRandomValue, PainlessRandomState>();
const painlessStreamStates = new WeakMap<PainlessStreamValue, PainlessStreamState>();
const painlessOptionalStates = new WeakMap<PainlessOptionalValue, PainlessOptionalState>();
const painlessExceptionStates = new WeakMap<PainlessExceptionValue, PainlessExceptionState>();
const painlessBase64States = new WeakMap<PainlessBase64Value, PainlessBase64State>();
const painlessArrayDequeStates = new WeakMap<PainlessArrayDequeValue, PainlessArrayDequeState>();
const painlessBitSetStates = new WeakMap<PainlessBitSetValue, PainlessBitSetState>();
const painlessLifoQueueStates = new WeakMap<PainlessLifoQueueValue, PainlessLifoQueueState>();
const painlessCollectorStates = new WeakMap<PainlessCollectorValue, PainlessCollectorState>();
const painlessCollectorFunctionStates = new WeakMap<PainlessCollectorFunctionValue, PainlessCollectorFunctionState>();
const painlessCollectorAccumulatorStates = new WeakMap<PainlessCollectorAccumulatorValue, PainlessCollectorAccumulatorState>();
const painlessStreamBuilderStates = new WeakMap<PainlessStreamBuilderValue, PainlessStreamBuilderState>();
const painlessSpliteratorStates = new WeakMap<PainlessSpliteratorValue, PainlessSpliteratorState>();
const painlessSummaryStatisticsStates = new WeakMap<PainlessSummaryStatisticsValue, PainlessSummaryStatisticsState>();
const SPLITERATOR_DISTINCT = 0x00000001;
const SPLITERATOR_SORTED = 0x00000004;
const SPLITERATOR_ORDERED = 0x00000010;
const SPLITERATOR_SIZED = 0x00000040;
const SPLITERATOR_NONNULL = 0x00000100;
const SPLITERATOR_IMMUTABLE = 0x00000400;
const SPLITERATOR_CONCURRENT = 0x00001000;
const SPLITERATOR_SUBSIZED = 0x00004000;
const COLLECTOR_CHARACTERISTICS = ["CONCURRENT", "IDENTITY_FINISH", "UNORDERED"] as const;
const RANDOM_MULTIPLIER = 0x5deece66dn;
const RANDOM_ADDEND = 0xbn;
const RANDOM_MASK = (1n << 48n) - 1n;
const LONG_MIN_VALUE = -(1n << 63n);
const LONG_MAX_VALUE = (1n << 63n) - 1n;

interface UpdateScriptMetadata {
  index: string;
  id: string;
  version: number;
  op?: "index" | "create";
  routing?: string;
  now?: number;
}

interface ResolvedPainlessDocField {
  values: unknown[];
  dateField: boolean;
  dateNanosField: boolean;
}

interface ExecutionOptions {
  context?: PainlessRuntimeContext;
  fieldName?: string;
  params?: Record<string, unknown>;
  document?: Record<string, unknown>;
  mappedDocValues?: Record<string, unknown[]>;
  resolveDocField?: (name: string) => ResolvedPainlessDocField | undefined;
  dateFields?: string[];
  dateNanosFields?: string[];
  score?: number;
  source?: Record<string, unknown>;
  rankVectorFields?: Record<string, RankVectorFieldValues>;
  geoShapeFields?: Record<string, unknown[]>;
  geoPointFields?: Record<string, unknown[]>;
  aggregationValue?: unknown;
  updateMetadata?: UpdateScriptMetadata;
}

class ReturnFlow { constructor(readonly value: unknown) {} }
class BreakFlow {}
class ContinueFlow {}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function isPainlessSetView(value: unknown): value is PainlessSetView {
  return isRecord(value) && value.__painlessSetView === true
    && (value.backing instanceof Set || value.mapBacking instanceof Map || isRecord(value.mapBacking));
}

function painlessSetSource(set: PainlessSet): Set<unknown> {
  if (isPainlessSetView(set)) {
    if (!set.backing) throw scriptError("map-backed set has no Set storage");
    return set.backing;
  }
  return set;
}

function painlessSetItems(set: PainlessSet): unknown[] {
  if (isPainlessSetView(set) && set.mapBacking) return painlessMapEntries(set.mapBacking).map(([key]) => key);
  return [...painlessSetSource(set)];
}

function isPainlessMapView(value: unknown): value is PainlessMapView {
  return isRecord(value) && value.__painlessMapView === true && (value.backing instanceof Map || isRecord(value.backing));
}

function isPainlessRandom(value: unknown): value is PainlessRandomValue {
  return isRecord(value) && value.__painlessRandom === true && painlessRandomStates.has(value as unknown as PainlessRandomValue);
}

function isPainlessStream(value: unknown): value is PainlessStreamValue {
  return isRecord(value) && value.__painlessStream === true
    && painlessStreamStates.has(value as unknown as PainlessStreamValue);
}

function isPainlessOptional(value: unknown): value is PainlessOptionalValue {
  return isRecord(value) && value.__painlessOptional === true
    && painlessOptionalStates.has(value as unknown as PainlessOptionalValue);
}

function isPainlessException(value: unknown): value is PainlessExceptionValue {
  return isRecord(value) && value.__painlessException === true
    && painlessExceptionStates.has(value as unknown as PainlessExceptionValue);
}

function isPainlessBase64(value: unknown): value is PainlessBase64Value {
  return isRecord(value) && value.__painlessBase64 === true
    && painlessBase64States.has(value as unknown as PainlessBase64Value);
}

function isPainlessArrayDeque(value: unknown): value is PainlessArrayDequeValue {
  return isRecord(value) && value.__painlessArrayDeque === true
    && painlessArrayDequeStates.has(value as unknown as PainlessArrayDequeValue);
}

function isPainlessBitSet(value: unknown): value is PainlessBitSetValue {
  return isRecord(value) && value.__painlessBitSet === true
    && painlessBitSetStates.has(value as unknown as PainlessBitSetValue);
}

function isPainlessLifoQueue(value: unknown): value is PainlessLifoQueueValue {
  return isRecord(value) && value.__painlessLifoQueue === true
    && painlessLifoQueueStates.has(value as unknown as PainlessLifoQueueValue);
}

function isPainlessComparator(value: unknown): value is PainlessComparatorValue {
  return isRecord(value) && value.__painlessComparator === true;
}

function createPainlessComparator(options: Record<string, unknown> = {}): PainlessComparatorValue {
  return { __painlessComparator: true, ...options };
}

const PAINLESS_NATURAL_COMPARATOR = createPainlessComparator({ natural: true });
const PAINLESS_REVERSE_COMPARATOR = createPainlessComparator({ natural: true, reverse: true });

function isPainlessCollector(value: unknown): value is PainlessCollectorValue {
  return isRecord(value) && value.__painlessCollector === true
    && painlessCollectorStates.has(value as unknown as PainlessCollectorValue);
}

function isPainlessCollectorFunction(value: unknown): value is PainlessCollectorFunctionValue {
  return isRecord(value) && value.__painlessCollectorFunction === true
    && painlessCollectorFunctionStates.has(value as unknown as PainlessCollectorFunctionValue);
}

function isPainlessCollectorAccumulator(value: unknown): value is PainlessCollectorAccumulatorValue {
  return isRecord(value) && value.__painlessCollectorAccumulator === true
    && painlessCollectorAccumulatorStates.has(value as unknown as PainlessCollectorAccumulatorValue);
}

function isPainlessStreamBuilder(value: unknown): value is PainlessStreamBuilderValue {
  return isRecord(value) && value.__painlessStreamBuilder === true
    && painlessStreamBuilderStates.has(value as unknown as PainlessStreamBuilderValue);
}

function isPainlessSpliterator(value: unknown): value is PainlessSpliteratorValue {
  return isRecord(value) && value.__painlessSpliterator === true
    && painlessSpliteratorStates.has(value as unknown as PainlessSpliteratorValue);
}

function isPainlessSummaryStatistics(value: unknown): value is PainlessSummaryStatisticsValue {
  return isRecord(value) && value.__painlessSummaryStatistics === true
    && painlessSummaryStatisticsStates.has(value as unknown as PainlessSummaryStatisticsValue);
}

function createPainlessOptional(kind: PainlessOptionalState["kind"], value?: unknown): PainlessOptionalValue {
  const optional = { __painlessOptional: true as const };
  painlessOptionalStates.set(optional, { kind, present: value !== undefined, ...(value !== undefined ? { value } : {}) });
  return optional;
}

function createPainlessException(name: string, message?: string): PainlessExceptionValue {
  const exception = { __painlessException: true as const };
  painlessExceptionStates.set(exception, { name, ...(message !== undefined ? { message } : {}) });
  return exception;
}

function createPainlessBase64(state: PainlessBase64State): PainlessBase64Value {
  const value = { __painlessBase64: true as const };
  painlessBase64States.set(value, state);
  return value;
}

function createPainlessArrayDeque(values: unknown[] = []): PainlessArrayDequeValue {
  const deque = { __painlessArrayDeque: true as const };
  painlessArrayDequeStates.set(deque, { values: [...values] });
  return deque;
}

function painlessArrayDequeItems(deque: PainlessArrayDequeValue): unknown[] {
  const state = painlessArrayDequeStates.get(deque);
  if (!state) throw scriptError("invalid ArrayDeque");
  return state.values;
}

function createPainlessLifoQueue(deque: PainlessArrayDequeValue): PainlessLifoQueueValue {
  const queue = { __painlessLifoQueue: true as const };
  painlessLifoQueueStates.set(queue, { deque });
  return queue;
}

function painlessLifoQueueDeque(queue: PainlessLifoQueueValue): PainlessArrayDequeValue {
  const state = painlessLifoQueueStates.get(queue);
  if (!state) throw scriptError("invalid LIFO queue");
  return state.deque;
}

function createPainlessBitSet(capacityWords: number, sizeIsSticky: boolean): PainlessBitSetValue {
  const bitSet = { __painlessBitSet: true as const };
  painlessBitSetStates.set(bitSet, {
    words: new Array<bigint>(capacityWords).fill(0n),
    wordsInUse: 0,
    sizeIsSticky,
  });
  return bitSet;
}

function painlessBitSetState(bitSet: PainlessBitSetValue): PainlessBitSetState {
  const state = painlessBitSetStates.get(bitSet);
  if (!state) throw scriptError("invalid BitSet");
  return state;
}

function painlessBitSetUpdateWordsInUse(state: PainlessBitSetState): void {
  while (state.wordsInUse > 0 && state.words[state.wordsInUse - 1] === 0n) state.wordsInUse -= 1;
}

function painlessBitSetEnsureCapacity(state: PainlessBitSetState, wordsRequired: number): void {
  if (wordsRequired <= state.words.length) return;
  const currentCapacity = state.words.length;
  const requestedCapacity = Math.max(state.words.length * 2, wordsRequired);
  state.words.length = requestedCapacity;
  for (let index = currentCapacity; index < requestedCapacity; index += 1) state.words[index] = 0n;
  state.sizeIsSticky = false;
}

function painlessBitSetWord(state: PainlessBitSetState, index: number): bigint {
  return index < state.wordsInUse ? state.words[index]! : 0n;
}

function painlessBitSetCheckIndex(value: unknown): number {
  const index = Number(value);
  if (!Number.isInteger(index) || index < 0 || index > 0x7fffffff) {
    throw scriptError(`IndexOutOfBoundsException: bitIndex < 0 or too large: ${String(value)}`);
  }
  return index;
}

function painlessBitSetCheckRange(fromValue: unknown, toValue: unknown): [number, number] {
  const fromIndex = Number(fromValue);
  const toIndex = Number(toValue);
  if (!Number.isInteger(fromIndex) || !Number.isInteger(toIndex)
    || fromIndex < 0 || toIndex < 0 || fromIndex > 0x7fffffff || toIndex > 0x7fffffff) {
    throw scriptError(`IndexOutOfBoundsException: bit range [${String(fromValue)}, ${String(toValue)}) is out of bounds`);
  }
  if (fromIndex > toIndex) {
    throw scriptError(`IndexOutOfBoundsException: fromIndex: ${fromIndex} > toIndex: ${toIndex}`);
  }
  return [fromIndex, toIndex];
}

function painlessBitSetApplyRange(
  state: PainlessBitSetState,
  fromIndex: number,
  toIndex: number,
  operation: "set" | "clear" | "flip",
): void {
  if (fromIndex === toIndex) return;
  const firstWord = fromIndex >>> 6;
  const lastWord = (toIndex - 1) >>> 6;
  if (operation === "clear" && firstWord >= state.wordsInUse) return;
  const effectiveLastWord = operation === "clear" ? Math.min(lastWord, state.wordsInUse - 1) : lastWord;
  if (operation !== "clear") {
    painlessBitSetEnsureCapacity(state, lastWord + 1);
    state.wordsInUse = Math.max(state.wordsInUse, lastWord + 1);
  }
  for (let wordIndex = firstWord; wordIndex <= effectiveLastWord; wordIndex += 1) {
    const fromBit = wordIndex === firstWord ? fromIndex & 63 : 0;
    const toBit = wordIndex === lastWord ? ((toIndex - 1) & 63) + 1 : 64;
    const mask = ((1n << BigInt(toBit - fromBit)) - 1n) << BigInt(fromBit);
    const oldWord = state.words[wordIndex] ?? 0n;
    state.words[wordIndex] = operation === "set" ? oldWord | mask
      : operation === "clear" ? oldWord & ~mask
        : oldWord ^ mask;
  }
  painlessBitSetUpdateWordsInUse(state);
}

function painlessBitSetCardinality(state: PainlessBitSetState): number {
  let count = 0;
  for (let index = 0; index < state.wordsInUse; index += 1) {
    let word = state.words[index]!;
    while (word !== 0n) {
      word &= word - 1n;
      count += 1;
    }
  }
  return count;
}

function painlessBitSetLength(state: PainlessBitSetState): number {
  if (state.wordsInUse === 0) return 0;
  let word = state.words[state.wordsInUse - 1]!;
  let length = 0;
  while (word !== 0n) {
    word >>= 1n;
    length += 1;
  }
  return (state.wordsInUse - 1) * 64 + length;
}

function painlessBitSetLongArray(state: PainlessBitSetState): bigint[] {
  return state.words.slice(0, state.wordsInUse).map((word) => BigInt.asIntN(64, word));
}

function painlessBitSetByteArray(state: PainlessBitSetState): number[] {
  const byteLength = Math.ceil(painlessBitSetLength(state) / 8);
  return Array.from({ length: byteLength }, (_, index) => {
    const word = painlessBitSetWord(state, index >>> 3);
    const byte = Number((word >> BigInt((index & 7) * 8)) & 0xffn);
    return byte < 0x80 ? byte : byte - 0x100;
  });
}

function painlessBitSetValueOf(values: unknown[]): PainlessBitSetValue {
  const words = values.map((value) => {
    if (typeof value === "bigint") return BigInt.asUintN(64, value);
    const numeric = Number(value);
    if (!Number.isFinite(numeric) || !Number.isInteger(numeric)) {
      throw scriptError(`ClassCastException: BitSet.valueOf expected long values, found [${String(value)}]`);
    }
    return BigInt.asUintN(64, BigInt(Math.trunc(numeric)));
  });
  while (words.length > 0 && words.at(-1) === 0n) words.pop();
  const bitSet = createPainlessBitSet(words.length, false);
  const state = painlessBitSetState(bitSet);
  state.words = words;
  state.wordsInUse = words.length;
  return bitSet;
}

function painlessBitSetIndexes(state: PainlessBitSetState): number[] {
  const indexes: number[] = [];
  for (let wordIndex = 0; wordIndex < state.wordsInUse; wordIndex += 1) {
    let word = state.words[wordIndex]!;
    while (word !== 0n) {
      let bit = 0;
      let value = word & -word;
      while (value > 1n) {
        value >>= 1n;
        bit += 1;
      }
      indexes.push(wordIndex * 64 + bit);
      word &= word - 1n;
    }
  }
  return indexes;
}

function painlessBitSetLowestBitIndex(word: bigint): number {
  let index = 0;
  while ((word & 1n) === 0n) {
    word >>= 1n;
    index += 1;
  }
  return index;
}

function painlessBitSetHighestBitIndex(word: bigint): number {
  let index = -1;
  while (word !== 0n) {
    word >>= 1n;
    index += 1;
  }
  return index;
}

function createPainlessCollector(kind: string, args: unknown[], identityFinish = false): PainlessCollectorValue {
  const collector = { __painlessCollector: true as const };
  painlessCollectorStates.set(collector, { kind, args, ...(identityFinish ? { identityFinish: true } : {}) });
  return collector;
}

function createPainlessCollectorFunction(
  collector: PainlessCollectorValue,
  method: PainlessCollectorFunctionState["method"],
): PainlessCollectorFunctionValue {
  const callback = { __painlessCollectorFunction: true as const };
  painlessCollectorFunctionStates.set(callback, { collector, method });
  return callback;
}

function createPainlessCollectorAccumulator(collector: PainlessCollectorValue): PainlessCollectorAccumulatorValue {
  const accumulator = { __painlessCollectorAccumulator: true as const };
  painlessCollectorAccumulatorStates.set(accumulator, { collector, values: [] });
  return accumulator;
}

function painlessCollectorCharacteristics(collector: PainlessCollectorValue): string[] {
  const state = painlessCollectorStates.get(collector);
  if (!state) throw scriptError("invalid Collector");
  const downstreamCharacteristics = (downstream: unknown): string[] => {
    if (!isPainlessCollector(downstream)) return [];
    return painlessCollectorCharacteristics(downstream);
  };
  switch (state.kind) {
    case "custom": return Array.isArray(state.args[4]) ? state.args[4].map(String) : [];
    case "toList": case "toCollection": case "toMap":
    case "summarizingInt": case "summarizingLong": case "summarizingDouble":
      return ["IDENTITY_FINISH"];
    case "toSet":
      return ["UNORDERED", "IDENTITY_FINISH"];
    case "mapping": {
      const characteristics = downstreamCharacteristics(state.args[1]);
      return characteristics.includes("IDENTITY_FINISH") ? ["IDENTITY_FINISH"] : [];
    }
    case "groupingBy": {
      const index = state.args.length === 3 ? 2 : state.args.length === 2 ? 1 : -1;
      const characteristics = index < 0 ? ["IDENTITY_FINISH"] : downstreamCharacteristics(state.args[index]);
      return characteristics.includes("IDENTITY_FINISH") ? ["IDENTITY_FINISH"] : [];
    }
    case "partitioningBy": {
      const characteristics = state.args.length === 2
        ? downstreamCharacteristics(state.args[1])
        : ["IDENTITY_FINISH"];
      return characteristics.includes("IDENTITY_FINISH") ? ["IDENTITY_FINISH"] : [];
    }
    default: return [];
  }
}

function createPainlessStreamBuilder(kind: PainlessStreamKind): PainlessStreamBuilderValue {
  const builder = { __painlessStreamBuilder: true as const };
  painlessStreamBuilderStates.set(builder, { kind, values: [], built: false });
  return builder;
}

function createPainlessSpliterator(
  characteristics: number,
  streamState?: PainlessStreamState,
  items?: unknown[],
  comparator?: Record<string, unknown>,
): PainlessSpliteratorValue {
  const spliterator = { __painlessSpliterator: true as const };
  painlessSpliteratorStates.set(spliterator, {
    characteristics,
    index: 0,
    ...(streamState ? { streamState } : {}),
    ...(items ? { items } : {}),
    ...(comparator ? { comparator } : {}),
  });
  return spliterator;
}

function createPainlessSummaryStatistics(kind: PainlessStreamPrimitiveKind): PainlessSummaryStatisticsValue {
  const statistics = { __painlessSummaryStatistics: true as const };
  const min = kind === "int" ? 0x7fffffff : kind === "long" ? LONG_MAX_VALUE : Number.POSITIVE_INFINITY;
  const max = kind === "int" ? -0x80000000 : kind === "long" ? LONG_MIN_VALUE : Number.NEGATIVE_INFINITY;
  painlessSummaryStatisticsStates.set(statistics, { kind, count: 0n, sum: kind === "double" ? 0 : 0n, min, max });
  return statistics;
}

function painlessSummaryStatisticsAccept(statistics: PainlessSummaryStatisticsState, value: unknown): void {
  if (statistics.kind === "int") {
    const integer = Number(value) | 0;
    statistics.sum = BigInt.asIntN(64, BigInt(statistics.sum as bigint) + BigInt(integer));
    statistics.min = Math.min(Number(statistics.min), integer);
    statistics.max = Math.max(Number(statistics.max), integer);
  } else if (statistics.kind === "long") {
    const integer = painlessLongSeed(value);
    statistics.sum = BigInt.asIntN(64, BigInt(statistics.sum as bigint) + integer);
    statistics.min = BigInt(statistics.min) < integer ? statistics.min : integer;
    statistics.max = BigInt(statistics.max) > integer ? statistics.max : integer;
  } else {
    const number = Number(value);
    statistics.sum = Number(statistics.sum) + number;
    statistics.min = Math.min(Number(statistics.min), number);
    statistics.max = Math.max(Number(statistics.max), number);
  }
  statistics.count += 1n;
}

function createPainlessStream(
  source: PainlessStreamSource,
  operations: PainlessStreamOperation[] = [],
  kind: PainlessStreamKind = source.kind,
): PainlessStreamValue {
  const stream = { __painlessStream: true as const };
  painlessStreamStates.set(stream, { source, operations, kind, linked: false, consumed: false });
  return stream;
}

function painlessSetModificationCount(set: Set<unknown>): number {
  return painlessSetModificationCounts.get(set) ?? 0;
}

function painlessSetRecordModification(set: Set<unknown>): void {
  painlessSetModificationCounts.set(set, painlessSetModificationCount(set) + 1);
}

function painlessMapModificationCount(map: PainlessMap): number {
  return painlessMapModificationCounts.get(painlessMapSource(map)) ?? 0;
}

function painlessMapRecordModification(map: PainlessMap): void {
  const source = painlessMapSource(map);
  painlessMapModificationCounts.set(source, (painlessMapModificationCounts.get(source) ?? 0) + 1);
}

function painlessStreamSize(value: unknown): bigint {
  let size: bigint;
  if (typeof value === "bigint") size = value;
  else {
    const numeric = Number(value);
    if (!Number.isFinite(numeric) || !Number.isInteger(numeric)) throw scriptError(`invalid stream size [${String(value)}]`);
    size = BigInt(numeric);
  }
  if (size < 0n) throw scriptError(`IllegalArgumentException: stream size must not be negative [${String(value)}]`);
  return size;
}

function painlessLongSeed(value: unknown): bigint {
  if (typeof value === "bigint") return BigInt.asIntN(64, value);
  const numeric = Number(value);
  if (Number.isNaN(numeric)) return 0n;
  if (numeric === Number.POSITIVE_INFINITY) return LONG_MAX_VALUE;
  if (numeric === Number.NEGATIVE_INFINITY) return LONG_MIN_VALUE;
  return BigInt.asIntN(64, BigInt(Math.trunc(numeric)));
}

function createPainlessRandom(seed?: unknown): PainlessRandomValue {
  const random = { __painlessRandom: true as const };
  const state: PainlessRandomState = { seed: 0n, haveNextGaussian: false, nextGaussian: 0 };
  painlessRandomStates.set(random, state);
  setPainlessRandomSeed(random, seed ?? BigInt(`0x${randomBytes(8).toString("hex")}`));
  return random;
}

function setPainlessRandomSeed(random: PainlessRandomValue, seed: unknown): void {
  const state = painlessRandomStates.get(random);
  if (!state) throw scriptError("invalid Random instance");
  state.seed = (painlessLongSeed(seed) ^ RANDOM_MULTIPLIER) & RANDOM_MASK;
  state.haveNextGaussian = false;
}

function painlessRandomNextBits(random: PainlessRandomValue, bits: number): number {
  const state = painlessRandomStates.get(random);
  if (!state) throw scriptError("invalid Random instance");
  state.seed = (state.seed * RANDOM_MULTIPLIER + RANDOM_ADDEND) & RANDOM_MASK;
  return Number(state.seed >> BigInt(48 - bits));
}

function painlessRandomNextInt(random: PainlessRandomValue, bound?: unknown): number {
  if (bound === undefined) return painlessRandomNextBits(random, 32) | 0;
  const maximum = Number(bound);
  if (!Number.isInteger(maximum) || maximum <= 0 || maximum > 0x7fffffff) {
    throw scriptError(`Random.nextInt bound must be a positive int, found [${String(bound)}]`);
  }
  if ((maximum & (maximum - 1)) === 0) {
    return Number((BigInt(maximum) * BigInt(painlessRandomNextBits(random, 31))) >> 31n);
  }
  while (true) {
    const bits = painlessRandomNextBits(random, 31);
    const value = bits % maximum;
    if (((bits - value + (maximum - 1)) | 0) >= 0) return value;
  }
}

function painlessRandomNextLongBigInt(random: PainlessRandomValue): bigint {
  const high = BigInt(painlessRandomNextBits(random, 32) | 0);
  const low = BigInt(painlessRandomNextBits(random, 32) | 0);
  return BigInt.asIntN(64, (high << 32n) + low);
}

function painlessRandomNextLong(random: PainlessRandomValue): bigint {
  return painlessRandomNextLongBigInt(random);
}

function painlessRandomNextIntRange(random: PainlessRandomValue, origin: number, bound: number): number {
  if (origin >= bound) throw scriptError(`Random stream origin [${origin}] must be less than bound [${bound}]`);
  const range = bound - origin;
  if (range > 0 && range <= 0x7fffffff) return painlessRandomNextInt(random, range) + origin;
  let value: number;
  do value = painlessRandomNextInt(random); while (value < origin || value >= bound);
  return value;
}

function painlessRandomNextLongRange(random: PainlessRandomValue, origin: bigint, bound: bigint): bigint {
  if (origin >= bound) throw scriptError(`Random stream origin [${origin}] must be less than bound [${bound}]`);
  const range = BigInt.asIntN(64, bound - origin);
  const mask = BigInt.asIntN(64, range - 1n);
  let value = painlessRandomNextLongBigInt(random);
  if ((range & mask) === 0n) {
    value = (BigInt.asUintN(64, value) & mask) + origin;
  } else if (range > 0n) {
    let bits = BigInt.asUintN(64, value) >> 1n;
    while (true) {
      const remainder = bits % range;
      if (BigInt.asIntN(64, bits + mask - remainder) >= 0n) {
        value = remainder + origin;
        break;
      }
      bits = BigInt.asUintN(64, painlessRandomNextLongBigInt(random)) >> 1n;
    }
  } else {
    while (value < origin || value >= bound) value = painlessRandomNextLongBigInt(random);
  }
  return BigInt.asIntN(64, value);
}

function painlessNextDownDouble(value: number): number {
  if (Number.isNaN(value) || value === Number.NEGATIVE_INFINITY) return value;
  if (value === 0) return -Number.MIN_VALUE;
  const data = new DataView(new ArrayBuffer(8));
  data.setFloat64(0, value);
  const bits = data.getBigUint64(0);
  data.setBigUint64(0, value > 0 ? bits - 1n : bits + 1n);
  return data.getFloat64(0);
}

function painlessNextUpDouble(value: number): number {
  return -painlessNextDownDouble(-value);
}

function painlessNextAfterDouble(start: number, direction: number): number {
  if (Number.isNaN(start) || Number.isNaN(direction)) return Number.NaN;
  if (start === direction) return direction;
  if (start === 0) return direction > 0 ? Number.MIN_VALUE : -Number.MIN_VALUE;
  const data = new DataView(new ArrayBuffer(8));
  data.setFloat64(0, start);
  const bits = data.getBigUint64(0);
  const increment = (direction > start) === (start > 0) ? 1n : -1n;
  data.setBigUint64(0, bits + increment);
  return data.getFloat64(0);
}

function painlessCopySignDouble(magnitude: number, sign: number): number {
  const data = new DataView(new ArrayBuffer(8));
  data.setFloat64(0, magnitude);
  const magnitudeBits = data.getBigUint64(0) & ((1n << 63n) - 1n);
  data.setFloat64(0, sign);
  const signBit = data.getBigUint64(0) & (1n << 63n);
  data.setBigUint64(0, magnitudeBits | signBit);
  return data.getFloat64(0);
}

function painlessIeeeRemainder(value: number, divisor: number): number {
  if (Number.isNaN(value) || Number.isNaN(divisor) || !Number.isFinite(value) || divisor === 0) return Number.NaN;
  if (!Number.isFinite(divisor)) return value;
  let remainder = value % divisor;
  if (remainder === 0) return remainder;
  const absoluteRemainder = Math.abs(remainder);
  const halfDivisor = Math.abs(divisor) / 2;
  if (absoluteRemainder > halfDivisor) remainder -= Math.sign(value) * Math.abs(divisor);
  else if (absoluteRemainder === halfDivisor && Math.abs(Math.trunc(value / divisor)) % 2 === 1) {
    remainder -= Math.sign(value) * Math.abs(divisor);
  }
  return remainder;
}

function painlessRint(value: number): number {
  if (!Number.isFinite(value) || value === 0 || Math.abs(value) >= 2 ** 52) return value;
  const floor = Math.floor(value);
  const fraction = value - floor;
  let rounded: number;
  if (fraction < 0.5) rounded = floor;
  else if (fraction > 0.5) rounded = floor + 1;
  else rounded = Math.abs(floor) % 2 === 0 ? floor : floor + 1;
  return rounded === 0 && value < 0 ? -0 : rounded;
}

function painlessMathRound(value: number): bigint {
  if (Number.isNaN(value)) return 0n;
  const rounded = Math.floor(value + 0.5);
  if (rounded >= Number(LONG_MAX_VALUE)) return LONG_MAX_VALUE;
  if (rounded <= Number(LONG_MIN_VALUE)) return LONG_MIN_VALUE;
  return BigInt(rounded);
}

function painlessScalb(value: number, scaleFactor: number): number {
  if (!Number.isFinite(value) || value === 0) return value;
  let scale = Number(scaleFactor) | 0;
  scale = Math.max(-2099, Math.min(2099, scale));
  let result = value;
  while (scale > 1023) {
    result *= 2 ** 1023;
    scale -= 1023;
  }
  while (scale < -1022) {
    result *= 2 ** -1022;
    scale += 1022;
  }
  return result * 2 ** scale;
}

function painlessUlp(value: number): number {
  const absoluteValue = Math.abs(value);
  if (Number.isNaN(absoluteValue) || !Number.isFinite(absoluteValue) || absoluteValue === 0) {
    return absoluteValue === 0 ? Number.MIN_VALUE : absoluteValue;
  }
  const nextUp = painlessNextUpDouble(absoluteValue);
  return Number.isFinite(nextUp) ? nextUp - absoluteValue : absoluteValue - painlessNextDownDouble(absoluteValue);
}

function painlessRandomNextDoubleRange(random: PainlessRandomValue, origin: number, bound: number): number {
  if (!Number.isFinite(origin) || !Number.isFinite(bound) || origin >= bound) {
    throw scriptError(`Random stream range [${origin}, ${bound}) is invalid`);
  }
  let value = ((painlessRandomNextBits(random, 26) * 0x8000000 + painlessRandomNextBits(random, 27)) / 0x20000000000000)
    * (bound - origin) + origin;
  if (value >= bound) value = painlessNextDownDouble(bound);
  return value;
}

function painlessMapSource(map: PainlessMap): Map<unknown, unknown> | Record<string, unknown> {
  return isPainlessMapView(map) ? map.backing : map;
}

function painlessMapEntries(map: PainlessMap): [unknown, unknown][] {
  const source = painlessMapSource(map);
  return source instanceof Map ? [...source.entries()] : Object.entries(source);
}

function painlessUnmodifiableSet(set: PainlessSet): PainlessSetView {
  if (isPainlessSetView(set) && set.mapBacking) {
    return { __painlessSetView: true, mapBacking: set.mapBacking, readOnly: true };
  }
  return { __painlessSetView: true, backing: painlessSetSource(set), readOnly: true };
}

function painlessMapSize(map: PainlessMap): number {
  return painlessMapEntries(map).length;
}

function painlessMapGet(map: PainlessMap, key: unknown): unknown {
  const source = painlessMapSource(map);
  if (source instanceof Map) {
    for (const [candidate, value] of source) if (javaCollectionEquals(candidate, key)) return value;
    return undefined;
  }
  return source[String(key)];
}

function isPainlessIterator(value: unknown): value is PainlessIteratorValue {
  return isRecord(value) && value.__painlessIterator === true
    && ["iterator", "enumeration", "listIterator"].includes(String(value.kind))
    && isRecord(value.source) && Number.isInteger(value.index) && Number.isInteger(value.lastReturned);
}

function painlessIteratorItems(iterator: PainlessIteratorValue): unknown[] {
  switch (iterator.source.kind) {
    case "list": {
      const values = painlessListSnapshot(iterator.source.list);
      return iterator.reverse ? values.reverse() : values;
    }
    case "set": return painlessSetItems(iterator.source.set);
    case "stream": return [];
    case "snapshot": return iterator.source.items;
  }
}

function painlessIterator(
  kind: PainlessIteratorValue["kind"],
  source: PainlessIteratorSource,
  index = 0,
  streamKind?: PainlessStreamKind,
  reverse = false,
): PainlessIteratorValue {
  return {
    __painlessIterator: true,
    kind,
    source,
    index,
    lastReturned: -1,
    ...(streamKind ? { streamKind } : {}),
    ...(reverse ? { reverse: true } : {}),
    ...(source.kind === "list" ? { expectedModCount: painlessListModificationCount(source.list) } : {}),
  };
}

function isDocField(value: unknown): value is DocFieldValue {
  return isRecord(value) && value.__painlessDocField === true && Array.isArray(value.values);
}

function isPainlessGeoPoint(value: unknown): value is { __painlessGeoPoint: true; lat: number; lon: number } {
  return isRecord(value) && value.__painlessGeoPoint === true
    && typeof value.lat === "number" && typeof value.lon === "number";
}

function isPainlessDate(value: unknown): value is PainlessDateValue {
  return isRecord(value) && value.__painlessDate === true && value.value instanceof Date
    && typeof value.epochNanoseconds === "bigint" && typeof value.preserveNanoseconds === "boolean";
}

function isPainlessTemporal(value: unknown): value is PainlessTemporalValue {
  return isRecord(value) && value.__painlessTemporal === true
    && painlessTemporalStates.has(value as unknown as PainlessTemporalValue);
}

function createPainlessTemporal(state: PainlessTemporalState): PainlessTemporalValue {
  const value = { __painlessTemporal: true as const };
  painlessTemporalStates.set(value, state);
  return value;
}

function painlessTemporalState(value: PainlessTemporalValue): PainlessTemporalState {
  const state = painlessTemporalStates.get(value);
  if (!state) throw scriptError("invalid java.time value");
  return state;
}

function isPainlessListView(value: unknown): value is PainlessListView {
  return isRecord(value) && value.__painlessListView === true && Array.isArray(value.list)
    && Number.isInteger(value.offset) && typeof value.length === "number";
}

function painlessListSize(list: PainlessList): number {
  return isPainlessListView(list) && list.backing && list.liveSize
    ? painlessListSize(list.backing) - list.offset
    : list.length;
}

function painlessListRoot(list: PainlessList): unknown[] {
  if (!isPainlessListView(list)) return list;
  return list.backing ? painlessListRoot(list.backing) : list.list;
}

function painlessListModificationCount(list: PainlessList): number {
  return painlessListModificationCounts.get(painlessListRoot(list)) ?? 0;
}

function painlessListRecordModification(list: PainlessList): void {
  const root = painlessListRoot(list);
  painlessListModificationCounts.set(root, (painlessListModificationCounts.get(root) ?? 0) + 1);
}

function painlessListGet(list: PainlessList, index: number): unknown {
  const length = painlessListSize(list);
  if (!Number.isInteger(index) || index < 0 || index >= length) throw scriptError(`list index [${index}] is out of bounds`);
  if (isPainlessListView(list) && list.backing) return painlessListGet(list.backing, list.offset + index);
  return isPainlessListView(list) ? list.list[list.offset + index] : list[index];
}

function painlessListSet(list: PainlessList, index: number, value: unknown): unknown {
  if (isPainlessListView(list) && list.readOnly) throw scriptError("unmodifiable list");
  const previous = painlessListGet(list, index);
  if (isPainlessListView(list) && list.backing) {
    painlessListSet(list.backing, list.offset + index, value);
    return previous;
  }
  if (isPainlessListView(list)) list.list[list.offset + index] = value;
  else list[index] = value;
  return previous;
}

function painlessListSplice(list: PainlessList, index: number, deleteCount: number, additions: unknown[] = []): unknown[] {
  const size = painlessListSize(list);
  if (!Number.isInteger(index) || !Number.isInteger(deleteCount) || index < 0 || deleteCount < 0 || index + deleteCount > size) {
    throw scriptError(`list range [${index}, ${index + deleteCount}) is out of bounds for list size [${size}]`);
  }
  if (isPainlessListView(list) && list.readOnly) throw scriptError("unmodifiable list");
  if (isPainlessListView(list) && list.fixedSize && additions.length !== deleteCount) {
    throw scriptError("UnsupportedOperationException: fixed-size list");
  }
  if (isPainlessListView(list) && list.backing) {
    const removed = painlessListSplice(list.backing, list.offset + index, deleteCount, additions);
    const lengthDelta = additions.length - deleteCount;
    list.length += lengthDelta;
    for (let view = list.parent; view; view = view.parent) view.length += lengthDelta;
    return removed;
  }
  const root = isPainlessListView(list) ? list.list : list;
  const offset = isPainlessListView(list) ? list.offset : 0;
  const removed = root.splice(offset + index, deleteCount);
  for (let addition = additions.length - 1; addition >= 0; addition -= 1) root.splice(offset + index, 0, additions[addition]);
  if (deleteCount > 0 || additions.length > 0) painlessListRecordModification(list);
  if (!isPainlessListView(list)) return removed;
  const lengthDelta = additions.length - deleteCount;
  for (let view: PainlessListView | undefined = list; view; view = view.parent) view.length += lengthDelta;
  return removed;
}

function painlessListSnapshot(list: PainlessList): unknown[] {
  return Array.from({ length: painlessListSize(list) }, (_, index) => painlessListGet(list, index));
}

function painlessListSubList(list: PainlessList, from: number, to: number): PainlessListView {
  const size = painlessListSize(list);
  if (!Number.isInteger(from) || !Number.isInteger(to) || from < 0 || to > size || from > to) {
    throw scriptError(`subList range [${from}, ${to}) is out of bounds for list size [${size}]`);
  }
  if (isPainlessListView(list) && list.backing) {
    return {
      __painlessListView: true,
      list: list.list,
      offset: from,
      length: to - from,
      backing: list,
      ...(list.readOnly ? { readOnly: true } : {}),
      ...(list.fixedSize ? { fixedSize: true } : {}),
    };
  }
  const parent = isPainlessListView(list) ? list : undefined;
  return {
    __painlessListView: true,
    list: parent ? parent.list : list as unknown[],
    offset: (parent?.offset ?? 0) + from,
    length: to - from,
    ...(parent ? { parent } : {}),
    ...(parent?.fixedSize ? { fixedSize: true } : {}),
  };
}

function painlessReadOnlyList(items: unknown[]): PainlessListView {
  return {
    __painlessListView: true,
    list: items,
    offset: 0,
    length: items.length,
    readOnly: true,
  };
}

function painlessUnmodifiableList(list: PainlessList): PainlessListView {
  return {
    __painlessListView: true,
    list: isPainlessListView(list) ? list.list : list,
    offset: 0,
    length: painlessListSize(list),
    backing: list,
    liveSize: true,
    readOnly: true,
  };
}

const NANOS_PER_MILLISECOND = 1_000_000n;
const NANOS_PER_SECOND = 1_000_000_000n;
const NANOS_PER_MINUTE = 60n * NANOS_PER_SECOND;
const NANOS_PER_HOUR = 60n * NANOS_PER_MINUTE;
const NANOS_PER_DAY = 24n * NANOS_PER_HOUR;
const MIN_LOCAL_YEAR = -999_999_999;
const MAX_LOCAL_YEAR = 999_999_999;

function floorDivideBigInt(value: bigint, divisor: bigint): bigint {
  const quotient = value / divisor;
  return value < 0n && value % divisor !== 0n ? quotient - 1n : quotient;
}

function positiveRemainderBigInt(value: bigint, divisor: bigint): bigint {
  const remainder = value % divisor;
  return remainder < 0n ? remainder + divisor : remainder;
}

function painlessTemporalInteger(value: unknown, label: string): number {
  const numeric = Number(value);
  if (!Number.isSafeInteger(numeric)) throw scriptError(`DateTimeException: invalid ${label} [${String(value)}]`);
  return numeric;
}

function painlessLong(value: unknown, label: string): bigint {
  if (typeof value === "bigint") return BigInt.asIntN(64, value);
  const numeric = Number(value);
  if (!Number.isSafeInteger(numeric)) throw scriptError(`DateTimeException: invalid ${label} [${String(value)}]`);
  return BigInt(numeric);
}

function painlessLeapYear(year: number): boolean {
  return year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0);
}

function painlessDaysInMonth(year: number, month: number): number {
  if (month === 2) return painlessLeapYear(year) ? 29 : 28;
  return [4, 6, 9, 11].includes(month) ? 30 : 31;
}

function painlessValidateDate(year: number, month: number, day: number): void {
  if (year < MIN_LOCAL_YEAR || year > MAX_LOCAL_YEAR) throw scriptError(`DateTimeException: invalid value for Year [${year}]`);
  if (month < 1 || month > 12) throw scriptError(`DateTimeException: invalid value for MonthOfYear [${month}]`);
  const maxDay = painlessDaysInMonth(year, month);
  if (day < 1 || day > maxDay) throw scriptError(`DateTimeException: invalid date [${year}-${month}-${day}]`);
}

function painlessDaysFromCivil(yearValue: number, month: number, day: number): number {
  const year = yearValue - (month <= 2 ? 1 : 0);
  const era = Math.floor(year / 400);
  const yearOfEra = year - era * 400;
  const adjustedMonth = month + (month > 2 ? -3 : 9);
  const dayOfYear = Math.floor((153 * adjustedMonth + 2) / 5) + day - 1;
  const dayOfEra = yearOfEra * 365 + Math.floor(yearOfEra / 4) - Math.floor(yearOfEra / 100) + dayOfYear;
  return era * 146097 + dayOfEra - 719468;
}

function painlessCivilFromDays(epochDay: number): [number, number, number] {
  const shifted = epochDay + 719468;
  const era = Math.floor(shifted / 146097);
  const dayOfEra = shifted - era * 146097;
  const yearOfEra = Math.floor((dayOfEra - Math.floor(dayOfEra / 1460) + Math.floor(dayOfEra / 36524) - Math.floor(dayOfEra / 146096)) / 365);
  let year = yearOfEra + era * 400;
  const dayOfYear = dayOfEra - (365 * yearOfEra + Math.floor(yearOfEra / 4) - Math.floor(yearOfEra / 100));
  const monthPrime = Math.floor((5 * dayOfYear + 2) / 153);
  const day = dayOfYear - Math.floor((153 * monthPrime + 2) / 5) + 1;
  const month = monthPrime + (monthPrime < 10 ? 3 : -9);
  year += month <= 2 ? 1 : 0;
  return [year, month, day];
}

function painlessFormatYear(year: number): string {
  if (year >= 0 && year <= 9999) return String(year).padStart(4, "0");
  return `${year < 0 ? "-" : "+"}${String(Math.abs(year)).padStart(4, "0")}`;
}

function painlessFormatDate(epochDay: number): string {
  const [year, month, day] = painlessCivilFromDays(epochDay);
  return `${painlessFormatYear(year)}-${String(month).padStart(2, "0")}-${String(day).padStart(2, "0")}`;
}

function painlessFormatTime(nanoOfDay: bigint): string {
  const hour = Number(nanoOfDay / NANOS_PER_HOUR);
  const minute = Number((nanoOfDay / NANOS_PER_MINUTE) % 60n);
  const second = Number((nanoOfDay / NANOS_PER_SECOND) % 60n);
  const nano = Number(nanoOfDay % NANOS_PER_SECOND);
  let text = `${String(hour).padStart(2, "0")}:${String(minute).padStart(2, "0")}`;
  if (second !== 0 || nano !== 0) text += `:${String(second).padStart(2, "0")}`;
  if (nano !== 0) {
    let fraction = String(nano).padStart(9, "0");
    if (nano % 1_000_000 === 0) fraction = fraction.slice(0, 3);
    else if (nano % 1_000 === 0) fraction = fraction.slice(0, 6);
    text += `.${fraction}`;
  }
  return text;
}

function painlessParseDate(value: unknown): number {
  const match = /^([+-]?\d{4,9})-(\d{2})-(\d{2})$/u.exec(String(value));
  if (!match) throw scriptError(`DateTimeParseException: invalid ISO local date [${String(value)}]`);
  const year = Number(match[1]);
  const month = Number(match[2]);
  const day = Number(match[3]);
  painlessValidateDate(year, month, day);
  return painlessDaysFromCivil(year, month, day);
}

function painlessParseTime(value: unknown): bigint {
  const match = /^(\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,9}))?)?$/u.exec(String(value));
  if (!match) throw scriptError(`DateTimeParseException: invalid ISO local time [${String(value)}]`);
  const hour = Number(match[1]);
  const minute = Number(match[2]);
  const second = Number(match[3] ?? 0);
  const nano = Number((match[4] ?? "").padEnd(9, "0"));
  if (hour > 23 || minute > 59 || second > 59) throw scriptError(`DateTimeException: invalid local time [${String(value)}]`);
  return BigInt(hour) * NANOS_PER_HOUR + BigInt(minute) * NANOS_PER_MINUTE + BigInt(second) * NANOS_PER_SECOND + BigInt(nano);
}

function painlessCreateLocalDate(year: number, month: number, day: number): PainlessTemporalValue {
  painlessValidateDate(year, month, day);
  return createPainlessTemporal({ kind: "localDate", epochDay: painlessDaysFromCivil(year, month, day) });
}

function painlessCreateLocalTime(hour: number, minute: number, second = 0, nano = 0): PainlessTemporalValue {
  if (hour < 0 || hour > 23) throw scriptError(`DateTimeException: invalid value for HourOfDay [${hour}]`);
  if (minute < 0 || minute > 59) throw scriptError(`DateTimeException: invalid value for MinuteOfHour [${minute}]`);
  if (second < 0 || second > 59) throw scriptError(`DateTimeException: invalid value for SecondOfMinute [${second}]`);
  if (nano < 0 || nano > 999_999_999) throw scriptError(`DateTimeException: invalid value for NanoOfSecond [${nano}]`);
  return createPainlessTemporal({
    kind: "localTime",
    nanoOfDay: BigInt(hour) * NANOS_PER_HOUR + BigInt(minute) * NANOS_PER_MINUTE + BigInt(second) * NANOS_PER_SECOND + BigInt(nano),
  });
}

function painlessCreateLocalDateTime(epochDay: number, nanoOfDay: bigint): PainlessTemporalValue {
  const dayOverflow = floorDivideBigInt(nanoOfDay, NANOS_PER_DAY);
  const adjustedDay = epochDay + Number(dayOverflow);
  const adjustedNanos = positiveRemainderBigInt(nanoOfDay, NANOS_PER_DAY);
  if (!Number.isSafeInteger(adjustedDay)) throw scriptError("DateTimeException: local date-time exceeds the supported range");
  const [year] = painlessCivilFromDays(adjustedDay);
  if (year < MIN_LOCAL_YEAR || year > MAX_LOCAL_YEAR) throw scriptError("DateTimeException: local date-time exceeds the supported range");
  return createPainlessTemporal({ kind: "localDateTime", epochDay: adjustedDay, nanoOfDay: adjustedNanos });
}

function painlessLocalDateTimeString(state: Extract<PainlessTemporalState, { kind: "localDateTime" }>): string {
  return `${painlessFormatDate(state.epochDay)}T${painlessFormatTime(state.nanoOfDay)}`;
}

function painlessJodaLocalDateTime(epochDay: number, nanoOfDay: bigint): JodaLocalDateTime {
  const { year, month, day } = painlessDateParts(epochDay);
  return JodaLocalDateTime.of(
    year,
    month,
    day,
    Number(nanoOfDay / NANOS_PER_HOUR),
    Number((nanoOfDay / NANOS_PER_MINUTE) % 60n),
    Number((nanoOfDay / NANOS_PER_SECOND) % 60n),
    Number(nanoOfDay % NANOS_PER_SECOND),
  );
}

function painlessLocalDateTimeFromJoda(value: JodaLocalDateTime): PainlessTemporalValue {
  const date = value.toLocalDate();
  const time = value.toLocalTime();
  const epochDay = Number(date.toEpochDay());
  const nanoOfDay = BigInt(time.toNanoOfDay());
  return painlessCreateLocalDateTime(epochDay, nanoOfDay);
}

function painlessJodaZoneId(value: unknown): JodaZoneId {
  if (!isPainlessTemporal(value)) throw scriptError("DateTimeException: a ZoneId is required");
  const state = painlessTemporalState(value);
  if (state.kind === "zoneId") return JodaZoneId.of(state.id);
  if (state.kind === "zoneOffset") return JodaZoneOffset.ofTotalSeconds(state.totalSeconds);
  throw scriptError("DateTimeException: a ZoneId is required");
}

function painlessZoneIdValue(value: JodaZoneId): PainlessTemporalValue {
  return value instanceof JodaZoneOffset
    ? createPainlessTemporal({ kind: "zoneOffset", totalSeconds: value.totalSeconds() })
    : createPainlessTemporal({ kind: "zoneId", id: value.id() });
}

function painlessZoneRulesValue(id: string, rules: JodaZoneRules): PainlessTemporalValue {
  return createPainlessTemporal({ kind: "zoneRules", id, rules });
}

function painlessCreateZonedDateTime(value: JodaZonedDateTime): PainlessTemporalValue {
  return createPainlessTemporal({ kind: "zonedDateTime", value });
}

function painlessCreateOffsetDateTime(value: JodaOffsetDateTime): PainlessTemporalValue {
  return createPainlessTemporal({ kind: "offsetDateTime", value });
}

function painlessCreateOffsetTime(value: JodaOffsetTime): PainlessTemporalValue {
  return createPainlessTemporal({ kind: "offsetTime", value });
}

function painlessClockZoneId(source: PainlessClockSource): string {
  return source.kind === "fixed" ? source.zoneId : painlessClockZoneId(source.base);
}

function painlessClockInstantNanoseconds(source: PainlessClockSource): bigint {
  switch (source.kind) {
    case "fixed": return source.epochNanoseconds;
    case "offset": return painlessClockInstantNanoseconds(source.base) + source.offsetNanoseconds;
    case "tick": {
      const value = painlessClockInstantNanoseconds(source.base);
      return floorDivideBigInt(value, source.tickNanoseconds) * source.tickNanoseconds;
    }
  }
}

function painlessClockSourceString(source: PainlessClockSource): string {
  switch (source.kind) {
    case "fixed": return `FixedClock[${painlessInstantString(source.epochNanoseconds)},${source.zoneId}]`;
    case "offset": return `OffsetClock[${painlessClockSourceString(source.base)},${painlessDurationString(source.offsetNanoseconds)},${painlessClockZoneId(source)}]`;
    case "tick": return `TickClock[${painlessClockSourceString(source.base)},${painlessDurationString(source.tickNanoseconds)},${painlessClockZoneId(source)}]`;
  }
}

const painlessZoneTransitionCache = new Map<string, JodaZoneOffsetTransition[]>();
const painlessZoneTransitionRuleCache = new Map<string, PainlessTemporalValue[]>();
const PAINLESS_TZDB_EXPANSION_SENTINEL_YEAR = 2400;

function painlessZoneTransitions(id: string, rules: JodaZoneRules): JodaZoneOffsetTransition[] {
  const cached = painlessZoneTransitionCache.get(id);
  if (cached) return cached;
  const transitions: JodaZoneOffsetTransition[] = [];
  let cursor = JodaInstant.MIN;
  while (true) {
    const transition = rules.nextTransition(cursor);
    if (!transition) break;
    const instant = transition.instant();
    if (!instant.isAfter(cursor)) {
      cursor = cursor.plusNanos(1);
      continue;
    }
    transitions.push(transition);
    if (transitions.length > 20_000) throw scriptError(`DateTimeException: zone [${id}] has too many transitions to enumerate`);
    cursor = instant.plusNanos(1);
  }
  if (painlessZoneTransitionCache.size >= 16) painlessZoneTransitionCache.delete(painlessZoneTransitionCache.keys().next().value!);
  painlessZoneTransitionCache.set(id, transitions);
  return transitions;
}

function painlessZoneRuleDateEpochDay(year: number, month: number, dayOfMonthIndicator: number, dayOfWeek: number | null): number | undefined {
  const monthLength = painlessDaysInMonth(year, month);
  const day = dayOfMonthIndicator > 0
    ? dayOfMonthIndicator
    : monthLength + dayOfMonthIndicator + 1;
  if (day < 1 || day > monthLength) return undefined;
  let epochDay = painlessDaysFromCivil(year, month, day);
  if (dayOfWeek !== null) {
    const currentDay = painlessDayOfWeek(epochDay);
    const adjustment = dayOfMonthIndicator > 0
      ? (dayOfWeek - currentDay + 7) % 7
      : -((currentDay - dayOfWeek + 7) % 7);
    epochDay += adjustment;
  }
  return epochDay;
}

interface PainlessZoneTransitionRuleCandidate {
  readonly month: number;
  readonly dayOfMonthIndicator: number;
  readonly dayOfWeek: number | null;
  readonly nanoOfDay: bigint;
  readonly midnightEndOfDay: boolean;
  readonly timeDefinition: "UTC" | "STANDARD" | "WALL";
  readonly standardOffset: number;
  readonly offsetBefore: number;
  readonly offsetAfter: number;
}

function painlessInferZoneTransitionRule(
  transitions: JodaZoneOffsetTransition[],
  rules: JodaZoneRules,
  offsetBefore: number,
  offsetAfter: number,
  finalYear: number,
): PainlessZoneTransitionRuleCandidate[] {
  const samples: JodaZoneOffsetTransition[] = [];
  for (let year = finalYear - 3; year <= finalYear; year++) {
    const matches = transitions.filter((transition) => transition.dateTimeBefore().year() === year
      && transition.offsetBefore().totalSeconds() === offsetBefore
      && transition.offsetAfter().totalSeconds() === offsetAfter);
    if (matches.length !== 1) return [];
    samples.push(matches[0]!);
  }
  const standardOffsets = samples.map((transition) => rules.standardOffset(transition.instant()).totalSeconds());
  if (new Set(standardOffsets).size !== 1) return [];
  const standardOffset = standardOffsets[0]!;
  const first = samples[0]!.dateTimeBefore();
  const firstEpochDay = Number(first.toLocalDate().toEpochDay());
  const firstNanoOfDay = BigInt(first.toLocalTime().toNanoOfDay());
  const firstAbsoluteNanos = BigInt(firstEpochDay) * NANOS_PER_DAY + firstNanoOfDay;
  const candidates: PainlessZoneTransitionRuleCandidate[] = [];
  for (const midnightEndOfDay of [false, true]) {
    const sourceEpochDay = firstEpochDay - (midnightEndOfDay ? 1 : 0);
    const sourceMonth = painlessDateParts(sourceEpochDay).month;
    for (const dayOfMonthIndicator of [...Array.from({ length: 31 }, (_, index) => index + 1), ...Array.from({ length: 28 }, (_, index) => -index - 1)]) {
      for (let dayOfWeekValue = 0; dayOfWeekValue <= 7; dayOfWeekValue++) {
        const dayOfWeek = dayOfWeekValue === 0 ? null : dayOfWeekValue;
        if (painlessZoneRuleDateEpochDay(first.year(), sourceMonth, dayOfMonthIndicator, dayOfWeek) !== sourceEpochDay) continue;
        for (const timeDefinition of ["UTC", "STANDARD", "WALL"] as const) {
          const offsetAdjustment = timeDefinition === "UTC"
            ? offsetBefore
            : timeDefinition === "STANDARD" ? offsetBefore - standardOffset : 0;
          const sourceNanoOfDay = firstAbsoluteNanos
            - BigInt(sourceEpochDay + (midnightEndOfDay ? 1 : 0)) * NANOS_PER_DAY
            - BigInt(offsetAdjustment) * NANOS_PER_SECOND;
          if (sourceNanoOfDay < 0n || sourceNanoOfDay >= NANOS_PER_DAY) continue;
          if (midnightEndOfDay && sourceNanoOfDay !== 0n) continue;
          const matchesSamples = samples.every((transition) => {
            const local = transition.dateTimeBefore();
            const localEpochDay = Number(local.toLocalDate().toEpochDay());
            const expectedSourceEpochDay = painlessZoneRuleDateEpochDay(
              local.year(),
              sourceMonth,
              dayOfMonthIndicator,
              dayOfWeek,
            );
            if (expectedSourceEpochDay === undefined) return false;
            const expectedLocalEpochDay = expectedSourceEpochDay + (midnightEndOfDay ? 1 : 0);
            const expectedStandardOffset = rules.standardOffset(transition.instant()).totalSeconds();
            const expectedOffsetAdjustment = timeDefinition === "UTC"
              ? offsetBefore
              : timeDefinition === "STANDARD" ? offsetBefore - expectedStandardOffset : 0;
            const expectedAbsoluteNanos = BigInt(expectedLocalEpochDay) * NANOS_PER_DAY
              + sourceNanoOfDay + BigInt(expectedOffsetAdjustment) * NANOS_PER_SECOND;
            const actualAbsoluteNanos = BigInt(localEpochDay) * NANOS_PER_DAY + BigInt(local.toLocalTime().toNanoOfDay());
            return expectedAbsoluteNanos === actualAbsoluteNanos;
          });
          if (!matchesSamples) continue;
          candidates.push({
            month: sourceMonth,
            dayOfMonthIndicator,
            dayOfWeek,
            nanoOfDay: sourceNanoOfDay,
            midnightEndOfDay,
            timeDefinition,
            standardOffset,
            offsetBefore,
            offsetAfter,
          });
        }
      }
    }
  }
  return candidates;
}

function painlessZoneTransitionRuleValues(id: string, rules: JodaZoneRules): PainlessTemporalValue[] {
  const cached = painlessZoneTransitionRuleCache.get(id);
  if (cached) return cached;
  const transitions = painlessZoneTransitions(id, rules);
  const finalYear = transitions.at(-1)?.dateTimeBefore().year();
  if (finalYear === undefined || finalYear < PAINLESS_TZDB_EXPANSION_SENTINEL_YEAR) return [];
  const finalYearTransitions = transitions.filter((transition) => transition.dateTimeBefore().year() === finalYear);
  const candidateSets = finalYearTransitions.map((transition) => painlessInferZoneTransitionRule(
    transitions,
    rules,
    transition.offsetBefore().totalSeconds(),
    transition.offsetAfter().totalSeconds(),
    finalYear,
  ));
  if (candidateSets.some((candidates) => candidates.length === 0)) return [];
  const definitions = ["UTC", "STANDARD", "WALL"] as const;
  const possibleDefinitions = definitions.filter((definition) => candidateSets.every((candidates) => candidates.some((candidate) => candidate.timeDefinition === definition)));
  const preferredDefinition = id.startsWith("Europe/") ? "UTC"
    : id.startsWith("Australia/") || id.startsWith("Pacific/Auckland") ? "STANDARD" : undefined;
  const definitionScore = (definition: typeof definitions[number]): number => {
    const selected = candidateSets.map((candidates) => candidates.find((candidate) => candidate.timeDefinition === definition)!);
    const distinctTimes = new Set(selected.map((candidate) => candidate.nanoOfDay.toString())).size;
    const preference = definition === preferredDefinition ? 4 : definition === "WALL" ? 3 : definition === "STANDARD" ? 2 : 1;
    return distinctTimes * 10 - preference;
  };
  const chosenDefinition = possibleDefinitions.sort((left, right) => definitionScore(left) - definitionScore(right))[0];
  if (!chosenDefinition) return [];
  const rankCandidate = (candidate: PainlessZoneTransitionRuleCandidate): number => {
    const samples = transitions.filter((transition) => transition.dateTimeBefore().year() >= finalYear - 3
      && transition.dateTimeBefore().year() <= finalYear
      && transition.offsetBefore().totalSeconds() === candidate.offsetBefore
      && transition.offsetAfter().totalSeconds() === candidate.offsetAfter);
    const monthDays = samples.flatMap((transition) => {
      const date = transition.dateTimeBefore();
      return date.monthValue() === candidate.month ? [date.dayOfMonth()] : [];
    });
    const monthLength = painlessDaysInMonth(finalYear, candidate.month);
    const lateMonthRule = samples.length === 4 && samples.every((transition) => {
      const date = transition.dateTimeBefore();
      if (date.monthValue() === candidate.month) return monthLength - date.dayOfMonth() < 7;
      return date.monthValue() === (candidate.month % 12) + 1 && date.dayOfMonth() <= 7;
    });
    const firstMatchingDay = monthDays.length > 0 ? Math.min(...monthDays) : candidate.dayOfMonthIndicator;
    const targetIndicator = lateMonthRule
      ? Math.max(monthLength - 6, firstMatchingDay)
      : 1 + 7 * Math.floor((firstMatchingDay - 1) / 7);
    const indicatorDay = candidate.dayOfMonthIndicator > 0
      ? candidate.dayOfMonthIndicator
      : monthLength + candidate.dayOfMonthIndicator + 1;
    const indicatorScore = (candidate.dayOfMonthIndicator > 0 ? 100 : 0) - Math.abs(indicatorDay - targetIndicator) * 10;
    return (candidate.dayOfWeek === null ? 0 : 1000)
      + indicatorScore
      + (candidate.midnightEndOfDay ? 0 : 10);
  };
  const values = candidateSets.map((candidates) => {
    const candidate = candidates.filter((value) => value.timeDefinition === chosenDefinition)
      .sort((left, right) => rankCandidate(right) - rankCandidate(left))[0]!;
    return createPainlessTemporal({ kind: "zoneOffsetTransitionRule", ...candidate });
  });
  if (painlessZoneTransitionRuleCache.size >= 16) painlessZoneTransitionRuleCache.delete(painlessZoneTransitionRuleCache.keys().next().value!);
  painlessZoneTransitionRuleCache.set(id, values);
  return values;
}

function painlessZoneHistoricalTransitions(id: string, rules: JodaZoneRules): JodaZoneOffsetTransition[] {
  const transitions = painlessZoneTransitions(id, rules);
  const ruleValues = painlessZoneTransitionRuleValues(id, rules);
  if (ruleValues.length === 0) return transitions;
  const finalYear = transitions.at(-1)!.dateTimeBefore().year();
  let recurringStartYear = finalYear;
  const transitionsByYear = new Map<number, JodaZoneOffsetTransition[]>();
  for (const transition of transitions) {
    const year = transition.dateTimeBefore().year();
    const yearTransitions = transitionsByYear.get(year) ?? [];
    yearTransitions.push(transition);
    transitionsByYear.set(year, yearTransitions);
  }
  const firstYear = transitions[0]?.dateTimeBefore().year() ?? finalYear;
  for (let year = finalYear - 1; year >= firstYear; year--) {
    const expected = ruleValues.map((value) => {
      const rule = painlessTemporalState(value) as Extract<PainlessTemporalState, { kind: "zoneOffsetTransitionRule" }>;
      const localValue = painlessZoneTransitionRuleDateTime(year, rule);
      const local = painlessJodaLocalDateTimeFromTemporal(localValue);
      return JodaZoneOffsetTransition.of(local, JodaZoneOffset.ofTotalSeconds(rule.offsetBefore), JodaZoneOffset.ofTotalSeconds(rule.offsetAfter));
    }).sort((left, right) => left.compareTo(right));
    const actual = transitionsByYear.get(year) ?? [];
    const matches = actual.length === expected.length && actual.every((transition, index) => {
      const candidate = expected[index]!;
      return transition.dateTimeBefore().equals(candidate.dateTimeBefore())
        && transition.offsetBefore().equals(candidate.offsetBefore())
        && transition.offsetAfter().equals(candidate.offsetAfter());
    });
    if (!matches) break;
    recurringStartYear = year;
  }
  const historicEndYear = recurringStartYear + 1;
  return transitions.filter((transition) => transition.dateTimeBefore().year() <= historicEndYear);
}

function painlessJodaInstantFromNanoseconds(epochNanoseconds: bigint): JodaInstant {
  const epochSeconds = floorDivideBigInt(epochNanoseconds, NANOS_PER_SECOND);
  const secondNumber = Number(epochSeconds);
  if (!Number.isSafeInteger(secondNumber)) throw scriptError("DateTimeException: instant exceeds the supported range");
  return JodaInstant.ofEpochSecond(secondNumber, Number(positiveRemainderBigInt(epochNanoseconds, NANOS_PER_SECOND)));
}

function painlessInstantNanosecondsFromJoda(value: JodaInstant): bigint {
  const epochSeconds = value.epochSecond();
  if (!Number.isSafeInteger(epochSeconds)) throw scriptError("DateTimeException: instant exceeds the supported range");
  return BigInt(epochSeconds) * NANOS_PER_SECOND + BigInt(value.nano());
}

function painlessInstantString(epochNanoseconds: bigint): string {
  const epochSeconds = floorDivideBigInt(epochNanoseconds, NANOS_PER_SECOND);
  const epochDayBig = floorDivideBigInt(epochSeconds, 86_400n);
  const epochDay = Number(epochDayBig);
  if (!Number.isSafeInteger(epochDay)) throw scriptError("DateTimeException: instant exceeds the supported range");
  const secondOfDay = Number(positiveRemainderBigInt(epochSeconds, 86_400n));
  const nano = Number(positiveRemainderBigInt(epochNanoseconds, NANOS_PER_SECOND));
  let time = `${String(Math.floor(secondOfDay / 3600)).padStart(2, "0")}:${String(Math.floor(secondOfDay / 60) % 60).padStart(2, "0")}:${String(secondOfDay % 60).padStart(2, "0")}`;
  if (nano !== 0) {
    let fraction = String(nano).padStart(9, "0");
    if (nano % 1_000_000 === 0) fraction = fraction.slice(0, 3);
    else if (nano % 1_000 === 0) fraction = fraction.slice(0, 6);
    time += `.${fraction}`;
  }
  return `${painlessFormatDate(epochDay)}T${time}Z`;
}

function painlessParseInstant(value: unknown): bigint {
  const text = String(value);
  const match = /^([+-]?\d{4,10})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:\d{2}(?::\d{2})?)$/u.exec(text);
  if (!match) throw scriptError(`DateTimeParseException: invalid ISO instant [${text}]`);
  const year = Number(match[1]);
  const month = Number(match[2]);
  const day = Number(match[3]);
  if (year < -1_000_000_000 || year > 1_000_000_000) throw scriptError(`DateTimeException: invalid instant year [${year}]`);
  if (month < 1 || month > 12 || day < 1 || day > painlessDaysInMonth(year, month)) {
    throw scriptError(`DateTimeException: invalid instant date [${text}]`);
  }
  const hour = Number(match[4]);
  const minute = Number(match[5]);
  const second = Number(match[6]);
  if (hour > 23 || minute > 59 || second > 59) throw scriptError(`DateTimeException: invalid instant time [${text}]`);
  const fraction = BigInt((match[7] ?? "").padEnd(9, "0") || "0");
  let offsetSeconds = 0;
  if (match[8] !== "Z") {
    try {
      offsetSeconds = JodaZoneOffset.of(match[8]!).totalSeconds();
    } catch {
      throw scriptError(`DateTimeException: invalid instant offset [${match[8]}]`);
    }
  }
  const epochDay = painlessDaysFromCivil(year, month, day);
  const localSeconds = BigInt(epochDay) * 86_400n + BigInt(hour * 3600 + minute * 60 + second);
  return (localSeconds - BigInt(offsetSeconds)) * NANOS_PER_SECOND + fraction;
}

function painlessTemporalInstantNanoseconds(state: PainlessTemporalState): bigint | undefined {
  switch (state.kind) {
    case "instant": return state.epochNanoseconds;
    case "zonedDateTime": return painlessInstantNanosecondsFromJoda(state.value.toInstant());
    case "offsetDateTime": return painlessInstantNanosecondsFromJoda(state.value.toInstant());
    default: return undefined;
  }
}

function painlessJodaLocalDate(value: unknown): JodaLocalDate {
  if (!isPainlessTemporal(value)) throw scriptError("DateTimeException: a LocalDate is required");
  const state = painlessTemporalState(value);
  if (state.kind === "localDate") {
    const parts = painlessDateParts(state.epochDay);
    return JodaLocalDate.of(parts.year, parts.month, parts.day);
  }
  if (state.kind === "localDateTime") return painlessJodaLocalDateTime(state.epochDay, state.nanoOfDay).toLocalDate();
  if (state.kind === "zonedDateTime") return state.value.toLocalDate();
  if (state.kind === "offsetDateTime") return state.value.toLocalDate();
  throw scriptError("DateTimeException: a LocalDate is required");
}

function painlessJodaLocalTime(value: unknown): JodaLocalTime {
  if (!isPainlessTemporal(value)) throw scriptError("DateTimeException: a LocalTime is required");
  const state = painlessTemporalState(value);
  if (state.kind === "localTime") {
    return JodaLocalTime.of(
      Number(state.nanoOfDay / NANOS_PER_HOUR),
      Number((state.nanoOfDay / NANOS_PER_MINUTE) % 60n),
      Number((state.nanoOfDay / NANOS_PER_SECOND) % 60n),
      Number(state.nanoOfDay % NANOS_PER_SECOND),
    );
  }
  if (state.kind === "localDateTime") return painlessJodaLocalDateTime(state.epochDay, state.nanoOfDay).toLocalTime();
  if (state.kind === "zonedDateTime") return state.value.toLocalTime();
  if (state.kind === "offsetDateTime") return state.value.toLocalTime();
  if (state.kind === "offsetTime") return state.value.toLocalTime();
  throw scriptError("DateTimeException: a LocalTime is required");
}

function painlessJodaLocalDateTimeFromTemporal(value: unknown): JodaLocalDateTime {
  if (!isPainlessTemporal(value)) throw scriptError("DateTimeException: a LocalDateTime is required");
  const state = painlessTemporalState(value);
  if (state.kind === "localDateTime") return painlessJodaLocalDateTime(state.epochDay, state.nanoOfDay);
  if (state.kind === "localDate") return painlessJodaLocalDate(state).atStartOfDay();
  if (state.kind === "zonedDateTime") return state.value.toLocalDateTime();
  if (state.kind === "offsetDateTime") return state.value.toLocalDateTime();
  throw scriptError("DateTimeException: a LocalDateTime is required");
}

function painlessJodaZoneOffset(value: unknown): JodaZoneOffset {
  if (!isPainlessTemporal(value)) throw scriptError("DateTimeException: a ZoneOffset is required");
  const state = painlessTemporalState(value);
  if (state.kind === "zoneOffset") return JodaZoneOffset.ofTotalSeconds(state.totalSeconds);
  if (state.kind === "zonedDateTime") return state.value.offset();
  if (state.kind === "offsetDateTime") return state.value.offset();
  if (state.kind === "offsetTime") return state.value.offset();
  throw scriptError("DateTimeException: a ZoneOffset is required");
}

function painlessJodaTemporalAmount(value: unknown): JodaDuration | JodaPeriod {
  if (!isPainlessTemporal(value)) throw scriptError("DateTimeException: a Duration or Period is required");
  const state = painlessTemporalState(value);
  if (state.kind === "period") return JodaPeriod.of(state.years, state.months, state.days);
  if (state.kind === "duration") {
    const seconds = floorDivideBigInt(state.nanoseconds, NANOS_PER_SECOND);
    const secondNumber = Number(seconds);
    if (!Number.isSafeInteger(secondNumber)) throw scriptError("DateTimeException: duration exceeds the supported range");
    return JodaDuration.ofSeconds(secondNumber, Number(positiveRemainderBigInt(state.nanoseconds, NANOS_PER_SECOND)));
  }
  throw scriptError("DateTimeException: a Duration or Period is required");
}

function painlessZoneTransitionRuleDateTime(
  year: number,
  rule: Extract<PainlessTemporalState, { kind: "zoneOffsetTransitionRule" }>,
): PainlessTemporalValue {
  if (!Number.isInteger(year) || year < MIN_LOCAL_YEAR || year > MAX_LOCAL_YEAR) {
    throw scriptError(`DateTimeException: invalid year [${year}] for zone transition rule`);
  }
  const monthLength = painlessDaysInMonth(year, rule.month);
  const day = rule.dayOfMonthIndicator > 0
    ? rule.dayOfMonthIndicator
    : monthLength + rule.dayOfMonthIndicator + 1;
  if (day < 1 || day > monthLength) throw scriptError(`DateTimeException: invalid transition day [${day}]`);
  let epochDay = painlessDaysFromCivil(year, rule.month, day);
  if (rule.dayOfWeek !== null) {
    const currentDay = painlessDayOfWeek(epochDay);
    const adjustment = rule.dayOfMonthIndicator > 0
      ? (rule.dayOfWeek - currentDay + 7) % 7
      : -((currentDay - rule.dayOfWeek + 7) % 7);
    epochDay += adjustment;
  }
  if (rule.midnightEndOfDay) epochDay += 1;
  const timeOfDay = rule.midnightEndOfDay ? 0n : rule.nanoOfDay;
  const offsetAdjustment = rule.timeDefinition === "UTC"
    ? rule.offsetBefore
    : rule.timeDefinition === "STANDARD" ? rule.offsetBefore - rule.standardOffset : 0;
  const localNanoseconds = BigInt(epochDay) * NANOS_PER_DAY + timeOfDay + BigInt(offsetAdjustment) * NANOS_PER_SECOND;
  const localEpochDay = Number(floorDivideBigInt(localNanoseconds, NANOS_PER_DAY));
  const localNanoOfDay = positiveRemainderBigInt(localNanoseconds, NANOS_PER_DAY);
  return painlessCreateLocalDateTime(localEpochDay, localNanoOfDay);
}

function painlessJodaInstant(value: unknown): JodaInstant {
  if (isPainlessTemporal(value)) {
    const state = painlessTemporalState(value);
    if (state.kind === "instant") return painlessJodaInstantFromNanoseconds(state.epochNanoseconds);
    if (state.kind === "zonedDateTime") return state.value.toInstant();
    if (state.kind === "offsetDateTime") return state.value.toInstant();
  }
  const epochNanoseconds = painlessEpochNanoseconds(value);
  if (epochNanoseconds === undefined) throw scriptError("DateTimeException: an Instant is required");
  return painlessJodaInstantFromNanoseconds(epochNanoseconds);
}

function painlessJodaZonedDateTime(value: PainlessTemporalState): JodaZonedDateTime {
  if (value.kind !== "zonedDateTime") throw scriptError("DateTimeException: a ZonedDateTime is required");
  return value.value;
}

function painlessDurationString(nanoseconds: bigint): string {
  if (nanoseconds === 0n) return "PT0S";
  const negative = nanoseconds < 0n;
  const magnitude = negative ? -nanoseconds : nanoseconds;
  const hours = magnitude / NANOS_PER_HOUR;
  const minutes = (magnitude / NANOS_PER_MINUTE) % 60n;
  const seconds = (magnitude / NANOS_PER_SECOND) % 60n;
  const nanos = magnitude % NANOS_PER_SECOND;
  const sign = negative ? "-" : "";
  let result = "PT";
  if (hours !== 0n) result += `${sign}${hours}H`;
  if (minutes !== 0n) result += `${sign}${minutes}M`;
  if (seconds !== 0n || nanos !== 0n || (hours === 0n && minutes === 0n)) {
    const fraction = nanos === 0n ? "" : `.${String(nanos).padStart(9, "0").replace(/0+$/u, "")}`;
    result += `${sign}${seconds}${fraction}S`;
  }
  return result;
}

function painlessParseDuration(value: unknown): bigint {
  const match = /^([+-])?P(?:(-?\d+)D)?(?:T(?:(-?\d+)H)?(?:(-?\d+)M)?(?:(-?\d+)(?:[.,](\d{1,9}))?S)?)?$/u.exec(String(value));
  if (!match || !match.slice(2).some((part) => part !== undefined)) throw scriptError(`DateTimeParseException: invalid ISO duration [${String(value)}]`);
  const sign = match[1] === "-" ? -1n : 1n;
  const days = BigInt(match[2] ?? 0);
  const hours = BigInt(match[3] ?? 0);
  const minutes = BigInt(match[4] ?? 0);
  const seconds = BigInt(match[5] ?? 0);
  const fraction = BigInt((match[6] ?? "").padEnd(9, "0"));
  const fractionSign = match[5]?.startsWith("-") ? -1n : 1n;
  return sign * (days * NANOS_PER_DAY + hours * NANOS_PER_HOUR + minutes * NANOS_PER_MINUTE + seconds * NANOS_PER_SECOND + fraction * fractionSign);
}

function painlessPeriodString(years: number, months: number, days: number): string {
  if (years === 0 && months === 0 && days === 0) return "P0D";
  let result = "P";
  if (years !== 0) result += `${years}Y`;
  if (months !== 0) result += `${months}M`;
  if (days !== 0) result += `${days}D`;
  return result;
}

function painlessParsePeriod(value: unknown): [number, number, number] {
  const match = /^([+-])?P(?:(-?\d+)Y)?(?:(-?\d+)M)?(?:(-?\d+)W)?(?:(-?\d+)D)?$/u.exec(String(value));
  if (!match || !match.slice(2).some((part) => part !== undefined)) throw scriptError(`DateTimeParseException: invalid ISO period [${String(value)}]`);
  const sign = match[1] === "-" ? -1 : 1;
  const exact = (text: string | undefined): number => {
    const valueNumber = Number(text ?? 0) * sign;
    if (!Number.isInteger(valueNumber) || Math.abs(valueNumber) > 0x7fffffff) throw scriptError("ArithmeticException: period component exceeds int range");
    return valueNumber;
  };
  return [exact(match[2]), exact(match[3]), exact(match[4]) * 7 + exact(match[5])];
}

function painlessTemporalCompare(left: PainlessTemporalValue, right: PainlessTemporalValue): number {
  const leftState = painlessTemporalState(left);
  const rightState = painlessTemporalState(right);
  if (leftState.kind !== rightState.kind) throw scriptError(`ClassCastException: cannot compare [${leftState.kind}] with [${rightState.kind}]`);
  const compareNumbers = (a: number | bigint, b: number | bigint): number => a < b ? -1 : a > b ? 1 : 0;
  switch (leftState.kind) {
    case "localDate": return compareNumbers(leftState.epochDay, (rightState as typeof leftState).epochDay);
    case "localTime": return compareNumbers(leftState.nanoOfDay, (rightState as typeof leftState).nanoOfDay);
    case "localDateTime": {
      const other = rightState as typeof leftState;
      return compareNumbers(leftState.epochDay, other.epochDay) || compareNumbers(leftState.nanoOfDay, other.nanoOfDay);
    }
    case "duration": return compareNumbers(leftState.nanoseconds, (rightState as typeof leftState).nanoseconds);
    case "period": {
      const other = rightState as typeof leftState;
      return compareNumbers(leftState.years, other.years) || compareNumbers(leftState.months, other.months) || compareNumbers(leftState.days, other.days);
    }
    case "year": return compareNumbers(leftState.year, (rightState as typeof leftState).year);
    case "yearMonth": {
      const other = rightState as typeof leftState;
      return compareNumbers(leftState.year, other.year) || compareNumbers(leftState.month, other.month);
    }
    case "monthDay": {
      const other = rightState as typeof leftState;
      return compareNumbers(leftState.month, other.month) || compareNumbers(leftState.day, other.day);
    }
    case "month": return compareNumbers(leftState.value, (rightState as typeof leftState).value);
    case "dayOfWeek": return compareNumbers(leftState.value, (rightState as typeof leftState).value);
    case "unit": return leftState.unit === (rightState as typeof leftState).unit ? 0 : leftState.unit.localeCompare((rightState as typeof leftState).unit);
    case "instant": return compareNumbers(leftState.epochNanoseconds, (rightState as typeof leftState).epochNanoseconds);
    case "clock": throw scriptError("ClassCastException: java.time.Clock does not implement Comparable");
    case "zoneId": return leftState.id.localeCompare((rightState as typeof leftState).id);
    case "zoneOffset": return compareNumbers(leftState.totalSeconds, (rightState as typeof leftState).totalSeconds);
    case "zoneRules": return leftState.id.localeCompare((rightState as typeof leftState).id);
    case "zoneOffsetTransition": return leftState.transition.compareTo((rightState as typeof leftState).transition);
    case "zoneOffsetTransitionRule": {
      const other = rightState as typeof leftState;
      const prefix = leftState.month - other.month || leftState.dayOfMonthIndicator - other.dayOfMonthIndicator
        || String(leftState.dayOfWeek).localeCompare(String(other.dayOfWeek));
      return prefix || (leftState.nanoOfDay < other.nanoOfDay ? -1 : leftState.nanoOfDay > other.nanoOfDay ? 1 : 0);
    }
    case "timeDefinition": return leftState.value.localeCompare((rightState as typeof leftState).value);
    case "zonedDateTime": return leftState.value.compareTo((rightState as typeof leftState).value);
    case "offsetDateTime": return leftState.value.compareTo((rightState as typeof leftState).value);
    case "offsetTime": return leftState.value.compareTo((rightState as typeof leftState).value);
    case "formatter": {
      const other = rightState as typeof leftState;
      const signature = (state: typeof leftState): string => [
        state.isoKind ?? state.pattern,
        state.locale,
        state.localizedKind ?? "",
        state.localizedDateStyle ?? "",
        state.localizedTimeStyle ?? "",
        state.zoneId ?? "",
      ].join("\u0000");
      return signature(leftState).localeCompare(signature(other));
    }
  }
}

function painlessTemporalToString(value: PainlessTemporalValue): string {
  const state = painlessTemporalState(value);
  switch (state.kind) {
    case "localDate": return painlessFormatDate(state.epochDay);
    case "localTime": return painlessFormatTime(state.nanoOfDay);
    case "localDateTime": return painlessLocalDateTimeString(state);
    case "duration": return painlessDurationString(state.nanoseconds);
    case "period": return painlessPeriodString(state.years, state.months, state.days);
    case "year": return painlessFormatYear(state.year);
    case "yearMonth": return `${painlessFormatYear(state.year)}-${String(state.month).padStart(2, "0")}`;
    case "monthDay": return `--${String(state.month).padStart(2, "0")}-${String(state.day).padStart(2, "0")}`;
    case "month": return ["JANUARY", "FEBRUARY", "MARCH", "APRIL", "MAY", "JUNE", "JULY", "AUGUST", "SEPTEMBER", "OCTOBER", "NOVEMBER", "DECEMBER"][state.value - 1]!;
    case "dayOfWeek": return ["MONDAY", "TUESDAY", "WEDNESDAY", "THURSDAY", "FRIDAY", "SATURDAY", "SUNDAY"][state.value - 1]!;
    case "unit": return state.unit;
    case "instant": return painlessInstantString(state.epochNanoseconds);
    case "clock": return painlessClockSourceString(state.source);
    case "zoneId": return state.id;
    case "zoneOffset": return JodaZoneOffset.ofTotalSeconds(state.totalSeconds).toString();
    case "zoneRules": return state.rules.toString();
    case "zoneOffsetTransition": return state.transition.toString();
    case "zoneOffsetTransitionRule": return `TransitionRule[${state.dayOfMonthIndicator},${state.month},${state.dayOfWeek ?? "-"},${painlessFormatTime(state.nanoOfDay)},${state.timeDefinition},${state.offsetBefore},${state.offsetAfter}]`;
    case "timeDefinition": return state.value;
    case "zonedDateTime": return state.value.toString();
    case "offsetDateTime": return state.value.toString();
    case "offsetTime": return state.value.toString();
    case "formatter": return state.localizedKind
      ? `Localized(${state.localizedDateStyle ?? ""},${state.localizedTimeStyle ?? ""})`
      : state.isoKind ?? state.pattern;
  }
}

function painlessAddMonthsToEpochDay(epochDay: number, monthsToAdd: number): number {
  const [year, month, day] = painlessCivilFromDays(epochDay);
  const monthIndex = year * 12 + month - 1 + monthsToAdd;
  if (!Number.isSafeInteger(monthIndex)) throw scriptError("DateTimeException: month arithmetic exceeds the supported range");
  const targetYear = Math.floor(monthIndex / 12);
  const targetMonth = ((monthIndex % 12) + 12) % 12 + 1;
  if (targetYear < MIN_LOCAL_YEAR || targetYear > MAX_LOCAL_YEAR) throw scriptError("DateTimeException: local date exceeds the supported range");
  return painlessDaysFromCivil(targetYear, targetMonth, Math.min(day, painlessDaysInMonth(targetYear, targetMonth)));
}

function painlessUnitName(value: unknown): string {
  if (!isPainlessTemporal(value)) throw scriptError("UnsupportedTemporalTypeException: a ChronoUnit is required");
  const state = painlessTemporalState(value);
  if (state.kind !== "unit") throw scriptError("UnsupportedTemporalTypeException: a ChronoUnit is required");
  return state.unit;
}

function painlessJodaChronoUnit(unit: string): JodaChronoUnit {
  const units: Record<string, JodaChronoUnit> = {
    NANOS: JodaChronoUnit.NANOS,
    MICROS: JodaChronoUnit.MICROS,
    MILLIS: JodaChronoUnit.MILLIS,
    SECONDS: JodaChronoUnit.SECONDS,
    MINUTES: JodaChronoUnit.MINUTES,
    HOURS: JodaChronoUnit.HOURS,
    HALF_DAYS: JodaChronoUnit.HALF_DAYS,
    DAYS: JodaChronoUnit.DAYS,
    WEEKS: JodaChronoUnit.WEEKS,
    MONTHS: JodaChronoUnit.MONTHS,
    YEARS: JodaChronoUnit.YEARS,
    DECADES: JodaChronoUnit.DECADES,
    CENTURIES: JodaChronoUnit.CENTURIES,
    MILLENNIA: JodaChronoUnit.MILLENNIA,
    ERAS: JodaChronoUnit.ERAS,
  };
  const value = units[unit];
  if (!value) throw scriptError(`UnsupportedTemporalTypeException: unit [${unit}] is not available`);
  return value;
}

function painlessJodaChronoField(field: string): JodaChronoField {
  const fields: Record<string, JodaChronoField> = {
    DAY_OF_MONTH: JodaChronoField.DAY_OF_MONTH,
    DAY_OF_YEAR: JodaChronoField.DAY_OF_YEAR,
    EPOCH_DAY: JodaChronoField.EPOCH_DAY,
    ERA: JodaChronoField.ERA,
    HOUR_OF_DAY: JodaChronoField.HOUR_OF_DAY,
    INSTANT_SECONDS: JodaChronoField.INSTANT_SECONDS,
    MICRO_OF_SECOND: JodaChronoField.MICRO_OF_SECOND,
    MILLI_OF_DAY: JodaChronoField.MILLI_OF_DAY,
    MILLI_OF_SECOND: JodaChronoField.MILLI_OF_SECOND,
    MINUTE_OF_DAY: JodaChronoField.MINUTE_OF_DAY,
    MINUTE_OF_HOUR: JodaChronoField.MINUTE_OF_HOUR,
    MONTH_OF_YEAR: JodaChronoField.MONTH_OF_YEAR,
    NANO_OF_DAY: JodaChronoField.NANO_OF_DAY,
    NANO_OF_SECOND: JodaChronoField.NANO_OF_SECOND,
    OFFSET_SECONDS: JodaChronoField.OFFSET_SECONDS,
    SECOND_OF_DAY: JodaChronoField.SECOND_OF_DAY,
    SECOND_OF_MINUTE: JodaChronoField.SECOND_OF_MINUTE,
    YEAR: JodaChronoField.YEAR,
    YEAR_OF_ERA: JodaChronoField.YEAR_OF_ERA,
  };
  const value = fields[field];
  if (!value) throw scriptError(`UnsupportedTemporalTypeException: field [${field}] is not available`);
  return value;
}

function painlessDurationUnitNanoseconds(unit: string): bigint {
  const values: Record<string, bigint> = {
    NANOS: 1n,
    MICROS: 1_000n,
    MILLIS: NANOS_PER_MILLISECOND,
    SECONDS: NANOS_PER_SECOND,
    MINUTES: NANOS_PER_MINUTE,
    HOURS: NANOS_PER_HOUR,
    HALF_DAYS: 12n * NANOS_PER_HOUR,
    DAYS: NANOS_PER_DAY,
  };
  const multiplier = values[unit];
  if (multiplier === undefined) throw scriptError(`UnsupportedTemporalTypeException: unit [${unit}] cannot be used with Duration`);
  return multiplier;
}

function painlessDateUnitDelta(unit: string, amount: bigint): { days?: bigint; months?: bigint } {
  switch (unit) {
    case "DAYS": return { days: amount };
    case "WEEKS": return { days: amount * 7n };
    case "MONTHS": return { months: amount };
    case "YEARS": return { months: amount * 12n };
    case "DECADES": return { months: amount * 120n };
    case "CENTURIES": return { months: amount * 1_200n };
    case "MILLENNIA": return { months: amount * 12_000n };
    default: throw scriptError(`UnsupportedTemporalTypeException: unit [${unit}] cannot be used with a local date`);
  }
}

function painlessAddDateUnits(epochDay: number, amount: bigint, unit: string): number {
  const delta = painlessDateUnitDelta(unit, amount);
  let result = epochDay;
  if (delta.months !== undefined) {
    const months = Number(delta.months);
    if (!Number.isSafeInteger(months)) throw scriptError("DateTimeException: local date exceeds the supported range");
    result = painlessAddMonthsToEpochDay(result, months);
  }
  if (delta.days !== undefined) {
    const days = Number(delta.days);
    if (!Number.isSafeInteger(days) || !Number.isSafeInteger(result + days)) throw scriptError("DateTimeException: local date exceeds the supported range");
    result += days;
  }
  const [year] = painlessCivilFromDays(result);
  if (year < MIN_LOCAL_YEAR || year > MAX_LOCAL_YEAR) throw scriptError("DateTimeException: local date exceeds the supported range");
  return result;
}

function painlessPeriodOnDate(epochDay: number, period: Extract<PainlessTemporalState, { kind: "period" }>, direction = 1): number {
  let result = epochDay;
  if (period.years !== 0 || period.months !== 0) {
    result = painlessAddMonthsToEpochDay(result, direction * (period.years * 12 + period.months));
  }
  if (period.days !== 0) result = painlessAddDateUnits(result, BigInt(direction * period.days), "DAYS");
  return result;
}

function painlessPeriodForMonths(months: number, days: number): PainlessTemporalValue {
  const years = Math.trunc(months / 12);
  const remainingMonths = months - years * 12;
  return createPainlessTemporal({ kind: "period", years, months: remainingMonths, days });
}

function painlessDateParts(epochDay: number): { year: number; month: number; day: number } {
  const [year, month, day] = painlessCivilFromDays(epochDay);
  return { year, month, day };
}

function painlessDayOfYear(epochDay: number): number {
  const { year } = painlessDateParts(epochDay);
  return epochDay - painlessDaysFromCivil(year, 1, 1) + 1;
}

function painlessDayOfWeek(epochDay: number): number {
  return ((epochDay + 3) % 7 + 7) % 7 + 1;
}

function painlessTemporalUnit(unit: string): PainlessTemporalValue {
  return createPainlessTemporal({ kind: "unit", unit });
}

type PainlessDateTimePatternToken = { readonly literal: string } | { readonly symbol: string; readonly count: number };

function painlessDateTimePatternTokens(pattern: string): PainlessDateTimePatternToken[] {
  const tokens: PainlessDateTimePatternToken[] = [];
  const supported = new Set(["u", "y", "G", "M", "L", "d", "D", "E", "H", "k", "K", "h", "m", "s", "S", "n", "N", "a", "V", "z", "O", "X", "x", "Z"]);
  let literal = "";
  let quoted = false;
  for (let index = 0; index < pattern.length;) {
    const character = pattern[index]!;
    if (character === "'") {
      if (pattern[index + 1] === "'") {
        literal += "'";
        index += 2;
        continue;
      }
      quoted = !quoted;
      index += 1;
      continue;
    }
    if (!quoted && /[A-Za-z]/u.test(character)) {
      if (literal) {
        tokens.push({ literal });
        literal = "";
      }
      if (!supported.has(character)) throw scriptError(`IllegalArgumentException: unsupported DateTimeFormatter pattern letter [${character}]`);
      let end = index + 1;
      while (pattern[end] === character) end += 1;
      const count = end - index;
      if ((character === "S" && count > 9) || (character === "E" && count > 5) || (character === "G" && count > 5)
        || (character === "V" && count !== 2) || (character === "O" && count !== 1 && count !== 4)
        || (["X", "x", "Z"].includes(character) && count > 5)) {
        throw scriptError(`IllegalArgumentException: invalid width for DateTimeFormatter pattern [${character.repeat(count)}]`);
      }
      tokens.push({ symbol: character, count });
      index = end;
      continue;
    }
    literal += character;
    index += 1;
  }
  if (quoted) throw scriptError("IllegalArgumentException: unterminated quote in DateTimeFormatter pattern");
  if (literal) tokens.push({ literal });
  return tokens;
}

function painlessTemporalPatternFields(state: PainlessTemporalState): { year?: number; month?: number; day?: number; epochDay?: number; hour?: number; minute?: number; second?: number; nano?: number; nanoOfDay?: bigint } {
  switch (state.kind) {
    case "localDate": return { ...painlessDateParts(state.epochDay), epochDay: state.epochDay };
    case "localTime": return {
      hour: Number(state.nanoOfDay / NANOS_PER_HOUR),
      minute: Number((state.nanoOfDay / NANOS_PER_MINUTE) % 60n),
      second: Number((state.nanoOfDay / NANOS_PER_SECOND) % 60n),
      nano: Number(state.nanoOfDay % NANOS_PER_SECOND),
      nanoOfDay: state.nanoOfDay,
    };
    case "localDateTime": return {
      ...painlessDateParts(state.epochDay),
      epochDay: state.epochDay,
      hour: Number(state.nanoOfDay / NANOS_PER_HOUR),
      minute: Number((state.nanoOfDay / NANOS_PER_MINUTE) % 60n),
      second: Number((state.nanoOfDay / NANOS_PER_SECOND) % 60n),
      nano: Number(state.nanoOfDay % NANOS_PER_SECOND),
      nanoOfDay: state.nanoOfDay,
    };
    case "year": return { year: state.year };
    case "yearMonth": return { year: state.year, month: state.month };
    case "monthDay": return { month: state.month, day: state.day };
    default: return {};
  }
}

function painlessLocalizedMonthName(month: number, count: number, locale: string): string {
  const width = count === 3 ? "short" : count >= 5 ? "narrow" : "long";
  return new Intl.DateTimeFormat(locale, { month: width, timeZone: "UTC" }).format(new Date(Date.UTC(2024, month - 1, 1)));
}

function painlessLocalizedWeekdayName(dayOfWeek: number, count: number, locale: string): string {
  const width = count <= 3 ? "short" : count === 5 ? "narrow" : "long";
  return new Intl.DateTimeFormat(locale, { weekday: width, timeZone: "UTC" }).format(new Date(Date.UTC(2024, 0, dayOfWeek)));
}

function painlessFormatDateTimePattern(value: PainlessTemporalValue, pattern: string, locale: string): string {
  const state = painlessTemporalState(value);
  const fields = painlessTemporalPatternFields(state);
  const hasZonePattern = painlessDateTimePatternTokens(pattern).some((token) => "symbol" in token && ["V", "z", "O", "X", "x", "Z"].includes(token.symbol));
  if (hasZonePattern) throw scriptError("DateTimeException: zone pattern requires a zoned or offset date-time");
  const pad = (valueNumber: number, width: number): string => String(valueNumber).padStart(width, "0");
  return painlessDateTimePatternTokens(pattern).map((token) => {
    if ("literal" in token) return token.literal;
    const { symbol, count } = token;
    switch (symbol) {
      case "u": case "y": {
        if (fields.year === undefined) throw scriptError(`DateTimeException: pattern [${symbol}] requires a year`);
        const year = symbol === "y" && fields.year <= 0 ? 1 - fields.year : fields.year;
        if (count === 2) return pad(Math.abs(year) % 100, 2);
        return year < 0 ? `-${pad(Math.abs(year), count)}` : fields.year > 9999 ? `+${pad(year, count)}` : pad(year, count);
      }
      case "G": {
        if (fields.year === undefined) throw scriptError("DateTimeException: pattern [G] requires a year");
        const era = fields.year <= 0 ? "BC" : "AD";
        return count >= 4 ? (fields.year <= 0 ? "Before Christ" : "Anno Domini") : era;
      }
      case "M": case "L": {
        if (fields.month === undefined) throw scriptError(`DateTimeException: pattern [${symbol}] requires a month`);
        return count <= 2 ? (count === 2 ? pad(fields.month, 2) : String(fields.month)) : painlessLocalizedMonthName(fields.month, count, locale);
      }
      case "d": {
        if (fields.day === undefined) throw scriptError("DateTimeException: pattern [d] requires a day of month");
        return count === 2 ? pad(fields.day, 2) : String(fields.day);
      }
      case "D": {
        if (fields.epochDay === undefined) throw scriptError("DateTimeException: pattern [D] requires a date");
        const valueNumber = painlessDayOfYear(fields.epochDay);
        return pad(valueNumber, count);
      }
      case "E": {
        if (fields.epochDay === undefined) throw scriptError("DateTimeException: pattern [E] requires a date");
        return painlessLocalizedWeekdayName(painlessDayOfWeek(fields.epochDay), count, locale);
      }
      case "H": case "h": case "k": case "K": {
        if (fields.hour === undefined) throw scriptError(`DateTimeException: pattern [${symbol}] requires a time`);
        const hour = symbol === "h" ? (fields.hour % 12 || 12) : symbol === "k" ? (fields.hour || 24) : symbol === "K" ? fields.hour % 12 : fields.hour;
        return count === 2 ? pad(hour, 2) : String(hour);
      }
      case "m": case "s": {
        const component = symbol === "m" ? fields.minute : fields.second;
        if (component === undefined) throw scriptError(`DateTimeException: pattern [${symbol}] requires a time`);
        return count === 2 ? pad(component, 2) : String(component);
      }
      case "S": {
        if (fields.nano === undefined) throw scriptError("DateTimeException: pattern [S] requires a time");
        return pad(fields.nano, 9).slice(0, count);
      }
      case "n": {
        if (fields.nano === undefined) throw scriptError("DateTimeException: pattern [n] requires a time");
        return String(fields.nano);
      }
      case "N": {
        if (fields.nanoOfDay === undefined) throw scriptError("DateTimeException: pattern [N] requires a time");
        return String(fields.nanoOfDay);
      }
      case "a": {
        if (fields.hour === undefined) throw scriptError("DateTimeException: pattern [a] requires a time");
        return new Intl.DateTimeFormat(locale, { hour: "numeric", hour12: true, timeZone: "UTC" }).formatToParts(new Date(Date.UTC(2024, 0, 1, fields.hour))).find((part) => part.type === "dayPeriod")?.value ?? (fields.hour < 12 ? "AM" : "PM");
      }
      default: return "";
    }
  }).join("");
}

function painlessParseDateTimePattern(value: unknown, pattern: string, locale: string, expected: "localDate" | "localTime" | "localDateTime"): PainlessTemporalValue {
  const tokens = painlessDateTimePatternTokens(pattern);
  const captures: Array<{ token: Extract<PainlessDateTimePatternToken, { symbol: string }>; group: number }> = [];
  let group = 0;
  let regex = "^";
  for (const token of tokens) {
    if ("literal" in token) {
      regex += token.literal.replace(/[.*+?^${}()|[\]\\]/gu, "\\$&");
      continue;
    }
    const { symbol, count } = token;
    let part: string;
    if (["u", "y"].includes(symbol)) part = "[+-]?\\d{1,9}";
    else if (["M", "L"].includes(symbol) && count >= 3) part = "[\\p{L}.]+";
    else if (symbol === "G" || symbol === "E") part = "[\\p{L}.]+";
    else if (symbol === "a") part = "[\\p{L}.]+";
    else if (symbol === "N") part = "\\d{1,14}";
    else if (symbol === "S" || symbol === "n") part = "\\d{1,9}";
    else part = count === 2 ? "\\d{2}" : "\\d{1,2}";
    regex += `(${part})`;
    group += 1;
    captures.push({ token, group });
  }
  regex += "$";
  const match = new RegExp(regex, "u").exec(String(value));
  if (!match) throw scriptError(`DateTimeParseException: text [${String(value)}] does not match pattern [${pattern}]`);
  const values = { year: 0, month: 1, day: 1, hour: 0, minute: 0, second: 0, nano: 0, era: "AD", hasYear: false, hasMonth: false, hasDay: false, hasHour: false, hasMinute: false };
  for (const { token, group: groupIndex } of captures) {
    const text = match[groupIndex]!;
    const numeric = Number(text);
    switch (token.symbol) {
      case "u": values.year = token.count === 2 && !text.startsWith("-") ? 2000 + numeric : numeric; values.hasYear = true; break;
      case "y": values.year = token.count === 2 && !text.startsWith("-") ? 2000 + numeric : text.startsWith("-") ? 1 - Math.abs(numeric) : numeric; values.hasYear = true; break;
      case "G": if (/^(?:b|bc)/iu.test(text)) values.era = "BC"; break;
      case "M": case "L":
        values.month = token.count >= 3
          ? Array.from({ length: 12 }, (_, index) => painlessLocalizedMonthName(index + 1, token.count, locale).toLocaleLowerCase(locale)).indexOf(text.toLocaleLowerCase(locale)) + 1
          : numeric;
        values.hasMonth = true;
        break;
      case "d": values.day = numeric; values.hasDay = true; break;
      case "H": values.hour = numeric; values.hasHour = true; break;
      case "h": values.hour = numeric % 12; values.hasHour = true; break;
      case "k": values.hour = numeric % 24; values.hasHour = true; break;
      case "K": values.hour = numeric; values.hasHour = true; break;
      case "m": values.minute = numeric; values.hasMinute = true; break;
      case "s": values.second = numeric; break;
      case "S": values.nano = Number(text.padEnd(9, "0")); break;
      case "n": values.nano = numeric; break;
      case "N": {
        const nanoOfDay = BigInt(text);
        if (nanoOfDay < 0n || nanoOfDay >= NANOS_PER_DAY) throw scriptError(`DateTimeParseException: invalid nano of day [${text}]`);
        values.hour = Number(nanoOfDay / NANOS_PER_HOUR);
        values.minute = Number((nanoOfDay / NANOS_PER_MINUTE) % 60n);
        values.second = Number((nanoOfDay / NANOS_PER_SECOND) % 60n);
        values.nano = Number(nanoOfDay % NANOS_PER_SECOND);
        values.hasHour = true;
        values.hasMinute = true;
        break;
      }
      case "a": if (/^(?:p|pm)/iu.test(text)) values.hour = values.hour % 12 + 12; break;
      case "D": {
        if (!values.hasYear) throw scriptError("DateTimeParseException: day-of-year pattern requires a year");
        const max = painlessLeapYear(values.year) ? 366 : 365;
        if (numeric < 1 || numeric > max) throw scriptError(`DateTimeParseException: invalid day of year [${numeric}]`);
        const epochDay = painlessDaysFromCivil(values.year, 1, 1) + numeric - 1;
        const [year, month, day] = painlessCivilFromDays(epochDay);
        values.year = year; values.month = month; values.day = day; values.hasMonth = true; values.hasDay = true;
        break;
      }
    }
  }
  if (values.era === "BC" && values.year > 0) values.year = 1 - values.year;
  if (expected !== "localTime" && (!values.hasYear || !values.hasMonth || !values.hasDay)) throw scriptError("DateTimeParseException: pattern does not contain complete date fields");
  if (expected !== "localDate" && (!values.hasHour || !values.hasMinute)) throw scriptError("DateTimeParseException: pattern does not contain complete time fields");
  if (expected === "localDate") return painlessCreateLocalDate(values.year, values.month, values.day);
  const time = painlessCreateLocalTime(values.hour, values.minute, values.second, values.nano);
  const timeState = painlessTemporalState(time) as Extract<PainlessTemporalState, { kind: "localTime" }>;
  if (expected === "localTime") return time;
  return painlessCreateLocalDateTime(painlessDaysFromCivil(values.year, values.month, values.day), timeState.nanoOfDay);
}

function painlessJodaDateTimeFormatter(formatter: Extract<PainlessTemporalState, { kind: "formatter" }>): JodaDateTimeFormatter {
  if (!formatter.isoKind) return JodaDateTimeFormatter.ofPattern(formatter.pattern);
  switch (formatter.isoKind) {
    case "ISO_LOCAL_DATE": return JodaDateTimeFormatter.ISO_LOCAL_DATE;
    case "ISO_LOCAL_TIME": return JodaDateTimeFormatter.ISO_LOCAL_TIME;
    case "ISO_LOCAL_DATE_TIME": return JodaDateTimeFormatter.ISO_LOCAL_DATE_TIME;
    case "ISO_INSTANT": return JodaDateTimeFormatter.ISO_INSTANT;
    case "ISO_OFFSET_DATE_TIME": return JodaDateTimeFormatter.ISO_OFFSET_DATE_TIME;
    case "ISO_ZONED_DATE_TIME": return JodaDateTimeFormatter.ISO_ZONED_DATE_TIME;
    case "ISO_DATE": return JodaDateTimeFormatter.ISO_DATE;
    case "ISO_TIME": return JodaDateTimeFormatter.ISO_TIME;
    case "ISO_DATE_TIME": return JodaDateTimeFormatter.ISO_DATE_TIME;
    default: return JodaDateTimeFormatter.ofPattern(formatter.pattern);
  }
}

function painlessFormatStyle(value: unknown): PainlessFormatStyle {
  const style = String(value);
  if (style !== "FULL" && style !== "LONG" && style !== "MEDIUM" && style !== "SHORT") {
    throw scriptError(`IllegalArgumentException: invalid FormatStyle [${style}]`);
  }
  return style;
}

function painlessDateTimeFormatterFormat(value: PainlessTemporalValue, formatter: Extract<PainlessTemporalState, { kind: "formatter" }>): string {
  const valueState = painlessTemporalState(value);
  if (formatter.localizedKind) return painlessLocalizedDateTimeFormatterFormat(valueState, formatter);
  const jodaFormatter = (): JodaDateTimeFormatter => painlessJodaDateTimeFormatter(formatter);
  if (formatter.zoneId && (valueState.kind === "instant" || valueState.kind === "zonedDateTime" || valueState.kind === "offsetDateTime")) {
    const instant = valueState.kind === "instant" ? painlessJodaInstantFromNanoseconds(valueState.epochNanoseconds) : valueState.value.toInstant();
    const zoned = JodaZonedDateTime.ofInstant(instant, JodaZoneId.of(formatter.zoneId));
    return jodaFormatter().format(zoned);
  }
  if (valueState.kind === "instant") {
    if (!formatter.isoKind || formatter.isoKind === "ISO_INSTANT") return painlessInstantString(valueState.epochNanoseconds);
    throw scriptError(`DateTimeException: formatter [${formatter.isoKind}] cannot format an Instant without a zone`);
  }
  if (valueState.kind === "zonedDateTime" || valueState.kind === "offsetDateTime") {
    return jodaFormatter().format(valueState.value);
  }
  if (formatter.isoKind === "ISO_LOCAL_DATE" || formatter.isoKind === "ISO_DATE") {
    const state = valueState;
    if (state.kind === "localDate") return painlessFormatDate(state.epochDay);
    if (state.kind === "localDateTime") return painlessFormatDate(state.epochDay);
    throw scriptError(`DateTimeException: ${formatter.isoKind} requires a date`);
  }
  if (formatter.isoKind === "ISO_LOCAL_TIME" || formatter.isoKind === "ISO_TIME") {
    const state = valueState;
    if (state.kind === "localTime") return painlessFormatTime(state.nanoOfDay);
    if (state.kind === "localDateTime") return painlessFormatTime(state.nanoOfDay);
    if (state.kind === "offsetTime") return jodaFormatter().format(state.value);
    throw scriptError(`DateTimeException: ${formatter.isoKind} requires a time`);
  }
  if (formatter.isoKind === "ISO_LOCAL_DATE_TIME" || formatter.isoKind === "ISO_DATE_TIME") {
    const state = valueState;
    if (state.kind === "localDateTime") return painlessLocalDateTimeString(state);
    throw scriptError(`DateTimeException: ${formatter.isoKind} requires a date and time`);
  }
  return painlessFormatDateTimePattern(value, formatter.pattern, formatter.locale);
}

function painlessLocalizedWallClockDate(epochDay: number, nanoOfDay = 0n): Date {
  const [year, month, day] = painlessCivilFromDays(epochDay);
  const date = new Date(0);
  date.setUTCFullYear(year, month - 1, day);
  date.setUTCHours(
    Number(nanoOfDay / NANOS_PER_HOUR),
    Number((nanoOfDay / NANOS_PER_MINUTE) % 60n),
    Number((nanoOfDay / NANOS_PER_SECOND) % 60n),
    Number((nanoOfDay % NANOS_PER_SECOND) / 1_000_000n),
  );
  if (!Number.isFinite(date.getTime())) throw scriptError("DateTimeException: localized formatter value exceeds the supported range");
  return date;
}

function painlessLocalizedDateFromInstant(epochNanoseconds: bigint): Date {
  const milliseconds = Number(floorDivideBigInt(epochNanoseconds, NANOS_PER_MILLISECOND));
  const date = new Date(milliseconds);
  if (!Number.isFinite(date.getTime())) throw scriptError("DateTimeException: localized formatter value exceeds the supported range");
  return date;
}

function painlessLocalizedDateTimeFormatterFormat(
  value: PainlessTemporalState,
  formatter: Extract<PainlessTemporalState, { kind: "formatter" }>,
): string {
  const hasDate = ["localDate", "localDateTime", "zonedDateTime", "offsetDateTime", "instant"].includes(value.kind);
  const hasTime = ["localTime", "localDateTime", "zonedDateTime", "offsetDateTime", "offsetTime", "instant"].includes(value.kind);
  const needsDate = formatter.localizedKind === "date" || formatter.localizedKind === "dateTime";
  const needsTime = formatter.localizedKind === "time" || formatter.localizedKind === "dateTime";
  if (needsDate && !hasDate) throw scriptError("DateTimeException: localized formatter requires a date");
  if (needsTime && !hasTime) throw scriptError("DateTimeException: localized formatter requires a time");

  let timeZone = formatter.zoneId ?? "UTC";
  if (timeZone === "Z") timeZone = "UTC";
  let date: Date;
  if (value.kind === "instant") {
    if (!formatter.zoneId) throw scriptError("DateTimeException: localized formatter requires a zone for an Instant");
    date = painlessLocalizedDateFromInstant(value.epochNanoseconds);
  } else if (value.kind === "zonedDateTime") {
    const instant = painlessInstantNanosecondsFromJoda(value.value.toInstant());
    date = painlessLocalizedDateFromInstant(instant);
    if (!formatter.zoneId) timeZone = value.value.zone().id();
  } else if (value.kind === "offsetDateTime") {
    const instant = painlessInstantNanosecondsFromJoda(value.value.toInstant());
    date = painlessLocalizedDateFromInstant(instant);
    if (!formatter.zoneId) timeZone = value.value.offset().id();
    if (timeZone === "Z") timeZone = "UTC";
  } else if (value.kind === "offsetTime") {
    timeZone = formatter.zoneId ?? value.value.offset().id();
    if (timeZone === "Z") timeZone = "UTC";
    const wallClockDate = painlessLocalizedWallClockDate(0, BigInt(value.value.toLocalTime().toNanoOfDay()));
    const offsetSeconds = formatter.zoneId
      ? undefined
      : value.value.offset().totalSeconds();
    if (offsetSeconds === undefined) {
      const local = painlessJodaLocalDateTime(0, BigInt(value.value.toLocalTime().toNanoOfDay()));
      date = painlessLocalizedDateFromInstant(painlessInstantNanosecondsFromJoda(local.atZone(JodaZoneId.of(timeZone)).toInstant()));
    } else {
      date = new Date(wallClockDate.getTime() - offsetSeconds * 1000);
    }
  } else if ((value.kind === "localDateTime" || value.kind === "localTime") && formatter.zoneId && needsTime) {
    const epochDay = value.kind === "localDateTime" ? value.epochDay : 0;
    const nanoOfDay = value.nanoOfDay;
    const local = painlessJodaLocalDateTime(epochDay, nanoOfDay);
    date = painlessLocalizedDateFromInstant(painlessInstantNanosecondsFromJoda(local.atZone(JodaZoneId.of(timeZone)).toInstant()));
  } else if (value.kind === "localDate") {
    date = painlessLocalizedWallClockDate(value.epochDay);
  } else if (value.kind === "localDateTime") {
    date = painlessLocalizedWallClockDate(value.epochDay, value.nanoOfDay);
  } else if (value.kind === "localTime") {
    date = painlessLocalizedWallClockDate(0, value.nanoOfDay);
  } else {
    throw scriptError("DateTimeException: localized formatter cannot format this temporal value");
  }

  if (timeZone === "Z") timeZone = "UTC";
  const dateStyle = formatter.localizedDateStyle?.toLowerCase() as Intl.DateTimeFormatOptions["dateStyle"];
  const timeStyle = formatter.localizedTimeStyle?.toLowerCase() as Intl.DateTimeFormatOptions["timeStyle"];
  if ((dateStyle === "full" || dateStyle === "long" || timeStyle === "full" || timeStyle === "long")
    && needsTime && !formatter.zoneId && value.kind !== "zonedDateTime" && value.kind !== "offsetDateTime" && value.kind !== "offsetTime") {
    throw scriptError("DateTimeException: localized formatter requires a zone for FULL or LONG time styles");
  }
  const options: Intl.DateTimeFormatOptions = { timeZone };
  if (dateStyle) options.dateStyle = dateStyle;
  if (timeStyle) options.timeStyle = timeStyle;
  try {
    return new Intl.DateTimeFormat(formatter.locale, options).format(date);
  } catch (error) {
    if (error instanceof RangeError) throw scriptError(`DateTimeException: localized formatter could not resolve locale or zone [${formatter.locale}, ${timeZone}]`);
    throw error;
  }
}

function painlessParseWithFormatter(
  value: unknown,
  formatter: Extract<PainlessTemporalState, { kind: "formatter" }>,
  expected: "localDate" | "localTime" | "localDateTime",
): PainlessTemporalValue {
  if (formatter.isoKind === "ISO_LOCAL_DATE" && expected === "localDate") return createPainlessTemporal({ kind: "localDate", epochDay: painlessParseDate(value) });
  if (formatter.isoKind === "ISO_LOCAL_TIME" && expected === "localTime") return createPainlessTemporal({ kind: "localTime", nanoOfDay: painlessParseTime(value) });
  if (formatter.isoKind === "ISO_LOCAL_DATE_TIME" && expected === "localDateTime") {
    const text = String(value);
    const separator = text.indexOf("T");
    if (separator < 0) throw scriptError(`DateTimeParseException: invalid ISO local date-time [${text}]`);
    return painlessCreateLocalDateTime(painlessParseDate(text.slice(0, separator)), painlessParseTime(text.slice(separator + 1)));
  }
  return painlessParseDateTimePattern(value, formatter.pattern, formatter.locale, expected);
}

function painlessEpochNanoseconds(value: unknown): bigint | undefined {
  if (isPainlessTemporal(value)) {
    const state = painlessTemporalState(value);
    const instant = painlessTemporalInstantNanoseconds(state);
    if (instant !== undefined) return instant;
  }
  if (isPainlessDate(value)) return value.epochNanoseconds;
  if (value instanceof Date) return Number.isFinite(value.getTime()) ? BigInt(value.getTime()) * NANOS_PER_MILLISECOND : undefined;
  if (typeof value === "number") {
    if (!Number.isFinite(value) || !Number.isInteger(value)) return undefined;
    return BigInt(value) * NANOS_PER_MILLISECOND;
  }
  if (typeof value !== "string") return undefined;
  const text = value.trim();
  if (/^[+-]?\d+$/u.test(text)) {
    try {
      return BigInt(text) * NANOS_PER_MILLISECOND;
    } catch {
      return undefined;
    }
  }
  const fractionalSeconds = /\.(\d{1,9})(?=(?:Z|[+-]\d{2}:?\d{2})?$)/iu.exec(text)?.[1];
  const hasZone = /(?:Z|[+-]\d{2}:?\d{2})$/iu.test(text);
  const date = new Date(hasZone || !/[T ]/u.test(text) ? text : `${text}Z`);
  if (!Number.isFinite(date.getTime())) return undefined;
  let nanos = BigInt(date.getTime()) * NANOS_PER_MILLISECOND;
  if (fractionalSeconds) {
    const exactFraction = BigInt(fractionalSeconds.padEnd(9, "0"));
    const millisecondFraction = BigInt(fractionalSeconds.padEnd(3, "0").slice(0, 3)) * 1_000_000n;
    nanos += exactFraction - millisecondFraction;
  }
  return nanos;
}

function painlessDateFromEpochNanoseconds(epochNanoseconds: bigint, preserveNanoseconds: boolean): PainlessDateValue | undefined {
  const milliseconds = Number(floorDivideBigInt(epochNanoseconds, NANOS_PER_MILLISECOND));
  const value = new Date(milliseconds);
  if (!Number.isFinite(value.getTime())) return undefined;
  return { __painlessDate: true, value, epochNanoseconds, preserveNanoseconds };
}

function painlessDateFromDate(value: Date): PainlessDateValue {
  return {
    __painlessDate: true,
    value,
    epochNanoseconds: BigInt(value.getTime()) * NANOS_PER_MILLISECOND,
    preserveNanoseconds: false,
  };
}

function painlessDateToString(value: PainlessDateValue): string {
  if (!value.preserveNanoseconds) return value.value.toISOString();
  const iso = value.value.toISOString();
  const nanos = positiveRemainderBigInt(value.epochNanoseconds, NANOS_PER_SECOND);
  if (nanos === 0n) return `${iso.slice(0, 19)}Z`;
  let fraction = String(nanos).padStart(9, "0");
  if (nanos % 1_000_000n === 0n) fraction = fraction.slice(0, 3);
  else if (nanos % 1_000n === 0n) fraction = fraction.slice(0, 6);
  return `${iso.slice(0, 19)}.${fraction}Z`;
}

function asDate(value: unknown): Date | undefined {
  if (isPainlessDate(value)) return value.value;
  if (value instanceof Date) return value;
  if (typeof value === "bigint") {
    const date = new Date(Number(value));
    return Number.isSafeInteger(Number(value)) && Number.isFinite(date.getTime()) ? date : undefined;
  }
  if (typeof value === "number" || typeof value === "string") {
    const date = new Date(value);
    return Number.isFinite(date.getTime()) ? date : undefined;
  }
  return undefined;
}

function fieldValues(document: Record<string, unknown>, prefix = ""): Record<string, unknown[]> {
  const values: Record<string, unknown[]> = {};
  for (const [key, raw] of Object.entries(document)) {
    const path = prefix ? `${prefix}.${key}` : key;
    if (Array.isArray(raw)) {
      const scalars = raw.filter((entry) => !isRecord(entry) && !Array.isArray(entry));
      if (scalars.length > 0) values[path] = scalars;
      for (const entry of raw) if (isRecord(entry)) Object.assign(values, fieldValues(entry, path));
    } else if (isRecord(raw)) {
      Object.assign(values, fieldValues(raw, path));
    } else {
      values[path] = [raw];
    }
  }
  return values;
}

function wrapDate(value: unknown): unknown {
  const date = asDate(value);
  return date ? painlessDateFromDate(date) : value;
}

function wrapDateNanos(value: unknown): unknown {
  const epochNanoseconds = painlessEpochNanoseconds(value);
  return epochNanoseconds === undefined
    ? wrapDate(value)
    : painlessDateFromEpochNanoseconds(epochNanoseconds, true) ?? wrapDate(value);
}

class Interpreter {
  readonly #variables: Record<string, unknown>;
  readonly #docFields: Record<string, unknown[]>;
  readonly #resolveDocField: ExecutionOptions["resolveDocField"];
  readonly #context: PainlessRuntimeContext;
  readonly #fieldName: string | undefined;
  readonly #dateFields: Set<string>;
  readonly #dateNanosFields: Set<string>;
  readonly #rankVectorFields: Record<string, RankVectorFieldValues>;
  readonly #updateContext?: Record<string, unknown>;
  readonly #updateMetadata?: Record<string, unknown>;
  readonly #emitted: unknown[] = [];
  readonly #composite: Record<string, unknown[]> = {};
  #emittedChars = 0;
  #steps = 0;

  constructor(source: Record<string, unknown>, options: ExecutionOptions) {
    this.#context = options.context ?? "painless_test";
    this.#fieldName = options.fieldName;
    this.#resolveDocField = options.resolveDocField;
    this.#docFields = options.mappedDocValues === undefined
      ? {
          ...fieldValues(options.document ?? source),
          ...(options.geoShapeFields ?? {}),
          ...(options.geoPointFields ?? {}),
        }
      : {
          ...options.mappedDocValues,
          ...(options.geoShapeFields ?? {}),
          ...(options.geoPointFields ?? {}),
        };
    this.#rankVectorFields = options.rankVectorFields ?? {};
    this.#dateFields = new Set(options.dateFields ?? []);
    this.#dateNanosFields = new Set(options.dateNanosFields ?? []);
    const params = { ...(options.params ?? {}) };
    if (options.source) params._source = options.source;
    const doc = Object.fromEntries(Object.entries(this.#docFields).map(([name, values]) => [name, this.#docFieldValue(name, values)]));
    this.#variables = { params };
    if (options.aggregationValue !== undefined) this.#variables._value = options.aggregationValue;
    if (this.#context === "update") {
      const metadata = options.updateMetadata ?? { index: "", id: "", version: 0 };
      const updateContext: Record<string, unknown> = {
        _index: metadata.index,
        _id: metadata.id,
        _version: metadata.version,
        _now: metadata.now ?? Date.now(),
        _source: options.document ?? source,
        op: metadata.op ?? "index",
      };
      if (metadata.routing !== undefined) updateContext._routing = metadata.routing;
      this.#updateContext = updateContext;
      this.#updateMetadata = Object.fromEntries(Object.entries(updateContext).filter(([key]) => key !== "_source" && key !== "op"));
      Object.assign(this.#variables, { ctx: updateContext });
    } else if (this.#context === "ingest") Object.assign(this.#variables, { ctx: options.document ?? source });
    else if (this.#context !== "painless_test" && this.#context !== "bucket_script" && this.#context !== "bucket_selector") {
      Object.assign(this.#variables, { doc, _source: options.document ?? source });
    }
    if (this.#context === "filter" || this.#context === "score" || this.#context === "aggs") {
      Object.assign(this.#variables, { _score: options.score ?? 1, score: options.score ?? 1 });
    }
  }

  run(program: Statement): unknown {
    let result: unknown;
    try {
      result = this.#execute(program);
    } catch (error) {
      if (error instanceof ReturnFlow) return this.#finish(error.value);
      throw error;
    }
    return this.#finish(result);
  }

  #finish(value: unknown): unknown {
    if (this.#context === "painless_test") return javaString(value);
    if (this.#context === "terms_set" || this.#context === "ingest") return value;
    if (this.#context === "bucket_script") {
      if (value === undefined || value === null) return null;
      if (typeof value !== "number") throw scriptError(`bucket_script context scripts must return a number, found [${typeof value}]`);
      return value;
    }
    if (this.#context === "bucket_selector") {
      if (typeof value !== "boolean") throw scriptError(`bucket_selector context scripts must return a boolean, found [${typeof value}]`);
      return value;
    }
    if (this.#context === "aggs") return value === undefined ? undefined : serializeValue(value);
    if (this.#context === "update") {
      const updateContext = this.#updateContext;
      if (!updateContext || !this.#updateMetadata) throw scriptError("update context is not available");
      for (const key of Object.keys(updateContext)) {
        if (!Object.hasOwn(this.#updateMetadata, key) && key !== "_source" && key !== "op") {
          throw scriptError(`update context field [${key}] is not available`);
        }
      }
      for (const [key, originalValue] of Object.entries(this.#updateMetadata)) {
        if (!Object.is(updateContext[key], originalValue)) throw scriptError(`update context field [${key}] is read-only`);
      }
      if (!isRecord(updateContext._source)) throw scriptError("update context [ctx._source] must be an object");
      if (typeof updateContext.op !== "string" || !["index", "create", "delete", "noop"].includes(updateContext.op)) {
        throw scriptError(`update context operation [${String(updateContext.op)}] is not supported`);
      }
      return { source: serializeValue(updateContext._source), op: updateContext.op };
    }
    if (this.#context === "filter") {
      if (typeof value !== "boolean") throw scriptError(`filter context script must return a boolean, found [${value === undefined ? "void" : typeof value}]`);
      return value;
    }
    if (this.#context === "score") {
      const score = Number(value);
      if (!Number.isFinite(score) || score < 0) throw scriptError(`score context script must return a finite non-negative number, found [${String(value)}]`);
      return score;
    }
    if (this.#context === "composite_field") {
      if (Object.keys(this.#composite).length > 0) return Object.fromEntries(Object.entries(this.#composite).map(([key, items]) => [key, cloneValues(items)]));
      if (isRecord(value)) return value;
      throw scriptError("composite_field context scripts must emit key/value pairs or return an object");
    }
    if (this.#emitted.length === 0 && value !== undefined) this.#emitted.push(value);
    const emitted = this.#emitted.map((entry) => this.#coerceFieldValue(entry));
    if (this.#context === "geo_point_field") return emitted.map((entry) => ({ type: "Point", coordinates: entry }));
    if (["double_field", "long_field", "date_field", "keyword_field", "ip_field"].includes(this.#context)) {
      return emitted.sort((left, right) => String(left).localeCompare(String(right), undefined, { numeric: true }));
    }
    return emitted;
  }

  #coerceFieldValue(value: unknown): unknown {
    if (value === null || value === undefined) throw scriptError("runtime field scripts cannot emit null values");
    if (this.#context === "boolean_field") {
      if (typeof value === "boolean") return value;
      if (value === "true" || value === "false") return value === "true";
      throw scriptError("boolean_field context scripts must emit booleans");
    }
    if (this.#context === "long_field") {
      if (typeof value === "bigint") {
        if (value < LONG_MIN_VALUE || value > LONG_MAX_VALUE) {
          throw scriptError(`long_field context scripts must emit long values, found [${String(value)}]`);
        }
        return value;
      }
      const number = Number(value);
      if (!Number.isSafeInteger(number)) throw scriptError(`long_field context scripts must emit long values, found [${String(value)}]`);
      return number;
    }
    if (this.#context === "double_field") {
      const number = Number(value);
      if (!Number.isFinite(number)) throw scriptError(`double_field context scripts must emit finite numbers, found [${String(value)}]`);
      return number;
    }
    if (this.#context === "date_field") {
      const date = asDate(value);
      if (!date) throw scriptError(`date_field context scripts must emit date or epoch values, found [${String(value)}]`);
      return date.toISOString();
    }
    if (this.#context === "keyword_field") {
      if (typeof value !== "string") throw scriptError(`keyword_field context scripts must emit strings, found [${typeof value}]`);
      return value;
    }
    if (this.#context === "ip_field") {
      if (typeof value !== "string" || isIP(value) === 0) throw scriptError(`ip_field context scripts must emit valid IP addresses, found [${String(value)}]`);
      return value;
    }
    if (this.#context === "geo_point_field") {
      if (Array.isArray(value) && value.length === 2) {
        const latitude = Number(value[0]);
        const longitude = Number(value[1]);
        if (Number.isFinite(latitude) && Number.isFinite(longitude) && Math.abs(latitude) <= 90 && Math.abs(longitude) <= 180) return [longitude, latitude];
      }
      throw scriptError("geo_point_field context scripts must emit a latitude and longitude pair");
    }
    if (this.#context === "geometry_field") {
      try {
        parseGeoShape(value);
      } catch (error) {
        throw scriptError(`geometry_field context scripts must emit valid geo_shape values${error instanceof Error ? `, ${error.message}` : ""}`);
      }
      return serializeValue(value);
    }
    return serializeValue(value);
  }

  #execute(statement: Statement): unknown {
    this.#tick();
    switch (statement.kind) {
      case "block": {
        let value: unknown;
        for (const item of statement.statements) value = this.#execute(item);
        return value;
      }
      case "expression": return this.#evaluate(statement.expression);
      case "declaration": this.#variables[statement.name] = statement.initializer ? this.#evaluate(statement.initializer) : null; return this.#variables[statement.name];
      case "return": throw new ReturnFlow(statement.expression ? this.#evaluate(statement.expression) : undefined);
      case "if": return truthy(this.#evaluate(statement.condition)) ? this.#execute(statement.whenTrue) : statement.whenFalse ? this.#execute(statement.whenFalse) : undefined;
      case "while": {
        let value: unknown;
        let stopped = false;
        const runBody = (): void => {
          try { value = this.#execute(statement.body); }
          catch (error) {
            if (error instanceof ContinueFlow) return;
            if (error instanceof BreakFlow) { stopped = true; return; }
            throw error;
          }
        };
        if (statement.doFirst) {
          do { runBody(); this.#tick(); } while (!stopped && truthy(this.#evaluate(statement.condition)));
        } else {
          while (!stopped && truthy(this.#evaluate(statement.condition))) { runBody(); this.#tick(); }
        }
        return value;
      }
      case "for": {
        if (statement.initializer) this.#execute(statement.initializer);
        let value: unknown;
        while (!statement.condition || truthy(this.#evaluate(statement.condition))) {
          try { value = this.#execute(statement.body); }
          catch (error) {
            if (error instanceof BreakFlow) break;
            if (!(error instanceof ContinueFlow)) throw error;
          }
          if (statement.update) this.#evaluate(statement.update);
          this.#tick();
        }
        return value;
      }
      case "for_in": {
        const iterable = this.#evaluate(statement.iterable);
        if (isPainlessBitSet(iterable)) throw scriptError("BitSet values are not iterable");
        if (isPainlessComparator(iterable)) throw scriptError("Comparator values are not iterable");
        if (isPainlessTemporal(iterable)) throw scriptError("java.time values are not iterable");
        if (isPainlessRandom(iterable)) throw scriptError("Random values are not iterable");
        if (isPainlessStream(iterable)) throw scriptError("streams are not iterable");
        if (isPainlessOptional(iterable)) throw scriptError("Optional values are not iterable");
        const entries = isPainlessLifoQueue(iterable)
          ? [...painlessArrayDequeItems(painlessLifoQueueDeque(iterable))]
          : isPainlessArrayDeque(iterable) ? [...painlessArrayDequeItems(iterable)]
          : isPainlessListView(iterable)
          ? painlessListSnapshot(iterable)
          : isPainlessSetView(iterable) ? painlessSetItems(iterable)
            : iterable instanceof Set ? [...iterable]
              : isPainlessMapView(iterable) ? painlessMapEntries(iterable)
                : iterable instanceof Map ? [...iterable.entries()]
            : Array.isArray(iterable) || typeof iterable === "string" ? [...iterable]
              : isRecord(iterable) ? Object.entries(iterable) : [];
        let value: unknown;
        for (const entry of entries) {
          this.#variables[statement.name] = entry;
          try { value = this.#execute(statement.body); }
          catch (error) {
            if (error instanceof BreakFlow) break;
            if (!(error instanceof ContinueFlow)) throw error;
          }
          this.#tick();
        }
        return value;
      }
      case "break": throw new BreakFlow();
      case "continue": throw new ContinueFlow();
    }
  }

  #evaluate(expression: Expression): unknown {
    this.#tick();
    switch (expression.kind) {
      case "literal": return expression.value;
      case "name": return this.#resolveName(expression.name);
      case "member": return this.#getProperty(this.#evaluate(expression.target), expression.property);
      case "index": return this.#getIndex(this.#evaluate(expression.target), this.#evaluate(expression.index));
      case "lambda": return {
        __painlessLambda: true,
        parameters: expression.parameters,
        ...(expression.expression ? { expression: expression.expression } : {}),
        ...(expression.body ? { body: expression.body } : {}),
      };
      case "method_reference": return {
        __painlessMethodReference: true,
        receiver: this.#evaluate(expression.target),
        method: expression.method,
      };
      case "call": {
        const args = expression.args.map((argument) => this.#evaluate(argument));
        return this.#call(expression.target, args);
      }
      case "new": {
        const args = expression.args.map((argument) => this.#evaluate(argument));
        if (expression.initializer) return expression.initializer.map((item) => this.#evaluate(item));
        return this.#construct(expression.className, args);
      }
      case "unary": {
        if (["++", "--"].includes(expression.operator)) return this.#update(expression.operand, expression.operator === "++" ? 1 : -1, expression.prefix);
        const value = this.#evaluate(expression.operand);
        if (expression.operator.startsWith("cast:")) return this.#convertType(expression.operator.slice(5), value);
        if (expression.operator === "!") return !truthy(value);
        if (expression.operator === "~") return typeof value === "bigint" ? BigInt.asIntN(64, ~value) : ~Number(value);
        if (typeof value === "bigint" && expression.operator === "+") return value;
        if (typeof value === "bigint" && expression.operator === "-") return BigInt.asIntN(64, -value);
        if (expression.operator === "+") return Number(value);
        if (expression.operator === "-") return -Number(value);
        throw scriptError(`unsupported unary operator [${expression.operator}]`);
      }
      case "binary": {
        const left = this.#evaluate(expression.left);
        if (expression.operator === "&&") return truthy(left) && truthy(this.#evaluate(expression.right));
        if (expression.operator === "||") return truthy(left) || truthy(this.#evaluate(expression.right));
        const right = this.#evaluate(expression.right);
        return this.#binary(expression.operator, left, right);
      }
      case "conditional": return truthy(this.#evaluate(expression.condition)) ? this.#evaluate(expression.whenTrue) : this.#evaluate(expression.whenFalse);
      case "assignment": {
        const value = this.#evaluate(expression.value);
        const previous = this.#readReference(expression.target);
        const next = expression.operator === "=" ? value : this.#binary(expression.operator.slice(0, -1), previous, value);
        this.#writeReference(expression.target, next);
        return next;
      }
    }
  }

  #resolveName(name: string): unknown {
    if (Object.hasOwn(this.#variables, name)) return this.#variables[name];
    if (name === "Math" || name === "StrictMath") return { __painlessMath: true };
    if (name === "Locale") return { __painlessLocaleClass: true };
    if (name === "TextStyle") return { __painlessTextStyleClass: true };
    if (name === "Double" || name === "Integer" || name === "Long" || name === "String") return { __painlessWrapper: name };
    if (["ArrayList", "LinkedList", "List", "Vector", "ArrayDeque", "BitSet", "Comparator", "HashMap", "LinkedHashMap", "TreeMap", "Map", "HashSet", "TreeSet", "LinkedHashSet", "Set", "Arrays", "Base64", "Random", "Collections", "Collectors", "Collector", "Stream", "IntStream", "LongStream", "DoubleStream", "Optional", "OptionalInt", "OptionalLong", "OptionalDouble", "Spliterator", "IntSummaryStatistics", "LongSummaryStatistics", "DoubleSummaryStatistics", "Clock", "Instant", "LocalDate", "LocalDateTime", "LocalTime", "Duration", "Period", "Year", "YearMonth", "MonthDay", "Month", "DayOfWeek", "ChronoUnit", "ChronoField", "DateTimeFormatter", "FormatStyle", "ZonedDateTime", "OffsetDateTime", "OffsetTime", "ZoneId", "ZoneOffset", "ZoneRules", "ZoneRulesProvider", "ZoneOffsetTransition", "ZoneOffsetTransitionRule", "ZoneOffsetTransitionRule.TimeDefinition"].includes(name)) {
      return { __painlessClass: name };
    }
    throw scriptError(`variable [${name}] is not defined`);
  }

  #docFieldValue(name: string, values: unknown[], dateField = this.#dateFields.has(name), dateNanosField = this.#dateNanosFields.has(name)): DocFieldValue {
    return {
      __painlessDocField: true,
      values: values.map((value) => !dateField ? value : dateNanosField ? wrapDateNanos(value) : wrapDate(value)),
    };
  }

  #resolvedDocField(name: string): DocFieldValue | undefined {
    const resolved = this.#resolveDocField?.(name);
    return resolved === undefined
      ? undefined
      : this.#docFieldValue(name, resolved.values, resolved.dateField, resolved.dateNanosField);
  }

  #getProperty(target: unknown, property: string): unknown {
    if (target === null || target === undefined) throw scriptError(`cannot read property [${property}] from [${target}]`);
    if (target === this.#variables.doc && isRecord(target) && property !== "size" && property !== "empty") {
      if (Object.hasOwn(target, property)) return target[property];
      return this.#resolvedDocField(property);
    }
    if (isPainlessTemporal(target)) return undefined;
    if (isPainlessArrayDeque(target)) {
      if (property === "size") return painlessArrayDequeItems(target).length;
      if (property === "empty") return painlessArrayDequeItems(target).length === 0;
      return undefined;
    }
    if (isPainlessLifoQueue(target)) {
      const values = painlessArrayDequeItems(painlessLifoQueueDeque(target));
      if (property === "size") return values.length;
      if (property === "empty") return values.length === 0;
      return undefined;
    }
    if (isPainlessIterator(target) || isPainlessBitSet(target) || isPainlessLifoQueue(target) || isPainlessComparator(target) || isPainlessTemporal(target) || isPainlessRandom(target) || isPainlessStream(target) || isPainlessOptional(target)
      || isPainlessException(target) || isPainlessBase64(target)
      || isPainlessCollector(target) || isPainlessCollectorFunction(target) || isPainlessCollectorAccumulator(target)
      || isPainlessStreamBuilder(target) || isPainlessSpliterator(target)
      || isPainlessSummaryStatistics(target)) return undefined;
    if (isDocField(target)) {
      if (property === "value") {
        if (target.values.length === 0) throw scriptError("A document doesn't have a value for a field!");
        return target.values[0];
      }
      if (property === "values") return target.values;
      if (property === "size") return target.values.length;
      if (property === "empty") return target.values.length === 0;
    }
    if (isPainlessGeoPoint(target)) {
      if (property === "lat") return target.lat;
      if (property === "lon") return target.lon;
    }
    if (isPainlessDate(target)) {
      const date = target.value;
      if (property === "nano") return Number(positiveRemainderBigInt(target.epochNanoseconds, NANOS_PER_SECOND));
      if (property === "year") return date.getUTCFullYear();
      if (property === "monthValue") return date.getUTCMonth() + 1;
      if (property === "dayOfMonth") return date.getUTCDate();
      if (property === "dayOfWeek") return date.getUTCDay() || 7;
      if (property === "millis") return date.getTime();
      if (property === "dayOfWeekEnum") return { __painlessDayOfWeek: true, value: date.getUTCDay() || 7 };
    }
    if (isRecord(target) && target.__painlessMath === true) {
      if (property === "PI") return Math.PI;
      if (property === "E") return Math.E;
      return { __painlessMathMethod: property };
    }
    if (isRecord(target) && target.__painlessLocaleClass === true) {
      const localeTags: Record<string, string> = {
        ENGLISH: "en",
        ROOT: "und",
        US: "en-US",
        UK: "en-GB",
        CANADA: "en-CA",
        CANADA_FRENCH: "fr-CA",
        FRENCH: "fr",
        FRANCE: "fr-FR",
        GERMAN: "de",
        GERMANY: "de-DE",
        ITALIAN: "it",
        ITALY: "it-IT",
        JAPANESE: "ja",
        JAPAN: "ja-JP",
        KOREAN: "ko",
        KOREA: "ko-KR",
        CHINESE: "zh",
        CHINA: "zh-CN",
        PRC: "zh-CN",
        TAIWAN: "zh-TW",
        SIMPLIFIED_CHINESE: "zh-CN",
        TRADITIONAL_CHINESE: "zh-TW",
      };
      if (localeTags[property]) return { __painlessLocale: true, locale: localeTags[property] };
    }
    if (isRecord(target) && target.__painlessClass === "Collections") {
      if (property === "EMPTY_LIST") return painlessReadOnlyList([]);
      if (property === "EMPTY_SET") {
        const empty = new Set<unknown>();
        painlessReadOnlyCollections.add(empty);
        return empty;
      }
      if (property === "EMPTY_MAP") {
        const empty = new Map<unknown, unknown>();
        painlessReadOnlyCollections.add(empty);
        return empty;
      }
    }
    if (isRecord(target) && target.__painlessClass === "Spliterator") {
      const constants: Record<string, number> = {
        CONCURRENT: SPLITERATOR_CONCURRENT,
        DISTINCT: SPLITERATOR_DISTINCT,
        IMMUTABLE: SPLITERATOR_IMMUTABLE,
        NONNULL: SPLITERATOR_NONNULL,
        ORDERED: SPLITERATOR_ORDERED,
        SIZED: SPLITERATOR_SIZED,
        SORTED: SPLITERATOR_SORTED,
        SUBSIZED: SPLITERATOR_SUBSIZED,
      };
      if (Object.hasOwn(constants, property)) return constants[property];
    }
    if (isRecord(target) && typeof target.__painlessClass === "string") {
      const temporalProperty = this.#temporalStaticProperty(target.__painlessClass, property);
      if (temporalProperty !== undefined) return temporalProperty;
    }
    if (isRecord(target) && target.__painlessClass === "Collector" && property === "Characteristics") {
      return { __painlessClass: "Collector.Characteristics" };
    }
    if (isRecord(target) && target.__painlessClass === "Collector.Characteristics"
      && (COLLECTOR_CHARACTERISTICS as readonly string[]).includes(property)) return property;
    if (isRecord(target) && target.__painlessTextStyleClass === true && ["FULL", "SHORT", "NARROW"].includes(property)) return property;
    if (isRecord(target) && target.__painlessWrapper) return { __painlessWrapperMethod: target.__painlessWrapper, method: property };
    if (isPainlessListView(target)) {
      if (property === "length" || property === "size") return painlessListSize(target);
      if (property === "empty") return painlessListSize(target) === 0;
      return undefined;
    }
    if (Array.isArray(target) && property === "length") return target.length;
    if (typeof target === "string" && property === "length") return target.length;
    if (target instanceof Map && property === "size") return target.size;
    if (target instanceof Set && property === "size") return target.size;
    if (target instanceof Map && property === "empty") return target.size === 0;
    if (target instanceof Set && property === "empty") return target.size === 0;
    if (isPainlessMapView(target)) {
      if (property === "size") return painlessMapSize(target);
      if (property === "empty") return painlessMapSize(target) === 0;
      const source = painlessMapSource(target);
      return source instanceof Map ? painlessMapGet(target, property) : source[property];
    }
    if (isPainlessSetView(target)) {
      if (property === "size") return painlessSetItems(target).length;
      if (property === "empty") return painlessSetItems(target).length === 0;
      return undefined;
    }
    if (isRecord(target) && property === "empty") return Object.keys(target).length === 0;
    if (isRecord(target) && property === "size") return Object.keys(target).length;
    if (isRecord(target) && Object.hasOwn(target, property)) return target[property];
    if (typeof target === "string" && property === "class") return "java.lang.String";
    return undefined;
  }

  #getIndex(target: unknown, index: unknown): unknown {
    if (target === null || target === undefined) throw scriptError(`cannot index [${target}]`);
    if (isPainlessArrayDeque(target) || isPainlessBitSet(target) || isPainlessLifoQueue(target) || isPainlessComparator(target) || isPainlessTemporal(target) || isPainlessRandom(target) || isPainlessStream(target) || isPainlessOptional(target) || isPainlessException(target)
      || isPainlessBase64(target)
      || isPainlessCollector(target) || isPainlessCollectorFunction(target) || isPainlessCollectorAccumulator(target)
      || isPainlessStreamBuilder(target) || isPainlessSpliterator(target)
      || isPainlessSummaryStatistics(target)) return undefined;
    if (isDocField(target)) return target.values[Number(index)];
    if (isPainlessListView(target)) return painlessListGet(target, Number(index));
    if (target instanceof Map || isPainlessMapView(target)) return painlessMapGet(target, index);
    if (target instanceof Set || isPainlessSetView(target)) return painlessSetItems(target)[Number(index)];
    if (Array.isArray(target) || typeof target === "string") return target[Number(index)];
    if (isRecord(target)) {
      const key = String(index);
      if (Object.hasOwn(target, key)) return target[key];
      return target === this.#variables.doc ? this.#resolvedDocField(key) : undefined;
    }
    throw scriptError(`value of type [${typeof target}] does not support indexing`);
  }

  #call(targetExpression: Expression, args: unknown[]): unknown {
    if (targetExpression.kind === "name") {
      const name = targetExpression.name;
      if (Object.hasOwn(this.#variables, name)) {
        const callable = this.#variables[name];
        if (isRecord(callable) && (callable.__painlessLambda === true || callable.__painlessMethodReference === true)) {
          return this.#invokeCallback(callable, args);
        }
      }
      if (name === "__array") return args;
      if (name === "emit") return this.#emit(args);
      if (name === "maxSimDotProduct" || name === "maxSimInvHamming") {
        if (this.#context !== "score") throw scriptError(`${name} is only available in [score] context`);
        if (args.length !== 2) throw scriptError(`${name} requires a query vector and a field name`);
        if (typeof args[1] !== "string") throw scriptError(`${name} field name must be a string`);
        return name === "maxSimDotProduct"
          ? this.#maxSimDotProduct(args[0], args[1])
          : this.#maxSimInvHamming(args[0], args[1]);
      }
      if (["String", "Integer", "Long", "Double", "Boolean"].includes(name)) return this.#convertType(name, args[0]);
      throw scriptError(`function [${name}] is not available in this context`);
    }
    if (targetExpression.kind === "method_reference") {
      return this.#invokeMethodReference(this.#evaluate(targetExpression.target), targetExpression.method, args);
    }
    if (targetExpression.kind !== "member") throw scriptError("only allowlisted Painless methods can be called");
    const receiver = this.#evaluate(targetExpression.target);
    return this.#callMember(receiver, targetExpression.property, args);
  }

  #callMember(receiver: unknown, method: string, args: unknown[]): unknown {
    if (isPainlessIterator(receiver)) return this.#iteratorMethod(receiver, method, args);
    if (isPainlessTemporal(receiver)) return this.#temporalMethod(receiver, method, args);
    if (isPainlessArrayDeque(receiver)) return this.#arrayDequeMethod(receiver, method, args);
    if (isPainlessBitSet(receiver)) return this.#bitSetMethod(receiver, method, args);
    if (isPainlessLifoQueue(receiver)) return this.#lifoQueueMethod(receiver, method, args);
    if (isPainlessComparator(receiver)) return this.#comparatorMethod(receiver, method, args);
    if (isPainlessRandom(receiver)) return this.#randomMethod(receiver, method, args);
    if (isPainlessStream(receiver)) return this.#streamMethod(receiver, method, args);
    if (isPainlessOptional(receiver)) return this.#optionalMethod(receiver, method, args);
    if (isPainlessException(receiver)) return this.#exceptionMethod(receiver, method, args);
    if (isPainlessBase64(receiver)) return this.#base64Method(receiver, method, args);
    if (isPainlessCollector(receiver)) return this.#collectorInstanceMethod(receiver, method, args);
    if (isPainlessCollectorFunction(receiver)) return this.#collectorFunctionMethod(receiver, method, args);
    if (isPainlessStreamBuilder(receiver)) return this.#streamBuilderMethod(receiver, method, args);
    if (isPainlessSpliterator(receiver)) return this.#spliteratorMethod(receiver, method, args);
    if (isPainlessSummaryStatistics(receiver)) return this.#summaryStatisticsMethod(receiver, method, args);
    if (isRecord(receiver) && receiver.__painlessMath === true) return this.#math(method, args);
    if (isRecord(receiver) && receiver.__painlessWrapper) return this.#wrapper(receiver.__painlessWrapper, method, args);
    if (isRecord(receiver) && (receiver.__painlessLambda === true || receiver.__painlessMethodReference === true)) {
      const arity = this.#functionalInterfaceArity(receiver, method);
      if (arity !== undefined) {
        if (args.length !== arity) throw scriptError(`functional method [${method}] requires ${arity} argument${arity === 1 ? "" : "s"}`);
        return this.#invokeCallback(receiver, args);
      }
    }
    if (isRecord(receiver) && receiver.__painlessClass) {
      if (method === "new") return this.#construct(String(receiver.__painlessClass), args);
      if (receiver.__painlessClass === "Collector.Characteristics") return this.#collectorCharacteristicsMethod(method, args);
      if (receiver.__painlessClass === "Collections") return this.#collectionsMethod(method, args);
      if (receiver.__painlessClass === "Comparator") return this.#comparatorStaticMethod(method, args);
      if (["LocalDate", "LocalDateTime", "LocalTime", "Duration", "Period", "Year", "YearMonth", "MonthDay", "Month", "DayOfWeek", "ChronoUnit", "DateTimeFormatter", "FormatStyle", "Clock", "Instant", "ZonedDateTime", "OffsetDateTime", "OffsetTime", "ZoneId", "ZoneOffset", "ZoneRules", "ZoneRulesProvider", "ZoneOffsetTransition", "ZoneOffsetTransitionRule", "ZoneOffsetTransitionRule.TimeDefinition"].includes(String(receiver.__painlessClass))) {
        return this.#temporalStaticMethod(String(receiver.__painlessClass), method, args);
      }
      if (receiver.__painlessClass === "Arrays") return this.#arraysMethod(method, args);
      if (receiver.__painlessClass === "Base64") return this.#base64StaticMethod(method, args);
      if (receiver.__painlessClass === "BitSet") return this.#bitSetStaticMethod(method, args);
      if (["Optional", "OptionalInt", "OptionalLong", "OptionalDouble"].includes(String(receiver.__painlessClass))) {
        return this.#optionalStaticMethod(String(receiver.__painlessClass), method, args);
      }
      if (receiver.__painlessClass === "Collectors" || receiver.__painlessClass === "Collector") {
        return this.#collectorStaticMethod(String(receiver.__painlessClass), method, args);
      }
      if (["Stream", "IntStream", "LongStream", "DoubleStream"].includes(String(receiver.__painlessClass))) {
        return this.#streamStaticMethod(String(receiver.__painlessClass), method, args);
      }
      throw scriptError(`class method [${method}] is not available on [${String(receiver.__painlessClass)}]`);
    }
    if (isRecord(receiver) && receiver.__painlessMathMethod) return this.#math(String(receiver.__painlessMathMethod), args);
    if (isPainlessDate(receiver)) return this.#dateMethod(receiver, method, args);
    if (isRecord(receiver) && receiver.__painlessDayOfWeek === true) return this.#dayOfWeekMethod(receiver, method, args);
    if (isDocField(receiver)) {
      if (method === "getBoundingBox") {
        const bounds = receiver.values.flatMap((value) => {
          try {
            const parsed = geoShapeBounds(parseGeoShape(value));
            return parsed ? [parsed] : [];
          } catch {
            return [];
          }
        });
        if (bounds.length === 0) return undefined;
        return {
          __painlessGeoBoundingBox: true,
          minLon: Math.min(...bounds.map((bound) => bound.minLon)),
          maxLon: Math.max(...bounds.map((bound) => bound.maxLon)),
          minLat: Math.min(...bounds.map((bound) => bound.minLat)),
          maxLat: Math.max(...bounds.map((bound) => bound.maxLat)),
        };
      }
      if (method === "size") return receiver.values.length;
      if (method === "empty") return receiver.values.length === 0;
      if (method === "get") return receiver.values[Number(args[0])];
    }
    if (isRecord(receiver) && receiver.__painlessGeoBoundingBox === true) {
      if (method === "topLeft") return { __painlessGeoPoint: true, lon: receiver.maxLon, lat: receiver.maxLat };
      if (method === "bottomRight") return { __painlessGeoPoint: true, lon: receiver.minLon, lat: receiver.minLat };
    }
    if (isRecord(receiver) && receiver.__painlessGeoPoint === true) {
      if (method === "getLon") return receiver.lon;
      if (method === "getLat") return receiver.lat;
    }
    if (isPainlessListView(receiver)) return this.#arrayMethod(receiver, method, args);
    if (typeof receiver === "string") return this.#stringMethod(receiver, method, args);
    if (Array.isArray(receiver)) return this.#arrayMethod(receiver, method, args);
    if (receiver instanceof Map || isPainlessMapView(receiver)) return this.#mapMethod(receiver, method, args);
    if (receiver instanceof Set || isPainlessSetView(receiver)) return this.#setMethod(receiver, method, args);
    if (isRecord(receiver)) return this.#objectMethod(receiver, method, args);
    if (receiver instanceof Date) return this.#dateMethod(painlessDateFromDate(receiver), method, args);
    throw scriptError(`method [${method}] is not available on [${typeof receiver}]`);
  }

  #invokeCallback(callback: Record<string, unknown>, args: unknown[]): unknown {
    if (callback.__painlessMethodReference === true) {
      return this.#invokeMethodReference(callback.receiver, String(callback.method), args);
    }
    if (callback.__painlessLambda !== true || !Array.isArray(callback.parameters)) {
      throw scriptError("collection callback must be a lambda or method reference");
    }
    const previousVariables = { ...this.#variables };
    try {
      for (const [index, name] of callback.parameters.entries()) this.#variables[name] = args[index];
      if (callback.expression && typeof callback.expression === "object") return this.#evaluate(callback.expression as Expression);
      if (callback.body && typeof callback.body === "object") {
        try { return this.#execute(callback.body as Statement); }
        catch (error) { if (error instanceof ReturnFlow) return error.value; throw error; }
      }
      return undefined;
    } finally {
      for (const key of Object.keys(this.#variables)) delete this.#variables[key];
      Object.assign(this.#variables, previousVariables);
    }
  }

  #invokeMethodReference(receiver: unknown, method: string, args: unknown[]): unknown {
    if (isRecord(receiver) && receiver.__painlessMath === true) return this.#math(method, args);
    if (isRecord(receiver) && receiver.__painlessWrapper) {
      const wrapper = String(receiver.__painlessWrapper);
      if (method === "compare" && args.length === 2) return compare(args[0], args[1]);
      if (method === "new") return this.#convertType(wrapper, args[0]);
      if (["compare", "compareUnsigned", "divideUnsigned", "remainderUnsigned", "max", "min", "sum", "isNaN", "isFinite", "parseInt", "parseLong", "parseDouble", "valueOf"].includes(method)) {
        return this.#wrapper(wrapper, method, args);
      }
      if (args.length === 0) throw scriptError(`method reference [${wrapper}::${method}] requires a receiver argument`);
      return this.#callMember(args[0], method, args.slice(1));
    }
    if (isRecord(receiver) && receiver.__painlessClass) {
      if (method === "new") return this.#construct(String(receiver.__painlessClass), args);
      if (receiver.__painlessClass === "Comparator") return this.#comparatorStaticMethod(method, args);
      if (["LocalDate", "LocalDateTime", "LocalTime", "Duration", "Period", "Year", "YearMonth", "MonthDay", "Month", "DayOfWeek", "ChronoUnit", "DateTimeFormatter", "FormatStyle", "Clock", "Instant", "ZonedDateTime", "OffsetDateTime", "OffsetTime", "ZoneId", "ZoneOffset", "ZoneRules", "ZoneRulesProvider", "ZoneOffsetTransition", "ZoneOffsetTransitionRule", "ZoneOffsetTransitionRule.TimeDefinition"].includes(String(receiver.__painlessClass))) {
        return this.#temporalStaticMethod(String(receiver.__painlessClass), method, args);
      }
      throw scriptError(`class method reference [${String(receiver.__painlessClass)}::${method}] is not available`);
    }
    return this.#callMember(receiver, method, args);
  }

  #emit(args: unknown[]): undefined {
    if (!["boolean_field", "date_field", "double_field", "geo_point_field", "geometry_field", "ip_field", "keyword_field", "long_field", "composite_field"].includes(this.#context)) {
      throw scriptError(`emit is not available in [${this.#context}] context`);
    }
    if (args.length === 0 || args.some((value) => value === null || value === undefined)) throw scriptError("emit does not accept null or missing values");
    if (this.#context === "geo_point_field") {
      if (args.length !== 2) throw scriptError("geo_point_field emit requires latitude and longitude");
      this.#checkMaxValues(this.#emitted.length);
      this.#emitted.push(args);
    } else if (this.#context === "composite_field") {
      if (args.length !== 2) throw scriptError("composite_field emit requires a field name and value");
      const key = String(args[0]);
      const values = this.#composite[key] ??= [];
      this.#checkMaxValues(values.length);
      values.push(serializeValue(args[1]));
    } else {
      if (args.length !== 1) throw scriptError(`${this.#context} emit requires one value`);
      if (this.#context !== "boolean_field") this.#checkMaxValues(this.#emitted.length);
      if (this.#context === "keyword_field" && typeof args[0] === "string") this.#checkMaxChars(args[0]);
      this.#emitted.push(args[0]);
    }
    return undefined;
  }

  #checkMaxValues(currentSize: number): void {
    const maxValues = 100;
    if (currentSize >= maxValues) {
      throw scriptError(`Runtime field [${this.#fieldName ?? ""}] is emitting [${currentSize + 1}] values while the maximum number of values allowed is [${maxValues}]`);
    }
  }

  #checkMaxChars(value: string): void {
    const maxChars = 1024 * 1024;
    this.#emittedChars += value.length;
    if (this.#emittedChars > maxChars) {
      throw scriptError(`Runtime field [${this.#fieldName ?? ""}] is emitting [${this.#emittedChars}] characters while the maximum number of values allowed is [${maxChars}]`);
    }
  }

  #rankVectorField(field: string): RankVectorFieldValues {
    const values = this.#rankVectorFields[field];
    if (!values) throw scriptError(`field [${field}] is not a [rank_vectors] field`);
    if (values.vectors.length === 0) {
      throw scriptError("A document doesn't have a value for a rank-vectors field!");
    }
    return values;
  }

  #maxSimDotProduct(queryValue: unknown, fieldName: string): number {
    const field = this.#rankVectorField(fieldName);
    if (!Array.isArray(queryValue) || queryValue.length === 0 || queryValue.length > 8192
      || !Array.isArray(queryValue[0])) {
      throw scriptError("maxSimDotProduct query vector must be a non-empty list of vectors with at most [8192] vectors");
    }
    const queries = queryValue.map((raw) => {
      if (!Array.isArray(raw) || raw.length === 0
        || !raw.every((value) => typeof value === "number" && Number.isFinite(value))) {
        throw scriptError("maxSimDotProduct query vectors must contain finite numeric values");
      }
      return raw.map((value) => Math.fround(value as number));
    });
    const bitPackedLength = field.dimensions / 8;
    for (const query of queries) {
      if (field.elementType === "bit") {
        if (query.length !== field.dimensions && query.length !== bitPackedLength) {
          throw scriptError(`The query vector has a different number of dimensions [${query.length}] than the document vectors [${field.dimensions}].`);
        }
        if (query.length === bitPackedLength && !query.every((value) => Number.isInteger(value) && value >= -128 && value <= 127)) {
          throw scriptError("maxSimDotProduct bit query vectors must contain byte values");
        }
      } else if (field.elementType === "byte") {
        if (query.length !== field.dimensions) {
          throw scriptError(`The query vector has a different number of dimensions [${query.length}] than the document vectors [${field.dimensions}].`);
        }
        if (!query.every((value) => Number.isInteger(value) && value >= -128 && value <= 127)) {
          throw scriptError("maxSimDotProduct byte query vectors must contain byte values");
        }
      } else if (query.length !== field.dimensions) {
        throw scriptError(`The query vector has a different number of dimensions [${query.length}] than the document vectors [${field.dimensions}].`);
      }
    }

    let score = 0;
    for (const query of queries) {
      let best = Number.NEGATIVE_INFINITY;
      for (const vector of field.vectors) {
        let dot = 0;
        if (field.elementType === "bit" && query.length === field.dimensions) {
          for (let dimension = 0; dimension < query.length; dimension += 1) {
            const set = ((vector[Math.floor(dimension / 8)]! & 0xff) & (1 << (7 - dimension % 8))) !== 0;
            if (set) dot = Math.fround(dot + query[dimension]!);
          }
        } else if (field.elementType === "bit") {
          for (let index = 0; index < vector.length; index += 1) {
            dot += popcount8((vector[index]! & query[index]!) & 0xff);
          }
          dot = Math.fround(dot);
        } else {
          for (let dimension = 0; dimension < query.length; dimension += 1) {
            dot = Math.fround(dot + Math.fround(query[dimension]! * vector[dimension]!));
          }
        }
        best = Math.max(best, dot);
      }
      score = Math.fround(score + best);
    }
    return score;
  }

  #maxSimInvHamming(queryValue: unknown, fieldName: string): number {
    const field = this.#rankVectorField(fieldName);
    if (field.elementType !== "byte" && field.elementType !== "bit") {
      throw scriptError("maxSimInvHamming is only supported for [byte] and [bit] rank_vectors fields");
    }
    if (!Array.isArray(queryValue) || queryValue.length === 0 || queryValue.length > 8192
      || !(Array.isArray(queryValue[0]) || typeof queryValue[0] === "string")) {
      throw scriptError("maxSimInvHamming query vector must be a non-empty list of byte vectors or hex strings with at most [8192] vectors");
    }
    const parsed = parseRankVectorField(queryValue, field.elementType, field.dimensions);
    if (!parsed) throw scriptError("maxSimInvHamming query vectors must match the document vector dimensions");
    const bitCount = field.elementType === "bit" ? field.dimensions : field.dimensions * 8;
    let score = 0;
    for (const query of parsed.vectors) {
      let best = Number.NEGATIVE_INFINITY;
      for (const vector of field.vectors) {
        let differingBits = 0;
        for (let index = 0; index < vector.length; index += 1) {
          differingBits += popcount8((vector[index]! ^ query[index]!) & 0xff);
        }
        best = Math.max(best, (bitCount - differingBits) / bitCount);
      }
      score = Math.fround(score + best);
    }
    return score;
  }

  #construct(className: string, args: unknown[]): unknown {
    const name = className.split(".").at(-1);
    const exceptionNames = [
      "ArithmeticException", "ArrayIndexOutOfBoundsException", "ArrayStoreException", "ClassCastException",
      "ClassNotFoundException", "CloneNotSupportedException", "Exception", "IllegalAccessException",
      "IllegalArgumentException", "IllegalMonitorStateException", "IllegalStateException", "IllegalThreadStateException",
      "IndexOutOfBoundsException", "InstantiationException", "InterruptedException", "NegativeArraySizeException",
      "NoSuchFieldException", "NoSuchMethodException", "NullPointerException", "NumberFormatException",
      "ReflectiveOperationException", "RuntimeException", "StringIndexOutOfBoundsException", "UnsupportedOperationException",
    ];
    if (exceptionNames.includes(name ?? "")) {
      if (args.length > 1 || (args.length === 1 && typeof args[0] !== "string")) {
        throw scriptError(`${name} constructor accepts zero arguments or one string message`);
      }
      return createPainlessException(name!, args.length === 1 ? String(args[0]) : undefined);
    }
    if (name === "Random") {
      if (args.length > 1) throw scriptError("Random constructor accepts zero arguments or one long seed");
      return args.length === 0 ? createPainlessRandom() : createPainlessRandom(args[0]);
    }
    if (name === "ArrayDeque") {
      if (args.length > 1) throw scriptError("ArrayDeque constructor accepts zero arguments or one collection");
      if (args.length === 0) return createPainlessArrayDeque();
      if (args[0] === null || args[0] === undefined) throw scriptError("NullPointerException: ArrayDeque constructor requires a collection");
      const values = painlessCollectionItems(args[0], "ArrayDeque constructor");
      if (values.some((value) => value === null || value === undefined)) throw scriptError("NullPointerException: ArrayDeque does not accept null elements");
      return createPainlessArrayDeque(values);
    }
    if (name === "BitSet") {
      if (args.length > 1) throw scriptError("BitSet constructor accepts zero arguments or one initial capacity");
      if (args.length === 0) return createPainlessBitSet(1, false);
      const initialCapacity = Number(args[0]);
      if (!Number.isInteger(initialCapacity) || initialCapacity < 0 || initialCapacity > 0x7fffffff) {
        throw scriptError(`NegativeArraySizeException: invalid BitSet size [${String(args[0])}]`);
      }
      return createPainlessBitSet(Math.ceil(initialCapacity / 64), initialCapacity !== 0);
    }
    if (["ArrayList", "LinkedList", "List", "Vector"].includes(name ?? "")) {
      return args.length === 0 ? [] : [...painlessCollectionItems(args[0], `${name} constructor`)];
    }
    if (["HashMap", "LinkedHashMap", "TreeMap", "Map"].includes(name ?? "")) {
      const source = args[0];
      return source instanceof Map || isPainlessMapView(source)
        ? new Map(painlessMapEntries(source))
        : isRecord(source) ? { ...source } : {};
    }
    if (["HashSet", "TreeSet", "LinkedHashSet", "Set"].includes(name ?? "")) {
      const values = new Set<unknown>();
      for (const value of args.length === 0 ? [] : painlessCollectionItems(args[0], `${name} constructor`)) {
        if (![...values].some((existing) => javaCollectionEquals(existing, value))) values.add(value);
      }
      return values;
    }
    if (name === "Date") {
      const date = args.length ? new Date(args[0] as string | number) : new Date(0);
      if (!Number.isFinite(date.getTime())) throw scriptError(`invalid date constructor argument [${String(args[0])}]`);
      return painlessDateFromDate(date);
    }
    if (["IntSummaryStatistics", "LongSummaryStatistics", "DoubleSummaryStatistics"].includes(name ?? "")) {
      if (args.length !== 0) throw scriptError(`${name} constructor does not accept arguments`);
      return createPainlessSummaryStatistics(name === "IntSummaryStatistics" ? "int" : name === "LongSummaryStatistics" ? "long" : "double");
    }
    throw scriptError(`constructor [${className}] is not available`);
  }

  #stream(random: PainlessRandomValue, kind: PainlessStreamPrimitiveKind, args: unknown[]): PainlessStreamValue {
    if (args.length !== 1 && args.length !== 3) throw scriptError(`Random.${kind === "int" ? "ints" : kind === "long" ? "longs" : "doubles"} requires a stream size and optional range`);
    const remaining = painlessStreamSize(args[0]);
    let origin: number | bigint | undefined;
    let bound: number | bigint | undefined;
    if (args.length === 3 && kind === "int") {
      origin = Number(args[1]);
      bound = Number(args[2]);
      if (!Number.isInteger(origin) || !Number.isInteger(bound) || origin < -0x80000000 || bound > 0x7fffffff
        || origin > 0x7fffffff || bound < -0x80000000) {
        throw scriptError("Random.ints range values must be valid ints");
      }
      if (origin >= bound) throw scriptError(`Random.ints origin [${origin}] must be less than bound [${bound}]`);
    } else if (args.length === 3 && kind === "long") {
      origin = painlessLongSeed(args[1]);
      bound = painlessLongSeed(args[2]);
      if (origin >= bound) throw scriptError(`Random.longs origin [${origin}] must be less than bound [${bound}]`);
    } else if (args.length === 3) {
      origin = Number(args[1]);
      bound = Number(args[2]);
      if (!Number.isFinite(origin) || !Number.isFinite(bound) || origin >= bound) {
        throw scriptError(`Random.doubles range [${origin}, ${bound}) is invalid`);
      }
    }
    const source: PainlessStreamSource = {
      sourceKind: "random",
      random,
      kind,
      remaining,
      ...(origin !== undefined && bound !== undefined ? { origin, bound } : {}),
    };
    return createPainlessStream(source);
  }

  #collectionStream(
    values: () => unknown[],
    modificationCount?: () => number,
    kind: PainlessStreamKind = "object",
    characteristics = SPLITERATOR_ORDERED | SPLITERATOR_SIZED | SPLITERATOR_SUBSIZED,
  ): PainlessStreamValue {
    return createPainlessStream({
      sourceKind: "collection",
      kind,
      values,
      characteristics,
      ...(modificationCount ? { modificationCount } : {}),
    });
  }

  #rangeStream(kind: PainlessStreamPrimitiveKind, start: bigint, count: bigint): PainlessStreamValue {
    return createPainlessStream({ sourceKind: "range", kind, next: start, remaining: count });
  }

  #streamStaticMethod(className: string, method: string, args: unknown[]): unknown {
    const kind: PainlessStreamKind = className === "Stream"
      ? "object"
      : className === "IntStream" ? "int" : className === "LongStream" ? "long" : "double";
    const requireArity = (count: number): void => {
      if (args.length !== count) throw scriptError(`${className}.${method} requires ${count} argument${count === 1 ? "" : "s"}`);
    };
    switch (method) {
      case "builder":
        requireArity(0);
        return createPainlessStreamBuilder(kind);
      case "empty":
        requireArity(0);
        return this.#collectionStream(() => [], undefined, kind);
      case "of": {
        const sourceValues = args.length === 1 && (Array.isArray(args[0]) || isPainlessListView(args[0]))
          ? () => painlessListSnapshot(args[0] as PainlessList)
          : () => args;
        return this.#collectionStream(sourceValues, undefined, kind);
      }
      case "range": case "rangeClosed": {
        if (className !== "IntStream" && className !== "LongStream") {
          throw scriptError(`${className}.${method} is not available`);
        }
        requireArity(2);
        let start: bigint;
        let end: bigint;
        if (kind === "int") {
          const startNumber = Number(args[0]);
          const endNumber = Number(args[1]);
          if (!Number.isInteger(startNumber) || !Number.isInteger(endNumber)
            || startNumber < -0x80000000 || startNumber > 0x7fffffff
            || endNumber < -0x80000000 || endNumber > 0x7fffffff) {
            throw scriptError(`${className}.${method} bounds must be valid ints`);
          }
          start = BigInt(startNumber);
          end = BigInt(endNumber);
        } else {
          start = painlessLongSeed(args[0]);
          end = painlessLongSeed(args[1]);
        }
        const count = end < start ? 0n : end - start + (method === "rangeClosed" ? 1n : 0n);
        return this.#rangeStream(className === "IntStream" ? "int" : "long", start, count);
      }
      case "concat": {
        requireArity(2);
        const first = args[0];
        const second = args[1];
        if (!isPainlessStream(first) || !isPainlessStream(second)) throw scriptError(`${className}.concat requires two streams`);
        const firstState = painlessStreamStates.get(first)!;
        const secondState = painlessStreamStates.get(second)!;
        for (const state of [firstState, secondState]) {
          if (state.consumed || state.linked) throw scriptError("IllegalStateException: stream has already been operated upon or closed");
          if (state.kind !== kind) throw scriptError(`${className}.concat requires matching stream types`);
        }
        firstState.linked = true;
        secondState.linked = true;
        return createPainlessStream({ sourceKind: "concat", kind, streams: [firstState, secondState] });
      }
      default:
        throw scriptError(`${className} method [${method}] is not available`);
    }
  }

  #streamBuilderMethod(builder: PainlessStreamBuilderValue, method: string, args: unknown[]): unknown {
    const state = painlessStreamBuilderStates.get(builder);
    if (!state) throw scriptError("invalid Stream.Builder");
    if (state.built) throw scriptError("IllegalStateException: stream builder has already been built");
    if (method === "add") {
      if (args.length !== 1) throw scriptError("Stream.Builder.add requires one value");
      state.values.push(this.#coerceStreamValue(args[0], state.kind));
      return builder;
    }
    if (method === "build") {
      if (args.length !== 0) throw scriptError("Stream.Builder.build does not accept arguments");
      state.built = true;
      const values = [...state.values];
      return this.#collectionStream(() => values, undefined, state.kind);
    }
    throw scriptError(`Stream.Builder method [${method}] is not available`);
  }

  #randomMethod(random: PainlessRandomValue, method: string, args: unknown[]): unknown {
    const requireArity = (count: number): void => {
      if (args.length !== count) throw scriptError(`Random.${method} requires ${count} argument${count === 1 ? "" : "s"}`);
    };
    switch (method) {
      case "nextBoolean":
        requireArity(0);
        return painlessRandomNextBits(random, 1) !== 0;
      case "nextBytes": {
        requireArity(1);
        const bytes = args[0];
        if (!Array.isArray(bytes) && !isPainlessListView(bytes)) throw scriptError("Random.nextBytes requires a byte array");
        const length = Array.isArray(bytes) ? bytes.length : painlessListSize(bytes);
        for (let index = 0; index < length;) {
          let value = painlessRandomNextInt(random);
          const count = Math.min(length - index, 4);
          for (let byteIndex = 0; byteIndex < count; byteIndex += 1) {
            const unsignedByte = value & 0xff;
            const signedByte = unsignedByte >= 0x80 ? unsignedByte - 0x100 : unsignedByte;
            if (isPainlessListView(bytes)) painlessListSet(bytes, index, signedByte);
            else bytes[index] = signedByte;
            index += 1;
            value >>= 8;
          }
        }
        return undefined;
      }
      case "nextDouble":
        requireArity(0);
        return (painlessRandomNextBits(random, 26) * 0x8000000 + painlessRandomNextBits(random, 27)) / 0x20000000000000;
      case "nextFloat":
        requireArity(0);
        return painlessRandomNextBits(random, 24) / 0x1000000;
      case "nextGaussian": {
        requireArity(0);
        const state = painlessRandomStates.get(random);
        if (!state) throw scriptError("invalid Random instance");
        if (state.haveNextGaussian) {
          state.haveNextGaussian = false;
          return state.nextGaussian;
        }
        let first: number;
        let second: number;
        let square: number;
        do {
          first = 2 * ((painlessRandomNextBits(random, 26) * 0x8000000 + painlessRandomNextBits(random, 27)) / 0x20000000000000) - 1;
          second = 2 * ((painlessRandomNextBits(random, 26) * 0x8000000 + painlessRandomNextBits(random, 27)) / 0x20000000000000) - 1;
          square = first * first + second * second;
        } while (square >= 1 || square === 0);
        const multiplier = Math.sqrt(-2 * Math.log(square) / square);
        state.nextGaussian = second * multiplier;
        state.haveNextGaussian = true;
        return first * multiplier;
      }
      case "nextInt":
        if (args.length > 1) throw scriptError("Random.nextInt accepts zero arguments or one bound");
        return painlessRandomNextInt(random, args[0]);
      case "nextLong":
        requireArity(0);
        return painlessRandomNextLong(random);
      case "ints": return this.#stream(random, "int", args);
      case "longs": return this.#stream(random, "long", args);
      case "doubles": return this.#stream(random, "double", args);
      case "setSeed":
        requireArity(1);
        setPainlessRandomSeed(random, args[0]);
        return undefined;
      default:
        throw scriptError(`Random method [${method}] is not available`);
    }
  }

  #streamMethod(stream: PainlessStreamValue, method: string, args: unknown[]): unknown {
    const state = painlessStreamStates.get(stream);
    if (!state) throw scriptError("invalid stream");
    const requireArity = (count: number): void => {
      if (args.length !== count) throw scriptError(`stream method [${method}] requires ${count} argument${count === 1 ? "" : "s"}`);
    };
    const ensureOpen = (): void => {
      if (state.consumed || state.linked) throw scriptError("IllegalStateException: stream has already been operated upon or closed");
    };
    const derive = (
      operation?: PainlessStreamOperation,
      kind: PainlessStreamState["kind"] = state.kind,
    ): PainlessStreamValue => {
      ensureOpen();
      state.linked = true;
      return createPainlessStream(state.source, operation ? [...state.operations, operation] : [...state.operations], kind);
    };
    const beginTerminal = (): void => {
      ensureOpen();
      state.consumed = true;
    };

    if (method === "isParallel") {
      requireArity(0);
      return false;
    }
    switch (method) {
      case "limit": case "skip": {
        requireArity(1);
        const count = painlessStreamSize(args[0]);
        return derive({ kind: method, count });
      }
      case "filter": {
        requireArity(1);
        if (!isRecord(args[0])) throw scriptError("stream filter requires a predicate");
        return derive({ kind: "filter", callback: args[0] });
      }
      case "map": {
        requireArity(1);
        if (!isRecord(args[0])) throw scriptError("stream map requires a function");
        return derive({ kind: "map", callback: args[0], valueKind: state.kind });
      }
      case "mapToInt": case "mapToLong": case "mapToDouble": {
        requireArity(1);
        if (!isRecord(args[0])) throw scriptError(`stream ${method} requires a function`);
        const valueKind = method === "mapToInt" ? "int" : method === "mapToLong" ? "long" : "double";
        if (state.kind !== "object" && state.kind === valueKind) {
          throw scriptError(`stream method [${method}] is not available on [${state.kind}] streams`);
        }
        return derive({ kind: "map", callback: args[0], valueKind }, valueKind);
      }
      case "mapToObj": {
        requireArity(1);
        if (!isRecord(args[0])) throw scriptError("stream mapToObj requires a function");
        if (state.kind === "object") throw scriptError("mapToObj is only available on primitive streams");
        return derive({ kind: "map", callback: args[0], valueKind: "object" }, "object");
      }
      case "asLongStream": case "asDoubleStream": {
        requireArity(0);
        if (method === "asLongStream" && state.kind !== "int") throw scriptError("asLongStream is only available on int streams");
        if (method === "asDoubleStream" && state.kind === "object") throw scriptError("asDoubleStream is only available on int or long streams");
        const valueKind = method === "asLongStream" ? "long" : "double";
        return derive({ kind: "map", callback: { __painlessStreamCast: true }, valueKind }, valueKind);
      }
      case "flatMap": {
        requireArity(1);
        if (!isRecord(args[0])) throw scriptError("stream flatMap requires a function");
        return derive({ kind: "flatMap", callback: args[0], valueKind: state.kind });
      }
      case "flatMapToInt": case "flatMapToLong": case "flatMapToDouble": {
        requireArity(1);
        if (!isRecord(args[0])) throw scriptError(`stream ${method} requires a function`);
        if (state.kind !== "object") throw scriptError(`${method} is only available on object streams`);
        const valueKind = method === "flatMapToInt" ? "int" : method === "flatMapToLong" ? "long" : "double";
        return derive({ kind: "flatMap", callback: args[0], valueKind }, valueKind);
      }
      case "peek": {
        requireArity(1);
        if (!isRecord(args[0])) throw scriptError("stream peek requires a consumer");
        return derive({ kind: "peek", callback: args[0] });
      }
      case "distinct": {
        requireArity(0);
        return derive({ kind: "distinct" });
      }
      case "sorted": {
        if (args.length > 1 || (state.kind !== "object" && args.length !== 0)) {
          throw scriptError("sorted accepts an optional comparator only on object streams");
        }
        if (args.length === 1 && !isRecord(args[0])) throw scriptError("stream sorted requires a comparator");
        return derive({ kind: "sorted", ...(args.length === 1 ? { comparator: args[0] as Record<string, unknown> } : {}) });
      }
      case "boxed": {
        requireArity(0);
        if (state.kind === "object") throw scriptError("boxed is only available on a primitive stream");
        return derive(undefined, "object");
      }
      case "sequential": case "unordered": {
        requireArity(0);
        return derive();
      }
      case "close":
        requireArity(0);
        beginTerminal();
        return undefined;
      case "toArray": {
        if (args.length > 1 || (args.length === 1 && !isRecord(args[0]))) {
          throw scriptError("stream toArray accepts an optional array generator");
        }
        if (args.length === 1 && state.kind !== "object") {
          throw scriptError("primitive stream toArray does not accept an array generator");
        }
        beginTerminal();
        const values = [...this.#streamValues(state)];
        if (args.length === 0) return values;
        const generated = this.#invokeCallback(args[0] as Record<string, unknown>, [values.length]);
        if (!Array.isArray(generated)) throw scriptError("stream toArray generator must return an array");
        if (generated.length < values.length) return values;
        values.forEach((value, index) => { generated[index] = value; });
        return generated;
      }
      case "iterator": {
        requireArity(0);
        beginTerminal();
        return painlessIterator("iterator", { kind: "stream", stream: state }, 0, state.kind);
      }
      case "spliterator": {
        requireArity(0);
        beginTerminal();
        const sorted = [...state.operations].reverse().find((operation) => operation.kind === "sorted");
        return createPainlessSpliterator(
          this.#streamCharacteristics(state),
          state,
          undefined,
          sorted?.kind === "sorted" ? sorted.comparator : undefined,
        );
      }
      case "collect": {
        if (args.length === 1 && isPainlessCollector(args[0])) {
          beginTerminal();
          return this.#collectWithCollector(args[0], [...this.#streamValues(state)]);
        }
        if (args.length !== 3 || !args.every(isRecord)) {
          throw scriptError("stream collect requires a supplier, accumulator, and combiner");
        }
        beginTerminal();
        const result = this.#invokeCallback(args[0]!, []);
        for (const value of this.#streamValues(state)) this.#invokeCallback(args[1]!, [result, value]);
        return result;
      }
      case "count": {
        requireArity(0);
        beginTerminal();
        const knownSize = this.#streamKnownSize(state);
        if (knownSize !== undefined) return Number(knownSize);
        let count = 0;
        for (const _value of this.#streamValues(state)) count += 1;
        return count;
      }
      case "sum": {
        requireArity(0);
        if (state.kind === "object") throw scriptError("sum is only available on primitive streams");
        beginTerminal();
        if (state.kind === "long") {
          let sum = 0n;
          for (const value of this.#streamValues(state)) sum = BigInt.asIntN(64, sum + painlessLongSeed(value));
          return sum;
        }
        if (state.kind === "int") {
          let sum = 0;
          for (const value of this.#streamValues(state)) sum = (sum + Number(value)) | 0;
          return sum;
        }
        let sum = 0;
        for (const value of this.#streamValues(state)) sum += Number(value);
        return sum;
      }
      case "summaryStatistics": {
        requireArity(0);
        if (state.kind === "object") throw scriptError("summaryStatistics is only available on primitive streams");
        beginTerminal();
        const statistics = createPainlessSummaryStatistics(state.kind);
        const statisticsState = painlessSummaryStatisticsStates.get(statistics)!;
        for (const value of this.#streamValues(state)) painlessSummaryStatisticsAccept(statisticsState, value);
        return statistics;
      }
      case "forEach": case "forEachOrdered": {
        requireArity(1);
        if (!isRecord(args[0])) throw scriptError(`stream ${method} requires a consumer`);
        beginTerminal();
        for (const value of this.#streamValues(state)) this.#invokeCallback(args[0], [value]);
        return undefined;
      }
      case "average": {
        requireArity(0);
        if (state.kind === "object") throw scriptError("average is only available on primitive streams");
        beginTerminal();
        let sum = 0;
        let count = 0;
        for (const value of this.#streamValues(state)) {
          sum += Number(value);
          count += 1;
        }
        return createPainlessOptional("double", count === 0 ? undefined : sum / count);
      }
      case "min": case "max": {
        if ((state.kind === "object" && args.length !== 1) || (state.kind !== "object" && args.length !== 0)) {
          throw scriptError(`stream ${method} requires a comparator for object streams and no arguments for primitive streams`);
        }
        if (state.kind === "object" && !isRecord(args[0])) {
          throw scriptError(`stream ${method} requires a comparator`);
        }
        beginTerminal();
        let selected: unknown;
        let present = false;
        for (const value of this.#streamValues(state)) {
          if (!present) {
            selected = value;
            present = true;
            continue;
          }
          const order = this.#compareValues(value, selected, args[0]);
          if ((method === "min" && order < 0) || (method === "max" && order > 0)) selected = value;
        }
        return createPainlessOptional(state.kind, present ? selected : undefined);
      }
      case "findFirst": case "findAny": {
        requireArity(0);
        beginTerminal();
        const next = this.#streamValues(state).next();
        return createPainlessOptional(state.kind, next.done ? undefined : next.value);
      }
      case "anyMatch": case "allMatch": case "noneMatch": {
        requireArity(1);
        if (!isRecord(args[0])) throw scriptError(`stream ${method} requires a predicate`);
        beginTerminal();
        for (const value of this.#streamValues(state)) {
          const matches = truthy(this.#invokeCallback(args[0], [value]));
          if (method === "anyMatch" && matches) return true;
          if (method === "allMatch" && !matches) return false;
          if (method === "noneMatch" && matches) return false;
        }
        return method !== "anyMatch";
      }
      case "reduce": {
        if (args.length < 1 || args.length > 3) throw scriptError("stream reduce requires an operator, identity and operator, or identity with accumulator and combiner");
        if (args.length === 3 && state.kind !== "object") throw scriptError("three-argument reduce is only available on object streams");
        const callback = args.at(-1);
        if (args.slice(1).some((argument) => !isRecord(argument)) || !isRecord(callback)) {
          throw scriptError("stream reduce requires function arguments");
        }
        beginTerminal();
        const iterator = this.#streamValues(state);
        if (args.length === 1) {
          const first = iterator.next();
          if (first.done) return createPainlessOptional(state.kind);
          let result = first.value;
          for (const value of iterator) result = this.#coerceStreamValue(this.#invokeCallback(callback, [result, value]), state.kind);
          return createPainlessOptional(state.kind, result);
        }
        let result = this.#coerceStreamValue(args[0], state.kind);
        const accumulator = args[1] as Record<string, unknown>;
        for (const value of iterator) {
          result = this.#coerceStreamValue(this.#invokeCallback(accumulator, [result, value]), state.kind);
        }
        return result;
      }
      default:
        throw scriptError(`stream method [${method}] is not available`);
    }
  }

  #coerceStreamValue(value: unknown, kind: PainlessStreamState["kind"]): unknown {
    if (kind === "int") return Number(value) | 0;
    if (kind === "long") return painlessLongSeed(value);
    if (kind === "double") return Number(value);
    return value;
  }

  #optionalMethod(optional: PainlessOptionalValue, method: string, args: unknown[]): unknown {
    const state = painlessOptionalStates.get(optional);
    if (!state) throw scriptError("invalid Optional value");
    const requireArity = (count: number): void => {
      if (args.length !== count) throw scriptError(`Optional.${method} requires ${count} argument${count === 1 ? "" : "s"}`);
    };
    const get = (): unknown => {
      if (!state.present) throw scriptError("NoSuchElementException: Optional value is empty");
      return state.value;
    };
    switch (method) {
      case "isPresent":
        requireArity(0);
        return state.present;
      case "get":
        requireArity(0);
        if (state.kind !== "object") throw scriptError("Optional.get is only available on object optionals");
        return get();
      case "filter": {
        requireArity(1);
        if (state.kind !== "object") throw scriptError("Optional.filter is only available on object optionals");
        if (!isRecord(args[0])) throw scriptError("Optional.filter requires a predicate");
        return !state.present || truthy(this.#invokeCallback(args[0], [state.value]))
          ? optional
          : createPainlessOptional("object");
      }
      case "map": {
        requireArity(1);
        if (state.kind !== "object") throw scriptError("Optional.map is only available on object optionals");
        if (!isRecord(args[0])) throw scriptError("Optional.map requires a function");
        if (!state.present) return createPainlessOptional("object");
        const mapped = this.#invokeCallback(args[0], [state.value]);
        return mapped === null || mapped === undefined ? createPainlessOptional("object") : createPainlessOptional("object", mapped);
      }
      case "flatMap": {
        requireArity(1);
        if (state.kind !== "object") throw scriptError("Optional.flatMap is only available on object optionals");
        if (!isRecord(args[0])) throw scriptError("Optional.flatMap requires a function");
        if (!state.present) return createPainlessOptional("object");
        const mapped = this.#invokeCallback(args[0], [state.value]);
        if (!isPainlessOptional(mapped) || painlessOptionalStates.get(mapped)!.kind !== "object") {
          throw scriptError("Optional.flatMap function must return an Optional");
        }
        return mapped;
      }
      case "getAsInt": case "getAsLong": case "getAsDouble": {
        requireArity(0);
        const expectedKind = method === "getAsInt" ? "int" : method === "getAsLong" ? "long" : "double";
        if (state.kind !== expectedKind) throw scriptError(`Optional.${method} is not available for [${state.kind}] values`);
        return get();
      }
      case "orElse":
        requireArity(1);
        return state.present ? state.value : this.#coerceStreamValue(args[0], state.kind);
      case "orElseGet": {
        requireArity(1);
        if (state.present) return state.value;
        if (!isRecord(args[0])) throw scriptError("Optional.orElseGet requires a supplier");
        return this.#coerceStreamValue(this.#invokeCallback(args[0], []), state.kind);
      }
      case "ifPresent": {
        requireArity(1);
        if (!isRecord(args[0])) throw scriptError("Optional.ifPresent requires a consumer");
        if (state.present) this.#invokeCallback(args[0], [state.value]);
        return undefined;
      }
      case "orElseThrow":
        if (args.length > 1) throw scriptError("Optional.orElseThrow accepts an optional exception supplier");
        if (state.present) return state.value;
        if (args.length === 1) {
          if (!isRecord(args[0])) throw scriptError("Optional.orElseThrow requires an exception supplier");
          const supplied = this.#invokeCallback(args[0], []);
          if (supplied instanceof Error) throw supplied;
          if (isPainlessException(supplied)) {
            const exception = painlessExceptionStates.get(supplied)!;
            throw scriptError(`${exception.name}${exception.message ? `: ${exception.message}` : ""}`);
          }
        }
        return get();
      default:
        throw scriptError(`Optional method [${method}] is not available`);
    }
  }

  #exceptionMethod(exception: PainlessExceptionValue, method: string, args: unknown[]): unknown {
    if (args.length !== 0) throw scriptError(`Exception.${method} does not accept arguments`);
    const state = painlessExceptionStates.get(exception);
    if (!state) throw scriptError("invalid Exception value");
    switch (method) {
      case "getMessage": case "getLocalizedMessage": return state.message ?? null;
      case "getStackTrace": return [];
      case "toString": return state.message ? `${state.name}: ${state.message}` : state.name;
      default: throw scriptError(`Exception method [${method}] is not available`);
    }
  }

  #optionalStaticMethod(className: string, method: string, args: unknown[]): PainlessOptionalValue {
    const kind: PainlessStreamState["kind"] = className === "Optional" ? "object"
      : className === "OptionalInt" ? "int" : className === "OptionalLong" ? "long" : "double";
    if (method === "empty") {
      if (args.length !== 0) throw scriptError(`${className}.empty does not accept arguments`);
      return createPainlessOptional(kind);
    }
    if (method !== "of" && !(className === "Optional" && method === "ofNullable")) {
      throw scriptError(`${className} method [${method}] is not available`);
    }
    if (args.length !== 1) throw scriptError(`${className}.${method} requires one argument`);
    const value = args[0];
    if (className === "Optional" && method === "ofNullable" && (value === null || value === undefined)) {
      return createPainlessOptional("object");
    }
    if (value === null || value === undefined) throw scriptError(`NullPointerException: ${className}.of does not accept null`);
    return createPainlessOptional(kind, this.#coerceStreamValue(value, kind));
  }

  #collectorStaticMethod(className: string, method: string, args: unknown[]): PainlessCollectorValue {
    const arity = (minimum: number, maximum = minimum): void => {
      if (args.length < minimum || args.length > maximum) {
        throw scriptError(`${className}.${method} received an unsupported number of arguments`);
      }
    };
    const callback = (value: unknown, label: string): void => {
      if (!isRecord(value)) throw scriptError(`${className}.${method} requires ${label} functions`);
    };
    const collector = (value: unknown): void => {
      if (!isPainlessCollector(value)) throw scriptError(`${className}.${method} requires a collector`);
    };

    if (className === "Collector") {
      if (method !== "of") throw scriptError(`Collector method [${method}] is not available`);
      arity(3, 5);
      args.slice(0, 3).forEach((value) => callback(value, "supplier, accumulator, and combiner"));
      const identityFinish = args.length === 3 || (args.length === 4 && Array.isArray(args[3]));
      const characteristics = identityFinish
        ? args[3]
        : args.length === 5 ? args[4] : undefined;
      if (!identityFinish) callback(args[3], "a finisher");
      if (characteristics !== undefined && !Array.isArray(characteristics)) {
        throw scriptError("Collector.of characteristics must be an array");
      }
      if (Array.isArray(characteristics) && characteristics.some((value) =>
        typeof value !== "string" || !(COLLECTOR_CHARACTERISTICS as readonly string[]).includes(value))) {
        throw scriptError("Collector.of characteristics must contain Collector.Characteristics values");
      }
      return createPainlessCollector("custom", [
        ...args.slice(0, 3),
        ...(identityFinish ? [undefined] : [args[3]]),
        characteristics ?? [],
      ], identityFinish);
    }

    switch (method) {
      case "toList": case "toSet": case "counting":
        arity(0);
        return createPainlessCollector(method, []);
      case "toCollection":
        arity(1);
        callback(args[0], "a supplier");
        return createPainlessCollector(method, args);
      case "joining":
        if (args.length !== 0 && args.length !== 1 && args.length !== 3) {
          throw scriptError("Collectors.joining accepts zero, one, or three arguments");
        }
        return createPainlessCollector(method, args);
      case "summingInt": case "summingLong": case "summingDouble":
      case "averagingInt": case "averagingLong": case "averagingDouble":
      case "summarizingInt": case "summarizingLong": case "summarizingDouble":
      case "mapping":
        arity(method === "mapping" ? 2 : 1);
        callback(args[0], "a mapper");
        if (method === "mapping") collector(args[1]);
        return createPainlessCollector(method, args);
      case "groupingBy": {
        arity(1, 3);
        callback(args[0], "a classifier");
        if (args.length === 2) collector(args[1]);
        if (args.length === 3) {
          callback(args[1], "a map supplier");
          collector(args[2]);
        }
        return createPainlessCollector(method, args);
      }
      case "partitioningBy":
        arity(1, 2);
        callback(args[0], "a predicate");
        if (args.length === 2) collector(args[1]);
        return createPainlessCollector(method, args);
      case "collectingAndThen":
        arity(2);
        collector(args[0]);
        callback(args[1], "a finisher");
        return createPainlessCollector(method, args);
      case "minBy": case "maxBy":
        arity(1);
        callback(args[0], "a comparator");
        return createPainlessCollector(method, args);
      case "reducing":
        arity(1, 3);
        callback(args.at(-1), "a reducer");
        if (args.length === 3) callback(args[1], "a mapper");
        return createPainlessCollector(method, args);
      case "toMap":
        arity(2, 4);
        callback(args[0], "key and value mapper");
        callback(args[1], "key and value mapper");
        if (args.length >= 3) callback(args[2], "a merge function");
        if (args.length === 4) callback(args[3], "a map supplier");
        return createPainlessCollector(method, args);
      default:
        throw scriptError(`Collectors method [${method}] is not available`);
    }
  }

  #collectorInstanceMethod(collector: PainlessCollectorValue, method: string, args: unknown[]): unknown {
    const state = painlessCollectorStates.get(collector);
    if (!state) throw scriptError("invalid Collector");
    if (args.length !== 0) throw scriptError(`Collector.${method} does not accept arguments`);
    if (method === "characteristics") {
      const characteristics = new Set(painlessCollectorCharacteristics(collector));
      painlessReadOnlyCollections.add(characteristics);
      return characteristics;
    }
    if (state.kind !== "custom") {
      if (["supplier", "accumulator", "combiner", "finisher"].includes(method)) {
        return createPainlessCollectorFunction(collector, method as PainlessCollectorFunctionState["method"]);
      }
      throw scriptError(`Collector method [${method}] is not available`);
    }
    switch (method) {
      case "supplier": return state.args[0];
      case "accumulator": return state.args[1];
      case "combiner": return state.args[2];
      case "finisher": return state.identityFinish
        ? { __painlessLambda: true, parameters: ["value"], expression: { kind: "name", name: "value" } }
        : state.args[3];
      default: throw scriptError(`Collector method [${method}] is not available`);
    }
  }

  #collectorFunctionMethod(callback: PainlessCollectorFunctionValue, method: string, args: unknown[]): unknown {
    const state = painlessCollectorFunctionStates.get(callback);
    if (!state) throw scriptError("invalid Collector function");
    const assertArity = (expected: number): void => {
      if (args.length !== expected) throw scriptError(`Collector.${state.method}.${method} requires ${expected} argument${expected === 1 ? "" : "s"}`);
    };
    const accumulator = (value: unknown): PainlessCollectorAccumulatorState => {
      if (!isPainlessCollectorAccumulator(value)) throw scriptError("Collector function requires an accumulator from supplier()");
      const accumulatorState = painlessCollectorAccumulatorStates.get(value)!;
      if (accumulatorState.collector !== state.collector) throw scriptError("Collector function received an accumulator from another collector");
      return accumulatorState;
    };
    switch (state.method) {
      case "supplier":
        if (method !== "get") throw scriptError(`Collector supplier method [${method}] is not available`);
        assertArity(0);
        return createPainlessCollectorAccumulator(state.collector);
      case "accumulator": {
        if (method !== "accept") throw scriptError(`Collector accumulator method [${method}] is not available`);
        assertArity(2);
        accumulator(args[0]).values.push(args[1]);
        return undefined;
      }
      case "combiner": {
        if (method !== "apply") throw scriptError(`Collector combiner method [${method}] is not available`);
        assertArity(2);
        const left = accumulator(args[0]);
        const right = accumulator(args[1]);
        left.values.push(...right.values);
        return args[0];
      }
      case "finisher": {
        if (method !== "apply") throw scriptError(`Collector finisher method [${method}] is not available`);
        assertArity(1);
        return this.#collectWithCollector(state.collector, accumulator(args[0]).values);
      }
    }
  }

  #functionalInterfaceArity(callback: Record<string, unknown>, method: string): number | undefined {
    if (["get", "getAsInt", "getAsLong", "getAsDouble"].includes(method)) return 0;
    if (method === "compare") return 2;
    if (["accept", "apply", "test"].includes(method) && Array.isArray(callback.parameters)) {
      const arity = callback.parameters.length;
      if ((method === "accept" && arity >= 1 && arity <= 3)
        || ((method === "apply" || method === "test") && (arity === 1 || arity === 2))) return arity;
    }
    return undefined;
  }

  #collectorCharacteristicsMethod(method: string, args: unknown[]): unknown {
    if (method === "values") {
      if (args.length !== 0) throw scriptError("Collector.Characteristics.values does not accept arguments");
      return [...COLLECTOR_CHARACTERISTICS];
    }
    if (method === "valueOf") {
      if (args.length !== 1) throw scriptError("Collector.Characteristics.valueOf requires one argument");
      const value = String(args[0]);
      if (!(COLLECTOR_CHARACTERISTICS as readonly string[]).includes(value)) {
        throw scriptError(`IllegalArgumentException: No enum constant java.util.stream.Collector.Characteristics.${value}`);
      }
      return value;
    }
    throw scriptError(`Collector.Characteristics method [${method}] is not available`);
  }

  #collectWithCollector(collector: PainlessCollectorValue, values: unknown[]): unknown {
    const state = painlessCollectorStates.get(collector);
    if (!state) throw scriptError("invalid Collector");
    const apply = (callback: unknown, items: unknown[]): unknown => {
      if (!isRecord(callback)) throw scriptError("collector callback is invalid");
      return this.#invokeCallback(callback, items);
    };
    const downstream = (index: number): PainlessCollectorValue => {
      const value = state.args[index];
      if (!isPainlessCollector(value)) throw scriptError("collector downstream value is invalid");
      return value;
    };
    const applyMap = (target: unknown, key: unknown, value: unknown): void => {
      if (!(target instanceof Map || isPainlessMapView(target) || isRecord(target))) {
        throw scriptError("collector map supplier must return a map");
      }
      this.#mapMethod(target as PainlessMap, "put", [key, value]);
    };
    const readMap = (target: unknown, key: unknown): unknown => {
      if (!(target instanceof Map || isPainlessMapView(target) || isRecord(target))) {
        throw scriptError("collector map supplier must return a map");
      }
      return this.#mapMethod(target as PainlessMap, "get", [key]);
    };
    const hasMapKey = (target: unknown, key: unknown): boolean => {
      if (!(target instanceof Map || isPainlessMapView(target) || isRecord(target))) {
        throw scriptError("collector map supplier must return a map");
      }
      return Boolean(this.#mapMethod(target as PainlessMap, "containsKey", [key]));
    };
    const collectInto = (target: unknown, value: unknown): void => {
      if (Array.isArray(target) || isPainlessListView(target)) this.#arrayMethod(target as PainlessList, "add", [value]);
      else if (target instanceof Set || isPainlessSetView(target)) this.#setMethod(target as PainlessSet, "add", [value]);
      else throw scriptError("collector collection supplier must return a collection");
    };

    switch (state.kind) {
      case "toList": return [...values];
      case "toSet": {
        const result = new Set<unknown>();
        for (const value of values) {
          if (![...result].some((candidate) => javaCollectionEquals(candidate, value))) result.add(value);
        }
        return result;
      }
      case "toCollection": {
        const result = apply(state.args[0], []);
        for (const value of values) collectInto(result, value);
        return result;
      }
      case "joining": {
        const delimiter = state.args[0] === undefined ? "" : String(state.args[0]);
        const prefix = state.args.length === 3 ? String(state.args[1]) : "";
        const suffix = state.args.length === 3 ? String(state.args[2]) : "";
        return `${prefix}${values.map(javaString).join(delimiter)}${suffix}`;
      }
      case "counting": return values.length;
      case "summingInt": case "summingLong": case "summingDouble":
      case "averagingInt": case "averagingLong": case "averagingDouble":
      case "summarizingInt": case "summarizingLong": case "summarizingDouble": {
        const mapped = values.map((value) => apply(state.args[0], [value]));
        const isLong = state.kind.endsWith("Long");
        const isInt = state.kind.endsWith("Int");
        if (state.kind.startsWith("summarizing")) {
          const kind = state.kind.endsWith("Int") ? "int" : state.kind.endsWith("Long") ? "long" : "double";
          const statistics = createPainlessSummaryStatistics(kind);
          const statisticsState = painlessSummaryStatisticsStates.get(statistics)!;
          for (const value of mapped) painlessSummaryStatisticsAccept(statisticsState, value);
          return statistics;
        }
        if (state.kind.startsWith("averaging")) {
          return mapped.length === 0 ? 0 : mapped.reduce<number>((total, value) => total + Number(value), 0) / mapped.length;
        }
        if (isLong) return mapped.reduce<bigint>((total, value) => BigInt.asIntN(64, total + painlessLongSeed(value)), 0n);
        if (isInt) return mapped.reduce<number>((total, value) => (total + (Number(value) | 0)) | 0, 0);
        return mapped.reduce<number>((total, value) => total + Number(value), 0);
      }
      case "mapping": {
        return this.#collectWithCollector(downstream(1), values.map((value) => apply(state.args[0], [value])));
      }
      case "collectingAndThen": {
        return apply(state.args[1], [this.#collectWithCollector(downstream(0), values)]);
      }
      case "minBy": case "maxBy": {
        let selected: unknown;
        for (const value of values) {
          if (selected === undefined) selected = value;
          else {
            const order = this.#compareValues(value, selected, state.args[0]);
            if ((state.kind === "minBy" && order < 0) || (state.kind === "maxBy" && order > 0)) selected = value;
          }
        }
        return createPainlessOptional("object", selected);
      }
      case "reducing": {
        const hasIdentity = state.args.length > 1;
        if (!hasIdentity) {
          if (values.length === 0) return createPainlessOptional("object");
          let result = values[0];
          for (const value of values.slice(1)) result = apply(state.args[0], [result, value]);
          return createPainlessOptional("object", result);
        }
        let result = state.args[0];
        const reducer = state.args.at(-1);
        const mapper = state.args.length === 3 ? state.args[1] : undefined;
        for (const value of values) result = apply(reducer, [result, mapper === undefined ? value : apply(mapper, [value])]);
        return result;
      }
      case "groupingBy": case "partitioningBy": {
        const isPartitioning = state.kind === "partitioningBy";
        const classifier = state.args[0];
        const suppliedMap = isPartitioning ? undefined : state.args.length === 3 ? apply(state.args[1], []) : undefined;
        const result = isPartitioning ? new Map<unknown, unknown>([[false, []], [true, []]]) : suppliedMap ?? new Map<unknown, unknown>();
        const downstreamCollector = isPartitioning ? (state.args.length === 2 ? downstream(1) : createPainlessCollector("toList", []))
          : state.args.length === 1 ? createPainlessCollector("toList", []) : downstream(state.args.length === 3 ? 2 : 1);
        for (const value of values) {
          const key = isPartitioning ? truthy(apply(classifier, [value])) : apply(classifier, [value]);
          if (key === null || key === undefined) throw scriptError("NullPointerException: collector classifier returned null");
          let bucket = readMap(result, key);
          if (bucket === undefined) {
            bucket = [];
            applyMap(result, key, bucket);
          }
          collectInto(bucket, value);
        }
        for (const [key, bucket] of painlessMapEntries(result as PainlessMap)) {
          this.#mapMethod(result as PainlessMap, "put", [key, this.#collectWithCollector(downstreamCollector, bucket as unknown[])]);
        }
        return result;
      }
      case "toMap": {
        const result = state.args.length === 4 ? apply(state.args[3], []) : new Map<unknown, unknown>();
        const mergeFunction = state.args.length >= 3 ? state.args[2] : undefined;
        for (const value of values) {
          const key = apply(state.args[0], [value]);
          const mapped = apply(state.args[1], [value]);
          if (key === null || key === undefined || mapped === null || mapped === undefined) {
            throw scriptError("NullPointerException: toMap key and value mappers must not return null");
          }
          if (hasMapKey(result, key)) {
            if (mergeFunction === undefined) throw scriptError(`IllegalStateException: duplicate key [${javaString(key)}]`);
            const merged = apply(mergeFunction, [readMap(result, key), mapped]);
            if (merged === null || merged === undefined) this.#mapMethod(result as PainlessMap, "remove", [key]);
            else applyMap(result, key, merged);
          } else applyMap(result, key, mapped);
        }
        return result;
      }
      case "custom": {
        const result = apply(state.args[0], []);
        for (const value of values) apply(state.args[1], [result, value]);
        return state.identityFinish ? result : apply(state.args[3], [result]);
      }
      default: throw scriptError(`Collector [${state.kind}] is not available`);
    }
  }

  #streamCharacteristics(state: PainlessStreamState): number {
    const source = state.source;
    let characteristics = source.sourceKind === "collection"
      ? source.characteristics
      : source.sourceKind === "range"
        ? SPLITERATOR_DISTINCT | SPLITERATOR_SORTED | SPLITERATOR_ORDERED | SPLITERATOR_SIZED
          | SPLITERATOR_NONNULL | SPLITERATOR_IMMUTABLE | SPLITERATOR_SUBSIZED
        : source.sourceKind === "concat"
          ? (this.#streamCharacteristics(source.streams[0]) & this.#streamCharacteristics(source.streams[1]) & SPLITERATOR_ORDERED)
            | (((this.#streamCharacteristics(source.streams[0]) & this.#streamCharacteristics(source.streams[1]) & SPLITERATOR_SIZED) !== 0)
              ? SPLITERATOR_SIZED | SPLITERATOR_SUBSIZED
              : 0)
          : SPLITERATOR_ORDERED | SPLITERATOR_SIZED | SPLITERATOR_SUBSIZED | SPLITERATOR_IMMUTABLE | SPLITERATOR_NONNULL;
    for (const operation of state.operations) {
      if (operation.kind === "filter") characteristics &= ~(SPLITERATOR_SIZED | SPLITERATOR_SUBSIZED);
      else if (operation.kind === "distinct") {
        characteristics |= SPLITERATOR_DISTINCT;
        characteristics &= ~(SPLITERATOR_SIZED | SPLITERATOR_SUBSIZED);
      } else if (operation.kind === "map") {
        characteristics &= ~(SPLITERATOR_DISTINCT | SPLITERATOR_SORTED | SPLITERATOR_NONNULL);
      } else if (operation.kind === "flatMap") {
        characteristics &= ~(SPLITERATOR_DISTINCT | SPLITERATOR_SORTED | SPLITERATOR_NONNULL | SPLITERATOR_SIZED | SPLITERATOR_SUBSIZED);
      } else if (operation.kind === "sorted") {
        characteristics |= SPLITERATOR_SORTED | SPLITERATOR_ORDERED;
      }
    }
    if (this.#streamKnownSize(state) === undefined) characteristics &= ~(SPLITERATOR_SIZED | SPLITERATOR_SUBSIZED);
    return characteristics;
  }

  #streamEstimateSize(state: PainlessStreamState): bigint {
    const source = state.source;
    let size = source.sourceKind === "collection"
      ? BigInt(source.values().length)
      : source.sourceKind === "concat"
        ? this.#streamEstimateSize(source.streams[0]) + this.#streamEstimateSize(source.streams[1])
        : source.remaining;
    for (const operation of state.operations) {
      if (operation.kind === "limit") size = size < operation.count ? size : operation.count;
      else if (operation.kind === "skip") size = size > operation.count ? size - operation.count : 0n;
    }
    return size;
  }

  #streamKnownSize(state: PainlessStreamState): bigint | undefined {
    let size = state.source.sourceKind === "collection"
      ? BigInt(state.source.values().length)
      : state.source.sourceKind === "concat"
        ? (() => {
          const left = this.#streamKnownSize(state.source.streams[0]);
          const right = this.#streamKnownSize(state.source.streams[1]);
          return left === undefined || right === undefined ? undefined : left + right;
        })()
        : state.source.remaining;
    if (size === undefined) return undefined;
    for (const operation of state.operations) {
      if (operation.kind === "limit") size = size < operation.count ? size : operation.count;
      else if (operation.kind === "skip") size = size > operation.count ? size - operation.count : 0n;
      else if (operation.kind === "filter" || operation.kind === "distinct") return undefined;
    }
    return size;
  }

  #streamValues(state: PainlessStreamState): IterableIterator<unknown> {
    const source = state.source;
    const interpreter = this;
    const sourceValues = function* (): Generator<unknown> {
      if (source.sourceKind === "collection") {
        const expectedModificationCount = source.modificationCount?.();
        for (const value of source.values()) {
          interpreter.#tick();
          if (expectedModificationCount !== undefined
            && source.modificationCount?.() !== expectedModificationCount) {
            throw scriptError("ConcurrentModificationException");
          }
          if (source.kind === "int") yield Number(value) | 0;
          else if (source.kind === "long") yield painlessLongSeed(value);
          else if (source.kind === "double") yield Number(value);
          else yield value;
          if (expectedModificationCount !== undefined
            && source.modificationCount?.() !== expectedModificationCount) {
            throw scriptError("ConcurrentModificationException");
          }
        }
        return;
      }
      if (source.sourceKind === "range") {
        while (source.remaining > 0n) {
          interpreter.#tick();
          source.remaining -= 1n;
          const value = source.next;
          source.next += 1n;
          yield source.kind === "int" ? Number(value) | 0 : BigInt.asIntN(64, value);
        }
        return;
      }
      if (source.sourceKind === "concat") {
        for (const streamState of source.streams) {
          if (streamState.consumed) throw scriptError("IllegalStateException: stream has already been operated upon or closed");
          streamState.consumed = true;
          yield* interpreter.#streamValues(streamState);
        }
        return;
      }
      while (source.remaining > 0n) {
        interpreter.#tick();
        source.remaining -= 1n;
        if (source.kind === "int") {
          yield source.origin === undefined
            ? painlessRandomNextInt(source.random)
            : painlessRandomNextIntRange(source.random, Number(source.origin), Number(source.bound));
        } else if (source.kind === "long") {
          yield source.origin === undefined
            ? painlessRandomNextLongBigInt(source.random)
            : painlessRandomNextLongRange(source.random, BigInt(source.origin), BigInt(source.bound!));
        } else {
          yield source.origin === undefined
            ? (painlessRandomNextBits(source.random, 26) * 0x8000000 + painlessRandomNextBits(source.random, 27)) / 0x20000000000000
            : painlessRandomNextDoubleRange(source.random, Number(source.origin), Number(source.bound));
        }
      }
    };
    let values: Iterable<unknown> = sourceValues();
    for (const operation of state.operations) {
      const input = values;
      if (operation.kind === "limit") {
        values = {
          *[Symbol.iterator](): Generator<unknown> {
            let emitted = 0n;
            const iterator = input[Symbol.iterator]();
            while (emitted < operation.count) {
              const next = iterator.next();
              if (next.done) return;
              emitted += 1n;
              yield next.value;
            }
          },
        };
      } else if (operation.kind === "skip") {
        values = {
          *[Symbol.iterator](): Generator<unknown> {
            let skipped = 0n;
            for (const value of input) {
              if (skipped < operation.count) skipped += 1n;
              else yield value;
            }
          },
        };
      } else if (operation.kind === "filter") {
        values = {
          *[Symbol.iterator](): Generator<unknown> {
            for (const value of input) {
              if (truthy(interpreter.#invokeCallback(operation.callback, [value]))) yield value;
            }
          },
        };
      } else if (operation.kind === "map") {
        values = {
          *[Symbol.iterator](): Generator<unknown> {
            for (const value of input) {
              const mapped = operation.callback.__painlessStreamCast === true
                ? value
                : interpreter.#invokeCallback(operation.callback, [value]);
              if (operation.valueKind === "int") yield Number(mapped) | 0;
              else if (operation.valueKind === "long") yield painlessLongSeed(mapped);
              else if (operation.valueKind === "double") yield Number(mapped);
              else yield mapped;
            }
          },
        };
      } else if (operation.kind === "flatMap") {
        values = {
          *[Symbol.iterator](): Generator<unknown> {
            for (const value of input) {
              const nested = interpreter.#invokeCallback(operation.callback, [value]);
              if (nested === null || nested === undefined) continue;
              if (!isPainlessStream(nested)) throw scriptError("stream flatMap function must return a stream");
              const nestedState = painlessStreamStates.get(nested)!;
              if (nestedState.consumed || nestedState.linked) {
                throw scriptError("IllegalStateException: stream has already been operated upon or closed");
              }
              nestedState.consumed = true;
              for (const nestedValue of interpreter.#streamValues(nestedState)) {
                if (operation.valueKind === "int") yield Number(nestedValue) | 0;
                else if (operation.valueKind === "long") yield painlessLongSeed(nestedValue);
                else if (operation.valueKind === "double") yield Number(nestedValue);
                else yield nestedValue;
              }
            }
          },
        };
      } else if (operation.kind === "peek") {
        values = {
          *[Symbol.iterator](): Generator<unknown> {
            for (const value of input) {
              interpreter.#invokeCallback(operation.callback, [value]);
              yield value;
            }
          },
        };
      } else if (operation.kind === "distinct") {
        values = {
          *[Symbol.iterator](): Generator<unknown> {
            const seen: unknown[] = [];
            for (const value of input) {
              if (seen.some((candidate) => javaCollectionEquals(candidate, value))) continue;
              seen.push(value);
              yield value;
            }
          },
        };
      } else if (operation.kind === "sorted") {
        const sorted = [...input].sort((left, right) => interpreter.#compareValues(left, right, operation.comparator));
        values = sorted;
      }
    }
    return values[Symbol.iterator]() as IterableIterator<unknown>;
  }

  #spliteratorMethod(spliterator: PainlessSpliteratorValue, method: string, args: unknown[]): unknown {
    const state = painlessSpliteratorStates.get(spliterator);
    if (!state) throw scriptError("invalid Spliterator");
    const nextValue = (): IteratorResult<unknown> => {
      if (state.items) {
        if (state.index >= state.items.length) return { done: true, value: undefined };
        const value = state.items[state.index]!;
        state.index += 1;
        return { done: false, value };
      }
      if (!state.iterator) {
        state.iterator = state.streamState ? this.#streamValues(state.streamState) : [][Symbol.iterator]();
      }
      const next = state.iterator.next();
      if (!next.done) state.index += 1;
      return next;
    };
    const estimateSize = (): bigint => {
      if (state.items) return BigInt(Math.max(0, state.items.length - state.index));
      if (!state.streamState) return 0n;
      const size = this.#streamEstimateSize(state.streamState);
      return size > BigInt(state.index) ? size - BigInt(state.index) : 0n;
    };
    const asLongValue = (value: bigint): number | bigint =>
      value <= BigInt(Number.MAX_SAFE_INTEGER) && value >= BigInt(Number.MIN_SAFE_INTEGER) ? Number(value) : value;
    switch (method) {
      case "characteristics":
        if (args.length !== 0) throw scriptError("Spliterator.characteristics does not accept arguments");
        return state.characteristics;
      case "estimateSize":
        if (args.length !== 0) throw scriptError("Spliterator.estimateSize does not accept arguments");
        return asLongValue(estimateSize());
      case "getExactSizeIfKnown":
        if (args.length !== 0) throw scriptError("Spliterator.getExactSizeIfKnown does not accept arguments");
        return (state.characteristics & SPLITERATOR_SIZED) !== 0 ? asLongValue(estimateSize()) : -1;
      case "hasCharacteristics": {
        if (args.length !== 1) throw scriptError("Spliterator.hasCharacteristics requires one bit mask");
        const mask = Number(args[0]);
        return Number.isInteger(mask) && (state.characteristics & mask) === mask;
      }
      case "getComparator":
        if (args.length !== 0) throw scriptError("Spliterator.getComparator does not accept arguments");
        if ((state.characteristics & SPLITERATOR_SORTED) === 0) throw scriptError("IllegalStateException: spliterator is not sorted");
        return state.comparator ?? null;
      case "tryAdvance": {
        if (args.length !== 1 || !isRecord(args[0])) throw scriptError("Spliterator.tryAdvance requires a consumer");
        const next = nextValue();
        if (next.done) return false;
        this.#invokeCallback(args[0], [next.value]);
        return true;
      }
      case "forEachRemaining": {
        if (args.length !== 1 || !isRecord(args[0])) throw scriptError("Spliterator.forEachRemaining requires a consumer");
        for (let next = nextValue(); !next.done; next = nextValue()) this.#invokeCallback(args[0], [next.value]);
        return undefined;
      }
      case "trySplit": {
        if (args.length !== 0) throw scriptError("Spliterator.trySplit does not accept arguments");
        const remaining: unknown[] = [];
        for (let next = nextValue(); !next.done; next = nextValue()) remaining.push(next.value);
        if (remaining.length < 2) {
          state.items = remaining;
          state.index = 0;
          return null;
        }
        const splitIndex = Math.floor(remaining.length / 2);
        state.items = remaining;
        state.index = splitIndex;
        return createPainlessSpliterator(
          state.characteristics,
          undefined,
          remaining.slice(0, splitIndex),
          state.comparator,
        );
      }
      default:
        throw scriptError(`Spliterator method [${method}] is not available`);
    }
  }

  #summaryStatisticsMethod(statistics: PainlessSummaryStatisticsValue, method: string, args: unknown[]): unknown {
    const state = painlessSummaryStatisticsStates.get(statistics);
    if (!state) throw scriptError("invalid summary statistics value");
    const requireArity = (count: number): void => {
      if (args.length !== count) throw scriptError(`summary statistics method [${method}] requires ${count} argument${count === 1 ? "" : "s"}`);
    };
    switch (method) {
      case "getCount":
        requireArity(0);
        return state.count;
      case "getSum":
        requireArity(0);
        return state.sum;
      case "getMin":
        requireArity(0);
        return state.min;
      case "getMax":
        requireArity(0);
        return state.max;
      case "getAverage":
        requireArity(0);
        return state.count === 0n ? 0 : Number(state.sum) / Number(state.count);
      case "combine": {
        requireArity(1);
        if (!isPainlessSummaryStatistics(args[0])) throw scriptError("summary statistics combine requires a matching summary statistics value");
        const other = painlessSummaryStatisticsStates.get(args[0])!;
        if (state.kind !== other.kind) throw scriptError("summary statistics combine requires matching types");
        if (state.kind === "double") state.sum = Number(state.sum) + Number(other.sum);
        else state.sum = BigInt.asIntN(64, BigInt(state.sum) + BigInt(other.sum));
        if (other.kind === "int") {
          state.min = Math.min(Number(state.min), Number(other.min));
          state.max = Math.max(Number(state.max), Number(other.max));
        } else if (other.kind === "long") {
          state.min = BigInt(state.min) < BigInt(other.min) ? state.min : other.min;
          state.max = BigInt(state.max) > BigInt(other.max) ? state.max : other.max;
        } else {
          state.min = Math.min(Number(state.min), Number(other.min));
          state.max = Math.max(Number(state.max), Number(other.max));
        }
        state.count += other.count;
        return undefined;
      }
      case "toString":
        requireArity(0);
        return javaString(statistics);
      default:
        throw scriptError(`summary statistics method [${method}] is not available`);
    }
  }

  #stringMethod(receiver: string, method: string, args: unknown[]): unknown {
    switch (method) {
      case "length": return receiver.length;
      case "isEmpty": return receiver.length === 0;
      case "equals": return receiver === String(args[0]);
      case "equalsIgnoreCase": return javaStringCompareIgnoreCase(receiver, String(args[0])) === 0;
      case "contains": return receiver.includes(String(args[0]));
      case "charAt": {
        const index = Number(args[0]);
        if (!Number.isInteger(index) || index < 0 || index >= receiver.length) throw scriptError(`string index [${index}] is out of bounds`);
        return receiver.charCodeAt(index);
      }
      case "codePointAt": {
        const index = Number(args[0]);
        if (!Number.isInteger(index) || index < 0 || index >= receiver.length) throw scriptError(`string index [${index}] is out of bounds`);
        return receiver.codePointAt(index)!;
      }
      case "codePointBefore": {
        const index = Number(args[0]);
        if (!Number.isInteger(index) || index <= 0 || index > receiver.length) throw scriptError(`string index [${index}] is out of bounds`);
        const previous = index - 1;
        const codeUnit = receiver.charCodeAt(previous);
        if (codeUnit >= 0xdc00 && codeUnit <= 0xdfff && previous > 0) {
          const high = receiver.charCodeAt(previous - 1);
          if (high >= 0xd800 && high <= 0xdbff) return ((high - 0xd800) << 10) + codeUnit - 0xdc00 + 0x10000;
        }
        return codeUnit;
      }
      case "codePointCount": {
        const begin = Number(args[0]);
        const end = Number(args[1]);
        if (!Number.isInteger(begin) || !Number.isInteger(end) || begin < 0 || end > receiver.length || begin > end) {
          throw scriptError(`string range [${begin}, ${end}) is out of bounds`);
        }
        let count = 0;
        for (let index = begin; index < end; count += 1) {
          const codeUnit = receiver.charCodeAt(index);
          const next = index + 1 < end ? receiver.charCodeAt(index + 1) : -1;
          index += codeUnit >= 0xd800 && codeUnit <= 0xdbff && next >= 0xdc00 && next <= 0xdfff ? 2 : 1;
        }
        return count;
      }
      case "offsetByCodePoints": {
        let index = Number(args[0]);
        let codePoints = Number(args[1]);
        if (!Number.isInteger(index) || !Number.isInteger(codePoints) || index < 0 || index > receiver.length) {
          throw scriptError(`string index [${index}] or code point offset [${codePoints}] is out of bounds`);
        }
        while (codePoints > 0) {
          if (index >= receiver.length) throw scriptError(`string index [${index}] or code point offset is out of bounds`);
          const codePoint = receiver.codePointAt(index)!;
          index += codePoint > 0xffff ? 2 : 1;
          codePoints -= 1;
        }
        while (codePoints < 0) {
          if (index <= 0) throw scriptError(`string index [${index}] or code point offset is out of bounds`);
          const codeUnit = receiver.charCodeAt(index - 1);
          if (codeUnit >= 0xdc00 && codeUnit <= 0xdfff && index > 1) {
            const high = receiver.charCodeAt(index - 2);
            index -= high >= 0xd800 && high <= 0xdbff ? 2 : 1;
          } else {
            index -= 1;
          }
          codePoints += 1;
        }
        return index;
      }
      case "compareTo": return javaStringCompare(receiver, String(args[0]));
      case "compareToIgnoreCase": return javaStringCompareIgnoreCase(receiver, String(args[0]));
      case "concat": return receiver + String(args[0]);
      case "contentEquals": return receiver === String(args[0]);
      case "startsWith": {
        const offset = args[1] === undefined ? 0 : Number(args[1]);
        return Number.isInteger(offset) && offset >= 0 && receiver.startsWith(String(args[0]), offset);
      }
      case "endsWith": return receiver.endsWith(String(args[0]));
      case "indexOf": return receiver.indexOf(String(args[0]), args[1] === undefined ? 0 : Number(args[1]));
      case "lastIndexOf": return receiver.lastIndexOf(String(args[0]), args[1] === undefined ? receiver.length : Number(args[1]));
      case "substring": return args.length > 1 ? receiver.substring(Number(args[0]), Number(args[1])) : receiver.substring(Number(args[0]));
      case "subSequence": return args.length > 1 ? receiver.substring(Number(args[0]), Number(args[1])) : receiver.substring(Number(args[0]));
      case "regionMatches": {
        const ignoreCase = typeof args[0] === "boolean";
        const thisOffset = Number(args[ignoreCase ? 1 : 0]);
        const other = String(args[ignoreCase ? 2 : 1]);
        const otherOffset = Number(args[ignoreCase ? 3 : 2]);
        const length = Number(args[ignoreCase ? 4 : 3]);
        if (![thisOffset, otherOffset, length].every(Number.isInteger) || thisOffset < 0 || otherOffset < 0 || length < 0
          || thisOffset + length > receiver.length || otherOffset + length > other.length) return false;
        const left = receiver.slice(thisOffset, thisOffset + length);
        const right = other.slice(otherOffset, otherOffset + length);
        return ignoreCase ? javaStringCompareIgnoreCase(left, right) === 0 : left === right;
      }
      case "getChars": {
        const begin = Number(args[0]);
        const end = Number(args[1]);
        const destination = args[2];
        const destinationBegin = Number(args[3]);
        if (!Array.isArray(destination)) throw scriptError("getChars requires a character array destination");
        if (![begin, end, destinationBegin].every(Number.isInteger) || begin < 0 || end > receiver.length || begin > end
          || destinationBegin < 0 || destinationBegin + end - begin > destination.length) {
          throw scriptError(`string range [${begin}, ${end}) or destination offset [${destinationBegin}] is out of bounds`);
        }
        for (let index = begin; index < end; index += 1) destination[destinationBegin + index - begin] = receiver.charCodeAt(index);
        return undefined;
      }
      case "toCharArray": return Array.from({ length: receiver.length }, (_, index) => receiver.charCodeAt(index));
      case "toLowerCase": return args[0] && isRecord(args[0]) && typeof args[0].locale === "string"
        ? receiver.toLocaleLowerCase(args[0].locale)
        : receiver.toLowerCase();
      case "toUpperCase": return args[0] && isRecord(args[0]) && typeof args[0].locale === "string"
        ? receiver.toLocaleUpperCase(args[0].locale)
        : receiver.toUpperCase();
      case "trim": return receiver.replace(/^[\u0000-\u0020]+|[\u0000-\u0020]+$/gu, "");
      case "strip": return receiver.trim();
      case "replace": return receiver.replaceAll(String(args[0]), String(args[1]));
      case "replaceAll": return receiver.replace(compileSafeRegex(String(args[0]), "gu", "Painless regex"), String(args[1]));
      case "split": return receiver.split(String(args[0]));
      case "splitOnToken": {
        const token = String(args[0]);
        if (receiver.length === 0 || token.length === 0 || receiver.length < token.length) return [receiver];
        const limit = args[1] === undefined ? -1 : Number(args[1]);
        const pieces: string[] = [];
        let position = 0;
        while (limit < 1 || pieces.length < limit - 1) {
          const next = receiver.indexOf(token, position);
          if (next < 0) break;
          pieces.push(receiver.slice(position, next));
          position = next + token.length;
        }
        pieces.push(receiver.slice(position));
        return pieces;
      }
      case "matches": {
        const pattern = String(args[0]);
        const automaton = compileSimplePainlessRegex(pattern);
        return automaton ? automaton.test(receiver) : compileSafeRegex(`^(?:${pattern})$`, "u", "Painless regex").test(receiver);
      }
      case "toString": return receiver;
      case "getBytes": return [...new TextEncoder().encode(receiver)];
      default: throw scriptError(`string method [${method}] is not available`);
    }
  }

  #iteratorMethod(iterator: PainlessIteratorValue, method: string, args: unknown[]): unknown {
    const items = (): unknown[] => painlessIteratorItems(iterator);
    const hasNext = (): boolean => {
      if (iterator.source.kind !== "stream") return iterator.index < items().length;
      const source = iterator.source;
      if (!source.iterator) source.iterator = this.#streamValues(source.stream);
      if (!source.buffered) source.buffered = source.iterator.next();
      return !source.buffered.done;
    };
    const checkForModification = (): void => {
      if (iterator.source.kind === "list"
        && iterator.expectedModCount !== painlessListModificationCount(iterator.source.list)) {
        throw scriptError("ConcurrentModificationException: list changed outside the iterator");
      }
    };
    const updateExpectedModCount = (): void => {
      if (iterator.source.kind === "list") iterator.expectedModCount = painlessListModificationCount(iterator.source.list);
    };
    const advance = (): unknown => {
      checkForModification();
      if (iterator.source.kind === "stream") {
        if (!hasNext()) throw scriptError("NoSuchElementException: iterator has no next element");
        const source = iterator.source;
        const next = source.buffered!;
        delete source.buffered;
        iterator.lastReturned = iterator.index;
        iterator.lastValue = next.value;
        iterator.index += 1;
        return next.value;
      }
      const values = items();
      if (iterator.index >= values.length) throw scriptError("NoSuchElementException: iterator has no next element");
      const value = values[iterator.index];
      iterator.lastReturned = iterator.index;
      iterator.lastValue = value;
      iterator.index += 1;
      return value;
    };

    if (iterator.kind === "enumeration") {
      switch (method) {
        case "hasMoreElements": return iterator.index < items().length;
        case "nextElement": return advance();
        default: throw scriptError(`enumeration method [${method}] is not available`);
      }
    }

    switch (method) {
      case "hasNext": return hasNext();
      case "next": return advance();
      case "nextInt": case "nextLong": case "nextDouble": {
        const expectedKind = method === "nextInt" ? "int" : method === "nextLong" ? "long" : "double";
        if (iterator.streamKind !== expectedKind) throw scriptError(`${method} is only available on ${expectedKind} stream iterators`);
        return advance();
      }
      case "remove": {
        checkForModification();
        if (iterator.lastReturned < 0) throw scriptError("IllegalStateException: next() has not been called or remove() was already called");
        if (iterator.source.kind === "list") {
          const physicalIndex = iterator.reverse
            ? painlessListSize(iterator.source.list) - 1 - iterator.lastReturned
            : iterator.lastReturned;
          painlessListSplice(iterator.source.list, physicalIndex, 1);
          updateExpectedModCount();
        } else if (iterator.source.kind === "set") {
          const set = iterator.source.set;
          if (isPainlessSetView(set)) {
            if (set.readOnly !== false) throw scriptError("unmodifiable set");
            this.#setMethod(set, "remove", [iterator.lastValue]);
          } else {
            if (painlessReadOnlyCollections.has(set)) throw scriptError("unmodifiable set");
            const source = painlessSetSource(set);
            for (const value of source) {
              if (javaCollectionEquals(value, iterator.lastValue)) {
                source.delete(value);
                break;
              }
            }
          }
        } else {
          throw scriptError("UnsupportedOperationException: iterator does not support remove");
        }
        if (iterator.lastReturned < iterator.index) iterator.index -= 1;
        iterator.lastReturned = -1;
        delete iterator.lastValue;
        return undefined;
      }
      case "forEachRemaining": {
        if (args.length !== 1) throw scriptError("forEachRemaining requires a consumer");
        while (hasNext()) this.#invokeCallback(args[0] as Record<string, unknown>, [advance()]);
        return undefined;
      }
      case "hasPrevious":
        if (iterator.kind !== "listIterator") throw scriptError("hasPrevious is only available on a list iterator");
        return iterator.index > 0;
      case "nextIndex":
        if (iterator.kind !== "listIterator") throw scriptError("nextIndex is only available on a list iterator");
        return iterator.index;
      case "previousIndex":
        if (iterator.kind !== "listIterator") throw scriptError("previousIndex is only available on a list iterator");
        return iterator.index - 1;
      case "add": {
        if (iterator.kind !== "listIterator") throw scriptError("add is only available on a list iterator");
        if (args.length !== 1) throw scriptError("list iterator add requires a value");
        if (iterator.source.kind !== "list") throw scriptError("UnsupportedOperationException: list iterator is immutable");
        checkForModification();
        painlessListSplice(iterator.source.list, iterator.index, 0, [args[0]]);
        updateExpectedModCount();
        iterator.index += 1;
        iterator.lastReturned = -1;
        delete iterator.lastValue;
        return undefined;
      }
      case "set": {
        if (iterator.kind !== "listIterator") throw scriptError("set is only available on a list iterator");
        if (args.length !== 1) throw scriptError("list iterator set requires a value");
        if (iterator.source.kind !== "list") throw scriptError("UnsupportedOperationException: list iterator is immutable");
        checkForModification();
        if (iterator.lastReturned < 0) throw scriptError("IllegalStateException: there is no last returned element to set");
        painlessListSet(iterator.source.list, iterator.lastReturned, args[0]);
        iterator.lastValue = args[0];
        return undefined;
      }
      default: throw scriptError(`iterator method [${method}] is not available`);
    }
  }

  #arrayDequeMethod(deque: PainlessArrayDequeValue, method: string, args: unknown[]): unknown {
    const values = painlessArrayDequeItems(deque);
    const requireArity = (count: number): void => {
      if (args.length !== count) throw scriptError(`ArrayDeque.${method} requires ${count} argument${count === 1 ? "" : "s"}`);
    };
    const ensureElement = (value: unknown): void => {
      if (value === null || value === undefined) throw scriptError("NullPointerException: ArrayDeque does not accept null elements");
    };
    const removeAt = (index: number): unknown => painlessListSplice(values, index, 1)[0];
    const removeOccurrence = (value: unknown, last: boolean): boolean => {
      const index = last
        ? values.findLastIndex((candidate) => javaCollectionEquals(candidate, value))
        : values.findIndex((candidate) => javaCollectionEquals(candidate, value));
      if (index < 0) return false;
      removeAt(index);
      return true;
    };
    const requireFirst = (): unknown => {
      if (values.length === 0) throw scriptError("NoSuchElementException: ArrayDeque is empty");
      return values[0];
    };
    const requireLast = (): unknown => {
      if (values.length === 0) throw scriptError("NoSuchElementException: ArrayDeque is empty");
      return values.at(-1);
    };
    switch (method) {
      case "size": requireArity(0); return values.length;
      case "isEmpty": requireArity(0); return values.length === 0;
      case "contains": requireArity(1); return values.some((value) => javaCollectionEquals(value, args[0]));
      case "containsAll": {
        requireArity(1);
        return painlessCollectionItems(args[0], method).every((candidate) => values.some((value) => javaCollectionEquals(value, candidate)));
      }
      case "addFirst": case "push": case "offerFirst": {
        requireArity(1);
        ensureElement(args[0]);
        painlessListSplice(values, 0, 0, [args[0]]);
        return method === "offerFirst" ? true : undefined;
      }
      case "addLast": case "add": case "offerLast": case "offer": {
        requireArity(1);
        ensureElement(args[0]);
        painlessListSplice(values, values.length, 0, [args[0]]);
        return method === "offerLast" || method === "offer" || method === "add" ? true : undefined;
      }
      case "addAll": {
        requireArity(1);
        if (args[0] === null || args[0] === undefined) throw scriptError("NullPointerException: ArrayDeque.addAll requires a collection");
        const additions = [...painlessCollectionItems(args[0], method)];
        if (additions.some((value) => value === null || value === undefined)) throw scriptError("NullPointerException: ArrayDeque does not accept null elements");
        if (additions.length === 0) return false;
        painlessListSplice(values, values.length, 0, additions);
        return true;
      }
      case "getFirst": case "element": requireArity(0); return requireFirst();
      case "getLast": requireArity(0); return requireLast();
      case "peekFirst": case "peek": requireArity(0); return values[0] ?? null;
      case "peekLast": requireArity(0); return values.at(-1) ?? null;
      case "pollFirst": case "poll": requireArity(0); return values.length === 0 ? null : removeAt(0);
      case "pollLast": requireArity(0); return values.length === 0 ? null : removeAt(values.length - 1);
      case "removeFirst": case "pop": case "remove":
        if (args.length === 1) return removeOccurrence(args[0], false);
        requireArity(0);
        requireFirst();
        return removeAt(0);
      case "removeLast":
        requireArity(0);
        requireLast();
        return removeAt(values.length - 1);
      case "removeFirstOccurrence": case "removeLastOccurrence":
        requireArity(1);
        return removeOccurrence(args[0], method === "removeLastOccurrence");
      case "removeAll": case "retainAll": {
        requireArity(1);
        const candidates = painlessCollectionItems(args[0], method);
        const original = [...values];
        const retained = original.filter((value) => candidates.some((candidate) => javaCollectionEquals(candidate, value)) === (method === "retainAll"));
        if (retained.length === original.length) return false;
        painlessListSplice(values, 0, values.length, retained);
        return true;
      }
      case "removeIf": {
        requireArity(1);
        if (!isRecord(args[0])) throw scriptError("ArrayDeque.removeIf requires a predicate");
        const expectedModCount = painlessListModificationCount(values);
        const retained = values.filter((value) => {
          const remove = truthy(this.#invokeCallback(args[0] as Record<string, unknown>, [value]));
          if (expectedModCount !== painlessListModificationCount(values)) throw scriptError("ConcurrentModificationException");
          return !remove;
        });
        if (retained.length === values.length) return false;
        painlessListSplice(values, 0, values.length, retained);
        return true;
      }
      case "clear":
        requireArity(0);
        if (values.length > 0) painlessListSplice(values, 0, values.length);
        return undefined;
      case "forEach": {
        requireArity(1);
        if (!isRecord(args[0])) throw scriptError("ArrayDeque.forEach requires a consumer");
        const expectedModCount = painlessListModificationCount(values);
        for (const value of [...values]) {
          this.#invokeCallback(args[0], [value]);
          if (expectedModCount !== painlessListModificationCount(values)) throw scriptError("ConcurrentModificationException");
        }
        return undefined;
      }
      case "iterator":
        requireArity(0);
        return painlessIterator("iterator", { kind: "list", list: values });
      case "descendingIterator":
        requireArity(0);
        return painlessIterator("iterator", { kind: "list", list: values }, 0, undefined, true);
      case "toArray": {
        if (args.length > 1) throw scriptError("ArrayDeque.toArray accepts at most one array");
        const result = [...values];
        if (args.length === 0) return result;
        const destination = Array.isArray(args[0]) || isPainlessListView(args[0]) ? args[0] as PainlessList : undefined;
        if (!destination) throw scriptError("ArrayDeque.toArray requires an array destination");
        if (painlessListSize(destination) < result.length) return result;
        result.forEach((value, index) => painlessListSet(destination, index, value));
        if (painlessListSize(destination) > result.length) painlessListSet(destination, result.length, null);
        return destination;
      }
      case "stream": case "spliterator": {
        requireArity(0);
        const stream = this.#collectionStream(
          () => values,
          () => painlessListModificationCount(values),
          "object",
          SPLITERATOR_ORDERED | SPLITERATOR_SIZED | SPLITERATOR_SUBSIZED | SPLITERATOR_NONNULL,
        );
        return method === "stream" ? stream : this.#streamMethod(stream, "spliterator", []);
      }
      case "clone":
        requireArity(0);
        return createPainlessArrayDeque(values);
      default: throw scriptError(`ArrayDeque method [${method}] is not available`);
    }
  }

  #bitSetStaticMethod(method: string, args: unknown[]): unknown {
    if (method !== "valueOf") throw scriptError(`BitSet method [${method}] is not available`);
    if (args.length !== 1 || !Array.isArray(args[0])) throw scriptError("BitSet.valueOf requires a long array");
    return painlessBitSetValueOf(args[0]);
  }

  #bitSetMethod(bitSet: PainlessBitSetValue, method: string, args: unknown[]): unknown {
    const state = painlessBitSetState(bitSet);
    const requireArity = (count: number): void => {
      if (args.length !== count) throw scriptError(`BitSet.${method} requires ${count} argument${count === 1 ? "" : "s"}`);
    };
    const requireOtherBitSet = (): PainlessBitSetState => {
      if (!isPainlessBitSet(args[0])) throw scriptError(`ClassCastException: BitSet.${method} requires a BitSet`);
      return painlessBitSetState(args[0]);
    };
    const setBit = (index: number, value: boolean): void => {
      const wordIndex = index >>> 6;
      const mask = 1n << BigInt(index & 63);
      if (value) {
        painlessBitSetEnsureCapacity(state, wordIndex + 1);
        state.words[wordIndex] = (state.words[wordIndex] ?? 0n) | mask;
        state.wordsInUse = Math.max(state.wordsInUse, wordIndex + 1);
      } else if (wordIndex < state.wordsInUse) {
        state.words[wordIndex] = state.words[wordIndex]! & ~mask;
        painlessBitSetUpdateWordsInUse(state);
      }
    };
    switch (method) {
      case "set": {
        if (args.length === 1) {
          setBit(painlessBitSetCheckIndex(args[0]), true);
          return undefined;
        }
        if (args.length !== 2 && args.length !== 3) throw scriptError("BitSet.set requires one, two, or three arguments");
        const [fromIndex, toIndex] = painlessBitSetCheckRange(args[0], args[1]);
        painlessBitSetApplyRange(state, fromIndex, toIndex, args.length === 3 && !truthy(args[2]) ? "clear" : "set");
        return undefined;
      }
      case "clear": {
        if (args.length === 0) {
          state.words.fill(0n);
          state.wordsInUse = 0;
          return undefined;
        }
        if (args.length === 1) {
          setBit(painlessBitSetCheckIndex(args[0]), false);
          return undefined;
        }
        requireArity(2);
        const [fromIndex, toIndex] = painlessBitSetCheckRange(args[0], args[1]);
        painlessBitSetApplyRange(state, fromIndex, toIndex, "clear");
        return undefined;
      }
      case "flip": {
        if (args.length !== 1 && args.length !== 2) throw scriptError("BitSet.flip requires one or two arguments");
        const [fromIndex, toIndex] = args.length === 1
          ? [painlessBitSetCheckIndex(args[0]), painlessBitSetCheckIndex(args[0]) + 1]
          : painlessBitSetCheckRange(args[0], args[1]);
        painlessBitSetApplyRange(state, fromIndex, toIndex, "flip");
        return undefined;
      }
      case "and": {
        requireArity(1);
        const other = requireOtherBitSet();
        for (let index = 0; index < state.wordsInUse; index += 1) {
          state.words[index] = index < other.wordsInUse ? state.words[index]! & other.words[index]! : 0n;
        }
        painlessBitSetUpdateWordsInUse(state);
        return undefined;
      }
      case "andNot": {
        requireArity(1);
        const other = requireOtherBitSet();
        const limit = Math.min(state.wordsInUse, other.wordsInUse);
        for (let index = 0; index < limit; index += 1) state.words[index] = state.words[index]! & ~other.words[index]!;
        painlessBitSetUpdateWordsInUse(state);
        return undefined;
      }
      case "or": case "xor": {
        requireArity(1);
        const other = requireOtherBitSet();
        if (other.wordsInUse > state.wordsInUse) {
          painlessBitSetEnsureCapacity(state, other.wordsInUse);
          state.wordsInUse = other.wordsInUse;
        }
        for (let index = 0; index < other.wordsInUse; index += 1) {
          state.words[index] = method === "or" ? state.words[index]! | other.words[index]! : state.words[index]! ^ other.words[index]!;
        }
        painlessBitSetUpdateWordsInUse(state);
        return undefined;
      }
      case "intersects": {
        requireArity(1);
        const other = requireOtherBitSet();
        const limit = Math.min(state.wordsInUse, other.wordsInUse);
        for (let index = 0; index < limit; index += 1) {
          if ((state.words[index]! & other.words[index]!) !== 0n) return true;
        }
        return false;
      }
      case "cardinality": requireArity(0); return painlessBitSetCardinality(state);
      case "isEmpty": requireArity(0); return state.wordsInUse === 0;
      case "length": requireArity(0); return painlessBitSetLength(state);
      case "size": requireArity(0); return state.words.length * 64;
      case "nextSetBit": {
        requireArity(1);
        const fromIndex = painlessBitSetCheckIndex(args[0]);
        let wordIndex = fromIndex >>> 6;
        if (wordIndex >= state.wordsInUse) return -1;
        let word = state.words[wordIndex]! & (0xffffffffffffffffn << BigInt(fromIndex & 63));
        while (true) {
          if (word !== 0n) return wordIndex * 64 + painlessBitSetLowestBitIndex(word);
          wordIndex += 1;
          if (wordIndex >= state.wordsInUse) return -1;
          word = state.words[wordIndex]!;
        }
      }
      case "nextClearBit": {
        requireArity(1);
        const fromIndex = painlessBitSetCheckIndex(args[0]);
        let wordIndex = fromIndex >>> 6;
        if (wordIndex >= state.wordsInUse) return fromIndex;
        let word = ~state.words[wordIndex]! & (0xffffffffffffffffn << BigInt(fromIndex & 63)) & 0xffffffffffffffffn;
        while (word === 0n) {
          wordIndex += 1;
          if (wordIndex >= state.wordsInUse) return wordIndex * 64;
          word = ~state.words[wordIndex]! & 0xffffffffffffffffn;
        }
        return wordIndex * 64 + painlessBitSetLowestBitIndex(word);
      }
      case "previousSetBit": {
        requireArity(1);
        const fromIndex = Number(args[0]);
        if (!Number.isInteger(fromIndex) || fromIndex < -1 || fromIndex > 0x7fffffff) {
          throw scriptError(`IndexOutOfBoundsException: fromIndex < -1 or too large: ${String(args[0])}`);
        }
        if (fromIndex === -1 || state.wordsInUse === 0) return -1;
        let wordIndex = Math.min(fromIndex >>> 6, state.wordsInUse - 1);
        let word = state.words[wordIndex]!;
        if ((fromIndex >>> 6) < state.wordsInUse) word &= (1n << BigInt((fromIndex & 63) + 1)) - 1n;
        while (word === 0n) {
          if (wordIndex === 0) return -1;
          wordIndex -= 1;
          word = state.words[wordIndex]!;
        }
        return wordIndex * 64 + painlessBitSetHighestBitIndex(word);
      }
      case "previousClearBit": {
        requireArity(1);
        const fromIndex = Number(args[0]);
        if (!Number.isInteger(fromIndex) || fromIndex < -1 || fromIndex > 0x7fffffff) {
          throw scriptError(`IndexOutOfBoundsException: fromIndex < -1 or too large: ${String(args[0])}`);
        }
        if (fromIndex === -1) return -1;
        let wordIndex = fromIndex >>> 6;
        if (wordIndex >= state.words.length || wordIndex >= state.wordsInUse) return fromIndex;
        let word = ~state.words[wordIndex]! & ((1n << BigInt((fromIndex & 63) + 1)) - 1n);
        while (word === 0n) {
          if (wordIndex === 0) return -1;
          wordIndex -= 1;
          word = ~painlessBitSetWord(state, wordIndex) & 0xffffffffffffffffn;
        }
        return wordIndex * 64 + painlessBitSetHighestBitIndex(word);
      }
      case "toByteArray": requireArity(0); return painlessBitSetByteArray(state);
      case "toLongArray": requireArity(0); return painlessBitSetLongArray(state);
      case "clone": {
        requireArity(0);
        const clone = createPainlessBitSet(state.words.length, state.sizeIsSticky);
        const cloneState = painlessBitSetState(clone);
        cloneState.words = [...state.words];
        cloneState.wordsInUse = state.wordsInUse;
        return clone;
      }
      default: throw scriptError(`BitSet method [${method}] is not available`);
    }
  }

  #lifoQueueMethod(queue: PainlessLifoQueueValue, method: string, args: unknown[]): unknown {
    const deque = painlessLifoQueueDeque(queue);
    switch (method) {
      case "add":
        if (args.length !== 1) throw scriptError("Queue.add requires one element");
        this.#arrayDequeMethod(deque, "addFirst", args);
        return true;
      case "offer":
        if (args.length !== 1) throw scriptError("Queue.offer requires one element");
        return this.#arrayDequeMethod(deque, "offerFirst", args);
      case "remove": return args.length === 0
        ? this.#arrayDequeMethod(deque, "removeFirst", [])
        : this.#arrayDequeMethod(deque, "remove", args);
      case "poll": return this.#arrayDequeMethod(deque, "pollFirst", args);
      case "element": return this.#arrayDequeMethod(deque, "getFirst", args);
      case "peek": return this.#arrayDequeMethod(deque, "peekFirst", args);
      case "addAll": {
        if (args.length !== 1 || args[0] === null || args[0] === undefined) {
          throw scriptError("NullPointerException: Queue.addAll requires a collection");
        }
        const additions = [...painlessCollectionItems(args[0], method)];
        for (const value of additions) this.#arrayDequeMethod(deque, "addFirst", [value]);
        return additions.length > 0;
      }
      case "size": case "isEmpty": case "contains": case "containsAll": case "removeAll": case "retainAll":
      case "removeIf": case "clear": case "forEach": case "iterator": case "toArray": case "stream": case "spliterator":
        return this.#arrayDequeMethod(deque, method, args);
      default: throw scriptError(`LIFO queue method [${method}] is not available`);
    }
  }

  #arrayMethod(receiver: PainlessList, method: string, args: unknown[]): unknown {
    const size = (): number => painlessListSize(receiver);
    const snapshot = (): unknown[] => painlessListSnapshot(receiver);
    switch (method) {
      case "size": case "length": case "getLength": return size();
      case "isEmpty": return size() === 0;
      case "contains": return snapshot().some((value) => javaCollectionEquals(value, args[0]));
      case "containsAll": return painlessCollectionItems(args[0], method).every((candidate) => snapshot().some((value) => javaCollectionEquals(value, candidate)));
      case "get": {
        const index = Number(args[0]);
        return painlessListGet(receiver, index);
      }
      case "set": {
        const index = Number(args[0]);
        return painlessListSet(receiver, index, args[1]);
      }
      case "add": {
        if (args.length > 1) {
          const index = Number(args[0]);
          if (!Number.isInteger(index) || index < 0 || index > size()) throw scriptError(`list index [${index}] is out of bounds`);
          painlessListSplice(receiver, index, 0, [args[1]]);
          return undefined;
        }
        painlessListSplice(receiver, size(), 0, [args[0]]);
        return true;
      }
      case "addAll": {
        const indexed = args.length > 1;
        const index = indexed ? Number(args[0]) : size();
        if (!Number.isInteger(index) || index < 0 || index > size()) throw scriptError(`list index [${index}] is out of bounds`);
        const values = [...painlessCollectionItems(args[indexed ? 1 : 0], method)];
        if (values.length === 0) return false;
        painlessListSplice(receiver, index, 0, values);
        return true;
      }
      case "remove": {
        if (typeof args[0] === "number") {
          const index = Number(args[0]);
          return painlessListSplice(receiver, index, 1)[0];
        }
        const index = snapshot().findIndex((value) => javaCollectionEquals(value, args[0]));
        if (index < 0) return false;
        painlessListSplice(receiver, index, 1);
        return true;
      }
      case "removeAll": case "retainAll": {
        const candidates = painlessCollectionItems(args[0], method);
        const retain = method === "retainAll";
        const original = snapshot();
        const kept = original.filter((value) => candidates.some((candidate) => javaCollectionEquals(value, candidate)) === retain);
        const changed = kept.length !== original.length;
        if (changed) painlessListSplice(receiver, 0, original.length, kept);
        return changed;
      }
      case "clear": if (size() > 0) painlessListSplice(receiver, 0, size()); return undefined;
      case "indexOf": return snapshot().findIndex((value) => javaCollectionEquals(value, args[0]));
      case "lastIndexOf": {
        return snapshot().findLastIndex((value) => javaCollectionEquals(value, args[0]));
      }
      case "subList": return painlessListSubList(receiver, Number(args[0]), Number(args[1]));
      case "sort": {
        const values = snapshot();
        values.sort((left, right) => this.#compareValues(left, right, args[0]));
        values.forEach((value, index) => painlessListSet(receiver, index, value));
        return receiver;
      }
      case "removeIf": {
        if (args.length !== 1) throw scriptError("removeIf requires a predicate");
        const original = snapshot();
        const kept = original.filter((value) => !truthy(this.#invokeCallback(args[0] as Record<string, unknown>, [value])));
        if (kept.length !== original.length) painlessListSplice(receiver, 0, original.length, kept);
        return kept.length !== original.length;
      }
      case "replaceAll": {
        if (args.length !== 1) throw scriptError("replaceAll requires an operator");
        const values = snapshot().map((value) => this.#invokeCallback(args[0] as Record<string, unknown>, [value]));
        values.forEach((value, index) => painlessListSet(receiver, index, value));
        return undefined;
      }
      case "forEach": {
        if (args.length !== 1) throw scriptError("forEach requires a consumer");
        for (const value of snapshot()) this.#invokeCallback(args[0] as Record<string, unknown>, [value]);
        return undefined;
      }
      case "toArray": return snapshot();
      case "stream": return this.#collectionStream(snapshot, () => painlessListModificationCount(receiver));
      case "iterator": return painlessIterator("iterator", { kind: "list", list: receiver });
      case "listIterator": {
        const index = args.length === 0 ? 0 : Number(args[0]);
        if (!Number.isInteger(index) || index < 0 || index > size()) throw scriptError(`list iterator index [${index}] is out of bounds`);
        return painlessIterator("listIterator", { kind: "list", list: receiver }, index);
      }
      default: throw scriptError(`list method [${method}] is not available`);
    }
  }

  #mapMethod(receiver: PainlessMap, method: string, args: unknown[]): unknown {
    return this.#mapOperations(receiver, method, args);
  }

  #compareValues(left: unknown, right: unknown, comparator?: unknown): number {
    if (isPainlessComparator(comparator)) {
      const leftNull = left === null || left === undefined;
      const rightNull = right === null || right === undefined;
      let natural: number;
      if (comparator.nullOrder === "first" || comparator.nullOrder === "last") {
        if (leftNull || rightNull) {
          if (leftNull && rightNull) return 0;
          return leftNull === (comparator.nullOrder === "first") ? -1 : 1;
        }
        if (comparator.nullComparator === true) natural = 0;
        else natural = Number.NaN;
      } else {
        natural = Number.NaN;
      }
      if (Number.isNaN(natural) && isRecord(comparator.keyExtractor)) {
        const leftKey = this.#invokeCallback(comparator.keyExtractor, [left]);
        const rightKey = this.#invokeCallback(comparator.keyExtractor, [right]);
        if (comparator.keyKind === "int") {
          const leftNumber = Math.trunc(Number(leftKey));
          const rightNumber = Math.trunc(Number(rightKey));
          natural = leftNumber < rightNumber ? -1 : leftNumber > rightNumber ? 1 : 0;
        } else if (comparator.keyKind === "long") {
          const leftLong = painlessLongSeed(leftKey);
          const rightLong = painlessLongSeed(rightKey);
          natural = leftLong < rightLong ? -1 : leftLong > rightLong ? 1 : 0;
        } else if (comparator.keyKind === "double") {
          natural = javaDoubleCompare(Number(leftKey), Number(rightKey));
        } else if (comparator.keyComparator !== undefined) {
          natural = this.#compareValues(leftKey, rightKey, comparator.keyComparator);
        } else {
          natural = this.#comparableCompare(leftKey, rightKey);
        }
      } else if (Number.isNaN(natural)) {
        if (comparator.nullComparator === true) natural = 0;
        else if (comparator.comparator !== undefined && comparator.comparator !== null) {
          natural = this.#compareValues(left, right, comparator.comparator);
        } else {
          natural = this.#comparableCompare(left, right);
        }
      }
      if (natural === 0 && comparator.then !== undefined) natural = this.#compareValues(left, right, comparator.then);
      return comparator.reverse === true ? -natural : natural;
    }
    if (comparator === undefined || comparator === null) {
      if (left === null || left === undefined || right === null || right === undefined) {
        throw scriptError("null values cannot be compared using natural ordering");
      }
      if (typeof left === "string" && typeof right === "string") return javaStringCompare(left, right);
      return compare(left, right);
    }
    if (isRecord(comparator) && (comparator.__painlessLambda === true || comparator.__painlessMethodReference === true)) {
      return Number(this.#invokeCallback(comparator, [left, right]));
    }
    throw scriptError("comparator must be a lambda, method reference, or reverse-order comparator");
  }

  #comparableCompare(left: unknown, right: unknown): number {
    if (left === null || left === undefined || right === null || right === undefined) {
      throw scriptError("NullPointerException: natural ordering does not accept null values");
    }
    if (typeof left === "string" && typeof right === "string") return javaStringCompare(left, right);
    if (typeof left === "number" && typeof right === "number") return javaDoubleCompare(left, right);
    if (typeof left === "boolean" && typeof right === "boolean") return left === right ? 0 : left ? 1 : -1;
    return compare(left, right);
  }

  #comparatorStaticMethod(method: string, args: unknown[]): PainlessComparatorValue {
    const isFunction = (value: unknown): value is Record<string, unknown> => isRecord(value)
      && (value.__painlessLambda === true || value.__painlessMethodReference === true);
    const requireFunction = (value: unknown, label: string): Record<string, unknown> => {
      if (!isFunction(value)) throw scriptError(`NullPointerException: Comparator.${method} requires ${label}`);
      return value;
    };
    const requireComparator = (value: unknown): unknown => {
      if (value === null || value === undefined) throw scriptError(`NullPointerException: Comparator.${method} requires a comparator`);
      if (!isFunction(value) && !isPainlessComparator(value)) throw scriptError(`ClassCastException: Comparator.${method} requires a comparator`);
      return value;
    };
    switch (method) {
      case "comparing": {
        if (args.length !== 1 && args.length !== 2) throw scriptError("Comparator.comparing requires a key extractor and optional comparator");
        const keyExtractor = requireFunction(args[0], "a key extractor");
        return createPainlessComparator({
          keyExtractor,
          ...(args.length === 2 ? { keyComparator: requireComparator(args[1]) } : {}),
        });
      }
      case "comparingInt": case "comparingLong": case "comparingDouble": {
        if (args.length !== 1) throw scriptError(`Comparator.${method} requires one key extractor`);
        const keyKind = method === "comparingInt" ? "int" : method === "comparingLong" ? "long" : "double";
        return createPainlessComparator({ keyExtractor: requireFunction(args[0], "a key extractor"), keyKind });
      }
      case "naturalOrder":
        if (args.length !== 0) throw scriptError("Comparator.naturalOrder does not accept arguments");
        return PAINLESS_NATURAL_COMPARATOR;
      case "reverseOrder":
        if (args.length !== 0) throw scriptError("Comparator.reverseOrder does not accept arguments");
        return PAINLESS_REVERSE_COMPARATOR;
      case "nullsFirst": case "nullsLast": {
        if (args.length !== 1) throw scriptError(`Comparator.${method} requires one comparator`);
        if (args[0] !== null && args[0] !== undefined) requireComparator(args[0]);
        return createPainlessComparator({
          nullOrder: method === "nullsFirst" ? "first" : "last",
          ...(args[0] === null || args[0] === undefined ? { nullComparator: true } : { comparator: args[0] }),
        });
      }
      default: throw scriptError(`Comparator method [${method}] is not available`);
    }
  }

  #comparatorMethod(comparator: PainlessComparatorValue, method: string, args: unknown[]): unknown {
    switch (method) {
      case "compare":
        if (args.length !== 2) throw scriptError("Comparator.compare requires two values");
        return this.#compareValues(args[0], args[1], comparator);
      case "equals":
        if (args.length !== 1) throw scriptError("Comparator.equals requires one value");
        return comparator === args[0]
          || (comparator === PAINLESS_NATURAL_COMPARATOR && args[0] === PAINLESS_NATURAL_COMPARATOR)
          || (comparator === PAINLESS_REVERSE_COMPARATOR && args[0] === PAINLESS_REVERSE_COMPARATOR);
      case "reversed":
        if (args.length !== 0) throw scriptError("Comparator.reversed does not accept arguments");
        if (comparator === PAINLESS_NATURAL_COMPARATOR) return PAINLESS_REVERSE_COMPARATOR;
        if (comparator === PAINLESS_REVERSE_COMPARATOR) return PAINLESS_NATURAL_COMPARATOR;
        return createPainlessComparator({ comparator, reverse: true });
      case "thenComparing": {
        if (args.length === 1) {
          const other = args[0];
          if ((!isRecord(other) || (other.__painlessLambda !== true && other.__painlessMethodReference !== true)) && !isPainlessComparator(other)) {
            throw scriptError("NullPointerException: Comparator.thenComparing requires a comparator");
          }
          return createPainlessComparator({ comparator, then: other });
        }
        if (args.length === 2) {
          const extractor = args[0];
          const other = args[1];
          if (!isRecord(extractor) || (extractor.__painlessLambda !== true && extractor.__painlessMethodReference !== true)) {
            throw scriptError("NullPointerException: Comparator.thenComparing requires a key extractor");
          }
          if ((!isRecord(other) || (other.__painlessLambda !== true && other.__painlessMethodReference !== true)) && !isPainlessComparator(other)) {
            throw scriptError("NullPointerException: Comparator.thenComparing requires a comparator");
          }
          const secondary = createPainlessComparator({ keyExtractor: extractor, keyComparator: other });
          return createPainlessComparator({ comparator, then: secondary });
        }
        throw scriptError("Comparator.thenComparing requires one comparator or a key extractor and comparator");
      }
      case "thenComparingInt": case "thenComparingLong": case "thenComparingDouble": {
        if (args.length !== 1 || !isRecord(args[0]) || (args[0].__painlessLambda !== true && args[0].__painlessMethodReference !== true)) {
          throw scriptError(`Comparator.${method} requires one key extractor`);
        }
        const keyKind = method === "thenComparingInt" ? "int" : method === "thenComparingLong" ? "long" : "double";
        const secondary = createPainlessComparator({ keyExtractor: args[0], keyKind });
        return createPainlessComparator({ comparator, then: secondary });
      }
      default: throw scriptError(`Comparator method [${method}] is not available`);
    }
  }

  #temporalStaticProperty(className: string, property: string): unknown {
    const months = ["JANUARY", "FEBRUARY", "MARCH", "APRIL", "MAY", "JUNE", "JULY", "AUGUST", "SEPTEMBER", "OCTOBER", "NOVEMBER", "DECEMBER"];
    const days = ["MONDAY", "TUESDAY", "WEDNESDAY", "THURSDAY", "FRIDAY", "SATURDAY", "SUNDAY"];
    const units = ["NANOS", "MICROS", "MILLIS", "SECONDS", "MINUTES", "HOURS", "HALF_DAYS", "DAYS", "WEEKS", "MONTHS", "YEARS", "DECADES", "CENTURIES", "MILLENNIA", "ERAS"];
    if (className === "Instant") {
      if (property === "EPOCH") return createPainlessTemporal({ kind: "instant", epochNanoseconds: 0n });
      if (property === "MIN") return createPainlessTemporal({ kind: "instant", epochNanoseconds: BigInt(painlessDaysFromCivil(-1_000_000_000, 1, 1)) * NANOS_PER_DAY });
      if (property === "MAX") return createPainlessTemporal({ kind: "instant", epochNanoseconds: BigInt(painlessDaysFromCivil(1_000_000_000, 12, 31)) * NANOS_PER_DAY + NANOS_PER_DAY - 1n });
    }
    if (className === "ZoneId") {
      if (property === "UTC") return painlessZoneIdValue(JodaZoneId.UTC);
      if (property === "SHORT_IDS") {
        return new Map<string, string>([
          ["ACT", "Australia/Darwin"], ["AET", "Australia/Sydney"], ["AGT", "America/Argentina/Buenos_Aires"],
          ["ART", "Africa/Cairo"], ["AST", "America/Anchorage"], ["BET", "America/Sao_Paulo"],
          ["BST", "Asia/Dhaka"], ["CAT", "Africa/Harare"], ["CNT", "America/St_Johns"],
          ["CST", "America/Chicago"], ["CTT", "Asia/Shanghai"], ["EAT", "Africa/Addis_Ababa"],
          ["ECT", "Europe/Paris"], ["EST", "-05:00"], ["HST", "-10:00"],
          ["IET", "America/Indiana/Indianapolis"], ["IST", "Asia/Kolkata"], ["JST", "Asia/Tokyo"],
          ["MIT", "Pacific/Apia"], ["MST", "-07:00"], ["NET", "Asia/Yerevan"],
          ["NST", "Pacific/Auckland"], ["PLT", "Asia/Karachi"], ["PNT", "America/Phoenix"],
          ["PRT", "America/Puerto_Rico"], ["PST", "America/Los_Angeles"], ["SST", "Pacific/Guadalcanal"],
          ["VST", "Asia/Ho_Chi_Minh"],
        ]);
      }
    }
    if (className === "ZoneOffset") {
      if (property === "UTC") return painlessZoneIdValue(JodaZoneOffset.UTC);
      if (property === "MIN") return painlessZoneIdValue(JodaZoneOffset.MIN);
      if (property === "MAX") return painlessZoneIdValue(JodaZoneOffset.MAX);
    }
    if (className === "ZoneOffsetTransitionRule" && property === "TimeDefinition") {
      return { __painlessClass: "ZoneOffsetTransitionRule.TimeDefinition" };
    }
    if (className === "ZoneOffsetTransitionRule.TimeDefinition" && ["UTC", "STANDARD", "WALL"].includes(property)) {
      return createPainlessTemporal({ kind: "timeDefinition", value: property as "UTC" | "STANDARD" | "WALL" });
    }
    if (className === "Month") {
      const value = months.indexOf(property) + 1;
      return value > 0 ? createPainlessTemporal({ kind: "month", value }) : undefined;
    }
    if (className === "DayOfWeek") {
      const value = days.indexOf(property) + 1;
      return value > 0 ? createPainlessTemporal({ kind: "dayOfWeek", value }) : undefined;
    }
    if (className === "ChronoUnit" && units.includes(property)) return painlessTemporalUnit(property);
    if (className === "ChronoField" && ["DAY_OF_MONTH", "DAY_OF_YEAR", "EPOCH_DAY", "ERA", "HOUR_OF_DAY", "INSTANT_SECONDS", "MICRO_OF_SECOND", "MILLI_OF_DAY", "MILLI_OF_SECOND", "MINUTE_OF_DAY", "MINUTE_OF_HOUR", "MONTH_OF_YEAR", "NANO_OF_DAY", "NANO_OF_SECOND", "OFFSET_SECONDS", "SECOND_OF_DAY", "SECOND_OF_MINUTE", "YEAR", "YEAR_OF_ERA"].includes(property)) return property;
    if (className === "FormatStyle" && ["FULL", "LONG", "MEDIUM", "SHORT"].includes(property)) return property;
    if (className === "DateTimeFormatter") {
      const isoKinds: Record<string, string> = {
        ISO_LOCAL_DATE: "ISO_LOCAL_DATE",
        ISO_DATE: "ISO_DATE",
        ISO_LOCAL_TIME: "ISO_LOCAL_TIME",
        ISO_TIME: "ISO_TIME",
        ISO_LOCAL_DATE_TIME: "ISO_LOCAL_DATE_TIME",
        ISO_DATE_TIME: "ISO_DATE_TIME",
        ISO_OFFSET_DATE_TIME: "ISO_OFFSET_DATE_TIME",
        ISO_ZONED_DATE_TIME: "ISO_ZONED_DATE_TIME",
        ISO_INSTANT: "ISO_INSTANT",
      };
      const isoKind = isoKinds[property];
      if (isoKind) {
        const pattern = isoKind === "ISO_LOCAL_DATE" ? "uuuu-MM-dd"
          : isoKind === "ISO_LOCAL_TIME" ? "HH:mm:ss"
            : isoKind === "ISO_INSTANT" ? "uuuu-MM-dd'T'HH:mm:ss'Z'"
              : "uuuu-MM-dd'T'HH:mm:ss";
        return createPainlessTemporal({ kind: "formatter", pattern, locale: "en-US", isoKind });
      }
    }
    if (className === "Duration" && property === "ZERO") return createPainlessTemporal({ kind: "duration", nanoseconds: 0n });
    if (className === "Period" && property === "ZERO") return createPainlessTemporal({ kind: "period", years: 0, months: 0, days: 0 });
    if (className === "LocalTime") {
      if (property === "MIN" || property === "MIDNIGHT") return painlessCreateLocalTime(0, 0);
      if (property === "MAX") return painlessCreateLocalTime(23, 59, 59, 999_999_999);
      if (property === "NOON") return painlessCreateLocalTime(12, 0);
    }
    if (className === "LocalDate") {
      if (property === "MIN") return painlessCreateLocalDate(MIN_LOCAL_YEAR, 1, 1);
      if (property === "MAX") return painlessCreateLocalDate(MAX_LOCAL_YEAR, 12, 31);
    }
    if (className === "LocalDateTime") {
      if (property === "MIN") return painlessCreateLocalDateTime(painlessDaysFromCivil(MIN_LOCAL_YEAR, 1, 1), 0n);
      if (property === "MAX") return painlessCreateLocalDateTime(painlessDaysFromCivil(MAX_LOCAL_YEAR, 12, 31), NANOS_PER_DAY - 1n);
    }
    if (className === "Year") {
      if (property === "MIN_VALUE") return MIN_LOCAL_YEAR;
      if (property === "MAX_VALUE") return MAX_LOCAL_YEAR;
    }
    return undefined;
  }

  #temporalStaticMethod(className: string, method: string, args: unknown[]): unknown {
    const requireArity = (min: number, max = min): void => {
      if (args.length < min || args.length > max) throw scriptError(`DateTimeException: ${className}.${method} received an invalid number of arguments`);
    };
    const integer = (index: number, label: string): number => painlessTemporalInteger(args[index], label);
    const long = (index: number, label: string): bigint => painlessLong(args[index], label);
    const asState = (value: unknown, kind: PainlessTemporalState["kind"]): PainlessTemporalState => {
      if (!isPainlessTemporal(value)) throw scriptError(`DateTimeException: ${className}.${method} requires a java.time value`);
      const state = painlessTemporalState(value);
      if (state.kind !== kind) throw scriptError(`DateTimeException: ${className}.${method} requires [${kind}]`);
      return state;
    };
    switch (className) {
      case "Clock":
        if (method === "fixed") {
          requireArity(2);
          const instant = asState(args[0], "instant") as Extract<PainlessTemporalState, { kind: "instant" }>;
          const zone = painlessJodaZoneId(args[1]);
          return createPainlessTemporal({ kind: "clock", source: { kind: "fixed", epochNanoseconds: instant.epochNanoseconds, zoneId: zone.id() } });
        }
        if (method === "offset") {
          requireArity(2);
          const clock = asState(args[0], "clock") as Extract<PainlessTemporalState, { kind: "clock" }>;
          const duration = asState(args[1], "duration") as Extract<PainlessTemporalState, { kind: "duration" }>;
          return createPainlessTemporal({ kind: "clock", source: { kind: "offset", base: clock.source, offsetNanoseconds: duration.nanoseconds } });
        }
        if (method === "tick") {
          requireArity(2);
          const clock = asState(args[0], "clock") as Extract<PainlessTemporalState, { kind: "clock" }>;
          const duration = asState(args[1], "duration") as Extract<PainlessTemporalState, { kind: "duration" }>;
          if (duration.nanoseconds <= 0n) throw scriptError("IllegalArgumentException: tick duration must be positive");
          return createPainlessTemporal({ kind: "clock", source: { kind: "tick", base: clock.source, tickNanoseconds: duration.nanoseconds } });
        }
        break;
      case "Instant":
        if (method === "parse") { requireArity(1); return createPainlessTemporal({ kind: "instant", epochNanoseconds: painlessParseInstant(args[0]) }); }
        if (method === "now") {
          requireArity(0, 1);
          return createPainlessTemporal({ kind: "instant", epochNanoseconds: BigInt(Date.now()) * NANOS_PER_MILLISECOND });
        }
        if (method === "ofEpochMilli") { requireArity(1); return createPainlessTemporal({ kind: "instant", epochNanoseconds: long(0, "epoch millisecond") * NANOS_PER_MILLISECOND }); }
        if (method === "ofEpochSecond") {
          requireArity(1, 2);
          const seconds = long(0, "epoch second");
          const nanos = args.length === 2 ? long(1, "nano adjustment") : 0n;
          return createPainlessTemporal({ kind: "instant", epochNanoseconds: seconds * NANOS_PER_SECOND + nanos });
        }
        if (method === "from") {
          requireArity(1);
          const nanos = painlessEpochNanoseconds(args[0]);
          if (nanos === undefined) throw scriptError("DateTimeException: unable to obtain Instant from temporal value");
          return createPainlessTemporal({ kind: "instant", epochNanoseconds: nanos });
        }
        break;
      case "ZoneId":
        if (method === "of") {
          requireArity(1, 2);
          let id = String(args[0]);
          if (args.length === 2) {
            const shortId = painlessMapGet(args[1] as PainlessMap, id);
            if (shortId !== undefined) id = String(shortId);
          }
          try { return painlessZoneIdValue(JodaZoneId.of(id)); }
          catch { throw scriptError(`ZoneRulesException: unknown time-zone ID [${id}]`); }
        }
        if (method === "ofOffset") {
          requireArity(2);
          try { return painlessZoneIdValue(JodaZoneId.ofOffset(String(args[0]), painlessJodaZoneOffset(args[1]))); }
          catch { throw scriptError(`DateTimeException: invalid time-zone prefix [${String(args[0])}]`); }
        }
        if (method === "from") {
          requireArity(1);
          if (!isPainlessTemporal(args[0])) throw scriptError("DateTimeException: unable to obtain ZoneId from temporal value");
          const source = painlessTemporalState(args[0]);
          if (source.kind === "zoneId" || source.kind === "zoneOffset") return args[0];
          if (source.kind === "zonedDateTime") return painlessZoneIdValue(source.value.zone());
          if (source.kind === "offsetDateTime") return painlessZoneIdValue(source.value.offset());
          if (source.kind === "offsetTime") return painlessZoneIdValue(source.value.offset());
          throw scriptError("DateTimeException: unable to obtain ZoneId from temporal value");
        }
        if (method === "systemDefault") { requireArity(0); return painlessZoneIdValue(JodaZoneId.systemDefault()); }
        if (method === "getAvailableZoneIds") {
          requireArity(0);
          return new Set(JodaZoneRulesProvider.getAvailableZoneIds());
        }
        break;
      case "ZoneOffset":
        if (method === "of") {
          requireArity(1);
          try { return painlessZoneIdValue(JodaZoneOffset.of(String(args[0]))); }
          catch { throw scriptError(`DateTimeException: invalid ZoneOffset [${String(args[0])}]`); }
        }
        if (method === "ofHours") { requireArity(1); return painlessZoneIdValue(JodaZoneOffset.ofHours(integer(0, "offset hour"))); }
        if (method === "ofHoursMinutes") { requireArity(2); return painlessZoneIdValue(JodaZoneOffset.ofHoursMinutes(integer(0, "offset hour"), integer(1, "offset minute"))); }
        if (method === "ofHoursMinutesSeconds") { requireArity(3); return painlessZoneIdValue(JodaZoneOffset.ofHoursMinutesSeconds(integer(0, "offset hour"), integer(1, "offset minute"), integer(2, "offset second"))); }
        if (method === "ofTotalSeconds") { requireArity(1); return painlessZoneIdValue(JodaZoneOffset.ofTotalSeconds(integer(0, "offset seconds"))); }
        if (method === "from") {
          requireArity(1);
          return painlessZoneIdValue(painlessJodaZoneOffset(args[0]));
        }
        break;
      case "ZoneRulesProvider":
        if (method === "getAvailableZoneIds") { requireArity(0); return new Set(JodaZoneRulesProvider.getAvailableZoneIds()); }
        if (method === "getRules") {
          requireArity(1, 2);
          const id = String(args[0]);
          try { return painlessZoneRulesValue(id, JodaZoneRulesProvider.getRules(id)); }
          catch { throw scriptError(`ZoneRulesException: unknown time-zone ID [${id}]`); }
        }
        if (method === "getVersions") {
          requireArity(1);
          const id = String(args[0]);
          const rules = JodaZoneRulesProvider.getRules(id);
          const tzdbVersion = (JodaZoneRulesProvider as unknown as { getTzdbData(): { version: string } }).getTzdbData().version;
          const versions = new Map<string, unknown>([[tzdbVersion, painlessZoneRulesValue(id, rules)]]);
          return versions;
        }
        break;
      case "ZoneRules":
        if (method === "of") {
          requireArity(1);
          const offset = painlessJodaZoneOffset(args[0]);
          return painlessZoneRulesValue(offset.id(), JodaZoneRules.of(offset));
        }
        break;
      case "ZonedDateTime":
        if (method === "of") {
          if (args.length === 2) return painlessCreateZonedDateTime(JodaZonedDateTime.of(painlessJodaLocalDateTimeFromTemporal(args[0]), painlessJodaZoneId(args[1])));
          if (args.length === 3) return painlessCreateZonedDateTime(JodaZonedDateTime.of(painlessJodaLocalDate(args[0]), painlessJodaLocalTime(args[1]), painlessJodaZoneId(args[2])));
          requireArity(8);
          return painlessCreateZonedDateTime(JodaZonedDateTime.of(integer(0, "year"), integer(1, "month"), integer(2, "day"), integer(3, "hour"), integer(4, "minute"), integer(5, "second"), integer(6, "nano"), painlessJodaZoneId(args[7])));
        }
        if (method === "ofInstant") {
          if (args.length === 2) return painlessCreateZonedDateTime(JodaZonedDateTime.ofInstant(painlessJodaInstant(args[0]), painlessJodaZoneId(args[1])));
          requireArity(3);
          return painlessCreateZonedDateTime(JodaZonedDateTime.ofInstant(painlessJodaLocalDateTimeFromTemporal(args[0]), painlessJodaZoneOffset(args[1]), painlessJodaZoneId(args[2])));
        }
        if (method === "ofLocal") {
          requireArity(2, 3);
          const local = painlessJodaLocalDateTimeFromTemporal(args[0]);
          const zone = painlessJodaZoneId(args[1]);
          const preferred = args.length === 3 && args[2] !== null ? painlessJodaZoneOffset(args[2]) : null;
          return painlessCreateZonedDateTime(JodaZonedDateTime.ofLocal(local, zone, preferred));
        }
        if (method === "ofStrict") {
          requireArity(3);
          return painlessCreateZonedDateTime(JodaZonedDateTime.ofStrict(painlessJodaLocalDateTimeFromTemporal(args[0]), painlessJodaZoneOffset(args[1]), painlessJodaZoneId(args[2])));
        }
        if (method === "parse") {
          requireArity(1, 2);
          if (args.length === 2) {
            const formatter = asState(args[1], "formatter") as Extract<PainlessTemporalState, { kind: "formatter" }>;
            return painlessCreateZonedDateTime(JodaZonedDateTime.parse(String(args[0]), JodaDateTimeFormatter.ofPattern(formatter.pattern)));
          }
          return painlessCreateZonedDateTime(JodaZonedDateTime.parse(String(args[0])));
        }
        if (method === "from") {
          requireArity(1);
          if (!isPainlessTemporal(args[0])) throw scriptError("DateTimeException: unable to obtain ZonedDateTime from temporal value");
          const source = painlessTemporalState(args[0]);
          if (source.kind === "zonedDateTime") return args[0];
          if (source.kind === "offsetDateTime") return painlessCreateZonedDateTime(source.value.toZonedDateTime());
          throw scriptError("DateTimeException: unable to obtain ZonedDateTime from temporal value");
        }
        if (method === "now") {
          requireArity(0, 1);
          return painlessCreateZonedDateTime(args.length === 0
            ? JodaZonedDateTime.now()
            : JodaZonedDateTime.now(painlessJodaZoneId(args[0])));
        }
        break;
      case "OffsetDateTime":
        if (method === "of") {
          if (args.length === 2) return painlessCreateOffsetDateTime(JodaOffsetDateTime.of(painlessJodaLocalDateTimeFromTemporal(args[0]), painlessJodaZoneOffset(args[1])));
          if (args.length === 3) return painlessCreateOffsetDateTime(JodaOffsetDateTime.of(painlessJodaLocalDate(args[0]), painlessJodaLocalTime(args[1]), painlessJodaZoneOffset(args[2])));
          requireArity(8);
          return painlessCreateOffsetDateTime(JodaOffsetDateTime.of(integer(0, "year"), integer(1, "month"), integer(2, "day"), integer(3, "hour"), integer(4, "minute"), integer(5, "second"), integer(6, "nano"), painlessJodaZoneOffset(args[7])));
        }
        if (method === "ofInstant") { requireArity(2); return painlessCreateOffsetDateTime(JodaOffsetDateTime.ofInstant(painlessJodaInstant(args[0]), painlessJodaZoneId(args[1]))); }
        if (method === "parse") { requireArity(1, 2); return painlessCreateOffsetDateTime(JodaOffsetDateTime.parse(String(args[0]))); }
        if (method === "from") {
          requireArity(1);
          if (!isPainlessTemporal(args[0])) throw scriptError("DateTimeException: unable to obtain OffsetDateTime from temporal value");
          const source = painlessTemporalState(args[0]);
          if (source.kind === "offsetDateTime") return args[0];
          if (source.kind === "zonedDateTime") return painlessCreateOffsetDateTime(source.value.toOffsetDateTime());
          throw scriptError("DateTimeException: unable to obtain OffsetDateTime from temporal value");
        }
        if (method === "now") { requireArity(0, 1); return painlessCreateOffsetDateTime(args.length === 0 ? JodaOffsetDateTime.now() : JodaOffsetDateTime.now(painlessJodaZoneId(args[0]))); }
        break;
      case "OffsetTime":
        if (method === "of") {
          if (args.length === 2) return painlessCreateOffsetTime(JodaOffsetTime.of(painlessJodaLocalTime(args[0]), painlessJodaZoneOffset(args[1])));
          requireArity(5);
          return painlessCreateOffsetTime(JodaOffsetTime.of(integer(0, "hour"), integer(1, "minute"), integer(2, "second"), integer(3, "nano"), painlessJodaZoneOffset(args[4])));
        }
        if (method === "ofInstant") { requireArity(2); return painlessCreateOffsetTime(JodaOffsetTime.ofInstant(painlessJodaInstant(args[0]), painlessJodaZoneId(args[1]))); }
        if (method === "parse") {
          requireArity(1, 2);
          if (args.length === 2) {
            const formatter = asState(args[1], "formatter") as Extract<PainlessTemporalState, { kind: "formatter" }>;
            return painlessCreateOffsetTime(JodaOffsetTime.parse(String(args[0]), JodaDateTimeFormatter.ofPattern(formatter.pattern)));
          }
          return painlessCreateOffsetTime(JodaOffsetTime.parse(String(args[0])));
        }
        if (method === "from") {
          requireArity(1);
          if (!isPainlessTemporal(args[0])) throw scriptError("DateTimeException: unable to obtain OffsetTime from temporal value");
          const source = painlessTemporalState(args[0]);
          if (source.kind === "offsetTime") return args[0];
          if (source.kind === "offsetDateTime") return painlessCreateOffsetTime(source.value.toOffsetTime());
          if (source.kind === "zonedDateTime") return painlessCreateOffsetTime(JodaOffsetTime.of(source.value.toLocalTime(), source.value.offset()));
          throw scriptError("DateTimeException: unable to obtain OffsetTime from temporal value");
        }
        if (method === "now") { requireArity(0, 1); return painlessCreateOffsetTime(args.length === 0 ? JodaOffsetTime.now() : JodaOffsetTime.now(painlessJodaZoneId(args[0]))); }
        break;
      case "ZoneOffsetTransition":
        if (method === "of") {
          requireArity(3);
          const localDateTime = painlessJodaLocalDateTimeFromTemporal(args[0]);
          return createPainlessTemporal({ kind: "zoneOffsetTransition", transition: JodaZoneOffsetTransition.of(localDateTime, painlessJodaZoneOffset(args[1]), painlessJodaZoneOffset(args[2])) });
        }
        break;
      case "ZoneOffsetTransitionRule":
        if (method === "of") {
          requireArity(9);
          const monthState = asState(args[0], "month") as Extract<PainlessTemporalState, { kind: "month" }>;
          const dayIndicator = integer(1, "day-of-month indicator");
          const dayOfWeekState = args[2] === null ? undefined : asState(args[2], "dayOfWeek") as Extract<PainlessTemporalState, { kind: "dayOfWeek" }>;
          const timeState = asState(args[3], "localTime") as Extract<PainlessTemporalState, { kind: "localTime" }>;
          const definitionState = asState(args[5], "timeDefinition") as Extract<PainlessTemporalState, { kind: "timeDefinition" }>;
          const standardOffset = painlessJodaZoneOffset(args[6]).totalSeconds();
          const offsetBefore = painlessJodaZoneOffset(args[7]).totalSeconds();
          const offsetAfter = painlessJodaZoneOffset(args[8]).totalSeconds();
          if (dayIndicator === 0 || dayIndicator < -28 || dayIndicator > 31) throw scriptError(`DateTimeException: invalid day-of-month indicator [${dayIndicator}]`);
          const midnightEndOfDay = truthy(args[4]);
          if (midnightEndOfDay && timeState.nanoOfDay !== 0n) throw scriptError("DateTimeException: midnight end-of-day requires midnight local time");
          if (offsetBefore === offsetAfter) throw scriptError("DateTimeException: transition offsets must be different");
          return createPainlessTemporal({
            kind: "zoneOffsetTransitionRule",
            month: monthState.value,
            dayOfMonthIndicator: dayIndicator,
            dayOfWeek: dayOfWeekState?.value ?? null,
            nanoOfDay: timeState.nanoOfDay,
            midnightEndOfDay,
            timeDefinition: definitionState.value,
            standardOffset,
            offsetBefore,
            offsetAfter,
          });
        }
        break;
      case "ZoneOffsetTransitionRule.TimeDefinition":
        if (method === "valueOf") {
          requireArity(1);
          const value = String(args[0]);
          if (!["UTC", "STANDARD", "WALL"].includes(value)) throw scriptError(`IllegalArgumentException: invalid time definition [${value}]`);
          return createPainlessTemporal({ kind: "timeDefinition", value: value as "UTC" | "STANDARD" | "WALL" });
        }
        if (method === "values") {
          requireArity(0);
          return ["UTC", "STANDARD", "WALL"].map((value) => createPainlessTemporal({ kind: "timeDefinition", value: value as "UTC" | "STANDARD" | "WALL" }));
        }
        break;
      case "LocalDate":
        if (method === "of") { requireArity(3); return painlessCreateLocalDate(integer(0, "year"), integer(1, "month"), integer(2, "day")); }
        if (method === "ofYearDay") {
          requireArity(2);
          const year = integer(0, "year");
          const day = integer(1, "day of year");
          if (year < MIN_LOCAL_YEAR || year > MAX_LOCAL_YEAR || day < 1 || day > (painlessLeapYear(year) ? 366 : 365)) {
            throw scriptError(`DateTimeException: invalid day of year [${day}] for year [${year}]`);
          }
          return createPainlessTemporal({ kind: "localDate", epochDay: painlessDaysFromCivil(year, 1, 1) + day - 1 });
        }
        if (method === "ofEpochDay") {
          requireArity(1);
          const epochDayBig = long(0, "epoch day");
          const epochDay = Number(epochDayBig);
          if (!Number.isSafeInteger(epochDay)) throw scriptError("DateTimeException: epoch day exceeds the supported range");
          const [year] = painlessCivilFromDays(epochDay);
          if (year < MIN_LOCAL_YEAR || year > MAX_LOCAL_YEAR) throw scriptError("DateTimeException: epoch day exceeds the LocalDate range");
          return createPainlessTemporal({ kind: "localDate", epochDay });
        }
        if (method === "parse") {
          requireArity(1, 2);
          if (args.length === 2) return painlessParseWithFormatter(args[0], asState(args[1], "formatter") as Extract<PainlessTemporalState, { kind: "formatter" }>, "localDate");
          return createPainlessTemporal({ kind: "localDate", epochDay: painlessParseDate(args[0]) });
        }
        if (method === "from") {
          requireArity(1);
          if (!isPainlessTemporal(args[0])) throw scriptError("DateTimeException: LocalDate.from requires a temporal value");
          const source = painlessTemporalState(args[0]);
          if (source.kind === "localDate") return createPainlessTemporal(source);
          if (source.kind === "localDateTime") return createPainlessTemporal({ kind: "localDate", epochDay: source.epochDay });
          throw scriptError("DateTimeException: LocalDate.from requires date fields");
        }
        break;
      case "LocalTime":
        if (method === "of") {
          requireArity(2, 4);
          return painlessCreateLocalTime(integer(0, "hour"), integer(1, "minute"), args.length > 2 ? integer(2, "second") : 0, args.length > 3 ? integer(3, "nano of second") : 0);
        }
        if (method === "ofNanoOfDay") {
          requireArity(1);
          const nanoOfDay = long(0, "nano of day");
          if (nanoOfDay < 0n || nanoOfDay >= NANOS_PER_DAY) throw scriptError(`DateTimeException: invalid nano of day [${nanoOfDay}]`);
          return createPainlessTemporal({ kind: "localTime", nanoOfDay });
        }
        if (method === "ofSecondOfDay") {
          requireArity(1, 2);
          const seconds = long(0, "second of day");
          const nano = args.length === 2 ? long(1, "nano of second") : 0n;
          if (seconds < 0n || seconds >= 86_400n || nano < 0n || nano > 999_999_999n) throw scriptError("DateTimeException: invalid second of day or nano adjustment");
          return createPainlessTemporal({ kind: "localTime", nanoOfDay: seconds * NANOS_PER_SECOND + nano });
        }
        if (method === "parse") {
          requireArity(1, 2);
          if (args.length === 2) return painlessParseWithFormatter(args[0], asState(args[1], "formatter") as Extract<PainlessTemporalState, { kind: "formatter" }>, "localTime");
          return createPainlessTemporal({ kind: "localTime", nanoOfDay: painlessParseTime(args[0]) });
        }
        if (method === "from") {
          requireArity(1);
          if (!isPainlessTemporal(args[0])) throw scriptError("DateTimeException: LocalTime.from requires a temporal value");
          const source = painlessTemporalState(args[0]);
          if (source.kind === "localTime") return createPainlessTemporal(source);
          if (source.kind === "localDateTime") return createPainlessTemporal({ kind: "localTime", nanoOfDay: source.nanoOfDay });
          throw scriptError("DateTimeException: LocalTime.from requires time fields");
        }
        break;
      case "LocalDateTime":
        if (method === "of") {
          if (args.length === 2) {
            const date = asState(args[0], "localDate") as Extract<PainlessTemporalState, { kind: "localDate" }>;
            const time = asState(args[1], "localTime") as Extract<PainlessTemporalState, { kind: "localTime" }>;
            return painlessCreateLocalDateTime(date.epochDay, time.nanoOfDay);
          }
          requireArity(5, 7);
          const time = painlessCreateLocalTime(integer(3, "hour"), integer(4, "minute"), args.length > 5 ? integer(5, "second") : 0, args.length > 6 ? integer(6, "nano of second") : 0);
          const date = painlessCreateLocalDate(integer(0, "year"), integer(1, "month"), integer(2, "day"));
          return painlessCreateLocalDateTime((painlessTemporalState(date) as Extract<PainlessTemporalState, { kind: "localDate" }>).epochDay, (painlessTemporalState(time) as Extract<PainlessTemporalState, { kind: "localTime" }>).nanoOfDay);
        }
        if (method === "parse") {
          requireArity(1, 2);
          if (args.length === 2) return painlessParseWithFormatter(args[0], asState(args[1], "formatter") as Extract<PainlessTemporalState, { kind: "formatter" }>, "localDateTime");
          const text = String(args[0]);
          const separator = text.indexOf("T");
          if (separator < 0) throw scriptError(`DateTimeParseException: invalid ISO local date-time [${text}]`);
          const epochDay = painlessParseDate(text.slice(0, separator));
          const nanoOfDay = painlessParseTime(text.slice(separator + 1));
          return painlessCreateLocalDateTime(epochDay, nanoOfDay);
        }
        if (method === "from") {
          requireArity(1);
          if (!isPainlessTemporal(args[0])) throw scriptError("DateTimeException: LocalDateTime.from requires a temporal value");
          const source = painlessTemporalState(args[0]);
          if (source.kind !== "localDateTime") throw scriptError("DateTimeException: LocalDateTime.from requires date and time fields");
          return createPainlessTemporal(source);
        }
        break;
      case "Duration": {
        const unitNanos = (amount: bigint, unit: unknown): bigint => amount * painlessDurationUnitNanoseconds(painlessUnitName(unit));
        if (method === "parse") { requireArity(1); return createPainlessTemporal({ kind: "duration", nanoseconds: painlessParseDuration(args[0]) }); }
        if (method === "of") { requireArity(2); return createPainlessTemporal({ kind: "duration", nanoseconds: unitNanos(long(0, "duration"), args[1]) }); }
        if (method === "ofDays" || method === "ofHours" || method === "ofMinutes" || method === "ofSeconds" || method === "ofMillis" || method === "ofNanos") {
          requireArity(1, method === "ofSeconds" ? 2 : 1);
          const amount = long(0, "duration");
          const unit = method === "ofDays" ? "DAYS" : method === "ofHours" ? "HOURS" : method === "ofMinutes" ? "MINUTES" : method === "ofSeconds" ? "SECONDS" : method === "ofMillis" ? "MILLIS" : "NANOS";
          let nanoseconds = amount * painlessDurationUnitNanoseconds(unit);
          if (method === "ofSeconds" && args.length === 2) nanoseconds += long(1, "nano adjustment");
          return createPainlessTemporal({ kind: "duration", nanoseconds });
        }
        if (method === "between") {
          requireArity(2);
          const from = args[0];
          const to = args[1];
          if (isPainlessTemporal(from) && isPainlessTemporal(to)) {
            const fromState = painlessTemporalState(from);
            const toState = painlessTemporalState(to);
            if (fromState.kind === "localTime" && toState.kind === "localTime") return createPainlessTemporal({ kind: "duration", nanoseconds: toState.nanoOfDay - fromState.nanoOfDay });
            if (fromState.kind === "localDateTime" && toState.kind === "localDateTime") {
              return createPainlessTemporal({ kind: "duration", nanoseconds: BigInt(toState.epochDay - fromState.epochDay) * NANOS_PER_DAY + toState.nanoOfDay - fromState.nanoOfDay });
            }
            const fromInstant = painlessTemporalInstantNanoseconds(fromState);
            const toInstant = painlessTemporalInstantNanoseconds(toState);
            if (fromInstant !== undefined && toInstant !== undefined) return createPainlessTemporal({ kind: "duration", nanoseconds: toInstant - fromInstant });
          }
          if (isPainlessDate(from) && isPainlessDate(to)) return createPainlessTemporal({ kind: "duration", nanoseconds: to.epochNanoseconds - from.epochNanoseconds });
          throw scriptError("DateTimeException: Duration.between requires two compatible temporal values");
        }
        break;
      }
      case "Period":
        if (method === "of") { requireArity(3); return createPainlessTemporal({ kind: "period", years: integer(0, "years"), months: integer(1, "months"), days: integer(2, "days") }); }
        if (method === "ofYears" || method === "ofMonths" || method === "ofWeeks" || method === "ofDays") {
          requireArity(1);
          const amount = integer(0, "period component");
          return createPainlessTemporal({ kind: "period", years: method === "ofYears" ? amount : 0, months: method === "ofMonths" ? amount : 0, days: method === "ofDays" ? amount : method === "ofWeeks" ? amount * 7 : 0 });
        }
        if (method === "parse") { requireArity(1); const [years, months, days] = painlessParsePeriod(args[0]); return createPainlessTemporal({ kind: "period", years, months, days }); }
        if (method === "between") {
          requireArity(2);
          const start = asState(args[0], "localDate") as Extract<PainlessTemporalState, { kind: "localDate" }>;
          const end = asState(args[1], "localDate") as Extract<PainlessTemporalState, { kind: "localDate" }>;
          return this.#periodBetween(start.epochDay, end.epochDay);
        }
        if (method === "from") { requireArity(1); return createPainlessTemporal(asState(args[0], "period") as Extract<PainlessTemporalState, { kind: "period" }>); }
        break;
      case "Year":
        if (method === "of") { requireArity(1); const year = integer(0, "year"); if (year < MIN_LOCAL_YEAR || year > MAX_LOCAL_YEAR) throw scriptError(`DateTimeException: invalid year [${year}]`); return createPainlessTemporal({ kind: "year", year }); }
        if (method === "isLeap") { requireArity(1); return painlessLeapYear(integer(0, "year")); }
        if (method === "parse") { requireArity(1); const year = Number(args[0]); if (!Number.isInteger(year) || year < MIN_LOCAL_YEAR || year > MAX_LOCAL_YEAR) throw scriptError(`DateTimeParseException: invalid year [${String(args[0])}]`); return createPainlessTemporal({ kind: "year", year }); }
        break;
      case "YearMonth":
        if (method === "of") { requireArity(2); const year = integer(0, "year"); const month = integer(1, "month"); if (year < MIN_LOCAL_YEAR || year > MAX_LOCAL_YEAR || month < 1 || month > 12) throw scriptError(`DateTimeException: invalid year-month [${year}-${month}]`); return createPainlessTemporal({ kind: "yearMonth", year, month }); }
        if (method === "parse") {
          requireArity(1);
          const match = /^([+-]?\d{4,9})-(\d{2})$/u.exec(String(args[0]));
          if (!match) throw scriptError(`DateTimeParseException: invalid year-month [${String(args[0])}]`);
          return this.#temporalStaticMethod("YearMonth", "of", [Number(match[1]), Number(match[2])]);
        }
        break;
      case "MonthDay":
        if (method === "of") { requireArity(2); const month = integer(0, "month"); const day = integer(1, "day"); painlessValidateDate(2000, month, day); return createPainlessTemporal({ kind: "monthDay", month, day }); }
        if (method === "parse") {
          requireArity(1);
          const match = /^--(\d{2})-(\d{2})$/u.exec(String(args[0]));
          if (!match) throw scriptError(`DateTimeParseException: invalid month-day [${String(args[0])}]`);
          return this.#temporalStaticMethod("MonthDay", "of", [Number(match[1]), Number(match[2])]);
        }
        break;
      case "Month":
        if (method === "of") { requireArity(1); const value = integer(0, "month"); if (value < 1 || value > 12) throw scriptError(`DateTimeException: invalid month [${value}]`); return createPainlessTemporal({ kind: "month", value }); }
        if (method === "valueOf") { requireArity(1); const value = ["JANUARY", "FEBRUARY", "MARCH", "APRIL", "MAY", "JUNE", "JULY", "AUGUST", "SEPTEMBER", "OCTOBER", "NOVEMBER", "DECEMBER"].indexOf(String(args[0])) + 1; if (value === 0) throw scriptError(`DateTimeException: invalid month [${String(args[0])}]`); return this.#temporalStaticMethod("Month", "of", [value]); }
        if (method === "values") { requireArity(0); return Array.from({ length: 12 }, (_, index) => this.#temporalStaticMethod("Month", "of", [index + 1])); }
        break;
      case "DayOfWeek":
        if (method === "of") { requireArity(1); const value = integer(0, "day of week"); if (value < 1 || value > 7) throw scriptError(`DateTimeException: invalid day of week [${value}]`); return createPainlessTemporal({ kind: "dayOfWeek", value }); }
        if (method === "valueOf") { requireArity(1); const value = ["MONDAY", "TUESDAY", "WEDNESDAY", "THURSDAY", "FRIDAY", "SATURDAY", "SUNDAY"].indexOf(String(args[0])) + 1; if (value === 0) throw scriptError(`DateTimeException: invalid day of week [${String(args[0])}]`); return this.#temporalStaticMethod("DayOfWeek", "of", [value]); }
        if (method === "values") { requireArity(0); return Array.from({ length: 7 }, (_, index) => this.#temporalStaticMethod("DayOfWeek", "of", [index + 1])); }
        break;
      case "DateTimeFormatter":
        if (method === "ofPattern") {
          requireArity(1, 2);
          const pattern = String(args[0]);
          painlessDateTimePatternTokens(pattern);
          const locale = args.length === 2 && isRecord(args[1]) && typeof args[1].locale === "string" ? args[1].locale : "en-US";
          return createPainlessTemporal({ kind: "formatter", pattern, locale });
        }
        if (method === "ofLocalizedDate" || method === "ofLocalizedTime") {
          requireArity(1);
          const style = painlessFormatStyle(args[0]);
          return createPainlessTemporal({
            kind: "formatter",
            pattern: "",
            locale: "en-US",
            localizedKind: method === "ofLocalizedDate" ? "date" : "time",
            ...(method === "ofLocalizedDate" ? { localizedDateStyle: style } : { localizedTimeStyle: style }),
          });
        }
        if (method === "ofLocalizedDateTime") {
          requireArity(1, 2);
          const dateStyle = painlessFormatStyle(args[0]);
          const timeStyle = args.length === 2 ? painlessFormatStyle(args[1]) : dateStyle;
          return createPainlessTemporal({ kind: "formatter", pattern: "", locale: "en-US", localizedKind: "dateTime", localizedDateStyle: dateStyle, localizedTimeStyle: timeStyle });
        }
        break;
      case "FormatStyle":
        if (method === "valueOf") {
          requireArity(1);
          const value = String(args[0]);
          if (!["FULL", "LONG", "MEDIUM", "SHORT"].includes(value)) throw scriptError(`IllegalArgumentException: invalid FormatStyle [${value}]`);
          return value;
        }
        if (method === "values") { requireArity(0); return ["FULL", "LONG", "MEDIUM", "SHORT"]; }
        break;
    }
    throw scriptError(`class method [${method}] is not available on [${className}]`);
  }

  #arraysMethod(method: string, args: unknown[]): unknown {
    switch (method) {
      case "asList": {
        const values = args.length === 1 && Array.isArray(args[0]) ? args[0] : args;
        return {
          __painlessListView: true,
          list: values,
          offset: 0,
          length: values.length,
          fixedSize: true,
        } satisfies PainlessListView;
      }
      case "deepEquals": {
        if (args.length !== 2) throw scriptError("Arrays.deepEquals requires two arrays");
        if (args[0] === null || args[0] === undefined || args[1] === null || args[1] === undefined) {
          return args[0] === args[1];
        }
        if (!Array.isArray(args[0]) || !Array.isArray(args[1])) throw scriptError("Arrays.deepEquals requires arrays");
        return javaCollectionEquals(args[0], args[1]);
      }
      case "deepHashCode": {
        if (args.length !== 1) throw scriptError("Arrays.deepHashCode requires one array");
        if (args[0] === null || args[0] === undefined) return 0;
        if (!Array.isArray(args[0])) throw scriptError("Arrays.deepHashCode requires an array");
        const stringHash = (value: string): number => {
          let hash = 0;
          for (let index = 0; index < value.length; index += 1) hash = (31 * hash + value.charCodeAt(index)) | 0;
          return hash;
        };
        const elementHash = (value: unknown): number => {
          if (value === null || value === undefined) return 0;
          if (typeof value === "boolean") return value ? 1231 : 1237;
          if (typeof value === "string") return stringHash(value);
          if (typeof value === "bigint") {
            const signed = BigInt.asIntN(64, value);
            return Number(BigInt.asIntN(32, signed ^ (signed >> 32n)));
          }
          if (typeof value === "number") {
            if (Number.isInteger(value)) return value | 0;
            const buffer = new ArrayBuffer(8);
            const view = new DataView(buffer);
            view.setFloat64(0, value);
            return view.getInt32(0) ^ view.getInt32(4);
          }
          if (Array.isArray(value)) return arrayHash(value);
          if (isPainlessListView(value)) return painlessListSnapshot(value).reduce<number>((hash, item) => (31 * hash + elementHash(item)) | 0, 1);
          return stringHash(javaString(value));
        };
        const arrayHash = (values: unknown[]): number => values.reduce<number>((hash, value) => (31 * hash + elementHash(value)) | 0, 1);
        return arrayHash(args[0]);
      }
      case "deepToString": {
        if (args.length !== 1) throw scriptError("Arrays.deepToString requires one array");
        if (args[0] === null || args[0] === undefined) return "null";
        if (!Array.isArray(args[0])) throw scriptError("Arrays.deepToString requires an array");
        const active = new Set<unknown[]>();
        const format = (value: unknown): string => {
          if (!Array.isArray(value)) return javaString(value);
          if (active.has(value)) return "[...]";
          active.add(value);
          const result = `[${value.map(format).join(", ")}]`;
          active.delete(value);
          return result;
        };
        return format(args[0]);
      }
      default: throw scriptError(`Arrays method [${method}] is not available`);
    }
  }

  #base64StaticMethod(method: string, args: unknown[]): PainlessBase64Value {
    if (method === "getMimeEncoder" && args.length === 2) {
      const lineLength = Number(args[0]);
      if (!Number.isInteger(lineLength) || lineLength <= 0) {
        throw scriptError("IllegalArgumentException: MIME line length must be positive");
      }
      const lineSeparator = this.#base64Bytes(args[1], "MIME line separator");
      if (lineSeparator.length === 0) throw scriptError("IllegalArgumentException: MIME line separator is empty");
      if (lineSeparator.some((byte) => /[A-Za-z0-9+/=]/u.test(String.fromCharCode(byte & 0xff)))) {
        throw scriptError("IllegalArgumentException: MIME line separator must not contain Base64 characters");
      }
      return createPainlessBase64({
        kind: "encoder",
        alphabet: "mime",
        padding: true,
        lineLength: Math.floor(lineLength / 4) * 4,
        lineSeparator,
      });
    }
    if (args.length !== 0) throw scriptError(`Base64.${method} does not accept arguments`);
    switch (method) {
      case "getEncoder": return createPainlessBase64({ kind: "encoder", alphabet: "standard", padding: true });
      case "getDecoder": return createPainlessBase64({ kind: "decoder", alphabet: "standard", padding: true });
      case "getUrlEncoder": return createPainlessBase64({ kind: "encoder", alphabet: "url", padding: true });
      case "getUrlDecoder": return createPainlessBase64({ kind: "decoder", alphabet: "url", padding: true });
      case "getMimeEncoder": return createPainlessBase64({
        kind: "encoder",
        alphabet: "mime",
        padding: true,
        lineLength: 76,
        lineSeparator: [13, 10],
      });
      case "getMimeDecoder": return createPainlessBase64({ kind: "decoder", alphabet: "mime", padding: true });
      default: throw scriptError(`Base64 method [${method}] is not available`);
    }
  }

  #base64Bytes(value: unknown, label: string): number[] {
    const values = Array.isArray(value) ? value : isPainlessListView(value) ? painlessListSnapshot(value) : undefined;
    if (!values || values.some((item) => !Number.isInteger(Number(item)) || Number(item) < -128 || Number(item) > 255)) {
      throw scriptError(`${label} must be a byte array`);
    }
    return values.map((item) => Number(item));
  }

  #base64Method(codec: PainlessBase64Value, method: string, args: unknown[]): unknown {
    const state = painlessBase64States.get(codec);
    if (!state) throw scriptError("invalid Base64 codec");
    if (state.kind === "encoder") {
      if (method === "withoutPadding") {
        if (args.length !== 0) throw scriptError("Base64.Encoder.withoutPadding does not accept arguments");
        return createPainlessBase64({ ...state, padding: false });
      }
      const encodeToBytes = (source: number[]): number[] => {
        let output = Buffer.from(source.map((byte) => byte & 0xff)).toString("base64");
        if (state.alphabet === "url") output = output.replace(/\+/gu, "-").replace(/\//gu, "_");
        if (!state.padding) output = output.replace(/=+$/u, "");
        if (state.alphabet === "mime" && state.lineLength && state.lineLength > 0 && output.length > state.lineLength) {
          const separator = Buffer.from((state.lineSeparator ?? [13, 10]).map((byte) => byte & 0xff)).toString("latin1");
          const lines: string[] = [];
          for (let start = 0; start < output.length; start += state.lineLength) {
            lines.push(output.slice(start, start + state.lineLength));
          }
          output = lines.join(separator);
        }
        return Array.from(output, (character) => character.charCodeAt(0));
      };
      if (method === "encodeToString") {
        if (args.length !== 1) throw scriptError("Base64.Encoder.encodeToString requires one byte array");
        return Buffer.from(encodeToBytes(this.#base64Bytes(args[0], "Base64 input"))).toString("latin1");
      }
      if (method === "encode") {
        if (args.length !== 2) throw scriptError("Base64.Encoder.encode requires a source and destination byte array");
        const encoded = encodeToBytes(this.#base64Bytes(args[0], "Base64 input"));
        const destination = Array.isArray(args[1]) || isPainlessListView(args[1]) ? args[1] as PainlessList : undefined;
        if (!destination) throw scriptError("Base64.Encoder.encode destination must be a byte array");
        if (painlessListSize(destination) < encoded.length) throw scriptError("IllegalArgumentException: destination byte array is too small");
        encoded.forEach((byte, index) => painlessListSet(destination, index, byte > 127 ? byte - 256 : byte));
        return encoded.length;
      }
      throw scriptError(`Base64.Encoder method [${method}] is not available`);
    }

    const decode = (input: string): number[] => {
      const alphabet = state.alphabet === "url" ? "url" : "standard";
      const normalized = state.alphabet === "mime" ? input.replace(/[^A-Za-z0-9+/=]/gu, "") : input;
      const pattern = alphabet === "url" ? /^[A-Za-z0-9_-]*={0,2}$/u : /^[A-Za-z0-9+/]*={0,2}$/u;
      if (!pattern.test(normalized)) throw scriptError("IllegalArgumentException: Illegal Base64 character");
      const firstPadding = normalized.indexOf("=");
      const paddingCount = firstPadding < 0 ? 0 : normalized.length - firstPadding;
      const contentLength = firstPadding < 0 ? normalized.length : firstPadding;
      if (paddingCount > 2 || normalized.length % 4 === 1
        || (paddingCount > 0 && (normalized.length % 4 !== 0 || (paddingCount === 2 && contentLength % 4 !== 2)
          || (paddingCount === 1 && contentLength % 4 !== 3)))) {
        throw scriptError("IllegalArgumentException: Input byte array has incorrect ending byte");
      }
      return [...Buffer.from(normalized, alphabet === "url" ? "base64url" : "base64")]
        .map((byte) => byte > 127 ? byte - 256 : byte);
    };
    const inputString = (value: unknown): string => typeof value === "string"
      ? value
      : Buffer.from(this.#base64Bytes(value, "Base64 input").map((byte) => byte & 0xff)).toString("latin1");
    if (method === "decode" && args.length === 1) return decode(inputString(args[0]));
    if (method === "decode" && args.length === 2) {
      const decoded = decode(inputString(args[0]));
      const destination = Array.isArray(args[1]) || isPainlessListView(args[1]) ? args[1] as PainlessList : undefined;
      if (!destination) throw scriptError("Base64.Decoder.decode destination must be a byte array");
      if (painlessListSize(destination) < decoded.length) throw scriptError("IllegalArgumentException: destination byte array is too small");
      decoded.forEach((byte, index) => painlessListSet(destination, index, byte));
      return decoded.length;
    }
    throw scriptError(`Base64.Decoder method [${method}] is not available`);
  }

  #collectionsMethod(method: string, args: unknown[]): unknown {
    const asList = (value: unknown): PainlessList => {
      if (Array.isArray(value) || isPainlessListView(value)) return value;
      throw scriptError(`Collections.${method} requires a list`);
    };
    const asSet = (value: unknown): PainlessSet => {
      if (value instanceof Set || isPainlessSetView(value)) return value;
      throw scriptError(`Collections.${method} requires a set`);
    };
    const asMap = (value: unknown): PainlessMap => {
      if (value instanceof Map || isPainlessMapView(value) || isRecord(value)) return value;
      throw scriptError(`Collections.${method} requires a map`);
    };
    const valuesOf = (value: unknown): unknown[] => painlessCollectionItems(value, `Collections.${method}`);
    const compareValues = (left: unknown, right: unknown, comparator?: unknown): number => this.#compareValues(left, right, comparator);
    const writeValues = (list: PainlessList, values: unknown[]): void => {
      values.forEach((value, index) => painlessListSet(list, index, value));
    };
    const readOnlyMap = (entries: Iterable<readonly [unknown, unknown]> = []): Map<unknown, unknown> => {
      const result = new Map<unknown, unknown>(entries);
      painlessReadOnlyCollections.add(result);
      return result;
    };

    switch (method) {
      case "addAll": {
        if (args.length !== 2) throw scriptError("Collections.addAll requires a collection and an array");
        const target = args[0];
        const items = valuesOf(args[1]);
        if (isPainlessArrayDeque(target)) return this.#arrayDequeMethod(target, "addAll", [items]);
        if (isPainlessLifoQueue(target)) return this.#lifoQueueMethod(target, "addAll", [items]);
        if (target instanceof Set) return this.#setMethod(target, "addAll", [items]);
        const list = asList(target);
        if (items.length === 0) return false;
        painlessListSplice(list, painlessListSize(list), 0, items);
        return true;
      }
      case "asLifoQueue": {
        if (args.length !== 1) throw scriptError("Collections.asLifoQueue requires a deque");
        if (args[0] === null || args[0] === undefined) throw scriptError("NullPointerException: Collections.asLifoQueue requires a deque");
        if (!isPainlessArrayDeque(args[0])) throw scriptError("Collections.asLifoQueue requires a Deque");
        return createPainlessLifoQueue(args[0]);
      }
      case "binarySearch": {
        if (args.length < 2 || args.length > 3) throw scriptError("Collections.binarySearch requires a list, key, and optional comparator");
        const items = painlessListSnapshot(asList(args[0]));
        let low = 0;
        let high = items.length - 1;
        while (low <= high) {
          const middle = (low + high) >>> 1;
          const order = compareValues(items[middle], args[1], args[2]);
          if (order < 0) low = middle + 1;
          else if (order > 0) high = middle - 1;
          else return middle;
        }
        return -(low + 1);
      }
      case "copy": {
        if (args.length !== 2) throw scriptError("Collections.copy requires a destination and source list");
        const destination = asList(args[0]);
        const source = painlessListSnapshot(asList(args[1]));
        if (painlessListSize(destination) < source.length) throw scriptError("destination list is too small for source list");
        source.forEach((value, index) => painlessListSet(destination, index, value));
        return undefined;
      }
      case "disjoint": {
        if (args.length !== 2) throw scriptError("Collections.disjoint requires two collections");
        const left = valuesOf(args[0]);
        const right = valuesOf(args[1]);
        return !left.some((value) => right.some((candidate) => javaCollectionEquals(value, candidate)));
      }
      case "fill": {
        if (args.length !== 2) throw scriptError("Collections.fill requires a list and value");
        const list = asList(args[0]);
        for (let index = 0; index < painlessListSize(list); index += 1) painlessListSet(list, index, args[1]);
        return undefined;
      }
      case "frequency": {
        if (args.length !== 2) throw scriptError("Collections.frequency requires a collection and value");
        return valuesOf(args[0]).filter((value) => javaCollectionEquals(value, args[1])).length;
      }
      case "indexOfSubList": case "lastIndexOfSubList": {
        if (args.length !== 2) throw scriptError(`Collections.${method} requires a source and target list`);
        const source = painlessListSnapshot(asList(args[0]));
        const target = painlessListSnapshot(asList(args[1]));
        if (target.length === 0) return method === "indexOfSubList" ? 0 : source.length;
        const start = method === "indexOfSubList" ? 0 : source.length - target.length;
        const end = method === "indexOfSubList" ? source.length - target.length : 0;
        const step = method === "indexOfSubList" ? 1 : -1;
        for (let offset = start; method === "indexOfSubList" ? offset <= end : offset >= end; offset += step) {
          if (target.every((value, index) => javaCollectionEquals(source[offset + index], value))) return offset;
        }
        return -1;
      }
      case "max": case "min": {
        if (args.length < 1 || args.length > 2) throw scriptError(`Collections.${method} requires a collection and optional comparator`);
        const items = valuesOf(args[0]);
        if (items.length === 0) throw scriptError(`Collections.${method} cannot be used with an empty collection`);
        return items.reduce((selected, candidate) => {
          const order = compareValues(candidate, selected, args[1]);
          return method === "max" ? (order > 0 ? candidate : selected) : (order < 0 ? candidate : selected);
        });
      }
      case "nCopies": {
        if (args.length !== 2) throw scriptError("Collections.nCopies requires a count and value");
        const count = Number(args[0]);
        if (!Number.isInteger(count) || count < 0) throw scriptError(`invalid list size [${String(args[0])}]`);
        return painlessReadOnlyList(Array.from({ length: count }, () => args[1]));
      }
      case "newSetFromMap": {
        if (args.length !== 1) throw scriptError("Collections.newSetFromMap requires a map");
        const map = asMap(args[0]);
        if (painlessMapSize(map) !== 0) throw scriptError("IllegalArgumentException: map must be empty");
        return { __painlessSetView: true, mapBacking: map, readOnly: false } satisfies PainlessSetView;
      }
      case "replaceAll": {
        if (args.length !== 3) throw scriptError("Collections.replaceAll requires a list, old value, and new value");
        const list = asList(args[0]);
        let changed = false;
        for (let index = 0; index < painlessListSize(list); index += 1) {
          if (javaCollectionEquals(painlessListGet(list, index), args[1])) {
            painlessListSet(list, index, args[2]);
            changed = true;
          }
        }
        return changed;
      }
      case "reverse": {
        if (args.length !== 1) throw scriptError("Collections.reverse requires a list");
        const list = asList(args[0]);
        const values = painlessListSnapshot(list).reverse();
        writeValues(list, values);
        return undefined;
      }
      case "reverseOrder": {
        if (args.length > 1 || (args.length === 1 && args[0] === null)) throw scriptError("reverseOrder requires a non-null comparator when supplied");
        return args.length === 0 ? PAINLESS_REVERSE_COMPARATOR : createPainlessComparator({ comparator: args[0], reverse: true });
      }
      case "rotate": {
        if (args.length !== 2) throw scriptError("Collections.rotate requires a list and distance");
        const list = asList(args[0]);
        const values = painlessListSnapshot(list);
        if (values.length === 0) return undefined;
        const distance = Number(args[1]);
        if (!Number.isInteger(distance)) throw scriptError(`invalid rotation distance [${String(args[1])}]`);
        const shift = ((distance % values.length) + values.length) % values.length;
        if (shift !== 0) writeValues(list, values.slice(-shift).concat(values.slice(0, -shift)));
        return undefined;
      }
      case "shuffle": {
        if (args.length < 1 || args.length > 2) throw scriptError("Collections.shuffle requires a list and optional Random");
        const list = asList(args[0]);
        if (args.length === 2 && !isPainlessRandom(args[1])) throw scriptError("Collections.shuffle requires a Random instance when supplied");
        for (let index = painlessListSize(list); index > 1; index -= 1) {
          const selected = args.length === 2
            ? painlessRandomNextInt(args[1] as PainlessRandomValue, index)
            : cryptoRandomInt(index);
          const currentIndex = index - 1;
          const currentValue = painlessListGet(list, currentIndex);
          const selectedValue = painlessListGet(list, selected);
          painlessListSet(list, selected, currentValue);
          painlessListSet(list, currentIndex, selectedValue);
        }
        return undefined;
      }
      case "singleton": {
        if (args.length !== 1) throw scriptError("Collections.singleton requires a value");
        const result = new Set<unknown>([args[0]]);
        painlessReadOnlyCollections.add(result);
        return result;
      }
      case "singletonList": {
        if (args.length !== 1) throw scriptError("Collections.singletonList requires a value");
        return painlessReadOnlyList([args[0]]);
      }
      case "singletonMap": {
        if (args.length !== 2) throw scriptError("Collections.singletonMap requires a key and value");
        return readOnlyMap([[args[0], args[1]]]);
      }
      case "sort": {
        if (args.length < 1 || args.length > 2) throw scriptError("Collections.sort requires a list and optional comparator");
        const list = asList(args[0]);
        const values = painlessListSnapshot(list);
        values.sort((left, right) => compareValues(left, right, args[1]));
        writeValues(list, values);
        return undefined;
      }
      case "swap": {
        if (args.length !== 3) throw scriptError("Collections.swap requires a list and two indices");
        const list = asList(args[0]);
        const first = Number(args[1]);
        const second = Number(args[2]);
        const firstValue = painlessListGet(list, first);
        const secondValue = painlessListGet(list, second);
        painlessListSet(list, first, secondValue);
        painlessListSet(list, second, firstValue);
        return undefined;
      }
      case "emptyList": return painlessReadOnlyList([]);
      case "unmodifiableList": return painlessUnmodifiableList(asList(args[0]));
      case "emptyMap": return readOnlyMap();
      case "emptySet": {
        const empty = new Set<unknown>();
        painlessReadOnlyCollections.add(empty);
        return empty;
      }
      case "unmodifiableCollection": {
        const collection = args[0];
        if (collection instanceof Set || isPainlessSetView(collection)) return painlessUnmodifiableSet(collection);
        return painlessUnmodifiableList(asList(collection));
      }
      case "unmodifiableMap": {
        const map = asMap(args[0]);
        return { __painlessMapView: true, backing: painlessMapSource(map) } satisfies PainlessMapView;
      }
      case "unmodifiableSet": {
        const set = asSet(args[0]);
        return painlessUnmodifiableSet(set);
      }
      case "emptyEnumeration":
        return painlessIterator("enumeration", { kind: "snapshot", items: [] });
      case "emptyIterator":
        return painlessIterator("iterator", { kind: "snapshot", items: [] });
      case "emptyListIterator":
        return painlessIterator("listIterator", { kind: "snapshot", items: [] });
      case "enumeration": {
        if (args.length !== 1) throw scriptError("Collections.enumeration requires a collection");
        return painlessIterator("enumeration", { kind: "snapshot", items: valuesOf(args[0]) });
      }
      case "list": {
        const enumeration = args[0];
        if (!isPainlessIterator(enumeration) || enumeration.kind !== "enumeration") {
          throw scriptError("Collections.list requires an enumeration");
        }
        const values: unknown[] = [];
        while (this.#iteratorMethod(enumeration, "hasMoreElements", [])) {
          values.push(this.#iteratorMethod(enumeration, "nextElement", []));
        }
        return values;
      }
      default: throw scriptError(`Collections method [${method}] is not available`);
    }
  }

  #mapOperations(receiver: PainlessMap, method: string, args: unknown[]): unknown {
    const source = painlessMapSource(receiver);
    const nativeMap = source instanceof Map;
    if ((isPainlessMapView(receiver) || painlessReadOnlyCollections.has(receiver) || painlessReadOnlyCollections.has(source))
      && ["put", "putAll", "putIfAbsent", "compute", "computeIfAbsent", "computeIfPresent", "merge", "remove", "replace", "clear", "replaceAll"].includes(method)) {
      throw scriptError("unmodifiable map");
    }
    const locateKey = (key: unknown): unknown => {
      if (!nativeMap || source.has(key)) return nativeMap ? key : String(key);
      for (const existing of source.keys()) if (javaCollectionEquals(existing, key)) return existing;
      return key;
    };
    const has = (key: unknown): boolean => nativeMap
      ? source.has(locateKey(key))
      : Object.hasOwn(source, String(key));
    const get = (key: unknown): unknown => nativeMap
      ? source.get(locateKey(key))
      : source[String(key)];
    const set = (key: unknown, value: unknown): void => {
      const inserted = !has(key);
      if (nativeMap) source.set(locateKey(key), value);
      else {
        const normalized = String(key);
        if (!isSafePathSegment(normalized)) throw scriptError("map keys must not be [__proto__], [constructor], or [prototype]");
        setPainlessProperty(source, normalized, value);
      }
      if (inserted) painlessMapRecordModification(receiver);
    };
    const remove = (key: unknown): void => {
      if (!has(key)) return;
      if (nativeMap) source.delete(locateKey(key));
      else {
        const normalized = String(key);
        if (!isSafePathSegment(normalized)) throw scriptError("map keys must not be [__proto__], [constructor], or [prototype]");
        delete source[normalized];
      }
      painlessMapRecordModification(receiver);
    };
    const entries = (): [unknown, unknown][] => nativeMap
      ? [...source.entries()]
      : Object.entries(source);

    switch (method) {
      case "get": return get(args[0]);
      case "getOrDefault": return has(args[0]) ? get(args[0]) : args[1];
      case "put": {
        const key = args[0];
        const old = has(key) ? get(key) : undefined;
        set(key, args[1]);
        return old;
      }
      case "putAll": {
        const source = args[0];
        const sourceEntries = source instanceof Map || isPainlessMapView(source)
          ? painlessMapEntries(source)
          : isRecord(source) ? Object.entries(source) : undefined;
        if (!sourceEntries) throw scriptError("putAll requires a map");
        for (const [key, value] of sourceEntries) set(key, value);
        return undefined;
      }
      case "putIfAbsent": {
        const key = args[0];
        const old = has(key) ? get(key) : undefined;
        if (old === undefined || old === null) set(key, args[1]);
        return old;
      }
      case "compute": case "computeIfAbsent": case "computeIfPresent": {
        const key = args[0];
        const present = has(key);
        const old = present ? get(key) : undefined;
        if (method === "computeIfAbsent" && old !== undefined && old !== null) return old;
        if (method === "computeIfPresent" && (old === undefined || old === null)) return old;
        const computed = method === "computeIfAbsent"
          ? this.#invokeCallback(args[1] as Record<string, unknown>, [args[0]])
          : this.#invokeCallback(args[1] as Record<string, unknown>, [args[0], old === undefined ? null : old]);
        if (computed === undefined || computed === null) {
          if (method !== "computeIfAbsent") remove(key);
        } else set(key, computed);
        return computed;
      }
      case "merge": {
        const key = args[0];
        const supplied = args[1];
        if (supplied === undefined || supplied === null) throw scriptError("merge value must not be null");
        const old = has(key) ? get(key) : undefined;
        if (old === undefined || old === null) {
          set(key, supplied);
          return supplied;
        }
        const merged = this.#invokeCallback(args[2] as Record<string, unknown>, [old, supplied]);
        if (merged === undefined || merged === null) remove(key);
        else set(key, merged);
        return merged;
      }
      case "containsKey": return has(args[0]);
      case "containsValue": return entries().some(([, value]) => javaCollectionEquals(value, args[0]));
      case "keySet": return entries().map(([key]) => key);
      case "values": return entries().map(([, value]) => value);
      case "entrySet": return entries().map(([key, value]) => ({ __painlessMapEntry: true, key, value }));
      case "remove": {
        const key = args[0];
        if (!has(key)) return args.length > 1 ? false : undefined;
        const old = get(key);
        if (args.length > 1) {
          if (!javaCollectionEquals(old, args[1])) return false;
          remove(key);
          return true;
        }
        remove(key);
        return old;
      }
      case "replace": {
        const key = args[0];
        if (!has(key)) return args.length > 2 ? false : undefined;
        const old = get(key);
        if (args.length > 2) {
          if (!javaCollectionEquals(old, args[1])) return false;
          set(key, args[2]);
          return true;
        }
        set(key, args[1]);
        return old;
      }
      case "clear": {
        if (entries().length > 0) {
          if (nativeMap) source.clear();
          else for (const key of Object.keys(source)) delete source[key];
          painlessMapRecordModification(receiver);
        }
        return undefined;
      }
      case "isEmpty": return entries().length === 0;
      case "size": return entries().length;
      case "forEach": {
        if (args.length !== 1) throw scriptError("forEach requires a consumer");
        for (const [key, value] of entries()) this.#invokeCallback(args[0] as Record<string, unknown>, [key, value]);
        return undefined;
      }
      case "replaceAll": {
        if (args.length !== 1) throw scriptError("replaceAll requires a function");
        for (const [key, value] of entries()) set(key, this.#invokeCallback(args[0] as Record<string, unknown>, [key, value]));
        return undefined;
      }
      default: throw scriptError(`map method [${method}] is not available`);
    }
  }

  #setMethod(receiver: PainlessSet, method: string, args: unknown[]): unknown {
    const mapBacking = isPainlessSetView(receiver) ? receiver.mapBacking : undefined;
    const source = mapBacking ? undefined : painlessSetSource(receiver);
    const readOnly = (isPainlessSetView(receiver) && receiver.readOnly !== false)
      || painlessReadOnlyCollections.has(receiver)
      || (source !== undefined && painlessReadOnlyCollections.has(source));
    const values = (): unknown[] => painlessSetItems(receiver);
    const hasValue = (value: unknown): boolean => mapBacking
      ? Boolean(this.#mapMethod(mapBacking, "containsKey", [value]))
      : values().some((existing) => javaCollectionEquals(existing, value));
    const addValue = (value: unknown): boolean => {
      if (hasValue(value)) return false;
      if (mapBacking) this.#mapMethod(mapBacking, "put", [value, true]);
      else {
        source!.add(value);
        painlessSetRecordModification(source!);
      }
      return true;
    };
    const removeValue = (value: unknown): boolean => {
      if (!hasValue(value)) return false;
      if (mapBacking) this.#mapMethod(mapBacking, "remove", [value]);
      else {
        source!.delete(value);
        painlessSetRecordModification(source!);
      }
      return true;
    };
    if (readOnly && ["add", "addAll", "remove", "removeAll", "retainAll", "removeIf", "clear"].includes(method)) {
      throw scriptError("unmodifiable set");
    }
    switch (method) {
      case "add": return addValue(args[0]);
      case "addAll": {
        let changed = false;
        for (const value of painlessCollectionItems(args[0], method)) changed = addValue(value) || changed;
        return changed;
      }
      case "contains": return hasValue(args[0]);
      case "containsAll": return painlessCollectionItems(args[0], method).every(hasValue);
      case "remove": {
        for (const value of values()) {
          if (javaCollectionEquals(value, args[0])) return removeValue(value);
        }
        return false;
      }
      case "removeAll": {
        let changed = false;
        const candidates = painlessCollectionItems(args[0], method);
        for (const value of values()) {
          if (candidates.some((candidate) => javaCollectionEquals(value, candidate))) changed = removeValue(value) || changed;
        }
        return changed;
      }
      case "retainAll": {
        const retained = painlessCollectionItems(args[0], method);
        let changed = false;
        for (const value of values()) {
          if (!retained.some((candidate) => javaCollectionEquals(value, candidate))) changed = removeValue(value) || changed;
        }
        return changed;
      }
      case "removeIf": {
        if (args.length !== 1) throw scriptError("removeIf requires a predicate");
        let removed = false;
        for (const value of values()) {
          if (truthy(this.#invokeCallback(args[0] as Record<string, unknown>, [value]))) {
            removed = removeValue(value) || removed;
          }
        }
        return removed;
      }
      case "forEach": {
        if (args.length !== 1) throw scriptError("forEach requires a consumer");
        for (const value of values()) this.#invokeCallback(args[0] as Record<string, unknown>, [value]);
        return undefined;
      }
      case "clear":
        if (mapBacking) this.#mapMethod(mapBacking, "clear", []);
        else if (source!.size > 0) {
          source!.clear();
          painlessSetRecordModification(source!);
        }
        return undefined;
      case "size": return mapBacking ? painlessMapSize(mapBacking) : source!.size;
      case "isEmpty": return mapBacking ? painlessMapSize(mapBacking) === 0 : source!.size === 0;
      case "toArray": return values();
      case "stream": return this.#collectionStream(values, () => mapBacking
        ? painlessMapModificationCount(mapBacking)
        : painlessSetModificationCount(source!), "object", SPLITERATOR_DISTINCT | SPLITERATOR_SIZED);
      case "iterator": return painlessIterator("iterator", { kind: "set", set: receiver });
      default: throw scriptError(`set method [${method}] is not available`);
    }
  }

  #objectMethod(receiver: Record<string, unknown>, method: string, args: unknown[]): unknown {
    switch (method) {
      case "getKey": if (receiver.__painlessMapEntry === true) return receiver.key; break;
      case "getValue": if (receiver.__painlessMapEntry === true) return receiver.value; break;
      case "toString": return javaString(receiver);
    }
    return this.#mapOperations(receiver, method, args);
  }

  #periodBetween(startEpochDay: number, endEpochDay: number): PainlessTemporalValue {
    if (startEpochDay === endEpochDay) return createPainlessTemporal({ kind: "period", years: 0, months: 0, days: 0 });
    const sign = endEpochDay < startEpochDay ? -1 : 1;
    const start = sign > 0 ? startEpochDay : endEpochDay;
    const end = sign > 0 ? endEpochDay : startEpochDay;
    const startParts = painlessDateParts(start);
    const endParts = painlessDateParts(end);
    let totalMonths = (endParts.year - startParts.year) * 12 + endParts.month - startParts.month;
    if (endParts.day < startParts.day) totalMonths -= 1;
    const monthAdjusted = painlessAddMonthsToEpochDay(start, totalMonths);
    const days = end - monthAdjusted;
    return painlessPeriodForMonths(sign * totalMonths, sign * days);
  }

  #temporalMethod(receiver: PainlessTemporalValue, method: string, args: unknown[]): unknown {
    const state = painlessTemporalState(receiver);
    const requireArity = (min: number, max = min): void => {
      if (args.length < min || args.length > max) throw scriptError(`DateTimeException: ${method} received an invalid number of arguments`);
    };
    const integer = (index: number, label: string): number => painlessTemporalInteger(args[index], label);
    const long = (index: number, label: string): bigint => painlessLong(args[index], label);
    const temporalState = <K extends PainlessTemporalState["kind"]>(value: unknown, kind: K): Extract<PainlessTemporalState, { kind: K }> => {
      if (!isPainlessTemporal(value)) throw scriptError(`DateTimeException: ${method} requires a java.time value`);
      const candidate = painlessTemporalState(value);
      if (candidate.kind !== kind) throw scriptError(`DateTimeException: ${method} requires [${kind}]`);
      return candidate as Extract<PainlessTemporalState, { kind: K }>;
    };
    const requirePeriod = (value: unknown): Extract<PainlessTemporalState, { kind: "period" }> => temporalState(value, "period");
    const requireDuration = (value: unknown): Extract<PainlessTemporalState, { kind: "duration" }> => temporalState(value, "duration");
    const addDateTimeNanos = (dateTime: Extract<PainlessTemporalState, { kind: "localDateTime" }>, nanoseconds: bigint): PainlessTemporalValue => {
      const dayAndTime = BigInt(dateTime.epochDay) * NANOS_PER_DAY + dateTime.nanoOfDay + nanoseconds;
      const epochDay = Number(floorDivideBigInt(dayAndTime, NANOS_PER_DAY));
      return painlessCreateLocalDateTime(epochDay, positiveRemainderBigInt(dayAndTime, NANOS_PER_DAY));
    };
    const addLocalDateTimeUnit = (dateTime: Extract<PainlessTemporalState, { kind: "localDateTime" }>, amount: bigint, unit: string): PainlessTemporalValue => {
      if (["DAYS", "WEEKS", "MONTHS", "YEARS", "DECADES", "CENTURIES", "MILLENNIA"].includes(unit)) {
        return painlessCreateLocalDateTime(painlessAddDateUnits(dateTime.epochDay, amount, unit), dateTime.nanoOfDay);
      }
      if (unit === "ERAS") {
        const parts = painlessDateParts(dateTime.epochDay);
        const currentEra = parts.year <= 0 ? 0 : 1;
        const nextEra = currentEra + Number(amount);
        if (nextEra < 0 || nextEra > 1) throw scriptError("DateTimeException: invalid era adjustment");
        return painlessCreateLocalDateTime(painlessDaysFromCivil(nextEra === 0 ? 1 - Math.abs(parts.year) : Math.abs(parts.year), parts.month, Math.min(parts.day, painlessDaysInMonth(nextEra === 0 ? 1 - Math.abs(parts.year) : Math.abs(parts.year), parts.month))), dateTime.nanoOfDay);
      }
      const multiplier: Record<string, bigint> = {
        NANOS: 1n, MICROS: 1_000n, MILLIS: NANOS_PER_MILLISECOND, SECONDS: NANOS_PER_SECOND,
        MINUTES: NANOS_PER_MINUTE, HOURS: NANOS_PER_HOUR, HALF_DAYS: 12n * NANOS_PER_HOUR,
      };
      const factor = multiplier[unit];
      if (factor === undefined) throw scriptError(`UnsupportedTemporalTypeException: unit [${unit}] cannot be used with LocalDateTime`);
      return addDateTimeNanos(dateTime, amount * factor);
    };
    const addTimeUnit = (nanoOfDay: bigint, amount: bigint, unit: string): bigint => {
      const multiplier: Record<string, bigint> = {
        NANOS: 1n, MICROS: 1_000n, MILLIS: NANOS_PER_MILLISECOND, SECONDS: NANOS_PER_SECOND,
        MINUTES: NANOS_PER_MINUTE, HOURS: NANOS_PER_HOUR, HALF_DAYS: 12n * NANOS_PER_HOUR,
      };
      const factor = multiplier[unit];
      if (factor === undefined) throw scriptError(`UnsupportedTemporalTypeException: unit [${unit}] cannot be used with LocalTime`);
      return positiveRemainderBigInt(nanoOfDay + amount * factor, NANOS_PER_DAY);
    };
    const addPeriodToLocalDate = (epochDay: number, period: Extract<PainlessTemporalState, { kind: "period" }>, direction: number): number => {
      return painlessPeriodOnDate(epochDay, period, direction);
    };
    const withDatePart = (epochDay: number, field: string, value: number): number => {
      const parts = painlessDateParts(epochDay);
      switch (field) {
        case "YEAR":
          if (value < MIN_LOCAL_YEAR || value > MAX_LOCAL_YEAR) throw scriptError(`DateTimeException: invalid value for Year [${value}]`);
          return painlessDaysFromCivil(value, parts.month, Math.min(parts.day, painlessDaysInMonth(value, parts.month)));
        case "MONTH_OF_YEAR": return painlessAddMonthsToEpochDay(epochDay, value - parts.month);
        case "DAY_OF_MONTH": painlessValidateDate(parts.year, parts.month, value); return painlessDaysFromCivil(parts.year, parts.month, value);
        case "DAY_OF_YEAR":
          if (value < 1 || value > (painlessLeapYear(parts.year) ? 366 : 365)) throw scriptError(`DateTimeException: invalid day of year [${value}]`);
          return painlessDaysFromCivil(parts.year, 1, 1) + value - 1;
        default: throw scriptError(`UnsupportedTemporalTypeException: field [${field}] cannot be used with a local date`);
      }
    };
    if (method === "toString") return painlessTemporalToString(receiver);
    if (method === "equals") {
      requireArity(1);
      return isPainlessTemporal(args[0]) && painlessTemporalState(args[0]).kind === state.kind && painlessTemporalCompare(receiver, args[0]) === 0;
    }
    if (method === "compareTo") {
      requireArity(1);
      if (state.kind === "period" || state.kind === "formatter") throw scriptError(`method [compareTo] is not available on [${state.kind}]`);
      if (!isPainlessTemporal(args[0])) throw scriptError(`ClassCastException: ${method} requires a java.time value`);
      return painlessTemporalCompare(receiver, args[0]);
    }
    if (method === "format" && state.kind !== "formatter") {
      requireArity(1);
      const formatter = temporalState(args[0], "formatter") as Extract<PainlessTemporalState, { kind: "formatter" }>;
      return painlessDateTimeFormatterFormat(receiver, formatter);
    }
    if (method === "hashCode") return Number(BigInt.asIntN(32, BigInt(painlessTemporalToString(receiver).split("").reduce((hash, char) => (Math.imul(hash, 31) + char.charCodeAt(0)) | 0, 0))));

    switch (state.kind) {
      case "localDate": {
        const parts = painlessDateParts(state.epochDay);
        const setField = (field: string, value: number): PainlessTemporalValue => createPainlessTemporal({ kind: "localDate", epochDay: withDatePart(state.epochDay, field, value) });
        switch (method) {
          case "getYear": return parts.year;
          case "getMonthValue": return parts.month;
          case "getMonth": return createPainlessTemporal({ kind: "month", value: parts.month });
          case "getDayOfMonth": return parts.day;
          case "getDayOfYear": return painlessDayOfYear(state.epochDay);
          case "getDayOfWeek": return createPainlessTemporal({ kind: "dayOfWeek", value: painlessDayOfWeek(state.epochDay) });
          case "getChronology": return "ISO";
          case "toEpochDay": return state.epochDay;
          case "isLeapYear": return painlessLeapYear(parts.year);
          case "lengthOfMonth": return painlessDaysInMonth(parts.year, parts.month);
          case "lengthOfYear": return painlessLeapYear(parts.year) ? 366 : 365;
          case "plusYears": case "minusYears": case "plusMonths": case "minusMonths": case "plusWeeks": case "minusWeeks": case "plusDays": case "minusDays": {
            requireArity(1);
            const amount = long(0, "date adjustment") * (method.startsWith("minus") ? -1n : 1n);
            const unit = method.endsWith("Years") ? "YEARS" : method.endsWith("Months") ? "MONTHS" : method.endsWith("Weeks") ? "WEEKS" : "DAYS";
            return createPainlessTemporal({ kind: "localDate", epochDay: painlessAddDateUnits(state.epochDay, amount, unit) });
          }
          case "plus": case "minus": {
            requireArity(1, 2);
            const direction = method === "minus" ? -1n : 1n;
            if (args.length === 1) return createPainlessTemporal({ kind: "localDate", epochDay: addPeriodToLocalDate(state.epochDay, requirePeriod(args[0]), Number(direction)) });
            return createPainlessTemporal({ kind: "localDate", epochDay: painlessAddDateUnits(state.epochDay, long(0, "date adjustment") * direction, painlessUnitName(args[1])) });
          }
          case "withYear": case "withMonth": case "withDayOfMonth": case "withDayOfYear": {
            requireArity(1);
            const field = method === "withYear" ? "YEAR" : method === "withMonth" ? "MONTH_OF_YEAR" : method === "withDayOfMonth" ? "DAY_OF_MONTH" : "DAY_OF_YEAR";
            return setField(field, integer(0, field));
          }
          case "with": {
            requireArity(2);
            if (isPainlessTemporal(args[0]) && painlessTemporalState(args[0]).kind === "period") return createPainlessTemporal({ kind: "localDate", epochDay: addPeriodToLocalDate(state.epochDay, requirePeriod(args[0]), 1) });
            return setField(String(args[0]), integer(1, "temporal field value"));
          }
          case "atStartOfDay": {
            requireArity(0, 1);
            if (args.length === 1) {
              const parts = painlessDateParts(state.epochDay);
              return painlessCreateZonedDateTime(JodaZonedDateTime.of(parts.year, parts.month, parts.day, 0, 0, 0, 0, painlessJodaZoneId(args[0])));
            }
            return painlessCreateLocalDateTime(state.epochDay, 0n);
          }
          case "atTime": {
            requireArity(1, 4);
            if (args.length === 1 && isPainlessTemporal(args[0])) {
              const time = temporalState(args[0], "localTime") as Extract<PainlessTemporalState, { kind: "localTime" }>;
              return painlessCreateLocalDateTime(state.epochDay, time.nanoOfDay);
            }
            const time = painlessCreateLocalTime(integer(0, "hour"), integer(1, "minute"), args.length > 2 ? integer(2, "second") : 0, args.length > 3 ? integer(3, "nano of second") : 0);
            return painlessCreateLocalDateTime(state.epochDay, (painlessTemporalState(time) as Extract<PainlessTemporalState, { kind: "localTime" }>).nanoOfDay);
          }
          case "until": {
            requireArity(1);
            const end = temporalState(args[0], "localDate") as Extract<PainlessTemporalState, { kind: "localDate" }>;
            return this.#periodBetween(state.epochDay, end.epochDay);
          }
          default: break;
        }
        break;
      }
      case "localTime": {
        const hour = Number(state.nanoOfDay / NANOS_PER_HOUR);
        const minute = Number((state.nanoOfDay / NANOS_PER_MINUTE) % 60n);
        const second = Number((state.nanoOfDay / NANOS_PER_SECOND) % 60n);
        const nano = Number(state.nanoOfDay % NANOS_PER_SECOND);
        switch (method) {
          case "getHour": return hour;
          case "getMinute": return minute;
          case "getSecond": return second;
          case "getNano": return nano;
          case "toNanoOfDay": return state.nanoOfDay;
          case "toSecondOfDay": return Number(state.nanoOfDay / NANOS_PER_SECOND);
          case "isAfter": case "isBefore": {
            requireArity(1);
            const other = temporalState(args[0], "localTime") as Extract<PainlessTemporalState, { kind: "localTime" }>;
            return method === "isAfter" ? state.nanoOfDay > other.nanoOfDay : state.nanoOfDay < other.nanoOfDay;
          }
          case "plusHours": case "minusHours": case "plusMinutes": case "minusMinutes": case "plusSeconds": case "minusSeconds": case "plusNanos": case "minusNanos": {
            requireArity(1);
            const amount = long(0, "time adjustment") * (method.startsWith("minus") ? -1n : 1n);
            const unit = method.endsWith("Hours") ? "HOURS" : method.endsWith("Minutes") ? "MINUTES" : method.endsWith("Seconds") ? "SECONDS" : "NANOS";
            return createPainlessTemporal({ kind: "localTime", nanoOfDay: addTimeUnit(state.nanoOfDay, amount, unit) });
          }
          case "plus": case "minus": {
            requireArity(1, 2);
            const direction = method === "minus" ? -1n : 1n;
            if (args.length === 1) return createPainlessTemporal({ kind: "localTime", nanoOfDay: positiveRemainderBigInt(state.nanoOfDay + requireDuration(args[0]).nanoseconds * direction, NANOS_PER_DAY) });
            return createPainlessTemporal({ kind: "localTime", nanoOfDay: addTimeUnit(state.nanoOfDay, long(0, "time adjustment") * direction, painlessUnitName(args[1])) });
          }
          case "withHour": case "withMinute": case "withSecond": case "withNano": {
            requireArity(1);
            const values = { hour, minute, second, nano };
            if (method === "withHour") values.hour = integer(0, "hour");
            else if (method === "withMinute") values.minute = integer(0, "minute");
            else if (method === "withSecond") values.second = integer(0, "second");
            else values.nano = integer(0, "nano of second");
            return painlessCreateLocalTime(values.hour, values.minute, values.second, values.nano);
          }
          case "with": {
            requireArity(2);
            const field = String(args[0]);
            const values = { hour, minute, second, nano };
            if (field === "HOUR_OF_DAY") values.hour = integer(1, "hour");
            else if (field === "MINUTE_OF_HOUR") values.minute = integer(1, "minute");
            else if (field === "SECOND_OF_MINUTE") values.second = integer(1, "second");
            else if (field === "NANO_OF_SECOND") values.nano = integer(1, "nano of second");
            else throw scriptError(`UnsupportedTemporalTypeException: field [${field}] cannot be used with LocalTime`);
            return painlessCreateLocalTime(values.hour, values.minute, values.second, values.nano);
          }
          case "truncatedTo": {
            requireArity(1);
            const factor = painlessDurationUnitNanoseconds(painlessUnitName(args[0]));
            if (factor <= 0n || NANOS_PER_DAY % factor !== 0n) throw scriptError("UnsupportedTemporalTypeException: unit must divide a standard day");
            return createPainlessTemporal({ kind: "localTime", nanoOfDay: state.nanoOfDay / factor * factor });
          }
          case "atDate": {
            requireArity(1);
            const date = temporalState(args[0], "localDate") as Extract<PainlessTemporalState, { kind: "localDate" }>;
            return painlessCreateLocalDateTime(date.epochDay, state.nanoOfDay);
          }
          default: break;
        }
        break;
      }
      case "localDateTime": {
        const dateParts = painlessDateParts(state.epochDay);
        const hour = Number(state.nanoOfDay / NANOS_PER_HOUR);
        const minute = Number((state.nanoOfDay / NANOS_PER_MINUTE) % 60n);
        const second = Number((state.nanoOfDay / NANOS_PER_SECOND) % 60n);
        const nano = Number(state.nanoOfDay % NANOS_PER_SECOND);
        const withDate = (field: string, value: number): PainlessTemporalValue => painlessCreateLocalDateTime(withDatePart(state.epochDay, field, value), state.nanoOfDay);
        const withTime = (h: number, m: number, s: number, n: number): PainlessTemporalValue => {
          const time = painlessCreateLocalTime(h, m, s, n);
          return painlessCreateLocalDateTime(state.epochDay, (painlessTemporalState(time) as Extract<PainlessTemporalState, { kind: "localTime" }>).nanoOfDay);
        };
        switch (method) {
          case "getYear": return dateParts.year;
          case "getMonthValue": return dateParts.month;
          case "getMonth": return createPainlessTemporal({ kind: "month", value: dateParts.month });
          case "getDayOfMonth": return dateParts.day;
          case "getDayOfYear": return painlessDayOfYear(state.epochDay);
          case "getDayOfWeek": return createPainlessTemporal({ kind: "dayOfWeek", value: painlessDayOfWeek(state.epochDay) });
          case "getHour": return hour;
          case "getMinute": return minute;
          case "getSecond": return second;
          case "getNano": return nano;
          case "toLocalDate": return createPainlessTemporal({ kind: "localDate", epochDay: state.epochDay });
          case "toLocalTime": return createPainlessTemporal({ kind: "localTime", nanoOfDay: state.nanoOfDay });
          case "getChronology": return "ISO";
          case "plusYears": case "minusYears": case "plusMonths": case "minusMonths": case "plusWeeks": case "minusWeeks": case "plusDays": case "minusDays": {
            requireArity(1);
            const amount = long(0, "date adjustment") * (method.startsWith("minus") ? -1n : 1n);
            const unit = method.endsWith("Years") ? "YEARS" : method.endsWith("Months") ? "MONTHS" : method.endsWith("Weeks") ? "WEEKS" : "DAYS";
            return painlessCreateLocalDateTime(painlessAddDateUnits(state.epochDay, amount, unit), state.nanoOfDay);
          }
          case "plusHours": case "minusHours": case "plusMinutes": case "minusMinutes": case "plusSeconds": case "minusSeconds": case "plusNanos": case "minusNanos": {
            requireArity(1);
            const amount = long(0, "time adjustment") * (method.startsWith("minus") ? -1n : 1n);
            const unit = method.endsWith("Hours") ? "HOURS" : method.endsWith("Minutes") ? "MINUTES" : method.endsWith("Seconds") ? "SECONDS" : "NANOS";
            return addLocalDateTimeUnit(state, amount, unit);
          }
          case "plus": case "minus": {
            requireArity(1, 2);
            const direction = method === "minus" ? -1n : 1n;
            if (args.length === 1 && isPainlessTemporal(args[0])) {
              const amount = painlessTemporalState(args[0]);
              if (amount.kind === "period") return painlessCreateLocalDateTime(addPeriodToLocalDate(state.epochDay, amount, Number(direction)), state.nanoOfDay);
              if (amount.kind === "duration") return addDateTimeNanos(state, amount.nanoseconds * direction);
            }
            if (args.length === 1) throw scriptError("DateTimeException: LocalDateTime.plus or minus requires a Period or Duration");
            return addLocalDateTimeUnit(state, long(0, "temporal amount") * direction, painlessUnitName(args[1]));
          }
          case "withYear": return withDate("YEAR", integer(0, "year"));
          case "withMonth": return withDate("MONTH_OF_YEAR", integer(0, "month"));
          case "withDayOfMonth": return withDate("DAY_OF_MONTH", integer(0, "day of month"));
          case "withDayOfYear": return withDate("DAY_OF_YEAR", integer(0, "day of year"));
          case "withHour": return withTime(integer(0, "hour"), minute, second, nano);
          case "withMinute": return withTime(hour, integer(0, "minute"), second, nano);
          case "withSecond": return withTime(hour, minute, integer(0, "second"), nano);
          case "with": {
            requireArity(2);
            const field = String(args[0]);
            const value = integer(1, "temporal field value");
            if (["YEAR", "MONTH_OF_YEAR", "DAY_OF_MONTH", "DAY_OF_YEAR"].includes(field)) return withDate(field, value);
            if (field === "HOUR_OF_DAY") return withTime(value, minute, second, nano);
            if (field === "MINUTE_OF_HOUR") return withTime(hour, value, second, nano);
            if (field === "SECOND_OF_MINUTE") return withTime(hour, minute, value, nano);
            if (field === "NANO_OF_SECOND") return withTime(hour, minute, second, value);
            throw scriptError(`UnsupportedTemporalTypeException: field [${field}] cannot be used with LocalDateTime`);
          }
          case "atZone": {
            requireArity(1);
            return painlessCreateZonedDateTime(JodaZonedDateTime.of(painlessJodaLocalDateTime(state.epochDay, state.nanoOfDay), painlessJodaZoneId(args[0])));
          }
          case "atOffset": {
            requireArity(1);
            return painlessCreateOffsetDateTime(JodaOffsetDateTime.of(painlessJodaLocalDateTime(state.epochDay, state.nanoOfDay), painlessJodaZoneOffset(args[0])));
          }
          case "toInstant": {
            requireArity(1);
            const offset = painlessJodaZoneOffset(args[0]);
            const local = painlessJodaLocalDateTime(state.epochDay, state.nanoOfDay);
            return createPainlessTemporal({ kind: "instant", epochNanoseconds: painlessInstantNanosecondsFromJoda(local.toInstant(offset)) });
          }
          case "truncatedTo": {
            requireArity(1);
            const factor = painlessDurationUnitNanoseconds(painlessUnitName(args[0]));
            if (factor <= 0n || NANOS_PER_DAY % factor !== 0n) throw scriptError("UnsupportedTemporalTypeException: unit must divide a standard day");
            return painlessCreateLocalDateTime(state.epochDay, state.nanoOfDay / factor * factor);
          }
          default: break;
        }
        break;
      }
      case "duration": {
        const total = state.nanoseconds;
        const seconds = floorDivideBigInt(total, NANOS_PER_SECOND);
        const nanos = positiveRemainderBigInt(total, NANOS_PER_SECOND);
        switch (method) {
          case "getSeconds": return seconds;
          case "getNano": return Number(nanos);
          case "isNegative": return total < 0n;
          case "isZero": return total === 0n;
          case "plus": case "minus": {
            requireArity(1, 2);
            const direction = method === "minus" ? -1n : 1n;
            if (args.length === 1) return createPainlessTemporal({ kind: "duration", nanoseconds: total + requireDuration(args[0]).nanoseconds * direction });
            return createPainlessTemporal({ kind: "duration", nanoseconds: total + long(0, "duration") * painlessDurationUnitNanoseconds(painlessUnitName(args[1])) * direction });
          }
          case "plusDays": case "minusDays": case "plusHours": case "minusHours": case "plusMinutes": case "minusMinutes": case "plusSeconds": case "minusSeconds": case "plusMillis": case "minusMillis": case "plusNanos": case "minusNanos": {
            requireArity(1);
            const amount = long(0, "duration") * (method.startsWith("minus") ? -1n : 1n);
            const unit = method.endsWith("Days") ? "DAYS" : method.endsWith("Hours") ? "HOURS" : method.endsWith("Minutes") ? "MINUTES" : method.endsWith("Seconds") ? "SECONDS" : method.endsWith("Millis") ? "MILLIS" : "NANOS";
            return createPainlessTemporal({ kind: "duration", nanoseconds: total + amount * painlessDurationUnitNanoseconds(unit) });
          }
          case "multipliedBy": case "dividedBy": {
            requireArity(1);
            const factor = long(0, "duration multiplier");
            if (method === "dividedBy" && factor === 0n) throw scriptError("ArithmeticException: division by zero");
            return createPainlessTemporal({ kind: "duration", nanoseconds: method === "multipliedBy" ? total * factor : total / factor });
          }
          case "negated": return createPainlessTemporal({ kind: "duration", nanoseconds: -total });
          case "abs": return createPainlessTemporal({ kind: "duration", nanoseconds: total < 0n ? -total : total });
          case "toDays": return total / NANOS_PER_DAY;
          case "toHours": return total / NANOS_PER_HOUR;
          case "toMinutes": return total / NANOS_PER_MINUTE;
          case "toMillis": return total / NANOS_PER_MILLISECOND;
          case "toNanos": return total;
          case "withSeconds": { requireArity(1); return createPainlessTemporal({ kind: "duration", nanoseconds: long(0, "seconds") * NANOS_PER_SECOND + nanos }); }
          case "withNanos": { requireArity(1); const replacement = long(0, "nano of second"); if (replacement < 0n || replacement >= NANOS_PER_SECOND) throw scriptError(`DateTimeException: invalid nano of second [${replacement}]`); return createPainlessTemporal({ kind: "duration", nanoseconds: seconds * NANOS_PER_SECOND + replacement }); }
          case "toDaysPart": return total / NANOS_PER_DAY;
          case "toHoursPart": return Number((total / NANOS_PER_HOUR) % 24n);
          case "toMinutesPart": return Number((total / NANOS_PER_MINUTE) % 60n);
          case "toSecondsPart": return Number(seconds % 60n);
          case "toMillisPart": return Number(nanos / NANOS_PER_MILLISECOND);
          case "toNanosPart": return Number(nanos);
          default: break;
        }
        break;
      }
      case "period": {
        switch (method) {
          case "getYears": return state.years;
          case "getMonths": return state.months;
          case "getDays": return state.days;
          case "getChronology": return "ISO";
          case "toTotalMonths": return BigInt(state.years) * 12n + BigInt(state.months);
          case "plus": case "minus": {
            requireArity(1);
            const direction = method === "minus" ? -1 : 1;
            const other = requirePeriod(args[0]);
            const years = state.years + direction * other.years;
            const months = state.months + direction * other.months;
            const days = state.days + direction * other.days;
            if ([years, months, days].some((value) => !Number.isInteger(value) || Math.abs(value) > 0x7fffffff)) throw scriptError("ArithmeticException: period component exceeds int range");
            return createPainlessTemporal({ kind: "period", years, months, days });
          }
          case "plusYears": case "minusYears": case "plusMonths": case "minusMonths": case "plusDays": case "minusDays": {
            requireArity(1);
            const amount = Number(long(0, "period component")) * (method.startsWith("minus") ? -1 : 1);
            const years = state.years + (method.endsWith("Years") ? amount : 0);
            const months = state.months + (method.endsWith("Months") ? amount : 0);
            const days = state.days + (method.endsWith("Days") ? amount : 0);
            if ([years, months, days].some((value) => !Number.isInteger(value) || Math.abs(value) > 0x7fffffff)) throw scriptError("ArithmeticException: period component exceeds int range");
            return createPainlessTemporal({ kind: "period", years, months, days });
          }
          case "multipliedBy": {
            requireArity(1);
            const factor = integer(0, "period multiplier");
            const values = [state.years * factor, state.months * factor, state.days * factor];
            if (values.some((value) => !Number.isInteger(value) || Math.abs(value) > 0x7fffffff)) throw scriptError("ArithmeticException: period component exceeds int range");
            return createPainlessTemporal({ kind: "period", years: values[0]!, months: values[1]!, days: values[2]! });
          }
          case "negated": return createPainlessTemporal({ kind: "period", years: -state.years, months: -state.months, days: -state.days });
          case "normalized": return painlessPeriodForMonths(state.years * 12 + state.months, state.days);
          case "withYears": case "withMonths": case "withDays": {
            requireArity(1);
            const amount = integer(0, "period component");
            return createPainlessTemporal({ kind: "period", years: method === "withYears" ? amount : state.years, months: method === "withMonths" ? amount : state.months, days: method === "withDays" ? amount : state.days });
          }
          default: break;
        }
        break;
      }
      case "year": {
        switch (method) {
          case "getValue": return state.year;
          case "isLeap": case "isLeapYear": return painlessLeapYear(state.year);
          case "length": return painlessLeapYear(state.year) ? 366 : 365;
          case "isValidMonthDay": {
            requireArity(1);
            const value = temporalState(args[0], "monthDay") as Extract<PainlessTemporalState, { kind: "monthDay" }>;
            return value.day <= painlessDaysInMonth(state.year, value.month);
          }
          case "atDay": {
            requireArity(1);
            const dayOfYear = integer(0, "day of year");
            if (dayOfYear < 1 || dayOfYear > (painlessLeapYear(state.year) ? 366 : 365)) throw scriptError(`DateTimeException: invalid day of year [${dayOfYear}]`);
            return createPainlessTemporal({ kind: "localDate", epochDay: painlessDaysFromCivil(state.year, 1, 1) + dayOfYear - 1 });
          }
          case "atMonth": { requireArity(1); const month = isPainlessTemporal(args[0]) ? (temporalState(args[0], "month") as Extract<PainlessTemporalState, { kind: "month" }>).value : integer(0, "month"); if (month < 1 || month > 12) throw scriptError(`DateTimeException: invalid month [${month}]`); return createPainlessTemporal({ kind: "yearMonth", year: state.year, month }); }
          case "atMonthDay": { requireArity(1); const day = temporalState(args[0], "monthDay") as Extract<PainlessTemporalState, { kind: "monthDay" }>; return painlessCreateLocalDate(state.year, day.month, Math.min(day.day, painlessDaysInMonth(state.year, day.month))); }
          case "plusYears": case "minusYears": {
            requireArity(1);
            const year = state.year + Number(long(0, "year adjustment")) * (method.startsWith("minus") ? -1 : 1);
            if (!Number.isSafeInteger(year) || year < MIN_LOCAL_YEAR || year > MAX_LOCAL_YEAR) throw scriptError("DateTimeException: year exceeds the supported range");
            return createPainlessTemporal({ kind: "year", year });
          }
          case "plus": case "minus": {
            requireArity(1, 2);
            const direction = method === "minus" ? -1n : 1n;
            if (args.length === 1) {
              const period = requirePeriod(args[0]);
              if (period.months !== 0 || period.days !== 0) throw scriptError("UnsupportedTemporalTypeException: Year only supports years from a Period");
              const adjustment = BigInt(period.years);
              const next = BigInt(state.year) + direction * adjustment;
              if (next < BigInt(MIN_LOCAL_YEAR) || next > BigInt(MAX_LOCAL_YEAR)) throw scriptError("DateTimeException: year exceeds the supported range");
              return createPainlessTemporal({ kind: "year", year: Number(next) });
            }
            const unit = painlessUnitName(args[1]);
            const multiplier: Record<string, bigint> = { YEARS: 1n, DECADES: 10n, CENTURIES: 100n, MILLENNIA: 1_000n };
            const factor = multiplier[unit];
            if (factor === undefined) throw scriptError(`UnsupportedTemporalTypeException: unit [${unit}] cannot be used with Year`);
            const next = BigInt(state.year) + long(0, "year adjustment") * factor * direction;
            if (next < BigInt(MIN_LOCAL_YEAR) || next > BigInt(MAX_LOCAL_YEAR)) throw scriptError("DateTimeException: year exceeds the supported range");
            return createPainlessTemporal({ kind: "year", year: Number(next) });
          }
          case "with": {
            requireArity(2);
            if (String(args[0]) !== "YEAR") throw scriptError(`UnsupportedTemporalTypeException: field [${String(args[0])}] cannot be used with Year`);
            return this.#temporalStaticMethod("Year", "of", [args[1]]);
          }
          default: break;
        }
        break;
      }
      case "yearMonth": {
        const monthIndex = state.year * 12 + state.month - 1;
        switch (method) {
          case "getYear": return state.year;
          case "getMonthValue": return state.month;
          case "getMonth": return createPainlessTemporal({ kind: "month", value: state.month });
          case "isLeapYear": return painlessLeapYear(state.year);
          case "lengthOfMonth": return painlessDaysInMonth(state.year, state.month);
          case "lengthOfYear": return painlessLeapYear(state.year) ? 366 : 365;
          case "isValidDay": { requireArity(1); const day = integer(0, "day"); return day >= 1 && day <= painlessDaysInMonth(state.year, state.month); }
          case "atDay": { requireArity(1); return painlessCreateLocalDate(state.year, state.month, integer(0, "day")); }
          case "atEndOfMonth": return painlessCreateLocalDate(state.year, state.month, painlessDaysInMonth(state.year, state.month));
          case "plusMonths": case "minusMonths": case "plusYears": case "minusYears": {
            requireArity(1);
            const factor = method.endsWith("Years") ? 12n : 1n;
            const delta = long(0, "month adjustment") * factor * (method.startsWith("minus") ? -1n : 1n);
            const next = BigInt(monthIndex) + delta;
            const nextYear = Number(floorDivideBigInt(next, 12n));
            const nextMonth = Number(positiveRemainderBigInt(next, 12n)) + 1;
            if (nextYear < MIN_LOCAL_YEAR || nextYear > MAX_LOCAL_YEAR) throw scriptError("DateTimeException: year-month exceeds the supported range");
            return createPainlessTemporal({ kind: "yearMonth", year: nextYear, month: nextMonth });
          }
          case "plus": case "minus": {
            requireArity(1, 2);
            const direction = method === "minus" ? -1n : 1n;
            let delta: bigint;
            if (args.length === 1) { const period = requirePeriod(args[0]); if (period.days !== 0) throw scriptError("UnsupportedTemporalTypeException: YearMonth does not support period days"); delta = BigInt(period.years) * 12n + BigInt(period.months); }
            else {
              const unit = painlessUnitName(args[1]);
              const factors: Record<string, bigint> = { MONTHS: 1n, YEARS: 12n, DECADES: 120n, CENTURIES: 1_200n, MILLENNIA: 12_000n };
              const factor = factors[unit]; if (factor === undefined) throw scriptError(`UnsupportedTemporalTypeException: unit [${unit}] cannot be used with YearMonth`);
              delta = long(0, "month adjustment") * factor;
            }
            const next = BigInt(monthIndex) + delta * direction;
            const nextYear = Number(floorDivideBigInt(next, 12n));
            if (nextYear < MIN_LOCAL_YEAR || nextYear > MAX_LOCAL_YEAR) throw scriptError("DateTimeException: year-month exceeds the supported range");
            return createPainlessTemporal({ kind: "yearMonth", year: nextYear, month: Number(positiveRemainderBigInt(next, 12n)) + 1 });
          }
          case "withYear": case "withMonth": {
            requireArity(1);
            const year = method === "withYear" ? integer(0, "year") : state.year;
            const month = method === "withMonth" ? integer(0, "month") : state.month;
            if (year < MIN_LOCAL_YEAR || year > MAX_LOCAL_YEAR || month < 1 || month > 12) throw scriptError("DateTimeException: invalid year-month");
            return createPainlessTemporal({ kind: "yearMonth", year, month });
          }
          case "with": {
            requireArity(2);
            const field = String(args[0]);
            if (field === "YEAR") return this.#temporalStaticMethod("YearMonth", "of", [args[1], state.month]);
            if (field === "MONTH_OF_YEAR") return this.#temporalStaticMethod("YearMonth", "of", [state.year, args[1]]);
            throw scriptError(`UnsupportedTemporalTypeException: field [${field}] cannot be used with YearMonth`);
          }
          default: break;
        }
        break;
      }
      case "monthDay": {
        switch (method) {
          case "getMonthValue": return state.month;
          case "getMonth": return createPainlessTemporal({ kind: "month", value: state.month });
          case "getDayOfMonth": return state.day;
          case "isValidYear": { requireArity(1); return state.day <= painlessDaysInMonth(integer(0, "year"), state.month); }
          case "atYear": { requireArity(1); const year = integer(0, "year"); return painlessCreateLocalDate(year, state.month, Math.min(state.day, painlessDaysInMonth(year, state.month))); }
          case "withMonth": case "withDayOfMonth": {
            requireArity(1);
            return this.#temporalStaticMethod("MonthDay", "of", [method === "withMonth" ? args[0] : state.month, method === "withDayOfMonth" ? args[0] : state.day]);
          }
          case "with": {
            requireArity(2);
            const field = String(args[0]);
            if (field === "MONTH_OF_YEAR") return this.#temporalStaticMethod("MonthDay", "of", [args[1], state.day]);
            if (field === "DAY_OF_MONTH") return this.#temporalStaticMethod("MonthDay", "of", [state.month, args[1]]);
            throw scriptError(`UnsupportedTemporalTypeException: field [${field}] cannot be used with MonthDay`);
          }
          case "isAfter": case "isBefore": {
            requireArity(1);
            const other = temporalState(args[0], "monthDay") as Extract<PainlessTemporalState, { kind: "monthDay" }>;
            const comparison = state.month - other.month || state.day - other.day;
            return method === "isAfter" ? comparison > 0 : comparison < 0;
          }
          default: break;
        }
        break;
      }
      case "month": {
        switch (method) {
          case "getValue": return state.value;
          case "plus": case "minus": {
            requireArity(1);
            const adjustment = BigInt(integer(0, "month adjustment")) * (method === "minus" ? -1n : 1n);
            return createPainlessTemporal({ kind: "month", value: Number(positiveRemainderBigInt(BigInt(state.value - 1) + adjustment, 12n)) + 1 });
          }
          case "firstMonthOfQuarter": return createPainlessTemporal({ kind: "month", value: Math.floor((state.value - 1) / 3) * 3 + 1 });
          case "firstDayOfYear": { requireArity(1); let day = 1; for (let index = 1; index < state.value; index += 1) day += [4, 6, 9, 11].includes(index) ? 30 : index === 2 ? (truthy(args[0]) ? 29 : 28) : 31; return day; }
          case "length": { requireArity(1); return painlessDaysInMonth(truthy(args[0]) ? 2000 : 2001, state.value); }
          case "minLength": return painlessDaysInMonth(2001, state.value);
          case "maxLength": return painlessDaysInMonth(2000, state.value);
          case "getDisplayName": {
            requireArity(2);
            const style = isRecord(args[0]) ? String(args[0].style ?? "FULL") : String(args[0]);
            const locale = isRecord(args[1]) && typeof args[1].locale === "string" ? args[1].locale : "en-US";
            return new Intl.DateTimeFormat(locale, { month: style === "SHORT" ? "short" : style === "NARROW" ? "narrow" : "long", timeZone: "UTC" }).format(new Date(Date.UTC(2024, state.value - 1, 1)));
          }
          default: break;
        }
        break;
      }
      case "dayOfWeek": {
        switch (method) {
          case "getValue": return state.value;
          case "plus": case "minus": {
            requireArity(1);
            const adjustment = BigInt(integer(0, "day adjustment")) * (method === "minus" ? -1n : 1n);
            return createPainlessTemporal({ kind: "dayOfWeek", value: Number(positiveRemainderBigInt(BigInt(state.value - 1) + adjustment, 7n)) + 1 });
          }
          case "getDisplayName": {
            requireArity(2);
            const style = isRecord(args[0]) ? String(args[0].style ?? "FULL") : String(args[0]);
            const locale = isRecord(args[1]) && typeof args[1].locale === "string" ? args[1].locale : "en-US";
            const sundayDay = state.value % 7;
            return new Intl.DateTimeFormat(locale, { weekday: style === "SHORT" ? "short" : style === "NARROW" ? "narrow" : "long", timeZone: "UTC" }).format(new Date(Date.UTC(2024, 0, 7 + sundayDay)));
          }
          default: break;
        }
        break;
      }
      case "clock": {
        switch (method) {
          case "getZone": return painlessZoneIdValue(JodaZoneId.of(painlessClockZoneId(state.source)));
          case "instant": return createPainlessTemporal({ kind: "instant", epochNanoseconds: painlessClockInstantNanoseconds(state.source) });
          case "millis": return floorDivideBigInt(painlessClockInstantNanoseconds(state.source), NANOS_PER_MILLISECOND);
          default: break;
        }
        break;
      }
      case "instant": {
        const total = state.epochNanoseconds;
        const seconds = floorDivideBigInt(total, NANOS_PER_SECOND);
        const nanos = positiveRemainderBigInt(total, NANOS_PER_SECOND);
        switch (method) {
          case "getEpochSecond": return seconds;
          case "getNano": return Number(nanos);
          case "toEpochMilli": return floorDivideBigInt(total, NANOS_PER_MILLISECOND);
          case "toEpochSecond": return seconds;
          case "atZone": { requireArity(1); return painlessCreateZonedDateTime(JodaZonedDateTime.ofInstant(painlessJodaInstantFromNanoseconds(total), painlessJodaZoneId(args[0]))); }
          case "atOffset": { requireArity(1); return painlessCreateOffsetDateTime(JodaOffsetDateTime.ofInstant(painlessJodaInstantFromNanoseconds(total), painlessJodaZoneOffset(args[0]))); }
          case "isAfter": case "isBefore": case "isEqual": {
            requireArity(1);
            const other = painlessEpochNanoseconds(args[0]);
            if (other === undefined) throw scriptError(`DateTimeException: ${method} requires an instant`);
            return method === "isAfter" ? total > other : method === "isBefore" ? total < other : total === other;
          }
          case "plus": case "minus": {
            requireArity(1, 2);
            const direction = method === "minus" ? -1n : 1n;
            if (args.length === 1) {
              const amount = requireDuration(args[0]);
              return createPainlessTemporal({ kind: "instant", epochNanoseconds: total + direction * amount.nanoseconds });
            }
            const unit = painlessUnitName(args[1]);
            if (["DAYS", "HALF_DAYS"].includes(unit)) {
              const factor = unit === "DAYS" ? NANOS_PER_DAY : 12n * NANOS_PER_HOUR;
              return createPainlessTemporal({ kind: "instant", epochNanoseconds: total + direction * long(0, "temporal amount") * factor });
            }
            return createPainlessTemporal({ kind: "instant", epochNanoseconds: total + direction * long(0, "temporal amount") * painlessDurationUnitNanoseconds(unit) });
          }
          case "plusSeconds": case "minusSeconds": case "plusMillis": case "minusMillis": case "plusNanos": case "minusNanos": {
            requireArity(1);
            const unit = method.endsWith("Seconds") ? NANOS_PER_SECOND : method.endsWith("Millis") ? NANOS_PER_MILLISECOND : 1n;
            const direction = method.startsWith("minus") ? -1n : 1n;
            return createPainlessTemporal({ kind: "instant", epochNanoseconds: total + direction * long(0, "instant adjustment") * unit });
          }
          case "truncatedTo": {
            requireArity(1);
            const factor = painlessDurationUnitNanoseconds(painlessUnitName(args[0]));
            if (factor <= 0n || NANOS_PER_DAY % factor !== 0n) throw scriptError("UnsupportedTemporalTypeException: unit must divide a standard day");
            return createPainlessTemporal({ kind: "instant", epochNanoseconds: floorDivideBigInt(total, factor) * factor });
          }
          case "until": {
            requireArity(2);
            const other = painlessEpochNanoseconds(args[0]);
            if (other === undefined) throw scriptError("DateTimeException: Instant.until requires an instant");
            return (other - total) / painlessDurationUnitNanoseconds(painlessUnitName(args[1]));
          }
          case "with": {
            requireArity(2);
            const field = String(args[0]);
            const value = long(1, "temporal field value");
            if (field === "INSTANT_SECONDS") return createPainlessTemporal({ kind: "instant", epochNanoseconds: value * NANOS_PER_SECOND + nanos });
            if (field === "NANO_OF_SECOND") {
              if (value < 0n || value >= NANOS_PER_SECOND) throw scriptError(`DateTimeException: invalid nano of second [${value}]`);
              return createPainlessTemporal({ kind: "instant", epochNanoseconds: seconds * NANOS_PER_SECOND + value });
            }
            throw scriptError(`UnsupportedTemporalTypeException: field [${field}] cannot be used with Instant`);
          }
          default: break;
        }
        break;
      }
      case "zoneId": {
        switch (method) {
          case "getId": return state.id;
          case "normalized": return painlessZoneIdValue(JodaZoneId.of(state.id).normalized());
          case "getRules": return painlessZoneRulesValue(state.id, JodaZoneId.of(state.id).rules());
          case "getDisplayName": {
            requireArity(2);
            const style = String(args[0]);
            const locale = isRecord(args[1]) && typeof args[1].locale === "string" ? args[1].locale : "en-US";
            const timeZoneName = style.includes("SHORT") ? "short" : "long";
            return new Intl.DateTimeFormat(locale, { timeZone: state.id, timeZoneName }).formatToParts(new Date("2024-01-15T12:00:00Z"))
              .find((part) => part.type === "timeZoneName")?.value ?? state.id;
          }
          case "hashCode": return Number(BigInt.asIntN(32, BigInt(state.id.split("").reduce((hash, char) => (Math.imul(hash, 31) + char.charCodeAt(0)) | 0, 0))));
          default: break;
        }
        break;
      }
      case "zoneOffset": {
        const offset = JodaZoneOffset.ofTotalSeconds(state.totalSeconds);
        switch (method) {
          case "getId": return offset.id();
          case "getTotalSeconds": return state.totalSeconds;
          case "normalized": return receiver;
          case "getRules": return painlessZoneRulesValue(offset.id(), offset.rules());
          case "get": case "getLong": {
            requireArity(1);
            const field = painlessJodaChronoField(String(args[0]));
            return method === "get" ? offset.get(field) : offset.getLong(field);
          }
          case "query": return painlessZoneIdValue(offset);
          default: break;
        }
        break;
      }
      case "zoneRules": {
        const rules = state.rules;
        switch (method) {
          case "isFixedOffset": return rules.isFixedOffset();
          case "getOffset": {
            requireArity(1);
            return painlessZoneIdValue(rules.offset(painlessJodaInstant(args[0])));
          }
          case "getStandardOffset": {
            requireArity(1);
            return painlessZoneIdValue(rules.standardOffset(painlessJodaInstant(args[0])));
          }
          case "getDaylightSavings": {
            requireArity(1);
            const duration = rules.daylightSavings(painlessJodaInstant(args[0]));
            return createPainlessTemporal({ kind: "duration", nanoseconds: BigInt(duration.seconds()) * NANOS_PER_SECOND + BigInt(duration.nano()) });
          }
          case "isDaylightSavings": { requireArity(1); return rules.isDaylightSavings(painlessJodaInstant(args[0])); }
          case "isValidOffset": { requireArity(2); return rules.isValidOffset(painlessJodaLocalDateTimeFromTemporal(args[0]), painlessJodaZoneOffset(args[1])); }
          case "getTransition": {
            requireArity(1);
            const transition = rules.transition(painlessJodaLocalDateTimeFromTemporal(args[0]));
            return transition ? createPainlessTemporal({ kind: "zoneOffsetTransition", transition }) : null;
          }
          case "getValidOffsets": {
            requireArity(1);
            return rules.validOffsets(painlessJodaLocalDateTimeFromTemporal(args[0])).map(painlessZoneIdValue);
          }
          case "nextTransition": case "previousTransition": {
            requireArity(1);
            const instant = painlessJodaInstant(args[0]);
            const transition = method === "nextTransition" ? rules.nextTransition(instant) : rules.previousTransition(instant);
            return transition ? createPainlessTemporal({ kind: "zoneOffsetTransition", transition }) : null;
          }
          case "getTransitions": return painlessZoneHistoricalTransitions(state.id, rules).map((transition) => createPainlessTemporal({ kind: "zoneOffsetTransition", transition }));
          case "getTransitionRules": return painlessZoneTransitionRuleValues(state.id, rules);
          default: break;
        }
        break;
      }
      case "zoneOffsetTransition": {
        const transition = state.transition;
        switch (method) {
          case "getDateTimeAfter": return painlessLocalDateTimeFromJoda(transition.dateTimeAfter());
          case "getDateTimeBefore": return painlessLocalDateTimeFromJoda(transition.dateTimeBefore());
          case "getDuration": return createPainlessTemporal({ kind: "duration", nanoseconds: BigInt(transition.durationSeconds()) * NANOS_PER_SECOND });
          case "getInstant": return createPainlessTemporal({ kind: "instant", epochNanoseconds: painlessInstantNanosecondsFromJoda(transition.instant()) });
          case "getOffsetAfter": return painlessZoneIdValue(transition.offsetAfter());
          case "getOffsetBefore": return painlessZoneIdValue(transition.offsetBefore());
          case "isGap": return transition.isGap();
          case "isOverlap": return transition.isOverlap();
          case "isValidOffset": { requireArity(1); return transition.isValidOffset(painlessJodaZoneOffset(args[0])); }
          case "toEpochSecond": return BigInt(transition.toEpochSecond());
          default: break;
        }
        break;
      }
      case "zoneOffsetTransitionRule": {
        switch (method) {
          case "getMonth": return createPainlessTemporal({ kind: "month", value: state.month });
          case "getDayOfMonthIndicator": return state.dayOfMonthIndicator;
          case "getDayOfWeek": return state.dayOfWeek === null ? null : createPainlessTemporal({ kind: "dayOfWeek", value: state.dayOfWeek });
          case "getLocalTime": return createPainlessTemporal({ kind: "localTime", nanoOfDay: state.nanoOfDay });
          case "getTimeDefinition": return createPainlessTemporal({ kind: "timeDefinition", value: state.timeDefinition });
          case "getStandardOffset": return painlessZoneIdValue(JodaZoneOffset.ofTotalSeconds(state.standardOffset));
          case "getOffsetBefore": return painlessZoneIdValue(JodaZoneOffset.ofTotalSeconds(state.offsetBefore));
          case "getOffsetAfter": return painlessZoneIdValue(JodaZoneOffset.ofTotalSeconds(state.offsetAfter));
          case "isMidnightEndOfDay": return state.midnightEndOfDay;
          case "createTransition": {
            requireArity(1);
            const localValue = painlessZoneTransitionRuleDateTime(integer(0, "year"), state);
            const local = painlessJodaLocalDateTimeFromTemporal(localValue);
            return createPainlessTemporal({
              kind: "zoneOffsetTransition",
              transition: JodaZoneOffsetTransition.of(
                local,
                JodaZoneOffset.ofTotalSeconds(state.offsetBefore),
                JodaZoneOffset.ofTotalSeconds(state.offsetAfter),
              ),
            });
          }
          default: break;
        }
        break;
      }
      case "timeDefinition": {
        switch (method) {
          case "createDateTime": {
            requireArity(3);
            const local = painlessJodaLocalDateTimeFromTemporal(args[0]);
            const standardOffset = painlessJodaZoneOffset(args[1]).totalSeconds();
            const wallOffset = painlessJodaZoneOffset(args[2]).totalSeconds();
            const adjustment = state.value === "UTC" ? wallOffset : state.value === "STANDARD" ? wallOffset - standardOffset : 0;
            const localState = painlessTemporalState(painlessLocalDateTimeFromJoda(local)) as Extract<PainlessTemporalState, { kind: "localDateTime" }>;
            const adjustedNanos = BigInt(localState.epochDay) * NANOS_PER_DAY + localState.nanoOfDay + BigInt(adjustment) * NANOS_PER_SECOND;
            return painlessCreateLocalDateTime(Number(floorDivideBigInt(adjustedNanos, NANOS_PER_DAY)), positiveRemainderBigInt(adjustedNanos, NANOS_PER_DAY));
          }
          case "getValue": case "name": return state.value;
          default: break;
        }
        break;
      }
      case "zonedDateTime": {
        const value = state.value;
        const localValue = painlessLocalDateTimeFromJoda(value.toLocalDateTime());
        const localState = painlessTemporalState(localValue) as Extract<PainlessTemporalState, { kind: "localDateTime" }>;
        switch (method) {
          case "getYear": return value.year();
          case "getMonthValue": return value.monthValue();
          case "getMonth": return createPainlessTemporal({ kind: "month", value: value.monthValue() });
          case "getDayOfMonth": return value.dayOfMonth();
          case "getDayOfYear": return value.dayOfYear();
          case "getDayOfWeek": return createPainlessTemporal({ kind: "dayOfWeek", value: value.dayOfWeek().value() });
          case "getHour": return value.hour();
          case "getMinute": return value.minute();
          case "getSecond": return value.second();
          case "getNano": return value.nano();
          case "getOffset": return painlessZoneIdValue(value.offset());
          case "getZone": return painlessZoneIdValue(value.zone());
          case "getChronology": return "ISO";
          case "toLocalDate": return createPainlessTemporal({ kind: "localDate", epochDay: localState.epochDay });
          case "toLocalTime": return createPainlessTemporal({ kind: "localTime", nanoOfDay: localState.nanoOfDay });
          case "toLocalDateTime": return localValue;
          case "toOffsetDateTime": return painlessCreateOffsetDateTime(value.toOffsetDateTime());
          case "toInstant": return createPainlessTemporal({ kind: "instant", epochNanoseconds: painlessInstantNanosecondsFromJoda(value.toInstant()) });
          case "toEpochSecond": return BigInt(value.toEpochSecond());
          case "isAfter": case "isBefore": case "isEqual": {
            requireArity(1);
            const other = temporalState(args[0], "zonedDateTime").value;
            return method === "isAfter" ? value.isAfter(other) : method === "isBefore" ? value.isBefore(other) : value.isEqual(other);
          }
          case "withZoneSameInstant": case "withZoneSameLocal": {
            requireArity(1);
            const zone = painlessJodaZoneId(args[0]);
            return painlessCreateZonedDateTime(method === "withZoneSameInstant" ? value.withZoneSameInstant(zone) : value.withZoneSameLocal(zone));
          }
          case "withEarlierOffsetAtOverlap": return painlessCreateZonedDateTime(value.withEarlierOffsetAtOverlap());
          case "withLaterOffsetAtOverlap": return painlessCreateZonedDateTime(value.withLaterOffsetAtOverlap());
          case "withFixedOffsetZone": return painlessCreateZonedDateTime(value.withFixedOffsetZone());
          case "withYear": case "withMonth": case "withDayOfMonth": case "withDayOfYear": case "withHour": case "withMinute": case "withSecond": case "withNano": {
            requireArity(1);
            const amount = integer(0, "date-time field");
            const result = method === "withYear" ? value.withYear(amount)
              : method === "withMonth" ? value.withMonth(amount)
                : method === "withDayOfMonth" ? value.withDayOfMonth(amount)
                  : method === "withDayOfYear" ? value.withDayOfYear(amount)
                    : method === "withHour" ? value.withHour(amount)
                      : method === "withMinute" ? value.withMinute(amount)
                        : method === "withSecond" ? value.withSecond(amount)
                          : value.withNano(amount);
            return painlessCreateZonedDateTime(result);
          }
          case "with": {
            requireArity(2);
            return painlessCreateZonedDateTime(value.with(painlessJodaChronoField(String(args[0])), integer(1, "temporal field value")));
          }
          case "plus": case "minus": {
            requireArity(1, 2);
            const direction = method === "minus" ? -1 : 1;
            if (args.length === 1) {
              const amount = painlessJodaTemporalAmount(args[0]);
              return painlessCreateZonedDateTime(method === "plus" ? value.plus(amount) : value.minus(amount));
            }
            const amount = Number(long(0, "temporal amount")) * direction;
            if (!Number.isSafeInteger(amount)) throw scriptError("DateTimeException: zoned date-time adjustment exceeds the supported range");
            const unit = painlessJodaChronoUnit(painlessUnitName(args[1]));
            return painlessCreateZonedDateTime(value.plus(amount, unit));
          }
          case "plusYears": case "minusYears": case "plusMonths": case "minusMonths": case "plusWeeks": case "minusWeeks": case "plusDays": case "minusDays": case "plusHours": case "minusHours": case "plusMinutes": case "minusMinutes": case "plusSeconds": case "minusSeconds": case "plusNanos": case "minusNanos": {
            requireArity(1);
            const amount = Number(long(0, "date-time adjustment")) * (method.startsWith("minus") ? -1 : 1);
            if (!Number.isSafeInteger(amount)) throw scriptError("DateTimeException: zoned date-time adjustment exceeds the supported range");
            const unit = method.endsWith("Years") ? JodaChronoUnit.YEARS : method.endsWith("Months") ? JodaChronoUnit.MONTHS
              : method.endsWith("Weeks") ? JodaChronoUnit.WEEKS : method.endsWith("Days") ? JodaChronoUnit.DAYS
                : method.endsWith("Hours") ? JodaChronoUnit.HOURS : method.endsWith("Minutes") ? JodaChronoUnit.MINUTES
                  : method.endsWith("Seconds") ? JodaChronoUnit.SECONDS : JodaChronoUnit.NANOS;
            return painlessCreateZonedDateTime(value.plus(amount, unit));
          }
          case "truncatedTo": { requireArity(1); return painlessCreateZonedDateTime(value.truncatedTo(painlessJodaChronoUnit(painlessUnitName(args[0])))); }
          case "until": {
            requireArity(2);
            const other = temporalState(args[0], "zonedDateTime").value;
            return BigInt(value.until(other, painlessJodaChronoUnit(painlessUnitName(args[1]))));
          }
          case "get": case "getLong": {
            requireArity(1);
            const field = painlessJodaChronoField(String(args[0]));
            return method === "get" ? value.get(field) : value.getLong(field);
          }
          default: {
            const delegated = this.#temporalMethod(localValue, method, args);
            if (isPainlessTemporal(delegated) && painlessTemporalState(delegated).kind === "localDateTime") {
              const next = painlessTemporalState(delegated) as Extract<PainlessTemporalState, { kind: "localDateTime" }>;
              return painlessCreateZonedDateTime(JodaZonedDateTime.ofLocal(painlessJodaLocalDateTime(next.epochDay, next.nanoOfDay), value.zone(), value.offset()));
            }
            return delegated;
          }
        }
      }
      case "offsetDateTime": {
        const value = state.value;
        const localValue = painlessLocalDateTimeFromJoda(value.toLocalDateTime());
        switch (method) {
          case "getOffset": return painlessZoneIdValue(value.offset());
          case "getZone": return painlessZoneIdValue(value.offset());
          case "toLocalDate": return createPainlessTemporal({ kind: "localDate", epochDay: (painlessTemporalState(localValue) as Extract<PainlessTemporalState, { kind: "localDateTime" }>).epochDay });
          case "toLocalTime": return createPainlessTemporal({ kind: "localTime", nanoOfDay: (painlessTemporalState(localValue) as Extract<PainlessTemporalState, { kind: "localDateTime" }>).nanoOfDay });
          case "toLocalDateTime": return localValue;
          case "toZonedDateTime": return painlessCreateZonedDateTime(value.toZonedDateTime());
          case "toInstant": return createPainlessTemporal({ kind: "instant", epochNanoseconds: painlessInstantNanosecondsFromJoda(value.toInstant()) });
          case "toEpochSecond": return BigInt(value.toEpochSecond());
          case "isAfter": case "isBefore": case "isEqual": {
            requireArity(1);
            const other = temporalState(args[0], "offsetDateTime").value;
            return method === "isAfter" ? value.isAfter(other) : method === "isBefore" ? value.isBefore(other) : value.isEqual(other);
          }
          case "withOffsetSameLocal": case "withOffsetSameInstant": {
            requireArity(1);
            const offset = painlessJodaZoneOffset(args[0]);
            return painlessCreateOffsetDateTime(method === "withOffsetSameLocal" ? value.withOffsetSameLocal(offset) : value.withOffsetSameInstant(offset));
          }
          default: {
            const delegated = this.#temporalMethod(localValue, method, args);
            if (isPainlessTemporal(delegated) && painlessTemporalState(delegated).kind === "localDateTime") {
              return painlessCreateOffsetDateTime(JodaOffsetDateTime.of(painlessJodaLocalDateTimeFromTemporal(delegated), value.offset()));
            }
            return delegated;
          }
        }
      }
      case "offsetTime": {
        const value = state.value;
        switch (method) {
          case "getHour": return value.hour();
          case "getMinute": return value.minute();
          case "getSecond": return value.second();
          case "getNano": return value.nano();
          case "getOffset": return painlessZoneIdValue(value.offset());
          case "toLocalTime": return painlessCreateLocalTime(value.hour(), value.minute(), value.second(), value.nano());
          case "atDate": { requireArity(1); return painlessCreateOffsetDateTime(value.atDate(painlessJodaLocalDate(args[0]))); }
          case "isAfter": case "isBefore": case "isEqual": {
            requireArity(1);
            const other = temporalState(args[0], "offsetTime").value;
            return method === "isAfter" ? value.isAfter(other) : method === "isBefore" ? value.isBefore(other) : value.isEqual(other);
          }
          case "withHour": case "withMinute": case "withSecond": case "withNano": {
            requireArity(1);
            const amount = integer(0, "offset-time field");
            const result = method === "withHour" ? value.withHour(amount)
              : method === "withMinute" ? value.withMinute(amount)
                : method === "withSecond" ? value.withSecond(amount) : value.withNano(amount);
            return painlessCreateOffsetTime(result);
          }
          case "withOffsetSameLocal": case "withOffsetSameInstant": {
            requireArity(1);
            const offset = painlessJodaZoneOffset(args[0]);
            return painlessCreateOffsetTime(method === "withOffsetSameLocal" ? value.withOffsetSameLocal(offset) : value.withOffsetSameInstant(offset));
          }
          case "plus": case "minus": {
            requireArity(1, 2);
            const direction = method === "minus" ? -1 : 1;
            if (args.length === 1) {
              const amount = painlessJodaTemporalAmount(args[0]);
              return painlessCreateOffsetTime(method === "plus" ? value.plus(amount) : value.minus(amount));
            }
            const amount = Number(long(0, "offset-time adjustment")) * direction;
            if (!Number.isSafeInteger(amount)) throw scriptError("DateTimeException: offset-time adjustment exceeds the supported range");
            return painlessCreateOffsetTime(value.plus(amount, painlessJodaChronoUnit(painlessUnitName(args[1]))));
          }
          case "plusHours": case "minusHours": case "plusMinutes": case "minusMinutes": case "plusSeconds": case "minusSeconds": case "plusNanos": case "minusNanos": {
            requireArity(1);
            const amount = Number(long(0, "offset-time adjustment")) * (method.startsWith("minus") ? -1 : 1);
            if (!Number.isSafeInteger(amount)) throw scriptError("DateTimeException: offset-time adjustment exceeds the supported range");
            const unit = method.endsWith("Hours") ? JodaChronoUnit.HOURS
              : method.endsWith("Minutes") ? JodaChronoUnit.MINUTES
                : method.endsWith("Seconds") ? JodaChronoUnit.SECONDS : JodaChronoUnit.NANOS;
            return painlessCreateOffsetTime(value.plus(amount, unit));
          }
          case "truncatedTo": { requireArity(1); return painlessCreateOffsetTime(value.truncatedTo(painlessJodaChronoUnit(painlessUnitName(args[0])))); }
          case "until": {
            requireArity(2);
            const other = temporalState(args[0], "offsetTime").value;
            return BigInt(value.until(other, painlessJodaChronoUnit(painlessUnitName(args[1]))));
          }
          case "get": case "getLong": {
            requireArity(1);
            const field = painlessJodaChronoField(String(args[0]));
            return method === "get" ? value.get(field) : value.getLong(field);
          }
          default: break;
        }
        break;
      }
      case "formatter": {
        switch (method) {
          case "format": {
            requireArity(1);
            if (!isPainlessTemporal(args[0])) throw scriptError("DateTimeException: DateTimeFormatter.format requires a temporal value");
            return painlessDateTimeFormatterFormat(args[0], state);
          }
          case "parse": {
            requireArity(1);
            let hasDate = false;
            let hasTime = false;
            const symbols = painlessDateTimePatternTokens(state.pattern).flatMap((token) => "symbol" in token ? [token.symbol] : []);
            hasDate = symbols.some((symbol) => ["u", "y", "M", "L", "d", "D"].includes(symbol));
            hasTime = symbols.some((symbol) => ["H", "k", "K", "h", "m", "s", "S", "n", "N", "a"].includes(symbol));
            const expected = state.isoKind === "ISO_LOCAL_DATE" ? "localDate"
              : state.isoKind === "ISO_LOCAL_TIME" ? "localTime"
                : state.isoKind === "ISO_LOCAL_DATE_TIME" ? "localDateTime"
                  : hasDate && hasTime ? "localDateTime" : hasDate ? "localDate" : hasTime ? "localTime" : undefined;
            if (!expected) throw scriptError("DateTimeParseException: formatter pattern has no date or time fields");
            return painlessParseWithFormatter(args[0], state, expected);
          }
          case "withLocale": {
            requireArity(1);
            const locale = isRecord(args[0]) && typeof args[0].locale === "string" ? args[0].locale : String(args[0]);
            return createPainlessTemporal({ ...state, locale });
          }
          case "getLocale": return { __painlessLocale: true, locale: state.locale };
          case "getChronology": return "ISO";
          case "withZone": {
            requireArity(1);
            if (args[0] === null) {
              const { zoneId: _zoneId, ...withoutZone } = state;
              return createPainlessTemporal(withoutZone);
            }
            const zoneId = painlessJodaZoneId(args[0]).id();
            return createPainlessTemporal({ ...state, zoneId });
          }
          case "getZone": return state.zoneId ? painlessZoneIdValue(JodaZoneId.of(state.zoneId)) : null;
          case "getResolverStyle": return "SMART";
          case "withResolverStyle": case "withChronology": case "withDecimalStyle": case "withResolverFields":
            requireArity(1);
            return receiver;
          default: break;
        }
        break;
      }
      case "unit": break;
    }
    throw scriptError(`method [${method}] is not available on [${state.kind}]`);
  }

  #dateMethod(receiver: PainlessDateValue, method: string, args: unknown[]): unknown {
    const date = receiver.value;
    switch (method) {
      case "toInstant": return createPainlessTemporal({ kind: "instant", epochNanoseconds: receiver.epochNanoseconds });
      case "toEpochMilli": case "getTime": case "getTimeInMillis": return Number(floorDivideBigInt(receiver.epochNanoseconds, NANOS_PER_MILLISECOND));
      case "toEpochSecond": return Number(floorDivideBigInt(receiver.epochNanoseconds, NANOS_PER_SECOND));
      case "getNano": return Number(positiveRemainderBigInt(receiver.epochNanoseconds, NANOS_PER_SECOND));
      case "getYear": return date.getUTCFullYear();
      case "getMonthValue": return date.getUTCMonth() + 1;
      case "getDayOfMonth": return date.getUTCDate();
      case "getDayOfWeek": return { __painlessDayOfWeek: true, value: date.getUTCDay() || 7 };
      case "toString": return painlessDateToString(receiver);
      case "format": return painlessDateToString(receiver);
      case "plusMillis": return painlessDateFromEpochNanoseconds(
        receiver.epochNanoseconds + BigInt(Math.trunc(Number(args[0]))) * NANOS_PER_MILLISECOND,
        receiver.preserveNanoseconds,
      );
      case "minusMillis": return painlessDateFromEpochNanoseconds(
        receiver.epochNanoseconds - BigInt(Math.trunc(Number(args[0]))) * NANOS_PER_MILLISECOND,
        receiver.preserveNanoseconds,
      );
      default: throw scriptError(`date method [${method}] is not available`);
    }
  }

  #dayOfWeekMethod(receiver: Record<string, unknown>, method: string, args: unknown[]): unknown {
    const value = Number(receiver.value);
    if (method === "getDisplayName") {
      const style = String(args[0] ?? "FULL");
      const locale = isRecord(args[1]) && typeof args[1].locale === "string" ? args[1].locale : "en-US";
      return new Intl.DateTimeFormat(locale, { weekday: style === "SHORT" ? "short" : "long", timeZone: "UTC" }).format(new Date(Date.UTC(2024, 0, value)));
    }
    if (method === "getValue") return value;
    if (method === "toString") return ["MONDAY", "TUESDAY", "WEDNESDAY", "THURSDAY", "FRIDAY", "SATURDAY", "SUNDAY"][value - 1];
    throw scriptError(`day-of-week method [${method}] is not available`);
  }

  #math(method: string, args: unknown[]): unknown {
    const functions: Record<string, (...values: number[]) => number> = {
      abs: Math.abs, acos: Math.acos, asin: Math.asin, atan: Math.atan, atan2: Math.atan2, cbrt: Math.cbrt,
      ceil: Math.ceil, cos: Math.cos, cosh: Math.cosh, exp: Math.exp, expm1: Math.expm1, floor: Math.floor,
      hypot: Math.hypot, log: Math.log, log10: Math.log10, log1p: Math.log1p, max: Math.max, min: Math.min,
      pow: Math.pow, random: Math.random, signum: Math.sign, sin: Math.sin, sinh: Math.sinh, sqrt: Math.sqrt,
      tan: Math.tan, tanh: Math.tanh, toDegrees: (value) => value * 180 / Math.PI,
      toRadians: (value) => value * Math.PI / 180,
    };
    if (method === "PI" || method === "E") {
      if (args.length !== 0) throw scriptError(`Math.${method} requires no arguments`);
      return method === "PI" ? Math.PI : Math.E;
    }
    const arity = new Set(["atan2", "copySign", "hypot", "IEEEremainder", "max", "min", "nextAfter", "pow", "scalb"])
      .has(method) ? 2 : method === "random" ? 0 : 1;
    if (args.length !== arity) throw scriptError(`Math.${method} requires ${arity} argument${arity === 1 ? "" : "s"}`);
    const first = Number(args[0]);
    const second = Number(args[1]);
    switch (method) {
      case "copySign": return painlessCopySignDouble(first, second);
      case "IEEEremainder": return painlessIeeeRemainder(first, second);
      case "nextAfter": return painlessNextAfterDouble(first, second);
      case "nextDown": return painlessNextDownDouble(first);
      case "nextUp": return painlessNextUpDouble(first);
      case "rint": return painlessRint(first);
      case "round": return painlessMathRound(first);
      case "scalb": return painlessScalb(first, second);
      case "ulp": return painlessUlp(first);
    }
    const fn = functions[method];
    if (!fn) throw scriptError(`Math method [${method}] is not available`);
    return fn(...args.map(Number));
  }

  #wrapper(wrapper: unknown, method: string, args: unknown[]): unknown {
    if (wrapper === "Long" && ["compareUnsigned", "divideUnsigned", "remainderUnsigned"].includes(method)) {
      if (args.length !== 2) throw scriptError(`Long.${method} requires 2 arguments`);
      const asLong = (argument: unknown): bigint => {
        if (typeof argument === "bigint") return BigInt.asIntN(64, argument);
        if (typeof argument === "number" && Number.isFinite(argument) && Number.isInteger(argument)) {
          return BigInt.asIntN(64, BigInt(argument));
        }
        throw scriptError(`Long.${method} requires long arguments`);
      };
      const left = BigInt.asUintN(64, asLong(args[0]));
      const right = BigInt.asUintN(64, asLong(args[1]));
      if (method === "compareUnsigned") return left < right ? -1 : left > right ? 1 : 0;
      if (right === 0n) throw scriptError("ArithmeticException: unsigned division by zero");
      return BigInt.asIntN(64, method === "divideUnsigned" ? left / right : left % right);
    }
    const value = args[0];
    if (method === "compare") return compare(value, args[1]);
    if (method === "max") return Math.max(Number(value), Number(args[1]));
    if (method === "min") return Math.min(Number(value), Number(args[1]));
    if (method === "sum") return Number(value) + Number(args[1]);
    if (method === "parseInt") return Number.parseInt(String(value), args[1] === undefined ? 10 : Number(args[1]));
    if (method === "parseLong" || method === "parseDouble" || method === "valueOf") return wrapper === "String" ? String(value) : Number(value);
    if (method === "isNaN") return Number.isNaN(Number(value));
    if (method === "isFinite") return Number.isFinite(Number(value));
    if (method === "toString") return String(value);
    throw scriptError(`wrapper method [${method}] is not available`);
  }

  #convertType(name: string, value: unknown): unknown {
    if (["String", "string"].includes(name)) return String(value);
    if (["Boolean", "boolean"].includes(name)) return truthy(value);
    if (["Long", "long"].includes(name) && typeof value === "bigint") return BigInt.asIntN(64, value);
    if (["Integer", "Long", "int", "long", "short", "byte", "char"].includes(name)) return Math.trunc(Number(value));
    if (["Double", "double", "Float", "float"].includes(name)) return Number(value);
    return value;
  }

  #binary(operator: string, left: unknown, right: unknown): unknown {
    const longValue = (value: unknown): bigint | undefined => {
      if (typeof value === "bigint") return value;
      if (typeof value === "number" && Number.isFinite(value) && Number.isInteger(value)) return BigInt(value);
      return undefined;
    };
    const useLong = typeof left === "bigint" || typeof right === "bigint";
    const leftLong = useLong ? longValue(left) : undefined;
    const rightLong = useLong ? longValue(right) : undefined;
    switch (operator) {
      case "+":
        if (typeof left === "string" || typeof right === "string") return javaString(left) + javaString(right);
        return leftLong !== undefined && rightLong !== undefined
          ? BigInt.asIntN(64, leftLong + rightLong)
          : Number(left) + Number(right);
      case "-": return leftLong !== undefined && rightLong !== undefined ? BigInt.asIntN(64, leftLong - rightLong) : Number(left) - Number(right);
      case "*": return leftLong !== undefined && rightLong !== undefined ? BigInt.asIntN(64, leftLong * rightLong) : Number(left) * Number(right);
      case "/":
        if (leftLong !== undefined && rightLong !== undefined) {
          if (rightLong === 0n) throw scriptError("ArithmeticException: / by zero");
          return BigInt.asIntN(64, leftLong / rightLong);
        }
        return Number(left) / Number(right);
      case "%":
        if (leftLong !== undefined && rightLong !== undefined) {
          if (rightLong === 0n) throw scriptError("ArithmeticException: / by zero");
          return BigInt.asIntN(64, leftLong % rightLong);
        }
        return Number(left) % Number(right);
      case "==": case "===": return equals(left, right);
      case "!=": case "!==": return !equals(left, right);
      case "<": return compare(left, right) < 0;
      case ">": return compare(left, right) > 0;
      case "<=": return compare(left, right) <= 0;
      case ">=": return compare(left, right) >= 0;
      case "&": return leftLong !== undefined && rightLong !== undefined ? BigInt.asIntN(64, leftLong & rightLong) : Number(left) & Number(right);
      case "|": return leftLong !== undefined && rightLong !== undefined ? BigInt.asIntN(64, leftLong | rightLong) : Number(left) | Number(right);
      case "^": return leftLong !== undefined && rightLong !== undefined ? BigInt.asIntN(64, leftLong ^ rightLong) : Number(left) ^ Number(right);
      case "<<": return leftLong !== undefined && rightLong !== undefined ? BigInt.asIntN(64, leftLong << BigInt(Number(rightLong) & 63)) : Number(left) << Number(right);
      case ">>": return leftLong !== undefined && rightLong !== undefined ? BigInt.asIntN(64, leftLong >> BigInt(Number(rightLong) & 63)) : Number(left) >> Number(right);
      case ">>>": return leftLong !== undefined && rightLong !== undefined
        ? BigInt.asIntN(64, BigInt.asUintN(64, leftLong) >> BigInt(Number(rightLong) & 63))
        : Number(left) >>> Number(right);
      case "in": return right instanceof Map || isPainlessMapView(right)
        ? painlessMapEntries(right).some(([key]) => javaCollectionEquals(key, left))
        : right instanceof Set || isPainlessSetView(right)
          ? painlessSetItems(right).some((value) => javaCollectionEquals(value, left))
          : Array.isArray(right) || isPainlessListView(right)
            ? painlessListSnapshot(right as PainlessList).some((value) => javaCollectionEquals(value, left))
            : typeof right === "string"
              ? right.includes(String(left))
              : isRecord(right) && Object.hasOwn(right, String(left));
      case "as:boolean": return truthy(left);
      case "as:int": case "as:long": return Math.trunc(Number(left));
      case "as:double": case "as:float": return Number(left);
      case "as:String": return String(left);
      default: throw scriptError(`operator [${operator}] is not supported`);
    }
  }

  #readReference(expression: Expression): unknown {
    if (expression.kind === "name") return this.#resolveName(expression.name);
    if (expression.kind === "member") return this.#getProperty(this.#evaluate(expression.target), expression.property);
    if (expression.kind === "index") return this.#getIndex(this.#evaluate(expression.target), this.#evaluate(expression.index));
    throw scriptError("the left side of an assignment must be a variable, property, or index");
  }

  #writeReference(expression: Expression, value: unknown): void {
    if (expression.kind === "name") {
      if (!Object.hasOwn(this.#variables, expression.name)) throw scriptError(`variable [${expression.name}] is not defined`);
      this.#variables[expression.name] = value;
      return;
    }
    if (expression.kind === "member") {
      const target = this.#evaluate(expression.target);
      if (isPainlessMapView(target)) throw scriptError("unmodifiable map");
      if (isPainlessSetView(target)) throw scriptError("unmodifiable set");
      if (isPainlessIterator(target)) throw scriptError("iterator state cannot be changed directly");
      if (isPainlessRandom(target)) throw scriptError("Random state cannot be changed directly");
      if (isPainlessStream(target)) throw scriptError("stream state cannot be changed directly");
      if (isPainlessOptional(target)) throw scriptError("Optional state cannot be changed directly");
      if (isPainlessCollector(target)) throw scriptError("Collector state cannot be changed directly");
      if (isPainlessStreamBuilder(target)) throw scriptError("Stream.Builder state cannot be changed directly");
      if (isPainlessSpliterator(target)) throw scriptError("Spliterator state cannot be changed directly");
      if (isPainlessSummaryStatistics(target)) throw scriptError("Summary statistics state cannot be changed directly");
      if (!isRecord(target)) throw scriptError("property assignment requires a map or object");
      const addedProperty = !Object.hasOwn(target, expression.property);
      this.#writeProperty(target, expression.property, value);
      if (addedProperty) painlessMapRecordModification(target);
      return;
    }
    if (expression.kind === "index") {
      const target = this.#evaluate(expression.target);
      const index = this.#evaluate(expression.index);
      if (isPainlessListView(target)) {
        painlessListSet(target, Number(index), value);
        return;
      }
      if (isPainlessMapView(target)) throw scriptError("unmodifiable map");
      if (isPainlessSetView(target)) throw scriptError("unmodifiable set");
      if (isPainlessIterator(target)) throw scriptError("iterator state cannot be changed directly");
      if (isPainlessRandom(target)) throw scriptError("Random state cannot be changed directly");
      if (isPainlessStream(target)) throw scriptError("stream state cannot be changed directly");
      if (isPainlessOptional(target)) throw scriptError("Optional state cannot be changed directly");
      if (isPainlessCollector(target)) throw scriptError("Collector state cannot be changed directly");
      if (isPainlessStreamBuilder(target)) throw scriptError("Stream.Builder state cannot be changed directly");
      if (isPainlessSpliterator(target)) throw scriptError("Spliterator state cannot be changed directly");
      if (isPainlessSummaryStatistics(target)) throw scriptError("Summary statistics state cannot be changed directly");
      if (Array.isArray(target)) target[Number(index)] = value;
      else if (target instanceof Map) {
        const addedKey = !target.has(index);
        target.set(index, value);
        if (addedKey) painlessMapRecordModification(target);
      } else if (isRecord(target)) {
        const key = String(index);
        const addedKey = !Object.hasOwn(target, key);
        this.#writeProperty(target, key, value);
        if (addedKey) painlessMapRecordModification(target);
      }
      else throw scriptError("index assignment requires a list, map, or object");
      return;
    }
    throw scriptError("the left side of an assignment must be a variable, property, or index");
  }

  #writeProperty(target: Record<string, unknown>, key: string, value: unknown): void {
    if (target === this.#updateContext && key === "op") {
      if (value === "none") throw scriptError("'none' is not allowed, use 'noop' instead");
      if (value !== "noop" && value !== "index" && value !== "delete") {
        throw scriptError(`op must be one of [delete, index, noop], not [${String(value)}]`);
      }
    }
    setPainlessProperty(target, key, value);
  }

  #update(expression: Expression, delta: number, prefix: boolean): unknown {
    const value = this.#readReference(expression);
    if (typeof value === "bigint") {
      const next = BigInt.asIntN(64, value + BigInt(delta));
      this.#writeReference(expression, next);
      return prefix ? next : value;
    }
    const previous = Number(value);
    const next = previous + delta;
    this.#writeReference(expression, next);
    return prefix ? next : previous;
  }

  #tick(): void {
    this.#steps += 1;
    if (this.#steps > 100_000) throw scriptError("script execution exceeded the instruction limit");
  }
}

function setPainlessProperty(target: Record<string, unknown>, key: string, value: unknown): void {
  if (!isSafePathSegment(key)) throw scriptError("map keys must not be [__proto__], [constructor], or [prototype]");
  Object.defineProperty(target, key, {
    configurable: true,
    enumerable: true,
    value,
    writable: true,
  });
}

function truthy(value: unknown): boolean {
  if (value === null || value === undefined || value === false || value === 0 || value === 0n || value === "") return false;
  return true;
}

function equals(left: unknown, right: unknown): boolean {
  if (left === right) return true;
  if (Array.isArray(left) || Array.isArray(right) || isPainlessListView(left) || isPainlessListView(right)
    || left instanceof Map || right instanceof Map || isPainlessMapView(left) || isPainlessMapView(right)
    || left instanceof Set || right instanceof Set || isPainlessSetView(left) || isPainlessSetView(right)) {
    return javaCollectionEquals(left, right);
  }
  if (typeof left === "bigint" && typeof right === "bigint") return left === right;
  if (typeof left === "number" || typeof right === "number" || typeof left === "bigint" || typeof right === "bigint") {
    return Number(left) === Number(right);
  }
  if (isPainlessTemporal(left) || isPainlessTemporal(right)) {
    return isPainlessTemporal(left) && isPainlessTemporal(right)
      && painlessTemporalState(left).kind === painlessTemporalState(right).kind
      && painlessTemporalCompare(left, right) === 0;
  }
  if (isPainlessDate(left) || isPainlessDate(right)) return painlessEpochNanoseconds(left) === painlessEpochNanoseconds(right);
  return typeof left === "string" && typeof right === "string" && left === right;
}

function javaCollectionEquals(
  left: unknown,
  right: unknown,
  seen = new WeakMap<object, WeakSet<object>>(),
): boolean {
  if (Object.is(left, right)) return true;
  if (isPainlessRandom(left) || isPainlessRandom(right)) return false;
  if (isPainlessStream(left) || isPainlessStream(right)
    || isPainlessCollector(left) || isPainlessCollector(right)
    || isPainlessStreamBuilder(left) || isPainlessStreamBuilder(right)
    || isPainlessSpliterator(left) || isPainlessSpliterator(right)
    || isPainlessSummaryStatistics(left) || isPainlessSummaryStatistics(right)) return false;
  if (isPainlessOptional(left) || isPainlessOptional(right)) return false;
  if (isPainlessTemporal(left) || isPainlessTemporal(right)) {
    return isPainlessTemporal(left) && isPainlessTemporal(right)
      && painlessTemporalState(left).kind === painlessTemporalState(right).kind
      && painlessTemporalCompare(left, right) === 0;
  }
  if (left === null || left === undefined || right === null || right === undefined || typeof left !== typeof right) return false;
  if (typeof left !== "object" || typeof right !== "object") return false;
  if (isPainlessDate(left) || isPainlessDate(right)) {
    return isPainlessDate(left) && isPainlessDate(right)
      && left.epochNanoseconds === right.epochNanoseconds;
  }
  if (left instanceof Date || right instanceof Date) {
    return left instanceof Date && right instanceof Date && left.getTime() === right.getTime();
  }

  const leftObject = left as object;
  const rightObject = right as object;
  let matching = seen.get(leftObject);
  if (matching?.has(rightObject)) return true;
  if (!matching) {
    matching = new WeakSet<object>();
    seen.set(leftObject, matching);
  }
  matching.add(rightObject);

  try {
    if (Array.isArray(left) || Array.isArray(right) || isPainlessListView(left) || isPainlessListView(right)) {
      const leftIsList = Array.isArray(left) || isPainlessListView(left);
      const rightIsList = Array.isArray(right) || isPainlessListView(right);
      if (!leftIsList || !rightIsList) return false;
      const leftList = left as PainlessList;
      const rightList = right as PainlessList;
      const length = painlessListSize(leftList);
      return length === painlessListSize(rightList)
        && Array.from({ length }, (_, index) => index).every((index) =>
          javaCollectionEquals(painlessListGet(leftList, index), painlessListGet(rightList, index), seen));
    }
    const leftIsSet = left instanceof Set || isPainlessSetView(left);
    const rightIsSet = right instanceof Set || isPainlessSetView(right);
    if (leftIsSet || rightIsSet) {
      if (!leftIsSet || !rightIsSet) return false;
      const leftItems = painlessSetItems(left as PainlessSet);
      const unmatched = painlessSetItems(right as PainlessSet);
      if (leftItems.length !== unmatched.length) return false;
      for (const value of leftItems) {
        const index = unmatched.findIndex((candidate) => javaCollectionEquals(value, candidate, seen));
        if (index < 0) return false;
        unmatched.splice(index, 1);
      }
      return true;
    }

    const leftEntries = isPainlessMapView(left)
      ? painlessMapEntries(left)
      : left instanceof Map ? [...left.entries()] : isRecord(left) ? Object.entries(left) : undefined;
    const rightEntries = isPainlessMapView(right)
      ? painlessMapEntries(right)
      : right instanceof Map ? [...right.entries()] : isRecord(right) ? Object.entries(right) : undefined;
    if (!leftEntries || !rightEntries || leftEntries.length !== rightEntries.length) return false;
    const unmatched = [...rightEntries];
    for (const [key, value] of leftEntries) {
      const index = unmatched.findIndex(([candidateKey, candidateValue]) =>
        javaCollectionEquals(key, candidateKey, seen) && javaCollectionEquals(value, candidateValue, seen));
      if (index < 0) return false;
      unmatched.splice(index, 1);
    }
    return true;
  } finally {
    matching.delete(rightObject);
  }
}

function compare(left: unknown, right: unknown): number {
  if (left === right) return 0;
  if (isPainlessTemporal(left) || isPainlessTemporal(right)) {
    if (!isPainlessTemporal(left) || !isPainlessTemporal(right)) throw scriptError("ClassCastException: java.time values can only be compared with the same temporal type");
    if (["period", "formatter"].includes(painlessTemporalState(left).kind)) throw scriptError(`ClassCastException: [${painlessTemporalState(left).kind}] does not implement Comparable`);
    return painlessTemporalCompare(left, right);
  }
  if (typeof left === "bigint" && typeof right === "bigint") return left < right ? -1 : left > right ? 1 : 0;
  const leftDate = painlessEpochNanoseconds(left);
  const rightDate = painlessEpochNanoseconds(right);
  if (leftDate !== undefined && rightDate !== undefined) return leftDate < rightDate ? -1 : leftDate > rightDate ? 1 : 0;
  if (typeof left === "number" || typeof right === "number") return Number(left) - Number(right);
  return String(left).localeCompare(String(right));
}

function javaDoubleCompare(left: number, right: number): number {
  if (left < right) return -1;
  if (left > right) return 1;
  if (Number.isNaN(left)) return Number.isNaN(right) ? 0 : 1;
  if (Number.isNaN(right)) return -1;
  if (Object.is(left, -0)) return Object.is(right, -0) ? 0 : -1;
  if (Object.is(right, -0)) return 1;
  return 0;
}

function painlessCollectionItems(value: unknown, method: string): unknown[] {
  if (isPainlessArrayDeque(value)) return [...painlessArrayDequeItems(value)];
  if (isPainlessLifoQueue(value)) return [...painlessArrayDequeItems(painlessLifoQueueDeque(value))];
  if (isPainlessListView(value)) return painlessListSnapshot(value);
  if (Array.isArray(value)) return value;
  if (value instanceof Set || isPainlessSetView(value)) return painlessSetItems(value);
  throw scriptError(`${method} requires a collection`);
}

function javaStringCompare(left: string, right: string): number {
  const sharedLength = Math.min(left.length, right.length);
  for (let index = 0; index < sharedLength; index += 1) {
    const difference = left.charCodeAt(index) - right.charCodeAt(index);
    if (difference !== 0) return difference;
  }
  return left.length - right.length;
}

function javaCaseCodeUnit(value: number, uppercase: boolean): number {
  const character = String.fromCharCode(value);
  const converted = uppercase ? character.toUpperCase() : character.toLowerCase();
  return converted.length === 1 ? converted.charCodeAt(0) : value;
}

function javaStringCompareIgnoreCase(left: string, right: string): number {
  const sharedLength = Math.min(left.length, right.length);
  for (let index = 0; index < sharedLength; index += 1) {
    const leftCharacter = left.charCodeAt(index);
    const rightCharacter = right.charCodeAt(index);
    if (leftCharacter === rightCharacter) continue;
    const leftUpper = javaCaseCodeUnit(leftCharacter, true);
    const rightUpper = javaCaseCodeUnit(rightCharacter, true);
    if (leftUpper === rightUpper) continue;
    const leftLower = javaCaseCodeUnit(leftUpper, false);
    const rightLower = javaCaseCodeUnit(rightUpper, false);
    if (leftLower !== rightLower) return leftLower - rightLower;
  }
  return left.length - right.length;
}

function javaString(value: unknown): string {
  if (value === undefined || value === null) return "null";
  if (typeof value === "string") return value;
  if (typeof value === "boolean" || typeof value === "number") return String(value);
  if (isPainlessTemporal(value)) return painlessTemporalToString(value);
  if (isPainlessComparator(value)) return "java.util.Comparator";
  if (isPainlessBitSet(value)) return `{${painlessBitSetIndexes(painlessBitSetState(value)).join(", ")}}`;
  if (isPainlessBase64(value)) return `java.util.Base64.${painlessBase64States.get(value)!.kind === "encoder" ? "Encoder" : "Decoder"}`;
  if (isPainlessLifoQueue(value)) return `[${painlessArrayDequeItems(painlessLifoQueueDeque(value)).map(javaString).join(", ")}]`;
  if (isPainlessArrayDeque(value)) return `[${painlessArrayDequeItems(value).map(javaString).join(", ")}]`;
  if (isPainlessRandom(value)) return "java.util.Random";
  if (isPainlessOptional(value)) {
    const state = painlessOptionalStates.get(value)!;
    const name = state.kind === "int" ? "OptionalInt" : state.kind === "long" ? "OptionalLong" : state.kind === "double" ? "OptionalDouble" : "Optional";
    return state.present ? `${name}[${javaString(state.value)}]` : `${name}.empty`;
  }
  if (isPainlessStream(value)) {
    const state = painlessStreamStates.get(value)!;
    return `java.util.stream.${state.kind === "object" ? "Stream" : `${state.kind[0]!.toUpperCase()}${state.kind.slice(1)}Stream`}`;
  }
  if (isPainlessCollector(value)) return "java.util.stream.Collector";
  if (isPainlessStreamBuilder(value)) return "java.util.stream.Stream.Builder";
  if (isPainlessSpliterator(value)) return "java.util.Spliterator";
  if (isPainlessSummaryStatistics(value)) {
    const state = painlessSummaryStatisticsStates.get(value)!;
    const name = state.kind === "int" ? "IntSummaryStatistics" : state.kind === "long" ? "LongSummaryStatistics" : "DoubleSummaryStatistics";
    const average = state.count === 0n ? 0 : Number(state.sum) / Number(state.count);
    const format = (number: number): string => number.toFixed(6);
    return state.kind === "double"
      ? `${name}{count=${state.count}, sum=${format(Number(state.sum))}, min=${format(Number(state.min))}, average=${format(average)}, max=${format(Number(state.max))}}`
      : `${name}{count=${state.count}, sum=${state.sum}, min=${state.min}, average=${format(average)}, max=${state.max}}`;
  }
  if (isPainlessDate(value)) return painlessDateToString(value);
  if (isPainlessListView(value)) return `[${painlessListSnapshot(value).map(javaString).join(", ")}]`;
  if (Array.isArray(value)) return `[${value.map(javaString).join(", ")}]`;
  if (value instanceof Set || isPainlessSetView(value)) return `[${painlessSetItems(value).map(javaString).join(", ")}]`;
  if (isPainlessMapView(value)) return `{${painlessMapEntries(value).map(([key, item]) => `${javaString(key)}=${javaString(item)}`).join(", ")}}`;
  if (value instanceof Map) return `{${[...value].map(([key, item]) => `${javaString(key)}=${javaString(item)}`).join(", ")}}`;
  if (isRecord(value)) return `{${Object.entries(value).filter(([key]) => !key.startsWith("__painless")).map(([key, item]) => `${key}=${javaString(item)}`).join(", ")}}`;
  return String(value);
}

function serializeValue(value: unknown): unknown {
  if (isPainlessTemporal(value)) return painlessTemporalToString(value);
  if (isPainlessComparator(value)) return "java.util.Comparator";
  if (isPainlessBitSet(value)) return painlessBitSetByteArray(painlessBitSetState(value));
  if (isPainlessRandom(value)) return "java.util.Random";
  if (isPainlessBase64(value)) return `java.util.Base64.${painlessBase64States.get(value)!.kind === "encoder" ? "Encoder" : "Decoder"}`;
  if (isPainlessLifoQueue(value)) return painlessArrayDequeItems(painlessLifoQueueDeque(value)).map(serializeValue);
  if (isPainlessArrayDeque(value)) return painlessArrayDequeItems(value).map(serializeValue);
  if (isPainlessOptional(value)) {
    const state = painlessOptionalStates.get(value)!;
    return state.present ? serializeValue(state.value) : null;
  }
  if (isPainlessStream(value)) {
    const state = painlessStreamStates.get(value)!;
    return `java.util.stream.${state.kind === "object" ? "Stream" : `${state.kind[0]!.toUpperCase()}${state.kind.slice(1)}Stream`}`;
  }
  if (isPainlessCollector(value)) return "java.util.stream.Collector";
  if (isPainlessStreamBuilder(value)) return "java.util.stream.Stream.Builder";
  if (isPainlessSpliterator(value)) return "java.util.Spliterator";
  if (isPainlessSummaryStatistics(value)) {
    const state = painlessSummaryStatisticsStates.get(value)!;
    return {
      count: Number(state.count),
      sum: serializeValue(state.sum),
      min: serializeValue(state.min),
      max: serializeValue(state.max),
      average: state.count === 0n ? 0 : Number(state.sum) / Number(state.count),
    };
  }
  if (typeof value === "bigint") return Number(value);
  if (isPainlessDate(value)) return painlessDateToString(value);
  if (isPainlessListView(value)) return painlessListSnapshot(value).map(serializeValue);
  if (Array.isArray(value)) return value.map(serializeValue);
  if (value instanceof Set || isPainlessSetView(value)) return painlessSetItems(value).map(serializeValue);
  if (isPainlessMapView(value)) return Object.fromEntries(painlessMapEntries(value).map(([key, item]) => [String(key), serializeValue(item)]));
  if (value instanceof Map) return Object.fromEntries([...value].map(([key, item]) => [String(key), serializeValue(item)]));
  if (isRecord(value)) return Object.fromEntries(Object.entries(value).filter(([key]) => !key.startsWith("__painless")).map(([key, item]) => [key, serializeValue(item)]));
  return value;
}

function cloneValues(values: unknown[]): unknown[] {
  return values.map(serializeValue);
}

export function validatePainlessScript(source: unknown): asserts source is string {
  if (typeof source !== "string" || source.length === 0) throw scriptError("Painless scripts require a non-empty source string");
  new Parser(source).parse();
}

export function executePainlessScript(source: string, options: ExecutionOptions = {}): unknown {
  validatePainlessScript(source);
  const program = new Parser(source).parse();
  return new Interpreter({}, options).run(program);
}

export function executePainlessUpdateScript(
  source: string,
  options: { document: Record<string, unknown>; params?: Record<string, unknown> } & UpdateScriptMetadata,
): { source: Record<string, unknown>; op: "index" | "create" | "delete" | "noop" } {
  return executePainlessScript(source, {
    context: "update",
    document: options.document,
    ...(options.params === undefined ? {} : { params: options.params }),
    updateMetadata: {
      index: options.index,
      id: options.id,
      version: options.version,
      ...(options.op === undefined ? {} : { op: options.op }),
      ...(options.routing === undefined ? {} : { routing: options.routing }),
      ...(options.now === undefined ? {} : { now: options.now }),
    },
  }) as { source: Record<string, unknown>; op: "index" | "delete" | "noop" };
}

export function scriptContextResponse(): Record<string, unknown> {
  const contexts = [...PAINLESS_EXECUTION_CONTEXTS, "terms_set", "ingest", "template"] as const;
  return {
    contexts: contexts.map((name) => ({
      name,
      methods: name.endsWith("_field")
        ? [{
            name: "emit",
            return_type: "void",
            params: name === "geo_point_field"
              ? [{ name: "latitude", type: "double" }, { name: "longitude", type: "double" }]
              : name === "composite_field"
                ? [{ name: "name", type: "String" }, { name: "value", type: "def" }]
                : name === "geometry_field"
                  ? [{ name: "value", type: "def" }]
                : [{ name: "value", type: name === "boolean_field" ? "boolean" : name === "long_field" || name === "date_field" ? "long" : name === "double_field" ? "double" : "String" }],
          }]
        : [],
    })),
  };
}

export function scriptLanguageResponse(): Record<string, unknown> {
  return {
    language_contexts: [
      { language: "painless", contexts: [...PAINLESS_EXECUTION_CONTEXTS, "terms_set", "ingest"] },
      { language: "mustache", contexts: ["template"] },
    ],
    types_allowed: ["inline", "stored"],
  };
}
