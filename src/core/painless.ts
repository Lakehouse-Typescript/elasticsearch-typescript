import { isIP } from "node:net";
import { ApiError } from "./errors.js";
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
  "Map", "HashMap", "LinkedHashMap", "List", "ArrayList", "Set", "HashSet", "Instant", "Date", "ZonedDateTime",
]);

const OPERATORS = [">>>=", "<<=", ">>=", "===", "!==", "...", "?.", "::", "->", "++", "--", "&&", "||", "==", "!=", "<=", ">=", "<<", ">>>", ">>", "+=", "-=", "*=", "/=", "%=", "&=", "|=", "^=", "?", ":", "+", "-", "*", "/", "%", "!", "~", "<", ">", "=", "&", "|", "^", ".", ",", ";", "(", ")", "[", "]", "{", "}"];

function scriptError(message: string): ApiError {
  return new ApiError(400, "script_exception", message);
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
}

interface UpdateScriptMetadata {
  index: string;
  id: string;
  version: number;
  routing?: string;
  now?: number;
}

interface ExecutionOptions {
  context?: PainlessRuntimeContext;
  params?: Record<string, unknown>;
  document?: Record<string, unknown>;
  dateFields?: string[];
  score?: number;
  source?: Record<string, unknown>;
  updateMetadata?: UpdateScriptMetadata;
}

class ReturnFlow { constructor(readonly value: unknown) {} }
class BreakFlow {}
class ContinueFlow {}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function isDocField(value: unknown): value is DocFieldValue {
  return isRecord(value) && value.__painlessDocField === true && Array.isArray(value.values);
}

function isPainlessDate(value: unknown): value is PainlessDateValue {
  return isRecord(value) && value.__painlessDate === true && value.value instanceof Date;
}

function asDate(value: unknown): Date | undefined {
  if (isPainlessDate(value)) return value.value;
  if (value instanceof Date) return value;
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
  return date ? { __painlessDate: true, value: date } satisfies PainlessDateValue : value;
}

class Interpreter {
  readonly #variables: Record<string, unknown>;
  readonly #docFields: Record<string, unknown[]>;
  readonly #context: PainlessRuntimeContext;
  readonly #dateFields: Set<string>;
  readonly #updateContext?: Record<string, unknown>;
  readonly #updateMetadata?: Record<string, unknown>;
  readonly #emitted: unknown[] = [];
  readonly #composite: Record<string, unknown[]> = {};
  #steps = 0;

  constructor(source: Record<string, unknown>, options: ExecutionOptions) {
    this.#context = options.context ?? "painless_test";
    this.#docFields = fieldValues(options.document ?? source);
    this.#dateFields = new Set(options.dateFields ?? []);
    const params = { ...(options.params ?? {}) };
    if (options.source) params._source = options.source;
    const doc = Object.fromEntries(Object.entries(this.#docFields).map(([name, values]) => [name, {
      __painlessDocField: true,
      values: values.map((value) => this.#dateFields.has(name) ? wrapDate(value) : value),
    } satisfies DocFieldValue]));
    this.#variables = { params };
    if (this.#context === "update") {
      const metadata = options.updateMetadata ?? { index: "", id: "", version: 0 };
      const updateContext: Record<string, unknown> = {
        _index: metadata.index,
        _id: metadata.id,
        _version: metadata.version,
        _now: metadata.now ?? Date.now(),
        _source: options.document ?? source,
        op: "index",
      };
      if (metadata.routing !== undefined) updateContext._routing = metadata.routing;
      this.#updateContext = updateContext;
      this.#updateMetadata = Object.fromEntries(Object.entries(updateContext).filter(([key]) => key !== "_source" && key !== "op"));
      Object.assign(this.#variables, { ctx: updateContext });
    } else if (this.#context === "ingest") Object.assign(this.#variables, { ctx: options.document ?? source });
    else if (this.#context !== "painless_test" && this.#context !== "bucket_script" && this.#context !== "bucket_selector") {
      Object.assign(this.#variables, { doc, _source: options.document ?? source });
    }
    if (this.#context === "filter" || this.#context === "score") {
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
      if (typeof updateContext.op !== "string" || !["index", "delete", "noop", "none"].includes(updateContext.op)) {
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
        const entries = iterable instanceof Map ? [...iterable.entries()] : Array.isArray(iterable) || typeof iterable === "string" ? [...iterable] : isRecord(iterable) ? Object.entries(iterable) : [];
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
        if (expression.operator === "~") return ~Number(value);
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
    if (name === "Math") return { __painlessMath: true };
    if (name === "Locale") return { __painlessLocaleClass: true };
    if (name === "TextStyle") return { __painlessTextStyleClass: true };
    if (name === "Double" || name === "Integer" || name === "Long" || name === "String") return { __painlessWrapper: name };
    if (["ArrayList", "LinkedList", "List", "Vector", "HashMap", "LinkedHashMap", "TreeMap", "Map", "HashSet", "TreeSet", "LinkedHashSet", "Set"].includes(name)) {
      return { __painlessClass: name };
    }
    throw scriptError(`variable [${name}] is not defined`);
  }

  #getProperty(target: unknown, property: string): unknown {
    if (target === null || target === undefined) throw scriptError(`cannot read property [${property}] from [${target}]`);
    if (isDocField(target)) {
      if (property === "value") {
        if (target.values.length === 0) throw scriptError("A document doesn't have a value for a field!");
        return target.values[0];
      }
      if (property === "values") return target.values;
      if (property === "size") return target.values.length;
      if (property === "empty") return target.values.length === 0;
    }
    if (isPainlessDate(target)) {
      const date = target.value;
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
      if (property === "ENGLISH") return { __painlessLocale: true, locale: "en-US" };
      if (property === "ROOT") return { __painlessLocale: true, locale: "und" };
      if (property === "US") return { __painlessLocale: true, locale: "en-US" };
    }
    if (isRecord(target) && target.__painlessTextStyleClass === true && ["FULL", "SHORT", "NARROW"].includes(property)) return property;
    if (isRecord(target) && target.__painlessWrapper) return { __painlessWrapperMethod: target.__painlessWrapper, method: property };
    if (Array.isArray(target) && property === "length") return target.length;
    if (typeof target === "string" && property === "length") return target.length;
    if (target instanceof Map && property === "size") return target.size;
    if (target instanceof Set && property === "size") return target.size;
    if (target instanceof Map && property === "empty") return target.size === 0;
    if (target instanceof Set && property === "empty") return target.size === 0;
    if (isRecord(target) && property === "empty") return Object.keys(target).length === 0;
    if (isRecord(target) && property === "size") return Object.keys(target).length;
    if (isRecord(target) && Object.hasOwn(target, property)) return target[property];
    if (typeof target === "string" && property === "class") return "java.lang.String";
    return undefined;
  }

  #getIndex(target: unknown, index: unknown): unknown {
    if (target === null || target === undefined) throw scriptError(`cannot index [${target}]`);
    if (isDocField(target)) return target.values[Number(index)];
    if (target instanceof Map) return target.get(index);
    if (target instanceof Set) return [...target][Number(index)];
    if (Array.isArray(target) || typeof target === "string") return target[Number(index)];
    if (isRecord(target)) {
      const key = String(index);
      return Object.hasOwn(target, key) ? target[key] : undefined;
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
    if (isRecord(receiver) && receiver.__painlessMath === true) return this.#math(method, args);
    if (isRecord(receiver) && receiver.__painlessWrapper) return this.#wrapper(receiver.__painlessWrapper, method, args);
    if (isRecord(receiver) && receiver.__painlessClass) {
      if (method === "new") return this.#construct(String(receiver.__painlessClass), args);
      throw scriptError(`class method [${method}] is not available on [${String(receiver.__painlessClass)}]`);
    }
    if (isRecord(receiver) && receiver.__painlessMathMethod) return this.#math(String(receiver.__painlessMathMethod), args);
    if (isPainlessDate(receiver)) return this.#dateMethod(receiver, method, args);
    if (isRecord(receiver) && receiver.__painlessDayOfWeek === true) return this.#dayOfWeekMethod(receiver, method, args);
    if (isDocField(receiver)) {
      if (method === "size") return receiver.values.length;
      if (method === "empty") return receiver.values.length === 0;
      if (method === "get") return receiver.values[Number(args[0])];
    }
    if (typeof receiver === "string") return this.#stringMethod(receiver, method, args);
    if (Array.isArray(receiver)) return this.#arrayMethod(receiver, method, args);
    if (receiver instanceof Map) return this.#mapMethod(receiver, method, args);
    if (receiver instanceof Set) return this.#setMethod(receiver, method, args);
    if (isRecord(receiver)) return this.#objectMethod(receiver, method, args);
    if (receiver instanceof Date) return this.#dateMethod({ __painlessDate: true, value: receiver }, method, args);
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
      if (["compare", "max", "min", "sum", "isNaN", "isFinite", "parseInt", "parseLong", "parseDouble", "valueOf"].includes(method)) {
        return this.#wrapper(wrapper, method, args);
      }
      if (args.length === 0) throw scriptError(`method reference [${wrapper}::${method}] requires a receiver argument`);
      return this.#callMember(args[0], method, args.slice(1));
    }
    if (isRecord(receiver) && receiver.__painlessClass) {
      if (method === "new") return this.#construct(String(receiver.__painlessClass), args);
      throw scriptError(`class method reference [${String(receiver.__painlessClass)}::${method}] is not available`);
    }
    return this.#callMember(receiver, method, args);
  }

  #emit(args: unknown[]): undefined {
    if (!["boolean_field", "date_field", "double_field", "geo_point_field", "ip_field", "keyword_field", "long_field", "composite_field"].includes(this.#context)) {
      throw scriptError(`emit is not available in [${this.#context}] context`);
    }
    if (args.length === 0 || args.some((value) => value === null || value === undefined)) throw scriptError("emit does not accept null or missing values");
    if (this.#context === "geo_point_field") {
      if (args.length !== 2) throw scriptError("geo_point_field emit requires latitude and longitude");
      this.#emitted.push(args);
    } else if (this.#context === "composite_field") {
      if (args.length !== 2) throw scriptError("composite_field emit requires a field name and value");
      const key = String(args[0]);
      (this.#composite[key] ??= []).push(serializeValue(args[1]));
    } else {
      if (args.length !== 1) throw scriptError(`${this.#context} emit requires one value`);
      this.#emitted.push(args[0]);
    }
    return undefined;
  }

  #construct(className: string, args: unknown[]): unknown {
    const name = className.split(".").at(-1);
    if (["ArrayList", "LinkedList", "List", "Vector"].includes(name ?? "")) return Array.isArray(args[0]) ? [...args[0]] : [];
    if (["HashMap", "LinkedHashMap", "TreeMap", "Map"].includes(name ?? "")) return args[0] instanceof Map ? new Map(args[0]) : {};
    if (["HashSet", "TreeSet", "LinkedHashSet", "Set"].includes(name ?? "")) return new Set(Array.isArray(args[0]) ? args[0] : []);
    if (["Date", "Instant", "ZonedDateTime"].includes(name ?? "")) {
      const date = args.length ? new Date(args[0] as string | number) : new Date(0);
      if (!Number.isFinite(date.getTime())) throw scriptError(`invalid date constructor argument [${String(args[0])}]`);
      return { __painlessDate: true, value: date } satisfies PainlessDateValue;
    }
    throw scriptError(`constructor [${className}] is not available`);
  }

  #stringMethod(receiver: string, method: string, args: unknown[]): unknown {
    switch (method) {
      case "length": return receiver.length;
      case "isEmpty": return receiver.length === 0;
      case "equals": return receiver === String(args[0]);
      case "equalsIgnoreCase": return receiver.toLowerCase() === String(args[0]).toLowerCase();
      case "contains": return receiver.includes(String(args[0]));
      case "startsWith": return receiver.startsWith(String(args[0]));
      case "endsWith": return receiver.endsWith(String(args[0]));
      case "indexOf": return receiver.indexOf(String(args[0]), args[1] === undefined ? 0 : Number(args[1]));
      case "lastIndexOf": return receiver.lastIndexOf(String(args[0]), args[1] === undefined ? receiver.length : Number(args[1]));
      case "substring": return args.length > 1 ? receiver.substring(Number(args[0]), Number(args[1])) : receiver.substring(Number(args[0]));
      case "subSequence": return args.length > 1 ? receiver.substring(Number(args[0]), Number(args[1])) : receiver.substring(Number(args[0]));
      case "toLowerCase": return receiver.toLowerCase();
      case "toUpperCase": return receiver.toUpperCase();
      case "compareTo": return receiver < String(args[0]) ? -1 : receiver > String(args[0]) ? 1 : 0;
      case "trim": return receiver.trim();
      case "strip": return receiver.trim();
      case "replace": return receiver.replaceAll(String(args[0]), String(args[1]));
      case "replaceAll": return receiver.replace(compileSafeRegex(String(args[0]), "gu", "Painless regex"), String(args[1]));
      case "split": return receiver.split(String(args[0]));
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

  #arrayMethod(receiver: unknown[], method: string, args: unknown[]): unknown {
    switch (method) {
      case "size": case "length": return receiver.length;
      case "isEmpty": return receiver.length === 0;
      case "contains": return receiver.some((value) => equals(value, args[0]));
      case "get": return receiver[Number(args[0])];
      case "set": { const index = Number(args[0]); const old = receiver[index]; receiver[index] = args[1]; return old; }
      case "add": receiver.push(args[0]); return true;
      case "addAll": if (!Array.isArray(args[0])) throw scriptError("addAll requires a list"); receiver.push(...args[0]); return true;
      case "remove": { const index = typeof args[0] === "number" ? args[0] : receiver.findIndex((value) => equals(value, args[0])); if (index < 0 || index >= receiver.length) return false; receiver.splice(index, 1); return true; }
      case "clear": receiver.length = 0; return undefined;
      case "indexOf": return receiver.findIndex((value) => equals(value, args[0]));
      case "sort": receiver.sort((left, right) => args[0] === undefined || args[0] === null
        ? compare(left, right)
        : Number(this.#invokeCallback(args[0] as Record<string, unknown>, [left, right]))); return receiver;
      case "removeIf": {
        if (args.length !== 1) throw scriptError("removeIf requires a predicate");
        const length = receiver.length;
        let nextIndex = 0;
        let removed = false;
        for (let index = 0; index < length; index += 1) {
          const value = receiver[index];
          if (truthy(this.#invokeCallback(args[0] as Record<string, unknown>, [value]))) removed = true;
          else receiver[nextIndex++] = value;
        }
        receiver.length = nextIndex;
        return removed;
      }
      case "replaceAll": {
        if (args.length !== 1) throw scriptError("replaceAll requires an operator");
        for (let index = 0; index < receiver.length; index += 1) {
          receiver[index] = this.#invokeCallback(args[0] as Record<string, unknown>, [receiver[index]]);
        }
        return undefined;
      }
      case "forEach": {
        if (args.length !== 1) throw scriptError("forEach requires a consumer");
        for (const value of [...receiver]) this.#invokeCallback(args[0] as Record<string, unknown>, [value]);
        return undefined;
      }
      case "toArray": return [...receiver];
      case "iterator": return receiver[Symbol.iterator]();
      default: throw scriptError(`list method [${method}] is not available`);
    }
  }

  #mapMethod(receiver: Map<unknown, unknown>, method: string, args: unknown[]): unknown {
    switch (method) {
      case "get": return receiver.get(args[0]);
      case "put": { const old = receiver.get(args[0]); receiver.set(args[0], args[1]); return old; }
      case "containsKey": return receiver.has(args[0]);
      case "containsValue": return [...receiver.values()].some((value) => equals(value, args[0]));
      case "keySet": return [...receiver.keys()];
      case "values": return [...receiver.values()];
      case "entrySet": return [...receiver.entries()].map(([key, value]) => ({ __painlessMapEntry: true, key, value }));
      case "remove": { const old = receiver.get(args[0]); receiver.delete(args[0]); return old; }
      case "clear": receiver.clear(); return undefined;
      case "isEmpty": return receiver.size === 0;
      case "size": return receiver.size;
      case "forEach": {
        if (args.length !== 1) throw scriptError("forEach requires a consumer");
        for (const [key, value] of [...receiver]) this.#invokeCallback(args[0] as Record<string, unknown>, [key, value]);
        return undefined;
      }
      case "replaceAll": {
        if (args.length !== 1) throw scriptError("replaceAll requires a function");
        for (const [key, value] of [...receiver]) receiver.set(key, this.#invokeCallback(args[0] as Record<string, unknown>, [key, value]));
        return undefined;
      }
      default: throw scriptError(`map method [${method}] is not available`);
    }
  }

  #setMethod(receiver: Set<unknown>, method: string, args: unknown[]): unknown {
    switch (method) {
      case "add": receiver.add(args[0]); return receiver;
      case "contains": return receiver.has(args[0]);
      case "remove": return receiver.delete(args[0]);
      case "removeIf": {
        if (args.length !== 1) throw scriptError("removeIf requires a predicate");
        let removed = false;
        for (const value of [...receiver]) {
          if (truthy(this.#invokeCallback(args[0] as Record<string, unknown>, [value]))) {
            receiver.delete(value);
            removed = true;
          }
        }
        return removed;
      }
      case "forEach": {
        if (args.length !== 1) throw scriptError("forEach requires a consumer");
        for (const value of [...receiver]) this.#invokeCallback(args[0] as Record<string, unknown>, [value]);
        return undefined;
      }
      case "clear": receiver.clear(); return undefined;
      case "size": return receiver.size;
      case "isEmpty": return receiver.size === 0;
      default: throw scriptError(`set method [${method}] is not available`);
    }
  }

  #objectMethod(receiver: Record<string, unknown>, method: string, args: unknown[]): unknown {
    switch (method) {
      case "getKey": if (receiver.__painlessMapEntry === true) return receiver.key; break;
      case "getValue": if (receiver.__painlessMapEntry === true) return receiver.value; break;
      case "get": { const key = String(args[0]); return Object.hasOwn(receiver, key) ? receiver[key] : undefined; }
      case "put": {
        const key = String(args[0]);
        const old = Object.hasOwn(receiver, key) ? receiver[key] : undefined;
        setPainlessProperty(receiver, key, args[1]);
        return old;
      }
      case "containsKey": return Object.hasOwn(receiver, String(args[0]));
      case "containsValue": return Object.values(receiver).some((value) => equals(value, args[0]));
      case "keySet": return Object.keys(receiver);
      case "values": return Object.values(receiver);
      case "entrySet": return Object.entries(receiver).map(([key, value]) => ({ __painlessMapEntry: true, key, value }));
      case "forEach": {
        if (args.length !== 1) throw scriptError("forEach requires a consumer");
        for (const [key, value] of Object.entries(receiver)) this.#invokeCallback(args[0] as Record<string, unknown>, [key, value]);
        return undefined;
      }
      case "replaceAll": {
        if (args.length !== 1) throw scriptError("replaceAll requires a function");
        for (const [key, value] of Object.entries(receiver)) {
          setPainlessProperty(receiver, key, this.#invokeCallback(args[0] as Record<string, unknown>, [key, value]));
        }
        return undefined;
      }
      case "remove": {
        const key = String(args[0]);
        const old = Object.hasOwn(receiver, key) ? receiver[key] : undefined;
        if (!isSafePathSegment(key)) throw scriptError("map keys must not be [__proto__], [constructor], or [prototype]");
        delete receiver[key];
        return old;
      }
      case "clear": for (const key of Object.keys(receiver)) delete receiver[key]; return undefined;
      case "isEmpty": return Object.keys(receiver).length === 0;
      case "size": return Object.keys(receiver).length;
      case "toString": return javaString(receiver);
      default: throw scriptError(`object method [${method}] is not available`);
    }
  }

  #dateMethod(receiver: PainlessDateValue, method: string, args: unknown[]): unknown {
    const date = receiver.value;
    switch (method) {
      case "toInstant": return receiver;
      case "toEpochMilli": case "getTime": case "getTimeInMillis": return date.getTime();
      case "toEpochSecond": return Math.floor(date.getTime() / 1000);
      case "getYear": return date.getUTCFullYear();
      case "getMonthValue": return date.getUTCMonth() + 1;
      case "getDayOfMonth": return date.getUTCDate();
      case "getDayOfWeek": return { __painlessDayOfWeek: true, value: date.getUTCDay() || 7 };
      case "toString": return date.toISOString();
      case "format": return date.toISOString();
      case "plusMillis": return { __painlessDate: true, value: new Date(date.getTime() + Number(args[0])) };
      case "minusMillis": return { __painlessDate: true, value: new Date(date.getTime() - Number(args[0])) };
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
    const first = Number(args[0]);
    const second = Number(args[1]);
    const functions: Record<string, (...values: number[]) => number> = {
      abs: Math.abs, acos: Math.acos, asin: Math.asin, atan: Math.atan, atan2: Math.atan2, cbrt: Math.cbrt,
      ceil: Math.ceil, cos: Math.cos, cosh: Math.cosh, exp: Math.exp, floor: Math.floor, hypot: Math.hypot,
      log: Math.log, log10: Math.log10, max: Math.max, min: Math.min, pow: Math.pow, random: Math.random,
      round: Math.round, signum: Math.sign, sin: Math.sin, sinh: Math.sinh, sqrt: Math.sqrt, tan: Math.tan, tanh: Math.tanh,
      toDegrees: (value) => value * 180 / Math.PI, toRadians: (value) => value * Math.PI / 180,
    };
    if (method === "PI") return Math.PI;
    if (method === "E") return Math.E;
    const fn = functions[method];
    if (!fn) throw scriptError(`Math method [${method}] is not available`);
    return fn(...args.map(Number));
  }

  #wrapper(wrapper: unknown, method: string, args: unknown[]): unknown {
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
    if (["Integer", "Long", "int", "long", "short", "byte", "char"].includes(name)) return Math.trunc(Number(value));
    if (["Double", "double", "Float", "float"].includes(name)) return Number(value);
    return value;
  }

  #binary(operator: string, left: unknown, right: unknown): unknown {
    switch (operator) {
      case "+": return typeof left === "string" || typeof right === "string" ? javaString(left) + javaString(right) : Number(left) + Number(right);
      case "-": return Number(left) - Number(right);
      case "*": return Number(left) * Number(right);
      case "/": return Number(left) / Number(right);
      case "%": return Number(left) % Number(right);
      case "==": case "===": return equals(left, right);
      case "!=": case "!==": return !equals(left, right);
      case "<": return compare(left, right) < 0;
      case ">": return compare(left, right) > 0;
      case "<=": return compare(left, right) <= 0;
      case ">=": return compare(left, right) >= 0;
      case "&": return Number(left) & Number(right);
      case "|": return Number(left) | Number(right);
      case "^": return Number(left) ^ Number(right);
      case "<<": return Number(left) << Number(right);
      case ">>": return Number(left) >> Number(right);
      case ">>>": return Number(left) >>> Number(right);
      case "in": return right instanceof Map ? right.has(left) : right instanceof Set ? right.has(left) : Array.isArray(right) ? right.some((value) => equals(value, left)) : typeof right === "string" ? right.includes(String(left)) : isRecord(right) && Object.hasOwn(right, String(left));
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
      if (!isRecord(target)) throw scriptError("property assignment requires a map or object");
      setPainlessProperty(target, expression.property, value);
      return;
    }
    if (expression.kind === "index") {
      const target = this.#evaluate(expression.target);
      const index = this.#evaluate(expression.index);
      if (Array.isArray(target)) target[Number(index)] = value;
      else if (target instanceof Map) target.set(index, value);
      else if (isRecord(target)) setPainlessProperty(target, String(index), value);
      else throw scriptError("index assignment requires a list, map, or object");
      return;
    }
    throw scriptError("the left side of an assignment must be a variable, property, or index");
  }

  #update(expression: Expression, delta: number, prefix: boolean): unknown {
    const previous = Number(this.#readReference(expression));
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
  if (value === null || value === undefined || value === false || value === 0 || value === "") return false;
  return true;
}

function equals(left: unknown, right: unknown): boolean {
  if (left === right) return true;
  if (typeof left === "number" || typeof right === "number") return Number(left) === Number(right);
  if (isPainlessDate(left) || isPainlessDate(right)) return asDate(left)?.getTime() === asDate(right)?.getTime();
  return typeof left === "string" && typeof right === "string" && left === right;
}

function compare(left: unknown, right: unknown): number {
  if (left === right) return 0;
  const leftDate = asDate(left);
  const rightDate = asDate(right);
  if (leftDate && rightDate) return leftDate.getTime() - rightDate.getTime();
  if (typeof left === "number" || typeof right === "number") return Number(left) - Number(right);
  return String(left).localeCompare(String(right));
}

function javaString(value: unknown): string {
  if (value === undefined || value === null) return "null";
  if (typeof value === "string") return value;
  if (typeof value === "boolean" || typeof value === "number") return String(value);
  if (isPainlessDate(value)) return value.value.toISOString();
  if (Array.isArray(value)) return `[${value.map(javaString).join(", ")}]`;
  if (value instanceof Set) return `[${[...value].map(javaString).join(", ")}]`;
  if (value instanceof Map) return `{${[...value].map(([key, item]) => `${javaString(key)}=${javaString(item)}`).join(", ")}}`;
  if (isRecord(value)) return `{${Object.entries(value).filter(([key]) => !key.startsWith("__painless")).map(([key, item]) => `${key}=${javaString(item)}`).join(", ")}}`;
  return String(value);
}

function serializeValue(value: unknown): unknown {
  if (isPainlessDate(value)) return value.value.toISOString();
  if (Array.isArray(value)) return value.map(serializeValue);
  if (value instanceof Set) return [...value].map(serializeValue);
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
): { source: Record<string, unknown>; op: "index" | "delete" | "noop" | "none" } {
  return executePainlessScript(source, {
    context: "update",
    document: options.document,
    ...(options.params === undefined ? {} : { params: options.params }),
    updateMetadata: {
      index: options.index,
      id: options.id,
      version: options.version,
      ...(options.routing === undefined ? {} : { routing: options.routing }),
      ...(options.now === undefined ? {} : { now: options.now }),
    },
  }) as { source: Record<string, unknown>; op: "index" | "delete" | "noop" | "none" };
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
