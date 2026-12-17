import { createHash } from "node:crypto";
import { badRequest } from "./errors.js";
import { compileSafeRegex } from "./safe-regex.js";
import type { PrometheusHistogramValue, PrometheusSelector } from "./prometheus.js";
import { prometheusSelectorMatches } from "./prometheus.js";

export interface PromQLPoint {
  labels: Record<string, string>;
  timestamp: number;
  value: number;
  histogram?: PrometheusHistogramValue;
  resetHint?: number;
}

export interface PromQLVectorSample extends PromQLPoint {}

export interface PromQLMatrixSeries {
  labels: Record<string, string>;
  samples: PromQLPoint[];
  rangeStart?: number;
  rangeEnd?: number;
}

export interface PromQLQueryRange {
  start: number;
  end: number;
  stepMs: number;
}

export type PromQLValue =
  | { type: "scalar"; value: number }
  | { type: "string"; value: string }
  | { type: "vector"; samples: PromQLVectorSample[] }
  | { type: "matrix"; series: PromQLMatrixSeries[] };

type Token = { kind: "identifier" | "number" | "duration" | "string" | "operator" | "punctuation"; value: string; start: number; end: number };
type Matching = { labels: string[]; on: boolean; group?: "left" | "right"; include: string[] };
type Expr =
  | { kind: "number"; value: number }
  | { kind: "string"; value: string }
  | { kind: "selector"; selector: PrometheusSelector; rangeMs?: number; offsetMs: number; atMs?: number }
  | { kind: "unary"; operator: "+" | "-"; expression: Expr }
  | { kind: "binary"; operator: string; left: Expr; right: Expr; bool: boolean; matching?: Matching }
  | { kind: "call"; name: string; args: Expr[] }
  | { kind: "aggregate"; name: string; expression: Expr; parameter?: Expr; grouping?: { labels: string[]; without: boolean } };

const unsupportedPromQLFunctions = new Set(["absent", "histogram_stddev", "histogram_stdvar", "predict_linear", "resets"]);
const unsupportedPromQLAggregations = new Set(["count_values", "group"]);

export class PromQLSyntaxError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "PromQLSyntaxError";
  }
}

export class PromQLExecutionError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "PromQLExecutionError";
  }
}

export class PromQLTimeoutError extends Error {
  constructor(message = "query timed out") {
    super(message);
    this.name = "PromQLTimeoutError";
  }
}

const identifierPattern = /[a-zA-Z_:][a-zA-Z0-9_:]*/y;
const durationPattern = /(?:\d+(?:\.\d+)?(?:ms|[ywdhms]))+/iy;

function syntax(message: string): never {
  throw new PromQLSyntaxError(message);
}

function tokenize(input: string): Token[] {
  const tokens: Token[] = [];
  let offset = 0;
  while (offset < input.length) {
    const character = input[offset]!;
    if (/\s/.test(character)) {
      offset += 1;
      continue;
    }
    if (character === '"' || character === "'" || character === "`") {
      const start = offset;
      const quote = character;
      offset += 1;
      let escaped = false;
      while (offset < input.length) {
        const current = input[offset++]!;
        if (quote === "`" && current === "`") break;
        if (quote !== "`" && escaped) escaped = false;
        else if (quote !== "`" && current === "\\") escaped = true;
        else if (quote !== "`" && current === quote) break;
      }
      if (input[offset - 1] !== quote) syntax("unterminated string literal");
      const raw = input.slice(start, offset);
      let value: string;
      if (quote === "`") value = raw.slice(1, -1);
      else {
        try {
          value = JSON.parse(quote === '"' ? raw : `"${raw.slice(1, -1).replace(/\\'/g, "'").replace(/"/g, '\\"')}"`) as string;
        } catch {
          syntax("invalid escape in string literal");
        }
      }
      tokens.push({ kind: "string", value, start, end: offset });
      continue;
    }
    durationPattern.lastIndex = offset;
    const duration = durationPattern.exec(input);
    if (duration?.index === offset && !/[a-zA-Z0-9_]/.test(input[durationPattern.lastIndex] ?? "")) {
      tokens.push({ kind: "duration", value: duration[0], start: offset, end: durationPattern.lastIndex });
      offset = durationPattern.lastIndex;
      continue;
    }
    if (/[0-9.]/.test(character)) {
      const match = /(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?/.exec(input.slice(offset));
      if (!match || match.index !== 0) syntax(`unexpected character [${character}]`);
      tokens.push({ kind: "number", value: match[0], start: offset, end: offset + match[0].length });
      offset += match[0].length;
      continue;
    }
    identifierPattern.lastIndex = offset;
    const identifier = identifierPattern.exec(input);
    if (identifier?.index === offset) {
      tokens.push({ kind: "identifier", value: identifier[0], start: offset, end: identifierPattern.lastIndex });
      offset = identifierPattern.lastIndex;
      continue;
    }
    const operator = ["==", "!=", ">=", "<=", "=~", "!~", "=", ">", "<", "+", "-", "*", "/", "%", "^"].find((value) => input.startsWith(value, offset));
    if (operator) {
      tokens.push({ kind: "operator", value: operator, start: offset, end: offset + operator.length });
      offset += operator.length;
      continue;
    }
    if ("{}(),[]:@".includes(character)) {
      tokens.push({ kind: "punctuation", value: character, start: offset, end: offset + 1 });
      offset += 1;
      continue;
    }
    syntax(`unexpected character [${character}]`);
  }
  return tokens;
}

export function parsePromQLDuration(value: string): number {
  if (value.length === 0) throw badRequest("Prometheus duration must not be empty");
  let offset = 0;
  let milliseconds = 0;
  const units: Record<string, number> = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000, w: 604_800_000, y: 31_536_000_000 };
  const matcher = /(\d+(?:\.\d+)?)(ms|[ywdhms])/iy;
  while (offset < value.length) {
    matcher.lastIndex = offset;
    const part = matcher.exec(value);
    if (!part || part.index !== offset) throw badRequest(`invalid Prometheus duration [${value}]`);
    milliseconds += Number(part[1]) * units[part[2]!.toLowerCase()]!;
    offset = matcher.lastIndex;
  }
  if (milliseconds < 0 || !Number.isFinite(milliseconds)) throw badRequest(`invalid Prometheus duration [${value}]`);
  return milliseconds;
}

class Parser {
  #tokens: Token[];
  #index = 0;

  constructor(input: string) {
    this.#tokens = tokenize(input);
  }

  #peek(value?: string): Token | undefined {
    const token = this.#tokens[this.#index];
    return value === undefined || token?.value === value ? token : undefined;
  }

  #take(value?: string): Token {
    const token = this.#peek(value);
    if (!token) syntax(value === undefined ? "unexpected end of PromQL expression" : `expected [${value}]`);
    this.#index += 1;
    return token;
  }

  #identifier(value?: string): boolean {
    return this.#peek(value)?.kind === "identifier";
  }

  #readLabelList(): string[] {
    this.#take("(");
    const labels: string[] = [];
    while (!this.#peek(")")) {
      const label = this.#take();
      if (label.kind !== "identifier") syntax("expected a label name");
      labels.push(label.value);
      if (!this.#peek(")")) this.#take(",");
    }
    this.#take(")");
    return labels;
  }

  #grouping(): { labels: string[]; without: boolean } | undefined {
    if (this.#identifier("by") || this.#identifier("without")) {
      const without = this.#take().value === "without";
      return { labels: this.#readLabelList(), without };
    }
    return undefined;
  }

  #primary(): Expr {
    const token = this.#peek();
    if (!token) syntax("expected an expression");
    if (token.value === "+" || token.value === "-") {
      const operator = this.#take().value as "+" | "-";
      return { kind: "unary", operator, expression: this.#expression(6) };
    }
    if (token.value === "(") {
      this.#take("(");
      const expression = this.#expression();
      this.#take(")");
      if (this.#peek("[")) syntax("PromQL subqueries are not supported by this server");
      return expression;
    }
    if (token.kind === "number") {
      this.#take();
      const value = Number(token.value);
      if (!Number.isFinite(value)) syntax(`invalid number [${token.value}]`);
      return { kind: "number", value };
    }
    if (token.kind === "string") {
      this.#take();
      return { kind: "string", value: token.value };
    }
    if (token.value === "{") return this.#selector(undefined);
    if (token.kind !== "identifier") syntax(`unexpected token [${token.value}]`);

    const name = this.#take().value;
    if (name === "Inf" || name === "Infinity") return { kind: "number", value: Number.POSITIVE_INFINITY };
    if (name === "NaN") return { kind: "number", value: Number.NaN };
    const isAggregation = ["sum", "avg", "count", "min", "max", "stddev", "stdvar", "topk", "bottomk", "limitk", "limit_ratio", "count_values", "quantile", "group"].includes(name);
    if (isAggregation) {
      const groupingBefore = this.#grouping();
      this.#take("(");
      const args: Expr[] = [];
      while (!this.#peek(")")) {
        args.push(this.#expression());
        if (!this.#peek(")")) this.#take(",");
      }
      this.#take(")");
      const grouping = groupingBefore ?? this.#grouping();
      const needsParameter = ["topk", "bottomk", "limitk", "limit_ratio", "count_values", "quantile"].includes(name);
      if (args.length !== (needsParameter ? 2 : 1)) syntax(`aggregation [${name}] has an invalid number of arguments`);
      if (["topk", "bottomk", "limitk", "limit_ratio", "quantile"].includes(name) && !isNumericPromQLLiteral(args[0]!)) {
        syntax(`aggregation [${name}] requires a numeric literal parameter in Elasticsearch`);
      }
      if (["topk", "bottomk", "limitk", "limit_ratio", "count_values", "quantile"].includes(name) && !grouping && (this.#identifier("by") || this.#identifier("without"))) {
        syntax(`invalid grouping clause for aggregation [${name}]`);
      }
      if (["topk", "bottomk", "limitk", "limit_ratio"].includes(name) && grouping?.without) {
        syntax(`aggregation [${name}] does not support a without grouping clause`);
      }
      return {
        kind: "aggregate",
        name,
        ...(needsParameter ? { parameter: args[0] } : {}),
        expression: args[needsParameter ? 1 : 0]!,
        ...(grouping ? { grouping } : {}),
      };
    }
    if (this.#peek("(")) {
      this.#take("(");
      const args: Expr[] = [];
      while (!this.#peek(")")) {
        args.push(this.#expression());
        if (!this.#peek(")")) this.#take(",");
      }
      this.#take(")");
      return { kind: "call", name, args };
    }
    return this.#selector(name);
  }

  #selector(metric: string | undefined): Expr {
    const matchers: PrometheusSelector["matchers"] = [];
    let selectedMetric = metric;
    if (this.#peek("{")) {
      this.#take("{");
      while (!this.#peek("}")) {
        if (this.#peek()?.kind === "string") {
          if (selectedMetric !== undefined || matchers.length > 0) syntax("a quoted metric name must be the first item in a selector");
          selectedMetric = this.#take().value;
          if (!this.#peek("}")) this.#take(",");
          continue;
        }
        const label = this.#take();
        if (label.kind !== "identifier") syntax("expected a label name in selector");
        const operator = this.#take();
        if (operator.kind !== "operator" || !["=", "!=", "=~", "!~"].includes(operator.value)) syntax("expected a label matcher operator");
        const value = this.#take();
        if (value.kind !== "string") syntax("expected a quoted label matcher value");
        if ((operator.value === "=~" || operator.value === "!~")) {
          try {
            compileSafeRegex(`^(?:${value.value})$`);
          } catch {
            syntax(`invalid regular expression [${value.value}]`);
          }
        }
        matchers.push({ name: label.value, operator: operator.value as PrometheusSelector["matchers"][number]["operator"], value: value.value });
        if (!this.#peek("}")) this.#take(",");
      }
      this.#take("}");
    }
    if (selectedMetric === undefined && matchers.length === 0) syntax("a PromQL selector must include a metric name or label matcher");
    const selector: PrometheusSelector = { ...(selectedMetric === undefined ? {} : { metric: selectedMetric }), matchers };
    let rangeMs: number | undefined;
    let offsetMs = 0;
    let atMs: number | undefined;
    let hasOffset = false;
    let hasAt = false;
    let changed = true;
    while (changed) {
      changed = false;
      if (this.#peek("[")) {
        this.#take("[");
        const duration = this.#take();
        if (duration.kind !== "duration") syntax("a range selector requires a duration");
        rangeMs = parsePromQLDuration(duration.value);
        if (rangeMs === 0) syntax("range selectors require a positive duration");
        this.#take("]");
        changed = true;
      }
      if (this.#identifier("offset")) {
        if (hasOffset) syntax("a selector can include only one offset modifier");
        this.#take("offset");
        let sign = 1;
        if (this.#peek("+") || this.#peek("-")) sign = this.#take().value === "-" ? -1 : 1;
        const duration = this.#take();
        if (duration.kind !== "duration") syntax("offset requires a duration");
        offsetMs = sign * parsePromQLDuration(duration.value);
        hasOffset = true;
        changed = true;
      }
      if (this.#peek("@")) {
        if (hasAt) syntax("a selector can include only one @ modifier");
        this.#take("@");
        let sign = 1;
        if (this.#peek("+") || this.#peek("-")) sign = this.#take().value === "-" ? -1 : 1;
        const timestamp = this.#take();
        if (timestamp.kind !== "number") syntax("@ modifier requires a Unix timestamp");
        atMs = sign * Number(timestamp.value) * 1000;
        if (!Number.isFinite(atMs)) syntax("invalid @ timestamp");
        hasAt = true;
        changed = true;
      }
    }
    return { kind: "selector", selector, ...(rangeMs === undefined ? {} : { rangeMs }), offsetMs, ...(atMs === undefined ? {} : { atMs }) };
  }

  #expression(minimumPrecedence = 0): Expr {
    let left = this.#primary();
    const precedence: Record<string, number> = { or: 1, unless: 1, and: 2, "==": 3, "!=": 3, ">": 3, "<": 3, ">=": 3, "<=": 3, "+": 4, "-": 4, "*": 5, "/": 5, "%": 5, atan2: 5, "^": 6 };
    while (true) {
      const token = this.#peek();
      if (!token) break;
      const operator = token.kind === "identifier" ? token.value : token.kind === "operator" ? token.value : "";
      const level = precedence[operator];
      if (level === undefined || level < minimumPrecedence) break;
      this.#take();
      let bool = false;
      let matching: Matching | undefined;
      if (["==", "!=", ">", "<", ">=", "<="].includes(operator) && this.#identifier("bool")) {
        this.#take("bool");
        bool = true;
      }
      if (this.#identifier("on") || this.#identifier("ignoring")) {
        const on = this.#take().value === "on";
        matching = { on, labels: this.#readLabelList(), include: [] };
      }
      if (this.#identifier("group_left") || this.#identifier("group_right")) {
        const group = this.#take().value === "group_left" ? "left" : "right";
        const include = this.#peek("(") ? this.#readLabelList() : [];
        matching = { ...(matching ?? { on: false, labels: [], include: [] }), group, include };
      }
      if (["and", "or", "unless"].includes(operator) && (bool || matching?.group)) syntax("set operators do not support bool or grouping modifiers");
      const nextMinimum = operator === "^" ? level : level + 1;
      const right = this.#expression(nextMinimum);
      left = { kind: "binary", operator, left, right, bool, ...(matching ? { matching } : {}) };
    }
    return left;
  }

  parse(): Expr {
    const expression = this.#expression();
    if (this.#peek()) syntax(`unexpected token [${this.#peek()!.value}]`);
    return expression;
  }
}

const matrixFunctions = new Set([
  "absent_over_time", "avg_over_time", "changes", "count_over_time", "delta", "deriv", "double_exponential_smoothing",
  "first_over_time", "holt_winters", "idelta", "increase", "irate", "last_over_time", "mad_over_time", "max_over_time",
  "min_over_time", "predict_linear", "present_over_time", "quantile_over_time", "rate", "resets", "stddev_over_time",
  "stdvar_over_time", "sum_over_time",
]);

function addImplicitRange(expression: Expr, rangeMs: number): Expr {
  const withRange = (node: Expr): Expr => {
    switch (node.kind) {
      case "selector": return { ...node, rangeMs: node.rangeMs ?? rangeMs };
      case "unary": return { ...node, expression: withRange(node.expression) };
      case "binary": return { ...node, left: withRange(node.left), right: withRange(node.right) };
      case "call": return { ...node, args: node.args.map(withRange) };
      case "aggregate": return { ...node, expression: withRange(node.expression) };
      case "number":
      case "string": return node;
    }
  };
  switch (expression.kind) {
    case "call": {
      const matrixArgument = matrixFunctions.has(expression.name)
        ? expression.name === "quantile_over_time" ? 1 : 0
        : -1;
      return {
        ...expression,
        args: expression.args.map((argument, position) => position === matrixArgument
          ? withRange(argument)
          : addImplicitRange(argument, rangeMs)),
      };
    }
    case "unary": return { ...expression, expression: addImplicitRange(expression.expression, rangeMs) };
    case "binary": return {
      ...expression,
      left: addImplicitRange(expression.left, rangeMs),
      right: addImplicitRange(expression.right, rangeMs),
    };
    case "aggregate": return { ...expression, expression: addImplicitRange(expression.expression, rangeMs) };
    case "selector":
    case "number":
    case "string": return expression;
  }
}

export function parsePromQL(input: string, implicitRangeMs?: number, maxOrOperands = 8): unknown {
  if (typeof input !== "string" || input.trim().length === 0) throw badRequest("Prometheus parameter [query] must be a non-empty PromQL expression");
  if (!Number.isSafeInteger(maxOrOperands) || maxOrOperands < 1) throw badRequest("PromQL maximum or-branch count must be a positive integer");
  const expression = new Parser(input).parse();
  validateElasticsearchPromQL(expression, maxOrOperands);
  if (implicitRangeMs === undefined) return expression;
  if (!Number.isFinite(implicitRangeMs) || implicitRangeMs <= 0) throw badRequest("Prometheus implicit range must be a positive duration");
  return addImplicitRange(expression, implicitRangeMs);
}

function visitPromQL(expression: Expr, visitor: (node: Expr) => void): void {
  visitor(expression);
  switch (expression.kind) {
    case "unary": visitPromQL(expression.expression, visitor); return;
    case "binary": visitPromQL(expression.left, visitor); visitPromQL(expression.right, visitor); return;
    case "call": expression.args.forEach((argument) => visitPromQL(argument, visitor)); return;
    case "aggregate":
      if (expression.parameter) visitPromQL(expression.parameter, visitor);
      visitPromQL(expression.expression, visitor);
      return;
    case "number":
    case "string":
    case "selector": return;
  }
}

const promQLSelectorOffsetCache = new WeakMap<Expr, Set<number>>();

function promQLSelectorOffsets(expression: Expr): Set<number> {
  const cached = promQLSelectorOffsetCache.get(expression);
  if (cached) return cached;
  const offsets = new Set<number>();
  const merge = (child: Expr): void => {
    for (const offset of promQLSelectorOffsets(child)) offsets.add(offset);
  };
  switch (expression.kind) {
    case "selector": offsets.add(expression.offsetMs); break;
    case "unary": merge(expression.expression); break;
    case "binary": merge(expression.left); merge(expression.right); break;
    case "call": expression.args.forEach(merge); break;
    case "aggregate":
      if (expression.parameter) merge(expression.parameter);
      merge(expression.expression);
      break;
    case "number":
    case "string": break;
  }
  promQLSelectorOffsetCache.set(expression, offsets);
  return offsets;
}

const promQLMetricNameCache = new WeakMap<Expr, Set<string>>();

function promQLMetricNames(expression: Expr): Set<string> {
  const cached = promQLMetricNameCache.get(expression);
  if (cached) return cached;
  const names = new Set<string>();
  const merge = (child: Expr): void => {
    for (const name of promQLMetricNames(child)) names.add(name);
  };
  switch (expression.kind) {
    case "selector": {
      const metric = expression.selector.metric
        ?? expression.selector.matchers.find((matcher) => matcher.name === "__name__" && matcher.operator === "=")?.value;
      if (metric !== undefined) names.add(metric);
      break;
    }
    case "unary": merge(expression.expression); break;
    case "binary": merge(expression.left); merge(expression.right); break;
    case "call": expression.args.forEach(merge); break;
    case "aggregate":
      if (expression.parameter) merge(expression.parameter);
      merge(expression.expression);
      break;
    case "number":
    case "string": break;
  }
  promQLMetricNameCache.set(expression, names);
  return names;
}

function hasPromQLAggregation(expression: Expr): boolean {
  let found = false;
  visitPromQL(expression, (node) => { if (node.kind === "aggregate") found = true; });
  return found;
}

function hasNestedPromQLAggregation(expression: Expr, aggregationDepth = 0): boolean {
  if (expression.kind === "aggregate") {
    if (aggregationDepth > 0) return true;
    return hasNestedPromQLAggregation(expression.expression, aggregationDepth + 1);
  }
  if (expression.kind === "unary") return hasNestedPromQLAggregation(expression.expression, aggregationDepth);
  if (expression.kind === "binary") {
    return hasNestedPromQLAggregation(expression.left, aggregationDepth)
      || hasNestedPromQLAggregation(expression.right, aggregationDepth);
  }
  if (expression.kind === "call") return expression.args.some((argument) => hasNestedPromQLAggregation(argument, aggregationDepth));
  return false;
}

function hasNestedPromQLWithoutAggregation(expression: Expr, insideWithoutAggregation = false): boolean {
  if (expression.kind === "aggregate") {
    if (insideWithoutAggregation && expression.grouping?.without) return true;
    return hasNestedPromQLWithoutAggregation(
      expression.expression,
      insideWithoutAggregation || Boolean(expression.grouping?.without),
    );
  }
  if (expression.kind === "unary") return hasNestedPromQLWithoutAggregation(expression.expression, insideWithoutAggregation);
  if (expression.kind === "binary") {
    return hasNestedPromQLWithoutAggregation(expression.left, insideWithoutAggregation)
      || hasNestedPromQLWithoutAggregation(expression.right, insideWithoutAggregation);
  }
  if (expression.kind === "call") return expression.args.some((argument) => hasNestedPromQLWithoutAggregation(argument, insideWithoutAggregation));
  return false;
}

function hasPromQLSelector(expression: Expr): boolean {
  let found = false;
  visitPromQL(expression, (node) => { if (node.kind === "selector") found = true; });
  return found;
}

function isPromQLAggregationOperand(expression: Expr): expression is Extract<Expr, { kind: "aggregate" }> {
  return expression.kind === "aggregate" && !expression.grouping?.without;
}

function promQLAggregationGrouping(expression: Extract<Expr, { kind: "aggregate" }>): string {
  if (!expression.grouping) return "all";
  if (expression.grouping.without) return "without";
  return `by:${[...expression.grouping.labels].sort().join("\u0000")}`;
}

function validateTopLevelOr(expression: Extract<Expr, { kind: "binary" }>, maxOrOperands: number): void {
  const visitBranch = (branch: Expr): number => {
    if (branch.kind === "binary" && branch.operator === "or") {
      if (branch.matching) syntax("the PromQL or operator does not support on or ignoring modifiers in Elasticsearch");
      return visitBranch(branch.left) + visitBranch(branch.right);
    }
    validateElasticsearchPromQLNode(branch, false, false);
    return 1;
  };
  if (expression.matching) syntax("the PromQL or operator does not support on or ignoring modifiers in Elasticsearch");
  const operandCount = visitBranch(expression.left) + visitBranch(expression.right);
  if (operandCount > maxOrOperands) syntax(`the PromQL or operator supports at most [${maxOrOperands}] operands in Elasticsearch`);
}

function validateElasticsearchPromQLNode(expression: Expr, topLevel: boolean, withinByAggregation: boolean): void {
  switch (expression.kind) {
    case "selector": {
      if (expression.atMs !== undefined) syntax("the PromQL @ modifier is not supported by Elasticsearch");
      const nameMatchers = expression.selector.matchers.filter((matcher) => matcher.name === "__name__");
      if (nameMatchers.some((matcher) => matcher.operator !== "=")) {
        syntax("PromQL regex and negative matchers on [__name__] are not supported by Elasticsearch");
      }
      if (expression.selector.metric === undefined && !nameMatchers.some((matcher) => matcher.operator === "=")) {
        syntax("PromQL selectors must include a metric name in Elasticsearch");
      }
      return;
    }
    case "number":
    case "string": return;
    case "unary":
      validateElasticsearchPromQLNode(expression.expression, false, withinByAggregation);
      return;
    case "binary": {
      if (expression.operator === "and" || expression.operator === "unless") {
        syntax(`the PromQL [${expression.operator}] operator is not supported by Elasticsearch`);
      }
      if (expression.operator === "atan2") syntax("the PromQL atan2 binary operator is not supported by Elasticsearch");
      if (expression.operator === "or") {
        syntax("the PromQL or operator is supported only at the top level in Elasticsearch");
      }
      if (isComparison(expression.operator) && !topLevel && !expression.matching) {
        syntax("PromQL comparisons inside another expression require on or ignoring modifiers in Elasticsearch");
      }
      if ([expression.left, expression.right].some((operand) => operand.kind === "aggregate" && operand.grouping?.without)) {
        syntax("PromQL aggregations with without grouping are not supported as binary operands in Elasticsearch");
      }
      if (hasNestedPromQLAggregation(expression.left) && hasPromQLSelector(expression.right)
        || hasNestedPromQLAggregation(expression.right) && hasPromQLSelector(expression.left)) {
        syntax("a nested PromQL aggregation cannot be combined with another metric in Elasticsearch");
      }
      const leftOffsets = promQLSelectorOffsets(expression.left);
      const rightOffsets = promQLSelectorOffsets(expression.right);
      if (leftOffsets.size > 0 && rightOffsets.size > 0
        && (leftOffsets.size !== rightOffsets.size || [...leftOffsets].some((offset) => !rightOffsets.has(offset)))) {
        syntax("PromQL binary operands must use the same selector offset in Elasticsearch");
      }
      validateElasticsearchPromQLNode(expression.left, false, withinByAggregation);
      validateElasticsearchPromQLNode(expression.right, false, withinByAggregation);
      return;
    }
    case "call": {
      if (["sort", "sort_desc", "sort_by_label", "sort_by_label_desc"].includes(expression.name) && !topLevel) {
        syntax(`PromQL function [${expression.name}] is supported only at the top level in Elasticsearch`);
      }
      if (["label_replace", "label_join"].includes(expression.name)) {
        if (!withinByAggregation) syntax(`PromQL function [${expression.name}] must be wrapped in a by aggregation in Elasticsearch`);
        if (expression.args[0] && hasPromQLAggregation(expression.args[0])) {
          syntax(`PromQL function [${expression.name}] cannot take an aggregation as its input in Elasticsearch`);
        }
      }
      expression.args.forEach((argument) => validateElasticsearchPromQLNode(argument, false, withinByAggregation));
      return;
    }
    case "aggregate": {
      if (["topk", "bottomk", "limitk", "limit_ratio"].includes(expression.name) && expression.grouping?.without) {
        syntax(`aggregation [${expression.name}] does not support a without grouping clause`);
      }
      if (expression.grouping?.without && hasNestedPromQLWithoutAggregation(expression.expression, true)) {
        syntax("nested PromQL without aggregations are not supported by Elasticsearch");
      }
      const groupedBy = Boolean(expression.grouping && !expression.grouping.without);
      if (expression.parameter) validateElasticsearchPromQLNode(expression.parameter, false, withinByAggregation);
      validateElasticsearchPromQLNode(expression.expression, false, withinByAggregation || groupedBy);
      return;
    }
  }
}

function validateElasticsearchPromQL(expression: Expr, maxOrOperands: number): void {
  if (expression.kind === "binary" && expression.operator === "or") {
    validateTopLevelOr(expression, maxOrOperands);
    return;
  }
  validateElasticsearchPromQLNode(expression, true, false);
}

function sortedLabels(labels: Record<string, string>): Record<string, string> {
  return Object.fromEntries(Object.entries(labels).sort(([left], [right]) => left.localeCompare(right)));
}

function identity(labels: Record<string, string>, omitMetricName = false): string {
  return JSON.stringify(Object.fromEntries(Object.entries(labels)
    .filter(([name]) => !omitMetricName || name !== "__name__")
    .sort(([left], [right]) => left.localeCompare(right))));
}

function groupLabels(labels: Record<string, string>, grouping?: { labels: string[]; without: boolean }): Record<string, string> {
  if (!grouping) return {};
  if (grouping.without) {
    return Object.fromEntries(Object.entries(labels).filter(([name]) => name !== "__name__" && !grouping.labels.includes(name)));
  }
  return Object.fromEntries(grouping.labels.flatMap((name) => labels[name] === undefined ? [] : [[name, labels[name]!]]));
}

function matcherKey(labels: Record<string, string>, matching?: Matching): string {
  if (!matching) return identity(labels, true);
  if (matching.on) return JSON.stringify(Object.fromEntries(matching.labels.flatMap((name) => labels[name] === undefined ? [] : [[name, labels[name]!]])));
  return JSON.stringify(Object.fromEntries(Object.entries(labels)
    .filter(([name]) => name !== "__name__" && !matching.labels.includes(name))
    .sort(([left], [right]) => left.localeCompare(right))));
}

function sampleAt(points: PromQLPoint[], timestamp: number, lookbackMs: number): PromQLPoint | undefined {
  let low = 0;
  let high = points.length;
  while (low < high) {
    const middle = low + high >>> 1;
    if (points[middle]!.timestamp <= timestamp) low = middle + 1;
    else high = middle;
  }
  const found = points[low - 1];
  return found && found.timestamp > timestamp - lookbackMs ? found : undefined;
}

function rangeSamples(points: PromQLPoint[], start: number, end: number): PromQLPoint[] {
  let low = 0;
  let high = points.length;
  while (low < high) {
    const middle = low + high >>> 1;
    if (points[middle]!.timestamp <= start) low = middle + 1;
    else high = middle;
  }
  const first = low;
  high = points.length;
  while (low < high) {
    const middle = low + high >>> 1;
    if (points[middle]!.timestamp <= end) low = middle + 1;
    else high = middle;
  }
  return points.slice(first, low);
}

interface EvaluationContext {
  series: Array<{ labels: Record<string, string>; points: PromQLPoint[] }>;
  selectorCache: WeakMap<PrometheusSelector, Array<{ labels: Record<string, string>; points: PromQLPoint[] }>>;
}

const evaluationContexts = new WeakMap<PromQLPoint[], EvaluationContext>();

function matchingSeries(
  context: EvaluationContext,
  selector: PrometheusSelector,
  checkDeadline?: () => void,
): Array<{ labels: Record<string, string>; points: PromQLPoint[] }> {
  const cached = context.selectorCache.get(selector);
  if (cached) return cached;
  const matched = [] as Array<{ labels: Record<string, string>; points: PromQLPoint[] }>;
  for (const series of context.series) {
    checkDeadline?.();
    if (prometheusSelectorMatches(series.labels, selector)) matched.push(series);
  }
  context.selectorCache.set(selector, matched);
  return matched;
}

function numeric(value: PromQLValue, context: string): number {
  if (value.type !== "scalar") throw new PromQLExecutionError(`${context} requires a scalar argument`);
  return value.value;
}

function vector(value: PromQLValue, context: string): PromQLVectorSample[] {
  if (value.type !== "vector") throw new PromQLExecutionError(`${context} requires an instant vector argument`);
  return value.samples;
}

function matrix(value: PromQLValue, context: string): PromQLMatrixSeries[] {
  if (value.type !== "matrix") throw new PromQLExecutionError(`${context} requires a range vector argument`);
  return value.series;
}

function quantile(q: number, values: number[]): number {
  if (Number.isNaN(q) || values.length === 0) return Number.NaN;
  if (q < 0) return Number.NEGATIVE_INFINITY;
  if (q > 1) return Number.POSITIVE_INFINITY;
  const sorted = values.slice().sort((left, right) => {
    if (Number.isNaN(left)) return Number.isNaN(right) ? 0 : -1;
    if (Number.isNaN(right)) return 1;
    return left < right ? -1 : left > right ? 1 : 0;
  });
  const rank = q * (sorted.length - 1);
  const lower = Math.floor(rank);
  const upper = Math.ceil(rank);
  const weight = rank - lower;
  if (weight === 0) return sorted[lower]!;
  const lowerValue = sorted[lower]!;
  const upperValue = sorted[upper]!;
  if (lowerValue === upperValue && Object.is(lowerValue, upperValue)) return lowerValue;
  return lowerValue * (1 - weight) + upperValue * weight;
}

function compareRankedPromQLSamples(
  left: PromQLVectorSample,
  right: PromQLVectorSample,
  direction: "top" | "bottom",
): number {
  const leftIsNaN = Number.isNaN(left.value);
  const rightIsNaN = Number.isNaN(right.value);
  if (leftIsNaN || rightIsNaN) return leftIsNaN === rightIsNaN ? 0 : leftIsNaN ? 1 : -1;
  if (left.value === right.value) return 0;
  return direction === "top"
    ? left.value > right.value ? -1 : 1
    : left.value < right.value ? -1 : 1;
}

function regression(samples: PromQLPoint[], timestamp: number): { slope: number; intercept: number } {
  if (samples.length < 2) return { slope: Number.NaN, intercept: Number.NaN };
  const origin = samples[0]!.timestamp;
  const xs = samples.map((sample) => (sample.timestamp - origin) / 1000);
  const ys = samples.map((sample) => sample.value);
  const meanX = xs.reduce((sum, value) => sum + value, 0) / xs.length;
  const meanY = ys.reduce((sum, value) => sum + value, 0) / ys.length;
  const denominator = xs.reduce((sum, value) => sum + (value - meanX) ** 2, 0);
  const slope = denominator === 0 ? Number.NaN : xs.reduce((sum, value, index) => sum + (value - meanX) * (ys[index]! - meanY), 0) / denominator;
  return { slope, intercept: meanY - slope * meanX - slope * ((timestamp - origin) / 1000 - meanX) };
}

function binaryScalar(operator: string, left: number, right: number): number {
  switch (operator) {
    case "+": return left + right;
    case "-": return left - right;
    case "*": return left * right;
    case "/": return left / right;
    case "%": return left % right;
    case "^": return left ** right;
    case "atan2": return Math.atan2(left, right);
    case "==": return left === right ? 1 : 0;
    case "!=": return left !== right ? 1 : 0;
    case ">": return left > right ? 1 : 0;
    case "<": return left < right ? 1 : 0;
    case ">=": return left >= right ? 1 : 0;
    case "<=": return left <= right ? 1 : 0;
    default: throw new PromQLExecutionError(`unsupported binary operator [${operator}]`);
  }
}

function isComparison(operator: string): boolean {
  return ["==", "!=", ">", "<", ">=", "<="].includes(operator);
}

function isNumericPromQLLiteral(expression: Expr): boolean {
  return expression.kind === "number"
    || expression.kind === "unary" && isNumericPromQLLiteral(expression.expression);
}

function samePromQLSet(left: Set<string>, right: Set<string>): boolean {
  return left.size === right.size && [...left].every((value) => right.has(value));
}

function validateElasticsearchVectorBinary(
  expression: Extract<Expr, { kind: "binary" }>,
  left: PromQLValue,
  right: PromQLValue,
): void {
  const { operator, matching } = expression;
  if (operator === "or" || operator === "and" || operator === "unless") return;
  const leftIsVector = left.type === "vector";
  const rightIsVector = right.type === "vector";
  const hasVectorOperand = leftIsVector || rightIsVector;
  const leftWithout = expression.left.kind === "aggregate" && expression.left.grouping?.without;
  const rightWithout = expression.right.kind === "aggregate" && expression.right.grouping?.without;
  if (hasVectorOperand && (leftWithout || rightWithout)) {
    throw new PromQLExecutionError("aggregations with without grouping are not supported as binary operands");
  }
  if (matching && hasVectorOperand && (!leftIsVector || !rightIsVector)) {
    if (matching.labels.length !== 0 || matching.group) {
      throw new PromQLExecutionError("vector matching modifiers with scalar operands require an empty on() or ignoring() clause");
    }
  }
  if (hasVectorOperand && leftIsVector !== rightIsVector) {
    const scalarOperand = leftIsVector ? expression.right : expression.left;
    if (hasPromQLAggregation(scalarOperand)) {
      throw new PromQLExecutionError("scalar operands derived from aggregations cannot be combined with a vector in Elasticsearch");
    }
  }
  if (["+", "-", "*", "/", "%", "^"].includes(operator)
    && [left, right].some((value) => value.type === "vector" && value.samples.some((sample) => sample.histogram))) {
    throw new PromQLExecutionError("native histogram operands are not supported by PromQL arithmetic in Elasticsearch");
  }
  if (isComparison(operator)) {
    if (left.type === "scalar" && rightIsVector) {
      throw new PromQLExecutionError("scalar comparisons with the scalar on the left are not supported");
    }
    if (leftIsVector && right.type === "scalar" && !isNumericPromQLLiteral(expression.right)) {
      throw new PromQLExecutionError("vector comparisons require a numeric literal as the right operand");
    }
    if (leftIsVector && rightIsVector && !matching) {
      throw new PromQLExecutionError("comparisons between vectors require on() or ignoring() matching");
    }
  }
  if (!leftIsVector || !rightIsVector) return;

  const leftAggregated = isPromQLAggregationOperand(expression.left);
  const rightAggregated = isPromQLAggregationOperand(expression.right);
  if (matching && (!leftAggregated || !rightAggregated)) {
    throw new PromQLExecutionError("vector matching requires both operands to be aggregated with concrete label sets");
  }
  if (matching) {
    const labelManipulation = [expression.left, expression.right].some((operand) =>
      operand.kind === "call" && ["label_replace", "label_join"].includes(operand.name));
    if (labelManipulation) throw new PromQLExecutionError("label_replace and label_join cannot be operands of vector matching");
  }
  if (!matching && leftAggregated !== rightAggregated) {
    throw new PromQLExecutionError("binary operands must be aggregated alike in Elasticsearch");
  }
  const leftMetrics = promQLMetricNames(expression.left);
  const rightMetrics = promQLMetricNames(expression.right);
  const differentMetrics = leftMetrics.size > 0 && rightMetrics.size > 0 && !samePromQLSet(leftMetrics, rightMetrics);
  if (!matching && differentMetrics && (!leftAggregated || !rightAggregated)) {
    throw new PromQLExecutionError("binary operations between different metrics require aggregating both operands");
  }
  if (!matching && isPromQLAggregationOperand(expression.left) && isPromQLAggregationOperand(expression.right)
    && promQLAggregationGrouping(expression.left) !== promQLAggregationGrouping(expression.right)) {
    throw new PromQLExecutionError("binary operands must use the same aggregation grouping in Elasticsearch");
  }
}

function evalBinary(
  expression: Extract<Expr, { kind: "binary" }>,
  left: PromQLValue,
  right: PromQLValue,
  timestamp: number,
  checkDeadline?: () => void,
): PromQLValue {
  checkDeadline?.();
  validateElasticsearchVectorBinary(expression, left, right);
  const { operator, bool, matching } = expression;
  if (operator === "and" || operator === "or" || operator === "unless") {
    const leftSamples = vector(left, operator);
    const rightSamples = vector(right, operator);
    const rightKeys = new Set(rightSamples.map((sample) => matcherKey(sample.labels, matching)));
    const leftKeys = new Set(leftSamples.map((sample) => matcherKey(sample.labels, matching)));
    if (operator === "and") return { type: "vector", samples: leftSamples.filter((sample) => rightKeys.has(matcherKey(sample.labels, matching))) };
    if (operator === "unless") return { type: "vector", samples: leftSamples.filter((sample) => !rightKeys.has(matcherKey(sample.labels, matching))) };
    return { type: "vector", samples: [...leftSamples, ...rightSamples.filter((sample) => !leftKeys.has(matcherKey(sample.labels, matching)))] };
  }
  if (left.type === "scalar" && right.type === "scalar") {
    if (isComparison(operator) && !bool) throw new PromQLExecutionError("scalar comparisons require the bool modifier");
    return { type: "scalar", value: binaryScalar(operator, left.value, right.value) };
  }
  if (left.type === "string" || right.type === "string" || left.type === "matrix" || right.type === "matrix") {
    throw new PromQLExecutionError(`operator [${operator}] does not support the supplied value types`);
  }
  if (left.type === "scalar" || right.type === "scalar") {
    const samples = left.type === "vector" ? left.samples : (right as Extract<PromQLValue, { type: "vector" }>).samples;
    const leftScalar = left.type === "scalar";
    const scalar = leftScalar ? left.value : (right as Extract<PromQLValue, { type: "scalar" }>).value;
    return { type: "vector", samples: samples.flatMap((sample) => {
      const a = leftScalar ? scalar : sample.value;
      const b = leftScalar ? sample.value : scalar;
      const computed = binaryScalar(operator, a, b);
      if (isComparison(operator)) {
        const matches = computed === 1;
        if (!bool && !matches) return [];
        return [{ ...sample, labels: bool ? Object.fromEntries(Object.entries(sample.labels).filter(([name]) => name !== "__name__")) : sample.labels, value: bool ? Number(matches) : sample.value, timestamp }];
      }
      const labels = Object.fromEntries(Object.entries(sample.labels).filter(([name]) => name !== "__name__"));
      return [{ labels, timestamp, value: computed }];
    }) };
  }

  const leftSamples = left.samples;
  const rightSamples = right.samples;
  const rightByKey = new Map<string, PromQLVectorSample[]>();
  const leftCounts = new Map<string, number>();
  for (const sample of leftSamples) {
    checkDeadline?.();
    const key = matcherKey(sample.labels, matching);
    leftCounts.set(key, (leftCounts.get(key) ?? 0) + 1);
  }
  for (const sample of rightSamples) {
    checkDeadline?.();
    const key = matcherKey(sample.labels, matching);
    const entries = rightByKey.get(key) ?? [];
    entries.push(sample);
    rightByKey.set(key, entries);
  }
  if ((!matching?.group && ([...leftCounts.values()].some((count) => count > 1) || [...rightByKey.values()].some((rows) => rows.length > 1)))
    || matching?.group === "left" && [...rightByKey.values()].some((rows) => rows.length > 1)
    || matching?.group === "right" && [...leftCounts.values()].some((count) => count > 1)) {
    throw new PromQLExecutionError("many-to-many matching is not allowed for binary operations");
  }
  const output: PromQLVectorSample[] = [];
  for (const leftSample of leftSamples) {
    checkDeadline?.();
    const matches = rightByKey.get(matcherKey(leftSample.labels, matching)) ?? [];
    if (matches.length > 1 && !matching?.group) throw new PromQLExecutionError("many-to-many matching is not allowed for binary operations");
    for (const rightSample of matches) {
      if (matching?.group && matching.group === "left" && matches.length > 1) throw new PromQLExecutionError("many-to-many matching is not allowed for group_left");
      const leftValue = leftSample.value;
      const rightValue = rightSample.value;
      const result = binaryScalar(operator, leftValue, rightValue);
      if (isComparison(operator)) {
        const matchesComparison = result === 1;
        if (!bool && !matchesComparison) continue;
        const labels = { ...(matching?.group === "right" ? rightSample.labels : leftSample.labels) };
        if (bool || matching?.on) delete labels.__name__;
        if (matching?.group) {
          const extra = matching.group === "left" ? rightSample.labels : leftSample.labels;
          for (const name of matching.include) if (extra[name] !== undefined) labels[name] = extra[name]!;
        }
        output.push({ labels, timestamp, value: bool ? Number(matchesComparison) : leftValue });
      } else {
        const labels = { ...(matching?.group === "right" ? rightSample.labels : leftSample.labels) };
        delete labels.__name__;
        if (matching?.group === "left") for (const name of matching.include) if (rightSample.labels[name] !== undefined) labels[name] = rightSample.labels[name]!;
        if (matching?.group === "right") for (const name of matching.include) if (leftSample.labels[name] !== undefined) labels[name] = leftSample.labels[name]!;
        output.push({ labels, timestamp, value: result });
      }
    }
  }
  return { type: "vector", samples: output };
}

interface ClassicHistogramBucket {
  upperBound: number;
  count: number;
}

interface ClassicHistogramGroup {
  labels: Record<string, string>;
  buckets: ClassicHistogramBucket[];
}

function classicHistogramGroups(samples: PromQLVectorSample[]): ClassicHistogramGroup[] {
  const groups = new Map<string, ClassicHistogramGroup>();
  for (const sample of samples) {
    const rawBound = sample.labels.le;
    if (rawBound === undefined) continue;
    const upperBound = rawBound === "+Inf" || rawBound === "Inf"
      ? Number.POSITIVE_INFINITY
      : rawBound === "-Inf" ? Number.NEGATIVE_INFINITY : Number(rawBound);
    if (Number.isNaN(upperBound)) continue;
    const labels = { ...sample.labels };
    delete labels.le;
    const key = identity(labels);
    const group = groups.get(key) ?? { labels, buckets: [] };
    group.buckets.push({ upperBound, count: sample.value });
    groups.set(key, group);
  }
  return [...groups.values()].map((group) => {
    group.buckets.sort((left, right) => left.upperBound - right.upperBound);
    const coalesced: ClassicHistogramBucket[] = [];
    for (const bucket of group.buckets) {
      const previous = coalesced.at(-1);
      if (previous?.upperBound === bucket.upperBound) previous.count += bucket.count;
      else coalesced.push({ ...bucket });
    }
    let previousCount = 0;
    for (const bucket of coalesced) {
      if (bucket.count < previousCount) bucket.count = previousCount;
      previousCount = bucket.count;
    }
    return { labels: group.labels, buckets: coalesced };
  });
}

function classicHistogramQuantile(quantileValue: number, buckets: ClassicHistogramBucket[]): number {
  if (Number.isNaN(quantileValue) || buckets.length < 2 || buckets.at(-1)!.upperBound !== Number.POSITIVE_INFINITY) return Number.NaN;
  if (quantileValue < 0) return Number.NEGATIVE_INFINITY;
  if (quantileValue > 1) return Number.POSITIVE_INFINITY;
  const observations = buckets.at(-1)!.count;
  if (observations === 0) return Number.NaN;
  const rank = quantileValue * observations;
  let previousBound = buckets[0]!.upperBound > 0 ? 0 : Number.NEGATIVE_INFINITY;
  let previousCount = 0;
  for (let index = 0; index < buckets.length; index += 1) {
    const bucket = buckets[index]!;
    if (bucket.count >= rank) {
      if (index === buckets.length - 1) return buckets[index - 1]!.upperBound;
      if (index === 0 && bucket.upperBound <= 0) return bucket.upperBound;
      const countInBucket = bucket.count - previousCount;
      if (countInBucket <= 0) return previousBound;
      return previousBound + (bucket.upperBound - previousBound) * (rank - previousCount) / countInBucket;
    }
    previousBound = bucket.upperBound;
    previousCount = bucket.count;
  }
  return Number.NaN;
}

function classicHistogramRankAt(value: number, buckets: ClassicHistogramBucket[]): number {
  if (value === Number.NEGATIVE_INFINITY) return 0;
  const observations = buckets.at(-1)!.count;
  if (value === Number.POSITIVE_INFINITY) return observations;
  let previousBound = buckets[0]!.upperBound > 0 ? 0 : Number.NEGATIVE_INFINITY;
  let previousCount = 0;
  for (const bucket of buckets) {
    if (value <= previousBound) return previousCount;
    if (value <= bucket.upperBound) {
      if (previousBound === Number.NEGATIVE_INFINITY) return bucket.count;
      if (bucket.upperBound === Number.POSITIVE_INFINITY) return previousCount;
      const countInBucket = bucket.count - previousCount;
      if (countInBucket <= 0) return previousCount;
      return previousCount + countInBucket * (value - previousBound) / (bucket.upperBound - previousBound);
    }
    previousBound = bucket.upperBound;
    previousCount = bucket.count;
  }
  return observations;
}

function classicHistogramFraction(lower: number, upper: number, buckets: ClassicHistogramBucket[]): number {
  if (Number.isNaN(lower) || Number.isNaN(upper) || buckets.length === 0
    || buckets.at(-1)!.upperBound !== Number.POSITIVE_INFINITY || buckets.at(-1)!.count === 0) return Number.NaN;
  if (lower >= upper) return 0;
  const observations = buckets.at(-1)!.count;
  const lowerRank = classicHistogramRankAt(lower, buckets);
  const upperRank = classicHistogramRankAt(upper, buckets);
  return Math.max(0, Math.min(1, (upperRank - lowerRank) / observations));
}

interface NativeHistogramBucket {
  lower: number;
  upper: number;
  count: number;
  zero?: boolean;
}

function nativeHistogramCount(histogram: PrometheusHistogramValue): number {
  return histogram.zero.count + [...histogram.positive.counts, ...histogram.negative.counts].reduce((total, count) => total + count, 0);
}

function rescaleNativeHistogram(histogram: PrometheusHistogramValue, scale: number): PrometheusHistogramValue | undefined {
  if (histogram.scale < scale) return undefined;
  const factor = 2 ** (histogram.scale - scale);
  const rescaleBuckets = (buckets: PrometheusHistogramValue["positive"]): PrometheusHistogramValue["positive"] => {
    const merged = new Map<number, number>();
    for (let index = 0; index < buckets.indices.length; index += 1) {
      const targetIndex = Math.ceil(buckets.indices[index]! / factor);
      merged.set(targetIndex, (merged.get(targetIndex) ?? 0) + buckets.counts[index]!);
    }
    const indices = [...merged.keys()].sort((left, right) => left - right);
    return { indices, counts: indices.map((index) => merged.get(index)!) };
  };
  return {
    scale,
    zero: { ...histogram.zero },
    positive: rescaleBuckets(histogram.positive),
    negative: rescaleBuckets(histogram.negative),
    sum: histogram.sum,
  };
}

function nativeHistogramBucketBounds(index: number, scale: number): { lower: number; upper: number } {
  const scaleFactor = 2 ** scale;
  return { lower: 2 ** ((index - 1) / scaleFactor), upper: 2 ** (index / scaleFactor) };
}

function alignNativeHistograms(histograms: PrometheusHistogramValue[]): PrometheusHistogramValue[] | undefined {
  if (histograms.length === 0) return undefined;
  const scale = Math.min(...histograms.map((histogram) => histogram.scale));
  const normalized = histograms.map((histogram) => rescaleNativeHistogram(histogram, scale));
  if (normalized.some((histogram) => !histogram)) return undefined;
  const aligned = normalized as PrometheusHistogramValue[];
  let zeroThreshold = Math.max(...aligned.map((histogram) => histogram.zero.threshold));
  let changed = true;
  while (changed) {
    changed = false;
    for (const histogram of aligned) {
      for (const buckets of [histogram.positive, histogram.negative]) {
        for (const index of buckets.indices) {
          const bounds = nativeHistogramBucketBounds(index, scale);
          if (bounds.lower < zeroThreshold && bounds.upper > zeroThreshold) {
            zeroThreshold = bounds.upper;
            changed = true;
          }
        }
      }
    }
  }
  return aligned.map((histogram) => {
    const zeroCount = histogram.zero.count;
    const positiveIndices: number[] = [];
    const positiveCounts: number[] = [];
    const negativeIndices: number[] = [];
    const negativeCounts: number[] = [];
    let mergedZeroCount = zeroCount;
    for (let index = 0; index < histogram.positive.indices.length; index += 1) {
      const bucket = histogram.positive.indices[index]!;
      const count = histogram.positive.counts[index]!;
      if (nativeHistogramBucketBounds(bucket, scale).upper <= zeroThreshold) mergedZeroCount += count;
      else {
        positiveIndices.push(bucket);
        positiveCounts.push(count);
      }
    }
    for (let index = 0; index < histogram.negative.indices.length; index += 1) {
      const bucket = histogram.negative.indices[index]!;
      const count = histogram.negative.counts[index]!;
      if (nativeHistogramBucketBounds(bucket, scale).upper <= zeroThreshold) mergedZeroCount += count;
      else {
        negativeIndices.push(bucket);
        negativeCounts.push(count);
      }
    }
    return {
      ...histogram,
      zero: { threshold: zeroThreshold, count: mergedZeroCount },
      positive: { indices: positiveIndices, counts: positiveCounts },
      negative: { indices: negativeIndices, counts: negativeCounts },
    };
  });
}

function mergeNativeHistograms(histograms: PrometheusHistogramValue[]): PrometheusHistogramValue | undefined {
  const aligned = alignNativeHistograms(histograms);
  if (!aligned) return undefined;
  const scale = aligned[0]!.scale;
  const zeroThreshold = aligned[0]!.zero.threshold;
  const merged: PrometheusHistogramValue = {
    scale,
    zero: { threshold: zeroThreshold, count: 0 },
    positive: { indices: [], counts: [] },
    negative: { indices: [], counts: [] },
    sum: 0,
  };
  const positive = new Map<number, number>();
  const negative = new Map<number, number>();
  for (const histogram of aligned) {
    merged.zero.count += histogram.zero.count;
    merged.sum += histogram.sum;
    for (let index = 0; index < histogram.positive.indices.length; index += 1) {
      const bucket = histogram.positive.indices[index]!;
      positive.set(bucket, (positive.get(bucket) ?? 0) + histogram.positive.counts[index]!);
    }
    for (let index = 0; index < histogram.negative.indices.length; index += 1) {
      const bucket = histogram.negative.indices[index]!;
      negative.set(bucket, (negative.get(bucket) ?? 0) + histogram.negative.counts[index]!);
    }
  }
  const positiveIndices = [...positive.keys()].sort((left, right) => left - right);
  const negativeIndices = [...negative.keys()].sort((left, right) => left - right);
  merged.positive = { indices: positiveIndices, counts: positiveIndices.map((index) => positive.get(index)!) };
  merged.negative = { indices: negativeIndices, counts: negativeIndices.map((index) => negative.get(index)!) };
  return merged;
}

function nativeHistogramIncrease(points: PromQLPoint[]): PrometheusHistogramValue | undefined {
  if (points.length < 2 || points.some((point) => !point.histogram || point.resetHint === 3)) return undefined;
  let total: PrometheusHistogramValue | undefined;
  for (let index = 1; index < points.length; index += 1) {
    const aligned = alignNativeHistograms([points[index - 1]!.histogram!, points[index]!.histogram!]);
    if (!aligned) return undefined;
    const before = aligned[0]!;
    const after = aligned[1]!;
    const scale = before.scale;
    const beforeCount = nativeHistogramCount(before);
    const afterCount = nativeHistogramCount(after);
    const reset = points[index]!.resetHint === 1 || afterCount < beforeCount
      || before.zero.count > after.zero.count
      || before.positive.indices.some((bucket, bucketIndex) => (after.positive.counts[after.positive.indices.indexOf(bucket)] ?? 0) < before.positive.counts[bucketIndex]!)
      || before.negative.indices.some((bucket, bucketIndex) => (after.negative.counts[after.negative.indices.indexOf(bucket)] ?? 0) < before.negative.counts[bucketIndex]!);
    let delta: PrometheusHistogramValue;
    if (reset) {
      delta = after;
    } else {
      const subtractBuckets = (left: PrometheusHistogramValue["positive"], right: PrometheusHistogramValue["positive"]): PrometheusHistogramValue["positive"] => {
        const counts = new Map<number, number>();
        for (let bucket = 0; bucket < right.indices.length; bucket += 1) counts.set(right.indices[bucket]!, -right.counts[bucket]!);
        for (let bucket = 0; bucket < left.indices.length; bucket += 1) counts.set(left.indices[bucket]!, (counts.get(left.indices[bucket]!) ?? 0) + left.counts[bucket]!);
        const indices = [...counts.keys()].filter((bucket) => counts.get(bucket)! > 0).sort((a, b) => a - b);
        return { indices, counts: indices.map((bucket) => counts.get(bucket)!) };
      };
      delta = {
        scale,
        zero: { threshold: after.zero.threshold, count: Math.max(0, after.zero.count - before.zero.count) },
        positive: subtractBuckets(after.positive, before.positive),
        negative: subtractBuckets(after.negative, before.negative),
        sum: after.sum - before.sum,
      };
    }
    total = total ? mergeNativeHistograms([total, delta]) : delta;
    if (!total) return undefined;
  }
  return total;
}

function nativeHistogramBuckets(histogram: PrometheusHistogramValue): NativeHistogramBucket[] {
  const buckets: NativeHistogramBucket[] = [];
  for (let index = 0; index < histogram.negative.indices.length; index += 1) {
    const bucketIndex = histogram.negative.indices[index]!;
    const bounds = nativeHistogramBucketBounds(bucketIndex, histogram.scale);
    buckets.push({ lower: -bounds.upper, upper: -bounds.lower, count: histogram.negative.counts[index]! });
  }
  if (histogram.zero.count > 0) {
    buckets.push({ lower: -histogram.zero.threshold, upper: histogram.zero.threshold, count: histogram.zero.count, zero: true });
  }
  for (let index = 0; index < histogram.positive.indices.length; index += 1) {
    const bucketIndex = histogram.positive.indices[index]!;
    const bounds = nativeHistogramBucketBounds(bucketIndex, histogram.scale);
    buckets.push({ lower: bounds.lower, upper: bounds.upper, count: histogram.positive.counts[index]! });
  }
  buckets.sort((left, right) => left.lower < right.lower ? -1 : left.lower > right.lower ? 1 : left.upper < right.upper ? -1 : left.upper > right.upper ? 1 : 0);
  return buckets.filter((bucket) => bucket.count > 0);
}

function interpolateHistogramBucket(bucket: NativeHistogramBucket, fraction: number): number {
  if (bucket.zero || bucket.lower === bucket.upper) return bucket.lower + (bucket.upper - bucket.lower) * fraction;
  if (bucket.lower > 0) return 2 ** (Math.log2(bucket.lower) + (Math.log2(bucket.upper) - Math.log2(bucket.lower)) * fraction);
  return -(2 ** (Math.log2(-bucket.lower) + (Math.log2(-bucket.upper) - Math.log2(-bucket.lower)) * fraction));
}

function nativeHistogramQuantile(quantileValue: number, histogram: PrometheusHistogramValue): number {
  if (Number.isNaN(quantileValue)) return Number.NaN;
  if (quantileValue < 0) return Number.NEGATIVE_INFINITY;
  if (quantileValue > 1) return Number.POSITIVE_INFINITY;
  const buckets = nativeHistogramBuckets(histogram);
  const count = buckets.reduce((total, bucket) => total + bucket.count, 0);
  if (count === 0) return Number.NaN;
  const rank = quantileValue * count;
  let previousCount = 0;
  for (const bucket of buckets) {
    if (rank <= previousCount + bucket.count) return interpolateHistogramBucket(bucket, Math.max(0, (rank - previousCount) / bucket.count));
    previousCount += bucket.count;
  }
  return Number.NaN;
}

function nativeHistogramRankAt(value: number, histogram: PrometheusHistogramValue): number {
  if (value === Number.NEGATIVE_INFINITY) return 0;
  const buckets = nativeHistogramBuckets(histogram);
  const count = buckets.reduce((total, bucket) => total + bucket.count, 0);
  if (value === Number.POSITIVE_INFINITY) return count;
  let previousCount = 0;
  for (const bucket of buckets) {
    if (value < bucket.lower) return previousCount;
    if (value >= bucket.upper) {
      previousCount += bucket.count;
      continue;
    }
    if (bucket.zero) {
      const fraction = bucket.lower === bucket.upper ? 0 : (value - bucket.lower) / (bucket.upper - bucket.lower);
      return previousCount + bucket.count * Math.max(0, Math.min(1, fraction));
    }
    const fraction = interpolateHistogramBucket(bucket, 0) === value ? 0 : (() => {
      if (bucket.lower > 0) return (Math.log2(value) - Math.log2(bucket.lower)) / (Math.log2(bucket.upper) - Math.log2(bucket.lower));
      return (Math.log2(-value) - Math.log2(-bucket.lower)) / (Math.log2(-bucket.upper) - Math.log2(-bucket.lower));
    })();
    return previousCount + bucket.count * Math.max(0, Math.min(1, fraction));
  }
  return count;
}

function nativeHistogramFraction(lower: number, upper: number, histogram: PrometheusHistogramValue): number {
  const count = nativeHistogramCount(histogram);
  if (Number.isNaN(lower) || Number.isNaN(upper) || count === 0) return Number.NaN;
  if (lower >= upper) return 0;
  return Math.max(0, Math.min(1, (nativeHistogramRankAt(upper, histogram) - nativeHistogramRankAt(lower, histogram)) / count));
}

function labelsFromAbsentSelector(expression: Expr | undefined): Record<string, string> {
  if (expression?.kind !== "selector") return {};
  const labels: Record<string, string> = {};
  for (const matcher of expression.selector.matchers) {
    if (matcher.name !== "__name__" && matcher.operator === "=") labels[matcher.name] = matcher.value;
  }
  return labels;
}

function evalFunction(
  name: string,
  args: PromQLValue[],
  timestamp: number,
  argumentExpressions: Expr[] = [],
  queryRange: PromQLQueryRange = { start: timestamp, end: timestamp, stepMs: 0 },
  checkDeadline?: () => void,
): PromQLValue {
  checkDeadline?.();
  if (unsupportedPromQLFunctions.has(name)) throw new PromQLExecutionError(`PromQL function [${name}] is not supported`);
  const vectorFunctions = new Set(["abs", "absent", "absent_over_time", "acos", "acosh", "asin", "asinh", "atan", "atan2", "atanh", "avg_over_time", "ceil", "changes", "clamp_max", "clamp_min", "clamp", "cos", "cosh", "count_over_time", "day_of_month", "day_of_week", "day_of_year", "days_in_month", "deg", "delta", "deriv", "double_exponential_smoothing", "end", "exp", "first_over_time", "floor", "histogram_avg", "histogram_count", "histogram_fraction", "histogram_quantile", "histogram_quantiles", "histogram_sum", "holt_winters", "hour", "idelta", "increase", "irate", "label_join", "label_replace", "last_over_time", "ln", "log10", "log2", "mad_over_time", "max_over_time", "min_over_time", "minute", "month", "pi", "predict_linear", "present_over_time", "quantile_over_time", "rad", "range", "rate", "resets", "round", "scalar", "sgn", "sin", "sinh", "sort", "sort_by_label", "sort_by_label_desc", "sort_desc", "sqrt", "start", "stddev_over_time", "stdvar_over_time", "step", "sum_over_time", "tan", "tanh", "time", "timestamp", "ts_of_first_over_time", "ts_of_last_over_time", "ts_of_max_over_time", "ts_of_min_over_time", "vector", "year"]);
  if (!vectorFunctions.has(name)) throw new PromQLExecutionError(`unknown PromQL function [${name}]`);
  const fixedArguments: Record<string, number | [number, number]> = {
    abs: 1, absent: 1, absent_over_time: 1, acos: 1, acosh: 1, asin: 1, asinh: 1, atan: 1, atan2: 2, atanh: 1,
    ceil: 1, changes: 1, clamp: 3, clamp_max: 2, clamp_min: 2, cos: 1, cosh: 1,
    delta: 1, deriv: 1, double_exponential_smoothing: 2, end: 0, exp: 1, floor: 1, histogram_avg: 1, histogram_count: 1, histogram_fraction: 3, histogram_quantile: 2, histogram_quantiles: [3, 12], histogram_sum: 1, holt_winters: 2,
    hour: [0, 1], idelta: 1, increase: 1, irate: 1, label_replace: 5, label_join: [4, Number.MAX_SAFE_INTEGER], ln: 1,
    log10: 1, log2: 1, mad_over_time: 1, max_over_time: 1, min_over_time: 1, minute: [0, 1], month: [0, 1], pi: 0, predict_linear: 2,
    present_over_time: 1, quantile_over_time: 2, range: 0, rate: 1, resets: 1, round: [1, 2],
    scalar: 1, sgn: 1, sort: 1, sort_by_label: [2, Number.MAX_SAFE_INTEGER], sort_by_label_desc: [2, Number.MAX_SAFE_INTEGER], sort_desc: 1, sqrt: 1, stddev_over_time: 1, stdvar_over_time: 1,
    sum_over_time: 1, avg_over_time: 1, count_over_time: 1, last_over_time: 1, first_over_time: 1,
    deg: 1, rad: 1, sin: 1, sinh: 1, start: 0, step: 0, tan: 1, tanh: 1, time: 0,
    ts_of_first_over_time: 1, ts_of_last_over_time: 1, ts_of_max_over_time: 1, ts_of_min_over_time: 1,
    timestamp: 1, vector: 1, year: [0, 1], day_of_month: [0, 1], day_of_week: [0, 1], day_of_year: [0, 1], days_in_month: [0, 1],
  };
  const expected = fixedArguments[name];
  if (expected !== undefined && (Array.isArray(expected) ? args.length < expected[0] || args.length > expected[1] : args.length !== expected)) {
    throw new PromQLExecutionError(`function [${name}] received an invalid number of arguments`);
  }
  const scalarAt = (index: number): number => numeric(args[index]!, name);
  if (name === "time") return { type: "scalar", value: timestamp / 1000 };
  if (name === "start") return { type: "scalar", value: queryRange.start / 1000 };
  if (name === "end") return { type: "scalar", value: queryRange.end / 1000 };
  if (name === "range") return { type: "scalar", value: Math.max(0, queryRange.end - queryRange.start) / 1000 };
  if (name === "step") return { type: "scalar", value: queryRange.stepMs / 1000 };
  if (name === "pi") return { type: "scalar", value: Math.PI };
  if (name === "vector") return { type: "vector", samples: [{ labels: {}, timestamp, value: scalarAt(0) }] };
  if (name === "scalar") {
    const samples = vector(args[0]!, name);
    return { type: "scalar", value: samples.length === 1 ? samples[0]!.value : Number.NaN };
  }
  if (name === "absent") {
    const samples = vector(args[0]!, name);
    if (samples.length > 0) return { type: "vector", samples: [] };
    return { type: "vector", samples: [{ labels: labelsFromAbsentSelector(argumentExpressions[0]), timestamp, value: 1 }] };
  }
  if (name === "absent_over_time") {
    const series = matrix(args[0]!, name);
    return { type: "vector", samples: series.length === 0 ? [{ labels: labelsFromAbsentSelector(argumentExpressions[0]), timestamp, value: 1 }] : [] };
  }
  if (name === "atan2") {
    throw new PromQLExecutionError("PromQL function [atan2] is not supported by Elasticsearch");
  }
  if (name === "label_replace" || name === "label_join") {
    const samples = vector(args[0]!, name);
    if (name === "label_replace") {
      const destination = args[1]?.type === "string" ? args[1].value : undefined;
      const replacement = args[2]?.type === "string" ? args[2].value : undefined;
      const source = args[3]?.type === "string" ? args[3].value : undefined;
      const pattern = args[4]?.type === "string" ? args[4].value : undefined;
      if (destination === undefined || replacement === undefined || source === undefined || pattern === undefined) throw new PromQLExecutionError("label_replace requires four string arguments");
      let regex: RegExp;
      try { regex = compileSafeRegex(`^(?:${pattern})$`); } catch { throw new PromQLExecutionError(`invalid regular expression [${pattern}]`); }
      return { type: "vector", samples: samples.map((sample) => {
        const value = sample.labels[source] ?? "";
        const match = regex.exec(value);
        if (!match) return sample;
        const labels = { ...sample.labels };
        const replaced = replacement.replace(/\$\{([^}]+)\}|\$([A-Za-z_][A-Za-z0-9_]*|\d+)/gu, (_whole, braced: string | undefined, unbraced: string | undefined) => {
          const group = braced ?? unbraced ?? "";
          const captured = /^\d+$/u.test(group) ? match[Number(group)] : match.groups?.[group];
          return captured ?? "";
        });
        if (replaced) labels[destination] = replaced;
        else delete labels[destination];
        return { ...sample, labels };
      }) };
    }
    const destination = args[1]?.type === "string" ? args[1].value : undefined;
    const separator = args[2]?.type === "string" ? args[2].value : undefined;
    const sources = args.slice(3).map((argument) => argument.type === "string" ? argument.value : undefined);
    if (destination === undefined || separator === undefined || sources.some((source) => source === undefined)) throw new PromQLExecutionError("label_join requires string label names");
    return { type: "vector", samples: samples.map((sample) => ({ ...sample, labels: { ...sample.labels, [destination]: sources.map((source) => sample.labels[source!] ?? "").join(separator) } })) };
  }
  if (name === "sort" || name === "sort_desc" || name === "sort_by_label" || name === "sort_by_label_desc") {
    const samples = vector(args[0]!, name).slice();
    if (name === "sort_by_label" || name === "sort_by_label_desc") {
      const names = args.slice(1).map((argument) => argument.type === "string" ? argument.value : undefined);
      if (names.some((label) => label === undefined)) throw new PromQLExecutionError(`${name} label names must be strings`);
      const collator = new Intl.Collator("en", { numeric: true, sensitivity: "variant" });
      samples.sort((left, right) => {
        for (const label of names as string[]) {
          const order = collator.compare(left.labels[label] ?? "", right.labels[label] ?? "");
          if (order !== 0) return name === "sort_by_label" ? order : -order;
        }
        return 0;
      });
      return { type: "vector", samples };
    }
    const floatSamples = samples.filter((sample) => !sample.histogram);
    floatSamples.sort((left, right) => {
      if (Number.isNaN(left.value)) return Number.isNaN(right.value) ? 0 : 1;
      if (Number.isNaN(right.value)) return -1;
      if (left.value === right.value) return 0;
      return name === "sort"
        ? left.value < right.value ? -1 : 1
        : left.value > right.value ? -1 : 1;
    });
    return { type: "vector", samples: floatSamples };
  }
  if (name === "timestamp") return { type: "vector", samples: vector(args[0]!, name).map((sample) => ({ ...sample, labels: { ...sample.labels }, value: sample.timestamp / 1000 })) };

  if (["abs", "acos", "acosh", "asin", "asinh", "atan", "atanh", "ceil", "cos", "cosh", "deg", "exp", "floor", "ln", "log10", "log2", "rad", "round", "sin", "sinh", "sqrt", "sgn", "tan", "tanh", "day_of_month", "day_of_week", "day_of_year", "days_in_month", "hour", "minute", "month", "year"].includes(name)) {
    const transforms: Record<string, (value: number, time: number) => number> = {
      abs: (value) => Math.abs(value), acos: (value) => Math.acos(value), acosh: (value) => Math.acosh(value), asin: (value) => Math.asin(value), asinh: (value) => Math.asinh(value), atan: (value) => Math.atan(value), atanh: (value) => Math.atanh(value),
      ceil: (value) => Math.ceil(value), cos: (value) => Math.cos(value), cosh: (value) => Math.cosh(value), exp: (value) => Math.exp(value), floor: (value) => Math.floor(value),
      deg: (value) => value * 180 / Math.PI, ln: (value) => Math.log(value), log10: (value) => Math.log10(value), log2: (value) => Math.log2(value), rad: (value) => value * Math.PI / 180, round: (value) => Math.floor(value + 0.5), sin: (value) => Math.sin(value), sinh: (value) => Math.sinh(value), sqrt: (value) => Math.sqrt(value), sgn: (value) => Math.sign(value), tan: (value) => Math.tan(value), tanh: (value) => Math.tanh(value),
      day_of_month: (value) => new Date(value * 1_000).getUTCDate(), day_of_week: (value) => new Date(value * 1_000).getUTCDay(), day_of_year: (value) => Math.floor((Date.UTC(new Date(value * 1_000).getUTCFullYear(), new Date(value * 1_000).getUTCMonth(), new Date(value * 1_000).getUTCDate()) - Date.UTC(new Date(value * 1_000).getUTCFullYear(), 0, 1)) / 86_400_000) + 1,
      days_in_month: (value) => new Date(Date.UTC(new Date(value * 1_000).getUTCFullYear(), new Date(value * 1_000).getUTCMonth() + 1, 0)).getUTCDate(), hour: (value) => new Date(value * 1_000).getUTCHours(), minute: (value) => new Date(value * 1_000).getUTCMinutes(), month: (value) => new Date(value * 1_000).getUTCMonth() + 1, year: (value) => new Date(value * 1_000).getUTCFullYear(),
    };
    const input = args.length === 0
      ? [{ labels: {} as Record<string, string>, timestamp, value: timestamp / 1000 }]
      : vector(args[0]!, name).filter((sample) => !sample.histogram);
    const step = name === "round" && args.length > 1 ? numeric(args[1]!, name) : 1;
    return { type: "vector", samples: input.map((sample) => ({ ...sample, labels: { ...sample.labels }, value: name === "round" ? Math.floor(sample.value / step + 0.5) * step : transforms[name]!(sample.value, timestamp) })) };
  }
  if (["clamp", "clamp_max", "clamp_min"].includes(name)) {
    const input = vector(args[0]!, name);
    const minimum = name === "clamp" || name === "clamp_min" ? scalarAt(name === "clamp" ? 1 : 1) : Number.NEGATIVE_INFINITY;
    const maximum = name === "clamp" || name === "clamp_max" ? scalarAt(name === "clamp" ? 2 : 1) : Number.POSITIVE_INFINITY;
    if (minimum > maximum) return { type: "vector", samples: [] };
    return { type: "vector", samples: input.filter((sample) => !sample.histogram).map((sample) => ({ ...sample, value: Math.min(maximum, Math.max(minimum, sample.value)) })) };
  }
  if (name === "histogram_count" || name === "histogram_sum" || name === "histogram_avg") {
    return { type: "vector", samples: vector(args[0]!, name).flatMap((sample) => {
      if (!sample.histogram) return [];
      const count = nativeHistogramCount(sample.histogram);
      const value = name === "histogram_count" ? count : name === "histogram_sum" ? sample.histogram.sum : count === 0 ? Number.NaN : sample.histogram.sum / count;
      return [{ labels: { ...sample.labels }, timestamp, value }];
    }) };
  }
  if (name === "histogram_quantile" || name === "histogram_fraction") {
    const samples = vector(args[name === "histogram_quantile" ? 1 : 2]!, name);
    const nativeSamples = samples.filter((sample) => sample.histogram);
    const groups = classicHistogramGroups(samples.filter((sample) => !sample.histogram));
    if (name === "histogram_quantile") {
      const q = scalarAt(0);
      return { type: "vector", samples: [
        ...nativeSamples.map((sample) => ({ labels: { ...sample.labels }, timestamp, value: nativeHistogramQuantile(q, sample.histogram!) })),
        ...groups.map((group) => ({
        labels: group.labels,
        timestamp,
        value: classicHistogramQuantile(q, group.buckets),
        })),
      ] };
    }
    const lower = scalarAt(0);
    const upper = scalarAt(1);
    return { type: "vector", samples: [
      ...nativeSamples.map((sample) => ({ labels: { ...sample.labels }, timestamp, value: nativeHistogramFraction(lower, upper, sample.histogram!) })),
      ...groups.map((group) => ({
      labels: group.labels,
      timestamp,
      value: classicHistogramFraction(lower, upper, group.buckets),
      })),
    ] };
  }
  if (name === "histogram_quantiles") {
    const buckets = vector(args[0]!, name);
    const labelName = args[1]?.type === "string" ? args[1].value : undefined;
    if (labelName === undefined || labelName.length === 0) throw new PromQLExecutionError("histogram_quantiles requires a non-empty quantile label name");
    const nativeSamples = buckets.filter((sample) => sample.histogram);
    const groups = classicHistogramGroups(buckets.filter((sample) => !sample.histogram));
    const quantiles = args.slice(2).map((argument) => numeric(argument, name));
    return {
      type: "vector",
      samples: [
        ...nativeSamples.flatMap((sample) => quantiles.map((q) => ({ labels: { ...sample.labels, [labelName]: String(q) }, timestamp, value: nativeHistogramQuantile(q, sample.histogram!) }))),
        ...groups.flatMap((group) => quantiles.map((q) => ({
          labels: { ...group.labels, [labelName]: String(q) },
          timestamp,
          value: classicHistogramQuantile(q, group.buckets),
        }))),
      ],
    };
  }

  const overTime = new Set(["sum_over_time", "avg_over_time", "min_over_time", "max_over_time", "count_over_time", "stddev_over_time", "stdvar_over_time", "quantile_over_time", "mad_over_time", "first_over_time", "last_over_time", "present_over_time", "ts_of_min_over_time", "ts_of_max_over_time", "ts_of_first_over_time", "ts_of_last_over_time"]);
  if (overTime.has(name)) {
    const source = matrix(args[name === "quantile_over_time" ? 1 : 0]!, name);
    const q = name === "quantile_over_time" ? scalarAt(0) : 0;
    return { type: "vector", samples: source.map((series) => {
      const floatSamples = series.samples.filter((sample) => !sample.histogram);
      const values = floatSamples.map((sample) => sample.value);
      if (name === "last_over_time" && series.samples.at(-1)?.histogram) {
        return { ...series.samples.at(-1)!, timestamp };
      }
      let value = Number.NaN;
      if (values.length > 0 || name === "count_over_time" || name === "present_over_time") {
        if (name === "sum_over_time") value = values.reduce((sum, item) => sum + item, 0);
        else if (name === "avg_over_time") value = values.reduce((sum, item) => sum + item, 0) / values.length;
        else if (name === "min_over_time") value = Math.min(...values);
        else if (name === "max_over_time") value = Math.max(...values);
        else if (name === "count_over_time") value = series.samples.length;
        else if (name === "stddev_over_time" || name === "stdvar_over_time") {
          const mean = values.reduce((sum, item) => sum + item, 0) / values.length;
          const variance = values.reduce((sum, item) => sum + (item - mean) ** 2, 0) / values.length;
          value = name === "stddev_over_time" ? Math.sqrt(variance) : variance;
        } else if (name === "quantile_over_time") value = quantile(q, values);
        else if (name === "mad_over_time") {
          const median = quantile(0.5, values);
          value = quantile(0.5, values.map((item) => Math.abs(item - median)));
        }
        else if (name === "first_over_time") value = floatSamples[0]!.value;
        else if (name === "last_over_time") value = floatSamples.at(-1)!.value;
        else if (name === "present_over_time") value = 1;
        else if (name === "ts_of_first_over_time") value = series.samples[0]!.timestamp / 1_000;
        else if (name === "ts_of_last_over_time") value = series.samples.at(-1)!.timestamp / 1_000;
        else if (name === "ts_of_min_over_time" || name === "ts_of_max_over_time") {
          const extreme = name === "ts_of_min_over_time" ? Math.min(...values) : Math.max(...values);
          const sample = [...floatSamples].reverse().find((entry) => entry.value === extreme);
          value = sample ? sample.timestamp / 1_000 : Number.NaN;
        }
      }
      return { labels: series.labels, timestamp, value };
    }) };
  }
  if (["rate", "increase", "irate", "delta", "idelta", "changes", "resets", "deriv", "predict_linear", "holt_winters", "double_exponential_smoothing"].includes(name)) {
    const samples = matrix(args[0]!, name);
    const factor = name === "predict_linear" ? scalarAt(1) : 0;
    const smoothing = name === "holt_winters" || name === "double_exponential_smoothing" ? scalarAt(1) : 0.5;
    if ((name === "holt_winters" || name === "double_exponential_smoothing") && (smoothing < 0 || smoothing > 1)) throw new PromQLExecutionError(`${name} parameter must be between 0 and 1`);
    return { type: "vector", samples: samples.flatMap((series) => {
      const points = series.samples;
      if (points.length === 0) return [];
      if (name === "changes") {
        let changes = 0;
        for (let index = 1; index < points.length; index += 1) {
          const previous = points[index - 1]!;
          const current = points[index]!;
          if (previous.histogram || current.histogram) {
            if (!previous.histogram || !current.histogram || JSON.stringify(previous.histogram) !== JSON.stringify(current.histogram)) changes += 1;
          } else if (current.value !== previous.value) changes += 1;
        }
        return [{ labels: series.labels, timestamp, value: changes }];
      }
      if (points.some((point) => point.histogram)) {
        if (name !== "increase" || points.some((point) => !point.histogram)) return [];
        const delta = nativeHistogramIncrease(points);
        if (!delta) return [];
        const observedSeconds = (points.at(-1)!.timestamp - points[0]!.timestamp) / 1000;
        let extrapolation = 1;
        if (series.rangeStart !== undefined && series.rangeEnd !== undefined && observedSeconds > 0) {
          const averageSpacing = observedSeconds / (points.length - 1);
          let toStart = (points[0]!.timestamp - series.rangeStart) / 1000;
          let toEnd = (series.rangeEnd - points.at(-1)!.timestamp) / 1000;
          if (toStart > averageSpacing * 1.1) toStart = averageSpacing / 2;
          if (toEnd > averageSpacing * 1.1) toEnd = averageSpacing / 2;
          extrapolation = (observedSeconds + Math.max(0, toStart) + Math.max(0, toEnd)) / observedSeconds;
        }
        const extrapolated = rescaleNativeHistogram({
          ...delta,
          zero: { ...delta.zero, count: delta.zero.count * extrapolation },
          positive: { indices: delta.positive.indices, counts: delta.positive.counts.map((count) => count * extrapolation) },
          negative: { indices: delta.negative.indices, counts: delta.negative.counts.map((count) => count * extrapolation) },
          sum: delta.sum * extrapolation,
        }, delta.scale);
        return extrapolated ? [{ labels: series.labels, timestamp, value: Number.NaN, histogram: extrapolated }] : [];
      }
      const first = points[0]!;
      const last = points.at(-1)!;
      let value = Number.NaN;
      if (name === "resets") {
        value = 0;
        for (let index = 1; index < points.length; index += 1) {
          if (points[index]!.value < points[index - 1]!.value) value += 1;
        }
      } else if (points.length >= 2) {
        let delta = last.value - first.value;
        for (let index = 1; index < points.length; index += 1) if (name === "rate" || name === "increase" || name === "irate") {
          if (points[index]!.value < points[index - 1]!.value) delta += points[index - 1]!.value;
        }
        const observedSeconds = (last.timestamp - first.timestamp) / 1000;
        if (["irate", "idelta"].includes(name)) {
          const previous = points.at(-2)!;
          delta = name === "irate" && last.value < previous.value ? last.value : last.value - previous.value;
        }
        let extrapolatedDelta = delta;
        if (["rate", "increase", "delta"].includes(name) && series.rangeStart !== undefined && series.rangeEnd !== undefined && observedSeconds > 0) {
          const averageSpacing = observedSeconds / (points.length - 1);
          let toStart = (first.timestamp - series.rangeStart) / 1000;
          let toEnd = (series.rangeEnd - last.timestamp) / 1000;
          if ((name === "rate" || name === "increase") && delta > 0 && first.value >= 0) {
            const toZero = observedSeconds * first.value / delta;
            if (toZero < toStart) toStart = toZero;
          }
          if (toStart > averageSpacing * 1.1) toStart = averageSpacing / 2;
          if (toEnd > averageSpacing * 1.1) toEnd = averageSpacing / 2;
          extrapolatedDelta *= (observedSeconds + Math.max(0, toStart) + Math.max(0, toEnd)) / observedSeconds;
        }
        if (name === "rate") {
          const rangeSeconds = series.rangeStart === undefined || series.rangeEnd === undefined ? observedSeconds : (series.rangeEnd - series.rangeStart) / 1000;
          value = extrapolatedDelta / Math.max(rangeSeconds, Number.EPSILON);
        } else if (name === "irate") value = delta / Math.max((last.timestamp - points.at(-2)!.timestamp) / 1000, Number.EPSILON);
        else if (name === "increase") value = extrapolatedDelta;
        else if (name === "delta") value = extrapolatedDelta;
        else if (name === "idelta") value = delta;
        else if (name === "deriv" || name === "predict_linear") {
          const fit = regression(points, timestamp);
          value = name === "deriv" ? fit.slope : fit.intercept + fit.slope * factor;
        } else if (name === "holt_winters" || name === "double_exponential_smoothing") {
          value = first.value;
          let trend = 0;
          for (let index = 1; index < points.length; index += 1) {
            const next = points[index]!.value;
            const previous = value;
            value = smoothing * next + (1 - smoothing) * (value + trend);
            trend = smoothing * (value - previous) + (1 - smoothing) * trend;
          }
        }
      }
      return [{ labels: series.labels, timestamp, value }];
    }) };
  }
  throw new PromQLExecutionError(`PromQL function [${name}] is not implemented`);
}

function evalAggregate(
  expression: Extract<Expr, { kind: "aggregate" }>,
  value: PromQLValue,
  timestamp: number,
  evaluate: (node: Expr) => PromQLValue,
  checkDeadline?: () => void,
): PromQLValue {
  checkDeadline?.();
  if (unsupportedPromQLAggregations.has(expression.name)) throw new PromQLExecutionError(`PromQL aggregation [${expression.name}] is not supported`);
  const samples = vector(value, expression.name);
  if (["topk", "bottomk", "limitk", "limit_ratio", "count_values", "quantile"].includes(expression.name) && !expression.parameter) throw new PromQLExecutionError(`aggregation [${expression.name}] requires a parameter`);
  if (expression.name === "limit_ratio") {
    const ratio = numeric(evaluate(expression.parameter!), expression.name);
    if (!Number.isFinite(ratio) || Math.abs(ratio) > 1) {
      throw new PromQLExecutionError("limit_ratio parameter must be between -1 and 1");
    }
    const share = Math.abs(ratio);
    const selected = samples.filter((sample) => {
      const hash = createHash("sha256").update(identity(sample.labels), "utf8").digest().readUInt32BE(0) / 0x1_0000_0000;
      const included = hash < share;
      return ratio < 0 ? !included : included;
    });
    return { type: "vector", samples: selected.map((sample) => ({ ...sample, timestamp })) };
  }
  if (["topk", "bottomk", "limitk"].includes(expression.name)) {
    const k = numeric(evaluate(expression.parameter!), expression.name);
    if (!Number.isInteger(k) || k < 0) throw new PromQLExecutionError(`${expression.name} parameter must be a non-negative integer`);
    if (expression.name === "limitk") {
      const groupCounts = new Map<string, number>();
      const selected = samples.filter((sample) => {
        const key = identity(groupLabels(sample.labels, expression.grouping));
        const count = groupCounts.get(key) ?? 0;
        if (count >= k) return false;
        groupCounts.set(key, count + 1);
        return true;
      });
      return { type: "vector", samples: selected.map((sample) => ({ ...sample, timestamp })) };
    }
    const groups = new Map<string, PromQLVectorSample[]>();
    for (const sample of samples.filter((entry) => !entry.histogram)) {
      const labels = groupLabels(sample.labels, expression.grouping);
      const group = identity(labels);
      const values = groups.get(group) ?? [];
      values.push(sample);
      groups.set(group, values);
    }
    const direction = expression.name === "topk" ? "top" : "bottom";
    const output = [...groups.values()].flatMap((values) => values.sort((left, right) => compareRankedPromQLSamples(left, right, direction)).slice(0, k));
    return { type: "vector", samples: output.map((sample) => ({ ...sample, timestamp })) };
  }
  const parameter = expression.parameter ? evaluate(expression.parameter) : undefined;
  const groups = new Map<string, { labels: Record<string, string>; samples: PromQLVectorSample[] }>();
  for (const sample of samples) {
    checkDeadline?.();
    const labels = groupLabels(sample.labels, expression.grouping);
    const key = identity(labels);
    const group = groups.get(key) ?? { labels, samples: [] };
    group.samples.push(sample);
    groups.set(key, group);
  }
  const output: PromQLVectorSample[] = [];
  for (const group of groups.values()) {
    const histogramSamples = group.samples.filter((sample) => sample.histogram);
    const floatSamples = group.samples.filter((sample) => !sample.histogram);
    if (expression.name === "sum" && histogramSamples.length > 0) {
      if (floatSamples.length > 0) continue;
      const histogram = mergeNativeHistograms(histogramSamples.map((sample) => sample.histogram!));
      if (histogram) output.push({ labels: group.labels, timestamp, value: Number.NaN, histogram });
      continue;
    }
    const values = floatSamples.map((sample) => sample.value);
    if (floatSamples.length === 0 && !["count", "group"].includes(expression.name)) continue;
    let value: number;
    switch (expression.name) {
      case "sum": value = values.reduce((sum, item) => sum + item, 0); break;
      case "avg": value = values.reduce((sum, item) => sum + item, 0) / values.length; break;
      case "count": value = group.samples.length; break;
      case "min": {
        const orderedValues = values.some((item) => !Number.isNaN(item)) ? values.filter((item) => !Number.isNaN(item)) : values;
        value = Math.min(...orderedValues);
        break;
      }
      case "max": {
        const orderedValues = values.some((item) => !Number.isNaN(item)) ? values.filter((item) => !Number.isNaN(item)) : values;
        value = Math.max(...orderedValues);
        break;
      }
      case "group": value = 1; break;
      case "stddev": {
        const mean = values.reduce((sum, item) => sum + item, 0) / values.length;
        value = Math.sqrt(values.reduce((sum, item) => sum + (item - mean) ** 2, 0) / values.length);
        break;
      }
      case "stdvar": {
        const mean = values.reduce((sum, item) => sum + item, 0) / values.length;
        value = values.reduce((sum, item) => sum + (item - mean) ** 2, 0) / values.length;
        break;
      }
      case "quantile": value = quantile(numeric(parameter!, expression.name), values); break;
      case "count_values": {
        if (parameter?.type !== "string") throw new PromQLExecutionError("count_values parameter must be a string label name");
        const counts = new Map<string, number>();
        for (const sample of floatSamples) counts.set(String(sample.value), (counts.get(String(sample.value)) ?? 0) + 1);
        for (const [labelValue, count] of counts) output.push({ labels: { ...group.labels, [parameter.value]: labelValue }, timestamp, value: count });
        continue;
      }
      default: throw new PromQLExecutionError(`aggregation [${expression.name}] is not supported`);
    }
    output.push({ labels: group.labels, timestamp, value });
  }
  return { type: "vector", samples: output };
}

function evaluate(
  expression: Expr,
  context: EvaluationContext,
  timestamp: number,
  lookbackMs: number,
  queryRange: PromQLQueryRange,
  checkDeadline?: () => void,
): PromQLValue {
  checkDeadline?.();
  switch (expression.kind) {
    case "number": return { type: "scalar", value: expression.value };
    case "string": return { type: "string", value: expression.value };
    case "unary": {
      const value = evaluate(expression.expression, context, timestamp, lookbackMs, queryRange, checkDeadline);
      if (value.type === "scalar") return { type: "scalar", value: expression.operator === "-" ? -value.value : value.value };
      if (value.type === "vector") return { type: "vector", samples: value.samples.map((sample) => ({ ...sample, value: expression.operator === "-" ? -sample.value : sample.value })) };
      throw new PromQLExecutionError("unary operators require scalar or instant vector values");
    }
    case "selector": {
      const selectedTime = (expression.atMs ?? timestamp) - expression.offsetMs;
      const series = new Map<string, { labels: Record<string, string>; points: PromQLPoint[] }>();
      const matching = matchingSeries(context, expression.selector, checkDeadline);
      for (const group of matching) series.set(identity(group.labels), group);
      if (expression.rangeMs !== undefined) {
        return { type: "matrix", series: [...series.values()].flatMap((group) => {
          checkDeadline?.();
          const samples = rangeSamples(group.points, selectedTime - expression.rangeMs!, selectedTime);
          return samples.length === 0 ? [] : [{ labels: group.labels, samples, rangeStart: selectedTime - expression.rangeMs!, rangeEnd: selectedTime }];
        }) };
      }
      return { type: "vector", samples: [...series.values()].flatMap((group) => {
        checkDeadline?.();
        const sample = sampleAt(group.points, selectedTime, lookbackMs);
        return sample ? [{ ...sample, timestamp }] : [];
      }) };
    }
    case "binary": {
      const left = evaluate(expression.left, context, timestamp, lookbackMs, queryRange, checkDeadline);
      const right = evaluate(expression.right, context, timestamp, lookbackMs, queryRange, checkDeadline);
      const result = evalBinary(expression, left, right, timestamp, checkDeadline);
      checkDeadline?.();
      return result;
    }
    case "call": {
      const result = evalFunction(
        expression.name,
        expression.args.map((argument) => evaluate(argument, context, timestamp, lookbackMs, queryRange, checkDeadline)),
        timestamp,
        expression.args,
        queryRange,
        checkDeadline,
      );
      checkDeadline?.();
      return result;
    }
    case "aggregate": {
      const result = evalAggregate(
        expression,
        evaluate(expression.expression, context, timestamp, lookbackMs, queryRange, checkDeadline),
        timestamp,
        (node) => evaluate(node, context, timestamp, lookbackMs, queryRange, checkDeadline),
        checkDeadline,
      );
      checkDeadline?.();
      return result;
    }
  }
}

export function evaluatePromQL(
  parsed: unknown,
  points: PromQLPoint[],
  timestamp: number,
  lookbackMs = 5 * 60_000,
  queryRange?: PromQLQueryRange,
  checkDeadline?: () => void,
): PromQLValue {
  checkDeadline?.();
  let context = evaluationContexts.get(points);
  if (!context) {
    const grouped = new Map<string, { labels: Record<string, string>; points: PromQLPoint[] }>();
    for (const point of points) {
      checkDeadline?.();
      const key = identity(point.labels);
      const series = grouped.get(key) ?? { labels: point.labels, points: [] };
      series.points.push(point);
      grouped.set(key, series);
    }
    const series = [...grouped.values()];
    for (const item of series) {
      checkDeadline?.();
      item.points.sort((left, right) => left.timestamp - right.timestamp);
    }
    context = { series, selectorCache: new WeakMap() };
    evaluationContexts.set(points, context);
  }
  // Elasticsearch uses one query step of lookback for each range evaluation.
  const evaluationLookbackMs = queryRange?.stepMs && queryRange.stepMs > 0 ? queryRange.stepMs : lookbackMs;
  const result = evaluate(parsed as Expr, context, timestamp, evaluationLookbackMs, {
    start: queryRange?.start ?? timestamp,
    end: queryRange?.end ?? timestamp,
    stepMs: queryRange?.stepMs ?? 0,
  }, checkDeadline);
  if ((result.type === "vector" && result.samples.some((sample) => sample.histogram))
    || (result.type === "matrix" && result.series.some((series) => series.samples.some((sample) => sample.histogram)))) {
    throw new PromQLExecutionError("native histogram samples cannot be returned as a PromQL query result");
  }
  checkDeadline?.();
  return result;
}
