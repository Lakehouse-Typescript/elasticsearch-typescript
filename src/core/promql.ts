import { createHash } from "node:crypto";
import { badRequest } from "./errors.js";
import { compileSafeRegex } from "./safe-regex.js";
import type { PrometheusSelector } from "./prometheus.js";
import { prometheusSelectorMatches } from "./prometheus.js";

export interface PromQLPoint {
  labels: Record<string, string>;
  timestamp: number;
  value: number;
}

export interface PromQLVectorSample extends PromQLPoint {}

export interface PromQLMatrixSeries {
  labels: Record<string, string>;
  samples: PromQLPoint[];
  rangeStart?: number;
  rangeEnd?: number;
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
      if (["topk", "bottomk", "limitk", "limit_ratio", "count_values", "quantile"].includes(name) && !grouping && (this.#identifier("by") || this.#identifier("without"))) {
        syntax(`invalid grouping clause for aggregation [${name}]`);
      }
      if (["limitk", "limit_ratio"].includes(name) && grouping?.without) {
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
    if (this.#peek("{")) {
      this.#take("{");
      while (!this.#peek("}")) {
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
    if (!metric && matchers.length === 0) syntax("a PromQL selector must include a metric name or label matcher");
    const selector: PrometheusSelector = { ...(metric === undefined ? {} : { metric }), matchers };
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

export function parsePromQL(input: string): unknown {
  if (typeof input !== "string" || input.trim().length === 0) throw badRequest("Prometheus parameter [query] must be a non-empty PromQL expression");
  return new Parser(input).parse();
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

function matchingSeries(context: EvaluationContext, selector: PrometheusSelector): Array<{ labels: Record<string, string>; points: PromQLPoint[] }> {
  const cached = context.selectorCache.get(selector);
  if (cached) return cached;
  const matched = context.series.filter((series) => prometheusSelectorMatches(series.labels, selector));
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
  const sorted = values.slice().sort((left, right) => left - right);
  const rank = q * (sorted.length - 1);
  const lower = Math.floor(rank);
  const upper = Math.ceil(rank);
  return sorted[lower]! + (sorted[upper]! - sorted[lower]!) * (rank - lower);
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

function evalBinary(expression: Extract<Expr, { kind: "binary" }>, left: PromQLValue, right: PromQLValue, timestamp: number): PromQLValue {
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
    const key = matcherKey(sample.labels, matching);
    leftCounts.set(key, (leftCounts.get(key) ?? 0) + 1);
  }
  for (const sample of rightSamples) {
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

function evalFunction(name: string, args: PromQLValue[], timestamp: number): PromQLValue {
  const vectorFunctions = new Set(["abs", "absent", "absent_over_time", "ceil", "changes", "clamp_max", "clamp_min", "clamp", "day_of_month", "day_of_week", "day_of_year", "days_in_month", "delta", "deriv", "double_exponential_smoothing", "exp", "floor", "histogram_quantile", "holt_winters", "hour", "idelta", "increase", "irate", "label_join", "label_replace", "ln", "log10", "log2", "mad_over_time", "max_over_time", "min_over_time", "minute", "month", "predict_linear", "present_over_time", "quantile_over_time", "rate", "resets", "round", "scalar", "sgn", "sort", "sort_by_label", "sort_by_label_desc", "sort_desc", "sqrt", "stddev_over_time", "stdvar_over_time", "sum_over_time", "avg_over_time", "count_over_time", "last_over_time", "first_over_time", "time", "timestamp", "vector", "year", "pi"]);
  if (!vectorFunctions.has(name)) throw new PromQLExecutionError(`unknown PromQL function [${name}]`);
  const fixedArguments: Record<string, number | [number, number]> = {
    abs: 1, absent: 1, absent_over_time: 1, ceil: 1, changes: 1, clamp: 3, clamp_max: 2, clamp_min: 2,
    delta: 1, deriv: 1, double_exponential_smoothing: 2, exp: 1, floor: 1, histogram_quantile: 2, holt_winters: 2,
    hour: [0, 1], idelta: 1, increase: 1, irate: 1, label_replace: 5, label_join: [4, Number.MAX_SAFE_INTEGER], ln: 1,
    log10: 1, log2: 1, mad_over_time: 1, max_over_time: 1, min_over_time: 1, minute: [0, 1], month: [0, 1], pi: 0, predict_linear: 2,
    present_over_time: 1, quantile_over_time: 2, rate: 1, resets: 1, round: [1, 2],
    scalar: 1, sgn: 1, sort: 1, sort_by_label: [2, Number.MAX_SAFE_INTEGER], sort_by_label_desc: [2, Number.MAX_SAFE_INTEGER], sort_desc: 1, sqrt: 1, stddev_over_time: 1, stdvar_over_time: 1,
    sum_over_time: 1, avg_over_time: 1, count_over_time: 1, last_over_time: 1, first_over_time: 1,
    time: 0, timestamp: 1, vector: 1, year: [0, 1], day_of_month: [0, 1], day_of_week: [0, 1], day_of_year: [0, 1], days_in_month: [0, 1],
  };
  const expected = fixedArguments[name];
  if (expected !== undefined && (Array.isArray(expected) ? args.length < expected[0] || args.length > expected[1] : args.length !== expected)) {
    throw new PromQLExecutionError(`function [${name}] received an invalid number of arguments`);
  }
  const scalarAt = (index: number): number => numeric(args[index]!, name);
  if (name === "time") return { type: "scalar", value: timestamp / 1000 };
  if (name === "pi") return { type: "scalar", value: Math.PI };
  if (name === "vector") return { type: "vector", samples: [{ labels: {}, timestamp, value: scalarAt(0) }] };
  if (name === "scalar") {
    const samples = vector(args[0]!, name);
    return { type: "scalar", value: samples.length === 1 ? samples[0]!.value : Number.NaN };
  }
  if (name === "absent") {
    const samples = vector(args[0]!, name);
    if (samples.length > 0) return { type: "vector", samples: [] };
    return { type: "vector", samples: [{ labels: {}, timestamp, value: 1 }] };
  }
  if (name === "absent_over_time") {
    const series = matrix(args[0]!, name);
    return { type: "vector", samples: series.length === 0 ? [{ labels: {}, timestamp, value: 1 }] : [] };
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
        const replaced = replacement.replace(/\$(\d+)/g, (_whole, index: string) => match[Number(index)] ?? "");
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
      samples.sort((left, right) => {
        for (const label of names as string[]) {
          const order = (left.labels[label] ?? "").localeCompare(right.labels[label] ?? "");
          if (order !== 0) return name === "sort_by_label" ? order : -order;
        }
        return 0;
      });
    } else samples.sort((left, right) => name === "sort" ? left.value - right.value : right.value - left.value);
    return { type: "vector", samples };
  }
  if (name === "timestamp") return { type: "vector", samples: vector(args[0]!, name).map((sample) => ({ ...sample, labels: { ...sample.labels }, value: sample.timestamp / 1000 })) };

  if (["abs", "ceil", "exp", "floor", "ln", "log10", "log2", "round", "sqrt", "sgn", "day_of_month", "day_of_week", "day_of_year", "days_in_month", "hour", "minute", "month", "year"].includes(name)) {
    const transforms: Record<string, (value: number, time: number) => number> = {
      abs: (value) => Math.abs(value), ceil: (value) => Math.ceil(value), exp: (value) => Math.exp(value), floor: (value) => Math.floor(value),
      ln: (value) => Math.log(value), log10: (value) => Math.log10(value), log2: (value) => Math.log2(value), round: (value) => Math.floor(value + 0.5), sqrt: (value) => Math.sqrt(value),
      day_of_month: (_value, time) => new Date(time).getUTCDate(), day_of_week: (_value, time) => new Date(time).getUTCDay(), day_of_year: (_value, time) => Math.floor((Date.UTC(new Date(time).getUTCFullYear(), new Date(time).getUTCMonth(), new Date(time).getUTCDate()) - Date.UTC(new Date(time).getUTCFullYear(), 0, 1)) / 86_400_000) + 1,
      days_in_month: (_value, time) => new Date(Date.UTC(new Date(time).getUTCFullYear(), new Date(time).getUTCMonth() + 1, 0)).getUTCDate(), hour: (_value, time) => new Date(time).getUTCHours(), minute: (_value, time) => new Date(time).getUTCMinutes(), month: (_value, time) => new Date(time).getUTCMonth() + 1, year: (_value, time) => new Date(time).getUTCFullYear(), sgn: (value) => Math.sign(value),
    };
    const input = args.length === 0
      ? [{ labels: {} as Record<string, string>, timestamp, value: timestamp / 1000 }]
      : vector(args[0]!, name);
    const step = name === "round" && args.length > 1 ? numeric(args[1]!, name) : 1;
    return { type: "vector", samples: input.map((sample) => ({ ...sample, labels: { ...sample.labels }, value: name === "round" ? Math.floor(sample.value / step + 0.5) * step : transforms[name]!(sample.value, timestamp) })) };
  }
  if (["clamp", "clamp_max", "clamp_min"].includes(name)) {
    const input = vector(args[0]!, name);
    const minimum = name === "clamp" || name === "clamp_min" ? scalarAt(name === "clamp" ? 1 : 1) : Number.NEGATIVE_INFINITY;
    const maximum = name === "clamp" || name === "clamp_max" ? scalarAt(name === "clamp" ? 2 : 1) : Number.POSITIVE_INFINITY;
    return { type: "vector", samples: input.map((sample) => ({ ...sample, value: Math.min(maximum, Math.max(minimum, sample.value)) })) };
  }
  if (name === "histogram_quantile") {
    const q = scalarAt(0);
    const buckets = vector(args[1]!, name);
    const grouped = new Map<string, PromQLVectorSample[]>();
    for (const sample of buckets) {
      const labels = { ...sample.labels };
      const bound = labels.le;
      delete labels.le;
      const key = identity(labels);
      const rows = grouped.get(key) ?? [];
      rows.push({ ...sample, labels: { ...labels, __le: bound ?? "+Inf" } });
      grouped.set(key, rows);
    }
    const samples = [...grouped.values()].map((rows) => {
      const sorted = rows.sort((left, right) => Number(left.labels.__le) - Number(right.labels.__le));
      const count = sorted.at(-1)?.value ?? 0;
      let value = Number.NaN;
      if (count > 0 && q >= 0 && q <= 1) {
        const rank = q * count;
        let previousCount = 0;
        let previousBound = 0;
        for (const bucket of sorted) {
          const bound = bucket.labels.__le === "+Inf" ? Number.POSITIVE_INFINITY : Number(bucket.labels.__le);
          if (bucket.value >= rank) {
            value = Number.isFinite(bound) ? previousBound + (bound - previousBound) * (rank - previousCount) / Math.max(bucket.value - previousCount, Number.EPSILON) : previousBound;
            break;
          }
          previousCount = bucket.value;
          previousBound = bound;
        }
      }
      const labels = { ...rows[0]!.labels };
      delete labels.__le;
      return { labels, timestamp, value };
    });
    return { type: "vector", samples };
  }

  const overTime = new Set(["sum_over_time", "avg_over_time", "min_over_time", "max_over_time", "count_over_time", "stddev_over_time", "stdvar_over_time", "quantile_over_time", "mad_over_time", "first_over_time", "last_over_time", "present_over_time"]);
  if (overTime.has(name)) {
    const source = matrix(args[name === "quantile_over_time" ? 1 : 0]!, name);
    const q = name === "quantile_over_time" ? scalarAt(0) : 0;
    return { type: "vector", samples: source.map((series) => {
      const values = series.samples.map((sample) => sample.value);
      let value = Number.NaN;
      if (values.length > 0) {
        if (name === "sum_over_time") value = values.reduce((sum, item) => sum + item, 0);
        else if (name === "avg_over_time") value = values.reduce((sum, item) => sum + item, 0) / values.length;
        else if (name === "min_over_time") value = Math.min(...values);
        else if (name === "max_over_time") value = Math.max(...values);
        else if (name === "count_over_time") value = values.length;
        else if (name === "stddev_over_time" || name === "stdvar_over_time") {
          const mean = values.reduce((sum, item) => sum + item, 0) / values.length;
          const variance = values.reduce((sum, item) => sum + (item - mean) ** 2, 0) / values.length;
          value = name === "stddev_over_time" ? Math.sqrt(variance) : variance;
        } else if (name === "quantile_over_time") value = quantile(q, values);
        else if (name === "mad_over_time") {
          const median = quantile(0.5, values);
          value = quantile(0.5, values.map((item) => Math.abs(item - median)));
        }
        else if (name === "first_over_time") value = series.samples[0]!.value;
        else if (name === "last_over_time") value = series.samples.at(-1)!.value;
        else if (name === "present_over_time") value = 1;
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
      const first = points[0]!;
      const last = points.at(-1)!;
      let value = Number.NaN;
      if (name === "changes" || name === "resets") {
        value = 0;
        for (let index = 1; index < points.length; index += 1) {
          if (name === "changes" ? points[index]!.value !== points[index - 1]!.value : points[index]!.value < points[index - 1]!.value) value += 1;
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

function evalAggregate(expression: Extract<Expr, { kind: "aggregate" }>, value: PromQLValue, timestamp: number, evaluate: (node: Expr) => PromQLValue): PromQLValue {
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
    for (const sample of samples) {
      const labels = groupLabels(sample.labels, expression.grouping);
      const group = identity(labels);
      const values = groups.get(group) ?? [];
      values.push(sample);
      groups.set(group, values);
    }
    const output = [...groups.values()].flatMap((values) => values.sort((left, right) => expression.name === "topk" ? right.value - left.value : left.value - right.value).slice(0, k));
    return { type: "vector", samples: output.map((sample) => ({ ...sample, timestamp })) };
  }
  const parameter = expression.parameter ? evaluate(expression.parameter) : undefined;
  const groups = new Map<string, { labels: Record<string, string>; samples: PromQLVectorSample[] }>();
  for (const sample of samples) {
    const labels = groupLabels(sample.labels, expression.grouping);
    const key = identity(labels);
    const group = groups.get(key) ?? { labels, samples: [] };
    group.samples.push(sample);
    groups.set(key, group);
  }
  const output: PromQLVectorSample[] = [];
  for (const group of groups.values()) {
    const values = group.samples.map((sample) => sample.value);
    let value: number;
    switch (expression.name) {
      case "sum": value = values.reduce((sum, item) => sum + item, 0); break;
      case "avg": value = values.reduce((sum, item) => sum + item, 0) / values.length; break;
      case "count": value = values.length; break;
      case "min": value = Math.min(...values); break;
      case "max": value = Math.max(...values); break;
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
        for (const sample of group.samples) counts.set(String(sample.value), (counts.get(String(sample.value)) ?? 0) + 1);
        for (const [labelValue, count] of counts) output.push({ labels: { ...group.labels, [parameter.value]: labelValue }, timestamp, value: count });
        continue;
      }
      default: throw new PromQLExecutionError(`aggregation [${expression.name}] is not supported`);
    }
    output.push({ labels: group.labels, timestamp, value });
  }
  return { type: "vector", samples: output };
}

function evaluate(expression: Expr, context: EvaluationContext, timestamp: number, lookbackMs: number): PromQLValue {
  switch (expression.kind) {
    case "number": return { type: "scalar", value: expression.value };
    case "string": return { type: "string", value: expression.value };
    case "unary": {
      const value = evaluate(expression.expression, context, timestamp, lookbackMs);
      if (value.type === "scalar") return { type: "scalar", value: expression.operator === "-" ? -value.value : value.value };
      if (value.type === "vector") return { type: "vector", samples: value.samples.map((sample) => ({ ...sample, value: expression.operator === "-" ? -sample.value : sample.value })) };
      throw new PromQLExecutionError("unary operators require scalar or instant vector values");
    }
    case "selector": {
      const selectedTime = (expression.atMs ?? timestamp) - expression.offsetMs;
      const series = new Map<string, { labels: Record<string, string>; points: PromQLPoint[] }>();
      const matching = matchingSeries(context, expression.selector);
      for (const group of matching) series.set(identity(group.labels), group);
      if (expression.rangeMs !== undefined) {
        return { type: "matrix", series: [...series.values()].flatMap((group) => {
          const samples = rangeSamples(group.points, selectedTime - expression.rangeMs!, selectedTime);
          return samples.length === 0 ? [] : [{ labels: group.labels, samples, rangeStart: selectedTime - expression.rangeMs!, rangeEnd: selectedTime }];
        }) };
      }
      return { type: "vector", samples: [...series.values()].flatMap((group) => {
        const sample = sampleAt(group.points, selectedTime, lookbackMs);
        return sample ? [{ ...sample, timestamp }] : [];
      }) };
    }
    case "binary": {
      const left = evaluate(expression.left, context, timestamp, lookbackMs);
      const right = evaluate(expression.right, context, timestamp, lookbackMs);
      return evalBinary(expression, left, right, timestamp);
    }
    case "call": return evalFunction(expression.name, expression.args.map((argument) => evaluate(argument, context, timestamp, lookbackMs)), timestamp);
    case "aggregate": return evalAggregate(expression, evaluate(expression.expression, context, timestamp, lookbackMs), timestamp, (node) => evaluate(node, context, timestamp, lookbackMs));
  }
}

export function evaluatePromQL(parsed: unknown, points: PromQLPoint[], timestamp: number, lookbackMs = 5 * 60_000): PromQLValue {
  let context = evaluationContexts.get(points);
  if (!context) {
    const grouped = new Map<string, { labels: Record<string, string>; points: PromQLPoint[] }>();
    for (const point of points) {
      const key = identity(point.labels);
      const series = grouped.get(key) ?? { labels: point.labels, points: [] };
      series.points.push(point);
      grouped.set(key, series);
    }
    const series = [...grouped.values()];
    for (const item of series) item.points.sort((left, right) => left.timestamp - right.timestamp);
    context = { series, selectorCache: new WeakMap() };
    evaluationContexts.set(points, context);
  }
  return evaluate(parsed as Expr, context, timestamp, lookbackMs);
}
