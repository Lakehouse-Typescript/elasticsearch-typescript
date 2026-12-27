import { ownValue } from "./safe-path.js";

export type JsonNumberTokens = Record<string, string[]>;

const sourceNumberTokens = Symbol("source-json-number-tokens");
const jsonNumberPattern = /^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?$/;

type ObjectWithNumberTokens = object & { [sourceNumberTokens]?: JsonNumberTokens };

/** Finds numbers that `String` may write in another way: long ones, tiny ones, and those with an exponent, a final zero or a negative zero. */
const unusualNumber = /(?:[eE][+-]?\d+|\.\d*0|-0|\.0{5}\d*|\d[\d.]{15,})(?=[\s,}\]]|$)/;
const anyNumber = /-?\d[\d.eE+-]*(?=[\s,}\]]|$)/g;

/** Whether `String` writes every number in a JSON text as the text does. Can be false because of the contents of a string. */
function hasOnlyPlainNumbers(text: string): boolean {
  return !unusualNumber.test(text) || text.match(anyNumber)?.every((token) => String(Number(token)) === token) !== false;
}

/** Attaches the tokens of plain numbers to every object, and returns those of `value`. */
function attachPlainNumberTokens(value: object): JsonNumberTokens | undefined {
  const array = Array.isArray(value);
  let tokens: JsonNumberTokens | undefined;
  for (const key of Object.keys(value)) {
    const entry = (value as Record<string, unknown>)[key];
    const prefix = array ? "" : key;
    if (typeof entry === "number") {
      tokens ??= Object.create(null) as JsonNumberTokens;
      (tokens[prefix] ??= []).push(String(entry));
    } else if (entry !== null && typeof entry === "object") {
      const child = attachPlainNumberTokens(entry);
      if (!child) continue;
      tokens ??= Object.create(null) as JsonNumberTokens;
      for (const path of Object.keys(child)) {
        const target = prefix ? path ? `${prefix}.${path}` : prefix : path;
        const result = tokens[target] ??= [];
        for (const token of child[path]!) result.push(token);
      }
    }
  }
  if (tokens && !array) Object.defineProperty(value, sourceNumberTokens, { value: tokens, configurable: true });
  return tokens;
}

export function parseJsonWithNumberTokens(text: string): unknown {
  // Reading the source of every number is slow, and rarely needed to know how it was written.
  if (hasOnlyPlainNumbers(text)) {
    const value = JSON.parse(text) as unknown;
    if (value !== null && typeof value === "object") attachPlainNumberTokens(value);
    return value;
  }
  const pending = new WeakMap<object, JsonNumberTokens>();
  const tokensFor = (parent: object): JsonNumberTokens => {
    let tokens = pending.get(parent);
    if (!tokens) {
      tokens = Object.create(null) as JsonNumberTokens;
      pending.set(parent, tokens);
    }
    return tokens;
  };
  return JSON.parse(text, function (this: object, key: string, value: unknown, context?: { source?: string }) {
    const prefix = Array.isArray(this) ? "" : key;
    if (typeof value === "number" && typeof context?.source === "string") {
      const tokens = tokensFor(this);
      (tokens[prefix] ??= []).push(context.source);
    } else if (value !== null && typeof value === "object") {
      const child = pending.get(value);
      if (child) {
        if (!Array.isArray(value)) attachJsonNumberTokens(value, child);
        const parent = tokensFor(this);
        for (const [path, values] of Object.entries(child)) {
          const target = prefix ? path ? `${prefix}.${path}` : prefix : path;
          const result = parent[target] ??= [];
          for (const token of values) result.push(token);
        }
        pending.delete(value);
      }
    }
    return value;
  }) as unknown;
}

export function attachJsonNumberTokens<T>(value: T, tokens: JsonNumberTokens | undefined): T {
  if (value !== null && typeof value === "object") {
    if (tokens === undefined || Object.keys(tokens).length === 0) {
      delete (value as ObjectWithNumberTokens)[sourceNumberTokens];
    } else {
      Object.defineProperty(value, sourceNumberTokens, { value: cloneJsonNumberTokens(tokens), configurable: true });
    }
  }
  return value;
}

/** Reads one field without cloning the token arrays of every sibling. */
export function fieldNumberTokens(value: object, key: string): readonly string[] | undefined {
  return (value as ObjectWithNumberTokens)[sourceNumberTokens]?.[key];
}

export function jsonNumberTokensFor(value: unknown): JsonNumberTokens | undefined {
  if (value === null || typeof value !== "object") return undefined;
  const tokens = (value as ObjectWithNumberTokens)[sourceNumberTokens];
  return tokens === undefined ? undefined : cloneJsonNumberTokens(tokens);
}

export function cloneJsonNumberTokens(tokens: JsonNumberTokens | undefined): JsonNumberTokens | undefined {
  if (!tokens) return undefined;
  return Object.fromEntries(Object.entries(tokens).map(([path, values]) => [path, [...values]]));
}

export function isJsonNumberTokens(value: unknown): value is JsonNumberTokens {
  if (value === null || typeof value !== "object" || Array.isArray(value)) return false;
  return Object.entries(value).every(([path, tokens]) => path.length > 0
    && Array.isArray(tokens)
    && tokens.every((token) => typeof token === "string" && jsonNumberPattern.test(token)));
}

export function jsonNumberTokensAtPath(tokens: JsonNumberTokens | undefined, path: string): JsonNumberTokens | undefined {
  if (!tokens) return undefined;
  const result: JsonNumberTokens = {};
  const prefix = `${path}.`;
  for (const [field, values] of Object.entries(tokens)) {
    if (field.startsWith(prefix)) result[field.slice(prefix.length)] = [...values];
    else if (field === path) result[""] = [...values];
  }
  return Object.keys(result).length > 0 ? result : undefined;
}

export function filterJsonNumberTokens(value: unknown, tokens: JsonNumberTokens | undefined): JsonNumberTokens | undefined {
  if (!tokens || value === null || typeof value !== "object") return undefined;
  const valuesByPath = new Map<string, number[]>();
  const visit = (current: unknown, path: string): void => {
    if (typeof current === "number") {
      const values = valuesByPath.get(path) ?? [];
      values.push(current);
      valuesByPath.set(path, values);
      return;
    }
    if (current === null || typeof current !== "object") return;
    if (Array.isArray(current)) {
      current.forEach((entry) => visit(entry, path));
      return;
    }
    for (const [key, child] of Object.entries(current)) visit(child, path ? `${path}.${key}` : key);
  };
  visit(value, "");
  const filtered: JsonNumberTokens = {};
  for (const [path, sourceTokens] of Object.entries(tokens)) {
    const values = valuesByPath.get(path);
    if (!values || sourceTokens.length !== values.length) continue;
    if (sourceTokens.every((token, index) => Object.is(Number(token), values[index]))) filtered[path] = [...sourceTokens];
  }
  return Object.keys(filtered).length > 0 ? filtered : undefined;
}

function isUnsafeIntegerToken(token: string): boolean {
  return token.length > 15 && /^-?\d+$/.test(token) && !Number.isSafeInteger(Number(token));
}

export function hasUnsafeIntegerToken(tokens: JsonNumberTokens): boolean {
  return Object.values(tokens).some((values) => values.some(isUnsafeIntegerToken));
}

/** Returns the integer that a number was parsed from, as a BigInt when the number has lost digits. */
export function exactInteger(token: string, value: number): number | bigint {
  return isUnsafeIntegerToken(token) && Number(token) === value ? BigInt(token) : value;
}

/** Match unsafe numbers in order. Coercion can add safe numbers to a field, e.g. "5" in a mixed array. */
export function exactIntegerValues(values: unknown[], tokens: readonly string[] | undefined): unknown[] {
  if (!tokens || !values.some((value) => typeof value === "number" && !Number.isSafeInteger(value))) return values;
  const unsafe = tokens.filter((token) => !Number.isSafeInteger(Number(token)));
  let position = 0;
  const restored = values.map((value) => {
    if (typeof value !== "number" || Number.isSafeInteger(value)) return value;
    const token = unsafe[position++];
    return token === undefined ? value : exactInteger(token, value);
  });
  return position === unsafe.length ? restored : values;
}

/** Attaches `tokens` to a copied source, but only when it holds an integer that a number cannot represent. */
export function attachExactIntegerTokens(source: Record<string, unknown>, tokens: JsonNumberTokens | undefined): void {
  if (tokens && hasUnsafeIntegerToken(tokens)) attachJsonNumberTokens(source, filterJsonNumberTokens(source, tokens));
}

/** Whether an object carries tokens for integers that a number cannot represent. */
export function hasExactIntegers(value: object): boolean {
  const tokens = (value as ObjectWithNumberTokens)[sourceNumberTokens];
  return tokens !== undefined && hasUnsafeIntegerToken(tokens);
}

/** Copies JSON data for a response, with integers beyond the safe range as exact BigInt values. */
export function withExactIntegers(value: unknown): unknown {
  const visit = (current: unknown, path: string, tokens: JsonNumberTokens | undefined): unknown => {
    if (typeof current === "number") {
      const token = tokens && ownValue(tokens, path)?.shift();
      return token === undefined ? current : exactInteger(token, current);
    }
    if (Array.isArray(current)) return current.map((entry) => visit(entry, path, tokens));
    if (current === null || typeof current !== "object") return current;
    const prototype = Object.getPrototypeOf(current) as unknown;
    if (prototype !== Object.prototype && prototype !== null) return current;
    const own = jsonNumberTokensFor(current);
    const prefix = own || !path ? "" : `${path}.`;
    return Object.fromEntries(Object.entries(current).map(([key, child]) => [key, visit(child, `${prefix}${key}`, own ?? tokens)]));
  };
  return visit(value, "", undefined);
}

/** Serialize exact integer values as JSON numbers for REST responses and stored search results. */
export function stringifyJsonWithBigInts(value: unknown, indent?: number): string {
  const json = JSON as typeof JSON & { rawJSON(value: string): unknown };
  return json.stringify(value, (_key, entry: unknown) => {
    if (typeof entry === "bigint") return json.rawJSON(entry.toString());
    return entry !== null && typeof entry === "object" && hasExactIntegers(entry) ? withExactIntegers(entry) : entry;
  }, indent);
}

const exactValueClauses = new Set(["term", "terms", "terms_set", "match", "range", "search_after"]);

/**
 * Keeps the exact digits of large integers in term-level clauses and retriever cursors as strings.
 * Queries travel between nodes as JSON, where neither a number nor a BigInt would survive.
 */
export function withExactQueryIntegers<T>(query: T): T {
  if (query === null || typeof query !== "object" || !hasExactIntegers(query)) return query;
  const render = (value: unknown, exact: boolean): unknown => {
    if (typeof value === "bigint") return exact ? String(value) : Number(value);
    if (Array.isArray(value)) return value.map((entry) => render(entry, exact));
    if (value === null || typeof value !== "object") return value;
    return Object.fromEntries(Object.entries(value).map(([key, child]) =>
      [key, render(child, key !== "script" && (exact || exactValueClauses.has(key)))]));
  };
  return render(withExactIntegers(query), false) as T;
}

export function mergeJsonNumberTokens(
  existing: JsonNumberTokens | undefined,
  partial: unknown,
  incoming: JsonNumberTokens | undefined,
  merged: unknown,
): JsonNumberTokens | undefined {
  const result = cloneJsonNumberTokens(existing) ?? {};
  const replacePath = (path: string): void => {
    for (const field of Object.keys(result)) {
      if (field === path || field.startsWith(`${path}.`)) delete result[field];
    }
    for (const [field, tokens] of Object.entries(incoming ?? {})) {
      if (field === path) result[field] = [...tokens];
      else if (field.startsWith(`${path}.`)) result[field] = [...tokens];
    }
  };
  const visit = (value: unknown, path: string): void => {
    if (value === null || typeof value !== "object" || Array.isArray(value)) {
      replacePath(path);
      return;
    }
    for (const [key, child] of Object.entries(value)) {
      const childPath = path ? `${path}.${key}` : key;
      if (child !== null && typeof child === "object" && !Array.isArray(child)) visit(child, childPath);
      else replacePath(childPath);
    }
  };
  if (partial !== null && typeof partial === "object" && !Array.isArray(partial)) {
    for (const [key, child] of Object.entries(partial)) {
      if (child !== null && typeof child === "object" && !Array.isArray(child)) visit(child, key);
      else replacePath(key);
    }
  }
  return filterJsonNumberTokens(merged, result);
}
