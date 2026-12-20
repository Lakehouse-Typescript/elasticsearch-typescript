export type JsonNumberTokens = Record<string, string[]>;

const sourceNumberTokens = Symbol("source-json-number-tokens");
const jsonNumberWrappers = new WeakMap<object, string>();
const jsonNumberPattern = /^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?$/;

type ObjectWithNumberTokens = object & { [sourceNumberTokens]?: JsonNumberTokens };

export function parseJsonWithNumberTokens(text: string): unknown {
  const parsed = JSON.parse(text, (_key, value: unknown, context?: { source?: string }) => {
    if (typeof value !== "number" || typeof context?.source !== "string") return value;
    const wrapper = Object.create(null) as object;
    jsonNumberWrappers.set(wrapper, context.source);
    return wrapper;
  }) as unknown;
  const mergeTokens = (target: JsonNumberTokens, source: JsonNumberTokens, prefix = ""): void => {
    for (const [path, values] of Object.entries(source)) {
      const targetPath = prefix ? path ? `${prefix}.${path}` : prefix : path;
      (target[targetPath] ??= []).push(...values);
    }
  };
  const restore = (value: unknown): { value: unknown; tokens: JsonNumberTokens } => {
    if (value === null || typeof value !== "object") return { value, tokens: {} };
    const numberToken = jsonNumberWrappers.get(value);
    if (numberToken !== undefined) {
      return { value: Number(numberToken), tokens: { "": [numberToken] } };
    }
    if (Array.isArray(value)) {
      const tokens: JsonNumberTokens = {};
      for (let index = 0; index < value.length; index += 1) {
        const restored = restore(value[index]);
        value[index] = restored.value;
        mergeTokens(tokens, restored.tokens);
      }
      return { value, tokens };
    }
    const tokens: JsonNumberTokens = {};
    for (const [key, child] of Object.entries(value)) {
      const restored = restore(child);
      (value as Record<string, unknown>)[key] = restored.value;
      mergeTokens(tokens, restored.tokens, key);
    }
    attachJsonNumberTokens(value, tokens);
    return { value, tokens };
  };
  return restore(parsed).value;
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
