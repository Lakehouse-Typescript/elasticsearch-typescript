import { types } from "node:util";

const unsupported = Symbol("unsupported structured value");

function cloneJson<T>(value: T, mayHaveGetters: boolean): T {
  // Strings are immutable, so only containers need copying for JSON data. Most documents are a single one.
  let rootCopy: object | undefined;
  let copies: WeakMap<object, object> | undefined;
  const copy = (item: unknown): unknown => {
    if (item === null || typeof item !== "object") {
      if (typeof item === "function" || typeof item === "symbol") throw unsupported;
      return item;
    }
    if (types.isProxy(item)) throw unsupported;
    const prototype = Object.getPrototypeOf(item) as object | null;
    const array = Array.isArray(item);
    if (array ? prototype !== Array.prototype : prototype !== Object.prototype && prototype !== null) throw unsupported;
    // Native cloning handles very large arrays more efficiently.
    if (array && item.length > 10_000) throw unsupported;
    const existing = item === value ? rootCopy : copies?.get(item);
    if (existing) return existing;
    const result = array ? new Array<unknown>(item.length) : {};
    if (item === value) rootCopy = result;
    else (copies ??= new WeakMap()).set(item, result);
    for (const key of Object.keys(item)) {
      // Structured cloning reads a getter as well, and it must run only once.
      if (mayHaveGetters && !("value" in Object.getOwnPropertyDescriptor(item, key)!)) throw unsupported;
      const entry = copy((item as Record<string, unknown>)[key]);
      if (key === "__proto__") Object.defineProperty(result, key, { value: entry, enumerable: true, configurable: true, writable: true });
      else (result as Record<string, unknown>)[key] = entry;
    }
    return result;
  };
  try {
    return copy(value) as T;
  } catch (error) {
    if (error !== unsupported) throw error;
    return structuredClone(value);
  }
}

export function cloneJsonData<T>(value: T): T {
  return cloneJson(value, true);
}

/** Like `cloneJsonData`, for a stored document. It was copied when it was written, so it has no getters. */
export function cloneStoredJson<T>(value: T): T {
  return cloneJson(value, false);
}
