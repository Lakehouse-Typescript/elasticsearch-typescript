import { types } from "node:util";

const unsupported = Symbol("unsupported structured value");

export function cloneJsonData<T>(value: T): T {
  // Strings are immutable, so only containers need copying for JSON data.
  const copies = new WeakMap<object, object>();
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
    const existing = copies.get(item);
    if (existing) return existing;
    const result = array ? new Array<unknown>(item.length) : {};
    copies.set(item, result);
    for (const key of Object.keys(item)) {
      const descriptor = Object.getOwnPropertyDescriptor(item, key)!;
      if (!("value" in descriptor)) throw unsupported;
      const entry = copy(descriptor.value);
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
