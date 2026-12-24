import { badRequest } from "./errors.js";

const UNSAFE_PATH_SEGMENTS = new Set(["__proto__", "constructor", "prototype"]);

export function isSafePathSegment(segment: string): boolean {
  return !UNSAFE_PATH_SEGMENTS.has(segment);
}

export function safePathSegments(
  path: string,
  options: { allowEmpty?: boolean; emptyPathMessage?: string } = {},
): string[] {
  const segments = path.split(".").filter(Boolean);
  if (segments.length === 0 && !options.allowEmpty) {
    throw badRequest(options.emptyPathMessage ?? "field path must not be empty");
  }
  if (segments.some((segment) => !isSafePathSegment(segment))) {
    throw badRequest("field paths must not contain [__proto__], [constructor], or [prototype]");
  }
  return segments;
}

/** Reads an own property, so a field named `constructor` or `toString` never resolves to `Object.prototype`. */
export function ownValue<T>(record: Readonly<Record<string, T>>, key: string): T | undefined {
  return Object.hasOwn(record, key) ? record[key] : undefined;
}

export function setOwnValue(target: Record<string, unknown>, key: string, value: unknown): void {
  if (!isSafePathSegment(key)) {
    throw badRequest("field names must not contain [__proto__], [constructor], or [prototype]");
  }
  Object.defineProperty(target, key, {
    configurable: true,
    enumerable: true,
    value,
    writable: true,
  });
}

export function setSafePathValue<T>(
  target: Record<string, unknown>,
  path: string,
  value: T,
  options: { cloneValue?: (value: T) => T; emptyPathMessage?: string } = {},
): void {
  const segments = safePathSegments(
    path,
    options.emptyPathMessage === undefined ? {} : { emptyPathMessage: options.emptyPathMessage },
  );

  let current = target;
  for (const segment of segments.slice(0, -1)) {
    const existing = Object.hasOwn(current, segment) ? current[segment] : undefined;
    if (existing === null || typeof existing !== "object" || Array.isArray(existing)) {
      setOwnValue(current, segment, {});
    }
    current = current[segment] as Record<string, unknown>;
  }
  setOwnValue(current, segments.at(-1)!, options.cloneValue ? options.cloneValue(value) : value);
}
