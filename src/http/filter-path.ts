/**
 * Response filtering for the `filter_path` REST parameter.
 *
 * Paths are dot-separated. `*` matches part or all of one field name, `**` matches any number of
 * levels, and a leading `-` excludes a path. Exclusions are applied first, then inclusions. Arrays
 * are transparent: a path addresses the fields of the objects inside an array, not its positions.
 * Field names that themselves contain dots, such as `docs.count` in CAT JSON output, also match the
 * equivalent multi-level path.
 */

type Segments = readonly string[];

export interface FilterPath {
  readonly includes: readonly Segments[];
  readonly excludes: readonly Segments[];
}

export function parseFilterPath(value: string | null): FilterPath | undefined {
  if (value === null) return undefined;
  const includes: Segments[] = [];
  const excludes: Segments[] = [];
  for (const raw of value.split(",")) {
    const expression = raw.trim();
    if (!expression) continue;
    const excluded = expression.startsWith("-");
    const segments = (excluded ? expression.slice(1) : expression).split(".").filter(Boolean);
    if (segments.length === 0) continue;
    (excluded ? excludes : includes).push(segments);
  }
  return includes.length === 0 && excludes.length === 0 ? undefined : { includes, excludes };
}

export function applyFilterPath(value: unknown, filter: FilterPath): unknown {
  const empty = Array.isArray(value) ? [] : {};
  const excluded = filter.excludes.length === 0 ? value : exclude(value, filter.excludes);
  if (filter.includes.length === 0) return excluded ?? empty;
  return include(excluded, filter.includes) ?? empty;
}

function isComplete(segments: Segments): boolean {
  return segments.every((segment) => segment === "**");
}

function segmentMatches(pattern: string, name: string): boolean {
  if (pattern === "*" || pattern === name) return true;
  if (!pattern.includes("*")) return false;
  const parts = pattern.split("*");
  const first = parts[0]!;
  const last = parts.at(-1)!;
  if (!name.startsWith(first) || name.length < first.length + last.length || !name.endsWith(last)) return false;
  let offset = first.length;
  for (const part of parts.slice(1, -1)) {
    const found = name.indexOf(part, offset);
    if (found === -1 || found + part.length > name.length - last.length) return false;
    offset = found + part.length;
  }
  return true;
}

/** Returns the pattern remainders that apply below a field called `name`. */
function advance(patterns: readonly Segments[], name: string): Segments[] {
  const next: Segments[] = [];
  const visit = (pattern: Segments): void => {
    const [head, ...rest] = pattern;
    if (head === undefined) return;
    if (head === "**") {
      next.push(pattern);
      visit(rest);
    } else if (segmentMatches(head, name)) {
      next.push(rest);
    }
  };
  for (const pattern of patterns) visit(pattern);
  return next;
}

function advanceField(patterns: readonly Segments[], key: string): Segments[] {
  const next = advance(patterns, key);
  if (key.includes(".")) {
    let dotted: Segments[] = [...patterns];
    for (const part of key.split(".")) {
      dotted = advance(dotted, part);
      if (dotted.length === 0) break;
    }
    next.push(...dotted);
  }
  return next;
}

/** Objects that serialize as JSON objects field by field; anything else (Date, Buffer, ...) is a leaf. */
function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (value === null || typeof value !== "object" || Array.isArray(value)) return false;
  const prototype = Object.getPrototypeOf(value) as unknown;
  return prototype === Object.prototype || prototype === null;
}

function include(value: unknown, patterns: readonly Segments[]): unknown {
  if (patterns.some(isComplete)) return value;
  if (Array.isArray(value)) {
    const items = value.flatMap((item) => {
      const filtered = include(item, patterns);
      return filtered === undefined ? [] : [filtered];
    });
    return items.length === 0 ? undefined : items;
  }
  if (!isPlainObject(value)) return undefined;
  const result: Array<[string, unknown]> = [];
  for (const [key, child] of Object.entries(value)) {
    const next = advanceField(patterns, key);
    if (next.length === 0) continue;
    const filtered = include(child, next);
    if (filtered === undefined) continue;
    result.push([key, filtered]);
  }
  return result.length > 0 ? Object.fromEntries(result) : undefined;
}

function exclude(value: unknown, patterns: readonly Segments[]): unknown {
  if (patterns.some((pattern) => pattern.length === 0)) return undefined;
  if (Array.isArray(value)) {
    return value.flatMap((item) => {
      const filtered = exclude(item, patterns);
      return filtered === undefined ? [] : [filtered];
    });
  }
  if (!isPlainObject(value)) return value;
  const result: Array<[string, unknown]> = [];
  for (const [key, child] of Object.entries(value)) {
    const next = advanceField(patterns, key);
    if (next.length === 0) {
      result.push([key, child]);
      continue;
    }
    const filtered = exclude(child, next);
    if (filtered !== undefined) result.push([key, filtered]);
  }
  return Object.fromEntries(result);
}
