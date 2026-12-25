/** Matches `*` against any run of characters, dots included, as Elasticsearch does for `_source` paths. */
function matchesPath(pattern: string, path: string): boolean {
  let patternIndex = 0;
  let pathIndex = 0;
  let starIndex = -1;
  let starPathIndex = 0;
  while (pathIndex < path.length) {
    if (pattern[patternIndex] === "*") {
      starIndex = patternIndex;
      starPathIndex = pathIndex;
      patternIndex += 1;
    } else if (pattern[patternIndex] === path[pathIndex]) {
      patternIndex += 1;
      pathIndex += 1;
    } else if (starIndex >= 0) {
      starPathIndex += 1;
      pathIndex = starPathIndex;
      patternIndex = starIndex + 1;
    } else {
      return false;
    }
  }
  while (pattern[patternIndex] === "*") patternIndex += 1;
  return patternIndex === pattern.length;
}

/**
 * Returns a copy of a document source with only the requested fields.
 *
 * A pattern that matches an object covers everything below it, exclusions win over inclusions, and
 * no `includes` means every field. Arrays keep their shape: a path addresses the fields of the
 * objects inside an array, and objects left without any field are dropped from it.
 */
function pathAndParents(prefix: string, name: string): string[] {
  const segments = name.split(".");
  return segments.map((_, index) => prefix + segments.slice(0, index + 1).join("."));
}

export function filterSource(
  source: Record<string, unknown>,
  includes: readonly string[],
  excludes: readonly string[],
): Record<string, unknown> {
  const matches = (patterns: readonly string[], path: string): boolean =>
    patterns.some((pattern) => matchesPath(pattern, path));

  const filterValue = (value: unknown, path: string, included: boolean): unknown => {
    if (Array.isArray(value)) {
      const items = value.flatMap((item) => {
        const filtered = filterValue(item, path, included);
        return filtered === undefined ? [] : [filtered];
      });
      return included || items.length > 0 ? items : undefined;
    }
    if (value !== null && typeof value === "object") {
      const child = filterObject(value as Record<string, unknown>, `${path}.`, included);
      return included || Object.keys(child).length > 0 ? child : undefined;
    }
    return included ? value : undefined;
  };

  const filterObject = (object: Record<string, unknown>, prefix: string, included: boolean): Record<string, unknown> =>
    Object.fromEntries(Object.entries(object).flatMap(([name, value]) => {
      const path = `${prefix}${name}`;
      // `log` also selects `{"log.level": …}`, which holds the same object.
      const paths = name.includes(".") ? pathAndParents(prefix, name) : [path];
      if (paths.some((candidate) => matches(excludes, candidate))) return [];
      const filtered = filterValue(value, path, included || paths.some((candidate) => matches(includes, candidate)));
      return filtered === undefined ? [] : [[name, filtered] as const];
    }));

  return filterObject(source, "", includes.length === 0);
}
