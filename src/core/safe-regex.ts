import { RE2JS } from "re2js";
import { badRequest } from "./errors.js";

const compiled = new Map<string, RegExp>();
const MAX_PATTERN_LENGTH = 65_536;
const MAX_CACHED_PATTERNS = 128;

class SafeRegex extends RegExp {
  readonly #pattern: RE2JS;

  constructor(pattern: string, flags: string) {
    super("(?:)", flags);
    const options = (flags.includes("i") ? RE2JS.CASE_INSENSITIVE : 0)
      | (flags.includes("m") ? RE2JS.MULTILINE : 0)
      | (flags.includes("s") ? RE2JS.DOTALL : 0);
    this.#pattern = RE2JS.compile(pattern, options);
  }

  override test(input: string): boolean {
    return this.global || this.sticky ? this.exec(input) !== null : this.#pattern.test(input);
  }

  override exec(input: string): RegExpExecArray | null {
    const start = this.global || this.sticky ? this.lastIndex : 0;
    const matcher = this.#pattern.matcher(input);
    if (start > input.length || !matcher.find(start) || (this.sticky && matcher.start() !== start)) {
      if (this.global || this.sticky) this.lastIndex = 0;
      return null;
    }
    const result = Array.from({ length: matcher.groupCount() + 1 }, (_, index) => matcher.group(index) ?? undefined) as unknown as RegExpExecArray;
    result.index = matcher.start();
    result.input = input;
    const names = this.#pattern.namedGroups();
    if (Object.keys(names).length > 0) {
      result.groups = Object.fromEntries(Object.entries(names).map(([name, index]) => [name, result[index]])) as Record<string, string>;
    }
    if (this.hasIndices) {
      const indices = Array.from({ length: result.length }, (_, index) =>
        matcher.start(index) < 0 ? undefined : [matcher.start(index), matcher.end(index)] as [number, number]) as RegExpIndicesArray;
      if (result.groups) indices.groups = Object.fromEntries(Object.entries(names).map(([name, index]) => [name, indices[index]])) as Record<string, [number, number]>;
      result.indices = indices;
    }
    if (this.global || this.sticky) this.lastIndex = matcher.end();
    return result;
  }
}

export function compileSafeRegex(pattern: string, flags = "u", label = "regular expression"): RegExp {
  if (pattern.length > MAX_PATTERN_LENGTH) throw badRequest(`${label} exceeds the maximum length`);
  const cacheable = !flags.includes("g") && !flags.includes("y");
  const key = JSON.stringify([pattern, flags]);
  const cached = cacheable ? compiled.get(key) : undefined;
  if (cached) {
    compiled.delete(key);
    compiled.set(key, cached);
    return cached;
  }
  let expression: RegExp;
  try {
    expression = new SafeRegex(pattern, flags.includes("u") ? flags : `${flags}u`);
  } catch {
    throw badRequest(`${label} is invalid or uses unsupported syntax`);
  }
  if (cacheable) {
    if (compiled.size >= MAX_CACHED_PATTERNS) compiled.delete(compiled.keys().next().value!);
    compiled.set(key, expression);
  }
  return expression;
}
