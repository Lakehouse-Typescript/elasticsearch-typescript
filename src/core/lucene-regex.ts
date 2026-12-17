import { badRequest } from "./errors.js";

type CharacterRange = readonly [number, number];

type RegexNode =
  | { kind: "empty" | "epsilon" | "anystring"; key: string }
  | { kind: "characters"; ranges: CharacterRange[]; key: string }
  | { kind: "union" | "intersection" | "concatenation"; terms: RegexNode[]; key: string }
  | { kind: "complement" | "repeat"; child: RegexNode; key: string };

interface AutomatonTransition {
  minimum: number;
  maximum: number;
  target: number;
}

interface AutomatonState {
  node: RegexNode;
  accepting: boolean;
  transitions: AutomatonTransition[];
}

const EMPTY: RegexNode = { kind: "empty", key: "E" };
const EPSILON: RegexNode = { kind: "epsilon", key: "1" };
const ANYSTRING: RegexNode = { kind: "anystring", key: "@" };
const MAX_CODE_POINT = 0x10ffff;
const MAX_REGEX_LENGTH = 512;

function characterSet(ranges: CharacterRange[]): RegexNode {
  const ordered = ranges
    .filter(([minimum, maximum]) => minimum <= maximum)
    .map(([minimum, maximum]) => [Math.max(0, minimum), Math.min(MAX_CODE_POINT, maximum)] as const)
    .sort((left, right) => left[0] - right[0] || left[1] - right[1]);
  const merged: Array<[number, number]> = [];
  for (const [minimum, maximum] of ordered) {
    const previous = merged.at(-1);
    if (previous && minimum <= previous[1] + 1) previous[1] = Math.max(previous[1], maximum);
    else merged.push([minimum, maximum]);
  }
  if (merged.length === 0) return EMPTY;
  const key = "C" + merged.map(([minimum, maximum]) => minimum + "-" + maximum).join(",");
  return { kind: "characters", ranges: merged, key };
}

function complementSet(ranges: CharacterRange[]): CharacterRange[] {
  const normalized = characterSet(ranges);
  const source = normalized.kind === "characters" ? normalized.ranges : [];
  const result: Array<[number, number]> = [];
  let next = 0;
  for (const [minimum, maximum] of source) {
    if (next < minimum) result.push([next, minimum - 1]);
    next = Math.max(next, maximum + 1);
  }
  if (next <= MAX_CODE_POINT) result.push([next, MAX_CODE_POINT]);
  return result;
}

function union(terms: RegexNode[]): RegexNode {
  const flattened = terms.flatMap((term) => term.kind === "union" ? term.terms : [term])
    .filter((term) => term.kind !== "empty");
  if (flattened.some((term) => term.kind === "anystring")) return ANYSTRING;
  const characterRanges = flattened.filter((term): term is Extract<RegexNode, { kind: "characters" }> => term.kind === "characters");
  const otherTerms: RegexNode[] = flattened.filter((term) => term.kind !== "characters");
  if (characterRanges.length > 0) otherTerms.push(characterSet(characterRanges.flatMap((term) => term.ranges)));
  const unique = [...new Map(otherTerms.map((term) => [term.key, term])).values()].sort((left, right) => left.key.localeCompare(right.key));
  if (unique.length === 0) return EMPTY;
  if (unique.length === 1) return unique[0]!;
  return { kind: "union", terms: unique, key: "U(" + unique.map((term) => term.key).join(",") + ")" };
}

function intersection(terms: RegexNode[]): RegexNode {
  const flattened = terms.flatMap((term) => term.kind === "intersection" ? term.terms : [term]);
  if (flattened.some((term) => term.kind === "empty")) return EMPTY;
  const effective = flattened.filter((term) => term.kind !== "anystring");
  const characterRanges = effective.filter((term): term is Extract<RegexNode, { kind: "characters" }> => term.kind === "characters");
  const otherTerms: RegexNode[] = effective.filter((term) => term.kind !== "characters");
  if (characterRanges.length > 0) {
    let current = characterRanges[0]!.ranges;
    for (const next of characterRanges.slice(1)) {
      const intersections: CharacterRange[] = [];
      for (const [leftMinimum, leftMaximum] of current) {
        for (const [rightMinimum, rightMaximum] of next.ranges) {
          const minimum = Math.max(leftMinimum, rightMinimum);
          const maximum = Math.min(leftMaximum, rightMaximum);
          if (minimum <= maximum) intersections.push([minimum, maximum]);
        }
      }
      current = intersections;
    }
    const characters = characterSet(current);
    if (characters.kind === "empty") return EMPTY;
    otherTerms.push(characters);
  }
  const unique = [...new Map(otherTerms.map((term) => [term.key, term])).values()].sort((left, right) => left.key.localeCompare(right.key));
  if (unique.some((term) => unique.some((other) => other.kind === "complement" && other.child.key === term.key))) return EMPTY;
  if (unique.length === 0) return ANYSTRING;
  if (unique.length === 1) return unique[0]!;
  return { kind: "intersection", terms: unique, key: "I(" + unique.map((term) => term.key).join(",") + ")" };
}

function concatenate(terms: RegexNode[]): RegexNode {
  const flattened = terms.flatMap((term) => term.kind === "concatenation" ? term.terms : [term]);
  if (flattened.some((term) => term.kind === "empty")) return EMPTY;
  const effective = flattened.filter((term) => term.kind !== "epsilon");
  if (effective.length === 0) return EPSILON;
  if (effective.length === 1) return effective[0]!;
  return { kind: "concatenation", terms: effective, key: "S(" + effective.map((term) => term.key).join(",") + ")" };
}

function complement(term: RegexNode): RegexNode {
  if (term.kind === "complement") return term.child;
  return { kind: "complement", child: term, key: "N(" + term.key + ")" };
}

function repeat(term: RegexNode): RegexNode {
  if (term.kind === "empty" || term.kind === "epsilon") return EPSILON;
  if (term.kind === "repeat") return term;
  return { kind: "repeat", child: term, key: "R(" + term.key + ")" };
}

function optional(term: RegexNode): RegexNode {
  return union([EPSILON, term]);
}

function characterExpression(codePoint: number): RegexNode {
  return characterSet([[codePoint, codePoint]]);
}

function predefinedCharacters(name: string): CharacterRange[] {
  if (name === "d" || name === "D") {
    const digits: CharacterRange[] = [[48, 57]];
    return name === "d" ? digits : complementSet(digits);
  }
  if (name === "s" || name === "S") {
    const whitespace: CharacterRange[] = [[9, 10], [13, 13], [32, 32]];
    return name === "s" ? whitespace : complementSet(whitespace);
  }
  if (name === "w" || name === "W") {
    const word: CharacterRange[] = [[48, 57], [65, 90], [95, 95], [97, 122]];
    return name === "w" ? word : complementSet(word);
  }
  return [];
}

class LuceneRegexParser {
  readonly #characters: string[];
  readonly #flags: ReadonlySet<string>;
  readonly #maximumStates: number;
  #position = 0;
  #expansionWork = 0;

  constructor(pattern: string, flags: ReadonlySet<string>, maximumStates: number, maximumLength = MAX_REGEX_LENGTH) {
    if (pattern.length > maximumLength) {
      throw badRequest("completion suggester [regex] must not exceed [" + maximumLength + "] characters");
    }
    this.#characters = Array.from(pattern);
    this.#flags = flags;
    this.#maximumStates = maximumStates;
  }

  parse(): RegexNode {
    if (this.#characters.length === 0) this.#fail("must not be empty");
    const result = this.#parseUnion();
    if (this.#position !== this.#characters.length) this.#fail("contains an unexpected character");
    return result;
  }

  #parseUnion(): RegexNode {
    const terms = [this.#parseIntersection()];
    while (this.#peek() === "|") {
      this.#position += 1;
      terms.push(this.#parseIntersection());
    }
    return union(terms);
  }

  #parseIntersection(): RegexNode {
    const terms = [this.#parseConcatenation()];
    while (this.#flags.has("INTERSECTION") && this.#peek() === "&") {
      this.#position += 1;
      terms.push(this.#parseConcatenation());
    }
    return intersection(terms);
  }

  #parseConcatenation(): RegexNode {
    const terms: RegexNode[] = [];
    while (this.#position < this.#characters.length) {
      const current = this.#peek();
      if (current === ")" || current === "|" || this.#flags.has("INTERSECTION") && current === "&") break;
      terms.push(this.#parseRepeat());
    }
    if (terms.length === 0) this.#fail("contains an empty expression");
    return concatenate(terms);
  }

  #parseRepeat(): RegexNode {
    let expression = this.#parseComplex();
    while (this.#position < this.#characters.length) {
      const operator = this.#peek();
      if (operator === "?") {
        this.#position += 1;
        expression = optional(expression);
      } else if (operator === "*") {
        this.#position += 1;
        expression = repeat(expression);
      } else if (operator === "+") {
        this.#position += 1;
        this.#chargeExpansion(expression.key.length * 2);
        expression = concatenate([expression, repeat(expression)]);
      } else if (operator === "{") {
        expression = this.#parseRepetition(expression);
      } else {
        break;
      }
    }
    return expression;
  }

  #parseRepetition(expression: RegexNode): RegexNode {
    this.#position += 1;
    const minimumText = this.#readDigits();
    if (minimumText.length === 0) this.#fail("contains an invalid repetition range");
    let maximumText: string | undefined;
    if (this.#peek() === ",") {
      this.#position += 1;
      maximumText = this.#readDigits();
    } else {
      maximumText = minimumText;
    }
    if (this.#peek() !== "}") this.#fail("contains an invalid repetition range");
    this.#position += 1;
    const minimum = Number(minimumText);
    const maximum = maximumText === undefined || maximumText.length === 0 ? undefined : Number(maximumText);
    if (!Number.isSafeInteger(minimum) || minimum > this.#maximumStates
      || maximum !== undefined && (!Number.isSafeInteger(maximum) || maximum < minimum || maximum > this.#maximumStates)) {
      this.#tooComplex();
    }
    const expandedCount = maximum ?? minimum + 1;
    if (expandedCount > 128) this.#tooComplex();
    this.#chargeExpansion((expression.key.length + 8) * expandedCount);
    const required = Array.from({ length: minimum }, () => expression);
    if (maximum === undefined) return concatenate([...required, repeat(expression)]);
    return concatenate([...required, ...Array.from({ length: maximum - minimum }, () => optional(expression))]);
  }

  #chargeExpansion(work: number): void {
    this.#expansionWork += work;
    if (this.#expansionWork > 16_384) this.#tooComplex();
  }

  #parseComplex(): RegexNode {
    if (this.#flags.has("COMPLEMENT") && this.#peek() === "~") {
      this.#position += 1;
      return complement(this.#parseComplex());
    }
    return this.#parseSimple();
  }

  #parseSimple(): RegexNode {
    const character = this.#peek();
    if (character === undefined) this.#fail("contains an incomplete expression");
    if (character === "(") {
      this.#position += 1;
      let expression: RegexNode;
      if (this.#peek() === ")") expression = EPSILON;
      else expression = this.#parseUnion();
      if (this.#peek() !== ")") this.#fail("contains an unclosed group");
      this.#position += 1;
      return expression;
    }
    if (character === "[") return this.#parseCharacterClass();
    if (character === String.fromCharCode(34)) return this.#parseQuotedString();
    if (character === ".") {
      this.#position += 1;
      return characterSet([[0, MAX_CODE_POINT]]);
    }
    if (character === "#" && this.#flags.has("EMPTY")) {
      this.#position += 1;
      return EMPTY;
    }
    if (character === "@" && this.#flags.has("ANYSTRING")) {
      this.#position += 1;
      return ANYSTRING;
    }
    if (character === "<" && this.#flags.has("INTERVAL")) return this.#parseInterval();
    if (character === "\\") return this.#parseEscapedCharacter();
    if ("?*+{}]|)".includes(character) || this.#flags.has("INTERSECTION") && character === "&") {
      this.#fail("contains an operator without a left expression");
    }
    if (character === "~" && this.#flags.has("COMPLEMENT")) this.#fail("contains an incomplete complement");
    if (character === "#" && this.#flags.has("EMPTY") || character === "@" && this.#flags.has("ANYSTRING")) {
      this.#fail("contains an incomplete expression");
    }
    this.#position += 1;
    return characterExpression(character.codePointAt(0)!);
  }

  #parseQuotedString(): RegexNode {
    this.#position += 1;
    const terms: RegexNode[] = [];
    while (this.#position < this.#characters.length && this.#peek() !== String.fromCharCode(34)) {
      let character = this.#characters[this.#position++]!;
      if (character === "\\" && this.#position < this.#characters.length) {
        character = this.#characters[this.#position++]!;
      }
      terms.push(characterExpression(character.codePointAt(0)!));
    }
    if (this.#peek() !== String.fromCharCode(34)) this.#fail("contains an unclosed quoted string");
    this.#position += 1;
    return concatenate(terms);
  }

  #parseEscapedCharacter(): RegexNode {
    this.#position += 1;
    const escaped = this.#peek();
    if (escaped === undefined) this.#fail("ends with an incomplete escape");
    this.#position += 1;
    const predefined = predefinedCharacters(escaped);
    return predefined.length > 0 ? characterSet(predefined) : characterExpression(escaped.codePointAt(0)!);
  }

  #parseCharacterClass(): RegexNode {
    this.#position += 1;
    const negated = this.#peek() === "^";
    if (negated) this.#position += 1;
    const ranges: CharacterRange[] = [];
    let first = true;
    while (this.#position < this.#characters.length && this.#peek() !== "]") {
      const current = this.#readClassCharacter(first);
      first = false;
      if (current.literal !== undefined && this.#peek() === "-" && this.#characters[this.#position + 1] !== "]"
        && this.#characters[this.#position + 1] !== undefined) {
        this.#position += 1;
        const end = this.#readClassCharacter(false);
        if (end.literal === undefined || end.literal < current.literal) this.#fail("contains an invalid character range");
        ranges.push([current.literal, end.literal]);
      } else {
        ranges.push(...current.ranges);
      }
    }
    if (this.#peek() !== "]") this.#fail("contains an unclosed character class");
    this.#position += 1;
    if (ranges.length === 0) this.#fail("contains an empty character class");
    return characterSet(negated ? complementSet(ranges) : ranges);
  }

  #readClassCharacter(first: boolean): { ranges: CharacterRange[]; literal?: number } {
    const character = this.#peek();
    if (character === undefined) this.#fail("contains an incomplete character class");
    this.#position += 1;
    if (character === "\\" && this.#position < this.#characters.length) {
      const escaped = this.#characters[this.#position++]!;
      const predefined = predefinedCharacters(escaped);
      return predefined.length > 0 ? { ranges: predefined } : { ranges: [[escaped.codePointAt(0)!, escaped.codePointAt(0)!]], literal: escaped.codePointAt(0)! };
    }
    if (character === "-" && !first) {
      const value = character.codePointAt(0)!;
      return { ranges: [[value, value]], literal: value };
    }
    const value = character.codePointAt(0)!;
    return { ranges: [[value, value]], literal: value };
  }

  #parseInterval(): RegexNode {
    const remaining = this.#characters.slice(this.#position).join("");
    const match = /^<(\d+)-(\d+)>/u.exec(remaining);
    if (!match) this.#fail("contains an invalid numeric interval");
    const startText = match[1]!;
    const endText = match[2]!;
    const start = Number(startText);
    const end = Number(endText);
    if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end) || end < start) {
      this.#fail("contains an invalid numeric interval");
    }
    if (end - start + 1 > this.#maximumStates) this.#tooComplex();
    this.#position += Array.from(match[0]).length;
    const width = startText.length;
    const alternatives = Array.from({ length: end - start + 1 }, (_, offset) =>
      Array.from(String(start + offset).padStart(width, "0"), (digit) => characterExpression(digit.codePointAt(0)!))
        .reduce<RegexNode>((expression, character) => concatenate([expression, character]), EPSILON));
    return union(alternatives);
  }

  #readDigits(): string {
    const start = this.#position;
    while (this.#peek() !== undefined && /[0-9]/u.test(this.#peek()!)) this.#position += 1;
    return this.#characters.slice(start, this.#position).join("");
  }

  #peek(): string | undefined {
    return this.#characters[this.#position];
  }

  #fail(message: string): never {
    throw badRequest("completion suggester has an invalid [regex]: " + message);
  }

  #tooComplex(): never {
    throw badRequest("completion suggester [regex] exceeded [max_determinized_states]");
  }
}

function nullable(node: RegexNode, cache: Map<string, boolean>): boolean {
  const cached = cache.get(node.key);
  if (cached !== undefined) return cached;
  let result: boolean;
  switch (node.kind) {
    case "empty":
    case "characters":
      result = false;
      break;
    case "epsilon":
    case "anystring":
    case "repeat":
      result = true;
      break;
    case "union":
      result = node.terms.some((term) => nullable(term, cache));
      break;
    case "intersection":
    case "concatenation":
      result = node.terms.every((term) => nullable(term, cache));
      break;
    case "complement":
      result = !nullable(node.child, cache);
      break;
  }
  cache.set(node.key, result);
  return result;
}

function derive(node: RegexNode, codePoint: number, cache: Map<string, RegexNode>): RegexNode {
  const memoKey = node.key + ":" + codePoint;
  const cached = cache.get(memoKey);
  if (cached) return cached;
  let result: RegexNode;
  switch (node.kind) {
    case "empty":
    case "epsilon":
      result = EMPTY;
      break;
    case "characters":
      result = node.ranges.some(([minimum, maximum]) => minimum <= codePoint && codePoint <= maximum) ? EPSILON : EMPTY;
      break;
    case "anystring":
      result = ANYSTRING;
      break;
    case "union":
      result = union(node.terms.map((term) => derive(term, codePoint, cache)));
      break;
    case "intersection":
      result = intersection(node.terms.map((term) => derive(term, codePoint, cache)));
      break;
    case "complement":
      result = complement(derive(node.child, codePoint, cache));
      break;
    case "repeat":
      result = concatenate([derive(node.child, codePoint, cache), node]);
      break;
    case "concatenation": {
      const alternatives: RegexNode[] = [];
      const nullability = new Map<string, boolean>();
      for (let position = 0; position < node.terms.length; position += 1) {
        alternatives.push(concatenate([
          derive(node.terms[position]!, codePoint, cache),
          ...node.terms.slice(position + 1),
        ]));
        if (!nullable(node.terms[position]!, nullability)) break;
      }
      result = union(alternatives);
      break;
    }
  }
  cache.set(memoKey, result);
  return result;
}

function collectCharacterBoundaries(node: RegexNode, boundaries: Set<number>): void {
  if (node.kind === "characters") {
    for (const [minimum, maximum] of node.ranges) {
      boundaries.add(minimum);
      if (maximum < MAX_CODE_POINT) boundaries.add(maximum + 1);
    }
  } else if (node.kind === "union" || node.kind === "intersection" || node.kind === "concatenation") {
    node.terms.forEach((term) => collectCharacterBoundaries(term, boundaries));
  } else if (node.kind === "complement" || node.kind === "repeat") {
    collectCharacterBoundaries(node.child, boundaries);
  }
}

function determinize(root: RegexNode, maximumStates: number): AutomatonState[] {
  const boundaries = new Set<number>([0, MAX_CODE_POINT + 1]);
  collectCharacterBoundaries(root, boundaries);
  const orderedBoundaries = [...boundaries].sort((left, right) => left - right);
  const representatives = orderedBoundaries.slice(0, -1);
  const nullableCache = new Map<string, boolean>();
  const states: AutomatonState[] = [{ node: root, accepting: nullable(root, nullableCache), transitions: [] }];
  const stateIds = new Map<string, number>([[root.key, 0]]);
  let transitionWork = 0;
  const maximumTransitionWork = Math.max(1_000_000, maximumStates * Math.max(64, representatives.length) * 4);
  const derivativeCache = new Map<string, RegexNode>();
  for (let stateIndex = 0; stateIndex < states.length; stateIndex += 1) {
    const state = states[stateIndex]!;
    let pending: AutomatonTransition | undefined;
    for (let partition = 0; partition < representatives.length; partition += 1) {
      transitionWork += 1;
      if (transitionWork > maximumTransitionWork) {
        throw badRequest("completion suggester [regex] exceeded [max_determinized_states]");
      }
      const next = derive(state.node, representatives[partition]!, derivativeCache);
      let target = stateIds.get(next.key);
      if (target === undefined) {
        if (states.length >= maximumStates) {
          throw badRequest("completion suggester [regex] exceeded [max_determinized_states]");
        }
        target = states.length;
        stateIds.set(next.key, target);
        states.push({ node: next, accepting: nullable(next, nullableCache), transitions: [] });
      }
      const minimum = orderedBoundaries[partition]!;
      const maximum = orderedBoundaries[partition + 1]! - 1;
      if (pending?.target === target && pending.maximum + 1 === minimum) pending.maximum = maximum;
      else {
        if (pending) state.transitions.push(pending);
        pending = { minimum, maximum, target };
      }
    }
    if (pending) state.transitions.push(pending);
  }
  return states;
}

function transitionFor(state: AutomatonState, codePoint: number): number {
  let low = 0;
  let high = state.transitions.length - 1;
  while (low <= high) {
    const middle = Math.floor((low + high) / 2);
    const transition = state.transitions[middle]!;
    if (codePoint < transition.minimum) high = middle - 1;
    else if (codePoint > transition.maximum) low = middle + 1;
    else return transition.target;
  }
  return 0;
}

export function compileLuceneRegex(
  pattern: string,
  flags: ReadonlySet<string>,
  maximumStates: number,
  maximumLength = MAX_REGEX_LENGTH,
): { test(value: string): boolean; testPrefix(value: string): boolean } {
  const parsed = new LuceneRegexParser(pattern, flags, maximumStates, maximumLength).parse();
  const states = determinize(parsed, maximumStates);
  return {
    test(value: string): boolean {
      let state = 0;
      for (const character of value) state = transitionFor(states[state]!, character.codePointAt(0)!);
      return states[state]!.accepting;
    },
    testPrefix(value: string): boolean {
      let state = 0;
      if (states[state]!.accepting) return true;
      for (const character of value) {
        state = transitionFor(states[state]!, character.codePointAt(0)!);
        if (states[state]!.accepting) return true;
      }
      return false;
    },
  };
}

const queryRegexCache = new Map<string, ReturnType<typeof compileLuceneRegex>>();

export function compileQueryLuceneRegex(
  pattern: string,
  flags: ReadonlySet<string> = new Set(["ANYSTRING", "COMPLEMENT", "EMPTY", "INTERSECTION", "INTERVAL"]),
  maximumStates = 10_000,
): ReturnType<typeof compileLuceneRegex> {
  const key = JSON.stringify(["query", pattern, [...flags].sort(), maximumStates]);
  const cached = queryRegexCache.get(key);
  if (cached) {
    queryRegexCache.delete(key);
    queryRegexCache.set(key, cached);
    return cached;
  }
  const compiled = compileLuceneRegex(pattern, flags, maximumStates, 1_000);
  if (queryRegexCache.size >= 64) queryRegexCache.delete(queryRegexCache.keys().next().value!);
  queryRegexCache.set(key, compiled);
  return compiled;
}

export function compileSimplePainlessRegex(pattern: string): ReturnType<typeof compileLuceneRegex> | undefined {
  const simple = [...pattern].every((character) => /[A-Za-z0-9 _]/.test(character) || "|()[]{}+*?,-".includes(character));
  if (!simple || pattern.includes("(?") || /[+*?}][+*?]/.test(pattern)) return undefined;
  const key = JSON.stringify(["painless", pattern]);
  const cached = queryRegexCache.get(key);
  if (cached) return cached;
  try {
    const compiled = compileLuceneRegex(pattern, new Set(), 1_000);
    if (queryRegexCache.size >= 64) queryRegexCache.delete(queryRegexCache.keys().next().value!);
    queryRegexCache.set(key, compiled);
    return compiled;
  } catch {
    return undefined;
  }
}
