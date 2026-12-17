import { badRequest } from "./errors.js";

type KqlTokenKind = "value" | "phrase" | "boolean" | "operator" | "left_paren" | "right_paren" | "left_brace" | "right_brace";

interface KqlToken {
  kind: KqlTokenKind;
  value: string;
  wildcardPositions?: number[];
  escaped?: boolean;
}

type KqlExpression =
  | { kind: "all" }
  | { kind: "and"; left: KqlExpression; right: KqlExpression }
  | { kind: "or"; left: KqlExpression; right: KqlExpression }
  | { kind: "not"; value: KqlExpression }
  | { kind: "term"; field?: string; fieldWildcards?: number[]; value: string; valueWildcards?: number[]; phrase: boolean }
  | { kind: "exists"; field: string; fieldWildcards?: number[] }
  | { kind: "range"; field: string; fieldWildcards?: number[]; operator: "gt" | "gte" | "lt" | "lte"; value: string }
  | { kind: "nested"; path: string; value: KqlExpression };

interface KqlFieldPattern {
  value: string;
  wildcardPositions?: number[];
}

interface FieldDefinition {
  type: string;
  nestedPath?: string;
}

interface KqlCompileContext {
  mappings?: Record<string, unknown>;
  source: Record<string, unknown>;
  options: Record<string, unknown>;
  fields: Map<string, FieldDefinition>;
  columns: Map<string, string>;
}

const nonTermFieldTypes = new Set(["object", "nested", "dense_vector", "rank_features", "rank_vectors", "geo_shape", "geo_point",
  "date_range", "integer_range", "long_range", "float_range", "double_range", "ip_range"]);

function tokenizeKql(query: string): KqlToken[] {
  const tokens: KqlToken[] = [];
  let position = 0;
  while (position < query.length) {
    const character = query[position]!;
    if (/\s/.test(character)) {
      position += 1;
      continue;
    }
    if (character === '"' || character === "'") {
      const quote = character;
      position += 1;
      let value = "";
      let closed = false;
      while (position < query.length) {
        const next = query[position++]!;
        if (next === "\\") {
          if (position >= query.length) throw badRequest("ES|QL KQL query ends with an escape character");
          value += query[position++]!;
        } else if (next === quote) {
          closed = true;
          break;
        } else value += next;
      }
      if (!closed) throw badRequest("ES|QL KQL query contains an unterminated quoted value");
      tokens.push({ kind: "phrase", value });
      continue;
    }
    if (character === "(" || character === ")" || character === "{" || character === "}") {
      tokens.push({
        kind: character === "(" ? "left_paren" : character === ")" ? "right_paren" : character === "{" ? "left_brace" : "right_brace",
        value: character,
      });
      position += 1;
      continue;
    }
    const pair = query.slice(position, position + 2);
    if ([">=", "<="].includes(pair)) {
      tokens.push({ kind: "operator", value: pair });
      position += 2;
      continue;
    }
    if ([":", ">", "<", "="].includes(character)) {
      tokens.push({ kind: "operator", value: character });
      position += 1;
      continue;
    }
    if (pair === "&&" || pair === "||") {
      tokens.push({ kind: "boolean", value: pair === "&&" ? "AND" : "OR" });
      position += 2;
      continue;
    }
    let value = "";
    let escaped = false;
    const wildcardPositions: number[] = [];
    while (position < query.length) {
      const next = query[position]!;
      if (/\s/.test(next) || ["(", ")", "{", "}", ":", ">", "<", "="].includes(next)) break;
      if (next === "\\") {
        escaped = true;
        position += 1;
        if (position >= query.length) throw badRequest("ES|QL KQL query ends with an escape character");
        value += query[position++]!;
      } else {
        if (next === "*") wildcardPositions.push(value.length);
        value += query[position++]!;
      }
    }
    if (!value) throw badRequest("ES|QL KQL query contains an unexpected character [" + character + "]");
    const upper = value.toUpperCase();
    tokens.push({
      kind: !escaped && ["AND", "OR", "NOT"].includes(upper) ? "boolean" : "value",
      value: !escaped && ["AND", "OR", "NOT"].includes(upper) ? upper : value,
      ...(wildcardPositions.length > 0 ? { wildcardPositions } : {}),
      ...(escaped ? { escaped: true } : {}),
    });
  }
  return tokens;
}

class KqlParser {
  readonly #tokens: KqlToken[];
  #position = 0;

  constructor(query: string) {
    this.#tokens = tokenizeKql(query);
  }

  parse(): KqlExpression {
    if (this.#tokens.length === 0) return { kind: "all" };
    const expression = this.#parseExpression();
    if (this.#position !== this.#tokens.length) {
      throw badRequest("ES|QL KQL query has an unexpected token [" + this.#tokens[this.#position]!.value + "]");
    }
    return expression;
  }

  #peek(): KqlToken | undefined {
    return this.#tokens[this.#position];
  }

  #consume(): KqlToken {
    const token = this.#peek();
    if (!token) throw badRequest("ES|QL KQL query ended before the expression was complete");
    this.#position += 1;
    return token;
  }

  #expect(kind: KqlTokenKind, label: string): KqlToken {
    const token = this.#consume();
    if (token.kind !== kind) throw badRequest("ES|QL KQL expected [" + label + "], found [" + token.value + "]");
    return token;
  }

  #parseExpression(defaultField?: KqlFieldPattern, nestedPath?: string): KqlExpression {
    const left = this.#parseUnary(defaultField, nestedPath);
    const next = this.#peek();
    if (next?.kind === "boolean" && (next.value === "AND" || next.value === "OR")) {
      this.#consume();
      const right = this.#parseExpression(defaultField, nestedPath);
      return { kind: next.value.toLowerCase() as "and" | "or", left, right };
    }
    if (next && ["value", "phrase", "left_paren"].includes(next.kind)) {
      const right = this.#parseExpression(defaultField, nestedPath);
      return { kind: "and", left, right };
    }
    return left;
  }

  #parseUnary(defaultField?: KqlFieldPattern, nestedPath?: string): KqlExpression {
    const next = this.#peek();
    if (next?.kind === "boolean" && next.value === "NOT") {
      this.#consume();
      return { kind: "not", value: this.#parseUnary(defaultField, nestedPath) };
    }
    return this.#parsePrimary(defaultField, nestedPath);
  }

  #parsePrimary(defaultField?: KqlFieldPattern, nestedPath?: string): KqlExpression {
    const token = this.#peek();
    if (!token) throw badRequest("ES|QL KQL query ended before the expression was complete");
    if (token.kind === "left_paren") {
      this.#consume();
      const expression = this.#parseExpression(defaultField, nestedPath);
      this.#expect("right_paren", ")");
      return expression;
    }
    if (token.kind !== "value" && token.kind !== "phrase") {
      throw badRequest("ES|QL KQL expected a field or value, found [" + token.value + "]");
    }
    this.#consume();
    const operator = this.#peek();
    if (token.kind === "value" && operator?.kind === "operator") {
      this.#consume();
      const field = qualifyKqlField(token.value, nestedPath);
      const fieldWildcards = token.wildcardPositions?.map((position) => position + field.length - token.value.length);
      if (operator.value === ":" && this.#peek()?.kind === "left_paren") {
        this.#consume();
        const expression = this.#parseExpression({ value: field, ...(fieldWildcards ? { wildcardPositions: fieldWildcards } : {}) }, nestedPath);
        this.#expect("right_paren", ")");
        return expression;
      }
      if (operator.value === ":" && this.#peek()?.kind === "left_brace") {
        if (fieldWildcards) throw badRequest("ES|QL KQL nested paths cannot contain wildcards");
        this.#consume();
        const nested = this.#parseExpression(undefined, field);
        this.#expect("right_brace", "}");
        return { kind: "nested", path: field, value: nested };
      }
      if ([">", ">=", "<", "<="].includes(operator.value)) {
        const value = this.#expectValue();
        const rangeOperator = operator.value === ">" ? "gt" : operator.value === ">=" ? "gte"
          : operator.value === "<" ? "lt" : "lte";
        return { kind: "range", field, ...(fieldWildcards ? { fieldWildcards } : {}), operator: rangeOperator, value: value.value };
      }
      if (operator.value !== ":" && operator.value !== "=") {
        throw badRequest("ES|QL KQL operator [" + operator.value + "] is not supported");
      }
      const value = this.#expectValue();
      if (field === "*" && token.wildcardPositions?.length === 1 && value.value === "*" && value.wildcardPositions?.length === 1) {
        return { kind: "all" };
      }
      if (value.kind === "value" && value.value === "*" && value.wildcardPositions?.length === 1) {
        return { kind: "exists", field, ...(fieldWildcards ? { fieldWildcards } : {}) };
      }
      let expression: KqlExpression = {
        kind: "term", field, ...(fieldWildcards ? { fieldWildcards } : {}), value: value.value,
        ...(value.wildcardPositions ? { valueWildcards: value.wildcardPositions } : {}), phrase: value.kind === "phrase",
      };
      while (this.#isAdditionalFieldValue()) {
        const additional = this.#consume();
        expression = { kind: "and", left: expression, right: {
          kind: "term", field, ...(fieldWildcards ? { fieldWildcards } : {}), value: additional.value,
          ...(additional.wildcardPositions ? { valueWildcards: additional.wildcardPositions } : {}), phrase: additional.kind === "phrase",
        } };
      }
      return expression;
    }
    if (token.kind === "value" && token.value === "*" && token.wildcardPositions?.length === 1) return { kind: "all" };
    return {
      kind: "term",
      ...(defaultField ? { field: defaultField.value, ...(defaultField.wildcardPositions ? { fieldWildcards: defaultField.wildcardPositions } : {}) } : {}),
      value: token.value, ...(token.wildcardPositions ? { valueWildcards: token.wildcardPositions } : {}), phrase: token.kind === "phrase",
    };
  }

  #expectValue(): KqlToken {
    const token = this.#consume();
    if (token.kind !== "value" && token.kind !== "phrase") {
      throw badRequest("ES|QL KQL expected a value, found [" + token.value + "]");
    }
    return token;
  }

  #isAdditionalFieldValue(): boolean {
    const next = this.#peek();
    if (!next || (next.kind !== "value" && next.kind !== "phrase")) return false;
    const after = this.#tokens[this.#position + 1];
    return !(next.kind === "value" && after?.kind === "operator");
  }
}

function qualifyKqlField(field: string, nestedPath?: string): string {
  if (!nestedPath || field === nestedPath || field.startsWith(nestedPath + ".")) return field;
  return nestedPath + "." + field;
}

function asRecord(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : undefined;
}

function collectMappedFields(mappings: Record<string, unknown> | undefined): Map<string, FieldDefinition> {
  const fields = new Map<string, FieldDefinition>();
  const visit = (properties: Record<string, unknown>, prefix = "", nestedPath?: string): void => {
    for (const [name, raw] of Object.entries(properties)) {
      const definition = asRecord(raw) ?? {};
      const path = prefix ? prefix + "." + name : name;
      const childNestedPath = definition.type === "nested" ? path : nestedPath;
      const childProperties = asRecord(definition.properties);
      if (childProperties) visit(childProperties, path, childNestedPath);
      else if (definition.type !== undefined) fields.set(path, { type: String(definition.type), ...(childNestedPath ? { nestedPath: childNestedPath } : {}) });
      const multiFields = asRecord(definition.fields);
      if (multiFields) {
        for (const [multiName, multiRaw] of Object.entries(multiFields)) {
          const multi = asRecord(multiRaw) ?? {};
          fields.set(path + "." + multiName, { type: String(multi.type ?? "keyword"), ...(nestedPath ? { nestedPath } : {}) });
        }
      }
    }
  };
  visit(asRecord(mappings?.properties) ?? {});
  for (const [name, raw] of Object.entries(asRecord(mappings?.runtime) ?? {})) {
    const definition = asRecord(raw) ?? {};
    if (typeof definition.type === "string") fields.set(name, { type: definition.type });
  }
  return fields;
}

function sourceFieldNames(source: Record<string, unknown>, prefix = ""): string[] {
  const fields: string[] = [];
  for (const [name, value] of Object.entries(source)) {
    if (name.startsWith("_")) continue;
    const path = prefix ? prefix + "." + name : name;
    const record = asRecord(value);
    if (record) fields.push(...sourceFieldNames(record, path));
    else fields.push(path);
  }
  return fields;
}

function mappingFieldType(context: KqlCompileContext, field: string): string {
  const mapped = context.fields.get(field)?.type;
  if (mapped) return mapped;
  const columnType = context.columns.get(field);
  if (columnType) return columnType;
  let value: unknown = context.source;
  for (const segment of field.split(".")) value = asRecord(value)?.[segment];
  const sample = Array.isArray(value) ? value.find((entry) => entry !== null && entry !== undefined) : value;
  return typeof sample === "number" ? "double" : typeof sample === "boolean" ? "boolean" : "keyword";
}

function fieldMatches(pattern: string, field: string, wildcardPositions: readonly number[] = []): boolean {
  const wildcardPositionSet = new Set(wildcardPositions);
  let patternPosition = 0;
  let fieldPosition = 0;
  let starPosition = -1;
  let retryPosition = 0;
  while (fieldPosition < field.length) {
    if (patternPosition < pattern.length && pattern[patternPosition] === field[fieldPosition]) {
      patternPosition += 1;
      fieldPosition += 1;
    } else if (wildcardPositionSet.has(patternPosition)) {
      starPosition = patternPosition++;
      retryPosition = fieldPosition;
    } else if (starPosition >= 0) {
      patternPosition = starPosition + 1;
      fieldPosition = ++retryPosition;
    } else return false;
  }
  while (wildcardPositionSet.has(patternPosition)) patternPosition += 1;
  return patternPosition === pattern.length;
}

function fieldsForKqlPattern(
  context: KqlCompileContext,
  pattern: string,
  nestedPath?: string,
  includeNested = false,
  wildcardPositions: readonly number[] = [],
): string[] {
  const candidates = [...new Set([...context.fields.keys(), ...context.columns.keys(), ...sourceFieldNames(context.source)])];
  const matches = candidates.filter((field) => {
    const definition = context.fields.get(field);
    if (!includeNested && definition?.nestedPath) return false;
    if (nestedPath && definition?.nestedPath !== nestedPath) return false;
    return fieldMatches(pattern, field, wildcardPositions);
  });
  if (matches.length > 0) return matches;
  if (wildcardPositions.length === 0) return [pattern];
  return [];
}

function unescapedWildcardPositions(pattern: string): number[] {
  return Array.from(pattern, (character, position) => character === "*" ? position : -1).filter((position) => position >= 0);
}

function kqlWildcardPattern(value: string, wildcardPositions: readonly number[]): string {
  const wildcards = new Set(wildcardPositions);
  let pattern = "";
  for (let position = 0; position < value.length; position += 1) {
    const character = value[position]!;
    if (character === "\\") pattern += "\\\\";
    else if (character === "?" || (character === "*" && !wildcards.has(position))) pattern += "\\" + character;
    else pattern += character;
  }
  return pattern;
}

function scalarKqlValue(value: string, fieldType: string): unknown {
  if (["byte", "short", "integer", "long", "unsigned_long", "float", "half_float", "double", "scaled_float"].includes(fieldType)) {
    const number = Number(value);
    return Number.isFinite(number) ? number : value;
  }
  if (fieldType === "boolean" && /^(true|false)$/i.test(value)) return value.toLowerCase() === "true";
  return value;
}

function orClauses(clauses: unknown[]): unknown {
  if (clauses.length === 0) return { match_none: {} };
  if (clauses.length === 1) return clauses[0];
  return { bool: { should: clauses, minimum_should_match: 1 } };
}

function compileKqlExpression(expression: KqlExpression, context: KqlCompileContext, nestedPath?: string): unknown {
  if (expression.kind === "all") return { match_all: {} };
  if (expression.kind === "not") {
    return { bool: { must: [{ match_all: {} }], must_not: [compileKqlExpression(expression.value, context, nestedPath)] } };
  }
  if (expression.kind === "and") {
    return { bool: { must: [
      compileKqlExpression(expression.left, context, nestedPath),
      compileKqlExpression(expression.right, context, nestedPath),
    ] } };
  }
  if (expression.kind === "or") {
    return { bool: { should: [
      compileKqlExpression(expression.left, context, nestedPath),
      compileKqlExpression(expression.right, context, nestedPath),
    ], minimum_should_match: 1 } };
  }
  if (expression.kind === "nested") {
    return { nested: { path: expression.path, query: compileKqlExpression(expression.value, context, expression.path) } };
  }
  if (expression.kind === "exists") {
    const fields = fieldsForKqlPattern(context, expression.field, nestedPath, nestedPath !== undefined, expression.fieldWildcards);
    return orClauses(fields.map((field) => ({ exists: { field } })));
  }
  if (expression.kind === "range") {
    const fields = fieldsForKqlPattern(context, expression.field, nestedPath, nestedPath !== undefined, expression.fieldWildcards);
    return orClauses(fields.map((field) => {
      const bounds: Record<string, unknown> = { [expression.operator]: scalarKqlValue(expression.value, mappingFieldType(context, field)) };
      if (typeof context.options.time_zone === "string") bounds.time_zone = context.options.time_zone;
      return { range: { [field]: bounds } };
    }));
  }
  const pattern = expression.field ?? String(context.options.default_field ?? "*");
  const fieldWildcards = expression.field === undefined
    ? unescapedWildcardPositions(pattern)
    : expression.fieldWildcards ?? [];
  const hasWildcard = !expression.phrase && (expression.valueWildcards?.length ?? 0) > 0;
  const candidateFields = fieldsForKqlPattern(context, pattern, nestedPath, nestedPath !== undefined, fieldWildcards);
  if (hasWildcard) {
    const wildcardFieldTypes = new Set([
      "constant_keyword", "flattened", "keyword", "match_only_text", "search_as_you_type", "semantic_text", "text", "wildcard",
    ]);
    const unsupportedField = candidateFields.find((field) => !wildcardFieldTypes.has(mappingFieldType(context, field)));
    if (unsupportedField) {
      throw badRequest("ES|QL KQL wildcard queries are not supported for field [" + unsupportedField + "] with type ["
        + mappingFieldType(context, unsupportedField) + "]");
    }
  }
  const fields = candidateFields.filter((field) => !nonTermFieldTypes.has(mappingFieldType(context, field)));
  const clauses = fields.map((field) => {
    const type = mappingFieldType(context, field);
    const boost = typeof context.options.boost === "number" ? { boost: context.options.boost } : {};
    if (hasWildcard) {
      return { wildcard: { [field]: { value: kqlWildcardPattern(expression.value, expression.valueWildcards ?? []), ...boost,
        ...(context.options.case_insensitive === true ? { case_insensitive: true } : {}) } } };
    }
    const value = scalarKqlValue(expression.value, type);
    if (type === "text" || type === "semantic_text" || type === "search_as_you_type") {
      return expression.phrase
        ? { match_phrase: { [field]: { query: value, ...boost } } }
        : { match: { [field]: { query: value, operator: "and", ...boost } } };
    }
    return { term: { [field]: { value, ...boost,
      ...(context.options.case_insensitive === true ? { case_insensitive: true } : {}) } } };
  });
  return orClauses(clauses);
}

export function compileEsqlKqlQuery(
  query: string,
  options: Record<string, unknown>,
  mappings: Record<string, unknown> | undefined,
  source: Record<string, unknown>,
  columns: Array<{ name: string; type: string }> = [],
): unknown {
  const expression = new KqlParser(query).parse();
  const context: KqlCompileContext = {
    options,
    source,
    fields: collectMappedFields(mappings),
    columns: new Map(columns.map(({ name, type }) => [name, type])),
    ...(mappings ? { mappings } : {}),
  };
  return compileKqlExpression(expression, context);
}
