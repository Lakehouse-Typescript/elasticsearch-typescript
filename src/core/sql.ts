import { badRequest } from "./errors.js";

type TokenKind = "word" | "identifier" | "string" | "number" | "parameter" | "symbol";

interface Token {
  kind: TokenKind;
  value: string;
}

type SqlLiteral = string | number | boolean | null;

export type SqlPredicate =
  | { kind: "logical"; operator: "AND" | "OR"; left: SqlPredicate; right: SqlPredicate }
  | { kind: "not"; predicate: SqlPredicate }
  | { kind: "comparison"; field: string; operator: "=" | "!=" | "<>" | ">" | ">=" | "<" | "<="; value: SqlLiteral }
  | { kind: "in"; field: string; values: SqlLiteral[]; not: boolean }
  | { kind: "like"; field: string; pattern: string; not: boolean }
  | { kind: "between"; field: string; lower: SqlLiteral; upper: SqlLiteral; not: boolean }
  | { kind: "null"; field: string; not: boolean };

export interface SqlProjection {
  kind: "field" | "star" | "aggregate";
  name: string;
  field?: string;
  operation?: "COUNT" | "SUM" | "AVG" | "MIN" | "MAX";
  distinct?: boolean;
}

export interface SqlOrder {
  field: string;
  order: "asc" | "desc";
}

export interface SqlPlan {
  query: string;
  index: string;
  projections: SqlProjection[];
  distinct: boolean;
  predicate?: SqlPredicate;
  groupBy: string[];
  orderBy: SqlOrder[];
  limit?: number;
  offset: number;
}

function tokenize(sql: string): Token[] {
  const tokens: Token[] = [];
  for (let index = 0; index < sql.length;) {
    const character = sql[index]!;
    if (/\s/.test(character)) {
      index += 1;
      continue;
    }
    if (character === "-" && sql[index + 1] === "-") {
      index += 2;
      while (index < sql.length && sql[index] !== "\n") index += 1;
      continue;
    }
    if (character === "/" && sql[index + 1] === "*") {
      const end = sql.indexOf("*/", index + 2);
      if (end < 0) throw badRequest("SQL contains an unterminated block comment");
      index = end + 2;
      continue;
    }
    if (character === "'" || character === '"' || character === "`") {
      const quote = character;
      const start = index++;
      let value = "";
      let closed = false;
      while (index < sql.length) {
        const next = sql[index++]!;
        if (next === quote) {
          if (sql[index] === quote) {
            value += quote;
            index += 1;
          } else {
            closed = true;
            break;
          }
        } else if (next === "\\" && quote === "'" && index < sql.length) {
          value += sql[index++]!;
        } else {
          value += next;
        }
      }
      if (!closed) throw badRequest(`SQL contains an unterminated quoted value at position [${start}]`);
      tokens.push({ kind: quote === "'" ? "string" : "identifier", value });
      continue;
    }
    if (character === "?") {
      tokens.push({ kind: "parameter", value: character });
      index += 1;
      continue;
    }
    if (/[0-9]/.test(character) || (character === "." && /[0-9]/.test(sql[index + 1] ?? ""))) {
      const start = index;
      index += 1;
      while (index < sql.length && /[0-9.]/.test(sql[index]!)) index += 1;
      if (/[eE]/.test(sql[index] ?? "")) {
        index += 1;
        if (/[+-]/.test(sql[index] ?? "")) index += 1;
        while (/[0-9]/.test(sql[index] ?? "")) index += 1;
      }
      const raw = sql.slice(start, index);
      if (!Number.isFinite(Number(raw))) throw badRequest(`SQL contains an invalid number [${raw}]`);
      tokens.push({ kind: "number", value: raw });
      continue;
    }
    if (/[A-Za-z_@$#]/.test(character)) {
      const start = index++;
      while (index < sql.length && /[A-Za-z0-9_@$#]/.test(sql[index]!)) index += 1;
      tokens.push({ kind: "word", value: sql.slice(start, index) });
      continue;
    }
    const twoCharacter = sql.slice(index, index + 2);
    if (["<=", ">=", "<>", "!="].includes(twoCharacter)) {
      tokens.push({ kind: "symbol", value: twoCharacter });
      index += 2;
      continue;
    }
    if ("(),.*+-/%=<>;".includes(character)) {
      tokens.push({ kind: "symbol", value: character });
      index += 1;
      continue;
    }
    throw badRequest(`SQL contains an unsupported character [${character}]`);
  }
  return tokens;
}

class Parser {
  readonly #tokens: Token[];
  readonly #parameters: unknown[];
  #position = 0;
  #parameterPosition = 0;
  #tableAlias: string | undefined;

  constructor(sql: string, parameters: unknown[]) {
    this.#tokens = tokenize(sql);
    this.#parameters = parameters;
  }

  #current(): Token | undefined {
    return this.#tokens[this.#position];
  }

  #word(value: string): boolean {
    const token = this.#current();
    return token?.kind === "word" && token.value.toUpperCase() === value;
  }

  #symbol(value: string): boolean {
    return this.#current()?.kind === "symbol" && this.#current()?.value === value;
  }

  #take(): Token {
    const token = this.#current();
    if (!token) throw badRequest("SQL ended unexpectedly");
    this.#position += 1;
    return token;
  }

  #consumeWord(value: string): boolean {
    if (!this.#word(value)) return false;
    this.#position += 1;
    return true;
  }

  #consumeSymbol(value: string): boolean {
    if (!this.#symbol(value)) return false;
    this.#position += 1;
    return true;
  }

  #expectWord(value: string): void {
    if (!this.#consumeWord(value)) throw badRequest(`SQL expected [${value}]`);
  }

  #expectSymbol(value: string): void {
    if (!this.#consumeSymbol(value)) throw badRequest(`SQL expected [${value}]`);
  }

  #identifier(): string {
    const token = this.#take();
    if (token.kind !== "word" && token.kind !== "identifier") {
      throw badRequest(`SQL expected an identifier but found [${token.value}]`);
    }
    return token.value;
  }

  #identifierPath(): string {
    const parts = [this.#identifier()];
    while (this.#consumeSymbol(".")) parts.push(this.#identifier());
    if (this.#tableAlias && parts[0] === this.#tableAlias && parts.length > 1) parts.shift();
    return parts.join(".");
  }

  #value(): SqlLiteral {
    let negative = false;
    if (this.#consumeSymbol("-")) negative = true;
    const token = this.#take();
    if (token.kind === "number") return Number(`${negative ? "-" : ""}${token.value}`);
    if (negative) throw badRequest("SQL unary minus requires a numeric value");
    if (token.kind === "string") return token.value;
    if (token.kind === "parameter") {
      const value = this.#parameters[this.#parameterPosition++];
      if (value === undefined) throw badRequest("SQL query is missing a parameter value");
      if (value !== null && typeof value === "object" && !Array.isArray(value) && "param" in value) {
        return (value as { param: SqlLiteral }).param;
      }
      if (typeof value === "string" || typeof value === "number" || typeof value === "boolean" || value === null) return value;
      throw badRequest("SQL parameters must be scalar values");
    }
    if (token.kind === "word") {
      const keyword = token.value.toUpperCase();
      if (keyword === "NULL") return null;
      if (keyword === "TRUE") return true;
      if (keyword === "FALSE") return false;
    }
    throw badRequest(`SQL expected a literal value but found [${token.value}]`);
  }

  #projection(): SqlProjection {
    if (this.#consumeSymbol("*")) return { kind: "star", name: "*" };
    const first = this.#identifier();
    if (this.#consumeSymbol("(")) {
      const operation = first.toUpperCase();
      if (!["COUNT", "SUM", "AVG", "MIN", "MAX"].includes(operation)) {
        throw badRequest(`SQL function [${first}] is not supported`);
      }
      const distinct = this.#consumeWord("DISTINCT");
      const field = this.#consumeSymbol("*") ? "*" : this.#identifierPath();
      this.#expectSymbol(")");
      const projection: SqlProjection = {
        kind: "aggregate",
        operation: operation as NonNullable<SqlProjection["operation"]>,
        name: `${operation}(${distinct ? "DISTINCT " : ""}${field})`,
        field,
        distinct,
      };
      return this.#projectionAlias(projection);
    }
    const pathParts = [first];
    while (this.#consumeSymbol(".")) pathParts.push(this.#identifier());
    const field = this.#tableAlias && pathParts[0] === this.#tableAlias && pathParts.length > 1
      ? pathParts.slice(1).join(".")
      : pathParts.join(".");
    return this.#projectionAlias({ kind: "field", field, name: field });
  }

  #projectionAlias(projection: SqlProjection): SqlProjection {
    if (this.#consumeWord("AS")) return { ...projection, name: this.#identifier() };
    const token = this.#current();
    const reserved = new Set(["FROM", "WHERE", "GROUP", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "UNION", "HAVING"]);
    if ((token?.kind === "word" || token?.kind === "identifier") && !reserved.has(token.value.toUpperCase())) {
      return { ...projection, name: this.#identifier() };
    }
    return projection;
  }

  #predicate(): SqlPredicate {
    return this.#orPredicate();
  }

  #orPredicate(): SqlPredicate {
    let predicate = this.#andPredicate();
    while (this.#consumeWord("OR")) predicate = { kind: "logical", operator: "OR", left: predicate, right: this.#andPredicate() };
    return predicate;
  }

  #andPredicate(): SqlPredicate {
    let predicate = this.#notPredicate();
    while (this.#consumeWord("AND")) predicate = { kind: "logical", operator: "AND", left: predicate, right: this.#notPredicate() };
    return predicate;
  }

  #notPredicate(): SqlPredicate {
    if (this.#consumeWord("NOT")) return { kind: "not", predicate: this.#notPredicate() };
    if (this.#consumeSymbol("(")) {
      const predicate = this.#predicate();
      this.#expectSymbol(")");
      return predicate;
    }
    return this.#comparisonPredicate();
  }

  #comparisonPredicate(): SqlPredicate {
    const field = this.#identifierPath();
    let not = false;
    if (this.#consumeWord("NOT")) not = true;
    if (this.#consumeWord("IS")) {
      const isNot = this.#consumeWord("NOT");
      this.#expectWord("NULL");
      if (not) throw badRequest("SQL does not allow NOT before IS NULL");
      return { kind: "null", field, not: isNot };
    }
    if (this.#consumeWord("IN")) {
      this.#expectSymbol("(");
      const values: SqlLiteral[] = [];
      do values.push(this.#value()); while (this.#consumeSymbol(","));
      this.#expectSymbol(")");
      return { kind: "in", field, values, not };
    }
    if (this.#consumeWord("LIKE")) {
      const pattern = this.#value();
      if (typeof pattern !== "string") throw badRequest("SQL LIKE requires a string pattern");
      return { kind: "like", field, pattern, not };
    }
    if (this.#consumeWord("BETWEEN")) {
      const lower = this.#value();
      this.#expectWord("AND");
      const upper = this.#value();
      return { kind: "between", field, lower, upper, not };
    }
    if (not) throw badRequest("SQL NOT must be followed by IN, LIKE, or BETWEEN");
    const token = this.#take();
    if (token.kind !== "symbol" || !["=", "!=", "<>", ">", ">=", "<", "<="].includes(token.value)) {
      throw badRequest(`SQL expected a comparison operator but found [${token.value}]`);
    }
    const value = this.#value();
    return { kind: "comparison", field, operator: token.value as Extract<SqlPredicate, { kind: "comparison" }>["operator"], value };
  }

  parse(): SqlPlan {
    if (this.#tokens.length === 0) throw badRequest("SQL query is required");
    this.#expectWord("SELECT");
    const distinct = this.#consumeWord("DISTINCT");
    const projections: SqlProjection[] = [];
    do projections.push(this.#projection()); while (this.#consumeSymbol(","));
    this.#expectWord("FROM");
    const tableParts = [this.#identifier()];
    while (this.#consumeSymbol(".")) tableParts.push(this.#identifier());
    const index = tableParts.join(".");
    if (this.#consumeWord("AS")) this.#tableAlias = this.#identifier();
    else if ((this.#current()?.kind === "word" || this.#current()?.kind === "identifier")
      && !["WHERE", "GROUP", "ORDER", "LIMIT", "OFFSET", "FETCH", "HAVING", "UNION"].includes(this.#current()!.value.toUpperCase())) {
      this.#tableAlias = this.#identifier();
    }
    let predicate: SqlPredicate | undefined;
    if (this.#consumeWord("WHERE")) predicate = this.#predicate();
    const groupBy: string[] = [];
    if (this.#consumeWord("GROUP")) {
      this.#expectWord("BY");
      do groupBy.push(this.#identifierPath()); while (this.#consumeSymbol(","));
    }
    const orderBy: SqlOrder[] = [];
    if (this.#consumeWord("ORDER")) {
      this.#expectWord("BY");
      do {
        const field = this.#identifierPath();
        const order = this.#consumeWord("DESC") ? "desc" : (this.#consumeWord("ASC"), "asc");
        if (this.#consumeWord("NULLS")) {
          if (!this.#consumeWord("FIRST") && !this.#consumeWord("LAST")) throw badRequest("SQL NULLS ordering must be FIRST or LAST");
        }
        orderBy.push({ field, order });
      } while (this.#consumeSymbol(","));
    }
    let limit: number | undefined;
    let offset = 0;
    if (this.#consumeWord("LIMIT")) limit = this.#integerValue("LIMIT");
    if (this.#consumeWord("OFFSET")) {
      offset = this.#integerValue("OFFSET");
      this.#consumeWord("ROWS");
    }
    if (this.#consumeWord("FETCH")) {
      this.#consumeWord("FIRST") || this.#consumeWord("NEXT");
      const fetchLimit = this.#integerValue("FETCH");
      this.#consumeWord("ROW") || this.#consumeWord("ROWS");
      this.#expectWord("ONLY");
      limit = fetchLimit;
    }
    this.#consumeSymbol(";");
    if (this.#current()) throw badRequest(`SQL clause or token [${this.#current()!.value}] is not supported here`);
    if (this.#parameterPosition !== this.#parameters.length) throw badRequest("SQL query has more parameter values than placeholders");
    const hasAggregate = projections.some((projection) => projection.kind === "aggregate");
    if (hasAggregate && projections.some((projection) => projection.kind === "star")) {
      throw badRequest("SQL SELECT * cannot be combined with aggregate functions");
    }
    if ((hasAggregate || groupBy.length > 0) && projections.some((projection) =>
      projection.kind === "field" && !groupBy.includes(projection.field!))) {
      throw badRequest("SQL selected fields must appear in GROUP BY when aggregate functions are used");
    }
    if (distinct && hasAggregate) throw badRequest("SQL DISTINCT cannot be combined with aggregate functions");
    const normalizedProjections = this.#tableAlias
      ? projections.map((projection) => projection.field?.startsWith(`${this.#tableAlias}.`)
        ? { ...projection, field: projection.field.slice(this.#tableAlias!.length + 1) }
        : projection)
      : projections;
    return {
      query: "",
      index,
      projections: normalizedProjections,
      distinct,
      ...(predicate ? { predicate } : {}),
      groupBy,
      orderBy,
      ...(limit !== undefined ? { limit } : {}),
      offset,
    };
  }

  #integerValue(name: string): number {
    const value = this.#value();
    if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) {
      throw badRequest(`SQL ${name} must be a non-negative integer`);
    }
    return value;
  }
}

function predicateQuery(predicate: SqlPredicate): unknown {
  switch (predicate.kind) {
    case "logical":
      return predicate.operator === "AND"
        ? { bool: { filter: [predicateQuery(predicate.left), predicateQuery(predicate.right)] } }
        : { bool: { should: [predicateQuery(predicate.left), predicateQuery(predicate.right)], minimum_should_match: 1 } };
    case "not":
      return { bool: { must_not: [predicateQuery(predicate.predicate)] } };
    case "null":
      return predicate.not ? { exists: { field: predicate.field } } : { bool: { must_not: [{ exists: { field: predicate.field } }] } };
    case "in": {
      if (predicate.values.includes(null)) return { match_none: {} };
      const terms = { terms: { [predicate.field]: predicate.values } };
      return predicate.not ? { bool: { must_not: [terms] } } : terms;
    }
    case "like": {
      let pattern = "";
      for (const character of predicate.pattern) {
        if (character === "%") pattern += "*";
        else if (character === "_") pattern += "?";
        else pattern += character === "*" || character === "?" || character === "\\" ? `\\${character}` : character;
      }
      const wildcard = { wildcard: { [predicate.field]: { value: pattern } } };
      return predicate.not ? { bool: { must_not: [wildcard] } } : wildcard;
    }
    case "between": {
      const range = { range: { [predicate.field]: { gte: predicate.lower, lte: predicate.upper } } };
      return predicate.not ? { bool: { must_not: [range] } } : range;
    }
    case "comparison": {
      if (predicate.value === null) return { match_none: {} };
      if (predicate.operator === "=") return { term: { [predicate.field]: predicate.value } };
      if (predicate.operator === "!=" || predicate.operator === "<>") {
        const exists = { exists: { field: predicate.field } };
        const term = { term: { [predicate.field]: predicate.value } };
        return { bool: { filter: [exists], must_not: [term] } };
      }
      const rangeOperator = { ">": "gt", ">=": "gte", "<": "lt", "<=": "lte" }[predicate.operator];
      return { range: { [predicate.field]: { [rangeOperator]: predicate.value } } };
    }
  }
}

export function parseSqlQuery(query: string, parameters: unknown[] = []): SqlPlan {
  if (typeof query !== "string" || query.trim().length === 0) throw badRequest("SQL query is required");
  const plan = new Parser(query, parameters).parse();
  plan.query = query;
  return plan;
}

export function compileSqlQuery(plan: SqlPlan, fetchSize = 1_000): Record<string, unknown> {
  if (!Number.isSafeInteger(fetchSize) || fetchSize <= 0) throw badRequest("SQL fetch_size must be a positive integer");
  const groupFields = plan.groupBy.length > 0
    ? plan.groupBy
    : plan.distinct ? plan.projections.filter((projection) => projection.kind === "field").map((projection) => projection.field!) : [];
  const metrics = plan.projections.filter((projection) => projection.kind === "aggregate");
  const request: Record<string, unknown> = {
    query: plan.predicate ? predicateQuery(plan.predicate) : { match_all: {} },
    size: Math.min(fetchSize, plan.limit ?? fetchSize),
    from: plan.offset,
    _source: false,
    track_total_hits: true,
  };
  if (plan.orderBy.length > 0) {
    request.sort = plan.orderBy.map(({ field, order }) => {
      const projection = plan.projections.find((candidate) => candidate.name === field);
      const resolved = projection?.field ?? field;
      return { [resolved]: { order } };
    });
  }
  if (groupFields.length > 0 || metrics.length > 0) {
    request.size = 0;
    const aggregations: Record<string, unknown> = {};
    let parent = aggregations;
    for (let position = 0; position < groupFields.length; position += 1) {
      const name = `sql_group_${position}`;
      const requestedOrder = plan.orderBy.find(({ field }) => {
        const projection = plan.projections.find((candidate) => candidate.name === field);
        return (projection?.field ?? field) === groupFields[position];
      });
      const metricOrder = position === groupFields.length - 1
        ? plan.orderBy.find(({ field }) => metrics.some((metric) => metric.name === field))
        : undefined;
      const orderedMetric = metricOrder
        ? metrics.findIndex((metric) => metric.name === metricOrder.field)
        : -1;
      const termsOrder: Record<string, string> = requestedOrder
        ? { _key: requestedOrder.order }
        : orderedMetric >= 0 ? { [`sql_metric_${orderedMetric}`]: metricOrder!.order }
          : { _key: "asc" };
      if (metricOrder && orderedMetric >= 0 && metrics[orderedMetric]?.operation === "COUNT" && metrics[orderedMetric]?.field === "*") {
        termsOrder._count = metricOrder.order;
        delete termsOrder[`sql_metric_${orderedMetric}`];
      }
      const definition: Record<string, unknown> = {
        terms: {
          field: groupFields[position],
          size: Math.max(1, Math.min(10_000, (plan.limit ?? 10_000) + plan.offset)),
          order: termsOrder,
        },
      };
      const children: Record<string, unknown> = {};
      if (position < groupFields.length - 1 || metrics.length > 0) {
        definition.aggs = children;
        parent[name] = definition;
        parent = children;
      } else {
        parent[name] = definition;
      }
    }
    for (let position = 0; position < metrics.length; position += 1) {
      const projection = metrics[position]!;
      if (projection.operation === "COUNT" && projection.field === "*") continue;
      const operation = projection.operation === "COUNT"
        ? projection.distinct ? "cardinality" : "value_count"
        : projection.operation!.toLowerCase();
      parent[`sql_metric_${position}`] = { [operation]: { field: projection.field } };
    }
    if (Object.keys(aggregations).length > 0) request.aggs = aggregations;
  } else {
    const fields = plan.projections.flatMap((projection) => projection.kind === "field" ? [{ field: projection.field }] : []);
    if (fields.length > 0) request.fields = fields;
  }
  return request;
}

export function sqlQueryObject(plan: SqlPlan): unknown {
  return plan.predicate ? predicateQuery(plan.predicate) : { match_all: {} };
}
