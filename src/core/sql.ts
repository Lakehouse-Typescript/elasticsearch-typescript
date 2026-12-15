import { compileSafeRegex } from "./safe-regex.js";
import { badRequest } from "./errors.js";

type TokenKind = "word" | "identifier" | "string" | "number" | "parameter" | "symbol";

interface Token {
  kind: TokenKind;
  value: string;
}

type SqlLiteral = string | number | boolean | null;
export type SqlAggregateOperation = "COUNT" | "SUM" | "AVG" | "MIN" | "MAX";

export type SqlExpression =
  | { kind: "literal"; value: SqlLiteral }
  | { kind: "field"; field: string }
  | { kind: "unary"; operator: "+" | "-"; expression: SqlExpression }
  | { kind: "binary"; operator: "+" | "-" | "*" | "/" | "%" | "||"; left: SqlExpression; right: SqlExpression }
  | { kind: "function"; name: string; args: SqlExpression[] }
  | { kind: "aggregate"; operation: SqlAggregateOperation; field: string; distinct: boolean };

export type SqlPredicate =
  | { kind: "logical"; operator: "AND" | "OR"; left: SqlPredicate; right: SqlPredicate }
  | { kind: "not"; predicate: SqlPredicate }
  | { kind: "comparison"; field: string; operator: "=" | "!=" | "<>" | ">" | ">=" | "<" | "<="; value: SqlLiteral }
  | { kind: "in"; field: string; values: SqlLiteral[]; not: boolean }
  | { kind: "like"; field: string; pattern: string; not: boolean }
  | { kind: "between"; field: string; lower: SqlLiteral; upper: SqlLiteral; not: boolean }
  | { kind: "null"; field: string; not: boolean };

export interface SqlProjection {
  kind: "field" | "star" | "aggregate" | "expression";
  name: string;
  field?: string;
  operation?: SqlAggregateOperation;
  distinct?: boolean;
  expression?: SqlExpression;
}

export function sqlAggregateReference(projection: SqlProjection): string | undefined {
  if (projection.kind !== "aggregate" || !projection.operation) return undefined;
  const field = projection.field ?? "*";
  return `${projection.operation}(${projection.distinct ? "DISTINCT " : ""}${field})`;
}

export function sqlExpressionAggregates(expression: SqlExpression): SqlProjection[] {
  if (expression.kind === "aggregate") {
    const projection: SqlProjection = {
      kind: "aggregate",
      operation: expression.operation,
      name: "",
      field: expression.field,
      distinct: expression.distinct,
    };
    projection.name = sqlAggregateReference(projection)!;
    return [projection];
  }
  if (expression.kind === "unary") return sqlExpressionAggregates(expression.expression);
  if (expression.kind === "binary") return [...sqlExpressionAggregates(expression.left), ...sqlExpressionAggregates(expression.right)];
  if (expression.kind === "function") return expression.args.flatMap(sqlExpressionAggregates);
  return [];
}

export function sqlProjectionAggregates(projection: SqlProjection): SqlProjection[] {
  if (projection.kind === "aggregate") return [projection];
  return projection.kind === "expression" && projection.expression ? sqlExpressionAggregates(projection.expression) : [];
}

export function sqlExpressionFields(expression: SqlExpression, includeAggregateFields = true): string[] {
  if (expression.kind === "field") return [expression.field];
  if (expression.kind === "aggregate") return includeAggregateFields ? [expression.field].filter((field) => field !== "*") : [];
  if (expression.kind === "unary") return sqlExpressionFields(expression.expression, includeAggregateFields);
  if (expression.kind === "binary") return [
    ...sqlExpressionFields(expression.left, includeAggregateFields),
    ...sqlExpressionFields(expression.right, includeAggregateFields),
  ];
  if (expression.kind === "function") return expression.args.flatMap((argument) => sqlExpressionFields(argument, includeAggregateFields));
  return [];
}

export function sqlProjectionFields(projection: SqlProjection, includeAggregateFields = true): string[] {
  if (projection.kind === "field") return projection.field ? [projection.field] : [];
  if (projection.kind === "aggregate") return includeAggregateFields && projection.field && projection.field !== "*" ? [projection.field] : [];
  return projection.kind === "expression" && projection.expression
    ? sqlExpressionFields(projection.expression, includeAggregateFields)
    : [];
}

export function sqlPlanAggregates(plan: SqlPlan): SqlProjection[] {
  const projections = [...plan.projections.flatMap(sqlProjectionAggregates), ...(plan.havingAggregates ?? [])];
  const unique = new Map<string, SqlProjection>();
  for (const projection of projections) {
    const reference = sqlAggregateReference(projection);
    if (reference && !unique.has(reference)) unique.set(reference, projection);
  }
  return [...unique.values()];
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
  having?: SqlPredicate;
  havingAggregates?: SqlProjection[];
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
    if (["<=", ">=", "<>", "!=", "||"].includes(twoCharacter)) {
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

const SQL_AGGREGATES = new Set<SqlAggregateOperation>(["COUNT", "SUM", "AVG", "MIN", "MAX"]);
const SQL_SCALAR_FUNCTIONS = new Set([
  "ABS", "CEIL", "CEILING", "FLOOR", "ROUND", "LOWER", "LCASE", "UPPER", "UCASE", "LENGTH", "CHAR_LENGTH",
  "CONCAT", "COALESCE", "IFNULL", "NULLIF", "SUBSTRING", "SUBSTR", "TRIM", "SQRT", "POWER", "MOD",
]);

function sqlExpressionName(expression: SqlExpression): string {
  if (expression.kind === "literal") return expression.value === null ? "NULL" : String(expression.value);
  if (expression.kind === "field") return expression.field;
  if (expression.kind === "aggregate") {
    return `${expression.operation}(${expression.distinct ? "DISTINCT " : ""}${expression.field})`;
  }
  if (expression.kind === "unary") return `${expression.operator}${sqlExpressionName(expression.expression)}`;
  if (expression.kind === "binary") return `${sqlExpressionName(expression.left)} ${expression.operator} ${sqlExpressionName(expression.right)}`;
  return `${expression.name}(${expression.args.map(sqlExpressionName).join(", ")})`;
}

function sqlExpressionTopAggregate(expression: SqlExpression): SqlProjection | undefined {
  if (expression.kind !== "aggregate") return undefined;
  const projection: SqlProjection = {
    kind: "aggregate",
    operation: expression.operation,
    name: "",
    field: expression.field,
    distinct: expression.distinct,
  };
  projection.name = sqlAggregateReference(projection)!;
  return projection;
}

function sqlExpressionWithoutTableAlias(expression: SqlExpression, alias: string): SqlExpression {
  if (expression.kind === "field") {
    return expression.field.startsWith(`${alias}.`)
      ? { ...expression, field: expression.field.slice(alias.length + 1) }
      : expression;
  }
  if (expression.kind === "unary") return { ...expression, expression: sqlExpressionWithoutTableAlias(expression.expression, alias) };
  if (expression.kind === "binary") return {
    ...expression,
    left: sqlExpressionWithoutTableAlias(expression.left, alias),
    right: sqlExpressionWithoutTableAlias(expression.right, alias),
  };
  if (expression.kind === "function") return { ...expression, args: expression.args.map((argument) => sqlExpressionWithoutTableAlias(argument, alias)) };
  if (expression.kind === "aggregate" && expression.field.startsWith(`${alias}.`)) {
    return { ...expression, field: expression.field.slice(alias.length + 1) };
  }
  return expression;
}

class Parser {
  readonly #tokens: Token[];
  readonly #parameters: unknown[];
  #position = 0;
  #parameterPosition = 0;
  #tableAlias: string | undefined;
  #allowAggregatePredicate = false;
  #havingAggregates: SqlProjection[] = [];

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

  #normalizedIdentifierPath(first: string): string {
    const parts = [first];
    while (this.#consumeSymbol(".")) parts.push(this.#identifier());
    if (this.#tableAlias && parts[0] === this.#tableAlias && parts.length > 1) parts.shift();
    return parts.join(".");
  }

  #aggregatePredicateReference(): string | undefined {
    const token = this.#current();
    if (!this.#allowAggregatePredicate || token?.kind !== "word" || !this.#symbolAt(1, "(")) return undefined;
    const operation = token.value.toUpperCase();
    if (!["COUNT", "SUM", "AVG", "MIN", "MAX"].includes(operation)) return undefined;
    this.#position += 1;
    this.#expectSymbol("(");
    const distinct = this.#consumeWord("DISTINCT");
    const field = this.#consumeSymbol("*") ? "*" : this.#identifierPath();
    this.#expectSymbol(")");
    const projection: SqlProjection = {
      kind: "aggregate",
      operation: operation as NonNullable<SqlProjection["operation"]>,
      name: "",
      field,
      distinct,
    };
    projection.name = sqlAggregateReference(projection)!;
    this.#havingAggregates.push(projection);
    return projection.name;
  }

  #symbolAt(offset: number, value: string): boolean {
    const token = this.#tokens[this.#position + offset];
    return token?.kind === "symbol" && token.value === value;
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
    const expression = this.#expression();
    const aggregate = sqlExpressionTopAggregate(expression);
    const projection = expression.kind === "field"
      ? { kind: "field" as const, field: expression.field, name: expression.field }
      : aggregate ?? { kind: "expression" as const, expression, name: sqlExpressionName(expression) };
    return this.#projectionAlias(projection);
  }

  #expression(minimumPrecedence = 0): SqlExpression {
    let left = this.#expressionPrefix();
    for (;;) {
      const token = this.#current();
      if (token?.kind !== "symbol") break;
      const precedence = token.value === "||" ? 1 : ["+", "-"].includes(token.value) ? 2 : ["*", "/", "%"].includes(token.value) ? 3 : -1;
      if (precedence < minimumPrecedence || precedence < 0) break;
      const operator = this.#take().value as Extract<SqlExpression, { kind: "binary" }> ["operator"];
      left = { kind: "binary", operator, left, right: this.#expression(precedence + 1) };
    }
    return left;
  }

  #expressionPrefix(): SqlExpression {
    if (this.#consumeSymbol("+")) return { kind: "unary", operator: "+", expression: this.#expressionPrefix() };
    if (this.#consumeSymbol("-")) return { kind: "unary", operator: "-", expression: this.#expressionPrefix() };
    if (this.#consumeSymbol("(")) {
      const expression = this.#expression();
      this.#expectSymbol(")");
      return expression;
    }
    const token = this.#take();
    if (token.kind === "number") return { kind: "literal", value: Number(token.value) };
    if (token.kind === "string") return { kind: "literal", value: token.value };
    if (token.kind === "parameter") {
      this.#position -= 1;
      return { kind: "literal", value: this.#value() };
    }
    if (token.kind !== "word" && token.kind !== "identifier") {
      throw badRequest(`SQL expected an expression but found [${token.value}]`);
    }
    const keyword = token.value.toUpperCase();
    if (token.kind === "word" && ["NULL", "TRUE", "FALSE"].includes(keyword)) {
      return { kind: "literal", value: keyword === "NULL" ? null : keyword === "TRUE" };
    }
    if (!this.#consumeSymbol("(")) {
      return { kind: "field", field: this.#normalizedIdentifierPath(token.value) };
    }
    if (SQL_AGGREGATES.has(keyword as SqlAggregateOperation)) {
      const distinct = this.#consumeWord("DISTINCT");
      let field: string;
      if (this.#consumeSymbol("*")) field = "*";
      else {
        const fieldToken = this.#take();
        if (fieldToken.kind !== "word" && fieldToken.kind !== "identifier") {
          throw badRequest(`SQL aggregate [${keyword}] requires a field name`);
        }
        field = this.#normalizedIdentifierPath(fieldToken.value);
      }
      if (field === "*" && distinct) throw badRequest(`SQL aggregate [${keyword}] cannot use DISTINCT with *`);
      this.#expectSymbol(")");
      return { kind: "aggregate", operation: keyword as SqlAggregateOperation, field, distinct };
    }
    if (!SQL_SCALAR_FUNCTIONS.has(keyword)) throw badRequest(`SQL function [${token.value}] is not supported`);
    const args: SqlExpression[] = [];
    if (!this.#consumeSymbol(")")) {
      do args.push(this.#expression()); while (this.#consumeSymbol(","));
      this.#expectSymbol(")");
    }
    this.#validateFunctionArity(keyword, args.length);
    return { kind: "function", name: keyword, args };
  }

  #validateFunctionArity(name: string, count: number): void {
    const valid = name === "CONCAT" ? count >= 1
      : name === "COALESCE" ? count >= 1
        : name === "ROUND" || name === "SUBSTRING" || name === "SUBSTR" ? count === 2 || count === 3
          : name === "IFNULL" || name === "NULLIF" || name === "POWER" || name === "MOD" ? count === 2
            : count === 1;
    if (!valid) throw badRequest(`SQL function [${name}] received an invalid number of arguments`);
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
    const field = this.#aggregatePredicateReference() ?? this.#identifierPath();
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
    let having: SqlPredicate | undefined;
    if (this.#consumeWord("HAVING")) {
      this.#allowAggregatePredicate = true;
      try {
        having = this.#predicate();
      } finally {
        this.#allowAggregatePredicate = false;
      }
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
    const hasAggregate = projections.some((projection) => sqlProjectionAggregates(projection).length > 0);
    if (hasAggregate && projections.some((projection) => projection.kind === "star")) {
      throw badRequest("SQL SELECT * cannot be combined with aggregate functions");
    }
    const selectedFields = projections.flatMap((projection) => sqlProjectionFields(projection, false)).map((field) =>
      this.#tableAlias && field.startsWith(`${this.#tableAlias}.`) ? field.slice(this.#tableAlias.length + 1) : field);
    if ((hasAggregate || groupBy.length > 0) && selectedFields.some((field) => !groupBy.includes(field))) {
      throw badRequest("SQL selected fields must appear in GROUP BY when aggregate functions are used");
    }
    if (distinct && hasAggregate) throw badRequest("SQL DISTINCT cannot be combined with aggregate functions");
    if (having && ((!hasAggregate && this.#havingAggregates.length === 0) || groupBy.length === 0)) {
      throw badRequest("SQL HAVING requires GROUP BY and aggregate functions");
    }
    if (having) {
      const availableHavingFields = new Set([
        ...groupBy,
        ...projections.flatMap((projection) => [projection.name, projection.field, sqlAggregateReference(projection)].filter((field): field is string => field !== undefined)),
        ...this.#havingAggregates.map((projection) => sqlAggregateReference(projection)!),
      ]);
      for (const field of sqlPredicateFields(having)) {
        if (![...availableHavingFields].some((available) => available.toLowerCase() === field.toLowerCase())) {
          throw badRequest(`SQL HAVING field [${field}] must refer to a grouped or aggregate column`);
        }
      }
    }
    const projectedAggregateReferences = new Set(projections.flatMap(sqlProjectionAggregates)
      .map((projection) => sqlAggregateReference(projection)!));
    const havingAggregates = this.#havingAggregates.filter((projection, position, all) => {
      const reference = sqlAggregateReference(projection)!;
      return !projectedAggregateReferences.has(reference) && all.findIndex((candidate) => sqlAggregateReference(candidate) === reference) === position;
    });
    const normalizedProjections = this.#tableAlias
      ? projections.map((projection) => {
        const originalAggregateReference = sqlAggregateReference(projection);
        const originalExpressionName = projection.expression ? sqlExpressionName(projection.expression) : undefined;
        const field = projection.field?.startsWith(`${this.#tableAlias}.`)
          ? projection.field.slice(this.#tableAlias!.length + 1)
          : projection.field;
        const expression = projection.expression
          ? sqlExpressionWithoutTableAlias(projection.expression, this.#tableAlias!)
          : undefined;
        const normalized = { ...projection, ...(field !== undefined ? { field } : {}), ...(expression ? { expression } : {}) };
        if (normalized.kind === "aggregate" && projection.name === originalAggregateReference) {
          normalized.name = sqlAggregateReference(normalized)!;
        }
        if (normalized.kind === "expression" && expression && projection.name === originalExpressionName) {
          normalized.name = sqlExpressionName(expression);
        }
        return normalized;
      })
      : projections;
    return {
      query: "",
      index,
      projections: normalizedProjections,
      distinct,
      ...(predicate ? { predicate } : {}),
      ...(having ? { having } : {}),
      ...(havingAggregates.length > 0 ? { havingAggregates } : {}),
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

function sqlPredicateFields(predicate: SqlPredicate): string[] {
  if (predicate.kind === "logical") return [...sqlPredicateFields(predicate.left), ...sqlPredicateFields(predicate.right)];
  if (predicate.kind === "not") return sqlPredicateFields(predicate.predicate);
  return [predicate.field];
}

function sqlFieldValue(fields: Record<string, unknown>, name: string): unknown {
  if (Object.hasOwn(fields, name)) return fields[name];
  const matchingName = Object.keys(fields).find((field) => field.toLowerCase() === name.toLowerCase());
  return matchingName === undefined ? undefined : fields[matchingName];
}

function compareSqlValues(left: unknown, right: unknown): number {
  if (typeof left === "number" && typeof right === "number") return left < right ? -1 : left > right ? 1 : 0;
  if (typeof left === "boolean" && typeof right === "boolean") return Number(left) - Number(right);
  return Buffer.compare(Buffer.from(String(left), "utf8"), Buffer.from(String(right), "utf8"));
}

function sqlLikeExpression(pattern: string): RegExp {
  let source = "^";
  for (const character of pattern) {
    if (character === "%") source += ".*";
    else if (character === "_") source += ".";
    else source += character.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  }
  return compileSafeRegex(`${source}$`, "su", "SQL LIKE pattern");
}

function evaluateSqlPredicate(predicate: SqlPredicate, fields: Record<string, unknown>): boolean | null {
  if (predicate.kind === "logical") {
    const left = evaluateSqlPredicate(predicate.left, fields);
    const right = evaluateSqlPredicate(predicate.right, fields);
    if (predicate.operator === "AND") {
      if (left === false || right === false) return false;
      return left === null || right === null ? null : true;
    }
    if (left === true || right === true) return true;
    return left === null || right === null ? null : false;
  }
  if (predicate.kind === "not") {
    const value = evaluateSqlPredicate(predicate.predicate, fields);
    return value === null ? null : !value;
  }
  const value = sqlFieldValue(fields, predicate.field);
  if (predicate.kind === "null") return (value === null || value === undefined) === !predicate.not;
  if (value === null || value === undefined) return null;
  if (predicate.kind === "comparison") {
    if (predicate.value === null) return null;
    const comparison = compareSqlValues(value, predicate.value);
    if (predicate.operator === "=") return comparison === 0;
    if (predicate.operator === "!=" || predicate.operator === "<>") return comparison !== 0;
    if (predicate.operator === ">") return comparison > 0;
    if (predicate.operator === ">=") return comparison >= 0;
    if (predicate.operator === "<") return comparison < 0;
    return comparison <= 0;
  }
  if (predicate.kind === "in") {
    const matches = predicate.values.some((candidate) => candidate !== null && compareSqlValues(value, candidate) === 0);
    if (matches) return !predicate.not;
    if (predicate.values.includes(null)) return null;
    return predicate.not;
  }
  if (predicate.kind === "like") {
    const matches = sqlLikeExpression(predicate.pattern).test(String(value));
    return predicate.not ? !matches : matches;
  }
  if (predicate.lower === null || predicate.upper === null) return null;
  const matches = compareSqlValues(value, predicate.lower) >= 0 && compareSqlValues(value, predicate.upper) <= 0;
  return predicate.not ? !matches : matches;
}

export function matchesSqlPredicate(predicate: SqlPredicate, fields: Record<string, unknown>): boolean {
  return evaluateSqlPredicate(predicate, fields) === true;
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
    : plan.distinct ? [...new Set(plan.projections.flatMap((projection) => sqlProjectionFields(projection, false)))] : [];
  const selectedMetrics = plan.projections.flatMap(sqlProjectionAggregates);
  const metrics = sqlPlanAggregates(plan);
  const computedSort = plan.orderBy.some(({ field }) => plan.projections.some((projection) =>
    projection.name.toLowerCase() === field.toLowerCase() && projection.kind === "expression"));
  const computedSortSize = Math.min(10_000, Math.max(fetchSize, plan.offset + (plan.limit ?? fetchSize)));
  const request: Record<string, unknown> = {
    query: plan.predicate ? predicateQuery(plan.predicate) : { match_all: {} },
    size: computedSort ? computedSortSize : Math.min(fetchSize, plan.limit ?? fetchSize),
    from: computedSort || plan.distinct && groupFields.length === 0 ? 0 : plan.offset,
    _source: false,
    track_total_hits: true,
  };
  if (plan.orderBy.length > 0 && !computedSort) {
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
        ? plan.orderBy.find(({ field }) => selectedMetrics.some((metric) => metric.name === field || sqlAggregateReference(metric) === field))
        : undefined;
      const orderedProjection = metricOrder ? selectedMetrics.find((metric) => metric.name === metricOrder.field || sqlAggregateReference(metric) === metricOrder.field) : undefined;
      const orderedReference = orderedProjection ? sqlAggregateReference(orderedProjection) : undefined;
      const orderedMetric = orderedReference ? metrics.findIndex((metric) => sqlAggregateReference(metric) === orderedReference) : -1;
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
          size: Math.max(1, Math.min(10_000, plan.having || computedSort ? 10_000 : (plan.limit ?? 10_000) + plan.offset)),
          order: termsOrder,
        },
      };
      const children: Record<string, unknown> = {};
      const hasMetricAggregations = metrics.some((metric) => !(metric.operation === "COUNT" && metric.field === "*"));
      if (position < groupFields.length - 1 || hasMetricAggregations) {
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
    const fields = [...new Set(plan.projections.flatMap((projection) => sqlProjectionFields(projection, false)))]
      .filter((field) => !["_id", "_index", "_score"].includes(field))
      .map((field) => ({ field }));
    if (fields.length > 0) request.fields = fields;
  }
  return request;
}

export function sqlQueryObject(plan: SqlPlan): unknown {
  return plan.predicate ? predicateQuery(plan.predicate) : { match_all: {} };
}
