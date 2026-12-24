import { compileSafeRegex } from "./safe-regex.js";
import { badRequest } from "./errors.js";
import { dateMillis } from "./date-query.js";
import { percentileKey } from "./percentile.js";

type TokenKind = "word" | "identifier" | "string" | "number" | "parameter" | "symbol";

interface Token {
  kind: TokenKind;
  value: string;
}

type SqlLiteral = string | number | boolean | null;
export type SqlAggregateOperation =
  | "COUNT"
  | "SUM"
  | "AVG"
  | "MIN"
  | "MAX"
  | "STDDEV_POP"
  | "STDDEV_SAMP"
  | "VAR_POP"
  | "VAR_SAMP"
  | "SUM_OF_SQUARES"
  | "KURTOSIS"
  | "MAD"
  | "PERCENTILE"
  | "PERCENTILE_RANK"
  | "SKEWNESS";
type SqlComparisonOperator = "=" | "!=" | "<>" | ">" | ">=" | "<" | "<=";

export interface SqlIntervalValue {
  type: string;
  months: number;
  nanoseconds: bigint;
}

export type SqlCaseCondition =
  | { kind: "logical"; operator: "AND" | "OR"; left: SqlCaseCondition; right: SqlCaseCondition }
  | { kind: "not"; condition: SqlCaseCondition }
  | { kind: "truthy"; expression: SqlExpression }
  | { kind: "comparison"; left: SqlExpression; operator: SqlComparisonOperator; right: SqlExpression }
  | { kind: "null"; expression: SqlExpression; not: boolean }
  | { kind: "in"; expression: SqlExpression; values: SqlExpression[]; not: boolean }
  | { kind: "like"; expression: SqlExpression; pattern: SqlExpression; not: boolean }
  | { kind: "between"; expression: SqlExpression; lower: SqlExpression; upper: SqlExpression; not: boolean };

type SqlCaseWhen =
  | { kind: "condition"; condition: SqlCaseCondition }
  | { kind: "expression"; expression: SqlExpression };

export type SqlExpression =
  | { kind: "literal"; value: SqlLiteral }
  | { kind: "interval"; value: SqlIntervalValue; source: string }
  | { kind: "field"; field: string }
  | { kind: "unary"; operator: "+" | "-"; expression: SqlExpression }
  | { kind: "binary"; operator: "+" | "-" | "*" | "/" | "%" | "||"; left: SqlExpression; right: SqlExpression }
  | { kind: "function"; name: string; args: SqlExpression[] }
  | { kind: "iif"; condition: SqlCaseCondition; whenTrue: SqlExpression; whenFalse?: SqlExpression }
  | { kind: "aggregate"; operation: SqlAggregateOperation; field: string; distinct: boolean; inputExpression?: SqlExpression; parameters?: SqlExpression[] }
  | { kind: "case"; input?: SqlExpression; arms: Array<{ when: SqlCaseWhen; then: SqlExpression }>; otherwise?: SqlExpression };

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
  inputExpression?: SqlExpression;
  parameters?: SqlExpression[];
  expression?: SqlExpression;
}

export function sqlAggregateReference(projection: SqlProjection): string | undefined {
  if (projection.kind !== "aggregate" || !projection.operation) return undefined;
  const field = projection.inputExpression ? sqlExpressionName(projection.inputExpression) : projection.field ?? "*";
  const parameters = projection.parameters?.map((parameter) => parameter.kind === "literal" && typeof parameter.value === "string"
    ? `'${parameter.value.replaceAll("'", "''")}'`
    : sqlExpressionName(parameter)) ?? [];
  return `${projection.operation}(${projection.distinct ? "DISTINCT " : ""}${field}${parameters.length > 0 ? `, ${parameters.join(", ")}` : ""})`;
}

function sqlConstantExpressionValue(expression: SqlExpression): SqlLiteral {
  if (expression.kind === "literal") return expression.value;
  if (expression.kind === "unary") {
    const value = sqlConstantExpressionValue(expression.expression);
    if (value === null) return null;
    if (typeof value !== "number") throw badRequest("SQL aggregate parameters must be numeric constant expressions");
    return expression.operator === "-" ? -value : value;
  }
  if (expression.kind === "binary") {
    const left = sqlConstantExpressionValue(expression.left);
    const right = sqlConstantExpressionValue(expression.right);
    if (left === null || right === null) return null;
    if (expression.operator === "||") return `${left}${right}`;
    if (typeof left !== "number" || typeof right !== "number") {
      throw badRequest("SQL aggregate parameters must be numeric constant expressions");
    }
    switch (expression.operator) {
      case "+": return left + right;
      case "-": return left - right;
      case "*": return left * right;
      case "/": return left / right;
      case "%": return left % right;
    }
  }
  if (expression.kind === "function") {
    const values = expression.args.map(sqlConstantExpressionValue);
    if (values.some((value) => value === null)) return null;
    if (values.some((value) => typeof value !== "number")) {
      throw badRequest("SQL aggregate parameters must be numeric constant expressions");
    }
    const numbers = values as number[];
    const first = numbers[0];
    const second = numbers[1];
    switch (expression.name) {
      case "ABS": return Math.abs(first!);
      case "CBRT": return Math.cbrt(first!);
      case "CEIL":
      case "CEILING": return Math.ceil(first!);
      case "E": return Math.E;
      case "EXP": return Math.exp(first!);
      case "FLOOR": return Math.floor(first!);
      case "LOG": return second === undefined ? Math.log(first!) : Math.log(second!) / Math.log(first!);
      case "LOG10": return Math.log10(first!);
      case "MOD": return first! % second!;
      case "PI": return Math.PI;
      case "POWER": return Math.pow(first!, second!);
      case "ROUND": {
        const scale = Math.pow(10, second ?? 0);
        return Math.round(first! * scale) / scale;
      }
      case "SIGN":
      case "SIGNUM": return Math.sign(first!);
      case "SQRT": return Math.sqrt(first!);
      case "TRUNC":
      case "TRUNCATE": {
        const scale = Math.pow(10, second ?? 0);
        return Math.trunc(first! * scale) / scale;
      }
      default: throw badRequest(`SQL aggregate parameter function [${expression.name}] must be a supported constant expression`);
    }
  }
  throw badRequest("SQL aggregate parameters must be constant expressions");
}

export function sqlAggregateParameterValues(projection: SqlProjection): SqlLiteral[] {
  return (projection.parameters ?? []).map(sqlConstantExpressionValue);
}

export function sqlAggregateResultProperty(operation: SqlAggregateOperation): string {
  switch (operation) {
    case "STDDEV_POP": return "std_deviation";
    case "STDDEV_SAMP": return "std_deviation_sampling";
    case "VAR_POP": return "variance";
    case "VAR_SAMP": return "variance_sampling";
    case "SUM_OF_SQUARES": return "sum_of_squares";
    case "KURTOSIS": return "kurtosis";
    case "SKEWNESS": return "skewness";
    case "PERCENTILE":
    case "PERCENTILE_RANK": return "values";
    default: return "value";
  }
}

export function sqlExpressionAggregates(expression: SqlExpression): SqlProjection[] {
  if (expression.kind === "aggregate") {
    const projection: SqlProjection = {
      kind: "aggregate",
      operation: expression.operation,
      name: "",
      field: expression.field,
      distinct: expression.distinct,
      ...(expression.inputExpression ? { inputExpression: expression.inputExpression } : {}),
      ...(expression.parameters ? { parameters: expression.parameters } : {}),
    };
    projection.name = sqlAggregateReference(projection)!;
    return [projection];
  }
  if (expression.kind === "unary") return sqlExpressionAggregates(expression.expression);
  if (expression.kind === "binary") return [...sqlExpressionAggregates(expression.left), ...sqlExpressionAggregates(expression.right)];
  if (expression.kind === "function") return expression.args.flatMap(sqlExpressionAggregates);
  if (expression.kind === "iif") return [
    ...sqlCaseConditionAggregates(expression.condition),
    ...sqlExpressionAggregates(expression.whenTrue),
    ...(expression.whenFalse ? sqlExpressionAggregates(expression.whenFalse) : []),
  ];
  if (expression.kind === "case") return [
    ...(expression.input ? sqlExpressionAggregates(expression.input) : []),
    ...expression.arms.flatMap((arm) => [
      ...(arm.when.kind === "condition" ? sqlCaseConditionAggregates(arm.when.condition) : sqlExpressionAggregates(arm.when.expression)),
      ...sqlExpressionAggregates(arm.then),
    ]),
    ...(expression.otherwise ? sqlExpressionAggregates(expression.otherwise) : []),
  ];
  return [];
}

function sqlCaseConditionAggregates(condition: SqlCaseCondition): SqlProjection[] {
  if (condition.kind === "logical") return [...sqlCaseConditionAggregates(condition.left), ...sqlCaseConditionAggregates(condition.right)];
  if (condition.kind === "not") return sqlCaseConditionAggregates(condition.condition);
  if (condition.kind === "truthy") return sqlExpressionAggregates(condition.expression);
  if (condition.kind === "comparison") return [...sqlExpressionAggregates(condition.left), ...sqlExpressionAggregates(condition.right)];
  if (condition.kind === "null") return sqlExpressionAggregates(condition.expression);
  if (condition.kind === "in") return [...sqlExpressionAggregates(condition.expression), ...condition.values.flatMap(sqlExpressionAggregates)];
  if (condition.kind === "like") return [...sqlExpressionAggregates(condition.expression), ...sqlExpressionAggregates(condition.pattern)];
  return [
    ...sqlExpressionAggregates(condition.expression),
    ...sqlExpressionAggregates(condition.lower),
    ...sqlExpressionAggregates(condition.upper),
  ];
}

export function sqlProjectionAggregates(projection: SqlProjection): SqlProjection[] {
  if (projection.kind === "aggregate") return [projection];
  return projection.kind === "expression" && projection.expression ? sqlExpressionAggregates(projection.expression) : [];
}

export function sqlExpressionFields(expression: SqlExpression, includeAggregateFields = true): string[] {
  if (expression.kind === "field") return [expression.field];
  if (expression.kind === "aggregate") return [
    ...(includeAggregateFields
      ? expression.inputExpression
        ? sqlExpressionFields(expression.inputExpression, true)
        : [expression.field].filter((field) => field !== "*")
      : []),
    ...(expression.parameters ?? []).flatMap((parameter) => sqlExpressionFields(parameter, includeAggregateFields)),
  ];
  if (expression.kind === "unary") return sqlExpressionFields(expression.expression, includeAggregateFields);
  if (expression.kind === "binary") return [
    ...sqlExpressionFields(expression.left, includeAggregateFields),
    ...sqlExpressionFields(expression.right, includeAggregateFields),
  ];
  if (expression.kind === "function") return expression.args.flatMap((argument) => sqlExpressionFields(argument, includeAggregateFields));
  if (expression.kind === "iif") return [
    ...sqlCaseConditionFields(expression.condition, includeAggregateFields),
    ...sqlExpressionFields(expression.whenTrue, includeAggregateFields),
    ...(expression.whenFalse ? sqlExpressionFields(expression.whenFalse, includeAggregateFields) : []),
  ];
  if (expression.kind === "case") return [
    ...(expression.input ? sqlExpressionFields(expression.input, includeAggregateFields) : []),
    ...expression.arms.flatMap((arm) => [
      ...(arm.when.kind === "condition"
        ? sqlCaseConditionFields(arm.when.condition, includeAggregateFields)
        : sqlExpressionFields(arm.when.expression, includeAggregateFields)),
      ...sqlExpressionFields(arm.then, includeAggregateFields),
    ]),
    ...(expression.otherwise ? sqlExpressionFields(expression.otherwise, includeAggregateFields) : []),
  ];
  return [];
}

function sqlCaseConditionFields(condition: SqlCaseCondition, includeAggregateFields: boolean): string[] {
  if (condition.kind === "logical") return [
    ...sqlCaseConditionFields(condition.left, includeAggregateFields),
    ...sqlCaseConditionFields(condition.right, includeAggregateFields),
  ];
  if (condition.kind === "not") return sqlCaseConditionFields(condition.condition, includeAggregateFields);
  if (condition.kind === "truthy") return sqlExpressionFields(condition.expression, includeAggregateFields);
  if (condition.kind === "comparison") return [
    ...sqlExpressionFields(condition.left, includeAggregateFields),
    ...sqlExpressionFields(condition.right, includeAggregateFields),
  ];
  if (condition.kind === "null") return sqlExpressionFields(condition.expression, includeAggregateFields);
  if (condition.kind === "in") return [
    ...sqlExpressionFields(condition.expression, includeAggregateFields),
    ...condition.values.flatMap((value) => sqlExpressionFields(value, includeAggregateFields)),
  ];
  if (condition.kind === "like") return [
    ...sqlExpressionFields(condition.expression, includeAggregateFields),
    ...sqlExpressionFields(condition.pattern, includeAggregateFields),
  ];
  return [
    ...sqlExpressionFields(condition.expression, includeAggregateFields),
    ...sqlExpressionFields(condition.lower, includeAggregateFields),
    ...sqlExpressionFields(condition.upper, includeAggregateFields),
  ];
}

export function sqlProjectionFields(projection: SqlProjection, includeAggregateFields = true): string[] {
  if (projection.kind === "field") return projection.field ? [projection.field] : [];
  if (projection.kind === "aggregate") return includeAggregateFields
    ? projection.inputExpression
      ? sqlExpressionFields(projection.inputExpression, true)
      : projection.field && projection.field !== "*" ? [projection.field] : []
    : [];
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
  /** The fields mapped as `date`, known once the columns are resolved. */
  dateFields?: ReadonlySet<string>;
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

export type SqlMetadataQuery =
  | { kind: "show_catalogs" }
  | { kind: "show_functions"; like?: string }
  | {
    kind: "show_tables" | "show_columns";
    catalog?: string;
    catalogLike?: string;
    includeFrozen: boolean;
    table?: string;
    tableLike?: string;
  };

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

export function parseSqlMetadataQuery(query: string): SqlMetadataQuery | undefined {
  if (typeof query !== "string" || query.trim().length === 0) return undefined;
  const tokens = tokenize(query);
  let position = 0;
  const current = (): Token | undefined => tokens[position];
  const isWord = (value: string): boolean => current()?.kind === "word" && current()?.value.toUpperCase() === value;
  const consumeWord = (value: string): boolean => {
    if (!isWord(value)) return false;
    position += 1;
    return true;
  };
  const expectWord = (value: string): void => {
    if (!consumeWord(value)) throw badRequest(`SQL expected [${value}]`);
  };
  const consumeSymbol = (value: string): boolean => {
    if (current()?.kind !== "symbol" || current()?.value !== value) return false;
    position += 1;
    return true;
  };
  const value = (description: string): string => {
    const token = current();
    if (!token || !["word", "identifier", "string"].includes(token.kind)) {
      throw badRequest(`SQL expected ${description}`);
    }
    position += 1;
    return token.value;
  };
  const tableIdentifier = (): string => {
    const first = current();
    let identifier = "";
    if (first?.kind === "symbol" && first.value === "*") {
      identifier = "*";
      position += 1;
    } else if (first?.kind === "symbol" && first.value === "-") {
      position += 1;
      identifier = `-${value("a table identifier")}`;
    } else identifier = value("a table identifier");
    while (current()?.kind === "symbol" && [".", "-", "*"].includes(current()!.value)) {
      const separator = current()!.value;
      position += 1;
      if (separator === "*") identifier += "*";
      else if (current()?.kind === "symbol" && current()?.value === "*") {
        identifier += `${separator}*`;
        position += 1;
      } else identifier += separator + value("a table identifier");
    }
    return identifier;
  };
  const finish = (): void => {
    consumeSymbol(";");
    if (current()) throw badRequest(`SQL token [${current()!.value}] is not supported here`);
  };

  if (!isWord("SHOW") && !isWord("DESC") && !isWord("DESCRIBE")) return undefined;
  if (consumeWord("SHOW")) {
    if (consumeWord("CATALOGS")) {
      finish();
      return { kind: "show_catalogs" };
    }
    if (consumeWord("FUNCTIONS")) {
      const like = consumeWord("LIKE") ? value("a SQL LIKE pattern") : undefined;
      finish();
      return { kind: "show_functions", ...(like === undefined ? {} : { like }) };
    }
    const command = consumeWord("TABLES") ? "show_tables"
      : consumeWord("COLUMNS") ? "show_columns"
        : undefined;
    if (!command) throw badRequest("SQL SHOW supports CATALOGS, TABLES, COLUMNS, or FUNCTIONS");
    let catalog: string | undefined;
    let catalogLike: string | undefined;
    if (consumeWord("CATALOG")) {
      if (consumeWord("LIKE")) catalogLike = value("a catalog LIKE pattern");
      else catalog = value("a catalog identifier");
    }
    const includeFrozen = consumeWord("INCLUDE") ? (expectWord("FROZEN"), true) : false;
    let table: string | undefined;
    let tableLike: string | undefined;
    if (command === "show_columns") {
      if (!consumeWord("FROM") && !consumeWord("IN")) throw badRequest("SQL SHOW COLUMNS requires [FROM] or [IN]");
    }
    if (consumeWord("LIKE")) tableLike = value("a table LIKE pattern");
    else if (current()) table = tableIdentifier();
    if (command === "show_columns" && table === undefined && tableLike === undefined) {
      throw badRequest("SQL SHOW COLUMNS requires a table identifier or LIKE pattern");
    }
    finish();
    return {
      kind: command,
      ...(catalog === undefined ? {} : { catalog }),
      ...(catalogLike === undefined ? {} : { catalogLike }),
      includeFrozen,
      ...(table === undefined ? {} : { table }),
      ...(tableLike === undefined ? {} : { tableLike }),
    };
  }

  position += 1;
  const command = "show_columns";
  consumeWord("TABLE");
  let catalog: string | undefined;
  let catalogLike: string | undefined;
  if (consumeWord("CATALOG")) {
    if (consumeWord("LIKE")) catalogLike = value("a catalog LIKE pattern");
    else catalog = value("a catalog identifier");
  }
  const includeFrozen = consumeWord("INCLUDE") ? (expectWord("FROZEN"), true) : false;
  let table: string | undefined;
  let tableLike: string | undefined;
  if (consumeWord("LIKE")) tableLike = value("a table LIKE pattern");
  else if (current()) table = tableIdentifier();
  if (table === undefined && tableLike === undefined) throw badRequest("SQL DESCRIBE requires a table identifier or LIKE pattern");
  finish();
  return {
    kind: command,
    ...(catalog === undefined ? {} : { catalog }),
    ...(catalogLike === undefined ? {} : { catalogLike }),
    includeFrozen,
    ...(table === undefined ? {} : { table }),
    ...(tableLike === undefined ? {} : { tableLike }),
  };
}

const SQL_INTERVAL_DAY_NANOS = 86_400_000_000_000n;
const SQL_INTERVAL_HOUR_NANOS = 3_600_000_000_000n;
const SQL_INTERVAL_MINUTE_NANOS = 60_000_000_000n;
const SQL_INTERVAL_SECOND_NANOS = 1_000_000_000n;

function sqlIntervalUnit(value: string): string {
  const unit = value.toLowerCase().replace(/s$/u, "");
  if (!["year", "month", "day", "hour", "minute", "second"].includes(unit)) {
    throw badRequest(`SQL INTERVAL has an unsupported unit [${value}]`);
  }
  return unit;
}

function sqlIntervalType(start: string, end?: string): string {
  return `interval_${start}${end ? `_to_${end}` : ""}`;
}

function sqlIntervalDecimal(value: string, scale: bigint): bigint {
  const match = /^([+-]?)(\d+)(?:\.(\d+))?$/u.exec(value);
  if (!match) throw badRequest(`SQL INTERVAL value [${value}] is invalid`);
  const fraction = match[3] ?? "";
  if (fraction.length > 9 && /[1-9]/u.test(fraction.slice(9))) {
    throw badRequest("SQL INTERVAL supports up to nanosecond precision");
  }
  const whole = BigInt(match[2]!);
  let amount = whole * scale;
  if (fraction.length > 0) {
    if (scale % SQL_INTERVAL_SECOND_NANOS !== 0n) {
      throw badRequest("fractional SQL INTERVAL values are only valid for seconds");
    }
    const fractionNanos = BigInt(fraction.slice(0, 9).padEnd(9, "0"));
    amount += fractionNanos * (scale / SQL_INTERVAL_SECOND_NANOS);
  }
  return match[1] === "-" ? -amount : amount;
}

function sqlIntervalInteger(value: string): bigint {
  const match = /^([+-]?)(\d+)$/u.exec(value);
  if (!match) throw badRequest(`SQL INTERVAL value [${value}] must be an integer`);
  const result = BigInt(match[2]!);
  return match[1] === "-" ? -result : result;
}

function sqlIntervalValue(value: SqlLiteral, startToken: string, endToken?: string): SqlIntervalValue {
  if (value === null || typeof value === "boolean") throw badRequest("SQL INTERVAL requires a numeric or string value");
  const start = sqlIntervalUnit(startToken);
  const end = endToken === undefined ? undefined : sqlIntervalUnit(endToken);
  const yearMonth = start === "year" || start === "month";
  if (end !== undefined) {
    const validPair = yearMonth
      ? start === "year" && end === "month"
      : start === "day" && ["hour", "minute", "second"].includes(end)
        || start === "hour" && ["minute", "second"].includes(end)
        || start === "minute" && end === "second";
    if (!validPair) throw badRequest(`SQL INTERVAL range [${startToken} TO ${endToken}] is invalid`);
  }
  const type = sqlIntervalType(start, end);
  if (yearMonth) {
    let months: bigint;
    if (end === "month") {
      const match = /^([+-]?)(\d+)-(\d+)$/u.exec(String(value));
      if (!match) throw badRequest(`SQL INTERVAL value [${String(value)}] must use [years-months] format`);
      const years = BigInt(match[2]!);
      const remainingMonths = BigInt(match[3]!);
      if (remainingMonths > 11n) throw badRequest("SQL INTERVAL month component must be between 0 and 11");
      months = (years * 12n + remainingMonths) * (match[1] === "-" ? -1n : 1n);
    } else {
      const count = sqlIntervalInteger(String(value));
      months = start === "year" ? count * 12n : count;
    }
    const numericMonths = Number(months);
    if (!Number.isSafeInteger(numericMonths)) throw badRequest("SQL INTERVAL value is outside the supported range");
    return { type, months: numericMonths, nanoseconds: 0n };
  }

  if (end === undefined) {
    const scales: Record<string, bigint> = {
      day: SQL_INTERVAL_DAY_NANOS,
      hour: SQL_INTERVAL_HOUR_NANOS,
      minute: SQL_INTERVAL_MINUTE_NANOS,
      second: SQL_INTERVAL_SECOND_NANOS,
    };
    if (start !== "second" && String(value).includes(".")) {
      throw badRequest(`SQL INTERVAL unit [${start}] requires an integer value`);
    }
    const nanoseconds = sqlIntervalDecimal(String(value), scales[start]!);
    return { type, months: 0, nanoseconds };
  }

  const text = String(value);
  const sign = (valueText: string): { sign: bigint; unsigned: string } => {
    const match = /^([+-]?)(.*)$/u.exec(valueText);
    if (!match || !match[2]) throw badRequest(`SQL INTERVAL value [${valueText}] is invalid`);
    return { sign: match[1] === "-" ? -1n : 1n, unsigned: match[2] };
  };
  const { sign: intervalSign, unsigned } = sign(text);
  let dayCount = 0n;
  let hourCount = 0n;
  let minuteCount = 0n;
  let secondValue = "0";
  if (start === "day") {
    if (end === "hour") {
      const match = /^(\d+)\s+(\d+)$/u.exec(unsigned);
      if (!match) throw badRequest(`SQL INTERVAL value [${text}] must use [days hours] format`);
      dayCount = BigInt(match[1]!);
      hourCount = BigInt(match[2]!);
    } else if (end === "minute") {
      const match = /^(\d+)\s+(\d+):(\d+)$/u.exec(unsigned);
      if (!match) throw badRequest(`SQL INTERVAL value [${text}] must use [days hours:minutes] format`);
      dayCount = BigInt(match[1]!);
      hourCount = BigInt(match[2]!);
      minuteCount = BigInt(match[3]!);
    } else {
      const match = /^(\d+)\s+(\d+):(\d+):(\d+(?:\.\d+)?)$/u.exec(unsigned);
      if (!match) throw badRequest(`SQL INTERVAL value [${text}] must use [days hours:minutes:seconds] format`);
      dayCount = BigInt(match[1]!);
      hourCount = BigInt(match[2]!);
      minuteCount = BigInt(match[3]!);
      secondValue = match[4]!;
    }
    if (hourCount > 23n) throw badRequest("SQL INTERVAL hour component must be between 0 and 23");
  } else if (start === "hour") {
    if (end === "minute") {
      const match = /^(\d+):(\d+)$/u.exec(unsigned);
      if (!match) throw badRequest(`SQL INTERVAL value [${text}] must use [hours:minutes] format`);
      hourCount = BigInt(match[1]!);
      minuteCount = BigInt(match[2]!);
    } else {
      const match = /^(\d+):(\d+):(\d+(?:\.\d+)?)$/u.exec(unsigned);
      if (!match) throw badRequest(`SQL INTERVAL value [${text}] must use [hours:minutes:seconds] format`);
      hourCount = BigInt(match[1]!);
      minuteCount = BigInt(match[2]!);
      secondValue = match[3]!;
    }
  } else {
    const match = /^(\d+):(\d+(?:\.\d+)?)$/u.exec(unsigned);
    if (!match) throw badRequest(`SQL INTERVAL value [${text}] must use [minutes:seconds] format`);
    minuteCount = BigInt(match[1]!);
    secondValue = match[2]!;
  }
  if (minuteCount > 59n) throw badRequest("SQL INTERVAL minute component must be between 0 and 59");
  const seconds = sqlIntervalDecimal(secondValue, SQL_INTERVAL_SECOND_NANOS);
  const absoluteSeconds = seconds < 0n ? -seconds : seconds;
  if (absoluteSeconds >= 60n * SQL_INTERVAL_SECOND_NANOS) throw badRequest("SQL INTERVAL second component must be less than 60");
  const nanoseconds = intervalSign * (
    dayCount * SQL_INTERVAL_DAY_NANOS
    + hourCount * SQL_INTERVAL_HOUR_NANOS
    + minuteCount * SQL_INTERVAL_MINUTE_NANOS
    + seconds
  );
  return { type, months: 0, nanoseconds };
}

const SQL_AGGREGATES = new Set<SqlAggregateOperation>([
  "COUNT", "SUM", "AVG", "MIN", "MAX", "STDDEV_POP", "STDDEV_SAMP", "VAR_POP", "VAR_SAMP", "SUM_OF_SQUARES",
  "KURTOSIS", "MAD", "PERCENTILE", "PERCENTILE_RANK", "SKEWNESS",
]);
const SQL_EXTENDED_STATS_AGGREGATES = new Set<SqlAggregateOperation>([
  "STDDEV_POP", "STDDEV_SAMP", "VAR_POP", "VAR_SAMP", "SUM_OF_SQUARES",
]);
const SQL_MATRIX_STATS_AGGREGATES = new Set<SqlAggregateOperation>(["KURTOSIS", "SKEWNESS"]);

interface SqlPercentileConfiguration {
  value: number | null;
  method: "tdigest" | "hdr";
  methodParameter?: number;
}

function sqlPercentileConfiguration(projection: SqlProjection): SqlPercentileConfiguration {
  const parameters = sqlAggregateParameterValues(projection);
  if (parameters.length < 1 || parameters.length > 3) {
    throw badRequest(`SQL aggregate [${projection.operation}] requires between 2 and 4 arguments`);
  }
  const value = parameters[0];
  if (value !== null && (typeof value !== "number" || !Number.isFinite(value))) {
    throw badRequest(`SQL aggregate [${projection.operation}] requires a numeric constant parameter`);
  }
  if (projection.operation === "PERCENTILE" && typeof value === "number" && (value < 0 || value > 100)) {
    throw badRequest("SQL PERCENTILE parameter must be between 0 and 100");
  }
  const methodValue = parameters[1];
  const method = methodValue === undefined ? "tdigest" : methodValue;
  if (method !== "tdigest" && method !== "hdr") {
    throw badRequest(`SQL aggregate [${projection.operation}] method must be [tdigest] or [hdr]`);
  }
  const rawMethodParameter = parameters[2];
  if (rawMethodParameter !== undefined && rawMethodParameter !== null && typeof rawMethodParameter !== "number") {
    throw badRequest(`SQL aggregate [${projection.operation}] method parameter must be numeric`);
  }
  const methodParameter = typeof rawMethodParameter === "number" ? rawMethodParameter : undefined;
  if (methodParameter !== undefined && !Number.isFinite(methodParameter)) {
    throw badRequest(`SQL aggregate [${projection.operation}] method parameter must be finite`);
  }
  if (method === "tdigest" && methodParameter !== undefined && methodParameter < 0) {
    throw badRequest("SQL tdigest compression must be greater than or equal to 0");
  }
  if (method === "hdr" && methodParameter !== undefined
    && (!Number.isInteger(methodParameter) || methodParameter < 0 || methodParameter > 5)) {
    throw badRequest("SQL HDR significant value digits must be an integer between 0 and 5");
  }
  return {
    value: value as number | null,
    method,
    ...(methodParameter === undefined ? {} : { methodParameter }),
  };
}

function sqlPercentileAggregationOptions(configuration: SqlPercentileConfiguration): Record<string, unknown> {
  if (configuration.method === "hdr") {
    return { hdr: { number_of_significant_value_digits: configuration.methodParameter ?? 3 } };
  }
  return { tdigest: { compression: configuration.methodParameter ?? 100 } };
}

function sqlAggregateOrderProperty(projection: SqlProjection): string {
  if (projection.operation === "PERCENTILE" || projection.operation === "PERCENTILE_RANK") {
    const configuration = sqlPercentileConfiguration(projection);
    return `values.${configuration.value === null ? "null" : percentileKey(configuration.value)}`;
  }
  if (SQL_MATRIX_STATS_AGGREGATES.has(projection.operation!)) return "value";
  return sqlAggregateResultProperty(projection.operation!);
}
const SQL_SCALAR_FUNCTIONS = new Set([
  "ABS", "ACOS", "ASIN", "ATAN", "ATAN2", "CBRT", "CEIL", "CEILING", "COS", "COSH", "COT", "DEGREES",
  "E", "EXP", "EXPM1", "FLOOR", "LOG", "LOG10", "PI", "POWER", "RADIANS", "RAND", "RANDOM", "ROUND",
  "SIGN", "SIGNUM", "SIN", "SINH", "SQRT", "TAN", "TRUNC", "TRUNCATE", "LOWER", "LCASE", "UPPER", "UCASE", "LENGTH", "CHAR_LENGTH",
  "ASCII", "BIT_LENGTH", "CHAR", "CONCAT", "COALESCE", "GREATEST", "IFNULL", "IIF", "INSERT", "ISNULL", "LEAST",
  "LEFT", "LOCATE", "LTRIM", "NULLIF", "NVL", "OCTET_LENGTH", "POSITION", "REPEAT", "REPLACE", "RIGHT", "RTRIM",
  "SPACE", "STARTS_WITH", "SUBSTRING", "SUBSTR", "TRIM", "MOD", "EXTRACT", "DATE_ADD", "DATEADD", "DATE_DIFF", "DATEDIFF",
  "TIMESTAMP_ADD", "TIMESTAMPADD", "TIMESTAMP_DIFF", "TIMESTAMPDIFF", "DATE_PART", "DATEPART", "DATE_TRUNC", "DATETRUNC",
  "DATETIME_FORMAT", "DATETIME_PARSE", "TIME_PARSE", "DATE_FORMAT", "DATE_PARSE", "YEAR", "MONTH", "DAY", "DAY_OF_MONTH",
  "DOM", "DAY_OF_WEEK", "DAYOFWEEK", "DOW", "DAY_OF_YEAR", "DOY", "HOUR", "HOUR_OF_DAY", "MINUTE", "MINUTE_OF_DAY",
  "MINUTE_OF_HOUR", "SECOND", "SECOND_OF_MINUTE", "QUARTER", "WEEK", "WEEK_OF_YEAR", "WEEKDAY", "ISO_DAY_OF_WEEK",
  "MONTH_OF_YEAR", "ISODAYOFWEEK", "ISODOW", "IDOW", "ISO_WEEK_OF_YEAR", "ISOWEEKOFYEAR", "ISOWEEK", "IWOY", "IW", "TODAY", "NOW",
  "CURRENT_DATE", "CURDATE", "CURRENT_TIME", "CURTIME", "CURRENT_TIMESTAMP", "DAY_NAME", "DAYNAME", "MONTH_NAME", "MONTHNAME",
]);

function sqlExpressionName(expression: SqlExpression): string {
  if (expression.kind === "literal") return expression.value === null ? "NULL" : String(expression.value);
  if (expression.kind === "interval") return expression.source;
  if (expression.kind === "field") return expression.field;
  if (expression.kind === "aggregate") {
    const parameters = expression.parameters?.map((parameter) => parameter.kind === "literal" && typeof parameter.value === "string"
      ? `'${parameter.value.replaceAll("'", "''")}'`
      : sqlExpressionName(parameter)) ?? [];
    const input = expression.inputExpression ? sqlExpressionName(expression.inputExpression) : expression.field;
    return `${expression.operation}(${expression.distinct ? "DISTINCT " : ""}${input}${parameters.length > 0 ? `, ${parameters.join(", ")}` : ""})`;
  }
  if (expression.kind === "unary") return `${expression.operator}${sqlExpressionName(expression.expression)}`;
  if (expression.kind === "binary") return `${sqlExpressionName(expression.left)} ${expression.operator} ${sqlExpressionName(expression.right)}`;
  if (expression.kind === "iif") return `IIF(${sqlCaseConditionName(expression.condition)}, ${sqlExpressionName(expression.whenTrue)}${expression.whenFalse ? `, ${sqlExpressionName(expression.whenFalse)}` : ""})`;
  if (expression.kind === "case") {
    const input = expression.input ? ` ${sqlExpressionName(expression.input)}` : "";
    const arms = expression.arms.map((arm) => {
      const when = arm.when.kind === "condition" ? sqlCaseConditionName(arm.when.condition) : sqlExpressionName(arm.when.expression);
      return ` WHEN ${when} THEN ${sqlExpressionName(arm.then)}`;
    }).join("");
    return `CASE${input}${arms}${expression.otherwise ? ` ELSE ${sqlExpressionName(expression.otherwise)}` : ""} END`;
  }
  return `${expression.name}(${expression.args.map(sqlExpressionName).join(", ")})`;
}

function sqlCaseConditionName(condition: SqlCaseCondition): string {
  if (condition.kind === "logical") return `(${sqlCaseConditionName(condition.left)} ${condition.operator} ${sqlCaseConditionName(condition.right)})`;
  if (condition.kind === "not") return `NOT (${sqlCaseConditionName(condition.condition)})`;
  if (condition.kind === "truthy") return sqlExpressionName(condition.expression);
  if (condition.kind === "comparison") return `${sqlExpressionName(condition.left)} ${condition.operator} ${sqlExpressionName(condition.right)}`;
  if (condition.kind === "null") return `${sqlExpressionName(condition.expression)} IS ${condition.not ? "NOT " : ""}NULL`;
  if (condition.kind === "in") return `${sqlExpressionName(condition.expression)} ${condition.not ? "NOT " : ""}IN (${condition.values.map(sqlExpressionName).join(", ")})`;
  if (condition.kind === "like") return `${sqlExpressionName(condition.expression)} ${condition.not ? "NOT " : ""}LIKE ${sqlExpressionName(condition.pattern)}`;
  return `${sqlExpressionName(condition.expression)} ${condition.not ? "NOT " : ""}BETWEEN ${sqlExpressionName(condition.lower)} AND ${sqlExpressionName(condition.upper)}`;
}

function sqlExpressionTopAggregate(expression: SqlExpression): SqlProjection | undefined {
  if (expression.kind !== "aggregate") return undefined;
  const projection: SqlProjection = {
    kind: "aggregate",
    operation: expression.operation,
    name: "",
    field: expression.field,
    distinct: expression.distinct,
    ...(expression.inputExpression ? { inputExpression: expression.inputExpression } : {}),
    ...(expression.parameters ? { parameters: expression.parameters } : {}),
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
  if (expression.kind === "iif") return {
    ...expression,
    condition: sqlCaseConditionWithoutTableAlias(expression.condition, alias),
    whenTrue: sqlExpressionWithoutTableAlias(expression.whenTrue, alias),
    ...(expression.whenFalse ? { whenFalse: sqlExpressionWithoutTableAlias(expression.whenFalse, alias) } : {}),
  };
  if (expression.kind === "case") return {
    ...expression,
    ...(expression.input ? { input: sqlExpressionWithoutTableAlias(expression.input, alias) } : {}),
    arms: expression.arms.map((arm) => ({
      when: arm.when.kind === "condition"
        ? { kind: "condition", condition: sqlCaseConditionWithoutTableAlias(arm.when.condition, alias) }
        : { kind: "expression", expression: sqlExpressionWithoutTableAlias(arm.when.expression, alias) },
      then: sqlExpressionWithoutTableAlias(arm.then, alias),
    })),
    ...(expression.otherwise ? { otherwise: sqlExpressionWithoutTableAlias(expression.otherwise, alias) } : {}),
  };
  if (expression.kind === "aggregate") {
    return {
      ...expression,
      ...(expression.inputExpression ? { inputExpression: sqlExpressionWithoutTableAlias(expression.inputExpression, alias) } : {}),
      ...(expression.field.startsWith(`${alias}.`) ? { field: expression.field.slice(alias.length + 1) } : {}),
    };
  }
  return expression;
}

function sqlCaseConditionWithoutTableAlias(condition: SqlCaseCondition, alias: string): SqlCaseCondition {
  if (condition.kind === "logical") return {
    ...condition,
    left: sqlCaseConditionWithoutTableAlias(condition.left, alias),
    right: sqlCaseConditionWithoutTableAlias(condition.right, alias),
  };
  if (condition.kind === "not") return { ...condition, condition: sqlCaseConditionWithoutTableAlias(condition.condition, alias) };
  if (condition.kind === "truthy" || condition.kind === "null") return {
    ...condition,
    expression: sqlExpressionWithoutTableAlias(condition.expression, alias),
  };
  if (condition.kind === "comparison") return {
    ...condition,
    left: sqlExpressionWithoutTableAlias(condition.left, alias),
    right: sqlExpressionWithoutTableAlias(condition.right, alias),
  };
  if (condition.kind === "in") return {
    ...condition,
    expression: sqlExpressionWithoutTableAlias(condition.expression, alias),
    values: condition.values.map((value) => sqlExpressionWithoutTableAlias(value, alias)),
  };
  if (condition.kind === "like") return {
    ...condition,
    expression: sqlExpressionWithoutTableAlias(condition.expression, alias),
    pattern: sqlExpressionWithoutTableAlias(condition.pattern, alias),
  };
  return {
    ...condition,
    expression: sqlExpressionWithoutTableAlias(condition.expression, alias),
    lower: sqlExpressionWithoutTableAlias(condition.lower, alias),
    upper: sqlExpressionWithoutTableAlias(condition.upper, alias),
  };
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
    if (token.kind === "word" && keyword === "CASE") return this.#caseExpression();
    if (token.kind === "word" && keyword === "INTERVAL") {
      const value = this.#value();
      const startUnit = this.#take();
      if (startUnit.kind !== "word") throw badRequest("SQL INTERVAL requires a leading date/time unit");
      const endUnit = this.#consumeWord("TO") ? this.#take() : undefined;
      if (endUnit && endUnit.kind !== "word") throw badRequest("SQL INTERVAL requires a trailing date/time unit after [TO]");
      const intervalValue = sqlIntervalValue(value, startUnit.value, endUnit?.value);
      const sourceValue = typeof value === "string" ? `'${value.replaceAll("'", "''")}'` : String(value);
      return {
        kind: "interval",
        value: intervalValue,
        source: `INTERVAL ${sourceValue} ${startUnit.value}${endUnit ? ` TO ${endUnit.value}` : ""}`,
      };
    }
    if (token.kind === "word" && ["CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP"].includes(keyword) && !this.#symbol("(")) {
      return { kind: "function", name: keyword, args: [] };
    }
    if (token.kind === "word" && ["NULL", "TRUE", "FALSE"].includes(keyword)) {
      return { kind: "literal", value: keyword === "NULL" ? null : keyword === "TRUE" };
    }
    if (!this.#consumeSymbol("(")) {
      return { kind: "field", field: this.#normalizedIdentifierPath(token.value) };
    }
    if (SQL_AGGREGATES.has(keyword as SqlAggregateOperation)) {
      const distinct = this.#consumeWord("DISTINCT");
      let field: string;
      let inputExpression: SqlExpression | undefined;
      const supportsExpressionInput = keyword === "MAD" || keyword === "PERCENTILE" || keyword === "PERCENTILE_RANK";
      if (this.#consumeSymbol("*")) field = "*";
      else if (supportsExpressionInput) {
        inputExpression = this.#expression();
        if (sqlExpressionAggregates(inputExpression).length > 0) {
          throw badRequest(`SQL aggregate [${keyword}] cannot contain another aggregate in its input expression`);
        }
        field = inputExpression.kind === "field" ? inputExpression.field : sqlExpressionName(inputExpression);
      }
      else {
        const fieldToken = this.#take();
        if (fieldToken.kind !== "word" && fieldToken.kind !== "identifier") {
          throw badRequest(`SQL aggregate [${keyword}] requires a field name`);
        }
        field = this.#normalizedIdentifierPath(fieldToken.value);
      }
      if (field === "*" && distinct) throw badRequest(`SQL aggregate [${keyword}] cannot use DISTINCT with *`);
      if (distinct && keyword !== "COUNT") {
        throw badRequest(`SQL aggregate [${keyword}] does not support DISTINCT yet it was specified`);
      }
      const hasPercentileParameters = keyword === "PERCENTILE" || keyword === "PERCENTILE_RANK";
      let parameters: SqlExpression[] | undefined;
      if (hasPercentileParameters) {
        if (distinct) throw badRequest(`SQL aggregate [${keyword}] does not support DISTINCT yet it was specified`);
        if (field === "*") throw badRequest(`SQL aggregate [${keyword}] requires a field name`);
        if (!this.#consumeSymbol(",")) throw badRequest(`SQL aggregate [${keyword}] requires a numeric parameter`);
        parameters = [];
        do parameters.push(this.#expression()); while (this.#consumeSymbol(","));
        if (parameters.length < 1 || parameters.length > 3) {
          throw badRequest(`SQL aggregate [${keyword}] requires between 2 and 4 arguments`);
        }
        if (parameters.some((parameter) => sqlExpressionFields(parameter).length > 0)) {
          throw badRequest(`SQL aggregate [${keyword}] parameters must be constant expressions`);
        }
      }
      this.#expectSymbol(")");
      return {
        kind: "aggregate",
        operation: keyword as SqlAggregateOperation,
        field,
        distinct,
        ...(inputExpression && inputExpression.kind !== "field" ? { inputExpression } : {}),
        ...(parameters === undefined ? {} : { parameters }),
      };
    }
    if (!SQL_SCALAR_FUNCTIONS.has(keyword)) throw badRequest(`SQL function [${token.value}] is not supported`);
    if (keyword === "EXTRACT") {
      const unit = this.#take();
      if (unit.kind !== "word" && unit.kind !== "identifier") throw badRequest("SQL EXTRACT requires a date/time field");
      this.#expectWord("FROM");
      const expression = this.#expression();
      this.#expectSymbol(")");
      return { kind: "function", name: "DATE_PART", args: [{ kind: "literal", value: unit.value.toLowerCase() }, expression] };
    }
    if (keyword === "IIF") {
      const condition = this.#caseCondition();
      this.#expectSymbol(",");
      const whenTrue = this.#expression();
      const whenFalse = this.#consumeSymbol(",") ? this.#expression() : undefined;
      this.#expectSymbol(")");
      return { kind: "iif", condition, whenTrue, ...(whenFalse === undefined ? {} : { whenFalse }) };
    }
    const args: SqlExpression[] = [];
    if (!this.#consumeSymbol(")")) {
      do args.push(this.#expression()); while (this.#consumeSymbol(","));
      this.#expectSymbol(")");
    }
    this.#validateFunctionArity(keyword, args.length);
    return { kind: "function", name: keyword, args };
  }

  #caseExpression(): SqlExpression {
    let input: SqlExpression | undefined;
    const searched = this.#consumeWord("WHEN");
    if (!searched) {
      input = this.#expression();
      this.#expectWord("WHEN");
    }
    const arms: Array<{ when: SqlCaseWhen; then: SqlExpression }> = [];
    do {
      const when: SqlCaseWhen = input === undefined
        ? { kind: "condition", condition: this.#caseCondition() }
        : { kind: "expression", expression: this.#expression() };
      this.#expectWord("THEN");
      arms.push({ when, then: this.#expression() });
    } while (this.#consumeWord("WHEN"));
    const otherwise = this.#consumeWord("ELSE") ? this.#expression() : undefined;
    this.#expectWord("END");
    if (arms.length === 0) throw badRequest("SQL CASE requires at least one WHEN clause");
    return { kind: "case", ...(input === undefined ? {} : { input }), arms, ...(otherwise === undefined ? {} : { otherwise }) };
  }

  #caseCondition(): SqlCaseCondition {
    return this.#caseOrCondition();
  }

  #caseOrCondition(): SqlCaseCondition {
    let condition = this.#caseAndCondition();
    while (this.#consumeWord("OR")) condition = { kind: "logical", operator: "OR", left: condition, right: this.#caseAndCondition() };
    return condition;
  }

  #caseAndCondition(): SqlCaseCondition {
    let condition = this.#caseNotCondition();
    while (this.#consumeWord("AND")) condition = { kind: "logical", operator: "AND", left: condition, right: this.#caseNotCondition() };
    return condition;
  }

  #caseNotCondition(): SqlCaseCondition {
    if (this.#consumeWord("NOT")) return { kind: "not", condition: this.#caseNotCondition() };
    if (this.#symbol("(") && !this.#parenthesizedCaseConditionHasTrailingOperator()) {
      this.#consumeSymbol("(");
      const condition = this.#caseCondition();
      this.#expectSymbol(")");
      return condition;
    }
    return this.#caseComparisonCondition();
  }

  #parenthesizedCaseConditionHasTrailingOperator(): boolean {
    if (!this.#symbol("(")) return false;
    let depth = 0;
    let closingPosition = -1;
    for (let position = this.#position; position < this.#tokens.length; position += 1) {
      const token = this.#tokens[position]!;
      if (token.kind !== "symbol") continue;
      if (token.value === "(") depth += 1;
      else if (token.value === ")" && --depth === 0) {
        closingPosition = position + 1;
        break;
      }
    }
    const next = closingPosition < 0 ? undefined : this.#tokens[closingPosition];
    return next?.kind === "symbol" && ["=", "!=", "<>", ">", ">=", "<", "<=", "||", "+", "-", "*", "/", "%"].includes(next.value)
      || next?.kind === "word" && ["IS", "IN", "LIKE", "BETWEEN"].includes(next.value.toUpperCase());
  }

  #caseComparisonCondition(): SqlCaseCondition {
    const expression = this.#expression();
    let not = false;
    if (this.#consumeWord("NOT")) not = true;
    if (this.#consumeWord("IS")) {
      const isNot = this.#consumeWord("NOT");
      this.#expectWord("NULL");
      if (not) throw badRequest("SQL CASE condition does not allow NOT before IS NULL");
      return { kind: "null", expression, not: isNot };
    }
    if (this.#consumeWord("IN")) {
      this.#expectSymbol("(");
      const values: SqlExpression[] = [];
      do values.push(this.#expression()); while (this.#consumeSymbol(","));
      this.#expectSymbol(")");
      return { kind: "in", expression, values, not };
    }
    if (this.#consumeWord("LIKE")) {
      const pattern = this.#expression();
      return { kind: "like", expression, pattern, not };
    }
    if (this.#consumeWord("BETWEEN")) {
      const lower = this.#expression();
      this.#expectWord("AND");
      const upper = this.#expression();
      return { kind: "between", expression, lower, upper, not };
    }
    if (not) throw badRequest("SQL CASE NOT must be followed by IN, LIKE, or BETWEEN");
    const token = this.#current();
    if (token?.kind === "symbol" && ["=", "!=", "<>", ">", ">=", "<", "<="].includes(token.value)) {
      this.#position += 1;
      return {
        kind: "comparison",
        left: expression,
        operator: token.value as SqlComparisonOperator,
        right: this.#expression(),
      };
    }
    return { kind: "truthy", expression };
  }

  #validateFunctionArity(name: string, count: number): void {
    const valid = name === "E" || name === "PI" ? count === 0
      : ["CURRENT_DATE", "CURDATE", "TODAY", "NOW"].includes(name) ? count === 0
      : ["CURRENT_TIME", "CURTIME", "CURRENT_TIMESTAMP"].includes(name) ? count === 0 || count === 1
      : name === "CONCAT" ? count === 2
      : name === "INSERT" ? count === 4
      : name === "LOCATE" ? count === 2 || count === 3
      : name === "REPLACE" ? count === 3
      : ["LEFT", "POSITION", "REPEAT", "RIGHT", "STARTS_WITH"].includes(name) ? count === 2
      : name === "COALESCE" ? count >= 1
      : name === "GREATEST" || name === "LEAST" ? count >= 2
      : name === "IIF" ? count === 2 || count === 3
      : ["ROUND", "TRUNC", "TRUNCATE"].includes(name) ? count === 1 || count === 2
      : ["SUBSTRING", "SUBSTR"].includes(name) ? count === 2 || count === 3
      : ["ATAN2", "IFNULL", "ISNULL", "NULLIF", "NVL", "POWER", "MOD"].includes(name) ? count === 2
      : ["DATE_ADD", "DATEADD", "TIMESTAMP_ADD", "TIMESTAMPADD", "DATE_DIFF", "DATEDIFF", "TIMESTAMP_DIFF", "TIMESTAMPDIFF"].includes(name) ? count === 3
      : ["DATE_PART", "DATEPART", "DATE_TRUNC", "DATETRUNC", "DATETIME_FORMAT", "DATETIME_PARSE", "TIME_PARSE", "DATE_FORMAT", "DATE_PARSE"].includes(name) ? count === 2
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
        const inputExpression = projection.inputExpression
          ? sqlExpressionWithoutTableAlias(projection.inputExpression, this.#tableAlias!)
          : undefined;
        const expression = projection.expression
          ? sqlExpressionWithoutTableAlias(projection.expression, this.#tableAlias!)
          : undefined;
        const normalized = {
          ...projection,
          ...(field !== undefined ? { field } : {}),
          ...(inputExpression ? { inputExpression } : {}),
          ...(expression ? { expression } : {}),
        };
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

/** Compares a `date` field with SQL literals, which name points in time whatever the mapping format is. */
function sqlDateRange(field: string, bounds: Record<string, SqlLiteral>): unknown {
  const range = Object.entries(bounds).map(([operator, value]) => {
    const timestamp = dateMillis(value);
    if (!Number.isFinite(timestamp)) throw badRequest(`SQL cannot convert [${String(value)}] to a date for field [${field}]`);
    return [operator, new Date(timestamp).toISOString()] as const;
  });
  return { range: { [field]: { ...Object.fromEntries(range), format: "strict_date_optional_time" } } };
}

function predicateQuery(predicate: SqlPredicate, dateFields?: ReadonlySet<string>): unknown {
  switch (predicate.kind) {
    case "logical":
      return predicate.operator === "AND"
        ? { bool: { filter: [predicateQuery(predicate.left, dateFields), predicateQuery(predicate.right, dateFields)] } }
        : { bool: { should: [predicateQuery(predicate.left, dateFields), predicateQuery(predicate.right, dateFields)], minimum_should_match: 1 } };
    case "not":
      return { bool: { must_not: [predicateQuery(predicate.predicate, dateFields)] } };
    case "null":
      return predicate.not ? { exists: { field: predicate.field } } : { bool: { must_not: [{ exists: { field: predicate.field } }] } };
    case "in": {
      if (predicate.values.includes(null)) return { match_none: {} };
      const terms = dateFields?.has(predicate.field)
        ? { bool: { should: predicate.values.map((value) => sqlDateRange(predicate.field, { gte: value, lte: value })), minimum_should_match: 1 } }
        : { terms: { [predicate.field]: predicate.values } };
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
      const bounds = { gte: predicate.lower, lte: predicate.upper };
      const range = dateFields?.has(predicate.field) && predicate.lower !== null && predicate.upper !== null
        ? sqlDateRange(predicate.field, bounds) : { range: { [predicate.field]: bounds } };
      return predicate.not ? { bool: { must_not: [range] } } : range;
    }
    case "comparison": {
      if (predicate.value === null) return { match_none: {} };
      const { field, value } = predicate;
      const dateField = dateFields?.has(field) === true;
      const equal = dateField ? sqlDateRange(field, { gte: value, lte: value }) : { term: { [field]: value } };
      if (predicate.operator === "=") return equal;
      if (predicate.operator === "!=" || predicate.operator === "<>") {
        return { bool: { filter: [{ exists: { field } }], must_not: [equal] } };
      }
      const rangeOperator = { ">": "gt", ">=": "gte", "<": "lt", "<=": "lte" }[predicate.operator];
      return dateField ? sqlDateRange(field, { [rangeOperator]: value }) : { range: { [field]: { [rangeOperator]: value } } };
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

export function compareSqlValues(left: unknown, right: unknown): number {
  if (typeof left === "number" && typeof right === "number") return left < right ? -1 : left > right ? 1 : 0;
  if (typeof left === "boolean" && typeof right === "boolean") return Number(left) - Number(right);
  return Buffer.compare(Buffer.from(String(left), "utf8"), Buffer.from(String(right), "utf8"));
}

export function sqlLikeExpression(pattern: string): RegExp {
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

class SqlNumericPainlessCompiler {
  readonly #statements: string[] = [];
  #nextVariable = 0;

  compile(expression: SqlExpression): string {
    const result = this.#expression(expression);
    return `${this.#statements.join("\n")}\nreturn ${result};`;
  }

  #local(source: string): string {
    const name = `sql_value_${this.#nextVariable++}`;
    this.#statements.push(`def ${name} = ${source};`);
    return name;
  }

  #expression(expression: SqlExpression): string {
    if (expression.kind === "literal") {
      if (expression.value === null) return "null";
      if (typeof expression.value === "number") return String(expression.value);
      throw badRequest("SQL percentile and MAD input expressions must be numeric");
    }
    if (expression.kind === "field") {
      const field = JSON.stringify(expression.field);
      return this.#local(`doc[${field}].size() == 0 ? null : doc[${field}].value`);
    }
    if (expression.kind === "unary") {
      const value = this.#expression(expression.expression);
      return this.#local(`${value} == null ? null : (${expression.operator}${value})`);
    }
    if (expression.kind === "binary") {
      const left = this.#expression(expression.left);
      const right = this.#expression(expression.right);
      return this.#local(`${left} == null || ${right} == null ? null : (${left} ${expression.operator} ${right})`);
    }
    if (expression.kind === "iif") {
      const condition = this.#condition(expression.condition);
      const whenTrue = this.#expression(expression.whenTrue);
      const whenFalse = expression.whenFalse ? this.#expression(expression.whenFalse) : "null";
      return this.#local(`(${condition}) ? ${whenTrue} : ${whenFalse}`);
    }
    if (expression.kind === "case") {
      const input = expression.input ? this.#expression(expression.input) : undefined;
      let result = expression.otherwise ? this.#expression(expression.otherwise) : "null";
      for (let position = expression.arms.length - 1; position >= 0; position -= 1) {
        const arm = expression.arms[position]!;
        const condition = arm.when.kind === "condition"
          ? this.#condition(arm.when.condition)
          : input === undefined
            ? "false"
            : `${input} != null && ${input} == ${this.#expression(arm.when.expression)}`;
        const value = this.#expression(arm.then);
        result = `(${condition}) ? ${value} : ${result}`;
      }
      return this.#local(result);
    }
    if (expression.kind === "function") return this.#function(expression.name, expression.args);
    throw badRequest("SQL percentile and MAD input expressions must not contain aggregate functions");
  }

  #condition(condition: SqlCaseCondition): string {
    if (condition.kind === "logical") {
      const left = this.#condition(condition.left);
      const right = this.#condition(condition.right);
      return `(${left}) ${condition.operator === "AND" ? "&&" : "||"} (${right})`;
    }
    if (condition.kind === "not") return `!(${this.#condition(condition.condition)})`;
    if (condition.kind === "truthy") {
      const value = this.#expression(condition.expression);
      return `${value} != null && ${value} != 0`;
    }
    if (condition.kind === "comparison") {
      const left = this.#expression(condition.left);
      const right = this.#expression(condition.right);
      const operator = condition.operator === "<>" ? "!=" : condition.operator;
      return `${left} != null && ${right} != null && ${left} ${operator} ${right}`;
    }
    if (condition.kind === "null") {
      const value = this.#expression(condition.expression);
      return condition.not ? `${value} != null` : `${value} == null`;
    }
    if (condition.kind === "in") {
      const value = this.#expression(condition.expression);
      const comparisons = condition.values.map((candidate) => {
        const candidateValue = this.#expression(candidate);
        return `${candidateValue} != null && ${value} == ${candidateValue}`;
      });
      const matches = comparisons.length > 0 ? `(${comparisons.join(" || ")})` : "false";
      return `${value} != null && ${condition.not ? `!${matches}` : matches}`;
    }
    if (condition.kind === "between") {
      const value = this.#expression(condition.expression);
      const lower = this.#expression(condition.lower);
      const upper = this.#expression(condition.upper);
      const matches = `${value} != null && ${lower} != null && ${upper} != null && ${value} >= ${lower} && ${value} <= ${upper}`;
      return condition.not ? `!(${matches})` : matches;
    }
    throw badRequest("SQL percentile and MAD input expressions do not support LIKE conditions");
  }

  #function(name: string, args: SqlExpression[]): string {
    if (name === "E") return "Math.E";
    if (name === "PI") return "Math.PI";
    const values = args.map((argument) => this.#expression(argument));
    if (name === "COALESCE") {
      return values.reduceRight((fallback, value) => `${value} == null ? ${fallback} : ${value}`, "null");
    }
    if (["IFNULL", "ISNULL", "NVL"].includes(name)) return `${values[0]} == null ? ${values[1]} : ${values[0]}`;
    if (name === "NULLIF") return `${values[0]} == null || ${values[0]} == ${values[1]} ? null : ${values[0]}`;
    if (name === "GREATEST" || name === "LEAST") {
      return values.reduce((best, value) => best === undefined ? value
        : `${best} == null ? ${value} : ${value} == null ? ${best} : Math.${name === "GREATEST" ? "max" : "min"}(${best}, ${value})`, undefined as string | undefined) ?? "null";
    }
    const first = values[0] ?? "null";
    const second = values[1];
    const guarded = (source: string): string => this.#local(`${values.map((value) => `${value} == null`).join(" || ") || "false"} ? null : (${source})`);
    const unaryMath: Record<string, string> = {
      ABS: "abs", ACOS: "acos", ASIN: "asin", ATAN: "atan", CBRT: "cbrt", CEIL: "ceil", CEILING: "ceil",
      COS: "cos", COSH: "cosh", EXP: "exp", FLOOR: "floor", LOG10: "log10", SIGN: "signum", SIGNUM: "signum",
      SIN: "sin", SINH: "sinh", SQRT: "sqrt", TAN: "tan",
    };
    if (name === "COT") return guarded(`1.0 / Math.tan(${first})`);
    if (name === "DEGREES") return guarded(`Math.toDegrees(${first})`);
    if (name === "RADIANS") return guarded(`Math.toRadians(${first})`);
    if (name === "EXPM1") return guarded(`Math.exp(${first}) - 1.0`);
    if (name === "ATAN2") return guarded(`Math.atan2(${first}, ${second})`);
    if (name === "POWER") return guarded(`Math.pow(${first}, ${second})`);
    if (name === "LOG") return guarded(second ? `Math.log(${second}) / Math.log(${first})` : `Math.log(${first})`);
    if (name === "MOD") return guarded(`${first} % ${second}`);
    if (name === "RAND" || name === "RANDOM") return guarded("Math.random()");
    if (name === "ROUND") {
      const scale = `Math.pow(10.0, ${second ?? "0.0"})`;
      return guarded(`Math.round(${first} * ${scale}) / ${scale}`);
    }
    if (name === "TRUNC" || name === "TRUNCATE") {
      const scale = `Math.pow(10.0, ${second ?? "0.0"})`;
      return guarded(`(${first} < 0 ? Math.ceil(${first} * ${scale}) : Math.floor(${first} * ${scale})) / ${scale}`);
    }
    const method = unaryMath[name];
    if (method) return guarded(`Math.${method}(${first})`);
    throw badRequest(`SQL function [${name}] is not supported in percentile and MAD input expressions`);
  }
}

function sqlNumericExpressionScript(expression: SqlExpression): string {
  return new SqlNumericPainlessCompiler().compile(expression);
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
    query: plan.predicate ? predicateQuery(plan.predicate, plan.dateFields) : { match_all: {} },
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
      const orderedMetricProperty = orderedProjection?.operation ? sqlAggregateOrderProperty(orderedProjection) : "value";
      const orderedMetricPath = orderedMetric < 0 ? undefined
        : `sql_metric_${orderedMetric}${orderedMetricProperty === "value" ? "" : `.${orderedMetricProperty}`}`;
      const termsOrder: Record<string, string> = requestedOrder
        ? { _key: requestedOrder.order }
        : orderedMetricPath ? { [orderedMetricPath]: metricOrder!.order }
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
      let operation: string;
      let options: Record<string, unknown> = { field: projection.field };
      if (projection.operation === "COUNT") {
        operation = projection.distinct ? "cardinality" : "value_count";
      } else if (SQL_EXTENDED_STATS_AGGREGATES.has(projection.operation!)) {
        operation = "extended_stats";
      } else if (SQL_MATRIX_STATS_AGGREGATES.has(projection.operation!)) {
        operation = "matrix_stats";
        options = { fields: [projection.field], sql_metric: projection.operation!.toLowerCase() };
      } else if (projection.operation === "MAD") {
        operation = "median_absolute_deviation";
        options = projection.inputExpression
          ? { script: { lang: "painless", source: sqlNumericExpressionScript(projection.inputExpression) } }
          : { field: projection.field };
      } else if (projection.operation === "PERCENTILE" || projection.operation === "PERCENTILE_RANK") {
        const configuration = sqlPercentileConfiguration(projection);
        operation = projection.operation === "PERCENTILE" ? "percentiles" : "percentile_ranks";
        options = {
          ...(projection.inputExpression
            ? { script: { lang: "painless", source: sqlNumericExpressionScript(projection.inputExpression) } }
            : { field: projection.field }),
          ...(projection.operation === "PERCENTILE"
            ? { percents: configuration.value === null ? [] : [configuration.value], keyed: true }
            : { values: configuration.value === null ? [] : [configuration.value], keyed: true }),
          ...sqlPercentileAggregationOptions(configuration),
        };
      } else {
        operation = projection.operation!.toLowerCase();
      }
      parent[`sql_metric_${position}`] = { [operation]: options };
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
  return plan.predicate ? predicateQuery(plan.predicate, plan.dateFields) : { match_all: {} };
}
