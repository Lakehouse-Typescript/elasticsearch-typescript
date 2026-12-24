import { ElasticsearchEngine } from "../core/engine.js";
import { badRequest, notFound } from "../core/errors.js";
import { dateValue, formatJavaDate, parseJavaDate, zonedLocalDateTimeToEpoch } from "../core/esql.js";
import { percentileKey } from "../core/percentile.js";
import {
  type SqlCaseCondition,
  type SqlExpression,
  type SqlIntervalValue,
  type SqlPlan,
  type SqlProjection,
  compareSqlValues,
  matchesSqlPredicate,
  sqlAggregateParameterValues,
  sqlAggregateReference,
  sqlAggregateResultProperty,
  sqlLikeExpression,
  sqlPlanAggregates,
  sqlProjectionFields,
} from "../core/sql.js";
import type { SearchHit, SearchResult } from "../core/types.js";
import { asObject } from "./json-object.js";
import type { SqlColumn, SqlEvaluationContext } from "./server-state.js";
function sqlType(type: string) {
    if (["byte", "short"].includes(type))
        return "integer";
    if (["float", "half_float", "scaled_float"].includes(type))
        return "double";
    if (["constant_keyword", "wildcard"].includes(type))
        return "keyword";
    return type || "keyword";
}

function sqlFieldsInMappings(mappings: Record<string,unknown>) {
    const fields = new Map<string, string>();
    const visit = (properties: Record<string,unknown>|ArrayLike<unknown>, prefix = "") => {
        for (const [name, rawDefinition] of Object.entries(properties)) {
            const definition = asObject(rawDefinition) ?? {};
            const field = prefix ? `${prefix}.${name}` : name;
            const nestedProperties = asObject(definition.properties);
            if (nestedProperties)
                visit(nestedProperties, field);
            else
                fields.set(field, sqlType(String(definition.type ?? "object")));
            const multiFields = asObject(definition.fields);
            if (multiFields) {
                for (const [multiName, rawMultiField] of Object.entries(multiFields)) {
                    const multiField = asObject(rawMultiField) ?? {};
                    fields.set(`${field}.${multiName}`, sqlType(String(multiField.type ?? "keyword")));
                }
            }
        }
    };
    visit(asObject(mappings.properties) ?? {});
    return fields;
}

function sqlCaseConditionType(condition: SqlCaseCondition, fields: Map<string, string>) {
    if (condition.kind === "logical") {
        sqlCaseConditionType(condition.left, fields);
        sqlCaseConditionType(condition.right, fields);
        return;
    }
    if (condition.kind === "not") {
        sqlCaseConditionType(condition.condition, fields);
        return;
    }
    if (condition.kind === "truthy") {
        const type = sqlExpressionType(condition.expression, fields);
        if (type !== "boolean" && type !== "null")
            throw badRequest("SQL CASE conditions must have a boolean type");
        return;
    }
    if (condition.kind === "comparison") {
        sqlExpressionType(condition.left, fields);
        sqlExpressionType(condition.right, fields);
        return;
    }
    if (condition.kind === "null") {
        sqlExpressionType(condition.expression, fields);
        return;
    }
    if (condition.kind === "in") {
        sqlExpressionType(condition.expression, fields);
        for (const value of condition.values)
            sqlExpressionType(value, fields);
        return;
    }
    if (condition.kind === "like") {
        sqlExpressionType(condition.expression, fields);
        sqlExpressionType(condition.pattern, fields);
        return;
    }
    sqlExpressionType(condition.expression, fields);
    sqlExpressionType(condition.lower, fields);
    sqlExpressionType(condition.upper, fields);
}

function sqlCompatibleResultType(types: string[], name: string) {
    const nonNullTypes = types.filter((type: string) => type !== "null");
    if (nonNullTypes.length === 0)
        return "null";
    const numericTypes = new Set(["integer", "long", "unsigned_long", "double"]);
    const firstType = nonNullTypes[0]!;
    const incompatibleType = nonNullTypes.find((type: string) => type !== firstType
        && !(numericTypes.has(firstType) && numericTypes.has(type)));
    if (incompatibleType) {
        throw badRequest(`SQL ${name} result type [${incompatibleType}] is incompatible with [${firstType}]`);
    }
    if (nonNullTypes.some((type: string) => type === "double" || type === "unsigned_long"))
        return "double";
    if (nonNullTypes.some((type: string) => type === "long"))
        return "long";
    return firstType;
}

function sqlSameArgumentType(types: string[], name: string) {
    const nonNullTypes = types.filter((type: string) => type !== "null");
    if (nonNullTypes.length === 0)
        return "null";
    const firstType = nonNullTypes[0]!;
    const incompatibleType = nonNullTypes.find((type) => type !== firstType);
    if (incompatibleType) {
        throw badRequest(`SQL ${name} arguments must have matching types [${firstType}] and [${incompatibleType}]`);
    }
    return firstType;
}

const SQL_NUMERIC_TYPES = new Set(["integer", "long", "unsigned_long", "double"]);

const SQL_EXTENDED_STATS_AGGREGATES = new Set(["STDDEV_POP", "STDDEV_SAMP", "VAR_POP", "VAR_SAMP", "SUM_OF_SQUARES"]);

const SQL_DOUBLE_AGGREGATES = new Set([
    ...SQL_EXTENDED_STATS_AGGREGATES, "KURTOSIS", "MAD", "PERCENTILE", "PERCENTILE_RANK", "SKEWNESS",
]);

const SQL_STRING_TYPES = new Set(["keyword", "text", "match_only_text"]);

const SQL_DATE_TIME_TYPES = new Set(["date", "date_nanos", "datetime", "timestamp", "time"]);

const SQL_DATE_EXTRACTOR_FUNCTIONS = new Set([
    "YEAR", "MONTH", "MONTH_OF_YEAR", "DAY", "DAY_OF_MONTH", "DOM", "DAY_OF_WEEK", "DAYOFWEEK", "DOW", "DAY_OF_YEAR", "DOY",
    "HOUR", "HOUR_OF_DAY", "MINUTE", "MINUTE_OF_DAY", "MINUTE_OF_HOUR", "SECOND", "SECOND_OF_MINUTE", "QUARTER", "WEEK",
    "WEEK_OF_YEAR", "WEEKDAY", "ISO_DAY_OF_WEEK", "ISODAYOFWEEK", "ISODOW", "IDOW", "ISO_WEEK_OF_YEAR", "ISOWEEKOFYEAR",
    "ISOWEEK", "IWOY", "IW", "DAY_NAME", "DAYNAME", "MONTH_NAME", "MONTHNAME",
]);

const SQL_MATH_FUNCTIONS = new Set([
    "ABS", "ACOS", "ASIN", "ATAN", "ATAN2", "CBRT", "CEIL", "CEILING", "COS", "COSH", "COT", "DEGREES",
    "EXP", "EXPM1", "FLOOR", "LOG", "LOG10", "MOD", "POWER", "RADIANS", "RAND", "RANDOM", "ROUND",
    "SIGN", "SIGNUM", "SIN", "SINH", "SQRT", "TAN", "TRUNC", "TRUNCATE",
]);

const SQL_STRING_ARGUMENTS: Record<string, number[]> = {
    ASCII: [0], BIT_LENGTH: [0], CHAR_LENGTH: [0], CONCAT: [0, 1], INSERT: [0, 3], LCASE: [0], LEFT: [0], LENGTH: [0],
    LOCATE: [0, 1], LOWER: [0], LTRIM: [0], OCTET_LENGTH: [0], POSITION: [0, 1], REPEAT: [0], REPLACE: [0, 1, 2],
    RIGHT: [0], RTRIM: [0], STARTS_WITH: [0, 1], SUBSTR: [0], SUBSTRING: [0], TRIM: [0], UCASE: [0], UPPER: [0],
};

const SQL_NUMERIC_ARGUMENTS: Record<string, number[]> = {
    CHAR: [0], INSERT: [1, 2], LEFT: [1], LOCATE: [2], REPEAT: [1], RIGHT: [1], SPACE: [0], SUBSTR: [1, 2], SUBSTRING: [1, 2],
};

function sqlRequireFunctionArgumentType(types: string[], name: string, position: number, expected: string) {
    const type = types[position];
    if (type === undefined || type === "null")
        return;
    const acceptedTypes = expected === "string" ? SQL_STRING_TYPES : SQL_NUMERIC_TYPES;
    if (!acceptedTypes.has(type)) {
        throw badRequest(`SQL function [${name}] requires a ${expected} argument at position [${position + 1}], found [${type}]`);
    }
}

function sqlRequireDateTimeArgumentType(types: string[], name: string, position: number) {
    const type = types[position];
    if (type === undefined || type === "null" || SQL_STRING_TYPES.has(type) || SQL_DATE_TIME_TYPES.has(type))
        return;
    throw badRequest(`SQL function [${name}] requires a date/time argument at position [${position + 1}], found [${type}]`);
}

function sqlIsIntervalType(type: string) {
    return sqlIntervalTypeParts(type) !== null;
}

function sqlDateTimeExpressionType(expression: SqlExpression, type: string) {
    if (SQL_DATE_TIME_TYPES.has(type))
        return type === "timestamp" || type === "date_nanos" ? "datetime" : type;
    if (expression.kind !== "literal" || typeof expression.value !== "string")
        return undefined;
    if (/^\d{2}:\d{2}(?::\d{2}(?:\.\d{1,9})?)?(?:Z|[+-]\d{2}:?\d{2})?$/iu.test(expression.value))
        return "time";
    if (/^\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d{1,9})?)?)?(?:Z|[+-]\d{2}:?\d{2})?$/iu.test(expression.value)) {
        return /[T ]/u.test(expression.value) ? "datetime" : "date";
    }
    return undefined;
}

function sqlIsDateTimeExpression(expression: SqlExpression, type: string) {
    return sqlDateTimeExpressionType(expression, type) !== undefined;
}

function sqlExpressionType(expression: SqlExpression, fields: Map<string, string>): string {
    if (expression.kind === "literal") {
        if (typeof expression.value === "string")
            return "keyword";
        if (typeof expression.value === "boolean")
            return "boolean";
        if (expression.value === null)
            return "null";
        return typeof expression.value === "number" && !Number.isSafeInteger(expression.value) ? "double" : "long";
    }
    if (expression.kind === "interval")
        return expression.value.type;
    if (expression.kind === "field") {
        const type = fields.get(expression.field);
        if (!type)
            throw badRequest(`SQL field [${expression.field}] is not mapped`);
        return type;
    }
    if (expression.kind === "aggregate") {
        if (expression.field === "*") {
            if (expression.operation !== "COUNT")
                throw badRequest(`SQL aggregate [${expression.operation}] requires a field name`);
            return "long";
        }
        const fieldType = expression.inputExpression
            ? sqlExpressionType(expression.inputExpression, fields)
            : fields.get(expression.field);
        if (!fieldType)
            throw badRequest(`SQL field [${expression.field}] is not mapped`);
        if (expression.operation === "COUNT")
            return "long";
        if (SQL_DOUBLE_AGGREGATES.has(expression.operation)) {
            if (!SQL_NUMERIC_TYPES.has(fieldType)) {
                const inputKind = expression.inputExpression ? "input expression" : "field";
                throw badRequest(`SQL aggregate [${expression.operation}] requires a numeric ${inputKind}, found [${fieldType}]`);
            }
            return "double";
        }
        if (expression.operation === "AVG" || expression.operation === "SUM")
            return "double";
        return fieldType;
    }
    if (expression.kind === "unary")
        return sqlExpressionType(expression.expression, fields);
    if (expression.kind === "binary") {
        if (expression.operator === "||")
            return "keyword";
        const left = sqlExpressionType(expression.left, fields);
        const right = sqlExpressionType(expression.right, fields);
        const leftInterval = sqlIsIntervalType(left);
        const rightInterval = sqlIsIntervalType(right);
        const leftDateType = sqlDateTimeExpressionType(expression.left, left);
        const rightDateType = sqlDateTimeExpressionType(expression.right, right);
        const leftDate = leftDateType !== undefined;
        const rightDate = rightDateType !== undefined;
        if (leftInterval || rightInterval) {
            if ((expression.operator === "+" || expression.operator === "-") && leftInterval && rightInterval) {
                return sqlMergeIntervalTypes(left, right);
            }
            if (expression.operator === "+" && leftInterval && rightDate)
                return rightDateType === "time" ? "time" : "datetime";
            if ((expression.operator === "+" || expression.operator === "-") && rightInterval && leftDate) {
                const interval = sqlRequiredIntervalTypeParts(right);
                if (leftDateType === "time" && interval.family === "year_month") {
                    throw badRequest("SQL cannot apply a year-month interval to a time value");
                }
                return leftDateType === "time" ? "time" : "datetime";
            }
            if ((expression.operator === "*" || expression.operator === "/")
                && (leftInterval && SQL_NUMERIC_TYPES.has(right) || rightInterval && SQL_NUMERIC_TYPES.has(left))) {
                return leftInterval ? left : right;
            }
            throw badRequest(`SQL operator [${expression.operator}] cannot be applied to [${left}] and [${right}]`);
        }
        if (expression.operator === "-" && leftDate && rightDate)
            return "interval_day_to_second";
        if (leftDate || rightDate) {
            throw badRequest(`SQL operator [${expression.operator}] cannot be applied to [${left}] and [${right}]`);
        }
        return expression.operator === "/" || left === "double" || right === "double" ? "double" : "long";
    }
    if (expression.kind === "case") {
        if (expression.input)
            sqlExpressionType(expression.input, fields);
        for (const arm of expression.arms) {
            if (arm.when.kind === "condition")
                sqlCaseConditionType(arm.when.condition, fields);
            else {
                if (!expression.input)
                    throw badRequest("SQL CASE expression WHEN clauses require an input expression");
                sqlExpressionType(arm.when.expression, fields);
            }
        }
        const resultTypes = [
            ...expression.arms.map((arm) => sqlExpressionType(arm.then, fields)),
            ...(expression.otherwise ? [sqlExpressionType(expression.otherwise, fields)] : []),
        ];
        return sqlCompatibleResultType(resultTypes, "CASE");
    }
    if (expression.kind === "iif") {
        sqlCaseConditionType(expression.condition, fields);
        return sqlCompatibleResultType([
            sqlExpressionType(expression.whenTrue, fields),
            ...(expression.whenFalse ? [sqlExpressionType(expression.whenFalse, fields)] : ["null"]),
        ], "IIF");
    }
    if (expression.name === "E" || expression.name === "PI")
        return "double";
    const argumentTypes = expression.args.map((argument) => sqlExpressionType(argument, fields));
    const firstType = argumentTypes[0] ?? "double";
    if (["CURRENT_DATE", "CURDATE", "TODAY"].includes(expression.name))
        return "date";
    if (["CURRENT_TIME", "CURTIME"].includes(expression.name)) {
        if (argumentTypes.length > 0)
            sqlRequireFunctionArgumentType(argumentTypes, expression.name, 0, "numeric");
        return "time";
    }
    if (["CURRENT_TIMESTAMP", "NOW"].includes(expression.name)) {
        if (argumentTypes.length > 0)
            sqlRequireFunctionArgumentType(argumentTypes, expression.name, 0, "numeric");
        return "datetime";
    }
    if (["DATE_ADD", "DATEADD", "TIMESTAMP_ADD", "TIMESTAMPADD"].includes(expression.name)) {
        sqlRequireFunctionArgumentType(argumentTypes, expression.name, 0, "string");
        sqlRequireFunctionArgumentType(argumentTypes, expression.name, 1, "numeric");
        sqlRequireDateTimeArgumentType(argumentTypes, expression.name, 2);
        return "datetime";
    }
    if (["DATE_DIFF", "DATEDIFF", "TIMESTAMP_DIFF", "TIMESTAMPDIFF"].includes(expression.name)) {
        sqlRequireFunctionArgumentType(argumentTypes, expression.name, 0, "string");
        sqlRequireDateTimeArgumentType(argumentTypes, expression.name, 1);
        sqlRequireDateTimeArgumentType(argumentTypes, expression.name, 2);
        return "integer";
    }
    if (["DATE_PART", "DATEPART"].includes(expression.name)) {
        sqlRequireFunctionArgumentType(argumentTypes, expression.name, 0, "string");
        sqlRequireDateTimeArgumentType(argumentTypes, expression.name, 1);
        return "integer";
    }
    if (["DATE_TRUNC", "DATETRUNC"].includes(expression.name)) {
        sqlRequireFunctionArgumentType(argumentTypes, expression.name, 0, "string");
        if (sqlIsIntervalType(argumentTypes[1] ?? ""))
            return argumentTypes[1]!;
        sqlRequireDateTimeArgumentType(argumentTypes, expression.name, 1);
        return "datetime";
    }
    if (["DATE_FORMAT", "DATETIME_FORMAT"].includes(expression.name)) {
        sqlRequireDateTimeArgumentType(argumentTypes, expression.name, 0);
        sqlRequireFunctionArgumentType(argumentTypes, expression.name, 1, "string");
        return "keyword";
    }
    if (["DATE_PARSE", "DATETIME_PARSE", "TIME_PARSE"].includes(expression.name)) {
        sqlRequireFunctionArgumentType(argumentTypes, expression.name, 0, "string");
        sqlRequireFunctionArgumentType(argumentTypes, expression.name, 1, "string");
        return expression.name === "DATE_PARSE" ? "date" : expression.name === "TIME_PARSE" ? "time" : "datetime";
    }
    if (SQL_DATE_EXTRACTOR_FUNCTIONS.has(expression.name)) {
        sqlRequireDateTimeArgumentType(argumentTypes, expression.name, 0);
        return ["DAY_NAME", "DAYNAME", "MONTH_NAME", "MONTHNAME"].includes(expression.name) ? "keyword" : "integer";
    }
    for (const position of SQL_STRING_ARGUMENTS[expression.name] ?? []) {
        sqlRequireFunctionArgumentType(argumentTypes, expression.name, position, "string");
    }
    for (const position of SQL_NUMERIC_ARGUMENTS[expression.name] ?? []) {
        sqlRequireFunctionArgumentType(argumentTypes, expression.name, position, "numeric");
    }
    if (["CHAR", "CONCAT", "INSERT", "LEFT", "LCASE", "LOWER", "LTRIM", "REPEAT", "REPLACE", "RIGHT", "RTRIM", "SPACE", "SUBSTR", "SUBSTRING", "TRIM", "UCASE", "UPPER"].includes(expression.name))
        return "keyword";
    if (["ASCII", "BIT_LENGTH", "CHAR_LENGTH", "LENGTH", "LOCATE", "OCTET_LENGTH", "POSITION"].includes(expression.name))
        return "long";
    if (expression.name === "STARTS_WITH")
        return "boolean";
    if (expression.name === "COALESCE") {
        return sqlCompatibleResultType(argumentTypes, expression.name);
    }
    if (["GREATEST", "LEAST"].includes(expression.name)) {
        return sqlSameArgumentType(argumentTypes, expression.name);
    }
    if (["IFNULL", "ISNULL", "NULLIF", "NVL"].includes(expression.name)) {
        return sqlCompatibleResultType(argumentTypes, expression.name);
    }
    if (SQL_MATH_FUNCTIONS.has(expression.name)) {
        const incompatibleType = argumentTypes.find((type: string) => type !== "null" && !SQL_NUMERIC_TYPES.has(type));
        if (incompatibleType) {
            throw badRequest(`SQL function [${expression.name}] requires numeric arguments, found [${incompatibleType}]`);
        }
        if (["CEIL", "CEILING", "FLOOR", "SIGN", "SIGNUM"].includes(expression.name))
            return "long";
        if (["ABS", "ROUND", "TRUNC", "TRUNCATE"].includes(expression.name))
            return argumentTypes[0] ?? "double";
        return "double";
    }
    return "double";
}

export function resolveSqlColumns(engine: ElasticsearchEngine, plan: SqlPlan) {
    const indices = engine.listReadableIndices(plan.index);
    if (indices.length === 0)
        throw notFound("index_not_found_exception", `no such index [${plan.index}]`);
    const fields = new Map<string, string>();
    for (const metadata of indices) {
        for (const [field, type] of sqlFieldsInMappings(metadata.mappings)) {
            if (!fields.has(field))
                fields.set(field, type);
        }
    }
    plan.dateFields = new Set([...fields].flatMap(([field, type]) => type === "date" || type === "datetime" ? [field] : []));
    fields.set("_id", "keyword");
    fields.set("_index", "keyword");
    fields.set("_score", "double");
    const projections = plan.projections.flatMap<SqlProjection>((projection) => projection.kind === "star"
        ? [...fields.entries()].filter(([field]) => !field.startsWith("_")).map(([field]) => ({ kind: "field", field, name: field }))
        : [projection]);
    for (const projection of projections) {
        for (const field of sqlProjectionFields(projection)) {
            if (!fields.has(field))
                throw badRequest(`SQL field [${field}] is not mapped`);
        }
        if (projection.kind === "aggregate" && projection.field === "*" && projection.operation !== "COUNT") {
            throw badRequest(`SQL aggregate [${projection.operation}] requires a field name`);
        }
    }
    return projections.map((projection) => {
        if (projection.kind === "aggregate") {
            const inputType = projection.inputExpression
                ? sqlExpressionType(projection.inputExpression, fields)
                : fields.get(projection.field ?? "");
            const type = projection.operation === "COUNT" ? "long"
                : projection.operation === "AVG" || projection.operation === "SUM" || SQL_DOUBLE_AGGREGATES.has(projection.operation ?? "") ? "double"
                    : inputType;
            if (type === undefined)
                throw badRequest(`SQL field [${projection.field ?? ""}] is not mapped`);
            if (SQL_DOUBLE_AGGREGATES.has(projection.operation ?? "")
                && !SQL_NUMERIC_TYPES.has(inputType ?? "")) {
                const inputKind = projection.inputExpression ? "input expression" : "field";
                throw badRequest(`SQL aggregate [${projection.operation}] requires a numeric ${inputKind}, found [${inputType ?? "null"}]`);
            }
            return { name: projection.name, type, projection };
        }
        if (projection.kind === "expression" && projection.expression) {
            return { name: projection.name, type: sqlExpressionType(projection.expression, fields), projection };
        }
        const field = projection.field ?? "";
        const type = fields.get(field);
        if (!type)
            throw badRequest(`SQL field [${field}] is not mapped`);
        return { name: projection.name, type, projection };
    });
}

export function sqlSearchFields(columns: SqlColumn[], dateFields?: ReadonlySet<string>) {
    return [...new Set(columns.flatMap(({ projection }) => sqlProjectionFields(projection, false)))]
        .filter((field) => !["_id", "_index", "_score"].includes(field))
        .map((field) => ({ field, ...(dateFields?.has(field) ? { format: "strict_date_optional_time" } : {}) }));
}

function sqlRawFieldValue(hit: SearchHit, field: string, lenient: boolean) {
    if (field === "_id")
        return hit._id;
    if (field === "_index")
        return hit._index;
    if (field === "_score")
        return hit._score;
    const values = hit.fields?.[field];
    if (!values || values.length === 0)
        return null;
    if (values.length > 1 && !lenient)
        throw badRequest(`SQL field [${field}] contains multiple values`);
    return values[0] ?? null;
}

function sqlCell(hit: SearchHit, column: SqlColumn, lenient: boolean, evaluationContext: SqlEvaluationContext) {
    const projection = column.projection;
    if (projection.kind === "field")
        return sqlRawFieldValue(hit, projection.field ?? "", lenient);
    if (projection.kind !== "expression" || !projection.expression)
        return null;
    const fields = Object.create(null);
    for (const field of sqlProjectionFields(projection, false))
        fields[field] = sqlRawFieldValue(hit, field, lenient);
    return evaluateSqlExpression(projection.expression, fields, {}, evaluationContext);
}

export function sqlHasComputedSort(plan: SqlPlan, columns: SqlColumn[]) {
    return plan.orderBy.some(({ field }) => columns.some((column) => column.name.toLowerCase() === field.toLowerCase() && column.projection.kind === "expression"));
}

function sqlRecordValue(values: Record<string, unknown>, field: string | undefined) {
    if (field === undefined) return undefined;
    if (Object.hasOwn(values, field))
        return values[field];
    const matchingName = Object.keys(values).find((name) => name.toLowerCase() === field.toLowerCase());
    return matchingName === undefined ? undefined : values[matchingName];
}

function evaluateSqlCaseCondition(condition: SqlCaseCondition, fields: Record<string, unknown>, aggregateValues: Record<string, unknown>, evaluationContext: SqlEvaluationContext): boolean | null {
    if (condition.kind === "logical") {
        const left = evaluateSqlCaseCondition(condition.left, fields, aggregateValues, evaluationContext);
        const right = evaluateSqlCaseCondition(condition.right, fields, aggregateValues, evaluationContext);
        if (condition.operator === "AND") {
            if (left === false || right === false)
                return false;
            return left === null || right === null ? null : true;
        }
        if (left === true || right === true)
            return true;
        return left === null || right === null ? null : false;
    }
    if (condition.kind === "not") {
        const value = evaluateSqlCaseCondition(condition.condition, fields, aggregateValues, evaluationContext);
        return value === null ? null : !value;
    }
    if (condition.kind === "truthy") {
        const value = evaluateSqlExpression(condition.expression, fields, aggregateValues, evaluationContext);
        if (value === null || value === undefined)
            return null;
        if (typeof value !== "boolean")
            throw badRequest("SQL CASE conditions must have a boolean value");
        return value;
    }
    if (condition.kind === "comparison") {
        const left = evaluateSqlExpression(condition.left, fields, aggregateValues, evaluationContext);
        const right = evaluateSqlExpression(condition.right, fields, aggregateValues, evaluationContext);
        if (left === null || left === undefined || right === null || right === undefined)
            return null;
        const comparison = compareSqlValues(left, right);
        if (condition.operator === "=")
            return comparison === 0;
        if (condition.operator === "!=" || condition.operator === "<>")
            return comparison !== 0;
        if (condition.operator === ">")
            return comparison > 0;
        if (condition.operator === ">=")
            return comparison >= 0;
        if (condition.operator === "<")
            return comparison < 0;
        return comparison <= 0;
    }
    if (condition.kind === "null") {
        const value = evaluateSqlExpression(condition.expression, fields, aggregateValues, evaluationContext);
        return (value === null || value === undefined) !== condition.not;
    }
    if (condition.kind === "in") {
        const value = evaluateSqlExpression(condition.expression, fields, aggregateValues, evaluationContext);
        if (value === null || value === undefined)
            return null;
        let containsNull = false;
        for (const candidateExpression of condition.values) {
            const candidate = evaluateSqlExpression(candidateExpression, fields, aggregateValues, evaluationContext);
            if (candidate === null || candidate === undefined)
                containsNull = true;
            else if (compareSqlValues(value, candidate) === 0)
                return !condition.not;
        }
        return containsNull ? null : condition.not;
    }
    if (condition.kind === "like") {
        const value = evaluateSqlExpression(condition.expression, fields, aggregateValues, evaluationContext);
        const pattern = evaluateSqlExpression(condition.pattern, fields, aggregateValues, evaluationContext);
        if (value === null || value === undefined || pattern === null || pattern === undefined)
            return null;
        if (typeof pattern !== "string")
            throw badRequest("SQL CASE LIKE requires a string pattern");
        const matched = sqlLikeExpression(pattern).test(String(value));
        return condition.not ? !matched : matched;
    }
    const value = evaluateSqlExpression(condition.expression, fields, aggregateValues, evaluationContext);
    const lower = evaluateSqlExpression(condition.lower, fields, aggregateValues, evaluationContext);
    const upper = evaluateSqlExpression(condition.upper, fields, aggregateValues, evaluationContext);
    if (value === null || value === undefined || lower === null || lower === undefined || upper === null || upper === undefined)
        return null;
    const matched = compareSqlValues(value, lower) >= 0 && compareSqlValues(value, upper) <= 0;
    return condition.not ? !matched : matched;
}

function sqlJavaRandomDouble(seed: unknown) {
    if (typeof seed !== "number" || !Number.isFinite(seed))
        throw badRequest("SQL function [RANDOM] requires a finite numeric seed");
    const mask = (1n << 48n) - 1n;
    const multiplier = 0x5deece66dn;
    let state = (BigInt(Math.trunc(seed)) ^ multiplier) & mask;
    const next = (bits: number) => {
        state = (state * multiplier + 0xbn) & mask;
        return Number(state >> BigInt(48 - bits));
    };
    return (next(26) * 134217728 + next(27)) / 9007199254740992;
}

const SQL_MAX_STRING_BYTES = 1024 * 1024;

function sqlStringResult(name: string, value: string) {
    if (Buffer.byteLength(value, "utf8") > SQL_MAX_STRING_BYTES) {
        throw badRequest(`SQL function [${name}] result cannot exceed 1 MB`);
    }
    return value;
}

function sqlOutputValue(value: unknown) {
    return isSqlRuntimeInterval(value) ? sqlIntervalText(value) : value;
}

function sqlIsDateTimeValue(value: unknown): value is string | Date {
    if (value instanceof Date)
        return Number.isFinite(value.getTime());
    if (typeof value !== "string")
        return false;
    return /^\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d{1,9})?)?)?(?:Z|[+-]\d{2}:?\d{2})?$/iu.test(value)
        || /^\d{2}:\d{2}(?::\d{2}(?:\.\d{1,9})?)?(?:Z|[+-]\d{2}:?\d{2})?$/iu.test(value);
}

function sqlStringPosition(pattern: string, source: string|string[], startPosition = 1) {
    const sourceCharacters = [...source];
    const startCharacter = Math.max(0, Math.trunc(startPosition) - 1);
    const startOffset = sourceCharacters.slice(0, startCharacter).join("").length;
    const foundOffset = source.indexOf(pattern, startOffset);
    return foundOffset < 0 ? 0 : [...source.slice(0, foundOffset)].length + 1;
}

const SQL_INTERVAL_DAY_NANOS = 86400000000000n;

const SQL_INTERVAL_HOUR_NANOS = 3600000000000n;

const SQL_INTERVAL_MINUTE_NANOS = 60000000000n;

const SQL_INTERVAL_SECOND_NANOS = 1000000000n;

const sqlDateTimeFormatters = new Map<string, Intl.DateTimeFormat>();

const sqlIntervalMarker = Symbol("sqlInterval");

type SqlRuntimeInterval = SqlIntervalValue & { [sqlIntervalMarker]: true };

function sqlRuntimeInterval(value: SqlIntervalValue): SqlRuntimeInterval {
    return { ...value, [sqlIntervalMarker]: true };
}

function isSqlRuntimeInterval(value: unknown): value is SqlRuntimeInterval {
    return value !== null && typeof value === "object"
        && sqlIntervalMarker in value && value[sqlIntervalMarker] === true;
}

function sqlIntervalTypeParts(type: string) {
    if (!type.startsWith("interval_"))
        return null;
    const range = type.slice("interval_".length).split("_to_");
    if (range.length < 1 || range.length > 2)
        return null;
    const start = range[0] ?? "";
    const end = range[1] ?? start;
    const yearMonth = ["year", "month"].includes(start) && ["year", "month"].includes(end);
    const dayTime = ["day", "hour", "minute", "second"].includes(start) && ["day", "hour", "minute", "second"].includes(end);
    return yearMonth ? { family: "year_month", start, end } : dayTime ? { family: "day_time", start, end } : null;
}

function sqlRequiredIntervalTypeParts(type: string) {
    const shape = sqlIntervalTypeParts(type);
    if (!shape) throw badRequest(`SQL interval type [${type}] is invalid`);
    return shape;
}

function sqlMergeIntervalTypes(leftType: string, rightType: string) {
    const left = sqlIntervalTypeParts(leftType);
    const right = sqlIntervalTypeParts(rightType);
    if (!left || !right || left.family !== right.family) {
        throw badRequest(`SQL interval values [${leftType}] and [${rightType}] cannot be combined`);
    }
    if (leftType === rightType)
        return leftType;
    const ranks: Record<string, number> = left.family === "year_month"
        ? { year: 0, month: 1 }
        : { day: 0, hour: 1, minute: 2, second: 3 };
    const start = ranks[left.start]! <= ranks[right.start]!
        ? left.start : right.start;
    if (left.family === "year_month")
        return "interval_year_to_month";
    const end = "second";
    return `interval_${start}${start === end ? "" : `_to_${end}`}`;
}

function sqlIntervalFromValues(type: string, months: number, nanoseconds: bigint) {
    const safeMonths = months;
    if (!Number.isSafeInteger(safeMonths))
        throw badRequest("SQL interval month count is outside the supported range");
    if (!sqlIntervalTypeParts(type))
        throw badRequest(`SQL interval type [${type}] is invalid`);
    return sqlRuntimeInterval({ type, months: safeMonths, nanoseconds });
}

function sqlIntervalCombined(left: SqlRuntimeInterval, right: SqlRuntimeInterval, sign: number) {
    const type = sqlMergeIntervalTypes(left.type, right.type);
    const shape = sqlRequiredIntervalTypeParts(type);
    const months = shape.family === "year_month" ? left.months + sign * right.months : 0;
    const nanoseconds = shape.family === "day_time" ? left.nanoseconds + BigInt(sign) * right.nanoseconds : 0n;
    return sqlIntervalFromValues(type, months, nanoseconds);
}

function sqlNumberRational(value: unknown) {
    if (!Number.isFinite(value))
        throw badRequest("SQL interval scaling requires a finite number");
    const match = /^([+-]?)(\d+)(?:\.(\d+))?(?:e([+-]?\d+))?$/iu.exec(String(value));
    if (!match)
        throw badRequest("SQL interval scaling value is invalid");
    const fraction = match[3] ?? "";
    const exponent = Number(match[4] ?? 0);
    const sign = match[1] === "-" ? -1n : 1n;
    let numerator = BigInt(`${match[2]}${fraction}`) * sign;
    const decimalPlaces = fraction.length - exponent;
    if (decimalPlaces > 0)
        return { numerator, denominator: 10n ** BigInt(decimalPlaces) };
    if (decimalPlaces < 0)
        numerator *= 10n ** BigInt(-decimalPlaces);
    return { numerator, denominator: 1n };
}

function sqlScaleInterval(interval: SqlRuntimeInterval, factor: number, divide: boolean) {
    const { numerator, denominator } = sqlNumberRational(factor);
    if (divide && numerator === 0n)
        throw badRequest("SQL division by zero");
    const shape = sqlRequiredIntervalTypeParts(interval.type);
    const resultType = shape.family === "year_month" ? "interval_year_to_month" : "interval_day_to_second";
    const scaled = (value: bigint) => divide
        ? value * denominator / numerator
        : value * numerator / denominator;
    if (shape.family === "year_month") {
        const months = scaled(BigInt(interval.months));
        const numericMonths = Number(months);
        if (!Number.isSafeInteger(numericMonths))
            throw badRequest("SQL interval month count is outside the supported range");
        return sqlIntervalFromValues(resultType, numericMonths, 0n);
    }
    return sqlIntervalFromValues(resultType, 0, scaled(interval.nanoseconds));
}

function sqlIntervalNegate(interval: SqlRuntimeInterval) {
    return sqlIntervalFromValues(interval.type, -interval.months, -interval.nanoseconds);
}

function sqlIntervalText(interval: SqlRuntimeInterval) {
    const shape = sqlRequiredIntervalTypeParts(interval.type);
    const value = shape.family === "year_month" ? BigInt(interval.months) : interval.nanoseconds;
    const sign = value < 0n ? "-" : "+";
    let magnitude = value < 0n ? -value : value;
    if (shape.family === "year_month") {
        if (shape.start === "year" && shape.end === "month")
            return `${sign}${magnitude / 12n}-${magnitude % 12n}`;
        if (shape.start === "year")
            return `${sign}${magnitude / 12n}`;
        return `${sign}${magnitude}`;
    }
    if (shape.start === "day") {
        const days = magnitude / SQL_INTERVAL_DAY_NANOS;
        magnitude %= SQL_INTERVAL_DAY_NANOS;
        if (shape.end === "day")
            return `${sign}${days}`;
        const hours = magnitude / SQL_INTERVAL_HOUR_NANOS;
        magnitude %= SQL_INTERVAL_HOUR_NANOS;
        const hourText = String(hours).padStart(2, "0");
        if (shape.end === "hour")
            return `${sign}${days} ${hourText}`;
        const minutes = magnitude / SQL_INTERVAL_MINUTE_NANOS;
        magnitude %= SQL_INTERVAL_MINUTE_NANOS;
        const minuteText = String(minutes).padStart(2, "0");
        if (shape.end === "minute")
            return `${sign}${days} ${hourText}:${minuteText}`;
        return `${sign}${days} ${hourText}:${minuteText}:${sqlIntervalSecondsText(magnitude)}`;
    }
    if (shape.start === "hour") {
        const hours = magnitude / SQL_INTERVAL_HOUR_NANOS;
        magnitude %= SQL_INTERVAL_HOUR_NANOS;
        if (shape.end === "hour")
            return `${sign}${hours}`;
        const minutes = magnitude / SQL_INTERVAL_MINUTE_NANOS;
        magnitude %= SQL_INTERVAL_MINUTE_NANOS;
        const minuteText = String(minutes).padStart(2, "0");
        if (shape.end === "minute")
            return `${sign}${hours}:${minuteText}`;
        return `${sign}${hours}:${minuteText}:${sqlIntervalSecondsText(magnitude)}`;
    }
    if (shape.start === "minute") {
        const minutes = magnitude / SQL_INTERVAL_MINUTE_NANOS;
        magnitude %= SQL_INTERVAL_MINUTE_NANOS;
        if (shape.end === "minute")
            return `${sign}${minutes}`;
        return `${sign}${minutes}:${sqlIntervalSecondsText(magnitude)}`;
    }
    return `${sign}${sqlIntervalSecondsText(magnitude)}`;
}

function sqlIntervalSecondsText(nanoseconds: bigint) {
    const whole = nanoseconds / SQL_INTERVAL_SECOND_NANOS;
    const fraction = (nanoseconds % SQL_INTERVAL_SECOND_NANOS).toString().padStart(9, "0").replace(/0+$/u, "");
    return `${String(whole).padStart(2, "0")}${fraction ? `.${fraction}` : ""}`;
}

function sqlFixedTimeZoneOffset(timeZone: string | undefined) {
    if (timeZone === undefined) return undefined;
    if (/^Z$/i.test(timeZone))
        return 0;
    const match = /^([+-])(\d{2}):?(\d{2})$/.exec(timeZone);
    if (!match)
        return undefined;
    const hours = Number(match[2]);
    const minutes = Number(match[3]);
    if (hours > 18 || minutes > 59 || hours === 18 && minutes !== 0) {
        throw badRequest(`SQL [time_zone] has an invalid UTC offset [${timeZone}]`);
    }
    return (match[1] === "+" ? 1 : -1) * (hours * 60 + minutes) * 60_000;
}

export function validateSqlTimeZone(value: unknown) {
    if (value === undefined || value === null || value === "")
        return "UTC";
    if (typeof value !== "string")
        throw badRequest("SQL [time_zone] must be a string");
    const fixedOffset = sqlFixedTimeZoneOffset(value);
    if (fixedOffset !== undefined)
        return value;
    try {
        new Intl.DateTimeFormat("en-US", { timeZone: value });
    }
    catch {
        throw badRequest(`SQL [time_zone] is invalid [${value}]`);
    }
    return value;
}

function sqlDateTimeParts(date: Date, timeZone: string) {
    const fixedOffset = sqlFixedTimeZoneOffset(timeZone);
    const displayedDate = fixedOffset === undefined ? date : new Date(date.getTime() + fixedOffset);
    const formatterTimeZone = fixedOffset === undefined ? timeZone : "UTC";
    let formatter = sqlDateTimeFormatters.get(formatterTimeZone);
    if (!formatter) {
        formatter = new Intl.DateTimeFormat("en-US", {
            timeZone: formatterTimeZone,
            year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23",
        });
        sqlDateTimeFormatters.set(formatterTimeZone, formatter);
    }
    const values = Object.fromEntries(formatter.formatToParts(displayedDate).map((part) => [part.type, part.value]));
    return {
        year: Number(values.year),
        month: Number(values.month),
        day: Number(values.day),
        hour: Number(values.hour),
        minute: Number(values.minute),
        second: Number(values.second),
        millisecond: displayedDate.getUTCMilliseconds(),
        weekday: new Date(Date.UTC(Number(values.year), Number(values.month) - 1, Number(values.day))).getUTCDay(),
    };
}

function sqlLocalizedDate(date: Date, timeZone: string|undefined, options: Intl.DateTimeFormatOptions) {
    const fixedOffset = sqlFixedTimeZoneOffset(timeZone);
    const displayedDate = fixedOffset === undefined ? date : new Date(date.getTime() + fixedOffset);
    return new Intl.DateTimeFormat("en-US", {
        ...options,
        timeZone: fixedOffset === undefined ? timeZone : "UTC",
    }).format(displayedDate);
}

function sqlLocalDateAsUtc(date: Date, timeZone: string) {
    const parts = sqlDateTimeParts(date, timeZone);
    return new Date(Date.UTC(parts.year, parts.month - 1, parts.day, parts.hour, parts.minute, parts.second, parts.millisecond));
}

function sqlTimeZoneOffsetMinutes(date: Date, timeZone: string) {
    const fixedOffset = sqlFixedTimeZoneOffset(timeZone);
    if (fixedOffset !== undefined)
        return fixedOffset / 60_000;
    const parts = sqlDateTimeParts(date, timeZone);
    const local = Date.UTC(parts.year, parts.month - 1, parts.day, parts.hour, parts.minute, parts.second);
    return Math.trunc((local - Math.floor(date.getTime() / 1_000) * 1_000) / 60_000);
}

function sqlDateValue(value: unknown, timeZone: string|undefined) {
    if (typeof value === "string" && /^\d{2}:\d{2}(?::\d{2}(?:\.\d{1,9})?)?(?:Z|[+-]\d{2}:?\d{2})?$/.test(value)) {
        return parseJavaDate(`1970-01-01T${value}`, "strict_date_optional_time", { time_zone: timeZone, api_name: "SQL" });
    }
    return dateValue(value, timeZone);
}

function sqlDateText(date: Date, timeZone: string|undefined) {
    return formatJavaDate(date, "yyyy-MM-dd", "SQL", timeZone);
}

function sqlDateTimeText(date: Date, timeZone: string|undefined) {
    return formatJavaDate(date, "yyyy-MM-dd'T'HH:mm:ss.SSSXXX", "SQL", timeZone);
}

function sqlApplyInterval(value: unknown, interval: SqlRuntimeInterval, sign: number, evaluationContext: SqlEvaluationContext) {
    if (value === null || value === undefined)
        return null;
    const timeOnly = typeof value === "string"
        && /^\d{2}:\d{2}(?::\d{2}(?:\.\d{1,9})?)?(?:Z|[+-]\d{2}:?\d{2})?$/u.test(value);
    const shape = sqlRequiredIntervalTypeParts(interval.type);
    if (timeOnly && shape.family === "year_month")
        throw badRequest("SQL cannot add a year-month interval to a time value");
    const date = sqlDateValue(value, evaluationContext.timeZone);
    if (!date)
        return null;
    if (shape.family === "year_month") {
        const months = interval.months * sign;
        if (!Number.isSafeInteger(months))
            throw badRequest("SQL interval month count is outside the supported range");
        const local = sqlLocalDateAsUtc(date, evaluationContext.timeZone);
        const day = local.getUTCDate();
        local.setUTCDate(1);
        local.setUTCMonth(local.getUTCMonth() + months);
        const lastDay = new Date(Date.UTC(local.getUTCFullYear(), local.getUTCMonth() + 1, 0)).getUTCDate();
        local.setUTCDate(Math.min(day, lastDay));
        const result = new Date(zonedLocalDateTimeToEpoch(local, evaluationContext.timeZone));
        return Number.isNaN(result.getTime()) ? null : sqlDateTimeText(result, evaluationContext.timeZone);
    }
    const delta = interval.nanoseconds * BigInt(sign);
    const local = sqlLocalDateAsUtc(date, evaluationContext.timeZone);
    if (timeOnly) {
        const dayNanoseconds = SQL_INTERVAL_DAY_NANOS;
        const timeNanoseconds = BigInt(local.getUTCHours()) * SQL_INTERVAL_HOUR_NANOS
            + BigInt(local.getUTCMinutes()) * SQL_INTERVAL_MINUTE_NANOS
            + BigInt(local.getUTCSeconds()) * SQL_INTERVAL_SECOND_NANOS
            + BigInt(local.getUTCMilliseconds()) * 1000000n;
        const wrapped = ((timeNanoseconds + delta) % dayNanoseconds + dayNanoseconds) % dayNanoseconds;
        local.setUTCHours(0, 0, 0, 0);
        local.setTime(local.getTime() + Number(wrapped / 1000000n));
        const result = new Date(zonedLocalDateTimeToEpoch(local, evaluationContext.timeZone));
        return Number.isNaN(result.getTime()) ? null : sqlTimeText(result, evaluationContext.timeZone);
    }
    const dayCount = delta / SQL_INTERVAL_DAY_NANOS;
    const remainingNanoseconds = delta % SQL_INTERVAL_DAY_NANOS;
    const days = Number(dayCount);
    if (!Number.isSafeInteger(days))
        throw badRequest("SQL interval day count is outside the supported range");
    local.setUTCDate(local.getUTCDate() + days);
    const calendarEpoch = zonedLocalDateTimeToEpoch(local, evaluationContext.timeZone);
    const milliseconds = Number(remainingNanoseconds / 1000000n);
    const result = new Date(calendarEpoch + milliseconds);
    return Number.isNaN(result.getTime()) ? null : sqlDateTimeText(result, evaluationContext.timeZone);
}

function sqlTruncateInterval(unitValue: unknown, interval: SqlRuntimeInterval) {
    const unit = sqlDateUnit(unitValue, "DATE_TRUNC");
    const shape = sqlRequiredIntervalTypeParts(interval.type);
    if (shape.family === "year_month") {
        const years = Math.trunc(Math.abs(interval.months) / 12) * Math.sign(interval.months);
        const monthMagnitude = Math.abs(interval.months);
        let months;
        if (unit === "millennium")
            months = Math.trunc(Math.abs(years) / 1_000) * 1_000 * 12 * Math.sign(years);
        else if (unit === "century")
            months = Math.trunc(Math.abs(years) / 100) * 100 * 12 * Math.sign(years);
        else if (unit === "decade")
            months = Math.trunc(Math.abs(years) / 10) * 10 * 12 * Math.sign(years);
        else if (unit === "year")
            months = years * 12;
        else if (unit === "quarter")
            months = Math.trunc(monthMagnitude / 3) * 3 * Math.sign(interval.months);
        else if (unit === "month")
            months = interval.months;
        else
            throw badRequest(`SQL DATE_TRUNC unit [${String(unitValue)}] is invalid for [${interval.type}]`);
        return sqlIntervalFromValues(interval.type, months, 0n);
    }
    const scales: Partial<Record<SqlDateUnit, bigint>> = {
        day: SQL_INTERVAL_DAY_NANOS,
        hour: SQL_INTERVAL_HOUR_NANOS,
        minute: SQL_INTERVAL_MINUTE_NANOS,
        second: SQL_INTERVAL_SECOND_NANOS,
        millisecond: 1000000n,
        microsecond: 1000n,
        nanosecond: 1n,
    };
    if (unit === "week" || scales[unit] === undefined) {
        throw badRequest(`SQL DATE_TRUNC unit [${String(unitValue)}] is invalid for [${interval.type}]`);
    }
    const scale = scales[unit]!;
    const sign = interval.nanoseconds < 0n ? -1n : 1n;
    const magnitude = interval.nanoseconds < 0n ? -interval.nanoseconds : interval.nanoseconds;
    return sqlIntervalFromValues(interval.type, 0, sign * (magnitude / scale) * scale);
}

function sqlTimeText(date: Date, timeZone: string|undefined, precision = 3) {
    const normalizedPrecision = Math.max(0, Math.min(6, Math.trunc(precision)));
    const formatted = formatJavaDate(date, `HH:mm:ss${normalizedPrecision > 0 ? `.${"S".repeat(normalizedPrecision)}` : ""}XXX`, "SQL", timeZone);
    return formatted;
}

type SqlDateUnit = "millennium" | "century" | "decade" | "year" | "quarter" | "month" | "dayofyear" | "day" | "weekday" | "week" | "hour" | "minute" | "minute_of_day" | "second" | "iso_weekday" | "iso_week" | "millisecond" | "microsecond" | "nanosecond" | "tzoffset";

function sqlDateUnit(unitValue: unknown, functionName: string) {
    if (typeof unitValue !== "string")
        throw badRequest(`SQL function [${functionName}] requires a string date/time unit`);
    const key = unitValue.toLowerCase();
    const aliases: Record<string, SqlDateUnit> = {
        millennium: "millennium", millennia: "millennium", century: "century", centuries: "century", decade: "decade", decades: "decade",
        year: "year", years: "year", yy: "year", yyyy: "year",
        quarter: "quarter", quarters: "quarter", qq: "quarter", q: "quarter",
        year_of_era: "year", quarter_of_year: "quarter", month_of_year: "month",
        month: "month", months: "month", mm: "month", m: "month",
        dayofyear: "dayofyear", day_of_year: "dayofyear", dy: "dayofyear", y: "dayofyear",
        day_of_month: "day", day: "day", days: "day", dd: "day", d: "day",
        day_of_week: "weekday", dayofweek: "weekday", dow: "weekday",
        week: "week", weeks: "week", wk: "week", ww: "week", weekday: "weekday", weekdays: "weekday", dw: "weekday",
        week_of_year: "week", hour_of_day: "hour", hour: "hour", hours: "hour", hh: "hour",
        minute_of_hour: "minute", minute: "minute", minutes: "minute", mi: "minute", n: "minute",
        minute_of_day: "minute_of_day", second_of_minute: "second", second: "second", seconds: "second", ss: "second", s: "second",
        iso_day_of_week: "iso_weekday", isodayofweek: "iso_weekday", isodow: "iso_weekday", idow: "iso_weekday",
        iso_week_of_year: "iso_week", isoweekofyear: "iso_week", isoweek: "iso_week", iwoy: "iso_week", iw: "iso_week",
        millisecond: "millisecond", milliseconds: "millisecond", ms: "millisecond",
        microsecond: "microsecond", microseconds: "microsecond", mcs: "microsecond",
        nanosecond: "nanosecond", nanoseconds: "nanosecond", ns: "nanosecond",
        tzoffset: "tzoffset", tz: "tzoffset",
    };
    const normalized = aliases[key];
    if (!normalized)
        throw badRequest(`SQL function [${functionName}] received an unsupported date/time unit [${unitValue}]`);
    return normalized;
}

function sqlCalendarWeekOfYear(date: Date, mondayFirst: boolean) {
    const local = new Date(Date.UTC(date.getUTCFullYear(), date.getUTCMonth(), date.getUTCDate()));
    const firstDay = new Date(Date.UTC(local.getUTCFullYear(), 0, 1));
    if (mondayFirst) {
        local.setUTCDate(local.getUTCDate() - (local.getUTCDay() + 6) % 7);
        firstDay.setUTCDate(firstDay.getUTCDate() - (firstDay.getUTCDay() + 6) % 7);
    }
    else {
        local.setUTCDate(local.getUTCDate() - local.getUTCDay());
        firstDay.setUTCDate(firstDay.getUTCDate() - firstDay.getUTCDay());
    }
    return Math.floor((local.getTime() - firstDay.getTime()) / (7 * 86_400_000)) + 1;
}

function sqlIsoWeekOfYear(date: Date) {
    const local = new Date(Date.UTC(date.getUTCFullYear(), date.getUTCMonth(), date.getUTCDate()));
    local.setUTCDate(local.getUTCDate() + 3 - (local.getUTCDay() + 6) % 7);
    const firstThursday = new Date(Date.UTC(local.getUTCFullYear(), 0, 4));
    firstThursday.setUTCDate(firstThursday.getUTCDate() + 3 - (firstThursday.getUTCDay() + 6) % 7);
    return 1 + Math.round((local.getTime() - firstThursday.getTime()) / (7 * 86_400_000));
}

function sqlDatePart(unitValue: unknown, value: unknown, evaluationContext: SqlEvaluationContext) {
    if (unitValue === null || unitValue === undefined || value === null || value === undefined)
        return null;
    const unit = sqlDateUnit(unitValue, "DATE_PART");
    const date = sqlDateValue(value, evaluationContext.timeZone);
    if (!date)
        return null;
    const parts = sqlDateTimeParts(date, evaluationContext.timeZone);
    const local = sqlLocalDateAsUtc(date, evaluationContext.timeZone);
    switch (unit) {
        case "year": return parts.year;
        case "quarter": return Math.floor((parts.month - 1) / 3) + 1;
        case "month": return parts.month;
        case "day": return parts.day;
        case "dayofyear": return Math.floor((Date.UTC(parts.year, parts.month - 1, parts.day) - Date.UTC(parts.year, 0, 1)) / 86_400_000) + 1;
        case "weekday": return parts.weekday + 1;
        case "iso_weekday": return (parts.weekday + 6) % 7 + 1;
        case "minute_of_day": return parts.hour * 60 + parts.minute;
        case "week": return sqlCalendarWeekOfYear(local, false);
        case "iso_week": return sqlIsoWeekOfYear(local);
        case "hour": return parts.hour;
        case "minute": return parts.minute;
        case "second": return parts.second;
        case "millisecond": return parts.millisecond;
        case "microsecond": return parts.millisecond * 1_000;
        case "nanosecond": return parts.millisecond * 1_000_000;
        case "tzoffset": return sqlTimeZoneOffsetMinutes(date, evaluationContext.timeZone);
        default: throw badRequest(`SQL DATE_PART does not support unit [${String(unitValue)}]`);
    }
}

function sqlDateAdd(unitValue: unknown, amountValue: unknown, value: unknown, evaluationContext: SqlEvaluationContext) {
    if ([unitValue, amountValue, value].some((entry) => entry === null || entry === undefined))
        return null;
    const unit = sqlDateUnit(unitValue, "DATE_ADD");
    if (["millennium", "century", "decade", "tzoffset"].includes(unit)) {
        throw badRequest(`SQL DATE_ADD does not support unit [${String(unitValue)}]`);
    }
    if (typeof amountValue !== "number" || !Number.isFinite(amountValue)) {
        throw badRequest("SQL DATE_ADD requires a finite numeric amount");
    }
    const date = sqlDateValue(value, evaluationContext.timeZone);
    if (!date)
        return null;
    const amount = Math.trunc(amountValue);
    const local = sqlLocalDateAsUtc(date, evaluationContext.timeZone);
    if (["year", "quarter", "month"].includes(unit)) {
        const months = amount * (unit === "year" ? 12 : unit === "quarter" ? 3 : 1);
        if (!Number.isSafeInteger(months))
            throw badRequest("SQL DATE_ADD amount is outside the supported range");
        const day = local.getUTCDate();
        local.setUTCDate(1);
        local.setUTCMonth(local.getUTCMonth() + months);
        const lastDay = new Date(Date.UTC(local.getUTCFullYear(), local.getUTCMonth() + 1, 0)).getUTCDate();
        local.setUTCDate(Math.min(day, lastDay));
    }
    else if (unit === "dayofyear" || unit === "weekday") {
        local.setUTCDate(local.getUTCDate() + amount);
    }
    else {
        const multipliers: Partial<Record<SqlDateUnit, number>> = {
            week: 7 * 86_400_000, day: 86_400_000, hour: 3_600_000, minute: 60_000, second: 1_000,
            millisecond: 1, microsecond: 0.001, nanosecond: 0.000001,
        };
        const delta = amount * (multipliers[unit] ?? NaN);
        if (!Number.isSafeInteger(Math.trunc(delta)))
            throw badRequest("SQL DATE_ADD amount is outside the supported range");
        local.setTime(local.getTime() + Math.trunc(delta));
    }
    const result = new Date(zonedLocalDateTimeToEpoch(local, evaluationContext.timeZone));
    return Number.isNaN(result.getTime()) ? null : sqlDateTimeText(result, evaluationContext.timeZone);
}

function sqlDateDiff(unitValue: unknown, startValue: unknown, endValue: unknown, evaluationContext: SqlEvaluationContext) {
    if ([unitValue, startValue, endValue].some((entry) => entry === null || entry === undefined))
        return null;
    const unit = sqlDateUnit(unitValue, "DATE_DIFF");
    if (["millennium", "century", "decade", "tzoffset"].includes(unit)) {
        throw badRequest(`SQL DATE_DIFF does not support unit [${String(unitValue)}]`);
    }
    const startDate = sqlDateValue(startValue, evaluationContext.timeZone);
    const endDate = sqlDateValue(endValue, evaluationContext.timeZone);
    if (!startDate || !endDate)
        return null;
    const start = sqlLocalDateAsUtc(startDate, evaluationContext.timeZone);
    const end = sqlLocalDateAsUtc(endDate, evaluationContext.timeZone);
    if (unit === "year")
        return end.getUTCFullYear() - start.getUTCFullYear();
    if (unit === "quarter") {
        const startQuarter = start.getUTCFullYear() * 4 + Math.floor(start.getUTCMonth() / 3);
        const endQuarter = end.getUTCFullYear() * 4 + Math.floor(end.getUTCMonth() / 3);
        return endQuarter - startQuarter;
    }
    if (unit === "month")
        return (end.getUTCFullYear() - start.getUTCFullYear()) * 12 + end.getUTCMonth() - start.getUTCMonth();
    if (unit === "week") {
        start.setUTCHours(0, 0, 0, 0);
        end.setUTCHours(0, 0, 0, 0);
        start.setUTCDate(start.getUTCDate() - start.getUTCDay());
        end.setUTCDate(end.getUTCDate() - end.getUTCDay());
        return Math.trunc((end.getTime() - start.getTime()) / (7 * 86_400_000));
    }
    if (["day", "dayofyear", "weekday"].includes(unit)) {
        start.setUTCHours(0, 0, 0, 0);
        end.setUTCHours(0, 0, 0, 0);
        return Math.trunc((end.getTime() - start.getTime()) / 86_400_000);
    }
    if (unit === "hour") {
        start.setUTCMinutes(0, 0, 0);
        end.setUTCMinutes(0, 0, 0);
        return Math.trunc((end.getTime() - start.getTime()) / 3_600_000);
    }
    if (unit === "minute") {
        start.setUTCSeconds(0, 0);
        end.setUTCSeconds(0, 0);
        return Math.trunc((end.getTime() - start.getTime()) / 60_000);
    }
    if (unit === "second") {
        start.setUTCMilliseconds(0);
        end.setUTCMilliseconds(0);
        return Math.trunc((end.getTime() - start.getTime()) / 1_000);
    }
    const divisors: Partial<Record<SqlDateUnit, number>> = {
        millisecond: 1, microsecond: 0.001, nanosecond: 0.000001,
    };
    return Math.trunc((end.getTime() - start.getTime()) / (divisors[unit] ?? NaN));
}

function sqlDateTrunc(unitValue: unknown, value: unknown, evaluationContext: SqlEvaluationContext) {
    if (unitValue === null || unitValue === undefined || value === null || value === undefined)
        return null;
    if (isSqlRuntimeInterval(value))
        return sqlTruncateInterval(unitValue, value);
    const unit = sqlDateUnit(unitValue, "DATE_TRUNC");
    const date = sqlDateValue(value, evaluationContext.timeZone);
    if (!date)
        return null;
    const local = sqlLocalDateAsUtc(date, evaluationContext.timeZone);
    if (unit === "millennium")
        local.setUTCFullYear(Math.floor((local.getUTCFullYear() - 1) / 1_000) * 1_000 + 1, 0, 1);
    else if (unit === "century")
        local.setUTCFullYear(Math.floor((local.getUTCFullYear() - 1) / 100) * 100 + 1, 0, 1);
    else if (unit === "decade")
        local.setUTCFullYear(Math.floor(local.getUTCFullYear() / 10) * 10, 0, 1);
    else if (unit === "year")
        local.setUTCMonth(0, 1);
    else if (unit === "quarter")
        local.setUTCMonth(Math.floor(local.getUTCMonth() / 3) * 3, 1);
    else if (unit === "month")
        local.setUTCDate(1);
    else if (unit === "week")
        local.setUTCDate(local.getUTCDate() - (local.getUTCDay() + 6) % 7);
    if (["millennium", "century", "decade", "year", "quarter", "month", "week", "day"].includes(unit))
        local.setUTCHours(0, 0, 0, 0);
    else if (unit === "hour")
        local.setUTCMinutes(0, 0, 0);
    else if (unit === "minute")
        local.setUTCSeconds(0, 0);
    else if (unit === "second")
        local.setUTCMilliseconds(0);
    else if (!["millisecond", "microsecond", "nanosecond"].includes(unit)) {
        throw badRequest(`SQL DATE_TRUNC does not support unit [${String(unitValue)}]`);
    }
    const result = new Date(zonedLocalDateTimeToEpoch(local, evaluationContext.timeZone));
    return Number.isNaN(result.getTime()) ? null : sqlDateTimeText(result, evaluationContext.timeZone);
}

function sqlDateExtractor(name: string, value: unknown, evaluationContext: SqlEvaluationContext) {
    if (value === null || value === undefined)
        return null;
    const date = sqlDateValue(value, evaluationContext.timeZone);
    if (!date)
        return null;
    const parts = sqlDateTimeParts(date, evaluationContext.timeZone);
    const local = sqlLocalDateAsUtc(date, evaluationContext.timeZone);
    const dayOfYear = Math.floor((Date.UTC(parts.year, parts.month - 1, parts.day) - Date.UTC(parts.year, 0, 1)) / 86_400_000) + 1;
    switch (name) {
        case "YEAR": return parts.year;
        case "MONTH":
        case "MONTH_OF_YEAR": return parts.month;
        case "DAY":
        case "DAY_OF_MONTH":
        case "DOM": return parts.day;
        case "DAY_OF_WEEK":
        case "DAYOFWEEK":
        case "DOW": return parts.weekday + 1;
        case "DAY_OF_YEAR":
        case "DOY": return dayOfYear;
        case "HOUR":
        case "HOUR_OF_DAY": return parts.hour;
        case "MINUTE":
        case "MINUTE_OF_HOUR": return parts.minute;
        case "MINUTE_OF_DAY": return parts.hour * 60 + parts.minute;
        case "SECOND":
        case "SECOND_OF_MINUTE": return parts.second;
        case "QUARTER": return Math.floor((parts.month - 1) / 3) + 1;
        case "WEEK":
        case "WEEK_OF_YEAR": return sqlCalendarWeekOfYear(local, false);
        case "WEEKDAY": return (parts.weekday + 6) % 7;
        case "ISO_DAY_OF_WEEK":
        case "ISODAYOFWEEK":
        case "ISODOW":
        case "IDOW": return (parts.weekday + 6) % 7 + 1;
        case "ISO_WEEK_OF_YEAR":
        case "ISOWEEKOFYEAR":
        case "ISOWEEK":
        case "IWOY":
        case "IW": return sqlIsoWeekOfYear(local);
        case "DAY_NAME":
        case "DAYNAME": return sqlLocalizedDate(date, evaluationContext.timeZone, { weekday: "long" });
        case "MONTH_NAME":
        case "MONTHNAME": return sqlLocalizedDate(date, evaluationContext.timeZone, { month: "long" });
        default: return null;
    }
}

function sqlParseDate(value: unknown, patternValue: unknown, functionName: string, evaluationContext: SqlEvaluationContext) {
    if (value === null || value === undefined || patternValue === null || patternValue === undefined)
        return null;
    const valueText = String(value);
    const pattern = String(patternValue);
    if (!valueText || !pattern)
        return null;
    const unquotedPattern = pattern.replace(/'(?:''|[^'])*'/gu, "");
    const hasDate = /[yuMLdD]/u.test(unquotedPattern);
    const hasTime = /[HhKkmsS]/u.test(unquotedPattern);
    if (functionName === "DATE_PARSE" && !hasDate)
        throw badRequest("SQL DATE_PARSE pattern must contain date fields");
    if (functionName === "DATETIME_PARSE" && (!hasDate || !hasTime)) {
        throw badRequest("SQL DATETIME_PARSE pattern must contain both date and time fields");
    }
    if (functionName === "TIME_PARSE" && (!hasTime || hasDate))
        throw badRequest("SQL TIME_PARSE pattern must contain time fields and no date fields");
    const date = parseJavaDate(valueText, pattern, { time_zone: evaluationContext.timeZone, api_name: "SQL" });
    if (!date)
        return null;
    if (functionName === "TIME_PARSE")
        return sqlTimeText(date, evaluationContext.timeZone);
    return sqlDateTimeText(date, evaluationContext.timeZone);
}

function sqlDateFormat(value: unknown, patternValue: unknown, functionName: string, evaluationContext: SqlEvaluationContext) {
    if (value === null || value === undefined || patternValue === null || patternValue === undefined || patternValue === "")
        return null;
    const date = sqlDateValue(value, evaluationContext.timeZone);
    if (!date)
        return null;
    const pattern = String(patternValue);
    if (functionName === "DATETIME_FORMAT") {
        return sqlStringResult(functionName, formatJavaDate(date, pattern, "SQL", evaluationContext.timeZone));
    }
    const parts = sqlDateTimeParts(date, evaluationContext.timeZone);
    const local = sqlLocalDateAsUtc(date, evaluationContext.timeZone);
    const dayOfYear = Math.floor((Date.UTC(parts.year, parts.month - 1, parts.day) - Date.UTC(parts.year, 0, 1)) / 86_400_000) + 1;
    const weekdayLong = sqlLocalizedDate(date, evaluationContext.timeZone, { weekday: "long" });
    const weekdayShort = sqlLocalizedDate(date, evaluationContext.timeZone, { weekday: "short" });
    const monthLong = sqlLocalizedDate(date, evaluationContext.timeZone, { month: "long" });
    const monthShort = sqlLocalizedDate(date, evaluationContext.timeZone, { month: "short" });
    const pad = (number: number, width = 2) => String(number).padStart(width, "0");
    const hours12 = parts.hour % 12 || 12;
    const isoWeek = sqlIsoWeekOfYear(local);
    const sundayWeek = sqlCalendarWeekOfYear(local, false) - 1;
    const replacements: Record<string, string> = {
        a: weekdayShort, b: monthShort, c: String(parts.month), D: `${parts.day}${parts.day % 10 === 1 && parts.day !== 11 ? "st" : parts.day % 10 === 2 && parts.day !== 12 ? "nd" : parts.day % 10 === 3 && parts.day !== 13 ? "rd" : "th"}`,
        d: pad(parts.day), e: String(parts.day), f: pad(parts.millisecond * 1_000, 6), H: pad(parts.hour), h: pad(hours12), I: pad(hours12),
        i: pad(parts.minute), j: pad(dayOfYear, 3), k: String(parts.hour), l: String(hours12), M: monthLong, m: pad(parts.month),
        p: parts.hour < 12 ? "AM" : "PM", r: `${pad(hours12)}:${pad(parts.minute)}:${pad(parts.second)} ${parts.hour < 12 ? "AM" : "PM"}`,
        S: pad(parts.second), s: pad(parts.second), T: `${pad(parts.hour)}:${pad(parts.minute)}:${pad(parts.second)}`,
        U: pad(sundayWeek), u: pad(sqlCalendarWeekOfYear(local, true) - 1), V: pad(isoWeek), v: pad(isoWeek), W: weekdayLong,
        w: String(parts.weekday), X: String(local.getUTCFullYear()), x: String(local.getUTCFullYear()), Y: String(parts.year), y: pad(parts.year % 100), "%": "%",
    };
    return sqlStringResult(functionName, pattern.replace(/%([a-zA-Z%])/gu, (_match, specifier) => replacements[specifier] ?? `%${specifier}`));
}

function evaluateSqlExpression(expression: SqlExpression, fields: Record<string, unknown>, aggregateValues: Record<string, unknown>, evaluationContext: SqlEvaluationContext): unknown {
    if (expression.kind === "literal")
        return expression.value;
    if (expression.kind === "interval")
        return sqlRuntimeInterval(expression.value);
    if (expression.kind === "field")
        return sqlRecordValue(fields, expression.field) ?? null;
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
        projection.name = sqlAggregateReference(projection) ?? "";
        return sqlRecordValue(aggregateValues, projection.name) ?? null;
    }
    if (expression.kind === "unary") {
        const value = evaluateSqlExpression(expression.expression, fields, aggregateValues, evaluationContext);
        if (value === null || value === undefined)
            return null;
        if (isSqlRuntimeInterval(value))
            return expression.operator === "-" ? sqlIntervalNegate(value) : value;
        if (typeof value !== "number")
            throw badRequest("SQL unary arithmetic requires a numeric value");
        return expression.operator === "-" ? -value : value;
    }
    if (expression.kind === "binary") {
        const left = evaluateSqlExpression(expression.left, fields, aggregateValues, evaluationContext);
        const right = evaluateSqlExpression(expression.right, fields, aggregateValues, evaluationContext);
        if (left === null || left === undefined || right === null || right === undefined)
            return null;
        if (expression.operator === "||")
            return `${left}${right}`;
        const leftInterval = isSqlRuntimeInterval(left);
        const rightInterval = isSqlRuntimeInterval(right);
        if (leftInterval || rightInterval) {
            if (leftInterval && rightInterval && (expression.operator === "+" || expression.operator === "-")) {
                return sqlIntervalCombined(left, right, expression.operator === "+" ? 1 : -1);
            }
            if (leftInterval && sqlIsDateTimeValue(right) && expression.operator === "+") {
                return sqlApplyInterval(right, left, 1, evaluationContext);
            }
            if (rightInterval && sqlIsDateTimeValue(left) && (expression.operator === "+" || expression.operator === "-")) {
                return sqlApplyInterval(left, right, expression.operator === "+" ? 1 : -1, evaluationContext);
            }
            if (leftInterval && typeof right === "number" && expression.operator === "*")
                return sqlScaleInterval(left, right, false);
            if (rightInterval && typeof left === "number" && expression.operator === "*")
                return sqlScaleInterval(right, left, false);
            if (leftInterval && typeof right === "number" && expression.operator === "/")
                return sqlScaleInterval(left, right, true);
            throw badRequest(`SQL operator [${expression.operator}] cannot be applied to interval values`);
        }
        if (expression.operator === "-" && sqlIsDateTimeValue(left) && sqlIsDateTimeValue(right)) {
            const start = sqlDateValue(right, evaluationContext.timeZone);
            const end = sqlDateValue(left, evaluationContext.timeZone);
            if (!start || !end)
                return null;
            return sqlIntervalFromValues("interval_day_to_second", 0, BigInt(end.getTime() - start.getTime()) * 1000000n);
        }
        if (typeof left !== "number" || typeof right !== "number")
            throw badRequest("SQL arithmetic requires numeric values");
        if ((expression.operator === "/" || expression.operator === "%") && right === 0)
            throw badRequest("SQL division by zero");
        if (expression.operator === "+")
            return left + right;
        if (expression.operator === "-")
            return left - right;
        if (expression.operator === "*")
            return left * right;
        if (expression.operator === "/")
            return left / right;
        return left % right;
    }
    if (expression.kind === "case") {
        const input = expression.input === undefined ? undefined : evaluateSqlExpression(expression.input, fields, aggregateValues, evaluationContext);
        for (const arm of expression.arms) {
            let matched = false;
            if (arm.when.kind === "condition") {
                matched = evaluateSqlCaseCondition(arm.when.condition, fields, aggregateValues, evaluationContext) === true;
            }
            else if (input !== undefined && input !== null) {
                const expected = evaluateSqlExpression(arm.when.expression, fields, aggregateValues, evaluationContext);
                matched = expected !== null && expected !== undefined && compareSqlValues(input, expected) === 0;
            }
            if (matched)
                return evaluateSqlExpression(arm.then, fields, aggregateValues, evaluationContext);
        }
        return expression.otherwise === undefined ? null : evaluateSqlExpression(expression.otherwise, fields, aggregateValues, evaluationContext);
    }
    if (expression.kind === "iif") {
        return evaluateSqlCaseCondition(expression.condition, fields, aggregateValues, evaluationContext) === true
            ? evaluateSqlExpression(expression.whenTrue, fields, aggregateValues, evaluationContext)
            : expression.whenFalse === undefined ? null : evaluateSqlExpression(expression.whenFalse, fields, aggregateValues, evaluationContext);
    }
    const values = expression.args.map((argument) => evaluateSqlExpression(argument, fields, aggregateValues, evaluationContext));
    const value = values[0];
    const number = (input: unknown) => {
        if (typeof input !== "number")
            throw badRequest(`SQL function [${expression.name}] requires numeric values`);
        return input;
    };
    const string = (input: unknown) => typeof input === "string" ? input : String(input);
    switch (expression.name) {
        case "TODAY":
        case "CURDATE":
        case "CURRENT_DATE": return sqlDateText(new Date(evaluationContext.queryNow), evaluationContext.timeZone);
        case "CURRENT_TIME":
        case "CURTIME": {
            const precision = values[0] === undefined || values[0] === null ? 3 : number(values[0]);
            if (!Number.isInteger(precision) || precision < 0 || precision > 6) {
                throw badRequest(`SQL function [${expression.name}] precision must be an integer between 0 and 6`);
            }
            const date = new Date(evaluationContext.queryNow);
            const retainedMilliseconds = precision >= 3 ? date.getUTCMilliseconds() : Math.floor(date.getUTCMilliseconds() / (10 ** (3 - precision))) * (10 ** (3 - precision));
            date.setUTCMilliseconds(retainedMilliseconds);
            return sqlTimeText(date, evaluationContext.timeZone, precision);
        }
        case "CURRENT_TIMESTAMP":
        case "NOW": {
            const precision = values[0] === undefined || values[0] === null ? 3 : number(values[0]);
            if (!Number.isInteger(precision) || precision < 0 || precision > 6) {
                throw badRequest(`SQL function [${expression.name}] precision must be an integer between 0 and 6`);
            }
            const date = new Date(evaluationContext.queryNow);
            const retainedMilliseconds = precision >= 3 ? date.getUTCMilliseconds() : Math.floor(date.getUTCMilliseconds() / (10 ** (3 - precision))) * (10 ** (3 - precision));
            date.setUTCMilliseconds(retainedMilliseconds);
            return formatJavaDate(date, `yyyy-MM-dd'T'HH:mm:ss${precision > 0 ? `.${"S".repeat(precision)}` : ""}XXX`, "SQL", evaluationContext.timeZone);
        }
        case "DATE_ADD":
        case "DATEADD":
        case "TIMESTAMP_ADD":
        case "TIMESTAMPADD": return sqlDateAdd(values[0], values[1], values[2], evaluationContext);
        case "DATE_DIFF":
        case "DATEDIFF":
        case "TIMESTAMP_DIFF":
        case "TIMESTAMPDIFF": return sqlDateDiff(values[0], values[1], values[2], evaluationContext);
        case "DATE_PART":
        case "DATEPART": return sqlDatePart(values[0], values[1], evaluationContext);
        case "DATE_TRUNC":
        case "DATETRUNC": return sqlDateTrunc(values[0], values[1], evaluationContext);
        case "DATETIME_FORMAT":
        case "DATE_FORMAT": return sqlDateFormat(values[0], values[1], expression.name, evaluationContext);
        case "DATE_PARSE":
        case "DATETIME_PARSE":
        case "TIME_PARSE": return sqlParseDate(values[0], values[1], expression.name, evaluationContext);
        case "YEAR":
        case "MONTH":
        case "MONTH_OF_YEAR":
        case "DAY":
        case "DAY_OF_MONTH":
        case "DOM":
        case "DAY_OF_WEEK":
        case "DAYOFWEEK":
        case "DOW":
        case "DAY_OF_YEAR":
        case "DOY":
        case "HOUR":
        case "HOUR_OF_DAY":
        case "MINUTE":
        case "MINUTE_OF_DAY":
        case "MINUTE_OF_HOUR":
        case "SECOND":
        case "SECOND_OF_MINUTE":
        case "QUARTER":
        case "WEEK":
        case "WEEK_OF_YEAR":
        case "WEEKDAY":
        case "ISO_DAY_OF_WEEK":
        case "ISODAYOFWEEK":
        case "ISODOW":
        case "IDOW":
        case "ISO_WEEK_OF_YEAR":
        case "ISOWEEKOFYEAR":
        case "ISOWEEK":
        case "IWOY":
        case "IW":
        case "DAY_NAME":
        case "DAYNAME":
        case "MONTH_NAME":
        case "MONTHNAME": return sqlDateExtractor(expression.name, value, evaluationContext);
        case "ASCII": {
            if (value === null || value === undefined)
                return null;
            return [...string(value)][0]?.codePointAt(0) ?? 0;
        }
        case "BIT_LENGTH": return value === null || value === undefined ? null : Buffer.byteLength(string(value), "utf8") * 8;
        case "CHAR": {
            if (value === null || value === undefined)
                return null;
            const code = Math.trunc(number(value));
            return code < 0 || code > 255 ? null : String.fromCharCode(code);
        }
        case "INSERT": {
            if (values.some((candidate) => candidate === null || candidate === undefined))
                return null;
            const source = [...string(value)];
            const start = Math.max(0, Math.trunc(number(values[1])) - 1);
            const length = Math.max(0, Math.trunc(number(values[2])));
            const replacement = string(values[3]);
            return sqlStringResult(expression.name, `${source.slice(0, start).join("")}${replacement}${source.slice(start + length).join("")}`);
        }
        case "LEFT": {
            if (value === null || value === undefined || values[1] === null || values[1] === undefined)
                return null;
            return [...string(value)].slice(0, Math.max(0, Math.trunc(number(values[1])))).join("");
        }
        case "LOCATE": {
            if (value === null || value === undefined || values[1] === null || values[1] === undefined)
                return null;
            const start = values[2] === null || values[2] === undefined ? 1 : number(values[2]);
            return sqlStringPosition(string(value), string(values[1]), Math.max(1, start));
        }
        case "LTRIM": return value === null || value === undefined ? null : string(value).replace(/^ +/u, "");
        case "OCTET_LENGTH": return value === null || value === undefined ? null : Buffer.byteLength(string(value), "utf8");
        case "POSITION": {
            if (value === null || value === undefined || values[1] === null || values[1] === undefined)
                return null;
            return sqlStringPosition(string(value), string(values[1]));
        }
        case "REPEAT": {
            if (value === null || value === undefined || values[1] === null || values[1] === undefined)
                return null;
            const source = string(value);
            const count = Math.trunc(number(values[1]));
            if (count <= 0)
                return null;
            if (source.length === 0)
                return "";
            if (Buffer.byteLength(source, "utf8") * count > SQL_MAX_STRING_BYTES) {
                throw badRequest(`SQL function [${expression.name}] result cannot exceed 1 MB`);
            }
            return source.repeat(count);
        }
        case "REPLACE": {
            if (values.some((candidate) => candidate === null || candidate === undefined))
                return null;
            const source = string(value);
            const pattern = string(values[1]);
            const replacement = string(values[2]);
            let occurrences = 0;
            if (pattern.length === 0)
                occurrences = [...source].length + 1;
            else {
                for (let offset = 0; (offset = source.indexOf(pattern, offset)) >= 0; offset += pattern.length)
                    occurrences += 1;
            }
            const resultBytes = Buffer.byteLength(source, "utf8") - occurrences * Buffer.byteLength(pattern, "utf8")
                + occurrences * Buffer.byteLength(replacement, "utf8");
            if (resultBytes > SQL_MAX_STRING_BYTES)
                throw badRequest(`SQL function [${expression.name}] result cannot exceed 1 MB`);
            return pattern.length === 0 ? ["", ...source, ""].join(replacement) : source.split(pattern).join(replacement);
        }
        case "RIGHT": {
            if (value === null || value === undefined || values[1] === null || values[1] === undefined)
                return null;
            const source = [...string(value)];
            const count = Math.max(0, Math.trunc(number(values[1])));
            return source.slice(Math.max(0, source.length - count)).join("");
        }
        case "RTRIM": return value === null || value === undefined ? null : string(value).replace(/ +$/u, "");
        case "SPACE": {
            if (value === null || value === undefined)
                return null;
            const count = Math.trunc(number(value));
            if (count < 0)
                return null;
            if (count > SQL_MAX_STRING_BYTES)
                throw badRequest(`SQL function [${expression.name}] result cannot exceed 1 MB`);
            return " ".repeat(count);
        }
        case "STARTS_WITH": {
            if (value === null || value === undefined || values[1] === null || values[1] === undefined)
                return null;
            return string(value).startsWith(string(values[1]));
        }
        case "E": return Math.E;
        case "PI": return Math.PI;
        case "RAND":
        case "RANDOM": return value === null || value === undefined ? null : sqlJavaRandomDouble(number(value));
        case "ACOS": return value === null || value === undefined ? null : Math.acos(number(value));
        case "ASIN": return value === null || value === undefined ? null : Math.asin(number(value));
        case "ATAN": return value === null || value === undefined ? null : Math.atan(number(value));
        case "ATAN2": return value === null || value === undefined || values[1] === null || values[1] === undefined
            ? null : Math.atan2(number(value), number(values[1]));
        case "CBRT": return value === null || value === undefined ? null : Math.cbrt(number(value));
        case "COS": return value === null || value === undefined ? null : Math.cos(number(value));
        case "COSH": return value === null || value === undefined ? null : Math.cosh(number(value));
        case "COT": return value === null || value === undefined ? null : 1 / Math.tan(number(value));
        case "DEGREES": return value === null || value === undefined ? null : number(value) * (180 / Math.PI);
        case "EXP": return value === null || value === undefined ? null : Math.exp(number(value));
        case "EXPM1": return value === null || value === undefined ? null : Math.expm1(number(value));
        case "LOG": return value === null || value === undefined ? null : Math.log(number(value));
        case "LOG10": return value === null || value === undefined ? null : Math.log10(number(value));
        case "RADIANS": return value === null || value === undefined ? null : number(value) * (Math.PI / 180);
        case "SIGN":
        case "SIGNUM": {
            if (value === null || value === undefined)
                return null;
            const input = number(value);
            return Number.isNaN(input) ? Number.NaN : input < 0 ? -1 : input > 0 ? 1 : 0;
        }
        case "SIN": return value === null || value === undefined ? null : Math.sin(number(value));
        case "SINH": return value === null || value === undefined ? null : Math.sinh(number(value));
        case "TAN": return value === null || value === undefined ? null : Math.tan(number(value));
        case "TRUNC":
        case "TRUNCATE": {
            if (value === null || value === undefined || values.length > 1 && (values[1] === null || values[1] === undefined))
                return null;
            const input = number(value);
            const digits = values[1] === undefined ? 0 : Math.trunc(number(values[1]));
            if (digits > 308)
                return input;
            if (digits < -308)
                return 0;
            const scale = 10 ** Math.abs(digits);
            return digits >= 0 ? Math.trunc(input * scale) / scale : Math.trunc(input / scale) * scale;
        }
        case "COALESCE": return values.find((candidate) => candidate !== null && candidate !== undefined) ?? null;
        case "IFNULL": return value === null || value === undefined ? values[1] ?? null : value;
        case "ISNULL":
        case "NVL": return value === null || value === undefined ? values[1] ?? null : value;
        case "NULLIF": return value === null || value === undefined || value === values[1] ? null : value;
        case "GREATEST":
        case "LEAST": {
            const candidates = values.filter((candidate) => candidate !== null && candidate !== undefined);
            if (candidates.length === 0)
                return null;
            return candidates.slice(1).reduce<unknown>((best: unknown, candidate: unknown) => {
                const comparison = compareSqlValues(candidate, best);
                return expression.name === "GREATEST" ? comparison > 0 ? candidate : best : comparison < 0 ? candidate : best;
            }, candidates[0]);
        }
        case "CONCAT": return sqlStringResult(expression.name, values.map((candidate) => candidate === null || candidate === undefined ? "" : string(candidate)).join(""));
        case "ABS": return value === null || value === undefined ? null : Math.abs(number(value));
        case "CEIL":
        case "CEILING": return value === null || value === undefined ? null : Math.ceil(number(value));
        case "FLOOR": return value === null || value === undefined ? null : Math.floor(number(value));
        case "ROUND": {
            if (value === null || value === undefined)
                return null;
            const digits = values[1] === undefined || values[1] === null ? 0 : number(values[1]);
            const scale = 10 ** digits;
            return Math.round(number(value) * scale) / scale;
        }
        case "LOWER":
        case "LCASE": return value === null || value === undefined ? null : string(value).toLowerCase();
        case "UPPER":
        case "UCASE": return value === null || value === undefined ? null : string(value).toUpperCase();
        case "LENGTH": return value === null || value === undefined ? null : [...string(value).replace(/ +$/u, "")].length;
        case "CHAR_LENGTH": return value === null || value === undefined ? null : [...string(value)].length;
        case "TRIM": return value === null || value === undefined ? null : string(value).replace(/^ +| +$/gu, "");
        case "SUBSTRING":
        case "SUBSTR": {
            if (value === null || value === undefined || values[1] === null || values[1] === undefined
                || values.length > 2 && values[2] === null)
                return null;
            const source = [...string(value)];
            const start = Math.max(0, Math.trunc(number(values[1])));
            const length = values[2] === undefined || values[2] === null ? undefined : Math.max(0, Math.trunc(number(values[2])));
            return source.slice(start, length === undefined ? undefined : start + length).join("");
        }
        case "SQRT": return value === null || value === undefined ? null : Math.sqrt(number(value));
        case "POWER": return value === null || value === undefined || values[1] === null || values[1] === undefined
            ? null : Math.pow(number(value), number(values[1]));
        case "MOD": return value === null || value === undefined || values[1] === null || values[1] === undefined
            ? null : number(value) % number(values[1]);
        default: throw badRequest(`SQL function [${expression.name}] is not supported`);
    }
}

export function sqlRowsFromResult(result: SearchResult, plan: SqlPlan, columns: SqlColumn[], lenient: boolean, evaluationContext: SqlEvaluationContext) {
    const groupFields = plan.groupBy.length > 0
        ? plan.groupBy
        : plan.distinct ? [...new Set(plan.projections.flatMap((projection) => sqlProjectionFields(projection, false)))] : [];
    const allAggregates = sqlPlanAggregates(plan);
    const rows: unknown[][] = [];
    // Aggregations return dates as epoch milliseconds.
    const columnValue = (field: string | undefined, value: unknown) =>
        typeof value === "number" && field !== undefined && plan.dateFields?.has(field) ? new Date(value).toISOString() : value;
    const aggregateMetricValue = (projection: SqlProjection, aggregationValues: Record<string, unknown>) => {
        const reference = sqlAggregateReference(projection);
        if (!reference || !projection.operation)
            return null;
        const metricIndex = allAggregates.findIndex((candidate) => sqlAggregateReference(candidate) === reference);
        const metric = asObject(aggregationValues[`sql_metric_${metricIndex}`]);
        if (projection.operation === "PERCENTILE" || projection.operation === "PERCENTILE_RANK") {
            const parameter = sqlAggregateParameterValues(projection)[0];
            if (parameter === null || parameter === undefined)
                return null;
            return asObject(metric?.values)?.[percentileKey(Number(parameter))] ?? null;
        }
        if (projection.operation === "KURTOSIS" || projection.operation === "SKEWNESS") {
            const field = Array.isArray(metric?.fields)
                ? metric.fields.map(asObject).find((candidate) => candidate?.name === projection.field)
                : undefined;
            return field?.[projection.operation.toLowerCase()] ?? null;
        }
        const value = metric?.[sqlAggregateResultProperty(projection.operation)] ?? null;
        return projection.operation === "MAX" || projection.operation === "MIN" ? columnValue(projection.field, value) : value;
    };
    const projectAggregateRow = (groupValues: unknown[], aggregationValues: Record<string,unknown>, bucket?: Record<string,unknown>) => {
        const groupedFields = Object.create(null);
        groupFields.forEach((field, position) => { groupedFields[field] = groupValues[position] ?? null; });
        const aggregateValues = Object.create(null);
        for (const projection of allAggregates) {
            const reference = sqlAggregateReference(projection);
            if (!reference)
                continue;
            const value = projection.operation === "COUNT" && projection.field === "*"
                ? Number(bucket?.doc_count ?? result.hits.total.value)
                : aggregateMetricValue(projection, aggregationValues);
            aggregateValues[reference] = value;
            aggregateValues[projection.name] = value;
        }
        return columns.map((column) => {
            const projection = column.projection;
            if (projection.kind === "field") {
                const groupIndex = groupFields.indexOf(projection.field ?? "");
                return groupIndex >= 0 ? groupValues[groupIndex] ?? null : null;
            }
            if (projection.kind === "aggregate") {
                const reference = sqlAggregateReference(projection);
                return sqlRecordValue(aggregateValues, reference) ?? null;
            }
            return projection.expression ? evaluateSqlExpression(projection.expression, groupedFields, aggregateValues, evaluationContext) : null;
        }).map(sqlOutputValue);
    };
    const passesHaving = (row: unknown[], groupValues: unknown[], aggregationValues: Record<string,unknown>, bucket: Record<string,unknown>) => {
        if (!plan.having)
            return true;
        const values = Object.create(null);
        groupFields.forEach((field, position) => { values[field] = groupValues[position] ?? null; });
        columns.forEach((column, position) => {
            const value = row[position];
            values[column.name] = value;
            if (column.projection.kind === "field" && column.projection.field)
                values[column.projection.field] = value;
            const reference = sqlAggregateReference(column.projection);
            if (reference)
                values[reference] = value;
        });
        for (const projection of allAggregates) {
            const reference = sqlAggregateReference(projection);
            if (reference) {
                values[projection.name] = projection.operation === "COUNT" && projection.field === "*"
                    ? Number(bucket?.doc_count ?? result.hits.total.value)
                    : aggregateMetricValue(projection, aggregationValues);
                values[reference] = values[projection.name];
            }
        }
        return matchesSqlPredicate(plan.having, values);
    };
    const hasComputedSort = sqlHasComputedSort(plan, columns);
    const sortRows = (input: unknown[][]) => {
        if (!hasComputedSort)
            return input;
        return input.sort((left, right) => {
            for (const order of plan.orderBy) {
                const position = columns.findIndex((column) => column.name.toLowerCase() === order.field.toLowerCase()
                    || column.projection.kind === "field" && column.projection.field?.toLowerCase() === order.field.toLowerCase());
                if (position < 0)
                    continue;
                const leftValue = left[position];
                const rightValue = right[position];
                const comparison = leftValue === null || leftValue === undefined
                    ? rightValue === null || rightValue === undefined ? 0 : 1
                    : rightValue === null || rightValue === undefined ? -1
                        : typeof leftValue === "number" && typeof rightValue === "number" ? leftValue - rightValue
                            : Buffer.compare(Buffer.from(String(leftValue), "utf8"), Buffer.from(String(rightValue), "utf8"));
                if (comparison !== 0)
                    return order.order === "asc" ? comparison : -comparison;
            }
            return 0;
        });
    };
    const finishRows = () => {
        let output = rows;
        if (plan.distinct) {
            const seen = new Set();
            output = output.filter((row) => {
                const key = JSON.stringify(row);
                if (seen.has(key))
                    return false;
                seen.add(key);
                return true;
            });
        }
        output = sortRows(output);
        return plan.groupBy.length > 0 || allAggregates.length > 0 || plan.distinct || hasComputedSort
            ? output.slice(plan.offset, plan.limit === undefined ? undefined : plan.offset + plan.limit)
            : output;
    };
    if (groupFields.length > 0) {
        const root = asObject(result.aggregations) ?? {};
        const visit = (parent: Record<string,unknown>, depth: number, values: unknown[]) => {
            const aggregation = asObject(parent[`sql_group_${depth}`]);
            const buckets = Array.isArray(aggregation?.buckets) ? aggregation.buckets : [];
            for (const rawBucket of buckets) {
                const bucket = asObject(rawBucket);
                if (!bucket)
                    continue;
                const nextValues = [...values, columnValue(groupFields[depth], bucket.key ?? null)];
                if (depth + 1 < groupFields.length)
                    visit(bucket, depth + 1, nextValues);
                else {
                    const row = projectAggregateRow(nextValues, bucket, bucket);
                    if (passesHaving(row, nextValues, bucket, bucket))
                        rows.push(row);
                }
            }
        };
        visit(root, 0, []);
        return finishRows();
    }
    if (allAggregates.length > 0) {
        rows.push(projectAggregateRow([], asObject(result.aggregations) ?? {}));
        return finishRows();
    }
    rows.push(...result.hits.hits.map((hit) => columns
        .map((column) => sqlCell(hit, column, lenient, evaluationContext))
        .map(sqlOutputValue)));
    return finishRows();
}
