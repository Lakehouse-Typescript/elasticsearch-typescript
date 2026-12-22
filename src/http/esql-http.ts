import type { IncomingMessage, ServerResponse } from "node:http";
import { stringify as stringifyYaml } from "yaml";
import { badRequest } from "../core/errors.js";
import { validateEsqlS3DatasetSettings } from "../core/esql-federation.js";
import { type EsqlResult, validateEsqlQuerySyntax } from "../core/esql.js";
import type { EsqlResourceKind } from "../core/types.js";
import { asObject } from "./json-object.js";
import { sendArrow, sendBinary, sendText, stringifyJsonWithBigInts } from "./response.js";
import type { EsqlAsyncQuery } from "./server-state.js";
export function esqlBooleanOption(name: string, body: Record<string,unknown>, url: URL, defaultValue: boolean) {
    const value = body[name] ?? url.searchParams.get(name) ?? undefined;
    if (value === undefined)
        return defaultValue;
    if (typeof value === "boolean")
        return value;
    if (value === "true")
        return true;
    if (value === "false")
        return false;
    throw badRequest(`ES|QL [${name}] must be a boolean`);
}

export function esqlResponseFormat(request: IncomingMessage, url: URL, body: Record<string,unknown>) {
    const accepted = String(request.headers.accept ?? "").toLowerCase();
    const format = String(url.searchParams.get("format") ?? body.format ?? (accepted.includes("text/csv") ? "csv" : accepted.includes("text/tab-separated-values") ? "tsv"
        : accepted.includes("text/markdown") || accepted.includes("text/vnd.elasticsearch+markdown") ? "md"
            : accepted.includes("text/plain") ? "txt" : accepted.includes("smile") ? "smile"
                : accepted.includes("cbor") ? "cbor" : accepted.includes("arrow") ? "arrow"
                    : accepted.includes("yaml") ? "yaml" : "json")).toLowerCase();
    if (!["csv", "json", "tsv", "txt", "md", "yaml", "cbor", "smile", "arrow"].includes(format)) {
        throw badRequest(`unsupported ES|QL response format [${format}]`);
    }
    const delimiter = url.searchParams.get("delimiter") ?? ",";
    if (format !== "csv" && url.searchParams.has("delimiter"))
        throw badRequest("ES|QL [delimiter] is only valid with CSV format");
    if (format === "csv" && Array.from(delimiter).length !== 1)
        throw badRequest("ES|QL [delimiter] must be one character");
    const headerParameter = url.searchParams.get("header");
    const headerAbsent = headerParameter === null
        ? accepted.split(";").some((parameter) => parameter.trim() === "header=absent")
        : headerParameter.toLowerCase() === "absent";
    if (format === "md" && headerAbsent) {
        throw badRequest("[header=absent] is not supported for the [md] format; markdown tables require a header row");
    }
    return { format, delimiter, header: !headerAbsent };
}

export function prepareEsqlResult(result: EsqlResult, columnar: boolean, dropNullColumns: boolean) {
    const allColumns = result.columns;
    const keep = dropNullColumns
        ? allColumns.map((_, position) => position).filter((position) => result.values.some((row) => row[position] !== null && row[position] !== undefined))
        : allColumns.map((_, position) => position);
    const columns = keep.flatMap((position: number) => allColumns[position] === undefined ? [] : [allColumns[position]]);
    const rows = result.values.map((row) => keep.map((position) => row[position] ?? null));
    return {
        ...result,
        ...(dropNullColumns ? { all_columns: allColumns } : {}),
        columns,
        values: columnar ? columns.map((_, position) => rows.map((row) => row[position] ?? null)) : rows,
    };
}

export function esqlResultWithoutWarnings(result: EsqlResult) {
    const payload = { ...result };
    delete payload.warnings;
    return payload;
}

export function setEsqlWarningHeaders(response: ServerResponse, warnings: string[] | undefined) {
    if (!warnings || warnings.length === 0)
        return;
    const values = warnings.map((warning: string) => {
        const safe = warning.replace(/[\r\n]/g, " ").replaceAll("\\", "\\\\").replaceAll('"', '\\"')
            .replace(/[^\x20-\x7e]/g, (character) => encodeURIComponent(character));
        return `299 Elasticsearch-9.6.0 "${safe}"`;
    });
    response.setHeader("Warning", values);
}

function esqlTextValue(value: unknown) {
    if (value === null || value === undefined)
        return "";
    if (typeof value === "object")
        return stringifyJsonWithBigInts(value);
    return String(value);
}

function markdownEscape(value: string) {
    return value.replaceAll("\\", "\\\\").replaceAll("|", "\\|").replace(/[\r\n]/g, " ");
}

export function sendEsqlResult(response: ServerResponse, result: EsqlResult, format: string, delimiter: string, header = true) {
    setEsqlWarningHeaders(response, result.warnings);
    if (format === "arrow") {
        sendArrow(response, 200, result);
        return;
    }
    if (["json", "yaml", "cbor", "smile"].includes(format)) {
        const output = esqlResultWithoutWarnings(result);
        if (format === "cbor" || format === "smile")
            sendBinary(response, 200, output, format);
        else
            sendText(response, 200, format === "yaml" ? stringifyYaml(output) : stringifyJsonWithBigInts(output), format === "yaml" ? "application/yaml; charset=utf-8" : "application/json; charset=utf-8");
        return;
    }
    if (format === "md") {
        const lines = [
            `${result.columns.map((column) => `| ${markdownEscape(column.name)} `).join("")}|`,
            `${result.columns.map(() => "| --- ").join("")}|`,
            ...result.values.map((row) => `${row.map((value: unknown) => `| ${markdownEscape(esqlTextValue(value))} `).join("")}|`),
        ];
        sendText(response, 200, `${lines.join("\n")}\n`, "text/markdown; charset=utf-8");
        return;
    }
    if (format === "csv" || format === "tsv") {
        const separator = format === "csv" ? delimiter : "\t";
        const encode = (value: unknown) => {
            const text = esqlTextValue(value);
            if (format === "csv")
                return text.includes(delimiter) || /["\r\n]/.test(text) ? `"${text.replaceAll('"', '""')}"` : text;
            return text.replaceAll("\n", "\\n").replaceAll("\t", "\\t");
        };
        const lines = [
            ...(format === "csv" && !header ? [] : [result.columns.map((column) => encode(column.name)).join(separator)]),
            ...result.values.map((row) => row.map(encode).join(separator)),
        ];
        const contentType = format === "csv"
            ? `text/csv; charset=utf-8; header=${header ? "present" : "absent"}`
            : "text/tab-separated-values; charset=utf-8";
        const lineEnding = format === "csv" ? "\r\n" : "\n";
        sendText(response, 200, lines.join(lineEnding) + (lines.length ? lineEnding : ""), contentType);
        return;
    }
    const widths = result.columns.map((column, position) => Math.max(15, column.name.length, ...result.values.map((row) => esqlTextValue(row[position]).length)));
    const lines = [];
    if (header) {
        lines.push(result.columns.map((column, position) => {
            const left = Math.floor((widths[position]! - column.name.length) / 2);
            return `${" ".repeat(left)}${column.name}${" ".repeat(widths[position]! - column.name.length - left)}`;
        }).join("|"));
        lines.push(widths.map((width: number) => "-".repeat(width)).join("+"));
    }
    for (const row of result.values) {
        lines.push(row.map((value: unknown, position) => {
            const text = esqlTextValue(value);
            return text.length <= widths[position]! ? text.padEnd(widths[position]!) : `${text.slice(0, widths[position]! - 1)}~`;
        }).join("|"));
    }
    sendText(response, 200, lines.join("\n") + "\n");
}

export function esqlAsyncStatus(query: EsqlAsyncQuery) {
    const response: Record<string, unknown> = {
        id: query.id,
        is_running: query.isRunning,
        is_partial: false,
        start_time_in_millis: query.startTime,
        expiration_time_in_millis: query.expiresAt,
    };
    if (query.completionTime !== undefined)
        response.completion_time_in_millis = query.completionTime;
    if (query.result) {
        Object.assign(response, esqlResultWithoutWarnings(prepareEsqlResult(query.result, query.columnar, query.dropNullColumns)));
    }
    if (query.error)
        response.error = query.error;
    return response;
}

export function parseEsqlResourceDefinition(kind: EsqlResourceKind, name: string, value: unknown) {
    const body = asObject(value);
    if (!body)
        throw badRequest(`ES|QL ${kind.replace("_", " ")} requires an object body`);
    if (kind === "data_source") {
        const unknownField = Object.keys(body).find((field) => !["name", "type", "settings", "description"].includes(field));
        if (unknownField)
            throw badRequest(`ES|QL data source field [${unknownField}] is not supported`);
        if (typeof body.type !== "string" || !/^[a-z][a-z0-9_-]*$/.test(body.type)) {
            throw badRequest("ES|QL data source [type] must be a lowercase identifier");
        }
        if (body.type !== "s3")
            throw badRequest(`ES|QL data source type [${body.type}] is not supported`);
        if (body.settings !== undefined && !asObject(body.settings))
            throw badRequest("ES|QL data source [settings] must be an object");
        if (body.description !== undefined && typeof body.description !== "string")
            throw badRequest("ES|QL data source [description] must be a string");
        return { ...body, name };
    }
    if (kind === "dataset") {
        if (typeof body.data_source !== "string" || body.data_source.length === 0)
            throw badRequest("ES|QL dataset requires [data_source]");
        if (typeof body.resource !== "string" || body.resource.length === 0)
            throw badRequest("ES|QL dataset requires [resource]");
        if (body.settings !== undefined && !asObject(body.settings))
            throw badRequest("ES|QL dataset [settings] must be an object");
        const settings = asObject(body.settings) ?? {};
        const storedSettings = {
            ...settings,
            schema_resolution: settings.schema_resolution === undefined ? "first_file_wins" : settings.schema_resolution,
        };
        validateEsqlS3DatasetSettings(storedSettings, body.mappings, body.resource);
        if (body.description !== undefined && typeof body.description !== "string")
            throw badRequest("ES|QL dataset [description] must be a string");
        return { ...body, name, settings: storedSettings };
    }
    if (typeof body.query !== "string" || body.query.trim().length === 0)
        throw badRequest("ES|QL view requires a non-empty [query]");
    validateEsqlQuerySyntax(body.query);
    if (body.description !== undefined && typeof body.description !== "string")
        throw badRequest("ES|QL view [description] must be a string");
    return { ...body, name };
}
