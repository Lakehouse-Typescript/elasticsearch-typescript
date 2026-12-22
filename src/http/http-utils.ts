import type { ServerResponse } from "node:http";
import type { ShardCopyAllocation } from "../core/allocation.js";
import type { ClusterNodeInfo } from "../core/cluster.js";
import { badRequest } from "../core/errors.js";
import { asObject } from "./json-object.js";
import { queryBooleanParameter } from "./request-parameters.js";
import { sendJson, sendText } from "./response.js";
export function isStartedShardCopy(copy: ShardCopyAllocation): copy is ShardCopyAllocation & { node: ClusterNodeInfo } {
    return copy.state === "STARTED" && copy.node !== undefined;
}

export const ELASTICSEARCH_VERSION_INFO = Object.freeze({
    number: "9.6.0",
    build_flavor: "default",
    minimum_wire_compatibility_version: "8.19.0",
    minimum_index_compatibility_version: "8.0.0-beta1",
});

export function wildcardMatch(pattern: string, value: string) {
    if (pattern === "*" || pattern === "_all")
        return true;
    const source = [...pattern].map((character) => character === "*"
        ? ".*"
        : character === "?"
            ? "."
            : ".+^${}()|[]\\".includes(character) ? `\\${character}` : character).join("");
    const expression = new RegExp(`^${source}$`);
    return expression.test(value);
}

export function globMatch(pattern: string, value: string) {
    const escaped = pattern.replace(/[.+^${}()|[\]\\]/g, "\\$&").replaceAll("*", ".*").replaceAll("?", ".");
    return new RegExp(`^${escaped}$`).test(value);
}

export function sendCatTable(response: ServerResponse, url: URL, rows: Array<Record<string, unknown>>, availableColumns: string[], aliases: Record<string, string>, defaultColumns = availableColumns) {
    if (url.searchParams.has("help")) {
        if ([...url.searchParams.keys()].some((key) => key !== "help")) {
            throw badRequest("the [help] parameter cannot be combined with other parameters");
        }
        sendText(response, 200, `${availableColumns.join("\n")}\n`);
        return;
    }
    const format = url.searchParams.get("format") ?? "text";
    if (format !== "text" && format !== "json")
        throw badRequest(`CAT format [${format}] is not available`);
    const expandColumns = (value: string) => {
        const aliased = aliases[value] ?? value;
        if (/[*?]/.test(aliased))
            return availableColumns.filter((column: string) => globMatch(aliased, column));
        return availableColumns.includes(aliased) ? [aliased] : [];
    };
    const requested = url.searchParams.has("h")
        ? (url.searchParams.get("h") ?? "").split(",").map((column) => column.trim()).filter(Boolean)
        : defaultColumns;
    const columns = [...new Set(requested.flatMap(expandColumns))];
    const unknownColumn = requested.find((column) => expandColumns(column).length === 0);
    if (unknownColumn)
        throw badRequest(`unknown column [${unknownColumn}]`);
    if (url.searchParams.has("h") && columns.length === 0)
        throw badRequest("CAT [h] requires at least one column");
    const sort = url.searchParams.get("s");
    if (sort) {
        const sortColumns = sort.split(",").map((item) => {
            const [rawName = "", rawDirection] = item.trim().split(":", 2);
            const name = aliases[rawName] ?? rawName;
            if (!availableColumns.includes(name))
                throw badRequest(`unknown sort column [${rawName}]`);
            return { name, direction: rawDirection?.toLowerCase() === "desc" ? -1 : 1 };
        });
        rows.sort((left, right) => {
            for (const { name, direction } of sortColumns) {
                const leftValue = left[name] ?? "";
                const rightValue = right[name] ?? "";
                const leftNumber = Number(leftValue);
                const rightNumber = Number(rightValue);
                const order = Number.isFinite(leftNumber) && Number.isFinite(rightNumber)
                    ? leftNumber - rightNumber
                    : String(leftValue).localeCompare(String(rightValue));
                if (order !== 0)
                    return order * direction;
            }
            return 0;
        });
    }
    const projected = rows.map((row) => Object.fromEntries(columns.map((column) => [column, row[column] ?? null])));
    if (format === "json") {
        sendJson(response, 200, projected);
        return;
    }
    const output = projected.map((row) => columns.map((column) => String(row[column] ?? "-")).join(" "));
    if (url.searchParams.get("v") === "true")
        output.unshift(columns.join(" "));
    sendText(response, 200, output.length ? `${output.join("\n")}\n` : "");
}

export function eqlDurationMilliseconds(value: unknown, defaultValue: number) {
    if (value === undefined || value === null || value === "")
        return defaultValue;
    if (String(value) === "-1")
        return -1;
    if (String(value) === "0")
        return 0;
    if (typeof value === "number" && Number.isFinite(value) && value > 0)
        return value;
    const match = /^(\d+(?:\.\d+)?)(ms|s|m|h|d)$/.exec(String(value));
    if (!match)
        throw badRequest("EQL duration [" + String(value) + "] is invalid");
    const factor = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000 }[match[2]!]!;
    return Number(match[1]) * factor;
}

export function mappingFieldEntries(value: unknown, prefix = "") {
    const object = asObject(value) ?? {};
    const entries: Array<{name: string; mapping: Record<string, unknown>}> = [];
    const visit = (fields: Record<string,unknown>|ArrayLike<unknown>, parent: string) => {
        for (const [name, rawMapping] of Object.entries(fields)) {
            const mapping = asObject(rawMapping);
            if (!mapping)
                continue;
            const fullName = parent ? `${parent}.${name}` : name;
            entries.push({ name: fullName, mapping });
            if (mapping.type === "object" || mapping.type === "nested" || mapping.properties !== undefined) {
                visit(asObject(mapping.properties) ?? {}, fullName);
            }
            visit(asObject(mapping.fields) ?? {}, fullName);
        }
    };
    visit(asObject(object.properties) ?? {}, prefix);
    visit(asObject(object.runtime) ?? {}, prefix);
    return entries;
}

export function optionalQueryInteger(url: URL, name: string) {
    const value = url.searchParams.get(name);
    if (value === null)
        return undefined;
    if (!/^-?\d+$/.test(value))
        throw badRequest(`[${name}] must be an integer`);
    return Number(value);
}

export function watchExecutionBoolean(bodyValue: unknown, url: URL, name: string, defaultValue: boolean) {
    if (bodyValue === undefined)
        return queryBooleanParameter(url, name, defaultValue);
    if (typeof bodyValue !== "boolean")
        throw badRequest(`[${name}] must be a boolean`);
    return bodyValue;
}

export const INTERNAL_AUTH_HEADER = "x-elasticsearch-typescript-internal-auth";

export function decodePath(pathname: string) {
    try {
        return pathname.split("/").filter(Boolean).map((part: string) => decodeURIComponent(part));
    }
    catch {
        throw badRequest("request path contains invalid percent encoding");
    }
}
