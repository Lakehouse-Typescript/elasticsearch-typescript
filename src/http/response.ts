import type { ServerResponse } from "node:http";
import { encode as encodeCbor } from "cbor2";
import { encode as encodeSmile } from "smile-js";
import type { EsqlResult } from "../core/esql.js";
import { hasExactIntegers, withExactIntegers } from "../core/json-number-tokens.js";
import { encodeEsqlArrow } from "./esql-arrow.js";
import { applyFilterPath, parseFilterPath } from "./filter-path.js";
import type { FilterPath } from "./filter-path.js";

export function stringifyJsonWithBigInts(value: unknown, indent?: number): string {
  const json = JSON as typeof JSON & { rawJSON(value: string): unknown };
  return json.stringify(value, (_key, entry: unknown) => {
    if (typeof entry === "bigint") return json.rawJSON(entry.toString());
    return entry !== null && typeof entry === "object" && hasExactIntegers(entry) ? withExactIntegers(entry) : entry;
  }, indent);
}

interface ResponseFormatting {
  readonly filterPath?: FilterPath;
  readonly pretty: boolean;
}

const responseFormatting = new WeakMap<ServerResponse, ResponseFormatting>();

/**
 * Records the generic REST response parameters (`filter_path` and `pretty`) of a client request so
 * that every JSON body written for it honours them.
 */
export function setResponseFormatting(response: ServerResponse, url: URL): void {
  const filterPath = parseFilterPath(url.searchParams.get("filter_path"));
  const prettyValue = url.searchParams.get("pretty");
  const pretty = prettyValue !== null && prettyValue !== "false";
  if (filterPath === undefined && !pretty) return;
  responseFormatting.set(response, { ...(filterPath === undefined ? {} : { filterPath }), pretty });
}

function isErrorBody(statusCode: number, value: unknown): boolean {
  return statusCode >= 400 && value !== null && typeof value === "object" && Object.hasOwn(value, "error");
}

function formatJson(response: ServerResponse, statusCode: number, value: unknown): string {
  const formatting = responseFormatting.get(response);
  if (!formatting) return stringifyJsonWithBigInts(value);
  // Elasticsearch never filters error bodies, so a filter cannot hide why a request failed.
  const filtered = formatting.filterPath !== undefined && !isErrorBody(statusCode, value)
    ? applyFilterPath(withExactIntegers(value), formatting.filterPath)
    : value;
  return formatting.pretty ? `${stringifyJsonWithBigInts(filtered, 2)}\n` : stringifyJsonWithBigInts(filtered);
}

function setResponseType(response: ServerResponse, statusCode: number, contentType: string): void {
  response.statusCode = statusCode;
  response.setHeader("content-type", contentType);
  response.setHeader("x-elastic-product", "Elasticsearch");
}

export function sendJson(response: ServerResponse, statusCode: number, value: unknown): void {
  setResponseType(response, statusCode, "application/json; charset=utf-8");
  response.end(formatJson(response, statusCode, value));
}

export function sendText(response: ServerResponse, statusCode: number, value: string, contentType = "text/plain; charset=utf-8"): void {
  setResponseType(response, statusCode, contentType);
  response.end(value);
}

export function sendBinary(response: ServerResponse, statusCode: number, value: unknown, format: "cbor" | "smile"): void {
  const encoded = format === "cbor" ? encodeCbor(value) : encodeSmile(value);
  setResponseType(response, statusCode, format === "cbor" ? "application/cbor" : "application/smile");
  response.end(encoded);
}

export function sendArrow(response: ServerResponse, statusCode: number, result: Pick<EsqlResult, "columns" | "values">): void {
  setResponseType(response, statusCode, "application/vnd.apache.arrow.stream");
  response.end(encodeEsqlArrow(result));
}
