import type { ServerResponse } from "node:http";
import { encode as encodeCbor } from "cbor2";
import { encode as encodeSmile } from "smile-js";
import type { EsqlResult } from "../core/esql.js";
import { encodeEsqlArrow } from "./esql-arrow.js";

export function stringifyJsonWithBigInts(value: unknown): string {
  const json = JSON as typeof JSON & { rawJSON(value: string): unknown };
  return json.stringify(value, (_key, entry: unknown) => typeof entry === "bigint" ? json.rawJSON(entry.toString()) : entry);
}

function setResponseType(response: ServerResponse, statusCode: number, contentType: string): void {
  response.statusCode = statusCode;
  response.setHeader("content-type", contentType);
  response.setHeader("x-elastic-product", "Elasticsearch");
}

export function sendJson(response: ServerResponse, statusCode: number, value: unknown): void {
  setResponseType(response, statusCode, "application/json; charset=utf-8");
  response.end(stringifyJsonWithBigInts(value));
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
