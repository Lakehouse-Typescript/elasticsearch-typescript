import { createHash, createHmac } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { gunzipSync, zstdDecompressSync } from "node:zlib";
import { DOMParser, type Document as XmlDocument, type Element as XmlElement } from "@xmldom/xmldom";
import { parquetReadObjects } from "hyparquet";
import { compressors as parquetCompressors } from "hyparquet-compressors";
import { parse as parseYaml } from "yaml";
import { ApiError, badRequest } from "./errors.js";
import type { EsqlResourceDefinition } from "./types.js";

export interface EsqlFederationColumn {
  name: string;
  type: string;
}

export interface EsqlFederationTable {
  columns: EsqlFederationColumn[];
  rows: Array<Record<string, unknown>>;
}

const MAX_LISTED_OBJECTS = 1_000_000;
const MAX_OBJECT_BYTES = 100 * 1024 * 1024;
const DEFAULT_FILE_EXCLUSIONS = ["**/_*", "**/.*", "**/_temporary/**", "**/_delta_log/**"];

export async function loadEsqlExternalAllowedEndpointHosts(configPath: string): Promise<string[]> {
  let source: string;
  try {
    source = await readFile(join(configPath, "elasticsearch.yml"), "utf8");
  } catch (error) {
    if (error !== null && typeof error === "object" && "code" in error && error.code === "ENOENT") return [];
    throw error;
  }
  const parsed = parseYaml(source, { prettyErrors: true, uniqueKeys: true });
  if (parsed === null || parsed === undefined) return [];
  if (!isRecord(parsed)) throw new Error("Elasticsearch configuration must contain a YAML object");
  const nestedEsql = isRecord(parsed.esql) ? parsed.esql : undefined;
  const nestedExternal = nestedEsql && isRecord(nestedEsql.external) ? nestedEsql.external : undefined;
  const hasFlatSetting = Object.hasOwn(parsed, "esql.external.allowed_endpoint_hosts");
  const setting = hasFlatSetting ? parsed["esql.external.allowed_endpoint_hosts"] : nestedExternal?.allowed_endpoint_hosts;
  return validateAllowedEndpointHosts(setting === undefined ? [] : setting);
}

export function validateAllowedEndpointHosts(value: unknown): string[] {
  if (!Array.isArray(value) || value.some((entry) => typeof entry !== "string" || entry.trim().length === 0)) {
    throw new Error("[esql.external.allowed_endpoint_hosts] must be a list of non-empty host:port patterns");
  }
  const hosts = value.map((entry) => (entry as string).trim().toLowerCase());
  for (const pattern of hosts) {
    if (!/^[a-z0-9.*:[\]-]+(?::\*|:[0-9]{1,5})$/.test(pattern) || pattern.includes("..")) {
      throw new Error(`[esql.external.allowed_endpoint_hosts] contains invalid host pattern [${pattern}]`);
    }
    const port = /:(\d+)$/.exec(pattern)?.[1];
    if (port && (Number(port) < 1 || Number(port) > 65_535)) {
      throw new Error(`[esql.external.allowed_endpoint_hosts] contains invalid port in [${pattern}]`);
    }
  }
  return hosts;
}

interface S3Credentials {
  accessKey: string;
  secretKey: string;
  sessionToken?: string;
}

interface S3Location {
  bucket: string;
  key: string;
}

interface ListedObject {
  key: string;
  size?: number;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function errorResponse(message: string, statusCode = 502): ApiError {
  return new ApiError(statusCode, "esql_federation_exception", message);
}

function hostPatternMatches(pattern: string, hostname: string, port: string): boolean {
  const unbracketedHost = hostname.startsWith("[") && hostname.endsWith("]") ? hostname.slice(1, -1) : hostname;
  const candidate = `${unbracketedHost.includes(":") ? `[${unbracketedHost}]` : unbracketedHost}:${port}`.toLowerCase();
  const expression = new RegExp(`^${pattern.replace(/[|\\{}()[\]^$+?.]/g, "\\$&").replaceAll("*", ".*")}$`, "i");
  return expression.test(candidate);
}

function isAwsS3Host(hostname: string): boolean {
  return hostname === "s3.amazonaws.com"
    || /^s3(?:[.-][a-z0-9-]+)?\.amazonaws\.com(?:\.cn)?$/.test(hostname)
    || /^[a-z0-9.-]+\.s3\.[a-z0-9-]+\.vpce\.amazonaws\.com$/.test(hostname);
}

function resolveEndpoint(
  sourceSettings: Record<string, unknown>,
  datasetSettings: Record<string, unknown>,
  allowedHosts: string[],
): { endpoint: URL; region: string; addressingStyle: "path" | "virtual_hosted" } {
  const regionValue = datasetSettings.region ?? sourceSettings.region ?? "us-east-1";
  if (typeof regionValue !== "string" || !/^[a-z0-9-]{1,64}$/.test(regionValue)) {
    throw badRequest("ES|QL S3 dataset [region] must be a valid AWS region name");
  }
  const region = regionValue;
  const endpointSetting = sourceSettings.endpoint;
  let endpoint: URL;
  if (endpointSetting === undefined) {
    endpoint = new URL(`https://s3.${region}.amazonaws.com${region.startsWith("cn-") ? ".cn" : ""}`);
  } else {
    if (typeof endpointSetting !== "string") throw badRequest("ES|QL S3 data source [endpoint] must be a URL string");
    try {
      endpoint = new URL(endpointSetting);
    } catch {
      throw badRequest("ES|QL S3 data source [endpoint] must be an absolute URL");
    }
    if (!["https:", "http:"].includes(endpoint.protocol) || endpoint.username || endpoint.password || endpoint.search || endpoint.hash) {
      throw badRequest("ES|QL S3 data source [endpoint] must be an absolute HTTP or HTTPS URL without credentials, query, or fragment");
    }
    const standardAwsEndpoint = endpoint.protocol === "https:" && isAwsS3Host(endpoint.hostname);
    const endpointPort = endpoint.port || (endpoint.protocol === "https:" ? "443" : "80");
    const allowedCustomEndpoint = allowedHosts.some((pattern) => hostPatternMatches(pattern, endpoint.hostname, endpointPort));
    if (!standardAwsEndpoint && !allowedCustomEndpoint) {
      throw new ApiError(403, "security_exception", `S3 endpoint host [${endpoint.host}] is not permitted by [esql.external.allowed_endpoint_hosts]`);
    }
    if (endpoint.protocol === "http:" && !allowedCustomEndpoint) {
      throw new ApiError(403, "security_exception", `HTTP S3 endpoint host [${endpoint.host}] must be listed in [esql.external.allowed_endpoint_hosts]`);
    }
  }
  const style = sourceSettings.addressing_style ?? "auto";
  if (style !== "auto" && style !== "path" && style !== "virtual_hosted") {
    throw badRequest("ES|QL S3 data source [addressing_style] must be [auto], [path], or [virtual_hosted]");
  }
  return { endpoint, region, addressingStyle: style === "virtual_hosted" ? "virtual_hosted" : "path" };
}

function resolveCredentials(settings: Record<string, unknown>): S3Credentials | undefined {
  const accessKey = settings.access_key;
  const secretKey = settings.secret_key;
  const sessionToken = settings.session_token;
  const auth = settings.auth ?? "auto";
  if (auth === "anonymous") {
    if (accessKey !== undefined || secretKey !== undefined || sessionToken !== undefined) {
      throw badRequest("ES|QL S3 anonymous authentication cannot include credential settings");
    }
    return undefined;
  }
  if (auth === "auto" && accessKey !== undefined && secretKey !== undefined) {
    return validateCredentials(accessKey, secretKey, sessionToken);
  }
  if (auth !== "static_credentials") {
    throw badRequest(`ES|QL S3 authentication mode [${String(auth)}] is not supported by this node`);
  }
  if (accessKey === undefined || secretKey === undefined) {
    throw badRequest("ES|QL S3 static credentials require [access_key] and [secret_key]");
  }
  return validateCredentials(accessKey, secretKey, sessionToken);
}

function validateCredentials(accessKey: unknown, secretKey: unknown, sessionToken: unknown): S3Credentials {
  if (typeof accessKey !== "string" || accessKey.length === 0 || typeof secretKey !== "string" || secretKey.length === 0) {
    throw badRequest("ES|QL S3 credentials must be non-empty strings");
  }
  if (sessionToken !== undefined && (typeof sessionToken !== "string" || sessionToken.length === 0)) {
    throw badRequest("ES|QL S3 [session_token] must be a non-empty string");
  }
  return { accessKey, secretKey, ...(sessionToken === undefined ? {} : { sessionToken }) };
}

function awsEncode(value: string): string {
  return encodeURIComponent(value).replace(/[!'()*]/g, (character) => `%${character.charCodeAt(0).toString(16).toUpperCase()}`);
}

function canonicalPathname(url: URL): string {
  return url.pathname.split("/").map((segment) => {
    let decoded = segment;
    try { decoded = decodeURIComponent(segment); } catch { /* URL validation handles malformed escapes */ }
    return awsEncode(decoded);
  }).join("/") || "/";
}

function canonicalQuery(url: URL): string {
  return [...url.searchParams.entries()]
    .map(([key, value]) => [awsEncode(key), awsEncode(value)] as const)
    .sort(([leftKey, leftValue], [rightKey, rightValue]) => leftKey.localeCompare(rightKey) || leftValue.localeCompare(rightValue))
    .map(([key, value]) => `${key}=${value}`)
    .join("&");
}

function sha256(value: string | Buffer): string {
  return createHash("sha256").update(value).digest("hex");
}

function hmac(key: Buffer | string, value: string): Buffer {
  return createHmac("sha256", key).update(value).digest();
}

function signHeaders(url: URL, region: string, credentials?: S3Credentials): Record<string, string> {
  const headers: Record<string, string> = {};
  if (!credentials) return headers;
  const now = new Date();
  const dateTime = now.toISOString().replace(/[:-]|\.\d{3}/g, "");
  const date = dateTime.slice(0, 8);
  const payloadHash = sha256("");
  headers["x-amz-content-sha256"] = payloadHash;
  headers["x-amz-date"] = dateTime;
  if (credentials.sessionToken) headers["x-amz-security-token"] = credentials.sessionToken;
  const headerEntries = [
    ["host", url.host],
    ...Object.entries(headers).map(([name, value]) => [name.toLowerCase(), value.trim().replace(/\s+/g, " ")]),
  ].sort(([left], [right]) => String(left).localeCompare(String(right)));
  const canonicalHeaders = headerEntries.map(([name, value]) => `${name}:${value}\n`).join("");
  const signedHeaders = headerEntries.map(([name]) => name).join(";");
  const canonicalRequest = ["GET", canonicalPathname(url), canonicalQuery(url), canonicalHeaders, signedHeaders, payloadHash].join("\n");
  const scope = `${date}/${region}/s3/aws4_request`;
  const stringToSign = ["AWS4-HMAC-SHA256", dateTime, scope, sha256(canonicalRequest)].join("\n");
  const dateKey = hmac(`AWS4${credentials.secretKey}`, date);
  const regionKey = hmac(dateKey, region);
  const serviceKey = hmac(regionKey, "s3");
  const signingKey = hmac(serviceKey, "aws4_request");
  const signature = createHmac("sha256", signingKey).update(stringToSign).digest("hex");
  headers.authorization = `AWS4-HMAC-SHA256 Credential=${credentials.accessKey}/${scope}, SignedHeaders=${signedHeaders}, Signature=${signature}`;
  return headers;
}

function buildS3Url(endpoint: URL, bucket: string, key: string | undefined, style: "path" | "virtual_hosted", query?: Record<string, string>): URL {
  const url = new URL(endpoint);
  const endpointPath = url.pathname.replace(/\/$/, "");
  if (style === "virtual_hosted") url.hostname = `${bucket}.${url.hostname}`;
  else url.pathname = `${endpointPath}/${awsEncode(bucket)}`;
  if (key !== undefined && key.length > 0) {
    const path = key.split("/").map(awsEncode).join("/");
    url.pathname = `${url.pathname.replace(/\/$/, "")}/${path}`;
  }
  for (const [name, value] of Object.entries(query ?? {})) url.searchParams.set(name, value);
  return url;
}

async function readResponseBytes(response: Response): Promise<Buffer> {
  const reader = response.body?.getReader();
  if (!reader) return Buffer.alloc(0);
  const chunks: Buffer[] = [];
  let size = 0;
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    const chunk = Buffer.from(value);
    size += chunk.length;
    if (size > MAX_OBJECT_BYTES) {
      await reader.cancel();
      throw errorResponse(`S3 object response exceeded the ${MAX_OBJECT_BYTES} byte limit`, 413);
    }
    chunks.push(chunk);
  }
  return Buffer.concat(chunks, size);
}

async function requestS3(
  url: URL,
  region: string,
  credentials: S3Credentials | undefined,
): Promise<Buffer> {
  let response: Response;
  try {
    response = await fetch(url, {
      method: "GET",
      headers: signHeaders(url, region, credentials),
      redirect: "manual",
      signal: AbortSignal.timeout(30_000),
    });
  } catch (error) {
    throw errorResponse(`S3 request to [${url.host}] failed: ${error instanceof Error ? error.message : String(error)}`);
  }
  if (response.status >= 300 && response.status < 400) {
    throw errorResponse(`S3 endpoint [${url.host}] returned a redirect, which is not followed`);
  }
  const bytes = await readResponseBytes(response);
  if (!response.ok) {
    const detail = bytes.toString("utf8").replace(/<[^>]+>/g, " ").replace(/\s+/g, " ").trim().slice(0, 300);
    throw errorResponse(`S3 request failed with HTTP ${response.status}${detail ? `: ${detail}` : ""}`, response.status === 404 ? 404 : 502);
  }
  return bytes;
}

function parseS3Location(resource: string): S3Location {
  const match = /^s3:\/\/([^/]+)(?:\/(.*))?$/i.exec(resource);
  if (!match || !match[1]) {
    throw badRequest(`ES|QL S3 dataset resource [${resource}] must be an s3://bucket/key URI`);
  }
  const bucket = match[1].toLowerCase();
  if (!/^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$/.test(bucket)
    || bucket.includes("*") || bucket.includes("?") || bucket.endsWith(".mrap") || bucket.endsWith("--x-s3")) {
    throw badRequest("ES|QL S3 dataset resource uses an unsupported bucket identifier");
  }
  let key = match[2] ?? "";
  try { key = decodeURIComponent(key); } catch { throw badRequest("ES|QL S3 dataset resource contains invalid URL escaping"); }
  return { bucket, key };
}

function splitResourceList(resource: string): string[] {
  const values: string[] = [];
  let depth = 0;
  let start = 0;
  for (let position = 0; position < resource.length; position += 1) {
    if (resource[position] === "{") depth += 1;
    else if (resource[position] === "}") depth = Math.max(0, depth - 1);
    else if (resource[position] === "," && depth === 0) {
      const item = resource.slice(start, position).trim();
      if (item) values.push(item);
      start = position + 1;
    }
  }
  const last = resource.slice(start).trim();
  if (last) values.push(last);
  if (values.length === 0) throw badRequest("ES|QL S3 dataset [resource] must include at least one object path");
  return values;
}

function globExpression(pattern: string): RegExp {
  let expression = "^";
  for (let position = 0; position < pattern.length; position += 1) {
    const character = pattern[position]!;
    if (character === "*") {
      if (pattern[position + 1] === "*") {
        position += 1;
        if (pattern[position + 1] === "/") {
          position += 1;
          expression += "(?:.*/)?";
        } else expression += ".*";
      } else expression += "[^/]*";
    } else if (character === "?") expression += "[^/]";
    else if (character === "[") {
      const end = pattern.indexOf("]", position + 1);
      if (end < 0 || pattern.slice(position + 1, end).includes("/")) throw badRequest(`ES|QL S3 resource pattern [${pattern}] has an invalid character class`);
      let group = pattern.slice(position + 1, end);
      if (group.startsWith("!") || group.startsWith("^")) group = `^${group.slice(1)}`;
      expression += `[${group.replaceAll("\\", "\\\\")}]`;
      position = end;
    } else if (character === "{") {
      const end = pattern.indexOf("}", position + 1);
      if (end < 0) throw badRequest(`ES|QL S3 resource pattern [${pattern}] has an unterminated brace group`);
      const content = pattern.slice(position + 1, end);
      const alternatives = content.split(",");
      if (alternatives.length > 1) {
        expression += `(?:${alternatives.map((alternative) => globExpression(alternative).source.slice(1, -1)).join("|")})`;
      } else {
        const range = /^(\d+)\.\.(\d+)$/.exec(content);
        if (!range) expression += escapeRegex(character) + escapeRegex(content) + escapeRegex("}");
        else {
          const first = Number(range[1]);
          const last = Number(range[2]);
          if (!Number.isSafeInteger(first) || !Number.isSafeInteger(last) || Math.abs(last - first) > 1023) {
            throw badRequest(`ES|QL S3 numeric resource range [${content}] exceeds 1024 values`);
          }
          const width = Math.max(range[1]!.length, range[2]!.length);
          const padded = range[1]!.length > 1 && range[1]!.startsWith("0") || range[2]!.length > 1 && range[2]!.startsWith("0");
          const alternatives = Array.from({ length: Math.abs(last - first) + 1 }, (_, offset) => String(first + Math.sign(last - first || 1) * offset))
            .map((number) => padded ? number.padStart(width, "0") : number);
          expression += `(?:${alternatives.map(escapeRegex).join("|")})`;
        }
      }
      position = end;
    } else expression += escapeRegex(character);
  }
  expression += "$";
  return new RegExp(expression);
}

function escapeRegex(value: string): string {
  return value.replace(/[|\\{}()[\]^$+?.]/g, "\\$&");
}

function resourceListingPrefix(keyPattern: string): string {
  const wildcardPosition = /[*?[{]/.exec(keyPattern)?.index;
  if (wildcardPosition === undefined) return keyPattern;
  const slash = keyPattern.lastIndexOf("/", wildcardPosition);
  return slash < 0 ? "" : keyPattern.slice(0, slash + 1);
}

function isExcluded(key: string, listingPrefix: string, exclusions: string[]): boolean {
  const relative = key.startsWith(listingPrefix) ? key.slice(listingPrefix.length) : key;
  return exclusions.some((pattern) => {
    try { return globExpression(pattern).test(relative); } catch { return false; }
  });
}

function elements(document: XmlDocument | XmlElement, name: string): XmlElement[] {
  return Array.from(document.getElementsByTagName(name));
}

async function listObjects(
  endpoint: URL,
  region: string,
  credentials: S3Credentials | undefined,
  bucket: string,
  keyPattern: string,
  style: "path" | "virtual_hosted",
  exclusions: string[],
): Promise<ListedObject[]> {
  const listingPrefix = resourceListingPrefix(keyPattern);
  const matcher = globExpression(keyPattern);
  const objects: ListedObject[] = [];
  let continuationToken: string | undefined;
  let listed = 0;
  do {
    const query = { "list-type": "2", prefix: listingPrefix, ...(continuationToken ? { "continuation-token": continuationToken } : {}) };
    const bytes = await requestS3(buildS3Url(endpoint, bucket, undefined, style, query), region, credentials);
    let document: XmlDocument;
    try { document = new DOMParser().parseFromString(bytes.toString("utf8"), "application/xml"); }
    catch { throw errorResponse("S3 returned an invalid object listing response"); }
    const parseErrors = elements(document, "parsererror");
    if (parseErrors.length > 0) throw errorResponse("S3 returned an invalid object listing response");
    const errorCode = elements(document, "Code")[0]?.textContent?.trim();
    if (errorCode) throw errorResponse(`S3 object listing failed with [${errorCode}]`);
    const keys = elements(document, "Contents").map((entry) => ({
      key: elements(entry, "Key")[0]?.textContent ?? "",
      size: Number(elements(entry, "Size")[0]?.textContent ?? 0),
    }));
    listed += keys.length;
    if (listed > MAX_LISTED_OBJECTS) throw errorResponse(`S3 object listing exceeded the ${MAX_LISTED_OBJECTS} object limit`, 413);
    for (const object of keys) {
      if (matcher.test(object.key) && !isExcluded(object.key, listingPrefix, exclusions)) objects.push(object);
    }
    const truncated = elements(document, "IsTruncated")[0]?.textContent?.trim() === "true";
    continuationToken = truncated ? elements(document, "NextContinuationToken")[0]?.textContent ?? undefined : undefined;
    if (truncated && !continuationToken) throw errorResponse("S3 object listing omitted its continuation token");
  } while (continuationToken);
  return objects;
}

function objectFormat(key: string): string | undefined {
  const withoutCompression = key.replace(/\.(?:gz|zst|zstd)$/i, "");
  const extension = withoutCompression.split(".").at(-1)?.toLowerCase();
  if (["ndjson", "jsonl", "json"].includes(extension ?? "")) return "ndjson";
  if (extension === "csv") return "csv";
  if (extension === "tsv" || extension === "tab") return "tsv";
  if (extension === "parquet") return "parquet";
  return undefined;
}

function decompressObject(bytes: Buffer, key: string): Buffer {
  try {
    if (key.endsWith(".gz") || (bytes[0] === 0x1f && bytes[1] === 0x8b)) {
      return gunzipSync(bytes, { maxOutputLength: MAX_OBJECT_BYTES });
    }
    if (key.endsWith(".zst") || key.endsWith(".zstd") || bytes.subarray(0, 4).equals(Buffer.from([0x28, 0xb5, 0x2f, 0xfd]))) {
      return zstdDecompressSync(bytes, { maxOutputLength: MAX_OBJECT_BYTES });
    }
    return bytes;
  } catch (error) {
    if (error instanceof ApiError) throw error;
    throw errorResponse(`S3 object [${key}] could not be decompressed: ${error instanceof Error ? error.message : String(error)}`, 400);
  }
}

function flattenObject(value: Record<string, unknown>, prefix = "", target: Record<string, unknown> = {}): Record<string, unknown> {
  for (const [name, entry] of Object.entries(value)) {
    const field = prefix ? `${prefix}.${name}` : name;
    if (isRecord(entry)) flattenObject(entry, field, target);
    else target[field] = entry;
  }
  return target;
}

function parseNdjson(text: string, key: string): Array<Record<string, unknown>> {
  const rows: Array<Record<string, unknown>> = [];
  for (const [lineIndex, line] of text.split(/\r?\n/).entries()) {
    if (!line.trim()) continue;
    let value: unknown;
    try { value = JSON.parse(line) as unknown; }
    catch { throw errorResponse(`S3 object [${key}] contains invalid NDJSON on line ${lineIndex + 1}`, 400); }
    if (!isRecord(value)) throw errorResponse(`S3 object [${key}] NDJSON rows must be JSON objects`, 400);
    rows.push(flattenObject(value));
  }
  return rows;
}

function parseDelimited(text: string, delimiter: string, quote: string | undefined, key: string): string[][] {
  const rows: string[][] = [];
  let row: string[] = [];
  let field = "";
  let inQuote = false;
  for (let position = 0; position < text.length; position += 1) {
    const character = text[position]!;
    if (quote && character === quote) {
      if (inQuote && text[position + 1] === quote) {
        field += quote;
        position += 1;
      } else inQuote = !inQuote;
    } else if (!inQuote && character === delimiter) {
      row.push(field);
      field = "";
    } else if (!inQuote && (character === "\n" || character === "\r")) {
      if (character === "\r" && text[position + 1] === "\n") position += 1;
      row.push(field);
      field = "";
      if (row.some((value) => value.length > 0)) rows.push(row);
      row = [];
    } else field += character;
  }
  if (inQuote) throw errorResponse(`S3 object [${key}] has an unclosed quoted field`, 400);
  if (field.length > 0 || row.length > 0) {
    row.push(field);
    rows.push(row);
  }
  return rows;
}

function scalarType(value: unknown): string {
  if (typeof value === "bigint") return "long";
  if (value instanceof Date) return "date";
  if (typeof value === "boolean") return "boolean";
  if (typeof value === "number") return Number.isInteger(value) ? (Math.abs(value) <= 2_147_483_647 ? "integer" : "long") : "double";
  if (typeof value === "string" && value.length > 0 && Number.isFinite(Number(value))) {
    const number = Number(value);
    return Number.isInteger(number) ? (Math.abs(number) <= 2_147_483_647 ? "integer" : "long") : "double";
  }
  if (typeof value === "string" && /^(?:true|false)$/i.test(value)) return "boolean";
  if (typeof value === "string" && /^\d{4}-\d{2}-\d{2}(?:[T ]|$)/.test(value) && Number.isFinite(Date.parse(value))) return "date";
  return "keyword";
}

function mergeTypes(left: string | undefined, right: string): string {
  if (left === undefined || left === right) return right;
  if (["integer", "long", "double"].includes(left) && ["integer", "long", "double"].includes(right)) {
    return left === "double" || right === "double" ? "double" : left === "long" || right === "long" ? "long" : "integer";
  }
  return "keyword";
}

function inferColumns(rows: Array<Record<string, unknown>>): EsqlFederationColumn[] {
  const fieldTypes = new Map<string, string>();
  for (const row of rows) {
    for (const [name, value] of Object.entries(row)) {
      if (value === null || value === undefined) continue;
      fieldTypes.set(name, mergeTypes(fieldTypes.get(name), scalarType(Array.isArray(value) ? value[0] : value)));
    }
  }
  return [...fieldTypes].map(([name, type]) => ({ name, type }));
}

function convertDelimitedValue(value: string | undefined, type: string): unknown {
  if (value === undefined || value.length === 0) return null;
  if (type === "boolean") return value.toLowerCase() === "true";
  if (["integer", "long", "double"].includes(type)) return Number(value);
  return value;
}

function parseDelimitedRows(text: string, format: "csv" | "tsv", settings: Record<string, unknown>, key: string): Array<Record<string, unknown>> {
  const delimiterValue = settings.delimiter;
  const delimiter = typeof delimiterValue === "string" && delimiterValue.length === 1
    ? delimiterValue === "\\t" ? "\t" : delimiterValue
    : format === "tsv" ? "\t" : ",";
  const quoteValue = settings.quote;
  const quote = format === "tsv" && quoteValue === undefined
    ? undefined
    : quoteValue === "none" ? undefined
      : typeof quoteValue === "string" && quoteValue.length === 1 ? quoteValue : format === "csv" ? '"' : undefined;
  const data = parseDelimited(text, delimiter, quote, key);
  const header = data.shift();
  if (!header || header.some((name) => name.length === 0)) return [];
  const rows: Array<Record<string, unknown>> = [];
  for (const [rowIndex, values] of data.entries()) {
    if (values.length !== header.length) throw errorResponse(`S3 object [${key}] row ${rowIndex + 2} does not match its header width`, 400);
    const row: Record<string, unknown> = {};
    header.forEach((name, index) => { row[name] = values[index] ?? null; });
    rows.push(row);
  }
  const columns = inferColumns(rows);
  for (const row of rows) {
    for (const column of columns) row[column.name] = convertDelimitedValue(row[column.name] as string | undefined, column.type);
  }
  return rows;
}

function normalizeParquetValue(value: unknown): unknown {
  if (typeof value === "bigint") return value >= BigInt(Number.MIN_SAFE_INTEGER) && value <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(value) : value.toString();
  if (value instanceof Date) return value.toISOString();
  if (value instanceof Uint8Array) return Buffer.from(value).toString("base64");
  if (Array.isArray(value)) return value.map(normalizeParquetValue);
  if (isRecord(value)) return Object.fromEntries(Object.entries(value).map(([key, entry]) => [key, normalizeParquetValue(entry)]));
  return value;
}

async function parseParquetObject(bytes: Buffer, maxRows: number, key: string): Promise<Array<Record<string, unknown>>> {
  const file = {
    byteLength: bytes.byteLength,
    slice: (start: number, end = bytes.byteLength) => bytes.buffer.slice(bytes.byteOffset + start, bytes.byteOffset + end) as ArrayBuffer,
  };
  let rows: Array<Record<string, unknown>>;
  try {
    rows = await parquetReadObjects({ file, compressors: parquetCompressors, rowStart: 0, rowEnd: maxRows }) as Array<Record<string, unknown>>;
  } catch (error) {
    throw errorResponse(`S3 object [${key}] could not be read as Parquet: ${error instanceof Error ? error.message : String(error)}`, 400);
  }
  return rows.map((row) => flattenObject(normalizeParquetValue(row) as Record<string, unknown>));
}

function parseTextObject(text: string, format: string, settings: Record<string, unknown>, key: string): Array<Record<string, unknown>> {
  if (format === "ndjson") return parseNdjson(text, key);
  if (format === "csv" || format === "tsv") return parseDelimitedRows(text, format, settings, key);
  throw badRequest(`ES|QL S3 dataset format [${format}] is not supported`);
}

function inferFormat(datasetSettings: Record<string, unknown>, objects: ListedObject[]): string {
  const configured = datasetSettings.format;
  if (configured !== undefined && typeof configured !== "string") throw badRequest("ES|QL dataset [format] must be a string");
  if (configured && configured !== "auto") {
    if (!["ndjson", "csv", "tsv", "parquet"].includes(configured)) throw badRequest(`ES|QL dataset format [${configured}] is not supported`);
    return configured;
  }
  const formats = new Set(objects.map((object) => objectFormat(object.key)).filter((format): format is string => format !== undefined));
  if (formats.size !== 1) throw badRequest("ES|QL dataset [format] must be set when its resource does not identify exactly one file format");
  return [...formats][0]!;
}

export async function readEsqlS3Dataset(
  datasetName: string,
  dataset: EsqlResourceDefinition,
  dataSource: EsqlResourceDefinition,
  allowedEndpointHosts: string[],
  maxRows: number,
): Promise<EsqlFederationTable> {
  if (dataSource.type !== "s3") throw badRequest(`ES|QL data source [${dataSource.name}] type [${String(dataSource.type)}] is not supported`);
  const sourceSettings = isRecord(dataSource.settings) ? dataSource.settings : {};
  const datasetSettings = isRecord(dataset.settings) ? dataset.settings : {};
  const credentials = resolveCredentials(sourceSettings);
  const { endpoint, region, addressingStyle } = resolveEndpoint(sourceSettings, datasetSettings, allowedEndpointHosts);
  if (addressingStyle === "virtual_hosted") {
    const endpointPort = endpoint.port || (endpoint.protocol === "https:" ? "443" : "80");
    const location = parseS3Location(String(dataset.resource ?? ""));
    const virtualHost = `${location.bucket}.${endpoint.hostname}`;
    if (!isAwsS3Host(endpoint.hostname) && !allowedEndpointHosts.some((pattern) => hostPatternMatches(pattern, virtualHost, endpointPort))) {
      throw new ApiError(403, "security_exception", `S3 virtual-host endpoint [${virtualHost}] is not permitted by [esql.external.allowed_endpoint_hosts]`);
    }
  }
  if (credentials && endpoint.protocol !== "https:" && !allowedEndpointHosts.some((pattern) => hostPatternMatches(
    pattern,
    endpoint.hostname,
    endpoint.port || "80",
  ))) {
    throw new ApiError(403, "security_exception", "S3 static credentials require HTTPS unless the HTTP endpoint is explicitly allowed");
  }
  const rawResource = dataset.resource;
  if (typeof rawResource !== "string" || rawResource.trim().length === 0) throw badRequest(`ES|QL dataset [${datasetName}] requires a valid S3 [resource]`);
  const resources = splitResourceList(rawResource);
  const exclusionsValue = datasetSettings.file_exclusions;
  if (exclusionsValue !== undefined && (!Array.isArray(exclusionsValue) || exclusionsValue.some((entry) => typeof entry !== "string"))) {
    throw badRequest("ES|QL dataset [file_exclusions] must be an array of patterns");
  }
  const exclusions = (exclusionsValue as string[] | undefined) ?? DEFAULT_FILE_EXCLUSIONS;
  const objectGroups: Array<{ location: S3Location; object: ListedObject }> = [];
  for (const resource of resources) {
    const location = parseS3Location(resource);
    const hasPattern = /[*?[{]/.test(location.key);
    const prefixResource = location.key.endsWith("/");
    if (!hasPattern && !prefixResource) objectGroups.push({ location, object: { key: location.key } });
    else {
      const objects = await listObjects(endpoint, region, credentials, location.bucket, location.key, addressingStyle, exclusions);
      for (const object of objects) objectGroups.push({ location, object });
    }
  }
  if (objectGroups.length === 0) throw errorResponse(`ES|QL dataset [${datasetName}] matched no S3 objects`, 404);
  const format = inferFormat(datasetSettings, objectGroups.map(({ object }) => object));
  const rows: Array<Record<string, unknown>> = [];
  for (const { location, object } of objectGroups) {
    if (rows.length >= maxRows) break;
    const bytes = await requestS3(buildS3Url(endpoint, location.bucket, object.key, addressingStyle), region, credentials);
    const decoded = decompressObject(bytes, object.key);
    const remainingRows = maxRows - rows.length;
    const fileRows = format === "parquet"
      ? await parseParquetObject(decoded, remainingRows, object.key)
      : parseTextObject(decoded.toString("utf8"), format, datasetSettings, object.key);
    rows.push(...fileRows.slice(0, remainingRows));
  }
  return { columns: inferColumns(rows), rows };
}
