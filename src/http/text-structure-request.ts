import { badRequest } from "../core/errors.js";
import type { TextStructureOptions, TextStructureFormat } from "../core/text-structure.js";
import { asObject } from "./json-object.js";
import { queryBooleanParameter } from "./request-parameters.js";

export function textStructureOptions(url: URL): TextStructureOptions {
  const parameters = url.searchParams;
  const columnNames = parameters.getAll("column_names")
    .flatMap((value) => value.split(",").map((name) => name.trim()).filter(Boolean));
  const format = parameters.get("format");
  const compatibility = parameters.get("ecs_compatibility") ?? "disabled";
  return {
    // The structure analyzer validates these values against its supported formats.
    ...(format === null ? {} : { format: format as TextStructureFormat }),
    ...(parameters.has("delimiter") ? { delimiter: parameters.get("delimiter")! } : {}),
    ...(parameters.has("quote") ? { quote: parameters.get("quote")! } : {}),
    ...(columnNames.length > 0 ? { columnNames } : {}),
    ...(parameters.has("has_header_row") ? { hasHeaderRow: queryBooleanParameter(url, "has_header_row", false) } : {}),
    ...(parameters.has("should_trim_fields") ? { shouldTrimFields: queryBooleanParameter(url, "should_trim_fields", false) } : {}),
    shouldParseRecursively: queryBooleanParameter(url, "should_parse_recursively", false),
    ecsCompatibility: compatibility as TextStructureOptions["ecsCompatibility"] & string,
    ...(parameters.has("grok_pattern") ? { grokPattern: parameters.get("grok_pattern")! } : {}),
    ...(parameters.has("timestamp_field") ? { timestampField: parameters.get("timestamp_field")! } : {}),
    ...(parameters.has("timestamp_format") ? { timestampFormat: parameters.get("timestamp_format")! } : {}),
    explain: queryBooleanParameter(url, "explain", false),
  };
}

export function textStructureSampleLimit(url: URL, name: string, defaultValue: number): number {
  const raw = url.searchParams.get(name);
  if (raw === null) return defaultValue;
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < 2) {
    throw badRequest(`[${name}] must be an integer greater than or equal to 2`);
  }
  return value;
}

export function textStructureDuration(url: URL): void {
  const raw = url.searchParams.get("timeout");
  if (raw === null || raw === "0" || raw === "-1") return;
  if (!/^\d+(?:\.\d+)?(?:nanos|micros|ms|s|m|h|d)$/.test(raw)) {
    throw badRequest("[timeout] must be a valid duration");
  }
}

export function textStructureSourceValue(source: unknown, path: string): unknown {
  const root = asObject(source);
  if (root && Object.hasOwn(root, path)) return root[path];
  let value: unknown = root;
  for (const segment of path.split(".")) {
    const record = asObject(value);
    if (!record) return undefined;
    value = record[segment];
  }
  return value;
}

export function decodeTextStructureBody(bytes: Buffer, requestedCharset?: string): {
  text: string;
  charset: string;
  hasByteOrderMarker: boolean;
} {
  const hasPrefix = (prefix: number[]): boolean => prefix.every((value, index) => bytes[index] === value);
  const bom = hasPrefix([0xef, 0xbb, 0xbf]) ? { charset: "UTF-8", length: 3 }
    : hasPrefix([0xfe, 0xff]) ? { charset: "UTF-16BE", length: 2 }
      : hasPrefix([0xff, 0xfe]) ? { charset: "UTF-16LE", length: 2 } : undefined;
  const sample = bytes.subarray(0, Math.min(bytes.length, 64));
  const zeroEven = sample.filter((value, index) => index % 2 === 0 && value === 0).length;
  const zeroOdd = sample.filter((value, index) => index % 2 === 1 && value === 0).length;
  const guessedCharset = zeroEven > 0 || zeroOdd > 0
    ? zeroEven > zeroOdd ? "UTF-16BE" : "UTF-16LE" : "UTF-8";
  const charset = requestedCharset ?? bom?.charset ?? guessedCharset;
  const decoderCharset = /^(?:utf-?8)$/i.test(charset) ? "UTF-8"
    : /^(?:utf-?16le)$/i.test(charset) ? "UTF-16LE"
      : /^(?:utf-?16be)$/i.test(charset) ? "UTF-16BE" : charset;
  try {
    return {
      text: new TextDecoder(decoderCharset).decode(bytes.subarray(bom?.length ?? 0)),
      charset: decoderCharset,
      hasByteOrderMarker: bom !== undefined,
    };
  } catch {
    throw badRequest(`[charset] [${charset}] is not supported`);
  }
}
