import type { JsonNumberTokens } from "../json-number-tokens.js";
import type { DocumentSource } from "../types.js";
import { clone } from "./fields.js";

export function mergeObjects(target: DocumentSource, source: DocumentSource): DocumentSource {
  const result = clone(target);
  for (const [key, value] of Object.entries(source)) {
    const previous = result[key];
    if (
      previous !== null && typeof previous === "object" && !Array.isArray(previous) &&
      value !== null && typeof value === "object" && !Array.isArray(value)
    ) {
      result[key] = mergeObjects(previous as DocumentSource, value as DocumentSource);
    } else {
      result[key] = clone(value);
    }
  }
  return result;
}

export function mergeEnrichFields(existing: unknown, incoming: unknown): unknown {
  if (existing === null || existing === undefined) return clone(incoming);
  if (!existing || typeof existing !== "object" || Array.isArray(existing)
    || !incoming || typeof incoming !== "object" || Array.isArray(incoming)) return clone(existing);
  const result = clone(existing as DocumentSource);
  for (const [key, value] of Object.entries(incoming as DocumentSource)) {
    result[key] = key in result ? mergeEnrichFields(result[key], value) : clone(value);
  }
  return result;
}

export function mergeRecords(target: Record<string, unknown>, source: Record<string, unknown>): Record<string, unknown> {
  const result = clone(target);
  for (const [key, value] of Object.entries(source)) {
    const previous = result[key];
    if (
      previous !== null && typeof previous === "object" && !Array.isArray(previous) &&
      value !== null && typeof value === "object" && !Array.isArray(value)
    ) {
      result[key] = mergeRecords(previous as Record<string, unknown>, value as Record<string, unknown>);
    } else {
      result[key] = clone(value);
    }
  }
  return result;
}

export function mergeIngestJsonRoot(target: DocumentSource, incoming: Record<string, unknown>, recursive: boolean): DocumentSource {
  const result: DocumentSource = {};
  const set = (record: DocumentSource, key: string, value: unknown): void => {
    Object.defineProperty(record, key, { value, enumerable: true, configurable: true, writable: true });
  };
  for (const [key, value] of Object.entries(target)) set(result, key, value);
  for (const [key, value] of Object.entries(incoming)) {
    const previous = target[key];
    if (recursive && previous !== null && typeof previous === "object" && !Array.isArray(previous)
      && value !== null && typeof value === "object" && !Array.isArray(value)) {
      set(result, key, mergeIngestJsonRoot(previous as DocumentSource, value as Record<string, unknown>, true));
    } else {
      set(result, key, value);
    }
  }
  return result;
}

export function replaceIngestDocumentSource(source: DocumentSource, replacement: DocumentSource): void {
  const ingestMetadata = source._ingest;
  for (const key of Object.keys(source)) delete source[key];
  for (const [key, value] of Object.entries(replacement)) {
    Object.defineProperty(source, key, { value, enumerable: true, configurable: true, writable: true });
  }
  if (ingestMetadata !== undefined) source._ingest = ingestMetadata;
}

export function ingestJsonNumberTokensAtTarget(tokens: JsonNumberTokens | undefined, target: string): JsonNumberTokens | undefined {
  if (!tokens) return undefined;
  const prefixed: JsonNumberTokens = {};
  for (const [path, values] of Object.entries(tokens)) prefixed[path.length === 0 ? target : `${target}.${path}`] = [...values];
  return prefixed;
}
