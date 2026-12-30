import { badRequest } from "../errors.js";
import { ownValue, safePathSegments, setSafePathValue } from "../safe-path.js";
import type { DocumentSource } from "../types.js";
import { ingestDocumentIdentity } from "./ingest-documents.js";

export function clone<T>(value: T): T {
  return structuredClone(value);
}

export function getFieldValue(source: DocumentSource, path: string): unknown {
  if (path === "_index") return asAliasOptions(source._ingest)?.index;
  if (path === "_id") return ingestDocumentIdentity(source).id;
  if (path === "_routing") return ingestDocumentIdentity(source).routing;
  const segments = path.split(".");
  const read = (current: unknown, segmentIndex: number): unknown => {
    if (segmentIndex === segments.length) return current;
    if (Array.isArray(current)) {
      return current.flatMap((entry) => {
        const value = read(entry, segmentIndex);
        return value === undefined ? [] : [value];
      });
    }
    if (current === null || typeof current !== "object") return undefined;
    const object = current as Record<string, unknown>;
    const segment = segments[segmentIndex]!;
    return segment in object ? read(object[segment], segmentIndex + 1) : undefined;
  };
  return read(source, 0);
}

export function flattenValues(value: unknown): unknown[] {
  return Array.isArray(value) ? value.flatMap(flattenValues) : [value];
}

export function mappingAtPath(mappings: Record<string, unknown>, path: string): { mapping: Record<string, unknown> | undefined; multiField: boolean } {
  let current: Record<string, unknown> = mappings;
  let multiField = false;
  for (const segment of path.split(".")) {
    const properties = current.properties !== null && typeof current.properties === "object" && !Array.isArray(current.properties)
      ? current.properties as Record<string, unknown>
      : {};
    const fields = current.fields !== null && typeof current.fields === "object" && !Array.isArray(current.fields)
      ? current.fields as Record<string, unknown>
      : {};
    const isProperty = Object.hasOwn(properties, segment);
    const child = isProperty ? properties[segment] : ownValue(fields, segment);
    if (child === null || typeof child !== "object" || Array.isArray(child)) return { multiField, mapping: undefined };
    if (!isProperty) multiField = true;
    current = child as Record<string, unknown>;
  }
  return { mapping: current, multiField };
}

export function setFieldValue(source: DocumentSource, path: string, value: unknown): void {
  if (path === "_index") {
    const metadata = asAliasOptions(source._ingest) ?? {};
    metadata.index = value;
    source._ingest = metadata;
    return;
  }
  if (path === "_id" || path === "_routing") {
    const identity = ingestDocumentIdentity(source);
    const key = path === "_id" ? "id" : "routing";
    if (value === null || value === undefined) delete identity[key];
    else if (typeof value === "string" || typeof value === "number") identity[key] = String(value);
    else throw badRequest(`field [${path}] must be a string`);
    return;
  }
  setSafePathValue(source, path, value, {
    cloneValue: clone,
    emptyPathMessage: "processor field name must not be empty",
  });
}

export function removeFieldValue(source: DocumentSource, path: string): boolean {
  const segments = safePathSegments(path, { allowEmpty: true });
  if (segments.length === 0) return false;
  let current: DocumentSource = source;
  for (const segment of segments.slice(0, -1)) {
    const next = current[segment];
    if (next === null || typeof next !== "object" || Array.isArray(next)) return false;
    current = next as DocumentSource;
  }
  const leaf = segments.at(-1)!;
  if (!Object.hasOwn(current, leaf)) return false;
  delete current[leaf];
  return true;
}

export function getSetting(settings: Record<string, unknown>, name: string): unknown {
  if (settings[name] !== undefined) return settings[name];
  const segments = name.split(".");
  let value: unknown = settings[segments.shift() ?? ""];
  for (const segment of segments) {
    if (value === null || typeof value !== "object" || Array.isArray(value)) return undefined;
    value = (value as Record<string, unknown>)[segment];
  }
  return value;
}

export function objectRecord(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

export function asAliasOptions(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}
