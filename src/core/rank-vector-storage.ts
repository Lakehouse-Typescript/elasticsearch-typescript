import type { DocumentSource, StoredDocument, StoredRankVectorValues, StoreEvent } from "./types.js";
import { cloneJsonData } from "./clone-json.js";

type RankVectorValues = NonNullable<StoredDocument["rankVectorValues"]>;

function removePathValue(target: unknown, segments: string[]): void {
  if (Array.isArray(target)) {
    for (const entry of target) removePathValue(entry, segments);
    return;
  }
  if (target === null || typeof target !== "object" || segments.length === 0) return;
  const object = target as Record<string, unknown>;
  const [segment, ...remaining] = segments;
  if (!segment || !Object.hasOwn(object, segment)) return;
  if (remaining.length === 0) delete object[segment];
  else removePathValue(object[segment], remaining);
}

function setPathValue(target: unknown, segments: string[], value: unknown): void {
  if (Array.isArray(target)) {
    for (const entry of target) setPathValue(entry, segments, value);
    return;
  }
  if (target === null || typeof target !== "object" || segments.length === 0) return;
  const object = target as Record<string, unknown>;
  const [segment, ...remaining] = segments;
  if (!segment) return;
  if (remaining.length === 0) {
    Object.defineProperty(object, segment, {
      configurable: true,
      enumerable: true,
      value: structuredClone(value),
      writable: true,
    });
    return;
  }
  const current = object[segment];
  if (current === null || typeof current !== "object") {
    Object.defineProperty(object, segment, {
      configurable: true,
      enumerable: true,
      value: {},
      writable: true,
    });
  }
  setPathValue(object[segment], remaining, value);
}

export function sourceWithoutRankVectorValues(source: DocumentSource, values: RankVectorValues | undefined): DocumentSource {
  const result = cloneJsonData(source);
  for (const path of Object.keys(values ?? {})) removePathValue(result, path.split("."));
  return result;
}

export function cloneStoredDocument(document: StoredDocument): StoredDocument {
  return cloneJsonData(document);
}

export function cloneStoreEvent(event: StoreEvent): StoreEvent {
  return event.type === "put-document" ? cloneJsonData(event) : structuredClone(event);
}

export function storedDocumentForPersistence(document: StoredDocument): StoredDocument {
  const result = cloneStoredDocument(document);
  for (const path of Object.keys(result.rankVectorValues ?? {})) removePathValue(result.source, path.split("."));
  return result;
}

export function restoreStoredDocumentSource(document: StoredDocument): StoredDocument {
  const result = cloneStoredDocument(document);
  restoreRankVectorSource(result);
  return result;
}

function restoreRankVectorSource(result: StoredDocument): void {
  for (const [path, values] of Object.entries(result.rankVectorValues ?? {})) {
    const restoredValue = values === null ? null : values.vectors;
    setPathValue(result.source, path.split("."), restoredValue);
  }
}

export function isStoredRankVectorValuesMap(value: unknown): value is RankVectorValues {
  if (value === null || typeof value !== "object" || Array.isArray(value)) return false;
  return Object.entries(value).every(([path, rawValues]) => {
    if (!path || path.split(".").some((segment) => !segment || ["__proto__", "constructor", "prototype"].includes(segment))) {
      return false;
    }
    if (rawValues === null) return true;
    if (rawValues === null || typeof rawValues !== "object" || Array.isArray(rawValues)) return false;
    const values = rawValues as StoredRankVectorValues;
    if (!values || typeof values !== "object" || !["float", "bfloat16", "byte", "bit"].includes(values.elementType)
      || !Number.isSafeInteger(values.dimensions) || values.dimensions < 1 || values.dimensions > 4096
      || values.elementType === "bit" && values.dimensions % 8 !== 0
      || !Array.isArray(values.vectors) || values.vectors.length < 1 || values.vectors.length > 8192) {
      return false;
    }
    const vectorLength = values.elementType === "bit" ? values.dimensions / 8 : values.dimensions;
    return values.vectors.every((vector) => Array.isArray(vector) && vector.length === vectorLength
      && vector.every((entry) => typeof entry === "number" && Number.isFinite(entry)
        && ((values.elementType !== "byte" && values.elementType !== "bit")
          || Number.isInteger(entry) && entry >= -128 && entry <= 127)));
  });
}

export function storeEventForPersistence(event: StoreEvent): StoreEvent {
  const result = cloneStoreEvent(event);
  if (result.type === "put-document") {
    for (const path of Object.keys(result.document.rankVectorValues ?? {})) removePathValue(result.document.source, path.split("."));
  }
  return result;
}

export function serializeStoreEvent(event: StoreEvent): string {
  if (event.type === "put-document" && event.document.rankVectorValues === undefined) {
    return JSON.stringify(event);
  }
  return JSON.stringify(storeEventForPersistence(event));
}

/** Only for freshly parsed, unshared events. Validate the stored bytes before calling this. */
export function restoreParsedStoreEvent(event: StoreEvent): StoreEvent {
  if (event.type === "put-document" && event.document.rankVectorValues !== undefined) {
    restoreRankVectorSource(event.document);
  }
  return event;
}

export function restoreStoreEvent(event: StoreEvent): StoreEvent {
  return restoreParsedStoreEvent(cloneStoreEvent(event));
}
