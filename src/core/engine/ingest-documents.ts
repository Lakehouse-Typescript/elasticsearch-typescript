import { ApiError } from "../errors.js";
import type { DocumentSource } from "../types.js";

export interface IngestPipelineExecution {
  source: DocumentSource;
  index?: string;
  id?: string;
  routing?: string;
  rerouted: boolean;
  dropped: boolean;
}

export const droppedIngestDocumentKey = Symbol("droppedIngestDocument");
export const terminatedIngestDocumentKey = Symbol("terminatedIngestDocument");
export const ingestDocumentIdentityKey = Symbol("ingestDocumentIdentity");

export type IngestDocumentIdentity = { id?: string; routing?: string };

export function ingestDocumentIdentity(source: DocumentSource): IngestDocumentIdentity {
  const document = source as DocumentSource & { [ingestDocumentIdentityKey]?: IngestDocumentIdentity };
  if (!document[ingestDocumentIdentityKey]) {
    Object.defineProperty(document, ingestDocumentIdentityKey, { configurable: true, value: {} });
  }
  return document[ingestDocumentIdentityKey]!;
}

export function markIngestDocumentDropped(source: DocumentSource): void {
  Object.defineProperty(source, droppedIngestDocumentKey, { configurable: true, value: true });
}

export function ingestDocumentWasDropped(source: DocumentSource): boolean {
  return (source as Record<PropertyKey, unknown>)[droppedIngestDocumentKey] === true;
}

export function markIngestDocumentTerminated(source: DocumentSource): void {
  Object.defineProperty(source, terminatedIngestDocumentKey, { configurable: true, value: true });
}

export function ingestDocumentWasTerminated(source: DocumentSource): boolean {
  return (source as Record<PropertyKey, unknown>)[terminatedIngestDocumentKey] === true;
}

export function ingestJavaTypeName(value: unknown): string {
  if (typeof value === "string") return "java.lang.String";
  if (typeof value === "boolean") return "java.lang.Boolean";
  if (typeof value === "number") {
    if (Number.isInteger(value) && value >= -2_147_483_648 && value <= 2_147_483_647) return "java.lang.Integer";
    if (Number.isSafeInteger(value)) return "java.lang.Long";
    return "java.lang.Double";
  }
  if (Array.isArray(value)) return "java.util.ArrayList";
  if (value !== null && typeof value === "object") return "java.util.LinkedHashMap";
  return "null";
}

export function parseIngestByteSize(value: string, field: string): number {
  const fail = (): never => {
    throw new ApiError(400, "ingest_processor_exception", `field [${field}] value [${value}] could not be parsed as a size in bytes`);
  };
  const normalized = value.trim();
  if (["0", "0b", "1b", "-1", "-1b"].includes(normalized.toLowerCase())) {
    return normalized.startsWith("-") ? -1 : normalized.startsWith("1") ? 1 : 0;
  }
  const match = /^([+-]?)(\d*)(?:\.(\d*))?(?:[eE]([+-]?\d+))?\s*(pb|p|tb|t|gb|g|mb|m|kb|k|b)$/iu.exec(normalized);
  if (!match || (match[2]!.length === 0 && (match[3] ?? "").length === 0)) return fail();
  const [, sign, whole, fraction = "", exponentText, suffixValue] = match;
  const suffix = suffixValue!.toLowerCase();
  const multiplier = suffix.startsWith("p") ? 1n << 50n
    : suffix.startsWith("t") ? 1n << 40n
      : suffix.startsWith("g") ? 1n << 30n
        : suffix.startsWith("m") ? 1n << 20n
          : suffix.startsWith("k") ? 1n << 10n
            : 1n;
  const exponent = exponentText === undefined ? 0 : Number(exponentText);
  if (!Number.isSafeInteger(exponent) || Math.abs(exponent) > 100) return fail();
  if (suffix === "b") {
    if (fraction.length > 0 || exponent !== 0) return fail();
    let bytes: bigint;
    try { bytes = BigInt(`${sign}${whole}`); } catch { return fail(); }
    if (bytes < -1n || bytes > (1n << 63n) - 1n) return fail();
    return Number(bytes);
  }
  let scale = fraction.length - exponent;
  if (scale > 2) return fail();
  let amount: bigint;
  try { amount = BigInt(`${whole || "0"}${fraction}`); } catch { return fail(); }
  if (sign === "-" && amount !== 0n) return fail();
  if (scale < 0) {
    amount *= 10n ** BigInt(-scale);
    scale = 0;
  }
  let byteCount = amount * multiplier;
  if (scale > 0) {
    const denominator = 10n ** BigInt(scale);
    byteCount = (byteCount + denominator - 1n) / denominator;
  }
  if (byteCount > (1n << 63n) - 1n) return fail();
  return Number(byteCount);
}
