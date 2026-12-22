import { badRequest } from "../core/errors.js";
import type { SearchRequest } from "../core/types.js";

export function queryBooleanParameter(url: URL, name: string, defaultValue: boolean): boolean {
  const value = url.searchParams.get(name);
  if (value === null) return defaultValue;
  if (value === "true") return true;
  if (value === "false") return false;
  throw badRequest(`[${name}] must be a boolean`);
}

export function splitSourceFieldParameters(values: string[]): string[] {
  return values.flatMap((value) => value.split(",")).map((value) => value.trim()).filter(Boolean);
}

export function normalizeDocumentSourceSelector(value: unknown): SearchRequest["_source"] {
  if (typeof value === "boolean" || typeof value === "string" || Array.isArray(value)) return value;
  if (value === null || typeof value !== "object") return undefined;
  const object = value as Record<string, unknown>;
  const fields = (entry: unknown): string[] => typeof entry === "string" ? [entry] : Array.isArray(entry) ? entry.map(String) : [];
  const includes = splitSourceFieldParameters(fields(object.includes ?? object.include));
  const excludes = splitSourceFieldParameters(fields(object.excludes ?? object.exclude));
  const excludeVectors = object.exclude_vectors;
  if (excludeVectors !== undefined && typeof excludeVectors !== "boolean") {
    throw badRequest("[_source.exclude_vectors] must be a boolean");
  }
  return {
    ...(includes.length === 0 ? {} : { includes }),
    ...(excludes.length === 0 ? {} : { excludes }),
    ...(excludeVectors === undefined ? {} : { exclude_vectors: excludeVectors }),
  };
}

export function sourceSelectorFromUrl(url: URL): SearchRequest["_source"] {
  const raw = url.searchParams.get("_source");
  const includes = splitSourceFieldParameters(url.searchParams.getAll("_source_includes"));
  const excludes = splitSourceFieldParameters(url.searchParams.getAll("_source_excludes"));
  const excludeVectors = url.searchParams.has("_source_exclude_vectors")
    ? queryBooleanParameter(url, "_source_exclude_vectors", true) : undefined;
  if (raw === "false") return false;
  const rawIncludes = raw !== null && raw !== "true" ? splitSourceFieldParameters([raw]) : [];
  if (includes.length > 0 || excludes.length > 0 || excludeVectors !== undefined) {
    return {
      ...(includes.length > 0 ? { includes } : rawIncludes.length > 0 ? { includes: rawIncludes } : {}),
      ...(excludes.length > 0 ? { excludes } : {}),
      ...(excludeVectors === undefined ? {} : { exclude_vectors: excludeVectors }),
    };
  }
  if (raw === "true") return true;
  return rawIncludes.length > 0 ? rawIncludes : undefined;
}
