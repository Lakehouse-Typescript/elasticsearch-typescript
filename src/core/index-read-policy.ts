import { badRequest } from "./errors.js";
import { createInvertedIndex, indexDocument } from "./inverted-index.js";
import { matchesStoredQuery } from "./query.js";
import type { DocumentSource, IndexMetadata, IndexState, StoredDocument } from "./types.js";

export interface FieldGrant {
  grant: string[];
  except: string[];
}

export interface IndexReadPolicy {
  documentFilters: unknown[][];
  fieldGrants: FieldGrant[][];
}

export function matchesFieldPattern(pattern: string, value: string): boolean {
  let p = 0;
  let v = 0;
  let star = -1;
  let retry = 0;
  while (v < value.length) {
    if (p < pattern.length && (pattern[p] === "?" || pattern[p] === value[v])) {
      p += 1;
      v += 1;
    } else if (pattern[p] === "*") {
      star = p++;
      retry = v;
    } else if (star >= 0) {
      p = star + 1;
      v = ++retry;
    } else return false;
  }
  while (pattern[p] === "*") p += 1;
  return p === pattern.length;
}

export function parseFieldGrant(value: Record<string, unknown> | undefined): FieldGrant | undefined {
  if (value === undefined) return undefined;
  if (Object.keys(value).some((key) => key !== "grant" && key !== "except")) throw badRequest("Invalid field security");
  const grant = value.grant ?? ["*"];
  const except = value.except ?? [];
  if (!Array.isArray(grant) || !grant.every((field) => typeof field === "string" && field.length > 0)
    || !Array.isArray(except) || !except.every((field) => typeof field === "string" && field.length > 0)) {
    throw badRequest("Field security requires arrays of field patterns");
  }
  return { grant, except };
}

function fieldAllowed(path: string, groups: FieldGrant[][]): boolean {
  const parts = path.split(".");
  const ancestors = parts.map((_, index) => parts.slice(0, index + 1).join("."));
  return groups.every((group) => group.some(({ grant, except }) =>
    grant.some((pattern) => matchesFieldPattern(pattern, path))
    && !except.some((pattern) => ancestors.some((ancestor) => matchesFieldPattern(pattern, ancestor)))));
}

export function projectDocumentSource(source: DocumentSource, groups: FieldGrant[][]): DocumentSource {
  if (groups.length === 0) return source;
  const project = (value: unknown, path: string): unknown => {
    if (Array.isArray(value)) {
      const entries = value.map((entry) => project(entry, path)).filter((entry) => entry !== undefined);
      return entries.length || fieldAllowed(path, groups) ? entries : undefined;
    }
    if (value !== null && typeof value === "object") {
      const entries = Object.entries(value).flatMap(([key, entry]) => {
        const projected = project(entry, path ? `${path}.${key}` : key);
        return projected === undefined ? [] : [[key, projected] as const];
      });
      return entries.length || fieldAllowed(path, groups) ? Object.fromEntries(entries) : undefined;
    }
    return fieldAllowed(path, groups) ? value : undefined;
  };
  return project(source, "") as DocumentSource | undefined ?? {};
}

export function projectMappings(mappings: Record<string, unknown>, policy: IndexReadPolicy | undefined): Record<string, unknown> {
  if (!policy?.fieldGrants.length) return mappings;
  const groups = policy.fieldGrants;
  const projectFields = (value: unknown, prefix: string): Record<string, unknown> => {
    if (!value || typeof value !== "object" || Array.isArray(value)) return {};
    return Object.fromEntries(Object.entries(value).flatMap(([name, raw]) => {
      if (!raw || typeof raw !== "object" || Array.isArray(raw)) return [];
      const field = raw as Record<string, unknown>;
      const path = prefix ? `${prefix}.${name}` : name;
      const properties = projectFields(field.properties, path);
      const fields = projectFields(field.fields, path);
      const allowed = fieldAllowed(path, groups);
      if (!allowed && !Object.keys(properties).length && !Object.keys(fields).length) return [];
      const projected: Record<string, unknown> = allowed ? { ...field } : typeof field.type === "string" ? { type: field.type } : {};
      delete projected.properties;
      delete projected.fields;
      delete projected.copy_to;
      if (Object.keys(properties).length) projected.properties = properties;
      if (Object.keys(fields).length) projected.fields = fields;
      return [[name, projected]];
    }));
  };
  return { properties: projectFields(mappings.properties, ""), runtime: projectFields(mappings.runtime, "") };
}

export function applyDocumentReadPolicy(
  document: StoredDocument,
  metadata: IndexMetadata,
  policy: IndexReadPolicy | undefined,
): StoredDocument | undefined {
  if (!policy) return document;
  if (!policy.documentFilters.every((group) => group.some((query) =>
    matchesStoredQuery(document, query, [document], metadata.mappings, {
      mappings: metadata.mappings, settings: metadata.settings, indexName: metadata.name, indexAliases: Object.keys(metadata.aliases ?? {}),
    })))) return undefined;
  return policy.fieldGrants.length ? { ...document, source: projectDocumentSource(document.source, policy.fieldGrants) } : document;
}

export function applyIndexReadPolicy(state: IndexState, policy: IndexReadPolicy | undefined): IndexState {
  if (!policy || policy.documentFilters.length === 0 && policy.fieldGrants.length === 0) return state;
  return {
    metadata: state.metadata,
    shards: state.shards.map((shard) => {
      const documents = new Map<string, StoredDocument>();
      const invertedIndex = createInvertedIndex();
      for (const document of shard.documents.values()) {
        const projected = applyDocumentReadPolicy(document, state.metadata, policy);
        if (!projected) continue;
        documents.set(document.id, projected);
        indexDocument(invertedIndex, projected.id, projected.source, state.metadata.mappings, state.metadata.settings, projected.seqNo);
      }
      return { ...shard, documents, invertedIndex };
    }),
  };
}
