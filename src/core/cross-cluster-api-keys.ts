import { badRequest } from "./errors.js";
import type { SecurityCrossClusterAccess, SecurityRoleDefinition } from "./types.js";

function asRecord(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function normalizeNames(value: unknown, field: string): string[] {
  const names = typeof value === "string" ? [value]
    : Array.isArray(value) && value.every((name) => typeof name === "string") ? value as string[] : undefined;
  if (!names || names.length === 0 || names.some((name) => !name || name.trim() !== name)) {
    throw badRequest(`cross-cluster access [${field}] must contain one or more index names`);
  }
  return [...new Set(names)];
}

export function normalizeSecurityCrossClusterAccess(value: unknown): SecurityCrossClusterAccess {
  const input = asRecord(value);
  if (!input || Object.keys(input).some((field) => field !== "search" && field !== "replication")) {
    throw badRequest("cross-cluster API key [access] supports only [search] and [replication]");
  }
  if (input.search === undefined && input.replication === undefined) {
    throw badRequest("cross-cluster API key [access] requires [search] or [replication] permissions");
  }
  const search = input.search === undefined ? undefined : input.search;
  const replication = input.replication === undefined ? undefined : input.replication;
  if ((search !== undefined && !Array.isArray(search)) || (replication !== undefined && !Array.isArray(replication))) {
    throw badRequest("cross-cluster API key [search] and [replication] access must be arrays");
  }
  const normalizedSearch = (search as unknown[] | undefined)?.map((rawEntry, index) => {
    const entry = asRecord(rawEntry);
    if (!entry || Object.keys(entry).some((field) => !["names", "allow_restricted_indices", "field_security", "query"].includes(field))) {
      throw badRequest(`cross-cluster search access entry [${index}] contains unsupported fields`);
    }
    if (entry.allow_restricted_indices !== undefined && typeof entry.allow_restricted_indices !== "boolean") {
      throw badRequest(`cross-cluster search access entry [${index}] [allow_restricted_indices] must be a boolean`);
    }
    const fieldSecurity = entry.field_security === undefined ? undefined : asRecord(entry.field_security);
    if (entry.field_security !== undefined && !fieldSecurity) {
      throw badRequest(`cross-cluster search access entry [${index}] [field_security] must be an object`);
    }
    if (entry.query !== undefined && !asRecord(entry.query)) {
      throw badRequest(`cross-cluster search access entry [${index}] [query] must be an object`);
    }
    return {
      names: normalizeNames(entry.names, `search.${index}.names`),
      ...(entry.allow_restricted_indices === undefined ? {} : { allow_restricted_indices: entry.allow_restricted_indices }),
      ...(fieldSecurity === undefined ? {} : { field_security: structuredClone(fieldSecurity) }),
      ...(entry.query === undefined ? {} : { query: structuredClone(entry.query) }),
    };
  });
  const normalizedReplication = (replication as unknown[] | undefined)?.map((rawEntry, index) => {
    const entry = asRecord(rawEntry);
    if (!entry || Object.keys(entry).some((field) => field !== "names" && field !== "allow_restricted_indices")) {
      throw badRequest(`cross-cluster replication access entry [${index}] contains unsupported fields`);
    }
    if (entry.allow_restricted_indices !== undefined && typeof entry.allow_restricted_indices !== "boolean") {
      throw badRequest(`cross-cluster replication access entry [${index}] [allow_restricted_indices] must be a boolean`);
    }
    return {
      names: normalizeNames(entry.names, `replication.${index}.names`),
      ...(entry.allow_restricted_indices === undefined ? {} : { allow_restricted_indices: entry.allow_restricted_indices }),
    };
  });
  if ((!normalizedSearch || normalizedSearch.length === 0) && (!normalizedReplication || normalizedReplication.length === 0)) {
    throw badRequest("cross-cluster API key [access] requires at least one search or replication permission entry");
  }
  return {
    ...(normalizedSearch === undefined ? {} : { search: normalizedSearch }),
    ...(normalizedReplication === undefined ? {} : { replication: normalizedReplication }),
  };
}

export function crossClusterRoleDescriptors(access: SecurityCrossClusterAccess): Record<string, SecurityRoleDefinition> {
  const remoteIndices = [
    ...(access.search ?? []).map((entry) => ({
      clusters: ["*"],
      names: entry.names,
      privileges: ["read", "read_cross_cluster"],
      allow_restricted_indices: entry.allow_restricted_indices ?? false,
      ...(entry.field_security === undefined ? {} : { field_security: structuredClone(entry.field_security) }),
      ...(entry.query === undefined ? {} : { query: structuredClone(entry.query) }),
    })),
    ...(access.replication ?? []).map((entry) => ({
      clusters: ["*"],
      names: entry.names,
      privileges: ["cross_cluster_replication"],
      allow_restricted_indices: entry.allow_restricted_indices ?? false,
    })),
  ];
  return {
    cross_cluster: {
      cluster: [],
      indices: [],
      remote_indices: remoteIndices,
    },
  };
}
