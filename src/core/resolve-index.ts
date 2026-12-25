import { ApiError, badRequest, notFound } from "./errors.js";
import { resolveDateMathIndexExpression } from "./index-date-math.js";
import type { ElasticsearchEngine } from "./engine.js";
import type { DataStreamMetadata, IndexMetadata } from "./types.js";

export const INDEX_MODES = [
  "standard",
  "time_series",
  "logsdb",
  "lookup",
  "columnar",
  "logsdb_columnar",
  "vectordb_document",
  "vectordb_columnar",
] as const;

export type IndexModeName = (typeof INDEX_MODES)[number];

export interface ResolvedIndexEntry {
  name: string;
  aliases?: string[];
  attributes: string[];
  data_stream?: string;
  mode?: IndexModeName;
}

export interface ResolvedAliasEntry {
  name: string;
  indices: string[];
}

export interface ResolvedDataStreamEntry {
  name: string;
  backing_indices: string[];
  timestamp_field: string;
}

export interface ResolveIndexResponse {
  indices: ResolvedIndexEntry[];
  aliases: ResolvedAliasEntry[];
  data_streams: ResolvedDataStreamEntry[];
}

export interface ResolveIndexOptions {
  allowNoIndices?: boolean;
  ignoreUnavailable?: boolean;
  expandOpen?: boolean;
  expandClosed?: boolean;
  expandHidden?: boolean;
  modes?: IndexModeName[];
  preserveAliases?: boolean;
  preserveDataStreams?: boolean;
  forbidClosed?: boolean;
}

type ResolutionResource =
  | { kind: "index"; name: string; hidden: boolean; indices: string[] }
  | { kind: "alias"; name: string; hidden: boolean; indices: string[] }
  | { kind: "data_stream"; name: string; hidden: boolean; indices: string[]; stream: DataStreamMetadata }
  | { kind: "failure_store"; name: string; hidden: boolean; indices: string[]; stream: DataStreamMetadata };

function globMatcher(pattern: string): (value: string) => boolean {
  if (!hasWildcard(pattern)) return (value) => value === pattern;
  const expression = pattern === "_all" ? "*" : pattern;
  const escaped = expression.replace(/[.+^${}()|[\]\\]/gu, "\\$&").replaceAll("*", ".*").replaceAll("?", ".");
  const regex = new RegExp(`^${escaped}$`, "u");
  return (value) => regex.test(value);
}

function hasWildcard(pattern: string): boolean {
  return pattern === "_all" || pattern.includes("*") || pattern.includes("?");
}

function setting(metadata: IndexMetadata, name: string): unknown {
  const settings = metadata.settings;
  if (settings[`index.${name}`] !== undefined) return settings[`index.${name}`];
  const nested = settings.index;
  return typeof nested === "object" && nested !== null
    ? (nested as Record<string, unknown>)[name]
    : undefined;
}

function isEnabled(value: unknown): boolean {
  return value === true || value === "true";
}

function indexMode(metadata: IndexMetadata): IndexModeName {
  const value = setting(metadata, "mode");
  if (typeof value === "string" && (INDEX_MODES as readonly string[]).includes(value)) {
    return value as IndexModeName;
  }
  return "standard";
}

function streamAliasHidden(value: unknown): boolean {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    && isEnabled((value as Record<string, unknown>).is_hidden);
}

function indexAliasHidden(value: unknown): boolean {
  return streamAliasHidden(value);
}

function resourceIndexNames(resource: ResolutionResource, indices: Map<string, IndexMetadata>): string[] {
  return resource.indices.filter((name) => indices.has(name));
}

function resourceMatchesWildcardState(
  resource: ResolutionResource,
  names: string[],
  indices: Map<string, IndexMetadata>,
  wildcardExpression: string,
  preserveAbstraction: boolean,
  options: Pick<Required<ResolveIndexOptions>, "expandOpen" | "expandClosed" | "expandHidden">,
): boolean {
  if (resource.hidden && !options.expandHidden
    && !(wildcardExpression.startsWith(".") && resource.name.startsWith("."))) return false;
  if (resource.kind !== "index" && preserveAbstraction) return true;
  return names.some((name) => {
    const metadata = indices.get(name);
    if (!metadata) return false;
    return metadata.state === "open" ? options.expandOpen : options.expandClosed;
  });
}

function unavailable(pattern: string): never {
  throw notFound("index_not_found_exception", `no such index [${pattern}]`);
}

function selectLocalIndexResources(
  engine: ElasticsearchEngine,
  expressions: string[],
  options: ResolveIndexOptions = {},
  preserveWildcardResources = false,
) {
  const allowNoIndices = options.allowNoIndices ?? true;
  const ignoreUnavailable = options.ignoreUnavailable ?? false;
  const resolveOptions = {
    expandOpen: options.expandOpen ?? true,
    expandClosed: options.expandClosed ?? false,
    expandHidden: options.expandHidden ?? false,
  };
  const preserveAliases = options.preserveAliases ?? true;
  const preserveDataStreams = options.preserveDataStreams ?? true;
  const modeFilter = new Set(options.modes ?? []);
  const allIndices = engine.viewIndices();
  const indexLookup = new Map(allIndices.map((metadata) => [metadata.name, metadata]));
  const streams = engine.getDataStreams();
  const streamByBackingIndex = new Map<string, DataStreamMetadata>();
  const streamByFailureIndex = new Map<string, DataStreamMetadata>();
  for (const stream of streams) {
    for (const indexName of stream.indices) streamByBackingIndex.set(indexName, stream);
    for (const indexName of stream.failureStore?.indices ?? []) streamByFailureIndex.set(indexName, stream);
  }

  const resources = new Map<string, ResolutionResource>();
  for (const metadata of allIndices) {
    const parentStream = streamByBackingIndex.get(metadata.name);
    resources.set(metadata.name, {
      kind: "index",
      name: metadata.name,
      hidden: isEnabled(setting(metadata, "hidden")) || (parentStream?.hidden ?? false),
      indices: [metadata.name],
    });
  }

  const aliasIndices = new Map<string, Set<string>>();
  const aliasHidden = new Map<string, boolean>();
  const addAlias = (name: string, targets: string[], hidden: boolean): void => {
    const existing = aliasIndices.get(name) ?? new Set<string>();
    for (const target of targets) existing.add(target);
    aliasIndices.set(name, existing);
    aliasHidden.set(name, (aliasHidden.get(name) ?? false) || hidden);
  };
  for (const metadata of allIndices) {
    for (const [alias, rawOptions] of Object.entries(metadata.aliases)) {
      addAlias(alias, [metadata.name], indexAliasHidden(rawOptions));
    }
  }
  for (const stream of streams) {
    for (const [alias, rawOptions] of Object.entries(stream.aliases ?? {})) {
      addAlias(alias, stream.indices, streamAliasHidden(rawOptions));
    }
  }
  for (const [name, targets] of aliasIndices) {
    resources.set(name, {
      kind: "alias",
      name,
      hidden: aliasHidden.get(name) ?? false,
      indices: [...targets].sort(),
    });
  }
  for (const stream of streams) {
    resources.set(stream.name, {
      kind: "data_stream",
      name: stream.name,
      hidden: stream.hidden,
      indices: [...stream.indices],
      stream,
    });
    resources.set(`${stream.name}::failures`, {
      kind: "failure_store",
      name: `${stream.name}::failures`,
      hidden: stream.hidden,
      indices: [...(stream.failureStore?.indices ?? [])],
      stream,
    });
  }

  const selected = new Map<string, ResolutionResource>();
  const positiveExpressions = expressions.map((expression) => expression.trim()).filter(Boolean);
  const now = Date.now();
  for (const rawExpression of positiveExpressions) {
    const excluded = rawExpression.startsWith("-");
    const rawPattern = excluded ? rawExpression.slice(1) : rawExpression;
    const pattern = resolveDateMathIndexExpression(rawPattern, now);
    if (pattern.length === 0) throw badRequest("index expression cannot be empty after an exclusion prefix");
    const wildcard = hasWildcard(pattern);
    const matchesName = globMatcher(pattern);
    const matches = [...resources.values()].filter((resource) => {
      if (!matchesName(resource.name)) return false;
      const matchingIndices = resourceIndexNames(resource, indexLookup);
      if (matchingIndices.length === 0) return false;
      const preserveAbstraction = resource.kind === "alias" ? preserveAliases
        : resource.kind === "data_stream" || resource.kind === "failure_store" ? preserveDataStreams
          : false;
      return !wildcard || resourceMatchesWildcardState(resource, matchingIndices, indexLookup, pattern, preserveAbstraction, resolveOptions);
    });
    if (!excluded && matches.length === 0) {
      if (wildcard && !allowNoIndices) unavailable(pattern);
      if (!wildcard && !ignoreUnavailable && !resources.has(pattern)) unavailable(pattern);
    }
    for (const resource of matches) {
      if (excluded) selected.delete(resource.name);
      else if (!preserveWildcardResources && wildcard && (resource.kind === "alias" && !preserveAliases
        || (resource.kind === "data_stream" || resource.kind === "failure_store") && !preserveDataStreams)) {
        for (const name of resourceIndexNames(resource, indexLookup)) {
          const metadata = indexLookup.get(name);
          if (!metadata) continue;
          if (metadata.state === "open" ? !resolveOptions.expandOpen : !resolveOptions.expandClosed) continue;
          const indexResource = resources.get(name);
          if (indexResource?.kind === "index") selected.set(name, indexResource);
        }
      } else selected.set(resource.name, resource);
    }
  }

  return { selected, indexLookup, streamByBackingIndex, streamByFailureIndex, modeFilter };
}

export function resolveLocalIndices(
  engine: ElasticsearchEngine,
  expressions: string[],
  options: ResolveIndexOptions = {},
): ResolveIndexResponse {
  const { selected, indexLookup, streamByBackingIndex, streamByFailureIndex, modeFilter } =
    selectLocalIndexResources(engine, expressions, options);

  const resolvedIndices = new Map<string, { metadata: IndexMetadata; parentStream?: DataStreamMetadata }>();
  const resolvedAliases = new Map<string, Set<string>>();
  const resolvedStreams = new Map<string, DataStreamMetadata>();
  const includeIndex = (name: string): void => {
    const metadata = indexLookup.get(name);
    if (!metadata || modeFilter.size > 0 && !modeFilter.has(indexMode(metadata))) return;
    resolvedIndices.set(name, {
      metadata,
      ...(streamByBackingIndex.has(name)
        ? { parentStream: streamByBackingIndex.get(name)! }
        : streamByFailureIndex.has(name) ? { parentStream: streamByFailureIndex.get(name)! } : {}),
    });
  };

  for (const resource of selected.values()) {
    const includedIndices = resourceIndexNames(resource, indexLookup)
      .filter((name) => modeFilter.size === 0 || modeFilter.has(indexMode(indexLookup.get(name)!)));
    if (resource.kind === "index") {
      for (const name of includedIndices) includeIndex(name);
    } else if (resource.kind === "alias") {
      if (includedIndices.length > 0) {
        resolvedAliases.set(resource.name, new Set(includedIndices));
        for (const name of includedIndices) includeIndex(name);
      }
    } else if (resource.kind === "data_stream") {
      if (includedIndices.length > 0) {
        resolvedStreams.set(resource.name, resource.stream);
        for (const name of includedIndices) includeIndex(name);
      }
    } else {
      for (const name of includedIndices) includeIndex(name);
    }
  }

  const resultIndices: ResolvedIndexEntry[] = [...resolvedIndices.values()].map(({ metadata, parentStream }) => {
    const attributes = [
      metadata.state,
      ...(isEnabled(setting(metadata, "hidden")) || parentStream?.hidden ? ["hidden"] : []),
      ...(isEnabled(setting(metadata, "system")) ? ["system"] : []),
      ...(isEnabled(setting(metadata, "frozen")) ? ["frozen"] : []),
    ].sort();
    const aliases = Object.keys(metadata.aliases).sort();
    return {
      name: metadata.name,
      ...(aliases.length > 0 ? { aliases } : {}),
      attributes,
      ...(parentStream ? { data_stream: parentStream.name } : {}),
      mode: indexMode(metadata),
    };
  }).sort((left, right) => left.name.localeCompare(right.name));
  const resultAliases = [...resolvedAliases].map(([name, targets]) => ({ name, indices: [...targets].sort() }))
    .sort((left, right) => left.name.localeCompare(right.name));
  const resultStreams = [...resolvedStreams.values()].map((stream) => ({
    name: stream.name,
    backing_indices: stream.indices.filter((name) => !modeFilter.size || modeFilter.has(indexMode(indexLookup.get(name)!))).sort(),
    timestamp_field: stream.timestampField,
  })).sort((left, right) => left.name.localeCompare(right.name));

  return { indices: resultIndices, aliases: resultAliases, data_streams: resultStreams };
}

export function resolveLocalIndexTargets(
  engine: ElasticsearchEngine,
  expressions: string[],
  options: ResolveIndexOptions = {},
): IndexMetadata[] {
  const names = new Set(expressions.map((expression) => expression.trim()).filter(Boolean));
  const named = [...names].flatMap((name) => engine.viewIndex(name) ?? []);
  // The names of indices need no look at the other indices, aliases and data streams.
  const targets = named.length === names.size && !options.modes?.length
    ? named.sort((left, right) => left.name.localeCompare(right.name))
    : resolveLocalIndices(engine, expressions, { ...options, preserveAliases: false, preserveDataStreams: false })
      .indices.flatMap((index) => engine.viewIndex(index.name) ?? []);
  if (options.forbidClosed) {
    const closed = targets.find((metadata) => metadata.state === "closed");
    if (closed) throw new ApiError(400, "index_closed_exception", `index [${closed.name}] is closed`);
  }
  if (targets.length === 0 && options.allowNoIndices === false) {
    unavailable(expressions.join(",") || "*");
  }
  return targets;
}

export function resolveLocalIndexQueryFilters(
  engine: ElasticsearchEngine,
  expressions: string[],
): Map<string, unknown[]> {
  const { selected, indexLookup, streamByBackingIndex, modeFilter } = selectLocalIndexResources(engine, expressions, {}, true);
  const filters = new Map<string, unknown[]>();
  const unrestricted = new Set<string>();
  for (const resource of selected.values()) {
    for (const name of resource.indices) {
      const metadata = indexLookup.get(name);
      if (!metadata || modeFilter.size > 0 && !modeFilter.has(indexMode(metadata))) continue;
      const alias = resource.kind === "alias"
        ? metadata.aliases[resource.name] ?? streamByBackingIndex.get(name)?.aliases?.[resource.name]
        : undefined;
      const options = alias !== null && typeof alias === "object" && !Array.isArray(alias)
        ? alias as Record<string, unknown> : undefined;
      if (options?.filter === undefined) {
        unrestricted.add(name);
        filters.delete(name);
      } else if (!unrestricted.has(name)) {
        const existing = filters.get(name) ?? [];
        existing.push(options.filter);
        filters.set(name, existing);
      }
    }
  }
  return filters;
}
