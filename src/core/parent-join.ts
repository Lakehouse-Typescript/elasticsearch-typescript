import { badRequest } from "./errors.js";
import type { SearchInnerHits, StoredDocument } from "./types.js";

interface ParentJoinDefinition {
  field: string;
  parentsToChildren: Map<string, Set<string>>;
  childrenToParents: Map<string, string>;
}

interface JoinDocument {
  name: string;
  parentId?: string;
}

interface JoinQueryResult {
  matched: boolean;
  score: number;
  inner_hits?: Record<string, SearchInnerHits>;
}

type InnerQueryEvaluator = (query: unknown, document: StoredDocument) => JoinQueryResult;

interface ParentJoinInnerHitCandidate {
  document: StoredDocument;
  score: number;
  inner_hits?: Record<string, SearchInnerHits>;
}

type InnerHitsBuilder = (
  defaultName: string,
  definition: unknown,
  candidates: ParentJoinInnerHitCandidate[],
) => SearchInnerHits;

function asObject(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function setting(settings: Record<string, unknown>, name: string): unknown {
  const flat = settings[`index.${name}`] ?? settings[name];
  const index = asObject(settings.index);
  return flat ?? index?.[name];
}

function joinMappingEntries(mappings: Record<string, unknown>): Array<{ field: string; mapping: Record<string, unknown> }> {
  const entries: Array<{ field: string; mapping: Record<string, unknown> }> = [];
  const visit = (properties: unknown, prefix: string): void => {
    const object = asObject(properties);
    if (!object) return;
    for (const [name, rawMapping] of Object.entries(object)) {
      const mapping = asObject(rawMapping);
      if (!mapping) continue;
      const path = prefix ? `${prefix}.${name}` : name;
      if (mapping.type === "join") entries.push({ field: path, mapping });
      visit(mapping.properties, path);
      visit(mapping.fields, path);
    }
  };
  visit(mappings.properties, "");
  return entries;
}

function parentJoinDefinition(mappings: Record<string, unknown> | undefined): ParentJoinDefinition | undefined {
  if (!mappings) return undefined;
  const fields = joinMappingEntries(mappings);
  if (fields.length === 0) return undefined;
  if (fields.length > 1) {
    throw badRequest(`Only one [parent-join] field can be defined per index, got [${fields.map(({ field }) => field).join(", ")}]`);
  }
  const first = fields[0];
  if (!first) return undefined;
  const { field, mapping } = first;
  if (field.includes(".")) throw badRequest(`join field [${field}] cannot be added inside an object or in a multi-field`);
  const relations = asObject(mapping.relations);
  if (!relations || Object.keys(relations).length === 0) throw badRequest(`join field [${field}] requires a non-empty [relations] object`);

  const parentsToChildren = new Map<string, Set<string>>();
  const childrenToParents = new Map<string, string>();
  for (const [parent, rawChildren] of Object.entries(relations)) {
    if (!parent) throw badRequest(`join field [${field}] relation parent names must not be empty`);
    const children = Array.isArray(rawChildren) ? rawChildren : [rawChildren];
    if (children.length === 0 || !children.every((child) => typeof child === "string" && child.length > 0)) {
      throw badRequest(`join field [${field}] relation [${parent}] must map to a child name or a non-empty array of child names`);
    }
    const uniqueChildren = new Set(children as string[]);
    if (uniqueChildren.size !== children.length) throw badRequest(`join field [${field}] relation [${parent}] contains duplicate child names`);
    parentsToChildren.set(parent, uniqueChildren);
    for (const child of uniqueChildren) {
      if (childrenToParents.has(child)) throw badRequest(`[${child}] cannot have multiple parents`);
      childrenToParents.set(child, parent);
    }
  }
  return { field, parentsToChildren, childrenToParents };
}

export function validateParentJoinMappings(
  mappings: Record<string, unknown>,
  settings: Record<string, unknown> = {},
): void {
  const definition = parentJoinDefinition(mappings);
  if (!definition) return;
  const partitionSize = Number(setting(settings, "routing_partition_size") ?? 1);
  if (partitionSize > 1) throw badRequest(`cannot create join field [${definition.field}] for a partitioned index`);
  const routingPath = setting(settings, "routing_path");
  if (routingPath !== undefined && routingPath !== null && routingPath !== "" && !(Array.isArray(routingPath) && routingPath.length === 0)) {
    throw badRequest(`cannot create join field [${definition.field}] for an index with [index.routing_path]`);
  }
}

export function validateParentJoinMappingUpdate(
  previousMappings: Record<string, unknown>,
  nextMappings: Record<string, unknown>,
  settings: Record<string, unknown>,
): void {
  validateParentJoinMappings(nextMappings, settings);
  const previous = parentJoinDefinition(previousMappings);
  const next = parentJoinDefinition(nextMappings);
  if (!previous) return;
  if (!next) throw badRequest(`cannot remove join field [${previous.field}]`);
  if (previous.field !== next.field) throw badRequest(`cannot change join field [${previous.field}] to [${next.field}]`);

  for (const [parent, children] of previous.parentsToChildren) {
    const nextChildren = next.parentsToChildren.get(parent);
    if (!nextChildren) throw badRequest(`cannot remove parent [${parent}] from join field [${previous.field}]`);
    for (const child of children) {
      if (!nextChildren.has(child)) throw badRequest(`cannot remove child [${child}] from join field [${previous.field}]`);
    }
  }
  for (const [child, parent] of previous.childrenToParents) {
    if (next.childrenToParents.get(child) !== parent) throw badRequest(`cannot change parent of [${child}] in join field [${previous.field}]`);
  }
  for (const [parent, children] of next.parentsToChildren) {
    if (previous.childrenToParents.has(parent) && !previous.parentsToChildren.has(parent)) {
      throw badRequest(`cannot create parent [${parent}] from an existing child`);
    }
    for (const child of children) {
      if (previous.parentsToChildren.has(child) && !previous.childrenToParents.has(child)) {
        throw badRequest(`cannot create child [${child}] from an existing root`);
      }
    }
  }
}

function valueAtPath(source: Record<string, unknown>, path: string): unknown {
  let current: unknown = source;
  for (const segment of path.split(".")) {
    const object = asObject(current);
    if (!object || !Object.hasOwn(object, segment)) return undefined;
    current = object[segment];
  }
  return current;
}

function parseJoinDocumentValue(value: unknown, field: string): JoinDocument | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value === "string" && value.length > 0) return { name: value };
  const object = asObject(value);
  if (!object) throw badRequest(`join field [${field}] must be a relation name or an object`);
  const unsupported = Object.keys(object).find((key) => key !== "name" && key !== "parent");
  if (unsupported) throw badRequest(`unknown field name [${unsupported}] in join field [${field}]`);
  if (typeof object.name !== "string" || object.name.length === 0) throw badRequest(`join field [${field}] requires a string [name]`);
  let parentId: string | undefined;
  if (object.parent !== undefined && object.parent !== null) {
    if (typeof object.parent !== "string" && typeof object.parent !== "number") {
      throw badRequest(`join field [${field}] [parent] must be a string or number`);
    }
    parentId = String(object.parent);
  }
  return { name: object.name, ...(parentId === undefined ? {} : { parentId }) };
}

export function validateParentJoinDocument(
  mappings: Record<string, unknown>,
  source: Record<string, unknown>,
  routing: string | undefined,
): void {
  const definition = parentJoinDefinition(mappings);
  if (!definition) return;
  const relation = parseJoinDocumentValue(valueAtPath(source, definition.field), definition.field);
  if (!relation) return;
  const isParent = definition.parentsToChildren.has(relation.name);
  const parentType = definition.childrenToParents.get(relation.name);
  if (!isParent && parentType === undefined) {
    throw badRequest(`unknown join name [${relation.name}] for field [${definition.field}]`);
  }
  if (parentType !== undefined) {
    if (relation.parentId === undefined) throw badRequest(`[parent] is missing for join field [${definition.field}]`);
    if (routing === undefined || routing.length === 0) throw badRequest(`[routing] is missing for join field [${definition.field}]`);
  }
}

function parseQueryObject(queryName: string, body: unknown, allowed: string[]): Record<string, unknown> {
  const options = asObject(body);
  if (!options) throw badRequest(`[${queryName}] query must be an object`);
  const unsupported = Object.keys(options).find((key) => !allowed.includes(key));
  if (unsupported) throw badRequest(`[${queryName}] query does not support [${unsupported}]`);
  return options;
}

function requiredString(options: Record<string, unknown>, field: string, queryName: string): string {
  const value = options[field];
  if (typeof value !== "string" || value.length === 0) throw badRequest(`[${queryName}] requires a non-empty [${field}]`);
  return value;
}

function ignoreUnmapped(options: Record<string, unknown>, queryName: string): boolean {
  if (options.ignore_unmapped !== undefined && typeof options.ignore_unmapped !== "boolean") {
    throw badRequest(`[${queryName}] [ignore_unmapped] must be a boolean`);
  }
  return options.ignore_unmapped === true;
}

function queryBoost(options: Record<string, unknown>, queryName: string): number {
  const boost = Number(options.boost ?? 1);
  if (!Number.isFinite(boost) || boost < 0) throw badRequest(`[${queryName}] [boost] must be a non-negative number`);
  return boost;
}

function sameShard(left: StoredDocument, right: StoredDocument): boolean {
  return left.shardId === undefined || right.shardId === undefined || left.shardId === right.shardId;
}

export function parentJoinChildrenForAggregation(
  childType: string,
  parentDocuments: StoredDocument[],
  allDocuments: StoredDocument[],
  mappings: Record<string, unknown> | undefined,
  sameIndex: (left: StoredDocument, right: StoredDocument) => boolean = () => true,
): StoredDocument[] {
  const definition = parentJoinDefinition(mappings);
  if (!definition) return [];
  const parentType = definition.childrenToParents.get(childType);
  if (parentType === undefined) return [];
  const parents = parentDocuments.filter((document) => {
    const relation = parseJoinDocumentValue(valueAtPath(document.source, definition.field), definition.field);
    return relation?.name === parentType;
  });
  if (parents.length === 0) return [];
  const parentDocumentsByKey = new Map<string, StoredDocument[]>();
  for (const parent of parents) {
    const key = `${parent.shardId ?? 0}\u0000${parent.id}`;
    const group = parentDocumentsByKey.get(key) ?? [];
    group.push(parent);
    parentDocumentsByKey.set(key, group);
  }
  const children = new Set<StoredDocument>();
  for (const child of allDocuments) {
    const relation = parseJoinDocumentValue(valueAtPath(child.source, definition.field), definition.field);
    if (relation?.name !== childType || relation.parentId === undefined) continue;
    const key = `${child.shardId ?? 0}\u0000${relation.parentId}`;
    if ((parentDocumentsByKey.get(key) ?? []).some((parent) => sameShard(parent, child) && sameIndex(parent, child))) {
      children.add(child);
    }
  }
  return [...children];
}

function noJoinDefinition(queryName: string, mappings: Record<string, unknown> | undefined, ignore: boolean): JoinQueryResult | undefined {
  if (mappings && parentJoinDefinition(mappings)) return undefined;
  if (ignore) return { matched: false, score: 0 };
  throw badRequest(`[${queryName}] no join field has been configured`);
}

export function evaluateParentJoinQuery(
  queryName: "has_child" | "has_parent" | "parent_id",
  body: unknown,
  document: StoredDocument,
  allDocuments: StoredDocument[],
  mappings: Record<string, unknown> | undefined,
  evaluateInnerQuery: InnerQueryEvaluator,
  buildInnerHits: InnerHitsBuilder,
): JoinQueryResult {
  const allowed = queryName === "has_child"
    ? ["type", "query", "score_mode", "min_children", "max_children", "ignore_unmapped", "boost", "_name", "inner_hits"]
    : queryName === "has_parent"
      ? ["parent_type", "query", "score", "ignore_unmapped", "boost", "_name", "inner_hits"]
      : ["type", "id", "ignore_unmapped", "boost", "_name"];
  const options = parseQueryObject(queryName, body, allowed);
  const ignore = ignoreUnmapped(options, queryName);
  const boost = queryBoost(options, queryName);

  if (queryName === "parent_id") {
    const childType = requiredString(options, "type", queryName);
    const parentId = requiredString(options, "id", queryName);
    const unmapped = noJoinDefinition(queryName, mappings, ignore);
    if (unmapped) return unmapped;
    const definition = parentJoinDefinition(mappings)!;
    const parentType = definition.childrenToParents.get(childType);
    if (parentType === undefined) {
      if (ignore) return { matched: false, score: 0 };
      throw badRequest(`[parent_id] no relation found for child [${childType}]`);
    }
    const relation = parseJoinDocumentValue(valueAtPath(document.source, definition.field), definition.field);
    const matched = relation?.name === childType && relation.parentId === parentId;
    return { matched, score: matched ? boost : 0 };
  }

  if (queryName === "has_child") {
    const childType = requiredString(options, "type", queryName);
    const query = asObject(options.query);
    if (!query || Object.keys(query).length === 0) throw badRequest(`[${queryName}] requires a [query] object`);
    const scoreMode = String(options.score_mode ?? "none");
    if (!["none", "avg", "max", "min", "sum"].includes(scoreMode)) {
      throw badRequest(`[has_child] [score_mode] must be one of [none, avg, max, min, sum]`);
    }
    const minChildren = Number(options.min_children ?? 1);
    const maxChildren = Number(options.max_children ?? 2_147_483_647);
    if (!Number.isSafeInteger(minChildren) || minChildren < 1 || minChildren > 2_147_483_647) {
      throw badRequest(`[has_child] [min_children] must be a positive integer`);
    }
    if (!Number.isSafeInteger(maxChildren) || maxChildren < 1 || maxChildren > 2_147_483_647) {
      throw badRequest(`[has_child] [max_children] must be a positive integer`);
    }
    if (maxChildren < minChildren) throw badRequest(`[has_child] [max_children] is less than [min_children]`);
    const unmapped = noJoinDefinition(queryName, mappings, ignore);
    if (unmapped) return unmapped;
    const definition = parentJoinDefinition(mappings)!;
    const parentType = definition.childrenToParents.get(childType);
    if (parentType === undefined) {
      if (ignore) return { matched: false, score: 0 };
      throw badRequest(`[has_child] join field [${definition.field}] doesn't hold [${childType}] as a child`);
    }
    const parent = parseJoinDocumentValue(valueAtPath(document.source, definition.field), definition.field);
    if (parent?.name !== parentType) return { matched: false, score: 0 };
    const scores: number[] = [];
    const innerHitCandidates: ParentJoinInnerHitCandidate[] = [];
    for (const child of allDocuments) {
      if (!sameShard(document, child)) continue;
      const relation = parseJoinDocumentValue(valueAtPath(child.source, definition.field), definition.field);
      if (relation?.name !== childType || relation.parentId !== document.id) continue;
      const result = evaluateInnerQuery(query, child);
      if (result.matched) {
        scores.push(result.score);
        innerHitCandidates.push({
          document: child,
          score: result.score,
          ...(result.inner_hits ? { inner_hits: result.inner_hits } : {}),
        });
      }
    }
    if (scores.length < minChildren || scores.length > maxChildren) return { matched: false, score: 0 };
    let score = 0;
    if (scoreMode === "sum") score = scores.reduce((total, value) => total + value, 0);
    else if (scoreMode === "avg") score = scores.reduce((total, value) => total + value, 0) / scores.length;
    else if (scoreMode === "max") score = Math.max(...scores);
    else if (scoreMode === "min") score = Math.min(...scores);
    const innerHits = options.inner_hits === undefined
      ? undefined
      : { [String(asObject(options.inner_hits)?.name ?? childType)]: buildInnerHits(childType, options.inner_hits, innerHitCandidates) };
    return { matched: true, score: score * boost, ...(innerHits ? { inner_hits: innerHits } : {}) };
  }

  const parentType = requiredString(options, "parent_type", queryName);
  const query = asObject(options.query);
  if (!query || Object.keys(query).length === 0) throw badRequest(`[${queryName}] requires a [query] object`);
  if (options.score !== undefined && typeof options.score !== "boolean") throw badRequest(`[has_parent] [score] must be a boolean`);
  const unmapped = noJoinDefinition(queryName, mappings, ignore);
  if (unmapped) return unmapped;
  const definition = parentJoinDefinition(mappings)!;
  if (!definition.parentsToChildren.has(parentType)) {
    if (ignore) return { matched: false, score: 0 };
    throw badRequest(`[has_parent] join field [${definition.field}] doesn't hold [${parentType}] as a parent`);
  }
  const child = parseJoinDocumentValue(valueAtPath(document.source, definition.field), definition.field);
  if (!child || definition.childrenToParents.get(child.name) !== parentType || child.parentId === undefined) {
    return { matched: false, score: 0 };
  }
  let bestScore = Number.NEGATIVE_INFINITY;
  const innerHitCandidates: ParentJoinInnerHitCandidate[] = [];
  for (const parent of allDocuments) {
    if (parent.id !== child.parentId || !sameShard(document, parent)) continue;
    const relation = parseJoinDocumentValue(valueAtPath(parent.source, definition.field), definition.field);
    if (relation?.name !== parentType) continue;
    const result = evaluateInnerQuery(query, parent);
    if (result.matched) {
      bestScore = Math.max(bestScore, result.score);
      innerHitCandidates.push({
        document: parent,
        score: result.score,
        ...(result.inner_hits ? { inner_hits: result.inner_hits } : {}),
      });
    }
  }
  if (bestScore === Number.NEGATIVE_INFINITY) return { matched: false, score: 0 };
  const innerHits = options.inner_hits === undefined
    ? undefined
    : { [String(asObject(options.inner_hits)?.name ?? parentType)]: buildInnerHits(parentType, options.inner_hits, innerHitCandidates) };
  return {
    matched: true,
    score: options.score === true ? bestScore * boost : boost,
    ...(innerHits ? { inner_hits: innerHits } : {}),
  };
}
