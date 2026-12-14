import { badRequest } from "./errors.js";
import type { QueryRuleActions, QueryRuleCriteria, QueryRuleCriteriaType, QueryRuleDefinition, QueryRuleType } from "./types.js";

const CRITERIA_TYPES = new Set<QueryRuleCriteriaType>([
  "always", "exact", "fuzzy", "prefix", "suffix", "contains", "lt", "lte", "gt", "gte",
]);

function objectRecord(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function normalizeCriteria(value: unknown): QueryRuleCriteria[] {
  const criteria = Array.isArray(value) ? value : [value];
  if (criteria.length === 0) throw badRequest("query rule [criteria] must contain at least one criterion");
  return criteria.map((raw) => {
    const item = objectRecord(raw);
    if (!item || typeof item.type !== "string" || !CRITERIA_TYPES.has(item.type as QueryRuleCriteriaType)) {
      throw badRequest("query rule criterion requires a supported [type]");
    }
    const type = item.type as QueryRuleCriteriaType;
    if (type === "always") return { type };
    if (typeof item.metadata !== "string" || item.metadata.length === 0) {
      throw badRequest(`query rule criterion [${type}] requires [metadata]`);
    }
    if (!Array.isArray(item.values) || item.values.length === 0) {
      throw badRequest(`query rule criterion [${type}] requires a non-empty [values] array`);
    }
    const values = item.values as unknown[];
    const validValues = values.every((entry) => {
      if (type === "exact") return typeof entry === "string" || (typeof entry === "number" && Number.isFinite(entry));
      if (["fuzzy", "prefix", "suffix", "contains"].includes(type)) return typeof entry === "string";
      if (typeof entry === "number") return Number.isFinite(entry);
      return typeof entry === "string" && entry.trim().length > 0 && Number.isFinite(Number(entry));
    });
    if (!validValues) throw badRequest(`query rule criterion [${type}] contains a value with an unsupported type`);
    return { type, metadata: item.metadata, values: structuredClone(values) };
  });
}

function normalizeActions(value: unknown): QueryRuleActions {
  const actions = objectRecord(value);
  if (!actions) throw badRequest("query rule requires an [actions] object");
  const hasIds = Object.hasOwn(actions, "ids");
  const hasDocs = Object.hasOwn(actions, "docs");
  if (hasIds === hasDocs) throw badRequest("query rule actions must contain exactly one of [ids] or [docs]");
  if (hasIds) {
    if (!Array.isArray(actions.ids) || actions.ids.length === 0 || !actions.ids.every((id) => typeof id === "string" && id.length > 0)) {
      throw badRequest("query rule [actions.ids] must contain document IDs");
    }
    if (actions.ids.length > 100) throw badRequest("query rule actions cannot target more than [100] documents");
    return { ids: [...new Set(actions.ids as string[])] };
  }
  if (!Array.isArray(actions.docs) || actions.docs.length === 0 || actions.docs.length > 100) {
    throw badRequest("query rule [actions.docs] must contain between [1] and [100] documents");
  }
  const docs = actions.docs.map((raw) => {
    const document = objectRecord(raw);
    if (!document || typeof document._id !== "string" || document._id.length === 0
      || (document._index !== undefined && (typeof document._index !== "string" || document._index.length === 0))) {
      throw badRequest("query rule documents require a string [_id] and an optional string [_index]");
    }
    return { ...(document._index === undefined ? {} : { _index: document._index as string }), _id: document._id };
  });
  return { docs };
}

export function normalizeQueryRule(value: unknown, pathRuleId?: string): QueryRuleDefinition {
  const rule = objectRecord(value);
  if (!rule) throw badRequest("query rule must be an object");
  const ruleId = pathRuleId ?? (typeof rule.rule_id === "string" ? rule.rule_id : undefined);
  if (!ruleId || ruleId.length > 256) throw badRequest("query rule requires a valid [rule_id]");
  if (pathRuleId !== undefined && rule.rule_id !== undefined && rule.rule_id !== pathRuleId) {
    throw badRequest("query rule [rule_id] must match the request path");
  }
  if (rule.type !== "pinned" && rule.type !== "exclude") throw badRequest("query rule [type] must be [pinned] or [exclude]");
  if (!Object.hasOwn(rule, "criteria")) throw badRequest("query rule requires [criteria]");
  if (!Object.hasOwn(rule, "actions")) throw badRequest("query rule requires [actions]");
  if (rule.priority !== undefined && (typeof rule.priority !== "number" || !Number.isInteger(rule.priority) || rule.priority < 0 || rule.priority > 1_000_000)) {
    throw badRequest("query rule [priority] must be an integer between [0] and [1000000]");
  }
  return {
    rule_id: ruleId,
    type: rule.type as QueryRuleType,
    criteria: normalizeCriteria(rule.criteria),
    actions: normalizeActions(rule.actions),
    ...(rule.priority === undefined ? {} : { priority: rule.priority }),
  };
}

export function normalizeQueryRules(value: unknown, maximum = 100): QueryRuleDefinition[] {
  const rules = Array.isArray(value) ? value : [value];
  if (rules.length > maximum) throw badRequest(`query ruleset exceeds the maximum of [${maximum}] rules`);
  const normalized = rules.map((rule) => normalizeQueryRule(rule));
  const ids = new Set<string>();
  for (const rule of normalized) {
    if (ids.has(rule.rule_id)) throw badRequest(`query ruleset contains duplicate rule [${rule.rule_id}]`);
    ids.add(rule.rule_id);
  }
  return normalized;
}

function editDistance(left: string, right: string, maximum: number): number {
  if (Math.abs(left.length - right.length) > maximum) return maximum + 1;
  let previous = Array.from({ length: right.length + 1 }, (_, index) => index);
  for (let row = 1; row <= left.length; row += 1) {
    const current = [row];
    let minimum = row;
    for (let column = 1; column <= right.length; column += 1) {
      const value = Math.min(
        current[column - 1]! + 1,
        previous[column]! + 1,
        previous[column - 1]! + Number(left[row - 1] !== right[column - 1]),
      );
      current.push(value);
      minimum = Math.min(minimum, value);
    }
    if (minimum > maximum) return maximum + 1;
    previous = current;
  }
  return previous[right.length]!;
}

function numericValue(value: unknown): number {
  if (typeof value === "number") return value;
  if (typeof value === "string" && value.trim().length > 0) return Number(value);
  return Number.NaN;
}

function valueMatches(type: QueryRuleCriteriaType, actual: unknown, expected: unknown): boolean {
  if (type === "exact") {
    if (typeof actual === "string" && typeof expected === "string") return actual === expected;
    const actualNumber = numericValue(actual);
    const expectedNumber = numericValue(expected);
    return Number.isFinite(actualNumber) && Number.isFinite(expectedNumber) && actualNumber === expectedNumber;
  }
  if (["contains", "fuzzy", "prefix", "suffix"].includes(type)) {
    if (typeof actual !== "string" || typeof expected !== "string") return false;
    if (type === "contains") return actual.includes(expected);
    if (type === "prefix") return actual.startsWith(expected);
    if (type === "suffix") return actual.endsWith(expected);
    const maximumLength = Math.max(actual.length, expected.length);
    const similarity = maximumLength === 0 ? 1 : 1 - editDistance(actual, expected, maximumLength) / maximumLength;
    return similarity > 0.5;
  }
  if (!["lt", "lte", "gt", "gte"].includes(type)) return false;
  const actualNumber = numericValue(actual);
  const expectedNumber = numericValue(expected);
  if (!Number.isFinite(actualNumber) || !Number.isFinite(expectedNumber)) return false;
  if (type === "lt") return actualNumber < expectedNumber;
  if (type === "lte") return actualNumber <= expectedNumber;
  if (type === "gt") return actualNumber > expectedNumber;
  return actualNumber >= expectedNumber;
}

export function queryRuleMatches(rule: QueryRuleDefinition, matchCriteria: Record<string, unknown>): boolean {
  return rule.criteria.every((criterion) => {
    if (criterion.type === "always") return true;
    const actual = matchCriteria[criterion.metadata!];
    const actualValues = Array.isArray(actual) ? actual : [actual];
    return actual !== undefined && actualValues.some((actualValue) =>
      criterion.values!.some((expected) => valueMatches(criterion.type, actualValue, expected)));
  });
}

export function orderQueryRules(rules: QueryRuleDefinition[]): QueryRuleDefinition[] {
  return rules.map((rule, position) => ({ rule, position }))
    .sort((left, right) => (left.rule.priority ?? Number.POSITIVE_INFINITY) - (right.rule.priority ?? Number.POSITIVE_INFINITY)
      || left.position - right.position)
    .map(({ rule }) => rule);
}
