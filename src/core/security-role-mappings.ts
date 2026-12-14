import { badRequest } from "./errors.js";
import { renderSearchTemplateText } from "./templates.js";
import type {
  SecurityRoleMappingDefinition,
  SecurityRoleMappingFieldValue,
  SecurityRoleMappingRule,
  SecurityRoleTemplateDefinition,
} from "./types.js";

type RecordValue = Record<string, unknown>;

function objectRecord(value: unknown): RecordValue | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as RecordValue
    : undefined;
}

function fieldValue(value: unknown): value is string | number | boolean | null {
  return value === null || typeof value === "string" || typeof value === "boolean"
    || (typeof value === "number" && Number.isFinite(value));
}

function normalizeRule(value: unknown, path: string): SecurityRoleMappingRule {
  const rule = objectRecord(value);
  if (!rule) throw badRequest(`role mapping rule [${path}] must be an object`);
  const keys = Object.keys(rule);
  if (keys.length !== 1) throw badRequest(`role mapping rule [${path}] must contain exactly one condition`);
  const key = keys[0]!;
  if (key === "field") {
    const fields = objectRecord(rule.field);
    if (!fields || Object.keys(fields).length !== 1) throw badRequest(`role mapping [${path}.field] must contain exactly one field`);
    const [name, rawValues] = Object.entries(fields)[0]!;
    const values = Array.isArray(rawValues) ? rawValues : [rawValues];
    if (!name || !values.every(fieldValue)) throw badRequest(`role mapping field [${name}] contains an invalid value`);
    const normalizedValue = Array.isArray(rawValues) ? values as SecurityRoleMappingFieldValue[] : values[0]! as SecurityRoleMappingFieldValue;
    return { field: { [name]: structuredClone(normalizedValue) } };
  }
  if (key === "all") {
    if (!Array.isArray(rule.all)) throw badRequest(`role mapping [${path}.all] must be an array of rules`);
    return { all: rule.all.map((child, index) => normalizeRule(child, `${path}.all[${index}]`)) };
  }
  if (key === "any") {
    if (!Array.isArray(rule.any)) throw badRequest(`role mapping [${path}.any] must be an array of rules`);
    return { any: rule.any.map((child, index) => normalizeRule(child, `${path}.any[${index}]`)) };
  }
  if (key === "except") return { except: normalizeRule(rule.except, `${path}.except`) };
  throw badRequest(`role mapping rule [${path}] uses unsupported condition [${key}]`);
}

function normalizeRoleTemplate(value: unknown, index: number): SecurityRoleTemplateDefinition {
  const template = objectRecord(value);
  if (!template) throw badRequest(`role mapping [role_templates][${index}] must be an object`);
  const unknown = Object.keys(template).find((key) => key !== "format" && key !== "template");
  if (unknown) throw badRequest(`unknown role template field [${unknown}]`);
  const format = template.format ?? "string";
  if (format !== "string" && format !== "json") throw badRequest("role template [format] must be [string] or [json]");
  const script = objectRecord(template.template);
  if (!script) throw badRequest(`role mapping [role_templates][${index}] requires a [template] object`);
  const scriptUnknown = Object.keys(script).find((key) => !["id", "source", "lang", "params", "options"].includes(key));
  if (scriptUnknown) throw badRequest(`unknown role template script field [${scriptUnknown}]`);
  if ((script.id === undefined) === (script.source === undefined)) {
    throw badRequest("role template requires exactly one of [id] or [source]");
  }
  if (script.id !== undefined && (typeof script.id !== "string" || script.id.length === 0)) {
    throw badRequest("role template [id] must be a non-empty string");
  }
  if (script.source !== undefined && typeof script.source !== "string" && !objectRecord(script.source)) {
    throw badRequest("role template [source] must be a string or object");
  }
  if (script.lang !== undefined && script.lang !== "mustache") throw badRequest("role templates support only the [mustache] language");
  const params = script.params === undefined ? undefined : objectRecord(script.params);
  if (script.params !== undefined && !params) throw badRequest("role template [params] must be an object");
  const options = script.options === undefined ? undefined : objectRecord(script.options);
  if (script.options !== undefined && (!options || Object.values(options).some((entry) => typeof entry !== "string"))) {
    throw badRequest("role template [options] must be an object of strings");
  }
  return {
    format,
    template: {
      ...(script.id === undefined ? {} : { id: script.id as string }),
      ...(script.source === undefined ? {} : { source: structuredClone(script.source) as string | Record<string, unknown> }),
      ...(script.lang === undefined ? {} : { lang: "mustache" }),
      ...(params === undefined ? {} : { params: structuredClone(params) }),
      ...(options === undefined ? {} : { options: structuredClone(options) as Record<string, string> }),
    },
  };
}

export function normalizeSecurityRoleMapping(value: unknown): SecurityRoleMappingDefinition {
  const mapping = objectRecord(value);
  if (!mapping) throw badRequest("role mapping definition must be an object");
  const allowed = new Set(["enabled", "metadata", "roles", "role_templates", "rules"]);
  const unknown = Object.keys(mapping).find((key) => !allowed.has(key));
  if (unknown) throw badRequest(`unknown role mapping field [${unknown}]`);
  if (typeof mapping.enabled !== "boolean") throw badRequest("role mapping requires boolean [enabled]");
  const hasRoles = Object.hasOwn(mapping, "roles");
  const hasTemplates = Object.hasOwn(mapping, "role_templates");
  if (hasRoles === hasTemplates) throw badRequest("role mapping must specify exactly one of [roles] or [role_templates]");
  if (hasRoles && (!Array.isArray(mapping.roles) || !mapping.roles.every((role) => typeof role === "string"))) {
    throw badRequest("role mapping [roles] must be an array of strings");
  }
  if (hasTemplates && !Array.isArray(mapping.role_templates)) throw badRequest("role mapping [role_templates] must be an array");
  const metadata = objectRecord(mapping.metadata);
  if (!metadata) throw badRequest("role mapping [metadata] must be an object");
  if (Object.keys(metadata).some((key) => key.startsWith("_"))) throw badRequest("role mapping metadata keys cannot begin with [_]");
  return {
    enabled: mapping.enabled,
    metadata: structuredClone(metadata),
    rules: normalizeRule(mapping.rules, "rules"),
    ...(hasRoles ? { roles: [...mapping.roles as string[]] } : {}),
    ...(hasTemplates ? { role_templates: (mapping.role_templates as unknown[]).map(normalizeRoleTemplate) } : {}),
  };
}

function wildcardMatches(pattern: string, value: string): boolean {
  const expression = new RegExp(`^${pattern.replace(/[.+^${}()|[\]\\]/g, "\\$&").replaceAll("*", ".*").replaceAll("?", ".")}$`);
  return expression.test(value);
}

function valuesAtPath(value: unknown, path: string): unknown[] {
  let current: unknown = value;
  for (const segment of path.split(".")) {
    if (Array.isArray(current) && /^\d+$/.test(segment)) current = current[Number(segment)];
    else if (current !== null && typeof current === "object" && segment in current) current = (current as RecordValue)[segment];
    else return [];
  }
  return Array.isArray(current) ? current : current === undefined ? [] : [current];
}

function fieldValueMatches(expected: string | number | boolean | null, actual: unknown): boolean {
  if (typeof expected === "string" && typeof actual === "string") return wildcardMatches(expected, actual);
  return Object.is(expected, actual);
}

function ruleMatches(rule: SecurityRoleMappingRule, user: RecordValue): boolean {
  if ("field" in rule) {
    const [name, rawExpected] = Object.entries(rule.field)[0]!;
    const expected = Array.isArray(rawExpected) ? rawExpected : [rawExpected];
    const actual = valuesAtPath(user, name);
    return actual.some((entry) => expected.some((value) => fieldValueMatches(value, entry)));
  }
  if ("all" in rule) return rule.all.every((child) => ruleMatches(child, user));
  if ("any" in rule) return rule.any.some((child) => ruleMatches(child, user));
  return !ruleMatches(rule.except, user);
}

export interface SecurityRoleMappingUser {
  username: string;
  metadata: Record<string, unknown>;
  groups?: unknown;
  dn?: unknown;
  realm: { name: string; type: string };
}

export function resolveSecurityRoleMappingRoles(
  mappings: Iterable<SecurityRoleMappingDefinition>,
  user: SecurityRoleMappingUser,
  storedScript: (id: string) => RecordValue | undefined,
): string[] {
  const model: RecordValue = {
    username: user.username,
    metadata: user.metadata,
    realm: user.realm,
    ...(user.groups === undefined ? {} : { groups: user.groups }),
    ...(user.dn === undefined ? {} : { dn: user.dn }),
  };
  const roles = new Set<string>();
  for (const mapping of mappings) {
    if (!mapping.enabled || !ruleMatches(mapping.rules, model)) continue;
    for (const role of mapping.roles ?? []) if (role.length > 0) roles.add(role);
    for (const template of mapping.role_templates ?? []) {
      const script = template.template.id === undefined ? undefined : storedScript(template.template.id);
      const source = template.template.source ?? script?.source;
      if (source === undefined) continue;
      const params = { ...model, ...(template.template.params ?? {}) };
      const rendered = renderSearchTemplateText(source, params);
      let values: unknown[];
      if (template.format === "json") {
        let parsed: unknown;
        try { parsed = JSON.parse(rendered) as unknown; }
        catch { throw badRequest("role template with [json] format must produce valid JSON"); }
        values = Array.isArray(parsed) ? parsed : [parsed];
      } else values = [rendered];
      for (const role of values) {
        if (typeof role !== "string") throw badRequest("role template must produce string role names");
        if (role.length > 0) roles.add(role);
      }
    }
  }
  return [...roles].sort((left, right) => left.localeCompare(right));
}
