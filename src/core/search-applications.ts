import { badRequest } from "./errors.js";
import { renderSearchTemplateSource } from "./templates.js";
import type { SearchApplicationDefinition, SearchApplicationTemplateDefinition } from "./types.js";

const defaultTemplate: SearchApplicationTemplateDefinition = {
  script: {
    lang: "mustache",
    source: { query: { query_string: { query: "{{query_string}}", default_field: "{{default_field}}" } } },
    params: { query_string: "*", default_field: "*" },
  },
};

function objectValue(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function stableJson(value: unknown): string {
  if (Array.isArray(value)) return "[" + value.map(stableJson).join(",") + "]";
  const object = objectValue(value);
  if (object) {
    return "{" + Object.keys(object).sort().map((key) => JSON.stringify(key) + ":" + stableJson(object[key])).join(",") + "}";
  }
  return JSON.stringify(value);
}

function schemaTypeMatches(value: unknown, type: string): boolean {
  switch (type) {
    case "null": return value === null;
    case "boolean": return typeof value === "boolean";
    case "object": return objectValue(value) !== undefined;
    case "array": return Array.isArray(value);
    case "string": return typeof value === "string";
    case "number": return typeof value === "number" && Number.isFinite(value);
    case "integer": return typeof value === "number" && Number.isInteger(value);
    default: return false;
  }
}

function checkSchema(schemaValue: unknown, path: string): void {
  if (typeof schemaValue === "boolean") return;
  const schema = objectValue(schemaValue);
  if (!schema) throw badRequest("search application dictionary schema at [" + path + "] must be an object or boolean");
  if (schema.$schema !== undefined && schema.$schema !== "http://json-schema.org/draft-07/schema#") {
    throw badRequest("search application dictionary schema at [" + path + "] must use JSON Schema draft-07");
  }
  const allowedTypes = new Set(["null", "boolean", "object", "array", "number", "integer", "string"]);
  const schemaTypes = schema.type === undefined ? [] : Array.isArray(schema.type) ? schema.type : [schema.type];
  if (schemaTypes.some((type) => typeof type !== "string" || !allowedTypes.has(type))) {
    throw badRequest("search application dictionary schema at [" + path + "] has an invalid [type]");
  }
  if (schema.required !== undefined && (!Array.isArray(schema.required) || schema.required.some((name) => typeof name !== "string"))) {
    throw badRequest("search application dictionary schema at [" + path + "] requires [required] to be an array of strings");
  }
  if (schema.enum !== undefined && !Array.isArray(schema.enum)) {
    throw badRequest("search application dictionary schema at [" + path + "] requires [enum] to be an array");
  }
  if (schema.pattern !== undefined) {
    if (typeof schema.pattern !== "string") throw badRequest("search application dictionary schema at [" + path + "] requires [pattern] to be a string");
    try { new RegExp(schema.pattern); }
    catch { throw badRequest("search application dictionary schema at [" + path + "] has an invalid [pattern]"); }
  }
  for (const keyword of ["minLength", "maxLength", "minItems", "maxItems", "minProperties", "maxProperties"] as const) {
    if (schema[keyword] !== undefined && (typeof schema[keyword] !== "number" || !Number.isSafeInteger(schema[keyword]) || schema[keyword] < 0)) {
      throw badRequest("search application dictionary schema at [" + path + "] requires [" + keyword + "] to be a non-negative integer");
    }
  }
  for (const keyword of ["minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum", "multipleOf"] as const) {
    if (schema[keyword] !== undefined && (typeof schema[keyword] !== "number" || !Number.isFinite(schema[keyword]))) {
      throw badRequest("search application dictionary schema at [" + path + "] requires [" + keyword + "] to be a finite number");
    }
  }
  if (schema.uniqueItems !== undefined && typeof schema.uniqueItems !== "boolean") {
    throw badRequest("search application dictionary schema at [" + path + "] requires [uniqueItems] to be a boolean");
  }
  for (const keyword of ["properties", "patternProperties"] as const) {
    if (schema[keyword] === undefined) continue;
    const definitions = objectValue(schema[keyword]);
    if (!definitions) throw badRequest("search application dictionary schema at [" + path + "] requires [" + keyword + "] to be an object");
    for (const [name, nested] of Object.entries(definitions)) {
      if (keyword === "patternProperties") {
        try { new RegExp(name); }
        catch { throw badRequest("search application dictionary schema at [" + path + "] has an invalid pattern property [" + name + "]"); }
      }
      checkSchema(nested, path + "." + keyword + "." + name);
    }
  }
  for (const keyword of ["additionalProperties", "not", "if", "then", "else"] as const) {
    if (schema[keyword] !== undefined) checkSchema(schema[keyword], path + "." + keyword);
  }
  if (schema.items !== undefined) {
    if (Array.isArray(schema.items)) schema.items.forEach((nested, index) => checkSchema(nested, path + ".items[" + index + "]"));
    else checkSchema(schema.items, path + ".items");
  }
  for (const keyword of ["allOf", "anyOf", "oneOf"] as const) {
    if (schema[keyword] === undefined) continue;
    if (!Array.isArray(schema[keyword])) throw badRequest("search application dictionary schema at [" + path + "] requires [" + keyword + "] to be an array");
    schema[keyword].forEach((nested, index) => checkSchema(nested, path + "." + keyword + "[" + index + "]"));
  }
}

function schemaErrors(schemaValue: unknown, value: unknown, path: string): string[] {
  if (schemaValue === true) return [];
  if (schemaValue === false) return [path + " is not allowed"];
  const schema = objectValue(schemaValue);
  if (!schema) return [path + " has an invalid schema"];
  const errors: string[] = [];
  const types = schema.type === undefined ? [] : Array.isArray(schema.type) ? schema.type as unknown[] : [schema.type];
  if (types.length > 0 && !types.some((type) => typeof type === "string" && schemaTypeMatches(value, type))) {
    errors.push(path + " must have type [" + types.join(", ") + "]");
    return errors;
  }
  if (Array.isArray(schema.enum) && !schema.enum.some((candidate) => stableJson(candidate) === stableJson(value))) {
    errors.push(path + " must match one of the allowed values");
  }
  if (schema.const !== undefined && stableJson(schema.const) !== stableJson(value)) {
    errors.push(path + " must equal [" + JSON.stringify(schema.const) + "]");
  }

  const object = objectValue(value);
  if (object) {
    const required = Array.isArray(schema.required) ? schema.required.filter((name): name is string => typeof name === "string") : [];
    for (const name of required) if (!(name in object)) errors.push(path + "." + name + " is required");
    const properties = objectValue(schema.properties) ?? {};
    const patterns = objectValue(schema.patternProperties) ?? {};
    for (const [name, propertyValue] of Object.entries(object)) {
      const matchingPatterns = Object.entries(patterns).filter(([pattern]) => {
        try { return new RegExp(pattern).test(name); }
        catch { return false; }
      });
      if (name in properties) errors.push(...schemaErrors(properties[name], propertyValue, path + "." + name));
      else if (matchingPatterns.length > 0) {
        for (const [, nested] of matchingPatterns) errors.push(...schemaErrors(nested, propertyValue, path + "." + name));
      } else if (schema.additionalProperties === false) errors.push(path + "." + name + " is not allowed");
      else if (schema.additionalProperties !== undefined && schema.additionalProperties !== true) {
        errors.push(...schemaErrors(schema.additionalProperties, propertyValue, path + "." + name));
      }
    }
    if (typeof schema.minProperties === "number" && Object.keys(object).length < schema.minProperties) errors.push(path + " has too few properties");
    if (typeof schema.maxProperties === "number" && Object.keys(object).length > schema.maxProperties) errors.push(path + " has too many properties");
  }

  if (Array.isArray(value)) {
    if (typeof schema.minItems === "number" && value.length < schema.minItems) errors.push(path + " has too few items");
    if (typeof schema.maxItems === "number" && value.length > schema.maxItems) errors.push(path + " has too many items");
    if (schema.uniqueItems === true && new Set(value.map(stableJson)).size !== value.length) errors.push(path + " items must be unique");
    if (Array.isArray(schema.items)) {
      schema.items.forEach((nested, index) => {
        if (index < value.length) errors.push(...schemaErrors(nested, value[index], path + "[" + index + "]"));
      });
    } else if (schema.items !== undefined) {
      value.forEach((item, index) => errors.push(...schemaErrors(schema.items, item, path + "[" + index + "]")));
    }
  }

  if (typeof value === "string") {
    if (typeof schema.minLength === "number" && [...value].length < schema.minLength) errors.push(path + " is too short");
    if (typeof schema.maxLength === "number" && [...value].length > schema.maxLength) errors.push(path + " is too long");
    if (typeof schema.pattern === "string" && !new RegExp(schema.pattern).test(value)) errors.push(path + " does not match [" + schema.pattern + "]");
  }
  if (typeof value === "number") {
    if (typeof schema.minimum === "number" && value < schema.minimum) errors.push(path + " is below the minimum [" + schema.minimum + "]");
    if (typeof schema.maximum === "number" && value > schema.maximum) errors.push(path + " exceeds the maximum [" + schema.maximum + "]");
    if (typeof schema.exclusiveMinimum === "number" && value <= schema.exclusiveMinimum) errors.push(path + " must exceed [" + schema.exclusiveMinimum + "]");
    if (typeof schema.exclusiveMaximum === "number" && value >= schema.exclusiveMaximum) errors.push(path + " must be below [" + schema.exclusiveMaximum + "]");
    if (typeof schema.multipleOf === "number" && schema.multipleOf > 0
      && Math.abs(value / schema.multipleOf - Math.round(value / schema.multipleOf)) > 1e-10) {
      errors.push(path + " must be a multiple of [" + schema.multipleOf + "]");
    }
  }

  if (Array.isArray(schema.allOf)) for (const nested of schema.allOf) errors.push(...schemaErrors(nested, value, path));
  if (Array.isArray(schema.anyOf) && !schema.anyOf.some((nested) => schemaErrors(nested, value, path).length === 0)) {
    errors.push(path + " does not match any allowed schema");
  }
  if (Array.isArray(schema.oneOf) && schema.oneOf.filter((nested) => schemaErrors(nested, value, path).length === 0).length !== 1) {
    errors.push(path + " must match exactly one schema");
  }
  if (schema.not !== undefined && schemaErrors(schema.not, value, path).length === 0) errors.push(path + " matches a disallowed schema");
  if (schema.if !== undefined) {
    const branch = schemaErrors(schema.if, value, path).length === 0 ? schema.then : schema.else;
    if (branch !== undefined) errors.push(...schemaErrors(branch, value, path));
  }
  return errors;
}

export function validateSearchApplicationDefinition(application: SearchApplicationDefinition): void {
  if (!application.name.trim()) throw badRequest("search application name cannot be blank");
  if (!Array.isArray(application.indices) || application.indices.some((index) => typeof index !== "string" || index.length === 0)) {
    throw badRequest("search application requires an [indices] array of non-empty strings");
  }
  if (!Number.isSafeInteger(application.updated_at_millis) || application.updated_at_millis < 0) {
    throw badRequest("search application [updated_at_millis] must be a non-negative integer");
  }
  if (application.template === null || application.template === undefined) return;
  const template = objectValue(application.template);
  if (!template) throw badRequest("search application [template] must be an object or null");
  const unknown = Object.keys(template).find((key) => key !== "script" && key !== "dictionary");
  if (unknown) throw badRequest("unknown search application template field [" + unknown + "]");
  if (template.script === undefined || template.script === null) {
    throw badRequest("search application template requires a [script]");
  }
  {
    const script = objectValue(template.script);
    if (!script) throw badRequest("search application template [script] must be an object");
    if (script.lang !== undefined && script.lang !== "mustache") throw badRequest("search application templates support only the [mustache] language");
    if (script.id !== undefined || script.file !== undefined) throw badRequest("search application templates require an inline [source]");
    if (typeof script.source !== "string" && !objectValue(script.source)) throw badRequest("search application template [script] requires [source]");
    if (script.params !== undefined && !objectValue(script.params)) throw badRequest("search application template [script.params] must be an object");
    const options = objectValue(script.options);
    if (script.options !== undefined && (!options || Object.values(options).some((value) => typeof value !== "string"))) {
      throw badRequest("search application template [script.options] must be an object of strings");
    }
    const unknownScriptField = Object.keys(script).find((key) => !["lang", "source", "params", "options"].includes(key));
    if (unknownScriptField) throw badRequest("unknown search application script field [" + unknownScriptField + "]");
  }
  if (template.dictionary !== undefined) checkSchema(template.dictionary, "dictionary");
}

export function renderSearchApplicationQuery(
  application: SearchApplicationDefinition,
  queryParams: Record<string, unknown> = {},
): Record<string, unknown> {
  const template = application.template ?? defaultTemplate;
  const script = template.script ?? defaultTemplate.script!;
  const mergedParams = { ...(script.params ?? {}), ...queryParams };
  if (template.dictionary !== undefined) {
    const errors = schemaErrors(template.dictionary, queryParams, "params");
    if (errors.length > 0) throw badRequest("search application template parameters failed dictionary validation: " + errors.slice(0, 10).join("; "));
  }
  return renderSearchTemplateSource(script.source, mergedParams);
}
