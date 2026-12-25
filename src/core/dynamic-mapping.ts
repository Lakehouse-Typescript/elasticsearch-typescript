import { dateFieldFormats } from "./date-query.js";
import { ApiError } from "./errors.js";
import { expandDottedKeys, isObjectMapping } from "./indexed-source.js";
import { parseIngestDateValue } from "./ingest-processors.js";
import { jsonNumberTokensFor } from "./json-number-tokens.js";
import { ownValue } from "./safe-path.js";
import type { DocumentSource } from "./types.js";

type JsonObject = Record<string, unknown>;
type MatchType = "string" | "long" | "double" | "boolean" | "date" | "object";

const defaultDateFormats = ["strict_date_optional_time", "yyyy/MM/dd HH:mm:ss||yyyy/MM/dd||epoch_millis"];
const isoDate = /^\d{4}-\d{2}(?:-\d{2}(?:T.*)?)?$/;

function asObject(value: unknown): JsonObject | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as JsonObject : undefined;
}

function assign(target: JsonObject, key: string, value: unknown): void {
  if (key === "__proto__") Object.defineProperty(target, key, { configurable: true, enumerable: true, value, writable: true });
  else target[key] = value;
}

function mappingError(reason: string): ApiError {
  return new ApiError(400, "mapper_parsing_exception", `Failed to parse mapping: ${reason}`);
}

interface DynamicTemplate {
  matches: (type: MatchType, name: string, path: string) => boolean;
  mapping?: JsonObject;
  runtime?: JsonObject;
}

function patternList(value: unknown): string[] {
  return value === undefined ? [] : [value].flat().map(String);
}

function patternMatcher(value: unknown, regex: boolean): ((text: string) => boolean) | undefined {
  const patterns = patternList(value).map((pattern) => new RegExp(regex
    ? `^(?:${pattern})$`
    : `^${pattern.replace(/[.+?^${}()|[\]\\]/g, "\\$&").replaceAll("*", "[^]*")}$`));
  return patterns.length === 0 ? undefined : (text) => patterns.some((pattern) => pattern.test(text));
}

function compileTemplate(name: string, definition: JsonObject): DynamicTemplate {
  const patternKind = String(definition.match_pattern ?? "simple");
  if (patternKind !== "simple" && patternKind !== "regex") {
    throw mappingError(`No matching pattern matched on [${patternKind}]`);
  }
  let conditions: Array<[((text: string) => boolean) | undefined, boolean, boolean]>;
  try {
    const regex = patternKind === "regex";
    conditions = [
      [patternMatcher(definition.match, regex), false, true], [patternMatcher(definition.unmatch, regex), false, false],
      [patternMatcher(definition.path_match, regex), true, true], [patternMatcher(definition.path_unmatch, regex), true, false],
    ];
  } catch {
    throw mappingError(`Pattern of type [regex] is invalid. Cannot create dynamic template [${name}].`);
  }
  const types = patternList(definition.match_mapping_type).filter((type) => type !== "*");
  const excludedTypes = patternList(definition.unmatch_mapping_type);
  return {
    matches: (type, field, path) => (types.length === 0 || types.includes(type))
      && !excludedTypes.includes(type) && !excludedTypes.includes("*")
      && conditions.every(([matches, onPath, expected]) => !matches || matches(onPath ? path : field) === expected),
    ...(definition.runtime === undefined
      ? { mapping: asObject(definition.mapping) ?? {} }
      : { runtime: asObject(definition.runtime) ?? {} }),
  };
}

function dynamicTemplates(mappings: JsonObject): DynamicTemplate[] {
  if (mappings.dynamic_templates === undefined || mappings.dynamic_templates === null) return [];
  const syntaxError = (): ApiError => mappingError("Dynamic template syntax error. An array of named objects is expected.");
  if (!Array.isArray(mappings.dynamic_templates)) throw syntaxError();
  return mappings.dynamic_templates.map((entry) => {
    const [[name, value] = [], ...others] = Object.entries(asObject(entry) ?? {});
    const definition = asObject(value);
    if (name === undefined || !definition || others.length > 0) throw syntaxError();
    if (definition.mapping === undefined && definition.runtime === undefined) {
      throw mappingError(`template [${name}] must have either mapping or runtime set`);
    }
    return compileTemplate(name, definition);
  });
}

interface DynamicSettings {
  templates: DynamicTemplate[];
  dateFormats: string[];
  numericDetection: boolean;
}

const dynamicSettings = new WeakMap<JsonObject, DynamicSettings>();

function settingsFor(mappings: JsonObject): DynamicSettings {
  let settings = dynamicSettings.get(mappings);
  if (!settings) {
    settings = {
      templates: dynamicTemplates(mappings),
      dateFormats: String(mappings.date_detection ?? true) === "false" ? []
        : mappings.dynamic_date_formats === undefined ? defaultDateFormats : patternList(mappings.dynamic_date_formats),
      numericDetection: String(mappings.numeric_detection ?? false) === "true",
    };
    dynamicSettings.set(mappings, settings);
  }
  return settings;
}

interface InferenceContext {
  source: DocumentSource;
  settings: DynamicSettings;
  runtime: JsonObject;
  addedFields: string[];
  copies: Array<{ targets: string[]; value: unknown }>;
}

interface DetectedType {
  type: MatchType;
  format?: string;
}

/** JSON writes `10.0` for a double, which a parsed number no longer shows. */
function isDecimalToken(path: string, context: InferenceContext): boolean {
  const tokens = jsonNumberTokensFor(context.source);
  return /[.eE]/.test(tokens && ownValue(tokens, path)?.[0] || "");
}

function detectType(value: unknown, path: string, context: InferenceContext): DetectedType | undefined {
  if (typeof value === "boolean") return { type: "boolean" };
  if (typeof value === "number") return { type: Number.isInteger(value) && !isDecimalToken(path, context) ? "long" : "double" };
  if (typeof value === "object") return { type: "object" };
  if (typeof value !== "string") return undefined;
  const number = value.trim() === "" ? Number.NaN : Number(value);
  if (Number.isFinite(number)) {
    return { type: !context.settings.numericDetection ? "string" : /^[+-]?\d+$/.test(value) ? "long" : "double" };
  }
  for (const format of context.settings.dateFormats) {
    if (format === defaultDateFormats[0] && !isoDate.test(value)) continue;
    if (parseIngestDateValue(value, dateFieldFormats(format), "UTC", "en", true)) {
      return { type: "date", ...(format === defaultDateFormats[0] ? {} : { format }) };
    }
  }
  return { type: "string" };
}

function defaultMapping({ type, format }: DetectedType, runtime: boolean): JsonObject {
  if (type === "string") {
    return runtime ? { type: "keyword" } : { type: "text", fields: { keyword: { type: "keyword", ignore_above: 256 } } };
  }
  if (type === "double") return { type: runtime ? "double" : "float" };
  return { type, ...(format === undefined ? {} : { format }) };
}

/** Fills `{name}` and `{dynamic_type}` into the mapping of a dynamic template. */
function templateMapping(value: unknown, name: string, type: string): unknown {
  if (typeof value === "string") return value.replaceAll("{name}", name).replaceAll("{dynamic_type}", type).replaceAll("{dynamicType}", type);
  if (Array.isArray(value)) return value.map((entry) => templateMapping(entry, name, type));
  const object = asObject(value);
  return object
    ? Object.fromEntries(Object.entries(object).map(([key, entry]) => [templateMapping(key, name, type) as string, templateMapping(entry, name, type)]))
    : value;
}

function createField(value: unknown, name: string, path: string, dynamic: string, context: InferenceContext): JsonObject | undefined {
  const values = Array.isArray(value) ? value.flat(Number.POSITIVE_INFINITY) as unknown[] : [value];
  if (Array.isArray(value) && value.length >= 128 && value.length <= 4096
    && value.every((entry) => typeof entry === "number" && Number.isFinite(entry))) return { type: "dense_vector", dims: value.length };
  const first = values.find((entry) => entry !== null && entry !== undefined);
  const detected = first === undefined ? undefined : detectType(first, path, context);
  if (!detected) return undefined;
  const template = context.settings.templates.find((candidate) => candidate.matches(detected.type, name, path));
  if (!template && dynamic === "strict_allow_templates") throw strictMappingError(name, path);
  const runtime = template ? template.runtime !== undefined : dynamic === "runtime";
  let mapping: JsonObject;
  if (template) {
    const base = defaultMapping(detected, runtime);
    mapping = templateMapping(template.runtime ?? template.mapping, name, String(base.type)) as JsonObject;
    if (mapping.type === undefined && mapping.properties === undefined) mapping = { type: base.type, ...mapping };
    if (detected.format !== undefined && mapping.type === "date" && mapping.format === undefined) mapping.format = detected.format;
  } else if (detected.type === "object") {
    mapping = { type: "object", properties: {} };
  } else mapping = defaultMapping(detected, runtime);
  if (!runtime) return mapping;
  if (detected.type === "object") {
    for (const entry of values) if (asObject(entry)) inferProperties({}, entry as JsonObject, dynamic, path, context);
    return undefined;
  }
  context.runtime = { ...context.runtime, [path]: mapping };
  context.addedFields.push(path);
  return undefined;
}

function strictMappingError(name: string, path: string): ApiError {
  const parent = path === name ? "_doc" : path.slice(0, -name.length - 1);
  return new ApiError(400, "strict_dynamic_mapping_exception",
    `mapping set to strict, dynamic introduction of [${name}] within [${parent}] is not allowed`);
}

function inferProperties(existing: JsonObject, source: JsonObject, dynamic: string, prefix: string, context: InferenceContext): JsonObject {
  let properties = existing;
  const setProperty = (name: string, mapping: JsonObject): void => {
    if (properties === existing) properties = { ...existing };
    assign(properties, name, mapping);
  };
  for (const [name, value] of Object.entries(expandDottedKeys(source, true))) {
    const path = prefix ? `${prefix}.${name}` : name;
    const defined = ownValue(properties, name);
    let mapping = defined === undefined ? undefined : asObject(defined) ?? {};
    const addedBefore = context.addedFields.length;
    if (!mapping) {
      if (dynamic === "false" || Object.hasOwn(context.runtime, path)) continue;
      if (dynamic === "strict") throw strictMappingError(name, path);
      mapping = createField(value, name, path, dynamic, context);
      if (!mapping) continue;
      setProperty(name, mapping);
    }
    if (mapping.copy_to !== undefined) context.copies.push({ targets: patternList(mapping.copy_to), value });
    if (isObjectMapping(mapping) && String(mapping.enabled) !== "false" && value !== null && typeof value === "object") {
      const known = asObject(mapping.properties) ?? {};
      let children = known;
      const childDynamic = String(mapping.dynamic ?? dynamic);
      if (mapping.subobjects === false || mapping.subobjects === "false") continue;
      for (const entry of Array.isArray(value) ? value.flat(Number.POSITIVE_INFINITY) as unknown[] : [value]) {
        const object = asObject(entry);
        if (object) children = inferProperties(children, object, childDynamic, path, context);
      }
      if (children !== known) setProperty(name, { ...mapping, properties: children });
    }
    if (defined === undefined) {
      context.addedFields.length = addedBefore;
      context.addedFields.push(path);
    }
  }
  return properties;
}

function mappedField(properties: JsonObject, path: string): boolean {
  let current: JsonObject | undefined = properties;
  for (const segment of path.split(".")) {
    const field = asObject(current && ownValue(current, segment));
    if (!field) return false;
    current = asObject(field.properties);
  }
  return true;
}

/** Adds the fields that a document introduces to the mapping of its index, like Elasticsearch's dynamic mapping. */
export function inferMappings(mappings: JsonObject, source: DocumentSource): {
  mappings: JsonObject; changed: boolean; addedFields: string[];
} {
  const existing = asObject(mappings.properties) ?? {};
  const existingRuntime = asObject(mappings.runtime) ?? {};
  const context: InferenceContext = {
    source, settings: settingsFor(mappings), runtime: existingRuntime, addedFields: [], copies: [],
  };
  if (mappings.subobjects === false || mappings.enabled === false) return { mappings, changed: false, addedFields: [] };
  const dynamic = String(mappings.dynamic ?? true);
  let properties = inferProperties(existing, source, dynamic, "", context);
  for (const { targets, value } of context.copies.splice(0)) {
    if (value === null || value === undefined) continue;
    for (const target of targets) {
      if (!mappedField(properties, target)) properties = inferProperties(properties, { [target]: value }, dynamic, "", context);
    }
  }
  const changed = properties !== existing || context.runtime !== existingRuntime;
  return changed ? {
    mappings: {
      ...mappings,
      ...(properties === existing ? {} : { properties }),
      ...(context.runtime === existingRuntime ? {} : { runtime: context.runtime }),
    },
    changed,
    addedFields: context.addedFields,
  } : { mappings, changed, addedFields: [] };
}

const fieldTypes = new Set([
  "aggregate_metric_double", "alias", "annotated_text", "binary", "boolean", "byte", "completion", "constant_keyword",
  "counted_keyword", "date", "date_nanos", "date_range", "dense_vector", "double", "double_range", "exponential_histogram",
  "flattened", "float", "float_range", "geo_point", "geo_shape", "half_float", "histogram", "icu_collation_keyword",
  "integer", "integer_range", "ip", "ip_range", "join", "keyword", "long", "long_range", "match_only_text", "murmur3",
  "nested", "object", "passthrough", "pattern_text", "patterned_text", "percolator", "point", "rank_feature", "rank_features",
  "rank_vectors", "scaled_float", "search_as_you_type", "semantic", "semantic_text", "shape", "short", "sparse_vector",
  "tdigest", "text", "token_count", "unsigned_long", "version", "wildcard",
]);
const rootParameters = new Set([
  "properties", "dynamic", "dynamic_templates", "date_detection", "numeric_detection", "dynamic_date_formats", "runtime",
  "enabled", "subobjects",
]);
const dynamicModes = new Set(["true", "false", "strict", "runtime", "strict_allow_templates"]);

function openDottedNames(properties: JsonObject, prefix: string): JsonObject {
  if (!Object.keys(properties).some((name) => name.includes("."))) return properties;
  const opened: JsonObject = {};
  for (const [name, definition] of Object.entries(properties)) {
    const segments = name.split(".");
    if (segments.some((segment) => segment.trim() === "")) throw mappingError(`field name [${name}] cannot contain empty path segments`);
    let mapping = definition;
    for (const segment of segments.slice(1).reverse()) mapping = { properties: { [segment]: mapping } };
    const current = asObject(ownValue(opened, segments[0]!));
    if (current && (!isObjectMapping(current) || !isObjectMapping(asObject(mapping) ?? {}))) {
      throw mappingError(`can't merge a non object mapping [${prefix}${segments[0]}] with an object mapping`);
    }
    assign(opened, segments[0]!, current ? mergeObjectMappings(current, mapping as JsonObject) : mapping);
  }
  return opened;
}

function normalizeProperties(properties: JsonObject, prefix: string): JsonObject {
  let normalized = openDottedNames(properties, prefix);
  for (const [name, value] of Object.entries(normalized)) {
    const path = `${prefix}${name}`;
    const definition = asObject(value);
    if (!definition) throw mappingError(`Expected map for property [fields] on field [${path}] but got a value`);
    const next = normalizeField(definition, name, path);
    if (next === definition) continue;
    if (normalized === properties) normalized = { ...properties };
    assign(normalized, name, next);
  }
  return normalized;
}

function mergeObjectMappings(left: JsonObject, right: JsonObject): JsonObject {
  const properties = { ...asObject(left.properties) };
  for (const [name, value] of Object.entries(asObject(right.properties) ?? {})) {
    const current = asObject(ownValue(properties, name));
    const next = asObject(value);
    assign(properties, name, current && next && isObjectMapping(current) && isObjectMapping(next) ? mergeObjectMappings(current, next) : value);
  }
  return { ...left, ...right, properties };
}

function normalizeField(definition: JsonObject, name: string, path: string): JsonObject {
  const { type } = definition;
  if (type === undefined) {
    if (definition.properties === undefined && !(Object.keys(definition).length === 1 && definition.enabled !== undefined)) {
      throw mappingError(`No type specified for field [${name}]`);
    }
  } else if (!fieldTypes.has(String(type))) {
    throw mappingError(`The mapper type [${String(type)}] declared on field [${name}] does not exist.`
      + " It might have been created within a future version or requires a plugin to be loaded. Check the documentation.");
  }
  if (definition.dynamic !== undefined && !dynamicModes.has(String(definition.dynamic))) {
    throw mappingError(`No enum constant for [dynamic] value [${String(definition.dynamic)}] on field [${name}]`);
  }
  const fields = asObject(definition.fields);
  for (const [child, value] of Object.entries(fields ?? {})) {
    const field = asObject(value);
    if (!field || typeof field.type !== "string") throw mappingError(`no type specified for property [${child}]`);
    normalizeField(field, child, `${path}.${child}`);
  }
  const properties = asObject(definition.properties);
  if (!properties || String(definition.subobjects) === "false") return definition;
  const normalized = normalizeProperties(properties, `${path}.`);
  return normalized === properties ? definition : { ...definition, properties: normalized };
}

/** Checks a mapping that a user defines, and opens dotted field names such as `log.level` into objects. */
export function normalizeMappings(mappings: JsonObject): JsonObject {
  const unsupported = Object.keys(mappings).filter((key) => !rootParameters.has(key) && !key.startsWith("_"));
  if (unsupported.length > 0) {
    throw mappingError(`Root mapping definition has unsupported parameters:  ${
      unsupported.map((key) => `[${key} : ${JSON.stringify(mappings[key])}]`).join(" ")}`);
  }
  if (mappings.dynamic !== undefined && !dynamicModes.has(String(mappings.dynamic))) {
    throw mappingError(`No enum constant for [dynamic] value [${String(mappings.dynamic)}]`);
  }
  dynamicTemplates(mappings);
  const properties = asObject(mappings.properties);
  if (!properties || String(mappings.subobjects) === "false") return mappings;
  const normalized = normalizeProperties(properties, "");
  return normalized === properties ? mappings : { ...mappings, properties: normalized };
}

/** Opens dotted field names in a mapping that an earlier version stored, and leaves everything else alone. */
export function openStoredMapping(mappings: JsonObject): JsonObject {
  const visit = (mapping: JsonObject, prefix: string): JsonObject => {
    const properties = asObject(mapping.properties);
    if (!properties || String(mapping.subobjects) === "false") return mapping;
    let opened = openDottedNames(properties, prefix);
    for (const [name, value] of Object.entries(opened)) {
      const child = asObject(value);
      const next = child && isObjectMapping(child) ? visit(child, `${prefix}${name}.`) : child;
      if (!next || next === child) continue;
      if (opened === properties) opened = { ...properties };
      assign(opened, name, next);
    }
    return opened === properties ? mapping : { ...mapping, properties: opened };
  };
  try {
    return visit(mappings, "");
  } catch {
    return mappings;
  }
}
