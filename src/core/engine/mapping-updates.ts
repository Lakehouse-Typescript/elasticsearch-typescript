import { ApiError, badRequest } from "../errors.js";
import { ownValue } from "../safe-path.js";
import type { DocumentSource } from "../types.js";
import { clone, flattenValues, getFieldValue, objectRecord } from "./fields.js";

export function validateTokenCountMappings(mappings: Record<string, unknown>): void {
  function visitField(fieldMapping: Record<string, unknown>, path: string): void {
    if (fieldMapping.type === "token_count"
      && (typeof fieldMapping.analyzer !== "string" || fieldMapping.analyzer.length === 0)) {
      throw badRequest(`Analyzer must be set for field [${path}] but wasn't.`);
    }
    visit(fieldMapping, path);
    for (const [multiFieldName, rawMultiField] of Object.entries(objectRecord(fieldMapping.fields) ?? {})) {
      const multiField = objectRecord(rawMultiField);
      if (multiField) visitField(multiField, `${path}.${multiFieldName}`);
    }
  }
  function visit(mapping: Record<string, unknown>, prefix = ""): void {
    for (const [name, rawMapping] of Object.entries(objectRecord(mapping.properties) ?? {})) {
      const fieldMapping = objectRecord(rawMapping);
      if (fieldMapping) visitField(fieldMapping, prefix ? `${prefix}.${name}` : name);
    }
  }
  visit(mappings);
}

export function normalizeConstantKeywordMappings(
  mappings: Record<string, unknown>,
  source?: DocumentSource,
): { mappings: Record<string, unknown>; changed: boolean } {
  const updated = clone(mappings);
  let changed = false;
  const visit = (mapping: Record<string, unknown>, prefix = ""): void => {
    for (const [name, rawFieldMapping] of Object.entries(objectRecord(mapping.properties) ?? {})) {
      const fieldMapping = objectRecord(rawFieldMapping);
      if (!fieldMapping) continue;
      visitField(fieldMapping, prefix ? prefix + "." + name : name);
    }
    for (const [name, rawFieldMapping] of Object.entries(objectRecord(mapping.fields) ?? {})) {
      const fieldMapping = objectRecord(rawFieldMapping);
      if (!fieldMapping) continue;
      visitField(fieldMapping, prefix ? prefix + "." + name : name);
    }
  };
  const visitField = (fieldMapping: Record<string, unknown>, path: string): void => {
    if (fieldMapping.type === "constant_keyword") {
      let value: string | undefined;
      if (Object.hasOwn(fieldMapping, "value")) {
        const configured = fieldMapping.value;
        if (typeof configured !== "string" && (typeof configured !== "number" || !Number.isFinite(configured))) {
          throw badRequest("Property [value] on field [" + path + "] must be a number or a string");
        }
        value = String(configured);
        if (fieldMapping.value !== value) {
          fieldMapping.value = value;
          changed = true;
        }
      }
      const raw = source === undefined ? undefined : getFieldValue(source, path);
      if (raw !== undefined) {
        const values = flattenValues(raw).map((entry) => {
          if (entry === null) throw badRequest("[constant_keyword] field [" + path + "] doesn't accept [null] values");
          if (typeof entry !== "string" && typeof entry !== "number" && typeof entry !== "boolean") {
            throw badRequest("[constant_keyword] field [" + path + "] only accepts string or numeric values");
          }
          return String(entry);
        });
        if (values.length > 0) {
          value ??= values[0];
          if (values.some((entry) => entry !== value)) {
            throw badRequest("[constant_keyword] field [" + path + "] only accepts values equal to its mapped value, but got [" + values.find((entry) => entry !== value) + "]");
          }
          if (fieldMapping.value === undefined) {
            fieldMapping.value = value;
            changed = true;
          }
        }
      }
    }
    visit(fieldMapping, path);
  };
  visit(updated);
  return { mappings: updated, changed };
}

export function validateConstantKeywordMappingUpdate(
  previous: Record<string, unknown>,
  updated: Record<string, unknown>,
): void {
  const visit = (current: Record<string, unknown>, next: Record<string, unknown>, prefix = ""): void => {
    for (const [name, rawFieldMapping] of Object.entries(objectRecord(current.properties) ?? {})) {
      const previousField = objectRecord(rawFieldMapping);
      const nextProperties = objectRecord(next.properties) ?? {};
      const updatedField = objectRecord(nextProperties[name]);
      if (previousField?.type === "constant_keyword" && Object.hasOwn(nextProperties, name) && !updatedField) {
        throw badRequest("[constant_keyword] field [" + (prefix ? prefix + "." + name : name) + "] cannot be removed");
      }
      if (!previousField || !updatedField) continue;
      const path = prefix ? prefix + "." + name : name;
      if (previousField.type === "constant_keyword") {
        if (updatedField.type !== "constant_keyword") {
          throw badRequest("[constant_keyword] field [" + path + "] cannot change its mapped field type");
        }
        if (previousField.value !== undefined && String(previousField.value) !== String(updatedField.value)) {
          throw badRequest("[constant_keyword] field [" + path + "] value cannot be changed once it has been set");
        }
      }
      visit(previousField, updatedField, path);
    }
    for (const [name, rawFieldMapping] of Object.entries(objectRecord(current.fields) ?? {})) {
      const previousField = objectRecord(rawFieldMapping);
      const nextFields = objectRecord(next.fields) ?? {};
      const updatedField = objectRecord(nextFields[name]);
      if (previousField?.type === "constant_keyword" && Object.hasOwn(nextFields, name) && !updatedField) {
        throw badRequest("[constant_keyword] field [" + (prefix ? prefix + "." + name : name) + "] cannot be removed");
      }
      if (!previousField || !updatedField) continue;
      const path = prefix ? prefix + "." + name : name;
      if (previousField.type === "constant_keyword") {
        if (updatedField.type !== "constant_keyword") {
          throw badRequest("[constant_keyword] field [" + path + "] cannot change its mapped field type");
        }
        if (previousField.value !== undefined && String(previousField.value) !== String(updatedField.value)) {
          throw badRequest("[constant_keyword] field [" + path + "] value cannot be changed once it has been set");
        }
      }
      visit(previousField, updatedField, path);
    }
  };
  visit(previous, updated);
}

const basicIngestMappingTypes = new Set([
  "text", "keyword", "wildcard", "boolean", "byte", "short", "integer", "long",
  "unsigned_long", "half_float", "float", "double", "scaled_float", "date",
  "date_nanos", "ip", "version", "object", "nested", "flattened",
]);
const basicIngestMappings = new WeakMap<Record<string, unknown>, boolean>();

export function isBasicIngestMapping(mappings: Record<string, unknown>): boolean {
  const cached = basicIngestMappings.get(mappings);
  if (cached !== undefined) return cached;
  const visit = (mapping: Record<string, unknown>): boolean => {
    for (const group of ["properties", "fields"]) {
      const children = objectRecord(mapping[group]);
      if (!children) continue;
      for (const value of Object.values(children)) {
        const child = objectRecord(value);
        if (!child || child.type !== undefined && !basicIngestMappingTypes.has(String(child.type)) || !visit(child)) return false;
      }
    }
    return true;
  };
  const basic = visit(mappings);
  basicIngestMappings.set(mappings, basic);
  return basic;
}

export function validateExistingFieldTypes(previous: Record<string, unknown>, updated: Record<string, unknown>, prefix = ""): void {
  for (const [field, rawPrevious] of Object.entries(previous)) {
    const oldMapping = objectRecord(rawPrevious);
    const newMapping = objectRecord(ownValue(updated, field));
    if (!oldMapping || !newMapping) continue;
    const path = prefix ? `${prefix}.${field}` : field;
    const oldType = oldMapping.type ?? (oldMapping.properties ? "object" : undefined);
    const newType = newMapping.type ?? (newMapping.properties ? "object" : undefined);
    if (oldType !== undefined && newType !== undefined && oldType !== newType) {
      throw new ApiError(400, "illegal_argument_exception", `mapper [${path}] cannot be changed from type [${String(oldType)}] to [${String(newType)}]`);
    }
    for (const section of ["properties", "fields"]) {
      validateExistingFieldTypes(objectRecord(oldMapping[section]) ?? {}, objectRecord(newMapping[section]) ?? {}, path);
    }
  }
}
