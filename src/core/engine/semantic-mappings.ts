import { badRequest } from "../errors.js";
import { clone, objectRecord } from "./fields.js";

export function semanticTextMappings(mappings: Record<string, unknown>): Array<{ path: string; mapping: Record<string, unknown>; nested: boolean }> {
  const found: Array<{ path: string; mapping: Record<string, unknown>; nested: boolean }> = [];
  const visit = (current: Record<string, unknown>, prefix = "", nested = false): void => {
    const properties = objectRecord(current.properties) ?? {};
    for (const [name, rawMapping] of Object.entries(properties)) {
      const mapping = objectRecord(rawMapping);
      if (!mapping) continue;
      const path = prefix ? `${prefix}.${name}` : name;
      if (mapping.type === "semantic_text") found.push({ path, mapping, nested });
      if (objectRecord(mapping.properties)) visit(mapping, path, nested || mapping.type === "nested");
    }
  };
  visit(mappings);
  return found;
}

export function semanticFieldMappings(mappings: Record<string, unknown>): Array<{
  path: string;
  mapping: Record<string, unknown>;
  nested: boolean;
  subobjectsDisabled: boolean;
}> {
  const found: Array<{ path: string; mapping: Record<string, unknown>; nested: boolean; subobjectsDisabled: boolean }> = [];
  const visit = (
    current: Record<string, unknown>,
    prefix = "",
    nested = false,
    parentSubobjectsDisabled = false,
  ): void => {
    const subobjectsDisabled = parentSubobjectsDisabled || current.subobjects === false;
    const properties = objectRecord(current.properties) ?? {};
    for (const [name, rawMapping] of Object.entries(properties)) {
      const mapping = objectRecord(rawMapping);
      if (!mapping) continue;
      const path = prefix ? `${prefix}.${name}` : name;
      if (mapping.type === "semantic") found.push({ path, mapping, nested, subobjectsDisabled });
      if (objectRecord(mapping.properties)) {
        visit(mapping, path, nested || mapping.type === "nested", subobjectsDisabled);
      }
    }
  };
  visit(mappings);
  return found;
}

export function validateSemanticTextMappings(mappings: Record<string, unknown>): void {
  for (const { path, mapping, nested } of semanticTextMappings(mappings)) {
    if (nested) throw badRequest(`semantic_text field [${path}] must not be inside a nested object`);
    for (const key of ["inference_id", "search_inference_id"] as const) {
      const value = mapping[key];
      if (value !== undefined && (typeof value !== "string" || value.trim().length === 0)) {
        throw badRequest(`semantic_text field [${path}] [${key}] must be a non-empty string`);
      }
    }
    if (mapping.chunking_settings !== undefined && !objectRecord(mapping.chunking_settings)) {
      throw badRequest(`semantic_text field [${path}] [chunking_settings] must be an object`);
    }
    if (mapping.index_options !== undefined && !objectRecord(mapping.index_options)) {
      throw badRequest(`semantic_text field [${path}] [index_options] must be an object`);
    }
  }
  validateSemanticMappings(mappings);
}

function validateSemanticMappings(mappings: Record<string, unknown>): void {
  for (const { path, mapping, nested, subobjectsDisabled } of semanticFieldMappings(mappings)) {
    if (nested) throw badRequest(`semantic field [${path}] must not be inside a nested object`);
    if (subobjectsDisabled) throw badRequest(`semantic field [${path}] must not be inside an object with [subobjects: false]`);
    for (const key of ["inference_id", "search_inference_id"] as const) {
      const value = mapping[key];
      if (key === "inference_id" && (typeof value !== "string" || value.trim().length === 0)) {
        throw badRequest(`semantic field [${path}] requires a non-empty [inference_id]`);
      }
      if (key === "search_inference_id" && value !== undefined && (typeof value !== "string" || value.trim().length === 0)) {
        throw badRequest(`semantic field [${path}] [search_inference_id] must be a non-empty string`);
      }
    }
    if (mapping.chunking_settings !== undefined && !objectRecord(mapping.chunking_settings)) {
      throw badRequest(`semantic field [${path}] [chunking_settings] must be an object`);
    }
    if (mapping.index_options !== undefined && !objectRecord(mapping.index_options)) {
      throw badRequest(`semantic field [${path}] [index_options] must be an object`);
    }
    const indexOptions = objectRecord(mapping.index_options) ?? {};
    const unsupported = Object.keys(indexOptions).find((key) => key !== "dense_vector");
    if (unsupported) throw badRequest(`semantic field [${path}] [index_options] does not support [${unsupported}]`);
    if (indexOptions.dense_vector !== undefined && !objectRecord(indexOptions.dense_vector)) {
      throw badRequest(`semantic field [${path}] [index_options.dense_vector] must be an object`);
    }
  }
  const dynamicTemplates = mappings.dynamic_templates;
  const containsSemanticMapping = (value: unknown): boolean => {
    if (Array.isArray(value)) return value.some(containsSemanticMapping);
    const object = objectRecord(value);
    if (!object) return false;
    if (object.type === "semantic") return true;
    return Object.values(object).some(containsSemanticMapping);
  };
  if (containsSemanticMapping(dynamicTemplates)) {
    throw badRequest("semantic fields cannot be created by a dynamic template");
  }
}

export function semanticTextChunkingSettings(fieldSettings: unknown, endpointSettings: unknown): Record<string, unknown> {
  const input = objectRecord(fieldSettings) ?? objectRecord(endpointSettings) ?? {};
  const settings = { ...input };
  const strategyValue = settings.strategy ?? settings.type ?? "sentence";
  delete settings.type;
  if (typeof strategyValue !== "string") throw badRequest("semantic_text [chunking_settings.strategy] must be a string");
  settings.strategy = strategyValue;
  if (strategyValue === "none") return { strategy: "none" };
  if (strategyValue === "sentence") {
    settings.max_chunk_size ??= 250;
    settings.sentence_overlap ??= 1;
  } else if (strategyValue === "word") {
    settings.max_chunk_size ??= 250;
    settings.overlap ??= 1;
  }
  return settings;
}

export function semanticTextValues(value: unknown): string[] {
  if (Array.isArray(value)) return value.flatMap(semanticTextValues);
  if (value === null || value === undefined) return [];
  if (typeof value !== "string") throw badRequest("semantic_text fields accept only string values");
  return [value];
}

export function semanticFieldValues(value: unknown): unknown[] {
  if (Array.isArray(value)) return value.flatMap(semanticFieldValues);
  if (value === null || value === undefined) return [];
  if (typeof value === "string") return [value];
  const object = objectRecord(value);
  if (!object || typeof object.type !== "string" || typeof object.value !== "string") {
    throw badRequest("semantic fields accept strings or objects with string [type] and [value] fields");
  }
  if (!new Set(["text", "image", "audio", "video", "pdf"]).has(object.type.toLowerCase())) {
    throw badRequest(`semantic field input type [${object.type}] is unsupported`);
  }
  return [clone(object)];
}

export function semanticFieldInferenceInput(value: unknown): Record<string, unknown> {
  return {
    content: typeof value === "string"
      ? { type: "text", format: "text", value }
      : clone(value),
  };
}
