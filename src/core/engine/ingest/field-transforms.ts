import { stripIngestHtml } from "../../html-strip.js";
import type { DocumentSource } from "../../types.js";
import { ingestJavaTypeName, parseIngestByteSize } from "../ingest-documents.js";
import { getFieldValue, removeFieldValue, setFieldValue } from "../fields.js";
import { fail, type DocumentProcessor } from "./processor.js";

export const dotExpanderProcessor: DocumentProcessor = ({ source, config, field }) => {
  const target = field;
  if (!target) return fail("processor [dot_expander] requires a field");
  const path = typeof config.path === "string" ? config.path : undefined;
  const override = config.override === true;
  let map: DocumentSource = source;
  if (path !== undefined) {
    if (path.length === 0) return fail("path cannot be empty");
    const pathValue = getFieldValue(source, path);
    if (pathValue === undefined || pathValue === null || typeof pathValue !== "object" || Array.isArray(pathValue)) {
      if (pathValue === undefined) return fail(`field [${path}] not present as part of path [${path}]`);
      return fail(`field [${path}] of type [${Array.isArray(pathValue) ? "list" : typeof pathValue}] cannot be cast to a map`);
    }
    map = pathValue as DocumentSource;
  }
  const appendFieldValue = (destination: string, valueToAppend: unknown): void => {
    const values = Array.isArray(valueToAppend) ? valueToAppend : [valueToAppend];
    if (values.length === 0) return;
    const existing = getFieldValue(source, destination);
    const combined = existing === undefined ? [] : Array.isArray(existing) ? existing : [existing];
    setFieldValue(source, destination, [...combined, ...values]);
  };
  const expandDot = (pathToExpand: string, fieldName: string): void => {
    if (!Object.hasOwn(map, fieldName)) return;
    const existing = getFieldValue(source, pathToExpand);
    if (existing !== undefined) {
      const expandedValue = map[fieldName];
      delete map[fieldName];
      if (override) setFieldValue(source, pathToExpand, expandedValue);
      else appendFieldValue(pathToExpand, expandedValue);
      return;
    }
    for (let index = pathToExpand.indexOf("."); index !== -1; index = pathToExpand.indexOf(".", index + 1)) {
      const partialPath = pathToExpand.slice(0, index);
      const partialValue = getFieldValue(source, partialPath);
      if (partialValue === undefined) break;
      if (partialValue === null || typeof partialValue !== "object" || Array.isArray(partialValue)) {
        return fail(`cannot expand [${pathToExpand}], because [${partialPath}] is not an object field, but a value field`);
      }
    }
    const expandedValue = map[fieldName];
    delete map[fieldName];
    setFieldValue(source, pathToExpand, expandedValue);
  };
  if (target === "*") {
    for (const key of Object.keys(map)) {
      if (key.indexOf(".") > 0) expandDot(path === undefined ? key : `${path}.${key}`, key);
    }
  } else {
    expandDot(path === undefined ? target : `${path}.${target}`, target);
  }
};

export const setProcessor: DocumentProcessor = ({ source, config, requiredField }) => {
  const target = requiredField();
  if (config.override === false && getFieldValue(source, target) !== undefined) return;
  const rawValue = config.copy_from === undefined ? config.value : getFieldValue(source, String(config.copy_from));
  if (rawValue === undefined) return fail(`processor [set] has no value for field [${target}]`);
  const output = typeof rawValue === "string"
    ? rawValue.replace(/\{\{([^{}]+)\}\}/g, (_match, path: string) => String(getFieldValue(source, path.trim()) ?? ""))
    : rawValue;
  setFieldValue(source, target, output);
};

export const removeProcessor: DocumentProcessor = ({ source, config, requiredField }) => {
  const fields = Array.isArray(config.field) ? config.field.map(String) : [requiredField()];
  for (const target of fields) {
    if (!removeFieldValue(source, target) && config.ignore_missing !== true) return fail(`field [${target}] not present as part of path [${target}]`);
  }
};

export const renameProcessor: DocumentProcessor = ({ source, config, value, requiredField }) => {
  const target = requiredField();
  if (value === undefined) {
    if (config.ignore_missing !== true) return fail(`field [${target}] not present as part of path [${target}]`);
    return;
  }
  const destination = String(config.target_field ?? "");
  if (!destination) return fail("processor [rename] requires target_field");
  removeFieldValue(source, target);
  setFieldValue(source, destination, value);
};

export const appendProcessor: DocumentProcessor = ({ source, config, requiredField }) => {
  const target = requiredField();
  const additions = Array.isArray(config.value) ? config.value : [config.value];
  const current = getFieldValue(source, target);
  setFieldValue(source, target, current === undefined ? additions : [...(Array.isArray(current) ? current : [current]), ...additions]);
};

export const convertProcessor: DocumentProcessor = ({ source, config, value, requiredField }) => {
  const target = requiredField();
  if (value === undefined) return fail(`field [${target}] not present as part of path [${target}]`);
  const convert = (entry: unknown): unknown => {
    const type = String(config.type ?? "");
    if (type === "string") return String(entry);
    if (type === "boolean") {
      if (entry === true || entry === false) return entry;
      if (entry === "true" || entry === "1" || entry === 1) return true;
      if (entry === "false" || entry === "0" || entry === 0) return false;
      return fail(`cannot convert [${String(entry)}] to boolean`);
    }
    if (["integer", "long", "float", "double"].includes(type)) {
      const number = Number(entry);
      if (!Number.isFinite(number)) return fail(`cannot convert [${String(entry)}] to ${type}`);
      return type === "integer" || type === "long" ? Math.trunc(number) : number;
    }
    return fail(`unsupported convert type [${type}]`);
  };
  setFieldValue(source, target, Array.isArray(value) ? value.map(convert) : convert(value));
};

export const transformString: DocumentProcessor = ({ source, config, name, value, requiredField }) => {
  const target = requiredField();
  if (config.ignore_missing !== undefined && config.ignore_missing !== null && typeof config.ignore_missing !== "boolean") {
    return fail("[ignore_missing] must be a boolean");
  }
  if (config.target_field !== undefined && config.target_field !== null && typeof config.target_field !== "string") {
    return fail("[target_field] must be a string");
  }
  if (value === undefined || value === null) {
    if (config.ignore_missing === true) return;
    return fail(`field [${target}] is null, cannot process it.`);
  }
  const targetField = typeof config.target_field === "string" ? config.target_field : target;
  const transform = (entry: unknown): unknown => {
    if (typeof entry !== "string") {
      return fail(`value [${String(entry)}] of type [${ingestJavaTypeName(entry)}] in list field [${target}] cannot be cast to [java.lang.String]`);
    }
    if (name === "lowercase") return entry.toLowerCase();
    if (name === "uppercase") return entry.toUpperCase();
    if (name === "trim") return entry.trim();
    if (name === "html_strip") return stripIngestHtml(entry);
    if (name === "bytes") return parseIngestByteSize(entry, target);
    try {
      return decodeURIComponent(entry.replace(/\+/gu, " "));
    } catch {
      return fail(`field [${target}] contains an invalid URL-encoded value`);
    }
  };
  if (Array.isArray(value)) {
    setFieldValue(source, targetField, value.map(transform));
  } else if (typeof value !== "string") {
    return fail(`field [${target}] of type [${ingestJavaTypeName(value)}] cannot be cast to [java.lang.String]`);
  } else {
    setFieldValue(source, targetField, transform(value));
  }
};

export const sortProcessor: DocumentProcessor = ({ source, config, value, requiredField }) => {
  const target = requiredField();
  if (value === undefined) return fail(`field [${target}] not present as part of path [${target}]`);
  if (value === null) return fail(`field [${target}] is null, cannot sort.`);
  if (!Array.isArray(value)) {
    return fail(`field [${target}] of type [${ingestJavaTypeName(value)}] cannot be cast to [java.util.List]`);
  }
  const compare = (left: unknown, right: unknown): number => {
    if (typeof left !== typeof right || !["string", "number", "boolean"].includes(typeof left)) {
      return fail(`values in field [${target}] cannot be compared`);
    }
    if (left === right) return 0;
    if (typeof left === "string" && typeof right === "string") return left < right ? -1 : 1;
    if (typeof left === "number" && typeof right === "number") return left < right ? -1 : 1;
    if (typeof left === "boolean" && typeof right === "boolean") return left ? 1 : -1;
    return 0;
  };
  const order = config.order ?? "asc";
  if (order !== "asc" && order !== "desc") return fail("[order] must be [asc] or [desc]");
  const sorted = [...value].sort((left, right) => (order === "asc" ? 1 : -1) * compare(left, right));
  setFieldValue(source, typeof config.target_field === "string" ? config.target_field : target, sorted);
};

export const gsubProcessor: DocumentProcessor = ({ source, config, value, requiredField }) => {
  const target = requiredField();
  if (typeof value !== "string") return fail(`field [${target}] must be a string for processor [gsub]`);
  const pattern = new RegExp(String(config.pattern ?? ""), "g");
  setFieldValue(source, target, value.replace(pattern, String(config.replacement ?? "")));
};

export const splitProcessor: DocumentProcessor = ({ source, config, value, requiredField }) => {
  const target = requiredField();
  if (typeof value !== "string") return fail(`field [${target}] must be a string for processor [split]`);
  setFieldValue(source, String(config.target_field ?? target), value.split(String(config.separator ?? ",")));
};

export const joinProcessor: DocumentProcessor = ({ source, config, value, requiredField }) => {
  const target = requiredField();
  if (!Array.isArray(value)) return fail(`field [${target}] must be an array for processor [join]`);
  setFieldValue(source, String(config.target_field ?? target), value.join(String(config.separator ?? ",")));
};
