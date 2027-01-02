import { filterJsonNumberTokens, jsonNumberTokensFor } from "../../json-number-tokens.js";
import { fingerprintIngestFields, ingestDateIndexName } from "../../ingest-processors.js";
import { asAliasOptions, getFieldValue, setFieldValue } from "../fields.js";
import { fail, type DocumentProcessor } from "./processor.js";

export const dateIndexNameProcessor: DocumentProcessor = ({ source, config, value, requiredField }) => {
  const target = requiredField();
  if (value === undefined || value === null) return fail(`field [${target}] is null, cannot process it.`);
  const dateFormats = config.date_formats === undefined
    ? ["yyyy-MM-dd'T'HH:mm:ss.SSSXX"]
    : Array.isArray(config.date_formats) && config.date_formats.every((entry) => typeof entry === "string")
      ? config.date_formats as string[]
      : undefined;
  if (!dateFormats?.length) return fail("processor [date_index_name] [date_formats] must be a non-empty array of strings");
  const timezone = typeof config.timezone === "string" ? config.timezone : "UTC";
  const renderTemplate = (template: string): string => template.replace(/\{\{([^{}]+)\}\}/gu, (_match, path: string) => String(getFieldValue(source, path.trim()) ?? ""));
  const dateRounding = typeof config.date_rounding === "string" ? renderTemplate(config.date_rounding) : "";
  if (!dateRounding) return fail("processor [date_index_name] requires [date_rounding]");
  const indexNameFormat = renderTemplate(typeof config.index_name_format === "string" ? config.index_name_format : "yyyy-MM-dd");
  const prefixTemplate = renderTemplate(typeof config.index_name_prefix === "string" ? config.index_name_prefix : "");
  try {
    new Intl.DateTimeFormat("en-US", { timeZone: timezone });
    const targetIndex = ingestDateIndexName(value, dateFormats, dateRounding, indexNameFormat, timezone, prefixTemplate);
    const metadata = asAliasOptions(source._ingest) ?? {};
    metadata.index = targetIndex;
    source._ingest = metadata;
  } catch (error) {
    return fail(error instanceof Error ? error.message : String(error));
  }
};

export const rerouteProcessor: DocumentProcessor = ({ source, config }) => {
  const destination = config.destination;
  if (destination !== undefined) {
    if (typeof destination !== "string") return fail("processor [reroute] [destination] must be a string");
    if (config.type !== undefined || config.dataset !== undefined || config.namespace !== undefined) {
      return fail("processor [reroute] [destination] cannot be combined with [type], [dataset], or [namespace]");
    }
    const metadata = asAliasOptions(source._ingest) ?? {};
    metadata.index = destination;
    metadata.rerouted = true;
    source._ingest = metadata;
    return;
  }
  const metadata = asAliasOptions(source._ingest) ?? {};
  const currentIndex = typeof metadata.index === "string" ? metadata.index : "";
  const firstDash = currentIndex.indexOf("-");
  const secondDash = firstDash < 0 ? -1 : currentIndex.indexOf("-", firstDash + 1);
  if (firstDash < 0 || secondDash < 0) {
    return fail(`invalid data stream name: [${currentIndex}]; must follow naming scheme <type>-<dataset>-<namespace>`);
  }
  const fallback = {
    type: currentIndex.slice(0, firstDash),
    dataset: currentIndex.slice(firstDash + 1, secondDash),
    namespace: currentIndex.slice(secondDash + 1),
  };
  const readDataStreamPart = (part: "type" | "dataset" | "namespace"): string => {
    const raw = config[part];
    const sources = raw === undefined ? [`{{data_stream.${part}}}`] : Array.isArray(raw) ? raw : [raw];
    for (const sourceValue of sources) {
      if (typeof sourceValue !== "string") return fail(`processor [reroute] [${part}] values must be strings`);
      let resolved: string | undefined;
      let isFieldReference = false;
      if (sourceValue.startsWith("{{") && sourceValue.endsWith("}}")) {
        isFieldReference = true;
        let fieldReference = sourceValue.slice(2, -2).trim();
        if (fieldReference.startsWith("{") && fieldReference.endsWith("}")) fieldReference = fieldReference.slice(1, -1).trim();
        const fieldValue = getFieldValue(source, fieldReference) ?? source[fieldReference];
        if (fieldValue === undefined || fieldValue === null) continue;
        if (typeof fieldValue !== "string") return fail(`field [${fieldReference}] of type [${typeof fieldValue}] cannot be cast to a string`);
        resolved = fieldValue;
      } else {
        if (sourceValue.includes("{{") || sourceValue.includes("}}")) return fail(`invalid field reference [${sourceValue}] for processor [reroute]`);
        resolved = sourceValue;
      }
      const disallowed = part === "namespace" ? /[\\/*?"<>| ,#:]/gu : /[\\/*?"<>| ,#:-]/gu;
      const sanitized = resolved.toLowerCase().slice(0, 100).replace(disallowed, "_");
      if (!isFieldReference && sanitized !== resolved) return fail(`processor [reroute] [${part}] value [${resolved}] contains disallowed characters`);
      return isFieldReference ? sanitized : resolved;
    }
    return fallback[part];
  };
  try {
    const parts = {
      type: readDataStreamPart("type"),
      dataset: readDataStreamPart("dataset"),
      namespace: readDataStreamPart("namespace"),
    };
    const targetIndex = `${parts.type}-${parts.dataset}-${parts.namespace}`;
    const setDataStreamField = (path: string, fieldValue: string): void => {
      if (Object.hasOwn(source, path)) source[path] = fieldValue;
      else setFieldValue(source, path, fieldValue);
    };
    setDataStreamField("data_stream.type", parts.type);
    setDataStreamField("data_stream.dataset", parts.dataset);
    setDataStreamField("data_stream.namespace", parts.namespace);
    if (getFieldValue(source, "event.dataset") !== undefined || Object.hasOwn(source, "event.dataset")) {
      setDataStreamField("event.dataset", parts.dataset);
    }
    metadata.index = targetIndex;
    metadata.rerouted = true;
    source._ingest = metadata;
  } catch (error) {
    return fail(error instanceof Error ? error.message : String(error));
  }
};

export const fingerprintProcessor: DocumentProcessor = ({ source, config }) => {
  const rawFields = config.fields;
  if (!Array.isArray(rawFields) || !rawFields.every((entry) => typeof entry === "string")) {
    return fail("[fields] must be an array of strings");
  }
  if (rawFields.length === 0) return fail("[fields] must specify at least one field");
  for (const property of ["target_field", "salt", "method"] as const) {
    if (Object.hasOwn(config, property) && typeof config[property] !== "string") {
      return fail(`[${property}] must be a string`);
    }
  }
  if (Object.hasOwn(config, "ignore_missing") && typeof config.ignore_missing !== "boolean") {
    return fail("[ignore_missing] must be a boolean");
  }
  const method = typeof config.method === "string" ? config.method : "SHA-1";
  const supportedMethods = ["MD5", "SHA-1", "SHA-256", "SHA-512", "MurmurHash3"];
  if (!supportedMethods.includes(method)) {
    return fail(`[${method}] must be one of the supported hash methods [${supportedMethods.join(", ")}]`);
  }
  const values: Array<{ field: string; value: unknown }> = [];
  for (const sourceField of [...rawFields as string[]].sort()) {
    const sourceValue = getFieldValue(source, sourceField);
    if (sourceValue === undefined || sourceValue === null) {
      if (config.ignore_missing === true) continue;
      return fail(`missing field [${sourceField}] when calculating fingerprint`);
    }
    values.push({ field: sourceField, value: sourceValue });
  }
  if (values.length === 0) return;
  const targetField = typeof config.target_field === "string" ? config.target_field : "fingerprint";
  const salt = typeof config.salt === "string" ? config.salt : "";
  try {
    const numberTokens = filterJsonNumberTokens(source, jsonNumberTokensFor(source));
    setFieldValue(source, targetField, fingerprintIngestFields(values, method, salt, numberTokens));
  } catch (error) {
    return fail(error instanceof Error ? error.message : String(error));
  }
};
