import { parseEsqlUriParts } from "../../esql-uri-parts.js";
import { parseEsqlRegisteredDomain } from "../../esql-registered-domain.js";
import { networkDirection } from "../../network-direction.js";
import { communityId } from "../../community-id.js";
import { ingestJavaTypeName } from "../ingest-documents.js";
import { getFieldValue, removeFieldValue, setFieldValue } from "../fields.js";
import { fail, type DocumentProcessor } from "./processor.js";

export const uriPartsProcessor: DocumentProcessor = ({ source, config, value, requiredField }) => {
  const sourceField = requiredField();
  if (value === undefined || value === null) {
    if (config.ignore_missing === true) return;
    return fail(`field [${sourceField}] is null or missing`);
  }
  if (typeof value !== "string") return fail(`field [${sourceField}] must be a string for processor [uri_parts]`);
  let parsed: Record<string, unknown>;
  try {
    parsed = Object.fromEntries(Object.entries(parseEsqlUriParts(value)).filter(([, part]) => part !== null));
  } catch (error) {
    return fail(error instanceof Error ? error.message : String(error));
  }
  if (config.keep_original !== false) parsed.original = value;
  const targetField = typeof config.target_field === "string" ? config.target_field : "url";
  if (config.remove_if_successful === true && targetField !== sourceField) removeFieldValue(source, sourceField);
  setFieldValue(source, targetField, parsed);
};

export const registeredDomainProcessor: DocumentProcessor = ({ source, config, value, requiredField }) => {
  const sourceField = requiredField();
  if (Object.hasOwn(config, "ignore_missing") && typeof config.ignore_missing !== "boolean") {
    return fail("[ignore_missing] must be a boolean");
  }
  if (Object.hasOwn(config, "target_field") && typeof config.target_field !== "string") {
    return fail("[target_field] must be a string");
  }
  const ignoreMissing = config.ignore_missing !== false;
  const targetField = typeof config.target_field === "string" ? config.target_field : "";
  if (value === undefined || value === null) {
    if (ignoreMissing) return;
    return value === undefined
      ? fail(`field [${sourceField}] not present as part of path [${sourceField}]`)
      : fail(`field [${sourceField}] is null`);
  }
  if (typeof value !== "string") {
    return fail(`field [${sourceField}] of type [${ingestJavaTypeName(value)}] cannot be cast to [java.lang.String]`);
  }
  const domainInfo = parseEsqlRegisteredDomain(value);
  if (!domainInfo) {
    if (!ignoreMissing) return fail("unable to set domain information for document");
    return;
  }
  for (const [fieldName, fieldValue] of Object.entries(domainInfo)) {
    if (fieldValue === null) continue;
    setFieldValue(source, targetField ? `${targetField}.${fieldName}` : fieldName, fieldValue);
  }
};

export const communityIdProcessor: DocumentProcessor = ({ source, config }) => {
  const fieldDefaults: Record<string, string> = {
    source_ip: "source.ip",
    source_port: "source.port",
    destination_ip: "destination.ip",
    destination_port: "destination.port",
    iana_number: "network.iana_number",
    transport: "network.transport",
    icmp_type: "icmp.type",
    icmp_code: "icmp.code",
    target_field: "network.community_id",
  };
  for (const [property, defaultValue] of Object.entries(fieldDefaults)) {
    if (Object.hasOwn(config, property) && config[property] !== null && typeof config[property] !== "string") {
      return fail(`[${property}] property isn't a string, but of type [${ingestJavaTypeName(config[property])}]`);
    }
    fieldDefaults[property] = typeof config[property] === "string" ? config[property] as string : defaultValue;
  }
  if (Object.hasOwn(config, "ignore_missing") && typeof config.ignore_missing !== "boolean") {
    return fail("[ignore_missing] property isn't a boolean");
  }
  const ignoreMissing = config.ignore_missing !== false;
  const seedValue = config.seed ?? 0;
  let seed: number;
  try {
    if (typeof seedValue === "number" && Number.isInteger(seedValue)) seed = seedValue;
    else if (typeof seedValue === "string" && /^[+-]?\d+$/u.test(seedValue)) seed = Number(seedValue);
    else throw new Error();
    if (!Number.isSafeInteger(seed)) throw new Error();
  } catch {
    return fail(`[seed] property cannot be converted to an int [${String(seedValue)}]`);
  }
  if (seed < 0 || seed > 65535) return fail("[seed] must be a value between 0 and 65535");

  const readAddress = (fieldName: string): string | null => {
    const fieldValue = getFieldValue(source, fieldName);
    if (fieldValue === undefined) {
      if (ignoreMissing) return null;
      const leaf = fieldName.split(".").at(-1) ?? fieldName;
      return fail(`field [${leaf}] not present as part of path [${fieldName}]`);
    }
    if (fieldValue === null) return null;
    if (typeof fieldValue !== "string") {
      return fail(`field [${fieldName}] of type [${ingestJavaTypeName(fieldValue)}] cannot be cast to [java.lang.String]`);
    }
    return fieldValue;
  };
  const sourceIp = readAddress(fieldDefaults.source_ip!);
  const destinationIp = readAddress(fieldDefaults.destination_ip!);
  if (sourceIp === null || destinationIp === null) {
    if (ignoreMissing) return;
    return fail("unable to construct flow from document");
  }

  const ianaNumber = getFieldValue(source, fieldDefaults.iana_number!);
  let protocol = ianaNumber;
  if (protocol === undefined || protocol === null) {
    protocol = getFieldValue(source, fieldDefaults.transport!);
    if (protocol === undefined && !ignoreMissing) {
      const fieldName = fieldDefaults.transport!;
      const leaf = fieldName.split(".").at(-1) ?? fieldName;
      return fail(`field [${leaf}] not present as part of path [${fieldName}]`);
    }
  }
  if (protocol === undefined || protocol === null) {
    if (ignoreMissing) return;
    return fail("unable to construct flow from document");
  }

  const readOptional = (fieldName: string): unknown => getFieldValue(source, fieldName);
  const readPort = (fieldName: string): unknown => {
    const portValue = getFieldValue(source, fieldName);
    if (portValue === undefined && !ignoreMissing) {
      const leaf = fieldName.split(".").at(-1) ?? fieldName;
      return fail(`field [${leaf}] not present as part of path [${fieldName}]`);
    }
    return portValue;
  };
  try {
    const id = communityId(
      sourceIp,
      destinationIp,
      protocol,
      () => readPort(fieldDefaults.source_port!),
      () => readPort(fieldDefaults.destination_port!),
      readOptional(fieldDefaults.icmp_type!),
      readOptional(fieldDefaults.icmp_code!),
      seed,
    );
    setFieldValue(source, fieldDefaults.target_field!, id);
  } catch (error) {
    return fail(error instanceof Error ? error.message : String(error));
  }
};

export const networkDirectionProcessor: DocumentProcessor = ({ source, config }) => {
  for (const property of ["source_ip", "destination_ip", "target_field", "internal_networks_field"] as const) {
    if (Object.hasOwn(config, property) && typeof config[property] !== "string") {
      return fail(`[${property}] must be a string`);
    }
  }
  if (Object.hasOwn(config, "ignore_missing") && typeof config.ignore_missing !== "boolean") {
    return fail("[ignore_missing] must be a boolean");
  }
  const sourceIpField = typeof config.source_ip === "string" ? config.source_ip : "source.ip";
  const destinationIpField = typeof config.destination_ip === "string" ? config.destination_ip : "destination.ip";
  const targetField = typeof config.target_field === "string" ? config.target_field : "network.direction";
  const ignoreMissing = config.ignore_missing !== false;
  const hasNetworks = Object.hasOwn(config, "internal_networks");
  const internalNetworksField = typeof config.internal_networks_field === "string" ? config.internal_networks_field : undefined;
  if (!hasNetworks && internalNetworksField === undefined) {
    return fail("[internal_networks] or [internal_networks_field] must be specified");
  }
  if (hasNetworks && internalNetworksField !== undefined) {
    return fail("[internal_networks] and [internal_networks_field] cannot both be used in the same processor");
  }
  let internalNetworks: string[];
  if (internalNetworksField !== undefined) {
    const configuredNetworks = getFieldValue(source, internalNetworksField);
    if (configuredNetworks === undefined || configuredNetworks === null) {
      if (ignoreMissing) return;
      return fail("unable to calculate network direction from document");
    }
    if (!Array.isArray(configuredNetworks)) {
      return fail(`field [${internalNetworksField}] of type [${ingestJavaTypeName(configuredNetworks)}] cannot be cast to [java.util.List]`);
    }
    if (!configuredNetworks.every((network) => typeof network === "string")) {
      return fail(`field [${internalNetworksField}] must contain only strings`);
    }
    internalNetworks = configuredNetworks as string[];
  } else {
    if (!Array.isArray(config.internal_networks) || !config.internal_networks.every((network) => typeof network === "string")) {
      return fail("[internal_networks] must be an array of strings");
    }
    internalNetworks = (config.internal_networks as string[]).map((template) => template.replace(/\{\{([^{}]+)\}\}/gu,
      (_match, path: string) => String(getFieldValue(source, path.trim()) ?? "")));
  }
  const sourceIp = getFieldValue(source, sourceIpField);
  const destinationIp = getFieldValue(source, destinationIpField);
  if (sourceIp === undefined || sourceIp === null || destinationIp === undefined || destinationIp === null) {
    if (ignoreMissing) return;
    return fail("unable to calculate network direction from document");
  }
  if (typeof sourceIp !== "string") {
    return fail(`field [${sourceIpField}] of type [${ingestJavaTypeName(sourceIp)}] cannot be cast to [java.lang.String]`);
  }
  if (typeof destinationIp !== "string") {
    return fail(`field [${destinationIpField}] of type [${ingestJavaTypeName(destinationIp)}] cannot be cast to [java.lang.String]`);
  }
  try {
    setFieldValue(source, targetField, networkDirection(sourceIp, destinationIp, internalNetworks));
  } catch (error) {
    return fail(error instanceof Error ? error.message : String(error));
  }
};
