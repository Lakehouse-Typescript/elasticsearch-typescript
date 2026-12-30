import { badRequest } from "../errors.js";
import { isUnitVector, numericVector, vectorSquaredMagnitude } from "../vector-index.js";
import { parseRankVectorField } from "../rank-vectors.js";
import { shouldExcludeVectorSource } from "../query.js";
import { ownValue } from "../safe-path.js";
import { licenseStatus } from "../license.js";
import type {
  DocumentSource, IndexMetadata, LicenseState, StoredDocument, StoredRankVectorValues,
} from "../types.js";
import { clone, getFieldValue, objectRecord } from "./fields.js";

export function diskBbqVectorFields(mappings: Record<string, unknown>): Array<{ path: string; mapping: Record<string, unknown> }> {
  const fields: Array<{ path: string; mapping: Record<string, unknown> }> = [];
  const visit = (current: Record<string, unknown>, prefix = ""): void => {
    for (const [name, rawMapping] of Object.entries(objectRecord(current.properties) ?? {})) {
      const mapping = objectRecord(rawMapping);
      if (!mapping) continue;
      const path = prefix ? `${prefix}.${name}` : name;
      const indexOptions = objectRecord(mapping.index_options);
      if (mapping.type === "dense_vector" && mapping.index !== false && indexOptions?.type === "bbq_disk") {
        fields.push({ path, mapping });
      }
      if (objectRecord(mapping.properties)) visit(mapping, path);
    }
  };
  visit(mappings);
  return fields;
}

export function diskBbqLicenseAvailable(licenseState: LicenseState): boolean {
  const license = licenseState.license;
  return license !== null && ["enterprise", "trial"].includes(license.type) && licenseStatus(license) === "active";
}

export function rankVectorsLicenseAvailable(licenseState: LicenseState): boolean {
  const license = licenseState.license;
  return license !== null && ["enterprise", "trial"].includes(license.type) && licenseStatus(license) === "active";
}

export function normalizeDenseVectorIndexOptions(
  mappings: Record<string, unknown>,
  licenseState: LicenseState,
): { mappings: Record<string, unknown>; changed: boolean } {
  const updated = clone(mappings);
  const canUseDiskBbq = diskBbqLicenseAvailable(licenseState);
  let changed = false;
  const visit = (current: Record<string, unknown>): void => {
    for (const [name, rawMapping] of Object.entries(objectRecord(current.properties) ?? {})) {
      const mapping = objectRecord(rawMapping);
      if (!mapping) continue;
      if (mapping.type === "dense_vector" && mapping.index !== false) {
        const indexOptions = objectRecord(mapping.index_options);
        if (mapping.index_options === undefined || indexOptions && indexOptions.type === undefined) {
          const dimensions = Number(mapping.dims);
          if (Number.isSafeInteger(dimensions) && dimensions > 0) {
            const elementType = String(mapping.element_type ?? "float");
            const type = elementType === "byte" || elementType === "bit"
              ? "hnsw"
              : canUseDiskBbq
                ? "bbq_disk"
                : dimensions >= 384 ? "bbq_hnsw" : "int8_hnsw";
            const properties = objectRecord(current.properties)!;
            properties[name] = {
              ...mapping,
              index_options: { ...indexOptions, type },
            };
            changed = true;
          }
        }
      }
      if (objectRecord(mapping.properties)) visit(mapping);
    }
  };
  visit(updated);
  return { mappings: updated, changed };
}

export function validateDenseVectorMappings(mappings: Record<string, unknown>): void {
  const visit = (current: Record<string, unknown>, prefix = ""): void => {
    for (const [name, rawMapping] of Object.entries(objectRecord(current.properties) ?? {})) {
      const mapping = objectRecord(rawMapping);
      if (!mapping) continue;
      const path = prefix ? `${prefix}.${name}` : name;
      if (mapping.type === "dense_vector") {
        const elementType = String(mapping.element_type ?? "float");
        if (!["float", "bfloat16", "byte", "bit"].includes(elementType)) {
          throw badRequest(`dense_vector field [${path}] has unsupported element_type [${elementType}]`);
        }
        if (mapping.index_options !== undefined && !objectRecord(mapping.index_options)) {
          throw badRequest(`dense_vector field [${path}] [index_options] must be an object`);
        }
        const indexOptions = objectRecord(mapping.index_options) ?? {};
        const indexType = indexOptions.type;
        const supportedIndexTypes = new Set(["hnsw", "int8_hnsw", "int4_hnsw", "bbq_hnsw", "flat", "int8_flat", "int4_flat", "bbq_flat", "bbq_disk"]);
        if (indexType !== undefined && (typeof indexType !== "string" || !supportedIndexTypes.has(indexType))) {
          throw badRequest(`dense_vector field [${path}] has unsupported index_options type [${String(indexType)}]`);
        }
        if ((indexType === "int8_flat" || indexType === "int4_flat")
          && elementType !== "float" && elementType !== "bfloat16") {
          throw badRequest(`dense_vector field [${path}] [${indexType}] supports [float] and [bfloat16] vectors`);
        }
        if (indexOptions.type === "bbq_disk") {
          if (elementType !== "float" && elementType !== "bfloat16") {
            throw badRequest(`dense_vector field [${path}] [bbq_disk] supports [float] and [bfloat16] vectors`);
          }
          const supportedOptions = new Set(["type", "bits", "cluster_size", "default_visit_percentage", "rescore_vector"]);
          const unsupported = Object.keys(indexOptions).find((option) => !supportedOptions.has(option));
          if (unsupported) throw badRequest(`dense_vector field [${path}] [bbq_disk] does not support [${unsupported}]`);
          const bits = indexOptions.bits ?? 1;
          if (!Number.isSafeInteger(bits) || ![1, 2, 4, 7].includes(Number(bits))) {
            throw badRequest(`dense_vector field [${path}] [bbq_disk] [bits] must be one of [1, 2, 4, 7]`);
          }
          const clusterSize = indexOptions.cluster_size ?? 384;
          if (!Number.isSafeInteger(clusterSize) || Number(clusterSize) < 64 || Number(clusterSize) > 65_536) {
            throw badRequest(`dense_vector field [${path}] [bbq_disk] [cluster_size] must be between [64] and [65536]`);
          }
          const visitPercentage = indexOptions.default_visit_percentage ?? 0;
          if (typeof visitPercentage !== "number" || !Number.isFinite(visitPercentage)
            || visitPercentage < 0 || visitPercentage > 100) {
            throw badRequest(`dense_vector field [${path}] [bbq_disk] [default_visit_percentage] must be between [0] and [100]`);
          }
          if (indexOptions.rescore_vector !== undefined) {
            const rescore = objectRecord(indexOptions.rescore_vector);
            const oversample = rescore?.oversample;
            if (!rescore || Object.keys(rescore).some((option) => option !== "oversample")
              || typeof oversample !== "number" || !Number.isFinite(oversample)
              || oversample < 1 && oversample !== 0 || oversample > 10) {
              throw badRequest(`dense_vector field [${path}] [bbq_disk] [rescore_vector] requires an [oversample] value from [1] to [10] or exactly [0]`);
            }
          }
        }
      }
      if (objectRecord(mapping.properties)) visit(mapping, path);
    }
  };
  visit(mappings);
}

export function rankVectorFields(mappings: Record<string, unknown>): Array<{ path: string; mapping: Record<string, unknown> }> {
  const fields: Array<{ path: string; mapping: Record<string, unknown> }> = [];
  const visit = (current: Record<string, unknown>, prefix = ""): void => {
    for (const [name, rawMapping] of Object.entries(objectRecord(current.properties) ?? {})) {
      const mapping = objectRecord(rawMapping);
      if (!mapping) continue;
      const path = prefix ? `${prefix}.${name}` : name;
      if (mapping.type === "rank_vectors") fields.push({ path, mapping });
      if (objectRecord(mapping.properties)) visit(mapping, path);
    }
  };
  visit(mappings);
  return fields;
}

function rankVectorValuesForSource(
  mappings: Record<string, unknown>,
  source: DocumentSource,
): Record<string, StoredRankVectorValues | null> | undefined {
  const values: Record<string, StoredRankVectorValues | null> = {};
  for (const { path, mapping } of rankVectorFields(mappings)) {
    const value = getFieldValue(source, path);
    if (value === undefined) continue;
    if (value === null) {
      values[path] = null;
      continue;
    }
    const elementType = String(mapping.element_type ?? "float");
    const dimensions = mapping.dims === undefined ? undefined : Number(mapping.dims);
    const parsed = parseRankVectorField(value, elementType, dimensions);
    if (parsed) values[path] = parsed;
  }
  return Object.keys(values).length === 0 ? undefined : values;
}

export function rankVectorStorageProperties(metadata: IndexMetadata, source: DocumentSource): Pick<StoredDocument, "rankVectorValues"> {
  if (!shouldExcludeVectorSource(metadata.settings)) return {};
  const rankVectorValues = rankVectorValuesForSource(metadata.mappings, source);
  return rankVectorValues === undefined ? {} : { rankVectorValues };
}

export function normalizeRankVectorMappings(
  mappings: Record<string, unknown>,
  source: DocumentSource,
): { mappings: Record<string, unknown>; changed: boolean } {
  const updated = clone(mappings);
  let changed = false;
  const visit = (current: Record<string, unknown>, prefix = ""): void => {
    const properties = objectRecord(current.properties) ?? {};
    for (const [name, rawMapping] of Object.entries(properties)) {
      const mapping = objectRecord(rawMapping);
      if (!mapping) continue;
      const path = prefix ? `${prefix}.${name}` : name;
      if (mapping.type === "rank_vectors") {
        const value = getFieldValue(source, path);
        if (value === undefined || value === null) continue;
        const elementType = String(mapping.element_type ?? "float");
        const dimensions = mapping.dims === undefined ? undefined : Number(mapping.dims);
        const parsed = parseRankVectorField(value, elementType, dimensions);
        if (!parsed) throw badRequest(`field [${path}] must contain up to [8192] vectors with equal dimensions and valid [${elementType}] values`);
        if (mapping.dims === undefined) {
          mapping.dims = parsed.dimensions;
          changed = true;
        }
      } else if (objectRecord(mapping.properties)) {
        visit(mapping, path);
      }
    }
  };
  visit(updated);
  return { mappings: updated, changed };
}

export function validateRankVectorMappings(mappings: Record<string, unknown>, source?: DocumentSource): void {
  for (const { path, mapping } of rankVectorFields(mappings)) {
    const elementType = String(mapping.element_type ?? "float");
    if (!["float", "bfloat16", "byte", "bit"].includes(elementType)) {
      throw badRequest(`rank_vectors field [${path}] has unsupported element_type [${elementType}]`);
    }
    if (mapping.dims !== undefined) {
      const dimensions = mapping.dims;
      if (typeof dimensions !== "number" || !Number.isSafeInteger(dimensions) || dimensions < 1 || dimensions > 4096
        || elementType === "bit" && dimensions % 8 !== 0) {
        throw badRequest(`rank_vectors field [${path}] has invalid dimensions [${String(mapping.dims)}]`);
      }
    }
    if (source) {
      const value = getFieldValue(source, path);
      if (value !== undefined && value !== null
        && !parseRankVectorField(value, elementType, mapping.dims === undefined ? undefined : Number(mapping.dims))) {
        throw badRequest(`field [${path}] must contain up to [8192] vectors with equal dimensions and valid [${elementType}] values`);
      }
    }
  }
}

export function denseVectorValues(value: unknown, elementType: string, dimensions?: number): number[] | undefined {
  return numericVector(value, elementType, dimensions);
}

export interface KnnEvalSettings {
  visitPercentage?: number;
  numCandidates?: number;
  rescoreOversample?: number;
  exact?: boolean;
}

export interface KnnEvalVectorDocument {
  key: string;
  index: string;
  shard: number;
  id: string;
  vector: number[];
}

export function nestedAncestorForField(mappings: Record<string, unknown>, path: string): boolean {
  let current: Record<string, unknown> = mappings;
  const segments = path.split(".");
  for (const segment of segments.slice(0, -1)) {
    const properties = objectRecord(current.properties) ?? {};
    const field = objectRecord(ownValue(properties, segment));
    if (!field) return false;
    if (field.type === "nested") return true;
    current = field;
  }
  return false;
}

export function normalizeKnnEvalSettings(value: unknown, k: number, options: { baseline: boolean; allowExact: boolean }): KnnEvalSettings {
  const settings = objectRecord(value);
  if (!settings) throw badRequest("each [knn_settings] entry must be an object");
  const supported = new Set(["visit_percentage", "num_candidates", "rescore_vector", "exact"]);
  const unknown = Object.keys(settings).find((field) => !supported.has(field));
  if (unknown) throw badRequest(`unknown kNN evaluation setting [${unknown}]`);

  const normalized: KnnEvalSettings = {};
  if (settings.visit_percentage !== undefined) {
    if (typeof settings.visit_percentage !== "number" || !Number.isFinite(settings.visit_percentage)
      || settings.visit_percentage < 0 || settings.visit_percentage > 100) {
      throw badRequest("kNN evaluation [visit_percentage] must be a number between [0] and [100]");
    }
    normalized.visitPercentage = settings.visit_percentage;
  }
  if (settings.num_candidates !== undefined) {
    if (typeof settings.num_candidates !== "number" || !Number.isSafeInteger(settings.num_candidates)
      || settings.num_candidates < k || settings.num_candidates > 10_000) {
      throw badRequest(`kNN evaluation [num_candidates] must be an integer between [${k}] and [10000]`);
    }
    normalized.numCandidates = settings.num_candidates;
  }
  if (settings.rescore_vector !== undefined) {
    const rescore = objectRecord(settings.rescore_vector);
    if (!rescore || Object.keys(rescore).some((field) => field !== "oversample")
      || typeof rescore.oversample !== "number" || !Number.isFinite(rescore.oversample) || rescore.oversample < 1) {
      throw badRequest("kNN evaluation [rescore_vector] requires an [oversample] value of at least [1]");
    }
    normalized.rescoreOversample = rescore.oversample;
  }
  if (settings.exact !== undefined && typeof settings.exact !== "boolean") {
    throw badRequest("kNN evaluation [exact] must be a boolean");
  }
  if (settings.exact === true) {
    if (!options.baseline) throw badRequest("[exact] can only be set on the kNN evaluation [baseline]");
    if (!options.allowExact) throw badRequest("an exact kNN evaluation baseline requires [allow_exact_baseline] to be true");
    if (Object.keys(settings).some((field) => field !== "exact")) {
      throw badRequest("an exact kNN evaluation baseline cannot be combined with other settings");
    }
    normalized.exact = true;
  }
  return normalized;
}

export function reportedKnnEvalSettings(settings: KnnEvalSettings, k: number): Record<string, unknown> {
  const rescoreWindowCapped = settings.rescoreOversample !== undefined && k * settings.rescoreOversample > 10_000;
  const result: Record<string, unknown> = {
    ...(settings.visitPercentage === undefined ? {} : { visit_percentage: settings.visitPercentage }),
    ...(settings.numCandidates === undefined ? {} : { num_candidates: settings.numCandidates }),
    ...(settings.rescoreOversample === undefined ? {} : { rescore_vector: { oversample: settings.rescoreOversample } }),
    ...(settings.exact === undefined ? {} : { exact: settings.exact }),
    rescore_window_capped: rescoreWindowCapped,
    quantized_scores: settings.exact !== true && settings.rescoreOversample === undefined,
  };
  return result;
}

export function normalizeDenseVectorMappings(mappings: Record<string, unknown>, source: DocumentSource): { mappings: Record<string, unknown>; changed: boolean } {
  const updated = clone(mappings);
  let changed = false;
  const visit = (mapping: Record<string, unknown>, prefix = ""): void => {
    const properties = mapping.properties !== null && typeof mapping.properties === "object" && !Array.isArray(mapping.properties)
      ? mapping.properties as Record<string, unknown>
      : {};
    for (const [field, rawFieldMapping] of Object.entries(properties)) {
      if (rawFieldMapping === null || typeof rawFieldMapping !== "object" || Array.isArray(rawFieldMapping)) continue;
      const fieldMapping = rawFieldMapping as Record<string, unknown>;
      const path = prefix ? `${prefix}.${field}` : field;
      if (fieldMapping.type === "dense_vector") {
        const value = getFieldValue(source, path);
        if (value === undefined) continue;
        const elementType = String(fieldMapping.element_type ?? "float");
        if (!["float", "bfloat16", "byte", "bit"].includes(elementType)) throw badRequest(`field [${path}] has unsupported dense_vector element_type [${elementType}]`);
        const configuredDimensions = Number(fieldMapping.dims);
        const knownDimensions = Number.isSafeInteger(configuredDimensions) && configuredDimensions > 0
          ? configuredDimensions
          : undefined;
        const vector = denseVectorValues(value, elementType, knownDimensions);
        if (!vector) throw badRequest(`field [${path}] must contain a single vector of finite numbers or an encoded vector string`);
        const inferredDimensions = elementType === "bit" ? vector.length * 8 : vector.length;
        const dimensions = Number(fieldMapping.dims ?? inferredDimensions);
        if (!Number.isInteger(dimensions) || dimensions < 1 || dimensions > 4096 || (elementType === "bit" && dimensions % 8 !== 0)) {
          throw badRequest(`field [${path}] has invalid dense_vector dimensions [${dimensions}]`);
        }
        if (fieldMapping.dims === undefined) {
          fieldMapping.dims = dimensions;
          changed = true;
        }
        const expectedLength = elementType === "bit" ? dimensions / 8 : dimensions;
        if (vector.length !== expectedLength) throw badRequest(`field [${path}] expects [${expectedLength}] vector values but received [${vector.length}]`);
        if (elementType === "byte" && !vector.every((entry) => Number.isInteger(entry) && entry >= -128 && entry <= 127)) {
          throw badRequest(`field [${path}] byte vectors must contain integers between [-128] and [127]`);
        }
        if (elementType === "bit" && !vector.every((entry) => Number.isInteger(entry) && entry >= -128 && entry <= 127)) {
          throw badRequest(`field [${path}] bit vectors must contain integers between [-128] and [127]`);
        }
        const magnitudeSquared = vectorSquaredMagnitude(vector);
        const similarity = String(fieldMapping.similarity ?? (elementType === "bit" ? "l2_norm" : "cosine"));
        if (!["cosine", "dot_product", "l2_norm", "max_inner_product"].includes(similarity)) {
          throw badRequest(`field [${path}] has unsupported dense_vector similarity [${similarity}]`);
        }
        if (elementType === "bit" && similarity !== "l2_norm") throw badRequest(`field [${path}] bit vectors only support [l2_norm] similarity`);
        if (similarity === "cosine" && magnitudeSquared === 0) throw badRequest(`field [${path}] cannot contain a zero vector with [cosine] similarity`);
        if (similarity === "dot_product" && elementType !== "byte" && !isUnitVector(vector, elementType)) {
          throw badRequest(`field [${path}] vectors must have unit length for [dot_product] similarity`);
        }
        continue;
      }
      if (fieldMapping.properties !== null && typeof fieldMapping.properties === "object" && !Array.isArray(fieldMapping.properties)) {
        visit(fieldMapping, path);
      }
    }
  };
  visit(updated);
  return { mappings: updated, changed };
}
