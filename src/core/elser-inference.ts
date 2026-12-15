import { ApiError, badRequest } from "./errors.js";
import type { InferenceEndpointRecord } from "./types.js";

const ELSER_SERVICE_SETTINGS = ["adaptive_allocations", "num_allocations", "num_threads"] as const;
const ELSER_CHUNKING_SETTINGS = [
  "max_chunk_size", "overlap", "sentence_overlap", "separator_group", "separators", "strategy",
] as const;

function object(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function rejectUnknownFields(value: Record<string, unknown>, allowed: readonly string[], field: string): void {
  const unknown = Object.keys(value).find((key) => !allowed.includes(key));
  if (unknown) throw badRequest(`[${field}] does not support [${unknown}]`);
}

function positiveInteger(value: unknown, field: string): number {
  if (!Number.isSafeInteger(value) || (value as number) <= 0) {
    throw badRequest(`[${field}] must be a positive integer`);
  }
  return value as number;
}

export function validateElserServiceSettings(
  taskType: string,
  settings: Record<string, unknown>,
): Record<string, unknown> {
  if (taskType !== "sparse_embedding") {
    throw badRequest(`[task_type] [${taskType}] is not supported by the ELSER inference service`);
  }
  rejectUnknownFields(settings, ELSER_SERVICE_SETTINGS, "service_settings");

  const threads = positiveInteger(settings.num_threads, "service_settings.num_threads");
  if (threads > 32 || (threads & (threads - 1)) !== 0) {
    throw badRequest("[service_settings.num_threads] must be a power of 2 no greater than [32]");
  }

  const allocations = settings.num_allocations === undefined
    ? undefined
    : positiveInteger(settings.num_allocations, "service_settings.num_allocations");
  const rawAdaptive = settings.adaptive_allocations;
  let adaptive: Record<string, unknown> | undefined;
  if (rawAdaptive !== undefined) {
    const value = object(rawAdaptive);
    if (!value) throw badRequest("[service_settings.adaptive_allocations] must be an object");
    rejectUnknownFields(value, ["enabled", "max_number_of_allocations", "min_number_of_allocations"], "service_settings.adaptive_allocations");
    if (value.enabled !== undefined && typeof value.enabled !== "boolean") {
      throw badRequest("[service_settings.adaptive_allocations.enabled] must be a boolean");
    }
    const min = value.min_number_of_allocations === undefined
      ? undefined
      : positiveOrZeroInteger(value.min_number_of_allocations, "service_settings.adaptive_allocations.min_number_of_allocations");
    const max = value.max_number_of_allocations === undefined
      ? undefined
      : positiveOrZeroInteger(value.max_number_of_allocations, "service_settings.adaptive_allocations.max_number_of_allocations");
    if (min !== undefined && max !== undefined && max < min) {
      throw badRequest("[service_settings.adaptive_allocations.max_number_of_allocations] must be greater than or equal to [min_number_of_allocations]");
    }
    adaptive = {
      ...(value.enabled === undefined ? {} : { enabled: value.enabled }),
      ...(min === undefined ? {} : { min_number_of_allocations: min }),
      ...(max === undefined ? {} : { max_number_of_allocations: max }),
    };
  }
  if (allocations === undefined && adaptive === undefined) {
    throw badRequest("[service_settings] requires [num_allocations] or [adaptive_allocations]");
  }
  if (allocations !== undefined && adaptive?.enabled === true) {
    throw badRequest("[service_settings.num_allocations] must not be set when [adaptive_allocations.enabled] is true");
  }

  return {
    ...(allocations === undefined ? {} : { num_allocations: allocations }),
    num_threads: threads,
    ...(adaptive === undefined ? {} : { adaptive_allocations: adaptive }),
  };
}

export function normalizedElserTaskSettings(settings: Record<string, unknown> | undefined): Record<string, unknown> {
  if (settings === undefined) return {};
  rejectUnknownFields(settings, [], "task_settings");
  return {};
}

function positiveOrZeroInteger(value: unknown, field: string): number {
  if (!Number.isSafeInteger(value) || (value as number) < 0) {
    throw badRequest(`[${field}] must be a non-negative integer`);
  }
  return value as number;
}

export function validateElserChunkingSettings(value: Record<string, unknown>): Record<string, unknown> {
  rejectUnknownFields(value, ELSER_CHUNKING_SETTINGS, "chunking_settings");
  const strategy = value.strategy ?? "sentence";
  if (typeof strategy !== "string" || !["sentence", "word", "none", "recursive"].includes(strategy)) {
    throw badRequest("[chunking_settings.strategy] must be [sentence], [word], [none], or [recursive]");
  }
  const normalized: Record<string, unknown> = {};
  if (value.strategy !== undefined) normalized.strategy = strategy;

  if (value.max_chunk_size !== undefined) {
    const maxChunkSize = positiveInteger(value.max_chunk_size, "chunking_settings.max_chunk_size");
    const minimum = strategy === "sentence" ? 20 : strategy === "word" ? 10 : 1;
    if (maxChunkSize < minimum || maxChunkSize > 300) {
      throw badRequest(`[chunking_settings.max_chunk_size] must be between [${minimum}] and [300] for the [${strategy}] strategy`);
    }
    normalized.max_chunk_size = maxChunkSize;
  }
  if (value.overlap !== undefined) {
    const overlap = positiveOrZeroInteger(value.overlap, "chunking_settings.overlap");
    if (strategy !== "word") throw badRequest("[chunking_settings.overlap] is only supported with the [word] strategy");
    const maxChunkSize = typeof normalized.max_chunk_size === "number" ? normalized.max_chunk_size : 250;
    if (overlap > maxChunkSize / 2) throw badRequest("[chunking_settings.overlap] must not exceed half of [max_chunk_size]");
    normalized.overlap = overlap;
  }
  if (value.sentence_overlap !== undefined) {
    if (strategy !== "sentence" || ![0, 1].includes(value.sentence_overlap as number)) {
      throw badRequest("[chunking_settings.sentence_overlap] must be [0] or [1] with the [sentence] strategy");
    }
    normalized.sentence_overlap = value.sentence_overlap;
  }
  if (value.separator_group !== undefined) {
    if (strategy !== "recursive" || !["markdown", "plaintext"].includes(String(value.separator_group))) {
      throw badRequest("[chunking_settings.separator_group] must be [markdown] or [plaintext] with the [recursive] strategy");
    }
    normalized.separator_group = value.separator_group;
  }
  if (value.separators !== undefined) {
    if (strategy !== "recursive" || !Array.isArray(value.separators)
      || value.separators.length === 0 || value.separators.some((separator) => typeof separator !== "string")) {
      throw badRequest("[chunking_settings.separators] must be a non-empty array of strings with the [recursive] strategy");
    }
    normalized.separators = [...value.separators];
  }
  if (strategy === "recursive" && (normalized.max_chunk_size === undefined
    || (normalized.separator_group === undefined && normalized.separators === undefined))) {
    throw badRequest("[chunking_settings] with the [recursive] strategy requires [max_chunk_size] and [separators] or [separator_group]");
  }
  return normalized;
}

function elserInferenceUrl(inferenceId: string): URL {
  const configured = process.env.ELASTICSEARCH_TS_ELSER_INFERENCE_URL;
  if (!configured) {
    throw new ApiError(503, "inference_exception", "Set ELASTICSEARCH_TS_ELSER_INFERENCE_URL to use the ELSER inference service");
  }
  try {
    const base = new URL(configured);
    if ((base.protocol !== "https:" && base.protocol !== "http:") || base.username || base.password || base.hash) {
      throw new Error("unsupported URL");
    }
    return new URL(`/_inference/sparse_embedding/${encodeURIComponent(inferenceId)}`, base);
  } catch {
    throw new ApiError(503, "inference_exception", "ELASTICSEARCH_TS_ELSER_INFERENCE_URL must be an absolute HTTP or HTTPS URL");
  }
}

function upstreamError(response: Response, body: string): ApiError {
  let message = `ELSER inference service returned HTTP status [${response.status}]`;
  try {
    const parsed = object(JSON.parse(body));
    const error = object(parsed?.error);
    if (typeof error?.reason === "string" && error.reason.length > 0) message = error.reason;
    else if (typeof parsed?.error === "string" && parsed.error.length > 0) message = parsed.error;
  } catch {
    // Keep the status message when the upstream response is not JSON.
  }
  const status = [400, 401, 403, 413, 422, 429].includes(response.status)
    ? response.status
    : response.status >= 500 ? 503 : 502;
  return new ApiError(status, "inference_exception", message);
}

function validateSparseEmbeddingResponse(value: unknown, expectedCount: number): Record<string, unknown> {
  const response = object(value);
  if (!response || !Array.isArray(response.sparse_embedding) || response.sparse_embedding.length !== expectedCount) {
    throw new ApiError(502, "inference_exception", "ELSER inference service returned an invalid [sparse_embedding] array");
  }
  for (const rawEmbedding of response.sparse_embedding) {
    const item = object(rawEmbedding);
    const embedding = object(item?.embedding);
    if (!item || typeof item.is_truncated !== "boolean" || !embedding
      || Object.values(embedding).some((weight) => typeof weight !== "number" || !Number.isFinite(weight))) {
      throw new ApiError(502, "inference_exception", "ELSER inference service returned an invalid sparse embedding");
    }
  }
  return response;
}

export async function executeElserInference(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Record<string, unknown>> {
  if (endpoint.task_type !== "sparse_embedding") {
    throw badRequest(`[task_type] [${endpoint.task_type}] is not supported by the ELSER inference service`);
  }
  rejectUnknownFields(request, ["input", "input_type", "task_settings"], "request");
  const inputs = typeof request.input === "string" ? [request.input] : request.input;
  if (!Array.isArray(inputs) || inputs.length === 0 || inputs.some((input) => typeof input !== "string")) {
    throw badRequest("[input] must be a string or a non-empty array of strings");
  }
  if (request.input_type !== undefined && (typeof request.input_type !== "string"
    || !["ingest", "search", "unspecified"].includes(request.input_type))) {
    throw badRequest("[input_type] must be [ingest], [search], or [unspecified]");
  }
  if (request.task_settings !== undefined) {
    const taskSettings = object(request.task_settings);
    if (!taskSettings || Object.keys(taskSettings).length > 0) {
      throw badRequest("[task_settings] must be an empty object for the ELSER inference service");
    }
  }

  const headers = new Headers({ "content-type": "application/json", "x-elastic-es-version": "9.6.0" });
  const authorization = process.env.ELASTICSEARCH_TS_ELSER_INFERENCE_AUTHORIZATION;
  if (authorization !== undefined) {
    if (/[\r\n]/.test(authorization)) {
      throw new ApiError(503, "inference_exception", "ELASTICSEARCH_TS_ELSER_INFERENCE_AUTHORIZATION is not a valid HTTP header value");
    }
    try {
      headers.set("authorization", authorization);
    } catch {
      throw new ApiError(503, "inference_exception", "ELASTICSEARCH_TS_ELSER_INFERENCE_AUTHORIZATION is not a valid HTTP header value");
    }
  }

  const url = elserInferenceUrl(endpoint.inference_id);
  let response: Response;
  try {
    response = await fetch(url, {
      method: "POST",
      headers,
      body: JSON.stringify({
        input: typeof request.input === "string" ? request.input : inputs,
        ...(request.input_type === undefined ? {} : { input_type: request.input_type }),
      }),
      ...(timeoutMs > 0 ? { signal: AbortSignal.timeout(Math.max(1, Math.round(timeoutMs))) } : {}),
    });
  } catch (error) {
    if (error instanceof Error && error.name === "TimeoutError") {
      throw new ApiError(504, "inference_exception", "ELSER inference service request timed out");
    }
    throw new ApiError(502, "inference_exception", "ELSER inference service request failed");
  }

  const body = await response.text();
  if (!response.ok) throw upstreamError(response, body);
  let parsed: unknown;
  try {
    parsed = JSON.parse(body);
  } catch {
    throw new ApiError(502, "inference_exception", "ELSER inference service returned invalid JSON");
  }
  return validateSparseEmbeddingResponse(parsed, inputs.length);
}
