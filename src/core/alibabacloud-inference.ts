import { ApiError, badRequest } from "./errors.js";
import { honorInferenceRateLimit } from "./inference-service.js";
import { safeHttpRequest } from "./safe-http.js";
import type { InferenceEndpointRecord } from "./types.js";

export const ALIBABACLOUD_AI_SEARCH_TASK_TYPES = new Set([
  "completion",
  "rerank",
  "sparse_embedding",
  "text_embedding",
]);

const INPUT_TYPES = new Set(["ingest", "search", "internal_ingest", "internal_search"]);
const EMBEDDING_BATCH_SIZE = 32;

function object(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function positiveInteger(value: unknown): boolean {
  return Number.isSafeInteger(value) && (value as number) > 0;
}

function inputType(value: unknown, field: string): string | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value !== "string" || !INPUT_TYPES.has(value.toLowerCase())) {
    throw badRequest(`${field} must be [ingest], [search], [internal_ingest], or [internal_search]`);
  }
  const normalized = value.toLowerCase();
  return normalized === "ingest" || normalized === "internal_ingest" ? "document" : "query";
}

export function validateAlibabaCloudServiceSettings(taskType: string, settings: Record<string, unknown>): void {
  if (!ALIBABACLOUD_AI_SEARCH_TASK_TYPES.has(taskType)) {
    throw badRequest(`[task_type] [${taskType}] is not supported by the AlibabaCloud AI Search inference service`);
  }
  for (const field of ["api_key", "host", "service_id", "workspace"]) {
    if (typeof settings[field] !== "string" || settings[field].length === 0) {
      throw badRequest(`AlibabaCloud AI Search requires [service_settings.${field}]`);
    }
  }
  const allowed = new Set(["api_key", "host", "service_id", "workspace", "http_schema", "rate_limit"]);
  const unknownField = Object.keys(settings).find((field) => !allowed.has(field));
  if (unknownField) throw badRequest(`AlibabaCloud AI Search service settings do not support [${unknownField}]`);

  const host = settings.host as string;
  if (host.trim() !== host) throw badRequest("AlibabaCloud AI Search [service_settings.host] must be a host name");
  try {
    const parsed = new URL(`https://${host}`);
    if (parsed.username || parsed.password || parsed.pathname !== "/" || parsed.search || parsed.hash) {
      throw new Error("host must not include a path, query, fragment, or credentials");
    }
  } catch {
    throw badRequest("AlibabaCloud AI Search [service_settings.host] must be a host name");
  }
  if (settings.http_schema !== undefined && (typeof settings.http_schema !== "string"
    || !["http", "https"].includes(settings.http_schema.toLowerCase()))) {
    throw badRequest("AlibabaCloud AI Search [service_settings.http_schema] must be [http] or [https]");
  }
  if (settings.rate_limit !== undefined) {
    const rateLimit = object(settings.rate_limit);
    if (!rateLimit || Object.keys(rateLimit).some((field) => field !== "requests_per_minute")
      || !positiveInteger(rateLimit.requests_per_minute)) {
      throw badRequest("AlibabaCloud AI Search [service_settings.rate_limit] requires a positive integer [requests_per_minute]");
    }
  }
}

export function normalizedAlibabaCloudServiceSettings(
  settings: Record<string, unknown>,
): Record<string, unknown> {
  const normalized = structuredClone(settings);
  normalized.rate_limit ??= { requests_per_minute: 1_000 };
  if (typeof normalized.http_schema === "string") normalized.http_schema = normalized.http_schema.toLowerCase();
  return normalized;
}

export function normalizedAlibabaCloudTaskSettings(
  taskType: string,
  settings: Record<string, unknown> | undefined,
): Record<string, unknown> | undefined {
  if (settings === undefined) return undefined;
  const allowed = taskType === "text_embedding" ? ["input_type"]
    : taskType === "sparse_embedding" ? ["input_type", "return_token"]
      : taskType === "completion" ? ["parameters"]
        : [];
  const unknownField = Object.keys(settings).find((field) => !allowed.includes(field));
  if (unknownField) throw badRequest(`AlibabaCloud AI Search [task_settings] do not support [${unknownField}] for task type [${taskType}]`);

  const normalized = structuredClone(settings);
  if (normalized.input_type === null) delete normalized.input_type;
  if (normalized.input_type !== undefined && normalized.input_type !== null) {
    if (typeof normalized.input_type !== "string" || !INPUT_TYPES.has(normalized.input_type.toLowerCase())) {
      throw badRequest("AlibabaCloud AI Search [task_settings.input_type] must be [ingest], [search], [internal_ingest], or [internal_search]");
    }
    normalized.input_type = normalized.input_type.toLowerCase();
  }
  if (normalized.return_token !== undefined && typeof normalized.return_token !== "boolean") {
    throw badRequest("AlibabaCloud AI Search [task_settings.return_token] must be a boolean");
  }
  if (normalized.parameters !== undefined && !object(normalized.parameters)) {
    throw badRequest("AlibabaCloud AI Search [task_settings.parameters] must be an object");
  }
  return Object.keys(normalized).length === 0 ? undefined : normalized;
}

function mergedTaskSettings(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
): Record<string, unknown> {
  const configured = normalizedAlibabaCloudTaskSettings(endpoint.task_type, endpoint.task_settings) ?? {};
  const requestValue = request.task_settings;
  const requestSettingsValue = requestValue === undefined ? undefined : object(requestValue);
  if (requestValue !== undefined && requestSettingsValue === undefined) {
    throw badRequest("[task_settings] must be an object");
  }
  const requestSettings = requestValue === undefined
    ? {}
    : normalizedAlibabaCloudTaskSettings(endpoint.task_type, requestSettingsValue) ?? {};
  const merged = { ...configured, ...requestSettings };
  const configuredParameters = object(configured.parameters);
  const requestParameters = object(requestSettings.parameters);
  if (configuredParameters || requestParameters) {
    merged.parameters = { ...configuredParameters, ...requestParameters };
  }
  return merged;
}

function inputStrings(value: unknown, taskType: string): string[] {
  const inputs = typeof value === "string" ? [value] : value;
  if (!Array.isArray(inputs) || inputs.length === 0
    || inputs.some((entry) => typeof entry !== "string")) {
    throw badRequest(`AlibabaCloud AI Search [${taskType}] inference requires [input] as a string or non-empty array of strings`);
  }
  return inputs as string[];
}

function setting(endpoint: InferenceEndpointRecord, name: string): string {
  const value = endpoint.service_settings[name];
  if (typeof value !== "string" || value.length === 0) {
    throw badRequest(`AlibabaCloud AI Search requires [service_settings.${name}]`);
  }
  return value;
}

function requestUrl(endpoint: InferenceEndpointRecord, operation: string): URL {
  const host = setting(endpoint, "host");
  const workspace = setting(endpoint, "workspace");
  const serviceId = setting(endpoint, "service_id");
  const schema = typeof endpoint.service_settings.http_schema === "string"
    ? endpoint.service_settings.http_schema.toLowerCase()
    : "https";
  const parsedHost = new URL(`https://${host}`);
  const url = new URL(`${schema}://${parsedHost.host}`);
  url.pathname = ["", "v3", "openapi", "workspaces", workspace, operation, serviceId]
    .map((segment, index) => index === 0 ? segment : encodeURIComponent(segment))
    .join("/");
  return url;
}

function signal(timeoutMs: number): AbortSignal | undefined {
  return timeoutMs <= 0 ? undefined : AbortSignal.timeout(Math.max(1, Math.round(timeoutMs)));
}

async function sendRequest(
  endpoint: InferenceEndpointRecord,
  operation: string,
  payload: Record<string, unknown>,
  timeoutMs: number,
): Promise<unknown> {
  await honorInferenceRateLimit(endpoint);
  let response: Response;
  const requestSignal = signal(timeoutMs);
  try {
    response = await safeHttpRequest(requestUrl(endpoint, operation), {
      method: "POST",
      headers: {
        authorization: `Bearer ${setting(endpoint, "api_key")}`,
        "content-type": "application/json",
      },
      body: JSON.stringify(payload),
      ...(requestSignal ? { signal: requestSignal } : {}),
    });
  } catch (error) {
    if (error instanceof ApiError) throw error;
    throw new ApiError(502, "inference_exception", `AlibabaCloud AI Search ${operation} request failed: ${error instanceof Error ? error.message : String(error)}`);
  }

  const text = await response.text();
  let body: unknown;
  try {
    body = JSON.parse(text) as unknown;
  } catch {
    throw new ApiError(502, "inference_exception", `AlibabaCloud AI Search ${operation} service returned invalid JSON`);
  }
  if (!response.ok) {
    const errorBody = object(body);
    const providerMessage = typeof errorBody?.message === "string" ? errorBody.message
      : typeof errorBody?.error === "string" ? errorBody.error
        : `HTTP ${response.status}`;
    throw new ApiError(502, "inference_exception", `AlibabaCloud AI Search ${operation} request failed: ${providerMessage}`);
  }
  return body;
}

function responseResult(value: unknown, operation: string): Record<string, unknown> {
  const result = object(object(value)?.result);
  if (!result) throw new ApiError(502, "inference_exception", `AlibabaCloud AI Search ${operation} service returned no result`);
  return result;
}

function requestInputType(request: Record<string, unknown>, settings: Record<string, unknown>): string | undefined {
  const selected = request.input_type ?? settings.input_type;
  if (selected === undefined) return undefined;
  if (typeof selected !== "string") {
    throw badRequest("AlibabaCloud AI Search [input_type] must be [ingest], [search], [internal_ingest], or [internal_search]");
  }
  return inputType(selected, "AlibabaCloud AI Search [input_type]");
}

export async function executeAlibabaCloudInference(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Record<string, unknown>> {
  const taskSettings = mergedTaskSettings(endpoint, request);

  if (endpoint.task_type === "text_embedding" || endpoint.task_type === "sparse_embedding") {
    const inputs = inputStrings(request.input, endpoint.task_type);
    const selectedInputType = requestInputType(request, taskSettings);
    const sparse = endpoint.task_type === "sparse_embedding";
    const embeddings: unknown[] = [];
    for (let offset = 0; offset < inputs.length; offset += EMBEDDING_BATCH_SIZE) {
      const batch = inputs.slice(offset, offset + EMBEDDING_BATCH_SIZE);
      const payload: Record<string, unknown> = {
        input: batch,
        ...(selectedInputType === undefined ? {} : { input_type: selectedInputType }),
        ...(sparse && typeof taskSettings.return_token === "boolean" ? { return_token: taskSettings.return_token } : {}),
      };
      const operation = sparse ? "text-sparse-embedding" : "text-embedding";
      const result = responseResult(await sendRequest(endpoint, operation, payload, timeoutMs), operation);
      const rows = result[sparse ? "sparse_embeddings" : "embeddings"];
      if (!Array.isArray(rows) || rows.length !== batch.length) {
        throw new ApiError(502, "inference_exception", `AlibabaCloud AI Search ${operation} service returned an invalid embedding count`);
      }
      embeddings.push(...rows);
    }

    if (!sparse) {
      const vectors = embeddings.map((row) => object(row)?.embedding);
      if (vectors.some((vector) => !Array.isArray(vector)
        || vector.some((value) => typeof value !== "number" || !Number.isFinite(value)))) {
        throw new ApiError(502, "inference_exception", "AlibabaCloud AI Search text-embedding service returned invalid embeddings");
      }
      return { text_embedding: vectors.map((embedding) => ({ embedding })) };
    }

    const sparseEmbeddings = embeddings.map((row) => {
      const embedding = object(row)?.embedding;
      if (!Array.isArray(embedding)) {
        throw new ApiError(502, "inference_exception", "AlibabaCloud AI Search sparse-embedding service returned invalid embeddings");
      }
      const values: Record<string, number> = {};
      for (const item of embedding) {
        const tokenValue = object(item);
        if (!tokenValue || typeof tokenValue.weight !== "number" || !Number.isFinite(tokenValue.weight)) {
          throw new ApiError(502, "inference_exception", "AlibabaCloud AI Search sparse-embedding service returned invalid token weights");
        }
        const token = tokenValue.token === undefined ? tokenValue.token_id : tokenValue.token;
        const name = token === undefined || token === null ? "" : String(token);
        if (name.length > 0 && !name.includes(".") && tokenValue.weight > 0) values[name] = tokenValue.weight;
      }
      return { is_truncated: false, embedding: values };
    });
    return { sparse_embedding: sparseEmbeddings };
  }

  if (endpoint.task_type === "rerank") {
    if (typeof request.query !== "string") {
      throw badRequest("AlibabaCloud AI Search rerank inference requires [query] as a string");
    }
    const documents = inputStrings(request.input, endpoint.task_type);
    const topN = request.top_n;
    if (topN !== undefined && !positiveInteger(topN)) {
      throw badRequest("AlibabaCloud AI Search rerank [top_n] must be a positive integer");
    }
    const returnDocuments = request.return_documents;
    if (returnDocuments !== undefined && typeof returnDocuments !== "boolean") {
      throw badRequest("AlibabaCloud AI Search rerank [return_documents] must be a boolean");
    }
    const result = responseResult(await sendRequest(endpoint, "ranker", {
      query: request.query,
      docs: documents,
    }, timeoutMs), "rerank");
    const scores = result.scores;
    if (!Array.isArray(scores)) throw new ApiError(502, "inference_exception", "AlibabaCloud AI Search rerank service returned invalid rankings");
    return {
      rerank: scores.map((value) => {
        const score = object(value);
        if (!score || !Number.isSafeInteger(score.index) || (score.index as number) < 0
          || (score.index as number) >= documents.length || typeof score.score !== "number" || !Number.isFinite(score.score)) {
          throw new ApiError(502, "inference_exception", "AlibabaCloud AI Search rerank service returned invalid rankings");
        }
        const index = score.index as number;
        return {
          index,
          relevance_score: score.score,
          ...(returnDocuments === true ? { text: documents[index] } : {}),
        };
      }).slice(0, typeof topN === "number" ? topN : scores.length),
    };
  }

  if (endpoint.task_type === "completion") {
    const inputs = inputStrings(request.input, endpoint.task_type);
    if (inputs.length % 2 === 0) {
      throw badRequest("AlibabaCloud AI Search completion input must contain an odd number of messages, ending with the current user query");
    }
    const payload = {
      messages: inputs.map((content, index) => ({ role: index % 2 === 0 ? "user" : "assistant", content })),
      ...(object(taskSettings.parameters) ? { parameters: taskSettings.parameters } : {}),
    };
    const result = responseResult(await sendRequest(endpoint, "text-generation", payload, timeoutMs), "completion");
    if (typeof result.text !== "string") {
      throw new ApiError(502, "inference_exception", "AlibabaCloud AI Search completion service returned no completion text");
    }
    return { completion: [{ result: result.text }] };
  }

  throw badRequest(`AlibabaCloud AI Search inference service does not support task type [${endpoint.task_type}]`);
}
