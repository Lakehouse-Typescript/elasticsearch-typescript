import { ApiError, badRequest } from "./errors.js";
import { honorInferenceRateLimit } from "./inference-service.js";
import { safeHttpRequest } from "./safe-http.js";
import type { InferenceEndpointRecord } from "./types.js";

export const WATSONXAI_TASK_TYPES = new Set(["text_embedding", "completion", "chat_completion", "rerank"]);

const DEFAULT_RATE_LIMIT = 120;
const MAX_EMBEDDING_BATCH_SIZE = 1_000;
const IAM_TOKEN_URL = new URL("https://iam.cloud.ibm.com/identity/token");
const VALID_INPUT_TYPES = new Set(["unspecified", "internal_ingest", "internal_search"]);

function object(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function requiredString(value: unknown, field: string): string {
  if (typeof value !== "string" || value.length === 0) {
    throw badRequest(`IBM watsonx requires [${field}]`);
  }
  return value;
}

function positiveInteger(value: unknown): boolean {
  return Number.isSafeInteger(value) && (value as number) > 0;
}

function validateInputType(request: Record<string, unknown>): void {
  const value = request.input_type;
  if (value === undefined || value === null) return;
  if (typeof value !== "string" || !VALID_INPUT_TYPES.has(value.toLowerCase())) {
    throw badRequest("IBM watsonx [input_type] supports [unspecified], [internal_ingest], and [internal_search]");
  }
}

function validateHost(value: unknown): void {
  if (typeof value !== "string" || value.length === 0 || value.trim() !== value) {
    throw badRequest("IBM watsonx [service_settings.url] must be a host name");
  }
  try {
    const parsed = new URL(`https://${value}`);
    if (!parsed.hostname || parsed.username || parsed.password || parsed.pathname !== "/" || parsed.search || parsed.hash
      || value.includes("/") || value.includes("?") || value.includes("#") || value.includes("@")) {
      throw new Error("watsonx url must be a host name");
    }
  } catch {
    throw badRequest("IBM watsonx [service_settings.url] must be a host name");
  }
}

export function validateWatsonxServiceSettings(taskType: string, settings: Record<string, unknown>): void {
  if (!WATSONXAI_TASK_TYPES.has(taskType)) {
    throw badRequest(`[task_type] [${taskType}] is not supported by the IBM watsonx inference service`);
  }
  for (const field of ["api_key", "api_version", "model_id", "project_id"]) {
    requiredString(settings[field], `service_settings.${field}`);
  }
  validateHost(settings.url);

  const allowed = new Set(["api_key", "api_version", "model_id", "project_id", "rate_limit", "url"]);
  if (taskType === "text_embedding") {
    for (const field of ["dimensions", "max_input_tokens", "similarity"]) allowed.add(field);
  }
  const unknownField = Object.keys(settings).find((field) => !allowed.has(field));
  if (unknownField) {
    throw badRequest(`IBM watsonx service settings do not support [${unknownField}] for task type [${taskType}]`);
  }
  for (const field of ["dimensions", "max_input_tokens"]) {
    if (settings[field] !== undefined && !positiveInteger(settings[field])) {
      throw badRequest(`IBM watsonx [service_settings.${field}] must be a positive integer`);
    }
  }
  if (settings.similarity !== undefined && (typeof settings.similarity !== "string"
    || !["cosine", "dot_product", "l2_norm"].includes(settings.similarity.toLowerCase()))) {
    throw badRequest("IBM watsonx [service_settings.similarity] must be [cosine], [dot_product], or [l2_norm]");
  }
  if (settings.rate_limit !== undefined) {
    const rateLimit = object(settings.rate_limit);
    if (!rateLimit || Object.keys(rateLimit).some((field) => field !== "requests_per_minute")
      || !positiveInteger(rateLimit.requests_per_minute)) {
      throw badRequest("IBM watsonx [service_settings.rate_limit] requires a positive integer [requests_per_minute]");
    }
  }
}

export function normalizedWatsonxServiceSettings(
  taskType: string,
  settings: Record<string, unknown>,
): Record<string, unknown> {
  const normalized = structuredClone(settings);
  normalized.rate_limit ??= { requests_per_minute: DEFAULT_RATE_LIMIT };
  if (taskType === "text_embedding") {
    normalized.similarity = typeof normalized.similarity === "string" ? normalized.similarity.toLowerCase() : "dot_product";
  }
  return normalized;
}

export function normalizedWatsonxTaskSettings(
  taskType: string,
  value: Record<string, unknown> | undefined,
): Record<string, unknown> | undefined {
  if (value === undefined) return undefined;
  const allowed = taskType === "rerank" ? ["return_documents", "top_n", "truncate_input_tokens"] : [];
  const unknownField = Object.keys(value).find((field) => !allowed.includes(field));
  if (unknownField) {
    throw badRequest(`IBM watsonx [task_settings] do not support [${unknownField}] for task type [${taskType}]`);
  }
  const normalized = structuredClone(value);
  for (const field of ["top_n", "truncate_input_tokens"]) {
    if (normalized[field] !== undefined && !positiveInteger(normalized[field])) {
      throw badRequest(`IBM watsonx [task_settings.${field}] must be a positive integer`);
    }
  }
  if (normalized.return_documents !== undefined && typeof normalized.return_documents !== "boolean") {
    throw badRequest("IBM watsonx [task_settings.return_documents] must be a boolean");
  }
  return Object.keys(normalized).length === 0 ? undefined : normalized;
}

function endpointSettings(endpoint: InferenceEndpointRecord): Record<string, unknown> {
  return endpoint.service_settings;
}

function serviceString(endpoint: InferenceEndpointRecord, field: string): string {
  return requiredString(endpointSettings(endpoint)[field], `service_settings.${field}`);
}

function requestUrl(endpoint: InferenceEndpointRecord): URL {
  const host = serviceString(endpoint, "url");
  const path = endpoint.task_type === "text_embedding" ? "/ml/v1/text/embeddings"
    : endpoint.task_type === "rerank" ? "/ml/v1/text/reranks" : "/ml/v1/text/chat";
  const url = new URL(`https://${host}${path}`);
  url.searchParams.set("version", serviceString(endpoint, "api_version"));
  return url;
}

function timeoutSignal(timeoutMs: number): AbortSignal | undefined {
  return timeoutMs <= 0 ? undefined : AbortSignal.timeout(Math.max(1, Math.round(timeoutMs)));
}

function providerError(status: number, phase: "IAM" | "inference"): ApiError {
  const mappedStatus = status >= 400 && status <= 499 ? status : status === 503 ? 503 : 502;
  return new ApiError(
    mappedStatus,
    "inference_exception",
    phase === "IAM"
      ? "unable to authenticate with the IBM watsonx inference service"
      : `IBM watsonx inference service returned HTTP status [${status}]`,
  );
}

async function accessToken(endpoint: InferenceEndpointRecord, timeoutMs: number): Promise<string> {
  const apiKey = serviceString(endpoint, "api_key");
  const signal = timeoutSignal(timeoutMs);
  let response: Response;
  try {
    response = await safeHttpRequest(IAM_TOKEN_URL, {
      method: "POST",
      headers: { "content-type": "application/x-www-form-urlencoded", accept: "application/json" },
      body: new URLSearchParams({
        grant_type: "urn:ibm:params:oauth:grant-type:apikey",
        apikey: apiKey,
      }).toString(),
      ...(signal === undefined ? {} : { signal }),
    });
  } catch {
    throw new ApiError(502, "inference_exception", "unable to authenticate with the IBM watsonx inference service");
  }
  if (!response.ok) {
    await response.body?.cancel().catch(() => undefined);
    throw providerError(response.status, "IAM");
  }
  let result: unknown;
  try {
    result = await response.json() as unknown;
  } catch {
    throw new ApiError(502, "inference_exception", "IBM IAM returned an invalid access token response");
  }
  const token = object(result)?.access_token;
  if (typeof token !== "string" || token.length === 0) {
    throw new ApiError(502, "inference_exception", "IBM IAM returned an invalid access token response");
  }
  return token;
}

async function sendRequest(
  endpoint: InferenceEndpointRecord,
  payload: Record<string, unknown>,
  timeoutMs: number,
  streaming = false,
): Promise<Response> {
  await honorInferenceRateLimit(endpoint);
  const token = await accessToken(endpoint, timeoutMs);
  const signal = timeoutSignal(timeoutMs);
  let response: Response;
  try {
    response = await safeHttpRequest(requestUrl(endpoint), {
      method: "POST",
      headers: { authorization: `Bearer ${token}`, "content-type": "application/json", accept: streaming ? "text/event-stream" : "application/json" },
      body: JSON.stringify(payload),
      ...(signal === undefined ? {} : { signal }),
    });
  } catch {
    throw new ApiError(502, "inference_exception", "unable to complete request to the IBM watsonx inference service");
  }
  if (!response.ok) {
    await response.body?.cancel().catch(() => undefined);
    throw providerError(response.status, "inference");
  }
  if (streaming && !response.body) {
    throw new ApiError(502, "inference_exception", "IBM watsonx inference service returned no stream body");
  }
  return response;
}

async function responseJson(response: Response, message: string): Promise<Record<string, unknown>> {
  let result: unknown;
  try {
    result = await response.json() as unknown;
  } catch {
    throw new ApiError(502, "inference_exception", message);
  }
  const parsed = object(result);
  if (!parsed) throw new ApiError(502, "inference_exception", message);
  return parsed;
}

function inputStrings(value: unknown, taskType: string): string[] {
  const values = typeof value === "string" ? [value] : value;
  if (!Array.isArray(values) || values.length === 0
    || values.some((entry) => typeof entry !== "string" || entry.length === 0)) {
    throw badRequest(`IBM watsonx [${taskType}] inference requires [input] as a non-empty string or array of strings`);
  }
  return values as string[];
}

function embeddingInput(value: string, maxInputTokens: unknown): { input: string; truncated: boolean } {
  if (!positiveInteger(maxInputTokens)) return { input: value, truncated: false };
  const maxCharacters = Math.max(1, (maxInputTokens as number) * 3);
  return value.length > maxCharacters
    ? { input: value.slice(0, maxCharacters), truncated: true }
    : { input: value, truncated: false };
}

async function executeEmbeddings(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Record<string, unknown>> {
  const inputs = inputStrings(request.input, endpoint.task_type);
  const vectors: Array<{ embedding: number[]; is_truncated?: boolean }> = [];
  const maxInputTokens = endpointSettings(endpoint).max_input_tokens;
  for (let start = 0; start < inputs.length; start += MAX_EMBEDDING_BATCH_SIZE) {
    const batch = inputs.slice(start, start + MAX_EMBEDDING_BATCH_SIZE)
      .map((input) => embeddingInput(input, maxInputTokens));
    const raw = await responseJson(await sendRequest(endpoint, {
      inputs: batch.map((entry) => entry.input),
      model_id: serviceString(endpoint, "model_id"),
      project_id: serviceString(endpoint, "project_id"),
    }, timeoutMs), "IBM watsonx inference service returned an invalid embeddings response");
    const results = Array.isArray(raw.results) ? raw.results.map(object) : [];
    if (results.length !== batch.length || results.some((result) => !result || !Array.isArray(result.embedding)
      || result.embedding.some((value) => typeof value !== "number" || !Number.isFinite(value)))) {
      throw new ApiError(502, "inference_exception", "IBM watsonx inference service returned invalid embedding values");
    }
    vectors.push(...results.map((result, index) => ({
      embedding: result!.embedding as number[],
      ...(positiveInteger(maxInputTokens) ? { is_truncated: batch[index]!.truncated } : {}),
    })));
  }
  return { text_embedding: vectors };
}

function rerankTaskSettings(endpoint: InferenceEndpointRecord, request: Record<string, unknown>): Record<string, unknown> {
  const configured = normalizedWatsonxTaskSettings(endpoint.task_type, object(endpoint.task_settings)) ?? {};
  if (request.task_settings !== undefined && !object(request.task_settings)) {
    throw badRequest("IBM watsonx [task_settings] must be an object");
  }
  const incoming = normalizedWatsonxTaskSettings(endpoint.task_type, object(request.task_settings)) ?? {};
  const merged: Record<string, unknown> = { ...configured, ...incoming };
  for (const field of ["top_n", "return_documents", "truncate_input_tokens"] as const) {
    if (request[field] !== undefined) merged[field] = request[field];
  }
  return normalizedWatsonxTaskSettings(endpoint.task_type, merged) ?? {};
}

async function executeRerank(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Record<string, unknown>> {
  if (typeof request.query !== "string" || request.query.length === 0) {
    throw badRequest("IBM watsonx rerank inference requires [query] as a non-empty string");
  }
  const inputs = inputStrings(request.input, endpoint.task_type);
  const settings = rerankTaskSettings(endpoint, request);
  const topN = settings.top_n;
  const returnDocuments = settings.return_documents;
  const truncateInputTokens = settings.truncate_input_tokens;
  const raw = await responseJson(await sendRequest(endpoint, {
    model_id: serviceString(endpoint, "model_id"),
    query: request.query,
    inputs: inputs.map((text) => ({ text })),
    project_id: serviceString(endpoint, "project_id"),
    parameters: {
      ...(truncateInputTokens === undefined ? {} : { truncate_input_tokens: truncateInputTokens }),
      return_options: {
        ...(returnDocuments === undefined ? {} : { inputs: returnDocuments }),
        ...(topN === undefined ? {} : { top_n: topN }),
      },
    },
  }, timeoutMs), "IBM watsonx inference service returned an invalid rerank response");
  const results = Array.isArray(raw.results) ? raw.results.map(object) : [];
  if (results.length === 0) {
    throw new ApiError(502, "inference_exception", "IBM watsonx inference service returned no reranking results");
  }
  const ranked = results.map((result) => {
    const index = result?.index;
    const score = result?.score ?? result?.relevance_score;
    const document = object(result?.input);
    if (!Number.isSafeInteger(index) || (index as number) < 0 || (index as number) >= inputs.length
      || typeof score !== "number" || !Number.isFinite(score)) {
      throw new ApiError(502, "inference_exception", "IBM watsonx inference service returned invalid reranking results");
    }
    return {
      index: index as number,
      relevance_score: score,
      ...(typeof document?.text === "string" ? { text: document.text } : {}),
    };
  });
  return { rerank: ranked.slice(0, typeof topN === "number" ? topN : ranked.length) };
}

function generationTaskSettings(endpoint: InferenceEndpointRecord, request: Record<string, unknown>): Record<string, unknown> {
  if (request.task_settings !== undefined && !object(request.task_settings)) {
    throw badRequest("IBM watsonx [task_settings] must be an object");
  }
  return {
    ...(object(endpoint.task_settings) ?? {}),
    ...(object(request.task_settings) ?? {}),
  };
}

function generationPayload(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  streaming: boolean,
): Record<string, unknown> {
  validateInputType(request);
  const messages = endpoint.task_type === "completion"
    ? typeof request.input === "string" && request.input.length > 0
      ? [{ role: "user", content: request.input }]
      : undefined
    : request.messages;
  if (!Array.isArray(messages) || messages.length === 0 || messages.some((message) => !object(message))) {
    throw badRequest(endpoint.task_type === "completion"
      ? "IBM watsonx completion inference requires [input] as a non-empty string"
      : "IBM watsonx chat_completion inference requires a non-empty [messages] array of objects");
  }
  const model = request.model ?? serviceString(endpoint, "model_id");
  if (typeof model !== "string" || model.length === 0) {
    throw badRequest("IBM watsonx [model] must be a non-empty string");
  }
  const settings = generationTaskSettings(endpoint, request);
  const payload: Record<string, unknown> = {
    ...settings,
    ...request,
    project_id: serviceString(endpoint, "project_id"),
    model,
    messages,
    ...(streaming ? { stream: true } : {}),
  };
  for (const field of ["input", "input_type", "task_settings", "task_type", "inference_id", "timeout", "stream_options"]) {
    delete payload[field];
  }
  if (streaming) payload.stream = true;
  else delete payload.stream;
  return payload;
}

function completionResult(raw: Record<string, unknown>): Record<string, unknown> {
  const choices = Array.isArray(raw.choices) ? raw.choices.map(object).filter((choice) => choice !== undefined) : [];
  if (choices.length === 0) {
    throw new ApiError(502, "inference_exception", "IBM watsonx inference service returned no completion choices");
  }
  return {
    completion: choices.map((choice) => {
      const message = object(choice.message);
      return { result: String(message?.content ?? choice.text ?? "") };
    }),
  };
}

export async function executeWatsonxInference(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Record<string, unknown>> {
  validateInputType(request);
  if (endpoint.task_type === "text_embedding") return executeEmbeddings(endpoint, request, timeoutMs);
  if (endpoint.task_type === "rerank") return executeRerank(endpoint, request, timeoutMs);
  const raw = await responseJson(await sendRequest(endpoint, generationPayload(endpoint, request, false), timeoutMs),
    "IBM watsonx inference service returned an invalid completion response");
  if (endpoint.task_type === "completion") return completionResult(raw);
  if (!Array.isArray(raw.choices) || raw.choices.length === 0) {
    throw new ApiError(502, "inference_exception", "IBM watsonx inference service returned no chat completion choices");
  }
  return raw;
}

export async function watsonxCompletionStream(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Response> {
  if (endpoint.task_type !== "completion") throw badRequest("IBM watsonx streaming requires a [completion] endpoint");
  return sendRequest(endpoint, generationPayload(endpoint, request, true), timeoutMs, true);
}

export async function watsonxChatCompletionStream(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Response> {
  if (endpoint.task_type !== "chat_completion") throw badRequest("IBM watsonx streaming requires a [chat_completion] endpoint");
  return sendRequest(endpoint, generationPayload(endpoint, request, true), timeoutMs, true);
}
