import { ApiError, badRequest } from "./errors.js";
import { honorInferenceRateLimit } from "./inference-service.js";
import { safeHttpRequest } from "./safe-http.js";
import type { InferenceEndpointRecord } from "./types.js";
import { Buffer } from "node:buffer";

export const AZURE_AI_STUDIO_TASK_TYPES = new Set(["completion", "rerank", "text_embedding"]);

const PROVIDERS = new Set(["openai", "mistral", "meta", "microsoft_phi", "cohere", "databricks"]);
const VALID_INPUT_TYPES = new Set(["ingest", "search", "internal_ingest", "internal_search"]);
const DEFAULT_RATE_LIMIT = 240;
const MAX_EMBEDDING_BATCH_SIZE = 2_048;

type AzureAiStudioTaskType = "completion" | "rerank" | "text_embedding";

function object(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function requiredString(value: unknown, field: string): string {
  if (typeof value !== "string" || value.trim().length === 0) {
    throw badRequest(`Azure AI Studio requires [${field}]`);
  }
  return value.trim();
}

function positiveInteger(value: unknown): value is number {
  return Number.isSafeInteger(value) && (value as number) > 0;
}

function validateTarget(value: unknown): void {
  const target = requiredString(value, "service_settings.target");
  try {
    const url = new URL(target);
    if ((url.protocol !== "http:" && url.protocol !== "https:") || !url.hostname || url.username || url.password) {
      throw new Error("target must be an absolute HTTP URL");
    }
  } catch {
    throw badRequest("Azure AI Studio [service_settings.target] must be an absolute HTTP or HTTPS URL without credentials");
  }
}

function providerName(settings: Record<string, unknown>): string {
  return requiredString(settings.provider, "service_settings.provider").toLowerCase();
}

function endpointType(settings: Record<string, unknown>): string {
  return requiredString(settings.endpoint_type, "service_settings.endpoint_type").toLowerCase();
}

function validateProviderTask(taskType: string, settings: Record<string, unknown>): void {
  const provider = providerName(settings);
  const type = endpointType(settings);
  if (!PROVIDERS.has(provider)) {
    throw badRequest("Azure AI Studio [service_settings.provider] must be one of [openai], [mistral], [meta], [microsoft_phi], [cohere], or [databricks]");
  }
  if (type !== "token" && type !== "realtime") {
    throw badRequest("Azure AI Studio [service_settings.endpoint_type] must be [token] or [realtime]");
  }

  const tokenCompletionProviders = new Set(["openai", "meta", "cohere"]);
  const realtimeCompletionProviders = new Set(["mistral", "meta", "microsoft_phi", "databricks"]);
  const tokenEmbeddingProviders = new Set(["openai", "cohere"]);
  const supported = taskType === "completion"
    ? type === "token" ? tokenCompletionProviders : realtimeCompletionProviders
    : taskType === "text_embedding"
      ? type === "token" ? tokenEmbeddingProviders : new Set<string>()
      : taskType === "rerank"
        ? type === "token" ? new Set(["cohere"]) : new Set<string>()
        : new Set<string>();
  if (!supported.has(provider)) {
    throw badRequest(`Azure AI Studio [${taskType}] is not available for provider [${provider}] with endpoint type [${type}]`);
  }
}

export function validateAzureAiStudioServiceSettings(
  taskType: string,
  settings: Record<string, unknown>,
  allowManagedSettings = false,
): void {
  if (!AZURE_AI_STUDIO_TASK_TYPES.has(taskType)) {
    throw badRequest(`[task_type] [${taskType}] is not supported by the Azure AI Studio inference service`);
  }
  validateTarget(settings.target);
  requiredString(settings.api_key, "service_settings.api_key");
  providerName(settings);
  endpointType(settings);
  validateProviderTask(taskType, settings);

  const allowed = new Set(["api_key", "endpoint_type", "provider", "rate_limit", "target"]);
  if (taskType === "text_embedding") {
    for (const field of ["dimensions", "max_input_tokens", "similarity"]) allowed.add(field);
    if (allowManagedSettings) allowed.add("dimensions_set_by_user");
  }
  const unknownField = Object.keys(settings).find((field) => !allowed.has(field));
  if (unknownField) {
    throw badRequest(`Azure AI Studio service settings do not support [${unknownField}] for task type [${taskType}]`);
  }
  for (const field of ["dimensions", "max_input_tokens"]) {
    if (settings[field] !== undefined && !positiveInteger(settings[field])) {
      throw badRequest(`Azure AI Studio [service_settings.${field}] must be a positive integer`);
    }
  }
  if (settings.similarity !== undefined && (typeof settings.similarity !== "string"
    || !["cosine", "dot_product", "l2_norm"].includes(settings.similarity.toLowerCase()))) {
    throw badRequest("Azure AI Studio [service_settings.similarity] must be [cosine], [dot_product], or [l2_norm]");
  }
  if (allowManagedSettings && settings.dimensions_set_by_user !== undefined
    && typeof settings.dimensions_set_by_user !== "boolean") {
    throw badRequest("Azure AI Studio [service_settings.dimensions_set_by_user] must be a boolean");
  }
  if (settings.rate_limit !== undefined) {
    const rateLimit = object(settings.rate_limit);
    if (!rateLimit || Object.keys(rateLimit).some((field) => field !== "requests_per_minute")
      || !positiveInteger(rateLimit.requests_per_minute)) {
      throw badRequest("Azure AI Studio [service_settings.rate_limit] requires a positive integer [requests_per_minute]");
    }
  }
}

export function normalizedAzureAiStudioServiceSettings(
  taskType: string,
  settings: Record<string, unknown>,
): Record<string, unknown> {
  const normalized = structuredClone(settings);
  normalized.provider = providerName(settings);
  normalized.endpoint_type = endpointType(settings);
  normalized.rate_limit ??= { requests_per_minute: DEFAULT_RATE_LIMIT };
  if (taskType === "text_embedding") {
    normalized.dimensions_set_by_user = typeof normalized.dimensions === "number"
      ? true
      : normalized.dimensions_set_by_user ?? false;
    if (typeof normalized.similarity === "string") normalized.similarity = normalized.similarity.toLowerCase();
  }
  return normalized;
}

export function validateAzureAiStudioTaskSettings(taskType: string, settings: Record<string, unknown>): void {
  const allowed = taskType === "completion" ? ["temperature", "top_p", "do_sample", "max_new_tokens"]
    : taskType === "text_embedding" ? ["user"]
      : taskType === "rerank" ? ["return_documents", "top_n"] : [];
  const unknownField = Object.keys(settings).find((field) => !allowed.includes(field));
  if (unknownField) {
    throw badRequest(`Azure AI Studio [task_settings] do not support [${unknownField}] for task type [${taskType}]`);
  }
  for (const field of ["temperature", "top_p"]) {
    const value = settings[field];
    if (value !== undefined && (typeof value !== "number" || !Number.isFinite(value) || value < 0 || value > 2)) {
      throw badRequest(`Azure AI Studio [task_settings.${field}] must be a number between [0] and [2]`);
    }
  }
  if (settings.do_sample !== undefined && typeof settings.do_sample !== "boolean") {
    throw badRequest("Azure AI Studio [task_settings.do_sample] must be a boolean");
  }
  if (settings.max_new_tokens !== undefined && !positiveInteger(settings.max_new_tokens)) {
    throw badRequest("Azure AI Studio [task_settings.max_new_tokens] must be a positive integer");
  }
  if (settings.user !== undefined && typeof settings.user !== "string") {
    throw badRequest("Azure AI Studio [task_settings.user] must be a string");
  }
  if (settings.return_documents !== undefined && typeof settings.return_documents !== "boolean") {
    throw badRequest("Azure AI Studio [task_settings.return_documents] must be a boolean");
  }
  if (settings.top_n !== undefined && !positiveInteger(settings.top_n)) {
    throw badRequest("Azure AI Studio [task_settings.top_n] must be a positive integer");
  }
}

export function normalizedAzureAiStudioTaskSettings(
  taskType: string,
  settings: Record<string, unknown> | undefined,
): Record<string, unknown> | undefined {
  if (settings === undefined) return undefined;
  validateAzureAiStudioTaskSettings(taskType, settings);
  return Object.keys(settings).length === 0 ? undefined : structuredClone(settings);
}

function requestTaskSettings(endpoint: InferenceEndpointRecord, request: Record<string, unknown>): Record<string, unknown> {
  const configured = object(endpoint.task_settings) ?? {};
  const overrides = request.task_settings === undefined ? {} : object(request.task_settings);
  if (!overrides) throw badRequest("Azure AI Studio [task_settings] must be an object");
  const settings = structuredClone(configured);
  for (const [field, value] of Object.entries(overrides)) {
    if (value === null) delete settings[field];
    else settings[field] = structuredClone(value);
  }
  validateAzureAiStudioTaskSettings(endpoint.task_type, settings);
  return settings;
}

function serviceString(endpoint: InferenceEndpointRecord, field: string): string {
  return requiredString(endpoint.service_settings[field], `service_settings.${field}`);
}

function requestUrl(endpoint: InferenceEndpointRecord): URL {
  const target = new URL(serviceString(endpoint, "target"));
  const provider = serviceString(endpoint, "provider").toLowerCase();
  const type = serviceString(endpoint, "endpoint_type").toLowerCase();
  const taskType = endpoint.task_type;
  const providerDirect = provider === "openai" || type === "realtime";
  if (taskType === "rerank") {
    target.pathname = `${target.pathname.replace(/\/$/, "")}/v1/rerank`;
  } else if (!providerDirect) {
    const path = taskType === "text_embedding" ? "/v1/embeddings" : "/v1/chat/completions";
    target.pathname = `${target.pathname.replace(/\/$/, "")}${path}`;
  }
  return target;
}

function authHeaders(endpoint: InferenceEndpointRecord, streaming: boolean): Record<string, string> {
  const apiKey = serviceString(endpoint, "api_key");
  const provider = serviceString(endpoint, "provider").toLowerCase();
  const type = serviceString(endpoint, "endpoint_type").toLowerCase();
  const authorization = provider === "openai" ? undefined
    : type === "realtime" ? `Bearer ${apiKey}` : apiKey;
  return {
    ...(provider === "openai" ? { "api-key": apiKey } : authorization === undefined ? {} : { authorization }),
    "content-type": "application/json",
    accept: streaming ? "text/event-stream" : "application/json",
  };
}

function timeoutSignal(timeoutMs: number): AbortSignal | undefined {
  return timeoutMs <= 0 ? undefined : AbortSignal.timeout(Math.max(1, Math.round(timeoutMs)));
}

function providerError(status: number): ApiError {
  const mappedStatus = status === 429 || status === 503 ? status : status >= 400 && status < 500 ? status : 502;
  return new ApiError(mappedStatus, "inference_exception", `Azure AI Studio inference service returned HTTP status [${status}]`);
}

async function sendRequest(
  endpoint: InferenceEndpointRecord,
  payload: Record<string, unknown>,
  timeoutMs: number,
  streaming = false,
): Promise<Response> {
  await honorInferenceRateLimit(endpoint);
  let response: Response;
  try {
    const signal = timeoutSignal(timeoutMs);
    response = await safeHttpRequest(requestUrl(endpoint), {
      method: "POST",
      headers: authHeaders(endpoint, streaming),
      body: JSON.stringify(payload),
      ...(signal === undefined ? {} : { signal }),
    });
  } catch (error) {
    if (error instanceof ApiError && error.statusCode === 400) throw error;
    throw new ApiError(502, "inference_exception", "unable to complete request to the Azure AI Studio inference service");
  }
  if (!response.ok) {
    await response.body?.cancel().catch(() => undefined);
    throw providerError(response.status);
  }
  if (streaming && !response.body) {
    throw new ApiError(502, "inference_exception", "Azure AI Studio inference service returned no stream body");
  }
  return response;
}

async function responseObject(response: Response): Promise<Record<string, unknown>> {
  let result: unknown;
  try {
    result = await response.json() as unknown;
  } catch {
    throw new ApiError(502, "inference_exception", "Azure AI Studio inference service returned an invalid JSON response");
  }
  const parsed = object(result);
  if (!parsed) throw new ApiError(502, "inference_exception", "Azure AI Studio inference service returned an invalid JSON response");
  return parsed;
}

function requestInputs(value: unknown, taskType: string): string[] {
  if (typeof value === "string") return [value];
  if (Array.isArray(value) && value.length > 0 && value.every((entry) => typeof entry === "string")) {
    return value as string[];
  }
  throw badRequest(`Azure AI Studio [${taskType}] inference requires [input] as a string or a non-empty array of strings`);
}

function truncateText(input: string, maxInputTokens: unknown): { input: string; truncated: boolean } {
  if (!positiveInteger(maxInputTokens)) return { input, truncated: false };
  const characters = Array.from(input);
  const maxCharacters = maxInputTokens * 3;
  return { input: characters.slice(0, maxCharacters).join(""), truncated: characters.length > maxCharacters };
}

function inputType(value: unknown): string | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value !== "string" || !VALID_INPUT_TYPES.has(value.toLowerCase())) {
    throw badRequest("Azure AI Studio [input_type] must be [ingest], [search], [internal_ingest], or [internal_search]");
  }
  const normalized = value.toLowerCase();
  return normalized === "ingest" || normalized === "internal_ingest" ? "document" : "query";
}

export function parseAzureAiStudioEmbedding(value: unknown): number[] | undefined {
  if (typeof value === "string") {
    if (!/^[A-Za-z0-9+/]+={0,2}$/.test(value) || value.length % 4 === 1) return undefined;
    const unpadded = value.replace(/=+$/, "");
    const bytes = Buffer.from(unpadded.padEnd(Math.ceil(unpadded.length / 4) * 4, "="), "base64");
    if (bytes.length % 4 !== 0 || bytes.toString("base64").replace(/=+$/, "") !== unpadded) return undefined;
    const embedding: number[] = [];
    for (let offset = 0; offset < bytes.length; offset += 4) embedding.push(bytes.readFloatLE(offset));
    return embedding.every(Number.isFinite) ? embedding : undefined;
  }
  if (!Array.isArray(value) || value.some((entry) => typeof entry !== "number" || !Number.isFinite(entry))) return undefined;
  return value as number[];
}

async function executeEmbeddings(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Record<string, unknown>> {
  const inputs = requestInputs(request.input, endpoint.task_type);
  const taskSettings = requestTaskSettings(endpoint, request);
  const settings = endpoint.service_settings;
  const providerInputType = inputType(request.input_type);
  const embeddings: Array<{ embedding: number[]; is_truncated: boolean }> = [];
  const maxInputTokens = settings.max_input_tokens;

  for (let start = 0; start < inputs.length; start += MAX_EMBEDDING_BATCH_SIZE) {
    const batch = inputs.slice(start, start + MAX_EMBEDDING_BATCH_SIZE);
    const truncated = batch.map((input) => truncateText(input, maxInputTokens));
    const payload: Record<string, unknown> = {
      input: truncated.map((entry) => entry.input),
      ...(typeof taskSettings.user === "string" ? { user: taskSettings.user } : {}),
      ...(settings.dimensions_set_by_user === true && typeof settings.dimensions === "number"
        ? { dimensions: settings.dimensions }
        : {}),
      ...(providerInputType === undefined ? {} : { input_type: providerInputType }),
    };
    const raw = await responseObject(await sendRequest(endpoint, payload, timeoutMs));
    const data = Array.isArray(raw.data) ? raw.data.map(object).filter((entry): entry is Record<string, unknown> => entry !== undefined) : [];
    if (data.length !== batch.length) {
      throw new ApiError(502, "inference_exception", "Azure AI Studio inference service returned an invalid number of embeddings");
    }
    for (let index = 0; index < data.length; index += 1) {
      const embedding = parseAzureAiStudioEmbedding(data[index]!.embedding);
      if (!embedding) throw new ApiError(502, "inference_exception", "Azure AI Studio inference service returned invalid embedding values");
      embeddings.push({ embedding, is_truncated: truncated[index]!.truncated });
    }
  }
  return { text_embedding: embeddings };
}

function completionPayload(input: string, settings: Record<string, unknown>, type: string): Record<string, unknown> {
  const parameters: Record<string, unknown> = {};
  for (const field of ["temperature", "top_p", "do_sample", "max_new_tokens"]) {
    if (settings[field] !== undefined) parameters[field] = settings[field];
  }
  if (type === "realtime") {
    return {
      input_data: { input_string: [{ role: "user", content: input }] },
      ...(Object.keys(parameters).length === 0 ? {} : { parameters }),
    };
  }
  return {
    messages: [{ role: "user", content: input }],
    ...(Object.keys(parameters).length === 0 ? {} : { parameters }),
  };
}

export function azureAiStudioCompletionResults(
  raw: Record<string, unknown>,
  type: string,
): Array<{ result: string }> {
  if (type === "realtime" && typeof raw.output === "string") return [{ result: raw.output }];
  const choices = Array.isArray(raw.choices) ? raw.choices.map(object).filter((entry): entry is Record<string, unknown> => entry !== undefined) : [];
  const results = choices.map((choice) => {
    const message = object(choice.message);
    const content = message?.content;
    return typeof content === "string" ? content : undefined;
  }).filter((entry): entry is string => entry !== undefined);
  if (results.length === 0) {
    throw new ApiError(502, "inference_exception", "Azure AI Studio inference service returned no completion text");
  }
  return results.map((result) => ({ result }));
}

async function executeCompletion(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Record<string, unknown>> {
  if (typeof request.input !== "string") throw badRequest("Azure AI Studio completion inference requires [input] as a string");
  const settings = requestTaskSettings(endpoint, request);
  const type = serviceString(endpoint, "endpoint_type").toLowerCase();
  const raw = await responseObject(await sendRequest(endpoint, completionPayload(request.input, settings, type), timeoutMs));
  return { completion: azureAiStudioCompletionResults(raw, type) };
}

async function executeRerank(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Record<string, unknown>> {
  if (typeof request.query !== "string" || request.query.length === 0) {
    throw badRequest("Azure AI Studio rerank inference requires [query] as a non-empty string");
  }
  const documents = requestInputs(request.input, endpoint.task_type);
  const taskSettings = requestTaskSettings(endpoint, request);
  const topN = request.top_n ?? taskSettings.top_n;
  const returnDocuments = request.return_documents ?? taskSettings.return_documents;
  if (topN !== undefined && !positiveInteger(topN)) throw badRequest("Azure AI Studio [top_n] must be a positive integer");
  if (returnDocuments !== undefined && typeof returnDocuments !== "boolean") {
    throw badRequest("Azure AI Studio [return_documents] must be a boolean");
  }
  const payload: Record<string, unknown> = {
    documents,
    query: request.query,
    ...(topN === undefined ? {} : { top_n: topN }),
    ...(returnDocuments === undefined ? {} : { return_documents: returnDocuments }),
  };
  const raw = await responseObject(await sendRequest(endpoint, payload, timeoutMs));
  const results = Array.isArray(raw.results) ? raw.results.map(object).filter((entry): entry is Record<string, unknown> => entry !== undefined) : [];
  if (results.length === 0) throw new ApiError(502, "inference_exception", "Azure AI Studio inference service returned no reranking results");
  const ranked = results.map((result) => {
    const index = result.index;
    const score = result.relevance_score;
    if (!Number.isSafeInteger(index) || (index as number) < 0 || (index as number) >= documents.length
      || typeof score !== "number" || !Number.isFinite(score)) {
      throw new ApiError(502, "inference_exception", "Azure AI Studio inference service returned invalid reranking results");
    }
    const document = object(result.document);
    return { index, relevance_score: score, ...(typeof document?.text === "string" ? { text: document.text } : {}) };
  });
  return { rerank: ranked };
}

export async function executeAzureAiStudioInference(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Record<string, unknown>> {
  if (endpoint.task_type === "text_embedding") return executeEmbeddings(endpoint, request, timeoutMs);
  if (endpoint.task_type === "completion") return executeCompletion(endpoint, request, timeoutMs);
  if (endpoint.task_type === "rerank") return executeRerank(endpoint, request, timeoutMs);
  throw badRequest(`Azure AI Studio does not support task type [${endpoint.task_type}]`);
}

export async function azureAiStudioCompletionStream(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Response> {
  if (endpoint.task_type !== "completion") throw badRequest("Azure AI Studio streaming requires a [completion] endpoint");
  if (typeof request.input !== "string") throw badRequest("Azure AI Studio completion inference requires [input] as a string");
  const taskSettings = requestTaskSettings(endpoint, request);
  const type = serviceString(endpoint, "endpoint_type").toLowerCase();
  return sendRequest(endpoint, { ...completionPayload(request.input, taskSettings, type), stream: true }, timeoutMs, true);
}

export async function* wrapAzureAiStudioCompletionStream(body: ReadableStream<Uint8Array>): AsyncGenerator<Uint8Array> {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  const encoder = new TextEncoder();
  let pending = "";
  let sawDone = false;
  const processFrame = (frame: string): Uint8Array | undefined => {
    const data = frame.split(/\r?\n/).filter((line) => line.startsWith("data:"))
      .map((line) => line.slice(5).trimStart()).join("\n");
    if (!data) return undefined;
    if (data === "[DONE]") {
      sawDone = true;
      return encoder.encode("event: message\ndata: [DONE]\n\n");
    }
    try {
      const parsed = object(JSON.parse(data));
      if (!parsed) return undefined;
      const choices = Array.isArray(parsed.choices)
        ? parsed.choices.map(object).filter((entry): entry is Record<string, unknown> => entry !== undefined)
        : [];
      const completion = choices.flatMap((choice) => {
        const delta = object(choice.delta)?.content ?? choice.text;
        return typeof delta === "string" && delta.length > 0 ? [{ delta }] : [];
      });
      if (completion.length === 0 && typeof parsed.output === "string" && parsed.output.length > 0) {
        completion.push({ delta: parsed.output });
      }
      return completion.length === 0
        ? undefined
        : encoder.encode(`event: message\ndata: ${JSON.stringify({ completion })}\n\n`);
    } catch {
      return undefined;
    }
  };

  while (true) {
    const { done, value } = await reader.read();
    pending += decoder.decode(value, { stream: !done });
    let boundary = pending.search(/\r?\n\r?\n/);
    while (boundary >= 0) {
      const frame = pending.slice(0, boundary);
      const delimiter = /^\r?\n\r?\n/.exec(pending.slice(boundary))?.[0].length ?? 2;
      pending = pending.slice(boundary + delimiter);
      const chunk = processFrame(frame);
      if (chunk) yield chunk;
      if (sawDone) {
        await reader.cancel();
        return;
      }
      boundary = pending.search(/\r?\n\r?\n/);
    }
    if (done) break;
  }
  if (pending.trim()) {
    const chunk = processFrame(pending);
    if (chunk) yield chunk;
  }
  if (!sawDone) yield encoder.encode("event: message\ndata: [DONE]\n\n");
}
