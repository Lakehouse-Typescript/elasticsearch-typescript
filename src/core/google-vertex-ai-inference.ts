import { createHash, createSign } from "node:crypto";
import { ApiError, badRequest } from "./errors.js";
import { honorInferenceRateLimit } from "./inference-service.js";
import { safeHttpRequest } from "./safe-http.js";
import type { InferenceEndpointRecord } from "./types.js";

export const GOOGLE_VERTEX_AI_TASK_TYPES = new Set(["text_embedding", "rerank", "completion", "chat_completion"]);
const MODEL_GARDEN_PROVIDERS = new Set(["google", "anthropic", "meta", "hugging_face", "mistral", "ai21"]);
const INPUT_TYPES = new Set(["ingest", "search", "classification", "clustering", "internal_ingest", "internal_search"]);
const EMBEDDING_MAX_BATCH_SIZE = 250;
const DEFAULT_RATE_LIMITS: Record<string, number> = {
  text_embedding: 30_000,
  rerank: 300,
  completion: 1_000,
  chat_completion: 1_000,
};
const TOKEN_SCOPE = "https://www.googleapis.com/auth/cloud-platform";
const DEFAULT_TOKEN_URI = "https://oauth2.googleapis.com/token";

interface ServiceAccount {
  client_email: string;
  private_key: string;
  token_uri?: string;
}

interface CachedToken {
  accessToken: string;
  expiresAt: number;
}

const tokenCache = new Map<string, CachedToken>();
const tokenRequests = new Map<string, Promise<CachedToken>>();

function object(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function positiveInteger(value: unknown): boolean {
  return Number.isSafeInteger(value) && (value as number) > 0;
}

function serviceAccount(value: unknown): ServiceAccount {
  if (typeof value !== "string" || value.length === 0) {
    throw badRequest("Google Vertex AI requires [service_settings.service_account_json]");
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(value) as unknown;
  } catch {
    throw badRequest("Google Vertex AI [service_settings.service_account_json] must contain valid service account JSON");
  }
  const credentials = object(parsed);
  if (credentials?.type !== "service_account" || typeof credentials.client_email !== "string"
    || typeof credentials.private_key !== "string" || credentials.private_key.length === 0) {
    throw badRequest("Google Vertex AI [service_settings.service_account_json] must contain service account credentials");
  }
  const tokenUri = credentials.token_uri;
  if (tokenUri !== undefined) {
    if (typeof tokenUri !== "string") {
      throw badRequest("Google Vertex AI service account [token_uri] must be an HTTPS URL");
    }
    try {
      if (new URL(tokenUri).protocol !== "https:") throw new Error("token URI must use HTTPS");
    } catch {
      throw badRequest("Google Vertex AI service account [token_uri] must be an HTTPS URL");
    }
  }
  return {
    client_email: credentials.client_email,
    private_key: credentials.private_key,
    ...(typeof tokenUri === "string" ? { token_uri: tokenUri } : {}),
  };
}

function validAbsoluteUrl(value: unknown, field: string): void {
  if (typeof value !== "string" || value.length === 0) {
    throw badRequest(`Google Vertex AI [service_settings.${field}] must be an absolute HTTPS URL`);
  }
  try {
    if (new URL(value).protocol !== "https:") throw new Error("URL must use HTTPS");
  } catch {
    throw badRequest(`Google Vertex AI [service_settings.${field}] must be an absolute HTTPS URL`);
  }
}

export function validateGoogleVertexAiServiceSettings(taskType: string, settings: Record<string, unknown>): void {
  if (!GOOGLE_VERTEX_AI_TASK_TYPES.has(taskType)) {
    throw badRequest(`Google Vertex AI does not support task type [${taskType}]`);
  }
  serviceAccount(settings.service_account_json);

  const provider = typeof settings.provider === "string" ? settings.provider.toLowerCase() : "google";
  if (!MODEL_GARDEN_PROVIDERS.has(provider)) {
    throw badRequest("Google Vertex AI [service_settings.provider] must be [google], [anthropic], [meta], [hugging_face], [mistral], or [ai21]");
  }
  if (settings.provider !== undefined && typeof settings.provider !== "string") {
    throw badRequest("Google Vertex AI [service_settings.provider] must be a string");
  }

  const allowed = new Set(["service_account_json", "project_id", "model_id", "rate_limit"]);
  if (taskType === "text_embedding") {
    for (const name of ["location", "max_input_tokens", "dimensions", "max_batch_size", "similarity"]) allowed.add(name);
    if (Object.hasOwn(settings, "dimensions_set_by_user")) {
      throw badRequest("Google Vertex AI [service_settings.dimensions_set_by_user] cannot be specified");
    }
  } else if (taskType === "completion" || taskType === "chat_completion") {
    for (const name of ["location", "url", "streaming_url", "provider"]) allowed.add(name);
  }
  const unknownField = Object.keys(settings).find((name) => !allowed.has(name));
  if (unknownField) throw badRequest(`Google Vertex AI service settings do not support [${unknownField}] for task type [${taskType}]`);

  const modelGarden = provider !== "google";
  if (!modelGarden && (typeof settings.project_id !== "string" || settings.project_id.length === 0)) {
    throw badRequest("Google Vertex AI requires [service_settings.project_id]");
  }
  if (!modelGarden && taskType !== "rerank" && (typeof settings.model_id !== "string" || settings.model_id.length === 0)) {
    throw badRequest("Google Vertex AI requires [service_settings.model_id]");
  }
  if (modelGarden && taskType === "rerank") throw badRequest("Google Model Garden does not support [rerank]");
  if (modelGarden && taskType !== "text_embedding") {
    if (settings.url !== undefined) validAbsoluteUrl(settings.url, "url");
    if (settings.streaming_url !== undefined) validAbsoluteUrl(settings.streaming_url, "streaming_url");
    if (settings.url === undefined && settings.streaming_url === undefined) {
      throw badRequest("Google Model Garden requires [service_settings.url] or [service_settings.streaming_url]");
    }
    if (settings.model_id !== undefined && (typeof settings.model_id !== "string" || settings.model_id.length === 0)) {
      throw badRequest("Google Vertex AI [service_settings.model_id] must be a non-empty string when provided");
    }
  }
  if (!modelGarden && (settings.url !== undefined || settings.streaming_url !== undefined)) {
    throw badRequest("Google Vertex AI does not support [service_settings.url] or [service_settings.streaming_url] when [provider] is [google]");
  }
  if (settings.project_id !== undefined && (typeof settings.project_id !== "string" || settings.project_id.length === 0)) {
    throw badRequest("Google Vertex AI [service_settings.project_id] must be a non-empty string when provided");
  }
  if (settings.model_id !== undefined && (typeof settings.model_id !== "string" || settings.model_id.length === 0)) {
    throw badRequest("Google Vertex AI [service_settings.model_id] must be a non-empty string when provided");
  }
  if (settings.location !== undefined && (typeof settings.location !== "string" || settings.location.length === 0)) {
    throw badRequest("Google Vertex AI [service_settings.location] must be a non-empty string when provided");
  }
  if (settings.max_input_tokens !== undefined && !positiveInteger(settings.max_input_tokens)) {
    throw badRequest("Google Vertex AI [service_settings.max_input_tokens] must be a positive integer");
  }
  if (settings.dimensions !== undefined && !positiveInteger(settings.dimensions)) {
    throw badRequest("Google Vertex AI [service_settings.dimensions] must be a positive integer");
  }
  if (settings.max_batch_size !== undefined
    && (!positiveInteger(settings.max_batch_size) || (settings.max_batch_size as number) > EMBEDDING_MAX_BATCH_SIZE)) {
    throw badRequest(`Google Vertex AI [service_settings.max_batch_size] must be a positive integer no greater than [${EMBEDDING_MAX_BATCH_SIZE}]`);
  }
  if (settings.similarity !== undefined && (typeof settings.similarity !== "string"
    || !["cosine", "dot_product", "l2_norm"].includes(settings.similarity.toLowerCase()))) {
    throw badRequest("Google Vertex AI [service_settings.similarity] must be [cosine], [dot_product], or [l2_norm]");
  }
  if (settings.rate_limit !== undefined) {
    const rateLimit = object(settings.rate_limit);
    if (!rateLimit || Object.keys(rateLimit).some((name) => name !== "requests_per_minute")
      || !positiveInteger(rateLimit.requests_per_minute)) {
      throw badRequest("Google Vertex AI [service_settings.rate_limit] requires a positive integer [requests_per_minute]");
    }
  }
}

export function normalizedGoogleVertexAiServiceSettings(
  taskType: string,
  settings: Record<string, unknown>,
): Record<string, unknown> {
  const normalized = structuredClone(settings);
  if (typeof normalized.provider === "string") normalized.provider = normalized.provider.toLowerCase();
  normalized.rate_limit ??= { requests_per_minute: DEFAULT_RATE_LIMITS[taskType] };
  if (taskType === "text_embedding") {
    normalized.max_batch_size ??= EMBEDDING_MAX_BATCH_SIZE;
    normalized.similarity = typeof normalized.similarity === "string" ? normalized.similarity.toLowerCase() : "dot_product";
    normalized.dimensions_set_by_user = normalized.dimensions !== undefined;
  }
  return normalized;
}

export function normalizedGoogleVertexAiTaskSettings(
  taskType: string,
  value: Record<string, unknown> | undefined,
): Record<string, unknown> | undefined {
  if (value === undefined) return undefined;
  const allowed = taskType === "text_embedding" ? ["auto_truncate", "input_type"]
    : taskType === "rerank" ? ["top_n"]
      : ["thinking_config", "max_tokens"];
  const unknownField = Object.keys(value).find((name) => !allowed.includes(name));
  if (unknownField) throw badRequest(`Google Vertex AI [task_settings] do not support [${unknownField}] for task type [${taskType}]`);
  if (value.auto_truncate !== undefined && typeof value.auto_truncate !== "boolean") {
    throw badRequest("Google Vertex AI [task_settings.auto_truncate] must be a boolean");
  }
  if (value.input_type !== undefined && (typeof value.input_type !== "string" || !INPUT_TYPES.has(value.input_type))) {
    throw badRequest("Google Vertex AI [task_settings.input_type] must be [ingest], [search], [classification], [clustering], [internal_ingest], or [internal_search]");
  }
  if (value.top_n !== undefined && !positiveInteger(value.top_n)) {
    throw badRequest("Google Vertex AI [task_settings.top_n] must be a positive integer");
  }
  if (value.max_tokens !== undefined && !positiveInteger(value.max_tokens)) {
    throw badRequest("Google Vertex AI [task_settings.max_tokens] must be a positive integer");
  }
  if (value.thinking_config !== undefined) {
    const thinking = object(value.thinking_config);
    if (!thinking || Object.keys(thinking).some((name) => name !== "thinking_budget")
      || thinking.thinking_budget !== undefined && !Number.isSafeInteger(thinking.thinking_budget)) {
      throw badRequest("Google Vertex AI [task_settings.thinking_config] must contain an integer [thinking_budget]");
    }
  }
  return Object.keys(value).length === 0 ? undefined : structuredClone(value);
}

function requestSignal(timeoutMs: number): AbortSignal | undefined {
  return timeoutMs <= 0 ? undefined : AbortSignal.timeout(Math.max(1, Math.round(timeoutMs)));
}

function base64Url(value: string | Buffer): string {
  return Buffer.from(value).toString("base64url");
}

function signedAssertion(account: ServiceAccount, nowSeconds: number): string {
  const tokenUri = account.token_uri ?? DEFAULT_TOKEN_URI;
  const header = base64Url(JSON.stringify({ alg: "RS256", typ: "JWT" }));
  const claims = base64Url(JSON.stringify({
    iss: account.client_email,
    scope: TOKEN_SCOPE,
    aud: tokenUri,
    iat: nowSeconds,
    exp: nowSeconds + 3_600,
  }));
  const unsigned = `${header}.${claims}`;
  try {
    const signer = createSign("RSA-SHA256");
    signer.update(unsigned);
    signer.end();
    return `${unsigned}.${signer.sign(account.private_key.replace(/\\n/g, "\n")).toString("base64url")}`;
  } catch {
    throw badRequest("Google Vertex AI service account contains an invalid private key");
  }
}

async function accessToken(account: ServiceAccount, timeoutMs: number): Promise<string> {
  if (tokenCache.size > 512) {
    const now = Date.now();
    for (const [key, entry] of tokenCache) if (entry.expiresAt <= now) tokenCache.delete(key);
  }
  const accountKey = createHash("sha256").update(JSON.stringify(account)).digest("hex");
  const cached = tokenCache.get(accountKey);
  if (cached && cached.expiresAt > Date.now() + 60_000) return cached.accessToken;
  const pending = tokenRequests.get(accountKey);
  if (pending) return (await pending).accessToken;

  const request = (async (): Promise<CachedToken> => {
    try {
      const tokenUri = account.token_uri ?? DEFAULT_TOKEN_URI;
      const assertion = signedAssertion(account, Math.floor(Date.now() / 1_000));
      const signal = requestSignal(timeoutMs);
      const response = await safeHttpRequest(new URL(tokenUri), {
        method: "POST",
        headers: { "content-type": "application/x-www-form-urlencoded" },
        body: new URLSearchParams({
          grant_type: "urn:ietf:params:oauth:grant-type:jwt-bearer",
          assertion,
        }).toString(),
        ...(signal ? { signal } : {}),
      });
      if (!response.ok) throw new Error(`HTTP ${response.status}`);
      const raw = object(await response.json());
      if (typeof raw?.access_token !== "string" || raw.access_token.length === 0) throw new Error("missing token");
      const expiresIn = typeof raw.expires_in === "number" && raw.expires_in > 0 ? raw.expires_in : 3_600;
      const result = { accessToken: raw.access_token, expiresAt: Date.now() + expiresIn * 1_000 };
      tokenCache.set(accountKey, result);
      return result;
    } catch {
      throw new ApiError(502, "inference_exception", "unable to authenticate with the Google Vertex AI inference service");
    }
  })();
  tokenRequests.set(accountKey, request);
  try {
    return (await request).accessToken;
  } finally {
    tokenRequests.delete(accountKey);
  }
}

function requiredSetting(endpoint: InferenceEndpointRecord, name: string): string {
  const value = endpoint.service_settings[name];
  if (typeof value !== "string" || value.length === 0) throw badRequest(`Google Vertex AI requires [service_settings.${name}]`);
  return value;
}

function vertexUrl(endpoint: InferenceEndpointRecord, action: string, stream = false, modelOverride?: unknown): URL {
  const projectId = requiredSetting(endpoint, "project_id");
  const modelId = typeof modelOverride === "string" && modelOverride.length > 0
    ? modelOverride : requiredSetting(endpoint, "model_id");
  const location = typeof endpoint.service_settings.location === "string" ? endpoint.service_settings.location : "global";
  const pathLocation = endpoint.task_type === "text_embedding" ? location : "global";
  const host = location === "global" ? "aiplatform.googleapis.com" : `${location}-aiplatform.googleapis.com`;
  const url = new URL(`https://${host}/v1/projects/${encodeURIComponent(projectId)}/locations/${encodeURIComponent(pathLocation)}/publishers/google/models/${encodeURIComponent(modelId)}:${action}`);
  if (stream) url.searchParams.set("alt", "sse");
  return url;
}

function requestUrl(endpoint: InferenceEndpointRecord, stream: boolean, modelOverride?: unknown): URL {
  const provider = String(endpoint.service_settings.provider ?? "google").toLowerCase();
  if (provider !== "google") {
    const configured = stream
      ? endpoint.service_settings.streaming_url ?? endpoint.service_settings.url
      : endpoint.service_settings.url ?? endpoint.service_settings.streaming_url;
    if (typeof configured !== "string") throw badRequest("Google Model Garden requires a configured request URL");
    return new URL(configured);
  }
  if (endpoint.task_type === "rerank") {
    return new URL(`https://discoveryengine.googleapis.com/v1/projects/${encodeURIComponent(requiredSetting(endpoint, "project_id"))}/locations/global/rankingConfigs/default_ranking_config:rank`);
  }
  return vertexUrl(endpoint, stream ? "streamGenerateContent" : "generateContent", stream, modelOverride);
}

function embeddingUrl(endpoint: InferenceEndpointRecord): URL {
  return vertexUrl(endpoint, "predict");
}

async function sendVertexRequest(
  endpoint: InferenceEndpointRecord,
  url: URL,
  payload: Record<string, unknown>,
  timeoutMs: number,
  stream = false,
): Promise<Response> {
  let upstream: Response;
  try {
    await honorInferenceRateLimit(endpoint);
    const token = await accessToken(serviceAccount(endpoint.service_settings.service_account_json), timeoutMs);
    const signal = requestSignal(timeoutMs);
    upstream = await safeHttpRequest(url, {
      method: "POST",
      headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
      body: JSON.stringify(payload),
      ...(signal ? { signal } : {}),
    });
  } catch (error) {
    if (error instanceof ApiError) throw error;
    throw new ApiError(502, "inference_exception", "unable to complete request to the Google Vertex AI inference service");
  }
  if (!upstream.ok) {
    throw new ApiError(502, "inference_exception", `Google Vertex AI inference service returned HTTP status [${upstream.status}]`);
  }
  if (stream && !upstream.body) throw new ApiError(502, "inference_exception", "Google Vertex AI inference service returned no response body");
  return upstream;
}

async function responseJson(response: Response): Promise<Record<string, unknown>> {
  try {
    const raw = await response.json() as unknown;
    const value = object(raw);
    if (value) return value;
    if (Array.isArray(raw)) return { __google_vertex_ai_response_array: raw };
  } catch { /* handled below */ }
  throw new ApiError(502, "inference_exception", "Google Vertex AI inference service returned invalid JSON");
}

function inputStrings(value: unknown, taskType: string): string[] {
  if (typeof value === "string") return [value];
  if (Array.isArray(value) && value.length > 0 && value.every((entry) => typeof entry === "string")) return value as string[];
  throw badRequest(`Google Vertex AI ${taskType} inference requires [input] as a string or a non-empty array of strings`);
}

function combinedTaskSettings(endpoint: InferenceEndpointRecord, request: Record<string, unknown>): Record<string, unknown> {
  const saved = object(endpoint.task_settings) ?? {};
  const requested = request.task_settings === undefined ? {} : object(request.task_settings);
  if (!requested) throw badRequest("Google Vertex AI [task_settings] must be an object");
  const merged = { ...saved, ...requested };
  return normalizedGoogleVertexAiTaskSettings(endpoint.task_type, merged) ?? {};
}

function embeddingTaskType(value: unknown): string | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== "string" || !INPUT_TYPES.has(value)) {
    throw badRequest("Google Vertex AI [input_type] must be [ingest], [search], [classification], [clustering], [internal_ingest], or [internal_search]");
  }
  if (value === "ingest" || value === "internal_ingest") return "RETRIEVAL_DOCUMENT";
  if (value === "search" || value === "internal_search") return "RETRIEVAL_QUERY";
  return value.toUpperCase();
}

function embeddingBatchPayload(
  endpoint: InferenceEndpointRecord,
  inputs: string[],
  inputType: string | undefined,
  taskSettings: Record<string, unknown>,
): Record<string, unknown> {
  const parameters: Record<string, unknown> = {};
  if (typeof taskSettings.auto_truncate === "boolean") parameters.autoTruncate = taskSettings.auto_truncate;
  if (typeof endpoint.service_settings.dimensions === "number") parameters.outputDimensionality = endpoint.service_settings.dimensions;
  return {
    instances: inputs.map((content) => ({ content, ...(inputType === undefined ? {} : { task_type: inputType }) })),
    ...(Object.keys(parameters).length === 0 ? {} : { parameters }),
  };
}

function embeddingValues(raw: Record<string, unknown>, expected: number): number[][] {
  if (!Array.isArray(raw.predictions) || raw.predictions.length !== expected) {
    throw new ApiError(502, "inference_exception", "Google Vertex AI inference service returned invalid embeddings");
  }
  return raw.predictions.map((prediction) => {
    const vector = object(prediction)?.embeddings as Record<string, unknown> | undefined;
    const entries = vector?.values;
    if (!Array.isArray(entries) || entries.length === 0
      || entries.some((value) => typeof value !== "number" || !Number.isFinite(value))) {
      throw new ApiError(502, "inference_exception", "Google Vertex AI inference service returned invalid embedding values");
    }
    return entries as number[];
  });
}

function textContent(value: unknown): string {
  if (typeof value === "string") return value;
  if (Array.isArray(value)) {
    const chunks: string[] = [];
    for (const part of value) {
      const item = object(part);
      if (item?.type !== "text" || typeof item.text !== "string") {
        throw badRequest("Google Vertex AI chat completion supports text message content only");
      }
      chunks.push(item.text);
    }
    return chunks.join("");
  }
  throw badRequest("Google Vertex AI chat completion requires message content as text");
}

function requestMessages(request: Record<string, unknown>): Record<string, unknown>[] {
  if (!Array.isArray(request.messages) || request.messages.length === 0
    || request.messages.some((value) => object(value) === undefined)) {
    throw badRequest("Google Vertex AI chat_completion inference requires a non-empty [messages] array of objects");
  }
  return request.messages.map((value) => object(value)!);
}

function requestContainsReasoning(request: Record<string, unknown>): boolean {
  if (request.reasoning !== undefined) return true;
  return Array.isArray(request.messages) && request.messages.some((value) => {
    const message = object(value);
    return message?.reasoning !== undefined || message?.reasoning_details !== undefined;
  });
}

function nativeChatPayload(
  request: Record<string, unknown>,
  taskSettings: Record<string, unknown>,
  messages = requestMessages(request),
): Record<string, unknown> {
  const contents: Array<Record<string, unknown>> = [];
  const systemParts: Array<Record<string, string>> = [];
  for (const message of messages) {
    const role = message.role;
    if (typeof role !== "string") throw badRequest("Google Vertex AI chat messages require [role]");
    const content = message.content === undefined || message.content === null ? "" : textContent(message.content);
    if (role === "system") {
      if (content.length > 0) systemParts.push({ text: content });
      continue;
    }
    if (role === "tool") {
      const name = typeof message.name === "string" ? message.name : "tool";
      let output: unknown = content;
      try { output = JSON.parse(content) as unknown; } catch { /* keep the original string */ }
      contents.push({ role: "user", parts: [{ functionResponse: { name, response: object(output) ?? { output } } }] });
      continue;
    }
    if (role !== "user" && role !== "assistant") {
      throw badRequest(`Google Vertex AI chat completion does not support message role [${role}]`);
    }
    const parts: Array<Record<string, unknown>> = content.length > 0 ? [{ text: content }] : [];
    if (role === "assistant" && Array.isArray(message.tool_calls)) {
      for (const callValue of message.tool_calls) {
        const call = object(callValue);
        const fn = object(call?.function);
        if (!fn || typeof fn.name !== "string") throw badRequest("Google Vertex AI tool calls require a function name");
        let args: unknown = fn.arguments ?? {};
        if (typeof args === "string") {
          try { args = JSON.parse(args) as unknown; } catch { throw badRequest("Google Vertex AI tool call arguments must be valid JSON"); }
        }
        parts.push({ functionCall: { name: fn.name, args: object(args) ?? {} } });
      }
    }
    if (parts.length > 0) contents.push({ role: role === "assistant" ? "model" : "user", parts });
  }
  const generationConfig: Record<string, unknown> = { candidateCount: 1 };
  const maxTokens = request.max_completion_tokens ?? request.max_tokens ?? taskSettings.max_tokens;
  if (maxTokens !== undefined) generationConfig.maxOutputTokens = maxTokens;
  if (typeof request.temperature === "number") generationConfig.temperature = request.temperature;
  if (typeof request.top_p === "number") generationConfig.topP = request.top_p;
  if (typeof request.stop === "string") generationConfig.stopSequences = [request.stop];
  else if (Array.isArray(request.stop)) generationConfig.stopSequences = request.stop;
  const thinking = object(taskSettings.thinking_config);
  if (request.reasoning !== undefined && !object(request.reasoning)) {
    throw badRequest("Google Vertex AI [reasoning] must be an object");
  }
  const reasoning = object(request.reasoning);
  if (reasoning) {
    const supportedReasoningFields = ["effort", "exclude", "summary"];
    const unknownField = Object.keys(reasoning).find((name) => !supportedReasoningFields.includes(name));
    if (unknownField) throw badRequest(`Google Vertex AI [reasoning] does not support [${unknownField}]`);
    if (reasoning.exclude !== undefined && typeof reasoning.exclude !== "boolean") {
      throw badRequest("Google Vertex AI [reasoning.exclude] must be a boolean");
    }
    const thinkingConfig: Record<string, unknown> = {};
    if (reasoning.effort !== undefined) {
      if (typeof reasoning.effort !== "string" || !["minimal", "low", "medium", "high"].includes(reasoning.effort.toLowerCase())) {
        throw badRequest("Google Vertex AI reasoning effort must be [minimal], [low], [medium], or [high]");
      }
      thinkingConfig.thinkingLevel = reasoning.effort.toUpperCase();
    } else if (typeof thinking?.thinking_budget === "number") {
      thinkingConfig.thinkingBudget = thinking.thinking_budget;
    }
    thinkingConfig.includeThoughts = reasoning.exclude !== true;
    generationConfig.thinkingConfig = thinkingConfig;
  } else if (typeof thinking?.thinking_budget === "number") {
    generationConfig.thinkingConfig = { thinkingBudget: thinking.thinking_budget };
  }
  const payload: Record<string, unknown> = { contents, generationConfig };
  if (systemParts.length > 0) payload.systemInstruction = { parts: systemParts };

  if (Array.isArray(request.tools) && request.tools.length > 0) {
    const declarations = request.tools.map((toolValue) => {
      const tool = object(toolValue);
      const fn = object(tool?.function);
      if (tool?.type !== "function" || !fn || typeof fn.name !== "string") {
        throw badRequest("Google Vertex AI chat completion supports function tools only");
      }
      return {
        name: fn.name,
        ...(typeof fn.description === "string" ? { description: fn.description } : {}),
        ...(object(fn.parameters) ? { parameters: fn.parameters } : {}),
      };
    });
    payload.tools = [{ functionDeclarations: declarations }];
    const choice = object(request.tool_choice);
    if (request.tool_choice === "none") payload.toolConfig = { functionCallingConfig: { mode: "NONE" } };
    else if (request.tool_choice === "required" || choice?.type === "function") {
      payload.toolConfig = { functionCallingConfig: {
        mode: "ANY",
        ...(typeof object(choice?.function)?.name === "string" ? { allowedFunctionNames: [object(choice?.function)!.name] } : {}),
      } };
    }
  }
  return payload;
}

function anthropicContentBlocks(value: unknown): Array<Record<string, unknown>> {
  if (typeof value === "string") return [{ type: "text", text: value }];
  if (value === undefined || value === null) return [];
  if (!Array.isArray(value)) throw badRequest("Google Model Garden Anthropic message content must be text or content objects");
  return value.map((entry) => {
    const item = object(entry);
    if (item?.type === "text" && typeof item.text === "string") return { type: "text", text: item.text };
    throw badRequest("Google Model Garden Anthropic message content supports text blocks only");
  });
}

function anthropicMessages(messages: Record<string, unknown>[]): Array<Record<string, unknown>> {
  return messages.filter((message) => message.role !== "system").map((message) => {
    const role = message.role;
    if (role === "tool") {
      const content = anthropicContentBlocks(message.content);
      const toolCallId = typeof message.tool_call_id === "string" ? message.tool_call_id
        : typeof message.name === "string" ? message.name : undefined;
      if (!toolCallId) throw badRequest("Google Model Garden Anthropic tool results require [tool_call_id]");
      return { role: "user", content: [{ type: "tool_result", tool_use_id: toolCallId, content }] };
    }
    if (role !== "user" && role !== "assistant") {
      throw badRequest(`Google Model Garden Anthropic does not support message role [${String(role)}]`);
    }
    const content = anthropicContentBlocks(message.content);
    if (role === "assistant" && Array.isArray(message.tool_calls)) {
      for (const callValue of message.tool_calls) {
        const call = object(callValue);
        const fn = object(call?.function);
        if (!fn || typeof fn.name !== "string") throw badRequest("Google Model Garden Anthropic tool calls require a function name");
        const rawArguments = fn.arguments;
        let input: unknown = rawArguments ?? {};
        if (typeof rawArguments === "string") {
          try { input = JSON.parse(rawArguments) as unknown; } catch { throw badRequest("Google Model Garden Anthropic tool arguments must be valid JSON"); }
        }
        content.push({
          type: "tool_use",
          id: typeof call?.id === "string" ? call.id : `tool_${content.length}`,
          name: fn.name,
          input: object(input) ?? {},
        });
      }
    }
    if (content.length === 0) content.push({ type: "text", text: "" });
    return { role, content };
  });
}

function modelGardenPayload(
  provider: string,
  request: Record<string, unknown>,
  taskSettings: Record<string, unknown>,
  stream: boolean,
): Record<string, unknown> {
  const messages = request.messages === undefined
    ? [{ role: "user", content: inputStrings(request.input, "completion")[0] }]
    : requestMessages(request);
  const maxTokens = request.max_completion_tokens ?? request.max_tokens
    ?? (provider === "anthropic" ? taskSettings.max_tokens : undefined);
  if (provider === "anthropic") {
    const system = messages.filter((message) => message.role === "system")
      .flatMap((message) => anthropicContentBlocks(message.content));
    const payload: Record<string, unknown> = {
      anthropic_version: "vertex-2023-10-16",
      messages: anthropicMessages(messages),
      stream,
      max_tokens: maxTokens ?? 1_024,
    };
    if (system.length > 0) payload.system = system;
    if (typeof request.temperature === "number") payload.temperature = request.temperature;
    if (typeof request.top_p === "number") payload.top_p = request.top_p;
    if (typeof request.stop === "string") payload.stop_sequences = [request.stop];
    else if (Array.isArray(request.stop)) payload.stop_sequences = request.stop;
    if (Array.isArray(request.tools)) {
      payload.tools = request.tools.map((toolValue) => {
        const fn = object(object(toolValue)?.function);
        if (!fn || typeof fn.name !== "string") throw badRequest("Google Model Garden Anthropic tools require a function name");
        const schema = object(fn.parameters) ?? {};
        return {
          name: fn.name,
          ...(typeof fn.description === "string" ? { description: fn.description } : {}),
          input_schema: { ...schema, type: "object", properties: object(schema.properties) ?? {} },
        };
      });
    }
    const choice = object(request.tool_choice);
    if (request.tool_choice === "auto" || request.tool_choice === "none") payload.tool_choice = { type: request.tool_choice };
    else if (request.tool_choice === "required") payload.tool_choice = { type: "any" };
    else if (typeof object(choice?.function)?.name === "string") {
      payload.tool_choice = { type: "tool", name: object(choice?.function)!.name };
    }
    return payload;
  }

  const payload: Record<string, unknown> = {
    ...(typeof request.model === "string" ? { model: request.model } : typeof request.model_id === "string" ? { model: request.model_id } : {}),
    messages: messages.map((message) => structuredClone(message)),
    n: 1,
    stream,
  };
  if (maxTokens !== undefined) payload.max_tokens = maxTokens;
  if (typeof request.temperature === "number") payload.temperature = request.temperature;
  if (typeof request.top_p === "number") payload.top_p = request.top_p;
  if (request.stop !== undefined) payload.stop = typeof request.stop === "string" ? [request.stop] : request.stop;
  if (request.tools !== undefined) payload.tools = structuredClone(request.tools);
  if (request.tool_choice !== undefined) payload.tool_choice = structuredClone(request.tool_choice);
  if (stream && (provider === "ai21" || provider === "hugging_face")) payload.stream_options = { include_usage: true };
  return payload;
}

function googleCompletionPayload(input: string, taskSettings: Record<string, unknown>, request: Record<string, unknown>): Record<string, unknown> {
  return nativeChatPayload({
    messages: [{ role: "user", content: input }],
    ...(request.temperature === undefined ? {} : { temperature: request.temperature }),
    ...(request.top_p === undefined ? {} : { top_p: request.top_p }),
    ...(request.stop === undefined ? {} : { stop: request.stop }),
    ...(request.max_tokens === undefined ? {} : { max_tokens: request.max_tokens }),
  }, taskSettings, [{ role: "user", content: input }]);
}

function nativeCandidate(raw: Record<string, unknown>): {
  text: string;
  reasoning: string;
  toolCalls: Array<Record<string, unknown>>;
  finishReason?: string;
} {
  const candidate = Array.isArray(raw.candidates) ? object(raw.candidates[0]) : undefined;
  const content = object(candidate?.content);
  const parts = Array.isArray(content?.parts) ? content.parts : [];
  let text = "";
  let reasoning = "";
  const toolCalls: Array<Record<string, unknown>> = [];
  for (const partValue of parts) {
    const part = object(partValue);
    if (typeof part?.text === "string") {
      if (part.thought === true) reasoning += part.text;
      else text += part.text;
    }
    const call = object(part?.functionCall);
    if (typeof call?.name === "string") {
      toolCalls.push({
        id: typeof call.id === "string" ? call.id : `call_${toolCalls.length}`,
        type: "function",
        function: { name: call.name, arguments: JSON.stringify(call.args ?? {}) },
      });
    }
  }
  return {
    text,
    reasoning,
    toolCalls,
    ...(typeof candidate?.finishReason === "string" ? { finishReason: candidate.finishReason.toLowerCase() } : {}),
  };
}

function completionText(raw: Record<string, unknown>, provider: string): string {
  if (provider === "google") {
    const result = nativeCandidate(raw).text;
    if (result.length > 0) return result;
  }
  const choices = Array.isArray(raw.choices) ? raw.choices.map(object).filter((value): value is Record<string, unknown> => value !== undefined) : [];
  const first = choices[0];
  const message = object(first?.message);
  if (typeof first?.text === "string") return first.text;
  if (typeof message?.content === "string") return message.content;
  if (Array.isArray(raw.content)) {
    return raw.content.map(object).filter((item) => item && typeof item.text === "string").map((item) => item!.text as string).join("");
  }
  if (typeof raw.generated_text === "string") return raw.generated_text;
  const responseArray = raw.__google_vertex_ai_response_array;
  if (Array.isArray(responseArray)) {
    const firstItem = object(responseArray[0]);
    if (typeof firstItem?.generated_text === "string") return firstItem.generated_text;
  }
  if (Array.isArray(raw)) {
    const firstItem = object(raw[0]);
    if (typeof firstItem?.generated_text === "string") return firstItem.generated_text;
  }
  throw new ApiError(502, "inference_exception", "Google Vertex AI inference service returned no completion text");
}

function chatCompletion(
  raw: Record<string, unknown>,
  endpoint: InferenceEndpointRecord,
  provider: string,
  request: Record<string, unknown>,
): Record<string, unknown> {
  if (provider !== "google") {
    if (Array.isArray(raw.choices) && raw.choices.length > 0) return raw;
    if (provider === "anthropic" && Array.isArray(raw.content)) {
      let content = "";
      const toolCalls: Array<Record<string, unknown>> = [];
      for (const blockValue of raw.content) {
        const block = object(blockValue);
        if (block?.type === "text" && typeof block.text === "string") content += block.text;
        if (block?.type === "tool_use" && typeof block.name === "string") {
          toolCalls.push({
            id: typeof block.id === "string" ? block.id : `tool_${toolCalls.length}`,
            type: "function",
            function: { name: block.name, arguments: JSON.stringify(block.input ?? {}) },
          });
        }
      }
      if (content.length === 0 && toolCalls.length === 0) {
        throw new ApiError(502, "inference_exception", "Google Model Garden Anthropic returned no chat completion content");
      }
      const stopReason = raw.stop_reason;
      const finishReason = stopReason === "tool_use" ? "tool_calls"
        : stopReason === "max_tokens" ? "length" : "stop";
      return {
        ...(typeof raw.id === "string" ? { id: raw.id } : {}),
        ...(typeof raw.model === "string" ? { model: raw.model } : {}),
        ...(raw.usage === undefined ? {} : { usage: raw.usage }),
        choices: [{
          index: 0,
          message: {
            role: "assistant",
            content: content || null,
            ...(toolCalls.length === 0 ? {} : { tool_calls: toolCalls }),
          },
          finish_reason: finishReason,
        }],
      };
    }
    const text = completionText(raw, provider);
    return { model: endpoint.service_settings.model_id ?? "", choices: [{ index: 0, message: { role: "assistant", content: text }, finish_reason: "stop" }] };
  }
  const result = nativeCandidate(raw);
  if (result.text.length === 0 && result.toolCalls.length === 0) {
    throw new ApiError(502, "inference_exception", "Google Vertex AI inference service returned no chat completion content");
  }
  return {
    ...(typeof raw.modelVersion === "string" ? { model: raw.modelVersion } : {}),
    candidates: raw.candidates,
    choices: [{
      index: 0,
      message: {
        role: "assistant",
        content: result.text || null,
        ...(result.reasoning.length === 0 || object(request.reasoning)?.exclude === true ? {} : { reasoning: result.reasoning }),
        ...(result.toolCalls.length === 0 ? {} : { tool_calls: result.toolCalls }),
      },
      finish_reason: result.finishReason ?? "stop",
    }],
  };
}

async function executeEmbedding(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
  taskSettings: Record<string, unknown>,
): Promise<Record<string, unknown>> {
  const inputs = inputStrings(request.input, endpoint.task_type);
  const inputType = embeddingTaskType(request.input_type ?? taskSettings.input_type);
  const batchSize = typeof endpoint.service_settings.max_batch_size === "number"
    ? endpoint.service_settings.max_batch_size : EMBEDDING_MAX_BATCH_SIZE;
  const vectors: number[][] = [];
  for (let offset = 0; offset < inputs.length; offset += batchSize) {
    const batch = inputs.slice(offset, offset + batchSize);
    const response = await sendVertexRequest(endpoint, embeddingUrl(endpoint), embeddingBatchPayload(endpoint, batch, inputType, taskSettings), timeoutMs);
    vectors.push(...embeddingValues(await responseJson(response), batch.length));
  }
  return { text_embedding: vectors.map((embedding) => ({ embedding })) };
}

async function executeRerank(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
  taskSettings: Record<string, unknown>,
): Promise<Record<string, unknown>> {
  if (typeof request.query !== "string" || request.query.length === 0) {
    throw badRequest("Google Vertex AI rerank inference requires [query] as a non-empty string");
  }
  const inputs = inputStrings(request.input, "rerank");
  const topN = request.top_n ?? taskSettings.top_n;
  if (topN !== undefined && !positiveInteger(topN)) throw badRequest("Google Vertex AI rerank [top_n] must be a positive integer");
  if (request.return_documents !== undefined && typeof request.return_documents !== "boolean") {
    throw badRequest("Google Vertex AI rerank [return_documents] must be a boolean");
  }
  const payload: Record<string, unknown> = {
    query: request.query,
    records: inputs.map((content, index) => ({ id: String(index), content })),
    ...(typeof endpoint.service_settings.model_id === "string" ? { model: endpoint.service_settings.model_id } : {}),
    ...(typeof topN === "number" ? { topN } : {}),
    ...(typeof request.return_documents === "boolean" ? { ignoreRecordDetailsInResponse: !request.return_documents } : {}),
  };
  const raw = await responseJson(await sendVertexRequest(endpoint, requestUrl(endpoint, false), payload, timeoutMs));
  const records = Array.isArray(raw.records) ? raw.records.map(object).filter((value): value is Record<string, unknown> => value !== undefined) : [];
  if (records.length === 0) throw new ApiError(502, "inference_exception", "Google Vertex AI inference service returned no reranking results");
  const results = records.map((record) => {
    const index = Number(record.id);
    if (!Number.isSafeInteger(index) || index < 0 || index >= inputs.length
      || typeof record.score !== "number" || !Number.isFinite(record.score)) {
      throw new ApiError(502, "inference_exception", "Google Vertex AI inference service returned invalid reranking results");
    }
    return { index, relevance_score: record.score, ...(request.return_documents === true ? { text: inputs[index] } : {}) };
  });
  return { rerank: results };
}

export async function executeGoogleVertexAiInference(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Record<string, unknown>> {
  const taskSettings = combinedTaskSettings(endpoint, request);
  if (endpoint.task_type === "text_embedding") return executeEmbedding(endpoint, request, timeoutMs, taskSettings);
  if (endpoint.task_type === "rerank") return executeRerank(endpoint, request, timeoutMs, taskSettings);

  const provider = String(endpoint.service_settings.provider ?? "google").toLowerCase();
  const streaming = false;
  if (endpoint.task_type === "completion") {
    const inputs = inputStrings(request.input, endpoint.task_type);
    const results: Array<{ result: string }> = [];
    for (const input of inputs) {
      const payload = provider === "google"
        ? googleCompletionPayload(input, taskSettings, request)
        : modelGardenPayload(provider, { ...request, input, model_id: endpoint.service_settings.model_id }, taskSettings, streaming);
      const raw = await responseJson(await sendVertexRequest(endpoint, requestUrl(endpoint, streaming), payload, timeoutMs));
      results.push({ result: completionText(raw, provider) });
    }
    return { completion: results };
  }
  if (endpoint.task_type === "chat_completion") {
    if (provider !== "google" && requestContainsReasoning(request)) {
      throw badRequest("Google Model Garden providers support chat reasoning with [provider] [google] only");
    }
    const payload = provider === "google"
      ? nativeChatPayload(request, taskSettings)
      : modelGardenPayload(provider, { ...request, model_id: endpoint.service_settings.model_id }, taskSettings, streaming);
    const raw = await responseJson(await sendVertexRequest(endpoint, requestUrl(endpoint, streaming, request.model), payload, timeoutMs));
    return chatCompletion(raw, endpoint, provider, request);
  }
  throw badRequest(`Google Vertex AI does not support task type [${endpoint.task_type}]`);
}

async function streamGoogleVertexAi(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Response> {
  if (endpoint.task_type !== "completion" && endpoint.task_type !== "chat_completion") {
    throw badRequest("Google Vertex AI streaming requires a [completion] or [chat_completion] endpoint");
  }
  const taskSettings = combinedTaskSettings(endpoint, request);
  const provider = String(endpoint.service_settings.provider ?? "google").toLowerCase();
  let payload: Record<string, unknown>;
  if (endpoint.task_type === "completion") {
    const inputs = inputStrings(request.input, endpoint.task_type);
    if (inputs.length !== 1) throw badRequest("Google Vertex AI streaming completion requires [input] as a single string");
    payload = provider === "google"
      ? googleCompletionPayload(inputs[0]!, taskSettings, request)
      : modelGardenPayload(provider, { ...request, input: inputs[0], model_id: endpoint.service_settings.model_id }, taskSettings, true);
  } else {
    if (provider !== "google" && requestContainsReasoning(request)) {
      throw badRequest("Google Model Garden providers support chat reasoning with [provider] [google] only");
    }
    payload = provider === "google"
      ? nativeChatPayload(request, taskSettings)
      : modelGardenPayload(provider, { ...request, model_id: endpoint.service_settings.model_id }, taskSettings, true);
  }
  return sendVertexRequest(
    endpoint,
    requestUrl(endpoint, true, endpoint.task_type === "chat_completion" ? request.model : undefined),
    payload,
    timeoutMs,
    true,
  );
}

export function googleVertexAiCompletionStream(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Response> {
  if (endpoint.task_type !== "completion") throw badRequest("Google Vertex AI streaming requires a [completion] endpoint");
  return streamGoogleVertexAi(endpoint, request, timeoutMs);
}

export function googleVertexAiChatCompletionStream(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Response> {
  if (endpoint.task_type !== "chat_completion") throw badRequest("Google Vertex AI streaming requires a [chat_completion] endpoint");
  return streamGoogleVertexAi(endpoint, request, timeoutMs);
}

export async function* wrapGoogleVertexAiStream(
  body: ReadableStream<Uint8Array>,
  taskType: string,
  request: Record<string, unknown> = {},
): AsyncGenerator<Uint8Array> {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  const encoder = new TextEncoder();
  let pending = "";
  const processFrame = (frame: string): Uint8Array | undefined => {
    const data = frame.split(/\r?\n/).filter((line) => line.startsWith("data:"))
      .map((line) => line.slice(5).trimStart()).join("\n");
    if (!data || data === "[DONE]") return undefined;
    try {
      const raw = object(JSON.parse(data));
      if (!raw) return undefined;
      let delta = "";
      let reasoning = "";
      if (Array.isArray(raw.candidates)) {
        const candidate = nativeCandidate(raw);
        delta = candidate.text;
        if (taskType === "chat_completion" && object(request.reasoning)?.exclude !== true) reasoning = candidate.reasoning;
      }
      else if (Array.isArray(raw.choices)) {
        for (const choiceValue of raw.choices) {
          const choice = object(choiceValue);
          const change = object(choice?.delta);
          if (typeof change?.content === "string") delta += change.content;
          if (typeof choice?.text === "string") delta += choice.text;
        }
      } else {
        const change = object(raw.delta);
        if (typeof change?.text === "string") delta = change.text;
        else if (typeof raw.completion === "string") delta = raw.completion;
      }
      if (delta.length === 0 && reasoning.length === 0) return undefined;
      return encoder.encode(`event: message\ndata: ${JSON.stringify({
        ...(delta.length === 0 ? {} : { completion: [{ delta }] }),
        ...(reasoning.length === 0 ? {} : { reasoning: [{ delta: reasoning }] }),
      })}\n\n`);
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
      boundary = pending.search(/\r?\n\r?\n/);
    }
    if (done) break;
  }
  if (pending.trim()) {
    const chunk = processFrame(pending);
    if (chunk) yield chunk;
  }
  yield encoder.encode("event: message\ndata: [DONE]\n\n");
}
