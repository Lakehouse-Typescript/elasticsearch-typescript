import { ApiError, badRequest } from "./errors.js";
import { honorInferenceRateLimit } from "./inference-service.js";
import { safeHttpRequest } from "./safe-http.js";
import type { InferenceEndpointRecord } from "./types.js";

const GOOGLE_AI_STUDIO_BASE_URL = "https://generativelanguage.googleapis.com/v1/models";
const EMBEDDING_BATCH_SIZE = 100;

function object(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function setting(endpoint: InferenceEndpointRecord, name: string): string {
  const value = endpoint.service_settings[name];
  if (typeof value !== "string" || value.length === 0) {
    throw badRequest(`Google AI Studio requires [service_settings.${name}]`);
  }
  return value;
}

function googleAiStudioUrl(endpoint: InferenceEndpointRecord, action: string, stream = false): URL {
  const modelId = setting(endpoint, "model_id");
  const apiKey = setting(endpoint, "api_key");
  const url = new URL(`${GOOGLE_AI_STUDIO_BASE_URL}/${encodeURIComponent(modelId)}:${action}`);
  url.searchParams.set("key", apiKey);
  if (stream) url.searchParams.set("alt", "sse");
  return url;
}

function requestSignal(timeoutMs: number): AbortSignal | undefined {
  return timeoutMs <= 0 ? undefined : AbortSignal.timeout(Math.max(1, Math.round(timeoutMs)));
}

function inputStrings(value: unknown, taskType: string): string[] {
  if (typeof value === "string") return [value];
  if (Array.isArray(value) && value.length > 0 && value.every((entry) => typeof entry === "string")) {
    return value as string[];
  }
  throw badRequest(`${taskType} inference requires [input] as a string or a non-empty array of strings`);
}

function inputTaskType(endpoint: InferenceEndpointRecord, inputType: unknown): string | undefined {
  if (inputType === undefined) return undefined;
  if (typeof inputType !== "string") throw badRequest("Google AI Studio [input_type] must be a string");
  const normalized = inputType.toLowerCase();
  if (normalized === "unspecified") return undefined;
  const modelId = setting(endpoint, "model_id");
  const supported = modelId === "embedding-001"
    ? ["ingest", "search", "classification", "clustering", "internal_ingest", "internal_search"]
    : ["internal_ingest", "internal_search"];
  if (!supported.includes(normalized)) {
    const accepted = modelId === "embedding-001"
      ? "[ingest], [search], [classification], [clustering], [internal_ingest], or [internal_search]"
      : `[internal_ingest] or [internal_search] for model [${modelId}]`;
    throw badRequest(`Google AI Studio [input_type] must be [unspecified] or ${accepted}`);
  }
  if (normalized === "ingest" || normalized === "internal_ingest") return "RETRIEVAL_DOCUMENT";
  if (normalized === "search" || normalized === "internal_search") return "RETRIEVAL_QUERY";
  return normalized.toUpperCase();
}

function truncateInputs(inputs: string[], maxInputTokens: unknown): string[] {
  if (typeof maxInputTokens !== "number") return inputs;
  const maximumLength = maxInputTokens * 3;
  return inputs.map((input) => Array.from(input).slice(0, maximumLength).join(""));
}

function embeddingBatchPayload(
  endpoint: InferenceEndpointRecord,
  inputs: string[],
  taskType: string | undefined,
): Record<string, unknown> {
  const model = `models/${setting(endpoint, "model_id")}`;
  const dimensions = endpoint.service_settings.dimensions;
  return {
    requests: inputs.map((input) => ({
      model,
      content: { parts: [{ text: input }] },
      ...(typeof dimensions === "number" ? { outputDimensionality: dimensions } : {}),
      ...(taskType === undefined ? {} : { taskType }),
    })),
  };
}

function completionPayload(inputs: string[]): Record<string, unknown> {
  return {
    contents: inputs.map((text) => ({ parts: [{ text }], role: "user" })),
    generationConfig: { candidateCount: 1 },
  };
}

async function sendGoogleAiStudioRequest(
  endpoint: InferenceEndpointRecord,
  action: string,
  payload: Record<string, unknown>,
  timeoutMs: number,
  stream = false,
): Promise<Response> {
  let upstream: Response;
  try {
    await honorInferenceRateLimit(endpoint);
    const signal = requestSignal(timeoutMs);
    upstream = await safeHttpRequest(googleAiStudioUrl(endpoint, action, stream), {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(payload),
      ...(signal ? { signal } : {}),
    });
  } catch {
    throw new ApiError(502, "inference_exception", "unable to complete request to the Google AI Studio inference service");
  }
  if (!upstream.ok) {
    throw new ApiError(502, "inference_exception", `Google AI Studio inference service returned HTTP status [${upstream.status}]`);
  }
  if (!upstream.body) throw new ApiError(502, "inference_exception", "Google AI Studio inference service returned no response body");
  return upstream;
}

async function readJsonResponse(upstream: Response): Promise<unknown> {
  try {
    return await upstream.json() as unknown;
  } catch {
    throw new ApiError(502, "inference_exception", "Google AI Studio inference service returned an invalid JSON response");
  }
}

function embeddingVectors(raw: unknown, expected: number): number[][] {
  const embeddings = object(raw)?.embeddings;
  if (!Array.isArray(embeddings) || embeddings.length !== expected) {
    throw new ApiError(502, "inference_exception", "Google AI Studio inference service returned invalid embeddings");
  }
  return embeddings.map((entry) => {
    const values = object(entry)?.values;
    if (!Array.isArray(values) || values.length === 0
      || values.some((value) => typeof value !== "number" || !Number.isFinite(value))) {
      throw new ApiError(502, "inference_exception", "Google AI Studio inference service returned invalid embedding values");
    }
    return values as number[];
  });
}

function completionText(raw: unknown): string {
  const candidates = object(raw)?.candidates;
  const firstCandidate = Array.isArray(candidates) ? object(candidates[0]) : undefined;
  const parts = object(firstCandidate?.content)?.parts;
  const firstPart = Array.isArray(parts) ? object(parts[0]) : undefined;
  if (typeof firstPart?.text !== "string") {
    throw new ApiError(502, "inference_exception", "Google AI Studio inference service returned no completion text");
  }
  return firstPart.text;
}

export async function executeGoogleAiStudioInference(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Record<string, unknown>> {
  if (request.task_settings !== undefined) {
    const taskSettings = object(request.task_settings);
    if (!taskSettings || Object.keys(taskSettings).length > 0) {
      throw badRequest("Google AI Studio does not support [task_settings]");
    }
  }

  if (endpoint.task_type === "text_embedding") {
    const input = inputStrings(request.input, endpoint.task_type);
    const taskType = inputTaskType(endpoint, request.input_type);
    const inputs = truncateInputs(input, endpoint.service_settings.max_input_tokens);
    const embeddings: number[][] = [];
    for (let start = 0; start < inputs.length; start += EMBEDDING_BATCH_SIZE) {
      const batch = inputs.slice(start, start + EMBEDDING_BATCH_SIZE);
      const upstream = await sendGoogleAiStudioRequest(
        endpoint,
        "batchEmbedContents",
        embeddingBatchPayload(endpoint, batch, taskType),
        timeoutMs,
      );
      embeddings.push(...embeddingVectors(await readJsonResponse(upstream), batch.length));
    }
    return { text_embedding: embeddings.map((embedding) => ({ embedding })) };
  }

  if (endpoint.task_type === "completion") {
    const inputs = inputStrings(request.input, endpoint.task_type);
    const upstream = await sendGoogleAiStudioRequest(
      endpoint,
      "generateContent",
      completionPayload(inputs),
      timeoutMs,
    );
    return { completion: [{ result: completionText(await readJsonResponse(upstream)) }] };
  }

  throw badRequest(`Google AI Studio does not support task type [${endpoint.task_type}]`);
}

export async function googleAiStudioCompletionStream(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Response> {
  if (endpoint.task_type !== "completion") throw badRequest("Google AI Studio streaming requires a [completion] endpoint");
  const inputs = inputStrings(request.input, endpoint.task_type);
  return sendGoogleAiStudioRequest(endpoint, "streamGenerateContent", completionPayload(inputs), timeoutMs, true);
}

export async function* wrapGoogleAiStudioCompletionStream(body: ReadableStream<Uint8Array>): AsyncGenerator<Uint8Array> {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  const encoder = new TextEncoder();
  let pending = "";
  const processFrame = (frame: string): Uint8Array | undefined => {
    const data = frame.split(/\r?\n/).filter((line) => line.startsWith("data:"))
      .map((line) => line.slice(5).trimStart()).join("\n");
    if (!data || data === "[DONE]") return undefined;
    try {
      const delta = completionText(JSON.parse(data) as unknown);
      return delta.length > 0
        ? encoder.encode(`event: message\ndata: ${JSON.stringify({ completion: [{ delta }] })}\n\n`)
        : undefined;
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
