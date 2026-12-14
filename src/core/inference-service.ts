import { ApiError, badRequest } from "./errors.js";
import type { InferenceEndpointRecord } from "./types.js";

function object(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function renderTemplate(source: string, variables: Record<string, unknown>, encodeStrings: boolean): string {
  return source.replace(/\$\{([^}]+)\}/g, (_match, name: string) => {
    if (!Object.hasOwn(variables, name)) throw badRequest(`custom inference template references unknown parameter [${name}]`);
    const value = variables[name];
    if (encodeStrings) return JSON.stringify(value);
    if (value === null || value === undefined) return "";
    if (typeof value === "object") return JSON.stringify(value);
    return String(value);
  });
}

function pathTokens(path: string): string[] {
  if (!path.startsWith("$")) throw badRequest(`custom inference JSON path [${path}] must start with [$]`);
  const tokens: string[] = [];
  const pattern = /\.([A-Za-z0-9_$-]+)|\[(\*|\d+|'[^']*'|"[^"]*")\]/g;
  let cursor = 1;
  for (const match of path.matchAll(pattern)) {
    if (match.index !== cursor) throw badRequest(`custom inference JSON path [${path}] is invalid`);
    const token = match[1] ?? match[2];
    if (token === undefined) throw badRequest(`custom inference JSON path [${path}] is invalid`);
    tokens.push(token.startsWith("'") || token.startsWith('"') ? token.slice(1, -1) : token);
    cursor = match.index + match[0].length;
  }
  if (cursor !== path.length) throw badRequest(`custom inference JSON path [${path}] is invalid`);
  return tokens;
}

function evaluateJsonPath(value: unknown, path: string): unknown[] {
  let current = [value];
  for (const token of pathTokens(path)) {
    if (token === "*") {
      current = current.flatMap((entry) => Array.isArray(entry) ? entry : object(entry) ? Object.values(entry as Record<string, unknown>) : []);
    } else if (/^\d+$/.test(token)) {
      const index = Number(token);
      current = current.flatMap((entry) => Array.isArray(entry) && index < entry.length ? [entry[index]] : []);
    } else {
      current = current.flatMap((entry) => {
        const record = object(entry);
        if (record && Object.hasOwn(record, token)) return [record[token]];
        if (Array.isArray(entry)) return entry.flatMap((nested) => {
          const nestedRecord = object(nested);
          return nestedRecord && Object.hasOwn(nestedRecord, token) ? [nestedRecord[token]] : [];
        });
        return [];
      });
    }
  }
  return current;
}

function evaluateVectors(value: unknown, path: string): unknown[][] {
  const vectorPath = path.endsWith("[*]") ? path.slice(0, -3) : path;
  return evaluateJsonPath(value, vectorPath).flatMap((entry) => Array.isArray(entry) ? [entry] : []);
}

function numericValues(values: unknown[], name: string): number[] {
  const numbers = values.flatMap((value) => Array.isArray(value) ? value : [value]);
  if (numbers.some((value) => typeof value !== "number" || !Number.isFinite(value))) {
    throw badRequest(`custom inference response parser [${name}] must select numeric values`);
  }
  return numbers as number[];
}

function inputTypeTranslation(settings: Record<string, unknown>, inputType: unknown): string | undefined {
  if (inputType === undefined) return undefined;
  if (typeof inputType !== "string") throw badRequest("[input_type] must be a string");
  const config = object(settings.input_type);
  const translation = object(config?.translation);
  const key = inputType.toLowerCase();
  const translated = translation?.[key] ?? config?.default ?? "";
  if (typeof translated !== "string") throw badRequest("custom inference input type translations must be strings");
  return translated;
}

function defaultTimeoutSignal(timeoutMs: number): AbortSignal | undefined {
  return timeoutMs <= 0 ? undefined : AbortSignal.timeout(Math.max(1, Math.round(timeoutMs)));
}

function openAiTaskSettings(endpoint: InferenceEndpointRecord, request: Record<string, unknown>): Record<string, unknown> {
  const configured = object(endpoint.task_settings) ?? {};
  const perRequest = object(request.task_settings) ?? {};
  const settings = { ...configured, ...perRequest };
  delete settings.headers;
  return settings;
}

function openAiHeaders(endpoint: InferenceEndpointRecord, request: Record<string, unknown>): Headers {
  const settings = endpoint.service_settings;
  const headers = new Headers({ "content-type": "application/json" });
  if (typeof settings.api_key === "string" && settings.api_key.length > 0) {
    headers.set("authorization", `Bearer ${settings.api_key}`);
  }
  if (typeof settings.organization_id === "string" && settings.organization_id.length > 0) {
    headers.set("OpenAI-Organization", settings.organization_id);
  }
  const endpointHeaders = object(endpoint.task_settings?.headers) ?? {};
  const requestHeaders = object(object(request.task_settings)?.headers) ?? {};
  for (const [name, value] of Object.entries({ ...endpointHeaders, ...requestHeaders })) {
    if (typeof value !== "string") throw badRequest(`OpenAI custom header [${name}] must be a string`);
    headers.set(name, value);
  }
  return headers;
}

function openAiUrl(endpoint: InferenceEndpointRecord): URL {
  const settings = endpoint.service_settings;
  const configured = settings.url;
  const url = typeof configured === "string"
    ? configured
    : endpoint.task_type === "text_embedding" || endpoint.task_type === "embedding"
      ? "https://api.openai.com/v1/embeddings"
      : "https://api.openai.com/v1/chat/completions";
  let target: URL;
  try {
    target = new URL(url);
  } catch {
    throw badRequest("OpenAI inference [service_settings.url] must be a valid absolute URL");
  }
  if (target.protocol !== "https:" && target.protocol !== "http:") {
    throw badRequest("OpenAI inference [service_settings.url] must use HTTP or HTTPS");
  }
  return target;
}

function openAiModelId(endpoint: InferenceEndpointRecord): string {
  const modelId = endpoint.service_settings.model_id;
  if (typeof modelId !== "string" || !modelId) throw badRequest("OpenAI inference service requires [service_settings.model_id]");
  return modelId;
}

async function sendOpenAiRequest(
  endpoint: InferenceEndpointRecord,
  payload: Record<string, unknown>,
  timeoutMs: number,
  originalRequest: Record<string, unknown>,
): Promise<unknown> {
  let upstream: Response;
  try {
    const signal = defaultTimeoutSignal(timeoutMs);
    upstream = await fetch(openAiUrl(endpoint), {
      method: "POST",
      headers: openAiHeaders(endpoint, originalRequest),
      body: JSON.stringify(payload),
      ...(signal ? { signal } : {}),
    });
  } catch {
    throw new ApiError(502, "inference_exception", "unable to complete request to the OpenAI inference service");
  }
  if (!upstream.ok) throw new ApiError(502, "inference_exception", `OpenAI inference service returned HTTP status [${upstream.status}]`);
  try {
    return await upstream.json() as unknown;
  } catch {
    throw new ApiError(502, "inference_exception", "OpenAI inference service returned an invalid JSON response");
  }
}

export async function executeOpenAiInference(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Record<string, unknown>> {
  if (endpoint.task_type === "chat_completion") {
    throw badRequest("OpenAI chat_completion endpoints use the [_stream] API");
  }
  const input = request.input;
  if (typeof input !== "string" && !(Array.isArray(input) && input.every((value) => typeof value === "string"))) {
    throw badRequest("inference request requires [input] as a string or an array of strings");
  }
  const taskSettings = openAiTaskSettings(endpoint, request);
  const payload: Record<string, unknown> = { ...taskSettings, model: openAiModelId(endpoint) };
  if (endpoint.task_type === "text_embedding" || endpoint.task_type === "embedding") {
    payload.input = input;
    if (typeof endpoint.service_settings.dimensions === "number") payload.dimensions = endpoint.service_settings.dimensions;
    const raw = object(await sendOpenAiRequest(endpoint, payload, timeoutMs, request));
    const data = Array.isArray(raw?.data) ? raw.data.map(object).filter((value): value is Record<string, unknown> => value !== undefined) : [];
    const ordered = data.sort((left, right) => Number(left.index ?? 0) - Number(right.index ?? 0));
    const embeddings = ordered.map((item) => item.embedding);
    if (embeddings.some((embedding) => !Array.isArray(embedding)
      || embedding.some((value) => typeof value !== "number" || !Number.isFinite(value)))) {
      throw new ApiError(502, "inference_exception", "OpenAI inference service returned invalid embedding values");
    }
    const responseField = endpoint.task_type === "embedding" ? "embeddings" : "text_embedding";
    return { [responseField]: embeddings.map((embedding) => ({ embedding })) };
  }
  if (endpoint.task_type === "completion") {
    if (Array.isArray(input)) throw badRequest("completion inference accepts a single string input");
    payload.messages = [{ role: "user", content: input }];
    const raw = object(await sendOpenAiRequest(endpoint, payload, timeoutMs, request));
    const choices = Array.isArray(raw?.choices) ? raw.choices.map(object).filter((value): value is Record<string, unknown> => value !== undefined) : [];
    if (choices.length === 0) throw new ApiError(502, "inference_exception", "OpenAI inference service returned no completion choices");
    const results = choices.map((choice) => {
      const message = object(choice.message);
      return { result: String(message?.content ?? choice.text ?? "") };
    });
    return { completion: results };
  }
  throw badRequest(`OpenAI inference service does not support task type [${endpoint.task_type}]`);
}

export async function openAiChatCompletionStream(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Response> {
  if (endpoint.task_type !== "chat_completion") throw badRequest("streaming chat inference requires a [chat_completion] endpoint");
  if (!Array.isArray(request.messages) || request.messages.length === 0) {
    throw badRequest("chat_completion inference requires a non-empty [messages] array");
  }
  const taskSettings = openAiTaskSettings(endpoint, request);
  const payload = {
    ...taskSettings,
    ...request,
    model: typeof request.model === "string" ? request.model : openAiModelId(endpoint),
    stream: true,
  };
  delete (payload as Record<string, unknown>).task_settings;
  let upstream: Response;
  try {
    const signal = defaultTimeoutSignal(timeoutMs);
    upstream = await fetch(openAiUrl(endpoint), {
      method: "POST",
      headers: openAiHeaders(endpoint, request),
      body: JSON.stringify(payload),
      ...(signal ? { signal } : {}),
    });
  } catch {
    throw new ApiError(502, "inference_exception", "unable to complete request to the OpenAI inference service");
  }
  if (!upstream.ok) throw new ApiError(502, "inference_exception", `OpenAI inference service returned HTTP status [${upstream.status}]`);
  if (!upstream.body) throw new ApiError(502, "inference_exception", "OpenAI inference service returned no stream body");
  return upstream;
}

export async function* wrapOpenAiChatCompletionStream(body: ReadableStream<Uint8Array>): AsyncGenerator<Uint8Array> {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  let pending = "";
  const encoder = new TextEncoder();
  const processFrame = (frame: string): Array<{ chunk: Uint8Array; done: boolean }> => {
    const data = frame.split(/\r?\n/).filter((line) => line.startsWith("data:")).map((line) => line.slice(5).trimStart()).join("\n");
    if (!data) return [];
    if (data === "[DONE]") return [{ chunk: encoder.encode("event: message\ndata: [DONE]\n\n"), done: true }];
    try {
      const parsed = JSON.parse(data) as unknown;
      return [{ chunk: encoder.encode(`event: message\ndata: ${JSON.stringify({ chat_completion: parsed })}\n\n`), done: false }];
    } catch {
      return [];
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
      for (const { chunk, done: frameDone } of processFrame(frame)) {
        yield chunk;
        if (frameDone) {
          await reader.cancel();
          return;
        }
      }
      boundary = pending.search(/\r?\n\r?\n/);
    }
    if (done) break;
  }
  if (pending.trim()) {
    for (const { chunk } of processFrame(pending)) yield chunk;
  }
  yield encoder.encode("event: message\ndata: [DONE]\n\n");
}

function mapCustomResponse(endpoint: InferenceEndpointRecord, upstream: unknown, input: string | string[]): Record<string, unknown> {
  const settings = endpoint.service_settings;
  const response = object(settings.response);
  const parser = object(response?.json_parser);
  if (!parser) throw badRequest("custom inference service requires [service_settings.response.json_parser]");

  switch (endpoint.task_type) {
    case "text_embedding": {
      if (typeof parser.text_embeddings !== "string") throw badRequest("custom text_embedding service requires [text_embeddings] in the JSON parser");
      const vectors = evaluateVectors(upstream, parser.text_embeddings);
      const embeddingType = parser.embedding_type;
      const responseField = embeddingType === "byte" ? "text_embedding_bytes"
        : embeddingType === "bit" || embeddingType === "binary" ? "text_embedding_bits" : "text_embedding";
      return { [responseField]: vectors.map((embedding) => ({ embedding })) };
    }
    case "sparse_embedding": {
      if (typeof parser.token_path !== "string" || typeof parser.weight_path !== "string") {
        throw badRequest("custom sparse_embedding service requires [token_path] and [weight_path] in the JSON parser");
      }
      const tokens = evaluateJsonPath(upstream, parser.token_path);
      const weights = numericValues(evaluateJsonPath(upstream, parser.weight_path), "weight_path");
      if (tokens.length !== weights.length) throw new ApiError(502, "inference_exception", "custom sparse inference returned mismatched token and weight counts");
      const embedding: Record<string, number> = {};
      tokens.forEach((token, index) => { embedding[String(token)] = weights[index]!; });
      return { sparse_embedding: [{ is_truncated: false, embedding }] };
    }
    case "rerank": {
      if (typeof parser.reranked_index !== "string" || typeof parser.relevance_score !== "string") {
        throw badRequest("custom rerank service requires [reranked_index] and [relevance_score] in the JSON parser");
      }
      const indices = numericValues(evaluateJsonPath(upstream, parser.reranked_index), "reranked_index");
      const scores = numericValues(evaluateJsonPath(upstream, parser.relevance_score), "relevance_score");
      const texts = typeof parser.document_text === "string" && parser.document_text.startsWith("$")
        ? evaluateJsonPath(upstream, parser.document_text) : [];
      if (indices.length !== scores.length) throw new ApiError(502, "inference_exception", "custom rerank inference returned mismatched index and score counts");
      const documents = Array.isArray(input) ? input : [input];
      return {
        rerank: indices.map((index, position) => ({
          index,
          relevance_score: scores[position],
          text: typeof texts[position] === "string" ? texts[position] : documents[index],
        })),
      };
    }
    case "completion": {
      if (typeof parser.completion_result !== "string") throw badRequest("custom completion service requires [completion_result] in the JSON parser");
      return { completion: evaluateJsonPath(upstream, parser.completion_result).map((result) => ({ result: String(result ?? "") })) };
    }
    default:
      throw badRequest(`custom inference service does not support task type [${endpoint.task_type}]`);
  }
}

export async function executeCustomInference(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Record<string, unknown>> {
  const settings = endpoint.service_settings;
  const taskType = endpoint.task_type;
  if (!["text_embedding", "sparse_embedding", "rerank", "completion"].includes(taskType)) {
    throw badRequest(`custom inference service does not support task type [${taskType}]`);
  }
  const input = request.input;
  if (typeof input !== "string" && !(Array.isArray(input) && input.every((value) => typeof value === "string"))) {
    throw badRequest("inference request requires [input] as a string or an array of strings");
  }
  if (taskType === "completion" && Array.isArray(input)) throw badRequest("completion inference accepts a single string input");
  const query = request.query;
  if (taskType === "rerank" && typeof query !== "string") throw badRequest("rerank inference requires [query] as a string");

  const secretParameters = object(settings.secret_parameters) ?? {};
  const baseTaskParameters = object(endpoint.task_settings?.parameters) ?? {};
  const requestTaskParameters = object(object(request.task_settings)?.parameters) ?? {};
  for (const name of Object.keys(secretParameters)) {
    if (Object.hasOwn(baseTaskParameters, name) || Object.hasOwn(requestTaskParameters, name)) {
      throw badRequest(`custom inference task settings cannot reuse secret parameter [${name}]`);
    }
  }
  const taskParameters = { ...baseTaskParameters, ...requestTaskParameters };
  const variables: Record<string, unknown> = {
    ...secretParameters,
    ...taskParameters,
    input,
    ...(typeof query === "string" ? { query } : {}),
    ...(typeof request.top_n === "number" ? { top_n: request.top_n } : {}),
    ...(typeof request.return_documents === "boolean" ? { return_documents: request.return_documents } : {}),
  };
  const inputType = inputTypeTranslation(settings, request.input_type);
  if (inputType !== undefined) variables.input_type = inputType;

  const urlValue = settings.url;
  if (typeof urlValue !== "string" || !urlValue) throw badRequest("custom inference service requires [service_settings.url]");
  const urlSource = renderTemplate(urlValue, variables, false);
  let target: URL;
  try {
    target = new URL(urlSource);
  } catch {
    throw badRequest("custom inference service [url] must be a valid absolute URL");
  }
  if (target.protocol !== "https:" && target.protocol !== "http:") {
    throw badRequest("custom inference service [url] must use HTTP or HTTPS");
  }

  const configuredHeaders = object(settings.headers) ?? {};
  const headers = new Headers({ "content-type": "application/json" });
  for (const [name, value] of Object.entries(configuredHeaders)) {
    if (typeof value !== "string") throw badRequest(`custom inference header [${name}] must be a string`);
    headers.set(name, renderTemplate(value, variables, false));
  }
  const queryParameters = settings.query_parameters;
  if (queryParameters !== undefined) {
    if (!Array.isArray(queryParameters)) throw badRequest("custom inference [query_parameters] must be an array of key/value pairs");
    for (const item of queryParameters) {
      if (!Array.isArray(item) || item.length !== 2 || item.some((part) => typeof part !== "string")) {
        throw badRequest("custom inference [query_parameters] must contain key/value pairs");
      }
      target.searchParams.append(renderTemplate(item[0] as string, variables, false), renderTemplate(item[1] as string, variables, false));
    }
  }

  const configuredRequest = object(settings.request);
  const requestTemplate = typeof configuredRequest?.content === "string"
    ? configuredRequest.content
    : typeof settings.request === "string" ? settings.request : undefined;
  if (requestTemplate === undefined) throw badRequest("custom inference service requires [service_settings.request.content]");
  const body = renderTemplate(requestTemplate, variables, true);
  try {
    JSON.parse(body);
  } catch {
    throw badRequest("custom inference [service_settings.request.content] must render valid JSON");
  }

  let upstream: unknown;
  try {
    const signal = defaultTimeoutSignal(timeoutMs);
    const result = await fetch(target, { method: "POST", headers, body, ...(signal ? { signal } : {}) });
    if (!result.ok) throw new ApiError(502, "inference_exception", `inference service returned HTTP status [${result.status}]`);
    upstream = await result.json() as unknown;
  } catch (error) {
    if (error instanceof ApiError || error instanceof TypeError && error.message.startsWith("custom inference")) throw error;
    throw new ApiError(502, "inference_exception", "unable to complete request to the custom inference service");
  }
  return mapCustomResponse(endpoint, upstream, input);
}
