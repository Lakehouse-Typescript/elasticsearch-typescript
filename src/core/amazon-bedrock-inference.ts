import { createHash, createHmac, randomUUID } from "node:crypto";
import { ApiError, badRequest } from "./errors.js";
import { safeHttpRequest } from "./safe-http.js";
import type { InferenceEndpointRecord } from "./types.js";

const BEDROCK_PROVIDERS = new Set(["amazontitan", "anthropic", "ai21labs", "cohere", "meta", "mistral"]);
const BEDROCK_TOP_K_PROVIDERS = new Set(["anthropic", "cohere", "mistral"]);
const BEDROCK_EMBEDDING_BATCH_SIZES: Record<string, number> = { amazontitan: 1, cohere: 96 };
const requestSlots = new Map<string, number>();

type BedrockEvent = { type: string; messageType?: string; payload: Record<string, unknown> };

function object(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function endpointSetting(endpoint: InferenceEndpointRecord, name: string): string {
  const value = endpoint.service_settings[name];
  if (typeof value !== "string" || value.length === 0) throw badRequest(`Amazon Bedrock requires [service_settings.${name}]`);
  return value;
}

function bedrockHost(region: string): string {
  if (!/^[a-z0-9]+(?:-[a-z0-9]+)*-[0-9]+$/.test(region)) {
    throw badRequest("Amazon Bedrock [service_settings.region] must be a valid AWS region");
  }
  return `bedrock-runtime.${region}.${region.startsWith("cn-") ? "amazonaws.com.cn" : "amazonaws.com"}`;
}

function sha256(value: string | Uint8Array): string {
  return createHash("sha256").update(value).digest("hex");
}

function hmac(key: string | Buffer, value: string): Buffer {
  return createHmac("sha256", key).update(value, "utf8").digest();
}

function authorizationHeaders(endpoint: InferenceEndpointRecord, path: string, body: string): Record<string, string> {
  const region = endpointSetting(endpoint, "region");
  const host = bedrockHost(region);
  const accessKey = endpointSetting(endpoint, "access_key");
  const secretKey = endpointSetting(endpoint, "secret_key");
  const now = new Date().toISOString();
  const amzDate = `${now.slice(0, 4)}${now.slice(5, 7)}${now.slice(8, 10)}T${now.slice(11, 13)}${now.slice(14, 16)}${now.slice(17, 19)}Z`;
  const date = amzDate.slice(0, 8);
  const payloadHash = sha256(body);
  const headers = {
    "content-type": "application/json",
    host,
    "x-amz-content-sha256": payloadHash,
    "x-amz-date": amzDate,
  };
  const signedHeaders = Object.keys(headers).sort().join(";");
  const canonicalHeaders = Object.keys(headers).sort().map((name) => `${name}:${headers[name as keyof typeof headers].trim()}\n`).join("");
  const canonicalRequest = ["POST", path, "", canonicalHeaders, signedHeaders, payloadHash].join("\n");
  const scope = `${date}/${region}/bedrock/aws4_request`;
  const stringToSign = ["AWS4-HMAC-SHA256", amzDate, scope, sha256(canonicalRequest)].join("\n");
  const signingKey = hmac(hmac(hmac(hmac(`AWS4${secretKey}`, date), region), "bedrock"), "aws4_request");
  const signature = createHmac("sha256", signingKey).update(stringToSign, "utf8").digest("hex");
  return {
    ...headers,
    authorization: `AWS4-HMAC-SHA256 Credential=${accessKey}/${scope}, SignedHeaders=${signedHeaders}, Signature=${signature}`,
  };
}

async function honorRateLimit(endpoint: InferenceEndpointRecord): Promise<void> {
  const rateLimit = object(endpoint.service_settings.rate_limit);
  const requestsPerMinute = rateLimit?.requests_per_minute ?? 240;
  if (typeof requestsPerMinute !== "number" || !Number.isFinite(requestsPerMinute) || requestsPerMinute <= 0) return;
  const now = Date.now();
  if (requestSlots.size > 4_096) {
    for (const [key, nextAt] of requestSlots) if (nextAt <= now) requestSlots.delete(key);
  }
  const credentialHash = sha256(`${endpointSetting(endpoint, "access_key")}\u0000${endpointSetting(endpoint, "secret_key")}`);
  const key = `amazonbedrock:${credentialHash}`;
  const scheduledAt = Math.max(now, requestSlots.get(key) ?? now);
  requestSlots.set(key, scheduledAt + 60_000 / requestsPerMinute);
  const waitMs = scheduledAt - now;
  if (waitMs > 0) await new Promise<void>((resolve) => setTimeout(resolve, waitMs));
}

function timeoutSignal(timeoutMs: number): AbortSignal | undefined {
  return timeoutMs <= 0 ? undefined : AbortSignal.timeout(Math.max(1, Math.round(timeoutMs)));
}

function bedrockUrl(endpoint: InferenceEndpointRecord, operation: string): { url: URL; path: string } {
  const region = endpointSetting(endpoint, "region");
  const host = bedrockHost(region);
  const model = endpointSetting(endpoint, "model");
  const path = `/model/${encodeURIComponent(model)}/${operation}`;
  return { url: new URL(`https://${host}${path}`), path };
}

async function sendBedrockRequest(
  endpoint: InferenceEndpointRecord,
  operation: string,
  payload: Record<string, unknown>,
  timeoutMs: number,
  streaming = false,
): Promise<Response> {
  const { url, path } = bedrockUrl(endpoint, operation);
  const body = JSON.stringify(payload);
  await honorRateLimit(endpoint);
  const signal = timeoutSignal(timeoutMs);
  let response: Response;
  try {
    response = await safeHttpRequest(url, {
      method: "POST",
      headers: {
        ...authorizationHeaders(endpoint, path, body),
        ...(streaming ? { accept: "application/vnd.amazon.eventstream" } : {}),
      },
      body,
      ...(signal ? { signal } : {}),
    });
  } catch {
    throw new ApiError(502, "inference_exception", "unable to complete request to the Amazon Bedrock inference service");
  }
  if (!response.ok) {
    throw new ApiError(502, "inference_exception", `Amazon Bedrock inference service returned HTTP status [${response.status}]`);
  }
  if (streaming && !response.body) {
    throw new ApiError(502, "inference_exception", "Amazon Bedrock inference service returned no stream body");
  }
  return response;
}

async function sendBedrockJson(
  endpoint: InferenceEndpointRecord,
  operation: string,
  payload: Record<string, unknown>,
  timeoutMs: number,
): Promise<Record<string, unknown>> {
  const response = await sendBedrockRequest(endpoint, operation, payload, timeoutMs);
  try {
    const value = object(await response.json() as unknown);
    if (!value) throw new Error("invalid response");
    return value;
  } catch {
    throw new ApiError(502, "inference_exception", "Amazon Bedrock inference service returned an invalid JSON response");
  }
}

function taskSettings(endpoint: InferenceEndpointRecord, request: Record<string, unknown>): Record<string, unknown> {
  const configured = object(endpoint.task_settings) ?? {};
  if (request.task_settings !== undefined && !object(request.task_settings)) {
    throw badRequest("Amazon Bedrock [task_settings] must be an object");
  }
  const settings = { ...configured };
  for (const [field, value] of Object.entries(object(request.task_settings) ?? {})) {
    if (value !== null) settings[field] = value;
  }
  const allowed = endpoint.task_type === "text_embedding" ? ["truncate"] : ["max_new_tokens", "temperature", "top_k", "top_p"];
  const unknownField = Object.keys(settings).find((field) => !allowed.includes(field));
  if (unknownField) throw badRequest(`Amazon Bedrock [${endpoint.task_type}] task settings do not support [${unknownField}]`);
  if (endpoint.task_type === "text_embedding") {
    if (settings.truncate !== undefined && (typeof settings.truncate !== "string"
      || !["none", "start", "end"].includes(settings.truncate.toLowerCase()))) {
      throw badRequest("Amazon Bedrock [task_settings.truncate] must be [NONE], [START], or [END]");
    }
    if (settings.truncate !== undefined && endpointSetting(endpoint, "provider").toLowerCase() !== "cohere") {
      throw badRequest("Amazon Bedrock [truncate] is only supported by the [cohere] provider");
    }
  } else {
    if (settings.max_new_tokens !== undefined
      && (!Number.isSafeInteger(settings.max_new_tokens) || (settings.max_new_tokens as number) <= 0)) {
      throw badRequest("Amazon Bedrock [task_settings.max_new_tokens] must be a positive integer");
    }
    for (const field of ["temperature", "top_p", "top_k"]) {
      if (settings[field] !== undefined && (typeof settings[field] !== "number"
        || !Number.isFinite(settings[field]) || (settings[field] as number) < 0 || (settings[field] as number) > 1)) {
        throw badRequest(`Amazon Bedrock [task_settings.${field}] must be between [0.0] and [1.0]`);
      }
    }
    if (settings.top_k !== undefined && !BEDROCK_TOP_K_PROVIDERS.has(endpointSetting(endpoint, "provider").toLowerCase())) {
      throw badRequest(`Amazon Bedrock provider [${endpoint.service_settings.provider}] does not support [top_k]`);
    }
  }
  return settings;
}

function requestInferenceConfig(endpoint: InferenceEndpointRecord, request: Record<string, unknown>, chat: boolean): Record<string, unknown> {
  const settings = taskSettings(endpoint, request);
  const config: Record<string, unknown> = {};
  const temperature = chat ? request.temperature ?? settings.temperature : settings.temperature;
  const topP = chat ? request.top_p ?? settings.top_p : settings.top_p;
  const maxTokens = chat ? request.max_completion_tokens ?? settings.max_new_tokens ?? 64 : settings.max_new_tokens ?? 64;
  const stopSequences = chat ? request.stop : undefined;
  if (temperature !== undefined && (typeof temperature !== "number" || !Number.isFinite(temperature) || temperature < 0 || temperature > 1)) {
    throw badRequest("Amazon Bedrock [temperature] must be between [0.0] and [1.0]");
  }
  if (topP !== undefined && (typeof topP !== "number" || !Number.isFinite(topP) || topP < 0 || topP > 1)) {
    throw badRequest("Amazon Bedrock [top_p] must be between [0.0] and [1.0]");
  }
  if (maxTokens !== undefined && (!Number.isSafeInteger(maxTokens) || (maxTokens as number) <= 0)) {
    throw badRequest("Amazon Bedrock [max_completion_tokens] must be a positive integer");
  }
  if (stopSequences !== undefined && !(typeof stopSequences === "string"
    || Array.isArray(stopSequences) && stopSequences.every((entry) => typeof entry === "string"))) {
    throw badRequest("Amazon Bedrock [stop] must be a string or an array of strings");
  }
  if (temperature !== undefined) config.temperature = temperature;
  if (topP !== undefined) config.topP = topP;
  if (maxTokens !== undefined) config.maxTokens = maxTokens;
  if (stopSequences !== undefined) config.stopSequences = typeof stopSequences === "string" ? [stopSequences] : stopSequences;
  const topK = settings.top_k;
  if (topK !== undefined) {
    if (!BEDROCK_TOP_K_PROVIDERS.has(endpointSetting(endpoint, "provider").toLowerCase())) {
      throw badRequest(`Amazon Bedrock provider [${endpoint.service_settings.provider}] does not support [top_k]`);
    }
    config.additionalModelRequestFields = { top_k: topK };
  }
  return config;
}

function contentBlocks(content: unknown): Record<string, unknown>[] {
  if (content === undefined || content === null || content === "") return [];
  if (typeof content === "string") return [{ text: content }];
  if (Array.isArray(content)) {
    return content.flatMap((item) => {
      const block = object(item);
      return block?.type === "text" && typeof block.text === "string" && block.text.length > 0 ? [{ text: block.text }] : [];
    });
  }
  if (object(content)) throw badRequest("Amazon Bedrock chat messages support string or text-block [content]");
  return [];
}

function toolUseBlocks(message: Record<string, unknown>): Record<string, unknown>[] {
  if (message.tool_calls === undefined) return [];
  if (!Array.isArray(message.tool_calls)) throw badRequest("Amazon Bedrock [tool_calls] must be an array");
  return message.tool_calls.map((item) => {
    const call = object(item);
    const fn = object(call?.function);
    if (!call || typeof call.id !== "string" || !fn || typeof fn.name !== "string") {
      throw badRequest("Amazon Bedrock tool calls require [id] and [function.name]");
    }
    let input: Record<string, unknown> = {};
    if (typeof fn.arguments === "string" && fn.arguments.length > 0) {
      try {
        const parsed = object(JSON.parse(fn.arguments) as unknown);
        if (!parsed) throw new Error("tool arguments must be an object");
        input = parsed;
      } catch {
        throw badRequest("Amazon Bedrock tool call [function.arguments] must be a JSON object");
      }
    } else if (object(fn.arguments)) input = object(fn.arguments)!;
    return { toolUse: { toolUseId: call.id, name: fn.name, input } };
  });
}

function converseMessages(messages: unknown, toolsEnabled: boolean): { messages: Record<string, unknown>[]; system: Record<string, unknown>[] } {
  if (!Array.isArray(messages) || messages.length === 0 || messages.some((message) => object(message) === undefined)) {
    throw badRequest("chat_completion inference requires a non-empty [messages] array of objects");
  }
  const converted: Record<string, unknown>[] = [];
  const system: Record<string, unknown>[] = [];
  for (const raw of messages) {
    const message = object(raw)!;
    if (typeof message.role !== "string") throw badRequest("Amazon Bedrock chat messages require a [role]");
    const role = message.role.toLowerCase();
    const textBlocks = contentBlocks(message.content);
    if (role === "system" || role === "developer") {
      system.push(...textBlocks.map(({ text }) => ({ text })));
      continue;
    }
    let bedrockRole: "user" | "assistant";
    let blocks = textBlocks;
    if (role === "user") bedrockRole = "user";
    else if (role === "assistant") {
      bedrockRole = "assistant";
      if (toolsEnabled) blocks = [...blocks, ...toolUseBlocks(message)];
    } else if (role === "tool") {
      if (!toolsEnabled) continue;
      if (typeof message.tool_call_id !== "string" || message.tool_call_id.length === 0) {
        throw badRequest("Amazon Bedrock tool messages require [tool_call_id]");
      }
      const resultText = typeof message.content === "string" ? message.content : JSON.stringify(message.content ?? "");
      bedrockRole = "user";
      blocks = [{ toolResult: { toolUseId: message.tool_call_id, content: [{ text: resultText }] } }];
    } else {
      throw badRequest(`Amazon Bedrock chat message role [${message.role}] is not supported`);
    }
    if (blocks.length === 0) continue;
    const previous = converted.at(-1);
    const previousContent = previous && Array.isArray(previous.content) ? previous.content as Record<string, unknown>[] : [];
    const hasToolResult = (values: Record<string, unknown>[]) => values.some((value) => object(value.toolResult) !== undefined);
    if (previous?.role === bedrockRole && hasToolResult(previousContent) !== hasToolResult(blocks)) {
      converted.push({ role: "assistant", content: [{ text: "Please continue." }] });
    }
    const current = converted.at(-1);
    if (current?.role === bedrockRole) {
      (current.content as Record<string, unknown>[]).push(...blocks);
    } else {
      converted.push({ role: bedrockRole, content: blocks });
    }
  }
  if (converted.length === 0) converted.push({ role: "user", content: [{ text: "Hi" }] });
  else if (converted[0]?.role === "assistant") converted.unshift({ role: "user", content: [{ text: "Hi" }] });
  return { messages: converted, system };
}

function converseToolConfig(request: Record<string, unknown>): Record<string, unknown> | undefined {
  if (request.tools === undefined) return undefined;
  if (!Array.isArray(request.tools)) throw badRequest("Amazon Bedrock [tools] must be an array");
  if (request.tools.length === 0 || request.tool_choice === "none") return undefined;
  const tools = request.tools.map((item) => {
    const tool = object(item);
    const fn = object(tool?.function);
    if (!tool || (tool.type !== undefined && tool.type !== "function") || !fn || typeof fn.name !== "string") {
      throw badRequest("Amazon Bedrock supports function tools with a [function.name]");
    }
    const schema = object(fn.parameters) ?? { type: "object", properties: {} };
    return { toolSpec: { name: fn.name, ...(typeof fn.description === "string" ? { description: fn.description } : {}), inputSchema: { json: schema } } };
  });
  let toolChoice: Record<string, unknown> | undefined;
  if (request.tool_choice === undefined || request.tool_choice === "auto") toolChoice = { auto: {} };
  else if (request.tool_choice === "required") toolChoice = { any: {} };
  else if (object(request.tool_choice)) {
    const fn = object(object(request.tool_choice)?.function);
    if (typeof fn?.name !== "string") throw badRequest("Amazon Bedrock [tool_choice] requires [function.name]");
    toolChoice = { tool: { name: fn.name } };
  } else if (request.tool_choice !== "none") throw badRequest("Amazon Bedrock [tool_choice] must be [auto], [required], [none], or a function");
  return toolChoice ? { tools, toolChoice } : undefined;
}

function conversePayload(endpoint: InferenceEndpointRecord, request: Record<string, unknown>, chat: boolean): Record<string, unknown> {
  if (chat) {
    const toolConfig = converseToolConfig(request);
    const translated = converseMessages(request.messages, toolConfig !== undefined);
    const config = requestInferenceConfig(endpoint, request, true);
    const { additionalModelRequestFields, ...inferenceConfig } = config;
    return {
      modelId: endpointSetting(endpoint, "model"),
      messages: translated.messages,
      ...(translated.system.length === 0 ? {} : { system: translated.system }),
      ...(Object.keys(inferenceConfig).length === 0 ? {} : { inferenceConfig }),
      ...(additionalModelRequestFields === undefined ? {} : { additionalModelRequestFields }),
      ...(toolConfig === undefined ? {} : { toolConfig }),
    };
  }
  const input = typeof request.input === "string" ? [request.input] : request.input;
  if (!Array.isArray(input) || input.length === 0 || input.some((value) => typeof value !== "string" || value.length === 0)) {
    throw badRequest("Amazon Bedrock completion inference requires [input] as a non-empty string or array of strings");
  }
  const config = requestInferenceConfig(endpoint, request, false);
  const { additionalModelRequestFields, ...inferenceConfig } = config;
  return {
    modelId: endpointSetting(endpoint, "model"),
    messages: input.map((text) => ({ role: "user", content: [{ text }] })),
    ...(Object.keys(inferenceConfig).length === 0 ? {} : { inferenceConfig }),
    ...(additionalModelRequestFields === undefined ? {} : { additionalModelRequestFields }),
  };
}

function outputMessage(raw: Record<string, unknown>): Record<string, unknown> {
  const output = object(raw.output);
  const message = object(output?.message);
  if (!message || !Array.isArray(message.content)) {
    throw new ApiError(502, "inference_exception", "Amazon Bedrock inference service returned no completion message");
  }
  return message;
}

function completionText(raw: Record<string, unknown>): string[] {
  const message = outputMessage(raw);
  const content = message.content as unknown[];
  const texts = content.map(object).filter((block): block is Record<string, unknown> => block !== undefined)
    .map((block) => block.text).filter((text): text is string => typeof text === "string");
  if (texts.length === 0) throw new ApiError(502, "inference_exception", "Amazon Bedrock inference service returned no completion text");
  return texts;
}

function finishReason(value: unknown): string {
  if (value === "tool_use") return "tool_calls";
  if (value === "max_tokens") return "length";
  if (value === "content_filtered" || value === "guardrail_intervened") return "content_filter";
  return "stop";
}

function chatCompletionResult(endpoint: InferenceEndpointRecord, raw: Record<string, unknown>): Record<string, unknown> {
  const message = outputMessage(raw);
  const blocks = message.content as unknown[];
  const text = blocks.map(object).filter((block): block is Record<string, unknown> => block !== undefined)
    .map((block) => block.text).filter((value): value is string => typeof value === "string").join("");
  const toolCalls = blocks.map(object).filter((block): block is Record<string, unknown> => block !== undefined)
    .map((block) => object(block.toolUse)).filter((tool): tool is Record<string, unknown> => tool !== undefined)
    .map((tool, index) => ({
      index,
      id: tool.toolUseId,
      type: "function",
      function: { name: tool.name, arguments: JSON.stringify(object(tool.input) ?? {}) },
    }));
  const usage = object(raw.usage) ?? {};
  const inputTokens = typeof usage.inputTokens === "number" ? usage.inputTokens : 0;
  const outputTokens = typeof usage.outputTokens === "number" ? usage.outputTokens : 0;
  const cacheReadTokens = typeof usage.cacheReadInputTokens === "number" ? usage.cacheReadInputTokens : 0;
  const cacheWriteTokens = typeof usage.cacheWriteInputTokens === "number" ? usage.cacheWriteInputTokens : 0;
  const promptTokens = inputTokens + cacheReadTokens + cacheWriteTokens;
  return {
    id: typeof raw.id === "string" ? raw.id : `bedrock-${randomUUID()}`,
    object: "chat.completion",
    model: endpointSetting(endpoint, "model"),
    choices: [{
      index: 0,
      message: { role: "assistant", content: text || null, ...(toolCalls.length === 0 ? {} : { tool_calls: toolCalls }) },
      finish_reason: finishReason(raw.stopReason),
    }],
    usage: {
      prompt_tokens: promptTokens,
      completion_tokens: outputTokens,
      total_tokens: typeof usage.totalTokens === "number" ? usage.totalTokens : promptTokens + outputTokens,
      ...(cacheReadTokens || cacheWriteTokens ? { prompt_tokens_details: { cached_tokens: cacheReadTokens, cache_write_tokens: cacheWriteTokens } } : {}),
    },
  };
}

function validVector(value: unknown): number[] | undefined {
  if (!Array.isArray(value) || value.some((entry) => typeof entry !== "number" || !Number.isFinite(entry))) return undefined;
  return value as number[];
}

function embeddingInput(request: Record<string, unknown>): string[] {
  const input = typeof request.input === "string" ? [request.input] : request.input;
  if (!Array.isArray(input) || input.length === 0 || input.some((value) => typeof value !== "string" || value.length === 0)) {
    throw badRequest("Amazon Bedrock text_embedding inference requires [input] as a non-empty string or array of strings");
  }
  return input as string[];
}

function embeddingPayload(
  endpoint: InferenceEndpointRecord,
  input: string[],
  request: Record<string, unknown>,
): Record<string, unknown> {
  const provider = endpointSetting(endpoint, "provider").toLowerCase();
  const tokenLimit = endpoint.service_settings.max_input_tokens;
  const truncateApprox = (text: string) => typeof tokenLimit === "number" ? text.slice(0, tokenLimit * 3) : text;
  const settings = taskSettings(endpoint, request);
  if (provider === "amazontitan") return { inputText: truncateApprox(input[0]!) };
  const rawInputType = request.input_type ?? settings.input_type ?? "ingest";
  if (typeof rawInputType !== "string") throw badRequest("Amazon Bedrock [input_type] must be a string");
  const type = rawInputType.toLowerCase();
  const translatedInputType = type === "ingest" || type === "internal_ingest" ? "search_document"
    : type === "search" || type === "internal_search" ? "search_query"
    : ["classification", "clustering"].includes(type) ? type
      : type === "unspecified" ? "search_document" : undefined;
  if (!translatedInputType) throw badRequest("Amazon Bedrock Cohere [input_type] must be [ingest], [search], [classification], or [clustering]");
  const truncate = settings.truncate;
  return {
    texts: input.map(truncateApprox),
    input_type: translatedInputType,
    ...(typeof truncate === "string" ? { truncate: truncate.toUpperCase() } : {}),
  };
}

async function executeEmbeddings(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Record<string, unknown>> {
  const provider = endpointSetting(endpoint, "provider").toLowerCase();
  const input = embeddingInput(request);
  const batchSize = BEDROCK_EMBEDDING_BATCH_SIZES[provider];
  if (batchSize === undefined) throw badRequest(`Amazon Bedrock provider [${provider}] does not support [text_embedding]`);
  const embeddings: number[][] = [];
  for (let offset = 0; offset < input.length; offset += batchSize) {
    const batch = input.slice(offset, offset + batchSize);
    if (provider === "amazontitan" && batch.length !== 1) {
      throw badRequest("Amazon Titan embeddings accept one input string per request");
    }
    const raw = await sendBedrockJson(endpoint, "invoke", embeddingPayload(endpoint, batch, request), timeoutMs);
    const rows = provider === "amazontitan" ? [validVector(raw.embedding)]
      : Array.isArray(raw.embeddings) ? raw.embeddings.map(validVector) : [];
    if (rows.length !== batch.length || rows.some((row) => row === undefined)) {
      throw new ApiError(502, "inference_exception", "Amazon Bedrock inference service returned invalid embeddings");
    }
    embeddings.push(...rows as number[][]);
  }
  return { text_embedding: embeddings.map((embedding) => ({ embedding })) };
}

export async function executeAmazonBedrockInference(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Record<string, unknown>> {
  const provider = endpointSetting(endpoint, "provider").toLowerCase();
  if (!BEDROCK_PROVIDERS.has(provider)) throw badRequest(`Amazon Bedrock provider [${provider}] is not supported`);
  if (endpoint.task_type === "text_embedding") return executeEmbeddings(endpoint, request, timeoutMs);
  if (endpoint.task_type !== "completion" && endpoint.task_type !== "chat_completion") {
    throw badRequest(`Amazon Bedrock does not support task type [${endpoint.task_type}]`);
  }
  const isChat = endpoint.task_type === "chat_completion";
  const raw = await sendBedrockJson(endpoint, "converse", conversePayload(endpoint, request, isChat), timeoutMs);
  if (isChat) return chatCompletionResult(endpoint, raw);
  return { completion: completionText(raw).map((result) => ({ result })) };
}

export async function amazonBedrockCompletionStream(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Response> {
  if (endpoint.task_type !== "completion") throw badRequest("streaming Amazon Bedrock inference requires a [completion] endpoint");
  return sendBedrockRequest(endpoint, "converse-stream", conversePayload(endpoint, request, false), timeoutMs, true);
}

export async function amazonBedrockChatCompletionStream(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Response> {
  if (endpoint.task_type !== "chat_completion") throw badRequest("streaming Amazon Bedrock inference requires a [chat_completion] endpoint");
  return sendBedrockRequest(endpoint, "converse-stream", conversePayload(endpoint, request, true), timeoutMs, true);
}

const crcTable = new Uint32Array(256);
for (let index = 0; index < crcTable.length; index++) {
  let value = index;
  for (let bit = 0; bit < 8; bit++) value = (value & 1) ? 0xedb88320 ^ (value >>> 1) : value >>> 1;
  crcTable[index] = value >>> 0;
}

function crc32(value: Uint8Array): number {
  let crc = 0xffffffff;
  for (const byte of value) crc = crcTable[(crc ^ byte) & 0xff]! ^ (crc >>> 8);
  return (crc ^ 0xffffffff) >>> 0;
}

function eventStreamHeaders(frame: Buffer, headersLength: number): Record<string, unknown> {
  const result: Record<string, unknown> = {};
  let offset = 12;
  const end = offset + headersLength;
  while (offset < end) {
    const nameLength = frame[offset++]!;
    const name = frame.toString("utf8", offset, offset + nameLength);
    offset += nameLength;
    const type = frame[offset++]!;
    let value: unknown;
    if (type === 0) value = true;
    else if (type === 1) value = false;
    else if (type === 2) value = frame.readInt8(offset++);
    else if (type === 3) { value = frame.readInt16BE(offset); offset += 2; }
    else if (type === 4) { value = frame.readInt32BE(offset); offset += 4; }
    else if (type === 5 || type === 8) { value = frame.readBigInt64BE(offset).toString(); offset += 8; }
    else if (type === 6) {
      const length = frame.readUInt16BE(offset); offset += 2;
      value = frame.subarray(offset, offset + length); offset += length;
    } else if (type === 7) {
      const length = frame.readUInt16BE(offset); offset += 2;
      value = frame.toString("utf8", offset, offset + length); offset += length;
    } else if (type === 9) {
      value = frame.subarray(offset, offset + 16).toString("hex"); offset += 16;
    } else throw new Error("invalid AWS EventStream header");
    result[name] = value;
  }
  if (offset !== end) throw new Error("invalid AWS EventStream header length");
  return result;
}

function parseEventFrame(frame: Buffer): BedrockEvent {
  const totalLength = frame.readUInt32BE(0);
  const headersLength = frame.readUInt32BE(4);
  if (totalLength !== frame.length || headersLength > totalLength - 16
    || frame.readUInt32BE(8) !== crc32(frame.subarray(0, 8))
    || frame.readUInt32BE(totalLength - 4) !== crc32(frame.subarray(0, totalLength - 4))) {
    throw new Error("invalid AWS EventStream frame");
  }
  const headers = eventStreamHeaders(frame, headersLength);
  const payloadBytes = frame.subarray(12 + headersLength, totalLength - 4);
  let payload: Record<string, unknown> = {};
  if (payloadBytes.length > 0) {
    const parsed = object(JSON.parse(payloadBytes.toString("utf8")) as unknown);
    if (!parsed) throw new Error("invalid AWS EventStream payload");
    payload = parsed;
  }
  return { type: String(headers[":event-type"] ?? ""), messageType: String(headers[":message-type"] ?? ""), payload };
}

async function* bedrockEvents(body: ReadableStream<Uint8Array>): AsyncGenerator<BedrockEvent> {
  const reader = body.getReader();
  let pending = Buffer.alloc(12);
  let used = 0;
  let ended = false;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) { ended = true; break; }
      const chunk = Buffer.from(value.buffer, value.byteOffset, value.byteLength);
      let offset = 0;
      while (offset < chunk.length) {
        const available = chunk.length - offset;
        if (used < 12 && (used !== 0 || available < 12)) {
          const count = Math.min(12 - used, available);
          chunk.copy(pending, used, offset, offset + count);
          used += count;
          offset += count;
          if (used < 12) break;
        }
        const length = used === 0 ? chunk.readUInt32BE(offset) : pending.readUInt32BE(0);
        if (length < 16 || length > 16 * 1024 * 1024) throw new Error("invalid AWS EventStream frame length");
        if (used === 0 && available >= length) {
          yield parseEventFrame(chunk.subarray(offset, offset + length));
          offset += length;
          continue;
        }
        // Grow with received bytes, even when the prelude advertises a large frame.
        const count = Math.min(length - used, chunk.length - offset);
        if (used + count > pending.length) {
          const larger = Buffer.allocUnsafe(Math.min(length, Math.max(used + count, pending.length * 2)));
          pending.copy(larger, 0, 0, used);
          pending = larger;
        }
        chunk.copy(pending, used, offset, offset + count);
        offset += count;
        used += count;
        if (used === length) {
          used = 0;
          yield parseEventFrame(pending.subarray(0, length));
        }
      }
    }
    if (used !== 0) throw new Error("truncated AWS EventStream response");
  } finally {
    if (!ended) await reader.cancel().catch(() => undefined);
    reader.releaseLock();
  }
}

function streamError(): ApiError {
  return new ApiError(502, "inference_exception", "Amazon Bedrock inference service returned a streaming error");
}

function sse(value: unknown): Uint8Array {
  return new TextEncoder().encode(`event: message\ndata: ${JSON.stringify(value)}\n\n`);
}

export async function* wrapAmazonBedrockCompletionStream(body: ReadableStream<Uint8Array>): AsyncGenerator<Uint8Array> {
  let completed = false;
  try {
    for await (const event of bedrockEvents(body)) {
      if (event.messageType === "exception" || event.messageType === "error") throw streamError();
      const delta = object(event.payload.delta);
      if (typeof delta?.text === "string" && delta.text.length > 0) {
        yield sse({ completion: [{ delta: delta.text }] });
      }
      if (event.type === "messageStop") {
        completed = true;
        yield sse("[DONE]");
        return;
      }
    }
  } catch {
    throw streamError();
  }
  if (!completed) yield sse("[DONE]");
}

export async function* wrapAmazonBedrockChatCompletionStream(
  body: ReadableStream<Uint8Array>,
  endpoint: InferenceEndpointRecord,
): AsyncGenerator<Uint8Array> {
  const id = `unified-${randomUUID()}`;
  const model = endpointSetting(endpoint, "model");
  const toolIndexes = new Map<number, number>();
  let nextToolIndex = 0;
  let completed = false;
  const chunk = (delta?: Record<string, unknown>, finish?: string | null, usage?: Record<string, number>): Uint8Array => sse({
    chat_completion: {
      id,
      object: "chat.completion.chunk",
      model,
      choices: delta === undefined && finish === undefined ? [] : [{ index: 0, delta: delta ?? {}, finish_reason: finish ?? null }],
      ...(usage === undefined ? {} : { usage }),
    },
  });
  try {
    for await (const event of bedrockEvents(body)) {
      if (event.messageType === "exception" || event.messageType === "error") throw streamError();
      if (event.type === "messageStart") {
        yield chunk({ role: typeof event.payload.role === "string" ? event.payload.role.toLowerCase() : "assistant" });
      } else if (event.type === "contentBlockStart") {
        const toolUse = object(object(event.payload.start)?.toolUse);
        if (toolUse && typeof toolUse.name === "string") {
          const blockIndex = Number(event.payload.contentBlockIndex);
          const toolIndex = nextToolIndex++;
          toolIndexes.set(blockIndex, toolIndex);
          yield chunk({ tool_calls: [{ index: toolIndex, id: toolUse.toolUseId, type: "function", function: { name: toolUse.name, arguments: "" } }] });
        }
      } else if (event.type === "contentBlockDelta") {
        const blockIndex = Number(event.payload.contentBlockIndex);
        const delta = object(event.payload.delta);
        if (typeof delta?.text === "string") yield chunk({ content: delta.text });
        else {
          const toolUse = object(delta?.toolUse);
          const toolIndex = toolIndexes.get(blockIndex);
          if (toolUse && typeof toolUse.input === "string" && toolIndex !== undefined) {
            yield chunk({ tool_calls: [{ index: toolIndex, function: { arguments: toolUse.input } }] });
          }
        }
      } else if (event.type === "messageStop") {
        yield chunk({}, finishReason(event.payload.stopReason));
        completed = true;
      } else if (event.type === "metadata") {
        const usage = object(event.payload.usage) ?? {};
        const promptTokens = (typeof usage.inputTokens === "number" ? usage.inputTokens : 0)
          + (typeof usage.cacheReadInputTokens === "number" ? usage.cacheReadInputTokens : 0)
          + (typeof usage.cacheWriteInputTokens === "number" ? usage.cacheWriteInputTokens : 0);
        const completionTokens = typeof usage.outputTokens === "number" ? usage.outputTokens : 0;
        yield chunk(undefined, undefined, {
          prompt_tokens: promptTokens,
          completion_tokens: completionTokens,
          total_tokens: typeof usage.totalTokens === "number" ? usage.totalTokens : promptTokens + completionTokens,
        });
      }
    }
  } catch {
    throw streamError();
  }
  if (!completed) yield chunk({}, "stop");
  yield sse("[DONE]");
}
