import { createHash, createHmac } from "node:crypto";
import { ApiError, badRequest } from "./errors.js";
import { safeHttpRequest } from "./safe-http.js";
import type { InferenceEndpointRecord } from "./types.js";

const COMMON_TASK_SETTINGS = new Set([
  "custom_attributes", "enable_explanations", "inference_id", "session_id", "target_variant",
]);
const SAGEMAKER_TASK_TYPES = new Set(["text_embedding", "completion", "chat_completion", "sparse_embedding", "rerank"]);
const OPENAI_TASK_TYPES = new Set(["text_embedding", "completion", "chat_completion"]);
const ELASTIC_TASK_TYPES = new Set(["text_embedding", "completion", "chat_completion", "sparse_embedding", "rerank"]);

type SageMakerResult = { body: Record<string, unknown>; headers: Record<string, string> };

function object(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function requireString(value: unknown, field: string): string {
  if (typeof value !== "string" || value.length === 0) throw badRequest("Amazon SageMaker requires [" + field + "]");
  return value;
}

function requestInput(value: unknown, taskType: string): string[] {
  if (typeof value === "string" && value.length > 0) return [value];
  if (Array.isArray(value) && value.length > 0 && value.every((entry) => typeof entry === "string" && entry.length > 0)) {
    return value as string[];
  }
  throw badRequest("Amazon SageMaker [" + taskType + "] inference requires [input] as a non-empty string or array of strings");
}

function compactInput(input: string[]): string | string[] {
  return input.length === 1 ? input[0]! : input;
}

function requestTaskSettings(endpoint: InferenceEndpointRecord, request: Record<string, unknown>): Record<string, unknown> {
  const configured = object(endpoint.task_settings) ?? {};
  if (request.task_settings !== undefined && !object(request.task_settings)) {
    throw badRequest("Amazon SageMaker [task_settings] must be an object");
  }
  const settings = structuredClone(configured);
  for (const [name, value] of Object.entries(object(request.task_settings) ?? {})) {
    if (value === null) delete settings[name];
    else settings[name] = structuredClone(value);
  }
  return settings;
}

function validateTaskSettingValues(settings: Record<string, unknown>, api: string): void {
  for (const name of COMMON_TASK_SETTINGS) {
    if (settings[name] !== undefined && (typeof settings[name] !== "string" || settings[name].length === 0)) {
      throw badRequest("Amazon SageMaker [task_settings." + name + "] must be a non-empty string");
    }
  }
  if (api === "openai" && settings.user !== undefined && (typeof settings.user !== "string" || settings.user.length === 0)) {
    throw badRequest("Amazon SageMaker OpenAI [task_settings.user] must be a non-empty string");
  }
}

function settingHeaders(endpoint: InferenceEndpointRecord, settings: Record<string, unknown>, streaming: boolean): Record<string, string> {
  const headers: Record<string, string> = {};
  const pairs: Array<[string, unknown]> = [
    ["x-amzn-sagemaker-custom-attributes", settings.custom_attributes],
    ["x-amzn-sagemaker-enable-explanations", streaming ? undefined : settings.enable_explanations],
    ["x-amzn-sagemaker-inference-id", settings.inference_id],
    ["x-amzn-sagemaker-session-id", settings.session_id],
    ["x-amzn-sagemaker-target-variant", settings.target_variant],
    ["x-amzn-sagemaker-inference-component", endpoint.service_settings.inference_component_name],
    ["x-amzn-sagemaker-target-container-hostname", endpoint.service_settings.target_container_hostname],
    ["x-amzn-sagemaker-target-model", streaming ? undefined : endpoint.service_settings.target_model],
  ];
  for (const [name, value] of pairs) {
    if (value !== undefined) headers[name] = requireString(value, "task_settings");
  }
  return headers;
}

function sha256(value: string | Uint8Array): string {
  return createHash("sha256").update(value).digest("hex");
}

function hmac(key: string | Buffer, value: string): Buffer {
  return createHmac("sha256", key).update(value, "utf8").digest();
}

function awsHost(region: string): string {
  if (!/^[a-z0-9]+(?:-[a-z0-9]+)*-[0-9]+$/.test(region)) {
    throw badRequest("Amazon SageMaker [service_settings.region] must be a valid AWS region");
  }
  return "runtime.sagemaker." + region + "." + (region.startsWith("cn-") ? "amazonaws.com.cn" : "amazonaws.com");
}

function signedHeaders(
  endpoint: InferenceEndpointRecord,
  host: string,
  path: string,
  body: string,
  requestHeaders: Record<string, string>,
): Record<string, string> {
  const region = requireString(endpoint.service_settings.region, "service_settings.region");
  const accessKey = requireString(endpoint.service_settings.access_key, "service_settings.access_key");
  const secretKey = requireString(endpoint.service_settings.secret_key, "service_settings.secret_key");
  const now = new Date().toISOString();
  const amzDate = now.slice(0, 4) + now.slice(5, 7) + now.slice(8, 10) + "T"
    + now.slice(11, 13) + now.slice(14, 16) + now.slice(17, 19) + "Z";
  const date = amzDate.slice(0, 8);
  const payloadHash = sha256(body);
  const headers: Record<string, string> = {
    ...requestHeaders,
    host,
    "x-amz-content-sha256": payloadHash,
    "x-amz-date": amzDate,
  };
  const names = Object.keys(headers).map((name) => name.toLowerCase()).sort();
  const canonicalHeaders = names.map((name) => name + ":" + headers[name]!.trim().replace(/\s+/g, " ") + "\n").join("");
  const signedHeaderNames = names.join(";");
  const canonicalRequest = ["POST", path, "", canonicalHeaders, signedHeaderNames, payloadHash].join("\n");
  const scope = date + "/" + region + "/sagemaker/aws4_request";
  const stringToSign = ["AWS4-HMAC-SHA256", amzDate, scope, sha256(canonicalRequest)].join("\n");
  const signingKey = hmac(hmac(hmac(hmac("AWS4" + secretKey, date), region), "sagemaker"), "aws4_request");
  const signature = createHmac("sha256", signingKey).update(stringToSign, "utf8").digest("hex");
  headers.authorization = "AWS4-HMAC-SHA256 Credential=" + accessKey + "/" + scope
    + ", SignedHeaders=" + signedHeaderNames + ", Signature=" + signature;
  return headers;
}

function responseHeaders(response: Response): Record<string, string> {
  const fields: Array<[string, string]> = [
    ["x-amzn-invoked-production-variant", "X-Amzn-Invoked-Production-Variant"],
    ["x-amzn-sagemaker-custom-attributes", "X-elastic-sagemaker-custom-attributes"],
    ["x-amzn-sagemaker-new-session-id", "X-elastic-sagemaker-new-session-id"],
    ["x-amzn-sagemaker-closed-session-id", "X-elastic-sagemaker-closed-session-id"],
  ];
  const result: Record<string, string> = {};
  for (const [source, target] of fields) {
    const value = response.headers.get(source);
    if (value !== null) result[target] = value;
  }
  return result;
}

function awsErrorStatus(response: Response): number {
  const rawType = response.headers.get("x-amzn-errortype") ?? "";
  const type = rawType.split(/[#:]/).at(-1)?.split(".").at(-1);
  const statuses: Record<string, number> = {
    AccessDenied: 403,
    AccessDeniedException: 403,
    InvalidClientTokenId: 403,
    IncompleteSignature: 500,
    RequestExpired: 400,
    ThrottlingException: 429,
    ModelNotReadyException: 429,
    ModelError: 424,
    ValidationError: 400,
    ValidationErrorException: 400,
    ServiceUnavailable: 503,
    InternalFailure: 502,
    InternalDependencyException: 502,
  };
  return statuses[type ?? ""] ?? (response.status >= 500 ? 502 : response.status);
}

function timeoutSignal(timeoutMs: number): AbortSignal | undefined {
  return timeoutMs <= 0 ? undefined : AbortSignal.timeout(Math.max(1, Math.round(timeoutMs)));
}

async function sendRequest(
  endpoint: InferenceEndpointRecord,
  payload: Record<string, unknown>,
  timeoutMs: number,
  streaming = false,
  taskSettings: Record<string, unknown> = object(endpoint.task_settings) ?? {},
): Promise<Response> {
  const region = requireString(endpoint.service_settings.region, "service_settings.region");
  const host = awsHost(region);
  const endpointName = requireString(endpoint.service_settings.endpoint_name, "service_settings.endpoint_name");
  const operation = streaming ? "invocations-response-stream" : "invocations";
  const path = "/endpoints/" + encodeURIComponent(endpointName) + "/" + operation;
  const url = new URL("https://" + host + path);
  const body = JSON.stringify(payload);
  const headers = signedHeaders(endpoint, host, path, body, {
    "content-type": "application/json",
    ...(streaming ? { "x-amzn-sagemaker-accept": "application/json" } : { accept: "application/json" }),
    ...settingHeaders(endpoint, taskSettings, streaming),
  });
  const signal = timeoutSignal(timeoutMs);
  let response: Response;
  try {
    response = await safeHttpRequest(url, {
      method: "POST",
      headers,
      body,
      ...(signal ? { signal } : {}),
    });
  } catch {
    throw new ApiError(502, "inference_exception", "unable to complete request to the Amazon SageMaker inference service");
  }
  if (!response.ok) {
    await response.body?.cancel().catch(() => undefined);
    throw new ApiError(
      awsErrorStatus(response),
      "inference_exception",
      "Amazon SageMaker inference service returned HTTP status [" + response.status + "]",
    );
  }
  if (streaming && !response.body) {
    throw new ApiError(502, "inference_exception", "Amazon SageMaker inference service returned no stream body");
  }
  return response;
}

function elasticPayload(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
): Record<string, unknown> {
  const input = requestInput(request.input, endpoint.task_type);
  const payload: Record<string, unknown> = { input: compactInput(input) };
  if (endpoint.task_type === "text_embedding" || endpoint.task_type === "sparse_embedding") {
    const inputType = request.input_type;
    if (inputType !== undefined && inputType !== null && typeof inputType !== "string") {
      throw badRequest("Amazon SageMaker [input_type] must be a string");
    }
    if (typeof inputType === "string" && inputType.toLowerCase() !== "unspecified") {
      const normalized = inputType.toLowerCase();
      if (!["ingest", "internal_ingest", "search", "internal_search", "classification", "clustering"].includes(normalized)) {
        throw badRequest("Amazon SageMaker [input_type] must be [ingest], [search], [classification], or [clustering]");
      }
      payload.input_type = normalized === "internal_ingest" ? "ingest"
        : normalized === "internal_search" ? "search" : normalized;
    }
  }
  if (endpoint.task_type === "rerank") {
    if (typeof request.query !== "string" || request.query.length === 0) {
      throw badRequest("Amazon SageMaker rerank inference requires [query] as a non-empty string");
    }
    payload.query = request.query;
    if (request.return_documents !== undefined) {
      if (typeof request.return_documents !== "boolean") throw badRequest("Amazon SageMaker [return_documents] must be a boolean");
      payload.return_documents = request.return_documents;
    }
    if (request.top_n !== undefined) {
      if (!Number.isSafeInteger(request.top_n) || (request.top_n as number) <= 0) {
        throw badRequest("Amazon SageMaker [top_n] must be a positive integer");
      }
      payload.top_n = request.top_n;
    }
  }
  const requestSettings = object(request.task_settings);
  if (request.task_settings !== undefined && !requestSettings) {
    throw badRequest("Amazon SageMaker [task_settings] must be an object");
  }
  if (requestSettings && Object.keys(requestSettings).length > 0) payload.task_settings = requestSettings;
  return payload;
}

function openAiEmbeddingPayload(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  settings: Record<string, unknown>,
): Record<string, unknown> {
  const input = requestInput(request.input, endpoint.task_type);
  const payload: Record<string, unknown> = { input: compactInput(input) };
  if (typeof request.query === "string") payload.query = request.query;
  const user = settings.user ?? request.user;
  if (user !== undefined) payload.user = requireString(user, "task_settings.user");
  if (endpoint.service_settings.dimensions !== undefined) payload.dimensions = endpoint.service_settings.dimensions;
  return payload;
}

function openAiCompletionPayload(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  settings: Record<string, unknown>,
  streaming: boolean,
): Record<string, unknown> {
  const input = requestInput(request.input, endpoint.task_type);
  const payload: Record<string, unknown> = {
    messages: input.map((content) => ({ role: "user", content })),
    stream: streaming,
  };
  const user = settings.user ?? request.user;
  if (user !== undefined) payload.user = requireString(user, "task_settings.user");
  return payload;
}

function openAiChatPayload(
  request: Record<string, unknown>,
  settings: Record<string, unknown>,
  streaming: boolean,
): Record<string, unknown> {
  if (!Array.isArray(request.messages) || request.messages.length === 0
    || request.messages.some((entry) => object(entry) === undefined)) {
    throw badRequest("Amazon SageMaker chat_completion inference requires a non-empty [messages] array of objects");
  }
  const payload = structuredClone(request);
  delete payload.task_settings;
  payload.stream = streaming;
  const user = settings.user ?? payload.user;
  if (user !== undefined) payload.user = requireString(user, "task_settings.user");
  return payload;
}

function createPayload(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  streaming = false,
): Record<string, unknown> {
  const api = requireString(endpoint.service_settings.api, "service_settings.api");
  if (api !== "openai" && api !== "elastic") throw badRequest("Amazon SageMaker [service_settings.api] must be [openai] or [elastic]");
  if (!SAGEMAKER_TASK_TYPES.has(endpoint.task_type)) {
    throw badRequest("Amazon SageMaker does not support task type [" + endpoint.task_type + "]");
  }
  const settings = requestTaskSettings(endpoint, request);
  validateTaskSettingValues(settings, api);
  if (api === "openai") {
    const unknownField = Object.keys(settings).find((field) => !COMMON_TASK_SETTINGS.has(field) && field !== "user");
    if (unknownField) throw badRequest("Amazon SageMaker OpenAI [task_settings] do not support [" + unknownField + "]");
  }
  if (api === "elastic") return elasticPayload(endpoint, request);
  if (endpoint.task_type === "text_embedding") return openAiEmbeddingPayload(endpoint, request, settings);
  if (endpoint.task_type === "completion") return openAiCompletionPayload(endpoint, request, settings, streaming);
  if (endpoint.task_type === "chat_completion") return openAiChatPayload(request, settings, streaming);
  throw badRequest("Amazon SageMaker OpenAI API does not support task type [" + endpoint.task_type + "]");
}

function elasticChatCompletionPayload(request: Record<string, unknown>): Record<string, unknown> {
  if (!Array.isArray(request.messages) || request.messages.length === 0
    || request.messages.some((entry) => object(entry) === undefined)) {
    throw badRequest("Amazon SageMaker chat_completion inference requires a non-empty [messages] array of objects");
  }
  const payload = structuredClone(request);
  delete payload.task_settings;
  delete payload.stream;
  return payload;
}

async function responseJson(response: Response): Promise<Record<string, unknown>> {
  try {
    const value = object(await response.json() as unknown);
    if (!value) throw new Error("invalid response");
    return value;
  } catch {
    throw new ApiError(502, "inference_exception", "Amazon SageMaker inference service returned an invalid JSON response");
  }
}

function failResponse(message: string): never {
  throw new ApiError(502, "inference_exception", "Amazon SageMaker inference service returned " + message);
}

function validVector(value: unknown): number[] | undefined {
  if (!Array.isArray(value) || value.some((entry) => typeof entry !== "number" || !Number.isFinite(entry))) return undefined;
  return value as number[];
}

function openAiEmbeddingResult(raw: Record<string, unknown>, inputCount: number): Record<string, unknown> {
  const data = Array.isArray(raw.data)
    ? raw.data.map(object).filter((entry): entry is Record<string, unknown> => entry !== undefined)
    : [];
  if (data.length !== inputCount) failResponse("invalid embeddings");
  const ordered = data.slice().sort((left, right) => Number(left.index ?? 0) - Number(right.index ?? 0));
  const embeddings = ordered.map((entry) => validVector(entry.embedding));
  if (embeddings.some((embedding) => embedding === undefined)) failResponse("invalid embeddings");
  return { text_embedding: embeddings.map((embedding) => ({ embedding })) };
}

function openAiCompletionResult(raw: Record<string, unknown>): Record<string, unknown> {
  const choices = Array.isArray(raw.choices)
    ? raw.choices.map(object).filter((entry): entry is Record<string, unknown> => entry !== undefined)
    : [];
  if (choices.length === 0) failResponse("no completion choices");
  return {
    completion: choices.map((choice) => {
      const message = object(choice.message);
      const result = message?.content ?? choice.text;
      if (typeof result !== "string") failResponse("invalid completion choices");
      return { result };
    }),
  };
}

function elasticResult(endpoint: InferenceEndpointRecord, raw: Record<string, unknown>): Record<string, unknown> {
  let field = endpoint.task_type === "chat_completion" ? "completion" : endpoint.task_type;
  if (endpoint.task_type === "text_embedding") {
    const elementType = endpoint.service_settings.element_type;
    field = elementType === "byte" ? "text_embedding_bytes"
      : elementType === "bit" ? "text_embedding_bits" : "text_embedding";
  }
  const responseRows = raw[field];
  if (!Array.isArray(responseRows) || responseRows.length === 0) {
    failResponse("an invalid " + endpoint.task_type + " response");
  }
  const rows: Record<string, unknown>[] = [];
  for (const value of responseRows as unknown[]) {
    const entry = object(value);
    if (!entry) failResponse("an invalid " + endpoint.task_type + " response");
    rows.push(entry);
  }
  if ((endpoint.task_type === "completion" || endpoint.task_type === "chat_completion")
    && rows.some((entry) => typeof entry.result !== "string")) {
    failResponse("invalid completion results");
  }
  if (endpoint.task_type === "sparse_embedding" && rows.some((entry) => {
    const embedding = object(entry.embedding);
    return typeof entry.is_truncated !== "boolean" || !embedding
      || Object.values(embedding).some((weight) => typeof weight !== "number" || !Number.isFinite(weight));
  })) {
    failResponse("invalid sparse embeddings");
  }
  if (endpoint.task_type === "rerank" && rows.some((entry) =>
    !Number.isSafeInteger(entry.index) || (entry.index as number) < 0
      || typeof entry.relevance_score !== "number" || !Number.isFinite(entry.relevance_score)
      || entry.text !== undefined && typeof entry.text !== "string")) {
    failResponse("invalid reranking results");
  }
  if (endpoint.task_type === "text_embedding") {
    const dimensions = endpoint.service_settings.dimensions;
    if (rows.some((entry) => {
      const vector = validVector(entry.embedding);
      if (!vector) return true;
      if (typeof dimensions === "number" && vector.length !== dimensions) return true;
      return endpoint.service_settings.element_type === "byte" || endpoint.service_settings.element_type === "bit"
        ? vector.some((value) => !Number.isSafeInteger(value) || value < -128 || value > 127)
        : false;
    })) {
      failResponse("invalid text embeddings");
    }
  }
  return raw;
}

export async function executeAmazonSageMakerInference(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<SageMakerResult> {
  const payload = createPayload(endpoint, request);
  const upstream = await sendRequest(endpoint, payload, timeoutMs, false, requestTaskSettings(endpoint, request));
  const raw = await responseJson(upstream);
  let body: Record<string, unknown>;
  if (endpoint.service_settings.api === "elastic") {
    body = elasticResult(endpoint, raw);
  } else if (endpoint.task_type === "text_embedding") {
    body = openAiEmbeddingResult(raw, requestInput(request.input, endpoint.task_type).length);
  } else if (endpoint.task_type === "completion") {
    body = openAiCompletionResult(raw);
  } else if (endpoint.task_type === "chat_completion") {
    if (!Array.isArray(raw.choices) || raw.choices.length === 0) failResponse("no chat completion choices");
    body = raw;
  } else {
    throw badRequest("Amazon SageMaker OpenAI API does not support task type [" + endpoint.task_type + "]");
  }
  return { body, headers: responseHeaders(upstream) };
}

function crc32(value: Uint8Array): number {
  let crc = 0xffffffff;
  for (const byte of value) {
    crc ^= byte;
    for (let bit = 0; bit < 8; bit++) crc = (crc & 1) ? 0xedb88320 ^ (crc >>> 1) : crc >>> 1;
  }
  return (crc ^ 0xffffffff) >>> 0;
}

function eventHeaders(frame: Buffer, headersLength: number): Record<string, unknown> {
  const result: Record<string, unknown> = {};
  let offset = 12;
  const end = offset + headersLength;
  while (offset < end) {
    const nameLength = frame[offset++]!;
    const name = frame.toString("utf8", offset, offset + nameLength);
    offset += nameLength;
    const type = frame[offset++]!;
    if (type === 0) result[name] = true;
    else if (type === 1) result[name] = false;
    else if (type === 2) result[name] = frame.readInt8(offset++);
    else if (type === 3) { result[name] = frame.readInt16BE(offset); offset += 2; }
    else if (type === 4) { result[name] = frame.readInt32BE(offset); offset += 4; }
    else if (type === 5 || type === 8) { result[name] = frame.readBigInt64BE(offset).toString(); offset += 8; }
    else if (type === 6 || type === 7) {
      const length = frame.readUInt16BE(offset);
      offset += 2;
      result[name] = type === 6 ? frame.subarray(offset, offset + length) : frame.toString("utf8", offset, offset + length);
      offset += length;
    } else if (type === 9) {
      result[name] = frame.subarray(offset, offset + 16).toString("hex");
      offset += 16;
    } else {
      throw new Error("invalid AWS EventStream header");
    }
    if (offset > end) throw new Error("invalid AWS EventStream header length");
  }
  if (offset !== end) throw new Error("invalid AWS EventStream header length");
  return result;
}

function eventFrame(frame: Buffer): { type: string; payload: Buffer } {
  const totalLength = frame.readUInt32BE(0);
  const headersLength = frame.readUInt32BE(4);
  if (totalLength !== frame.length || headersLength > totalLength - 16
    || frame.readUInt32BE(8) !== crc32(frame.subarray(0, 8))
    || frame.readUInt32BE(totalLength - 4) !== crc32(frame.subarray(0, totalLength - 4))) {
    throw new Error("invalid AWS EventStream frame");
  }
  const headers = eventHeaders(frame, headersLength);
  return { type: String(headers[":event-type"] ?? ""), payload: frame.subarray(12 + headersLength, totalLength - 4) };
}

async function* sageMakerPayloadParts(body: ReadableStream<Uint8Array>): AsyncGenerator<Uint8Array> {
  const reader = body.getReader();
  let buffer = Buffer.alloc(0);
  let ended = false;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (value) buffer = buffer.length === 0 ? Buffer.from(value) : Buffer.concat([buffer, value]);
      while (buffer.length >= 12) {
        const length = buffer.readUInt32BE(0);
        if (length < 16 || length > 16 * 1024 * 1024) throw new Error("invalid AWS EventStream frame length");
        if (buffer.length < length) break;
        const frame = buffer.subarray(0, length);
        buffer = buffer.subarray(length);
        const event = eventFrame(frame);
        if (event.type === "PayloadPart") {
          let decoded: unknown;
          try {
            decoded = JSON.parse(event.payload.toString("utf8")) as unknown;
          } catch {
            yield event.payload;
            continue;
          }
          const payload = object(decoded);
          if (typeof payload?.Bytes === "string") yield Buffer.from(payload.Bytes, "base64");
          else throw new Error("invalid SageMaker payload part");
        } else if (event.type === "InternalStreamFailure" || event.type === "ModelStreamError") {
          throw new Error("Amazon SageMaker inference stream returned an error event");
        }
      }
      if (done) { ended = true; break; }
    }
    if (buffer.length !== 0) throw new Error("truncated AWS EventStream response");
  } finally {
    if (!ended) await reader.cancel().catch(() => undefined);
    reader.releaseLock();
  }
}

function decodedEventStream(body: ReadableStream<Uint8Array>): ReadableStream<Uint8Array> {
  const iterator = sageMakerPayloadParts(body);
  return new ReadableStream<Uint8Array>({
    async pull(controller) {
      try {
        const next = await iterator.next();
        if (next.done) controller.close();
        else controller.enqueue(next.value);
      } catch (error) {
        controller.error(error);
      }
    },
    async cancel() {
      await iterator.return(undefined);
    },
  });
}

async function streamRequest(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
  chatCompletion: boolean,
): Promise<Response> {
  const payload = chatCompletion && endpoint.service_settings.api === "elastic"
    ? elasticChatCompletionPayload(request)
    : createPayload(endpoint, request, true);
  const upstream = await sendRequest(endpoint, payload, timeoutMs, true, requestTaskSettings(endpoint, request));
  const headers = new Headers(upstream.headers);
  const body = upstream.body ? decodedEventStream(upstream.body) : null;
  return new Response(body, { status: upstream.status, headers });
}

export async function amazonSageMakerCompletionStream(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Response> {
  if (endpoint.task_type !== "completion") throw badRequest("streaming Amazon SageMaker inference requires a [completion] endpoint");
  return streamRequest(endpoint, request, timeoutMs, false);
}

export async function amazonSageMakerChatCompletionStream(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Response> {
  if (endpoint.task_type !== "chat_completion") {
    throw badRequest("streaming Amazon SageMaker inference requires a [chat_completion] endpoint");
  }
  return streamRequest(endpoint, request, timeoutMs, true);
}

export async function* wrapAmazonSageMakerElasticCompletionStream(
  body: ReadableStream<Uint8Array>,
): AsyncGenerator<Uint8Array> {
  const reader = body.getReader();
  const encoder = new TextEncoder();
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      let raw: Record<string, unknown> | undefined;
      try {
        raw = object(JSON.parse(new TextDecoder().decode(value)) as unknown);
      } catch {
        throw new ApiError(502, "inference_exception", "Amazon SageMaker inference service returned an invalid completion stream chunk");
      }
      if (!raw || !Array.isArray(raw.completion)) {
        throw new ApiError(502, "inference_exception", "Amazon SageMaker inference service returned an invalid completion stream chunk");
      }
      yield encoder.encode("event: message\ndata: " + JSON.stringify(raw) + "\n\n");
    }
    yield encoder.encode("event: message\ndata: [DONE]\n\n");
  } finally {
    await reader.cancel().catch(() => undefined);
    reader.releaseLock();
  }
}

export function amazonSageMakerResponseHeaders(source: Response): Record<string, string> {
  return responseHeaders(source);
}

export function validateAmazonSageMakerServiceSettings(taskType: string, settings: Record<string, unknown>): void {
  for (const field of ["access_key", "secret_key", "region", "endpoint_name", "api"]) {
    if (typeof settings[field] !== "string" || settings[field].length === 0) {
      throw badRequest("Amazon SageMaker inference service requires [service_settings." + field + "]");
    }
  }
  const api = settings.api as string;
  if (api !== "openai" && api !== "elastic") {
    throw badRequest("Amazon SageMaker [service_settings.api] must be [openai] or [elastic]");
  }
  const supported = api === "openai" ? OPENAI_TASK_TYPES : ELASTIC_TASK_TYPES;
  if (!supported.has(taskType)) {
    throw badRequest("Amazon SageMaker [task_type] [" + taskType + "] is not supported by the [" + api + "] API");
  }
  awsHost(settings.region as string);
  const endpointName = settings.endpoint_name as string;
  if (endpointName.length > 63 || !/^[a-zA-Z0-9](?:-*[a-zA-Z0-9])*$/.test(endpointName)) {
    throw badRequest("Amazon SageMaker [service_settings.endpoint_name] is invalid");
  }
  const allowed = [
    "access_key", "secret_key", "region", "endpoint_name", "api", "target_model", "target_container_hostname",
    "inference_component_name", "batch_size",
  ];
  if (taskType === "text_embedding") allowed.push("dimensions");
  if (api === "elastic" && taskType === "text_embedding") allowed.push("similarity", "element_type");
  const unknownField = Object.keys(settings).find((field) => !allowed.includes(field));
  if (unknownField) throw badRequest("Amazon SageMaker service settings do not support [" + unknownField + "]");
  for (const field of ["target_model", "target_container_hostname", "inference_component_name"]) {
    if (settings[field] !== undefined && (typeof settings[field] !== "string" || settings[field].length === 0)) {
      throw badRequest("Amazon SageMaker [service_settings." + field + "] must be a non-empty string");
    }
  }
  for (const field of ["dimensions", "batch_size"]) {
    if (settings[field] !== undefined && (!Number.isSafeInteger(settings[field]) || (settings[field] as number) <= 0)) {
      throw badRequest("Amazon SageMaker [service_settings." + field + "] must be a positive integer");
    }
  }
  if (api === "elastic" && taskType === "text_embedding") {
    if (!["cosine", "dot_product", "l2_norm"].includes(String(settings.similarity).toLowerCase())) {
      throw badRequest("Amazon SageMaker [service_settings.similarity] must be [cosine], [dot_product], or [l2_norm]");
    }
    if (!["byte", "float", "bit"].includes(String(settings.element_type).toLowerCase())) {
      throw badRequest("Amazon SageMaker [service_settings.element_type] must be [byte], [float], or [bit]");
    }
  }
}

export function normalizedAmazonSageMakerServiceSettings(
  taskType: string,
  settings: Record<string, unknown>,
): Record<string, unknown> {
  validateAmazonSageMakerServiceSettings(taskType, settings);
  const normalized = structuredClone(settings);
  if (typeof normalized.similarity === "string") normalized.similarity = normalized.similarity.toLowerCase();
  if (typeof normalized.element_type === "string") normalized.element_type = normalized.element_type.toLowerCase();
  return normalized;
}

export function normalizedAmazonSageMakerTaskSettings(
  api: string,
  settings: Record<string, unknown> | undefined,
): Record<string, unknown> | undefined {
  if (settings === undefined) return undefined;
  const allowed = new Set([...COMMON_TASK_SETTINGS, ...(api === "openai" ? ["user"] : [])]);
  const unknownField = Object.keys(settings).find((field) => !allowed.has(field));
  if (unknownField) throw badRequest("Amazon SageMaker [task_settings] do not support [" + unknownField + "]");
  validateTaskSettingValues(settings, api);
  return Object.keys(settings).length === 0 ? undefined : structuredClone(settings);
}
