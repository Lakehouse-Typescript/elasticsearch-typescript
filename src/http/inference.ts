import type { IncomingMessage, ServerResponse } from "node:http";
import { badRequest, conflict, notFound } from "../core/errors.js";
import {
  executeCustomInference,
  executeOpenAiInference,
  openAiChatCompletionStream,
  wrapOpenAiChatCompletionStream,
} from "../core/inference-service.js";
import type { ElasticsearchEngine } from "../core/engine.js";
import type { InferenceEndpointRecord } from "../core/types.js";

const TASK_TYPES = new Set([
  "sparse_embedding", "text_embedding", "rerank", "completion", "chat_completion", "embedding",
  "document_extraction", "decision",
]);
const CUSTOM_TASK_TYPES = new Set(["sparse_embedding", "text_embedding", "rerank", "completion"]);
const OPENAI_TASK_TYPES = new Set(["text_embedding", "embedding", "completion", "chat_completion"]);

interface InferenceHttpHelpers {
  maxRequestBytes: number;
  readJson(request: IncomingMessage, maxBytes: number): Promise<unknown>;
  sendJson(response: ServerResponse, statusCode: number, value: unknown): void;
}

function object(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function responseEndpoint(endpoint: InferenceEndpointRecord): Record<string, unknown> {
  return {
    inference_id: endpoint.inference_id,
    task_type: endpoint.task_type,
    service: endpoint.service,
    service_settings: endpoint.service_settings,
    ...(endpoint.task_settings === undefined ? {} : { task_settings: endpoint.task_settings }),
    ...(endpoint.chunking_settings === undefined ? {} : { chunking_settings: endpoint.chunking_settings }),
  };
}

function mergeObjects(current: Record<string, unknown>, incoming: Record<string, unknown>): Record<string, unknown> {
  const result = structuredClone(current);
  for (const [key, value] of Object.entries(incoming)) {
    const previous = object(result[key]);
    const next = object(value);
    result[key] = previous && next ? mergeObjects(previous, next) : structuredClone(value);
  }
  return result;
}

function validTaskSettings(value: unknown, field: string): Record<string, unknown> | undefined {
  if (value === undefined) return undefined;
  const settings = object(value);
  if (!settings) throw badRequest(`[${field}] must be an object`);
  return settings;
}

function queryBoolean(url: URL, name: string, fallback = false): boolean {
  const value = url.searchParams.get(name);
  if (value === null) return fallback;
  if (value === "true" || value === "1") return true;
  if (value === "false" || value === "0") return false;
  throw badRequest(`[${name}] must be a boolean`);
}

function referencesInference(value: unknown, inferenceId: string): boolean {
  if (Array.isArray(value)) return value.some((entry) => referencesInference(entry, inferenceId));
  const record = object(value);
  if (!record) return false;
  return Object.entries(record).some(([key, entry]) => (key === "inference_id" || key === "model_id") && entry === inferenceId
    || referencesInference(entry, inferenceId));
}

function inferenceTimeout(url: URL, taskType: string): number {
  const raw = url.searchParams.get("timeout");
  if (raw === null) return taskType === "completion" || taskType === "chat_completion" ? 120_000 : 30_000;
  if (raw === "0" || raw === "-1") return 0;
  const match = /^(\d+(?:\.\d+)?)(nanos|micros|ms|s|m|h|d)$/.exec(raw);
  if (!match) throw badRequest("[timeout] must be a valid duration");
  const scales: Record<string, number> = { nanos: 0.000001, micros: 0.001, ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000 };
  return Math.min(2_147_483_647, Number(match[1]) * scales[match[2]!]!);
}

export async function dispatchInferenceRequest(
  engine: ElasticsearchEngine,
  request: IncomingMessage,
  response: ServerResponse,
  method: string,
  url: URL,
  parts: string[],
  helpers: InferenceHttpHelpers,
): Promise<boolean> {
  if (parts[0] !== "_inference") return false;
  const sendJson = helpers.sendJson;

  if (parts.length === 4 && parts[1] === "chat_completion" && parts[3] === "_stream" && method === "POST") {
    const body = object(await helpers.readJson(request, helpers.maxRequestBytes));
    if (!body) throw badRequest("chat_completion inference request body must be an object");
    const endpoint = engine.getInferenceEndpointForExecution(parts[2]!, "chat_completion");
    if (endpoint.service !== "openai") throw badRequest("streaming chat_completion currently requires an [openai] inference endpoint");
    const upstream = await openAiChatCompletionStream(endpoint, body, inferenceTimeout(url, endpoint.task_type));
    response.statusCode = 200;
    response.setHeader("content-type", "text/event-stream; charset=utf-8");
    response.setHeader("cache-control", "no-cache");
    response.setHeader("connection", "keep-alive");
    response.setHeader("x-elastic-product", "Elasticsearch");
    try {
      for await (const chunk of wrapOpenAiChatCompletionStream(upstream.body!)) {
        if (!response.write(chunk)) await new Promise<void>((resolve) => response.once("drain", resolve));
      }
      response.end();
    } catch {
      response.destroy();
    }
    return true;
  }

  if (parts.length === 1 && method === "GET") {
    sendJson(response, 200, { endpoints: engine.getInferenceEndpoints().map(responseEndpoint) });
    return true;
  }

  if (parts[1] === "_region_policy") return false;

  if (parts.length === 3 && (parts[2] === "_all" || parts[2] === "*") && method === "GET") {
    const taskType = parts[1]!;
    if (!TASK_TYPES.has(taskType)) throw badRequest(`[task_type] [${taskType}] is not supported`);
    sendJson(response, 200, { endpoints: engine.getInferenceEndpoints(taskType).map(responseEndpoint) });
    return true;
  }

  if (parts.length === 2 && method === "GET") {
    if (parts[1] === "_all" || parts[1] === "*") {
      sendJson(response, 200, { endpoints: engine.getInferenceEndpoints().map(responseEndpoint) });
      return true;
    }
    const endpoints = engine.getInferenceEndpoints().filter((endpoint) => endpoint.inference_id === parts[1]);
    if (endpoints.length === 0) throw notFound("resource_not_found_exception", `inference endpoint [${parts[1]}] not found`);
    sendJson(response, 200, { endpoints: endpoints.map(responseEndpoint) });
    return true;
  }

  const endpointPath = parts.length === 3 && TASK_TYPES.has(parts[1]!)
    ? { taskType: parts[1]!, inferenceId: parts[2]! }
    : parts.length === 2 ? { inferenceId: parts[1]! } : undefined;
  const updatePath = parts.length === 4 && TASK_TYPES.has(parts[1]!) && parts[3] === "_update"
    ? { taskType: parts[1]!, inferenceId: parts[2]! }
    : parts.length === 3 && parts[2] === "_update" ? { inferenceId: parts[1]! } : undefined;

  if (updatePath && method === "PUT") {
    const body = object(await helpers.readJson(request, helpers.maxRequestBytes));
    if (!body) throw badRequest("inference endpoint update body must be an object");
    const existing = engine.getInferenceEndpointForExecution(updatePath.inferenceId, updatePath.taskType);
    const fullServiceSettings = existing.service_settings;
    const serviceSettings = body.service_settings === undefined
      ? fullServiceSettings
      : mergeObjects(fullServiceSettings, validTaskSettings(body.service_settings, "service_settings")!);
    const taskSettings = body.task_settings === undefined
      ? existing.task_settings
      : mergeObjects(existing.task_settings ?? {}, validTaskSettings(body.task_settings, "task_settings")!);
    const chunkingSettings = body.chunking_settings === undefined
      ? existing.chunking_settings
      : validTaskSettings(body.chunking_settings, "chunking_settings");
    const saved = await engine.saveInferenceEndpoint({
      inference_id: existing.inference_id,
      task_type: existing.task_type,
      service: existing.service,
      service_settings: serviceSettings,
      ...(taskSettings === undefined ? {} : { task_settings: taskSettings }),
      ...(chunkingSettings === undefined ? {} : { chunking_settings: chunkingSettings }),
    });
    sendJson(response, 200, responseEndpoint(saved.endpoint));
    return true;
  }

  if (endpointPath && method === "GET") {
    const endpoint = engine.getInferenceEndpoint(endpointPath.inferenceId, endpointPath.taskType);
    sendJson(response, 200, { endpoints: [responseEndpoint(endpoint)] });
    return true;
  }

  if (endpointPath && method === "PUT") {
    const rawBody = object(await helpers.readJson(request, helpers.maxRequestBytes));
    if (!rawBody) throw badRequest("inference endpoint definition must be an object");
    const body = object(rawBody.inference_config) ?? rawBody;
    const taskTypeValue = endpointPath.taskType ?? body.task_type;
    if (typeof taskTypeValue !== "string" || !TASK_TYPES.has(taskTypeValue)) {
      throw badRequest("inference endpoint requires a supported [task_type]");
    }
    if (endpointPath.taskType && body.task_type !== undefined && body.task_type !== endpointPath.taskType) {
      throw badRequest("[task_type] must match the task type in the request path");
    }
    if (body.service === "custom" && !CUSTOM_TASK_TYPES.has(taskTypeValue)) {
      throw badRequest(`[task_type] [${taskTypeValue}] is not supported by the custom inference service`);
    }
    if (body.service === "openai" && !OPENAI_TASK_TYPES.has(taskTypeValue)) {
      throw badRequest(`[task_type] [${taskTypeValue}] is not supported by the OpenAI inference service`);
    }
    if (body.service !== "custom" && body.service !== "openai") {
      throw badRequest("this inference server currently supports the [custom] and [openai] services");
    }
    const serviceSettings = object(body.service_settings);
    if (!serviceSettings) throw badRequest("[service_settings] must be an object");
    if (body.service === "openai") {
      if (typeof serviceSettings.model_id !== "string" || !serviceSettings.model_id) {
        throw badRequest("OpenAI inference service requires [service_settings.model_id]");
      }
      if (serviceSettings.api_key !== undefined && typeof serviceSettings.api_key !== "string") {
        throw badRequest("OpenAI [service_settings.api_key] must be a string");
      }
      if (serviceSettings.url !== undefined && (typeof serviceSettings.url !== "string" || !/^https?:\/\//i.test(serviceSettings.url))) {
        throw badRequest("OpenAI [service_settings.url] must be an absolute HTTP or HTTPS URL");
      }
    }
    const taskSettings = validTaskSettings(body.task_settings, "task_settings");
    const chunkingSettings = validTaskSettings(body.chunking_settings, "chunking_settings");
    const saved = await engine.saveInferenceEndpoint({
      inference_id: endpointPath.inferenceId,
      task_type: taskTypeValue,
      service: body.service,
      service_settings: serviceSettings,
      ...(taskSettings === undefined ? {} : { task_settings: taskSettings }),
      ...(chunkingSettings === undefined ? {} : { chunking_settings: chunkingSettings }),
    });
    sendJson(response, 200, responseEndpoint(saved.endpoint));
    return true;
  }

  if (endpointPath && method === "DELETE") {
    const endpoint = engine.getInferenceEndpoint(endpointPath.inferenceId, endpointPath.taskType);
    const pipelines = Object.entries(engine.getIngestPipelines())
      .filter(([, pipeline]) => referencesInference(pipeline, endpoint.inference_id))
      .map(([name]) => name);
    const mappingReference = engine.listIndices().some((index) => referencesInference(index.mappings, endpoint.inference_id));
    if (queryBoolean(url, "dry_run")) {
      sendJson(response, 200, { acknowledged: false, pipelines });
      return true;
    }
    const force = queryBoolean(url, "force");
    if ((pipelines.length > 0 || mappingReference) && !force) {
      throw conflict("resource_in_use_exception", `inference endpoint [${endpoint.inference_id}] is referenced by pipelines or mappings`);
    }
    await engine.deleteInferenceEndpoint(endpointPath.inferenceId, endpointPath.taskType);
    sendJson(response, 200, { acknowledged: true, pipelines });
    return true;
  }

  if (endpointPath && method === "POST") {
    const body = object(await helpers.readJson(request, helpers.maxRequestBytes));
    if (!body) throw badRequest("inference request body must be an object");
    const endpoint = engine.getInferenceEndpointForExecution(endpointPath.inferenceId, endpointPath.taskType);
    const timeoutMs = inferenceTimeout(url, endpoint.task_type);
    const result = endpoint.service === "custom"
      ? await executeCustomInference(endpoint, body, timeoutMs)
      : endpoint.service === "openai"
        ? await executeOpenAiInference(endpoint, body, timeoutMs)
        : (() => { throw badRequest(`inference service [${endpoint.service}] is not supported`); })();
    sendJson(response, 200, result);
    return true;
  }

  return false;
}
