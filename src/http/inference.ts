import type { IncomingMessage, ServerResponse } from "node:http";
import { ApiError, badRequest, conflict, notFound } from "../core/errors.js";
import {
  ELASTIC_INFERENCE_TASK_TYPES,
  executeElasticInference,
  executeElasticInferenceStream,
  mergeElasticInferenceTaskSettings,
  normalizedElasticInferenceTaskSettings,
  validateElasticInferenceServiceSettings,
} from "../core/elastic-inference.js";
import {
  executeElserInference,
  normalizedElserTaskSettings,
  validateElserChunkingSettings,
  validateElserServiceSettings,
} from "../core/elser-inference.js";
import {
  ALIBABACLOUD_AI_SEARCH_TASK_TYPES,
  executeAlibabaCloudInference,
  normalizedAlibabaCloudServiceSettings,
  normalizedAlibabaCloudTaskSettings,
  validateAlibabaCloudServiceSettings,
} from "../core/alibabacloud-inference.js";
import {
  AZURE_AI_STUDIO_TASK_TYPES,
  azureAiStudioCompletionStream,
  executeAzureAiStudioInference,
  normalizedAzureAiStudioServiceSettings,
  normalizedAzureAiStudioTaskSettings,
  validateAzureAiStudioServiceSettings,
  wrapAzureAiStudioCompletionStream,
} from "../core/azure-ai-studio-inference.js";
import {
  amazonSageMakerChatCompletionStream,
  amazonSageMakerCompletionStream,
  amazonSageMakerResponseHeaders,
  executeAmazonSageMakerInference,
  normalizedAmazonSageMakerServiceSettings,
  normalizedAmazonSageMakerTaskSettings,
  validateAmazonSageMakerServiceSettings,
  wrapAmazonSageMakerElasticCompletionStream,
} from "../core/amazon-sagemaker-inference.js";
import {
  amazonBedrockChatCompletionStream,
  amazonBedrockCompletionStream,
  executeAmazonBedrockInference,
  wrapAmazonBedrockChatCompletionStream,
  wrapAmazonBedrockCompletionStream,
} from "../core/amazon-bedrock-inference.js";
import {
  executeGoogleAiStudioInference,
  googleAiStudioCompletionStream,
  wrapGoogleAiStudioCompletionStream,
} from "../core/google-ai-studio-inference.js";
import {
  GOOGLE_VERTEX_AI_TASK_TYPES,
  executeGoogleVertexAiInference,
  googleVertexAiChatCompletionStream,
  googleVertexAiCompletionStream,
  normalizedGoogleVertexAiServiceSettings,
  normalizedGoogleVertexAiTaskSettings,
  validateGoogleVertexAiServiceSettings,
  wrapGoogleVertexAiStream,
} from "../core/google-vertex-ai-inference.js";
import {
  WATSONXAI_TASK_TYPES,
  executeWatsonxInference,
  normalizedWatsonxServiceSettings,
  normalizedWatsonxTaskSettings,
  validateWatsonxServiceSettings,
  watsonxChatCompletionStream,
  watsonxCompletionStream,
} from "../core/watsonx-inference.js";
import {
  anthropicChatCompletionStream,
  anthropicCompletionStream,
  cohereCompletionStream,
  executeCohereInference,
  executeAnthropicInference,
  executeCustomInference,
  executeOpenAiInference,
  wrapAnthropicChatCompletionStream,
  wrapAnthropicCompletionStream,
  openAiChatCompletionStream,
  openAiCompletionStream,
  wrapCohereCompletionStream,
  wrapOpenAiChatCompletionStream,
  wrapOpenAiCompletionStream,
} from "../core/inference-service.js";
import type { ElasticsearchEngine } from "../core/engine.js";
import type { InferenceEndpointRecord, InferenceRegionPolicy, SemanticTextVector } from "../core/types.js";

const TASK_TYPES = new Set([
  "sparse_embedding", "text_embedding", "rerank", "completion", "chat_completion", "embedding",
  "document_extraction", "decision",
]);
const CUSTOM_TASK_TYPES = new Set(["sparse_embedding", "text_embedding", "rerank", "completion"]);
const OPENAI_TASK_TYPES = new Set(["text_embedding", "embedding", "completion", "chat_completion"]);
const AI21_TASK_TYPES = new Set(["completion", "chat_completion"]);
const COHERE_TASK_TYPES = new Set(["text_embedding", "rerank", "completion"]);
const ANTHROPIC_TASK_TYPES = new Set(["completion", "chat_completion"]);
const AMAZON_BEDROCK_TASK_TYPES = new Set(["text_embedding", "completion", "chat_completion"]);
const AMAZON_SAGEMAKER_TASK_TYPES = new Set(["text_embedding", "completion", "chat_completion", "sparse_embedding", "rerank"]);
const AMAZON_BEDROCK_PROVIDERS = new Set(["amazontitan", "anthropic", "ai21labs", "cohere", "meta", "mistral"]);
const AZURE_OPENAI_TASK_TYPES = new Set(["text_embedding", "completion", "chat_completion"]);
const DEEPSEEK_TASK_TYPES = new Set(["completion", "chat_completion"]);
const FIREWORKSAI_TASK_TYPES = new Set(["text_embedding", "completion", "chat_completion"]);
const GROQ_TASK_TYPES = new Set(["chat_completion"]);
const NVIDIA_TASK_TYPES = new Set(["text_embedding", "completion", "chat_completion", "rerank"]);
const MISTRAL_TASK_TYPES = new Set(["text_embedding", "completion", "chat_completion"]);
const LLAMA_TASK_TYPES = new Set(["text_embedding", "completion", "chat_completion"]);
const JINAAI_TASK_TYPES = new Set(["text_embedding", "embedding", "rerank"]);
const VOYAGEAI_TASK_TYPES = new Set(["text_embedding", "rerank"]);
const HUGGING_FACE_TASK_TYPES = new Set(["text_embedding", "sparse_embedding", "rerank", "completion", "chat_completion"]);
const GOOGLE_AI_STUDIO_TASK_TYPES = new Set(["text_embedding", "completion"]);
const OPENSHIFT_AI_TASK_TYPES = new Set(["text_embedding", "completion", "chat_completion", "rerank"]);
const CONTEXTUAL_AI_TASK_TYPES = new Set(["rerank"]);
const OPENAI_COMPATIBLE_TASK_TYPES: Record<string, Set<string>> = {
  ai21: AI21_TASK_TYPES,
  deepseek: DEEPSEEK_TASK_TYPES,
  fireworksai: FIREWORKSAI_TASK_TYPES,
  groq: GROQ_TASK_TYPES,
  nvidia: NVIDIA_TASK_TYPES,
  mistral: MISTRAL_TASK_TYPES,
  llama: LLAMA_TASK_TYPES,
  jinaai: JINAAI_TASK_TYPES,
  voyageai: VOYAGEAI_TASK_TYPES,
  hugging_face: HUGGING_FACE_TASK_TYPES,
  azureopenai: AZURE_OPENAI_TASK_TYPES,
  openshift_ai: OPENSHIFT_AI_TASK_TYPES,
  contextualai: CONTEXTUAL_AI_TASK_TYPES,
};
const OPENAI_COMPATIBLE_SETTINGS: Record<string, { required: string[]; optional: string[] }> = {
  ai21: { required: ["model_id"], optional: ["api_key", "rate_limit"] },
  deepseek: { required: ["api_key", "model_id"], optional: ["url"] },
  fireworksai: {
    required: ["api_key", "model_id"],
    optional: ["url", "dimensions", "similarity", "rate_limit"],
  },
  groq: { required: ["model_id"], optional: ["api_key", "rate_limit"] },
  nvidia: {
    required: ["api_key", "model_id"],
    optional: ["url", "max_input_tokens", "similarity", "rate_limit"],
  },
  mistral: {
    required: ["api_key", "model"],
    optional: ["dimensions", "max_input_tokens", "rate_limit", "similarity"],
  },
  llama: {
    required: ["url", "model_id"],
    optional: ["api_key", "dimensions", "max_input_tokens", "rate_limit", "similarity"],
  },
  hugging_face: {
    required: ["api_key", "url"],
    optional: ["model_id", "dimensions", "max_input_tokens", "rate_limit", "similarity"],
  },
  openshift_ai: {
    required: ["url", "api_key"],
    optional: ["model_id", "rate_limit"],
  },
};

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

function mergeJinaAiTaskSettings(
  current: Record<string, unknown> | undefined,
  incoming: Record<string, unknown>,
): Record<string, unknown> | undefined {
  const update = structuredClone(incoming);
  for (const [field, value] of Object.entries(update)) {
    if (value === null) delete update[field];
  }
  const merged = mergeObjects(current ?? {}, update);
  return Object.keys(merged).length === 0 ? undefined : merged;
}

function mergeContextualAiTaskSettings(
  current: Record<string, unknown> | undefined,
  incoming: Record<string, unknown>,
): Record<string, unknown> | undefined {
  const merged = structuredClone(current ?? {});
  for (const [field, value] of Object.entries(incoming)) {
    if (value === null) delete merged[field];
    else merged[field] = structuredClone(value);
  }
  return Object.keys(merged).length === 0 ? undefined : merged;
}

function mergeAlibabaCloudTaskSettings(
  current: Record<string, unknown> | undefined,
  incoming: Record<string, unknown>,
  taskType: string,
): Record<string, unknown> | undefined {
  const merged = structuredClone(current ?? {});
  for (const [field, value] of Object.entries(incoming)) {
    if (value === null) delete merged[field];
    else if (field === "parameters" && object(merged.parameters) && object(value)) {
      merged.parameters = mergeObjects(object(merged.parameters)!, object(value)!);
    } else merged[field] = structuredClone(value);
  }
  return normalizedAlibabaCloudTaskSettings(taskType, merged);
}

function validTaskSettings(value: unknown, field: string): Record<string, unknown> | undefined {
  if (value === undefined) return undefined;
  const settings = object(value);
  if (!settings) throw badRequest(`[${field}] must be an object`);
  return settings;
}

function normalizeRegionPolicy(value: unknown): InferenceRegionPolicy {
  const policy = object(value);
  if (!policy) throw badRequest("[region_policy] must be an object");
  const unknownField = Object.keys(policy).find((field) => field !== "allowed_geos" && field !== "allowed_regions");
  if (unknownField) throw badRequest(`[region_policy] does not support [${unknownField}]`);
  const hasGeos = Object.hasOwn(policy, "allowed_geos");
  const hasRegions = Object.hasOwn(policy, "allowed_regions");
  if (hasGeos === hasRegions) {
    throw badRequest("[region_policy] requires exactly one of [allowed_geos] or [allowed_regions]");
  }
  if (hasGeos) {
    if (!Array.isArray(policy.allowed_geos)
      || policy.allowed_geos.some((geo) => typeof geo !== "string" || geo.trim().length === 0)) {
      throw badRequest("[region_policy.allowed_geos] must be an array of non-empty strings");
    }
    return { allowed_geos: [...new Set(policy.allowed_geos as string[])] };
  }
  if (!Array.isArray(policy.allowed_regions)) {
    throw badRequest("[region_policy.allowed_regions] must be an array of cloud regions");
  }
  const regions = policy.allowed_regions.map((entry) => {
    const region = object(entry);
    if (!region || Object.keys(region).some((field) => field !== "csp" && field !== "region")
      || typeof region.csp !== "string" || region.csp.trim().length === 0
      || typeof region.region !== "string" || region.region.trim().length === 0) {
      throw badRequest("[region_policy.allowed_regions] entries require non-empty [csp] and [region] strings");
    }
    return { csp: region.csp, region: region.region };
  });
  const unique = new Map(regions.map((region) => [`${region.csp}\u0000${region.region}`, region]));
  return { allowed_regions: [...unique.values()] };
}

function validateOpenAiCompatibleSettings(service: string, settings: Record<string, unknown>, taskType?: string): void {
  const definition = OPENAI_COMPATIBLE_SETTINGS[service];
  if (!definition) throw badRequest(`inference service [${service}] is not supported`);
  const optional = service === "openshift_ai"
    ? taskType === "text_embedding"
      ? [...definition.optional, "dimensions", "max_input_tokens", "similarity", "dimensions_set_by_user"]
      : definition.optional
    : service === "hugging_face"
    ? taskType === "text_embedding"
      ? ["dimensions", "max_input_tokens", "rate_limit", "similarity"]
      : taskType === "completion" || taskType === "chat_completion"
        ? ["model_id", "rate_limit"]
          : taskType === "sparse_embedding" ? ["max_input_tokens", "rate_limit"] : ["rate_limit"]
    : service === "mistral" && taskType !== "text_embedding"
    ? ["rate_limit"]
    : service === "llama" && taskType !== "text_embedding"
      ? ["api_key", "rate_limit"]
      : definition.optional;
  for (const field of definition.required) {
    if (typeof settings[field] !== "string" || settings[field].length === 0) {
      throw badRequest(`${service} inference service requires [service_settings.${field}]`);
    }
  }
  for (const field of ["api_key", "model_id", "model"]) {
    if (settings[field] !== undefined && typeof settings[field] !== "string") {
      throw badRequest(`[service_settings.${field}] must be a string`);
    }
  }
  if (service === "openshift_ai" && settings.model_id !== undefined
    && (typeof settings.model_id !== "string" || settings.model_id.length === 0)) {
    throw badRequest("OpenShift AI [service_settings.model_id] must be a non-empty string when provided");
  }
  if (service === "openshift_ai" && settings.dimensions_set_by_user !== undefined
    && typeof settings.dimensions_set_by_user !== "boolean") {
    throw badRequest("OpenShift AI [service_settings.dimensions_set_by_user] must be a boolean");
  }
  const unknownField = Object.keys(settings).find((field) =>
    !definition.required.includes(field) && !optional.includes(field));
  if (unknownField) throw badRequest(`${service} service settings do not support [${unknownField}]`);
  if (settings.url !== undefined) {
    if (typeof settings.url !== "string") throw badRequest(`${service} [service_settings.url] must be an absolute HTTP or HTTPS URL`);
    let url: URL;
    try {
      url = new URL(settings.url);
    } catch {
      throw badRequest(`${service} [service_settings.url] must be an absolute HTTP or HTTPS URL`);
    }
    if (url.protocol !== "http:" && url.protocol !== "https:") {
      throw badRequest(`${service} [service_settings.url] must be an absolute HTTP or HTTPS URL`);
    }
    if (service === "llama" && taskType !== undefined) {
      const requiredPath = taskType === "text_embedding"
        ? "/v1/inference/embeddings"
        : "/v1/openai/v1/chat/completions";
      if (!url.pathname.includes(requiredPath)) {
        throw badRequest(`Llama [service_settings.url] must contain [${requiredPath}] for task type [${taskType}]`);
      }
    }
  }
  for (const field of ["dimensions", "max_input_tokens"]) {
    if (settings[field] !== undefined && (!Number.isSafeInteger(settings[field]) || (settings[field] as number) <= 0)) {
      throw badRequest(`[service_settings.${field}] must be a positive integer`);
    }
  }
  if (service === "hugging_face" && taskType === "sparse_embedding"
    && settings.max_input_tokens !== undefined && settings.max_input_tokens !== 512) {
    throw badRequest("Hugging Face sparse_embedding [max_input_tokens] is fixed at [512]");
  }
  const similarity = service === "openshift_ai" && typeof settings.similarity === "string"
    ? settings.similarity.toLowerCase()
    : settings.similarity;
  if (similarity !== undefined && !["cosine", "dot_product", "l2_norm"].includes(String(similarity))) {
    throw badRequest("[service_settings.similarity] must be [cosine], [dot_product], or [l2_norm]");
  }
  if (settings.rate_limit !== undefined) {
    const rateLimit = object(settings.rate_limit);
    if (!rateLimit || Object.keys(rateLimit).some((field) => field !== "requests_per_minute")
      || !Number.isSafeInteger(rateLimit.requests_per_minute) || (rateLimit.requests_per_minute as number) <= 0) {
      throw badRequest("[service_settings.rate_limit] requires a positive integer [requests_per_minute]");
    }
  }
}

function validateGoogleAiStudioServiceSettings(taskType: string, settings: Record<string, unknown>): void {
  for (const field of ["api_key", "model_id"]) {
    if (typeof settings[field] !== "string" || settings[field].length === 0) {
      throw badRequest(`Google AI Studio requires [service_settings.${field}]`);
    }
  }
  const allowed = taskType === "text_embedding"
    ? ["api_key", "model_id", "max_input_tokens", "dimensions", "similarity", "rate_limit"]
    : ["api_key", "model_id", "rate_limit"];
  const unknownField = Object.keys(settings).find((field) => !allowed.includes(field));
  if (unknownField) throw badRequest(`Google AI Studio [${taskType}] service settings do not support [${unknownField}]`);
  for (const field of ["dimensions", "max_input_tokens"]) {
    if (settings[field] !== undefined && (!Number.isSafeInteger(settings[field]) || (settings[field] as number) <= 0)) {
      throw badRequest(`Google AI Studio [service_settings.${field}] must be a positive integer`);
    }
  }
  if (settings.similarity !== undefined && !["cosine", "dot_product", "l2_norm"].includes(String(settings.similarity))) {
    throw badRequest("Google AI Studio [service_settings.similarity] must be [cosine], [dot_product], or [l2_norm]");
  }
  if (settings.rate_limit !== undefined) {
    const rateLimit = object(settings.rate_limit);
    if (!rateLimit || Object.keys(rateLimit).some((field) => field !== "requests_per_minute")
      || !Number.isSafeInteger(rateLimit.requests_per_minute) || (rateLimit.requests_per_minute as number) <= 0) {
      throw badRequest("Google AI Studio [service_settings.rate_limit] requires a positive integer [requests_per_minute]");
    }
  }
}

function validateAnthropicServiceSettings(settings: Record<string, unknown>): void {
  for (const field of ["api_key", "model_id"]) {
    if (typeof settings[field] !== "string" || settings[field].length === 0) {
      throw badRequest(`Anthropic inference service requires [service_settings.${field}]`);
    }
  }
  const allowed = ["api_key", "model_id", "url", "rate_limit"];
  const unknownField = Object.keys(settings).find((field) => !allowed.includes(field));
  if (unknownField) throw badRequest(`Anthropic service settings do not support [${unknownField}]`);
  if (settings.url !== undefined) {
    if (typeof settings.url !== "string") {
      throw badRequest("Anthropic [service_settings.url] must be an absolute HTTP or HTTPS URL");
    }
    let url: URL;
    try {
      url = new URL(settings.url);
    } catch {
      throw badRequest("Anthropic [service_settings.url] must be an absolute HTTP or HTTPS URL");
    }
    if (url.protocol !== "https:" && url.protocol !== "http:") {
      throw badRequest("Anthropic [service_settings.url] must be an absolute HTTP or HTTPS URL");
    }
  }
  if (settings.rate_limit !== undefined) {
    const rateLimit = object(settings.rate_limit);
    if (!rateLimit || Object.keys(rateLimit).some((field) => field !== "requests_per_minute")
      || !Number.isSafeInteger(rateLimit.requests_per_minute) || (rateLimit.requests_per_minute as number) <= 0) {
      throw badRequest("Anthropic [service_settings.rate_limit] requires a positive integer [requests_per_minute]");
    }
  }
}

function validateContextualAiServiceSettings(taskType: string, settings: Record<string, unknown>): void {
  if (taskType !== "rerank") {
    throw badRequest(`[task_type] [${taskType}] is not supported by the Contextual AI inference service`);
  }
  for (const field of ["api_key", "model_id"]) {
    if (typeof settings[field] !== "string" || settings[field].length === 0) {
      throw badRequest(`Contextual AI inference service requires [service_settings.${field}]`);
    }
  }
  const allowed = ["api_key", "model_id", "rate_limit"];
  const unknownField = Object.keys(settings).find((field) => !allowed.includes(field));
  if (unknownField) throw badRequest(`Contextual AI service settings do not support [${unknownField}]`);
  if (settings.rate_limit !== undefined) {
    const rateLimit = object(settings.rate_limit);
    if (!rateLimit || Object.keys(rateLimit).some((field) => field !== "requests_per_minute")
      || !Number.isSafeInteger(rateLimit.requests_per_minute) || (rateLimit.requests_per_minute as number) <= 0) {
      throw badRequest("Contextual AI [service_settings.rate_limit] requires a positive integer [requests_per_minute]");
    }
  }
}

function validateAmazonBedrockServiceSettings(taskType: string, settings: Record<string, unknown>): void {
  for (const field of ["access_key", "secret_key", "model", "region", "provider"]) {
    if (typeof settings[field] !== "string" || settings[field].length === 0) {
      throw badRequest(`Amazon Bedrock inference service requires [service_settings.${field}]`);
    }
  }
  const provider = String(settings.provider).trim().toLowerCase();
  if (!AMAZON_BEDROCK_PROVIDERS.has(provider)) {
    throw badRequest("Amazon Bedrock [service_settings.provider] must be [amazontitan], [anthropic], [ai21labs], [cohere], [meta], or [mistral]");
  }
  if (!/^[a-z0-9]+(?:-[a-z0-9]+)*-[0-9]+$/.test(settings.region as string)) {
    throw badRequest("Amazon Bedrock [service_settings.region] must be a valid AWS region");
  }
  const embeddingTask = taskType === "text_embedding";
  const allowed = ["access_key", "secret_key", "model", "region", "provider", "rate_limit",
    ...(embeddingTask ? ["max_input_tokens", "similarity"] : [])];
  const unknownField = Object.keys(settings).find((field) => !allowed.includes(field));
  if (unknownField) throw badRequest(`Amazon Bedrock service settings do not support [${unknownField}]`);
  if (embeddingTask && !["amazontitan", "cohere"].includes(provider)) {
    throw badRequest(`Amazon Bedrock provider [${provider}] does not support [text_embedding]`);
  }
  if (settings.max_input_tokens !== undefined
    && (!Number.isSafeInteger(settings.max_input_tokens) || (settings.max_input_tokens as number) <= 0)) {
    throw badRequest("Amazon Bedrock [service_settings.max_input_tokens] must be a positive integer");
  }
  if (settings.similarity !== undefined && !["cosine", "dot_product", "l2_norm"].includes(String(settings.similarity).toLowerCase())) {
    throw badRequest("Amazon Bedrock [service_settings.similarity] must be [cosine], [dot_product], or [l2_norm]");
  }
  if (settings.rate_limit !== undefined) {
    const rateLimit = object(settings.rate_limit);
    if (!rateLimit || Object.keys(rateLimit).some((field) => field !== "requests_per_minute")
      || !Number.isSafeInteger(rateLimit.requests_per_minute) || (rateLimit.requests_per_minute as number) <= 0) {
      throw badRequest("Amazon Bedrock [service_settings.rate_limit] requires a positive integer [requests_per_minute]");
    }
  }
}

function normalizedAmazonBedrockServiceSettings(
  taskType: string,
  settings: Record<string, unknown>,
): Record<string, unknown> {
  const normalized = structuredClone(settings);
  const provider = String(normalized.provider).trim().toLowerCase();
  normalized.provider = provider;
  normalized.rate_limit ??= { requests_per_minute: 240 };
  if (taskType === "text_embedding") {
    if (typeof normalized.similarity === "string") normalized.similarity = normalized.similarity.toLowerCase();
    normalized.similarity ??= provider === "cohere" ? "dot_product" : "cosine";
  }
  return normalized;
}

function normalizedAmazonBedrockTaskSettings(
  taskType: string,
  provider: string,
  taskSettings: Record<string, unknown> | undefined,
): Record<string, unknown> | undefined {
  if (taskSettings === undefined) return undefined;
  const normalized = structuredClone(taskSettings);
  if (taskType === "text_embedding") {
    const unknownField = Object.keys(normalized).find((field) => field !== "truncate");
    if (unknownField) throw badRequest(`Amazon Bedrock [text_embedding] task settings do not support [${unknownField}]`);
    if (normalized.truncate !== undefined) {
      if (provider !== "cohere") throw badRequest("Amazon Bedrock [truncate] is only supported by the [cohere] provider");
      if (typeof normalized.truncate !== "string" || !["none", "start", "end"].includes(normalized.truncate.toLowerCase())) {
        throw badRequest("Amazon Bedrock [task_settings.truncate] must be [NONE], [START], or [END]");
      }
      normalized.truncate = normalized.truncate.toUpperCase();
    }
    return normalized;
  }
  const allowed = ["max_new_tokens", "temperature", "top_k", "top_p"];
  const unknownField = Object.keys(normalized).find((field) => !allowed.includes(field));
  if (unknownField) throw badRequest(`Amazon Bedrock [${taskType}] task settings do not support [${unknownField}]`);
  if (normalized.max_new_tokens !== undefined
    && (!Number.isSafeInteger(normalized.max_new_tokens) || (normalized.max_new_tokens as number) <= 0)) {
    throw badRequest("Amazon Bedrock [task_settings.max_new_tokens] must be a positive integer");
  }
  for (const field of ["temperature", "top_k", "top_p"]) {
    if (normalized[field] !== undefined && (typeof normalized[field] !== "number"
      || !Number.isFinite(normalized[field]) || (normalized[field] as number) < 0 || (normalized[field] as number) > 1)) {
      throw badRequest(`Amazon Bedrock [task_settings.${field}] must be between [0.0] and [1.0]`);
    }
  }
  if (normalized.top_k !== undefined && !["anthropic", "cohere", "mistral"].includes(provider)) {
    throw badRequest(`Amazon Bedrock provider [${provider}] does not support [top_k]`);
  }
  return normalized;
}

function mergeAmazonBedrockTaskSettings(
  current: Record<string, unknown> | undefined,
  incoming: Record<string, unknown>,
): Record<string, unknown> | undefined {
  const merged = structuredClone(current ?? {});
  for (const [field, value] of Object.entries(incoming)) {
    if (value === null) delete merged[field];
    else merged[field] = structuredClone(value);
  }
  return Object.keys(merged).length === 0 ? undefined : merged;
}

function validateAzureOpenAiServiceSettings(taskType: string, settings: Record<string, unknown>): void {
  for (const field of ["resource_name", "deployment_id", "api_version"]) {
    if (typeof settings[field] !== "string" || settings[field].length === 0) {
      throw badRequest(`Azure OpenAI inference service requires [service_settings.${field}]`);
    }
  }
  const allowed = new Set([
    "resource_name", "deployment_id", "api_version", "api_key", "entra_id", "client_secret",
    "client_id", "scopes", "tenant_id", "rate_limit",
  ]);
  if (taskType === "text_embedding") {
    for (const field of ["dimensions", "max_input_tokens", "similarity"]) allowed.add(field);
  }
  const unknownField = Object.keys(settings).find((field) => !allowed.has(field));
  if (unknownField) throw badRequest(`Azure OpenAI service settings do not support [${unknownField}]`);
  const resourceName = settings.resource_name as string;
  if (resourceName.length > 64 || !/^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?$/i.test(resourceName)) {
    throw badRequest("Azure OpenAI [service_settings.resource_name] must be a valid resource name");
  }
  const authFields = ["api_key", "entra_id", "client_secret"]
    .filter((field) => Object.hasOwn(settings, field));
  if (authFields.length !== 1 || typeof settings[authFields[0]!] !== "string" || settings[authFields[0]!] === "") {
    throw badRequest("Azure OpenAI service settings require exactly one of [api_key], [entra_id], or [client_secret]");
  }
  const oauthFields = ["client_id", "scopes", "tenant_id"];
  const hasOauthFields = oauthFields.some((field) => Object.hasOwn(settings, field));
  if (authFields[0] === "client_secret") {
    if (typeof settings.client_id !== "string" || settings.client_id.length === 0
      || typeof settings.tenant_id !== "string" || settings.tenant_id.length === 0
      || !Array.isArray(settings.scopes) || settings.scopes.length === 0
      || settings.scopes.some((scope) => typeof scope !== "string" || scope.length === 0)) {
      throw badRequest("Azure OpenAI [client_secret] authentication requires [client_id], [scopes], and [tenant_id]");
    }
  } else if (hasOauthFields) {
    throw badRequest("Azure OpenAI [client_id], [scopes], and [tenant_id] require [client_secret] authentication");
  }
  for (const field of ["dimensions", "max_input_tokens"]) {
    if (settings[field] !== undefined && (!Number.isSafeInteger(settings[field]) || (settings[field] as number) <= 0)) {
      throw badRequest(`Azure OpenAI [service_settings.${field}] must be a positive integer`);
    }
  }
  if (settings.similarity !== undefined
    && (typeof settings.similarity !== "string" || !["cosine", "dot_product", "l2_norm"].includes(settings.similarity.toLowerCase()))) {
    throw badRequest("Azure OpenAI [service_settings.similarity] must be [cosine], [dot_product], or [l2_norm]");
  }
  if (settings.rate_limit !== undefined) {
    const rateLimit = object(settings.rate_limit);
    if (!rateLimit || Object.keys(rateLimit).some((field) => field !== "requests_per_minute")
      || !Number.isSafeInteger(rateLimit.requests_per_minute) || (rateLimit.requests_per_minute as number) <= 0) {
      throw badRequest("Azure OpenAI [service_settings.rate_limit] requires a positive integer [requests_per_minute]");
    }
  }
}

function normalizedAzureOpenAiServiceSettings(
  taskType: string,
  settings: Record<string, unknown>,
): Record<string, unknown> {
  const normalized = structuredClone(settings);
  normalized.rate_limit ??= { requests_per_minute: taskType === "text_embedding" ? 1_440 : 120 };
  if (typeof normalized.similarity === "string") normalized.similarity = normalized.similarity.toLowerCase();
  return normalized;
}

function normalizedAzureOpenAiTaskSettings(
  taskSettings: Record<string, unknown> | undefined,
): Record<string, unknown> | undefined {
  if (!taskSettings) return undefined;
  const unknownField = Object.keys(taskSettings).find((field) => field !== "user" && field !== "headers");
  if (unknownField) throw badRequest(`Azure OpenAI [task_settings] do not support [${unknownField}]`);
  if (taskSettings.user !== undefined && (typeof taskSettings.user !== "string" || taskSettings.user.length === 0)) {
    throw badRequest("Azure OpenAI [task_settings.user] must be a non-empty string");
  }
  if (taskSettings.headers !== undefined) {
    const headers = object(taskSettings.headers);
    if (!headers) throw badRequest("Azure OpenAI [task_settings.headers] must be an object of string values");
    try {
      for (const [name, value] of Object.entries(headers)) {
        if (typeof value !== "string") throw new Error("header value must be a string");
        new Headers([[name, value]]);
      }
    } catch {
      throw badRequest("Azure OpenAI [task_settings.headers] must contain valid header names and string values");
    }
  }
  return structuredClone(taskSettings);
}

function mergeAzureOpenAiTaskSettings(
  current: Record<string, unknown> | undefined,
  incoming: Record<string, unknown>,
): Record<string, unknown> | undefined {
  const merged = structuredClone(current ?? {});
  for (const [field, value] of Object.entries(incoming)) {
    if (value === null) delete merged[field];
    else merged[field] = structuredClone(value);
  }
  return Object.keys(merged).length === 0 ? undefined : merged;
}

function normalizedAnthropicServiceSettings(settings: Record<string, unknown>): Record<string, unknown> {
  return {
    ...structuredClone(settings),
    rate_limit: settings.rate_limit ?? { requests_per_minute: 50 },
  };
}

function normalizedAnthropicTaskSettings(taskSettings: Record<string, unknown> | undefined): Record<string, unknown> {
  if (!taskSettings) throw badRequest("Anthropic inference requires [task_settings.max_tokens]");
  const allowed = ["max_tokens", "temperature", "top_k", "top_p"];
  const unknownField = Object.keys(taskSettings).find((field) => !allowed.includes(field));
  if (unknownField) throw badRequest(`Anthropic [task_settings] do not support [${unknownField}]`);
  if (!Number.isSafeInteger(taskSettings.max_tokens) || (taskSettings.max_tokens as number) <= 0) {
    throw badRequest("Anthropic [task_settings.max_tokens] must be a positive integer");
  }
  for (const field of ["temperature", "top_p"]) {
    if (taskSettings[field] !== undefined && (typeof taskSettings[field] !== "number" || !Number.isFinite(taskSettings[field]))) {
      throw badRequest(`Anthropic [task_settings.${field}] must be a number`);
    }
  }
  if (taskSettings.top_k !== undefined && !Number.isSafeInteger(taskSettings.top_k)) {
    throw badRequest("Anthropic [task_settings.top_k] must be an integer");
  }
  return structuredClone(taskSettings);
}

function normalizedContextualAiTaskSettings(
  taskSettings: Record<string, unknown> | undefined,
): Record<string, unknown> | undefined {
  if (taskSettings === undefined) return undefined;
  const normalized = structuredClone(taskSettings);
  const allowed = ["instruction", "top_n", "top_k", "return_documents"];
  const unknownField = Object.keys(normalized).find((field) => !allowed.includes(field));
  if (unknownField) throw badRequest(`Contextual AI rerank task settings do not support [${unknownField}]`);
  if (normalized.top_n !== undefined && normalized.top_k !== undefined && normalized.top_n !== normalized.top_k) {
    throw badRequest("Contextual AI [task_settings.top_n] and [task_settings.top_k] must match when both are provided");
  }
  const topN = normalized.top_n ?? normalized.top_k;
  delete normalized.top_k;
  if (topN !== undefined) {
    if (!Number.isSafeInteger(topN) || (topN as number) <= 0) {
      throw badRequest("Contextual AI [task_settings.top_n] must be a positive integer");
    }
    normalized.top_n = topN;
  }
  if (normalized.instruction !== undefined && typeof normalized.instruction !== "string") {
    throw badRequest("Contextual AI [task_settings.instruction] must be a string");
  }
  if (normalized.return_documents !== undefined && typeof normalized.return_documents !== "boolean") {
    throw badRequest("Contextual AI [task_settings.return_documents] must be a boolean");
  }
  return normalized;
}

function validateJinaAiServiceSettings(taskType: string, settings: Record<string, unknown>): void {
  for (const field of ["api_key", "model_id"]) {
    if (typeof settings[field] !== "string" || settings[field].length === 0) {
      throw badRequest(`JinaAI inference service requires [service_settings.${field}]`);
    }
  }
  const embeddingTask = taskType === "embedding" || taskType === "text_embedding";
  const supported = new Set(["api_key", "model_id", "rate_limit"]);
  if (embeddingTask) {
    for (const field of ["dimensions", "max_input_tokens", "embedding_type", "similarity"]) supported.add(field);
  }
  if (taskType === "embedding") supported.add("multimodal_model");
  const unknownField = Object.keys(settings).find((field) => !supported.has(field));
  if (unknownField) throw badRequest(`JinaAI service settings do not support [${unknownField}]`);
  for (const field of ["dimensions", "max_input_tokens"]) {
    if (settings[field] !== undefined && (!Number.isSafeInteger(settings[field]) || (settings[field] as number) <= 0)) {
      throw badRequest(`[service_settings.${field}] must be a positive integer`);
    }
  }
  if (settings.embedding_type !== undefined && (typeof settings.embedding_type !== "string"
    || !["float", "bit", "binary"].includes(settings.embedding_type.toLowerCase()))) {
    throw badRequest("JinaAI [service_settings.embedding_type] must be [float], [bit], or [binary]");
  }
  if (settings.similarity !== undefined && (typeof settings.similarity !== "string"
    || !["cosine", "dot_product", "l2_norm"].includes(settings.similarity.toLowerCase()))) {
    throw badRequest("JinaAI [service_settings.similarity] must be [cosine], [dot_product], or [l2_norm]");
  }
  if (settings.multimodal_model !== undefined && typeof settings.multimodal_model !== "boolean") {
    throw badRequest("JinaAI [service_settings.multimodal_model] must be a boolean");
  }
  if (settings.rate_limit !== undefined) {
    const rateLimit = object(settings.rate_limit);
    if (!rateLimit || Object.keys(rateLimit).some((field) => field !== "requests_per_minute")
      || !Number.isSafeInteger(rateLimit.requests_per_minute) || (rateLimit.requests_per_minute as number) <= 0) {
      throw badRequest("[service_settings.rate_limit] requires a positive integer [requests_per_minute]");
    }
  }
}

function validateVoyageAiServiceSettings(taskType: string, settings: Record<string, unknown>): void {
  for (const field of ["api_key", "model_id"]) {
    if (typeof settings[field] !== "string" || settings[field].length === 0) {
      throw badRequest(`VoyageAI inference service requires [service_settings.${field}]`);
    }
  }
  const supported = new Set(["api_key", "model_id", "rate_limit"]);
  if (taskType === "text_embedding") {
    for (const field of ["dimensions", "max_input_tokens", "embedding_type", "similarity"]) supported.add(field);
  }
  const unknownField = Object.keys(settings).find((field) => !supported.has(field));
  if (unknownField) throw badRequest(`VoyageAI service settings do not support [${unknownField}]`);
  for (const field of ["dimensions", "max_input_tokens"]) {
    if (settings[field] !== undefined && (!Number.isSafeInteger(settings[field]) || (settings[field] as number) <= 0)) {
      throw badRequest(`[service_settings.${field}] must be a positive integer`);
    }
  }
  if (settings.embedding_type !== undefined && (typeof settings.embedding_type !== "string"
    || !["float", "int8", "byte", "bit", "binary"].includes(settings.embedding_type.toLowerCase()))) {
    throw badRequest("VoyageAI [service_settings.embedding_type] must be [float], [int8], [byte], [bit], or [binary]");
  }
  if (settings.similarity !== undefined && (typeof settings.similarity !== "string"
    || !["cosine", "dot_product", "l2_norm"].includes(settings.similarity.toLowerCase()))) {
    throw badRequest("VoyageAI [service_settings.similarity] must be [cosine], [dot_product], or [l2_norm]");
  }
  if (settings.rate_limit !== undefined) {
    const rateLimit = object(settings.rate_limit);
    if (!rateLimit || Object.keys(rateLimit).some((field) => field !== "requests_per_minute")
      || !Number.isSafeInteger(rateLimit.requests_per_minute) || (rateLimit.requests_per_minute as number) <= 0) {
      throw badRequest("[service_settings.rate_limit] requires a positive integer [requests_per_minute]");
    }
  }
}

function validateCohereServiceSettings(taskType: string, settings: Record<string, unknown>): void {
  if (typeof settings.api_key !== "string" || settings.api_key.length === 0) {
    throw badRequest("Cohere inference service requires [service_settings.api_key]");
  }
  if (settings.model_id === undefined && settings.model === undefined) {
    throw badRequest("Cohere inference service requires [service_settings.model_id]");
  }
  for (const field of ["model_id", "model"]) {
    if (settings[field] !== undefined && (typeof settings[field] !== "string" || settings[field].length === 0)) {
      throw badRequest(`Cohere [service_settings.${field}] must be a non-empty string`);
    }
  }
  const supported = new Set(["api_key", "model_id", "model", "url", "rate_limit"]);
  if (taskType === "text_embedding") {
    supported.add("embedding_type");
    supported.add("similarity");
  }
  const unknownField = Object.keys(settings).find((field) => !supported.has(field));
  if (unknownField) throw badRequest(`Cohere service settings do not support [${unknownField}]`);
  if (settings.url !== undefined) {
    if (typeof settings.url !== "string") throw badRequest("Cohere [service_settings.url] must be an absolute HTTP or HTTPS URL");
    let url: URL;
    try {
      url = new URL(settings.url);
    } catch {
      throw badRequest("Cohere [service_settings.url] must be an absolute HTTP or HTTPS URL");
    }
    if (url.protocol !== "http:" && url.protocol !== "https:") {
      throw badRequest("Cohere [service_settings.url] must be an absolute HTTP or HTTPS URL");
    }
  }
  if (settings.embedding_type !== undefined && (typeof settings.embedding_type !== "string"
    || !["float", "int8", "byte", "binary", "bit"].includes(settings.embedding_type.toLowerCase()))) {
    throw badRequest("Cohere [service_settings.embedding_type] must be [float], [int8], [byte], [binary], or [bit]");
  }
  if (settings.similarity !== undefined && !["cosine", "dot_product", "l2_norm"].includes(String(settings.similarity))) {
    throw badRequest("Cohere [service_settings.similarity] must be [cosine], [dot_product], or [l2_norm]");
  }
  if (settings.rate_limit !== undefined) {
    const rateLimit = object(settings.rate_limit);
    if (!rateLimit || Object.keys(rateLimit).some((field) => field !== "requests_per_minute")
      || !Number.isSafeInteger(rateLimit.requests_per_minute) || (rateLimit.requests_per_minute as number) <= 0) {
      throw badRequest("[service_settings.rate_limit] requires a positive integer [requests_per_minute]");
    }
  }
}

function normalizedServiceSettings(
  service: string,
  taskType: string,
  settings: Record<string, unknown>,
): Record<string, unknown> {
  const normalized = structuredClone(settings);
  const defaults: Record<string, number> = {
    ai21: 200,
    fireworksai: 6_000,
    groq: 1_000,
    nvidia: 3_000,
    mistral: 240,
    llama: 3_000,
    jinaai: 2_000,
    voyageai: 2_000,
    openshift_ai: 3_000,
    hugging_face: 3_000,
    googleaistudio: 360,
    cohere: 10_000,
    contextualai: 1_000,
    "alibabacloud-ai-search": 1_000,
  };
  if (service === "openai") {
    defaults.openai = taskType === "text_embedding" || taskType === "embedding" ? 3_000 : 500;
  }
  if (normalized.rate_limit === undefined && defaults[service] !== undefined) {
    normalized.rate_limit = { requests_per_minute: defaults[service] };
  }
  if (service === "fireworksai") {
    normalized.url ??= taskType === "text_embedding"
      ? "https://api.fireworks.ai/inference/v1/embeddings"
      : "https://api.fireworks.ai/inference/v1/chat/completions";
    if (taskType === "text_embedding") normalized.similarity ??= "cosine";
  }
  if (service === "hugging_face" && taskType === "sparse_embedding") normalized.max_input_tokens ??= 512;
  if (service === "openshift_ai" && taskType === "text_embedding") {
    if (typeof normalized.similarity === "string") normalized.similarity = normalized.similarity.toLowerCase();
    normalized.similarity ??= "dot_product";
    normalized.dimensions_set_by_user = normalized.dimensions !== undefined;
  }
  if (service === "cohere" && taskType === "text_embedding") normalized.embedding_type ??= "float";
  return normalized;
}

function normalizedGoogleAiStudioServiceSettings(
  taskType: string,
  settings: Record<string, unknown>,
): Record<string, unknown> {
  const normalized = normalizedServiceSettings("googleaistudio", taskType, settings);
  if (taskType === "text_embedding") normalized.similarity ??= "dot_product";
  return normalized;
}

function normalizedGoogleAiStudioTaskSettings(
  taskSettings: Record<string, unknown> | undefined,
): Record<string, unknown> | undefined {
  if (taskSettings === undefined) return undefined;
  if (Object.keys(taskSettings).length > 0) throw badRequest("Google AI Studio does not support [task_settings]");
  return taskSettings;
}

function normalizedJinaAiServiceSettings(
  taskType: string,
  settings: Record<string, unknown>,
): Record<string, unknown> {
  const normalized = structuredClone(settings);
  const embeddingTask = taskType === "embedding" || taskType === "text_embedding";
  if (embeddingTask) {
    const embeddingType = typeof normalized.embedding_type === "string"
      ? normalized.embedding_type.toLowerCase()
      : "float";
    normalized.embedding_type = embeddingType;
    if (typeof normalized.similarity === "string") normalized.similarity = normalized.similarity.toLowerCase();
    normalized.similarity ??= embeddingType === "float" ? "dot_product" : "l2_norm";
  }
  if (taskType === "embedding") normalized.multimodal_model ??= true;
  return normalizedServiceSettings("jinaai", taskType, normalized);
}

function normalizedVoyageAiServiceSettings(
  taskType: string,
  settings: Record<string, unknown>,
): Record<string, unknown> {
  const normalized = structuredClone(settings);
  if (taskType === "text_embedding") {
    const embeddingType = typeof normalized.embedding_type === "string"
      ? normalized.embedding_type.toLowerCase()
      : "float";
    normalized.embedding_type = embeddingType;
    if (typeof normalized.similarity === "string") normalized.similarity = normalized.similarity.toLowerCase();
    normalized.similarity ??= "dot_product";
  }
  return normalizedServiceSettings("voyageai", taskType, normalized);
}

function normalizedCohereServiceSettings(
  taskType: string,
  settings: Record<string, unknown>,
): Record<string, unknown> {
  const normalized = structuredClone(settings);
  normalized.model_id ??= normalized.model;
  delete normalized.model;
  if (typeof normalized.embedding_type === "string") normalized.embedding_type = normalized.embedding_type.toLowerCase();
  if (typeof normalized.similarity === "string") normalized.similarity = normalized.similarity.toLowerCase();
  return normalizedServiceSettings("cohere", taskType, normalized);
}

function normalizedNvidiaTaskSettings(
  service: string,
  taskType: string,
  taskSettings: Record<string, unknown> | undefined,
): Record<string, unknown> | undefined {
  if (service !== "nvidia" || taskSettings === undefined) return taskSettings;
  if (taskType !== "text_embedding") {
    if (Object.keys(taskSettings).length > 0) {
      throw badRequest("NVIDIA [task_settings] apply only to [text_embedding] endpoints");
    }
    return taskSettings;
  }
  const unknownField = Object.keys(taskSettings).find((field) => field !== "input_type" && field !== "truncate");
  if (unknownField) throw badRequest(`NVIDIA [task_settings] do not support [${unknownField}]`);
  if (taskSettings.input_type !== undefined && (typeof taskSettings.input_type !== "string"
    || !["ingest", "search"].includes(taskSettings.input_type.toLowerCase()))) {
    throw badRequest("NVIDIA [task_settings.input_type] must be [ingest] or [search]");
  }
  if (taskSettings.truncate !== undefined && (typeof taskSettings.truncate !== "string"
    || !["end", "none", "start"].includes(taskSettings.truncate.toLowerCase()))) {
    throw badRequest("NVIDIA [task_settings.truncate] must be [END], [NONE], or [START]");
  }
  return taskSettings;
}

function normalizedHuggingFaceTaskSettings(
  taskType: string,
  taskSettings: Record<string, unknown> | undefined,
): Record<string, unknown> | undefined {
  if (taskSettings === undefined) return undefined;
  if (taskType !== "rerank") {
    if (taskType !== "completion" && taskType !== "chat_completion" && Object.keys(taskSettings).length > 0) {
      throw badRequest(`Hugging Face [${taskType}] task settings are not supported`);
    }
    return taskSettings;
  }
  const unknownField = Object.keys(taskSettings).find((field) => field !== "top_n" && field !== "return_documents");
  if (unknownField) throw badRequest(`Hugging Face rerank task settings do not support [${unknownField}]`);
  if (taskSettings.top_n !== undefined && (!Number.isSafeInteger(taskSettings.top_n) || (taskSettings.top_n as number) <= 0)) {
    throw badRequest("Hugging Face [task_settings.top_n] must be a positive integer");
  }
  if (taskSettings.return_documents !== undefined && typeof taskSettings.return_documents !== "boolean") {
    throw badRequest("Hugging Face [task_settings.return_documents] must be a boolean");
  }
  return taskSettings;
}

function normalizedOpenShiftAiTaskSettings(
  taskType: string,
  taskSettings: Record<string, unknown> | undefined,
): Record<string, unknown> | undefined {
  if (taskSettings === undefined) return undefined;
  const normalized = structuredClone(taskSettings);
  const allowed = taskType === "rerank" ? ["top_n", "return_documents"] : [];
  const unknownField = Object.keys(normalized).find((field) => !allowed.includes(field));
  if (unknownField) throw badRequest(`OpenShift AI [${taskType}] task settings do not support [${unknownField}]`);
  if (normalized.top_n !== undefined && (!Number.isSafeInteger(normalized.top_n) || (normalized.top_n as number) <= 0)) {
    throw badRequest("OpenShift AI [task_settings.top_n] must be a positive integer");
  }
  if (normalized.return_documents !== undefined && typeof normalized.return_documents !== "boolean") {
    throw badRequest("OpenShift AI [task_settings.return_documents] must be a boolean");
  }
  return normalized;
}

function normalizedCohereTaskSettings(
  taskType: string,
  taskSettings: Record<string, unknown> | undefined,
): Record<string, unknown> | undefined {
  if (taskSettings === undefined) return undefined;
  const normalized = structuredClone(taskSettings);
  const allowed = taskType === "text_embedding"
    ? ["input_type", "truncate"]
    : taskType === "rerank" ? ["top_n", "return_documents", "max_chunks_per_doc"] : [];
  const unknownField = Object.keys(normalized).find((field) => !allowed.includes(field));
  if (unknownField) throw badRequest(`Cohere [${taskType}] task settings do not support [${unknownField}]`);
  if (taskType === "text_embedding") {
    if (normalized.input_type !== undefined) {
      if (typeof normalized.input_type !== "string"
        || !["ingest", "search", "classification", "clustering", "internal_ingest", "internal_search"]
          .includes(normalized.input_type.toLowerCase())) {
        throw badRequest("Cohere [task_settings.input_type] must be [ingest], [search], [classification], or [clustering]");
      }
      normalized.input_type = normalized.input_type.toLowerCase();
    }
    if (normalized.truncate !== undefined) {
      if (typeof normalized.truncate !== "string" || !["none", "start", "end"].includes(normalized.truncate.toLowerCase())) {
        throw badRequest("Cohere [task_settings.truncate] must be [NONE], [START], or [END]");
      }
      normalized.truncate = normalized.truncate.toUpperCase();
    }
  }
  if (taskType === "rerank") {
    for (const field of ["top_n", "max_chunks_per_doc"]) {
      if (normalized[field] !== undefined && (!Number.isSafeInteger(normalized[field]) || (normalized[field] as number) <= 0)) {
        throw badRequest(`Cohere [task_settings.${field}] must be a positive integer`);
      }
    }
    if (normalized.return_documents !== undefined && typeof normalized.return_documents !== "boolean") {
      throw badRequest("Cohere [task_settings.return_documents] must be a boolean");
    }
  }
  return normalized;
}

function normalizedJinaAiTaskSettings(
  taskType: string,
  taskSettings: Record<string, unknown> | undefined,
): Record<string, unknown> | undefined {
  if (taskSettings === undefined) return undefined;
  const normalized = structuredClone(taskSettings);
  const embeddingTask = taskType === "embedding" || taskType === "text_embedding";
  const allowed = embeddingTask ? ["input_type", "late_chunking"] : ["top_n", "return_documents"];
  const unknownField = Object.keys(normalized).find((field) => !allowed.includes(field));
  if (unknownField) throw badRequest(`JinaAI [${taskType}] task settings do not support [${unknownField}]`);
  if (embeddingTask) {
    if (normalized.input_type !== undefined) {
      const inputType = typeof normalized.input_type === "string" ? normalized.input_type.toLowerCase() : "";
      if (!["ingest", "search", "classification", "clustering", "internal_ingest", "internal_search"].includes(inputType)) {
        throw badRequest("JinaAI [task_settings.input_type] must be [ingest], [search], [classification], or [clustering]");
      }
      normalized.input_type = inputType;
    }
    if (normalized.late_chunking !== undefined && typeof normalized.late_chunking !== "boolean") {
      throw badRequest("JinaAI [task_settings.late_chunking] must be a boolean");
    }
  } else {
    if (normalized.top_n !== undefined && (!Number.isSafeInteger(normalized.top_n) || (normalized.top_n as number) <= 0)) {
      throw badRequest("JinaAI [task_settings.top_n] must be a positive integer");
    }
    if (normalized.return_documents !== undefined && typeof normalized.return_documents !== "boolean") {
      throw badRequest("JinaAI [task_settings.return_documents] must be a boolean");
    }
  }
  return normalized;
}

function normalizedVoyageAiTaskSettings(
  taskType: string,
  taskSettings: Record<string, unknown> | undefined,
): Record<string, unknown> | undefined {
  if (taskSettings === undefined) return undefined;
  const normalized = structuredClone(taskSettings);
  const allowed = taskType === "text_embedding"
    ? ["input_type", "truncation"]
    : ["top_k", "return_documents", "truncation"];
  const unknownField = Object.keys(normalized).find((field) => !allowed.includes(field));
  if (unknownField) throw badRequest(`VoyageAI [${taskType}] task settings do not support [${unknownField}]`);
  if (taskType === "text_embedding" && normalized.input_type !== undefined) {
    const inputType = typeof normalized.input_type === "string" ? normalized.input_type.toLowerCase() : "";
    if (!["ingest", "search", "internal_ingest", "internal_search"].includes(inputType)) {
      throw badRequest("VoyageAI [task_settings.input_type] must be [ingest] or [search]");
    }
    normalized.input_type = inputType;
  }
  if (taskType === "rerank" && normalized.top_k !== undefined
    && (!Number.isSafeInteger(normalized.top_k) || (normalized.top_k as number) <= 0)) {
    throw badRequest("VoyageAI [task_settings.top_k] must be a positive integer");
  }
  if (normalized.truncation !== undefined && typeof normalized.truncation !== "boolean") {
    throw badRequest("VoyageAI [task_settings.truncation] must be a boolean");
  }
  if (normalized.return_documents !== undefined && typeof normalized.return_documents !== "boolean") {
    throw badRequest("VoyageAI [task_settings.return_documents] must be a boolean");
  }
  return normalized;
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

function inferenceTimeout(url: URL, taskType: string, defaultTimeoutMs?: number): number {
  const raw = url.searchParams.get("timeout");
  if (raw === null) return defaultTimeoutMs ?? (taskType === "completion" || taskType === "chat_completion" ? 120_000 : 30_000);
  if (raw === "0" || raw === "-1") return 0;
  const match = /^(\d+(?:\.\d+)?)(nanos|micros|ms|s|m|h|d)$/.exec(raw);
  if (!match) throw badRequest("[timeout] must be a valid duration");
  const scales: Record<string, number> = { nanos: 0.000001, micros: 0.001, ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000 };
  return Math.min(2_147_483_647, Number(match[1]) * scales[match[2]!]!);
}

interface InferenceEndpointExecutionResult {
  body: Record<string, unknown>;
  headers?: Record<string, string>;
}

async function executeInferenceEndpoint(
  engine: ElasticsearchEngine,
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<InferenceEndpointExecutionResult> {
  if (endpoint.service === "elser") {
    return { body: await executeElserInference(endpoint, request, timeoutMs) };
  }
  if (endpoint.service === "elastic") {
    return { body: await executeElasticInference(endpoint, request, timeoutMs, engine.getInferenceRegionPolicy()) };
  }
  if (endpoint.service === "amazon_sagemaker") {
    const result = await executeAmazonSageMakerInference(endpoint, request, timeoutMs);
    return { body: result.body, headers: result.headers };
  }
  const body = endpoint.service === "custom"
    ? await executeCustomInference(endpoint, request, timeoutMs)
    : endpoint.service === "alibabacloud-ai-search"
      ? await executeAlibabaCloudInference(endpoint, request, timeoutMs)
    : endpoint.service === "googleaistudio"
      ? await executeGoogleAiStudioInference(endpoint, request, timeoutMs)
    : endpoint.service === "googlevertexai"
      ? await executeGoogleVertexAiInference(endpoint, request, timeoutMs)
    : endpoint.service === "watsonxai"
      ? await executeWatsonxInference(endpoint, request, timeoutMs)
    : endpoint.service === "azureaistudio"
      ? await executeAzureAiStudioInference(endpoint, request, timeoutMs)
    : endpoint.service === "cohere"
      ? await executeCohereInference(endpoint, request, timeoutMs)
    : endpoint.service === "anthropic"
      ? await executeAnthropicInference(endpoint, request, timeoutMs)
    : endpoint.service === "amazonbedrock"
      ? await executeAmazonBedrockInference(endpoint, request, timeoutMs)
    : OPENAI_COMPATIBLE_TASK_TYPES[endpoint.service] !== undefined || endpoint.service === "openai"
      ? await executeOpenAiInference(endpoint, request, timeoutMs)
      : (() => { throw badRequest(`inference service [${endpoint.service}] is not supported`); })();
  return { body };
}

export async function executeEsqlTextEmbedding(
  engine: ElasticsearchEngine,
  inferenceId: string,
  input: string,
  timeoutMs: number,
): Promise<number[]> {
  return (await executeSemanticTextEmbeddings(engine, inferenceId, [input], "unspecified", timeoutMs))[0]!;
}

export async function executeEsqlEmbedding(
  engine: ElasticsearchEngine,
  inferenceId: string,
  inputType: "text" | "image" | "audio" | "video" | "pdf",
  input: string,
  timeoutMs: number,
): Promise<number[]> {
  const endpoint = engine.getInferenceEndpoint(inferenceId);
  if (endpoint.task_type !== "embedding") {
    throw badRequest("ES|QL EMBEDDING requires an inference endpoint configured for the [embedding] task");
  }
  const vectors = await executeSemanticEmbeddingInference(
    engine,
    inferenceId,
    [{ content: { type: inputType, value: input } }],
    "unspecified",
    timeoutMs,
  );
  return vectors[0]!;
}

export async function executeEsqlDenseVector(
  engine: ElasticsearchEngine,
  inferenceId: string,
  inputType: "text" | "image",
  inputs: string[],
  timeoutMs: number,
): Promise<number[][]> {
  const endpoint = engine.getInferenceEndpoint(inferenceId);
  if (inputType === "text" && endpoint.task_type === "text_embedding") {
    return executeSemanticTextEmbeddings(engine, inferenceId, inputs, "ingest", timeoutMs);
  }
  if (endpoint.task_type !== "embedding") {
    throw badRequest(`DENSE_VECTOR requires an [embedding] endpoint for [${inputType}] input`);
  }
  return executeSemanticEmbeddingInference(
    engine,
    inferenceId,
    inputs.map((value) => ({
      content: inputType === "text"
        ? { type: "text", format: "text", value }
        : { type: "image", format: "base64", value },
    })),
    "ingest",
    timeoutMs,
  );
}

export async function executeSemanticTextEmbeddings(
  engine: ElasticsearchEngine,
  inferenceId: string,
  inputs: string[],
  inputType: "ingest" | "search" | "unspecified",
  timeoutMs: number,
): Promise<number[][]> {
  const registered = engine.getInferenceEndpoints("text_embedding").some(({ inference_id }) => inference_id === inferenceId);
  if (!registered) throw notFound("resource_not_found_exception", `inference endpoint [${inferenceId}] not found`);
  const endpoint = engine.getInferenceEndpointForExecution(inferenceId, "text_embedding");
  const { body } = await executeInferenceEndpoint(engine, endpoint, { input: inputs, input_type: inputType }, timeoutMs);
  const response = Array.isArray(body.text_embedding) ? body.text_embedding
    : Array.isArray(body.text_embedding_bytes) ? body.text_embedding_bytes
      : Array.isArray(body.text_embedding_bits) ? body.text_embedding_bits : [];
  if (response.length !== inputs.length) {
    throw new ApiError(502, "inference_exception", "text_embedding inference service returned an unexpected number of dense vectors");
  }
  return response.map((item) => {
    const embedding = object(item)?.embedding;
    if (!Array.isArray(embedding) || embedding.length === 0
      || embedding.some((value) => typeof value !== "number" || !Number.isFinite(value))) {
      throw new ApiError(502, "inference_exception", "text_embedding inference service returned no dense vector");
    }
    return embedding as number[];
  });
}

export async function executeSemanticTextInference(
  engine: ElasticsearchEngine,
  inferenceId: string,
  inputs: string[],
  inputType: "ingest" | "search",
  timeoutMs: number,
): Promise<SemanticTextVector[]> {
  const endpoint = engine.getInferenceEndpoint(inferenceId);
  if (endpoint.task_type === "embedding") {
    return executeSemanticEmbeddingInference(
      engine,
      inferenceId,
      inputs.map((value) => ({ content: { type: "text", format: "text", value } })),
      inputType,
      timeoutMs,
    );
  }
  if (endpoint.task_type === "text_embedding") {
    return executeSemanticTextEmbeddings(engine, inferenceId, inputs, inputType, timeoutMs);
  }
  if (endpoint.task_type !== "sparse_embedding") {
    throw badRequest(`semantic_text inference endpoint [${inferenceId}] requires [embedding], [text_embedding], or [sparse_embedding]`);
  }
  const executableEndpoint = engine.getInferenceEndpointForExecution(inferenceId, "sparse_embedding");
  const { body } = await executeInferenceEndpoint(engine, executableEndpoint, { input: inputs, input_type: inputType }, timeoutMs);
  const response = Array.isArray(body.sparse_embedding) ? body.sparse_embedding : [];
  if (response.length !== inputs.length) {
    throw new ApiError(502, "inference_exception", "sparse_embedding inference service returned an unexpected number of vectors");
  }
  return response.map((item) => {
    const embedding = object(item)?.embedding;
    const sparse = object(embedding);
    if (!sparse || Object.keys(sparse).length === 0
      || Object.values(sparse).some((weight) => typeof weight !== "number" || !Number.isFinite(weight))) {
      throw new ApiError(502, "inference_exception", "sparse_embedding inference service returned an invalid sparse vector");
    }
    return sparse as Record<string, number>;
  });
}

export async function executeSemanticEmbeddingInference(
  engine: ElasticsearchEngine,
  inferenceId: string,
  inputs: unknown[],
  inputType: "ingest" | "search" | "unspecified",
  timeoutMs: number,
): Promise<number[][]> {
  const endpoint = engine.getInferenceEndpoint(inferenceId);
  if (endpoint.task_type !== "embedding") {
    throw badRequest(`semantic inference endpoint [${inferenceId}] requires the [embedding] task type`);
  }
  const executableEndpoint = engine.getInferenceEndpointForExecution(inferenceId, "embedding");
  const { body } = await executeInferenceEndpoint(
    engine,
    executableEndpoint,
    { input: inputs, input_type: inputType },
    timeoutMs,
  );
  const response = Array.isArray(body.embeddings) ? body.embeddings : [];
  if (response.length !== inputs.length) {
    throw new ApiError(502, "inference_exception", "embedding inference service returned an unexpected number of dense vectors");
  }
  return response.map((item) => {
    const embedding = object(item)?.embedding;
    if (!Array.isArray(embedding) || embedding.length === 0
      || embedding.some((value) => typeof value !== "number" || !Number.isFinite(value))) {
      throw new ApiError(502, "inference_exception", "embedding inference service returned an invalid dense vector");
    }
    return embedding as number[];
  });
}

export async function executeEsqlRerank(
  engine: ElasticsearchEngine,
  inferenceId: string,
  query: string,
  input: string[],
  timeoutMs: number,
): Promise<{ rerank: Array<{ index: number; relevance_score: number }> }> {
  const registered = engine.getInferenceEndpoints("rerank").some(({ inference_id }) => inference_id === inferenceId);
  const defaultModels: Record<string, string> = {
    ".rerank-v1-elasticsearch": ".rerank-v1",
    ".jina-reranker-v3": "jina-reranker-v3",
  };
  const endpoint = registered
    ? engine.getInferenceEndpointForExecution(inferenceId, "rerank")
    : defaultModels[inferenceId]
      ? {
        inference_id: inferenceId,
        task_type: "rerank",
        service: "elastic",
        service_settings: { model_id: defaultModels[inferenceId]! },
        encrypted_service_settings: "",
        created_at: 0,
      }
      : undefined;
  if (!endpoint) throw notFound("resource_not_found_exception", `inference endpoint [${inferenceId}] not found`);

  const request = { query, input };
  let result: Record<string, unknown>;
  if (endpoint.service === "elastic") {
    result = await executeElasticInference(endpoint, request, timeoutMs, engine.getInferenceRegionPolicy());
  } else if (endpoint.service === "amazon_sagemaker") {
    result = (await executeAmazonSageMakerInference(endpoint, request, timeoutMs)).body;
  } else if (endpoint.service === "custom") {
    result = await executeCustomInference(endpoint, request, timeoutMs);
  } else if (endpoint.service === "alibabacloud-ai-search") {
    result = await executeAlibabaCloudInference(endpoint, request, timeoutMs);
  } else if (endpoint.service === "googlevertexai") {
    result = await executeGoogleVertexAiInference(endpoint, request, timeoutMs);
  } else if (endpoint.service === "watsonxai") {
    result = await executeWatsonxInference(endpoint, request, timeoutMs);
  } else if (endpoint.service === "azureaistudio") {
    result = await executeAzureAiStudioInference(endpoint, request, timeoutMs);
  } else if (endpoint.service === "cohere") {
    result = await executeCohereInference(endpoint, request, timeoutMs);
  } else if (OPENAI_COMPATIBLE_TASK_TYPES[endpoint.service] !== undefined || endpoint.service === "openai") {
    result = await executeOpenAiInference(endpoint, request, timeoutMs);
  } else {
    throw badRequest(`inference service [${endpoint.service}] does not support the [rerank] task`);
  }
  if (!Array.isArray(result.rerank)) {
    throw new ApiError(502, "inference_exception", "rerank inference service returned no reranking results");
  }
  return {
    rerank: result.rerank.map((rawResult) => {
      const item = object(rawResult);
      if (!item || !Number.isSafeInteger(item.index) || (item.index as number) < 0
        || typeof item.relevance_score !== "number" || !Number.isFinite(item.relevance_score)) {
        throw new ApiError(502, "inference_exception", "rerank inference service returned invalid reranking results");
      }
      return { index: item.index as number, relevance_score: item.relevance_score };
    }),
  };
}

export async function executeEsqlCompletion(
  engine: ElasticsearchEngine,
  inferenceId: string,
  input: string,
  timeoutMs: number,
): Promise<string> {
  const registered = engine.getInferenceEndpoints("completion").some(({ inference_id }) => inference_id === inferenceId);
  if (!registered) throw notFound("resource_not_found_exception", `inference endpoint [${inferenceId}] not found`);
  const endpoint = engine.getInferenceEndpointForExecution(inferenceId, "completion");
  const request = { input };
  let result: Record<string, unknown>;
  if (endpoint.service === "elastic") {
    result = await executeElasticInference(endpoint, request, timeoutMs, engine.getInferenceRegionPolicy());
  } else if (endpoint.service === "amazon_sagemaker") {
    result = (await executeAmazonSageMakerInference(endpoint, request, timeoutMs)).body;
  } else if (endpoint.service === "custom") {
    result = await executeCustomInference(endpoint, request, timeoutMs);
  } else if (endpoint.service === "alibabacloud-ai-search") {
    result = await executeAlibabaCloudInference(endpoint, request, timeoutMs);
  } else if (endpoint.service === "googleaistudio") {
    result = await executeGoogleAiStudioInference(endpoint, request, timeoutMs);
  } else if (endpoint.service === "googlevertexai") {
    result = await executeGoogleVertexAiInference(endpoint, request, timeoutMs);
  } else if (endpoint.service === "watsonxai") {
    result = await executeWatsonxInference(endpoint, request, timeoutMs);
  } else if (endpoint.service === "azureaistudio") {
    result = await executeAzureAiStudioInference(endpoint, request, timeoutMs);
  } else if (endpoint.service === "cohere") {
    result = await executeCohereInference(endpoint, request, timeoutMs);
  } else if (endpoint.service === "anthropic") {
    result = await executeAnthropicInference(endpoint, request, timeoutMs);
  } else if (endpoint.service === "amazonbedrock") {
    result = await executeAmazonBedrockInference(endpoint, request, timeoutMs);
  } else if (OPENAI_COMPATIBLE_TASK_TYPES[endpoint.service] !== undefined || endpoint.service === "openai") {
    result = await executeOpenAiInference(endpoint, request, timeoutMs);
  } else {
    throw badRequest(`inference service [${endpoint.service}] does not support the [completion] task`);
  }
  const completions = Array.isArray(result.completion)
    ? result.completion.map(object).filter((item): item is Record<string, unknown> => item !== undefined)
    : [];
  if (completions.length === 0 || typeof completions[0]!.result !== "string") {
    throw new ApiError(502, "inference_exception", "completion inference service returned no completion text");
  }
  return completions[0]!.result as string;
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
    if (endpoint.service !== "elastic" && endpoint.service !== "amazonbedrock" && endpoint.service !== "amazon_sagemaker" && endpoint.service !== "anthropic" && endpoint.service !== "openai"
      && endpoint.service !== "googlevertexai"
      && endpoint.service !== "watsonxai"
      && !OPENAI_COMPATIBLE_TASK_TYPES[endpoint.service]?.has("chat_completion")) {
      throw badRequest("streaming chat_completion requires a supported chat inference endpoint");
    }
    const upstream = endpoint.service === "elastic"
      ? await executeElasticInferenceStream(endpoint, body, inferenceTimeout(url, endpoint.task_type), engine.getInferenceRegionPolicy())
      : endpoint.service === "amazonbedrock"
      ? await amazonBedrockChatCompletionStream(endpoint, body, inferenceTimeout(url, endpoint.task_type))
      : endpoint.service === "googlevertexai"
        ? await googleVertexAiChatCompletionStream(endpoint, body, inferenceTimeout(url, endpoint.task_type))
      : endpoint.service === "watsonxai"
        ? await watsonxChatCompletionStream(endpoint, body, inferenceTimeout(url, endpoint.task_type))
      : endpoint.service === "amazon_sagemaker"
        ? await amazonSageMakerChatCompletionStream(endpoint, body, inferenceTimeout(url, endpoint.task_type))
      : endpoint.service === "anthropic"
        ? await anthropicChatCompletionStream(endpoint, body, inferenceTimeout(url, endpoint.task_type))
        : await openAiChatCompletionStream(endpoint, body, inferenceTimeout(url, endpoint.task_type));
    if (endpoint.service === "amazon_sagemaker") {
      for (const [name, value] of Object.entries(amazonSageMakerResponseHeaders(upstream))) response.setHeader(name, value);
    }
    response.statusCode = 200;
    response.setHeader("content-type", "text/event-stream; charset=utf-8");
    response.setHeader("cache-control", "no-cache");
    response.setHeader("connection", "keep-alive");
    response.setHeader("x-elastic-product", "Elasticsearch");
    try {
      const chunks = endpoint.service === "amazonbedrock"
        ? wrapAmazonBedrockChatCompletionStream(upstream.body!, endpoint)
        : endpoint.service === "googlevertexai"
          ? wrapGoogleVertexAiStream(upstream.body!, endpoint.task_type, body)
        : endpoint.service === "watsonxai"
          ? wrapOpenAiChatCompletionStream(upstream.body!)
        : endpoint.service === "amazon_sagemaker"
          ? wrapOpenAiChatCompletionStream(upstream.body!)
        : endpoint.service === "anthropic"
          ? wrapAnthropicChatCompletionStream(upstream.body!)
          : wrapOpenAiChatCompletionStream(upstream.body!);
      for await (const chunk of chunks) {
        if (!response.write(chunk)) await new Promise<void>((resolve) => response.once("drain", resolve));
      }
      response.end();
    } catch {
      response.destroy();
    }
    return true;
  }

  if (parts.length === 4 && parts[1] === "completion" && parts[3] === "_stream" && method === "POST") {
    const body = object(await helpers.readJson(request, helpers.maxRequestBytes));
    if (!body) throw badRequest("completion inference request body must be an object");
    const endpoint = engine.getInferenceEndpointForExecution(parts[2]!, "completion");
    if (endpoint.service !== "elastic" && endpoint.service !== "amazonbedrock" && endpoint.service !== "amazon_sagemaker" && endpoint.service !== "cohere" && endpoint.service !== "anthropic"
      && endpoint.service !== "googleaistudio" && endpoint.service !== "openai"
      && endpoint.service !== "azureaistudio"
      && endpoint.service !== "googlevertexai"
      && endpoint.service !== "watsonxai"
      && !OPENAI_COMPATIBLE_TASK_TYPES[endpoint.service]?.has("completion")) {
      throw badRequest("streaming completion requires a supported completion inference endpoint");
    }
    const upstream = endpoint.service === "elastic"
      ? await executeElasticInferenceStream(endpoint, body, inferenceTimeout(url, endpoint.task_type, 30_000), engine.getInferenceRegionPolicy())
      : endpoint.service === "azureaistudio"
      ? await azureAiStudioCompletionStream(endpoint, body, inferenceTimeout(url, endpoint.task_type, 30_000))
      : endpoint.service === "googleaistudio"
      ? await googleAiStudioCompletionStream(endpoint, body, inferenceTimeout(url, endpoint.task_type, 30_000))
      : endpoint.service === "googlevertexai"
        ? await googleVertexAiCompletionStream(endpoint, body, inferenceTimeout(url, endpoint.task_type, 30_000))
      : endpoint.service === "watsonxai"
        ? await watsonxCompletionStream(endpoint, body, inferenceTimeout(url, endpoint.task_type, 30_000))
      : endpoint.service === "amazonbedrock"
        ? await amazonBedrockCompletionStream(endpoint, body, inferenceTimeout(url, endpoint.task_type, 30_000))
        : endpoint.service === "amazon_sagemaker"
          ? await amazonSageMakerCompletionStream(endpoint, body, inferenceTimeout(url, endpoint.task_type, 30_000))
      : endpoint.service === "cohere"
        ? await cohereCompletionStream(endpoint, body, inferenceTimeout(url, endpoint.task_type, 30_000))
      : endpoint.service === "anthropic"
        ? await anthropicCompletionStream(endpoint, body, inferenceTimeout(url, endpoint.task_type, 30_000))
        : await openAiCompletionStream(endpoint, body, inferenceTimeout(url, endpoint.task_type, 30_000));
    if (endpoint.service === "amazon_sagemaker") {
      for (const [name, value] of Object.entries(amazonSageMakerResponseHeaders(upstream))) response.setHeader(name, value);
    }
    response.statusCode = 200;
    response.setHeader("content-type", "text/event-stream; charset=utf-8");
    response.setHeader("cache-control", "no-cache");
    response.setHeader("connection", "keep-alive");
    response.setHeader("x-elastic-product", "Elasticsearch");
    try {
      const chunks = endpoint.service === "azureaistudio"
        ? wrapAzureAiStudioCompletionStream(upstream.body!)
        : endpoint.service === "googleaistudio"
        ? wrapGoogleAiStudioCompletionStream(upstream.body!)
        : endpoint.service === "googlevertexai"
          ? wrapGoogleVertexAiStream(upstream.body!, endpoint.task_type, body)
        : endpoint.service === "watsonxai"
          ? wrapOpenAiCompletionStream(upstream.body!)
        : endpoint.service === "amazonbedrock"
          ? wrapAmazonBedrockCompletionStream(upstream.body!)
          : endpoint.service === "amazon_sagemaker" && endpoint.service_settings.api === "elastic"
            ? wrapAmazonSageMakerElasticCompletionStream(upstream.body!)
        : endpoint.service === "cohere"
          ? wrapCohereCompletionStream(upstream.body!)
        : endpoint.service === "anthropic"
          ? wrapAnthropicCompletionStream(upstream.body!)
          : wrapOpenAiCompletionStream(upstream.body!);
      for await (const chunk of chunks) {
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

  if (parts.length === 2 && parts[1] === "_region_policy") {
    if (method === "GET") {
      const policy = engine.getInferenceRegionPolicy();
      if (!policy) throw notFound("resource_not_found_exception", "inference region policy not found");
      sendJson(response, 200, { region_policy: policy });
      return true;
    }
    if (method === "PUT") {
      queryBoolean(url, "force");
      const body = object(await helpers.readJson(request, helpers.maxRequestBytes));
      if (!body || Object.keys(body).some((field) => field !== "region_policy")) {
        throw badRequest("inference region policy request requires [region_policy]");
      }
      const policy = normalizeRegionPolicy(body.region_policy);
      const saved = await engine.putInferenceRegionPolicy(policy);
      sendJson(response, 200, { region_policy: saved });
      return true;
    }
    if (method === "DELETE") {
      await engine.deleteInferenceRegionPolicy();
      sendJson(response, 200, { acknowledged: true });
      return true;
    }
    return false;
  }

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
    const serviceSettingsUpdate = body.service_settings === undefined
      ? undefined
      : validTaskSettings(body.service_settings, "service_settings");
    if (existing.service === "anthropic" && serviceSettingsUpdate !== undefined) {
      const mutableFields = ["api_key", "rate_limit"];
      const immutableField = Object.keys(serviceSettingsUpdate).find((field) => !mutableFields.includes(field));
      if (immutableField) throw badRequest(`Anthropic service setting [${immutableField}] cannot be updated`);
    }
    if (existing.service === "amazonbedrock" && serviceSettingsUpdate !== undefined) {
      const mutableFields = existing.task_type === "text_embedding" ? ["rate_limit", "max_input_tokens"] : ["rate_limit"];
      const immutableField = Object.keys(serviceSettingsUpdate).find((field) => !mutableFields.includes(field));
      if (immutableField) throw badRequest(`Amazon Bedrock service setting [${immutableField}] cannot be updated`);
    }
    if (existing.service === "amazon_sagemaker" && serviceSettingsUpdate !== undefined) {
      const mutableFields = ["access_key", "secret_key", "batch_size"];
      if (existing.task_type === "text_embedding") mutableFields.push("dimensions");
      const immutableField = Object.keys(serviceSettingsUpdate).find((field) => !mutableFields.includes(field));
      if (immutableField) throw badRequest("Amazon SageMaker service setting [" + immutableField + "] cannot be updated");
    }
    if (existing.service === "elastic" && serviceSettingsUpdate !== undefined && Object.keys(serviceSettingsUpdate).length > 0) {
      const mutableFields = existing.task_type === "sparse_embedding" ? ["max_batch_size"] : [];
      const immutableField = Object.keys(serviceSettingsUpdate).find((field) => !mutableFields.includes(field));
      if (immutableField) throw badRequest(`Elastic inference service setting [${immutableField}] cannot be updated`);
    }
    if (existing.service === "elser" && serviceSettingsUpdate !== undefined) {
      const mutableFields = ["num_allocations", "adaptive_allocations"];
      const immutableField = Object.keys(serviceSettingsUpdate).find((field) => !mutableFields.includes(field));
      if (immutableField) throw badRequest(`ELSER service setting [${immutableField}] cannot be updated`);
    }
    if (existing.service === "azureopenai" && serviceSettingsUpdate !== undefined) {
      const mutableFields = ["api_key", "entra_id", "client_secret", "client_id", "scopes", "tenant_id", "rate_limit"];
      if (existing.task_type === "text_embedding") mutableFields.push("max_input_tokens");
      const immutableField = Object.keys(serviceSettingsUpdate).find((field) => !mutableFields.includes(field));
      if (immutableField) throw badRequest(`Azure OpenAI service setting [${immutableField}] cannot be updated`);
    }
    if (existing.service === "jinaai" && serviceSettingsUpdate !== undefined) {
      delete serviceSettingsUpdate.api_key;
      const mutableFields = existing.task_type === "embedding" || existing.task_type === "text_embedding"
        ? ["max_input_tokens", "rate_limit"]
        : ["rate_limit"];
      const immutableField = Object.keys(serviceSettingsUpdate).find((field) => !mutableFields.includes(field));
      if (immutableField) throw badRequest(`JinaAI service setting [${immutableField}] cannot be updated`);
    }
    if (existing.service === "voyageai" && serviceSettingsUpdate !== undefined) {
      const mutableFields = existing.task_type === "text_embedding"
        ? ["api_key", "max_input_tokens", "rate_limit"]
        : ["api_key", "rate_limit"];
      const immutableField = Object.keys(serviceSettingsUpdate).find((field) => !mutableFields.includes(field));
      if (immutableField) throw badRequest(`VoyageAI service setting [${immutableField}] cannot be updated`);
    }
    if (existing.service === "hugging_face" && serviceSettingsUpdate !== undefined) {
      const mutableFields = existing.task_type === "text_embedding"
        ? ["api_key", "max_input_tokens", "rate_limit"]
        : ["api_key", "rate_limit"];
      const immutableField = Object.keys(serviceSettingsUpdate).find((field) => !mutableFields.includes(field));
      if (immutableField) throw badRequest(`Hugging Face service setting [${immutableField}] cannot be updated`);
    }
    if (existing.service === "googleaistudio" && serviceSettingsUpdate !== undefined) {
      const mutableFields = existing.task_type === "text_embedding"
        ? ["api_key", "max_input_tokens", "rate_limit"]
        : ["api_key", "rate_limit"];
      const immutableField = Object.keys(serviceSettingsUpdate).find((field) => !mutableFields.includes(field));
      if (immutableField) throw badRequest(`Google AI Studio service setting [${immutableField}] cannot be updated`);
    }
    if (existing.service === "llama" && serviceSettingsUpdate !== undefined) {
      const mutableFields = existing.task_type === "text_embedding"
        ? ["api_key", "max_input_tokens", "rate_limit"]
        : ["api_key", "rate_limit"];
      const immutableField = Object.keys(serviceSettingsUpdate).find((field) => !mutableFields.includes(field));
      if (immutableField) throw badRequest(`Llama service setting [${immutableField}] cannot be updated`);
    }
    if (existing.service === "openshift_ai" && serviceSettingsUpdate !== undefined) {
      const mutableFields = ["api_key", "rate_limit"];
      if (existing.task_type === "text_embedding") mutableFields.push("max_input_tokens");
      const immutableField = Object.keys(serviceSettingsUpdate).find((field) => !mutableFields.includes(field));
      if (immutableField) throw badRequest(`OpenShift AI service setting [${immutableField}] cannot be updated`);
    }
    if (existing.service === "googlevertexai" && serviceSettingsUpdate !== undefined) {
      const mutableFields = ["service_account_json", "rate_limit"];
      if (existing.task_type === "text_embedding") mutableFields.push("max_input_tokens", "max_batch_size");
      const immutableField = Object.keys(serviceSettingsUpdate).find((field) => !mutableFields.includes(field));
      if (immutableField) throw badRequest(`Google Vertex AI service setting [${immutableField}] cannot be updated`);
      for (const field of mutableFields) {
        if (serviceSettingsUpdate[field] === null) delete serviceSettingsUpdate[field];
      }
    }
    if (existing.service === "contextualai" && serviceSettingsUpdate !== undefined) {
      const mutableFields = ["api_key", "rate_limit"];
      const immutableField = Object.keys(serviceSettingsUpdate).find((field) => !mutableFields.includes(field));
      if (immutableField) throw badRequest(`Contextual AI service setting [${immutableField}] cannot be updated`);
    }
    if (existing.service === "alibabacloud-ai-search" && serviceSettingsUpdate !== undefined) {
      const mutableFields = ["api_key", "rate_limit"];
      const immutableField = Object.keys(serviceSettingsUpdate).find((field) => !mutableFields.includes(field));
      if (immutableField) throw badRequest(`AlibabaCloud AI Search service setting [${immutableField}] cannot be updated`);
    }
    if (existing.service === "watsonxai" && serviceSettingsUpdate !== undefined) {
      const mutableFields = ["api_key", "rate_limit"];
      const immutableField = Object.keys(serviceSettingsUpdate).find((field) => !mutableFields.includes(field));
      if (immutableField) throw badRequest(`IBM watsonx service setting [${immutableField}] cannot be updated`);
    }
    if (existing.service === "azureaistudio" && serviceSettingsUpdate !== undefined) {
      const mutableFields = ["api_key", "rate_limit"];
      if (existing.task_type === "text_embedding") mutableFields.push("max_input_tokens");
      const immutableField = Object.keys(serviceSettingsUpdate).find((field) => !mutableFields.includes(field));
      if (immutableField) throw badRequest(`Azure AI Studio service setting [${immutableField}] cannot be updated`);
    }
    const serviceSettings = body.service_settings === undefined
      ? fullServiceSettings
      : mergeObjects(fullServiceSettings, serviceSettingsUpdate!);
    if (existing.service === "elser" && serviceSettingsUpdate?.adaptive_allocations !== undefined
      && object(serviceSettingsUpdate.adaptive_allocations)?.enabled === true
      && serviceSettingsUpdate.num_allocations === undefined) {
      delete serviceSettings.num_allocations;
    }
    if (existing.service === "elser") validateElserServiceSettings(existing.task_type, serviceSettings);
    if (existing.service === "elastic" && existing.task_type === "sparse_embedding"
      && serviceSettingsUpdate?.max_batch_size === null) {
      delete serviceSettings.max_batch_size;
    }
    if (existing.service === "jinaai") {
      if (serviceSettings.rate_limit === null) delete serviceSettings.rate_limit;
      if (serviceSettings.max_input_tokens === null) delete serviceSettings.max_input_tokens;
      validateJinaAiServiceSettings(existing.task_type, serviceSettings);
    }
    if (existing.service === "voyageai") {
      if (serviceSettings.rate_limit === null) delete serviceSettings.rate_limit;
      if (serviceSettings.max_input_tokens === null) delete serviceSettings.max_input_tokens;
      validateVoyageAiServiceSettings(existing.task_type, serviceSettings);
    }
    if (existing.service === "anthropic") {
      if (serviceSettings.rate_limit === null) delete serviceSettings.rate_limit;
    }
    if (existing.service === "amazonbedrock") {
      if (serviceSettings.rate_limit === null) delete serviceSettings.rate_limit;
      if (serviceSettings.max_input_tokens === null) delete serviceSettings.max_input_tokens;
    }
    if (existing.service === "azureopenai") {
      if (serviceSettings.rate_limit === null) delete serviceSettings.rate_limit;
      if (serviceSettings.max_input_tokens === null) delete serviceSettings.max_input_tokens;
    }
    if (existing.service === "googleaistudio") {
      if (serviceSettings.rate_limit === null) delete serviceSettings.rate_limit;
      if (serviceSettings.max_input_tokens === null) delete serviceSettings.max_input_tokens;
    }
    if (existing.service === "openshift_ai") {
      if (serviceSettings.rate_limit === null) delete serviceSettings.rate_limit;
      if (serviceSettings.max_input_tokens === null) delete serviceSettings.max_input_tokens;
    }
    if (existing.service === "googlevertexai") {
      if (serviceSettings.rate_limit === null) delete serviceSettings.rate_limit;
      if (serviceSettings.max_input_tokens === null) delete serviceSettings.max_input_tokens;
      if (serviceSettings.max_batch_size === null) delete serviceSettings.max_batch_size;
      const validationSettings = structuredClone(serviceSettings);
      delete validationSettings.dimensions_set_by_user;
      validateGoogleVertexAiServiceSettings(existing.task_type, validationSettings);
    }
    if (existing.service === "contextualai") {
      if (serviceSettings.rate_limit === null) delete serviceSettings.rate_limit;
      validateContextualAiServiceSettings(existing.task_type, serviceSettings);
    }
    if (existing.service === "alibabacloud-ai-search") {
      if (serviceSettings.rate_limit === null) delete serviceSettings.rate_limit;
      validateAlibabaCloudServiceSettings(existing.task_type, serviceSettings);
    }
    if (existing.service === "watsonxai") {
      if (serviceSettings.rate_limit === null) delete serviceSettings.rate_limit;
      validateWatsonxServiceSettings(existing.task_type, serviceSettings);
    }
    if (existing.service === "azureaistudio") {
      if (serviceSettings.rate_limit === null) delete serviceSettings.rate_limit;
      if (serviceSettings.max_input_tokens === null) delete serviceSettings.max_input_tokens;
      validateAzureAiStudioServiceSettings(existing.task_type, serviceSettings, true);
    }
    const taskSettingsUpdate = body.task_settings === undefined
      ? undefined
      : validTaskSettings(body.task_settings, "task_settings");
    if (existing.service === "amazon_sagemaker" && taskSettingsUpdate !== undefined) {
      if (existing.service_settings.api === "elastic") {
        throw badRequest("Amazon SageMaker elastic task settings can only be set on an inference request");
      }
      const immutableField = Object.keys(taskSettingsUpdate).find((field) => field !== "user");
      if (immutableField) throw badRequest("Amazon SageMaker task setting [" + immutableField + "] cannot be updated");
    }
    const taskSettings = body.task_settings === undefined
      ? existing.task_settings
      : existing.service === "azureopenai"
        ? mergeAzureOpenAiTaskSettings(existing.task_settings, taskSettingsUpdate!)
      : existing.service === "jinaai" || existing.service === "voyageai"
        ? mergeJinaAiTaskSettings(existing.task_settings, taskSettingsUpdate!)
      : existing.service === "openshift_ai"
        ? mergeJinaAiTaskSettings(existing.task_settings, taskSettingsUpdate!)
      : existing.service === "googlevertexai"
        ? mergeJinaAiTaskSettings(existing.task_settings, taskSettingsUpdate!)
      : existing.service === "contextualai"
        ? mergeContextualAiTaskSettings(existing.task_settings, taskSettingsUpdate!)
      : existing.service === "alibabacloud-ai-search"
        ? mergeAlibabaCloudTaskSettings(existing.task_settings, taskSettingsUpdate!, existing.task_type)
      : existing.service === "watsonxai"
        ? mergeObjects(existing.task_settings ?? {}, taskSettingsUpdate!)
      : existing.service === "azureaistudio"
        ? mergeJinaAiTaskSettings(existing.task_settings, taskSettingsUpdate!)
      : existing.service === "elastic"
        ? mergeElasticInferenceTaskSettings(existing.task_type, existing.task_settings, taskSettingsUpdate!)
      : existing.service === "elser"
        ? normalizedElserTaskSettings(taskSettingsUpdate)
        : mergeObjects(existing.task_settings ?? {}, taskSettingsUpdate!);
    const inputChunkingSettings = body.chunking_settings === undefined
      ? existing.chunking_settings
      : validTaskSettings(body.chunking_settings, "chunking_settings");
    const chunkingSettings = existing.service === "elser" && inputChunkingSettings !== undefined
      ? validateElserChunkingSettings(inputChunkingSettings)
      : inputChunkingSettings;
    if (existing.service === "amazon_sagemaker") {
      if (serviceSettings.batch_size === null) delete serviceSettings.batch_size;
      if (serviceSettings.dimensions === null) delete serviceSettings.dimensions;
      validateAmazonSageMakerServiceSettings(existing.task_type, serviceSettings);
    }
    if (OPENAI_COMPATIBLE_SETTINGS[existing.service]) {
      validateOpenAiCompatibleSettings(existing.service, serviceSettings, existing.task_type);
    }
    if (existing.service === "cohere") validateCohereServiceSettings(existing.task_type, serviceSettings);
    if (existing.service === "anthropic") validateAnthropicServiceSettings(serviceSettings);
    if (existing.service === "amazonbedrock") validateAmazonBedrockServiceSettings(existing.task_type, serviceSettings);
    if (existing.service === "googleaistudio") validateGoogleAiStudioServiceSettings(existing.task_type, serviceSettings);
    if (existing.service === "googlevertexai") validateGoogleVertexAiServiceSettings(existing.task_type, serviceSettings);
    if (existing.service === "contextualai") validateContextualAiServiceSettings(existing.task_type, serviceSettings);
    if (existing.service === "alibabacloud-ai-search") validateAlibabaCloudServiceSettings(existing.task_type, serviceSettings);
    if (existing.service === "watsonxai") validateWatsonxServiceSettings(existing.task_type, serviceSettings);
    if (existing.service === "azureaistudio") validateAzureAiStudioServiceSettings(existing.task_type, serviceSettings, true);
    if (existing.service === "azureopenai") validateAzureOpenAiServiceSettings(existing.task_type, serviceSettings);
    const normalizedTaskSettings = existing.service === "cohere"
      ? normalizedCohereTaskSettings(existing.task_type, taskSettings)
      : existing.service === "anthropic"
        ? normalizedAnthropicTaskSettings(taskSettings)
      : existing.service === "amazonbedrock"
        ? normalizedAmazonBedrockTaskSettings(existing.task_type, String(serviceSettings.provider).toLowerCase(), taskSettings)
      : existing.service === "amazon_sagemaker"
        ? normalizedAmazonSageMakerTaskSettings(String(serviceSettings.api), taskSettings)
      : existing.service === "azureopenai"
        ? normalizedAzureOpenAiTaskSettings(taskSettings)
      : existing.service === "jinaai"
        ? normalizedJinaAiTaskSettings(existing.task_type, taskSettings)
        : existing.service === "voyageai"
          ? normalizedVoyageAiTaskSettings(existing.task_type, taskSettings)
        : existing.service === "hugging_face"
          ? normalizedHuggingFaceTaskSettings(existing.task_type, taskSettings)
        : existing.service === "googleaistudio"
          ? normalizedGoogleAiStudioTaskSettings(taskSettings)
      : existing.service === "googlevertexai"
        ? normalizedGoogleVertexAiTaskSettings(existing.task_type, taskSettings)
      : existing.service === "contextualai"
        ? normalizedContextualAiTaskSettings(taskSettings)
      : existing.service === "alibabacloud-ai-search"
        ? normalizedAlibabaCloudTaskSettings(existing.task_type, taskSettings)
      : existing.service === "watsonxai"
        ? normalizedWatsonxTaskSettings(existing.task_type, taskSettings)
      : existing.service === "azureaistudio"
        ? normalizedAzureAiStudioTaskSettings(existing.task_type, taskSettings)
      : existing.service === "openshift_ai"
        ? normalizedOpenShiftAiTaskSettings(existing.task_type, taskSettings)
      : existing.service === "elastic"
        ? normalizedElasticInferenceTaskSettings(existing.task_type, taskSettings)
          : normalizedNvidiaTaskSettings(existing.service, existing.task_type, taskSettings);
    const saved = await engine.saveInferenceEndpoint({
      inference_id: existing.inference_id,
      task_type: existing.task_type,
      service: existing.service,
      service_settings: existing.service === "cohere"
        ? normalizedCohereServiceSettings(existing.task_type, serviceSettings)
        : existing.service === "anthropic"
          ? normalizedAnthropicServiceSettings(serviceSettings)
        : existing.service === "amazonbedrock"
          ? normalizedAmazonBedrockServiceSettings(existing.task_type, serviceSettings)
        : existing.service === "amazon_sagemaker"
          ? normalizedAmazonSageMakerServiceSettings(existing.task_type, serviceSettings)
        : existing.service === "azureopenai"
          ? normalizedAzureOpenAiServiceSettings(existing.task_type, serviceSettings)
        : existing.service === "jinaai"
          ? normalizedJinaAiServiceSettings(existing.task_type, serviceSettings)
          : existing.service === "voyageai"
            ? normalizedVoyageAiServiceSettings(existing.task_type, serviceSettings)
          : existing.service === "hugging_face"
            ? normalizedServiceSettings("hugging_face", existing.task_type, serviceSettings)
          : existing.service === "googleaistudio"
            ? normalizedGoogleAiStudioServiceSettings(existing.task_type, serviceSettings)
          : existing.service === "googlevertexai"
            ? normalizedGoogleVertexAiServiceSettings(existing.task_type, serviceSettings)
          : existing.service === "watsonxai"
            ? normalizedWatsonxServiceSettings(existing.task_type, serviceSettings)
        : existing.service === "azureaistudio"
          ? normalizedAzureAiStudioServiceSettings(existing.task_type, serviceSettings)
          : existing.service === "openshift_ai"
            ? normalizedServiceSettings("openshift_ai", existing.task_type, serviceSettings)
        : existing.service === "elastic"
          ? validateElasticInferenceServiceSettings(existing.task_type, serviceSettings)
            : serviceSettings,
      ...(normalizedTaskSettings === undefined ? {} : { task_settings: normalizedTaskSettings }),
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
    if (typeof body.service !== "string") throw badRequest("inference endpoint requires a supported [service]");
    if (body.service === "custom" && !CUSTOM_TASK_TYPES.has(taskTypeValue)) {
      throw badRequest(`[task_type] [${taskTypeValue}] is not supported by the custom inference service`);
    }
    if (body.service === "openai" && !OPENAI_TASK_TYPES.has(taskTypeValue)) {
      throw badRequest(`[task_type] [${taskTypeValue}] is not supported by the OpenAI inference service`);
    }
    if (body.service === "elastic" && !ELASTIC_INFERENCE_TASK_TYPES.has(taskTypeValue)) {
      throw badRequest(`[task_type] [${taskTypeValue}] is not supported by the Elastic inference service`);
    }
    if (body.service === "elser" && taskTypeValue !== "sparse_embedding") {
      throw badRequest(`[task_type] [${taskTypeValue}] is not supported by the ELSER inference service`);
    }
    if (body.service === "googlevertexai" && !GOOGLE_VERTEX_AI_TASK_TYPES.has(taskTypeValue)) {
      throw badRequest(`[task_type] [${taskTypeValue}] is not supported by the Google Vertex AI inference service`);
    }
    if (body.service === "azureaistudio" && !AZURE_AI_STUDIO_TASK_TYPES.has(taskTypeValue)) {
      throw badRequest(`[task_type] [${taskTypeValue}] is not supported by the Azure AI Studio inference service`);
    }
    if (body.service === "watsonxai" && !WATSONXAI_TASK_TYPES.has(taskTypeValue)) {
      throw badRequest(`[task_type] [${taskTypeValue}] is not supported by the IBM watsonx inference service`);
    }
    if (body.service === "alibabacloud-ai-search" && !ALIBABACLOUD_AI_SEARCH_TASK_TYPES.has(taskTypeValue)) {
      throw badRequest(`[task_type] [${taskTypeValue}] is not supported by the AlibabaCloud AI Search inference service`);
    }
    if (body.service === "googleaistudio" && !GOOGLE_AI_STUDIO_TASK_TYPES.has(taskTypeValue)) {
      throw badRequest(`[task_type] [${taskTypeValue}] is not supported by the Google AI Studio inference service`);
    }
    if (body.service === "anthropic" && !ANTHROPIC_TASK_TYPES.has(taskTypeValue)) {
      throw badRequest(`[task_type] [${taskTypeValue}] is not supported by the Anthropic inference service`);
    }
    if (body.service === "amazonbedrock" && !AMAZON_BEDROCK_TASK_TYPES.has(taskTypeValue)) {
      throw badRequest(`[task_type] [${taskTypeValue}] is not supported by the Amazon Bedrock inference service`);
    }
    if (body.service === "amazon_sagemaker" && !AMAZON_SAGEMAKER_TASK_TYPES.has(taskTypeValue)) {
      throw badRequest("[task_type] [" + taskTypeValue + "] is not supported by the Amazon SageMaker inference service");
    }
    if (body.service === "azureopenai" && !AZURE_OPENAI_TASK_TYPES.has(taskTypeValue)) {
      throw badRequest(`[task_type] [${taskTypeValue}] is not supported by the Azure OpenAI inference service`);
    }
    if (body.service === "deepseek" && !DEEPSEEK_TASK_TYPES.has(taskTypeValue)) {
      throw badRequest(`[task_type] [${taskTypeValue}] is not supported by the DeepSeek inference service`);
    }
    if (body.service === "cohere" && !COHERE_TASK_TYPES.has(taskTypeValue)) {
      throw badRequest(`[task_type] [${taskTypeValue}] is not supported by the Cohere inference service`);
    }
    if (typeof body.service === "string" && OPENAI_COMPATIBLE_TASK_TYPES[body.service]
      && !OPENAI_COMPATIBLE_TASK_TYPES[body.service]!.has(taskTypeValue)) {
      throw badRequest(`[task_type] [${taskTypeValue}] is not supported by the [${body.service}] inference service`);
    }
    if (body.service !== "custom" && body.service !== "openai" && body.service !== "cohere" && body.service !== "anthropic"
      && body.service !== "amazonbedrock"
      && body.service !== "amazon_sagemaker"
      && body.service !== "googleaistudio"
      && body.service !== "googlevertexai"
      && body.service !== "watsonxai"
      && body.service !== "alibabacloud-ai-search"
      && body.service !== "elser"
      && body.service !== "azureaistudio"
      && body.service !== "elastic"
      && !OPENAI_COMPATIBLE_TASK_TYPES[body.service as string]) {
      throw badRequest("this inference server currently supports the [ai21], [custom], [openai], [cohere], [anthropic], [amazonbedrock], [amazon_sagemaker], [azureaistudio], [azureopenai], [contextualai], [alibabacloud-ai-search], [deepseek], [elastic], [elser], [fireworksai], [googleaistudio], [googlevertexai], [groq], [hugging_face], [jinaai], [llama], [mistral], [nvidia], [openshift_ai], [voyageai], and [watsonxai] services");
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
      if (serviceSettings.rate_limit !== undefined) {
        const rateLimit = object(serviceSettings.rate_limit);
        if (!rateLimit || Object.keys(rateLimit).some((field) => field !== "requests_per_minute")
          || !Number.isSafeInteger(rateLimit.requests_per_minute) || (rateLimit.requests_per_minute as number) <= 0) {
          throw badRequest("[service_settings.rate_limit] requires a positive integer [requests_per_minute]");
        }
      }
    }
    if (body.service === "openshift_ai" && Object.hasOwn(serviceSettings, "dimensions_set_by_user")) {
      throw badRequest("OpenShift AI [service_settings.dimensions_set_by_user] is managed by the inference service");
    }
    if (body.service === "anthropic") validateAnthropicServiceSettings(serviceSettings);
    if (body.service === "amazonbedrock") validateAmazonBedrockServiceSettings(taskTypeValue, serviceSettings);
    if (body.service === "amazon_sagemaker") validateAmazonSageMakerServiceSettings(taskTypeValue, serviceSettings);
    if (body.service === "googleaistudio") validateGoogleAiStudioServiceSettings(taskTypeValue, serviceSettings);
    if (body.service === "googlevertexai") validateGoogleVertexAiServiceSettings(taskTypeValue, serviceSettings);
    if (body.service === "azureaistudio") validateAzureAiStudioServiceSettings(taskTypeValue, serviceSettings);
    if (body.service === "watsonxai") validateWatsonxServiceSettings(taskTypeValue, serviceSettings);
    if (body.service === "contextualai") validateContextualAiServiceSettings(taskTypeValue, serviceSettings);
    if (body.service === "alibabacloud-ai-search") validateAlibabaCloudServiceSettings(taskTypeValue, serviceSettings);
    if (body.service === "elastic") validateElasticInferenceServiceSettings(taskTypeValue, serviceSettings);
    if (body.service === "elser") validateElserServiceSettings(taskTypeValue, serviceSettings);
    if (body.service === "azureopenai") validateAzureOpenAiServiceSettings(taskTypeValue, serviceSettings);
    if (typeof body.service === "string" && OPENAI_COMPATIBLE_SETTINGS[body.service]) {
      validateOpenAiCompatibleSettings(body.service, serviceSettings, taskTypeValue);
    }
    if (body.service === "cohere") validateCohereServiceSettings(taskTypeValue, serviceSettings);
    if (body.service === "jinaai") validateJinaAiServiceSettings(taskTypeValue, serviceSettings);
    if (body.service === "voyageai") validateVoyageAiServiceSettings(taskTypeValue, serviceSettings);
    const inputTaskSettings = validTaskSettings(body.task_settings, "task_settings");
    const taskSettings = body.service === "cohere"
      ? normalizedCohereTaskSettings(taskTypeValue, inputTaskSettings)
      : body.service === "anthropic"
        ? normalizedAnthropicTaskSettings(inputTaskSettings)
      : body.service === "amazonbedrock"
        ? normalizedAmazonBedrockTaskSettings(taskTypeValue, String(serviceSettings.provider).toLowerCase(), inputTaskSettings)
      : body.service === "amazon_sagemaker"
        ? normalizedAmazonSageMakerTaskSettings(String(serviceSettings.api), inputTaskSettings)
      : body.service === "azureopenai"
        ? normalizedAzureOpenAiTaskSettings(inputTaskSettings)
      : body.service === "jinaai"
        ? normalizedJinaAiTaskSettings(taskTypeValue, inputTaskSettings)
        : body.service === "voyageai"
          ? normalizedVoyageAiTaskSettings(taskTypeValue, inputTaskSettings)
        : body.service === "hugging_face"
          ? normalizedHuggingFaceTaskSettings(taskTypeValue, inputTaskSettings)
        : body.service === "googleaistudio"
          ? normalizedGoogleAiStudioTaskSettings(inputTaskSettings)
      : body.service === "googlevertexai"
        ? normalizedGoogleVertexAiTaskSettings(taskTypeValue, inputTaskSettings)
      : body.service === "contextualai"
        ? normalizedContextualAiTaskSettings(inputTaskSettings)
      : body.service === "alibabacloud-ai-search"
        ? normalizedAlibabaCloudTaskSettings(taskTypeValue, inputTaskSettings)
      : body.service === "watsonxai"
        ? normalizedWatsonxTaskSettings(taskTypeValue, inputTaskSettings)
      : body.service === "azureaistudio"
        ? normalizedAzureAiStudioTaskSettings(taskTypeValue, inputTaskSettings)
      : body.service === "openshift_ai"
        ? normalizedOpenShiftAiTaskSettings(taskTypeValue, inputTaskSettings)
      : body.service === "elastic"
        ? normalizedElasticInferenceTaskSettings(taskTypeValue, inputTaskSettings)
      : body.service === "elser"
        ? normalizedElserTaskSettings(inputTaskSettings)
          : normalizedNvidiaTaskSettings(body.service, taskTypeValue, inputTaskSettings);
    const inputChunkingSettings = validTaskSettings(body.chunking_settings, "chunking_settings");
    const chunkingSettings = body.service === "elser" && inputChunkingSettings !== undefined
      ? validateElserChunkingSettings(inputChunkingSettings)
      : inputChunkingSettings;
    const saved = await engine.saveInferenceEndpoint({
      inference_id: endpointPath.inferenceId,
      task_type: taskTypeValue,
      service: body.service,
      service_settings: body.service === "cohere"
        ? normalizedCohereServiceSettings(taskTypeValue, serviceSettings)
        : body.service === "anthropic"
          ? normalizedAnthropicServiceSettings(serviceSettings)
        : body.service === "amazonbedrock"
          ? normalizedAmazonBedrockServiceSettings(taskTypeValue, serviceSettings)
        : body.service === "amazon_sagemaker"
          ? normalizedAmazonSageMakerServiceSettings(taskTypeValue, serviceSettings)
        : body.service === "azureopenai"
          ? normalizedAzureOpenAiServiceSettings(taskTypeValue, serviceSettings)
        : body.service === "jinaai"
          ? normalizedJinaAiServiceSettings(taskTypeValue, serviceSettings)
          : body.service === "voyageai"
            ? normalizedVoyageAiServiceSettings(taskTypeValue, serviceSettings)
            : body.service === "hugging_face"
              ? normalizedServiceSettings("hugging_face", taskTypeValue, serviceSettings)
            : body.service === "googleaistudio"
              ? normalizedGoogleAiStudioServiceSettings(taskTypeValue, serviceSettings)
            : body.service === "googlevertexai"
              ? normalizedGoogleVertexAiServiceSettings(taskTypeValue, serviceSettings)
            : body.service === "watsonxai"
              ? normalizedWatsonxServiceSettings(taskTypeValue, serviceSettings)
            : body.service === "azureaistudio"
              ? normalizedAzureAiStudioServiceSettings(taskTypeValue, serviceSettings)
            : body.service === "alibabacloud-ai-search"
              ? normalizedAlibabaCloudServiceSettings(serviceSettings)
            : body.service === "openshift_ai"
              ? normalizedServiceSettings("openshift_ai", taskTypeValue, serviceSettings)
      : body.service === "elastic"
        ? validateElasticInferenceServiceSettings(taskTypeValue, serviceSettings)
      : body.service === "elser"
        ? validateElserServiceSettings(taskTypeValue, serviceSettings)
            : normalizedServiceSettings(body.service, taskTypeValue, serviceSettings),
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
    const timeoutMs = inferenceTimeout(url, endpoint.task_type,
      endpoint.task_type === "document_extraction" ? 120_000 : undefined);
    const result = await executeInferenceEndpoint(engine, endpoint, body, timeoutMs);
    for (const [name, value] of Object.entries(result.headers ?? {})) response.setHeader(name, value);
    sendJson(response, 200, result.body);
    return true;
  }

  return false;
}
