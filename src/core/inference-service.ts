import { createHash } from "node:crypto";
import { ApiError, badRequest } from "./errors.js";
import { safeHttpRequest } from "./safe-http.js";
import type { InferenceEndpointRecord } from "./types.js";

function object(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

interface OpenAiCompatibleProvider {
  name: string;
  chatCompletionUrl?: string;
  embeddingUrl?: string;
  rerankUrl?: string;
}

const OPENAI_COMPATIBLE_PROVIDERS: Record<string, OpenAiCompatibleProvider> = {
  ai21: {
    name: "AI21",
    chatCompletionUrl: "https://api.ai21.com/studio/v1/chat/completions",
  },
  openai: {
    name: "OpenAI",
    chatCompletionUrl: "https://api.openai.com/v1/chat/completions",
    embeddingUrl: "https://api.openai.com/v1/embeddings",
  },
  deepseek: {
    name: "DeepSeek",
    chatCompletionUrl: "https://api.deepseek.com/chat/completions",
  },
  fireworksai: {
    name: "Fireworks AI",
    chatCompletionUrl: "https://api.fireworks.ai/inference/v1/chat/completions",
    embeddingUrl: "https://api.fireworks.ai/inference/v1/embeddings",
  },
  groq: {
    name: "Groq",
    chatCompletionUrl: "https://api.groq.com/openai/v1/chat/completions",
  },
  nvidia: {
    name: "NVIDIA",
    chatCompletionUrl: "https://integrate.api.nvidia.com/v1/chat/completions",
    embeddingUrl: "https://integrate.api.nvidia.com/v1/embeddings",
    rerankUrl: "https://ai.api.nvidia.com/v1/retrieval/nvidia/reranking",
  },
  contextualai: {
    name: "Contextual AI",
    rerankUrl: "https://api.contextual.ai/v1/rerank",
  },
  mistral: {
    name: "Mistral",
    chatCompletionUrl: "https://api.mistral.ai/v1/chat/completions",
    embeddingUrl: "https://api.mistral.ai/v1/embeddings",
  },
  llama: { name: "Llama" },
  jinaai: {
    name: "JinaAI",
    embeddingUrl: "https://api.jina.ai/v1/embeddings",
    rerankUrl: "https://api.jina.ai/v1/rerank",
  },
  voyageai: {
    name: "VoyageAI",
    embeddingUrl: "https://api.voyageai.com/v1/embeddings",
    rerankUrl: "https://api.voyageai.com/v1/rerank",
  },
  openshift_ai: { name: "OpenShift AI" },
  azureopenai: { name: "Azure OpenAI" },
  hugging_face: { name: "Hugging Face" },
};

const VOYAGEAI_MODEL_BATCH_SIZES: Record<string, number> = {
  "voyage-multimodal-3": 7,
  "voyage-3-large": 7,
  "voyage-code-3": 7,
  "voyage-3": 10,
  "voyage-3-lite": 30,
  "voyage-finance-2": 7,
  "voyage-law-2": 7,
  "voyage-code-2": 7,
  "voyage-2": 72,
  "voyage-02": 72,
};

const inferenceRequestSlots = new Map<string, number>();

function defaultRequestsPerMinute(endpoint: InferenceEndpointRecord): number | undefined {
  if (endpoint.service === "ai21") return 200;
  if (endpoint.service === "azureopenai") {
    return endpoint.task_type === "text_embedding" ? 1_440 : 120;
  }
  if (endpoint.service === "openai") {
    return endpoint.task_type === "text_embedding" || endpoint.task_type === "embedding" ? 3_000 : 500;
  }
  if (endpoint.service === "fireworksai") return 6_000;
  if (endpoint.service === "groq") return 1_000;
  if (endpoint.service === "nvidia") return 3_000;
  if (endpoint.service === "mistral") return 240;
  if (endpoint.service === "llama") return 3_000;
  if (endpoint.service === "jinaai") return 2_000;
  if (endpoint.service === "voyageai") return 2_000;
  if (endpoint.service === "openshift_ai") return 3_000;
  if (endpoint.service === "hugging_face") return 3_000;
  if (endpoint.service === "googleaistudio") return 360;
  if (endpoint.service === "azureaistudio") return 240;
  if (endpoint.service === "watsonxai") return 120;
  if (endpoint.service === "googlevertexai") {
    if (endpoint.task_type === "text_embedding") return 30_000;
    if (endpoint.task_type === "rerank") return 300;
    return 1_000;
  }
  if (endpoint.service === "alibabacloud-ai-search") return 1_000;
  if (endpoint.service === "cohere") return 10_000;
  if (endpoint.service === "contextualai") return 1_000;
  if (endpoint.service === "anthropic") return 50;
  return undefined;
}

export async function honorInferenceRateLimit(endpoint: InferenceEndpointRecord): Promise<void> {
  const rateLimit = object(endpoint.service_settings.rate_limit);
  const requestsPerMinute = rateLimit?.requests_per_minute ?? defaultRequestsPerMinute(endpoint);
  if (typeof requestsPerMinute !== "number" || !Number.isFinite(requestsPerMinute) || requestsPerMinute <= 0) return;

  const now = Date.now();
  if (inferenceRequestSlots.size > 4_096) {
    for (const [key, nextAt] of inferenceRequestSlots) {
      if (nextAt <= now) inferenceRequestSlots.delete(key);
    }
  }
  const apiKey = endpoint.service === "cohere" || endpoint.service === "contextualai" || endpoint.service === "anthropic"
    ? endpoint.service_settings.api_key
    : undefined;
  const azureDeployment = endpoint.service === "azureopenai"
    ? `${endpoint.service_settings.resource_name}:${endpoint.service_settings.deployment_id}`
    : undefined;
  const googleModel = endpoint.service === "googleaistudio" ? endpoint.service_settings.model_id : undefined;
  const googleVertexGroup = endpoint.service === "googlevertexai"
    ? endpoint.task_type === "rerank"
      ? `googlevertexai:rerank:${String(endpoint.service_settings.project_id ?? endpoint.inference_id)}`
      : createHash("sha256").update(JSON.stringify([
        endpoint.task_type === "text_embedding" ? "embedding" : "completion",
        endpoint.service_settings.project_id ?? "",
        endpoint.service_settings.location ?? "",
        endpoint.service_settings.model_id ?? "",
        endpoint.service_settings.provider ?? "google",
        endpoint.service_settings.url ?? "",
        endpoint.service_settings.streaming_url ?? "",
      ])).digest("hex")
    : undefined;
  const alibabaCloudGroup = endpoint.service === "alibabacloud-ai-search"
    ? `alibabacloud-ai-search:${createHash("sha256").update(JSON.stringify([
      endpoint.service_settings.host ?? "",
      endpoint.service_settings.workspace ?? "",
      endpoint.service_settings.service_id ?? "",
      endpoint.service_settings.http_schema ?? "https",
    ])).digest("hex")}`
    : undefined;
  const watsonxGroup = endpoint.service === "watsonxai"
    ? `watsonxai:${createHash("sha256").update(JSON.stringify([
      endpoint.service_settings.url ?? "",
      endpoint.service_settings.api_version ?? "",
      endpoint.service_settings.model_id ?? "",
      endpoint.service_settings.project_id ?? "",
      endpoint.service_settings.rate_limit ?? { requests_per_minute: 120 },
      endpoint.service_settings.max_input_tokens ?? "",
      endpoint.service_settings.dimensions ?? "",
      endpoint.service_settings.similarity ?? "",
    ])).digest("hex")}`
    : undefined;
  const azureAiStudioGroup = endpoint.service === "azureaistudio"
    ? `azureaistudio:${String(endpoint.service_settings.target ?? endpoint.inference_id)}`
    : undefined;
  const openShiftEndpoint = endpoint.service === "openshift_ai"
    ? createHash("sha256").update(JSON.stringify([
      endpoint.service_settings.url,
      endpoint.service_settings.model_id ?? "",
    ])).digest("hex")
    : undefined;
  const key = typeof apiKey === "string"
    ? `${endpoint.service}:${createHash("sha256").update(apiKey).digest("hex")}`
    : typeof googleModel === "string"
      ? `googleaistudio:${googleModel}`
      : googleVertexGroup !== undefined ? googleVertexGroup
        : alibabaCloudGroup !== undefined ? alibabaCloudGroup
          : watsonxGroup !== undefined ? watsonxGroup
              : azureAiStudioGroup !== undefined ? azureAiStudioGroup
          : openShiftEndpoint !== undefined ? `openshift_ai:${openShiftEndpoint}`
            : azureDeployment === undefined ? endpoint.inference_id : `azureopenai:${azureDeployment}`;
  const scheduledAt = Math.max(now, inferenceRequestSlots.get(key) ?? now);
  inferenceRequestSlots.set(key, scheduledAt + 60_000 / requestsPerMinute);
  const waitMs = scheduledAt - now;
  if (waitMs > 0) await new Promise<void>((resolve) => setTimeout(resolve, waitMs));
}

function openAiCompatibleProvider(endpoint: InferenceEndpointRecord): OpenAiCompatibleProvider {
  const provider = OPENAI_COMPATIBLE_PROVIDERS[endpoint.service];
  if (!provider) throw badRequest(`inference service [${endpoint.service}] is not OpenAI-compatible`);
  return provider;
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
  if (endpoint.service === "azureopenai" && request.task_settings !== undefined && !object(request.task_settings)) {
    throw badRequest("Azure OpenAI [task_settings] must be an object");
  }
  const perRequest = object(request.task_settings) ?? {};
  const settings = { ...configured, ...perRequest };
  if (endpoint.service === "azureopenai") {
    const unknownField = Object.keys(settings).find((field) => field !== "user" && field !== "headers");
    if (unknownField) throw badRequest(`Azure OpenAI [task_settings] do not support [${unknownField}]`);
    if (settings.user === null) delete settings.user;
    if (settings.user !== undefined && (typeof settings.user !== "string" || settings.user.length === 0)) {
      throw badRequest("Azure OpenAI [task_settings.user] must be a non-empty string");
    }
    if (settings.headers === null) delete settings.headers;
    if (settings.headers !== undefined && !object(settings.headers)) {
      throw badRequest("Azure OpenAI [task_settings.headers] must be an object of string values");
    }
  }
  delete settings.headers;
  return settings;
}

function openShiftAiTaskSettings(endpoint: InferenceEndpointRecord, request: Record<string, unknown>): Record<string, unknown> {
  if (request.task_settings !== undefined && !object(request.task_settings)) {
    throw badRequest("OpenShift AI [task_settings] must be an object");
  }
  const settings = {
    ...(endpoint.task_settings ?? {}),
    ...(object(request.task_settings) ?? {}),
  };
  const allowed = endpoint.task_type === "rerank" ? ["top_n", "return_documents"] : [];
  const unknownField = Object.keys(settings).find((field) => !allowed.includes(field));
  if (unknownField) throw badRequest(`OpenShift AI [${endpoint.task_type}] task settings do not support [${unknownField}]`);
  if (settings.top_n !== undefined && (!Number.isSafeInteger(settings.top_n) || (settings.top_n as number) <= 0)) {
    throw badRequest("OpenShift AI [task_settings.top_n] must be a positive integer");
  }
  if (settings.return_documents !== undefined && typeof settings.return_documents !== "boolean") {
    throw badRequest("OpenShift AI [task_settings.return_documents] must be a boolean");
  }
  return settings;
}

function contextualAiTaskSettings(endpoint: InferenceEndpointRecord, request: Record<string, unknown>): Record<string, unknown> {
  const configured = object(endpoint.task_settings) ?? {};
  const requestValue = request.task_settings;
  const perRequest = requestValue === undefined ? {} : object(requestValue);
  if (!perRequest) throw badRequest("Contextual AI [task_settings] must be an object");
  const settings = { ...configured, ...perRequest };
  const allowed = ["instruction", "top_n", "top_k", "return_documents"];
  const unknownField = Object.keys(settings).find((field) => !allowed.includes(field));
  if (unknownField) throw badRequest(`Contextual AI rerank task settings do not support [${unknownField}]`);
  const topN = settings.top_n ?? settings.top_k;
  if (topN !== undefined && (!Number.isSafeInteger(topN) || (topN as number) <= 0)) {
    throw badRequest("Contextual AI [task_settings.top_n] must be a positive integer");
  }
  if (settings.instruction !== undefined && typeof settings.instruction !== "string") {
    throw badRequest("Contextual AI [task_settings.instruction] must be a string");
  }
  if (settings.return_documents !== undefined && typeof settings.return_documents !== "boolean") {
    throw badRequest("Contextual AI [task_settings.return_documents] must be a boolean");
  }
  return { ...settings, ...(topN === undefined ? {} : { top_n: topN }) };
}

const JINAAI_INPUT_TYPES = new Set([
  "ingest", "search", "classification", "clustering", "internal_ingest", "internal_search",
]);
const JINAAI_MODALITIES = new Set(["text", "image", "audio", "video", "pdf"]);

function jinaAiTaskSettings(endpoint: InferenceEndpointRecord, request: Record<string, unknown>): Record<string, unknown> {
  if (request.task_settings !== undefined && !object(request.task_settings)) {
    throw badRequest("JinaAI [task_settings] must be an object");
  }
  if (Object.hasOwn(object(request.task_settings) ?? {}, "headers")
    || Object.hasOwn(object(endpoint.task_settings) ?? {}, "headers")) {
    throw badRequest("JinaAI [task_settings] do not support [headers]");
  }
  const settings = openAiTaskSettings(endpoint, request);
  const embeddingTask = endpoint.task_type === "embedding" || endpoint.task_type === "text_embedding";
  const allowed = embeddingTask ? ["input_type", "late_chunking"] : ["top_n", "return_documents"];
  const unknownField = Object.keys(settings).find((field) => !allowed.includes(field));
  if (unknownField) throw badRequest(`JinaAI [${endpoint.task_type}] task settings do not support [${unknownField}]`);
  if (embeddingTask) {
    if (settings.input_type !== undefined && (typeof settings.input_type !== "string"
      || !JINAAI_INPUT_TYPES.has(settings.input_type.toLowerCase()))) {
      throw badRequest("JinaAI [task_settings.input_type] must be [ingest], [search], [classification], or [clustering]");
    }
    if (settings.late_chunking !== undefined && typeof settings.late_chunking !== "boolean") {
      throw badRequest("JinaAI [task_settings.late_chunking] must be a boolean");
    }
  } else {
    if (settings.top_n !== undefined && (!Number.isSafeInteger(settings.top_n) || (settings.top_n as number) <= 0)) {
      throw badRequest("JinaAI [task_settings.top_n] must be a positive integer");
    }
    if (settings.return_documents !== undefined && typeof settings.return_documents !== "boolean") {
      throw badRequest("JinaAI [task_settings.return_documents] must be a boolean");
    }
  }
  return settings;
}

function voyageAiTaskSettings(endpoint: InferenceEndpointRecord, request: Record<string, unknown>): Record<string, unknown> {
  if (request.task_settings !== undefined && !object(request.task_settings)) {
    throw badRequest("VoyageAI [task_settings] must be an object");
  }
  if (Object.hasOwn(object(request.task_settings) ?? {}, "headers")
    || Object.hasOwn(object(endpoint.task_settings) ?? {}, "headers")) {
    throw badRequest("VoyageAI [task_settings] do not support [headers]");
  }
  const settings = openAiTaskSettings(endpoint, request);
  const allowed = endpoint.task_type === "text_embedding"
    ? ["input_type", "truncation"]
    : ["top_k", "return_documents", "truncation"];
  const unknownField = Object.keys(settings).find((field) => !allowed.includes(field));
  if (unknownField) throw badRequest(`VoyageAI [${endpoint.task_type}] task settings do not support [${unknownField}]`);
  if (endpoint.task_type === "text_embedding" && settings.input_type !== undefined
    && (typeof settings.input_type !== "string"
      || !["ingest", "search", "internal_ingest", "internal_search"].includes(settings.input_type.toLowerCase()))) {
    throw badRequest("VoyageAI [task_settings.input_type] must be [ingest] or [search]");
  }
  if (endpoint.task_type === "rerank" && settings.top_k !== undefined
    && (!Number.isSafeInteger(settings.top_k) || (settings.top_k as number) <= 0)) {
    throw badRequest("VoyageAI [task_settings.top_k] must be a positive integer");
  }
  if (settings.truncation !== undefined && typeof settings.truncation !== "boolean") {
    throw badRequest("VoyageAI [task_settings.truncation] must be a boolean");
  }
  if (settings.return_documents !== undefined && typeof settings.return_documents !== "boolean") {
    throw badRequest("VoyageAI [task_settings.return_documents] must be a boolean");
  }
  return settings;
}

function voyageAiEmbeddingsPayload(
  endpoint: InferenceEndpointRecord,
  inputs: string[],
  taskSettings: Record<string, unknown>,
  request: Record<string, unknown>,
): Record<string, unknown> {
  const payload: Record<string, unknown> = {
    model: openAiModelId(endpoint),
    input: inputs,
  };
  const embeddingType = endpoint.service_settings.embedding_type;
  payload.output_dtype = embeddingType === "int8" || embeddingType === "byte"
    ? "int8"
    : embeddingType === "bit" || embeddingType === "binary" ? "binary" : "float";
  const requestInputType = request.input_type;
  if (requestInputType !== undefined && requestInputType !== null && typeof requestInputType !== "string") {
    throw badRequest("VoyageAI [input_type] must be [ingest] or [search]");
  }
  const hasSpecifiedRequestType = typeof requestInputType === "string" && requestInputType.toLowerCase() !== "unspecified";
  const inputType = hasSpecifiedRequestType ? requestInputType : taskSettings.input_type;
  if (inputType !== undefined) {
    if (typeof inputType !== "string"
      || !["ingest", "search", "internal_ingest", "internal_search"].includes(inputType.toLowerCase())) {
      throw badRequest("VoyageAI [input_type] must be [ingest] or [search]");
    }
    payload.input_type = inputType.toLowerCase() === "ingest" || inputType.toLowerCase() === "internal_ingest"
      ? "document"
      : "query";
  }
  if (taskSettings.truncation !== undefined) payload.truncation = taskSettings.truncation;
  if (typeof endpoint.service_settings.dimensions === "number") {
    payload.output_dimension = endpoint.service_settings.dimensions;
  }
  return payload;
}

function voyageAiEmbeddingBatchSize(endpoint: InferenceEndpointRecord): number {
  const modelId = endpoint.service_settings.model_id;
  return typeof modelId === "string" ? VOYAGEAI_MODEL_BATCH_SIZES[modelId] ?? 7 : 7;
}

function jinaAiMultimodalInput(value: unknown): Record<string, unknown> | undefined {
  const input = object(value);
  if (!input) return undefined;
  if (Array.isArray(input.content)) {
    if (Object.keys(input).length !== 1 || input.content.length === 0
      || input.content.some((entry) => jinaAiModality(entry) === undefined)) return undefined;
    return { content: structuredClone(input.content) };
  }
  const entries = Object.entries(input);
  if (entries.length === 0 || entries.some(([name, item]) => !JINAAI_MODALITIES.has(name)
    || typeof item !== "string" || item.length === 0)) return undefined;
  if (entries.length === 1) return structuredClone(input);
  return { content: entries.map(([name, item]) => ({ [name]: item })) };
}

function jinaAiModality(value: unknown): Record<string, string> | undefined {
  const item = object(value);
  if (!item) return undefined;
  const entries = Object.entries(item);
  if (entries.length !== 1 || !JINAAI_MODALITIES.has(entries[0]![0])
    || typeof entries[0]![1] !== "string" || entries[0]![1].length === 0) return undefined;
  return { [entries[0]![0]]: entries[0]![1] as string };
}

function jinaAiEmbeddingInputs(endpoint: InferenceEndpointRecord, value: unknown): unknown[] {
  const multimodal = endpoint.task_type === "embedding" && endpoint.service_settings.multimodal_model !== false;
  if (typeof value === "string" && value.length > 0) return [value];
  if (Array.isArray(value) && value.length > 0) {
    if (value.every((entry) => typeof entry === "string" && entry.length > 0)) return value;
    if (multimodal) {
      const normalized = value.map((entry) => typeof entry === "string" ? { text: entry } : jinaAiMultimodalInput(entry));
      if (normalized.every((entry) => entry !== undefined)) return normalized;
    }
  } else if (multimodal) {
    const normalized = jinaAiMultimodalInput(value);
    if (normalized) return [normalized];
  }
  if (multimodal) {
    throw badRequest("JinaAI [embedding] inference requires [input] as text or supported text, image, audio, video, or PDF objects");
  }
  throw badRequest("JinaAI text embedding inference requires [input] as a non-empty string or array of strings");
}

function jinaAiTextValues(value: unknown): string[] {
  if (typeof value === "string") return [value];
  const input = object(value);
  if (!input) return [];
  const text = typeof input.text === "string" ? [input.text] : [];
  const content = Array.isArray(input.content) ? input.content.flatMap(jinaAiTextValues) : [];
  return [...text, ...content];
}

function jinaAiContainsNonText(value: unknown): boolean {
  const input = object(value);
  if (!input) return false;
  if (["image", "audio", "video", "pdf"].some((field) => Object.hasOwn(input, field))) return true;
  return Array.isArray(input.content) && input.content.some(jinaAiContainsNonText);
}

function jinaAiTaskName(endpoint: InferenceEndpointRecord, request: Record<string, unknown>, taskSettings: Record<string, unknown>): string | undefined {
  const requestInputType = request.input_type;
  if (requestInputType !== undefined && requestInputType !== null && typeof requestInputType !== "string") {
    throw badRequest("JinaAI [input_type] must be [ingest], [search], [classification], or [clustering]");
  }
  const hasSpecifiedRequestType = typeof requestInputType === "string" && requestInputType.toLowerCase() !== "unspecified";
  const inputType = hasSpecifiedRequestType ? requestInputType : taskSettings.input_type;
  if (inputType === undefined) return undefined;
  if (typeof inputType !== "string" || !JINAAI_INPUT_TYPES.has(inputType.toLowerCase())) {
    throw badRequest("JinaAI [input_type] must be [ingest], [search], [classification], or [clustering]");
  }
  const normalized = inputType.toLowerCase();
  if (typeof endpoint.service_settings.model_id === "string"
    && endpoint.service_settings.model_id.toLowerCase() === "jina-clip-v2"
    && normalized !== "search" && normalized !== "internal_search") return undefined;
  if (normalized === "ingest" || normalized === "internal_ingest") return "retrieval.passage";
  if (normalized === "search" || normalized === "internal_search") return "retrieval.query";
  if (normalized === "clustering") return "separation";
  return "classification";
}

function jinaAiEmbeddingsPayload(
  endpoint: InferenceEndpointRecord,
  inputBatch: unknown[],
  taskSettings: Record<string, unknown>,
  request: Record<string, unknown>,
): Record<string, unknown> {
  const multimodal = endpoint.task_type === "embedding" && endpoint.service_settings.multimodal_model !== false;
  const inputs = multimodal
    ? inputBatch.map((input) => typeof input === "string" ? { text: input } : input)
    : inputBatch;
  const isSinglePdf = inputs.length === 1 && jinaAiContainsPdf(inputs[0]);
  const embeddingType = endpoint.service_settings.embedding_type;
  const payload: Record<string, unknown> = {
    model: openAiModelId(endpoint),
    input: isSinglePdf ? inputs[0] : inputs,
    embedding_type: embeddingType === "bit" || embeddingType === "binary" ? "binary" : "float",
  };
  const task = jinaAiTaskName(endpoint, request, taskSettings);
  if (task !== undefined) payload.task = task;
  if (taskSettings.late_chunking !== undefined) {
    const wordCount = inputBatch.flatMap(jinaAiTextValues).join(" ").trim().split(/\s+/u).filter(Boolean).length;
    payload.late_chunking = taskSettings.late_chunking === true
      && wordCount <= 5_500
      && inputBatch.every((input) => !jinaAiContainsNonText(input));
  }
  if (typeof endpoint.service_settings.dimensions === "number") {
    payload.dimensions = endpoint.service_settings.dimensions;
  }
  return payload;
}

function jinaAiContainsPdf(value: unknown): boolean {
  const input = object(value);
  if (!input) return false;
  return Object.hasOwn(input, "pdf") || Array.isArray(input.content) && input.content.some(jinaAiContainsPdf);
}

function inferenceProviderName(endpoint: InferenceEndpointRecord): string {
  return openAiCompatibleProvider(endpoint).name;
}

interface AzureOpenAiAccessToken {
  accessToken: string;
  expiresAt: number;
}

const azureOpenAiTokenCache = new Map<string, AzureOpenAiAccessToken>();
const azureOpenAiTokenRequests = new Map<string, Promise<AzureOpenAiAccessToken>>();

async function azureOpenAiAccessToken(endpoint: InferenceEndpointRecord, timeoutMs: number): Promise<string> {
  const settings = endpoint.service_settings;
  const tenantId = settings.tenant_id;
  const clientId = settings.client_id;
  const clientSecret = settings.client_secret;
  const scopes = settings.scopes;
  if (typeof tenantId !== "string" || typeof clientId !== "string" || typeof clientSecret !== "string"
    || !Array.isArray(scopes) || scopes.length === 0 || scopes.some((scope) => typeof scope !== "string")) {
    throw badRequest("Azure OpenAI client secret authentication requires [client_id], [scopes], and [tenant_id]");
  }

  const cacheKey = createHash("sha256").update(JSON.stringify([tenantId, clientId, scopes, clientSecret])).digest("hex");
  const now = Date.now();
  const cached = azureOpenAiTokenCache.get(cacheKey);
  if (cached && cached.expiresAt > now + 30_000) return cached.accessToken;
  const pending = azureOpenAiTokenRequests.get(cacheKey);
  if (pending) return (await pending).accessToken;

  const request = (async (): Promise<AzureOpenAiAccessToken> => {
    const tokenUrl = new URL(`https://login.microsoftonline.com/${encodeURIComponent(tenantId)}/oauth2/v2.0/token`);
    const form = new URLSearchParams({
      client_id: clientId,
      client_secret: clientSecret,
      grant_type: "client_credentials",
      scope: (scopes as string[]).join(" "),
    });
    const signal = defaultTimeoutSignal(timeoutMs);
    const response = await safeHttpRequest(tokenUrl, {
      method: "POST",
      headers: { "content-type": "application/x-www-form-urlencoded" },
      body: form.toString(),
      ...(signal ? { signal } : {}),
    });
    if (!response.ok) throw new Error(`Azure OpenAI token endpoint returned HTTP status [${response.status}]`);
    const raw = object(await response.json());
    if (typeof raw?.access_token !== "string" || raw.access_token.length === 0) {
      throw new Error("Azure OpenAI token endpoint returned an invalid response");
    }
    const expiresIn = typeof raw.expires_in === "number" && Number.isFinite(raw.expires_in) && raw.expires_in > 0
      ? raw.expires_in
      : 300;
    const token = { accessToken: raw.access_token, expiresAt: Date.now() + Math.max(0, expiresIn * 1_000 - 60_000) };
    if (token.expiresAt > Date.now()) {
      if (azureOpenAiTokenCache.size > 256) {
        for (const [key, value] of azureOpenAiTokenCache) {
          if (value.expiresAt <= Date.now()) azureOpenAiTokenCache.delete(key);
        }
      }
      azureOpenAiTokenCache.set(cacheKey, token);
    }
    return token;
  })();
  azureOpenAiTokenRequests.set(cacheKey, request);
  try {
    return (await request).accessToken;
  } finally {
    if (azureOpenAiTokenRequests.get(cacheKey) === request) azureOpenAiTokenRequests.delete(cacheKey);
  }
}

async function openAiHeaders(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Headers> {
  const settings = endpoint.service_settings;
  const headers = new Headers({ "content-type": "application/json" });
  const endpointHeaders = object(endpoint.task_settings?.headers) ?? {};
  const requestHeaders = object(object(request.task_settings)?.headers) ?? {};
  if (endpoint.service === "azureopenai") {
    for (const [name, value] of Object.entries({ ...endpointHeaders, ...requestHeaders })) {
      if (typeof value !== "string") throw badRequest(`Azure OpenAI custom header [${name}] must be a string`);
      headers.set(name, value);
    }
    if (typeof settings.api_key === "string" && settings.api_key.length > 0) {
      headers.set("api-key", settings.api_key);
    } else if (typeof settings.entra_id === "string" && settings.entra_id.length > 0) {
      headers.set("authorization", `Bearer ${settings.entra_id}`);
    } else if (typeof settings.client_secret === "string" && settings.client_secret.length > 0) {
      try {
        headers.set("authorization", `Bearer ${await azureOpenAiAccessToken(endpoint, timeoutMs)}`);
      } catch {
        throw new ApiError(502, "inference_exception", "unable to authenticate with the Azure OpenAI inference service");
      }
    } else {
      throw badRequest("Azure OpenAI inference service requires [api_key], [entra_id], or [client_secret]");
    }
    return headers;
  }
  if (typeof settings.api_key === "string" && settings.api_key.length > 0) {
    headers.set("authorization", `Bearer ${settings.api_key}`);
  }
  if (endpoint.service === "openai" && typeof settings.organization_id === "string" && settings.organization_id.length > 0) {
    headers.set("OpenAI-Organization", settings.organization_id);
  }
  if (endpoint.service === "jinaai" || endpoint.service === "voyageai") {
    headers.set("Request-Source", "unspecified:elasticsearch");
  }
  for (const [name, value] of Object.entries({ ...endpointHeaders, ...requestHeaders })) {
    if (typeof value !== "string") throw badRequest(`${inferenceProviderName(endpoint)} custom header [${name}] must be a string`);
    headers.set(name, value);
  }
  return headers;
}

function openAiUrl(endpoint: InferenceEndpointRecord): URL {
  const settings = endpoint.service_settings;
  if (endpoint.service === "azureopenai") {
    const resourceName = settings.resource_name;
    const deploymentId = settings.deployment_id;
    const apiVersion = settings.api_version;
    if (typeof resourceName !== "string" || typeof deploymentId !== "string" || typeof apiVersion !== "string") {
      throw badRequest("Azure OpenAI inference service requires [resource_name], [deployment_id], and [api_version]");
    }
    const operation = endpoint.task_type === "text_embedding" ? "embeddings" : "chat/completions";
    const target = new URL(`https://${resourceName}.openai.azure.com/openai/deployments/${encodeURIComponent(deploymentId)}/${operation}`);
    target.searchParams.set("api-version", apiVersion);
    return target;
  }
  const configured = settings.url;
  const provider = openAiCompatibleProvider(endpoint);
  const isEmbedding = endpoint.task_type === "text_embedding" || endpoint.task_type === "embedding";
  const defaultUrl = endpoint.task_type === "rerank"
    ? provider.rerankUrl
    : isEmbedding ? provider.embeddingUrl : provider.chatCompletionUrl;
  const url = typeof configured === "string"
    ? configured
    : defaultUrl;
  if (!url) throw badRequest(`${provider.name} inference service does not support task type [${endpoint.task_type}]`);
  let target: URL;
  try {
    target = new URL(url);
  } catch {
    throw badRequest(`${inferenceProviderName(endpoint)} inference [service_settings.url] must be a valid absolute URL`);
  }
  if (target.protocol !== "https:" && target.protocol !== "http:") {
    throw badRequest(`${inferenceProviderName(endpoint)} inference [service_settings.url] must use HTTP or HTTPS`);
  }
  return target;
}

function openAiModelId(endpoint: InferenceEndpointRecord): string | undefined {
  const modelId = endpoint.service === "mistral"
    ? endpoint.service_settings.model
    : endpoint.service_settings.model_id;
  if (endpoint.service === "openshift_ai" && (typeof modelId !== "string" || !modelId)) return undefined;
  if (typeof modelId !== "string" || !modelId) {
    throw badRequest(`${inferenceProviderName(endpoint)} inference service requires [service_settings.model_id]`);
  }
  return modelId;
}

function openAiRequestModelId(endpoint: InferenceEndpointRecord, request: Record<string, unknown>): string | undefined {
  if (endpoint.service === "openshift_ai" && request.model !== undefined) {
    if (typeof request.model !== "string" || request.model.length === 0) {
      throw badRequest("OpenShift AI [model] must be a non-empty string");
    }
    return request.model;
  }
  if (typeof request.model === "string") return request.model;
  return openAiModelId(endpoint);
}

function anthropicModelId(endpoint: InferenceEndpointRecord, request: Record<string, unknown>): string {
  const modelId = endpoint.task_type === "chat_completion"
    ? request.model ?? endpoint.service_settings.model_id
    : endpoint.service_settings.model_id;
  if (typeof modelId !== "string" || modelId.length === 0) {
    throw badRequest("Anthropic inference service requires [service_settings.model_id]");
  }
  return modelId;
}

function anthropicUrl(endpoint: InferenceEndpointRecord): URL {
  const configured = endpoint.service_settings.url;
  let target: URL;
  try {
    target = new URL(typeof configured === "string" ? configured : "https://api.anthropic.com/v1/messages");
  } catch {
    throw badRequest("Anthropic inference [service_settings.url] must be a valid absolute URL");
  }
  if (target.protocol !== "https:" && target.protocol !== "http:") {
    throw badRequest("Anthropic inference [service_settings.url] must use HTTP or HTTPS");
  }
  return target;
}

function anthropicHeaders(endpoint: InferenceEndpointRecord, stream: boolean): Headers {
  const apiKey = endpoint.service_settings.api_key;
  if (typeof apiKey !== "string" || apiKey.length === 0) {
    throw badRequest("Anthropic inference service requires [service_settings.api_key]");
  }
  return new Headers({
    "content-type": "application/json",
    "x-api-key": apiKey,
    "anthropic-version": "2023-06-01",
    ...(stream ? { accept: "text/event-stream" } : {}),
  });
}

function anthropicContentBlocks(value: unknown, field: string): unknown[] {
  if (typeof value === "string") return [{ type: "text", text: value }];
  if (!Array.isArray(value)) throw badRequest(`[${field}] must be a string or an array of content objects`);
  return value.map((entry, index) => {
    const content = object(entry);
    if (!content) throw badRequest(`[${field}[${index}]] must be an object`);
    if (content.type === "text" && typeof content.text === "string") {
      return { type: "text", text: content.text };
    }
    if (content.type === "image_url") {
      const image = typeof content.image_url === "string" ? content.image_url : object(content.image_url)?.url;
      if (typeof image !== "string") throw badRequest(`[${field}[${index}].image_url] must contain a URL`);
      const dataUri = /^data:([^;,]+);base64,([\s\S]+)$/.exec(image);
      if (dataUri) {
        return { type: "image", source: { type: "base64", media_type: dataUri[1], data: dataUri[2] } };
      }
      let url: URL;
      try {
        url = new URL(image);
      } catch {
        throw badRequest(`[${field}[${index}].image_url] must be an HTTP(S) URL or base64 data URI`);
      }
      if (url.protocol !== "http:" && url.protocol !== "https:") {
        throw badRequest(`[${field}[${index}].image_url] must be an HTTP(S) URL or base64 data URI`);
      }
      return { type: "image", source: { type: "url", url: image } };
    }
    throw badRequest(`[${field}[${index}].type] must be [text] or [image_url]`);
  });
}

function anthropicMessages(request: Record<string, unknown>): { system?: unknown[]; messages: Record<string, unknown>[] } {
  if (!Array.isArray(request.messages) || request.messages.length === 0) {
    throw badRequest("chat_completion inference requires a non-empty [messages] array");
  }
  const system: unknown[] = [];
  const messages: Record<string, unknown>[] = [];
  for (const [index, value] of request.messages.entries()) {
    const message = object(value);
    if (!message || typeof message.role !== "string") {
      throw badRequest(`[messages[${index}]] requires a string [role]`);
    }
    const role = message.role;
    if (role === "system" || role === "developer") {
      system.push(...anthropicContentBlocks(message.content ?? "", `messages[${index}].content`));
      continue;
    }
    if (role === "tool") {
      if (typeof message.tool_call_id !== "string" || message.tool_call_id.length === 0) {
        throw badRequest(`[messages[${index}].tool_call_id] is required for tool messages`);
      }
      messages.push({
        role: "user",
        content: [{
          type: "tool_result",
          tool_use_id: message.tool_call_id,
          content: anthropicContentBlocks(message.content ?? "", `messages[${index}].content`),
        }],
      });
      continue;
    }
    if (role !== "user" && role !== "assistant") {
      throw badRequest(`[messages[${index}].role] must be [system], [developer], [user], [assistant], or [tool]`);
    }
    const contentBlocks = message.content === undefined || message.content === null
      ? []
      : anthropicContentBlocks(message.content, `messages[${index}].content`);
    const toolCalls = Array.isArray(message.tool_calls) ? message.tool_calls : [];
    if (role === "assistant") {
      for (const [toolIndex, value] of toolCalls.entries()) {
        const toolCall = object(value);
        const fn = object(toolCall?.function);
        if (!toolCall || typeof toolCall.id !== "string" || typeof fn?.name !== "string") {
          throw badRequest(`[messages[${index}].tool_calls[${toolIndex}]] requires [id] and [function.name]`);
        }
        const rawArguments = fn.arguments;
        let input: unknown = {};
        if (typeof rawArguments === "string" && rawArguments.trim().length > 0) {
          try {
            input = JSON.parse(rawArguments) as unknown;
          } catch {
            throw badRequest(`[messages[${index}].tool_calls[${toolIndex}].function.arguments] must be valid JSON`);
          }
        }
        if (!object(input)) throw badRequest(`[messages[${index}].tool_calls[${toolIndex}].function.arguments] must encode a JSON object`);
        contentBlocks.push({ type: "tool_use", id: toolCall.id, name: fn.name, input });
      }
    }
    messages.push({ role, content: contentBlocks.length === 1 && toolCalls.length === 0
      && typeof message.content === "string" ? message.content : contentBlocks });
  }
  if (messages.length === 0) throw badRequest("chat_completion inference requires at least one non-system message");
  return { ...(system.length === 0 ? {} : { system }), messages };
}

function anthropicToolChoice(value: unknown): Record<string, unknown> | undefined {
  if (value === undefined) return undefined;
  if (typeof value === "string") {
    const choices: Record<string, string> = { auto: "auto", none: "none", required: "any" };
    const type = choices[value];
    if (!type) throw badRequest("Anthropic [tool_choice] must be [auto], [none], [required], or a function choice");
    return { type };
  }
  const choice = object(value);
  const fn = object(choice?.function);
  if (!choice || choice.type !== "function" || typeof fn?.name !== "string") {
    throw badRequest("Anthropic [tool_choice] must be [auto], [none], [required], or a function choice");
  }
  return { type: "tool", name: fn.name };
}

function anthropicTools(value: unknown): Record<string, unknown>[] | undefined {
  if (value === undefined) return undefined;
  if (!Array.isArray(value)) throw badRequest("Anthropic [tools] must be an array");
  return value.map((entry, index) => {
    const tool = object(entry);
    const fn = object(tool?.function);
    if (!tool || tool.type !== "function" || typeof fn?.name !== "string" || fn.name.length === 0) {
      throw badRequest(`[tools[${index}]] requires a function [name]`);
    }
    const schema = object(fn.parameters) ?? { type: "object", properties: {} };
    return {
      name: fn.name,
      ...(typeof fn.description === "string" ? { description: fn.description } : {}),
      input_schema: { ...schema, type: "object", properties: object(schema.properties) ?? {} },
    };
  });
}

function anthropicPayload(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  stream: boolean,
): Record<string, unknown> {
  const configured = object(endpoint.task_settings) ?? {};
  const perRequest = request.task_settings === undefined ? {} : object(request.task_settings);
  if (!perRequest) throw badRequest("[task_settings] must be an object");
  const allowedSettings = ["max_tokens", "temperature", "top_p", "top_k"];
  const unknownSetting = Object.keys(perRequest).find((field) => !allowedSettings.includes(field));
  if (unknownSetting) throw badRequest(`Anthropic [task_settings] do not support [${unknownSetting}]`);
  const settings = { ...configured, ...perRequest };
  const maxTokens = request.max_completion_tokens ?? request.max_tokens ?? settings.max_tokens;
  if (!Number.isSafeInteger(maxTokens) || (maxTokens as number) <= 0) {
    throw badRequest("Anthropic inference requires a positive integer [max_tokens]");
  }
  for (const field of ["temperature", "top_p"] as const) {
    const value = request[field] ?? settings[field];
    if (value !== undefined && (typeof value !== "number" || !Number.isFinite(value))) {
      throw badRequest(`Anthropic inference [${field}] must be a number`);
    }
  }
  const topK = request.top_k ?? settings.top_k;
  if (topK !== undefined && !Number.isSafeInteger(topK)) {
    throw badRequest("Anthropic inference [top_k] must be an integer");
  }
  const payload: Record<string, unknown> = {
    model: anthropicModelId(endpoint, request),
    max_tokens: maxTokens,
    ...(stream ? { stream: true } : {}),
  };
  for (const field of ["temperature", "top_p", "top_k"] as const) {
    const value = request[field] ?? settings[field];
    if (value !== undefined) payload[field] = value;
  }
  const stop = request.stop ?? request.stop_sequences;
  if (stop !== undefined) {
    if (typeof stop !== "string" && (!Array.isArray(stop) || stop.some((item) => typeof item !== "string"))) {
      throw badRequest("Anthropic [stop] must be a string or an array of strings");
    }
    payload.stop_sequences = typeof stop === "string" ? [stop] : stop;
  }
  if (endpoint.task_type === "completion") {
    if (typeof request.input !== "string") throw badRequest("Anthropic completion inference requires [input] as a string");
    payload.messages = [{ role: "user", content: request.input }];
  } else if (endpoint.task_type === "chat_completion") {
    const mapped = anthropicMessages(request);
    if (mapped.system) payload.system = mapped.system;
    payload.messages = mapped.messages;
    const tools = anthropicTools(request.tools);
    if (tools?.length) payload.tools = tools;
    const toolChoice = anthropicToolChoice(request.tool_choice);
    if (toolChoice) payload.tool_choice = toolChoice;
  } else {
    throw badRequest(`Anthropic inference service does not support task type [${endpoint.task_type}]`);
  }
  return payload;
}

async function sendAnthropicRequest(
  endpoint: InferenceEndpointRecord,
  payload: Record<string, unknown>,
  timeoutMs: number,
  stream: boolean,
): Promise<Response> {
  let upstream: Response;
  try {
    await honorInferenceRateLimit(endpoint);
    const signal = defaultTimeoutSignal(timeoutMs);
    upstream = await safeHttpRequest(anthropicUrl(endpoint), {
      method: "POST",
      headers: anthropicHeaders(endpoint, stream),
      body: JSON.stringify(payload),
      ...(signal ? { signal } : {}),
    });
  } catch {
    throw new ApiError(502, "inference_exception", "unable to complete request to the Anthropic inference service");
  }
  if (!upstream.ok) throw new ApiError(502, "inference_exception", `Anthropic inference service returned HTTP status [${upstream.status}]`);
  if (stream && !upstream.body) throw new ApiError(502, "inference_exception", "Anthropic inference service returned no stream body");
  return upstream;
}

function anthropicTextBlocks(raw: Record<string, unknown>): Record<string, unknown>[] {
  if (!Array.isArray(raw.content)) return [];
  return raw.content.map(object).filter((block): block is Record<string, unknown> => block !== undefined);
}

function anthropicFinishReason(value: unknown): string {
  if (value === "max_tokens") return "length";
  if (value === "tool_use") return "tool_calls";
  if (value === "refusal") return "content_filter";
  return "stop";
}

export async function executeAnthropicInference(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Record<string, unknown>> {
  const response = await sendAnthropicRequest(endpoint, anthropicPayload(endpoint, request, false), timeoutMs, false);
  let raw: Record<string, unknown>;
  try {
    const parsed = object(await response.json() as unknown);
    if (!parsed) throw new Error("invalid response");
    raw = parsed;
  } catch {
    throw new ApiError(502, "inference_exception", "Anthropic inference service returned an invalid JSON response");
  }
  const content = anthropicTextBlocks(raw);
  if (endpoint.task_type === "completion") {
    return { completion: content.filter((block) => block.type === "text" && typeof block.text === "string")
      .map((block) => ({ result: block.text })) };
  }
  const text = content.filter((block) => block.type === "text" && typeof block.text === "string")
    .map((block) => block.text as string).join("");
  const toolCalls = content.filter((block) => block.type === "tool_use" && typeof block.id === "string" && typeof block.name === "string")
    .map((block, index) => ({
      index,
      id: block.id,
      type: "function",
      function: { name: block.name, arguments: JSON.stringify(object(block.input) ?? {}) },
    }));
  const usage = object(raw.usage) ?? {};
  const cacheReadTokens = typeof usage.cache_read_input_tokens === "number" ? usage.cache_read_input_tokens : 0;
  const cacheCreationTokens = typeof usage.cache_creation_input_tokens === "number" ? usage.cache_creation_input_tokens : 0;
  const inputTokens = typeof usage.input_tokens === "number" ? usage.input_tokens : 0;
  const promptTokens = inputTokens + cacheReadTokens + cacheCreationTokens;
  const completionTokens = typeof usage.output_tokens === "number" ? usage.output_tokens : 0;
  const hasCacheUsage = Object.hasOwn(usage, "cache_read_input_tokens") || Object.hasOwn(usage, "cache_creation_input_tokens");
  return {
    id: raw.id,
    object: "chat.completion",
    model: raw.model ?? anthropicModelId(endpoint, request),
    choices: [{
      index: 0,
      message: { role: "assistant", content: text || null, ...(toolCalls.length === 0 ? {} : { tool_calls: toolCalls }) },
      finish_reason: anthropicFinishReason(raw.stop_reason),
    }],
    usage: {
      prompt_tokens: promptTokens,
      completion_tokens: completionTokens,
      total_tokens: promptTokens + completionTokens,
      ...(hasCacheUsage ? { prompt_tokens_details: { cached_tokens: cacheReadTokens, cache_write_tokens: cacheCreationTokens } } : {}),
    },
  };
}

export async function anthropicCompletionStream(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Response> {
  if (endpoint.task_type !== "completion") throw badRequest("streaming Anthropic inference requires a [completion] endpoint");
  return sendAnthropicRequest(endpoint, anthropicPayload(endpoint, request, true), timeoutMs, true);
}

export async function anthropicChatCompletionStream(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Response> {
  if (endpoint.task_type !== "chat_completion") throw badRequest("streaming Anthropic inference requires a [chat_completion] endpoint");
  return sendAnthropicRequest(endpoint, anthropicPayload(endpoint, request, true), timeoutMs, true);
}

function anthropicStreamFrame(frame: string): { event: string; data: Record<string, unknown> | undefined } {
  const lines = frame.split(/\r?\n/);
  const event = lines.find((line) => line.startsWith("event:"))?.slice(6).trim() ?? "";
  const data = lines.filter((line) => line.startsWith("data:"))
    .map((line) => line.slice(5).trimStart()).join("\n");
  if (!data) return { event, data: undefined };
  try {
    return { event, data: object(JSON.parse(data) as unknown) };
  } catch {
    return { event, data: undefined };
  }
}

function anthropicStreamingError(): ApiError {
  return new ApiError(502, "inference_exception", "Anthropic inference service returned a streaming error");
}

export async function* wrapAnthropicCompletionStream(body: ReadableStream<Uint8Array>): AsyncGenerator<Uint8Array> {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  const encoder = new TextEncoder();
  let pending = "";
  const processFrame = (frame: string): { chunk?: Uint8Array; done: boolean } => {
    const { event, data } = anthropicStreamFrame(frame);
    if (event === "error" || data?.type === "error") throw anthropicStreamingError();
    if (!data) return { done: false };
    const eventType = data.type ?? event;
    const block = object(data.content_block);
    const delta = object(data.delta);
    const text = eventType === "content_block_start" && block?.type === "text"
      ? block.text
      : eventType === "content_block_delta" && delta?.type === "text_delta" ? delta.text : undefined;
    if (typeof text === "string" && text.length > 0) {
      return {
        chunk: encoder.encode(`event: message\ndata: ${JSON.stringify({ completion: [{ delta: text }] })}\n\n`),
        done: false,
      };
    }
    if (eventType === "message_stop") {
      return { chunk: encoder.encode("event: message\ndata: [DONE]\n\n"), done: true };
    }
    return { done: false };
  };
  while (true) {
    const { done, value } = await reader.read();
    pending += decoder.decode(value, { stream: !done });
    let boundary = pending.search(/\r?\n\r?\n/);
    while (boundary >= 0) {
      const frame = pending.slice(0, boundary);
      const delimiter = /^\r?\n\r?\n/.exec(pending.slice(boundary))?.[0].length ?? 2;
      pending = pending.slice(boundary + delimiter);
      const result = processFrame(frame);
      if (result.chunk) yield result.chunk;
      if (result.done) {
        await reader.cancel();
        return;
      }
      boundary = pending.search(/\r?\n\r?\n/);
    }
    if (done) break;
  }
  if (pending.trim()) {
    const result = processFrame(pending);
    if (result.chunk) yield result.chunk;
    if (result.done) return;
  }
  yield encoder.encode("event: message\ndata: [DONE]\n\n");
}

export async function* wrapAnthropicChatCompletionStream(body: ReadableStream<Uint8Array>): AsyncGenerator<Uint8Array> {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  const encoder = new TextEncoder();
  const toolCallIndices = new Map<number, number>();
  let pending = "";
  let id = "";
  let model = "";
  let inputTokens = 0;
  let outputTokens = 0;
  let cacheReadTokens = 0;
  let cacheCreationTokens = 0;
  let nextToolCallIndex = 0;
  const chunk = (choices: unknown[], usage?: Record<string, number>): Uint8Array => encoder.encode(
    `event: message\ndata: ${JSON.stringify({ chat_completion: {
      id,
      object: "chat.completion.chunk",
      model,
      choices,
      ...(usage ? { usage } : {}),
    } })}\n\n`,
  );
  const choice = (delta: Record<string, unknown>, finishReason: string | null = null): unknown => ({
    index: 0,
    delta,
    finish_reason: finishReason,
  });
  const processFrame = (frame: string): { chunks: Uint8Array[]; done: boolean } => {
    const { event, data } = anthropicStreamFrame(frame);
    if (event === "error" || data?.type === "error") throw anthropicStreamingError();
    if (!data) return { chunks: [], done: false };
    const eventType = data.type ?? event;
    if (eventType === "message_start") {
      const message = object(data.message) ?? {};
      id = typeof message.id === "string" ? message.id : id;
      model = typeof message.model === "string" ? message.model : model;
      const usage = object(message.usage) ?? {};
      inputTokens = typeof usage.input_tokens === "number" ? usage.input_tokens : inputTokens;
      outputTokens = typeof usage.output_tokens === "number" ? usage.output_tokens : outputTokens;
      cacheReadTokens = typeof usage.cache_read_input_tokens === "number" ? usage.cache_read_input_tokens : cacheReadTokens;
      cacheCreationTokens = typeof usage.cache_creation_input_tokens === "number" ? usage.cache_creation_input_tokens : cacheCreationTokens;
      return { chunks: [chunk([choice({ role: "assistant" })])], done: false };
    }
    if (eventType === "content_block_start") {
      const block = object(data.content_block) ?? {};
      const blockIndex = data.index;
      if (block.type === "tool_use" && Number.isSafeInteger(blockIndex)
        && typeof block.id === "string" && typeof block.name === "string") {
        const toolIndex = nextToolCallIndex++;
        toolCallIndices.set(blockIndex as number, toolIndex);
        const argumentsValue = object(block.input);
        return { chunks: [chunk([choice({ tool_calls: [{
          index: toolIndex,
          id: block.id,
          type: "function",
          function: { name: block.name, arguments: argumentsValue && Object.keys(argumentsValue).length > 0 ? JSON.stringify(argumentsValue) : "" },
        }] })])], done: false };
      }
      if (block.type === "text" && typeof block.text === "string" && block.text.length > 0) {
        return { chunks: [chunk([choice({ content: block.text })])], done: false };
      }
      return { chunks: [], done: false };
    }
    if (eventType === "content_block_delta") {
      const blockIndex = data.index;
      const delta = object(data.delta) ?? {};
      if (delta.type === "text_delta" && typeof delta.text === "string" && delta.text.length > 0) {
        return { chunks: [chunk([choice({ content: delta.text })])], done: false };
      }
      if (delta.type === "input_json_delta" && typeof delta.partial_json === "string" && Number.isSafeInteger(blockIndex)) {
        const toolIndex = toolCallIndices.get(blockIndex as number);
        if (toolIndex !== undefined) {
          return { chunks: [chunk([choice({ tool_calls: [{ index: toolIndex, function: { arguments: delta.partial_json } }] })])], done: false };
        }
      }
      if (delta.type === "thinking_delta" && typeof delta.thinking === "string" && delta.thinking.length > 0) {
        return { chunks: [chunk([choice({ reasoning_content: delta.thinking })])], done: false };
      }
      return { chunks: [], done: false };
    }
    if (eventType === "message_delta") {
      const delta = object(data.delta) ?? {};
      const usage = object(data.usage) ?? {};
      outputTokens = typeof usage.output_tokens === "number" ? usage.output_tokens : outputTokens;
      inputTokens = typeof usage.input_tokens === "number" ? usage.input_tokens : inputTokens;
      cacheReadTokens = typeof usage.cache_read_input_tokens === "number" ? usage.cache_read_input_tokens : cacheReadTokens;
      cacheCreationTokens = typeof usage.cache_creation_input_tokens === "number" ? usage.cache_creation_input_tokens : cacheCreationTokens;
      if (typeof delta.stop_reason === "string") {
        return { chunks: [chunk([choice({}, anthropicFinishReason(delta.stop_reason))])], done: false };
      }
      return { chunks: [], done: false };
    }
    if (eventType === "message_stop") {
      const promptTokens = inputTokens + cacheReadTokens + cacheCreationTokens;
      const usage = { prompt_tokens: promptTokens, completion_tokens: outputTokens, total_tokens: promptTokens + outputTokens };
      return {
        chunks: [chunk([], usage), encoder.encode("event: message\ndata: [DONE]\n\n")],
        done: true,
      };
    }
    return { chunks: [], done: false };
  };
  while (true) {
    const { done, value } = await reader.read();
    pending += decoder.decode(value, { stream: !done });
    let boundary = pending.search(/\r?\n\r?\n/);
    while (boundary >= 0) {
      const frame = pending.slice(0, boundary);
      const delimiter = /^\r?\n\r?\n/.exec(pending.slice(boundary))?.[0].length ?? 2;
      pending = pending.slice(boundary + delimiter);
      const result = processFrame(frame);
      for (const value of result.chunks) yield value;
      if (result.done) {
        await reader.cancel();
        return;
      }
      boundary = pending.search(/\r?\n\r?\n/);
    }
    if (done) break;
  }
  if (pending.trim()) {
    const result = processFrame(pending);
    for (const value of result.chunks) yield value;
    if (result.done) return;
  }
  yield encoder.encode("event: message\ndata: [DONE]\n\n");
}

async function sendOpenAiRequest(
  endpoint: InferenceEndpointRecord,
  payload: Record<string, unknown>,
  timeoutMs: number,
  originalRequest: Record<string, unknown>,
): Promise<unknown> {
  let upstream: Response;
  const providerName = inferenceProviderName(endpoint);
  try {
    await honorInferenceRateLimit(endpoint);
    const signal = defaultTimeoutSignal(timeoutMs);
    upstream = await safeHttpRequest(openAiUrl(endpoint), {
      method: "POST",
      headers: await openAiHeaders(endpoint, originalRequest, timeoutMs),
      body: JSON.stringify(payload),
      ...(signal ? { signal } : {}),
    });
  } catch {
    throw new ApiError(502, "inference_exception", `unable to complete request to the ${providerName} inference service`);
  }
  if (!upstream.ok) throw new ApiError(502, "inference_exception", `${providerName} inference service returned HTTP status [${upstream.status}]`);
  try {
    return await upstream.json() as unknown;
  } catch {
    throw new ApiError(502, "inference_exception", `${providerName} inference service returned an invalid JSON response`);
  }
}

export async function executeOpenAiInference(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Record<string, unknown>> {
  if (endpoint.service === "hugging_face") return executeHuggingFaceInference(endpoint, request, timeoutMs);
  const providerName = inferenceProviderName(endpoint);
  if (endpoint.task_type === "chat_completion") {
    if (endpoint.service === "azureopenai") {
      throw badRequest("Azure OpenAI [chat_completion] inference only supports the [_stream] API");
    }
    if (endpoint.service === "nvidia") {
      throw badRequest("NVIDIA chat_completion endpoints use the [_stream] API");
    }
    if (!Array.isArray(request.messages) || request.messages.length === 0
      || request.messages.some((message) => object(message) === undefined)) {
      throw badRequest("chat_completion inference requires a non-empty [messages] array of objects");
    }
    const taskSettings = endpoint.service === "openshift_ai"
      ? openShiftAiTaskSettings(endpoint, request)
      : openAiTaskSettings(endpoint, request);
    const payload: Record<string, unknown> = {
      ...taskSettings,
      ...request,
      ...(endpoint.service === "azureopenai" ? {} : {
        model: openAiRequestModelId(endpoint, request),
      }),
    };
    delete payload.task_settings;
    if (endpoint.service === "azureopenai") {
      delete payload.model;
      delete payload.user;
      if (typeof taskSettings.user === "string") payload.user = taskSettings.user;
    }
    const raw = object(await sendOpenAiRequest(endpoint, payload, timeoutMs, request));
    if (!raw || !Array.isArray(raw.choices) || raw.choices.length === 0) {
      throw new ApiError(502, "inference_exception", `${inferenceProviderName(endpoint)} inference service returned no chat completion choices`);
    }
    return raw;
  }
  if (endpoint.task_type === "rerank" && endpoint.service === "nvidia") {
    if (typeof request.query !== "string" || request.query.length === 0) {
      throw badRequest("NVIDIA rerank inference requires [query] as a non-empty string");
    }
    const input = typeof request.input === "string" ? [request.input] : request.input;
    if (!Array.isArray(input) || input.length === 0 || input.some((value) => typeof value !== "string" || value.length === 0)) {
      throw badRequest("NVIDIA rerank inference requires [input] as a non-empty string or array of strings");
    }
    const taskSettings = openAiTaskSettings(endpoint, request);
    const truncate = taskSettings.truncate;
    if (truncate !== undefined && truncate !== "END" && truncate !== "NONE") {
      throw badRequest("NVIDIA rerank [task_settings.truncate] must be [END] or [NONE]");
    }
    const payload: Record<string, unknown> = {
      model: openAiModelId(endpoint),
      query: { text: request.query },
      passages: input.map((text) => ({ text })),
      ...(truncate === undefined ? {} : { truncate }),
    };
    const raw = object(await sendOpenAiRequest(endpoint, payload, timeoutMs, request));
    const rankings = Array.isArray(raw?.rankings)
      ? raw.rankings.map(object).filter((value): value is Record<string, unknown> => value !== undefined)
      : [];
    if (rankings.length === 0) {
      throw new ApiError(502, "inference_exception", "NVIDIA inference service returned no reranking results");
    }
    const topN = request.top_n;
    if (topN !== undefined && (!Number.isSafeInteger(topN) || (topN as number) <= 0)) {
      throw badRequest("[top_n] must be a positive integer");
    }
    const returnDocuments = request.return_documents === true;
    const results = rankings.slice(0, typeof topN === "number" ? topN : rankings.length).map((ranking) => {
      const index = ranking.index;
      const relevanceScore = ranking.logit ?? ranking.relevance_score ?? ranking.score;
      if (!Number.isSafeInteger(index) || (index as number) < 0 || (index as number) >= input.length
        || typeof relevanceScore !== "number" || !Number.isFinite(relevanceScore)) {
        throw new ApiError(502, "inference_exception", "NVIDIA inference service returned invalid reranking results");
      }
      return {
        index,
        relevance_score: relevanceScore,
        ...(returnDocuments ? { text: input[index as number] } : {}),
      };
    });
    return { rerank: results };
  }
  if (endpoint.task_type === "rerank" && endpoint.service === "contextualai") {
    if (typeof request.query !== "string" || request.query.length === 0) {
      throw badRequest("Contextual AI rerank inference requires [query] as a non-empty string");
    }
    const documents = typeof request.input === "string" ? [request.input] : request.input;
    if (!Array.isArray(documents) || documents.length === 0
      || documents.some((value) => typeof value !== "string" || value.length === 0)) {
      throw badRequest("Contextual AI rerank inference requires [input] as a non-empty string or array of strings");
    }
    const taskSettings = contextualAiTaskSettings(endpoint, request);
    const topN = request.top_n ?? taskSettings.top_n;
    if (topN !== undefined && (!Number.isSafeInteger(topN) || (topN as number) <= 0)) {
      throw badRequest("Contextual AI rerank [top_n] must be a positive integer");
    }
    const payload: Record<string, unknown> = {
      model: openAiModelId(endpoint),
      query: request.query,
      documents,
      ...(topN === undefined ? {} : { top_n: topN }),
      ...(typeof taskSettings.instruction === "string" ? { instruction: taskSettings.instruction } : {}),
    };
    const raw = object(await sendOpenAiRequest(endpoint, payload, timeoutMs, request));
    const results = Array.isArray(raw?.results)
      ? raw.results.map(object).filter((value): value is Record<string, unknown> => value !== undefined)
      : [];
    if (results.length === 0) {
      throw new ApiError(502, "inference_exception", "Contextual AI inference service returned no reranking results");
    }
    return {
      rerank: results.slice(0, typeof topN === "number" ? topN : results.length).map((result) => {
        if (!Number.isSafeInteger(result.index) || (result.index as number) < 0
          || (result.index as number) >= documents.length
          || typeof result.relevance_score !== "number" || !Number.isFinite(result.relevance_score)) {
          throw new ApiError(502, "inference_exception", "Contextual AI inference service returned invalid reranking results");
        }
        return { index: result.index, relevance_score: result.relevance_score };
      }),
    };
  }
  if (endpoint.task_type === "rerank" && (endpoint.service === "jinaai" || endpoint.service === "openshift_ai")) {
    const serviceName = inferenceProviderName(endpoint);
    if (typeof request.query !== "string" || request.query.length === 0) {
      throw badRequest(`${serviceName} rerank inference requires [query] as a non-empty string`);
    }
    const documents = typeof request.input === "string" ? [request.input] : request.input;
    if (!Array.isArray(documents) || documents.length === 0
      || documents.some((value) => typeof value !== "string" || value.length === 0)) {
      throw badRequest(`${serviceName} rerank inference requires [input] as a non-empty string or array of strings`);
    }
    const taskSettings = endpoint.service === "jinaai"
      ? jinaAiTaskSettings(endpoint, request)
      : openShiftAiTaskSettings(endpoint, request);
    const topN = request.top_n ?? taskSettings.top_n;
    if (topN !== undefined && (!Number.isSafeInteger(topN) || (topN as number) <= 0)) {
      throw badRequest(`${serviceName} [top_n] must be a positive integer`);
    }
    const returnDocuments = request.return_documents ?? taskSettings.return_documents;
    if (returnDocuments !== undefined && typeof returnDocuments !== "boolean") {
      throw badRequest(`${serviceName} [return_documents] must be a boolean`);
    }
    const payload: Record<string, unknown> = {
      model: openAiModelId(endpoint),
      query: request.query,
      documents,
      ...(topN === undefined ? {} : { top_n: topN }),
      ...(returnDocuments === undefined ? {} : { return_documents: returnDocuments }),
    };
    const raw = object(await sendOpenAiRequest(endpoint, payload, timeoutMs, request));
    const ranked = Array.isArray(raw?.results)
      ? raw.results.map(object).filter((value): value is Record<string, unknown> => value !== undefined)
      : [];
    if (ranked.length === 0) throw new ApiError(502, "inference_exception", `${serviceName} inference service returned no reranking results`);
    const results = ranked.map((result) => {
      const index = result.index;
      const score = result.relevance_score;
      if (!Number.isSafeInteger(index) || (index as number) < 0 || (index as number) >= documents.length
        || typeof score !== "number" || !Number.isFinite(score)) {
        throw new ApiError(502, "inference_exception", `${serviceName} inference service returned invalid reranking results`);
      }
      const document = result.document;
      const text = typeof document === "string" ? document : object(document)?.text;
      return { index, relevance_score: score, ...(typeof text === "string" ? { text } : {}) };
    });
    return { rerank: results };
  }
  if (endpoint.task_type === "rerank" && endpoint.service === "voyageai") {
    if (typeof request.query !== "string" || request.query.length === 0) {
      throw badRequest("VoyageAI rerank inference requires [query] as a non-empty string");
    }
    const documents = typeof request.input === "string" ? [request.input] : request.input;
    if (!Array.isArray(documents) || documents.length === 0
      || documents.some((value) => typeof value !== "string" || value.length === 0)) {
      throw badRequest("VoyageAI rerank inference requires [input] as a non-empty string or array of strings");
    }
    const taskSettings = voyageAiTaskSettings(endpoint, request);
    const topK = request.top_n ?? request.top_k ?? taskSettings.top_k;
    if (topK !== undefined && (!Number.isSafeInteger(topK) || (topK as number) <= 0)) {
      throw badRequest("VoyageAI [top_k] must be a positive integer");
    }
    const returnDocuments = request.return_documents ?? taskSettings.return_documents;
    if (returnDocuments !== undefined && typeof returnDocuments !== "boolean") {
      throw badRequest("VoyageAI [return_documents] must be a boolean");
    }
    const payload: Record<string, unknown> = {
      model: openAiModelId(endpoint),
      query: request.query,
      documents,
      ...(topK === undefined ? {} : { top_k: topK }),
      ...(returnDocuments === undefined ? {} : { return_documents: returnDocuments }),
      ...(taskSettings.truncation === undefined ? {} : { truncation: taskSettings.truncation }),
    };
    const raw = object(await sendOpenAiRequest(endpoint, payload, timeoutMs, request));
    const data = Array.isArray(raw?.data)
      ? raw.data.map(object).filter((value): value is Record<string, unknown> => value !== undefined)
      : [];
    if (data.length === 0) throw new ApiError(502, "inference_exception", "VoyageAI inference service returned no reranking results");
    const results = data.map((result) => {
      const index = result.index;
      const score = result.relevance_score;
      if (!Number.isSafeInteger(index) || (index as number) < 0 || (index as number) >= documents.length
        || typeof score !== "number" || !Number.isFinite(score)) {
        throw new ApiError(502, "inference_exception", "VoyageAI inference service returned invalid reranking results");
      }
      return {
        index,
        relevance_score: score,
        ...(typeof result.document === "string" ? { text: result.document } : {}),
      };
    });
    return { rerank: results };
  }
  const input = request.input;
  const jinaai = endpoint.service === "jinaai";
  const voyageai = endpoint.service === "voyageai";
  const openshiftai = endpoint.service === "openshift_ai";
  const jinaAiEmbedding = jinaai && (endpoint.task_type === "embedding" || endpoint.task_type === "text_embedding");
  const standardInput = typeof input === "string" || Array.isArray(input) && input.every((value) => typeof value === "string");
  if (!jinaAiEmbedding && (!standardInput || Array.isArray(input) && input.length === 0)) {
    throw badRequest("inference request requires [input] as a string or an array of strings");
  }
  const taskSettings = openshiftai
    ? openShiftAiTaskSettings(endpoint, request)
    : jinaai
    ? jinaAiTaskSettings(endpoint, request)
    : voyageai ? voyageAiTaskSettings(endpoint, request) : openAiTaskSettings(endpoint, request);
  const payload: Record<string, unknown> = {
    ...(endpoint.service === "nvidia" || jinaai || voyageai || openshiftai ? {} : taskSettings),
    ...(endpoint.service === "azureopenai" ? {} : { model: openAiModelId(endpoint) }),
  };
  if (endpoint.task_type === "text_embedding" || endpoint.task_type === "embedding") {
    const mistral = endpoint.service === "mistral";
    const llama = endpoint.service === "llama";
    const inputs: unknown[] = jinaAiEmbedding
      ? jinaAiEmbeddingInputs(endpoint, input)
      : typeof input === "string" ? [input] : input as string[];
    if (!mistral && !llama && !jinaai) payload.input = input;
    if (!mistral && !llama && !jinaai && typeof endpoint.service_settings.dimensions === "number") {
      payload.dimensions = endpoint.service_settings.dimensions;
    }
    if (endpoint.service === "azureopenai" && request.input_type !== undefined) {
      if (typeof request.input_type !== "string"
        || !["unspecified", "ingest", "search", "internal_ingest", "internal_search"].includes(request.input_type.toLowerCase())) {
        throw badRequest("Azure OpenAI [input_type] must be [unspecified], [ingest], or [search]");
      }
      payload.input_type = request.input_type;
    }
    if (openshiftai && request.input_type !== undefined
      && (typeof request.input_type !== "string"
        || !["unspecified", "internal"].includes(request.input_type.toLowerCase()))) {
      throw badRequest("OpenShift AI [input_type] must be [unspecified] or [internal]");
    }
    if (endpoint.service === "nvidia") {
      const configuredInputType = request.input_type ?? taskSettings.input_type ?? "search";
      if (typeof configuredInputType !== "string" || !["ingest", "search"].includes(configuredInputType.toLowerCase())) {
        throw badRequest("NVIDIA [input_type] must be [ingest] or [search]");
      }
      payload.input_type = configuredInputType.toLowerCase() === "ingest" ? "passage" : "query";
      const configuredTruncate = taskSettings.truncate ?? "NONE";
      if (typeof configuredTruncate !== "string" || !["END", "NONE", "START"].includes(configuredTruncate.toUpperCase())) {
        throw badRequest("NVIDIA [task_settings.truncate] must be [END], [NONE], or [START]");
      }
      payload.truncate = configuredTruncate.toUpperCase();
    }
    const embeddings: unknown[] = [];
    const truncationFlags: boolean[] = [];
    const maxInputTokens = (mistral || llama || openshiftai || endpoint.service === "azureopenai")
      && typeof endpoint.service_settings.max_input_tokens === "number"
      ? endpoint.service_settings.max_input_tokens
      : undefined;
    const batchSize = mistral ? 96
      : llama ? 20
        : openshiftai ? 20
        : jinaai ? (taskSettings.late_chunking === true ? 1 : 2_048)
          : voyageai ? voyageAiEmbeddingBatchSize(endpoint) : inputs.length;
    for (let start = 0; start < inputs.length; start += batchSize) {
      const inputBatch = inputs.slice(start, start + batchSize);
      const truncatedInputs = inputBatch.map((value) => maxInputTokens === undefined
        ? value
        : typeof value === "string" ? value.slice(0, maxInputTokens * 3) : value);
      const batchPayload = mistral
        ? { ...payload, input: truncatedInputs, encoding_format: "float" }
        : llama
          ? { model_id: openAiModelId(endpoint), contents: truncatedInputs }
          : jinaai
            ? jinaAiEmbeddingsPayload(endpoint, inputBatch, taskSettings, request)
            : voyageai
              ? voyageAiEmbeddingsPayload(endpoint, inputBatch as string[], taskSettings, request)
            : openshiftai ? { ...payload, input: truncatedInputs }
            : payload;
      const response = await sendOpenAiRequest(endpoint, batchPayload, timeoutMs, request);
      if (llama) {
        const responseObject = object(response);
        const batchEmbeddings = Array.isArray(response)
          ? response
          : Array.isArray(responseObject?.embeddings) ? responseObject.embeddings : [];
        if (batchEmbeddings.length !== inputBatch.length) {
          throw new ApiError(502, "inference_exception", "Llama inference service returned an invalid number of embeddings");
        }
        embeddings.push(...batchEmbeddings);
      } else {
        const raw = object(response);
        const data = Array.isArray(raw?.data)
          ? raw.data.map(object).filter((value): value is Record<string, unknown> => value !== undefined)
          : [];
        if ((mistral || jinaai || voyageai || openshiftai || endpoint.service === "azureopenai") && data.length !== inputBatch.length) {
          throw new ApiError(502, "inference_exception", `${providerName} inference service returned an invalid number of embeddings`);
        }
        const ordered = jinaai || voyageai
          ? data
          : data.sort((left, right) => Number(left.index ?? 0) - Number(right.index ?? 0));
        embeddings.push(...ordered.map((item) => item.embedding));
      }
      truncationFlags.push(...inputBatch.map((value) => typeof value === "string"
        && maxInputTokens !== undefined && value.length > maxInputTokens * 3));
    }
    const embeddingType = endpoint.service_settings.embedding_type;
    const integerEmbeddings = (jinaai || voyageai) && typeof embeddingType === "string"
      && ["int8", "byte", "bit", "binary"].includes(embeddingType.toLowerCase());
    if (embeddings.some((embedding) => !Array.isArray(embedding)
      || embedding.some((value) => typeof value !== "number" || !Number.isFinite(value)
        || integerEmbeddings && (!Number.isSafeInteger(value) || value < -128 || value > 127)))) {
      throw new ApiError(502, "inference_exception", `${providerName} inference service returned invalid embedding values`);
    }
    const responseField = endpoint.task_type === "embedding" ? "embeddings" : "text_embedding";
    return { [responseField]: embeddings.map((embedding, index) => ({
      embedding,
      ...(mistral || llama || openshiftai || endpoint.service === "azureopenai" ? { is_truncated: truncationFlags[index] ?? false } : {}),
    })) };
  }
  if (endpoint.task_type === "completion") {
    if (Array.isArray(input)) throw badRequest("completion inference accepts a single string input");
    payload.messages = [{ role: "user", content: input }];
    if (endpoint.service === "mistral") delete payload.input;
    const raw = object(await sendOpenAiRequest(endpoint, payload, timeoutMs, request));
    const choices = Array.isArray(raw?.choices) ? raw.choices.map(object).filter((value): value is Record<string, unknown> => value !== undefined) : [];
    if (choices.length === 0) throw new ApiError(502, "inference_exception", `${providerName} inference service returned no completion choices`);
    const results = choices.map((choice) => {
      const message = object(choice.message);
      return { result: String(message?.content ?? choice.text ?? "") };
    });
    return { completion: results };
  }
  throw badRequest(`OpenAI inference service does not support task type [${endpoint.task_type}]`);
}

function huggingFaceInput(request: Record<string, unknown>, taskType: string): string[] {
  const input = request.input;
  if (typeof input === "string") return [input];
  if (Array.isArray(input) && input.length > 0 && input.every((value) => typeof value === "string")) {
    return input as string[];
  }
  throw badRequest(`${taskType} inference requires [input] as a string or a non-empty array of strings`);
}

function truncateHuggingFaceInputs(inputs: string[], maxInputTokens: number | undefined): { inputs: string[]; flags: boolean[] } {
  if (maxInputTokens === undefined) return { inputs, flags: inputs.map(() => false) };
  return {
    inputs: inputs.map((input) => Array.from(input).slice(0, maxInputTokens * 3).join("")),
    flags: inputs.map((input) => Array.from(input).length > maxInputTokens * 3),
  };
}

function huggingFaceModelId(endpoint: InferenceEndpointRecord, request: Record<string, unknown>): string | undefined {
  if (request.model !== undefined && typeof request.model !== "string") {
    throw badRequest("Hugging Face [model] must be a string");
  }
  if (typeof request.model === "string") return request.model;
  return typeof endpoint.service_settings.model_id === "string" ? endpoint.service_settings.model_id : undefined;
}

async function executeHuggingFaceInference(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Record<string, unknown>> {
  const providerName = "Hugging Face";
  if (endpoint.task_type === "text_embedding" || endpoint.task_type === "sparse_embedding") {
    const input = huggingFaceInput(request, endpoint.task_type);
    if (request.input_type !== undefined && (typeof request.input_type !== "string"
      || !["unspecified", "internal"].includes(request.input_type.toLowerCase()))) {
      throw badRequest("Hugging Face [input_type] must be [unspecified] or [internal]");
    }
    const maxInputTokens = endpoint.task_type === "sparse_embedding"
      ? 512
      : typeof endpoint.service_settings.max_input_tokens === "number"
        ? endpoint.service_settings.max_input_tokens
        : undefined;
    const truncated = truncateHuggingFaceInputs(input, maxInputTokens);
    const raw = await sendOpenAiRequest(endpoint, { inputs: truncated.inputs }, timeoutMs, request);
    if (endpoint.task_type === "text_embedding") {
      const response = object(raw);
      const embeddings = Array.isArray(raw) ? raw : Array.isArray(response?.embeddings) ? response.embeddings : undefined;
      if (!embeddings || embeddings.length !== input.length
        || embeddings.some((embedding) => !Array.isArray(embedding)
          || embedding.some((value) => typeof value !== "number" || !Number.isFinite(value)))) {
        throw new ApiError(502, "inference_exception", "Hugging Face inference service returned invalid embeddings");
      }
      return { text_embedding: embeddings.map((embedding) => ({ embedding })) };
    }
    if (!Array.isArray(raw) || raw.length !== input.length) {
      throw new ApiError(502, "inference_exception", "Hugging Face inference service returned invalid sparse embeddings");
    }
    const sparseEmbeddings = raw.map((entry) => {
      const tokens = object(entry);
      if (!tokens || Object.values(tokens).some((weight) => typeof weight !== "number" || !Number.isFinite(weight))) {
        throw new ApiError(502, "inference_exception", "Hugging Face inference service returned invalid sparse embedding values");
      }
      return Object.fromEntries(Object.entries(tokens).map(([token, weight]) => [token, weight]));
    });
    return {
      sparse_embedding: sparseEmbeddings.map((embedding, index) => ({
        is_truncated: truncated.flags[index] ?? false,
        embedding,
      })),
    };
  }

  if (endpoint.task_type === "rerank") {
    const documents = huggingFaceInput(request, endpoint.task_type);
    if (typeof request.query !== "string" || request.query.length === 0) {
      throw badRequest("Hugging Face rerank inference requires [query] as a non-empty string");
    }
    const requestSettings = object(request.task_settings);
    if (request.task_settings !== undefined && !requestSettings) throw badRequest("[task_settings] must be an object");
    const configuredSettings = endpoint.task_settings ?? {};
    const topN = request.top_n ?? requestSettings?.top_n ?? configuredSettings.top_n;
    const returnDocuments = request.return_documents ?? requestSettings?.return_documents ?? configuredSettings.return_documents;
    if (topN !== undefined && (!Number.isSafeInteger(topN) || (topN as number) <= 0)) {
      throw badRequest("Hugging Face rerank [top_n] must be a positive integer");
    }
    if (returnDocuments !== undefined && typeof returnDocuments !== "boolean") {
      throw badRequest("Hugging Face rerank [return_documents] must be a boolean");
    }
    const payload = {
      texts: documents,
      query: request.query,
      ...(returnDocuments === undefined ? {} : { return_text: returnDocuments }),
      ...(topN === undefined ? {} : { top_n: topN }),
    };
    const raw = await sendOpenAiRequest(endpoint, payload, timeoutMs, request);
    if (!Array.isArray(raw) || raw.length === 0) {
      throw new ApiError(502, "inference_exception", "Hugging Face inference service returned no reranking results");
    }
    const ranked = raw.map((entry) => {
      const result = object(entry);
      if (!result || !Number.isSafeInteger(result.index) || (result.index as number) < 0
        || (result.index as number) >= documents.length || typeof result.score !== "number" || !Number.isFinite(result.score)) {
        throw new ApiError(502, "inference_exception", "Hugging Face inference service returned invalid reranking results");
      }
      return {
        index: result.index as number,
        relevance_score: result.score,
        ...(typeof result.text === "string" ? { text: result.text } : {}),
      };
    }).sort((left, right) => right.relevance_score - left.relevance_score);
    return { rerank: ranked.slice(0, typeof topN === "number" ? topN : ranked.length) };
  }

  if (endpoint.task_type === "completion" || endpoint.task_type === "chat_completion") {
    const messages = endpoint.task_type === "completion"
      ? (typeof request.input === "string" ? [{ role: "user", content: request.input }] : undefined)
      : request.messages;
    if (endpoint.task_type === "completion" && messages === undefined) {
      throw badRequest("completion inference accepts a single string [input]");
    }
    if (!Array.isArray(messages) || messages.length === 0 || messages.some((message) => object(message) === undefined)) {
      throw badRequest("chat_completion inference requires a non-empty [messages] array of objects");
    }
    const taskSettings = endpoint.service === "openshift_ai"
      ? openShiftAiTaskSettings(endpoint, request)
      : openAiTaskSettings(endpoint, request);
    const payload: Record<string, unknown> = { ...taskSettings, ...request, messages };
    const modelId = huggingFaceModelId(endpoint, request);
    if (modelId === undefined) delete payload.model;
    else payload.model = modelId;
    delete payload.input;
    delete payload.task_settings;
    delete payload.input_type;
    delete payload.top_n;
    delete payload.return_documents;
    const raw = object(await sendOpenAiRequest(endpoint, payload, timeoutMs, request));
    const choices = Array.isArray(raw?.choices)
      ? raw.choices.map(object).filter((value): value is Record<string, unknown> => value !== undefined)
      : [];
    if (choices.length === 0) {
      throw new ApiError(502, "inference_exception", `${providerName} inference service returned no completion choices`);
    }
    if (endpoint.task_type === "chat_completion") return raw!;
    return {
      completion: choices.map((choice) => {
        const message = object(choice.message);
        return { result: String(message?.content ?? choice.text ?? "") };
      }),
    };
  }

  throw badRequest(`Hugging Face inference service does not support task type [${endpoint.task_type}]`);
}

function cohereModelId(endpoint: InferenceEndpointRecord): string {
  const modelId = endpoint.service_settings.model_id;
  if (typeof modelId !== "string" || modelId.length === 0) {
    throw badRequest("Cohere inference service requires [service_settings.model_id]");
  }
  return modelId;
}

function cohereUrl(endpoint: InferenceEndpointRecord, operation: "chat" | "embed" | "rerank"): URL {
  const configured = endpoint.service_settings.url;
  const baseUrl = typeof configured === "string" ? configured : "https://api.cohere.ai";
  try {
    const url = new URL(`/v2/${operation}`, baseUrl);
    if (url.protocol !== "https:" && url.protocol !== "http:") throw new Error("unsupported protocol");
    return url;
  } catch {
    throw badRequest("Cohere inference [service_settings.url] must be an absolute HTTP or HTTPS URL");
  }
}

function cohereHeaders(endpoint: InferenceEndpointRecord): Headers {
  const apiKey = endpoint.service_settings.api_key;
  if (typeof apiKey !== "string" || apiKey.length === 0) {
    throw badRequest("Cohere inference service requires [service_settings.api_key]");
  }
  return new Headers({
    "content-type": "application/json",
    authorization: `Bearer ${apiKey}`,
    "request-source": "unspecified:elasticsearch",
  });
}

function cohereTaskSettings(endpoint: InferenceEndpointRecord, request: Record<string, unknown>): Record<string, unknown> {
  const configured = object(endpoint.task_settings) ?? {};
  const requestValue = request.task_settings;
  const perRequest = requestValue === undefined ? {} : object(requestValue);
  if (!perRequest) throw badRequest("[task_settings] must be an object");
  const settings = { ...configured, ...perRequest };
  const allowed = endpoint.task_type === "text_embedding"
    ? ["input_type", "truncate"]
    : endpoint.task_type === "rerank" ? ["top_n", "return_documents", "max_chunks_per_doc"] : [];
  const unknownField = Object.keys(settings).find((field) => !allowed.includes(field));
  if (unknownField) throw badRequest(`Cohere [${endpoint.task_type}] task settings do not support [${unknownField}]`);
  return settings;
}

async function sendCohereRequest(
  endpoint: InferenceEndpointRecord,
  operation: "chat" | "embed" | "rerank",
  payload: Record<string, unknown>,
  timeoutMs: number,
): Promise<unknown> {
  const providerName = "Cohere";
  const url = cohereUrl(endpoint, operation);
  const headers = cohereHeaders(endpoint);
  let upstream: Response;
  try {
    await honorInferenceRateLimit(endpoint);
    const signal = defaultTimeoutSignal(timeoutMs);
    upstream = await safeHttpRequest(url, {
      method: "POST",
      headers,
      body: JSON.stringify(payload),
      ...(signal ? { signal } : {}),
    });
  } catch {
    throw new ApiError(502, "inference_exception", `unable to complete request to the ${providerName} inference service`);
  }
  if (!upstream.ok) throw new ApiError(502, "inference_exception", `${providerName} inference service returned HTTP status [${upstream.status}]`);
  try {
    return await upstream.json() as unknown;
  } catch {
    throw new ApiError(502, "inference_exception", `${providerName} inference service returned an invalid JSON response`);
  }
}

function cohereInput(request: Record<string, unknown>): string[] {
  const input = request.input;
  const values = typeof input === "string" ? [input] : input;
  if (!Array.isArray(values) || values.length === 0
    || values.some((value) => typeof value !== "string" || value.length === 0)) {
    throw badRequest("Cohere inference requires [input] as a non-empty string or array of non-empty strings");
  }
  return values as string[];
}

function cohereInputType(value: unknown): string {
  if (typeof value !== "string") throw badRequest("Cohere [input_type] must be a string");
  const inputType = value.toLowerCase();
  const mappings: Record<string, string> = {
    ingest: "search_document",
    internal_ingest: "search_document",
    search: "search_query",
    internal_search: "search_query",
    classification: "classification",
    clustering: "clustering",
  };
  const translated = mappings[inputType];
  if (!translated) throw badRequest("Cohere [input_type] must be [ingest], [search], [classification], or [clustering]");
  return translated;
}

function cohereEmbeddingType(endpoint: InferenceEndpointRecord): { requestType: string; responseField: string; integer: boolean } {
  const value = endpoint.service_settings.embedding_type ?? "float";
  if (typeof value !== "string") throw badRequest("Cohere [service_settings.embedding_type] must be a string");
  const embeddingType = value.toLowerCase();
  if (embeddingType === "float") return { requestType: "float", responseField: "text_embedding", integer: false };
  if (embeddingType === "byte" || embeddingType === "int8") {
    return { requestType: "int8", responseField: "text_embedding_bytes", integer: true };
  }
  if (embeddingType === "bit" || embeddingType === "binary") {
    return { requestType: "binary", responseField: "text_embedding_bits", integer: true };
  }
  throw badRequest("Cohere [service_settings.embedding_type] must be [float], [int8], [byte], [binary], or [bit]");
}

function cohereEmbeddingRows(raw: unknown, requestType: string, expectedCount: number, integer: boolean): number[][] {
  const response = object(raw);
  const embeddings = object(response?.embeddings);
  const rows = Array.isArray(response?.embeddings)
    ? response.embeddings
    : Array.isArray(embeddings?.[requestType]) ? embeddings[requestType] as unknown[] : undefined;
  if (!rows || rows.length !== expectedCount) {
    throw new ApiError(502, "inference_exception", "Cohere inference service returned an invalid number of embeddings");
  }
  return rows.map((row) => {
    if (!Array.isArray(row) || row.length === 0 || row.some((value) => typeof value !== "number" || !Number.isFinite(value))) {
      throw new ApiError(502, "inference_exception", "Cohere inference service returned invalid embedding values");
    }
    const vector = row as number[];
    if (integer && vector.some((value) => !Number.isInteger(value) || value < -128 || value > 127)) {
      throw new ApiError(502, "inference_exception", "Cohere inference service returned an embedding value outside the signed byte range");
    }
    return vector;
  });
}

export async function executeCohereInference(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Record<string, unknown>> {
  const model = cohereModelId(endpoint);
  const taskSettings = cohereTaskSettings(endpoint, request);
  if (endpoint.task_type === "text_embedding") {
    const input = cohereInput(request);
    const embeddingType = cohereEmbeddingType(endpoint);
    const requestedInputType = request.input_type ?? taskSettings.input_type ?? "search";
    const truncate = taskSettings.truncate;
    if (truncate !== undefined && (typeof truncate !== "string" || !["none", "start", "end"].includes(truncate.toLowerCase()))) {
      throw badRequest("Cohere [task_settings.truncate] must be [NONE], [START], or [END]");
    }
    const vectors: number[][] = [];
    for (let offset = 0; offset < input.length; offset += 96) {
      const texts = input.slice(offset, offset + 96);
      const payload: Record<string, unknown> = {
        model,
        texts,
        input_type: cohereInputType(requestedInputType),
        embedding_types: [embeddingType.requestType],
        ...(truncate === undefined ? {} : { truncate: String(truncate).toUpperCase() }),
      };
      const raw = await sendCohereRequest(endpoint, "embed", payload, timeoutMs);
      vectors.push(...cohereEmbeddingRows(raw, embeddingType.requestType, texts.length, embeddingType.integer));
    }
    return { [embeddingType.responseField]: vectors.map((embedding) => ({ embedding })) };
  }
  if (endpoint.task_type === "rerank") {
    if (typeof request.query !== "string" || request.query.length === 0) {
      throw badRequest("Cohere rerank inference requires [query] as a non-empty string");
    }
    const input = cohereInput(request);
    const topN = request.top_n ?? taskSettings.top_n;
    if (topN !== undefined && (!Number.isSafeInteger(topN) || (topN as number) <= 0)) {
      throw badRequest("Cohere rerank [top_n] must be a positive integer");
    }
    const returnDocuments = request.return_documents ?? taskSettings.return_documents;
    if (returnDocuments !== undefined && typeof returnDocuments !== "boolean") {
      throw badRequest("Cohere rerank [return_documents] must be a boolean");
    }
    const maxChunksPerDoc = taskSettings.max_chunks_per_doc;
    if (maxChunksPerDoc !== undefined && (!Number.isSafeInteger(maxChunksPerDoc) || (maxChunksPerDoc as number) <= 0)) {
      throw badRequest("Cohere rerank [max_chunks_per_doc] must be a positive integer");
    }
    const payload: Record<string, unknown> = {
      model,
      query: request.query,
      documents: input,
      ...(topN === undefined ? {} : { top_n: topN }),
      ...(returnDocuments === undefined ? {} : { return_documents: returnDocuments }),
      ...(maxChunksPerDoc === undefined ? {} : { max_chunks_per_doc: maxChunksPerDoc }),
    };
    const raw = object(await sendCohereRequest(endpoint, "rerank", payload, timeoutMs));
    const results = Array.isArray(raw?.results)
      ? raw.results.map(object).filter((value): value is Record<string, unknown> => value !== undefined)
      : [];
    if (results.length === 0) throw new ApiError(502, "inference_exception", "Cohere inference service returned no reranking results");
    return {
      rerank: results.map((result) => {
        const index = result.index;
        const score = result.relevance_score;
        if (!Number.isSafeInteger(index) || (index as number) < 0 || (index as number) >= input.length
          || typeof score !== "number" || !Number.isFinite(score)) {
          throw new ApiError(502, "inference_exception", "Cohere inference service returned invalid reranking results");
        }
        return {
          index,
          relevance_score: score,
          ...(returnDocuments === true ? { text: input[index as number] } : {}),
        };
      }),
    };
  }
  if (endpoint.task_type === "completion") {
    if (Object.keys(taskSettings).length > 0) {
      throw badRequest("Cohere completion endpoints do not support [task_settings]");
    }
    if (typeof request.input !== "string" || request.input.length === 0) {
      throw badRequest("Cohere completion inference requires [input] as a non-empty string");
    }
    const raw = object(await sendCohereRequest(endpoint, "chat", {
      model,
      messages: [{ role: "user", content: request.input }],
      stream: false,
    }, timeoutMs));
    const message = object(raw?.message);
    const content = message?.content;
    const text = typeof raw?.text === "string" ? raw.text
      : typeof content === "string" ? content
        : Array.isArray(content)
          ? content.map(object).filter((entry): entry is Record<string, unknown> => entry !== undefined)
            .filter((entry) => entry.type === "text" && typeof entry.text === "string")
            .map((entry) => entry.text as string).join("")
          : undefined;
    if (typeof text !== "string") {
      throw new ApiError(502, "inference_exception", "Cohere inference service returned no completion text");
    }
    return { completion: [{ result: text }] };
  }
  throw badRequest(`Cohere inference service does not support task type [${endpoint.task_type}]`);
}

export async function cohereCompletionStream(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Response> {
  if (endpoint.task_type !== "completion") throw badRequest("streaming Cohere inference requires a [completion] endpoint");
  if (typeof request.input !== "string" || request.input.length === 0) {
    throw badRequest("Cohere completion inference requires [input] as a non-empty string");
  }
  if (Object.keys(cohereTaskSettings(endpoint, request)).length > 0) {
    throw badRequest("Cohere completion endpoints do not support [task_settings]");
  }
  let upstream: Response;
  const url = cohereUrl(endpoint, "chat");
  const headers = cohereHeaders(endpoint);
  try {
    await honorInferenceRateLimit(endpoint);
    const signal = defaultTimeoutSignal(timeoutMs);
    upstream = await safeHttpRequest(url, {
      method: "POST",
      headers,
      body: JSON.stringify({
        model: cohereModelId(endpoint),
        messages: [{ role: "user", content: request.input }],
        stream: true,
      }),
      ...(signal ? { signal } : {}),
    });
  } catch {
    throw new ApiError(502, "inference_exception", "unable to complete request to the Cohere inference service");
  }
  if (!upstream.ok) throw new ApiError(502, "inference_exception", `Cohere inference service returned HTTP status [${upstream.status}]`);
  if (!upstream.body) throw new ApiError(502, "inference_exception", "Cohere inference service returned no stream body");
  return upstream;
}

export async function* wrapCohereCompletionStream(body: ReadableStream<Uint8Array>): AsyncGenerator<Uint8Array> {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  const encoder = new TextEncoder();
  let pending = "";
  const processFrame = (frame: string): { chunk?: Uint8Array; done: boolean } => {
    const event = frame.split(/\r?\n/).find((line) => line.startsWith("event:"))?.slice(6).trim();
    const data = frame.split(/\r?\n/).filter((line) => line.startsWith("data:"))
      .map((line) => line.slice(5).trimStart()).join("\n");
    if (!data) return { done: false };
    try {
      const parsed = object(JSON.parse(data));
      const eventType = parsed?.type ?? event;
      if (eventType === "message-end") {
        return { chunk: encoder.encode("event: message\ndata: [DONE]\n\n"), done: true };
      }
      if (eventType === "content-delta") {
        const delta = object(parsed?.delta);
        const message = object(delta?.message);
        const content = object(message?.content);
        if (typeof content?.text === "string" && content.text.length > 0) {
          return {
            chunk: encoder.encode(`event: message\ndata: ${JSON.stringify({ completion: [{ delta: content.text }] })}\n\n`),
            done: false,
          };
        }
      }
    } catch {
      return { done: false };
    }
    return { done: false };
  };

  while (true) {
    const { done, value } = await reader.read();
    pending += decoder.decode(value, { stream: !done });
    let boundary = pending.search(/\r?\n\r?\n/);
    while (boundary >= 0) {
      const frame = pending.slice(0, boundary);
      const delimiter = /^\r?\n\r?\n/.exec(pending.slice(boundary))?.[0].length ?? 2;
      pending = pending.slice(boundary + delimiter);
      const result = processFrame(frame);
      if (result.chunk) yield result.chunk;
      if (result.done) {
        await reader.cancel();
        return;
      }
      boundary = pending.search(/\r?\n\r?\n/);
    }
    if (done) break;
  }
  if (pending.trim()) {
    const result = processFrame(pending);
    if (result.chunk) yield result.chunk;
  }
  yield encoder.encode("event: message\ndata: [DONE]\n\n");
}

export async function openAiChatCompletionStream(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Response> {
  if (endpoint.task_type !== "chat_completion") throw badRequest("streaming chat inference requires a [chat_completion] endpoint");
  const providerName = inferenceProviderName(endpoint);
  if (!Array.isArray(request.messages) || request.messages.length === 0) {
    throw badRequest("chat_completion inference requires a non-empty [messages] array");
  }
  const taskSettings = endpoint.service === "openshift_ai"
    ? openShiftAiTaskSettings(endpoint, request)
    : openAiTaskSettings(endpoint, request);
  const modelId = endpoint.service === "hugging_face" ? huggingFaceModelId(endpoint, request) : undefined;
  const payload = {
    ...taskSettings,
    ...request,
    ...(endpoint.service === "azureopenai" ? {} : {
      ...(endpoint.service === "hugging_face"
        ? modelId === undefined ? {} : { model: modelId }
        : { model: openAiRequestModelId(endpoint, request) }),
    }),
    stream: true,
  };
  delete (payload as Record<string, unknown>).task_settings;
  if (endpoint.service === "hugging_face" && modelId === undefined) delete (payload as Record<string, unknown>).model;
  if (endpoint.service === "azureopenai") {
    delete (payload as Record<string, unknown>).model;
    delete (payload as Record<string, unknown>).user;
    if (typeof taskSettings.user === "string") (payload as Record<string, unknown>).user = taskSettings.user;
  }
  let upstream: Response;
  try {
    await honorInferenceRateLimit(endpoint);
    const signal = defaultTimeoutSignal(timeoutMs);
    upstream = await safeHttpRequest(openAiUrl(endpoint), {
      method: "POST",
      headers: await openAiHeaders(endpoint, request, timeoutMs),
      body: JSON.stringify(payload),
      ...(signal ? { signal } : {}),
    });
  } catch {
    throw new ApiError(502, "inference_exception", `unable to complete request to the ${providerName} inference service`);
  }
  if (!upstream.ok) throw new ApiError(502, "inference_exception", `${providerName} inference service returned HTTP status [${upstream.status}]`);
  if (!upstream.body) throw new ApiError(502, "inference_exception", `${providerName} inference service returned no stream body`);
  return upstream;
}

export async function openAiCompletionStream(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
): Promise<Response> {
  if (endpoint.task_type !== "completion") throw badRequest("streaming completion inference requires a [completion] endpoint");
  if (typeof request.input !== "string") throw badRequest("completion inference accepts a single string [input]");
  const providerName = inferenceProviderName(endpoint);
  const taskSettings = endpoint.service === "openshift_ai"
    ? openShiftAiTaskSettings(endpoint, request)
    : openAiTaskSettings(endpoint, request);
  const modelId = endpoint.service === "hugging_face" ? huggingFaceModelId(endpoint, request) : undefined;
  const payload: Record<string, unknown> = {
    ...taskSettings,
    ...(endpoint.service === "hugging_face" ? request : {}),
    ...(endpoint.service === "azureopenai" ? {} : endpoint.service === "hugging_face"
      ? modelId === undefined ? {} : { model: modelId }
      : { model: openAiModelId(endpoint) }),
    messages: [{ role: "user", content: request.input }],
    stream: true,
  };
  delete payload.task_settings;
  delete payload.input;
  if (endpoint.service === "hugging_face") delete payload.input_type;
  if (endpoint.service === "hugging_face" && modelId === undefined) delete payload.model;
  let upstream: Response;
  try {
    await honorInferenceRateLimit(endpoint);
    const signal = defaultTimeoutSignal(timeoutMs);
    upstream = await safeHttpRequest(openAiUrl(endpoint), {
      method: "POST",
      headers: await openAiHeaders(endpoint, request, timeoutMs),
      body: JSON.stringify(payload),
      ...(signal ? { signal } : {}),
    });
  } catch {
    throw new ApiError(502, "inference_exception", `unable to complete request to the ${providerName} inference service`);
  }
  if (!upstream.ok) throw new ApiError(502, "inference_exception", `${providerName} inference service returned HTTP status [${upstream.status}]`);
  if (!upstream.body) throw new ApiError(502, "inference_exception", `${providerName} inference service returned no stream body`);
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

export async function* wrapOpenAiCompletionStream(body: ReadableStream<Uint8Array>): AsyncGenerator<Uint8Array> {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  const encoder = new TextEncoder();
  let pending = "";
  const processFrame = (frame: string): Array<{ chunk: Uint8Array; done: boolean }> => {
    const data = frame.split(/\r?\n/).filter((line) => line.startsWith("data:")).map((line) => line.slice(5).trimStart()).join("\n");
    if (!data) return [];
    if (data === "[DONE]") return [{ chunk: encoder.encode("event: message\ndata: [DONE]\n\n"), done: true }];
    try {
      const parsed = object(JSON.parse(data));
      const choices = Array.isArray(parsed?.choices)
        ? parsed.choices.map(object).filter((value): value is Record<string, unknown> => value !== undefined)
        : [];
      const completion = choices.flatMap((choice) => {
        const delta = object(choice.delta)?.content ?? choice.text;
        return typeof delta === "string" && delta.length > 0 ? [{ delta }] : [];
      });
      return completion.length === 0 ? [] : [{
        chunk: encoder.encode(`event: message\ndata: ${JSON.stringify({ completion })}\n\n`),
        done: false,
      }];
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
    const result = await safeHttpRequest(target, { method: "POST", headers, body, ...(signal ? { signal } : {}) });
    if (!result.ok) throw new ApiError(502, "inference_exception", `inference service returned HTTP status [${result.status}]`);
    upstream = await result.json() as unknown;
  } catch (error) {
    if (error instanceof ApiError || error instanceof TypeError && error.message.startsWith("custom inference")) throw error;
    throw new ApiError(502, "inference_exception", "unable to complete request to the custom inference service");
  }
  return mapCustomResponse(endpoint, upstream, input);
}
