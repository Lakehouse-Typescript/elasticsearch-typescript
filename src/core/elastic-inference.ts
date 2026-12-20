import { AsyncLocalStorage } from "node:async_hooks";
import { ApiError, badRequest } from "./errors.js";
import type { InferenceEndpointRecord, InferenceRegionPolicy } from "./types.js";

export const ELASTIC_INFERENCE_TASK_TYPES = new Set([
  "decision", "document_extraction", "text_embedding", "embedding", "sparse_embedding", "rerank", "completion", "chat_completion",
]);

const ELASTIC_DENSE_EMBEDDING_TASK_TYPES = new Set(["text_embedding", "embedding"]);
const ELASTIC_COMPLETION_TASK_TYPES = new Set(["completion", "chat_completion"]);
const elasticInferenceRequestHeaders = new AsyncLocalStorage<Record<string, string>>();
const elasticInferenceForwardedHeaderNames = [
  "x-elastic-trace-id",
  "x-elastic-user-id",
  "x-elastic-space-id",
  "x-elastic-product-solution",
  "x-elastic-product-feature",
  "x-elastic-inference-interaction-id",
] as const;

export function withElasticInferenceRequestHeaders<T>(
  requestHeaders: Record<string, string | string[] | undefined>,
  callback: () => T,
): T {
  const forwardedHeaders: Record<string, string> = {};
  for (const name of elasticInferenceForwardedHeaderNames) {
    const value = requestHeaders[name];
    if (typeof value === "string" && value.length > 0) forwardedHeaders[name] = value;
    else if (Array.isArray(value) && value.length > 0) forwardedHeaders[name] = value.join(", ");
  }
  return elasticInferenceRequestHeaders.run(forwardedHeaders, callback);
}

function currentElasticInferenceRequestHeaders(): Record<string, string> {
  return elasticInferenceRequestHeaders.getStore() ?? {};
}

type InferenceString = { type: string; format: string; value: string };
type DecisionQuestion = Record<string, unknown>;

function object(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

function rejectUnknownFields(value: Record<string, unknown>, allowed: readonly string[], field: string): void {
  const unknown = Object.keys(value).find((key) => !allowed.includes(key));
  if (unknown) throw badRequest(`[${field}] does not support [${unknown}]`);
}

export function validateElasticInferenceServiceSettings(
  taskType: string,
  settings: Record<string, unknown>,
): Record<string, unknown> {
  if (!ELASTIC_INFERENCE_TASK_TYPES.has(taskType)) {
    throw badRequest(`[task_type] [${taskType}] is not supported by the Elastic inference service`);
  }
  const allowed = ELASTIC_DENSE_EMBEDDING_TASK_TYPES.has(taskType)
    ? ["model_id", "dimensions", "max_input_tokens", "similarity"]
    : taskType === "sparse_embedding"
      ? ["model_id", "max_input_tokens", "max_batch_size"]
      : ["model_id"];
  rejectUnknownFields(settings, allowed, "service_settings");
  if (typeof settings.model_id !== "string" || settings.model_id.trim().length === 0) {
    throw badRequest("Elastic inference service requires [service_settings.model_id]");
  }
  const normalized: Record<string, unknown> = { model_id: settings.model_id };
  if (ELASTIC_DENSE_EMBEDDING_TASK_TYPES.has(taskType)) {
    for (const field of ["dimensions", "max_input_tokens"] as const) {
      const value = settings[field];
      if (value !== undefined && (!Number.isSafeInteger(value) || (value as number) <= 0)) {
        throw badRequest(`[service_settings.${field}] must be a positive integer`);
      }
      if (value !== undefined) normalized[field] = value;
    }
    if (settings.similarity !== undefined) {
      if (typeof settings.similarity !== "string"
        || !["cosine", "dot_product", "l2_norm"].includes(settings.similarity.trim().toLowerCase())) {
        throw badRequest("[service_settings.similarity] must be [cosine], [dot_product], or [l2_norm]");
      }
      normalized.similarity = settings.similarity.trim().toLowerCase();
    }
  }
  if (taskType === "sparse_embedding") {
    for (const field of ["max_input_tokens", "max_batch_size"] as const) {
      const value = settings[field];
      if (value !== undefined && (!Number.isSafeInteger(value) || (value as number) <= 0)) {
        throw badRequest(`[service_settings.${field}] must be a positive integer`);
      }
      if (field === "max_batch_size" && typeof value === "number" && value > 1024) {
        throw badRequest("[service_settings.max_batch_size] must be less than or equal to [1024]");
      }
      if (value !== undefined) normalized[field] = value;
    }
  }
  return normalized;
}

function normalizeDecisionQuestions(value: unknown): Record<string, DecisionQuestion> {
  const questions = object(value);
  if (!questions || Object.keys(questions).length === 0) {
    throw badRequest("[task_settings.questions] must contain at least one question");
  }
  const normalized: Record<string, DecisionQuestion> = {};
  for (const [name, rawQuestion] of Object.entries(questions)) {
    if (name.trim().length === 0) throw badRequest("[task_settings.questions] names must be non-empty strings");
    const question = object(rawQuestion);
    if (!question) throw badRequest(`[task_settings.questions.${name}] must be an object`);
    if (typeof question.type !== "string" || typeof question.instructions !== "string" || question.instructions.trim().length === 0) {
      throw badRequest(`[task_settings.questions.${name}] requires non-empty [type] and [instructions] fields`);
    }
    const type = question.type.trim().toLowerCase();
    if (type === "predicate") {
      rejectUnknownFields(question, ["type", "instructions"], `task_settings.questions.${name}`);
      normalized[name] = { type, instructions: question.instructions };
    } else if (type === "choice") {
      rejectUnknownFields(question, ["type", "instructions", "choices"], `task_settings.questions.${name}`);
      const choices = object(question.choices);
      if (!choices || Object.keys(choices).length < 2) {
        throw badRequest(`[task_settings.questions.${name}.choices] must contain at least two choices`);
      }
      for (const [choice, description] of Object.entries(choices)) {
        if (!choice.trim() || (description !== null && typeof description !== "string")) {
          throw badRequest(`[task_settings.questions.${name}.choices] requires non-empty names and string or null descriptions`);
        }
      }
      normalized[name] = { type, instructions: question.instructions, choices: structuredClone(choices) };
    } else if (type === "score") {
      rejectUnknownFields(question, ["type", "instructions", "levels"], `task_settings.questions.${name}`);
      if (!Array.isArray(question.levels) || question.levels.length < 2) {
        throw badRequest(`[task_settings.questions.${name}.levels] must contain at least two levels`);
      }
      const seen = new Set<string>();
      const levels = question.levels.map((entry) => {
        if (typeof entry === "string") {
          if (!entry.trim() || seen.has(entry)) throw badRequest(`[task_settings.questions.${name}.levels] must have unique non-empty labels`);
          seen.add(entry);
          return entry;
        }
        const level = object(entry);
        if (!level) throw badRequest(`[task_settings.questions.${name}.levels] entries must be strings or objects`);
        rejectUnknownFields(level, ["label", "description"], `task_settings.questions.${name}.levels`);
        if (typeof level.label !== "string" || !level.label.trim()
          || (level.description !== undefined && typeof level.description !== "string") || seen.has(level.label)) {
          throw badRequest(`[task_settings.questions.${name}.levels] must have unique non-empty labels and string descriptions`);
        }
        seen.add(level.label);
        return structuredClone(level);
      });
      normalized[name] = { type, instructions: question.instructions, levels };
    } else {
      throw badRequest(`[task_settings.questions.${name}.type] must be [predicate], [choice], or [score]`);
    }
  }
  return normalized;
}

function normalizedElasticReasoning(value: unknown, field: string): Record<string, unknown> {
  const reasoning = object(value);
  if (!reasoning) throw badRequest(`[${field}] must be an object`);
  rejectUnknownFields(reasoning, ["effort", "summary", "exclude", "enabled"], field);
  const normalized: Record<string, unknown> = {};
  if (reasoning.effort !== undefined) {
    if (typeof reasoning.effort !== "string" || !["xhigh", "high", "medium", "low", "minimal", "none"].includes(reasoning.effort.toLowerCase())) {
      throw badRequest(`[${field}.effort] must be [xhigh], [high], [medium], [low], [minimal], or [none]`);
    }
    normalized.effort = reasoning.effort.toLowerCase();
  }
  if (reasoning.summary !== undefined) {
    if (typeof reasoning.summary !== "string" || !["auto", "concise", "detailed"].includes(reasoning.summary.toLowerCase())) {
      throw badRequest(`[${field}.summary] must be [auto], [concise], or [detailed]`);
    }
    normalized.summary = reasoning.summary.toLowerCase();
  }
  for (const key of ["exclude", "enabled"] as const) {
    if (reasoning[key] !== undefined) {
      if (typeof reasoning[key] !== "boolean") throw badRequest(`[${field}.${key}] must be a boolean`);
      normalized[key] = reasoning[key];
    }
  }
  if (normalized.enabled === false && normalized.effort === undefined) {
    throw badRequest(`[${field}.effort] is required when [enabled] is false`);
  }
  if (Object.keys(normalized).length === 0) throw badRequest(`[${field}] must contain at least one setting`);
  return normalized;
}

export function normalizedElasticInferenceTaskSettings(
  taskType: string,
  settings: Record<string, unknown> | undefined,
): Record<string, unknown> | undefined {
  if (settings === undefined) return undefined;
  if (taskType === "decision") {
    rejectUnknownFields(settings, ["questions"], "task_settings");
    if (settings.questions === undefined) return undefined;
    return { questions: normalizeDecisionQuestions(settings.questions) };
  }
  if (taskType === "document_extraction") {
    rejectUnknownFields(settings, ["output_format", "parameters"], "task_settings");
    const normalized: Record<string, unknown> = {};
    if (settings.output_format !== undefined) {
      if (settings.output_format !== "markdown") {
        throw badRequest("[task_settings.output_format] must be [markdown]");
      }
      normalized.output_format = settings.output_format;
    }
    if (settings.parameters !== undefined) {
      const parameters = object(settings.parameters);
      if (!parameters) throw badRequest("[task_settings.parameters] must be an object");
      normalized.parameters = structuredClone(parameters);
    }
    return Object.keys(normalized).length === 0 ? undefined : normalized;
  }
  if (taskType === "completion") {
    rejectUnknownFields(settings, [], "task_settings");
    return undefined;
  }
  if (taskType === "chat_completion") {
    rejectUnknownFields(settings, ["reasoning"], "task_settings");
    if (settings.reasoning === undefined) return undefined;
    return { reasoning: normalizedElasticReasoning(settings.reasoning, "task_settings.reasoning") };
  }
  if (ELASTIC_DENSE_EMBEDDING_TASK_TYPES.has(taskType) || taskType === "sparse_embedding" || taskType === "rerank") {
    rejectUnknownFields(settings, [], "task_settings");
    return undefined;
  }
  throw badRequest(`[task_type] [${taskType}] is not supported by the Elastic inference service`);
}

export function mergeElasticInferenceTaskSettings(
  taskType: string,
  current: Record<string, unknown> | undefined,
  incoming: Record<string, unknown>,
): Record<string, unknown> | undefined {
  if (taskType === "chat_completion" && Object.hasOwn(incoming, "reasoning") && incoming.reasoning === null) {
    return undefined;
  }
  const normalized = normalizedElasticInferenceTaskSettings(taskType, incoming);
  if (!normalized) return current;
  if (taskType === "decision") return normalized.questions === undefined ? current : normalized;
  if (taskType === "chat_completion") return { ...(current ?? {}), ...normalized };
  const currentParameters = object(current?.parameters) ?? {};
  const nextParameters = object(normalized.parameters) ?? {};
  const merged = {
    ...(current ?? {}),
    ...normalized,
    ...(Object.keys(currentParameters).length > 0 || Object.keys(nextParameters).length > 0
      ? { parameters: { ...structuredClone(currentParameters), ...structuredClone(nextParameters) } }
      : {}),
  };
  return Object.keys(merged).length === 0 ? undefined : merged;
}

function normalizeInferenceString(value: unknown, supportedTypes: readonly string[], field: string): InferenceString {
  const raw = typeof value === "string" ? { type: "text", value } : object(value);
  if (!raw) throw badRequest(`[${field}] must be a string or an inference string object`);
  rejectUnknownFields(raw, ["type", "format", "value"], field);
  if (typeof raw.type !== "string" || typeof raw.value !== "string") {
    throw badRequest(`[${field}] requires string [type] and [value] fields`);
  }
  const type = raw.type.trim().toLowerCase();
  if (!supportedTypes.includes(type)) {
    throw badRequest(`[${field}.type] [${type}] is unsupported. Supported values are [${supportedTypes.join("], [")}]`);
  }
  if (raw.format !== undefined && typeof raw.format !== "string") throw badRequest(`[${field}.format] must be a string`);
  const format = typeof raw.format === "string"
    ? raw.format.trim().toLowerCase()
    : type === "text" ? "text" : type === "html" ? "url" : "base64";
  const formats: Record<string, readonly string[]> = {
    text: ["text"],
    image: ["base64", "url"],
    audio: ["base64", "url"],
    video: ["base64", "url"],
    pdf: ["base64", "url"],
    html: ["url"],
  };
  if (!formats[type]?.includes(format)) {
    throw badRequest(`[${field}] type [${type}] does not support format [${format}]`);
  }
  if (format === "base64" && !/^data:[^/]+\/[^,]+;base64,/.test(raw.value.slice(0, 257))) {
    throw badRequest(`[${field}.value] base64 inputs must use a data URI with [;base64,]`);
  }
  if (format === "url") {
    if (/^data:/i.test(raw.value)) throw badRequest(`[${field}.value] URL inputs must not use the data URI scheme`);
    try {
      new URL(raw.value);
    } catch {
      throw badRequest(`[${field}.value] must be a valid URL`);
    }
  }
  return { type, format, value: raw.value };
}

function requestTaskSettings(endpoint: InferenceEndpointRecord, requestSettings: unknown): Record<string, unknown> | undefined {
  const incoming = requestSettings === undefined ? undefined : object(requestSettings);
  if (requestSettings !== undefined && !incoming) throw badRequest("[task_settings] must be an object");
  if (!incoming) return endpoint.task_settings;
  return mergeElasticInferenceTaskSettings(endpoint.task_type, endpoint.task_settings, incoming);
}

function decisionQuestionsForService(value: unknown): Array<Record<string, unknown>> {
  const questions = object(value);
  if (!questions || Object.keys(questions).length === 0) {
    throw badRequest("decision inference requires [task_settings.questions] on the endpoint or request");
  }
  return Object.entries(questions).map(([name, raw]) => {
    const question = object(raw)!;
    const common = { type: question.type, name, instructions: question.instructions };
    if (question.type === "choice") {
      const choices = object(question.choices)!;
      return {
        ...common,
        choices: Object.entries(choices).map(([value, description]) => ({
          value,
          ...(typeof description === "string" ? { description } : {}),
        })),
      };
    }
    if (question.type === "score") {
      return {
        ...common,
        levels: (question.levels as unknown[]).map((entry) => typeof entry === "string" ? { label: entry } : entry),
      };
    }
    return common;
  });
}

function finiteNumber(value: unknown, field: string): number {
  if (typeof value !== "number" || !Number.isFinite(value)) throw new ApiError(502, "inference_exception", `Elastic inference response has invalid [${field}]`);
  return value;
}

function decisionResults(value: unknown): Record<string, unknown> {
  const response = object(value);
  if (!response || !Array.isArray(response.answers)) throw new ApiError(502, "inference_exception", "Elastic inference response has no [answers] array");
  const answers: Record<string, unknown> = {};
  for (const rawAnswer of response.answers) {
    const answer = object(rawAnswer);
    if (!answer || typeof answer.name !== "string" || typeof answer.type !== "string") {
      throw new ApiError(502, "inference_exception", "Elastic inference response contains an invalid decision answer");
    }
    if (answer.type === "predicate") {
      answers[answer.name] = { type: "predicate", probability: finiteNumber(answer.probability, "probability") };
    } else if (answer.type === "choice") {
      if (typeof answer.choice !== "string" || !Array.isArray(answer.probabilities)) {
        throw new ApiError(502, "inference_exception", `Elastic inference response has invalid [choice] answer [${answer.name}]`);
      }
      const probabilityByChoice = new Map<string, number>();
      for (const entry of answer.probabilities) {
        const probability = object(entry);
        if (!probability || typeof probability.value !== "string") {
          throw new ApiError(502, "inference_exception", `Elastic inference response has invalid choice probabilities for [${answer.name}]`);
        }
        probabilityByChoice.set(probability.value, finiteNumber(probability.probability, "probability"));
      }
      const probabilities = [...probabilityByChoice].map(([value, probability]) => ({ value, probability }));
      answers[answer.name] = {
        type: "choice",
        choice: answer.choice,
        probabilities,
        confidence: finiteNumber(answer.confidence, "confidence"),
      };
    } else if (answer.type === "score") {
      if (!Array.isArray(answer.probabilities)) {
        throw new ApiError(502, "inference_exception", `Elastic inference response has invalid score probabilities for [${answer.name}]`);
      }
      const sortedProbabilities = answer.probabilities.map((entry) => {
        const probability = object(entry);
        if (!probability || !Number.isSafeInteger(probability.value) || (probability.value as number) < 0
          || typeof probability.label !== "string") {
          throw new ApiError(502, "inference_exception", `Elastic inference response has invalid score probabilities for [${answer.name}]`);
        }
        return {
          value: probability.value as number,
          label: probability.label,
          probability: finiteNumber(probability.probability, "probability"),
        };
      }).sort((left, right) => left.value - right.value);
      if (new Set(sortedProbabilities.map((entry) => entry.value)).size !== sortedProbabilities.length) {
        throw new ApiError(502, "inference_exception", `Elastic inference response has duplicate score levels for [${answer.name}]`);
      }
      if (typeof answer.score !== "number" || !Number.isFinite(answer.score)) {
        throw new ApiError(502, "inference_exception", `Elastic inference response has invalid [score] answer [${answer.name}]`);
      }
      const probabilityByLabel = new Map<string, number>();
      for (const probability of sortedProbabilities) probabilityByLabel.set(probability.label, probability.probability);
      answers[answer.name] = {
        type: "score",
        score: answer.score,
        probabilities: [...probabilityByLabel].map(([label, probability], value) => ({
          value,
          label,
          probability,
        })),
        confidence: finiteNumber(answer.confidence, "confidence"),
      };
    } else {
      throw new ApiError(502, "inference_exception", `Elastic inference response has unknown decision answer type [${answer.type}]`);
    }
  }
  return { decision: { answers } };
}

function documentExtractionResults(value: unknown): Record<string, unknown> {
  const response = object(value);
  if (!response || !Array.isArray(response.results)) {
    throw new ApiError(502, "inference_exception", "Elastic inference response has no [results] array");
  }
  const results = response.results.map((rawResult) => {
    const result = object(rawResult);
    if (!result || typeof result.content !== "string") {
      throw new ApiError(502, "inference_exception", "Elastic inference response contains an invalid document extraction result");
    }
    if (result.format !== undefined && typeof result.format !== "string") {
      throw new ApiError(502, "inference_exception", "Elastic inference response has invalid document extraction [format]");
    }
    const metadata = result.metadata === undefined ? undefined : object(result.metadata);
    if (result.metadata !== undefined && !metadata) {
      throw new ApiError(502, "inference_exception", "Elastic inference response has invalid document extraction [metadata]");
    }
    return {
      content: result.content,
      format: result.format ?? "markdown",
      ...(metadata && Object.keys(metadata).length > 0 ? { metadata } : {}),
    };
  });
  return { document_extraction: results };
}

function denseEmbeddingResults(value: unknown, taskType: string, expectedCount: number): Record<string, unknown> {
  const response = object(value);
  if (!response || !Array.isArray(response.data) || response.data.length !== expectedCount) {
    throw new ApiError(502, "inference_exception", "Elastic inference response has an invalid [data] array");
  }
  const embeddings = response.data.map((rawEmbedding) => {
    if (!Array.isArray(rawEmbedding) || rawEmbedding.some((entry) => typeof entry !== "number" || !Number.isFinite(entry))) {
      throw new ApiError(502, "inference_exception", "Elastic inference response contains an invalid dense embedding");
    }
    return { embedding: rawEmbedding };
  });
  return { [taskType === "embedding" ? "embeddings" : "text_embedding"]: embeddings };
}

function sparseEmbeddingResults(value: unknown, truncationFlags: boolean[], expectedCount: number): Record<string, unknown> {
  const response = object(value);
  if (!response || !Array.isArray(response.data) || response.data.length !== expectedCount) {
    throw new ApiError(502, "inference_exception", "Elastic inference response has an invalid sparse [data] array");
  }
  const embeddings = response.data.map((rawEmbedding, index) => {
    const embedding = object(rawEmbedding);
    if (!embedding || Object.values(embedding).some((weight) => typeof weight !== "number" || !Number.isFinite(weight))) {
      throw new ApiError(502, "inference_exception", "Elastic inference response contains invalid sparse embedding values");
    }
    return { is_truncated: truncationFlags[index] ?? false, embedding: structuredClone(embedding) };
  });
  return { sparse_embedding: embeddings };
}

function rerankResults(value: unknown, documentsCount: number): Record<string, unknown> {
  const response = object(value);
  if (!response || !Array.isArray(response.results)) {
    throw new ApiError(502, "inference_exception", "Elastic inference response has no [results] array");
  }
  const results = response.results.map((rawResult) => {
    const result = object(rawResult);
    if (!result || !Number.isSafeInteger(result.index) || (result.index as number) < 0
      || (result.index as number) >= documentsCount || typeof result.relevance_score !== "number"
      || !Number.isFinite(result.relevance_score)
      || (result.text !== undefined && typeof result.text !== "string")) {
      throw new ApiError(502, "inference_exception", "Elastic inference response contains an invalid reranking result");
    }
    return {
      index: result.index as number,
      relevance_score: result.relevance_score,
      ...(typeof result.text === "string" ? { text: result.text } : {}),
    };
  });
  return { rerank: results };
}

function inferenceUsageContext(value: unknown): { usageContext?: string; productUseCase: string } {
  if (value === undefined) return { productUseCase: "unspecified" };
  if (typeof value !== "string") throw badRequest("[input_type] must be a string");
  const inputType = value.trim().toLowerCase();
  if (!["ingest", "search", "classification", "clustering", "unspecified", "internal_ingest", "internal_search"]
    .includes(inputType)) {
    throw badRequest("[input_type] must be [ingest], [search], [classification], or [clustering]");
  }
  if (inputType === "ingest" || inputType === "internal_ingest") {
    return { usageContext: "ingest", productUseCase: "internal_ingest" };
  }
  if (inputType === "search" || inputType === "internal_search") {
    return { usageContext: "search", productUseCase: "internal_search" };
  }
  return { productUseCase: "unspecified" };
}

function normalizeDenseEmbeddingGroup(value: unknown, field: string): Array<InferenceString> {
  if (typeof value === "string") return [{ type: "text", format: "text", value }];
  const wrapper = object(value);
  if (!wrapper) throw badRequest(`[${field}] must be a string or an object containing [content]`);
  rejectUnknownFields(wrapper, ["content"], field);
  const rawContent = wrapper.content;
  const content = Array.isArray(rawContent) ? rawContent : rawContent === undefined ? [] : [rawContent];
  if (content.length === 0) throw badRequest(`[${field}.content] must contain at least one input`);
  return content.map((entry, index) => normalizeInferenceString(
    entry,
    ["text", "image", "audio", "video", "pdf"],
    `${field}.content[${index}]`,
  ));
}

function normalizeRerankInputs(value: unknown): InferenceString[] {
  const rawInputs = Array.isArray(value) ? value : value === undefined ? [] : [value];
  if (rawInputs.length === 0) throw badRequest("[input] must contain at least one document");
  return rawInputs.map((entry, index) => normalizeInferenceString(entry, ["text", "image"], `input[${index}]`));
}

function upstreamUrl(taskType: string): URL {
  const configured = process.env.ELASTICSEARCH_TS_ELASTIC_INFERENCE_URL;
  if (!configured) throw new ApiError(503, "inference_exception", "Set ELASTICSEARCH_TS_ELASTIC_INFERENCE_URL to use the Elastic inference service");
  const paths: Record<string, string> = {
    decision: "/api/v1/decide",
    document_extraction: "/api/v1/document-extraction",
    text_embedding: "/api/v1/embed/text/dense",
    embedding: "/api/v1/embed/dense",
    sparse_embedding: "/api/v1/embed/text/sparse",
    rerank: "/api/v1/rerank",
    completion: "/api/v1/chat",
    chat_completion: "/api/v1/chat",
  };
  const path = paths[taskType];
  if (!path) throw badRequest(`[task_type] [${taskType}] is not supported by the Elastic inference service`);
  try {
    const base = new URL(configured);
    if ((base.protocol !== "https:" && base.protocol !== "http:") || base.username || base.password || base.hash) {
      throw new Error("unsupported URL");
    }
    return new URL(path, base);
  } catch {
    throw new ApiError(503, "inference_exception", "ELASTICSEARCH_TS_ELASTIC_INFERENCE_URL must be an absolute HTTP or HTTPS URL");
  }
}

function upstreamError(response: Response, body: string, inferenceId: string): ApiError {
  let upstreamMessage: string | undefined;
  try {
    const parsed = object(JSON.parse(body));
    if (typeof parsed?.error === "string" && parsed.error.length > 0) upstreamMessage = parsed.error;
  } catch {
    // Preserve the status message when the upstream response is not JSON.
  }
  const status = [400, 405, 413, 422, 429].includes(response.status)
    ? response.status
    : response.status >= 500 ? 503 : 502;
  if (response.status === 422) {
    const message = `Received an input validation error response for request from inference entity id [${inferenceId}] status [422]`
      + (upstreamMessage === undefined ? "" : `. Error message: [${upstreamMessage}]`);
    return new ApiError(status, "status_exception", message);
  }
  return new ApiError(
    status,
    "inference_exception",
    upstreamMessage ?? `Elastic inference service returned HTTP status [${response.status}]`,
  );
}

function normalizeUnifiedMessages(value: unknown): Record<string, unknown>[] {
  if (!Array.isArray(value) || value.length === 0) {
    throw badRequest("chat_completion inference requires a non-empty [messages] array");
  }
  return value.map((entry, index) => {
    const message = object(entry);
    if (!message) throw badRequest(`[messages][${index}] must be an object`);
    rejectUnknownFields(message, ["content", "role", "tool_call_id", "tool_calls", "reasoning", "reasoning_details"], `messages[${index}]`);
    if (typeof message.role !== "string" || !["user", "assistant", "system", "tool"].includes(message.role)) {
      throw badRequest(`[messages[${index}].role] must be [user], [assistant], [system], or [tool]`);
    }
    if (message.content !== undefined && typeof message.content !== "string" && !Array.isArray(message.content)) {
      throw badRequest(`[messages][${index}].content] must be a string or an array of content objects`);
    }
    if (Array.isArray(message.content)) {
      message.content.forEach((rawPart, partIndex) => {
        const part = object(rawPart);
        if (!part || typeof part.type !== "string") {
          throw badRequest(`[messages][${index}].content[${partIndex}] requires a string [type]`);
        }
        if (part.type === "text") {
          rejectUnknownFields(part, ["type", "text"], `messages[${index}].content[${partIndex}]`);
          if (typeof part.text !== "string") throw badRequest(`[messages][${index}].content[${partIndex}].text] must be a string`);
        } else if (part.type === "image_url") {
          rejectUnknownFields(part, ["type", "image_url"], `messages[${index}].content[${partIndex}]`);
          const image = object(part.image_url);
          if (!image || typeof image.url !== "string") {
            throw badRequest(`[messages][${index}].content[${partIndex}].image_url.url] must be a string`);
          }
          rejectUnknownFields(image, ["url", "detail"], `messages[${index}].content[${partIndex}].image_url`);
          if (image.detail !== undefined && !["auto", "low", "high"].includes(String(image.detail))) {
            throw badRequest(`[messages][${index}].content[${partIndex}].image_url.detail] must be [auto], [low], or [high]`);
          }
        } else if (part.type === "file") {
          rejectUnknownFields(part, ["type", "file"], `messages[${index}].content[${partIndex}]`);
          const file = object(part.file);
          if (!file || typeof file.file_data !== "string" || typeof file.filename !== "string") {
            throw badRequest(`[messages][${index}].content[${partIndex}].file] requires [file_data] and [filename] strings`);
          }
          rejectUnknownFields(file, ["file_data", "filename"], `messages[${index}].content[${partIndex}].file`);
        } else {
          throw badRequest(`[messages][${index}].content[${partIndex}].type] must be [text], [image_url], or [file]`);
        }
      });
    }
    if (message.tool_call_id !== undefined && typeof message.tool_call_id !== "string") {
      throw badRequest(`[messages][${index}].tool_call_id] must be a string`);
    }
    if (message.tool_calls !== undefined) {
      if (!Array.isArray(message.tool_calls)) throw badRequest(`[messages][${index}].tool_calls] must be an array`);
      message.tool_calls.forEach((rawCall, callIndex) => {
        const call = object(rawCall);
        const fn = object(call?.function);
        if (!call || typeof call.id !== "string" || typeof call.type !== "string" || !fn
          || typeof fn.name !== "string" || typeof fn.arguments !== "string") {
          throw badRequest(`[messages][${index}].tool_calls[${callIndex}] requires [id], [type], and function [name] and [arguments]`);
        }
        rejectUnknownFields(call, ["id", "type", "function"], `messages[${index}].tool_calls[${callIndex}]`);
        rejectUnknownFields(fn, ["name", "arguments"], `messages[${index}].tool_calls[${callIndex}].function`);
      });
    }
    if (message.reasoning !== undefined && typeof message.reasoning !== "string") {
      throw badRequest(`[messages][${index}].reasoning] must be a string`);
    }
    if (message.reasoning_details !== undefined
      && (!Array.isArray(message.reasoning_details) || message.reasoning_details.some((detail) => object(detail) === undefined))) {
      throw badRequest(`[messages][${index}].reasoning_details] must be an array of objects`);
    }
    return message;
  });
}

function normalizeUnifiedTemplate(value: unknown): Record<string, unknown> {
  const template = object(value);
  if (!template) throw badRequest("[template] must be an object");
  rejectUnknownFields(template, ["id", "version", "variables"], "template");
  if (typeof template.id !== "string" || !Number.isSafeInteger(template.version) || (template.version as number) <= 0
    || !object(template.variables)) {
    throw badRequest("[template] requires [id], positive integer [version], and object [variables]");
  }
  return template;
}

function elasticCompletionRequestBody(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  streaming: boolean,
): Record<string, unknown> {
  if (endpoint.task_type === "completion") {
    rejectUnknownFields(request, ["input", "task_settings"], "request");
    if (typeof request.input !== "string") throw badRequest("completion inference requires [input] as a string");
    requestTaskSettings(endpoint, request.task_settings);
    return {
      model: endpoint.service_settings.model_id,
      messages: [{ role: "user", content: request.input }],
      n: 1,
      stream: streaming,
      ...(streaming ? { stream_options: { include_usage: true } } : {}),
    };
  }

  rejectUnknownFields(request, [
    "messages", "model", "max_completion_tokens", "stop", "temperature", "tool_choice", "tools", "top_p",
    "reasoning", "cache_control", "session_id", "template",
  ], "request");
  if (request.model !== undefined && (typeof request.model !== "string" || request.model.length === 0)) {
    throw badRequest("[model] must be a non-empty string");
  }
  const hasMessages = request.messages !== undefined;
  const hasTemplate = request.template !== undefined;
  if (hasMessages === hasTemplate) throw badRequest("chat_completion inference requires exactly one of [messages] or [template]");
  const messages = hasMessages ? normalizeUnifiedMessages(request.messages) : undefined;
  const template = hasTemplate ? normalizeUnifiedTemplate(request.template) : undefined;
  if (request.max_completion_tokens !== undefined
    && (!Number.isSafeInteger(request.max_completion_tokens) || (request.max_completion_tokens as number) <= 0)) {
    throw badRequest("[max_completion_tokens] must be a positive integer");
  }
  if (request.stop !== undefined && (!Array.isArray(request.stop) || request.stop.some((item) => typeof item !== "string"))) {
    throw badRequest("[stop] must be an array of strings");
  }
  for (const field of ["temperature", "top_p"] as const) {
    if (request[field] !== undefined && (typeof request[field] !== "number" || !Number.isFinite(request[field]))) {
      throw badRequest(`[${field}] must be a finite number`);
    }
  }
  if (request.tool_choice !== undefined && typeof request.tool_choice !== "string" && !object(request.tool_choice)) {
    throw badRequest("[tool_choice] must be a string or an object");
  }
  if (typeof request.tool_choice === "string" && !["auto", "none", "required"].includes(request.tool_choice)) {
    throw badRequest("[tool_choice] must be [auto], [none], [required], or a function choice");
  }
  if (request.tool_choice !== undefined && typeof request.tool_choice !== "string") {
    const choice = object(request.tool_choice)!;
    rejectUnknownFields(choice, ["type", "function"], "tool_choice");
    const fn = object(choice.function);
    if (choice.type !== "function" || !fn || typeof fn.name !== "string") {
      throw badRequest("[tool_choice] function choices require [type] [function] and [function.name]");
    }
    rejectUnknownFields(fn, ["name"], "tool_choice.function");
  }
  if (request.tools !== undefined) {
    if (!Array.isArray(request.tools)) throw badRequest("[tools] must be an array of objects");
    request.tools.forEach((rawTool, index) => {
      const tool = object(rawTool);
      const fn = object(tool?.function);
      if (!tool || typeof tool.type !== "string" || !fn || typeof fn.name !== "string") {
        throw badRequest(`[tools][${index}] requires [type] and function [name]`);
      }
      rejectUnknownFields(tool, ["type", "function"], `tools[${index}]`);
      rejectUnknownFields(fn, ["description", "name", "parameters", "strict"], `tools[${index}].function`);
      if (fn.description !== undefined && typeof fn.description !== "string") {
        throw badRequest(`[tools][${index}].function.description] must be a string`);
      }
      if (fn.parameters !== undefined && !object(fn.parameters)) {
        throw badRequest(`[tools][${index}].function.parameters] must be an object`);
      }
      if (fn.strict !== undefined && typeof fn.strict !== "boolean") {
        throw badRequest(`[tools][${index}].function.strict] must be a boolean`);
      }
    });
  }
  if (request.cache_control !== undefined) {
    const cacheControl = object(request.cache_control);
    if (!cacheControl) throw badRequest("[cache_control] must be an object");
    rejectUnknownFields(cacheControl, ["type", "ttl"], "cache_control");
    if (cacheControl.type !== undefined && typeof cacheControl.type !== "string") {
      throw badRequest("[cache_control.type] must be a string");
    }
    if (cacheControl.ttl !== undefined && cacheControl.ttl !== null && typeof cacheControl.ttl !== "string") {
      throw badRequest("[cache_control.ttl] must be a duration string or null");
    }
  }
  if (request.session_id !== undefined && typeof request.session_id !== "string") throw badRequest("[session_id] must be a string");
  const storedReasoning = object(endpoint.task_settings?.reasoning);
  const reasoning = request.reasoning === undefined
    ? storedReasoning
    : normalizedElasticReasoning(request.reasoning, "reasoning");
  const body: Record<string, unknown> = {
    model: request.model ?? endpoint.service_settings.model_id,
    ...(messages === undefined ? {} : { messages }),
    ...(template === undefined ? {} : { template }),
    ...(request.max_completion_tokens === undefined ? {} : { max_completion_tokens: request.max_completion_tokens }),
    ...(request.stop === undefined ? {} : { stop: request.stop }),
    ...(request.temperature === undefined ? {} : { temperature: request.temperature }),
    ...(request.tool_choice === undefined ? {} : { tool_choice: request.tool_choice }),
    ...(request.tools === undefined ? {} : { tools: request.tools }),
    ...(request.top_p === undefined ? {} : { top_p: request.top_p }),
    ...(reasoning === undefined ? {} : { reasoning }),
    ...(request.cache_control === undefined ? {} : { cache_control: request.cache_control }),
    ...(request.session_id === undefined ? {} : { session_id: request.session_id }),
    n: 1,
    stream: streaming,
    ...(streaming ? { stream_options: { include_usage: true } } : {}),
  };
  return body;
}

function elasticChatCompletionResults(value: unknown): Record<string, unknown> {
  const response = object(value);
  if (!response || !Array.isArray(response.choices) || response.choices.length === 0
    || response.choices.some((choice) => object(choice) === undefined)) {
    throw new ApiError(502, "inference_exception", "Elastic inference response has no valid chat completion choices");
  }
  return response;
}

function elasticCompletionResults(value: unknown): Record<string, unknown> {
  const response = object(value);
  if (!response || !Array.isArray(response.choices) || response.choices.length === 0) {
    throw new ApiError(502, "inference_exception", "Elastic inference response has no completion choices");
  }
  const completion = response.choices.map((rawChoice) => {
    const choice = object(rawChoice);
    const message = object(choice?.message);
    const content = choice?.text ?? message?.content;
    if (content !== undefined && content !== null && typeof content !== "string") {
      throw new ApiError(502, "inference_exception", "Elastic inference response contains an invalid completion result");
    }
    return { result: typeof content === "string" ? content : "" };
  });
  return { completion };
}

async function sendElasticCompletionRequest(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
  regionPolicy: InferenceRegionPolicy | undefined,
  streaming: boolean,
): Promise<Response> {
  const authorization = process.env.ELASTICSEARCH_TS_ELASTIC_INFERENCE_AUTHORIZATION;
  if (!authorization || /[\r\n]/.test(authorization)) {
    throw new ApiError(503, "inference_exception", "Set ELASTICSEARCH_TS_ELASTIC_INFERENCE_AUTHORIZATION to use the Elastic inference service");
  }
  const url = upstreamUrl(endpoint.task_type);
  const body = elasticCompletionRequestBody(endpoint, request, streaming);
  let headers: Headers;
  try {
    headers = new Headers({
      authorization,
      "content-type": "application/json",
      "x-elastic-es-version": "9.6.0",
      ...currentElasticInferenceRequestHeaders(),
    });
  } catch {
    throw new ApiError(503, "inference_exception", "ELASTICSEARCH_TS_ELASTIC_INFERENCE_AUTHORIZATION is not a valid HTTP header value");
  }
  if (regionPolicy && "allowed_geos" in regionPolicy && regionPolicy.allowed_geos.length > 0) {
    headers.set("x-elastic-inference-allowed-geos", regionPolicy.allowed_geos.join(","));
  } else if (regionPolicy && "allowed_regions" in regionPolicy && regionPolicy.allowed_regions.length > 0) {
    headers.set("x-elastic-inference-allowed-regions", regionPolicy.allowed_regions
      .map(({ csp, region }) => `${csp}:${region}`).join(","));
  }
  let response: Response;
  try {
    response = await fetch(url, {
      method: "POST",
      headers,
      body: JSON.stringify(body),
      ...(timeoutMs > 0 ? { signal: AbortSignal.timeout(Math.max(1, Math.round(timeoutMs))) } : {}),
    });
  } catch (error) {
    if (error instanceof Error && error.name === "TimeoutError") {
      throw new ApiError(504, "inference_exception", "Elastic inference service request timed out");
    }
    throw new ApiError(502, "inference_exception", "Elastic inference service request failed");
  }
  if (!response.ok) throw upstreamError(response, await response.text(), endpoint.inference_id);
  if (streaming && !response.body) throw new ApiError(502, "inference_exception", "Elastic inference service returned no stream body");
  return response;
}

export async function executeElasticInferenceStream(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
  regionPolicy?: InferenceRegionPolicy,
): Promise<Response> {
  if (!ELASTIC_COMPLETION_TASK_TYPES.has(endpoint.task_type)) {
    throw badRequest(`[task_type] [${endpoint.task_type}] does not support streaming Elastic inference`);
  }
  return sendElasticCompletionRequest(endpoint, request, timeoutMs, regionPolicy, true);
}

export async function executeElasticInference(
  endpoint: InferenceEndpointRecord,
  request: Record<string, unknown>,
  timeoutMs: number,
  regionPolicy?: InferenceRegionPolicy,
): Promise<Record<string, unknown>> {
  if (ELASTIC_COMPLETION_TASK_TYPES.has(endpoint.task_type)) {
    const response = await sendElasticCompletionRequest(endpoint, request, timeoutMs, regionPolicy, false);
    let result: unknown;
    try {
      result = await response.json() as unknown;
    } catch {
      throw new ApiError(502, "inference_exception", "Elastic inference service returned invalid JSON");
    }
    return endpoint.task_type === "chat_completion" ? elasticChatCompletionResults(result) : elasticCompletionResults(result);
  }
  const authorization = process.env.ELASTICSEARCH_TS_ELASTIC_INFERENCE_AUTHORIZATION;
  if (!authorization || /[\r\n]/.test(authorization)) {
    throw new ApiError(503, "inference_exception", "Set ELASTICSEARCH_TS_ELASTIC_INFERENCE_AUTHORIZATION to use the Elastic inference service");
  }
  const url = upstreamUrl(endpoint.task_type);
  const allowedRequestFields = endpoint.task_type === "rerank"
    ? ["input", "query", "top_n", "return_documents", "task_settings"]
    : ["input", "input_type", "task_settings"];
  rejectUnknownFields(request, allowedRequestFields, "request");
  const settings = requestTaskSettings(endpoint, request.task_settings);
  let body: Record<string, unknown>;
  let expectedCount = 0;
  let sparseTruncationFlags: boolean[] = [];
  if (endpoint.task_type === "decision") {
    const input = normalizeInferenceString(request.input, ["text", "image"], "input");
    if (input.value.length === 0) throw badRequest("[input] cannot be empty");
    body = {
      model: endpoint.service_settings.model_id,
      input,
      questions: decisionQuestionsForService(settings?.questions),
    };
  } else if (endpoint.task_type === "document_extraction") {
    const rawInputs = Array.isArray(request.input) ? request.input : request.input === undefined ? [] : [request.input];
    if (rawInputs.length === 0) throw badRequest("[input] must contain at least one document");
    const input = rawInputs.map((entry, index) => {
      const document = object(entry);
      if (!document) throw badRequest(`[input][${index}] must be an object containing [content]`);
      rejectUnknownFields(document, ["content"], `input[${index}]`);
      const content = normalizeInferenceString(document.content, ["pdf", "image", "html"], `input[${index}].content`);
      if (!content.value) throw badRequest(`[input][${index}].content.value cannot be empty`);
      return { content };
    });
    body = {
      model: endpoint.service_settings.model_id,
      input,
      ...(typeof settings?.output_format === "string" ? { output_format: settings.output_format } : {}),
      ...(object(settings?.parameters) && Object.keys(object(settings?.parameters)!).length > 0
        ? { parameters: settings!.parameters }
        : {}),
    };
  } else if (endpoint.task_type === "text_embedding") {
    const rawInputs = typeof request.input === "string" ? [request.input] : request.input;
    if (!Array.isArray(rawInputs) || rawInputs.length === 0 || rawInputs.some((entry) => typeof entry !== "string")) {
      throw badRequest("[input] must be a string or a non-empty array of strings");
    }
    expectedCount = rawInputs.length;
    const usage = inferenceUsageContext(request.input_type);
    body = {
      model: endpoint.service_settings.model_id,
      input: rawInputs,
      ...(typeof endpoint.service_settings.dimensions === "number" ? { dimensions: endpoint.service_settings.dimensions } : {}),
      ...(usage.usageContext === undefined ? {} : { usage_context: usage.usageContext }),
    };
  } else if (endpoint.task_type === "embedding") {
    const rawInputs = Array.isArray(request.input) ? request.input : request.input === undefined ? [] : [request.input];
    if (rawInputs.length === 0) throw badRequest("[input] must contain at least one input");
    const inputs = rawInputs.map((entry, index) => ({
      content: normalizeDenseEmbeddingGroup(entry, `input[${index}]`),
    }));
    expectedCount = inputs.length;
    const usage = inferenceUsageContext(request.input_type);
    body = {
      model: endpoint.service_settings.model_id,
      input: inputs,
      ...(typeof endpoint.service_settings.dimensions === "number" ? { dimensions: endpoint.service_settings.dimensions } : {}),
      ...(usage.usageContext === undefined ? {} : { usage_context: usage.usageContext }),
    };
  } else if (endpoint.task_type === "sparse_embedding") {
    const rawInputs = typeof request.input === "string" ? [request.input] : request.input;
    if (!Array.isArray(rawInputs) || rawInputs.length === 0 || rawInputs.some((entry) => typeof entry !== "string")) {
      throw badRequest("[input] must be a string or a non-empty array of strings");
    }
    const maxTokens = endpoint.service_settings.max_input_tokens;
    const maxLength = typeof maxTokens === "number" ? Math.floor(maxTokens * 3) : undefined;
    sparseTruncationFlags = rawInputs.map((entry) => maxLength !== undefined && entry.length > maxLength);
    expectedCount = rawInputs.length;
    const inputs = rawInputs.map((entry) => maxLength === undefined ? entry : entry.slice(0, maxLength));
    const usage = inferenceUsageContext(request.input_type);
    body = {
      model: endpoint.service_settings.model_id,
      input: inputs,
      ...(usage.usageContext === undefined ? {} : { usage_context: usage.usageContext }),
    };
  } else if (endpoint.task_type === "rerank") {
    const query = normalizeInferenceString(request.query, ["text", "image"], "query");
    const documents = normalizeRerankInputs(request.input);
    const topN = request.top_n;
    if (topN !== undefined && (!Number.isSafeInteger(topN) || (topN as number) <= 0)) {
      throw badRequest("[top_n] must be a positive integer");
    }
    if (request.return_documents !== undefined && typeof request.return_documents !== "boolean") {
      throw badRequest("[return_documents] must be a boolean");
    }
    expectedCount = documents.length;
    body = {
      model: endpoint.service_settings.model_id,
      query,
      documents,
      ...(topN === undefined ? {} : { top_n: topN }),
      ...(request.return_documents === undefined ? {} : { return_documents: request.return_documents }),
    };
  } else {
    throw badRequest(`[task_type] [${endpoint.task_type}] is not supported by the Elastic inference service`);
  }
  let headers: Headers;
  try {
    const embeddingUsage = endpoint.task_type === "text_embedding" || endpoint.task_type === "embedding"
      || endpoint.task_type === "sparse_embedding";
    const usage = embeddingUsage ? inferenceUsageContext(request.input_type) : undefined;
    headers = new Headers({
      authorization,
      "content-type": "application/json",
      "x-elastic-es-version": "9.6.0",
      ...(usage === undefined ? {} : { "x-elastic-product-use-case": usage.productUseCase }),
      ...currentElasticInferenceRequestHeaders(),
    });
  } catch {
    throw new ApiError(503, "inference_exception", "ELASTICSEARCH_TS_ELASTIC_INFERENCE_AUTHORIZATION is not a valid HTTP header value");
  }
  if (regionPolicy && "allowed_geos" in regionPolicy && regionPolicy.allowed_geos.length > 0) {
    headers.set("x-elastic-inference-allowed-geos", regionPolicy.allowed_geos.join(","));
  } else if (regionPolicy && "allowed_regions" in regionPolicy && regionPolicy.allowed_regions.length > 0) {
    headers.set("x-elastic-inference-allowed-regions", regionPolicy.allowed_regions
      .map(({ csp, region }) => `${csp}:${region}`).join(","));
  }
  let response: Response;
  try {
    response = await fetch(url, {
      method: "POST",
      headers,
      body: JSON.stringify(body),
      ...(timeoutMs > 0 ? { signal: AbortSignal.timeout(Math.max(1, Math.round(timeoutMs))) } : {}),
    });
  } catch (error) {
    if (error instanceof Error && error.name === "TimeoutError") {
      throw new ApiError(504, "inference_exception", "Elastic inference service request timed out");
    }
    throw new ApiError(502, "inference_exception", "Elastic inference service request failed");
  }
  const responseText = await response.text();
  if (!response.ok) throw upstreamError(response, responseText, endpoint.inference_id);
  let result: unknown;
  try {
    result = JSON.parse(responseText);
  } catch {
    throw new ApiError(502, "inference_exception", "Elastic inference service returned invalid JSON");
  }
  if (endpoint.task_type === "decision") return decisionResults(result);
  if (endpoint.task_type === "document_extraction") return documentExtractionResults(result);
  if (endpoint.task_type === "sparse_embedding") return sparseEmbeddingResults(result, sparseTruncationFlags, expectedCount);
  if (endpoint.task_type === "rerank") return rerankResults(result, expectedCount);
  return denseEmbeddingResults(result, endpoint.task_type, expectedCount);
}
