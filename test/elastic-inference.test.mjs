import assert from "node:assert/strict";
import { createServer as createHttpServer } from "node:http";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import {
  mergeElasticInferenceTaskSettings,
  normalizedElasticInferenceTaskSettings,
  validateElasticInferenceServiceSettings,
} from "../dist/core/elastic-inference.js";
import { listenElasticsearchServer } from "../dist/index.js";

const questions = {
  complaint: { type: "predicate", instructions: "Is the customer complaining?" },
  team: {
    type: "choice",
    instructions: "Which team should handle this?",
    choices: { billing: "Charges and refunds", other: null },
  },
  anger: {
    type: "score",
    instructions: "How angry is the customer?",
    levels: ["calm", { label: "furious", description: "Threatens to leave" }],
  },
};

function listen(server) {
  return new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });
}

function close(server) {
  return new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

test("Elastic inference settings validate and merge with Elasticsearch task semantics", () => {
  assert.deepEqual(validateElasticInferenceServiceSettings("decision", { model_id: "eis-model" }), { model_id: "eis-model" });
  assert.deepEqual(validateElasticInferenceServiceSettings("text_embedding", {
    model_id: "dense-model", dimensions: 384, max_input_tokens: 512, similarity: "COSINE",
  }), { model_id: "dense-model", dimensions: 384, max_input_tokens: 512, similarity: "cosine" });
  assert.deepEqual(validateElasticInferenceServiceSettings("sparse_embedding", {
    model_id: "sparse-model", max_input_tokens: 256, max_batch_size: 16,
  }), { model_id: "sparse-model", max_input_tokens: 256, max_batch_size: 16 });
  assert.deepEqual(validateElasticInferenceServiceSettings("completion", { model_id: "completion-model" }), { model_id: "completion-model" });
  assert.deepEqual(normalizedElasticInferenceTaskSettings("chat_completion", {
    reasoning: { effort: "HIGH", summary: "concise", exclude: false },
  }), { reasoning: { effort: "high", summary: "concise", exclude: false } });
  assert.throws(() => normalizedElasticInferenceTaskSettings("chat_completion", { reasoning: { enabled: false } }), { statusCode: 400 });
  assert.deepEqual(
    mergeElasticInferenceTaskSettings("chat_completion", { reasoning: { effort: "low" } }, { reasoning: null }),
    undefined,
  );
  assert.throws(() => validateElasticInferenceServiceSettings("decision", { model_id: "eis-model", rate_limit: {} }), { statusCode: 400 });
  assert.throws(() => validateElasticInferenceServiceSettings("completion", { model_id: "eis-model", dimensions: 3 }), { statusCode: 400 });
  assert.throws(() => validateElasticInferenceServiceSettings("sparse_embedding", { model_id: "sparse-model", max_batch_size: 1025 }), { statusCode: 400 });
  assert.throws(() => normalizedElasticInferenceTaskSettings("rerank", { top_n: 2 }), { statusCode: 400 });
  assert.throws(() => normalizedElasticInferenceTaskSettings("decision", {
    questions: { single: { type: "choice", instructions: "Choose", choices: { only: null } } },
  }), { statusCode: 400 });
  assert.throws(() => normalizedElasticInferenceTaskSettings("document_extraction", { output_format: "html" }), { statusCode: 400 });
  assert.deepEqual(
    mergeElasticInferenceTaskSettings("document_extraction", { output_format: "markdown", parameters: { preset: "ocr", page: 1 } }, {
      parameters: { page: 2 },
    }),
    { output_format: "markdown", parameters: { preset: "ocr", page: 2 } },
  );
  assert.deepEqual(
    mergeElasticInferenceTaskSettings("decision", { questions }, { questions: { replacement: { type: "predicate", instructions: "Replace all?" } } }),
    { questions: { replacement: { type: "predicate", instructions: "Replace all?" } } },
  );
});

test("Elastic decision and document extraction endpoints match Elasticsearch 9.6 payloads", async (context) => {
  const previousUrl = process.env.ELASTICSEARCH_TS_ELASTIC_INFERENCE_URL;
  const previousAuthorization = process.env.ELASTICSEARCH_TS_ELASTIC_INFERENCE_AUTHORIZATION;
  const upstreamRequests = [];
  const upstream = createHttpServer(async (request, response) => {
    const chunks = [];
    for await (const chunk of request) chunks.push(chunk);
    const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
    upstreamRequests.push({ url: request.url, headers: request.headers, body });
    if (body.model === "rate-limited") {
      response.writeHead(429, { "content-type": "application/json" });
      response.end(JSON.stringify({ error: "request limit reached" }));
      return;
    }
    if (body.model === "validation-error") {
      response.writeHead(422, { "content-type": "application/json" });
      response.end(JSON.stringify({ error: "input contains an unsupported value" }));
      return;
    }
    if (request.url === "/api/v1/chat" && body.stream === true) {
      response.writeHead(200, { "content-type": "text/event-stream" });
      response.end([
        `data: ${JSON.stringify({
          id: "chatcmpl-stream",
          object: "chat.completion.chunk",
          choices: [{ index: 0, delta: { role: "assistant", content: "streamed" } }],
        })}\n\n`,
        "data: [DONE]\n\n",
      ].join(""));
      return;
    }
    if (request.url === "/api/v1/chat") {
      response.writeHead(200, { "content-type": "application/json" });
      response.end(JSON.stringify({
        id: "chatcmpl-nonstream",
        object: "chat.completion",
        model: body.model,
        choices: [{ index: 0, message: { role: "assistant", content: "Hello from EIS" }, finish_reason: "stop" }],
        usage: { prompt_tokens: 8, completion_tokens: 4, total_tokens: 12 },
      }));
      return;
    }
    response.writeHead(200, { "content-type": "application/json" });
    if (request.url === "/api/v1/decide") {
      response.end(JSON.stringify({
        answers: [
          { type: "predicate", name: "complaint", probability: 0.94 },
          {
            type: "choice", name: "team", choice: "billing", confidence: 0.89,
            probabilities: [{ value: "billing", probability: 0.91 }, { value: "other", probability: 0.09 }],
          },
          {
            type: "score", name: "anger", score: 0.7, confidence: 0.62,
            probabilities: [
              { value: 1, label: "furious", probability: 0.7 },
              { value: 0, label: "calm", probability: 0.3 },
            ],
          },
        ],
        usage: { total_tokens: 42 },
      }));
      return;
    }
    if (request.url === "/api/v1/embed/text/dense" || request.url === "/api/v1/embed/dense") {
      const vectors = body.model === "dense-text-l2-model"
        ? body.input.map((input) => input === "l2 query" ? [0, 1, 0] : [1, 0, 0])
        : body.input.map(() => [0.1, 0.2, 0.3]);
      response.end(JSON.stringify({ data: vectors }));
      return;
    }
    if (request.url === "/api/v1/embed/text/sparse") {
      response.end(JSON.stringify({ data: body.input.map((input) => ({ [input]: 0.75 })) }));
      return;
    }
    if (request.url === "/api/v1/rerank") {
      response.end(JSON.stringify({ results: [{ index: 1, relevance_score: 0.97, text: "second document" }] }));
      return;
    }
    response.end(JSON.stringify({
      results: [{ content: "# Annual Report", metadata: { title: "Annual Report" } }],
      usage: { total_tokens: 42 },
    }));
  });
  await listen(upstream);
  const upstreamAddress = upstream.address();
  assert.ok(upstreamAddress && typeof upstreamAddress !== "string");
  process.env.ELASTICSEARCH_TS_ELASTIC_INFERENCE_URL = `http://127.0.0.1:${upstreamAddress.port}`;
  process.env.ELASTICSEARCH_TS_ELASTIC_INFERENCE_AUTHORIZATION = "ApiKey local-test";

  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-elastic-inference-"));
  const server = await listenElasticsearchServer({
    dataPath,
    host: "127.0.0.1",
    port: 0,
    transportHost: "127.0.0.1",
    transportPort: 0,
    securityEnabled: false,
    httpTls: false,
    transportTls: false,
  });
  context.after(async () => {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
    await close(upstream);
    if (previousUrl === undefined) delete process.env.ELASTICSEARCH_TS_ELASTIC_INFERENCE_URL;
    else process.env.ELASTICSEARCH_TS_ELASTIC_INFERENCE_URL = previousUrl;
    if (previousAuthorization === undefined) delete process.env.ELASTICSEARCH_TS_ELASTIC_INFERENCE_AUTHORIZATION;
    else process.env.ELASTICSEARCH_TS_ELASTIC_INFERENCE_AUTHORIZATION = previousAuthorization;
  });

  const address = server.address();
  assert.ok(address && typeof address !== "string");
  const baseUrl = `http://127.0.0.1:${address.port}`;
  const createEndpoint = async (taskType, id, serviceSettings, taskSettings) => fetch(`${baseUrl}/_inference/${taskType}/${id}`, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      service: "elastic",
      service_settings: serviceSettings,
      ...(taskSettings ? { task_settings: taskSettings } : {}),
    }),
  });
  const regionPolicy = await fetch(`${baseUrl}/_inference/_region_policy`, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ region_policy: { allowed_geos: ["north_america"] } }),
  });
  assert.equal(regionPolicy.status, 200);

  const createdCompletion = await createEndpoint("completion", "completion", { model_id: "completion-model" });
  assert.equal(createdCompletion.status, 200);
  const completionResponse = await fetch(`${baseUrl}/_inference/completion/completion`, {
    method: "POST",
    headers: {
      "content-type": "application/json",
      "x-elastic-trace-id": "trace-completion-1",
      "x-elastic-user-id": "user-completion-1",
      "x-elastic-space-id": "space-completion-1",
      "x-elastic-product-solution": "search",
      "x-elastic-product-feature": "completion-test",
      "x-elastic-inference-interaction-id": "interaction-completion-1",
      "x-unrelated-caller-header": "do-not-forward",
    },
    body: JSON.stringify({ input: "What is Elastic?" }),
  });
  assert.equal(completionResponse.status, 200);
  assert.deepEqual(await completionResponse.json(), { completion: [{ result: "Hello from EIS" }] });
  const completionRequest = upstreamRequests.find((entry) => entry.url === "/api/v1/chat");
  assert.deepEqual(completionRequest.body, {
    model: "completion-model",
    messages: [{ role: "user", content: "What is Elastic?" }],
    n: 1,
    stream: false,
  });
  assert.equal(completionRequest.headers.authorization, "ApiKey local-test");
  assert.equal(completionRequest.headers["x-elastic-inference-allowed-geos"], "north_america");
  assert.equal(completionRequest.headers["x-elastic-trace-id"], "trace-completion-1");
  assert.equal(completionRequest.headers["x-elastic-user-id"], "user-completion-1");
  assert.equal(completionRequest.headers["x-elastic-space-id"], "space-completion-1");
  assert.equal(completionRequest.headers["x-elastic-product-solution"], "search");
  assert.equal(completionRequest.headers["x-elastic-product-feature"], "completion-test");
  assert.equal(completionRequest.headers["x-elastic-inference-interaction-id"], "interaction-completion-1");
  assert.equal(completionRequest.headers["x-unrelated-caller-header"], undefined);

  const concurrentCompletionInputs = [
    { input: "isolation-a", traceId: "trace-isolation-a" },
    { input: "isolation-b", traceId: "trace-isolation-b" },
  ];
  const concurrentCompletionResponses = await Promise.all(concurrentCompletionInputs.map(({ input, traceId }) =>
    fetch(`${baseUrl}/_inference/completion/completion`, {
      method: "POST",
      headers: { "content-type": "application/json", "x-elastic-trace-id": traceId },
      body: JSON.stringify({ input }),
    })));
  assert.deepEqual(concurrentCompletionResponses.map(({ status }) => status), [200, 200]);
  for (const { input, traceId } of concurrentCompletionInputs) {
    const upstreamRequest = upstreamRequests.find((entry) => entry.body.messages?.[0]?.content === input);
    assert.equal(upstreamRequest.headers["x-elastic-trace-id"], traceId);
    assert.equal(upstreamRequest.headers["x-elastic-user-id"], undefined);
  }

  const createdChatCompletion = await createEndpoint("chat_completion", "chat", { model_id: "configured-chat-model" }, {
    reasoning: { effort: "low", summary: "auto" },
  });
  assert.equal(createdChatCompletion.status, 200);
  const chatBody = {
    model: "request-chat-model",
    messages: [{ role: "user", content: "Say hello" }],
    max_completion_tokens: 32,
    stop: ["END"],
    temperature: 0.25,
    tool_choice: "auto",
    tools: [{ type: "function", function: { name: "lookup", parameters: { type: "object" } } }],
    top_p: 0.8,
    reasoning: { effort: "high", summary: "concise", exclude: false },
    cache_control: { type: "ephemeral", ttl: "1h" },
    session_id: "conversation-1",
  };
  const chatResponse = await fetch(`${baseUrl}/_inference/chat_completion/chat`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(chatBody),
  });
  assert.equal(chatResponse.status, 200);
  assert.deepEqual(await chatResponse.json(), {
    id: "chatcmpl-nonstream",
    object: "chat.completion",
    model: "request-chat-model",
    choices: [{ index: 0, message: { role: "assistant", content: "Hello from EIS" }, finish_reason: "stop" }],
    usage: { prompt_tokens: 8, completion_tokens: 4, total_tokens: 12 },
  });
  const chatRequest = upstreamRequests.find((entry) => entry.url === "/api/v1/chat" && entry.body.stream === false && entry.body.messages?.[0]?.content === "Say hello");
  assert.deepEqual(chatRequest.body, {
    ...chatBody,
    n: 1,
    stream: false,
  });

  const templateResponse = await fetch(`${baseUrl}/_inference/chat_completion/chat`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ template: { id: "support-reply", version: 2, variables: { customer: "User01" } } }),
  });
  assert.equal(templateResponse.status, 200);
  await templateResponse.json();
  const templateRequest = upstreamRequests.find((entry) => entry.url === "/api/v1/chat" && entry.body.template?.id === "support-reply");
  assert.deepEqual(templateRequest.body.template, { id: "support-reply", version: 2, variables: { customer: "User01" } });
  assert.deepEqual(templateRequest.body.reasoning, { effort: "low", summary: "auto" });

  const invalidChatResponse = await fetch(`${baseUrl}/_inference/chat_completion/chat`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ messages: [{ role: "user", content: "Hello" }], task_settings: {} }),
  });
  assert.equal(invalidChatResponse.status, 400);

  const completionStreamResponse = await fetch(`${baseUrl}/_inference/completion/completion/_stream`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ input: "Stream this answer" }),
  });
  assert.equal(completionStreamResponse.status, 200);
  assert.match(await completionStreamResponse.text(), /"completion":\[\{"delta":"streamed"\}\]/);
  const completionStreamRequest = upstreamRequests.find((entry) => entry.url === "/api/v1/chat" && entry.body.stream === true && entry.body.messages?.[0]?.content === "Stream this answer");
  assert.deepEqual(completionStreamRequest.body, {
    model: "completion-model",
    messages: [{ role: "user", content: "Stream this answer" }],
    n: 1,
    stream: true,
    stream_options: { include_usage: true },
  });

  const chatStreamResponse = await fetch(`${baseUrl}/_inference/chat_completion/chat/_stream`, {
    method: "POST",
    headers: {
      "content-type": "application/json",
      "x-elastic-inference-interaction-id": "interaction-chat-stream-1",
    },
    body: JSON.stringify({ messages: [{ role: "user", content: "Stream hello" }] }),
  });
  assert.equal(chatStreamResponse.status, 200);
  assert.match(await chatStreamResponse.text(), /"chat_completion":\{"id":"chatcmpl-stream"/);
  const chatStreamRequest = upstreamRequests.find((entry) => entry.url === "/api/v1/chat" && entry.body.stream === true && entry.body.messages?.[0]?.content === "Stream hello");
  assert.equal(chatStreamRequest.body.model, "configured-chat-model");
  assert.equal(chatStreamRequest.headers["x-elastic-inference-interaction-id"], "interaction-chat-stream-1");
  assert.deepEqual(chatStreamRequest.body.reasoning, { effort: "low", summary: "auto" });
  assert.deepEqual(chatStreamRequest.body.stream_options, { include_usage: true });

  const createdDecision = await createEndpoint("decision", "triage", { model_id: "decision-model" }, { questions });
  assert.equal(createdDecision.status, 200);
  const decisionEndpoint = await createdDecision.json();
  assert.equal(decisionEndpoint.service_settings.model_id, "decision-model");

  const decisionResponse = await fetch(`${baseUrl}/_inference/decision/triage`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ input: "I was charged twice for my order." }),
  });
  assert.equal(decisionResponse.status, 200);
  assert.deepEqual(await decisionResponse.json(), {
    decision: {
      answers: {
        complaint: { type: "predicate", probability: 0.94 },
        team: {
          type: "choice", choice: "billing",
          probabilities: [{ value: "billing", probability: 0.91 }, { value: "other", probability: 0.09 }],
          confidence: 0.89,
        },
        anger: {
          type: "score", score: 0.7,
          probabilities: [
            { value: 0, label: "calm", probability: 0.3 },
            { value: 1, label: "furious", probability: 0.7 },
          ],
          confidence: 0.62,
        },
      },
    },
  });
  const decisionRequest = upstreamRequests.find((entry) => entry.url === "/api/v1/decide");
  assert.equal(decisionRequest.headers.authorization, "ApiKey local-test");
  assert.equal(decisionRequest.headers["x-elastic-es-version"], "9.6.0");
  assert.equal(decisionRequest.headers["x-elastic-inference-allowed-geos"], "north_america");
  assert.deepEqual(decisionRequest.body.input, { type: "text", format: "text", value: "I was charged twice for my order." });
  assert.deepEqual(decisionRequest.body.questions, [
    { type: "predicate", name: "complaint", instructions: "Is the customer complaining?" },
    {
      type: "choice", name: "team", instructions: "Which team should handle this?",
      choices: [{ value: "billing", description: "Charges and refunds" }, { value: "other" }],
    },
    {
      type: "score", name: "anger", instructions: "How angry is the customer?",
      levels: [{ label: "calm" }, { label: "furious", description: "Threatens to leave" }],
    },
  ]);

  const createdExtraction = await createEndpoint("document_extraction", "extract", { model_id: "document-model" }, {
    output_format: "markdown",
    parameters: { preset: "ocr", page: 1 },
  });
  assert.equal(createdExtraction.status, 200);
  const extractionResponse = await fetch(`${baseUrl}/_inference/document_extraction/extract`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      input: [{ content: { type: "pdf", value: "data:application/pdf;base64,JVBERi0x" } }],
      task_settings: { parameters: { page: 2 } },
    }),
  });
  assert.equal(extractionResponse.status, 200);
  assert.deepEqual(await extractionResponse.json(), {
    document_extraction: [{ content: "# Annual Report", format: "markdown", metadata: { title: "Annual Report" } }],
  });
  const extractionRequest = upstreamRequests.find((entry) => entry.url === "/api/v1/document-extraction");
  assert.deepEqual(extractionRequest.body, {
    model: "document-model",
    input: [{ content: { type: "pdf", format: "base64", value: "data:application/pdf;base64,JVBERi0x" } }],
    output_format: "markdown",
    parameters: { preset: "ocr", page: 2 },
  });

  const singleExtractionResponse = await fetch(`${baseUrl}/_inference/document_extraction/extract`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      input: { content: { type: "image", format: "url", value: "https://example.com/scanned-page.png" } },
      task_settings: { output_format: "markdown" },
    }),
  });
  assert.equal(singleExtractionResponse.status, 200);
  const singleExtractionRequest = upstreamRequests.filter((entry) => entry.url === "/api/v1/document-extraction")[1];
  assert.deepEqual(singleExtractionRequest.body.input, [{
    content: { type: "image", format: "url", value: "https://example.com/scanned-page.png" },
  }]);

  const createdTextEmbedding = await createEndpoint("text_embedding", "dense-text", {
    model_id: "dense-text-model", dimensions: 3, max_input_tokens: 512, similarity: "cosine",
  });
  assert.equal(createdTextEmbedding.status, 200);
  const createdDotProductEmbedding = await createEndpoint("text_embedding", "dense-text-dot-product", {
    model_id: "dense-text-dot-product-model", dimensions: 3, max_input_tokens: 512, similarity: "dot_product",
  });
  assert.equal(createdDotProductEmbedding.status, 200);
  const createdL2Embedding = await createEndpoint("text_embedding", "dense-text-l2", {
    model_id: "dense-text-l2-model", dimensions: 3, max_input_tokens: 512, similarity: "l2_norm",
  });
  assert.equal(createdL2Embedding.status, 200);
  const createdMultimodalEmbedding = await createEndpoint("embedding", "semantic-field-embedding", {
    model_id: "semantic-field-embedding-model", dimensions: 3, similarity: "cosine",
  });
  assert.equal(createdMultimodalEmbedding.status, 200);
  const textEmbeddingResponse = await fetch(`${baseUrl}/_inference/text_embedding/dense-text`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ input: ["first text", "second text"], input_type: "search" }),
  });
  assert.equal(textEmbeddingResponse.status, 200);
  assert.deepEqual(await textEmbeddingResponse.json(), {
    text_embedding: [{ embedding: [0.1, 0.2, 0.3] }, { embedding: [0.1, 0.2, 0.3] }],
  });
  const denseTextRequest = upstreamRequests.find((entry) => entry.url === "/api/v1/embed/text/dense");
  assert.deepEqual(denseTextRequest.body, {
    model: "dense-text-model", input: ["first text", "second text"], dimensions: 3, usage_context: "search",
  });
  assert.equal(denseTextRequest.headers["x-elastic-product-use-case"], "internal_search");

  const mmrIndex = await fetch(`${baseUrl}/mmr_text_embedding`, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ mappings: { properties: {
      id: { type: "keyword" },
      vector: { type: "dense_vector", dims: 3 },
    } } }),
  });
  assert.equal(mmrIndex.status, 200);
  for (const [id, vector] of [["doc-1", [1, 0, 0]], ["doc-2", [0, 1, 0]], ["doc-3", [0, 0, 1]]]) {
    const indexed = await fetch(`${baseUrl}/mmr_text_embedding/_doc/${id}?refresh=true`, {
      method: "PUT",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ id, vector }),
    });
    assert.ok([200, 201].includes(indexed.status));
  }
  const embeddingMmrQuery = await fetch(`${baseUrl}/_query`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query: [
      "FROM mmr_text_embedding",
      "| SORT id",
      "| LIMIT 3",
      '| EVAL query_embedding = TEXT_EMBEDDING(CONCAT("mmr ", "query"), CONCAT("dense", "-text"), {"timeout": CONCAT("2", "s")})',
      '| MMR TEXT_EMBEDDING(CONCAT("mmr ", "query"), CONCAT("dense", "-text"), {"timeout": CONCAT("2", "s")}) ON vector LIMIT 2 WITH {"lambda": 0.9}',
      "| KEEP id, query_embedding",
    ].join(" ") }),
  });
  assert.equal(embeddingMmrQuery.status, 200, JSON.stringify(await embeddingMmrQuery.clone().json()));
  const embeddingMmrResult = await embeddingMmrQuery.json();
  assert.deepEqual(embeddingMmrResult.values, [
    ["doc-2", [0.1, 0.2, 0.3]],
    ["doc-3", [0.1, 0.2, 0.3]],
  ]);
  const mmrEmbeddingRequests = upstreamRequests.filter((entry) => entry.url === "/api/v1/embed/text/dense"
    && entry.body.input?.includes("mmr query"));
  assert.equal(mmrEmbeddingRequests.length, 1);
  assert.deepEqual(mmrEmbeddingRequests[0].body, {
    model: "dense-text-model", input: ["mmr query"], dimensions: 3,
  });
  assert.equal(mmrEmbeddingRequests[0].headers["x-elastic-product-use-case"], "unspecified");

  const knnEmbeddingQuery = await fetch(`${baseUrl}/_query`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query: [
      "FROM mmr_text_embedding METADATA _score",
      '| WHERE KNN(vector, TEXT_EMBEDDING("knn query", "dense-text", {"timeout": "2s"}), {"k": 2, "min_candidates": 3})',
      "| SORT _score DESC, id ASC",
      "| KEEP id, _score",
    ].join(" ") }),
  });
  assert.equal(knnEmbeddingQuery.status, 200, JSON.stringify(await knnEmbeddingQuery.clone().json()));
  const knnEmbeddingResult = await knnEmbeddingQuery.json();
  assert.deepEqual(knnEmbeddingResult.values.map(([id]) => id), ["doc-3", "doc-2"]);
  const knnEmbeddingRequests = upstreamRequests.filter((entry) => entry.url === "/api/v1/embed/text/dense"
    && entry.body.input?.includes("knn query"));
  assert.equal(knnEmbeddingRequests.length, 1);

  const mismatchedInferenceSimilarities = await fetch(`${baseUrl}/_query`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query: [
      "FROM mmr_text_embedding",
      "| LIMIT 1",
      '| DENSE_VECTOR generated_vector = id WITH {"inference_id":"dense-text-dot-product"}',
      '| WHERE KNN(generated_vector, TEXT_EMBEDDING("knn query", "dense-text"), {"similarity_function":"cosine"})',
    ].join(" ") }),
  });
  const mismatchedInferenceSimilaritiesBody = await mismatchedInferenceSimilarities.json();
  assert.equal(mismatchedInferenceSimilarities.status, 400, JSON.stringify(mismatchedInferenceSimilaritiesBody));
  assert.match(mismatchedInferenceSimilaritiesBody.error.reason, /different similarities/);

  const mismatchedInferenceSimilarityAlias = await fetch(`${baseUrl}/_query`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query: [
      "FROM mmr_text_embedding",
      "| LIMIT 1",
      '| DENSE_VECTOR generated_vector = id WITH {"inference_id":"dense-text-dot-product"}',
      '| EVAL query_vector = TEXT_EMBEDDING("knn query", "dense-text")',
      '| WHERE KNN(generated_vector, query_vector, {"similarity_function":"cosine"})',
    ].join(" ") }),
  });
  const mismatchedInferenceSimilarityAliasBody = await mismatchedInferenceSimilarityAlias.json();
  assert.equal(mismatchedInferenceSimilarityAlias.status, 400, JSON.stringify(mismatchedInferenceSimilarityAliasBody));
  assert.match(mismatchedInferenceSimilarityAliasBody.error.reason, /different similarities/);

  const inferredL2Similarity = await fetch(`${baseUrl}/_query`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query: [
      "FROM mmr_text_embedding",
      "| LIMIT 1",
      '| DENSE_VECTOR generated_vector = id WITH {"inference_id":"dense-text-l2"}',
      '| EVAL query_vector = TEXT_EMBEDDING("l2 query", "dense-text-l2")',
      '| EVAL vector_score = SCORE(KNN(generated_vector, query_vector, {"k": 1}))',
      "| KEEP vector_score",
    ].join(" ") }),
  });
  assert.equal(inferredL2Similarity.status, 200, JSON.stringify(await inferredL2Similarity.clone().json()));
  const inferredL2SimilarityResult = await inferredL2Similarity.json();
  assert.equal(inferredL2SimilarityResult.values.length, 1);
  assert.ok(Math.abs(inferredL2SimilarityResult.values[0][0] - 1 / 3) < 1e-6, JSON.stringify(inferredL2SimilarityResult.values));

  const semanticTextIndex = await fetch(`${baseUrl}/semantic_text`, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ mappings: { properties: {
      content: {
        type: "semantic_text",
        inference_id: "dense-text",
        chunking_settings: { strategy: "none" },
      },
    } } }),
  });
  assert.equal(semanticTextIndex.status, 200, JSON.stringify(await semanticTextIndex.clone().json()));
  const semanticTextDocument = await fetch(`${baseUrl}/semantic_text/_doc/one?refresh=true`, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ content: "semantic text stored for indexing" }),
  });
  assert.ok([200, 201].includes(semanticTextDocument.status), JSON.stringify(await semanticTextDocument.clone().json()));
  const ingestEmbeddingRequest = upstreamRequests.find((entry) => entry.url === "/api/v1/embed/text/dense"
    && entry.body.input?.includes("semantic text stored for indexing"));
  assert.ok(ingestEmbeddingRequest);
  assert.equal(ingestEmbeddingRequest.body.usage_context, "ingest");

  const semanticMatch = await fetch(`${baseUrl}/semantic_text/_search`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query: { match: { content: "find semantic text" } } }),
  });
  assert.equal(semanticMatch.status, 200, JSON.stringify(await semanticMatch.clone().json()));
  assert.deepEqual((await semanticMatch.json()).hits.hits.map((hit) => hit._id), ["one"]);
  const semanticTextEsqlMatch = await fetch(`${baseUrl}/_query`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query: 'FROM semantic_text METADATA _id | WHERE MATCH(content, "astronauts in deep space") | KEEP _id' }),
  });
  assert.equal(semanticTextEsqlMatch.status, 200, JSON.stringify(await semanticTextEsqlMatch.clone().json()));
  assert.deepEqual((await semanticTextEsqlMatch.json()).values, [["one"]]);
  const semanticTextEsqlKnn = await fetch(`${baseUrl}/_query`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      query: 'FROM semantic_text METADATA _id | WHERE KNN(content, [0.1, 0.2, 0.3], {"k":1}) | KEEP _id',
      drop_null_columns: false,
    }),
  });
  assert.equal(semanticTextEsqlKnn.status, 200, JSON.stringify(await semanticTextEsqlKnn.clone().json()));
  assert.deepEqual((await semanticTextEsqlKnn.json()).values, [["one"]]);
  const semanticTextEsqlQueryRequest = upstreamRequests.findLast((entry) => entry.url === "/api/v1/embed/text/dense"
    && entry.body.input?.includes("astronauts in deep space"));
  assert.equal(semanticTextEsqlQueryRequest.body.usage_context, "search");
  const semanticPrefilterIndex = await fetch(`${baseUrl}/semantic_prefilter`, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ mappings: { properties: {
      content: { type: "semantic_text", inference_id: "dense-text", chunking_settings: { strategy: "none" } },
      status: { type: "keyword" },
    } } }),
  });
  assert.equal(semanticPrefilterIndex.status, 200, JSON.stringify(await semanticPrefilterIndex.clone().json()));
  for (const [id, status] of [["a", "draft"], ["b", "published"]]) {
    const indexed = await fetch(`${baseUrl}/semantic_prefilter/_doc/${id}?refresh=true`, {
      method: "PUT",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ content: "identically embedded semantic passage", status }),
    });
    assert.ok([200, 201].includes(indexed.status), JSON.stringify(await indexed.clone().json()));
  }
  const semanticPrefilterSearch = await fetch(`${baseUrl}/semantic_prefilter/_search`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      size: 1,
      query: { bool: {
        must: { match: { content: "prefiltered semantic query" } },
        filter: { term: { status: "published" } },
      } },
    }),
  });
  assert.equal(semanticPrefilterSearch.status, 200, JSON.stringify(await semanticPrefilterSearch.clone().json()));
  assert.deepEqual((await semanticPrefilterSearch.json()).hits.hits.map((hit) => hit._id), ["b"]);
  const semanticTextEsqlPrefilter = await fetch(`${baseUrl}/_query`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query: 'FROM semantic_prefilter METADATA _id, _score | WHERE MATCH(content, "unrelated semantic request") | WHERE status == "published" | SORT _score DESC | LIMIT 1 | KEEP _id, _score' }),
  });
  assert.equal(semanticTextEsqlPrefilter.status, 200, JSON.stringify(await semanticTextEsqlPrefilter.clone().json()));
  const semanticTextEsqlPrefilterValues = (await semanticTextEsqlPrefilter.json()).values;
  assert.equal(semanticTextEsqlPrefilterValues[0]?.[0], "b");
  assert.equal(typeof semanticTextEsqlPrefilterValues[0]?.[1], "number");
  assert.ok(semanticTextEsqlPrefilterValues[0]?.[1] > 0);
  const semanticMustNotPrefilterSearch = await fetch(`${baseUrl}/semantic_prefilter/_search`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      size: 1,
      query: { bool: {
        must: { match: { content: "must not prefiltered semantic query" } },
        must_not: { term: { status: "draft" } },
      } },
    }),
  });
  assert.equal(semanticMustNotPrefilterSearch.status, 200, JSON.stringify(await semanticMustNotPrefilterSearch.clone().json()));
  assert.deepEqual((await semanticMustNotPrefilterSearch.json()).hits.hits.map((hit) => hit._id), ["b"]);
  const semanticTextChunks = await fetch(`${baseUrl}/semantic_text/_search`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      _source: false,
      query: { match_all: {} },
      fields: [{ field: "content", format: "chunks" }],
    }),
  });
  assert.equal(semanticTextChunks.status, 200, JSON.stringify(await semanticTextChunks.clone().json()));
  const semanticTextChunksHit = (await semanticTextChunks.json()).hits.hits[0];
  assert.equal(Object.hasOwn(semanticTextChunksHit, "_source"), false);
  assert.deepEqual(semanticTextChunksHit.fields.content, ["semantic text stored for indexing"]);
  const semanticTextOriginalOrderHighlight = await fetch(`${baseUrl}/semantic_text/_search`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      query: { match_all: {} },
      highlight: { fields: { content: { number_of_fragments: 1, highlight_query: { match_all: {} } } } },
    }),
  });
  assert.equal(semanticTextOriginalOrderHighlight.status, 200, JSON.stringify(await semanticTextOriginalOrderHighlight.clone().json()));
  assert.deepEqual((await semanticTextOriginalOrderHighlight.json()).hits.hits[0].highlight.content, ["semantic text stored for indexing"]);
  const semanticTextHighlight = await fetch(`${baseUrl}/semantic_text/_search`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      query: { match: { content: "find semantic text" } },
      highlight: { fields: { content: { number_of_fragments: 1, order: "score" } } },
    }),
  });
  assert.equal(semanticTextHighlight.status, 200, JSON.stringify(await semanticTextHighlight.clone().json()));
  assert.deepEqual((await semanticTextHighlight.json()).hits.hits[0].highlight.content, ["semantic text stored for indexing"]);
  const semanticQueryRequest = upstreamRequests.find((entry) => entry.url === "/api/v1/embed/text/dense"
    && entry.body.input?.includes("find semantic text"));
  assert.equal(semanticQueryRequest.body.usage_context, "search");

  const legacySemanticQuery = await fetch(`${baseUrl}/semantic_text/_search`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query: { semantic: { field: "content", query: "legacy semantic query" } } }),
  });
  assert.equal(legacySemanticQuery.status, 200, JSON.stringify(await legacySemanticQuery.clone().json()));
  assert.deepEqual((await legacySemanticQuery.json()).hits.hits.map((hit) => hit._id), ["one"]);

  const semanticFieldIndex = await fetch(`${baseUrl}/semantic_field`, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ mappings: { properties: {
      content: { type: "semantic", inference_id: "semantic-field-embedding", chunking_settings: { strategy: "none" } },
      title: { type: "text" },
    } } }),
  });
  assert.equal(semanticFieldIndex.status, 200, JSON.stringify(await semanticFieldIndex.clone().json()));
  const semanticFieldDocument = await fetch(`${baseUrl}/semantic_field/_doc/one?refresh=true`, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ content: [
      "semantic field text content",
      { type: "image", value: "data:image/jpeg;base64,AA==" },
    ], title: "semantic field query" }),
  });
  assert.ok([200, 201].includes(semanticFieldDocument.status), JSON.stringify(await semanticFieldDocument.clone().json()));
  const semanticFieldPrefilterIndex = await fetch(`${baseUrl}/semantic_field_prefilter`, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ mappings: { properties: {
      content: { type: "semantic", inference_id: "semantic-field-embedding", chunking_settings: { strategy: "none" } },
      status: { type: "keyword" },
    } } }),
  });
  assert.equal(semanticFieldPrefilterIndex.status, 200, JSON.stringify(await semanticFieldPrefilterIndex.clone().json()));
  for (const [id, status] of [["a", "draft"], ["b", "published"]]) {
    const indexed = await fetch(`${baseUrl}/semantic_field_prefilter/_doc/${id}?refresh=true`, {
      method: "PUT",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ content: "identically embedded multimodal passage", status }),
    });
    assert.ok([200, 201].includes(indexed.status), JSON.stringify(await indexed.clone().json()));
  }
  const semanticFieldPrefilterSearch = await fetch(`${baseUrl}/semantic_field_prefilter/_search`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      size: 1,
      query: { bool: {
        must: { match: { content: "prefiltered multimodal query" } },
        filter: { term: { status: "published" } },
      } },
    }),
  });
  assert.equal(semanticFieldPrefilterSearch.status, 200, JSON.stringify(await semanticFieldPrefilterSearch.clone().json()));
  assert.deepEqual((await semanticFieldPrefilterSearch.json()).hits.hits.map((hit) => hit._id), ["b"]);
  const semanticFieldIngestRequest = upstreamRequests.findLast((entry) => entry.url === "/api/v1/embed/dense"
    && entry.body.input?.some((item) => item.content?.some((content) => content.value === "semantic field text content")));
  assert.deepEqual(semanticFieldIngestRequest.body.input, [
    { content: [{ type: "text", format: "text", value: "semantic field text content" }] },
    { content: [{ type: "image", format: "base64", value: "data:image/jpeg;base64,AA==" }] },
  ]);
  assert.equal(semanticFieldIngestRequest.body.usage_context, "ingest");

  const semanticFieldQuery = await fetch(`${baseUrl}/semantic_field/_search`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      _source: { exclude_vectors: false },
      query: { semantic: { field: "content", query: "find multimodal content" } },
    }),
  });
  assert.equal(semanticFieldQuery.status, 200, JSON.stringify(await semanticFieldQuery.clone().json()));
  const semanticFieldHit = (await semanticFieldQuery.json()).hits.hits[0];
  assert.equal(semanticFieldHit._id, "one");
  assert.equal(semanticFieldHit._source._inference_fields.content.inference.inference_id, "semantic-field-embedding");
  assert.equal(semanticFieldHit._source._inference_fields.content.inference.model_settings.task_type, "embedding");
  assert.equal(semanticFieldHit._source._inference_fields.content.inference.chunks.content.length, 2);
  const semanticFieldSearchRequest = upstreamRequests.findLast((entry) => entry.url === "/api/v1/embed/dense"
    && entry.body.input?.some((item) => item.content?.some((content) => content.value === "find multimodal content")));
  assert.equal(semanticFieldSearchRequest.body.usage_context, "search");

  const semanticFieldMatch = await fetch(`${baseUrl}/semantic_field/_search`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      query: { match: { content: "semantic field match" } },
      highlight: { fields: { content: { number_of_fragments: 2, order: "score" } } },
    }),
  });
  assert.equal(semanticFieldMatch.status, 200, JSON.stringify(await semanticFieldMatch.clone().json()));
  const semanticFieldMatchHit = (await semanticFieldMatch.json()).hits.hits[0];
  assert.equal(semanticFieldMatchHit._id, "one");
  assert.deepEqual(new Set(semanticFieldMatchHit.highlight.content), new Set([
    "semantic field text content",
    "data:image/jpeg;base64,AA==",
  ]));
  const semanticFieldEsqlMatch = await fetch(`${baseUrl}/_query`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query: 'FROM semantic_field | WHERE MATCH(content, "semantic field query")' }),
  });
  assert.equal(semanticFieldEsqlMatch.status, 400, JSON.stringify(await semanticFieldEsqlMatch.clone().json()));
  assert.match(JSON.stringify(await semanticFieldEsqlMatch.json()), /does not support querying semantic field \[content\]/);
  for (const [name, query] of [
    ["QSTR", 'FROM semantic_field | WHERE QSTR("content:semantic")'],
    ["KQL", 'FROM semantic_field | WHERE KQL("content:semantic")'],
  ]) {
    const response = await fetch(`${baseUrl}/_query`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query }),
    });
    assert.equal(response.status, 400, `${name}: ${JSON.stringify(await response.clone().json())}`);
    assert.match(JSON.stringify(await response.json()), /does not support querying semantic field \[content\]/);
  }
  for (const [name, query] of [
    ["QSTR", 'FROM semantic_field METADATA _id | WHERE QSTR("title:semantic") | KEEP _id'],
    ["KQL", 'FROM semantic_field METADATA _id | WHERE KQL("title:semantic") | KEEP _id'],
  ]) {
    const response = await fetch(`${baseUrl}/_query`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query }),
    });
    assert.equal(response.status, 200, `${name}: ${JSON.stringify(await response.clone().json())}`);
    assert.deepEqual((await response.json()).values, [["one"]]);
  }
  const semanticFieldEsqlComputedMatch = await fetch(`${baseUrl}/_query`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query: 'FROM semantic_field | WHERE MATCH(TO_TEXT(content), "semantic field query")' }),
  });
  assert.equal(semanticFieldEsqlComputedMatch.status, 400, JSON.stringify(await semanticFieldEsqlComputedMatch.clone().json()));
  const semanticFieldEmptyIndex = await fetch(`${baseUrl}/semantic_field_empty`, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ mappings: { properties: {
      content: { type: "semantic", inference_id: "semantic-field-embedding", chunking_settings: { strategy: "none" } },
    } } }),
  });
  assert.equal(semanticFieldEmptyIndex.status, 200, JSON.stringify(await semanticFieldEmptyIndex.clone().json()));
  const semanticFieldEmptyEsqlMatch = await fetch(`${baseUrl}/_query`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query: 'FROM semantic_field_empty | WHERE MATCH(content, "semantic field query")' }),
  });
  assert.equal(semanticFieldEmptyEsqlMatch.status, 400, JSON.stringify(await semanticFieldEmptyEsqlMatch.clone().json()));
  for (const [name, query] of [
    ["QSTR", 'FROM semantic_field_empty | WHERE QSTR("semantic field query")'],
    ["KQL", 'FROM semantic_field_empty | WHERE KQL("semantic field query")'],
  ]) {
    const response = await fetch(`${baseUrl}/_query`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query }),
    });
    assert.equal(response.status, 400, `${name}: ${JSON.stringify(await response.clone().json())}`);
    assert.match(JSON.stringify(await response.json()), /does not support querying semantic field \[content\]/);
  }
  const semanticFieldChunks = await fetch(`${baseUrl}/semantic_field/_search`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      _source: false,
      query: { match_all: {} },
      fields: [{ field: "content", format: "chunks" }],
    }),
  });
  assert.equal(semanticFieldChunks.status, 200, JSON.stringify(await semanticFieldChunks.clone().json()));
  const semanticFieldChunksHit = (await semanticFieldChunks.json()).hits.hits[0];
  assert.equal(Object.hasOwn(semanticFieldChunksHit, "_source"), false);
  assert.deepEqual(semanticFieldChunksHit.fields.content, [
    "semantic field text content",
    { type: "image", value: "data:image/jpeg;base64,AA==" },
  ]);

  const semanticFieldImageQuery = await fetch(`${baseUrl}/semantic_field/_search`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      query: {
        knn: {
          field: "content",
          query_vector_builder: {
            embedding: { input: { type: "image", value: "data:image/jpeg;base64,AQ==" } },
          },
          k: 1,
          num_candidates: 1,
        },
      },
      highlight: { fields: { content: { number_of_fragments: 2, order: "score" } } },
    }),
  });
  assert.equal(semanticFieldImageQuery.status, 200, JSON.stringify(await semanticFieldImageQuery.clone().json()));
  const semanticFieldImageHit = (await semanticFieldImageQuery.json()).hits.hits[0];
  assert.equal(semanticFieldImageHit._id, "one");
  assert.deepEqual(new Set(semanticFieldImageHit.highlight.content), new Set([
    "semantic field text content",
    "data:image/jpeg;base64,AA==",
  ]));
  const semanticFieldImageRequest = upstreamRequests.findLast((entry) => entry.url === "/api/v1/embed/dense"
    && entry.body.input?.some((item) => item.content?.some((content) => content.value === "data:image/jpeg;base64,AQ==")));
  assert.equal(semanticFieldImageRequest.body.usage_context, "search");

  const semanticFieldTermQuery = await fetch(`${baseUrl}/semantic_field/_search`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query: { term: { content: "semantic field text content" } } }),
  });
  assert.equal(semanticFieldTermQuery.status, 400);
  const semanticFieldSort = await fetch(`${baseUrl}/semantic_field/_search`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query: { match_all: {} }, sort: [{ content: "asc" }] }),
  });
  assert.equal(semanticFieldSort.status, 400);
  const semanticFieldAggregation = await fetch(`${baseUrl}/semantic_field/_search`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ aggs: { content_values: { terms: { field: "content" } } } }),
  });
  assert.equal(semanticFieldAggregation.status, 400);

  const semanticTextEmbeddingIndex = await fetch(`${baseUrl}/semantic_text_embedding`, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ mappings: { properties: {
      content: {
        type: "semantic_text",
        inference_id: "semantic-field-embedding",
        chunking_settings: { strategy: "none" },
      },
    } } }),
  });
  assert.equal(semanticTextEmbeddingIndex.status, 200, JSON.stringify(await semanticTextEmbeddingIndex.clone().json()));
  const semanticTextEmbeddingDocument = await fetch(`${baseUrl}/semantic_text_embedding/_doc/one?refresh=true`, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ content: "semantic text with an embedding endpoint" }),
  });
  assert.ok([200, 201].includes(semanticTextEmbeddingDocument.status), JSON.stringify(await semanticTextEmbeddingDocument.clone().json()));
  const semanticTextEmbeddingMatch = await fetch(`${baseUrl}/semantic_text_embedding/_search`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query: { match: { content: "semantic text embedding query" } } }),
  });
  assert.equal(semanticTextEmbeddingMatch.status, 200, JSON.stringify(await semanticTextEmbeddingMatch.clone().json()));
  assert.deepEqual((await semanticTextEmbeddingMatch.json()).hits.hits.map((hit) => hit._id), ["one"]);

  const invalidSemanticMapping = await fetch(`${baseUrl}/semantic_field_missing_endpoint`, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ mappings: { properties: { content: { type: "semantic" } } } }),
  });
  assert.equal(invalidSemanticMapping.status, 400);
  const nestedSemanticMapping = await fetch(`${baseUrl}/semantic_field_nested`, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ mappings: { properties: {
      nested: { type: "nested", properties: { content: { type: "semantic", inference_id: "semantic-field-embedding" } } },
    } } }),
  });
  assert.equal(nestedSemanticMapping.status, 400);

  const semanticKnn = await fetch(`${baseUrl}/semantic_text/_search`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      _source: { exclude_vectors: false },
      query: {
        knn: {
          field: "content",
          query_vector_builder: { text_embedding: { model_text: "semantic knn query" } },
          k: 1,
          num_candidates: 1,
        },
      },
    }),
  });
  assert.equal(semanticKnn.status, 200, JSON.stringify(await semanticKnn.clone().json()));
  const semanticKnnHit = (await semanticKnn.json()).hits.hits[0];
  assert.equal(semanticKnnHit._id, "one");
  assert.equal(semanticKnnHit._source.content, "semantic text stored for indexing");
  assert.equal(semanticKnnHit._source._inference_fields.content.inference.inference_id, "dense-text");
  assert.deepEqual(semanticKnnHit._source._inference_fields.content.inference.chunks.content[0], {
    start_offset: 0,
    end_offset: "semantic text stored for indexing".length,
    embeddings: [0.1, 0.2, 0.3],
  });
  const unsupportedTopLevelSemanticKnn = await fetch(`${baseUrl}/semantic_text/_search`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      knn: { field: "content", query_vector: [0.1, 0.2, 0.3], k: 1, num_candidates: 1 },
    }),
  });
  assert.equal(unsupportedTopLevelSemanticKnn.status, 400, JSON.stringify(await unsupportedTopLevelSemanticKnn.clone().json()));
  assert.match((await unsupportedTopLevelSemanticKnn.json()).error.reason, /top-level \[knn\].*does not support \[semantic_text\]/u);
  const semanticKnnRetriever = await fetch(`${baseUrl}/semantic_text/_search`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      _source: { exclude_vectors: false },
      retriever: {
        knn: {
          field: "content",
          query_vector_builder: { text_embedding: { model_text: "semantic retriever knn query" } },
          k: 1,
          num_candidates: 1,
        },
      },
    }),
  });
  assert.equal(semanticKnnRetriever.status, 400, JSON.stringify(await semanticKnnRetriever.clone().json()));
  assert.match((await semanticKnnRetriever.json()).error.reason, /does not support \[semantic_text\]/u);
  const semanticDiversify = await fetch(`${baseUrl}/semantic_text/_search`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      retriever: {
        diversify: {
          retriever: { standard: { query: { match_all: {} } } },
          type: "mmr",
          field: "content",
          query_vector_builder: { text_embedding: { model_text: "semantic diversify query" } },
          lambda: 0.5,
          rank_window_size: 1,
          size: 1,
        },
      },
      size: 1,
    }),
  });
  assert.equal(semanticDiversify.status, 200, JSON.stringify(await semanticDiversify.clone().json()));
  assert.deepEqual((await semanticDiversify.json()).hits.hits.map((hit) => hit._id), ["one"]);
  const semanticDiversifyRequest = upstreamRequests.find((entry) => entry.url === "/api/v1/embed/text/dense"
    && entry.body.input?.includes("semantic diversify query"));
  assert.equal(semanticDiversifyRequest.body.usage_context, "search");

  const semanticGet = await fetch(`${baseUrl}/semantic_text/_doc/one?_source_exclude_vectors=false`);
  assert.equal(semanticGet.status, 200, JSON.stringify(await semanticGet.clone().json()));
  assert.equal((await semanticGet.json())._source._inference_fields.content.inference.inference_id, "dense-text");
  const semanticGetWithoutSource = await fetch(`${baseUrl}/semantic_text/_doc/one?_source=false`);
  assert.equal(semanticGetWithoutSource.status, 200);
  assert.equal(Object.hasOwn(await semanticGetWithoutSource.json(), "_source"), false);
  const semanticSourceGet = await fetch(`${baseUrl}/semantic_text/_source/one?_source_exclude_vectors=false`);
  assert.equal(semanticSourceGet.status, 200, JSON.stringify(await semanticSourceGet.clone().json()));
  assert.equal((await semanticSourceGet.json())._inference_fields.content.inference.inference_id, "dense-text");
  const semanticMget = await fetch(`${baseUrl}/_mget`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ docs: [{ _index: "semantic_text", _id: "one", _source: { exclude_vectors: false } }] }),
  });
  assert.equal(semanticMget.status, 200, JSON.stringify(await semanticMget.clone().json()));
  assert.equal((await semanticMget.json()).docs[0]._source._inference_fields.content.inference.inference_id, "dense-text");
  const semanticMgetWithoutSource = await fetch(`${baseUrl}/_mget`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ docs: [{ _index: "semantic_text", _id: "one", _source: false }] }),
  });
  assert.equal(semanticMgetWithoutSource.status, 200);
  assert.equal(Object.hasOwn((await semanticMgetWithoutSource.json()).docs[0], "_source"), false);

  const semanticCopyIndex = await fetch(`${baseUrl}/semantic_text_copy`, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ mappings: { properties: {
      content: { type: "semantic_text", inference_id: "dense-text", chunking_settings: { strategy: "none" } },
    } } }),
  });
  assert.equal(semanticCopyIndex.status, 200);
  const embeddingRequestCountBeforeReindex = upstreamRequests.filter((entry) => entry.url === "/api/v1/embed/text/dense").length;
  const semanticReindex = await fetch(`${baseUrl}/_reindex`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      source: { index: "semantic_text", _source: { exclude_vectors: false } },
      dest: { index: "semantic_text_copy" },
    }),
  });
  assert.equal(semanticReindex.status, 200, JSON.stringify(await semanticReindex.clone().json()));
  assert.equal((await semanticReindex.json()).created, 1);
  assert.equal(upstreamRequests.filter((entry) => entry.url === "/api/v1/embed/text/dense").length, embeddingRequestCountBeforeReindex);
  const semanticCopyHit = await fetch(`${baseUrl}/semantic_text_copy/_search`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ _source: { exclude_vectors: false }, query: { match_all: {} } }),
  });
  assert.equal(semanticCopyHit.status, 200, JSON.stringify(await semanticCopyHit.clone().json()));
  assert.equal((await semanticCopyHit.json()).hits.hits[0]._source._inference_fields.content.inference.inference_id, "dense-text");
  const semanticMismatchIndex = await fetch(`${baseUrl}/semantic_text_mismatch`, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ mappings: { properties: {
      content: { type: "semantic_text", inference_id: "dense-text-other", chunking_settings: { strategy: "none" } },
    } } }),
  });
  assert.equal(semanticMismatchIndex.status, 200);
  const semanticMismatchReindex = await fetch(`${baseUrl}/_reindex`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      source: { index: "semantic_text", _source: { exclude_vectors: false } },
      dest: { index: "semantic_text_mismatch" },
    }),
  });
  assert.equal(semanticMismatchReindex.status, 200, JSON.stringify(await semanticMismatchReindex.clone().json()));
  const semanticMismatchResult = await semanticMismatchReindex.json();
  assert.equal(semanticMismatchResult.created, 0);
  assert.match(semanticMismatchResult.failures[0].cause.reason, /inference endpoint \[dense-text\].*\[dense-text-other\]/);

  const invalidEmbeddingExpression = await fetch(`${baseUrl}/_query`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query: 'FROM mmr_text_embedding | EVAL query_embedding = TEXT_EMBEDDING(id, "dense-text")' }),
  });
  assert.equal(invalidEmbeddingExpression.status, 400);
  assert.match((await invalidEmbeddingExpression.json()).error.reason, /TEXT_EMBEDDING text must be constant/);

  const createdEmbedding = await createEndpoint("embedding", "dense-multimodal", {
    model_id: "dense-multimodal-model", dimensions: 3,
  });
  assert.equal(createdEmbedding.status, 200);
  const embeddingResponse = await fetch(`${baseUrl}/_inference/embedding/dense-multimodal`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      input: {
        content: [
          { type: "text", value: "caption" },
          { type: "image", format: "url", value: "https://example.com/image.png" },
        ],
      },
    }),
  });
  assert.equal(embeddingResponse.status, 200);
  assert.deepEqual(await embeddingResponse.json(), { embeddings: [{ embedding: [0.1, 0.2, 0.3] }] });
  const denseMultimodalRequest = upstreamRequests.findLast((entry) => entry.url === "/api/v1/embed/dense");
  assert.deepEqual(denseMultimodalRequest.body, {
    model: "dense-multimodal-model",
    input: [{ content: [
      { type: "text", format: "text", value: "caption" },
      { type: "image", format: "url", value: "https://example.com/image.png" },
    ] }],
    dimensions: 3,
  });

  const embeddingInputs = [
    ["text", "a text query"],
    ["image", "data:image/jpeg;base64,SGVsbG8="],
    ["audio", "data:audio/mpeg;base64,SGVsbG8="],
    ["video", "data:video/mp4;base64,SGVsbG8="],
    ["pdf", "data:application/pdf;base64,JVBERi0x"],
  ];
  for (const [type, input] of embeddingInputs) {
    const esqlEmbedding = await fetch(`${baseUrl}/_query`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query: `ROW vector = EMBEDDING(${JSON.stringify(input)}, "dense-multimodal", {"type": "${type}", "timeout": "2s"})` }),
    });
    assert.equal(esqlEmbedding.status, 200, JSON.stringify(await esqlEmbedding.clone().json()));
    assert.deepEqual((await esqlEmbedding.json()).values, [[[0.1, 0.2, 0.3]]]);
    const request = upstreamRequests.findLast((entry) => entry.url === "/api/v1/embed/dense"
      && entry.body.input?.[0]?.content?.[0]?.value === input);
    assert.deepEqual(request.body.input, [{ content: [{
      type,
      format: type === "text" ? "text" : "base64",
      value: input,
    }] }]);
    assert.equal(request.body.usage_context, undefined);
    assert.equal(request.headers["x-elastic-product-use-case"], "unspecified");
  }

  const embeddingRequestsBeforeCacheCheck = upstreamRequests.filter((entry) => entry.url === "/api/v1/embed/dense").length;
  const cachedEmbedding = await fetch(`${baseUrl}/_query`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query: 'ROW first = EMBEDDING(CONCAT("same ", "input"), "dense-multimodal"), second = EMBEDDING("same input", "dense-multimodal")' }),
  });
  assert.equal(cachedEmbedding.status, 200, JSON.stringify(await cachedEmbedding.clone().json()));
  assert.deepEqual((await cachedEmbedding.json()).values, [[[0.1, 0.2, 0.3], [0.1, 0.2, 0.3]]]);
  assert.equal(upstreamRequests.filter((entry) => entry.url === "/api/v1/embed/dense").length, embeddingRequestsBeforeCacheCheck + 1);

  const dynamicEmbedding = await fetch(`${baseUrl}/_query`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query: 'ROW input = "dynamic" | EVAL vector = EMBEDDING(input, "dense-multimodal")' }),
  });
  assert.equal(dynamicEmbedding.status, 400);
  assert.match((await dynamicEmbedding.json()).error.reason, /EMBEDDING value must be constant/);

  const unsupportedEmbeddingType = await fetch(`${baseUrl}/_query`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query: 'ROW vector = EMBEDDING("input", "dense-multimodal", {"type": "html"})' }),
  });
  assert.equal(unsupportedEmbeddingType.status, 400);
  assert.match((await unsupportedEmbeddingType.json()).error.reason, /Unsupported type \[html\]/);

  const wrongEmbeddingTask = await fetch(`${baseUrl}/_query`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query: 'ROW vector = EMBEDDING("input", "dense-text")' }),
  });
  assert.equal(wrongEmbeddingTask.status, 400);
  assert.match((await wrongEmbeddingTask.json()).error.reason, /EMBEDDING requires an inference endpoint.*\[embedding\] task/);

  const createdSparse = await createEndpoint("sparse_embedding", "sparse", {
    model_id: "sparse-model", max_input_tokens: 1, max_batch_size: 16,
  });
  assert.equal(createdSparse.status, 200);
  const sparseUpdated = await fetch(`${baseUrl}/_inference/sparse_embedding/sparse/_update`, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ service_settings: { max_batch_size: 32 } }),
  });
  assert.equal(sparseUpdated.status, 200);
  assert.equal((await sparseUpdated.json()).service_settings.max_batch_size, 32);
  const sparseResponse = await fetch(`${baseUrl}/_inference/sparse_embedding/sparse`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ input: "abcdef", input_type: "ingest" }),
  });
  assert.equal(sparseResponse.status, 200);
  assert.deepEqual(await sparseResponse.json(), {
    sparse_embedding: [{ is_truncated: true, embedding: { abc: 0.75 } }],
  });
  const sparseRequest = upstreamRequests.find((entry) => entry.url === "/api/v1/embed/text/sparse");
  assert.deepEqual(sparseRequest.body, { model: "sparse-model", input: ["abc"], usage_context: "ingest" });
  assert.equal(sparseRequest.headers["x-elastic-product-use-case"], "internal_ingest");

  const createdRerank = await createEndpoint("rerank", "rerank", { model_id: "rerank-model" });
  assert.equal(createdRerank.status, 200);
  const rerankResponse = await fetch(`${baseUrl}/_inference/rerank/rerank`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      query: "a useful query",
      input: ["first document", "second document"],
      top_n: 1,
      return_documents: true,
    }),
  });
  assert.equal(rerankResponse.status, 200);
  assert.deepEqual(await rerankResponse.json(), {
    rerank: [{ index: 1, relevance_score: 0.97, text: "second document" }],
  });
  const rerankRequest = upstreamRequests.find((entry) => entry.url === "/api/v1/rerank");
  assert.deepEqual(rerankRequest.body, {
    model: "rerank-model",
    query: { type: "text", format: "text", value: "a useful query" },
    documents: [
      { type: "text", format: "text", value: "first document" },
      { type: "text", format: "text", value: "second document" },
    ],
    top_n: 1,
    return_documents: true,
  });

  const limitedEndpoint = await createEndpoint("decision", "limited", { model_id: "rate-limited" });
  assert.equal(limitedEndpoint.status, 200);
  const limitedResponse = await fetch(`${baseUrl}/_inference/decision/limited`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ input: "A question", task_settings: { questions } }),
  });
  assert.equal(limitedResponse.status, 429);
  assert.match((await limitedResponse.json()).error.reason, /request limit reached/);

  const validationEndpoint = await createEndpoint("completion", "validation-error", { model_id: "validation-error" });
  assert.equal(validationEndpoint.status, 200);
  const validationResponse = await fetch(`${baseUrl}/_inference/completion/validation-error`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ input: "Invalid input" }),
  });
  assert.equal(validationResponse.status, 422);
  const validationReason = "Received an input validation error response for request from inference entity id [validation-error] status [422]. Error message: [input contains an unsupported value]";
  assert.deepEqual(await validationResponse.json(), {
    error: {
      root_cause: [{ type: "status_exception", reason: validationReason }],
      type: "status_exception",
      reason: validationReason,
    },
    status: 422,
  });
});
