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
      response.end(JSON.stringify({ data: body.input.map(() => [0.1, 0.2, 0.3]) }));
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
    headers: { "content-type": "application/json" },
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
    body: JSON.stringify({ template: { id: "support-reply", version: 2, variables: { customer: "Ada" } } }),
  });
  assert.equal(templateResponse.status, 200);
  await templateResponse.json();
  const templateRequest = upstreamRequests.find((entry) => entry.url === "/api/v1/chat" && entry.body.template?.id === "support-reply");
  assert.deepEqual(templateRequest.body.template, { id: "support-reply", version: 2, variables: { customer: "Ada" } });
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
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ messages: [{ role: "user", content: "Stream hello" }] }),
  });
  assert.equal(chatStreamResponse.status, 200);
  assert.match(await chatStreamResponse.text(), /"chat_completion":\{"id":"chatcmpl-stream"/);
  const chatStreamRequest = upstreamRequests.find((entry) => entry.url === "/api/v1/chat" && entry.body.stream === true && entry.body.messages?.[0]?.content === "Stream hello");
  assert.equal(chatStreamRequest.body.model, "configured-chat-model");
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
  const denseMultimodalRequest = upstreamRequests.find((entry) => entry.url === "/api/v1/embed/dense");
  assert.deepEqual(denseMultimodalRequest.body, {
    model: "dense-multimodal-model",
    input: [{ content: [
      { type: "text", format: "text", value: "caption" },
      { type: "image", format: "url", value: "https://example.com/image.png" },
    ] }],
    dimensions: 3,
  });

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
});
