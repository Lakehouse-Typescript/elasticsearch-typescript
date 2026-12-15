import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { analyzedTokens } from "../dist/core/analysis.js";
import { listenElasticsearchServer } from "../dist/index.js";

async function close(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

async function jsonRequest(baseUrl, path, { method = "GET", body } = {}) {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: body === undefined ? {} : { "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  const text = await response.text();
  return { status: response.status, body: text ? JSON.parse(text) : undefined };
}

test("shingle analyzers retain unigram positions and emit configured ngrams", () => {
  const tokens = analyzedTokens("quick brown fox", "trigram", [], {
    analysis: {
      analyzer: { trigram: { type: "custom", tokenizer: "standard", filter: ["lowercase", "shingle"] } },
      filter: { shingle: { type: "shingle", min_shingle_size: 2, max_shingle_size: 3 } },
    },
  });
  assert.deepEqual(tokens.map(({ token, position, start_offset, end_offset, type }) => ({ token, position, start_offset, end_offset, type })), [
    { token: "quick", position: 0, start_offset: 0, end_offset: 5, type: "<ALPHANUM>" },
    { token: "quick brown", position: 0, start_offset: 0, end_offset: 11, type: "SHINGLE" },
    { token: "quick brown fox", position: 0, start_offset: 0, end_offset: 15, type: "SHINGLE" },
    { token: "brown", position: 1, start_offset: 6, end_offset: 11, type: "<ALPHANUM>" },
    { token: "brown fox", position: 1, start_offset: 6, end_offset: 15, type: "SHINGLE" },
    { token: "fox", position: 2, start_offset: 12, end_offset: 15, type: "<ALPHANUM>" },
  ]);
});

test("phrase suggester ranks full-phrase corrections with language-model scoring", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-phrase-suggester-"));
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
  try {
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    const baseUrl = `http://127.0.0.1:${address.port}`;
    const created = await jsonRequest(baseUrl, "/phrase-suggestions", {
      method: "PUT",
      body: {
        settings: {
          analysis: {
            analyzer: { trigram: { type: "custom", tokenizer: "standard", filter: ["lowercase", "shingle"] } },
            filter: { shingle: { type: "shingle", min_shingle_size: 2, max_shingle_size: 3 } },
          },
        },
        mappings: { properties: { title: { type: "text", analyzer: "trigram" } } },
      },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));

    for (const [id, title] of [
      ["1", "noble warriors"],
      ["2", "nobel prize"],
      ["3", "nobel prize"],
    ]) {
      const indexed = await jsonRequest(baseUrl, `/phrase-suggestions/_doc/${id}?refresh=true`, {
        method: "PUT",
        body: { title },
      });
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    const request = {
      suggest: {
        text: "noble prize",
        corrected: {
          phrase: {
            field: "title",
            direct_generator: [{ field: "title", suggest_mode: "always", min_word_length: 1, max_term_freq: 1 }],
            highlight: { pre_tag: "<em>", post_tag: "</em>" },
          },
        },
      },
    };
    const response = await jsonRequest(baseUrl, "/phrase-suggestions/_search", { method: "POST", body: request });
    assert.equal(response.status, 200, JSON.stringify(response.body));
    assert.deepEqual(response.body.suggest.corrected[0], {
      text: "noble prize",
      offset: 0,
      length: 11,
      options: [{ text: "nobel prize", score: response.body.suggest.corrected[0].options[0].score, highlighted: "<em>nobel</em> prize" }],
    });
    assert.ok(response.body.suggest.corrected[0].options[0].score > 0);

    const laplace = await jsonRequest(baseUrl, "/phrase-suggestions/_search", {
      method: "POST",
      body: {
        suggest: {
          text: "noble prize",
          corrected: {
            phrase: {
              ...request.suggest.corrected.phrase,
              smoothing: { laplace: { alpha: 0.7 } },
              confidence: 0,
            },
          },
        },
      },
    });
    assert.equal(laplace.status, 200, JSON.stringify(laplace.body));
    assert.ok(laplace.body.suggest.corrected[0].options.some(({ text }) => text === "nobel prize"));

    const interpolated = await jsonRequest(baseUrl, "/phrase-suggestions/_search", {
      method: "POST",
      body: {
        suggest: {
          text: "noble prize",
          corrected: {
            phrase: {
              ...request.suggest.corrected.phrase,
              smoothing: { linear_interpolation: { trigram_lambda: 0.5, bigram_lambda: 0.3, unigram_lambda: 0.2 } },
              confidence: 0,
            },
          },
        },
      },
    });
    assert.equal(interpolated.status, 200, JSON.stringify(interpolated.body));
    assert.ok(interpolated.body.suggest.corrected[0].options.some(({ text }) => text === "nobel prize"));

    const collated = await jsonRequest(baseUrl, "/phrase-suggestions/_search", {
      method: "POST",
      body: {
        suggest: {
          text: "noble prize",
          corrected: {
            phrase: {
              ...request.suggest.corrected.phrase,
              confidence: 0,
              collate: {
                query: { source: { match: { title: "{{suggestion}}" } } },
                prune: true,
              },
            },
          },
        },
      },
    });
    assert.equal(collated.status, 200, JSON.stringify(collated.body));
    assert.ok(collated.body.suggest.corrected[0].options.some(({ text, collate_match }) => text === "nobel prize" && collate_match === true));

    const pruned = await jsonRequest(baseUrl, "/phrase-suggestions/_search", {
      method: "POST",
      body: {
        suggest: {
          text: "noble prize",
          corrected: {
            phrase: {
              ...request.suggest.corrected.phrase,
              confidence: 0,
              collate: { query: { source: { match: { title: "never-matches" } } } },
            },
          },
        },
      },
    });
    assert.equal(pruned.status, 200, JSON.stringify(pruned.body));
    assert.deepEqual(pruned.body.suggest.corrected[0].options, []);

    const invalidSmoothing = await jsonRequest(baseUrl, "/phrase-suggestions/_search", {
      method: "POST",
      body: {
        suggest: {
          text: "noble prize",
          corrected: {
            phrase: {
              ...request.suggest.corrected.phrase,
              smoothing: { linear_interpolation: { trigram_lambda: 0.5, bigram_lambda: 0.3, unigram_lambda: 0.1 } },
            },
          },
        },
      },
    });
    assert.equal(invalidSmoothing.status, 400);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("phrase suggester controls ngram-only analyzers with force_unigrams", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-phrase-unigrams-"));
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
  try {
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    const baseUrl = "http://127.0.0.1:" + address.port;
    const created = await jsonRequest(baseUrl, "/ngram-only-phrases", {
      method: "PUT",
      body: {
        settings: {
          analysis: {
            analyzer: { ngrams_only: { type: "custom", tokenizer: "standard", filter: ["lowercase", "shingle"] } },
            filter: { shingle: { type: "shingle", min_shingle_size: 2, max_shingle_size: 2, output_unigrams: false } },
          },
        },
        mappings: { properties: { title: { type: "text", analyzer: "ngrams_only" } } },
      },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));

    const indexed = await jsonRequest(baseUrl, "/ngram-only-phrases/_doc/1?refresh=true", {
      method: "PUT",
      body: { title: "quick brown" },
    });
    assert.equal(indexed.status, 201, JSON.stringify(indexed.body));

    const request = (forceUnigrams) => jsonRequest(baseUrl, "/ngram-only-phrases/_search", {
      method: "POST",
      body: {
        suggest: {
          text: "quik brown",
          corrected: {
            phrase: {
              field: "title",
              force_unigrams: forceUnigrams,
              confidence: 0,
              direct_generator: [{ field: "title", suggest_mode: "always", min_word_length: 1 }],
            },
          },
        },
      },
    });

    const required = await request(true);
    assert.equal(required.status, 400);
    assert.match(JSON.stringify(required.body), /unigram is required/u);

    const permitted = await request(false);
    assert.equal(permitted.status, 200, JSON.stringify(permitted.body));
    assert.ok(permitted.body.suggest.corrected[0].options.some(({ text }) => text === "quick brown"));

    const invalid = await jsonRequest(baseUrl, "/ngram-only-phrases/_search", {
      method: "POST",
      body: {
        suggest: {
          text: "quik brown",
          corrected: { phrase: { field: "title", force_unigrams: "false" } },
        },
      },
    });
    assert.equal(invalid.status, 400);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
