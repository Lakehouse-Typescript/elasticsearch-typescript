import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine } from "../dist/core/engine.js";
import { listenElasticsearchServer } from "../dist/index.js";

async function closeServer(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

async function withEngine(name, run) {
  const dataPath = await mkdtemp(join(tmpdir(), `elasticsearch-ts-${name}-`));
  let engine;
  let server;
  try {
    engine = await ElasticsearchEngine.open(dataPath, `${name}-test`, undefined, join(dataPath, "config"));
    const restartAsServer = async () => {
      await engine.close();
      engine = undefined;
      server = await listenElasticsearchServer({
        dataPath,
        clusterName: `${name}-test`,
        host: "127.0.0.1",
        port: 0,
        transportHost: "127.0.0.1",
        transportPort: 0,
        securityEnabled: false,
        httpTls: false,
        transportTls: false,
      });
      return server;
    };
    await run(engine, { restartAsServer });
  } finally {
    if (server) await closeServer(server);
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
}

test("nested and reverse_nested aggregations retain hierarchical scope and distinct parent counts", async () => {
  await withEngine("nested-aggregations", async (engine, { restartAsServer }) => {
    await engine.createIndex("catalog", {
      settings: { number_of_shards: 2, number_of_replicas: 0 },
      mappings: {
        properties: {
          tags: { type: "keyword" },
          comments: {
            type: "nested",
            properties: {
              author: { type: "keyword" },
              votes: {
                type: "nested",
                properties: { voter: { type: "keyword" } },
              },
            },
          },
        },
      },
    });
    await engine.indexDocument("catalog", "book-1", {
      tags: ["shared", "only-one"],
      comments: [
        { author: "user03", votes: [{ voter: "x" }, { voter: "x" }] },
        { author: "user06", votes: [{ voter: "x" }] },
      ],
    });
    await engine.indexDocument("catalog", "book-2", {
      tags: ["shared"],
      comments: [{ author: "user03", votes: [] }],
    });

    const result = engine.search("catalog", {
      size: 0,
      aggs: {
        comments: {
          nested: { path: "comments" },
          aggs: {
            authors: {
              terms: { field: "comments.author", size: 10 },
              aggs: {
                books: {
                  reverse_nested: {},
                  aggs: { tags: { terms: { field: "tags", size: 10 } } },
                },
              },
            },
          },
        },
        votes: {
          nested: { path: "comments.votes" },
          aggs: {
            voters: {
              terms: { field: "comments.votes.voter", size: 10 },
              aggs: {
                examples: { top_hits: { size: 1, _source: ["voter"] } },
                comments: {
                  reverse_nested: { path: "comments" },
                },
              },
            },
          },
        },
        unmapped: {
          nested: { path: "not_nested" },
        },
      },
    });
    const aggregations = result.aggregations;
    assert.equal(aggregations.comments.doc_count, 3);
    const authors = Object.fromEntries(aggregations.comments.authors.buckets.map((bucket) => [bucket.key, bucket]));
    assert.equal(authors.user03.doc_count, 2);
    assert.equal(authors.user03.books.doc_count, 2);
    assert.deepEqual(
      Object.fromEntries(authors.user03.books.tags.buckets.map((bucket) => [bucket.key, bucket.doc_count])),
      { shared: 2, "only-one": 1 },
    );
    assert.equal(aggregations.votes.doc_count, 3);
    const x = aggregations.votes.voters.buckets.find(({ key }) => key === "x");
    assert.equal(x.doc_count, 3);
    assert.equal(x.comments.doc_count, 2);
    const example = x.examples.hits.hits[0];
    assert.equal(example._id, "book-1");
    assert.deepEqual(example._nested, {
      field: "comments",
      offset: 0,
      _nested: { field: "votes", offset: 0 },
    });
    assert.deepEqual(example._source, { voter: "x" });
    assert.equal(aggregations.unmapped.doc_count, 0);
    assert.throws(() => engine.search("catalog", {
      size: 0,
      aggs: { invalid: { reverse_nested: {} } },
    }), (error) => error.statusCode === 400 && /inside a \[nested\]/u.test(error.message));
    await engine.createIndex("nested-under-object", {
      settings: { number_of_shards: 1, number_of_replicas: 0 },
      mappings: {
        properties: {
          section: {
            properties: {
              votes: { type: "nested", properties: { voter: { type: "keyword" } } },
            },
          },
        },
      },
    });
    await engine.indexDocument("nested-under-object", "one", { section: { votes: [{ voter: "x" }] } });
    assert.throws(() => engine.search("nested-under-object", {
      size: 0,
      aggs: {
        votes: {
          nested: { path: "section.votes" },
          aggs: { invalid: { reverse_nested: { path: "section" } } },
        },
      },
    }), (error) => error.statusCode === 400 && /not a nested ancestor/u.test(error.message));

    const server = await restartAsServer();
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    const response = await fetch(`http://127.0.0.1:${address.port}/catalog/_search`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        size: 0,
        aggs: {
          comments: {
            nested: { path: "comments" },
            aggs: {
              authors: {
                terms: { field: "comments.author", size: 10 },
                aggs: { books: { reverse_nested: {} } },
              },
            },
          },
          votes: {
            nested: { path: "comments.votes" },
            aggs: {
              voters: {
                terms: { field: "comments.votes.voter", size: 10 },
                aggs: { comments: { reverse_nested: { path: "comments" } } },
              },
            },
          },
        },
      }),
    });
    const responseBody = await response.json();
    assert.equal(response.status, 200, JSON.stringify(responseBody));
    assert.equal(responseBody.aggregations.comments.doc_count, 3);
    const distributedAuthors = Object.fromEntries(responseBody.aggregations.comments.authors.buckets.map((bucket) => [bucket.key, bucket]));
    assert.equal(distributedAuthors.user03.books.doc_count, 2);
    const distributedX = responseBody.aggregations.votes.voters.buckets.find(({ key }) => key === "x");
    assert.equal(distributedX.doc_count, 3);
    assert.equal(distributedX.comments.doc_count, 2);
  });
});

test("children aggregations join parents to routed child documents and reduce bucket counts", async () => {
  await withEngine("children-aggregations", async (engine, { restartAsServer }) => {
    await engine.createIndex("questions", {
      settings: { number_of_shards: 2, number_of_replicas: 0 },
      mappings: {
        properties: {
          relation: { type: "join", relations: { question: "answer" } },
          tags: { type: "keyword" },
          owner: { type: "keyword" },
          status: { type: "keyword" },
        },
      },
    });
    await engine.indexDocument("questions", "q1", { relation: "question", tags: ["shared", "tech"] });
    await engine.indexDocument("questions", "q2", { relation: "question", tags: ["shared"] });
    await engine.indexDocument("questions", "a1", { relation: { name: "answer", parent: "q1" }, owner: "user03", status: "approved" }, { routing: "q1" });
    await engine.indexDocument("questions", "a2", { relation: { name: "answer", parent: "q1" }, owner: "user06", status: "pending" }, { routing: "q1" });
    await engine.indexDocument("questions", "a3", { relation: { name: "answer", parent: "q2" }, owner: "user03", status: "approved" }, { routing: "q2" });

    const result = engine.search("questions", {
      query: { term: { relation: "question" } },
      size: 0,
      aggs: {
        tags: {
          terms: { field: "tags", size: 10 },
          aggs: {
            answers: {
              children: { type: "answer" },
              aggs: { statuses: { terms: { field: "status", size: 10 } } },
            },
          },
        },
      },
    });
    const tags = Object.fromEntries(result.aggregations.tags.buckets.map((bucket) => [bucket.key, bucket]));
    assert.equal(tags.tech.doc_count, 1);
    assert.equal(tags.tech.answers.doc_count, 2);
    assert.deepEqual(
      Object.fromEntries(tags.tech.answers.statuses.buckets.map((bucket) => [bucket.key, bucket.doc_count])),
      { approved: 1, pending: 1 },
    );
    assert.equal(tags.shared.doc_count, 2);
    assert.equal(tags.shared.answers.doc_count, 3);
    assert.throws(() => engine.search("questions", {
      size: 0,
      aggs: { invalid: { children: {} } },
    }), (error) => error.statusCode === 400 && /requires a \[type\]/u.test(error.message));

    const server = await restartAsServer();
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    const response = await fetch(`http://127.0.0.1:${address.port}/questions/_search`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        query: { term: { relation: "question" } },
        size: 0,
        aggs: {
          tags: {
            terms: { field: "tags", size: 10 },
            aggs: { answers: { children: { type: "answer" }, aggs: { statuses: { terms: { field: "status", size: 10 } } } } },
          },
        },
      }),
    });
    const responseBody = await response.json();
    assert.equal(response.status, 200, JSON.stringify(responseBody));
    const distributedTags = Object.fromEntries(responseBody.aggregations.tags.buckets.map((bucket) => [bucket.key, bucket]));
    assert.equal(distributedTags.shared.answers.doc_count, 3);
    assert.deepEqual(
      Object.fromEntries(distributedTags.shared.answers.statuses.buckets.map((bucket) => [bucket.key, bucket.doc_count])),
      { approved: 2, pending: 1 },
    );
  });
});
