import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine } from "../dist/core/engine.js";

test("nested and parent-child queries return paged Elasticsearch-style inner hits", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-inner-hits-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "inner-hits-test", undefined, join(dataPath, "config"));
    await engine.createIndex("catalog", {
      settings: { number_of_shards: 1, number_of_replicas: 0 },
      mappings: {
        properties: {
          title: { type: "keyword" },
          comments: {
            type: "nested",
            properties: {
              author: { type: "keyword" },
              text: { type: "text" },
              rank: { type: "integer" },
              votes: {
                type: "nested",
                properties: { voter: { type: "keyword" }, value: { type: "integer" } },
              },
            },
          },
        },
      },
    });
    await engine.indexDocument("catalog", "book-1", {
      title: "First",
      comments: [
        { author: "kimchy", text: "red fox", rank: 1, votes: [{ voter: "nik", value: 1 }] },
        { author: "nik", text: "red fox red", rank: 2, votes: [{ voter: "kimchy", value: 2 }, { voter: "nik", value: 3 }] },
      ],
    });
    await engine.indexDocument("catalog", "book-2", {
      title: "Second",
      comments: [{ author: "kimchy", text: "blue bird", rank: 3, votes: [] }],
    });

    const nested = engine.search("catalog", {
      query: {
        bool: {
          must: [
            { term: { title: "First" } },
            {
              nested: {
                path: "comments",
                score_mode: "none",
                query: { match: { "comments.text": "red fox" } },
                inner_hits: {
                  size: 1,
                  sort: { "comments.rank": "desc" },
                  _source: { includes: ["author", "text"] },
                  fields: ["comments.rank"],
                  highlight: { fields: { "comments.text": {} } },
                  version: true,
                  seq_no_primary_term: true,
                },
              },
            },
          ],
        },
      },
      size: 10,
    });
    assert.equal(nested.hits.total.value, 1);
    const book = nested.hits.hits[0];
    assert.equal(book._score, 1);
    assert.equal(book.inner_hits.comments.hits.total.value, 2);
    assert.equal(book.inner_hits.comments.hits.hits.length, 1);
    const comment = book.inner_hits.comments.hits.hits[0];
    assert.equal(comment._id, "book-1");
    assert.deepEqual(comment._nested, { field: "comments", offset: 1 });
    assert.deepEqual(comment._source, { author: "nik", text: "red fox red" });
    assert.deepEqual(comment.fields["comments.rank"], [2]);
    assert.deepEqual(comment.sort, [2]);
    assert.equal(comment._version, 1);
    assert.equal(comment._seq_no, 0);
    assert.equal(comment._primary_term, 1);
    assert.match(comment.highlight["comments.text"][0], /<em>red<\/em>/u);
    assert.throws(() => engine.search("catalog", {
      query: {
        nested: {
          path: "comments",
          query: { term: { "comments.author": "nik" } },
          inner_hits: { from: 100, size: 1 },
        },
      },
    }), (error) => error.statusCode === 400 && /from \+ size/u.test(error.message));
    assert.throws(() => engine.search("catalog", {
      query: {
        bool: {
          should: [
            { nested: { path: "comments", query: { term: { "comments.author": "nik" } }, inner_hits: { name: "same" } } },
            { nested: { path: "comments", query: { term: { "comments.author": "kimchy" } }, inner_hits: { name: "same" } } },
          ],
        },
      },
    }), (error) => error.statusCode === 400 && /defined more than once/u.test(error.message));

    const deepNested = engine.search("catalog", {
      query: {
        nested: {
          path: "comments.votes",
          query: { term: { "comments.votes.voter": "nik" } },
          inner_hits: { _source: false },
        },
      },
      size: 10,
    });
    const voteHit = deepNested.hits.hits[0].inner_hits["comments.votes"].hits.hits[0];
    assert.deepEqual(voteHit._nested, {
      field: "comments",
      offset: 0,
      _nested: { field: "votes", offset: 0 },
    });
    assert.equal(Object.hasOwn(voteHit, "_source"), false);

    await engine.createIndex("questions", {
      settings: { number_of_shards: 1, number_of_replicas: 0 },
      mappings: {
        properties: {
          relation: { type: "join", relations: { question: "answer" } },
          body: { type: "text" },
          status: { type: "keyword" },
          rank: { type: "integer" },
        },
      },
    });
    await engine.indexDocument("questions", "q1", { relation: "question", body: "parent body" });
    await engine.indexDocument("questions", "a1", { relation: { name: "answer", parent: "q1" }, body: "first answer", status: "approved", rank: 1 }, { routing: "q1" });
    await engine.indexDocument("questions", "a2", { relation: { name: "answer", parent: "q1" }, body: "second answer", status: "approved", rank: 2 }, { routing: "q1" });

    const hasChild = engine.search("questions", {
      query: {
        bool: {
          filter: [{ term: { relation: "question" } }],
          must: [{ has_child: {
            type: "answer",
            score_mode: "sum",
            query: { term: { status: "approved" } },
            inner_hits: { size: 1, sort: { rank: "desc" }, version: true, seq_no_primary_term: true },
          } }],
        },
      },
      size: 10,
    });
    const question = hasChild.hits.hits[0];
    assert.equal(question._id, "q1");
    assert.equal(question.inner_hits.answer.hits.total.value, 2);
    const answer = question.inner_hits.answer.hits.hits[0];
    assert.equal(answer._id, "a2");
    assert.equal(answer._routing, "q1");
    assert.deepEqual(answer.sort, [2]);
    assert.equal(answer._version, 1);
    assert.equal(answer._seq_no, 2);
    assert.equal(answer._primary_term, 1);

    const hasParent = engine.search("questions", {
      query: {
        has_parent: {
          parent_type: "question",
          query: { match: { body: "parent" } },
          inner_hits: { name: "matched_parent", _source: ["body"] },
        },
      },
      size: 10,
    });
    const child = hasParent.hits.hits.find(({ _id }) => _id === "a1");
    assert.ok(child);
    assert.deepEqual(child.inner_hits.matched_parent.hits.total, { value: 1, relation: "eq" });
    assert.equal(child.inner_hits.matched_parent.hits.hits[0]._id, "q1");
    assert.deepEqual(child.inner_hits.matched_parent.hits.hits[0]._source, { body: "parent body" });
  } finally {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});
