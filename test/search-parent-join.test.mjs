import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine } from "../dist/core/engine.js";
import { shardForDocument } from "../dist/core/routing.js";

function expectBadRequest(action, message) {
  assert.throws(action, (error) => {
    assert.equal(error.statusCode, 400);
    if (message) assert.match(error.message, message);
    return true;
  });
}

async function expectBadRequestAsync(action, message) {
  await assert.rejects(action, (error) => {
    assert.equal(error.statusCode, 400);
    if (message) assert.match(error.message, message);
    return true;
  });
}

test("parent-child joins enforce mapping and routing rules and evaluate Elasticsearch 9.6 queries", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-parent-join-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "parent-join-test", undefined, join(dataPath, "config"));
    await engine.createIndex("questions", {
      settings: { number_of_shards: 2, number_of_replicas: 0 },
      mappings: {
        properties: {
          relation: { type: "join", relations: { question: ["answer", "comment"], answer: "vote" } },
          body: { type: "text" },
          status: { type: "keyword" },
          topic: { type: "keyword" },
        },
      },
    });

    await engine.indexDocument("questions", "q1", { relation: "question", body: "question published", topic: "published" });
    await engine.indexDocument("questions", "q2", { relation: "question", body: "question draft", topic: "draft" });
    await engine.indexDocument("questions", "a1", { relation: { name: "answer", parent: "q1" }, body: "approved answer", status: "approved" }, { routing: "q1" });
    await engine.indexDocument("questions", "a2", { relation: { name: "answer", parent: "q1" }, body: "another answer", status: "review" }, { routing: "q1" });
    await engine.indexDocument("questions", "a3", { relation: { name: "answer", parent: "q2" }, body: "draft answer", status: "approved" }, { routing: "q2" });
    await engine.indexDocument("questions", "c1", { relation: { name: "comment", parent: "q1" }, body: "reader comment" }, { routing: "q1" });
    await engine.indexDocument("questions", "v1", { relation: { name: "vote", parent: "a1" }, status: "positive" }, { routing: "q1" });

    const ids = (query) => engine.search("questions", { query, size: 20 }).hits.hits.map(({ _id }) => _id).sort();
    assert.deepEqual(ids({ has_child: { type: "answer", query: { match_all: {} }, min_children: 2 } }), ["q1"]);
    assert.deepEqual(ids({ has_child: { type: "answer", query: { match_all: {} }, min_children: 1, max_children: 1 } }), ["q2"]);
    assert.deepEqual(ids({ has_child: { type: "answer", query: { term: { status: "approved" } }, score_mode: "sum" } }), ["q1", "q2"]);
    const noChildScore = engine.search("questions", {
      query: { has_child: { type: "answer", query: { match_all: {} } } },
      size: 5,
    });
    assert.equal(noChildScore.hits.hits.find(({ _id }) => _id === "q1")._score, 0);

    assert.deepEqual(ids({ has_parent: { parent_type: "question", query: { term: { topic: "published" } } } }), ["a1", "a2", "c1"]);
    assert.deepEqual(ids({ has_parent: { parent_type: "answer", query: { term: { status: "approved" } } } }), ["v1"]);
    const noParentScore = engine.search("questions", {
      query: { has_parent: { parent_type: "question", query: { term: { topic: "published" } } } },
      size: 5,
    });
    const parentScore = engine.search("questions", {
      query: { has_parent: { parent_type: "question", score: true, query: { term: { topic: "published" } } } },
      size: 5,
    });
    assert.equal(noParentScore.hits.hits.find(({ _id }) => _id === "a1")._score, 1);
    assert.ok(parentScore.hits.hits.find(({ _id }) => _id === "a1")._score > 0);
    assert.deepEqual(ids({ parent_id: { type: "answer", id: "q1" } }), ["a1", "a2"]);
    assert.deepEqual(ids({ has_child: { type: "vote", query: { match_all: {} } } }), ["a1"]);

    await expectBadRequestAsync(() => engine.indexDocument("questions", "a4", { relation: { name: "answer", parent: "q1" } }), /routing/u);
    await expectBadRequestAsync(() => engine.indexDocument("questions", "a5", { relation: { name: "answer" } }, { routing: "q1" }), /parent/u);
    await expectBadRequestAsync(() => engine.indexDocument("questions", "a6", { relation: "missing" }));
    expectBadRequest(() => engine.search("questions", {
      query: { has_child: { type: "missing", query: { match_all: {} } } },
    }), /as a child/u);
    assert.deepEqual(ids({ has_child: { type: "missing", query: { match_all: {} }, ignore_unmapped: true } }), []);

    await engine.putMapping("questions", {
      properties: { relation: { type: "join", relations: { question: ["answer", "comment", "reaction"] } } },
    });
    await expectBadRequestAsync(() => engine.putMapping("questions", {
      properties: { relation: { type: "join", relations: { question: "reaction" } } },
    }), /cannot remove child/u);
    await expectBadRequestAsync(() => engine.createIndex("invalid-join", {
      mappings: { properties: { relation: { type: "join" } } },
    }), /relations/u);
    await expectBadRequestAsync(() => engine.createIndex("duplicate-join", {
      mappings: { properties: { first: { type: "join", relations: { parent: "child" } }, second: { type: "join", relations: { parent: "child" } } } },
    }), /Only one \[parent-join\]/u);
    await expectBadRequestAsync(() => engine.createIndex("nested-join", {
      mappings: { properties: { nested: { properties: { relation: { type: "join", relations: { parent: "child" } } } } } },
    }), /inside an object/u);
    await expectBadRequestAsync(() => engine.createIndex("partitioned-join", {
      settings: { number_of_shards: 4, routing_partition_size: 2 },
      mappings: { properties: { relation: { type: "join", relations: { parent: "child" } } } },
    }), /partitioned index/u);

    await engine.createIndex("plain", { mappings: { properties: { body: { type: "text" } } } });
    await engine.indexDocument("plain", "plain-1", { body: "text" });
    const plainResults = engine.search("plain", {
      query: { has_parent: { parent_type: "question", query: { match_all: {} }, ignore_unmapped: true } },
      size: 5,
    });
    assert.equal(plainResults.hits.total.value, 0);
    expectBadRequest(() => engine.search("plain", {
      query: { has_child: { type: "child", ignore_unmapped: true } },
    }), /requires a \[query\]/u);

    await engine.createIndex("routed-relations", {
      settings: { number_of_shards: 2, number_of_replicas: 0 },
      mappings: {
        properties: {
          relation: { type: "join", relations: { parent: "child" } },
          topic: { type: "keyword" },
          status: { type: "keyword" },
        },
      },
    });
    const routedMetadata = engine.getIndex("routed-relations");
    const firstRoute = "route-a";
    const firstShard = shardForDocument(routedMetadata, "duplicate-parent", firstRoute);
    let secondRoute;
    for (let index = 0; index < 20; index += 1) {
      const candidate = `route-${index}`;
      if (shardForDocument(routedMetadata, "duplicate-parent", candidate) !== firstShard) {
        secondRoute = candidate;
        break;
      }
    }
    assert.ok(secondRoute);
    await engine.indexDocument("routed-relations", "duplicate-parent", { relation: "parent", topic: "A" }, { routing: firstRoute });
    await engine.indexDocument("routed-relations", "duplicate-parent", { relation: "parent", topic: "B" }, { routing: secondRoute });
    await engine.indexDocument("routed-relations", "child-a", { relation: { name: "child", parent: "duplicate-parent" }, status: "only-a" }, { routing: firstRoute });
    await engine.indexDocument("routed-relations", "child-b", { relation: { name: "child", parent: "duplicate-parent" }, status: "only-b" }, { routing: secondRoute });
    assert.deepEqual(
      engine.documentsMatchingQuery("routed-relations", { has_child: { type: "child", query: { term: { status: "only-b" } } } })
        .map(({ _source }) => _source.topic),
      ["B"],
    );
  } finally {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});
