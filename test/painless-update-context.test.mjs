import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine } from "../dist/core/engine.js";
import { executePainlessUpdateScript } from "../dist/core/painless.js";

test("Painless update context accepts 9.6 operations and rejects invalid assignments", () => {
  for (const op of ["index", "delete", "noop"]) {
    const execution = executePainlessUpdateScript(`ctx.op = '${op}';`, {
      document: {},
      index: "events",
      id: "1",
      version: 1,
    });
    assert.equal(execution.op, op);
  }

  const legacyDocument = { unchanged: true };
  assert.throws(() => executePainlessUpdateScript(
    "ctx.op = 'none'; ctx._source.changed = true;",
    { document: legacyDocument, index: "events", id: "1", version: 1 },
  ), (error) => {
    assert.equal(error.statusCode, 400);
    assert.equal(error.message, "'none' is not allowed, use 'noop' instead");
    return true;
  });
  assert.deepEqual(legacyDocument, { unchanged: true });

  assert.throws(() => executePainlessUpdateScript(
    "ctx.op = 'unsupported';",
    { document: {}, index: "events", id: "1", version: 1 },
  ), (error) => {
    assert.equal(error.statusCode, 400);
    assert.equal(error.message, "op must be one of [delete, index, noop], not [unsupported]");
    return true;
  });
});

test("update scripts apply source changes, noops, and deletes", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-painless-update-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "painless-update-test", undefined, join(dataPath, "config"));
    await engine.createIndex("events", { settings: { number_of_replicas: 0 } });
    await engine.indexDocument("events", "1", { count: 1 });

    const updated = await engine.updateDocumentWithScript("events", "1", "ctx._source.count += params.increment;", { increment: 2 });
    assert.equal(updated.result, "updated");
    assert.equal(engine.getDocument("events", "1")._source.count, 3);

    const noop = await engine.updateDocumentWithScript("events", "1", "ctx.op = 'noop'; ctx._source.count = 99;");
    assert.equal(noop.result, "noop");
    assert.equal(engine.getDocument("events", "1")._source.count, 3);

    await assert.rejects(
      engine.updateDocumentWithScript("events", "1", "ctx.op = 'none';"),
      (error) => error.statusCode === 400 && error.message === "'none' is not allowed, use 'noop' instead",
    );

    const deleted = await engine.updateDocumentWithScript("events", "1", "ctx.op = 'delete';");
    assert.equal(deleted.result, "deleted");
  } finally {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});
