import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine } from "../dist/core/engine.js";
import { resolveDateMathIndexExpression } from "../dist/core/index-date-math.js";

function expectStatus(action, statusCode) {
  assert.throws(action, (error) => {
    assert.equal(error.statusCode, statusCode);
    return true;
  });
}

test("date math index expressions resolve rounding, custom formats, time zones, and escapes", () => {
  const now = Date.UTC(2025, 2, 30, 23, 30);
  assert.equal(resolveDateMathIndexExpression("<events-{now/d}>", now), "events-2025.03.30");
  assert.equal(
    resolveDateMathIndexExpression("<events-{now-1d/d{yyyy.MM.dd|Europe/Berlin}}>", now),
    "events-2025.03.30",
  );
  assert.equal(resolveDateMathIndexExpression("<.mar\\{v\\}el-{now/d}>", now), ".mar{v}el-2025.03.30");
  assert.equal(resolveDateMathIndexExpression("<events-2025.03.30>", now), "events-2025.03.30");
});

test("shared index resolution applies ordered exclusions and wildcard state options", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-index-expressions-"));
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "index-expression-resolution-test", undefined, join(dataPath, "config"));
    for (const name of ["product-a", "product-b", "product-closed", "product-hidden"]) {
      await engine.createIndex(name, {
        settings: {
          number_of_replicas: 0,
          ...(name === "product-hidden" ? { "index.hidden": true } : {}),
        },
      });
      await engine.indexDocument(name, "document", { name });
    }
    await engine.closeIndex("product-closed");
    await engine.updateAliases([{
      action: "add",
      indices: ["product-a", "product-closed"],
      aliases: ["product-catalog"],
    }]);

    const dateMathName = resolveDateMathIndexExpression("<daily-product-{now/d}>");
    await engine.createIndex(dateMathName, { settings: { number_of_replicas: 0 } });
    assert.deepEqual(engine.listIndices("<daily-product-{now/d}>").map(({ name }) => name), [dateMathName]);

    assert.deepEqual(engine.listIndices("product*").map(({ name }) => name), ["product-a", "product-b"]);
    assert.deepEqual(engine.listIndices("product*,-product-a").map(({ name }) => name), ["product-b"]);
    assert.deepEqual(engine.listIndices("product*,-product-a,product-a").map(({ name }) => name), ["product-a", "product-b"]);
    assert.deepEqual(engine.listIndices("product*", { expandClosed: true }).map(({ name }) => name), [
      "product-a", "product-b", "product-closed",
    ]);
    assert.deepEqual(engine.listIndices("product*", { expandHidden: true }).map(({ name }) => name), [
      "product-a", "product-b", "product-hidden",
    ]);
    assert.deepEqual(engine.listIndices("product-catalog").map(({ name }) => name), ["product-a", "product-closed"]);

    assert.deepEqual(engine.search("product*,-product-a", { size: 10 }).hits.hits.map(({ _index }) => _index), ["product-b"]);
    assert.deepEqual(engine.listIndices("missing-*").map(({ name }) => name), []);
    assert.deepEqual(engine.listIndices("missing-index", { ignoreUnavailable: true }).map(({ name }) => name), []);
    expectStatus(() => engine.listIndices("missing-*", { allowNoIndices: false }), 404);
    expectStatus(() => engine.listIndices("missing-index"), 404);
  } finally {
    if (engine) await engine.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});
