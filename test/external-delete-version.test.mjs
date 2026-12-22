import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { ElasticsearchEngine } from "../dist/core/engine.js";
import { decodeCcrShardChangesResponse, encodeCcrShardChangesResponsePayload } from "../dist/core/ccr-transport.js";
import { decodeEventLogCheckpoint } from "../dist/core/storage.js";
import { listenElasticsearchServer } from "../dist/index.js";

const external = (version, versionType = "external") => ({ version, versionType });
const versionConflict = (error) => error.statusCode === 409 && error.type === "version_conflict_engine_exception";

test("deleted external versions survive a flush and restart", async () => {
  const path = await mkdtemp(join(tmpdir(), "elastic-delete-version-"));
  let engine = await ElasticsearchEngine.open(path);
  try {
    await engine.createIndex("items");
    await engine.indexDocument("items", "a", { value: 1 }, external(1));
    const deleted = await engine.deleteDocument("items", "a", undefined, external(3));
    assert.equal(deleted.result, "deleted");
    assert.equal(deleted._version, 3);
    await assert.rejects(engine.indexDocument("items", "a", { value: 2 }, external(2)), versionConflict);
    await assert.rejects(engine.deleteDocument("items", "a", undefined, external(2)), versionConflict);

    await engine.flush("items");
    await engine.close();
    engine = await ElasticsearchEngine.open(path);
    await assert.rejects(engine.indexDocument("items", "a", { value: 2 }, external(2)), versionConflict);
    await assert.rejects(engine.indexDocument("items", "a", { value: 3 }, external(3)), versionConflict);
    const recreated = await engine.indexDocument("items", "a", { value: 3 }, external(3, "external_gte"));
    assert.equal(recreated.result, "created");
    assert.equal(recreated._version, 3);
    assert.equal((await engine.deleteDocument("items", "a"))._version, 4);
    assert.equal((await engine.indexDocument("items", "a", { value: 5 }))._version, 5);
  } finally {
    await engine.close();
    await rm(path, { recursive: true, force: true });
  }
});

test("a versioned delete of a missing document protects against older writes", async () => {
  const path = await mkdtemp(join(tmpdir(), "elastic-missing-delete-version-"));
  const engine = await ElasticsearchEngine.open(path);
  try {
    await engine.createIndex("items");
    const deleted = await engine.deleteDocument("items", "missing", undefined, external(7));
    assert.equal(deleted.result, "not_found");
    assert.equal(deleted._version, 7);
    await assert.rejects(engine.indexDocument("items", "missing", { value: 6 }, external(6)), versionConflict);
    assert.equal((await engine.indexDocument("items", "missing", { value: 8 }, external(8)))._version, 8);
  } finally {
    await engine.close();
    await rm(path, { recursive: true, force: true });
  }
});

test("external deletes create missing indices and require data stream backing indices", async () => {
  const path = await mkdtemp(join(tmpdir(), "elastic-delete-auto-create-"));
  const engine = await ElasticsearchEngine.open(path);
  try {
    const deleted = await engine.deleteDocument("items", "missing", undefined, external(7));
    assert.equal(deleted.result, "not_found");
    assert.equal(deleted._version, 7);
    await assert.rejects(engine.indexDocument("items", "missing", { value: 6 }, external(6)), versionConflict);
    await assert.rejects(engine.deleteDocument("unknown", "missing"), { statusCode: 404, type: "index_not_found_exception" });

    await engine.putIndexTemplate("stream-template", {
      index_patterns: ["events-*"], data_stream: {},
      template: { mappings: { properties: { "@timestamp": { type: "date" } } } },
    });
    await assert.rejects(engine.deleteDocument("events-test", "a", undefined, external(7)), { statusCode: 400 });
    const created = await engine.indexDocument("events-test", "a", { "@timestamp": "2026-12-21T00:00:00Z" }, { opType: "create" });
    await assert.rejects(engine.deleteDocument("events-test", "a"), { statusCode: 400 });
    assert.equal((await engine.deleteDocument(created._index, "a")).result, "deleted");
  } finally {
    await engine.close();
    await rm(path, { recursive: true, force: true });
  }
});

test("unversioned deletes of missing documents advance the retained version", async () => {
  const path = await mkdtemp(join(tmpdir(), "elastic-unversioned-delete-"));
  let engine = await ElasticsearchEngine.open(path);
  try {
    await engine.createIndex("items");
    const first = await engine.deleteDocument("items", "missing");
    const second = await engine.deleteDocument("items", "missing");
    assert.equal(first.result, "not_found");
    assert.equal(first._version, 1);
    assert.equal(second.result, "not_found");
    assert.equal(second._version, 2);
    assert.equal(second._seq_no, first._seq_no + 1);
    await engine.flush("items");
    await engine.close();
    engine = await ElasticsearchEngine.open(path);
    assert.equal((await engine.indexDocument("items", "missing", { value: 3 }))._version, 3);
  } finally {
    await engine.close();
    await rm(path, { recursive: true, force: true });
  }
});

test("external version zero survives storage and checkpoint recovery", async () => {
  const path = await mkdtemp(join(tmpdir(), "elastic-zero-version-"));
  let engine = await ElasticsearchEngine.open(path);
  try {
    await engine.createIndex("items");
    assert.equal((await engine.indexDocument("items", "zero", { value: 0 }, external(0)))._version, 0);
    await assert.rejects(engine.indexDocument("items", "zero", { value: 0 }, external(0)), versionConflict);
    assert.equal((await engine.deleteDocument("items", "missing", undefined, external(0)))._version, 0);
    await engine.flush("items");
    await engine.compactEventLog();
    await engine.close();
    engine = await ElasticsearchEngine.open(path);
    assert.equal(engine.getDocument("items", "zero")._version, 0);
    await assert.rejects(engine.indexDocument("items", "missing", { value: 0 }, external(0)), versionConflict);
    assert.equal((await engine.indexDocument("items", "zero", { value: 1 }))._version, 1);
    assert.equal((await engine.indexDocument("items", "missing", { value: 0 }, external(0, "external_gte")))._version, 0);
  } finally {
    await engine.close();
    await rm(path, { recursive: true, force: true });
  }
});

test("write version options follow Elasticsearch validation", async () => {
  const path = await mkdtemp(join(tmpdir(), "elastic-version-validation-"));
  const engine = await ElasticsearchEngine.open(path);
  const invalidVersion = (error) => error.statusCode === 400 && error.type === "action_request_validation_exception";
  try {
    await engine.createIndex("items");
    const created = await engine.indexDocument("items", "a", { value: 1 }, { versionType: "internal" });
    await assert.rejects(engine.indexDocument("items", "a", { value: 2 }, { version: 1 }), invalidVersion);
    await assert.rejects(engine.deleteDocument("items", "a", undefined, { version: 1, versionType: "internal" }), invalidVersion);
    await assert.rejects(engine.indexDocument("items", "a", { value: 2 }, { versionType: "external" }), invalidVersion);
    await assert.rejects(engine.indexDocument("items", "a", { value: 2 }, { version: 1, versionType: "force" }), { statusCode: 400, type: "illegal_argument_exception" });
    await assert.rejects(engine.updateDocument("items", "a", { value: 2 }, undefined, external(2)), invalidVersion);
    const updated = await engine.updateDocument("items", "a", { value: 2 }, undefined, {
      ifSeqNo: created._seq_no, ifPrimaryTerm: created._primary_term,
    });
    assert.equal(updated._version, 2);
  } finally {
    await engine.close();
    await rm(path, { recursive: true, force: true });
  }
});

test("deleted versions expire according to index.gc_deletes", async (t) => {
  const path = await mkdtemp(join(tmpdir(), "elastic-delete-expiry-"));
  const engine = await ElasticsearchEngine.open(path);
  let now = Date.now();
  t.mock.method(Date, "now", () => now);
  try {
    await engine.createIndex("items", { settings: { "index.gc_deletes": "5s" } });
    await engine.indexDocument("items", "a", { value: 1 }, external(1));
    await engine.deleteDocument("items", "a", undefined, external(3));
    now += 4_999;
    await assert.rejects(engine.indexDocument("items", "a", { value: 2 }, external(2)), versionConflict);
    now += 1;
    assert.equal((await engine.indexDocument("items", "a", { value: 2 }, external(2)))._version, 2);
  } finally {
    await engine.close();
    await rm(path, { recursive: true, force: true });
  }
});

test("shard recovery preserves deleted versions and changes made during transfer", async () => {
  const path = await mkdtemp(join(tmpdir(), "elastic-delete-recovery-"));
  let engine = await ElasticsearchEngine.open(path);
  try {
    await engine.createIndex("items", { settings: { "index.number_of_shards": 1 } });
    await engine.indexDocument("items", "a", { value: 1 }, external(1));
    await engine.deleteDocument("items", "a", undefined, external(3));
    await engine.indexDocument("items", "b", { value: 2 }, external(2));
    await engine.indexDocument("items", "zero", { value: 0 }, external(0));
    const descriptor = await engine.beginShardRecovery("items", 0, "source", "target", true);
    await engine.beginShardRecoveryTarget(descriptor);
    for (let offset = 0; offset < descriptor.totalBytes;) {
      const page = engine.getShardRecoveryPage(descriptor.recoveryId, offset, 31);
      await engine.appendShardRecoveryPage(descriptor.recoveryId, offset, page.chunkBase64);
      offset = page.nextOffset;
    }
    await engine.deleteDocument("items", "b", undefined, external(5));
    await engine.indexDocument("items", "c", { value: 6 }, external(6));
    const recovered = await engine.completeShardRecovery(descriptor.recoveryId);
    assert.equal(recovered.translogOperations, 2);
    assert.equal(engine.getDocument("items", "zero")._version, 0);
    await assert.rejects(engine.indexDocument("items", "a", { value: 2 }, external(2)), versionConflict);
    await assert.rejects(engine.indexDocument("items", "b", { value: 4 }, external(4)), versionConflict);
    await engine.close();
    engine = await ElasticsearchEngine.open(path);
    await assert.rejects(engine.indexDocument("items", "a", { value: 2 }, external(2)), versionConflict);
    await assert.rejects(engine.indexDocument("items", "b", { value: 4 }, external(4)), versionConflict);
  } finally {
    await engine.close();
    await rm(path, { recursive: true, force: true });
  }
});

test("compacted checkpoints preserve deleted versions on restart and installation", async () => {
  const paths = await Promise.all([0, 1].map(() => mkdtemp(join(tmpdir(), "elastic-delete-checkpoint-"))));
  const open = (path) => ElasticsearchEngine.open(path, "delete-checkpoint", undefined, join(path, "config"));
  let leader = await open(paths[0]);
  let follower = await open(paths[1]);
  try {
    await leader.createIndex("items");
    await leader.indexDocument("items", "a", { value: 1 }, external(1));
    await leader.deleteDocument("items", "a", undefined, external(3));
    await leader.indexDocument("items", "zero", { value: 0 }, external(0));
    await leader.deleteDocument("items", "missing", undefined, external(0));
    assert.equal(await leader.compactEventLog(), true);
    const position = leader.eventLogCheckpointPosition;
    const chunks = [];
    let offset = 0;
    while (true) {
      const chunk = await leader.readEventLogCheckpointChunk(position, offset, 100_000);
      assert.ok(chunk);
      chunks.push(chunk.bytes);
      offset += chunk.bytes.length;
      if (offset === chunk.total) break;
    }
    await follower.installEventLogCheckpoint(decodeEventLogCheckpoint(Buffer.concat(chunks)));
    await assert.rejects(follower.indexDocument("items", "a", { value: 2 }, external(2)), versionConflict);
    assert.equal(follower.getDocument("items", "zero")._version, 0);
    await assert.rejects(follower.indexDocument("items", "missing", { value: 0 }, external(0)), versionConflict);
    await leader.close();
    await follower.close();
    leader = await open(paths[0]);
    follower = await open(paths[1]);
    await assert.rejects(leader.indexDocument("items", "a", { value: 2 }, external(2)), versionConflict);
    await assert.rejects(follower.indexDocument("items", "a", { value: 2 }, external(2)), versionConflict);
    assert.equal(follower.getDocument("items", "zero")._version, 0);
  } finally {
    await leader.close();
    await follower.close();
    for (const path of paths) await rm(path, { recursive: true, force: true });
  }
});

test("CCR carries the deleted version to the follower", async () => {
  const paths = await Promise.all([0, 1].map(() => mkdtemp(join(tmpdir(), "elastic-delete-ccr-"))));
  const engines = await Promise.all(paths.map(path => ElasticsearchEngine.open(path)));
  const [leader, follower] = engines;
  try {
    await leader.createIndex("items");
    await follower.createIndex("items");
    await leader.indexDocument("items", "a", { value: 1 }, external(1));
    await leader.deleteDocument("items", "a", undefined, external(3));
    await leader.indexDocument("items", "zero", { value: 0 }, external(0));
    await leader.deleteDocument("items", "missing", undefined, external(0));
    const indexUuid = leader.getIndex("items").uuid;
    const changes = leader.getCcrShardChanges({
      indexName: "items", indexUuid, shardId: 0, historyUuid: `${indexUuid}-0`,
      fromSeqNo: 0, maxOperationCount: 10,
    });
    assert.equal(changes.operations[1].type, "delete");
    assert.equal(changes.operations[1].version, 3);
    const packet = {
      status: 1, variableHeaderLength: 0, message: encodeCcrShardChangesResponsePayload(changes),
    };
    const decoded = decodeCcrShardChangesResponse(packet);
    assert.deepEqual(decoded, changes);
    assert.equal((await follower.applyCcrShardChanges("items", 0, decoded)).applied, 4);
    assert.equal(follower.getDocument("items", "zero")._version, 0);
    await assert.rejects(follower.indexDocument("items", "missing", { value: 0 }, external(0)), versionConflict);
    await assert.rejects(follower.indexDocument("items", "a", { value: 2 }, external(2)), versionConflict);
  } finally {
    for (const engine of engines) await engine.close();
    for (const path of paths) await rm(path, { recursive: true, force: true });
  }
});

test("HTTP versioned missing deletes return 404 and reject stale writes", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elastic-http-delete-version-"));
  const server = await listenElasticsearchServer({
    dataPath, host: "127.0.0.1", port: 0, transportHost: "127.0.0.1", transportPort: 0,
    securityEnabled: false, httpTls: false, transportTls: false,
  });
  try {
    const base = `http://127.0.0.1:${server.address().port}`;
    assert.equal((await fetch(`${base}/items`, { method: "PUT" })).status, 200);
    const response = await fetch(`${base}/items/_doc/a?version=7&version_type=external`, { method: "DELETE" });
    assert.equal(response.status, 404);
    assert.equal((await response.json()).result, "not_found");
    const stale = await fetch(`${base}/items/_doc/a?version=6&version_type=external`, {
      method: "PUT", headers: { "content-type": "application/json" }, body: JSON.stringify({ value: 6 }),
    });
    assert.equal(stale.status, 409);
    assert.equal((await stale.json()).error.type, "version_conflict_engine_exception");
  } finally {
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(dataPath, { recursive: true, force: true });
  }
});
