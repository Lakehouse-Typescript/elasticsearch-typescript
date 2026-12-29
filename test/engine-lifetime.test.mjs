import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, readFile, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { Worker } from "node:worker_threads";
import { ElasticsearchEngine, createElasticsearchServer, listenElasticsearchServer } from "../dist/index.js";

async function directory(t) {
  const base = await mkdtemp(join(tmpdir(), "es-owner-"));
  t.after(() => rm(base, { recursive: true, force: true }));
  return join(base, "data");
}

test("one writer owns the directory across paths, servers and workers", async (t) => {
  const path = await directory(t);
  const engine = await ElasticsearchEngine.open(path);
  try {
    await engine.createIndex("items");
    const alias = join(path, "..", "alias");
    await symlink(path, alias, "junction");
    await assert.rejects(ElasticsearchEngine.open(alias), /already in use/);
    await assert.rejects(createElasticsearchServer({ dataPath: path, securityEnabled: false }), /already in use/);
    const worker = new Worker(`
      const { parentPort, workerData } = require("node:worker_threads");
      import(workerData.module).then(async ({ ElasticsearchEngine }) => {
        const other = await ElasticsearchEngine.open(workerData.path);
        await other.close();
        parentPort.postMessage("opened");
      }).catch(e => parentPort.postMessage(e.message));
    `, { eval: true, workerData: { path, module: new URL("../dist/index.js", import.meta.url).href } });
    try {
      const [message] = await once(worker, "message");
      assert.match(message, /already in use/);
    } finally { await worker.terminate(); }
    await engine.indexDocument("items", "one", { n: 1 });
  } finally { await engine.close(); }
  const next = await ElasticsearchEngine.open(path);
  try {
    assert.throws(() => engine.search("items", {}), /closed/);
    await assert.rejects(engine.indexDocument("items", "stale", { n: 3 }), /closed/);
    assert.equal(next.getDocument("items", "one")._source.n, 1);
    assert.equal((await next.indexDocument("items", "two", { n: 2 }))._seq_no, 1);
  } finally { await next.close(); }
});

test("close drains an admitted batch while refusing new work", async (t) => {
  const path = await directory(t);
  const engine = await ElasticsearchEngine.open(path);
  await engine.createIndex("items");
  const entered = Promise.withResolvers();
  const gate = Promise.withResolvers();
  const batch = engine.withShardWriteBatch(async () => {
    entered.resolve();
    await gate.promise;
    await engine.indexDocument("items", "a", { n: 1 });
  });
  await entered.promise;
  const done = engine.close();
  try {
    assert.equal(done, engine.close());
    assert.equal(done, engine[Symbol.asyncDispose]());
    await assert.rejects(engine.indexDocument("items", "b", {}), /closed/);
    await assert.rejects(ElasticsearchEngine.open(path), /already in use/);
  } finally { gate.resolve(); await Promise.all([batch, done]); }
  const next = await ElasticsearchEngine.open(path);
  try { assert.equal(next.getDocument("items", "a")._source.n, 1); }
  finally { await next.close(); }
});

test("failed replay releases ownership without rewriting the commit state", async (t) => {
  const path = await directory(t);
  const engine = await ElasticsearchEngine.open(path);
  await engine.createIndex("items");
  await engine.close();
  const file = join(path, "translog", "events.jsonl.commit.json");
  const original = await readFile(file);
  await writeFile(file, "{}");
  await assert.rejects(ElasticsearchEngine.open(path), /Invalid event log commit state/);
  assert.equal(await readFile(file, "utf8"), "{}");
  await writeFile(file, original);
  await (await ElasticsearchEngine.open(path)).close();
});

test("a terminated process releases its directory", { timeout: 30000 }, async (t) => {
  const path = await directory(t);
  const child = spawn(process.execPath, ["--input-type=module", "-e", `
    import { ElasticsearchEngine } from ${JSON.stringify(new URL("../dist/index.js", import.meta.url).href)};
    const engine = await ElasticsearchEngine.open(process.argv[1]);
    await engine.createIndex("items");
    await engine.indexDocument("items", "a", { n: 1 });
    process.send("ready");
    setInterval(() => {}, 1000);
  `, path], { stdio: ["ignore", "ignore", "inherit", "ipc"] });
  const exit = once(child, "exit");
  try {
    await Promise.race([once(child, "message"), exit.then(() => { throw new Error("owner exited before opening"); })]);
    await assert.rejects(ElasticsearchEngine.open(path), /already in use/);
  } finally { child.kill("SIGKILL"); await exit; }
  const next = await ElasticsearchEngine.open(path);
  try { assert.equal(next.getDocument("items", "a")._source.n, 1); }
  finally { await next.close(); }
});

test("HTTP listen failure releases the directory before reporting the error", async t => {
  const path = await directory(t);
  const options = { dataPath: path, host: "127.0.0.1", port: 0, transportPort: 0, securityEnabled: false };
  await assert.rejects(listenElasticsearchServer({ ...options, port: 65536 }), { code: "ERR_SOCKET_BAD_PORT" });
  const server = await listenElasticsearchServer(options);
  try {
    await assert.rejects(ElasticsearchEngine.open(path), /already in use/);
  } finally {
    await new Promise((resolve, reject) => server.close(error => error ? reject(error) : resolve()));
  }
  await (await ElasticsearchEngine.open(path)).close();
});
