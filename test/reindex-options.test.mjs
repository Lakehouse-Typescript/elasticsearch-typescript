import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";
import { createElasticsearchTestServer } from "../dist/testing/index.js";

function client(url) {
  return async (method, path, body, contentType = "application/json") => {
    const response = await fetch(`${url}${path}`, {
      method,
      signal: AbortSignal.timeout(20_000),
      ...(body === undefined ? {} : {
        headers: { "content-type": contentType },
        body: typeof body === "string" ? body : JSON.stringify(body),
      }),
    });
    return { status: response.status, body: await response.json() };
  };
}

async function indexNumbers(request, index, count) {
  const lines = Array.from({ length: count }, (_, id) => `{"index":{"_id":"${id}"}}\n{"n":${id}}\n`).join("");
  const response = await request("POST", `/${index}/_bulk?refresh=true`, lines, "application/x-ndjson");
  assert.equal(response.body.errors, false);
}

async function withServer(run) {
  const elasticsearch = await createElasticsearchTestServer();
  try {
    await run(client(elasticsearch.url));
  } finally {
    await elasticsearch.close();
  }
}

test("reindex applies scripts, max_docs, routing, and versions", { timeout: 60_000 }, async () => {
  await withServer(async (request) => {
    await indexNumbers(request, "numbers", 30);
    const count = async (index) => (await request("GET", `/${index}/_count`)).body.count;

    const scripted = await request("POST", "/_reindex?refresh=true", {
      source: { index: "numbers" },
      dest: { index: "scripted" },
      script: {
        source: "if (ctx._source.n % 3 == 0) { ctx.op = 'noop' } else { ctx._source.product = ctx._source.n * params.factor }",
        params: { factor: 2 },
      },
    });
    assert.equal(scripted.status, 200, JSON.stringify(scripted.body));
    assert.deepEqual([scripted.body.total, scripted.body.created, scripted.body.noops], [30, 20, 10]);
    assert.deepEqual((await request("GET", "/scripted/_source/4")).body, { n: 4, product: 8 });
    assert.equal(await count("scripted"), 20);

    const deleted = await request("POST", "/_reindex?refresh=true", {
      source: { index: "numbers", query: { range: { n: { lt: 6 } } } },
      dest: { index: "scripted" },
      script: { source: "ctx.op = 'delete'" },
    });
    assert.equal(deleted.body.total, 6);
    assert.equal(await count("scripted"), 16);
    assert.deepEqual((await request("GET", "/numbers/_source/4")).body, { n: 4 }, "the source documents stay unchanged");

    const limited = await request("POST", "/_reindex?refresh=true", {
      max_docs: 7, source: { index: "numbers" }, dest: { index: "limited", routing: "=tenant" },
    });
    assert.equal(limited.body.created, 7);
    const routed = await request("POST", "/limited/_search", { size: 10 });
    assert.deepEqual(new Set(routed.body.hits.hits.map((hit) => hit._routing)), new Set(["tenant"]));

    await request("PUT", "/numbers/_doc/1?refresh=true", { n: 100 });
    const external = { source: { index: "numbers" }, dest: { index: "versioned", version_type: "external" } };
    assert.equal((await request("POST", "/_reindex?refresh=true", external)).body.created, 30);
    assert.equal((await request("GET", "/versioned/_doc/1")).body._version, 2);
  });
});

test("reindex stops at version conflicts unless told to proceed", { timeout: 60_000 }, async () => {
  await withServer(async (request) => {
    await indexNumbers(request, "numbers", 20);
    await indexNumbers(request, "target", 5);
    const body = { source: { index: "numbers" }, dest: { index: "target", op_type: "create" } };

    const aborted = await request("POST", "/_reindex?refresh=true", body);
    assert.equal(aborted.body.version_conflicts, 1);
    assert.equal(aborted.body.created, 0);
    assert.equal(aborted.body.failures.length, 1);
    assert.equal(aborted.body.failures[0].cause.type, "version_conflict_engine_exception");

    const proceeded = await request("POST", "/_reindex?refresh=true", { ...body, conflicts: "proceed" });
    assert.equal(proceeded.body.version_conflicts, 5);
    assert.equal(proceeded.body.created, 15);
    assert.deepEqual(proceeded.body.failures, []);
  });
});

test("reindex rejects options and scripts it cannot apply", { timeout: 60_000 }, async () => {
  await withServer(async (request) => {
    await indexNumbers(request, "numbers", 3);
    const reindex = (body) => request("POST", "/_reindex", { source: { index: "numbers" }, dest: { index: "rejected" }, ...body });
    for (const [body, reason] of [
      [{ source: { index: "numbers", remote: { host: "http://127.0.0.1:1" } } }, /does not support \[remote\]/],
      [{ unknown: true }, /does not support \[unknown\]/],
      [{ conflicts: "ignore" }, /\[conflicts\]/],
      [{ max_docs: 0 }, /\[max_docs\]/],
      [{ dest: { index: "rejected", routing: "tenant" } }, /\[routing\]/],
      [{ dest: { index: "rejected", version_type: "force" } }, /\[version_type\]/],
      [{ script: { source: "ctx.(" } }, /expected identifier/],
    ]) {
      const response = await reindex(body);
      assert.equal(response.status, 400, JSON.stringify(response.body));
      assert.match(response.body.error.reason, reason);
    }
    assert.equal((await request("GET", "/rejected/_count")).status, 404);
  });
});

test("a cancelled reindex stops early and reports the documents it wrote", { timeout: 60_000 }, async () => {
  await withServer(async (request) => {
    await indexNumbers(request, "numbers", 3_000);
    const started = await request("POST", "/_reindex?wait_for_completion=false", {
      source: { index: "numbers" }, dest: { index: "cancelled" }, script: { source: "ctx._source.seen = true" },
    });
    await request("POST", `/_tasks/${started.body.task}/_cancel`);
    const finished = await request("GET", `/_tasks/${started.body.task}?wait_for_completion=true`);
    assert.equal(finished.body.completed, true);
    const { created, total } = finished.body.response;
    assert.ok(total < 3_000, `${total} documents were processed`);
    await request("POST", "/cancelled/_refresh");
    const stored = await request("GET", "/cancelled/_count");
    assert.equal(stored.status === 404 ? 0 : stored.body.count, created);
  });
});

test("query-driven writes cover every document once and survive a restart", { timeout: 60_000 }, async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-query-writes-"));
  const start = async () => {
    const server = await listenElasticsearchServer({
      dataPath, host: "127.0.0.1", port: 0, transportHost: "127.0.0.1", transportPort: 0,
      securityEnabled: false, httpTls: false, transportTls: false,
    });
    return { request: client(`http://127.0.0.1:${server.address().port}`), stop: () => new Promise((resolve) => server.close(resolve)) };
  };
  let node = await start();
  try {
    await indexNumbers(node.request, "numbers", 1_200);
    const copied = await node.request("POST", "/_reindex?refresh=true", { source: { index: "numbers" }, dest: { index: "copy" } });
    assert.equal(copied.body.created, 1_200);
    const updated = await node.request("POST", "/copy/_update_by_query?refresh=true", { script: { source: "ctx._source.n += 1" } });
    assert.equal(updated.body.updated, 1_200, JSON.stringify(updated.body).slice(0, 500));
    const removed = await node.request("POST", "/copy/_delete_by_query?refresh=true", { query: { range: { n: { gt: 1_000 } } } });
    assert.equal(removed.body.deleted, 200);
    await node.stop();
    node = await start();
    const totals = await node.request("POST", "/copy/_search", { size: 0, track_total_hits: true, aggs: { sum: { sum: { field: "n" } } } });
    assert.equal(totals.body.hits.total.value, 1_000);
    assert.equal(totals.body.aggregations.sum.value, 500_500);
    assert.equal((await node.request("GET", "/copy/_doc/7")).body._version, 2);
  } finally {
    await node.stop();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("a two-node cluster reindexes and returns exact integers from either node", { timeout: 60_000 }, async () => {
  const dataPaths = await Promise.all([0, 1].map(() => mkdtemp(join(tmpdir(), "elasticsearch-ts-reindex-cluster-"))));
  const servers = [];
  const start = async (position, seed) => {
    const server = await listenElasticsearchServer({
      dataPath: dataPaths[position], clusterName: "reindex-options-test", nodeName: `reindex-${position}`,
      host: "127.0.0.1", port: 0, transportHost: "127.0.0.1", transportPort: 0,
      discoverySeedHosts: seed ? [seed] : [], securityEnabled: false, httpTls: false, transportTls: false,
    });
    servers.push(server);
    return client(`http://127.0.0.1:${server.address().port}`);
  };
  try {
    const first = await start(0);
    const local = Object.values((await first("GET", "/_nodes/_local")).body.nodes)[0];
    const second = await start(1, local.transport_address);
    const deadline = Date.now() + 20_000;
    while (Object.keys((await first("GET", "/_nodes")).body.nodes).length < 2) {
      assert.ok(Date.now() < deadline, "the second node did not join");
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    for (const index of ["numbers", "copy"]) {
      const created = await first("PUT", `/${index}`, { settings: { number_of_shards: 4, number_of_replicas: 0 } });
      assert.equal(created.status, 200, JSON.stringify(created.body));
    }
    const health = await first("GET", "/_cluster/health?wait_for_status=green&timeout=20s");
    assert.equal(health.body.status, "green", JSON.stringify(health.body));
    const lines = Array.from({ length: 24 }, (_, id) => `{"index":{"_id":"${id}"}}\n{"n":${id},"big":9007199254740993}\n`).join("");
    assert.equal((await first("POST", "/numbers/_bulk?refresh=true", lines, "application/x-ndjson")).body.errors, false);
    // On an overloaded machine, a cluster that has just formed can answer single writes with 503.
    let copied;
    do {
      copied = await second("POST", "/_reindex?refresh=true", {
        source: { index: "numbers" }, dest: { index: "copy" }, script: { source: "ctx._source.seen = true" },
      });
    } while (copied.body.failures?.some(({ status }) => status === 503) && Date.now() < deadline);
    assert.deepEqual(copied.body.failures, [], JSON.stringify(copied.body));
    assert.equal(copied.body.created + copied.body.updated, 24, JSON.stringify(copied.body));
    for (const server of servers) {
      const url = `http://127.0.0.1:${server.address().port}`;
      // A node of a cluster that has just formed can briefly miss a shard, which the response reports.
      let search;
      do search = await (await fetch(`${url}/copy/_search?size=50`)).text();
      while (JSON.parse(search)._shards?.failed !== 0 && Date.now() < deadline);
      assert.equal(search.match(/"big":9007199254740993,"seen":true/g)?.length, 24, search.slice(0, 500));
      for (let id = 0; id < 24; id += 1) {
        let response;
        do response = await fetch(`${url}/copy/_source/${id}`);
        while (response.status === 503 && Date.now() < deadline);
        assert.equal(await response.text(), `{"n":${id},"big":9007199254740993,"seen":true}`);
      }
    }
  } finally {
    await Promise.all(servers.map((server) => new Promise((resolve) => server.close(resolve))));
    await Promise.all(dataPaths.map((path) => rm(path, { recursive: true, force: true })));
  }
});
