import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";

async function close(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

async function request(baseUrl, path, method, body) {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: { "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  return { status: response.status, body: await response.json() };
}

function rowsByColumn(result) {
  return result.values.map((values) => Object.fromEntries(result.columns.map((column, position) => [column.name, values[position]])));
}

async function startServer(t) {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-fork-"));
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
  t.after(async () => {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  });
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  return `http://127.0.0.1:${address.port}`;
}

async function addEvents(baseUrl) {
  const created = await request(baseUrl, "/fork-events", "PUT", {
    mappings: { properties: {
      team: { type: "keyword" },
      score: { type: "integer" },
      active: { type: "boolean" },
    } },
  });
  assert.equal(created.status, 200, JSON.stringify(created.body));
  for (const [id, document] of [
    ["1", { team: "alpha", score: 10, active: true }],
    ["2", { team: "beta", score: 5, active: true }],
    ["3", { team: "alpha", score: 30, active: false }],
  ]) {
    const indexed = await request(baseUrl, `/fork-events/_doc/${id}?refresh=true`, "PUT", document);
    assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
  }
}

test("ES|QL FORK executes independent pipelines and merges their columns", async (t) => {
  const baseUrl = await startServer(t);
  await addEvents(baseUrl);
  const result = await request(baseUrl, "/_query", "POST", {
    query: "FROM fork-events | FORK (WHERE score >= 10 | KEEP team, score) (STATS low_count = COUNT(*) WHERE score < 10) | SORT _fork, team",
  });
  assert.equal(result.status, 200, JSON.stringify(result.body));
  assert.deepEqual(result.body.columns, [
    { name: "team", type: "keyword" },
    { name: "score", type: "integer" },
    { name: "_fork", type: "keyword" },
    { name: "low_count", type: "long" },
  ]);
  assert.deepEqual(rowsByColumn(result.body), [
    { team: "alpha", score: 10, _fork: "fork1", low_count: null },
    { team: "alpha", score: 30, _fork: "fork1", low_count: null },
    { team: null, score: null, _fork: "fork2", low_count: 1 },
  ]);
});

test("ES|QL FORK validates branch syntax, output types, and configured branch limits", async (t) => {
  const baseUrl = await startServer(t);
  await addEvents(baseUrl);

  for (const query of [
    "FROM fork-events | FORK (WHERE score > 10)",
    "FROM fork-events | FORK (WHERE score > 10) (FORK (KEEP team) (KEEP score))",
    "FROM fork-events | FORK (FROM fork-events) (KEEP team)",
    "FROM fork-events | FORK (KEEP team) (KEEP score) | FORK (KEEP team) (KEEP score)",
    "FROM fork-events | FORK (KEEP team) (",
    "FROM fork-events | FUSE",
  ]) {
    const invalid = await request(baseUrl, "/_query", "POST", { query });
    assert.equal(invalid.status, 400, `${query}\n${JSON.stringify(invalid.body)}`);
  }

  const typeMismatch = await request(baseUrl, "/_query", "POST", {
    query: 'FROM fork-events | FORK (EVAL shared = 1) (EVAL shared = "one")',
  });
  assert.equal(typeMismatch.status, 400, JSON.stringify(typeMismatch.body));

  const tooManyDefaultBranches = await request(baseUrl, "/_query", "POST", {
    query: `FROM fork-events | FORK ${Array.from({ length: 9 }, () => "(KEEP team)").join(" ")}`,
  });
  assert.equal(tooManyDefaultBranches.status, 400, JSON.stringify(tooManyDefaultBranches.body));

  const setting = await request(baseUrl, "/_cluster/settings", "PUT", {
    persistent: { "esql.query.max_branch_count_per_merge": 2 },
  });
  assert.equal(setting.status, 200, JSON.stringify(setting.body));
  const withinConfiguredBranches = await request(baseUrl, "/_query", "POST", {
    query: "FROM fork-events | FORK (KEEP team) (KEEP score)",
  });
  assert.equal(withinConfiguredBranches.status, 200, JSON.stringify(withinConfiguredBranches.body));
  const tooManyConfiguredBranches = await request(baseUrl, "/_query", "POST", {
    query: "FROM fork-events | FORK (KEEP team) (KEEP score) (KEEP active)",
  });
  assert.equal(tooManyConfiguredBranches.status, 400, JSON.stringify(tooManyConfiguredBranches.body));

  const fillNullSetting = await request(baseUrl, "/_cluster/settings", "PUT", {
    persistent: { "esql.query.max_fillnull_fields": 1 },
  });
  assert.equal(fillNullSetting.status, 200, JSON.stringify(fillNullSetting.body));
  const combinedFillNullLimit = await request(baseUrl, "/_query", "POST", {
    query: "FROM fork-events | FORK (FILLNULL DEFAULT ON score) (FILLNULL DEFAULT ON active)",
  });
  assert.equal(combinedFillNullLimit.status, 400, JSON.stringify(combinedFillNullLimit.body));
});

test("ES|QL FUSE merges branch rows with reciprocal-rank and weighted linear scores", async (t) => {
  const baseUrl = await startServer(t);
  await addEvents(baseUrl);
  const rrf = await request(baseUrl, "/_query", "POST", {
    query: `FROM fork-events METADATA _id, _index
      | FORK (WHERE team == "alpha" | EVAL custom_score = score | SORT custom_score DESC | LIMIT 2)
             (WHERE active == true | EVAL custom_score = score | SORT custom_score ASC | LIMIT 2)
      | FUSE RRF SCORE BY custom_score GROUP BY _fork KEY BY _id, _index WITH {"rank_constant": 1}`,
  });
  assert.equal(rrf.status, 200, JSON.stringify(rrf.body));
  const rrfRows = rowsByColumn(rrf.body);
  assert.deepEqual(rrfRows.map(({ _id }) => _id), ["3", "1", "2"]);
  assert.equal(rrf.body.columns.find(({ name }) => name === "custom_score")?.type, "double");
  assert.deepEqual(Object.fromEntries(rrfRows.map(({ _id, custom_score }) => [_id, custom_score])), {
    "1": 2 / 3,
    "2": 1 / 2,
    "3": 1 / 2,
  });

  const linear = await request(baseUrl, "/_query", "POST", {
    query: `FROM fork-events METADATA _id, _index
      | FORK (WHERE team == "alpha" | EVAL custom_score = score | SORT custom_score DESC | LIMIT 2)
             (WHERE active == true | EVAL custom_score = score | SORT custom_score ASC | LIMIT 2)
      | FUSE LINEAR SCORE BY custom_score GROUP BY _fork KEY BY _id, _index WITH {"normalizer": "minmax", "weights": {"fork1": 0.7, "fork2": 0.3}}`,
  });
  assert.equal(linear.status, 200, JSON.stringify(linear.body));
  const linearRows = rowsByColumn(linear.body);
  assert.deepEqual(Object.fromEntries(linearRows.map(({ _id, custom_score }) => [_id, custom_score])), {
    "1": 0.3,
    "2": 0,
    "3": 0.7,
  });

  const normalizedSingleSet = await request(baseUrl, "/_query", "POST", {
    query: `FROM fork-events METADATA _id, _index
      | EVAL custom_score = score, result_set = "all"
      | SORT custom_score DESC
      | LIMIT 3
      | FUSE LINEAR SCORE BY custom_score GROUP BY result_set KEY BY _id WITH {"normalizer": "minmax"}`,
  });
  assert.equal(normalizedSingleSet.status, 200, JSON.stringify(normalizedSingleSet.body));
  const normalizedRows = rowsByColumn(normalizedSingleSet.body);
  assert.deepEqual(Object.fromEntries(normalizedRows.map(({ _id, custom_score }) => [_id, custom_score])), {
    "1": 0.2,
    "2": 0,
    "3": 1,
  });
});
