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

test("ES|QL INLINE STATS preserves rows and applies grouped and filtered aggregates", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-inline-stats-"));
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

    const created = await request(baseUrl, "/inline-stats-events", "PUT", {
      mappings: { properties: {
        team: { type: "keyword" }, score: { type: "integer" }, active: { type: "boolean" }, tags: { type: "keyword" },
        optional: { type: "integer" }, weight: { type: "integer" },
      } },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));
    for (const [id, document] of [
      ["1", { team: "a", score: 10, active: true, optional: 100, weight: 1, tags: ["alpha", "beta"] }],
      ["2", { team: "b", score: 5, active: true, weight: 1, tags: ["delta", "gamma"] }],
      ["3", { team: "a", score: 30, active: false, optional: 300, weight: 3, tags: ["epsilon", "eta"] }],
      ["4", { team: "b", score: 15, active: false, weight: 1, tags: ["omega", "zeta"] }],
    ]) {
      const indexed = await request(baseUrl, `/inline-stats-events/_doc/${id}?refresh=true`, "PUT", document);
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    const input = await request(baseUrl, "/_query", "POST", { query: "FROM inline-stats-events | KEEP team, score" });
    assert.equal(input.status, 200, JSON.stringify(input.body));
    const grouped = await request(baseUrl, "/_query", "POST", {
      query: "FROM inline-stats-events | KEEP team, score | INLINE STATS team_total = SUM(score) BY team",
    });
    assert.equal(grouped.status, 200, JSON.stringify(grouped.body));
    assert.deepEqual(grouped.body.columns.map((column) => column.name), ["team", "score", "team_total"]);
    assert.deepEqual(grouped.body.values.map((row) => row.slice(0, 2)), input.body.values);
    assert.deepEqual(rowsByColumn(grouped.body).map(({ team, team_total }) => [team, team_total]), [
      ["a", 40], ["b", 20], ["a", 40], ["b", 20],
    ]);

    const filtered = await request(baseUrl, "/_query", "POST", {
      query: "FROM inline-stats-events | KEEP team, score, active | INLINE STATS active_total = SUM(score) WHERE active, high_scores = COUNT(*) WHERE score >= 10 BY team",
    });
    assert.equal(filtered.status, 200, JSON.stringify(filtered.body));
    assert.deepEqual(rowsByColumn(filtered.body).map(({ active_total, high_scores }) => [active_total, high_scores]), [
      [10, 2], [5, 1], [10, 2], [5, 1],
    ]);

    const stats = await request(baseUrl, "/_query", "POST", {
      query: "FROM inline-stats-events | STATS active_total = SUM(score) WHERE active, high_scores = COUNT(*) WHERE score >= 10 BY team",
    });
    assert.equal(stats.status, 200, JSON.stringify(stats.body));
    assert.deepEqual(rowsByColumn(stats.body)
      .map(({ team, active_total, high_scores }) => [team, active_total, high_scores])
      .sort(([left], [right]) => left.localeCompare(right)), [
        ["a", 10, 2], ["b", 5, 1],
      ]);

    const multiValueStats = await request(baseUrl, "/_query", "POST", {
      query: "FROM inline-stats-events | STATS row_count = COUNT(*), value_count = COUNT(tags), unique_count = COUNT_DISTINCT(tags), min_tag = MIN(tags), max_tag = MAX(tags)",
    });
    assert.equal(multiValueStats.status, 200, JSON.stringify(multiValueStats.body));
    assert.deepEqual(multiValueStats.body.values, [[4, 8, 8, "alpha", "zeta"]]);

    const extendedAggregates = await request(baseUrl, "/_query", "POST", {
      query: "FROM inline-stats-events | STATS absent = ABSENT(optional), present = PRESENT(optional), mad = MEDIAN_ABSOLUTE_DEVIATION(score), std_dev = STD_DEV(score), variance = VARIANCE(score), weighted = WEIGHTED_AVG(score, weight) BY team",
    });
    assert.equal(extendedAggregates.status, 200, JSON.stringify(extendedAggregates.body));
    assert.deepEqual(extendedAggregates.body.columns.map((column) => [column.name, column.type]), [
      ["absent", "boolean"], ["present", "boolean"], ["mad", "double"], ["std_dev", "double"],
      ["variance", "double"], ["weighted", "double"], ["team", "keyword"],
    ]);
    assert.deepEqual(rowsByColumn(extendedAggregates.body)
      .map(({ team, absent, present, mad, std_dev, variance, weighted }) => [team, absent, present, mad, std_dev, variance, weighted]), [
        ["a", false, true, 10, 10, 100, 25],
        ["b", true, false, 5, 5, 25, 10],
      ]);

    const filteredAggregates = await request(baseUrl, "/_query", "POST", {
      query: "FROM inline-stats-events | STATS absent = ABSENT(optional) WHERE score > 100, present = PRESENT(score) WHERE score > 100, weighted = WEIGHTED_AVG(score, weight) WHERE score > 100",
    });
    assert.equal(filteredAggregates.status, 200, JSON.stringify(filteredAggregates.body));
    assert.deepEqual(filteredAggregates.body.values, [[true, false, null]]);

    const selectionAggregates = await request(baseUrl, "/_query", "POST", {
      query: 'FROM inline-stats-events | STATS top_scores = TOP(score, 3, "desc"), top_teams = TOP(score, 3, "desc", team), top_active = TOP(active, 3, "desc"), sample_scores = SAMPLE(score, 3), empty_sample = SAMPLE(score, 0)',
    });
    assert.equal(selectionAggregates.status, 200, JSON.stringify(selectionAggregates.body));
    const selectionColumns = selectionAggregates.body.columns.map((column) => [column.name, column.type]);
    assert.deepEqual(selectionColumns, [
      ["top_scores", "integer"], ["top_teams", "keyword"], ["top_active", "boolean"],
      ["sample_scores", "integer"], ["empty_sample", "integer"],
    ]);
    const [topScores, topTeams, topActive, sampleScores, emptySample] = selectionAggregates.body.values[0];
    assert.deepEqual(topScores, [30, 15, 10]);
    assert.deepEqual(topTeams, ["a", "b", "a"]);
    assert.deepEqual(topActive, [true, true, false]);
    assert.equal(sampleScores.length, 3);
    assert.equal(new Set(sampleScores).size, 3);
    assert.ok(sampleScores.every((score) => [5, 10, 15, 30].includes(score)));
    assert.deepEqual(emptySample, []);

    const wrappedStats = await request(baseUrl, "/_query", "POST", {
      query: "FROM inline-stats-events | STATS rounded_average = ROUND(AVG(score), 1), ratio = SUM(score) / COUNT(*)",
    });
    assert.equal(wrappedStats.status, 200, JSON.stringify(wrappedStats.body));
    assert.deepEqual(wrappedStats.body.values, [[15, 15]]);
    assert.deepEqual(wrappedStats.body.columns.map((column) => column.type), ["double", "double"]);

    const global = await request(baseUrl, "/_query", "POST", {
      query: "FROM inline-stats-events | KEEP score | INLINE STATS rounded_average = ROUND(AVG(score), 1)",
    });
    assert.equal(global.status, 200, JSON.stringify(global.body));
    assert.deepEqual(global.body.values.map((row) => row[1]), [15, 15, 15, 15]);
    assert.equal(global.body.columns[1].type, "double");

    const overwrites = await request(baseUrl, "/_query", "POST", {
      query: "FROM inline-stats-events | KEEP team, score | INLINE STATS team = COUNT(*), same = SUM(score), same = MAX(score) BY team = team",
    });
    assert.equal(overwrites.status, 200, JSON.stringify(overwrites.body));
    assert.equal(overwrites.body.columns.filter((column) => column.name === "team").length, 1);
    assert.deepEqual(rowsByColumn(overwrites.body).map(({ team, same }) => [team, same]), [
      ["a", 30], ["b", 15], ["a", 30], ["b", 15],
    ]);

    const emptyCreated = await request(baseUrl, "/inline-stats-empty", "PUT", {
      mappings: { properties: { team: { type: "keyword" }, score: { type: "integer" } } },
    });
    assert.equal(emptyCreated.status, 200, JSON.stringify(emptyCreated.body));
    const empty = await request(baseUrl, "/_query", "POST", {
      query: "FROM inline-stats-empty | KEEP team, score | INLINE STATS count_all = COUNT(*)",
    });
    assert.equal(empty.status, 200, JSON.stringify(empty.body));
    assert.deepEqual(empty.body.columns.map((column) => column.name), ["team", "score", "count_all"]);
    assert.deepEqual(empty.body.values, []);

    const emptyStats = await request(baseUrl, "/_query", "POST", {
      query: "FROM inline-stats-empty | STATS count_all = COUNT(*), absent = ABSENT(score), present = PRESENT(score), std_dev = STD_DEV(score), weighted = WEIGHTED_AVG(score, score)",
    });
    assert.equal(emptyStats.status, 200, JSON.stringify(emptyStats.body));
    assert.deepEqual(emptyStats.body.values, [[0, true, false, null, null]]);

    const invalidAggregate = await request(baseUrl, "/_query", "POST", {
      query: "FROM inline-stats-events | INLINE STATS invalid = AVG(*)",
    });
    assert.equal(invalidAggregate.status, 400);
    const invalidNumericAggregate = await request(baseUrl, "/_query", "POST", {
      query: "FROM inline-stats-events | STATS invalid = STD_DEV(team)",
    });
    assert.equal(invalidNumericAggregate.status, 400);
    const invalidWeightType = await request(baseUrl, "/_query", "POST", {
      query: "FROM inline-stats-events | STATS invalid = WEIGHTED_AVG(score, team)",
    });
    assert.equal(invalidWeightType.status, 400);
    const invalidTopOrder = await request(baseUrl, "/_query", "POST", {
      query: 'FROM inline-stats-events | STATS invalid = TOP(score, 2, "sideways")',
    });
    assert.equal(invalidTopOrder.status, 400);
    const invalidSampleLimit = await request(baseUrl, "/_query", "POST", {
      query: "FROM inline-stats-events | STATS invalid = SAMPLE(score, -1)",
    });
    assert.equal(invalidSampleLimit.status, 400);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
