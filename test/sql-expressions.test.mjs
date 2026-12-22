import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { decode as decodeCbor } from "cbor2";
import { decode as decodeSmile } from "smile-js";
import { parse as parseYaml } from "yaml";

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
  const contentType = response.headers.get("content-type") ?? "";
  return {
    status: response.status,
    headers: response.headers,
    body: contentType.includes("json") ? await response.json() : await response.text(),
  };
}

test("SQL evaluates scalar, arithmetic, distinct, and aggregate expressions", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-sql-expressions-"));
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
    const created = await request(baseUrl, "/sql_expressions", "PUT", {
      mappings: {
        properties: {
          team: { type: "keyword" },
          score: { type: "integer" },
          name: { type: "keyword" },
          optional: { type: "keyword" },
        },
      },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));
    for (const [id, document] of [
      ["1", { team: "red", score: 5, name: "Alpha  ", optional: null }],
      ["2", { team: "red", score: 3, name: "ALPHA", optional: "x" }],
      ["3", { team: "blue", score: 4, name: "Beta" }],
      ["4", { team: "blue", score: 2, name: "BETA", optional: null }],
    ]) {
      const indexed = await request(baseUrl, `/sql_expressions/_doc/${id}?refresh=true`, "PUT", document);
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    const yamlResponse = await request(baseUrl, "/_sql?format=yaml", "POST", {
      query: "SELECT score FROM sql_expressions ORDER BY score LIMIT 1",
    });
    assert.equal(yamlResponse.status, 200, JSON.stringify(yamlResponse.body));
    assert.equal(yamlResponse.headers.get("content-type"), "application/yaml; charset=utf-8");
    assert.deepEqual(parseYaml(yamlResponse.body), {
      columns: [{ name: "score", type: "integer" }],
      rows: [[2]],
    });

    for (const format of ["cbor", "smile"]) {
      const binaryResponse = await fetch(`${baseUrl}/_sql`, {
        method: "POST",
        headers: { "content-type": "application/json", accept: `application/${format}` },
        body: JSON.stringify({
          query: "SELECT score, team FROM sql_expressions ORDER BY score LIMIT 1",
          columnar: format === "cbor",
        }),
      });
      assert.equal(binaryResponse.status, 200);
      assert.equal(binaryResponse.headers.get("content-type"), `application/${format}`);
      const bytes = new Uint8Array(await binaryResponse.arrayBuffer());
      const decoded = format === "cbor" ? decodeCbor(bytes) : decodeSmile(bytes);
      assert.deepEqual(decoded, {
        columns: [{ name: "score", type: "integer" }, { name: "team", type: "keyword" }],
        rows: format === "cbor" ? [[2], ["blue"]] : [[2, "blue"]],
      });
    }

    const noExpiryPage = await request(baseUrl, "/_sql", "POST", {
      query: "SELECT score FROM sql_expressions ORDER BY score",
      fetch_size: 1,
      page_timeout: -1,
    });
    assert.equal(noExpiryPage.status, 200, JSON.stringify(noExpiryPage.body));
    assert.equal(typeof noExpiryPage.body.cursor, "string");
    await new Promise((resolve) => setTimeout(resolve, 50));
    const noExpiryNextPage = await request(baseUrl, "/_sql", "POST", { cursor: noExpiryPage.body.cursor });
    assert.equal(noExpiryNextPage.status, 200, JSON.stringify(noExpiryNextPage.body));
    assert.deepEqual(noExpiryNextPage.body.rows, [[3]]);

    const immediateExpiryPage = await request(baseUrl, "/_sql", "POST", {
      query: "SELECT score FROM sql_expressions ORDER BY score",
      fetch_size: 1,
      page_timeout: 0,
    });
    assert.equal(immediateExpiryPage.status, 200, JSON.stringify(immediateExpiryPage.body));
    assert.equal(typeof immediateExpiryPage.body.cursor, "string");
    const immediateExpiryNextPage = await request(baseUrl, "/_sql", "POST", { cursor: immediateExpiryPage.body.cursor });
    assert.equal(immediateExpiryNextPage.status, 404, JSON.stringify(immediateExpiryNextPage.body));

    const arithmetic = await request(baseUrl, "/_sql", "POST", {
      query: "SELECT score + 2 * 3 AS adjusted, -(score - 1) AS negated, (score + 1) / 2 AS midpoint, score * ? + ? AS parameterized, ABS(-score) AS magnitude FROM sql_expressions ORDER BY score",
      params: [2, 1],
    });
    assert.equal(arithmetic.status, 200, JSON.stringify(arithmetic.body));
    assert.deepEqual(arithmetic.body.columns.map(({ name, type }) => [name, type]), [
      ["adjusted", "long"], ["negated", "long"], ["midpoint", "double"], ["parameterized", "long"], ["magnitude", "integer"],
    ]);
    assert.deepEqual(arithmetic.body.rows, [
      [8, -1, 1.5, 5, 2],
      [9, -2, 2, 7, 3],
      [10, -3, 2.5, 9, 4],
      [11, -4, 3, 11, 5],
    ]);

    const sortedAlias = await request(baseUrl, "/_sql", "POST", {
      query: "SELECT score * 2 AS doubled FROM sql_expressions ORDER BY doubled DESC LIMIT 2 OFFSET 1",
      fetch_size: 1,
    });
    assert.equal(sortedAlias.status, 200, JSON.stringify(sortedAlias.body));
    assert.deepEqual(sortedAlias.body.rows, [[8]]);
    assert.equal(typeof sortedAlias.body.cursor, "string");
    const sortedAliasNextPage = await request(baseUrl, "/_sql", "POST", { cursor: sortedAlias.body.cursor });
    assert.equal(sortedAliasNextPage.status, 200, JSON.stringify(sortedAliasNextPage.body));
    assert.deepEqual(sortedAliasNextPage.body.rows, [[6]]);
    assert.equal(sortedAliasNextPage.body.cursor, undefined);

    const scalar = await request(baseUrl, "/_sql", "POST", {
      query: "SELECT LOWER(TRIM(name)) AS lowered, SUBSTRING(TRIM(name), 0, 2) AS prefix, LENGTH(name) AS name_length, COALESCE(optional, 'missing') AS fallback, CONCAT(name, '!') AS joined, CONCAT(name, NULL) AS null_joined FROM sql_expressions ORDER BY score",
    });
    assert.equal(scalar.status, 200, JSON.stringify(scalar.body));
    assert.deepEqual(scalar.body.rows, [
      ["beta", "BE", 4, "missing", "BETA!", "BETA"],
      ["alpha", "AL", 5, "x", "ALPHA!", "ALPHA"],
      ["beta", "Be", 4, "missing", "Beta!", "Beta"],
      ["alpha", "Al", 5, "missing", "Alpha  !", "Alpha  "],
    ]);

    const distinct = await request(baseUrl, "/_sql", "POST", {
      query: "SELECT DISTINCT LOWER(TRIM(name)) AS lowered FROM sql_expressions ORDER BY lowered",
    });
    assert.equal(distinct.status, 200, JSON.stringify(distinct.body));
    assert.deepEqual(distinct.body.rows, [["alpha"], ["beta"]]);

    const grouped = await request(baseUrl, "/_sql", "POST", {
      query: "SELECT team, ROUND(AVG(score), 1) AS average_score, SUM(score) + COUNT(*) AS weighted_score FROM sql_expressions GROUP BY team HAVING weighted_score >= ? ORDER BY weighted_score DESC",
      params: [8],
    });
    assert.equal(grouped.status, 200, JSON.stringify(grouped.body));
    assert.deepEqual(grouped.body.rows, [["red", 4, 10], ["blue", 3, 8]]);

    const statsIndex = await request(baseUrl, "/sql_stats", "PUT", {
      settings: { number_of_shards: 2, number_of_replicas: 0 },
      mappings: { properties: { category: { type: "keyword" }, value: { type: "integer" } } },
    });
    assert.equal(statsIndex.status, 200, JSON.stringify(statsIndex.body));
    for (const [id, document] of [
      ["red-1", { category: "red", value: 1 }],
      ["red-2", { category: "red", value: 3 }],
      ["blue-1", { category: "blue", value: 1 }],
      ["blue-2", { category: "blue", value: 2 }],
      ["blue-3", { category: "blue", value: 3 }],
      ["blue-4", { category: "blue", value: 4 }],
    ]) {
      const indexed = await request(baseUrl, `/sql_stats/_doc/${id}?refresh=true`, "PUT", document);
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }
    const statisticalAggregates = await request(baseUrl, "/_sql", "POST", {
      query: "SELECT category, STDDEV_POP(value) AS pop_stddev, STDDEV_SAMP(value) AS sample_stddev, VAR_POP(value) AS pop_variance, VAR_SAMP(value) AS sample_variance, SUM_OF_SQUARES(value) AS sum_squares FROM sql_stats GROUP BY category ORDER BY pop_stddev",
    });
    assert.equal(statisticalAggregates.status, 200, JSON.stringify(statisticalAggregates.body));
    assert.deepEqual(statisticalAggregates.body.columns.map(({ name, type }) => [name, type]), [
      ["category", "keyword"], ["pop_stddev", "double"], ["sample_stddev", "double"],
      ["pop_variance", "double"], ["sample_variance", "double"], ["sum_squares", "double"],
    ]);
    const [redStats, blueStats] = statisticalAggregates.body.rows;
    assert.deepEqual(redStats, ["red", 1, Math.sqrt(2), 1, 2, 10]);
    assert.ok(Math.abs(blueStats[1] - Math.sqrt(1.25)) < 1e-12);
    assert.ok(Math.abs(blueStats[2] - Math.sqrt(5 / 3)) < 1e-12);
    assert.ok(Math.abs(blueStats[3] - 1.25) < 1e-12);
    assert.ok(Math.abs(blueStats[4] - 5 / 3) < 1e-12);
    assert.equal(blueStats[5], 30);

    const distributionAggregates = await request(baseUrl, "/_sql", "POST", {
      query: "SELECT category, KURTOSIS(value) AS kurtosis, SKEWNESS(value) AS skewness, MAD(value) AS mad, PERCENTILE(value, 90 + 5, 'hdr', 3) AS p95, PERCENTILE_RANK(value, 5 / 2, 'tdigest', 100) AS percentile_rank FROM sql_stats GROUP BY category ORDER BY p95 DESC",
    });
    assert.equal(distributionAggregates.status, 200, JSON.stringify(distributionAggregates.body));
    assert.deepEqual(distributionAggregates.body.columns.map(({ name, type }) => [name, type]), [
      ["category", "keyword"], ["kurtosis", "double"], ["skewness", "double"], ["mad", "double"], ["p95", "double"], ["percentile_rank", "double"],
    ]);
    const [blueDistribution, redDistribution] = distributionAggregates.body.rows;
    assert.equal(blueDistribution[0], "blue");
    assert.ok(Math.abs(blueDistribution[1] - 1.64) < 1e-12);
    assert.ok(Math.abs(blueDistribution[2]) < 1e-12);
    assert.equal(blueDistribution[3], 1);
    assert.equal(blueDistribution[4], 4.00390625);
    assert.equal(blueDistribution[5], 50);
    assert.equal(redDistribution[0], "red");
    assert.equal(redDistribution[1], 1);
    assert.ok(Math.abs(redDistribution[2]) < 1e-12);
    assert.equal(redDistribution[3], 1);
    assert.equal(redDistribution[4], 3.001953125);
    assert.equal(redDistribution[5], 62.5);

    const distributionExpressions = await request(baseUrl, "/_sql", "POST", {
      query: "SELECT MAD(value / 2.0) AS half_mad, PERCENTILE(ABS(value - 2), 50) AS absolute_median, PERCENTILE(CASE WHEN value > 2 THEN value * 2 ELSE value END, 50) AS case_median, PERCENTILE_RANK(ROUND(value / 2.0), 1) AS half_rank FROM sql_stats",
    });
    assert.equal(distributionExpressions.status, 200, JSON.stringify(distributionExpressions.body));
    const [halfMad, absoluteMedian, caseMedian, halfRank] = distributionExpressions.body.rows[0];
    assert.ok(Math.abs(halfMad - 0.5) < 1e-12, JSON.stringify(distributionExpressions.body));
    assert.ok(absoluteMedian > 0 && absoluteMedian <= 2, JSON.stringify(distributionExpressions.body));
    assert.ok(caseMedian >= 1 && caseMedian <= 8, JSON.stringify(distributionExpressions.body));
    assert.ok(halfRank >= 0 && halfRank <= 100, JSON.stringify(distributionExpressions.body));

    const qualifiedDistributionExpression = await request(baseUrl, "/_sql", "POST", {
      query: "SELECT PERCENTILE(s.value / 2.0, 50) AS median FROM sql_stats AS s",
    });
    assert.equal(qualifiedDistributionExpression.status, 200, JSON.stringify(qualifiedDistributionExpression.body));
    assert.ok(Math.abs(qualifiedDistributionExpression.body.rows[0][0] - 7 / 6) < 1e-12);

    const nonNumericDistributionExpression = await request(baseUrl, "/_sql", "POST", {
      query: "SELECT PERCENTILE(category || 'x', 50) FROM sql_stats",
    });
    assert.equal(nonNumericDistributionExpression.status, 400);

    const statisticalAggregations = await request(baseUrl, "/sql_stats/_search", "POST", {
      size: 0,
      aggs: {
        matrix: { matrix_stats: { fields: ["value"] } },
        deviation: { median_absolute_deviation: { field: "value" } },
        percentiles: { percentiles: { field: "value", percents: [50, 99, 99.5] } },
        percentilesHdr: { percentiles: { field: "value", percents: [50], hdr: { number_of_significant_value_digits: 3 } } },
        percentilesHdrLow: { percentiles: { field: "value", percents: [50], hdr: { number_of_significant_value_digits: 0 } } },
        percentilesUnkeyed: { percentiles: { field: "value", percents: [50], keyed: false } },
        ranks: { percentile_ranks: { field: "value", values: [2, 2.5] } },
        ranksHdrLow: { percentile_ranks: { field: "value", values: [2.5], hdr: { number_of_significant_value_digits: 0 } } },
        ranksUnkeyed: { percentile_ranks: { field: "value", values: [2.5], keyed: false } },
      },
    });
    assert.equal(statisticalAggregations.status, 200, JSON.stringify(statisticalAggregations.body));
    const matrixField = statisticalAggregations.body.aggregations.matrix.fields[0];
    assert.equal(matrixField.name, "value");
    assert.equal(matrixField.count, 6);
    assert.ok(Math.abs(matrixField.mean - 14 / 6) < 1e-12);
    assert.equal(matrixField.correlation.value, 1);
    assert.equal(statisticalAggregations.body.aggregations.deviation.value, 1);
    assert.ok(Math.abs(statisticalAggregations.body.aggregations.percentiles.values["50.0"] - 7 / 3) < 1e-12);
    assert.deepEqual(Object.keys(statisticalAggregations.body.aggregations.percentiles.values), ["50.0", "99.0", "99.5"]);
    assert.ok(Object.hasOwn(statisticalAggregations.body.aggregations.ranks.values, "2.0"));
    assert.equal(statisticalAggregations.body.aggregations.percentilesHdr.values["50.0"], 2.001953125);
    assert.equal(statisticalAggregations.body.aggregations.percentilesHdrLow.values["50.0"], 4);
    assert.equal(statisticalAggregations.body.aggregations.percentilesUnkeyed.values[0].key, 50);
    assert.ok(Math.abs(statisticalAggregations.body.aggregations.percentilesUnkeyed.values[0].value - 7 / 3) < 1e-12);
    assert.ok(Math.abs(statisticalAggregations.body.aggregations.ranks.values["2.5"] - 325 / 6) < 1e-12);
    assert.ok(Math.abs(statisticalAggregations.body.aggregations.ranksHdrLow.values["2.5"] - 250 / 3) < 1e-12);
    assert.deepEqual(statisticalAggregations.body.aggregations.ranksUnkeyed.values, [{ key: 2.5, value: 325 / 6 }]);

    const invalidHdrAggregation = await request(baseUrl, "/sql_stats/_search", "POST", {
      size: 0,
      aggs: { invalid: { percentiles: { field: "value", percents: [50], hdr: { number_of_significant_value_digits: 6 } } } },
    });
    assert.equal(invalidHdrAggregation.status, 400);

    const percentileAboveRange = await request(baseUrl, "/_sql", "POST", {
      query: "SELECT PERCENTILE(value, 101) FROM sql_stats",
    });
    assert.equal(percentileAboveRange.status, 400);
    const invalidPercentileMethod = await request(baseUrl, "/_sql", "POST", {
      query: "SELECT PERCENTILE(value, 95, 'other') FROM sql_stats",
    });
    assert.equal(invalidPercentileMethod.status, 400);
    const invalidHdrDigits = await request(baseUrl, "/_sql", "POST", {
      query: "SELECT PERCENTILE_RANK(value, 2, 'hdr', 6) FROM sql_stats",
    });
    assert.equal(invalidHdrDigits.status, 400);
    const nonNumericDistributionAggregate = await request(baseUrl, "/_sql", "POST", {
      query: "SELECT KURTOSIS(category) FROM sql_stats",
    });
    assert.equal(nonNumericDistributionAggregate.status, 400);

    const statisticalHaving = await request(baseUrl, "/_sql", "POST", {
      query: "SELECT category, STDDEV_POP(value) AS pop_stddev FROM sql_stats GROUP BY category HAVING pop_stddev > 1 ORDER BY pop_stddev DESC",
    });
    assert.equal(statisticalHaving.status, 200, JSON.stringify(statisticalHaving.body));
    assert.ok(Math.abs(statisticalHaving.body.rows[0][1] - Math.sqrt(1.25)) < 1e-12);
    assert.deepEqual(statisticalHaving.body.rows.map(([category]) => category), ["blue"]);

    const distinctStatisticalAggregate = await request(baseUrl, "/_sql", "POST", {
      query: "SELECT STDDEV_POP(DISTINCT value) FROM sql_stats",
    });
    assert.equal(distinctStatisticalAggregate.status, 400);
    const nonNumericStatisticalAggregate = await request(baseUrl, "/_sql", "POST", {
      query: "SELECT VAR_POP(category) FROM sql_stats",
    });
    assert.equal(nonNumericStatisticalAggregate.status, 400);

    const qualifiedAlias = await request(baseUrl, "/_sql", "POST", {
      query: "SELECT e.team AS group_name, SUM(e.score) AS total FROM sql_expressions AS e GROUP BY e.team HAVING total > 0 ORDER BY group_name",
    });
    assert.equal(qualifiedAlias.status, 200, JSON.stringify(qualifiedAlias.body));
    assert.deepEqual(qualifiedAlias.body.rows, [["blue", 6], ["red", 8]]);

    const emptyGlobal = await request(baseUrl, "/_sql", "POST", {
      query: "SELECT ROUND(AVG(score), 1) AS average_score, COALESCE(SUM(score), 0) AS total_score, COUNT(*) AS row_count FROM sql_expressions WHERE score > 100",
    });
    assert.equal(emptyGlobal.status, 200, JSON.stringify(emptyGlobal.body));
    assert.deepEqual(emptyGlobal.body.rows, [[null, 0, 0]]);

    const invalid = await request(baseUrl, "/_sql", "POST", {
      query: "SELECT score + missing_field AS result FROM sql_expressions",
    });
    assert.equal(invalid.status, 400);

    const asyncSearch = await request(baseUrl, "/_sql?format=json", "POST", {
      query: "SELECT score FROM sql_expressions ORDER BY score",
      fetch_size: 2,
      wait_for_completion_timeout: 0,
    });
    assert.equal(asyncSearch.status, 200, JSON.stringify(asyncSearch.body));
    assert.equal(typeof asyncSearch.body.id, "string");
    assert.equal(asyncSearch.body.is_running, true);
    assert.equal(asyncSearch.body.is_partial, true);
    assert.deepEqual(asyncSearch.body.rows, []);

    let asyncStatus;
    for (let attempt = 0; attempt < 20; attempt += 1) {
      asyncStatus = await request(baseUrl, `/_sql/async/status/${asyncSearch.body.id}`, "GET");
      if (!asyncStatus.body.is_running) break;
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    assert.equal(asyncStatus.status, 200, JSON.stringify(asyncStatus.body));
    assert.equal(asyncStatus.body.is_running, false);
    assert.equal(asyncStatus.body.is_partial, false);
    assert.equal(asyncStatus.body.completion_status, 200);

    const asyncResults = await request(baseUrl, `/_sql/async/${asyncSearch.body.id}`, "GET");
    assert.equal(asyncResults.status, 200, JSON.stringify(asyncResults.body));
    assert.deepEqual(asyncResults.body.rows, [[2], [3]]);
    assert.equal(asyncResults.body.is_running, false);
    assert.equal(typeof asyncResults.body.cursor, "string");
    const asyncNextPage = await request(baseUrl, "/_sql", "POST", { cursor: asyncResults.body.cursor });
    assert.equal(asyncNextPage.status, 200, JSON.stringify(asyncNextPage.body));
    assert.deepEqual(asyncNextPage.body.rows, [[4], [5]]);
    assert.equal(asyncNextPage.body.cursor, undefined);
    const deletedAsyncSearch = await request(baseUrl, `/_sql/async/delete/${asyncSearch.body.id}`, "DELETE");
    assert.deepEqual(deletedAsyncSearch.body, { acknowledged: true });

    const asyncCsv = await request(baseUrl, "/_sql?format=csv&wait_for_completion_timeout=0", "POST", {
      query: "SELECT score FROM sql_expressions",
    });
    assert.equal(asyncCsv.status, 200);
    assert.equal(asyncCsv.headers.get("Async-running"), "true");
    assert.equal(asyncCsv.headers.get("Async-partial"), "true");
    const deletedCsvSearch = await request(baseUrl, `/_sql/async/delete/${asyncCsv.headers.get("Async-ID")}`, "DELETE");
    assert.deepEqual(deletedCsvSearch.body, { acknowledged: true });

    const savedSearch = await request(baseUrl, "/_sql", "POST", {
      query: "SELECT score FROM sql_expressions ORDER BY score",
      wait_for_completion_timeout: -1,
      keep_on_completion: true,
    });
    assert.equal(savedSearch.status, 200, JSON.stringify(savedSearch.body));
    assert.equal(typeof savedSearch.body.id, "string");
    assert.equal(savedSearch.body.is_running, false);
    assert.equal(savedSearch.body.is_partial, false);
    assert.deepEqual(savedSearch.body.rows, [[2], [3], [4], [5]]);
    const deletedSavedSearch = await request(baseUrl, `/_sql/async/delete/${savedSearch.body.id}`, "DELETE");
    assert.deepEqual(deletedSavedSearch.body, { acknowledged: true });
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
