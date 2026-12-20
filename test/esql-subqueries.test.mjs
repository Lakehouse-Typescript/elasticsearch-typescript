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

async function esql(baseUrl, query) {
  return request(baseUrl, "/_query", "POST", { query });
}

test("ES|QL subqueries work in IN expressions and FROM sources", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-subquery-"));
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
    const baseUrl = `http://127.0.0.1:${server.address().port}`;
    for (const [name, properties] of [
      ["esql-subquery-people", {
        emp_no: { type: "integer" },
        salary: { type: "integer" },
        gender: { type: "keyword" },
      }],
      ["esql-subquery-empty", {
        emp_no: { type: "integer" },
        salary: { type: "integer" },
        gender: { type: "keyword" },
      }],
      ["esql-subquery-extra", { tag: { type: "keyword" } }],
    ]) {
      const created = await request(baseUrl, `/${name}`, "PUT", { mappings: { properties } });
      assert.equal(created.status, 200, JSON.stringify(created.body));
    }
    for (const [id, emp_no, salary, gender] of [
      ["1", 1, 50_000, "M"],
      ["2", 2, 80_000, "F"],
      ["3", 3, 90_000, "F"],
    ]) {
      const indexed = await request(baseUrl, `/esql-subquery-people/_doc/${id}?refresh=true`, "PUT", { emp_no, salary, gender });
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }
    const extra = await request(baseUrl, "/esql-subquery-extra/_doc/one?refresh=true", "PUT", { tag: "extra" });
    assert.equal(extra.status, 201, JSON.stringify(extra.body));

    const filtered = await esql(baseUrl, `FROM esql-subquery-people
      | WHERE emp_no IN (FROM esql-subquery-people | WHERE salary > 70000 | KEEP emp_no)
      | SORT emp_no
      | KEEP emp_no`);
    assert.equal(filtered.status, 200, JSON.stringify(filtered.body));
    assert.deepEqual(filtered.body.values, [[2], [3]]);

    const excludedAndEvaluated = await esql(baseUrl, `FROM esql-subquery-people
      | EVAL employee_id = emp_no, is_female = employee_id IN (FROM esql-subquery-people | WHERE gender == "F" | KEEP emp_no), is_other = employee_id NOT IN (FROM esql-subquery-people | WHERE gender == "F" | KEEP emp_no)
      | SORT emp_no
      | KEEP emp_no, is_female, is_other`);
    assert.equal(excludedAndEvaluated.status, 200, JSON.stringify(excludedAndEvaluated.body));
    assert.deepEqual(excludedAndEvaluated.body.values, [[1, false, true], [2, true, false], [3, true, false]]);

    const tuples = await esql(baseUrl, `FROM esql-subquery-people
      | WHERE (emp_no, salary) IN (FROM esql-subquery-people | WHERE gender == "F" | KEEP emp_no, salary)
      | SORT emp_no
      | KEEP emp_no, salary`);
    assert.equal(tuples.status, 200, JSON.stringify(tuples.body));
    assert.deepEqual(tuples.body.values, [[2, 80_000], [3, 90_000]]);

    const nested = await esql(baseUrl, `FROM esql-subquery-people
      | WHERE emp_no IN (FROM esql-subquery-people | WHERE emp_no IN (FROM esql-subquery-people | WHERE gender == "F" | KEEP emp_no) | KEEP emp_no)
      | SORT emp_no
      | KEEP emp_no`);
    assert.equal(nested.status, 200, JSON.stringify(nested.body));
    assert.deepEqual(nested.body.values, [[2], [3]]);

    const aggregateFilter = await esql(baseUrl, `FROM esql-subquery-people
      | STATS matching = COUNT(*) WHERE emp_no IN (FROM esql-subquery-people | WHERE gender == "F" | KEEP emp_no), total = COUNT(*)`);
    assert.equal(aggregateFilter.status, 200, JSON.stringify(aggregateFilter.body));
    assert.deepEqual(aggregateFilter.body.values, [[2, 3]]);

    const inlineAggregateFilter = await esql(baseUrl, `FROM esql-subquery-people
      | INLINE STATS matching = COUNT(*) WHERE emp_no IN (FROM esql-subquery-people | WHERE gender == "F" | KEEP emp_no)
      | SORT emp_no
      | KEEP emp_no, matching`);
    assert.equal(inlineAggregateFilter.status, 200, JSON.stringify(inlineAggregateFilter.body));
    assert.deepEqual(inlineAggregateFilter.body.values, [[1, 2], [2, 2], [3, 2]]);

    const union = await esql(baseUrl, `FROM
        (FROM esql-subquery-people | WHERE emp_no == 1 | KEEP emp_no),
        (ROW tag = "synthetic" | EVAL emp_no = 4)
      | SORT emp_no`);
    assert.equal(union.status, 200, JSON.stringify(union.body));
    assert.deepEqual(union.body.columns.map((column) => column.name), ["emp_no", "tag"]);
    assert.deepEqual(union.body.values, [[1, null], [4, "synthetic"]]);

    const nestedFrom = await esql(baseUrl, `FROM (FROM (FROM esql-subquery-people | WHERE emp_no == 2) | KEEP emp_no)
      | KEEP emp_no`);
    assert.equal(nestedFrom.status, 200, JSON.stringify(nestedFrom.body));
    assert.deepEqual(nestedFrom.body.values, [[2]]);

    const rowSource = await esql(baseUrl, `ROW emp_no = [1, 2, 99]
      | MV_EXPAND emp_no
      | WHERE emp_no IN (FROM esql-subquery-people | KEEP emp_no)
      | SORT emp_no`);
    assert.equal(rowSource.status, 200, JSON.stringify(rowSource.body));
    assert.deepEqual(rowSource.body.values, [[1], [2]]);

    const consistentQueryTime = await esql(baseUrl, `ROW outer_now = NOW()
      | EVAL same_time = outer_now IN (ROW nested_now = NOW() | KEEP nested_now)`);
    assert.equal(consistentQueryTime.status, 200, JSON.stringify(consistentQueryTime.body));
    assert.deepEqual(consistentQueryTime.body.values[0][1], true);

    const fromMetadata = await esql(baseUrl, `FROM (FROM esql-subquery-people | KEEP emp_no) METADATA _class, _name
      | SORT emp_no
      | KEEP emp_no, _class, _name
      | LIMIT 1`);
    assert.equal(fromMetadata.status, 200, JSON.stringify(fromMetadata.body));
    assert.deepEqual(fromMetadata.body.values, [[1, "subquery", null]]);

    const mixed = await esql(baseUrl, `FROM esql-subquery-people,
        (FROM esql-subquery-extra METADATA _index | KEEP tag, _index)
      | WHERE tag IS NOT NULL
      | KEEP tag, _index`);
    assert.equal(mixed.status, 200, JSON.stringify(mixed.body));
    assert.deepEqual(mixed.body.values, [["extra", "esql-subquery-extra"]]);

    const wrongColumnCount = await esql(baseUrl, `FROM esql-subquery-people
      | WHERE emp_no IN (FROM esql-subquery-people | KEEP emp_no, salary)`);
    assert.equal(wrongColumnCount.status, 400, JSON.stringify(wrongColumnCount.body));
    assert.match(wrongColumnCount.body.error.reason, /returned \[2\] columns/);

    const emptyWrongColumnCount = await esql(baseUrl, `FROM esql-subquery-empty
      | WHERE emp_no IN (FROM esql-subquery-people | KEEP emp_no, salary)`);
    assert.equal(emptyWrongColumnCount.status, 400, JSON.stringify(emptyWrongColumnCount.body));
    assert.match(emptyWrongColumnCount.body.error.reason, /returned \[2\] columns/);

    const incompatibleType = await esql(baseUrl, `FROM esql-subquery-people
      | WHERE emp_no IN (FROM esql-subquery-extra | KEEP tag)`);
    assert.equal(incompatibleType.status, 400, JSON.stringify(incompatibleType.body));
    assert.match(incompatibleType.body.error.reason, /incompatible types/);

    const unsupportedContext = await esql(baseUrl, `FROM esql-subquery-people
      | SORT emp_no IN (FROM esql-subquery-people | KEEP emp_no)`);
    assert.equal(unsupportedContext.status, 400, JSON.stringify(unsupportedContext.body));
    assert.match(unsupportedContext.body.error.reason, /not supported in \[SORT\]/);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
