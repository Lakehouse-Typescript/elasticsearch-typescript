import assert from "node:assert/strict";
import test from "node:test";
import { tableFromIPC } from "arrow-typescript";

import { createElasticsearchTestServer } from "../dist/testing/index.js";

async function fixture(t) {
  const server = await createElasticsearchTestServer();
  t.after(() => server.close());
  return async (path, body, status = 200) => {
    const bulk = typeof body === "string";
    const response = await fetch(server.url + path, {
      method: path === "/events" ? "PUT" : "POST",
      headers: { "content-type": bulk ? "application/x-ndjson" : "application/json" },
      body: bulk ? body : JSON.stringify(body),
    });
    if (response.status !== status) assert.fail(`${path} returned ${response.status}: ${await response.text()}`);
    if (response.ok && path.endsWith("format=arrow")) return tableFromIPC(new Uint8Array(await response.arrayBuffer()));
    return JSON.parse(await response.text(), (_, value, context) =>
      typeof value === "number" && Number.isInteger(value) && !Number.isSafeInteger(value) ? BigInt(context.source) : value);
  };
}

async function both(request, query, expected) {
  const { values, columns } = await request("/_query", { query });
  assert.deepEqual(values, expected, query);
  const table = await request("/_query?format=arrow", { query });
  const arrowValue = (value, type) => Array.isArray(value) ? value.map((item) => arrowValue(item, type))
    : value !== null && (type === "long" || type === "unsigned_long") ? BigInt(value) : value;
  assert.deepEqual(table.toArray().map((row) => columns.map(({ name }) => row[name])),
    expected.map((row) => row.map((value, i) => arrowValue(value, columns[i].type))), query);
}

test("ES|QL uses exact mapped longs for ordering, grouping and literal comparisons", async (t) => {
  const request = await fixture(t);
  const long = { type: "long" };
  await request("/events", { mappings: { properties: {
    seq: { type: "integer" }, id: long, numeric: long, label: { type: "keyword" },
    at_ns: long, counters: long, external: { type: "unsigned_long" }, detail: { properties: { id: long } },
  } } });
  const ids = [-9223372036854775808n, 9223372036854775807n, -9007199254740993n, -1, 0, 1, 9007199254740992n, 9007199254740993n];
  const now = 1798550000000000000n;
  const max = 18446744073709551615n;
  const body = ids.map((id, seq) =>
    `{"index":{"_id":"${seq}"}}\n{"seq":${seq},"id":"${id}","numeric":${id},"detail":{"id":${id}},` +
    `"at_ns":${now + BigInt(seq)},"label":"${id}","counters":[${id},0,"9007199254740993"],"external":${max - BigInt(seq)}}\n`).join("");
  const { errors, items } = await request("/events/_bulk?refresh=true", body);
  assert.equal(errors, false, JSON.stringify(items));
  const sorted = [...ids].sort((a, b) => a < b ? -1 : a > b ? 1 : 0);
  await both(request, "FROM events | SORT id | KEEP id,numeric,detail.id", sorted.map((id) => [id, id, id]));
  await both(request, "FROM events | WHERE id IN (9007199254740993, -9007199254740993) | SORT seq | KEEP seq,id", [[2, ids[2]], [7, ids[7]]]);
  await both(request, "FROM events | WHERE numeric == 9007199254740993 | KEEP seq,counters", [[7, [ids[7], 0, ids[7]]]]);
  await both(request, "FROM events | WHERE at_ns == 1798550000000000001 | KEEP seq,at_ns", [[1, now + 1n]]);
  await both(request, "FROM events | WHERE id == -9223372036854775808 | KEEP seq,id", [[0, ids[0]]]);
  await both(request, "FROM events | WHERE external == 18446744073709551615 | KEEP seq,external", [[0, max]]);
  await both(request, "FROM events | STATS lo=MIN(id), hi=MAX(numeric)", [[ids[0], ids[1]]]);
  await both(request, "FROM events | STATS n=COUNT(*) BY id | SORT id", sorted.map((id) => [1, id]));
  await both(request, "FROM events | EVAL text=TO_STRING(id), parsed=TO_LONG(label) | SORT seq | KEEP text,parsed",
    ids.map((id) => [String(id), id]));
  await both(request, "FROM events | SORT label | KEEP label", ids.map(String).sort().map((id) => [id]));
});

test("ES|QL signed casts preserve decimal digits up to the endpoints and check bounds in both formats", async (t) => {
  const request = await fixture(t);
  await both(request, "ROW lo=-9223372036854775808, hi=+9223372036854775807, next=9007199254740993",
    [[-9223372036854775808n, 9223372036854775807n, 9007199254740993n]]);
  await both(request, 'ROW a=TO_LONG("000090071992547409939E-1"), b=TO_LONG("-9223372036854775808.5"), c=TO_LONG("4.7")',
    [[9007199254740993n, -9223372036854775808n, 4]]);
  await both(request, 'ROW a=TO_LONG("-9223372036854775809"), b=TO_LONG("9223372036854775808"), c=TO_LONG("bad")',
    [[null, null, null]]);
  for (const literal of ["-9223372036854775809", "18446744073709551616"]) {
    for (const path of ["/_query", "/_query?format=arrow"]) await request(path, { query: "ROW id=" + literal }, 400);
  }
});

test("nested long validation consumes the root number tokens once in document order", async (t) => {
  const request = await fixture(t);
  await request("/events", { mappings: { properties: { detail: { properties: { id: { type: "long" } } } } } });
  const bulk = [
    '{"index":{"_id":"good"}}', '{"detail":[{"id":0},{"id":["15",9223372036854775807]},{"id":-9223372036854775808}]}',
    '{"index":{"_id":"bad"}}', '{"detail":[{"id":9223372036854775807},{"id":9223372036854775808}]}',
    '{"index":{"_id":"dotted"}}', '{"detail.id":9223372036854775807}',
  ];
  const result = await request("/events/_bulk?refresh=true", bulk.join("\n") + "\n");
  assert.deepEqual(result.items.map(({ index }) => index.status), [201, 400, 201]);
});
