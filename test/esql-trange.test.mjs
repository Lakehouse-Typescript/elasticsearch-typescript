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

test("ES|QL TRANGE filters fixed and relative windows with timezone and nanosecond precision", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-esql-trange-"));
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

    const created = await request(baseUrl, "/trange-events", "PUT", {
      mappings: { properties: { "@timestamp": { type: "date_nanos" }, id: { type: "keyword" } } },
    });
    assert.equal(created.status, 200, JSON.stringify(created.body));

    const millisCreated = await request(baseUrl, "/trange-millis", "PUT", {
      mappings: { properties: { "@timestamp": { type: "date" }, id: { type: "keyword" } } },
    });
    assert.equal(millisCreated.status, 200, JSON.stringify(millisCreated.body));
    for (const [id, timestamp] of [
      ["start", "2024-01-01T00:00:00.001Z"],
      ["inside", "2024-01-01T00:00:00.002Z"],
      ["end", "2024-01-01T00:00:00.003Z"],
    ]) {
      const indexed = await request(baseUrl, `/trange-millis/_doc/${id}?refresh=true`, "PUT", { "@timestamp": timestamp, id });
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }
    const millisBounds = await request(baseUrl, "/_query", "POST", {
      query: 'FROM trange-millis | WHERE TRANGE(TO_DATETIME("2024-01-01T00:00:00.001Z"), TO_DATETIME("2024-01-01T00:00:00.003Z")) | KEEP id | SORT id',
    });
    assert.equal(millisBounds.status, 200, JSON.stringify(millisBounds.body));
    assert.deepEqual(millisBounds.body.values, [["end"], ["inside"]]);
    const nanosAgainstMillis = await request(baseUrl, "/_query", "POST", {
      query: 'FROM trange-millis | WHERE TRANGE(TO_DATE_NANOS("2024-01-01T00:00:00.001000001Z"), TO_DATE_NANOS("2024-01-01T00:00:00.003000001Z")) | KEEP id | SORT id',
    });
    assert.equal(nanosAgainstMillis.status, 200, JSON.stringify(nanosAgainstMillis.body));
    assert.deepEqual(nanosAgainstMillis.body.values, [["end"], ["inside"]]);

    const timestamps = [
      "2024-01-01T00:00:00.000000000Z",
      "2024-01-01T00:00:00.000000001Z",
      "2024-01-01T00:00:00.000000002Z",
      "2024-01-01T00:00:00.000000003Z",
      "2024-01-01T00:00:00.000000004Z",
      "2024-01-01T00:00:00.000000005Z",
      "2024-01-01T00:00:00.001000000Z",
      "2024-01-01T00:00:00.002000000Z",
      "2024-01-01T00:00:00.003000000Z",
      "2024-01-01T00:00:00.004000000Z",
    ];
    for (const [position, timestamp] of timestamps.entries()) {
      const indexed = await request(baseUrl, `/trange-events/_doc/${position + 1}?refresh=true`, "PUT", {
        "@timestamp": timestamp,
        id: String(position + 1),
      });
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }

    const nanos = await request(baseUrl, "/_query", "POST", {
      query: 'FROM trange-events | WHERE TRANGE(TO_DATE_NANOS("2024-01-01T00:00:00.000000001Z"), TO_DATE_NANOS("2024-01-01T00:00:00.000000004Z")) | KEEP id | SORT id',
    });
    assert.equal(nanos.status, 200, JSON.stringify(nanos.body));
    assert.deepEqual(nanos.body.values, [["3"], ["4"], ["5"]]);

    const dateBounds = await request(baseUrl, "/_query", "POST", {
      query: 'FROM trange-events | WHERE TRANGE(TO_DATETIME("2024-01-01T00:00:00.001Z"), TO_DATETIME("2024-01-01T00:00:00.003Z")) | KEEP id | SORT id',
    });
    assert.equal(dateBounds.status, 200, JSON.stringify(dateBounds.body));
    assert.deepEqual(dateBounds.body.values, [["8"], ["9"]]);

    const keywordBounds = await request(baseUrl, "/_query", "POST", {
      query: 'FROM trange-events | WHERE TRANGE("2024-01-01T00:00:00.001Z", "2024-01-01T00:00:00.003Z") | KEEP id | SORT id',
    });
    assert.equal(keywordBounds.status, 200, JSON.stringify(keywordBounds.body));
    assert.deepEqual(keywordBounds.body.values, [["8"], ["9"]]);

    const longBounds = await request(baseUrl, "/_query", "POST", {
      query: "FROM trange-events | WHERE TRANGE(1704067200001, 1704067200003) | KEEP id | SORT id",
    });
    assert.equal(longBounds.status, 200, JSON.stringify(longBounds.body));
    assert.deepEqual(longBounds.body.values, [["8"], ["9"]]);

    const timezone = await request(baseUrl, "/_query", "POST", {
      time_zone: "+01:00",
      query: 'FROM trange-events | WHERE TRANGE("2024-01-01T01:00:00.001", "2024-01-01T01:00:00.003") | KEEP id | SORT id',
    });
    assert.equal(timezone.status, 200, JSON.stringify(timezone.body));
    assert.deepEqual(timezone.body.values, [["8"], ["9"]]);

    const settingsTimezone = await request(baseUrl, "/_query", "POST", {
      settings: { time_zone: "+01:00" },
      query: 'FROM trange-events | WHERE TRANGE("2024-01-01T01:00:00.001", "2024-01-01T01:00:00.003") | KEEP id | SORT id',
    });
    assert.equal(settingsTimezone.status, 200, JSON.stringify(settingsTimezone.body));
    assert.deepEqual(settingsTimezone.body.values, [["8"], ["9"]]);

    const directive = await request(baseUrl, "/_query", "POST", {
      time_zone: "UTC",
      query: 'SET time_zone = "+01:00"; FROM trange-events | WHERE TRANGE("2024-01-01T01:00:00.001", "2024-01-01T01:00:00.003") | KEEP id | SORT id',
    });
    assert.equal(directive.status, 200, JSON.stringify(directive.body));
    assert.deepEqual(directive.body.values, [["8"], ["9"]]);
    const conflictingSettings = await request(baseUrl, "/_query", "POST", {
      time_zone: "UTC",
      settings: { time_zone: "Europe/Paris" },
      query: "ROW value = 1",
    });
    assert.equal(conflictingSettings.status, 400);
    const invalidTimezone = await request(baseUrl, "/_query", "POST", {
      time_zone: "Not/A_Timezone",
      query: "ROW value = 1",
    });
    assert.equal(invalidTimezone.status, 400);

    const spans = await request(baseUrl, "/_query", "POST", {
      query: 'ROW period = TO_DATEPERIOD("1 month"), duration = TO_TIMEDURATION("1h"), cast_period = "2 days"::DATE_PERIOD, nanos = TO_DATE_NANOS("2024-01-01T00:00:00.123456789Z"), tiny_nanos = TO_DATE_NANOS(1)',
    });
    assert.equal(spans.status, 200, JSON.stringify(spans.body));
    assert.deepEqual(spans.body.values, [[
      "1 month", "1 hour", "2 days", "2024-01-01T00:00:00.123456789Z", "1970-01-01T00:00:00.000000001Z",
    ]]);
    assert.deepEqual(spans.body.columns.map((column) => column.type), ["date_period", "time_duration", "date_period", "date_nanos", "date_nanos"]);

    const timezoneOutput = await request(baseUrl, "/_query", "POST", {
      time_zone: "+01:00",
      query: 'ROW date = TO_DATETIME("2024-01-01T01:00:00"), nanos = TO_DATE_NANOS("2024-01-01T01:00:00.123456789"), range = TO_DATE_RANGE("2024-01-01T00:00:00Z..2024-01-01T01:00:00Z")',
    });
    assert.equal(timezoneOutput.status, 200, JSON.stringify(timezoneOutput.body));
    assert.deepEqual(timezoneOutput.body.values, [[
      "2024-01-01T01:00:00.000+01:00",
      "2024-01-01T01:00:00.123456789+01:00",
      "2024-01-01T01:00:00.000+01:00..2024-01-01T02:00:00.000+01:00",
    ]]);
    const mappedTimezoneOutput = await request(baseUrl, "/_query", "POST", {
      time_zone: "+01:00",
      query: "FROM trange-events | KEEP @timestamp | LIMIT 1",
    });
    assert.equal(mappedTimezoneOutput.status, 200, JSON.stringify(mappedTimezoneOutput.body));
    assert.deepEqual(mappedTimezoneOutput.body.values, [["2024-01-01T01:00:00.000000000+01:00"]]);
    const directiveOutput = await request(baseUrl, "/_query", "POST", {
      time_zone: "UTC",
      query: 'SET time_zone = "+01:00"; ROW date = TO_DATETIME("2024-01-01T01:00:00")',
    });
    assert.equal(directiveOutput.status, 200, JSON.stringify(directiveOutput.body));
    assert.deepEqual(directiveOutput.body.values, [["2024-01-01T01:00:00.000+01:00"]]);

    const relativeStart = Date.now() - 30 * 60_000;
    const recentDocument = await request(baseUrl, "/trange-events/_doc/recent?refresh=true", "PUT", {
      "@timestamp": new Date(relativeStart).toISOString(),
      id: "recent",
    });
    assert.equal(recentDocument.status, 201, JSON.stringify(recentDocument.body));
    const recent = await request(baseUrl, "/_query", "POST", {
      query: "FROM trange-events | WHERE TRANGE(1 hour) | KEEP id",
    });
    assert.equal(recent.status, 200, JSON.stringify(recent.body));
    assert.deepEqual(recent.body.values, [["recent"]]);
    const recentShort = await request(baseUrl, "/_query", "POST", {
      query: "FROM trange-events | WHERE TRANGE(1h) | KEEP id",
    });
    assert.equal(recentShort.status, 200, JSON.stringify(recentShort.body));
    assert.deepEqual(recentShort.body.values, [["recent"]]);

    const calendarEvents = [
      ["cal-before", "2024-03-30T10:30:00.000000000Z"],
      ["cal-start", "2024-03-30T11:00:00.000000000Z"],
      ["cal-after", "2024-03-30T11:30:00.000000000Z"],
      ["month-before", "2024-02-29T10:30:00.000000000Z"],
      ["month-start", "2024-02-29T11:00:00.000000000Z"],
      ["month-after", "2024-02-29T11:30:00.000000000Z"],
    ];
    for (const [id, timestamp] of calendarEvents) {
      const indexed = await request(baseUrl, `/trange-events/_doc/${id}?refresh=true`, "PUT", { "@timestamp": timestamp, id });
      assert.equal(indexed.status, 201, JSON.stringify(indexed.body));
    }
    const originalDateNow = Date.now;
    Date.now = () => Date.parse("2024-03-31T10:00:00.000Z");
    try {
      const calendarDay = await request(baseUrl, "/_query", "POST", {
        query: 'SET time_zone = "Europe/Paris"; FROM trange-events | WHERE TRANGE(1 day) | KEEP id | SORT id',
      });
      assert.equal(calendarDay.status, 200, JSON.stringify(calendarDay.body));
      assert.deepEqual(calendarDay.body.values, [["cal-after"]]);
      const fixedDuration = await request(baseUrl, "/_query", "POST", {
        query: 'SET time_zone = "Europe/Paris"; FROM trange-events | WHERE TRANGE(24 hours) | KEEP id | SORT id',
      });
      assert.equal(fixedDuration.status, 200, JSON.stringify(fixedDuration.body));
      assert.deepEqual(fixedDuration.body.values, [["cal-after"], ["cal-before"], ["cal-start"]]);
      const calendarMonth = await request(baseUrl, "/_query", "POST", {
        query: 'SET time_zone = "Europe/Paris"; FROM trange-events | WHERE TRANGE(1 month) | KEEP id | SORT id',
      });
      assert.equal(calendarMonth.status, 200, JSON.stringify(calendarMonth.body));
      assert.deepEqual(calendarMonth.body.values, [["cal-after"], ["cal-before"], ["cal-start"], ["month-after"]]);
    } finally {
      Date.now = originalDateNow;
    }

    const invalidSpan = await request(baseUrl, "/_query", "POST", {
      query: 'ROW valid = TO_TIMEDURATION("1 day")',
    });
    assert.equal(invalidSpan.status, 400);
    const invalidRange = await request(baseUrl, "/_query", "POST", {
      query: 'FROM trange-events | WHERE TRANGE(TO_DATE_NANOS("2024-01-01T00:00:00.000000004Z"), TO_DATE_NANOS("2024-01-01T00:00:00.000000001Z"))',
    });
    assert.equal(invalidRange.status, 400);
    const plainIndex = await request(baseUrl, "/plain-events", "PUT", { mappings: { properties: { message: { type: "keyword" } } } });
    assert.equal(plainIndex.status, 200, JSON.stringify(plainIndex.body));
    const missingTimestamp = await request(baseUrl, "/_query", "POST", {
      query: 'FROM plain-events | WHERE TRANGE(TO_DATEPERIOD("1 day"))',
    });
    assert.equal(missingTimestamp.status, 400);
  } finally {
    await close(server);
    await rm(dataPath, { recursive: true, force: true });
  }
});
