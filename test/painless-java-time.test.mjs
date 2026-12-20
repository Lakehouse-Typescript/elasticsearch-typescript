import assert from "node:assert/strict";
import test from "node:test";

import { executePainlessScript } from "../dist/core/painless.js";

test("Painless local date operations preserve ISO calendar boundaries", () => {
  assert.equal(
    executePainlessScript("def leap = LocalDate.of(2024, 2, 29); return [leap.plusYears(1), leap.plusMonths(1), leap.minusDays(1), leap.getDayOfWeek(), leap.getDayOfYear()];"),
    "[2025-02-28, 2024-03-29, 2024-02-28, THURSDAY, 60]",
  );
  assert.equal(executePainlessScript("return LocalDate.of(0, 1, 1).minusDays(1);"), "-0001-12-31");
  assert.equal(executePainlessScript("return LocalDate.of(2024, 1, 31).plus(Period.ofMonths(1));"), "2024-02-29");
  assert.equal(executePainlessScript("return LocalDate.parse('2024-02-29').with(ChronoField.YEAR, 2025);"), "2025-02-28");
  assert.equal(executePainlessScript("return LocalDate.ofEpochDay(0);"), "1970-01-01");
});

test("Painless local time arithmetic wraps while retaining nanoseconds", () => {
  assert.equal(executePainlessScript("return LocalTime.parse('23:59:59.999999999').plusNanos(1);"), "00:00");
  assert.equal(executePainlessScript("return LocalTime.of(12, 34, 56, 123456789).getNano();"), "123456789");
  assert.equal(executePainlessScript("return LocalTime.ofNanoOfDay(86399999999999).truncatedTo(ChronoUnit.MILLIS);"), "23:59:59.999");
  assert.equal(executePainlessScript("return LocalDate.parse('2024-02-29').atTime(LocalTime.of(5, 6, 7, 8));"), "2024-02-29T05:06:07.000000008");
});

test("Painless local date-time arithmetic combines calendar and elapsed-time amounts", () => {
  assert.equal(
    executePainlessScript("return LocalDateTime.parse('2024-02-29T23:59:59.999999999').plusNanos(1);"),
    "2024-03-01T00:00",
  );
  assert.equal(
    executePainlessScript("return LocalDateTime.of(2024, 1, 31, 12, 0).plus(Period.ofMonths(1)).plus(Duration.ofHours(12));"),
    "2024-03-01T00:00",
  );
  assert.equal(
    executePainlessScript("return LocalDateTime.parse('2024-03-01T00:00').minus(1, ChronoUnit.NANOS);"),
    "2024-02-29T23:59:59.999999999",
  );
});

test("Painless Duration normalizes positive and negative nanosecond values", () => {
  assert.equal(executePainlessScript("return Duration.parse('PT1.5S').plusNanos(1);"), "PT1.500000001S");
  assert.equal(executePainlessScript("return Duration.ofSeconds(-1, 500000000);"), "PT-0.5S");
  assert.equal(executePainlessScript("return Duration.parse(Duration.ofSeconds(-1, 500000000).toString());"), "PT-0.5S");
  assert.equal(executePainlessScript("return Duration.ofHours(25).toDays();"), "1");
  assert.equal(executePainlessScript("return Duration.ofNanos(-1).getSeconds();"), "-1");
  assert.equal(executePainlessScript("return Duration.ofNanos(-1).getNano();"), "999999999");
});

test("Painless Period arithmetic normalizes months and applies end-of-month rules", () => {
  assert.equal(executePainlessScript("return Period.of(1, 14, 2).normalized();"), "P2Y2M2D");
  assert.equal(executePainlessScript("return Period.parse('P2W').toString();"), "P14D");
  assert.equal(executePainlessScript("return Period.parse('P-1Y-2M-3D');"), "P-1Y-2M-3D");
  assert.equal(executePainlessScript("return Period.between(LocalDate.of(2024, 1, 31), LocalDate.of(2024, 2, 29));"), "P29D");
});

test("Painless Year, YearMonth, MonthDay, Month, and DayOfWeek values compose", () => {
  assert.equal(executePainlessScript("return [Year.isLeap(2000), Year.of(2024).atDay(60), YearMonth.of(2024, 1).plusMonths(1).atEndOfMonth(), MonthDay.of(2, 29).atYear(2023)];"), "[true, 2024-02-29, 2024-02-29, 2023-02-28]");
  assert.equal(executePainlessScript("return [Month.JANUARY.plus(2), DayOfWeek.MONDAY.plus(6)];"), "[MARCH, SUNDAY]");
  assert.equal(executePainlessScript("return Month.values().length == 12 && DayOfWeek.values().length == 7;"), "true");
});

test("Painless DateTimeFormatter supports ISO constants and common custom patterns", () => {
  assert.equal(executePainlessScript("return LocalDate.of(2024, 2, 29).format(DateTimeFormatter.ofPattern('dd MMM uuuu', Locale.ENGLISH));"), "29 Feb 2024");
  assert.equal(executePainlessScript("return LocalDate.parse('02/29/2024', DateTimeFormatter.ofPattern('MM/dd/yyyy'));"), "2024-02-29");
  assert.equal(executePainlessScript("return LocalTime.parse('11:05:07.25 PM', DateTimeFormatter.ofPattern('hh:mm:ss.SS a'));"), "23:05:07.250");
  assert.equal(executePainlessScript("return LocalDate.parse('02/29/24', DateTimeFormatter.ofPattern('MM/dd/yy'));"), "2024-02-29");
  assert.equal(executePainlessScript("return LocalTime.parse('86399999999999', DateTimeFormatter.ofPattern('N'));"), "23:59:59.999999999");
  assert.equal(executePainlessScript("return LocalDateTime.parse('2024-02-29 10:20:30.123', DateTimeFormatter.ofPattern('uuuu-MM-dd HH:mm:ss.SSS'));"), "2024-02-29T10:20:30.123");
  assert.equal(executePainlessScript("return DateTimeFormatter.ISO_LOCAL_DATE_TIME.format(LocalDateTime.parse('2024-02-29T10:20'));"), "2024-02-29T10:20");
  assert.equal(executePainlessScript("return LocalDate.of(2024, 2, 29);", { context: "aggs" }), "2024-02-29");
});

test("Painless DateTimeFormatter supports localized date and time styles", () => {
  const intl = (locale, options, date) => new Intl.DateTimeFormat(locale, { ...options, timeZone: options.timeZone ?? "UTC" }).format(date);
  assert.equal(
    executePainlessScript("return LocalDate.of(2024, 3, 31).format(DateTimeFormatter.ofLocalizedDate(FormatStyle.FULL).withLocale(Locale.US));"),
    intl("en-US", { dateStyle: "full" }, new Date(Date.UTC(2024, 2, 31))),
  );
  assert.equal(
    executePainlessScript("return LocalTime.of(3, 30).format(DateTimeFormatter.ofLocalizedTime(FormatStyle.MEDIUM));"),
    intl("en-US", { timeStyle: "medium" }, new Date(Date.UTC(1970, 0, 1, 3, 30))),
  );
  assert.equal(
    executePainlessScript("return LocalDateTime.of(2024, 3, 31, 3, 30).format(DateTimeFormatter.ofLocalizedDateTime(FormatStyle.SHORT, FormatStyle.MEDIUM).withLocale(Locale.US));"),
    intl("en-US", { dateStyle: "short", timeStyle: "medium" }, new Date(Date.UTC(2024, 2, 31, 3, 30))),
  );
  assert.equal(
    executePainlessScript("return Instant.parse('2024-03-31T01:30:00Z').format(DateTimeFormatter.ofLocalizedDateTime(FormatStyle.FULL).withZone(ZoneId.of('Europe/Berlin')));"),
    intl("en-US", { dateStyle: "full", timeStyle: "full", timeZone: "Europe/Berlin" }, new Date("2024-03-31T01:30:00Z")),
  );
  assert.equal(
    executePainlessScript("return LocalDate.of(2024, 3, 31).format(DateTimeFormatter.ofLocalizedDate(FormatStyle.FULL).withLocale(Locale.GERMANY));"),
    intl("de-DE", { dateStyle: "full" }, new Date(Date.UTC(2024, 2, 31))),
  );
  assert.equal(
    executePainlessScript("return DateTimeFormatter.ofLocalizedDate(FormatStyle.SHORT).equals(DateTimeFormatter.ofLocalizedDate(FormatStyle.MEDIUM));"),
    "false",
  );
  assert.throws(
    () => executePainlessScript("return LocalTime.of(3, 30).format(DateTimeFormatter.ofLocalizedTime(FormatStyle.FULL));"),
    /DateTimeException.*requires a zone/,
  );
  assert.throws(
    () => executePainlessScript("return Instant.parse('2024-03-31T01:30:00Z').format(DateTimeFormatter.ofLocalizedDate(FormatStyle.FULL));"),
    /DateTimeException.*requires a zone/,
  );
});

test("Painless local date-time values reject invalid ISO components", () => {
  assert.throws(() => executePainlessScript("return LocalDate.of(2023, 2, 29);"), /invalid date/);
  assert.throws(() => executePainlessScript("return LocalTime.of(24, 0);"), /HourOfDay/);
  assert.throws(() => executePainlessScript("return LocalDateTime.parse('2024-02-29 12:00');"), /invalid ISO local date-time/);
});

test("Painless Clock supports fixed, offset, and tick clocks", () => {
  assert.equal(
    executePainlessScript("def clock = Clock.fixed(Instant.parse('1969-12-31T23:59:59.999999999Z'), ZoneOffset.UTC); return [clock.instant(), clock.millis(), clock.getZone()];"),
    "[1969-12-31T23:59:59.999999999Z, -1, Z]",
  );
  assert.equal(
    executePainlessScript("def base = Clock.fixed(Instant.parse('1970-01-01T00:00:00.123456789Z'), ZoneId.of('Europe/Berlin')); def offset = Clock.offset(base, Duration.ofSeconds(2, 3)); return [offset.instant(), offset.millis(), offset.getZone()];"),
    "[1970-01-01T00:00:02.123456792Z, 2123, Europe/Berlin]",
  );
  assert.equal(
    executePainlessScript("def base = Clock.fixed(Instant.parse('1969-12-31T23:59:59.9Z'), ZoneOffset.UTC); return Clock.tick(base, Duration.ofSeconds(1)).instant();"),
    "1969-12-31T23:59:59Z",
  );
});
