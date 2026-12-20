import assert from "node:assert/strict";
import test from "node:test";

import { executePainlessScript } from "../dist/core/painless.js";

test("Painless ZoneOffset and ZoneId expose Java-style IDs and aliases", () => {
  assert.equal(
    executePainlessScript("return [ZoneOffset.UTC, ZoneOffset.ofHoursMinutes(5, 30), ZoneOffset.of('-03:30').getTotalSeconds(), ZoneId.of('UTC').normalized()];"),
    "[Z, +05:30, -12600, Z]",
  );
  assert.equal(executePainlessScript("return ZoneId.of('CST', ZoneId.SHORT_IDS);"), "America/Chicago");
  assert.equal(executePainlessScript("return ZoneId.getAvailableZoneIds().contains('Europe/Berlin') && ZoneId.getAvailableZoneIds().size() > 500;"), "true");
});

test("Painless ZonedDateTime resolves IANA gaps and overlaps", () => {
  assert.equal(
    executePainlessScript("return LocalDateTime.parse('2024-03-31T02:30').atZone(ZoneId.of('Europe/Berlin'));"),
    "2024-03-31T03:30+02:00[Europe/Berlin]",
  );
  assert.equal(
    executePainlessScript("return ZonedDateTime.of(LocalDateTime.parse('2024-10-27T02:30'), ZoneId.of('Europe/Berlin'));"),
    "2024-10-27T02:30+02:00[Europe/Berlin]",
  );
  assert.equal(
    executePainlessScript("return ZonedDateTime.of(LocalDateTime.parse('2024-10-27T02:30'), ZoneId.of('Europe/Berlin')).withLaterOffsetAtOverlap();"),
    "2024-10-27T02:30+01:00[Europe/Berlin]",
  );
});

test("Painless ZonedDateTime distinguishes calendar days from elapsed hours", () => {
  assert.equal(
    executePainlessScript("def start = ZonedDateTime.of(LocalDateTime.parse('2024-03-30T12:00'), ZoneId.of('Europe/Berlin')); return [start.plusDays(1), start.plusHours(24)];"),
    "[2024-03-31T12:00+02:00[Europe/Berlin], 2024-03-31T13:00+02:00[Europe/Berlin]]",
  );
  assert.equal(
    executePainlessScript("return LocalDate.parse('2024-03-31').atStartOfDay(ZoneId.of('Europe/Berlin'));"),
    "2024-03-31T00:00+01:00[Europe/Berlin]",
  );
});

test("Painless Instant preserves nanoseconds and converts through zones", () => {
  assert.equal(
    executePainlessScript("def instant = Instant.parse('2024-03-31T01:30:00.123456789Z'); return [instant, instant.plusNanos(1), instant.atZone(ZoneId.of('Europe/Berlin'))];"),
    "[2024-03-31T01:30:00.123456789Z, 2024-03-31T01:30:00.123456790Z, 2024-03-31T03:30:00.123456789+02:00[Europe/Berlin]]",
  );
  assert.equal(executePainlessScript("return Duration.between(Instant.EPOCH, Instant.ofEpochSecond(2, 3));"), "PT2.000000003S");
  assert.equal(executePainlessScript("return [Instant.MIN, Instant.MAX];"), "[-1000000000-01-01T00:00:00Z, +1000000000-12-31T23:59:59.999999999Z]");
});

test("Painless ZoneRules report daylight-saving transitions", () => {
  assert.equal(
    executePainlessScript("def rules = ZoneId.of('Europe/Berlin').getRules(); def gap = LocalDateTime.parse('2024-03-31T02:30'); def transition = rules.getTransition(gap); return [rules.getValidOffsets(gap), transition.isGap(), transition.getDuration(), rules.getOffset(Instant.parse('2024-07-01T00:00:00Z')), rules.isDaylightSavings(Instant.parse('2024-07-01T00:00:00Z'))];"),
    "[[], true, PT1H, +02:00, true]",
  );
  assert.equal(executePainlessScript("return ZoneRulesProvider.getVersions('Europe/Berlin').keySet().size() > 0;"), "true");
});

test("Painless ZoneRules separate historical transitions from recurring rules", () => {
  assert.equal(
    executePainlessScript("def berlin = ZoneId.of('Europe/Berlin').getRules(); def newYork = ZoneId.of('America/New_York').getRules(); def kolkata = ZoneId.of('Asia/Kolkata').getRules(); def apia = ZoneId.of('Pacific/Apia').getRules(); def rule = berlin.getTransitionRules().get(0); return [berlin.getTransitions().size(), berlin.getTransitions().get(berlin.getTransitions().size() - 1), newYork.getTransitions().size(), kolkata.getTransitions().size(), apia.getTransitions().size(), rule.getMonth(), rule.getDayOfMonthIndicator(), rule.getDayOfWeek(), rule.getLocalTime(), rule.getTimeDefinition().getValue(), rule.createTransition(2024)];"),
    "[63, Transition[Overlap at 1997-10-26T03:00+02:00 to +01:00], 177, 7, 26, MARCH, 25, SUNDAY, 01:00, UTC, Transition[Gap at 2024-03-31T02:00+01:00 to +02:00]]",
  );
  assert.equal(
    executePainlessScript("def rules = ZoneId.of('Australia/Sydney').getRules(); def transitionRule = rules.getTransitionRules().get(0); return [rules.getTransitions().size(), rules.getTransitions().get(rules.getTransitions().size() - 1), transitionRule.getMonth(), transitionRule.getDayOfMonthIndicator(), transitionRule.getTimeDefinition().getValue(), transitionRule.createTransition(2024)];"),
    "[86, Transition[Gap at 2009-10-04T02:00+10:00 to +11:00], APRIL, 1, STANDARD, Transition[Overlap at 2024-04-07T03:00+11:00 to +10:00]]",
  );
});

test("Painless DateTimeFormatter.withZone formats instants in the selected zone", () => {
  assert.equal(
    executePainlessScript("def formatter = DateTimeFormatter.ofPattern('uuuu-MM-dd HH:mm XXX VV').withZone(ZoneId.of('Europe/Berlin')); def instant = Instant.parse('2024-03-31T01:30:00Z'); return [formatter.format(instant), DateTimeFormatter.ISO_ZONED_DATE_TIME.withZone(ZoneId.of('Europe/Berlin')).format(instant), DateTimeFormatter.ISO_INSTANT.withZone(ZoneId.of('Europe/Berlin')).format(instant), formatter.withLocale(Locale.US).getZone(), formatter.withZone(null).getZone() == null];"),
    "[2024-03-31 03:30 +02:00 Europe/Berlin, 2024-03-31T03:30:00+02:00[Europe/Berlin], 2024-03-31T01:30:00Z, Europe/Berlin, true]",
  );
  assert.equal(executePainlessScript("return DateTimeFormatter.ISO_DATE.format(LocalDate.parse('2024-03-31'));"), "2024-03-31");
  assert.equal(executePainlessScript("return DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.parse('2024-03-31T03:30+02:00[Europe/Berlin]'));"), "2024-03-31T03:30:00+02:00");
});

test("Painless zoned values use DateTimeFormatter zone patterns", () => {
  assert.equal(
    executePainlessScript("def value = LocalDateTime.parse('2024-03-31T02:30').atZone(ZoneId.of('Europe/Berlin')); return value.format(DateTimeFormatter.ofPattern('uuuu-MM-dd HH:mm XXX VV'));"),
    "2024-03-31 03:30 +02:00 Europe/Berlin",
  );
  assert.equal(
    executePainlessScript("return ZonedDateTime.parse('2024-03-31T03:30+02:00[Europe/Berlin]');"),
    "2024-03-31T03:30+02:00[Europe/Berlin]",
  );
});
