import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import {
  configuredRemoteClusters,
  normalizeRemoteClusterSetting,
} from "../dist/core/remote-clusters.js";
import {
  DEFAULT_TRANSPORT_SETTINGS,
  loadTransportSettings,
  parseTransportPingSchedule,
  parseTransportSettings,
} from "../dist/core/transport-settings.js";

test("transport ping schedules parse documented time units and the disabled value", () => {
  assert.equal(parseTransportPingSchedule(-1), -1);
  assert.equal(parseTransportPingSchedule("-1"), -1);
  assert.equal(parseTransportPingSchedule("1nanos"), 1);
  assert.equal(parseTransportPingSchedule("1micros"), 1);
  assert.equal(parseTransportPingSchedule("5ms"), 5);
  assert.equal(parseTransportPingSchedule("2s"), 2_000);
  assert.equal(parseTransportPingSchedule("2m"), 120_000);
  assert.equal(parseTransportPingSchedule("2h"), 7_200_000);
  assert.equal(parseTransportPingSchedule("1d"), 86_400_000);
  assert.throws(() => parseTransportPingSchedule("5"), /time value/);
  assert.throws(() => parseTransportPingSchedule("1w"), /time value/);
  assert.throws(() => parseTransportPingSchedule("-2s"), /time value/);
  assert.throws(() => parseTransportPingSchedule("9007199254740992ms"), /maximum supported duration/);
});

test("node ping schedules load from Elasticsearch YAML and default to disabled", async () => {
  assert.equal(DEFAULT_TRANSPORT_SETTINGS.pingScheduleMs, -1);
  assert.deepEqual(parseTransportSettings(undefined), DEFAULT_TRANSPORT_SETTINGS);
  assert.deepEqual(parseTransportSettings({ transport: { ping_schedule: "5s" } }), {
    ...DEFAULT_TRANSPORT_SETTINGS,
    pingScheduleMs: 5_000,
  });
  assert.deepEqual(parseTransportSettings({ "transport.ping_schedule": "250ms" }), {
    ...DEFAULT_TRANSPORT_SETTINGS,
    pingScheduleMs: 250,
  });

  const configPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-transport-ping-config-"));
  try {
    await writeFile(join(configPath, "elasticsearch.yml"), "transport:\n  ping_schedule: 250ms\n");
    assert.deepEqual(await loadTransportSettings(configPath), {
      ...DEFAULT_TRANSPORT_SETTINGS,
      pingScheduleMs: 250,
    });
  } finally {
    await rm(configPath, { recursive: true, force: true });
  }
});

test("remote ping schedules inherit node settings and accept per-cluster overrides", () => {
  const persistent = {
    "cluster.remote.defaults.seeds": ["defaults.example:9300"],
    "cluster.remote.override.seeds": ["override.example:9300"],
    "cluster.remote.override.transport.ping_schedule": "25ms",
    "cluster.remote.disabled.seeds": ["disabled.example:9300"],
    "cluster.remote.disabled.transport.ping_schedule": "-1",
  };
  const clusters = configuredRemoteClusters(
    { persistent, transient: {} },
    { ...DEFAULT_TRANSPORT_SETTINGS, pingScheduleMs: 500 },
  );
  assert.deepEqual(Object.fromEntries(clusters.map(({ alias, pingScheduleMs }) => [alias, pingScheduleMs])), {
    defaults: 500,
    override: 25,
    disabled: -1,
  });
  assert.equal(normalizeRemoteClusterSetting("cluster.remote.warehouse.transport.ping_schedule", "1micros"), "1micros");
  assert.equal(normalizeRemoteClusterSetting("cluster.remote.warehouse.transport.ping_schedule", -1), -1);
  assert.throws(() => normalizeRemoteClusterSetting("cluster.remote.warehouse.transport.ping_schedule", "1week"), /invalid value/);
});
