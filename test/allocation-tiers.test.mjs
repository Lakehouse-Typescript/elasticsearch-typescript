import assert from "node:assert/strict";
import { mkdtemp, mkdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import {
  INDEX_TIER_PREFERENCE_SETTING,
  validateIndexTierPreferenceSettings,
  withDefaultIndexTierPreference,
} from "../dist/core/allocation-tiers.js";
import { listenElasticsearchServer } from "../dist/index.js";

async function request(baseUrl, path, method = "GET", body) {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: { "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  return { status: response.status, body: await response.json() };
}

test("index tier defaults follow data stream context and custom filters", () => {
  assert.equal(withDefaultIndexTierPreference({}, "data_content")[INDEX_TIER_PREFERENCE_SETTING], "data_content");
  assert.equal(withDefaultIndexTierPreference({}, "data_hot")[INDEX_TIER_PREFERENCE_SETTING], "data_hot");
  assert.deepEqual(withDefaultIndexTierPreference({
    "index.routing.allocation.require.zone": "zone-a",
  }, "data_content"), {
    "index.routing.allocation.require.zone": "zone-a",
  });
  assert.equal(withDefaultIndexTierPreference({
    index: { routing: { allocation: { include: { _tier_preference: "data_warm,data_hot" } } } },
  }, "data_content").index.routing.allocation.include._tier_preference, "data_warm,data_hot");
});

test("tier preferences validate supported roles and partial searchable snapshot restrictions", () => {
  validateIndexTierPreferenceSettings({ [INDEX_TIER_PREFERENCE_SETTING]: "data_warm,data_hot" });
  validateIndexTierPreferenceSettings({
    [INDEX_TIER_PREFERENCE_SETTING]: "data_frozen",
    "index.store.type": "searchable_snapshot",
    "index.store.snapshot.partial": true,
  });
  assert.throws(() => validateIndexTierPreferenceSettings({ [INDEX_TIER_PREFERENCE_SETTING]: "data_unknown" }), /invalid tier names/);
  assert.throws(() => validateIndexTierPreferenceSettings({ [INDEX_TIER_PREFERENCE_SETTING]: "data_hot, data_warm" }), /invalid tier names/);
  assert.throws(() => validateIndexTierPreferenceSettings({ [INDEX_TIER_PREFERENCE_SETTING]: "data_frozen" }), /only.*partial searchable snapshots/);
  assert.throws(() => validateIndexTierPreferenceSettings({
    [INDEX_TIER_PREFERENCE_SETTING]: "data_hot",
    "index.store.type": "searchable_snapshot",
    "index.store.snapshot.partial": true,
  }), /only the \[data_frozen\]/);
});

test("tier defaults and allocation explanations match node roles", async (t) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-allocation-tier-"));
  const configPath = join(dataPath, "config");
  await mkdir(configPath, { recursive: true });
  const server = await listenElasticsearchServer({
    dataPath,
    configPath,
    clusterName: "allocation-tier-test",
    nodeName: "allocation-warm",
    host: "127.0.0.1",
    port: 0,
    transportHost: "127.0.0.1",
    transportPort: 0,
    nodeRoles: ["master", "data_warm", "ingest"],
    securityEnabled: false,
    httpTls: false,
    transportTls: false,
  });
  t.after(async () => {
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(dataPath, { recursive: true, force: true });
  });

  const baseUrl = `http://127.0.0.1:${server.address().port}`;
  const defaultIndex = "tier-default";
  const createdDefault = await request(baseUrl, `/${defaultIndex}`, "PUT", { settings: { number_of_replicas: 0 } });
  assert.equal(createdDefault.status, 200, JSON.stringify(createdDefault.body));
  const defaultSettings = await request(baseUrl, `/${defaultIndex}/_settings?flat_settings=true`);
  assert.equal(defaultSettings.body[defaultIndex].settings[INDEX_TIER_PREFERENCE_SETTING], "data_content");
  const defaultExplain = await request(baseUrl, "/_cluster/allocation/explain?include_yes_decisions=true", "POST", {
    index: defaultIndex,
    shard: 0,
    primary: true,
  });
  assert.equal(defaultExplain.body.can_allocate, "no");
  assert.ok(defaultExplain.body.node_allocation_decisions[0].deciders.some((decision) =>
    decision.decider === "data_tier" && decision.decision === "NO"));

  const streamTemplate = await request(baseUrl, "/_index_template/tier-stream-template", "PUT", {
    index_patterns: ["tier-stream"],
    data_stream: {},
    template: { mappings: { properties: { "@timestamp": { type: "date" } } } },
  });
  assert.equal(streamTemplate.status, 200, JSON.stringify(streamTemplate.body));
  const createdStream = await request(baseUrl, "/_data_stream/tier-stream", "PUT");
  assert.equal(createdStream.status, 200, JSON.stringify(createdStream.body));
  const resolvedStream = await request(baseUrl, "/_resolve/index/tier-stream");
  const backingIndex = resolvedStream.body.data_streams[0].backing_indices[0];
  const backingSettings = await request(baseUrl, `/${backingIndex}/_settings?flat_settings=true`);
  assert.equal(backingSettings.body[backingIndex].settings[INDEX_TIER_PREFERENCE_SETTING], "data_hot");

  const tierIndex = "tier-explicit";
  const createdTierIndex = await request(baseUrl, `/${tierIndex}`, "PUT", {
    settings: {
      number_of_replicas: 0,
      [INDEX_TIER_PREFERENCE_SETTING]: "data_cold,data_warm",
    },
  });
  assert.equal(createdTierIndex.status, 200, JSON.stringify(createdTierIndex.body));
  const explainTierIndex = async () => request(baseUrl, "/_cluster/allocation/explain?include_yes_decisions=true", "POST", {
    index: tierIndex,
    shard: 0,
    primary: true,
  });
  const explain = await explainTierIndex();
  assert.equal(explain.body.current_node.name, "allocation-warm");
  assert.ok(explain.body.can_remain_decisions.some((decision) =>
    decision.decider === "data_tier" && decision.decision === "YES"));

  const updated = await request(baseUrl, `/${tierIndex}/_settings`, "PUT", {
    [INDEX_TIER_PREFERENCE_SETTING]: "data_cold",
  });
  assert.equal(updated.status, 200, JSON.stringify(updated.body));
  const updatedExplain = await explainTierIndex();
  assert.equal(updatedExplain.body.can_remain_on_current_node, "no");
  assert.ok(updatedExplain.body.can_remain_decisions.some((decision) =>
    decision.decider === "data_tier" && decision.decision === "NO"));

  const invalid = await request(baseUrl, `/${tierIndex}/_settings`, "PUT", {
    [INDEX_TIER_PREFERENCE_SETTING]: "data_mystery",
  });
  assert.equal(invalid.status, 400);
});
