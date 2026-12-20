import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { deflateRawSync } from "node:zlib";
import test from "node:test";

import {
  decodeGetIndexMetadataResponse,
  encodeGetIndexRequestPayload,
} from "../dist/core/get-index-transport.js";
import { RemoteClusterConnections } from "../dist/core/remote-cluster-connections.js";
import { REMOTE_CLUSTER_STATE_ACTION } from "../dist/core/transport-cluster-state.js";

const transportVersion = 9_610_006;

function vInt(value) {
  const bytes = [];
  let remaining = value;
  while (remaining >= 0x80) {
    bytes.push((remaining & 0x7f) | 0x80);
    remaining >>>= 7;
  }
  bytes.push(remaining);
  return Buffer.from(bytes);
}

function string(value) {
  const bytes = Buffer.from(value);
  return Buffer.concat([vInt(bytes.length), bytes]);
}

function strings(values) {
  return Buffer.concat([vInt(values.length), ...values.map(string)]);
}

function byteArray(value) {
  return Buffer.concat([vInt(value.length), value]);
}

function compressedXContent(value) {
  const content = Buffer.from(JSON.stringify(value));
  const bytes = Buffer.concat([Buffer.from([0x44, 0x46, 0x4c, 0]), deflateRawSync(content)]);
  return Buffer.concat([string(createHash("sha256").update(content).digest("base64")), byteArray(bytes)]);
}

function settings(entries) {
  return Buffer.concat([
    vInt(entries.length),
    ...entries.flatMap(([name, value]) => [string(name), Buffer.from([0]), string(value)]),
  ]);
}

function getIndexResponsePayload() {
  const name = "catalog-000001";
  const mapping = { properties: { title: { type: "text" }, published: { type: "date" } } };
  return Buffer.concat([
    strings([name]),
    vInt(1), string(name), Buffer.from([1]), string("_doc"), compressedXContent({ _doc: mapping }), Buffer.from([0]),
    vInt(1), string(name), vInt(1), string("catalog-view"), Buffer.from([0, 0, 0, 1, 0]),
    vInt(1), string(name), settings([
      ["index.uuid", "index-uuid"],
      ["index.creation_date", "1780000000000"],
      ["index.hidden", "true"],
    ]),
    vInt(0),
    vInt(1), string(name), Buffer.from([1]), string("catalog-stream"),
  ]);
}

test("Get Index request encodes the 9.6 native action fields", () => {
  const payload = encodeGetIndexRequestPayload(["*"], transportVersion);
  assert.equal(payload.toString("hex"), "3c03000001012a02020702000200030001020000");
  assert.throws(() => encodeGetIndexRequestPayload(["*"], 9_600_000), /9610006/);
  assert.throws(() => encodeGetIndexRequestPayload([], transportVersion), /non-empty/);
});

test("Get Index response decodes mappings, settings, aliases, and data streams", () => {
  const packet = {
    requestId: 12n,
    status: 1,
    transportVersion,
    variableHeaderLength: 2,
    message: Buffer.concat([Buffer.from([0, 0]), getIndexResponsePayload()]),
  };

  assert.deepEqual(decodeGetIndexMetadataResponse(packet, 12n, transportVersion), [{
    name: "catalog-000001",
    uuid: "index-uuid",
    state: "open",
    dataStream: "catalog-stream",
    createdAt: "2026-05-28T20:26:40.000Z",
    settings: {
      "index.uuid": "index-uuid",
      "index.creation_date": "1780000000000",
      "index.hidden": "true",
    },
    mappings: { properties: { title: { type: "text" }, published: { type: "date" } } },
    aliases: { "catalog-view": { is_write_index: true, is_hidden: false } },
    primaryTerms: [],
    mappingVersion: 0,
    settingsVersion: 0,
    aliasesVersion: 0,
  }]);
});

test("Get Index response rejects trailing bytes and mismatched request IDs", () => {
  const packet = {
    requestId: 2n,
    status: 1,
    transportVersion,
    variableHeaderLength: 2,
    message: Buffer.concat([Buffer.from([0, 0]), getIndexResponsePayload(), Buffer.from([0])]),
  };
  assert.throws(() => decodeGetIndexMetadataResponse(packet, 2n, transportVersion), /trailing bytes/);
  assert.throws(() => decodeGetIndexMetadataResponse(packet, 3n, transportVersion), /request ID/);
});

test("remote SQL metadata falls back to the native Get Index action", async () => {
  const connections = new RemoteClusterConnections(
    () => ({ persistent: {}, transient: {} }),
    { enabled: false },
  );
  const actions = [];
  connections.request = async (_alias, action, payload) => {
    actions.push(action);
    if (action === REMOTE_CLUSTER_STATE_ACTION) {
      return {
        requestId: 20n,
        status: 1,
        transportVersion,
        variableHeaderLength: 2,
        message: Buffer.from([0, 0]),
      };
    }
    assert.equal(action, "indices:admin/get");
    assert.equal(payload(transportVersion).toString("hex"), "3c03000001012a02020702000200030001020000");
    return {
      requestId: 21n,
      status: 1,
      transportVersion,
      variableHeaderLength: 2,
      message: Buffer.concat([Buffer.from([0, 0]), getIndexResponsePayload()]),
    };
  };

  try {
    const metadata = await connections.readIndexMetadataMatches("warehouse", ["*"]);
    assert.deepEqual(actions, [REMOTE_CLUSTER_STATE_ACTION, "indices:admin/get"]);
    assert.equal(metadata[0].name, "catalog-000001");
    assert.equal(metadata[0].dataStream, "catalog-stream");
  } finally {
    connections.close();
  }
});
