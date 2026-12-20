import assert from "node:assert/strict";
import test from "node:test";

import {
  decodeRemoteClusterStateResponse,
  encodeRemoteTransportNode,
} from "../dist/core/transport-cluster-state.js";

const transportVersion = 9_610_006;

function vInt(value) {
  const bytes = [];
  let remaining = value;
  while (remaining >= 0x80) {
    bytes.push((remaining & 0x7f) | 0x80);
    remaining >>>= 7;
  }
  return Buffer.from([...bytes, remaining]);
}

function string(value) {
  const bytes = Buffer.from(value);
  return Buffer.concat([vInt(bytes.length), bytes]);
}

function strings(values) {
  return Buffer.concat([vInt(values.length), ...values.map(string)]);
}

function long(value) {
  const bytes = Buffer.alloc(8);
  bytes.writeBigInt64BE(value);
  return bytes;
}

function remoteNode(name, id, port) {
  return {
    id,
    name,
    ephemeralId: `${id}-ephemeral`,
    hostName: "localhost",
    hostAddress: "127.0.0.1",
    address: `127.0.0.1:${port}`,
    addressHost: "127.0.0.1",
    addressIpBytes: Buffer.from([127, 0, 0, 1]),
    port,
    versionId: transportVersion,
    minimumIndexVersion: 9_000_000,
    minimumReadOnlyIndexVersion: 9_000_000,
    maximumIndexVersion: 9_999_999,
    externalId: "",
    roles: [{ name: "data", abbreviation: "d", canContainData: true }],
    attributes: {},
  };
}

function clusterStateResponsePacket(nodes, projectCustomName = "index-graveyard") {
  const metadata = Buffer.concat([
    long(1n), // metadata version
    string("cluster-uuid"),
    Buffer.from([1]), // cluster UUID is committed
    long(1n), // coordination term
    strings([]), // last committed voting nodes
    strings([]), // last accepted voting nodes
    vInt(0), // voting exclusions
    vInt(0), // transient settings
    vInt(0), // persistent settings
    Buffer.from([10, 0]), // empty generic HashMap of consistent setting hashes
    vInt(0), // cluster metadata customs
    vInt(0), // reserved state metadata
    vInt(1), // projects
    string("project-uuid"),
    string("project-uuid"),
    vInt(0), // mapping metadata
    vInt(0), // indices
    vInt(0), // templates
    vInt(1), // project customs
    string(projectCustomName),
    vInt(0), // index-graveyard tombstones
  ]);
  const nodePayloads = nodes.map(encodeRemoteTransportNode);
  const payload = Buffer.concat([
    string("remote-cluster"),
    Buffer.from([1]), // cluster state is present
    string("remote-cluster"),
    long(3n), // cluster-state version
    string("state-uuid"),
    metadata,
    vInt(1), // project routing tables
    string("project-uuid"),
    vInt(0), // index routing entries
    Buffer.from([0]), // no master node ID
    vInt(0), // node-left generation
    vInt(nodes.length),
    ...nodePayloads,
    vInt(0), // compatibility versions
    vInt(0), // cluster feature sets
    vInt(0), // cluster feature nodes
    vInt(0), // global cluster blocks
    vInt(0), // project cluster blocks
    vInt(0), // cluster-state customs
    Buffer.from([0]), // response did not time out
  ]);
  return {
    requestId: 12n,
    status: 1,
    transportVersion,
    variableHeaderLength: 2,
    message: Buffer.concat([Buffer.from([0, 0]), payload]),
  };
}

test("cluster-state discovery decodes nodes alongside the default index graveyard custom", () => {
  const nodes = [remoteNode("master-data", "node-one", 9300), remoteNode("data-two", "node-two", 9301)];
  const response = decodeRemoteClusterStateResponse(clusterStateResponsePacket(nodes), 12n, transportVersion);

  assert.equal(response.clusterName, "remote-cluster");
  assert.deepEqual(response.nodes, nodes);
});

test("cluster-state discovery rejects unfamiliar project customs for seed-only fallback", () => {
  const packet = clusterStateResponsePacket([], "future-project-custom");

  assert.throws(
    () => decodeRemoteClusterStateResponse(packet, 12n, transportVersion),
    /unrequested project metadata custom/,
  );
});
