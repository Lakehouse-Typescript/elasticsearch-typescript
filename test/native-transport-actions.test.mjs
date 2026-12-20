import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { randomUUID } from "node:crypto";
import { connect } from "node:net";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";
import { decodeElasticsearchTransportActionRequest } from "../dist/core/inbound-transport.js";
import {
  decodeLeaderShardStatsResponse,
  encodeIndicesStatsRequestPayload,
  INDICES_STATS_ACTION,
} from "../dist/core/ccr-stats-transport.js";
import {
  CCR_RETENTION_LEASE_ADD_ACTION,
  CCR_RETENTION_LEASE_REMOVE_ACTION,
  CCR_RETENTION_LEASE_RENEW_ACTION,
  decodeCcrRetentionLeaseActionResponse,
  encodeCcrRetentionLeaseAddRequest,
  encodeCcrRetentionLeaseRemoveRequest,
  encodeCcrRetentionLeaseRenewRequest,
} from "../dist/core/ccr-retention-transport.js";
import {
  CCR_CLEAR_RESTORE_SESSION_ACTION,
  CCR_RESTORE_FILE_CHUNK_ACTION,
  CCR_RESTORE_SESSION_ACTION,
  decodeCcrClearRestoreSessionResponse,
  decodeCcrRestoreFileChunkResponse,
  decodeCcrRestoreSessionResponse,
  encodeCcrClearRestoreSessionRequest,
  encodeCcrRestoreFileChunkRequest,
  encodeCcrRestoreSessionRequest,
} from "../dist/core/ccr-restore-transport.js";
import {
  CCR_SHARD_CHANGES_ACTION,
  decodeCcrShardChangesResponse,
  encodeCcrShardChangesRequest,
} from "../dist/core/ccr-transport.js";
import {
  decodeRemoteClusterStateResponse,
  decodeTransportHandshakeDetailsResponse,
} from "../dist/core/transport-cluster-state.js";
import {
  encodeCompressedTransportActionRequest,
  transportCompressionScheme,
} from "../dist/core/transport-compression.js";
import {
  decodeV9HandshakeResponse,
  encodeTransportActionRequest,
  encodeTransportHandshakeActionRequest,
  encodeTransportVInt,
  encodeV9HandshakeRequest,
  ElasticsearchTransportFrameDecoder,
} from "../dist/core/transport-wire.js";

const TRANSPORT_VERSION = 9_610_006;
function encodeTransportString(value) {
  const bytes = Buffer.from(value, "utf8");
  return Buffer.concat([encodeTransportVInt(bytes.length), bytes]);
}

const CRC32_TABLE = (() => {
  const table = new Uint32Array(256);
  for (let value = 0; value < table.length; value += 1) {
    let remainder = value;
    for (let bit = 0; bit < 8; bit += 1) {
      remainder = (remainder & 1) === 1 ? (remainder >>> 1) ^ 0xedb88320 : remainder >>> 1;
    }
    table[value] = remainder >>> 0;
  }
  return table;
})();

function crc32(bytes) {
  let value = 0xffff_ffff;
  for (const byte of bytes) value = CRC32_TABLE[(value ^ byte) & 0xff] ^ (value >>> 8);
  return (value ^ 0xffff_ffff) >>> 0;
}

function luceneFooterFile(payload) {
  const trailer = Buffer.alloc(16);
  trailer.writeUInt32BE((~0x3fd76c17) >>> 0, 0);
  trailer.writeUInt32BE(0, 4);
  const checksummed = Buffer.concat([payload, trailer.subarray(0, 8)]);
  trailer.writeBigUInt64BE(BigInt(crc32(checksummed)), 8);
  return Buffer.concat([payload, trailer]);
}

function nextPacket(socket, decoder) {
  const buffered = [];
  const waiting = [];
  socket.on("data", (chunk) => {
    try {
      for (const frame of decoder.push(chunk)) {
        if ("type" in frame) continue;
        const resolve = waiting.shift();
        if (resolve) resolve(frame);
        else buffered.push(frame);
      }
    } catch (error) {
      const reject = waiting.shift();
      reject?.(error);
    }
  });
  return () => {
    const packet = buffered.shift();
    if (packet) return Promise.resolve(packet);
    return new Promise((resolve, reject) => {
      const timeout = setTimeout(() => reject(new Error("transport response timed out")), 5_000);
      timeout.unref();
      waiting.push((value) => {
        clearTimeout(timeout);
        resolve(value);
      });
    });
  };
}

test("inbound native requests decode Elasticsearch thread headers and parent task IDs", () => {
  const requestHeaders = Buffer.concat([
    encodeTransportVInt(2),
    encodeTransportString("trace.id"),
    encodeTransportString("trace-42"),
    encodeTransportString("X-Opaque-Id"),
    encodeTransportString("stock-request"),
  ]);
  const responseHeaders = Buffer.concat([
    encodeTransportVInt(1),
    encodeTransportString("Warning"),
    encodeTransportVInt(2),
    encodeTransportString("warning one"),
    encodeTransportString("warning two"),
  ]);
  const actionName = "indices:data/read/eql";
  const action = encodeTransportString(actionName);
  const variableHeader = Buffer.concat([requestHeaders, responseHeaders, action]);
  const parentTaskId = Buffer.alloc(8);
  parentTaskId.writeBigInt64BE(42n);
  const packet = {
    requestId: 10n,
    status: 0,
    transportVersion: TRANSPORT_VERSION,
    variableHeaderLength: variableHeader.length,
    message: Buffer.concat([
      variableHeader,
      encodeTransportString("stock-node"),
      parentTaskId,
      Buffer.from([0xaa, 0xbb]),
    ]),
  };
  const decoded = decodeElasticsearchTransportActionRequest(packet);
  assert.equal(decoded.action, actionName);
  assert.deepEqual(decoded.payload, Buffer.from([0xaa, 0xbb]));
  assert.deepEqual(decoded.requestContext.requestHeaders, new Map([
    ["trace.id", "trace-42"],
    ["X-Opaque-Id", "stock-request"],
  ]));
  assert.deepEqual(decoded.requestContext.responseHeaders, new Map([
    ["Warning", ["warning one", "warning two"]],
  ]));
  assert.equal(decoded.requestContext.parentTaskId, "stock-node:42");
});

test("server transport serves known-version handshake and cluster-state requests on fresh sockets", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-known-version-transport-"));
  let server;
  let sockets = [];
  try {
    server = await listenElasticsearchServer({
      dataPath,
      clusterName: "known-version-transport-test",
      host: "127.0.0.1",
      port: 0,
      transportHost: "127.0.0.1",
      transportPort: 0,
      securityEnabled: false,
      httpTls: false,
      transportTls: false,
    });
    const httpAddress = server.address();
    assert.ok(httpAddress && typeof httpAddress !== "string");
    const nodesResponse = await fetch(`http://127.0.0.1:${httpAddress.port}/_nodes/_local`);
    assert.equal(nodesResponse.status, 200);
    const [nodeId, node] = Object.entries((await nodesResponse.json()).nodes)[0];
    const separator = node.transport_address.lastIndexOf(":");
    const host = node.transport_address.slice(0, separator);
    const port = Number(node.transport_address.slice(separator + 1));
    const openSocket = async () => {
      const socket = connect(port, host);
      sockets.push(socket);
      await new Promise((resolve, reject) => {
        socket.once("connect", resolve);
        socket.once("error", reject);
      });
      return { socket, readPacket: nextPacket(socket, new ElasticsearchTransportFrameDecoder()) };
    };

    const handshakeConnection = await openSocket();
    handshakeConnection.socket.write(encodeTransportHandshakeActionRequest({
      requestId: 31n,
      transportVersion: TRANSPORT_VERSION,
    }));
    const handshake = decodeTransportHandshakeDetailsResponse(await handshakeConnection.readPacket(), 31n, TRANSPORT_VERSION);
    assert.equal(handshake.clusterName, "known-version-transport-test");

    handshakeConnection.socket.destroy();
    const stateConnection = await openSocket();
    stateConnection.socket.write(encodeTransportActionRequest({
      requestId: 32n,
      transportVersion: TRANSPORT_VERSION,
      action: "cluster:monitor/state",
      payload: Buffer.from("3c03000000010000000003000207010000020400", "hex"),
    }));
    const state = decodeRemoteClusterStateResponse(await stateConnection.readPacket(), 32n, TRANSPORT_VERSION);
    assert.equal(state.clusterName, "known-version-transport-test");
    assert.equal(state.nodes.length, 1);
    assert.equal(state.nodes[0].id, nodeId);

    const errorConnection = await openSocket();
    errorConnection.socket.write(encodeTransportActionRequest({
      requestId: 33n,
      transportVersion: TRANSPORT_VERSION,
      action: "indices:unknown/test",
      payload: Buffer.alloc(0),
    }));
    const errorResponse = await errorConnection.readPacket();
    assert.equal(errorResponse.status, 3);
    assert.ok(errorResponse.message.length > errorResponse.variableHeaderLength);
  } finally {
    for (const socket of sockets) socket.destroy();
    if (server) await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("server transport serves Elasticsearch 9.6 native CCR leader actions", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-native-transport-"));
  let server;
  let socket;
  try {
    server = await listenElasticsearchServer({
      dataPath,
      clusterName: "native-transport-test",
      host: "127.0.0.1",
      port: 0,
      transportHost: "127.0.0.1",
      transportPort: 0,
      securityEnabled: false,
      httpTls: false,
      transportTls: false,
    });
    const httpAddress = server.address();
    assert.ok(httpAddress && typeof httpAddress !== "string");
    let baseUrl = `http://127.0.0.1:${httpAddress.port}`;
    const createIndex = await fetch(`${baseUrl}/leader-index`, {
      method: "PUT",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ settings: { number_of_shards: 1, number_of_replicas: 0 } }),
    });
    assert.equal(createIndex.status, 200);
    const createdIndex = await createIndex.json();
    assert.equal(createdIndex.index, "leader-index");
    const createEmptyIndex = await fetch(`${baseUrl}/empty-leader-index`, {
      method: "PUT",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ settings: { number_of_shards: 1, number_of_replicas: 0 } }),
    });
    assert.equal(createEmptyIndex.status, 200);
    const indexDocument = await fetch(`${baseUrl}/leader-index/_doc/1?refresh=true`, {
      method: "PUT",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ title: "leader document" }),
    });
    assert.equal(indexDocument.status, 201);

    const stateResponse = await fetch(`${baseUrl}/_cluster/state/nodes,metadata/leader-index?flat_settings=true`);
    assert.equal(stateResponse.status, 200);
    const state = await stateResponse.json();
    const indexUuid = state.metadata.indices["leader-index"].settings["index.uuid"];
    assert.equal(typeof indexUuid, "string");
    const emptyStateResponse = await fetch(`${baseUrl}/_cluster/state/metadata/empty-leader-index?flat_settings=true`);
    assert.equal(emptyStateResponse.status, 200);
    const emptyState = await emptyStateResponse.json();
    const emptyIndexUuid = emptyState.metadata.indices["empty-leader-index"].settings["index.uuid"];
    assert.equal(typeof emptyIndexUuid, "string");
    const node = Object.values(state.nodes)[0];
    assert.ok(node?.transport_address);
    assert.equal(typeof node.transport_address, "string");

    const address = node.transport_address;
    const separator = address.lastIndexOf(":");
    const host = address.slice(0, separator);
    const port = Number(address.slice(separator + 1));
    socket = connect(port, host);
    await new Promise((resolve, reject) => {
      socket.once("connect", resolve);
      socket.once("error", reject);
    });
    let readPacket = nextPacket(socket, new ElasticsearchTransportFrameDecoder());

    socket.write(encodeV9HandshakeRequest({
      requestId: 1n,
      transportVersion: TRANSPORT_VERSION,
      releaseVersion: "9.6.0",
    }));
    const tcpHandshake = await readPacket();
    assert.deepEqual(decodeV9HandshakeResponse(tcpHandshake, 1n), {
      transportVersion: TRANSPORT_VERSION,
      releaseVersion: "9.6.0",
    });

    socket.write(encodeTransportHandshakeActionRequest({ requestId: 2n, transportVersion: TRANSPORT_VERSION }));
    const transportHandshake = await readPacket();
    const handshakeDetails = decodeTransportHandshakeDetailsResponse(transportHandshake, 2n, TRANSPORT_VERSION);
    assert.equal(handshakeDetails.clusterName, "native-transport-test");
    assert.equal(handshakeDetails.node.id, node.ephemeral_id);

    const emptyShard = { indexName: "empty-leader-index", indexUuid: emptyIndexUuid, shardId: 0 };
    const emptySessionUuid = "restore-session-empty-leader-shard";
    socket.write(encodeTransportActionRequest({
      requestId: 30n,
      transportVersion: TRANSPORT_VERSION,
      action: CCR_RESTORE_SESSION_ACTION,
      payload: encodeCcrRestoreSessionRequest(emptySessionUuid, emptyShard),
    }));
    const emptySession = decodeCcrRestoreSessionResponse(
      await readPacket(),
      30n,
      TRANSPORT_VERSION,
      emptySessionUuid,
    );
    assert.equal(emptySession.files.length, 1);
    assert.equal(emptySession.files[0].name, "segments_1");
    assert.equal(emptySession.files[0].writtenBy, "10.5.2");
    assert.equal(emptySession.commitUserData.history_uuid, `${emptyIndexUuid}-0`);
    assert.equal(emptySession.commitUserData.local_checkpoint, "-1");
    assert.equal(emptySession.commitUserData.max_seq_no, "-1");
    assert.equal(emptySession.numDocs, 0);

    const emptyCommitChunks = [];
    let emptyOffset = 0;
    let emptyChunkRequestId = 31n;
    while (emptyOffset < emptySession.files[0].length) {
      socket.write(encodeTransportActionRequest({
        requestId: emptyChunkRequestId,
        transportVersion: TRANSPORT_VERSION,
        action: CCR_RESTORE_FILE_CHUNK_ACTION,
        payload: encodeCcrRestoreFileChunkRequest(emptySessionUuid, "segments_1", 19, emptyShard),
      }));
      const chunk = decodeCcrRestoreFileChunkResponse(
        await readPacket(),
        emptyChunkRequestId,
        TRANSPORT_VERSION,
        19,
      );
      assert.equal(chunk.offset, emptyOffset);
      assert.ok(chunk.bytes.length > 0);
      emptyCommitChunks.push(chunk.bytes);
      emptyOffset += chunk.bytes.length;
      emptyChunkRequestId += 1n;
    }
    const emptyCommit = Buffer.concat(emptyCommitChunks);
    assert.ok(emptyCommit.length > 16);
    assert.equal(emptySession.files[0].hash.length, emptyCommit.length);
    assert.deepEqual(emptySession.files[0].hash, emptyCommit);
    assert.equal(emptyCommit.readUInt32BE(emptyCommit.length - 16), (~0x3fd76c17) >>> 0);
    assert.equal(emptyCommit.readBigUInt64BE(emptyCommit.length - 8), BigInt(crc32(emptyCommit.subarray(0, -8))));
    socket.write(encodeTransportActionRequest({
      requestId: emptyChunkRequestId,
      transportVersion: TRANSPORT_VERSION,
      action: CCR_CLEAR_RESTORE_SESSION_ACTION,
      payload: encodeCcrClearRestoreSessionRequest(emptySessionUuid, emptyShard),
    }));
    decodeCcrClearRestoreSessionResponse(await readPacket(), emptyChunkRequestId, TRANSPORT_VERSION);

    socket.write(encodeTransportActionRequest({
      requestId: 3n,
      transportVersion: TRANSPORT_VERSION,
      action: INDICES_STATS_ACTION,
      payload: encodeIndicesStatsRequestPayload(TRANSPORT_VERSION, "leader-index"),
    }));
    const shardStatsResponse = await readPacket();
    const shards = decodeLeaderShardStatsResponse(
      shardStatsResponse,
      3n,
      TRANSPORT_VERSION,
      "leader-index",
      indexUuid,
      1,
    );
    assert.equal(shards.length, 1);
    assert.equal(shards[0].shardId, 0);
    assert.equal(shards[0].historyUuid, `${indexUuid}-0`);
    assert.equal(shards[0].maxSeqNo, 0);
    assert.equal(shards[0].localCheckpoint, 0);
    assert.equal(shards[0].globalCheckpoint, 0);
    assert.deepEqual(shards[0].retentionLeases, []);

    const leaseShard = { indexName: "leader-index", indexUuid, shardId: 0 };
    socket.write(encodeTransportActionRequest({
      requestId: 4n,
      transportVersion: TRANSPORT_VERSION,
      action: CCR_RETENTION_LEASE_ADD_ACTION,
      payload: encodeCcrRetentionLeaseAddRequest(leaseShard, "test/follower", 0),
    }));
    decodeCcrRetentionLeaseActionResponse(await readPacket(), 4n, TRANSPORT_VERSION, CCR_RETENTION_LEASE_ADD_ACTION);

    const flush = await fetch(`${baseUrl}/leader-index/_flush?force=true`, { method: "POST" });
    assert.equal(flush.status, 200);
    const secondDocument = await fetch(`${baseUrl}/leader-index/_doc/2?refresh=true`, {
      method: "PUT",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ title: "retained after flush" }),
    });
    assert.equal(secondDocument.status, 201);

    socket.write(encodeTransportActionRequest({
      requestId: 5n,
      transportVersion: TRANSPORT_VERSION,
      action: CCR_SHARD_CHANGES_ACTION,
      payload: encodeCcrShardChangesRequest({
        indexName: "leader-index",
        indexUuid,
        shardId: 0,
        historyUuid: `${indexUuid}-0`,
        fromSeqNo: 0,
        maxOperationCount: 10,
        pollTimeoutMs: 0,
        maxBatchSizeBytes: 1024 * 1024,
      }),
    }));
    const changes = decodeCcrShardChangesResponse(await readPacket());
    assert.equal(changes.globalCheckpoint, 1);
    assert.equal(changes.operations.length, 2);
    assert.deepEqual(changes.operations.map((operation) => operation.seqNo), [0, 1]);
    assert.equal(changes.operations[1].source.title, "retained after flush");

    socket.destroy();
    socket = undefined;
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    server = await listenElasticsearchServer({
      dataPath,
      clusterName: "native-transport-test",
      host: "127.0.0.1",
      port: 0,
      transportHost: "127.0.0.1",
      transportPort: 0,
      securityEnabled: false,
      httpTls: false,
      transportTls: false,
    });
    const restartedHttpAddress = server.address();
    assert.ok(restartedHttpAddress && typeof restartedHttpAddress !== "string");
    baseUrl = `http://127.0.0.1:${restartedHttpAddress.port}`;
    const restartedStateResponse = await fetch(`${baseUrl}/_cluster/state/nodes/leader-index?flat_settings=true`);
    assert.equal(restartedStateResponse.status, 200);
    const restartedState = await restartedStateResponse.json();
    const restartedNode = Object.values(restartedState.nodes)[0];
    assert.ok(restartedNode?.transport_address);
    const restartedAddress = restartedNode.transport_address;
    const restartedSeparator = restartedAddress.lastIndexOf(":");
    socket = connect(Number(restartedAddress.slice(restartedSeparator + 1)), restartedAddress.slice(0, restartedSeparator));
    await new Promise((resolve, reject) => {
      socket.once("connect", resolve);
      socket.once("error", reject);
    });
    readPacket = nextPacket(socket, new ElasticsearchTransportFrameDecoder());
    socket.write(encodeV9HandshakeRequest({
      requestId: 1n,
      transportVersion: TRANSPORT_VERSION,
      releaseVersion: "9.6.0",
    }));
    assert.deepEqual(decodeV9HandshakeResponse(await readPacket(), 1n), {
      transportVersion: TRANSPORT_VERSION,
      releaseVersion: "9.6.0",
    });
    socket.write(encodeTransportHandshakeActionRequest({ requestId: 2n, transportVersion: TRANSPORT_VERSION }));
    const restartedHandshake = decodeTransportHandshakeDetailsResponse(await readPacket(), 2n, TRANSPORT_VERSION);
    assert.equal(restartedHandshake.node.id, restartedNode.ephemeral_id);
    socket.write(encodeTransportActionRequest({
      requestId: 3n,
      transportVersion: TRANSPORT_VERSION,
      action: INDICES_STATS_ACTION,
      payload: encodeIndicesStatsRequestPayload(TRANSPORT_VERSION, "leader-index"),
    }));
    const restartedStats = decodeLeaderShardStatsResponse(
      await readPacket(),
      3n,
      TRANSPORT_VERSION,
      "leader-index",
      indexUuid,
      1,
    );
    assert.equal(restartedStats[0].retentionLeases.length, 1);
    socket.write(encodeTransportActionRequest({
      requestId: 4n,
      transportVersion: TRANSPORT_VERSION,
      action: CCR_SHARD_CHANGES_ACTION,
      payload: encodeCcrShardChangesRequest({
        indexName: "leader-index",
        indexUuid,
        shardId: 0,
        historyUuid: `${indexUuid}-0`,
        fromSeqNo: 0,
        maxOperationCount: 10,
        pollTimeoutMs: 0,
        maxBatchSizeBytes: 1024 * 1024,
      }),
    }));
    const restartedChanges = decodeCcrShardChangesResponse(await readPacket());
    assert.deepEqual(restartedChanges.operations.map((operation) => operation.seqNo), [0, 1]);

    socket.write(encodeTransportActionRequest({
      requestId: 6n,
      transportVersion: TRANSPORT_VERSION,
      action: INDICES_STATS_ACTION,
      payload: encodeIndicesStatsRequestPayload(TRANSPORT_VERSION, "leader-index"),
    }));
    const leasedStats = decodeLeaderShardStatsResponse(
      await readPacket(),
      6n,
      TRANSPORT_VERSION,
      "leader-index",
      indexUuid,
      1,
    );
    assert.equal(leasedStats[0].retentionLeases.length, 1);
    assert.equal(leasedStats[0].retentionLeases[0].id, "test/follower");
    assert.equal(leasedStats[0].retentionLeases[0].retainingSequenceNumber, 0);

    socket.write(encodeCompressedTransportActionRequest({
      requestId: 7n,
      transportVersion: TRANSPORT_VERSION,
      action: CCR_RETENTION_LEASE_RENEW_ACTION,
      payload: encodeCcrRetentionLeaseRenewRequest(leaseShard, "test/follower", 0),
      compressionScheme: "lz4",
    }));
    const lz4Response = await readPacket();
    assert.equal(transportCompressionScheme(lz4Response), "lz4");
    decodeCcrRetentionLeaseActionResponse(lz4Response, 7n, TRANSPORT_VERSION, CCR_RETENTION_LEASE_RENEW_ACTION);

    socket.write(encodeCompressedTransportActionRequest({
      requestId: 10n,
      transportVersion: TRANSPORT_VERSION,
      action: CCR_RETENTION_LEASE_RENEW_ACTION,
      payload: encodeCcrRetentionLeaseRenewRequest(leaseShard, "test/follower", 0),
      compressionScheme: "deflate",
    }));
    const deflateResponse = await readPacket();
    assert.equal(transportCompressionScheme(deflateResponse), "deflate");
    decodeCcrRetentionLeaseActionResponse(deflateResponse, 10n, TRANSPORT_VERSION, CCR_RETENTION_LEASE_RENEW_ACTION);

    socket.write(encodeTransportActionRequest({
      requestId: 8n,
      transportVersion: TRANSPORT_VERSION,
      action: CCR_RETENTION_LEASE_REMOVE_ACTION,
      payload: encodeCcrRetentionLeaseRemoveRequest(leaseShard, "test/follower"),
    }));
    decodeCcrRetentionLeaseActionResponse(await readPacket(), 8n, TRANSPORT_VERSION, CCR_RETENTION_LEASE_REMOVE_ACTION);

    socket.write(encodeTransportActionRequest({
      requestId: 9n,
      transportVersion: TRANSPORT_VERSION,
      action: INDICES_STATS_ACTION,
      payload: encodeIndicesStatsRequestPayload(TRANSPORT_VERSION, "leader-index"),
    }));
    const releasedStats = decodeLeaderShardStatsResponse(
      await readPacket(),
      9n,
      TRANSPORT_VERSION,
      "leader-index",
      indexUuid,
      1,
    );
    assert.deepEqual(releasedStats[0].retentionLeases, []);

    socket.write(encodeTransportActionRequest({
      requestId: 10n,
      transportVersion: TRANSPORT_VERSION,
      action: CCR_SHARD_CHANGES_ACTION,
      payload: encodeCcrShardChangesRequest({
        indexName: "leader-index",
        indexUuid,
        shardId: 0,
        historyUuid: `${indexUuid}-0`,
        fromSeqNo: 0,
        maxOperationCount: 10,
        pollTimeoutMs: 0,
        maxBatchSizeBytes: 1024 * 1024,
      }),
    }));
    const prunedHistoryResponse = await readPacket();
    assert.equal(prunedHistoryResponse.requestId, 10n);
    assert.notEqual(prunedHistoryResponse.status & 0x02, 0);

    const populatedSessionUuid = "restore-session-local-populated-shard";
    socket.write(encodeTransportActionRequest({
      requestId: 28n,
      transportVersion: TRANSPORT_VERSION,
      action: CCR_RESTORE_SESSION_ACTION,
      payload: encodeCcrRestoreSessionRequest(populatedSessionUuid, { indexName: "leader-index", indexUuid, shardId: 0 }),
    }));
    const populatedSession = decodeCcrRestoreSessionResponse(
      await readPacket(),
      28n,
      TRANSPORT_VERSION,
      populatedSessionUuid,
    );
    assert.equal(populatedSession.files.some(({ name }) => name === "segments_1"), true);
    assert.equal(populatedSession.files.some(({ name }) => name === "_0.si"), true);
    assert.equal(populatedSession.files.some(({ name }) => name === "_0.fdt"), true);
    assert.equal(populatedSession.commitUserData.history_uuid, `${indexUuid}-0`);
    assert.equal(populatedSession.commitUserData.local_checkpoint, "1");
    assert.equal(populatedSession.numDocs, 2);
    socket.write(encodeTransportActionRequest({
      requestId: 29n,
      transportVersion: TRANSPORT_VERSION,
      action: CCR_CLEAR_RESTORE_SESSION_ACTION,
      payload: encodeCcrClearRestoreSessionRequest(populatedSessionUuid, {
        indexName: "leader-index",
        indexUuid,
        shardId: 0,
      }),
    }));
    decodeCcrClearRestoreSessionResponse(await readPacket(), 29n, TRANSPORT_VERSION);

    const restoreGenerationId = randomUUID();
    const restoreSessionUuid = "restore-session-from-imported-commit";
    const restoreFileName = "segments_1";
    const restoreFileBytes = luceneFooterFile(Buffer.from("restored segment metadata", "utf8"));
    const restoreRoot = join(dataPath, "shards", Buffer.from(indexUuid).toString("hex"), "0", "ccr-restore");
    const restoreGenerationPath = join(restoreRoot, "generations", restoreGenerationId);
    await mkdir(restoreGenerationPath, { recursive: true });
    await writeFile(join(restoreGenerationPath, restoreFileName), restoreFileBytes);
    const restoreManifest = {
      schemaVersion: 1,
      generationId: restoreGenerationId,
      indexUuid,
      shardId: 0,
      leaderShard: { indexName: "upstream-index", indexUuid: "upstream-index-uuid", shardId: 0 },
      sessionUuid: "original-import-session",
      files: [{
        name: restoreFileName,
        length: restoreFileBytes.length,
        checksum: crc32(restoreFileBytes.subarray(0, restoreFileBytes.length - 8)).toString(36),
        writtenBy: "10.0.0",
        hashBase64: restoreFileBytes.toString("base64"),
        writerUuidBase64: Buffer.alloc(16, 7).toString("base64"),
      }],
      commitUserData: {
        history_uuid: "source-history-uuid",
        local_checkpoint: "1",
        max_seq_no: "1",
      },
      numDocs: 2,
      mappingVersion: 1,
      createdAt: new Date().toISOString(),
    };
    await writeFile(join(restoreGenerationPath, "manifest.json"), `${JSON.stringify(restoreManifest)}\n`);
    await writeFile(join(restoreRoot, "current.json"), `${JSON.stringify({
      schemaVersion: 1,
      indexUuid,
      shardId: 0,
      generationId: restoreGenerationId,
    })}\n`);
    const restoreShard = { indexName: "leader-index", indexUuid, shardId: 0 };

    socket.write(encodeTransportActionRequest({
      requestId: 11n,
      transportVersion: TRANSPORT_VERSION,
      action: CCR_RESTORE_SESSION_ACTION,
      payload: encodeCcrRestoreSessionRequest(restoreSessionUuid, restoreShard),
    }));
    const restoreSession = decodeCcrRestoreSessionResponse(
      await readPacket(),
      11n,
      TRANSPORT_VERSION,
      restoreSessionUuid,
    );
    assert.equal(restoreSession.files.length, 1);
    assert.equal(restoreSession.files[0].name, restoreFileName);
    assert.equal(restoreSession.files[0].length, restoreFileBytes.length);
    assert.equal(restoreSession.commitUserData.local_checkpoint, "1");
    assert.equal(restoreSession.numDocs, 2);

    const restoredChunks = [];
    let nextOffset = 0;
    let requestId = 12n;
    while (nextOffset < restoreFileBytes.length) {
      socket.write(encodeTransportActionRequest({
        requestId,
        transportVersion: TRANSPORT_VERSION,
        action: CCR_RESTORE_FILE_CHUNK_ACTION,
        payload: encodeCcrRestoreFileChunkRequest(restoreSessionUuid, restoreFileName, 17, restoreShard),
      }));
      const chunk = decodeCcrRestoreFileChunkResponse(await readPacket(), requestId, TRANSPORT_VERSION, 17);
      assert.equal(chunk.offset, nextOffset);
      assert.ok(chunk.bytes.length > 0);
      restoredChunks.push(chunk.bytes);
      nextOffset += chunk.bytes.length;
      requestId += 1n;
    }
    assert.deepEqual(Buffer.concat(restoredChunks), restoreFileBytes);

    socket.write(encodeTransportActionRequest({
      requestId,
      transportVersion: TRANSPORT_VERSION,
      action: CCR_CLEAR_RESTORE_SESSION_ACTION,
      payload: encodeCcrClearRestoreSessionRequest(restoreSessionUuid, restoreShard),
    }));
    decodeCcrClearRestoreSessionResponse(await readPacket(), requestId, TRANSPORT_VERSION);
    const thirdDocument = await fetch(`${baseUrl}/leader-index/_doc/3?refresh=true`, {
      method: "PUT",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ title: "after imported snapshot" }),
    });
    assert.equal(thirdDocument.status, 201);
    const currentSessionUuid = "restore-session-after-local-write";
    requestId += 1n;
    socket.write(encodeTransportActionRequest({
      requestId,
      transportVersion: TRANSPORT_VERSION,
      action: CCR_RESTORE_SESSION_ACTION,
      payload: encodeCcrRestoreSessionRequest(currentSessionUuid, restoreShard),
    }));
    const currentSession = decodeCcrRestoreSessionResponse(
      await readPacket(),
      requestId,
      TRANSPORT_VERSION,
      currentSessionUuid,
    );
    assert.equal(currentSession.commitUserData.local_checkpoint, "2");
    assert.equal(currentSession.numDocs, 3);
    assert.equal(currentSession.files.some(({ name }) => name === "_0.si"), true);
  } finally {
    socket?.destroy();
    if (server) await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(dataPath, { recursive: true, force: true });
  }
});
