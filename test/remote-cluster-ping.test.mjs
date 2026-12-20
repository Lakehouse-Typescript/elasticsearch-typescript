import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { connect, createServer } from "node:net";
import test from "node:test";

import { RemoteClusterConnections } from "../dist/core/remote-cluster-connections.js";
import { ElasticsearchTransportFrameDecoder } from "../dist/core/transport-wire.js";
import { DEFAULT_TRANSPORT_SETTINGS } from "../dist/core/transport-settings.js";
import { listenElasticsearchServer } from "../dist/index.js";

const delay = (milliseconds) => new Promise((resolve) => setTimeout(resolve, milliseconds));

async function closeServer(server) {
  if (!server?.listening) return;
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

function splitTransportAddress(address) {
  if (address.startsWith("[")) {
    const close = address.indexOf("]");
    return { host: address.slice(1, close), port: Number(address.slice(close + 2)) };
  }
  const separator = address.lastIndexOf(":");
  return { host: address.slice(0, separator), port: Number(address.slice(separator + 1)) };
}

test("remote ping schedule sends idle keepalive frames through persistent connections", async (context) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-remote-ping-"));
  let remoteServer;
  let proxyServer;
  let remoteConnections;
  const proxySockets = new Set();
  let observedPingCount = 0;
  let observerError;

  try {
    remoteServer = await listenElasticsearchServer({
      dataPath,
      clusterName: "remote-ping-cluster",
      host: "127.0.0.1",
      port: 0,
      transportHost: "127.0.0.1",
      transportPort: 0,
      securityEnabled: false,
      httpTls: false,
      transportTls: false,
    });
    const httpAddress = remoteServer.address();
    const nodesResponse = await fetch(`http://127.0.0.1:${httpAddress.port}/_nodes/_local`);
    const nodes = await nodesResponse.json();
    const node = Object.values(nodes.nodes)[0];
    assert.equal(typeof node?.transport_address, "string");
    const transportAddress = splitTransportAddress(node.transport_address);

    proxyServer = createServer((client) => {
      proxySockets.add(client);
      client.once("close", () => proxySockets.delete(client));
      const upstream = connect(transportAddress);
      proxySockets.add(upstream);
      upstream.once("close", () => proxySockets.delete(upstream));
      upstream.on("error", (error) => {
        if (!client.destroyed) client.destroy(error);
      });
      const decoder = new ElasticsearchTransportFrameDecoder();
      client.on("data", (chunk) => {
        try {
          for (const frame of decoder.push(chunk)) {
            if ("type" in frame && frame.type === "ping") observedPingCount += 1;
          }
        } catch (error) {
          observerError = error;
          client.destroy(error);
        }
      });
      client.pipe(upstream);
      upstream.pipe(client);
    });
    const proxyAddress = await new Promise((resolve, reject) => {
      proxyServer.once("error", reject);
      proxyServer.listen(0, "127.0.0.1", () => {
        proxyServer.off("error", reject);
        resolve(proxyServer.address());
      });
    });

    const clusterSettings = {
      persistent: {
        "cluster.remote.warehouse.mode": "proxy",
        "cluster.remote.warehouse.proxy_address": `127.0.0.1:${proxyAddress.port}`,
        "cluster.remote.warehouse.proxy_socket_connections": 1,
        "cluster.remote.warehouse.transport.ping_schedule": "10ms",
      },
      transient: {},
    };
    remoteConnections = new RemoteClusterConnections(() => clusterSettings, { enabled: false }, DEFAULT_TRANSPORT_SETTINGS);
    await remoteConnections.start();
    const connection = await remoteConnections.resolveCluster("warehouse", undefined, 5_000);
    assert.equal(connection.connected, true, JSON.stringify(connection));

    const deadline = Date.now() + 2_000;
    while (observedPingCount === 0 && !observerError && Date.now() < deadline) await delay(5);
    assert.ifError(observerError);
    assert.ok(observedPingCount > 0, "the configured idle ping should be sent over the remote connection");
    assert.equal(remoteConnections.connectionCounts().get("warehouse"), 1);
  } finally {
    remoteConnections?.close();
    for (const socket of proxySockets) socket.destroy();
    await closeServer(proxyServer);
    if (remoteServer) await closeServer(remoteServer);
    await rm(dataPath, { recursive: true, force: true });
  }
});
