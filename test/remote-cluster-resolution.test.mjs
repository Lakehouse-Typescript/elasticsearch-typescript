import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { listenElasticsearchServer } from "../dist/index.js";

async function request(baseUrl, path, method = "GET", body) {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    ...(body === undefined ? {} : {
      headers: { "content-type": "application/json" },
      body: JSON.stringify(body),
    }),
  });
  return { status: response.status, body: await response.json() };
}

async function closeServer(server) {
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

test("resolve cluster actively discovers configured remote clusters and matches remote indices", async () => {
  const dataPaths = await Promise.all([
    mkdtemp(join(tmpdir(), "elasticsearch-ts-resolve-remote-")),
    mkdtemp(join(tmpdir(), "elasticsearch-ts-resolve-local-")),
  ]);
  const configPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-resolve-local-config-"));
  await writeFile(join(configPath, "elasticsearch.yml"), "transport:\n  compress: true\n  compression_scheme: deflate\n");
  const servers = [];
  const startServer = async (dataPath, clusterName, serverConfigPath) => {
    const server = await listenElasticsearchServer({
      dataPath,
      ...(serverConfigPath ? { configPath: serverConfigPath } : {}),
      clusterName,
      host: "127.0.0.1",
      port: 0,
      transportHost: "127.0.0.1",
      transportPort: 0,
      securityEnabled: false,
      httpTls: false,
      transportTls: false,
    });
    servers.push(server);
    return `http://127.0.0.1:${server.address().port}`;
  };

  try {
    const remoteUrl = await startServer(dataPaths[0], "resolve-remote-cluster");
    const localUrl = await startServer(dataPaths[1], "resolve-local-cluster", configPath);
    const remoteIndex = await request(remoteUrl, "/resolve-products", "PUT", {
      settings: { number_of_shards: 1, number_of_replicas: 0 },
      mappings: { properties: { title: { type: "keyword" } } },
    });
    assert.equal(remoteIndex.status, 200, JSON.stringify(remoteIndex.body));
    const remoteAlias = await request(remoteUrl, "/resolve-products/_alias/product-catalog", "PUT");
    assert.equal(remoteAlias.status, 200, JSON.stringify(remoteAlias.body));
    const localIndex = await request(localUrl, "/local-products", "PUT", {
      settings: { number_of_shards: 1, number_of_replicas: 0 },
    });
    assert.equal(localIndex.status, 200, JSON.stringify(localIndex.body));

    const remoteNodes = await request(remoteUrl, "/_nodes/_local");
    const remoteNode = Object.values(remoteNodes.body.nodes)[0];
    assert.equal(typeof remoteNode?.transport_address, "string");
    const configured = await request(localUrl, "/_cluster/settings", "PUT", {
      persistent: {
        "cluster.remote.warehouse.seeds": [remoteNode.transport_address],
        "cluster.remote.warehouse.skip_unavailable": false,
      },
    });
    assert.equal(configured.status, 200, JSON.stringify(configured.body));

    const allRemotes = await request(localUrl, "/_resolve/cluster?timeout=5s");
    assert.equal(allRemotes.status, 200, JSON.stringify(allRemotes.body));
    assert.equal(allRemotes.body.warehouse.connected, true, JSON.stringify(allRemotes.body));
    assert.equal(allRemotes.body.warehouse.skip_unavailable, false);
    assert.deepEqual(allRemotes.body.warehouse.version, {
      number: "9.6.0",
      build_flavor: "default",
      minimum_wire_compatibility_version: "8.19.0",
      minimum_index_compatibility_version: "8.0.0-beta1",
    });
    assert.equal(Object.hasOwn(allRemotes.body.warehouse, "matching_indices"), false);

    const switchedCompression = await request(localUrl, "/_cluster/settings", "PUT", {
      persistent: { "cluster.remote.warehouse.transport.compression_scheme": "lz4" },
    });
    assert.equal(switchedCompression.status, 200, JSON.stringify(switchedCompression.body));
    const lz4RemoteIndex = await request(localUrl, "/_resolve/cluster/warehouse:resolve-products?timeout=5s");
    assert.equal(lz4RemoteIndex.status, 200, JSON.stringify(lz4RemoteIndex.body));
    assert.equal(lz4RemoteIndex.body.warehouse.connected, true, JSON.stringify(lz4RemoteIndex.body));
    assert.equal(lz4RemoteIndex.body.warehouse.matching_indices, true);

    const exactRemoteIndex = await request(localUrl, "/_resolve/cluster/warehouse:resolve-products?timeout=5s");
    assert.equal(exactRemoteIndex.status, 200, JSON.stringify(exactRemoteIndex.body));
    assert.equal(exactRemoteIndex.body.warehouse.connected, true, JSON.stringify(exactRemoteIndex.body));
    assert.equal(exactRemoteIndex.body.warehouse.matching_indices, true);

    const remoteAliasPattern = await request(localUrl, "/_resolve/cluster/warehouse:product-catalog?timeout=5s");
    assert.equal(remoteAliasPattern.status, 200, JSON.stringify(remoteAliasPattern.body));
    assert.equal(remoteAliasPattern.body.warehouse.matching_indices, true);

    const mixedResolution = await request(localUrl, "/_resolve/cluster/local-products,warehouse:resolve-*?timeout=5s");
    assert.equal(mixedResolution.status, 200, JSON.stringify(mixedResolution.body));
    assert.equal(mixedResolution.body["(local)"].matching_indices, true);
    assert.equal(mixedResolution.body.warehouse.matching_indices, true);

    const remoteOnlyWildcard = await request(localUrl, "/_resolve/cluster/*:resolve-products?timeout=5s");
    assert.equal(remoteOnlyWildcard.status, 200, JSON.stringify(remoteOnlyWildcard.body));
    assert.equal(remoteOnlyWildcard.body.warehouse.matching_indices, true);
    assert.equal(Object.hasOwn(remoteOnlyWildcard.body, "(local)"), false);

    const excludedRemoteIndex = await request(localUrl,
      "/_resolve/cluster/warehouse:resolve-products,warehouse:-resolve-products?timeout=5s");
    assert.equal(excludedRemoteIndex.status, 200, JSON.stringify(excludedRemoteIndex.body));
    assert.equal(excludedRemoteIndex.body.warehouse.matching_indices, false);
    assert.equal(Object.hasOwn(excludedRemoteIndex.body.warehouse, "error"), false);

    const excludedIndexAliasForm = await request(localUrl,
      "/_resolve/cluster/warehouse:resolve-products,-warehouse:resolve-products?timeout=5s");
    assert.equal(excludedIndexAliasForm.status, 200, JSON.stringify(excludedIndexAliasForm.body));
    assert.equal(excludedIndexAliasForm.body.warehouse.matching_indices, false);

    const exclusionOnlyRemoteIndex = await request(localUrl, "/_resolve/cluster/warehouse:-resolve-products?timeout=5s");
    assert.equal(exclusionOnlyRemoteIndex.status, 200, JSON.stringify(exclusionOnlyRemoteIndex.body));
    assert.equal(exclusionOnlyRemoteIndex.body.warehouse.matching_indices, false);

    const exclusionOnlyLocalIndex = await request(localUrl, "/_resolve/cluster/-local-products?timeout=5s");
    assert.equal(exclusionOnlyLocalIndex.status, 200, JSON.stringify(exclusionOnlyLocalIndex.body));
    assert.equal(exclusionOnlyLocalIndex.body["(local)"].matching_indices, false);

    const reIncludedRemoteIndex = await request(localUrl,
      "/_resolve/cluster/warehouse:resolve-products,warehouse:-resolve-products,warehouse:resolve-products?timeout=5s");
    assert.equal(reIncludedRemoteIndex.status, 200, JSON.stringify(reIncludedRemoteIndex.body));
    assert.equal(reIncludedRemoteIndex.body.warehouse.matching_indices, true);

    const excludedRemoteAliasKeepsIndex = await request(localUrl,
      "/_resolve/cluster/warehouse:resolve-products,warehouse:-product-catalog?timeout=5s");
    assert.equal(excludedRemoteAliasKeepsIndex.status, 200, JSON.stringify(excludedRemoteAliasKeepsIndex.body));
    assert.equal(excludedRemoteAliasKeepsIndex.body.warehouse.matching_indices, true);

    const excludedRemoteIndexKeepsAlias = await request(localUrl,
      "/_resolve/cluster/warehouse:product-catalog,warehouse:-resolve-products?timeout=5s");
    assert.equal(excludedRemoteIndexKeepsAlias.status, 200, JSON.stringify(excludedRemoteIndexKeepsAlias.body));
    assert.equal(excludedRemoteIndexKeepsAlias.body.warehouse.matching_indices, true);

    const excludedRemoteCluster = await request(localUrl,
      "/_resolve/cluster/local-products,warehouse:resolve-products,-warehouse:*?timeout=5s");
    assert.equal(excludedRemoteCluster.status, 200, JSON.stringify(excludedRemoteCluster.body));
    assert.equal(excludedRemoteCluster.body["(local)"].matching_indices, true);
    assert.equal(Object.hasOwn(excludedRemoteCluster.body, "warehouse"), false);

    const invalidDoubleExclusion = await request(localUrl, "/_resolve/cluster/-warehouse:-resolve-products?timeout=5s");
    assert.equal(invalidDoubleExclusion.status, 400);
    assert.match(JSON.stringify(invalidDoubleExclusion.body), /both the cluster and index expression/);

    const missingRemoteIndex = await request(localUrl, "/_resolve/cluster/warehouse:missing-*?timeout=5s");
    assert.equal(missingRemoteIndex.status, 200, JSON.stringify(missingRemoteIndex.body));
    assert.equal(missingRemoteIndex.body.warehouse.connected, true);
    assert.equal(missingRemoteIndex.body.warehouse.matching_indices, false);
  } finally {
    for (const server of servers.reverse()) await closeServer(server);
    await Promise.all([
      ...dataPaths.map((dataPath) => rm(dataPath, { recursive: true, force: true })),
      rm(configPath, { recursive: true, force: true }),
    ]);
  }
});
