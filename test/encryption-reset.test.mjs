import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdir, mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test, { after } from "node:test";

import { ElasticsearchEngine } from "../dist/core/engine.js";
import { encryptInferenceSettings } from "../dist/core/inference-secrets.js";
import { listenElasticsearchServer } from "../dist/index.js";

const temporaryServerDataPaths = new Set();

after(async () => {
  await new Promise((resolve) => setTimeout(resolve, 250));
  await Promise.all([...temporaryServerDataPaths].map((dataPath) => rm(dataPath, { recursive: true, force: true })));
});

function close(server) {
  return new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

test("inference encryption reset clears endpoints and replays the rotated key", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-encryption-reset-"));
  const baseKey = "configured-test-encryption-base-key";
  let engine;
  try {
    engine = await ElasticsearchEngine.open(dataPath, "encryption-reset-test", baseKey, join(dataPath, "config"));
    assert.equal((await stat(join(dataPath, "inference-secrets.key"))).mode & 0o777, 0o600);
    await engine.saveInferenceEndpoint({
      inference_id: "before-reset",
      task_type: "text_embedding",
      service: "openai",
      service_settings: { api_key: "old-endpoint-secret", model: "text-embedding-3-small" },
    });
    assert.equal(engine.getInferenceEndpointForExecution("before-reset").service_settings.api_key, "old-endpoint-secret");

    await engine.resetInferenceEncryptionKey();
    assert.throws(() => engine.getInferenceEndpoint("before-reset"), { statusCode: 404 });
    assert.notDeepEqual(engine.getInferenceEncryptionKeyState().key, createHash("sha256").update(baseKey, "utf8").digest());
    await engine.saveInferenceEndpoint({
      inference_id: "after-reset",
      task_type: "text_embedding",
      service: "openai",
      service_settings: { api_key: "new-endpoint-secret", model: "text-embedding-3-small" },
    });
    assert.equal(engine.getInferenceEndpointForExecution("after-reset").service_settings.api_key, "new-endpoint-secret");
    await engine.close();
    engine = undefined;

    engine = await ElasticsearchEngine.open(dataPath, "encryption-reset-test", undefined, join(dataPath, "config"));
    assert.equal(engine.getInferenceEndpointForExecution("after-reset").service_settings.api_key, "new-endpoint-secret");
    const eventLog = await readFile(join(dataPath, "translog", "events.jsonl"), "utf8");
    assert.equal(eventLog.includes(baseKey), false);
    assert.equal(eventLog.includes("old-endpoint-secret"), false);
    assert.equal(eventLog.includes("new-endpoint-secret"), false);
  } finally {
    await engine?.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("legacy configured-key endpoints migrate to a stored random key and survive a reset", async () => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-encryption-legacy-key-"));
  const baseKey = "legacy-configured-inference-key";
  const legacyKey = createHash("sha256").update(baseKey, "utf8").digest();
  const encrypted = encryptInferenceSettings({ api_key: "legacy-endpoint-secret", model: "legacy-model" }, legacyKey);
  let engine;
  try {
    await writeFile(join(dataPath, "inference-secrets.key"), legacyKey, { mode: 0o600 });
    await mkdir(join(dataPath, "translog"), { recursive: true });
    await writeFile(join(dataPath, "translog", "events.jsonl"), `${JSON.stringify({
      type: "put-inference-endpoint",
      endpoint: {
        inference_id: "legacy-endpoint",
        task_type: "text_embedding",
        service: "openai",
        service_settings: { api_key: "[redacted]", model: "legacy-model" },
        encrypted_service_settings: encrypted,
        created_at: 1,
      },
    })}\n`);

    engine = await ElasticsearchEngine.open(dataPath, "legacy-encryption-test", baseKey, join(dataPath, "config"));
    assert.equal(engine.getInferenceEndpointForExecution("legacy-endpoint").service_settings.api_key, "legacy-endpoint-secret");
    assert.notDeepEqual(engine.getInferenceEncryptionKeyState().key, legacyKey);
    await engine.resetInferenceEncryptionKey();
    assert.throws(() => engine.getInferenceEndpoint("legacy-endpoint"), { statusCode: 404 });
    await engine.saveInferenceEndpoint({
      inference_id: "migrated-endpoint",
      task_type: "text_embedding",
      service: "openai",
      service_settings: { api_key: "migrated-secret", model: "new-model" },
    });
    await engine.close();
    engine = undefined;

    engine = await ElasticsearchEngine.open(dataPath, "legacy-encryption-test", undefined, join(dataPath, "config"));
    assert.equal(engine.getInferenceEndpointForExecution("migrated-endpoint").service_settings.api_key, "migrated-secret");
  } finally {
    await engine?.close();
    await rm(dataPath, { recursive: true, force: true });
  }
});

test("encryption reset requires data-loss acknowledgement and exposes a cluster-wide HTTP route", async (context) => {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-encryption-reset-http-"));
  temporaryServerDataPaths.add(dataPath);
  const options = {
    dataPath,
    host: "127.0.0.1",
    port: 0,
    transportHost: "127.0.0.1",
    transportPort: 0,
    securityEnabled: false,
    httpTls: false,
    transportTls: false,
  };
  let server = await listenElasticsearchServer(options);
  context.after(async () => {
    await close(server);
  });

  const address = server.address();
  assert.ok(address && typeof address !== "string");
  const baseUrl = `http://127.0.0.1:${address.port}`;
  const endpointUrl = `${baseUrl}/_inference/text_embedding/reset-test`;
  const createEndpoint = () => fetch(endpointUrl, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ service: "elastic", service_settings: { model_id: "test-model" } }),
  });

  assert.equal((await createEndpoint()).status, 200);
  const missingAcknowledgement = await fetch(`${baseUrl}/_encryption/_reset`, { method: "POST" });
  assert.equal(missingAcknowledgement.status, 400);
  assert.match((await missingAcknowledgement.json()).error.reason, /accept_data_loss/);
  assert.equal((await fetch(endpointUrl)).status, 200);

  const reset = await fetch(`${baseUrl}/_encryption/_reset?accept_data_loss=true&timeout=5s`, { method: "POST" });
  assert.equal(reset.status, 200);
  assert.deepEqual(await reset.json(), { acknowledged: true });
  assert.equal((await fetch(endpointUrl)).status, 404);
});

test("encryption reset replicates through the coordinator and stages the same random key on each node", async (context) => {
  const dataPaths = await Promise.all([
    mkdtemp(join(tmpdir(), "elasticsearch-ts-encryption-reset-node-one-")),
    mkdtemp(join(tmpdir(), "elasticsearch-ts-encryption-reset-node-two-")),
  ]);
  for (const dataPath of dataPaths) temporaryServerDataPaths.add(dataPath);
  const transportDirectory = await mkdtemp(join(tmpdir(), "elasticsearch-ts-encryption-reset-transport-"));
  const transportCertificate = join(transportDirectory, "transport.crt");
  const transportPrivateKey = join(transportDirectory, "transport.key");
  await mkdir(transportDirectory, { recursive: true, mode: 0o700 });
  execFileSync("openssl", [
    "req", "-x509", "-newkey", "rsa:2048", "-nodes",
    "-keyout", transportPrivateKey,
    "-out", transportCertificate,
    "-days", "1",
    "-subj", "/CN=localhost",
    "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1",
    "-addext", "keyUsage=digitalSignature,keyEncipherment",
    "-addext", "extendedKeyUsage=serverAuth,clientAuth",
  ], { stdio: "ignore" });
  const servers = [];
  const engines = [];
  const startNode = async (dataPath, discoverySeedHosts = []) => {
    const server = await listenElasticsearchServer({
      dataPath,
      clusterName: "encryption-reset-cluster-test",
      host: "127.0.0.1",
      port: 0,
      transportHost: "127.0.0.1",
      transportPort: 0,
      discoverySeedHosts,
      securityEnabled: false,
      httpTls: false,
      transportTls: true,
      transportTlsCertificate: transportCertificate,
      transportTlsPrivateKey: transportPrivateKey,
      transportTlsCa: transportCertificate,
    });
    servers.push(server);
    return `http://127.0.0.1:${server.address().port}`;
  };
  context.after(async () => {
    await Promise.all(servers.filter((server) => server.listening).map(close));
    for (const engine of engines) await engine.close();
    await rm(transportDirectory, { recursive: true, force: true });
  });

  const firstUrl = await startNode(dataPaths[0]);
  const localNodes = await (await fetch(`${firstUrl}/_nodes/_local`)).json();
  const firstNode = Object.values(localNodes.nodes)[0];
  assert.ok(firstNode && typeof firstNode.transport_address === "string");
  const secondUrl = await startNode(dataPaths[1], [firstNode.transport_address]);

  let clusterStable = false;
  let masterNodeId;
  for (let attempt = 0; attempt < 100; attempt += 1) {
    try {
      const state = await (await fetch(`${secondUrl}/_cluster/state`)).json();
      const coordination = state.metadata?.cluster_coordination;
      const nodeKeys = await Promise.all(dataPaths.map(async (dataPath) => {
        const stored = JSON.parse(await readFile(join(dataPath, "inference-secrets.key"), "utf8"));
        return stored.active.key;
      }));
      if (state.nodes && Object.keys(state.nodes).length === 2
        && coordination?.last_committed_config?.length === 2
        && coordination?.last_accepted_config?.length === 2
        && state.master_node && nodeKeys[0] === nodeKeys[1]) {
        clusterStable = true;
        masterNodeId = state.master_node;
        break;
      }
    } catch {}
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  assert.equal(clusterStable, true, "two-node cluster voting configuration should be committed");
  assert.ok(masterNodeId);
  const followerUrl = masterNodeId === firstNode.id ? secondUrl : firstUrl;
  const initialNodeKeys = await Promise.all(dataPaths.map(async (dataPath) => {
    const stored = JSON.parse(await readFile(join(dataPath, "inference-secrets.key"), "utf8"));
    return stored.active.key;
  }));
  assert.equal(initialNodeKeys[0], initialNodeKeys[1]);

  const endpointUrl = `${firstUrl}/_inference/text_embedding/cluster-reset`;
  const created = await fetch(endpointUrl, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      service: "openai",
      service_settings: { model_id: "text-embedding-3-small", api_key: "cluster-endpoint-secret" },
    }),
  });
  assert.equal(created.status, 200);
  await new Promise((resolve) => setTimeout(resolve, 150));

  const dataSourceCreated = await fetch(`${firstUrl}/_query/data_source/cluster-s3`, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      type: "s3",
      settings: { auth: "static_credentials", access_key: "CLUSTERACCESS", secret_key: "cluster-s3-secret" },
    }),
  });
  assert.equal(dataSourceCreated.status, 200, await dataSourceCreated.clone().text());
  const datasetCreated = await fetch(`${firstUrl}/_query/dataset/cluster-logs`, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ data_source: "cluster-s3", resource: "s3://logs-bucket/logs/*.parquet", settings: { format: "parquet" } }),
  });
  assert.equal(datasetCreated.status, 200);

  const reset = await fetch(`${followerUrl}/_encryption/_reset?accept_data_loss=true`, { method: "POST" });
  assert.equal(reset.status, 200);
  assert.deepEqual(await reset.json(), { acknowledged: true });
  assert.equal((await fetch(endpointUrl)).status, 404);
  assert.equal((await fetch(`${secondUrl}/_inference/text_embedding/cluster-reset`)).status, 404);

  const recreatedEndpointUrl = `${firstUrl}/_inference/text_embedding/cluster-reset-after`;
  const recreated = await fetch(recreatedEndpointUrl, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      service: "openai",
      service_settings: { model_id: "text-embedding-3-small", api_key: "rotated-cluster-endpoint-secret" },
    }),
  });
  assert.equal(recreated.status, 200);

  await Promise.all(servers.map(close));
  await new Promise((resolve) => setTimeout(resolve, 50));
  for (const dataPath of dataPaths) {
    const engine = await ElasticsearchEngine.open(dataPath, "encryption-reset-cluster-test", undefined, join(dataPath, "config"));
    engines.push(engine);
    assert.throws(() => engine.getInferenceEndpoint("cluster-reset"), { statusCode: 404 });
    assert.equal(engine.getInferenceEndpointForExecution("cluster-reset-after").service_settings.api_key, "rotated-cluster-endpoint-secret");
    assert.equal(engine.getEsqlDatasetForExecution("cluster-logs")?.dataSource.settings.secret_key, "cluster-s3-secret");
  }
  assert.deepEqual(engines[0].getInferenceEncryptionKeyState(), engines[1].getInferenceEncryptionKeyState());
  const eventLog = await readFile(join(dataPaths[0], "translog", "events.jsonl"), "utf8");
  const key = engines[0].getInferenceEncryptionKeyState().key.toString("base64url");
  assert.equal(eventLog.includes(key), false);
  assert.equal(eventLog.includes("cluster-s3-secret"), false);
});
