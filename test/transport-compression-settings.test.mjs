import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { configuredRemoteClusters } from "../dist/core/remote-clusters.js";
import {
  DEFAULT_TRANSPORT_COMPRESSION_SETTINGS,
  loadTransportCompressionSettings,
  parseTransportCompressionSettings,
} from "../dist/core/transport-compression-settings.js";

test("transport compression settings use Elasticsearch 9.6 defaults and parse flat and nested YAML shapes", () => {
  assert.deepEqual(parseTransportCompressionSettings(undefined), DEFAULT_TRANSPORT_COMPRESSION_SETTINGS);
  assert.deepEqual(parseTransportCompressionSettings({
    "transport.compress": "false",
    "transport.compression_scheme": "deflate",
  }), { compress: false, compressionScheme: "deflate" });
  assert.deepEqual(parseTransportCompressionSettings({
    transport: { compress: true, compression_scheme: "deflate" },
  }), { compress: true, compressionScheme: "deflate" });
  assert.deepEqual(parseTransportCompressionSettings({
    "transport.compress": "indexing_data",
    transport: { compress: false, compression_scheme: "deflate" },
  }), { compress: "indexing_data", compressionScheme: "deflate" });
});

test("transport compression settings load from elasticsearch.yml and reject invalid values", async () => {
  const configPath = await mkdtemp(join(tmpdir(), "elasticsearch-ts-transport-config-"));
  try {
    await writeFile(join(configPath, "elasticsearch.yml"), "transport:\n  compress: true\n  compression_scheme: deflate\n");
    assert.deepEqual(await loadTransportCompressionSettings(configPath), {
      compress: true,
      compressionScheme: "deflate",
    });
  } finally {
    await rm(configPath, { recursive: true, force: true });
  }

  assert.throws(() => parseTransportCompressionSettings({ transport: { compress: "auto" } }), /transport\.compress/);
  assert.throws(() => parseTransportCompressionSettings({ transport: { compression_scheme: "gzip" } }), /transport\.compression_scheme/);
  assert.throws(() => parseTransportCompressionSettings({ transport: [] }), /\[transport\] must be a YAML object/);
});

test("remote clusters inherit node transport compression unless they set a per-cluster override", () => {
  const settings = {
    persistent: {
      "cluster.remote.default.seeds": ["default.example:9300"],
      "cluster.remote.override.seeds": ["override.example:9300"],
      "cluster.remote.override.transport.compress": false,
      "cluster.remote.override.transport.compression_scheme": "lz4",
    },
    transient: {},
  };

  assert.deepEqual(configuredRemoteClusters(settings, { compress: true, compressionScheme: "deflate" }).map((cluster) => ({
    alias: cluster.alias,
    transportCompression: cluster.transportCompression,
    compressionScheme: cluster.compressionScheme,
  })), [
    { alias: "default", transportCompression: true, compressionScheme: "deflate" },
    { alias: "override", transportCompression: false, compressionScheme: "lz4" },
  ]);
});
