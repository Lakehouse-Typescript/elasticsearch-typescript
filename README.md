# Elasticsearch TypeScript — Document search server

Index and search documents in Node.js through Elasticsearch 9.6-compatible REST APIs. This independent TypeScript server stores indexes on disk so your data stays available across restarts.

Node.js 22.15.0+ · [`elasticsearch-typescript` on npm][lh-pkg] · [Ecosystem][lh-hub]

[Quick start](#quick-start) · [Search](#create-and-search-data) · [Snapshots](#snapshots) · [Features](https://github.com/Lakehouse-Typescript/elasticsearch-typescript/blob/main/FEATURES.md) · [Guides](docs/) · [Development](#build-and-package) · [License](LICENSE)

## Install from npm

The installed command is `elasticsearch`. Its aliases are `elasticsearch-ts` and `elasticsearch-typescript`.

Install the server globally and choose a password for the built-in `elastic` user.

```sh
npm install --global elasticsearch-typescript
export ELASTICSEARCH_PASSWORD='choose-a-local-password'
elasticsearch --data ./data --host 127.0.0.1 --port 9200
```

Run `elasticsearch --help` to list options or `elasticsearch --version` to check the installed version.

The server creates local certificates and prints the CA path at startup.
Open a second terminal in the same directory and set `ELASTICSEARCH_PASSWORD`
to the same value there. Use the printed CA path for HTTPS requests.

```sh
curl --cacert ./data/security/http/http-ca.crt \
  -u "elastic:$ELASTICSEARCH_PASSWORD" \
  https://127.0.0.1:9200/
```

## Quick start

If you started the [npm server](#install-from-npm), go straight to
[creating an index](#create-and-search-data). To run from source, build the
server and choose a password for the built-in `elastic` user. For an isolated
test with automatic cleanup, use the [embedded server](#embedded-test-server).

```sh
git clone https://github.com/Lakehouse-Typescript/elasticsearch-typescript.git
cd elasticsearch-typescript
npm ci
npm run build
export ELASTICSEARCH_PASSWORD='choose-a-local-password'
npm start -- --data ./data --host 127.0.0.1 --port 9200
```

Set `--config ./config` or `ES_PATH_CONF` to choose the secure settings directory. See [secure settings](docs/secure-settings.md) for Elasticsearch and TypeScript keystore support.

Recover or remove retained shard data with the [dangling indices API](docs/dangling-indices.md).

A new data directory starts with security and HTTPS enabled. The server creates
local certificates under `./data/security/`. Open a second terminal in the
repository root and set `ELASTICSEARCH_PASSWORD` there to the value you chose.

Generated certificates use ECDSA P-256 and include subject and authority key identifiers for strict TLS validation. Valid CA certificates are reused, and refreshed node certificates keep the same CA. When upgrading from an earlier source build, the server refreshes generated CA files once; clients that keep a copied CA certificate should load the updated path printed at startup.

```sh
curl --cacert ./data/security/http/http-ca.crt \
  -u "elastic:$ELASTICSEARCH_PASSWORD" \
  https://127.0.0.1:9200/
```

Set `ELASTICSEARCH_PASSWORD` before the first start to supply your own password. By default, the server generates one and prints it once. Save it for later requests. Use `--http-tls false` for local HTTP development.

## Create and search data

Create an index and add a document:

```sh
curl --cacert ./data/security/http/http-ca.crt \
  -u "elastic:$ELASTICSEARCH_PASSWORD" \
  -X PUT https://127.0.0.1:9200/products

curl --cacert ./data/security/http/http-ca.crt \
  -u "elastic:$ELASTICSEARCH_PASSWORD" \
  -H 'content-type: application/json' \
  -X PUT 'https://127.0.0.1:9200/products/_doc/1?refresh=true' \
  -d '{"name":"Trail shoe","category":"running","price":89}'
```

The example requests an immediate refresh so the next search finds
`Trail shoe`. For bulk ingestion, group writes into a batch and refresh
once when the batch is ready to search.

Search with Query DSL.

```sh
curl --cacert ./data/security/http/http-ca.crt \
  -u "elastic:$ELASTICSEARCH_PASSWORD" \
  -H 'content-type: application/json' \
  -X POST https://127.0.0.1:9200/products/_search \
  -d '{"query":{"match":{"name":"trail shoe"}}}'
```

ES|QL is available through the query endpoint:

```sh
curl --cacert ./data/security/http/http-ca.crt \
  -u "elastic:$ELASTICSEARCH_PASSWORD" \
  -H 'content-type: application/json' \
  -X POST https://127.0.0.1:9200/_query \
  -d '{"query":"FROM products | KEEP name, price | SORT price DESC"}'
```

See [search behavior](docs/search-behavior.md) for permissions, search contexts, and ES|QL limits.

## Feature areas

Feature areas include search, ES|QL and EQL, vector and geo queries, index and data-stream management, snapshots, lifecycle policies, security, cluster operations, and inference. See the [feature overview](docs/feature-overview.md) and [API inventory](docs/api-inventory.md) for supported endpoints and details.

## Embedded test server

Run `npm install elasticsearch-typescript` in the project containing your test.
Save this as `example.mjs` and run `node example.mjs`. The testing entry point
starts its own HTTP listener on an available port and uses temporary storage.

```js
import { createElasticsearchTestServer } from "elasticsearch-typescript/testing";

const elasticsearch = await createElasticsearchTestServer();
try {
  const response = await fetch(`${elasticsearch.url}/`);
  console.log(await response.json());
} finally {
  await elasticsearch.close();
}
```

Closing the helper removes its temporary storage. It also supports async
disposal through `Symbol.asyncDispose`.

GeoIP and IP location processors can use local MMDB files or automatically downloaded databases. Secure provider credentials belong in the [secure settings keystore](docs/secure-settings.md); endpoint overrides are available through `ELASTICSEARCH_TS_GEOIP_DOWNLOADER_ENDPOINT`, `ELASTICSEARCH_TS_MAXMIND_ENDPOINT`, and `ELASTICSEARCH_TS_IPINFO_ENDPOINT`.

Elastic inference endpoints support decision inference, document extraction, text and multimodal dense embeddings, sparse embeddings, reranking, completion, and chat completion with tool calls, reasoning settings, prompt caching, and streaming. Configure the service URL and raw authorization header in the server environment:

```sh
export ELASTICSEARCH_TS_ELASTIC_INFERENCE_URL='https://inference.example.com'
export ELASTICSEARCH_TS_ELASTIC_INFERENCE_AUTHORIZATION='ApiKey <encoded-token>'
```

The endpoint stores its model ID and task settings locally. The URL and authorization header are read from the environment for each inference request.

For bulk indexing diagnostics, set `ELASTICSEARCH_TS_BULK_TIMING=1` to log item counts and processing and flush durations. Per-item writes and replication are included in processing time.

When a bulk client disconnects, the server finishes the in-flight item and flushes completed writes.

## Run multiple nodes

Give each node its own data directory and HTTP and transport ports. For a multi-node cluster, configure a shared transport CA and a separate certificate and key for each node. Each certificate needs the node's advertised transport address in its subject alternative names and server and client authentication usages.

```sh
npm start -- --data ./data/node-1 --cluster-name search --node-name node-1 --port 9200 --transport-port 9300 \
  --transport-tls-certificate ./certs/node-1.crt \
  --transport-tls-private-key ./certs/node-1.key \
  --transport-tls-ca ./certs/cluster-ca.crt

npm start -- --data ./data/node-2 --cluster-name search --node-name node-2 --port 9201 --transport-port 9301 \
  --transport-tls-certificate ./certs/node-2.crt \
  --transport-tls-private-key ./certs/node-2.key \
  --transport-tls-ca ./certs/cluster-ca.crt \
  --discovery-seed-hosts 127.0.0.1:9300
```

Use --transport-host to set the bind address. Use --transport-advertise-host and --http-advertise-host to publish addresses that other machines can reach. Use --path-repo to configure shared filesystem snapshot roots.

## Snapshots

The default snapshot repository root is ./data/repositories. Additional filesystem roots can be set with --path-repo. A repository location stays inside one configured root.

```sh
curl --cacert ./data/security/http/http-ca.crt \
  -u "elastic:$ELASTICSEARCH_PASSWORD" \
  -H 'content-type: application/json' \
  -X PUT https://127.0.0.1:9200/_snapshot/local-backup \
  -d '{"type":"fs","settings":{"location":"daily"}}'

curl --cacert ./data/security/http/http-ca.crt \
  -u "elastic:$ELASTICSEARCH_PASSWORD" \
  -X PUT 'https://127.0.0.1:9200/_snapshot/local-backup/before-upgrade?wait_for_completion=true'
```

## Compatibility and documentation

The [Elasticsearch API Specification](https://github.com/elastic/elasticsearch-specification) is the reference for endpoint names and request and response shapes. The [API inventory](docs/api-inventory.md) lists endpoint status, and the [roadmap](ROADMAP.md) shows planned work.

## Resource cleanup

Use `await using` with `ElasticsearchEngine` to call `close()` on scope exit.

Keep the engine in scope while handling requests. On exit, the engine waits for its
background work to finish.

## Build and package

```sh
npm ci
npm run build
npm run typecheck
npm pack --dry-run
```

### Replay an event batch

The local event log tests reopen a committed batch and verify the hash chain.
A second case checks which successful appends reach disk when a later
operation fails.

```sh
npm run build
node --test test/event-log-batch.test.mjs
```

[lh-pkg]: https://www.npmjs.com/package/elasticsearch-typescript
[lh-hub]: https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs

## Read a shard recovery in pages

Given a source `engine` and its recovery descriptor, keep the session ID and
byte cursor together. The default page is 2 MiB. The accepted range is one
byte through 3 MiB, measured before Base64 encoding.

```js
function* recoveryChunks(engine, descriptor) {
  let offset = 0;
  for (;;) {
    const page = engine.getShardRecoveryPage(descriptor.recoveryId, offset, 256 * 1024);
    yield Buffer.from(page.chunkBase64, "base64");
    if (page.done) return;
    offset = page.nextOffset;
  }
}
```

Consume the last chunk before stopping. Save `nextOffset` after each
successful write so the next read starts at the first unwritten byte.

## Own the HTTP listener

`createElasticsearchServer` prepares a server for the caller to bind.
`listenElasticsearchServer` also binds it. Both open their own engine using
`dataPath`. Close the returned HTTP server and wait for the callback to
finish cluster and engine cleanup before reusing that directory.

```js
import { listenElasticsearchServer } from 'elasticsearch-typescript';

const server = await listenElasticsearchServer({ host: '127.0.0.1', port: 0, dataPath: './search-data' });
try {
  console.log(server.address());
} finally {
  await new Promise((resolve, reject) => {
    server.close(error => error ? reject(error) : resolve(undefined));
  });
}
```

## Narrow caught errors

Import `isApiError` from `elasticsearch-typescript` or
`elasticsearch-typescript/errors`. `isApiError(error, 404)` narrows
`error.statusCode` to `404`. Pass several values to match any of them, or just
`error` to match the class.
