# Elasticsearch TypeScript

An independent search server for Node.js, written in TypeScript. It implements Elasticsearch 9.6-compatible REST APIs with its own search engine and durable local storage. Data stays on disk across restarts.

[Quick start](#quick-start) · [Guides](docs/) · [Development](#build-and-package) · [License](LICENSE)


The npm package is [`elasticsearch-typescript`](https://www.npmjs.com/package/elasticsearch-typescript)
at version 0.1.0. See the [changelog](CHANGELOG.md) and [API inventory](docs/feature-overview.md)
for release details and endpoint coverage.

## Install from npm

Requirements: Node.js 22.15 or newer and npm.

Install the server globally, choose a password for the built-in elastic user, and start it:

    npm install --global elasticsearch-typescript
    export ELASTICSEARCH_PASSWORD='choose-a-local-password'
    elasticsearch-ts --data ./data --host 127.0.0.1 --port 9200

Run `elasticsearch-ts --help` to list options or `elasticsearch-ts --version` to check the installed version.

The server creates local certificates and prints the CA path at startup. Trust that CA when connecting over HTTPS:

    curl --cacert ./data/security/http/http-ca.crt \
      -u "elastic:$ELASTICSEARCH_PASSWORD" \
      https://127.0.0.1:9200/

## Quick start

Requirements: Node.js 22.15 or newer and npm.

Clone the repository, install dependencies, build the server, and choose a password for the built-in elastic user:

    git clone https://github.com/Lakehouse-Typescript/elasticsearch-typescript.git
    cd elasticsearch-typescript
    npm ci
    npm run build
    export ELASTICSEARCH_PASSWORD='choose-a-local-password'
    npm start -- --data ./data --host 127.0.0.1 --port 9200

Set --config ./config or ES_PATH_CONF to choose the secure settings directory. See [secure settings](docs/secure-settings.md) for Elasticsearch and TypeScript keystore support.

Recover or remove retained shard data with the [dangling indices API](docs/dangling-indices.md).

A new data directory starts with security and HTTPS enabled. The server creates local certificates under ./data/security/. Trust the HTTP CA certificate when you connect:

Generated certificates use ECDSA P-256 and include subject and authority key identifiers for strict TLS validation. Valid CA certificates are reused, and refreshed node certificates keep the same CA. When upgrading from an earlier source build, the server refreshes generated CA files once; clients that keep a copied CA certificate should load the updated path printed at startup.

    curl --cacert ./data/security/http/http-ca.crt \
      -u "elastic:$ELASTICSEARCH_PASSWORD" \
      https://127.0.0.1:9200/

If ELASTICSEARCH_PASSWORD is not set on first startup, the server creates a password and prints it once. Save it for later requests. Use --http-tls false for local HTTP development.

## Create and search data

Create an index and add a document:

    curl --cacert ./data/security/http/http-ca.crt \
      -u "elastic:$ELASTICSEARCH_PASSWORD" \
      -X PUT https://127.0.0.1:9200/products

    curl --cacert ./data/security/http/http-ca.crt \
      -u "elastic:$ELASTICSEARCH_PASSWORD" \
      -H 'content-type: application/json' \
      -X PUT https://127.0.0.1:9200/products/_doc/1 \
      -d '{"name":"Trail shoe","category":"running","price":89}'

Search with Query DSL:

    curl --cacert ./data/security/http/http-ca.crt \
      -u "elastic:$ELASTICSEARCH_PASSWORD" \
      -H 'content-type: application/json' \
      -X POST https://127.0.0.1:9200/products/_search \
      -d '{"query":{"match":{"name":"trail shoe"}}}'

ES|QL is available through the query endpoint:

    curl --cacert ./data/security/http/http-ca.crt \
      -u "elastic:$ELASTICSEARCH_PASSWORD" \
      -H 'content-type: application/json' \
      -X POST https://127.0.0.1:9200/_query \
      -d '{"query":"FROM products | KEEP name, price | SORT price DESC"}'

See [search behavior](docs/search-behavior.md) for permissions, search contexts, and ES|QL limits.

## Feature areas

The server includes search and Query DSL, ES|QL and EQL with S3 data federation, vector and geo queries, index and data-stream management, snapshots, lifecycle policies, native security, PKI token delegation, SAML and OpenID Connect authentication, Kibana and node enrollment, cluster operations, analytics integrations, GeoIP and IP location enrichment, TypeScript tree-ensemble model inference, and provider-backed inference endpoints. See the [feature overview](docs/feature-overview.md) for details.

GeoIP and IP location processors can use local MMDB files or automatically downloaded databases. Secure provider credentials belong in the [secure settings keystore](docs/secure-settings.md); endpoint overrides are available through `ELASTICSEARCH_TS_GEOIP_DOWNLOADER_ENDPOINT`, `ELASTICSEARCH_TS_MAXMIND_ENDPOINT`, and `ELASTICSEARCH_TS_IPINFO_ENDPOINT`.

Elastic inference endpoints support decision inference, document extraction, text and multimodal dense embeddings, sparse embeddings, reranking, completion, and chat completion with tool calls, reasoning settings, prompt caching, and streaming. Configure the service URL and raw authorization header in the server environment:

    export ELASTICSEARCH_TS_ELASTIC_INFERENCE_URL='https://inference.example.com'
    export ELASTICSEARCH_TS_ELASTIC_INFERENCE_AUTHORIZATION='ApiKey <encoded-token>'

The endpoint stores its model ID and task settings locally. The URL and authorization header are read from the environment for each inference request.

## Run multiple nodes

Give each node its own data directory and HTTP and transport ports. For a multi-node cluster, configure a shared transport CA and a separate certificate and key for each node. Each certificate needs the node's advertised transport address in its subject alternative names and server and client authentication usages.

    npm start -- --data ./data/node-1 --cluster-name search --node-name node-1 --port 9200 --transport-port 9300 \
      --transport-tls-certificate ./certs/node-1.crt \
      --transport-tls-private-key ./certs/node-1.key \
      --transport-tls-ca ./certs/cluster-ca.crt

    npm start -- --data ./data/node-2 --cluster-name search --node-name node-2 --port 9201 --transport-port 9301 \
      --transport-tls-certificate ./certs/node-2.crt \
      --transport-tls-private-key ./certs/node-2.key \
      --transport-tls-ca ./certs/cluster-ca.crt \
      --discovery-seed-hosts 127.0.0.1:9300

Use --transport-host to set the bind address. Use --transport-advertise-host and --http-advertise-host to publish addresses that other machines can reach. Use --path-repo to configure shared filesystem snapshot roots.

## Snapshots

The default snapshot repository root is ./data/repositories. Additional filesystem roots can be set with --path-repo. A repository location stays inside one configured root.

    curl --cacert ./data/security/http/http-ca.crt \
      -u "elastic:$ELASTICSEARCH_PASSWORD" \
      -H 'content-type: application/json' \
      -X PUT https://127.0.0.1:9200/_snapshot/local-backup \
      -d '{"type":"fs","settings":{"location":"daily"}}'

    curl --cacert ./data/security/http/http-ca.crt \
      -u "elastic:$ELASTICSEARCH_PASSWORD" \
      -X PUT 'https://127.0.0.1:9200/_snapshot/local-backup/before-upgrade?wait_for_completion=true'

## Compatibility and documentation

The [Elasticsearch API Specification](https://github.com/elastic/elasticsearch-specification) is the reference for endpoint names and request and response shapes. The [API inventory](docs/api-inventory.md) lists endpoint status, and the [roadmap](ROADMAP.md) shows planned work.

## Build and package

    npm ci
    npm run build
    npm run typecheck
    npm pack --dry-run
