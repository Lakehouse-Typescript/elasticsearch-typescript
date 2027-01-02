# Elasticsearch TypeScript - Index JSON documents and run full-text searches

Start a temporary search server in a Node.js test or keep indexes on disk between runs. This independent implementation targets the Elasticsearch 9.6 REST API.

Node.js 22.15+ · [`elasticsearch-typescript` on npm](https://www.npmjs.com/package/elasticsearch-typescript) · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/elasticsearch-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/elasticsearch-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) · [Notice](NOTICE)

## Quick start

Index a product called `Trail shoe` on a local test server and find it by searching for `trail`.

```sh
npm install elasticsearch-typescript
```

### Create and search data

Save this as `search.mjs`. The test server picks a free port.

```js
import { createElasticsearchTestServer } from 'elasticsearch-typescript/testing';

const server = await createElasticsearchTestServer();
try {
  const send = async (method, path, body) => {
    const response = await fetch(server.url + path, {
      method,
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(body),
    });
    if (!response.ok) throw new Error(await response.text());
    return response.json();
  };

  await send('PUT', '/products', {});
  await send('PUT', '/products/_doc/1?refresh=true', { name: 'Trail shoe' });
  const result = await send('POST', '/products/_search', {
    query: { match: { name: 'trail' } },
  });
  console.log(result.hits.hits[0]._source.name);
} finally {
  await server.close();
}
```

Run `node search.mjs` to print `Trail shoe`. The search works immediately because the write includes `refresh=true`. Closing the server cleans up its temporary files.

For persistent data, [start the HTTPS server](https://github.com/Lakehouse-Typescript/elasticsearch-typescript/blob/main/GUIDE.md#install-from-npm) and use the generated CA certificate for local requests.

## Command line

Run `npx elasticsearch --help` to see available options. Run `npx elasticsearch --version` to check the installed version.

For a server you can return to, choose a data directory and port with `npx elasticsearch --data ./search-data --port 9201`. The quick start uses a temporary server, so index the product again on the new endpoint.

[Server guide](https://github.com/Lakehouse-Typescript/elasticsearch-typescript/blob/main/GUIDE.md) · [Query behavior](docs/search-behavior.md) · [API inventory](docs/api-inventory.md) · [Snapshots](https://github.com/Lakehouse-Typescript/elasticsearch-typescript/blob/main/GUIDE.md#snapshots)

## Run the example locally

From the repository root, run `npm run demo` after installing dependencies to try the [local example](examples/quickstart.mjs). The search returns `Trail shoe`.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `elasticsearch`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `elasticsearch` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/elasticsearch" --version
```
