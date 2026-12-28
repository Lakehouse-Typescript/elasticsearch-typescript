# Elasticsearch TypeScript — Document indexing and full-text search

Index JSON documents and search them through Elasticsearch-compatible REST APIs in Node.js. Run an embedded server for tests or keep indices on disk across restarts. This independent implementation targets Elasticsearch 9.6.

Node.js 22.15+ · [`elasticsearch-typescript` on npm](https://www.npmjs.com/package/elasticsearch-typescript) · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/elasticsearch-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/elasticsearch-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) · [Notice](NOTICE)

## Quick start

```sh
npm install elasticsearch-typescript
```

### Create and search data

Save this as `search.mjs` and run `node search.mjs`. The test server chooses an available port and uses temporary storage.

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

The search prints `Trail shoe`. The refresh makes the document searchable immediately. Closing the server removes its temporary files.

For persistent data, [start the HTTPS server](https://github.com/Lakehouse-Typescript/elasticsearch-typescript/blob/main/GUIDE.md#install-from-npm) and use the generated CA certificate for local requests.

[Server guide](https://github.com/Lakehouse-Typescript/elasticsearch-typescript/blob/main/GUIDE.md) · [Query behavior](docs/search-behavior.md) · [API inventory](docs/api-inventory.md) · [Snapshots](https://github.com/Lakehouse-Typescript/elasticsearch-typescript/blob/main/GUIDE.md#snapshots)
