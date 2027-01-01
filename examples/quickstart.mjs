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
