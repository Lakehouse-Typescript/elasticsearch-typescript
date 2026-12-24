import assert from "node:assert/strict";
import test from "node:test";

import { filterSource } from "../dist/core/source-filter.js";
import { createElasticsearchTestServer } from "../dist/testing/index.js";

const beyondSafe = "9007199254740993";
const maxLong = "9223372036854775807";

const source = {
  id: 1,
  title: "x",
  owner: { name: "ada", address: { city: "Paris", zip: "75001" }, empty: {} },
  comments: [{ author: "bo", text: "hi" }, { author: "cy" }],
  tags: ["p", "q"],
  "dotted.name": 1,
};

test("_source patterns select objects, nested paths, and fields inside arrays", () => {
  assert.deepEqual(filterSource(source, [], []), source);
  assert.deepEqual(filterSource(source, ["owner"], []), { owner: source.owner });
  assert.deepEqual(filterSource(source, ["owner.*"], []), { owner: source.owner });
  assert.deepEqual(filterSource(source, ["owner.address.city"], []), { owner: { address: { city: "Paris" } } });
  assert.deepEqual(filterSource(source, ["*.city"], []), { owner: { address: { city: "Paris" } } });
  assert.deepEqual(filterSource(source, ["comments.text"], []), { comments: [{ text: "hi" }] });
  assert.deepEqual(filterSource(source, ["comments.author"], []), { comments: [{ author: "bo" }, { author: "cy" }] });
  assert.deepEqual(filterSource(source, ["t*"], []), { title: "x", tags: ["p", "q"] });
  assert.deepEqual(filterSource(source, ["dotted.name"], []), { "dotted.name": 1 });
  assert.deepEqual(filterSource(source, ["missing"], []), {});
});

test("_source exclusions win over inclusions and only touch the named path", () => {
  const { title, ...withoutTitle } = source;
  assert.equal(title, "x");
  assert.deepEqual(filterSource(source, [], ["title"]), withoutTitle);
  assert.deepEqual(filterSource(source, [], ["*"]), {});
  assert.deepEqual(filterSource(source, ["owner"], ["*.zip", "owner.empty"]), { owner: { name: "ada", address: { city: "Paris" } } });
  assert.deepEqual(filterSource({ author: 1, comments: source.comments }, [], ["comments.author"]),
    { author: 1, comments: [{ text: "hi" }, {}] });
});

test("_source filtering keeps fields named like built-in properties", () => {
  const document = JSON.parse('{"__proto__":{"a":1},"constructor":{"b":2},"c":3}');
  assert.equal(JSON.stringify(filterSource(document, ["__proto__", "constructor.b"], [])), '{"__proto__":{"a":1},"constructor":{"b":2}}');
  assert.equal(JSON.stringify(filterSource(document, [], ["c"])), '{"__proto__":{"a":1},"constructor":{"b":2}}');
});

test("documents return integers beyond 2^53 exactly as they were indexed", { timeout: 30_000 }, async () => {
  const elasticsearch = await createElasticsearchTestServer();
  const request = async (method, path, body, contentType = "application/json") => {
    const response = await fetch(`${elasticsearch.url}${path}`, {
      method,
      signal: AbortSignal.timeout(10_000),
      ...(body === undefined ? {} : { headers: { "content-type": contentType }, body }),
    });
    const text = await response.text();
    assert.ok(response.ok, `${method} ${path}: ${text}`);
    return text;
  };
  const assertExact = (label, text) => {
    assert.ok(text.includes(beyondSafe), `${label}: ${text}`);
    assert.ok(text.includes(maxLong), `${label}: ${text}`);
  };
  try {
    const document = `{"id":${beyondSafe},"ids":[${maxLong},5],"owner":{"id":${beyondSafe}},"ratio":0.30000000000000004}`;
    for (const id of [1, 2]) await request("PUT", `/ids/_doc/${id}?refresh=true`, document);

    assert.equal(await request("GET", "/ids/_source/1"), document);
    assertExact("get", await request("GET", "/ids/_doc/1"));
    assertExact("mget", await request("POST", "/ids/_mget", '{"ids":["1"]}'));
    assertExact("search", await request("POST", "/ids/_search", "{}"));
    assertExact("filtered source", await request("POST", "/ids/_search", '{"_source":["id*"]}'));
    assertExact("filter_path", await request("POST", "/ids/_search?filter_path=hits.hits._source.id*", "{}"));
    assertExact("msearch", await request("POST", "/_msearch", '{"index":"ids"}\n{}\n', "application/x-ndjson"));
    assertExact("top_hits", await request("POST", "/ids/_search", '{"size":0,"aggs":{"top":{"top_hits":{}}}}'));
    assertExact("fields", await request("POST", "/ids/_search", '{"_source":false,"fields":["id","ids"]}'));

    const firstPage = await request("POST", "/ids/_search?scroll=1m&size=1", "{}");
    assertExact("scroll", firstPage);
    const scrollId = JSON.parse(firstPage)._scroll_id;
    assertExact("scroll page", await request("POST", "/_search/scroll", JSON.stringify({ scroll: "1m", scroll_id: scrollId })));

    const submitted = await request("POST", "/ids/_async_search?keep_on_completion=true&wait_for_completion_timeout=5s", "{}");
    assertExact("async search", submitted);
    assertExact("stored async search", await request("GET", `/_async_search/${JSON.parse(submitted).id}`));

    await request("POST", "/ids/_update/1?refresh=true", '{"doc":{"extra":1}}');
    assertExact("partial update", await request("GET", "/ids/_source/1"));
    await request("POST", "/_reindex?refresh=true", '{"source":{"index":"ids"},"dest":{"index":"copy"}}');
    assert.equal(await request("GET", "/copy/_source/2"), document);
  } finally {
    await elasticsearch.close();
  }
});
