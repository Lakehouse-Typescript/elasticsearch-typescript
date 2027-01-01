# Search behavior

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

## Search contexts

Scrolls and points in time share a limit of 64 open contexts. Clear scrolls and close points in time when finished to make room for new searches. Both retain a consistent view of the indexed documents.

## Index permissions

Reads use the concrete indices resolved from the request. Document queries and field grants apply to searches, counts and document retrieval. Alias filters apply to searches, counts, and query-driven updates and deletes. Document GET requests resolve aliases to the backing index by ID. Grants within a role set combine by union. API key restrictions intersect with the owner's grants.

Field grants support field patterns and an `except` list. Document restrictions support `match_all`, `match_none`, `bool`, `term`, `terms`, `match`, `prefix`, `wildcard`, `range`, `exists`, `ids` and `simple_query_string` queries. Restricted reads use the coordinator's replicated state.

## Indexed values

Searches use the values indexed by the mapping. `copy_to`, `null_value`, coercion, `ignore_above`, `ignore_malformed` and keyword normalizers therefore apply to queries, sorts, aggregations, `fields`, SQL, ES|QL and EQL. A key with dots, such as `"log.level"`, is the same field as `level` inside a `log` object. `_source` is always returned as it was sent.

Hits list the fields whose values were left out in `_ignored`, which can also be queried. To search a field, include it in the mapping and enable indexing on its parent objects.

Queries, sorts and aggregations can use `_index` and `_routing`, and queries can use `_id`. `_index` matches the name of an index, its aliases and its data stream.

Strings sort by code point, so uppercase letters come before lowercase ones. Add a sub-field with a `lowercase` normalizer for case-insensitive sorting.

## Totals

Searches count up to 10,000 hits. Larger totals are reported as `{ "value": 10000, "relation": "gte" }`. Set `track_total_hits` to `true` for the exact number, to another limit, or to `false` to leave the total out. Scrolls and `_count` are always exact.

## Search fields and buckets

Searches support mapped multi-fields, IP ranges and CIDR terms, and field collapse on keyword, numeric, date, IP and boolean fields. Collapse selects the first hit per field value in sort order while retaining the original total hit count, and returns the shared value in `fields`. With `search_after`, sort by the collapse field alone.

The `ip_range`, `geohash_grid` and `significant_terms` aggregations produce buckets with child aggregations. Date `min` and `max` results include a formatted value. Unknown query, aggregation and analyzer names return a 400 response.

For sorts and aggregations, use a keyword sub-field with doc values or enable `fielddata: true` on a `text` field. Disabled fielddata on text and `doc_values: false` on other fields return HTTP 400. If the sort field is unmapped across all searched indices, set `unmapped_type` to resolve the 400 response.

Use `collapse` on its own to select one hit per value. Combining it with `inner_hits` returns HTTP 400, as do `adjacency_matrix` aggregations.

Use a recognized top-level key and a single query type per query object. Unknown top-level keys, unknown queries and multi-key query objects return `parsing_exception`. Set `track_scores` to include scores on field-sorted hits. The default `_score` for these hits is null.

## Large integers

Documents keep integers beyond 2^53 exactly as they were indexed. `_source`, `fields`, partial updates and `_reindex` return the original digits. `term`, `terms`, `match` and `range` queries on `long` and `unsigned_long` fields compare every digit.

Sorting on these fields returns exact JSON numbers, including when selecting the minimum or maximum of an array. Use a lossless JSON parser to read the last hit's `sort` values in JavaScript. Plain `JSON.parse` can round them before you send the next request. For `search_after`, you can send each integer as a JSON number or a decimal string, for example `"search_after": ["18446744073709551614"]`.

Search templates, scripts, aggregations and calculated sort modes (`sum`, `avg`, `median`) can still round large integers. Use a `keyword` field to group large identifiers exactly.

## Dates

Dates default to UTC. Queries accept the mapping `format`, or the `format` and `time_zone` of a `range` query, and date math such as `now-1d/d`.

A query date stands for the whole unit that it names. `term` on `2024-01-31` matches any time that day, `lte` includes the day and `gt` starts after it. Date math that rounds, such as `2024-01-31||/M`, works the same way. Sort values and `terms` bucket keys of `date` fields are epoch milliseconds, and `fields` returns dates in the mapping format.

Sort a mapped `date_nanos` field to keep the order of events within a millisecond. ISO 8601 timestamps with different UTC offsets compare by instant, including all nine fractional digits. For equal instants, add a unique second sort key, for example `"sort": ["stamp", "receipt"]`. Use the complete `sort` array from the last hit as the next page’s `search_after`. The timestamp keeps its original spelling.

SQL, ES|QL and EQL return dates as ISO 8601 timestamps in any mapping format. A date literal such as `'2024-01-31'` represents midnight at the start of that day in these query languages.

## Reindex and query-driven writes

`_reindex` supports `max_docs`, `conflicts`, `script`, `source.query`, `source.slice`, `dest.op_type`, `dest.pipeline`, `dest.routing` and `dest.version_type`. A script can change `ctx._source` and set `ctx.op` to `index`, `create`, `noop` or `delete`. Other `ctx` metadata is read-only. For an HTTP 400 response, check the request against the options above. For example, `source.remote` returns HTTP 400.

`_reindex`, `_update_by_query` and `_delete_by_query` stop at the first version conflict unless `conflicts` is `proceed`. A stopped or cancelled request keeps the documents it has already written and reports their count. Responses that list failures still have HTTP status 200.

## Compressed requests

Request bodies can use `Content-Encoding: gzip` or `deflate`. The request size limit applies to the decompressed body. Other encodings return a 415 error. The server sends uncompressed responses.

## Aggregation limits

The `search.max_buckets` cluster setting limits the total number of buckets
in a search response, including nested aggregations. It defaults to 65,536.
Set it through the cluster settings API to match the available memory and
expected response sizes. Requests that exceed the limit return
`too_many_buckets_exception`. Aggregations support up to 64 levels of nesting.

## ES|QL source size

ES|QL reads up to 1,000,000 source rows by default. Queries that exceed the limit return an error so aggregations can use the complete source. The programmatic `executeEsql` API accepts a lower `maxRows` value.

## Recovery

The event log checkpoints after 10,000 new entries, with a check every minute. Checkpoints retain current shard documents, sequence numbers, retention leases and metadata. The log keeps its original position and hash so nodes can resume replication.

Joining nodes download checkpoints in chunks and then replay subsequent events. Shard snapshots and translogs provide the current document state. Checkpoint creation waits for active shard recovery sessions to finish.
