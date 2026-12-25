# Changelog

## Unreleased

### Added

- Support `include`, `exclude`, `order` lists, `min_doc_count: 0`, `format` and `script` in `terms` aggregations, and `script` in metric aggregations.
- Support `sort`, `from`, `fields`, `docvalue_fields`, `highlight` and scores in `top_hits`.
- Return `meta` with every aggregation, and `*_as_string` values for metrics of dates or with a `format`.
- Support `_script` and `_geo_distance` sorts, and `nested` with a `filter` in sorts.
- Support queries, sorts and aggregations on `_index`, `_routing` and `_ignored`, and queries on `_id`. `_index` also matches aliases and data streams.
- Support `typed_keys` and `rest_total_hits_as_int` in searches. The official Java and .NET clients need `typed_keys` to read aggregations.
- Return `_ignored` with hits, and the shared value with collapsed hits.

### Changed

- Searches count up to 10,000 hits unless `track_total_hits` is set, and report larger totals as `"relation": "gte"`. `track_total_hits: false` leaves the total out. Scrolls and `_count` stay exact.
- Aggregating or sorting on `text` fields without `fielddata`, or on fields without `doc_values`, returns a 400 error. So do numeric aggregations on keywords, sorts on unmapped fields without `unmapped_type`, and queries on fields that are neither indexed nor have doc values.
- `terms` aggregations reject unknown options, a `size` of 0 and unknown `order` paths. Keys of boolean fields are `1` and `0`, with `key_as_string`.
- Strings sort by code point instead of by language rules, and `ip` fields sort by address.
- Pivot transforms create their destination with mappings deduced from the source, so that grouped keywords stay keywords.
- Searches, sorts, aggregations and highlighting are several times faster. Queries read matching documents from the index instead of testing every document, and only the hits of the requested page are sorted.
- Requests no longer copy the mappings of every index on the node, so they stay fast on nodes with many indices.
- Dates in custom formats, such as `yyyy/MM/dd`, are parsed much faster when documents are indexed and in ES|QL.
- ES|QL reads tables of more than 10,000 rows in two searches instead of one for every 10,000 rows, and `index.max_result_window` no longer limits it.
- `match` with `operator: and` requires all terms and ignores `minimum_should_match`.

### Fixed

- Searches use the indexed values of a document instead of its JSON. `copy_to`, `null_value`, coercion, `ignore_malformed`, `ignore_above`, `enabled: false` and `normalizer` now apply to queries, sorts, aggregations, SQL, ES|QL and EQL alike. `_source` is returned as it was sent.
- Field names with dots, such as `"log.level"`, are mapped as objects and can be searched.
- Queries on `_id` and `_index` matched nothing, so `_delete_by_query` with `must_not` on `_id` deleted the documents that it should keep.
- `filter` and `filters` aggregations use the mapping, so multi-fields, aliases, IP ranges and nested fields match.
- Transforms can group and select by multi-fields such as `user.keyword`. They produced no documents before.
- `date_histogram` keys use the format of the date field.
- `exists` finds values in objects, aliases, and geo, vector, range, completion and flattened fields. It returned no hits for them unless it was combined with other clauses.
- `match` on a multi-field, such as `title.en`, analyzes the query with the analyzer of that multi-field.
- Sorts on `long` and `unsigned_long` fields order integers beyond 2^53 by value when they were sent as strings.
- `prefix` queries with an empty value and `wildcard` queries for `*` no longer match documents without the field.
- A `date_histogram` or `histogram` with sub-aggregations works inside other bucket aggregations. Such searches could fail with a 503 error.

## 0.3.0 — 2026-12-24

### Added

- Accept `gzip` and `deflate` request bodies, as sent by Elasticsearch clients with compression enabled.
- Support `script`, `max_docs`, `conflicts`, `source.slice`, `dest.routing` and `dest.version_type` in `_reindex`.
- Support `track_scores` in searches.
- Return `_routing` with documents and search hits that use custom routing.
- Return a `Location` header when a document is created.
- Include `root_cause` in error responses and the cause of each failed shard in failed searches.

### Changed

- Creating an index or other resource that already exists returns HTTP 400 instead of 409, as Elasticsearch does.
- Search and multi-search reject unknown top-level keys, and query objects with more than one key, instead of ignoring them.
- `_reindex` rejects options it does not support, such as `source.remote`, instead of ignoring them.
- `_settings` and get index responses return setting values as strings under `index`, with `creation_date`, `provided_name` and `uuid`.
- Sort values and `terms` bucket keys of `date` fields are epoch milliseconds. Buckets have a `key_as_string`, and `fields` returns dates in the mapping format.
- Hits sorted only by fields have a null `_score` and `max_score` unless `track_scores` is set.

### Fixed

- Queries on `date` fields compare points in time instead of strings, so different notations of a date match. `lte` and `gt` cover the whole day, month or rounded unit, and `range` honours `format` and `time_zone`.
- SQL, ES|QL and EQL read dates in the mapping format and compare them with date literals. SQL returns grouped, distinct, `MIN` and `MAX` dates as ISO 8601 timestamps.
- Dates in custom mapping formats sort and aggregate correctly, and dates without a time zone are UTC instead of the server's time zone.
- `term`, `terms`, `match` and `range` queries on `long` and `unsigned_long` fields distinguish integers beyond 2^53. Query-driven updates and deletes no longer select neighbouring values.
- `_count` and `_explain` honour the `q` parameter.
- A node that listens on a system-assigned HTTP port (`port: 0`) announces it to the cluster at once. Writes to its shards could fail with 503 for up to a second.
- `_source` filtering supports wildcards on nested paths, fields inside arrays, and exclusions of nested fields. An exclusion no longer removes a top-level field with the same name.
- Integers beyond 2^53 keep their exact value in `_source` and `fields`.
- Documents can use field names such as `constructor` and `toString`.
- The `fields` option keeps repeated values.
- `max_score` covers the whole result on later pages.

### Performance

- `_reindex`, `_update_by_query` and `_delete_by_query` write documents in batches on single-node clusters.
- `date_histogram` in UTC and `max`, `min` and `stats` on dates avoid a time zone lookup per document.

## 0.2.0 (2026-12-23)

### Added

- Add `filter_path` and `pretty` to JSON REST responses, with dotted paths and wildcard matches.
- Add CLI help and version output, plus clear errors for unknown options and missing values.

### Fixed

- Align REST search metadata and malformed bulk item handling with Elasticsearch response conventions.

## 0.1.0 (2026-12-20)

### Added

- Initial npm package for a self-hosted TypeScript search server with durable local storage.
- Search APIs for Query DSL, ES|QL, nested documents, parent-child joins, and aggregations.
- Cluster coordination and cross-cluster replication, including leader restore, retention, and statistics actions.
- Built-in security, HTTPS, and generated TLS certificate verification.

### Fixed

- Search, multi-search, scroll, and async search hits include `_version`, `_seq_no`, `_primary_term`, and `sort` only when the request asks for them, as Elasticsearch does.
- Scroll pages redact watcher history secrets like other search responses.
- A bulk request with a malformed action line is rejected before any item is written. A malformed document line fails only its own item with `document_parsing_exception`.
- Document IDs longer than 512 bytes are rejected.
- CAT APIs print a header row for `v`, align their columns, and return strings in JSON. `_cat/indices` and `_cat/health` report the Elasticsearch columns and support `h`, `s`, and `help`. `_cat/health` reports its epoch in seconds and matches `_cluster/health`.
- The CLI reports unknown options, missing values, and invalid ports instead of ignoring them, and accepts `--option=value`.
