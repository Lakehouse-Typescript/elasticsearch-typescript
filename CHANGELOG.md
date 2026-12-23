# Changelog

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
