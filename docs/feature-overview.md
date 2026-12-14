# Implemented features

This guide summarizes the feature areas available in the server. The [API inventory](api-inventory.md) lists support by endpoint. The [roadmap](../ROADMAP.md) describes planned work.

## Search and analytics

Search Applications provide saved query templates with parameter validation, managed index aliases, query rendering, and search execution. Synonym sets provide durable Solr-format rules, paginated management, search-time analyzer expansion, and analyzer reloads. Enrich policies materialize match, range, and geo-match reference data for the ES|QL `ENRICH` command and ingest `enrich` processor.

kNN evaluation compares seedable vector samples against configurable baselines and reports recall, query counts, duration, and vector operation totals. The endpoint supports inline vectors and samples from stored documents, plus task retrieval when `wait_for_completion=false`.

Indexed `dense_vector` fields use per-shard TypeScript HNSW graphs for approximate kNN candidate retrieval. Searches support `k`, `num_candidates`, and prefilters, then score retained candidates against the original vectors. `flat` vector indexing and `dense_vector` queries use exact similarity scoring.

Geo-shape mappings accept GeoJSON and WKT points, lines, polygons, envelopes, multi-shapes, and geometry collections. Inline and indexed-shape `geo_shape` queries compare `geo_point` and `geo_shape` fields using `intersects`, `contains`, `within`, and `disjoint` relations.

Event Query Language (EQL) searches execute event matches, ordered sequences, grouped samples, missing-event clauses, `maxspan`, `until`, `with runs`, `head` and `tail` pipes, and asynchronous searches with stored results and status retrieval.

Graph Explore builds weighted term vertices and document co-occurrence connections from a seed query, with include/exclude controls, recursive hops, field-specific thresholds, and optional significance weighting.

ES|QL query endpoints execute local `FROM` and `ROW` pipelines with filtering, projection, field calculations, sorting, limits, multi-value expansion, grouped aggregates, lookup joins against lookup-mode indices, executed enrich policies, and `DISSECT`/`GROK` log parsing. Synchronous queries return row or column results in JSON, YAML, CSV, TSV, or text formats; asynchronous queries support status, stopping, and result retrieval. Data source, dataset, and view definitions use the durable cluster metadata store.

Painless support validates and runs common expressions and statements in the script execute contexts, Query DSL script filters and scores, `terms_set` thresholds, ingest script processors and conditions, and search `runtime_mappings`. Runtime values participate in filtering, sorting, requested fields, highlighting, and aggregations while `_source` remains the indexed document. The interpreter provides document values, `params`, score and filter results, runtime-field `emit`, and allowlisted string, collection, date, and `Math` methods. Context and language discovery, stored-script validation, and manage-privilege authorization follow the 9.6 script API.

## Data and cluster operations

Index Lifecycle Management stores versioned policies and per-index progress, runs due phases on the cluster coordinator, and supports policy usage reporting, manual step moves, failure retries, and policy removal. Lifecycle actions cover rollover, read-only settings, priority updates, force-merge completion, tier allocation settings, and index deletion.

Filesystem snapshot repositories support durable checksummed snapshots, status, clone, delete, and restore of indices and data streams, with optional global-state restoration. Snapshot locations resolve under configured `path.repo` roots.

CCR follower backing indices can form replicated data streams. Promotion enables locally managed rollover, and a matching local data stream template supplies settings for each new backing index.

Snapshot Lifecycle Management stores versioned policies, schedules coordinator-only snapshots with date-math names and UUID suffixes, applies count and age retention, and reports policy statistics and operation status.

Data transforms persist pivot and latest configurations, preview generated documents, execute checkpointed aggregations, maintain destination documents, and schedule continuous checkpoints on the elected coordinator.

Searchable snapshot APIs mount repository snapshots as read-only indices, retain repository and snapshot source settings, report per-index and shared-cache statistics, and expose shared-cache clearing.

The current foundation provides durable index and document operations, primary-shard storage with Elasticsearch Murmur3 routing and per-shard sequence numbers, single-document, bulk item, query-driven update/delete, and reindex writes routed through assigned primaries and coordinator proposals, allocation-aware shard snapshots and translogs with bounded peer recovery, committed-log hash validation, operation catch-up, and durable copy installation, shard-aware search and lookup APIs with coordinator fan-out to assigned shard owners, primary-first execution, replica retries, globally ordered hits, combined totals, and partial-failure reporting, TCP cluster membership with stable node identity and seed discovery, persisted accepted and committed voting configurations with dual-majority elections and event preparation during transitions, live node, health, cluster-state, and cluster-settings reporting, durable sniff and proxy remote-cluster configuration with `/_remote/info` reporting, indicator-based health reports for coordinator stability, shard availability, disk, ILM, and SLM, deterministic shard allocation plans across in-sync data nodes, CAT listings for indices, shards, nodes, recovery, aliases, counts, templates, repositories, snapshots, and health, recovery-stage reporting through `/_recovery` and `/_cat/recovery`, plus search-shard routing responses, consensus-committed persistent and transient settings, cluster read-only blocks, bulk and multi-get writes, multi-term-vector retrieval, term vectors for stored and artificial documents with term statistics, ranking evaluation across precision, recall, mean reciprocal rank, discounted cumulative gain, and expected reciprocal rank with templated requests, composable and component templates, data streams with timestamped backing indices, rollover, searchable and writable aliases, and atomic backing-index modifications, ingest pipeline CRUD and simulation, common field-transform processors on document, bulk, and reindex writes, mapping inference, aliases, durable Mustache search templates with rendering, single and multi-search execution, Query DSL search with BM25 scoring, highlighting, nested queries, compound scoring, conditional `minimum_should_match`, `terms_set` matching against document thresholds, term-centric `combined_fields`, and phrase-prefix matching, common aggregations, dense-vector search with per-shard HNSW candidate graphs and exact scoring for retained vectors, filtered kNN retrieval, hybrid text/vector ranking and requested vector fields, `geo_point` mappings with distance, bounding-box, and polygon queries, expiring point-in-time snapshots with search-after pagination, scrolling search contexts, asynchronous search with status and result retrieval, term enumeration for autocomplete lookups, term suggestions with edit-distance scoring and frequency-based ranking, and completion suggestions with weighted prefix matching and duplicate filtering. Security includes native users and roles, bulk role creation and deletion with per-role results, role, realm, and API-key cache controls, node-level security statistics, durable role mappings with nested rule evaluation and fixed or Mustache-generated roles during native user authentication, API-key updates, grants, and cloning, scrypt password hashes, first-run `elastic` superuser bootstrap, Basic, API-key, and bearer-token authentication, password and client-credentials token grants with rotating refresh tokens, application privilege management, scoped application authorization, durable user profiles with activation, namespaced labels and data, search suggestions, profile privilege checks, and profile lifecycle controls. See [ROADMAP.md](./ROADMAP.md) for the feature sequence and the [generated API inventory](./docs/api-inventory.md) for the 9.6 operation ledger.

Each distributed shard query reads documents from the assigned node's durable shard store and verifies its sequence against the current shard state before executing.

GET/HEAD requests for a document, `/_source`, and `/_mget` resolve indices, single-index aliases, and data streams in their existing order, then read from assigned durable shard copies. Reads prioritize primaries and retry through replica copies as needed. Multi-get keeps the requested document order and includes per-document status details. `/_count` runs an exact `size: 0` query on each assigned shard copy and returns merged counts with shard outcomes.

Peer recovery snapshots read from the assigned source store after validating its sequence, then install the recovered shard into the target's durable store.

Rollup jobs store durable date and terms summaries on the elected coordinator, with metric values, job controls and statistics, source and destination capability discovery, and aggregation searches over rollup and live indices.

Migration APIs create indices from existing mappings and settings, return deprecation and system feature migration information, and report data stream migration status for current-format backing indices.

Behavioral analytics collections use durable event data streams with collection discovery, event validation, and indexed `page_view`, `search`, and `search_click` events.

Fleet search routes reuse index search and multi-search with per-shard checkpoint waits, and expose global checkpoint reads with optional advancement waits.

## Security and integrations

Security query APIs search users, roles, and API keys with the documented Elasticsearch query subset, resource-specific sortable fields, pagination, and search-after values. API-key queries also support the documented aggregations and typed aggregation keys.

Service accounts include the built-in Elasticsearch accounts and durable user-managed accounts, versioned bearer tokens, credential listing, cache controls, role resolution at authentication time, and API-key grants from user-managed service tokens.

Cross-cluster API keys support search and replication scopes, document and field filters, certificate identities, expiration, metadata, and owner-scoped updates.

Security index settings expose the user-configurable replica count and auto-expand settings for the security, profile, and token indices. Updates are durable and travel with security feature snapshots.

Machine learning APIs expose cluster defaults and limits, per-node memory statistics, and a durable cluster-wide upgrade mode.

Custom inference endpoints call configured HTTP or HTTPS services for completion, reranking, text embeddings, and sparse embeddings. Native OpenAI endpoints support text and dense embeddings, completion, and streamed chat completion. Hugging Face endpoints support dense and sparse embeddings, reranking, completion, and chat completion, with streaming for both completion task types, bearer API keys, configurable rate limiting, endpoint model IDs, and rerank settings. Google AI Studio endpoints support dense text embeddings and Gemini completion, including streaming completion, with model-specific input task types, configurable embedding dimensions, API key protection, and a 360 request-per-minute default. Anthropic endpoints support completion, chat completion with tool calling, and streaming for both completion task types. Amazon Bedrock endpoints support completion and streamed chat completion with all six model providers, plus Titan and Cohere text embeddings; requests use AWS Signature Version 4, provider-specific embedding payloads, configurable rate limits, tool translation, and Converse streaming. Azure OpenAI endpoints support deployment-based text embeddings and completion, plus streamed chat completion with API key, Entra bearer token, or client-credential authentication. Mistral endpoints support text embeddings, completion, and streamed chat completion; Llama Stack endpoints support text embeddings, completion, and streamed chat completion. JinaAI endpoints support text and multimodal embeddings, typed float and binary vectors, and reranking. VoyageAI endpoints support text embeddings with float, int8, and binary vectors, plus reranking. Mistral and Llama embedding requests apply configured input truncation and provider batch sizes; JinaAI requests batch up to 2,048 inputs, and VoyageAI uses model-specific batch sizes. Inference service settings are encrypted with AES-GCM before durable storage, and secret fields are redacted when endpoints are read. Each data directory receives a local inference key. Set `ELASTICSEARCH_TS_INFERENCE_ENCRYPTION_KEY` to the same value of at least 16 characters on every node to share encrypted inference endpoints across a multi-node cluster.

Text structure APIs analyze indexed fields, supplied message lists, and uploaded text. Format detection covers delimited data, NDJSON, XML, and semi-structured logs, with field statistics, mappings, and ingest pipeline suggestions.

Centralized Logstash pipeline configurations are stored durably with their metadata and settings, with list, read, create, update, and delete API support.

GeoIP and IP location enrichment supports local MMDB files, checksum-verified Elastic database downloads, and MaxMind and IPinfo provider configurations with secure credentials. Downloads refresh on the configured schedule, expire stale files, and report database, temporary-file, cache, and downloader statistics.

License APIs report current license details and manage durable Basic, trial, and signature-verified license state.

Prometheus remote-write 1.0 accepts Snappy-compressed and uncompressed protobuf requests, routes samples and exemplars into durable metrics data streams, and supports label, series, metadata, build information, instant-query, and range-query endpoints. PromQL queries support selectors, arithmetic and comparison operators, vector matching, aggregations, and common range and vector functions. Metric labels are stored as time-series dimensions, with retry-safe sample IDs and Prometheus-compatible selector matching.

Watcher stores durable watch definitions with calendar, interval, and cron schedules; simple, search, HTTP, and chained inputs; condition evaluation; action acknowledgements; manual execution; and coordinator scheduling. Watch runs can index documents, write log messages, and issue configured webhook requests, with optional execution history, paginated metadata queries, settings, and node statistics.

XPack reports the implemented feature set and subsystem usage. Logs, OTEL Logs, and ECS Logs stream enablement is durable and checks for existing names before activation.
