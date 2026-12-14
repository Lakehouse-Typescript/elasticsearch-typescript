# Development roadmap

The implementation is organized around the Elasticsearch 9.6 API contract and grows from the storage and search core outward.

## Current foundation

- TypeScript HTTP server with index, document, bulk, multi-get, search, multi-search, and count routes
- Hash-linked durable event log with a persisted commit watermark and committed-event replay during startup
- Fsynced per-index, per-shard translogs with sequence validation, startup replay, and migration from committed document events
- Allocation-aware shard stores with bounded network snapshot transfer, source snapshots read from assigned durable copies, committed event-log hash validation, shard-operation catch-up, durable copy installation, and cleanup when copies move
- Cluster-wide flush coordination across data nodes holding allocated shard copies
- Filesystem snapshot repositories with durable checksummed snapshots, status, clone, delete, and index/data-stream restore
- Searchable snapshot APIs to mount repository data as read-only indices, report index and shared-cache statistics, and clear shared-cache state
- Primary-shard document stores with Elasticsearch Murmur3 routing, routing-shard scaling, and per-shard sequence numbers
- Shard-aware search reduction, routed document reads and writes, search-shard discovery, and coordinator fan-out for standard search requests with durable local shard reads, sequence checks, primary-first execution, replica fallback, merged hits and totals, and partial-failure reporting; GET/HEAD document reads, `/_source`, and `/_mget` use assigned durable shard copies while preserving target order and returning per-document shard errors
- TCP cluster membership with persisted node identities, seed discovery, heartbeat liveness, live `_nodes`, per-node REST-action, aggregation, and snapshot repository metering reports, CAT node/allocation/task/thread-pool/circuit-breaker reports, per-node hot-thread CPU and sampled JavaScript heap-allocation profiling through Node's V8 Inspector, cluster health/state, subsystem info, shard listings, and search-shard reporting
- Secure settings reload for selected nodes and TLS-protected cluster-wide reloads, with readers for Elasticsearch keystores and encrypted TypeScript keystores
- Dangling index discovery, import, and delete across live nodes, preserving shard data for deliberate recovery
- Majority-vote coordinator elections requiring candidates to match voters' hash-linked log positions and hashes, persisted last-accepted and last-committed voting configurations, dual-majority elections and event preparation while a configuration transition is pending, exclusion-aware voter admission, term and commit watermarks, committed-event replay, catch-up for reconnecting nodes, metric-filtered cluster-state snapshots, and durable cluster settings with read-only blocks
- Durable shard allocation assignments with manual move, cancel, replica allocation, empty-primary and stale-primary reroute commands, dry-run state, same-shard placement checks, coordinator-driven primary promotion, and network recovery when eligible data nodes change
- Document writes require the voting majority plus preparation on the primary and every currently allocated shard-copy node; writes fail when the primary shard is unassigned
- Single-document, bulk item, query-driven update/delete, and reindex writes route to assigned primaries, which propose their events for coordinator commit; asynchronous reindex and by-query tasks expose progress, cancellation, initial throttling, live rethrottling, and durable result documents in the hidden `.tasks` index. By-query requests accept search-style `q` expressions, update ingest pipelines, refresh flags, manual slices, and parallel automatic slices with parent-child task progress and controls
- Inverted postings for terms and exact values, with BM25 text scoring
- Dynamic field mapping, mapping updates, settings, aliases, legacy templates, and composable/component templates
- Data stream creation, alias migration, metadata, statistics, CCR data stream following and promotion, rollover, timestamp validation, template-inherited lifecycle configuration, minimum lifecycle rollover, effective retention, scheduled downsampling and cleanup, TSDS downsampling with aggregate and last-value sampling, searchable and writable aliases, and atomic backing-index add/remove/delete operations
- Prometheus remote-write 1.0 protobuf ingestion with Snappy support, routed metrics and exemplar data streams, label-name encoding, metric type mappings, label and series metadata APIs, and PromQL instant and range queries with common functions and aggregations
- Ingest pipeline CRUD and simulation, including index-level default/final pipeline runs with request-local substitutions, mapping validation, Grok parsing with built-in and custom patterns, Painless script processors and conditions, and common field processors applied to document, bulk, and reindex writes
- Durable centralized Logstash pipeline configurations with list, read, create, update, and delete APIs
- Connector registry and sync-job APIs with durable records, filtered pagination, soft and hard deletion, connector configuration, check-ins, filtering controls, and worker lifecycle updates
- License information, Basic and trial status, Basic and trial activation, signed license updates, and removal with durable cluster state
- Query DSL filters, nested queries, compound scoring, conditional `minimum_should_match`, `terms_set` queries, `combined_fields`, phrase-prefix matching, sorting, search-after pagination, highlighting, and common metrics, bucket, and date aggregations
- Dense-vector mappings with array and base64 input, per-shard TypeScript HNSW graphs for indexed float, byte, and bit vectors, filtered kNN with `k` and `num_candidates`, exact scoring for retained candidates, hybrid text/vector ranking, and requested vector fields
- kNN evaluation with sampled baselines, recall and vector-operation reporting, and completed task result retrieval
- Machine learning defaults and node memory reporting, durable cluster-wide upgrade mode, snapshotable anomaly-job and datafeed configuration, online anomaly scoring with per-series baselines, normalized log categorization and category result APIs, mean-and-variance time-series forecasts, continuously scheduled raw and aggregated datafeeds, composite aggregation paging, datafeed previews, persisted bucket and record results with influencer and overall-bucket views, durable model snapshots with revert and upgrade controls, retention-aware result and snapshot cleanup, forecast expiry cleanup, pure-TypeScript data frame classification, regression and outlier analysis, data frame analytics job lifecycle, previews, evaluation and statistics, datafeed search statistics, model-memory estimates, job flush/reset controls, durable ML filters and calendar events, trained model definitions with chunked upload and aliases, tree-ensemble regression and classification inference with feature encoders, and deployment lifecycle and statistics
- Inference endpoint registry with durable, secret-redacted custom HTTP endpoints, AES-GCM encrypted service settings, templated requests, JSONPath response mapping for text and sparse embeddings, reranking and completion, native OpenAI text and dense embeddings with completion, Hugging Face dense and sparse embeddings, reranking, completion and chat completion with streaming, Google AI Studio dense embeddings and completion with streaming, Anthropic completion and chat completion with tool translation and streaming, Amazon Bedrock completion and chat completion across six providers with AWS Signature Version 4, Titan and Cohere embeddings, tool translation, rate limiting, and Converse streaming, Azure OpenAI deployment-based embeddings and completion with streamed chat completion, API key, Entra bearer, or OAuth client credentials, Mistral and Llama text embeddings with completion, JinaAI text and multimodal embeddings with typed vectors and reranking, VoyageAI text embeddings with typed vectors and reranking, Cohere v2 embedding, reranking, completion and streaming mappings, provider task settings, and secured endpoint lifecycle and inference routes
- Text structure analysis for indexed fields, message lists, and delimited, NDJSON, XML, and semi-structured text
- `geo_point` mappings with common coordinate formats, distance, bounding-box, and polygon queries, including query coercion and unmapped-field handling
- GeoJSON and WKT `geo_shape` mappings for geometry collections and multi-shapes, with inline and indexed-shape `intersects`, `contains`, `within`, and `disjoint` queries on `geo_point` and `geo_shape` fields
- Binary Mapbox vector tile search with PBF encoding, geotile and geohex aggregation layers, buffered geometry clipping, label points, and search metadata
- Expiring point-in-time snapshots with open, search, TTL extension, and close operations
- Scroll search contexts with stable snapshots, page retrieval, and cleanup
- Asynchronous search with configurable initial waits, retained results, status, and expiry
- Durable Mustache search templates with rendering and search execution
- Painless source validation, common expression and statement execution, script context and language discovery, update scripts that mutate `ctx._source` and select index, delete, or no-op operations across document and query-driven updates, Query DSL script filters and scores, `terms_set` thresholds, ingest script processors and conditions, and search `runtime_mappings` integrated with query, sort, fields, highlighting, and aggregations
- Search Applications with durable configuration, managed index aliases, JSON Schema template-parameter validation, query rendering, and search execution
- SQL REST query execution and translation for SELECT projections, predicates, sorting, paging, grouping, and common aggregates
- ES|QL query routes for local `FROM` and `ROW` pipelines, with filtering, projection, field calculations, sorting, limits, multi-value expansion, grouped aggregates, lookup joins against lookup-mode indices, executed `ENRICH` policies, and `DISSECT`/`GROK` log parsing
- Durable match, range, and geo-match enrich policies with execution snapshots, policy APIs, stats, ES|QL lookup, and ingest processor integration
- Asynchronous ES|QL query submission, status, stopping, result retrieval, and query information
- Task listing, inspection, grouping, and cancellation for asynchronous EQL and ES|QL work, with enrich execution status
- Node statistics from process, V8, operating-system, filesystem, and shard-allocation state, with cluster-level summaries
- Durable ES|QL data source, dataset, and view definitions with CRUD routes and dataset/source reference checks
- Synonym set and rule APIs with durable storage, Solr-format validation, append-or-replace updates, paginated reads, search-time query expansion, and analyzer reloads
- Prefix term enumeration with case handling and search-after pagination
- Term suggesters with indexed-term edit-distance candidates, frequency modes, score or frequency ranking, and shared request text
- Completion suggesters with prefix matching, weighted inputs, duplicate filtering, and source filtering
- Query-based update, delete, and reindex operations
- Term vectors for stored and artificial documents, with multi-document retrieval, positions, offsets, and field statistics
- Ranking evaluation for precision, recall, mean reciprocal rank, discounted cumulative gain, and expected reciprocal rank, including template-backed query sets
- Open and closed index states with enforced read, write, read-only, and metadata blocks; cluster health and statistics; CAT listings for indices, shards, nodes, allocations, active tasks, aliases, counts, templates, repositories, and snapshots; plus node statistics, recovery, and shard-store operations
- Clone, shrink, and split index APIs copy documents to the target shard layout while preserving mappings and validating the source block and shard-count requirements
- Field capability, text analysis, index and local-cluster resolution, per-field disk usage estimates, per-shard field usage statistics, flush, and index cache endpoints
- Native user and role storage with scrypt password hashes, first-run `elastic` superuser bootstrap, Basic authentication, API-key authentication and rotation, and cluster/index privilege checks
- Built-in and user-managed service accounts with durable tokens, credential listing, cache controls, bearer authentication, and API-key grants
- Cross-cluster API keys with search and replication access scopes, durable credentials, certificate identities, and owner-authorized updates
- Durable bearer-token issuance for password, client-credentials, and one-time refresh grants, with token authentication, expiration, and invalidation
- Durable user profiles with password and bearer-token activation, profile-scoped data updates, optimistic concurrency, search suggestions, profile privilege checks, enable/disable controls, and profile UID lookup on user and API-key records
- Paginated Security query APIs for users, roles, and API keys with resource-specific query and sort fields, search-after pagination, and API-key aggregations
- Durable application privilege definitions with create, read, delete, builtin listing, cache clearing, scoped global authorization, and action-aware user privilege checks
- Durable ILM policy definitions, per-index progress, coordinator phase execution, policy usage reporting, data tier migration, manual step moves, failure retries, and policy removal
- Durable SLM policy definitions, interval and cron scheduling, coordinator snapshot runs with date-math names, retention by age and count, operation mode, and global and per-policy statistics
- Durable data transforms with pivot/composite aggregation and latest-document execution, preview, destination reconciliation, checkpoint statistics, start/stop/reset controls, coordinator scheduling, and CAT reporting
- Durable rollup job configurations, coordinator scheduling, deterministic date/terms summary documents, metric aggregation, capability discovery, and restricted rolled-up searches
- Migration endpoints for source-backed index creation, deprecation reporting, system feature status, and current-format data stream migration controls
- Behavioral analytics collections with durable event data streams, collection discovery, event validation, and `page_view`, `search`, and `search_click` event ingestion
- Fleet search and multi-search routes with per-shard checkpoint waits and global checkpoint advancement reporting
- Durable Watcher definitions with interval, cron, and calendar triggers; simple, search, HTTP, and chained inputs; condition checks; action acknowledgement and activation; manual and coordinator-scheduled execution; optional history records; metadata search; settings; and node statistics
- Indicator-based cluster health reports for coordinator stability, shard availability, disk telemetry, ILM, and SLM
- XPack capability, Basic license, and subsystem usage reporting for the implemented server features
- Logs, OTEL logs, and ECS logs stream enablement with durable status and index-name conflict checks
- Graph Explore with query-seeded terms, analyzer-aware multifields, recursive co-occurrence hops, sample diversity, and significance weighting
- Feature discovery and reset routes with snapshot state for security, completed async searches, transforms, and watches
- Durable query rulesets with criteria evaluation, pinned and excluded documents, rule testing, and search integration
- Durable CCR auto-follow pattern configuration with validation, defaults, pause/resume lifecycle, snapshot persistence, and cluster replication
- CCR follower creation, Lucene commit bootstrap, shard operation polling, durable checkpoints, follower information and stats, data stream followers and promotion, pause/resume/unfollow, and retention lease acquisition, renewal, and removal with per-shard state
- Elasticsearch 9.6 native transport framing with TCP and transport handshakes, node discovery, cluster-state reads with selected index metadata, and cluster membership traffic
- GeoIP and IP location processors with local MMDB lookup, checksum-verified Elastic, MaxMind, and IPinfo downloads, secure provider credentials, scheduled refresh and expiry, durable configuration APIs, and node/cache/downloader statistics

## Core server

- Durable document writes and recovery
- Index lifecycle, mappings, aliases, templates, and data streams
- Text analysis, field types, and dynamic mapping
- Query DSL, scoring, sorting, pagination, highlighting, and aggregations
- Bulk, update-by-query, delete-by-query, reindex, and search contexts

## Search capabilities

- Continue optimizing large-scale nearest-neighbor retrieval, BBQ Disk search, and quantized vector storage
- Scalable geospatial indexing for `geo_shape` queries
- Completion and phrase suggesters with indexed inputs, contexts, and language-model scoring
- Extend ES|QL with federation and additional pipeline commands
- Extend EQL query syntax and result compatibility
- Extend SQL query compatibility
- Broaden Painless runtime field and script execution support

## Cluster capabilities

- Elasticsearch 9.x transport framing and handshakes, reconnecting TCP/TLS remote sockets, compressed sniff responses, multiplexed remote action requests, eligible remote-node connection pools, proxy sockets, and live connection information
- Primary-owned writes with shard-level network replication, primary failover, and rebalancing
- Primary failover and shard rebalancing
- Cross-cluster operations and repository backends beyond the filesystem

## Operations and extensions

- Role mappings, bulk role management, owner-authorized updates, password and access-token grants, cloning, cache controls, cross-cluster API keys, security index settings, and security statistics are implemented
- Ingest pipelines and processors
- Expanded transform grouping and specialized aggregation coverage, advanced lifecycle actions, and task management
- Plugin interfaces and operational APIs
- REST compatibility coverage for the public 9.6 API specification
