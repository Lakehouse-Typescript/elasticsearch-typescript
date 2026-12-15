# Implemented features

This guide summarizes the feature areas available in the server. The [API inventory](api-inventory.md) lists support by endpoint. The [roadmap](../ROADMAP.md) describes planned work.

## Search and analytics

Search Applications provide saved query templates with parameter validation, managed index aliases, query rendering, and search execution. Synonym sets provide durable Solr-format rules, paginated management, search-time analyzer expansion, and analyzer reloads. Enrich policies materialize match, range, and geo-match reference data for the ES|QL `ENRICH` command and ingest `enrich` processor.

Query DSL `distance_feature` boosts documents by proximity to a date or geo point origin, using the mapped `date`, `date_nanos`, or `geo_point` field.

Query DSL `function_score` composes per-document score functions with query scores. It supports filtered and weighted functions, score and boost modes, score caps, minimum-score filtering, Painless scripts, seeded random scores, numeric field values, and Gaussian, exponential, and linear decay across numeric, date, and geo point fields.

Query DSL `intervals` matches analyzed terms by order and proximity. It supports match, prefix, wildcard, regexp, fuzzy, range, `all_of`, and `any_of` rules, with positional and Painless script filters.

Join fields define parent and child relations within an index. Query DSL supports `has_child` with child counts and score modes, `has_parent` with optional parent scoring, and `parent_id` lookups. Nested and parent-child queries can return matching scoped documents through `inner_hits`, with per-scope paging, sorting, source selection, fields, highlighting, versions, sequence numbers, and nested offsets. Child documents use explicit routing to keep related documents on the same shard.

`rank_feature` and `rank_features` mappings validate positive numeric feature values, preserve roughly nine significant bits, and support saturation, logarithm, sigmoid, and linear scoring. `rank_features` also supports term queries against feature names.

Query DSL `more_like_this` selects terms from free text, inline documents, and stored documents. It supports field and analyzer selection, term and document frequency limits, stop words, `unlike` inputs, minimum matching terms, term boosts, and input-document inclusion.

Query, script, and learning-to-rank rescorers run in ordered stages over bounded per-shard result windows. Query rescorers support `total`, `multiply`, `avg`, `max`, and `min` score modes with query and rescore weights. Script rescorers use Painless document values, parameters, and the prior `_score`. Learning-to-rank rescorers use deployed tree-ensemble models with query-extractor templates, configurable defaults, and document-field features. The `index.max_rescore_window` setting bounds each rescorer, and `post_filter` narrows hits before rescoring while aggregations retain the original query results.

kNN evaluation compares seedable vector samples against configurable baselines and reports recall, query counts, duration, and vector operation totals. The endpoint supports inline vectors and samples from stored documents, plus task retrieval when `wait_for_completion=false`.

Indexed `dense_vector` fields use per-shard TypeScript HNSW graphs for approximate kNN candidate retrieval. Searches support `k`, `num_candidates`, and prefilters, execute against assigned local shard stores, then score retained candidates against the original vectors and reduce the top hits. `flat` vector indexing and `dense_vector` queries use exact similarity scoring.

Geo-shape mappings accept GeoJSON and WKT points, lines, polygons, envelopes, multi-shapes, and geometry collections. Inline and indexed-shape `geo_shape` queries compare `geo_point` and `geo_shape` fields using `intersects`, `contains`, `within`, and `disjoint` relations.

Event Query Language (EQL) searches execute event matches, ordered sequences, timestamp-independent grouped samples, missing-event clauses, `maxspan`, `until`, `with runs`, `head` and `tail` pipes, query-time runtime fields, mapped event-field validation, and mapping-aware requested values under `fields` with custom date formats while preserving the original `_source`, and asynchronous searches with stored results and status retrieval.

Graph Explore builds weighted term vertices and document co-occurrence connections from a seed query, with include/exclude controls, recursive hops, field-specific thresholds, and optional significance weighting.

ES|QL query endpoints execute local `FROM` and `ROW` pipelines plus S3-backed dataset queries with filtering, projection, field calculations, probabilistic row sampling, `FILLNULL` per-type defaults, type-preserving scalar fills, wildcard targeting, bounded response warnings, and the configurable `esql.query.max_fillnull_fields` target-field limit, Unicode-aware string functions, mathematical functions, conditional functions, date parsing and formatting, date differences, calendar-part extracts, date and double range conversion, construction, endpoint extraction, and half-open containment and overlap predicates. `TRANGE` supports fixed durations, calendar periods, keyword/date/date-nanos/epoch-millisecond bounds, request and `SET time_zone` settings, timezone-formatted date results, and nanosecond-precision timestamp comparisons. `TO_DATEPERIOD`, `TO_TIMEDURATION`, and their casts provide date and time span values. JSON, YAML, CBOR, Smile, Markdown, and Apache Arrow IPC response formats with ES|QL type metadata, IP conversion and CIDR functions, all 27 multivalue functions, sorting, limits, multi-value expansion, grouped and row-preserving inline aggregates, both with per-aggregate filters, and lookup joins against lookup-mode indices, executed enrich policies, `DISSECT`/`GROK` log parsing, and text chunking are also supported. The `CHUNK` function supports sentence, word, recursive, and no-splitting strategies with constant map settings. String functions cover character and UTF-8 byte lengths, substring operations, splitting, trimming, JSON extraction and construction, regex replacement, encoding, and common digests. Mathematical functions include trigonometric and hyperbolic operations, logarithms, scaling, rounding, and constants. Conditional functions include `GREATEST`, `LEAST`, and value clamping. Date functions include `DATE_DIFF`, `DATE_EXTRACT`, `DATE_FORMAT`, `DATE_PARSE`, `DAY`, `DAY_NAME`, `HOUR`, `MONTH`, `MONTH_NAME`, and `YEAR`. Range functions include `TO_RANGE`, `TO_DATE_RANGE`, `TO_DOUBLE_RANGE`, `RANGE_MIN`, `RANGE_MAX`, `RANGE_CONTAINS`, `RANGE_INTERSECTS`, and `RANGE_WITHIN`. IP functions include `TO_IP`, `CIDR_MATCH`, and `IP_PREFIX` for IPv4 and IPv6 addresses. Multivalue functions support collection transforms, set operations, selection, numeric reductions, range predicates, and string pattern matching. Synchronous queries return row or column results in JSON, YAML, CBOR, SMILE, CSV, TSV, or text formats, and asynchronous queries support status, stopping, and result retrieval. Data source, dataset, and view definitions use the durable cluster metadata store. S3 federation signs AWS requests with SigV4, supports anonymous and static credentials, lists allowlisted custom endpoints, and reads Parquet, NDJSON, CSV, and TSV objects with compression support. The node setting `esql.external.allowed_endpoint_hosts` controls custom endpoint hosts. Data source credentials are encrypted at rest and redacted from data source API responses.
## ES|QL S3 data federation

ES|QL datasets query objects in Amazon S3 and allowlisted S3-compatible services directly through `FROM`. The reader supports AWS SigV4 and anonymous authentication, Parquet, NDJSON, CSV, and TSV files, and gzip or Zstandard object compression. Data source credentials are encrypted at rest and redacted in data source API responses. Custom endpoint hosts are configured with `esql.external.allowed_endpoint_hosts` in `elasticsearch.yml`, as shown in [Secure settings](secure-settings.md).

Create a data source and dataset through the query APIs:

~~~http
PUT /_query/data_source/prod_s3
{
  "type": "s3",
  "settings": {
    "region": "us-east-1",
    "auth": "static_credentials",
    "access_key": "YOUR_ACCESS_KEY",
    "secret_key": "YOUR_SECRET_KEY"
  }
}

PUT /_query/dataset/access_logs
{
  "data_source": "prod_s3",
  "resource": "s3://logs-bucket/access/**/*.parquet",
  "settings": { "format": "parquet" }
}

POST /_query
{
  "query": "FROM access_logs | KEEP @timestamp, status_code | SORT @timestamp DESC | LIMIT 10"
}
~~~

SQL queries support single-index SELECT projections with arithmetic, scalar functions, aliases, and string concatenation, WHERE filters, grouped COUNT/SUM/AVG/MIN/MAX aggregations, HAVING filters by group fields, aggregate aliases and aggregate expressions, sort order, and pagination. DISTINCT projections can include scalar expressions, and HAVING filtering runs before output offset and limit are applied. Responses support JSON, YAML, CBOR, SMILE, CSV, TSV, and text formats, with columnar output for JSON, YAML, CBOR, and SMILE.

Painless support validates and runs common expressions and statements in the script execute contexts, Query DSL script filters and scores, `terms_set` thresholds, ingest script processors and conditions, and search `runtime_mappings`. Runtime values participate in filtering, sorting, requested fields, highlighting, and aggregations while `_source` remains the indexed document. The interpreter provides document values, `params`, score and filter results, runtime-field `emit`, and allowlisted string, collection, date, and `Math` methods. Context and language discovery, stored-script validation, and manage-privilege authorization follow the 9.6 script API.

## Data and cluster operations

Index Lifecycle Management stores versioned policies and per-index progress, runs due phases on the cluster coordinator, and supports policy usage reporting, manual step moves, failure retries, and policy removal. Lifecycle actions cover rollover, read-only settings, priority updates, force-merge completion, tier allocation settings, and index deletion.

Filesystem snapshot repositories support durable checksummed snapshots, status, clone, delete, and restore of indices and data streams, with optional global-state restoration. Snapshot locations resolve under configured `path.repo` roots.

CCR follower backing indices can form replicated data streams. Promotion enables locally managed rollover, and a matching local data stream template supplies settings for each new backing index.

Snapshot Lifecycle Management stores versioned policies, schedules coordinator-only snapshots with date-math names and UUID suffixes, applies count and age retention, and reports policy statistics and operation status.

Data transforms persist pivot and latest configurations, preview generated documents, execute checkpointed aggregations, maintain destination documents, and schedule continuous checkpoints on the elected coordinator.

Searchable snapshot APIs mount repository snapshots as read-only indices, retain repository and snapshot source settings, report per-index and shared-cache statistics, and expose shared-cache clearing.

The current foundation provides durable index and document operations, primary-shard storage with Elasticsearch Murmur3 routing and per-shard sequence numbers, single-document, bulk item, query-driven update/delete, and reindex writes routed through assigned primaries and coordinator proposals, allocation-aware shard snapshots and translogs with bounded peer recovery, committed-log hash validation, operation catch-up, and durable copy installation, shard-aware search and lookup APIs with coordinator fan-out to assigned shard owners, primary-first execution, replica retries, globally ordered hits, combined totals, and partial-failure reporting, TCP cluster membership with stable node identity and seed discovery, persisted accepted and committed voting configurations with dual-majority elections and event preparation during transitions, live node, health, cluster-state, and cluster-settings reporting, durable sniff and proxy remote-cluster configuration with `/_remote/info` reporting, indicator-based health reports for coordinator stability, shard availability, disk, ILM, and SLM, deterministic shard allocation plans across in-sync data nodes, CAT listings for indices, shards, nodes, recovery, aliases, counts, templates, repositories, snapshots, and health, recovery-stage reporting through `/_recovery` and `/_cat/recovery`, plus search-shard routing responses, consensus-committed persistent and transient settings, cluster read-only blocks, bulk and multi-get writes, multi-term-vector retrieval, term vectors for stored and artificial documents with term statistics, ranking evaluation across precision, recall, mean reciprocal rank, discounted cumulative gain, and expected reciprocal rank with templated requests, composable and component templates, data streams with timestamped backing indices, rollover, searchable and writable aliases, and atomic backing-index modifications, ingest pipeline CRUD and simulation, common field-transform processors on document, bulk, and reindex writes, mapping inference, aliases, durable Mustache search templates with rendering, single and multi-search execution, Query DSL search with BM25 scoring, highlighting, nested queries, compound scoring, conditional `minimum_should_match`, `terms_set` matching against document thresholds, term-centric `combined_fields`, and phrase-prefix matching, common aggregations, dense-vector search with per-shard HNSW candidate graphs and exact scoring for retained vectors, filtered kNN retrieval, hybrid text/vector ranking and requested vector fields, `geo_point` mappings with distance, bounding-box, and polygon queries, expiring point-in-time snapshots with search-after pagination, scrolling search contexts, asynchronous search with status and result retrieval, term enumeration for autocomplete lookups, term suggestions with edit-distance scoring and frequency-based ranking, phrase suggestions with shingle-aware unigram, bigram, and trigram language models, direct candidate generators, smoothing, confidence thresholds, force_unigrams controls, collate pruning, and changed-term highlighting, and completion suggestions with weighted inputs, fuzzy typo tolerance, bounded Lucene-style regular-expression automata with interval, complement, and intersection operators, duplicate filtering, category and geo context filtering, context boosts, and mapping-path context extraction. Security includes native users and roles, bulk role creation and deletion with per-role results, role, realm, and API-key cache controls, node-level security statistics, durable role mappings with nested rule evaluation and fixed or Mustache-generated roles during native user authentication, API-key updates, grants, and cloning, scrypt password hashes, first-run `elastic` superuser bootstrap, Basic, API-key, and bearer-token authentication, password and client-credentials token grants with rotating refresh tokens, application privilege management, scoped application authorization, durable user profiles with activation, namespaced labels and data, search suggestions, profile privilege checks, and profile lifecycle controls. See [ROADMAP.md](./ROADMAP.md) for the feature sequence and the [generated API inventory](./docs/api-inventory.md) for the 9.6 operation ledger.

Each distributed shard query reads documents from the assigned node's durable shard store and verifies its sequence against the current shard state before executing.

GET/HEAD requests for a document, `/_source`, and `/_mget` resolve indices, single-index aliases, and data streams in their existing order, then read from assigned durable shard copies. Reads prioritize primaries and retry through replica copies as needed. Multi-get keeps the requested document order and includes per-document status details. `/_count` runs an exact `size: 0` query on each assigned shard copy and returns merged counts with shard outcomes.

Multi-search, multi-search template, and Fleet search routes use the shard coordinator for requests supported by the distributed search path, preserving each response's position in the request batch. Cursor searches apply `search_after` on each shard and merge the next page at the coordinator.

Distributed searches merge `terms`, metric, range, date-range, composite, histogram, date-histogram, filter, filters, global, missing, top-hits, nested, reverse-nested, and parent-to-child aggregations. Nested aggregations collect mapped nested documents at the requested path, while reverse-nested aggregations return to root documents or a nested ancestor and count each parent once per bucket. Children aggregations collect routed child relations from matching parent buckets. The coordinator combines child buckets and metrics, applies final bucket ordering and paging, and retains exact shard state for averages, cardinality, and percentiles.

Peer recovery snapshots read from the assigned source store after validating its sequence, then install the recovered shard into the target's durable store.

Rollup jobs store durable date and terms summaries on the elected coordinator, with metric values, job controls and statistics, source and destination capability discovery, and aggregation searches over rollup and live indices.

Migration APIs create indices from existing mappings and settings, return deprecation and system feature migration information, and report data stream migration status for current-format backing indices.

Behavioral analytics collections use durable event data streams with collection discovery, event validation, and indexed `page_view`, `search`, and `search_click` events.

Fleet search routes reuse index search and multi-search with per-shard checkpoint waits, and expose global checkpoint reads with optional advancement waits.

## Security and integrations

Security query APIs search users, roles, and API keys with the documented Elasticsearch query subset, resource-specific sortable fields, pagination, and search-after values. API-key queries also support the documented aggregations and typed aggregation keys.

Service accounts include the built-in Elasticsearch accounts and durable user-managed accounts, versioned bearer tokens, credential listing, cache controls, role resolution at authentication time, and API-key grants from user-managed service tokens.

Kibana and node enrollment use `xpack.security.enrollment.enabled: true`. Kibana enrollment returns a durable `elastic/kibana` service-account token and the HTTP CA certificate. Node enrollment returns the HTTP CA key and certificate, transport CA certificate, transport key and certificate, and advertised node transport addresses. Generated TLS material supplies the enrollment certificates automatically. Operator-supplied PEM TLS can use `httpTlsEnrollmentCaCertificate`, `httpTlsEnrollmentCaPrivateKey`, and `transportTlsEnrollmentCaCertificate` server options or their CLI flags.

OpenID Connect supports authorization-code, ID-token, and ID-token plus access-token responses through `/_security/oidc/prepare`, `/_security/oidc/authenticate`, and `/_security/oidc/logout`. Configure named `oidc` realms in `config/elasticsearch.yml`, and store each `rp.client_secret` in the secure settings keystore. Authentication validates signed ID tokens against local or HTTP(S) JWK sets, verifies issuer, audience, state, nonce, and callback issuer, maps configured provider claims and groups, supports userinfo and rotating bearer tokens, and returns the provider logout redirect.

SAML supports authentication preparation, signed assertion validation, encrypted assertion and attribute decryption, principal mapping from assertion attributes or NameID, group mapping from assertion attributes, role resolution with configured role exclusions, metadata publication, refresh-token preservation, and session logout across SP- and IdP-initiated flows. Configure named `saml` realms with local or HTTPS identity-provider metadata, PEM, PKCS#12, or JKS signing and encryption credentials, entity identifiers, ACS and logout URLs, and principal mappings. Assertion replay protection, request correlation, issuer, recipient, destination, and signature validation are applied during authentication. Outbound message signing follows the configured `signing.saml_messages` selection.

Cross-cluster API keys support search and replication scopes, document and field filters, certificate identities, expiration, metadata, and owner-scoped updates.

PKI delegation exchanges an ordered X.509 certificate chain for a bearer token. Configure a PKI realm in `config/elasticsearch.yml` with `delegation.enabled: true` and `certificate_authorities`, or point `truststore.path` to a PKCS#12 truststore and keep its password in the secure settings keystore. Delegated users receive role mappings from their certificate identity and delegation metadata, and their PKI realm identity is preserved through bearer authentication.

For example, this realm trusts certificates from a PEM authority file:

```yaml
xpack:
  security:
    authc:
      realms:
        pki:
          proxy_clients:
            order: 0
            certificate_authorities:
              - certs/client-ca.pem
            delegation:
              enabled: true
```

The cluster-wide `POST /_encryption/_reset` operation stages a fresh random inference key on active nodes and clears encrypted endpoint records after `accept_data_loss=true` is supplied. The committed event contains only the key generation identifier, while each node stores active key material in a mode-0600 file. Enable transport TLS for multi-node key synchronization.

Security index settings expose the user-configurable replica count and auto-expand settings for the security, profile, and token indices. Updates are durable and travel with security feature snapshots.

Machine learning APIs expose cluster defaults and limits, per-node memory statistics, and a durable cluster-wide upgrade mode.

Custom inference endpoints call configured HTTP or HTTPS services for completion, reranking, text embeddings, and sparse embeddings. Native OpenAI endpoints support text and dense embeddings, completion, and streamed chat completion. AI21 endpoints support completion and chat completion with streaming and a 200 request-per-minute default. Hugging Face endpoints support dense and sparse embeddings, reranking, completion, and chat completion, with streaming for both completion task types, bearer API keys, configurable rate limiting, endpoint model IDs, and rerank settings. OpenShift AI endpoints support text embeddings in batches of up to 20 inputs, optional input truncation, reranking, completion in streamed and non-streamed requests, and chat completion in both modes; model IDs are optional and the default rate limit is 3,000 requests per minute. Google AI Studio endpoints support dense text embeddings and Gemini completion, including streaming completion, with model-specific input task types, configurable embedding dimensions, API key protection, and a 360 request-per-minute default. Anthropic endpoints support completion, chat completion with tool calling, and streaming for both completion task types. Amazon Bedrock endpoints support completion and streamed chat completion with all six model providers, plus Titan and Cohere text embeddings; requests use AWS Signature Version 4, provider-specific embedding payloads, configurable rate limits, tool translation, and Converse streaming. Amazon SageMaker endpoints support text and sparse embeddings, reranking, completion, and streamed chat completion in Elastic request format, plus text embeddings, completion, and streamed chat completion in OpenAI request format, with streamed completion, AWS Signature Version 4, SageMaker routing headers, and session response headers. Azure OpenAI endpoints support deployment-based text embeddings and completion, plus streamed chat completion with API key, Entra bearer token, or client-credential authentication. Mistral endpoints support text embeddings, completion, and streamed chat completion; Llama Stack endpoints support text embeddings, completion, and streamed chat completion. JinaAI endpoints support text and multimodal embeddings, typed float and binary vectors, and reranking. VoyageAI endpoints support text embeddings with float, int8, and binary vectors, plus reranking. Mistral and Llama embedding requests apply configured input truncation and provider batch sizes; JinaAI requests batch up to 2,048 inputs, and VoyageAI uses model-specific batch sizes. Inference service settings are encrypted with AES-GCM before durable storage, and secret fields are redacted when endpoints are read. Each data directory stores a randomly generated active inference key in a mode-0600 file. `ELASTICSEARCH_TS_INFERENCE_ENCRYPTION_KEY` remains available to read settings created with the earlier configured-key scheme. With transport TLS enabled, cluster coordination synchronizes active keys, including after a reset.
Custom inference endpoints call configured HTTP or HTTPS services for completion, reranking, text embeddings, and sparse embeddings. Native OpenAI endpoints support text and dense embeddings, completion, and streamed chat completion. AI21 endpoints support completion and chat completion with streaming and a 200 request-per-minute default. Hugging Face endpoints support dense and sparse embeddings, reranking, completion, and chat completion, with streaming for both completion task types, bearer API keys, configurable rate limiting, endpoint model IDs, and rerank settings. OpenShift AI endpoints support text embeddings in batches of up to 20 inputs, optional input truncation, reranking, completion in streamed and non-streamed requests, and chat completion in both modes; model IDs are optional and the default rate limit is 3,000 requests per minute. Google AI Studio endpoints support dense text embeddings and Gemini completion, including streaming completion, with model-specific input task types, configurable embedding dimensions, API key protection, and a 360 request-per-minute default. Anthropic endpoints support completion, chat completion with tool calling, and streaming for both completion task types. Amazon Bedrock endpoints support completion and streamed chat completion with all six model providers, plus Titan and Cohere text embeddings; requests use AWS Signature Version 4, provider-specific embedding payloads, configurable rate limits, tool translation, and Converse streaming. Amazon SageMaker endpoints support text and sparse embeddings, reranking, completion, and streamed chat completion in Elastic request format, plus text embeddings, completion, and streamed chat completion in OpenAI request format, with streamed completion, AWS Signature Version 4, SageMaker routing headers, and session response headers. Azure OpenAI endpoints support deployment-based text embeddings and completion, plus streamed chat completion with API key, Entra bearer token, or client-credential authentication. Azure AI Studio supports OpenAI and Cohere token text embeddings, Cohere token reranking, and completion across all six providers on their supported token and realtime endpoint types, with streamed completion, encrypted API keys, and a default rate limit of 240 requests per minute. Mistral endpoints support text embeddings, completion, and streamed chat completion; Llama Stack endpoints support text embeddings, completion, and streamed chat completion. JinaAI endpoints support text and multimodal embeddings, typed float and binary vectors, and reranking. VoyageAI endpoints support text embeddings with float, int8, and binary vectors, plus reranking. Mistral and Llama embedding requests apply configured input truncation and provider batch sizes; JinaAI requests batch up to 2,048 inputs, and VoyageAI uses model-specific batch sizes. Inference service settings are encrypted with AES-GCM before durable storage, and secret fields are redacted when endpoints are read. Each data directory stores a randomly generated active inference key in a mode-0600 file. `ELASTICSEARCH_TS_INFERENCE_ENCRYPTION_KEY` remains available to read settings created with the earlier configured-key scheme. With transport TLS enabled, cluster coordination synchronizes active keys, including after a reset.

Google Vertex AI endpoints support text embeddings, reranking, completion, and chat completion, with streaming completion and chat, service-account OAuth, adjustable embedding dimensions and batches, and Google Model Garden provider routing. Endpoint settings are encrypted at rest and service account JSON is redacted from API responses.

Contextual AI endpoints support instruction-aware reranking through the Contextual AI API, with configurable result limits, encrypted bearer API keys, and a 1,000 request-per-minute default.

AlibabaCloud AI Search endpoints support text and sparse embeddings, reranking, and completion, with encrypted bearer API keys, configurable workspaces and host schemas, 32-input embedding batches, and a 1,000 request-per-minute default.

Elastic inference endpoints support decision tasks with predicate, choice, and score questions, document extraction from PDF, image, and HTML inputs, text and multimodal dense embeddings, sparse embeddings with truncation reporting, reranking with optional document text, completion, and chat completion with tools, reasoning, templates, prompt caching, and sessions. Completion requests support standard and streaming responses. Requests use the Elasticsearch 9.6 Elastic Inference Service routes, task settings, input formats, usage-context metadata, and response shapes, with region-policy forwarding.

ELSER endpoints support sparse-embedding registration, allocation and thread settings, adaptive allocations, chunking settings, endpoint lifecycle operations, and compatible sparse-inference responses. Set `ELASTICSEARCH_TS_ELSER_INFERENCE_URL` to the Elasticsearch-compatible ELSER runtime that serves matching inference IDs. An optional `ELASTICSEARCH_TS_ELSER_INFERENCE_AUTHORIZATION` value is forwarded to that runtime, and HTTPS secures remote runtime connections.

IBM watsonx endpoints support text embeddings, reranking, streamed and non-streamed completion and chat completion, with encrypted API keys, IBM IAM bearer-token authentication, project and model routing, embedding batches of up to 1,000 inputs, and a 120 request-per-minute default.

Text structure APIs analyze indexed fields, supplied message lists, and uploaded text. Format detection covers delimited data, NDJSON, XML, and semi-structured logs, with field statistics, mappings, and ingest pipeline suggestions.

Centralized Logstash pipeline configurations are stored durably with their metadata and settings, with list, read, create, update, and delete API support.

GeoIP and IP location enrichment supports local MMDB files, checksum-verified Elastic database downloads, and MaxMind and IPinfo provider configurations with secure credentials. Downloads refresh on the configured schedule, expire stale files, and report database, temporary-file, cache, and downloader statistics.

License APIs report current license details and manage durable Basic, trial, and signature-verified license state.

Prometheus remote-write 1.0 accepts Snappy-compressed and uncompressed protobuf requests, routes samples and exemplars into durable metrics data streams, and supports label, series, metadata, build information, instant-query, and range-query endpoints. PromQL queries support selectors, arithmetic and comparison operators, vector matching, `limitk` and `limit_ratio` series selection, aggregations, and common range and vector functions. Metric labels are stored as time-series dimensions, with retry-safe sample IDs and Prometheus-compatible selector matching.

Watcher stores durable watch definitions with calendar, interval, and cron schedules; simple, search, HTTP, and chained inputs; condition evaluation; action acknowledgements; manual execution; and coordinator scheduling. Watch runs can index documents, write log messages, and issue configured webhook requests, with optional execution history, paginated metadata queries, settings, and node statistics.

XPack reports the implemented feature set and subsystem usage. Logs, OTEL Logs, and ECS Logs stream enablement is durable and checks for existing names before activation.
