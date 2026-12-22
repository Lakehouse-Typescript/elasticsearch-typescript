# Search behavior

## Search contexts

Scrolls and points in time share a limit of 64 open contexts. Clear scrolls and close points in time when finished to make room for new searches. Both retain a consistent view of the indexed documents.

## Index permissions

Reads use the concrete indices resolved from the request. Document queries and field grants apply to searches, counts and document retrieval. Alias filters apply to searches, counts, and query-driven updates and deletes. Document GET requests resolve aliases to the backing index by ID. Grants within a role set combine by union. API key restrictions intersect with the owner's grants.

Field grants support field patterns and an `except` list. Document restrictions support `match_all`, `match_none`, `bool`, `term`, `terms`, `match`, `prefix`, `wildcard`, `range`, `exists`, `ids` and `simple_query_string` queries. Restricted reads use the coordinator's replicated state.

## Search fields and buckets

Searches support mapped multi-fields, IP ranges and CIDR terms, and field collapse on keyword, numeric, date, IP and boolean fields. Collapse selects the first hit per field value in sort order while retaining the original total hit count. With `search_after`, sort by the collapse field alone.

The `ip_range`, `geohash_grid` and `significant_terms` aggregations produce buckets with child aggregations. Date `min` and `max` results include a formatted value. Unknown query, aggregation and analyzer names return a 400 response.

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
