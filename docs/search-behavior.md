# Search behavior

## Search contexts

Scrolls and points in time share a limit of 64 open contexts. Clear scrolls and close points in time when finished to make room for new searches. Both retain a consistent view of the indexed documents.

## Index permissions

Reads use the concrete indices resolved from the request. Document queries, field grants and alias filters apply to searches, counts and document retrieval. Grants within a role set combine by union. API key restrictions intersect with the owner's grants.

Field grants support field patterns and an `except` list. Document restrictions support `match_all`, `match_none`, `bool`, `term`, `terms`, `match`, `prefix`, `wildcard`, `range`, `exists`, `ids` and `simple_query_string` queries. Restricted reads use the coordinator's replicated state.

## ES|QL source size

ES|QL reads up to 1,000,000 source rows by default. Queries that exceed the limit return an error so aggregations can use the complete source. The programmatic `executeEsql` API accepts a lower `maxRows` value.

## Recovery

The event log checkpoints after 10,000 new entries, with a check every minute. Checkpoints retain current shard documents, sequence numbers, retention leases and metadata. The log keeps its original position and hash so nodes can resume replication.

Joining nodes download checkpoints in chunks and then replay subsequent events. Shard snapshots and translogs provide the current document state. Checkpoint creation waits for active shard recovery sessions to finish.
