# Elasticsearch TypeScript features

[Quick start](README.md#quick-start) · [elasticsearch-typescript](README.md)

## Index and search documents

- Create indices with field mappings and write documents individually or in bulk.
- Run search queries and use EQL to match sequences of events.
- Request `POST /_query?format=arrow` to read ES|QL results as an Arrow IPC stream.

## Run a search service

- Start an embedded test server or run several nodes with distributed shards.
- Track asynchronous searches and inspect or cancel active tasks across nodes.

## Operate persistent indices

- Keep indexed data on disk across restarts and manage snapshots.
- Page through shard recovery information to follow progress on a larger cluster.

[Create and search data](README.md#create-and-search-data) · [Run multiple nodes](README.md#run-multiple-nodes) · [Snapshots](README.md#snapshots) · [API inventory](docs/api-inventory.md)
