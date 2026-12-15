# Elasticsearch 9.6 API inventory

This inventory is generated from the Elasticsearch API Specification. It contains 877 operations across 45 API groups; all 877 operation paths currently have core HTTP routes. The route-status field tracks each API path as implementation grows, while request semantics and response compatibility expand with each feature area.

## Coverage by API group

| API group | Operations | Core routes |
| --- | ---: | ---: |
| analytics | 5 | 5 |
| cat | 47 | 47 |
| ccr | 14 | 14 |
| cluster | 38 | 38 |
| connector | 30 | 30 |
| data stream | 21 | 21 |
| document | 33 | 33 |
| enrich | 6 | 6 |
| eql | 5 | 5 |
| esql | 19 | 19 |
| features | 2 | 2 |
| fleet | 7 | 7 |
| graph | 2 | 2 |
| health_report | 2 | 2 |
| ilm | 12 | 12 |
| indices | 104 | 104 |
| inference | 51 | 51 |
| info | 1 | 1 |
| ingest | 22 | 22 |
| license | 8 | 8 |
| logstash | 4 | 4 |
| migration | 9 | 9 |
| ml | 4 | 4 |
| ml anomaly | 70 | 70 |
| ml data frame | 18 | 18 |
| ml trained model | 15 | 15 |
| prometheus | 25 | 25 |
| query_rules | 8 | 8 |
| reindex | 3 | 3 |
| rollup | 11 | 11 |
| script | 10 | 10 |
| search | 57 | 57 |
| search_application | 7 | 7 |
| searchable_snapshots | 7 | 7 |
| security | 101 | 101 |
| slm | 10 | 10 |
| snapshot | 18 | 18 |
| sql | 8 | 8 |
| streams | 3 | 3 |
| synonyms | 7 | 7 |
| tasks | 4 | 4 |
| text_structure | 6 | 6 |
| transform | 17 | 17 |
| watcher | 24 | 24 |
| xpack | 2 | 2 |

## Operation inventory

| Status | Method | Path | API group | Operation |
| --- | --- | --- | --- | --- |
| Core route in place | GET | `/_application/analytics` | analytics | Get behavioral analytics collections |
| Core route in place | POST | `/_application/analytics/{collection_name}/event/{event_type}` | analytics | Create a behavioral analytics collection event |
| Core route in place | DELETE | `/_application/analytics/{name}` | analytics | Delete a behavioral analytics collection |
| Core route in place | GET | `/_application/analytics/{name}` | analytics | Get behavioral analytics collections |
| Core route in place | PUT | `/_application/analytics/{name}` | analytics | Create a behavioral analytics collection |
| Core route in place | GET | `/_cat` | cat | Get CAT help |
| Core route in place | GET | `/_cat/aliases` | cat | Get a compact list of aliases |
| Core route in place | GET | `/_cat/aliases/{name}` | cat | Get a compact list of aliases |
| Core route in place | GET | `/_cat/allocation` | cat | Get shard allocation information |
| Core route in place | GET | `/_cat/allocation/{node_id}` | cat | Get shard allocation information |
| Core route in place | GET | `/_cat/circuit_breaker` | cat | Get circuit breakers statistics |
| Core route in place | GET | `/_cat/circuit_breaker/{circuit_breaker_patterns}` | cat | Get circuit breakers statistics |
| Core route in place | GET | `/_cat/component_templates` | cat | Get a compact list of component templates |
| Core route in place | GET | `/_cat/component_templates/{name}` | cat | Get a compact list of component templates |
| Core route in place | GET | `/_cat/count` | cat | Get a document count |
| Core route in place | POST | `/_cat/count` | cat | Get a document count |
| Core route in place | GET | `/_cat/count/{index}` | cat | Get a document count |
| Core route in place | POST | `/_cat/count/{index}` | cat | Get a document count |
| Core route in place | GET | `/_cat/fielddata` | cat | Get field data cache information |
| Core route in place | GET | `/_cat/fielddata/{fields}` | cat | Get field data cache information |
| Core route in place | GET | `/_cat/health` | cat | Get a compact cluster health summary |
| Core route in place | GET | `/_cat/indices` | cat | Get a compact list of indices |
| Core route in place | GET | `/_cat/indices/{index}` | cat | Get a compact list of indices |
| Core route in place | GET | `/_cat/master` | cat | Get master node information |
| Core route in place | GET | `/_cat/ml/anomaly_detectors` | cat | Get anomaly detection jobs |
| Core route in place | GET | `/_cat/ml/anomaly_detectors/{job_id}` | cat | Get anomaly detection jobs |
| Core route in place | GET | `/_cat/ml/data_frame/analytics` | cat | Get data frame analytics jobs |
| Core route in place | GET | `/_cat/ml/data_frame/analytics/{id}` | cat | Get data frame analytics jobs |
| Core route in place | GET | `/_cat/ml/datafeeds` | cat | Get datafeeds |
| Core route in place | GET | `/_cat/ml/datafeeds/{datafeed_id}` | cat | Get datafeeds |
| Core route in place | GET | `/_cat/ml/trained_models` | cat | Get trained models |
| Core route in place | GET | `/_cat/ml/trained_models/{model_id}` | cat | Get trained models |
| Core route in place | GET | `/_cat/nodeattrs` | cat | Get node attribute information |
| Core route in place | GET | `/_cat/nodes` | cat | Get a compact list of nodes |
| Core route in place | GET | `/_cat/pending_tasks` | cat | Get pending task information |
| Core route in place | GET | `/_cat/plugins` | cat | Get plugin information |
| Core route in place | GET | `/_cat/recovery` | cat | Get shard recovery information |
| Core route in place | GET | `/_cat/recovery/{index}` | cat | Get shard recovery information |
| Core route in place | GET | `/_cat/repositories` | cat | Get a compact list of snapshot repositories |
| Core route in place | GET | `/_cat/segments` | cat | Get segment information |
| Core route in place | GET | `/_cat/segments/{index}` | cat | Get segment information |
| Core route in place | GET | `/_cat/shards` | cat | Get shard information |
| Core route in place | GET | `/_cat/shards/{index}` | cat | Get shard information |
| Core route in place | GET | `/_cat/snapshots` | cat | Get a compact list of snapshots |
| Core route in place | GET | `/_cat/snapshots/{repository}` | cat | Get a compact list of snapshots |
| Core route in place | GET | `/_cat/tasks` | cat | Get a compact list of running tasks |
| Core route in place | GET | `/_cat/templates` | cat | Get index template information |
| Core route in place | GET | `/_cat/templates/{name}` | cat | Get index template information |
| Core route in place | GET | `/_cat/thread_pool` | cat | Get thread pool statistics |
| Core route in place | GET | `/_cat/thread_pool/{thread_pool_patterns}` | cat | Get thread pool statistics |
| Core route in place | GET | `/_cat/transforms` | cat | Get transform information |
| Core route in place | GET | `/_cat/transforms/{transform_id}` | cat | Get transform information |
| Core route in place | GET | `/_ccr/auto_follow` | ccr | Get auto-follow patterns |
| Core route in place | DELETE | `/_ccr/auto_follow/{name}` | ccr | Delete auto-follow patterns |
| Core route in place | GET | `/_ccr/auto_follow/{name}` | ccr | Get auto-follow patterns |
| Core route in place | PUT | `/_ccr/auto_follow/{name}` | ccr | Create or update auto-follow patterns |
| Core route in place | POST | `/_ccr/auto_follow/{name}/pause` | ccr | Pause an auto-follow pattern |
| Core route in place | POST | `/_ccr/auto_follow/{name}/resume` | ccr | Resume an auto-follow pattern |
| Core route in place | GET | `/_ccr/stats` | ccr | Get cross-cluster replication stats |
| Core route in place | PUT | `/{index}/_ccr/follow` | ccr | Create a follower |
| Core route in place | POST | `/{index}/_ccr/forget_follower` | ccr | Forget a follower |
| Core route in place | GET | `/{index}/_ccr/info` | ccr | Get follower information |
| Core route in place | POST | `/{index}/_ccr/pause_follow` | ccr | Pause a follower |
| Core route in place | POST | `/{index}/_ccr/resume_follow` | ccr | Resume a follower |
| Core route in place | GET | `/{index}/_ccr/stats` | ccr | Get follower stats |
| Core route in place | POST | `/{index}/_ccr/unfollow` | ccr | Unfollow an index |
| Core route in place | HEAD | `/` | cluster | Ping the cluster |
| Core route in place | GET | `/_cluster/allocation/explain` | cluster | Explain the shard allocations |
| Core route in place | POST | `/_cluster/allocation/explain` | cluster | Explain the shard allocations |
| Core route in place | GET | `/_cluster/health` | cluster | Get the cluster health status |
| Core route in place | GET | `/_cluster/health/{index}` | cluster | Get the cluster health status |
| Core route in place | GET | `/_cluster/pending_tasks` | cluster | Get the pending cluster tasks |
| Core route in place | POST | `/_cluster/reroute` | cluster | Reroute the cluster |
| Core route in place | GET | `/_cluster/settings` | cluster | Get cluster-wide settings |
| Core route in place | PUT | `/_cluster/settings` | cluster | Update the cluster settings |
| Core route in place | GET | `/_cluster/state` | cluster | Get the cluster state |
| Core route in place | GET | `/_cluster/state/{metric}` | cluster | Get the cluster state |
| Core route in place | GET | `/_cluster/state/{metric}/{index}` | cluster | Get the cluster state |
| Core route in place | GET | `/_cluster/stats` | cluster | Get cluster statistics |
| Core route in place | GET | `/_cluster/stats/nodes/{node_id}` | cluster | Get cluster statistics |
| Core route in place | DELETE | `/_cluster/voting_config_exclusions` | cluster | Clear cluster voting config exclusions |
| Core route in place | POST | `/_cluster/voting_config_exclusions` | cluster | Update voting configuration exclusions |
| Core route in place | GET | `/_info/{target}` | cluster | Get cluster subsystem info |
| Core route in place | GET | `/_nodes` | cluster | Get node information |
| Core route in place | GET | `/_nodes/{metric}` | cluster | Get node information |
| Core route in place | GET | `/_nodes/{node_id}` | cluster | Get node information |
| Core route in place | GET | `/_nodes/{node_id}/_repositories_metering` | cluster | Get cluster repositories metering |
| Core route in place | DELETE | `/_nodes/{node_id}/_repositories_metering/{max_archive_version}` | cluster | Clear the archived repositories metering |
| Core route in place | GET | `/_nodes/{node_id}/{metric}` | cluster | Get node information |
| Core route in place | GET | `/_nodes/{node_id}/hot_threads` | cluster | Get the hot threads for nodes |
| Core route in place | POST | `/_nodes/{node_id}/reload_secure_settings` | cluster | Reload the keystore on nodes in the cluster |
| Core route in place | GET | `/_nodes/{node_id}/stats` | cluster | Get node statistics |
| Core route in place | GET | `/_nodes/{node_id}/stats/{metric}` | cluster | Get node statistics |
| Core route in place | GET | `/_nodes/{node_id}/stats/{metric}/{index_metric}` | cluster | Get node statistics |
| Core route in place | GET | `/_nodes/{node_id}/usage` | cluster | Get feature usage information |
| Core route in place | GET | `/_nodes/{node_id}/usage/{metric}` | cluster | Get feature usage information |
| Core route in place | GET | `/_nodes/hot_threads` | cluster | Get the hot threads for nodes |
| Core route in place | POST | `/_nodes/reload_secure_settings` | cluster | Reload the keystore on nodes in the cluster |
| Core route in place | GET | `/_nodes/stats` | cluster | Get node statistics |
| Core route in place | GET | `/_nodes/stats/{metric}` | cluster | Get node statistics |
| Core route in place | GET | `/_nodes/stats/{metric}/{index_metric}` | cluster | Get node statistics |
| Core route in place | GET | `/_nodes/usage` | cluster | Get feature usage information |
| Core route in place | GET | `/_nodes/usage/{metric}` | cluster | Get feature usage information |
| Core route in place | GET | `/_remote/info` | cluster | Get remote cluster information |
| Core route in place | GET | `/_connector` | connector | Get all connectors |
| Core route in place | POST | `/_connector` | connector | Create a connector |
| Core route in place | PUT | `/_connector` | connector | Create or update a connector |
| Core route in place | GET | `/_connector/_sync_job` | connector | Get all connector sync jobs |
| Core route in place | POST | `/_connector/_sync_job` | connector | Create a connector sync job |
| Core route in place | DELETE | `/_connector/_sync_job/{connector_sync_job_id}` | connector | Delete a connector sync job |
| Core route in place | GET | `/_connector/_sync_job/{connector_sync_job_id}` | connector | Get a connector sync job |
| Core route in place | PUT | `/_connector/_sync_job/{connector_sync_job_id}/_cancel` | connector | Cancel a connector sync job |
| Core route in place | PUT | `/_connector/_sync_job/{connector_sync_job_id}/_check_in` | connector | Check in a connector sync job |
| Core route in place | PUT | `/_connector/_sync_job/{connector_sync_job_id}/_claim` | connector | Claim a connector sync job |
| Core route in place | PUT | `/_connector/_sync_job/{connector_sync_job_id}/_error` | connector | Set a connector sync job error |
| Core route in place | PUT | `/_connector/_sync_job/{connector_sync_job_id}/_stats` | connector | Set the connector sync job stats |
| Core route in place | DELETE | `/_connector/{connector_id}` | connector | Delete a connector |
| Core route in place | GET | `/_connector/{connector_id}` | connector | Get a connector |
| Core route in place | PUT | `/_connector/{connector_id}` | connector | Create or update a connector |
| Core route in place | PUT | `/_connector/{connector_id}/_api_key_id` | connector | Update the connector API key ID |
| Core route in place | PUT | `/_connector/{connector_id}/_check_in` | connector | Check in a connector |
| Core route in place | PUT | `/_connector/{connector_id}/_configuration` | connector | Update the connector configuration |
| Core route in place | PUT | `/_connector/{connector_id}/_error` | connector | Update the connector error field |
| Core route in place | PUT | `/_connector/{connector_id}/_features` | connector | Update the connector features |
| Core route in place | PUT | `/_connector/{connector_id}/_filtering` | connector | Update the connector filtering |
| Core route in place | PUT | `/_connector/{connector_id}/_filtering/_activate` | connector | Activate the connector draft filter |
| Core route in place | PUT | `/_connector/{connector_id}/_filtering/_validation` | connector | Update the connector draft filtering validation |
| Core route in place | PUT | `/_connector/{connector_id}/_index_name` | connector | Update the connector index name |
| Core route in place | PUT | `/_connector/{connector_id}/_name` | connector | Update the connector name and description |
| Core route in place | PUT | `/_connector/{connector_id}/_native` | connector | Update the connector is_native flag |
| Core route in place | PUT | `/_connector/{connector_id}/_pipeline` | connector | Update the connector pipeline |
| Core route in place | PUT | `/_connector/{connector_id}/_scheduling` | connector | Update the connector scheduling |
| Core route in place | PUT | `/_connector/{connector_id}/_service_type` | connector | Update the connector service type |
| Core route in place | PUT | `/_connector/{connector_id}/_status` | connector | Update the connector status |
| Core route in place | GET | `/_data_stream` | data stream | Get data streams |
| Core route in place | POST | `/_data_stream/_migrate/{name}` | data stream | Convert an index alias to a data stream |
| Core route in place | POST | `/_data_stream/_modify` | data stream | Update data streams |
| Core route in place | POST | `/_data_stream/_promote/{name}` | data stream | Promote a data stream |
| Core route in place | GET | `/_data_stream/_stats` | data stream | Get data stream stats |
| Core route in place | DELETE | `/_data_stream/{name}` | data stream | Delete data streams |
| Core route in place | GET | `/_data_stream/{name}` | data stream | Get data streams |
| Core route in place | PUT | `/_data_stream/{name}` | data stream | Create a data stream |
| Core route in place | GET | `/_data_stream/{name}/_lifecycle` | data stream | Get data stream lifecycles |
| Core route in place | PUT | `/_data_stream/{name}/_lifecycle` | data stream | Update data stream lifecycles |
| Core route in place | GET | `/_data_stream/{name}/_mappings` | data stream | Get data stream mappings |
| Core route in place | PUT | `/_data_stream/{name}/_mappings` | data stream | Update data stream mappings |
| Core route in place | DELETE | `/_data_stream/{name}/_options` | data stream | Delete data stream options |
| Core route in place | GET | `/_data_stream/{name}/_options` | data stream | Get data stream options |
| Core route in place | PUT | `/_data_stream/{name}/_options` | data stream | Update data stream options |
| Core route in place | GET | `/_data_stream/{name}/_settings` | data stream | Get data stream settings |
| Core route in place | PUT | `/_data_stream/{name}/_settings` | data stream | Update data stream settings |
| Core route in place | GET | `/_data_stream/{name}/_stats` | data stream | Get data stream stats |
| Core route in place | GET | `/_lifecycle/stats` | data stream | Get data stream lifecycle stats |
| Core route in place | POST | `/{index}/_downsample/{target_index}` | data stream | Downsample an index |
| Core route in place | GET | `/{index}/_lifecycle/explain` | data stream | Get the status for a data stream lifecycle |
| Core route in place | POST | `/_bulk` | document | Bulk index or delete documents |
| Core route in place | PUT | `/_bulk` | document | Bulk index or delete documents |
| Core route in place | POST | `/_delete_by_query/{task_id}/_rethrottle` | document | Throttle a delete by query operation |
| Core route in place | GET | `/_mget` | document | Get multiple documents |
| Core route in place | POST | `/_mget` | document | Get multiple documents |
| Core route in place | GET | `/_mtermvectors` | document | Get multiple term vectors |
| Core route in place | POST | `/_mtermvectors` | document | Get multiple term vectors |
| Core route in place | POST | `/_reindex` | document | Reindex documents |
| Core route in place | POST | `/_reindex/{task_id}/_rethrottle` | document | Throttle a reindex operation |
| Core route in place | POST | `/_update_by_query/{task_id}/_rethrottle` | document | Throttle an update by query operation |
| Core route in place | POST | `/{index}/_bulk` | document | Bulk index or delete documents |
| Core route in place | PUT | `/{index}/_bulk` | document | Bulk index or delete documents |
| Core route in place | POST | `/{index}/_create/{id}` | document | Create a new document in the index |
| Core route in place | PUT | `/{index}/_create/{id}` | document | Create a new document in the index |
| Core route in place | POST | `/{index}/_delete_by_query` | document | Delete documents |
| Core route in place | POST | `/{index}/_doc` | document | Create or update a document in an index |
| Core route in place | DELETE | `/{index}/_doc/{id}` | document | Delete a document |
| Core route in place | GET | `/{index}/_doc/{id}` | document | Get a document by its ID |
| Core route in place | HEAD | `/{index}/_doc/{id}` | document | Check a document |
| Core route in place | POST | `/{index}/_doc/{id}` | document | Create or update a document in an index |
| Core route in place | PUT | `/{index}/_doc/{id}` | document | Create or update a document in an index |
| Core route in place | GET | `/{index}/_mget` | document | Get multiple documents |
| Core route in place | POST | `/{index}/_mget` | document | Get multiple documents |
| Core route in place | GET | `/{index}/_mtermvectors` | document | Get multiple term vectors |
| Core route in place | POST | `/{index}/_mtermvectors` | document | Get multiple term vectors |
| Core route in place | GET | `/{index}/_source/{id}` | document | Get a document's source |
| Core route in place | HEAD | `/{index}/_source/{id}` | document | Check for a document source |
| Core route in place | GET | `/{index}/_termvectors` | document | Get term vector information |
| Core route in place | POST | `/{index}/_termvectors` | document | Get term vector information |
| Core route in place | GET | `/{index}/_termvectors/{id}` | document | Get term vector information |
| Core route in place | POST | `/{index}/_termvectors/{id}` | document | Get term vector information |
| Core route in place | POST | `/{index}/_update_by_query` | document | Update documents |
| Core route in place | POST | `/{index}/_update/{id}` | document | Update a document |
| Core route in place | GET | `/_enrich/_stats` | enrich | Get enrich stats |
| Core route in place | GET | `/_enrich/policy` | enrich | Get an enrich policy |
| Core route in place | DELETE | `/_enrich/policy/{name}` | enrich | Delete an enrich policy |
| Core route in place | GET | `/_enrich/policy/{name}` | enrich | Get an enrich policy |
| Core route in place | PUT | `/_enrich/policy/{name}` | enrich | Create an enrich policy |
| Core route in place | PUT | `/_enrich/policy/{name}/_execute` | enrich | Run an enrich policy |
| Core route in place | DELETE | `/_eql/search/{id}` | eql | Delete an async EQL search |
| Core route in place | GET | `/_eql/search/{id}` | eql | Get async EQL search results |
| Core route in place | GET | `/_eql/search/status/{id}` | eql | Get the async EQL status |
| Core route in place | GET | `/{index}/_eql/search` | eql | Get EQL search results |
| Core route in place | POST | `/{index}/_eql/search` | eql | Get EQL search results |
| Core route in place | POST | `/_query` | esql | Run an ES\|QL query |
| Core route in place | POST | `/_query/async` | esql | Run an async ES\|QL query |
| Core route in place | DELETE | `/_query/async/{id}` | esql | Delete an async ES\|QL query |
| Core route in place | GET | `/_query/async/{id}` | esql | Get async ES\|QL query results |
| Core route in place | POST | `/_query/async/{id}/stop` | esql | Stop async ES\|QL query |
| Core route in place | GET | `/_query/data_source` | esql | Get ES\|QL data sources |
| Core route in place | DELETE | `/_query/data_source/{name}` | esql | Delete ES\|QL data sources |
| Core route in place | GET | `/_query/data_source/{name}` | esql | Get ES\|QL data sources |
| Core route in place | PUT | `/_query/data_source/{name}` | esql | Create or update an ES\|QL data source |
| Core route in place | GET | `/_query/dataset` | esql | Get ES\|QL datasets |
| Core route in place | DELETE | `/_query/dataset/{name}` | esql | Delete ES\|QL datasets |
| Core route in place | GET | `/_query/dataset/{name}` | esql | Get ES\|QL datasets |
| Core route in place | PUT | `/_query/dataset/{name}` | esql | Create or update an ES\|QL dataset |
| Core route in place | GET | `/_query/queries` | esql | Get running ES\|QL queries information |
| Core route in place | GET | `/_query/queries/{id}` | esql | Get a specific running ES\|QL query information |
| Core route in place | GET | `/_query/view` | esql | Get an ES\|QL view |
| Core route in place | DELETE | `/_query/view/{name}` | esql | Delete an ES\|QL view |
| Core route in place | GET | `/_query/view/{name}` | esql | Get an ES\|QL view |
| Core route in place | PUT | `/_query/view/{name}` | esql | Create or update an ES\|QL view |
| Core route in place | GET | `/_features` | features | Get the features |
| Core route in place | POST | `/_features/_reset` | features | Reset the features |
| Core route in place | GET | `/_fleet/_fleet_msearch` | fleet | Run multiple Fleet searches |
| Core route in place | POST | `/_fleet/_fleet_msearch` | fleet | Run multiple Fleet searches |
| Core route in place | GET | `/{index}/_fleet/_fleet_msearch` | fleet | Run multiple Fleet searches |
| Core route in place | POST | `/{index}/_fleet/_fleet_msearch` | fleet | Run multiple Fleet searches |
| Core route in place | GET | `/{index}/_fleet/_fleet_search` | fleet | Run a Fleet search |
| Core route in place | POST | `/{index}/_fleet/_fleet_search` | fleet | Run a Fleet search |
| Core route in place | GET | `/{index}/_fleet/global_checkpoints` | fleet | Get global checkpoints |
| Core route in place | GET | `/{index}/_graph/explore` | graph | Explore graph analytics |
| Core route in place | POST | `/{index}/_graph/explore` | graph | Explore graph analytics |
| Core route in place | GET | `/_health_report` | health_report | Get the cluster health |
| Core route in place | GET | `/_health_report/{feature}` | health_report | Get the cluster health |
| Core route in place | POST | `/_ilm/migrate_to_data_tiers` | ilm | Migrate to data tiers routing |
| Core route in place | POST | `/_ilm/move/{index}` | ilm | Move to a lifecycle step |
| Core route in place | GET | `/_ilm/policy` | ilm | Get lifecycle policies |
| Core route in place | DELETE | `/_ilm/policy/{policy}` | ilm | Delete a lifecycle policy |
| Core route in place | GET | `/_ilm/policy/{policy}` | ilm | Get lifecycle policies |
| Core route in place | PUT | `/_ilm/policy/{policy}` | ilm | Create or update a lifecycle policy |
| Core route in place | POST | `/_ilm/start` | ilm | Start the ILM plugin |
| Core route in place | GET | `/_ilm/status` | ilm | Get the ILM status |
| Core route in place | POST | `/_ilm/stop` | ilm | Stop the ILM plugin |
| Core route in place | GET | `/{index}/_ilm/explain` | ilm | Explain the lifecycle state |
| Core route in place | POST | `/{index}/_ilm/remove` | ilm | Remove policies from an index |
| Core route in place | POST | `/{index}/_ilm/retry` | ilm | Retry a policy |
| Core route in place | GET | `/_alias` | indices | Get aliases |
| Core route in place | GET | `/_alias/{name}` | indices | Get aliases |
| Core route in place | HEAD | `/_alias/{name}` | indices | Check aliases |
| Core route in place | POST | `/_aliases` | indices | Update aliases and delete indices atomically |
| Core route in place | GET | `/_analyze` | indices | Get tokens from text analysis |
| Core route in place | POST | `/_analyze` | indices | Get tokens from text analysis |
| Core route in place | POST | `/_cache/clear` | indices | Clear the cache |
| Core route in place | GET | `/_component_template` | indices | Get component templates |
| Core route in place | DELETE | `/_component_template/{name}` | indices | Delete component templates |
| Core route in place | GET | `/_component_template/{name}` | indices | Get component templates |
| Core route in place | HEAD | `/_component_template/{name}` | indices | Check component templates |
| Core route in place | POST | `/_component_template/{name}` | indices | Create or update a component template |
| Core route in place | PUT | `/_component_template/{name}` | indices | Create or update a component template |
| Core route in place | GET | `/_dangling` | indices | Get the dangling indices |
| Core route in place | DELETE | `/_dangling/{index_uuid}` | indices | Delete a dangling index |
| Core route in place | POST | `/_dangling/{index_uuid}` | indices | Import a dangling index |
| Core route in place | DELETE | `/_data_stream/{name}/_lifecycle` | indices | Delete data stream lifecycles |
| Core route in place | GET | `/_flush` | indices | Flush data streams or indices |
| Core route in place | POST | `/_flush` | indices | Flush data streams or indices |
| Core route in place | POST | `/_forcemerge` | indices | Force a merge |
| Core route in place | GET | `/_index_template` | indices | Get index templates |
| Core route in place | POST | `/_index_template/_simulate` | indices | Simulate an index template |
| Core route in place | POST | `/_index_template/_simulate_index/{name}` | indices | Simulate an index |
| Core route in place | POST | `/_index_template/_simulate/{name}` | indices | Simulate an index template |
| Core route in place | DELETE | `/_index_template/{name}` | indices | Delete an index template |
| Core route in place | GET | `/_index_template/{name}` | indices | Get index templates |
| Core route in place | HEAD | `/_index_template/{name}` | indices | Check index templates |
| Core route in place | POST | `/_index_template/{name}` | indices | Create or update an index template |
| Core route in place | PUT | `/_index_template/{name}` | indices | Create or update an index template |
| Core route in place | GET | `/_mapping` | indices | Get mapping definitions |
| Core route in place | GET | `/_mapping/field/{fields}` | indices | Get field mapping definitions |
| Core route in place | GET | `/_recovery` | indices | Get index recovery information |
| Core route in place | GET | `/_refresh` | indices | Refresh an index |
| Core route in place | POST | `/_refresh` | indices | Refresh an index |
| Core route in place | GET | `/_resolve/cluster` | indices | Resolve the cluster |
| Core route in place | GET | `/_resolve/cluster/{name}` | indices | Resolve the cluster |
| Core route in place | GET | `/_resolve/index/{name}` | indices | Resolve indices |
| Core route in place | POST | `/_resolve/index/{name}` | indices | Resolve indices |
| Core route in place | GET | `/_segments` | indices | Get index segments |
| Core route in place | GET | `/_settings` | indices | Get index settings |
| Core route in place | PUT | `/_settings` | indices | Update index settings |
| Core route in place | GET | `/_settings/{name}` | indices | Get index settings |
| Core route in place | GET | `/_shard_stores` | indices | Get index shard stores |
| Core route in place | GET | `/_stats` | indices | Get index statistics |
| Core route in place | GET | `/_stats/{metric}` | indices | Get index statistics |
| Core route in place | GET | `/_template` | indices | Get legacy index templates |
| Core route in place | DELETE | `/_template/{name}` | indices | Delete a legacy index template |
| Core route in place | GET | `/_template/{name}` | indices | Get legacy index templates |
| Core route in place | HEAD | `/_template/{name}` | indices | Check existence of index templates |
| Core route in place | POST | `/_template/{name}` | indices | Create or update a legacy index template |
| Core route in place | PUT | `/_template/{name}` | indices | Create or update a legacy index template |
| Core route in place | GET | `/_validate/query` | indices | Validate a query |
| Core route in place | POST | `/_validate/query` | indices | Validate a query |
| Core route in place | POST | `/{alias}/_rollover` | indices | Roll over to a new index |
| Core route in place | POST | `/{alias}/_rollover/{new_index}` | indices | Roll over to a new index |
| Core route in place | DELETE | `/{index}` | indices | Delete indices |
| Core route in place | GET | `/{index}` | indices | Get index information |
| Core route in place | HEAD | `/{index}` | indices | Check indices |
| Core route in place | PUT | `/{index}` | indices | Create an index |
| Core route in place | GET | `/{index}/_alias` | indices | Get aliases |
| Core route in place | DELETE | `/{index}/_alias/{name}` | indices | Delete an alias |
| Core route in place | GET | `/{index}/_alias/{name}` | indices | Get aliases |
| Core route in place | HEAD | `/{index}/_alias/{name}` | indices | Check aliases |
| Core route in place | POST | `/{index}/_alias/{name}` | indices | Create or update an alias |
| Core route in place | PUT | `/{index}/_alias/{name}` | indices | Create or update an alias |
| Core route in place | DELETE | `/{index}/_aliases/{name}` | indices | Delete an alias |
| Core route in place | POST | `/{index}/_aliases/{name}` | indices | Create or update an alias |
| Core route in place | PUT | `/{index}/_aliases/{name}` | indices | Create or update an alias |
| Core route in place | GET | `/{index}/_analyze` | indices | Get tokens from text analysis |
| Core route in place | POST | `/{index}/_analyze` | indices | Get tokens from text analysis |
| Core route in place | DELETE | `/{index}/_block/{block}` | indices | Remove an index block |
| Core route in place | PUT | `/{index}/_block/{block}` | indices | Add an index block |
| Core route in place | POST | `/{index}/_cache/clear` | indices | Clear the cache |
| Core route in place | POST | `/{index}/_clone/{target}` | indices | Clone an index |
| Core route in place | PUT | `/{index}/_clone/{target}` | indices | Clone an index |
| Core route in place | POST | `/{index}/_close` | indices | Close an index |
| Core route in place | POST | `/{index}/_disk_usage` | indices | Analyze the index disk usage |
| Core route in place | GET | `/{index}/_field_usage_stats` | indices | Get field usage stats |
| Core route in place | GET | `/{index}/_flush` | indices | Flush data streams or indices |
| Core route in place | POST | `/{index}/_flush` | indices | Flush data streams or indices |
| Core route in place | POST | `/{index}/_forcemerge` | indices | Force a merge |
| Core route in place | GET | `/{index}/_mapping` | indices | Get mapping definitions |
| Core route in place | POST | `/{index}/_mapping` | indices | Update field mappings |
| Core route in place | PUT | `/{index}/_mapping` | indices | Update field mappings |
| Core route in place | GET | `/{index}/_mapping/field/{fields}` | indices | Get field mapping definitions |
| Core route in place | POST | `/{index}/_open` | indices | Open a closed index |
| Core route in place | GET | `/{index}/_recovery` | indices | Get index recovery information |
| Core route in place | GET | `/{index}/_refresh` | indices | Refresh an index |
| Core route in place | POST | `/{index}/_refresh` | indices | Refresh an index |
| Core route in place | GET | `/{index}/_reload_search_analyzers` | indices | Reload search analyzers |
| Core route in place | POST | `/{index}/_reload_search_analyzers` | indices | Reload search analyzers |
| Core route in place | GET | `/{index}/_segments` | indices | Get index segments |
| Core route in place | GET | `/{index}/_settings` | indices | Get index settings |
| Core route in place | PUT | `/{index}/_settings` | indices | Update index settings |
| Core route in place | GET | `/{index}/_settings/{name}` | indices | Get index settings |
| Core route in place | GET | `/{index}/_shard_stores` | indices | Get index shard stores |
| Core route in place | POST | `/{index}/_shrink/{target}` | indices | Shrink an index |
| Core route in place | PUT | `/{index}/_shrink/{target}` | indices | Shrink an index |
| Core route in place | POST | `/{index}/_split/{target}` | indices | Split an index |
| Core route in place | PUT | `/{index}/_split/{target}` | indices | Split an index |
| Core route in place | GET | `/{index}/_stats` | indices | Get index statistics |
| Core route in place | GET | `/{index}/_stats/{metric}` | indices | Get index statistics |
| Core route in place | GET | `/{index}/_validate/query` | indices | Validate a query |
| Core route in place | POST | `/{index}/_validate/query` | indices | Validate a query |
| Core route in place | GET | `/_inference` | inference | Get an inference endpoint |
| Core route in place | DELETE | `/_inference/_region_policy` | inference | Delete the inference region policy |
| Core route in place | GET | `/_inference/_region_policy` | inference | Get the inference region policy |
| Core route in place | PUT | `/_inference/_region_policy` | inference | Create or update the inference region policy |
| Core route in place | DELETE | `/_inference/{inference_id}` | inference | Delete an inference endpoint |
| Core route in place | GET | `/_inference/{inference_id}` | inference | Get an inference endpoint |
| Core route in place | POST | `/_inference/{inference_id}` | inference | Perform inference on the service |
| Core route in place | PUT | `/_inference/{inference_id}` | inference | Create an inference endpoint |
| Core route in place | PUT | `/_inference/{inference_id}/_update` | inference | Update an inference endpoint |
| Core route in place | GET | `/_inference/{task_type}/_all` | inference | Get an inference endpoint |
| Core route in place | PUT | `/_inference/{task_type}/{ai21_inference_id}` | inference | Create a AI21 inference endpoint |
| Core route in place | PUT | `/_inference/{task_type}/{alibabacloud_inference_id}` | inference | Create an AlibabaCloud AI Search inference endpoint |
| Core route in place | PUT | `/_inference/{task_type}/{amazonbedrock_inference_id}` | inference | Create an Amazon Bedrock inference endpoint |
| Core route in place | PUT | `/_inference/{task_type}/{amazonsagemaker_inference_id}` | inference | Create an Amazon SageMaker inference endpoint |
| Core route in place | PUT | `/_inference/{task_type}/{anthropic_inference_id}` | inference | Create an Anthropic inference endpoint |
| Core route in place | PUT | `/_inference/{task_type}/{azureaistudio_inference_id}` | inference | Create an Azure AI studio inference endpoint |
| Core route in place | PUT | `/_inference/{task_type}/{azureopenai_inference_id}` | inference | Create an Azure OpenAI inference endpoint |
| Core route in place | PUT | `/_inference/{task_type}/{cohere_inference_id}` | inference | Create a Cohere inference endpoint |
| Core route in place | PUT | `/_inference/{task_type}/{contextualai_inference_id}` | inference | Create an Contextual AI inference endpoint |
| Core route in place | PUT | `/_inference/{task_type}/{custom_inference_id}` | inference | Create a custom inference endpoint |
| Core route in place | PUT | `/_inference/{task_type}/{deepseek_inference_id}` | inference | Create a DeepSeek inference endpoint |
| Core route in place | PUT | `/_inference/{task_type}/{elasticsearch_inference_id}` | inference | Create an Elasticsearch inference endpoint |
| Core route in place | PUT | `/_inference/{task_type}/{elser_inference_id}` | inference | Create an ELSER inference endpoint |
| Core route in place | PUT | `/_inference/{task_type}/{fireworksai_inference_id}` | inference | Create a Fireworks AI inference endpoint |
| Core route in place | PUT | `/_inference/{task_type}/{googleaistudio_inference_id}` | inference | Create an Google AI Studio inference endpoint |
| Core route in place | PUT | `/_inference/{task_type}/{googlevertexai_inference_id}` | inference | Create a Google Vertex AI inference endpoint |
| Core route in place | PUT | `/_inference/{task_type}/{groq_inference_id}` | inference | Create a Groq inference endpoint |
| Core route in place | PUT | `/_inference/{task_type}/{huggingface_inference_id}` | inference | Create a Hugging Face inference endpoint |
| Core route in place | DELETE | `/_inference/{task_type}/{inference_id}` | inference | Delete an inference endpoint |
| Core route in place | GET | `/_inference/{task_type}/{inference_id}` | inference | Get an inference endpoint |
| Core route in place | POST | `/_inference/{task_type}/{inference_id}` | inference | Perform inference on the service |
| Core route in place | PUT | `/_inference/{task_type}/{inference_id}` | inference | Create an inference endpoint |
| Core route in place | PUT | `/_inference/{task_type}/{inference_id}/_update` | inference | Update an inference endpoint |
| Core route in place | PUT | `/_inference/{task_type}/{jinaai_inference_id}` | inference | Create a JinaAI inference endpoint |
| Core route in place | PUT | `/_inference/{task_type}/{llama_inference_id}` | inference | Create a Llama inference endpoint |
| Core route in place | PUT | `/_inference/{task_type}/{mistral_inference_id}` | inference | Create a Mistral inference endpoint |
| Core route in place | PUT | `/_inference/{task_type}/{nvidia_inference_id}` | inference | Create an Nvidia inference endpoint |
| Core route in place | PUT | `/_inference/{task_type}/{openai_inference_id}` | inference | Create an OpenAI inference endpoint |
| Core route in place | PUT | `/_inference/{task_type}/{openshiftai_inference_id}` | inference | Create an OpenShift AI inference endpoint |
| Core route in place | PUT | `/_inference/{task_type}/{voyageai_inference_id}` | inference | Create a VoyageAI inference endpoint |
| Core route in place | PUT | `/_inference/{task_type}/{watsonx_inference_id}` | inference | Create a Watsonx inference endpoint |
| Core route in place | POST | `/_inference/chat_completion/{inference_id}` | inference | Perform non-streaming chat completion inference on the service |
| Core route in place | POST | `/_inference/chat_completion/{inference_id}/_stream` | inference | Perform streaming chat completion inference on the service |
| Core route in place | POST | `/_inference/completion/{inference_id}` | inference | Perform completion inference on the service |
| Core route in place | POST | `/_inference/completion/{inference_id}/_stream` | inference | Perform streaming completion inference on the service |
| Core route in place | POST | `/_inference/decision/{inference_id}` | inference | Perform decision inference on the service |
| Core route in place | POST | `/_inference/document_extraction/{inference_id}` | inference | Perform document extraction inference on the service |
| Core route in place | POST | `/_inference/embedding/{inference_id}` | inference | Perform dense embedding inference on the service |
| Core route in place | POST | `/_inference/rerank/{inference_id}` | inference | Perform reranking inference on the service |
| Core route in place | POST | `/_inference/sparse_embedding/{inference_id}` | inference | Perform sparse embedding inference on the service |
| Core route in place | POST | `/_inference/text_embedding/{inference_id}` | inference | Perform text embedding inference on the service |
| Core route in place | GET | `/` | info | Get cluster info |
| Core route in place | GET | `/_ingest/_simulate` | ingest | Simulate data ingestion |
| Core route in place | POST | `/_ingest/_simulate` | ingest | Simulate data ingestion |
| Core route in place | GET | `/_ingest/{index}/_simulate` | ingest | Simulate data ingestion |
| Core route in place | POST | `/_ingest/{index}/_simulate` | ingest | Simulate data ingestion |
| Core route in place | GET | `/_ingest/geoip/database` | ingest | Get GeoIP database configurations |
| Core route in place | DELETE | `/_ingest/geoip/database/{id}` | ingest | Delete GeoIP database configurations |
| Core route in place | GET | `/_ingest/geoip/database/{id}` | ingest | Get GeoIP database configurations |
| Core route in place | PUT | `/_ingest/geoip/database/{id}` | ingest | Create or update a GeoIP database configuration |
| Core route in place | GET | `/_ingest/geoip/stats` | ingest | Get GeoIP statistics |
| Core route in place | GET | `/_ingest/ip_location/database` | ingest | Get IP geolocation database configurations |
| Core route in place | DELETE | `/_ingest/ip_location/database/{id}` | ingest | Delete IP geolocation database configurations |
| Core route in place | GET | `/_ingest/ip_location/database/{id}` | ingest | Get IP geolocation database configurations |
| Core route in place | PUT | `/_ingest/ip_location/database/{id}` | ingest | Create or update an IP geolocation database configuration |
| Core route in place | GET | `/_ingest/pipeline` | ingest | Get pipelines |
| Core route in place | GET | `/_ingest/pipeline/_simulate` | ingest | Simulate a pipeline |
| Core route in place | POST | `/_ingest/pipeline/_simulate` | ingest | Simulate a pipeline |
| Core route in place | DELETE | `/_ingest/pipeline/{id}` | ingest | Delete pipelines |
| Core route in place | GET | `/_ingest/pipeline/{id}` | ingest | Get pipelines |
| Core route in place | PUT | `/_ingest/pipeline/{id}` | ingest | Create or update a pipeline |
| Core route in place | GET | `/_ingest/pipeline/{id}/_simulate` | ingest | Simulate a pipeline |
| Core route in place | POST | `/_ingest/pipeline/{id}/_simulate` | ingest | Simulate a pipeline |
| Core route in place | GET | `/_ingest/processor/grok` | ingest | Run a grok processor |
| Core route in place | DELETE | `/_license` | license | Delete the license |
| Core route in place | GET | `/_license` | license | Get license information |
| Core route in place | POST | `/_license` | license | Update the license |
| Core route in place | PUT | `/_license` | license | Update the license |
| Core route in place | GET | `/_license/basic_status` | license | Get the basic license status |
| Core route in place | POST | `/_license/start_basic` | license | Start a basic license |
| Core route in place | POST | `/_license/start_trial` | license | Start a trial |
| Core route in place | GET | `/_license/trial_status` | license | Get the trial status |
| Core route in place | GET | `/_logstash/pipeline` | logstash | Get Logstash pipelines |
| Core route in place | DELETE | `/_logstash/pipeline/{id}` | logstash | Delete a Logstash pipeline |
| Core route in place | GET | `/_logstash/pipeline/{id}` | logstash | Get Logstash pipelines |
| Core route in place | PUT | `/_logstash/pipeline/{id}` | logstash | Create or update a Logstash pipeline |
| Core route in place | POST | `/_create_from/{source}/{dest}` | migration | Create an index from a source index |
| Core route in place | PUT | `/_create_from/{source}/{dest}` | migration | Create an index from a source index |
| Core route in place | GET | `/_migration/deprecations` | migration | Get deprecation information |
| Core route in place | POST | `/_migration/reindex` | migration | Reindex legacy backing indices |
| Core route in place | POST | `/_migration/reindex/{index}/_cancel` | migration | Cancel a migration reindex operation |
| Core route in place | GET | `/_migration/reindex/{index}/_status` | migration | Get the migration reindexing status |
| Core route in place | GET | `/_migration/system_features` | migration | Get feature migration information |
| Core route in place | POST | `/_migration/system_features` | migration | Start the feature migration |
| Core route in place | GET | `/{index}/_migration/deprecations` | migration | Get deprecation information |
| Core route in place | GET | `/_ml/info` | ml | Get machine learning information |
| Core route in place | GET | `/_ml/memory/_stats` | ml | Get machine learning memory usage info |
| Core route in place | GET | `/_ml/memory/{node_id}/_stats` | ml | Get machine learning memory usage info |
| Core route in place | POST | `/_ml/set_upgrade_mode` | ml | Set upgrade_mode for ML indices |
| Core route in place | DELETE | `/_ml/_delete_expired_data` | ml anomaly | Delete expired ML data |
| Core route in place | DELETE | `/_ml/_delete_expired_data/{job_id}` | ml anomaly | Delete expired ML data |
| Core route in place | GET | `/_ml/anomaly_detectors` | ml anomaly | Get anomaly detection jobs configuration info |
| Core route in place | POST | `/_ml/anomaly_detectors/_estimate_model_memory` | ml anomaly | Estimate job model memory usage |
| Core route in place | GET | `/_ml/anomaly_detectors/_stats` | ml anomaly | Get anomaly detection job stats |
| Core route in place | DELETE | `/_ml/anomaly_detectors/{job_id}` | ml anomaly | Delete an anomaly detection job |
| Core route in place | GET | `/_ml/anomaly_detectors/{job_id}` | ml anomaly | Get anomaly detection jobs configuration info |
| Core route in place | PUT | `/_ml/anomaly_detectors/{job_id}` | ml anomaly | Create an anomaly detection job |
| Core route in place | POST | `/_ml/anomaly_detectors/{job_id}/_close` | ml anomaly | Close anomaly detection jobs |
| Core route in place | POST | `/_ml/anomaly_detectors/{job_id}/_data` | ml anomaly | Send data to an anomaly detection job for analysis |
| Core route in place | POST | `/_ml/anomaly_detectors/{job_id}/_flush` | ml anomaly | Force buffered data to be processed |
| Core route in place | DELETE | `/_ml/anomaly_detectors/{job_id}/_forecast` | ml anomaly | Delete forecasts from a job |
| Core route in place | POST | `/_ml/anomaly_detectors/{job_id}/_forecast` | ml anomaly | Predict future behavior of a time series |
| Core route in place | DELETE | `/_ml/anomaly_detectors/{job_id}/_forecast/{forecast_id}` | ml anomaly | Delete forecasts from a job |
| Core route in place | POST | `/_ml/anomaly_detectors/{job_id}/_open` | ml anomaly | Open anomaly detection jobs |
| Core route in place | POST | `/_ml/anomaly_detectors/{job_id}/_reset` | ml anomaly | Reset an anomaly detection job |
| Core route in place | GET | `/_ml/anomaly_detectors/{job_id}/_stats` | ml anomaly | Get anomaly detection job stats |
| Core route in place | POST | `/_ml/anomaly_detectors/{job_id}/_update` | ml anomaly | Update an anomaly detection job |
| Core route in place | GET | `/_ml/anomaly_detectors/{job_id}/model_snapshots` | ml anomaly | Get model snapshots info |
| Core route in place | POST | `/_ml/anomaly_detectors/{job_id}/model_snapshots` | ml anomaly | Get model snapshots info |
| Core route in place | DELETE | `/_ml/anomaly_detectors/{job_id}/model_snapshots/{snapshot_id}` | ml anomaly | Delete a model snapshot |
| Core route in place | GET | `/_ml/anomaly_detectors/{job_id}/model_snapshots/{snapshot_id}` | ml anomaly | Get model snapshots info |
| Core route in place | POST | `/_ml/anomaly_detectors/{job_id}/model_snapshots/{snapshot_id}` | ml anomaly | Get model snapshots info |
| Core route in place | POST | `/_ml/anomaly_detectors/{job_id}/model_snapshots/{snapshot_id}/_revert` | ml anomaly | Revert to a snapshot |
| Core route in place | POST | `/_ml/anomaly_detectors/{job_id}/model_snapshots/{snapshot_id}/_update` | ml anomaly | Update a snapshot |
| Core route in place | POST | `/_ml/anomaly_detectors/{job_id}/model_snapshots/{snapshot_id}/_upgrade` | ml anomaly | Upgrade a snapshot |
| Core route in place | GET | `/_ml/anomaly_detectors/{job_id}/model_snapshots/{snapshot_id}/_upgrade/_stats` | ml anomaly | Get anomaly detection job model snapshot upgrade usage info |
| Core route in place | GET | `/_ml/anomaly_detectors/{job_id}/results/buckets` | ml anomaly | Get anomaly detection job results for buckets |
| Core route in place | POST | `/_ml/anomaly_detectors/{job_id}/results/buckets` | ml anomaly | Get anomaly detection job results for buckets |
| Core route in place | GET | `/_ml/anomaly_detectors/{job_id}/results/buckets/{timestamp}` | ml anomaly | Get anomaly detection job results for buckets |
| Core route in place | POST | `/_ml/anomaly_detectors/{job_id}/results/buckets/{timestamp}` | ml anomaly | Get anomaly detection job results for buckets |
| Core route in place | GET | `/_ml/anomaly_detectors/{job_id}/results/categories` | ml anomaly | Get anomaly detection job results for categories |
| Core route in place | POST | `/_ml/anomaly_detectors/{job_id}/results/categories` | ml anomaly | Get anomaly detection job results for categories |
| Core route in place | GET | `/_ml/anomaly_detectors/{job_id}/results/categories/{category_id}` | ml anomaly | Get anomaly detection job results for categories |
| Core route in place | POST | `/_ml/anomaly_detectors/{job_id}/results/categories/{category_id}` | ml anomaly | Get anomaly detection job results for categories |
| Core route in place | GET | `/_ml/anomaly_detectors/{job_id}/results/influencers` | ml anomaly | Get anomaly detection job results for influencers |
| Core route in place | POST | `/_ml/anomaly_detectors/{job_id}/results/influencers` | ml anomaly | Get anomaly detection job results for influencers |
| Core route in place | GET | `/_ml/anomaly_detectors/{job_id}/results/overall_buckets` | ml anomaly | Get overall bucket results |
| Core route in place | POST | `/_ml/anomaly_detectors/{job_id}/results/overall_buckets` | ml anomaly | Get overall bucket results |
| Core route in place | GET | `/_ml/anomaly_detectors/{job_id}/results/records` | ml anomaly | Get anomaly records for an anomaly detection job |
| Core route in place | POST | `/_ml/anomaly_detectors/{job_id}/results/records` | ml anomaly | Get anomaly records for an anomaly detection job |
| Core route in place | GET | `/_ml/calendars` | ml anomaly | Get calendar configuration info |
| Core route in place | POST | `/_ml/calendars` | ml anomaly | Get calendar configuration info |
| Core route in place | DELETE | `/_ml/calendars/{calendar_id}` | ml anomaly | Delete a calendar |
| Core route in place | GET | `/_ml/calendars/{calendar_id}` | ml anomaly | Get calendar configuration info |
| Core route in place | POST | `/_ml/calendars/{calendar_id}` | ml anomaly | Get calendar configuration info |
| Core route in place | PUT | `/_ml/calendars/{calendar_id}` | ml anomaly | Create a calendar |
| Core route in place | GET | `/_ml/calendars/{calendar_id}/events` | ml anomaly | Get info about events in calendars |
| Core route in place | POST | `/_ml/calendars/{calendar_id}/events` | ml anomaly | Add scheduled events to the calendar |
| Core route in place | DELETE | `/_ml/calendars/{calendar_id}/events/{event_id}` | ml anomaly | Delete events from a calendar |
| Core route in place | DELETE | `/_ml/calendars/{calendar_id}/jobs/{job_id}` | ml anomaly | Delete anomaly jobs from a calendar |
| Core route in place | PUT | `/_ml/calendars/{calendar_id}/jobs/{job_id}` | ml anomaly | Add anomaly detection job to calendar |
| Core route in place | GET | `/_ml/datafeeds` | ml anomaly | Get datafeeds configuration info |
| Core route in place | GET | `/_ml/datafeeds/_preview` | ml anomaly | Preview a datafeed |
| Core route in place | POST | `/_ml/datafeeds/_preview` | ml anomaly | Preview a datafeed |
| Core route in place | GET | `/_ml/datafeeds/_stats` | ml anomaly | Get datafeed stats |
| Core route in place | DELETE | `/_ml/datafeeds/{datafeed_id}` | ml anomaly | Delete a datafeed |
| Core route in place | GET | `/_ml/datafeeds/{datafeed_id}` | ml anomaly | Get datafeeds configuration info |
| Core route in place | PUT | `/_ml/datafeeds/{datafeed_id}` | ml anomaly | Create a datafeed |
| Core route in place | GET | `/_ml/datafeeds/{datafeed_id}/_preview` | ml anomaly | Preview a datafeed |
| Core route in place | POST | `/_ml/datafeeds/{datafeed_id}/_preview` | ml anomaly | Preview a datafeed |
| Core route in place | POST | `/_ml/datafeeds/{datafeed_id}/_start` | ml anomaly | Start datafeeds |
| Core route in place | GET | `/_ml/datafeeds/{datafeed_id}/_stats` | ml anomaly | Get datafeed stats |
| Core route in place | POST | `/_ml/datafeeds/{datafeed_id}/_stop` | ml anomaly | Stop datafeeds |
| Core route in place | POST | `/_ml/datafeeds/{datafeed_id}/_update` | ml anomaly | Update a datafeed |
| Core route in place | GET | `/_ml/filters` | ml anomaly | Get filters |
| Core route in place | DELETE | `/_ml/filters/{filter_id}` | ml anomaly | Delete a filter |
| Core route in place | GET | `/_ml/filters/{filter_id}` | ml anomaly | Get filters |
| Core route in place | PUT | `/_ml/filters/{filter_id}` | ml anomaly | Create a filter |
| Core route in place | POST | `/_ml/filters/{filter_id}/_update` | ml anomaly | Update a filter |
| Core route in place | POST | `/_ml/data_frame/_evaluate` | ml data frame | Evaluate data frame analytics |
| Core route in place | GET | `/_ml/data_frame/analytics` | ml data frame | Get data frame analytics job configuration info |
| Core route in place | GET | `/_ml/data_frame/analytics/_explain` | ml data frame | Explain data frame analytics config |
| Core route in place | POST | `/_ml/data_frame/analytics/_explain` | ml data frame | Explain data frame analytics config |
| Core route in place | GET | `/_ml/data_frame/analytics/_preview` | ml data frame | Preview features used by data frame analytics |
| Core route in place | POST | `/_ml/data_frame/analytics/_preview` | ml data frame | Preview features used by data frame analytics |
| Core route in place | GET | `/_ml/data_frame/analytics/_stats` | ml data frame | Get data frame analytics job stats |
| Core route in place | DELETE | `/_ml/data_frame/analytics/{id}` | ml data frame | Delete a data frame analytics job |
| Core route in place | GET | `/_ml/data_frame/analytics/{id}` | ml data frame | Get data frame analytics job configuration info |
| Core route in place | PUT | `/_ml/data_frame/analytics/{id}` | ml data frame | Create a data frame analytics job |
| Core route in place | GET | `/_ml/data_frame/analytics/{id}/_explain` | ml data frame | Explain data frame analytics config |
| Core route in place | POST | `/_ml/data_frame/analytics/{id}/_explain` | ml data frame | Explain data frame analytics config |
| Core route in place | GET | `/_ml/data_frame/analytics/{id}/_preview` | ml data frame | Preview features used by data frame analytics |
| Core route in place | POST | `/_ml/data_frame/analytics/{id}/_preview` | ml data frame | Preview features used by data frame analytics |
| Core route in place | POST | `/_ml/data_frame/analytics/{id}/_start` | ml data frame | Start a data frame analytics job |
| Core route in place | GET | `/_ml/data_frame/analytics/{id}/_stats` | ml data frame | Get data frame analytics job stats |
| Core route in place | POST | `/_ml/data_frame/analytics/{id}/_stop` | ml data frame | Stop data frame analytics jobs |
| Core route in place | POST | `/_ml/data_frame/analytics/{id}/_update` | ml data frame | Update a data frame analytics job |
| Core route in place | GET | `/_ml/trained_models` | ml trained model | Get trained model configuration info |
| Core route in place | GET | `/_ml/trained_models/_stats` | ml trained model | Get trained models usage info |
| Core route in place | DELETE | `/_ml/trained_models/{model_id}` | ml trained model | Delete an unreferenced trained model |
| Core route in place | GET | `/_ml/trained_models/{model_id}` | ml trained model | Get trained model configuration info |
| Core route in place | PUT | `/_ml/trained_models/{model_id}` | ml trained model | Create a trained model |
| Core route in place | POST | `/_ml/trained_models/{model_id}/_infer` | ml trained model | Evaluate a trained model |
| Core route in place | GET | `/_ml/trained_models/{model_id}/_stats` | ml trained model | Get trained models usage info |
| Core route in place | PUT | `/_ml/trained_models/{model_id}/definition/{part}` | ml trained model | Create part of a trained model definition |
| Core route in place | POST | `/_ml/trained_models/{model_id}/deployment/_start` | ml trained model | Start a trained model deployment |
| Core route in place | POST | `/_ml/trained_models/{model_id}/deployment/_stop` | ml trained model | Stop a trained model deployment |
| Core route in place | POST | `/_ml/trained_models/{model_id}/deployment/_update` | ml trained model | Update a trained model deployment |
| Core route in place | POST | `/_ml/trained_models/{model_id}/deployment/cache/_clear` | ml trained model | Clear trained model deployment cache |
| Core route in place | DELETE | `/_ml/trained_models/{model_id}/model_aliases/{model_alias}` | ml trained model | Delete a trained model alias |
| Core route in place | PUT | `/_ml/trained_models/{model_id}/model_aliases/{model_alias}` | ml trained model | Create or update a trained model alias |
| Core route in place | PUT | `/_ml/trained_models/{model_id}/vocabulary` | ml trained model | Create a trained model vocabulary |
| Core route in place | GET | `/_prometheus/{index}/api/v1/label/{name}/values` | prometheus | Get Prometheus label values |
| Core route in place | GET | `/_prometheus/{index}/api/v1/labels` | prometheus | Get Prometheus label names |
| Core route in place | POST | `/_prometheus/{index}/api/v1/labels` | prometheus | Get Prometheus label names |
| Core route in place | GET | `/_prometheus/{index}/api/v1/metadata` | prometheus | Get Prometheus metric metadata |
| Core route in place | GET | `/_prometheus/{index}/api/v1/query` | prometheus | Run a PromQL instant query |
| Core route in place | POST | `/_prometheus/{index}/api/v1/query` | prometheus | Run a PromQL instant query |
| Core route in place | GET | `/_prometheus/{index}/api/v1/query_range` | prometheus | Run a PromQL range query |
| Core route in place | POST | `/_prometheus/{index}/api/v1/query_range` | prometheus | Run a PromQL range query |
| Core route in place | GET | `/_prometheus/{index}/api/v1/series` | prometheus | Find Prometheus series |
| Core route in place | POST | `/_prometheus/{index}/api/v1/series` | prometheus | Find Prometheus series |
| Core route in place | GET | `/_prometheus/{index}/api/v1/status/buildinfo` | prometheus | Get Prometheus build information |
| Core route in place | GET | `/_prometheus/api/v1/label/{name}/values` | prometheus | Get Prometheus label values |
| Core route in place | GET | `/_prometheus/api/v1/labels` | prometheus | Get Prometheus label names |
| Core route in place | POST | `/_prometheus/api/v1/labels` | prometheus | Get Prometheus label names |
| Core route in place | GET | `/_prometheus/api/v1/metadata` | prometheus | Get Prometheus metric metadata |
| Core route in place | GET | `/_prometheus/api/v1/query` | prometheus | Run a PromQL instant query |
| Core route in place | POST | `/_prometheus/api/v1/query` | prometheus | Run a PromQL instant query |
| Core route in place | GET | `/_prometheus/api/v1/query_range` | prometheus | Run a PromQL range query |
| Core route in place | POST | `/_prometheus/api/v1/query_range` | prometheus | Run a PromQL range query |
| Core route in place | GET | `/_prometheus/api/v1/series` | prometheus | Find Prometheus series |
| Core route in place | POST | `/_prometheus/api/v1/series` | prometheus | Find Prometheus series |
| Core route in place | GET | `/_prometheus/api/v1/status/buildinfo` | prometheus | Get Prometheus build information |
| Core route in place | POST | `/_prometheus/api/v1/write` | prometheus | Ingest Prometheus remote write data |
| Core route in place | POST | `/_prometheus/metrics/{dataset}/{namespace}/api/v1/write` | prometheus | Ingest Prometheus remote write data |
| Core route in place | POST | `/_prometheus/metrics/{dataset}/api/v1/write` | prometheus | Ingest Prometheus remote write data |
| Core route in place | GET | `/_query_rules` | query_rules | Get all query rulesets |
| Core route in place | DELETE | `/_query_rules/{ruleset_id}` | query_rules | Delete a query ruleset |
| Core route in place | GET | `/_query_rules/{ruleset_id}` | query_rules | Get a query ruleset |
| Core route in place | PUT | `/_query_rules/{ruleset_id}` | query_rules | Create or update a query ruleset |
| Core route in place | DELETE | `/_query_rules/{ruleset_id}/_rule/{rule_id}` | query_rules | Delete a query rule |
| Core route in place | GET | `/_query_rules/{ruleset_id}/_rule/{rule_id}` | query_rules | Get a query rule |
| Core route in place | PUT | `/_query_rules/{ruleset_id}/_rule/{rule_id}` | query_rules | Create or update a query rule |
| Core route in place | POST | `/_query_rules/{ruleset_id}/_test` | query_rules | Test a query ruleset |
| Core route in place | GET | `/_reindex` | reindex | Get information about all currently running reindex tasks |
| Core route in place | GET | `/_reindex/{task_id}` | reindex | Get the status and progress of a specific reindex task |
| Core route in place | POST | `/_reindex/{task_id}/_cancel` | reindex | Cancel an ongoing reindex task |
| Core route in place | GET | `/_rollup/data` | rollup | Get the rollup job capabilities |
| Core route in place | GET | `/_rollup/data/{id}` | rollup | Get the rollup job capabilities |
| Core route in place | GET | `/_rollup/job` | rollup | Get rollup job information |
| Core route in place | DELETE | `/_rollup/job/{id}` | rollup | Delete a rollup job |
| Core route in place | GET | `/_rollup/job/{id}` | rollup | Get rollup job information |
| Core route in place | PUT | `/_rollup/job/{id}` | rollup | Create a rollup job |
| Core route in place | POST | `/_rollup/job/{id}/_start` | rollup | Start rollup jobs |
| Core route in place | POST | `/_rollup/job/{id}/_stop` | rollup | Stop rollup jobs |
| Core route in place | GET | `/{index}/_rollup_search` | rollup | Search rolled-up data |
| Core route in place | POST | `/{index}/_rollup_search` | rollup | Search rolled-up data |
| Core route in place | GET | `/{index}/_rollup/data` | rollup | Get the rollup index capabilities |
| Core route in place | GET | `/_script_context` | script | Get script contexts |
| Core route in place | GET | `/_script_language` | script | Get script languages |
| Core route in place | DELETE | `/_scripts/{id}` | script | Delete a script or search template |
| Core route in place | GET | `/_scripts/{id}` | script | Get a script or search template |
| Core route in place | POST | `/_scripts/{id}` | script | Create or update a script or search template |
| Core route in place | PUT | `/_scripts/{id}` | script | Create or update a script or search template |
| Core route in place | POST | `/_scripts/{id}/{context}` | script | Create or update a script or search template |
| Core route in place | PUT | `/_scripts/{id}/{context}` | script | Create or update a script or search template |
| Core route in place | GET | `/_scripts/painless/_execute` | script | Run a script |
| Core route in place | POST | `/_scripts/painless/_execute` | script | Run a script |
| Core route in place | POST | `/_async_search` | search | Run an async search |
| Core route in place | DELETE | `/_async_search/{id}` | search | Delete an async search |
| Core route in place | GET | `/_async_search/{id}` | search | Get async search results |
| Core route in place | GET | `/_async_search/status/{id}` | search | Get the async search status |
| Core route in place | GET | `/_count` | search | Count search results |
| Core route in place | POST | `/_count` | search | Count search results |
| Core route in place | GET | `/_field_caps` | search | Get the field capabilities |
| Core route in place | POST | `/_field_caps` | search | Get the field capabilities |
| Core route in place | GET | `/_msearch` | search | Run multiple searches |
| Core route in place | POST | `/_msearch` | search | Run multiple searches |
| Core route in place | GET | `/_msearch/template` | search | Run multiple templated searches |
| Core route in place | POST | `/_msearch/template` | search | Run multiple templated searches |
| Core route in place | DELETE | `/_pit` | search | Close a point in time |
| Core route in place | GET | `/_rank_eval` | search | Evaluate ranked search results |
| Core route in place | POST | `/_rank_eval` | search | Evaluate ranked search results |
| Core route in place | GET | `/_render/template` | search | Render a search template |
| Core route in place | POST | `/_render/template` | search | Render a search template |
| Core route in place | GET | `/_render/template/{id}` | search | Render a search template |
| Core route in place | POST | `/_render/template/{id}` | search | Render a search template |
| Core route in place | GET | `/_search` | search | Run a search |
| Core route in place | POST | `/_search` | search | Run a search |
| Core route in place | GET | `/_search_shards` | search | Get the search shards |
| Core route in place | POST | `/_search_shards` | search | Get the search shards |
| Core route in place | DELETE | `/_search/scroll` | search | Clear a scrolling search |
| Core route in place | GET | `/_search/scroll` | search | Run a scrolling search |
| Core route in place | POST | `/_search/scroll` | search | Run a scrolling search |
| Core route in place | DELETE | `/_search/scroll/{scroll_id}` | search | Clear a scrolling search |
| Core route in place | GET | `/_search/scroll/{scroll_id}` | search | Run a scrolling search |
| Core route in place | POST | `/_search/scroll/{scroll_id}` | search | Run a scrolling search |
| Core route in place | GET | `/_search/template` | search | Run a search with a search template |
| Core route in place | POST | `/_search/template` | search | Run a search with a search template |
| Core route in place | POST | `/{index}/_async_search` | search | Run an async search |
| Core route in place | GET | `/{index}/_count` | search | Count search results |
| Core route in place | POST | `/{index}/_count` | search | Count search results |
| Core route in place | GET | `/{index}/_explain/{id}` | search | Explain a document match result |
| Core route in place | POST | `/{index}/_explain/{id}` | search | Explain a document match result |
| Core route in place | GET | `/{index}/_field_caps` | search | Get the field capabilities |
| Core route in place | POST | `/{index}/_field_caps` | search | Get the field capabilities |
| Core route in place | GET | `/{index}/_knn_eval` | search | Evaluate kNN search settings |
| Core route in place | POST | `/{index}/_knn_eval` | search | Evaluate kNN search settings |
| Core route in place | GET | `/{index}/_msearch` | search | Run multiple searches |
| Core route in place | POST | `/{index}/_msearch` | search | Run multiple searches |
| Core route in place | GET | `/{index}/_msearch/template` | search | Run multiple templated searches |
| Core route in place | POST | `/{index}/_msearch/template` | search | Run multiple templated searches |
| Core route in place | GET | `/{index}/_mvt/{field}/{zoom}/{x}/{y}` | search | Search a vector tile |
| Core route in place | POST | `/{index}/_mvt/{field}/{zoom}/{x}/{y}` | search | Search a vector tile |
| Core route in place | POST | `/{index}/_pit` | search | Open a point in time |
| Core route in place | GET | `/{index}/_rank_eval` | search | Evaluate ranked search results |
| Core route in place | POST | `/{index}/_rank_eval` | search | Evaluate ranked search results |
| Core route in place | GET | `/{index}/_search` | search | Run a search |
| Core route in place | POST | `/{index}/_search` | search | Run a search |
| Core route in place | GET | `/{index}/_search_shards` | search | Get the search shards |
| Core route in place | POST | `/{index}/_search_shards` | search | Get the search shards |
| Core route in place | GET | `/{index}/_search/template` | search | Run a search with a search template |
| Core route in place | POST | `/{index}/_search/template` | search | Run a search with a search template |
| Core route in place | GET | `/{index}/_terms_enum` | search | Get terms in an index |
| Core route in place | POST | `/{index}/_terms_enum` | search | Get terms in an index |
| Core route in place | GET | `/_application/search_application` | search_application | Get search applications |
| Core route in place | DELETE | `/_application/search_application/{name}` | search_application | Delete a search application |
| Core route in place | GET | `/_application/search_application/{name}` | search_application | Get search application details |
| Core route in place | PUT | `/_application/search_application/{name}` | search_application | Create or update a search application |
| Core route in place | POST | `/_application/search_application/{name}/_render_query` | search_application | Render a search application query |
| Core route in place | GET | `/_application/search_application/{name}/_search` | search_application | Run a search application search |
| Core route in place | POST | `/_application/search_application/{name}/_search` | search_application | Run a search application search |
| Core route in place | GET | `/_searchable_snapshots/{node_id}/cache/stats` | searchable_snapshots | Get cache statistics |
| Core route in place | POST | `/_searchable_snapshots/cache/clear` | searchable_snapshots | Clear the searchable snapshots shared cache |
| Core route in place | GET | `/_searchable_snapshots/cache/stats` | searchable_snapshots | Get cache statistics |
| Core route in place | GET | `/_searchable_snapshots/stats` | searchable_snapshots | Get searchable snapshot statistics |
| Core route in place | POST | `/_snapshot/{repository}/{snapshot}/_mount` | searchable_snapshots | Mount a snapshot |
| Core route in place | POST | `/{index}/_searchable_snapshots/cache/clear` | searchable_snapshots | Clear the searchable snapshots shared cache |
| Core route in place | GET | `/{index}/_searchable_snapshots/stats` | searchable_snapshots | Get searchable snapshot statistics |
| Core route in place | POST | `/_encryption/_reset` | security | Reset the project encryption key |
| Core route in place | GET | `/_security/_authenticate` | security | Authenticate a user |
| Core route in place | GET | `/_security/_query/api_key` | security | Find API keys with a query |
| Core route in place | POST | `/_security/_query/api_key` | security | Find API keys with a query |
| Core route in place | GET | `/_security/_query/role` | security | Find roles with a query |
| Core route in place | POST | `/_security/_query/role` | security | Find roles with a query |
| Core route in place | GET | `/_security/_query/user` | security | Find users with a query |
| Core route in place | POST | `/_security/_query/user` | security | Find users with a query |
| Core route in place | DELETE | `/_security/api_key` | security | Invalidate API keys |
| Core route in place | GET | `/_security/api_key` | security | Get API key information |
| Core route in place | POST | `/_security/api_key` | security | Create an API key |
| Core route in place | PUT | `/_security/api_key` | security | Create an API key |
| Core route in place | POST | `/_security/api_key/_bulk_update` | security | Bulk update API keys |
| Core route in place | PUT | `/_security/api_key/{id}` | security | Update an API key |
| Core route in place | POST | `/_security/api_key/{ids}/_clear_cache` | security | Clear the API key cache |
| Core route in place | POST | `/_security/api_key/clone` | security | Clone an API key |
| Core route in place | PUT | `/_security/api_key/clone` | security | Clone an API key |
| Core route in place | POST | `/_security/api_key/grant` | security | Grant an API key |
| Core route in place | POST | `/_security/cross_cluster/api_key` | security | Create a cross-cluster API key |
| Core route in place | PUT | `/_security/cross_cluster/api_key/{id}` | security | Update a cross-cluster API key |
| Core route in place | POST | `/_security/delegate_pki` | security | Delegate PKI authentication |
| Core route in place | GET | `/_security/enroll/kibana` | security | Enroll Kibana |
| Core route in place | GET | `/_security/enroll/node` | security | Enroll a node |
| Core route in place | DELETE | `/_security/oauth2/token` | security | Invalidate a token |
| Core route in place | POST | `/_security/oauth2/token` | security | Get a token |
| Core route in place | POST | `/_security/oidc/authenticate` | security | Authenticate OpenID Connect |
| Core route in place | POST | `/_security/oidc/logout` | security | Logout of OpenID Connect |
| Core route in place | POST | `/_security/oidc/prepare` | security | Prepare OpenID connect authentication |
| Core route in place | GET | `/_security/privilege` | security | Get application privileges |
| Core route in place | POST | `/_security/privilege` | security | Create or update application privileges |
| Core route in place | PUT | `/_security/privilege` | security | Create or update application privileges |
| Core route in place | GET | `/_security/privilege/_builtin` | security | Get builtin privileges |
| Core route in place | GET | `/_security/privilege/{application}` | security | Get application privileges |
| Core route in place | POST | `/_security/privilege/{application}/_clear_cache` | security | Clear the privileges cache |
| Core route in place | DELETE | `/_security/privilege/{application}/{name}` | security | Delete application privileges |
| Core route in place | GET | `/_security/privilege/{application}/{name}` | security | Get application privileges |
| Core route in place | POST | `/_security/profile/_activate` | security | Activate a user profile |
| Core route in place | GET | `/_security/profile/_has_privileges` | security | Check user profile privileges |
| Core route in place | POST | `/_security/profile/_has_privileges` | security | Check user profile privileges |
| Core route in place | GET | `/_security/profile/_suggest` | security | Suggest a user profile |
| Core route in place | POST | `/_security/profile/_suggest` | security | Suggest a user profile |
| Core route in place | GET | `/_security/profile/{uid}` | security | Get a user profile |
| Core route in place | POST | `/_security/profile/{uid}/_data` | security | Update user profile data |
| Core route in place | PUT | `/_security/profile/{uid}/_data` | security | Update user profile data |
| Core route in place | POST | `/_security/profile/{uid}/_disable` | security | Disable a user profile |
| Core route in place | PUT | `/_security/profile/{uid}/_disable` | security | Disable a user profile |
| Core route in place | POST | `/_security/profile/{uid}/_enable` | security | Enable a user profile |
| Core route in place | PUT | `/_security/profile/{uid}/_enable` | security | Enable a user profile |
| Core route in place | POST | `/_security/realm/{realms}/_clear_cache` | security | Clear the user cache |
| Core route in place | DELETE | `/_security/role` | security | Bulk delete roles |
| Core route in place | GET | `/_security/role` | security | Get roles |
| Core route in place | POST | `/_security/role` | security | Bulk create or update roles |
| Core route in place | GET | `/_security/role_mapping` | security | Get role mappings |
| Core route in place | DELETE | `/_security/role_mapping/{name}` | security | Delete role mappings |
| Core route in place | GET | `/_security/role_mapping/{name}` | security | Get role mappings |
| Core route in place | POST | `/_security/role_mapping/{name}` | security | Create or update role mappings |
| Core route in place | PUT | `/_security/role_mapping/{name}` | security | Create or update role mappings |
| Core route in place | DELETE | `/_security/role/{name}` | security | Delete roles |
| Core route in place | GET | `/_security/role/{name}` | security | Get roles |
| Core route in place | POST | `/_security/role/{name}` | security | Create or update roles |
| Core route in place | PUT | `/_security/role/{name}` | security | Create or update roles |
| Core route in place | POST | `/_security/role/{name}/_clear_cache` | security | Clear the roles cache |
| Core route in place | POST | `/_security/saml/authenticate` | security | Authenticate SAML |
| Core route in place | POST | `/_security/saml/complete_logout` | security | Logout of SAML completely |
| Core route in place | POST | `/_security/saml/invalidate` | security | Invalidate SAML |
| Core route in place | POST | `/_security/saml/logout` | security | Logout of SAML |
| Core route in place | GET | `/_security/saml/metadata/{realm_name}` | security | Create SAML service provider metadata |
| Core route in place | POST | `/_security/saml/prepare` | security | Prepare SAML authentication |
| Core route in place | GET | `/_security/service` | security | Get service accounts |
| Core route in place | GET | `/_security/service/{namespace}` | security | Get service accounts |
| Core route in place | DELETE | `/_security/service/{namespace}/{service}` | security | Delete user-managed service accounts |
| Core route in place | GET | `/_security/service/{namespace}/{service}` | security | Get service accounts |
| Core route in place | PUT | `/_security/service/{namespace}/{service}` | security | Create user-managed service accounts |
| Core route in place | GET | `/_security/service/{namespace}/{service}/credential` | security | Get service account credentials |
| Core route in place | POST | `/_security/service/{namespace}/{service}/credential/token` | security | Create a service account token |
| Core route in place | DELETE | `/_security/service/{namespace}/{service}/credential/token/{name}` | security | Delete service account tokens |
| Core route in place | POST | `/_security/service/{namespace}/{service}/credential/token/{name}` | security | Create a service account token |
| Core route in place | PUT | `/_security/service/{namespace}/{service}/credential/token/{name}` | security | Create a service account token |
| Core route in place | POST | `/_security/service/{namespace}/{service}/credential/token/{name}/_clear_cache` | security | Clear service account token caches |
| Core route in place | GET | `/_security/settings` | security | Get security index settings |
| Core route in place | PUT | `/_security/settings` | security | Update security index settings |
| Core route in place | GET | `/_security/stats` | security | Get security stats |
| Core route in place | GET | `/_security/user` | security | Get users |
| Core route in place | GET | `/_security/user/_has_privileges` | security | Check user privileges |
| Core route in place | POST | `/_security/user/_has_privileges` | security | Check user privileges |
| Core route in place | POST | `/_security/user/_password` | security | Change passwords |
| Core route in place | PUT | `/_security/user/_password` | security | Change passwords |
| Core route in place | GET | `/_security/user/_privileges` | security | Get user privileges |
| Core route in place | GET | `/_security/user/{user}/_has_privileges` | security | Check user privileges |
| Core route in place | POST | `/_security/user/{user}/_has_privileges` | security | Check user privileges |
| Core route in place | DELETE | `/_security/user/{username}` | security | Delete users |
| Core route in place | GET | `/_security/user/{username}` | security | Get users |
| Core route in place | POST | `/_security/user/{username}` | security | Create or update users |
| Core route in place | PUT | `/_security/user/{username}` | security | Create or update users |
| Core route in place | POST | `/_security/user/{username}/_disable` | security | Disable users |
| Core route in place | PUT | `/_security/user/{username}/_disable` | security | Disable users |
| Core route in place | POST | `/_security/user/{username}/_enable` | security | Enable users |
| Core route in place | PUT | `/_security/user/{username}/_enable` | security | Enable users |
| Core route in place | POST | `/_security/user/{username}/_password` | security | Change passwords |
| Core route in place | PUT | `/_security/user/{username}/_password` | security | Change passwords |
| Core route in place | GET | `/_ssl/certificates` | security | Get SSL certificates |
| Core route in place | POST | `/_slm/_execute_retention` | slm | Run a retention policy |
| Core route in place | GET | `/_slm/policy` | slm | Get policy information |
| Core route in place | DELETE | `/_slm/policy/{policy_id}` | slm | Delete a policy |
| Core route in place | GET | `/_slm/policy/{policy_id}` | slm | Get policy information |
| Core route in place | PUT | `/_slm/policy/{policy_id}` | slm | Create or update a policy |
| Core route in place | PUT | `/_slm/policy/{policy_id}/_execute` | slm | Run a policy |
| Core route in place | POST | `/_slm/start` | slm | Start snapshot lifecycle management |
| Core route in place | GET | `/_slm/stats` | slm | Get snapshot lifecycle management statistics |
| Core route in place | GET | `/_slm/status` | slm | Get the snapshot lifecycle management status |
| Core route in place | POST | `/_slm/stop` | slm | Stop snapshot lifecycle management |
| Core route in place | GET | `/_snapshot` | snapshot | Get snapshot repository information |
| Core route in place | GET | `/_snapshot/_status` | snapshot | Get the snapshot status |
| Core route in place | DELETE | `/_snapshot/{repository}` | snapshot | Delete snapshot repositories |
| Core route in place | GET | `/_snapshot/{repository}` | snapshot | Get snapshot repository information |
| Core route in place | POST | `/_snapshot/{repository}` | snapshot | Create or update a snapshot repository |
| Core route in place | PUT | `/_snapshot/{repository}` | snapshot | Create or update a snapshot repository |
| Core route in place | POST | `/_snapshot/{repository}/_analyze` | snapshot | Analyze a snapshot repository |
| Core route in place | POST | `/_snapshot/{repository}/_cleanup` | snapshot | Clean up the snapshot repository |
| Core route in place | GET | `/_snapshot/{repository}/_status` | snapshot | Get the snapshot status |
| Core route in place | POST | `/_snapshot/{repository}/_verify` | snapshot | Verify a snapshot repository |
| Core route in place | POST | `/_snapshot/{repository}/_verify_integrity` | snapshot | Verify the repository integrity |
| Core route in place | DELETE | `/_snapshot/{repository}/{snapshot}` | snapshot | Delete snapshots |
| Core route in place | GET | `/_snapshot/{repository}/{snapshot}` | snapshot | Get snapshot information |
| Core route in place | POST | `/_snapshot/{repository}/{snapshot}` | snapshot | Create a snapshot |
| Core route in place | PUT | `/_snapshot/{repository}/{snapshot}` | snapshot | Create a snapshot |
| Core route in place | PUT | `/_snapshot/{repository}/{snapshot}/_clone/{target_snapshot}` | snapshot | Clone a snapshot |
| Core route in place | POST | `/_snapshot/{repository}/{snapshot}/_restore` | snapshot | Restore a snapshot |
| Core route in place | GET | `/_snapshot/{repository}/{snapshot}/_status` | snapshot | Get the snapshot status |
| Core route in place | GET | `/_sql` | sql | Get SQL search results |
| Core route in place | POST | `/_sql` | sql | Get SQL search results |
| Core route in place | GET | `/_sql/async/{id}` | sql | Get async SQL search results |
| Core route in place | DELETE | `/_sql/async/delete/{id}` | sql | Delete an async SQL search |
| Core route in place | GET | `/_sql/async/status/{id}` | sql | Get the async SQL search status |
| Core route in place | POST | `/_sql/close` | sql | Clear an SQL search cursor |
| Core route in place | GET | `/_sql/translate` | sql | Translate SQL into Elasticsearch queries |
| Core route in place | POST | `/_sql/translate` | sql | Translate SQL into Elasticsearch queries |
| Core route in place | POST | `/_streams/{name}/_disable` | streams | Disable a named stream |
| Core route in place | POST | `/_streams/{name}/_enable` | streams | Enable a named stream |
| Core route in place | GET | `/_streams/status` | streams | Get the status of streams |
| Core route in place | GET | `/_synonyms` | synonyms | Get all synonym sets |
| Core route in place | DELETE | `/_synonyms/{id}` | synonyms | Delete a synonym set |
| Core route in place | GET | `/_synonyms/{id}` | synonyms | Get a synonym set |
| Core route in place | PUT | `/_synonyms/{id}` | synonyms | Create or update a synonym set |
| Core route in place | DELETE | `/_synonyms/{set_id}/{rule_id}` | synonyms | Delete a synonym rule |
| Core route in place | GET | `/_synonyms/{set_id}/{rule_id}` | synonyms | Get a synonym rule |
| Core route in place | PUT | `/_synonyms/{set_id}/{rule_id}` | synonyms | Create or update a synonym rule |
| Core route in place | GET | `/_tasks` | tasks | Get all tasks |
| Core route in place | POST | `/_tasks/_cancel` | tasks | Cancel a task |
| Core route in place | GET | `/_tasks/{task_id}` | tasks | Get task information |
| Core route in place | POST | `/_tasks/{task_id}/_cancel` | tasks | Cancel a task |
| Core route in place | GET | `/_text_structure/find_field_structure` | text_structure | Find the structure of a text field |
| Core route in place | GET | `/_text_structure/find_message_structure` | text_structure | Find the structure of text messages |
| Core route in place | POST | `/_text_structure/find_message_structure` | text_structure | Find the structure of text messages |
| Core route in place | POST | `/_text_structure/find_structure` | text_structure | Find the structure of a text file |
| Core route in place | GET | `/_text_structure/test_grok_pattern` | text_structure | Test a Grok pattern |
| Core route in place | POST | `/_text_structure/test_grok_pattern` | text_structure | Test a Grok pattern |
| Core route in place | GET | `/_transform` | transform | Get transforms |
| Core route in place | GET | `/_transform/_node_stats` | transform | Get node stats |
| Core route in place | GET | `/_transform/_preview` | transform | Preview a transform |
| Core route in place | POST | `/_transform/_preview` | transform | Preview a transform |
| Core route in place | POST | `/_transform/_upgrade` | transform | Upgrade all transforms |
| Core route in place | DELETE | `/_transform/{transform_id}` | transform | Delete a transform |
| Core route in place | GET | `/_transform/{transform_id}` | transform | Get transforms |
| Core route in place | PUT | `/_transform/{transform_id}` | transform | Create a transform |
| Core route in place | GET | `/_transform/{transform_id}/_preview` | transform | Preview a transform |
| Core route in place | POST | `/_transform/{transform_id}/_preview` | transform | Preview a transform |
| Core route in place | POST | `/_transform/{transform_id}/_reset` | transform | Reset a transform |
| Core route in place | POST | `/_transform/{transform_id}/_schedule_now` | transform | Schedule a transform to start now |
| Core route in place | POST | `/_transform/{transform_id}/_start` | transform | Start a transform |
| Core route in place | GET | `/_transform/{transform_id}/_stats` | transform | Get transform stats |
| Core route in place | POST | `/_transform/{transform_id}/_stop` | transform | Stop transforms |
| Core route in place | POST | `/_transform/{transform_id}/_update` | transform | Update a transform |
| Core route in place | POST | `/_transform/set_upgrade_mode` | transform | Set upgrade_mode for transform indices |
| Core route in place | GET | `/_watcher/_query/watches` | watcher | Query watches |
| Core route in place | POST | `/_watcher/_query/watches` | watcher | Query watches |
| Core route in place | POST | `/_watcher/_start` | watcher | Start the watch service |
| Core route in place | POST | `/_watcher/_stop` | watcher | Stop the watch service |
| Core route in place | GET | `/_watcher/settings` | watcher | Get Watcher index settings |
| Core route in place | PUT | `/_watcher/settings` | watcher | Update Watcher index settings |
| Core route in place | GET | `/_watcher/stats` | watcher | Get Watcher statistics |
| Core route in place | GET | `/_watcher/stats/{metric}` | watcher | Get Watcher statistics |
| Core route in place | POST | `/_watcher/watch/_execute` | watcher | Run a watch |
| Core route in place | PUT | `/_watcher/watch/_execute` | watcher | Run a watch |
| Core route in place | DELETE | `/_watcher/watch/{id}` | watcher | Delete a watch |
| Core route in place | GET | `/_watcher/watch/{id}` | watcher | Get a watch |
| Core route in place | POST | `/_watcher/watch/{id}` | watcher | Create or update a watch |
| Core route in place | PUT | `/_watcher/watch/{id}` | watcher | Create or update a watch |
| Core route in place | POST | `/_watcher/watch/{id}/_execute` | watcher | Run a watch |
| Core route in place | PUT | `/_watcher/watch/{id}/_execute` | watcher | Run a watch |
| Core route in place | POST | `/_watcher/watch/{watch_id}/_ack` | watcher | Acknowledge a watch |
| Core route in place | PUT | `/_watcher/watch/{watch_id}/_ack` | watcher | Acknowledge a watch |
| Core route in place | POST | `/_watcher/watch/{watch_id}/_ack/{action_id}` | watcher | Acknowledge a watch |
| Core route in place | PUT | `/_watcher/watch/{watch_id}/_ack/{action_id}` | watcher | Acknowledge a watch |
| Core route in place | POST | `/_watcher/watch/{watch_id}/_activate` | watcher | Activate a watch |
| Core route in place | PUT | `/_watcher/watch/{watch_id}/_activate` | watcher | Activate a watch |
| Core route in place | POST | `/_watcher/watch/{watch_id}/_deactivate` | watcher | Deactivate a watch |
| Core route in place | PUT | `/_watcher/watch/{watch_id}/_deactivate` | watcher | Deactivate a watch |
| Core route in place | GET | `/_xpack` | xpack | Get information |
| Core route in place | GET | `/_xpack/usage` | xpack | Get usage information |

Regenerate with `node scripts/generate-api-inventory.mjs <elasticsearch-openapi.json>`. The official specification is available from the `9.6` branch of [elasticsearch-specification](https://github.com/elastic/elasticsearch-specification).
