# Dangling index recovery

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

The dangling indices API finds shard data that is present on live nodes while its index is absent from current cluster metadata. The response includes the original index name, UUID, creation time, and the nodes holding the retained data.

List dangling indices:

~~~http
GET /_dangling
~~~

Import an index by UUID:

~~~http
POST /_dangling/zmM4e0JtBkeUjiHD-MihPQ?accept_data_loss=true
~~~

Import restores the original name, settings, mappings, aliases, and stored shard data. The required `accept_data_loss=true` parameter confirms that the recovered copy becomes the cluster's chosen state.

Delete retained shard data:

~~~http
DELETE /_dangling/zmM4e0JtBkeUjiHD-MihPQ?accept_data_loss=true
~~~

List and delete operations cover the live nodes that hold the data. Import uses the node with a retained copy and commits the recovered index metadata through the cluster.

These APIs require the `manage` cluster privilege when security is enabled.
