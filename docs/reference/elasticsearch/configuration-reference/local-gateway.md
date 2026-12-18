---
mapped_pages:
  - https://www.elastic.co/guide/en/elasticsearch/reference/current/modules-gateway.html
applies_to:
  deployment:
    self:
---

# Local gateway [modules-gateway]

The local gateway stores the cluster state and shard data across full cluster restarts.

The following *static* settings, which must be set on every [master-eligible node](docs-content://deploy-manage/distributed-architecture/clusters-nodes-shards/node-roles.md#master-node-role), control how long a freshly elected master should wait before it tries to recover the [cluster state](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-cluster-state) and the cluster’s data.

::::{note}
These settings only take effect during a [full cluster restart](docs-content://deploy-manage/maintenance/start-stop-services/full-cluster-restart-rolling-restart-procedures.md#restart-cluster-full).
::::


`gateway.expected_data_nodes`
:   ([Static](docs-content://deploy-manage/stack-settings.md#static-cluster-setting)) Number of data nodes expected in the cluster. Recovery of local shards begins when the expected number of data nodes join the cluster. Defaults to `0`.

`gateway.recover_after_time`
:   ([Static](docs-content://deploy-manage/stack-settings.md#static-cluster-setting)) If the expected number of nodes is not achieved, the recovery process waits for the configured amount of time before trying to recover. Defaults to `5m`.

    Once the `recover_after_time` duration has timed out, recovery will start as long as the following condition is met:


`gateway.recover_after_data_nodes`
:   ([Static](docs-content://deploy-manage/stack-settings.md#static-cluster-setting)) Recover as long as this many data nodes have joined the cluster.

These settings can be configured in `elasticsearch.yml` as follows:

```yaml
gateway.expected_data_nodes: 3
gateway.recover_after_time: 600s
gateway.recover_after_data_nodes: 3
```

## Dangling indices [dangling-indices-settings]

$$$dangling-indices$$$
An index is *dangling* if its data is present on a node's disk but its metadata is absent from the current [cluster state]({{es-apis}}operation/operation-cluster-state). For example, this can happen if you delete more than [`cluster.indices.tombstones.size`](/reference/elasticsearch/configuration-reference/miscellaneous-cluster-settings.md#cluster-max-tombstones) indices while a node is offline. To make this detectable, each data node optionally writes a copy of the metadata of every index of which it holds a shard, alongside the shard data, which the Dangling indices API can later use to [list]({{es-apis}}operation/operation-dangling-indices-list-dangling-indices), [import]({{es-apis}}operation/operation-dangling-indices-import-dangling-index) or [delete]({{es-apis}}operation/operation-dangling-indices-delete-dangling-index) the index.

::::{warning}
Do not rely on dangling indices as a backup or recovery mechanism. This metadata is not needed in normal operation: the authoritative copy of the cluster's metadata is held by a majority of the [master-eligible nodes](docs-content://deploy-manage/distributed-architecture/clusters-nodes-shards/node-roles.md#master-node-role), and your data is protected by [snapshots](docs-content://deploy-manage/tools/snapshot-and-restore.md).

A data node's copy of the index metadata may be stale, and the node has no information about [which shard copies are in-sync](docs-content://deploy-manage/distributed-architecture/reading-and-writing-documents.md). Importing a dangling index can therefore silently select a stale shard copy as the primary, or import shards that are incompatible with the imported mappings, losing an arbitrary amount of data without any error or warning. Restore from a snapshot instead wherever possible.
::::

`gateway.write_dangling_indices_info`
:   ([Static](docs-content://deploy-manage/stack-settings.md#static-cluster-setting)) Controls whether this node writes the index metadata copies that allow its indices to be detected as dangling. Defaults to `true`. The information written is never needed as long as you have snapshots and a majority of your master-eligible nodes, and cannot be used without risking arbitrary silent data loss, so you may set this setting to `false` to suppress the unnecessary writes.

