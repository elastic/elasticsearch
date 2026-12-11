---
mapped_pages:
  - https://www.elastic.co/guide/en/elasticsearch/reference/current/modules-node.html
  - https://www.elastic.co/guide/en/elasticsearch/plugins/current/mandatory-plugins.html
applies_to:
  deployment:
    self:
---

# Node settings [modules-node]

Any time that you start an instance of {{es}}, you are starting a *node*. A collection of connected nodes is called a [cluster](/reference/elasticsearch/configuration-reference/cluster-level-shard-allocation-routing-settings.md). If you are running a single node of {{es}}, then you have a cluster of one node.

Every node in the cluster can handle [HTTP and transport](/reference/elasticsearch/configuration-reference/networking-settings.md) traffic by default. The transport layer is used exclusively for communication between nodes; the HTTP layer is used by REST clients.

$$$modules-node-description$$$
All nodes know about all the other nodes in the cluster and can forward client requests to the appropriate node.

::::{tip}
The performance of an {{es}} node is often limited by the performance of the underlying storage. Review our recommendations for optimizing your storage for [indexing](docs-content://deploy-manage/production-guidance/optimize-performance/indexing-speed.md#indexing-use-faster-hardware) and [search](docs-content://deploy-manage/production-guidance/optimize-performance/search-speed.md#search-use-faster-hardware).
::::


## Node name setting [node-name-settings]

{{es}} uses `node.name` as a human-readable identifier for a particular instance of {{es}}. This name is included in the response of many APIs. The node name defaults to the hostname of the machine when {{es}} starts, but can be configured explicitly in `elasticsearch.yml`:

```yaml
node.name: prod-data-2
```


## Node role settings [node-roles]

You define a node’s roles by setting `node.roles` in `elasticsearch.yml`. If you set `node.roles`, the node is only assigned the roles you specify. If you don’t set `node.roles`, the node is assigned the following roles:

* $$$master-node$$$`master`
* $$$data-node$$$`data`
* `data_content`
* `data_hot`
* `data_warm`
* `data_cold`
* `data_frozen`
* `ingest`
* $$$ml-node$$$`ml`
* `remote_cluster_client`
* $$$transform-node$$$`transform`

The following additional roles are available:

* `voting_only`

$$$coordinating-only-node$$$If you set `node.roles` to an empty array (`node.roles: [ ]`), then the node is considered to be a [coordinating only node](docs-content://deploy-manage/distributed-architecture/clusters-nodes-shards/node-roles.md#coordinating-only-node-role).

::::{important}
If you set `node.roles`, ensure you specify every node role your cluster needs. Every cluster requires the following node roles:

* `master`
* `data_content` and `data_hot` OR `data`


Some {{stack}} features also require specific node roles:

* {{ccs-cap}} and {{ccr}} require the `remote_cluster_client` role.
* {{stack-monitor-app}} and ingest pipelines require the `ingest` role.
* {{fleet}}, the {{security-app}}, and {{transforms}} require the `transform` role. The `remote_cluster_client` role is also required to use {{ccs}} with these features.
* {{ml-cap}} features, such as {{anomaly-detect}}, require the `ml` role.

::::


As the cluster grows and in particular if you have large {{ml}} jobs or {{ctransforms}}, consider separating dedicated master-eligible nodes from dedicated data nodes, {{ml}} nodes, and {{transform}} nodes.

To learn more about the available node roles, see [Node roles](docs-content://deploy-manage/distributed-architecture/clusters-nodes-shards/node-roles.md).

### Data directory location (`path.data`) [data-path]

Nodes with the `master` role store cluster metadata in a data directory, and nodes with any `data` role also store the shards they hold there. You set this directory with `path.data`. It defaults to `$ES_HOME/data`, so in production set it to a location outside `$ES_HOME`. For supported values on each operating system, how to protect the contents of the data directory, and the filesystem requirements for nodes that use a shared cache, refer to [Path settings](/reference/elasticsearch/configuration-reference/path.md).


## Custom node attributes [custom-node-attributes]

If needed, you can add custom attributes to a node. These attributes can be used to [filter which nodes a shard can be allocated to](/reference/elasticsearch/configuration-reference/cluster-level-shard-allocation-routing-settings.md#cluster-routing-settings), or to group nodes together for [shard allocation awareness](docs-content://deploy-manage/distributed-architecture/shard-allocation-relocation-recovery/shard-allocation-awareness.md).

::::{tip}
You can also set a node attribute using the `-E` command line argument when you start a node:

```sh
./bin/elasticsearch -Enode.attr.rack_id=rack_one
```

::::


`node.attr.<attribute-name>`
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) A custom attribute that you can assign to a node. For example, you might assign a `rack_id` attribute to each node to ensure that primary and replica shards are not allocated on the same rack. You can specify multiple attributes as a comma-separated list.


## GPU vector indexing settings [gpu-vector-indexing-settings]
```{applies_to}
stack: preview 9.3, ga 9.4
```

`vectors.indexing.use_gpu`
:   ([Static](docs-content://deploy-manage/stack-settings.md#static-cluster-setting))
    Controls whether to use GPU for dense vector indexing across the node. Accepts `auto`, `true` or `false`.

    * `auto` (default) - Automatically decide based on GPU availability and required library presence.
    * `true` - GPU must be used for vector indexing. If GPU or required libraries are unavailable, the node will fail to start.
    * `false` - GPU will not be used for vector indexing.

    GPU indexing is supported for the following index types. Only the `float` element type is supported.

    * `hnsw`
    * `int8_hnsw`
    * {applies_to}`stack: ga 9.7+` `bbq_hnsw`

    Requires an [Enterprise subscription](https://www.elastic.co/subscriptions).


## Mandatory plugin settings [mandatory-plugins]

`plugin.mandatory`
:   ([Static](docs-content://deploy-manage/stack-settings.md#static-cluster-setting)) A comma-separated list of plugins that must be installed for the node to start. If any plugin in the list is missing, the node fails to start rather than joining the cluster without functionality you depend on. Use this for plugins your cluster cannot operate correctly without.

    ```yaml
    plugin.mandatory: analysis-icu,lang-js
    ```

    To install the plugins themselves, refer to the [plugin installation instructions for your deployment type](docs-content://deploy-manage/plugins-and-custom-configuration-files.md#plugins-by-deployment-type).


## Other node settings [other-node-settings]

More node settings can be found in [*Configuring {{es}}*](docs-content://deploy-manage/deploy/self-managed/configure-elasticsearch.md) and [Important {{es}} configuration](docs-content://deploy-manage/deploy/self-managed/important-settings-configuration.md), including:

* [`cluster.name`](/reference/elasticsearch/configuration-reference/miscellaneous-cluster-settings.md#cluster-name)
* [`node.name`](docs-content://deploy-manage/deploy/self-managed/important-settings-configuration.md#node-name)
* [network settings](/reference/elasticsearch/configuration-reference/networking-settings.md)


