---
navigation_title: "Machine learning settings"
mapped_pages:
  - https://www.elastic.co/guide/en/elasticsearch/reference/current/ml-settings.html
applies_to:
  deployment:
    ess:
    self:
---

# Machine learning settings in Elasticsearch [ml-settings]


$$$ml-settings-description$$$
You do not need to configure any settings to use {{ml}}. It is enabled by default.

::::{important}
{{ml-cap}} uses SSE4.2 instructions on x86_64 machines, so it works only on x86_64 machines whose CPUs [support](https://en.wikipedia.org/wiki/SSE4#Supporting_CPUs) SSE4.2. (This limitation does not apply to aarch64 machines.) If you run {{es}} on older x86_64 hardware, you must disable {{ml}} (by setting `xpack.ml.enabled` to `false`). In this situation you should not attempt to use {{ml}} functionality in your cluster at all.
::::


::::{tip}
To control memory usage used by {{ml}} jobs, you can use the [machine learning circuit breaker settings](/reference/elasticsearch/configuration-reference/circuit-breaker-settings.md#circuit-breakers-page-model-inference).
::::



## General machine learning settings [general-ml-settings]

`node.roles: [ ml ]`
:   ([Static](docs-content://deploy-manage/stack-settings.md#static-cluster-setting)) Set `node.roles` to contain `ml` to identify the node as a *{{ml}} node*. If you want to run {{ml}} jobs, there must be at least one {{ml}} node in your cluster.

    If you set `node.roles`, you must explicitly specify all the required roles for the node. To learn more, refer to [Node settings](/reference/elasticsearch/configuration-reference/node-settings.md).

    ::::{important}
    * On dedicated coordinating nodes or dedicated master nodes, do not set the `ml` role.
    * It is strongly recommended that dedicated {{ml}} nodes also have the `remote_cluster_client` role; otherwise, {{ccs}} fails when used in {{ml}} jobs or {{dfeeds}}. See [Remote-eligible node](docs-content://deploy-manage/distributed-architecture/clusters-nodes-shards/node-roles.md#remote-node).

    ::::


`xpack.ml.enabled`
:   ([Static](docs-content://deploy-manage/stack-settings.md#static-cluster-setting)) The default value (`true`) enables {{ml}} APIs on the node.

    ::::{important}
    If you want to use {{ml-features}} in your cluster, it is recommended that you use the default value for this setting on all nodes.
    ::::


    If set to `false`, the {{ml}} APIs are disabled on the node. For example, the node cannot open jobs, start {{dfeeds}}, receive transport (internal) communication requests, or requests from clients (including {{kib}}) related to {{ml}} APIs. If `xpack.ml.enabled` is not set uniformly across all nodes in your cluster then you are likely to experience problems with {{ml}} functionality not fully working.

    You must not use any {{ml}} functionality from ingest pipelines if `xpack.ml.enabled` is `false` on any node. Before setting `xpack.ml.enabled` to `false` on a node, consider whether you really meant to just exclude `ml` from the `node.roles`. Excluding `ml` from the [`node.roles`](/reference/elasticsearch/configuration-reference/node-settings.md#node-roles) will stop the node from running {{ml}} jobs and NLP models, but it will still be aware that {{ml}} functionality exists. Setting `xpack.ml.enabled` to `false` should be reserved for situations where you cannot use {{ml}} functionality at all in your cluster due to hardware limitations as described [above](#ml-settings-description).


`xpack.ml.inference_model.cache_size`
:   ([Static](docs-content://deploy-manage/stack-settings.md#static-cluster-setting)) The maximum inference cache size allowed. The inference cache exists in the JVM heap on each ingest node. The cache affords faster processing times for the `inference` processor. The value can be a static byte sized value (such as `2gb`) or a percentage of total allocated heap. Defaults to `40%`. See also [{{ml-cap}} circuit breaker](/reference/elasticsearch/configuration-reference/circuit-breaker-settings.md#circuit-breakers-page-model-inference).

$$$xpack-interference-model-ttl$$$

`xpack.ml.inference_model.time_to_live` ![logo cloud](https://doc-icons.s3.us-east-2.amazonaws.com/logo_cloud.svg "Supported on Elastic Cloud Hosted")
:   ([Static](docs-content://deploy-manage/stack-settings.md#static-cluster-setting)) The time to live (TTL) for trained models in the inference model cache. The TTL is calculated from last access. Users of the cache (such as the inference processor or inference aggregator) cache a model on its first use and reset the TTL on every use. If a cached model is not accessed for the duration of the TTL, it is flagged for eviction from the cache. If a document is processed later, the model is again loaded into the cache. To update this setting in {{ess}}, see [Add {{es}} user settings](/reference/elasticsearch/configuration-reference/index.md). Defaults to `5m`.

`xpack.ml.max_inference_processors`
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) The total number of `inference` type processors allowed across all ingest pipelines. Once the limit is reached, adding an `inference` processor to a pipeline is disallowed. Defaults to `50`.

`xpack.ml.max_machine_memory_percent`
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) The maximum percentage of the machine’s memory that {{ml}} may use for running analytics processes. These processes are separate to the {{es}} JVM. The limit is based on the total memory of the machine, not current free memory. Jobs are not allocated to a node if doing so would cause the estimated memory use of {{ml}} jobs to exceed the limit. When the {{operator-feature}} is enabled, this setting can be updated only by operator users. The minimum value is `5`; the maximum value is `200`. Defaults to `30`.

    ::::{tip}
    Do not configure this setting to a value higher than the amount of memory left over after running the {{es}} JVM unless you have enough swap space to accommodate it and have determined this is an appropriate configuration for a specialist use case. The maximum setting value is for the special case where it has been determined that using swap space for {{ml}} jobs is acceptable. The general best practice is to not use swap on {{es}} nodes.
    ::::


`xpack.ml.max_model_memory_limit`
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) The maximum `model_memory_limit` property value that can be set for any {{ml}} jobs in this cluster. If you try to create a job with a `model_memory_limit` property value that is greater than this setting value, an error occurs. Existing jobs are not affected when you update this setting. If this setting is `0` or unset, there is no maximum `model_memory_limit` value. If there are no nodes that meet the memory requirements for a job, this lack of a maximum memory limit means it’s possible to create jobs that cannot be assigned to any available nodes. For more information about the `model_memory_limit` property, see [Create {{anomaly-jobs}}](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-ml-put-job) or [Create {{dfanalytics-jobs}}](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-ml-put-data-frame-analytics). Defaults to `0` if `xpack.ml.use_auto_machine_memory_percent` is `false`. If `xpack.ml.use_auto_machine_memory_percent` is `true` and `xpack.ml.max_model_memory_limit` is not explicitly set then it will default to the largest `model_memory_limit` that could be assigned in the cluster.

$$$xpack.ml.max_open_jobs$$$

`xpack.ml.max_open_jobs`
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) The maximum number of jobs that can run simultaneously on a node. In this context, jobs include both {{anomaly-jobs}} and {{dfanalytics-jobs}}. The maximum number of jobs is also constrained by memory usage. Thus if the estimated memory usage of the jobs would be higher than allowed, fewer jobs will run on a node. Prior to version 7.1, this setting was a per-node non-dynamic setting. It became a cluster-wide dynamic setting in version 7.1. As a result, changes to its value after node startup are used only after every node in the cluster is running version 7.1 or higher. The minimum value is `1`; the maximum value is `512`. Defaults to `512`.

    ::::{note}
    This is a cluster-wide setting. If it is configured with different values across nodes, Elasticsearch resolves the inconsistency by applying the lowest configured value across the cluster as the effective cluster-wide limit.
    ::::

`xpack.ml.nightly_maintenance_requests_per_second`
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) The rate at which the nightly maintenance task deletes expired model snapshots and results. The setting is a proxy to the [`requests_per_second`](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-delete-by-query) parameter used in the delete by query requests and controls throttling. When the {{operator-feature}} is enabled, this setting can be updated only by operator users. Valid values must be greater than `0.0` or equal to `-1.0`, where `-1.0` means a default value is used. Defaults to `-1.0`

`xpack.ml.results_index_rollover_max_size`
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) The maximum size the anomaly detection results indices can reach before being rolled over by the nightly maintenance task. When the {{operator-feature}} is enabled, this setting can be updated only by operator users. Valid values must be greater than or equal to `-1B`. A value of `-1B` means the indices will never be rolled over. A value of `0B` means the indices will always be rolled over, regardless of size. Defaults to `50GB`.

`xpack.ml.anomalies.heal_reindexed_v7.enabled` {applies_to}`stack: ga 9.3`
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) Controls whether {{es}} automatically fixes {{anomaly-detect}} result aliases that point to indices matching `.reindexed-*-ml-anomalies-*` with incorrect mappings after an upgrade. For details, refer to [#147686](https://github.com/elastic/elasticsearch/issues/147686). Set to `false` to turn off. Defaults to `true`.

`xpack.ml.idle_job_auto_close_timeout` {applies_to}`stack: ga 9.5`
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) The duration after which an open anomaly detection job whose configured datafeed is stopped is automatically closed by the nightly maintenance task. The timer is based on the job's most recent `latest_record_timestamp`. Jobs that have never received data and jobs without a configured datafeed are not affected. When the {{operator-feature}} is enabled, this setting can be updated only by operator users. Set to `-1` to disable automatic closing of idle jobs. Defaults to `48h`.

`xpack.ml.node_concurrent_job_allocations`
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) The maximum number of jobs that can concurrently be in the `opening` state on each node. Typically, jobs spend a small amount of time in this state before they move to `open` state. Jobs that must restore large models when they are opening spend more time in the `opening` state. When the {{operator-feature}} is enabled, this setting can be updated only by operator users. Defaults to `2`.


## Advanced machine learning settings [advanced-ml-settings]

These settings are for advanced use cases; the default values are generally sufficient:

`xpack.ml.enable_config_migration`
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) Reserved. When the {{operator-feature}} is enabled, this setting can be updated only by operator users.

`xpack.ml.max_anomaly_records`
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) The maximum number of records that are output per bucket. Defaults to `500`.

`xpack.ml.max_lazy_ml_nodes`
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) The number of lazily spun up {{ml}} nodes. Useful in situations where {{ml}} nodes are not desired until the first {{ml}} job opens. If the current number of {{ml}} nodes is greater than or equal to this setting, it is assumed that there are no more lazy nodes available as the desired number of nodes have already been provisioned. If a job is opened and this setting has a value greater than zero and there are no nodes that can accept the job, the job stays in the `OPENING` state until a new {{ml}} node is added to the cluster and the job is assigned to run on that node. When the {{operator-feature}} is enabled, this setting can be updated only by operator users. Defaults to `0`.

    ::::{important}
    This setting assumes some external process is capable of adding {{ml}} nodes to the cluster. This setting is only useful when used in conjunction with such an external process.
    ::::


`xpack.ml.max_ml_node_size`
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) The maximum node size for {{ml}} nodes in a deployment that supports automatic cluster scaling. If you set it to the maximum possible size of future {{ml}} nodes, when a {{ml}} job is assigned to a lazy node it can check (and fail quickly) when scaling cannot support the size of the job. When the {{operator-feature}} is enabled, this setting can be updated only by operator users. Defaults to `0b`, which means it will be assumed that automatic cluster scaling can add arbitrarily large nodes to the cluster.

`xpack.ml.use_auto_vacating_jobs_limit` {applies_to}`stack: ga 9.7`
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) Controls whether a node that is marked for shutdown moves its {{anomaly-jobs}} to other nodes in batches or all at once. Defaults to `false`, which moves all jobs at once.

    When `true`, the number of jobs that can be moving between nodes at the same time is limited to the number of {{ml}} nodes that are not marked for shutdown, multiplied by `xpack.ml.node_concurrent_job_allocations`. The limit is at least 1. A job takes up one slot of the limit from when its node starts to vacate it until it opens on another node, fails, or closes. If a job is still not open after 5 minutes, it releases its slot so that the node can vacate another job. To move jobs faster, increase `xpack.ml.node_concurrent_job_allocations`. In this mode, a node is reported as safe to shut down after 10 minutes without any job leaving the nodes that are marked for shutdown, instead of 10 minutes after the node was marked.

    Batching reduces the load on the master node. When a node with many jobs moves all of them at once, the master plans the assignment of the whole backlog on every cluster state update. Some jobs can then take several minutes to open on another node. Consider setting this setting to `true` if your nodes have many jobs. Batching can take longer overall, so it might not suit a shutdown with a fixed deadline.

    When `false`, or when no {{ml}} node is available to receive the jobs, each node that is marked for shutdown moves all of its jobs at once.

    The number of jobs moving at the same time can briefly exceed the limit when you mark several nodes for shutdown in separate requests. The limit counts slots on the receiving nodes, not free capacity. If those nodes are close to their memory limit or to `xpack.ml.max_open_jobs`, some jobs can wait longer to open.

$$$xpack.ml.trained_models.graph_validation_enabled$$$

`xpack.ml.trained_models.graph_validation_enabled` {applies_to}`stack: ga 9.4`
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) Controls whether TorchScript graph validation runs when the `pytorch_inference` native process starts for trained model deployments. When `true` (the default), the process checks the model graph against an allowed operation list before running inference. When `false`, that validation is skipped. Use `false` only as an operational escape hatch—for example, if a supported model fails validation unexpectedly. When the {{operator-feature}} is enabled, this setting can be updated only by operator users.

    ::::{warning}
    Skipping graph validation reduces assurance that a deployed model only performs expected operations. Only disable validation when you understand the trade-offs.
    ::::

$$$xpack.ml.trained_models.sandbox_enabled$$$

`xpack.ml.trained_models.sandbox_enabled` {applies_to}`stack: ga 9.6`
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) This setting controls whether the `pytorch_inference` native process for trained model deployments runs inside the security sandbox. When set to `true`, the process runs inside the sandbox, which enforces system call and file system isolation before the model runs. When set to `false` (the default), the sandbox is bypassed, and the process uses the in-process system call filter instead. This setting and sandboxing apply only to Linux; on other platforms, the setting has no effect. Sandbox isolation requires that the host permit unprivileged user namespaces or that the kernel support Landlock (Linux kernel version 5.13 or newer). Updating this setting only affects trained model deployments started after the change. Already-running `pytorch_inference` processes keep the sandbox configuration with which they were launched. When the operator feature is enabled, only operator users can update this setting.

    ::::{warning}
    For maximum compatibility, sandboxing is disabled by default, so `pytorch_inference` runs with reduced process and file system isolation for untrusted models, unless you opt in.
    ::::

$$$xpack.ml.model_repository$$$

`xpack.ml.model_repository`
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) The location of the {{ml}} model repository where the model artifact files are available in case of a model installation in a restricted or closed network. `xpack.ml.model_repository` can be a string of a file location or an HTTP/HTTPS server. Example values are:

    ```
    xpack.ml.model_repository: file://${path.home}/config/models/
    ```

    or

    ```
    xpack.ml.model_repository: <MY_CUSTOM_BACKEND_URL>
    ```

    If `xpack.ml.model_repository` is a file location, it must point to a subdirectory of the `config` directory of {{es}}.


`xpack.ml.persist_results_max_retries`
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) The maximum number of times to retry bulk indexing requests that fail while processing {{ml}} results. If the limit is reached, the {{ml}} job stops processing data and its status is `failed`. When the {{operator-feature}} is enabled, this setting can be updated only by operator users. The minimum value is `0`; the maximum value is `50`. Defaults to `20`.

`xpack.ml.process_connect_timeout`
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) The connection timeout for {{ml}} processes that run separately from the {{es}} JVM. When such processes are started they must connect to the {{es}} JVM. If the process does not connect within the time period specified by this setting then the process is assumed to have failed. When the {{operator-feature}} is enabled, this setting can be updated only by operator users. The minimum value is `5s`. Defaults to `10s`.

`xpack.ml.use_auto_machine_memory_percent`
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) If this setting is `true`, the `xpack.ml.max_machine_memory_percent` setting is ignored. Instead, the maximum percentage of the machine’s memory that can be used for running {{ml}} analytics processes is calculated automatically and takes into account the total node size and the size of the JVM on the node. When the {{operator-feature}} is enabled, this setting can be updated only by operator users. The default value is `false`.

    ::::{important}
    * If you do not have dedicated {{ml}} nodes (that is to say, the node has multiple roles), do not enable this setting. Its calculations assume that {{ml}} analytics are the main purpose of the node.
    * The calculation assumes that dedicated {{ml}} nodes have at least `256MB` memory reserved outside of the JVM. If you have tiny {{ml}} nodes in your cluster, you shouldn’t use this setting.

    ::::


    If this setting is `true` it also affects the default value for `xpack.ml.max_model_memory_limit`. In this case `xpack.ml.max_model_memory_limit` defaults to the largest size that could be assigned in the current cluster.


