---
mapped_pages:
  - https://www.elastic.co/guide/en/elasticsearch/reference/current/ilm-forcemerge.html
---

# Force merge [ilm-forcemerge]

Phases allowed: hot, warm.

[Force merges](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-indices-forcemerge) the index into the specified maximum number of [segments](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-indices-segments). This operation is performed on a best effort basis. For example, shards that are relocating during a `forcemerge` will not be merged.

To use the `forcemerge` action in the `hot` phase, the `rollover` action **must** be present. If no rollover action is configured, {{ilm-init}} will reject the policy.

:::::{admonition} Performance considerations
:name: ilm-forcemerge-performance

Force merge is a resource-intensive operation. If too many force merges are triggered at once, it can negatively impact your cluster. For example, this can happen when you:
* modify an existing {{ilm-init}} policy's phase `min_age`, causing indices to trigger the force merge at a faster rate.
* apply an {{ilm-init}} policy that includes a force merge action to existing indices. If the indices meet the `min_age` criteria, they can immediately proceed through multiple actions. You can prevent this by increasing the `min_age` or setting `index.lifecycle.origination_date` to change how the index age is calculated.
* run the [{{ilm-init}} Move Step API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-ilm-move-to-step) against multiple indices.

If you experience a force merge task queue backlog, you might need to increase the size of the force merge threadpool so indices can be force merged in parallel. To do this, configure the `thread_pool.force_merge.size` [cluster setting](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-cluster-get-settings).

::::{important}
Note that `thread_pool.force_merge.size` is an advanced setting. Adjusting it can cause cascading performance impacts. Monitor cluster performance and increment the size of the thread pool slowly to reduce the backlog.

Lucene automatically merges segments only up to a `5GB` size limit. Segments that exceed this limit will no longer automatically clear deleted documents. Therefore, it's important not to perform a forced merge until you have completed all modifications to the index.
::::

Force merging will be performed by the node hosting the shard. Usually, the [node's role](docs-content://deploy-manage/distributed-architecture/clusters-nodes-shards/node-roles.md#set-node-roles) matches the [data tier](docs-content://manage-data/lifecycle/data-tiers.md) of the {{ilm-init}} phase that the index is in. One of the exceptions is when you have manually disabled [ILM Migrate](https://www.elastic.co/docs/reference/elasticsearch/index-lifecycle-actions/ilm-migrate) and have specified custom allocations using [ILM allocate](https://www.elastic.co/docs/reference/elasticsearch/index-lifecycle-actions/ilm-allocate). The other exception is searchable snapshots; force merges for [{{ilm-init}} Searchable Snapshots](./ilm-searchable-snapshot.md) using `force_merge_index` are performed in the phase that the index is in **prior** to the `searchable_snapshot` action. You may want to explicitly choose in which data tier the force merge should occur, for example:
* A force merge in the `hot` phase will use hot nodes. Merges may be faster on this potentially higher performance hardware but may have the tradeoff of impacting ingestion.
* A force merge in the `warm` phase will use warm nodes. Merges may take longer to perform on potentially lower performance hardware but will avoid impacting ingestion in the `hot` tier.
*  [{{ilm-init}} Searchable Snapshot](./ilm-searchable-snapshot.md) performance is dependant upon the shard having been force merged, so by default this ILM action will enable `force_merge_index`. This will trigger force merges in the preceding node data tier for `cold` and `frozen` phases.

We recommend that merges be targeted against SSD and not HDD disks.

Merges are one of the more expensive background tasks a cluster must perform. Merge frequencies spike during ingest as new segments are created. You can bypass some of the background merge overhead by [optimizing ingestion settings](docs-content://deploy-manage/production-guidance/optimize-performance/indexing-speed.md) such as:
* Increasing the [`index.refresh_interval`](../index-settings/index-modules.md#dynamic-index-settings) setting.
* [Using bulk requests](docs-content://deploy-manage/production-guidance/optimize-performance/indexing-speed.md#_use_bulk_requests). For examples, refer to Elastic's client-side product tuning guides:
    * The {{agent}} [performance tuning settings](docs-content://reference/fleet/elasticsearch-output.md#output-elasticsearch-performance-tuning-settings) in the [Fleet Settings UI](docs-content://reference/fleet/fleet-settings.md#output-settings)
     * The {{ls}} [tuning settings](logstash://reference/tuning-logstash.md#tuning-logstash-settings)
:::::


## Force merging time series data streams [ilm-forcemerge-tsds]

Metrics can queue upstream when ingestion falls behind, for example during an outage. As the backlog drains, {{es}} can [route delayed metrics to older backing indices](docs-content://manage-data/data-store/data-streams/time-bound-tsds.md#tsds-accepted-time-range) based on their timestamps. Force merging a backing index to a single segment per shard can slow [duplicate checks](docs-content://manage-data/data-store/data-streams/time-series-data-stream-tsds.md#time-series-dimension) when those metrics arrive.

For backing indices that can still receive writes, prefer [automatic tail merging](docs-content://manage-data/lifecycle/data-stream.md#data-streams-lifecycle-how-it-works) with data stream lifecycle.

If you use {{ilm-init}}, avoid force merging in the `hot` phase. {{ilm-init}} waits until the backing index's `index.time_series.end_time` has passed, but delayed metrics can still arrive after that point. The `hot` phase's [`min_age`](docs-content://troubleshoot/elasticsearch/index-lifecycle-management-errors.md#min-age-calculation) doesn't add a delay between rollover and `forcemerge`.

Instead, configure `forcemerge` in the `warm` phase and set the phase's `min_age` to allow time for ingestion to resume and the backlog to drain. With the default age calculation, `"min_age": "1d"` delays the start of the `warm` phase until at least one day after rollover. If the backlog takes longer to drain, delayed metrics can still reach a force-merged index.

With [automatic tier migration](./ilm-migrate.md), increasing the `warm` phase's `min_age` also delays migration to the warm tier. When sizing hot nodes, budget disk space for the primary and replica shards of rolled-over indices that stay on the hot tier during this delay.

## Options [ilm-forcemerge-options]

`max_num_segments`
:   (Required, integer) Number of segments to merge to. To fully merge the index, set to `1`.

`index_codec`
:   (Optional, string) Codec used to compress the document store. The only accepted value is `best_compression`, which uses [ZSTD](https://en.wikipedia.org/wiki/Zstd) for a higher compression ratio but slower stored fields performance. To use the default LZ4 codec, omit this argument.

    ::::{warning}
    If using `best_compression`, {{ilm-init}} will [close](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-indices-close) and then [re-open](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-indices-open) the index prior to the force merge. While closed, the index will be unavailable for read or write operations.
    ::::



## Example [ilm-forcemerge-action-ex]

```console
PUT _ilm/policy/my_policy
{
  "policy": {
    "phases": {
      "warm": {
        "actions": {
          "forcemerge" : {
            "max_num_segments": 1
          }
        }
      }
    }
  }
}
```


