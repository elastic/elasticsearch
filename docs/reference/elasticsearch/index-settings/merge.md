---
mapped_pages:
  - https://www.elastic.co/guide/en/elasticsearch/reference/current/index-modules-merge.html
navigation_title: Merge
applies_to:
  stack: all
---

# Merge settings [index-modules-merge]

:::{include} _snippets/serverless-availability.md
:::

A shard in Elasticsearch is a Lucene index, and a Lucene index is broken down into segments. Segments are internal storage elements in the index where the index data is stored, and are immutable. Smaller segments are periodically merged into larger segments to keep the index size at bay and to expunge deletes.

The merge process uses auto-throttling to balance the use of hardware resources between merging and other activities like search.


## Merge policy [merge-policy]

The merge policy decides which segments to merge.

$$$index-merge-policy-type$$$

`index.merge.policy.type` {applies_to}`serverless: all`
:   ([Dynamic](/reference/elasticsearch/index-settings/index-modules.md#dynamic-index-settings), string) The merge policy to use. Changes apply to a shard the next time it starts, for example after the index is closed and reopened. Possible values are:

    `unset` (default)
    :   {{es}} chooses the policy:

        * {applies_to}`stack: ga 9.7+` {applies_to}`serverless: ga` `time_based` for indices that are part of a data stream or use the `time_series`, `logsdb`, or `logsdb_columnar` [index mode](/reference/elasticsearch/index-settings/index-modules.md#index-mode-setting), and `tiered` for all other indices. Indices created before this change keep their previous default.
        * {applies_to}`stack: ga 9.0-9.6` `time_based` for indices with a `@timestamp` field, and `tiered` for all other indices.

    `tiered`
    :   Merges segments of similar size, even if they aren't adjacent, and favors segments with many deleted documents. Best for indices with frequent updates or deletes.

    `time_based`
    :   Only merges adjacent segments, so that each segment covers a narrow time range when documents are indexed in time order. Best for append-mostly time series data.

## Merge scheduling [merge-scheduling]

The merge scheduler controls the execution of merge operations when they are needed.
Merges run on the dedicated `merge` thread pool.
Smaller merges are prioritized over larger ones, across all shards on the node.
Merges are disk IO throttled so that bursts, while merging activity is otherwise low, are smoothed out in order to not impact indexing throughput.
There is no limit on the number of merges that can be enqueued for execution on the thread pool.
However, beyond a certain per-shard limit, after merging is completely disk IO un-throttled, indexing for the shard will itself be throttled until merging catches up.

:::{note}
The `merge` thread pool and the periodic disk space check, which prevents new merges from starting when the available disk space is low, apply to all shards on a node. They are controlled by node-level settings. Refer to [](/reference/elasticsearch/configuration-reference/merge-settings.md).
:::

The merge scheduler supports the following *dynamic* index settings:

$$$index-merge-scheduler-max-thread-count$$$

`index.merge.scheduler.max_thread_count`
:   The maximum number of threads on a **single** shard that may be merging at once. The default and how {{es}} applies it depend on the version.

    * {applies_to}`stack: ga 9.4+` The default is half the number of processors the JVM sees on the node, with a minimum of 1. This default is independent of [`node.processors`](/reference/elasticsearch/configuration-reference/thread-pool-settings.md#node.processors). If `max_thread_count` is greater than `index.merge.scheduler.max_merge_count`, {{es}} reduces it to `max_merge_count`.
    * {applies_to}`stack: ga 9.0-9.3` The default is `Math.max(1, Math.min(4, node.processors / 2))`.

    The default works well for a good solid-state-disk (SSD). If your index is on spinning platter drives instead, decrease this to 1.

    If you return default values with the `include_defaults` parameter of the [get index settings API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-indices-get-settings), the default shown is calculated on the node that handles the request. A data node can use a different value if it has a different number of processors.

    {applies_to}`stack: ga 9.4+` When {{es}} reduces `max_thread_count` to `max_merge_count`, the default shown with `include_defaults` is not the value the data node uses.

$$$index-merge-scheduler-max-merge-count$$$

`index.merge.scheduler.max_merge_count`
:   The maximum number of merges that may be running or waiting on a **single** shard at once. Defaults to `index.merge.scheduler.max_thread_count + 5`.

## Merge multi-threading [merge-multithreading]

In general, merges are completed concurrently using multiple threads. Generally, each individual merge is single-threaded, but multiple merges can be run in parallel.
There are some exceptions and certain merges can utilize multiple threads within the merging operation itself. These threads will be assigned from the same pool as the background merge threads.

The following *dynamic* settings control multithreaded merging:

$$$intra-merge-parallelism-enabled-setting$$$

`index.merge.intra_merge_parallelism_enabled` {applies_to}`stack: preview`
:   Enables or disables intra-merge parallelism for data types that support it (e.g. `dense_vector`). Defaults to `false`.
