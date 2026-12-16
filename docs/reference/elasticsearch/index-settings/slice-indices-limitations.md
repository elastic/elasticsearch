---
navigation_title: Slice index limitations
applies_to:
  stack: preview 9.7
  serverless: preview
---

# Slice index limitations and trade-offs [slice-indices-limitations]

[Slice indices](/reference/elasticsearch/index-settings/slice-indices.md) are a technical preview feature. This page describes what they don't do, which trade-offs you accept when you use them, and how to size them. Their APIs, settings, and behavior can change or be removed without notice.

## Slices aren't an isolation boundary [slice-isolation]

Slices partition documents so that a search reads only the data that it needs. They don't isolate slices from each other:

* **Access control.** Security privileges apply to the whole index. There is no per-slice authorization, so a user who can read a slice index can name any slice in it. If your application serves several tenants from one slice index, your application must decide which slices a caller can name.
* **Shared resources.** Slices of the same shard share its resources. Searches of slice indices use the same node-wide `search` thread pool as every other search, and queued searches run in the order they arrive. Slices have no queue or priority of their own, so a busy slice can slow down searches of other slices, shards, and indices on the same node.
* **Shared mappings and settings.** All slices share one mapping and one set of index settings.
* **Shared relevance statistics.** Relevance scoring statistics, such as those used by BM25, are computed from the documents of the shard, which can hold several slices. Scores for the same document can differ depending on what other slices are on its shard.

## Sizing slice indices [slice-sizing]

Elasticsearch doesn't limit the number of documents or the size of a slice. The only limits are those of the shard that holds it, and all slices on a shard add up toward them. Slices are assigned to shards by their name, so you can't choose which slices share a shard.

This has consequences for how you plan a slice index:

* **A slice lives on one shard.** A single slice is stored on one shard and can't be spread over several. Slice indices don't support [`index.routing_partition_size`](/reference/elasticsearch/index-settings/index-modules.md#routing-partition-size) greater than 1. A slice that grows large makes its shard large, and searches of that slice slow down as the shard grows. Elasticsearch doesn't raise an error when a slice grows too large for its shard. The signal is slower searches, and the limits of the shard still apply.
* **Skewed slices make skewed shards.** Many small slices spread evenly over shards. A few very large slices concentrate load on the shards that hold them. Plan for your largest slices, not for the average.
* **The number of shards is a capacity decision.** More shards spread slices over more shards, which reduces the number of slices that share a shard. You can't change the number of primary shards of an existing index without a split or reindex, so choose it with growth in mind.
* **Data streams don't reshard.** A data stream adds capacity by rolling over to a new backing index, and each backing index is a separate slice index. The number of shards of the backing indices therefore matters more than for a standalone index. A slice that spans a rollover has documents in several backing indices.
* {applies_to}`serverless: preview` On {{serverless-short}}, slice indices start with more primary shards than other indices and are resharded based on the size of their largest shard. Resharding creates new shards for an index, but it can't split a single slice.

Elasticsearch doesn't report statistics per slice, so measure search latency and document counts per slice in your application, and watch the size of your shards. Act before a large slice affects other searches. Splitting an oversized slice means indexing its documents under more slice names, for example by adding a date or a hash to the name.

## APIs that can't read slice indices [slice-unsupported-apis]

A request that reads a slice index must name its slices, and not every API accepts a slice. The following APIs run searches without accepting a slice, so they can't read a slice index, and fail with a `search_slice_missing_exception`:

* [Terms enum](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-terms-enum)
* [Async search](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-async-search-submit)
* EQL and SQL searches. SQL has no `_slice` column to filter on.
* The [rank evaluation](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-rank-eval) API. A request that includes a slice index reports a failure for the affected ratings request and still returns a `200` status.
* The vector tile search API
* [Transforms](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-transform-preview-transform), {{watcher}}, and {{ml}} datafeeds
* The [cat count](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-cat-count) API

The [get source](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-get-source) API has no slice in its path, so `GET <index>/_source/<id>` can't read a slice index and is rejected with an `illegal_argument_exception`. Use the [get](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-get) API with `_source` filtering instead.

Because a search of a slice index must name its slices, tools that search an index without naming a slice, such as the default view of an index in some applications, can't read slice indices.

Reindex from a remote cluster can't read a slice index as its source, and doesn't support `source._slice`.

### Counting documents [slice-counting]

The [count](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-count) API needs slices like a search does. To get the total number of documents across all slices, use the [index stats](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-indices-stats) or [cat indices](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-cat-indices) APIs, which report document counts for the whole index.

There is no API that lists the slices of an index. Your application needs to track slice names.

### Errors that are reported late [slice-late-errors]

Some requests that are missing a slice aren't rejected with a `400` status:

* A search in a `_msearch` request reports the error in its own entry of the `responses` array, and the `_msearch` request returns `200`.
* An update by query or delete by query run with `wait_for_completion=false` returns a task ID. The error is in the result of the task.
* A cross-cluster search or {{esql}} query that includes a remote cluster configured with `skip_unavailable: true` treats the rejection by that cluster as an unavailable cluster. The cluster is reported as skipped and the response is partial, instead of failing.
* A search using a point in time with a slice that isn't stored on the shards that the point in time opened returns no hits instead of an error.

## Slices and {{esql}} [slice-esql-limitations]

{{esql}} reads a slice index only if the query filters on `_slice` with a condition that it can use to select slices. The accepted forms are described in [ES|QL](/reference/elasticsearch/index-settings/slice-indices.md#slice-esql).

## Mappings and queries [slice-mappings]

* **Dynamic mapping is on by default.** A document in any slice can add fields to the mapping that every slice shares. Fields added by one slice stay in the mapping for all slices, and a large number of distinct fields across slices can reach the [field limit](/reference/elasticsearch/index-settings/mapping-limit.md) of the index. If slices have different, unpredictable fields, define the mapping you need and set `dynamic` to `strict` or `false`.
* **Reserved names.** `_slice`, `_slice_key`, and `_slice_hash` can't be used as field names in a slice index. They are only reserved in indices where `index.slice.enabled` is `true`.
* **`_routing` can't be configured.** A mapping that sets `_routing.required` to `false` or `_routing.doc_values` to `false` is rejected. A mapping with `_routing.required: true` is accepted and has no effect.
* **`_id` can't be sorted on or aggregated.** The `_id` field doesn't support fielddata in a slice index. Sort and aggregate on another field.
* **Only `time_series` is rejected.** Other index modes, such as `logsdb`, can be combined with slices.

## Data stream caveats [slice-data-stream-caveats]

* **The template needs `allow_custom_routing`.** A composable template with `data_stream: {}` and `index.slice.enabled: true` is rejected, because data streams configure their own `_routing` mapping. Set `data_stream.allow_custom_routing` to `true`.
* **You can't change a data stream between slice and non-slice.** A rollover creates the new backing index with the `index.slice.enabled` value of the current write index, whatever the template says now. Changing the template only affects data streams created afterward.
* **A template change can block rollover.** A template with `data_stream: {}`, `index.slice.enabled` set to `false`, and `_routing.required` set to `false` is accepted when you create it. The same template with `allow_custom_routing: true` is rejected. If a slice-enabled data stream matches it, the next rollover of that stream fails with `contradicting _routing.required settings` until you correct the template. Check the templates that match a slice data stream before you change them.
* **Slices can span backing indices.** A slice can have documents in several backing indices. Searches of the data stream name the slice and read it from every backing index.

## Slices and other indices [slice-mixed-indices]

When a request targets several indices, such as with a wildcard or an alias, the presence of a slice index changes what the request needs:

| Request | Slice index | Other index |
| --- | --- | --- |
| Search without a slice | Rejected with `search_slice_missing_exception`. | Searched normally, unless the request also targets a slice index, in which case the whole request is rejected. |
| Search with a slice | Searched for the slice. | Returns no hits. |
| Index, get, or update with a slice | Accepted. | Rejected. |

A wildcard search such as `GET logs-*/_search` that worked before starts failing when a slice index is created that matches `logs-*`. Use `GET logs-*/<slice>/_search` or name the indices explicitly. To search both kinds of index and keep the results of both, send one request for the regular indices without a slice and one request for the slice indices with their slices.

## Not available in this preview [slice-not-available]

* **`_all`.** Slice names that start with an underscore, such as `_all`, are reserved. You can't read every slice of an index with a single search. To read all slices of an index, name them, or use reindex.
* **Per-slice authorization**, as described in [Slices aren't an isolation boundary](#slice-isolation).
* **Slice discovery.** There is no API to list the slices of an index.
