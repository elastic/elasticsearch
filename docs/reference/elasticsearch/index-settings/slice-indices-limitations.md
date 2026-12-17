---
navigation_title: Slice index limitations
applies_to:
  stack: preview 9.7
  serverless: preview
---

# Slice index limitations and trade-offs [slice-indices-limitations]

[Slice indices](/reference/elasticsearch/index-settings/slice-indices.md) are a technical preview feature, and they are still developing. This page describes the trade-offs to consider when you use them and the areas that work differently from regular indices today. To plan how to group documents into slices, refer to [Plan your slices](/reference/elasticsearch/index-settings/slice-indices.md#slice-planning). APIs, settings, and behavior can change as the feature evolves.

## Slices aren't an isolation boundary [slice-isolation]

Slices partition documents so that a search reads only the data that it needs. They don't isolate slices from each other:

* **Access control.** Security privileges apply to the whole index. A user who can read a slice index can name any slice in it, so if your application serves several tenants from one slice index, your application decides which slices a caller can name.
* **Shared resources.** Slices of the same shard share its resources, and searches of slice indices use the same node-wide `search` thread pool as other searches. A busy slice can affect searches of other slices, shards, and indices on the same node.
* **Shared mappings and settings.** All slices share one mapping and one set of index settings.
* **Shared relevance statistics.** Relevance scoring statistics, such as those used by BM25, are computed from the documents of the shard, which can hold several slices. Scores for the same document can differ depending on what other slices are on its shard.

## APIs that don't accept slices [slice-unsupported-apis]

A request that reads a slice index names its slices, and some APIs don't accept a slice yet. These APIs can't read a slice index today and return a `search_slice_missing_exception`:

* [Terms enum](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-terms-enum)
* [Async search](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-async-search-submit)
* EQL and SQL searches
* The [rank evaluation](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-rank-eval) API
* The vector tile search API
* [Transforms](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-transform-preview-transform), {{watcher}}, and {{ml}} datafeeds
* The [cat count](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-cat-count) API

The [get source](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-get-source) API has no slice in its path. Use the [get](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-get) API with `_source` filtering instead. Reindex from a remote cluster doesn't read slice indices.

Tools that search an index without naming a slice, such as the default view of an index in some applications, don't read slice indices either.

### Counting documents [slice-counting]

The [count](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-count) API needs slices like a search does. To get the total number of documents across all slices, use the [index stats](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-indices-stats) or [cat indices](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-cat-indices) APIs, which report document counts for the whole index.

There is no API that lists the slices of an index, so your application tracks slice names.

### Where a missing slice is reported [slice-late-errors]

Some requests report a missing slice in the response instead of with a `400` status:

* A search in a `_msearch` request reports the error in its own entry of the `responses` array.
* An update by query or delete by query run with `wait_for_completion=false` reports the error in the result of the task.
* A cross-cluster search or {{esql}} query that includes a remote cluster configured with `skip_unavailable: true` reports that cluster as skipped and returns a partial response.
* A search using a point in time with a slice that isn't stored on the shards that the point in time opened returns no hits.

## Mappings [slice-mappings]

* **Dynamic mapping.** A document in any slice can add fields to the mapping that every slice shares, so a large number of distinct fields across slices can reach the [field limit](/reference/elasticsearch/index-settings/mapping-limit.md) of the index. If slices have different, unpredictable fields, define the mapping you need and set `dynamic` to `strict` or `false`.
* **`_id`.** Sort and aggregate on another field, because the `_id` field doesn't support fielddata in a slice index.

## Data streams [slice-data-stream-caveats]

* **Set `allow_custom_routing` in the template.** Data streams configure their own `_routing` mapping, so a composable template with `data_stream: {}` and `index.slice.enabled: true` needs `data_stream.allow_custom_routing` set to `true`.
* **A data stream keeps its slice setting.** A rollover creates the new backing index with the `index.slice.enabled` value of the current write index, so a template change only affects data streams created afterward.
* **Review template changes.** Templates that match a slice data stream should keep its routing configuration consistent. If a change leaves the template inconsistent with the stream, the next rollover can fail until you correct the template.
