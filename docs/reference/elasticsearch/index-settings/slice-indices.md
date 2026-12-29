---
navigation_title: Slice indices
applies_to:
  stack: preview 9.7
  serverless: preview
---

# Slice indices [slice-indices]

Slice indices are a technical preview feature. Their APIs, settings, and behavior can change or be removed without notice.

A slice index is an index whose documents are partitioned into named slices. Each slice holds a group of related documents that you read and write together. Every document in a slice index belongs to exactly one slice, and every read, write, and search names the slice or slices it targets. The only exception is [reindex](#slice-reindex), which can read every slice of a source index.

::::{warning}
Slices partition data. They are not a security or resource isolation boundary. A user who can read a slice index can read every slice in it, and slices share the index mappings, shard resources, and search queue. Refer to [Slice index limitations and trade-offs](/reference/elasticsearch/index-settings/slice-indices-limitations.md#slice-isolation).
::::

Slices behave like a stricter form of [custom routing](/reference/elasticsearch/mapping-reference/mapping-routing-field.md):

* The slice is used as the routing value, so all documents of a slice are stored on the same shard, and searches that name a slice only go to the shards that hold it.
* A document's `_id` is unique within its slice, not within the index. The same `_id` can exist in several slices as independent documents.
* Searches must name the slices they read. A search of a slice index that doesn't name a slice is rejected. Naming a slice isn't access control: a caller that can search the index can name any slice.
* Documents are sorted by slice on disk, so each slice occupies a contiguous range of every segment. This makes slice-scoped searches efficient.
* [DiskBBQ](/reference/elasticsearch/mapping-reference/bbq.md#bbq-disk) is particularly optimized for slice indices. It clusters the vectors of each slice separately, so a kNN search only visits the vectors of the requested slices. Refer to [kNN search](#slice-knn).

For the limits of this preview and guidance on sizing, refer to [Slice index limitations and trade-offs](/reference/elasticsearch/index-settings/slice-indices-limitations.md).

## Create a slice index [create-slice-index]

To create a slice index, set [`index.slice.enabled`](/reference/elasticsearch/index-settings/index-modules.md#index-slice-enabled) to `true` when you create the index:

```console
PUT my-index-000001
{
  "settings": {
    "index.slice.enabled": true
  },
  "mappings": {
    "properties": {
      "title": { "type": "text" }
    }
  }
}
```

`index.slice.enabled` is a static setting and can't be changed after the index is created. The following restrictions apply to slice indices:

* The setting can't be combined with [`index.mode: time_series`](/reference/elasticsearch/index-settings/time-series.md#index-mode). Other index modes, such as `logsdb`, are allowed.
* The setting can't be combined with an [`index.routing_partition_size`](/reference/elasticsearch/index-settings/index-modules.md#routing-partition-size) greater than 1, so that every slice is stored on a single shard.
* Documents are always sorted by slice first. Your own [index sort](/reference/elasticsearch/index-settings/sorting.md) is applied within each slice, and can't sort on `_routing`.
* The field names `_slice`, `_slice_key`, and `_slice_hash` are reserved and can't be used in mappings or index sorts.
* The [`_routing`](/reference/elasticsearch/mapping-reference/mapping-routing-field.md) mapping can't be configured. Mappings that set `_routing.required` to `false` or `_routing.doc_values` to `false` are rejected.
* The `routing` parameter isn't accepted. Use the slice instead.

Slice indices use [dynamic mapping](/reference/elasticsearch/mapping-reference/dynamic.md) by default, like any other index, and all slices share one mapping. To keep a new slice from adding fields to the mapping for every other slice, consider setting `dynamic` to `strict` or `false`. Refer to [Slice index limitations and trade-offs](/reference/elasticsearch/index-settings/slice-indices-limitations.md#slice-mappings).

## Slice names [slice-names]

A slice name:

* Is 1 to 128 characters long.
* Contains only the ASCII letters `a` to `z` and `A` to `Z`, the digits `0` to `9`, and `.`, `_`, `:`, and `-`. Names are case-sensitive.
* Starts and ends with an ASCII letter or digit. Names that start with `_`, such as `_all`, are reserved.

A name that breaks these rules is rejected with an `invalid [_slice] value` error.

## Plan your slices [slice-planning]

How you group documents into slices decides how data is spread over the shards of the index. Elasticsearch doesn't limit the number of documents or the size of a slice. The limits of the shard that holds a slice apply, and all slices on a shard count toward them. Slices are assigned to shards by their name, so you don't choose which slices share a shard.

Consider the following when you model your slices:

* **A slice is stored on one shard.** A large slice makes its shard large, and searches of that slice slow down as the shard grows.
* **Skewed slices make skewed shards.** Many small slices spread evenly over shards, while a few very large slices concentrate load on the shards that hold them. Plan for your largest slices rather than the average.
* **The number of shards is a capacity decision.** More shards spread slices over more shards, so fewer slices share each one. You can't change the number of primary shards of an existing index without a split or reindex, so choose it with growth in mind.
* **Data streams add capacity by rolling over.** Each backing index is a separate slice index, so the number of shards of the backing indices matters. A slice that spans a rollover has documents in several backing indices.
* {applies_to}`serverless: preview` On {{serverless-short}}, slice indices start with more primary shards than other indices and are resharded based on the size of their largest shard.

Elasticsearch doesn't report statistics per slice, so measure search latency and document counts per slice in your application, and watch the size of your shards. If a slice becomes too large, you can index its documents under more slice names, for example by adding a date or a hash to the name.

## Specify the slice in a request [slice-in-requests]

The slice is part of the request path, right after the index name: `/<index>/<slice>/<endpoint>`. The following APIs accept a slice in the path:

| API | Path |
| --- | --- |
| [Index](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-index) | `/<index>/<slice>/_doc/<id>`, `/<index>/<slice>/_doc` |
| [Create](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-create) | `/<index>/<slice>/_create/<id>` |
| [Get](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-get), [exists](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-exists), [delete](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-delete) | `/<index>/<slice>/_doc/<id>` |
| [Update](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-update) | `/<index>/<slice>/_update/<id>` |
| [Explain](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-explain) | `/<index>/<slice>/_explain/<id>` |
| [Term vectors](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-termvectors) | `/<index>/<slice>/_termvectors/<id>`, `/<index>/<slice>/_termvectors` |
| [Bulk](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-bulk) | `/<index>/<slice>/_bulk` |
| [Multi get](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-mget) | `/<index>/<slice>/_mget` |
| [Multi term vectors](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-mtermvectors) | `/<index>/<slice>/_mtermvectors` |
| [Search](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-search) | `/<index>/<slices>/_search` |
| [Search template](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-search-template) | `/<index>/<slices>/_search/template` |
| [Count](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-count) | `/<index>/<slices>/_count` |
| [Update by query](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-update-by-query) | `/<index>/<slices>/_update_by_query` |
| [Delete by query](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-delete-by-query) | `/<index>/<slices>/_delete_by_query` |
| [Fleet search](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-fleet-search) | `/<index>/<slices>/_fleet/_fleet_search` |

Single-document APIs take exactly one slice. Bulk and multi get take one default slice in the path, and each item can name its own slice. Search-style APIs (marked `<slices>`) take one slice or a comma-separated list of slices, such as `slice_a,slice_b`. Wildcards aren't allowed in a slice name.

Search-style APIs also accept the slice as the `_slice` query parameter. This is the only form for APIs that don't have a per-index path or that don't accept a slice in the path:

* [Open point in time](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-open-point-in-time)
* [Multi search](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-msearch) and multi search template
* [Validate query](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-indices-validate-query)
* [Search shards](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-search-shards)

The slice can't be combined with the `routing` parameter in the same request.

A slice in the path of a request that targets an index that isn't a slice index is rejected for write and get requests, for example `PUT my-plain-index/slice_a/_doc/1`. For search requests it is accepted. Refer to [Search slices](#slice-search).

## Index and retrieve documents [slice-documents]

Index a document into a slice:

```console
PUT my-index-000001/slice_a/_doc/1?refresh=true
{
  "title": "First document in slice_a"
}
```

The same `_id` in another slice is a different document. This request creates a second document instead of overwriting the first one:

```console
PUT my-index-000001/slice_b/_doc/1?refresh=true
{
  "title": "First document in slice_b"
}
```

To get, update, or delete a document, name the same slice it was indexed into. A request for an `_id` that only exists in another slice returns a `404`, as if the document didn't exist.

```console
GET my-index-000001/slice_a/_doc/1
```

The response returns the document's slice as `_slice`, and the `_id` is the plain ID that you indexed, `1`.

### Bulk and multi get [slice-bulk]

The slice in a `_bulk` or `_mget` path is the default for every item. An item can name its own slice with the `_slice` field, which can't be combined with `routing` on the same item:

```console
POST my-index-000001/slice_a/_bulk?refresh=true
{ "index": { "_id": "2" } }
{ "title": "Indexed into slice_a" }
{ "index": { "_id": "2", "_slice": "slice_b" } }
{ "title": "Indexed into slice_b" }
```

```console
GET my-index-000001/_mget
{
  "docs": [
    { "_id": "2", "_slice": "slice_a" },
    { "_id": "2", "_slice": "slice_b" }
  ]
}
```

A bulk request with an item that doesn't name a slice, or that contains both `routing` and `_slice`, is rejected as a whole. The other items aren't indexed.

## Search slices [slice-search]

A search of a slice index must name one or more slices. It only returns documents from those slices, and each hit returns its slice as `_slice`:

```console
GET my-index-000001/slice_a/_search
{
  "query": {
    "match": { "title": "document" }
  }
}
```

To search several slices at once, separate them with commas:

```console
GET my-index-000001/slice_a,slice_b/_search
{
  "query": {
    "match": { "title": "document" }
  }
}
```

A slice name that doesn't exist in the index isn't an error. The search returns no hits for it.

A search, count, or other search-style request that targets a slice index without naming a slice is rejected with a `search_slice_missing_exception`. This applies whether the index is named directly or matched by a wildcard, an alias, or `_all`, and when a mix of slice indices and other indices is targeted without a slice:

```console-result
{
  "error": {
    "root_cause": [
      {
        "type": "search_slice_missing_exception",
        "reason": "[_slice] is required when [index.slice.enabled] is true for search request: at least one targeted index is slice-enabled"
      }
    ],
    "type": "search_slice_missing_exception",
    "reason": "[_slice] is required when [index.slice.enabled] is true for search request: at least one targeted index is slice-enabled"
  },
  "status": 400
}
```

A slice acts as a filter, so you can also give a slice when searching indices that aren't slice indices. Those indices hold no documents of any slice and return no hits. When a search targets a mix of slice indices and other indices, and names a slice, only the slice indices contribute hits. For example, `GET my-*/slice_a/_search` only returns documents from the slice indices that match `my-*`.

### Point in time [slice-pit]

Pass the slices to the open point in time API with the `_slice` query parameter. The point in time only opens readers on the shards that hold those slices:

```console
POST my-index-000001/_pit?keep_alive=1m&_slice=slice_a
```

A search that uses the point in time doesn't target an index, so it names its slices in the `_slice` field of the `pit` object:

```console
GET _search
{
  "query": {
    "match": { "title": "document" }
  },
  "pit": {
    "id": "46ToAwMDaWR5BXV1aWQyKwZub2RlXzMAAAAAAAAAACoBYwADaWR4BXV1aWQxAgZub2RlXzEAAAAAAAAAAAEBYQADaWR5BXV1aWQyKgZub2RlXzIAAAAAAAAAAAwBYgACBXV1aWQyAAAFdXVpZDEAAQltYXRjaF9hbGw_gAAAAA==", <1>
    "keep_alive": "1m",
    "_slice": "slice_a"
  }
}
```

1. The `id` returned by the open point in time request.

The `pit` object's `_slice` is honored by the search, multi search, and search template APIs.

::::{important}
The slices you open a point in time with only determine which shards it opens. Searching the point in time with a slice that is stored on another shard doesn't return an error, it returns no hits. Search the point in time only with the slices that you opened it with.
::::

### Multi search [slice-msearch]

In a `_msearch` request, set the default slices for all searches with the `_slice` query parameter, or name the slices of a single search with `_slice` in its header line. A `_msearch` request can't use both `routing` and `_slice`.

```console
GET my-index-000001/_msearch
{ "_slice": "slice_a" }
{ "query": { "match_all": {} } }
{ "_slice": "slice_b" }
{ "query": { "match_all": {} } }
```

A search in a `_msearch` request that doesn't name a slice returns a `search_slice_missing_exception` in its own entry of the `responses` array. The HTTP status of the `_msearch` request itself is `200`.

### kNN search [slice-knn]

A [kNN search](docs-content://solutions/search/vector/knn.md) of a `dense_vector` field in a slice index only considers vectors in the named slices, so the `k` nearest neighbors are always taken from the requested slices. This is true for every `dense_vector` index type.

[DiskBBQ](/reference/elasticsearch/mapping-reference/bbq.md#bbq-disk) (`bbq_disk`) is particularly optimized for slice indices. It clusters the vectors of each slice separately, so a kNN search only visits the clusters of the requested slices and skips segments that don't contain them, without filtering out vectors of other slices. When the slices in a segment are small on average, DiskBBQ doesn't cluster that segment and scans the documents of the requested slices exhaustively instead. Other index types, such as HNSW, apply the requested slices as a filter on the kNN search.

For slice indices with vector fields, set `index_options.type` to `bbq_disk`. {applies_to}`stack: preview 9.7` On a self-managed or hosted deployment, `bbq_disk` isn't the default index type, so you must set it explicitly. {applies_to}`serverless: preview` On {{serverless-short}}, `bbq_disk` is the default index type. 

```console
PUT my-vector-index
{
  "settings": {
    "index.slice.enabled": true
  },
  "mappings": {
    "properties": {
      "embedding": {
        "type": "dense_vector",
        "dims": 4,
        "index_options": { "type": "bbq_disk" }
      }
    }
  }
}
```

```console
GET my-vector-index/slice_a/_search
{
  "knn": {
    "field": "embedding",
    "query_vector": [1, 0, 0, 0],
    "k": 10,
    "num_candidates": 50
  }
}
```

### ES|QL [slice-esql]

In {{esql}}, add `_slice` to the [`METADATA`](/reference/query-languages/esql/esql-metadata-fields.md) directive of the `FROM` command and filter on it with `WHERE`. {{esql}} uses the filter to select the slices it reads, including for `KNN`:

```esql
FROM my-index-000001 METADATA _slice
| WHERE _slice IN ("slice_a", "slice_b")
| KEEP title, _slice
```

Like a search, an {{esql}} query of a slice index must filter on `_slice`, or it fails with a `search_slice_missing_exception`. {{esql}} only uses a filter that it can push down to the index as a slice selection:

* A filter that is `_slice == "<slice>"`, `_slice IN (...)`, or several of these combined with `OR`, selects slices. It can be one of several conditions combined with `AND`, such as `WHERE _slice == "slice_a" AND title : "first"`.
* The filter must come before commands that change the rows, such as `STATS` or `LIMIT`.
* Other conditions on `_slice`, such as `!=`, `NOT`, `LIKE`, range comparisons, `IS NOT NULL`, and functions of `_slice` like `TO_LOWER(_slice)`, don't select slices yet, and a query that relies on them fails. The same applies to a `_slice` condition combined with `OR` and a condition on another field.

## Data streams [slice-data-streams]

To create a data stream whose backing indices are slice indices, set `index.slice.enabled` in the index template and set [`allow_custom_routing`](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-indices-put-index-template) to `true` on the template's `data_stream` object. Without `allow_custom_routing`, the template is rejected because data streams otherwise configure their own `_routing` mapping.

```console
PUT _index_template/my-slice-template
{
  "index_patterns": ["my-slice-stream*"],
  "data_stream": { "allow_custom_routing": true },
  "priority": 500,
  "template": {
    "settings": {
      "index.slice.enabled": true
    }
  }
}
```

Index into a data stream with `_create`, as for any data stream, and name the slice in the path:

```console
PUT my-slice-stream/slice_a/_create/1?refresh=true
{
  "@timestamp": "2026-12-16T10:00:00Z",
  "title": "First document in slice_a"
}
```

Searches of the data stream must name slices:

```console
GET my-slice-stream/slice_a/_search
```

A new backing index created by a rollover always keeps the `index.slice.enabled` value of the current write index. A later change to the template only affects new data streams, so the slice setting of an existing data stream stays as it is. Refer to [Data streams](/reference/elasticsearch/index-settings/slice-indices-limitations.md#slice-data-stream-caveats).

## Update and delete by query [slice-by-query]

[Update by query](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-update-by-query) and [delete by query](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-delete-by-query) require slices, like a search. Each updated document stays in the slice it was read from.

```console
POST my-index-000001/slice_a/_delete_by_query
{
  "query": {
    "match": { "title": "first" }
  }
}
```

::::{note}
The slice in the request path selects slices of a slice index. It is unrelated to the `slices` query parameter of these APIs, which splits a task into parallel subtasks using [sliced scroll](/reference/elasticsearch/rest-apis/paginate-search-results.md#slice-scroll). You can use both in the same request.
::::

If you run one of these APIs with `wait_for_completion=false` and without a slice, the request returns a task ID with a `200` status. The `search_slice_missing_exception` is only reported in the result of the task. Check the task with the [task management API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-tasks-get).

## Reindex [slice-reindex]

The [reindex API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-reindex) takes a slice in `source._slice` and `dest._slice`:

* `source._slice` restricts the documents that are read to a single slice. It takes a single slice name, not a list. Unlike a search, reindex can read from a slice index without a slice, in which case it reads every slice. Reindex from a remote cluster can't read a slice index.
* `dest._slice` writes every document into the given slice of the destination slice index.
* When `dest._slice` is omitted and the destination is a slice index, each document is written to the slice it was read from. This requires every source index to be a slice index, a `source._slice`, or a script that sets `ctx._slice`.
* When the destination isn't a slice index, the slice is dropped, and the document isn't given a routing value. `dest._slice` isn't accepted for such a destination. Because `_id` is only unique within a slice, documents of different slices that share an `_id` overwrite each other in the destination.

For example, to copy the documents of `slice_a` into the `slice_c` slice of another slice index, first create the destination:

```console
PUT my-index-000002
{
  "settings": {
    "index.slice.enabled": true
  }
}
```

```console
POST _reindex
{
  "source": {
    "index": "my-index-000001",
    "_slice": "slice_a"
  },
  "dest": {
    "index": "my-index-000002",
    "_slice": "slice_c"
  }
}
```

A reindex script can read and set the slice of each document with `ctx._slice`. A slice set by the script takes precedence over `dest._slice`, and must follow the [slice name](#slice-names) rules. The following request reindexes the documents of an index that isn't a slice index, and uses the `group` field of each document as its slice. Every document must have a `group` field that is a valid slice name:

```console
POST _reindex
{
  "source": {
    "index": "my-other-index"
  },
  "dest": {
    "index": "my-index-000001"
  },
  "script": {
    "source": "ctx._slice = ctx._source.group"
  }
}
```
