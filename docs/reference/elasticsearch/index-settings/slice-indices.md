---
navigation_title: Slice indices
applies_to:
  stack: preview 9.7
  serverless: preview
---

# Slice indices [slice-indices]

A slice index is an index whose documents are partitioned into named slices. Each slice holds a group of related documents that you read and write together. Every document in a slice index belongs to exactly one slice, and every read, write, and search names the slice or slices it targets.

Slices behave like a stricter form of [custom routing](/reference/elasticsearch/mapping-reference/mapping-routing-field.md):

* The slice is used as the routing value, so all documents of a slice are stored on the same shard, and searches that name a slice only go to the shards that hold it.
* A document's `_id` is unique within its slice, not within the index. The same `_id` can exist in several slices as independent documents.
* Searches must name the slices they read. A search of a slice index that doesn't name a slice is rejected, so one slice can't accidentally read the documents of another.
* Documents are sorted by slice on disk, so each slice occupies a contiguous range of every segment. This makes slice-scoped searches efficient.
* [DiskBBQ](/reference/elasticsearch/mapping-reference/bbq.md#bbq-disk) is particularly optimized for slice indices. It clusters the vectors of each slice separately, so a kNN search only visits the vectors of the requested slices. Refer to [kNN search](#slice-knn).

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

* The setting can't be combined with [`index.mode: time_series`](/reference/elasticsearch/index-settings/time-series.md#index-mode).
* Documents are always sorted by slice first. Your own [index sort](/reference/elasticsearch/index-settings/sorting.md) is applied within each slice, and can't sort on `_routing`.
* The field names `_slice`, `_slice_key`, and `_slice_hash` are reserved and can't be used in mappings or index sorts.
* The `routing` parameter isn't accepted. Use the slice instead.

For a data stream, set `index.slice.enabled` in the index template. On rollover, a new backing index always keeps the `index.slice.enabled` value of the current write index, even if the template has since changed. A template change to `index.slice.enabled` only affects new data streams.

## Slice names [slice-names]

A slice name:

* Is 1 to 128 characters long.
* Contains only letters, digits, `.`, `_`, `:`, and `-`.
* Starts and ends with a letter or digit. Names that start with `_`, such as `_all`, are reserved.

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

Single-document APIs, bulk, and multi get take exactly one slice. Search-style APIs (marked `<slices>`) take one slice or a comma-separated list of slices, such as `slice_a,slice_b`.

The [open point in time](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-open-point-in-time) and [multi search](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-msearch) APIs take the slice as the `_slice` query parameter instead, because they don't have a per-index path.

The slice can't be combined with the `routing` parameter in the same request.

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

A search, count, or other search-style request that targets a slice index without naming a slice is rejected with a `search_slice_missing_exception`. This applies whether the index is named directly or matched by a wildcard or alias:

```console-result
{
  "error": {
    "type": "search_slice_missing_exception",
    "reason": "[_slice] is required when [index.slice.enabled] is true for search request: at least one targeted index is slice-enabled"
  },
  "status": 400
}
```

A slice acts as a filter, so you can also give a slice when searching indices that aren't slice indices. Those indices hold no documents of any slice and return no hits. When a search targets a mix of slice indices and other indices, only the slice indices contribute hits.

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

### Multi search [slice-msearch]

In a `_msearch` request, set the default slices for all searches with the `_slice` query parameter, or name the slices of a single search with `_slice` in its header line. A `_msearch` request can't use both `routing` and `_slice`.

```console
GET my-index-000001/_msearch
{ "_slice": "slice_a" }
{ "query": { "match_all": {} } }
{ "_slice": "slice_b" }
{ "query": { "match_all": {} } }
```

### kNN search [slice-knn]

A [kNN search](docs-content://solutions/search/vector/knn.md) of a `dense_vector` field in a slice index only considers vectors in the named slices, so the `k` nearest neighbors are always taken from the requested slices.

[DiskBBQ](/reference/elasticsearch/mapping-reference/bbq.md#bbq-disk) (`bbq_disk`) is particularly optimized for slice indices. It clusters the vectors of each slice separately, so a kNN search only visits the clusters of the requested slices and skips segments that don't contain them, without filtering out vectors of other slices. Slices with few vectors aren't clustered at all and are searched exhaustively. Other index types, such as HNSW, apply the requested slices as a filter on the kNN search.

For slice indices with vector fields, use `bbq_disk`, which is the default index type when it's available under your license. The per-slice layout only applies to indices created in 9.7 or later.

### ES|QL [slice-esql]

In {{esql}}, add `_slice` to the [`METADATA`](/reference/query-languages/esql/esql-metadata-fields.md) directive of the `FROM` command and filter on it with `WHERE`. {{esql}} uses the filter to select the slices it reads, including for `KNN`:

```esql
FROM my-index-000001 METADATA _slice
| WHERE _slice IN ("slice_a", "slice_b")
| KEEP title, _slice
```

Like a search, an {{esql}} query of a slice index must filter on `_slice`.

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
The slice in the request path selects slices of a slice index. It is unrelated to the `slices` query parameter of these APIs, which splits a task into parallel subtasks using [sliced scroll](/reference/elasticsearch/rest-apis/paginate-search-results.md#slice-scroll).
::::

## Reindex [slice-reindex]

The [reindex API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-reindex) takes a slice in `source._slice` and `dest._slice`:

* `source._slice` restricts the documents that are read to one or more slices. Unlike a search, reindex can read from a slice index without a slice, in which case it reads every slice.
* `dest._slice` writes every document into the given slice of the destination slice index.
* When `dest._slice` is omitted and the destination is a slice index, each document is written to the slice it was read from. This requires every source index to be a slice index, a `source._slice`, or a script that sets `ctx._slice`.
* When the destination isn't a slice index, the slice is dropped, and the document isn't given a routing value. `dest._slice` isn't accepted for such a destination.

For example, to copy the documents of `slice_a` into the `slice_c` slice of another index:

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

A reindex script can read and set the slice of each document with `ctx._slice`:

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

## Limitations [slice-limitations]

* APIs that run a search without accepting a slice can't read a slice index. This includes EQL, SQL, the rank evaluation and vector tile search APIs, transforms, {{watcher}}, and {{ml}} datafeeds.
* Reindex from a remote cluster can't read a slice index as the source, and doesn't support `source._slice`.
