---
navigation_title: "Reindex indices"
mapped_pages:
  - https://www.elastic.co/guide/en/elasticsearch/reference/current/docs-reindex.html
applies_to:
  stack: all
  serverless: ga
---

# Reindex indices examples

The [Reindex API]({{es-apis}}operation/operation-reindex) copies documents from a source index, data stream, or alias to a destination, allowing for optional data modification through scripts or ingest pipelines.

You can learn how to:

**Run and control reindexing**
- [Basic reindexing example](#basic-reindexing-example)
- [Reindex asynchronously](#docs-reindex-task-api)
- [Reindex multiple indices sequentially](#docs-reindex-multiple-sequentially)
- [Reindex from multiple indices in a single request](#docs-reindex-multiple-sources)
- [Reindex with throttling](#docs-reindex-throttle)
- [Reindex with rethrottling](#docs-reindex-rethrottle)
- [Reindex with slicing](#docs-reindex-slice)

**Filter and transform documents**
- [Reindex selected documents with a query](#docs-reindex-select-query)
- [Reindex a limited number of documents with `max_docs`](#docs-reindex-select-max-docs)
- [Reindex selected fields](#docs-reindex-filter-source)
- [Reindex to change the name of a field](#docs-reindex-change-name)
- [Modify documents during reindexing](#reindex-scripts)
- [Extract a random subset of the source](#docs-reindex-api-subset)
- [Reindex daily indices](#docs-reindex-daily-indices)

**Route or send data elsewhere**
- [Reindex with custom routing](#docs-reindex-routing)
- [Reindex with an ingest pipeline](#reindex-with-an-ingest-pipeline)
- [Reindex from remote](#reindex-from-remote)
- [Reindex in {{cps}}](#reindex-cps)

**Troubleshooting**
- [Manage asynchronous reindex operations](#monitor-reindex-tasks)
- [Diagnose node failures](#diagnose-node-failures)
- [Version conflicts](#version-conflicts)

## Basic reindexing example

Use the Reindex API to copy all documents from one index to another.

```console
POST _reindex
{
  "source": {
    "index": "my-index-000001"
  },
  "dest": {
    "index": "my-new-index-000001"
  }
}
```
% TEST[setup:my_index_big]

<!--

```console-result
{
  "took" : 147,
  "timed_out": false,
  "created": 120,
  "updated": 0,
  "deleted": 0,
  "batches": 1,
  "version_conflicts": 0,
  "noops": 0,
  "retries": {
    "bulk": 0,
    "search": 0
  },
  "throttled_millis": 0,
  "requests_per_second": -1.0,
  "throttled_until_millis": 0,
  "total": 120,
  "failures" : [ ]
}
```
% TESTRESPONSE[s/"took" : 147/"took" : "$body.took"/]

-->

## Reindex asynchronously [docs-reindex-task-api]

If the request contains `wait_for_completion=false`, {{es}} performs some preflight checks, launches the request, and returns a `task` ID you can use to [manage](#monitor-reindex-tasks) the operation.

::::{note}
For long-running reindexes, prefer asynchronous requests. Synchronous requests keep the client waiting on the node that received the request and with a long-running request this will likely encounter transport-level timeouts. While the reindex will continue (after client timeout) as a task that's managed within the cluster, the client will not receive expected feedback as to ongoing status of completion.
::::

## Reindex multiple indices sequentially [docs-reindex-multiple-sequentially]

If you have many sources to reindex it is generally better to reindex them one at a time rather than using a glob pattern to pick up multiple sources.
That way you can resume the process if there are any errors by removing the partially completed source and starting over.
It also makes parallelizing the process straightforward: split the list of sources to reindex and run each list in parallel.

One-off bash scripts seem to work nicely for this:

```bash
for index in i1 i2 i3 i4 i5; do
  curl -HContent-Type:application/json -XPOST localhost:9200/_reindex?pretty -d'{
    "source": {
      "index": "'$index'"
    },
    "dest": {
      "index": "'$index'-reindexed"
    }
  }'
done
```
% NOTCONSOLE

## Reindex with throttling [docs-reindex-throttle]

Set `requests_per_second` to any positive decimal number (for example, `1.4`, `6`, or `1000`) to throttle the rate at which the reindex API issues batches of index operations.
Requests are throttled by padding each batch with a wait time.
To turn off throttling, set `requests_per_second` to `-1`.

The throttling is done by waiting between batches.
Set the underlying search keep-alive long enough that a slower batch does not expire the context before the next read.

:::::{admonition} Scroll query parameter versus PIT keep-alive

::::{applies-switch}

:::{applies-item} { "stack": "ga 9.5+", "serverless": "ga" }
Reindex reads the source with point-in-time pagination for local reindexes and for reindex from remote when the remote cluster is {{es}} 7.10 or later (so a PIT can be opened there). Use [`cluster.reindex.pit.keep_alive`](/reference/elasticsearch/configuration-reference/index-management-settings.md#reindex-settings) to change how long those contexts stay open. The top-level `scroll` parameter on the reindex request has no effect on that path.

Reindex from a remote cluster older than {{es}} 7.10 cannot use the PIT path and falls back to scroll. The `scroll` parameter then sets scroll keep-alive.
:::

:::{applies-item} { "stack": "ga 9.0-9.4" }
Reindex uses scroll-based pagination for local and remote sources. The `scroll` parameter sets scroll keep-alive.
:::

::::
:::::

The padding time is the difference between the batch size divided by the `requests_per_second` and the time spent writing.
By default, the batch size is `1000`, so if `requests_per_second` is set to `500`:

```txt
target_time = 1000 / 500 per second = 2 seconds
wait_time = target_time - write_time = 2 seconds - .5 seconds = 1.5 seconds
```

Since the batch is issued as a single `_bulk` request, large batch sizes cause {{es}} to create many requests and then wait for a while before starting the next set. This is "bursty" instead of "smooth".

## Reindex with rethrottling [docs-reindex-rethrottle]

The value of `requests_per_second` can be changed on a running reindex using the `_rethrottle` API. For example:

```console
POST _reindex/r1A2WoRbTwKZ516z6NEs5A:36619/_rethrottle?requests_per_second=-1
```

Use the `task` ID returned from the call to `POST _reindex` or find it using the [management](#monitor-reindex-tasks) APIs.

Like when setting it on the Reindex API, `requests_per_second` can be either `-1` to turn off throttling or any decimal number like `1.7` or `12` to throttle to that level.
Rethrottling that speeds up the query takes effect immediately, but rethrottling that slows down the query will take effect after completing the current batch.
This prevents the underlying search context used between batches from timing out.

The same `scroll` versus point-in-time keep-alive rules apply. Refer to the note under [Reindex with throttling](#docs-reindex-throttle).

## Reindex with slicing [docs-reindex-slice]

Reindex supports [sliced search](paginate-search-results.md#slice-scroll) to parallelize the reindexing process.
This parallelization can improve efficiency and provide a convenient way to break the request down into smaller parts.

::::{note}
Reindexing from remote clusters does not support manual or automatic slicing.
::::

### Reindex with manual slicing [docs-reindex-manual-slice]

Slice a reindex request manually by providing a slice id and total number of slices to each request:

```console
POST _reindex
{
  "source": {
    "index": "my-index-000001",
    "slice": {
      "id": 0,
      "max": 2
    }
  },
  "dest": {
    "index": "my-new-index-000001"
  }
}
POST _reindex
{
  "source": {
    "index": "my-index-000001",
    "slice": {
      "id": 1,
      "max": 2
    }
  },
  "dest": {
    "index": "my-new-index-000001"
  }
}
```
% TEST[setup:my_index_big]

You can verify this works by:

```console
GET _refresh
POST my-new-index-000001/_search?size=0&filter_path=hits.total
```
% TEST[continued]

which results in a sensible `total` like this one:

```console-result
{
  "hits": {
    "total" : {
        "value": 120,
        "relation": "eq"
    }
  }
}
```

### Reindex with automatic slicing [docs-reindex-automatic-slice]

You can also let the reindex API automatically parallelize using [sliced search](paginate-search-results.md#slice-scroll) to slice on `_id`.
Use `slices` to specify the number of slices to use:

```console
POST _reindex?slices=5&refresh
{
  "source": {
    "index": "my-index-000001"
  },
  "dest": {
    "index": "my-new-index-000001"
  }
}
```
% TEST[setup:my_index_big]

You can also verify this works by:

```console
POST my-new-index-000001/_search?size=0&filter_path=hits.total
```
% TEST[continued]

which results in a sensible `total` like this one:

```console-result
{
  "hits": {
    "total" : {
        "value": 120,
        "relation": "eq"
    }
  }
}
```

Setting `slices` to `auto` will let {{es}} choose the number of slices to use.
This setting will use one slice per shard, up to a certain limit.
If there are multiple sources, it will choose the number of slices based on the index or backing index with the smallest number of shards.

Adding `slices` to the reindex API automates the manual process used in the preceding section, creating sub-requests which means it has some quirks:

* {applies_to}`stack: ga` You can view these requests in the [task management APIs]({{es-apis}}group/endpoint-tasks). These sub-requests are "child" tasks of the task for the request with `slices`.
* Fetching the status of the task for the request with `slices` only contains the status of completed slices.
* These sub-requests are individually addressable for things like cancellation and rethrottling.
* Rethrottling the request with `slices` will rethrottle the unfinished sub-request proportionally.
* Canceling the request with `slices` will cancel each sub-request.
* Due to the nature of `slices` each sub-request won't get a perfectly even portion of the documents. All documents will be addressed, but some slices might be larger than others. Expect larger slices to have a more even distribution.
* Parameters like `requests_per_second` and `max_docs` on a request with `slices` are distributed proportionally to each sub-request. Combine that with the point above about distribution being uneven and you should conclude that using `max_docs` with `slices` might not result in exactly `max_docs` documents being reindexed.
* Each sub-request gets a slightly different snapshot of the source, though these are all taken at approximately the same time.

### Picking the number of slices [docs-reindex-picking-slices]

If slicing automatically, setting `slices` to `auto` will choose a reasonable number for most indices. If slicing manually or otherwise tuning automatic slicing, use these guidelines.

Query performance is most efficient when the number of `slices` is equal to the number of shards in the index. If that number is large (for example, 500), choose a lower number as too many `slices` will hurt performance. Setting `slices` higher than the number of shards generally does not improve efficiency and adds overhead.

Indexing performance scales linearly across available resources with the number of slices.

Whether query or indexing performance dominates the runtime depends on the documents being reindexed and cluster resources.

## Reindex with custom routing [docs-reindex-routing]

By default if the reindex API sees a document with routing then the routing is preserved unless it's changed by the script. You can set `routing` on the `dest` request to change this.
For example:

`keep`
:   Sets the routing on the bulk request sent for each match to the routing on the match. This is the default value.

`discard`
:   Sets the routing on the bulk request sent for each match to `null`.

`=<some text>`
:   Sets the routing on the bulk request sent for each match to all text after the `=`.

You can use the following request to copy all documents from the `source` with the company name `cat` into the `dest`  with routing set to `cat`:

```console
POST _reindex
{
  "source": {
    "index": "source",
    "query": {
      "match": {
        "company": "cat"
      }
    }
  },
  "dest": {
    "index": "dest",
    "routing": "=cat"
  }
}
```
% TEST[s/^/PUT source\n/]

By default the reindex API reads the source in batches of 1000 documents. The same batch size applies whether the run uses scroll-based or point-in-time pagination. You can change it with the `size` field in the `source` element:

```console
POST _reindex
{
  "source": {
    "index": "source",
    "size": 100
  },
  "dest": {
    "index": "dest",
    "routing": "=cat"
  }
}
```
% TEST[s/^/PUT source\n/]

::::{note}
{applies_to}`stack: preview 9.7` {applies_to}`serverless: preview` A [slice index](/reference/elasticsearch/index-settings/slice-indices.md) doesn't accept `routing`. Use `source._slice` to read one slice, and `dest._slice` or a script that sets `ctx._slice` to choose the destination slice. Between slice indices, each document keeps its slice when you set neither. Refer to [Reindex a slice index](/reference/elasticsearch/index-settings/slice-indices.md#slice-reindex).
::::

## Reindex with an ingest pipeline [reindex-with-an-ingest-pipeline]

Reindex can also use the [ingest pipelines](docs-content://manage-data/ingest/transform-enrich/ingest-pipelines.md) feature by specifying a `pipeline` like this:

```console
POST _reindex
{
  "source": {
    "index": "source"
  },
  "dest": {
    "index": "dest",
    "pipeline": "some_ingest_pipeline"
  }
}
```
% TEST[s/^/PUT source\n/]

## Reindex selected documents with a query [docs-reindex-select-query]

You can limit the documents by adding a query to the `source`. For example, the following request only copies documents with a `user.id` of `kimchy` into `my-new-index-000001`:

```console
POST _reindex
{
  "source": {
    "index": "my-index-000001",
    "query": {
      "term": {
        "user.id": "kimchy"
      }
    }
  },
  "dest": {
    "index": "my-new-index-000001"
  }
}
```
% TEST[setup:my_index]

## Reindex a limited number of documents with `max_docs` [docs-reindex-select-max-docs]

You can limit the number of processed documents by setting `max_docs`.
For example, this request copies a single document from `my-index-000001` to `my-new-index-000001`:

```console
POST _reindex
{
  "max_docs": 1,
  "source": {
    "index": "my-index-000001"
  },
  "dest": {
    "index": "my-new-index-000001"
  }
}
```
% TEST[setup:my_index]

## Reindex from multiple indices in a single request [docs-reindex-multiple-sources]

The `index` attribute in `source` can be a list, allowing you to copy from lots of sources in one request.
This will copy documents from the `my-index-000001` and `my-index-000002` indices:

```console
POST _reindex
{
  "source": {
    "index": ["my-index-000001", "my-index-000002"]
  },
  "dest": {
    "index": "my-new-index-000002"
  }
}
```
% TEST[setup:my_index]
% TEST[s/^/PUT my-index-000002\/_doc\/post1?refresh\n{"test": "foo"}\n/]

::::{note}
The reindex API makes no effort to handle ID collisions so the last document written will "win" but the order isn't usually predictable so it is not a good idea to rely on this behavior. Instead, make sure that IDs are unique using a script.
::::

## Reindex selected fields [docs-reindex-filter-source]

You can use source filtering to reindex a subset of the fields in the original documents.
For example, the following request only reindexes the `user.id` and `_doc` fields of each document:

```console
POST _reindex
{
  "source": {
    "index": "my-index-000001",
    "_source": ["user.id", "_doc"]
  },
  "dest": {
    "index": "my-new-index-000001"
  }
}
```
% TEST[setup:my_index]

## Reindex to change the name of a field [docs-reindex-change-name]

The reindex API can be used to build a copy of an index with renamed fields.
Say you create an index containing documents that look like this:

```console
POST my-index-000001/_doc/1?refresh
{
  "text": "words words",
  "flag": "foo"
}
```

If you don't like the name `flag` and want to replace it with `tag`, the reindex API can create the other index for you:

```console
POST _reindex
{
  "source": {
    "index": "my-index-000001"
  },
  "dest": {
    "index": "my-new-index-000001"
  },
  "script": {
    "source": "ctx._source.tag = ctx._source.remove(\"flag\")"
  }
}
```
% TEST[continued]

Now you can get the new document:

```console
GET my-new-index-000001/_doc/1
```
% TEST[continued]

The response is:

```console-result
{
  "found": true,
  "_id": "1",
  "_index": "my-new-index-000001",
  "_version": 1,
  "_seq_no": 44,
  "_primary_term": 1,
  "_source": {
    "text": "words words",
    "tag": "foo"
  }
}
```
% TESTRESPONSE[s/"_seq_no": \d+/"_seq_no" : $body._seq_no/ s/"_primary_term": 1/"_primary_term" : $body._primary_term/]

## Reindex daily indices [docs-reindex-daily-indices]

You can use the reindex API in combination with [Painless](/reference/scripting-languages/painless/painless.md) to reindex daily indices to apply a new template to the existing documents.

Assuming you have indices that contain documents like:

```console
PUT metricbeat-2016.05.30/_doc/1?refresh
{"system.cpu.idle.pct": 0.908}
PUT metricbeat-2016.05.31/_doc/1?refresh
{"system.cpu.idle.pct": 0.105}
```

The new template for the `metricbeat-*` indices is already loaded into {{es}}, but it applies only to the newly created indices. Painless can be used to reindex the existing documents and apply the new template.

The script below extracts the date from the index name and creates a new index with `-1` appended. All data from `metricbeat-2016.05.31` will be reindexed into `metricbeat-2016.05.31-1`.

```console
POST _reindex
{
  "source": {
    "index": "metricbeat-*"
  },
  "dest": {
    "index": "metricbeat"
  },
  "script": {
    "lang": "painless",
    "source": "ctx._index = 'metricbeat-' + (ctx._index.substring('metricbeat-'.length(), ctx._index.length())) + '-1'"
  }
}
```
% TEST[continued]

All documents from the previous metricbeat indices can now be found in the `*-1` indices.

```console
GET metricbeat-2016.05.30-1/_doc/1
GET metricbeat-2016.05.31-1/_doc/1
```
% TEST[continued]

The previous method can also be used in conjunction with [changing a field name](#docs-reindex-change-name) to load only the existing data into the new index and rename any fields if needed.

## Extract a random subset of the source [docs-reindex-api-subset]

The reindex API can be used to extract a random subset of the source for testing:

```console
POST _reindex
{
  "max_docs": 10,
  "source": {
    "index": "my-index-000001",
    "query": {
      "function_score" : {
        "random_score" : {},
        "min_score" : 0.9    <1>
      }
    }
  },
  "dest": {
    "index": "my-new-index-000001"
  }
}
```
% TEST[setup:my_index_big]

1. You might need to adjust the `min_score` depending on the relative amount of data extracted from source.

## Modify documents during reindexing [reindex-scripts]

Like `_update_by_query`, the reindex API supports a script that modifies the document.
Unlike `_update_by_query`, the script is allowed to modify the document's metadata.
This example bumps the version of the source document:

```console
POST _reindex
{
  "source": {
    "index": "my-index-000001"
  },
  "dest": {
    "index": "my-new-index-000001",
    "version_type": "external"
  },
  "script": {
    "source": "if (ctx._source.foo == 'bar') {ctx._version++; ctx._source.remove('foo')}",
    "lang": "painless"
  }
}
```
% TEST[setup:my_index]

As in `_update_by_query`, you can set `ctx.op` to change the operation that is run on the destination:

`noop`
:   Set `ctx.op = "noop"` if your script decides that the document doesn't have to be indexed in the destination. This no operation will be reported in the `noop` counter in the response body.

`delete`
:   Set `ctx.op = "delete"` if your script decides that the document must be deleted from the destination. The deletion will be reported in the `deleted` counter in the response body.

Setting `ctx.op` to anything other than `noop` or `delete` will result in an error. Similarly, modifying other fields in `ctx` besides `_id`, `_index`, `_version`, and `_routing` will also fail.

Be careful that you can change:

* `_id`
* `_index`
* `_version`
* `_routing`

Setting `_version` to `null` or clearing it from the `ctx` map is like not sending the version in an indexing request. It will cause the document to be overwritten in the destination regardless of the version on the target or the version type you use in the reindex API request.

## Reindex from remote [reindex-from-remote]
```{applies_to}
stack: ga
serverless: ga
```

Reindex supports reindexing from a remote {{es}} cluster:

```console
POST _reindex
{
  "source": {
    "remote": {
      "host": "<OTHER_HOST_URL>",
      "username": "user",
      "password": "pass"
    },
    "index": "my-index-000001",
    "query": {
      "match": {
        "test": "data"
      }
    }
  },
  "dest": {
    "index": "my-new-index-000001"
  }
}
```

The `host` parameter must contain a scheme, host, port (for example, `https://<OTHER_HOST_URL>:9200`), and optional path (for example, `https://<OTHER_HOST_URL>:9200/proxy`).

### Using basic auth [reindex-basic-auth]

To authenticate with the remote cluster using basic auth, set the `username` and `password` parameters, as in the preceding example.
Be sure to use `https` when using basic auth, or the password will be sent in plain text. There are a [range of settings](#reindex-ssl) available to configure the behavior of the `https` connection.

### Using an API key [reindex-api-key]

It is also possible (and encouraged) to authenticate with the remote cluster through the use of a valid API key:

::::{applies-switch}

:::{applies-item} { "stack": "ga 9.3+", "serverless": "ga" }
```console
POST _reindex
{
  "source": {
    "remote": {
      "host": "<OTHER_HOST_URL>",
      "api_key": "<API_KEY_VALUE>"
    },
    "index": "my-index-000001",
    "query": {
      "match": {
        "test": "data"
      }
    }
  },
  "dest": {
    "index": "my-new-index-000001"
  }
}
```
% TEST[setup:host]
% TEST[s/^/PUT my-index-000001\n/]
% TEST[s/"host": [^}]*,/"host": "http:\/\/\${host}",/]
% TEST[s/"headers": \{[^}]*\}/"username": "test_admin", "password": "x-pack-test-password"/]
:::

:::{applies-item} { "stack": "ga 9.0-9.2" }
```console
POST _reindex
{
  "source": {
    "remote": {
      "host": "<OTHER_HOST_URL>",
      "headers": {
        "Authorization": "<API_KEY_VALUE>"
      }
    },
    "index": "my-index-000001",
    "query": {
      "match": {
        "test": "data"
      }
    }
  },
  "dest": {
    "index": "my-new-index-000001"
  }
}
```
% TEST[setup:host]
% TEST[s/^/PUT my-index-000001\n/]
% TEST[s/"host": [^}]*,/"host": "http:\/\/\${host}",/]
% TEST[s/"headers": \{[^}]*\}/"username": "test_admin", "password": "x-pack-test-password"/]
:::

::::


Be sure to use `https` when using an API key, or it will be sent in plain text. There are a [range of settings](#reindex-ssl) available to configure the behavior of the `https` connection.

### Permitted remote hosts [reindex-remote-whitelist]

The remote hosts that you can use depend on whether you're using the versioned {{stack}} or {{serverless-short}}.

* In the versioned {{stack}}, remote hosts have to be explicitly allowed in elasticsearch.yml using the `reindex.remote.whitelist` property. It can be set to a comma-delimited list of allowed remote host and port combinations. Scheme is ignored; only the host and port are used. For example:

  ```
  reindex.remote.whitelist: ["otherhost:9200", "another:9200", "127.0.10.*:9200", "localhost:*"]
  ```

  The list of allowed hosts must be configured on any node that will coordinate the reindex.

* In {{serverless-full}}, all remote hosts in any {{ecloud}} region are allowed, including {{ech}} deployments and {{serverless-short}} projects.

### Compatibility [reindex-remote-compatibility]

This feature should work with remote clusters of any version of {{es}} you are likely to find. This should allow you to upgrade from any version of {{es}} to the current version by reindexing from a cluster of the old version.
::::{warning}
{{es}} does not support forward compatibility across major versions. For example, you cannot reindex from a 7.x cluster into a 6.x cluster.
::::
To enable queries sent to earlier versions of {{es}} the `query` parameter is sent directly to the remote host without validation or modification.

::::{note}
Reindexing from remote clusters does not support manual or automatic slicing.
::::

### Tuning parameters [reindex-remote-tuning]

Reindexing from a remote server uses an on-heap buffer that defaults to a maximum size of 100mb.
If the remote index includes very large documents you'll need to use a smaller batch size.
The following example sets the batch size to `10` which is very, very small.

```console
POST _reindex
{
  "source": {
    "remote": {
      "host": "<OTHER_HOST_URL>",
      ...
    },
    "index": "source",
    "size": 10,
    "query": {
      "match": {
        "test": "data"
      }
    }
  },
  "dest": {
    "index": "dest"
  }
}
```
% TEST[setup:host]
% TEST[s/^/PUT source\n/]
% TEST[s/"host": [^}]*,/"host": "http:\/\/\${host}",/]
% TEST[s/\.\.\./"username": "test_admin", "password": "x-pack-test-password"/]

It is also possible to set the socket read timeout on the remote connection with the `socket_timeout` field and the connection timeout with the `connect_timeout` field.
Both default to 30 seconds.
This example sets the socket read timeout to one minute and the connection timeout to 10 seconds:

```console
POST _reindex
{
  "source": {
    "remote": {
      "host": "<OTHER_HOST_URL>",
      ...,
      "socket_timeout": "1m",
      "connect_timeout": "10s"
    },
    "index": "source",
    "query": {
      "match": {
        "test": "data"
      }
    }
  },
  "dest": {
    "index": "dest"
  }
}
```
% TEST[setup:host]
% TEST[s/^/PUT source\n/]
% TEST[s/"host": [^}]*,/"host": "http:\/\/\${host}",/]
% TEST[s/\.\.\.,/"username": "test_admin", "password": "x-pack-test-password",/]

### Configuring SSL parameters [reindex-ssl]

Reindex from remote supports configurable SSL settings.
These must be specified in the `elasticsearch.yml` file, except for the secure settings, which you add in the {{es}} keystore.
You cannot configure SSL in the body of the reindex API request.
Refer to [Reindex settings](/reference/elasticsearch/configuration-reference/index-management-settings.md#reindex-settings).

## Reindex in {{cps}} [reindex-cps]
```{applies_to}
serverless: ga
```

When [{{cps}}](docs-content://explore-analyze/cross-project-search.md) is enabled, the [Reindex API](https://www.elastic.co/docs/api/doc/elasticsearch/v9/operation/operation-reindex) can pull documents from indices across linked {{serverless-short}} projects.
The `source.index` field resolves across the origin project and all its linked projects.
You can narrow the scope of the source using [project routing](docs-content://explore-analyze/cross-project-search/cross-project-search-project-routing.md) or [qualified index expressions](docs-content://explore-analyze/cross-project-search/cross-project-search-search.md#search-expressions).
Documents are always written to the destination index on the origin project.

There are two ways to use reindex to move data between {{serverless-short}} projects in {{cps-init}}:

* [**Reindex across linked projects**](#reindex-cps-linked): reindex from the origin project and its [linked projects](docs-content://deploy-manage/cross-project-search-config/cps-config-link-and-manage.md).
* [**Reindex from a remote project**](#reindex-cps-remote): reindex from another {{serverless-short}} project or an {{ech}} deployment by connecting over HTTP with `source.remote.host`.

### Reindex across linked projects [reindex-cps-linked]

When not using [`source.remote`](#reindex-cps-remote), the Reindex API pulls documents from the origin project and its linked projects:

* Only the origin project and projects [linked](docs-content://deploy-manage/cross-project-search-config/cps-config-link-and-manage.md) to it can be targeted.
* The `source.index` field resolves across the origin project and all linked projects.
* You can use `project_routing` in the `source` section to limit which projects are included.
* Qualified index expressions (for example, `project1:logs`) are supported.

The following request reindexes documents from the `logs` index, limiting the source to the linked project with alias `project1`:

```console
POST _reindex
{
  "source": {
    "project_routing": "_alias:project1",
    "index": "logs"
  },
  "dest": {
    "index": "new_index"
  }
}
```

### Reindex from a remote project [reindex-cps-remote]

When using `source.remote.host`, you can reindex from another {{serverless-short}} project or an {{ech}} deployment over HTTP.
By default, the reindex operation pulls documents only from the specified remote target.

If the remote target is a {{cps}}-enabled {{serverless-short}} project, the `source.index` field can also resolve across the remote project and all its linked projects. For this to work, the request must authenticate with an [{{ecloud}} API key](docs-content://deploy-manage/api-keys/elastic-cloud-api-keys.md) that has **Cloud, Elasticsearch, and Kibana API** access. An [{{es}} API key](docs-content://deploy-manage/api-keys/elasticsearch-api-keys.md) only provides access to the remote project itself, not its linked projects.

The following request reindexes documents from the `logs` index on a remote project. The source targets the `logs` index on the remote project and any of its linked projects, but not the `logs` index on the origin project (the project you sent the reindex request to):

```console
POST _reindex
{
  "source": {
    "remote": {
      "host": "https://my-remote-project.es.us-east-1.aws.elastic.cloud:443",
      "api_key": "<API_KEY>"
    },
    "index": "logs"
  },
  "dest": {
    "index": "new_index"
  }
}
```

You can add `project_routing` to the `source` section to limit which of the remote project's linked projects are included. The following request limits the reindex source to the remote project's origin project only:

```console
POST _reindex
{
  "source": {
    "remote": {
      "host": "https://my-remote-project.es.us-east-1.aws.elastic.cloud:443",
      "api_key": "<API_KEY>"
    },
    "project_routing": "_alias:_origin",
    "index": "logs"
  },
  "dest": {
    "index": "new_index"
  }
}
```

::::{note}
`project_routing` is only supported when the remote target is a {{serverless-short}} project. If you include `project_routing` in a request targeting a non-{{serverless-short}} deployment, the request returns an error.
::::

## Manage asynchronous reindex operations [monitor-reindex-tasks]

:::::{applies-switch}

::::{applies-item} { "stack": "ga 9.5+", "serverless": "ga" }
When run asynchronously with `wait_for_completion=false`, a reindex operation can be managed with the reindex management API, using the `task` ID returned from the `POST _reindex` call:
```console
GET _reindex/r1A2WoRbTwKZ516z6NEs5A:36619
```
% TEST[catch:missing]

:::{note}
 - If the `completed` field in the response to the `GET _reindex/<id>` call is `false` then the reindex is still running.
 - If the `completed` field is `true` and the `error` field is present then the reindex failed. Check the `error` object for details.
 - If the `completed` field is `true` and the `response` field is present then the reindex at least partially succeeded. Check the `failures` field in the `response` object to see if there were partial failures.
 - If this call returns a 404 (`NOT FOUND`), then {{es}} could not resolve a running or stored completed operation for that ID.

When a reindex fails, completes with failures in the response, or returns 404 and cannot be tracked further, partial data might have been written to the destination index.
:::

To view all currently running reindex operations:
```console
GET _reindex
```

To cancel a running reindex operation:
```console
POST _reindex/r1A2WoRbTwKZ516z6NEs5A:36619/_cancel
```
::::

::::{applies-item} { "stack": "ga 9.0-9.4" }
When run asynchronously with `wait_for_completion=false`, a reindex task can be managed with the task management API, using the `task` ID returned from the `POST _reindex` call:
```console
GET _tasks/r1A2WoRbTwKZ516z6NEs5A:36619
```
% TEST[catch:missing]

:::{note}
 - If the `completed` field in the response to the `GET _tasks/<task_id>` call is `false` then the reindex is still running.
 - If the `completed` field is `true` and the `error` field is present then the reindex failed. Check the `error` object for details.
 - If the `completed` field is `true` and the `response` field is present then the reindex at least partially succeeded. Check the `failures` field in the `response` object to see if there were partial failures.
 - If this call returns a 404 (`NOT FOUND`), then {{es}} could not resolve a running or stored completed task for that task ID.

When a reindex fails, completes with failures in the response, or returns 404 and cannot be tracked further, partial data might have been written to the destination index.
:::

To view all currently running reindex tasks (where this API is available):
```console
GET _tasks?actions=*reindex
```

To cancel a running reindex task (where this API is available):
```console
POST _tasks/r1A2WoRbTwKZ516z6NEs5A:36619/_cancel
```
If this API is not available, you can achieve a similar effect by deleting the
target index:
```console
DELETE dest
```
This will cause the reindex task to fail with a `index_not_found_exception`
error.
::::

:::::

## Diagnose node failures [diagnose-node-failures]

Node crashes can sometimes be caused by insufficient disk space. To check disk allocation across your cluster:
```console
GET _cat/allocation?v
```

## Version conflicts [version-conflicts]

By default, version conflicts stop the reindexing process.
To continue reindexing in the case of conflicts, set `conflicts` to `proceed`.
This might be necessary when retrying a failed reindex operation, as the destination index could be left in a partial state.

```console
POST _reindex
{
  "source": {
    "index": "my-index-000001"
  },
  "dest": {
    "index": "my-new-index-000001",
    "op_type": "create"
  },
  "conflicts": "proceed"
}
```
% TEST[setup:my_index]
