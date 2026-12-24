---
mapped_pages:
  - https://www.elastic.co/guide/en/elasticsearch/reference/current/circuit-breaker.html
applies_to:
  deployment:
    ess:
    self:
---

# Circuit breaker settings [circuit-breaker]

$$$circuit-breaker-description$$$
{{es}} contains multiple circuit breakers used to prevent operations from using an excessive amount of memory. Each breaker tracks the memory used by certain operations and specifies a limit for how much memory it may track. Additionally, there is a parent-level breaker that specifies the total amount of memory that may be tracked across all breakers.

When a circuit breaker reaches its limit, {{es}} will reject further operations. See [Circuit breaker errors](docs-content://troubleshoot/elasticsearch/circuit-breaker-errors.md) for information about errors raised by circuit breakers.

Circuit breakers do not track all memory usage in {{es}} and therefore provide only incomplete protection against excessive memory usage. If {{es}} uses too much memory then it may suffer from performance issues and nodes may even fail with an `OutOfMemoryError`. See [High JVM memory pressure](docs-content://troubleshoot/elasticsearch/high-jvm-memory-pressure.md) for help with troubleshooting high heap usage.

Except where noted otherwise, these settings can be dynamically updated on a live cluster with the [cluster-update-settings](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-cluster-put-settings) API.

For information about circuit breaker errors, see [Circuit breaker errors](docs-content://troubleshoot/elasticsearch/circuit-breaker-errors.md).


## Parent circuit breaker [parent-circuit-breaker]

The parent-level breaker can be configured with the following settings:

`indices.breaker.total.use_real_memory`
:   ([Static](docs-content://deploy-manage/stack-settings.md#static-cluster-setting)) Determines whether the parent breaker should take real memory usage into account (`true`) or only consider the amount that is reserved by child circuit breakers (`false`). Defaults to `true`.

$$$indices-breaker-total-limit$$$

`indices.breaker.total.limit` ![logo cloud](https://doc-icons.s3.us-east-2.amazonaws.com/logo_cloud.svg "Supported on Elastic Cloud Hosted")
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) Starting limit for overall parent breaker. Defaults to 70% of JVM heap if `indices.breaker.total.use_real_memory` is `false`. If `indices.breaker.total.use_real_memory` is `true`, defaults to 95% of the JVM heap.


## Field data circuit breaker [fielddata-circuit-breaker]

The field data circuit breaker estimates the heap memory required to load a field into the [field data cache](/reference/elasticsearch/configuration-reference/field-data-cache-settings.md). If loading the field would cause the cache to exceed a predefined memory limit, the circuit breaker stops the operation and returns an error.

$$$fielddata-circuit-breaker-limit$$$

`indices.breaker.fielddata.limit` ![logo cloud](https://doc-icons.s3.us-east-2.amazonaws.com/logo_cloud.svg "Supported on Elastic Cloud Hosted")
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) Limit for fielddata breaker. Defaults to 40% of JVM heap.

$$$fielddata-circuit-breaker-overhead$$$

`indices.breaker.fielddata.overhead` ![logo cloud](https://doc-icons.s3.us-east-2.amazonaws.com/logo_cloud.svg "Supported on Elastic Cloud Hosted")
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) A constant that all field data estimations are multiplied with to determine a final estimation. Defaults to `1.03`.


## Request circuit breaker [request-circuit-breaker]

The request circuit breaker allows Elasticsearch to prevent per-request data structures (for example, memory used for calculating aggregations during a request) from exceeding a certain amount of memory.

$$$request-breaker-limit$$$

`indices.breaker.request.limit` ![logo cloud](https://doc-icons.s3.us-east-2.amazonaws.com/logo_cloud.svg "Supported on Elastic Cloud Hosted")
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) Limit for request breaker, defaults to 60% of JVM heap.

$$$request-breaker-overhead$$$

`indices.breaker.request.overhead` ![logo cloud](https://doc-icons.s3.us-east-2.amazonaws.com/logo_cloud.svg "Supported on Elastic Cloud Hosted")
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) A constant that all request estimations are multiplied with to determine a final estimation. Defaults to `1`.


## In flight requests circuit breaker [in-flight-circuit-breaker]

The in flight requests circuit breaker allows Elasticsearch to limit the memory usage of all currently active incoming requests on transport or HTTP level from exceeding a certain amount of memory on a node. The memory usage is based on the content length of the request itself. This circuit breaker also considers that memory is not only needed for representing the raw request but also as a structured object which is reflected by default overhead.

`network.breaker.inflight_requests.limit`
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) Limit for in flight requests breaker, defaults to 100% of JVM heap. This means that it is bound by the limit configured for the parent circuit breaker.

`network.breaker.inflight_requests.overhead`
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) A constant that all in flight requests estimations are multiplied with to determine a final estimation. Defaults to 2.


## Script compilation circuit breaker [script-compilation-circuit-breaker]

Slightly different than the previous memory-based circuit breaker, the script compilation circuit breaker limits the number of inline script compilations within a period of time.

See the "prefer-parameters" section of the [scripting](docs-content://explore-analyze/scripting/modules-scripting-using.md) documentation for more information.

`script.max_compilations_rate`
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) Limit for the number of unique dynamic scripts within a certain interval that are allowed to be compiled. Defaults to `150/5m`, meaning 150 every 5 minutes.

If the cluster regularly hits the given `max_compilation_rate`, it’s possible the script cache is undersized, use [Nodes Stats](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-nodes-stats) to inspect the number of recent cache evictions, `script.cache_evictions_history` and compilations `script.compilations_history`.  If there are a large number of recent cache evictions or compilations, the script cache may be undersized, consider doubling the size of the script cache via the setting `script.cache.max_size`.


## Regex circuit breaker [regex-circuit-breaker]

Poorly written regular expressions can degrade cluster stability and performance. The regex circuit breaker limits the use and complexity of [regex in Painless scripts](/reference/scripting-languages/painless/painless-regexes.md).

$$$script-painless-regex-enabled$$$

`script.painless.regex.enabled` ![logo cloud](https://doc-icons.s3.us-east-2.amazonaws.com/logo_cloud.svg "Supported on Elastic Cloud Hosted")
:   ([Static](docs-content://deploy-manage/stack-settings.md#static-cluster-setting)) Enables regex in Painless scripts. Accepts:

    `limited` (Default)
    :   Enables regex but limits complexity using the [`script.painless.regex.limit-factor`](#script-painless-regex-limit-factor) cluster setting.

    `true`
    :   Enables regex with no complexity limits. Disables the regex circuit breaker.

    `false`
    :   Disables regex. Any Painless script containing a regular expression returns an error.


$$$script-painless-regex-limit-factor$$$

`script.painless.regex.limit-factor`
:   ([Static](docs-content://deploy-manage/stack-settings.md#static-cluster-setting)) Limits the number of characters a regular expression in a Painless script can consider. {{es}} calculates this limit by multiplying the setting value by the script input’s character length.

    For example, the input `foobarbaz` has a character length of `9`. If `script.painless.regex.limit-factor` is `6`, a regular expression on `foobarbaz` can consider up to 54 (9 * 6) characters. If the expression exceeds this limit, it triggers the regex circuit breaker and returns an error.

    {{es}} only applies this limit if [`script.painless.regex.enabled`](#script-painless-regex-enabled) is `limited`.


### Script allocation circuit breaker [script-allocation-circuit-breaker]

```{applies_to}
stack: experimental 9.5
serverless: unavailable
```

::::{warning}
This feature is experimental. It is not intended for production use and there are no guarantees around performance, scale, or stability in this release. It may be changed or removed in a future release.
::::

A Painless script that builds a large string, list, or array can exhaust the heap before any other breaker observes it. The script allocation circuit breaker estimates how many bytes a single script execution allocates and fails the execution once that running total exceeds a limit.

The estimate is heuristic. It is computed from the allocation sites {{es}} can size, so it approximates a script's allocation rather than measuring actual heap use, and it does not account for every allocation a script can cause. Treat it as a guard against runaway scripts, not as an exact accounting of memory.

The running total resets at the start of every script execution, so the limit applies per execution and not to the lifetime of a script. When the limit is exceeded, the script fails with an error that cannot be caught from Painless.

$$$script-painless-max-allocation-bytes$$$

`script.painless.max_allocation_bytes.context.<context>.limit`
:   ([Static](docs-content://deploy-manage/stack-settings.md#static-cluster-setting)) Maximum estimated bytes a single execution of a Painless script in the given [script context](/reference/scripting-languages/painless/painless-contexts.md) may allocate. Defaults to `-1b`, which disables tracking for that context.

    Accepts `-1b` to disable, or a size from `1b` to `1gb` to enable tracking at that limit. Any other value is rejected and the node fails to start.

    This is a per-node static setting. Set it in `elasticsearch.yml` and restart the node; it cannot be changed through the cluster settings API. Because it is a node setting, a node running a version that does not recognize the key fails to start if the key is present in its `elasticsearch.yml` — remove it before downgrading a node.

    When tracking is disabled, {{es}} emits no allocation-tracking instructions at all, so scripts compiled for that context are unaffected.


## EQL circuit breaker [circuit-breakers-page-eql]

When a [sequence](/reference/query-languages/eql/eql-syntax.md#eql-sequences) query is executed, the node handling the query needs to keep some structures in memory, which are needed by the algorithm implementing the sequence matching. When large amounts of data need to be processed, and/or a large amount of matched sequences is requested by the user (by setting the [size](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-eql-search) query param), the memory occupied by those structures could potentially exceed the available memory of the JVM. This would cause an `OutOfMemory` exception which would bring down the node.

To prevent this from happening, a special circuit breaker is used, which limits the memory allocation during the execution of a [sequence](/reference/query-languages/eql/eql-syntax.md#eql-sequences) query. When the breaker is triggered, an `org.elasticsearch.common.breaker.CircuitBreakingException` is thrown and a descriptive error message including `circuit_breaking_exception` is returned to the user.

This circuit breaker can be configured using the following settings:

`breaker.eql_sequence.limit`
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) The limit for circuit breaker used to restrict the memory utilisation during the execution of an EQL sequence query. This value is defined as a percentage of the JVM heap. Defaults to `50%`. If the [parent circuit breaker](#parent-circuit-breaker) is set to a value less than `50%`, this setting uses that value as its default instead.

`breaker.eql_sequence.overhead`
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) A constant that sequence query memory estimates are multiplied by to determine a final estimate. Defaults to `1`.

`breaker.eql_sequence.type`
:   ([Static](docs-content://deploy-manage/stack-settings.md#static-cluster-setting)) Circuit breaker type. Valid values are:

    `memory` (Default)
    :   The breaker limits memory usage for EQL sequence queries.

    `noop`
    :   Disables the breaker.

## Segment build circuit breaker [segment-build-circuit-breaker]
```{applies_to}
stack: preview 9.7
```
The segment build circuit breaker limits the memory that flushes and merges use while they build segment data structures for `bbq_disk` ASH vector fields. When a flush or merge can't reserve the memory it needs to build new structures, it reuses available existing structures instead of failing. This might reduce recall for subsequent searches.

This circuit breaker can be configured using the following settings:

`breaker.segment_build.limit`
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) Limit for the segment build breaker. This value is defined as a percentage of the JVM heap. Defaults to `30%`.

`breaker.segment_build.overhead`
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) A constant that all segment build estimations are multiplied with to determine a final estimation. Defaults to `1`.

`breaker.segment_build.type`
:   ([Static](docs-content://deploy-manage/stack-settings.md#static-cluster-setting)) Circuit breaker type. Valid values are:

    `memory` (Default)
    :   The breaker limits memory usage for segment builds.

    `noop`
    :   Disables the breaker.


## ES|QL circuit breaker [circuit-breakers-page-esql]

{{esql}} executes queries by building blocks of data (columns, aggregations, and other pipeline structures) in memory. When processing large datasets or running queries with high-cardinality aggregations, the memory used by these structures can grow significantly and potentially exceed the available JVM heap, which could cause an `OutOfMemoryError` and bring down the node.

To prevent this, {{esql}} uses the [request circuit breaker](#request-circuit-breaker), which limits memory allocation during query execution. There is no dedicated {{esql}} circuit breaker; {{esql}} shares the request breaker with other per-request operations such as aggregations. When the breaker is triggered, an `org.elasticsearch.common.breaker.CircuitBreakingException` is thrown and a descriptive error message including `circuit_breaking_exception` is returned to the user.

The request breaker settings (`indices.breaker.request.limit`, `indices.breaker.request.overhead`, and `indices.breaker.request.type`) are documented in the [Request circuit breaker](#request-circuit-breaker) section.



## {{ml-cap}} circuit breaker [circuit-breakers-page-model-inference]

`breaker.model_inference.limit`
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) The limit for the trained model circuit breaker. This value is defined as a percentage of the JVM heap. Defaults to `50%`. If the [parent circuit breaker](#parent-circuit-breaker) is set to a value less than `50%`, this setting uses that value as its default instead.

`breaker.model_inference.overhead`
:   ([Dynamic](docs-content://deploy-manage/stack-settings.md#dynamic-cluster-setting)) A constant that all trained model estimations are multiplied by to determine a final estimation. Defaults to `1`.

`breaker.model_inference.type`
:   ([Static](docs-content://deploy-manage/stack-settings.md#static-cluster-setting)) The underlying type of the circuit breaker. There are two valid options: `noop` and `memory`. `noop` means the circuit breaker does nothing to prevent too much memory usage. `memory` means the circuit breaker tracks the memory used by trained models and can potentially break and prevent `OutOfMemory` errors. The default value is `memory`.


## Synonym circuit breaker [circuit-breakers-page-synonym]

```{applies_to}
stack: ga 9.4
serverless: ga
```

The [`synonym`](/reference/text-analysis/analysis-synonym-tokenfilter.md) and [`synonym_graph`](/reference/text-analysis/analysis-synonym-graph-tokenfilter.md) token filters check real heap memory usage when building the synonyms map, to prevent large synonym sets from causing out-of-memory errors. This check uses the [parent circuit breaker](#parent-circuit-breaker), which trips when memory usage exceeds the `indices.breaker.total.limit` threshold (defaults to 95% of JVM heap when `indices.breaker.total.use_real_memory` is `true`).

The threshold is configurable using the [parent circuit breaker settings](#parent-circuit-breaker). {applies_to}`serverless: unavailable`

For details on behavior when the circuit breaker trips, refer to the [synonym token filter](/reference/text-analysis/analysis-synonym-tokenfilter.md#synonym-tokenizer-circuit-breaker) and [synonym graph token filter](/reference/text-analysis/analysis-synonym-graph-tokenfilter.md#synonym-graph-tokenizer-circuit-breaker) documentation.

