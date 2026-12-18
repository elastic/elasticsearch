---
navigation_title: "Elasticsearch"
mapped_pages:
  - https://www.elastic.co/guide/en/elasticsearch/reference/current/es-release-notes.html
---

# Elasticsearch release notes [elasticsearch-release-notes]

Review the changes, fixes, and more in each version of Elasticsearch.

To check for security updates, go to [Security announcements for the Elastic stack](https://discuss.elastic.co/c/announcements/security-announcements/31).

% Release notes include only features, enhancements, and fixes. Add breaking changes, deprecations, and known issues to the applicable release notes sections.

% ## version.next [elasticsearch-next-release-notes]

% ### Features and enhancements [elasticsearch-next-features-enhancements]
% *

% ### Fixes [elasticsearch-next-fixes]
% *

## 9.5.9 [elasticsearch-9.5.9-release-notes]
```{applies_to}
stack: ga 9.5.9
```

### Features and enhancements [elasticsearch-9.5.9-features-enhancements]

ES|QL:
* Upgrade parquet-hadoop-bundle to 1.18.2 [#169700](https://github.com/elastic/elasticsearch/pull/169700)

Machine Learning:
* Add EuroBERT and Jina v5 ops to graph validation allowlist [#3015](https://github.com/elastic/ml-cpp/pull/3015)
* Better error handling regarding quantiles state documents [#2894](https://github.com/elastic/ml-cpp/pull/2894)
* Better handling of invalid JSON state documents [#2895](https://github.com/elastic/ml-cpp/pull/2895)
* Better messaging regarding OOM process termination [#2841](https://github.com/elastic/ml-cpp/pull/2841)
* Downgrade log severity for a batch of recoverable errors [#2889](https://github.com/elastic/ml-cpp/pull/2889)
* Harden pytorch_inference with TorchScript model graph validation [#3008](https://github.com/elastic/ml-cpp/pull/3008) (issue: [#2890](https://github.com/elastic/ml-cpp/issues/2890))
* Improve adherence to memory limits for the bucket gatherer [#2848](https://github.com/elastic/ml-cpp/pull/2848)
* Report the actual memory usage of the autodetect process [#2846](https://github.com/elastic/ml-cpp/pull/2846)
* Update the PyTorch library to version 2.7.1 [#2863](https://github.com/elastic/ml-cpp/pull/2863)

SQL:
* Upgrade JLine to 3.30.17 in the CLI [#167318](https://github.com/elastic/elasticsearch/pull/167318)


### Fixes [elasticsearch-9.5.9-fixes]

Authentication:
* Release native memory of `Inflater` and `Deflater` promptly in SAML redirect handling [#169909](https://github.com/elastic/elasticsearch/pull/169909)

Codec:
* Memory-map the doc values skip files [#168029](https://github.com/elastic/elasticsearch/pull/168029)

Columnar:
* Fix(fielddata): size array order scratch by retained values [#168849](https://github.com/elastic/elasticsearch/pull/168849)

Distributed:
* Do not render source maps in generation errors [#168852](https://github.com/elastic/elasticsearch/pull/168852)

ES|QL:
* Fix LOOKUP JOIN on keyword keys without terms [#165789](https://github.com/elastic/elasticsearch/pull/165789) (issue: [#152545](https://github.com/elastic/elasticsearch/issues/152545))
* Fix dateline-crossing BBOX in ST_SIMPLIFY, ST_BUFFER and other spatial functions [#168928](https://github.com/elastic/elasticsearch/pull/168928)
* Reject a non-positive `esql.values_loading_jumbo_size` [#169071](https://github.com/elastic/elasticsearch/pull/169071) (issues: [#169019](https://github.com/elastic/elasticsearch/issues/169019), [#169020](https://github.com/elastic/elasticsearch/issues/169020))

Engine:
* Release resources if engine construction fails [#168802](https://github.com/elastic/elasticsearch/pull/168802) (issue: [#164538](https://github.com/elastic/elasticsearch/issues/164538))

Inference:
* [Inference API] Accept explicit null optional fields in OpenAI chat completion chunks [#161184](https://github.com/elastic/elasticsearch/pull/161184)
* [Inference API] Stop sending hardcoded `"n": 1` in chat completion requests [#170850](https://github.com/elastic/elasticsearch/pull/170850)

Infra/Core:
* Return read-only view from System.getProperties() [#166961](https://github.com/elastic/elasticsearch/pull/166961)

Infra/Logging:
* Stop deprecation indexing from hanging node close [#164880](https://github.com/elastic/elasticsearch/pull/164880)

Machine Learning:
* Detect level changes which coincide with detecting new seasonality [#3209](https://github.com/elastic/ml-cpp/pull/3209) (issue: [#2730](https://github.com/elastic/ml-cpp/issues/2730))
* Fail closed on incomplete `TorchScript` pre-load state-hook scan [#3149](https://github.com/elastic/ml-cpp/pull/3149)
* Fail gracefully when restoring a categorizer with an out-of-range token ID [#3143](https://github.com/elastic/ml-cpp/pull/3143)
* Fix flaky CIoManagerTest/testFileIoGood test [#3017](https://github.com/elastic/ml-cpp/pull/3017)
* Fix flaky concurrent LFU cache count invariant under lock timeouts [#3090](https://github.com/elastic/ml-cpp/pull/3090)
* Fix out of bounds write in CQuantileSketch::reduceWithSuppliedCosts [#3330](https://github.com/elastic/ml-cpp/pull/3330)
* Keep writing anomaly detection result input fields that are under `event.*` [#170540](https://github.com/elastic/elasticsearch/pull/170540) (issue: [#170539](https://github.com/elastic/elasticsearch/issues/170539))
* Learn a linear trend at long bucket spans [#3210](https://github.com/elastic/ml-cpp/pull/3210) (issue: [#2740](https://github.com/elastic/ml-cpp/issues/2740))
* Mark ML controller non-dumpable before accepting commands [#3081](https://github.com/elastic/ml-cpp/pull/3081)
* Reject TorchScript custom state hooks before load and forbid inductor::_reinterpret_tensor [#3078](https://github.com/elastic/ml-cpp/pull/3078)
* Reject non-native ABIs in ML seccomp filter (socketcall/getuid collision) [#3080](https://github.com/elastic/ml-cpp/pull/3080)
* Stabilize uncertain trend forecasts [#3189](https://github.com/elastic/ml-cpp/pull/3189) (issue: [#2772](https://github.com/elastic/ml-cpp/issues/2772))

Mapping:
* Fix intervals prefix on `index_prefixes` fields: count chars, not bytes, expand prefixes longer than `max_chars` up to the max clause count instead of 128, and match prefixes shorter than `min_chars` correctly [#169503](https://github.com/elastic/elasticsearch/pull/169503) (issues: [#169376](https://github.com/elastic/elasticsearch/issues/169376), [#169498](https://github.com/elastic/elasticsearch/issues/169498))

Search:
* Fix knn filters on nested vectors that returned no hits or the wrong hits [#162962](https://github.com/elastic/elasticsearch/pull/162962) (issue: [#162694](https://github.com/elastic/elasticsearch/issues/162694))

Searchable Snapshots:
* Fix dropped searchable snapshot cache evictions [#169322](https://github.com/elastic/elasticsearch/pull/169322) (issue: [#164203](https://github.com/elastic/elasticsearch/issues/164203))
* Fix duplicated/dropped buffers in Azure uploads [#159805](https://github.com/elastic/elasticsearch/pull/159805)

Security:
* Audit X-Forwarded-For when audit is enabled at runtime [#169505](https://github.com/elastic/elasticsearch/pull/169505) (issue: [#168473](https://github.com/elastic/elasticsearch/issues/168473))
* Create the cluster state encryption key only once every node can persist it [#167657](https://github.com/elastic/elasticsearch/pull/167657)
* Report dynamic audit setting in security usage [#169506](https://github.com/elastic/elasticsearch/pull/169506)
* [Encryption] Remove nodes that cannot persist the encryption key [#168548](https://github.com/elastic/elasticsearch/pull/168548)



## 9.5.8 [elasticsearch-9.5.8-release-notes]

### Features and enhancements [elasticsearch-9.5.8-features-enhancements]

ES|QL:
* Approximate `ts_info` [#163615](https://github.com/elastic/elasticsearch/pull/163615)
* Emit `TS_INFO` output in bounded pages [#164940](https://github.com/elastic/elasticsearch/pull/164940)
* Emit `TS_INFO` rows early on data nodes [#164932](https://github.com/elastic/elasticsearch/pull/164932)
* Fix TS_INFO and METRICS_INFO memory accounting [#164470](https://github.com/elastic/elasticsearch/pull/164470)
* Read METRICS_INFO fields from doc values [#163934](https://github.com/elastic/elasticsearch/pull/163934)
* Use METRICS_INFO instead TS_INFO when possible [#164881](https://github.com/elastic/elasticsearch/pull/164881)

Infra/Metrics:
* Upgrade `OpenTelemetry` to 1.67.0 [#164025](https://github.com/elastic/elasticsearch/pull/164025)

Search:
* Group fixed-width `any_of` alternatives in intervals queries to avoid expanding them into a cross product [#168246](https://github.com/elastic/elasticsearch/pull/168246)

Security:
* Bump Guava dependency [#161676](https://github.com/elastic/elasticsearch/pull/161676)

TSDB:
* Bisect the scans in synthetic `_id` lookups [#158562](https://github.com/elastic/elasticsearch/pull/158562)


### Fixes [elasticsearch-9.5.8-fixes]

Analysis:
* Split `min_hash` param checks by definition source [#166474](https://github.com/elastic/elasticsearch/pull/166474) (issue: [#165986](https://github.com/elastic/elasticsearch/issues/165986))

Authorization:
* Authorize rollover and resize aliases. A rollover with an explicit new index now needs the create_index privilege on it. A rollover or resize with aliases in the request body now also needs alias management privileges on the aliases, on the rollover target or resize target, and on an explicit new index, and the caller must not have more permissions on an alias than on the target [#168110](https://github.com/elastic/elasticsearch/pull/168110)

CCS:
* Fix CB leak in `_msearch` local request part [#168482](https://github.com/elastic/elasticsearch/pull/168482) (issue: [#168474](https://github.com/elastic/elasticsearch/issues/168474))

CRUD:
* Don't keep the update source map during the bulk [#168207](https://github.com/elastic/elasticsearch/pull/168207)

Cluster Coordination:
* Detect re-election without no-master state [#166747](https://github.com/elastic/elasticsearch/pull/166747) (issue: [#166596](https://github.com/elastic/elasticsearch/issues/166596))

Columnar:
* Fix(flattened): fix root aggregations in columnar modes [#166205](https://github.com/elastic/elasticsearch/pull/166205) (issue: [#166199](https://github.com/elastic/elasticsearch/issues/166199))

Distributed:
* Fix `tryReadUtf8StringFromBytes` fast-path [#168657](https://github.com/elastic/elasticsearch/pull/168657)

EQL:
* Fix EQL responses dropping `fields` after search hits are released [#166958](https://github.com/elastic/elasticsearch/pull/166958)

ES|QL:
* Close evaluator when `EvalOperator` breaker trips [#166926](https://github.com/elastic/elasticsearch/pull/166926) (issue: [#166925](https://github.com/elastic/elasticsearch/issues/166925))
* Compile the ignored source filter lazily [#168268](https://github.com/elastic/elasticsearch/pull/168268) (issue: [#166776](https://github.com/elastic/elasticsearch/issues/166776))
* Dedup info commands' series per shard [#163965](https://github.com/elastic/elasticsearch/pull/163965)
* Fail cancelled queries with the cancellation [#168800](https://github.com/elastic/elasticsearch/pull/168800) (issue: [#167058](https://github.com/elastic/elasticsearch/issues/167058))
* Fix NPE in case-insensitive equals rewrite on null-folding operand [#166887](https://github.com/elastic/elasticsearch/pull/166887) (issue: [#166709](https://github.com/elastic/elasticsearch/issues/166709))
* Fix `EMBEDDING` server error when passing non-constant arguments [#167117](https://github.com/elastic/elasticsearch/pull/167117) (issue: [#163057](https://github.com/elastic/elasticsearch/issues/163057))
* Fix a lost wake-up in `AsyncOperator` [#166959](https://github.com/elastic/elasticsearch/pull/166959)
* Fix index count of partially unmapped types [#167512](https://github.com/elastic/elasticsearch/pull/167512)
* Fix multi-valued shapes in ST_SIMPLIFY and ST_BUFFER [#168753](https://github.com/elastic/elasticsearch/pull/168753)
* Keep and validate the other arguments of TO_LONG, TO_INTEGER and TO_IP on union types [#167494](https://github.com/elastic/elasticsearch/pull/167494)
* Keep left columns when INLINE STATS folds [#168503](https://github.com/elastic/elasticsearch/pull/168503) (issue: [#161123](https://github.com/elastic/elasticsearch/issues/161123))
* Make delta() independent of partial-state merge order [#162471](https://github.com/elastic/elasticsearch/pull/162471) (issues: [#163280](https://github.com/elastic/elasticsearch/issues/163280), [#159710](https://github.com/elastic/elasticsearch/issues/159710), [#162319](https://github.com/elastic/elasticsearch/issues/162319), [#163279](https://github.com/elastic/elasticsearch/issues/163279))
* Report hidden indices that a wildcard exclusion such as -* does not exclude, instead of returning an empty result [#168068](https://github.com/elastic/elasticsearch/pull/168068)
* Reserve memory for a single-value string block before copying it [#167155](https://github.com/elastic/elasticsearch/pull/167155)
* Resolve a reference to a repeated STATS grouping alias to the last grouping of that name, also when that grouping is an unmapped field [#166786](https://github.com/elastic/elasticsearch/pull/166786) (issue: [#165753](https://github.com/elastic/elasticsearch/issues/165753))
* Return empty when exclusions cancel every concrete index in FROM, such as `FROM x,-x` and `FROM nomatch*,-x` [#167474](https://github.com/elastic/elasticsearch/pull/167474) (issue: [#147862](https://github.com/elastic/elasticsearch/issues/147862))

Infra/Core:
* Tighten process start entitlement checks [#166521](https://github.com/elastic/elasticsearch/pull/166521)

Ingest Node:
* Make ip_location/geoip location map mutable [#166696](https://github.com/elastic/elasticsearch/pull/166696)

Machine Learning:
* Fix adaptive allocations stuck at 0 with min >= 1 [#166647](https://github.com/elastic/elasticsearch/pull/166647) (issue: [#166510](https://github.com/elastic/elasticsearch/issues/166510))
* Handle unwrapped stream size error when inflating models [#167847](https://github.com/elastic/elasticsearch/pull/167847) (issue: [#159563](https://github.com/elastic/elasticsearch/issues/159563))
* Keep adaptive allocations idle time across master failover [#166673](https://github.com/elastic/elasticsearch/pull/166673) (issue: [#165057](https://github.com/elastic/elasticsearch/issues/165057))
* Learn a linear trend at long bucket spans [#3210](https://github.com/elastic/ml-cpp/pull/3210) (issue: [#2740](https://github.com/elastic/ml-cpp/issues/2740))
* Setting 3 max retry rounds for downloading models in `ModelLoaderUtils` [#167041](https://github.com/elastic/elasticsearch/pull/167041)
* Skip index verification for datafeeds with no local indices [#166544](https://github.com/elastic/elasticsearch/pull/166544)

Mapping:
* Correct error message when trying to run queries against archive index points-based fields (numeric, geo_point, date) that have no `doc_values` [#166841](https://github.com/elastic/elasticsearch/pull/166841) (issue: [#166769](https://github.com/elastic/elasticsearch/issues/166769))

Reindex:
* Preserve concurrency checks for scripted deletes in update-by-query [#167709](https://github.com/elastic/elasticsearch/pull/167709) (issue: [#167384](https://github.com/elastic/elasticsearch/issues/167384))

Search:
* Avoid shard-level pruning for `SortMode.SUM` [#168131](https://github.com/elastic/elasticsearch/pull/168131)
* Break kNN top-k score ties by internal Lucene doc ID [#166716](https://github.com/elastic/elasticsearch/pull/166716)
* Compare normalized sort fields in `BottomSortValuesCollector` [#168051](https://github.com/elastic/elasticsearch/pull/168051)
* Correctly match fuzzy transpositions against wildcard fields [#168451](https://github.com/elastic/elasticsearch/pull/168451)
* Fix `t_test` losing values of sample b when used as a sub-aggregation [#166666](https://github.com/elastic/elasticsearch/pull/166666) (issue: [#164886](https://github.com/elastic/elasticsearch/issues/164886))
* Fix final reduce when batched node responses have no aggregations [#167044](https://github.com/elastic/elasticsearch/pull/167044) (issue: [#165747](https://github.com/elastic/elasticsearch/issues/165747))
* Preserve early termination when merging batched search results [#165874](https://github.com/elastic/elasticsearch/pull/165874)
* Record `can_match` bytes before next search phase [#169045](https://github.com/elastic/elasticsearch/pull/169045) (issue: [#168647](https://github.com/elastic/elasticsearch/issues/168647))
* Skip fetch-phase re-scoring in linear retriever [#166361](https://github.com/elastic/elasticsearch/pull/166361) (issue: [#164391](https://github.com/elastic/elasticsearch/issues/164391))

Security:
* Fix audit URI parsing when # precedes ? [#166774](https://github.com/elastic/elasticsearch/pull/166774)

Snapshot/Restore:
* Fail aborted shard clones after master failover [#165959](https://github.com/elastic/elasticsearch/pull/165959)

TSDB:
* Fix EARLIEST in TS queries [#166557](https://github.com/elastic/elasticsearch/pull/166557)
* Update TSDB time series range immediately when elected master [#167005](https://github.com/elastic/elasticsearch/pull/167005)

Transform:
* Persist stop at checkpoint requests made while the transform is indexing [#167913](https://github.com/elastic/elasticsearch/pull/167913) (issues: [#153770](https://github.com/elastic/elasticsearch/issues/153770), [#161096](https://github.com/elastic/elasticsearch/issues/161096))
* Skip index resolution when there are no local indices [#166706](https://github.com/elastic/elasticsearch/pull/166706)

Vector Search:
* Handle query vectors generated by multi-page PDFs [#168472](https://github.com/elastic/elasticsearch/pull/168472)
* Keep best overspill score in IVF leaf dedup [#166366](https://github.com/elastic/elasticsearch/pull/166366) (issue: [#164853](https://github.com/elastic/elasticsearch/issues/164853))
* Only prune IVF kNN candidates scoring below another segment's min competitive score [#166949](https://github.com/elastic/elasticsearch/pull/166949)
* Propagate abort signal to DiskBBQ merges [#168133](https://github.com/elastic/elasticsearch/pull/168133) (issue: [#166472](https://github.com/elastic/elasticsearch/issues/166472))



## 9.6.0 [elasticsearch-9.6.0-release-notes]

### Highlights [elasticsearch-9.6.0-highlights]

::::{dropdown} `match_phrase` can now operate on runtime expressions
The `match_phrase` function can now work with runtime expressions; it
no longer needs to be pushed down as a Lucene query to the shard. When
matching on a runtime expression, the function is evaluated on-the-fly for
each row: a `text` expression is analyzed and matches when all query terms
appear in order at consecutive positions, while a `keyword` expression
must equal the query string exactly, preserving the term query semantics
of `match_phrase` on a mapped keyword field.

This functionality is in technical preview and may be changed or removed
in a future release.
::::

::::{dropdown} Query `flattened` fields in ES|QL
ES|QL can now read [`flattened`](https://www.elastic.co/docs/reference/elasticsearch/mapping-reference/flattened) fields and pull out their sub-fields with the [`FIELD_EXTRACT`](https://www.elastic.co/docs/reference/query-languages/esql/functions-operators/string-functions/field_extract) function, which is now generally available.
A `flattened` field stores an entire object as a single field — handy for data with a large or unpredictable set of keys, such as OpenTelemetry attributes. Previously those values were opaque to ES|QL. Now you can extract any leaf value by key and use it like any other keyword column: filter, sort, `STATS`, `LOOKUP JOIN`, `ENRICH`, and more.
See [ES|QL and flattened fields](https://www.elastic.co/docs/reference/query-languages/esql/esql-flattened-fields) to get started.

Read more about these changes in the [Schema on read in Elasticsearch](https://www.elastic.co/search-labs/blog/schema-on-read-esql-json-keys) {{es-labs}} blog.
::::

::::{dropdown} Metric exemplars can now be ingested via OTLP and Prometheus remote write
Elasticsearch now stores metric exemplars sent through the OTLP metrics endpoint
and the Prometheus remote write endpoint. Exemplars are indexed into dedicated
`exemplars-*` data streams (`exemplars-*.otel-*` and `exemplars-*.prometheus-*`)
that share the dimensions of the corresponding metrics data streams, so an
exemplar can be correlated with the series it belongs to.

Ingestion is enabled by default and can be turned off with the dynamic cluster
setting `xpack.metrics.exemplars.enabled`. API keys used for ingestion need
`create_doc` and `auto_configure` on `exemplars-*`.
::::

::::{dropdown} ES|QL Data Federation is enabled by default in technical preview
[{{esql}} Data Federation](/reference/query-languages/esql/esql-data-federation.md)
is now enabled by default in technical preview.
To turn it off, set `esql.federation.enabled` to `false`. It requires an
Enterprise or trial license.

Read more about these changes in the {{es-labs}} [ES|QL Data Federation](https://www.elastic.co/search-labs/blog/esql-data-federation-query-s3-elasticsearch) and [How to query Amazon S3 from Elasticsearch with ES|QL](https://www.elastic.co/search-labs/blog/query-parquet-ndjson-csv-s3-esql) blogs.
::::

### Features and enhancements [elasticsearch-9.6.0-features-enhancements]

Allocation:
* Add a per-shard search lane requirement to cluster info [#156898](https://github.com/elastic/elasticsearch/pull/156898)

Analysis:
* Node-level analyzer cache and sharing-key plumbing [#151755](https://github.com/elastic/elasticsearch/pull/151755)

Audit:
* Bound audit log request body rendering by the configured size limit [#157958](https://github.com/elastic/elasticsearch/pull/157958)

Authentication:
* Add truststore hot-reload to `PkiRealm` [#160416](https://github.com/elastic/elasticsearch/pull/160416)
* Expose certificate fingerprints in PKI role mappings [#156144](https://github.com/elastic/elasticsearch/pull/156144)
* Fork API key hash computation only when expensive hash algorithm is used [#141348](https://github.com/elastic/elasticsearch/pull/141348)
* Report REST API key usage stats [#158854](https://github.com/elastic/elasticsearch/pull/158854)
* Return 503 for API key auth when the security index is unavailable [#157722](https://github.com/elastic/elasticsearch/pull/157722)
* Upgrade OpenSAML to 5.2.3 [#157738](https://github.com/elastic/elasticsearch/pull/157738)

Authorization:
* Add built-in roles for the service accounts of AlertZero workers in Kibana [#161436](https://github.com/elastic/elasticsearch/pull/161436)
* Grant ES|QL view read to viewer and editor roles [#157049](https://github.com/elastic/elasticsearch/pull/157049)
* Grant Manage investigations on every `AlertZero` worker reserved role [#163467](https://github.com/elastic/elasticsearch/pull/163467)
* Grant Nightshift source view read privileges implicitly per space [#161500](https://github.com/elastic/elasticsearch/pull/161500)
* Grant `kibana_system` access to Context Engine signals indices [#156273](https://github.com/elastic/elasticsearch/pull/156273)
* Grant `kibana_system` read-only access to service accounts [#162038](https://github.com/elastic/elasticsearch/pull/162038)
* Grant apm event write privilege to fleet-server role [#155890](https://github.com/elastic/elasticsearch/pull/155890)
* Grant built-in viewer/editor access to solution-neutral Entity Store v2 indices [#156478](https://github.com/elastic/elasticsearch/pull/156478)
* Grant threat intel indicator aliases to `viewer`, `editor`, and `kibana_system` [#157831](https://github.com/elastic/elasticsearch/pull/157831)
* Let the AlertZero Alert Triage role use its triage decisions index [#165170](https://github.com/elastic/elasticsearch/pull/165170)
* Let the AlertZero Attack Discovery role tag and acknowledge detection alerts [#162507](https://github.com/elastic/elasticsearch/pull/162507)
* Let the AlertZero Attack Discovery role use its attack fingerprint index [#162993](https://github.com/elastic/elasticsearch/pull/162993)

Codec:
* Copy single valued binary DV blocks verbatim at merge time [#159493](https://github.com/elastic/elasticsearch/pull/159493)
* Track `DocValuesSkipper` usage in field usage API [#161426](https://github.com/elastic/elasticsearch/pull/161426) (issue: [#161287](https://github.com/elastic/elasticsearch/issues/161287))

Columnar:
* Add simdjson-backed JSON parsing for ESCF bulk encoding [#157986](https://github.com/elastic/elasticsearch/pull/157986)
* Keep `query_string` leniency in columnar mode [#158872](https://github.com/elastic/elasticsearch/pull/158872)
* Use the columnar doc values format by default in columnar index modes [#161944](https://github.com/elastic/elasticsearch/pull/161944) (issues: [#161603](https://github.com/elastic/elasticsearch/issues/161603), [#161604](https://github.com/elastic/elasticsearch/issues/161604), [#162250](https://github.com/elastic/elasticsearch/issues/162250), [#162282](https://github.com/elastic/elasticsearch/issues/162282))

Data streams:
* Configure failure store indices to use `auto-expand: 0-1` [#150272](https://github.com/elastic/elasticsearch/pull/150272) (issue: [#150259](https://github.com/elastic/elasticsearch/issues/150259))
* DLM Frozen Health Indicator - Health Cache Publishing [#158278](https://github.com/elastic/elasticsearch/pull/158278)
* DLM Frozen Health Indicator - Health Indicator [#158279](https://github.com/elastic/elasticsearch/pull/158279)
* Expose the timestamp tail merging completed in the DLM explain [#161512](https://github.com/elastic/elasticsearch/pull/161512)
* Extend DLM Explain Endpoint With frozen tier progress formation [#153624](https://github.com/elastic/elasticsearch/pull/153624)

Distributed:
* Introduce per-Azure-client `max_connection` parameter [#155877](https://github.com/elastic/elasticsearch/pull/155877)
* Lazy CC header materialization in VBCC [#156323](https://github.com/elastic/elasticsearch/pull/156323)
* Name snapshots blocking index delete and close [#155978](https://github.com/elastic/elasticsearch/pull/155978)
* Selectively enable `MADV_RANDOM` on the stateless indexing tier for stored fields [#156396](https://github.com/elastic/elasticsearch/pull/156396)

Downsampling:
* Store downsampling reset data points by field name [#156373](https://github.com/elastic/elasticsearch/pull/156373)

ES|QL:
* Abort leftover S3 GETs on close [#160942](https://github.com/elastic/elasticsearch/pull/160942)
* Abort leftover object-store I/O [#158258](https://github.com/elastic/elasticsearch/pull/158258)
* Abort siblings on expired reads [#159803](https://github.com/elastic/elasticsearch/pull/159803)
* Accept dotted and empty Hive values [#160141](https://github.com/elastic/elasticsearch/pull/160141)
* Add "approximation_applied" to response [#157748](https://github.com/elastic/elasticsearch/pull/157748) (issue: [#156292](https://github.com/elastic/elasticsearch/issues/156292))
* Add ES|QL streaming [#154320](https://github.com/elastic/elasticsearch/pull/154320)
* Add ES|QL support for `double_range` fields in technical preview [#156670](https://github.com/elastic/elasticsearch/pull/156670) (issue: [#154463](https://github.com/elastic/elasticsearch/issues/154463))
* Add YEAR, MONTH, DAY, and HOUR ES|QL functions [#159949](https://github.com/elastic/elasticsearch/pull/159949)
* Add `JSON_STRING` function [#159348](https://github.com/elastic/elasticsearch/pull/159348)
* Add `MV_GREATER` and `MV_LESS`, any-value comparison over multivalued fields [#156161](https://github.com/elastic/elasticsearch/pull/156161)
* Add `MV_IN_RANGE` multivalue function [#153605](https://github.com/elastic/elasticsearch/pull/153605)
* Add `MV_LIKE` and `MV_RLIKE`, any-value pattern matching over multivalued fields [#154475](https://github.com/elastic/elasticsearch/pull/154475) (issue: [#154427](https://github.com/elastic/elasticsearch/issues/154427))
* Add `TO_STRING` support for TDigest [#158845](https://github.com/elastic/elasticsearch/pull/158845)
* Add `analyzer` option to `to_text` function [#157096](https://github.com/elastic/elasticsearch/pull/157096)
* Add a TopN prefilter for limited aggregations [#160068](https://github.com/elastic/elasticsearch/pull/160068)
* Add a metric for split discovery phase [#153463](https://github.com/elastic/elasticsearch/pull/153463)
* Add a resolve that asks storage for metadata instead of reading a byte of the object [#161617](https://github.com/elastic/elasticsearch/pull/161617)
* Add a separate limit for objects visited during glob listing to prevent runaway listing costs [#159569](https://github.com/elastic/elasticsearch/pull/159569)
* Add a small field-caps cache [#160795](https://github.com/elastic/elasticsearch/pull/160795)
* Add back `EsqlQueryRequestBuilder` [#154001](https://github.com/elastic/elasticsearch/pull/154001)
* Add description field to logical views [#155832](https://github.com/elastic/elasticsearch/pull/155832)
* Add failure reasons to datasource telemetry and report read-concurrency timeouts as "External read concurrency limit reached on this node" instead of "External store unavailable" [#161146](https://github.com/elastic/elasticsearch/pull/161146)
* Add late materialization for `LIMIT` BY [#155725](https://github.com/elastic/elasticsearch/pull/155725)
* Add option to `BUCKET` to include empty buckets [#154864](https://github.com/elastic/elasticsearch/pull/154864) (issue: [#111483](https://github.com/elastic/elasticsearch/issues/111483))
* Add parallel hash aggregation operator [#158508](https://github.com/elastic/elasticsearch/pull/158508)
* Add planning CPU time to the ES|QL query profile and query metrics [#161295](https://github.com/elastic/elasticsearch/pull/161295)
* Add skip_rows for CSV and TSV federated datasets [#159235](https://github.com/elastic/elasticsearch/pull/159235) (issue: [#159115](https://github.com/elastic/elasticsearch/issues/159115))
* Add the preview setting `unmapped_fields="LOAD_ALL"` [#155020](https://github.com/elastic/elasticsearch/pull/155020) (issue: [#154413](https://github.com/elastic/elasticsearch/issues/154413))
* Adds named subqueries in snapshot builds [#160654](https://github.com/elastic/elasticsearch/pull/160654)
* Adds reserved views that users can query and inspect but cannot update or delete. [#161118](https://github.com/elastic/elasticsearch/pull/161118)
* Admit Parquet GET units via async tickets [#161169](https://github.com/elastic/elasticsearch/pull/161169)
* Align `partition_spec` units with date formats [#161238](https://github.com/elastic/elasticsearch/pull/161238)
* Allocate parquet I/O onto the heap [#157446](https://github.com/elastic/elasticsearch/pull/157446)
* Allow SET settings inside view definitions [#162416](https://github.com/elastic/elasticsearch/pull/162416)
* Allow constant expressions on `LIKE`/`RLIKE` RHS [#154290](https://github.com/elastic/elasticsearch/pull/154290) (issue: [#147671](https://github.com/elastic/elasticsearch/issues/147671))
* Apply `error_mode` to unreadable declared columns [#161256](https://github.com/elastic/elasticsearch/pull/161256)
* Apply the `LIMIT` to `TS_INFO` early to speed up queries and reduce memory use [#163615](https://github.com/elastic/elasticsearch/pull/163615)
* Apply the request `filter` to external datasets, dropping untranslatable clauses with a warning [#159051](https://github.com/elastic/elasticsearch/pull/159051)
* Bill planning memory by hive depth [#160595](https://github.com/elastic/elasticsearch/pull/160595)
* Bind partition columns on a concrete file [#161133](https://github.com/elastic/elasticsearch/pull/161133)
* Bound external I/O by heap [#158653](https://github.com/elastic/elasticsearch/pull/158653)
* Bound slow external object reads [#159331](https://github.com/elastic/elasticsearch/pull/159331)
* COUNT(*) uses shipped file schema [#160970](https://github.com/elastic/elasticsearch/pull/160970)
* Cache inferred multi-file listings [#158163](https://github.com/elastic/elasticsearch/pull/158163)
* Cap Parquet I/O at heap/8 [#158689](https://github.com/elastic/elasticsearch/pull/158689)
* Cap Parquet prefetch by queued bytes [#157920](https://github.com/elastic/elasticsearch/pull/157920)
* Cap `UNION_BY_NAME` warning samples [#160444](https://github.com/elastic/elasticsearch/pull/160444)
* Cap coalesced external-scan groups by file count and weigh assignment by open cost [#159194](https://github.com/elastic/elasticsearch/pull/159194)
* Charge Parquet window on first read, before the cold-tail GET [#160779](https://github.com/elastic/elasticsearch/pull/160779)
* Charge external planning memory [#160189](https://github.com/elastic/elasticsearch/pull/160189)
* Choose FFW schema file with `file_sort_by` [#158567](https://github.com/elastic/elasticsearch/pull/158567)
* Cluster-wide defaults for ES|QL query settings [#158259](https://github.com/elastic/elasticsearch/pull/158259)
* Coalesce concurrent Parquet footer loads [#160755](https://github.com/elastic/elasticsearch/pull/160755)
* Convert mixed date/numeric literals for filter pushdown [#161339](https://github.com/elastic/elasticsearch/pull/161339)
* Coordinator lookup join for remote clusters [#153804](https://github.com/elastic/elasticsearch/pull/153804)
* Count ES|QL external-source APM `storage.bytes_read.total` as received bytes published at stream close, and report planning I/O plus request and retry counts on the query profile [#160949](https://github.com/elastic/elasticsearch/pull/160949)
* Count histogram values in buckets [#157008](https://github.com/elastic/elasticsearch/pull/157008)
* Cut the I/O schema discovery performs on large datasets [#159825](https://github.com/elastic/elasticsearch/pull/159825)
* Datasets answer index metadata columns with null, and add `_class` and `_name` [#158988](https://github.com/elastic/elasticsearch/pull/158988)
* Decline Parquet repeated pushdown [#158727](https://github.com/elastic/elasticsearch/pull/158727)
* Default omit `schema_resolution` to `first_file_wins` [#158999](https://github.com/elastic/elasticsearch/pull/158999)
* Define KNN `similarity_function` option for runtime search [#159647](https://github.com/elastic/elasticsearch/pull/159647)
* Derive external file location from the split path [#160692](https://github.com/elastic/elasticsearch/pull/160692)
* Don't join SEARCH on split discovery [#158323](https://github.com/elastic/elasticsearch/pull/158323)
* Drop Parquet hold on early close [#161699](https://github.com/elastic/elasticsearch/pull/161699) (issues: [#161623](https://github.com/elastic/elasticsearch/issues/161623), [#161413](https://github.com/elastic/elasticsearch/issues/161413), [#161642](https://github.com/elastic/elasticsearch/issues/161642))
* Drop Parquet reader kill-switches [#157868](https://github.com/elastic/elasticsearch/pull/157868)
* Drop unused split partition values [#160188](https://github.com/elastic/elasticsearch/pull/160188)
* Emit `TS_INFO` output in bounded pages [#164940](https://github.com/elastic/elasticsearch/pull/164940)
* Emit `TS_INFO` rows early on data nodes [#164932](https://github.com/elastic/elasticsearch/pull/164932)
* Enable ES|QL Data Federation by default in technical preview [#163740](https://github.com/elastic/elasticsearch/pull/163740)
* Enable `unmapped_fields="LOAD_ALL"` [#162364](https://github.com/elastic/elasticsearch/pull/162364)
* Enable single node optimization for partitioning aggregations [#159017](https://github.com/elastic/elasticsearch/pull/159017)
* Enhance index resolution error message thrown during planning [#162030](https://github.com/elastic/elasticsearch/pull/162030)
* Expose ES|QL datasource admission stats and fail wait-with-untracked [#161740](https://github.com/elastic/elasticsearch/pull/161740)
* External-source query CPU in APM metrics and phone-home [#161014](https://github.com/elastic/elasticsearch/pull/161014)
* Fail fast on expired S3 tokens [#159729](https://github.com/elastic/elasticsearch/pull/159729) (issue: [#159699](https://github.com/elastic/elasticsearch/issues/159699))
* Fix parquet NOT of partial AND [#157959](https://github.com/elastic/elasticsearch/pull/157959)
* Fold `DATE_EXTRACT` for Hive listing [#159596](https://github.com/elastic/elasticsearch/pull/159596)
* Fold `TO_DATETIME` and `::datetime` so a date filter can prune folders [#161913](https://github.com/elastic/elasticsearch/pull/161913)
* Fold external file stats one file at a time [#160504](https://github.com/elastic/elasticsearch/pull/160504)
* Follow up datasource review nits [#161022](https://github.com/elastic/elasticsearch/pull/161022)
* For `geo_shape` support in ES|QL geogrid functions, truncate the results and set warning, Instead of returning null [#157888](https://github.com/elastic/elasticsearch/pull/157888)
* Fuse `field_extract` feeding input-carrying commands [#156633](https://github.com/elastic/elasticsearch/pull/156633)
* Gate data federation behind Enterprise license [#160349](https://github.com/elastic/elasticsearch/pull/160349)
* Geometry simplification handles large polygons [#151864](https://github.com/elastic/elasticsearch/pull/151864) (issue: [#145596](https://github.com/elastic/elasticsearch/issues/145596))
* Give each kind of cached external-dataset fact its own address and byte budget [#161149](https://github.com/elastic/elasticsearch/pull/161149)
* Grant GETs to the row group closest to done [#160788](https://github.com/elastic/elasticsearch/pull/160788)
* Honor `METADATA` collisions on external datasets [#159532](https://github.com/elastic/elasticsearch/pull/159532)
* Ignore uncounted chunks in `pageReadyNow` [#162179](https://github.com/elastic/elasticsearch/pull/162179) (issues: [#162111](https://github.com/elastic/elasticsearch/issues/162111), [#162041](https://github.com/elastic/elasticsearch/issues/162041))
* Implement `BUCKET` for histograms [#156935](https://github.com/elastic/elasticsearch/pull/156935)
* Improve EVALs planning [#160659](https://github.com/elastic/elasticsearch/pull/160659)
* Improve folder pruning for time-partitioned ES|QL datasets [#161308](https://github.com/elastic/elasticsearch/pull/161308)
* Improve memory accounting for `TS_INFO` and `METRICS_INFO` [#164470](https://github.com/elastic/elasticsearch/pull/164470)
* Infer `similarity_function` for KNN on a runtime expression from the embedding source [#160351](https://github.com/elastic/elasticsearch/pull/160351)
* Infer one format from dataset pattern [#159210](https://github.com/elastic/elasticsearch/pull/159210)
* Interpolate rate across sparse buckets [#159234](https://github.com/elastic/elasticsearch/pull/159234) (issue: [#144495](https://github.com/elastic/elasticsearch/issues/144495))
* Introduce `_class` and `_name` METADATA attributes to views and subqueries [#160979](https://github.com/elastic/elasticsearch/pull/160979)
* Invert date-fn comparisons to ranges [#159616](https://github.com/elastic/elasticsearch/pull/159616)
* Keep Parquet Phase-2 on byte pipe [#158457](https://github.com/elastic/elasticsearch/pull/158457)
* Keep dataset registration secrets out of the audit log [#160301](https://github.com/elastic/elasticsearch/pull/160301)
* Keep external listings fresh longer and raise the file cap [#160731](https://github.com/elastic/elasticsearch/pull/160731)
* Keep partition hints on glob retry [#160542](https://github.com/elastic/elasticsearch/pull/160542)
* Keep text parse live under pool pin [#161148](https://github.com/elastic/elasticsearch/pull/161148)
* Key cache and planning by format name [#159226](https://github.com/elastic/elasticsearch/pull/159226)
* Let a field-sorted `TopN` use sub-segment `DOC` partitioning [#152666](https://github.com/elastic/elasticsearch/pull/152666)
* Lift position limits on runtime search [#158611](https://github.com/elastic/elasticsearch/pull/158611)
* Limit decompression ratio for compressed external objects [#160360](https://github.com/elastic/elasticsearch/pull/160360)
* Limits nodes after view expansion and in parsing [#162346](https://github.com/elastic/elasticsearch/pull/162346)
* List matching files under `first_file_wins` [#160860](https://github.com/elastic/elasticsearch/pull/160860)
* Log query settings [#161705](https://github.com/elastic/elasticsearch/pull/161705) (issue: [#161043](https://github.com/elastic/elasticsearch/issues/161043))
* Make `HIGHLIGHT` generally available [#161284](https://github.com/elastic/elasticsearch/pull/161284)
* Make `LIMIT` BY generally available [#159313](https://github.com/elastic/elasticsearch/pull/159313)
* Make `MV_IN_RANGE` ip/version/keyword types pushable to Lucene when negated [#155953](https://github.com/elastic/elasticsearch/pull/155953)
* Make a remote dataset invisible instead of failing the query [#158880](https://github.com/elastic/elasticsearch/pull/158880)
* Make esql local breaker heap dependent [#158588](https://github.com/elastic/elasticsearch/pull/158588)
* Make wildcard discovery of datasets opt-in with `wildcards_match_datasets` [#154987](https://github.com/elastic/elasticsearch/pull/154987) (issue: [#158472](https://github.com/elastic/elasticsearch/issues/158472))
* Metrics on resolved settings [#161385](https://github.com/elastic/elasticsearch/pull/161385) (issues: [#160257](https://github.com/elastic/elasticsearch/issues/160257), [#160843](https://github.com/elastic/elasticsearch/issues/160843))
* Multiple change points [#151162](https://github.com/elastic/elasticsearch/pull/151162)
* Name the last rules in rule execution limit errors [#160264](https://github.com/elastic/elasticsearch/pull/160264) (issue: [#160263](https://github.com/elastic/elasticsearch/issues/160263))
* Name the refused permission in S3 403 read failures [#161153](https://github.com/elastic/elasticsearch/pull/161153)
* Name the setting and scheme on permit timeout [#159766](https://github.com/elastic/elasticsearch/pull/159766)
* Null-fill deferred Parquet extract [#159717](https://github.com/elastic/elasticsearch/pull/159717)
* One Parquet group may sit above the byte cap [#160797](https://github.com/elastic/elasticsearch/pull/160797)
* One byte ticket for both Parquet phases [#161594](https://github.com/elastic/elasticsearch/pull/161594)
* Optimize geo-grid functions by fusing them into `geo_point` and `geo_shape` block-loading [#159459](https://github.com/elastic/elasticsearch/pull/159459)
* Optimize query approximation of date histograms [#157862](https://github.com/elastic/elasticsearch/pull/157862) (issue: [#157523](https://github.com/elastic/elasticsearch/issues/157523))
* Pace text parse buffers and resume GETs [#161272](https://github.com/elastic/elasticsearch/pull/161272)
* Pack single-valued pages with nulls in bulk [#161177](https://github.com/elastic/elasticsearch/pull/161177)
* Parallel prefix fan-out for glob listing [#159992](https://github.com/elastic/elasticsearch/pull/159992)
* Park Parquet byte waiters on tickets [#161370](https://github.com/elastic/elasticsearch/pull/161370)
* Park Parquet scans on `waitForReady` [#161288](https://github.com/elastic/elasticsearch/pull/161288)
* Prune keyed glob IN by value [#160146](https://github.com/elastic/elasticsearch/pull/160146)
* Prune listing by folder time range [#162052](https://github.com/elastic/elasticsearch/pull/162052)
* Push down TopN into count aggregation [#153615](https://github.com/elastic/elasticsearch/pull/153615)
* Read `METRICS_INFO` fields from doc values [#163934](https://github.com/elastic/elasticsearch/pull/163934)
* Read bare numbers in `date_nanos` columns as epoch millis [#161245](https://github.com/elastic/elasticsearch/pull/161245)
* Read unmapped fields in one walk of `_source` [#162154](https://github.com/elastic/elasticsearch/pull/162154)
* Release ES|QL KNN on runtime fields in Technical Preview [#161205](https://github.com/elastic/elasticsearch/pull/161205)
* Release `DEDUP` command in technical preview [#156650](https://github.com/elastic/elasticsearch/pull/156650)
* Release the `HIGHLIGHT` command [#156216](https://github.com/elastic/elasticsearch/pull/156216)
* Remove `PARALLEL_TOPN_FEATURE_FLAG`; enable parallel TopN unconditionally [#154472](https://github.com/elastic/elasticsearch/pull/154472)
* Report Parquet VARIANT columns as unsupported [#159600](https://github.com/elastic/elasticsearch/pull/159600)
* Require explicit opt-in for resolving views in wildcard patterns [#159884](https://github.com/elastic/elasticsearch/pull/159884)
* Reuse heap dest for Parquet page decompress [#157616](https://github.com/elastic/elasticsearch/pull/157616)
* Reuse parquet page decompress buffers [#157375](https://github.com/elastic/elasticsearch/pull/157375)
* Reuse the discovery-time Parquet footer parse in split discovery [#157144](https://github.com/elastic/elasticsearch/pull/157144)
* Rewrite `TS_INFO` queries to use `METRICS_INFO` when possible [#164881](https://github.com/elastic/elasticsearch/pull/164881)
* Scope the query settings `unmapped_fields`, `wildcards_match_views` and `wildcards_match_datasets` at view boundaries [#162196](https://github.com/elastic/elasticsearch/pull/162196)
* Seed `newObject` from listing size [#158666](https://github.com/elastic/elasticsearch/pull/158666)
* Send a warning when a query has a foldable NULL literal [#158059](https://github.com/elastic/elasticsearch/pull/158059)
* Share UNION BY NAME schemas [#160482](https://github.com/elastic/elasticsearch/pull/160482)
* Share node `LIMIT` budget across drivers [#160943](https://github.com/elastic/elasticsearch/pull/160943)
* Share schema maps in split planning [#159946](https://github.com/elastic/elasticsearch/pull/159946)
* Share the schema sample across reconciled files [#161403](https://github.com/elastic/elasticsearch/pull/161403)
* Size text split probes to the drivers a `LIMIT` will run [#160947](https://github.com/elastic/elasticsearch/pull/160947)
* Skip date folders from a timestamp filter [#160447](https://github.com/elastic/elasticsearch/pull/160447)
* Skip day folders on time-picker range [#161239](https://github.com/elastic/elasticsearch/pull/161239)
* Skip files on prefix listing filters [#160870](https://github.com/elastic/elasticsearch/pull/160870)
* Skip loading `unmapped_fields` blob during analysis when there are unpatterned `KEEP` commands [#156585](https://github.com/elastic/elasticsearch/pull/156585) (issue: [#156173](https://github.com/elastic/elasticsearch/issues/156173))
* Skip loading unmapped fields from indices that cannot hold any [#161616](https://github.com/elastic/elasticsearch/pull/161616)
* Skip partition files outside a closed numeric range [#159936](https://github.com/elastic/elasticsearch/pull/159936)
* Skip tiny-file GETs after footer [#159606](https://github.com/elastic/elasticsearch/pull/159606)
* Speed up CSV record-boundary discovery on files without quote characters [#160639](https://github.com/elastic/elasticsearch/pull/160639)
* Speed up ES|QL scans of dense doc id ranges by collecting them in bulk [#161519](https://github.com/elastic/elasticsearch/pull/161519)
* Speed up conversion of long to string for ES|QL type conversions [#155377](https://github.com/elastic/elasticsearch/pull/155377)
* Split external-source query telemetry by client, storage, format [#161520](https://github.com/elastic/elasticsearch/pull/161520)
* Stop unread Parquet row groups and pages under `LIMIT`. Sequential page-index preload honors the same column-path gate as coalesced preload. [#157625](https://github.com/elastic/elasticsearch/pull/157625)
* Store partition metadata column-wise [#160475](https://github.com/elastic/elasticsearch/pull/160475)
* Support == and != for histogram types [#153475](https://github.com/elastic/elasticsearch/pull/153475) (issue: [#147856](https://github.com/elastic/elasticsearch/issues/147856))
* Support `CHANGE_POINT` under `unmapped_fields`="LOAD_ALL" [#162251](https://github.com/elastic/elasticsearch/pull/162251)
* Support `FIELD_EXTRACT` in `MATCH_PHRASE` and the `:` operator [#157217](https://github.com/elastic/elasticsearch/pull/157217)
* Support `GROK`, `DISSECT`, `MV_EXPAND` and `SAMPLE` under `unmapped_fields`="LOAD_ALL" [#162113](https://github.com/elastic/elasticsearch/pull/162113)
* Support `IP_LOCATION`, `REGISTERED_DOMAIN`, `URI_PARTS`, `USER_AGENT`, `LIMIT` BY and `DEDUP` under `unmapped_fields`="LOAD_ALL" [#162261](https://github.com/elastic/elasticsearch/pull/162261)
* Support `STATS` command for `SET unmapped_fields="LOAD_ALL"` [#156690](https://github.com/elastic/elasticsearch/pull/156690) (issue: [#156402](https://github.com/elastic/elasticsearch/issues/156402))
* Support `ST_UNION` with one argument that can combine multi-value geometries [#158780](https://github.com/elastic/elasticsearch/pull/158780)
* Support `geo_shape` in ES|QL spatial grid functions [#155534](https://github.com/elastic/elasticsearch/pull/155534)
* Support `geohash`, `geotile` and `geohex` in `COUNT_DISTINCT` [#155639](https://github.com/elastic/elasticsearch/pull/155639)
* Support analyzer option on runtime match [#155554](https://github.com/elastic/elasticsearch/pull/155554) (issues: [#152490](https://github.com/elastic/elasticsearch/issues/152490), [#152491](https://github.com/elastic/elasticsearch/issues/152491))
* Support double range grouping [#157473](https://github.com/elastic/elasticsearch/pull/157473)
* Support lenient `MATCH` on non-text runtime expressions [#159893](https://github.com/elastic/elasticsearch/pull/159893)
* Support match functions after `INLINE STATS` [#152452](https://github.com/elastic/elasticsearch/pull/152452) (issue: [#144831](https://github.com/elastic/elasticsearch/issues/144831))
* Support options for runtime `match_phrase` [#155315](https://github.com/elastic/elasticsearch/pull/155315)
* Support partitioning in `LongBytesRefBlockHash` [#159937](https://github.com/elastic/elasticsearch/pull/159937)
* Support partitioning in `SumInt/SumLong` [#158630](https://github.com/elastic/elasticsearch/pull/158630)
* Support partitioning in count aggregation [#158800](https://github.com/elastic/elasticsearch/pull/158800)
* Support partitioning with `PackedValuesBlockHash` [#158907](https://github.com/elastic/elasticsearch/pull/158907)
* The `DENSE_VECTOR` command is now available in technical preview [#160108](https://github.com/elastic/elasticsearch/pull/160108)
* Ticket Parquet decode working-set beside I/O [#161464](https://github.com/elastic/elasticsearch/pull/161464)
* Track zstd native memory and wire circuit breaker [#157131](https://github.com/elastic/elasticsearch/pull/157131)
* Truncate long vals in NDJSON coercion err [#161143](https://github.com/elastic/elasticsearch/pull/161143)
* Type HTTP 206 length mismatch as EUE [#159319](https://github.com/elastic/elasticsearch/pull/159319)
* Unmute TSV spec 64-byte breaker leak [#161704](https://github.com/elastic/elasticsearch/pull/161704)
* Unmute mixed-cluster `WHERE` `LIKE` test [#161392](https://github.com/elastic/elasticsearch/pull/161392) (issue: [#149964](https://github.com/elastic/elasticsearch/issues/149964))
* Use `VarHandle` CAS for promoted block ref counts [#154482](https://github.com/elastic/elasticsearch/pull/154482)
* Use int array count grouping aggregation [#158595](https://github.com/elastic/elasticsearch/pull/158595)
* Use primitive paged arrays for aggregation states [#158698](https://github.com/elastic/elasticsearch/pull/158698)
* Use skipper metadata to shortcut calculating field min/max values [#157269](https://github.com/elastic/elasticsearch/pull/157269)
* User-friendly reserved view for anomaly detection results [#161671](https://github.com/elastic/elasticsearch/pull/161671)
* Warn when `unmapped_fields`, `wildcards_match_views` or `wildcards_match_datasets` stops at a view [#162675](https://github.com/elastic/elasticsearch/pull/162675)
* Warn when admission gates stall [#161208](https://github.com/elastic/elasticsearch/pull/161208)
* Write `_source` values as raw bytes [#160695](https://github.com/elastic/elasticsearch/pull/160695) (issue: [#160694](https://github.com/elastic/elasticsearch/issues/160694))
* `FIELD_EXTRACT` is generally available [#156976](https://github.com/elastic/elasticsearch/pull/156976)
* `MATCH` and `MATCH_PHRASE` on runtime expressions now contribute to the relevance score when using `METADATA _score` [#156097](https://github.com/elastic/elasticsearch/pull/156097)
* `match_phrase` can now operate on runtime expressions [#154765](https://github.com/elastic/elasticsearch/pull/154765)

Engine:
* Account `store_bytes_read` where we actually read [#157174](https://github.com/elastic/elasticsearch/pull/157174)
* Add factor for max size of merge thread pool [#156054](https://github.com/elastic/elasticsearch/pull/156054)

ILM:
* Explain why an index is not managed in the data stream lifecycle and ILM explain APIs [#161114](https://github.com/elastic/elasticsearch/pull/161114)

Indices APIs:
* Adds AI Index component templates to stack plugin [#154594](https://github.com/elastic/elasticsearch/pull/154594)
* Allow .ai-index-* in dot-prefix validation [#158497](https://github.com/elastic/elasticsearch/pull/158497)

Inference:
* Add Tencent Cloud inference service [#152829](https://github.com/elastic/elasticsearch/pull/152829)
* Add `document_extraction` task type [#159206](https://github.com/elastic/elasticsearch/pull/159206)
* Add `model_identity` to inference endpoint metadata [#157902](https://github.com/elastic/elasticsearch/pull/157902)
* Add `region_display_name` to endpoint metadata regions [#157114](https://github.com/elastic/elasticsearch/pull/157114)
* Add a `url` format for non-text input to embedding and rerank models [#160882](https://github.com/elastic/elasticsearch/pull/160882)
* Add inference `CircuitBreaker` to prevent OOMs [#149697](https://github.com/elastic/elasticsearch/pull/149697)
* Add new decision task type to Elasticsearch [#161863](https://github.com/elastic/elasticsearch/pull/161863)
* Add optional custom URL support to Anthropic chat completion service [#154434](https://github.com/elastic/elasticsearch/pull/154434)
* Expose EIS endpoint `capabilities` in inference endpoint metadata [#159698](https://github.com/elastic/elasticsearch/pull/159698)
* Forward X-Elastic-Trace-Id, X-Elastic-User-Id, and X-Elastic-Space-Id headers to Elastic Inference Service [#161050](https://github.com/elastic/elasticsearch/pull/161050)
* Forward optional X-elastic-product-solution, X-elastic-product-feature, and X-Elastic-Inference-Interaction-Id headers to Elastic Inference Service. [#158377](https://github.com/elastic/elasticsearch/pull/158377)
* Implement non-streaming chat completion support [#158022](https://github.com/elastic/elasticsearch/pull/158022)
* Make GET `_inference/_services` public on Serverless [#162389](https://github.com/elastic/elasticsearch/pull/162389)
* Refactor IBM watsonx service settings to use `ObjectParser` [#152922](https://github.com/elastic/elasticsearch/pull/152922)
* Replace `css` with `parameters` in EIS `document_extraction` [#162157](https://github.com/elastic/elasticsearch/pull/162157)
* Surface EIS 422 errors as validation errors [#157182](https://github.com/elastic/elasticsearch/pull/157182)
* Upgrade the inference HTTP client to Apache HttpClient 5 and add `xpack.inference.http.socket_timeout` [#157778](https://github.com/elastic/elasticsearch/pull/157778)
* Use new default 'regionless' EIS URL for CCM [#152339](https://github.com/elastic/elasticsearch/pull/152339)

Infra/Circuit Breakers:
* Limit humongous allocations in the G1 breaker GC trigger to reduce evacuation failures [#160450](https://github.com/elastic/elasticsearch/pull/160450) (issue: [#160449](https://github.com/elastic/elasticsearch/issues/160449))

Infra/Core:
* Enable Jackson's `COMBINE_UNICODE_SURROGATES_IN_UTF8` [#158061](https://github.com/elastic/elasticsearch/pull/158061)
* Expose `OpenTelemetry` log export health metrics [#162077](https://github.com/elastic/elasticsearch/pull/162077)

Infra/Logging:
* OTel export support for Query Logging [#154640](https://github.com/elastic/elasticsearch/pull/154640)
* PromQL query logging [#151912](https://github.com/elastic/elasticsearch/pull/151912)

Infra/Metrics:
* Add async instrument collection metric and metric disable capability [#153974](https://github.com/elastic/elasticsearch/pull/153974)
* Add explicit bucket boundary support for histogram APM metrics [#155388](https://github.com/elastic/elasticsearch/pull/155388)
* Disable tls for OTLP exporter [#153833](https://github.com/elastic/elasticsearch/pull/153833)
* Filter zero metric async counters with OTel SDK [#155949](https://github.com/elastic/elasticsearch/pull/155949)
* Propagate sample rate information to APM Server [#156082](https://github.com/elastic/elasticsearch/pull/156082)
* Upgrade `OpenTelemetry` to 1.67.0 [#164025](https://github.com/elastic/elasticsearch/pull/164025)

Infra/Plugins:
* Allow configuring Fleet agent index shards [#155658](https://github.com/elastic/elasticsearch/pull/155658)

Infra/REST API:
* Introduce size limit on Logstash pipeline in the pipeline creation API [#149758](https://github.com/elastic/elasticsearch/pull/149758)

Infra/Scripting:
* Add Painless allocation annotations for BigInteger, BigDecimal, and remaining java.util allocators [#153719](https://github.com/elastic/elasticsearch/pull/153719)
* Add Painless allocation annotations for Elasticsearch field-access allocators [#153435](https://github.com/elastic/elasticsearch/pull/153435)
* Add Painless allocation annotations for String and collection allocators [#153299](https://github.com/elastic/elasticsearch/pull/153299)
* Add Painless allocation annotations for x-pack allowlists [#153862](https://github.com/elastic/elasticsearch/pull/153862)
* Add Painless allowlist allocation annotations and object sizing [#153155](https://github.com/elastic/elasticsearch/pull/153155)
* Charge collection and builder growth [#160261](https://github.com/elastic/elasticsearch/pull/160261)
* Charge doc value reads [#160487](https://github.com/elastic/elasticsearch/pull/160487)
* Charge input-scaled `String` allocations [#158415](https://github.com/elastic/elasticsearch/pull/158415)
* Charge input-scaled collection allocations [#159926](https://github.com/elastic/elasticsearch/pull/159926)
* Charge java.time value allocations [#160176](https://github.com/elastic/elasticsearch/pull/160176)
* Charge regex operators and list and map literals [#159930](https://github.com/elastic/elasticsearch/pull/159930)
* Charge the iterator a `for-each` loop allocates [#158409](https://github.com/elastic/elasticsearch/pull/158409)
* Charge the rest of java.lang [#160262](https://github.com/elastic/elasticsearch/pull/160262)
* Track Painless allocation on derived and inherited allowlist methods [#153867](https://github.com/elastic/elasticsearch/pull/153867)
* Track Painless def lambda/method-reference and bound-reference allocations [#154638](https://github.com/elastic/elasticsearch/pull/154638)
* Track Painless def-dispatched allocation-annotated calls [#153304](https://github.com/elastic/elasticsearch/pull/153304)
* Track Painless def-dispatched string concatenation allocations [#153436](https://github.com/elastic/elasticsearch/pull/153436)
* Track Painless def-receiver bound method-reference allocations [#155306](https://github.com/elastic/elasticsearch/pull/155306)
* Track Painless lambda and method-reference allocations [#154446](https://github.com/elastic/elasticsearch/pull/154446)

Ingest Node:
* Making `GetPipelineResponse` chunked [#156211](https://github.com/elastic/elasticsearch/pull/156211)
* Update Tika to 3.3.2 [#144884](https://github.com/elastic/elasticsearch/pull/144884)

Machine Learning:
* Add CPS datafeed field-conflict audit messages [#153117](https://github.com/elastic/elasticsearch/pull/153117)
* Implement optional sandboxing for PyTorch models controlled by the `xpack.ml.trained_models.sandbox_enabled` setting (default `false` in 9.6).
Starting a trained model deployment with a `deployment_id` (or a `model_id` used as the default `deployment_id`) that is not safe as a single filesystem path component now emits a deprecation warning and usage telemetry; such values remain accepted until a future release. [#159052](https://github.com/elastic/elasticsearch/pull/159052)
* Periodically report `pytorch_inference` RSS [#3160](https://github.com/elastic/ml-cpp/pull/3160) (issue: [#2885](https://github.com/elastic/ml-cpp/issues/2885))
* Surface the actual native memory (resident set size) used by trained model deployments in the trained models stats API [#156891](https://github.com/elastic/elasticsearch/pull/156891) (issue: [#139233](https://github.com/elastic/elasticsearch/issues/139233))

Mapping:
* Combine the dynamic mapping updates of a bulk request [#161615](https://github.com/elastic/elasticsearch/pull/161615)
* Expose autocalibration profiles in `dense_vector` field mappings [#161422](https://github.com/elastic/elasticsearch/pull/161422)
* If index mode is strictly columnar don't store positions by default for text fields [#161217](https://github.com/elastic/elasticsearch/pull/161217) (issue: [#160665](https://github.com/elastic/elasticsearch/issues/160665))
* Skip the keyword `MAX_TERM_LENGTH` check for non-indexed binary doc values fields [#161862] [#162191](https://github.com/elastic/elasticsearch/pull/162191) (issue: [#161862](https://github.com/elastic/elasticsearch/issues/161862))

Network:
* Report circuit breaker trips during response deserialization as 429 [#158075](https://github.com/elastic/elasticsearch/pull/158075) (issue: [#158072](https://github.com/elastic/elasticsearch/issues/158072))

Performance:
* Improve `LongSwissHash` insert throughput [#154742](https://github.com/elastic/elasticsearch/pull/154742)
* Upgrade libzstd build toolchain to GCC 14 with LTO [#155487](https://github.com/elastic/elasticsearch/pull/155487)

PromQL:
* PromQL: Add `histogram_fraction` for native histograms [#156649](https://github.com/elastic/elasticsearch/pull/156649)
* PromQL: Support `histogram_fraction` on classic histograms [#157135](https://github.com/elastic/elasticsearch/pull/157135) (issue: [#156641](https://github.com/elastic/elasticsearch/issues/156641))
* PromQL: Support identifier params in label lists [#154667](https://github.com/elastic/elasticsearch/pull/154667) (issue: [#152500](https://github.com/elastic/elasticsearch/issues/152500))
* PromQL: add sort and `sort_desc` functions [#158931](https://github.com/elastic/elasticsearch/pull/158931)
* PromQL: support time range durations from timestamp params [#161276](https://github.com/elastic/elasticsearch/pull/161276) (issue: [#161115](https://github.com/elastic/elasticsearch/issues/161115))
* Support timeout in Prometheus query endpoints [#161103](https://github.com/elastic/elasticsearch/pull/161103)

Ranking:
* Expose per-request `took` time in the rank eval API response [#161456](https://github.com/elastic/elasticsearch/pull/161456)

Recovery:
* Add `isRestoringShard` predicate to `RestoreService` [#157157](https://github.com/elastic/elasticsearch/pull/157157)
* Add data-volume-proportional search shard warm timeout heuristic [#156790](https://github.com/elastic/elasticsearch/pull/156790)
* Include count of local retries in recovery APIs [#158311](https://github.com/elastic/elasticsearch/pull/158311)
* Return priorities in recovery APIs [#156018](https://github.com/elastic/elasticsearch/pull/156018)

Search:
* Account for fetch hits held on the coordinating node in the request circuit breaker.
A search whose hits it can't hold now fails with a circuit breaking exception. [#160627](https://github.com/elastic/elasticsearch/pull/160627)
* Add Roaring bitmap aggregation [#156384](https://github.com/elastic/elasticsearch/pull/156384) (issue: [#156333](https://github.com/elastic/elasticsearch/issues/156333))
* Add `dense_vector` query for exact NN scoring [#147820](https://github.com/elastic/elasticsearch/pull/147820) (issue: [#97541](https://github.com/elastic/elasticsearch/issues/97541))
* Add `index_terms` parameter to long field type [#155545](https://github.com/elastic/elasticsearch/pull/155545)
* Add an experimental kNN recall evaluation endpoint for `bbq_disk` fields [#159778](https://github.com/elastic/elasticsearch/pull/159778)
* Add configurable default and max TTL for async search results [#160266](https://github.com/elastic/elasticsearch/pull/160266)
* Add index_terms parameter to integer field type [#153163](https://github.com/elastic/elasticsearch/pull/153163)
* Add total counters for search phase byte metrics [#153403](https://github.com/elastic/elasticsearch/pull/153403)
* Avoid exhaustive score mode in `QueryPhaseCollector` [#155690](https://github.com/elastic/elasticsearch/pull/155690) (issue: [#97271](https://github.com/elastic/elasticsearch/issues/97271))
* Cache `ignore_above` in `IndexSettings` for keyword mappers [#160673](https://github.com/elastic/elasticsearch/pull/160673)
* Charge enrich lookup sources to the request circuit breaker [#162443](https://github.com/elastic/elasticsearch/pull/162443)
* Charge highlight and explain memory to the request breaker [#161221](https://github.com/elastic/elasticsearch/pull/161221) (issue: [#159692](https://github.com/elastic/elasticsearch/issues/159692))
* Charge inbound breaker per fragment while reading [#161298](https://github.com/elastic/elasticsearch/pull/161298)
* Charge the request circuit breaker for document field memory [#160121](https://github.com/elastic/elasticsearch/pull/160121) (issue: [#159328](https://github.com/elastic/elasticsearch/issues/159328))
* Decouple `cache_miss_wait_nanos` from `DIRECTORY_METRICS_FEATURE_FLAG` [#156075](https://github.com/elastic/elasticsearch/pull/156075) (issue: [#155963](https://github.com/elastic/elasticsearch/issues/155963))
* Expose per-breaker `memory.held.usage` / `memory.limit.size` / `memory.estimated.usage` gauges [#149605](https://github.com/elastic/elasticsearch/pull/149605)
* Extend the coordinator fetch charge through the response write [#160718](https://github.com/elastic/elasticsearch/pull/160718) (issue: [#159891](https://github.com/elastic/elasticsearch/issues/159891))
* Flag passthrough objects in field caps response [#160555](https://github.com/elastic/elasticsearch/pull/160555)
* Harden concurrent additions of relocated pit context [#154412](https://github.com/elastic/elasticsearch/pull/154412)
* Improve automaton accounting to properly size automata retained over the lifetime of the query [#161478](https://github.com/elastic/elasticsearch/pull/161478)
* Improve circuit breaker coverage of wildcard queries [#160516](https://github.com/elastic/elasticsearch/pull/160516)
* Make Lucene query circuit breaker accounting work for both `_search` and ES|QL [#161369](https://github.com/elastic/elasticsearch/pull/161369)
* Optimize `bitmap_terms` BKD query for dense runs [#157556](https://github.com/elastic/elasticsearch/pull/157556)
* Optimize `bitmap_terms` on sorted index [#156212](https://github.com/elastic/elasticsearch/pull/156212)
* Optimize `bitmap_terms` on sorted index for point fields [#157211](https://github.com/elastic/elasticsearch/pull/157211)
* Post filtering for knn search - hnsw implementation [#150893](https://github.com/elastic/elasticsearch/pull/150893)
* Profile the `rescore` phase [#161306](https://github.com/elastic/elasticsearch/pull/161306)
* Render synthetic source into paged output [#158824](https://github.com/elastic/elasticsearch/pull/158824)
* Reuse pre-flight `MapperService` in `PutMappingExecutor` to avoid redundant merge on master thread [#160575](https://github.com/elastic/elasticsearch/pull/160575)
* Roaring bitmap support for integer terms query [#153885](https://github.com/elastic/elasticsearch/pull/153885) (issue: [#97947](https://github.com/elastic/elasticsearch/issues/97947))
* Share compiled automata across wildcard and regexp clauses [#160101](https://github.com/elastic/elasticsearch/pull/160101) (issue: [#160094](https://github.com/elastic/elasticsearch/issues/160094))
* Skip string round trip for integral boxed values in `NumberType#objectToLong` [#160427](https://github.com/elastic/elasticsearch/pull/160427) (issue: [#160426](https://github.com/elastic/elasticsearch/issues/160426))
* Support `combined_fields` and `more_like_this` queries on `annotated_text` fields [#153042](https://github.com/elastic/elasticsearch/pull/153042) (issue: [#153045](https://github.com/elastic/elasticsearch/issues/153045))
* Support long fields in `bitmap_terms` query [#155649](https://github.com/elastic/elasticsearch/pull/155649)
* `QueryPhaseCollector` to expose union of its comp iterators when possible [#156799](https://github.com/elastic/elasticsearch/pull/156799)

Searchable Snapshots:
* Add ability to specify azure write timeout [#160660](https://github.com/elastic/elasticsearch/pull/160660)

Security:
* Add `_user_managed_service_account` token grant [#159157](https://github.com/elastic/elasticsearch/pull/159157)
* Add an extension point to suppress and enrich security audit log entries [#153067](https://github.com/elastic/elasticsearch/pull/153067)
* Add full name and email to audit `MapMessage` [#157439](https://github.com/elastic/elasticsearch/pull/157439)
* Add opt-in actor attribution to config audit [#153921](https://github.com/elastic/elasticsearch/pull/153921)
* Add query API for user-managed service accounts [#159406](https://github.com/elastic/elasticsearch/pull/159406)
* Add user-managed service account actions [#157818](https://github.com/elastic/elasticsearch/pull/157818)
* Bump Guava dependency [#161676](https://github.com/elastic/elasticsearch/pull/161676)
* Bump ingest-attachment commons-codec to 1.23.0 [#165821](https://github.com/elastic/elasticsearch/pull/165821)
* Remove license gate from OAuth2 token service [#159397](https://github.com/elastic/elasticsearch/pull/159397)
* Upgrade Apache Parquet to 1.18.0 [#157693](https://github.com/elastic/elasticsearch/pull/157693)
* Upgrade Apache `HttpClient` to v5 in security plugin [#158474](https://github.com/elastic/elasticsearch/pull/158474)
* Upgrade HC 4 to 5 in x-pack/plugin/core [#159511](https://github.com/elastic/elasticsearch/pull/159511)
* Upgrade apache HC 4 to 5 in Workload Identity module [#159507](https://github.com/elastic/elasticsearch/pull/159507)
* Upgrade otel-data `OpenTelemetry` to 1.62.0 [#153186](https://github.com/elastic/elasticsearch/pull/153186)
* Warn on snapshot when PEK-encrypted data source credentials are present [#159734](https://github.com/elastic/elasticsearch/pull/159734)
* Workflow executions as queryable data: ES side [#156669](https://github.com/elastic/elasticsearch/pull/156669)

Snapshot/Restore:
* Add monotonically increasing snapshot end times [#157495](https://github.com/elastic/elasticsearch/pull/157495)
* Add support for repository deprecations to Upgrade Assistant [#156901](https://github.com/elastic/elasticsearch/pull/156901)
* Allowing restore in place to change number of shards [#160682](https://github.com/elastic/elasticsearch/pull/160682)
* Emit metrics for unsuccessful shards in snapshots [#157785](https://github.com/elastic/elasticsearch/pull/157785)
* Report deprecated S3 features in Upgrade Assistant [#156897](https://github.com/elastic/elasticsearch/pull/156897)
* Retry GCS requests on socket read timeouts [#162244](https://github.com/elastic/elasticsearch/pull/162244)
* Simplify index selection in snapshot deletion [#161929](https://github.com/elastic/elasticsearch/pull/161929) (issue: [#157175](https://github.com/elastic/elasticsearch/issues/157175))
* Skip restoring shards in partial snapshots [#157536](https://github.com/elastic/elasticsearch/pull/157536)
* Support EKS Pod Identity credentials in the S3 repository [#151614](https://github.com/elastic/elasticsearch/pull/151614) (issue: [#106484](https://github.com/elastic/elasticsearch/issues/106484))
* Upgrade Google Cloud Storage client to 2.71.0 [#155782](https://github.com/elastic/elasticsearch/pull/155782)
* Wiring up restore REST endpoint to restore over existing data streams [#158900](https://github.com/elastic/elasticsearch/pull/158900)
* Wiring up the ability to restore a snapshot over an open index [#157702](https://github.com/elastic/elasticsearch/pull/157702)

Store:
* Add a registryInstalled field for templates installed by the internal registries [#155945](https://github.com/elastic/elasticsearch/pull/155945)

TSDB:
* Add metric exemplar ingestion for OTLP and Prometheus remote write [#161341](https://github.com/elastic/elasticsearch/pull/161341)
* Add minimum lifecycle telemetry to the data stream lifecycle and time series telemetry [#162151](https://github.com/elastic/elasticsearch/pull/162151)
* Add specialized tail merge settings for TSDB [#158362](https://github.com/elastic/elasticsearch/pull/158362)
* Bisect the scans in synthetic `_id` lookups [#158562](https://github.com/elastic/elasticsearch/pull/158562)
* Chunk final time-series aggregation output [#152990](https://github.com/elastic/elasticsearch/pull/152990)
* Dispatch time-series windows per aggregate [#155520](https://github.com/elastic/elasticsearch/pull/155520) (issue: [#147995](https://github.com/elastic/elasticsearch/issues/147995))
* Treat version conflicts as duplicates in Prometheus remote write and OTLP [#161547](https://github.com/elastic/elasticsearch/pull/161547) (issue: [#155392](https://github.com/elastic/elasticsearch/issues/155392))

Transform:
* Add an `initial_delay` parameter to the transform `_start` API that applies a reduced sync delay until the transform first processes data, then reverts to the steady-state `sync.time.delay` [#150358](https://github.com/elastic/elasticsearch/pull/150358) (issue: [#150357](https://github.com/elastic/elasticsearch/issues/150357))
* Retry on security exception [#160503](https://github.com/elastic/elasticsearch/pull/160503)

Vector Search:
* Accumulate BBQ popcounts with UDOT on NEON [#159571](https://github.com/elastic/elasticsearch/pull/159571)
* Accumulate BBQ popcounts with UDOT on SVE [#159389](https://github.com/elastic/elasticsearch/pull/159389)
* Add auto-calibration information to `_segment` [#160848](https://github.com/elastic/elasticsearch/pull/160848)
* Add auto-calibration information to `_stats` [#159694](https://github.com/elastic/elasticsearch/pull/159694)
* Add the `on_disk_merge` option to `dense_vector` fields, using direct I/O for raw vectors during merges [#155919](https://github.com/elastic/elasticsearch/pull/155919) (issue: [#155021](https://github.com/elastic/elasticsearch/issues/155021))
* Eliminate movprfx stalls in SVE BBQ D1Q4 bulk scorer (~14% throughput improvement) [#155001](https://github.com/elastic/elasticsearch/pull/155001)
* Enable autocalibration by default [#162223](https://github.com/elastic/elasticsearch/pull/162223)
* Index the i8 bulk dims tail from the block end [#159442](https://github.com/elastic/elasticsearch/pull/159442)
* Make `auto_calibrate` parameter updatable [#158231](https://github.com/elastic/elasticsearch/pull/158231)
* More conservative calibration sweeps [#158758](https://github.com/elastic/elasticsearch/pull/158758)
* NEON vectorize DiskBBQ score corrections on aarch64 [#156385](https://github.com/elastic/elasticsearch/pull/156385)
* Score eight BBQ vectors per SVE bulk batch [#159512](https://github.com/elastic/elasticsearch/pull/159512)
* Score four cosine int8 vectors per random batch [#159649](https://github.com/elastic/elasticsearch/pull/159649)
* Support kNN post-filtering on `bbq_disk` (IVF) vector fields [#151125](https://github.com/elastic/elasticsearch/pull/151125)
* Support running auto calibration with byte vectors [#161719](https://github.com/elastic/elasticsearch/pull/161719)
* Widen bf16 with ZIP instead of SHLL on NEON [#159381](https://github.com/elastic/elasticsearch/pull/159381)
* Zero-copy vector scoring during merges on the stateless index-tier [#156325](https://github.com/elastic/elasticsearch/pull/156325)


### Fixes [elasticsearch-9.6.0-fixes]

Aggregations:
* Fix composite agg formats for mixed indices [#164493](https://github.com/elastic/elasticsearch/pull/164493) (issue: [#164475](https://github.com/elastic/elasticsearch/issues/164475))
* Fix hard_bounds ignoring offset in histogram [#158148](https://github.com/elastic/elasticsearch/pull/158148) (issue: [#158146](https://github.com/elastic/elasticsearch/issues/158146))

Allocation:
* Account for relocating shards when simulating shard movement [#154504](https://github.com/elastic/elasticsearch/pull/154504)

Analysis:
* Fix synonyms_set reload in multiplexer filter [#158115](https://github.com/elastic/elasticsearch/pull/158115) (issue: [#158114](https://github.com/elastic/elasticsearch/issues/158114))

Authorization:
* Let the AlertZero Threat Hunt role read endpoint metadata [#162915](https://github.com/elastic/elasticsearch/pull/162915)
* Let the AlertZero Threat Hunt, Rule Tuning and Rule Coverage roles read telemetry patterns on remote clusters [#163743](https://github.com/elastic/elasticsearch/pull/163743)
* Updating kibana system permissions for entities* [#157407](https://github.com/elastic/elasticsearch/pull/157407)

CCS:
* Update search cluster metadata for successful queries [#152558](https://github.com/elastic/elasticsearch/pull/152558)

Cluster Coordination:
* Fix master election detection when a node is re-elected before it applies a no-master state [#166747](https://github.com/elastic/elasticsearch/pull/166747) (issue: [#166596](https://github.com/elastic/elasticsearch/issues/166596))

Codec:
* Fix synthetic `_id` bloom filter merge corruption [#152986](https://github.com/elastic/elasticsearch/pull/152986)
* Memory-map the doc values skip index files [#168029](https://github.com/elastic/elasticsearch/pull/168029)

Columnar:
* Extend `doc_values` index setting defaults to all object-form mappers [#155430](https://github.com/elastic/elasticsearch/pull/155430)
* Fix `seq_no` check for 9.5 columnar backing indices [#164762](https://github.com/elastic/elasticsearch/pull/164762) (issue: [#164688](https://github.com/elastic/elasticsearch/issues/164688))
* Fix composite aggregations missing buckets on multi-valued keyword index sort fields in columnar indices [#165448](https://github.com/elastic/elasticsearch/pull/165448)
* Fix(flattened): fix root aggregations in columnar modes [#166205](https://github.com/elastic/elasticsearch/pull/166205) (issue: [#166199](https://github.com/elastic/elasticsearch/issues/166199))

Data streams:
* Allow lookup data streams to rollover [#156426](https://github.com/elastic/elasticsearch/pull/156426)
* Stop no-op ILM step-info updates for indices with a missing policy from publishing unchanged cluster states [#167697](https://github.com/elastic/elasticsearch/pull/167697) (issue: [#165096](https://github.com/elastic/elasticsearch/issues/165096))

Distributed:
* Define coordinating-only nodes as having no roles [#156772](https://github.com/elastic/elasticsearch/pull/156772) (issue: [#139587](https://github.com/elastic/elasticsearch/issues/139587))
* Fix heap retention when serializing large `Text` values [#157460](https://github.com/elastic/elasticsearch/pull/157460) (issue: [#157213](https://github.com/elastic/elasticsearch/issues/157213))

ES|QL:
* Account for ignored source blocks in breaker [#160908](https://github.com/elastic/elasticsearch/pull/160908)
* Account for the correct number of rows when rewriting a Page in the `load_all` flow [#156060](https://github.com/elastic/elasticsearch/pull/156060) (issue: [#156041](https://github.com/elastic/elasticsearch/issues/156041))
* Accumulate total/successful/failed shard counts across branches [#159552](https://github.com/elastic/elasticsearch/pull/159552)
* Allow full-text functions on `TS` sources [#160548](https://github.com/elastic/elasticsearch/pull/160548)
* Allow nested IN subqueries with `FORK` [#156796](https://github.com/elastic/elasticsearch/pull/156796)
* Append `EVAL` fields overwritten by an `IN subquery` at the end of the output [#162395](https://github.com/elastic/elasticsearch/pull/162395)
* Apply query-setting cluster defaults inside view bodies [#163146](https://github.com/elastic/elasticsearch/pull/163146)
* Apply request filter to output of branching views [#160303](https://github.com/elastic/elasticsearch/pull/160303)
* Azure: Guard reactive chain against synchronous throws [#157417](https://github.com/elastic/elasticsearch/pull/157417)
* Better null handling in scalb() and repeat() [#158655](https://github.com/elastic/elasticsearch/pull/158655)
* Blank CSV/TSV cells read as null unless declared [#158998](https://github.com/elastic/elasticsearch/pull/158998)
* Bound a dataset listing by matched files, and prune fan-out slots by the glob [#161688](https://github.com/elastic/elasticsearch/pull/161688)
* Bound how long facts derived from an external file are reused [#161211](https://github.com/elastic/elasticsearch/pull/161211)
* Bound the Parquet I/O byte wait and fall back to the request breaker [#161066](https://github.com/elastic/elasticsearch/pull/161066)
* CSV/TSV blank string cell is always empty string [#159909](https://github.com/elastic/elasticsearch/pull/159909)
* Cancel async query on submit close [#161439](https://github.com/elastic/elasticsearch/pull/161439)
* Cancel deferred Parquet extract waits [#165438](https://github.com/elastic/elasticsearch/pull/165438)
* Cancel leftover Parquet extract get [#165633](https://github.com/elastic/elasticsearch/pull/165633)
* Cap external data source and dataset description length [#160637](https://github.com/elastic/elasticsearch/pull/160637)
* Change ES|QL time-series aggregate windows from future-looking to past-looking samples, matching common analytics behavior and helping visualization tools avoid cutoffs at the end of charts [#147289](https://github.com/elastic/elasticsearch/pull/147289)
* Charge held unmapped field values [#164238](https://github.com/elastic/elasticsearch/pull/164238)
* Charge the JSON that LOAD_ALL builds [#166073](https://github.com/elastic/elasticsearch/pull/166073) (issue: [#165617](https://github.com/elastic/elasticsearch/issues/165617))
* Clamp Parquet window to file length [#157869](https://github.com/elastic/elasticsearch/pull/157869) (issue: [#154938](https://github.com/elastic/elasticsearch/issues/154938))
* Clamp streaming fill to object size [#160938](https://github.com/elastic/elasticsearch/pull/160938)
* Close `FormatReader` copies at owner scopes [#166012](https://github.com/elastic/elasticsearch/pull/166012)
* Close evaluator when `EvalOperator` breaker trips [#166926](https://github.com/elastic/elasticsearch/pull/166926) (issue: [#166925](https://github.com/elastic/elasticsearch/issues/166925))
* Convert `epoch_second` and `epoch_millis` dates arithmetically, and report a clear error for out-of-range values [#167564](https://github.com/elastic/elasticsearch/pull/167564)
* Count the last partial 256 KiB of ES|QL external stream reads in bytes_read [#165778](https://github.com/elastic/elasticsearch/pull/165778) (issue: [#155414](https://github.com/elastic/elasticsearch/issues/155414))
* Decline mixed-type dataset filter pushdown [#158906](https://github.com/elastic/elasticsearch/pull/158906)
* Deliver admission grants inline off the I/O pool [#161517](https://github.com/elastic/elasticsearch/pull/161517)
* Deliver external-source cast warnings through the driver warning channel [#157699](https://github.com/elastic/elasticsearch/pull/157699)
* Disable `ReplaceFieldWithConstantOrNull` for time-series [#156235](https://github.com/elastic/elasticsearch/pull/156235) (issue: [#155875](https://github.com/elastic/elasticsearch/issues/155875))
* Disable node-reduce for time-series queries [#163678](https://github.com/elastic/elasticsearch/pull/163678)
* Do not infer schema from a `_file.*`-excluded file [#165813](https://github.com/elastic/elasticsearch/pull/165813)
* Do not load the keys of an object-valued mapped field as unmapped fields [#161644](https://github.com/elastic/elasticsearch/pull/161644)
* Drain buffered Parquet rows after TopN early-stop [#158391](https://github.com/elastic/elasticsearch/pull/158391) (issue: [#152038](https://github.com/elastic/elasticsearch/issues/152038))
* Drain oversized CSV record by walker state [#165891](https://github.com/elastic/elasticsearch/pull/165891)
* Drop producer resume mailbox [#161516](https://github.com/elastic/elasticsearch/pull/161516)
* Drop single-value warnings on unbound threads [#164997](https://github.com/elastic/elasticsearch/pull/164997) (issue: [#160838](https://github.com/elastic/elasticsearch/issues/160838))
* ESQL:DS: Cap CSV header error exceprts [#166167](https://github.com/elastic/elasticsearch/pull/166167)
* ESQL:DS: Keep LIKE* filters on `union_by_name` cast [#166164](https://github.com/elastic/elasticsearch/pull/166164)
* ESQL:DS: Preserve rows for widened pushed filters [#166171](https://github.com/elastic/elasticsearch/pull/166171)
* ESQLDS: fix double release in Parquet `filterBlock` [#158195](https://github.com/elastic/elasticsearch/pull/158195)
* ES|QL KNN support for one dimensional arrays [#161693](https://github.com/elastic/elasticsearch/pull/161693) (issue: [#161378](https://github.com/elastic/elasticsearch/issues/161378))
* ES|QL|DS: Complete listing entry on raced path [#163529](https://github.com/elastic/elasticsearch/pull/163529) (issue: [#163496](https://github.com/elastic/elasticsearch/issues/163496))
* ES|QL|DS: complete a dataset scan when a worker leaves before streaming [#165776](https://github.com/elastic/elasticsearch/pull/165776)
* Emit partial non-rate time-series aggs periodically [#163643](https://github.com/elastic/elasticsearch/pull/163643)
* External data source error messages say what went wrong [#158410](https://github.com/elastic/elasticsearch/pull/158410)
* External dataset statistics are keyed by how the file is read [#157786](https://github.com/elastic/elasticsearch/pull/157786)
* FILLNULL to build aliases as an optimization rule [#163179](https://github.com/elastic/elasticsearch/pull/163179) (issues: [#162866](https://github.com/elastic/elasticsearch/issues/162866), [#162529](https://github.com/elastic/elasticsearch/issues/162529), [#162893](https://github.com/elastic/elasticsearch/issues/162893))
* Fail FFW gather on breaker trip [#165638](https://github.com/elastic/elasticsearch/pull/165638)
* Fail a streaming text read that is interrupted mid-parse instead of returning a silent prefix [#165771](https://github.com/elastic/elasticsearch/pull/165771)
* Filter null metrics through casts and arithmetic in TS [#162152](https://github.com/elastic/elasticsearch/pull/162152)
* Finish late nits from admission PRs [#161867](https://github.com/elastic/elasticsearch/pull/161867)
* Fix ES|QL `match_phrase` `NullPointerException` with load unmapped fields [#155838](https://github.com/elastic/elasticsearch/pull/155838) (issue: [#155827](https://github.com/elastic/elasticsearch/issues/155827))
* Fix ES|QL view resolution for cross-cluster index patterns on nodes without the `remote_cluster_client` role [#158354](https://github.com/elastic/elasticsearch/pull/158354)
* Fix KNN with inline `to_dense_vector` [#163848](https://github.com/elastic/elasticsearch/pull/163848) (issue: [#163402](https://github.com/elastic/elasticsearch/issues/163402))
* Fix KNN with partially mapped fields in ES|QL [#152244](https://github.com/elastic/elasticsearch/pull/152244) (issue: [#152196](https://github.com/elastic/elasticsearch/issues/152196))
* Fix LENGTH of mapped non-indexed field [#159887](https://github.com/elastic/elasticsearch/pull/159887) (issue: [#159886](https://github.com/elastic/elasticsearch/issues/159886))
* Fix MATCH on merged columns with analyzers, and name the field in TO_TEXT analyzer errors [#161945](https://github.com/elastic/elasticsearch/pull/161945)
* Fix MIN/MAX over Parquet column with row group missing min/max stats [#160224](https://github.com/elastic/elasticsearch/pull/160224)
* Fix NPE in case-insensitive equals rewrite on null-folding operand [#166887](https://github.com/elastic/elasticsearch/pull/166887) (issue: [#166709](https://github.com/elastic/elasticsearch/issues/166709))
* Fix Parquet filter on dotted column names [#166094](https://github.com/elastic/elasticsearch/pull/166094)
* Fix Parquet footers expiring from the cache while ES|QL queries are still reading them [#162045](https://github.com/elastic/elasticsearch/pull/162045)
* Fix Parquet nullable columns serializing uninitialized memory in masked positions [#164380](https://github.com/elastic/elasticsearch/pull/164380) (issue: [#164372](https://github.com/elastic/elasticsearch/issues/164372))
* Fix S3 cross-region redirect `IllegalStateException` [#159639](https://github.com/elastic/elasticsearch/pull/159639) (issue: [#159499](https://github.com/elastic/elasticsearch/issues/159499))
* Fix S3 fault-injection countdown race [#161845](https://github.com/elastic/elasticsearch/pull/161845)
* Fix S3 managed-identity auth IT flake [#159339](https://github.com/elastic/elasticsearch/pull/159339) (issues: [#153820](https://github.com/elastic/elasticsearch/issues/153820), [#153821](https://github.com/elastic/elasticsearch/issues/153821))
* Fix `ClassCastException` with doc-values points passed to `TO_STRING` [#157922](https://github.com/elastic/elasticsearch/pull/157922) (issue: [#141300](https://github.com/elastic/elasticsearch/issues/141300))
* Fix `DiscardingSubscriber` shared EMPTY buffer causing double-free hang [#157540](https://github.com/elastic/elasticsearch/pull/157540)
* Fix `EMBEDDING` server error when passing non-constant arguments [#167117](https://github.com/elastic/elasticsearch/pull/167117) (issue: [#163057](https://github.com/elastic/elasticsearch/issues/163057))
* Fix `KEEP *` dropping `METADATA` columns on datasets [#159883](https://github.com/elastic/elasticsearch/pull/159883)
* Fix `LIKE` pushdown dropping rows on absent Parquet columns [#159919](https://github.com/elastic/elasticsearch/pull/159919)
* Fix `MATCH` and `MATCH_PHRASE` on fused fields [#161931](https://github.com/elastic/elasticsearch/pull/161931)
* Fix `MATCH` fuzziness `ClassCastException` on version fields [#154094](https://github.com/elastic/elasticsearch/pull/154094) (issue: [#154068](https://github.com/elastic/elasticsearch/issues/154068))
* Fix `MvPercentile` precision on edge cases and unmute tests [#164587](https://github.com/elastic/elasticsearch/pull/164587) (issues: [#164552](https://github.com/elastic/elasticsearch/issues/164552), [#164554](https://github.com/elastic/elasticsearch/issues/164554), [#164556](https://github.com/elastic/elasticsearch/issues/164556), [#164558](https://github.com/elastic/elasticsearch/issues/164558))
* Fix `NOT IN` dropping rows from a negative-zero partition [#160135](https://github.com/elastic/elasticsearch/pull/160135)
* Fix `STATS` grouping by metadata columns on external datasets [#159244](https://github.com/elastic/elasticsearch/pull/159244)
* Fix `TO_LOWER` and `TO_UPPER` comparisons with multi-valued constants [#166985](https://github.com/elastic/elasticsearch/pull/166985) (issue: [#166897](https://github.com/elastic/elasticsearch/issues/166897))
* Fix `TS_INFO` and `METRICS_INFO` missing time series from some shards [#163965](https://github.com/elastic/elasticsearch/pull/163965)
* Fix `TS` queries with `TBUCKET` returning no columns instead of an error when timestamp bounds are missing [#159610](https://github.com/elastic/elasticsearch/pull/159610) (issue: [#159602](https://github.com/elastic/elasticsearch/issues/159602))
* Fix `ViewResolver` stack overflow [#158453](https://github.com/elastic/elasticsearch/pull/158453)
* Fix `WHERE ... OR `_score` ...` queries [#162397](https://github.com/elastic/elasticsearch/pull/162397)
* Fix `match` and `match_phrase` with `AND` or `minimum_should_match` on runtime multivalue expressions [#155920](https://github.com/elastic/elasticsearch/pull/155920)
* Fix `unmapped_fields` over views with RENAME [#162900](https://github.com/elastic/elasticsearch/pull/162900) (issue: [#162745](https://github.com/elastic/elasticsearch/issues/162745))
* Fix a Parquet `TIMESTAMP(MICROS)` column declared `date` returning null for instants outside 1677-2262 [#162516](https://github.com/elastic/elasticsearch/pull/162516)
* Fix a lost wake-up in `AsyncOperator` [#166959](https://github.com/elastic/elasticsearch/pull/166959)
* Fix cache key isolation for dataset queries [#158459](https://github.com/elastic/elasticsearch/pull/158459)
* Fix categorize + topn pushdown [#154969](https://github.com/elastic/elasticsearch/pull/154969) (issue: [#154534](https://github.com/elastic/elasticsearch/issues/154534))
* Fix channel misalignment in union sub plans [#158174](https://github.com/elastic/elasticsearch/pull/158174) (issue: [#158164](https://github.com/elastic/elasticsearch/issues/158164))
* Fix dataset filters on file size, name, and modification time returning too few rows [#160256](https://github.com/elastic/elasticsearch/pull/160256)
* Fix delta and idelta with a window shorter than the time bucket [#155056](https://github.com/elastic/elasticsearch/pull/155056) (issue: [#151974](https://github.com/elastic/elasticsearch/issues/151974))
* Fix external-read failures returning HTTP 500 [#157178](https://github.com/elastic/elasticsearch/pull/157178)
* Fix filters on `_score` in runtime searches [#162178](https://github.com/elastic/elasticsearch/pull/162178) (issue: [#160804](https://github.com/elastic/elasticsearch/issues/160804))
* Fix format_reader profile counters in ES|QL external-source operators reporting zeros or accumulating across queries [#159615](https://github.com/elastic/elasticsearch/pull/159615)
* Fix full-text functions in `STATS ... WHERE` undercounting when grouped by a date bucket. Previously, a `MATCH`, `MATCH_PHRASE` or `:` filter in queries like `STATS COUNT(*) WHERE MATCH(message, "error") BY BUCKET(@timestamp, 1 hour)` could count too few matches, and some buckets returned 0. [#162351](https://github.com/elastic/elasticsearch/pull/162351) (issue: [#162338](https://github.com/elastic/elasticsearch/issues/162338))
* Fix incorrect error related to LIMIT for runtime KNN [#163631](https://github.com/elastic/elasticsearch/pull/163631) (issue: [#163612](https://github.com/elastic/elasticsearch/issues/163612))
* Fix incorrect rows and counts when filtering external datasets on metadata columns [#159070](https://github.com/elastic/elasticsearch/pull/159070)
* Fix inference tolerate-failures race [#157891](https://github.com/elastic/elasticsearch/pull/157891) (issue: [#157863](https://github.com/elastic/elasticsearch/issues/157863))
* Fix integer overflow in `SwissHash` tables [#165076](https://github.com/elastic/elasticsearch/pull/165076)
* Fix late-mat null-then-typed concat [#158160](https://github.com/elastic/elasticsearch/pull/158160)
* Fix logical operator folding on MV constants [#154950](https://github.com/elastic/elasticsearch/pull/154950) (issue: [#154079](https://github.com/elastic/elasticsearch/issues/154079))
* Fix multivalued dates in bucket pushdown [#166052](https://github.com/elastic/elasticsearch/pull/166052)
* Fix parquet dict offset 0 prefetch [#158153](https://github.com/elastic/elasticsearch/pull/158153)
* Fix partition_path literal binding and reject templates that cannot name distinct columns [#158510](https://github.com/elastic/elasticsearch/pull/158510)
* Fix prefetch breaker test race [#162083](https://github.com/elastic/elasticsearch/pull/162083) (issue: [#162013](https://github.com/elastic/elasticsearch/issues/162013))
* Fix queries containing `STATS` ... `WHERE` w/ `TO_TEXT` analyzer. Previously, queries like this were rejected with an error message saying "analyzer cannot be resolved without an analysis registry". [#161921](https://github.com/elastic/elasticsearch/pull/161921)
* Fix record loss after invalid bare token [#158987](https://github.com/elastic/elasticsearch/pull/158987)
* Fix relevance scoring for federated search [#160785](https://github.com/elastic/elasticsearch/pull/160785)
* Fix rounding in ES|QL variance state merging [#158769](https://github.com/elastic/elasticsearch/pull/158769) (issue: [#158668](https://github.com/elastic/elasticsearch/issues/158668))
* Fix small Parquet files being re-read from storage on every ES|QL query once their cached bytes expire [#162155](https://github.com/elastic/elasticsearch/pull/162155)
* Fix spurious WARN for incomplete batches in BidirectionalBatchExchangeClient on failure/cancellation path [#155510](https://github.com/elastic/elasticsearch/pull/155510)
* Fix the index count in type conflict errors for partially unmapped fields [#167512](https://github.com/elastic/elasticsearch/pull/167512)
* Fix type-conversion push-down past aggregate in `UnionAll` [#159624](https://github.com/elastic/elasticsearch/pull/159624) (issue: [#159358](https://github.com/elastic/elasticsearch/issues/159358))
* Fix unknown column error when the `IN` subquery is after `Fork` or `UnionAll` [#154323](https://github.com/elastic/elasticsearch/pull/154323) (issue: [#154304](https://github.com/elastic/elasticsearch/issues/154304))
* Fix views and subqueries dropping the implicit `_timeseries` column, and caller `LOAD_ALL` rejecting commands inside views [#166046](https://github.com/elastic/elasticsearch/pull/166046)
* Fix wrong `SORT`+`LIMIT` rows for INT32 decimal/date/uint32 declared integer [#159889](https://github.com/elastic/elasticsearch/pull/159889)
* Fix wrong and failed Parquet reads of temporal and unsigned columns; TIME now reads as a time of day [#161976](https://github.com/elastic/elasticsearch/pull/161976)
* Fixes bug with `geo_shapes` from H3 cells crossing dateline [#157741](https://github.com/elastic/elasticsearch/pull/157741) (issue: [#157675](https://github.com/elastic/elasticsearch/issues/157675))
* Fold COUNT(*) from assigned splits [#161689](https://github.com/elastic/elasticsearch/pull/161689)
* Forward `attachMetrics` in storage decorators [#161565](https://github.com/elastic/elasticsearch/pull/161565)
* Gracefully handle non-existing histograms in `TS` `BUCKET` queries [#158529](https://github.com/elastic/elasticsearch/pull/158529) (issue: [#158504](https://github.com/elastic/elasticsearch/issues/158504))
* Guard late TopN threshold rebuild [#161738](https://github.com/elastic/elasticsearch/pull/161738) (issues: [#161394](https://github.com/elastic/elasticsearch/issues/161394), [#161473](https://github.com/elastic/elasticsearch/issues/161473))
* Handle `TopologyException` in binary spatial geometry ops [#153484](https://github.com/elastic/elasticsearch/pull/153484) (issues: [#152308](https://github.com/elastic/elasticsearch/issues/152308), [#152309](https://github.com/elastic/elasticsearch/issues/152309))
* Handle disconnected CPS remotes on exception [#160873](https://github.com/elastic/elasticsearch/pull/160873)
* Honor an explicit `format` on multi-file external reads, and report why an external object could not be read [#155035](https://github.com/elastic/elasticsearch/pull/155035)
* Honor async GET wait timeout [#165417](https://github.com/elastic/elasticsearch/pull/165417)
* Honor async STOP that arrives before compute starts [#166093](https://github.com/elastic/elasticsearch/pull/166093)
* Ignore docs links in storage-path guard [#160892](https://github.com/elastic/elasticsearch/pull/160892) (issue: [#160885](https://github.com/elastic/elasticsearch/issues/160885))
* Ignore null metrics for mixed downsampled and regular indices [#163836](https://github.com/elastic/elasticsearch/pull/163836)
* Improve error messages for unsupported nested view and subqueries [#152996](https://github.com/elastic/elasticsearch/pull/152996) (issue: [#149396](https://github.com/elastic/elasticsearch/issues/149396))
* Keep Java-only number spellings as text in external data sources [#166069](https://github.com/elastic/elasticsearch/pull/166069)
* Keep Parquet ±0 and NaN in float filters [#165769](https://github.com/elastic/elasticsearch/pull/165769)
* Keep TEXT type on `TS` non-dimension groupings [#161912](https://github.com/elastic/elasticsearch/pull/161912)
* Keep and validate the other arguments of `TO_LONG`, `TO_INTEGER` and `TO_IP` on union types [#167494](https://github.com/elastic/elasticsearch/pull/167494)
* Keep factory bugs as 500s [#166096](https://github.com/elastic/elasticsearch/pull/166096)
* Keep gzip concat over HTTP/S3 [#161701](https://github.com/elastic/elasticsearch/pull/161701)
* Keep limited spatial scans on SHARD [#164291](https://github.com/elastic/elasticsearch/pull/164291)
* Keep one schema file when partitions prune [#161102](https://github.com/elastic/elasticsearch/pull/161102)
* Keep sparse cols in non-strict overlay [#159997](https://github.com/elastic/elasticsearch/pull/159997)
* Keep storage lease for operator life [#158777](https://github.com/elastic/elasticsearch/pull/158777)
* Keep the null bucket in single-point `ROUND_TO` pushdown [#162638](https://github.com/elastic/elasticsearch/pull/162638) (issue: [#161633](https://github.com/elastic/elasticsearch/issues/161633))
* Keep the store fault when an external-read retry is refused [#166116](https://github.com/elastic/elasticsearch/pull/166116)
* Key external footers by object version [#161970](https://github.com/elastic/elasticsearch/pull/161970)
* Load a column that a sibling subquery has from `_source` under LOAD_ALL [#164237](https://github.com/elastic/elasticsearch/pull/164237) (issues: [#162512](https://github.com/elastic/elasticsearch/issues/162512), [#164545](https://github.com/elastic/elasticsearch/issues/164545))
* Load numeric values from stored fields [#155186](https://github.com/elastic/elasticsearch/pull/155186) (issue: [#138019](https://github.com/elastic/elasticsearch/issues/138019))
* Log circuit breaker trips at WARN, not ERROR [#155375](https://github.com/elastic/elasticsearch/pull/155375)
* Make `DELTA` results independent of the order in which partial results are merged [#162471](https://github.com/elastic/elasticsearch/pull/162471) (issues: [#163280](https://github.com/elastic/elasticsearch/issues/163280), [#159710](https://github.com/elastic/elasticsearch/issues/159710), [#162319](https://github.com/elastic/elasticsearch/issues/162319), [#163279](https://github.com/elastic/elasticsearch/issues/163279))
* Make `ENRICH` scope local to subqueries [#153296](https://github.com/elastic/elasticsearch/pull/153296)
* Make `MIN` and `MAX` skip `NaN` values [#165894](https://github.com/elastic/elasticsearch/pull/165894)
* Make metadata-only `COUNT`, `MIN`, and `MAX` match the scan under `first_file_wins` [#158858](https://github.com/elastic/elasticsearch/pull/158858)
* Make the Query DSL filter pushdown check the transport version of emitted functions [#159911](https://github.com/elastic/elasticsearch/pull/159911) (issue: [#159672](https://github.com/elastic/elasticsearch/issues/159672))
* Match CSV and TSV columns by header name under `first_file_wins` [#161120](https://github.com/elastic/elasticsearch/pull/161120)
* Merge score metadata attributes from sub-queries [#162718](https://github.com/elastic/elasticsearch/pull/162718) (issues: [#159746](https://github.com/elastic/elasticsearch/issues/159746), [#161746](https://github.com/elastic/elasticsearch/issues/161746))
* Name CSV record-probe cancel as read [#166112](https://github.com/elastic/elasticsearch/pull/166112)
* Name the cancel phase at read-time probe [#165818](https://github.com/elastic/elasticsearch/pull/165818)
* Name the file, column, and codec when a Parquet page fails to decompress [#166092](https://github.com/elastic/elasticsearch/pull/166092)
* Open streams after segmentator admission [#160851](https://github.com/elastic/elasticsearch/pull/160851)
* Parallelize newline split discovery for large external text files [#155009](https://github.com/elastic/elasticsearch/pull/155009)
* Pool Parquet heap buffers across files [#159254](https://github.com/elastic/elasticsearch/pull/159254)
* Prefer resuming drivers over new drivers [#163667](https://github.com/elastic/elasticsearch/pull/163667)
* Prevent premature EOF on streaming chunks [#161741](https://github.com/elastic/elasticsearch/pull/161741) (issues: [#161666](https://github.com/elastic/elasticsearch/issues/161666), [#161664](https://github.com/elastic/elasticsearch/issues/161664), [#161557](https://github.com/elastic/elasticsearch/issues/161557))
* Prevent valid dataset and data source PUT requests from failing on lagging nodes [#159034](https://github.com/elastic/elasticsearch/pull/159034)
* Promote null filler from date to `date_nanos` in fork branch after implicit casting in `UnionAll` [#161323](https://github.com/elastic/elasticsearch/pull/161323)
* Propagate breaker trips in CSV sampling [#161695](https://github.com/elastic/elasticsearch/pull/161695)
* Prune listings of ** globs by partition [#158464](https://github.com/elastic/elasticsearch/pull/158464)
* Push Evals past many Projects in one pass [#161251](https://github.com/elastic/elasticsearch/pull/161251)
* Re-apply S3 endpoint rule at read and connection-test time [#160341](https://github.com/elastic/elasticsearch/pull/160341)
* Read Parquet LZ4 pages that carry no Hadoop framing [#165833](https://github.com/elastic/elasticsearch/pull/165833)
* Read Parquet footers larger than the footer-cache entry cap [#158778](https://github.com/elastic/elasticsearch/pull/158778)
* Read all members of multi-member gzip [#161431](https://github.com/elastic/elasticsearch/pull/161431)
* Reassign external splits when a data node is unreachable at dispatch [#159750](https://github.com/elastic/elasticsearch/pull/159750)
* Recover from a concurrent first read of a non-us-east-1 S3 bucket without an explicit region [#166008](https://github.com/elastic/elasticsearch/pull/166008)
* Refund HTTP async cancel buffer [#161622](https://github.com/elastic/elasticsearch/pull/161622)
* Refund canceled S3 read buffers [#160554](https://github.com/elastic/elasticsearch/pull/160554)
* Refuse non-whole decimals in whole-number reads [#160198](https://github.com/elastic/elasticsearch/pull/160198)
* Refuse unsupported Parquet codec as 400 [#166018](https://github.com/elastic/elasticsearch/pull/166018)
* Reject full-text functions in `WHERE` clauses that cannot be pushed to data nodes [#154956](https://github.com/elastic/elasticsearch/pull/154956) (issue: [#154871](https://github.com/elastic/elasticsearch/issues/154871))
* Reject grouping functions in agg parameters [#160529](https://github.com/elastic/elasticsearch/pull/160529) (issue: [#160364](https://github.com/elastic/elasticsearch/issues/160364))
* Reject untyped null FORK column again [#165407](https://github.com/elastic/elasticsearch/pull/165407) (issue: [#165404](https://github.com/elastic/elasticsearch/issues/165404))
* Release Parquet open-time window after row-group filter [#161566](https://github.com/elastic/elasticsearch/pull/161566)
* Release Parquet pre-warm after row filter [#161614](https://github.com/elastic/elasticsearch/pull/161614)
* Remove `MarkJoin` synthetic fields from merge plan output [#162765](https://github.com/elastic/elasticsearch/pull/162765)
* Report bytes when a limit closes drivers [#160786](https://github.com/elastic/elasticsearch/pull/160786)
* Report invalid external data source settings as client errors [#155037](https://github.com/elastic/elasticsearch/pull/155037)
* Report undeterminizable `_source` filters as a bad request and reuse the ES|QL source loader while the shard and requested source paths are unchanged [#158621](https://github.com/elastic/elasticsearch/pull/158621)
* Request filter support for logical views [#156879](https://github.com/elastic/elasticsearch/pull/156879)
* Rescue stalled byte-budget heads and warn on no grants [#161502](https://github.com/elastic/elasticsearch/pull/161502)
* Resolve references to a repeated `STATS` grouping alias to the last grouping with that name, including when it's an unmapped field [#166786](https://github.com/elastic/elasticsearch/pull/166786) (issue: [#165753](https://github.com/elastic/elasticsearch/issues/165753))
* Restore COUNT() in function metadata [#158161](https://github.com/elastic/elasticsearch/pull/158161)
* Restore security context on async external storage reads [#165836](https://github.com/elastic/elasticsearch/pull/165836)
* Restrict ES|QL enrich lookup to enrich indices [#162524](https://github.com/elastic/elasticsearch/pull/162524)
* Resume whole-file gzip reads that hit an early end of file, and fail them as HTTP 503 instead of HTTP 400 [#158658](https://github.com/elastic/elasticsearch/pull/158658)
* Retry S3 open-time transport faults [#158673](https://github.com/elastic/elasticsearch/pull/158673)
* Retry enrich lookups on another shard copy [#161683](https://github.com/elastic/elasticsearch/pull/161683)
* Return 400 for a corrupt Parquet page [#166017](https://github.com/elastic/elasticsearch/pull/166017)
* Return an empty result when exclusions cancel out every concrete index in `FROM`, such as `FROM x,-x` and `FROM nomatch*,-x` [#167474](https://github.com/elastic/elasticsearch/pull/167474) (issue: [#147862](https://github.com/elastic/elasticsearch/issues/147862))
* Search refresh-blocked indices that are ready for search [#161108](https://github.com/elastic/elasticsearch/pull/161108)
* Share a bounded glob listing instead of copying it per query [#161901](https://github.com/elastic/elasticsearch/pull/161901)
* Skip dataset leaves inside views in request filter [#161984](https://github.com/elastic/elasticsearch/pull/161984) (issue: [#161957](https://github.com/elastic/elasticsearch/issues/161957))
* Skip dominated parquet group on re-ticket [#162076](https://github.com/elastic/elasticsearch/pull/162076)
* Skip sync dictionary reads in Parquet row-group filtering [#165759](https://github.com/elastic/elasticsearch/pull/165759)
* Skip synthetic attributes when `DEDUP` groups a union [#162180](https://github.com/elastic/elasticsearch/pull/162180)
* Skip vanished dirs in fingerprint census [#159335](https://github.com/elastic/elasticsearch/pull/159335) (issue: [#157937](https://github.com/elastic/elasticsearch/issues/157937))
* Sparkline fixes [#159586](https://github.com/elastic/elasticsearch/pull/159586) (issue: [#159503](https://github.com/elastic/elasticsearch/issues/159503))
* Split CSV and TSV files on newlines unless `multiline_fields` is `true` [#161813](https://github.com/elastic/elasticsearch/pull/161813)
* Stop HTTP cancel test thread leak [#161846](https://github.com/elastic/elasticsearch/pull/161846) (issue: [#161773](https://github.com/elastic/elasticsearch/issues/161773))
* Stop drain EOF on ready-not-exhausted [#162024](https://github.com/elastic/elasticsearch/pull/162024) (issue: [#161910](https://github.com/elastic/elasticsearch/issues/161910))
* Stop wrapping Parquet I/O as HTTP 400 `IllegalArgumentException` [#157247](https://github.com/elastic/elasticsearch/pull/157247)
* Strip UTF-8 BOM at file start for CSV/TSV [#159867](https://github.com/elastic/elasticsearch/pull/159867)
* Suppress format-key errors on bad-scheme resource [#159873](https://github.com/elastic/elasticsearch/pull/159873)
* Surface breaker trips from S3/HTTP reads as 429 [#158308](https://github.com/elastic/elasticsearch/pull/158308)
* Treat `unsigned_long` counter fields as unsupported in ES|QL [#149259](https://github.com/elastic/elasticsearch/pull/149259) (issue: [#148032](https://github.com/elastic/elasticsearch/issues/148032))
* Type HTTP 200 truncated reads like 206/S3 [#159716](https://github.com/elastic/elasticsearch/pull/159716)
* Uncharge Parquet GET before circuit breaker exception [#159336](https://github.com/elastic/elasticsearch/pull/159336) (issue: [#158809](https://github.com/elastic/elasticsearch/issues/158809))
* Validate `schema_sample_size` against the dataset's file format at PUT time; ignore it with a warning at query time [#157418](https://github.com/elastic/elasticsearch/pull/157418) (issue: [#155636](https://github.com/elastic/elasticsearch/issues/155636))
* Validate dataset config values at PUT time [#157197](https://github.com/elastic/elasticsearch/pull/157197)
* Verify full-text functions in `STATS` filters [#166903](https://github.com/elastic/elasticsearch/pull/166903)
* Wake a producer parked on `waitForReady()` when its buffer is finished [#161731](https://github.com/elastic/elasticsearch/pull/161731)
* Wake parquet iterator after dominated skip [#161935](https://github.com/elastic/elasticsearch/pull/161935)
* Widen LONG + DOUBLE to double across files [#158772](https://github.com/elastic/elasticsearch/pull/158772)
* [datasets] Delimiter, quote, and escape settings - remove newline and carriage return from error message since they're invalid values [#160683](https://github.com/elastic/elasticsearch/pull/160683)
* `LuceneSourceOperator` should take into consideration the buffered rows and don't yet mark as finished [#158646](https://github.com/elastic/elasticsearch/pull/158646) (issue: [#158609](https://github.com/elastic/elasticsearch/issues/158609))

Engine:
* Revert "Ensure flush during internal refresh is only performed on stateless realtime get path" [#159689](https://github.com/elastic/elasticsearch/pull/159689)

Highlighting:
* Preserve highlighting token filtering for shared automata [#164062](https://github.com/elastic/elasticsearch/pull/164062)

Indices APIs:
* Fix invalid `index.mode` leaking internal enum path [#157015](https://github.com/elastic/elasticsearch/pull/157015)
* Update AI index datastream template to remove columnar mode [#156056](https://github.com/elastic/elasticsearch/pull/156056)

Inference:
* Accept explicit null optional fields in OpenAI chat completion chunks [#161184](https://github.com/elastic/elasticsearch/pull/161184)
* Fix Amazon Bedrock streaming requests hanging on failure, and skip reasoning content deltas from models such as Claude Sonnet 5 [#162016](https://github.com/elastic/elasticsearch/pull/162016)
* Fix Bedrock chat streaming when a response includes reasoning content [#161271](https://github.com/elastic/elasticsearch/pull/161271)
* Fix CCE for non-object settings in inference PUT [#164075](https://github.com/elastic/elasticsearch/pull/164075)
* Fix Vertex AI tool results being merged with user text [#166907](https://github.com/elastic/elasticsearch/pull/166907) (issue: [#166165](https://github.com/elastic/elasticsearch/issues/166165))
* Handle null rate limit settings [#160806](https://github.com/elastic/elasticsearch/pull/160806) (issue: [#160803](https://github.com/elastic/elasticsearch/issues/160803))
* Preserve status code for Amazon Bedrock service failures [#161874](https://github.com/elastic/elasticsearch/pull/161874)
* Stop retrying HTTP 413 errors for EIS document extraction [#167534](https://github.com/elastic/elasticsearch/pull/167534)
* [Inference API] Disable automatic retries in the outbound http client [#164841](https://github.com/elastic/elasticsearch/pull/164841)
* [Inference API] Force HTTP/1 in the outbound client [#164806](https://github.com/elastic/elasticsearch/pull/164806)

Infra/Core:
* Fix NPE for script fields without a script [#165155](https://github.com/elastic/elasticsearch/pull/165155)
* When Elasticsearch starts it collects user-supplied JVM options. Direct control of JVM options is not supported. `JAVA_TOOL_OPTIONS` and `_JAVA_OPTIONS` were already ignored. `JDK_JAVA_OPTIONS` is now also ignored. Use `jvm.options.d` or `ES_JAVA_OPTS` to pass JVM parameters to Elasticsearch. [#157935](https://github.com/elastic/elasticsearch/pull/157935)

Infra/Logging:
* Guard `StatusLogger` forwarder against re-entrant logging [#160663](https://github.com/elastic/elasticsearch/pull/160663)

Infra/Metrics:
* Add APM default buckets to OTel SDK histograms [#153429](https://github.com/elastic/elasticsearch/pull/153429)
* Fix JVM metrics value [#155770](https://github.com/elastic/elasticsearch/pull/155770)
* Fix NPE when draining metrics buffer on shutdown [#163966](https://github.com/elastic/elasticsearch/pull/163966)
* Fix `NullPointerException` in index-mode stats when a node reports an unknown mode [#154646](https://github.com/elastic/elasticsearch/pull/154646) (issue: [#154461](https://github.com/elastic/elasticsearch/issues/154461))
* Read secure settings before they are closed [#162890](https://github.com/elastic/elasticsearch/pull/162890)
* Register gauges after the initialization to avoid caching noop [#156798](https://github.com/elastic/elasticsearch/pull/156798)

Infra/Plugins:
* Fix stable plugin entitlement policy [#158079](https://github.com/elastic/elasticsearch/pull/158079) (issue: [#157751](https://github.com/elastic/elasticsearch/issues/157751))

Infra/REST API:
* Add mandatory date header to HTTP responses [#157422](https://github.com/elastic/elasticsearch/pull/157422) (issue: [#157382](https://github.com/elastic/elasticsearch/issues/157382))

Infra/Scripting:
* Fix method references to script-aware methods through def [#160589](https://github.com/elastic/elasticsearch/pull/160589)
* Keep allocation estimators allocation-free [#161183](https://github.com/elastic/elasticsearch/pull/161183)
* Make plugin `@allocates` estimator classes linkable from generated scripts [#158779](https://github.com/elastic/elasticsearch/pull/158779)

Infra/Settings:
* Tolerate existing archived settings in file-based settings updates [#158420](https://github.com/elastic/elasticsearch/pull/158420)

Ingest Node:
* Make ip_location/geoip location map mutable [#166696](https://github.com/elastic/elasticsearch/pull/166696)

Logs:
* Fixed a bug where FLS did not always filter companion fields correctly [#165470](https://github.com/elastic/elasticsearch/pull/165470)
* Make flattened companions follow FLS of parent [#165631](https://github.com/elastic/elasticsearch/pull/165631)

Machine Learning:
* Carry the caller's cloud credential to the master for datafeeds embedded in `PUT _ml/anomaly_detectors` [#160842](https://github.com/elastic/elasticsearch/pull/160842)
* Detect level changes which coincide with detecting new seasonality [#3209](https://github.com/elastic/ml-cpp/pull/3209) (issue: [#2730](https://github.com/elastic/ml-cpp/issues/2730))
* Fail closed on incomplete `TorchScript` pre-load state-hook scan [#3149](https://github.com/elastic/ml-cpp/pull/3149)
* Fail gracefully when restoring a categorizer with an out-of-range token ID [#3143](https://github.com/elastic/ml-cpp/pull/3143)
* Fix adaptive allocations stuck at 0 with min >= 1 [#166647](https://github.com/elastic/elasticsearch/pull/166647) (issue: [#166510](https://github.com/elastic/elasticsearch/issues/166510))
* Fix flaky concurrent LFU cache count invariant under lock timeouts [#3090](https://github.com/elastic/ml-cpp/pull/3090)
* Keep adaptive allocations idle time across master failover [#166673](https://github.com/elastic/elasticsearch/pull/166673) (issue: [#165057](https://github.com/elastic/elasticsearch/issues/165057))
* Mark ML controller non-dumpable before accepting commands [#3081](https://github.com/elastic/ml-cpp/pull/3081)
* Register `CoordinatedInferenceAction` when NLP is disabled [#160593](https://github.com/elastic/elasticsearch/pull/160593)
* Reject TorchScript custom state hooks before load and forbid inductor::_reinterpret_tensor [#3078](https://github.com/elastic/ml-cpp/pull/3078)
* Reject non-native ABIs in ML seccomp filter (socketcall/getuid collision) [#3080](https://github.com/elastic/ml-cpp/pull/3080)
* Remove capping adaptive allocations on currently available memory [#160883](https://github.com/elastic/elasticsearch/pull/160883)
* Return a circuit breaker error when a model definition exceeds the maximum stream size [#167847](https://github.com/elastic/elasticsearch/pull/167847) (issue: [#159563](https://github.com/elastic/elasticsearch/issues/159563))
* Revert native RSS accounting; keep trained model stats fields [#160924](https://github.com/elastic/elasticsearch/pull/160924)
* Skip index verification for datafeeds with no local indices [#166544](https://github.com/elastic/elasticsearch/pull/166544)
* Stabilize uncertain trend forecasts [#3189](https://github.com/elastic/ml-cpp/pull/3189) (issue: [#2772](https://github.com/elastic/ml-cpp/issues/2772))
* The change_point aggregation now honors gap_policy [#155083](https://github.com/elastic/elasticsearch/pull/155083) (issue: [#154973](https://github.com/elastic/elasticsearch/issues/154973))

Mapping:
* Correct error message when trying to run queries against archive index points-based fields (numeric, geo_point, date) that have no `doc_values` [#166841](https://github.com/elastic/elasticsearch/pull/166841) (issue: [#166769](https://github.com/elastic/elasticsearch/issues/166769))
* Correctly load nested document source from `SearchExecutionContext`. Fixes a bug where phrase queries against match_only_text fields would not return results for nested documents, because the wrong source document would be loaded to check term positions. [#156803](https://github.com/elastic/elasticsearch/pull/156803) (issue: [#132352](https://github.com/elastic/elasticsearch/issues/132352))
* Emit warnings when duplicate dynamic template names are detected [#157150](https://github.com/elastic/elasticsearch/pull/157150) (issue: [#151416](https://github.com/elastic/elasticsearch/issues/151416))
* Exclude non-indexed and columnar vectors from `_source` [#158528](https://github.com/elastic/elasticsearch/pull/158528)
* Fall back to ignored source for oversized array offsets [#163007](https://github.com/elastic/elasticsearch/pull/163007) (issue: [#162980](https://github.com/elastic/elasticsearch/issues/162980))
* Fix `NullPointerException` in nested `inner_hits` backward doc access [#158382](https://github.com/elastic/elasticsearch/pull/158382)
* Fix `copy_to` destination values leaking into synthetic `_source` under FLS [#157687](https://github.com/elastic/elasticsearch/pull/157687) (issue: [#156629](https://github.com/elastic/elasticsearch/issues/156629))
* Fix `doc_values: false` conflicting with the default on `binary`, `text` and `match_only_text` fields [#163205](https://github.com/elastic/elasticsearch/pull/163205)
* Fix `docvalue_fields` on range fields [#161334](https://github.com/elastic/elasticsearch/pull/161334) (issue: [#74111](https://github.com/elastic/elasticsearch/issues/74111))
* Fix synthetic source bugs with subobjects:false arrays [#160012](https://github.com/elastic/elasticsearch/pull/160012)
* Match the key exactly in case-insensitive queries on flattened keys, and run prefix queries on keys without terms [#163129](https://github.com/elastic/elasticsearch/pull/163129)

PromQL:
* Fix PromQL `topk()` over already-aggregated vectors such as `sum by (...)` [#154717](https://github.com/elastic/elasticsearch/pull/154717)
* Fix PromQL selectors such as `{__name__="tx",host="a"}` and `{"tx",host="a"}` to filter like `tx{host="a"}` [#161113](https://github.com/elastic/elasticsearch/pull/161113)
* Fix `NullPointerException` in PROMQL parsing when index-pattern is used for non-index params [#153633](https://github.com/elastic/elasticsearch/pull/153633) (issue: [#148338](https://github.com/elastic/elasticsearch/issues/148338))
* Reject PromQL binary ops between metrics in separate series [#161248](https://github.com/elastic/elasticsearch/pull/161248)
* Return Prometheus errors for invalid query params [#161104](https://github.com/elastic/elasticsearch/pull/161104)

Recovery:
* Do not prewarm `_id`'s for indices with synthetic ids [#157882](https://github.com/elastic/elasticsearch/pull/157882)
* Fix stale columnar id slot in `LuceneChangesSnapshot` [#156793](https://github.com/elastic/elasticsearch/pull/156793) (issue: [#152005](https://github.com/elastic/elasticsearch/issues/152005))
* Only `ABORT` recovery if the recovering shard is closed [#164034](https://github.com/elastic/elasticsearch/pull/164034)

Reindex:
* Charge remote reindex HTTP buffers to request breaker [#153838](https://github.com/elastic/elasticsearch/pull/153838)

SLM:
* Fixing slm history failure log level on shutdown [#165261](https://github.com/elastic/elasticsearch/pull/165261) (issue: [#160463](https://github.com/elastic/elasticsearch/issues/160463))
* Make SnapshotHistoryStore retry indexing history data on EsRejectedExecutionException [#156849](https://github.com/elastic/elasticsearch/pull/156849) (issue: [#141887](https://github.com/elastic/elasticsearch/issues/141887))

SQL:
* Limit size of sql query [#144630](https://github.com/elastic/elasticsearch/pull/144630)

Search:
* Allow more than 1 thread for freeing contexts [#156779](https://github.com/elastic/elasticsearch/pull/156779)
* Break kNN top-k score ties by internal Lucene doc ID [#166716](https://github.com/elastic/elasticsearch/pull/166716)
* Cancel rewrite async actions and query-time inference with the search [#159910](https://github.com/elastic/elasticsearch/pull/159910)
* Compare normalized sort fields in `BottomSortValuesCollector` [#168051](https://github.com/elastic/elasticsearch/pull/168051)
* Complex patterns on wildcard field resolves into `IllegalArgumentException` [#160868](https://github.com/elastic/elasticsearch/pull/160868) (issue: [#160798](https://github.com/elastic/elasticsearch/issues/160798))
* Do not include internal `TaskCancelledException` in search response [#155800](https://github.com/elastic/elasticsearch/pull/155800)
* Extend case_insensitive queries to use Unicode simple case folding (previously ASCII-only) [#153513](https://github.com/elastic/elasticsearch/pull/153513) (issue: [#95120](https://github.com/elastic/elasticsearch/issues/95120))
* Fail gracefully phrase queries and phrase prefix queries over `match_only_text` when index=false [#160724](https://github.com/elastic/elasticsearch/pull/160724) (issue: [#160320](https://github.com/elastic/elasticsearch/issues/160320))
* Fix `bitmap_terms` clause and memory accounting [#155435](https://github.com/elastic/elasticsearch/pull/155435)
* Fix `minimum_should_match` being ignored by `query_string` and `simple_query_string` on text fields with `index: false` [#163538](https://github.com/elastic/elasticsearch/pull/163538) (issue: [#163537](https://github.com/elastic/elasticsearch/issues/163537))
* Fix `t_test` aggregation losing values of sample B when used as a sub-aggregation [#166666](https://github.com/elastic/elasticsearch/pull/166666) (issue: [#164886](https://github.com/elastic/elasticsearch/issues/164886))
* Fix case-insensitive queries on `wildcard` fields [#164741](https://github.com/elastic/elasticsearch/pull/164741) (issue: [#164444](https://github.com/elastic/elasticsearch/issues/164444))
* Fix deserialization issue with `ShardFieldStats` in stateless context [#153312](https://github.com/elastic/elasticsearch/pull/153312)
* Fix hash table corruption on breaker trip [#157017](https://github.com/elastic/elasticsearch/pull/157017) (issue: [#155710](https://github.com/elastic/elasticsearch/issues/155710))
* Fix knn filters on nested vectors that returned no hits or the wrong hits [#162962](https://github.com/elastic/elasticsearch/pull/162962) (issue: [#162694](https://github.com/elastic/elasticsearch/issues/162694))
* Fix relocated point-in-time context leak when closed before first search [#158159](https://github.com/elastic/elasticsearch/pull/158159) (issue: [#157873](https://github.com/elastic/elasticsearch/issues/157873))
* Fix the final reduce when batched node responses have no aggregations [#167044](https://github.com/elastic/elasticsearch/pull/167044) (issue: [#165747](https://github.com/elastic/elasticsearch/issues/165747))
* Improve Unicode support in `VersionFieldWildcardQuery` [#153529](https://github.com/elastic/elasticsearch/pull/153529)
* Let PITs on same commit share same `SegmentReaders` after relocation [#153944](https://github.com/elastic/elasticsearch/pull/153944) (issue: [#152965](https://github.com/elastic/elasticsearch/issues/152965))
* Preserve ElasticSearchException status in TermVectorsService [#161894](https://github.com/elastic/elasticsearch/pull/161894) (issue: [#161273](https://github.com/elastic/elasticsearch/issues/161273))
* Preserve early termination when merging batched search results [#165874](https://github.com/elastic/elasticsearch/pull/165874)
* Preserve position gaps in graph phrase queries [#152931](https://github.com/elastic/elasticsearch/pull/152931) (issues: [#86021](https://github.com/elastic/elasticsearch/issues/86021), [#28838](https://github.com/elastic/elasticsearch/issues/28838))
* Print field name in `BinaryDocValuesRangeQuery` description [#161335](https://github.com/elastic/elasticsearch/pull/161335) (issue: [#98271](https://github.com/elastic/elasticsearch/issues/98271))
* Return 400 instead of 500 when a search pattern is too complex to determinize [#161069](https://github.com/elastic/elasticsearch/pull/161069)
* Return empty nested source when path resolves to no objects [#157701](https://github.com/elastic/elasticsearch/pull/157701) (issue: [#157645](https://github.com/elastic/elasticsearch/issues/157645))
* Skip fetch-phase re-scoring in linear retriever [#166361](https://github.com/elastic/elasticsearch/pull/166361) (issue: [#164391](https://github.com/elastic/elasticsearch/issues/164391))
* Test diversify retriever with string-encoded vectors stored in source [#160922](https://github.com/elastic/elasticsearch/pull/160922) (issue: [#156942](https://github.com/elastic/elasticsearch/issues/156942))
* Update diversify retriever to get diversification field embeddings [#157203](https://github.com/elastic/elasticsearch/pull/157203) (issue: [#154748](https://github.com/elastic/elasticsearch/issues/154748))
* Update diversify retriever to return an error when diversifying on a field that cannot produce dense embeddings [#157427](https://github.com/elastic/elasticsearch/pull/157427) (issue: [#157200](https://github.com/elastic/elasticsearch/issues/157200))
* Wildcard/Regex on keyed flattened fields should return 4xx [#157160](https://github.com/elastic/elasticsearch/pull/157160) (issue: [#157064](https://github.com/elastic/elasticsearch/issues/157064))

Searchable Snapshots:
* Fix duplicated/dropped buffers in Azure uploads [#159805](https://github.com/elastic/elasticsearch/pull/159805)

Security:
* Fix audit URI parsing when # precedes ? [#166774](https://github.com/elastic/elasticsearch/pull/166774)

Snapshot/Restore:
* Fail aborted shard clones after master failover [#165959](https://github.com/elastic/elasticsearch/pull/165959)
* Record `forceMergeUUID` for expunge-deletes merges [#156606](https://github.com/elastic/elasticsearch/pull/156606) (issue: [#102395](https://github.com/elastic/elasticsearch/issues/102395))
* Report finalizing snapshots' status as incomplete [#155241](https://github.com/elastic/elasticsearch/pull/155241) (issue: [#155212](https://github.com/elastic/elasticsearch/issues/155212))
* Use `Set<SnapshotId>` for snapshots deletion [#161660](https://github.com/elastic/elasticsearch/pull/161660) (issue: [#122036](https://github.com/elastic/elasticsearch/issues/122036))

Suggesters:
* Omit completion suggestion options missing fetch results [#155033](https://github.com/elastic/elasticsearch/pull/155033) (issue: [#32467](https://github.com/elastic/elasticsearch/issues/32467))

TSDB:
* Expose OTel and Prometheus plugin enabled settings [#154951](https://github.com/elastic/elasticsearch/pull/154951)
* Fix EARLIEST in TS queries [#166557](https://github.com/elastic/elasticsearch/pull/166557)
* Fix T-Digest `percentile_rank` using different interpolation than quantiles [#156413](https://github.com/elastic/elasticsearch/pull/156413)
* Fix `date_nanos` time-series aggregations [#154547](https://github.com/elastic/elasticsearch/pull/154547)
* Preserve doc id iterator in singleton double views [#162323](https://github.com/elastic/elasticsearch/pull/162323)
* Update TSDB time series range immediately when elected master [#167005](https://github.com/elastic/elasticsearch/pull/167005)

Transform:
* Skip index resolution when there are no local indices [#166706](https://github.com/elastic/elasticsearch/pull/166706)

Vector Search:
* Apply sequential read advice during vector merges [#153423](https://github.com/elastic/elasticsearch/pull/153423)
* Avoid blocking unrelated Arena closes during vector bulk scoring [#160900](https://github.com/elastic/elasticsearch/pull/160900)
* Fix bf16 squared distance for near-duplicate vectors [#158865](https://github.com/elastic/elasticsearch/pull/158865)
* Keep best overspill score in IVF leaf dedup [#166366](https://github.com/elastic/elasticsearch/pull/166366) (issue: [#164853](https://github.com/elastic/elasticsearch/issues/164853))
* Return no docs for unmapped `dense_vector` query [#156728](https://github.com/elastic/elasticsearch/pull/156728) (issue: [#154361](https://github.com/elastic/elasticsearch/issues/154361))



## 9.4.10 [elasticsearch-9.4.10-release-notes]

### Highlights [elasticsearch-9.4.10-highlights]

::::{dropdown} Security advisory
This release contains security fixes. Please see our [security advisory](https://discuss.elastic.co/c/announcements/security-announcements/31) for more details.
::::

### Features and enhancements [elasticsearch-9.4.10-features-enhancements]

Infra/Core:
* Bump bundled JDK to 27.0.1.1 [#166388](https://github.com/elastic/elasticsearch/pull/166388)
* Upgrade ASM to 9.11.1 [#164365](https://github.com/elastic/elasticsearch/pull/164365)


### Fixes [elasticsearch-9.4.10-fixes]

Aggregations:
* Keep the index sort's missing value when rounding composite sources [#165495](https://github.com/elastic/elasticsearch/pull/165495) (issue: [#165493](https://github.com/elastic/elasticsearch/issues/165493))

Authorization:
* Fix(security): hide doc values skippers of FLS-hidden fields [#163541](https://github.com/elastic/elasticsearch/pull/163541)

CCR:
* Retry CCR if remote unavailable [#165885](https://github.com/elastic/elasticsearch/pull/165885)

Codec:
* Use confined arenas for temporary files when writing stored fields [#164482](https://github.com/elastic/elasticsearch/pull/164482)

ES|QL:
* Emit the top docs of a driver that ends after the status interval [#164595](https://github.com/elastic/elasticsearch/pull/164595)
* Fail cancelled queries instead of returning partial results [#163047](https://github.com/elastic/elasticsearch/pull/163047) (issue: [#162919](https://github.com/elastic/elasticsearch/issues/162919))
* Keep implicit @timestamp off STATS groupings [#164602](https://github.com/elastic/elasticsearch/pull/164602) (issue: [#164599](https://github.com/elastic/elasticsearch/issues/164599))
* Truncate invalid input in ES|QL TO_IP warnings [#163347](https://github.com/elastic/elasticsearch/pull/163347) (issue: [#163299](https://github.com/elastic/elasticsearch/issues/163299))

Geo:
* Fix handling degenerated polygons in vector tiles [#164949](https://github.com/elastic/elasticsearch/pull/164949) (issue: [#164908](https://github.com/elastic/elasticsearch/issues/164908))

Infra/Core:
* Fix race when reading reindex data stream status [#164604](https://github.com/elastic/elasticsearch/pull/164604) (issue: [#164473](https://github.com/elastic/elasticsearch/issues/164473))

Infra/Scripting:
* Turn off ASM compute limits in Painless [#166227](https://github.com/elastic/elasticsearch/pull/166227)

Machine Learning:
* Fix NPE in transform stats without a node [#165935](https://github.com/elastic/elasticsearch/pull/165935)

Mapping:
* Keep existing `semantic_text` inference_id on mapping updates that omit it [#165645](https://github.com/elastic/elasticsearch/pull/165645)
* Load stored fields of flattened mapped sub-fields [#166394](https://github.com/elastic/elasticsearch/pull/166394) (issue: [#165637](https://github.com/elastic/elasticsearch/issues/165637))
* Reject index sort fields without an `IndexSorter` [#165267](https://github.com/elastic/elasticsearch/pull/165267) (issue: [#165265](https://github.com/elastic/elasticsearch/issues/165265))

SLM:
* Fix threading in SLM create-snapshot failure handling [#165528](https://github.com/elastic/elasticsearch/pull/165528)

Search:
* Fix a byte buffer leak on proxy nodes handling batched query responses [#164088](https://github.com/elastic/elasticsearch/pull/164088)
* Fix hang on truncated compressed input [#165840](https://github.com/elastic/elasticsearch/pull/165840)
* Fix source filtering for fields containing backslashes [#156238](https://github.com/elastic/elasticsearch/pull/156238) (issue: [#136302](https://github.com/elastic/elasticsearch/issues/136302))
* Return 400 for `significant_terms` on floating point values [#165610](https://github.com/elastic/elasticsearch/pull/165610)

Searchable Snapshots:
* Forbid changing searchable snapshot identity on restore [#164229](https://github.com/elastic/elasticsearch/pull/164229)

Snapshot/Restore:
* Filter `resolveStartedDeletionSnapshots` by repo [#165133](https://github.com/elastic/elasticsearch/pull/165133)
* Handle exception from `cloneShardSnapshot` [#164933](https://github.com/elastic/elasticsearch/pull/164933)

TSDB:
* Fix(tsdb): retain legacy `_id` breaker reservations [#163903](https://github.com/elastic/elasticsearch/pull/163903)
* Make OTLP metric names hash order-independent [#164529](https://github.com/elastic/elasticsearch/pull/164529)

Vector Search:
* [DiskBBQ] Wait for queue saturation in `DiversifyingNearestChildrenKnnCollector` [#164870](https://github.com/elastic/elasticsearch/pull/164870)



## 9.5.7 [elasticsearch-9.5.7-release-notes]

### Highlights [elasticsearch-9.5.7-highlights]

::::{dropdown} Security advisory
This release contains security fixes. Please see our [security advisory](https://discuss.elastic.co/c/announcements/security-announcements/31) for more details.
::::

### Features and enhancements [elasticsearch-9.5.7-features-enhancements]

ES|QL:
* ES|QL|DS: Prevent looping failures from OOMing node [#160760](https://github.com/elastic/elasticsearch/pull/160760)
* Improve performance of ES|QL CASE function with multiple conditions [#160679](https://github.com/elastic/elasticsearch/pull/160679)

Infra/Core:
* Bump bundled JDK to 27.0.1.1 [#166388](https://github.com/elastic/elasticsearch/pull/166388)

Security:
* Upgrade commons-lang3 to 3.20.0 [#165875](https://github.com/elastic/elasticsearch/pull/165875)

Snapshot/Restore:
* Add S3 client setting to omit request body checksums, overriding the `AWS_REQUEST_CHECKSUM_CALCULATION` environment variable and the `aws.requestChecksumCalculation` system property. [#164634](https://github.com/elastic/elasticsearch/pull/164634)


### Fixes [elasticsearch-9.5.7-fixes]

Aggregations:
* Keep the index sort's missing value when rounding composite sources [#165495](https://github.com/elastic/elasticsearch/pull/165495) (issue: [#165493](https://github.com/elastic/elasticsearch/issues/165493))

Analysis:
* Determinize `simple_pattern` tokenizer automaton [#164859](https://github.com/elastic/elasticsearch/pull/164859) (issue: [#164857](https://github.com/elastic/elasticsearch/issues/164857))

Authorization:
* Apply field visibility to `source_geometry` [#162876](https://github.com/elastic/elasticsearch/pull/162876)
* Fix built-in roles synchronizer spinning forever on duplicate sync completion [#165643](https://github.com/elastic/elasticsearch/pull/165643)
* Fix(security): hide doc values skippers of FLS-hidden fields [#163541](https://github.com/elastic/elasticsearch/pull/163541)
* Share in-flight application privilege loads [#164884](https://github.com/elastic/elasticsearch/pull/164884)

CCR:
* Retry CCR if remote unavailable [#165885](https://github.com/elastic/elasticsearch/pull/165885)

CCS:
* Preserve requested pagination in interim async cross-cluster search responses [#163290](https://github.com/elastic/elasticsearch/pull/163290) (issue: [#160954](https://github.com/elastic/elasticsearch/issues/160954))

Codec:
* Use confined arenas for temporary files when writing stored fields [#164482](https://github.com/elastic/elasticsearch/pull/164482)

ES|QL:
* ES|QL|DS: Cap schema width for CSV, TSV and Parquet datasets [#160944](https://github.com/elastic/elasticsearch/pull/160944)
* Emit the top docs of a driver that ends after the status interval [#164595](https://github.com/elastic/elasticsearch/pull/164595)
* Expand the tests to the entire combination of supported data types for SPARKLINE arguments [#163912](https://github.com/elastic/elasticsearch/pull/163912) (issue: [#163885](https://github.com/elastic/elasticsearch/issues/163885))
* Fail cancelled queries instead of returning partial results [#163047](https://github.com/elastic/elasticsearch/pull/163047) (issue: [#162919](https://github.com/elastic/elasticsearch/issues/162919))
* Fix FIRST/LAST returning null when merging partial results [#163792](https://github.com/elastic/elasticsearch/pull/163792)
* Fix WindowFilter ClassCastException for PromQL rate/irate/increase over gauges when the window is shorter than the step [#165343](https://github.com/elastic/elasticsearch/pull/165343) (issue: [#164055](https://github.com/elastic/elasticsearch/issues/164055))
* Fix `AggregationFunctions` with constant input [#158693](https://github.com/elastic/elasticsearch/pull/158693) (issue: [#158467](https://github.com/elastic/elasticsearch/issues/158467))
* Fix `STATS` merging aggregations over columns from earlier `STATS`, `INLINE STATS`, `TS_COLLAPSE` or `RERANK` [#166045](https://github.com/elastic/elasticsearch/pull/166045)
* Fix `StringIndexOutOfBoundsException` in EsqlCCSUtils [#164790](https://github.com/elastic/elasticsearch/pull/164790)
* Fix `TS` planning failures with inline filters on aggregate expressions and `STATS BY _tsid` [#165694](https://github.com/elastic/elasticsearch/pull/165694)
* Fix `v_magnitude` with nulls [#160437](https://github.com/elastic/elasticsearch/pull/160437) (issue: [#160373](https://github.com/elastic/elasticsearch/issues/160373))
* Fix block leak in `readBatchSparse` fast path when `skipRows` trips CBE [#159731](https://github.com/elastic/elasticsearch/pull/159731)
* Fix coalesced range reader short-read hang [#157112](https://github.com/elastic/elasticsearch/pull/157112)
* Fix cross-attempt use-after-free write race in `KnownLengthAsyncResponse` [#157398](https://github.com/elastic/elasticsearch/pull/157398)
* Fix inverted page-split check in Block#lookup [#166252](https://github.com/elastic/elasticsearch/pull/166252)
* Fix unfolded null errors on functions [#162700](https://github.com/elastic/elasticsearch/pull/162700) (issue: [#162639](https://github.com/elastic/elasticsearch/issues/162639))
* Improve inferring non-null aggregation constraints [#155085](https://github.com/elastic/elasticsearch/pull/155085) (issue: [#154804](https://github.com/elastic/elasticsearch/issues/154804))
* Keep implicit @timestamp off STATS groupings [#164602](https://github.com/elastic/elasticsearch/pull/164602) (issue: [#164599](https://github.com/elastic/elasticsearch/issues/164599))
* Make FORK/UNION ALL column alignment linear [#164261](https://github.com/elastic/elasticsearch/pull/164261) (issue: [#163560](https://github.com/elastic/elasticsearch/issues/163560))
* Publish lazily computed plan fields safely [#166189](https://github.com/elastic/elasticsearch/pull/166189)
* Refactor aggs input [#159189](https://github.com/elastic/elasticsearch/pull/159189) (issue: [#158821](https://github.com/elastic/elasticsearch/issues/158821))
* Scope Parquet/ORC footer cache by storage identity to prevent cross-data-source cache collisions [#160375](https://github.com/elastic/elasticsearch/pull/160375)
* Support packing double and float dimensions [#166088](https://github.com/elastic/elasticsearch/pull/166088) (issue: [#164382](https://github.com/elastic/elasticsearch/issues/164382))
* Truncate invalid input in ES|QL TO_IP warnings [#163347](https://github.com/elastic/elasticsearch/pull/163347) (issue: [#163299](https://github.com/elastic/elasticsearch/issues/163299))
* [ESQLDS] Fix streaming breaker accounting in `StreamingParallelIterator` [#157248](https://github.com/elastic/elasticsearch/pull/157248)
* [ESQLDS][Parquet] Guard `filterBlock` call site for LIST columns [#159245](https://github.com/elastic/elasticsearch/pull/159245)

Geo:
* Fix handling degenerated polygons in vector tiles [#164949](https://github.com/elastic/elasticsearch/pull/164949) (issue: [#164908](https://github.com/elastic/elasticsearch/issues/164908))

Inference:
* Send system messages as top-level system field for Google Model Garden Anthropic chat completion [#163948](https://github.com/elastic/elasticsearch/pull/163948)

Infra/Core:
* Fix race when reading reindex data stream status [#164604](https://github.com/elastic/elasticsearch/pull/164604) (issue: [#164473](https://github.com/elastic/elasticsearch/issues/164473))

Infra/Scripting:
* Turn off ASM compute limits in Painless [#166227](https://github.com/elastic/elasticsearch/pull/166227)

Machine Learning:
* Auto-stop datafeed after consecutive extraction failures [#160601](https://github.com/elastic/elasticsearch/pull/160601)
* Drop permanently rejected results documents from the anomaly detection persister queue [#164627](https://github.com/elastic/elasticsearch/pull/164627) (issue: [#164625](https://github.com/elastic/elasticsearch/issues/164625))
* Fix NPE in transform stats without a node [#165935](https://github.com/elastic/elasticsearch/pull/165935)
* Fix get filters/data frame analytics/transforms completing the listener multiple times on a corrupt document [#164883](https://github.com/elastic/elasticsearch/pull/164883)

Mapping:
* Keep existing `semantic_text` inference_id on mapping updates that omit it [#165645](https://github.com/elastic/elasticsearch/pull/165645)
* Load stored fields of flattened mapped sub-fields [#166394](https://github.com/elastic/elasticsearch/pull/166394) (issue: [#165637](https://github.com/elastic/elasticsearch/issues/165637))
* Reject index sort fields without an `IndexSorter` [#165267](https://github.com/elastic/elasticsearch/pull/165267) (issue: [#165265](https://github.com/elastic/elasticsearch/issues/165265))

SLM:
* Fix threading in SLM create-snapshot failure handling [#165528](https://github.com/elastic/elasticsearch/pull/165528)

Search:
* Avoid quadratic docIDRunEnd on cached bitsets [#166435](https://github.com/elastic/elasticsearch/pull/166435)
* Fix `wait_for_checkpoints` hang when the timeout is -1 [#164102](https://github.com/elastic/elasticsearch/pull/164102) (issue: [#163312](https://github.com/elastic/elasticsearch/issues/163312))
* Fix a byte buffer leak on proxy nodes handling batched query responses [#164088](https://github.com/elastic/elasticsearch/pull/164088)
* Fix hang on truncated compressed input [#165840](https://github.com/elastic/elasticsearch/pull/165840)
* Fix source filtering for fields containing backslashes [#156238](https://github.com/elastic/elasticsearch/pull/156238) (issue: [#136302](https://github.com/elastic/elasticsearch/issues/136302))
* Fix wrapping queries that charge the breaker multiple times [#164144](https://github.com/elastic/elasticsearch/pull/164144) (issue: [#164142](https://github.com/elastic/elasticsearch/issues/164142))
* Free reader contexts of cancelled query and DFS requests [#164700](https://github.com/elastic/elasticsearch/pull/164700) (issue: [#164687](https://github.com/elastic/elasticsearch/issues/164687))
* Return 400 for `significant_terms` on floating point values [#165610](https://github.com/elastic/elasticsearch/pull/165610)

Searchable Snapshots:
* Forbid changing searchable snapshot identity on restore [#164229](https://github.com/elastic/elasticsearch/pull/164229)

Security:
* Fix stale role cache after invalidation [#166022](https://github.com/elastic/elasticsearch/pull/166022)

Snapshot/Restore:
* Filter `resolveStartedDeletionSnapshots` by repo [#165133](https://github.com/elastic/elasticsearch/pull/165133)
* Handle exception from `cloneShardSnapshot` [#164933](https://github.com/elastic/elasticsearch/pull/164933)

Store:
* Read files inside compound files with normal advice [#164491](https://github.com/elastic/elasticsearch/pull/164491)

TSDB:
* Fix(tsdb): retain legacy `_id` breaker reservations [#163903](https://github.com/elastic/elasticsearch/pull/163903)
* Make OTLP metric names hash order-independent [#164529](https://github.com/elastic/elasticsearch/pull/164529)
* Omit empty unit from `_tsid` for OTLP ingested metrics [#163955](https://github.com/elastic/elasticsearch/pull/163955)
* Reject FORK before the first TS STATS instead of failing with missing `_tsid` [#165906](https://github.com/elastic/elasticsearch/pull/165906) (issue: [#160269](https://github.com/elastic/elasticsearch/issues/160269))

Transform:
* Fix GET _transform never completing when size is 0, and honour timeout and cancellation in its dangling task check [#164829](https://github.com/elastic/elasticsearch/pull/164829) (issue: [#164850](https://github.com/elastic/elasticsearch/issues/164850))
* Treat `SecurityExceptions` like `IndexNotFound` [#165350](https://github.com/elastic/elasticsearch/pull/165350)

Vector Search:
* Fix IVF kNN pruning rescore candidates when segment oversample differs [#164849](https://github.com/elastic/elasticsearch/pull/164849) (issue: [#164821](https://github.com/elastic/elasticsearch/issues/164821))
* Fix knn `inner_hits` failing on `int8_hnsw` segments written before 9.2 [#164526](https://github.com/elastic/elasticsearch/pull/164526) (issue: [#163972](https://github.com/elastic/elasticsearch/issues/163972))
* [DiskBBQ] Wait for queue saturation in `DiversifyingNearestChildrenKnnCollector` [#164870](https://github.com/elastic/elasticsearch/pull/164870)



## 9.5.6 [elasticsearch-9.5.6-release-notes]

### Highlights [elasticsearch-9.5.6-highlights]

::::{dropdown} Security advisory
This release contains security fixes. Please see our [security advisory](https://discuss.elastic.co/c/announcements/security-announcements/31) for more details.
::::

### Features and enhancements [elasticsearch-9.5.6-features-enhancements]

ES|QL:
* ESQL:DS: Authorize datasets named by received compute plans [#162687](https://github.com/elastic/elasticsearch/pull/162687)

Infra/Core:
* Bump bundled JDK to 27.0.1.0.2 [#163046](https://github.com/elastic/elasticsearch/pull/163046)
* Bump bundled JDK to 27.0.1.0.3 [#163627](https://github.com/elastic/elasticsearch/pull/163627)
* Upgrade Jackson to 2.21.8 [#163710](https://github.com/elastic/elasticsearch/pull/163710)
* Upgrade to lucene 10.5.2 [#161372](https://github.com/elastic/elasticsearch/pull/161372)

Machine Learning:
* Add EuroBERT and Jina v5 ops to graph validation allowlist [#3015](https://github.com/elastic/ml-cpp/pull/3015)
* Better error handling regarding quantiles state documents [#2894](https://github.com/elastic/ml-cpp/pull/2894)
* Better handling of invalid JSON state documents [#2895](https://github.com/elastic/ml-cpp/pull/2895)
* Better messaging regarding OOM process termination [#2841](https://github.com/elastic/ml-cpp/pull/2841)
* Downgrade log severity for a batch of recoverable errors [#2889](https://github.com/elastic/ml-cpp/pull/2889)
* Harden pytorch_inference with TorchScript model graph validation [#3008](https://github.com/elastic/ml-cpp/pull/3008) (issue: [#2890](https://github.com/elastic/ml-cpp/issues/2890))
* Improve adherence to memory limits for the bucket gatherer [#2848](https://github.com/elastic/ml-cpp/pull/2848)
* Report the actual memory usage of the autodetect process [#2846](https://github.com/elastic/ml-cpp/pull/2846)
* Update the PyTorch library to version 2.7.1 [#2863](https://github.com/elastic/ml-cpp/pull/2863)

Network:
* Make GCS Storage retry on SSL exception [#161154](https://github.com/elastic/elasticsearch/pull/161154)

Security:
* Bump lz4 to 1.11.4 [#161406](https://github.com/elastic/elasticsearch/pull/161406)
* Bump snappy-java to 1.1.10.11 [#161310](https://github.com/elastic/elasticsearch/pull/161310)
* Update jsoup to 1.23.2 [#160619](https://github.com/elastic/elasticsearch/pull/160619)
* Upgrade Bouncy Castle to 1.86 [#161326](https://github.com/elastic/elasticsearch/pull/161326)
* Upgrade bcutil-fips to 2.0.8 [#162600](https://github.com/elastic/elasticsearch/pull/162600)
* Upgrade reactor-core to 3.8.7 [#160494](https://github.com/elastic/elasticsearch/pull/160494)

Snapshot/Restore:
* Add `legacy_content_md5` S3 client setting [#162197](https://github.com/elastic/elasticsearch/pull/162197)


### Fixes [elasticsearch-9.5.6-fixes]

Aggregations:
* Reject non-positive size in composite aggregation [#163307](https://github.com/elastic/elasticsearch/pull/163307) (issue: [#163038](https://github.com/elastic/elasticsearch/issues/163038))

Allocation:
* Fail `AllocationActionListener` delegate only once [#162309](https://github.com/elastic/elasticsearch/pull/162309) (issues: [#160180](https://github.com/elastic/elasticsearch/issues/160180), [#152475](https://github.com/elastic/elasticsearch/issues/152475))

Analysis:
* Bound heap/allocation growth in analysis-phonetic [#159667](https://github.com/elastic/elasticsearch/pull/159667)

Authentication:
* Fix streamed requests with secondary authentication being dispatched off the network thread [#162171](https://github.com/elastic/elasticsearch/pull/162171)

Authorization:
* Apply field visibility to `constant_keyword` [#159351](https://github.com/elastic/elasticsearch/pull/159351)

Columnar:
* Fix count drift in multi-valued binary index sort at flush [#162228](https://github.com/elastic/elasticsearch/pull/162228)

Data streams:
* Avoid quadratic failed response size when failure store redirects fail [#162017](https://github.com/elastic/elasticsearch/pull/162017) (issue: [#157859](https://github.com/elastic/elasticsearch/issues/157859))
* Show the effective index mode and settings of the next backing index in `GET _data_stream`, and honor settings that a request explicitly unsets. [#161250](https://github.com/elastic/elasticsearch/pull/161250) (issue: [#125685](https://github.com/elastic/elasticsearch/issues/125685))
* TSDB: not all documents with invalid timestamps are redirected to the failure store [#161117](https://github.com/elastic/elasticsearch/pull/161117) (issue: [#161001](https://github.com/elastic/elasticsearch/issues/161001))

Distributed:
* Don't return unassigned shards in primary shard routing iterator [#160492](https://github.com/elastic/elasticsearch/pull/160492)
* Handle `IndexShardClosedException` and shutdown in `ReplicationOperation::updateCheckPoints` [#162378](https://github.com/elastic/elasticsearch/pull/162378) (issue: [#158303](https://github.com/elastic/elasticsearch/issues/158303))

Downsampling:
* Make downsample resume from the last indexed tsid work [#162669](https://github.com/elastic/elasticsearch/pull/162669)

ES|QL:
* Avoid nested listeners in doc-partitioning cache [#158910](https://github.com/elastic/elasticsearch/pull/158910)
* Bind ES|QL lookup requests to their target shard [#162521](https://github.com/elastic/elasticsearch/pull/162521)
* Cache output [#161282](https://github.com/elastic/elasticsearch/pull/161282)
* Catch REPLACE regex `StackOverflowError` [#157957](https://github.com/elastic/elasticsearch/pull/157957)
* Circuit-break before growing the array [#160592](https://github.com/elastic/elasticsearch/pull/160592)
* Count only distinct warnings towards the cap [#161338](https://github.com/elastic/elasticsearch/pull/161338) (issues: [#161319](https://github.com/elastic/elasticsearch/issues/161319), [#148398](https://github.com/elastic/elasticsearch/issues/148398))
* ESQL:DS: Bind external sources to registered datasets on data nodes [#162545](https://github.com/elastic/elasticsearch/pull/162545)
* ESQL:DS: Hive warnings through completion info [#158468](https://github.com/elastic/elasticsearch/pull/158468) (issue: [#153780](https://github.com/elastic/elasticsearch/issues/153780))
* ESQL:DS: Keep derived STATS BY keys over external sources [#161531](https://github.com/elastic/elasticsearch/pull/161531)
* Emit one warning for non-loadable PUNKs [#161994](https://github.com/elastic/elasticsearch/pull/161994) (issue: [#161968](https://github.com/elastic/elasticsearch/issues/161968))
* Ensure Lucene operator status is immutable [#161190](https://github.com/elastic/elasticsearch/pull/161190) (issue: [#160823](https://github.com/elastic/elasticsearch/issues/160823))
* Fix COMPLETION ignoring the timeout option [#163599](https://github.com/elastic/elasticsearch/pull/163599) (issue: [#163256](https://github.com/elastic/elasticsearch/issues/163256))
* Fix IN pushdown on ip, version, unsigned_long, date fields [#161455](https://github.com/elastic/elasticsearch/pull/161455)
* Fix TS nulling converted metrics in multi-metric STATS [#162130](https://github.com/elastic/elasticsearch/pull/162130)
* Fix `CASE` with a single-value list condition, and report multivalued conditions with the standard `single-value function encountered multi-value` warning [#157956](https://github.com/elastic/elasticsearch/pull/157956)
* Fix `InferIsNotNull` [#155172](https://github.com/elastic/elasticsearch/pull/155172) (issue: [#155101](https://github.com/elastic/elasticsearch/issues/155101))
* Fix `MvPercentile` precision on edge cases and unmute tests [#145996](https://github.com/elastic/elasticsearch/pull/145996) (issues: [#145888](https://github.com/elastic/elasticsearch/issues/145888), [#162784](https://github.com/elastic/elasticsearch/issues/162784), [#145889](https://github.com/elastic/elasticsearch/issues/145889), [#162778](https://github.com/elastic/elasticsearch/issues/162778), [#145886](https://github.com/elastic/elasticsearch/issues/145886), [#162782](https://github.com/elastic/elasticsearch/issues/162782), [#145887](https://github.com/elastic/elasticsearch/issues/145887), [#162780](https://github.com/elastic/elasticsearch/issues/162780))
* Fix case-insensitive empty term query on wildcard fields [#161726](https://github.com/elastic/elasticsearch/pull/161726)
* Fix cumulative histogram difference min/max computation [#161002](https://github.com/elastic/elasticsearch/pull/161002) (issue: [#160987](https://github.com/elastic/elasticsearch/issues/160987))
* Fix empty `BigArray` fill on a page boundary [#161865](https://github.com/elastic/elasticsearch/pull/161865) (issues: [#154778](https://github.com/elastic/elasticsearch/issues/154778), [#154777](https://github.com/elastic/elasticsearch/issues/154777))
* Fix use-after-close in `BlockArrowFormatter` [#162376](https://github.com/elastic/elasticsearch/pull/162376) (issue: [#153438](https://github.com/elastic/elasticsearch/issues/153438))
* Fix vector builder memory accounting [#163376](https://github.com/elastic/elasticsearch/pull/163376)
* Honor `drop_null_columns` in Arrow responses [#163009](https://github.com/elastic/elasticsearch/pull/163009) (issue: [#154522](https://github.com/elastic/elasticsearch/issues/154522))
* Keep `AsyncOperator` blocked after finish [#162486](https://github.com/elastic/elasticsearch/pull/162486)
* Name TS WITHOUT grouping `_timeseries` at resolution [#162063](https://github.com/elastic/elasticsearch/pull/162063)
* Pin in-use storage provider pool [#157442](https://github.com/elastic/elasticsearch/pull/157442) (issue: [#156822](https://github.com/elastic/elasticsearch/issues/156822))
* Push down SORT `_score` ASC as ascending [#160651](https://github.com/elastic/elasticsearch/pull/160651) (issue: [#160650](https://github.com/elastic/elasticsearch/issues/160650))
* Rebuild `nullExpressions` in case it is surprisingly null [#162348](https://github.com/elastic/elasticsearch/pull/162348)
* Release empty percentile digest when the breaker trips [#162147](https://github.com/elastic/elasticsearch/pull/162147)
* Sum `dense_vector` values in double precision [#161978](https://github.com/elastic/elasticsearch/pull/161978) (issue: [#158614](https://github.com/elastic/elasticsearch/issues/158614))
* Treat flattened sub-keys and nested sub-fields as missing in pushed-down predicates [#161230](https://github.com/elastic/elasticsearch/pull/161230) (issue: [#161383](https://github.com/elastic/elasticsearch/issues/161383))
* Validate TO_GEOHASH/GEOTILE/GEOHEX input [#161242](https://github.com/elastic/elasticsearch/pull/161242) (issues: [#160230](https://github.com/elastic/elasticsearch/issues/160230), [#161209](https://github.com/elastic/elasticsearch/issues/161209))

Highlighting:
* Fix inference field highlighting when values come from direct assignment and `copy_to` [#161156](https://github.com/elastic/elasticsearch/pull/161156) (issue: [#159964](https://github.com/elastic/elasticsearch/issues/159964))

Inference:
* Ensure Vertex creates unique IDs for each tool call [#161168](https://github.com/elastic/elasticsearch/pull/161168)
* [Inference API] Add support for thought signature for Gemini 3.x models [#160167](https://github.com/elastic/elasticsearch/pull/160167) (issue: [#159760](https://github.com/elastic/elasticsearch/issues/159760))

Infra/Core:
* Validate LZ4 transport block decompression to its declared length [#161345](https://github.com/elastic/elasticsearch/pull/161345)

Infra/Scripting:
* Validate `context_setup` in painless execute API [#163586](https://github.com/elastic/elasticsearch/pull/163586)

Machine Learning:
* Detect level changes which coincide with detecting new seasonality [#3209](https://github.com/elastic/ml-cpp/pull/3209) (issue: [#2730](https://github.com/elastic/ml-cpp/issues/2730))
* Fail closed on incomplete `TorchScript` pre-load state-hook scan [#3149](https://github.com/elastic/ml-cpp/pull/3149)
* Fail gracefully when restoring a categorizer with an out-of-range token ID [#3143](https://github.com/elastic/ml-cpp/pull/3143)
* Fix NPE in datafeed delayed data check [#163732](https://github.com/elastic/elasticsearch/pull/163732)
* Fix flaky CIoManagerTest/testFileIoGood test [#3017](https://github.com/elastic/ml-cpp/pull/3017)
* Fix flaky concurrent LFU cache count invariant under lock timeouts [#3090](https://github.com/elastic/ml-cpp/pull/3090)
* Mark ML controller non-dumpable before accepting commands [#3081](https://github.com/elastic/ml-cpp/pull/3081)
* Reject TorchScript custom state hooks before load and forbid inductor::_reinterpret_tensor [#3078](https://github.com/elastic/ml-cpp/pull/3078)
* Reject non-native ABIs in ML seccomp filter (socketcall/getuid collision) [#3080](https://github.com/elastic/ml-cpp/pull/3080)
* Skip unready stats indices in cleanup [#163140](https://github.com/elastic/elasticsearch/pull/163140) (issues: [#162947](https://github.com/elastic/elasticsearch/issues/162947), [#162417](https://github.com/elastic/elasticsearch/issues/162417), [#152311](https://github.com/elastic/elasticsearch/issues/152311), [#162939](https://github.com/elastic/elasticsearch/issues/162939), [#147656](https://github.com/elastic/elasticsearch/issues/147656), [#159566](https://github.com/elastic/elasticsearch/issues/159566))
* Stabilize uncertain trend forecasts [#3189](https://github.com/elastic/ml-cpp/pull/3189) (issue: [#2772](https://github.com/elastic/ml-cpp/issues/2772))

Mapping:
* Fix infinite loop in `FallbackSyntheticSourceBlockLoader` [#161459](https://github.com/elastic/elasticsearch/pull/161459)
* Honor `index` and `doc_values` on `ip` fields in `time_series` indices [#161299](https://github.com/elastic/elasticsearch/pull/161299) (issue: [#161300](https://github.com/elastic/elasticsearch/issues/161300))

Packaging:
* Remove compromised `eMudhra` roots from the bundled JDK's cacerts [#162901](https://github.com/elastic/elasticsearch/pull/162901)

Recovery:
* Fix recovery metrics race: count bytes before `SparseFileTracker` advances [#156545](https://github.com/elastic/elasticsearch/pull/156545) (issue: [#156228](https://github.com/elastic/elasticsearch/issues/156228))

Reindex:
* Bound script params in reindex and update-by-query task descriptions [#162131](https://github.com/elastic/elasticsearch/pull/162131)

Search:
* Bound the input in boolean and ip parse errors [#163033](https://github.com/elastic/elasticsearch/pull/163033)
* Bound the input in date parse errors [#162994](https://github.com/elastic/elasticsearch/pull/162994)
* Bound the query in `query_string` parse errors [#162886](https://github.com/elastic/elasticsearch/pull/162886)
* Charge locally fetched hits to the request breaker only once [#162651](https://github.com/elastic/elasticsearch/pull/162651)
* Deduplicate terms lookup fetches and apply max_terms_count during rewrite [#159241](https://github.com/elastic/elasticsearch/pull/159241)
* Fix `BinaryDvConfirmedQuery.fromFuzzyQuery` with non-ASCII patterns [#160933](https://github.com/elastic/elasticsearch/pull/160933)
* Fix dis_max double-charging the request breaker [#158147](https://github.com/elastic/elasticsearch/pull/158147) (issue: [#158145](https://github.com/elastic/elasticsearch/issues/158145))
* Fix filtered alias handling in multi-nested knn queries [#162684](https://github.com/elastic/elasticsearch/pull/162684) (issue: [#162572](https://github.com/elastic/elasticsearch/issues/162572))
* Fix knn nested pre-filter handling when querying inference fields [#162532](https://github.com/elastic/elasticsearch/pull/162532) (issue: [#162043](https://github.com/elastic/elasticsearch/issues/162043))
* Fix wrong scores, ranks and order when a chunked fetch falls back to a classic fetch [#162396](https://github.com/elastic/elasticsearch/pull/162396) (issue: [#162392](https://github.com/elastic/elasticsearch/issues/162392))
* Fork `top_hits` fetch context once per aggregator [#159231](https://github.com/elastic/elasticsearch/pull/159231) (issue: [#158722](https://github.com/elastic/elasticsearch/issues/158722))
* Improve memory usage in `ConcurrentSegmentSourceProvider` [#162158](https://github.com/elastic/elasticsearch/pull/162158)
* Release `top_hits` from old-connection batched aggs [#160484](https://github.com/elastic/elasticsearch/pull/160484)
* Release scroll contexts when index removed [#161556](https://github.com/elastic/elasticsearch/pull/161556) (issue: [#161316](https://github.com/elastic/elasticsearch/issues/161316))
* Return 400 when an `intervals` query rule expands to too many terms [#162833](https://github.com/elastic/elasticsearch/pull/162833) (issue: [#162297](https://github.com/elastic/elasticsearch/issues/162297))
* Return HTTP 400 for malformed `_resolve/index` request bodies [#160144](https://github.com/elastic/elasticsearch/pull/160144) (issue: [#159955](https://github.com/elastic/elasticsearch/issues/159955))
* Skip the index sort range query optimization on indices with nested fields [#162658](https://github.com/elastic/elasticsearch/pull/162658)
* Support field collapse on keyword fields with binary doc values, as used by columnar index modes [#160941](https://github.com/elastic/elasticsearch/pull/160941) (issue: [#158753](https://github.com/elastic/elasticsearch/issues/158753))

Security:
* Apply fls to `constant_keyword` in new and reindexed percolate queries at runtime [#162302](https://github.com/elastic/elasticsearch/pull/162302) (issue: [#161396](https://github.com/elastic/elasticsearch/issues/161396))
* Fix deadlock in Microsoft Graph authz realm token acquisition [#161254](https://github.com/elastic/elasticsearch/pull/161254) (issue: [#161197](https://github.com/elastic/elasticsearch/issues/161197))
* Prevent stale roles from being cached when a role cache invalidation races with an in-flight role resolution [#152610](https://github.com/elastic/elasticsearch/pull/152610) (issue: [#152582](https://github.com/elastic/elasticsearch/issues/152582))
* Reject node enrollment unless the HTTP leaf chains to the pinned CA and is within its validity period [#160525](https://github.com/elastic/elasticsearch/pull/160525)
* Update PEK cache before cluster state becomes visible [#162190](https://github.com/elastic/elasticsearch/pull/162190)
* Verify API key before decoding cross-cluster info [#161492](https://github.com/elastic/elasticsearch/pull/161492)

Snapshot/Restore:
* Limit initial allocation in `SnapshotInfoCollector` [#161659](https://github.com/elastic/elasticsearch/pull/161659)

Suggesters:
* Fix `_search` error when the `suggest_field` URL parameter is set without `suggest_mode` [#163107](https://github.com/elastic/elasticsearch/pull/163107) (issue: [#162301](https://github.com/elastic/elasticsearch/issues/162301))

TLS:
* Fix intermittent TLS handshake failures on aarch64 caused by a JDK race (JDK-8393730) [#161141](https://github.com/elastic/elasticsearch/pull/161141) (issue: [#160280](https://github.com/elastic/elasticsearch/issues/160280))

TSDB:
* Fix the lifecycle feature resolution when determining the eligible write window [#160733](https://github.com/elastic/elasticsearch/pull/160733)
* Reject rollover migrating a data stream from a non-standard index mode to TSDB [#161992](https://github.com/elastic/elasticsearch/pull/161992) (issue: [#161905](https://github.com/elastic/elasticsearch/issues/161905))

Templates:
* Respect template shard count when simulating templates [#160674](https://github.com/elastic/elasticsearch/pull/160674)

Transform:
* Fix continuous transforms not deleting old checkpoints from `.transform-internal-*` (causing the index to grow without bound) while their node's host has been up between about 107 and 214 days, and deleting checkpoints newer than the 10-day retention period at other times [#162048](https://github.com/elastic/elasticsearch/pull/162048) (issue: [#161960](https://github.com/elastic/elasticsearch/issues/161960))
* Honor `GetCheckpoint` timeout on node transport requests and add `settings.indexer_request_timeout` [#157746](https://github.com/elastic/elasticsearch/pull/157746) (issue: [#157745](https://github.com/elastic/elasticsearch/issues/157745))
* Retry on `MasterNotDiscoveredException` [#161452](https://github.com/elastic/elasticsearch/pull/161452)

Vector Search:
* Always fit the manifold model in distance units [#160907](https://github.com/elastic/elasticsearch/pull/160907)
* Fix ConjunctionDISI desync in filtered exact kNN [#160540](https://github.com/elastic/elasticsearch/pull/160540) (issue: [#159517](https://github.com/elastic/elasticsearch/issues/159517))
* Prevent SO in automatic KNN prefilter [#162315](https://github.com/elastic/elasticsearch/pull/162315) (issue: [#162295](https://github.com/elastic/elasticsearch/issues/162295))



## 9.4.9 [elasticsearch-9.4.9-release-notes]

### Highlights [elasticsearch-9.4.9-highlights]

::::{dropdown} Security advisory
This release contains security fixes. Please see our [security advisory](https://discuss.elastic.co/c/announcements/security-announcements/31) for more details.
::::

### Features and enhancements [elasticsearch-9.4.9-features-enhancements]

Infra/Core:
* Bump bundled JDK to 27.0.1.0.2 [#163046](https://github.com/elastic/elasticsearch/pull/163046)
* Bump bundled JDK to 27.0.1.0.3 [#163627](https://github.com/elastic/elasticsearch/pull/163627)
* Upgrade Jackson to 2.21.8 [#163710](https://github.com/elastic/elasticsearch/pull/163710)

Machine Learning:
* Add EuroBERT and Jina v5 ops to graph validation allowlist [#3015](https://github.com/elastic/ml-cpp/pull/3015)
* Better error handling regarding quantiles state documents [#2894](https://github.com/elastic/ml-cpp/pull/2894)
* Better handling of invalid JSON state documents [#2895](https://github.com/elastic/ml-cpp/pull/2895)
* Better messaging regarding OOM process termination [#2841](https://github.com/elastic/ml-cpp/pull/2841)
* Downgrade log severity for a batch of recoverable errors [#2889](https://github.com/elastic/ml-cpp/pull/2889)
* Harden pytorch_inference with TorchScript model graph validation [#3008](https://github.com/elastic/ml-cpp/pull/3008) (issue: [#2890](https://github.com/elastic/ml-cpp/issues/2890))
* Improve adherence to memory limits for the bucket gatherer [#2848](https://github.com/elastic/ml-cpp/pull/2848)
* Report the actual memory usage of the autodetect process [#2846](https://github.com/elastic/ml-cpp/pull/2846)
* Restrict file system access for pytorch models [#2851](https://github.com/elastic/ml-cpp/pull/2851)
* Update the PyTorch library to version 2.7.1 [#2863](https://github.com/elastic/ml-cpp/pull/2863)

Network:
* Make GCS Storage retry on SSL exception [#161154](https://github.com/elastic/elasticsearch/pull/161154)

Search:
* Upgrade qa/vector opentelemetry dependency for security vulnerability [#152225](https://github.com/elastic/elasticsearch/pull/152225)

Security:
* Bump lz4 to 1.11.4 [#161406](https://github.com/elastic/elasticsearch/pull/161406)
* Bump snappy-java to 1.1.10.11 [#161310](https://github.com/elastic/elasticsearch/pull/161310)
* Update jsoup to 1.23.2 [#160619](https://github.com/elastic/elasticsearch/pull/160619)
* Upgrade Bouncy Castle to 1.86 [#161326](https://github.com/elastic/elasticsearch/pull/161326)
* Upgrade bcutil-fips to 2.0.8 [#162600](https://github.com/elastic/elasticsearch/pull/162600)
* Upgrade reactor-core to 3.8.7 [#160494](https://github.com/elastic/elasticsearch/pull/160494)


### Fixes [elasticsearch-9.4.9-fixes]

Aggregations:
* Reject non-positive size in composite aggregation [#163307](https://github.com/elastic/elasticsearch/pull/163307) (issue: [#163038](https://github.com/elastic/elasticsearch/issues/163038))

Allocation:
* Fail `AllocationActionListener` delegate only once [#162309](https://github.com/elastic/elasticsearch/pull/162309) (issues: [#160180](https://github.com/elastic/elasticsearch/issues/160180), [#152475](https://github.com/elastic/elasticsearch/issues/152475))

Analysis:
* Bound heap/allocation growth in analysis-phonetic [#159667](https://github.com/elastic/elasticsearch/pull/159667)

Authentication:
* Fix streamed requests with secondary authentication being dispatched off the network thread [#162171](https://github.com/elastic/elasticsearch/pull/162171)

Authorization:
* Apply field visibility to `constant_keyword` [#159351](https://github.com/elastic/elasticsearch/pull/159351)

Data streams:
* Avoid quadratic failed response size when failure store redirects fail [#162017](https://github.com/elastic/elasticsearch/pull/162017) (issue: [#157859](https://github.com/elastic/elasticsearch/issues/157859))
* Show the effective index mode and settings of the next backing index in `GET _data_stream`, and honor settings that a request explicitly unsets. [#161250](https://github.com/elastic/elasticsearch/pull/161250) (issue: [#125685](https://github.com/elastic/elasticsearch/issues/125685))
* TSDB: not all documents with invalid timestamps are redirected to the failure store [#161117](https://github.com/elastic/elasticsearch/pull/161117) (issue: [#161001](https://github.com/elastic/elasticsearch/issues/161001))

Distributed:
* Don't return unassigned shards in primary shard routing iterator [#160492](https://github.com/elastic/elasticsearch/pull/160492)
* Handle `IndexShardClosedException` and shutdown in `ReplicationOperation::updateCheckPoints` [#162378](https://github.com/elastic/elasticsearch/pull/162378) (issue: [#158303](https://github.com/elastic/elasticsearch/issues/158303))

Downsampling:
* Make downsample resume from the last indexed tsid work [#162669](https://github.com/elastic/elasticsearch/pull/162669)

ES|QL:
* Avoid nested listeners in doc-partitioning cache [#158910](https://github.com/elastic/elasticsearch/pull/158910)
* Bind ES|QL lookup requests to their target shard [#162521](https://github.com/elastic/elasticsearch/pull/162521)
* Cache output [#161282](https://github.com/elastic/elasticsearch/pull/161282)
* Catch REPLACE regex `StackOverflowError` [#157957](https://github.com/elastic/elasticsearch/pull/157957)
* Circuit-break before growing the array [#160592](https://github.com/elastic/elasticsearch/pull/160592)
* Ensure Lucene operator status is immutable [#161190](https://github.com/elastic/elasticsearch/pull/161190) (issue: [#160823](https://github.com/elastic/elasticsearch/issues/160823))
* Fix IN pushdown on ip, version, unsigned_long, date fields [#161455](https://github.com/elastic/elasticsearch/pull/161455)
* Fix TS nulling converted metrics in multi-metric STATS [#162130](https://github.com/elastic/elasticsearch/pull/162130)
* Fix `CASE` with a single-value list condition, and report multivalued conditions with the standard `single-value function encountered multi-value` warning [#157956](https://github.com/elastic/elasticsearch/pull/157956)
* Fix `InferIsNotNull` [#155172](https://github.com/elastic/elasticsearch/pull/155172) (issue: [#155101](https://github.com/elastic/elasticsearch/issues/155101))
* Fix `MvPercentile` precision on edge cases and unmute tests [#145996](https://github.com/elastic/elasticsearch/pull/145996) (issues: [#145888](https://github.com/elastic/elasticsearch/issues/145888), [#162784](https://github.com/elastic/elasticsearch/issues/162784), [#145889](https://github.com/elastic/elasticsearch/issues/145889), [#162778](https://github.com/elastic/elasticsearch/issues/162778), [#145886](https://github.com/elastic/elasticsearch/issues/145886), [#162782](https://github.com/elastic/elasticsearch/issues/162782), [#145887](https://github.com/elastic/elasticsearch/issues/145887), [#162780](https://github.com/elastic/elasticsearch/issues/162780))
* Fix case-insensitive empty term query on wildcard fields [#161726](https://github.com/elastic/elasticsearch/pull/161726)
* Fix empty `BigArray` fill on a page boundary [#161865](https://github.com/elastic/elasticsearch/pull/161865) (issues: [#154778](https://github.com/elastic/elasticsearch/issues/154778), [#154777](https://github.com/elastic/elasticsearch/issues/154777))
* Fix use-after-close in `BlockArrowFormatter` [#162376](https://github.com/elastic/elasticsearch/pull/162376) (issue: [#153438](https://github.com/elastic/elasticsearch/issues/153438))
* Push down SORT `_score` ASC as ascending [#160651](https://github.com/elastic/elasticsearch/pull/160651) (issue: [#160650](https://github.com/elastic/elasticsearch/issues/160650))
* Release empty percentile digest when the breaker trips [#162147](https://github.com/elastic/elasticsearch/pull/162147)
* Validate TO_GEOHASH/GEOTILE/GEOHEX input [#161242](https://github.com/elastic/elasticsearch/pull/161242) (issues: [#160230](https://github.com/elastic/elasticsearch/issues/160230), [#161209](https://github.com/elastic/elasticsearch/issues/161209))

Highlighting:
* Fix inference field highlighting when values come from direct assignment and `copy_to` [#161156](https://github.com/elastic/elasticsearch/pull/161156) (issue: [#159964](https://github.com/elastic/elasticsearch/issues/159964))

Inference:
* Ensure Vertex creates unique IDs for each tool call [#161168](https://github.com/elastic/elasticsearch/pull/161168)
* [Inference API] Add support for thought signature for Gemini 3.x models [#160167](https://github.com/elastic/elasticsearch/pull/160167) (issue: [#159760](https://github.com/elastic/elasticsearch/issues/159760))

Infra/Core:
* Validate LZ4 transport block decompression to its declared length [#161345](https://github.com/elastic/elasticsearch/pull/161345)

Infra/Scripting:
* Validate `context_setup` in painless execute API [#163586](https://github.com/elastic/elasticsearch/pull/163586)

Machine Learning:
* Detect level changes which coincide with detecting new seasonality [#3209](https://github.com/elastic/ml-cpp/pull/3209) (issue: [#2730](https://github.com/elastic/ml-cpp/issues/2730))
* Fail closed on incomplete `TorchScript` pre-load state-hook scan [#3149](https://github.com/elastic/ml-cpp/pull/3149)
* Fail gracefully when restoring a categorizer with an out-of-range token ID [#3143](https://github.com/elastic/ml-cpp/pull/3143)
* Fix NPE in datafeed delayed data check [#163732](https://github.com/elastic/elasticsearch/pull/163732)
* Fix flaky CIoManagerTest/testFileIoGood test [#3017](https://github.com/elastic/ml-cpp/pull/3017)
* Fix flaky concurrent LFU cache count invariant under lock timeouts [#3090](https://github.com/elastic/ml-cpp/pull/3090)
* Mark ML controller non-dumpable before accepting commands [#3081](https://github.com/elastic/ml-cpp/pull/3081)
* Propagate rest status [#163386](https://github.com/elastic/elasticsearch/pull/163386)
* Reject TorchScript custom state hooks before load and forbid inductor::_reinterpret_tensor [#3078](https://github.com/elastic/ml-cpp/pull/3078)
* Reject non-native ABIs in ML seccomp filter (socketcall/getuid collision) [#3080](https://github.com/elastic/ml-cpp/pull/3080)
* Skip unready stats indices in cleanup [#163140](https://github.com/elastic/elasticsearch/pull/163140) (issues: [#162947](https://github.com/elastic/elasticsearch/issues/162947), [#162417](https://github.com/elastic/elasticsearch/issues/162417), [#152311](https://github.com/elastic/elasticsearch/issues/152311), [#162939](https://github.com/elastic/elasticsearch/issues/162939), [#147656](https://github.com/elastic/elasticsearch/issues/147656), [#159566](https://github.com/elastic/elasticsearch/issues/159566))
* Stabilize uncertain trend forecasts [#3189](https://github.com/elastic/ml-cpp/pull/3189) (issue: [#2772](https://github.com/elastic/ml-cpp/issues/2772))

Mapping:
* Fix infinite loop in `FallbackSyntheticSourceBlockLoader` [#161459](https://github.com/elastic/elasticsearch/pull/161459)
* Honor `index` and `doc_values` on `ip` fields in `time_series` indices [#161299](https://github.com/elastic/elasticsearch/pull/161299) (issue: [#161300](https://github.com/elastic/elasticsearch/issues/161300))

Packaging:
* Remove compromised `eMudhra` roots from the bundled JDK's cacerts [#162901](https://github.com/elastic/elasticsearch/pull/162901)

Reindex:
* Bound script params in reindex and update-by-query task descriptions [#162131](https://github.com/elastic/elasticsearch/pull/162131)

Search:
* Bound the input in boolean and ip parse errors [#163033](https://github.com/elastic/elasticsearch/pull/163033)
* Bound the input in date parse errors [#162994](https://github.com/elastic/elasticsearch/pull/162994)
* Bound the query in `query_string` parse errors [#162886](https://github.com/elastic/elasticsearch/pull/162886)
* Deduplicate terms lookup fetches and apply max_terms_count during rewrite [#159241](https://github.com/elastic/elasticsearch/pull/159241)
* Fix `BinaryDvConfirmedQuery.fromFuzzyQuery` with non-ASCII patterns [#160933](https://github.com/elastic/elasticsearch/pull/160933)
* Fix filtered alias handling in multi-nested knn queries [#162684](https://github.com/elastic/elasticsearch/pull/162684) (issue: [#162572](https://github.com/elastic/elasticsearch/issues/162572))
* Fix knn nested pre-filter handling when querying inference fields [#162532](https://github.com/elastic/elasticsearch/pull/162532) (issue: [#162043](https://github.com/elastic/elasticsearch/issues/162043))
* Fork `top_hits` fetch context once per aggregator [#159231](https://github.com/elastic/elasticsearch/pull/159231) (issue: [#158722](https://github.com/elastic/elasticsearch/issues/158722))
* Improve memory usage in `ConcurrentSegmentSourceProvider` [#162158](https://github.com/elastic/elasticsearch/pull/162158)
* Release `top_hits` from old-connection batched aggs [#160484](https://github.com/elastic/elasticsearch/pull/160484)
* Release scroll contexts when index removed [#161556](https://github.com/elastic/elasticsearch/pull/161556) (issue: [#161316](https://github.com/elastic/elasticsearch/issues/161316))
* Return 400 when an `intervals` query rule expands to too many terms [#162833](https://github.com/elastic/elasticsearch/pull/162833) (issue: [#162297](https://github.com/elastic/elasticsearch/issues/162297))
* Return HTTP 400 for malformed `_resolve/index` request bodies [#160144](https://github.com/elastic/elasticsearch/pull/160144) (issue: [#159955](https://github.com/elastic/elasticsearch/issues/159955))
* Skip the index sort range query optimization on indices with nested fields [#162658](https://github.com/elastic/elasticsearch/pull/162658)
* Support field collapse on keyword fields with high cardinality doc values [#160941](https://github.com/elastic/elasticsearch/pull/160941) (issue: [#158753](https://github.com/elastic/elasticsearch/issues/158753))

Security:
* Apply fls to `constant_keyword` in new and reindexed percolate queries at runtime [#162302](https://github.com/elastic/elasticsearch/pull/162302) (issue: [#161396](https://github.com/elastic/elasticsearch/issues/161396))
* Fix deadlock in Microsoft Graph authz realm token acquisition [#161254](https://github.com/elastic/elasticsearch/pull/161254) (issue: [#161197](https://github.com/elastic/elasticsearch/issues/161197))
* Prevent stale roles from being cached when a role cache invalidation races with an in-flight role resolution [#152610](https://github.com/elastic/elasticsearch/pull/152610) (issue: [#152582](https://github.com/elastic/elasticsearch/issues/152582))
* Reject node enrollment unless the HTTP leaf chains to the pinned CA and is within its validity period [#160525](https://github.com/elastic/elasticsearch/pull/160525)
* Verify API key before decoding cross-cluster info [#161492](https://github.com/elastic/elasticsearch/pull/161492)

Snapshot/Restore:
* Limit initial allocation in `SnapshotInfoCollector` [#161659](https://github.com/elastic/elasticsearch/pull/161659)

Suggesters:
* Fix `_search` error when the `suggest_field` URL parameter is set without `suggest_mode` [#163107](https://github.com/elastic/elasticsearch/pull/163107) (issue: [#162301](https://github.com/elastic/elasticsearch/issues/162301))

TLS:
* Fix intermittent TLS handshake failures on aarch64 caused by a JDK race (JDK-8393730) [#161141](https://github.com/elastic/elasticsearch/pull/161141) (issue: [#160280](https://github.com/elastic/elasticsearch/issues/160280))

TSDB:
* Reject rollover migrating a data stream from a non-standard index mode to TSDB [#161992](https://github.com/elastic/elasticsearch/pull/161992) (issue: [#161905](https://github.com/elastic/elasticsearch/issues/161905))

Templates:
* Respect template shard count when simulating templates [#160674](https://github.com/elastic/elasticsearch/pull/160674)

Transform:
* Fix continuous transforms not deleting old checkpoints from `.transform-internal-*` (causing the index to grow without bound) while their node's host has been up between about 107 and 214 days, and deleting checkpoints newer than the 10-day retention period at other times [#162048](https://github.com/elastic/elasticsearch/pull/162048) (issue: [#161960](https://github.com/elastic/elasticsearch/issues/161960))
* Honor `GetCheckpoint` timeout on node transport requests and add `settings.indexer_request_timeout` [#157746](https://github.com/elastic/elasticsearch/pull/157746) (issue: [#157745](https://github.com/elastic/elasticsearch/issues/157745))

Vector Search:
* Prevent SO in automatic KNN prefilter [#162315](https://github.com/elastic/elasticsearch/pull/162315) (issue: [#162295](https://github.com/elastic/elasticsearch/issues/162295))



## 9.5.5 [elasticsearch-9.5.5-release-notes]

### Highlights [elasticsearch-9.5.5-highlights]

::::{dropdown} Security advisory
The 9.5.5 release contains fixes for potential security vulnerabilities. Please see our [security advisory](https://discuss.elastic.co/c/announcements/security-announcements/31) for more details.
::::

### Features and enhancements [elasticsearch-9.5.5-features-enhancements]

Aggregations:
* Cap `multi_terms` aggregation at 128 fields [#157906](https://github.com/elastic/elasticsearch/pull/157906)

Authorization:
* [XM Cyber] Add `manage`, `create_index`, `read`, `index`, `write`, `delete`, permission for third party agent indices `kibana_system` [#160185](https://github.com/elastic/elasticsearch/pull/160185)

ES|QL:
* Bump Parquet Hadoop Bundle [#158981](https://github.com/elastic/elasticsearch/pull/158981)
* Bump zstd-jni to 1.5.7-16 [#159621](https://github.com/elastic/elasticsearch/pull/159621)

Inference:
* [Inference API] Pass reasoning effort through to OpenAI chat completion [#156505](https://github.com/elastic/elasticsearch/pull/156505)

Infra/Core:
* Upgrade Jackson to 2.21.7 [#160501](https://github.com/elastic/elasticsearch/pull/160501)

Machine Learning:
* Add EuroBERT and Jina v5 ops to graph validation allowlist [#3015](https://github.com/elastic/ml-cpp/pull/3015)
* Better error handling regarding quantiles state documents [#2894](https://github.com/elastic/ml-cpp/pull/2894)
* Better handling of invalid JSON state documents [#2895](https://github.com/elastic/ml-cpp/pull/2895)
* Better messaging regarding OOM process termination [#2841](https://github.com/elastic/ml-cpp/pull/2841)
* Downgrade log severity for a batch of recoverable errors [#2889](https://github.com/elastic/ml-cpp/pull/2889)
* Harden pytorch_inference with TorchScript model graph validation [#3008](https://github.com/elastic/ml-cpp/pull/3008) (issue: [#2890](https://github.com/elastic/ml-cpp/issues/2890))
* Improve adherence to memory limits for the bucket gatherer [#2848](https://github.com/elastic/ml-cpp/pull/2848)
* Report the actual memory usage of the autodetect process [#2846](https://github.com/elastic/ml-cpp/pull/2846)
* Update the PyTorch library to version 2.7.1 [#2863](https://github.com/elastic/ml-cpp/pull/2863)

Network:
* Netty upgrade 4.1.138.Final [#159561](https://github.com/elastic/elasticsearch/pull/159561)


### Fixes [elasticsearch-9.5.5-fixes]

CRUD:
* Fix replica divergence on sequence numbers disabled indices [#158870](https://github.com/elastic/elasticsearch/pull/158870) (issue: [#150408](https://github.com/elastic/elasticsearch/issues/150408))

Distributed:
* Allocation explain no longer starts gateway shard data fetches [#157766](https://github.com/elastic/elasticsearch/pull/157766) (issue: [#155449](https://github.com/elastic/elasticsearch/issues/155449))

ES|QL:
* Circuitbreak Base64 and `MvConcat/Zip` [#159659](https://github.com/elastic/elasticsearch/pull/159659)
* Clear Parquet and ORC filter state between ES|QL query reuse cycles [#158155](https://github.com/elastic/elasticsearch/pull/158155)
* Do not allow full text function after `UnionAll` if there is TopN in branch [#158578](https://github.com/elastic/elasticsearch/pull/158578)
* Fix ES|QL Parquet late-materialization filter crashing with `ClassCastException` on all-null predicate batches [#157587](https://github.com/elastic/elasticsearch/pull/157587) (issue: [#157313](https://github.com/elastic/elasticsearch/issues/157313))
* Fix METADATA behavior with subqueries and extend that to logical views [#157233](https://github.com/elastic/elasticsearch/pull/157233) (issue: [#160116](https://github.com/elastic/elasticsearch/issues/160116))
* Fix NPE when folding regex [#158768](https://github.com/elastic/elasticsearch/pull/158768) (issue: [#158748](https://github.com/elastic/elasticsearch/issues/158748))
* Fix `TO_STRING` being ignored in `MATCH/MATCH_PHRASE` on indexed fields [#159416](https://github.com/elastic/elasticsearch/pull/159416) (issue: [#159395](https://github.com/elastic/elasticsearch/issues/159395))
* Fix `TO_TEXT` being ignored in `MATCH/MATCH_PHRASE` on indexed fields [#159269](https://github.com/elastic/elasticsearch/pull/159269) (issue: [#159265](https://github.com/elastic/elasticsearch/issues/159265))
* Fix `isPartial` flag handling [#157475](https://github.com/elastic/elasticsearch/pull/157475) (issue: [#157440](https://github.com/elastic/elasticsearch/issues/157440))
* Fix analyzer loop on repeated conversions [#159257](https://github.com/elastic/elasticsearch/pull/159257)
* Fix nested fields conflicting with object fields [#158573](https://github.com/elastic/elasticsearch/pull/158573) (issue: [#154011](https://github.com/elastic/elasticsearch/issues/154011))
* Read `partition_detection` and `partition_path` on the query path [#157208](https://github.com/elastic/elasticsearch/pull/157208)
* Reject TRANGE queries with a null start or offset [#159125](https://github.com/elastic/elasticsearch/pull/159125)
* Warn instead of failing on cumulative T-Digests [#160534](https://github.com/elastic/elasticsearch/pull/160534)
* Warn on GROK typed conversion failure [#160574](https://github.com/elastic/elasticsearch/pull/160574) (issue: [#160564](https://github.com/elastic/elasticsearch/issues/160564))

Engine:
* Handle refresh exceptions in `ensureShardSearchActive` [#159526](https://github.com/elastic/elasticsearch/pull/159526)

Extract&Transform:
* Limit the connector description length [#159638](https://github.com/elastic/elasticsearch/pull/159638)

Geo:
* Bound geometry nesting depth at construction [#160004](https://github.com/elastic/elasticsearch/pull/160004)
* Fix H3 great-circle latitude correction edge selection [#160228](https://github.com/elastic/elasticsearch/pull/160228) (issue: [#159682](https://github.com/elastic/elasticsearch/issues/159682))

Inference:
* Convert `RecursiveChunker` to iterative and cap separator list size [#158589](https://github.com/elastic/elasticsearch/pull/158589)

Infra/Metrics:
* Make sure buffer files are cleared at startup [#159701](https://github.com/elastic/elasticsearch/pull/159701)

Ingest:
* Allow multipage PDFs on the semantic field [#159641](https://github.com/elastic/elasticsearch/pull/159641) (issue: [#158773](https://github.com/elastic/elasticsearch/issues/158773))

Machine Learning:
* Detect level changes which coincide with detecting new seasonality [#3209](https://github.com/elastic/ml-cpp/pull/3209) (issue: [#2730](https://github.com/elastic/ml-cpp/issues/2730))
* Fail closed on incomplete `TorchScript` pre-load state-hook scan [#3149](https://github.com/elastic/ml-cpp/pull/3149)
* Fail gracefully when restoring a categorizer with an out-of-range token ID [#3143](https://github.com/elastic/ml-cpp/pull/3143)
* Fix flaky CIoManagerTest/testFileIoGood test [#3017](https://github.com/elastic/ml-cpp/pull/3017)
* Fix flaky concurrent LFU cache count invariant under lock timeouts [#3090](https://github.com/elastic/ml-cpp/pull/3090)
* Mark ML controller non-dumpable before accepting commands [#3081](https://github.com/elastic/ml-cpp/pull/3081)
* Reject TorchScript custom state hooks before load and forbid inductor::_reinterpret_tensor [#3078](https://github.com/elastic/ml-cpp/pull/3078)
* Reject non-native ABIs in ML seccomp filter (socketcall/getuid collision) [#3080](https://github.com/elastic/ml-cpp/pull/3080)
* Stabilize uncertain trend forecasts [#3189](https://github.com/elastic/ml-cpp/pull/3189) (issue: [#2772](https://github.com/elastic/ml-cpp/issues/2772))

Mapping:
* Resolve high-cardinality keyword queries to `ScanningBinaryDocValuesAutomatonQuery` [#158603](https://github.com/elastic/elasticsearch/pull/158603) (issue: [#158597](https://github.com/elastic/elasticsearch/issues/158597))

SQL:
* Fix NPE/CCE in `ReplaceSumWithStats` on nested SUM [#159256](https://github.com/elastic/elasticsearch/pull/159256) (issue: [#159250](https://github.com/elastic/elasticsearch/issues/159250))

Search:
* Fix mixed-version CCS PIT bug (IllegalArgumentException unknown transport version) [#159248](https://github.com/elastic/elasticsearch/pull/159248) (issue: [#158991](https://github.com/elastic/elasticsearch/issues/158991))
* Fix query phase losing a listener in remote reduction rejection [#160152](https://github.com/elastic/elasticsearch/pull/160152) (issue: [#158625](https://github.com/elastic/elasticsearch/issues/158625))
* Fix request breaker leak in the rank feature phase [#158951](https://github.com/elastic/elasticsearch/pull/158951)
* Fix sorted search failures on empty shard results [#160132](https://github.com/elastic/elasticsearch/pull/160132)
* Improve consistency checks for PIT ids [#160179](https://github.com/elastic/elasticsearch/pull/160179)
* Release `top_hits` hits when CCS merge reduce fails [#160363](https://github.com/elastic/elasticsearch/pull/160363)
* Release late shard results after a phase failure [#160439](https://github.com/elastic/elasticsearch/pull/160439) (issue: [#160321](https://github.com/elastic/elasticsearch/issues/160321))
* Tolerate missing remote indices during the inference rewrite [#160207](https://github.com/elastic/elasticsearch/pull/160207) (issue: [#160203](https://github.com/elastic/elasticsearch/issues/160203))

Security:
* Consistency improvements for shard-level requests [#159691](https://github.com/elastic/elasticsearch/pull/159691)

TSDB:
* Reject Prometheus remote write 2.0 requests [#159987](https://github.com/elastic/elasticsearch/pull/159987)

Vector Search:
* Auto calibration error model should honour precondition [#158569](https://github.com/elastic/elasticsearch/pull/158569)
* Use effective manifold dimensionality for error std in auto calibration [#158158](https://github.com/elastic/elasticsearch/pull/158158)



## 9.4.8 [elasticsearch-9.4.8-release-notes]

### Highlights [elasticsearch-9.4.8-highlights]

::::{dropdown} Security advisory
The 9.4.8 release contains fixes for potential security vulnerabilities. Please see our [security advisory](https://discuss.elastic.co/c/announcements/security-announcements/31) for more details.
::::

### Features and enhancements [elasticsearch-9.4.8-features-enhancements]

Aggregations:
* Cap `multi_terms` aggregation at 128 fields [#157906](https://github.com/elastic/elasticsearch/pull/157906)

Authorization:
* [XM Cyber] Add `manage`, `create_index`, `read`, `index`, `write`, `delete`, permission for third party agent indices `kibana_system` [#160185](https://github.com/elastic/elasticsearch/pull/160185)

ES|QL:
* Bump Parquet Hadoop Bundle [#158981](https://github.com/elastic/elasticsearch/pull/158981)
* Bump `OpenTelemetry` to 1.62.0 in GCS modules [#152499](https://github.com/elastic/elasticsearch/pull/152499)
* Bump zstd-jni to 1.5.7-16 [#159621](https://github.com/elastic/elasticsearch/pull/159621)

Inference:
* [Inference API] Pass reasoning effort through to OpenAI chat completion [#156505](https://github.com/elastic/elasticsearch/pull/156505)

Infra/Core:
* Upgrade Jackson to 2.21.7 [#160501](https://github.com/elastic/elasticsearch/pull/160501)

Machine Learning:
* Add EuroBERT and Jina v5 ops to graph validation allowlist [#3015](https://github.com/elastic/ml-cpp/pull/3015)
* Better error handling regarding quantiles state documents [#2894](https://github.com/elastic/ml-cpp/pull/2894)
* Better handling of invalid JSON state documents [#2895](https://github.com/elastic/ml-cpp/pull/2895)
* Better messaging regarding OOM process termination [#2841](https://github.com/elastic/ml-cpp/pull/2841)
* Downgrade log severity for a batch of recoverable errors [#2889](https://github.com/elastic/ml-cpp/pull/2889)
* Harden pytorch_inference with TorchScript model graph validation [#3008](https://github.com/elastic/ml-cpp/pull/3008) (issue: [#2890](https://github.com/elastic/ml-cpp/issues/2890))
* Improve adherence to memory limits for the bucket gatherer [#2848](https://github.com/elastic/ml-cpp/pull/2848)
* Report the actual memory usage of the autodetect process [#2846](https://github.com/elastic/ml-cpp/pull/2846)
* Restrict file system access for pytorch models [#2851](https://github.com/elastic/ml-cpp/pull/2851)
* Update the PyTorch library to version 2.7.1 [#2863](https://github.com/elastic/ml-cpp/pull/2863)

Network:
* Netty upgrade 4.1.138.Final [#159561](https://github.com/elastic/elasticsearch/pull/159561)


### Fixes [elasticsearch-9.4.8-fixes]

CRUD:
* Fix replica divergence on sequence numbers disabled indices [#158870](https://github.com/elastic/elasticsearch/pull/158870) (issue: [#150408](https://github.com/elastic/elasticsearch/issues/150408))

Distributed:
* Allocation explain no longer starts gateway shard data fetches [#157766](https://github.com/elastic/elasticsearch/pull/157766) (issue: [#155449](https://github.com/elastic/elasticsearch/issues/155449))

ES|QL:
* Circuitbreak Base64 and `MvConcat/Zip` [#159659](https://github.com/elastic/elasticsearch/pull/159659)
* Fix NPE when folding regex [#158768](https://github.com/elastic/elasticsearch/pull/158768) (issue: [#158748](https://github.com/elastic/elasticsearch/issues/158748))
* Fix analyzer loop on repeated conversions [#159257](https://github.com/elastic/elasticsearch/pull/159257)
* Fix nested fields conflicting with object fields [#158573](https://github.com/elastic/elasticsearch/pull/158573) (issue: [#154011](https://github.com/elastic/elasticsearch/issues/154011))
* Reject TRANGE queries with a null start or offset [#159125](https://github.com/elastic/elasticsearch/pull/159125)
* Warn on GROK typed conversion failure [#160574](https://github.com/elastic/elasticsearch/pull/160574) (issue: [#160564](https://github.com/elastic/elasticsearch/issues/160564))

Engine:
* Handle refresh exceptions in `ensureShardSearchActive` [#159526](https://github.com/elastic/elasticsearch/pull/159526)

Extract&Transform:
* Limit the connector description length [#159638](https://github.com/elastic/elasticsearch/pull/159638)

Geo:
* Bound geometry nesting depth at construction [#160004](https://github.com/elastic/elasticsearch/pull/160004)
* Fix H3 great-circle latitude correction edge selection [#160228](https://github.com/elastic/elasticsearch/pull/160228) (issue: [#159682](https://github.com/elastic/elasticsearch/issues/159682))

Inference:
* Convert `RecursiveChunker` to iterative and cap separator list size [#158589](https://github.com/elastic/elasticsearch/pull/158589)

Infra/Core:
* Skip unrelated files when scanning config dir for log4j2.properties [#150016](https://github.com/elastic/elasticsearch/pull/150016)

Machine Learning:
* Auto-stop datafeed after consecutive extraction failures [#159554](https://github.com/elastic/elasticsearch/pull/159554) (issue: [#158426](https://github.com/elastic/elasticsearch/issues/158426))
* Detect level changes which coincide with detecting new seasonality [#3209](https://github.com/elastic/ml-cpp/pull/3209) (issue: [#2730](https://github.com/elastic/ml-cpp/issues/2730))
* Fail closed on incomplete `TorchScript` pre-load state-hook scan [#3149](https://github.com/elastic/ml-cpp/pull/3149)
* Fail gracefully when restoring a categorizer with an out-of-range token ID [#3143](https://github.com/elastic/ml-cpp/pull/3143)
* Fix flaky CIoManagerTest/testFileIoGood test [#3017](https://github.com/elastic/ml-cpp/pull/3017)
* Fix flaky concurrent LFU cache count invariant under lock timeouts [#3090](https://github.com/elastic/ml-cpp/pull/3090)
* Mark ML controller non-dumpable before accepting commands [#3081](https://github.com/elastic/ml-cpp/pull/3081)
* Prevent AD job reopen from exhausting search scroll contexts during mass reassignment [#154925](https://github.com/elastic/elasticsearch/pull/154925) (issue: [#153260](https://github.com/elastic/elasticsearch/issues/153260))
* Reject TorchScript custom state hooks before load and forbid inductor::_reinterpret_tensor [#3078](https://github.com/elastic/ml-cpp/pull/3078)
* Reject non-native ABIs in ML seccomp filter (socketcall/getuid collision) [#3080](https://github.com/elastic/ml-cpp/pull/3080)
* Stabilize uncertain trend forecasts [#3189](https://github.com/elastic/ml-cpp/pull/3189) (issue: [#2772](https://github.com/elastic/ml-cpp/issues/2772))

SQL:
* Fix NPE/CCE in `ReplaceSumWithStats` on nested SUM [#159256](https://github.com/elastic/elasticsearch/pull/159256) (issue: [#159250](https://github.com/elastic/elasticsearch/issues/159250))

Search:
* Fix mixed-version CCS PIT bug (IllegalArgumentException unknown transport version) [#159248](https://github.com/elastic/elasticsearch/pull/159248) (issue: [#158991](https://github.com/elastic/elasticsearch/issues/158991))
* Fix request breaker leak in the rank feature phase [#158951](https://github.com/elastic/elasticsearch/pull/158951)
* Fix sorted search failures on empty shard results [#160132](https://github.com/elastic/elasticsearch/pull/160132)
* Improve consistency checks for PIT ids [#160179](https://github.com/elastic/elasticsearch/pull/160179)
* Release `top_hits` hits when CCS merge reduce fails [#160363](https://github.com/elastic/elasticsearch/pull/160363)
* Release late shard results after a phase failure [#160439](https://github.com/elastic/elasticsearch/pull/160439) (issue: [#160321](https://github.com/elastic/elasticsearch/issues/160321))
* Tolerate missing remote indices during the inference rewrite [#160207](https://github.com/elastic/elasticsearch/pull/160207) (issue: [#160203](https://github.com/elastic/elasticsearch/issues/160203))

Security:
* Consistency improvements for shard-level requests [#159691](https://github.com/elastic/elasticsearch/pull/159691)

TSDB:
* Reject Prometheus remote write 2.0 requests [#159987](https://github.com/elastic/elasticsearch/pull/159987)



## 9.4.7 [elasticsearch-9.4.7-release-notes]

### Features and enhancements [elasticsearch-9.4.7-features-enhancements]

Audit:
* Add `request.raw_body` to audit events for protobuf request bodies [#158143](https://github.com/elastic/elasticsearch/pull/158143)
* Reject oversized request bodies when request-body auditing is enabled [#157760](https://github.com/elastic/elasticsearch/pull/157760)

Machine Learning:
* Add EuroBERT and Jina v5 ops to graph validation allowlist [#3015](https://github.com/elastic/ml-cpp/pull/3015)
* Better error handling regarding quantiles state documents [#2894](https://github.com/elastic/ml-cpp/pull/2894)
* Better handling of invalid JSON state documents [#2895](https://github.com/elastic/ml-cpp/pull/2895)
* Better messaging regarding out of memory process termination [#2841](https://github.com/elastic/ml-cpp/pull/2841)
* Downgrade log severity for a batch of recoverable errors [#2889](https://github.com/elastic/ml-cpp/pull/2889)
* Harden `pytorch_inference` with TorchScript model graph validation [#3008](https://github.com/elastic/ml-cpp/pull/3008) (issue: [#2890](https://github.com/elastic/ml-cpp/issues/2890))
* Improve adherence to memory limits for the bucket gatherer [#2848](https://github.com/elastic/ml-cpp/pull/2848)
* Report the actual memory usage of the autodetect process [#2846](https://github.com/elastic/ml-cpp/pull/2846)
* Restrict file system access for PyTorch models [#2851](https://github.com/elastic/ml-cpp/pull/2851)
* Update the PyTorch library to version 2.7.1 [#2863](https://github.com/elastic/ml-cpp/pull/2863)

Search:
* Apply `_msearch` memory bounds, cancellation, and metrics to `_msearch/template` API [#157642](https://github.com/elastic/elasticsearch/pull/157642)


### Fixes [elasticsearch-9.4.7-fixes]

Analysis:
* Add option to limit the number of characters in analyze filters [#158713](https://github.com/elastic/elasticsearch/pull/158713)
* Bound `min_hash` filter parameters to prevent out of memory errors [#154480](https://github.com/elastic/elasticsearch/pull/154480)
* Cap `min_hash` filter parameters to a valid range [#158211](https://github.com/elastic/elasticsearch/pull/158211)

Authorization:
* Fix field-level security filtering for `_field_names` terms [#157889](https://github.com/elastic/elasticsearch/pull/157889)
* Reject `allow_restricted_indices=true` consistently in roles granted by users with the `manage_roles` privilege [#158831](https://github.com/elastic/elasticsearch/pull/158831)

Codec:
* Fix crash in synthetic `_id` lookup during shard relocation prewarm [#158537](https://github.com/elastic/elasticsearch/pull/158537)

Data streams:
* Fix data stream auto-sharding using stale index settings [#157634](https://github.com/elastic/elasticsearch/pull/157634) (issue: [#134505](https://github.com/elastic/elasticsearch/issues/134505))

ES|QL:
* Fix `ROUND` overflowing integer values when used with negative precision [#156412](https://github.com/elastic/elasticsearch/pull/156412) (issue: [#156411](https://github.com/elastic/elasticsearch/issues/156411))
* Fix failures when reading `_ignored_source` out of document order [#157798](https://github.com/elastic/elasticsearch/pull/157798)
* Return HTTP 400 for an unresolved maximal marginal relevance (MMR) query vector [#158301](https://github.com/elastic/elasticsearch/pull/158301) (issue: [#157876](https://github.com/elastic/elasticsearch/issues/157876))
* When reversing strings, treat carriage return line feed (CRLF) as a single control character, in line with UTF guidelines [#158745](https://github.com/elastic/elasticsearch/pull/158745)

Inference:
* Fix null pointer exception in Amazon Bedrock chat completion when a message has no content [#158527](https://github.com/elastic/elasticsearch/pull/158527) (issue: [#158521](https://github.com/elastic/elasticsearch/issues/158521))

Machine Learning:
* Fail closed on incomplete `TorchScript` pre-load state-hook scan [#3149](https://github.com/elastic/ml-cpp/pull/3149)
* Fail gracefully when restoring a categorizer with an out of range token ID [#3143](https://github.com/elastic/ml-cpp/pull/3143)
* Fix flaky concurrent least frequently used (LFU) cache count invariant under lock timeouts [#3090](https://github.com/elastic/ml-cpp/pull/3090)
* Harden the Linux system call filter for machine learning native processes to block non-native instruction set variants [#3080](https://github.com/elastic/ml-cpp/pull/3080)
* Mark machine learning controller non-dumpable before accepting commands [#3081](https://github.com/elastic/ml-cpp/pull/3081)
* Reject TorchScript custom state hooks before load and forbid `inductor::_reinterpret_tensor` [#3078](https://github.com/elastic/ml-cpp/pull/3078)
* Reject a blank datafeed ID in stop datafeed requests [#157929](https://github.com/elastic/elasticsearch/pull/157929)
* Reject a blank job ID in close job requests [#158020](https://github.com/elastic/elasticsearch/pull/158020)
* Report skipped clusters in datafeed stats after a cross-cluster search failure [#157567](https://github.com/elastic/elasticsearch/pull/157567)
* Return HTTP 4xx status codes when machine learning nodes are exhausted [#155310](https://github.com/elastic/elasticsearch/pull/155310)

Mapping:
* Fix composite aggregations returning no buckets on logsdb timestamp fields [#158060](https://github.com/elastic/elasticsearch/pull/158060) (issue: [#158008](https://github.com/elastic/elasticsearch/issues/158008))

SQL:
* Fix the SQL `INSERT` function ignoring the result size limit [#157752](https://github.com/elastic/elasticsearch/pull/157752)

Search:
* Fix `knn` query pre-filtering for `exists` queries on inference fields [#158296](https://github.com/elastic/elasticsearch/pull/158296) (issue: [#157951](https://github.com/elastic/elasticsearch/issues/157951))
* Speed up `_shard_doc` `search_after` pagination by applying sort pruning [#157044](https://github.com/elastic/elasticsearch/pull/157044) (issue: [#155559](https://github.com/elastic/elasticsearch/issues/155559))

TSDB:
* Guard against oversized protobuf requests causing out of memory failures [#157968](https://github.com/elastic/elasticsearch/pull/157968)

Templates:
* Reduce memory usage when serializing component and composable templates in GET API responses [#158175](https://github.com/elastic/elasticsearch/pull/158175)

Vector Search:
* Fix reading `bfloat16` values from older index formats with different endianness [#157730](https://github.com/elastic/elasticsearch/pull/157730) (issue: [#157696](https://github.com/elastic/elasticsearch/issues/157696))



## 9.5.4 [elasticsearch-9.5.4-release-notes]

### Features and enhancements [elasticsearch-9.5.4-features-enhancements]

Authorization:
* Add `manage`, `create_index`, `read`, `index`, `write`, `delete`, permission for third party agent indices `kibana_system` [#156029](https://github.com/elastic/elasticsearch/pull/156029)

Infra/Core:
* Upgrade Jackson to 2.21.6 [#157295](https://github.com/elastic/elasticsearch/pull/157295) (issue: [#141442](https://github.com/elastic/elasticsearch/issues/141442))

Machine Learning:
* Add EuroBERT and Jina v5 ops to graph validation allowlist [#3015](https://github.com/elastic/ml-cpp/pull/3015)
* Better error handling regarding quantiles state documents [#2894](https://github.com/elastic/ml-cpp/pull/2894)
* Better handling of invalid JSON state documents [#2895](https://github.com/elastic/ml-cpp/pull/2895)
* Better messaging regarding out of memory process termination [#2841](https://github.com/elastic/ml-cpp/pull/2841)
* Downgrade log severity for a batch of recoverable errors [#2889](https://github.com/elastic/ml-cpp/pull/2889)
* Harden `pytorch_inference` with TorchScript model graph validation [#3008](https://github.com/elastic/ml-cpp/pull/3008) (issue: [#2890](https://github.com/elastic/ml-cpp/issues/2890))
* Improve adherence to memory limits for the bucket gatherer [#2848](https://github.com/elastic/ml-cpp/pull/2848)
* Report the actual memory usage of the autodetect process [#2846](https://github.com/elastic/ml-cpp/pull/2846)
* Update the PyTorch library to version 2.7.1 [#2863](https://github.com/elastic/ml-cpp/pull/2863)

Search:
* Apply `_msearch` memory bounds, cancellation, and metrics to `_msearch/template` API [#157642](https://github.com/elastic/elasticsearch/pull/157642)

Vector Search:
* Improve vector search calibration performance [#153577](https://github.com/elastic/elasticsearch/pull/153577)


### Fixes [elasticsearch-9.5.4-fixes]

Analysis:
* Bound `min_hash` filter parameters to prevent out of memory errors [#154480](https://github.com/elastic/elasticsearch/pull/154480)
* Cap `min_hash` filter parameters to a valid range [#158211](https://github.com/elastic/elasticsearch/pull/158211)

Authorization:
* Reject `allow_restricted_indices=true` consistently in roles granted by users with the `manage_roles` privilege [#158831](https://github.com/elastic/elasticsearch/pull/158831)

Codec:
* Fix synthetic `_id` `Terms#getMax` crash during relocation id-lookup prewarm [#158537](https://github.com/elastic/elasticsearch/pull/158537)

Columnar:
* Add doc-values fallback for `unsigned_long` queries [#158545](https://github.com/elastic/elasticsearch/pull/158545)

ES|QL:
* Fix incorrect results with `COUNT(mv_field)` on not indexed numeric or date fields [#158381](https://github.com/elastic/elasticsearch/pull/158381)
* Return 400 for unresolved MMR query vector [#158301](https://github.com/elastic/elasticsearch/pull/158301) (issue: [#157876](https://github.com/elastic/elasticsearch/issues/157876))
* When reversing strings, treat carriage return line feed (CRLF) as a single control character, in line with UTF guidelines [#158745](https://github.com/elastic/elasticsearch/pull/158745)

Inference:
* Fix null pointer exception in Amazon Bedrock chat completion when a message has no content [#158527](https://github.com/elastic/elasticsearch/pull/158527) (issue: [#158521](https://github.com/elastic/elasticsearch/issues/158521))

Machine Learning:
* Fail closed on incomplete `TorchScript` pre-load state-hook scan [#3149](https://github.com/elastic/ml-cpp/pull/3149)
* Fail gracefully when restoring a categorizer with an out of range token ID [#3143](https://github.com/elastic/ml-cpp/pull/3143)
* Fix flaky concurrent least frequently used (LFU) cache count invariant under lock timeouts [#3090](https://github.com/elastic/ml-cpp/pull/3090)
* Harden the Linux system call filter for machine learning native processes to block non-native instruction set variants [#3080](https://github.com/elastic/ml-cpp/pull/3080)
* Mark machine learning controller non-dumpable before accepting commands [#3081](https://github.com/elastic/ml-cpp/pull/3081)
* Prevent anomaly detection job reopen from exhausting search scroll contexts during mass reassignment [#154925](https://github.com/elastic/elasticsearch/pull/154925) (issue: [#153260](https://github.com/elastic/elasticsearch/issues/153260))
* Reject TorchScript custom state hooks before load and forbid `inductor::_reinterpret_tensor` [#3078](https://github.com/elastic/ml-cpp/pull/3078)
* Return HTTP 4xx status codes when machine learning nodes are exhausted [#155310](https://github.com/elastic/elasticsearch/pull/155310)

Mapping:
* Fix LIKE/RLIKE list of patterns returning wrong results on non-indexed keyword fields and errors on wildcard fields [#158228](https://github.com/elastic/elasticsearch/pull/158228)
* Fix missing counts in `contains` mapper query [#158187](https://github.com/elastic/elasticsearch/pull/158187)

Search:
* Fix `knn` query pre-filtering for `exists` queries on inference fields [#158296](https://github.com/elastic/elasticsearch/pull/158296) (issue: [#157951](https://github.com/elastic/elasticsearch/issues/157951))

TSDB:
* Guard against oversized protobuf requests causing out of memory failures [#157968](https://github.com/elastic/elasticsearch/pull/157968)

Task Management:
* Fix leaked bulk task when shard dispatch fails [#158112](https://github.com/elastic/elasticsearch/pull/158112) (issue: [#158019](https://github.com/elastic/elasticsearch/issues/158019))
* Fix leaked cancellation task in bulk indexing [#158108](https://github.com/elastic/elasticsearch/pull/158108) (issue: [#158018](https://github.com/elastic/elasticsearch/issues/158018))

Templates:
* Reduce memory usage when serializing component and composable templates in GET API responses [#158175](https://github.com/elastic/elasticsearch/pull/158175)



## 9.5.3 [elasticsearch-9.5.3-release-notes]

### Features and enhancements [elasticsearch-9.5.3-features-enhancements]

Audit:
* Add `request.raw_body` to audit events for protobuf request bodies [#158143](https://github.com/elastic/elasticsearch/pull/158143)
* Reject oversized request bodies when request-body auditing is enabled [#157760](https://github.com/elastic/elasticsearch/pull/157760)

Vector Search:
* Speed up vector quantization calibration during index merge [#153577](https://github.com/elastic/elasticsearch/pull/153577)


### Fixes [elasticsearch-9.5.3-fixes]

Analysis:
* Limit `min_hash` filter parameters to prevent integer overflow [#158211](https://github.com/elastic/elasticsearch/pull/158211)
* Prevent out-of-memory errors from extreme `min_hash` filter settings [#154480](https://github.com/elastic/elasticsearch/pull/154480)

Authorization:
* Fix field-level security filtering for `_field_names` terms [#157889](https://github.com/elastic/elasticsearch/pull/157889)

CRUD:
* Prevent indexing-pressure rejections from stopping an entire bulk shard request [#158235](https://github.com/elastic/elasticsearch/pull/158235) (issue: [#158212](https://github.com/elastic/elasticsearch/issues/158212))

Columnar:
* Fix `BYTE_LENGTH` returning 0 for `keyword` fields in columnar mode [#157858](https://github.com/elastic/elasticsearch/pull/157858)
* Fix incorrect `MV_MIN` and `MV_PERCENTILE` results in columnar mode [#157857](https://github.com/elastic/elasticsearch/pull/157857) (issue: [#157817](https://github.com/elastic/elasticsearch/issues/157817))

Data streams:
* Fix data stream auto-sharding using stale index settings [#157634](https://github.com/elastic/elasticsearch/pull/157634) (issue: [#134505](https://github.com/elastic/elasticsearch/issues/134505))

ES|QL:
* Fix `MV_MIN` and `MV_MAX` on `ip` fields in columnar mode [#157790](https://github.com/elastic/elasticsearch/pull/157790) (issue: [#157521](https://github.com/elastic/elasticsearch/issues/157521))
* Fix `ROUND` overflowing integer values when used with negative precision [#156412](https://github.com/elastic/elasticsearch/pull/156412) (issue: [#156411](https://github.com/elastic/elasticsearch/issues/156411))
* Fix `TS` `STATS` dropping constant literal aggregates [#157148](https://github.com/elastic/elasticsearch/pull/157148) (issue: [#157103](https://github.com/elastic/elasticsearch/issues/157103))
* Fix failures in string functions that use extracted fields [#156980](https://github.com/elastic/elasticsearch/pull/156980)
* Fix failures when reading `_ignored_source` out of document order [#157798](https://github.com/elastic/elasticsearch/pull/157798)
* Fix query failures when a multi-field sub-field has conflicting types across indices [#156326](https://github.com/elastic/elasticsearch/pull/156326)

Engine:
* Fix translog resource leaks and leftover upload tasks on node shutdown [#149429](https://github.com/elastic/elasticsearch/pull/149429) (issue: [#149343](https://github.com/elastic/elasticsearch/issues/149343))

Inference:
* Fix secret rotation in the inference `_update` API [#157214](https://github.com/elastic/elasticsearch/pull/157214)

Machine Learning:
* Reject a blank datafeed ID in stop datafeed requests [#157929](https://github.com/elastic/elasticsearch/pull/157929)
* Reject a blank job ID in close job requests [#158020](https://github.com/elastic/elasticsearch/pull/158020)
* Report skipped clusters in datafeed stats after a cross-cluster search failure [#157567](https://github.com/elastic/elasticsearch/pull/157567)

Mapping:
* Fix composite aggregations returning no buckets on logsdb timestamp fields [#158060](https://github.com/elastic/elasticsearch/pull/158060) (issue: [#158008](https://github.com/elastic/elasticsearch/issues/158008))
* Fix contains queries failing on single-valued keyword fields [#158187](https://github.com/elastic/elasticsearch/pull/158187)
* Fix search crashes from empty collect ranges in doc-values queries [#157630](https://github.com/elastic/elasticsearch/pull/157630)

Reindex:
* Fail reindex tasks that cannot relocate during node shutdown [#150342](https://github.com/elastic/elasticsearch/pull/150342) (issues: [#150294](https://github.com/elastic/elasticsearch/issues/150294), [#150295](https://github.com/elastic/elasticsearch/issues/150295))

SQL:
* Fix the SQL `INSERT` function ignoring the result size limit [#157752](https://github.com/elastic/elasticsearch/pull/157752)

Search:
* Fix kNN automatic pre-filtering for `exists` queries on inference fields [#158296](https://github.com/elastic/elasticsearch/pull/158296) (issue: [#157951](https://github.com/elastic/elasticsearch/issues/157951))
* Speed up `_shard_doc` `search_after` pagination by applying sort pruning [#157044](https://github.com/elastic/elasticsearch/pull/157044) (issue: [#155559](https://github.com/elastic/elasticsearch/issues/155559))

Task Management:
* Fix leaking cancellation tasks in incremental bulk indexing [#158108](https://github.com/elastic/elasticsearch/pull/158108) (issue: [#158018](https://github.com/elastic/elasticsearch/issues/158018))

Templates:
* Reduce memory usage when retrieving component and composable templates [#158175](https://github.com/elastic/elasticsearch/pull/158175)

Vector Search:
* Fix reading `bfloat16` values from older index formats with different endianness [#157730](https://github.com/elastic/elasticsearch/pull/157730) (issue: [#157696](https://github.com/elastic/elasticsearch/issues/157696))
* Restore early-exit scoring across segments for IVF search [#157229](https://github.com/elastic/elasticsearch/pull/157229)



## 9.4.6 [elasticsearch-9.4.6-release-notes]

### Features and enhancements [elasticsearch-9.4.6-features-enhancements]

Authorization:
* Grant `kibana_system` access to PingDirectory indices so ILM can delete them [#156029](https://github.com/elastic/elasticsearch/pull/156029)

FIPS:
* Upgrade Bouncy Castle FIPS to 1.0.2.7 and 2.0.2 [#156296](https://github.com/elastic/elasticsearch/pull/156296)

Infra/Core:
* Upgrade ASM to 9.10.1 [#156213](https://github.com/elastic/elasticsearch/pull/156213)
* Upgrade the bundled JDK to 26.0.2 [#156203](https://github.com/elastic/elasticsearch/pull/156203)

Machine Learning:
* Add EuroBERT and Jina v5 ops to graph validation allowlist [#3015](https://github.com/elastic/ml-cpp/pull/3015)
* Harden `pytorch_inference` with TorchScript model graph validation [#3008](https://github.com/elastic/ml-cpp/pull/3008) (issue: [#2890](https://github.com/elastic/ml-cpp/issues/2890))
* Improve adherence to memory limits for the bucket gatherer [#2848](https://github.com/elastic/ml-cpp/pull/2848)
* Improve error handling for quantiles state documents [#2894](https://github.com/elastic/ml-cpp/pull/2894)
* Improve handling of invalid JSON state documents [#2895](https://github.com/elastic/ml-cpp/pull/2895)
* Improve messages when a process is stopped after running out of memory [#2841](https://github.com/elastic/ml-cpp/pull/2841)
* Lower the log severity of recoverable errors [#2889](https://github.com/elastic/ml-cpp/pull/2889)
* Report the actual memory usage of the autodetect process [#2846](https://github.com/elastic/ml-cpp/pull/2846)
* Restrict file system access for PyTorch models [#2851](https://github.com/elastic/ml-cpp/pull/2851)
* Upgrade PyTorch to 2.7.1 [#2863](https://github.com/elastic/ml-cpp/pull/2863)

Search:
* Improve search throughput by removing a lock in query cache stats lookup [#156902](https://github.com/elastic/elasticsearch/pull/156902)

Security:
* Upgrade `httpclient5` to 5.6.4 [#157564](https://github.com/elastic/elasticsearch/pull/157564)


### Fixes [elasticsearch-9.4.6-fixes]

Aggregations:
* Fix `percentiles` aggregations failing with an already closed breaker error [#157254](https://github.com/elastic/elasticsearch/pull/157254) (issue: [#157206](https://github.com/elastic/elasticsearch/issues/157206))
* Fix rank estimation ignoring min and max in exponential histograms [#156268](https://github.com/elastic/elasticsearch/pull/156268) (issue: [#156057](https://github.com/elastic/elasticsearch/issues/156057))

CRUD:
* Retry writes when the target primary is unassigned during a shard split [#157255](https://github.com/elastic/elasticsearch/pull/157255) (issue: [#156982](https://github.com/elastic/elasticsearch/issues/156982))

Distributed:
* Fix deletes silently skipped on TSDB indices that use synthetic `_id` [#156903](https://github.com/elastic/elasticsearch/pull/156903) (issue: [#151326](https://github.com/elastic/elasticsearch/issues/151326))

ES|QL:
* Account for deferred aggregation memory in the request circuit breaker [#155600](https://github.com/elastic/elasticsearch/pull/155600) (issue: [#148516](https://github.com/elastic/elasticsearch/issues/148516))
* Account for t-digest percentiles memory in the request circuit breaker [#155586](https://github.com/elastic/elasticsearch/pull/155586)
* Fix `TS` queries that name a time bucket after the timestamp field [#155623](https://github.com/elastic/elasticsearch/pull/155623)
* Fix incorrect results when sorting on multiple keys with a `LIMIT` [#155923](https://github.com/elastic/elasticsearch/pull/155923)
* Fix unresolved columns in `CASE` with `CIDR_MATCH` and implicit `ip` casts [#156162](https://github.com/elastic/elasticsearch/pull/156162) (issue: [#155979](https://github.com/elastic/elasticsearch/issues/155979))
* Reduce overhead of `TS` queries by pruning unused dimension fields [#157250](https://github.com/elastic/elasticsearch/pull/157250)
* Reject 2^63 when converting `double` to `long` [#157555](https://github.com/elastic/elasticsearch/pull/157555) (issue: [#157551](https://github.com/elastic/elasticsearch/issues/157551))
* Reject `COUNT_DISTINCT` precision thresholds outside the integer range [#157553](https://github.com/elastic/elasticsearch/pull/157553) (issue: [#157549](https://github.com/elastic/elasticsearch/issues/157549))

Inference:
* Fix Google Vertex AI tool calls with non-string argument values [#156665](https://github.com/elastic/elasticsearch/pull/156665) (issue: [#156644](https://github.com/elastic/elasticsearch/issues/156644))
* Fix inference and security cache clearing on multi-node clusters [#156603](https://github.com/elastic/elasticsearch/pull/156603)

Infra/Metrics:
* Fix `NullPointerException` from async telemetry instruments at shutdown [#157161](https://github.com/elastic/elasticsearch/pull/157161)

Machine Learning:
* Fail closed when the TorchScript state hook scan is incomplete [#3149](https://github.com/elastic/ml-cpp/pull/3149)
* Fail gracefully when restoring a categorizer with an out-of-range token ID [#3143](https://github.com/elastic/ml-cpp/pull/3143)
* Fix LFU cache count drift when a lock times out [#3090](https://github.com/elastic/ml-cpp/pull/3090)
* Fix flaky CIoManagerTest/testFileIoGood test [#3017](https://github.com/elastic/ml-cpp/pull/3017)
* Fix machine learning daily maintenance failing when security is enabled [#148554](https://github.com/elastic/elasticsearch/pull/148554)
* Mark the machine learning controller non-dumpable before accepting commands [#3081](https://github.com/elastic/ml-cpp/pull/3081)
* Re-audit repeated datafeed extraction errors instead of reporting once [#157565](https://github.com/elastic/elasticsearch/pull/157565)
* Reject TorchScript custom state hooks and `inductor::_reinterpret_tensor` [#3078](https://github.com/elastic/ml-cpp/pull/3078)
* Reject non-native ABIs in the machine learning seccomp filter [#3080](https://github.com/elastic/ml-cpp/pull/3080)

SLM:
* Fix SLM stats recording the wrong outcome for concurrent snapshots [#155934](https://github.com/elastic/elasticsearch/pull/155934) (issue: [#155621](https://github.com/elastic/elasticsearch/issues/155621))

SQL:
* Reject `ROUND` results that overflow `byte` or `short` [#157554](https://github.com/elastic/elasticsearch/pull/157554) (issue: [#157550](https://github.com/elastic/elasticsearch/issues/157550))

Search:
* Ensure batched queries always return a response [#155908](https://github.com/elastic/elasticsearch/pull/155908)
* Fail the request instead of the node on deeply nested aggregations [#155745](https://github.com/elastic/elasticsearch/pull/155745)
* Fix nested and `mode`-based sorts on `integer` fields returning incorrect values on indices created before 8.19 or in 9.0.x [#155580](https://github.com/elastic/elasticsearch/pull/155580) (issue: [#155243](https://github.com/elastic/elasticsearch/issues/155243))
* Fix search failures when a segment closes during a query cache stats update [#157050](https://github.com/elastic/elasticsearch/pull/157050)
* Keep scroll contexts on transient search queue rejection [#155697](https://github.com/elastic/elasticsearch/pull/155697) (issue: [#90912](https://github.com/elastic/elasticsearch/issues/90912))
* Limit aggregation nesting depth with `search.aggs.max_nested_depth` [#155743](https://github.com/elastic/elasticsearch/pull/155743)
* Reject `null` values in `search_after` instead of failing the search [#132434](https://github.com/elastic/elasticsearch/pull/132434) (issue: [#132370](https://github.com/elastic/elasticsearch/issues/132370))
* Stop returning a user field named `_type` as search hit metadata [#155706](https://github.com/elastic/elasticsearch/pull/155706) (issue: [#110438](https://github.com/elastic/elasticsearch/issues/110438))

Snapshot/Restore:
* Halt the node on fatal errors during S3 multipart uploads [#156765](https://github.com/elastic/elasticsearch/pull/156765)

Transform:
* Preserve security headers when copying a transform configuration [#156191](https://github.com/elastic/elasticsearch/pull/156191)

Vector Search:
* Fix search failures when many field patterns match no vector fields [#156466](https://github.com/elastic/elasticsearch/pull/156466)
* Score nested kNN `inner_hits` like the query phase [#156332](https://github.com/elastic/elasticsearch/pull/156332) (issue: [#138496](https://github.com/elastic/elasticsearch/issues/138496))



## 9.5.2 [elasticsearch-9.5.2-release-notes]

### Features and enhancements [elasticsearch-9.5.2-features-enhancements]

FIPS:
* Upgrade Bouncy Castle FIPS to 1.0.2.7 and 2.0.2 [#156296](https://github.com/elastic/elasticsearch/pull/156296)

Infra/Core:
* Upgrade ASM to 9.10.1 [#156213](https://github.com/elastic/elasticsearch/pull/156213)
* Upgrade the bundled JDK to 26.0.2 [#156203](https://github.com/elastic/elasticsearch/pull/156203)

Mapping:
* Upgrade to Lucene 10.5.1 [#156643](https://github.com/elastic/elasticsearch/pull/156643)

Security:
* Upgrade Jackson to 2.21.5 for ES|QL and Arrow [#156368](https://github.com/elastic/elasticsearch/pull/156368)


### Fixes [elasticsearch-9.5.2-fixes]

Aggregations:
* Fix rank estimation ignoring min and max in exponential histograms [#156268](https://github.com/elastic/elasticsearch/pull/156268) (issue: [#156057](https://github.com/elastic/elasticsearch/issues/156057))

Downsampling:
* Fix duplicate field in the cumulative histogram reset document [#156287](https://github.com/elastic/elasticsearch/pull/156287) (issue: [#156276](https://github.com/elastic/elasticsearch/issues/156276))

ES|QL:
* Account for deferred aggregation memory in the request circuit breaker [#155600](https://github.com/elastic/elasticsearch/pull/155600) (issue: [#148516](https://github.com/elastic/elasticsearch/issues/148516))
* Account for t-digest percentiles memory in the request circuit breaker [#155586](https://github.com/elastic/elasticsearch/pull/155586)
* Fix `TS` `STATS` aggregate aliases that collide with grouping keys [#155312](https://github.com/elastic/elasticsearch/pull/155312) (issue: [#153507](https://github.com/elastic/elasticsearch/issues/153507))
* Fix `TS` queries that name a time bucket after the timestamp field [#155623](https://github.com/elastic/elasticsearch/pull/155623)
* Fix incorrect results from Parquet predicate pushdown on multi-valued fields [#156604](https://github.com/elastic/elasticsearch/pull/156604)
* Replace an IN subquery evaluated as a false filter with an empty local relation [#155648](https://github.com/elastic/elasticsearch/pull/155648) (issue: [#155563](https://github.com/elastic/elasticsearch/issues/155563))

Inference:
* Fix Anthropic translation to the unified schema [#155314](https://github.com/elastic/elasticsearch/pull/155314)
* Fix Google Vertex AI tool calls with non-string argument values [#156665](https://github.com/elastic/elasticsearch/pull/156665) (issue: [#156644](https://github.com/elastic/elasticsearch/issues/156644))
* Fix inference and security cache clearing on multi-node clusters [#156603](https://github.com/elastic/elasticsearch/pull/156603)
* Translate unified tool-calling message blocks to the Anthropic format [#154607](https://github.com/elastic/elasticsearch/pull/154607)

Infra/Core:
* Fix `IllegalStateException` when a truncated string cuts off in the middle of a JSON object [#156382](https://github.com/elastic/elasticsearch/pull/156382) (issue: [#156289](https://github.com/elastic/elasticsearch/issues/156289))

Machine Learning:
* Fail closed when the TorchScript state hook scan is incomplete [#3149](https://github.com/elastic/ml-cpp/pull/3149)
* Fail gracefully when restoring a categorizer with an out-of-range token ID [#3143](https://github.com/elastic/ml-cpp/pull/3143)

Search:
* Count failed `_msearch` sub-search responses against the circuit breaker [#156683](https://github.com/elastic/elasticsearch/pull/156683)
* Ensure batched queries always return a response [#155908](https://github.com/elastic/elasticsearch/pull/155908)
* Fail the request instead of the node on deeply nested aggregations [#155745](https://github.com/elastic/elasticsearch/pull/155745)
* Fix nested and `mode`-based sorts on `integer` fields returning incorrect values on indices created before 8.19 or in 9.0.x [#155580](https://github.com/elastic/elasticsearch/pull/155580) (issue: [#155243](https://github.com/elastic/elasticsearch/issues/155243))
* Keep scroll contexts on transient search queue rejection [#155697](https://github.com/elastic/elasticsearch/pull/155697) (issue: [#90912](https://github.com/elastic/elasticsearch/issues/90912))
* Limit aggregation nesting depth with `search.aggs.max_nested_depth` [#155743](https://github.com/elastic/elasticsearch/pull/155743)
* Reject `null` values in `search_after` instead of failing the search [#132434](https://github.com/elastic/elasticsearch/pull/132434) (issue: [#132370](https://github.com/elastic/elasticsearch/issues/132370))
* Stop returning a user field named `_type` as search hit metadata [#155706](https://github.com/elastic/elasticsearch/pull/155706) (issue: [#110438](https://github.com/elastic/elasticsearch/issues/110438))

Snapshot/Restore:
* Halt the node on fatal errors during S3 multipart uploads [#156765](https://github.com/elastic/elasticsearch/pull/156765)

Transform:
* Preserve security headers when copying a transform configuration [#156191](https://github.com/elastic/elasticsearch/pull/156191)

Vector Search:
* Fix `DOT_PRODUCT` and `COSINE` score clamping in the BBQ vector scorer [#156015](https://github.com/elastic/elasticsearch/pull/156015) (issues: [#156010](https://github.com/elastic/elasticsearch/issues/156010), [#156011](https://github.com/elastic/elasticsearch/issues/156011), [#156009](https://github.com/elastic/elasticsearch/issues/156009), [#156012](https://github.com/elastic/elasticsearch/issues/156012))
* Fix search failures when many field patterns match no vector fields [#156466](https://github.com/elastic/elasticsearch/pull/156466)
* Fix the `auto_calibrate` index option being rejected by a leftover experimental flag [#156623](https://github.com/elastic/elasticsearch/pull/156623)
* Score nested kNN `inner_hits` like the query phase [#156332](https://github.com/elastic/elasticsearch/pull/156332) (issue: [#138496](https://github.com/elastic/elasticsearch/issues/138496))



## 9.4.5 [elasticsearch-9.4.5-release-notes]

### Features and enhancements [elasticsearch-9.4.5-features-enhancements]

FIPS:
* Update Bouncy Castle FIPS TLS libraries [#155937](https://github.com/elastic/elasticsearch/pull/155937)

Infra/Core:
* Upgrade lz4-java to 1.11.1 [#155598](https://github.com/elastic/elasticsearch/pull/155598)

Infra/Plugins:
* Add `policy_base_id` field to fleet-agents and fleet-policies index templates [#154521](https://github.com/elastic/elasticsearch/pull/154521)

Machine Learning:
* Add EuroBERT and Jina v5 ops to the graph validation allowlist [#3015](https://github.com/elastic/ml-cpp/pull/3015)
* Downgrade log severity for a batch of recoverable errors [#2889](https://github.com/elastic/ml-cpp/pull/2889)
* Harden `pytorch_inference` with TorchScript model graph validation [#3008](https://github.com/elastic/ml-cpp/pull/3008) (issue: [#2890](https://github.com/elastic/ml-cpp/issues/2890))
* Improve adherence to memory limits for the bucket gatherer [#2848](https://github.com/elastic/ml-cpp/pull/2848)
* Improve error handling for quantiles state documents [#2894](https://github.com/elastic/ml-cpp/pull/2894)
* Improve handling of invalid JSON state documents [#2895](https://github.com/elastic/ml-cpp/pull/2895)
* Improve messaging for OOM process termination [#2841](https://github.com/elastic/ml-cpp/pull/2841)
* Report the actual memory usage of the autodetect process [#2846](https://github.com/elastic/ml-cpp/pull/2846)
* Restrict file system access for PyTorch models [#2851](https://github.com/elastic/ml-cpp/pull/2851)
* Update the PyTorch library to version 2.7.1 [#2863](https://github.com/elastic/ml-cpp/pull/2863)

Security:
* Add security stats to the monitoring mapping [#155552](https://github.com/elastic/elasticsearch/pull/155552)
* Upgrade Apache HttpComponents 5.x to address CVEs [#153057](https://github.com/elastic/elasticsearch/pull/153057)
* Upgrade Apache HttpCore 5 to 5.4.3 to fix header DoS CVEs [#153467](https://github.com/elastic/elasticsearch/pull/153467)
* Upgrade Bouncy Castle to 1.85 [#155819](https://github.com/elastic/elasticsearch/pull/155819)
* Upgrade Jackson to 2.18.9 [#154569](https://github.com/elastic/elasticsearch/pull/154569)
* Upgrade Log4j to 2.26.1 [#154115](https://github.com/elastic/elasticsearch/pull/154115)

Vector Search:
* Cache little-endian float layout in the DiskBBQ scalar corrections loop [#154373](https://github.com/elastic/elasticsearch/pull/154373)


### Fixes [elasticsearch-9.4.5-fixes]

Analysis:
* Add a check against self-referencing filters [#154793](https://github.com/elastic/elasticsearch/pull/154793)
* Trip the request breaker on term and phrase suggesters based on backing array estimates [#154837](https://github.com/elastic/elasticsearch/pull/154837)

ES|QL:
* Allow garbage collection of closed search contexts in ES|QL [#155418](https://github.com/elastic/elasticsearch/pull/155418)
* Avoid an integer overflow loop in the `REPEAT` function [#154295](https://github.com/elastic/elasticsearch/pull/154295)
* Fix `FROM_BASE64` generating invalid non-UTF-8 strings. Previously it could create binary values that ES|QL does not support in other operations; only valid UTF-8 is supported, and invalid cases now return null with a warning. [#154955](https://github.com/elastic/elasticsearch/pull/154955)
* Fix `MV_SORT` incorrectly allowing geospatial types, which are not sortable [#154417](https://github.com/elastic/elasticsearch/pull/154417)
* Fix a cause of lost ES|QL warnings by preserving thread context [#154016](https://github.com/elastic/elasticsearch/pull/154016)
* Fix a concurrency issue in `InferenceOperator#pollNextRequest` for failed responses [#154972](https://github.com/elastic/elasticsearch/pull/154972) (issue: [#154866](https://github.com/elastic/elasticsearch/issues/154866))
* Fix an off-by-one error in `ZeroBucket.index()` due to rounding errors [#153675](https://github.com/elastic/elasticsearch/pull/153675) (issue: [#153270](https://github.com/elastic/elasticsearch/issues/153270))
* Fix incorrect inclusion of flattened subfields in multi-index queries [#154508](https://github.com/elastic/elasticsearch/pull/154508) (issues: [#154743](https://github.com/elastic/elasticsearch/issues/154743), [#154484](https://github.com/elastic/elasticsearch/issues/154484), [#154011](https://github.com/elastic/elasticsearch/issues/154011))
* Fix view and alias data deduplication in `ViewResolver` [#154694](https://github.com/elastic/elasticsearch/pull/154694)
* Guard `ROUND_TO` to fields from indices in the physical optimizer [#154317](https://github.com/elastic/elasticsearch/pull/154317) (issue: [#154315](https://github.com/elastic/elasticsearch/issues/154315))
* Prevent mixing time series and standard indices with time series views [#153366](https://github.com/elastic/elasticsearch/pull/153366) (issues: [#149619](https://github.com/elastic/elasticsearch/issues/149619), [#153030](https://github.com/elastic/elasticsearch/issues/153030), [#145445](https://github.com/elastic/elasticsearch/issues/145445))
* Retype `text` to `keyword` to fulfill the CASE `resolveType` contract [#154287](https://github.com/elastic/elasticsearch/pull/154287) (issue: [#154278](https://github.com/elastic/elasticsearch/issues/154278))

Inference:
* Delete default inference endpoints using the master node action only [#154735](https://github.com/elastic/elasticsearch/pull/154735) (issue: [#154710](https://github.com/elastic/elasticsearch/issues/154710))
* Deploy text embedding models before the validation call [#153886](https://github.com/elastic/elasticsearch/pull/153886) (issue: [#144871](https://github.com/elastic/elasticsearch/issues/144871))
* Fix SSE parser handling of empty lines and byte order marks [#154632](https://github.com/elastic/elasticsearch/pull/154632)
* Fix SSE parsing across network read boundaries [#154155](https://github.com/elastic/elasticsearch/pull/154155) (issue: [#153980](https://github.com/elastic/elasticsearch/issues/153980))
* Fix associating an inference endpoint with an ML node deployment [#153688](https://github.com/elastic/elasticsearch/pull/153688) (issue: [#144860](https://github.com/elastic/elasticsearch/issues/144860))

Infra/CLI:
* Upgrade JANSI to 2.4.3 to fix terminal detection on zlib-ng based systems (EL10) [#155853](https://github.com/elastic/elasticsearch/pull/155853) (issue: [#154510](https://github.com/elastic/elasticsearch/issues/154510))

Machine Learning:
* Fix double decrement of the pending inference request count [#154577](https://github.com/elastic/elasticsearch/pull/154577) (issue: [#154483](https://github.com/elastic/elasticsearch/issues/154483))
* Fix flaky `CIoManagerTest/testFileIoGood` test [#3017](https://github.com/elastic/ml-cpp/pull/3017)
* Fix flaky concurrent LFU cache count invariant under lock timeouts [#3090](https://github.com/elastic/ml-cpp/pull/3090)
* Mark the ML controller non-dumpable before accepting commands [#3081](https://github.com/elastic/ml-cpp/pull/3081)
* Reject TorchScript custom state hooks before load and forbid `inductor::_reinterpret_tensor` [#3078](https://github.com/elastic/ml-cpp/pull/3078)
* Reject non-native ABIs in the ML seccomp filter (`socketcall`/`getuid` collision) [#3080](https://github.com/elastic/ml-cpp/pull/3080)
* Use the model's `deployment_id` when waiting for model allocation [#153213](https://github.com/elastic/elasticsearch/pull/153213) (issue: [#146835](https://github.com/elastic/elasticsearch/issues/146835))
* Validate the inference ingest processor `target_field` [#154795](https://github.com/elastic/elasticsearch/pull/154795) (issue: [#88059](https://github.com/elastic/elasticsearch/issues/88059))

Mapping:
* Fix wildcard queries on keyword fields whose normalizer rewrites wildcard characters [#153582](https://github.com/elastic/elasticsearch/pull/153582) (issue: [#150699](https://github.com/elastic/elasticsearch/issues/150699))

Ranking:
* Add a hardcoded limit on nested retrievers [#154814](https://github.com/elastic/elasticsearch/pull/154814)
* Fix an error caused by empty reranker results [#155099](https://github.com/elastic/elasticsearch/pull/155099)

Search:
* Apply `max_regex_length` limit to intervals regexp and wildcard rules [#155231](https://github.com/elastic/elasticsearch/pull/155231)
* Bound numeric string length before parsing [#154689](https://github.com/elastic/elasticsearch/pull/154689)
* Clamp merge scheduler thread count when it exceeds max merge count [#155693](https://github.com/elastic/elasticsearch/pull/155693) (issues: [#96594](https://github.com/elastic/elasticsearch/issues/96594), [#155678](https://github.com/elastic/elasticsearch/issues/155678))
* Ensure cancelled `_field_caps` tasks are removed from the tasks API [#153831](https://github.com/elastic/elasticsearch/pull/153831) (issue: [#137475](https://github.com/elastic/elasticsearch/issues/137475))
* Limit dot-separated identifiers per version part [#154572](https://github.com/elastic/elasticsearch/pull/154572)
* Parse scroll ID from a bounded byte array [#154542](https://github.com/elastic/elasticsearch/pull/154542)
* Prevent out-of-memory errors caused by scripted fields [#152718](https://github.com/elastic/elasticsearch/pull/152718) (issue: [#120459](https://github.com/elastic/elasticsearch/issues/120459))
* Reserve regexp automaton memory on the circuit breaker before building it [#155076](https://github.com/elastic/elasticsearch/pull/155076)
* Use `readArraySize` in `readImmutableMap` and `readImmutableOpenMap` [#154525](https://github.com/elastic/elasticsearch/pull/154525)

Transform:
* Retry transient failures during restarts [#153298](https://github.com/elastic/elasticsearch/pull/153298)

Vector Search:
* Fix `EUCLIDEAN` score clamping order in the BBQ vector scorer [#155630](https://github.com/elastic/elasticsearch/pull/155630) (issue: [#155568](https://github.com/elastic/elasticsearch/issues/155568))



## 9.5.1 [elasticsearch-9.5.1-release-notes]

### Features and enhancements [elasticsearch-9.5.1-features-enhancements]

FIPS:
* Update Bouncy Castle FIPS TLS libraries [#155937](https://github.com/elastic/elasticsearch/pull/155937)

Infra/Core:
* Upgrade lz4-java to 1.11.1 [#155598](https://github.com/elastic/elasticsearch/pull/155598)

Machine Learning:
* Add EuroBERT and Jina v5 ops to the graph validation allowlist [#3015](https://github.com/elastic/ml-cpp/pull/3015)
* Downgrade log severity for a batch of recoverable errors [#2889](https://github.com/elastic/ml-cpp/pull/2889)
* Harden `pytorch_inference` with TorchScript model graph validation [#3008](https://github.com/elastic/ml-cpp/pull/3008) (issue: [#2890](https://github.com/elastic/ml-cpp/issues/2890))
* Improve adherence to memory limits for the bucket gatherer [#2848](https://github.com/elastic/ml-cpp/pull/2848)
* Improve error handling for quantiles state documents [#2894](https://github.com/elastic/ml-cpp/pull/2894)
* Improve handling of invalid JSON state documents [#2895](https://github.com/elastic/ml-cpp/pull/2895)
* Improve messaging for OOM process termination [#2841](https://github.com/elastic/ml-cpp/pull/2841)
* Report the actual memory usage of the autodetect process [#2846](https://github.com/elastic/ml-cpp/pull/2846)
* Update the PyTorch library to version 2.7.1 [#2863](https://github.com/elastic/ml-cpp/pull/2863)

Security:
* Upgrade Apache HttpComponents 5.x to address CVEs [#153057](https://github.com/elastic/elasticsearch/pull/153057)
* Upgrade Apache HttpCore 5 to 5.4.3 to fix header DoS CVEs [#153467](https://github.com/elastic/elasticsearch/pull/153467)
* Upgrade Bouncy Castle to 1.85 [#155819](https://github.com/elastic/elasticsearch/pull/155819)

Vector Search:
* Cache little-endian float layout in the DiskBBQ scalar corrections loop [#154373](https://github.com/elastic/elasticsearch/pull/154373)


### Fixes [elasticsearch-9.5.1-fixes]

Analysis:
* Trip the request breaker on term and phrase suggesters based on backing array estimates [#154837](https://github.com/elastic/elasticsearch/pull/154837)

Codec:
* Fix false positives in boolean queries with `must_not` clauses on non-indexed fields [#155936](https://github.com/elastic/elasticsearch/pull/155936) (issue: [#155653](https://github.com/elastic/elasticsearch/issues/155653))

ES|QL:
* Allow garbage collection of closed search contexts in ES|QL [#155418](https://github.com/elastic/elasticsearch/pull/155418)
* Apply `PropagateEmptyRelation` to `AbstractSubqueryJoin` [#154768](https://github.com/elastic/elasticsearch/pull/154768) (issue: [#154755](https://github.com/elastic/elasticsearch/issues/154755))
* Fix `BUCKET` with very large bucket counts [#153392](https://github.com/elastic/elasticsearch/pull/153392) (issue: [#153389](https://github.com/elastic/elasticsearch/issues/153389))
* Fix `FROM_BASE64` generating invalid non-UTF-8 strings. Previously it could create binary values that ES|QL does not support in other operations; only valid UTF-8 is supported, and invalid cases now return null with a warning. [#154955](https://github.com/elastic/elasticsearch/pull/154955)
* Fix `MV_SORT` incorrectly allowing geospatial types, which are not sortable [#154417](https://github.com/elastic/elasticsearch/pull/154417)
* Fix exponential histogram merging with zero bucket overlap [#155459](https://github.com/elastic/elasticsearch/pull/155459) (issue: [#153665](https://github.com/elastic/elasticsearch/issues/153665))

ILM:
* Support dynamically enabling history indexes in `ILMHistoryTemplateRegistry` [#155602](https://github.com/elastic/elasticsearch/pull/155602) (issue: [#141807](https://github.com/elastic/elasticsearch/issues/141807))

Infra/CLI:
* Upgrade JANSI to 2.4.3 to fix terminal detection on zlib-ng based systems (EL10) [#155853](https://github.com/elastic/elasticsearch/pull/155853) (issue: [#154510](https://github.com/elastic/elasticsearch/issues/154510))

Machine Learning:
* Fix flaky `CIoManagerTest/testFileIoGood` test [#3017](https://github.com/elastic/ml-cpp/pull/3017)
* Fix flaky concurrent LFU cache count invariant under lock timeouts [#3090](https://github.com/elastic/ml-cpp/pull/3090)
* Mark the ML controller non-dumpable before accepting commands [#3081](https://github.com/elastic/ml-cpp/pull/3081)
* Reject TorchScript custom state hooks before load and forbid `inductor::_reinterpret_tensor` [#3078](https://github.com/elastic/ml-cpp/pull/3078)
* Reject non-native ABIs in the ML seccomp filter (`socketcall`/`getuid` collision) [#3080](https://github.com/elastic/ml-cpp/pull/3080)

PromQL:
* Support `date_nanos` timestamp indices [#153996](https://github.com/elastic/elasticsearch/pull/153996) (issue: [#146923](https://github.com/elastic/elasticsearch/issues/146923))

Search:
* Clamp merge scheduler thread count when it exceeds max merge count [#155693](https://github.com/elastic/elasticsearch/pull/155693) (issues: [#96594](https://github.com/elastic/elasticsearch/issues/96594), [#155678](https://github.com/elastic/elasticsearch/issues/155678))
* Limit dot-separated identifiers per version part [#154572](https://github.com/elastic/elasticsearch/pull/154572)
* Parse scroll ID from a bounded byte array [#154542](https://github.com/elastic/elasticsearch/pull/154542)
* Use `readArraySize` in `readImmutableMap` and `readImmutableOpenMap` [#154525](https://github.com/elastic/elasticsearch/pull/154525)

Vector Search:
* Fix `EUCLIDEAN` score clamping order in the BBQ vector scorer [#155630](https://github.com/elastic/elasticsearch/pull/155630) (issue: [#155568](https://github.com/elastic/elasticsearch/issues/155568))



## 9.5.0 [elasticsearch-9.5.0-release-notes]

### Highlights [elasticsearch-9.5.0-highlights]

::::{dropdown} Verify overwrite protection in repository analysis
The safety of the snapshot algorithm relies on the repository preventing
certain objects from being overwritten. From version 9.5.0 onwards,
Elasticsearch will verify that the repository implements overwrite
protection correctly during repository analysis.
::::

::::{dropdown} Batched execution in the query phase
Searches that target multiple shards on the same data node now batch shards into a single round-trip per data node, with partial reductions performed on the data nodes.
This reduces transport layer overhead and spreads the load of reductions across multiple nodes.
The enhancement is controlled by a setting `search.batched_query_phase`, which is enabled by default in 9.5.0.

Read more about these changes in the [{{es-labs}} blog](https://www.elastic.co/search-labs/blog/elasticsearch-batched-query-phase).
::::

::::{dropdown} Improved reindex resilience and new reindex management APIs
We're making multiple changes to the resilience and ease-of-use of the
reindex API. Firstly, asynchronous reindex operations will now survive
the graceful shutdown of the node where they are running. This makes
long-running operations much more reliable, especially in a managed
cluster. Secondly, reindex operations will now normally use the
point-in-time API instead of the scroll API for paginated search. This
is the preferred approach for deep pagination, and allows reindex to
benefit from recent improvements to PIT resilience (where available).
Finally, we are adding dedicated new APIs to monitor and manage
reindex operations, providing a better user-experience than the older
tasks APIs.

Read more about these changes in the [{{es-labs}} blog](https://www.elastic.co/search-labs/blog/elasticsearch-reindex-node-relocation-pit-serverless).
::::

::::{dropdown} Data stream lifecycle can move data to the frozen tier
Data stream lifecycle (DLM) now supports the frozen tier. Set a `frozen_after`
value in a data stream's lifecycle, and DLM moves aging backing indices to the
frozen tier as partially-mounted searchable snapshots once they pass that age,
reducing storage cost while keeping the data fully searchable. `frozen_after`
sits alongside `data_retention` and `downsampling` in the lifecycle
configuration, with no ILM policy required. DLM writes frozen data to a new
cluster-level default snapshot repository. This capability requires an
Enterprise license and is not available in Elastic Cloud Serverless.

Read more about these changes in the [{{es-labs}} blog](https://www.elastic.co/search-labs/blog/data-stream-lifecycle-frozen-tier).
::::

::::{dropdown} Support for `flattened` fields in ES|QL
ES|QL now supports the `flattened` field type. Fields mapped as `flattened` were previously
unsupported and could not be referenced in queries. They can now be loaded and, together with
the new `FIELD_EXTRACT` ES|QL function, queried by sub-field.

`FIELD_EXTRACT(<flattened field>, "<sub-field>")` extracts the value of a single sub-field from a
`flattened` object and returns it as a `keyword`. The second argument is the literal name of the
sub-field exactly as it is stored, for example `FIELD_EXTRACT(attributes, "host.name")`. The dot is
part of the key, so the same dotted form addresses both originally-flat and originally-nested
sub-fields. When a sub-field holds multiple values, the result is a multi-valued `keyword`.

Both the `flattened` type support and the `FIELD_EXTRACT` function are in Technical Preview.

Read more about these changes in the [{{es-labs}} blog](https://www.elastic.co/search-labs/blog/schema-on-read-esql-json-keys).
::::

::::{dropdown} `date_range` field type available as tech preview
The `date_range` field type is now available in ES|QL as a technical
preview. This unlocks the range-specific functions `TO_DATE_RANGE`,
`TO_RANGE`, `RANGE_MIN`, `RANGE_MAX`, `RANGE_CONTAINS`,
`RANGE_INTERSECTS`, and `RANGE_WITHIN`, as well as support for
`date_range` fields in generic functions such as `COUNT`, `PRESENT`,
`ABSENT`, and the `MV_*` family.
::::

::::{dropdown} Add native support for metric temporality
TSDB now supports metric temporality natively: Counters and histograms can be ingested through the OTLP endpoint
with both cumulative and delta temporality. The temporality will be stored as an additional metric dimension
and ES|QL `TS` queries will interpret the data automatically, taking the temporality into account. There is no new
query syntax for this functionality. Existing queries will continue to work as expected. The temporality is also respected
and preserved during downsampling. Metrics ingested using other means can use the new `index.time_series.temporality_field`
index setting to define the dimension field storing the temporality.

Read more about these changes in the {{es-labs}} [Skip the stateful OTel Collector](https://www.elastic.co/search-labs/blog/otel-metrics-cumulative-delta-elasticsearch) and [Native OTLP metrics ingestion on Elastic Cloud Hosted](https://www.elastic.co/observability-labs/blog/opentelemetry-histograms-elastic-cloud-hosted) blogs.
::::

::::{dropdown} PromQL: Add basic support for native (exponential) histograms
You can now query exponential_histogram fields with PromQL syntax for native histograms.
The supported functions are `increase()`, `sum()`, `histogram_quantile()`, `histogram_avg()`, `histogram_count()` and `histogram_sum()`.

Read more about these changes in the [{{es-labs}} blog](https://www.elastic.co/search-labs/blog/promql-elasticsearch-compute-engine).
::::

::::{dropdown} ES|QL Data Federation
[**ES|QL Data Federation** (experimental)](elasticsearch://reference/query-languages/esql/esql-data-federation.md) is now available. This feature enables you to create and manage external
data sources (Amazon S3 initially) and query datasets using {{esql}}.

This is an experimental feature and is not enabled by default. To try it out, set
`esql.federation.enabled: true` in your Elasticsearch configuration and
`xpack.dataFederation.enabled: true` in your Kibana configuration.
::::

::::{dropdown} Columnar index mode (Tech Preview)
Two new index modes, `columnar` and `logsdb_columnar`, are now available as
a Tech Preview. With columnar mode enabled, Elasticsearch becomes a fully
columnar store for search and analytics, offering a significantly smaller
storage footprint and the building blocks for faster analytical queries in
future releases.

Fields are stored **once, as doc values only** — no inverted index or BKD
tree is created by default, which eliminates redundant index structures
and significantly reduces the storage footprint. Doc values skippers
(compact skip lists with min/max metadata) are enabled by default for number based fields,
allowing large blocks of documents to be skipped without scanning individual values.
Doc value skippers will be enabled for all applicable fields at a later point.
Text fields remain to be indexed by default, but are no longer mapped by default.

Mappings are always flat: object and passthrough fields are auto-flattened
to leaf fields at mapping time. The original document source is not stored;
the columnar source is generated on the fly from doc values at query time.
A pre-built columnar representation can be stored on disk using the new
`columnar_stored` source mode (optional for Enterprise licenses).

New multi-value semantics: the original ordering of multiple values per field
per document (e.g., in arrays) is preserved by default. Optionally, fields in
mappings can be configured to only allow one value per document.

**Single-value enforcement** (`doc_values.multi_value: false`): reject
documents that provide more than one value for a field, enabling tighter
columnar encoding and stronger schema guarantees.

**Required-value enforcement** (`doc_values.nullability: false`): reject
documents that omit a field or supply an explicit `null`.

There are two columnar index modes:
* `logsdb_columnar` adds logging-oriented defaults on top of the columnar
foundation: a default `@timestamp` mapping, and index sorting on `host.name`
and `@timestamp` when those fields are present.
* `columnar` provides the same column-oriented storage without use-case-specific
defaults, suitable for general-purpose indices and data streams.

Improved columnar storage: An optimized doc values format is used by default,
further reducing storage footprint, especially when combined with index sorting.

Read more about these changes in {{es-labs}} blogs: [Why {{es}} is becoming a columnar database](https://www.elastic.co/search-labs/blog/elasticsearch-columnar-storage), [How {{es}} columnar storage drops the inverted index](https://www.elastic.co/search-labs/blog/columnar-storage-elasticsearch-index-modes), and [What columnar mode brings to {{es}}](https://www.elastic.co/search-labs/blog/elasticsearch-doc-values-columnar-database).
::::

::::{dropdown} Create backing indices for backfilling past timestamps in TSDB (opt-in)
Bulk requests that create documents in a time series data stream no longer fail
outright when a document's `@timestamp` falls outside the boundaries of all
existing backing indices. If the timestamp is still within the data stream's
eligible write window and the new `data_stream.past_tsdb_index_creation_enabled`
cluster setting is enabled (defaults to `false`), Elasticsearch now creates the
necessary backing indices needed to cover it before indexing, instead of rejecting
the write. Timestamps outside the eligible window, or in the future, are still
rejected.

Read more about these changes in the [{{es-labs}} blog](https://www.elastic.co/search-labs/blog/time-series-data-backfill).
::::

::::{dropdown} ES95 is the default TSDB doc values codec
ES95 is now the default doc values codec for new time series indices. On host
metrics data it reduces total doc values storage by about 30% versus ES819,
driven by `@timestamp` (up to 90% smaller) and floating-point gauges and counters
via adaptive floating-point encoding, at no indexing or query cost. Existing
indices keep their codec; opt out with `index.time_series.es95_codec.enabled: false`.

Read more about these changes in the [{{es-labs}} blog](https://www.elastic.co/search-labs/blog/time-series-database-compression-elasticsearch).
::::

::::{dropdown} Release support for match with non-mapped expressions
The `match` function and `:` operator can now work with expressions that
no longer need to represent a mapped field in an Elasticsearch index.

The `match` function no longer needs to be pushed down as a Lucene query
to the shard. When matching on an expression that does not represent an
Elasticsearch mapped field, but has the `text` data type, we evaluate
the `match` function on-the-fly by analyzing the value of the expression
for each row and checking whether any of the analyzed tokens match the
analyzed tokens of the given query string.

Read more about these changes in the [{{es-labs}} blog](https://www.elastic.co/search-labs/blog/full-text-search-unindexed-data).
::::

### Features and enhancements [elasticsearch-9.5.0-features-enhancements]

Allocation:
* Early publish `DesiredBalance` when newly created replicas are assigned [#149645](https://github.com/elastic/elasticsearch/pull/149645)
* Expose `DesiredBalanceStats` as metrics [#146928](https://github.com/elastic/elasticsearch/pull/146928)

Analysis:
* Allow appending synonyms to existing rules via append=true (default false) [#146870](https://github.com/elastic/elasticsearch/pull/146870) (issue: [#146864](https://github.com/elastic/elasticsearch/issues/146864))
* Allow multiple synonym sets per filter using the synonyms API [#147157](https://github.com/elastic/elasticsearch/pull/147157) (issue: [#144941](https://github.com/elastic/elasticsearch/issues/144941))

Audit:
* Allow audit logging to be turned on/off without server restart [#147333](https://github.com/elastic/elasticsearch/pull/147333)

Authentication:
* Change federated feature flag to cluster config [#153098](https://github.com/elastic/elasticsearch/pull/153098)
* Introduce feature flag for keyless auth [#152684](https://github.com/elastic/elasticsearch/pull/152684)
* Provide default `jwt_audience` [#152362](https://github.com/elastic/elasticsearch/pull/152362)

Authorization:
* [Evaluations] Register .evaluation-* as hidden indices with viewer/editor access [#148880](https://github.com/elastic/elasticsearch/pull/148880)

CCS:
* Support `-remote:index`-style exclusion syntax [#148497](https://github.com/elastic/elasticsearch/pull/148497)

CRUD:
* Expand index pressure on update expansion [#147151](https://github.com/elastic/elasticsearch/pull/147151)
* Minimize the amount of memory used by `CommitReferencesInfo` [#147976](https://github.com/elastic/elasticsearch/pull/147976)

Codec:
* Update to lucene 10.5 [#151959](https://github.com/elastic/elasticsearch/pull/151959)
* Use IOContext to detect random access for bloom filters [#147224](https://github.com/elastic/elasticsearch/pull/147224)
* Write skipindex to a separate file in TSDB Codec [#147238](https://github.com/elastic/elasticsearch/pull/147238)

Data streams:
* Adding dynamic template for `*.lifecycle.last_activity` fields [#149505](https://github.com/elastic/elasticsearch/pull/149505)
* Allow deleting a backing index via modify data streams API [#151137](https://github.com/elastic/elasticsearch/pull/151137)
* Data stream lifecycle (DLM) can move data to the frozen tier [#150457](https://github.com/elastic/elasticsearch/pull/150457)
* Throttle concurrent downsampling operations in data stream lifecycle. A new dynamic cluster setting, `data_streams.lifecycle.downsampling.max_indices_in_progress` (default 10), caps the number of backing indices per data stream that data stream lifecycle will submit to downsampling in a single run. Indices that are deferred are recorded in the error store with a warning and will be retried in a subsequent run.
 [#150802](https://github.com/elastic/elasticsearch/pull/150802) (issue: [#150624](https://github.com/elastic/elasticsearch/issues/150624))
* Updating `ecs@mappings` to include new flattened `gen_ai` fields [#148674](https://github.com/elastic/elasticsearch/pull/148674)
* [otel-data] Add HTTP body size, severity aliases [#152622](https://github.com/elastic/elasticsearch/pull/152622)

Distributed:
* Improve allocation explain API for `canRemain` [#152121](https://github.com/elastic/elasticsearch/pull/152121) (issue: [#131603](https://github.com/elastic/elasticsearch/issues/131603))
* Make INDICES_RECOVERY_MAX_CONCURRENT_OUTGOING_RECOVERIES setting dynamic [#151138](https://github.com/elastic/elasticsearch/pull/151138)
* Support outbound peer recovery throttling [#149319](https://github.com/elastic/elasticsearch/pull/149319)

Downsampling:
* Assign downsampling to least loaded candidate node [#148220](https://github.com/elastic/elasticsearch/pull/148220)

ES|QL:
* Add Arrow output support for `date_nanos` and `date_range` data types [#150479](https://github.com/elastic/elasticsearch/pull/150479) (issue: [#146350](https://github.com/elastic/elasticsearch/issues/146350))
* Add ENRICH to bytes counting [#150677](https://github.com/elastic/elasticsearch/pull/150677)
* Add IP_LOCATION command [#149421](https://github.com/elastic/elasticsearch/pull/149421) (issues: [#150231](https://github.com/elastic/elasticsearch/issues/150231), [#132489](https://github.com/elastic/elasticsearch/issues/132489))
* Add `range_intersects` and `range_contains` functions [#148713](https://github.com/elastic/elasticsearch/pull/148713)
* Add a BY subclause to CHANGE_POINT command [#148473](https://github.com/elastic/elasticsearch/pull/148473)
* Add analyzer option in ES|QL `TOP_SNIPPETS` function [#147369](https://github.com/elastic/elasticsearch/pull/147369)
* Add order option to TOP_SNIPPETS [#145946](https://github.com/elastic/elasticsearch/pull/145946)
* Add release hook to Vector and Block [#150017](https://github.com/elastic/elasticsearch/pull/150017)
* Avoid tracking group ids for intermediate input [#141466](https://github.com/elastic/elasticsearch/pull/141466)
* Bulk-grow TopN UTF-8 string encoding [#149022](https://github.com/elastic/elasticsearch/pull/149022)
* Cache `FilterOperator/EvalOperator` `toString` [#148354](https://github.com/elastic/elasticsearch/pull/148354)
* Chunk time-series aggregation output [#151670](https://github.com/elastic/elasticsearch/pull/151670) (issue: [#147286](https://github.com/elastic/elasticsearch/issues/147286))
* Constant-RHS fast path for `MOD` and `DIV` evaluators [#148678](https://github.com/elastic/elasticsearch/pull/148678)
* Count read bytes for Lucene operators [#150036](https://github.com/elastic/elasticsearch/pull/150036)
* De-snapshot column metadata for BUCKET [#152998](https://github.com/elastic/elasticsearch/pull/152998) (issue: [#148508](https://github.com/elastic/elasticsearch/issues/148508))
* ESQL planning and streaming changes for bulk keyword lookup [#148937](https://github.com/elastic/elasticsearch/pull/148937)
* ESQL: Push down unrelated filters past MV_EXPAND [#144979](https://github.com/elastic/elasticsearch/pull/144979) (issue: [#144636](https://github.com/elastic/elasticsearch/issues/144636))
* ES|QL - Add timeout to inference operations COMPLETION, RERANK and TEXT_EMBEDDING [#146666](https://github.com/elastic/elasticsearch/pull/146666) (issue: [#146528](https://github.com/elastic/elasticsearch/issues/146528))
* ES|QL [JSON_EXTRACT function](/reference/query-languages/esql/functions-operators/string-functions/json_extract.md) is GA [#152957](https://github.com/elastic/elasticsearch/pull/152957)
* ES|QL query approximation support for FORK [#148412](https://github.com/elastic/elasticsearch/pull/148412)
* ES|QL: unify `SET` and request-body parameters into one settings framework [#149206](https://github.com/elastic/elasticsearch/pull/149206) (issue: [#143239](https://github.com/elastic/elasticsearch/issues/143239))
* Enable ES|QL EMBEDDING function for calculating dense vector embeddings on multimodal input [#146801](https://github.com/elastic/elasticsearch/pull/146801)
* Extend FIRST and EARLIEST aggregations to support additional types including spatial types, version and unsigned_long [#149307](https://github.com/elastic/elasticsearch/pull/149307) (issue: [#141596](https://github.com/elastic/elasticsearch/issues/141596))
* Extend FIRST and EARLIEST to support dense_vector, `exponential_histogram` and tdigest [#149716](https://github.com/elastic/elasticsearch/pull/149716)
* Extend LAST and LATEST to support the same field types as FIRST and EARLIEST [#152154](https://github.com/elastic/elasticsearch/pull/152154) (issue: [#149478](https://github.com/elastic/elasticsearch/issues/149478))
* Fast paths for prefix/suffix/contains `LIKE` patterns (SIMD substring search for contains) [#148680](https://github.com/elastic/elasticsearch/pull/148680)
* Gate `field_extract` pushdown, use RECHECK [#154135](https://github.com/elastic/elasticsearch/pull/154135)
* Highlighting in `TOP_SNIPPETS` [#144742](https://github.com/elastic/elasticsearch/pull/144742)
* Implement DEDUP command [#147574](https://github.com/elastic/elasticsearch/pull/147574) (issue: [#133322](https://github.com/elastic/elasticsearch/issues/133322))
* Implement bucket metadata [#146077](https://github.com/elastic/elasticsearch/pull/146077) (issue: [#138146](https://github.com/elastic/elasticsearch/issues/138146))
* Improve `LongLongSwissHash` for high cardinality [#147078](https://github.com/elastic/elasticsearch/pull/147078)
* Make FUSE command GA [#151885](https://github.com/elastic/elasticsearch/pull/151885) (issue: [#123389](https://github.com/elastic/elasticsearch/issues/123389))
* Make `date_range` tech preview [#151949](https://github.com/elastic/elasticsearch/pull/151949)
* Make the worker queue dynamic [#151103](https://github.com/elastic/elasticsearch/pull/151103)
* Make views REST API available in serverless [#151431](https://github.com/elastic/elasticsearch/pull/151431)
* Optimize `field_extract` on flattened fields [#148879](https://github.com/elastic/elasticsearch/pull/148879)
* Optimize `field_extract` on flattened fields [#148891](https://github.com/elastic/elasticsearch/pull/148891)
* Ordinal fast path for `BytesRefTopNBlockHash` [#148333](https://github.com/elastic/elasticsearch/pull/148333)
* Parallel TopN Operator [#150148](https://github.com/elastic/elasticsearch/pull/150148)
* Prune constant sort keys from TopN [#147769](https://github.com/elastic/elasticsearch/pull/147769) (issue: [#143518](https://github.com/elastic/elasticsearch/issues/143518))
* Prune non-top-N groups during aggregation [#148256](https://github.com/elastic/elasticsearch/pull/148256)
* Prune redundant stats groupings [#150030](https://github.com/elastic/elasticsearch/pull/150030)
* REPLACE fast-path review fixes [#149167](https://github.com/elastic/elasticsearch/pull/149167)
* Release `to_text` conversion function [#152523](https://github.com/elastic/elasticsearch/pull/152523)
* Release flattened type and `field_extract` [#151841](https://github.com/elastic/elasticsearch/pull/151841)
* Release support for match with non-mapped expressions [#152941](https://github.com/elastic/elasticsearch/pull/152941)
* Rewrite SUM(X+c) to SUM(X) + c*COUNT(X) [#145510](https://github.com/elastic/elasticsearch/pull/145510) (issue: [#140470](https://github.com/elastic/elasticsearch/issues/140470))
* Route `(LONG, BYTES_REF)` STATS through an adaptive composite BlockHash [#152010](https://github.com/elastic/elasticsearch/pull/152010)
* SIMD contains for *literal* LIKE patterns [#149026](https://github.com/elastic/elasticsearch/pull/149026)
* Share numeric TopN thresholds [#149926](https://github.com/elastic/elasticsearch/pull/149926)
* Speed up REPLACE on constant regex [#149033](https://github.com/elastic/elasticsearch/pull/149033)
* Support ST_UNION, ST_INTERSECTION, ST_DIFFERENCE, ST_SYMDIFFERENCE [#149092](https://github.com/elastic/elasticsearch/pull/149092)
* Support full-text search functions for unmapped fields with `LOAD` and return `null` for partially unmapped fields that cannot be implicitly converted [#152200](https://github.com/elastic/elasticsearch/pull/152200) (issue: [#144121](https://github.com/elastic/elasticsearch/issues/144121))
* Support keyword/text in TOP(field,...,outputField) [#151767](https://github.com/elastic/elasticsearch/pull/151767) (issue: [#151751](https://github.com/elastic/elasticsearch/issues/151751))
* Unmapped fields/full text null warning [#152973](https://github.com/elastic/elasticsearch/pull/152973) (issue: [#151403](https://github.com/elastic/elasticsearch/issues/151403))
* Unmapped_fields="load" for views, subqueries and fork [#151750](https://github.com/elastic/elasticsearch/pull/151750) (issue: [#142033](https://github.com/elastic/elasticsearch/issues/142033))
* Unmatched DROP wildcard no-op if unmapped [#153090](https://github.com/elastic/elasticsearch/pull/153090) (issue: [#143226](https://github.com/elastic/elasticsearch/issues/143226))
* Use atomic reference counting for blocks and vectors [#153410](https://github.com/elastic/elasticsearch/pull/153410) (issues: [#153394](https://github.com/elastic/elasticsearch/issues/153394), [#153411](https://github.com/elastic/elasticsearch/issues/153411), [#154241](https://github.com/elastic/elasticsearch/issues/154241), [#153752](https://github.com/elastic/elasticsearch/issues/153752))
* `FieldExtract` double-sided and single-sided range query pushdown [#149710](https://github.com/elastic/elasticsearch/pull/149710)
* `RoundTo` Block Loader Optimization [#144234](https://github.com/elastic/elasticsearch/pull/144234)

Engine:
* Avoid storing in `BlobTranslogFile` `totalOps` for active shards when it is equal to zero [#148992](https://github.com/elastic/elasticsearch/pull/148992)
* Log BCC upload progress and BCC queueing time [#149484](https://github.com/elastic/elasticsearch/pull/149484)
* Merging is now more aggressive by default, especially for segments under 16MB. [#133946](https://github.com/elastic/elasticsearch/pull/133946) (issues: [#120624](https://github.com/elastic/elasticsearch/issues/120624), [#129764](https://github.com/elastic/elasticsearch/issues/129764), [#130328](https://github.com/elastic/elasticsearch/issues/130328))
* Reduce the amount of memory used by `TranslogReplicator#BlobTranslogFile` [#148881](https://github.com/elastic/elasticsearch/pull/148881)
* Wire internal refresh listeners on `SearchEngine` [#149889](https://github.com/elastic/elasticsearch/pull/149889)

Geo:
* Support `BufferParameters` in ST_BUFFER [#147615](https://github.com/elastic/elasticsearch/pull/147615)

ILM:
* ILM & DLM create snapshots with `partial: true` to prevent blocking cluster recovery actions [#153774](https://github.com/elastic/elasticsearch/pull/153774) (issue: [#153643](https://github.com/elastic/elasticsearch/issues/153643))

Indices APIs:
* Rollover ignoring active shards can ignore reroute [#149859](https://github.com/elastic/elasticsearch/pull/149859) (issue: [#149730](https://github.com/elastic/elasticsearch/issues/149730))

Inference:
* Add `chat_completion` task type to the Anthropic inference service [#148539](https://github.com/elastic/elasticsearch/pull/148539) (issue: [#147188](https://github.com/elastic/elasticsearch/issues/147188))
* Add support for audio, video and pdf inputs for embedding task [#147329](https://github.com/elastic/elasticsearch/pull/147329) (issue: [#146432](https://github.com/elastic/elasticsearch/issues/146432))
* Add timeout support to the update inference endpoint API [#152179](https://github.com/elastic/elasticsearch/pull/152179) (issue: [#140501](https://github.com/elastic/elasticsearch/issues/140501))
* Change EIS rerank request format to use objects for query and documents [#150172](https://github.com/elastic/elasticsearch/pull/150172)
* Determine inference timeout based on task type [#146089](https://github.com/elastic/elasticsearch/pull/146089)
* Enable EMBEDDING task for `OpenAiService` [#145833](https://github.com/elastic/elasticsearch/pull/145833)
* Enable multiple items per content object for Elastic service [#148340](https://github.com/elastic/elasticsearch/pull/148340)
* Support jina-embeddings-v5-omni input format for Jina integration [#148551](https://github.com/elastic/elasticsearch/pull/148551)
* Support multimodal (image) rerank for the Elastic Inference Service [#152012](https://github.com/elastic/elasticsearch/pull/152012)
* Support the Google Vertex AI global endpoint for inference endpoints [#151054](https://github.com/elastic/elasticsearch/pull/151054) (issue: [#150990](https://github.com/elastic/elasticsearch/issues/150990))
* Update the rerank endpoint for the Elastic inference service [#152869](https://github.com/elastic/elasticsearch/pull/152869)
* [Inference API] Add product use case and origin to telemetry [#148140](https://github.com/elastic/elasticsearch/pull/148140)
* [Inference API] Add reasoning fields to Elastic Service `TaskSettings` [#152230](https://github.com/elastic/elasticsearch/pull/152230)
* [Inference API] Add stack version and production environment to APM attributes [#147633](https://github.com/elastic/elasticsearch/pull/147633)
* [Inference API] Adding OpenAI OAuth2 implementation [#150132](https://github.com/elastic/elasticsearch/pull/150132)
* [Inference API] Adding deployment type to Inference API telemetry [#149098](https://github.com/elastic/elasticsearch/pull/149098)
* [Inference API] Apply Retry-After header if present in EIS responses [#147985](https://github.com/elastic/elasticsearch/pull/147985)
* [Inference API] Region policy for inference requests [#153093](https://github.com/elastic/elasticsearch/pull/153093)

Infra/Core:
* Ability to configure a number of replicas for system indices [#149892](https://github.com/elastic/elasticsearch/pull/149892) (issue: [#99720](https://github.com/elastic/elasticsearch/issues/99720))
* Wire OTel SDK self-monitoring metrics into the span exporter [#150026](https://github.com/elastic/elasticsearch/pull/150026)

Infra/Logging:
* Introduce params support for query logging (ESQL & SQL) [#150266](https://github.com/elastic/elasticsearch/pull/150266)

Infra/Metrics:
* APM OTel SDK: flush metrics and traces under a single shared timeout [#149220](https://github.com/elastic/elasticsearch/pull/149220) (issue: [#149072](https://github.com/elastic/elasticsearch/issues/149072))
* Add missing OTel resource information [#150354](https://github.com/elastic/elasticsearch/pull/150354)
* Add stack trace suppression for OTel traces [#150626](https://github.com/elastic/elasticsearch/pull/150626)
* Buffer metrics if APM server returns an error [#146401](https://github.com/elastic/elasticsearch/pull/146401)
* ES-14041: Add regression test suite for trace/span export [#146095](https://github.com/elastic/elasticsearch/pull/146095)
* ES-14041: Lock APM-agent trace contract in regression test [#147729](https://github.com/elastic/elasticsearch/pull/147729)
* ES-14041: Port trace/span export from APM agent to OTel SDK [#146096](https://github.com/elastic/elasticsearch/pull/146096)
* Flush OTel SDK metrics at shutdown [#145839](https://github.com/elastic/elasticsearch/pull/145839)
* Flush OTel traces at shutdown [#145939](https://github.com/elastic/elasticsearch/pull/145939)
* Set OTel span status ERROR for HTTP 5xx responses [#151593](https://github.com/elastic/elasticsearch/pull/151593)
* Setting for trace sampling and batch processor [#150876](https://github.com/elastic/elasticsearch/pull/150876)

Infra/Plugins:
* Add `config.name` mapping to fleet-agents index [#148703](https://github.com/elastic/elasticsearch/pull/148703)
* Add `effective_config_hash` keyword mapping to fleet-agents index [#146975](https://github.com/elastic/elasticsearch/pull/146975)
* [Fleet] Add `policy_base_id` field to fleet-agents and fleet-policies index templates [#154521](https://github.com/elastic/elasticsearch/pull/154521)

Infra/REST API:
* Support form encoded REST bodies for authenticated requests [#149005](https://github.com/elastic/elasticsearch/pull/149005)

Infra/Scripting:
* Add Painless allocation counter mechanics [#151085](https://github.com/elastic/elasticsearch/pull/151085)
* Add Painless allocation-limit setting scaffolding [#151017](https://github.com/elastic/elasticsearch/pull/151017)
* Add Painless cancellation checks to fetch, agg-reduce, and bulk-write script contexts [#149754](https://github.com/elastic/elasticsearch/pull/149754)
* Emit Painless array runtime-size allocation pre-checks [#151687](https://github.com/elastic/elasticsearch/pull/151687)
* Emit Painless compile-time allocation pre-checks [#151339](https://github.com/elastic/elasticsearch/pull/151339)
* Emit Painless static-type string concat allocation pre-checks [#152326](https://github.com/elastic/elasticsearch/pull/152326)
* Painless: `cancellation_aware` augmentation infrastructure [#150092](https://github.com/elastic/elasticsearch/pull/150092)
* Painless: `script_aware` Iterable/Collection/Map augmentations [#151016](https://github.com/elastic/elasticsearch/pull/151016)
* Painless: `script_aware` Stream.collect(Collector) and primitive `forEachRemaining` [#151337](https://github.com/elastic/elasticsearch/pull/151337)
* Painless: `script_aware` String search + regex limit-factor for `replaceAll/replaceFirst` [#151086](https://github.com/elastic/elasticsearch/pull/151086)
* Painless: `script_aware` wrappers for native iteration methods [#151059](https://github.com/elastic/elasticsearch/pull/151059)
* Painless: `script_aware` wrappers for stream terminal ops [#151080](https://github.com/elastic/elasticsearch/pull/151080)
* Painless: honor search timeout in score scripts [#148260](https://github.com/elastic/elasticsearch/pull/148260)
* Wire search-timeout cancellation to Painless script contexts [#149346](https://github.com/elastic/elasticsearch/pull/149346)

Ingest Node:
* Add AI bots to user-agent regex [#148665](https://github.com/elastic/elasticsearch/pull/148665)
* Add max_field_bytes to attachment processor and ingest.attachment.max_field_size node setting [#148493](https://github.com/elastic/elasticsearch/pull/148493)
* Adding support for IPinfo Plus database [#149885](https://github.com/elastic/elasticsearch/pull/149885)

Logs:
* Enable OTLP logs and traces by default [#147811](https://github.com/elastic/elasticsearch/pull/147811)
* Optimize sorted numeric field data loading for dense fields [#150138](https://github.com/elastic/elasticsearch/pull/150138)

Machine Learning:
* Add ECS event.ingested to ML anomaly detection result documents [#148583](https://github.com/elastic/elasticsearch/pull/148583) (issue: [#144836](https://github.com/elastic/elasticsearch/issues/144836))
* Add EuroBERT and Jina v5 ops to graph validation allowlist [#3015](https://github.com/elastic/ml-cpp/pull/3015)
* Add `byte_level_bpe` ML tokenization with merges [#147217](https://github.com/elastic/elasticsearch/pull/147217)
* Add maintenance task to close idle AD jobs [#144904](https://github.com/elastic/elasticsearch/pull/144904)
* Better error handling regarding quantiles state documents [#2894](https://github.com/elastic/ml-cpp/pull/2894)
* Better handling of invalid JSON state documents [#2895](https://github.com/elastic/ml-cpp/pull/2895)
* Better messaging regarding OOM process termination [#2841](https://github.com/elastic/ml-cpp/pull/2841)
* Create settings for platform architecture [#147496](https://github.com/elastic/elasticsearch/pull/147496)
* Downgrade log severity for a batch of recoverable errors [#2889](https://github.com/elastic/ml-cpp/pull/2889)
* Expose datafeed `authorization.cloud_api_key.id` on GET for CPS operator visibility [#150473](https://github.com/elastic/elasticsearch/pull/150473)
* Harden pytorch_inference with TorchScript model graph validation [#3008](https://github.com/elastic/ml-cpp/pull/3008) (issue: [#2890](https://github.com/elastic/ml-cpp/issues/2890))
* Improve adherence to memory limits for the bucket gatherer [#2848](https://github.com/elastic/ml-cpp/pull/2848)
* Lookup join and Inline stats support for query approximation [#145980](https://github.com/elastic/elasticsearch/pull/145980)
* Report the actual memory usage of the autodetect process [#2846](https://github.com/elastic/ml-cpp/pull/2846)
* Update the PyTorch library to version 2.7.1 [#2863](https://github.com/elastic/ml-cpp/pull/2863)

Mapping:
* Add `doc_values` mapping attribute to `RoutingFieldMapper` [#146576](https://github.com/elastic/elasticsearch/pull/146576)
* Cache `FieldInfo` instances per shard Directory [#148865](https://github.com/elastic/elasticsearch/pull/148865)
* Columnar index modes available as Tech Preview [#152481](https://github.com/elastic/elasticsearch/pull/152481)
* Improve `DocumentParser#parseObjectDynamic()` if subobjects are disabled and dynamic templates [#150553](https://github.com/elastic/elasticsearch/pull/150553)
* Release semantic field [#152528](https://github.com/elastic/elasticsearch/pull/152528) (issue: [#143287](https://github.com/elastic/elasticsearch/issues/143287))
* Restrict doc values multi_value/nullability parameters to columnar mode [#152111](https://github.com/elastic/elasticsearch/pull/152111)
* Store semantic_text input in doc values [#152387](https://github.com/elastic/elasticsearch/pull/152387)
* Support nested fields under subobjects:false [#152357](https://github.com/elastic/elasticsearch/pull/152357)
* Wire columnar index mode through synthetic source test framework [#152231](https://github.com/elastic/elasticsearch/pull/152231)

PromQL:
* Add GET /_prometheus/api/v1/metadata endpoint [#146044](https://github.com/elastic/elasticsearch/pull/146044) (issue: [#146045](https://github.com/elastic/elasticsearch/issues/146045))
* Add TS_COLLAPSE command [#148690](https://github.com/elastic/elasticsearch/pull/148690)
* ES|QL PromQL: implicit type coercion for counter/gauge [#149985](https://github.com/elastic/elasticsearch/pull/149985) (issue: [#140035](https://github.com/elastic/elasticsearch/issues/140035))
* Fix PromQL round(to_nearest) floating point accuracy [#149972](https://github.com/elastic/elasticsearch/pull/149972)
* Implement GET /_prometheus/api/v1/status/buildinfo [#150235](https://github.com/elastic/elasticsearch/pull/150235)
* Implement PromQL set operator: top-level `or` (UNION) [#151486](https://github.com/elastic/elasticsearch/pull/151486)
* PromQL: Add support for `histogram_count`, `histogram_sum` and `histogram_avg` [#151502](https://github.com/elastic/elasticsearch/pull/151502)
* PromQL: Add support for increase on histograms [#152065](https://github.com/elastic/elasticsearch/pull/152065)
* PromQL: Add support for sum aggregation on exponential histograms [#152082](https://github.com/elastic/elasticsearch/pull/152082)
* PromQL: Support `histogram_quantile` for exponential histograms [#152171](https://github.com/elastic/elasticsearch/pull/152171) (issue: [#150074](https://github.com/elastic/elasticsearch/issues/150074))
* Route Prometheus remote write via `data_stream` labels [#148910](https://github.com/elastic/elasticsearch/pull/148910)
* Support form-encoded POST on PromQL HTTP query and discovery routes when security and HTTP TLS are enabled [#148974](https://github.com/elastic/elasticsearch/pull/148974)
* Use `MetricsInfo` for Prometheus labels API [#150948](https://github.com/elastic/elasticsearch/pull/150948)

Recovery:
* Remove `RecoveryMonitor` [#144762](https://github.com/elastic/elasticsearch/pull/144762) (issue: [#93544](https://github.com/elastic/elasticsearch/issues/93544))
* `ThrottlingRecoveryService` can throttle recoveries on data node [#149317](https://github.com/elastic/elasticsearch/pull/149317)

Reindex:
* Improved reindex resilience and new reindex management APIs [#148786](https://github.com/elastic/elasticsearch/pull/148786)
* Reindex parse exception has document index and ID [#145146](https://github.com/elastic/elasticsearch/pull/145146) (issue: [#48432](https://github.com/elastic/elasticsearch/issues/48432))
* Reject reindexes with wrong parameters [#145290](https://github.com/elastic/elasticsearch/pull/145290) (issue: [#37855](https://github.com/elastic/elasticsearch/issues/37855))
* Track remote reindex HTTP response bytes in REQUEST circuit breaker [#149389](https://github.com/elastic/elasticsearch/pull/149389)

Search:
* Add PIT context relocation metrics to stateless recovery [#150604](https://github.com/elastic/elasticsearch/pull/150604)
* Add cache-miss wait time to search response [#151576](https://github.com/elastic/elasticsearch/pull/151576)
* Add circuit breaker to `TransportMultiSearchAction` [#150115](https://github.com/elastic/elasticsearch/pull/150115)
* Add diagnostic fields to reader context lifecycle logs [#147552](https://github.com/elastic/elasticsearch/pull/147552) (issue: [#112680](https://github.com/elastic/elasticsearch/issues/112680))
* Add inference flag to field caps [#152102](https://github.com/elastic/elasticsearch/pull/152102) (issues: [#147575](https://github.com/elastic/elasticsearch/issues/147575), [#124567](https://github.com/elastic/elasticsearch/issues/124567))
* Add points memory estimate to tier heap estimate [#150545](https://github.com/elastic/elasticsearch/pull/150545)
* Add reader-heap circuit breaker for the stateless search engine [#149062](https://github.com/elastic/elasticsearch/pull/149062)
* Add stats parameter support to Count API [#140143](https://github.com/elastic/elasticsearch/pull/140143) (issue: [#67528](https://github.com/elastic/elasticsearch/issues/67528))
* Align bfloat16 vector data to minimize page crossings [#147225](https://github.com/elastic/elasticsearch/pull/147225)
* Allow semantic text use with embedding models [#144796](https://github.com/elastic/elasticsearch/pull/144796)
* Blob store prefetching: Allow for all nodes [#150175](https://github.com/elastic/elasticsearch/pull/150175)
* Caching: Prefetch from blob storage, if local prefetching fails [#147964](https://github.com/elastic/elasticsearch/pull/147964)
* Collapse `SearchHit.readFrom` and `SearchHits.readFrom` signatures [#147155](https://github.com/elastic/elasticsearch/pull/147155)
* Enable the adaptive replica selection formula adjustment [#152793](https://github.com/elastic/elasticsearch/pull/152793)
* Enable the batched query phase [#148622](https://github.com/elastic/elasticsearch/pull/148622)
* Estimate `PointRangeQuery` memory in the circuit breaker [#151211](https://github.com/elastic/elasticsearch/pull/151211)
* Expose `_clusters` metadata in open point-in-time response for CCS [#149466](https://github.com/elastic/elasticsearch/pull/149466) (issue: [#84400](https://github.com/elastic/elasticsearch/issues/84400))
* FSDirectoryFactory: fix read advice for slices inside CFS [#147222](https://github.com/elastic/elasticsearch/pull/147222)
* Generalize per-fetch directory metrics to all pluggable metrics [#153433](https://github.com/elastic/elasticsearch/pull/153433)
* Honor search timeout by not retrying on replicas [#150075](https://github.com/elastic/elasticsearch/pull/150075) (issue: [#149508](https://github.com/elastic/elasticsearch/issues/149508))
* Include index and shard id in shard failure exception message [#147566](https://github.com/elastic/elasticsearch/pull/147566) (issue: [#113489](https://github.com/elastic/elasticsearch/issues/113489))
* Include target indices and query in profiled search results [#145230](https://github.com/elastic/elasticsearch/pull/145230) (issue: [#143783](https://github.com/elastic/elasticsearch/issues/143783))
* Make synonym rule limit configurable at the cluster level and increase the limit from 10,000 to 100,000 [#146087](https://github.com/elastic/elasticsearch/pull/146087)
* Migrate rank-eval `SearchHits` from unpooled to pooled [#146673](https://github.com/elastic/elasticsearch/pull/146673)
* Pool `ClientHit` PIT hits via ref-counting [#146868](https://github.com/elastic/elasticsearch/pull/146868)
* Ref count EQL `_source` (search hits and events) [#146182](https://github.com/elastic/elasticsearch/pull/146182)
* Reject `pathPrefix` containing consecutive slashes [#147541](https://github.com/elastic/elasticsearch/pull/147541) (issue: [#117048](https://github.com/elastic/elasticsearch/issues/117048))
* Reserve CB memory for automaton construction [#148722](https://github.com/elastic/elasticsearch/pull/148722) (issue: [#147428](https://github.com/elastic/elasticsearch/issues/147428))
* Scrolling ref counts hits [#144426](https://github.com/elastic/elasticsearch/pull/144426)
* Stop carrying shard request with each shard search result [#146931](https://github.com/elastic/elasticsearch/pull/146931) (issue: [#146684](https://github.com/elastic/elasticsearch/issues/146684))
* Stop retrying shard requests on replicas for non-retriable errors [#149506](https://github.com/elastic/elasticsearch/pull/149506) (issue: [#72349](https://github.com/elastic/elasticsearch/issues/72349))
* Synonyms search_after pagination [#146965](https://github.com/elastic/elasticsearch/pull/146965)
* Track search phase request/result bytes at coordinator [#151987](https://github.com/elastic/elasticsearch/pull/151987)
* Upgrade qa/vector opentelemetry dependency for security vulnerability [#152225](https://github.com/elastic/elasticsearch/pull/152225)
* Use ref-counted `SearchHits` in data frame analytics paths [#145361](https://github.com/elastic/elasticsearch/pull/145361)
* Wait for shard readiness before executing search on data node [#146378](https://github.com/elastic/elasticsearch/pull/146378) (issue: [#139672](https://github.com/elastic/elasticsearch/issues/139672))
* `CompletionSuggestion:` ref-count hits, released by `SearchResponse` [#144351](https://github.com/elastic/elasticsearch/pull/144351)
* `ExpandSearchPhase:` fix inner hits lifecycle to use pooled hits [#144342](https://github.com/elastic/elasticsearch/pull/144342)
* `SearchHitRowSet` uses pooled `SearchHits` [#145235](https://github.com/elastic/elasticsearch/pull/145235)

Searchable Snapshots:
* Azure event loop default threads [#151913](https://github.com/elastic/elasticsearch/pull/151913)
* Cache miss no longer blocked by fetch [#146207](https://github.com/elastic/elasticsearch/pull/146207)

Security:
* Add `EncryptionService` for encrypt/decrypt operations using PEK [#147418](https://github.com/elastic/elasticsearch/pull/147418)
* Add `KibanaCasesImplicitPrivilegesProvider` contributing implicit index privileges for Kibana Cases [#152714](https://github.com/elastic/elasticsearch/pull/152714)
* Add `x-pack-kibana` plugin contributing implicit index privileges for Kibana Alerting V2 [#148331](https://github.com/elastic/elasticsearch/pull/148331)
* Add automatic key rotation for primary encryption key [#148203](https://github.com/elastic/elasticsearch/pull/148203)
* Add destructive reset endpoint for project encryption key [#150466](https://github.com/elastic/elasticsearch/pull/150466)
* Add encryption at rest for primary encryption key [#148568](https://github.com/elastic/elasticsearch/pull/148568)
* Add primary encryption key generation and distribution [#145990](https://github.com/elastic/elasticsearch/pull/145990)
* Bump ES|QL/Arrow Jackson to 2.21.4 [#153005](https://github.com/elastic/elasticsearch/pull/153005)
* Implicit Index Privileges SPI [#147176](https://github.com/elastic/elasticsearch/pull/147176)
* Move encryption key management into a dedicated x-pack-encryption module [#149668](https://github.com/elastic/elasticsearch/pull/149668)
* Reuse resolved privilege automata in implicit SPI [#152938](https://github.com/elastic/elasticsearch/pull/152938)
* Support wildcard application names in implicit privilege SPI [#148121](https://github.com/elastic/elasticsearch/pull/148121)
* Surface implicit privileges in get-role API [#147781](https://github.com/elastic/elasticsearch/pull/147781)
* Upgrade the version of log4j to 2.26.1 [#154115](https://github.com/elastic/elasticsearch/pull/154115)
* [Encryption] Add encryption password to auto-configuration [#151522](https://github.com/elastic/elasticsearch/pull/151522)
* [Encryption] Graceful degradation when no password configured [#151405](https://github.com/elastic/elasticsearch/pull/151405)
* [Encryption] Move PEK password wrap/unwrap to disk write/read only [#151609](https://github.com/elastic/elasticsearch/pull/151609)
* [Encryption] Remove PEK Feature Flag [#152290](https://github.com/elastic/elasticsearch/pull/152290)
* [kibana_system] add significant_events-* data access for `kibana_system` user [#150465](https://github.com/elastic/elasticsearch/pull/150465)

Snapshot/Restore:
* Add `data_access_tier` and `metadata_access_tier` settings to Azure repository [#149345](https://github.com/elastic/elasticsearch/pull/149345)
* Add `data_storage_class` and `metadata_storage_class` settings for GCP repository [#151058](https://github.com/elastic/elasticsearch/pull/151058)
* Add azure snapshot repository access tier settings [#150396](https://github.com/elastic/elasticsearch/pull/150396)
* Add distinct storage class settings for S3 [#148920](https://github.com/elastic/elasticsearch/pull/148920)
* Add resumable write buffer size client setting for GCS repository [#150838](https://github.com/elastic/elasticsearch/pull/150838)
* Adding a check to verify that `BlobContainer::blobExists` works as expected in the repository analysis tool [#146595](https://github.com/elastic/elasticsearch/pull/146595) (issue: [#119303](https://github.com/elastic/elasticsearch/issues/119303))
* Adding a check to verify that `BlobContainer::listBlobsByPrefix` works as expected [#146440](https://github.com/elastic/elasticsearch/pull/146440)
* S3HttpFixture: track and expose storage class on blobs [#149069](https://github.com/elastic/elasticsearch/pull/149069)
* Verify overwrite protection in repository analysis [#143701](https://github.com/elastic/elasticsearch/pull/143701) (issue: [#134632](https://github.com/elastic/elasticsearch/issues/134632))

Suggesters:
* Return 400 instead of 500 for suggest requests across indices with different analysis chains. [#150608](https://github.com/elastic/elasticsearch/pull/150608)

TSDB:
* Add TO_COUNTER() function and ::counter cast operator [#149687](https://github.com/elastic/elasticsearch/pull/149687)
* Add TO_GAUGE() function and ::gauge cast operator [#149713](https://github.com/elastic/elasticsearch/pull/149713)
* Add native support for metric temporality [#152091](https://github.com/elastic/elasticsearch/pull/152091)
* Add raw histogram mapping hint [#148938](https://github.com/elastic/elasticsearch/pull/148938)
* Create backing indices for backfilling past timestamps in TSDB (opt-in) [#152716](https://github.com/elastic/elasticsearch/pull/152716) (issue: [#149856](https://github.com/elastic/elasticsearch/issues/149856))
* Handle OTLP explicit-bounds histograms without buckets in tdigest and exponential histogram conversion paths [#149591](https://github.com/elastic/elasticsearch/pull/149591)
* Make ES95 the default TSDB doc values codec [#152861](https://github.com/elastic/elasticsearch/pull/152861)
* Two-phase iterator for TSDB numeric range doc values [#152515](https://github.com/elastic/elasticsearch/pull/152515)

Transform:
* Add Defer Flag [#145693](https://github.com/elastic/elasticsearch/pull/145693) (issue: [#140456](https://github.com/elastic/elasticsearch/issues/140456))
* Integrate with UIAM tokens [#149637](https://github.com/elastic/elasticsearch/pull/149637)

Vector Search:
* Add AVX-512 f32 dot product and squared L2 kernels [#145674](https://github.com/elastic/elasticsearch/pull/145674)
* Advise MADV_RANDOM on blob cache regions backing vector data files [#150066](https://github.com/elastic/elasticsearch/pull/150066)
* BF16 bulk AVX-512 K-unroll for sequential paths [#147672](https://github.com/elastic/elasticsearch/pull/147672)
* DiskBBQ - add symmetric 1-bit OSQ vector scorer [#149339](https://github.com/elastic/elasticsearch/pull/149339)
* DiskBBQ - wire auto calibration at merge time [#152894](https://github.com/elastic/elasticsearch/pull/152894)
* DiskBBQ Bulk collect knn docs to improve query latency [#146588](https://github.com/elastic/elasticsearch/pull/146588)
* DiskBBQ: switches from striped dibit to packed [#149344](https://github.com/elastic/elasticsearch/pull/149344) (issue: [#144608](https://github.com/elastic/elasticsearch/issues/144608))
* Improve `float` & `byte` comparisons for `RankVectors` [#147507](https://github.com/elastic/elasticsearch/pull/147507)
* Native BBQ apply corrections (all distance types) [#145567](https://github.com/elastic/elasticsearch/pull/145567)
* Report `vectordb_document` usage in _xpack/usage [#152780](https://github.com/elastic/elasticsearch/pull/152780)
* Tuned AVX-512 int4 dot product implementations (~20% gain) [#148287](https://github.com/elastic/elasticsearch/pull/148287)
* Use panama bulk methods for bulk vector scoring [#150906](https://github.com/elastic/elasticsearch/pull/150906)
* [DiskBBQ] Version DiskBBQ format to ES950 [#153012](https://github.com/elastic/elasticsearch/pull/153012)
* [Native] AVX-512 BBQ vector operations [#146069](https://github.com/elastic/elasticsearch/pull/146069)
* [Native] head+spread prefetch in amd64 bulk kernels [#148945](https://github.com/elastic/elasticsearch/pull/148945)
* [Native] i7u bulk AVX-512 shared-b [#147999](https://github.com/elastic/elasticsearch/pull/147999)
* [Native] i8 bulk AVX-512 shared-b [#147865](https://github.com/elastic/elasticsearch/pull/147865)
* `DenseVectorQuery`: lazy filter evaluation and use bulk scorer [#147504](https://github.com/elastic/elasticsearch/pull/147504) (issue: [#137042](https://github.com/elastic/elasticsearch/issues/137042))


### Fixes [elasticsearch-9.5.0-fixes]

Aggregations:
* Fix `auto_date_histogram` `RoundingInfo` equals/hashCode to include all serialized fields [#151156](https://github.com/elastic/elasticsearch/pull/151156) (issue: [#151155](https://github.com/elastic/elasticsearch/issues/151155))
* Fix `matrix_stats` aggregation builder equals/hashCode to include `missingMap` and `multiValueMode` [#151154](https://github.com/elastic/elasticsearch/pull/151154) (issue: [#151153](https://github.com/elastic/elasticsearch/issues/151153))
* Fix `testConcurrentEquals` for TDigest-based aggregations [#146353](https://github.com/elastic/elasticsearch/pull/146353) (issue: [#146113](https://github.com/elastic/elasticsearch/issues/146113))
* Include `size` in `time_series` aggregation builder equality [#151152](https://github.com/elastic/elasticsearch/pull/151152) (issue: [#151151](https://github.com/elastic/elasticsearch/issues/151151))

Allocation:
* Invalidate cache of max shard write load proportion on shard movements [#148273](https://github.com/elastic/elasticsearch/pull/148273) (issue: [#148219](https://github.com/elastic/elasticsearch/issues/148219))
* Report shutdowns as IN_PROGRESS if a remaining shard has `canAllocate=NOT_PREFERRED` [#148556](https://github.com/elastic/elasticsearch/pull/148556)

Analysis:
* Adding check against self referencing filters [#154793](https://github.com/elastic/elasticsearch/pull/154793)

Codec:
* `ZstdDecompressor:` fall back to copy path on `AlreadyClosedException` [#146680](https://github.com/elastic/elasticsearch/pull/146680)

Data streams:
* Fixed workflow `dataStream` descriptor [#147460](https://github.com/elastic/elasticsearch/pull/147460)
* Prevent setting `frozen_after` on failure store lifecycle policy both directly and via templates as this is not supported by the DLM lifecycle service [#155251](https://github.com/elastic/elasticsearch/pull/155251)
* [otel-data] Change `exception.message` to `match_only_text` [#145971](https://github.com/elastic/elasticsearch/pull/145971)

Distributed:
* Ensure that indices with auto-expand replicas have refresh blocks [#146248](https://github.com/elastic/elasticsearch/pull/146248)
* Fix `RecoveryTarget` `hasReferences` assertion error [#150551](https://github.com/elastic/elasticsearch/pull/150551) (issues: [#150311](https://github.com/elastic/elasticsearch/issues/150311), [#150213](https://github.com/elastic/elasticsearch/issues/150213), [#150206](https://github.com/elastic/elasticsearch/issues/150206))
* Repro and fix `recoveryStats` double decrement [#149348](https://github.com/elastic/elasticsearch/pull/149348)
* Repro and fix `updateShardState` allocation check edge case [#148517](https://github.com/elastic/elasticsearch/pull/148517)
* Set `locationToSync` for no-op FAILURE results [#147367](https://github.com/elastic/elasticsearch/pull/147367)
* `DoHandleStartHandoff` runs allocation-ID check even when PIT is disabled [#148198](https://github.com/elastic/elasticsearch/pull/148198) (issue: [#147957](https://github.com/elastic/elasticsearch/issues/147957))
* `IndicesClusterStateService#failedShardsCache` tracks primary term [#145628](https://github.com/elastic/elasticsearch/pull/145628)

ES|QL:
* Add error message for SPARKLINE after TS [#149015](https://github.com/elastic/elasticsearch/pull/149015)
* Adds type to message on wrong mutation of attributes [#150981](https://github.com/elastic/elasticsearch/pull/150981)
* Avoid MAX_INT loop on Repeat [#154295](https://github.com/elastic/elasticsearch/pull/154295)
* Avoid implicit cast for `dense_vector` under LOAD [#152349](https://github.com/elastic/elasticsearch/pull/152349) (issue: [#152184](https://github.com/elastic/elasticsearch/issues/152184))
* Clearer error message on nested aggregations [#149385](https://github.com/elastic/elasticsearch/pull/149385)
* Correctly detect is sub-query is performing remote lookup join [#153135](https://github.com/elastic/elasticsearch/pull/153135)
* Corrects bug with LOOKUP JOIN, empty scopes and security enabled [#153825](https://github.com/elastic/elasticsearch/pull/153825)
* Don't accidentally add flattened subfields [#154508](https://github.com/elastic/elasticsearch/pull/154508) (issues: [#154743](https://github.com/elastic/elasticsearch/issues/154743), [#154484](https://github.com/elastic/elasticsearch/issues/154484), [#154011](https://github.com/elastic/elasticsearch/issues/154011))
* FORK: Fix error handling for unsupported types [#152210](https://github.com/elastic/elasticsearch/pull/152210) (issue: [#147603](https://github.com/elastic/elasticsearch/issues/147603))
* Fix COUNT on an unmapped field [#153013](https://github.com/elastic/elasticsearch/pull/153013) (issue: [#152884](https://github.com/elastic/elasticsearch/issues/152884))
* Fix LOOKUP JOIN index scope in subqueries [#151850](https://github.com/elastic/elasticsearch/pull/151850)
* Fix NPE in `bucket_sort` on unresolvable sort path [#149390](https://github.com/elastic/elasticsearch/pull/149390) (issue: [#136418](https://github.com/elastic/elasticsearch/issues/136418))
* Fix Page leak on partial deserialization [#148422](https://github.com/elastic/elasticsearch/pull/148422)
* Fix Sparkline generating extra bucket bug [#147166](https://github.com/elastic/elasticsearch/pull/147166)
* Fix `DateRangeDocValuesReader` to `appendNull` for empty positions [#147153](https://github.com/elastic/elasticsearch/pull/147153) (issue: [#146380](https://github.com/elastic/elasticsearch/issues/146380))
* Fix `IndexNotFoundException` when view is explicitly included+excluded [#155157](https://github.com/elastic/elasticsearch/pull/155157) (issue: [#147863](https://github.com/elastic/elasticsearch/issues/147863))
* Fix `date_range` encoding/decoding in TopN [#150475](https://github.com/elastic/elasticsearch/pull/150475) (issue: [#150383](https://github.com/elastic/elasticsearch/issues/150383))
* Fix `json_extract` execution with foldable MV [#153771](https://github.com/elastic/elasticsearch/pull/153771) (issue: [#153622](https://github.com/elastic/elasticsearch/issues/153622))
* Fix aggregation filters in TS group by all queries [#152293](https://github.com/elastic/elasticsearch/pull/152293)
* Fix false-positive duplicate time-bucket in TS aggregate [#147293](https://github.com/elastic/elasticsearch/pull/147293) (issue: [#143697](https://github.com/elastic/elasticsearch/issues/143697))
* Fix inconsistent data type with counter types referenced by subqueries [#149762](https://github.com/elastic/elasticsearch/pull/149762) (issue: [#149694](https://github.com/elastic/elasticsearch/issues/149694))
* Fix off-by-one in `ZeroBucket.index()` due to rounding errors [#153675](https://github.com/elastic/elasticsearch/pull/153675) (issue: [#153270](https://github.com/elastic/elasticsearch/issues/153270))
* Fix one of the causes of losing warnings [#154016](https://github.com/elastic/elasticsearch/pull/154016)
* Fix union type class cast exception [#151632](https://github.com/elastic/elasticsearch/pull/151632) (issue: [#151525](https://github.com/elastic/elasticsearch/issues/151525))
* Fix unmapped fields optimized incorrectly bug on empty mappings [#153137](https://github.com/elastic/elasticsearch/pull/153137) (issue: [#141990](https://github.com/elastic/elasticsearch/issues/141990))
* Fix up FTF error after MV_EXPAND [#147606](https://github.com/elastic/elasticsearch/pull/147606)
* Fix validation error when search functions are used after FORK [#147614](https://github.com/elastic/elasticsearch/pull/147614) (issue: [#142710](https://github.com/elastic/elasticsearch/issues/142710))
* Fix view+alias data deduplication in `ViewResolver` [#154694](https://github.com/elastic/elasticsearch/pull/154694)
* Fixing a concurrency issue in InferenceOperator#pollNextRequest in case of a failed response [#154972](https://github.com/elastic/elasticsearch/pull/154972) (issue: [#154866](https://github.com/elastic/elasticsearch/issues/154866))
* Guard ROUND_TO to fields coming from indices in the physical optimized [#154317](https://github.com/elastic/elasticsearch/pull/154317) (issue: [#154315](https://github.com/elastic/elasticsearch/issues/154315))
* Heap attack tests and fixes for SPARKLINE [#146503](https://github.com/elastic/elasticsearch/pull/146503)
* Helpful logging for NPE investigation [#147701](https://github.com/elastic/elasticsearch/pull/147701) (issue: [#146545](https://github.com/elastic/elasticsearch/issues/146545))
* Implicit cast based on widened type [#153268](https://github.com/elastic/elasticsearch/pull/153268) (issue: [#152997](https://github.com/elastic/elasticsearch/issues/152997))
* Keep LIMIT BY above MV_EXPAND when needed [#149911](https://github.com/elastic/elasticsearch/pull/149911) (issue: [#148513](https://github.com/elastic/elasticsearch/issues/148513))
* Make `CompoundOutputEval` implement `SortAgnostic` [#148521](https://github.com/elastic/elasticsearch/pull/148521) (issue: [#148500](https://github.com/elastic/elasticsearch/issues/148500))
* Mark histogram and tsid as unsortable [#149085](https://github.com/elastic/elasticsearch/pull/149085)
* Materialize dropped field from one FORK branch in other branches under unmapped_fields="load" [#153288](https://github.com/elastic/elasticsearch/pull/153288) (issue: [#152843](https://github.com/elastic/elasticsearch/issues/152843))
* More tests and bug fix for In Subquery with TS [#150324](https://github.com/elastic/elasticsearch/pull/150324)
* Preserve emit size in `AdaptiveBlockHash` [#147481](https://github.com/elastic/elasticsearch/pull/147481) (issue: [#147361](https://github.com/elastic/elasticsearch/issues/147361))
* Prevents mixing TS and STANDARD indexes with TS and views [#153366](https://github.com/elastic/elasticsearch/pull/153366) (issues: [#149619](https://github.com/elastic/elasticsearch/issues/149619), [#153030](https://github.com/elastic/elasticsearch/issues/153030), [#145445](https://github.com/elastic/elasticsearch/issues/145445))
* Query approximation: fix chained STATS verification for FORKed queries [#149699](https://github.com/elastic/elasticsearch/pull/149699) (issue: [#149501](https://github.com/elastic/elasticsearch/issues/149501))
* Re-type a TEXT data type to KEYWORD to fulfill the CASE `resolveType` contract [#154287](https://github.com/elastic/elasticsearch/pull/154287) (issue: [#154278](https://github.com/elastic/elasticsearch/issues/154278))
* Rebuild `IsNotNull` list when nullified by the JVM workaround [#149050](https://github.com/elastic/elasticsearch/pull/149050)
* Remove `O(n^2)` from `DROP foo*` [#154716](https://github.com/elastic/elasticsearch/pull/154716)
* SPARKLINE fixes [#151961](https://github.com/elastic/elasticsearch/pull/151961) (issue: [#150224](https://github.com/elastic/elasticsearch/issues/150224))
* Try to bypass jvm recompilation probably-bug [#148277](https://github.com/elastic/elasticsearch/pull/148277)
* Use lat/lon ordering for DECAY `geo_point` origin [#148356](https://github.com/elastic/elasticsearch/pull/148356)
* [ES|QL]: Fix EVAL after STATS with union types/PUNK [#152697](https://github.com/elastic/elasticsearch/pull/152697) (issue: [#152496](https://github.com/elastic/elasticsearch/issues/152496))
* `JSON_EXTRACT(_source, ...)` warns when `_source` is null instead of returning silent nulls [#149521](https://github.com/elastic/elasticsearch/pull/149521) (issue: [#149513](https://github.com/elastic/elasticsearch/issues/149513))
* `SampleProbabilityPlaceHolder` to have Nullability.FALSE [#147912](https://github.com/elastic/elasticsearch/pull/147912)

Inference:
* Allow service implementation to determine inference timeout [#147043](https://github.com/elastic/elasticsearch/pull/147043)
* Explicitly reject multiple grouped inputs for chunked inference [#148660](https://github.com/elastic/elasticsearch/pull/148660)
* Fix several ContextualAI integration issues in the Inference plugin [#145700](https://github.com/elastic/elasticsearch/pull/145700)
* Preserve `dimensions_set_by_user` for SageMaker text embeddings [#150834](https://github.com/elastic/elasticsearch/pull/150834) (issue: [#146881](https://github.com/elastic/elasticsearch/issues/146881))
* Use appropriate rerank code path for validation call [#149202](https://github.com/elastic/elasticsearch/pull/149202)
* [Inference API] Delete default endpoints using master node action only [#154735](https://github.com/elastic/elasticsearch/pull/154735) (issue: [#154710](https://github.com/elastic/elasticsearch/issues/154710))
* [Inference API] Deploy text embedding models before validation call [#153886](https://github.com/elastic/elasticsearch/pull/153886) (issue: [#144871](https://github.com/elastic/elasticsearch/issues/144871))
* [Inference API] Documenting SSE parser deviations and fix some issues [#154632](https://github.com/elastic/elasticsearch/pull/154632)
* [Inference API] Fix SSE parsing across network read boundaries [#154155](https://github.com/elastic/elasticsearch/pull/154155) (issue: [#153980](https://github.com/elastic/elasticsearch/issues/153980))
* [Inference API] Fix associating an inference endpoint to an ML node deployment [#153688](https://github.com/elastic/elasticsearch/pull/153688) (issue: [#144860](https://github.com/elastic/elasticsearch/issues/144860))
* [Inference API] Fix issues in VoyageAI integration [#148001](https://github.com/elastic/elasticsearch/pull/148001)

Infra/Core:
* Fix `NoSuchMethodError` in `JdkMacCLibrary.ErrorReference.toString` on JDK 22+ [#151774](https://github.com/elastic/elasticsearch/pull/151774)
* Log entitlement agent attach timing [#147759](https://github.com/elastic/elasticsearch/pull/147759)
* Reject non-Smile content in Smile stream parser [#148648](https://github.com/elastic/elasticsearch/pull/148648) (issue: [#61489](https://github.com/elastic/elasticsearch/issues/61489))
* Skip unrelated files when scanning config dir for log4j2.properties [#150016](https://github.com/elastic/elasticsearch/pull/150016)

Infra/Metrics:
* Add necessary attribute for internal JVM metrics [#152186](https://github.com/elastic/elasticsearch/pull/152186)
* Closing async instrument removes it from registry [#148411](https://github.com/elastic/elasticsearch/pull/148411)
* OTel sdk service runtime name [#152542](https://github.com/elastic/elasticsearch/pull/152542)
* Read OTel SDK switches from assembled JVM options [#152295](https://github.com/elastic/elasticsearch/pull/152295)

Ingest Node:
* Close `GeoIp` `configDatabases` to release open file locks [#149287](https://github.com/elastic/elasticsearch/pull/149287) (issue: [#149276](https://github.com/elastic/elasticsearch/issues/149276))
* Fixing too-eager IP-location DB deletion [#152611](https://github.com/elastic/elasticsearch/pull/152611)

Machine Learning:
* Fix flaky CIoManagerTest/testFileIoGood test [#3017](https://github.com/elastic/ml-cpp/pull/3017)
* Fix flaky concurrent LFU cache count invariant under lock timeouts [#3090](https://github.com/elastic/ml-cpp/pull/3090)
* Fix pending inference request count double decrement [#154577](https://github.com/elastic/elasticsearch/pull/154577) (issue: [#154483](https://github.com/elastic/elasticsearch/issues/154483))
* Mark ML controller non-dumpable before accepting commands [#3081](https://github.com/elastic/ml-cpp/pull/3081)
* Reject TorchScript custom state hooks before load and forbid inductor::_reinterpret_tensor [#3078](https://github.com/elastic/ml-cpp/pull/3078)
* Reject non-native ABIs in ML seccomp filter (socketcall/getuid collision) [#3080](https://github.com/elastic/ml-cpp/pull/3080)
* Stash ML_ORIGIN for `hasIlm` `GetIndex` during daily maintenance [#148554](https://github.com/elastic/elasticsearch/pull/148554)
* Update `TransformIndexer` `RetentionPolicyException` to correctly include version conflicts [#150083](https://github.com/elastic/elasticsearch/pull/150083)
* Use model's deployment_id when waiting for model allocation [#153213](https://github.com/elastic/elasticsearch/pull/153213) (issue: [#146835](https://github.com/elastic/elasticsearch/issues/146835))
* Validate the inference ingest processor `target_field` [#154795](https://github.com/elastic/elasticsearch/pull/154795) (issue: [#88059](https://github.com/elastic/elasticsearch/issues/88059))

Mapping:
* Fix empty `DocIdSetIterator` behaviour for `exponential_histogram` field type [#152405](https://github.com/elastic/elasticsearch/pull/152405) (issue: [#152318](https://github.com/elastic/elasticsearch/issues/152318))
* Fix wildcard queries on keyword fields whose normalizer rewrites wildcard characters [#153582](https://github.com/elastic/elasticsearch/pull/153582) (issue: [#150699](https://github.com/elastic/elasticsearch/issues/150699))
* Honor `?` wildcard for `constant_keyword` wildcard query [#148585](https://github.com/elastic/elasticsearch/pull/148585) (issue: [#141785](https://github.com/elastic/elasticsearch/issues/141785))
* Support term queries on flattened fields when index=false [#152011](https://github.com/elastic/elasticsearch/pull/152011)

Network:
* Dispatch remote cluster connection failures on response executor [#152757](https://github.com/elastic/elasticsearch/pull/152757) (issue: [#152518](https://github.com/elastic/elasticsearch/issues/152518))

PromQL:
* Fix PromQL name matchers [#150978](https://github.com/elastic/elasticsearch/pull/150978)
* Preserve _doc metadata for Prometheus info-command plans [#150949](https://github.com/elastic/elasticsearch/pull/150949)
* [PROMQL] Bug fix: correctly adjust quantile phi to percentile scale [#151325](https://github.com/elastic/elasticsearch/pull/151325)
* [PromQL] Fix wrong window filter boundaries [#152639](https://github.com/elastic/elasticsearch/pull/152639) (issue: [#151971](https://github.com/elastic/elasticsearch/issues/151971))

Ranking:
* Adding a hardcoded limit on nesting retrievers [#154814](https://github.com/elastic/elasticsearch/pull/154814)
* Fix error caused by empty reranker results [#155099](https://github.com/elastic/elasticsearch/pull/155099)

Recovery:
* Fix double `sourceRecoveryCompleted` in relocation [#154872](https://github.com/elastic/elasticsearch/pull/154872) (issues: [#151861](https://github.com/elastic/elasticsearch/issues/151861), [#151884](https://github.com/elastic/elasticsearch/issues/151884))
* Fixing `ReplicationTracker` behavior when a replica recovery is cancelled [#154195](https://github.com/elastic/elasticsearch/pull/154195) (issue: [#153497](https://github.com/elastic/elasticsearch/issues/153497))
* Test race condition in `RecoveriesCollection` [#150602](https://github.com/elastic/elasticsearch/pull/150602)

Reindex:
* Fix reindex relocation failing with basic auth [#154133](https://github.com/elastic/elasticsearch/pull/154133) (issue: [#154103](https://github.com/elastic/elasticsearch/issues/154103))
* Fixes a bug in AbstractAsyncBulkByScrollAction which removed the scroll parameter from the search request when the request was sliced, and max docs <= scroll size [#146802](https://github.com/elastic/elasticsearch/pull/146802) (issue: [#146741](https://github.com/elastic/elasticsearch/issues/146741))
* Reserve REQUEST circuit breaker for reindex bulk batches [#148656](https://github.com/elastic/elasticsearch/pull/148656)

Search:
* Add settings update consumer for stateless reader heap breaker [#154327](https://github.com/elastic/elasticsearch/pull/154327)
* Apply `max_regex_length` limit to intervals regexp and wildcard rules [#155231](https://github.com/elastic/elasticsearch/pull/155231)
* Bound numeric string length before parsing [#154689](https://github.com/elastic/elasticsearch/pull/154689)
* Ensure cancelled `_field_caps` tasks are removed from the tasks API [#153831](https://github.com/elastic/elasticsearch/pull/153831) (issue: [#137475](https://github.com/elastic/elasticsearch/issues/137475))
* Fix Potential of NPE in PIT search after relocation [#149375](https://github.com/elastic/elasticsearch/pull/149375) (issue: [#149371](https://github.com/elastic/elasticsearch/issues/149371))
* Fix `SearchHit` leak in chunked fetch failure cleanup path [#147855](https://github.com/elastic/elasticsearch/pull/147855) (issue: [#147812](https://github.com/elastic/elasticsearch/issues/147812))
* Fix cluster details mrt false [#150380](https://github.com/elastic/elasticsearch/pull/150380)
* Fix fetch-phase `store_bytes_read` miscount [#152953](https://github.com/elastic/elasticsearch/pull/152953)
* Fix inner hits overwrite when collapse and nested query both set inner hits [#148915](https://github.com/elastic/elasticsearch/pull/148915) (issue: [#148905](https://github.com/elastic/elasticsearch/issues/148905))
* Fix multiple exclusion query rules not removing documents from results [#144990](https://github.com/elastic/elasticsearch/pull/144990) (issue: [#141384](https://github.com/elastic/elasticsearch/issues/141384))
* Refund per-iteration CB memory in percolator [#150181](https://github.com/elastic/elasticsearch/pull/150181)
* Reserve regexp automaton memory on the circuit breaker before building it [#155076](https://github.com/elastic/elasticsearch/pull/155076)
* Return 400 for sorts on unsortable fields [#154433](https://github.com/elastic/elasticsearch/pull/154433) (issue: [#154354](https://github.com/elastic/elasticsearch/issues/154354))
* Return an empty response for scrolls with no shard contexts [#148509](https://github.com/elastic/elasticsearch/pull/148509) (issue: [#143532](https://github.com/elastic/elasticsearch/issues/143532))
* Scripted fields can cause oom [#152718](https://github.com/elastic/elasticsearch/pull/152718) (issue: [#120459](https://github.com/elastic/elasticsearch/issues/120459))

Security:
* Check cluster state block in `_resolve/index` [#147698](https://github.com/elastic/elasticsearch/pull/147698)
* Fix ordering race in `RoleReferenceIntersection` [#147765](https://github.com/elastic/elasticsearch/pull/147765)
* Record authc time histograms in milliseconds [#148341](https://github.com/elastic/elasticsearch/pull/148341)

Snapshot/Restore:
* Log cancelled snapshot fetch failure at DEBUG [#147320](https://github.com/elastic/elasticsearch/pull/147320) (issue: [#142785](https://github.com/elastic/elasticsearch/issues/142785))
* No re-sync for paused or re-assigned shard snapshot [#148470](https://github.com/elastic/elasticsearch/pull/148470)
* Update `repository-s3` to use the default request signer from AWS SDK for Java. [#150194](https://github.com/elastic/elasticsearch/pull/150194)

TSDB:
* Fix(tsdb): cap range `intoBitSet` `upTo` at `maxDoc` [#154280](https://github.com/elastic/elasticsearch/pull/154280)
* Gate templates depending on temporality support on cluster feature [#154931](https://github.com/elastic/elasticsearch/pull/154931) (issue: [#153331](https://github.com/elastic/elasticsearch/issues/153331))
* Honor WITHOUT exclusion for wildcard TSDB dims [#150332](https://github.com/elastic/elasticsearch/pull/150332)
* Return 400 for malformed OTLP protobuf [#147797](https://github.com/elastic/elasticsearch/pull/147797)

Transform:
* Create system index on first put [#118003](https://github.com/elastic/elasticsearch/pull/118003) (issue: [#117995](https://github.com/elastic/elasticsearch/issues/117995))
* Retry transient failures during restarts [#153298](https://github.com/elastic/elasticsearch/pull/153298)

Vector Search:
* Added Optional `num_candidates` to `KnnRetriever` to Mirror Knn Behavior [#148672](https://github.com/elastic/elasticsearch/pull/148672) (issue: [#148636](https://github.com/elastic/elasticsearch/issues/148636))
* Fix IVF query cache correctness by including resolver in equals/hashCode [#155205](https://github.com/elastic/elasticsearch/pull/155205)
* [DiskBBQ] Fix a bug where we might incorrectly assign to centroid 0 [#152243](https://github.com/elastic/elasticsearch/pull/152243)



## 9.4.4 [elasticsearch-9.4.4-release-notes]

### Highlights [elasticsearch-9.4.4-highlights]

::::{dropdown} Security advisory
The 9.4.4 release contains fixes for potential security vulnerabilities. Please see our [security advisory](https://discuss.elastic.co/c/announcements/security-announcements/31) for more details.
::::

### Features and enhancements [elasticsearch-9.4.4-features-enhancements]

Authentication:
* Upgrade OpenTelemetry in ms-graph-authz [#151968](https://github.com/elastic/elasticsearch/pull/151968)

ES|QL:
* Implement watchdog timeout for `GROK` [#152851](https://github.com/elastic/elasticsearch/pull/152851)

Inference:
* Update `commons-text` library version to match `commons-lang3` [#152092](https://github.com/elastic/elasticsearch/pull/152092)

Infra/Core:
* Upgrade jackson [#152163](https://github.com/elastic/elasticsearch/pull/152163)

Machine Learning:
* Add EuroBERT and Jina v5 ops to graph validation allowlist [#3015](https://github.com/elastic/ml-cpp/pull/3015)
* Downgrade log severity for a batch of recoverable errors [#2889](https://github.com/elastic/ml-cpp/pull/2889)
* Harden pytorch_inference with TorchScript model graph validation [#3008](https://github.com/elastic/ml-cpp/pull/3008) (issue: [#2890](https://github.com/elastic/ml-cpp/issues/2890))
* Improve adherence to memory limits for the bucket gatherer [#2848](https://github.com/elastic/ml-cpp/pull/2848)
* Improve error handling for quantiles state documents [#2894](https://github.com/elastic/ml-cpp/pull/2894)
* Improve handling of invalid JSON state documents [#2895](https://github.com/elastic/ml-cpp/pull/2895)
* Improve messaging for OOM process termination [#2841](https://github.com/elastic/ml-cpp/pull/2841)
* Report the actual memory usage of the autodetect process [#2846](https://github.com/elastic/ml-cpp/pull/2846)
* Restrict file system access for PyTorch models [#2851](https://github.com/elastic/ml-cpp/pull/2851)
* Update the PyTorch library to version 2.7.1 [#2863](https://github.com/elastic/ml-cpp/pull/2863)


### Fixes [elasticsearch-9.4.4-fixes]

Aggregations:
* Avoid OOMs by accounting for memory during cardinality agg reduction phase [#152773](https://github.com/elastic/elasticsearch/pull/152773) (issue: [#150290](https://github.com/elastic/elasticsearch/issues/150290))
* Fix NPE when aggregation param scripts return null [#152152](https://github.com/elastic/elasticsearch/pull/152152) (issue: [#136639](https://github.com/elastic/elasticsearch/issues/136639))

Authentication:
* Fix Clone API Key silently dropping fields that follow a null expiration [#152874](https://github.com/elastic/elasticsearch/pull/152874)

Authorization:
* Fix data stream privilege checking [#148179](https://github.com/elastic/elasticsearch/pull/148179)
* Improve simulate bulk action authz [#152148](https://github.com/elastic/elasticsearch/pull/152148)

ES|QL:
* Avoid dense run-length allocation in HLL [#152035](https://github.com/elastic/elasticsearch/pull/152035)
* Call `Project.output()` only when `Project.expressionsResolved()` is true [#151697](https://github.com/elastic/elasticsearch/pull/151697) (issue: [#149681](https://github.com/elastic/elasticsearch/issues/149681))
* Fix `UnsupportedOperationException` for partially unmapped keyword fields with multi-fields [#150676](https://github.com/elastic/elasticsearch/pull/150676) (issue: [#150667](https://github.com/elastic/elasticsearch/issues/150667))
* Fix errors and warnings with spatial functions that parse invalid BBOX [#152877](https://github.com/elastic/elasticsearch/pull/152877) (issue: [#152876](https://github.com/elastic/elasticsearch/issues/152876))
* Resolve `NoSuchElementException` in `ViewUnionAll` analyzer retries [#152867](https://github.com/elastic/elasticsearch/pull/152867)
* Resolve prefixed searchable-snapshot backing indices to their data stream in `METRICS_INFO`/`TS_INFO` [#153128](https://github.com/elastic/elasticsearch/pull/153128)
* Treat empty list query parameters as null [#152098](https://github.com/elastic/elasticsearch/pull/152098) (issue: [#152271](https://github.com/elastic/elasticsearch/issues/152271))

Geo:
* Fix infinite loop in `GeoLineDecomposer` dateline crossing checks [#152096](https://github.com/elastic/elasticsearch/pull/152096) (issue: [#152066](https://github.com/elastic/elasticsearch/issues/152066))

Inference:
* Translate `tools` and `tool_choice` to Anthropic format for Google Model Garden Anthropic chat completion [#152427](https://github.com/elastic/elasticsearch/pull/152427)

Ingest Node:
* Include ingest metadata in self reference checks [#152932](https://github.com/elastic/elasticsearch/pull/152932)

Machine Learning:
* Automatically repair ML anomaly results aliases pointing at a .reindexed-v7 index [#147688](https://github.com/elastic/elasticsearch/pull/147688) (issue: [#147686](https://github.com/elastic/elasticsearch/issues/147686))
* Extend AD results template for reindexed indices and generalize heal beyond job_id mapping [#153755](https://github.com/elastic/elasticsearch/pull/153755) (issue: [#147686](https://github.com/elastic/elasticsearch/issues/147686))
* Fix ML jobs stuck in starting state on Serverless trial projects [#150362](https://github.com/elastic/elasticsearch/pull/150362)
* Fix flaky CIoManagerTest/testFileIoGood test [#3017](https://github.com/elastic/ml-cpp/pull/3017)
* Retry datafeed STARTED state write on system reassignment [#151399](https://github.com/elastic/elasticsearch/pull/151399)
* Roll reindexed ML state indices in daily maintenance [#149555](https://github.com/elastic/elasticsearch/pull/149555)

Mapping:
* Fix flattened field array-offset corruption with `preserve_leaf_arrays: exact` [#153043](https://github.com/elastic/elasticsearch/pull/153043) (issue: [#153014](https://github.com/elastic/elasticsearch/issues/153014))

Network:
* Fix remote write with audit request bodies [#153581](https://github.com/elastic/elasticsearch/pull/153581) (issue: [#152713](https://github.com/elastic/elasticsearch/issues/152713))

Search:
* Add more defensive protections when parsing `query_string` [#152385](https://github.com/elastic/elasticsearch/pull/152385)
* Apply search timeout to the DFS phase query rewrite [#153479](https://github.com/elastic/elasticsearch/pull/153479)
* Apply search timeout to the query rewrite step [#153082](https://github.com/elastic/elasticsearch/pull/153082) (issue: [#104187](https://github.com/elastic/elasticsearch/issues/104187))
* Fork `ensureShardSearchActive` callbacks off the refresh thread [#152509](https://github.com/elastic/elasticsearch/pull/152509) (issue: [#97280](https://github.com/elastic/elasticsearch/issues/97280))
* Return a 400 (Bad Request) for invalid tokens in a `script` query [#152476](https://github.com/elastic/elasticsearch/pull/152476)
* Trip request breaker on big completion suggest size/shardSize [#152552](https://github.com/elastic/elasticsearch/pull/152552)
* Trivial hardening of data URI validation [#152664](https://github.com/elastic/elasticsearch/pull/152664)

Snapshot/Restore:
* Fix snapshot creation on CIFS shares in case of access denied exception [#153219](https://github.com/elastic/elasticsearch/pull/153219) (issue: [#152053](https://github.com/elastic/elasticsearch/issues/152053))

TSDB:
* Ignore OTLP number data points without a value [#152733](https://github.com/elastic/elasticsearch/pull/152733)

Transform:
* Tighten retry startup logic [#152803](https://github.com/elastic/elasticsearch/pull/152803)



## 9.3.8 [elasticsearch-9.3.8-release-notes]

### Highlights [elasticsearch-9.3.8-highlights]

::::{dropdown} Security advisory
The 9.3.8 release contains fixes for potential security vulnerabilities. Please see our [security advisory](https://discuss.elastic.co/c/announcements/security-announcements/31) for more details.
::::

### Features and enhancements [elasticsearch-9.3.8-features-enhancements]

Authentication:
* Upgrade OpenTelemetry in ms-graph-authz [#151968](https://github.com/elastic/elasticsearch/pull/151968)

ES|QL:
* Implement watchdog timeout for `GROK` [#152851](https://github.com/elastic/elasticsearch/pull/152851)

Inference:
* Update the commons-text library version to match commons.lang3 [#152092](https://github.com/elastic/elasticsearch/pull/152092)

Infra/Core:
* Upgrade Jackson [#152163](https://github.com/elastic/elasticsearch/pull/152163)

Machine Learning:
* Better messaging regarding OOM process termination [#2841](https://github.com/elastic/ml-cpp/pull/2841)
* Improve adherence to memory limits for the bucket gatherer [#2848](https://github.com/elastic/ml-cpp/pull/2848)
* Report the actual memory usage of the autodetect process [#2846](https://github.com/elastic/ml-cpp/pull/2846)
* Restrict file system access for pytorch models [#2851](https://github.com/elastic/ml-cpp/pull/2851)
* Update the PyTorch library to version 2.7.1 [#2863](https://github.com/elastic/ml-cpp/pull/2863)


### Fixes [elasticsearch-9.3.8-fixes]

Aggregations:
* Avoid out-of-memory errors by accounting for memory during the cardinality aggregation reduction phase [#152773](https://github.com/elastic/elasticsearch/pull/152773) (issue: [#150290](https://github.com/elastic/elasticsearch/issues/150290))
* Fix non-monotonic T-Digest centroids caused by floating-point errors [#151979](https://github.com/elastic/elasticsearch/pull/151979)
* Fix null pointer exception when aggregation parameter scripts return null [#152152](https://github.com/elastic/elasticsearch/pull/152152) (issue: [#136639](https://github.com/elastic/elasticsearch/issues/136639))

Authorization:
* Fix data stream privilege checking [#148179](https://github.com/elastic/elasticsearch/pull/148179)
* Improve authorization for the simulate bulk action [#152148](https://github.com/elastic/elasticsearch/pull/152148)

ES|QL:
* Avoid dense run-length allocation in HyperLogLog [#152035](https://github.com/elastic/elasticsearch/pull/152035)

Geo:
* Fix infinite loop in `GeoLineDecomposer` dateline crossing checks [#152096](https://github.com/elastic/elasticsearch/pull/152096) (issue: [#152066](https://github.com/elastic/elasticsearch/issues/152066))

Inference:
* Translate `tools` and `tool_choice` to Anthropic format for Google Model Garden Anthropic chat completion [#152427](https://github.com/elastic/elasticsearch/pull/152427)

Ingest Node:
* Include ingest metadata in self-reference checks [#152932](https://github.com/elastic/elasticsearch/pull/152932)

Machine Learning:
* Automatically repair ML anomaly results aliases pointing at a .reindexed-v7 index [#147688](https://github.com/elastic/elasticsearch/pull/147688) (issue: [#147686](https://github.com/elastic/elasticsearch/issues/147686))
* Extend the anomaly detection results template for reindexed indices and generalize healing beyond `job_id` mapping [#153755](https://github.com/elastic/elasticsearch/pull/153755) (issue: [#147686](https://github.com/elastic/elasticsearch/issues/147686))
* Fix ML jobs stuck in starting state on Serverless trial projects [#150362](https://github.com/elastic/elasticsearch/pull/150362)
* Roll reindexed ML state indices in daily maintenance [#149555](https://github.com/elastic/elasticsearch/pull/149555)

Search:
* Add defensive protections when parsing `query_string` [#152385](https://github.com/elastic/elasticsearch/pull/152385)
* Apply search timeout to the DFS phase query rewrite [#153479](https://github.com/elastic/elasticsearch/pull/153479)
* Apply search timeout to the query rewrite step [#153082](https://github.com/elastic/elasticsearch/pull/153082) (issue: [#104187](https://github.com/elastic/elasticsearch/issues/104187))
* Fork `ensureShardSearchActive` callbacks off the refresh thread [#152509](https://github.com/elastic/elasticsearch/pull/152509) (issue: [#97280](https://github.com/elastic/elasticsearch/issues/97280))
* Return a 400 (Bad Request) for invalid tokens in a `script` query [#152476](https://github.com/elastic/elasticsearch/pull/152476)
* Trip request breaker on large completion suggest size/shardSize [#152552](https://github.com/elastic/elasticsearch/pull/152552)

Snapshot/Restore:
* Fix snapshot creation on CIFS shares when an access-denied exception occurs [#153219](https://github.com/elastic/elasticsearch/pull/153219) (issue: [#152053](https://github.com/elastic/elasticsearch/issues/152053))

TSDB:
* Ignore OTLP number data points without a value [#152733](https://github.com/elastic/elasticsearch/pull/152733)

Transform:
* Tighten retry startup logic [#152803](https://github.com/elastic/elasticsearch/pull/152803)



## 9.3.7 [elasticsearch-9.3.7-release-notes]

### Features and enhancements [elasticsearch-9.3.7-features-enhancements]

Inference:
* [Inference] Add requires org.apache.commons.lang3 to module-info [#151794](https://github.com/elastic/elasticsearch/pull/151794)

Machine Learning:
* Better messaging regarding OOM process termination [#2841](https://github.com/elastic/ml-cpp/pull/2841)
* Improve adherence to memory limits for the bucket gatherer [#2848](https://github.com/elastic/ml-cpp/pull/2848)
* Report the actual memory usage of the autodetect process [#2846](https://github.com/elastic/ml-cpp/pull/2846)
* Restrict file system access for pytorch models [#2851](https://github.com/elastic/ml-cpp/pull/2851)
* Update the PyTorch library to version 2.7.1 [#2863](https://github.com/elastic/ml-cpp/pull/2863)


### Fixes [elasticsearch-9.3.7-fixes]

ES|QL:
* Resolve surrogates in union type field resolution before plan serialization [#151633](https://github.com/elastic/elasticsearch/pull/151633) (issue: [#151475](https://github.com/elastic/elasticsearch/issues/151475))

Infra/Core:
* Pass through `includeSourceInError` [#142335](https://github.com/elastic/elasticsearch/pull/142335)

Machine Learning:
* Fix bug causing incorrect error on force deleting already deleted model [#107188](https://github.com/elastic/elasticsearch/pull/107188) (issue: [#105420](https://github.com/elastic/elasticsearch/issues/105420))
* Revert "[ML] Add extra validation in `trained_model` creation" [#152000](https://github.com/elastic/elasticsearch/pull/152000)



## 9.4.3 [elasticsearch-9.4.3-release-notes]

### Features and enhancements [elasticsearch-9.4.3-features-enhancements]

ES|QL:
* Add filter capture for ESQL query [#149535](https://github.com/elastic/elasticsearch/pull/149535)
* Upgrade Apache Iceberg to 1.10.2 [#151664](https://github.com/elastic/elasticsearch/pull/151664)

Inference:
* [Inference] Add requires org.apache.commons.lang3 to module-info [#151794](https://github.com/elastic/elasticsearch/pull/151794)

Infra/Logging:
* Add query filter logging to SQL and EQL queries [#150127](https://github.com/elastic/elasticsearch/pull/150127)

Machine Learning:
* Add EuroBERT and Jina v5 ops to graph validation allowlist [#3015](https://github.com/elastic/ml-cpp/pull/3015)
* Better error handling regarding quantiles state documents [#2894](https://github.com/elastic/ml-cpp/pull/2894)
* Better handling of invalid JSON state documents [#2895](https://github.com/elastic/ml-cpp/pull/2895)
* Better messaging regarding OOM process termination [#2841](https://github.com/elastic/ml-cpp/pull/2841)
* Downgrade log severity for a batch of recoverable errors [#2889](https://github.com/elastic/ml-cpp/pull/2889)
* Harden pytorch_inference with TorchScript model graph validation [#3008](https://github.com/elastic/ml-cpp/pull/3008) (issue: [#2890](https://github.com/elastic/ml-cpp/issues/2890))
* Improve adherence to memory limits for the bucket gatherer [#2848](https://github.com/elastic/ml-cpp/pull/2848)
* Report the actual memory usage of the autodetect process [#2846](https://github.com/elastic/ml-cpp/pull/2846)
* Restrict file system access for pytorch models [#2851](https://github.com/elastic/ml-cpp/pull/2851)
* Update the PyTorch library to version 2.7.1 [#2863](https://github.com/elastic/ml-cpp/pull/2863)


### Fixes [elasticsearch-9.4.3-fixes]

Aggregations:
* Fix AVLTreeDigest CDF monotonicity for penultimate centroid [#151181](https://github.com/elastic/elasticsearch/pull/151181) (issue: [#151012](https://github.com/elastic/elasticsearch/issues/151012))
* Fix non-monotonic T-Digest centroids caused by floating-point errors [#151979](https://github.com/elastic/elasticsearch/pull/151979)

ES|QL:
* Avoid long overflows on AVG by casting to double [#148519](https://github.com/elastic/elasticsearch/pull/148519) (issue: [#99575](https://github.com/elastic/elasticsearch/issues/99575))
* Carry over synthetic attributes from conversions to the `Project` above `UnionAll` [#149775](https://github.com/elastic/elasticsearch/pull/149775) (issue: [#149509](https://github.com/elastic/elasticsearch/issues/149509))
* Fix `ValuesReader` assertion error [#149683](https://github.com/elastic/elasticsearch/pull/149683)
* Fix subquery/fork with inline stats pruning [#149783](https://github.com/elastic/elasticsearch/pull/149783) (issue: [#149589](https://github.com/elastic/elasticsearch/issues/149589))
* Fix wildcard view resolution losing duplicate copies [#149418](https://github.com/elastic/elasticsearch/pull/149418) (issue: [#149416](https://github.com/elastic/elasticsearch/issues/149416))
* Make subquery with counter type not present in all branches behave more consistently [#150704](https://github.com/elastic/elasticsearch/pull/150704) (issues: [#150640](https://github.com/elastic/elasticsearch/issues/150640), [#150641](https://github.com/elastic/elasticsearch/issues/150641), [#150644](https://github.com/elastic/elasticsearch/issues/150644), [#150645](https://github.com/elastic/elasticsearch/issues/150645))
* Resolve surrogates in union type field resolution before plan serialization [#151633](https://github.com/elastic/elasticsearch/pull/151633) (issue: [#151475](https://github.com/elastic/elasticsearch/issues/151475))

Infra/Core:
* Pass through `includeSourceInError` [#142335](https://github.com/elastic/elasticsearch/pull/142335)

Machine Learning:
* Fix bug causing incorrect error on force deleting already deleted model [#107188](https://github.com/elastic/elasticsearch/pull/107188) (issue: [#105420](https://github.com/elastic/elasticsearch/issues/105420))
* Fix flaky CIoManagerTest/testFileIoGood test [#3017](https://github.com/elastic/ml-cpp/pull/3017)
* Revert "[ML] Add extra validation in `trained_model` creation" [#152000](https://github.com/elastic/elasticsearch/pull/152000)

Mapping:
* Don't allow runtime fields to shadow fields used in index sort [#150636](https://github.com/elastic/elasticsearch/pull/150636) (issue: [#149500](https://github.com/elastic/elasticsearch/issues/149500))

Reindex:
* Fix division of `max_docs` between slices in reindex [#150808](https://github.com/elastic/elasticsearch/pull/150808)

SQL:
* Fix CLI tests failures due to unconsumed output [#145967](https://github.com/elastic/elasticsearch/pull/145967) (issues: [#143646](https://github.com/elastic/elasticsearch/issues/143646), [#143645](https://github.com/elastic/elasticsearch/issues/143645))

Search:
* Guard against null zeroTermsQuery in cross_fields multi_match [#149935](https://github.com/elastic/elasticsearch/pull/149935) (issue: [#149934](https://github.com/elastic/elasticsearch/issues/149934))
* Ids Query: Throw `IllegalArgumentException` [#151234](https://github.com/elastic/elasticsearch/pull/151234) (issue: [#150305](https://github.com/elastic/elasticsearch/issues/150305))

Security:
* Run remote child task cancellation as system user [#150560](https://github.com/elastic/elasticsearch/pull/150560)

TSDB:
* Fix prefix escape for synthetic id [#150433](https://github.com/elastic/elasticsearch/pull/150433) (issue: [#150389](https://github.com/elastic/elasticsearch/issues/150389))

Vector Search:
* Fix GPU SQ format name to match CPU equivalent [#149512](https://github.com/elastic/elasticsearch/pull/149512) (issue: [#148975](https://github.com/elastic/elasticsearch/issues/148975))



## 9.3.6 [elasticsearch-9.3.6-release-notes]

### Features and enhancements [elasticsearch-9.3.6-features-enhancements]

Authorization:
* Update the built-in `kibana_system` role to grant `manage`, `create_index`, `read`, `index`, `write`, and `delete` privileges on the `axonius.alert_finding` and `axonius.incident` indices, replacing the previous `axonius.alert_and_incident` index [#149797](https://github.com/elastic/elasticsearch/pull/149797)

Data streams:
* [otel-data] Explicitly map `http.response.status_code` as long [#149631](https://github.com/elastic/elasticsearch/pull/149631)

Inference:
* Upgrade commons-lang3 version for the inference plugin [#150242](https://github.com/elastic/elasticsearch/pull/150242)

Machine Learning:
* Better messaging regarding OOM process termination [#2841](https://github.com/elastic/ml-cpp/pull/2841)
* Improve adherence to memory limits for the bucket gatherer [#2848](https://github.com/elastic/ml-cpp/pull/2848)
* Report the actual memory usage of the autodetect process [#2846](https://github.com/elastic/ml-cpp/pull/2846)
* Restrict file system access for pytorch models [#2851](https://github.com/elastic/ml-cpp/pull/2851)
* Update the PyTorch library to version 2.7.1 [#2863](https://github.com/elastic/ml-cpp/pull/2863)

Network:
* Upgrade netty to 4.1.135.Final [#151099](https://github.com/elastic/elasticsearch/pull/151099)

Security:
* Optimize literal action automaton builds [#151093](https://github.com/elastic/elasticsearch/pull/151093) (issues: [#123872](https://github.com/elastic/elasticsearch/issues/123872), [#105723](https://github.com/elastic/elasticsearch/issues/105723))


### Fixes [elasticsearch-9.3.6-fixes]

Analysis:
* Fix Nynorsk stemmer `UnsupportedOperationException`. The `light_nynorsk` and `minimal_nynorsk` stemmers no longer fail with an HTTP 500 error during index creation due to passing an immutable map to Lucene's analysis factory. [#150345](https://github.com/elastic/elasticsearch/pull/150345)

Authentication:
* Move SAML metadata resolution to background thread [#144381](https://github.com/elastic/elasticsearch/pull/144381) (issue: [#138031](https://github.com/elastic/elasticsearch/issues/138031))

ES|QL:
* Catch `StackOverflowError` in deeply nested RLIKE patterns [#150238](https://github.com/elastic/elasticsearch/pull/150238) (issue: [#149838](https://github.com/elastic/elasticsearch/issues/149838))
* Enforce limit for max nested functions [#149971](https://github.com/elastic/elasticsearch/pull/149971)
* Fix wrong warning in expressions with unrolled multivalues [#145968](https://github.com/elastic/elasticsearch/pull/145968)
* [ESQL] Refactor Greatest and Least functions to use evaluator map [#128429](https://github.com/elastic/elasticsearch/pull/128429) (issue: [#114036](https://github.com/elastic/elasticsearch/issues/114036))

ILM:
* Truncate error for ILM's `step_info` instead of string [#150413](https://github.com/elastic/elasticsearch/pull/150413)

Inference:
* Validate inference embedding model before checking for existing uses [#150150](https://github.com/elastic/elasticsearch/pull/150150) (issues: [#147062](https://github.com/elastic/elasticsearch/issues/147062), [#150084](https://github.com/elastic/elasticsearch/issues/150084))
* When a streaming inference request is canceled, immediately release apache client networking resources [#149987](https://github.com/elastic/elasticsearch/pull/149987)
* [Inference API] Fix Streaming publisher shutdown race condition [#150789](https://github.com/elastic/elasticsearch/pull/150789) (issue: [#150742](https://github.com/elastic/elasticsearch/issues/150742))

Infra/Core:
* Don't apply time zones to epoch-based timestamps [#148663](https://github.com/elastic/elasticsearch/pull/148663)
* Filter `_source` field names by code point [#151146](https://github.com/elastic/elasticsearch/pull/151146)
* Fix OS stats for cgroup paths containing colons [#151095](https://github.com/elastic/elasticsearch/pull/151095)

Machine Learning:
* Add extra validation in `trained_model` creation [#150227](https://github.com/elastic/elasticsearch/pull/150227)

Query Languages:
* EQL/SQL: Enforce max expression depth checks [#150003](https://github.com/elastic/elasticsearch/pull/150003)

Search:
* Add IT covering search during rolling restart [#149667](https://github.com/elastic/elasticsearch/pull/149667) (issue: [#86927](https://github.com/elastic/elasticsearch/issues/86927))

Security:
* Make Automatons wildcard code-point aware [#151143](https://github.com/elastic/elasticsearch/pull/151143)

TSDB:
* Fix OTLP histogram handling for single-count histograms without bucket boundaries [#151411](https://github.com/elastic/elasticsearch/pull/151411)

Transform:
* Honor `ClusterHealth` timeout when waiting for transform internal index shards [#149462](https://github.com/elastic/elasticsearch/pull/149462) (issue: [#149400](https://github.com/elastic/elasticsearch/issues/149400))



## 9.4.2 [elasticsearch-9.4.2-release-notes]

### Features and enhancements [elasticsearch-9.4.2-features-enhancements]

Infra/Logging:
* Upgrade to log4j 2.26.0 [#132166](https://github.com/elastic/elasticsearch/pull/132166) (issue: [#132035](https://github.com/elastic/elasticsearch/issues/132035))

Machine Learning:
* Add EuroBERT and Jina v5 ops to graph validation allowlist [#3015](https://github.com/elastic/ml-cpp/pull/3015)
* Better error handling regarding quantiles state documents [#2894](https://github.com/elastic/ml-cpp/pull/2894)
* Better handling of invalid JSON state documents [#2895](https://github.com/elastic/ml-cpp/pull/2895)
* Better messaging regarding OOM process termination [#2841](https://github.com/elastic/ml-cpp/pull/2841)
* Downgrade log severity for a batch of recoverable errors [#2889](https://github.com/elastic/ml-cpp/pull/2889)
* Harden pytorch_inference with TorchScript model graph validation [#3008](https://github.com/elastic/ml-cpp/pull/3008) (issue: [#2890](https://github.com/elastic/ml-cpp/issues/2890))
* Improve adherence to memory limits for the bucket gatherer [#2848](https://github.com/elastic/ml-cpp/pull/2848)
* Report the actual memory usage of the autodetect process [#2846](https://github.com/elastic/ml-cpp/pull/2846)
* Restrict file system access for pytorch models [#2851](https://github.com/elastic/ml-cpp/pull/2851)
* Update the PyTorch library to version 2.7.1 [#2863](https://github.com/elastic/ml-cpp/pull/2863)

Search:
* Add logging tracking to _xpack/usage [#148087](https://github.com/elastic/elasticsearch/pull/148087)


### Fixes [elasticsearch-9.4.2-fixes]

Aggregations:
* Aggs: Account aggs uncompressed size on coordinator reduction [#148885](https://github.com/elastic/elasticsearch/pull/148885) (issue: [#147190](https://github.com/elastic/elasticsearch/issues/147190))
* Aggs: Fix auto_date_histogram/date_histogram inside a global agg [#147427](https://github.com/elastic/elasticsearch/pull/147427) (issue: [#92570](https://github.com/elastic/elasticsearch/issues/92570))
* Fix `ArrayIndexOutOfBoundsException` in `date_histogram` with `hard_bounds` outside data [#148765](https://github.com/elastic/elasticsearch/pull/148765) (issue: [#148763](https://github.com/elastic/elasticsearch/issues/148763))

CCR:
* Fix CCR follow to handle `indexing_complete` race [#145304](https://github.com/elastic/elasticsearch/pull/145304)

Distributed:
* Fix `FsBlobContainer.moveBlobAtomic` fallback on CIFS filesystems [#148777](https://github.com/elastic/elasticsearch/pull/148777) (issue: [#148811](https://github.com/elastic/elasticsearch/issues/148811))

ES|QL:
* Disallow casting to snapshot-only type [#148813](https://github.com/elastic/elasticsearch/pull/148813) (issue: [#147867](https://github.com/elastic/elasticsearch/issues/147867))
* Fix "optimized incorrectly" error from project reorder [#149053](https://github.com/elastic/elasticsearch/pull/149053) (issue: [#148612](https://github.com/elastic/elasticsearch/issues/148612))
* Fix ArrayIndexOutOfBoundsException in centroid grouping evaluateFinal [#148815](https://github.com/elastic/elasticsearch/pull/148815) (issue: [#141318](https://github.com/elastic/elasticsearch/issues/141318))
* Fix FROM *_logs index name validation [#149395](https://github.com/elastic/elasticsearch/pull/149395) (issue: [#146073](https://github.com/elastic/elasticsearch/issues/146073))
* Fix `InvalidMappedField` equals/hashCode and lazy error message [#146117](https://github.com/elastic/elasticsearch/pull/146117) (issue: [#145907](https://github.com/elastic/elasticsearch/issues/145907))
* Fix errors in blockloaders when filtering nulls on histograms [#148983](https://github.com/elastic/elasticsearch/pull/148983) (issue: [#147854](https://github.com/elastic/elasticsearch/issues/147854))
* Lucene `TermsEnum` and `PostingsEnum` may only be used from acquiring thread [#149297](https://github.com/elastic/elasticsearch/pull/149297)
* Node-reduce driver should not release search contexts on failure [#145960](https://github.com/elastic/elasticsearch/pull/145960) (issue: [#145509](https://github.com/elastic/elasticsearch/issues/145509))
* Normalize `_timeseries` to JSON for stored source [#148716](https://github.com/elastic/elasticsearch/pull/148716) (issue: [#148414](https://github.com/elastic/elasticsearch/issues/148414))
* Use search threadpool for coordination in ES|QL [#149034](https://github.com/elastic/elasticsearch/pull/149034)

Inference:
* Honor task settings for Amazon Bedrock and Google Vertex chat completion [#149268](https://github.com/elastic/elasticsearch/pull/149268) (issue: [#148792](https://github.com/elastic/elasticsearch/issues/148792))
* [Inference API] Fix NPE for Inference usage when referencing a embedding task type [#149636](https://github.com/elastic/elasticsearch/pull/149636)
* [Inference API] Fixing potential NPE if `InferenceContext` is null [#148921](https://github.com/elastic/elasticsearch/pull/148921)
* [Inference API] Use image/jpeg instead of image/jpg for inference validation MIME type [#148793](https://github.com/elastic/elasticsearch/pull/148793)

Infra/Core:
* Pin server-launcher native -march to x86-64-v2 [#148542](https://github.com/elastic/elasticsearch/pull/148542) (issue: [#148326](https://github.com/elastic/elasticsearch/issues/148326))
* Use `toTruncatedString` in chunked objects `toString` [#147860](https://github.com/elastic/elasticsearch/pull/147860) (issue: [#143694](https://github.com/elastic/elasticsearch/issues/143694))

Infra/Logging:
* Monitor exceptions in processing queries and log them as failures [#148362](https://github.com/elastic/elasticsearch/pull/148362)

Machine Learning:
* Fix flaky CIoManagerTest/testFileIoGood test [#3017](https://github.com/elastic/ml-cpp/pull/3017)

PromQL:
* Default PromQL index to metrics-* [#148489](https://github.com/elastic/elasticsearch/pull/148489)
* Default Prometheus discovery APIs to metrics-* [#148770](https://github.com/elastic/elasticsearch/pull/148770)

SQL:
* Fix REPLACE with empty pattern [#148616](https://github.com/elastic/elasticsearch/pull/148616)

Search:
* Default `exclude_inference_fields` to `exclude_vectors` at REST [#148527](https://github.com/elastic/elasticsearch/pull/148527) (issue: [#146425](https://github.com/elastic/elasticsearch/issues/146425))
* Fix UOE in CanMatch empty-shards skipped-by-cluster map [#148754](https://github.com/elastic/elasticsearch/pull/148754)
* Fix synonym reloads not propagating through AnalyzerWrapper subclasses [#147695](https://github.com/elastic/elasticsearch/pull/147695) (issue: [#146914](https://github.com/elastic/elasticsearch/issues/146914))
* Pass `CircuitBreakingException` through `SearchExecutionContext#toQuery` [#148607](https://github.com/elastic/elasticsearch/pull/148607)
* Update `RuleQueryBuilder` to eagerly rewrite organic query [#149323](https://github.com/elastic/elasticsearch/pull/149323) (issue: [#146106](https://github.com/elastic/elasticsearch/issues/146106))

Transform:
* Only run next search once [#148268](https://github.com/elastic/elasticsearch/pull/148268) (issue: [#147716](https://github.com/elastic/elasticsearch/issues/147716))
* Propagate deprecation warnings [#147934](https://github.com/elastic/elasticsearch/pull/147934) (issues: [#82935](https://github.com/elastic/elasticsearch/issues/82935), [#82936](https://github.com/elastic/elasticsearch/issues/82936))

Vector Search:
* Fix gpu close resource ordering [#149054](https://github.com/elastic/elasticsearch/pull/149054)
* GPU codec: fall back to CPU graph build on flush when GPU is busy [#149373](https://github.com/elastic/elasticsearch/pull/149373)



## 9.3.5 [elasticsearch-9.3.5-release-notes]

### Features and enhancements [elasticsearch-9.3.5-features-enhancements]

Infra/Logging:
* Upgrade to log4j 2.26.0 [#132166](https://github.com/elastic/elasticsearch/pull/132166) (issue: [#132035](https://github.com/elastic/elasticsearch/issues/132035))

Machine Learning:
* Better messaging regarding OOM process termination [#2841](https://github.com/elastic/ml-cpp/pull/2841)
* Improve adherence to memory limits for the bucket gatherer [#2848](https://github.com/elastic/ml-cpp/pull/2848)
* Report the actual memory usage of the autodetect process [#2846](https://github.com/elastic/ml-cpp/pull/2846)
* Restrict file system access for pytorch models [#2851](https://github.com/elastic/ml-cpp/pull/2851)
* Update the PyTorch library to version 2.7.1 [#2863](https://github.com/elastic/ml-cpp/pull/2863)

Packaging:
* Bump bundled JDK to Java 26.0.1 [#147424](https://github.com/elastic/elasticsearch/pull/147424)

Search:
* Add logging tracking to _xpack/usage [#148087](https://github.com/elastic/elasticsearch/pull/148087)

Security:
* Update elastic-apm-agent-java8 to 1.55.6 [#148271](https://github.com/elastic/elasticsearch/pull/148271)


### Fixes [elasticsearch-9.3.5-fixes]

Aggregations:
* Aggs: Account aggs uncompressed size on coordinator reduction [#148885](https://github.com/elastic/elasticsearch/pull/148885) (issue: [#147190](https://github.com/elastic/elasticsearch/issues/147190))
* Aggs: Fix auto_date_histogram/date_histogram inside a global agg [#147427](https://github.com/elastic/elasticsearch/pull/147427) (issue: [#92570](https://github.com/elastic/elasticsearch/issues/92570))
* Fix `ArrayIndexOutOfBoundsException` in `date_histogram` with `hard_bounds` outside data [#148765](https://github.com/elastic/elasticsearch/pull/148765) (issue: [#148763](https://github.com/elastic/elasticsearch/issues/148763))

CCR:
* Fix CCR follow to handle `indexing_complete` race [#145304](https://github.com/elastic/elasticsearch/pull/145304)

Data streams:
* Update failure store redirect logic to exclude backpressure exceptions [#148154](https://github.com/elastic/elasticsearch/pull/148154)

Distributed:
* Fix `FsBlobContainer.moveBlobAtomic` fallback on CIFS filesystems [#148777](https://github.com/elastic/elasticsearch/pull/148777) (issue: [#148811](https://github.com/elastic/elasticsearch/issues/148811))
* Fix race in FsBlobContainer.moveBlobAtomic by replacing move op with hard link [#147405](https://github.com/elastic/elasticsearch/pull/147405) (issue: [#147171](https://github.com/elastic/elasticsearch/issues/147171))

EQL:
* Fix management of PIT close failures after successful query [#146634](https://github.com/elastic/elasticsearch/pull/146634) (issues: [#146263](https://github.com/elastic/elasticsearch/issues/146263), [#146187](https://github.com/elastic/elasticsearch/issues/146187))

ES|QL:
* Disallow empty lists in named params, only [#147748](https://github.com/elastic/elasticsearch/pull/147748) (issue: [#147448](https://github.com/elastic/elasticsearch/issues/147448))
* Do not enable doc-partitioning for count [#143544](https://github.com/elastic/elasticsearch/pull/143544) (issue: [#134512](https://github.com/elastic/elasticsearch/issues/134512))
* Fix ArrayIndexOutOfBoundsException in centroid grouping evaluateFinal [#148815](https://github.com/elastic/elasticsearch/pull/148815) (issue: [#141318](https://github.com/elastic/elasticsearch/issues/141318))
* Fix FROM *_logs index name validation [#149395](https://github.com/elastic/elasticsearch/pull/149395) (issue: [#146073](https://github.com/elastic/elasticsearch/issues/146073))
* Fix `_index` LIKE with ? wildcard [#147462](https://github.com/elastic/elasticsearch/pull/147462) (issue: [#146364](https://github.com/elastic/elasticsearch/issues/146364))
* Fix deriv aggregation function intermediate state [#146160](https://github.com/elastic/elasticsearch/pull/146160) (issue: [#141305](https://github.com/elastic/elasticsearch/issues/141305))
* Fix errors in blockloaders when filtering nulls on histograms [#148983](https://github.com/elastic/elasticsearch/pull/148983) (issue: [#147854](https://github.com/elastic/elasticsearch/issues/147854))
* Fix nullify under join and enrich [#145743](https://github.com/elastic/elasticsearch/pull/145743) (issue: [#141827](https://github.com/elastic/elasticsearch/issues/141827))
* Node-reduce driver should not release search contexts on failure [#145960](https://github.com/elastic/elasticsearch/pull/145960) (issue: [#145509](https://github.com/elastic/elasticsearch/issues/145509))
* Normalize `_timeseries` to JSON for stored source [#148716](https://github.com/elastic/elasticsearch/pull/148716) (issue: [#148414](https://github.com/elastic/elasticsearch/issues/148414))
* Report correct location for SET errors [#147582](https://github.com/elastic/elasticsearch/pull/147582) (issue: [#145873](https://github.com/elastic/elasticsearch/issues/145873))
* Restore TEXT field size estimate for Enrich and `LookupJoin` [#147357](https://github.com/elastic/elasticsearch/pull/147357)
* Use search threadpool for coordination in ES|QL [#149034](https://github.com/elastic/elasticsearch/pull/149034)

Inference:
* Honor task settings for Amazon Bedrock and Google Vertex chat completion [#149268](https://github.com/elastic/elasticsearch/pull/149268) (issue: [#148792](https://github.com/elastic/elasticsearch/issues/148792))
* Implement `RerankingInferenceService` for Elastic service [#148365](https://github.com/elastic/elasticsearch/pull/148365)
* Make similarity required for `SageMaker` `ElasticTextEmbeddingPayload` [#146885](https://github.com/elastic/elasticsearch/pull/146885)
* [Inference API] Fix inference initialization thread exhaustion [#147063](https://github.com/elastic/elasticsearch/pull/147063)
* [Inference API] Fixing potential NPE if `InferenceContext` is null [#148921](https://github.com/elastic/elasticsearch/pull/148921)
* [Inference API] Use image/jpeg instead of image/jpg for inference validation MIME type [#148793](https://github.com/elastic/elasticsearch/pull/148793)

Infra/Core:
* Fix potential OOME on `SearchResponse#toString()` for extemely large responses [#147267](https://github.com/elastic/elasticsearch/pull/147267)
* Use `toTruncatedString` in chunked objects `toString` [#147860](https://github.com/elastic/elasticsearch/pull/147860) (issue: [#143694](https://github.com/elastic/elasticsearch/issues/143694))

Machine Learning:
* Preserve zero-allocation trained-model deployments in cluster state during ML-node shutdown rebalances [#146910](https://github.com/elastic/elasticsearch/pull/146910) (issue: [#146806](https://github.com/elastic/elasticsearch/issues/146806))

SQL:
* Fix REPLACE with empty pattern [#148616](https://github.com/elastic/elasticsearch/pull/148616)

Search:
* Async Search: Ensure cleanup is also done against aliases [#146356](https://github.com/elastic/elasticsearch/pull/146356) (issue: [#146184](https://github.com/elastic/elasticsearch/issues/146184))
* Default `exclude_inference_fields` to `exclude_vectors` at REST [#148527](https://github.com/elastic/elasticsearch/pull/148527) (issue: [#146425](https://github.com/elastic/elasticsearch/issues/146425))
* Fix: correctly serialise sparse field pruning options in mixed cluster scenarios [#147823](https://github.com/elastic/elasticsearch/pull/147823)
* Pass `CircuitBreakingException` through `SearchExecutionContext#toQuery` [#148607](https://github.com/elastic/elasticsearch/pull/148607)
* Update `RuleQueryBuilder` to eagerly rewrite organic query [#149323](https://github.com/elastic/elasticsearch/pull/149323) (issue: [#146106](https://github.com/elastic/elasticsearch/issues/146106))

Transform:
* Exclude clusters in license check [#143146](https://github.com/elastic/elasticsearch/pull/143146) (issues: [#114514](https://github.com/elastic/elasticsearch/issues/114514), [#114509](https://github.com/elastic/elasticsearch/issues/114509))
* Only run next search once [#148268](https://github.com/elastic/elasticsearch/pull/148268) (issue: [#147716](https://github.com/elastic/elasticsearch/issues/147716))
* Propagate deprecation warnings [#147934](https://github.com/elastic/elasticsearch/pull/147934) (issues: [#82935](https://github.com/elastic/elasticsearch/issues/82935), [#82936](https://github.com/elastic/elasticsearch/issues/82936))

Vector Search:
* Fix gpu close resource ordering [#149054](https://github.com/elastic/elasticsearch/pull/149054)
* Fix integer overflow in CuVSResourceManager.estimateNNDescentMemory [#147559](https://github.com/elastic/elasticsearch/pull/147559)
* GPU codec: fall back to CPU graph build on flush when GPU is busy [#149373](https://github.com/elastic/elasticsearch/pull/149373)

Watcher:
* Clear watch schedules when starting trigger engine [#145325](https://github.com/elastic/elasticsearch/pull/145325) (issues: [#137562](https://github.com/elastic/elasticsearch/issues/137562), [#131964](https://github.com/elastic/elasticsearch/issues/131964))
* Fix race in `TickerScheduleTriggerEngine` by checking watcher to node allocation [#147678](https://github.com/elastic/elasticsearch/pull/147678) (issue: [#146874](https://github.com/elastic/elasticsearch/issues/146874))



## 9.4.1 [elasticsearch-9.4.1-release-notes]

### Features and enhancements [elasticsearch-9.4.1-features-enhancements]

Machine Learning:
* Add EuroBERT and Jina v5 ops to graph validation allowlist [#3015](https://github.com/elastic/ml-cpp/pull/3015)
* Better error handling regarding quantiles state documents [#2894](https://github.com/elastic/ml-cpp/pull/2894)
* Better handling of invalid JSON state documents [#2895](https://github.com/elastic/ml-cpp/pull/2895)
* Better messaging regarding OOM process termination [#2841](https://github.com/elastic/ml-cpp/pull/2841)
* Downgrade log severity for a batch of recoverable errors [#2889](https://github.com/elastic/ml-cpp/pull/2889)
* Harden pytorch_inference with TorchScript model graph validation [#3008](https://github.com/elastic/ml-cpp/pull/3008) (issue: [#2890](https://github.com/elastic/ml-cpp/issues/2890))
* Improve adherence to memory limits for the bucket gatherer [#2848](https://github.com/elastic/ml-cpp/pull/2848)
* Report the actual memory usage of the autodetect process [#2846](https://github.com/elastic/ml-cpp/pull/2846)
* Restrict file system access for pytorch models [#2851](https://github.com/elastic/ml-cpp/pull/2851)
* Update the PyTorch library to version 2.7.1 [#2863](https://github.com/elastic/ml-cpp/pull/2863)

Packaging:
* Bump bundled JDK to Java 26.0.1 [#147424](https://github.com/elastic/elasticsearch/pull/147424)
* Update bundled JDK to Java 26 [#146167](https://github.com/elastic/elasticsearch/pull/146167)

Security:
* Update elastic-apm-agent-java8 to 1.55.6 [#148271](https://github.com/elastic/elasticsearch/pull/148271)


### Fixes [elasticsearch-9.4.1-fixes]

Data streams:
* Update failure store redirect logic to exclude backpressure exceptions [#148154](https://github.com/elastic/elasticsearch/pull/148154)

ES|QL:
* Bugfix - Block Loader Pushdown + Union Types [#147940](https://github.com/elastic/elasticsearch/pull/147940)
* Disallow empty lists in named params, only [#147748](https://github.com/elastic/elasticsearch/pull/147748) (issue: [#147448](https://github.com/elastic/elasticsearch/issues/147448))
* ES|QL query approximation: enforce minimum number of sampled source rows [#147886](https://github.com/elastic/elasticsearch/pull/147886)

Inference:
* Implement `RerankingInferenceService` for Elastic service [#148365](https://github.com/elastic/elasticsearch/pull/148365)
* [Inference API] Fix inference initialization thread exhaustion [#147063](https://github.com/elastic/elasticsearch/pull/147063)

Machine Learning:
* Fix flaky CIoManagerTest/testFileIoGood test [#3017](https://github.com/elastic/ml-cpp/pull/3017)

Vector Search:
* [DiskBBQ] Check that precondition should not be overwritten on update [#148111](https://github.com/elastic/elasticsearch/pull/148111) (issue: [#148004](https://github.com/elastic/elasticsearch/issues/148004))

Watcher:
* Fix race in `TickerScheduleTriggerEngine` by checking watcher to node allocation [#147678](https://github.com/elastic/elasticsearch/pull/147678) (issue: [#146874](https://github.com/elastic/elasticsearch/issues/146874))



## 9.4.0 [elasticsearch-9.4.0-release-notes]

### Highlights [elasticsearch-9.4.0-highlights]

::::{dropdown} ES|QL Views support
ES|QL now supports Views: virtual indices whose fields are produced by an ES|QL query.
A view is referenced inside a `FROM` clause exactly like a regular index, alongside other indices, views, and wildcards.
Complex processing pipelines can be hidden behind a view, exposing a stable set of columns without requiring callers to know the underlying source structure.
A single query can combine multiple pre-processed data sources by listing several views in one `FROM` clause, with each view's pipeline running independently.
Common transformations such as renames, type conversions, derived fields, and aggregations can be defined once in a view and reused across many queries, dashboards, and alerts.
::::

::::{dropdown} Enable PromQL command in ES|QL
PromQL is now supported as a source command in ES|QL (Tech Preview). Users can now leverage their existing knowledge of PromQL
while benefiting from the powerful features and scalability of Elasticsearch. This enhancement expands the
versatility of ES|QL and makes it easier for users to integrate with Prometheus data sources.

The syntax is illustrated in the following example:

```esql
PROMQL index=k8s-downsampled start="2026-02-17T08:00:00Z" end="2026-02-17T09:00:00Z" step=30m avg_bytes=(avg(rate(network.total_bytes_in[30m])))
| SORT avg_bytes DESC, step;
```
::::

::::{dropdown} Discover time series metrics with ES|QL `METRICS_INFO`
ES|QL adds the `METRICS_INFO` command for queries that start with a time series (`TS`) source. It returns one row per
distinct metric, with columns such as `metric_name`, `data_stream`, `unit`, `metric_type`, `field_type`, and
`dimension_fields`, derived from time series metadata in the index. It unlocks inspecting which metrics exist and how they
are typed before you aggregate with `STATS`.

For example, list metrics sorted by name:

```esql
TS my_data_stream
| METRICS_INFO
| SORT metric_name
```

Or filter to counters only:

```esql
TS my_data_stream
| METRICS_INFO
| WHERE metric_type == "counter"
| SORT metric_name
```
::::

::::{dropdown} Implement Prometheus remote write indexing support
We're introducing a Prometheus-compatible `POST /_prometheus/api/v1/write` REST entrypoint that allows receiving data via
Prometheus remote write protocol (Tech Preview). Elasticsearch can now be used as a Prometheus storage backend, consuming data
sent in Prometheus native format.
::::

::::{dropdown} Inspect each time series with ES|QL `TS_INFO`
ES|QL adds the `TS_INFO` command for time series (`TS`) queries. It returns one row per metric and time series combination.
You get the same metadata columns as `METRICS_INFO`, plus a `dimensions` column with a JSON object of dimension keys and values for
that series. That unlocks inferring which labels apply to each series when exploring or validating
time series data.

For example:

```esql
TS my_data_stream
| TS_INFO
| SORT metric_name, dimensions
```
::::

::::{dropdown} Downsampling preserves the resets of counters when the `aggregate` sampling method is used.
Until Elasticsearch `9.3`, both downsampling methods (`aggregate` and `last_value`) used to store only the last value of a counter
in the downsampled document. This works great for the `last_value` method where we optimise for storage efficiency, but
it is not ideal for the `aggregate` method where we optimise for accuracy.

In Elasticsearch `9.4`, we change the way the (default) `aggregate` sampling method is working. We store the first encountered
value for a counter in the downsampled document and then we add auxiliary documents when we detect counter resets.
This enables the rate calculation to take the counter resets into account and produce more accurate results. This change
is backwards compatible.
::::

::::{dropdown} Time series aggregations support windows that are smaller than the time bucket
Time series aggregations in ES|QL are enhanced to support windows smaller than the time bucket.

```esql
TS metrics | STATS AVG(RATE(requests, 5m)) BY TBUCKET(10m), host
```

Previously, only window values that were equal or exact multiples of the time bucket were supported.
::::

::::{dropdown} Time series aggregations support windows that are not an exact multiple of the bucket
Time series aggregations in ES|QL are enhanced to support windows that are not an exact multiple of the time bucket.

```esql
TS metrics | STATS AVG(RATE(requests, 15m)) BY TBUCKET(10m), host
```

Previously, only window values that were exact multiples of the time bucket were supported.
::::

::::{dropdown} Upgrade DiskBBQ algorithm
This updates our diskbbq algorithm and format.

 - It now provides 3x or more better search performance on very restrictive filters (prefilters on centroids)
 - Provides a way to condition non iid vectors (expert API for now)
 - Gives more bit options (1, 2, 4, and 7 bits!)
 - More native code improvements for overall performance
::::

::::{dropdown} Synthetic IDs for indices in time-series mode
The `_id` field has a significant storage footprint in metrics applications, as it requires both storing and indexing
unique document identifiers that are rarely used for direct lookups. To alleviate this, we are introducing synthetic
IDs for indices in time-series mode. Instead of indexing the `_id` field, a Bloom filter is used for fast, lightweight
duplicate detection at ingest time. Lookups and operations that previously relied on `_id` are delegated to other
indexed fields on the document, such as timestamps, or dimension fields, preserving the same query and
retrieval functionality.

This offers up to 40% storage improvement for OTLP metrics and reduces the cpu overhead for segment merging due to the
lack of an inverted index for `_id` fields.
::::

::::{dropdown} Add Prometheus query_range endpoint
We're introducing a Prometheus-compatible /_prometheus/api/v1/query_range REST endpoint (Tech Preview) that:

 - Accepts the standard Prometheus range query parameters (query, start, end, step, optional index)
 - Translates the PromQL expression into an ES|QL PROMQL command and executes it via EsqlQueryAction
 - Converts the columnar ES|QL response into the Prometheus matrix JSON format and returns it to the caller
::::

::::{dropdown} Add Prometheus series REST endpoint
We're introducing a Prometheus-compatible `GET /_prometheus/api/v1/series` REST entrypoint that accepts Prometheus
series selectors and returns matching label sets (Tech Preview). This is typically used for auto-completion in web UIs.
::::

::::{dropdown} Counter rate aggregations use tsid prefixes to parallelize execution
The first bytes of a time series id (tsid) include a hash of the metric name(s) for each doc of a time-series index.
Counter rate evaluation leverages these bytes to assign tsids to workers inside the ES|QL compute engine. This
(a) improves parallelism by dividing work in a granular and uniform fashion, and (b) leads to dense, sequential
access patterns per time series that have been optimized to avoid copies between counter value decoding and rate calculations.

Rate execution performance thus improves substantially, with up to 5x faster query responses.
::::

::::{dropdown} Add Prometheus labels REST endpoint
We're introducing a Prometheus-compatible `GET /_prometheus/api/v1/labels` REST entrypoint for time series discovery and
label enumeration and introspection (Tech Preview). Web UIs can use this for label auto-completion.
::::

::::{dropdown} Add Prometheus instant query REST endpoint
We're introducing a Prometheus-compatible `GET /_prometheus/api/v1/query` REST endpoint that evaluates a PromQL
expression at a single point in time and returns vector results (Tech Preview). The instant query endpoint currently runs a
short range query under the hood and returns the last sample.
::::

::::{dropdown} Improve the supportability of `aggregate_metric_double` by ES|QL.
In Elasticsearch `9.4` we expand the supportability of `aggregate_metric_double` to include non-native operations in ES|QL,
such as `std_dev`, using the average. The average is calculated using the `sum` and `value_count` sub-fields.
The average was selected because in most cases it is a more representative signal compared to a single sub-field. Native
operations such as `max`, `min`, `sum`, `avg`, and `count` will be supported natively by the respective sub-fields.

For example, the following query is now supported where `network.eth0.tx` is a an `aggregate_metric_double`:
```esql
FROM k8s-downsampled
| STATS max = max(network.eth0.tx), std_dev = STD_DEV(network.eth0.tx) by pod
| sort pod
```
Response:

```
max:double | std_dev:double | pod:keyword
1060.0     | 275.6970067    | one
824.0      | 184.1213952    | three
1419.0     | 356.9865993    | two
```
::::

### Features and enhancements [elasticsearch-9.4.0-features-enhancements]

Aggregations:
* Bump heap usage limits for INLINE STATS [#144679](https://github.com/elastic/elasticsearch/pull/144679)

Analysis:
* Inject circuit breaker into forked `SynonymMapBuilder` [#144800](https://github.com/elastic/elasticsearch/pull/144800)
* Support custom rulesets in analysis-icu/icu-transform plugin [#143060](https://github.com/elastic/elasticsearch/pull/143060)

Authentication:
* Add Clone API Key endpoint [#142633](https://github.com/elastic/elasticsearch/pull/142633) (issue: [#59304](https://github.com/elastic/elasticsearch/issues/59304))

Authorization:
* Update View CRUD Actions to be Index Actions [#141570](https://github.com/elastic/elasticsearch/pull/141570)
* [Entity Store] Add permissions for Entity Store datastream [#145981](https://github.com/elastic/elasticsearch/pull/145981)

CCS:
* CPS and project routing support for templated searches [#139446](https://github.com/elastic/elasticsearch/pull/139446)

CRUD:
* Do not mark bulk indexing requests as retried after primary relocations [#142157](https://github.com/elastic/elasticsearch/pull/142157) (issue: [#141586](https://github.com/elastic/elasticsearch/issues/141586))

Codec:
* Add dynamic bloom filter sizing based on document count [#141342](https://github.com/elastic/elasticsearch/pull/141342)
* Add panama simd implementation of `contains` function for `BinaryDocValuesContainsTermQuery` [#143922](https://github.com/elastic/elasticsearch/pull/143922)
* Allow loading BYTE_LENGTH without decompressing Zstd byte ref blocks [#141322](https://github.com/elastic/elasticsearch/pull/141322)
* ES819 Binary doc values: compact doc offsets using bit packing [#142772](https://github.com/elastic/elasticsearch/pull/142772)
* Enable large blocks for binary doc values by default. This mainly affects fields of type wildcard, ignored source, values hitting ignore above threshold and ignore malformed numbers and dates. [#145216](https://github.com/elastic/elasticsearch/pull/145216)
* Fast `codePointCount` implementation for `BytesRef` [#140388](https://github.com/elastic/elasticsearch/pull/140388)
* Push contains binary doc values query down to es819 codec [#143898](https://github.com/elastic/elasticsearch/pull/143898)
* Rewrite `*substring*` wildcard queries to contains term queries for binary doc values keywords [#143433](https://github.com/elastic/elasticsearch/pull/143433)
* Track bloom filter disk usage in `IndexDiskUsageAnalyzer` [#142106](https://github.com/elastic/elasticsearch/pull/142106)
* Upgrade zstd to version 1.5.7 [#140530](https://github.com/elastic/elasticsearch/pull/140530)
* Use `DirectAccessInput` in `ZstdDecompressor` to avoid intermediate heap copy [#145658](https://github.com/elastic/elasticsearch/pull/145658)
* Use max instead of median for merged bloom filter size [#143302](https://github.com/elastic/elasticsearch/pull/143302)
* `CodePointCount` implementation using Panama vectors API [#140693](https://github.com/elastic/elasticsearch/pull/140693) (issue: [#140567](https://github.com/elastic/elasticsearch/issues/140567))

Data streams:
* Add 'logs.otel' and 'logs.ecs' stream types [#141564](https://github.com/elastic/elasticsearch/pull/141564) (issue: [#141040](https://github.com/elastic/elasticsearch/issues/141040))
* Ensure DLM only runs one general loop at a time [#143883](https://github.com/elastic/elasticsearch/pull/143883)
* Support Failure Stores in Cross Cluster Search [#139316](https://github.com/elastic/elasticsearch/pull/139316)

Distributed:
* Batch index creation [#144074](https://github.com/elastic/elasticsearch/pull/144074)
* Batch snapshot update tasks after external change [#142091](https://github.com/elastic/elasticsearch/pull/142091)
* Ensure that synthetic `_id` is usable after restarts/relocations [#138678](https://github.com/elastic/elasticsearch/pull/138678)
* Health reports GREEN when provisionally unassigned replica [#144773](https://github.com/elastic/elasticsearch/pull/144773)
* Increase the per-index limit for merges to half the CPUs [#141389](https://github.com/elastic/elasticsearch/pull/141389)
* Opt-in persistent task reassignment on node shutdown [#143306](https://github.com/elastic/elasticsearch/pull/143306)

Downsampling:
* Collect dimensions only once per tsid when downsampling [#145089](https://github.com/elastic/elasticsearch/pull/145089)
* Rate calculation for downsampled counters becomes aware of counter resets when the `aggregate` sampling method is used. [#143381](https://github.com/elastic/elasticsearch/pull/143381) (issue: [#136178](https://github.com/elastic/elasticsearch/issues/136178))
* Use the tdigest type and compression from TDigest in downsampling [#143247](https://github.com/elastic/elasticsearch/pull/143247)

ES|QL:
* Add APM telemetry for SET statement [#141719](https://github.com/elastic/elasticsearch/pull/141719)
* Add Arrow-native Block & Vector implementations [#142981](https://github.com/elastic/elasticsearch/pull/142981)
* Add CCS Remote Views Detection [#143384](https://github.com/elastic/elasticsearch/pull/143384)
* Add Connector SPI and gRPC/Arrow Flight module [#142667](https://github.com/elastic/elasticsearch/pull/142667)
* Add Google Cloud Storage data source plugin [#142563](https://github.com/elastic/elasticsearch/pull/142563)
* Add JSON_EXTRACT ES|QL scalar function [#142375](https://github.com/elastic/elasticsearch/pull/142375)
* Add LZ4, Snappy, and Brotli decompression codecs [#144688](https://github.com/elastic/elasticsearch/pull/144688)
* Add METRICS_INFO command [#141667](https://github.com/elastic/elasticsearch/pull/141667) (issue: [#139296](https://github.com/elastic/elasticsearch/issues/139296))
* Add MMR command for result diversification [#143867](https://github.com/elastic/elasticsearch/pull/143867)
* Add MV_UNION Function [#139664](https://github.com/elastic/elasticsearch/pull/139664)
* Add ORC predicate pushdown via `SearchArgument` [#144686](https://github.com/elastic/elasticsearch/pull/144686)
* Add Parquet filter pushdown with bloom filter, statistics, and dictionary row-group skipping [#144832](https://github.com/elastic/elasticsearch/pull/144832)
* Add TS_INFO information retrieval command [#142721](https://github.com/elastic/elasticsearch/pull/142721) (issue: [#139296](https://github.com/elastic/elasticsearch/issues/139296))
* Add Views Security Model [#141050](https://github.com/elastic/elasticsearch/pull/141050)
* Add Warning for Sort Under Lookup Join [#141482](https://github.com/elastic/elasticsearch/pull/141482) (issue: [#141483](https://github.com/elastic/elasticsearch/issues/141483))
* Add `FormatReadContext` to consolidate `FormatReader` API [#143928](https://github.com/elastic/elasticsearch/pull/143928)
* Add `IntRangeVector` for selected groups in aggregation [#141205](https://github.com/elastic/elasticsearch/pull/141205)
* Add `LongLongSwissHash` - specialization for grouping by two long fields [#140838](https://github.com/elastic/elasticsearch/pull/140838)
* Add `appliesTo` to the TRange and TBucket functions [#142160](https://github.com/elastic/elasticsearch/pull/142160)
* Add anonymous Azure access via auth=none [#144475](https://github.com/elastic/elasticsearch/pull/144475)
* Add anonymous GCS access via auth=none [#144476](https://github.com/elastic/elasticsearch/pull/144476)
* Add anonymous S3 access via auth=none [#144471](https://github.com/elastic/elasticsearch/pull/144471)
* Add blocks and vectors for more Arrow numeric types [#145111](https://github.com/elastic/elasticsearch/pull/145111)
* Add cloud API rate limiting for external sources [#144734](https://github.com/elastic/elasticsearch/pull/144734)
* Add column pruning for external datasources [#143903](https://github.com/elastic/elasticsearch/pull/143903)
* Add configurable bracket-based multi-value support for CSV reader [#143890](https://github.com/elastic/elasticsearch/pull/143890)
* Add coordinator-only caching for external source metadata [#145300](https://github.com/elastic/elasticsearch/pull/145300)
* Add data node execution for external sources [#143209](https://github.com/elastic/elasticsearch/pull/143209)
* Add dense_vector equality and inequality support in ES|QL [#140005](https://github.com/elastic/elasticsearch/pull/140005) (issue: [#139929](https://github.com/elastic/elasticsearch/issues/139929))
* Add error handling and propagation for external source execution [#143333](https://github.com/elastic/elasticsearch/pull/143333)
* Add error policy and configurable options for CSV format reader [#143779](https://github.com/elastic/elasticsearch/pull/143779)
* Add extended distribution tests and fault injection for external sources [#143420](https://github.com/elastic/elasticsearch/pull/143420)
* Add info into the profile of METRICS_INFO and TS_INFO [#145634](https://github.com/elastic/elasticsearch/pull/145634)
* Add limit pushdown for external data sources [#143515](https://github.com/elastic/elasticsearch/pull/143515)
* Add local parallelism and partition detection for external sources [#143154](https://github.com/elastic/elasticsearch/pull/143154)
* Add logic to fold project tags metadata on data nodes [#141935](https://github.com/elastic/elasticsearch/pull/141935)
* Add mapper-size plugin's `_size` metadata attribute [#141427](https://github.com/elastic/elasticsearch/pull/141427) (issue: [#136956](https://github.com/elastic/elasticsearch/issues/136956))
* Add memory tracking for TS_INFO and METRICS_INFO [#143491](https://github.com/elastic/elasticsearch/pull/143491) (issue: [#139296](https://github.com/elastic/elasticsearch/issues/139296))
* Add parallel execution for Arrow Flight multi-endpoint sources [#143345](https://github.com/elastic/elasticsearch/pull/143345)
* Add parameter support in PromQL query durations [#139873](https://github.com/elastic/elasticsearch/pull/139873) (issue: [#139508](https://github.com/elastic/elasticsearch/issues/139508))
* Add pluggable partition detection and virtual columns [#143120](https://github.com/elastic/elasticsearch/pull/143120)
* Add positional `readBytes` API to `StorageObject` SPI [#143703](https://github.com/elastic/elasticsearch/pull/143703)
* Add schema reconciliation for multi-file external sources [#145220](https://github.com/elastic/elasticsearch/pull/145220)
* Add split SPI, partition detection, and filter hint extraction [#143005](https://github.com/elastic/elasticsearch/pull/143005)
* Add split discovery and distribution for external sources [#143114](https://github.com/elastic/elasticsearch/pull/143114)
* Add support for ORC file format [#142900](https://github.com/elastic/elasticsearch/pull/142900)
* Add support for `dense_vector` in `COALESCE` [#142974](https://github.com/elastic/elasticsearch/pull/142974) (issue: [#139928](https://github.com/elastic/elasticsearch/issues/139928))
* Add support for binary operators with AMD [#143996](https://github.com/elastic/elasticsearch/pull/143996) (issue: [#142094](https://github.com/elastic/elasticsearch/issues/142094))
* Add support for project METADATA [#140592](https://github.com/elastic/elasticsearch/pull/140592)
* Add support for top-level arithmetic ops to TS|STATS [#140135](https://github.com/elastic/elasticsearch/pull/140135) (issue: [#139570](https://github.com/elastic/elasticsearch/issues/139570))
* Add syntax support and parsing for SET approximate [#139908](https://github.com/elastic/elasticsearch/pull/139908)
* Add telemetry (stack) for query settings [#141836](https://github.com/elastic/elasticsearch/pull/141836)
* Add timezone to add and sub operators, and `ConfigurationAware` planning support [#140101](https://github.com/elastic/elasticsearch/pull/140101)
* Add xerial snappy-java to compression-libs [#145393](https://github.com/elastic/elasticsearch/pull/145393)
* Added three new simple but useful spatial functions: ST_Dimension, ST_GeometryType, ST_IsEmpty [#144703](https://github.com/elastic/elasticsearch/pull/144703)
* Added timezone support to `date_format` [#138517](https://github.com/elastic/elasticsearch/pull/138517)
* Adding ES|QL USER_AGENT command [#144384](https://github.com/elastic/elasticsearch/pull/144384) (issue: [#134886](https://github.com/elastic/elasticsearch/issues/134886))
* Adding ES|QL command REGISTERED_DOMAIN [#142680](https://github.com/elastic/elasticsearch/pull/142680) (issue: [#133942](https://github.com/elastic/elasticsearch/issues/133942))
* Adding ES|QL command URI_PART [#140004](https://github.com/elastic/elasticsearch/pull/140004) (issue: [#134885](https://github.com/elastic/elasticsearch/issues/134885))
* Adding MV_INTERSECTS function [#140662](https://github.com/elastic/elasticsearch/pull/140662)
* Adding sparkline aggregate function [#141388](https://github.com/elastic/elasticsearch/pull/141388)
* Adds LIMIT BY ESQL command in Tech Preview [#145225](https://github.com/elastic/elasticsearch/pull/145225) (issue: [#112918](https://github.com/elastic/elasticsearch/issues/112918))
* Adds ST_SIMPLIFY geospatial function [#136309](https://github.com/elastic/elasticsearch/pull/136309) (issue: [#44747](https://github.com/elastic/elasticsearch/issues/44747))
* Allow TBUCKET to skip the from/to parameters when Kibana adds a timestamp range filter. Exmaple: `TBUCKET(100)` [#144057](https://github.com/elastic/elasticsearch/pull/144057)
* Allow evaluatable grouping functions (Like BUCKET) in LIMIT BY [#146642](https://github.com/elastic/elasticsearch/pull/146642)
* Attribute ES|QL shard search load in Lucene operators [#142841](https://github.com/elastic/elasticsearch/pull/142841)
* Avoid caching multiple times in doc-partitioning [#142913](https://github.com/elastic/elasticsearch/pull/142913)
* Bridge Connector SPI to `ExternalSplit` [#143331](https://github.com/elastic/elasticsearch/pull/143331)
* Buffer reuse in `ParquetStorageObjectAdapter` and `StorageObject` [#143700](https://github.com/elastic/elasticsearch/pull/143700)
* Byte-based buffer backpressure for external sources [#144218](https://github.com/elastic/elasticsearch/pull/144218)
* CSV schema inference and parsing enhancements [#144050](https://github.com/elastic/elasticsearch/pull/144050)
* Case Support for Compound Types [#140677](https://github.com/elastic/elasticsearch/pull/140677)
* Converted `PackedValuesBlockHash.bytes` to `BreakingBytesRefBuilder` for better memory tracking [#140171](https://github.com/elastic/elasticsearch/pull/140171)
* Count aggregation for histograms [#141138](https://github.com/elastic/elasticsearch/pull/141138)
* DS: Parquet file handling improvements [#145123](https://github.com/elastic/elasticsearch/pull/145123)
* Data sources: Azure plugin [#143236](https://github.com/elastic/elasticsearch/pull/143236)
* Data sources: ZSTD, BZIP2 [#143228](https://github.com/elastic/elasticsearch/pull/143228)
* Datasources: GZIP [#143035](https://github.com/elastic/elasticsearch/pull/143035)
* Document and test Parquet page-index filtering [#145571](https://github.com/elastic/elasticsearch/pull/145571)
* ESQL - Add `dense_vector` field type to SUM function [#142129](https://github.com/elastic/elasticsearch/pull/142129)
* ESQL - Improve search performance by adding min competitive aware collection when using multiple shards / threads [#142406](https://github.com/elastic/elasticsearch/pull/142406) (issue: [#136267](https://github.com/elastic/elasticsearch/issues/136267))
* ESQL 137269 some csv tests for lookup join behavior with multivalues [#144520](https://github.com/elastic/elasticsearch/pull/144520)
* ESQL `mv_difference` function [#141895](https://github.com/elastic/elasticsearch/pull/141895)
* ESQL: Improve field reference tracking in `FORK` command [#137678](https://github.com/elastic/elasticsearch/pull/137678) (issue: [#137283](https://github.com/elastic/elasticsearch/issues/137283))
* ESQL: Prune unused regex extract nodes in optimizer [#140982](https://github.com/elastic/elasticsearch/pull/140982) (issue: [#132437](https://github.com/elastic/elasticsearch/issues/132437))
* ESQL: Support intra-row field references in ROW command [#140217](https://github.com/elastic/elasticsearch/pull/140217) (issue: [#140119](https://github.com/elastic/elasticsearch/issues/140119))
* ESQL: enable `unmapped_fields="load"` in tech preview [#145052](https://github.com/elastic/elasticsearch/pull/145052) (issue: [#142369](https://github.com/elastic/elasticsearch/issues/142369))
* ES|QL - Add parsing, preanalysis and analysis timing information to profile [#139540](https://github.com/elastic/elasticsearch/pull/139540)
* ES|QL - Top N queries are parallelized [#143133](https://github.com/elastic/elasticsearch/pull/143133)
* ES|QL - `dense_vector` support for COUNT, PRESENT, ABSENT aggregator functions [#139914](https://github.com/elastic/elasticsearch/pull/139914) (issue: [#135688](https://github.com/elastic/elasticsearch/issues/135688))
* ES|QL CHUNK function multi-valued field support [#141240](https://github.com/elastic/elasticsearch/pull/141240)
* ES|QL Improve LOOKUP JOIN on single keyword [#144704](https://github.com/elastic/elasticsearch/pull/144704)
* ES|QL Top Snippets multi-valued field support [#142117](https://github.com/elastic/elasticsearch/pull/142117)
* ES|QL Views support [#134995](https://github.com/elastic/elasticsearch/pull/134995)
* ES|QL [TEXT_EMBEDDING function](/reference/query-languages/esql/functions-operators/dense-vector-functions/text_embedding.md) is GA [#140555](https://github.com/elastic/elasticsearch/pull/140555)
* ES|QL [dense vector functions](/reference/query-languages/esql/functions-operators/dense-vector-functions.md) are GA [#140545](https://github.com/elastic/elasticsearch/pull/140545)
* ES|QL approximate analytical queries [#131828](https://github.com/elastic/elasticsearch/pull/131828)
* ES|QL command RERANK is GA [#141508](https://github.com/elastic/elasticsearch/pull/141508)
* Enable PromQL command in ES|QL [#140808](https://github.com/elastic/elasticsearch/pull/140808)
* Enable distributed pipeline breakers for external sources via `FragmentExec` [#143696](https://github.com/elastic/elasticsearch/pull/143696)
* Enable doc-partitioning for more queries [#143095](https://github.com/elastic/elasticsearch/pull/143095)
* Extract centroid from doc values for ST_CENTROID_AGG over `geo_shape` and `cartesian_shape` [#142528](https://github.com/elastic/elasticsearch/pull/142528) (issue: [#142640](https://github.com/elastic/elasticsearch/issues/142640))
* Fix ORC type support gaps [#145074](https://github.com/elastic/elasticsearch/pull/145074)
* Fix Parquet and ORC datasource allocation overhead [#143791](https://github.com/elastic/elasticsearch/pull/143791)
* Fix Parquet type support gaps [#144059](https://github.com/elastic/elasticsearch/pull/144059)
* Fix review feedback and add test coverage for PR #143703 [#143900](https://github.com/elastic/elasticsearch/pull/143900)
* Fix window validation in time-series aggregations when TBUCKET uses a numeric target count [#144291](https://github.com/elastic/elasticsearch/pull/144291)
* Format "_query" response dates using the given timezone [#139529](https://github.com/elastic/elasticsearch/pull/139529)
* GCS native async I/O via `ReadChannel` [#144733](https://github.com/elastic/elasticsearch/pull/144733)
* Harden distributed external source execution [#144277](https://github.com/elastic/elasticsearch/pull/144277)
* Implement EXPLAIN for local data node plans [#142748](https://github.com/elastic/elasticsearch/pull/142748)
* Implementing rerank on multi values [#140672](https://github.com/elastic/elasticsearch/pull/140672)
* Improve Lookup Join performance with `CachedDirectoryReader` [#139314](https://github.com/elastic/elasticsearch/pull/139314) (issue: [#137268](https://github.com/elastic/elasticsearch/issues/137268))
* Improve memory usage and tracking by moving union types into `ValuesSourceReaderOperator` [#140384](https://github.com/elastic/elasticsearch/pull/140384)
* Improve ndjson schema inference for date-time [#145553](https://github.com/elastic/elasticsearch/pull/145553)
* Introduce "Swiss Table"-based hashing to ES|QL, a SIMD-accelerated hash table resulting in significantly higher throughput on uniform, high-cardinality workloads [#145010](https://github.com/elastic/elasticsearch/pull/145010)
* Introduce Geospatial functions ST_Buffer and ST_SimplifyPreserveTopology [#145154](https://github.com/elastic/elasticsearch/pull/145154)
* Introduce SwissTable-based hashing for ES|QL STATS [#139343](https://github.com/elastic/elasticsearch/pull/139343)
* Introduce adaptive block hash for long/int [#141237](https://github.com/elastic/elasticsearch/pull/141237)
* JSON_EXTRACT: zero-copy byte slicing for object, array, and number extraction [#143702](https://github.com/elastic/elasticsearch/pull/143702)
* LIMIT BY fixed telemetry and tests [#146992](https://github.com/elastic/elasticsearch/pull/146992)
* MMR Command: Grammar and Logical Plan [#140684](https://github.com/elastic/elasticsearch/pull/140684)
* Make MV_EXPAND GA [#144543](https://github.com/elastic/elasticsearch/pull/144543)
* Make datasources plugins lazy [#142815](https://github.com/elastic/elasticsearch/pull/142815)
* Minimize Hadoop dependencies for ORC plugin [#146944](https://github.com/elastic/elasticsearch/pull/146944)
* Optimize TopNOperator to avoid resorting when input is already sorted [#141094](https://github.com/elastic/elasticsearch/pull/141094) (issue: [#131221](https://github.com/elastic/elasticsearch/issues/131221))
* Partition rate query using tsid prefixes [#144818](https://github.com/elastic/elasticsearch/pull/144818)
* Per-file filter pushdown awareness [#145755](https://github.com/elastic/elasticsearch/pull/145755)
* Periodically emit partial aggregation results [#141392](https://github.com/elastic/elasticsearch/pull/141392)
* Push STARTS_WITH/LIKE prefix to Parquet and ORC [#145640](https://github.com/elastic/elasticsearch/pull/145640)
* Push stats to external source via metadata [#143940](https://github.com/elastic/elasticsearch/pull/143940)
* Reapply "Introduce pluggable external datasource framework" [#142707](https://github.com/elastic/elasticsearch/pull/142707)
* Reapply "NDJSON datasource" [#142855](https://github.com/elastic/elasticsearch/pull/142855)
* Refactor inference operator architecture for multi-value field support [#139694](https://github.com/elastic/elasticsearch/pull/139694)
* Register TSV as a separate format with tab delimiter [#143906](https://github.com/elastic/elasticsearch/pull/143906)
* Remove Hadoop JARs from Parquet plugin [#146780](https://github.com/elastic/elasticsearch/pull/146780) (issue: [#146716](https://github.com/elastic/elasticsearch/issues/146716))
* Remove hadoop-client-runtime from datasource plugins [#146206](https://github.com/elastic/elasticsearch/pull/146206) (issue: [#146203](https://github.com/elastic/elasticsearch/issues/146203))
* Remove implicit `limit` appended for each subquery branch [#139058](https://github.com/elastic/elasticsearch/pull/139058)
* Remove implicit limit for FORK [#145429](https://github.com/elastic/elasticsearch/pull/145429)
* Remove snapshot protection from node reduce late materialization [#142834](https://github.com/elastic/elasticsearch/pull/142834)
* Review fixes for datasource framework [#142565](https://github.com/elastic/elasticsearch/pull/142565)
* Route external source I/O through esql_worker thread pool [#144596](https://github.com/elastic/elasticsearch/pull/144596)
* Schema-aware filter pushdown for DATETIME and DECIMAL [#145641](https://github.com/elastic/elasticsearch/pull/145641)
* Shrink description [#140089](https://github.com/elastic/elasticsearch/pull/140089)
* Skip files with no projected column overlap in UNION_BY_NAME [#145701](https://github.com/elastic/elasticsearch/pull/145701)
* Skip time series field type merge for non-TS agg queries [#143262](https://github.com/elastic/elasticsearch/pull/143262)
* Speed up remote Parquet reads [#144454](https://github.com/elastic/elasticsearch/pull/144454)
* Stats pushdown past EVAL/RENAME for external sources [#144806](https://github.com/elastic/elasticsearch/pull/144806)
* Stream results from topn [#140088](https://github.com/elastic/elasticsearch/pull/140088)
* Support arithmetic operations for dense_vectors: scalar version [#141060](https://github.com/elastic/elasticsearch/pull/141060) (issue: [#140538](https://github.com/elastic/elasticsearch/issues/140538))
* Support arithmetic operations for dense_vectors: vector version [#140539](https://github.com/elastic/elasticsearch/pull/140539) (issue: [#140537](https://github.com/elastic/elasticsearch/issues/140537))
* Support of a window that is not an exact multiple of the bucket [#143704](https://github.com/elastic/elasticsearch/pull/143704)
* Support shapes in ST_CENTROID_AGG [#141657](https://github.com/elastic/elasticsearch/pull/141657)
* Support target bucket count in `TBUCKET` with explicit from/to date range [#142747](https://github.com/elastic/elasticsearch/pull/142747)
* Support window smaller than time bucket [#143661](https://github.com/elastic/elasticsearch/pull/143661)
* TRange timezone support [#139911](https://github.com/elastic/elasticsearch/pull/139911)
* Type conflict resolution in unmapped-fields load [#143693](https://github.com/elastic/elasticsearch/pull/143693) (issues: [#142004](https://github.com/elastic/elasticsearch/issues/142004), [#141912](https://github.com/elastic/elasticsearch/issues/141912))
* Use avg metric for AMD default metric [#141331](https://github.com/elastic/elasticsearch/pull/141331)
* Use less memory in `ValuesFromMany` [#140062](https://github.com/elastic/elasticsearch/pull/140062)
* Validate TOP_SNIPPETS query argument is foldable at verification [#142763](https://github.com/elastic/elasticsearch/pull/142763) (issue: [#142462](https://github.com/elastic/elasticsearch/issues/142462))
* Various fixes to spatial functions (ST_ENVELOPE and ST_NPOINTS) [#139618](https://github.com/elastic/elasticsearch/pull/139618)
* [ES|QL|DS] Add circuit breaker to the Parquet datasource [#144491](https://github.com/elastic/elasticsearch/pull/144491)
* [ES|QL|DS] Parquet row-group level split parallelism [#144018](https://github.com/elastic/elasticsearch/pull/144018)
* [ES|QL|DS] Wire parallel parsing into production for text formats [#143997](https://github.com/elastic/elasticsearch/pull/143997)
* `ToString/ToDatetime/ToDateNanos` converters timezone support [#138985](https://github.com/elastic/elasticsearch/pull/138985)
* support DATE_RANGE field type [#133309](https://github.com/elastic/elasticsearch/pull/133309)
* 🐔 Add CHICKEN function to ES|QL [#140645](https://github.com/elastic/elasticsearch/pull/140645)

Engine:
* Ensure acquired snapshot commit is always flushed [#144067](https://github.com/elastic/elasticsearch/pull/144067) (issue: [#143993](https://github.com/elastic/elasticsearch/issues/143993))

Indices APIs:
* More actionable `PUT /{index}/_settings` error [#138611](https://github.com/elastic/elasticsearch/pull/138611)

Inference:
* Add FireworksAI chat completion support [#142664](https://github.com/elastic/elasticsearch/pull/142664)
* Add FireworksAI inference service for embeddings [#137130](https://github.com/elastic/elasticsearch/pull/137130)
* Add embedding task support to `ElasticInferenceService` [#141547](https://github.com/elastic/elasticsearch/pull/141547)
* Add provider validation call to Update Inference Endpoint operation [#140003](https://github.com/elastic/elasticsearch/pull/140003) (issue: [#122356](https://github.com/elastic/elasticsearch/issues/122356))
* Added Reasoning support for Chat Completion in the Inference Plugin [#143242](https://github.com/elastic/elasticsearch/pull/143242)
* Added service settings update logic for AI21 provider in the Inference Plugin [#142597](https://github.com/elastic/elasticsearch/pull/142597) (issue: [#122356](https://github.com/elastic/elasticsearch/issues/122356))
* Added service settings update logic for Alibaba Cloud Search provider in the Inference Plugin [#142738](https://github.com/elastic/elasticsearch/pull/142738) (issue: [#122356](https://github.com/elastic/elasticsearch/issues/122356))
* Enable multimodal inputs for all chat completion integrations [#144509](https://github.com/elastic/elasticsearch/pull/144509)
* Removed the `max_tokens` request parameter for Chat Completion with Reasoning in the Inference Plugin [#143242](https://github.com/elastic/elasticsearch/pull/143242)
* [Inference API] Add Chat Completion to Amazon Bedrock for the Inference API [#139411](https://github.com/elastic/elasticsearch/pull/139411)
* [Inference API] Add custom headers for Azure OpenAI Service [#142969](https://github.com/elastic/elasticsearch/pull/142969)
* [Inference API] Add support for embedding task to JinaAI service [#140323](https://github.com/elastic/elasticsearch/pull/140323)
* [Inference API] Adding OAuth2 support for Azure OpenAI [#143896](https://github.com/elastic/elasticsearch/pull/143896)
* [Inference API] Expose Endpoint Heuristics through Inference API [#141393](https://github.com/elastic/elasticsearch/pull/141393)
* [Inference API] Handle preconfigured endpoints with embedding task type [#141788](https://github.com/elastic/elasticsearch/pull/141788)
* [Inference API] Parse endpoint metadata from persisted endpoints [#143081](https://github.com/elastic/elasticsearch/pull/143081)
* [Inference API] Support multimodal inputs for chat completion [#142736](https://github.com/elastic/elasticsearch/pull/142736)
* [Inference API] Update authorized endpoints when their fingerprint or version changed [#143567](https://github.com/elastic/elasticsearch/pull/143567)

Infra/Core:
* Add `DateFormatter.tryParse()` [#144474](https://github.com/elastic/elasticsearch/pull/144474)
* Expose byte offsets on XContentParser via getCurrentLocation() [#143501](https://github.com/elastic/elasticsearch/pull/143501) (issue: [#142873](https://github.com/elastic/elasticsearch/issues/142873))

Infra/Plugins:
* [Fleet] Add OpAMP field mappings to fleet-agents [#142550](https://github.com/elastic/elasticsearch/pull/142550)
* [Fleet] Add metadata mappings for OpAMP [#145824](https://github.com/elastic/elasticsearch/pull/145824)

Infra/Scripting:
* Painless hoist constant collection `.contains` calls [#143311](https://github.com/elastic/elasticsearch/pull/143311) (issue: [#137849](https://github.com/elastic/elasticsearch/issues/137849))

Ingest Node:
* Update Grok to use the new Matcher#setTimeout [#139405](https://github.com/elastic/elasticsearch/pull/139405)
* [INGEST] `GrokProcessor:` add `validate_only` option to skip field extraction [#145126](https://github.com/elastic/elasticsearch/pull/145126)

Logs:
* Default `index.mapping.use_doc_values_skipper` to true for logsdb [#142851](https://github.com/elastic/elasticsearch/pull/142851)
* Store fallback match only text fields in binary doc values [#140189](https://github.com/elastic/elasticsearch/pull/140189)

Machine Learning:
* Add EuroBERT and Jina v5 ops to graph validation allowlist [#3015](https://github.com/elastic/ml-cpp/pull/3015)
* Add a suggestion for fixing the ML node allocation error [#139520](https://github.com/elastic/elasticsearch/pull/139520)
* Add exponential-backoff retry for AD job opening during system-initiated reassignments [#144478](https://github.com/elastic/elasticsearch/pull/144478)
* Add support for nested NDJSON records in `TextStructure` endpoints [#141045](https://github.com/elastic/elasticsearch/pull/141045) (issue: [#127777](https://github.com/elastic/elasticsearch/issues/127777))
* Better error handling regarding quantiles state documents [#2894](https://github.com/elastic/ml-cpp/pull/2894)
* Better handling of invalid JSON state documents [#2895](https://github.com/elastic/ml-cpp/pull/2895)
* Better messaging regarding OOM process termination [#2841](https://github.com/elastic/ml-cpp/pull/2841)
* Downgrade log severity for a batch of recoverable errors [#2889](https://github.com/elastic/ml-cpp/pull/2889)
* Harden pytorch_inference with TorchScript model graph validation [#3008](https://github.com/elastic/ml-cpp/pull/3008) (issue: [#2890](https://github.com/elastic/ml-cpp/issues/2890))
* Improve adherence to memory limits for the bucket gatherer [#2848](https://github.com/elastic/ml-cpp/pull/2848)
* Report the actual memory usage of the autodetect process [#2846](https://github.com/elastic/ml-cpp/pull/2846)
* Restrict file system access for pytorch models [#2851](https://github.com/elastic/ml-cpp/pull/2851)
* Update the PyTorch library to version 2.7.1 [#2863](https://github.com/elastic/ml-cpp/pull/2863)

Mapping:
* Add option to enable accurate leaf arrays for flattened fields [#145376](https://github.com/elastic/elasticsearch/pull/145376)
* Add passthrough support to flattened field type for mapped sub-fields [#145131](https://github.com/elastic/elasticsearch/pull/145131)
* Add properties support to flattened field type [#144451](https://github.com/elastic/elasticsearch/pull/144451)
* Aggregate metric double use average [#142135](https://github.com/elastic/elasticsearch/pull/142135)
* Improve the supportability of `aggregate_metric_double` by non-native ES|QL aggregation functions, such as std_dev. [#145742](https://github.com/elastic/elasticsearch/pull/145742)
* Remove redundant root doc values from flattened fields if index=false [#143907](https://github.com/elastic/elasticsearch/pull/143907)
* Set default `semantic_text` index type to `disk_bbq` by using `dense_vector` defaults [#145374](https://github.com/elastic/elasticsearch/pull/145374)
* Store flattened field data in binary doc values [#140246](https://github.com/elastic/elasticsearch/pull/140246)
* Update semantic text to use BFLOAT16 by default [#144236](https://github.com/elastic/elasticsearch/pull/144236)

Monitoring:
* Add mode and codec fields to Stack Monitoring index template [#143673](https://github.com/elastic/elasticsearch/pull/143673)

Packaging:
* Flip cloud-ess-fips default from FIPS 140-2 to FIPS 140-3 [#140788](https://github.com/elastic/elasticsearch/pull/140788)

Performance:
* Allow intermediate builds in PR-based benchmarks [#142472](https://github.com/elastic/elasticsearch/pull/142472)
* Correctly reference non-main branches in benchmark script [#142303](https://github.com/elastic/elasticsearch/pull/142303)
* Relax PR-based benchmarks target branch [#142297](https://github.com/elastic/elasticsearch/pull/142297)

PromQL:
* Add Prometheus instant query REST endpoint [#145321](https://github.com/elastic/elasticsearch/pull/145321)
* Add Prometheus labels REST endpoint [#144952](https://github.com/elastic/elasticsearch/pull/144952)
* Add Prometheus query_range endpoint [#144416](https://github.com/elastic/elasticsearch/pull/144416)
* Add Prometheus series REST endpoint [#144494](https://github.com/elastic/elasticsearch/pull/144494)
* Implement Prometheus remote write indexing support [#141957](https://github.com/elastic/elasticsearch/pull/141957)

Ranking:
* Use `VectorScorer` to consume `AcceptDocs` iterator for lazy bulk scoring in `VectorScoringUtils` [#145835](https://github.com/elastic/elasticsearch/pull/145835) (issue: [#145834](https://github.com/elastic/elasticsearch/issues/145834))

Reindex:
* Add reindex-from-remote blocklist setting [#145357](https://github.com/elastic/elasticsearch/pull/145357)
* Disable OCC in update/delete-by-query for seq_no-less indices [#143465](https://github.com/elastic/elasticsearch/pull/143465)

Relevance:
* GA `chunk_rescorer` in `text_similarity_reranker` [#139830](https://github.com/elastic/elasticsearch/pull/139830)

SQL:
* Add `project_routing` to CLI [#138965](https://github.com/elastic/elasticsearch/pull/138965)
* Add support for API key to JDBC and CLI [#142021](https://github.com/elastic/elasticsearch/pull/142021)

Search:
* Account for ES|QL Lucene query rewrite in recent search load [#141819](https://github.com/elastic/elasticsearch/pull/141819)
* Add `semantic_text` field type to MMR Result Diversification Retriever [#141666](https://github.com/elastic/elasticsearch/pull/141666)
* Add search task watchdog to log hot threads on slow search [#142746](https://github.com/elastic/elasticsearch/pull/142746)
* Added return_intermediate_results query param to toggle when partial results are returned for a get async results operation [#141073](https://github.com/elastic/elasticsearch/pull/141073) (issue: [#139828](https://github.com/elastic/elasticsearch/issues/139828))
* CPS handles datastreams [#140637](https://github.com/elastic/elasticsearch/pull/140637)
* Expose keep_alive in async task status [#144010](https://github.com/elastic/elasticsearch/pull/144010)
* Fail `MatchQueryParser` if it generates a query with more clauses than allowed by `max_clause_count` [#143233](https://github.com/elastic/elasticsearch/pull/143233) (issue: [#143032](https://github.com/elastic/elasticsearch/issues/143032))
* Ids Query: Use max result window as upper limit [#140515](https://github.com/elastic/elasticsearch/pull/140515) (issue: [#138758](https://github.com/elastic/elasticsearch/issues/138758))
* Makes scroll CPS compatible [#140977](https://github.com/elastic/elasticsearch/pull/140977)
* Making use of sort optimization written from search in search shards [#144247](https://github.com/elastic/elasticsearch/pull/144247) (issue: [#143945](https://github.com/elastic/elasticsearch/issues/143945))
* Only consider the primary sort when determining concurrency [#143608](https://github.com/elastic/elasticsearch/pull/143608)
* Optimize script sorts that do not require query scores [#139748](https://github.com/elastic/elasticsearch/pull/139748)
* Optimize search shard iterator sort [#140747](https://github.com/elastic/elasticsearch/pull/140747) (issue: [#135472](https://github.com/elastic/elasticsearch/issues/135472))
* PIT context relocation work on main repo [#137675](https://github.com/elastic/elasticsearch/pull/137675)
* Prevent creating too many nested boolean clauses while creating the lucene query to avoid query explosion [#143220](https://github.com/elastic/elasticsearch/pull/143220)
* Ref-counting `SearchHits` from `InternalTopHits` to `SearchResponse` [#142732](https://github.com/elastic/elasticsearch/pull/142732)
* Search/query logging support for _search, ES|QL, EQL, SQL [#139920](https://github.com/elastic/elasticsearch/pull/139920)
* Semantic text default inference id setting [#143486](https://github.com/elastic/elasticsearch/pull/143486)
* Switch default model for `semantic_text` to jina-v5 [#142980](https://github.com/elastic/elasticsearch/pull/142980)
* Take control of max clause count verification in Lucene searcher [#139752](https://github.com/elastic/elasticsearch/pull/139752)
* Update `text_similarity_rank_retriever` to default to chunking settings optimal for inference ID [#137397](https://github.com/elastic/elasticsearch/pull/137397)
* Upgrade Elasticsearch to Apache Lucene 10.4 [#141882](https://github.com/elastic/elasticsearch/pull/141882)
* Use `IndexOrDocValuesQuery` in `IpFieldType#termQuery` [#140735](https://github.com/elastic/elasticsearch/pull/140735)
* Use `IndexOrDocValuesQuery` in `NumberFieldType#termQuery` implementations [#140734](https://github.com/elastic/elasticsearch/pull/140734)
* `CanMatch` returns `numSkipped` per cluster instead of all skipped shards [#142170](https://github.com/elastic/elasticsearch/pull/142170)

Searchable Snapshots:
* Add `SparseFileTracker.getAbsentBytesWithin` [#141179](https://github.com/elastic/elasticsearch/pull/141179)
* Split blob-cache freelist using decays [#142545](https://github.com/elastic/elasticsearch/pull/142545)
* Trigger cache decay at 5% left on freq 0 [#142685](https://github.com/elastic/elasticsearch/pull/142685)

Security:
* Allow deleting multiple views in one request [#145816](https://github.com/elastic/elasticsearch/pull/145816)
* Don't allow querying views with DLS or FLS [#144903](https://github.com/elastic/elasticsearch/pull/144903)
* Make `ServiceAccountToken` APIs Available in Serverless [#140631](https://github.com/elastic/elasticsearch/pull/140631)
* Upgrade bouncycastle to 1.84 [#147197](https://github.com/elastic/elasticsearch/pull/147197)
* Use opaque random session IDs for ESQL compute sessions [#142249](https://github.com/elastic/elasticsearch/pull/142249)

Snapshot/Restore:
* Batching of snapshot-delete start updates [#141998](https://github.com/elastic/elasticsearch/pull/141998)
* Identify Elasticsearch as user-agent in S3 calls [#141881](https://github.com/elastic/elasticsearch/pull/141881)
* Reduce memory usage of `TransportGetSnapshotsAction` [#142468](https://github.com/elastic/elasticsearch/pull/142468)
* Report shard snapshot pauses in shutdown status [#144717](https://github.com/elastic/elasticsearch/pull/144717)
* Strengthen MPU-based CAS in S3 repo [#141411](https://github.com/elastic/elasticsearch/pull/141411)
* Use common retry logic for Azure [#139422](https://github.com/elastic/elasticsearch/pull/139422)

Store:
* Simple thread local store metric capture [#138790](https://github.com/elastic/elasticsearch/pull/138790)

TSDB:
* Add indexing pressure tracking to OTLP endpoints [#144009](https://github.com/elastic/elasticsearch/pull/144009)
* By using synthetic `_id` field for indices in time_series mode, storage footprint is significantly reduced [#144184](https://github.com/elastic/elasticsearch/pull/144184)
* Disable sequence numbers for new TSDB indices [#145097](https://github.com/elastic/elasticsearch/pull/145097)
* Enable Prometheus plugin by default [#144311](https://github.com/elastic/elasticsearch/pull/144311)
* Improve error message when TS rejects non-TSDS indices [#145625](https://github.com/elastic/elasticsearch/pull/145625)
* Make TDigest field type a time series metric [#141386](https://github.com/elastic/elasticsearch/pull/141386)
* Rolling upgrade test for synthetic id [#141525](https://github.com/elastic/elasticsearch/pull/141525)
* Small optimization in `SyntheticIdPostingsEnum` [#140956](https://github.com/elastic/elasticsearch/pull/140956)
* Support `best_compression` for synthetic ID indices [#144851](https://github.com/elastic/elasticsearch/pull/144851)
* Support nested documents in time-series indices with synthetic id [#143151](https://github.com/elastic/elasticsearch/pull/143151)

Vector Search:
* AVX-512 int8 kernels with cascade unrolling [#145683](https://github.com/elastic/elasticsearch/pull/145683)
* Add bulk-gather native vector scoring for searchable snapshots via `DirectAccessInput` [#144557](https://github.com/elastic/elasticsearch/pull/144557)
* Add flat_index_threshold parameter for hnsw dense_vector fields [#141074](https://github.com/elastic/elasticsearch/pull/141074)
* Always do bulk scoring for rescoring when possible [#139777](https://github.com/elastic/elasticsearch/pull/139777)
* Create bfloat16-specific scorers [#144959](https://github.com/elastic/elasticsearch/pull/144959)
* Create native byte vector scorers [#142015](https://github.com/elastic/elasticsearch/pull/142015) (issue: [#140317](https://github.com/elastic/elasticsearch/issues/140317))
* Default to `bbq_disk` (DiskBBQ) on new indices [#144885](https://github.com/elastic/elasticsearch/pull/144885)
* Define bulk operations for vector square distance [#139198](https://github.com/elastic/elasticsearch/pull/139198)
* DiskBBQ - Always block encode doc vectors [#141598](https://github.com/elastic/elasticsearch/pull/141598)
* DiskBBQ tail centroids should always be block encoded too [#139835](https://github.com/elastic/elasticsearch/pull/139835)
* Embedding query vector builder [#143410](https://github.com/elastic/elasticsearch/pull/143410)
* Enable zero-copy SIMD vector scoring on searchable snapshots (frozen tier) [#141718](https://github.com/elastic/elasticsearch/pull/141718)
* Improve locality by placing parent - child centroids next to each other [#140293](https://github.com/elastic/elasticsearch/pull/140293)
* Increase DiskBBQ vector block bulk size to 32 [#138217](https://github.com/elastic/elasticsearch/pull/138217) (issue: [#134224](https://github.com/elastic/elasticsearch/issues/134224))
* Make quantization level of indexed vectors for 'bbq_disk' configurable [#139944](https://github.com/elastic/elasticsearch/pull/139944)
* New optimized (native) functions for BBQ Int4 to 1-bit scoring [#140264](https://github.com/elastic/elasticsearch/pull/140264) (issue: [#128523](https://github.com/elastic/elasticsearch/issues/128523))
* Optimize ARM sqri8/sqri7u kernels using vabdq + vdotq [#145116](https://github.com/elastic/elasticsearch/pull/145116)
* Preconditioning [#140198](https://github.com/elastic/elasticsearch/pull/140198) (issue: [#131223](https://github.com/elastic/elasticsearch/issues/131223))
* Prefetch vectors during rescoring [#139955](https://github.com/elastic/elasticsearch/pull/139955)
* Prefix centroid index clustering [#144599](https://github.com/elastic/elasticsearch/pull/144599)
* Switch to int4 packed [#145221](https://github.com/elastic/elasticsearch/pull/145221)
* Upgrade DiskBBQ algorithm [#143760](https://github.com/elastic/elasticsearch/pull/143760)
* Use bulk scoring for filtered scenarios in DiskBBQ [#144008](https://github.com/elastic/elasticsearch/pull/144008) (issue: [#143901](https://github.com/elastic/elasticsearch/issues/143901))
* Use native operations for scoring floats [#140169](https://github.com/elastic/elasticsearch/pull/140169)
* [Native] Optimized ARM (SVE) functions for BBQ Int4 to 1-bit dot product [#141047](https://github.com/elastic/elasticsearch/pull/141047)
* [Native] SIMD implementations for native `int4` vector scoring [#144429](https://github.com/elastic/elasticsearch/pull/144429)
* [Native] Use vdotq_s32 for int7u/int8 distances on ARM [#144505](https://github.com/elastic/elasticsearch/pull/144505)
* [Native] Using native scorers in BBQ [#141762](https://github.com/elastic/elasticsearch/pull/141762)
* [Native] `int4` x86 SIMD optimizations [#144649](https://github.com/elastic/elasticsearch/pull/144649)


### Fixes [elasticsearch-9.4.0-fixes]

Aggregations:
* Aggs: Fix class cast exceptions in pipeline aggs [#140069](https://github.com/elastic/elasticsearch/pull/140069) (issues: [#137624](https://github.com/elastic/elasticsearch/issues/137624), [#136173](https://github.com/elastic/elasticsearch/issues/136173))

Allocation:
* Allow allocation to replacement target node on vacate completion [#140150](https://github.com/elastic/elasticsearch/pull/140150)
* Handle not preferred in replica shards allocator [#142575](https://github.com/elastic/elasticsearch/pull/142575) (issue: [#142424](https://github.com/elastic/elasticsearch/issues/142424))

CCR:
* Fix `FollowingEngine#lookupPrimaryTerm` when sequence numbers are disabled [#143935](https://github.com/elastic/elasticsearch/pull/143935)

CCS:
* Always error out if CCS expression shows up when CCS is not supported [#139009](https://github.com/elastic/elasticsearch/pull/139009) (issue: [#138987](https://github.com/elastic/elasticsearch/issues/138987))
* CPS: Copy existing resolved index expressions when constructing a new `SearchRequest` from an existing one [#139596](https://github.com/elastic/elasticsearch/pull/139596)
* Fix: ensure CPS project routing appears in the right places for `_msearch/template` [#140166](https://github.com/elastic/elasticsearch/pull/140166)

Codec:
* Ensure bloom filter is not shared across threads [#146002](https://github.com/elastic/elasticsearch/pull/146002)
* Fix NPE when querying `pattern_text` field in segment with no field values [#142767](https://github.com/elastic/elasticsearch/pull/142767)
* Share the same doc values producer for `IdBloomFilterSupplier` and TSDBSyntheticIdFieldsProducer [#147910](https://github.com/elastic/elasticsearch/pull/147910)

Data streams:
* [One workflow] Make workflows system data stream hidden [#146713](https://github.com/elastic/elasticsearch/pull/146713)

Distributed:
* Do not attempt marking store as corrupted if the check is rejected due to shutdown [#145209](https://github.com/elastic/elasticsearch/pull/145209) (issue: [#123773](https://github.com/elastic/elasticsearch/issues/123773))
* Ensure that the buffer used for ES93BloomFilterStoredFieldsFormat is zeroed [#139034](https://github.com/elastic/elasticsearch/pull/139034)
* Fix race in FsBlobContainer.moveBlobAtomic by replacing move op with hard link [#147405](https://github.com/elastic/elasticsearch/pull/147405) (issue: [#147171](https://github.com/elastic/elasticsearch/issues/147171))

Downsampling:
* Fix downsampling configuration validation [#141873](https://github.com/elastic/elasticsearch/pull/141873) (issue: [#141541](https://github.com/elastic/elasticsearch/issues/141541))

EQL:
* Fix management of PIT close failures after successful query [#146634](https://github.com/elastic/elasticsearch/pull/146634) (issues: [#146263](https://github.com/elastic/elasticsearch/issues/146263), [#146187](https://github.com/elastic/elasticsearch/issues/146187))
* Fix propagation of filters on join keys for missing events [#145813](https://github.com/elastic/elasticsearch/pull/145813) (issue: [#145402](https://github.com/elastic/elasticsearch/issues/145402))

ES|QL:
* AMD return 0 on Count with no rows [#144462](https://github.com/elastic/elasticsearch/pull/144462) (issue: [#141852](https://github.com/elastic/elasticsearch/issues/141852))
* Account for field readers in breaker [#140666](https://github.com/elastic/elasticsearch/pull/140666)
* Added missing ST_SIMPLIFY error test and fixed bug with missing errors [#143480](https://github.com/elastic/elasticsearch/pull/143480)
* Better error on some queries missing timestamps [#141503](https://github.com/elastic/elasticsearch/pull/141503) (issue: [#140606](https://github.com/elastic/elasticsearch/issues/140606))
* Better estimation on loading large text field from `_source` [#143105](https://github.com/elastic/elasticsearch/pull/143105) (issue: [#141550](https://github.com/elastic/elasticsearch/issues/141550))
* Better validation for fulltext functions after LIMIT BY [#147682](https://github.com/elastic/elasticsearch/pull/147682) (issue: [#147681](https://github.com/elastic/elasticsearch/issues/147681))
* Catch `DateTimeException` in `EsqlDataTypeConverter` [#137744](https://github.com/elastic/elasticsearch/pull/137744) (issue: [#137741](https://github.com/elastic/elasticsearch/issues/137741))
* Cleanup and bug fixes in NDJSON datasource [#143969](https://github.com/elastic/elasticsearch/pull/143969)
* Correctly manage NULL data type for SUM [#144942](https://github.com/elastic/elasticsearch/pull/144942) (issue: [#144914](https://github.com/elastic/elasticsearch/issues/144914))
* Do not enable doc-partitioning for count [#143544](https://github.com/elastic/elasticsearch/pull/143544) (issue: [#134512](https://github.com/elastic/elasticsearch/issues/134512))
* Do not push sort on many keyword fields to lucene [#142700](https://github.com/elastic/elasticsearch/pull/142700) (issues: [#140134](https://github.com/elastic/elasticsearch/issues/140134), [#141083](https://github.com/elastic/elasticsearch/issues/141083))
* Don't use a Literal for `constant_keyword` fields when used inside full-text functions [#145632](https://github.com/elastic/elasticsearch/pull/145632) (issue: [#145570](https://github.com/elastic/elasticsearch/issues/145570))
* ESQL - Fix performance loading source when vectors are excluded [#146223](https://github.com/elastic/elasticsearch/pull/146223) (issue: [#145799](https://github.com/elastic/elasticsearch/issues/145799))
* ESQL: Preserve type conflict error metadata for subqueries [#143954](https://github.com/elastic/elasticsearch/pull/143954) (issue: [#142499](https://github.com/elastic/elasticsearch/issues/142499))
* ESQL: Validate unsupported grouping types earlier [#147650](https://github.com/elastic/elasticsearch/pull/147650) (issue: [#147596](https://github.com/elastic/elasticsearch/issues/147596))
* Fix Analyzer infinite loop for subquery referencing indices with empty mappings [#141371](https://github.com/elastic/elasticsearch/pull/141371) (issue: [#141029](https://github.com/elastic/elasticsearch/issues/141029))
* Fix BUCKET date rounding selection [#144425](https://github.com/elastic/elasticsearch/pull/144425)
* Fix CSV-escaped quotes rendering in generated ES|QL docs examples [#143449](https://github.com/elastic/elasticsearch/pull/143449)
* Fix CsvIT overflow tests failing on JDK 25 due to missing OmitStackTraceInFastThrow flag [#145415](https://github.com/elastic/elasticsearch/pull/145415) (issues: [#145415](https://github.com/elastic/elasticsearch/issues/145415), [#145424](https://github.com/elastic/elasticsearch/issues/145424))
* Fix Decay cast to Double to be a cast to Number instead [#144118](https://github.com/elastic/elasticsearch/pull/144118) (issue: [#143351](https://github.com/elastic/elasticsearch/issues/143351))
* Fix ES:QL Driver logging for 4xx errors and cancellations [#140905](https://github.com/elastic/elasticsearch/pull/140905) (issue: [#138008](https://github.com/elastic/elasticsearch/issues/138008))
* Fix ESQL TS requests with LIMIT 0 [#144031](https://github.com/elastic/elasticsearch/pull/144031) (issue: [#144024](https://github.com/elastic/elasticsearch/issues/144024))
* Fix KNN with LIMIT BY [#146844](https://github.com/elastic/elasticsearch/pull/146844)
* Fix LIMIT after all columns are dropped [#143463](https://github.com/elastic/elasticsearch/pull/143463) (issue: [#142473](https://github.com/elastic/elasticsearch/issues/142473))
* Fix MMR NPE when initial doc has a null vector [#146005](https://github.com/elastic/elasticsearch/pull/146005) (issue: [#142939](https://github.com/elastic/elasticsearch/issues/142939))
* Fix NPE on query log when CCS remotes are unavailable [#142933](https://github.com/elastic/elasticsearch/pull/142933) (issue: [#142915](https://github.com/elastic/elasticsearch/issues/142915))
* Fix TBUCKET(n) on empty filter range [#146366](https://github.com/elastic/elasticsearch/pull/146366) (issue: [#146354](https://github.com/elastic/elasticsearch/issues/146354))
* Fix `_index` LIKE with ? wildcard [#147462](https://github.com/elastic/elasticsearch/pull/147462) (issue: [#146364](https://github.com/elastic/elasticsearch/issues/146364))
* Fix async logging consistency and severity [#142401](https://github.com/elastic/elasticsearch/pull/142401) (issues: [#142374](https://github.com/elastic/elasticsearch/issues/142374), [#142316](https://github.com/elastic/elasticsearch/issues/142316))
* Fix bzip2 decompressor and NDJSON error recovery [#143844](https://github.com/elastic/elasticsearch/pull/143844)
* Fix checks to define if a JOIN is remote [#139461](https://github.com/elastic/elasticsearch/pull/139461)
* Fix datasource test failures on Windows and FIPS [#143417](https://github.com/elastic/elasticsearch/pull/143417)
* Fix deriv aggregation function intermediate state [#146160](https://github.com/elastic/elasticsearch/pull/146160) (issue: [#141305](https://github.com/elastic/elasticsearch/issues/141305))
* Fix false circular view reference with shared wildcards [#146144](https://github.com/elastic/elasticsearch/pull/146144) (issues: [#146097](https://github.com/elastic/elasticsearch/issues/146097), [#146118](https://github.com/elastic/elasticsearch/issues/146118))
* Fix handling of values on the time bucket boundaries for ES|QL increase [#145794](https://github.com/elastic/elasticsearch/pull/145794)
* Fix more views exclusions bugs [#147323](https://github.com/elastic/elasticsearch/pull/147323)
* Fix nested fields loading under NULLIFY [#145741](https://github.com/elastic/elasticsearch/pull/145741) (issue: [#142616](https://github.com/elastic/elasticsearch/issues/142616))
* Fix null folding of nested COALESCE [#140028](https://github.com/elastic/elasticsearch/pull/140028)
* Fix nullify under join and enrich [#145743](https://github.com/elastic/elasticsearch/pull/145743) (issue: [#141827](https://github.com/elastic/elasticsearch/issues/141827))
* Fix rate/increase single-value bucket handling for delta temporality [#146518](https://github.com/elastic/elasticsearch/pull/146518)
* Fix starts_with/ends_with with special chars [#146348](https://github.com/elastic/elasticsearch/pull/146348) (issue: [#130851](https://github.com/elastic/elasticsearch/issues/130851))
* Fix to tdigest implicit eval [#140690](https://github.com/elastic/elasticsearch/pull/140690) (issue: [#140670](https://github.com/elastic/elasticsearch/issues/140670))
* Forbid MV_EXPAND before full text functions [#143249](https://github.com/elastic/elasticsearch/pull/143249) (issue: [#143121](https://github.com/elastic/elasticsearch/issues/143121))
* Identify correctly a renamed attribute in full text functions as a field attribute [#143893](https://github.com/elastic/elasticsearch/pull/143893) (issue: [#143859](https://github.com/elastic/elasticsearch/issues/143859))
* KQL and QSTR were incorrectly rejected when used before SAMPLE [#145456](https://github.com/elastic/elasticsearch/pull/145456)
* Keywords mv count fix [#145390](https://github.com/elastic/elasticsearch/pull/145390)
* Loading unmapped fields on synthetic `_source` [#144112](https://github.com/elastic/elasticsearch/pull/144112) (issue: [#143916](https://github.com/elastic/elasticsearch/issues/143916))
* Log compute engine server failures as ERROR [#142330](https://github.com/elastic/elasticsearch/pull/142330) (issue: [#139883](https://github.com/elastic/elasticsearch/issues/139883))
* Make unmapped_fields="load" automatically trigger for partially mapped KEYWORD fields, and allow projecting partially mapped non-KEYWORD fields [#144228](https://github.com/elastic/elasticsearch/pull/144228) (issues: [#145206](https://github.com/elastic/elasticsearch/issues/145206), [#141994](https://github.com/elastic/elasticsearch/issues/141994))
* Prevent pushdown of unmapped fields in filters and sorts [#143460](https://github.com/elastic/elasticsearch/pull/143460) (issues: [#141920](https://github.com/elastic/elasticsearch/issues/141920), [#141925](https://github.com/elastic/elasticsearch/issues/141925))
* Propagate ambiguous field type errors correctly [#143737](https://github.com/elastic/elasticsearch/pull/143737) (issue: [#142761](https://github.com/elastic/elasticsearch/issues/142761))
* Propagate converted fields through projections [#137923](https://github.com/elastic/elasticsearch/pull/137923)
* Propagate empty local relation past joins [#144826](https://github.com/elastic/elasticsearch/pull/144826) (issue: [#144329](https://github.com/elastic/elasticsearch/issues/144329))
* Prune `no_fields` from project in subquery [#145164](https://github.com/elastic/elasticsearch/pull/145164) (issue: [#145148](https://github.com/elastic/elasticsearch/issues/145148))
* Report correct location for SET errors [#147582](https://github.com/elastic/elasticsearch/pull/147582) (issue: [#145873](https://github.com/elastic/elasticsearch/issues/145873))
* Restore TEXT field size estimate for Enrich and `LookupJoin` [#147357](https://github.com/elastic/elasticsearch/pull/147357)
* SUM long overflow fix [#141272](https://github.com/elastic/elasticsearch/pull/141272) (issue: [#110437](https://github.com/elastic/elasticsearch/issues/110437))
* Split aggs results [#139973](https://github.com/elastic/elasticsearch/pull/139973)
* Use standard logic for conflicting types in TS [#141496](https://github.com/elastic/elasticsearch/pull/141496) (issue: [#141379](https://github.com/elastic/elasticsearch/issues/141379))
* [TEST] Fix discrepancy in docs & kibana generation [#141651](https://github.com/elastic/elasticsearch/pull/141651) (issue: [#141199](https://github.com/elastic/elasticsearch/issues/141199))
* `DocValuesBlockLoader` should return `ConstantNullsReader` rather than null [#140136](https://github.com/elastic/elasticsearch/pull/140136)
* overflowing division in ROW gives wrong error message [#138973](https://github.com/elastic/elasticsearch/pull/138973) (issue: [#138798](https://github.com/elastic/elasticsearch/issues/138798))

Engine:
* Fix `ShardFieldStats.liveDocsBytes` [#142711](https://github.com/elastic/elasticsearch/pull/142711)

Highlighting:
* Fix BoundedBreakIteratorScanner IllegalStateException when used with SplittingBreakIterator during highlighting [#143440](https://github.com/elastic/elasticsearch/pull/143440)

Indices APIs:
* Correctly ignore system indices when validating dot-prefixed indices [#128868](https://github.com/elastic/elasticsearch/pull/128868)

Inference:
* Fix RecursiveChunkingSettings.validate() logic bug where separator validation was skipped [#145314](https://github.com/elastic/elasticsearch/pull/145314) (issue: [#144815](https://github.com/elastic/elasticsearch/issues/144815))
* Make similarity required for `SageMaker` `ElasticTextEmbeddingPayload` [#146885](https://github.com/elastic/elasticsearch/pull/146885)
* Validate base64 embedding inputs use data URI format [#145038](https://github.com/elastic/elasticsearch/pull/145038) (issue: [#144900](https://github.com/elastic/elasticsearch/issues/144900))
* [Inference API] Fix NPE in multimodal check [#144107](https://github.com/elastic/elasticsearch/pull/144107)
* [Inference API] Use 504 for timeout REST status code response [#145838](https://github.com/elastic/elasticsearch/pull/145838)
* [Inference] Correctly preserve class information for internal endpoints on update [#142380](https://github.com/elastic/elasticsearch/pull/142380)

Infra/Core:
* Fix potential OOME on `SearchResponse#toString()` for extemely large responses [#147267](https://github.com/elastic/elasticsearch/pull/147267)

Ingest Node:
* Fix pipeline resolution cache for bulk requests [#144648](https://github.com/elastic/elasticsearch/pull/144648)
* Fix waiting for enrich policy execution for users without the `monitor` privilege [#145751](https://github.com/elastic/elasticsearch/pull/145751)

Logs:
* Fixed a bug where match only text delegates loading to an incorrect parent keyword field [#141399](https://github.com/elastic/elasticsearch/pull/141399)

Machine Learning:
* Fix AD job update overrides `categorization_examples_limit` with default [#140524](https://github.com/elastic/elasticsearch/pull/140524)
* Fix NPE when preview datafeed checks `date_nanos` for an unmapped time field [#144909](https://github.com/elastic/elasticsearch/pull/144909) (issue: [#144888](https://github.com/elastic/elasticsearch/issues/144888))
* Fix flaky CIoManagerTest/testFileIoGood test [#3017](https://github.com/elastic/ml-cpp/pull/3017)
* Fix validation of anomaly detection job config [#139946](https://github.com/elastic/elasticsearch/pull/139946) (issue: [#29843](https://github.com/elastic/elasticsearch/issues/29843))
* Handle null columns in ES|QL CHANGE_POINT [#144388](https://github.com/elastic/elasticsearch/pull/144388) (issue: [#142858](https://github.com/elastic/elasticsearch/issues/142858))
* Omit uncomputed model stats [#146186](https://github.com/elastic/elasticsearch/pull/146186)
* Preserve zero-allocation trained-model deployments in cluster state during ML-node shutdown rebalances [#146910](https://github.com/elastic/elasticsearch/pull/146910) (issue: [#146806](https://github.com/elastic/elasticsearch/issues/146806))
* Reduce priority of clear-cache tasks [#139685](https://github.com/elastic/elasticsearch/pull/139685)

Mapping:
* Date fields with ignore malformed do not ignore object and array values [#143533](https://github.com/elastic/elasticsearch/pull/143533) (issue: [#109539](https://github.com/elastic/elasticsearch/issues/109539))
* Don't serialize endpoint metadata in semantic text mappings [#145021](https://github.com/elastic/elasticsearch/pull/145021) (issue: [#144969](https://github.com/elastic/elasticsearch/issues/144969))
* Drop deprecation warnings when updating a mapping in the cluster state applier [#144040](https://github.com/elastic/elasticsearch/pull/144040) (issues: [#142544](https://github.com/elastic/elasticsearch/issues/142544), [#142964](https://github.com/elastic/elasticsearch/issues/142964), [#142410](https://github.com/elastic/elasticsearch/issues/142410), [#143884](https://github.com/elastic/elasticsearch/issues/143884), [#142477](https://github.com/elastic/elasticsearch/issues/142477))
* Fix match only text decoding surrogate pairs [#146567](https://github.com/elastic/elasticsearch/pull/146567) (issue: [#146538](https://github.com/elastic/elasticsearch/issues/146538))
* Re-use previously seen dynamically-created Mappers during document parsing [#143377](https://github.com/elastic/elasticsearch/pull/143377)
* Resolve *.geo.location as geopoint in otel dynamic mappings [#141397](https://github.com/elastic/elasticsearch/pull/141397) (issue: [#140506](https://github.com/elastic/elasticsearch/issues/140506))

PromQL:
* PromQL: absent labels must match empty-string label matchers [#146116](https://github.com/elastic/elasticsearch/pull/146116)

Reindex:
* Restore initial thread context during reindex etc [#146134](https://github.com/elastic/elasticsearch/pull/146134)

SQL:
* Fix NPE in aggregations [#139829](https://github.com/elastic/elasticsearch/pull/139829)
* Fix SQL client parsing of array header values [#143408](https://github.com/elastic/elasticsearch/pull/143408) (issues: [#143018](https://github.com/elastic/elasticsearch/issues/143018), [#143019](https://github.com/elastic/elasticsearch/issues/143019))
* Refresh PIT id after each response [#141736](https://github.com/elastic/elasticsearch/pull/141736)

Search:
* Add cancellation support to `IndicesRequestCache` [#141708](https://github.com/elastic/elasticsearch/pull/141708)
* Adjust the formula for "adaptive replica selection" [#144562](https://github.com/elastic/elasticsearch/pull/144562)
* Async Search: Ensure cleanup is also done against aliases [#146356](https://github.com/elastic/elasticsearch/pull/146356) (issue: [#146184](https://github.com/elastic/elasticsearch/issues/146184))
* Bugfix for CCS BWC in `SearchShardsAction` [#145820](https://github.com/elastic/elasticsearch/pull/145820)
* Bugfix: Deleted async search won't show on any API [#140385](https://github.com/elastic/elasticsearch/pull/140385) (issue: [#132423](https://github.com/elastic/elasticsearch/issues/132423))
* Collapse pathological regex quantifier stacking to prevent NFA construction OOM [#145452](https://github.com/elastic/elasticsearch/pull/145452)
* Fix `terminate_after` not honored for aggs when size=0 [#146199](https://github.com/elastic/elasticsearch/pull/146199) (issue: [#126665](https://github.com/elastic/elasticsearch/issues/126665))
* Fix bug parsing "request" parameter in clear cache API, it should clear the request cache only [#145726](https://github.com/elastic/elasticsearch/pull/145726)
* Fix nested aggregation `top_hits` with query `inner_hits` [#137351](https://github.com/elastic/elasticsearch/pull/137351) (issue: [#136893](https://github.com/elastic/elasticsearch/issues/136893))
* Fix pooled `SearchHits` leak in `MergeResult#writeTo` on transport version mismatch [#146431](https://github.com/elastic/elasticsearch/pull/146431) (issue: [#146420](https://github.com/elastic/elasticsearch/issues/146420))
* Fix: correctly serialise sparse field pruning options in mixed cluster scenarios [#147823](https://github.com/elastic/elasticsearch/pull/147823)
* Fixes an edge case in "_terms_enum" API for ip fields [#144308](https://github.com/elastic/elasticsearch/pull/144308) (issue: [#142811](https://github.com/elastic/elasticsearch/issues/142811))
* Fixes bug that prevented retrieving _inference_fields via _source_includes [#141534](https://github.com/elastic/elasticsearch/pull/141534) (issue: [#141075](https://github.com/elastic/elasticsearch/issues/141075))
* PIT: Throw error when unknown transport version is parsed [#141811](https://github.com/elastic/elasticsearch/pull/141811) (issue: [#140457](https://github.com/elastic/elasticsearch/issues/140457))
* Record stats for "adaptive replica selection" in batched queries [#144563](https://github.com/elastic/elasticsearch/pull/144563) (issue: [#144146](https://github.com/elastic/elasticsearch/issues/144146))
* Record stats for adaptive replica selection in dfs queries [#145070](https://github.com/elastic/elasticsearch/pull/145070)
* Remove Lucene99FlatBulkScoringVectorsReader [#146071](https://github.com/elastic/elasticsearch/pull/146071)
* Return 404 instead of 500 when scroll/PIT references nodes that have left the cluster. [#142405](https://github.com/elastic/elasticsearch/pull/142405)
* Update constant-value fields to support normalized wildcard queries [#141784](https://github.com/elastic/elasticsearch/pull/141784) (issue: [#138778](https://github.com/elastic/elasticsearch/issues/138778))
* Use query circuit breaker for wildcard/regexp determinization [#145427](https://github.com/elastic/elasticsearch/pull/145427) (issue: [#145128](https://github.com/elastic/elasticsearch/issues/145128))

Searchable Snapshots:
* Fix `SharedBytes` mmap leak by closing parent arena on close [#142460](https://github.com/elastic/elasticsearch/pull/142460)

Security:
* This changes extends the `read` index privilege to consistently cover all actions required to run cross-cluster search (CCS) queries. Users with the `read` index privilege will be able to run CCS queries irrespective of the `ccs_minimize_roundtrips` query parameter. [#141376](https://github.com/elastic/elasticsearch/pull/141376)

Snapshot/Restore:
* Ensure deletion of snapshot clone propagate state changes [#142192](https://github.com/elastic/elasticsearch/pull/142192)
* Finalize failed clone entries [#143024](https://github.com/elastic/elasticsearch/pull/143024) (issue: [#142919](https://github.com/elastic/elasticsearch/issues/142919))
* Fix incorrect totalTime when shard snapshot never started [#142361](https://github.com/elastic/elasticsearch/pull/142361)
* Fix read/write counts for copy in repo analysis [#140086](https://github.com/elastic/elasticsearch/pull/140086) (issue: [#126569](https://github.com/elastic/elasticsearch/issues/126569))
* Limit heap used tracking `IndexMetadata` deletions [#140394](https://github.com/elastic/elasticsearch/pull/140394) (issue: [#140018](https://github.com/elastic/elasticsearch/issues/140018))
* Synthesize `ShardId` for `SnapshotInfo` of failed clones [#142920](https://github.com/elastic/elasticsearch/pull/142920)
* Terminate Azure retries when node is shutting down [#142187](https://github.com/elastic/elasticsearch/pull/142187)
* Use `IllegalArgumentException` over `RepositoryException` for readonly-repository checks [#140200](https://github.com/elastic/elasticsearch/pull/140200)

Store:
* Fix potential NPE in `SyntheticIdField` empty token stream [#140556](https://github.com/elastic/elasticsearch/pull/140556) (issues: [#140624](https://github.com/elastic/elasticsearch/issues/140624), [#140665](https://github.com/elastic/elasticsearch/issues/140665), [#140492](https://github.com/elastic/elasticsearch/issues/140492))

TSDB:
* Replace `IllegalStateException` with `IllegalArgumentException` for conflicting time series metadata [#142370](https://github.com/elastic/elasticsearch/pull/142370)
* Retrieve routing hash from synthetic id for translog operations [#140221](https://github.com/elastic/elasticsearch/pull/140221)

Task Management:
* Ensure cancellation reason visible when task is canceled [#144629](https://github.com/elastic/elasticsearch/pull/144629) (issue: [#142079](https://github.com/elastic/elasticsearch/issues/142079))

Transform:
* Exclude clusters in license check [#143146](https://github.com/elastic/elasticsearch/pull/143146) (issues: [#114514](https://github.com/elastic/elasticsearch/issues/114514), [#114509](https://github.com/elastic/elasticsearch/issues/114509))

Vector Search:
* Check for support for native vector ops before calling them [#142036](https://github.com/elastic/elasticsearch/pull/142036) (issue: [#141863](https://github.com/elastic/elasticsearch/issues/141863))
* Fix AVX-512 fpclass mask to classify negative infinity as negative in MIP scoring [#142514](https://github.com/elastic/elasticsearch/pull/142514) (issue: [#142289](https://github.com/elastic/elasticsearch/issues/142289))
* Fix BBQ and INT4 bulk scorers to use sparse vector resolution [#145779](https://github.com/elastic/elasticsearch/pull/145779) (issue: [#145797](https://github.com/elastic/elasticsearch/issues/145797))
* Fix NPE in GPU resource pool when CuVSResources creation fails [#146632](https://github.com/elastic/elasticsearch/pull/146632)
* Fix NPE when having double nested field with knn query [#146933](https://github.com/elastic/elasticsearch/pull/146933) (issue: [#141830](https://github.com/elastic/elasticsearch/issues/141830))
* Fix `PosixCloseableMappedByteBuffer.slice()` to preserve concrete type [#147903](https://github.com/elastic/elasticsearch/pull/147903)
* Fix int overflow in vector similarity bounds checks for segments larger than 2GB [#143241](https://github.com/elastic/elasticsearch/pull/143241) (issue: [#143232](https://github.com/elastic/elasticsearch/issues/143232))
* Fix integer overflow in CuVSResourceManager.estimateNNDescentMemory [#147559](https://github.com/elastic/elasticsearch/pull/147559)
* Fix intercepted query cases that can create orphaned unique async action consumers [#145577](https://github.com/elastic/elasticsearch/pull/145577) (issue: [#145444](https://github.com/elastic/elasticsearch/issues/145444))
* Only use `MemorySegment` scorers when slices can be obtained from the `IndexInput` [#145343](https://github.com/elastic/elasticsearch/pull/145343)
* [DiskBBQ] Fix `offHeap` size for empty indices [#146347](https://github.com/elastic/elasticsearch/pull/146347)
* [DiskBBQ] Fix bug in `NeighborQueue#popRawAndAddRaw` [#145324](https://github.com/elastic/elasticsearch/pull/145324)
* [DiskBBQ] Wait for queue saturation in `MaxScoreTopKnnCollector` [#145341](https://github.com/elastic/elasticsearch/pull/145341)

Watcher:
* Clear watch schedules when starting trigger engine [#145325](https://github.com/elastic/elasticsearch/pull/145325) (issues: [#137562](https://github.com/elastic/elasticsearch/issues/137562), [#131964](https://github.com/elastic/elasticsearch/issues/131964))



## 9.3.4 [elasticsearch-9.3.4-release-notes]

### Features and enhancements [elasticsearch-9.3.4-features-enhancements]

Aggregations:
* Bump heap usage limits for INLINE STATS [#144679](https://github.com/elastic/elasticsearch/pull/144679)

ES|QL:
* Skip time series field type merge for non-TS agg queries [#143262](https://github.com/elastic/elasticsearch/pull/143262)

Packaging:
* Update bundled JDK to Java 26 [#146167](https://github.com/elastic/elasticsearch/pull/146167)


### Fixes [elasticsearch-9.3.4-fixes]

EQL:
* Fix propagation of filters on join keys for missing events [#145813](https://github.com/elastic/elasticsearch/pull/145813) (issue: [#145402](https://github.com/elastic/elasticsearch/issues/145402))

ES|QL:
* Do not discard disjunction conditions when is null/is not null might invalidate them [#145941](https://github.com/elastic/elasticsearch/pull/145941)
* Don't use a Literal for `constant_keyword` fields when used inside full-text functions [#145632](https://github.com/elastic/elasticsearch/pull/145632) (issue: [#145570](https://github.com/elastic/elasticsearch/issues/145570))
* ESQL - Fix performance loading source when vectors are excluded [#146223](https://github.com/elastic/elasticsearch/pull/146223) (issue: [#145799](https://github.com/elastic/elasticsearch/issues/145799))
* Fix handling of values on the time bucket boundaries for ES|QL increase [#145794](https://github.com/elastic/elasticsearch/pull/145794)
* Fix nested fields loading under NULLIFY [#145741](https://github.com/elastic/elasticsearch/pull/145741) (issue: [#142616](https://github.com/elastic/elasticsearch/issues/142616))
* Fix rate/increase single-value bucket handling for delta temporality [#146518](https://github.com/elastic/elasticsearch/pull/146518)
* Fix starts_with/ends_with with special chars [#146348](https://github.com/elastic/elasticsearch/pull/146348) (issue: [#130851](https://github.com/elastic/elasticsearch/issues/130851))
* Keywords mv count fix [#145390](https://github.com/elastic/elasticsearch/pull/145390)

Infra/Core:
* Throw a 400 error for malformed parsing input when missing element end [#145777](https://github.com/elastic/elasticsearch/pull/145777)

Ingest Node:
* Fix pipeline resolution cache for bulk requests [#144648](https://github.com/elastic/elasticsearch/pull/144648)
* Fix waiting for enrich policy execution for users without the `monitor` privilege [#145751](https://github.com/elastic/elasticsearch/pull/145751)

Machine Learning:
* Omit uncomputed model stats [#146186](https://github.com/elastic/elasticsearch/pull/146186)

Mapping:
* Fix match only text decoding surrogate pairs [#146567](https://github.com/elastic/elasticsearch/pull/146567) (issue: [#146538](https://github.com/elastic/elasticsearch/issues/146538))

Reindex:
* Restore initial thread context during reindex etc [#146134](https://github.com/elastic/elasticsearch/pull/146134)

Search:
* Add cancellation support to `IndicesRequestCache` [#141708](https://github.com/elastic/elasticsearch/pull/141708)
* Collapse pathological regex quantifier stacking to prevent NFA construction OOM [#145452](https://github.com/elastic/elasticsearch/pull/145452)
* Fix `terminate_after` not honored for aggs when size=0 [#146199](https://github.com/elastic/elasticsearch/pull/146199) (issue: [#126665](https://github.com/elastic/elasticsearch/issues/126665))
* Fix bug parsing "request" parameter in clear cache API, it should clear the request cache only [#145726](https://github.com/elastic/elasticsearch/pull/145726)
* Use query circuit breaker for wildcard/regexp determinization [#145427](https://github.com/elastic/elasticsearch/pull/145427) (issue: [#145128](https://github.com/elastic/elasticsearch/issues/145128))

Snapshot/Restore:
* Use `IllegalArgumentException` over `RepositoryException` for readonly-repository checks [#140200](https://github.com/elastic/elasticsearch/pull/140200)

TSDB:
* Replace `IllegalStateException` with `IllegalArgumentException` for conflicting time series metadata [#142370](https://github.com/elastic/elasticsearch/pull/142370)

Vector Search:
* Fix NPE in GPU resource pool when CuVSResources creation fails [#146632](https://github.com/elastic/elasticsearch/pull/146632)
* Fix NPE when having double nested field with knn query [#146933](https://github.com/elastic/elasticsearch/pull/146933) (issue: [#141830](https://github.com/elastic/elasticsearch/issues/141830))
* [DiskBBQ] Fix `offHeap` size for empty indices [#146347](https://github.com/elastic/elasticsearch/pull/146347)
* [DiskBBQ] Wait for queue saturation in `MaxScoreTopKnnCollector` [#145341](https://github.com/elastic/elasticsearch/pull/145341)



## 9.2.8 [elasticsearch-9.2.8-release-notes]

### Features and enhancements [elasticsearch-9.2.8-features-enhancements]

Authentication:
* Improve SAML error handling by adding metadata [#137598](https://github.com/elastic/elasticsearch/pull/137598) (issue: [#128179](https://github.com/elastic/elasticsearch/issues/128179))
* In-response-to in saml successful response [#137599](https://github.com/elastic/elasticsearch/pull/137599) (issue: [#128179](https://github.com/elastic/elasticsearch/issues/128179))

Security:
* Skip automaton construction for literal resource strings in application privilege checks [#144685](https://github.com/elastic/elasticsearch/pull/144685)


### Fixes [elasticsearch-9.2.8-fixes]

CAT APIs:
* Fix `ArrayIndexOutOfBoundsException` in cat nodes for partial load average arrays [#144859](https://github.com/elastic/elasticsearch/pull/144859)

CCR:
* CCR follower index needs to copy transport version from CCR leader index [#145035](https://github.com/elastic/elasticsearch/pull/145035)

ES|QL:
* Cancel async query on expiry [#143016](https://github.com/elastic/elasticsearch/pull/143016) (issue: [#142662](https://github.com/elastic/elasticsearch/issues/142662))
* Reduce `LuceneOperator.Status` memory consumption with large QueryDSL queries [#143175](https://github.com/elastic/elasticsearch/pull/143175) (issue: [#143164](https://github.com/elastic/elasticsearch/issues/143164))

FIPS:
* Fix createLDAPCertStore failing in FIPS mode [#144453](https://github.com/elastic/elasticsearch/pull/144453) (issues: [#144376](https://github.com/elastic/elasticsearch/issues/144376), [#144377](https://github.com/elastic/elasticsearch/issues/144377))

Geo:
* Fix `geo_centroid` over `geo_shape` merging multiple shards [#144637](https://github.com/elastic/elasticsearch/pull/144637) (issue: [#144504](https://github.com/elastic/elasticsearch/issues/144504))

Infra/Core:
* Fix system index mapping update for reindexed indices after migration [#144782](https://github.com/elastic/elasticsearch/pull/144782) (issue: [#144764](https://github.com/elastic/elasticsearch/issues/144764))

Machine Learning:
* Fix anomaly detection jobs stuck in opening by continously retrying to set the state to opened. [#139668](https://github.com/elastic/elasticsearch/pull/139668)
* [Inference API] Support chunking settings for sparse embeddings in custom service [#138776](https://github.com/elastic/elasticsearch/pull/138776)

Search:
* Fix `ArrayIndexOutOfBoundsException` in fetch phase with partial results [#144385](https://github.com/elastic/elasticsearch/pull/144385) (issue: [#140495](https://github.com/elastic/elasticsearch/issues/140495))
* Fix circuit breaker leak in percolator query construction [#144827](https://github.com/elastic/elasticsearch/pull/144827)
* Fix request cache invalidation to use ES cache helper consistently [#144581](https://github.com/elastic/elasticsearch/pull/144581)
* Fix wrong return value in `ContextIndexSearcher.totalTermFreq` [#144333](https://github.com/elastic/elasticsearch/pull/144333)

Snapshot/Restore:
* Fix up exception messages in `AzureBlobStore` [#144654](https://github.com/elastic/elasticsearch/pull/144654)

Vector Search:
* [DiskBBQ] Fix index sorting on flush [#144938](https://github.com/elastic/elasticsearch/pull/144938)
* [DiskBBQ] Fix index sorting on flush (2nd attempt) [#145076](https://github.com/elastic/elasticsearch/pull/145076)

Watcher:
* Validate Watcher Proxy Allowlist [#144759](https://github.com/elastic/elasticsearch/pull/144759)



## 9.3.3 [elasticsearch-9.3.3-release-notes]

### Features and enhancements [elasticsearch-9.3.3-features-enhancements]

Security:
* Skip automaton construction for literal resource strings in application privilege checks [#144685](https://github.com/elastic/elasticsearch/pull/144685)


### Fixes [elasticsearch-9.3.3-fixes]

CAT APIs:
* Fix `ArrayIndexOutOfBoundsException` in cat nodes for partial load average arrays [#144859](https://github.com/elastic/elasticsearch/pull/144859)

CCR:
* CCR follower index needs to copy transport version from CCR leader index [#145035](https://github.com/elastic/elasticsearch/pull/145035)

ES|QL:
* Cancel async query on expiry [#143016](https://github.com/elastic/elasticsearch/pull/143016) (issue: [#142662](https://github.com/elastic/elasticsearch/issues/142662))
* Don't over-alloc when unpacking dimension values [#144525](https://github.com/elastic/elasticsearch/pull/144525)
* ESQL: Fix incorrectly optimized fork with nullify unmapped_fields [#143030](https://github.com/elastic/elasticsearch/pull/143030) (issue: [#142762](https://github.com/elastic/elasticsearch/issues/142762))
* ESQL: Fix null comparison type checking [#140660](https://github.com/elastic/elasticsearch/pull/140660) (issue: [#140460](https://github.com/elastic/elasticsearch/issues/140460))
* Fix field caps incorrectly synthesizing object parents under subobjects:false passthrough mappers [#144183](https://github.com/elastic/elasticsearch/pull/144183) (issue: [#144179](https://github.com/elastic/elasticsearch/issues/144179))
* Reduce `LuceneOperator.Status` memory consumption with large QueryDSL queries [#143175](https://github.com/elastic/elasticsearch/pull/143175) (issue: [#143164](https://github.com/elastic/elasticsearch/issues/143164))

FIPS:
* Fix createLDAPCertStore failing in FIPS mode [#144453](https://github.com/elastic/elasticsearch/pull/144453) (issues: [#144376](https://github.com/elastic/elasticsearch/issues/144376), [#144377](https://github.com/elastic/elasticsearch/issues/144377))

Geo:
* Fix `geo_centroid` over `geo_shape` merging multiple shards [#144637](https://github.com/elastic/elasticsearch/pull/144637) (issue: [#144504](https://github.com/elastic/elasticsearch/issues/144504))

Infra/Core:
* Fix system index mapping update for reindexed indices after migration [#144782](https://github.com/elastic/elasticsearch/pull/144782) (issue: [#144764](https://github.com/elastic/elasticsearch/issues/144764))

Machine Learning:
* Fix "reset anomaly detection API" crashing when only colliding indices exist [#144545](https://github.com/elastic/elasticsearch/pull/144545) (issue: [#144544](https://github.com/elastic/elasticsearch/issues/144544))

Mapping:
* Lazily create matcher in `BinaryDvConfirmedQuery` [#144698](https://github.com/elastic/elasticsearch/pull/144698)

Search:
* Fix `ArrayIndexOutOfBoundsException` in fetch phase with partial results [#144385](https://github.com/elastic/elasticsearch/pull/144385) (issue: [#140495](https://github.com/elastic/elasticsearch/issues/140495))
* Fix circuit breaker leak in percolator query construction [#144827](https://github.com/elastic/elasticsearch/pull/144827)
* Fix request cache invalidation to use ES cache helper consistently [#144581](https://github.com/elastic/elasticsearch/pull/144581)
* Fix wrong return value in `ContextIndexSearcher.totalTermFreq` [#144333](https://github.com/elastic/elasticsearch/pull/144333)

Snapshot/Restore:
* Fix up exception messages in `AzureBlobStore` [#144654](https://github.com/elastic/elasticsearch/pull/144654)

Vector Search:
* Fix `dense_vector` default index options when using BFLOAT16 [#145202](https://github.com/elastic/elasticsearch/pull/145202) (issue: [#145204](https://github.com/elastic/elasticsearch/issues/145204))
* [DiskBBQ] Fix index sorting on flush [#144938](https://github.com/elastic/elasticsearch/pull/144938)
* [DiskBBQ] Fix index sorting on flush (2nd attempt) [#145076](https://github.com/elastic/elasticsearch/pull/145076)



## 9.2.7 [elasticsearch-9.2.7-release-notes]

### Features and enhancements [elasticsearch-9.2.7-features-enhancements]

Authentication:
* Bump Kiota Libs [#143556](https://github.com/elastic/elasticsearch/pull/143556)

Authorization:
* [JupiterOne] Add `manage`, `create_index`, `read`, `index`, `write`, `delete`, permission for third party agent indices `kibana_system` [#140049](https://github.com/elastic/elasticsearch/pull/140049)
* [Sentinel One] Add `manage`, `create_index`, `read`, `index`, `write`, `delete`, permission for third-party agent indices in the `Kibana system` to support the unified alert data stream. [#142648](https://github.com/elastic/elasticsearch/pull/142648)

Monitoring:
* Apm-server: update monitor mappings to include new TBS metrics [#140700](https://github.com/elastic/elasticsearch/pull/140700)

Search:
* Fix nested object float arrays being mapped to dense vectors when they are mapped in dynamic template mappings [#143733](https://github.com/elastic/elasticsearch/pull/143733) (issue: [#143732](https://github.com/elastic/elasticsearch/issues/143732))

Transform:
* Skip checkpoint query filter when `runtime_mappings` are present [#142452](https://github.com/elastic/elasticsearch/pull/142452)


### Fixes [elasticsearch-9.2.7-fixes]

Aggregations:
* Fix `ClassCastException` when merging `TopHits` with mixed sort field types [#141919](https://github.com/elastic/elasticsearch/pull/141919) (issue: [#141714](https://github.com/elastic/elasticsearch/issues/141714))

Data streams:
* Apm-data: explicit map of `timestamp.us` to long [#143173](https://github.com/elastic/elasticsearch/pull/143173)

ES|QL:
* ESQL - enable zero_terms_query option in MATCH function [#143668](https://github.com/elastic/elasticsearch/pull/143668) (issue: [#143070](https://github.com/elastic/elasticsearch/issues/143070))
* Promptly clean up CCS exchange sinks [#143325](https://github.com/elastic/elasticsearch/pull/143325)

Machine Learning:
* Fix Duplicate ML Model Allocations on Same Node [#142872](https://github.com/elastic/elasticsearch/pull/142872)
* Fixed stats API to use correct allocation count for `required_native_memory_bytes` calculation [#143077](https://github.com/elastic/elasticsearch/pull/143077) (issue: [#107831](https://github.com/elastic/elasticsearch/issues/107831))

SQL:
* Fix `QlIllegalArgumentException` with non-foldable date range queries [#142386](https://github.com/elastic/elasticsearch/pull/142386) (issue: [#137365](https://github.com/elastic/elasticsearch/issues/137365))

Search:
* Add circuit breaker for query construction to prevent OOM from automaton-based queries [#142150](https://github.com/elastic/elasticsearch/pull/142150)
* Add timeout support for KNN searches in the DFS phase [#142925](https://github.com/elastic/elasticsearch/pull/142925)

Security:
* Disable CAE in microsoft-graph-authz plugin [#142848](https://github.com/elastic/elasticsearch/pull/142848) (issue: [#142743](https://github.com/elastic/elasticsearch/issues/142743))
* Fix use-after-free in `SearchApplicationIndexService` buffer lifecycle [#143134](https://github.com/elastic/elasticsearch/pull/143134)

Snapshot/Restore:
* Fix cancellation race in `CancellableRateLimitedFluxIterator` [#141974](https://github.com/elastic/elasticsearch/pull/141974)

Transform:
* [ML]Fix latest transforms disregarding updates when sort and sync fields are non-monotonic [#142856](https://github.com/elastic/elasticsearch/pull/142856) (issue: [#90643](https://github.com/elastic/elasticsearch/issues/90643))



## 9.3.2 [elasticsearch-9.3.2-release-notes]

### Features and enhancements [elasticsearch-9.3.2-features-enhancements]

Authentication:
* Bump Kiota Libs [#143556](https://github.com/elastic/elasticsearch/pull/143556)

Authorization:
* [JupiterOne] Add `manage`, `create_index`, `read`, `index`, `write`, `delete`, permission for third party agent indices `kibana_system` [#140049](https://github.com/elastic/elasticsearch/pull/140049)
* [Sentinel One] Add `manage`, `create_index`, `read`, `index`, `write`, `delete`, permission for third-party agent indices in the `Kibana system` to support the unified alert data stream. [#142648](https://github.com/elastic/elasticsearch/pull/142648)

Monitoring:
* Apm-server: update monitor mappings to include new TBS metrics [#140700](https://github.com/elastic/elasticsearch/pull/140700)

Search:
* Fix nested object float arrays being mapped to dense vectors when they are mapped in dynamic template mappings [#143733](https://github.com/elastic/elasticsearch/pull/143733) (issue: [#143732](https://github.com/elastic/elasticsearch/issues/143732))

Transform:
* Skip checkpoint query filter when `runtime_mappings` are present [#142452](https://github.com/elastic/elasticsearch/pull/142452)


### Fixes [elasticsearch-9.3.2-fixes]

Aggregations:
* Fix `ClassCastException` when merging `TopHits` with mixed sort field types [#141919](https://github.com/elastic/elasticsearch/pull/141919) (issue: [#141714](https://github.com/elastic/elasticsearch/issues/141714))

CCS:
* Fix: `_resolve/index API` should be able to accept an empty body [#143159](https://github.com/elastic/elasticsearch/pull/143159)

Data streams:
* Apm-data: explicit map of `timestamp.us` to long [#143173](https://github.com/elastic/elasticsearch/pull/143173)
* Expand DLM user to allow interaction with .workflows-events [#143958](https://github.com/elastic/elasticsearch/pull/143958)

ES|QL:
* Account for missing `StubRelation` due to `SurrogateExpressions` replacement [#142882](https://github.com/elastic/elasticsearch/pull/142882) (issue: [#142219](https://github.com/elastic/elasticsearch/issues/142219))
* ESQL - enable zero_terms_query option in MATCH function [#143668](https://github.com/elastic/elasticsearch/pull/143668) (issue: [#143070](https://github.com/elastic/elasticsearch/issues/143070))
* Fix KQL/QSTR with unmapped fields in NULLIFY mode [#143399](https://github.com/elastic/elasticsearch/pull/143399) (issues: [#142968](https://github.com/elastic/elasticsearch/issues/142968), [#142959](https://github.com/elastic/elasticsearch/issues/142959))
* Fix incorrect nullify with unmapped fields [#142300](https://github.com/elastic/elasticsearch/pull/142300) (issue: [#141870](https://github.com/elastic/elasticsearch/issues/141870))
* Fix nullify where in stats [#144029](https://github.com/elastic/elasticsearch/pull/144029) (issue: [#143991](https://github.com/elastic/elasticsearch/issues/143991))
* Fix unresolved name pattern [#143210](https://github.com/elastic/elasticsearch/pull/143210)
* Promptly clean up CCS exchange sinks [#143325](https://github.com/elastic/elasticsearch/pull/143325)
* Skip nullifying aliases for Aggregate groups. [#141340](https://github.com/elastic/elasticsearch/pull/141340)
* TS command ignores aliases in BY [#143489](https://github.com/elastic/elasticsearch/pull/143489)

Highlighting:
* Fix `UnsupportedOperationException` when using a `plain` highlighter with a query on a field used for index sorting (`index.sort.*`).  [#143680](https://github.com/elastic/elasticsearch/pull/143680)

Machine Learning:
* Fix Duplicate ML Model Allocations on Same Node [#142872](https://github.com/elastic/elasticsearch/pull/142872)
* Fixed stats API to use correct allocation count for `required_native_memory_bytes` calculation [#143077](https://github.com/elastic/elasticsearch/pull/143077) (issue: [#107831](https://github.com/elastic/elasticsearch/issues/107831))

Mapping:
* Apply the source filter on metadata field mappers when loading from synthetic source [#143726](https://github.com/elastic/elasticsearch/pull/143726) (issue: [#143464](https://github.com/elastic/elasticsearch/issues/143464))

Search:
* Add circuit breaker for query construction to prevent OOM from automaton-based queries [#142150](https://github.com/elastic/elasticsearch/pull/142150)
* Add timeout support for KNN searches in the DFS phase [#142925](https://github.com/elastic/elasticsearch/pull/142925)

Security:
* Disable CAE in microsoft-graph-authz plugin [#142848](https://github.com/elastic/elasticsearch/pull/142848) (issue: [#142743](https://github.com/elastic/elasticsearch/issues/142743))
* Fix use-after-free in `SearchApplicationIndexService` buffer lifecycle [#143134](https://github.com/elastic/elasticsearch/pull/143134)

Snapshot/Restore:
* Fix cancellation race in `CancellableRateLimitedFluxIterator` [#141974](https://github.com/elastic/elasticsearch/pull/141974)

Transform:
* [ML]Fix latest transforms disregarding updates when sort and sync fields are non-monotonic [#142856](https://github.com/elastic/elasticsearch/pull/142856) (issue: [#90643](https://github.com/elastic/elasticsearch/issues/90643))

Vector Search:
* Fix GPU merge `ClassCastException` with wrapped directories [#143531](https://github.com/elastic/elasticsearch/pull/143531)



## 9.2.6 [elasticsearch-9.2.6-release-notes]

### Features and enhancements [elasticsearch-9.2.6-features-enhancements]

Packaging:
* Updating bundled jdk version to 25.0.2+10 [#142500](https://github.com/elastic/elasticsearch/pull/142500)


### Fixes [elasticsearch-9.2.6-fixes]

Cluster Coordination:
* Suppress success callback when failing master task [#142042](https://github.com/elastic/elasticsearch/pull/142042)

ES|QL:
* Avoid a possible NPE by throwing an EIAE instead with more info [#141711](https://github.com/elastic/elasticsearch/pull/141711) (issue: [#141267](https://github.com/elastic/elasticsearch/issues/141267))
* Deep copy `BytesRef` when creating a constant vector block [#141242](https://github.com/elastic/elasticsearch/pull/141242) (issues: [#140615](https://github.com/elastic/elasticsearch/issues/140615), [#140809](https://github.com/elastic/elasticsearch/issues/140809), [#140621](https://github.com/elastic/elasticsearch/issues/140621))
* Dynamically grow hash in linear counting in HLL [#142047](https://github.com/elastic/elasticsearch/pull/142047) (issue: [#41847](https://github.com/elastic/elasticsearch/issues/41847))
* ESQL fix TO_IP leading_zeros=octal parsing [#141776](https://github.com/elastic/elasticsearch/pull/141776) (issue: [#141627](https://github.com/elastic/elasticsearch/issues/141627))
* Fix IP_PREFIX function leaking data in scratch [#141940](https://github.com/elastic/elasticsearch/pull/141940) (issue: [#141628](https://github.com/elastic/elasticsearch/issues/141628))
* Fix NPE with null field parameter [#142328](https://github.com/elastic/elasticsearch/pull/142328) (issue: [#142281](https://github.com/elastic/elasticsearch/issues/142281))
* Fix bug with multiple spatial aggs filtering in ES|QL [#142332](https://github.com/elastic/elasticsearch/pull/142332) (issue: [#142329](https://github.com/elastic/elasticsearch/issues/142329))

Inference:
* [Inference API] Do not write "task" field in Jina embedding request if unsupported [#142181](https://github.com/elastic/elasticsearch/pull/142181)
* [Inference API] Fix `ChunkingSettings` field missing from `ModelConfigurations` equals method [#142238](https://github.com/elastic/elasticsearch/pull/142238)
* [Inference API] Prevent trailing slashes from being included in URLs [#141692](https://github.com/elastic/elasticsearch/pull/141692)

Infra/Core:
* Reindexing older indices with percolator fields clears migration assistant errors [#141539](https://github.com/elastic/elasticsearch/pull/141539)

Infra/Logging:
* Fix cluster name in ECS upgrade [#141792](https://github.com/elastic/elasticsearch/pull/141792)

Machine Learning:
* Add missing `job_id` filter to Anomaly Detection data deleter [#138160](https://github.com/elastic/elasticsearch/pull/138160)
* Reduce locking when persisting ML job statistics [#141519](https://github.com/elastic/elasticsearch/pull/141519) (issue: [#140511](https://github.com/elastic/elasticsearch/issues/140511))

Mapping:
* Allow shadowing time series metrics and dimension in non time series indexing [#141549](https://github.com/elastic/elasticsearch/pull/141549) (issue: [#140882](https://github.com/elastic/elasticsearch/issues/140882))

Ranking:
* Fixing for NPE when there is no query specified for the standard retriever [#142479](https://github.com/elastic/elasticsearch/pull/142479) (issue: [#142336](https://github.com/elastic/elasticsearch/issues/142336))
* Implement comprehensive top N parameter handling for text similarity reranker [#142039](https://github.com/elastic/elasticsearch/pull/142039)

Search:
* Ensure Rewriteable.rewriteAndFetch listeners are not executed on transport threads [#141904](https://github.com/elastic/elasticsearch/pull/141904)
* Fix Top Hits Incompatible Field Types on Sort Across Indices [#142046](https://github.com/elastic/elasticsearch/pull/142046) (issue: [#141906](https://github.com/elastic/elasticsearch/issues/141906))
* Fix handling empty collapse construct [#141973](https://github.com/elastic/elasticsearch/pull/141973) (issue: [#139299](https://github.com/elastic/elasticsearch/issues/139299))
* Prevent large CancelTasksRequest descriptions by truncating nodes and actions [#141815](https://github.com/elastic/elasticsearch/pull/141815)
* Reduce cancellation check interval in `CancellableBulkScorer` for better responsiveness [#141747](https://github.com/elastic/elasticsearch/pull/141747)

Snapshot/Restore:
* Ensure paused shard snapshot can be deleted [#141408](https://github.com/elastic/elasticsearch/pull/141408)

Transform:
* Fix transform producing empty dest index when source query references runtime fields [#142450](https://github.com/elastic/elasticsearch/pull/142450) (issue: [#113156](https://github.com/elastic/elasticsearch/issues/113156))
* Fix transform validation to reject PUT and `_start` when user lacks remote index permissions [#142403](https://github.com/elastic/elasticsearch/pull/142403) (issue: [#95367](https://github.com/elastic/elasticsearch/issues/95367))



## 9.3.1 [elasticsearch-9.3.1-release-notes]

### Features and enhancements [elasticsearch-9.3.1-features-enhancements]

ES|QL:
* Fix ILM's 'skipping policy' logging level [#141890](https://github.com/elastic/elasticsearch/pull/141890) (issue: [#141876](https://github.com/elastic/elasticsearch/issues/141876))

Packaging:
* Updating bundled jdk version to 25.0.2+10 [#142500](https://github.com/elastic/elasticsearch/pull/142500)


### Fixes [elasticsearch-9.3.1-fixes]

Allocation:
* Don't overwrite decision with `NOT_PREFERRED` unless its an improvement [#141565](https://github.com/elastic/elasticsearch/pull/141565)

Cluster Coordination:
* Suppress success callback when failing master task [#142042](https://github.com/elastic/elasticsearch/pull/142042)

Data streams:
* Allow `include_source_on_error` param on logs streams [#141391](https://github.com/elastic/elasticsearch/pull/141391) (issue: [#141360](https://github.com/elastic/elasticsearch/issues/141360))

ES|QL:
* Avoid a possible NPE by throwing an EIAE instead with more info [#141711](https://github.com/elastic/elasticsearch/pull/141711) (issue: [#141267](https://github.com/elastic/elasticsearch/issues/141267))
* Deep copy `BytesRef` when creating a constant vector block [#141242](https://github.com/elastic/elasticsearch/pull/141242) (issues: [#140615](https://github.com/elastic/elasticsearch/issues/140615), [#140809](https://github.com/elastic/elasticsearch/issues/140809), [#140621](https://github.com/elastic/elasticsearch/issues/140621))
* Dynamically grow hash in linear counting in HLL [#142047](https://github.com/elastic/elasticsearch/pull/142047) (issue: [#41847](https://github.com/elastic/elasticsearch/issues/41847))
* ESQL fix TO_IP leading_zeros=octal parsing [#141776](https://github.com/elastic/elasticsearch/pull/141776) (issue: [#141627](https://github.com/elastic/elasticsearch/issues/141627))
* Fix IP_PREFIX function leaking data in scratch [#141940](https://github.com/elastic/elasticsearch/pull/141940) (issue: [#141628](https://github.com/elastic/elasticsearch/issues/141628))
* Fix NPE with null field parameter [#142328](https://github.com/elastic/elasticsearch/pull/142328) (issue: [#142281](https://github.com/elastic/elasticsearch/issues/142281))
* Fix TS bug when grouping on aliases [#141568](https://github.com/elastic/elasticsearch/pull/141568)
* Fix bug with multiple spatial aggs filtering in ES|QL [#142332](https://github.com/elastic/elasticsearch/pull/142332) (issue: [#142329](https://github.com/elastic/elasticsearch/issues/142329))
* Fix injected attributes's IDs in `UnionAll` branches [#141262](https://github.com/elastic/elasticsearch/pull/141262)
* Remove incorrect inline stats pruning [#141056](https://github.com/elastic/elasticsearch/pull/141056) (issues: [#140757](https://github.com/elastic/elasticsearch/issues/140757), [#139359](https://github.com/elastic/elasticsearch/issues/139359))

Inference:
* [Inference API] Do not write "task" field in Jina embedding request if unsupported [#142181](https://github.com/elastic/elasticsearch/pull/142181)
* [Inference API] Fix `ChunkingSettings` field missing from `ModelConfigurations` equals method [#142238](https://github.com/elastic/elasticsearch/pull/142238)
* [Inference API] Prevent trailing slashes from being included in URLs [#141692](https://github.com/elastic/elasticsearch/pull/141692)

Infra/Core:
* Reindexing older indices with percolator fields clears migration assistant errors [#141539](https://github.com/elastic/elasticsearch/pull/141539)

Infra/Logging:
* Fix cluster name in ECS upgrade [#141792](https://github.com/elastic/elasticsearch/pull/141792)

Machine Learning:
* Evict old models from the cache before loading new [#140844](https://github.com/elastic/elasticsearch/pull/140844)
* Reduce locking when persisting ML job statistics [#141519](https://github.com/elastic/elasticsearch/pull/141519) (issue: [#140511](https://github.com/elastic/elasticsearch/issues/140511))

Mapping:
* Allow shadowing time series metrics and dimension in non time series indexing [#141549](https://github.com/elastic/elasticsearch/pull/141549) (issue: [#140882](https://github.com/elastic/elasticsearch/issues/140882))

Ranking:
* Fixing for NPE when there is no query specified for the standard retriever [#142479](https://github.com/elastic/elasticsearch/pull/142479) (issue: [#142336](https://github.com/elastic/elasticsearch/issues/142336))
* Implement comprehensive top N parameter handling for text similarity reranker [#142039](https://github.com/elastic/elasticsearch/pull/142039)

SQL:
* Fix `QlIllegalArgumentException` with non-foldable date range queries [#142386](https://github.com/elastic/elasticsearch/pull/142386) (issue: [#137365](https://github.com/elastic/elasticsearch/issues/137365))

Search:
* Ensure Rewriteable.rewriteAndFetch listeners are not executed on transport threads [#141904](https://github.com/elastic/elasticsearch/pull/141904)
* Fix Top Hits Incompatible Field Types on Sort Across Indices [#142046](https://github.com/elastic/elasticsearch/pull/142046) (issue: [#141906](https://github.com/elastic/elasticsearch/issues/141906))
* Fix handling empty collapse construct [#141973](https://github.com/elastic/elasticsearch/pull/141973) (issue: [#139299](https://github.com/elastic/elasticsearch/issues/139299))
* Prevent large CancelTasksRequest descriptions by truncating nodes and actions [#141815](https://github.com/elastic/elasticsearch/pull/141815)
* Reduce cancellation check interval in `CancellableBulkScorer` for better responsiveness [#141747](https://github.com/elastic/elasticsearch/pull/141747)

Security:
* Fix built-in roles sync to retry on lock contention instead of silently discarding pending updates [#142433](https://github.com/elastic/elasticsearch/pull/142433)

Snapshot/Restore:
* Ensure paused shard snapshot can be deleted [#141408](https://github.com/elastic/elasticsearch/pull/141408)
* Terminate GCS retries when node is shutting down [#142193](https://github.com/elastic/elasticsearch/pull/142193)
* Terminate S3 get blob retries when node is shutting down [#142186](https://github.com/elastic/elasticsearch/pull/142186)

Transform:
* Fix transform producing empty dest index when source query references runtime fields [#142450](https://github.com/elastic/elasticsearch/pull/142450) (issue: [#113156](https://github.com/elastic/elasticsearch/issues/113156))
* Fix transform validation to reject PUT and `_start` when user lacks remote index permissions [#142403](https://github.com/elastic/elasticsearch/pull/142403) (issue: [#95367](https://github.com/elastic/elasticsearch/issues/95367))

Vector Search:
* [GPU] Handle segments too big for MSAI segment access [#141872](https://github.com/elastic/elasticsearch/pull/141872) (issue: [#141746](https://github.com/elastic/elasticsearch/issues/141746))



## 9.3.0 [elasticsearch-9.3.0-release-notes]

### Highlights [elasticsearch-9.3.0-highlights]

::::{dropdown} Add CEF processor to Ingest node
The `cef` ingest processor parses a CEF (Common Event Format) message into a structured JSON object. It follows the CEF specification to extract fields such as device vendor, device product, device version, signature ID, name, severity, and extension fields. This allows users to easily analyze and visualize CEF-formatted logs within Elasticsearch and Kibana.
::::

::::{dropdown} Evaluate time series aggregation functions over sliding windows
Time series aggregations in ES|QL can be optionally calculated over a sliding time window. Using a window
larger than the time bucket interval reduces jitter in dashboards, by taking a larger number of data points into
account.

Windows can be specified in all supported time series aggregations, as a second argument. For instance, the
following ES|QL query calculates the average rate of requests per host every minute, using a 10-minute window:

TS metrics
| WHERE TRANGE(1h)
| STATS avg(rate(requests, 10m)) BY TBUCKET(1m), host

Acceptable window values are currently limited to multiples of the time bucket value (e.g. `BUCKET` or `TBUCKET`),
as specified in the BY-clause. If no window is provided, it's implicitly set to the time bucket value,
matching existing behavior.
::::

::::{dropdown} New exponential_histogram field type for native OpenTelemetry exponential histogram support
A new `exponential_histogram` field type has been added to Elasticsearch, providing native support for
OpenTelemetry exponential histograms.

Exponential histograms offer an efficient way to collect distributions (e.g. response times) at a high compression
ratio while still maintaining good accuracy for percentile estimation. They can be easily collected via
OpenTelemetry SDKs, as the only required configuration is the maximum allowed number of buckets. The actual buckets will be
chosen automatically based on the observed values.

The new `exponential_histogram` field type is supported in ES|QL.
It can be aggregated using the `PERCENTILES`, `AVG`, `MIN`, `MAX` and `SUM` functions.
::::

::::{dropdown} New dense_vector options for storing bfloat16 vectors and utilising on-disk rescoring
New options have been added to the `dense_vector` field type.

The first is support for storing vectors in bfloat16 format.
This is a floating-point format that utilises two bytes per value rather than four, halving the storage space
required compared to `element_type: float`. This can be specified with `element_type: bfloat16`
when creating the index, for all `dense_vector` indexing types.

Float values are automatically rounded to two bytes when writing to disk, so this format can be used
with original source vectors at two- or four-byte precision. BFloat16 values are zero-expanded back to four-byte floats
when read into memory. Using `bfloat16` will cause a loss of precision compared to
the original vector values, as well as a small performance hit due to converting between `bfloat16` and `float`
when reading and writing vectors; however this may be counterbalanced by a corresponding decrease in I/O,
depending on your workload.

The second option is to enable on-disk rescoring. When rescoring vectors during kNN searches, the raw vectors
are read into memory. When the vector data is larger than the amount of available RAM, this might cause the OS
to evict some in-memory pages that then need to be paged back in immediately afterwards. This can cause
a significant slowdown in search speed. Enabling on-disk rescoring causes rescoring to use raw vector data
on-disk during rescoring, and to not read it into memory first. This can significantly increase search performance
in such low-memory situations.

Enable on-disk rescoring using the `on_disk_rescore: true` index option.
::::

::::{dropdown} Add compression for binary doc values
Add compression for binary doc values using Zstd and blocks with a variable number of values.

Block-wise LZ4 compression was previously added to Lucene in LUCENE-9211 and removed in LUCENE-9378 due to query performance issues.
This approach stored a constant number of values per block (specifically 32 values).
This made it easy to map a given value index (e.g., docId) to the block containing it by doing blockId = docId / 32.
Unfortunately, if values are very large, we must still have exactly 32 values per block, and (de)compressing a block could cause very high memory usage.
As a result, we had to keep the number of values small, meaning that in the average case, a block was much smaller than ideal.

To overcome the issues of blocks with a constant number of values, this PR adds block-wise compression with a variable number of values per block.
It stores a minimum of 1 document per block and stops adding values when the size of a block exceeds a threshold or the number of values exceeds a threshold.
Like the previous version, it stores an array of addresses for the start of each block.
Additionally, it stores a parallel array with the docId at the start of each block.
When looking up a given docId, if it is not in the current block, we binary search the array of docId starts to find the blockId containing the value.
We then look up the address of the block.
After this, decompression works very similarly to the code from LUCENE-9211; the main difference being that Zstd(1) is used instead of LZ4.

The introduction of binary doc value compression transparently affects wildcard field types, like URLs that are common in access logs, which will now compress much better.
::::

::::{dropdown} Enable doc_values skippers
Doc_values skippers add a sparse index to doc_values fields, allowing efficient
querying and filtering on a field without having to build a separate BKD or terms
index.  These are now enabled automatically on any field configured with
index=false and doc_values=true if the index setting `index.mapping.use_doc_values_skipper`
is set to `true` (default `false`, or `true` for TSDB indexes).

TSDB indexes now default to using skippers in place of indexes for their
@timestamp, dimension and  _tsid fields, greatly reducing their on-disk
footprint.  To disable skippers in TSDB indexes, set `index.mapping.use_doc_values_skipper`
to `false`.
::::

::::{dropdown} Enable large numeric blocks for TSDB codec
The size of numeric blocks gets increased from 128 to 512, for indices with [index.mode:time-series].
This mostly improves compression for multi-values in fields using sorted-set doc values, such as keyword and
ip fields, as run-length encoding covers more data for the same storage footprint.
::::

### Features and enhancements [elasticsearch-9.3.0-features-enhancements]

Aggregations:
* Let terms queries rewrite to a filter on `constant_keyword` fields [#139106](https://github.com/elastic/elasticsearch/pull/139106)

Allocation:
* Allocation: add balancer round summary as metrics [#136043](https://github.com/elastic/elasticsearch/pull/136043)
* Allocation: add duration and count metrics for write load hotspot [#138465](https://github.com/elastic/elasticsearch/pull/138465)
* Iterate directly over contents of `RoutingNode` [#137694](https://github.com/elastic/elasticsearch/pull/137694)
* Shard started reroute high priority [#137306](https://github.com/elastic/elasticsearch/pull/137306)
* Simulate shards moved by explicit commands [#136066](https://github.com/elastic/elasticsearch/pull/136066)
* Track `shardStarted` events for simulation in `DesiredBalanceComputer` [#135597](https://github.com/elastic/elasticsearch/pull/135597)

Authentication:
* Additional DEBUG logging on authc failures [#137941](https://github.com/elastic/elasticsearch/pull/137941)
* Improve SAML error handling by adding metadata [#137598](https://github.com/elastic/elasticsearch/pull/137598) (issue: [#128179](https://github.com/elastic/elasticsearch/issues/128179))
* In-response-to in saml successful response [#137599](https://github.com/elastic/elasticsearch/pull/137599) (issue: [#128179](https://github.com/elastic/elasticsearch/issues/128179))

Authorization:
* [Axonius] Add `manage`, `create_index`, `read`, `index`, `write`, `delete`, permission for third party agent indices `kibana_system` [#139345](https://github.com/elastic/elasticsearch/pull/139345)
* [Security Solution] Add additional privileges to Kibana System role for `.endpoint-scripts-file*` indexes [#139245](https://github.com/elastic/elasticsearch/pull/139245)
* [Security Solution] Add privileges to Kibana System role for management of internal indexes in support of Elastic Defend features [#138993](https://github.com/elastic/elasticsearch/pull/138993)

CCS:
* Add support for `project_routing` for `_search` and `_async_search` [#137566](https://github.com/elastic/elasticsearch/pull/137566)
* CPS usage telemetry support [#137705](https://github.com/elastic/elasticsearch/pull/137705)
* CPS: Enable flatworld search and `project_routing` for `_msearch` [#138822](https://github.com/elastic/elasticsearch/pull/138822)
* Do not assume we hear back from all linked projects when validating resolved index expressions for CPS [#137916](https://github.com/elastic/elasticsearch/pull/137916)
* MRT should default to `true` for CPS searches [#138105](https://github.com/elastic/elasticsearch/pull/138105)

Cluster Coordination:
* Add `ThreadWatchdog` to `ClusterApplierService` [#134361](https://github.com/elastic/elasticsearch/pull/134361)
* Report recent tasks updates when master starved [#139518](https://github.com/elastic/elasticsearch/pull/139518)

Codec:
* Enable large numeric blocks for TSDB codec in production [#139503](https://github.com/elastic/elasticsearch/pull/139503)
* Improved bulk loading for binary doc values [#138631](https://github.com/elastic/elasticsearch/pull/138631)
* Integrate stored fields format bloom filter with synthetic `_id` [#138515](https://github.com/elastic/elasticsearch/pull/138515)
* Simple bulk loading of compressed binary doc values [#138541](https://github.com/elastic/elasticsearch/pull/138541)

Data streams:
* Adding `match_only_text` subfield to `*.display_name` fields in `ecs@mappings` to be compliant with the latest additions in ECS [#136265](https://github.com/elastic/elasticsearch/pull/136265)
* Support choosing the downsampling method in data stream lifecycle [#137023](https://github.com/elastic/elasticsearch/pull/137023)

Distributed:
* Disk usage don't include synthetic `_id` postings [#138745](https://github.com/elastic/elasticsearch/pull/138745)
* `TransportGetBasicStatusAction` runs on local [#137567](https://github.com/elastic/elasticsearch/pull/137567)

Downsampling:
* Add new sampling method to the Downsample API [#136813](https://github.com/elastic/elasticsearch/pull/136813)
* Move force merge from the downsampling request to the ILM action and allow users to disable it. [#135834](https://github.com/elastic/elasticsearch/pull/135834)

EQL:
* Accept `project_routing` as query parameter [#138559](https://github.com/elastic/elasticsearch/pull/138559)
* Enable CPS [#137833](https://github.com/elastic/elasticsearch/pull/137833)

ES|QL:
* Add CHUNK function [#134320](https://github.com/elastic/elasticsearch/pull/134320)
* Add MV_INTERSECTION Function [#139379](https://github.com/elastic/elasticsearch/pull/139379)
* Add TOP_SNIPPETS function to return the best snippets for a field [#138940](https://github.com/elastic/elasticsearch/pull/138940)
* Add TRANGE ES|QL function [#136441](https://github.com/elastic/elasticsearch/pull/136441) (issue: [#135599](https://github.com/elastic/elasticsearch/issues/135599))
* Add `m` alias for `minute` duration literal [#136448](https://github.com/elastic/elasticsearch/pull/136448) (issue: [#135552](https://github.com/elastic/elasticsearch/issues/135552))
* Add `time_zone` request param support to KQL and QSTR functions [#138695](https://github.com/elastic/elasticsearch/pull/138695)
* Add optional parameters support to KQL function [#135895](https://github.com/elastic/elasticsearch/pull/135895) (issue: [#135823](https://github.com/elastic/elasticsearch/issues/135823))
* Add support for Full Text Functions and Lucene pushable conditions on fields from the Lookup Index for Lookup Join [#136104](https://github.com/elastic/elasticsearch/pull/136104)
* Allow single fork branch [#136805](https://github.com/elastic/elasticsearch/pull/136805) (issue: [#135825](https://github.com/elastic/elasticsearch/issues/135825))
* Avoid retrieving unnecessary fields on node-reduce phase [#137920](https://github.com/elastic/elasticsearch/pull/137920) (issue: [#134363](https://github.com/elastic/elasticsearch/issues/134363))
* ESQL - Add planning detailed timing to profile information [#138564](https://github.com/elastic/elasticsearch/pull/138564)
* ES|QL - Add TOP_SNIPPETS as tech preview [#139272](https://github.com/elastic/elasticsearch/pull/139272)
* ES|QL - Add vector similarity functions [#139365](https://github.com/elastic/elasticsearch/pull/139365)
* ES|QL - KNN function options support k and visit_percentage parameters [#138372](https://github.com/elastic/elasticsearch/pull/138372)
* ES|QL - Remove vectors from `_source` when applicable [#138013](https://github.com/elastic/elasticsearch/pull/138013)
* ES|QL Update CHUNK to support `chunking_settings` as optional argument [#138123](https://github.com/elastic/elasticsearch/pull/138123)
* ES|QL completion command constant folding [#138112](https://github.com/elastic/elasticsearch/pull/138112) (issue: [#136863](https://github.com/elastic/elasticsearch/issues/136863))
* Enable nullify and fail unmapped resolution in tech-preview [#140528](https://github.com/elastic/elasticsearch/pull/140528)
* Enable score function in release builds [#136988](https://github.com/elastic/elasticsearch/pull/136988)
* Enable the TEXT_EMBEDDING function in non-snapshot build [#136103](https://github.com/elastic/elasticsearch/pull/136103)
* Feature/count by trunc with filter [#138765](https://github.com/elastic/elasticsearch/pull/138765)
* Fill in topn values if competitive [#135734](https://github.com/elastic/elasticsearch/pull/135734)
* Fix a validation message in `TimeSeriesGroupByAll` [#139882](https://github.com/elastic/elasticsearch/pull/139882)
* Fix slowness in `ValuesFromManyReader.estimatedRamBytesUsed` [#139397](https://github.com/elastic/elasticsearch/pull/139397)
* Further simplify `SingleValueMatchQuery` [#136195](https://github.com/elastic/elasticsearch/pull/136195)
* Fuse MV_MIN and MV_MAX and document process [#138029](https://github.com/elastic/elasticsearch/pull/138029)
* GROUP BY ALL [#137367](https://github.com/elastic/elasticsearch/pull/137367)
* Group by all optimization [#139130](https://github.com/elastic/elasticsearch/pull/139130)
* Implement `network_direction` function [#136133](https://github.com/elastic/elasticsearch/pull/136133)
* Improve performance when a single-valued field filter gets pushed down. (SingleValueMatchQuery) [#135714](https://github.com/elastic/elasticsearch/pull/135714)
* Improve value loading for `match_only_text` mapping [#137026](https://github.com/elastic/elasticsearch/pull/137026)
* Inference command: support for CCS [#139244](https://github.com/elastic/elasticsearch/pull/139244) (issue: [#136860](https://github.com/elastic/elasticsearch/issues/136860))
* Introduce a new interface to declare functions depending on the `@timestamp` attribute [#137040](https://github.com/elastic/elasticsearch/pull/137040) (issue: [#136772](https://github.com/elastic/elasticsearch/issues/136772))
* Introduce support for mapping-unavailable fields (Fork from #139417) [#140463](https://github.com/elastic/elasticsearch/pull/140463)
* Late materialization after TopN (Node level) [#132757](https://github.com/elastic/elasticsearch/pull/132757)
* Let `include_execution_metadata` always return data, also in local only [#137641](https://github.com/elastic/elasticsearch/pull/137641)
* Locale and timezone argument for `date_parse` [#136548](https://github.com/elastic/elasticsearch/pull/136548) (issue: [#132487](https://github.com/elastic/elasticsearch/issues/132487))
* Make field fusion generic [#137382](https://github.com/elastic/elasticsearch/pull/137382)
* Multiple patterns for grok command [#136541](https://github.com/elastic/elasticsearch/pull/136541) (issue: [#132486](https://github.com/elastic/elasticsearch/issues/132486))
* Optimize geogrid functions to read points from doc-values [#138917](https://github.com/elastic/elasticsearch/pull/138917)
* Pull `OrderBy` followed by `InlineJoin` on top of it [#137648](https://github.com/elastic/elasticsearch/pull/137648)
* Push down COUNT(*) BY DATE_TRUNC [#138023](https://github.com/elastic/elasticsearch/pull/138023)
* Push filters past inline stats [#137572](https://github.com/elastic/elasticsearch/pull/137572)
* Release CCS support for FORK [#139630](https://github.com/elastic/elasticsearch/pull/139630)
* Release CHUNK function as tech preview [#138621](https://github.com/elastic/elasticsearch/pull/138621)
* Release decay function [#137830](https://github.com/elastic/elasticsearch/pull/137830)
* Release histogram data type [#139703](https://github.com/elastic/elasticsearch/pull/139703)
* Run aggregations on aggregate metric double with default metric [#138647](https://github.com/elastic/elasticsearch/pull/138647) (issue: [#136297](https://github.com/elastic/elasticsearch/issues/136297))
* Support extra field (`outputField`) in TOP function. Values of `outputField` will be returned instead of values of `field` [#135434](https://github.com/elastic/elasticsearch/pull/135434) (issue: [#128630](https://github.com/elastic/elasticsearch/issues/128630))
* Support for parameters in LIKE and RLIKE [#138051](https://github.com/elastic/elasticsearch/pull/138051)
* Support window function in time-series aggregations [#138139](https://github.com/elastic/elasticsearch/pull/138139)
* Timezone support in DATE_TRUNC, BUCKET and TBUCKET [#137450](https://github.com/elastic/elasticsearch/pull/137450)
* Use a single array for buffering rate data points [#140855](https://github.com/elastic/elasticsearch/pull/140855)
* [ESQL][Inference] Introduce usage limits for COMPLETION and RERANK [#139074](https://github.com/elastic/elasticsearch/pull/139074)
* `BlockSourceReader` should always apply source filtering [#136438](https://github.com/elastic/elasticsearch/pull/136438)
* `DateDiff` timezone support [#138316](https://github.com/elastic/elasticsearch/pull/138316)

Geo:
* Bumps jts version to 1.20.0 [#138351](https://github.com/elastic/elasticsearch/pull/138351)

Health:
* Add settings for health indicator `shard_capacity` thresholds [#136141](https://github.com/elastic/elasticsearch/pull/136141) (issue: [#116697](https://github.com/elastic/elasticsearch/issues/116697))
* [HealthAPI] Deterministic shard availability key order [#138260](https://github.com/elastic/elasticsearch/pull/138260) (issue: [#138043](https://github.com/elastic/elasticsearch/issues/138043))

ILM:
* Support different downsampling methods through ILM [#136951](https://github.com/elastic/elasticsearch/pull/136951)

IdentityProvider:
* Support `LimitedRole` in idp role resolution [#140536](https://github.com/elastic/elasticsearch/pull/140536)

Indices APIs:
* Add convenience API key param to remote reindex [#135949](https://github.com/elastic/elasticsearch/pull/135949)
* Add small optimizations to `PUT _component_template` API [#135644](https://github.com/elastic/elasticsearch/pull/135644)
* Improve no-op check in PUT `_mapping` API [#138367](https://github.com/elastic/elasticsearch/pull/138367)

Inference:
* Add `max_batch_size` setting to EIS dense and sparse service settings [#141185](https://github.com/elastic/elasticsearch/pull/141185)
* [Inference] Implementing the completion task type on EIS [#137677](https://github.com/elastic/elasticsearch/pull/137677)

Infra/Plugins:
* Add `upgrade.rollbacks` mapping to .fleet-agents system index [#139363](https://github.com/elastic/elasticsearch/pull/139363)

Infra/REST API:
* Cat API: added endpoint for Circuit Breakers [#136890](https://github.com/elastic/elasticsearch/pull/136890)

Ingest:
* Logstashbridge: map ES logging to log4j backend [#135854](https://github.com/elastic/elasticsearch/pull/135854)

Ingest Node:
* Add CEF processor to Ingest node [#122491](https://github.com/elastic/elasticsearch/pull/122491) (issue: [#126201](https://github.com/elastic/elasticsearch/issues/126201))
* Bump `mustache.java` to 0.9.14 [#138923](https://github.com/elastic/elasticsearch/pull/138923)
* Bump jruby/joni to 2.2.6 [#139075](https://github.com/elastic/elasticsearch/pull/139075)

Machine Learning:
* Add "close_job" parameter to the stop datafeed API [#138634](https://github.com/elastic/elasticsearch/pull/138634) (issue: [#138010](https://github.com/elastic/elasticsearch/issues/138010))
* Add Embedding inference task type [#138198](https://github.com/elastic/elasticsearch/pull/138198)
* Add Google Model Garden's Meta, Mistral, Hugging Face and Ai21 providers support to Inference Plugin [#135701](https://github.com/elastic/elasticsearch/pull/135701)
* Add cached tokens to Unified API response [#136412](https://github.com/elastic/elasticsearch/pull/136412)
* Add daily task to manage .ml-state indices [#137653](https://github.com/elastic/elasticsearch/pull/137653)
* Add late chunking configuration for JinaAI embedding task settings [#137263](https://github.com/elastic/elasticsearch/pull/137263)
* Added Azure OpenAI chat_completion support to the Inference Plugin [#136624](https://github.com/elastic/elasticsearch/pull/136624)
* Added Groq chat completion support to the Inference plugin [#138251](https://github.com/elastic/elasticsearch/pull/138251)
* Added NVIDIA support to Inference Plugin [#132388](https://github.com/elastic/elasticsearch/pull/132388)
* Added OpenShift AI text_embedding, completion, chat_completion and rerank support to the Inference Plugin [#136624](https://github.com/elastic/elasticsearch/pull/136624)
* Nightly maintenance for anomaly detection results indices to keep to manageable size. [#136065](https://github.com/elastic/elasticsearch/pull/136065)
* Require basic licence for the Elastic Inference Service [#137434](https://github.com/elastic/elasticsearch/pull/137434)
* Transition EIS auth polling to persistent task on a single node [#136713](https://github.com/elastic/elasticsearch/pull/136713)

Mapping:
* Add `index.mapping.nested_parents.limit` and raise nested fields limit to 100 [#138961](https://github.com/elastic/elasticsearch/pull/138961)
* Add a dedicated field type for T-Digests [#139607](https://github.com/elastic/elasticsearch/pull/139607)
* Allow updating `inference_id` of `semantic_text` fields [#136120](https://github.com/elastic/elasticsearch/pull/136120)
* Default [semantic_text](/reference/elasticsearch/mapping-reference/semantic-text.md) fields to use [ELSER on EIS](docs-content://explore-analyze/elastic-inference/eis.md#elser-on-eis) when available [#134708](https://github.com/elastic/elasticsearch/pull/134708)
* Enable bfloat16 support for semantic text [#139347](https://github.com/elastic/elasticsearch/pull/139347)
* Enable new exponential histograms field type [#138492](https://github.com/elastic/elasticsearch/pull/138492)
* Improve block loader for source only runtime `geo_point` fields [#135883](https://github.com/elastic/elasticsearch/pull/135883)
* Improve bulk loading of binary doc values [#137995](https://github.com/elastic/elasticsearch/pull/137995)
* OTLP: store units in mappings [#134709](https://github.com/elastic/elasticsearch/pull/134709)
* Optionally ignore field when indexed field name exceeds length limit [#136143](https://github.com/elastic/elasticsearch/pull/136143) (issue: [#135700](https://github.com/elastic/elasticsearch/issues/135700))
* Remove DOC_VALUES_SKIPPER feature flag [#138723](https://github.com/elastic/elasticsearch/pull/138723)
* Remove feature flag to enable binary doc value compression [#138524](https://github.com/elastic/elasticsearch/pull/138524)
* Simple bulk loading for binary doc values [#137860](https://github.com/elastic/elasticsearch/pull/137860)
* T digest field type docs [#140478](https://github.com/elastic/elasticsearch/pull/140478)
* Use binary doc values for `pattern_text` args column [#139466](https://github.com/elastic/elasticsearch/pull/139466)
* Use existing `DocumentMapper` when creating new `MapperService` [#138489](https://github.com/elastic/elasticsearch/pull/138489)
* `AggregateMetricDouble` fields should not build BKD indexes [#138724](https://github.com/elastic/elasticsearch/pull/138724)

Monitoring:
* Add missing fields to the Logstash Stack Monitoring Template [#127053](https://github.com/elastic/elasticsearch/pull/127053) (issue: [#125499](https://github.com/elastic/elasticsearch/issues/125499))

Network:
* Limit concurrent TLS handshakes [#136386](https://github.com/elastic/elasticsearch/pull/136386)

Relevance:
* Add `chunk_rescorer` usage to output of explain and profile for `text_similarity_rank_retriever` [#137249](https://github.com/elastic/elasticsearch/pull/137249)

SQL:
* Add `project_routing` option [#138718](https://github.com/elastic/elasticsearch/pull/138718)
* Add project routing support to JDBC [#138756](https://github.com/elastic/elasticsearch/pull/138756)
* Enable CPS [#138803](https://github.com/elastic/elasticsearch/pull/138803)

Search:
* Add time range bucketing attribute to APM took time latency metrics [#135549](https://github.com/elastic/elasticsearch/pull/135549)
* Adds retriever for result diversification using MMR [#135873](https://github.com/elastic/elasticsearch/pull/135873)
* Allows Cross Project for close `PointInTime` [#138962](https://github.com/elastic/elasticsearch/pull/138962)
* Allows PIT to be cross project [#137966](https://github.com/elastic/elasticsearch/pull/137966)
* Allows field caps to be cross project [#137530](https://github.com/elastic/elasticsearch/pull/137530)
* Can match phase coordinator duration APM metric [#136828](https://github.com/elastic/elasticsearch/pull/136828)
* Can match search shard phase APM metric [#136646](https://github.com/elastic/elasticsearch/pull/136646)
* Coordinator phase duration APM metric attributes [#137409](https://github.com/elastic/elasticsearch/pull/137409)
* Dfs query phase coordinator metric [#136481](https://github.com/elastic/elasticsearch/pull/136481)
* Extend time range bucketing attributes to retrievers [#136072](https://github.com/elastic/elasticsearch/pull/136072)
* Fetch search phase coordinator duration APM metric [#136547](https://github.com/elastic/elasticsearch/pull/136547)
* Field caps to support `project_routing` also in the body of the request [#138681](https://github.com/elastic/elasticsearch/pull/138681)
* Field caps transport changes to return for each original expression what it was resolved to [#136632](https://github.com/elastic/elasticsearch/pull/136632)
* Improve retrying PIT contexts for read-only indices [#135231](https://github.com/elastic/elasticsearch/pull/135231)
* Speed up sorts on secondary sort fields [#137533](https://github.com/elastic/elasticsearch/pull/137533)
* Use DV rewrites where possible in Keyword queries [#137536](https://github.com/elastic/elasticsearch/pull/137536)

Searchable Snapshots:
* Allow fast blob-cache introspection by shard-id [#138282](https://github.com/elastic/elasticsearch/pull/138282)

Security:
* Add audit log testing for cert-based cross-cluster authentication [#137302](https://github.com/elastic/elasticsearch/pull/137302)
* Add periodic PKC JWK set reloading capability to JWT realm [#136996](https://github.com/elastic/elasticsearch/pull/136996)
* Adds certificate identity field to cross-cluster API keys [#134604](https://github.com/elastic/elasticsearch/pull/134604)
* Include Secure Setting Names and Keystore Modified Time in Reload API Response [#138052](https://github.com/elastic/elasticsearch/pull/138052) (issue: [#112268](https://github.com/elastic/elasticsearch/issues/112268))
* Send cross cluster api key signature as headers [#135674](https://github.com/elastic/elasticsearch/pull/135674)
* Validate certificate identity from cross cluster creds [#136299](https://github.com/elastic/elasticsearch/pull/136299)

Snapshot/Restore:
* Add a new setting for s3 API call timeout [#138072](https://github.com/elastic/elasticsearch/pull/138072)
* Retry bulk-delete items in GCS [#138951](https://github.com/elastic/elasticsearch/pull/138951) (issue: [#138364](https://github.com/elastic/elasticsearch/issues/138364))
* S3 `compareAndExchange` using conditional writes [#139228](https://github.com/elastic/elasticsearch/pull/139228)
* Use common retry logic for GCS [#138553](https://github.com/elastic/elasticsearch/pull/138553)

TSDB:
* Add ES93BloomFilterStoredFieldsFormat for efficient field existence checks [#137331](https://github.com/elastic/elasticsearch/pull/137331)
* Add TDigest histogram as metric to time series data streams [#139247](https://github.com/elastic/elasticsearch/pull/139247)
* Add support for merges in ES93BloomFilterStoredFieldsFormat [#137622](https://github.com/elastic/elasticsearch/pull/137622)
* GROUP BY ALL with the dimensions output [#138595](https://github.com/elastic/elasticsearch/pull/138595)
* Late materialization of dimension fields in time-series [#135961](https://github.com/elastic/elasticsearch/pull/135961)
* Minimize doc values fetches in TSDBSyntheticIdFieldsProducer [#139053](https://github.com/elastic/elasticsearch/pull/139053)
* Use a new synthetic `_id` format for time-series datastreams [#137274](https://github.com/elastic/elasticsearch/pull/137274)
* Use doc values skipper for @timestamp in synthetic `_id` postings #138568 [#138876](https://github.com/elastic/elasticsearch/pull/138876)
* Use doc values skipper for `_tsid` in synthetic `_id` postings [#138568](https://github.com/elastic/elasticsearch/pull/138568)

Transform:
* Preview index request [#137455](https://github.com/elastic/elasticsearch/pull/137455)

Vector Search:
* Add DirectIO bulk rescoring [#135380](https://github.com/elastic/elasticsearch/pull/135380)
* Add `on_disk_rescore: true` option to disk BBQ to rescore vectors on-disk without loading into memory [#135778](https://github.com/elastic/elasticsearch/pull/135778)
* Add bfloat16 support to `rank_vectors` [#139463](https://github.com/elastic/elasticsearch/pull/139463)
* Adding base64 indexing for vector values [#137072](https://github.com/elastic/elasticsearch/pull/137072)
* Allow `semantic_text` fields to use optional GPU indexing for HNSW and int8_hnsw [#138999](https://github.com/elastic/elasticsearch/pull/138999)
* Enable bfloat16 and on-disk rescoring for dense vectors [#138492](https://github.com/elastic/elasticsearch/pull/138492)
* Enable early termination for HNSW by default [#130564](https://github.com/elastic/elasticsearch/pull/130564)
* GPU: Restrict GPU indexing to FLOAT element types [#139084](https://github.com/elastic/elasticsearch/pull/139084)
* GPU: add support for cosine with cuvs 2025.12 [#139821](https://github.com/elastic/elasticsearch/pull/139821)
* Introduce an adaptive HNSW Patience collector [#138685](https://github.com/elastic/elasticsearch/pull/138685)
* Remove `gpu_vectors_indexing` feature flag [#139318](https://github.com/elastic/elasticsearch/pull/139318)
* Semantic search CCS support when ccs_minimize_roundtrips=false [#138982](https://github.com/elastic/elasticsearch/pull/138982)
* Upgrade cuvs-java to version 25.12 [#139747](https://github.com/elastic/elasticsearch/pull/139747)
* Use new bulk scoring dot product for max inner product [#139409](https://github.com/elastic/elasticsearch/pull/139409)
* Use the new merge executor for intra-merge parallelism [#137853](https://github.com/elastic/elasticsearch/pull/137853)
* [DiskBBQ] Add concurrency on KMeansLocal [#139239](https://github.com/elastic/elasticsearch/pull/139239)
* [DiskBBQ] Support for centroid filtering for restrictive filters [#137959](https://github.com/elastic/elasticsearch/pull/137959)
* [SIMD][ARM] Optimized native bulk dot product scoring for Int7 [#138552](https://github.com/elastic/elasticsearch/pull/138552)
* [SIMD][x64] Optimized native bulk dot product scoring for Int7 [#139069](https://github.com/elastic/elasticsearch/pull/139069)


### Fixes [elasticsearch-9.3.0-fixes]

Aggregations:
* Fix `SearchContext` CB memory accounting [#138002](https://github.com/elastic/elasticsearch/pull/138002)
* Use Double.compare to compare doubles in tdigest.Sort [#141049](https://github.com/elastic/elasticsearch/pull/141049)

Allocation:
* Allow relocation to NOT_PREFERRED node for evacuating shards [#140197](https://github.com/elastic/elasticsearch/pull/140197)
* Always prefer YES over NOT_PREFERRED when allocating unassigned shards [#138464](https://github.com/elastic/elasticsearch/pull/138464)
* Fix Decision.Type serialization BWC [#140199](https://github.com/elastic/elasticsearch/pull/140199)
* Handle deleted source index in allocation deciders [#140699](https://github.com/elastic/elasticsearch/pull/140699) (issue: [#140630](https://github.com/elastic/elasticsearch/issues/140630))
* Overall Decision for Deciders prioritizes THROTTLE [#140237](https://github.com/elastic/elasticsearch/pull/140237)

CCS:
* Set CPS index options only when not using PIT [#137728](https://github.com/elastic/elasticsearch/pull/137728)

Codec:
* Binary doc values have stale value offset array if block contains all empty values [#139922](https://github.com/elastic/elasticsearch/pull/139922)

Data streams:
* Exempt internal request markers from streams request param restrictions [#139386](https://github.com/elastic/elasticsearch/pull/139386) (issue: [#139367](https://github.com/elastic/elasticsearch/issues/139367))

Downsampling:
* Fix bug when downsampling exponential histograms with last value [#139808](https://github.com/elastic/elasticsearch/pull/139808)
* Sort the values of a legacy histogram during downsampling [#140771](https://github.com/elastic/elasticsearch/pull/140771) (issue: [#139382](https://github.com/elastic/elasticsearch/issues/139382))

EQL:
* Fix `_index` on missing events in CCS [#140886](https://github.com/elastic/elasticsearch/pull/140886)
* Fix `project_routing` [#139366](https://github.com/elastic/elasticsearch/pull/139366)

ES|QL:
* Add block loader for the `_id` field of time-series indices [#140102](https://github.com/elastic/elasticsearch/pull/140102) (issues: [#140033](https://github.com/elastic/elasticsearch/issues/140033), [#135689](https://github.com/elastic/elasticsearch/issues/135689))
* Add support for dot-separated attribute names (e.g. `foo.bar`) and for parameters (e.g. `??my_param`) in FUSE GROUP BY [#135901](https://github.com/elastic/elasticsearch/pull/135901)
* Addressing vector similarity concurrency issue with byte vectors [#137883](https://github.com/elastic/elasticsearch/pull/137883) (issue: [#137625](https://github.com/elastic/elasticsearch/issues/137625))
* Aggressively free topn [#140126](https://github.com/elastic/elasticsearch/pull/140126)
* Catch-and-rethrow `TooComplexToDeterminizeException` within ESQL [#137024](https://github.com/elastic/elasticsearch/pull/137024)
* Change FUSE KEY BY to receive a list of `qualifiedName` [#139071](https://github.com/elastic/elasticsearch/pull/139071)
* Do not skip a remote cluster base on the query's execution time status [#138332](https://github.com/elastic/elasticsearch/pull/138332)
* Do not use Min or Max as Top's surrogate when there is an `outputField` [#138380](https://github.com/elastic/elasticsearch/pull/138380) (issue: [#134083](https://github.com/elastic/elasticsearch/issues/134083))
* Don't allow MV_EXPAND prior to STATS with TS [#136931](https://github.com/elastic/elasticsearch/pull/136931) (issue: [#136928](https://github.com/elastic/elasticsearch/issues/136928))
* ESQL: Fix `INLINE STATS GROUP BY null` being incorrectly pruned [#140027](https://github.com/elastic/elasticsearch/pull/140027) (issue: [#139887](https://github.com/elastic/elasticsearch/issues/139887))
* ES|QL - fix ENRICH command when using dense_vector columns [#139774](https://github.com/elastic/elasticsearch/pull/139774) (issue: [#137699](https://github.com/elastic/elasticsearch/issues/137699))
* Fix Page.equals() [#136266](https://github.com/elastic/elasticsearch/pull/136266)
* Fix Present/Absent agg functions [#140671](https://github.com/elastic/elasticsearch/pull/140671)
* Fix aggregation on null value [#139797](https://github.com/elastic/elasticsearch/pull/139797) (issues: [#110257](https://github.com/elastic/elasticsearch/issues/110257), [#137544](https://github.com/elastic/elasticsearch/issues/137544))
* Fix attribute only in full text function not found [#137395](https://github.com/elastic/elasticsearch/pull/137395) (issue: [#137396](https://github.com/elastic/elasticsearch/issues/137396))
* Fix extent reading when missing [#140034](https://github.com/elastic/elasticsearch/pull/140034)
* Fix folding of case() function with date period and time duration [#141157](https://github.com/elastic/elasticsearch/pull/141157)
* Fix interpolation for data points at bucket boundaries [#139798](https://github.com/elastic/elasticsearch/pull/139798) (issue: [#139732](https://github.com/elastic/elasticsearch/issues/139732))
* Fix metrics for took between 1 and 10 hours [#139257](https://github.com/elastic/elasticsearch/pull/139257)
* Fix wrong pruning of plans with no output columns [#133405](https://github.com/elastic/elasticsearch/pull/133405)
* Fixes memory leak in `BytesRefLongBlockHash` [#137050](https://github.com/elastic/elasticsearch/pull/137050) (issue: [#137021](https://github.com/elastic/elasticsearch/issues/137021))
* Fixing bug when handling 1d literal vectors [#136891](https://github.com/elastic/elasticsearch/pull/136891) (issue: [#136364](https://github.com/elastic/elasticsearch/issues/136364))
* Manage INLINE STATS count(*) on result sets with no columns [#137017](https://github.com/elastic/elasticsearch/pull/137017)
* No `EsqlIllegalArgumentException` for invalid window values [#139470](https://github.com/elastic/elasticsearch/pull/139470)
* Prune `InlineJoin` right aggregations by delegating to the child plan [#139357](https://github.com/elastic/elasticsearch/pull/139357) (issue: [#138283](https://github.com/elastic/elasticsearch/issues/138283))
* Prune columns when using fork [#137907](https://github.com/elastic/elasticsearch/pull/137907) (issue: [#136365](https://github.com/elastic/elasticsearch/issues/136365))
* Pushing down eval expression when it requires data access [#136610](https://github.com/elastic/elasticsearch/pull/136610) (issue: [#133462](https://github.com/elastic/elasticsearch/issues/133462))
* Quantize ST_X, ST_Y and related functions [#140963](https://github.com/elastic/elasticsearch/pull/140963) (issue: [#139943](https://github.com/elastic/elasticsearch/issues/139943))
* Support date trunc in TS [#138947](https://github.com/elastic/elasticsearch/pull/138947)
* TS Disallow renaming into timestamp prior to implicit use [#137713](https://github.com/elastic/elasticsearch/pull/137713) (issue: [#137655](https://github.com/elastic/elasticsearch/issues/137655))
* Use DEFAULT_UNSORTABLE topN encoder for the TSID_DATA_TYPE [#137706](https://github.com/elastic/elasticsearch/pull/137706)
* Use sub keyword block loader with `ignore_above` for text fields [#140622](https://github.com/elastic/elasticsearch/pull/140622)
* Validate multiple GROK patterns individually [#137082](https://github.com/elastic/elasticsearch/pull/137082)
* [ES|QL]: Update Vector Similarity To Support BFLOAT16 [#139113](https://github.com/elastic/elasticsearch/pull/139113)

ILM:
* Remove ILM-stopped-check before the cluster update in `migrateToDataTiersRouting` [#140892](https://github.com/elastic/elasticsearch/pull/140892) (issue: [#140885](https://github.com/elastic/elasticsearch/issues/140885))

Indices APIs:
* Don't fail delete index API if an index is deleted during the request [#138015](https://github.com/elastic/elasticsearch/pull/138015) (issue: [#137422](https://github.com/elastic/elasticsearch/issues/137422))

Inference:
* [Inference API] Include rerank in supported tasks for IBM watsonx integration [#140331](https://github.com/elastic/elasticsearch/pull/140331) (issue: [#140328](https://github.com/elastic/elasticsearch/issues/140328))

Infra/Node Lifecycle:
* Fix readiness edge case on startup [#140791](https://github.com/elastic/elasticsearch/pull/140791) (issue: [#136955](https://github.com/elastic/elasticsearch/issues/136955))

Ingest Node:
* Respect flexible field access pattern in geoip and `ip_location` processors [#138728](https://github.com/elastic/elasticsearch/pull/138728)

Machine Learning:
* Add configurable `max_batch_size` for `GoogleVertexAI` embedding service settings [#138047](https://github.com/elastic/elasticsearch/pull/138047)
* Add missing `job_id` filter to Anomaly Detection data deleter [#138160](https://github.com/elastic/elasticsearch/pull/138160)
* ChangePointDetector now correctly detects when a constant function returns a different value [#128602](https://github.com/elastic/elasticsearch/pull/128602) (issue: [#127517](https://github.com/elastic/elasticsearch/issues/127517))
* Disallow `max_number_of_allocations` > 1 for low priority model deployments [#140163](https://github.com/elastic/elasticsearch/pull/140163) (issue: [#111227](https://github.com/elastic/elasticsearch/issues/111227))
* Fix anomaly detection jobs stuck in opening by continously retrying to set the state to opened. [#139668](https://github.com/elastic/elasticsearch/pull/139668)
* Preserve deployments with zero allocations during assignment planning [#137244](https://github.com/elastic/elasticsearch/pull/137244) (issue: [#137134](https://github.com/elastic/elasticsearch/issues/137134))
* Skip dataframes when disabled [#137220](https://github.com/elastic/elasticsearch/pull/137220)
* Switch `TextExpansionQueryBuilder` and `TextEmbeddingQueryVectorBuilder` to return 400 instead of 500 errors [#135800](https://github.com/elastic/elasticsearch/pull/135800)
* [Inference API] Add `ElasticInferenceServiceDenseTextEmbeddingsServiceSettings` to `InferenceNamedWriteablesProvider` [#138484](https://github.com/elastic/elasticsearch/pull/138484)
* [Inference API] Remove worst-case additional 50ms latency for non-rate limited requests [#136167](https://github.com/elastic/elasticsearch/pull/136167)
* [Inference API] Support chunking settings for sparse embeddings in custom service [#138776](https://github.com/elastic/elasticsearch/pull/138776)

Mapping:
* Don't store keyword multi fields when they trip `ignore_above` [#132962](https://github.com/elastic/elasticsearch/pull/132962)
* Fix `index.mapping.use_doc_values_skippers` defaults in serverless [#139526](https://github.com/elastic/elasticsearch/pull/139526)
* Fixed inconsistency in the `isSyntheticSourceEnabled` flag [#137297](https://github.com/elastic/elasticsearch/pull/137297)
* Provide defaults for index sort settings [#135886](https://github.com/elastic/elasticsearch/pull/135886) (issue: [#129062](https://github.com/elastic/elasticsearch/issues/129062))

Packaging:
* Fix stderr leak in Docker ES process detection [#140701](https://github.com/elastic/elasticsearch/pull/140701)

Reindex:
* Disable `_delete_by_query` and `_update_by_query` for CCS/stateful [#140301](https://github.com/elastic/elasticsearch/pull/140301)

Rollup:
* Fixing _rollup/data performance for a large number of indices [#138305](https://github.com/elastic/elasticsearch/pull/138305)

SQL:
* Do not attempt to canonicalize `InnerAggregate` [#136854](https://github.com/elastic/elasticsearch/pull/136854)
* More friendly exceptions for validation errors [#137560](https://github.com/elastic/elasticsearch/pull/137560)

Search:
* Delay automaton creation in `BinaryDvConfirmedQuery` to avoid OOM on queries against `WildCard` fields [#136086](https://github.com/elastic/elasticsearch/pull/136086)
* Ensure integer sorts are rewritten to long sorts for BWC indexes [#139293](https://github.com/elastic/elasticsearch/pull/139293) (issues: [#139127](https://github.com/elastic/elasticsearch/issues/139127), [#139128](https://github.com/elastic/elasticsearch/issues/139128))
* Fix date fields sort formatting with missing values [#135899](https://github.com/elastic/elasticsearch/pull/135899) (issue: [#81960](https://github.com/elastic/elasticsearch/issues/81960))

Security:
* Consistently prevent using exclusion prefix on its own [#139337](https://github.com/elastic/elasticsearch/pull/139337) (issue: [#45504](https://github.com/elastic/elasticsearch/issues/45504))
* Fixed a bug where dash-prefixed expressions were not consistently excluded during index resolution.
This impacted both specific index names and wildcard patterns (example: `-index, -logs-*`).
 [#138467](https://github.com/elastic/elasticsearch/pull/138467) (issues: [#64752](https://github.com/elastic/elasticsearch/issues/64752), [#83435](https://github.com/elastic/elasticsearch/issues/83435))

Snapshot/Restore:
* Fix race condition in `CancellableRateLimitedFluxIterator` [#141323](https://github.com/elastic/elasticsearch/pull/141323)
* Ignore abort-on-cleanup failure in S3 repo [#138569](https://github.com/elastic/elasticsearch/pull/138569)
* Introduce INDEX_SHARD_COUNT_FORMAT [#137210](https://github.com/elastic/elasticsearch/pull/137210) (issue: [#131822](https://github.com/elastic/elasticsearch/issues/131822))
* Prevent NPE when generating snapshot metrics before initial cluster state is set [#136350](https://github.com/elastic/elasticsearch/pull/136350)
* Support weaker consistency model for S3 MPUs [#138663](https://github.com/elastic/elasticsearch/pull/138663)
* Suppress Azure SDK error logs [#139729](https://github.com/elastic/elasticsearch/pull/139729)

Stats:
* Avoiding creating `DataStreamShardStats` objects with negative timestamps [#139854](https://github.com/elastic/elasticsearch/pull/139854)

Vector Search:
* Auto prefiltering for queries on dense `semantic_text` fields [#138989](https://github.com/elastic/elasticsearch/pull/138989)
* Corrects a seemingly simple bug where we pass `numCands` instead of k [#140839](https://github.com/elastic/elasticsearch/pull/140839)
* Disk bbq license enforcement [#139087](https://github.com/elastic/elasticsearch/pull/139087)
* DiskBBQ - missing min competitive similarity check on tail docs [#135851](https://github.com/elastic/elasticsearch/pull/135851)
* Ensure we parse `on_disk_rescore` as its valid to pass false [#141158](https://github.com/elastic/elasticsearch/pull/141158)
* Intercept filters to knn queries [#138457](https://github.com/elastic/elasticsearch/pull/138457) (issue: [#138410](https://github.com/elastic/elasticsearch/issues/138410))



## 9.2.5 [elasticsearch-9.2.5-release-notes]

### Features and enhancements [elasticsearch-9.2.5-features-enhancements]

ES|QL:
* `BlockSourceReader` should always apply source filtering [#136438](https://github.com/elastic/elasticsearch/pull/136438)

IdentityProvider:
* Support `LimitedRole` in idp role resolution [#140536](https://github.com/elastic/elasticsearch/pull/140536)

Inference:
* Add `max_batch_size` setting to EIS dense and sparse service settings [#141185](https://github.com/elastic/elasticsearch/pull/141185)

Snapshot/Restore:
* Retry bulk-delete items in GCS [#138951](https://github.com/elastic/elasticsearch/pull/138951) (issue: [#138364](https://github.com/elastic/elasticsearch/issues/138364))


### Fixes [elasticsearch-9.2.5-fixes]

Allocation:
* Handle deleted source index in allocation deciders [#140699](https://github.com/elastic/elasticsearch/pull/140699) (issue: [#140630](https://github.com/elastic/elasticsearch/issues/140630))

EQL:
* Fix `_index` on missing events in CCS [#140886](https://github.com/elastic/elasticsearch/pull/140886)

ES|QL:
* Fix folding of case() function with date period and time duration [#141157](https://github.com/elastic/elasticsearch/pull/141157)
* Use sub keyword block loader with `ignore_above` for text fields [#140622](https://github.com/elastic/elasticsearch/pull/140622)

ILM:
* Remove ILM-stopped-check before the cluster update in `migrateToDataTiersRouting` [#140892](https://github.com/elastic/elasticsearch/pull/140892) (issue: [#140885](https://github.com/elastic/elasticsearch/issues/140885))

Inference:
* [Inference API] Include rerank in supported tasks for IBM watsonx integration [#140331](https://github.com/elastic/elasticsearch/pull/140331) (issue: [#140328](https://github.com/elastic/elasticsearch/issues/140328))

Machine Learning:
* Disallow `max_number_of_allocations` > 1 for low priority model deployments [#140163](https://github.com/elastic/elasticsearch/pull/140163) (issue: [#111227](https://github.com/elastic/elasticsearch/issues/111227))

Packaging:
* Fix stderr leak in Docker ES process detection [#140701](https://github.com/elastic/elasticsearch/pull/140701)

Reindex:
* Disable `_delete_by_query` and `_update_by_query` for CCS/stateful [#140301](https://github.com/elastic/elasticsearch/pull/140301)

Search:
* Fix date fields sort formatting with missing values [#135899](https://github.com/elastic/elasticsearch/pull/135899) (issue: [#81960](https://github.com/elastic/elasticsearch/issues/81960))

Snapshot/Restore:
* Fix race condition in `CancellableRateLimitedFluxIterator` [#141323](https://github.com/elastic/elasticsearch/pull/141323)



## 9.1.10 [elasticsearch-9.1.10-release-notes]

### Features and enhancements [elasticsearch-9.1.10-features-enhancements]

Authorization:
* [Axonius] Add `manage`, `create_index`, `read`, `index`, `write`, `delete`, permission for third party agent indices `kibana_system` [#140046](https://github.com/elastic/elasticsearch/pull/140046)

Infra/Core:
* Upgrade lz4 dependency to 1.10.1 [#139221](https://github.com/elastic/elasticsearch/pull/139221)

Security:
* Upgrade Netty to 4.1.130.Final [#139669](https://github.com/elastic/elasticsearch/pull/139669)


### Fixes [elasticsearch-9.1.10-fixes]

Data streams:
* Bug fix: the filter of a data stream alias is not always properly removed [#139679](https://github.com/elastic/elasticsearch/pull/139679)
* Making sure that failure store document converter does not hang on unexpected exceptions [#139712](https://github.com/elastic/elasticsearch/pull/139712) (issue: [#139707](https://github.com/elastic/elasticsearch/issues/139707))

ES|QL:
* ESQL: Fix multi-value constant propagation after `STATS` [#139442](https://github.com/elastic/elasticsearch/pull/139442) (issue: [#135926](https://github.com/elastic/elasticsearch/issues/135926))

Inference:
* [Inference API] Fix auth exception listener not called bug [#139966](https://github.com/elastic/elasticsearch/pull/139966)

Infra/Core:
* Skip frozen nodes on disk watermark check [#140118](https://github.com/elastic/elasticsearch/pull/140118)

Infra/Node Lifecycle:
* Ensure initial state discovery does not block indefinitely on startup [#139467](https://github.com/elastic/elasticsearch/pull/139467)

Recovery:
* Revert "Attempt to clean up index before remote transfer" [#139569](https://github.com/elastic/elasticsearch/pull/139569)

Transform:
* Reduce task match load [#139857](https://github.com/elastic/elasticsearch/pull/139857) (issue: [#139252](https://github.com/elastic/elasticsearch/issues/139252))



## 9.2.4 [elasticsearch-9.2.4-release-notes]

### Features and enhancements [elasticsearch-9.2.4-features-enhancements]

Authorization:
* [Axonius] Add `manage`, `create_index`, `read`, `index`, `write`, `delete`, permission for third party agent indices `kibana_system` [#140046](https://github.com/elastic/elasticsearch/pull/140046)

Infra/Core:
* Upgrade lz4 dependency to 1.10.1 [#139221](https://github.com/elastic/elasticsearch/pull/139221)

Security:
* Upgrade Netty to 4.1.130.Final [#139669](https://github.com/elastic/elasticsearch/pull/139669)


### Fixes [elasticsearch-9.2.4-fixes]

Data streams:
* Bug fix: the filter of a data stream alias is not always properly removed [#139679](https://github.com/elastic/elasticsearch/pull/139679)
* Making sure that failure store document converter does not hang on unexpected exceptions [#139712](https://github.com/elastic/elasticsearch/pull/139712) (issue: [#139707](https://github.com/elastic/elasticsearch/issues/139707))

ES|QL:
* ESQL: Fix multi-value constant propagation after `STATS` [#139442](https://github.com/elastic/elasticsearch/pull/139442) (issue: [#135926](https://github.com/elastic/elasticsearch/issues/135926))
* ESQL: Prevent circular alias references in `DeduplicateAggs` [#139175](https://github.com/elastic/elasticsearch/pull/139175) (issues: [#138346](https://github.com/elastic/elasticsearch/issues/138346), [#139541](https://github.com/elastic/elasticsearch/issues/139541))
* Fix ABSENT/PRESENT on agg with false filter [#139609](https://github.com/elastic/elasticsearch/pull/139609)
* Fix ST_DISTANCE handling of invalid geometry literals that fold to null [#140116](https://github.com/elastic/elasticsearch/pull/140116) (issue: [#138594](https://github.com/elastic/elasticsearch/issues/138594))

Inference:
* [Inference API] Fix auth exception listener not called bug [#139966](https://github.com/elastic/elasticsearch/pull/139966)

Infra/Core:
* Skip frozen nodes on disk watermark check [#140118](https://github.com/elastic/elasticsearch/pull/140118)

Infra/Node Lifecycle:
* Ensure initial state discovery does not block indefinitely on startup [#139467](https://github.com/elastic/elasticsearch/pull/139467)

Machine Learning:
* Reject updating low-priority model deployments to more than 1 allocation [#139989](https://github.com/elastic/elasticsearch/pull/139989) (issue: [#111227](https://github.com/elastic/elasticsearch/issues/111227))

Mapping:
* Fix: IPv6 address parsing with non-zero offset in `InetAddresses` [#139460](https://github.com/elastic/elasticsearch/pull/139460)

Recovery:
* Revert "Attempt to clean up index before remote transfer" [#139569](https://github.com/elastic/elasticsearch/pull/139569)

Snapshot/Restore:
* Register `disable_chunked_encoding` S3 repo setting [#139788](https://github.com/elastic/elasticsearch/pull/139788)

Transform:
* Reduce task match load [#139857](https://github.com/elastic/elasticsearch/pull/139857) (issue: [#139252](https://github.com/elastic/elasticsearch/issues/139252))



## 9.1.9 [elasticsearch-9.1.9-release-notes]

### Features and enhancements [elasticsearch-9.1.9-features-enhancements]

Infra/Core:
* Bump lz4 dependency [#138806](https://github.com/elastic/elasticsearch/pull/138806)

Infra/Logging:
* Upgrade ECS logging layout [#138854](https://github.com/elastic/elasticsearch/pull/138854)

Ingest Node:
* Upgrading tika to 3.2.3 [#139267](https://github.com/elastic/elasticsearch/pull/139267)

Security:
* Improve security migration resilience by handling version conflicts [#137558](https://github.com/elastic/elasticsearch/pull/137558)


### Fixes [elasticsearch-9.1.9-fixes]

CCS:
* Fix: Correctly pickup MRT value for `msearch`'s search requests [#138583](https://github.com/elastic/elasticsearch/pull/138583)

Cluster Coordination:
* Avoid stack overflow in `IndicesClusterStateService` `applyClusterState` [#132536](https://github.com/elastic/elasticsearch/pull/132536)

Downsampling:
* Fix multi fields in downsampling [#138869](https://github.com/elastic/elasticsearch/pull/138869)

ES|QL:
* Fixes esql class cast bug in STATS at planning level [#137511](https://github.com/elastic/elasticsearch/pull/137511) (issues: [#133992](https://github.com/elastic/elasticsearch/issues/133992), [#136598](https://github.com/elastic/elasticsearch/issues/136598))
* [ES|QL] Compare query builders using identity [#139080](https://github.com/elastic/elasticsearch/pull/139080)

Inference:
* [Inference API] Use dimensions field in JinaAI `text_embedding` requests [#139413](https://github.com/elastic/elasticsearch/pull/139413)

Infra/Core:
* GET /_migration/deprecations doesn't check disk watermarks against correct settings values [#138115](https://github.com/elastic/elasticsearch/pull/138115) (issue: [#137005](https://github.com/elastic/elasticsearch/issues/137005))

Ingest Node:
* Handle individual doc parsing failure in bulk request with pipeline [#138624](https://github.com/elastic/elasticsearch/pull/138624) (issue: [#138445](https://github.com/elastic/elasticsearch/issues/138445))

Machine Learning:
* Correctly handle empty inputs in `chunkedInfer()` [#138632](https://github.com/elastic/elasticsearch/pull/138632)

Search:
* Added logic for individual shard failure handling for `CompoundRetrieverBuilder` and fixed how partial search results flag is passed through to `CompoundRetrieverBuilder` [#136732](https://github.com/elastic/elasticsearch/pull/136732)

Security:
* More reliable trigger for security index migration [#139028](https://github.com/elastic/elasticsearch/pull/139028)

Stats:
* Improving performance of stats APIs when the number of shards is very large [#138126](https://github.com/elastic/elasticsearch/pull/138126) (issue: [#97222](https://github.com/elastic/elasticsearch/issues/97222))



## 9.2.3 [elasticsearch-9.2.3-release-notes]

### Features and enhancements [elasticsearch-9.2.3-features-enhancements]

Infra/Core:
* Bump lz4 dependency [#138806](https://github.com/elastic/elasticsearch/pull/138806)

Infra/Logging:
* Upgrade ECS logging layout [#138854](https://github.com/elastic/elasticsearch/pull/138854)

Ingest Node:
* Upgrading tika to 3.2.3 [#139267](https://github.com/elastic/elasticsearch/pull/139267)

Security:
* Improve security migration resilience by handling version conflicts [#137558](https://github.com/elastic/elasticsearch/pull/137558)

Vector Search:
* Add node scoped `vectors.indexing.use_gpu` setting [#138738](https://github.com/elastic/elasticsearch/pull/138738)


### Fixes [elasticsearch-9.2.3-fixes]

Data streams:
* Improving performance of get data streams API by avoiding getting effective mappings [#138948](https://github.com/elastic/elasticsearch/pull/138948)

Downsampling:
* Fix downsampling with disabled subobjects [#138715](https://github.com/elastic/elasticsearch/pull/138715)
* Fix multi fields in downsampling [#138869](https://github.com/elastic/elasticsearch/pull/138869)

ES|QL:
* Do not pack non-dimension fields in TS [#138929](https://github.com/elastic/elasticsearch/pull/138929)
* Fix columns ordering when pruning an INLINE STATS [#136827](https://github.com/elastic/elasticsearch/pull/136827) (issue: [#136797](https://github.com/elastic/elasticsearch/issues/136797))
* Fix enrich and lookup join resolution based on min transport version [#137431](https://github.com/elastic/elasticsearch/pull/137431)
* Fixes esql class cast bug in STATS at planning level [#137511](https://github.com/elastic/elasticsearch/pull/137511) (issues: [#133992](https://github.com/elastic/elasticsearch/issues/133992), [#136598](https://github.com/elastic/elasticsearch/issues/136598))
* [ES|QL] Compare query builders using identity [#139080](https://github.com/elastic/elasticsearch/pull/139080)

Inference:
* [Inference API] Use dimensions field in JinaAI `text_embedding` requests [#139413](https://github.com/elastic/elasticsearch/pull/139413)

Infra/Core:
* GET /_migration/deprecations doesn't check disk watermarks against correct settings values [#138115](https://github.com/elastic/elasticsearch/pull/138115) (issue: [#137005](https://github.com/elastic/elasticsearch/issues/137005))

Machine Learning:
* Correctly handle empty inputs in `chunkedInfer()` [#138632](https://github.com/elastic/elasticsearch/pull/138632)

Mapping:
* Fix offset maths bug in `InetAddress` parsing [#139420](https://github.com/elastic/elasticsearch/pull/139420)

Search:
* Added logic for individual shard failure handling for `CompoundRetrieverBuilder` and fixed how partial search results flag is passed through to `CompoundRetrieverBuilder` [#136732](https://github.com/elastic/elasticsearch/pull/136732)
* Speed up `LeafCollector#setScorer` in `TopHitsAggregator` [#138883](https://github.com/elastic/elasticsearch/pull/138883)

Security:
* More reliable trigger for security index migration [#139028](https://github.com/elastic/elasticsearch/pull/139028)

Stats:
* Improving performance of stats APIs when the number of shards is very large [#138126](https://github.com/elastic/elasticsearch/pull/138126) (issue: [#97222](https://github.com/elastic/elasticsearch/issues/97222))

Vector Search:
* Disallow index types updates to bbq_disk, revert [#139061](https://github.com/elastic/elasticsearch/pull/139061)



## 9.2.2 [elasticsearch-9.2.2-release-notes]

### Features and enhancements [elasticsearch-9.2.2-features-enhancements]

Authorization:
* [IRONSCALES] Add `manage`, `create_index`, `read`, `index`, `write`, `delete`, permission for third party agent indices `kibana_system` [#138094](https://github.com/elastic/elasticsearch/pull/138094) (issue: [#138093](https://github.com/elastic/elasticsearch/issues/138093))

ES|QL:
* Do not calculate query plan diff when not needed [#137721](https://github.com/elastic/elasticsearch/pull/137721)

Security:
* Upgrade UnboundID LDAP SDK to 7.0.3 [#138053](https://github.com/elastic/elasticsearch/pull/138053)

Snapshot/Restore:
* Upgrading commons-lang3 version for repository-hdfs plugin [#138589](https://github.com/elastic/elasticsearch/pull/138589)

Vector Search:
* Use IVF_PQ for GPU index build for large datasets [#137126](https://github.com/elastic/elasticsearch/pull/137126)


### Fixes [elasticsearch-9.2.2-fixes]

Aggregations:
* Break on `FieldData` when building global ordinals [#108875](https://github.com/elastic/elasticsearch/pull/108875) (issue: [#97075](https://github.com/elastic/elasticsearch/issues/97075))

Data streams:
* Fixing get data stream API when data stream index mode has been changed to `time_series` [#137852](https://github.com/elastic/elasticsearch/pull/137852)
* Prevent passing a pipeline to a logs stream bulk index request body [#137992](https://github.com/elastic/elasticsearch/pull/137992)

Downsampling:
* Fix: Downsample returns appropriate error when target index gets deleted unexpectedly. [#138228](https://github.com/elastic/elasticsearch/pull/138228)

ES|QL:
* ES|QL - Full text functions accept null as field parameter [#137430](https://github.com/elastic/elasticsearch/pull/137430) (issue: [#136608](https://github.com/elastic/elasticsearch/issues/136608))
* Fix StringIndexOutOfBoundsException in COMPLETION command when options are omitted. [#138363](https://github.com/elastic/elasticsearch/pull/138363) (issue: [#138361](https://github.com/elastic/elasticsearch/issues/138361))
* Fix integer overflow in block memory estimation [#138132](https://github.com/elastic/elasticsearch/pull/138132)
* Handle index deletion while querying in ES|QL [#137702](https://github.com/elastic/elasticsearch/pull/137702) (issue: [#135863](https://github.com/elastic/elasticsearch/issues/135863))
* Handle serialization of null blocks in `AggregateMetricDoubleBlock` [#138539](https://github.com/elastic/elasticsearch/pull/138539)

ILM+SLM:
* ILM Explain: valid JSON on truncated step info [#137638](https://github.com/elastic/elasticsearch/pull/137638) (issue: [#135458](https://github.com/elastic/elasticsearch/issues/135458))

Indices APIs:
* Serverless filtering create from [#137850](https://github.com/elastic/elasticsearch/pull/137850)

Infra/Core:
* Fix for GET /_migration/deprecations doesn't check deprecated affix settings correctly [#137976](https://github.com/elastic/elasticsearch/pull/137976) (issue: [#137008](https://github.com/elastic/elasticsearch/issues/137008))
* Fix for GET /_migration/deprecations doesn't report node deprecations if low watermark exceeded and GET /_migration/deprecations doesn't report node-level failures properly [#137964](https://github.com/elastic/elasticsearch/pull/137964) (issues: [#137010](https://github.com/elastic/elasticsearch/issues/137010), [#137004](https://github.com/elastic/elasticsearch/issues/137004))

Infra/Settings:
* Fix default value for some settings when filtered [#137652](https://github.com/elastic/elasticsearch/pull/137652) (issue: [#136333](https://github.com/elastic/elasticsearch/issues/136333))
* Restore API: Fix file settings handling [#137585](https://github.com/elastic/elasticsearch/pull/137585) (issue: [#122429](https://github.com/elastic/elasticsearch/issues/122429))

Ingest Node:
* Change `DatabaseNodeService` error logs to warnings [#138438](https://github.com/elastic/elasticsearch/pull/138438)
* Handle individual doc parsing failure in bulk request with pipeline [#138624](https://github.com/elastic/elasticsearch/pull/138624) (issue: [#138445](https://github.com/elastic/elasticsearch/issues/138445))
* Improve concurrency design of `GeoIpDownloader` [#137660](https://github.com/elastic/elasticsearch/pull/137660) (issues: [#135158](https://github.com/elastic/elasticsearch/issues/135158), [#130681](https://github.com/elastic/elasticsearch/issues/130681), [#135132](https://github.com/elastic/elasticsearch/issues/135132), [#133597](https://github.com/elastic/elasticsearch/issues/133597))

Machine Learning:
* Add validation for updating `num_threads` [#138122](https://github.com/elastic/elasticsearch/pull/138122) (issue: [#137129](https://github.com/elastic/elasticsearch/issues/137129))
* Bump anomalies index template version to install latest [#138097](https://github.com/elastic/elasticsearch/pull/138097)
* Fix ML calendar event update scalability issues [#136886](https://github.com/elastic/elasticsearch/pull/136886)
* Fix parsing of Google Model Garden Anthropic `message_start` event during `chat_completion` operation [#137926](https://github.com/elastic/elasticsearch/pull/137926)

Mapping:
* Fix `index.mapping.pattern_text.disable_templating` not registered issue [#138265](https://github.com/elastic/elasticsearch/pull/138265)
* Reject mappings that (eventually) set dimension and metric in the same field [#138308](https://github.com/elastic/elasticsearch/pull/138308)

Network:
* Convert `BytesTransportResponse` when proxying response from/to local node [#135873](https://github.com/elastic/elasticsearch/pull/135873)

Relevance:
* Fix semantic highlighting when using a `knn` query with minimum `similarity` and when using `bbq_disk` [#138140](https://github.com/elastic/elasticsearch/pull/138140)

Search:
* Fix Bug in `RankDocRetrieverBuilder` when `from` is set to Default (-1) [#137637](https://github.com/elastic/elasticsearch/pull/137637)
* Fix: add missing `vector_similarity_support` in InferenceFeatures [#138644](https://github.com/elastic/elasticsearch/pull/138644)
* Handle Query Timeouts During Collector Initialization in `QueryPhase` [#138084](https://github.com/elastic/elasticsearch/pull/138084)
* [LTR] Fix feature display order when using explain [#137671](https://github.com/elastic/elasticsearch/pull/137671)

Security:
* Principal Extraction from Certificate RDN Attribute Value in PKI Realm [#137230](https://github.com/elastic/elasticsearch/pull/137230)

Snapshot/Restore:
* Add length validation for `rename_replacement` parameter in snapshot restore request [#137859](https://github.com/elastic/elasticsearch/pull/137859)

TSDB:
* OTLP: return correct response type for partial successes [#137718](https://github.com/elastic/elasticsearch/pull/137718)

Vector Search:
* Fixing sorted indices for GPU built indices [#138138](https://github.com/elastic/elasticsearch/pull/138138)
* Update to Lucene 10.3.2 [#138230](https://github.com/elastic/elasticsearch/pull/138230) (issue: [#135718](https://github.com/elastic/elasticsearch/issues/135718))
* [Vector Search] Fix  wrong vector docvalue_fields [#137862](https://github.com/elastic/elasticsearch/pull/137862)



## 9.1.8 [elasticsearch-9.1.8-release-notes]

### Features and enhancements [elasticsearch-9.1.8-features-enhancements]

Authorization:
* [IRONSCALES] Add `manage`, `create_index`, `read`, `index`, `write`, `delete`, permission for third party agent indices `kibana_system` [#138094](https://github.com/elastic/elasticsearch/pull/138094) (issue: [#138093](https://github.com/elastic/elasticsearch/issues/138093))

Security:
* Upgrade UnboundID LDAP SDK to 7.0.3 [#138053](https://github.com/elastic/elasticsearch/pull/138053)

Snapshot/Restore:
* Upgrading commons-lang3 version for repository-hdfs plugin [#138589](https://github.com/elastic/elasticsearch/pull/138589)


### Fixes [elasticsearch-9.1.8-fixes]

Aggregations:
* Break on `FieldData` when building global ordinals [#108875](https://github.com/elastic/elasticsearch/pull/108875) (issue: [#97075](https://github.com/elastic/elasticsearch/issues/97075))

Downsampling:
* Fix: Downsample returns appropriate error when target index gets deleted unexpectedly. [#138228](https://github.com/elastic/elasticsearch/pull/138228)

ES|QL:
* Fix integer overflow in block memory estimation [#138132](https://github.com/elastic/elasticsearch/pull/138132)
* Handle index deletion while querying in ES|QL [#137702](https://github.com/elastic/elasticsearch/pull/137702) (issue: [#135863](https://github.com/elastic/elasticsearch/issues/135863))

ILM+SLM:
* ILM Explain: valid JSON on truncated step info [#137638](https://github.com/elastic/elasticsearch/pull/137638) (issue: [#135458](https://github.com/elastic/elasticsearch/issues/135458))

Indices APIs:
* Serverless filtering create from [#137850](https://github.com/elastic/elasticsearch/pull/137850)

Infra/Core:
* Fix for GET /_migration/deprecations doesn't check deprecated affix settings correctly [#137976](https://github.com/elastic/elasticsearch/pull/137976) (issue: [#137008](https://github.com/elastic/elasticsearch/issues/137008))

Infra/Settings:
* Fix default value for some settings when filtered [#137652](https://github.com/elastic/elasticsearch/pull/137652) (issue: [#136333](https://github.com/elastic/elasticsearch/issues/136333))
* Restore API: Fix file settings handling [#137585](https://github.com/elastic/elasticsearch/pull/137585) (issue: [#122429](https://github.com/elastic/elasticsearch/issues/122429))

Ingest Node:
* Improve concurrency design of `GeoIpDownloader` [#137660](https://github.com/elastic/elasticsearch/pull/137660) (issues: [#135158](https://github.com/elastic/elasticsearch/issues/135158), [#130681](https://github.com/elastic/elasticsearch/issues/130681), [#135132](https://github.com/elastic/elasticsearch/issues/135132), [#133597](https://github.com/elastic/elasticsearch/issues/133597))

Machine Learning:
* Bump anomalies index template version to install latest [#138097](https://github.com/elastic/elasticsearch/pull/138097)
* Fix ML calendar event update scalability issues [#136886](https://github.com/elastic/elasticsearch/pull/136886)

Mapping:
* Reject mappings that (eventually) set dimension and metric in the same field [#138308](https://github.com/elastic/elasticsearch/pull/138308)

Network:
* Convert `BytesTransportResponse` when proxying response from/to local node [#135873](https://github.com/elastic/elasticsearch/pull/135873)

Relevance:
* Fix semantic highlighting when using a `knn` query with minimum `similarity` [#138140](https://github.com/elastic/elasticsearch/pull/138140)

Search:
* Fix Bug in `RankDocRetrieverBuilder` when `from` is set to Default (-1) [#137637](https://github.com/elastic/elasticsearch/pull/137637)
* Handle Query Timeouts During Collector Initialization in `QueryPhase` [#138084](https://github.com/elastic/elasticsearch/pull/138084)

Security:
* Add User Profile Size Limit Enforced During Profile Updates [#137712](https://github.com/elastic/elasticsearch/pull/137712)
* Principal Extraction from Certificate RDN Attribute Value in PKI Realm [#137230](https://github.com/elastic/elasticsearch/pull/137230)

Snapshot/Restore:
* Add length validation for `rename_replacement` parameter in snapshot restore request [#137859](https://github.com/elastic/elasticsearch/pull/137859)

Vector Search:
* [Vector Search] Fix  wrong vector docvalue_fields [#137862](https://github.com/elastic/elasticsearch/pull/137862)



## 9.1.7 [elasticsearch-9.1.7-release-notes]

### Features and enhancements [elasticsearch-9.1.7-features-enhancements]

Authorization:
* [Cyera] Add `manage`, `create_index`, `read`, `index`, `write`, `delete`, permission for third party agent indices `kibana_system` [#134894](https://github.com/elastic/elasticsearch/pull/134894) (issue: [#134183](https://github.com/elastic/elasticsearch/issues/134183))
* [Sentinel One] Add `manage`, `create_index`, `read`, `index`, `write`, `delete`, permission for third-party agent indices in the `Kibana system` to support the threat event data stream. [#137222](https://github.com/elastic/elasticsearch/pull/137222) (issue: [#240901](https://github.com/elastic/elasticsearch/issues/240901))

Infra/Core:
* Upgrade ASM to 9.9 [#136963](https://github.com/elastic/elasticsearch/pull/136963)

Infra/Plugins:
* Error if installed plugin is inside plugins folder [#137398](https://github.com/elastic/elasticsearch/pull/137398) (issue: [#27401](https://github.com/elastic/elasticsearch/issues/27401))

Packaging:
* Update bundled JDK to Java 25.0.1+8 [#137640](https://github.com/elastic/elasticsearch/pull/137640)


### Fixes [elasticsearch-9.1.7-fixes]

Authorization:
* Grants `kibana_system` the ability to forcemerge certain indices [#135795](https://github.com/elastic/elasticsearch/pull/135795)
* Handle ._original stored fields with fls [#137442](https://github.com/elastic/elasticsearch/pull/137442)

ES|QL:
* Fix `ReplaceAliasingEvalWithProject` in case of shadowing [#137025](https://github.com/elastic/elasticsearch/pull/137025) (issue: [#137019](https://github.com/elastic/elasticsearch/issues/137019))

Geo:
* Fix `ignore_unmapped` setting when using `geo_shape` query with a pre-indexed shape [#136961](https://github.com/elastic/elasticsearch/pull/136961) (issue: [#136954](https://github.com/elastic/elasticsearch/issues/136954))

Indices APIs:
* Reindex-from-remote: Fail on manual slicing param [#137275](https://github.com/elastic/elasticsearch/pull/137275) (issue: [#136269](https://github.com/elastic/elasticsearch/issues/136269))

Infra/Node Lifecycle:
* Start readiness service after http is started [#136729](https://github.com/elastic/elasticsearch/pull/136729)

Ingest Node:
* Improve concurrency design of `EnterpriseGeoIpDownloader` [#134223](https://github.com/elastic/elasticsearch/pull/134223) (issue: [#126124](https://github.com/elastic/elasticsearch/issues/126124))

Machine Learning:
* Do not create inference endpoint if ID is used in existing mappings [#137055](https://github.com/elastic/elasticsearch/pull/137055) (issue: [#124272](https://github.com/elastic/elasticsearch/issues/124272))
* Perform query field validation for rerank task type [#137219](https://github.com/elastic/elasticsearch/pull/137219)

Mapping:
* Fix dropped ignore above fields [#137394](https://github.com/elastic/elasticsearch/pull/137394) (issue: [#137360](https://github.com/elastic/elasticsearch/issues/137360))
* Fixed geo point block loader slowness [#136147](https://github.com/elastic/elasticsearch/pull/136147)

Recovery:
* Catch exceptions from `mapperService` in `StoreRecovery.recoverFromLocalShards` [#137077](https://github.com/elastic/elasticsearch/pull/137077)

Search:
* Make `MutableSearchResponse` ref-counted to prevent use-after-close in async search [#134359](https://github.com/elastic/elasticsearch/pull/134359)
* Remove early phase failure in batched [#136889](https://github.com/elastic/elasticsearch/pull/136889) (issue: [#134151](https://github.com/elastic/elasticsearch/issues/134151))
* [LTR] Fix feature display order when using explain [#137671](https://github.com/elastic/elasticsearch/pull/137671)



## 9.2.1 [elasticsearch-9.2.1-release-notes]

### Features and enhancements [elasticsearch-9.2.1-features-enhancements]

Authorization:
* [Sentinel One] Add `manage`, `create_index`, `read`, `index`, `write`, `delete`, permission for third-party agent indices in the `Kibana system` to support the threat event data stream. [#137222](https://github.com/elastic/elasticsearch/pull/137222) (issue: [#240901](https://github.com/elastic/elasticsearch/issues/240901))

ES|QL:
* Enable new data types with created version [#136327](https://github.com/elastic/elasticsearch/pull/136327)

ILM+SLM:
* Allow opting out of force-merging on a cloned index in ILM's searchable snapshot action [#137375](https://github.com/elastic/elasticsearch/pull/137375)

Infra/Core:
* Upgrade ASM to 9.9 [#136963](https://github.com/elastic/elasticsearch/pull/136963)

Infra/Plugins:
* Error if installed plugin is inside plugins folder [#137398](https://github.com/elastic/elasticsearch/pull/137398) (issue: [#27401](https://github.com/elastic/elasticsearch/issues/27401))

Packaging:
* Update bundled JDK to Java 25.0.1+8 [#137640](https://github.com/elastic/elasticsearch/pull/137640)

Search:
* Adjust GPU graph building params [#137074](https://github.com/elastic/elasticsearch/pull/137074)


### Fixes [elasticsearch-9.2.1-fixes]

Aggregations:
* Reject invalid `reverse_nested` aggs [#137047](https://github.com/elastic/elasticsearch/pull/137047)

Allocation:
* Allow allocating clones over low watermark [#137399](https://github.com/elastic/elasticsearch/pull/137399)
* Handle indices with zero/missing uptime correctly in write-load calculation [#136929](https://github.com/elastic/elasticsearch/pull/136929)

Authorization:
* Grants `kibana_system` the ability to forcemerge certain indices [#135795](https://github.com/elastic/elasticsearch/pull/135795)
* Handle ._original stored fields with fls [#137442](https://github.com/elastic/elasticsearch/pull/137442)

Data streams:
* Taking additional settings providers into account for data stream effective settings [#137407](https://github.com/elastic/elasticsearch/pull/137407) (issue: [#137381](https://github.com/elastic/elasticsearch/issues/137381))

ES|QL:
* ESQL: Fix double release in inline stats when `LocalRelation` is reused [#136467](https://github.com/elastic/elasticsearch/pull/136467) (issue: [#135679](https://github.com/elastic/elasticsearch/issues/135679))
* ESQL: Fix lookup join filter pushdown to use semantic equality [#136818](https://github.com/elastic/elasticsearch/pull/136818) (issue: [#136599](https://github.com/elastic/elasticsearch/issues/136599))
* Extends constant MVs handling with warnings to general binary comparisons [#137387](https://github.com/elastic/elasticsearch/pull/137387)
* Fix `ReplaceAliasingEvalWithProject` in case of shadowing [#137025](https://github.com/elastic/elasticsearch/pull/137025) (issue: [#137019](https://github.com/elastic/elasticsearch/issues/137019))
* Fix handling equality with MV constants properly [#137032](https://github.com/elastic/elasticsearch/pull/137032) (issues: [#136998](https://github.com/elastic/elasticsearch/issues/136998), [#136939](https://github.com/elastic/elasticsearch/issues/136939))
* Make equals include ids for Alias, `TypedAttribute` [#132455](https://github.com/elastic/elasticsearch/pull/132455) (issues: [#131509](https://github.com/elastic/elasticsearch/issues/131509), [#132634](https://github.com/elastic/elasticsearch/issues/132634))
* Return `ConstNullBlock` in `FromAggMetricDouble` [#136773](https://github.com/elastic/elasticsearch/pull/136773)
* Return a better error message when Timestamp is renamed in TS queries [#136231](https://github.com/elastic/elasticsearch/pull/136231) (issue: [#134994](https://github.com/elastic/elasticsearch/issues/134994))

Geo:
* Fix `ignore_unmapped` setting when using `geo_shape` query with a pre-indexed shape [#136961](https://github.com/elastic/elasticsearch/pull/136961) (issue: [#136954](https://github.com/elastic/elasticsearch/issues/136954))

ILM+SLM:
* Remove `auto_expand_replicas` setting during index clone in `searchable_snapshot` [#137111](https://github.com/elastic/elasticsearch/pull/137111)

Indices APIs:
* Fix mapping conflicts in clone/split/shrink APIs [#137096](https://github.com/elastic/elasticsearch/pull/137096)
* Reindex-from-remote: Fail on manual slicing param [#137275](https://github.com/elastic/elasticsearch/pull/137275) (issue: [#136269](https://github.com/elastic/elasticsearch/issues/136269))

Infra/Node Lifecycle:
* Start readiness service after http is started [#136729](https://github.com/elastic/elasticsearch/pull/136729)

Ingest Node:
* Fix illegal_access_exception: class com.maxmind.db.Decoder from `ip_location` processor [#137479](https://github.com/elastic/elasticsearch/pull/137479)
* Improve concurrency design of `EnterpriseGeoIpDownloader` [#134223](https://github.com/elastic/elasticsearch/pull/134223) (issue: [#126124](https://github.com/elastic/elasticsearch/issues/126124))

Machine Learning:
* Do not create inference endpoint if ID is used in existing mappings [#137055](https://github.com/elastic/elasticsearch/pull/137055) (issue: [#124272](https://github.com/elastic/elasticsearch/issues/124272))
* Perform query field validation for rerank task type [#137219](https://github.com/elastic/elasticsearch/pull/137219)

Mapping:
* Fix dropped ignore above fields [#137394](https://github.com/elastic/elasticsearch/pull/137394) (issue: [#137360](https://github.com/elastic/elasticsearch/issues/137360))
* Fixed geo point block loader slowness [#136147](https://github.com/elastic/elasticsearch/pull/136147)

Recovery:
* Catch exceptions from `mapperService` in `StoreRecovery.recoverFromLocalShards` [#137077](https://github.com/elastic/elasticsearch/pull/137077)

Search:
* Disallow `max_inner_product`, swap `dot_product` for `cosine` for int8_hnsw GPU type [#136881](https://github.com/elastic/elasticsearch/pull/136881)
* Make `MutableSearchResponse` ref-counted to prevent use-after-close in async search [#134359](https://github.com/elastic/elasticsearch/pull/134359)
* Remove early phase failure in batched [#136889](https://github.com/elastic/elasticsearch/pull/136889) (issue: [#134151](https://github.com/elastic/elasticsearch/issues/134151))

TSDB:
* Enable `_otlp` usage with `create_doc`, `auto_configure` privileges [#137325](https://github.com/elastic/elasticsearch/pull/137325)

Vector Search:
* Use Suppliers To Get Inference Results In Semantic Queries [#136720](https://github.com/elastic/elasticsearch/pull/136720) (issue: [#136621](https://github.com/elastic/elasticsearch/issues/136621))



## 9.1.6 [elasticsearch-9.1.6-release-notes]

### Features and enhancements [elasticsearch-9.1.6-features-enhancements]

Authorization:
* Lazy compute and cache `grantsAll` per privilege [#136684](https://github.com/elastic/elasticsearch/pull/136684)

Infra/Core:
* Use java8 variant of apm-agent [#132651](https://github.com/elastic/elasticsearch/pull/132651)


### Fixes [elasticsearch-9.1.6-fixes]

Authorization:
* Drop project-id from threadcontext for CCS [#136664](https://github.com/elastic/elasticsearch/pull/136664)

ES|QL:
* Make `ResolveUnionTypes` rule stateless [#136492](https://github.com/elastic/elasticsearch/pull/136492)

Indices APIs:
* Reindex-from-remote: Validate basic auth params [#136501](https://github.com/elastic/elasticsearch/pull/136501) (issue: [#135925](https://github.com/elastic/elasticsearch/issues/135925))

Logs:
* Fix logsdb settings provider mapping filters [#136119](https://github.com/elastic/elasticsearch/pull/136119) (issue: [#136107](https://github.com/elastic/elasticsearch/issues/136107))

Machine Learning:
* Adjust jinaai rerank response parser to handle document field as string or object [#136751](https://github.com/elastic/elasticsearch/pull/136751)
* Clean up inference indices on failed endpoint creation [#136577](https://github.com/elastic/elasticsearch/pull/136577) (issue: [#123726](https://github.com/elastic/elasticsearch/issues/123726))
* Cohere service Model Id field is required [#136017](https://github.com/elastic/elasticsearch/pull/136017)
* Ensure queued `AbstractRunnables` are notified when executor stops [#135966](https://github.com/elastic/elasticsearch/pull/135966) (issue: [#134651](https://github.com/elastic/elasticsearch/issues/134651))
* Release cluster state [#136769](https://github.com/elastic/elasticsearch/pull/136769) (issue: [#123243](https://github.com/elastic/elasticsearch/issues/123243))

Mapping:
* Store full path in `_ignored` when ignoring dynamic array field [#136315](https://github.com/elastic/elasticsearch/pull/136315)

Search:
* Initialize `TermsEnum` eagerly [#136279](https://github.com/elastic/elasticsearch/pull/136279)

Security:
* Configurable HTTP read and connect timeouts for url based SAML metadata resolution [#136058](https://github.com/elastic/elasticsearch/pull/136058)
* Optimize Index Permission Automatons for Has Privileges [#136625](https://github.com/elastic/elasticsearch/pull/136625)

Transform:
* Allow dynamic updates to frequency [#136757](https://github.com/elastic/elasticsearch/pull/136757) (issue: [#133321](https://github.com/elastic/elasticsearch/issues/133321))

Vector Search:
* Cardinality Aggregator Throws `UnsupportedOperationException` When Field Type is Vector [#135994](https://github.com/elastic/elasticsearch/pull/135994)



## 9.2.0 [elasticsearch-9.2.0-release-notes]

### Highlights [elasticsearch-9.2.0-highlights]

::::{dropdown} Enable Failure Store for new logs data streams
The [Failure Store](docs-content://manage-data/data-store/data-streams/failure-store.md) is now enabled by default for new logs data streams matching the pattern `logs-*-*`. This means that such data streams will now store invalid documents in a
dedicated failure index instead of rejecting them, allowing better visibility and control over data quality issues without loosing data. This can be [enabled manually](docs-content://manage-data/data-store/data-streams/failure-store.md#set-up-failure-store-existing) for existing data streams. 
Note: With the failure store enabled, the http response code clients receive when indexing invalid documents will change from `400 Bad Request` to `201 Created`, with an additional response attribute `"failure_store" : "used"`.
::::

::::{dropdown} Add support for Lookup Join on Multiple Fields
Add support for Lookup Join on Multiple Fields e.g. FROM index1
| LOOKUP JOIN lookup_index on field1, field2
::::

::::{dropdown} Safely prevent overwriting objects in S3 repositories
Earlier versions of Elasticsearch had a small risk of inadvertently overwriting an object in an [AWS S3 snapshot
repository](docs-content://deploy-manage/tools/snapshot-and-restore/s3-repository.md) which, if it happened, might corrupt the
repository contents. From version 9.2.0 onwards, Elasticsearch uses S3's [conditional write
feature](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html) to prevent this corruption.

If you are using a snapshot repository with type `s3` backed by some storage which is not AWS S3, but which is fully S3-compatible,
then you will also get the benefits of this corruption protection by upgrading to 9.2.0 or later. Refer to [S3-compatible
services](docs-content://deploy-manage/tools/snapshot-and-restore/s3-repository.md#repository-s3-compatible-services) for more
information about using Elasticsearch with S3-compatible storage services.
::::

::::{dropdown} Add support for expressions with LOOKUP JOIN in tech preview
Enable Lookup Join on Expression Tech Preview
FROM index1 | LOOKUP JOIN lookup_index on left_field1 > right_field1 AND left_field2 <= right_field2
::::

::::{dropdown} Release DiskBBQ(`bbq_disk`) index type for `dense_vector` fields
This provides a new index type called DiskBBQ (`bbq_disk`).
DiskBBQ is a cluster based format that provides:
  - faster and cheaper indexing than HNSW
  - Better behavior in lower memory environments (degrades linearly, not exponentially)
  - Is near HNSW for QPS when the index is in memory

Current restrictions:
  - only floating point values are allowed currently
  - quantization is only to a single bit, so not recommended for low dimensionality vectors
  - all other restrictions that exist for `dense_vector` fields still apply

To utilize the format, its just like any other:

```yaml
PUT vectors
 {
   "mappings": {
     "properties": {
       "vector": {"type": "dense_vector", "index_options": {"type": "disk_bbq"}
     }
   }
 }
```

 Querying is just like any other field.

```yaml
POST vectors/_search{
  "query": {
    "knn": {
      "field": "vector",
      "query_vector": <vector>,
      "k": 3
    }
  }
}
```

`num_candidates` can be used for tuning approximate nature of the search.
Or, more granular control can be provided by setting `visit_percentage` directly.
::::

::::{dropdown} Enable INLINE STATS in non-snapshot builds
This effectively releases INLINE STATS into tech preview.
- Enable the lexing/grammar for INLINE STATS in non-snapshot builds.
- Enable more tests with FORK and INLINE STATS
::::

::::{dropdown} Allow direct IO for BBQ rescoring
BBQ rescoring performance can be drastically affected by the amount of available
off-heap RAM for use by the system page cache. When there is not enough off-heap RAM
to fit all the vector data in memory, BBQ search latencies can be affected by as much as 5000x.
Specifying the `vector.rescoring.directio=true` Java option on all vector search
nodes modifies rescoring to use direct IO, which eliminates these very high latencies
from searches in low-memory scenarios, at a cost of a reduction
in vector search performance for BBQ indices when the vectors do all fit in memory.

This option is released in 9.1 as a tech preview whilst we analyse its effect
for a variety of use cases.
::::

::::{dropdown} Add remote index support to LOOKUP JOIN
Queries containing LOOKUP JOIN now can be preformed on cross-cluster indices, for example:

```yaml
FROM logs-*, remote:logs-* | LOOKUP JOIN clients on ip | SORT timestamp | LIMIT 100
```
::::

::::{dropdown} New lucene 10.3.0 release
- Improved performance for lexical, vector and primary-key searches
- Use optimistic-with-checking KNN Query execution strategy in place of cross-thread global queue min-score checking. Improves performance and consistency.
- Bulk scoring added for floating point vectors in HNSW. Improving query latency and indexing throughput
- Multiple improvements to HNSW graph traversal and storage
::::

### Features and enhancements [elasticsearch-9.2.0-features-enhancements]

Allocation:
* Add second max queue latency stat to `ClusterInfo` [#132675](https://github.com/elastic/elasticsearch/pull/132675)

Authentication:
* Add attribute count to `SamlAttribute` `toString` [#131173](https://github.com/elastic/elasticsearch/pull/131173)
* Allow configuring SAML private attributes [#133154](https://github.com/elastic/elasticsearch/pull/133154)
* Correct slow log user for RCS 2.0 [#130140](https://github.com/elastic/elasticsearch/pull/130140)

Authorization:
* Add DLS stats to `_security/stats` [#135271](https://github.com/elastic/elasticsearch/pull/135271)
* Add hits and misses timing stats to DLS cache [#133314](https://github.com/elastic/elasticsearch/pull/133314)
* Add new `/_security/stats` endpoint [#134835](https://github.com/elastic/elasticsearch/pull/134835)
* Expose existing DLS cache x-pack usage statistics [#132845](https://github.com/elastic/elasticsearch/pull/132845)
* Lazy compute and cache `grantsAll` per privilege [#136684](https://github.com/elastic/elasticsearch/pull/136684)
* [Cyera] Add `manage`, `create_index`, `read`, `index`, `write`, `delete`, permission for third party agent indices `kibana_system` [#134894](https://github.com/elastic/elasticsearch/pull/134894) (issue: [#134183](https://github.com/elastic/elasticsearch/issues/134183))
* [Security] Add entity store and asset criticality index privileges to built in Editor, Viewer and Kibana System roles [#129662](https://github.com/elastic/elasticsearch/pull/129662)

Codec:
* Push down compute engine value loading of long based singleton numeric doc value to the es819 tsdb doc values codec. [#132622](https://github.com/elastic/elasticsearch/pull/132622)
* Push down loading of singleton dense double based field types to the … [#133397](https://github.com/elastic/elasticsearch/pull/133397)
* Skip iterating DISI when reading metric values [#133365](https://github.com/elastic/elasticsearch/pull/133365)

Data streams:
* DLM: Better `max_age` rollover for tiny retentions [#134941](https://github.com/elastic/elasticsearch/pull/134941) (issue: [#130960](https://github.com/elastic/elasticsearch/issues/130960))
* ES-11331 streams params restriction [#132967](https://github.com/elastic/elasticsearch/pull/132967)
* Enable Failure Store for new logs-*-* data streams [#131261](https://github.com/elastic/elasticsearch/pull/131261) (issue: [#131105](https://github.com/elastic/elasticsearch/issues/131105))
* Enable failure store for newly created OTel data streams [#131395](https://github.com/elastic/elasticsearch/pull/131395)
* Only Allow Enabling Streams If No Conflicting Indices Exist [#132064](https://github.com/elastic/elasticsearch/pull/132064)
* Restrict Indexing To Child Streams When Streams Is Enabled [#132011](https://github.com/elastic/elasticsearch/pull/132011)

Distributed:
* Run `TransportClusterStateAction` on local node [#129872](https://github.com/elastic/elasticsearch/pull/129872)

Downsampling:
* [Downsampling++] Add time series telemetry in xpack usage [#134214](https://github.com/elastic/elasticsearch/pull/134214) (issue: [#133953](https://github.com/elastic/elasticsearch/issues/133953))

ES|QL:
* Accept unsigned longs on MAX and MIN aggregations [#131694](https://github.com/elastic/elasticsearch/pull/131694)
* Add Dependency Checker for `LogicalLocalPlanOptimizer` [#130409](https://github.com/elastic/elasticsearch/pull/130409)
* Add SET instruction [#134029](https://github.com/elastic/elasticsearch/pull/134029)
* Add checks that optimizers do not modify the layout [#130855](https://github.com/elastic/elasticsearch/pull/130855) (issue: [#125576](https://github.com/elastic/elasticsearch/issues/125576))
* Add fast path for single value in VALUES aggregator [#130510](https://github.com/elastic/elasticsearch/pull/130510)
* Add optimized path for intermediate values aggregator [#131390](https://github.com/elastic/elasticsearch/pull/131390)
* Add query heads priority to `SliceQueue` [#133245](https://github.com/elastic/elasticsearch/pull/133245)
* Add remote index support to LOOKUP JOIN [#129013](https://github.com/elastic/elasticsearch/pull/129013)
* Add support for LOOKUP JOIN on multiple fields [#131559](https://github.com/elastic/elasticsearch/pull/131559)
* Add support for RLIKE (LIST) with pushdown [#129929](https://github.com/elastic/elasticsearch/pull/129929)
* Add support for `include_execution_metadata` parameter [#134446](https://github.com/elastic/elasticsearch/pull/134446)
* Add support for expressions with LOOKUP JOIN in tech preview [#134952](https://github.com/elastic/elasticsearch/pull/134952)
* Add telemetry support for Lookup Join On Expression [#134942](https://github.com/elastic/elasticsearch/pull/134942)
* Adding Contains ESQL String function [#133016](https://github.com/elastic/elasticsearch/pull/133016)
* Adds the `v_hamming` function for calculating the Hamming distance between two dense vectors [#132959](https://github.com/elastic/elasticsearch/pull/132959) (issue: [#132056](https://github.com/elastic/elasticsearch/issues/132056))
* Adopt a "LogicalPlan" approach to running multiple sub-queries (with INLINESTATS so far) [#128917](https://github.com/elastic/elasticsearch/pull/128917)
* Allow pruning columns added by `InlineJoin` [#131204](https://github.com/elastic/elasticsearch/pull/131204)
* Allow remote enrich after LOOKUP JOIN [#131940](https://github.com/elastic/elasticsearch/pull/131940)
* Consider min/max from predicates when transform date_trunc/bucket to `round_to` [#131341](https://github.com/elastic/elasticsearch/pull/131341)
* Consider min/max from predicates when transform date_trunc/bucket to `round_to` option 2 [#132143](https://github.com/elastic/elasticsearch/pull/132143)
* ES|QL - Allow multivalued query parameters [#134317](https://github.com/elastic/elasticsearch/pull/134317)
* ES|QL - KNN function [#135709](https://github.com/elastic/elasticsearch/pull/135709)
* ES|QL - add `dense_vector` field type [#135604](https://github.com/elastic/elasticsearch/pull/135604)
* ES|QL Absent and `AbsentOverTime` functions [#134475](https://github.com/elastic/elasticsearch/pull/134475) (issue: [#131069](https://github.com/elastic/elasticsearch/issues/131069))
* Enable `date` `date_nanos` implicit casting [#133369](https://github.com/elastic/elasticsearch/pull/133369)
* Esql `mv_contains` function [#133636](https://github.com/elastic/elasticsearch/pull/133636)
* Esql skip null metrics [#133087](https://github.com/elastic/elasticsearch/pull/133087) (issue: [#129524](https://github.com/elastic/elasticsearch/issues/129524))
* Fail `profile` on text response formats [#128627](https://github.com/elastic/elasticsearch/pull/128627)
* Implement `v_magnitude` function [#132765](https://github.com/elastic/elasticsearch/pull/132765) (issue: [#132768](https://github.com/elastic/elasticsearch/issues/132768))
* Improve Expanding Lookup Join performance by pushing a filter to the right side of the lookup join [#133166](https://github.com/elastic/elasticsearch/pull/133166)
* Improve cpu utilization with dynamic slice size in doc partitioning [#132774](https://github.com/elastic/elasticsearch/pull/132774)
* Integrate LIKE/RLIKE LIST with `ReplaceStringCasingWithInsensitiveRegexMatch` rule [#131531](https://github.com/elastic/elasticsearch/pull/131531)
* LOOKUP JOIN with expressions [#134098](https://github.com/elastic/elasticsearch/pull/134098)
* Make FUSE available in release builds [#135603](https://github.com/elastic/elasticsearch/pull/135603)
* Make INLINESTATS (and subplans) work with CCS [#134323](https://github.com/elastic/elasticsearch/pull/134323) (issue: [#124748](https://github.com/elastic/elasticsearch/issues/124748))
* Make `_tsid` available in metadata [#135204](https://github.com/elastic/elasticsearch/pull/135204) (issue: [#133205](https://github.com/elastic/elasticsearch/issues/133205))
* Performance improvements for Lookup Join on Expression [#135036](https://github.com/elastic/elasticsearch/pull/135036)
* Remove unnecessary calls to Fold [#130944](https://github.com/elastic/elasticsearch/pull/130944) (issue: [#119756](https://github.com/elastic/elasticsearch/issues/119756))
* Replace "representable" type error messages [#131775](https://github.com/elastic/elasticsearch/pull/131775)
* Replace `RoundTo` linear search evaluator with manual evaluators [#131733](https://github.com/elastic/elasticsearch/pull/131733)
* Rewrite `RoundTo` to `QueryAndTags` [#132512](https://github.com/elastic/elasticsearch/pull/132512)
* Run single phase aggregation when possible [#131485](https://github.com/elastic/elasticsearch/pull/131485)
* Some optimizations for constant blocks [#132456](https://github.com/elastic/elasticsearch/pull/132456)
* Speed up loading keyword fields with index sorts [#132950](https://github.com/elastic/elasticsearch/pull/132950)
* Speed up reading multivalued keywords [#131061](https://github.com/elastic/elasticsearch/pull/131061)
* Substitue `date_trunc` with `round_to` when the pre-calculated rounding points are available [#128639](https://github.com/elastic/elasticsearch/pull/128639)
* Support filters on inlinestats [#132934](https://github.com/elastic/elasticsearch/pull/132934)
* Support geohash, geotile and geohex grid types [#129581](https://github.com/elastic/elasticsearch/pull/129581)
* Support geohash, geotile and geohex grid types in ST_INTERSECTS and ST_DISJOINT [#133546](https://github.com/elastic/elasticsearch/pull/133546)
* Take INLINE STATS out of snapshot [#135403](https://github.com/elastic/elasticsearch/pull/135403)

ILM+SLM:
* Add `age_in_millis` to ILM Explain Response [#128866](https://github.com/elastic/elasticsearch/pull/128866) (issue: [#103659](https://github.com/elastic/elasticsearch/issues/103659))
* Enhancement: ILM sets `indexing_complete` to true from `ReadOnly` action [#129945](https://github.com/elastic/elasticsearch/pull/129945)
* ILM: Force merge on zero-replica cloned index before snapshotting for searchable snapshots [#133954](https://github.com/elastic/elasticsearch/pull/133954) (issue: [#75478](https://github.com/elastic/elasticsearch/issues/75478))

Indices APIs:
* Add index mode to resolve index response [#132858](https://github.com/elastic/elasticsearch/pull/132858)
* Add mode filter to _resolve/index [#133616](https://github.com/elastic/elasticsearch/pull/133616)

Inference:
* Added support to configure query timeout for inference [#131551](https://github.com/elastic/elasticsearch/pull/131551)

Infra/Core:
* Add .integration_knowledge system index for usage by AI assistants [#132506](https://github.com/elastic/elasticsearch/pull/132506)
* Extend kibana-system permissions to manage security entities [#133968](https://github.com/elastic/elasticsearch/pull/133968)
* Make `SecureString` comparisons constant time [#135053](https://github.com/elastic/elasticsearch/pull/135053)
* Support Fields API in conditional ingest processors [#131581](https://github.com/elastic/elasticsearch/pull/131581)
* Use java8 variant of apm-agent [#132651](https://github.com/elastic/elasticsearch/pull/132651)

Infra/Metrics:
* Upgrade apm-agent to 1.55.0 [#131510](https://github.com/elastic/elasticsearch/pull/131510)

Ingest Node:
* Add `copy_from` option to the Append processor [#132003](https://github.com/elastic/elasticsearch/pull/132003)
* Add classes to represent raw docs sampling configs [#134585](https://github.com/elastic/elasticsearch/pull/134585)
* Add option for Append Processor to skip/allow empty values [#105718](https://github.com/elastic/elasticsearch/pull/105718) (issue: [#104813](https://github.com/elastic/elasticsearch/issues/104813))
* Add recover_failure_document processor to remediate failurestore docs [#133360](https://github.com/elastic/elasticsearch/pull/133360)
* Adding a `merge_type` parameter to the ingest simulate API [#132210](https://github.com/elastic/elasticsearch/pull/132210) (issue: [#131608](https://github.com/elastic/elasticsearch/issues/131608))
* Adding simulate ingest effective mapping [#132833](https://github.com/elastic/elasticsearch/pull/132833)
* Component Templates: Add created and modified date [#131536](https://github.com/elastic/elasticsearch/pull/131536)
* Enable failure store for newly created APM datastreams [#131296](https://github.com/elastic/elasticsearch/pull/131296)
* Handle structured log messages [#131027](https://github.com/elastic/elasticsearch/pull/131027) (issue: [#130333](https://github.com/elastic/elasticsearch/issues/130333))
* Index template: Add created_date and modified_date [#132083](https://github.com/elastic/elasticsearch/pull/132083)
* Pipelines: Add `created_date` and `modified_date` [#130847](https://github.com/elastic/elasticsearch/pull/130847)
* Remove ingest conditionals `_type` deprecation warning [#134851](https://github.com/elastic/elasticsearch/pull/134851)

License:
* Improve scalability of get-license action [#134457](https://github.com/elastic/elasticsearch/pull/134457)

Machine Learning:
* Add ContextualAI Rerank Service Implementation to the Inference API [#134933](https://github.com/elastic/elasticsearch/pull/134933)
* Add `RerankRequestChunker` [#130485](https://github.com/elastic/elasticsearch/pull/130485)
* Add support for dimensions in google vertex ai request [#132689](https://github.com/elastic/elasticsearch/pull/132689)
* Added AI21 Completion and Chat Completion support to the Inference Plugin [#113757](https://github.com/elastic/elasticsearch/pull/113757)
* Added Google Model Garden Anthropic Completion and Chat Completion support to the Inference Plugin [#134080](https://github.com/elastic/elasticsearch/pull/134080)
* Added Llama provider support to the Inference Plugin [#130092](https://github.com/elastic/elasticsearch/pull/130092)
* Adding custom headers support openai text embeddings [#134960](https://github.com/elastic/elasticsearch/pull/134960)
* Adding headers support for OpenAI chat completion [#134504](https://github.com/elastic/elasticsearch/pull/134504)
* Block trained model updates from inference [#130940](https://github.com/elastic/elasticsearch/pull/130940) (issue: [#129999](https://github.com/elastic/elasticsearch/issues/129999))
* Cache Inference Endpoints [#133860](https://github.com/elastic/elasticsearch/pull/133860) (issue: [#133135](https://github.com/elastic/elasticsearch/issues/133135))
* Enable force inference endpoint deleting for invalid models and after stopping model deployment fails [#129090](https://github.com/elastic/elasticsearch/pull/129090)
* Remove upper limit for chunking settings [#133718](https://github.com/elastic/elasticsearch/pull/133718)
* Support Gemini thinking budget in inference API [#133599](https://github.com/elastic/elasticsearch/pull/133599)
* Supporting more timestamp formats in `_text_structure/find_structure` [#133745](https://github.com/elastic/elasticsearch/pull/133745)
* Track inference deployments [#131442](https://github.com/elastic/elasticsearch/pull/131442)
* [ML] Add Azure AI Rerank support to the Inference Plugin [#129848](https://github.com/elastic/elasticsearch/pull/129848)
* [ML] Add IBM watsonx Completion and Chat Completion support to the Inference Plugin [#129146](https://github.com/elastic/elasticsearch/pull/129146)

Mapping:
* Add new `pattern_text` field mapper in tech preview [#135370](https://github.com/elastic/elasticsearch/pull/135370)
* Adds transport-only flag to always include indices in the field caps transport response [#133074](https://github.com/elastic/elasticsearch/pull/133074)
* Improve block loader for source only runtime IP fields [#135393](https://github.com/elastic/elasticsearch/pull/135393)
* Improve block loader for source only runtime date fields [#135373](https://github.com/elastic/elasticsearch/pull/135373)
* Improve block loader for source only runtime fields of type double [#134629](https://github.com/elastic/elasticsearch/pull/134629)
* Improve block loader for source only runtime fields of type keyword [#135026](https://github.com/elastic/elasticsearch/pull/135026)
* Improve block loader for source only runtime fields of type long [#134117](https://github.com/elastic/elasticsearch/pull/134117)
* Optimize `dotCount` in expanding dot parser [#135263](https://github.com/elastic/elasticsearch/pull/135263)
* Runtime fields: pass down runtime field name as source filter when source mode is synthetic [#133897](https://github.com/elastic/elasticsearch/pull/133897)
* Use optimized field visitor for ignored source queries [#135039](https://github.com/elastic/elasticsearch/pull/135039)

Network:
* Add audit logging for stream content [#130594](https://github.com/elastic/elasticsearch/pull/130594)
* Allow adjustment of transport TLS handshake timeout [#130909](https://github.com/elastic/elasticsearch/pull/130909)
* Differentiate between initial and reconnect RCS connections [#134415](https://github.com/elastic/elasticsearch/pull/134415)
* Expose HTTP connection metrics to telemetry [#130939](https://github.com/elastic/elasticsearch/pull/130939)
* Return 429 instead of 500 for timeout handlers [#133111](https://github.com/elastic/elasticsearch/pull/133111)

Performance:
* Optimize `BytesArray::indexOf,` which is used heavily in ndjson parsing [#135087](https://github.com/elastic/elasticsearch/pull/135087)

Relevance:
* Add support for extended search usage telemetry [#135306](https://github.com/elastic/elasticsearch/pull/135306)
* Add support for weighted RRF in retrievers [#130658](https://github.com/elastic/elasticsearch/pull/130658)
* Enable `chunk_rescorer` in `text_similarity_reranker` [#135198](https://github.com/elastic/elasticsearch/pull/135198)
* Support querying multiple indices with the simplified RRF retriever [#134822](https://github.com/elastic/elasticsearch/pull/134822)
* Support querying multiple indices with the simplified linear retriever [#133720](https://github.com/elastic/elasticsearch/pull/133720)
* Support semantic reranking using contextual snippets instead of entire field text [#129369](https://github.com/elastic/elasticsearch/pull/129369)
* Text similarity reranker chunks and scores snippets [#133576](https://github.com/elastic/elasticsearch/pull/133576)

Search:
* Add executor name attribute to cache miss metrics [#135635](https://github.com/elastic/elasticsearch/pull/135635)
* Add file extension metadata to cache miss counter from `SharedBlobCacheService` [#134374](https://github.com/elastic/elasticsearch/pull/134374)
* Add relevant attributes to search took time APM metrics [#134232](https://github.com/elastic/elasticsearch/pull/134232)
* Add relevant attributes to shard search latency APM metrics [#134798](https://github.com/elastic/elasticsearch/pull/134798)
* Add support for per-field weights in simplified RRF retriever syntax [#132680](https://github.com/elastic/elasticsearch/pull/132680)
* Add time range bucketing attribute to APM shard search latency metrics [#135524](https://github.com/elastic/elasticsearch/pull/135524)
* Add top level normalizer for linear retriever [#129693](https://github.com/elastic/elasticsearch/pull/129693)
* Adds sparse vector index options settings to semantic_text field [#131058](https://github.com/elastic/elasticsearch/pull/131058)
* DFS search phase per shard duration APM metric [#135652](https://github.com/elastic/elasticsearch/pull/135652)
* Introduce new rescorer based on script [#74274](https://github.com/elastic/elasticsearch/pull/74274) (issue: [#52338](https://github.com/elastic/elasticsearch/issues/52338))
* Refresh potential lost connections at query start for `_search` [#130463](https://github.com/elastic/elasticsearch/pull/130463)
* Refresh potential lost connections at query start for field caps [#131517](https://github.com/elastic/elasticsearch/pull/131517)
* Support nested fields for term vectors API when using artificial documents [#92568](https://github.com/elastic/elasticsearch/pull/92568) (issue: [#91902](https://github.com/elastic/elasticsearch/issues/91902))
* Update to lucene 10.3.1 [#136030](https://github.com/elastic/elasticsearch/pull/136030)
* Upgrade elasticsearch to lucene 10.3.0 [#133980](https://github.com/elastic/elasticsearch/pull/133980)

Searchable Snapshots:
* Add cache miss and read metrics [#132497](https://github.com/elastic/elasticsearch/pull/132497)
* Add epoch blob-cache metric [#132547](https://github.com/elastic/elasticsearch/pull/132547)

Security:
* Add `LoadedSecureSettings` for keeping temporary secure settings loaded [#134349](https://github.com/elastic/elasticsearch/pull/134349)
* Add read permissions for osquery manager result indices [#130824](https://github.com/elastic/elasticsearch/pull/130824)
* Add signing configuration for cross cluster api keys [#134137](https://github.com/elastic/elasticsearch/pull/134137)
* Add trust configuration for cross cluster api keys [#134893](https://github.com/elastic/elasticsearch/pull/134893)
* Do not pass `ProjectMetadata` to lazy index permissions builder [#135337](https://github.com/elastic/elasticsearch/pull/135337)

Snapshot/Restore:
* Add extension points to remediate index metadata in during snapshot restore [#131706](https://github.com/elastic/elasticsearch/pull/131706)
* Expose S3 connection max idle time as a setting [#125552](https://github.com/elastic/elasticsearch/pull/125552)
* Improve lost-increment message in repo analysis [#131200](https://github.com/elastic/elasticsearch/pull/131200)
* Safely prevent overwriting objects in S3 repositories [#133030](https://github.com/elastic/elasticsearch/pull/133030) (issue: [#128565](https://github.com/elastic/elasticsearch/issues/128565))

Store:
* Add new `CachePopulationReason` [#130593](https://github.com/elastic/elasticsearch/pull/130593)
* Improve `ShardLockObtainFailedException` message [#134198](https://github.com/elastic/elasticsearch/pull/134198)

TLS:
* Add 'SslProfileExtension' SPI interface [#134609](https://github.com/elastic/elasticsearch/pull/134609)
* Add reload listener to `SslProfile` [#135244](https://github.com/elastic/elasticsearch/pull/135244)

TSDB:
* Add index setting that disables the `index.dimensions` based routing and `_tsid` creation strategy [#135673](https://github.com/elastic/elasticsearch/pull/135673)
* Add ordinal range encode for tsid [#133018](https://github.com/elastic/elasticsearch/pull/133018)
* Adds an OTLP metrics endpoint (`_otlp/v1/metrics`) as tech preview [#135401](https://github.com/elastic/elasticsearch/pull/135401)
* Improve TSDB ingestion by hashing dimensions only once, using a new auto-populeted `index.dimensions` private index setting [#135402](https://github.com/elastic/elasticsearch/pull/135402)

Vector Search:
* Add 'profile' support for knn query on HNSW with early termination [#135342](https://github.com/elastic/elasticsearch/pull/135342)
* Add GPUPlugin for indexing vectors on GPU [#135545](https://github.com/elastic/elasticsearch/pull/135545)
* Add low-level optimized Neon, AVX2, and AVX 512 float32 vector operations [#130635](https://github.com/elastic/elasticsearch/pull/130635)
* Add support for retrieving semantic_text's indexed chunks via fields API [#132410](https://github.com/elastic/elasticsearch/pull/132410)
* Add usage stats for `semantic_text` fields [#135262](https://github.com/elastic/elasticsearch/pull/135262)
* Allow direct IO for BBQ rescoring [#125921](https://github.com/elastic/elasticsearch/pull/125921)
* Allow including semantic field embeddings in `_source` [#134717](https://github.com/elastic/elasticsearch/pull/134717)
* Enable caching of all filters in `knn` queries [#134458](https://github.com/elastic/elasticsearch/pull/134458)
* Enable semantic search CCS when ccs_minimize_roundtrips=true [#135309](https://github.com/elastic/elasticsearch/pull/135309)
* Ensure vectors are always included in reindex actions [#130834](https://github.com/elastic/elasticsearch/pull/130834)
* Release DiskBBQ(`bbq_disk`) index type for `dense_vector` fields [#135299](https://github.com/elastic/elasticsearch/pull/135299)
* Remove vectors from `_source` transparently [#130382](https://github.com/elastic/elasticsearch/pull/130382)
* Speed up (filtered) KNN queries for flat vector fields [#130251](https://github.com/elastic/elasticsearch/pull/130251)
* Speed up `OptimizedScalarQuantizer` [#131599](https://github.com/elastic/elasticsearch/pull/131599)
* Support kNN filter on nested metadata [#113949](https://github.com/elastic/elasticsearch/pull/113949) (issues: [#128803](https://github.com/elastic/elasticsearch/issues/128803), [#106994](https://github.com/elastic/elasticsearch/issues/106994))
* Support using the semantic query across multiple inference IDs [#133675](https://github.com/elastic/elasticsearch/pull/133675)
* Wrap ES KNN queries with PatienceKNN query [#127223](https://github.com/elastic/elasticsearch/pull/127223)


### Fixes [elasticsearch-9.2.0-fixes]

Allocation:
* Make forecast write load accurate when shard numbers change [#129990](https://github.com/elastic/elasticsearch/pull/129990)

Analysis:
* Adding check for `isIndexed` in text fields when generating field exists queries to avoid ISE when field is stored but not indexed or with `doc_values` [#130531](https://github.com/elastic/elasticsearch/pull/130531)
* Avoid internal server error when suggester requires unigrams but no unigrams are provided, return bad request instead [#132321](https://github.com/elastic/elasticsearch/pull/132321) (issue: [#131928](https://github.com/elastic/elasticsearch/issues/131928))

Authorization:
* Drop project-id from threadcontext for CCS [#136664](https://github.com/elastic/elasticsearch/pull/136664)

Cluster Coordination:
* Avoid stack overflow in `IndicesClusterStateService` `applyClusterState` [#132536](https://github.com/elastic/elasticsearch/pull/132536)

Codec:
* Fix disk usage estimation for SORTED_SET doc values [#133722](https://github.com/elastic/elasticsearch/pull/133722)

Data streams:
* Add existing shards allocator settings to failure store allowed list [#131056](https://github.com/elastic/elasticsearch/pull/131056)
* Fix service destination template file name [#133403](https://github.com/elastic/elasticsearch/pull/133403)
* Using index setting providers for data stream setting validation [#136214](https://github.com/elastic/elasticsearch/pull/136214) (issue: [#136166](https://github.com/elastic/elasticsearch/issues/136166))

Distributed:
* Fix race condition in `RemoteClusterService.collectNodes()` [#131937](https://github.com/elastic/elasticsearch/pull/131937)

ES|QL:
* Add error message when using inline stats on TS [#136348](https://github.com/elastic/elasticsearch/pull/136348) (issue: [#136092](https://github.com/elastic/elasticsearch/issues/136092))
* Avoid rewrite `round_to` with expensive queries [#135987](https://github.com/elastic/elasticsearch/pull/135987)
* Create new block when filter `OrdinalBytesRefBlock` [#136444](https://github.com/elastic/elasticsearch/pull/136444) (issue: [#136423](https://github.com/elastic/elasticsearch/issues/136423))
* Fix FORK with union-types [#134033](https://github.com/elastic/elasticsearch/pull/134033) (issue: [#133973](https://github.com/elastic/elasticsearch/issues/133973))
* Fix `AsyncOperator` status values and add emitted rows [#132738](https://github.com/elastic/elasticsearch/pull/132738)
* Fix a breaker bug [#136105](https://github.com/elastic/elasticsearch/pull/136105) (issues: [#135224](https://github.com/elastic/elasticsearch/issues/135224), [#135260](https://github.com/elastic/elasticsearch/issues/135260))
* Fix alias id when drop all aggregates [#135247](https://github.com/elastic/elasticsearch/pull/135247)
* Fix async operator warnings not always sent when blocking [#132744](https://github.com/elastic/elasticsearch/pull/132744) (issues: [#130642](https://github.com/elastic/elasticsearch/issues/130642), [#132554](https://github.com/elastic/elasticsearch/issues/132554), [#132778](https://github.com/elastic/elasticsearch/issues/132778), [#130296](https://github.com/elastic/elasticsearch/issues/130296), [#132555](https://github.com/elastic/elasticsearch/issues/132555), [#131563](https://github.com/elastic/elasticsearch/issues/131563), [#131148](https://github.com/elastic/elasticsearch/issues/131148), [#132604](https://github.com/elastic/elasticsearch/issues/132604), [#128030](https://github.com/elastic/elasticsearch/issues/128030))
* Fix bug in topn [#133601](https://github.com/elastic/elasticsearch/pull/133601) (issues: [#133600](https://github.com/elastic/elasticsearch/issues/133600), [#133574](https://github.com/elastic/elasticsearch/issues/133574), [#133607](https://github.com/elastic/elasticsearch/issues/133607))
* Fix lookup index resolution when field-caps returns empty mapping [#132138](https://github.com/elastic/elasticsearch/pull/132138) (issue: [#132105](https://github.com/elastic/elasticsearch/issues/132105))
* Fix projection generation when pruning left join [#135446](https://github.com/elastic/elasticsearch/pull/135446)
* Fix union types lost attributes in `StubRelation` for inlinestats [#135547](https://github.com/elastic/elasticsearch/pull/135547)
* Fix: prevent duplication of "invalid index name" string in the final exception error message [#130027](https://github.com/elastic/elasticsearch/pull/130027)
* Fixes `countDistinctWithConditions` in csv-spec tests [#135097](https://github.com/elastic/elasticsearch/pull/135097) (issue: [#134380](https://github.com/elastic/elasticsearch/issues/134380))
* Handle right hand side of Inline Stats coming optimized with `LocalRelation` shortcut [#135011](https://github.com/elastic/elasticsearch/pull/135011)
* Limit when we push topn to lucene [#134497](https://github.com/elastic/elasticsearch/pull/134497)
* Make `ResolveUnionTypes` rule stateless [#136492](https://github.com/elastic/elasticsearch/pull/136492)
* Mark LOOKUP JOIN as `ExecutesOn.Any` by default [#133064](https://github.com/elastic/elasticsearch/pull/133064)
* Pass fix size instead of `maxPageSize` to `LuceneTopNOperator` scorer [#135767](https://github.com/elastic/elasticsearch/pull/135767)
* Replace any Attribute type when pushing down past Project [#135295](https://github.com/elastic/elasticsearch/pull/135295) (issue: [#134407](https://github.com/elastic/elasticsearch/issues/134407))
* Telemetry with inlinestats [#134309](https://github.com/elastic/elasticsearch/pull/134309)
* Throw 4xx instead of 5xx for ESQL malformed query params [#134879](https://github.com/elastic/elasticsearch/pull/134879) (issue: [#134618](https://github.com/elastic/elasticsearch/issues/134618))
* TopNOperator, release Row on failure [#130330](https://github.com/elastic/elasticsearch/pull/130330) (issue: [#130215](https://github.com/elastic/elasticsearch/issues/130215))
* [main]Prepare Index Like fix for backport to 9.1 and 8.19 [#130947](https://github.com/elastic/elasticsearch/pull/130947)

ILM+SLM:
* Add origin to client in SLM task [#135484](https://github.com/elastic/elasticsearch/pull/135484)
* Avoid counting snapshot failures twice in SLM [#136759](https://github.com/elastic/elasticsearch/pull/136759)
* Avoid running asynchronous ILM actions while ILM is stopped [#133683](https://github.com/elastic/elasticsearch/pull/133683) (issues: [#99859](https://github.com/elastic/elasticsearch/issues/99859), [#81234](https://github.com/elastic/elasticsearch/issues/81234), [#85097](https://github.com/elastic/elasticsearch/issues/85097))
* Correctly update SLM stats with master shutdown [#134152](https://github.com/elastic/elasticsearch/pull/134152)
* Fix log formatting in `SnapshotLifecycleTask` [#136709](https://github.com/elastic/elasticsearch/pull/136709)

Indices APIs:
* Reindex-from-remote: Validate basic auth params [#136501](https://github.com/elastic/elasticsearch/pull/136501) (issue: [#135925](https://github.com/elastic/elasticsearch/issues/135925))
* Updating `TransportSimulateIndexTemplateAction.resolveTemplate()` to account for data stream overrides [#132131](https://github.com/elastic/elasticsearch/pull/132131) (issue: [#131425](https://github.com/elastic/elasticsearch/issues/131425))

Infra/Core:
* Fix offset handling in Murmur3Hasher [#133193](https://github.com/elastic/elasticsearch/pull/133193)

Infra/Scripting:
* Fixed GeneralScriptException to return 400 http status code [#133659](https://github.com/elastic/elasticsearch/pull/133659)

Ingest Node:
* Add support for flexible access pattern to `NormalizeForStreamProcessor` [#134524](https://github.com/elastic/elasticsearch/pull/134524)
* Fix append processor `ignore_empty_values` edge case [#136649](https://github.com/elastic/elasticsearch/pull/136649)
* Fixing conditional processor mutability bugs [#134936](https://github.com/elastic/elasticsearch/pull/134936)

Logs:
* Fix logsdb settings provider mapping filters [#136119](https://github.com/elastic/elasticsearch/pull/136119) (issue: [#136107](https://github.com/elastic/elasticsearch/issues/136107))

Machine Learning:
* Add exception for perform embedding inference requests with query provided [#131641](https://github.com/elastic/elasticsearch/pull/131641)
* Adjust jinaai rerank response parser to handle document field as string or object [#136751](https://github.com/elastic/elasticsearch/pull/136751)
* Allow timeout during trained model download process [#129003](https://github.com/elastic/elasticsearch/pull/129003)
* Clean up inference indices on failed endpoint creation [#136577](https://github.com/elastic/elasticsearch/pull/136577) (issue: [#123726](https://github.com/elastic/elasticsearch/issues/123726))
* Cohere service Model Id field is required [#136017](https://github.com/elastic/elasticsearch/pull/136017)
* Ensure queued `AbstractRunnables` are notified when executor stops [#135966](https://github.com/elastic/elasticsearch/pull/135966) (issue: [#134651](https://github.com/elastic/elasticsearch/issues/134651))
* Fix model assignment error handling and assignment explanation generation [#133916](https://github.com/elastic/elasticsearch/pull/133916)
* Implementing latency improvements for EIS integration [#133861](https://github.com/elastic/elasticsearch/pull/133861)
* Improve memory estimation methods accuracy in `TrainedModelAssignmentRebalancer` and related classes [#133930](https://github.com/elastic/elasticsearch/pull/133930)
* Inference API disable partial search results [#132362](https://github.com/elastic/elasticsearch/pull/132362)
* Release cluster state [#136769](https://github.com/elastic/elasticsearch/pull/136769) (issue: [#123243](https://github.com/elastic/elasticsearch/issues/123243))
* Remove rate limit field from services API for EIS [#135838](https://github.com/elastic/elasticsearch/pull/135838)
* Return 429 status when `RequestExecutorService` queue full [#134178](https://github.com/elastic/elasticsearch/pull/134178)
* Sync Inference with Trained Model stats [#130544](https://github.com/elastic/elasticsearch/pull/130544) (issue: [#130339](https://github.com/elastic/elasticsearch/issues/130339))

Mapping:
* Store full path in `_ignored` when ignoring dynamic array field [#136315](https://github.com/elastic/elasticsearch/pull/136315)
* [Downsampling++] Allow merging of passthrough mappers with object mappers under certain conditions [#135431](https://github.com/elastic/elasticsearch/pull/135431)

Network:
* Fix `NullPointerException` in transport trace logger [#132243](https://github.com/elastic/elasticsearch/pull/132243)

Search:
* Adjust date docvalue formatting to return 4xx instead of 5xx [#132414](https://github.com/elastic/elasticsearch/pull/132414)
* Apply source excludes early when retrieving the `_inference_fields` [#135897](https://github.com/elastic/elasticsearch/pull/135897)
* Correct exception for missing nested path [#132408](https://github.com/elastic/elasticsearch/pull/132408)
* Handle special regex cases for version fields [#132511](https://github.com/elastic/elasticsearch/pull/132511)
* Initialize `TermsEnum` eagerly [#136279](https://github.com/elastic/elasticsearch/pull/136279)
* Support returning default `index_options` for `semantic_text` fields when `include_defaults` is true [#129967](https://github.com/elastic/elasticsearch/pull/129967)
* Switch to Sending a Bad Request User When Function Score Query Generates Negative Scores [#133357](https://github.com/elastic/elasticsearch/pull/133357) (issue: [#133358](https://github.com/elastic/elasticsearch/issues/133358))
* Tests for FORK's evaluation of field names used in `field_caps` resolve calls [#131723](https://github.com/elastic/elasticsearch/pull/131723)

Security:
* Configurable HTTP read and connect timeouts for url based SAML metadata resolution [#136058](https://github.com/elastic/elasticsearch/pull/136058)
* Optimize Index Permission Automatons for Has Privileges [#136625](https://github.com/elastic/elasticsearch/pull/136625)

TSDB:
* Fix warning when creating an OTel data stream [#133952](https://github.com/elastic/elasticsearch/pull/133952) (issue: [#132918](https://github.com/elastic/elasticsearch/issues/132918))

Transform:
* Fix stuck in STOPPING by retrying the startup task indefinitely until it succeeds [#132048](https://github.com/elastic/elasticsearch/pull/132048) (issue: [#128221](https://github.com/elastic/elasticsearch/issues/128221))

Vector Search:
* Bugfix 136545 [#136556](https://github.com/elastic/elasticsearch/pull/136556)
* Bugfix/disable matches highlight knn [#136563](https://github.com/elastic/elasticsearch/pull/136563)
* Cardinality Aggregator Throws `UnsupportedOperationException` When Field Type is Vector [#135994](https://github.com/elastic/elasticsearch/pull/135994)
* Fix _inference_fields handling on old indices [#136312](https://github.com/elastic/elasticsearch/pull/136312) (issue: [#136130](https://github.com/elastic/elasticsearch/issues/136130))
* Have top level knn searches tracked in query stats [#132548](https://github.com/elastic/elasticsearch/pull/132548)



## 9.0.8 [elasticsearch-9.0.8-release-notes]

### Highlights [elasticsearch-9.0.8-highlights]

::::{dropdown} Security advisory
The 9.0.8 release contains fixes for potential security vulnerabilities. Please see our [security advisory](https://discuss.elastic.co/c/announcements/security-announcements/31) for more details.
::::

### Features and enhancements [elasticsearch-9.0.8-features-enhancements]

Audit:
* Change reindex to use ::es-redacted:: filtering [#135414](https://github.com/elastic/elasticsearch/pull/135414)

Authorization:
* [Island Browser] Add `manage`, `create_index`, `read`, `index`, `write`, `delete`, permission for third party agent indices `kibana_system` [#134636](https://github.com/elastic/elasticsearch/pull/134636) (issue: [#134136](https://github.com/elastic/elasticsearch/issues/134136))

Infra/Plugins:
* Add Reason field to elastic-agent upgrade details metadata [#134711](https://github.com/elastic/elasticsearch/pull/134711)


### Fixes [elasticsearch-9.0.8-fixes]

Aggregations:
* Propagates filter() to aggregation functions' surrogates [#134461](https://github.com/elastic/elasticsearch/pull/134461) (issue: [#134380](https://github.com/elastic/elasticsearch/issues/134380))

ES|QL:
* Fix async get results with inconsistent headers [#135078](https://github.com/elastic/elasticsearch/pull/135078) (issue: [#135042](https://github.com/elastic/elasticsearch/issues/135042))

Engine:
* Bypass MMap arena grouping as this has caused issues with too many regions being mapped [#135012](https://github.com/elastic/elasticsearch/pull/135012)
* Fix deadlock in `ThreadPoolMergeScheduler` when a failing merge closes the `IndexWriter` [#134656](https://github.com/elastic/elasticsearch/pull/134656)

Geo:
* `CentroidCalculator` does not return negative summation weights [#135176](https://github.com/elastic/elasticsearch/pull/135176) (issue: [#131861](https://github.com/elastic/elasticsearch/issues/131861))

Infra/Node Lifecycle:
* Fix systemd notify to use a shared arena [#135235](https://github.com/elastic/elasticsearch/pull/135235)

Ingest Node:
* Correctly apply field path to JSON processor when adding contents to document root [#135479](https://github.com/elastic/elasticsearch/pull/135479)

Machine Learning:
* Add .reindexed-v7-ml-anomalies-* to anomaly results template index pattern [#135270](https://github.com/elastic/elasticsearch/pull/135270)
* Gracefully shutdown model deployment when node is removed from assignment routing [#134673](https://github.com/elastic/elasticsearch/pull/134673)
* Reset health status on successful empty checkpoint [#135653](https://github.com/elastic/elasticsearch/pull/135653) (issue: [#135650](https://github.com/elastic/elasticsearch/issues/135650))

Mapping:
* Fix for creating semantic_text fields on pre-8.11 indices crashing Elasticsearch [#135845](https://github.com/elastic/elasticsearch/pull/135845)

Search:
* Fix KQL case-sensitivity for keyword fields in ES|QL [#135776](https://github.com/elastic/elasticsearch/pull/135776) (issue: [#135772](https://github.com/elastic/elasticsearch/issues/135772))
* Prevent field caps from failing due to can match failure [#134134](https://github.com/elastic/elasticsearch/pull/134134) (issue: [#116106](https://github.com/elastic/elasticsearch/issues/116106))

Transform:
* Fix a bug in the GET _transform API that incorrectly claims some Transform configurations are missing [#134963](https://github.com/elastic/elasticsearch/pull/134963) (issue: [#134263](https://github.com/elastic/elasticsearch/issues/134263))
* Prevent Transform from queuing too many PIT close requests by waiting for PIT to close before finishing the checkpoint [#134955](https://github.com/elastic/elasticsearch/pull/134955) (issue: [#134925](https://github.com/elastic/elasticsearch/issues/134925))



## 9.1.5 [elasticsearch-9.1.5-release-notes]

### Highlights [elasticsearch-9.1.5-highlights]

::::{dropdown} Security advisory
The 9.1.5 release contains fixes for potential security vulnerabilities. Please see our [security advisory](https://discuss.elastic.co/c/announcements/security-announcements/31) for more details.
::::

::::{dropdown} Prevent LIMIT + MV_EXPAND before remote ENRICH
Queries using LIMIT followed by MV_EXPAND before a remote ENRICH can produce incorrect results due to distributed execution semantics.
These queries are now unsupported and produce an error. Example:

```yaml
FROM *:events | SORT @timestamp | LIMIT 2 | MV_EXPAND ip | ENRICH _remote:clientip_policy ON ip
```

To avoid this error, reorder your query, for example by moving ENRICH earlier in the pipeline.
::::

### Features and enhancements [elasticsearch-9.1.5-features-enhancements]

Audit:
* Change reindex to use ::es-redacted:: filtering [#135414](https://github.com/elastic/elasticsearch/pull/135414)

Authorization:
* [Island Browser] Add `manage`, `create_index`, `read`, `index`, `write`, `delete`, permission for third party agent indices `kibana_system` [#134636](https://github.com/elastic/elasticsearch/pull/134636) (issue: [#134136](https://github.com/elastic/elasticsearch/issues/134136))


### Fixes [elasticsearch-9.1.5-fixes]

Aggregations:
* Propagates filter() to aggregation functions' surrogates [#134461](https://github.com/elastic/elasticsearch/pull/134461) (issue: [#134380](https://github.com/elastic/elasticsearch/issues/134380))

Codec:
* Address es819 tsdb doc values format performance bug [#135505](https://github.com/elastic/elasticsearch/pull/135505) (issue: [#135340](https://github.com/elastic/elasticsearch/issues/135340))

ES|QL:
* Ban Limit + `MvExpand` before remote Enrich [#135051](https://github.com/elastic/elasticsearch/pull/135051)
* Fix async get results with inconsistent headers [#135078](https://github.com/elastic/elasticsearch/pull/135078) (issue: [#135042](https://github.com/elastic/elasticsearch/issues/135042))
* Fix expiration time in ES|QL async [#135209](https://github.com/elastic/elasticsearch/pull/135209) (issue: [#135169](https://github.com/elastic/elasticsearch/issues/135169))

Engine:
* Bypass MMap arena grouping as this has caused issues with too many regions being mapped [#135012](https://github.com/elastic/elasticsearch/pull/135012)
* Fix deadlock in `ThreadPoolMergeScheduler` when a failing merge closes the `IndexWriter` [#134656](https://github.com/elastic/elasticsearch/pull/134656)

Geo:
* `CentroidCalculator` does not return negative summation weights [#135176](https://github.com/elastic/elasticsearch/pull/135176) (issue: [#131861](https://github.com/elastic/elasticsearch/issues/131861))

Infra/Core:
* Bug fix: Facilitate second retrieval of the same value [#134790](https://github.com/elastic/elasticsearch/pull/134790) (issue: [#134770](https://github.com/elastic/elasticsearch/issues/134770))

Infra/Node Lifecycle:
* Fix systemd notify to use a shared arena [#135235](https://github.com/elastic/elasticsearch/pull/135235)

Ingest Node:
* Correctly apply field path to JSON processor when adding contents to document root [#135479](https://github.com/elastic/elasticsearch/pull/135479)

Machine Learning:
* Add .reindexed-v7-ml-anomalies-* to anomaly results template index pattern [#135270](https://github.com/elastic/elasticsearch/pull/135270)
* Gracefully shutdown model deployment when node is removed from assignment routing [#134673](https://github.com/elastic/elasticsearch/pull/134673)
* Reset health status on successful empty checkpoint [#135653](https://github.com/elastic/elasticsearch/pull/135653) (issue: [#135650](https://github.com/elastic/elasticsearch/issues/135650))
* Tolerate mixed types in datafeed stats sort [#135096](https://github.com/elastic/elasticsearch/pull/135096)

Mapping:
* Avoid holding references to `SearchExecutionContext` in `SourceConfirmedTextQuery` [#134887](https://github.com/elastic/elasticsearch/pull/134887)
* Fix for creating semantic_text fields on pre-8.11 indices crashing Elasticsearch [#135845](https://github.com/elastic/elasticsearch/pull/135845)
* Fixed match only text block loader not working when a keyword multi field is present [#134582](https://github.com/elastic/elasticsearch/pull/134582)

Search:
* Fix KQL case-sensitivity for keyword fields in ES|QL [#135776](https://github.com/elastic/elasticsearch/pull/135776) (issue: [#135772](https://github.com/elastic/elasticsearch/issues/135772))

Transform:
* Fix a bug in the GET _transform API that incorrectly claims some Transform configurations are missing [#134963](https://github.com/elastic/elasticsearch/pull/134963) (issue: [#134263](https://github.com/elastic/elasticsearch/issues/134263))
* Prevent Transform from queuing too many PIT close requests by waiting for PIT to close before finishing the checkpoint [#134955](https://github.com/elastic/elasticsearch/pull/134955) (issue: [#134925](https://github.com/elastic/elasticsearch/issues/134925))



## 9.1.4 [elasticsearch-9.1.4-release-notes]

### Features and enhancements [elasticsearch-9.1.4-features-enhancements]

Authorization:
* [Sentinel One] Add `manage`, `create_index`, `read`, `index`, `write`, `delete`, permission for third party agent indices `kibana_system` [#133793](https://github.com/elastic/elasticsearch/pull/133793) (issue: [#133703](https://github.com/elastic/elasticsearch/issues/133703))

FIPS:
* Bump bc-fips to 1.0.2.6 [#133198](https://github.com/elastic/elasticsearch/pull/133198)

Infra/Plugins:
* Add Reason field to elastic-agent upgrade details metadata [#134711](https://github.com/elastic/elasticsearch/pull/134711)

Network:
* Upgrade Netty to 4.1.126.Final [#134182](https://github.com/elastic/elasticsearch/pull/134182)

Security:
* Bump bcpkix version [#132853](https://github.com/elastic/elasticsearch/pull/132853)


### Fixes [elasticsearch-9.1.4-fixes]

Aggregations:
* Aggs: Fix CB on reduction phase [#133398](https://github.com/elastic/elasticsearch/pull/133398)

Authorization:
* Remove `DocumentSubsetBitsetCache` locking [#133681](https://github.com/elastic/elasticsearch/pull/133681) (issue: [#132842](https://github.com/elastic/elasticsearch/issues/132842))

ES|QL:
* Reserve memory for Lucene's TopN [#134235](https://github.com/elastic/elasticsearch/pull/134235)
* Track memory in evaluators [#133392](https://github.com/elastic/elasticsearch/pull/133392)

Indices APIs:
* Fix unnecessary determinization in index pattern conflict checks [#134231](https://github.com/elastic/elasticsearch/pull/134231) (issue: [#133652](https://github.com/elastic/elasticsearch/issues/133652))

Infra/Core:
* Remove `java.xml` from system modules [#133671](https://github.com/elastic/elasticsearch/pull/133671)

Infra/Scripting:
* Update `DefBootstrap` to handle Error from `ClassValue` [#133604](https://github.com/elastic/elasticsearch/pull/133604)

Infra/Settings:
* Use latest setting value when initializing setting watch [#134091](https://github.com/elastic/elasticsearch/pull/134091) (issue: [#133701](https://github.com/elastic/elasticsearch/issues/133701))

Ingest Node:
* Avoid stale enrich results after policy execution [#133752](https://github.com/elastic/elasticsearch/pull/133752)
* Fix `allow_duplicates` edge case bug in append processor [#134319](https://github.com/elastic/elasticsearch/pull/134319)
* Fix enrich caches outdated value after policy run [#133680](https://github.com/elastic/elasticsearch/pull/133680)

Machine Learning:
* Ensuring only a single request executor object is created [#133424](https://github.com/elastic/elasticsearch/pull/133424)
* Fix double-counting of inference memory in the assignment rebalancer [#133919](https://github.com/elastic/elasticsearch/pull/133919)

Mapping:
* Allow trailing empty string field names in paths of flattened field [#133611](https://github.com/elastic/elasticsearch/pull/133611) (issue: [#130139](https://github.com/elastic/elasticsearch/issues/130139))
* Fixed a bug where text fields in LogsDB indices did not use their keyword multi fields for block loading [#134253](https://github.com/elastic/elasticsearch/pull/134253)

Network:
* Remove Transfer-Encoding from HTTP request with no content [#133775](https://github.com/elastic/elasticsearch/pull/133775)

Relevance:
* Disallow creating `semantic_text` fields in indices created prior to 8.11.0 [#133080](https://github.com/elastic/elasticsearch/pull/133080)

Search:
* KQL: Support boolean operators in field queries [#133737](https://github.com/elastic/elasticsearch/pull/133737) (issue: [#132366](https://github.com/elastic/elasticsearch/issues/132366))
* Prevent field caps from failing due to can match failure [#134134](https://github.com/elastic/elasticsearch/pull/134134) (issue: [#116106](https://github.com/elastic/elasticsearch/issues/116106))
* Use inner query for equals/hashCode() in `SourceConfirmedTextQuery` [#134451](https://github.com/elastic/elasticsearch/pull/134451) (issue: [#134432](https://github.com/elastic/elasticsearch/issues/134432))

Snapshot/Restore:
* Delay S3 repo warning if default region absent [#133848](https://github.com/elastic/elasticsearch/pull/133848)



## 9.0.7 [elasticsearch-9.0.7-release-notes]

### Features and enhancements [elasticsearch-9.0.7-features-enhancements]

Authorization:
* [Sentinel One] Add `manage`, `create_index`, `read`, `index`, `write`, `delete`, permission for third party agent indices `kibana_system` [#133793](https://github.com/elastic/elasticsearch/pull/133793) (issue: [#133703](https://github.com/elastic/elasticsearch/issues/133703))

FIPS:
* Bump bc-fips to 1.0.2.6 [#133198](https://github.com/elastic/elasticsearch/pull/133198)

Network:
* Upgrade Netty to 4.1.126.Final [#134182](https://github.com/elastic/elasticsearch/pull/134182)

Security:
* Bump bcpkix version [#132853](https://github.com/elastic/elasticsearch/pull/132853)


### Fixes [elasticsearch-9.0.7-fixes]

Authorization:
* Remove `DocumentSubsetBitsetCache` locking [#133681](https://github.com/elastic/elasticsearch/pull/133681) (issue: [#132842](https://github.com/elastic/elasticsearch/issues/132842))

Indices APIs:
* Fix unnecessary determinization in index pattern conflict checks [#134231](https://github.com/elastic/elasticsearch/pull/134231) (issue: [#133652](https://github.com/elastic/elasticsearch/issues/133652))

Infra/Core:
* Remove `java.xml` from system modules [#133671](https://github.com/elastic/elasticsearch/pull/133671)

Infra/Scripting:
* Update `DefBootstrap` to handle Error from `ClassValue` [#133604](https://github.com/elastic/elasticsearch/pull/133604)

Infra/Settings:
* Use latest setting value when initializing setting watch [#134091](https://github.com/elastic/elasticsearch/pull/134091) (issue: [#133701](https://github.com/elastic/elasticsearch/issues/133701))

Ingest Node:
* Fix `allow_duplicates` edge case bug in append processor [#134319](https://github.com/elastic/elasticsearch/pull/134319)
* Fix enrich caches outdated value after policy run [#133680](https://github.com/elastic/elasticsearch/pull/133680)

Machine Learning:
* Ensuring only a single request executor object is created [#133424](https://github.com/elastic/elasticsearch/pull/133424)
* Fix double-counting of inference memory in the assignment rebalancer [#133919](https://github.com/elastic/elasticsearch/pull/133919)

Mapping:
* Allow trailing empty string field names in paths of flattened field [#133611](https://github.com/elastic/elasticsearch/pull/133611) (issue: [#130139](https://github.com/elastic/elasticsearch/issues/130139))

Relevance:
* Disallow creating `semantic_text` fields in indices created prior to 8.11.0 [#133080](https://github.com/elastic/elasticsearch/pull/133080)

Search:
* KQL: Support boolean operators in field queries [#133737](https://github.com/elastic/elasticsearch/pull/133737) (issue: [#132366](https://github.com/elastic/elasticsearch/issues/132366))



## 9.0.6 [elasticsearch-9.0.6-release-notes]

### Highlights [elasticsearch-9.0.6-highlights]

::::{dropdown} Security advisory
The 9.0.6 release contains fixes for potential security vulnerabilities. Please see our [security advisory](https://discuss.elastic.co/c/announcements/security-announcements/31) for more details.
::::

### Features and enhancements [elasticsearch-9.0.6-features-enhancements]

Authorization:
* [ExtraHop & QualysGAV] Add `manage`, `create_index`, `read`, `index`, `write`, `delete`, permission for third party agent indices `kibana_system` [#132387](https://github.com/elastic/elasticsearch/pull/132387) (issue: [#131825](https://github.com/elastic/elasticsearch/issues/131825))

Infra/REST API:
* Limit the depth of a filter [#133113](https://github.com/elastic/elasticsearch/pull/133113)

Ingest Node:
* Upgrading to tika 3.2.2 [#133410](https://github.com/elastic/elasticsearch/pull/133410)

Packaging:
* Update bundled JDK to Java 24.0.2+12 [#133119](https://github.com/elastic/elasticsearch/pull/133119)


### Fixes [elasticsearch-9.0.6-fixes]

EQL:
* Better error message for sequences with only one clause plus UNTIL [#132638](https://github.com/elastic/elasticsearch/pull/132638)
* Fix sequences with conditions involving keys and non-keys [#133134](https://github.com/elastic/elasticsearch/pull/133134)

Ingest Node:
* Change GeoIpCache and EnrichCache to LongAdder [#132922](https://github.com/elastic/elasticsearch/pull/132922)

License:
* Limit frequency of feature last-used time updates [#133004](https://github.com/elastic/elasticsearch/pull/133004)

Machine Learning:
* Disable child span for streaming tasks [#132945](https://github.com/elastic/elasticsearch/pull/132945)
* Improve EIS auth call logs and fix revocation bug [#132546](https://github.com/elastic/elasticsearch/pull/132546)
* Preserve lost thread context in node inference action. A lost context causes a memory leak if APM tracing is enabled [#132973](https://github.com/elastic/elasticsearch/pull/132973)



## 9.1.3 [elasticsearch-9.1.3-release-notes]

### Highlights [elasticsearch-9.1.3-highlights]

::::{dropdown} Security advisory
The 9.1.3 release contains fixes for potential security vulnerabilities. Please see our [security advisory](https://discuss.elastic.co/c/announcements/security-announcements/31) for more details.
::::

### Features and enhancements [elasticsearch-9.1.3-features-enhancements]

Infra/REST API:
* Limit the depth of a filter [#133113](https://github.com/elastic/elasticsearch/pull/133113)

Ingest Node:
* Upgrading to tika 3.2.2 [#133410](https://github.com/elastic/elasticsearch/pull/133410)

Packaging:
* Update bundled JDK to Java 24.0.2+12 [#133119](https://github.com/elastic/elasticsearch/pull/133119)


### Fixes [elasticsearch-9.1.3-fixes]

Data streams:
* Force rollover on write to true when data stream indices list is empty [#133347](https://github.com/elastic/elasticsearch/pull/133347) (issue: [#133176](https://github.com/elastic/elasticsearch/issues/133176))

EQL:
* Better error message for sequences with only one clause plus UNTIL [#132638](https://github.com/elastic/elasticsearch/pull/132638)
* Fix sequences with conditions involving keys and non-keys [#133134](https://github.com/elastic/elasticsearch/pull/133134)

ES|QL:
* Fix update expiration for async query [#133021](https://github.com/elastic/elasticsearch/pull/133021) (issue: [#130619](https://github.com/elastic/elasticsearch/issues/130619))

Ingest Node:
* Change GeoIpCache and EnrichCache to LongAdder [#132922](https://github.com/elastic/elasticsearch/pull/132922)

License:
* Limit frequency of feature last-used time updates [#133004](https://github.com/elastic/elasticsearch/pull/133004)

Machine Learning:
* Disable child span for streaming tasks [#132945](https://github.com/elastic/elasticsearch/pull/132945)
* Improve EIS auth call logs and fix revocation bug [#132546](https://github.com/elastic/elasticsearch/pull/132546)
* Preserve lost thread context in node inference action. A lost context causes a memory leak if APM tracing is enabled [#132973](https://github.com/elastic/elasticsearch/pull/132973)
* Update EIS sparse and dense embedding max batch size to 16 [#132646](https://github.com/elastic/elasticsearch/pull/132646)
* [EIS] Rename the elser 2 default model and the default inference endpoint [#130336](https://github.com/elastic/elasticsearch/pull/130336)

Search:
* Don't fail search if bottom doc can't be formatted [#133188](https://github.com/elastic/elasticsearch/pull/133188) (issue: [#125321](https://github.com/elastic/elasticsearch/issues/125321))



## 9.1.2 [elasticsearch-9.1.2-release-notes]

### Features and enhancements [elasticsearch-9.1.2-features-enhancements]

Authorization:
* [ExtraHop & QualysGAV] Add `manage`, `create_index`, `read`, `index`, `write`, `delete`, permission for third party agent indices `kibana_system` [#132387](https://github.com/elastic/elasticsearch/pull/132387) (issue: [#131825](https://github.com/elastic/elasticsearch/issues/131825))


### Fixes [elasticsearch-9.1.2-fixes]

Aggregations:
:::{dropdown} Validates parent aggregation type in `bucket_script`
The `bucket_script` pipeline aggregation didn’t validate that its parent aggregation was a multi-bucket aggregation.
This caused a `ClassCastException` at runtime when the parent was not multi-bucket.
[#132320](https://github.com/elastic/elasticsearch/pull/132320) adds a validation step so the aggregation fails early, preventing the runtime error. (issue: [#132272](https://github.com/elastic/elasticsearch/issues/132272))
:::

Codec:
:::{dropdown} Uses local segment `fieldInfos` for TSDB merge stats
Merging shrink TSDB or LogsDB indices in versions 8.19 or 9.1+ could fail when using `addIndexes` to combine Lucene segments directly.
In these cases, the `fieldInfos` value could differ between shards and the merged segment, causing incorrect merge statistics.
PR [#132597](https://github.com/elastic/elasticsearch/pull/132597) updates the process to use `fieldInfos` from each segment instead of the merged segment, ensuring accurate stats and preventing merge failures.
:::

ES|QL:
:::{dropdown} Fixes for `COPY_SIGN` function in ESQL
The `COPY_SIGN` function has been updated to better support the literal `NULL` in parameters.
[#132459](https://github.com/elastic/elasticsearch/pull/132459)
:::

Mapping:
:::{dropdown} Calculates text string length correctly for code points outside BMP
Strings parsed with the optimized UTF-8 parsing path had incorrect length calculations for characters outside the basic multilingual plane (BMP).
These characters require two UTF-16 code units, but the optimized path did not account for this, causing mismatches with the non-optimized path.
[#132593](https://github.com/elastic/elasticsearch/pull/132593) fixes the calculation to ensure consistent and correct string lengths.
:::

Search:
:::{dropdown} Always stops the timer when profiling the fetch phase
Exceptions in fetch sub-phases (for example, `setNextReader`) left the profiling timer running, causing mismatched start/stop calls and errors.
[#132570](https://github.com/elastic/elasticsearch/pull/132570) ensures the `timer.stop()` call always stops.
:::



## 9.0.5 [elasticsearch-9.0.5-release-notes]

### Features and enhancements [elasticsearch-9.0.5-features-enhancements]

Engine:
* Track & log when there is insufficient disk space available to execute merges [#131711](https://github.com/elastic/elasticsearch/pull/131711)


### Fixes [elasticsearch-9.0.5-fixes]

Aggregations:
:::{dropdown} Validate parent aggregation type in `bucket_script`
The `bucket_script` pipeline aggregation didn’t validate that its parent aggregation was a multi-bucket aggregation.
This caused a `ClassCastException` at runtime when the parent was not multi-bucket.
[#132320](https://github.com/elastic/elasticsearch/pull/132320) adds a validation step so the aggregation fails early, preventing the runtime error. (issue: [#132272](https://github.com/elastic/elasticsearch/issues/132272))
:::

Data streams:
:::{dropdown} Disables auto-sharding for LOOKUP index mode
Auto-sharding for data streams caused unsupported replica scaling when the index mode was set to `LOOKUP`.
This happened because lookup mappers do not support scaling beyond one replica.
[#131429](https://github.com/elastic/elasticsearch/pull/131429) resolves this issue by disabling auto-sharding for data streams with `LOOKUP` index modes, avoiding unsupported replica settings.
:::

EQL:
:::{dropdown} Resolves EQL parsing failure for IP-mapped fields in `OR` expressions
Parsing EQL queries failed when comparing the same IP-mapped field to multiple values joined by an `OR` expression.
This occurred because lookup operators were internally rewritten into `IN` expressions, which are unsupported for IP-type fields.
[#132167](https://github.com/elastic/elasticsearch/pull/132167) resolves the issue and ensures EQL can now successfully parse and execute such or queries involving IP fields. (issue: [#118621](https://github.com/elastic/elasticsearch/issues/118621))
:::
:::{dropdown} Prevent double invocation of EQL listener
In some cases, the EQL listener could be resolved twice, potentially leading to unexpected behavior.
[#124918](https://github.com/elastic/elasticsearch/pull/124918) updates the control flow to exit early and ensure the listener is only invoked once.
:::

ES|QL:
:::{dropdown} Disallow remote `ENRICH` after `LOOKUP JOIN`
Combining a `LOOKUP JOIN` with remote `ENRICH` could trigger a `ClassCastException` due to pipeline breaker interactions when limits or top-N queries were involved. [#131426](https://github.com/elastic/elasticsearch/pull/131426) adds a validation that forbids remote `ENRICH` after `LOOKUP JOIN`, preventing the runtime error. (issue: [#129372](https://github.com/elastic/elasticsearch/issues/129372))
:::
:::{dropdown} Fix `mv_expand` inconsistent column order
The `mv_expand` command could return columns in a different order depending on query execution paths. Now, the new attribute generated by `mv_expand` preserves the original field positions in the output. [#129745](https://github.com/elastic/elasticsearch/pull/129745) (issue: [#129000](https://github.com/elastic/elasticsearch/issues/129000))
:::
:::{dropdown} Fixes `ConcurrentModificationException` caused by live operator list
A `ConcurrentModificationException` caused test failures in `CrossClusterAsyncEnrichStopIT.testEnrichAfterStop` under certain conditions.
This happened because the ES|QL driver added a live operator list to the `DriverStatus` object, which could be modified while the status was being serialized.
[#132260](https://github.com/elastic/elasticsearch/pull/132260) fixes the issue by copying the operator list before storing it, preventing concurrent changes during status reads.
(issue: [#131564](https://github.com/elastic/elasticsearch/issues/131564))
:::

Infra/Core:
:::{dropdown} Grants server module read/write permissions for deprecated `path.shared_data` setting
The server module is now granted read/write permissions for the deprecated `path.shared_data` setting.
[#131680](https://github.com/elastic/elasticsearch/pull/131680) resolves issues surfaced in internal testing and ensures compatibility with legacy configurations.
:::

Ingest Node:
:::{dropdown} Correctly handle `download_database_on_pipeline_creation` in default or final pipelines
A bug in the `download_database_on_pipeline_creation` setting caused geoip databases not to download when the geoip processor was referenced from a pipeline processor in a default or final pipeline.
This resulted in documents being tagged with `_geoip_database_unavailable_GeoLite2-City.mmdb` instead of having geo data.
[#131236](https://github.com/elastic/elasticsearch/pull/131236) resolves the issue and ensures geoip databases download correctly in this scenario.
:::
:::{dropdown} Fixes incorrect mapping resolution in simulate ingest API when `mapping_addition` is provided
When using the simulate ingest API with a `mapping_addition`, the system incorrectly ignored the existing mapping of the target index and instead applied the mapping from a matching index template, if one existed.
This caused mismatches between the index and simulation behavior.
[#132101](https://github.com/elastic/elasticsearch/pull/132101) resolves the issue and ensures that the index’s actual mapping is used when available, preserving consistency between simulation and execution.
:::

Machine Learning:
:::{dropdown} Fix memory usage estimation for ELSER models
Using the deployment ID instead of the model ID caused `isElserV1Or2Model` to fail for ELSER models, because deployment IDs don’t start with `.elser_model_2`.
[#131630](https://github.com/elastic/elasticsearch/pull/131630) updates the code to pass the model ID, ensuring memory usage is estimated correctly.
:::
:::{dropdown} Prevents double-counting of allocations in trained model deployment memory estimation
A recent refactor introduced a bug that caused the trained model memory estimation to double-count the number of allocations, leading to inflated memory usage projections.
[#131990](https://github.com/elastic/elasticsearch/pull/131990) resolves the issue by reverting the change and restoring accurate memory estimation for trained model deployments.
:::

Mapping:
:::{dropdown} Fixes decoding failure for non-ASCII field names in `_ignored_source`
A decoding error occurred when field names in `_ignored_source` contained non-ASCII characters.
This happened because `String.length()` was used to calculate the byte length of the field name, which only works correctly for ASCII characters.
[#132018](https://github.com/elastic/elasticsearch/pull/132018) resolves the issue by using the actual byte array length of the encoded field name, ensuring proper decoding regardless of character encoding.
:::

Search:
:::{dropdown} Correct shard status reporting in point-in-time responses
The Open PIT API incorrectly swapped the skipped and failed shard counts when partial search results were allowed. This caused the API to report failed shards as skipped and vice versa. [#131391](https://github.com/elastic/elasticsearch/pull/131391) fixes the field mapping so shard status is reported accurately. (issue: [#131026](https://github.com/elastic/elasticsearch/issues/131026))
:::
:::{dropdown} Fix missing removal of query cancellation callback in QueryPhase
A missing removal of a query cancellation callback caused unintended timeouts or cancellations in later search phases when `allow_partial_search_results` was enabled, which could lead to `ArrayIndexOutOfBoundsException` errors.
[#130279](https://github.com/elastic/elasticsearch/pull/130279) resolves the issue and ensures predictable search execution. (issue: [#130071](https://github.com/elastic/elasticsearch/issues/130071))
:::
:::{dropdown} Preserve `boost` and `queryName` for semantic queries
Query rewrite logic dropped `boost` and `queryName` values for `match`, `knn`, and `sparse_vector` queries on `semantic_text` fields, causing query weighting and naming to be lost. [#129282](https://github.com/elastic/elasticsearch/pull/129282) resolves the issue so these values are now preserved correctly during query rewriting.
:::

Snapshot/Restore:
:::{dropdown} Improve error handling when verifying an empty snapshot repository

Verifying the integrity of a brand-new snapshot repository without any index blobs failed with a low-level error because the repository generation was `-1`, which cannot be sent over the wire. [#131677](https://github.com/elastic/elasticsearch/pull/131677) updates the logic to reject such requests early with a clearer, more helpful error message.
:::



## 9.1.1 [elasticsearch-9.1.1-release-notes]

### Fixes [elasticsearch-9.1.1-fixes]

Data streams:
:::{dropdown} Disables auto-sharding for LOOKUP index mode
Auto-sharding for data streams caused unsupported replica scaling when the index mode was set to `LOOKUP`.
This happened because lookup mappers do not support scaling beyond one replica.
[#131429](https://github.com/elastic/elasticsearch/pull/131429) resolves this issue by disabling auto-sharding for data streams with `LOOKUP` index mode, avoiding unsupported replica settings.
:::

EQL:
:::{dropdown} Resolves EQL parsing failure for IP-mapped fields in `OR` expressions
Parsing EQL queries failed when comparing the same IP-mapped field to multiple values joined by an `OR` expression.
This occurred because lookup operators were internally rewritten into `IN` expressions, which are unsupported for IP-type fields.
[#132167](https://github.com/elastic/elasticsearch/pull/132167) resolves the issue and ensures EQL can now successfully parse and execute such or queries involving IP fields. (issue: [#118621](https://github.com/elastic/elasticsearch/issues/118621))

ES|QL:
:::{dropdown} Fixes inconsistent equality and hashcode behavior for `ConstantNullBlock`
Inconsistent equality checks caused `constantNullBlock.equals(anyDoubleBlock)` to return false, even when `doubleBlock.equals(constantNullBlock)` returned true.
This asymmetry led to unreliable comparisons and mismatched hashcodes when `ConstantNullBlock` was functionally equivalent to other standard blocks.
[#131817](https://github.com/elastic/elasticsearch/pull/131817) resolves the issue and ensures both equality and hashcode functions are symmetric for these block types.
:::
:::{dropdown} Fixes `ConcurrentModificationException` caused by live operator list
A `ConcurrentModificationException` caused test failures in `CrossClusterAsyncEnrichStopIT.testEnrichAfterStop` under certain conditions.
This happened because the ES|QL driver added a live operator list to the `DriverStatus` object, which could be modified while the status was being serialized.
[#132260](https://github.com/elastic/elasticsearch/pull/132260) fixes the issue by copying the operator list before storing it, preventing concurrent changes during status reads.
(issue: [#131564](https://github.com/elastic/elasticsearch/issues/131564))
:::
:::{dropdown} Prevents null pointer exception for `to_lower` and `to_upper` with no parameters
Calling the `to_lower` or `to_upper` functions with no parameters caused a null pointer exception (NPE), instead of returning a clear error.
This behavior was a result of an older implementation of these functions.
[#131917](https://github.com/elastic/elasticsearch/pull/131917) resolves the issue and ensures that empty parameter calls now return the correct error message. (issue: [#131913](https://github.com/elastic/elasticsearch/issues/131913))
:::
:::{dropdown} Fixes `aggregate_metric_double` decoding and `mv_expand` behavior on multi-index queries
Sorting across multiple indices failed when one index contained an `aggregate_metric_double` field and another did not.
In this case, the missing field was encoded as `NullBlock` but later incorrectly decoded as `AggregateMetricDoubleBlock`, which expects four values. This mismatch caused decoding errors.
[#131658](https://github.com/elastic/elasticsearch/pull/131658) resolves the issue and also improves `mv_expand` by returning the input block unchanged for unsupported `AggregateMetricDoubleBlock` values, avoiding unnecessary errors.
:::
:::{dropdown} Fixes incorrect `ingest_took` value when combining bulk responses
Combining two `BulkResponse` objects with `ingest_took` set to `NO_INGEST_TOOK` resulted in a combined `ingest_took` value of `-2`, which was invalid.
This occurred because the combination logic failed to preserve the sentinel `NO_INGEST_TOOK` constant.
[#132088](https://github.com/elastic/elasticsearch/pull/132088) resolves the issue and ensures the result is correctly set to `NO_INGEST_TOOK` when applicable.
:::
:::{dropdown} Disallows remote ENRICH after FORK in query plans
An invalid combination of `FORK` followed by a remote-only `ENRICH` caused incorrect query planning and failed executions. [#131945](https://github.com/elastic/elasticsearch/pull/131945) resolves the issue by explicitly disallowing this combination, preventing invalid plans from being executed. (issue: [#131445](https://github.com/elastic/elasticsearch/issues/131445))
:::
:::{dropdown} Adds support for splitting large pages on load to avoid memory pressure
Loading large rows from a single segment occasionally created oversized pages when decoding values row-by-row, particularly for text and geo fields.
This could cause memory pressure or degraded performance.
[#131053](https://github.com/elastic/elasticsearch/pull/131053) resolves the issue by estimating the size of each page as rows are loaded.
If the estimated size exceeds a configurable `jumbo` threshold (defaulting to one megabyte), row loading stops early, the page is returned, and remaining rows are processed in subsequent iterations.
This prevents loading incomplete or oversized pages during data aggregation.
:::

Infra/Core:
:::{dropdown} Grants server module read/write permissions for deprecated `path.shared_data` setting
Grants the server module read/write access to the deprecated `path.shared_data` setting.
[#131680](https://github.com/elastic/elasticsearch/pull/131680) resolves issues surfaced in internal testing and ensures compatibility with legacy configurations.
:::

Ingest Node:
:::{dropdown} Fixes incorrect mapping resolution in simulate ingest API when `mapping_addition` is provided
When using the simulate ingest API with a `mapping_addition`, the system incorrectly ignored the existing mapping of the target index and instead applied the mapping from a matching index template, if one existed.
This caused mismatches between the index and simulation behavior.
[#132101](https://github.com/elastic/elasticsearch/pull/132101) resolves the issue and ensures that the index’s actual mapping is used when available, preserving consistency between simulation and execution.
:::

Machine Learning:
:::{dropdown} Prevents double-counting of allocations in trained model deployment memory estimation
A recent refactor introduced a bug that caused the trained model memory estimation to double-count the number of allocations, leading to inflated memory usage projections.
[#131990](https://github.com/elastic/elasticsearch/pull/131990) resolves the issue by reverting the change and restoring accurate memory estimation for trained model deployments.
:::

Mapping:
:::{dropdown} Fixes decoding failure for non-ASCII field names in `_ignored_source`
A decoding error occurred when field names in `_ignored_source` contained non-ASCII characters.
This happened because `String.length()` was used to calculate the byte length of the field name, which only works correctly for ASCII characters.
[#132018](https://github.com/elastic/elasticsearch/pull/132018) resolves the issue by using the actual byte array length of the encoded field name, ensuring proper decoding regardless of character encoding.
:::

Search:
:::{dropdown} Fixes index sort compatibility for `date_nanos` fields in indices created before 7.14
Indices created prior to version 7.14 that used an index sort on a `date_nanos` field could not be opened in more recent versions due to a mismatch in the default `index.sort.missing` value.
A change in version 7.14 modified the default from `Long.MIN_VALUE` to `0L`, which caused newer versions to reject those older indices.
[#132162](https://github.com/elastic/elasticsearch/pull/132162) resolves the issue by restoring the expected default value for indices created before 7.14, allowing them to open successfully in newer versions. (issue: [#132040](https://github.com/elastic/elasticsearch/issues/132040))
:::
:::{dropdown} Fix missing removal of query cancellation callback in QueryPhase
The timeout cancellation callback registered in `QueryPhase` via `addQueryCancellation` was not removed after the query phase completed.
This caused unintended timeouts or cancellations during subsequent phases under specific conditions (such as large datasets, low timeouts, and partial search results enabled).
[#130279](https://github.com/elastic/elasticsearch/pull/130279) resolves the issue and ensures predictable behavior by reintroducing the cleanup logic. (issue: [#130071](https://github.com/elastic/elasticsearch/issues/130071))
:::



## 9.1.0 [elasticsearch-9.1.0-release-notes]

### Highlights [elasticsearch-9.1.0-highlights]

::::{dropdown} Upgrade `repository-s3` to AWS SDK v2
In earlier versions of {{es}} the `repository-s3` plugin was based on the AWS SDK v1. AWS will withdraw support for this SDK before the end of the life of {{es}} 9.1 so we have migrated this plugin to the newer AWS SDK v2.
The two SDKs are not quite compatible, so please check the breaking changes documentation and test the new version thoroughly before upgrading any production workloads.
::::

::::{dropdown} Add ability to redirect ingestion failures on data streams to a failure store
Documents that encountered ingest pipeline failures or mapping conflicts
would previously be returned to the client as errors in the bulk and
index operations. Many client applications are not equipped to respond
to these failures. This leads to the failed documents often being
dropped by the client which cannot hold the broken documents
indefinitely. In many end user workloads, these failed documents
represent events that could be critical signals for observability or
security use cases.

To help mitigate this problem, data streams can now maintain a "failure
store" which is used to accept and hold documents that fail to be
ingested due to preventable configuration errors. The data stream's
failure store operates like a separate set of backing indices with their
own mappings and access patterns that allow Elasticsearch to accept
documents that would otherwise be rejected due to unhandled ingest
pipeline exceptions or mapping conflicts.

Users can enable redirection of ingest failures to the failure store on
new data streams by specifying it in the new `data_stream_options` field
inside of a component or index template:

```yaml
PUT _index_template/my-template
{
  "index_patterns": ["logs-test-*"],
  "data_stream": {},
  "template": {
    "data_stream_options": {
      "failure_store": {
        "enabled": true
      }
    }
  }
}
```

Existing data streams can be configured with the new data stream
`_options` endpoint:

```yaml
PUT _data_stream/logs-test-apache/_options
{
  "failure_store": {
    "enabled": "true"
  }
}
```

When redirection is enabled, any ingestion related failures will be
captured in the failure store if the cluster is able to, along with the
timestamp that the failure occurred, details about the error
encountered, and the document that could not be ingested. Since failure
stores are a kind of Elasticsearch index, we can search the data stream
for the failures that it has collected. The failures are not shown by
default as they are stored in different indices than the normal data
stream data. In order to retrieve the failures, we use the `_search` API
along with a new bit of index pattern syntax, the `::` selector.

```yaml
POST logs-test-apache::failures/_search
```

This index syntax informs the search operation to target the indices in
its failure store instead of its backing indices. It can be mixed in a
number of ways with other index patterns to include their failure store
indices in the search operation:

```yaml
POST logs-*::failures/_search
POST logs-*,logs-*::failures/_search
POST *::failures/_search
POST _query
{
  "query": "FROM my_data_stream*::failures"
}
```
::::

::::{dropdown} Mark Token Pruning for Sparse Vector as GA
Token pruning for sparse_vector queries has been live since 8.13 as tech preview.
As of 8.19.0 and 9.1.0, this is now generally available.
::::

::::{dropdown} Upgrade to lucene 10.2.2
* Reduce NeighborArray on-heap memory during HNSW graph building
* Fix IndexSortSortedNumericDocValuesRangeQuery for integer sorting
* ValueSource.fromDoubleValuesSource(dvs).getSortField() would throw errors when used if the DoubleValuesSource needed scores
----
::::

::::{dropdown} Release FORK in tech preview
Fork is a foundational building block that allows multiple branches of execution.
Conceptually, fork is:
- a bifurcation of the stream, with all data going to each fork branch, followed by
- a merge of the branches, enhanced with a discriminator column called FORK:

Example:

```yaml
FROM test
| FORK
( WHERE content:"fox" )
( WHERE content:"dog" )
| SORT _fork
```

The FORK command add a discriminator column called `_fork`:

```yaml
| id  | content   | _fork |
|-----|-----------|-------|
| 3   | brown fox | fork1 |
| 4   | white dog | fork2 |
```
::::

::::{dropdown} ES|QL cross-cluster querying is now generally available
The ES|QL Cross-Cluster querying feature has been in technical preview since 8.13.
As of releases 8.19.0 and 9.1.0 this is now generally available.
This feature allows you to run ES|QL queries across multiple clusters.
::::

### Features and enhancements [elasticsearch-9.1.0-features-enhancements]

Allocation:
* Accumulate compute() calls and iterations between convergences [#126008](https://github.com/elastic/elasticsearch/pull/126008) (issue: [#100850](https://github.com/elastic/elasticsearch/issues/100850))
* Add `FailedShardEntry` info to shard-failed task source string [#125520](https://github.com/elastic/elasticsearch/pull/125520) (issue: [#102606](https://github.com/elastic/elasticsearch/issues/102606))
* Add cache support in `TransportGetAllocationStatsAction` [#124898](https://github.com/elastic/elasticsearch/pull/124898) (issue: [#110716](https://github.com/elastic/elasticsearch/issues/110716))
* Add cancellation support in `TransportGetAllocationStatsAction` [#127371](https://github.com/elastic/elasticsearch/pull/127371) (issue: [#123248](https://github.com/elastic/elasticsearch/issues/123248))
* Allow balancing weights to be set per tier [#126091](https://github.com/elastic/elasticsearch/pull/126091)
* Introduce `AllocationBalancingRoundSummaryService` [#120957](https://github.com/elastic/elasticsearch/pull/120957)
* More efficient sort in `tryRelocateShard` [#128063](https://github.com/elastic/elasticsearch/pull/128063)

Analysis:
* Synonyms API - Add refresh parameter to check synonyms index and reload analyzers [#126935](https://github.com/elastic/elasticsearch/pull/126935) (issue: [#121441](https://github.com/elastic/elasticsearch/issues/121441))

Authentication:
* Add Support for Providing a custom `ServiceAccountTokenStore` through `SecurityExtensions` [#126612](https://github.com/elastic/elasticsearch/pull/126612)
* Implement SAML custom attributes support for Identity Provider [#128176](https://github.com/elastic/elasticsearch/pull/128176)
* Permit at+jwt typ header value in jwt access tokens [#126687](https://github.com/elastic/elasticsearch/pull/126687) (issue: [#119370](https://github.com/elastic/elasticsearch/issues/119370))

Authorization:
* Add Microsoft Graph Delegated Authorization Realm Plugin [#127910](https://github.com/elastic/elasticsearch/pull/127910)
* Check `TooComplex` exception for `HasPrivileges` body [#128870](https://github.com/elastic/elasticsearch/pull/128870)
* Delegated authorization using Microsoft Graph (SDK) [#128396](https://github.com/elastic/elasticsearch/pull/128396)
* Fix unsupported privileges error message during role and API key crea… [#128858](https://github.com/elastic/elasticsearch/pull/128858) (issue: [#128132](https://github.com/elastic/elasticsearch/issues/128132))
* Granting `kibana_system` reserved role access to "all" privileges to `.adhoc.alerts*` and `.internal.adhoc.alerts*` indices [#127321](https://github.com/elastic/elasticsearch/pull/127321)
* [Security Solution] Add `read` index privileges to `kibana_system` role for Microsoft Defender integration indexes [#126803](https://github.com/elastic/elasticsearch/pull/126803)

CCS:
* Check if index patterns conform to valid format before validation [#122497](https://github.com/elastic/elasticsearch/pull/122497)

CRUD:
* Add `IndexingPressureMonitor` to monitor large indexing operations [#126372](https://github.com/elastic/elasticsearch/pull/126372)
* Enhance memory accounting for document expansion and introduce max document size limit [#123543](https://github.com/elastic/elasticsearch/pull/123543)

Codec:
* First step optimizing tsdb doc values codec merging [#125403](https://github.com/elastic/elasticsearch/pull/125403)
* Use default Lucene postings format when index mode is standard. [#128509](https://github.com/elastic/elasticsearch/pull/128509)

Data streams:
* Add ability to redirect ingestion failures on data streams to a failure store [#126973](https://github.com/elastic/elasticsearch/pull/126973)
* Add index mode to get data stream API [#122486](https://github.com/elastic/elasticsearch/pull/122486)
* Run `TransportGetDataStreamLifecycleAction` on local node [#125214](https://github.com/elastic/elasticsearch/pull/125214)
* Run `TransportGetDataStreamOptionsAction` on local node [#125213](https://github.com/elastic/elasticsearch/pull/125213)
* Run `TransportGetDataStreamsAction` on local node [#122852](https://github.com/elastic/elasticsearch/pull/122852)
* Update ecs@mappings.json with new GenAI fields [#129122](https://github.com/elastic/elasticsearch/pull/129122)
* [Failure store] Introduce dedicated failure store lifecycle configuration [#127314](https://github.com/elastic/elasticsearch/pull/127314)
* [Failure store] Introduce default retention for failure indices [#127573](https://github.com/elastic/elasticsearch/pull/127573)
* [apm-data] Enable 'date_detection' for all apm data streams [#128913](https://github.com/elastic/elasticsearch/pull/128913)

Distributed:
* Account for time taken to write index buffers in `IndexingMemoryController` [#126786](https://github.com/elastic/elasticsearch/pull/126786)

ES|QL:
* Add MATCH_PHRASE [#127661](https://github.com/elastic/elasticsearch/pull/127661)
* Add Support for LIKE (LIST) [#129170](https://github.com/elastic/elasticsearch/pull/129170)
* Add `documents_found` and `values_loaded` [#125631](https://github.com/elastic/elasticsearch/pull/125631)
* Add `suggested_cast` [#127139](https://github.com/elastic/elasticsearch/pull/127139)
* Add emit time to hash aggregation status [#127988](https://github.com/elastic/elasticsearch/pull/127988)
* Add initial grammar and changes for FORK [#121948](https://github.com/elastic/elasticsearch/pull/121948)
* Add initial grammar and planning for RRF (snapshot) [#123396](https://github.com/elastic/elasticsearch/pull/123396)
* Add local optimizations for `constant_keyword` [#127549](https://github.com/elastic/elasticsearch/pull/127549)
* Add optimization to purge join on null merge key [#127583](https://github.com/elastic/elasticsearch/pull/127583) (issue: [#125577](https://github.com/elastic/elasticsearch/issues/125577))
* Add support for LOOKUP JOIN on aliases [#128519](https://github.com/elastic/elasticsearch/pull/128519)
* Add support for parameters in LIMIT command [#128464](https://github.com/elastic/elasticsearch/pull/128464)
* Aggressive release of shard contexts [#129454](https://github.com/elastic/elasticsearch/pull/129454)
* Allow lookup join on mixed numeric fields [#128263](https://github.com/elastic/elasticsearch/pull/128263)
* Allow partial results in ES|QL [#121942](https://github.com/elastic/elasticsearch/pull/121942)
* Avoid `NamedWritable` in block serialization [#124394](https://github.com/elastic/elasticsearch/pull/124394)
* COMPLETION command grammar and logical plan [#126319](https://github.com/elastic/elasticsearch/pull/126319)
* Calculate concurrent node limit [#124901](https://github.com/elastic/elasticsearch/pull/124901)
* Change queries ID to be the same as the async [#127472](https://github.com/elastic/elasticsearch/pull/127472) (issue: [#127187](https://github.com/elastic/elasticsearch/issues/127187))
* Double parameter markers for identifiers [#122459](https://github.com/elastic/elasticsearch/pull/122459)
* ESQL: Enhanced `DATE_TRUNC` with arbitrary intervals [#120302](https://github.com/elastic/elasticsearch/pull/120302) (issue: [#120094](https://github.com/elastic/elasticsearch/issues/120094))
* ES|QL - Add COMPLETION command as a tech preview feature [#128948](https://github.com/elastic/elasticsearch/pull/128948) (issue: [#124405](https://github.com/elastic/elasticsearch/issues/124405))
* ES|QL - Add `match_phrase` full text function (tech preview) [#128925](https://github.com/elastic/elasticsearch/pull/128925)
* ES|QL - Allow full text functions to be used in STATS [#125479](https://github.com/elastic/elasticsearch/pull/125479) (issue: [#125481](https://github.com/elastic/elasticsearch/issues/125481))
* ES|QL cross-cluster querying is now generally available [#130032](https://github.com/elastic/elasticsearch/pull/130032)
* ES|QL slow log [#124094](https://github.com/elastic/elasticsearch/pull/124094)
* ES|QL: Support `::date` in inline cast [#123460](https://github.com/elastic/elasticsearch/pull/123460) (issue: [#116746](https://github.com/elastic/elasticsearch/issues/116746))
* Emit ordinal output block for values aggregate [#127201](https://github.com/elastic/elasticsearch/pull/127201)
* Fix sorting when `aggregate_metric_double` present [#125191](https://github.com/elastic/elasticsearch/pull/125191)
* Heuristics to pick efficient partitioning [#125739](https://github.com/elastic/elasticsearch/pull/125739)
* Implement runtime skip_unavailable=true [#121240](https://github.com/elastic/elasticsearch/pull/121240)
* Include failures in partial response [#124929](https://github.com/elastic/elasticsearch/pull/124929)
* Infer the score mode to use from the Lucene collector [#125930](https://github.com/elastic/elasticsearch/pull/125930)
* Introduce `AggregateMetricDoubleBlock` [#127299](https://github.com/elastic/elasticsearch/pull/127299)
* Introduce `allow_partial_results` setting in ES|QL [#122890](https://github.com/elastic/elasticsearch/pull/122890)
* Introduce a pre-mapping logical plan processing step [#121260](https://github.com/elastic/elasticsearch/pull/121260)
* Keep ordinals in conversion functions [#125357](https://github.com/elastic/elasticsearch/pull/125357)
* List/get query API [#124832](https://github.com/elastic/elasticsearch/pull/124832) (issue: [#124827](https://github.com/elastic/elasticsearch/issues/124827))
* Log partial failures [#129164](https://github.com/elastic/elasticsearch/pull/129164)
* Optimize ordinal inputs in Values aggregation [#127849](https://github.com/elastic/elasticsearch/pull/127849)
* Pragma to load from stored fields [#122891](https://github.com/elastic/elasticsearch/pull/122891)
* Push more `==`s on text fields to lucene [#126641](https://github.com/elastic/elasticsearch/pull/126641)
* Pushdown Lookup Join past Project [#129503](https://github.com/elastic/elasticsearch/pull/129503) (issue: [#119082](https://github.com/elastic/elasticsearch/issues/119082))
* Pushdown constructs doing case-insensitive regexes [#128393](https://github.com/elastic/elasticsearch/pull/128393) (issue: [#127479](https://github.com/elastic/elasticsearch/issues/127479))
* Pushdown for LIKE (LIST) [#129557](https://github.com/elastic/elasticsearch/pull/129557)
* ROUND_TO function [#128278](https://github.com/elastic/elasticsearch/pull/128278)
* Release FORK in tech preview [#129606](https://github.com/elastic/elasticsearch/pull/129606)
* Remove page alignment in exchange sink [#124610](https://github.com/elastic/elasticsearch/pull/124610)
* Render `aggregate_metric_double` [#122660](https://github.com/elastic/elasticsearch/pull/122660)
* Report `original_types` [#124913](https://github.com/elastic/elasticsearch/pull/124913)
* Report failures on partial results [#124823](https://github.com/elastic/elasticsearch/pull/124823)
* Retry ES|QL node requests on shard level failures [#120774](https://github.com/elastic/elasticsearch/pull/120774)
* Retry shard movements during ESQL query [#126653](https://github.com/elastic/elasticsearch/pull/126653)
* Run coordinating `can_match` in field-caps [#127734](https://github.com/elastic/elasticsearch/pull/127734)
* Skip unused STATS groups by adding a Top N `BlockHash` implementation [#127148](https://github.com/elastic/elasticsearch/pull/127148)
* Specialize ags `AddInput` for each block type [#127582](https://github.com/elastic/elasticsearch/pull/127582)
* Speed loading stored fields [#127348](https://github.com/elastic/elasticsearch/pull/127348)
* Support partial results in CCS in ES|QL [#122708](https://github.com/elastic/elasticsearch/pull/122708)
* Support subset of metrics in aggregate metric double [#121805](https://github.com/elastic/elasticsearch/pull/121805)
* Take double parameter markers for identifiers out of snapshot [#125690](https://github.com/elastic/elasticsearch/pull/125690)
* `ToAggregateMetricDouble` function [#124595](https://github.com/elastic/elasticsearch/pull/124595)
* `text ==` and `text !=` pushdown [#127355](https://github.com/elastic/elasticsearch/pull/127355)

Engine:
* Throttle indexing when disk IO throttling is disabled [#129245](https://github.com/elastic/elasticsearch/pull/129245)
* Track & log when there is insufficient disk space available to execute merges [#131711](https://github.com/elastic/elasticsearch/pull/131711)

Geo:
* Support explicit Z/M attributes using WKT geometry [#125896](https://github.com/elastic/elasticsearch/pull/125896) (issue: [#123111](https://github.com/elastic/elasticsearch/issues/123111))

Health:
* Add health indicator impact to `HealthPeriodicLogger` [#122390](https://github.com/elastic/elasticsearch/pull/122390)

ILM+SLM:
* Add `index.lifecycle.skip` index-scoped setting to instruct ILM to skip processing specific indices [#128736](https://github.com/elastic/elasticsearch/pull/128736)
* Batch ILM policy cluster state updates [#122917] [#126529](https://github.com/elastic/elasticsearch/pull/126529) (issue: [#122917](https://github.com/elastic/elasticsearch/issues/122917))
* Improve SLM Health Indicator to cover missing snapshot [#121370](https://github.com/elastic/elasticsearch/pull/121370)
* Optimize usage calculation in ILM policies retrieval API [#106953](https://github.com/elastic/elasticsearch/pull/106953) (issue: [#105773](https://github.com/elastic/elasticsearch/issues/105773))
* Process ILM cluster state updates on another thread [#123712](https://github.com/elastic/elasticsearch/pull/123712)
* Run `TransportExplainLifecycleAction` on local node [#122885](https://github.com/elastic/elasticsearch/pull/122885)
* Run `TransportGetLifecycleAction` on local node [#126002](https://github.com/elastic/elasticsearch/pull/126002)
* Run `TransportGetStatusAction` on local node [#129367](https://github.com/elastic/elasticsearch/pull/129367)
* Truncate `step_info` and error reason in ILM execution state and history [#125054](https://github.com/elastic/elasticsearch/pull/125054) (issue: [#124181](https://github.com/elastic/elasticsearch/issues/124181))

IdentityProvider:
* Add "extension" attribute validation to IdP SPs [#128805](https://github.com/elastic/elasticsearch/pull/128805)
* Add transport version support for IDP_CUSTOM_SAML_ATTRIBUTES_ADDED_8_19 [#128798](https://github.com/elastic/elasticsearch/pull/128798)

Indices APIs:
* Add RemoveBlock API to allow `DELETE /{index}/_block/{block}` [#129128](https://github.com/elastic/elasticsearch/pull/129128)
* Avoid creating known_fields for every check in Alias [#124690](https://github.com/elastic/elasticsearch/pull/124690)
* Run `TransportGetIndexAction` on local node [#125652](https://github.com/elastic/elasticsearch/pull/125652)
* Run `TransportGetMappingsAction` on local node [#122921](https://github.com/elastic/elasticsearch/pull/122921)
* Run `TransportGetSettingsAction` on local node [#126051](https://github.com/elastic/elasticsearch/pull/126051)
* Throw exception for unknown token in RestIndexPutAliasAction [#124708](https://github.com/elastic/elasticsearch/pull/124708)
* Throw exception for unsupported values type in Alias [#124737](https://github.com/elastic/elasticsearch/pull/124737)

Inference:
* Adding Google VertexAI chat completion integration [#128105](https://github.com/elastic/elasticsearch/pull/128105)
* Adding Google VertexAI completion integration [#128694](https://github.com/elastic/elasticsearch/pull/128694)
* [Inference API] Rename `model_id` prop to model in EIS sparse inference request body [#122272](https://github.com/elastic/elasticsearch/pull/122272)

Infra/CLI:
* Use logs dir as working directory [#124966](https://github.com/elastic/elasticsearch/pull/124966)

Infra/Core:
* Give Kibana user 'all' permissions for .entity_analytics.* indices [#123588](https://github.com/elastic/elasticsearch/pull/123588)
* Improve support for bytecode patching signed jars [#128613](https://github.com/elastic/elasticsearch/pull/128613)
* Permanently switch from Java SecurityManager to Entitlements. The Java SecurityManager has been deprecated since Java 17, and it is now completely disabled in Java 24. In order to retain an similar level of protection, Elasticsearch implemented its own protection mechanism, Entitlements. Starting with this version, Entitlements will permanently replace the Java SecurityManager. [#125117](https://github.com/elastic/elasticsearch/pull/125117)

Infra/Metrics:
* Add thread pool utilization metric [#120363](https://github.com/elastic/elasticsearch/pull/120363)
* Publish queue latency metrics from tracked thread pools [#120488](https://github.com/elastic/elasticsearch/pull/120488)

Infra/Settings:
* Allow float settings to be configured with other settings as default [#126751](https://github.com/elastic/elasticsearch/pull/126751)
* Allow passing several reserved state chunks in single process call [#124574](https://github.com/elastic/elasticsearch/pull/124574)
* Ensure config reload on ..data symlink switch for CSI driver support [#127628](https://github.com/elastic/elasticsearch/pull/127628)
* `FileWatchingService` shoudld not throw for missing file [#126264](https://github.com/elastic/elasticsearch/pull/126264)

Ingest Node:
* Adding `NormalizeForStreamProcessor` [#125699](https://github.com/elastic/elasticsearch/pull/125699)
* Run `TransportEnrichStatsAction` on local node [#121256](https://github.com/elastic/elasticsearch/pull/121256)

Logs:
* Conditionally force sequential reading in `LuceneSyntheticSourceChangesSnapshot` [#128473](https://github.com/elastic/elasticsearch/pull/128473)

Machine Learning:
* Add Custom inference service [#127939](https://github.com/elastic/elasticsearch/pull/127939)
* Add Telemetry for models without adaptive allocations [#129161](https://github.com/elastic/elasticsearch/pull/129161)
* Add `ModelRegistryMetadata` to Cluster State [#121106](https://github.com/elastic/elasticsearch/pull/121106)
* Add `none` chunking strategy to disable automatic chunking for inference endpoints [#129150](https://github.com/elastic/elasticsearch/pull/129150)
* Add recursive chunker [#126866](https://github.com/elastic/elasticsearch/pull/126866)
* Added Mistral Chat Completion support to the Inference Plugin [#128538](https://github.com/elastic/elasticsearch/pull/128538)
* Adding VoyageAI's v3.5 models [#128241](https://github.com/elastic/elasticsearch/pull/128241)
* Adding common rerank options to Perform Inference API [#125239](https://github.com/elastic/elasticsearch/pull/125239) (issue: [#111273](https://github.com/elastic/elasticsearch/issues/111273))
* Adding elser default endpoint for EIS [#122066](https://github.com/elastic/elasticsearch/pull/122066)
* Adding endpoint creation validation to `ElasticInferenceService` [#117642](https://github.com/elastic/elasticsearch/pull/117642)
* Adding integration for VoyageAI embeddings and rerank models [#122134](https://github.com/elastic/elasticsearch/pull/122134)
* Adding support for binary embedding type to Cohere service embedding type [#120751](https://github.com/elastic/elasticsearch/pull/120751)
* Adding support for specifying embedding type to Jina AI service settings [#121548](https://github.com/elastic/elasticsearch/pull/121548)
* Adding validation to `ElasticsearchInternalService` [#123044](https://github.com/elastic/elasticsearch/pull/123044)
* Bedrock Cohere Task Settings Support [#126493](https://github.com/elastic/elasticsearch/pull/126493) (issue: [#126156](https://github.com/elastic/elasticsearch/issues/126156))
* ES|QL SAMPLE aggregation function [#127629](https://github.com/elastic/elasticsearch/pull/127629)
* ES|QL `change_point` processing command [#120998](https://github.com/elastic/elasticsearch/pull/120998)
* ES|QL random sampling [#125570](https://github.com/elastic/elasticsearch/pull/125570)
* Expose `input_type` option at root level for `text_embedding` task type in Perform Inference API [#122638](https://github.com/elastic/elasticsearch/pull/122638) (issue: [#117856](https://github.com/elastic/elasticsearch/issues/117856))
* Improve exception for trained model deployment scale up timeout [#128218](https://github.com/elastic/elasticsearch/pull/128218)
* Increment inference stats counter for shard bulk inference calls [#129140](https://github.com/elastic/elasticsearch/pull/129140)
* Integrate `OpenAi` Chat Completion in `SageMaker` [#127767](https://github.com/elastic/elasticsearch/pull/127767)
* Integrate with `DeepSeek` API [#122218](https://github.com/elastic/elasticsearch/pull/122218)
* Limit the number of chunks for semantic text to prevent high memory usage [#123150](https://github.com/elastic/elasticsearch/pull/123150)
* Make Adaptive Allocations Scale to Zero configurable and set default to 24h [#128914](https://github.com/elastic/elasticsearch/pull/128914)
* Mark token pruning for sparse vector as GA [#128854](https://github.com/elastic/elasticsearch/pull/128854)
* Move to the Cohere V2 API for new inference endpoints [#129884](https://github.com/elastic/elasticsearch/pull/129884)
* Semantic Text Chunking Indexing Pressure [#125517](https://github.com/elastic/elasticsearch/pull/125517)
* Track memory used in the hierarchical results normalizer [#2831](https://github.com/elastic/elasticsearch/pull/2831)
* Upgrade AWS v2 SDK to 2.30.38 [#124738](https://github.com/elastic/elasticsearch/pull/124738)
* [Inference API] Propagate product use case http header to EIS [#124025](https://github.com/elastic/elasticsearch/pull/124025)
* [ML] Add HuggingFace Chat Completion support to the Inference Plugin [#127254](https://github.com/elastic/elasticsearch/pull/127254)
* [ML] Add Rerank support to the Inference Plugin [#127966](https://github.com/elastic/elasticsearch/pull/127966)
* [ML] Integrate SageMaker with OpenAI Embeddings [#126856](https://github.com/elastic/elasticsearch/pull/126856)
* `InferenceService` support aliases [#128584](https://github.com/elastic/elasticsearch/pull/128584)
* `SageMaker` Elastic Payload [#129413](https://github.com/elastic/elasticsearch/pull/129413)

Mapping:
* Add `index_options` to `semantic_text` field mappings [#119967](https://github.com/elastic/elasticsearch/pull/119967)
* Add block loader from stored field and source for ip field [#126644](https://github.com/elastic/elasticsearch/pull/126644)
* Do not respect synthetic_source_keep=arrays if type parses arrays [#127796](https://github.com/elastic/elasticsearch/pull/127796) (issue: [#126155](https://github.com/elastic/elasticsearch/issues/126155))
* Enable synthetic recovery source by default when synthetic source is enabled. Using synthetic recovery source significantly improves indexing performance compared to regular recovery source. [#122615](https://github.com/elastic/elasticsearch/pull/122615) (issue: [#116726](https://github.com/elastic/elasticsearch/issues/116726))
* Enable the use of nested field type with index.mode=time_series [#122224](https://github.com/elastic/elasticsearch/pull/122224) (issue: [#120874](https://github.com/elastic/elasticsearch/issues/120874))
* Exclude `semantic_text` subfields from field capabilities API [#127664](https://github.com/elastic/elasticsearch/pull/127664)
* Improved error message when index field type is invalid [#122860](https://github.com/elastic/elasticsearch/pull/122860)
* Introduce `FallbackSyntheticSourceBlockLoader` and apply it to keyword fields [#119546](https://github.com/elastic/elasticsearch/pull/119546)
* Refactor `SourceProvider` creation to consistently use `MappingLookup` [#128213](https://github.com/elastic/elasticsearch/pull/128213)
* Skip indexing points for `seq_no` in tsdb and logsdb [#128139](https://github.com/elastic/elasticsearch/pull/128139)
* Store arrays offsets for boolean fields natively with synthetic source [#125529](https://github.com/elastic/elasticsearch/pull/125529)
* Store arrays offsets for ip fields natively with synthetic source [#122999](https://github.com/elastic/elasticsearch/pull/122999)
* Store arrays offsets for keyword fields natively with synthetic source instead of falling back to ignored source. [#113757](https://github.com/elastic/elasticsearch/pull/113757)
* Store arrays offsets for numeric fields natively with synthetic source [#124594](https://github.com/elastic/elasticsearch/pull/124594)
* Store arrays offsets for unsigned long fields natively with synthetic source [#125709](https://github.com/elastic/elasticsearch/pull/125709)
* Update `sparse_vector` field mapping to include default setting for token pruning [#129089](https://github.com/elastic/elasticsearch/pull/129089)
* Use `FallbackSyntheticSourceBlockLoader` for `shape` and `geo_shape` [#124927](https://github.com/elastic/elasticsearch/pull/124927)
* Use `FallbackSyntheticSourceBlockLoader` for `unsigned_long` and `scaled_float` fields [#122637](https://github.com/elastic/elasticsearch/pull/122637)
* Use `FallbackSyntheticSourceBlockLoader` for boolean and date fields [#124050](https://github.com/elastic/elasticsearch/pull/124050)
* Use `FallbackSyntheticSourceBlockLoader` for number fields [#122280](https://github.com/elastic/elasticsearch/pull/122280)
* Use `FallbackSyntheticSourceBlockLoader` for point and `geo_point` [#125816](https://github.com/elastic/elasticsearch/pull/125816)
* Use `FallbackSyntheticSourceBlockLoader` for text fields [#126237](https://github.com/elastic/elasticsearch/pull/126237)

Network:
* Move HTTP content aggregation from Netty into `RestController` [#129302](https://github.com/elastic/elasticsearch/pull/129302) (issue: [#120746](https://github.com/elastic/elasticsearch/issues/120746))
* Remove first `FlowControlHandler` from HTTP pipeline [#128099](https://github.com/elastic/elasticsearch/pull/128099)
* Replace auto-read with proper flow-control in HTTP pipeline [#127817](https://github.com/elastic/elasticsearch/pull/127817)
* Set `connection: close` header on shutdown [#128025](https://github.com/elastic/elasticsearch/pull/128025) (issue: [#127984](https://github.com/elastic/elasticsearch/issues/127984))

Ranking:
* Adding ES|QL Reranker command in snapshot builds [#123074](https://github.com/elastic/elasticsearch/pull/123074)
* Leverage scorer supplier in `QueryFeatureExtractor` [#125259](https://github.com/elastic/elasticsearch/pull/125259)

Recovery:
* Move unpromotable relocations to its own transport action [#127330](https://github.com/elastic/elasticsearch/pull/127330)

Relevance:
* Add l2_norm normalization support to linear retriever [#128504](https://github.com/elastic/elasticsearch/pull/128504)
* Add pinned retriever [#126401](https://github.com/elastic/elasticsearch/pull/126401)
* Default new `semantic_text` fields to use BBQ when models are compatible [#126629](https://github.com/elastic/elasticsearch/pull/126629)
* Skip semantic_text embedding generation when no content is provided. [#123763](https://github.com/elastic/elasticsearch/pull/123763)
* Support configurable chunking in `semantic_text` fields [#121041](https://github.com/elastic/elasticsearch/pull/121041)

Search:
* Account for the `SearchHit` source in circuit breaker [#121920](https://github.com/elastic/elasticsearch/pull/121920) (issue: [#89656](https://github.com/elastic/elasticsearch/issues/89656))
* Add `bucketedSort` based on int [#128848](https://github.com/elastic/elasticsearch/pull/128848)
* Add initial version (behind snapshot) of `multi_match` function #121525 [#125062](https://github.com/elastic/elasticsearch/pull/125062) (issue: [#121525](https://github.com/elastic/elasticsearch/issues/121525))
* Add min score linear retriever [#129359](https://github.com/elastic/elasticsearch/pull/129359)
* ESQL - Enable telemetry for COMPLETION command [#127731](https://github.com/elastic/elasticsearch/pull/127731)
* Enable sort optimization on int, short and byte fields [#127968](https://github.com/elastic/elasticsearch/pull/127968) (issue: [#127965](https://github.com/elastic/elasticsearch/issues/127965))
* Introduce batched query execution and data-node side reduce [#121885](https://github.com/elastic/elasticsearch/pull/121885)
* Optimize memory usage in `ShardBulkInferenceActionFilter` [#124313](https://github.com/elastic/elasticsearch/pull/124313)
* Optionally allow text similarity reranking to fail [#121784](https://github.com/elastic/elasticsearch/pull/121784)
* Restore model registry validation for the semantic text field [#127285](https://github.com/elastic/elasticsearch/pull/127285)
* Return float[] instead of List<Double> in `valueFetcher` [#126702](https://github.com/elastic/elasticsearch/pull/126702)
* Simplified Linear Retriever [#129200](https://github.com/elastic/elasticsearch/pull/129200)
* Simplified RRF Retriever [#129659](https://github.com/elastic/elasticsearch/pull/129659)
* Upgrade to Lucene 10.2.0 [#126594](https://github.com/elastic/elasticsearch/pull/126594)
* Upgrade to Lucene 10.2.1 [#127343](https://github.com/elastic/elasticsearch/pull/127343)
* Upgrade to Lucene 10.2.2 [#129546](https://github.com/elastic/elasticsearch/pull/129546)
* Wrap remote errors with cluster name to provide more context [#123156](https://github.com/elastic/elasticsearch/pull/123156)

Snapshot/Restore:
* Add GCS telemetry with `ThreadLocal` [#125452](https://github.com/elastic/elasticsearch/pull/125452)
* Add `state` query param to Get snapshots API [#128635](https://github.com/elastic/elasticsearch/pull/128635) (issue: [#97446](https://github.com/elastic/elasticsearch/issues/97446))
* Allow missing shard stats for restarted nodes for `_snapshot/_status` [#128399](https://github.com/elastic/elasticsearch/pull/128399)
* GCS blob store: add `OperationPurpose/Operation` stats counters [#122991](https://github.com/elastic/elasticsearch/pull/122991)
* Improve get-snapshots message for unreadable repository [#128273](https://github.com/elastic/elasticsearch/pull/128273)
* Optimize shared blob cache evictions on shard removal Shared blob cache evictions occur on the cluster applier thread when shards are removed from a node. These can be expensive if a large number of shards are being removed. This change uses the context of the removal to avoid unnecessary evictions that might hold up the applier thread.  [#126581](https://github.com/elastic/elasticsearch/pull/126581)
* Retry when the server can't be resolved (Google Cloud Storage) [#123852](https://github.com/elastic/elasticsearch/pull/123852)
* Upgrade AWS Java SDK to 2.31.78 [#131050](https://github.com/elastic/elasticsearch/pull/131050)
* Upgrade to repository-gcs to use com.google.cloud:google-cloud-storage-bom:2.50.0 [#126087](https://github.com/elastic/elasticsearch/pull/126087)
* [Draft] Support concurrent multipart uploads in Azure [#128449](https://github.com/elastic/elasticsearch/pull/128449)

Stats:
* Run XPack usage actions on local node [#122933](https://github.com/elastic/elasticsearch/pull/122933)

Task Management:
* React more prompty to task cancellation while waiting for the cluster to unblock [#128737](https://github.com/elastic/elasticsearch/pull/128737) (issue: [#117971](https://github.com/elastic/elasticsearch/issues/117971))

Vector Search:
* Add bit vector support to semantic text [#123187](https://github.com/elastic/elasticsearch/pull/123187)
* Add dense vector off-heap stats to Node stats and Index stats APIs [#126704](https://github.com/elastic/elasticsearch/pull/126704)
* Add option to include or exclude vectors from `_source` retrieval [#128735](https://github.com/elastic/elasticsearch/pull/128735)
* Add panama implementations of byte-bit and float-bit script operations [#124722](https://github.com/elastic/elasticsearch/pull/124722) (issue: [#117096](https://github.com/elastic/elasticsearch/issues/117096))
* Adds implementations of dotProduct and cosineSimilarity painless methods to operate on float vectors for byte fields [#122381](https://github.com/elastic/elasticsearch/pull/122381) (issue: [#117274](https://github.com/elastic/elasticsearch/issues/117274))
* Allow zero for `rescore_vector.oversample` to indicate by-passing oversample and rescoring [#125599](https://github.com/elastic/elasticsearch/pull/125599)
* Define a default oversample value for dense vectors with bbq_hnsw/bbq_flat [#127134](https://github.com/elastic/elasticsearch/pull/127134)
* Improve HNSW filtered search speed through new heuristic [#126876](https://github.com/elastic/elasticsearch/pull/126876)
* Make `dense_vector` fields updatable to bbq_flat/bbq_hnsw [#128291](https://github.com/elastic/elasticsearch/pull/128291)
* Mark `rescore_vector` as generally available [#126038](https://github.com/elastic/elasticsearch/pull/126038)
* New `vector_rescore` parameter as a quantized index type option [#124581](https://github.com/elastic/elasticsearch/pull/124581)
* Panama vector accelerated optimized scalar quantization [#127118](https://github.com/elastic/elasticsearch/pull/127118)

Watcher:
* Run `TransportGetWatcherSettingsAction` on local node [#122857](https://github.com/elastic/elasticsearch/pull/122857)


### Fixes [elasticsearch-9.1.0-fixes]

Aggregations:
* Bypass competitive iteration in single filter bucket case [#127267](https://github.com/elastic/elasticsearch/pull/127267) (issue: [#127262](https://github.com/elastic/elasticsearch/issues/127262))
* Temporarily bypass competitive iteration for filters aggregation [#126956](https://github.com/elastic/elasticsearch/pull/126956)

Allocation:
* `DesiredBalanceReconciler` always returns `AllocationStats` [#122458](https://github.com/elastic/elasticsearch/pull/122458)

Analysis:
* Add refresh to synonyms put / delete APIs to wait for synonyms to be accessible and reload analyzers [#126314](https://github.com/elastic/elasticsearch/pull/126314) (issue: [#121441](https://github.com/elastic/elasticsearch/issues/121441))

Cluster Coordination:
* Disable logging in `ClusterFormationFailureHelper` on shutdown [#125244](https://github.com/elastic/elasticsearch/pull/125244) (issue: [#105559](https://github.com/elastic/elasticsearch/issues/105559))

Data streams:
* Move streams status actions to cluster:monitor group [#131015](https://github.com/elastic/elasticsearch/pull/131015)
* [apm-data] Set `event.dataset` if empty for logs [#129074](https://github.com/elastic/elasticsearch/pull/129074)

Distributed:
* Fix incorrect accounting of semantic text indexing memory pressure [#130221](https://github.com/elastic/elasticsearch/pull/130221)
* Modify the mechanism to pause indexing [#128405](https://github.com/elastic/elasticsearch/pull/128405)
* Pass `IndexReshardingMetadata` over the wire [#124841](https://github.com/elastic/elasticsearch/pull/124841)

ES|QL:
* Added Sample operator `NamedWritable` to plugin [#131541](https://github.com/elastic/elasticsearch/pull/131541)
* Disable a bugged commit [#127199](https://github.com/elastic/elasticsearch/pull/127199) (issue: [#127197](https://github.com/elastic/elasticsearch/issues/127197))
* Disallow remote enrich after lu join [#131426](https://github.com/elastic/elasticsearch/pull/131426) (issue: [#129372](https://github.com/elastic/elasticsearch/issues/129372))
* ESQL: Fix `NULL` handling in `IN` clause [#125832](https://github.com/elastic/elasticsearch/pull/125832) (issue: [#119950](https://github.com/elastic/elasticsearch/issues/119950))
* ESQL: Fix `mv_expand` inconsistent column order [#129745](https://github.com/elastic/elasticsearch/pull/129745) (issue: [#129000](https://github.com/elastic/elasticsearch/issues/129000))
* ESQL: Fix inconsistent results in using scaled_float field [#122586](https://github.com/elastic/elasticsearch/pull/122586) (issue: [#122547](https://github.com/elastic/elasticsearch/issues/122547))
* ESQL: Preserve single aggregate when all attributes are pruned [#126397](https://github.com/elastic/elasticsearch/pull/126397) (issue: [#126392](https://github.com/elastic/elasticsearch/issues/126392))
* ESQL: Retain aggregate when grouping [#126598](https://github.com/elastic/elasticsearch/pull/126598) (issue: [#126026](https://github.com/elastic/elasticsearch/issues/126026))
* Fail with 500 not 400 for `ValueExtractor` bugs [#126296](https://github.com/elastic/elasticsearch/pull/126296)
* Fix LIMIT NPE with null value [#130914](https://github.com/elastic/elasticsearch/pull/130914) (issue: [#130908](https://github.com/elastic/elasticsearch/issues/130908))
* Fix `PushQueriesIT.testLike()` fails [#129647](https://github.com/elastic/elasticsearch/pull/129647)
* Fix `PushQueryIT#testEqualityOrTooBig` [#129657](https://github.com/elastic/elasticsearch/pull/129657) (issue: [#129545](https://github.com/elastic/elasticsearch/issues/129545))
* Fix behavior for `_index` LIKE for ESQL [#130849](https://github.com/elastic/elasticsearch/pull/130849) (issue: [#129511](https://github.com/elastic/elasticsearch/issues/129511))
* Fix constant keyword optimization [#129278](https://github.com/elastic/elasticsearch/pull/129278)
* Fix conversion of a Lucene wildcard pattern to a regexp [#128750](https://github.com/elastic/elasticsearch/pull/128750) (issues: [#128677](https://github.com/elastic/elasticsearch/issues/128677), [#128676](https://github.com/elastic/elasticsearch/issues/128676))
* Fix functions emitting warnings with no source [#122821](https://github.com/elastic/elasticsearch/pull/122821) (issue: [#122588](https://github.com/elastic/elasticsearch/issues/122588))
* Fix queries with missing index, `skip_unavailable` and filters [#130344](https://github.com/elastic/elasticsearch/pull/130344)
* Fix transport versions [#127668](https://github.com/elastic/elasticsearch/pull/127668) (issue: [#127667](https://github.com/elastic/elasticsearch/issues/127667))
* Handle unavailable MD5 in ES|QL [#130158](https://github.com/elastic/elasticsearch/pull/130158)
* Improve error message for ( and [ [#124177](https://github.com/elastic/elasticsearch/pull/124177) (issue: [#124145](https://github.com/elastic/elasticsearch/issues/124145))
* Prevent search functions work with a non-STANDARD index [#130638](https://github.com/elastic/elasticsearch/pull/130638) (issues: [#130561](https://github.com/elastic/elasticsearch/issues/130561), [#129778](https://github.com/elastic/elasticsearch/issues/129778))
* Remove duplicated nested commands [#123085](https://github.com/elastic/elasticsearch/pull/123085)
* Resolve groupings in aggregate before resolving references to groupings in the aggregations [#127524](https://github.com/elastic/elasticsearch/pull/127524)
* Retrieve token text only when necessary [#126578](https://github.com/elastic/elasticsearch/pull/126578)
* Support avg on aggregate metric double [#130421](https://github.com/elastic/elasticsearch/pull/130421)
* TO_IP can handle leading zeros [#126532](https://github.com/elastic/elasticsearch/pull/126532) (issue: [#125460](https://github.com/elastic/elasticsearch/issues/125460))
* TO_LOWER processes all values [#124676](https://github.com/elastic/elasticsearch/pull/124676) (issue: [#124002](https://github.com/elastic/elasticsearch/issues/124002))
* Workaround for RLike handling of empty lang pattern [#128895](https://github.com/elastic/elasticsearch/pull/128895) (issue: [#128813](https://github.com/elastic/elasticsearch/issues/128813))

Highlighting:
* Fix semantic highlighting bug on flat quantized fields [#131525](https://github.com/elastic/elasticsearch/pull/131525) (issue: [#131443](https://github.com/elastic/elasticsearch/issues/131443))

ILM+SLM:
* Fix `PolicyStepsRegistry` cache concurrency issue [#126840](https://github.com/elastic/elasticsearch/pull/126840) (issue: [#118406](https://github.com/elastic/elasticsearch/issues/118406))
* Inject an unfollow action before executing a downsample action in ILM [#105773](https://github.com/elastic/elasticsearch/pull/105773) (issue: [#105773](https://github.com/elastic/elasticsearch/issues/105773))
* Prevent ILM from processing shrunken index before its execution state is copied over [#129455](https://github.com/elastic/elasticsearch/pull/129455) (issue: [#109206](https://github.com/elastic/elasticsearch/issues/109206))
* The follower index should wait until the time series end time passes before unfollowing the leader index. [#128361](https://github.com/elastic/elasticsearch/pull/128361) (issue: [#128129](https://github.com/elastic/elasticsearch/issues/128129))

Indices APIs:
* Using a temp `IndexService` for template validation [#129507](https://github.com/elastic/elasticsearch/pull/129507) (issue: [#129473](https://github.com/elastic/elasticsearch/issues/129473))

Infra/Core:
* Reduce Data Loss in System Indices Migration [#121327](https://github.com/elastic/elasticsearch/pull/121327)
* System data streams are not being upgraded in the feature migration API [#126409](https://github.com/elastic/elasticsearch/pull/126409) (issue: [#122949](https://github.com/elastic/elasticsearch/issues/122949))

Infra/Node Lifecycle:
* Better handling of node ids from shutdown metadata (avoid NPE on already removed nodes) [#128298](https://github.com/elastic/elasticsearch/pull/128298) (issue: [#100201](https://github.com/elastic/elasticsearch/issues/100201))

Infra/REST API:
* Fix NPE in APMTracer through `RestController` [#128314](https://github.com/elastic/elasticsearch/pull/128314)
* Improve handling of empty response [#125562](https://github.com/elastic/elasticsearch/pull/125562) (issue: [#57639](https://github.com/elastic/elasticsearch/issues/57639))

Infra/Scripting:
* Add a custom `toString` to `DynamicMap` [#126562](https://github.com/elastic/elasticsearch/pull/126562) (issue: [#70262](https://github.com/elastic/elasticsearch/issues/70262))
* Add leniency to missing array values in mustache [#126550](https://github.com/elastic/elasticsearch/pull/126550) (issue: [#55200](https://github.com/elastic/elasticsearch/issues/55200))
* Fix painless return type cast for list shortcut [#126724](https://github.com/elastic/elasticsearch/pull/126724)

Infra/Settings:
* Add retry for `AccessDeniedException` in `AbstractFileWatchingService` [#128653](https://github.com/elastic/elasticsearch/pull/128653)

Ingest Node:
* Correctly handle non-integers in nested paths in the remove processor [#127006](https://github.com/elastic/elasticsearch/pull/127006)
* Correctly handle nulls in nested paths in the remove processor [#126417](https://github.com/elastic/elasticsearch/pull/126417)
* Correctly handling `download_database_on_pipeline_creation` within a pipeline processor within a default or final pipeline [#131236](https://github.com/elastic/elasticsearch/pull/131236)
* apm-data: Use representative count as event.success_count if available [#119995](https://github.com/elastic/elasticsearch/pull/119995)

Logs:
* Force niofs for fdt tmp file read access when flushing stored fields [#130308](https://github.com/elastic/elasticsearch/pull/130308)

Machine Learning:
* Adding timeout to request for creating inference endpoint [#126805](https://github.com/elastic/elasticsearch/pull/126805)
* Change ModelLoaderUtils.split to return the correct number of chunks and ranges. [#126009](https://github.com/elastic/elasticsearch/pull/126009) (issue: [#121799](https://github.com/elastic/elasticsearch/issues/121799))
* Fix ELAND endpoints not updating dimensions [#126537](https://github.com/elastic/elasticsearch/pull/126537)
* Fix memory usage estimation for ELSER models [#131630](https://github.com/elastic/elasticsearch/pull/131630)
* Prevent get datafeeds stats API returning an error when local tasks are slow to stop [#125477](https://github.com/elastic/elasticsearch/pull/125477) (issue: [#104160](https://github.com/elastic/elasticsearch/issues/104160))
* Provide model size statistics as soon as an anomaly detection job is opened [#124638](https://github.com/elastic/elasticsearch/pull/124638) (issue: [#121168](https://github.com/elastic/elasticsearch/issues/121168))
* Return a Conflict status code if the model deployment is stopped by a user [#125204](https://github.com/elastic/elasticsearch/pull/125204) (issue: [#123745](https://github.com/elastic/elasticsearch/issues/123745))
* Revert endpoint creation validation for ELSER and E5 [#126792](https://github.com/elastic/elasticsearch/pull/126792)
* Updates to allow using Cohere binary embedding response in semantic search queries [#121827](https://github.com/elastic/elasticsearch/pull/121827)
* Use INTERNAL_INGEST for Inference [#127522](https://github.com/elastic/elasticsearch/pull/127522) (issue: [#127519](https://github.com/elastic/elasticsearch/issues/127519))

Mapping:
* Synthetic source: avoid storing multi fields of type text and `match_only_text` by default [#129126](https://github.com/elastic/elasticsearch/pull/129126)

Ranking:
* Restore `TextSimilarityRankBuilder` XContent output [#124564](https://github.com/elastic/elasticsearch/pull/124564)
* Return BAD_REQUEST when a field scorer references a missing field [#127229](https://github.com/elastic/elasticsearch/pull/127229) (issue: [#127162](https://github.com/elastic/elasticsearch/issues/127162))

Relevance:
* Fix: Allow non-score secondary sorts in pinned retriever sub-retrievers [#128323](https://github.com/elastic/elasticsearch/pull/128323)
* Prevent Query Rule Creation with Invalid Numeric Match Criteria [#122823](https://github.com/elastic/elasticsearch/pull/122823)

Search:
* Add Cluster Feature for L2 Norm [#129181](https://github.com/elastic/elasticsearch/pull/129181)
* Check positions on `MultiPhraseQueries` as well as phrase queries [#129326](https://github.com/elastic/elasticsearch/pull/129326) (issue: [#123871](https://github.com/elastic/elasticsearch/issues/123871))
* Filter out empty top docs results before merging [#126385](https://github.com/elastic/elasticsearch/pull/126385) (issue: [#126118](https://github.com/elastic/elasticsearch/issues/126118))
* Fix NPE in `SemanticTextHighlighter` [#129509](https://github.com/elastic/elasticsearch/pull/129509) (issue: [#129501](https://github.com/elastic/elasticsearch/issues/129501))
* Fix bug in point in time response [#131391](https://github.com/elastic/elasticsearch/pull/131391) (issue: [#131026](https://github.com/elastic/elasticsearch/issues/131026))
* Fix handling of auto expand replicas for stateless indices [#122365](https://github.com/elastic/elasticsearch/pull/122365)
* Fix query rewrite logic to preserve `boosts` and `queryName` for `match`, `knn`, and `sparse_vector` queries on semantic_text fields [#129282](https://github.com/elastic/elasticsearch/pull/129282)
* Improve execution of terms queries over wildcard fields [#128986](https://github.com/elastic/elasticsearch/pull/128986) (issue: [#128201](https://github.com/elastic/elasticsearch/issues/128201))
* Remove empty results before merging [#126770](https://github.com/elastic/elasticsearch/pull/126770) (issue: [#126742](https://github.com/elastic/elasticsearch/issues/126742))
* Simplified Linear & RRF Retrievers - Return error on empty fields param [#129962](https://github.com/elastic/elasticsearch/pull/129962)

Snapshot/Restore:
* Do not apply further shard snapshot status updates after shard snapshot is complete [#127250](https://github.com/elastic/elasticsearch/pull/127250)
* Fix computation of last block size in Azure concurrent multipart uploads [#128746](https://github.com/elastic/elasticsearch/pull/128746)
* Limit number of suppressed S3 deletion errors [#123630](https://github.com/elastic/elasticsearch/pull/123630) (issue: [#123354](https://github.com/elastic/elasticsearch/issues/123354))
* Run `newShardSnapshotTask` tasks concurrently [#126452](https://github.com/elastic/elasticsearch/pull/126452)
* Throw better exception if verifying empty repo [#131677](https://github.com/elastic/elasticsearch/pull/131677)

Suggesters:
* Support duplicate suggestions in completion field [#121324](https://github.com/elastic/elasticsearch/pull/121324) (issue: [#82432](https://github.com/elastic/elasticsearch/issues/82432))

TLS:
* Watch SSL files instead of directories [#129738](https://github.com/elastic/elasticsearch/pull/129738)

Transform:
* Check alias during update [#124825](https://github.com/elastic/elasticsearch/pull/124825)

Vector Search:
* Fix and test off-heap stats when using direct IO for accessing the raw vectors [#128615](https://github.com/elastic/elasticsearch/pull/128615)
* Fix filtered knn vector search when query timeouts are enabled [#129440](https://github.com/elastic/elasticsearch/pull/129440)
* Fix top level knn search with scroll [#126035](https://github.com/elastic/elasticsearch/pull/126035)



## 9.0.4 [elasticsearch-9.0.4-release-notes]

### Fixes [elasticsearch-9.0.4-fixes]

Aggregations:
* Aggs: Add cancellation checks to `FilterByFilter` aggregator [#130452](https://github.com/elastic/elasticsearch/pull/130452)

Distributed:
* Drain responses on completion for `TransportNodesAction` [#130303](https://github.com/elastic/elasticsearch/pull/130303)

ES|QL:
* Avoid O(N^2) in VALUES with ordinals grouping [#130576](https://github.com/elastic/elasticsearch/pull/130576)
* Avoid dropping aggregate groupings in local plans [#129370](https://github.com/elastic/elasticsearch/pull/129370) (issues: [#129811](https://github.com/elastic/elasticsearch/issues/129811), [#128054](https://github.com/elastic/elasticsearch/issues/128054))
* Fix `BytesRef2BlockHash` [#130705](https://github.com/elastic/elasticsearch/pull/130705)
* Fix wildcard drop after lookup join [#130448](https://github.com/elastic/elasticsearch/pull/130448) (issue: [#129561](https://github.com/elastic/elasticsearch/issues/129561))

Infra/Core:
* Reverse disordered-version warning message [#129904](https://github.com/elastic/elasticsearch/pull/129904)

Machine Learning:
* Check for model deployment in inference endpoints before stopping [#129325](https://github.com/elastic/elasticsearch/pull/129325) (issue: [#128549](https://github.com/elastic/elasticsearch/issues/128549))
* Fix timeout bug in DBQ deletion of unused and orphan ML data [#130083](https://github.com/elastic/elasticsearch/pull/130083)
* Including `max_tokens` through the Service API for Anthropic [#131113](https://github.com/elastic/elasticsearch/pull/131113)

Mapping:
* Make flattened synthetic source concatenate object keys on scalar/object mismatch [#129600](https://github.com/elastic/elasticsearch/pull/129600) (issue: [#122936](https://github.com/elastic/elasticsearch/issues/122936))

Relevance:
* Fix: `GET _synonyms` returns synonyms with empty rules [#131032](https://github.com/elastic/elasticsearch/pull/131032)

Search:
* Check field data type before casting when applying geo distance sort [#130924](https://github.com/elastic/elasticsearch/pull/130924) (issue: [#129500](https://github.com/elastic/elasticsearch/issues/129500))
* Fix msearch request parsing when index expression is null [#130776](https://github.com/elastic/elasticsearch/pull/130776) (issue: [#129631](https://github.com/elastic/elasticsearch/issues/129631))
* Fix text similarity reranker does not propagate min score correctly [#129223](https://github.com/elastic/elasticsearch/pull/129223)
* Throw a 400 when sorting for all types of range fields [#129725](https://github.com/elastic/elasticsearch/pull/129725)
* Trim to size lists created in source fetchers [#130521](https://github.com/elastic/elasticsearch/pull/130521)

Vector Search:
* Fix knn search error when dimensions are not set [#131081](https://github.com/elastic/elasticsearch/pull/131081) (issue: [#129550](https://github.com/elastic/elasticsearch/issues/129550))



## 9.0.3 [elasticsearch-9.0.3-release-notes]

### Features and enhancements [elasticsearch-9.0.3-features-enhancements]

Authorization:
* Fix unsupported privileges error message during role and API key creation [#129158](https://github.com/elastic/elasticsearch/pull/129158) (issue: [#128132](https://github.com/elastic/elasticsearch/issues/128132))

Engine:
* Threadpool merge executor is aware of available disk space [#127613](https://github.com/elastic/elasticsearch/pull/127613)
* Threadpool merge scheduler [#120869](https://github.com/elastic/elasticsearch/pull/120869)

Ingest Node:
* Update traces duration mappings with appropriate unit type [#129418](https://github.com/elastic/elasticsearch/pull/129418)

Snapshot/Restore:
* Update shardGenerations for all indices on snapshot finalization [#128650](https://github.com/elastic/elasticsearch/pull/128650) (issue: [#108907](https://github.com/elastic/elasticsearch/issues/108907))

Stats:
* Optimize sparse vector stats collection [#128740](https://github.com/elastic/elasticsearch/pull/128740)


### Fixes [elasticsearch-9.0.3-fixes]

Aggregations:
* Aggs: Fix significant terms not finding background docuemnts for nested fields [#128472](https://github.com/elastic/elasticsearch/pull/128472) (issue: [#101163](https://github.com/elastic/elasticsearch/issues/101163))

Authorization:
* Prevent invalid privileges in manage roles privilege [#128532](https://github.com/elastic/elasticsearch/pull/128532) (issue: [#127496](https://github.com/elastic/elasticsearch/issues/127496))

CCS:
* Handle the indices pattern `["*", "-*"]` when grouping indices by cluster name [#128610](https://github.com/elastic/elasticsearch/pull/128610)

ES|QL:
* Fix `FieldAttribute` name usage in `InferNonNullAggConstraint` [#128910](https://github.com/elastic/elasticsearch/pull/128910)
* Fix case insensitive comparisons to "" [#127532](https://github.com/elastic/elasticsearch/pull/127532) (issue: [#127431](https://github.com/elastic/elasticsearch/issues/127431))
* Support DATE_NANOS in LOOKUP JOIN [#127962](https://github.com/elastic/elasticsearch/pull/127962) (issue: [#127249](https://github.com/elastic/elasticsearch/issues/127249))
* Throw ISE instead of IAE for illegal block in page [#128960](https://github.com/elastic/elasticsearch/pull/128960)

IdentityProvider:
* Improve cache invalidation in IdP SP cache [#128890](https://github.com/elastic/elasticsearch/pull/128890)

Indices APIs:
* Avoid unnecessary determinization in index pattern conflict checks [#128362](https://github.com/elastic/elasticsearch/pull/128362)

Infra/Core:
* Update AbstractXContentParser to support parsers that don't provide text characters [#129005](https://github.com/elastic/elasticsearch/pull/129005)

Infra/Plugins:
* Add complete attribute to .fleet-agents docs [#127651](https://github.com/elastic/elasticsearch/pull/127651)

Machine Learning:
* Account for Java direct memory on machine learning nodes to prevent out-of-memory crashes. [#128742](https://github.com/elastic/elasticsearch/pull/128742)
* Ensure that anomaly detection job state update retries if master node is temoporarily unavailable [#129391](https://github.com/elastic/elasticsearch/pull/129391) (issue: [#126148](https://github.com/elastic/elasticsearch/issues/126148))
* Prevent ML data retention logic from failing when deleting documents in read-only indices [#125408](https://github.com/elastic/elasticsearch/pull/125408)

Mapping:
* Check prefixes when constructing synthetic source for flattened fields [#129580](https://github.com/elastic/elasticsearch/pull/129580) (issue: [#129508](https://github.com/elastic/elasticsearch/issues/129508))

Search:
* Fix NPE in semantic highlighter [#128989](https://github.com/elastic/elasticsearch/pull/128989) (issue: [#128975](https://github.com/elastic/elasticsearch/issues/128975))
* Fix inner hits + aggregations concurrency bug [#128036](https://github.com/elastic/elasticsearch/pull/128036) (issue: [#122419](https://github.com/elastic/elasticsearch/issues/122419))
* Fix minmax normalizer handling of single-doc result sets [#128689](https://github.com/elastic/elasticsearch/pull/128689)
* Fix missing highlighting in `match_all` queries for `semantic_text` fields [#128702](https://github.com/elastic/elasticsearch/pull/128702)

Searchable Snapshots:
* Adjust unpromotable shard refresh request validation to allow `RefreshResult.NO_REFRESH` [#129176](https://github.com/elastic/elasticsearch/pull/129176) (issue: [#129036](https://github.com/elastic/elasticsearch/issues/129036))

Security:
* Fix error message when changing the password for a user in the file realm [#127621](https://github.com/elastic/elasticsearch/pull/127621)



## 9.0.2 [elasticsearch-9.0.2-release-notes]

### Features and enhancements [elasticsearch-9.0.2-features-enhancements]

Authentication:
* Http proxy support in JWT realm [#127337](https://github.com/elastic/elasticsearch/pull/127337) (issue: [#114956](https://github.com/elastic/elasticsearch/issues/114956))

ES|QL:
* Limit Replace function memory usage [#127924](https://github.com/elastic/elasticsearch/pull/127924)


### Fixes [elasticsearch-9.0.2-fixes]

Aggregations:
* Fix a bug in `significant_terms` [#127975](https://github.com/elastic/elasticsearch/pull/127975)

Audit:
* Handle streaming request body in audit log [#127798](https://github.com/elastic/elasticsearch/pull/127798)

Codec:
* Use new source loader when lower `docId` is accessed [#128320](https://github.com/elastic/elasticsearch/pull/128320)

Data streams:
* Fix system data streams incorrectly showing up in the list of template validation problems [#128161](https://github.com/elastic/elasticsearch/pull/128161)

Downsampling:
* Downsampling does not consider passthrough fields as dimensions [#127752](https://github.com/elastic/elasticsearch/pull/127752) (issue: [#125156](https://github.com/elastic/elasticsearch/issues/125156))

ES|QL:
* Consider inlinestats when having `field_caps` check for field names [#127564](https://github.com/elastic/elasticsearch/pull/127564) (issue: [#127236](https://github.com/elastic/elasticsearch/issues/127236))
* Don't push down filters on the right hand side of an inlinejoin [#127383](https://github.com/elastic/elasticsearch/pull/127383)
* ESQL: Avoid unintended attribute removal [#127563](https://github.com/elastic/elasticsearch/pull/127563) (issue: [#127468](https://github.com/elastic/elasticsearch/issues/127468))
* ESQL: Fix alias removal in regex extraction with JOIN [#127687](https://github.com/elastic/elasticsearch/pull/127687) (issue: [#127467](https://github.com/elastic/elasticsearch/issues/127467))
* ESQL: Keep `DROP` attributes when resolving field names [#127009](https://github.com/elastic/elasticsearch/pull/127009) (issue: [#126418](https://github.com/elastic/elasticsearch/issues/126418))
* Ensure ordinal builder emit ordinal blocks [#127949](https://github.com/elastic/elasticsearch/pull/127949)
* Fix union types in CCS [#128111](https://github.com/elastic/elasticsearch/pull/128111)
* Fix validation NPE in Enrich and add extra @Nullable annotations [#128260](https://github.com/elastic/elasticsearch/pull/128260) (issues: [#126297](https://github.com/elastic/elasticsearch/issues/126297), [#126253](https://github.com/elastic/elasticsearch/issues/126253))

Geo:
* Added geometry validation for GEO types to exit early on invalid latitudes [#128259](https://github.com/elastic/elasticsearch/pull/128259) (issue: [#128234](https://github.com/elastic/elasticsearch/issues/128234))

Infra/Core:
* Add missing `outbound_network` entitlement to x-pack-core [#126992](https://github.com/elastic/elasticsearch/pull/126992) (issue: [#127003](https://github.com/elastic/elasticsearch/issues/127003))
* Check hidden frames in entitlements [#127877](https://github.com/elastic/elasticsearch/pull/127877)

Infra/Scripting:
* Avoid nested docs in painless execute api [#127991](https://github.com/elastic/elasticsearch/pull/127991) (issue: [#41004](https://github.com/elastic/elasticsearch/issues/41004))

Machine Learning:
* Append all data to Chat Completion buffer [#127658](https://github.com/elastic/elasticsearch/pull/127658)
* Fix services API Google Vertex AI Rerank location field requirement [#127856](https://github.com/elastic/elasticsearch/pull/127856)
* Pass timeout to chat completion [#128338](https://github.com/elastic/elasticsearch/pull/128338)
* Use internal user for internal inference action [#128327](https://github.com/elastic/elasticsearch/pull/128327)

Relevance:
* Fix: Add `NamedWriteable` for `RuleQueryRankDoc` [#128153](https://github.com/elastic/elasticsearch/pull/128153) (issue: [#126071](https://github.com/elastic/elasticsearch/issues/126071))

Security:
* Remove dangling spaces wherever found [#127475](https://github.com/elastic/elasticsearch/pull/127475)

Snapshot/Restore:
* Add missing entitlement to `repository-azure` [#128047](https://github.com/elastic/elasticsearch/pull/128047) (issue: [#128046](https://github.com/elastic/elasticsearch/issues/128046))

TSDB:
* Skip the validation when retrieving the index mode during reindexing a time series data stream [#127824](https://github.com/elastic/elasticsearch/pull/127824)

Vector Search:
* [9.x] Revert "Enable madvise by default for all builds" [#127921](https://github.com/elastic/elasticsearch/pull/127921)



## 9.0.1 [elasticsearch-9.0.1-release-notes]

### Features and enhancements [elasticsearch-9.0.1-features-enhancements]

Infra/Core:
* Validation checks on paths allowed for 'files' entitlements. Restrict the paths we allow access to, forbidding plugins to specify/request entitlements for reading or writing to specific protected directories. [#126852](https://github.com/elastic/elasticsearch/pull/126852)

Ingest Node:
* Updating tika to 2.9.3 [#127353](https://github.com/elastic/elasticsearch/pull/127353)

Search:
* Enable sort optimization on float and `half_float` [#126342](https://github.com/elastic/elasticsearch/pull/126342)

Security:
* Add Issuer to failed SAML Signature validation logs when available [#126310](https://github.com/elastic/elasticsearch/pull/126310) (issue: [#111022](https://github.com/elastic/elasticsearch/issues/111022))


### Fixes [elasticsearch-9.0.1-fixes]

Aggregations:
* Rare terms aggregation false **positive** fix [#126884](https://github.com/elastic/elasticsearch/pull/126884)

Allocation:
* Fix shard size of initializing restored shard [#126783](https://github.com/elastic/elasticsearch/pull/126783) (issue: [#105331](https://github.com/elastic/elasticsearch/issues/105331))

CCS:
* Cancel expired async search task when a remote returns its results [#126583](https://github.com/elastic/elasticsearch/pull/126583)

Data streams:
* [otel-data] Bump plugin version to release _metric_names_hash changes [#126850](https://github.com/elastic/elasticsearch/pull/126850)

ES|QL:
* Fix count optimization with pushable union types [#127225](https://github.com/elastic/elasticsearch/pull/127225) (issue: [#127200](https://github.com/elastic/elasticsearch/issues/127200))
* Fix join masking eval [#126614](https://github.com/elastic/elasticsearch/pull/126614)
* Fix sneaky bug in single value query [#127146](https://github.com/elastic/elasticsearch/pull/127146)
* No, line noise isn't a valid ip [#127527](https://github.com/elastic/elasticsearch/pull/127527)

ILM+SLM:
* Fix equality bug in `WaitForIndexColorStep` [#126605](https://github.com/elastic/elasticsearch/pull/126605)

Infra/CLI:
* Use terminal reader in keystore add command [#126729](https://github.com/elastic/elasticsearch/pull/126729) (issue: [#98115](https://github.com/elastic/elasticsearch/issues/98115))

Infra/Core:
* Fix: consider case sensitiveness differences in Windows/Unix-like filesystems for files entitlements [#126990](https://github.com/elastic/elasticsearch/pull/126990) (issue: [#127047](https://github.com/elastic/elasticsearch/issues/127047))
* Rework uniquify to not use iterators [#126889](https://github.com/elastic/elasticsearch/pull/126889) (issue: [#126883](https://github.com/elastic/elasticsearch/issues/126883))
* Workaround max name limit imposed by Jackson 2.17 [#126806](https://github.com/elastic/elasticsearch/pull/126806)

Machine Learning:
* Adding missing `onFailure` call for Inference API start model request [#126930](https://github.com/elastic/elasticsearch/pull/126930)
* Fix text structure NPE when fields in list have null value [#125922](https://github.com/elastic/elasticsearch/pull/125922)
* Leverage threadpool schedule for inference api to avoid long running thread [#126858](https://github.com/elastic/elasticsearch/pull/126858) (issue: [#126853](https://github.com/elastic/elasticsearch/issues/126853))

Ranking:
* Fix LTR rescorer with model alias [#126273](https://github.com/elastic/elasticsearch/pull/126273)
* LTR score bounding [#125694](https://github.com/elastic/elasticsearch/pull/125694)

Search:
* Fix npe when using source confirmed text query against missing field [#127414](https://github.com/elastic/elasticsearch/pull/127414)

TSDB:
* Improve resiliency of `UpdateTimeSeriesRangeService` [#126637](https://github.com/elastic/elasticsearch/pull/126637)

Task Management:
* Fix race condition in `RestCancellableNodeClient` [#126686](https://github.com/elastic/elasticsearch/pull/126686) (issue: [#88201](https://github.com/elastic/elasticsearch/issues/88201))

Vector Search:
* Fix `vec_caps` to test for OS support too (on x64) [#126911](https://github.com/elastic/elasticsearch/pull/126911) (issue: [#126809](https://github.com/elastic/elasticsearch/issues/126809))
* Fix bbq quantization algorithm but for differently distributed components [#126778](https://github.com/elastic/elasticsearch/pull/126778)



## 9.0.0 [elasticsearch-900-release-notes]

### Highlights [elasticsearch-900-highlights]

::::{dropdown} rank_vectors field type is now available for late-interaction ranking
[`rank_vectors`](../reference/elasticsearch/mapping-reference/rank-vectors.md) is a new field type released as an experimental feature in Elasticsearch 9.0. It is designed to be used with dense vectors and allows for late-interaction second order ranking.

Late-interaction models are powerful rerankers. While their size and overall cost doesn’t lend itself for HNSW indexing, utilizing them as second order reranking can provide excellent boosts in relevance. The new `rank_vectors` mapping allows for rescoring over new and novel multi-vector late-interaction models like ColBERT or ColPali.
::::

::::{dropdown} ES|QL LOOKUP JOIN is now available in technical preview
[LOOKUP JOIN](../reference/query-languages/esql/esql-commands.md) is now available in technical preview. LOOKUP JOIN combines data from your ES|QL queries with matching records from a lookup index, enabling you to:

- Enrich your search results with reference data
- Speed up root-cause analysis and security investigations
- Join data across indices without complex queries
- Reduce operational overhead when correlating events
::::

::::{dropdown} The semantic_text field type is now GA
[`semantic_text`](../reference/elasticsearch/mapping-reference/semantic-text.md) is now an official GA (generally available) feature! This field type allows you to easily set up and perform semantic search with minimal ramp up time.
::::

### Features and enhancements [elasticsearch-900-features-enhancements]

Allocation:
* Add a not-master state for desired balance [#116904](https://github.com/elastic/elasticsearch/pull/116904)
* Only publish desired balance gauges on master [#115383](https://github.com/elastic/elasticsearch/pull/115383)
* Reset relocation/allocation failure counter on node join/shutdown [#119968](https://github.com/elastic/elasticsearch/pull/119968)

Authentication:
* Allow `SSHA-256` for API key credential hash [#120997](https://github.com/elastic/elasticsearch/pull/120997)

Authorization:
* Allow kibana_system user to manage .reindexed-v8-internal.alerts indices [#118959](https://github.com/elastic/elasticsearch/pull/118959)
* Do not fetch reserved roles from native store when Get Role API is called [#121971](https://github.com/elastic/elasticsearch/pull/121971)
* Grant necessary Kibana application privileges to `reporting_user` role [#118058](https://github.com/elastic/elasticsearch/pull/118058)
* Make reserved built-in roles queryable [#117581](https://github.com/elastic/elasticsearch/pull/117581)
* [Security Solution] Add `create_index` to `kibana_system` role for index/DS `.logs-endpoint.action.responses-*` [#115241](https://github.com/elastic/elasticsearch/pull/115241)
* [Security Solution] allows `kibana_system` user to manage .reindexed-v8-* Security Solution indices [#119054](https://github.com/elastic/elasticsearch/pull/119054)

CCS:
* Resolve/cluster allows querying for cluster info only (no index expression required) [#119898](https://github.com/elastic/elasticsearch/pull/119898)

CRUD:
* Metrics for indexing failures due to version conflicts [#119067](https://github.com/elastic/elasticsearch/pull/119067)
* Remove INDEX_REFRESH_BLOCK after index becomes searchable [#120807](https://github.com/elastic/elasticsearch/pull/120807)
* Suppress merge-on-recovery for older indices [#113462](https://github.com/elastic/elasticsearch/pull/113462)

Cluster Coordination:
* Include `clusterApplyListener` in long cluster apply warnings [#120087](https://github.com/elastic/elasticsearch/pull/120087)

Data streams:
* Add action to create index from a source index [#118890](https://github.com/elastic/elasticsearch/pull/118890)
* Add index and reindex request settings to speed up reindex [#119780](https://github.com/elastic/elasticsearch/pull/119780)
* Add rest endpoint for `create_from_source_index` [#119250](https://github.com/elastic/elasticsearch/pull/119250)
* Add sanity check to `ReindexDatastreamIndexAction` [#120231](https://github.com/elastic/elasticsearch/pull/120231)
* Adding a migration reindex cancel API [#118291](https://github.com/elastic/elasticsearch/pull/118291)
* Adding get migration reindex status [#118267](https://github.com/elastic/elasticsearch/pull/118267)
* Consistent mapping for OTel log and event bodies [#120547](https://github.com/elastic/elasticsearch/pull/120547)
* Filter deprecated settings when making dest index [#120163](https://github.com/elastic/elasticsearch/pull/120163)
* Ignore closed indices for reindex [#120244](https://github.com/elastic/elasticsearch/pull/120244)
* Improve how reindex data stream index action handles api blocks [#120084](https://github.com/elastic/elasticsearch/pull/120084)
* Initial work on `ReindexDatastreamIndexAction` [#116996](https://github.com/elastic/elasticsearch/pull/116996)
* Make `requests_per_second` configurable to throttle reindexing [#120207](https://github.com/elastic/elasticsearch/pull/120207)
* Optimized index sorting for OTel logs [#119504](https://github.com/elastic/elasticsearch/pull/119504)
* Reindex data stream indices on different nodes [#125171](https://github.com/elastic/elasticsearch/pull/125171)
* Report Deprecated Indices That Are Flagged To Ignore Migration Reindex As A Warning [#120629](https://github.com/elastic/elasticsearch/pull/120629)
* Retry ILM async action after reindexing data stream [#124149](https://github.com/elastic/elasticsearch/pull/124149)
* Set cause on create index request in create from action [#124363](https://github.com/elastic/elasticsearch/pull/124363)
* Update data stream deprecations warnings to new format and filter searchable snapshots from response [#118562](https://github.com/elastic/elasticsearch/pull/118562)

Distributed:
* Make various alias retrieval APIs wait for cluster to unblock [#117230](https://github.com/elastic/elasticsearch/pull/117230)
* Metrics for incremental bulk splits [#116765](https://github.com/elastic/elasticsearch/pull/116765)
* Use Azure blob batch API to delete blobs in batches [#114566](https://github.com/elastic/elasticsearch/pull/114566)

Downsampling:
* Improve downsample performance by buffering docids and do bulk processing [#124477](https://github.com/elastic/elasticsearch/pull/124477)
* Improve rolling up metrics [#124739](https://github.com/elastic/elasticsearch/pull/124739)

EQL:
* Add support for partial shard results [#116388](https://github.com/elastic/elasticsearch/pull/116388)
* Optional named arguments for function in map [#118619](https://github.com/elastic/elasticsearch/pull/118619)

ES|QL:
* Add ES|QL cross-cluster query telemetry collection [#119474](https://github.com/elastic/elasticsearch/pull/119474)
* Add a `LicenseAware` interface for licensed Nodes [#118931](https://github.com/elastic/elasticsearch/pull/118931) (issue: [#117405](https://github.com/elastic/elasticsearch/issues/117405))
* Add a `PostAnalysisAware,` distribute verification [#119798](https://github.com/elastic/elasticsearch/pull/119798)
* Add a standard deviation aggregating function: STD_DEV [#116531](https://github.com/elastic/elasticsearch/pull/116531)
* Add cluster level reduction [#117731](https://github.com/elastic/elasticsearch/pull/117731)
* Add nulls support to Categorize [#117655](https://github.com/elastic/elasticsearch/pull/117655)
* Allow skip shards with `_tier` and `_index` in ES|QL [#123728](https://github.com/elastic/elasticsearch/pull/123728)
* Async search responses have CCS metadata while searches are running [#117265](https://github.com/elastic/elasticsearch/pull/117265)
* Check for early termination in Driver [#118188](https://github.com/elastic/elasticsearch/pull/118188)
* Do not serialize `EsIndex` in plan [#119580](https://github.com/elastic/elasticsearch/pull/119580)
* ESQL - Add Match function options [#120360](https://github.com/elastic/elasticsearch/pull/120360)
* ESQL - Allow full text functions disjunctions for non-full text functions [#120291](https://github.com/elastic/elasticsearch/pull/120291)
* ESQL - Remove restrictions for disjunctions in full text functions [#118544](https://github.com/elastic/elasticsearch/pull/118544)
* ESQL - enabling scoring with METADATA `_score` [#113120](https://github.com/elastic/elasticsearch/pull/113120)
* ESQL Add esql hash function [#117989](https://github.com/elastic/elasticsearch/pull/117989)
* ESQL Support IN operator for Date nanos [#119772](https://github.com/elastic/elasticsearch/pull/119772) (issue: [#118578](https://github.com/elastic/elasticsearch/issues/118578))
* ESQL: Align `RENAME` behavior with `EVAL` for sequential processing [#122250](https://github.com/elastic/elasticsearch/pull/122250) (issue: [#121739](https://github.com/elastic/elasticsearch/issues/121739))
* ESQL: CATEGORIZE as a `BlockHash` [#114317](https://github.com/elastic/elasticsearch/pull/114317)
* ESQL: Enable async get to support formatting [#111104](https://github.com/elastic/elasticsearch/pull/111104) (issue: [#110926](https://github.com/elastic/elasticsearch/issues/110926))
* ESQL: Enterprise license enforcement for CCS [#118102](https://github.com/elastic/elasticsearch/pull/118102)
* ES|QL - Add scoring for full text functions disjunctions [#121793](https://github.com/elastic/elasticsearch/pull/121793)
* ES|QL: Partial result on demand for async queries [#118122](https://github.com/elastic/elasticsearch/pull/118122)
* Enable KQL function as a tech preview [#119730](https://github.com/elastic/elasticsearch/pull/119730)
* Enable LOOKUP JOIN in non-snapshot builds [#121193](https://github.com/elastic/elasticsearch/pull/121193) (issue: [#121185](https://github.com/elastic/elasticsearch/issues/121185))
* Enable node-level reduction by default [#119621](https://github.com/elastic/elasticsearch/pull/119621)
* Enable physical plan verification [#118114](https://github.com/elastic/elasticsearch/pull/118114)
* Ensure cluster string could be quoted [#120355](https://github.com/elastic/elasticsearch/pull/120355)
* Esql - Support date nanos in date extract function [#120727](https://github.com/elastic/elasticsearch/pull/120727) (issue: [#110000](https://github.com/elastic/elasticsearch/issues/110000))
* Esql - support date nanos in date format function [#120143](https://github.com/elastic/elasticsearch/pull/120143) (issue: [#109994](https://github.com/elastic/elasticsearch/issues/109994))
* Esql Support date nanos on date diff function [#120645](https://github.com/elastic/elasticsearch/pull/120645) (issue: [#109999](https://github.com/elastic/elasticsearch/issues/109999))
* Esql bucket function for date nanos [#118474](https://github.com/elastic/elasticsearch/pull/118474) (issue: [#118031](https://github.com/elastic/elasticsearch/issues/118031))
* Esql compare nanos and millis [#118027](https://github.com/elastic/elasticsearch/pull/118027) (issue: [#116281](https://github.com/elastic/elasticsearch/issues/116281))
* Esql implicit casting for date nanos [#118697](https://github.com/elastic/elasticsearch/pull/118697) (issue: [#118476](https://github.com/elastic/elasticsearch/issues/118476))
* Expand type compatibility for match function and operator [#117555](https://github.com/elastic/elasticsearch/pull/117555)
* Extend `TranslationAware` to all pushable expressions [#120192](https://github.com/elastic/elasticsearch/pull/120192)
* Fix Driver status iterations and `cpuTime` [#123290](https://github.com/elastic/elasticsearch/pull/123290) (issue: [#122967](https://github.com/elastic/elasticsearch/issues/122967))
* Hash functions [#118938](https://github.com/elastic/elasticsearch/pull/118938)
* Implement a `MetricsAware` interface [#121074](https://github.com/elastic/elasticsearch/pull/121074)
* Initial support for unmapped fields [#119886](https://github.com/elastic/elasticsearch/pull/119886)
* LOOKUP JOIN using field-caps for field mapping [#117246](https://github.com/elastic/elasticsearch/pull/117246)
* Lookup join on multiple join fields not yet supported [#118858](https://github.com/elastic/elasticsearch/pull/118858)
* Move scoring in ES|QL out of snapshot [#120354](https://github.com/elastic/elasticsearch/pull/120354)
* Optimize ST_EXTENT_AGG for `geo_shape` and `cartesian_shape` [#119889](https://github.com/elastic/elasticsearch/pull/119889)
* Push down `StartsWith` and `EndsWith` functions to Lucene [#123381](https://github.com/elastic/elasticsearch/pull/123381) (issue: [#123067](https://github.com/elastic/elasticsearch/issues/123067))
* Push down filter passed lookup join [#118410](https://github.com/elastic/elasticsearch/pull/118410)
* Resume Driver on cancelled or early finished [#120020](https://github.com/elastic/elasticsearch/pull/120020)
* Reuse child `outputSet` inside the plan where possible [#124611](https://github.com/elastic/elasticsearch/pull/124611)
* Rewrite TO_UPPER/TO_LOWER comparisons [#118870](https://github.com/elastic/elasticsearch/pull/118870) (issue: [#118304](https://github.com/elastic/elasticsearch/issues/118304))
* ST_EXTENT aggregation [#117451](https://github.com/elastic/elasticsearch/pull/117451) (issue: [#104659](https://github.com/elastic/elasticsearch/issues/104659))
* ST_EXTENT_AGG optimize envelope extraction from doc-values for cartesian_shape [#118802](https://github.com/elastic/elasticsearch/pull/118802)
* Smarter field caps with subscribable listener [#116755](https://github.com/elastic/elasticsearch/pull/116755)
* Support ST_ENVELOPE and related (ST_XMIN, ST_XMAX, ST_YMIN, ST_YMAX) functions [#116964](https://github.com/elastic/elasticsearch/pull/116964) (issue: [#104875](https://github.com/elastic/elasticsearch/issues/104875))
* Support partial sort fields in TopN pushdown [#116043](https://github.com/elastic/elasticsearch/pull/116043) (issue: [#114515](https://github.com/elastic/elasticsearch/issues/114515))
* Support some stats on aggregate_metric_double [#120343](https://github.com/elastic/elasticsearch/pull/120343) (issue: [#110649](https://github.com/elastic/elasticsearch/issues/110649))
* Take named parameters for identifier and pattern out of snapshot [#121850](https://github.com/elastic/elasticsearch/pull/121850)
* Term query for ES|QL [#117359](https://github.com/elastic/elasticsearch/pull/117359)
* Update grammar to rely on `indexPattern` instead of identifier in join target [#120494](https://github.com/elastic/elasticsearch/pull/120494)
* `_score` should not be a reserved attribute in ES|QL [#118435](https://github.com/elastic/elasticsearch/pull/118435) (issue: [#118460](https://github.com/elastic/elasticsearch/issues/118460))

Engine:
* Defer unpromotable shard refreshes until index refresh blocks are cleared [#120642](https://github.com/elastic/elasticsearch/pull/120642)
* POC mark read-only [#119743](https://github.com/elastic/elasticsearch/pull/119743)

Experiences:
* Integrate IBM watsonx to Inference API for re-ranking task [#117176](https://github.com/elastic/elasticsearch/pull/117176)

Extract&Transform:
* [Connector API] Support hard deletes with new URL param in delete endpoint [#120200](https://github.com/elastic/elasticsearch/pull/120200)
* [Connector API] Support soft-deletes of connectors [#118669](https://github.com/elastic/elasticsearch/pull/118669)
* [Connector APIs] Enforce index prefix for managed connectors [#117778](https://github.com/elastic/elasticsearch/pull/117778)

Geo:
* Optimize indexing points with index and doc values set to true [#120271](https://github.com/elastic/elasticsearch/pull/120271)

Health:
* Increase `replica_unassigned_buffer_time` default from 3s to 5s [#112834](https://github.com/elastic/elasticsearch/pull/112834)

Highlighting:
* Add Highlighter for Semantic Text Fields [#118064](https://github.com/elastic/elasticsearch/pull/118064)

ILM+SLM:
* Add a `replicate_for` option to the ILM `searchable_snapshot` action [#119003](https://github.com/elastic/elasticsearch/pull/119003)

Indices APIs:
* Add `remove_index_block` arg to `_create_from` api [#120548](https://github.com/elastic/elasticsearch/pull/120548)
* Remove index blocks by default in `create_from` [#120643](https://github.com/elastic/elasticsearch/pull/120643)
* Run `TransportGetComponentTemplateAction` on local node [#116868](https://github.com/elastic/elasticsearch/pull/116868)
* Run `TransportGetComposableIndexTemplate` on local node [#119830](https://github.com/elastic/elasticsearch/pull/119830)
* Run `TransportGetIndexTemplateAction` on local node [#119837](https://github.com/elastic/elasticsearch/pull/119837)
* introduce new categories for deprecated resources in deprecation API [#120505](https://github.com/elastic/elasticsearch/pull/120505)

Inference:
* Add version prefix to Inference Service API path [#117095](https://github.com/elastic/elasticsearch/pull/117095)
* Remove Elastic Inference Service feature flag and deprecated setting [#120842](https://github.com/elastic/elasticsearch/pull/120842)
* Update sparse text embeddings API route for Inference Service [#118025](https://github.com/elastic/elasticsearch/pull/118025)
* [Elastic Inference Service] Add ElasticInferenceService Unified ChatCompletions Integration [#118871](https://github.com/elastic/elasticsearch/pull/118871)

Infra/CLI:
* Ignore _JAVA_OPTIONS [#124843](https://github.com/elastic/elasticsearch/pull/124843)
* Strengthen encryption for elasticsearch-keystore tool to AES 256 [#119749](https://github.com/elastic/elasticsearch/pull/119749)

Infra/Circuit Breakers:
* Add link to Circuit Breaker "Data too large" exception message [#113561](https://github.com/elastic/elasticsearch/pull/113561)

Infra/Core:
* Add support for specifying reindexing script for system index migration [#119001](https://github.com/elastic/elasticsearch/pull/119001)
* Bump major version for feature migration system indices [#117243](https://github.com/elastic/elasticsearch/pull/117243)
* Change default Docker image to be based on UBI minimal instead of Ubuntu [#116739](https://github.com/elastic/elasticsearch/pull/116739)
* Improve size limiting string message [#122427](https://github.com/elastic/elasticsearch/pull/122427)
* Infrastructure for assuming cluster features in the next major version [#118143](https://github.com/elastic/elasticsearch/pull/118143)
* Permanently switch from Java SecurityManager to Entitlements. The Java SecurityManager has been deprecated since Java 17, and it is now completely disabled in Java 24. In order to retain an similar level of protection, Elasticsearch implemented its own protection mechanism, Entitlements. Starting with this version, Entitlements will permanently replace the Java SecurityManager. [#124865](https://github.com/elastic/elasticsearch/pull/124865)
* Update ASM 9.7 -> 9.7.1 to support JDK 24 [#118094](https://github.com/elastic/elasticsearch/pull/118094)

Infra/Metrics:
* Add `ensureGreen` test method for use with `adminClient` [#113425](https://github.com/elastic/elasticsearch/pull/113425)

Infra/REST API:
* A new query parameter `?include_source_on_error` was added for create / index, update and bulk REST APIs to control
if to include the document source in the error response in case of parsing errors. The default value is `true`. [#120725](https://github.com/elastic/elasticsearch/pull/120725)
* Indicate when errors represent timeouts [#124936](https://github.com/elastic/elasticsearch/pull/124936)

Infra/Scripting:
* Add a `mustache.max_output_size_bytes` setting to limit the length of results from mustache scripts [#114002](https://github.com/elastic/elasticsearch/pull/114002)

Infra/Settings:
* Introduce `IndexSettingDeprecatedInV8AndRemovedInV9` Setting property [#120334](https://github.com/elastic/elasticsearch/pull/120334)
* Run `TransportClusterGetSettingsAction` on local node [#119831](https://github.com/elastic/elasticsearch/pull/119831)

Ingest Node:
* Allow setting the `type` in the reroute processor [#122409](https://github.com/elastic/elasticsearch/pull/122409) (issue: [#121553](https://github.com/elastic/elasticsearch/issues/121553))
* Optimize `IngestCtxMap` construction [#120833](https://github.com/elastic/elasticsearch/pull/120833)
* Optimize `IngestDocMetadata` `isAvailable` [#120753](https://github.com/elastic/elasticsearch/pull/120753)
* Optimize `IngestDocument` `FieldPath` allocation [#120573](https://github.com/elastic/elasticsearch/pull/120573)
* Optimize some per-document hot paths in the geoip processor [#120824](https://github.com/elastic/elasticsearch/pull/120824)
* Returning ignored fields in the simulate ingest API [#117214](https://github.com/elastic/elasticsearch/pull/117214)
* Run `GetPipelineTransportAction` on local node [#120445](https://github.com/elastic/elasticsearch/pull/120445)
* Run `TransportGetEnrichPolicyAction` on local node [#121124](https://github.com/elastic/elasticsearch/pull/121124)
* Run template simulation actions on local node [#120038](https://github.com/elastic/elasticsearch/pull/120038)

License:
* Bump `TrialLicenseVersion` to allow starting new trial on 9.0 [#120198](https://github.com/elastic/elasticsearch/pull/120198)

Logs:
* Add LogsDB option to route on sort fields [#116687](https://github.com/elastic/elasticsearch/pull/116687)
* Add a new index setting to skip recovery source when synthetic source is enabled [#114618](https://github.com/elastic/elasticsearch/pull/114618)
* Configure index sorting through index settings for logsdb [#118968](https://github.com/elastic/elasticsearch/pull/118968) (issue: [#118686](https://github.com/elastic/elasticsearch/issues/118686))
* Optimize loading mappings when determining synthetic source usage and whether host.name can be sorted on. [#120055](https://github.com/elastic/elasticsearch/pull/120055)

Machine Learning:
* Add DeBERTa-V2/V3 tokenizer [#111852](https://github.com/elastic/elasticsearch/pull/111852)
* Add Inference Unified API for chat completions for OpenAI [#117589](https://github.com/elastic/elasticsearch/pull/117589)
* Add Jina AI API to do inference for Embedding and Rerank models [#118652](https://github.com/elastic/elasticsearch/pull/118652)
* Add enterprise license check for Inference API actions [#119893](https://github.com/elastic/elasticsearch/pull/119893)
* Adding chunking settings to `IbmWatsonxService` [#114914](https://github.com/elastic/elasticsearch/pull/114914)
* Adding default endpoint for Elastic Rerank [#117939](https://github.com/elastic/elasticsearch/pull/117939)
* Adding endpoint creation validation for all task types to remaining services [#115020](https://github.com/elastic/elasticsearch/pull/115020)
* Automatically rollover legacy .ml-anomalies indices [#120913](https://github.com/elastic/elasticsearch/pull/120913)
* Automatically rollover legacy ml indices [#120405](https://github.com/elastic/elasticsearch/pull/120405)
* Change the auditor to write via an alias [#120064](https://github.com/elastic/elasticsearch/pull/120064)
* Check for presence of error object when validating streaming responses from integrations in the inference API [#118375](https://github.com/elastic/elasticsearch/pull/118375)
* Check if the anomaly results index has been rolled over [#125404](https://github.com/elastic/elasticsearch/pull/125404)
* ES|QL categorize with multiple groupings [#118173](https://github.com/elastic/elasticsearch/pull/118173)
* Ignore failures from renormalizing buckets in read-only index [#118674](https://github.com/elastic/elasticsearch/pull/118674)
* Inference duration and error metrics [#115876](https://github.com/elastic/elasticsearch/pull/115876)
* Migrate stream to core error parsing [#120722](https://github.com/elastic/elasticsearch/pull/120722)
* Remove all mentions of eis and gateway and deprecate flags that do [#116692](https://github.com/elastic/elasticsearch/pull/116692)
* Remove deprecated sort from reindex operation within dataframe analytics procedure [#117606](https://github.com/elastic/elasticsearch/pull/117606)
* Retry on `ClusterBlockException` on transform destination index [#118194](https://github.com/elastic/elasticsearch/pull/118194)
* Support mTLS for the Elastic Inference Service integration inside the inference API [#119679](https://github.com/elastic/elasticsearch/pull/119679)
* [Inference API] Add node-local rate limiting for the inference API [#120400](https://github.com/elastic/elasticsearch/pull/120400)
* [Inference API] fix spell words: covertToString to convertToString [#119922](https://github.com/elastic/elasticsearch/pull/119922)

Mapping:
* Add Optional Source Filtering to Source Loaders [#113827](https://github.com/elastic/elasticsearch/pull/113827)
* Add option to store `sparse_vector` outside `_source` [#117917](https://github.com/elastic/elasticsearch/pull/117917)
* Release semantic_text as a GA feature [#124669](https://github.com/elastic/elasticsearch/pull/124669)

Network:
* Allow http unsafe buffers by default [#116115](https://github.com/elastic/elasticsearch/pull/116115)
* Http stream activity tracker and exceptions handling [#119564](https://github.com/elastic/elasticsearch/pull/119564)
* Remove HTTP content copies [#117303](https://github.com/elastic/elasticsearch/pull/117303)
* `ConnectTransportException` returns retryable BAD_GATEWAY [#118681](https://github.com/elastic/elasticsearch/pull/118681) (issue: [#118320](https://github.com/elastic/elasticsearch/issues/118320))

Packaging:
* Update bundled JDK to Java 24 [#125159](https://github.com/elastic/elasticsearch/pull/125159)

Ranking:
* Add a generic `rescorer` retriever based on the search request's rescore functionality [#118585](https://github.com/elastic/elasticsearch/pull/118585) (issue: [#118327](https://github.com/elastic/elasticsearch/issues/118327))
* Set default reranker for text similarity reranker to Elastic reranker [#120551](https://github.com/elastic/elasticsearch/pull/120551)

Recovery:
* Allow archive and searchable snapshots indices in N-2 version [#118941](https://github.com/elastic/elasticsearch/pull/118941)
* Trigger merges after recovery [#113102](https://github.com/elastic/elasticsearch/pull/113102)

Reindex:
* Change Reindexing metrics unit from millis to seconds [#115721](https://github.com/elastic/elasticsearch/pull/115721)

Relevance:
* Add Multi-Field Support for Semantic Text Fields [#120128](https://github.com/elastic/elasticsearch/pull/120128)

Search:
* Add match support for `semantic_text` fields [#117839](https://github.com/elastic/elasticsearch/pull/117839)
* Add support for `sparse_vector` queries against `semantic_text` fields [#118617](https://github.com/elastic/elasticsearch/pull/118617)
* Add support for knn vector queries on `semantic_text` fields [#119011](https://github.com/elastic/elasticsearch/pull/119011)
* Added optional parameters to QSTR ES|QL function [#121787](https://github.com/elastic/elasticsearch/pull/121787) (issue: [#120933](https://github.com/elastic/elasticsearch/issues/120933))
* Adding linear retriever to support weighted sums of sub-retrievers [#120222](https://github.com/elastic/elasticsearch/pull/120222)
* Address and remove any references of RestApiVersion version 7 [#117572](https://github.com/elastic/elasticsearch/pull/117572)
* Feat: add a user-configurable timeout parameter to the `_resolve/cluster` API [#120542](https://github.com/elastic/elasticsearch/pull/120542)
* Make semantic text part of the text family [#119792](https://github.com/elastic/elasticsearch/pull/119792)
* Only aggregations require at least one shard request [#115314](https://github.com/elastic/elasticsearch/pull/115314)
* Prevent data nodes from sending stack traces to coordinator when `error_trace=false` [#118266](https://github.com/elastic/elasticsearch/pull/118266)
* Propagate status codes from shard failures appropriately [#118016](https://github.com/elastic/elasticsearch/pull/118016) (issue: [#118482](https://github.com/elastic/elasticsearch/issues/118482))
* Upgrade to Lucene 10 [#114741](https://github.com/elastic/elasticsearch/pull/114741)
* Upgrade to Lucene 10.1.0 [#119308](https://github.com/elastic/elasticsearch/pull/119308)

Security:
* Add refresh `.security` index call between security migrations [#114879](https://github.com/elastic/elasticsearch/pull/114879)

Snapshot/Restore:
* Add IMDSv2 support to `repository-s3` [#117748](https://github.com/elastic/elasticsearch/pull/117748) (issue: [#105135](https://github.com/elastic/elasticsearch/issues/105135))
* Expose operation and request counts separately in repository stats [#117530](https://github.com/elastic/elasticsearch/pull/117530) (issue: [#104443](https://github.com/elastic/elasticsearch/issues/104443))
* Retry `S3BlobContainer#getRegister` on all exceptions [#114813](https://github.com/elastic/elasticsearch/pull/114813)
* Retry internally when CAS upload is throttled [GCS] [#120250](https://github.com/elastic/elasticsearch/pull/120250) (issue: [#116546](https://github.com/elastic/elasticsearch/issues/116546))
* Track shard snapshot progress during node shutdown [#112567](https://github.com/elastic/elasticsearch/pull/112567)
* Upgrade AWS SDK to v1.12.746 [#122431](https://github.com/elastic/elasticsearch/pull/122431)

Suggesters:
* Extensible Completion Postings Formats [#111494](https://github.com/elastic/elasticsearch/pull/111494)

TSDB:
* Increase field limit for OTel metrics to 10 000 [#120591](https://github.com/elastic/elasticsearch/pull/120591)

Transform:
* Add support for `extended_stats` [#120340](https://github.com/elastic/elasticsearch/pull/120340)
* Auto-migrate `max_page_search_size` [#119348](https://github.com/elastic/elasticsearch/pull/119348)
* Create upgrade mode [#117858](https://github.com/elastic/elasticsearch/pull/117858)
* Wait while index is blocked [#119542](https://github.com/elastic/elasticsearch/pull/119542)
* [Deprecation] Add `transform_ids` to outdated index [#120821](https://github.com/elastic/elasticsearch/pull/120821)

Vector Search:
* Add new experimental `rank_vectors` mapping for late-interaction second order ranking [#118804](https://github.com/elastic/elasticsearch/pull/118804)
* Even better(er) binary quantization [#117994](https://github.com/elastic/elasticsearch/pull/117994)
* KNN vector rescoring for quantized vectors [#116663](https://github.com/elastic/elasticsearch/pull/116663)
* Mark bbq indices as GA and add rolling upgrade integration tests [#121105](https://github.com/elastic/elasticsearch/pull/121105)
* Speed up bit compared with floats or bytes script operations [#117199](https://github.com/elastic/elasticsearch/pull/117199)


### Fixes [elasticsearch-900-fixes]

Aggregations:
* Aggs: Let terms run in global ords mode no match [#124782](https://github.com/elastic/elasticsearch/pull/124782)
* Handle with `illegalArgumentExceptions` negative values in HDR percentile aggregations [#116174](https://github.com/elastic/elasticsearch/pull/116174) (issue: [#115777](https://github.com/elastic/elasticsearch/issues/115777))

Analysis:
* Adjust exception thrown when unable to load hunspell dict [#123743](https://github.com/elastic/elasticsearch/pull/123743)
* Analyze API to return 400 for wrong custom analyzer [#121568](https://github.com/elastic/elasticsearch/pull/121568) (issue: [#121443](https://github.com/elastic/elasticsearch/issues/121443))
* Non existing synonyms sets do not fail shard recovery for indices [#125659](https://github.com/elastic/elasticsearch/pull/125659) (issue: [#125603](https://github.com/elastic/elasticsearch/issues/125603))

Authentication:
* Fix NPE for missing Content Type header in OIDC Authenticator [#126191](https://github.com/elastic/elasticsearch/pull/126191)

CAT APIs:
* Fix cat_component_templates documentation [#120487](https://github.com/elastic/elasticsearch/pull/120487)

CRUD:
* Preserve thread context when waiting for segment generation in RTG [#114623](https://github.com/elastic/elasticsearch/pull/114623)
* Preserve thread context when waiting for segment generation in RTG [#117148](https://github.com/elastic/elasticsearch/pull/117148)

Data streams:
* Avoid updating settings version in `MetadataMigrateToDataStreamService` when settings have not changed [#118704](https://github.com/elastic/elasticsearch/pull/118704)
* Block-writes cannot be added after read-only [#119007](https://github.com/elastic/elasticsearch/pull/119007) (issue: [#119002](https://github.com/elastic/elasticsearch/issues/119002))
* Ensure removal of index blocks does not leave key with null value [#122246](https://github.com/elastic/elasticsearch/pull/122246)
* Fixes a invalid warning from being issued when restoring a system data stream from a snapshot. [#125881](https://github.com/elastic/elasticsearch/pull/125881)
* Match dot prefix of migrated DS backing index with the source index [#120042](https://github.com/elastic/elasticsearch/pull/120042)
* Refresh source index before reindexing data stream index [#120752](https://github.com/elastic/elasticsearch/pull/120752) (issue: [#120314](https://github.com/elastic/elasticsearch/issues/120314))
* Updating `TransportRolloverAction.checkBlock` so that non-write-index blocks do not prevent data stream rollover [#122905](https://github.com/elastic/elasticsearch/pull/122905)
* `ReindexDataStreamIndex` bug in assertion caused by reference equality [#121325](https://github.com/elastic/elasticsearch/pull/121325)

Downsampling:
* Copy metrics and `default_metric` properties when downsampling `aggregate_metric_double` [#121727](https://github.com/elastic/elasticsearch/pull/121727) (issues: [#119696](https://github.com/elastic/elasticsearch/issues/119696), [#96076](https://github.com/elastic/elasticsearch/issues/96076))
* Improve downsample performance by avoiding to read unnecessary dimension values when downsampling. [#124451](https://github.com/elastic/elasticsearch/pull/124451)

ES|QL:
* Add support to VALUES aggregation for spatial types [#122886](https://github.com/elastic/elasticsearch/pull/122886) (issue: [#122413](https://github.com/elastic/elasticsearch/issues/122413))
* Allow the data type of `null` in filters [#118324](https://github.com/elastic/elasticsearch/pull/118324) (issue: [#116351](https://github.com/elastic/elasticsearch/issues/116351))
* Avoid over collecting in Limit or Lucene Operator [#123296](https://github.com/elastic/elasticsearch/pull/123296)
* Change the order of the optimization rules [#124335](https://github.com/elastic/elasticsearch/pull/124335)
* Correct line and column numbers of missing named parameters [#120852](https://github.com/elastic/elasticsearch/pull/120852)
* Drop null columns in text formats [#117643](https://github.com/elastic/elasticsearch/pull/117643) (issue: [#116848](https://github.com/elastic/elasticsearch/issues/116848))
* ESQL - date nanos range bug? [#125345](https://github.com/elastic/elasticsearch/pull/125345) (issue: [#125439](https://github.com/elastic/elasticsearch/issues/125439))
* ESQL: Fail in `AggregateFunction` when `LogicPlan` is not an `Aggregate` [#124446](https://github.com/elastic/elasticsearch/pull/124446) (issue: [#124311](https://github.com/elastic/elasticsearch/issues/124311))
* ESQL: Remove estimated row size assertion [#122762](https://github.com/elastic/elasticsearch/pull/122762) (issue: [#121535](https://github.com/elastic/elasticsearch/issues/121535))
* ES|QL: Fix scoring for full text functions [#124540](https://github.com/elastic/elasticsearch/pull/124540)
* Esql - Fix lucene push down behavior when a range contains nanos and millis [#125595](https://github.com/elastic/elasticsearch/pull/125595)
* Fix ROUND() with unsigned longs throwing in some edge cases [#119536](https://github.com/elastic/elasticsearch/pull/119536)
* Fix TDigestState.read CB leaks [#114303](https://github.com/elastic/elasticsearch/pull/114303) (issue: [#114194](https://github.com/elastic/elasticsearch/issues/114194))
* Fix TopN row size estimate [#119476](https://github.com/elastic/elasticsearch/pull/119476) (issue: [#106956](https://github.com/elastic/elasticsearch/issues/106956))
* Fix `AbstractShapeGeometryFieldMapperTests` [#119265](https://github.com/elastic/elasticsearch/pull/119265) (issue: [#119201](https://github.com/elastic/elasticsearch/issues/119201))
* Fix `ReplaceMissingFieldsWithNull` [#125764](https://github.com/elastic/elasticsearch/pull/125764) (issues: [#126036](https://github.com/elastic/elasticsearch/issues/126036), [#121754](https://github.com/elastic/elasticsearch/issues/121754), [#126030](https://github.com/elastic/elasticsearch/issues/126030))
* Fix a bug in TOP [#121552](https://github.com/elastic/elasticsearch/pull/121552)
* Fix async stop sometimes not properly collecting result [#121843](https://github.com/elastic/elasticsearch/pull/121843) (issue: [#121249](https://github.com/elastic/elasticsearch/issues/121249))
* Fix attribute set equals [#118823](https://github.com/elastic/elasticsearch/pull/118823)
* Fix double lookup failure on ESQL [#115616](https://github.com/elastic/elasticsearch/pull/115616) (issue: [#111398](https://github.com/elastic/elasticsearch/issues/111398))
* Fix function registry concurrency issues on constructor [#123492](https://github.com/elastic/elasticsearch/pull/123492) (issue: [#123430](https://github.com/elastic/elasticsearch/issues/123430))
* Fix queries with document level security on lookup indexes [#120617](https://github.com/elastic/elasticsearch/pull/120617) (issue: [#120509](https://github.com/elastic/elasticsearch/issues/120509))
* Fix writing for LOOKUP status [#119296](https://github.com/elastic/elasticsearch/pull/119296) (issue: [#119086](https://github.com/elastic/elasticsearch/issues/119086))
* Implicit numeric casting for CASE/GREATEST/LEAST [#122601](https://github.com/elastic/elasticsearch/pull/122601) (issue: [#121890](https://github.com/elastic/elasticsearch/issues/121890))
* Lazy collection copying during node transform [#124424](https://github.com/elastic/elasticsearch/pull/124424)
* Limit memory usage of `fold` [#118602](https://github.com/elastic/elasticsearch/pull/118602)
* Limit size of query [#117898](https://github.com/elastic/elasticsearch/pull/117898)
* Make `numberOfChannels` consistent with layout map by removing duplicated `ChannelSet` [#125636](https://github.com/elastic/elasticsearch/pull/125636)
* Reduce iteration complexity for plan traversal [#123427](https://github.com/elastic/elasticsearch/pull/123427)
* Remove redundant sorts from execution plan [#121156](https://github.com/elastic/elasticsearch/pull/121156)
* Revert unwanted ES|QL lexer changes from PR #120354 [#120538](https://github.com/elastic/elasticsearch/pull/120538)
* Revive inlinestats [#122257](https://github.com/elastic/elasticsearch/pull/122257)
* Revive some more of inlinestats functionality [#123589](https://github.com/elastic/elasticsearch/pull/123589)
* Use a must boolean statement when pushing down to Lucene when scoring is also needed [#124001](https://github.com/elastic/elasticsearch/pull/124001) (issue: [#123967](https://github.com/elastic/elasticsearch/issues/123967))

Engine:
* Hold store reference in `InternalEngine#performActionWithDirectoryReader(...)` [#123010](https://github.com/elastic/elasticsearch/pull/123010) (issue: [#122974](https://github.com/elastic/elasticsearch/issues/122974))

Health:
* Do not recommend increasing `max_shards_per_node` [#120458](https://github.com/elastic/elasticsearch/pull/120458)

Highlighting:
* Restore V8 REST compatibility around highlight `force_source` parameter [#124873](https://github.com/elastic/elasticsearch/pull/124873)

Indices APIs:
* Add `?master_timeout` to `POST /_ilm/migrate_to_data_tiers` [#120883](https://github.com/elastic/elasticsearch/pull/120883)
* Fix NPE in rolling over unknown target and return 404 [#125352](https://github.com/elastic/elasticsearch/pull/125352)
* Fix broken yaml test `30_create_from` [#120662](https://github.com/elastic/elasticsearch/pull/120662)
* Include hidden indices in `DeprecationInfoAction` [#118035](https://github.com/elastic/elasticsearch/pull/118035) (issue: [#118020](https://github.com/elastic/elasticsearch/issues/118020))
* Preventing `ConcurrentModificationException` when updating settings for more than one index [#126077](https://github.com/elastic/elasticsearch/pull/126077)
* Updates the deprecation info API to not warn about system indices and data streams [#122951](https://github.com/elastic/elasticsearch/pull/122951)

Inference:
* [Inference API] Put back legacy EIS URL setting [#121207](https://github.com/elastic/elasticsearch/pull/121207)

Infra/Core:
* Epoch Millis Rounding Down and Not Up 2 [#118353](https://github.com/elastic/elasticsearch/pull/118353)
* Fix system data streams to be restorable from a snapshot [#124651](https://github.com/elastic/elasticsearch/pull/124651) (issue: [#89261](https://github.com/elastic/elasticsearch/issues/89261))
* Have create index return a bad request on poor formatting [#123761](https://github.com/elastic/elasticsearch/pull/123761)
* Include data streams when converting an existing resource to a system resource [#121392](https://github.com/elastic/elasticsearch/pull/121392)
* System Index Migration Failure Results in a Non-Recoverable State [#122326](https://github.com/elastic/elasticsearch/pull/122326)
* System data streams are not being upgraded in the feature migration API [#124884](https://github.com/elastic/elasticsearch/pull/124884) (issue: [#122949](https://github.com/elastic/elasticsearch/issues/122949))
* Wrap jackson exception on malformed json string [#114445](https://github.com/elastic/elasticsearch/pull/114445) (issue: [#114142](https://github.com/elastic/elasticsearch/issues/114142))

Infra/Logging:
* Move `SlowLogFieldProvider` instantiation to node construction [#117949](https://github.com/elastic/elasticsearch/pull/117949)

Infra/Metrics:
* Make `randomInstantBetween` always return value in range [minInstant, `maxInstant]` [#114177](https://github.com/elastic/elasticsearch/pull/114177)

Infra/Plugins:
* Remove unnecessary entitlement [#120959](https://github.com/elastic/elasticsearch/pull/120959)
* Restrict agent entitlements to the system classloader unnamed module [#120546](https://github.com/elastic/elasticsearch/pull/120546)

Infra/REST API:
* Fixed a `NullPointerException` in `_capabilities` API when the `path` parameter is null. [#113413](https://github.com/elastic/elasticsearch/pull/113413) (issue: [#113413](https://github.com/elastic/elasticsearch/issues/113413))

Infra/Scripting:
* Register mustache size limit setting [#119291](https://github.com/elastic/elasticsearch/pull/119291)

Infra/Settings:
* Don't allow secure settings in YML config (109115) [#115779](https://github.com/elastic/elasticsearch/pull/115779) (issue: [#109115](https://github.com/elastic/elasticsearch/issues/109115))

Ingest Node:
* Add warning headers for ingest pipelines containing special characters [#114837](https://github.com/elastic/elasticsearch/pull/114837) (issue: [#104411](https://github.com/elastic/elasticsearch/issues/104411))
* Fix geoip databases index access after system feature migration [#121196](https://github.com/elastic/elasticsearch/pull/121196)
* Fix geoip databases index access after system feature migration (again) [#122938](https://github.com/elastic/elasticsearch/pull/122938)
* Fix geoip databases index access after system feature migration (take 3) [#124604](https://github.com/elastic/elasticsearch/pull/124604)

Logs:
* Always check if index mode is logsdb [#116922](https://github.com/elastic/elasticsearch/pull/116922)

Machine Learning:
* Add `ElasticInferenceServiceCompletionServiceSettings` [#123155](https://github.com/elastic/elasticsearch/pull/123155)
* Add enterprise license check to inference action for semantic text fields [#122293](https://github.com/elastic/elasticsearch/pull/122293)
* Avoid potentially throwing calls to Task#getDescription in model download [#124527](https://github.com/elastic/elasticsearch/pull/124527)
* Change format for Unified Chat [#121396](https://github.com/elastic/elasticsearch/pull/121396)
* Fix `AlibabaCloudSearchCompletionAction` not accepting `ChatCompletionInputs` [#125023](https://github.com/elastic/elasticsearch/pull/125023)
* Fix get all inference endponts not returning multiple endpoints sharing model deployment [#121821](https://github.com/elastic/elasticsearch/pull/121821)
* Fix serialising the inference update request [#122278](https://github.com/elastic/elasticsearch/pull/122278)
* Fixing bedrock event executor terminated cache issue [#118177](https://github.com/elastic/elasticsearch/pull/118177) (issue: [#117916](https://github.com/elastic/elasticsearch/issues/117916))
* Fixing bug setting index when parsing Google Vertex AI results [#117287](https://github.com/elastic/elasticsearch/pull/117287)
* Retry on streaming errors [#123076](https://github.com/elastic/elasticsearch/pull/123076)
* Set Connect Timeout to 5s [#123272](https://github.com/elastic/elasticsearch/pull/123272)
* Set default similarity for Cohere model to cosine [#125370](https://github.com/elastic/elasticsearch/pull/125370) (issue: [#122878](https://github.com/elastic/elasticsearch/issues/122878))
* Updating Inference Update API documentation to have the correct PUT method [#121048](https://github.com/elastic/elasticsearch/pull/121048)
* Wait for up to 2 seconds for yellow status before starting search [#115938](https://github.com/elastic/elasticsearch/pull/115938) (issues: [#107777](https://github.com/elastic/elasticsearch/issues/107777), [#105955](https://github.com/elastic/elasticsearch/issues/105955), [#107815](https://github.com/elastic/elasticsearch/issues/107815), [#112191](https://github.com/elastic/elasticsearch/issues/112191))
* [Inference API] Fix output stream ordering in `InferenceActionProxy` [#124225](https://github.com/elastic/elasticsearch/pull/124225)
* [Inference API] Fix unique ID message for inference ID matches trained model ID [#119543](https://github.com/elastic/elasticsearch/pull/119543) (issue: [#111312](https://github.com/elastic/elasticsearch/issues/111312))

Mapping:
* Avoid serializing empty `_source` fields in mappings [#122606](https://github.com/elastic/elasticsearch/pull/122606)
* Enable New Semantic Text Format Only On Newly Created Indices [#121556](https://github.com/elastic/elasticsearch/pull/121556)
* Fix Semantic Text 8.x Upgrade Bug [#125446](https://github.com/elastic/elasticsearch/pull/125446)
* Fix propagation of dynamic mapping parameter when applying `copy_to` [#121109](https://github.com/elastic/elasticsearch/pull/121109) (issue: [#113049](https://github.com/elastic/elasticsearch/issues/113049))
* Fix realtime get of nested fields with synthetic source [#119575](https://github.com/elastic/elasticsearch/pull/119575) (issue: [#119553](https://github.com/elastic/elasticsearch/issues/119553))
* Merge field mappers when updating mappings with [subobjects:false] [#120370](https://github.com/elastic/elasticsearch/pull/120370) (issue: [#120216](https://github.com/elastic/elasticsearch/issues/120216))
* Merge template mappings properly during validation [#124784](https://github.com/elastic/elasticsearch/pull/124784) (issue: [#123372](https://github.com/elastic/elasticsearch/issues/123372))
* Tweak `copy_to` handling in synthetic `_source` to account for nested objects [#120974](https://github.com/elastic/elasticsearch/pull/120974) (issue: [#120831](https://github.com/elastic/elasticsearch/issues/120831))

Network:
* Remove ChunkedToXContentBuilder [#119310](https://github.com/elastic/elasticsearch/pull/119310) (issue: [#118647](https://github.com/elastic/elasticsearch/issues/118647))

Ranking:
* Fix LTR query feature with phrases (and two-phase) queries [#125103](https://github.com/elastic/elasticsearch/pull/125103)

Search:
* Catch and handle disconnect exceptions in search [#115836](https://github.com/elastic/elasticsearch/pull/115836)
* Fix leak in `DfsQueryPhase` and introduce search disconnect stress test [#116060](https://github.com/elastic/elasticsearch/pull/116060) (issue: [#115056](https://github.com/elastic/elasticsearch/issues/115056))
* Fix/QueryBuilderBWCIT_muted_test [#117831](https://github.com/elastic/elasticsearch/pull/117831)
* Handle long overflow in dates [#124048](https://github.com/elastic/elasticsearch/pull/124048) (issue: [#112483](https://github.com/elastic/elasticsearch/issues/112483))
* Handle search timeout in `SuggestPhase` [#122357](https://github.com/elastic/elasticsearch/pull/122357) (issue: [#122186](https://github.com/elastic/elasticsearch/issues/122186))
* In this pr, a 400 error is returned when _source / _seq_no / _feature / _nested_path / _field_names is requested, rather a 5xx [#117229](https://github.com/elastic/elasticsearch/pull/117229)
* Inconsistency in the _analyzer api when the index is not included [#115930](https://github.com/elastic/elasticsearch/pull/115930)
* Let MLTQuery throw IAE when no analyzer is set [#124662](https://github.com/elastic/elasticsearch/pull/124662) (issue: [#124562](https://github.com/elastic/elasticsearch/issues/124562))
* Load `FieldInfos` from store if not yet initialised through a refresh on `IndexShard` [#125650](https://github.com/elastic/elasticsearch/pull/125650) (issue: [#125483](https://github.com/elastic/elasticsearch/issues/125483))
* Log stack traces on data nodes before they are cleared for transport [#125732](https://github.com/elastic/elasticsearch/pull/125732)
* Minor-Fixes Support 7x segments as archive in 8x / 9x [#125666](https://github.com/elastic/elasticsearch/pull/125666)
* Re-enable parallel collection for field sorted top hits [#125916](https://github.com/elastic/elasticsearch/pull/125916)
* Remove duplicate code in ESIntegTestCase [#120799](https://github.com/elastic/elasticsearch/pull/120799)
* SearchStatesIt failures reported by CI [#117618](https://github.com/elastic/elasticsearch/pull/117618) (issues: [#116617](https://github.com/elastic/elasticsearch/issues/116617), [#116618](https://github.com/elastic/elasticsearch/issues/116618))
* Skip fetching _inference_fields field in legacy semantic_text format [#121720](https://github.com/elastic/elasticsearch/pull/121720)
* Support indices created in ESv6 and updated in ESV7 using different LuceneCodecs as archive in current version. [#119503](https://github.com/elastic/elasticsearch/pull/119503) (issue: [#117042](https://github.com/elastic/elasticsearch/issues/117042))
* Test/107515 restore template with match only text mapper it fail [#120392](https://github.com/elastic/elasticsearch/pull/120392) (issue: [#107515](https://github.com/elastic/elasticsearch/issues/107515))
* Updated Date Range to Follow Documentation When Assuming Missing Values [#112258](https://github.com/elastic/elasticsearch/pull/112258) (issue: [#111484](https://github.com/elastic/elasticsearch/issues/111484))
* `CrossClusterIT` `testCancel` failure [#117750](https://github.com/elastic/elasticsearch/pull/117750) (issue: [#108061](https://github.com/elastic/elasticsearch/issues/108061))
* `SearchServiceTests.testParseSourceValidation` failure [#117963](https://github.com/elastic/elasticsearch/pull/117963)

Snapshot/Restore:
* Add undeclared Azure settings, modify test to exercise them [#118634](https://github.com/elastic/elasticsearch/pull/118634)
* Fork post-snapshot-delete cleanup off master thread [#122731](https://github.com/elastic/elasticsearch/pull/122731)
* Retry throttled snapshot deletions [#113237](https://github.com/elastic/elasticsearch/pull/113237)
* This PR fixes a bug whereby partial snapshots of system datastreams could be used to restore system features. [#124931](https://github.com/elastic/elasticsearch/pull/124931)
* Use the system index descriptor in the snapshot blob cache cleanup task [#120937](https://github.com/elastic/elasticsearch/pull/120937) (issue: [#120518](https://github.com/elastic/elasticsearch/issues/120518))

Store:
* Do not capture `ClusterChangedEvent` in `IndicesStore` call to #onClusterStateShardsClosed [#120193](https://github.com/elastic/elasticsearch/pull/120193)

Suggesters:
* Return an empty suggestion when suggest phase times out [#122575](https://github.com/elastic/elasticsearch/pull/122575) (issue: [#122548](https://github.com/elastic/elasticsearch/issues/122548))

Transform:
* If the Transform is configured to write to an alias as its destination index, when the delete_dest_index parameter is set to true, then the Delete API will now delete the write index backing the alias [#122074](https://github.com/elastic/elasticsearch/pull/122074) (issue: [#121913](https://github.com/elastic/elasticsearch/issues/121913))

Vector Search:
* Apply default k for knn query eagerly [#118774](https://github.com/elastic/elasticsearch/pull/118774)
* Fix `bbq_hnsw` merge file cleanup on random IO exceptions [#119691](https://github.com/elastic/elasticsearch/pull/119691) (issue: [#119392](https://github.com/elastic/elasticsearch/issues/119392))
* Knn vector rescoring to sort score docs [#122653](https://github.com/elastic/elasticsearch/pull/122653) (issue: [#119711](https://github.com/elastic/elasticsearch/issues/119711))
* Return appropriate error on null dims update instead of npe [#125716](https://github.com/elastic/elasticsearch/pull/125716)

Watcher:
* Watcher history index has too many indexed fields - [#117701](https://github.com/elastic/elasticsearch/pull/117701) (issue: [#71479](https://github.com/elastic/elasticsearch/issues/71479))


