---
navigation_title: "Deprecations"
---

# {{es}} deprecations [elasticsearch-deprecations]

Over time, certain Elastic functionality becomes outdated and is replaced or removed. To help with the transition, Elastic deprecates functionality for a period before removal, giving you time to update your applications.

Review the deprecated functionality for Elasticsearch. While deprecations have no immediate impact, we strongly encourage you update your implementation after you upgrade. To learn how to upgrade, check out [Upgrade](docs-content://deploy-manage/upgrade.md).

To give you insight into what deprecated features you’re using, {{es}}:

* Returns a `Warn` HTTP header whenever you submit a request that uses deprecated functionality.
* [Logs deprecation warnings](docs-content://deploy-manage/monitor/logging-configuration/update-elasticsearch-logging-levels.md#deprecation-logging) when deprecated functionality is used.
* [Provides a deprecation info API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-migration-deprecations) that scans a cluster’s configuration and mappings for deprecated functionality.

% ## Next version [elasticsearch-nextversion-deprecations]

## 9.5.9 [elasticsearch-9.5.9-deprecations]
```{applies_to}
stack: ga 9.5.9
```

There are no deprecations associated with this release.

## 9.5.8 [elasticsearch-9.5.8-deprecations]

There are no deprecations associated with this release.

## 9.6.0 [elasticsearch-9.6.0-deprecations]

CCS:
* Mark cross-cluster chaining as deprecated [#155995](https://github.com/elastic/elasticsearch/pull/155995)

Distributed:
* Deprecate the `index.number_of_routing_shards` setting. It no longer affects document routing for indices created in Elasticsearch 9.4.0 and later. [#156321](https://github.com/elastic/elasticsearch/pull/156321)

Snapshot/Restore:
* Deprecate `disable_chunked_encoding` S3 setting [#158189](https://github.com/elastic/elasticsearch/pull/158189)
* Report deprecated S3 client configuration in the Upgrade Assistant [#159186](https://github.com/elastic/elasticsearch/pull/159186)



## 9.4.10 [elasticsearch-9.4.10-deprecations]

There are no deprecations associated with this release.

## 9.5.7 [elasticsearch-9.5.7-deprecations]

There are no deprecations associated with this release.

## 9.5.6 [elasticsearch-9.5.6-deprecations]

Packaging:
* Deprecate running with Java 21-24 [#163427](https://github.com/elastic/elasticsearch/pull/163427)



## 9.4.9 [elasticsearch-9.4.9-deprecations]

There are no deprecations associated with this release.

## 9.5.5 [elasticsearch-9.5.5-deprecations]

There are no deprecations associated with this release.

## 9.4.8 [elasticsearch-9.4.8-deprecations]

There are no deprecations associated with this release.

## 9.4.7 [elasticsearch-9.4.7-deprecations]

There are no deprecations associated with this release.

## 9.5.4 [elasticsearch-9.5.4-deprecations]

There are no deprecations associated with this release.

## 9.5.3 [elasticsearch-9.5.3-deprecations]

Monitoring:
* Deprecate the legacy monitoring REST APIs [#152269](https://github.com/elastic/elasticsearch/pull/152269)



## 9.4.6 [elasticsearch-9.4.6-deprecations]

There are no deprecations associated with this release.

## 9.5.2 [elasticsearch-9.5.2-deprecations]

There are no deprecations associated with this release.

## 9.4.5 [elasticsearch-9.4.5-deprecations]

There are no deprecations associated with this release.

## 9.5.1 [elasticsearch-9.5.1-deprecations]

There are no deprecations associated with this release.

## 9.5.0 [elasticsearch-9.5.0-deprecations]

Infra/Logging:
* Implicit configuration of child loggers on logger setting updates is deprecated, this behavior will be removed in 10.0. [#151637](https://github.com/elastic/elasticsearch/pull/151637)

Monitoring:
* Using the Elasticsearch Monitoring plugin to collect and ship monitoring data is deprecated and will be removed in 10.0. [#151617](https://github.com/elastic/elasticsearch/pull/151617)



## 9.4.4 [elasticsearch-9.4.4-deprecations]

There are no deprecations associated with this release.

## 9.3.8 [elasticsearch-9.3.8-deprecations]

There are no deprecations associated with this release.

## 9.3.7 [elasticsearch-9.3.7-deprecations]

There are no deprecations associated with this release.

## 9.4.3 [elasticsearch-9.4.3-deprecations]

There are no deprecations associated with this release.

## 9.3.6 [elasticsearch-9.3.6-deprecations]

There are no deprecations associated with this release.

## 9.4.2 [elasticsearch-9.4.2-deprecations]

ES|QL:
* Add deprecation message for ES|QL query log [#149013](https://github.com/elastic/elasticsearch/pull/149013)



## 9.3.5 [elasticsearch-9.3.5-deprecations]

There are no deprecations associated with this release.

## 9.4.1 [elasticsearch-9.4.1-deprecations]

There are no deprecations associated with this release.

## 9.4.0 [elasticsearch-9.4.0-deprecations]

Data streams:
* Deprecate the 'logs' stream type [#142148](https://github.com/elastic/elasticsearch/pull/142148)

Mapping:
* Deprecate the `default_metric` parameter in the `aggregate_metric_double` mapping configuration. [#141877](https://github.com/elastic/elasticsearch/pull/141877) (issue: [#128356](https://github.com/elastic/elasticsearch/issues/128356))



## 9.3.4 [elasticsearch-9.3.4-deprecations]

There are no deprecations associated with this release.

## 9.2.8 [elasticsearch-9.2.8-deprecations]

There are no deprecations associated with this release.

## 9.3.3 [elasticsearch-9.3.3-deprecations]

There are no deprecations associated with this release.

## 9.2.7 [elasticsearch-9.2.7-deprecations]

There are no deprecations associated with this release.

## 9.3.2 [elasticsearch-9.3.2-deprecations]

There are no deprecations associated with this release.

## 9.2.6 [elasticsearch-9.2.6-deprecations]

There are no deprecations associated with this release.

## 9.3.1 [elasticsearch-9.3.1-deprecations]

There are no deprecations associated with this release.

## 9.3.0 [elasticsearch-9.3.0-deprecations]

ILM:
* Add deprecation notice for `max_size` rollover condition [#135765](https://github.com/elastic/elasticsearch/pull/135765) (issue: [#130737](https://github.com/elastic/elasticsearch/issues/130737))

Infra/Logging:
* Add deprecation lenient booleans usage for analysis boolean setting (3rd party plugins) and boolean system properties. [#137885](https://github.com/elastic/elasticsearch/pull/137885) (issue: [#128993](https://github.com/elastic/elasticsearch/issues/128993))



## 9.2.5 [elasticsearch-9.2.5-deprecations]

There are no deprecations associated with this release.

## 9.1.10 [elasticsearch-9.1.10-deprecations]

There are no deprecations associated with this release.

## 9.2.4 [elasticsearch-9.2.4-deprecations]

There are no deprecations associated with this release.

## 9.1.9 [elasticsearch-9.1.9-deprecations]

There are no deprecations associated with this release.

## 9.2.3 [elasticsearch-9.2.3-deprecations]

There are no deprecations associated with this release.

## 9.2.2 [elasticsearch-9.2.2-deprecations]

There are no deprecations associated with this release.

## 9.1.8 [elasticsearch-9.1.8-deprecations]

There are no deprecations associated with this release.

## 9.1.7 [elasticsearch-9.1.7-deprecations]

There are no deprecations associated with this release.

## 9.2.1 [elasticsearch-9.2.1-deprecations]

There are no deprecations associated with this release.

## 9.1.6 [elasticsearch-9.1.6-deprecations]

There are no deprecations associated with this release.

## 9.2.0 [elasticsearch-9.2.0-deprecations]

Cluster Coordination:
* Remove `PeerFinder` request timeout [#134365](https://github.com/elastic/elasticsearch/pull/134365)



## 9.0.8 [elasticsearch-9.0.8-deprecations]

There are no deprecations associated with this release.

## 9.1.5 [elasticsearch-9.1.5-deprecations]

There are no deprecations associated with this release.

## 9.1.4 [elasticsearch-9.1.4-deprecations]

There are no deprecations associated with this release.

## 9.0.7 [elasticsearch-9.0.7-deprecations]

There are no deprecations associated with this release.

## 9.0.6 [elasticsearch-9.0.6-deprecations]

Authorization:
* Change `reporting_user` role to leverage reserved kibana privileges [#132766](https://github.com/elastic/elasticsearch/pull/132766)



## 9.1.3 [elasticsearch-9.1.3-deprecations]

Authorization:
* Change `reporting_user` role to leverage reserved kibana privileges [#132766](https://github.com/elastic/elasticsearch/pull/132766)



## 9.1.2 [elasticsearch-9.1.2-deprecations]

There are no deprecations associated with this release.

## 9.0.5 [elasticsearch-9.0.5-deprecations]

There are no deprecations associated with this release.

## 9.1.1 [elasticsearch-9.1.1-deprecations]

There are no deprecations associated with this release.

## 9.1.0 [elasticsearch-9.1.0-deprecations]

There are no deprecations associated with this release.

## 9.0.4 [elasticsearch-9.0.4-deprecations]

There are no deprecations associated with this release.

## 9.0.3 [elasticsearch-9.0.3-deprecations]

Engine:
* Deprecate `indices.merge.scheduler.use_thread_pool` setting [#129464](https://github.com/elastic/elasticsearch/pull/129464)



## 9.0.2 [elasticsearch-9.0.2-deprecations]

There are no deprecations associated with this release.

## 9.0.1 [elasticsearch-9.0.1-deprecations]

There are no deprecations associated with this release.

## 9.0.0 [elasticsearch-900-deprecations]

ES|QL:
* Drop support for brackets from METADATA syntax [#119846](https://github.com/elastic/elasticsearch/pull/119846) (issue: [#115401](https://github.com/elastic/elasticsearch/issues/115401))

Ingest Node:
* Fix `_type` deprecation on simulate pipeline API [#116259](https://github.com/elastic/elasticsearch/pull/116259)

Machine Learning:
* Add deprecation warning for flush API [#121667](https://github.com/elastic/elasticsearch/pull/121667) (issue: [#121506](https://github.com/elastic/elasticsearch/issues/121506))
* Removing index alias creation for deprecated transforms notification index [#117583](https://github.com/elastic/elasticsearch/pull/117583)
* [Inference API] Deprecate elser service [#113216](https://github.com/elastic/elasticsearch/pull/113216)

Rollup:
* Emit deprecation warning when executing one of the rollup APIs [#113131](https://github.com/elastic/elasticsearch/pull/113131)

Search:
* Deprecate Behavioral Analytics CRUD apis [#122960](https://github.com/elastic/elasticsearch/pull/122960)

Security:
* Deprecate certificate based remote cluster security model [#120806](https://github.com/elastic/elasticsearch/pull/120806)


