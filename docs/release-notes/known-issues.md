---
navigation_title: "Known issues"
mapped_pages:
  - https://www.elastic.co/guide/en/elasticsearch/reference/current/es-release-notes.html
---

# Elasticsearch known issues [elasticsearch-known-issues]

Known issues are significant defects or limitations that may impact your implementation. These issues are actively being worked on and will be addressed in a future release. Review the Elasticsearch known issues to help you make informed decisions, such as upgrading to a new version.

## Redact processor timeout in earlier 9.x versions [redact-watchdog-known-issue]

In {{es}} 9.0.0 through 9.5.8 and in 9.6.0, the [Redact processor](/reference/ingest-processor/redact-processor.md#grok-watchdog-redact) does not enforce `ingest.grok.watchdog.max_execution_time`, despite the documented behavior. Expensive patterns can run without the configured execution-time limit and occupy a write thread pool (`write` in 9.0.x, `write_coordination` in 9.1 or later). Increasing or decreasing the watchdog timeout does not limit Redact pattern matching in these versions.

The fix in [#162786](https://github.com/elastic/elasticsearch/pull/162786) enforces the timeout starting with 9.5.9, 9.6.1, and 9.7.0. Before upgrading, review the [impact and mitigation for your deployment type](/release-notes/breaking-changes/redact-watchdog.md), because slow patterns that completed in earlier versions can time out. Refer to [#162787](https://github.com/elastic/elasticsearch/issues/162787) for further details.

## 9.6.0 [elasticsearch-9.6.0-known-issues]

* Clusters which use the `s3` repository type with storage that is not fully compatible with Amazon S3 may report errors such as `The Content-SHA256 you specified did not match what we received` or `The provided 'x-amz-content-sha256' header does not match what was computed` on upload requests after upgrading to Elasticsearch 9.6.0. This may prevent [creating a snapshot](https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore/create-snapshots#manually-create-snapshot) and [repository analysis](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-repository-analyze).

  Amazon S3 and third-party storage products that are fully compatible with Amazon S3 are not impacted. Using storage which is not fully compatible with Amazon S3 with the `s3` repository type puts your snapshot data at risk. Review [S3-compatible services](docs-content://deploy-manage/tools/snapshot-and-restore/s3-repository.md#repository-s3-compatible-services) for further guidance about third-party S3-compatible services.

  If you are using an affected third-party storage product, seek a fix for this incompatibility with Amazon S3 from its supplier. As a temporary workaround, upgrade to at least Elasticsearch 9.6.1 and set [`s3.client.CLIENT_NAME.unsafely_omit_request_body_checksums`](https://www.elastic.co/docs/reference/elasticsearch/configuration-reference/s3-repository-settings#repository-s3-client-settings) to `true` for the affected client. Do not set the `AWS_REQUEST_CHECKSUM_CALCULATION` environment variable or the `-Daws.requestChecksumCalculation` system property as these have no effect from Elasticsearch 9.6.1 onwards.

* A node that doesn't have the [cluster state encryption](/reference/elasticsearch/cluster-state-encryption-key.md) password (`cluster.state.encryption.active_password_id` and the matching `cluster.state.encryption.password.<id>`) can't save cluster state to disk once the cluster state encryption key exists. The elected master creates the key as soon as it has a password, even if no feature uses encryption. A node can be missing the password when, for example:

  * Secure settings are reloaded before every node's keystore has the password. `POST /_nodes/reload_secure_settings` reloads every node.
  * A node joins the cluster without the password.
  * A node's keystore is rewritten without the password and secure settings are then reloaded.

  Errors containing `cannot wrap PEK for disk` name the affected node. Cluster state updates that change cluster-wide metadata, such as cluster settings, snapshots, and SLM and ILM steps, can fail. If most master-eligible nodes are affected, the cluster has no elected master. No encryption keys are lost.

  To avoid this, follow [Configure the password on every node](/reference/elasticsearch/cluster-state-encryption-key.md#cluster-state-encryption-configure-password). To recover, follow [Recover a node that's missing the password](/reference/elasticsearch/cluster-state-encryption-key.md#cluster-state-encryption-recover-missing-password).

  This issue is fixed in 9.5.9 and 9.6.1. In those versions, {{es}} creates the key only after every master-eligible and data node has a password. After the key exists, a master-eligible or data node without a password can't join the cluster. If the cluster already has a key, configure the password on every master-eligible and data node before you upgrade.

* A `simple_pattern` tokenizer whose regex does not compile to a Deterministic Finite Automaton (DFA) fails to instantiate on 9.x with `java.lang.IllegalArgumentException: please determinize the incoming automaton first`. Indices whose analyzers reference such a tokenizer cannot open their shards on 9.x nodes, so during a rolling upgrade from 8.x their replicas fail to allocate on upgraded nodes, and once all nodes are on 9.x their primaries cannot open either. Simple regexes such as `[a-z]+` and `foo|bar` are unaffected, but patterns such as `ab|ac` or `[0-9]{2}/[0-9]{2}/[0-9]{4}|[0-9]{4}-[0-9]{2}-[0-9]{2}` fail. The sibling `simple_pattern_split` tokenizer is not affected.

  This defect was introduced by the Lucene 10 upgrade in Elasticsearch 9.0.0 and is fixed in [#164859](https://github.com/elastic/elasticsearch/pull/164859).

  Refer to [#164857](https://github.com/elastic/elasticsearch/issues/164857) for further details.

* In ES|QL, a [`KNN`](/reference/query-languages/esql/functions-operators/dense-vector-functions/knn.md) function that is followed by `STATS` fails with `Knn function must be used with a LIMIT clause after it to set the number of nearest neighbors to find`, even if a `LIMIT` is set after `STATS` or the `k` option is specified. As a workaround, add an explicit `LIMIT` immediately after the `KNN` filter and before `STATS`, for example `WHERE KNN(vector_field, [2.0, 3.0, 1.0]) | LIMIT 10 | STATS COUNT(*)`.

  Refer to [#163612](https://github.com/elastic/elasticsearch/issues/163612) for further details.

* In ES|QL, when the [`KNN`](/reference/query-languages/esql/functions-operators/dense-vector-functions/knn.md) field argument is an inline `TO_DENSE_VECTOR` conversion of a field, `KNN` returns no rows or fails. As a workaround, convert the field with `EVAL` first and pass the new column to `KNN`.

  Refer to [#163402](https://github.com/elastic/elasticsearch/issues/163402) for further details.

* In a `bool` query, a `term` filter on a value that is missing from a segment, but sorts between values that are present, no longer lets {{es}} skip the other required clauses for that segment. A sibling clause that is expensive to evaluate, such as a `query_string` or `wildcard` query with a leading wildcard, still builds its scorer, which scans the segment's terms dictionary, even though the `term` filter cannot match. Searches of this shape that were fast in 8.19 can be significantly slower. As a workaround, replace the `term` filter with a [`terms`](/reference/query-languages/query-dsl/query-dsl-terms-query.md) query that has a single value, for example `{ "terms": { "type": [ "error" ] } }` instead of `{ "term": { "type": "error" } }`. The `terms` query skips the segment as it did in 8.19. This defect was introduced by the Lucene 10 upgrade in Elasticsearch 9.0.0.

  Refer to [#167875](https://github.com/elastic/elasticsearch/issues/167875) for further details.

* On `dense_vector` fields with no `index_options`, the HNSW graph is built with `ef_construction` set to 16 instead of the documented default of 100. A lower `ef_construction` builds a lower quality graph, which can reduce recall at a given `num_candidates`. This affects {{es}} 9.3.0 through 9.5.8 and 9.6.0. Segments written or merged on a version with the fix use the correct value. The following fields are affected:

  * Fields with `element_type: bit`.
  * Fields with `element_type: bfloat16` in indices created on {{es}} 9.3.0 through 9.3.2. In indices created on 9.3.3 or later, `bfloat16` fields get default `index_options` and aren't affected.

  This issue is fixed in [#169433](https://github.com/elastic/elasticsearch/pull/169433), released in {{es}} 9.5.9, 9.6.1, and 9.7.0. To avoid the issue on an affected version, set `index_options` explicitly, for example `"index_options": { "type": "hnsw" }`, and reindex existing data.

* A node can stop indexing into a _time series data stream_ (TSDS) when its indexing threads deadlock waiting for mapping update permits. This happens when the master rejects the combined dynamic mapping update of a bulk request (`index.mapping.combine_dynamic_updates`, enabled by default on TSDS backing indices). To recover, restart the affected node. To avoid it, upgrade to at least {{es}} 9.6.1, or as a temporary workaround set `index.mapping.combine_dynamic_updates` to `false` in the data stream's index template and on its existing backing indices.

  This issue is fixed in [#171062](https://github.com/elastic/elasticsearch/pull/171062), released in {{es}} 9.6.1.

## 9.5.8 [elasticsearch-9.5.8-known-issues]

* Clusters that use the `azure` repository type can, under certain rare conditions, store snapshot data incorrectly even though snapshot creation reports success. The problem might only surface when you [restore from a snapshot](https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore/restore-snapshot), causing the restore to fail. Other repository types are not affected.

  This issue is fixed in [#170434](https://github.com/elastic/elasticsearch/pull/170434) and [#170447](https://github.com/elastic/elasticsearch/pull/170447), released in {{es}} 9.5.9. If you cannot immediately upgrade, set `thread_pool.repository_azure.max: 1` in `elasticsearch.yml` and restart every node. Upgrading or setting `thread_pool.repository_azure.max: 1` stops new corrupt uploads but does not repair snapshots that were already written incorrectly. Use the [verify repository integrity API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-repository-verify-integrity) with `?verify_blob_contents=true` to determine if your repository is affected.

## 9.5.7 [elasticsearch-9.5.7-known-issues]

* Clusters that use the `azure` repository type can, under certain conditions, store snapshot data incorrectly even though snapshot creation reports success. The problem might only surface when you [restore from a snapshot](https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore/restore-snapshot), causing the restore to fail. Other repository types are not affected.

  This issue is fixed in [#170434](https://github.com/elastic/elasticsearch/pull/170434) and [#170447](https://github.com/elastic/elasticsearch/pull/170447), released in {{es}} 9.5.9. If you cannot immediately upgrade, set `thread_pool.repository_azure.max: 1` in `elasticsearch.yml` and restart every node. Upgrading or setting `thread_pool.repository_azure.max: 1` stops new corrupt uploads but does not repair snapshots that were already written incorrectly. Use the [verify repository integrity API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-repository-verify-integrity) with `?verify_blob_contents=true` to determine if your repository is affected.

* Clusters which use the `s3` repository type with storage that is not fully compatible with Amazon S3 may report errors such as `The Content-SHA256 you specified did not match what we received` or `The provided 'x-amz-content-sha256' header does not match what was computed` on upload requests after upgrading to Elasticsearch 9.5.7. This may prevent [creating a snapshot](https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore/create-snapshots#manually-create-snapshot) and [repository analysis](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-repository-analyze).

  Amazon S3 and third-party storage products that are fully compatible with Amazon S3 are not impacted. Using storage which is not fully compatible with Amazon S3 with the `s3` repository type puts your snapshot data at risk. Review [S3-compatible services](docs-content://deploy-manage/tools/snapshot-and-restore/s3-repository.md#repository-s3-compatible-services) for further guidance about third-party S3-compatible services.

  If you are using an affected third-party storage product, seek a fix for this incompatibility with Amazon S3 from its supplier. As a temporary workaround, upgrade to at least Elasticsearch 9.6.1 or a 9.5.x version which is at least 9.5.8 and set [`s3.client.CLIENT_NAME.unsafely_omit_request_body_checksums`](https://www.elastic.co/docs/reference/elasticsearch/configuration-reference/s3-repository-settings#repository-s3-client-settings) to `true` for the affected client. Do not set the `AWS_REQUEST_CHECKSUM_CALCULATION` environment variable or the `-Daws.requestChecksumCalculation` system property as these have no effect from Elasticsearch 9.6.1 onwards and in 9.5.x versions starting at 9.5.8.

## 9.5.6 [elasticsearch-9.5.6-known-issues]

* Clusters that use the `azure` repository type can, under certain conditions, store snapshot data incorrectly even though snapshot creation reports success. The problem might only surface when you [restore from a snapshot](https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore/restore-snapshot), causing the restore to fail. Other repository types are not affected.

  This issue is fixed in [#170434](https://github.com/elastic/elasticsearch/pull/170434) and [#170447](https://github.com/elastic/elasticsearch/pull/170447), released in {{es}} 9.5.9. If you cannot immediately upgrade, set `thread_pool.repository_azure.max: 1` in `elasticsearch.yml` and restart every node. Upgrading or setting `thread_pool.repository_azure.max: 1` stops new corrupt uploads but does not repair snapshots that were already written incorrectly. Use the [verify repository integrity API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-repository-verify-integrity) with `?verify_blob_contents=true` to determine if your repository is affected.

* Clusters which use the `s3` repository type with storage that is not fully compatible with Amazon S3 may report errors such as `The Content-SHA256 you specified did not match what we received` or `The provided 'x-amz-content-sha256' header does not match what was computed` on upload requests after upgrading to Elasticsearch 9.5.6. This may prevent [creating a snapshot](https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore/create-snapshots#manually-create-snapshot) and [repository analysis](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-repository-analyze).

  Amazon S3 and third-party storage products that are fully compatible with Amazon S3 are not impacted. Using storage which is not fully compatible with Amazon S3 with the `s3` repository type puts your snapshot data at risk. Review [S3-compatible services](docs-content://deploy-manage/tools/snapshot-and-restore/s3-repository.md#repository-s3-compatible-services) for further guidance about third-party S3-compatible services.

  If you are using an affected third-party storage product, seek a fix for this incompatibility with Amazon S3 from its supplier. As a temporary workaround, upgrade to at least Elasticsearch 9.6.1 or a 9.5.x version which is at least 9.5.8 and set [`s3.client.CLIENT_NAME.unsafely_omit_request_body_checksums`](https://www.elastic.co/docs/reference/elasticsearch/configuration-reference/s3-repository-settings#repository-s3-client-settings) to `true` for the affected client. Do not set the `AWS_REQUEST_CHECKSUM_CALCULATION` environment variable or the `-Daws.requestChecksumCalculation` system property as these have no effect from Elasticsearch 9.6.1 onwards and in 9.5.x versions starting at 9.5.8.

## 9.5.5 [elasticsearch-9.5.5-known-issues]

* Clusters that use the `azure` repository type can, under certain conditions, store snapshot data incorrectly even though snapshot creation reports success. The problem might only surface when you [restore from a snapshot](https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore/restore-snapshot), causing the restore to fail. Other repository types are not affected.

  This issue is fixed in [#170434](https://github.com/elastic/elasticsearch/pull/170434) and [#170447](https://github.com/elastic/elasticsearch/pull/170447), released in {{es}} 9.5.9. If you cannot immediately upgrade, set `thread_pool.repository_azure.max: 1` in `elasticsearch.yml` and restart every node. Upgrading or setting `thread_pool.repository_azure.max: 1` stops new corrupt uploads but does not repair snapshots that were already written incorrectly. Use the [verify repository integrity API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-repository-verify-integrity) with `?verify_blob_contents=true` to determine if your repository is affected.

* Clusters which use the `s3` repository type with storage that is not fully compatible with Amazon S3 may report errors such as `Missing required header for this request: Content-MD5` on `DeleteObjects` requests after upgrading to Elasticsearch 9.5.5. This may prevent [creating or updating a repository](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-create-repository), [verifying a repository](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-verify-repository), [repository analysis](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-repository-analyze), and may leave unreferenced objects in place after [deleting a snapshot](https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore/create-snapshots#delete-snapshot).

  Amazon S3 and third-party storage products that are fully compatible with Amazon S3 are not impacted. Using storage which is not fully compatible with Amazon S3 with the `s3` repository type puts your snapshot data at risk. Review [S3-compatible services](docs-content://deploy-manage/tools/snapshot-and-restore/s3-repository.md#repository-s3-compatible-services) for further guidance about third-party S3-compatible services.

  If you are using an affected third-party storage product, seek a fix for this incompatibility with Amazon S3 from its supplier. As a temporary workaround, upgrade to at least Elasticsearch 9.5.6 and set [`s3.client.CLIENT_NAME.legacy_content_md5`](/reference/elasticsearch/configuration-reference/s3-repository-settings.md) to `true` for the affected client.

* Clusters which use the `s3` repository type with storage that is not fully compatible with Amazon S3 may report errors such as `The Content-SHA256 you specified did not match what we received` or `The provided 'x-amz-content-sha256' header does not match what was computed` on upload requests after upgrading to Elasticsearch 9.5.5. This may prevent [creating a snapshot](https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore/create-snapshots#manually-create-snapshot) and [repository analysis](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-repository-analyze).

  Amazon S3 and third-party storage products that are fully compatible with Amazon S3 are not impacted. Using storage which is not fully compatible with Amazon S3 with the `s3` repository type puts your snapshot data at risk. Review [S3-compatible services](docs-content://deploy-manage/tools/snapshot-and-restore/s3-repository.md#repository-s3-compatible-services) for further guidance about third-party S3-compatible services.

  If you are using an affected third-party storage product, seek a fix for this incompatibility with Amazon S3 from its supplier. As a temporary workaround, upgrade to at least Elasticsearch 9.6.1 or a 9.5.x version which is at least 9.5.8 and set [`s3.client.CLIENT_NAME.unsafely_omit_request_body_checksums`](https://www.elastic.co/docs/reference/elasticsearch/configuration-reference/s3-repository-settings#repository-s3-client-settings) to `true` for the affected client. Do not set the `AWS_REQUEST_CHECKSUM_CALCULATION` environment variable or the `-Daws.requestChecksumCalculation` system property as these have no effect from Elasticsearch 9.6.1 onwards and in 9.5.x versions starting at 9.5.8.

## 9.5.4 [elasticsearch-9.5.4-known-issues]

* Clusters that use the `azure` repository type can, under certain conditions, store snapshot data incorrectly even though snapshot creation reports success. The problem might only surface when you [restore from a snapshot](https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore/restore-snapshot), causing the restore to fail. Other repository types are not affected.

  This issue is fixed in [#170434](https://github.com/elastic/elasticsearch/pull/170434) and [#170447](https://github.com/elastic/elasticsearch/pull/170447), released in {{es}} 9.5.9. If you cannot immediately upgrade, set `thread_pool.repository_azure.max: 1` in `elasticsearch.yml` and restart every node. Upgrading or setting `thread_pool.repository_azure.max: 1` stops new corrupt uploads but does not repair snapshots that were already written incorrectly. Use the [verify repository integrity API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-repository-verify-integrity) with `?verify_blob_contents=true` to determine if your repository is affected.

* Clusters which use the `s3` repository type with storage that is not fully compatible with Amazon S3 may report errors such as `Missing required header for this request: Content-MD5` on `DeleteObjects` requests after upgrading to Elasticsearch 9.5.4. This may prevent [creating or updating a repository](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-create-repository), [verifying a repository](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-verify-repository), [repository analysis](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-repository-analyze), and may leave unreferenced objects in place after [deleting a snapshot](https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore/create-snapshots#delete-snapshot).

  Amazon S3 and third-party storage products that are fully compatible with Amazon S3 are not impacted. Using storage which is not fully compatible with Amazon S3 with the `s3` repository type puts your snapshot data at risk. Review [S3-compatible services](docs-content://deploy-manage/tools/snapshot-and-restore/s3-repository.md#repository-s3-compatible-services) for further guidance about third-party S3-compatible services.

  If you are using an affected third-party storage product, seek a fix for this incompatibility with Amazon S3 from its supplier. As a temporary workaround, upgrade to at least Elasticsearch 9.5.6 and set [`s3.client.CLIENT_NAME.legacy_content_md5`](/reference/elasticsearch/configuration-reference/s3-repository-settings.md) to `true` for the affected client.

* Clusters which use the `s3` repository type with storage that is not fully compatible with Amazon S3 may report errors such as `The Content-SHA256 you specified did not match what we received` or `The provided 'x-amz-content-sha256' header does not match what was computed` on upload requests after upgrading to Elasticsearch 9.5.4. This may prevent [creating a snapshot](https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore/create-snapshots#manually-create-snapshot) and [repository analysis](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-repository-analyze).

  Amazon S3 and third-party storage products that are fully compatible with Amazon S3 are not impacted. Using storage which is not fully compatible with Amazon S3 with the `s3` repository type puts your snapshot data at risk. Review [S3-compatible services](docs-content://deploy-manage/tools/snapshot-and-restore/s3-repository.md#repository-s3-compatible-services) for further guidance about third-party S3-compatible services.

  If you are using an affected third-party storage product, seek a fix for this incompatibility with Amazon S3 from its supplier. As a temporary workaround, upgrade to at least Elasticsearch 9.6.1 or a 9.5.x version which is at least 9.5.8 and set [`s3.client.CLIENT_NAME.unsafely_omit_request_body_checksums`](https://www.elastic.co/docs/reference/elasticsearch/configuration-reference/s3-repository-settings#repository-s3-client-settings) to `true` for the affected client. Do not set the `AWS_REQUEST_CHECKSUM_CALCULATION` environment variable or the `-Daws.requestChecksumCalculation` system property as these have no effect from Elasticsearch 9.6.1 onwards and in 9.5.x versions starting at 9.5.8.

## 9.5.3 [elasticsearch-9.5.3-known-issues]

* Clusters which use the `s3` repository type with storage that is not fully compatible with Amazon S3 may report errors such as `Missing required header for this request: Content-MD5` on `DeleteObjects` requests after upgrading to Elasticsearch 9.5.3. This may prevent [creating or updating a repository](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-create-repository), [verifying a repository](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-verify-repository), [repository analysis](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-repository-analyze), and may leave unreferenced objects in place after [deleting a snapshot](https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore/create-snapshots#delete-snapshot).

  Amazon S3 and third-party storage products that are fully compatible with Amazon S3 are not impacted. Using storage which is not fully compatible with Amazon S3 with the `s3` repository type puts your snapshot data at risk. Review [S3-compatible services](docs-content://deploy-manage/tools/snapshot-and-restore/s3-repository.md#repository-s3-compatible-services) for further guidance about third-party S3-compatible services.

  If you are using an affected third-party storage product, seek a fix for this incompatibility with Amazon S3 from its supplier. As a temporary workaround, upgrade to at least Elasticsearch 9.5.6 and set [`s3.client.CLIENT_NAME.legacy_content_md5`](/reference/elasticsearch/configuration-reference/s3-repository-settings.md) to `true` for the affected client.

* Clusters which use the `s3` repository type with storage that is not fully compatible with Amazon S3 may report errors such as `The Content-SHA256 you specified did not match what we received` or `The provided 'x-amz-content-sha256' header does not match what was computed` on upload requests after upgrading to Elasticsearch 9.5.3. This may prevent [creating a snapshot](https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore/create-snapshots#manually-create-snapshot) and [repository analysis](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-repository-analyze).

  Amazon S3 and third-party storage products that are fully compatible with Amazon S3 are not impacted. Using storage which is not fully compatible with Amazon S3 with the `s3` repository type puts your snapshot data at risk. Review [S3-compatible services](docs-content://deploy-manage/tools/snapshot-and-restore/s3-repository.md#repository-s3-compatible-services) for further guidance about third-party S3-compatible services.

  If you are using an affected third-party storage product, seek a fix for this incompatibility with Amazon S3 from its supplier. As a temporary workaround, upgrade to at least Elasticsearch 9.6.1 or a 9.5.x version which is at least 9.5.8 and set [`s3.client.CLIENT_NAME.unsafely_omit_request_body_checksums`](https://www.elastic.co/docs/reference/elasticsearch/configuration-reference/s3-repository-settings#repository-s3-client-settings) to `true` for the affected client. Do not set the `AWS_REQUEST_CHECKSUM_CALCULATION` environment variable or the `-Daws.requestChecksumCalculation` system property as these have no effect from Elasticsearch 9.6.1 onwards and in 9.5.x versions starting at 9.5.8.

## 9.5.2 [elasticsearch-9.5.2-known-issues]

* Clusters which use the `s3` repository type with storage that is not fully compatible with Amazon S3 may report errors such as `Missing required header for this request: Content-MD5` on `DeleteObjects` requests after upgrading to Elasticsearch 9.5.2. This may prevent [creating or updating a repository](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-create-repository), [verifying a repository](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-verify-repository), [repository analysis](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-repository-analyze), and may leave unreferenced objects in place after [deleting a snapshot](https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore/create-snapshots#delete-snapshot).

  Amazon S3 and third-party storage products that are fully compatible with Amazon S3 are not impacted. Using storage which is not fully compatible with Amazon S3 with the `s3` repository type puts your snapshot data at risk. Review [S3-compatible services](docs-content://deploy-manage/tools/snapshot-and-restore/s3-repository.md#repository-s3-compatible-services) for further guidance about third-party S3-compatible services.

  If you are using an affected third-party storage product, seek a fix for this incompatibility with Amazon S3 from its supplier. As a temporary workaround, upgrade to at least Elasticsearch 9.5.6 and set [`s3.client.CLIENT_NAME.legacy_content_md5`](/reference/elasticsearch/configuration-reference/s3-repository-settings.md) to `true` for the affected client.

* Clusters which use the `s3` repository type with storage that is not fully compatible with Amazon S3 may report errors such as `The Content-SHA256 you specified did not match what we received` or `The provided 'x-amz-content-sha256' header does not match what was computed` on upload requests after upgrading to Elasticsearch 9.5.2. This may prevent [creating a snapshot](https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore/create-snapshots#manually-create-snapshot) and [repository analysis](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-repository-analyze).

  Amazon S3 and third-party storage products that are fully compatible with Amazon S3 are not impacted. Using storage which is not fully compatible with Amazon S3 with the `s3` repository type puts your snapshot data at risk. Review [S3-compatible services](docs-content://deploy-manage/tools/snapshot-and-restore/s3-repository.md#repository-s3-compatible-services) for further guidance about third-party S3-compatible services.

  If you are using an affected third-party storage product, seek a fix for this incompatibility with Amazon S3 from its supplier. As a temporary workaround, upgrade to at least Elasticsearch 9.6.1 or a 9.5.x version which is at least 9.5.8 and set [`s3.client.CLIENT_NAME.unsafely_omit_request_body_checksums`](https://www.elastic.co/docs/reference/elasticsearch/configuration-reference/s3-repository-settings#repository-s3-client-settings) to `true` for the affected client. Do not set the `AWS_REQUEST_CHECKSUM_CALCULATION` environment variable or the `-Daws.requestChecksumCalculation` system property as these have no effect from Elasticsearch 9.6.1 onwards and in 9.5.x versions starting at 9.5.8.


* A node that doesn't have the [cluster state encryption](/reference/elasticsearch/cluster-state-encryption-key.md) password (`cluster.state.encryption.active_password_id` and the matching `cluster.state.encryption.password.<id>`) can't save cluster state to disk once the cluster state encryption key exists. The elected master creates the key as soon as it has a password, even if no feature uses encryption. A node can be missing the password when, for example:

  * Secure settings are reloaded before every node's keystore has the password. `POST /_nodes/reload_secure_settings` reloads every node.
  * A node joins the cluster without the password.
  * A node's keystore is rewritten without the password and secure settings are then reloaded.

  Errors containing `cannot wrap PEK for disk` name the affected node. Cluster state updates that change cluster-wide metadata, such as cluster settings, snapshots, and SLM and ILM steps, can fail. If most master-eligible nodes are affected, the cluster has no elected master. No encryption keys are lost.

  To avoid this, follow [Configure the password on every node](/reference/elasticsearch/cluster-state-encryption-key.md#cluster-state-encryption-configure-password). To recover, follow [Recover a node that's missing the password](/reference/elasticsearch/cluster-state-encryption-key.md#cluster-state-encryption-recover-missing-password).

  This issue is fixed in 9.5.9 and 9.6.1. In those versions, {{es}} creates the key only after every master-eligible and data node has a password. After the key exists, a master-eligible or data node without a password can't join the cluster. If the cluster already has a key, configure the password on every master-eligible and data node before you upgrade.

* A `simple_pattern` tokenizer whose regex does not compile to a Deterministic Finite Automaton (DFA) fails to instantiate on 9.x with `java.lang.IllegalArgumentException: please determinize the incoming automaton first`. Indices whose analyzers reference such a tokenizer cannot open their shards on 9.x nodes, so during a rolling upgrade from 8.x their replicas fail to allocate on upgraded nodes, and once all nodes are on 9.x their primaries cannot open either. Simple regexes (e.g. `[a-z]+`, `foo|bar`) are unaffected; patterns such as `ab|ac` or `[0-9]{2}/[0-9]{2}/[0-9]{4}|[0-9]{4}-[0-9]{2}-[0-9]{2}` fail. The sibling `simple_pattern_split` tokenizer is not affected.

  This defect was introduced by the Lucene 10 upgrade in Elasticsearch 9.0.0 and is fixed in [#164859](https://github.com/elastic/elasticsearch/pull/164859), released in Elasticsearch v9.5.7, v9.6.1, and v9.7.0. We recommend upgrading directly to a fixed version.

  Refer to [#164857](https://github.com/elastic/elasticsearch/issues/164857) for further details.

* A bulk indexing operation which is being processed on the node holding the primary shard exactly when this node crosses the [indexing pressure limit](/reference/elasticsearch/configuration-reference/indexing-pressure-settings.md) can process some of the bulk items on the primary shard without replicating them, causing the contents of any replicas to diverge from those of the primary. The processed items can be intermittently returned by searches while the divergence persists, but these items were not acknowledged writes and may eventually be discarded. The divergence blocks shards from trimming their [translog](/reference/elasticsearch/index-settings/translog.md), consuming excessive disk space, and can also cause very long-running [recoveries](/reference/elasticsearch/configuration-reference/index-recovery-settings.md) that attempt to replay all operations starting from the ones that were not replicated.

  This defect was introduced in [#147151](https://github.com/elastic/elasticsearch/pull/147151), released in Elasticsearch v9.5.0, and is fixed in [#158235](https://github.com/elastic/elasticsearch/pull/158235), released in Elasticsearch v9.5.3. We recommend all users of earlier versions in the 9.5 series to upgrade to at least v9.5.3 as soon as possible.

  Refer to [#158212](https://github.com/elastic/elasticsearch/issues/158212) for further details, including information about determining whether your cluster has been affected by this issue and our recommended workarounds should any be needed.

* In a `bool` query, a `term` filter on a value that is missing from a segment, but sorts between values that are present, no longer lets {{es}} skip the other required clauses for that segment. A sibling clause that is expensive to evaluate, such as a `query_string` or `wildcard` query with a leading wildcard, still builds its scorer, which scans the segment's terms dictionary, even though the `term` filter cannot match. Searches of this shape that were fast in 8.19 can be significantly slower. As a workaround, replace the `term` filter with a [`terms`](/reference/query-languages/query-dsl/query-dsl-terms-query.md) query that has a single value, for example `{ "terms": { "type": [ "error" ] } }` instead of `{ "term": { "type": "error" } }`. The `terms` query skips the segment as it did in 8.19. This defect was introduced by the Lucene 10 upgrade in Elasticsearch 9.0.0.

  Refer to [#167875](https://github.com/elastic/elasticsearch/issues/167875) for further details.

* On `dense_vector` fields with no `index_options`, the HNSW graph is built with `ef_construction` set to 16 instead of the documented default of 100. A lower `ef_construction` builds a lower quality graph, which can reduce recall at a given `num_candidates`. This affects {{es}} 9.3.0 through 9.5.8 and 9.6.0. Segments written or merged on a version with the fix use the correct value. The following fields are affected:

  * Fields with `element_type: bit`.
  * Fields with `element_type: bfloat16` in indices created on {{es}} 9.3.0 through 9.3.2. In indices created on 9.3.3 or later, `bfloat16` fields get default `index_options` and aren't affected.

  This issue is fixed in [#169433](https://github.com/elastic/elasticsearch/pull/169433), released in {{es}} 9.5.9, 9.6.1, and 9.7.0. To avoid the issue on an affected version, set `index_options` explicitly, for example `"index_options": { "type": "hnsw" }`, and reindex existing data.

## 9.5.1 [elasticsearch-9.5.1-known-issues]

* Clusters which use the `s3` repository type with storage that is not fully compatible with Amazon S3 may report errors such as `Missing required header for this request: Content-MD5` on `DeleteObjects` requests after upgrading to Elasticsearch 9.5.1. This may prevent [creating or updating a repository](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-create-repository), [verifying a repository](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-verify-repository), [repository analysis](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-repository-analyze), and may leave unreferenced objects in place after [deleting a snapshot](https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore/create-snapshots#delete-snapshot).

  Amazon S3 and third-party storage products that are fully compatible with Amazon S3 are not impacted. Using storage which is not fully compatible with Amazon S3 with the `s3` repository type puts your snapshot data at risk. Review [S3-compatible services](docs-content://deploy-manage/tools/snapshot-and-restore/s3-repository.md#repository-s3-compatible-services) for further guidance about third-party S3-compatible services.

  If you are using an affected third-party storage product, seek a fix for this incompatibility with Amazon S3 from its supplier. As a temporary workaround, upgrade to at least Elasticsearch 9.5.6 and set [`s3.client.CLIENT_NAME.legacy_content_md5`](/reference/elasticsearch/configuration-reference/s3-repository-settings.md) to `true` for the affected client.

* Clusters which use the `s3` repository type with storage that is not fully compatible with Amazon S3 may report errors such as `The Content-SHA256 you specified did not match what we received` or `The provided 'x-amz-content-sha256' header does not match what was computed` on upload requests after upgrading to Elasticsearch 9.5.1. This may prevent [creating a snapshot](https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore/create-snapshots#manually-create-snapshot) and [repository analysis](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-repository-analyze).

  Amazon S3 and third-party storage products that are fully compatible with Amazon S3 are not impacted. Using storage which is not fully compatible with Amazon S3 with the `s3` repository type puts your snapshot data at risk. Review [S3-compatible services](docs-content://deploy-manage/tools/snapshot-and-restore/s3-repository.md#repository-s3-compatible-services) for further guidance about third-party S3-compatible services.

  If you are using an affected third-party storage product, seek a fix for this incompatibility with Amazon S3 from its supplier. As a temporary workaround, upgrade to at least Elasticsearch 9.6.1 or a 9.5.x version which is at least 9.5.8 and set [`s3.client.CLIENT_NAME.unsafely_omit_request_body_checksums`](https://www.elastic.co/docs/reference/elasticsearch/configuration-reference/s3-repository-settings#repository-s3-client-settings) to `true` for the affected client. Do not set the `AWS_REQUEST_CHECKSUM_CALCULATION` environment variable or the `-Daws.requestChecksumCalculation` system property as these have no effect from Elasticsearch 9.6.1 onwards and in 9.5.x versions starting at 9.5.8.


* A node that doesn't have the [cluster state encryption](/reference/elasticsearch/cluster-state-encryption-key.md) password (`cluster.state.encryption.active_password_id` and the matching `cluster.state.encryption.password.<id>`) can't save cluster state to disk once the cluster state encryption key exists. The elected master creates the key as soon as it has a password, even if no feature uses encryption. A node can be missing the password when, for example:

  * Secure settings are reloaded before every node's keystore has the password. `POST /_nodes/reload_secure_settings` reloads every node.
  * A node joins the cluster without the password.
  * A node's keystore is rewritten without the password and secure settings are then reloaded.

  Errors containing `cannot wrap PEK for disk` name the affected node. Cluster state updates that change cluster-wide metadata, such as cluster settings, snapshots, and SLM and ILM steps, can fail. If most master-eligible nodes are affected, the cluster has no elected master. No encryption keys are lost.

  To avoid this, follow [Configure the password on every node](/reference/elasticsearch/cluster-state-encryption-key.md#cluster-state-encryption-configure-password). To recover, follow [Recover a node that's missing the password](/reference/elasticsearch/cluster-state-encryption-key.md#cluster-state-encryption-recover-missing-password).

  This issue is fixed in 9.5.9 and 9.6.1. In those versions, {{es}} creates the key only after every master-eligible and data node has a password. After the key exists, a master-eligible or data node without a password can't join the cluster. If the cluster already has a key, configure the password on every master-eligible and data node before you upgrade.

* A `simple_pattern` tokenizer whose regex does not compile to a Deterministic Finite Automaton (DFA) fails to instantiate on 9.x with `java.lang.IllegalArgumentException: please determinize the incoming automaton first`. Indices whose analyzers reference such a tokenizer cannot open their shards on 9.x nodes, so during a rolling upgrade from 8.x their replicas fail to allocate on upgraded nodes, and once all nodes are on 9.x their primaries cannot open either. Simple regexes (e.g. `[a-z]+`, `foo|bar`) are unaffected; patterns such as `ab|ac` or `[0-9]{2}/[0-9]{2}/[0-9]{4}|[0-9]{4}-[0-9]{2}-[0-9]{2}` fail. The sibling `simple_pattern_split` tokenizer is not affected.

  This defect was introduced by the Lucene 10 upgrade in Elasticsearch 9.0.0 and is fixed in [#164859](https://github.com/elastic/elasticsearch/pull/164859), released in Elasticsearch v9.5.7, v9.6.1, and v9.7.0. We recommend upgrading directly to a fixed version.

  Refer to [#164857](https://github.com/elastic/elasticsearch/issues/164857) for further details.

* Boolean queries containing a `must`, `filter`, or `should` clause using a `terms` query
  (multi-value), along with a `must_not` clause, on fields with disabled indexing can still return
  false-positive matches despite the partial fix in 9.5.1. The 9.5.1 fix
  ([#155936](https://github.com/elastic/elasticsearch/pull/155936)) addressed the bulk-scorer defect
  for `term` and `range` query paths, but the multi-value `terms` query uses a different Lucene query
  type that was not covered by that fix. [TSDB](https://www.elastic.co/docs/manage-data/data-store/data-streams/time-series-data-stream-tsds)
  and [columnar](https://www.elastic.co/docs/reference/elasticsearch/columnar) indices and data
  streams remain affected for this query shape.

  The full fix ([#156643](https://github.com/elastic/elasticsearch/pull/156643)), which upgrades Elasticsearch to Lucene 10.5.1 ([apache/lucene#16450](https://github.com/apache/lucene/pull/16450)), is included in 9.5.2.

* A bulk indexing operation which is being processed on the node holding the primary shard exactly when this node crosses the [indexing pressure limit](/reference/elasticsearch/configuration-reference/indexing-pressure-settings.md) can process some of the bulk items on the primary shard without replicating them, causing the contents of any replicas to diverge from those of the primary. The processed items can be intermittently returned by searches while the divergence persists, but these items were not acknowledged writes and may eventually be discarded. The divergence blocks shards from trimming their [translog](/reference/elasticsearch/index-settings/translog.md), consuming excessive disk space, and can also cause very long-running [recoveries](/reference/elasticsearch/configuration-reference/index-recovery-settings.md) that attempt to replay all operations starting from the ones that were not replicated.

  This defect was introduced in [#147151](https://github.com/elastic/elasticsearch/pull/147151), released in Elasticsearch v9.5.0, and is fixed in [#158235](https://github.com/elastic/elasticsearch/pull/158235), released in Elasticsearch v9.5.3. We recommend all users of earlier versions in the 9.5 series to upgrade to at least v9.5.3 as soon as possible.

  Refer to [#158212](https://github.com/elastic/elasticsearch/issues/158212) for further details, including information about determining whether your cluster has been affected by this issue and our recommended workarounds should any be needed.

* In a `bool` query, a `term` filter on a value that is missing from a segment, but sorts between values that are present, no longer lets {{es}} skip the other required clauses for that segment. A sibling clause that is expensive to evaluate, such as a `query_string` or `wildcard` query with a leading wildcard, still builds its scorer, which scans the segment's terms dictionary, even though the `term` filter cannot match. Searches of this shape that were fast in 8.19 can be significantly slower. As a workaround, replace the `term` filter with a [`terms`](/reference/query-languages/query-dsl/query-dsl-terms-query.md) query that has a single value, for example `{ "terms": { "type": [ "error" ] } }` instead of `{ "term": { "type": "error" } }`. The `terms` query skips the segment as it did in 8.19. This defect was introduced by the Lucene 10 upgrade in Elasticsearch 9.0.0.

  Refer to [#167875](https://github.com/elastic/elasticsearch/issues/167875) for further details.

* On `dense_vector` fields with no `index_options`, the HNSW graph is built with `ef_construction` set to 16 instead of the documented default of 100. A lower `ef_construction` builds a lower quality graph, which can reduce recall at a given `num_candidates`. This affects {{es}} 9.3.0 through 9.5.8 and 9.6.0. Segments written or merged on a version with the fix use the correct value. The following fields are affected:

  * Fields with `element_type: bit`.
  * Fields with `element_type: bfloat16` in indices created on {{es}} 9.3.0 through 9.3.2. In indices created on 9.3.3 or later, `bfloat16` fields get default `index_options` and aren't affected.

  This issue is fixed in [#169433](https://github.com/elastic/elasticsearch/pull/169433), released in {{es}} 9.5.9, 9.6.1, and 9.7.0. To avoid the issue on an affected version, set `index_options` explicitly, for example `"index_options": { "type": "hnsw" }`, and reindex existing data.

## 9.5.0 [elasticsearch-9.5.0-known-issues]

* Clusters which use the `s3` repository type with storage that is not fully compatible with Amazon S3 may report errors such as `Missing required header for this request: Content-MD5` on `DeleteObjects` requests after upgrading to Elasticsearch 9.5.0. This may prevent [creating or updating a repository](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-create-repository), [verifying a repository](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-verify-repository), [repository analysis](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-repository-analyze), and may leave unreferenced objects in place after [deleting a snapshot](https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore/create-snapshots#delete-snapshot).

  Amazon S3 and third-party storage products that are fully compatible with Amazon S3 are not impacted. Using storage which is not fully compatible with Amazon S3 with the `s3` repository type puts your snapshot data at risk. Review [S3-compatible services](docs-content://deploy-manage/tools/snapshot-and-restore/s3-repository.md#repository-s3-compatible-services) for further guidance about third-party S3-compatible services.

  If you are using an affected third-party storage product, seek a fix for this incompatibility with Amazon S3 from its supplier. As a temporary workaround, upgrade to at least Elasticsearch 9.5.6 and set [`s3.client.CLIENT_NAME.legacy_content_md5`](/reference/elasticsearch/configuration-reference/s3-repository-settings.md) to `true` for the affected client.

* Clusters which use the `s3` repository type with storage that is not fully compatible with Amazon S3 may report errors such as `The Content-SHA256 you specified did not match what we received` or `The provided 'x-amz-content-sha256' header does not match what was computed` on upload requests after upgrading to Elasticsearch 9.5.0. This may prevent [creating a snapshot](https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore/create-snapshots#manually-create-snapshot) and [repository analysis](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-repository-analyze).

  Amazon S3 and third-party storage products that are fully compatible with Amazon S3 are not impacted. Using storage which is not fully compatible with Amazon S3 with the `s3` repository type puts your snapshot data at risk. Review [S3-compatible services](docs-content://deploy-manage/tools/snapshot-and-restore/s3-repository.md#repository-s3-compatible-services) for further guidance about third-party S3-compatible services.

  If you are using an affected third-party storage product, seek a fix for this incompatibility with Amazon S3 from its supplier. As a temporary workaround, upgrade to at least Elasticsearch 9.6.1 or a 9.5.x version which is at least 9.5.8 and set [`s3.client.CLIENT_NAME.unsafely_omit_request_body_checksums`](https://www.elastic.co/docs/reference/elasticsearch/configuration-reference/s3-repository-settings#repository-s3-client-settings) to `true` for the affected client. Do not set the `AWS_REQUEST_CHECKSUM_CALCULATION` environment variable or the `-Daws.requestChecksumCalculation` system property as these have no effect from Elasticsearch 9.6.1 onwards and in 9.5.x versions starting at 9.5.8.


* A node that doesn't have the [cluster state encryption](/reference/elasticsearch/cluster-state-encryption-key.md) password (`cluster.state.encryption.active_password_id` and the matching `cluster.state.encryption.password.<id>`) can't save cluster state to disk once the cluster state encryption key exists. The elected master creates the key as soon as it has a password, even if no feature uses encryption. A node can be missing the password when, for example:

  * Secure settings are reloaded before every node's keystore has the password. `POST /_nodes/reload_secure_settings` reloads every node.
  * A node joins the cluster without the password.
  * A node's keystore is rewritten without the password and secure settings are then reloaded.

  Errors containing `cannot wrap PEK for disk` name the affected node. Cluster state updates that change cluster-wide metadata, such as cluster settings, snapshots, and SLM and ILM steps, can fail. If most master-eligible nodes are affected, the cluster has no elected master. No encryption keys are lost.

  To avoid this, follow [Configure the password on every node](/reference/elasticsearch/cluster-state-encryption-key.md#cluster-state-encryption-configure-password). To recover, follow [Recover a node that's missing the password](/reference/elasticsearch/cluster-state-encryption-key.md#cluster-state-encryption-recover-missing-password).

  This issue is fixed in 9.5.9 and 9.6.1. In those versions, {{es}} creates the key only after every master-eligible and data node has a password. After the key exists, a master-eligible or data node without a password can't join the cluster. If the cluster already has a key, configure the password on every master-eligible and data node before you upgrade.

* A `simple_pattern` tokenizer whose regex does not compile to a Deterministic Finite Automaton (DFA) fails to instantiate on 9.x with `java.lang.IllegalArgumentException: please determinize the incoming automaton first`. Indices whose analyzers reference such a tokenizer cannot open their shards on 9.x nodes, so during a rolling upgrade from 8.x their replicas fail to allocate on upgraded nodes, and once all nodes are on 9.x their primaries cannot open either. Simple regexes (e.g. `[a-z]+`, `foo|bar`) are unaffected; patterns such as `ab|ac` or `[0-9]{2}/[0-9]{2}/[0-9]{4}|[0-9]{4}-[0-9]{2}-[0-9]{2}` fail. The sibling `simple_pattern_split` tokenizer is not affected.

  This defect was introduced by the Lucene 10 upgrade in Elasticsearch 9.0.0 and is fixed in [#164859](https://github.com/elastic/elasticsearch/pull/164859), released in Elasticsearch v9.5.7, v9.6.1, and v9.7.0. We recommend upgrading directly to a fixed version.

  Refer to [#164857](https://github.com/elastic/elasticsearch/issues/164857) for further details.

* Boolean queries containing a `must`, `filter`, or `should` clause, along with a `must_not` clause, on fields with disabled indexing can return false-positive matches. This occurs when a DSL or ES|QL query selects Lucene's bulk-scoring path due to an iterator evaluation defect in Lucene ([apache/lucene#16450](https://github.com/apache/lucene/pull/16450)). [TSDB](https://www.elastic.co/docs/manage-data/data-store/data-streams/time-series-data-stream-tsds) and [columnar](https://www.elastic.co/docs/reference/elasticsearch/columnar) indices and data streams are affected, since they disable indexing on all fields by default.

  A [partial fix](https://github.com/elastic/elasticsearch/pull/155936) is included in 9.5.1, addressing `term` and `range` query paths, but missing the multi-value `terms` query. The full fix ([#156643](https://github.com/elastic/elasticsearch/pull/156643)). which upgrades Elasticsearch to Lucene 10.5.1 ([apache/lucene#16450](https://github.com/apache/lucene/pull/16450)), is included in 9.5.2.

* A bulk indexing operation which is being processed on the node holding the primary shard exactly when this node crosses the [indexing pressure limit](/reference/elasticsearch/configuration-reference/indexing-pressure-settings.md) can process some of the bulk items on the primary shard without replicating them, causing the contents of any replicas to diverge from those of the primary. The processed items can be intermittently returned by searches while the divergence persists, but these items were not acknowledged writes and may eventually be discarded. The divergence blocks shards from trimming their [translog](/reference/elasticsearch/index-settings/translog.md), consuming excessive disk space, and can also cause very long-running [recoveries](/reference/elasticsearch/configuration-reference/index-recovery-settings.md) that attempt to replay all operations starting from the ones that were not replicated.

  This defect was introduced in [#147151](https://github.com/elastic/elasticsearch/pull/147151), released in Elasticsearch v9.5.0, and is fixed in [#158235](https://github.com/elastic/elasticsearch/pull/158235), released in Elasticsearch v9.5.3. We recommend all users of earlier versions in the 9.5 series to upgrade to at least v9.5.3 as soon as possible.

  Refer to [#158212](https://github.com/elastic/elasticsearch/issues/158212) for further details, including information about determining whether your cluster has been affected by this issue and our recommended workarounds should any be needed.

* Shards can fail to allocate after an upgrade when an index template or index sets [`index.merge.scheduler.max_merge_count`](/reference/elasticsearch/index-settings/merge.md#index-merge-scheduler-max-merge-count) to a value lower than half the number of processors on the node and does not set `index.merge.scheduler.max_thread_count`. In 9.4.0, the default for `max_thread_count` changed to half the number of processors on the node, so it can now exceed `max_merge_count`. The shard fails to open with `maxThreadCount (= <max_thread_count>) should be <= maxMergeCount (= <max_merge_count>)`.

  This issue is fixed in [#155693](https://github.com/elastic/elasticsearch/pull/155693), released in {{es}} 9.5.1. To avoid the issue on an affected version, remove `max_merge_count` from your index templates and indices, or set `max_thread_count` explicitly to a value that is less than or equal to `max_merge_count`.

  Refer to [#155678](https://github.com/elastic/elasticsearch/issues/155678) for further details.

* In a `bool` query, a `term` filter on a value that is missing from a segment, but sorts between values that are present, no longer lets {{es}} skip the other required clauses for that segment. A sibling clause that is expensive to evaluate, such as a `query_string` or `wildcard` query with a leading wildcard, still builds its scorer, which scans the segment's terms dictionary, even though the `term` filter cannot match. Searches of this shape that were fast in 8.19 can be significantly slower. As a workaround, replace the `term` filter with a [`terms`](/reference/query-languages/query-dsl/query-dsl-terms-query.md) query that has a single value, for example `{ "terms": { "type": [ "error" ] } }` instead of `{ "term": { "type": "error" } }`. The `terms` query skips the segment as it did in 8.19. This defect was introduced by the Lucene 10 upgrade in Elasticsearch 9.0.0.

  Refer to [#167875](https://github.com/elastic/elasticsearch/issues/167875) for further details.

* On `dense_vector` fields with no `index_options`, the HNSW graph is built with `ef_construction` set to 16 instead of the documented default of 100. A lower `ef_construction` builds a lower quality graph, which can reduce recall at a given `num_candidates`. This affects {{es}} 9.3.0 through 9.5.8 and 9.6.0. Segments written or merged on a version with the fix use the correct value. The following fields are affected:

  * Fields with `element_type: bit`.
  * Fields with `element_type: bfloat16` in indices created on {{es}} 9.3.0 through 9.3.2. In indices created on 9.3.3 or later, `bfloat16` fields get default `index_options` and aren't affected.

  This issue is fixed in [#169433](https://github.com/elastic/elasticsearch/pull/169433), released in {{es}} 9.5.9, 9.6.1, and 9.7.0. To avoid the issue on an affected version, set `index_options` explicitly, for example `"index_options": { "type": "hnsw" }`, and reindex existing data.

## 9.4.10 [elasticsearch-9.4.10-known-issues]

* Clusters that use the `azure` repository type can, under certain conditions, store snapshot data incorrectly even though snapshot creation reports success. The problem might only surface when you [restore from a snapshot](https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore/restore-snapshot), causing the restore to fail. Other repository types are not affected.

  This issue is fixed in [#170434](https://github.com/elastic/elasticsearch/pull/170434) and [#170447](https://github.com/elastic/elasticsearch/pull/170447), released in {{es}} 9.5.9. If you cannot immediately upgrade, set `thread_pool.repository_azure.max: 1` in `elasticsearch.yml` and restart every node. Upgrading or setting `thread_pool.repository_azure.max: 1` stops new corrupt uploads but does not repair snapshots that were already written incorrectly. Use the [verify repository integrity API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-repository-verify-integrity) with `?verify_blob_contents=true` to determine if your repository is affected.

## 9.4.9 [elasticsearch-9.4.9-known-issues]

* Clusters that use the `azure` repository type can, under certain conditions, store snapshot data incorrectly even though snapshot creation reports success. The problem might only surface when you [restore from a snapshot](https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore/restore-snapshot), causing the restore to fail. Other repository types are not affected.

  This issue is fixed in [#170434](https://github.com/elastic/elasticsearch/pull/170434) and [#170447](https://github.com/elastic/elasticsearch/pull/170447), released in {{es}} 9.5.9. If you cannot immediately upgrade, set `thread_pool.repository_azure.max: 1` in `elasticsearch.yml` and restart every node. Upgrading or setting `thread_pool.repository_azure.max: 1` stops new corrupt uploads but does not repair snapshots that were already written incorrectly. Use the [verify repository integrity API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-repository-verify-integrity) with `?verify_blob_contents=true` to determine if your repository is affected.

## 9.4.8 [elasticsearch-9.4.8-known-issues]

* Clusters that use the `azure` repository type can, under certain conditions, store snapshot data incorrectly even though snapshot creation reports success. The problem might only surface when you [restore from a snapshot](https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore/restore-snapshot), causing the restore to fail. Other repository types are not affected.

  This issue is fixed in [#170434](https://github.com/elastic/elasticsearch/pull/170434) and [#170447](https://github.com/elastic/elasticsearch/pull/170447), released in {{es}} 9.5.9. If you cannot immediately upgrade, set `thread_pool.repository_azure.max: 1` in `elasticsearch.yml` and restart every node. Upgrading or setting `thread_pool.repository_azure.max: 1` stops new corrupt uploads but does not repair snapshots that were already written incorrectly. Use the [verify repository integrity API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-repository-verify-integrity) with `?verify_blob_contents=true` to determine if your repository is affected.

## 9.4.7 [elasticsearch-9.4.7-known-issues]

* Clusters that use the `azure` repository type can, under certain conditions, store snapshot data incorrectly even though snapshot creation reports success. The problem might only surface when you [restore from a snapshot](https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore/restore-snapshot), causing the restore to fail. Other repository types are not affected.

  This issue is fixed in [#170434](https://github.com/elastic/elasticsearch/pull/170434) and [#170447](https://github.com/elastic/elasticsearch/pull/170447), released in {{es}} 9.5.9. If you cannot immediately upgrade, set `thread_pool.repository_azure.max: 1` in `elasticsearch.yml` and restart every node. Upgrading or setting `thread_pool.repository_azure.max: 1` stops new corrupt uploads but does not repair snapshots that were already written incorrectly. Use the [verify repository integrity API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-repository-verify-integrity) with `?verify_blob_contents=true` to determine if your repository is affected.

## 9.4.0 [elasticsearch-9.4.0-known-issues]

* Shards can fail to allocate after an upgrade to {{es}} 9.4.0 through 9.4.4 when an index template or index sets [`index.merge.scheduler.max_merge_count`](/reference/elasticsearch/index-settings/merge.md#index-merge-scheduler-max-merge-count) to a value lower than half the number of processors on the node and does not set `index.merge.scheduler.max_thread_count`. In 9.4.0, the default for `max_thread_count` changed to half the number of processors on the node, so it can now exceed `max_merge_count`. The shard fails to open with `maxThreadCount (= <max_thread_count>) should be <= maxMergeCount (= <max_merge_count>)`.

  This issue is fixed in [#155693](https://github.com/elastic/elasticsearch/pull/155693), released in {{es}} 9.4.5. To avoid the issue on an affected version, remove `max_merge_count` from your index templates and indices, or set `max_thread_count` explicitly to a value that is less than or equal to `max_merge_count`.

  Refer to [#155678](https://github.com/elastic/elasticsearch/issues/155678) for further details.

* In a `bool` query, a `term` filter on a value that is missing from a segment, but sorts between values that are present, no longer lets {{es}} skip the other required clauses for that segment. A sibling clause that is expensive to evaluate, such as a `query_string` or `wildcard` query with a leading wildcard, still builds its scorer, which scans the segment's terms dictionary, even though the `term` filter cannot match. Searches of this shape that were fast in 8.19 can be significantly slower. As a workaround, replace the `term` filter with a [`terms`](/reference/query-languages/query-dsl/query-dsl-terms-query.md) query that has a single value, for example `{ "terms": { "type": [ "error" ] } }` instead of `{ "term": { "type": "error" } }`. The `terms` query skips the segment as it did in 8.19. This defect was introduced by the Lucene 10 upgrade in Elasticsearch 9.0.0.

  Refer to [#167875](https://github.com/elastic/elasticsearch/issues/167875) for further details.

* On `dense_vector` fields with no `index_options`, the HNSW graph is built with `ef_construction` set to 16 instead of the documented default of 100. A lower `ef_construction` builds a lower quality graph, which can reduce recall at a given `num_candidates`. This affects {{es}} 9.3.0 through 9.5.8 and 9.6.0. Segments written or merged on a version with the fix use the correct value. The following fields are affected:

  * Fields with `element_type: bit`.
  * Fields with `element_type: bfloat16` in indices created on {{es}} 9.3.0 through 9.3.2. In indices created on 9.3.3 or later, `bfloat16` fields get default `index_options` and aren't affected.

  This issue is fixed in [#169433](https://github.com/elastic/elasticsearch/pull/169433), released in {{es}} 9.5.9, 9.6.1, and 9.7.0. To avoid the issue on an affected version, set `index_options` explicitly, for example `"index_options": { "type": "hnsw" }`, and reindex existing data.

## 9.3.6 [elasticsearch-9.3.6-known-issues]

* A `simple_pattern` tokenizer whose regex does not compile to a Deterministic Finite Automaton (DFA) fails to instantiate on 9.x with `java.lang.IllegalArgumentException: please determinize the incoming automaton first`. Indices whose analyzers reference such a tokenizer cannot open their shards on 9.x nodes, so during a rolling upgrade from 8.x their replicas fail to allocate on upgraded nodes, and once all nodes are on 9.x their primaries cannot open either. Simple regexes (e.g. `[a-z]+`, `foo|bar`) are unaffected; patterns such as `ab|ac` or `[0-9]{2}/[0-9]{2}/[0-9]{4}|[0-9]{4}-[0-9]{2}-[0-9]{2}` fail. The sibling `simple_pattern_split` tokenizer is not affected.

  This defect was introduced by the Lucene 10 upgrade in Elasticsearch 9.0.0 and is fixed in [#164859](https://github.com/elastic/elasticsearch/pull/164859), released in Elasticsearch v9.5.7, v9.6.1, and v9.7.0. We recommend upgrading directly to a fixed version.

  Refer to [#164857](https://github.com/elastic/elasticsearch/issues/164857) for further details.

* The [create trained model API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-ml-put-trained-model) enforces overly restrictive input limits that may reject valid requests. Version 9.3.6 introduced caps on `description`, `tags`, `prefix_strings.ingest_prefix`, `prefix_strings.search_prefix`, `input.field_names`, `default_field_map` and `metadata`. These limits are too low for some existing use cases.

  The [fix](https://github.com/elastic/elasticsearch/pull/152000) is included in 9.3.7.

* In a `bool` query, a `term` filter on a value that is missing from a segment, but sorts between values that are present, no longer lets {{es}} skip the other required clauses for that segment. A sibling clause that is expensive to evaluate, such as a `query_string` or `wildcard` query with a leading wildcard, still builds its scorer, which scans the segment's terms dictionary, even though the `term` filter cannot match. Searches of this shape that were fast in 8.19 can be significantly slower. As a workaround, replace the `term` filter with a [`terms`](/reference/query-languages/query-dsl/query-dsl-terms-query.md) query that has a single value, for example `{ "terms": { "type": [ "error" ] } }` instead of `{ "term": { "type": "error" } }`. The `terms` query skips the segment as it did in 8.19. This defect was introduced by the Lucene 10 upgrade in Elasticsearch 9.0.0.

  Refer to [#167875](https://github.com/elastic/elasticsearch/issues/167875) for further details.

* On `dense_vector` fields with no `index_options`, the HNSW graph is built with `ef_construction` set to 16 instead of the documented default of 100. A lower `ef_construction` builds a lower quality graph, which can reduce recall at a given `num_candidates`. This affects {{es}} 9.3.0 through 9.5.8 and 9.6.0. Segments written or merged on a version with the fix use the correct value. The following fields are affected:

  * Fields with `element_type: bit`.
  * Fields with `element_type: bfloat16` in indices created on {{es}} 9.3.0 through 9.3.2. In indices created on 9.3.3 or later, `bfloat16` fields get default `index_options` and aren't affected.

  This issue is fixed in [#169433](https://github.com/elastic/elasticsearch/pull/169433), released in {{es}} 9.5.9, 9.6.1, and 9.7.0. To avoid the issue on an affected version, set `index_options` explicitly, for example `"index_options": { "type": "hnsw" }`, and reindex existing data.

## 9.3.3 [elasticsearch-9.3.3-known-issues]

* A `simple_pattern` tokenizer whose regex does not compile to a Deterministic Finite Automaton (DFA) fails to instantiate on 9.x with `java.lang.IllegalArgumentException: please determinize the incoming automaton first`. Indices whose analyzers reference such a tokenizer cannot open their shards on 9.x nodes, so during a rolling upgrade from 8.x their replicas fail to allocate on upgraded nodes, and once all nodes are on 9.x their primaries cannot open either. Simple regexes (e.g. `[a-z]+`, `foo|bar`) are unaffected; patterns such as `ab|ac` or `[0-9]{2}/[0-9]{2}/[0-9]{4}|[0-9]{4}-[0-9]{2}-[0-9]{2}` fail. The sibling `simple_pattern_split` tokenizer is not affected.

  This defect was introduced by the Lucene 10 upgrade in Elasticsearch 9.0.0 and is fixed in [#164859](https://github.com/elastic/elasticsearch/pull/164859), released in Elasticsearch v9.5.7, v9.6.1, and v9.7.0. We recommend upgrading directly to a fixed version.

  Refer to [#164857](https://github.com/elastic/elasticsearch/issues/164857) for further details.

* GCS repository operations fail when using Application Default Credentials (ADC). A [change](https://github.com/elastic/elasticsearch/pull/144519) in 9.3.3 caused `NotEntitledException` to no longer extend `AccessControlException`. The Google auth library's `DefaultCredentialsProvider` catches `AccessControlException` when checking credential file paths via `File.isFile()`, so the exception now propagates instead of falling through to the GCE metadata server.

  The [fix](https://github.com/elastic/elasticsearch/pull/145626) is included in 9.3.4.

  As a workaround, patch the `repository-gcs` entitlement policy to allow reading the gcloud credential path. Create a file called `${ES_CONF_PATH}/jvm_options/workaround-gcsadc.options` and add the following line:

    ```
    -Des.entitlements.policy.repository-gcs=dmVyc2lvbnM6CiAgLSA5LjMuMwpwb2xpY3k6CiAgQUxMLVVOTkFNRUQ6CiAgICAtIHNldF9odHRwc19jb25uZWN0aW9uX3Byb3BlcnRpZXMKICAgIC0gb3V0Ym91bmRfbmV0d29yawogICAgLSBmaWxlczoKICAgICAgICAtIHJlbGF0aXZlX3BhdGg6ICIuY29uZmlnL2djbG91ZCIKICAgICAgICAgIHJlbGF0aXZlX3RvOiBob21lCiAgICAgICAgICBtb2RlOiByZWFkCg==
    ```

* In a `bool` query, a `term` filter on a value that is missing from a segment, but sorts between values that are present, no longer lets {{es}} skip the other required clauses for that segment. A sibling clause that is expensive to evaluate, such as a `query_string` or `wildcard` query with a leading wildcard, still builds its scorer, which scans the segment's terms dictionary, even though the `term` filter cannot match. Searches of this shape that were fast in 8.19 can be significantly slower. As a workaround, replace the `term` filter with a [`terms`](/reference/query-languages/query-dsl/query-dsl-terms-query.md) query that has a single value, for example `{ "terms": { "type": [ "error" ] } }` instead of `{ "term": { "type": "error" } }`. The `terms` query skips the segment as it did in 8.19. This defect was introduced by the Lucene 10 upgrade in Elasticsearch 9.0.0.

  Refer to [#167875](https://github.com/elastic/elasticsearch/issues/167875) for further details.

* On `dense_vector` fields with no `index_options`, the HNSW graph is built with `ef_construction` set to 16 instead of the documented default of 100. A lower `ef_construction` builds a lower quality graph, which can reduce recall at a given `num_candidates`. This affects {{es}} 9.3.0 through 9.5.8 and 9.6.0. Segments written or merged on a version with the fix use the correct value. The following fields are affected:

  * Fields with `element_type: bit`.
  * Fields with `element_type: bfloat16` in indices created on {{es}} 9.3.0 through 9.3.2. In indices created on 9.3.3 or later, `bfloat16` fields get default `index_options` and aren't affected.

  This issue is fixed in [#169433](https://github.com/elastic/elasticsearch/pull/169433), released in {{es}} 9.5.9, 9.6.1, and 9.7.0. To avoid the issue on an affected version, set `index_options` explicitly, for example `"index_options": { "type": "hnsw" }`, and reindex existing data.

## 9.3.1 [elasticsearch-9.3.1-known-issues]

* A `simple_pattern` tokenizer whose regex does not compile to a Deterministic Finite Automaton (DFA) fails to instantiate on 9.x with `java.lang.IllegalArgumentException: please determinize the incoming automaton first`. Indices whose analyzers reference such a tokenizer cannot open their shards on 9.x nodes, so during a rolling upgrade from 8.x their replicas fail to allocate on upgraded nodes, and once all nodes are on 9.x their primaries cannot open either. Simple regexes (e.g. `[a-z]+`, `foo|bar`) are unaffected; patterns such as `ab|ac` or `[0-9]{2}/[0-9]{2}/[0-9]{4}|[0-9]{4}-[0-9]{2}-[0-9]{2}` fail. The sibling `simple_pattern_split` tokenizer is not affected.

  This defect was introduced by the Lucene 10 upgrade in Elasticsearch 9.0.0 and is fixed in [#164859](https://github.com/elastic/elasticsearch/pull/164859), released in Elasticsearch v9.5.7, v9.6.1, and v9.7.0. We recommend upgrading directly to a fixed version.

  Refer to [#164857](https://github.com/elastic/elasticsearch/issues/164857) for further details.

* On multi-node clusters where one or more nodes do not have a GPU, the GPU stats collection for `_xpack/usage` triggers repeated WARN-level log messages from `OutboundHandler`:

  ```
  [WARN ][o.e.t.OutboundHandler] failed to serialize outbound message [org.elasticsearch.xpack.gpu.NodeGpuStatsResponse@...] java.lang.IllegalStateException: Negative longs unsupported, use writeLong or writeZLong for negative numbers [-1]
  ```

  The GPU stats for affected nodes are not collected, but all other `_xpack/usage` features continue to work normally. Single-node clusters are not affected because the response does not need to be serialized over the network.

  To mitigate the log flooding, temporarily raise the log level for `OutboundHandler` to `ERROR`:

  ```
  PUT /_cluster/settings
  {
    "persistent": {
      "logger.org.elasticsearch.transport.OutboundHandler": "ERROR"
    }
  }
  ```

  This bug is fixed in version 9.3.2.

* In a `bool` query, a `term` filter on a value that is missing from a segment, but sorts between values that are present, no longer lets {{es}} skip the other required clauses for that segment. A sibling clause that is expensive to evaluate, such as a `query_string` or `wildcard` query with a leading wildcard, still builds its scorer, which scans the segment's terms dictionary, even though the `term` filter cannot match. Searches of this shape that were fast in 8.19 can be significantly slower. As a workaround, replace the `term` filter with a [`terms`](/reference/query-languages/query-dsl/query-dsl-terms-query.md) query that has a single value, for example `{ "terms": { "type": [ "error" ] } }` instead of `{ "term": { "type": "error" } }`. The `terms` query skips the segment as it did in 8.19. This defect was introduced by the Lucene 10 upgrade in Elasticsearch 9.0.0.

  Refer to [#167875](https://github.com/elastic/elasticsearch/issues/167875) for further details.

* On `dense_vector` fields with no `index_options`, the HNSW graph is built with `ef_construction` set to 16 instead of the documented default of 100. A lower `ef_construction` builds a lower quality graph, which can reduce recall at a given `num_candidates`. This affects {{es}} 9.3.0 through 9.5.8 and 9.6.0. Segments written or merged on a version with the fix use the correct value. The following fields are affected:

  * Fields with `element_type: bit`.
  * Fields with `element_type: bfloat16` in indices created on {{es}} 9.3.0 through 9.3.2. In indices created on 9.3.3 or later, `bfloat16` fields get default `index_options` and aren't affected.

  This issue is fixed in [#169433](https://github.com/elastic/elasticsearch/pull/169433), released in {{es}} 9.5.9, 9.6.1, and 9.7.0. To avoid the issue on an affected version, set `index_options` explicitly, for example `"index_options": { "type": "hnsw" }`, and reindex existing data.

## 9.3.0 [elasticsearch-9.3.0-known-issues]

* On `dense_vector` fields with no `index_options`, the HNSW graph is built with `ef_construction` set to 16 instead of the documented default of 100. A lower `ef_construction` builds a lower quality graph, which can reduce recall at a given `num_candidates`. This affects {{es}} 9.3.0 through 9.5.8 and 9.6.0. Segments written or merged on a version with the fix use the correct value. The following fields are affected:

  * Fields with `element_type: bit`.
  * Fields with `element_type: bfloat16` in indices created on {{es}} 9.3.0 through 9.3.2. In indices created on 9.3.3 or later, `bfloat16` fields get default `index_options` and aren't affected.

  This issue is fixed in [#169433](https://github.com/elastic/elasticsearch/pull/169433), released in {{es}} 9.5.9, 9.6.1, and 9.7.0. To avoid the issue on an affected version, set `index_options` explicitly, for example `"index_options": { "type": "hnsw" }`, and reindex existing data.

## 9.2.8 [elasticsearch-9.2.8-known-issues]

* A `simple_pattern` tokenizer whose regex does not compile to a Deterministic Finite Automaton (DFA) fails to instantiate on 9.x with `java.lang.IllegalArgumentException: please determinize the incoming automaton first`. Indices whose analyzers reference such a tokenizer cannot open their shards on 9.x nodes, so during a rolling upgrade from 8.x their replicas fail to allocate on upgraded nodes, and once all nodes are on 9.x their primaries cannot open either. Simple regexes (e.g. `[a-z]+`, `foo|bar`) are unaffected; patterns such as `ab|ac` or `[0-9]{2}/[0-9]{2}/[0-9]{4}|[0-9]{4}-[0-9]{2}-[0-9]{2}` fail. The sibling `simple_pattern_split` tokenizer is not affected.

  This defect was introduced by the Lucene 10 upgrade in Elasticsearch 9.0.0 and is fixed in [#164859](https://github.com/elastic/elasticsearch/pull/164859), released in Elasticsearch v9.5.7, v9.6.1, and v9.7.0. We recommend upgrading directly to a fixed version.

  Refer to [#164857](https://github.com/elastic/elasticsearch/issues/164857) for further details.

* GCS repository operations fail when using Application Default Credentials (ADC). A [change](https://github.com/elastic/elasticsearch/pull/144519) in 9.2.8 caused `NotEntitledException` to no longer extend `AccessControlException`. The Google auth library's `DefaultCredentialsProvider` catches `AccessControlException` when checking credential file paths via `File.isFile()`, so the exception now propagates instead of falling through to the GCE metadata server.

  The [fix](https://github.com/elastic/elasticsearch/pull/145626) is included in 9.2.9.

  As a workaround, patch the `repository-gcs` entitlement policy to allow reading the gcloud credential path. Create a file called `${ES_CONF_PATH}/jvm_options/workaround-gcsadc.options` and add the following line:

    ```
    -Des.entitlements.policy.repository-gcs=dmVyc2lvbnM6CiAgLSA5LjIuOApwb2xpY3k6CiAgQUxMLVVOTkFNRUQ6CiAgICAtIHNldF9odHRwc19jb25uZWN0aW9uX3Byb3BlcnRpZXMKICAgIC0gb3V0Ym91bmRfbmV0d29yawogICAgLSBmaWxlczoKICAgICAgICAtIHJlbGF0aXZlX3BhdGg6ICIuY29uZmlnL2djbG91ZCIKICAgICAgICAgIHJlbGF0aXZlX3RvOiBob21lCiAgICAgICAgICBtb2RlOiByZWFkCg==
    ```

* In a `bool` query, a `term` filter on a value that is missing from a segment, but sorts between values that are present, no longer lets {{es}} skip the other required clauses for that segment. A sibling clause that is expensive to evaluate, such as a `query_string` or `wildcard` query with a leading wildcard, still builds its scorer, which scans the segment's terms dictionary, even though the `term` filter cannot match. Searches of this shape that were fast in 8.19 can be significantly slower. As a workaround, replace the `term` filter with a [`terms`](/reference/query-languages/query-dsl/query-dsl-terms-query.md) query that has a single value, for example `{ "terms": { "type": [ "error" ] } }` instead of `{ "term": { "type": "error" } }`. The `terms` query skips the segment as it did in 8.19. This defect was introduced by the Lucene 10 upgrade in Elasticsearch 9.0.0.

  Refer to [#167875](https://github.com/elastic/elasticsearch/issues/167875) for further details.

## 9.2.4 [elasticsearch-9.2.4-known-issues]

* A `simple_pattern` tokenizer whose regex does not compile to a Deterministic Finite Automaton (DFA) fails to instantiate on 9.x with `java.lang.IllegalArgumentException: please determinize the incoming automaton first`. Indices whose analyzers reference such a tokenizer cannot open their shards on 9.x nodes, so during a rolling upgrade from 8.x their replicas fail to allocate on upgraded nodes, and once all nodes are on 9.x their primaries cannot open either. Simple regexes (e.g. `[a-z]+`, `foo|bar`) are unaffected; patterns such as `ab|ac` or `[0-9]{2}/[0-9]{2}/[0-9]{4}|[0-9]{4}-[0-9]{2}-[0-9]{2}` fail. The sibling `simple_pattern_split` tokenizer is not affected.

  This defect was introduced by the Lucene 10 upgrade in Elasticsearch 9.0.0 and is fixed in [#164859](https://github.com/elastic/elasticsearch/pull/164859), released in Elasticsearch v9.5.7, v9.6.1, and v9.7.0. We recommend upgrading directly to a fixed version.

  Refer to [#164857](https://github.com/elastic/elasticsearch/issues/164857) for further details.

* Upgrading from 9.1.10 to 9.2.4 may cause the following error:

  ```
  fatal exception while booting Elasticsearch org.elasticsearch.ElasticsearchException: failed to load metadata at org.elasticsearch.gateway.GatewayMetaState.start(GatewayMetaState.java:119) ~[elasticsearch-9.2.4.jar:?] at [..] Caused by: org.elasticsearch.gateway.CorruptStateException: org.elasticsearch.xcontent.XContentParseException: [-1:107032] [node_shutdown] failed to parse field [nodes]
  ...
  org.elasticsearch.xcontent.XContentParseException: [-1:107008] [node_shutdown_info] unknown field [shutdown_started_millis] did you mean [shutdown_startedmillis]
  ```

  This bug is addressed in version 9.2.5.

* In a `bool` query, a `term` filter on a value that is missing from a segment, but sorts between values that are present, no longer lets {{es}} skip the other required clauses for that segment. A sibling clause that is expensive to evaluate, such as a `query_string` or `wildcard` query with a leading wildcard, still builds its scorer, which scans the segment's terms dictionary, even though the `term` filter cannot match. Searches of this shape that were fast in 8.19 can be significantly slower. As a workaround, replace the `term` filter with a [`terms`](/reference/query-languages/query-dsl/query-dsl-terms-query.md) query that has a single value, for example `{ "terms": { "type": [ "error" ] } }` instead of `{ "term": { "type": "error" } }`. The `terms` query skips the segment as it did in 8.19. This defect was introduced by the Lucene 10 upgrade in Elasticsearch 9.0.0.

  Refer to [#167875](https://github.com/elastic/elasticsearch/issues/167875) for further details.

## 9.2.0 [elasticsearch-9.2.0-known-issues]

* A `simple_pattern` tokenizer whose regex does not compile to a Deterministic Finite Automaton (DFA) fails to instantiate on 9.x with `java.lang.IllegalArgumentException: please determinize the incoming automaton first`. Indices whose analyzers reference such a tokenizer cannot open their shards on 9.x nodes, so during a rolling upgrade from 8.x their replicas fail to allocate on upgraded nodes, and once all nodes are on 9.x their primaries cannot open either. Simple regexes (e.g. `[a-z]+`, `foo|bar`) are unaffected; patterns such as `ab|ac` or `[0-9]{2}/[0-9]{2}/[0-9]{4}|[0-9]{4}-[0-9]{2}-[0-9]{2}` fail. The sibling `simple_pattern_split` tokenizer is not affected.

  This defect was introduced by the Lucene 10 upgrade in Elasticsearch 9.0.0 and is fixed in [#164859](https://github.com/elastic/elasticsearch/pull/164859), released in Elasticsearch v9.5.7, v9.6.1, and v9.7.0. We recommend upgrading directly to a fixed version.

  Refer to [#164857](https://github.com/elastic/elasticsearch/issues/164857) for further details.

* The `bbq_disk` index format, licensed under the [Enterprise subscription tier](https://www.elastic.co/subscriptions) was introduced in 9.2.0 without appropriate license enforcement. This allowed users to create and use `bbq_disk` indices without an Enterprise license. This will be addressed in version 9.3.0. Upon upgrading to 9.3+ indices created on 9.2 will still be available for updates and queries, but new indices created on 9.3+ will require an Enterprise license.

  This will be addressed in version 9.3.0.

* In a `bool` query, a `term` filter on a value that is missing from a segment, but sorts between values that are present, no longer lets {{es}} skip the other required clauses for that segment. A sibling clause that is expensive to evaluate, such as a `query_string` or `wildcard` query with a leading wildcard, still builds its scorer, which scans the segment's terms dictionary, even though the `term` filter cannot match. Searches of this shape that were fast in 8.19 can be significantly slower. As a workaround, replace the `term` filter with a [`terms`](/reference/query-languages/query-dsl/query-dsl-terms-query.md) query that has a single value, for example `{ "terms": { "type": [ "error" ] } }` instead of `{ "term": { "type": "error" } }`. The `terms` query skips the segment as it did in 8.19. This defect was introduced by the Lucene 10 upgrade in Elasticsearch 9.0.0.

  Refer to [#167875](https://github.com/elastic/elasticsearch/issues/167875) for further details.

## 9.1.1 [elasticsearch-9.1.1-known-issues]

* A `simple_pattern` tokenizer whose regex does not compile to a Deterministic Finite Automaton (DFA) fails to instantiate on 9.x with `java.lang.IllegalArgumentException: please determinize the incoming automaton first`. Indices whose analyzers reference such a tokenizer cannot open their shards on 9.x nodes, so during a rolling upgrade from 8.x their replicas fail to allocate on upgraded nodes, and once all nodes are on 9.x their primaries cannot open either. Simple regexes (e.g. `[a-z]+`, `foo|bar`) are unaffected; patterns such as `ab|ac` or `[0-9]{2}/[0-9]{2}/[0-9]{4}|[0-9]{4}-[0-9]{2}-[0-9]{2}` fail. The sibling `simple_pattern_split` tokenizer is not affected.

  This defect was introduced by the Lucene 10 upgrade in Elasticsearch 9.0.0 and is fixed in [#164859](https://github.com/elastic/elasticsearch/pull/164859), released in Elasticsearch v9.5.7, v9.6.1, and v9.7.0. We recommend upgrading directly to a fixed version.

  Refer to [#164857](https://github.com/elastic/elasticsearch/issues/164857) for further details.

* An [optimization](https://github.com/elastic/elasticsearch/pull/125403) introduced in 9.1.0 contains a [bug](https://github.com/elastic/elasticsearch/pull/132597) that causes merges to fail for shrunk TSDB and LogsDB indices.

  Possible *temporary* workarounds include:
  * Configure the ILM policy to not perform force merges after shrinking TSDB or LogsDB indices.
  * Add `-Dorg.elasticsearch.index.codec.tsdb.es819.ES819TSDBDocValuesConsumer.enableOptimizedMerge=false` as a Java system property to all data nodes in the cluster and perform a rolling restart.
    * *Important:* Remove this property when upgrading to the fixed version to re-enable merge optimization. Otherwise, merges will be slower.

The bug is addressed in version 9.1.2.

* In a `bool` query, a `term` filter on a value that is missing from a segment, but sorts between values that are present, no longer lets {{es}} skip the other required clauses for that segment. A sibling clause that is expensive to evaluate, such as a `query_string` or `wildcard` query with a leading wildcard, still builds its scorer, which scans the segment's terms dictionary, even though the `term` filter cannot match. Searches of this shape that were fast in 8.19 can be significantly slower. As a workaround, replace the `term` filter with a [`terms`](/reference/query-languages/query-dsl/query-dsl-terms-query.md) query that has a single value, for example `{ "terms": { "type": [ "error" ] } }` instead of `{ "term": { "type": "error" } }`. The `terms` query skips the segment as it did in 8.19. This defect was introduced by the Lucene 10 upgrade in Elasticsearch 9.0.0.

  Refer to [#167875](https://github.com/elastic/elasticsearch/issues/167875) for further details.

## 9.1.0 [elasticsearch-9.1.0-known-issues]

* A `simple_pattern` tokenizer whose regex does not compile to a Deterministic Finite Automaton (DFA) fails to instantiate on 9.x with `java.lang.IllegalArgumentException: please determinize the incoming automaton first`. Indices whose analyzers reference such a tokenizer cannot open their shards on 9.x nodes, so during a rolling upgrade from 8.x their replicas fail to allocate on upgraded nodes, and once all nodes are on 9.x their primaries cannot open either. Simple regexes (e.g. `[a-z]+`, `foo|bar`) are unaffected; patterns such as `ab|ac` or `[0-9]{2}/[0-9]{2}/[0-9]{4}|[0-9]{4}-[0-9]{2}-[0-9]{2}` fail. The sibling `simple_pattern_split` tokenizer is not affected.

  This defect was introduced by the Lucene 10 upgrade in Elasticsearch 9.0.0 and is fixed in [#164859](https://github.com/elastic/elasticsearch/pull/164859), released in Elasticsearch v9.5.7, v9.6.1, and v9.7.0. We recommend upgrading directly to a fixed version.

  Refer to [#164857](https://github.com/elastic/elasticsearch/issues/164857) for further details.

* An [optimization](https://github.com/elastic/elasticsearch/pull/125403) introduced in 9.1.0 contains a [bug](https://github.com/elastic/elasticsearch/pull/132597) that causes merges to fail for shrunk TSDB and LogsDB indices.

  Possible *temporary* workarounds include:
  * Configure the ILM policy to not perform force merges after shrinking TSDB or LogsDB indices.
  * Add `-Dorg.elasticsearch.index.codec.tsdb.es819.ES819TSDBDocValuesConsumer.enableOptimizedMerge=false` as a Java system property to all data nodes in the cluster and perform a rolling restart.
    * *Important:* Remove this property when upgrading to the fixed version to re-enable merge optimization. Otherwise, merges will be slower.

The bug is addressed in version 9.1.2.

* The `-Dvector.rescoring.directio` JVM option is enabled (set to `true`) by default. When used with `bbq_hnsw` type vector indices, this can cause significant search performance degradation; particularly when enough memory is available to hold all vector data. In some cases, kNN search latency can increase by as much as 10x. To mitigate this, set the JVM option `-Dvector.rescoring.directio=false` on all search nodes and restart them. This option can be removed in 9.1.1.

**How do I know if my index vector type is `bbq_hnsw`?**

* Prior to 9.1, the vector type had to be explicitly set to `bbq_hnsw`. Starting with 9.1, `bbq_hnsw` is the default vector type for dense vectors with more than 384 dimensions in new indices, unless another type is specified.

* In a `bool` query, a `term` filter on a value that is missing from a segment, but sorts between values that are present, no longer lets {{es}} skip the other required clauses for that segment. A sibling clause that is expensive to evaluate, such as a `query_string` or `wildcard` query with a leading wildcard, still builds its scorer, which scans the segment's terms dictionary, even though the `term` filter cannot match. Searches of this shape that were fast in 8.19 can be significantly slower. As a workaround, replace the `term` filter with a [`terms`](/reference/query-languages/query-dsl/query-dsl-terms-query.md) query that has a single value, for example `{ "terms": { "type": [ "error" ] } }` instead of `{ "term": { "type": "error" } }`. The `terms` query skips the segment as it did in 8.19. This defect was introduced by the Lucene 10 upgrade in Elasticsearch 9.0.0.

  Refer to [#167875](https://github.com/elastic/elasticsearch/issues/167875) for further details.

## 9.0.3 [elasticsearch-9.0.3-known-issues]

* A `simple_pattern` tokenizer whose regex does not compile to a Deterministic Finite Automaton (DFA) fails to instantiate on 9.x with `java.lang.IllegalArgumentException: please determinize the incoming automaton first`. Indices whose analyzers reference such a tokenizer cannot open their shards on 9.x nodes, so during a rolling upgrade from 8.x their replicas fail to allocate on upgraded nodes, and once all nodes are on 9.x their primaries cannot open either. Simple regexes (e.g. `[a-z]+`, `foo|bar`) are unaffected; patterns such as `ab|ac` or `[0-9]{2}/[0-9]{2}/[0-9]{4}|[0-9]{4}-[0-9]{2}-[0-9]{2}` fail. The sibling `simple_pattern_split` tokenizer is not affected.

  This defect was introduced by the Lucene 10 upgrade in Elasticsearch 9.0.0 and is fixed in [#164859](https://github.com/elastic/elasticsearch/pull/164859), released in Elasticsearch v9.5.7, v9.6.1, and v9.7.0. We recommend upgrading directly to a fixed version.

  Refer to [#164857](https://github.com/elastic/elasticsearch/issues/164857) for further details.

* A bug in the merge scheduler in Elasticsearch 9.0.3 may prevent shards from closing when there isn’t enough disk space to complete a merge. As a result, operations such as closing or relocating an index may hang until sufficient disk space becomes available.
To mitigate this issue, the disk space checker is disabled by default in 9.0.3 by setting `indices.merge.disk.check_interval` to `0` seconds. Manually enabling this setting is not recommended.

  This issue is planned to be fixed in future patch release [#129613](https://github.com/elastic/elasticsearch/pull/129613)

* A bug in the ES|QL STATS command may yield incorrect results. The bug only happens in very specific cases that follow this pattern: `STATS ... BY keyword1, keyword2`, i.e. the command must have exactly two grouping fields, both keywords, where the first field has high cardinality (more than 65k distinct values).

  The bug is described in detail in [this issue](https://github.com/elastic/elasticsearch/issues/130644).
  The problem was introduced in 8.16.0 and [fixed](https://github.com/elastic/elasticsearch/pull/130705) in 8.17.9, 8.18.7, 9.0.4.

  Possible workarounds include:
  * switching the order of the grouping keys (eg. `STATS ... BY keyword2, keyword1`, if the `keyword2` has a lower cardinality)
  * reducing the grouping key cardinality, by filtering out values before STATS

* In a `bool` query, a `term` filter on a value that is missing from a segment, but sorts between values that are present, no longer lets {{es}} skip the other required clauses for that segment. A sibling clause that is expensive to evaluate, such as a `query_string` or `wildcard` query with a leading wildcard, still builds its scorer, which scans the segment's terms dictionary, even though the `term` filter cannot match. Searches of this shape that were fast in 8.19 can be significantly slower. As a workaround, replace the `term` filter with a [`terms`](/reference/query-languages/query-dsl/query-dsl-terms-query.md) query that has a single value, for example `{ "terms": { "type": [ "error" ] } }` instead of `{ "term": { "type": "error" } }`. The `terms` query skips the segment as it did in 8.19. This defect was introduced by the Lucene 10 upgrade in Elasticsearch 9.0.0.

  Refer to [#167875](https://github.com/elastic/elasticsearch/issues/167875) for further details.

## 9.0.0 [elasticsearch-9.0.0-known-issues]

* A `simple_pattern` tokenizer whose regex does not compile to a Deterministic Finite Automaton (DFA) fails to instantiate on 9.x with `java.lang.IllegalArgumentException: please determinize the incoming automaton first`. Indices whose analyzers reference such a tokenizer cannot open their shards on 9.x nodes, so during a rolling upgrade from 8.x their replicas fail to allocate on upgraded nodes, and once all nodes are on 9.x their primaries cannot open either. Simple regexes (e.g. `[a-z]+`, `foo|bar`) are unaffected; patterns such as `ab|ac` or `[0-9]{2}/[0-9]{2}/[0-9]{4}|[0-9]{4}-[0-9]{2}-[0-9]{2}` fail. The sibling `simple_pattern_split` tokenizer is not affected.

  This defect was introduced by the Lucene 10 upgrade in Elasticsearch 9.0.0 and is fixed in [#164859](https://github.com/elastic/elasticsearch/pull/164859), released in Elasticsearch v9.5.7, v9.6.1, and v9.7.0. We recommend upgrading directly to a fixed version.

  Refer to [#164857](https://github.com/elastic/elasticsearch/issues/164857) for further details.

* Elasticsearch on Windows might fail to start, or might forbid some file-related operations, when referencing paths with a case different from the one stored by the filesystem. Windows treats paths as case-insensitive, but the filesystem stores them with case. Entitlements, the new security system used by Elasticsearch, treat all paths as case-sensitive, and can therefore prevent access to a path that should be accessible.

  For example: If Elasticsearch is installed in  `C:\ELK\elasticsearch`, and you try to launch it as `c:\elk\elasticsearch\bin\elasticsearch.bat`, you will get a `NotEntitledException` while booting. This is because Elasticsearch blocks access to `c:\elk\elasticsearch`, because does not match `C:\ELK\elasticsearch`. \
This issue will be fixed in a future patch release (see [PR #126990](https://github.com/elastic/elasticsearch/pull/126990)).

  As a workaround, make sure that all paths you specify have the same casing as the paths stored in the filesystem. Files and directory names should be entered as they appear in Windows Explorer or in a command prompt. This applies to paths specified in the command line, config files, environment variables and secure settings.

* Active Directory authentication is blocked by default. Entitlements, the new security system used by Elasticsearch, has a policy for the `x-pack-core` module that is too restrictive, and does not allow the LDAP library used for AD authentication to perform outbound network connections. This issue will be fixed in a future patch release (see [PR #126992](https://github.com/elastic/elasticsearch/pull/126992)).

  As a workaround, you can temporarily patch the policy using a JVM option:

  1. Create a file called `${ES_CONF_PATH}/jvm_options/workaround-127061.options`.
  2. Add the following line to the new file:

     ```
     -Des.entitlements.policy.x-pack-core=dmVyc2lvbnM6CiAgLSA4LjE4LjAKICAtIDkuMC4wCnBvbGljeToKICB1bmJvdW5kaWQubGRhcHNkazoKICAgIC0gc2V0X2h0dHBzX2Nvbm5lY3Rpb25fcHJvcGVydGllcwogICAgLSBvdXRib3VuZF9uZXR3b3Jr
     ```

  For information about editing your JVM settings, refer to [JVM settings](https://www.elastic.co/docs/reference/elasticsearch/jvm-settings).

* Users upgrading from an Elasticsearch cluster that had previously been on a version between 7.10.0 and 7.12.1 may see that Watcher will not start on 9.x. The solution is to run the following commands in Kibana Dev Tools (or the equivalent using curl):
     ```
     DELETE _index_template/.triggered_watches
     DELETE _index_template/.watches
     POST /_watcher/_start
     ```

* A bug in the ES|QL STATS command may yield incorrect results. The bug only happens in very specific cases that follow this pattern: `STATS ... BY keyword1, keyword2`, i.e. the command must have exactly two grouping fields, both keywords, where the first field has high cardinality (more than 65k distinct values).

  The bug is described in detail in [this issue](https://github.com/elastic/elasticsearch/issues/130644).
  The problem was introduced in 8.16.0 and [fixed](https://github.com/elastic/elasticsearch/pull/130705) in 8.17.9, 8.18.7, 9.0.4.

  Possible workarounds include:
    * switching the order of the grouping keys (eg. `STATS ... BY keyword2, keyword1`, if the `keyword2` has a lower cardinality)
    * reducing the grouping key cardinality, by filtering out values before STATS

* Repository analyses of snapshot repositories based on AWS S3 include some checks that the APIs which relate to multipart uploads have linearizable (strongly-consistent) semantics, based on guarantees offered by representatives from AWS on this subject. Further investigation has determined that these guarantees do not hold under all conditions as previously claimed. If you are analyzing a snapshot repository based on AWS S3 using a version of {{es}} prior to 9.3.0 and you encounter a failure related to linearizable register operations, you may work around the issue and suppress these checks by setting the query parameter `?register_operation_count=1` and running the analysis using a one-node cluster. This issue is fixed in {{es}} version 9.3.0 by [#138663](https://github.com/elastic/elasticsearch/pull/138663).

* Vector search performance can degrade on Linux systems running kernel 6.1 or later when Multi-Gen LRU (MGLRU) is enabled.
  Affected {{es}} versions can experience significant vector search slowdowns and delayed Lucene index merges.
  MGLRU was introduced in Linux kernel 6.1 and is enabled by default in some Linux distributions, including Ubuntu 24.04.
  An interaction between MGLRU and Lucene's read advice behavior can result in excessive major page faults and I/O activity during vector operations.
  To determine whether MGLRU is enabled, run:

  ```bash
  cat /sys/kernel/mm/lru_gen/enabled
  ```

  A value of `0x0007` indicates that MGLRU and all its currently supported features are enabled.
  This issue is fixed in {{es}} 8.17.5 and later, 8.18.1 and later, and 9.0.2 and later.
  It does not affect {{es}} 8.19.
  For more information, refer to [elasticsearch#124499](https://github.com/elastic/elasticsearch/issues/124499).

* A `double`, `float`, `half_float`, or `scaled_float` field can be indexed with the wrong value on indices that use stored `_source` with [`index.mapping.total_fields.ignore_dynamic_beyond_limit`](/reference/elasticsearch/index-settings/mapping-limit.md) set to `true`. This happens when the field's value is sent as an integer literal (for example `2` rather than `2.0`) after a floating-point dynamic field in the same document that was dropped for exceeding `index.mapping.total_fields.limit`. The field's doc values and points then hold the dropped field's value instead, while `_source` keeps the original value, so queries, aggregations, and sorting disagree with `_source`. No error or warning is logged. Indices that use synthetic `_source` are not affected.

  The cause is a bug in jackson-core 2.15.0 ([FasterXML/jackson-core#1391](https://github.com/FasterXML/jackson-core/pull/1391)). It affects {{es}} 8.13.0 through 8.19.18, 9.0.0 through 9.2.x, 9.3.0 through 9.3.7, and 9.4.0 through 9.4.3, and is fixed by the Jackson upgrade in [#152163](https://github.com/elastic/elasticsearch/pull/152163), included in 8.19.19, 9.3.8, 9.4.4, and 9.5.0. Documents indexed on an affected version keep the wrong values until they are reindexed.

  To avoid the issue on an affected version, send floating-point values with a decimal point (for example `2.0`), or raise `index.mapping.total_fields.limit` so that dynamic fields are not dropped.

  Refer to [#162209](https://github.com/elastic/elasticsearch/issues/162209) for further details.

* In a `bool` query, a `term` filter on a value that is missing from a segment, but sorts between values that are present, no longer lets {{es}} skip the other required clauses for that segment. A sibling clause that is expensive to evaluate, such as a `query_string` or `wildcard` query with a leading wildcard, still builds its scorer, which scans the segment's terms dictionary, even though the `term` filter cannot match. Searches of this shape that were fast in 8.19 can be significantly slower. As a workaround, replace the `term` filter with a [`terms`](/reference/query-languages/query-dsl/query-dsl-terms-query.md) query that has a single value, for example `{ "terms": { "type": [ "error" ] } }` instead of `{ "term": { "type": "error" } }`. The `terms` query skips the segment as it did in 8.19. This defect was introduced by the Lucene 10 upgrade in Elasticsearch 9.0.0.

  Refer to [#167875](https://github.com/elastic/elasticsearch/issues/167875) for further details.

## 8.19.26 [elasticsearch-8.19.26-known-issues]

* Clusters that use the `azure` repository type can, under certain conditions, store snapshot data incorrectly even though snapshot creation reports success. The problem might only surface when you [restore from a snapshot](https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore/restore-snapshot), causing the restore to fail. Other repository types are not affected.

  This issue is fixed in [#170437](https://github.com/elastic/elasticsearch/pull/170437) and [#170450](https://github.com/elastic/elasticsearch/pull/170450), released in {{es}} 8.19.27. If you cannot immediately upgrade, set `thread_pool.repository_azure.max: 1` in `elasticsearch.yml` and restart every node. Upgrading or setting `thread_pool.repository_azure.max: 1` stops new corrupt uploads but does not repair snapshots that were already written incorrectly. Use the [verify repository integrity API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-repository-verify-integrity) with `?verify_blob_contents=true` to determine if your repository is affected.

## 8.19.25 [elasticsearch-8.19.25-known-issues]

* Clusters that use the `azure` repository type can, under certain conditions, store snapshot data incorrectly even though snapshot creation reports success. The problem might only surface when you [restore from a snapshot](https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore/restore-snapshot), causing the restore to fail. Other repository types are not affected.

  This issue is fixed in [#170437](https://github.com/elastic/elasticsearch/pull/170437) and [#170450](https://github.com/elastic/elasticsearch/pull/170450), released in {{es}} 8.19.27. If you cannot immediately upgrade, set `thread_pool.repository_azure.max: 1` in `elasticsearch.yml` and restart every node. Upgrading or setting `thread_pool.repository_azure.max: 1` stops new corrupt uploads but does not repair snapshots that were already written incorrectly. Use the [verify repository integrity API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-repository-verify-integrity) with `?verify_blob_contents=true` to determine if your repository is affected.

## 8.19.24 [elasticsearch-8.19.24-known-issues]

* Clusters that use the `azure` repository type can, under certain conditions, store snapshot data incorrectly even though snapshot creation reports success. The problem might only surface when you [restore from a snapshot](https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore/restore-snapshot), causing the restore to fail. Other repository types are not affected.

  This issue is fixed in [#170437](https://github.com/elastic/elasticsearch/pull/170437) and [#170450](https://github.com/elastic/elasticsearch/pull/170450), released in {{es}} 8.19.27. If you cannot immediately upgrade, set `thread_pool.repository_azure.max: 1` in `elasticsearch.yml` and restart every node. Upgrading or setting `thread_pool.repository_azure.max: 1` stops new corrupt uploads but does not repair snapshots that were already written incorrectly. Use the [verify repository integrity API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-repository-verify-integrity) with `?verify_blob_contents=true` to determine if your repository is affected.

## 8.19.23 [elasticsearch-8.19.23-known-issues]

* Clusters that use the `azure` repository type can, under certain conditions, store snapshot data incorrectly even though snapshot creation reports success. The problem might only surface when you [restore from a snapshot](https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore/restore-snapshot), causing the restore to fail. Other repository types are not affected.

  This issue is fixed in [#170437](https://github.com/elastic/elasticsearch/pull/170437) and [#170450](https://github.com/elastic/elasticsearch/pull/170450), released in {{es}} 8.19.27. If you cannot immediately upgrade, set `thread_pool.repository_azure.max: 1` in `elasticsearch.yml` and restart every node. Upgrading or setting `thread_pool.repository_azure.max: 1` stops new corrupt uploads but does not repair snapshots that were already written incorrectly. Use the [verify repository integrity API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-repository-verify-integrity) with `?verify_blob_contents=true` to determine if your repository is affected.

## 8.19.22 [elasticsearch-8.19.22-known-issues]

* Clusters that use the `azure` repository type can, under certain conditions, store snapshot data incorrectly even though snapshot creation reports success. The problem might only surface when you [restore from a snapshot](https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore/restore-snapshot), causing the restore to fail. Other repository types are not affected.

  This issue is fixed in [#170437](https://github.com/elastic/elasticsearch/pull/170437) and [#170450](https://github.com/elastic/elasticsearch/pull/170450), released in {{es}} 8.19.27. If you cannot immediately upgrade, set `thread_pool.repository_azure.max: 1` in `elasticsearch.yml` and restart every node. Upgrading or setting `thread_pool.repository_azure.max: 1` stops new corrupt uploads but does not repair snapshots that were already written incorrectly. Use the [verify repository integrity API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-repository-verify-integrity) with `?verify_blob_contents=true` to determine if your repository is affected.

