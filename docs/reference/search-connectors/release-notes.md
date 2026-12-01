---
navigation_title: "Release notes"
mapped_pages:
  - https://www.elastic.co/guide/en/elasticsearch/reference/8.18/es-connectors-release-notes.html
---

# Connector release notes

:::{admonition} Enterprise Search is discontinued in Elastic 9.0.0
Please note that Enterprise Search is not available in Elastic 9.0+, including App Search, Workplace Search, the Elastic Web Crawler, and Elastic managed connectors.

If you are an Enterprise Search user and want to upgrade to Elastic 9.0, refer to [our Enterprise Search FAQ](https://www.elastic.co/resources/search/enterprise-search-faq#what-features-are-impacted-by-this-announcement).
It includes detailed steps, tooling, and resources to help you transition to supported alternatives in 9.x, such as Elasticsearch, the Open Web Crawler, and self-managed connectors.
:::

## 9.6.0 [connectors-9.6.0-release-notes]

### Features and enhancements [connectors-9.6.0-features-enhancements]
* Added a standalone Exchange Server connector (`exchange_server`) for on-premises Exchange. It uses the same EWS sync as the Outlook connector's Outlook Server mode, with a server-only configuration. [#4594](https://github.com/elastic/connectors/pull/4594), [#4347](https://github.com/elastic/connectors/issues/4347)
* Rewrote the Microsoft Teams connector to use application-only authentication (client secret or certificate) with tenant-wide Graph application permissions and Document Level Security, replacing username and password with delegated authentication. Upgrading removes previously indexed calendars, tabs, meeting recordings, and legacy Team Member documents on the next successful full sync. [#4257](https://github.com/elastic/connectors/pull/4257), [#4145](https://github.com/elastic/connectors/issues/4145)
* Added a **Sync all mail folders** advanced option to the Outlook connector (default off). When enabled, the connector also indexes mail folders beyond Inbox, Sent, Junk, and Archive as `Mail` documents with a `folder_name` field. [#4487](https://github.com/elastic/connectors/pull/4487), [#4486](https://github.com/elastic/connectors/issues/4486)
* Trimmed Outlook mail messages to their body and a minimal set of headers before indexing, reducing indexed payload size. A new `include_full_raw_message` toggle (default `false`) restores the previous full raw MIME behavior. [#4479](https://github.com/elastic/connectors/pull/4479), [#4033](https://github.com/elastic/connectors/issues/4033)
* Added `parent_id` to Outlook mail, task, and calendar attachment documents, and `attachments` metadata to their parent items, so attachment content can be associated with the source item. [#4627](https://github.com/elastic/connectors/pull/4627)
* Added support for self-managed GitLab instances to the GitLab connector. Set a GitLab URL, with optional custom SSL certificate support. [#4986](https://github.com/elastic/connectors/pull/4986)
* Added an **Attempt extraction for all file types** option to the Network Drive connector that skips file-extension filtering. The maximum file size limit still applies. [#4984](https://github.com/elastic/connectors/pull/4984)
* Added support for personal access tokens (Bearer) to the Jira and Confluence Data Center connectors, for deployments where password-based basic authentication is disabled. [#4338](https://github.com/elastic/connectors/pull/4338), [#4339](https://github.com/elastic/connectors/pull/4339), [#3253](https://github.com/elastic/connectors/issues/3253)
* Added concurrent user processing to the SharePoint Online access control sync, controlled by a new `acl_sync_concurrency` advanced setting (default 10). Lower it on throttled tenants. [#4439](https://github.com/elastic/connectors/pull/4439)
* Added an opt-in compact Document Level Security mode to the SharePoint Online and ServiceNow connectors, which stores site group or role tokens instead of expanding every member onto each document. Disable **Expand site group members** or **Expand role members** to enable it. Changing the setting requires a full content sync and access control sync. [#4396](https://github.com/elastic/connectors/pull/4396), [#4392](https://github.com/elastic/connectors/pull/4392)
* Connectors now retry individual bulk ingestion items that fail with transient Elasticsearch errors, such as 429, before counting them toward sync error limits. [#4621](https://github.com/elastic/connectors/pull/4621), [#4002](https://github.com/elastic/connectors/issues/4002)
* Long-running syncs are no longer falsely marked as idle when Elasticsearch is slow or refresh calls time out. The connector service no longer forces an index refresh on every job status check, keeps the ingestion heartbeat alive through transient errors, and retries job status checks during active syncs. [#4345](https://github.com/elastic/connectors/pull/4345)
* Restored the default maximum file download size (`service.max_file_download_size`) from 8 MiB to 10 MiB. [#4374](https://github.com/elastic/connectors/pull/4374)

### Fixes [connectors-9.6.0-fixes]
* Fix Outlook and Exchange Server connectors loading whole folders into memory. Folders are now read in batches, which fixes memory growth and out-of-memory kills during full syncs of large mailboxes. [#4942](https://github.com/elastic/connectors/pull/4942)
* Fix Outlook and Exchange Server connectors fetching the raw message from Exchange on every sync. It is now fetched only when **Index full raw email** is enabled. The default trimmed email may show bare email addresses and the received time instead of the original From and To display names and Date header. [#4943](https://github.com/elastic/connectors/pull/4943)
* Fix Document Level Security for the Outlook connector, where content documents were indexed with identities that did not match the ones granted by the access control documents, so owners could not retrieve their own synced documents. [#4291](https://github.com/elastic/connectors/pull/4291), [#4290](https://github.com/elastic/connectors/issues/4290)
* Fix the Outlook connector aborting long syncs when the LDAP admin-user query ran on a stale Active Directory connection. User enumeration now opens a fresh connection per search and retries transient network failures. [#4441](https://github.com/elastic/connectors/pull/4441)
* Fix the Outlook connector aborting a sync when an Active Directory user has a valid `mail` attribute that is not the primary SMTP address. The affected account is skipped with a warning and the sync continues. [#4406](https://github.com/elastic/connectors/pull/4406)
* Fix the Outlook connector failing long syncs when Exchange temporarily returned `ErrorMailboxStoreUnavailable` while reading mail, calendar, task, or contact folders. These reads are now retried before the sync fails. [#4529](https://github.com/elastic/connectors/pull/4529), [#4528](https://github.com/elastic/connectors/issues/4528)
* Fix SharePoint Online incremental syncs skipping sites whose last-modified timestamp had not changed, which left deleted or modified drive documents stale until the next full sync. Incremental syncs now visit every site. [#4622](https://github.com/elastic/connectors/pull/4622), [#3994](https://github.com/elastic/connectors/issues/3994)
* Fix SharePoint Online syncs failing when a drive delta link expires (`410 Gone`). The connector now restarts the drive sync once from the root delta endpoint, and fails with a clear drive ID message if recovery does not succeed. [#4370](https://github.com/elastic/connectors/pull/4370)
* Fix the SharePoint Online connector to skip the system list `SharePointHomeCacheList`, so syncs are no longer aborted by Unauthorized responses when fetching its attachments. [#4306](https://github.com/elastic/connectors/pull/4306)
* Fix SharePoint Online Document Level Security returning unpublished (draft) pages to users who only had view access. Unpublished pages are now restricted to owners and editors, and `site_page` documents include a `published` field. [#4437](https://github.com/elastic/connectors/pull/4437), [#3645](https://github.com/elastic/connectors/issues/3645)
* Fix SharePoint Online Document Level Security for site pages and list items that inherit permissions from a parent folder or list with unique role assignments. [#4644](https://github.com/elastic/connectors/pull/4644), [#3491](https://github.com/elastic/connectors/issues/3491)
* Fix the SharePoint Online connector storing the temporary, pre-authenticated `@microsoft.graph.downloadUrl` link on drive item documents. Run a full sync to remove it from documents that are already indexed. [#4577](https://github.com/elastic/connectors/pull/4577), [#1461](https://github.com/elastic/connectors/issues/1461)
* Fix SharePoint Online site pages not being found on non-English sites. Site pages are now fetched by URL. [#4926](https://github.com/elastic/connectors/pull/4926)
* Fix SharePoint Online permission syncs failing when one drive item in a permissions batch no longer exists. The rest of the batch is now kept. [#4923](https://github.com/elastic/connectors/pull/4923)
* Fix SharePoint Online requests failing for lists whose titles contain special characters. List titles are now escaped in every `GetByTitle` URL. [#5054](https://github.com/elastic/connectors/pull/5054)
* Fix the SharePoint Server connector hanging when a request for a later page of sites, lists, or items keeps failing. It now logs a warning and stops paging that collection. [#4714](https://github.com/elastic/connectors/pull/4714)
* Fix the SharePoint Server connector failing on list attachments whose URLs contain apostrophes. [#4920](https://github.com/elastic/connectors/pull/4920)
* Fix connectors running under Elastic Agent crashing on check-in when the Elasticsearch output policy included an `ssl` block. Agent SSL settings are now read correctly from the protobuf config payload. [#4456](https://github.com/elastic/connectors/pull/4456)
* Fix connectors running under Elastic Agent ignoring the Elasticsearch output `ssl.verification_mode` policy setting, so certificate verification was always enforced. [#4391](https://github.com/elastic/connectors/pull/4391), [#4084](https://github.com/elastic/connectors/issues/4084)
* Fix long-running syncs failing permanently on transient non-JSON Elasticsearch bulk responses, such as `Client Closed Request`. Failed concurrent bulk tasks are no longer silently dropped. [#4384](https://github.com/elastic/connectors/pull/4384)
* Fix connector syncs failing when a content index had no explicit `id` mapping and Elasticsearch dynamically mapped `id` as `long`. The `id` field is now mapped as `keyword` when the index is created, or before a sync if `id` is not yet mapped. Indices where `id` is already mapped as `long` must be recreated or reindexed. [#4646](https://github.com/elastic/connectors/pull/4646), [#2581](https://github.com/elastic/connectors/issues/2581)
* Fix syncs failing to delete stale documents, and treating existing documents as new, when an ingest pipeline changes a document's `id` field so that it no longer matches its `_id`. [#4523](https://github.com/elastic/connectors/pull/4523), [#2776](https://github.com/elastic/connectors/issues/2776)
* Fix syncs completing while silently dropping documents rejected by Elasticsearch when the content index reached its `index.mapping.total_fields.limit`. Syncs now fail with an explicit error. [#4578](https://github.com/elastic/connectors/pull/4578), [#2968](https://github.com/elastic/connectors/issues/2968)
* Fix access control document IDs differing by casing. IDs are now lowercased, so ACL records and stale ACL cleanup stay stable regardless of source casing. [#4616](https://github.com/elastic/connectors/pull/4616), [#2775](https://github.com/elastic/connectors/issues/2775)
* Fix sync progress logs showing misleading duplicate progress lines. They now include extracted, filtered, and skipped document counts. [#4471](https://github.com/elastic/connectors/pull/4471)
* Fix MD5 hashing being blocked on FIPS-enabled hosts, where OpenSSL rejects `hashlib.md5()` without the `usedforsecurity=False` flag. Existing document IDs are unaffected. [#4416](https://github.com/elastic/connectors/pull/4416)
* Fix connectors with Document Level Security enabled but access control sync scheduling disabled logging a platinum license error every 30 seconds. [#4405](https://github.com/elastic/connectors/pull/4405), [#4139](https://github.com/elastic/connectors/issues/4139)
* Fix basic sync rules not matching boolean fields, and `<` and `>` rules on date fields failing the sync. [#4715](https://github.com/elastic/connectors/pull/4715)
* Fix basic sync rules with an invalid regular expression being accepted. They are now rejected. [#4882](https://github.com/elastic/connectors/pull/4882)
* Fix `service.log_level` and the `--log-level` option rejecting lowercase level names. [#4596](https://github.com/elastic/connectors/pull/4596), [#766](https://github.com/elastic/connectors/issues/766)
* Fix `--filebeat` output including plain-text startup lines. All log lines are now written as ECS JSON. [#4597](https://github.com/elastic/connectors/pull/4597), [#897](https://github.com/elastic/connectors/issues/897)
* Fix the Zoom connector keying recording documents by meeting ID instead of meeting instance UUID. [#4883](https://github.com/elastic/connectors/pull/4883)
* Fix the Zoom connector not indexing the content of binary chat files, such as PDF and Office documents, which were decoded as text. [#4678](https://github.com/elastic/connectors/pull/4678)
* Fix the OneDrive connector stopping pagination when Microsoft Graph returned an empty page before the last page. [#4881](https://github.com/elastic/connectors/pull/4881)
* Fix OneDrive full content syncs failing with `KeyError: '_allow_access_control'` when both Document Level Security and advanced sync rules were enabled. [#4404](https://github.com/elastic/connectors/pull/4404)
* Fix the OneDrive connector not retrying throttled batch requests after their `Retry-After` interval. [#4921](https://github.com/elastic/connectors/pull/4921)
* Fix Salesforce advanced sync rules treating any query containing the word "fields" as a `FIELDS()` query, which truncated paging on large objects. [#4869](https://github.com/elastic/connectors/pull/4869)
* Fix Salesforce advanced sync rules missing `Id` and `LastModifiedDate`. They are now added unless the query selects them. [#4880](https://github.com/elastic/connectors/pull/4880)
* Fix the Salesforce connector failing the sync when a file was larger than the maximum file size. The file's metadata is now indexed without its content. [#4666](https://github.com/elastic/connectors/pull/4666)
* Fix the Slack connector not URL-encoding pagination cursors, which could request the wrong page. [#4855](https://github.com/elastic/connectors/pull/4855)
* Fix Oracle tables configured with a lowercase or mixed-case name being skipped as having no primary key. [#4845](https://github.com/elastic/connectors/pull/4845)
* Fix the Oracle connector dropping primary-key values of `0` from document IDs, which made rows with composite keys such as `(0, 1)` and `(1, 0)` overwrite each other. [#4676](https://github.com/elastic/connectors/pull/4676)
* Fix MySQL advanced sync rule queries whose only `ORDER BY` is in a subquery, window function, string literal, or comment, so syncs no longer skip or repeat rows between pages. [#4831](https://github.com/elastic/connectors/pull/4831)
* Fix MySQL advanced sync rule queries that end with a semicolon failing the sync with a syntax error. [#4805](https://github.com/elastic/connectors/pull/4805)
* Fix MSSQL connector syncs failing with `Invalid TDS marker` when large table queries were retried on a poisoned connection. [#4407](https://github.com/elastic/connectors/pull/4407), [#3723](https://github.com/elastic/connectors/issues/3723)
* Fix the Microsoft SQL Server connector skipping updated rows as unchanged. The table's last update time now comes from the configured database only, using the latest update across the table's indexes. [#4832](https://github.com/elastic/connectors/pull/4832)
* Fix the Microsoft SQL Server connector indexing all rows of an advanced sync rule query under one document ID when the query did not select the primary key or `id_columns`. Such queries are now skipped with a warning. [#4716](https://github.com/elastic/connectors/pull/4716)
* Fix PostgreSQL advanced sync rules over several tables failing with a `TypeError` when one of the tables was empty or had no commit timestamps. [#4679](https://github.com/elastic/connectors/pull/4679)
* Fix the MongoDB connector failing a sync on documents with binary data or BSON timestamp fields. Binary data is now indexed as base64 and timestamps as ISO 8601 dates. [#4713](https://github.com/elastic/connectors/pull/4713)
* Fix the GraphQL connector configuration check rejecting queries that use inline fragments, named fragments, or field aliases. [#4727](https://github.com/elastic/connectors/pull/4727)
* Fix the GraphQL connector not sending query variables on GET requests, so configured variables were ignored and cursor-based pagination did not advance past the first page. [#4668](https://github.com/elastic/connectors/pull/4668)
* Fix the Confluence connector not URL-encoding the CQL of advanced sync rules, so queries containing `&`, `#`, or `+` are now sent unchanged. [#4784](https://github.com/elastic/connectors/pull/4784)
* Fix the Confluence connector access control sync for Server and Data Center deployments under a context path. [#4775](https://github.com/elastic/connectors/pull/4775)
* Fix Confluence connector Document Level Security to index effective page view restrictions by intersecting the child's and all ancestors' read restrictions, instead of over-granting through space-level permissions. [#4297](https://github.com/elastic/connectors/pull/4297), [#4095](https://github.com/elastic/connectors/issues/4095)
* Fix the Jira connector not URL-encoding the JQL of issue searches, so queries containing `&`, `#`, or `+` are now sent unchanged. [#4774](https://github.com/elastic/connectors/pull/4774)
* Fix the Jira connector requesting an extra empty page when a Server or Data Center search had an exact multiple of 100 results. [#4677](https://github.com/elastic/connectors/pull/4677)
* Fix Network Drive Document Level Security granting read access to users who only have write permission on a file, instead of matching Windows file server behavior. [#4410](https://github.com/elastic/connectors/pull/4410), [#1963](https://github.com/elastic/connectors/issues/1963)
* Fix Network Drive advanced sync rules whose pattern has no wildcard, such as `share/folder/report.pdf`, matching nothing. They now sync the file or folder they name. [#4785](https://github.com/elastic/connectors/pull/4785)
* Fix ServiceNow Document Level Security compact mode stalling on large tenants. Role assignments are now read with keyset pagination. [#4509](https://github.com/elastic/connectors/pull/4509)
* Fix the ServiceNow connector indexing only the first 50 attachments of a record. It now indexes every attachment. [#4700](https://github.com/elastic/connectors/pull/4700)
* Fix the ServiceNow connector paging records unstably. Paged records are now ordered by `sys_id` after `sys_created_on`. [#5055](https://github.com/elastic/connectors/pull/5055)
* Fix the Google Drive connector not indexing `updated_by`, `updated_by_email`, and `updated_by_photo_url`. [#4670](https://github.com/elastic/connectors/pull/4670)
* Fix the Google Drive connector syncing a file shared between users more than once. [#4902](https://github.com/elastic/connectors/pull/4902)
* Fix the Google Drive connector not applying the size limit to exported Google Workspace files. [#4922](https://github.com/elastic/connectors/pull/4922)
* Fix the GitLab connector not finding README files in projects whose root directory has more than 20 entries. [#4669](https://github.com/elastic/connectors/pull/4669)
* Fix GitLab epics of subgroups whose paths differ only by `/` versus `_` overwriting each other. Epic document IDs now use the full group path. [#4919](https://github.com/elastic/connectors/pull/4919)
* Fix Microsoft Teams channel and chat messages posted in the same millisecond in different channels or chats overwriting each other. Message document IDs are now scoped to their channel or chat. [#4918](https://github.com/elastic/connectors/pull/4918)
* Fix the Box connector making an extra, empty API request at the end of every folder and user listing. [#4623](https://github.com/elastic/connectors/pull/4623)
* Fix the Box connector paging folder items and users by offset. They are now paged by marker. [#4870](https://github.com/elastic/connectors/pull/4870)
* Fix the Notion connector rejecting configured page and database titles that use mixed formatting or mentions, or that belong to pages in a database. [#4624](https://github.com/elastic/connectors/pull/4624)
* Fix the Notion connector not waiting for the `Retry-After` interval on rate-limited file downloads. [#5056](https://github.com/elastic/connectors/pull/5056)
* Fix the GitHub connector failing to sync repositories that contain files with `#`, `&`, `{`, or `}` in their path. [#4609](https://github.com/elastic/connectors/pull/4609)
* Fix the Dropbox connector not indexing the content of files whose path contains non-ASCII characters or double quotes. [#4667](https://github.com/elastic/connectors/pull/4667)
* Fix Dropbox advanced sync rules requiring `max_results` as a string. They now accept an integer from 1 to 1000. [#4701](https://github.com/elastic/connectors/pull/4701)
* Fix the Amazon S3 connector skipping objects in older eu-west-1 buckets whose location is reported as `EU`. [#4729](https://github.com/elastic/connectors/pull/4729)
* Fix the Azure Blob Storage connector failing with "Incorrect padding" on an account key that is not base64-encoded. It is now reported as a configuration error. [#4650](https://github.com/elastic/connectors/pull/4650), [#2616](https://github.com/elastic/connectors/issues/2616)
* Fix the Azure Blob Storage connector indexing `metadata`, `container metadata`, and `leasedata` as Python dictionary strings. They are now indexed as JSON strings. [#4651](https://github.com/elastic/connectors/pull/4651), [#3325](https://github.com/elastic/connectors/issues/3325)
* Fix the Redis connector failing when the username or password contains special characters. They are now URL-encoded in the connection URL. [#4901](https://github.com/elastic/connectors/pull/4901)

### Deprecations [connectors-9.6.0-deprecations]
* The Outlook connector is deprecated and receives no new features. Outlook Cloud mode depends on EWS, which Exchange Online shuts down permanently on April 1, 2027. Until then it requires `EWSEnabled` and `EWSAllowedAppIDs`. Use `exchange_server` for on-premises Exchange. [#4595](https://github.com/elastic/connectors/pull/4595), [#4348](https://github.com/elastic/connectors/issues/4348)

## 9.5.7 [connectors-9.5.7-release-notes]

### Fixes [connectors-9.5.7-fixes]
* Fix the Zoom connector keying recording documents by meeting ID instead of meeting instance UUID. [#4883](https://github.com/elastic/connectors/pull/4883)
* Fix the OneDrive connector stopping pagination when Microsoft Graph returned an empty page before the last page. [#4881](https://github.com/elastic/connectors/pull/4881)
* Fix Salesforce advanced sync rules treating any query containing the word "fields" as a `FIELDS()` query, which truncated paging on large objects. [#4869](https://github.com/elastic/connectors/pull/4869)
* Fix Slack pagination cursors not being URL-encoded, which could request the wrong page. [#4855](https://github.com/elastic/connectors/pull/4855)
* Fix Oracle tables configured with a lowercase or mixed-case name being skipped as having no primary key. [#4845](https://github.com/elastic/connectors/pull/4845)
* Fix MySQL advanced sync rule queries whose only `ORDER BY` is in a subquery, window function, string literal or comment, so syncs no longer skip or repeat rows between pages. [#4831](https://github.com/elastic/connectors/pull/4831)
* Fix the GraphQL connector configuration check rejecting queries that use inline fragments, named fragments or field aliases. [#4727](https://github.com/elastic/connectors/pull/4727)

## 9.4.10 [connectors-9.4.10-release-notes]

### Fixes [connectors-9.4.10-fixes]
* Fix the Zoom connector keying recording documents by meeting ID instead of meeting instance UUID. [#4883](https://github.com/elastic/connectors/pull/4883)
* Fix the OneDrive connector stopping pagination when Microsoft Graph returned an empty page before the last page. [#4881](https://github.com/elastic/connectors/pull/4881)
* Fix Salesforce advanced sync rules treating any query containing the word "fields" as a `FIELDS()` query, which truncated paging on large objects. [#4869](https://github.com/elastic/connectors/pull/4869)
* Fix Slack pagination cursors not being URL-encoded, which could request the wrong page. [#4855](https://github.com/elastic/connectors/pull/4855)
* Fix Oracle tables configured with a lowercase or mixed-case name being skipped as having no primary key. [#4845](https://github.com/elastic/connectors/pull/4845)
* Fix MySQL advanced sync rule queries whose only `ORDER BY` is in a subquery, window function, string literal or comment, so syncs no longer skip or repeat rows between pages. [#4831](https://github.com/elastic/connectors/pull/4831)
* Fix the GraphQL connector configuration check rejecting queries that use inline fragments, named fragments or field aliases. [#4727](https://github.com/elastic/connectors/pull/4727)

## 9.5.6 [connectors-9.5.6-release-notes]

### Fixes [connectors-9.5.6-fixes]
* Fix SharePoint Online incremental syncs skipping sites whose last-modified timestamp had not changed, which left deleted or modified drive documents stale until the next full sync. Incremental syncs now visit every site. [#4622](https://github.com/elastic/connectors/pull/4622), [#3994](https://github.com/elastic/connectors/issues/3994)
* Fix connector syncs failing when a content index had no explicit `id` mapping and Elasticsearch dynamically mapped `id` as `long`. The `id` field is now mapped as `keyword` when the index is created, or before a sync if `id` is not yet mapped. Indices where `id` is already mapped as `long` must be recreated or reindexed. [#4646](https://github.com/elastic/connectors/pull/4646), [#2581](https://github.com/elastic/connectors/issues/2581)

## 9.4.9 [connectors-9.4.9-release-notes]

### Fixes [connectors-9.4.9-fixes]
* Fix SharePoint Online incremental syncs skipping sites whose last-modified timestamp had not changed, which left deleted or modified drive documents stale until the next full sync. Incremental syncs now visit every site. [#4622](https://github.com/elastic/connectors/pull/4622), [#3994](https://github.com/elastic/connectors/issues/3994)
* Fix connector syncs failing when a content index had no explicit `id` mapping and Elasticsearch dynamically mapped `id` as `long`. The `id` field is now mapped as `keyword` when the index is created, or before a sync if `id` is not yet mapped. Indices where `id` is already mapped as `long` must be recreated or reindexed. [#4646](https://github.com/elastic/connectors/pull/4646), [#2581](https://github.com/elastic/connectors/issues/2581)

## 9.5.5 [connectors-9.5.5-release-notes]

### Features and enhancements [connectors-9.5.5-features-enhancements]
* Added a **Sync all mail folders** advanced option to the Outlook connector (default off). When enabled, the connector also indexes mail folders beyond Inbox, Sent, Junk, and Archive as `Mail` documents with a `folder_name` field. [#4487](https://github.com/elastic/connectors/pull/4487), [#4486](https://github.com/elastic/connectors/issues/4486)
* Trimmed Outlook mail messages to their body and a minimal set of headers before indexing, reducing indexed payload size. A new `include_full_raw_message` toggle (default `false`) restores the previous full raw MIME behavior. [#4479](https://github.com/elastic/connectors/pull/4479), [#4033](https://github.com/elastic/connectors/issues/4033)

### Fixes [connectors-9.5.5-fixes]
* Fix the Outlook connector aborting long syncs when the LDAP admin-user query ran on a stale Active Directory connection. User enumeration now opens a fresh connection per search and retries transient network failures. [#4441](https://github.com/elastic/connectors/pull/4441)
* Fix the Outlook connector failing long syncs when Exchange temporarily returned `ErrorMailboxStoreUnavailable` while reading mail, calendar, task, or contact folders. These reads are now retried with exponential backoff before the sync fails. [#4529](https://github.com/elastic/connectors/pull/4529), [#4528](https://github.com/elastic/connectors/issues/4528)
* Fix SharePoint Online Document Level Security returning unpublished (draft) pages to users who only had view access. Unpublished pages are now restricted to owners and editors, and `site_page` documents include a `published` field. [#4437](https://github.com/elastic/connectors/pull/4437), [#3645](https://github.com/elastic/connectors/issues/3645)
* Fix SharePoint Online Document Level Security exhausting Elasticsearch memory when large site groups were expanded onto each document's access control list. An opt-in compact mode stores a site group token instead: disable **Expand site group members** to enable it. Changing the setting requires a full content sync and access control sync. [#4396](https://github.com/elastic/connectors/pull/4396)
* Fix ServiceNow access control syncs in compact Document Level Security mode stalling for days on large tenants. User role assignments are now fetched with keyset pagination, and progress is logged every 10,000 rows. [#4509](https://github.com/elastic/connectors/pull/4509)
* Fix sync progress logs omitting extracted, filtered, and skipped document counts, which made agentless connector logs show misleading duplicate progress lines during fast-skipping syncs. [#4471](https://github.com/elastic/connectors/pull/4471), [#4469](https://github.com/elastic/connectors/issues/4469)
* Fix the connectors CLI failing to show `--help` output before a local `.cli/config.yml` exists. Commands that need a configuration now point users to `connectors login`. [#4075](https://github.com/elastic/connectors/pull/4075), [#3700](https://github.com/elastic/connectors/issues/3700)

## 9.4.8 [connectors-9.4.8-release-notes]

### Features and enhancements [connectors-9.4.8-features-enhancements]
* Added a **Sync all mail folders** advanced option to the Outlook connector (default off). When enabled, the connector also indexes mail folders beyond Inbox, Sent, Junk, and Archive as `Mail` documents with a `folder_name` field. [#4487](https://github.com/elastic/connectors/pull/4487), [#4486](https://github.com/elastic/connectors/issues/4486)

### Fixes [connectors-9.4.8-fixes]
* Fix the Outlook connector aborting long syncs when the LDAP admin-user query ran on a stale Active Directory connection. User enumeration now opens a fresh connection per search and retries transient network failures. [#4441](https://github.com/elastic/connectors/pull/4441)
* Fix the Outlook connector failing long syncs when Exchange temporarily returned `ErrorMailboxStoreUnavailable` while reading mail, calendar, task, or contact folders. These reads are now retried with exponential backoff before the sync fails. [#4529](https://github.com/elastic/connectors/pull/4529), [#4528](https://github.com/elastic/connectors/issues/4528)
* Fix SharePoint Online Document Level Security returning unpublished (draft) pages to users who only had view access. Unpublished pages are now restricted to owners and editors, and `site_page` documents include a `published` field. [#4437](https://github.com/elastic/connectors/pull/4437), [#3645](https://github.com/elastic/connectors/issues/3645)
* Fix SharePoint Online Document Level Security exhausting Elasticsearch memory when large site groups were expanded onto each document's access control list. An opt-in compact mode stores a site group token instead: disable **Expand site group members** to enable it. Changing the setting requires a full content sync and access control sync. [#4396](https://github.com/elastic/connectors/pull/4396)
* Fix ServiceNow access control syncs in compact Document Level Security mode stalling for days on large tenants. User role assignments are now fetched with keyset pagination, and progress is logged every 10,000 rows. [#4509](https://github.com/elastic/connectors/pull/4509)
* Fix sync progress logs omitting extracted, filtered, and skipped document counts, which made agentless connector logs show misleading duplicate progress lines during fast-skipping syncs. [#4471](https://github.com/elastic/connectors/pull/4471), [#4469](https://github.com/elastic/connectors/issues/4469)
* Fix the connectors CLI failing to show `--help` output before a local `.cli/config.yml` exists. Commands that need a configuration now point users to `connectors login`. [#4075](https://github.com/elastic/connectors/pull/4075), [#3700](https://github.com/elastic/connectors/issues/3700)

## 9.5.4 [connectors-9.5.4-release-notes]

### Fixes [connectors-9.5.4-fixes]
* Fix connectors running under Elastic Agent crashing on check-in when the Elasticsearch output policy included an `ssl` block. Agent SSL settings are now read correctly from the protobuf config payload. [#4456](https://github.com/elastic/connectors/pull/4456), [#4084](https://github.com/elastic/connectors/issues/4084)
* Fix MD5 hashing being blocked on FIPS-enabled hosts, where OpenSSL rejects `hashlib.md5()` without the `usedforsecurity=False` flag. Existing document IDs are unaffected. [#4416](https://github.com/elastic/connectors/pull/4416)
* Fix Network Drive Document Level Security granting read access to users who only have write permission on a file, instead of matching Windows file server behavior. [#4410](https://github.com/elastic/connectors/pull/4410), [#1963](https://github.com/elastic/connectors/issues/1963), [#2875](https://github.com/elastic/connectors/issues/2875)
* Fix MSSQL connector syncs failing with `Invalid TDS marker` when large table queries were retried on a poisoned connection. [#4407](https://github.com/elastic/connectors/pull/4407), [#3723](https://github.com/elastic/connectors/issues/3723)
* Fix the Outlook connector aborting a sync when an Active Directory user has a valid `mail` attribute that is not the primary SMTP address. The affected account is skipped with a warning and the sync continues. [#4406](https://github.com/elastic/connectors/pull/4406), [#2931](https://github.com/elastic/connectors/issues/2931)
* Fix connectors with Document Level Security enabled but access control sync scheduling disabled logging a platinum license error every 30 seconds. [#4405](https://github.com/elastic/connectors/pull/4405), [#4139](https://github.com/elastic/connectors/issues/4139)
* Fix OneDrive full content syncs failing with `KeyError: '_allow_access_control'` when both Document Level Security and advanced sync rules were enabled. [#4404](https://github.com/elastic/connectors/pull/4404)
* Fix ServiceNow Document Level Security exhausting Elasticsearch memory on large tenants, where every role member was expanded onto each content document. An opt-in compact mode stores role tokens instead: disable **Expand role members** to enable it. Changing the setting requires a full content sync and access control sync. [#4392](https://github.com/elastic/connectors/pull/4392)

## 9.4.7 [connectors-9.4.7-release-notes]

### Fixes [connectors-9.4.7-fixes]
* Fix connectors running under Elastic Agent crashing on check-in when the Elasticsearch output policy included an `ssl` block. Agent SSL settings are now read correctly from the protobuf config payload. [#4456](https://github.com/elastic/connectors/pull/4456), [#4084](https://github.com/elastic/connectors/issues/4084)
* Fix MD5 hashing being blocked on FIPS-enabled hosts, where OpenSSL rejects `hashlib.md5()` without the `usedforsecurity=False` flag. Existing document IDs are unaffected. [#4416](https://github.com/elastic/connectors/pull/4416)
* Fix Network Drive Document Level Security granting read access to users who only have write permission on a file, instead of matching Windows file server behavior. [#4410](https://github.com/elastic/connectors/pull/4410), [#1963](https://github.com/elastic/connectors/issues/1963), [#2875](https://github.com/elastic/connectors/issues/2875)
* Fix MSSQL connector syncs failing with `Invalid TDS marker` when large table queries were retried on a poisoned connection. [#4407](https://github.com/elastic/connectors/pull/4407), [#3723](https://github.com/elastic/connectors/issues/3723)
* Fix the Outlook connector aborting a sync when an Active Directory user has a valid `mail` attribute that is not the primary SMTP address. The affected account is skipped with a warning and the sync continues. [#4406](https://github.com/elastic/connectors/pull/4406), [#2931](https://github.com/elastic/connectors/issues/2931)
* Fix connectors with Document Level Security enabled but access control sync scheduling disabled logging a platinum license error every 30 seconds. [#4405](https://github.com/elastic/connectors/pull/4405), [#4139](https://github.com/elastic/connectors/issues/4139)
* Fix OneDrive full content syncs failing with `KeyError: '_allow_access_control'` when both Document Level Security and advanced sync rules were enabled. [#4404](https://github.com/elastic/connectors/pull/4404)
* Fix ServiceNow Document Level Security exhausting Elasticsearch memory on large tenants, where every role member was expanded onto each content document. An opt-in compact mode stores role tokens instead: disable **Expand role members** to enable it. Changing the setting requires a full content sync and access control sync. [#4392](https://github.com/elastic/connectors/pull/4392)

## 9.5.3 [connectors-9.5.3-release-notes]

### Fixes [connectors-9.5.3-fixes]
* Fix SharePoint Online syncs failing when a drive delta link expires (`410 Gone`). The connector now clears the expired delta link and restarts the drive sync from the root delta endpoint. [#4382](https://github.com/elastic/connectors/pull/4382), [#4370](https://github.com/elastic/connectors/pull/4370)
* Fix long-running syncs failing permanently on transient non-JSON Elasticsearch bulk responses, such as `Client Closed Request`. Failed concurrent bulk tasks are no longer silently dropped. [#4386](https://github.com/elastic/connectors/pull/4386)
* Fix connectors running under Elastic Agent ignoring the Elasticsearch output `ssl.verification_mode` policy setting, so certificate verification was always enforced. [#4394](https://github.com/elastic/connectors/pull/4394), [#4084](https://github.com/elastic/connectors/issues/4084)

## 9.4.6 [connectors-9.4.6-release-notes]

### Fixes [connectors-9.4.6-fixes]
* Fix long-running syncs being falsely marked as idle when Elasticsearch was temporarily slow or refresh calls timed out. The connector service no longer forces an index refresh on every job status check, keeps the ingestion heartbeat alive through transient errors, and retries job status checks during active syncs. [#4368](https://github.com/elastic/connectors/pull/4368), [#4311](https://github.com/elastic/connectors/issues/4311)
* Fix long-running syncs failing permanently on transient non-JSON Elasticsearch bulk responses, such as `Client Closed Request`. Failed concurrent bulk tasks are no longer silently dropped. [#4385](https://github.com/elastic/connectors/pull/4385)
* Fix SharePoint Online syncs failing when a drive delta link expires (`410 Gone`). The connector now clears the expired delta link and restarts the drive sync from the root delta endpoint. [#4381](https://github.com/elastic/connectors/pull/4381), [#4370](https://github.com/elastic/connectors/pull/4370)

## 9.5.2 [connectors-9.5.2-release-notes]

### Fixes [connectors-9.5.2-fixes]
* Fix long-running syncs being falsely marked as idle when Elasticsearch was temporarily slow or refresh calls timed out. The connector service no longer forces an index refresh on every job status check, keeps the ingestion heartbeat alive through transient errors, and retries job status checks during active syncs. [#4367](https://github.com/elastic/connectors/pull/4367), [#4311](https://github.com/elastic/connectors/issues/4311)

## 9.5.1 [connectors-9.5.1-release-notes]

### Fixes [connectors-9.5.1-fixes]
* Fix Document Level Security for the Outlook connector, where content documents were indexed with identities that did not match the ones granted by the access control documents, so owners could not retrieve their own synced documents. [#4313](https://github.com/elastic/connectors/pull/4313), [#4290](https://github.com/elastic/connectors/issues/4290)
* Fix the SharePoint Online connector to skip the system list `SharePointHomeCacheList`, so syncs are no longer aborted by Unauthorized responses when fetching its attachments. [#4308](https://github.com/elastic/connectors/pull/4308)
* Fix Confluence connector Document Level Security to index effective page view restrictions by intersecting the child's and all ancestors' read restrictions, instead of over-granting through space-level permissions. [#4303](https://github.com/elastic/connectors/pull/4303), [#4095](https://github.com/elastic/connectors/issues/4095)

## 9.5.0 [connectors-9.5.0-release-notes]

### Features and enhancements [connectors-9.5.0-features-enhancements]
* Added the `elasticsearch.bulk.max_text_document_size` setting, a per-document size cap for non-binary documents sent to the Elasticsearch bulk sink (default 3 MiB; set to `0` to disable). Oversized text documents are skipped and logged instead of overwhelming the cluster. [#4013](https://github.com/elastic/connectors/pull/4013), [#14454](https://github.com/elastic/search-team/issues/14454)
* Trimmed Gmail messages to their body and a minimal set of headers before indexing, reducing indexed payload size and noise from raw message content. A new `include_full_raw_message` toggle (default `false`) restores the previous full-raw behavior. [#4031](https://github.com/elastic/connectors/pull/4031), [#1369](https://github.com/elastic/connectors/issues/1369)

### Fixes [connectors-9.5.0-fixes]
* Fixed the SharePoint Online connector to surface a clear, actionable error when role assignments are unauthorized while Document Level Security is enabled, naming the affected site and explaining how to grant `Sites.FullControl.All` or disable DLS. [#4266](https://github.com/elastic/connectors/pull/4266), [#3293](https://github.com/elastic/connectors/issues/3293)
* Fixed the Outlook connector to skip unexpected Exchange item types, unresolvable or inaccessible folders, and related edge cases with a warning instead of aborting the sync. [#4158](https://github.com/elastic/connectors/pull/4158)
* Fixed the Outlook connector aborting an entire sync when Exchange returned an unrecognised EWS element (for example a stray `EndTimeZone` alongside a calendar item). Such elements are now skipped with a warning and the rest of the mailbox continues to sync. [#4287](https://github.com/elastic/connectors/pull/4287)

## 9.4.5 [connectors-9.4.5-release-notes]

### Fixes [connectors-9.4.5-fixes]
* Fix Document Level Security for the Outlook connector, where content documents were indexed with identities that did not match the ones granted by the access control documents, so owners could not retrieve their own synced documents. [#4312](https://github.com/elastic/connectors/pull/4312), [#4290](https://github.com/elastic/connectors/issues/4290)
* Fix the SharePoint Online connector to skip the system list `SharePointHomeCacheList`, so syncs are no longer aborted by Unauthorized responses when fetching its attachments. [#4307](https://github.com/elastic/connectors/pull/4307)
* Fix Confluence connector Document Level Security to index effective page view restrictions by intersecting the child's and all ancestors' read restrictions, instead of over-granting through space-level permissions. [#4302](https://github.com/elastic/connectors/pull/4302), [#4095](https://github.com/elastic/connectors/issues/4095)
* Fix the Outlook connector aborting a sync when Exchange returned an unrecognised EWS element; such elements are now skipped with a warning and the rest of the mailbox continues to sync. [#4292](https://github.com/elastic/connectors/pull/4292)
* Fix the SharePoint Online connector to surface a clear, actionable error when role assignments are unauthorized while Document Level Security is enabled. [#4268](https://github.com/elastic/connectors/pull/4268), [#3293](https://github.com/elastic/connectors/issues/3293)
* Fix the Outlook connector to skip unexpected Exchange item types, unresolvable or inaccessible folders, and related edge cases with a warning instead of aborting the sync. [#4177](https://github.com/elastic/connectors/pull/4177), [#4158](https://github.com/elastic/connectors/pull/4158)

## 9.4.4 [connectors-9.4.4-release-notes]

### Fixes [connectors-9.4.4-fixes]
* Fix Slack connector float timestamp causing messages to be deleted on scheduled syncs. [#4168](https://github.com/elastic/connectors/pull/4168)
* Handle out-of-range BSON datetimes in the MongoDB connector to prevent sync failures. [#4155](https://github.com/elastic/connectors/pull/4155)
* Fix Outlook connector to dispatch Contacts by item type and harden folder and field assumptions. [#4151](https://github.com/elastic/connectors/pull/4151)
* Fix GitHub connector to propagate fetch errors instead of swallowing them. [#4135](https://github.com/elastic/connectors/pull/4135)
* Fix Outlook connector to harden sync against missing Exchange field values. [#4132](https://github.com/elastic/connectors/pull/4132)
* Drop unused `space.permissions` from content query in the Confluence Data Center and Server connector. [#4121](https://github.com/elastic/connectors/pull/4121)
* Fix Outlook connector to verify Exchange TLS with an in-memory CA, removing a cert-file race condition. [#4115](https://github.com/elastic/connectors/pull/4115)
* Fix Outlook connector to skip mailbox-less accounts and prevent SSL misconfiguration from aborting sync. [#4092](https://github.com/elastic/connectors/pull/4092)

## 9.3.8 [connectors-9.3.8-release-notes]

### Fixes [connectors-9.3.8-fixes]
* Fix Slack connector float timestamp causing messages to be deleted on scheduled syncs. [#4167](https://github.com/elastic/connectors/pull/4167)
* Handle out-of-range BSON datetimes in the MongoDB connector to prevent sync failures. [#4166](https://github.com/elastic/connectors/pull/4166)
* Fix Outlook connector to dispatch Contacts by item type and harden folder and field assumptions. [#4152](https://github.com/elastic/connectors/pull/4152)
* Fix GitHub connector to propagate fetch errors instead of swallowing them. [#4134](https://github.com/elastic/connectors/pull/4134)
* Fix Outlook connector to harden sync against missing Exchange field values. [#4131](https://github.com/elastic/connectors/pull/4131)
* Drop unused `space.permissions` from content query in the Confluence Data Center and Server connector. [#4120](https://github.com/elastic/connectors/pull/4120)
* Fix Outlook connector to verify Exchange TLS with an in-memory CA, removing a cert-file race condition. [#4114](https://github.com/elastic/connectors/pull/4114)
* Fix Outlook connector to skip mailbox-less accounts and prevent SSL misconfiguration from aborting sync. [#4091](https://github.com/elastic/connectors/pull/4091)

## 9.4.3 [connectors-9.4.3-release-notes]

### Fixes [connectors-9.4.3-fixes]
* Fix Confluence connector failing against Confluence Data Center / Server with HTTP 500 from `/rest/api/space?expand=permissions,history`. [#4049](https://github.com/elastic/connectors/pull/4049), [#4041](https://github.com/elastic/connectors/pull/4041)
* Fix sync jobs incorrectly reporting `indexed_document_count`, `indexed_document_volume`, and `deleted_document_count` as `0` despite successful ingestion. [#4055](https://github.com/elastic/connectors/pull/4055), [#4047](https://github.com/elastic/connectors/pull/4047)
* Fix the Jira connector failing to sync issues on Jira Server and Data Center deployments older than v10. [#4060](https://github.com/elastic/connectors/pull/4060), [#4059](https://github.com/elastic/connectors/pull/4059)
* Reduce Jira connector memory usage during full syncs and fix a case where a failed fetch could leave a sync waiting indefinitely. [#4077](https://github.com/elastic/connectors/pull/4077), [#4062](https://github.com/elastic/connectors/pull/4062)
* Fix Outlook connector crashing on localized Exchange servers. [#4068](https://github.com/elastic/connectors/pull/4068), [#4065](https://github.com/elastic/connectors/pull/4065)
* Fix Outlook connector failing on on-prem Exchange when AD users have no mail attribute. [#4080](https://github.com/elastic/connectors/pull/4080), [#4078](https://github.com/elastic/connectors/pull/4078)

## 9.3.7 [connectors-9.3.7-release-notes]

### Fixes [connectors-9.3.7-fixes]
* Fix Outlook Server connector aborting sync when an Active Directory user has a valid SMTP address but no Exchange mailbox (`ErrorNonExistentMailbox`); the account is now skipped with a warning and the sync continues. Also fix a crash (`NO_CERTIFICATE_OR_CRL_FOUND`) when SSL is enabled but no certificate is provided; the connector now falls back to unverified connections and logs a clear warning. [#4091](https://github.com/elastic/connectors/pull/4091), [#4085](https://github.com/elastic/connectors/pull/4085)

## 9.3.6 [connectors-9.3.6-release-notes]

### Fixes [connectors-9.3.6-fixes]
* The Jira connector now falls back to the deprecated `rest/api/2/search` endpoint for Jira Server and Data Center deployments, fixing syncs against versions older than v10 that do not support the newer `rest/api/3/search/jql` endpoint. [#4059](https://github.com/elastic/connectors/pull/4059), [#4058](https://github.com/elastic/connectors/issues/4058)
* Reduced the Jira connector's memory usage during full syncs and fixed a case where a failed fetch could leave a sync waiting indefinitely, both of which contributed to growing memory consumption in agentless deployments. [#4062](https://github.com/elastic/connectors/pull/4062), [#3914](https://github.com/elastic/connectors/issues/3914)
* Fixed sync jobs reporting an indexed document count of `0` even when documents were successfully ingested; the counts are now updated correctly when the bulk error monitor triggers mid-batch, and user-supplied `elasticsearch.bulk.error_monitor.*` settings are now honored. [#4047](https://github.com/elastic/connectors/pull/4047), [#3736](https://github.com/elastic/connectors/issues/3736)
* Fixed the Confluence connector failing against Confluence Data Center and Server with an HTTP 500 from `/rest/api/space`; the connector no longer requests the unused `permissions` and `history` expansions on Data Center and Server. [#4041](https://github.com/elastic/connectors/pull/4041)
* Fixed an Outlook connector crash on localized (non-English) Exchange servers by resolving the contacts and archive folders through locale-agnostic distinguished folder IDs instead of English display names. [#4065](https://github.com/elastic/connectors/pull/4065), [#4064](https://github.com/elastic/connectors/issues/4064)
* Fixed an Outlook connector crash on on-premises Exchange when Active Directory contained users without a mail attribute; those users are now skipped with a warning instead of aborting the sync. [#4078](https://github.com/elastic/connectors/pull/4078)

## 9.4.2 [connectors-9.4.2-release-notes]

### Features and enhancements [connectors-9.4.2-features-enhancements]
* Tuned default Elasticsearch ingestion settings to better protect content-heavy connectors against bulk timeouts. Applies to self-managed, agent-managed, and Agentless deployments. [#4009](https://github.com/elastic/connectors/pull/4009), [#14289](https://github.com/elastic/search-team/issues/14289), [#14452](https://github.com/elastic/search-team/issues/14452)

### Fixes [connectors-9.4.2-fixes]
* Fixed an issue where the Elasticsearch sink could dispatch bulk requests larger than the configured `chunk_max_mem_size`, triggering `413 Request Entity Too Large` errors or memory pressure on the cluster. [#4012](https://github.com/elastic/connectors/pull/4012), [#14453](https://github.com/elastic/search-team/issues/14453)
* Fixed a `TypeError: Issuer (iss) must be a string` crash that prevented GitHub App authentication from working with PyJWT 2.11.0 or later. [#4027](https://github.com/elastic/connectors/pull/4027), [#1881](https://github.com/elastic/sdh-search/issues/1881)
* Fixed a `ModuleNotFoundError: No module named 'pkg_resources'` crash that prevented the Microsoft SQL Server connector from starting a sync on the official Docker image. [#4015](https://github.com/elastic/connectors/pull/4015), [#4014](https://github.com/elastic/connectors/issues/4014)

## 9.4.1 [connectors-9.4.1-release-notes]

### Fixes [connectors-9.4.1-fixes]

* Fixes a bug for {{connectors-app}} Document Level Security, where the generated query filter used an incorrect subfield. [#4006](https://github.com/elastic/connectors/pull/4006), [#4005](https://github.com/elastic/connectors/issues/4005)

## 9.4.0 [connectors-9.4.0-release-notes]

### Fixes [connectors-9.4.0-fixes]
* Fixed a bug in the Network Drive connector where users from different domains with the same RID could inherit each other's document permissions. [#3973](https://github.com/elastic/connectors/pull/3973), [#3972](https://github.com/elastic/connectors/issues/3972)
* Fixed an issue with access control syncs crashing due to `noop` returned from `bulk` API was treated as a failure. [#3961](https://github.com/elastic/connectors/pull/3961), [#3957](https://github.com/elastic/connectors/issues/3957)
* Fixed a bug where using `id_columns` in advanced sync rules with mixed-case table or column names caused all documents to receive the same `_id`, resulting in document overwrites and only 1 document being indexed instead of the expected count. [#3885](https://github.com/elastic/connectors/pull/3885), [#3884](https://github.com/elastic/connectors/issues/3884)

## 9.3.5 [connectors-9.3.5-release-notes]

### Features and enhancements [connectors-9.3.5-features-enhancements]
* Tuned default Elasticsearch ingestion settings to better protect content-heavy connectors against bulk timeouts. Applies to self-managed, agent-managed, and Agentless deployments. [#4009](https://github.com/elastic/connectors/pull/4009), [#14289](https://github.com/elastic/search-team/issues/14289), [#14452](https://github.com/elastic/search-team/issues/14452)

### Fixes [connectors-9.3.5-fixes]
* Fixed a bug for {{connectors-app}} Document Level Security, where the generated query filter used an incorrect subfield. [#4006](https://github.com/elastic/connectors/pull/4006), [#4005](https://github.com/elastic/connectors/issues/4005)
* Fixed an issue where the Elasticsearch sink could dispatch bulk requests larger than the configured `chunk_max_mem_size`, triggering `413 Request Entity Too Large` errors or memory pressure on the cluster. [#4012](https://github.com/elastic/connectors/pull/4012), [#14453](https://github.com/elastic/search-team/issues/14453)
* Fixed a `TypeError: Issuer (iss) must be a string` crash that prevented GitHub App authentication from working with PyJWT 2.11.0 or later. [#4027](https://github.com/elastic/connectors/pull/4027), [#1881](https://github.com/elastic/sdh-search/issues/1881)

## 9.3.4 [connectors-9.3.4-release-notes]
There are no new features, enhancements, fixes, known issues, or deprecations associated with this release.

## 9.3.3 [connectors-9.3.3-release-notes]
* Fixed a bug in Network Drive connector where users from different domains with the same RID could inherit each other's document permissions. [#3973](https://github.com/elastic/connectors/pull/3973), [#3972](https://github.com/elastic/connectors/issues/3972)

## 9.2.8 [connectors-9.2.8-release-notes]
* Fixed a bug in Network Drive connector where users from different domains with the same RID could inherit each other's document permissions. [#3973](https://github.com/elastic/connectors/pull/3973), [#3972](https://github.com/elastic/connectors/issues/3972)

## 9.3.2 [connectors-9.3.2-release-notes]

### Fixes [connectors-9.3.2-fixes]
* Fixed a bug where using `id_columns` in advanced sync rules with mixed-case table or column names caused all documents to receive the same `_id`, resulting in document overwrites and only 1 document being indexed instead of the expected count.[#3885](https://github.com/elastic/connectors/pull/3885),[#3884](https://github.com/elastic/connectors/issues/3884)
* Fixed an issue with access control syncs crashing due to `noop` returned from `bulk` API was treated as a failure. [#3961](https://github.com/elastic/connectors/pull/3961), [#3957](https://github.com/elastic/connectors/issues/3957)

## 9.2.7 [connectors-9.2.7-release-notes]

### Fixes [connectors-9.2.7-fixes]
* Fixed a bug where using `id_columns` in advanced sync rules with mixed-case table or column names caused all documents to receive the same `_id`, resulting in document overwrites and only 1 document being indexed instead of the expected count. [#3885](https://github.com/elastic/connectors/pull/3885),[#3884](https://github.com/elastic/connectors/issues/3884)
* Fixed an issue with access control syncs crashing due to `noop` returned from `bulk` API was treated as a failure. [#3961](https://github.com/elastic/connectors/pull/3961), [#3957](https://github.com/elastic/connectors/issues/3957)

## 9.3.1 [connectors-9.3.1-release-notes]

### Fixes [connectors-9.3.1-fixes]
* Fixed an issue where MultiService would enter an unresponsive state instead of shutting down cleanly when a managed service crashed with an unhandled exception. ([#3940](https://github.com/elastic/connectors/pull/3940),[#3939](https://github.com/elastic/connectors/issues/3939))

## 9.2.6 [connectors-9.2.6-release-notes]

### Fixes [connectors-9.2.6-fixes]
* Fixed an issue where MultiService would enter an unresponsive  state instead of shutting down cleanly when a managed service crashed with an unhandled exception. ([#3940](https://github.com/elastic/connectors/pull/3940), [#3939](https://github.com/elastic/connectors/issues/3939))

## 9.3.0 [connectors-9.3.0-release-notes]

### Fixes [connectors-9.3.0-fixes]
* Fixed a bug in the Network Drive connector that caused connections to SMB servers to close prematurely, leading to errors when multiple connections were made to the same host. [#3868](https://github.com/elastic/connectors/pull/3868), [#3873](https://github.com/elastic/connectors/pull/3873)
* Fixed a serialization error in the PostgreSQL connector when handling `INET`, `CIDR`, `UUID`, and geometric types.[#3900](https://github.com/elastic/connectors/pull/3900), [#3879](https://github.com/elastic/connectors/issues/3879)

### Features and enhancements [connectors-9.3.0-features-enhancements]
* Added a new GitLab connector to sync Projects, Issues, Epics, Merge Requests, Releases, and README files. [#3770](https://github.com/elastic/connectors/pull/3770) [#11093](https://github.com/elastic/search-team/issues/11093)

## 9.2.5 [connectors-9.2.5-release-notes]

### Fixes [connectors-9.2.5-fixes]
* Fixed a serialization error in the PostgreSQL connector when handling `INET`, `CIDR`, `UUID`, and geometric types. [#3900](https://github.com/elastic/connectors/pull/3900), [#3879](https://github.com/elastic/connectors/issues/3879)

## 9.2.4 [connectors-9.2.4-release-notes]
There are no new features, enhancements, fixes, known issues, or deprecations associated with this release.

## 9.2.3 [connectors-9.2.3-release-notes]

### Fixes [connectors-9.2.3-fixes]
* Fixed a bug in the Network Drive connector that caused connections to SMB servers to close prematurely, leading to errors when multiple connections were made to the same host. [#3868](https://github.com/elastic/connectors/pull/3868), [#3873](https://github.com/elastic/connectors/pull/3873)

## 9.2.2 [connectors-9.2.2-release-notes]
There are no new features, enhancements, fixes, known issues, or deprecations associated with this release.

## 9.2.1 [connectors-9.2.1-release-notes]
There are no new features, enhancements, fixes, known issues, or deprecations associated with this release.

## 9.2.0 [connectors-9.2.0-release-notes]

### Features and enhancements [connectors-9.2.0-features-enhancements]
* Refactored pagination from OFFSET-based to keyset (primary-key) pagination in the MySQL connector. This delivers 3×+ faster syncs on large tables and modest gains on smaller ones. [#3719](https://github.com/elastic/connectors/pull/3719).

* Updated the Jira connector to use the new `/rest/api/3/search/jql` endpoint, ensuring compatibility with Jira’s latest API. [#3710](https://github.com/elastic/connectors/pull/3710).

## 9.1.10 [connectors-9.1.10-release-notes]
There are no new features, enhancements, fixes, known issues, or deprecations associated with this release.

## 9.1.9 [connectors-9.1.9-release-notes]

### Fixes [connectors-9.1.9-fixes]
* Fixed a bug in the Network Drive connector that caused connections to SMB servers to close prematurely, leading to errors when multiple connections were made to the same host. [#3868](https://github.com/elastic/connectors/pull/3868), [#3873](https://github.com/elastic/connectors/pull/3873)

## 9.1.8 [connectors-9.1.8-release-notes]
There are no new features, enhancements, fixes, known issues, or deprecations associated with this release.

## 9.1.7 [connectors-9.1.7-release-notes]
There are no new features, enhancements, fixes, known issues, or deprecations associated with this release.

## 9.1.6 [connectors-9.1.6-release-notes]

### Features and enhancements [connectors-9.1.6-features-enhancements]
* Idle Github connectors no longer excessively query set-up repositories, which reduces the number of calls to GitHub each connector makes and makes users less likely to hit GitHub API quotas. [#3708](https://github.com/elastic/connectors/pull/3708)

* In the Sharepoint Online connector, /contentstorage/ URLs are no longer synced. [#3630](https://github.com/elastic/connectors/pull/3630)

## 9.1.5 [connectors-9.1.5-release-notes]

### Features and enhancements [connectors-9.1.5-features-enhancements]
* Refactored pagination from OFFSET-based to keyset (primary-key) pagination in the MySQL connector. This delivers 3×+ faster syncs on large tables and modest gains on smaller ones. [#3719](https://github.com/elastic/connectors/pull/3719).

* Updated the Jira connector to use the new `/rest/api/3/search/jql` endpoint, ensuring compatibility with Jira’s latest API. [#3710](https://github.com/elastic/connectors/pull/3710).

## 9.1.4 [connectors-9.1.4-release-notes]

### Features and enhancements [connectors-9.1.4-features-enhancements]
* Reduced API calls during field validation with caching, improving sync performance in Salesforce connector. [#3668](https://github.com/elastic/connectors/pull/3668).

## 9.1.3 [connectors-9.1.3-release-notes]
There are no new features, enhancements, fixes, known issues, or deprecations associated with this release.

## 9.1.2 [connectors-9.1.2-release-notes]
There are no new features, enhancements, fixes, known issues, or deprecations associated with this release.

## 9.1.1 [connectors-9.1.1-release-notes]

### Fixes [connectors-9.1.1-fixes]

:::{dropdown} Resolves missing access control for “Everyone Except External Users” in SharePoint connector

Permissions granted to the `Everyone Except External Users` group were previously ignored, causing incomplete access control metadata in documents. This occurred because the connector did not recognize the group’s login name format.
[#3577](https://github.com/elastic/connectors/pull/3577) resolves this issue by recognizing the group’s login format and correctly applying its permissions to document access control metadata.
:::

## 9.1.0 [connectors-9.1.0-release-notes]
There are no new features, enhancements, fixes, known issues, or deprecations associated with this release.

## 9.0.8 [connectors-9.0.8-release-notes]

### Features and enhancements [connectors-9.0.8-features-enhancements]
* Refactored pagination from OFFSET-based to keyset (primary-key) pagination in the MySQL connector. This delivers 3×+ faster syncs on large tables and modest gains on smaller ones. [#3719](https://github.com/elastic/connectors/pull/3719).

* Updated the Jira connector to use the new `/rest/api/3/search/jql` endpoint, ensuring compatibility with Jira’s latest API. [#3710](https://github.com/elastic/connectors/pull/3710).

## 9.0.7 [connectors-9.0.7-release-notes]

### Features and enhancements [connectors-9.0.7-features-enhancements]
* Reduced API calls during field validation with caching, improving sync performance in Salesforce connector. [#3668](https://github.com/elastic/connectors/pull/3668).

## 9.0.6 [connectors-9.0.6-release-notes]
No changes since 9.0.5

## 9.0.5 [connectors-9.0.5-release-notes]

### Fixes [connectors-9.0.5-fixes]

:::{dropdown} Resolves missing access control for `Everyone Except External Users` in SharePoint connector
Permissions granted to the `Everyone Except External Users` group were previously ignored, causing incomplete access control metadata in documents. This occurred because the connector did not recognize the group’s login name format. [#3577](https://github.com/elastic/connectors/pull/3577) resolves this issue by recognizing the group’s login format and correctly applying its permissions to document access control metadata.
:::

## 9.0.4 [connectors-9.0.4-release-notes]
No changes since 9.0.3

## 9.0.3 [connectors-9.0.3-release-notes]

### Features and enhancements [connectors-9.0.3-features-enhancements]

Improve UUID handling by correctly parsing type 4 UUIDs and skipping unsupported type 3 with a warning. See [#3459](https://github.com/elastic/connectors/pull/3459).

## 9.0.2 [connectors-9.0.2-release-notes]
No changes since 9.0.1

## 9.0.1 [connectors-9.0.1-release-notes]
No changes since 9.0.0

## 9.0.0 [connectors-9.0.0-release-notes]

### Features and enhancements [connectors-9.0.0-features-enhancements]

* Switched the default ingestion pipeline from `ent-search-generic-ingestion` to `search-default-ingestion`. The pipelines are functionally identical; only the name has changed to align with the deprecation of Enterprise Search. [#3049](https://github.com/elastic/connectors/pull/3049)
* Removed opinionated index mappings and settings from Connectors. Going forward, indices will use Elastic’s default mappings and settings, rather than legacy App Search–optimized ones. To retain the previous behavior, create the index manually before pointing a connector to it. [#3013](https://github.com/elastic/connectors/pull/3013)

### Fixes [connectors-9.0.0-fixes]

* Fixed an issue where full syncs could delete newly ingested documents if the document ID from the third-party source was numeric. [#3031](https://github.com/elastic/connectors/pull/3031)
* Fixed a bug where the Confluence connector failed to download some blog post documents due to unexpected response formats. [#2984](https://github.com/elastic/connectors/pull/2984)
* Fixed a bug in the Outlook connector where deactivated users could cause syncs to fail. [#2967](https://github.com/elastic/connectors/pull/2967)
* Resolved an issue where Network Drive connectors had trouble connecting to SMB 3.1.1 shares. [#2852](https://github.com/elastic/connectors/pull/2852)

% ## Breaking changes [connectors-9.0.0-breaking-changes]
% ## Deprications [connectorsch-9.0.0-deprecations]
% ## Known issues [connectors-9.0.0-known-issues]

