---
applies_to:
  stack: ga
  serverless:
    elasticsearch: ga
mapped_pages:
  - https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-usage.html
---

# Content crawlers UI [es-connectors-usage]

:::{include} _snippets/content-crawlers-rename-note.md
:::

This document describes operations available to content crawlers using the UI.

In the Kibana or Serverless UI, find **{{content-crawlers-app}}** (or **Content connectors** in earlier versions) using the [global search field](docs-content://explore-analyze/query-filter/filtering.md#_finding_your_apps_and_objects). Here, you can view a summary of all your content crawlers and sync jobs, and create new content crawlers.

::::{note}
:applies_to: serverless: ga

The content crawlers UI doesn't include the **Documents**, **Mappings**, or **Sync rules** tabs. Use the [connector APIs]({{es-apis}}group/endpoint-connector) to manage sync rules.
::::

::::{tip}
In 8.12 we introduced a set of [connector APIs]({{es-apis}}group/endpoint-connector) to create and manage Elastic content crawlers and sync jobs, along with a [CLI tool](https://github.com/elastic/connectors/blob/main/docs/CLI.md). Use these tools if you’d like to work with content crawlers and sync jobs programmatically, without using the UI.

::::



## Create and configure content crawlers [es-connectors-usage-index-create]

Your content crawler writes data to an {{es}} index.

To create [self-managed content crawlers](/reference/search-connectors/self-managed-connectors.md):
1. Use the [global search field](docs-content:///explore-analyze/find-and-organize/find-apps-and-objects.md) to find **{{content-crawlers-app}}** (or **Content connectors** in earlier versions), then select it from the results.
2. On the **Elasticsearch content crawlers** page (**Elasticsearch connectors** in earlier versions), select **New Content Crawler** (or **New Connector** in earlier versions).
Once you’ve chosen the data source type you’d like to sync, you’ll be prompted to create an {{es}} index.

## Manage content crawler indices [es-connectors-usage-indices]

View and manage all Elasticsearch indices managed by content crawlers.

In the {{kib}} UI, use the [global search field](docs-content:///explore-analyze/find-and-organize/find-apps-and-objects.md) to find **{{content-crawlers-app}}** (or **Content connectors** in earlier versions), then select it from the results.
Here, you can view a list of content crawler indices and their attributes, including content crawler type health and ingestion status.

Within this interface, you can choose to view the details for each existing index or delete an index. Or, you can [create a new content crawler index](#es-connectors-usage-index-create).

These operations require access to Kibana and additional index privileges.


## Customize content crawler index mappings and settings [es-connectors-usage-index-create-configure-existing-index]

{{es}} stores your data as documents in an index. Each index is made up of a set of fields and each field has a type (such as `keyword`, `boolean`, or `date`).

Mapping is the process of defining how a document, and the fields it contains, are stored and indexed. Content crawlers use [dynamic mapping](docs-content://manage-data/data-store/mapping/dynamic-field-mapping.md) to automatically create mappings based on the data fetched from the source.

Index settings are configurations that can be adjusted on a per-index basis. They control things like the index’s performance, the resources it uses, and how it should handle operations.

When you create an index with a content crawler, the index is created with default search-optimized field template mappings and index settings. Mappings for specific fields are then dynamically created based on the data fetched from the source.

You can inspect your index mappings in the following ways:

* In the {{kib}} UI:
1. Go to the **Index Management** page using the navigation menu or the [global search field](docs-content:///explore-analyze/find-and-organize/find-apps-and-objects.md).
2. Select the index you want to work with and then the **Mappings** tab.

* By API: Use the [get mapping API]({{es-apis}}operation/operation-indices-get-mapping).
You can manually **edit** the mappings and settings via the {{es}} APIs:

* Use the [put mapping API]({{es-apis}}operation/operation-indices-put-mapping) to update index mappings.
* Use the [update index settings API]({{es-apis}}operation/operation-indices-put-settings) to update index settings.

It’s important to note that these updates are more complex when the index already contains data.

Refer to the following sections for more information.


### Customize mappings and settings before syncing data [es-connectors-usage-index-create-configure-existing-index-no-data]

Updating mappings and settings is simpler when your index has no data. If you create and attach a *new* index while setting up a content crawler, you can customize the mappings and settings before syncing data, using the APIs mentioned earlier.


### Customize mappings and settings after syncing data [es-connectors-usage-index-create-configure-existing-index-have-data]

Once data has been added to {{es}} using dynamic mappings, you can’t directly update existing field mappings. If you’ve already synced data into an index and want to change the mappings, you’ll need to [reindex your data]({{es-apis}}operation/operation-reindex).

The workflow for these updates is as follows:

1. [Create]({{es-apis}}operation/operation-indices-create) a new index with the desired mappings and settings.
2. [Reindex]({{es-apis}}operation/operation-reindex) your data from the old index into this new index.
3. Delete the old index.
4. (Optional) Use an [alias](docs-content://manage-data/data-store/aliases.md), if you want to retain the old index name.
5. Attach your content crawler to the new index or alias.


## Manage recurring syncs [es-connectors-usage-syncs-recurring]

After creating an index to be managed by a content crawler, you can configure automatic, recurring syncs.

In the {{kib}} UI, use the [global search field](docs-content:///explore-analyze/find-and-organize/find-apps-and-objects.md) to find **{{content-crawlers-app}}** (or **Content connectors** in earlier versions), then select it from the results.
Choose the content crawler and then the **Scheduling** tab.

Within this interface, you can enable or disable scheduled:

1. Full content syncs
2. Incremental content syncs (if supported)
3. Access control syncs (if supported)

When enabled, you can additionally manage the sync schedule.

This operation requires access to Kibana and the `write` [indices privilege^](/reference/elasticsearch/security-privileges.md) for the `.elastic-connectors` index.

Alternatively, you can [sync once](#es-connectors-usage-syncs-manual).

After you enable recurring syncs or sync once, the first sync will begin. (There may be a short delay before the content crawler service begins the first sync.) You may want to [view the index details](#es-connectors-usage-index-view) to see the status or errors, or [view the synced documents](#es-connectors-usage-documents).


## Sync once [es-connectors-usage-syncs-manual]

After creating the index to be managed by a content crawler, you can request a single sync at any time.

In the {{kib}} UI, use the [global search field](docs-content:///explore-analyze/find-and-organize/find-apps-and-objects.md) to find **{{content-crawlers-app}}** (or **Content connectors** in earlier versions), then select it from the results.
Then choose the content crawler to sync.

Regardless of which tab is active, the **Sync** button is always visible in the top right. Choose this button to reveal sync options:

1. Full content
2. Incremental content (if supported)
3. Access control (if supported)

Choose one of the options to request a sync. There may be a short delay before the content crawler service begins the sync.

This operation requires access to Kibana and the `write` [indices privilege^](/reference/elasticsearch/security-privileges.md) for the `.elastic-connectors` index.


## Cancel sync [es-connectors-usage-syncs-cancel]

After a sync has started, you can cancel the sync before it completes.

In the {{kib}} UI, use the [global search field](docs-content:///explore-analyze/find-and-organize/find-apps-and-objects.md) to find **{{content-crawlers-app}}** (or **Content connectors** in earlier versions), then select it from the results.
Then choose the content crawler with the running sync.

Regardless of which tab is active, the **Sync** button is always visible in the top right. Choose this button to reveal sync options, and choose **Cancel Syncs** to cancel active syncs. This will cancel the running job, and marks all *pending* and *suspended* jobs as canceled as well. (There may be a short delay before the content crawler service cancels the syncs.)

This operation requires access to Kibana and the `write` [indices privilege^](/reference/elasticsearch/security-privileges.md) for the `.elastic-connectors` and `.elastic-connectors-sync-jobs` index.


## View status [es-connectors-usage-index-view]

View the index details to see a variety of information that communicate the status of the index and content crawler.

In the {{kib}} UI, use the [global search field](docs-content:///explore-analyze/find-and-organize/find-apps-and-objects.md) to find **{{content-crawlers-app}}** (or **Content connectors** in earlier versions), then select it from the results.
Then choose the content crawler to view.

The **Overview** tab presents a variety of information, including:

* General information about the content crawler index, for example: name, description, ingestion type, content crawler type, and language analyzer.
* Any errors affecting the content crawler or sync process.
* The current ingestion status (see below for possible values).
* The current document count.

Possible values of ingestion status include:

* Incomplete - A content crawler that is not configured yet.
* Configured - A content crawler that is configured.
* Connected - A content crawler that can successfully connect to a data source.
* Error - A content crawler that failed to connect to the data source.
* Content crawler failure - A content crawler that has not seen any update for more than 30 minutes.
* Sync failure - A content crawler that failed in the last sync job.

This tab also displays the recent sync history, including sync status.
Possible values of sync status include:

* Sync pending - The initial job status, the job is pending to be picked up.
* Sync in progress - The job is running.
* Canceling sync - Cancelation of the job has been requested.
* Sync canceled - The job was canceled
* Sync suspended - The job was suspended due to service shutdown, and it can be resumed when the service restarts.
* Sync complete - The job completed successfully.
* Sync failure - The job failed.

For each sync, choose the `view` button to display the job details, including:

* The job ID
* Document stats, including: number of documents added/deleted, total number of documents, and volume of documented added
* Event logs
* Sync rules that were active when the sync was requested
* Pipelines that were active when the sync was requested

This operation requires access to Kibana and the `read` [indices privilege^](/reference/elasticsearch/security-privileges.md) for the `.elastic-connectors` index.


## View documents [es-connectors-usage-documents]
:applies_to: stack: ga

View the documents the content crawler has synced from the data. Additionally, view the index mappings to determine the current document schema.

In the {{kib}} UI, use the [global search field](docs-content:///explore-analyze/find-and-organize/find-apps-and-objects.md) to find **{{content-crawlers-app}}** (or **Content connectors** in earlier versions), then select it from the results.
Select the content crawler then the **Documents** tab to view the synced documents. Choose the **Mappings** tab to view the index mappings that were created by the content crawler.

When setting up a new content crawler, ensure you are getting the documents and fields you were expecting from the data source. If not, see [Troubleshooting](/reference/search-connectors/es-connectors-troubleshooting.md) for help.

These operations require access to Kibana and the `read` and `manage` [indices privileges^](/reference/elasticsearch/security-privileges.md) for the index containing the documents.

See [Security](/reference/search-connectors/es-connectors-security.md) for security details.


## Manage sync rules [es-connectors-usage-sync-rules]

Use [sync rules](/reference/search-connectors/es-sync-rules.md) to limit which documents are fetched from the data source, or limit which fetched documents are stored in Elastic.

::::{applies-switch}

:::{applies-item} stack: ga
In the {{kib}} UI, use the [global search field](docs-content:///explore-analyze/find-and-organize/find-apps-and-objects.md) to find **{{content-crawlers-app}}** (or **Content connectors** in earlier versions), then select it from the results.
Then choose the index to manage and choose the **Sync rules** tab.
:::

:::{applies-item} serverless: ga
Use the [update connector filtering API]({{es-apis}}operation/operation-connector-update-filtering) to define sync rules.
:::

::::


## Manage ingest pipelines [es-connectors-usage-pipelines]

Use [ingest pipelines](docs-content://solutions/search/ingest-for-search.md) to transform fetched data before it is stored in Elastic.

In the {{kib}} UI, use the [global search field](docs-content:///explore-analyze/find-and-organize/find-apps-and-objects.md) to find **{{content-crawlers-app}}** (or **Content connectors** in earlier versions), then select it from the results.
Then choose the content crawler and view its **Pipelines** tab.
