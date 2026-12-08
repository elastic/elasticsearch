---
navigation_title: "Google Cloud Storage"
mapped_pages:
  - https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-google-cloud.html
---

# Google Cloud Storage content crawler [es-connectors-google-cloud]

:::{include} _snippets/content-crawlers-rename-note.md
:::


The *Elastic Google Cloud Storage content crawler* is a [content crawler](/reference/search-connectors/index.md) for [Google Cloud Storage](https://cloud.google.com/storage) data sources.

## **Self-managed content crawler reference** [es-connectors-google-cloud-connector-client-reference]

### Availability and prerequisites [es-connectors-google-cloud-client-availability-prerequisites]

This content crawler is available as a self-managed content crawler. This self-managed content crawler is compatible with Elastic versions **8.6.0+**. To use this content crawler, satisfy all [self-managed content crawler requirements](/reference/search-connectors/self-managed-connectors.md).


### Usage [es-connectors-google-cloud-client-usage]

The Google Cloud Storage service account must have (at least) the following scopes and roles:

* `resourcemanager.projects.get`
* `serviceusage.services.use`
* `storage.buckets.list`
* `storage.objects.list`
* `storage.objects.get`

Google Cloud Storage service account credentials are stored in a JSON file.


### Configuration [es-connectors-google-cloud-client-configuration]




The following configuration fields are required to set up the content crawler:

`buckets`
:   List of buckets to index. `*` will index all buckets.

`service_account_credentials`
:   The service account credentials generated from Google Cloud Storage (JSON string). Refer to the [Google Cloud documentation](https://developers.google.com/workspace/guides/create-credentials#create_credentials_for_a_service_account) for more information.

`retry_count`
:   The number of retry attempts after a failed call to Google Cloud Storage. Default value is `3`.


### Deployment using Docker [es-connectors-google-cloud-client-docker]

You can deploy the Google Cloud Storage content crawler as a self-managed content crawler using Docker. Follow these instructions.

::::{dropdown} Step 1: Download sample configuration file
Download the sample configuration file. You can either download it manually or run the following command:

```sh
curl https://raw.githubusercontent.com/elastic/connectors/main/app/connectors_service/config.yml.example --output ~/connectors-config/config.yml
```
% NOTCONSOLE

Remember to update the `--output` argument value if your directory name is different, or you want to use a different config file name.

::::


::::{dropdown} Step 2: Update the configuration file for your self-managed content crawler
Update the configuration file with the following settings to match your environment:

* `elasticsearch.host`
* `elasticsearch.api_key`
* `connectors`

If you’re running the content crawler service against a Dockerized version of Elasticsearch and Kibana, your config file will look like this:

```yaml
# When connecting to your cloud deployment you should edit the host value
elasticsearch.host: http://host.docker.internal:9200
elasticsearch.api_key: <ELASTICSEARCH_API_KEY>

connectors:
  -
    connector_id: <CONNECTOR_ID_FROM_KIBANA>
    service_type: google_cloud_storage
    api_key: <CONNECTOR_API_KEY_FROM_KIBANA> # Optional. If not provided, the content crawler will use the elasticsearch.api_key instead
```

Using the `elasticsearch.api_key` is the recommended authentication method. However, you can also use `elasticsearch.username` and `elasticsearch.password` to authenticate with your Elasticsearch instance.

Note: You can change other default configurations by simply uncommenting specific settings in the configuration file and modifying their values.

::::


:::::{dropdown} Step 3: Run the Docker image
Run the Docker image with the content crawler service using the following command:

:::{include} _snippets/connectors-docker-run.md
:::

:::::


Refer to [`DOCKER.md`](https://github.com/elastic/connectors/tree/main/docs/DOCKER.md) in the `elastic/connectors` repo for more details.

Find all available Docker images in the [official registry](https://www.docker.elastic.co/r/integrations/elastic-connectors).

::::{tip}
We also have a quickstart self-managed option using Docker Compose, so you can spin up all required services at once: Elasticsearch, Kibana, and the content crawler service. Refer to this [README](https://github.com/elastic/connectors/tree/main/scripts/stack#readme) in the `elastic/connectors` repo for more information.

::::



### Documents and syncs [es-connectors-google-cloud-client-documents-syncs]

The content crawler will fetch all buckets and paths the service account has access to.

The `Owner` field is not fetched as `read_only` scope doesn’t allow the content crawler to fetch IAM information.

::::{note}
* Content from files bigger than 10 MB won’t be extracted by default. You can use the [self-managed local extraction service](/reference/search-connectors/es-connectors-content-extraction.md#es-connectors-content-extraction-local) to handle larger binary files.
* Permission are not synced. All documents indexed to an Elastic deployment will be visible to all users with access to that Elastic Deployment.

::::



#### Sync types [es-connectors-google-cloud-client-sync-types]

[Full syncs](/reference/search-connectors/content-syncs.md#es-connectors-sync-types-full) are supported by default for all content crawlers.

This content crawler also supports [incremental syncs](/reference/search-connectors/content-syncs.md#es-connectors-sync-types-incremental).


### Sync rules [es-connectors-google-cloud-client-sync-rules]

[Basic sync rules](/reference/search-connectors/es-sync-rules.md#es-sync-rules-basic) are identical for all content crawlers and are available by default.

Advanced sync rules are not available for this content crawler in the present version. Currently filtering is controlled by ingest pipelines.


### Content extraction [es-connectors-google-cloud-client-content-extraction]

See [Content extraction](/reference/search-connectors/es-connectors-content-extraction.md).


### End-to-end testing [es-connectors-google-cloud-client-client-operations-testing]

The connector framework enables operators to run functional tests against a real data source. Refer to [Content crawler testing](/reference/search-connectors/self-managed-connectors.md#es-build-connector-testing) for more details.

To perform E2E testing for the Google Cloud Storage content crawler, run the following command:

```shell
$ make ftest NAME=google_cloud_storage
```

For faster tests, add the `DATA_SIZE=small` flag:

```shell
make ftest NAME=google_cloud_storage DATA_SIZE=small
```


### Known issues [es-connectors-google-cloud-client-known-issues]

There are currently no known issues for this content crawler.


### Troubleshooting [es-connectors-google-cloud-client-troubleshooting]

See [Troubleshooting](/reference/search-connectors/es-connectors-troubleshooting.md).


### Security [es-connectors-google-cloud-client-security]

See [Security](/reference/search-connectors/es-connectors-security.md).


### Framework and source [es-connectors-google-cloud-client-source]

This content crawler is built with the [Elastic connector framework](https://github.com/elastic/connectors/tree/main).

View the [source code for this content crawler](https://github.com/elastic/connectors/tree/main/app/connectors_service/connectors/sources/google_cloud_storage) (branch *main*, compatible with Elastic *9.0*).



