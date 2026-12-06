---
navigation_title: "S3"
mapped_pages:
  - https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-s3.html
---

# Elastic S3 content crawler reference [es-connectors-s3]

:::{include} _snippets/content-crawlers-rename-note.md
:::

The *Elastic S3 content crawler* is a [content crawler](/reference/search-connectors/index.md) for [Amazon S3](https://aws.amazon.com/s3/) data sources.

## **Self-managed content crawler reference** [es-connectors-s3-connector-client-reference]

### Availability and prerequisites [es-connectors-s3-client-prerequisites]

This content crawler is available as a self-managed content crawler. This self-managed content crawler is compatible with Elastic versions **8.6.0+**. To use this content crawler, satisfy all [self-managed content crawler requirements](/reference/search-connectors/self-managed-connectors.md).


### Create a Amazon S3 content crawler [es-connectors-s3-create-connector-client]


#### Use the UI [es-connectors-s3-client-create-use-the-ui]

To create a new Amazon S3 content crawler:

1. In the {{kib}} UI, find **{{content-crawlers-app}}** (or **Content connectors** in earlier versions) using the [global search field](docs-content://explore-analyze/query-filter/filtering.md#_finding_your_apps_and_objects), then select **New Content Crawler** (or **New Connector** in earlier versions).
2. Follow the instructions to create a new  **Amazon S3** self-managed content crawler.


#### Use the API [es-connectors-s3-client-create-use-the-api]

You can use the {{es}} [Create connector API](https://www.elastic.co/docs/api/doc/elasticsearch/group/endpoint-connector) to create a new self-managed Amazon S3 self-managed content crawler.

For example:

```console
PUT _connector/my-s3-connector
{
  "index_name": "my-elasticsearch-index",
  "name": "Content synced from Amazon S3",
  "service_type": "s3"
}
```
% TEST[skip:can’t test in isolation]

:::::{dropdown} You’ll also need to create an API key for the content crawler to use.
::::{note}
The user needs the cluster privileges `manage_api_key`, `manage_connector` and `write_connector_secrets` to generate API keys programmatically.

::::


To create an API key for the content crawler:

1. Run the following command, replacing values where indicated. Note the `encoded` return values from the response:

    ```console
    POST /_security/api_key
    {
      "name": "connector_name-connector-api-key",
      "role_descriptors": {
        "connector_name-connector-role": {
          "cluster": [
            "monitor",
            "manage_connector"
          ],
          "indices": [
            {
              "names": [
                "index_name",
                ".search-acl-filter-index_name",
                ".elastic-connectors*"
              ],
              "privileges": [
                "all"
              ],
              "allow_restricted_indices": false
            }
          ]
        }
      }
    }
    ```

2. Update your `config.yml` file with the API key `encoded` value.

:::::


Refer to the [{{es}} API documentation](https://www.elastic.co/docs/api/doc/elasticsearch/group/endpoint-connector) for details of all available Connector APIs.


### Usage [es-connectors-s3-client-usage]

To use this content crawler as a **self-managed content crawler**, see [*Self-managed content crawlers*](/reference/search-connectors/self-managed-connectors.md).

For additional operations, see [*Content crawlers UI in {{kib}}*](/reference/search-connectors/connectors-ui-in-kibana.md).

S3 users will also need to [Create an IAM identity](#es-connectors-s3-client-usage-create-iam)


#### Create an IAM identity [es-connectors-s3-client-usage-create-iam]

Users need to create an IAM identity to use this content crawler as a **self-managed content crawler**. Refer to [the AWS documentation](https://docs.aws.amazon.com/IAM/latest/UserGuide/getting-set-up.html).

The [policy](https://docs.aws.amazon.com/IAM/latest/UserGuide/access_policies.html) associated with the IAM identity must have the following **AWS permissions**:

* `ListAllMyBuckets`
* `ListBucket`
* `GetBucketLocation`
* `GetObject`


### Compatibility [es-connectors-s3-client-compatibility]

Currently the content crawler does not support S3-compatible vendors.


### Configuration [es-connectors-s3-client-configuration]




The following configuration fields are required to **set up** the content crawler:

`buckets`
:   List of S3 bucket names. `*` will fetch data from all buckets. Examples:

    * `testbucket, prodbucket`
    * `testbucket`
    * `*`


::::{note}
This field is ignored when using advanced sync rules.

::::


`aws_access_key_id`
:   Access Key ID for the AWS identity that will be used for bucket access.

`aws_secret_access_key`
:   Secret Access Key for the AWS identity that will be used for bucket access.

`read_timeout`
:   The `read_timeout` for Amazon S3. Default value is `90`.

`connect_timeout`
:   Connection timeout for crawling S3. Default value is `90`.

`max_attempts`
:   Maximum retry attempts. Default value is `5`.

`page_size`
:   Page size for iterating bucket objects in Amazon S3. Default value is `100`.


### Deployment using Docker [es-connectors-s3-client-docker]

You can deploy the Amazon S3 content crawler as a self-managed content crawler using Docker. Follow these instructions.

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
    service_type: s3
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



### Documents and syncs [es-connectors-s3-client-documents-syncs]

::::{note}
* Content from files bigger than 10 MB won’t be extracted by default. You can use the [self-managed local extraction service](/reference/search-connectors/es-connectors-content-extraction.md#es-connectors-content-extraction-local) to handle larger binary files.
* Permissions are not synced. **All documents** indexed to an Elastic deployment will be visible to **all users with access** to that Elastic Deployment.

::::



### Sync rules [es-connectors-s3-client-sync-rules]

[Basic sync rules](/reference/search-connectors/es-sync-rules.md#es-sync-rules-basic) are identical for all content crawlers and are available by default.


#### Advanced sync rules [es-connectors-s3-client-sync-rules-advanced]

::::{note}
A [full sync](/reference/search-connectors/content-syncs.md#es-connectors-sync-types-full) is required for advanced sync rules to take effect.

::::


Advanced sync rules are defined through a source-specific DSL JSON snippet.

Use advanced sync rules to filter data to be fetched from Amazon S3 buckets. They take the following parameters:

1. `bucket`: S3 bucket the rule applies to.
2. `extension` (optional): Lists which file types to sync. Defaults to syncing all types.
3. `prefix` (optional): String of prefix characters. The content crawler will fetch file and folder data that matches the string. Defaults to `""` (syncs all bucket objects).

$$$es-connectors-s3-client-sync-rules-advanced-examples$$$
**Advanced sync rules examples**

**Fetching files and folders recursively by prefix**

**Example**: Fetch files/folders in `folder1/docs`.

```js
[
  {
    "bucket": "bucket1",
    "prefix": "folder1/docs"
  }

]
```
% NOTCONSOLE

**Example**: Fetch files/folder starting with `folder1`.

```js
[
  {
    "bucket": "bucket2",
    "prefix": "folder1"
  }
]
```
% NOTCONSOLE

**Fetching files and folders by specifying extensions**

**Example**: Fetch all objects which start with `abc` and then filter using file extensions.

```js
[
  {
    "bucket": "bucket2",
    "prefix": "abc",
    "extension": [".txt", ".png"]
  }
]
```
% NOTCONSOLE


### Content extraction [es-connectors-s3-client-content-extraction]

See [Content extraction](/reference/search-connectors/es-connectors-content-extraction.md).


### End-to-end testing [es-connectors-s3-client-testing]

The connector framework enables operators to run functional tests against a real data source. Refer to [Content crawler testing](/reference/search-connectors/self-managed-connectors.md#es-build-connector-testing) for more details.

To execute a functional test for the Amazon S3 **self-managed content crawler**, run the following command:

```shell
make ftest NAME=s3
```

By default, this will use a medium-sized dataset. To make the test faster add the `DATA_SIZE=small` argument:

```shell
make ftest NAME=s3 DATA_SIZE=small
```


### Known issues [es-connectors-s3-client-known-issues]

There are no known issues for this content crawler.

See [Known issues](/release-notes/known-issues.md) for any issues affecting all content crawlers.


### Troubleshooting [es-connectors-s3-client-troubleshooting]

See [Troubleshooting](/reference/search-connectors/es-connectors-troubleshooting.md).


### Security [es-connectors-s3-client-security]

See [Security](/reference/search-connectors/es-connectors-security.md).


### Framework and source [es-connectors-s3-client-source]

This content crawler is built with the [Elastic connector framework](https://github.com/elastic/connectors/tree/main).

View the [source code for this content crawler](https://github.com/elastic/connectors/tree/main/app/connectors_service/connectors/sources/s3) (branch *main*, compatible with Elastic *9.0*).