---
navigation_title: "ServiceNow"
mapped_pages:
  - https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-servicenow.html
---

# Elastic ServiceNow content crawler reference [es-connectors-servicenow]

:::{include} _snippets/content-crawlers-rename-note.md
:::


The *Elastic ServiceNow content crawler* is a [content crawler](/reference/search-connectors/index.md) for [ServiceNow](https://www.servicenow.com).

This content crawler is written in Python using the [Elastic connector framework](https://github.com/elastic/connectors/tree/main).

View the [**source code** for this content crawler](https://github.com/elastic/connectors/tree/main/app/connectors_service/connectors/sources/servicenow) (branch *main*, compatible with Elastic *9.0*).

## **Self-managed content crawler** [es-connectors-servicenow-connector-client-reference]

### Availability and prerequisites [es-connectors-servicenow-client-availability-prerequisites]

The ServiceNow content crawler was introduced in Elastic version 8.9.0. This content crawler is available as a self-managed content crawler. To use this content crawler as a self-managed content crawler, satisfy all [self-managed content crawler requirements](/reference/search-connectors/self-managed-connectors.md).


### Create a ServiceNow content crawler [es-connectors-servicenow-create-connector-client]


#### Use the UI [es-connectors-servicenow-client-create-use-the-ui]

To create a new ServiceNow content crawler:

1. In the {{kib}} UI, find **{{content-crawlers-app}}** (or **Content connectors** in earlier versions) using the [global search field](docs-content://explore-analyze/query-filter/filtering.md#_finding_your_apps_and_objects), then select **New Content Crawler** (or **New Connector** in earlier versions).
2. Follow the instructions to create a new  **ServiceNow** self-managed content crawler.


#### Use the API [es-connectors-servicenow-client-create-use-the-api]

You can use the {{es}} [Create connector API](https://www.elastic.co/docs/api/doc/elasticsearch/group/endpoint-connector) to create a new self-managed ServiceNow self-managed content crawler.

For example:

```console
PUT _connector/my-servicenow-connector
{
  "index_name": "my-elasticsearch-index",
  "name": "Content synced from ServiceNow",
  "service_type": "servicenow"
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


### Usage [es-connectors-servicenow-client-usage]

To use this content crawler as a **self-managed content crawler**, use the **Customized content crawler** workflow.

For additional operations, see [Usage](/reference/search-connectors/connectors-ui-in-kibana.md).


### Compatibility [es-connectors-servicenow-client-compatibility]

The ServiceNow content crawler is compatible with the following versions of ServiceNow:

* ServiceNow "Tokyo"
* ServiceNow "San Diego"
* ServiceNow "Rome"
* ServiceNow "Utah"
* ServiceNow "Vancouver"
* ServiceNow "Washington"
* ServiceNow "Xanadu"


### Configuration [es-connectors-servicenow-client-configuration]

The following configuration fields are required to set up the content crawler:

`url`
:   The host url of the ServiceNow instance.

`username`
:   The username of the account for ServiceNow.

`password`
:   The password of the account used for ServiceNow.

`services`
:   Comma-separated list of services to fetch data from ServiceNow. If the value is `*`, the content crawler will fetch data from the list of basic services provided by ServiceNow:

    * [User](https://www.servicenow.com/docs/bundle/vancouver-platform-administration/page/administer/roles/concept/user.html)
    * [Incident](https://www.servicenow.com/docs/bundle/vancouver-it-service-management/page/product/incident-management/concept/c_IncidentManagement.html)
    * [Requested Item](https://www.servicenow.com/docs/bundle/vancouver-servicenow-platform/page/use/service-catalog-requests/task/t_AddNewRequestItems.html)
    * [Knowledge](https://www.servicenow.com/docs/bundle/vancouver-servicenow-platform/page/product/knowledge-management/concept/c_KnowledgeHomepage.html)
    * [Change request](https://www.servicenow.com/docs/bundle/vancouver-it-service-management/page/product/change-management/task/t_CreateAChange.html)

        ::::{note}
        If you have configured a custom service, the `*` value will not fetch data from the basic services above by default. In this case you’ll need to mention these service names explicitly.

        ::::


        Default value is `*`. Examples:

    * `User, Incident, Requested Item, Knowledge, Change request`
    * `*`


`retry_count`
:   The number of retry attempts after a failed request to ServiceNow. Default value is `3`.

`concurrent_downloads`
:   The number of concurrent downloads for fetching the attachment content. This speeds up the content extraction of attachments. Defaults to `10`.

`use_text_extraction_service`
:   Requires a separate deployment of the [Elastic Text Extraction Service](/reference/search-connectors/es-connectors-content-extraction.md#es-connectors-content-extraction-local). Requires that ingest pipeline settings disable text extraction. Default value is `False`.

`use_document_level_security`
:   Restrict access to documents based on a user’s permissions. Refer to [Document level security](#es-connectors-servicenow-client-dls) for more details.

`expand_role_members`
:   Available when document level security is enabled. When enabled, ServiceNow role members are written individually onto each document’s access control list. For large tenants, turn this off to store compact `role_id:` tokens on documents instead. Membership is resolved during access control syncs. Default value is `True`. Changing this setting requires a full content sync and access control sync. Introduced in 9.4.7, 9.5.4, and 9.6.


### Documents and syncs [es-connectors-servicenow-client-documents-syncs]

All services and records the user has access to will be indexed according to the configurations provided. The content crawler syncs the following ServiceNow object types:

* Records
* Attachments

::::{note}
* Content from files bigger than 10 MB won’t be extracted. Use the [self-managed local extraction service](/reference/search-connectors/es-connectors-content-extraction.md#es-connectors-content-extraction-local) to handle larger binary files.
* Permissions are not synced by default. You must enable [document level security](/reference/search-connectors/document-level-security.md). Otherwise, **all documents** indexed to an Elastic deployment will be visible to **all users with access** to that Elastic Deployment.

::::



#### Sync types [es-connectors-servicenow-client-sync-types]

[Full syncs](/reference/search-connectors/content-syncs.md#es-connectors-sync-types-full) are supported by default for all content crawlers.

This content crawler also supports [incremental syncs](/reference/search-connectors/content-syncs.md#es-connectors-sync-types-incremental).


### Document level security [es-connectors-servicenow-client-dls]

[Document level security (DLS)](/reference/search-connectors/document-level-security.md) ensures identities and permissions set in ServiceNow are maintained in Elasticsearch. This enables you to restrict and personalize read-access users and groups have to documents in this index. Access control syncs ensure this metadata is kept up to date in your Elasticsearch documents.

The ServiceNow content crawler supports roles for access control lists (ACLs) to enable document level security in {{es}}. For default services, content crawlers use the following roles to find users who have access to documents.

| Service | Roles |
| --- | --- |
| User | `admin` |
| Incident | `admin`, `sn_incident_read`, `ml_report_user`, `ml_admin`, `itil` |
| Requested Item | `admin`, `sn_request_read`, `asset`, `atf_test_designer`, `atf_test_admin` |
| Knowledge | `admin`, `knowledge`, `knowledge_manager`, `knowledge_admin` |
| Change request | `admin`, `sn_change_read`, `itil` |

For services other than these defaults, the content crawler iterates over access controls with `read` operations and finds the respective roles for those services.

When **Expand role members** is disabled, content documents store compact `role_id:` tokens instead of individual user identifiers. Access control syncs enrich identity documents with role memberships from `sys_user_has_role` so DLS term overlap still resolves access. Tables with no read ACL entries or with a `public` read role omit `_allow_access_control`, making documents world-readable through DLS.

:::{important}
The ServiceNow content crawler applies access control at the service (table) level. This means documents within a given ServiceNow table share the same access control settings. Users with permission to a table can access all documents from that table in Elasticsearch.
:::

::::{note}
The ServiceNow content crawler does not support scripted and conditional permissions.
::::



### Deployment using Docker [es-connectors-servicenow-client-docker]

You can deploy the ServiceNow content crawler as a self-managed content crawler using Docker. Follow these instructions.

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
    service_type: servicenow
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



### Sync rules [es-connectors-servicenow-client-sync-rules]

[Basic sync rules](/reference/search-connectors/es-sync-rules.md#es-sync-rules-basic) are identical for all content crawlers and are available by default.


#### Advanced sync rules [es-connectors-servicenow-client-sync-rules-advanced]

::::{note}
A [full sync](/reference/search-connectors/content-syncs.md#es-connectors-sync-types-full) is required for advanced sync rules to take effect.

::::


Advanced sync rules are defined through a source-specific DSL JSON snippet.

The following sections provide examples of advanced sync rules for this content crawler.

$$$es-connectors-servicenow-client-sync-rules-number-incident-service$$$
**Indexing document based on incident number for Incident service**

```js
[
  {
    "service": "Incident",
    "query": "numberSTARTSWITHINC001"
  }
]
```
% NOTCONSOLE

$$$es-connectors-servicenow-client-sync-rules-active-false-user-service$$$
**Indexing document based on user activity state for User service**

```js
[
  {
    "service": "User",
    "query": "active=False"
  }
]
```
% NOTCONSOLE

$$$es-connectors-servicenow-client-sync-rules-author-administrator-knowledge-service$$$
**Indexing document based on author name for Knowledge service**

```js
[
  {
    "service": "Knowledge",
    "query": "author.nameSTARTSWITHSystem Administrator"
  }
]
```
% NOTCONSOLE


### End-to-end Testing [es-connectors-servicenow-client-connector-client-operations-testing]

The connector framework enables operators to run functional tests against a real data source. Refer to [Content crawler testing](/reference/search-connectors/self-managed-connectors.md#es-build-connector-testing) for more details.

To perform E2E testing for the ServiceNow content crawler, run the following command:

```shell
$ make ftest NAME=servicenow
```

Generate performance reports using the following flag: `PERF8=yes`. Toggle test data set size between SMALL, MEDIUM and LARGE with the argument `DATA_SIZE=`. By default, it is set to `MEDIUM`.

Users do not need to have a running Elasticsearch instance or a ServiceNow source to run this test. Docker Compose manages the complete setup of the development environment.


### Known issues [es-connectors-servicenow-client-known-issues]

There are no known issues for this content crawler. Refer to [Known issues](/release-notes/known-issues.md) for a list of known issues that impact all content crawlers.


### Troubleshooting [es-connectors-servicenow-client-troubleshooting]

See [Troubleshooting](/reference/search-connectors/es-connectors-troubleshooting.md).


### Security [es-connectors-servicenow-client-security]

See [Security](/reference/search-connectors/es-connectors-security.md).


### Content extraction [es-connectors-servicenow-client-content-extraction]

See [Content extraction](/reference/search-connectors/es-connectors-content-extraction.md).
