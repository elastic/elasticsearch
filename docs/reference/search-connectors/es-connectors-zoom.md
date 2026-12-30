---
navigation_title: "Zoom"
mapped_pages:
  - https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-zoom.html
---

# Elastic Zoom content crawler reference [es-connectors-zoom]

:::{include} _snippets/content-crawlers-rename-note.md
:::


The Zoom content crawler is written in Python using the [Elastic connector framework](https://github.com/elastic/connectors/tree/main).

View the [**source code** for this content crawler](https://github.com/elastic/connectors/tree/main/app/connectors_service/connectors/sources/zoom) (branch *main*, compatible with Elastic *9.0*).

## **Self-managed content crawler reference** [es-connectors-zoom-connector-client-reference]

### Availability and prerequisites [es-connectors-zoom-client-connector-availability-and-prerequisites]

This content crawler is available as a self-managed content crawler. To use this content crawler, satisfy all [self-managed content crawler prerequisites](/reference/search-connectors/self-managed-connectors.md).

::::{note}
This content crawler is in **technical preview** and is subject to change. The design and code is less mature than official GA features and is being provided as-is with no warranties. Technical preview features are not subject to the support SLA of official GA features.

::::



### Create a Zoom content crawler [es-connectors-zoom-client-create-connector-client]


#### Use the UI [es-connectors-zoom-client-create-use-the-ui]

To create a new Zoom content crawler:

1. In the {{kib}} UI, find **{{content-crawlers-app}}** (or **Content connectors** in earlier versions) using the [global search field](docs-content://explore-analyze/query-filter/filtering.md#_finding_your_apps_and_objects), then select **New Content Crawler** (or **New Connector** in earlier versions).
2. Follow the instructions to create a new  **Zoom** self-managed content crawler.


#### Use the API [es-connectors-zoom-client-create-use-the-api]

You can use the {{es}} [Create connector API](https://www.elastic.co/docs/api/doc/elasticsearch/group/endpoint-connector) to create a new self-managed Zoom content crawler.

For example:

```console
PUT _connector/my-zoom-connector
{
  "index_name": "my-elasticsearch-index",
  "name": "Content synced from Zoom",
  "service_type": "zoom"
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


### Usage [es-connectors-zoom-client-connector-usage]

To use this content crawler in the UI, select the **Zoom** tile when creating a new content crawler on the **{{content-crawlers-app}}** page (**Content connectors** in earlier versions).

If you’re already familiar with how content crawlers work, you can also use the [Connector APIs](https://www.elastic.co/docs/api/doc/elasticsearch/group/endpoint-connector).

For additional operations, see [*Content crawlers UI in {{kib}}*](/reference/search-connectors/connectors-ui-in-kibana.md).


### Connecting to Zoom [es-connectors-zoom-client-connector-connecting-to-zoom]

To connect to Zoom you need to [create an Server-to-Server OAuth application](https://developers.zoom.us/docs/internal-apps/s2s-oauth/) that can access resources. Follow these steps:

1. Go to the [Zoom App Marketplace](https://marketplace.zoom.us/) and sign in with your Zoom account.
2. Navigate to the "Develop" service.
3. Select "Build App" from the dropdown menu.
4. Click on the "Server-to-Server OAuth" button to register a new application.
5. Provide a name for your app.
6. Click on the "Create" button to create the app registration.
7. After the registration is complete, you will be redirected to the app’s overview page. Take note of the "App Credentials" value, as you’ll need it later.
8. Navigate to the "Scopes" section and click on the "Add Scopes" button.
9. The following granular scopes need to be added to the app.

    ```bash
    user:read:list_users:admin
    meeting:read:list_meetings:admin
    meeting:read:list_past_participants:admin
    cloud_recording:read:list_user_recordings:admin
    team_chat:read:list_user_channels:admin
    team_chat:read:list_user_messages:admin
    ```


::::{admonition}
The content crawler requires a minimum scope of `user:read:list_users:admin` to ingest data into Elasticsearch.

::::


+ 10. Click on the "Done" button to add the selected scopes to your app. 11. Navigate to the "Activation" section and input the necessary information to activate the app.

After completion, use the following configuration parameters to configure the content crawler.


### Configuration [es-connectors-zoom-client-connector-configuration]

The following configuration fields are required:

`Zoom application Account ID`
:   (required) "Account ID" is a unique identifier associated with a specific Zoom account within the Zoom platform, found on the app’s overview page. Example:

    * `KVx-aQssTOutOAGrDfgMaA`


`Zoom application Client ID`
:   (required) "Client ID" refers to a unique identifier associated with an application that integrates with the Zoom platform, found on the app’s overview page. Example:

    * `49Z69_rnRiaF4JYyfHusw`


`Zoom application Client Secret`
:   (required) The "Client Secret" refers to a confidential piece of information generated when developers register an application on the Zoom Developer Portal for integration with the Zoom platform, found on the app’s overview page. Example:

    * `eieiUJRsiH543P5NbYadavczjkqgdRTw`


`Recording Age Limit (Months)`
:   (required) How far back in time to request recordings from Zoom. Recordings older than this will not be indexed. This configuration parameter allows you to define a time limit, measured in months, for which recordings will be indexed.

`Fetch past meeting details`
:   Retrieve more information about previous meetings, including their details and participants. Default value is `False`. Enable this option to fetch past meeting details. This setting can increase sync time.


#### Deployment using Docker [es-connectors-zoom-client-client-docker]

You can deploy the Zoom content crawler as a self-managed content crawler using Docker. Follow these instructions.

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
    service_type: zoom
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



#### Content Extraction [es-connectors-zoom-client-connector-content-extraction]

Refer to [content extraction](/reference/search-connectors/es-connectors-content-extraction.md).


### Documents and syncs [es-connectors-zoom-client-connector-documents-and-syncs]

The content crawler syncs the following objects and entities:

* **Users**
* **Live Meetings**
* **Upcoming Meetings**
* **Past Meetings**
* **Recordings**
* **Channels**
* **Chat Messages**
* **Chat Files**

::::{note}
* Content from files bigger than 10 MB won’t be extracted by default. You can use the [self-managed local extraction service](/reference/search-connectors/es-connectors-content-extraction.md#es-connectors-content-extraction-local) to handle larger binary files.
* Permissions are not synced. **All documents** indexed to an Elastic deployment will be visible to **all users with access** to that Elastic Deployment.

::::



#### Sync types [es-connectors-zoom-client-connector-sync-types]

[Full syncs](/reference/search-connectors/content-syncs.md#es-connectors-sync-types-full) are supported by default for all content crawlers.

This content crawler also supports [incremental syncs](/reference/search-connectors/content-syncs.md#es-connectors-sync-types-incremental).


### Sync rules [es-connectors-zoom-client-connector-sync-rules]

[Basic sync rules](/reference/search-connectors/es-sync-rules.md#es-sync-rules-basic) are identical for all content crawlers and are available by default.


### Advanced Sync Rules [es-connectors-zoom-client-connector-advanced-sync-rules]

Advanced sync rules are not available for this content crawler in the present version.


### Self-managed content crawler operations [es-connectors-zoom-client-connector-connector-client-operations]


#### End-to-end Testing [es-connectors-zoom-client-connector-end-to-end-testing]

The connector framework enables operators to run functional tests against a real data source. Refer to [Content crawler testing](/reference/search-connectors/self-managed-connectors.md#es-build-connector-testing) for more details.

To perform E2E testing for the Zoom content crawler, run the following command:

```shell
$ make ftest NAME=zoom
```

For faster tests, add the `DATA_SIZE=small` flag:

```shell
make ftest NAME=zoom DATA_SIZE=small
```

### Known issues [es-connectors-zoom-client-connector-known-issues]

* **Meetings**: Users can only index meetings that are less than a month old.
* **Chat Messages & Files**:Users can only index chats and files that are less than 6 months old.

Refer to [Known issues](/release-notes/known-issues.md) for a list of known issues for *all* content crawlers.


### Troubleshooting [es-connectors-zoom-client-connector-troubleshooting]

See [Troubleshooting](/reference/search-connectors/es-connectors-troubleshooting.md).


### Security [es-connectors-zoom-client-connector-security]

See [Security](/reference/search-connectors/es-connectors-security.md).
