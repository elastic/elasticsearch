---
navigation_title: "Slack"
mapped_pages:
  - https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-slack.html
---

# Elastic Slack content crawler reference [es-connectors-slack]

:::{include} _snippets/content-crawlers-rename-note.md
:::

The Slack content crawler is written in Python using the [Elastic connector framework](https://github.com/elastic/connectors/tree/main).

View the [**source code** for this content crawler](https://github.com/elastic/connectors/tree/main/app/connectors_service/connectors/sources/slack) (branch *main*, compatible with Elastic *9.0*).

## **Self-managed content crawler reference** [es-connectors-slack-connector-client-reference]

### Availability and prerequisites [es-connectors-slack-client-availability]

This content crawler is available as a self-managed content crawler from the **Elastic connector framework**.

This self-managed content crawler is compatible with Elastic versions **8.10.0+**.

To use this content crawler, satisfy all [self-managed content crawler requirements](/reference/search-connectors/self-managed-connectors.md).

::::{note}
This content crawler is in **technical preview** and is subject to change. The design and code is less mature than official GA features and is being provided as-is with no warranties. Technical preview features are not subject to the support SLA of official GA features.

::::



### Create a Slack content crawler [es-connectors-slack-client-create-connector-client]


#### Use the UI [es-connectors-slack-client-create-use-the-ui]

To create a new Slack content crawler:

1. In the {{kib}} UI, find **{{content-crawlers-app}}** (or **Content connectors** in earlier versions) using the [global search field](docs-content://explore-analyze/query-filter/filtering.md#_finding_your_apps_and_objects), then select **New Content Crawler** (or **New Connector** in earlier versions).
2. Follow the instructions to create a new  **Slack** self-managed content crawler.


#### Use the API [es-connectors-slack-client-create-use-the-api]

You can use the {{es}} [Create connector API](https://www.elastic.co/docs/api/doc/elasticsearch/group/endpoint-connector) to create a new self-managed Slack self-managed content crawler.

For example:

```console
PUT _connector/my-slack-connector
{
  "index_name": "my-elasticsearch-index",
  "name": "Content synced from Slack",
  "service_type": "slack"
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


### Usage [es-connectors-slack-client-usage]

To use this content crawler as a **self-managed content crawler**, use the **Content crawler** workflow in the Kibana UI.

For additional operations, see [*Content crawlers UI in {{kib}}*](/reference/search-connectors/connectors-ui-in-kibana.md).

::::{note}
You need to create a Slack application to authenticate with Slack.

::::



#### Create a Slack application [es-connectors-slack-client-app]

When created you’ll receive a credential that the content crawler uses for authentication. A new Bot user will also be created.

::::{tip}
The content crawler will only sync messages from the channels of which the Bot user is a member.

::::


To create the app, follow these steps:

1. Go to [https://api.slack.com/apps](https://api.slack.com/apps) and click "Create New App".
2. Choose "From Scratch".
3. Name the app, and select the workspace you want to sync from. Depending on the workspace’s settings, you may get a warning about requiring admin approval. That will be handled later.
4. Navigate to "OAuth & Permissions" in the sidebar.
5. Scroll down to the "Scopes" section and add these scopes:

    * `channels:history`
    * `channels:read`
    * `users:read`.

        Optionally, you can also add `channels:join` if you want the App Bot to automatically be able to add itself to public channels.

6. Scroll up to "OAuth Tokens for Your Workspace" and install the application. Your workspace may require you to get administrator approval. If so, request approval now and return to the next step once it has been approved.
7. Copy and save the new "Bot User OAuth Token". This credential will be used when configuring the content crawler.


### Deploy with Docker [es-connectors-slack-client-docker]

You can deploy the Slack content crawler as a self-managed content crawler using Docker. Follow these instructions.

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
    service_type: slack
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



### Configuration [es-connectors-slack-client-configuration]

The following settings are required to set up this content crawler:

`token`(required)
:   The Bot User OAuth Token generated by creating and installing your Slack App.

`fetch_last_n_days`(required)
:   The number of days of history to fetch from Slack. This must be a positive number to fetch a subset of data, going back that many days. If set to `0`, it will fetch all data since the beginning of the workspace. The default is 180 days.

`auto_join_channels`(required)
:   Whether or not the content crawler should have the App’s Bot User automatically invite itself into all public channels. The content crawler will only sync messages from the channels of which the Bot user is a member. By default, the bot will not invite itself to any channels, and must be manually invited to each channel that you wish to sync. If this setting is enabled, your App must have the `channels.join` scope.

`sync_users`(required)
:   Whether or not the content crawler should index a document for each Slack user. By default, the content crawler will create documents only for Channels and Messages. However, regardless of the value of this setting, the Slack App does need the `users.read` scope and will make requests to enumerate all of the workspace’s users. This allows the messages to be enriched with human-readable usernames, and not rely on unreadable User UIDs. Therefore, disabling this setting does not result in a speed improvement, but merely results in less overall storage in Elasticsearch.


### Sync rules [es-connectors-slack-client-sync-rules]

*Basic* sync rules are identical for all content crawlers and are available by default.

Advanced sync rules are not available for this content crawler in the present version.

For more information read [Types of sync rule](/reference/search-connectors/es-sync-rules.md#es-sync-rules-types).


### Content Extraction [es-connectors-slack-client-content-extraction]

This content crawler does not currently support processing Slack attachments or other binary files.


### Documents and syncs [es-connectors-slack-client-documents-syncs]

The content crawler syncs the following objects and entities:

* **Channels**
* **Messages**
* **Users** (configurably)

::::{note}
* Only public channels and messages from public channels are synced.
* No permissions are synced. **All documents** indexed to an Elastic deployment will be visible to **all users with access** to that Elastic Deployment.

::::



### Self-managed content crawler operations [es-connectors-slack-client-connector-client-operations]


### End-to-end testing [es-connectors-slack-client-testing]

The connector framework enables operators to run functional tests against a real data source. Refer to [Content crawler testing](/reference/search-connectors/self-managed-connectors.md#es-build-connector-testing) for more details.

To perform E2E testing for the GitHub content crawler, run the following command:

```shell
$ make ftest NAME=slack
```

For faster tests, add the `DATA_SIZE=small` flag:

```shell
make ftest NAME=slack DATA_SIZE=small
```


### Known issues [es-connectors-slack-client-known-issues]

There are currently no known issues for this content crawler. Refer to [Known issues](/release-notes/known-issues.md) for a list of known issues for all content crawlers.


### Troubleshooting [es-connectors-slack-client-troubleshooting]

See [Troubleshooting](/reference/search-connectors/es-connectors-troubleshooting.md).


### Security [es-connectors-slack-client-security]

See [Security](/reference/search-connectors/es-connectors-security.md).