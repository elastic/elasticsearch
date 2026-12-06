---
navigation_title: "Outlook"
mapped_pages:
  - https://www.elastic.co/guide/en/elasticsearch/reference/current/es-connectors-outlook.html
---

# Elastic Outlook content crawler reference [es-connectors-outlook]

:::{include} _snippets/content-crawlers-rename-note.md
:::


The Elastic Outlook content crawler is built with the Elastic connector framework and is available as a self-managed [self-managed content crawler](/reference/search-connectors/self-managed-connectors.md).

::::{note}
The `outlook_server` data source (on-premises Exchange Server) is deprecated. Use the [Exchange Server content crawler](/reference/search-connectors/es-connectors-exchange-server.md) instead.
::::

## **Self-managed content crawler reference** [es-connectors-outlook-connector-client-reference]

### Availability and prerequisites [es-connectors-outlook-client-availability-and-prerequisites]

This content crawler is available as a self-managed content crawler. To use this content crawler, satisfy all [self-managed content crawler prerequisites](/reference/search-connectors/self-managed-connectors.md).


### Create a Outlook content crawler [es-connectors-outlook-create-connector-client]


#### Use the UI [es-connectors-outlook-client-create-use-the-ui]

To create a new Outlook content crawler:

1. In the {{kib}} UI, find **{{content-crawlers-app}}** (or **Content connectors** in earlier versions) using the [global search field](docs-content://explore-analyze/query-filter/filtering.md#_finding_your_apps_and_objects), then select **New Content Crawler** (or **New Connector** in earlier versions).
2. Follow the instructions to create a new  **Outlook** self-managed content crawler.


#### Use the API [es-connectors-outlook-client-create-use-the-api]

You can use the {{es}} [Create connector API](https://www.elastic.co/docs/api/doc/elasticsearch/group/endpoint-connector) to create a new self-managed Outlook self-managed content crawler.

For example:

```console
PUT _connector/my-outlook-connector
{
  "index_name": "my-elasticsearch-index",
  "name": "Content synced from Outlook",
  "service_type": "outlook"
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


### Usage [es-connectors-outlook-client-usage]

To use this content crawler as a **self-managed content crawler**, use the **Outlook** tile from the content crawlers list OR **Customized content crawler** workflow.

For additional operations, see [*Content crawlers UI in {{kib}}*](/reference/search-connectors/connectors-ui-in-kibana.md).


### Connecting to Outlook [es-connectors-outlook-client-connecting-to-outlook]

Outlook content crawler supports both cloud (Office365 Outlook) and on-premises (Exchange Server) platforms.


#### Connect to Exchange Server [es-connectors-outlook-client-connect-to-exchange-server]

In order to connect to Exchange server, the content crawler fetches Active Directory users with the help of `ldap3` python library.


#### Connect to Office365 Outlook (Outlook Cloud) [es-connectors-outlook-client-connect-to-office365-outlook-outlook-cloud]

To integrate with the Outlook content crawler using Azure, follow these steps to create and configure an Azure application:

1. Navigate to the [Azure Portal](https://portal.azure.com/) and log in using your credentials.
2. Click on **App registrations** to register a new application.
3. Navigate to the **Overview** tab. Make a note of the `Client ID` and `Tenant ID`.
4. Click on the **Certificates & secrets** tab and create a new client secret. Keep this secret handy.
5. Go to the **API permissions** tab.

    1. Click on "Add permissions".
    2. Choose "APIs my organization uses".
    3. Search for and select "Office 365 Exchange Online".
        * Add the `full_access_as_app` application permission.
    4. Search for and select "Microsoft Graph"
        * Add the `User.Read.All` application permission.


You can now use the Client ID, Tenant ID, and Client Secret you’ve noted to configure the Outlook content crawler.


### Configuration [es-connectors-outlook-client-configuration]

`data_source`
:   (required) Dropdown to determine Outlook platform type: `outlook_cloud` or `outlook_server`. Default value is `outlook_cloud`.

`tenant_id`
:   (required if data source is outlook_cloud) The Tenant ID for the Azure account hosting the Outlook instance.

`client_id`
:   (required if data source is outlook_cloud) The Client ID to authenticate with Outlook instance.

`client_secret`
:   (required if data source is outlook_cloud) The Client Secret value to authenticate with Outlook instance.

`exchange_server`
:   (required if data source is outlook_server) IP address to connect with Exchange server. Example: `127.0.0.1`

`active_directory_server`
:   (required if data source is outlook_server) IP address to fetch users from Exchange Active Directory to fetch data. Example: `127.0.0.1`

`auth_method` {applies_to}`stack: ga 9.7`
:   (optional, `outlook_server` only) `ntlm` (default) or `kerberos`. Kerberos is available for self-managed content crawlers only and is required when the content crawler service runs in FIPS mode. Refer to the [Exchange Server content crawler](/reference/search-connectors/es-connectors-exchange-server.md#es-connectors-exchange-server-client-kerberos) for requirements.

`username`
:   (required if data source is outlook_server and `auth_method` is `ntlm`) Username to authenticate with Exchange server.

`password`
:   (required if data source is outlook_server and `auth_method` is `ntlm`) Password to authenticate with Exchange server.

`domain`
:   (required if data source is outlook_server) Domain name for Exchange server users such as `gmail.com` or `exchange.local`.

`ssl_enabled`
:   Whether SSL verification will be enabled. Default value is `False`. **Note:** This configuration is applicable for `Outlook Server` only.

`ssl_ca`
:   (required if ssl is enabled) Content of SSL certificate. Example certificate:

    ```txt
    -----BEGIN CERTIFICATE-----
    MIID+jCCAuKgAwIBAgIGAJJMzlxLMA0GCSqGSIb3DQEBCwUAMHoxCzAJBgNVBAYT
    ...
    7RhLQyWn2u00L7/9Omw=
    -----END CERTIFICATE-----
    ```


`sync_all_mail_folders`
:   Indexes mail from the user mail folders in each mailbox, not only Inbox, Sent, Junk, and Archive. Other folders are stored as `Mail` with a `folder_name` field. The four default folders keep their existing types. System folders such as Deleted Items, Drafts, Outbox, and search folders are never indexed. Enabling this setting increases sync time, load on Exchange, and index size. Default value is `False`. Introduced in 9.4.8, 9.5.5, and 9.6.

`use_text_extraction_service`
:   Use [self-hosted content extraction service](/reference/search-connectors/es-connectors-content-extraction.md#es-connectors-content-extraction-data-extraction-service). Default value is `False`.

`Index full raw email (including headers)` {applies_to}`stack: ga 9.5.5`
:   Toggle to index the full raw MIME message. Default value is `False`. When off, only the email body (preferring `text/plain` over `text/html`) and a minimal set of headers (`Subject`, `From`, `Reply-To`, `To`, `Cc`, `Bcc`, `Date`, `Message-ID`) are indexed. Routing/authentication headers and binary attachments are dropped. Enable this toggle to restore the passthrough behavior when body extraction misses content. Available in 9.5.5 and later.

`document_level_security`
:   Toggle to enable [Document level security (DLS)](/reference/search-connectors/document-level-security.md). When enabled:

    * Full syncs will fetch access control lists for each document and store them in the `_allow_access_control` field.
    * Access control syncs fetch users' access control lists and store them in a separate index.


**Note:** This configuration is applicable for `Outlook Server` only.


### Deployment using Docker [es-connectors-outlook-client-client-docker]

You can deploy the Outlook content crawler as a self-managed content crawler using Docker. Follow these instructions.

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
    service_type: outlook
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



### Content Extraction [es-connectors-outlook-client-content-extraction]

Refer to [Content extraction](/reference/search-connectors/es-connectors-content-extraction.md).


### Documents and syncs [es-connectors-outlook-client-documents-and-syncs]

The content crawler syncs the following objects and entities:

* **Mails**

    * **Inbox Mails**
    * **Sent Mails**
    * **Archive Mails**
    * **Junk Mails**
    * **Mail** — other user mail folders, when `sync_all_mail_folders` is enabled. Includes a `folder_name` field.

* **Contacts**
* **Calendar Events**
* **Tasks**
* **Attachments**

    * **Mail Attachments**
    * **Task Attachments**
    * **Calendar Attachments**


::::{note}
* Content from files bigger than 10 MB won’t be extracted by default. You can use the [self-managed local extraction service](/reference/search-connectors/es-connectors-content-extraction.md#es-connectors-content-extraction-local) to handle larger binary files.
* Permissions are not synced. **All documents** indexed to an Elastic deployment will be visible to **all users with access** to that Elastic Deployment.
* For Outlook Cloud (Office 365), the content crawler only discovers mailboxes belonging to **enabled** directory users (`accountEnabled = true`) that have an email address. **Shared mailboxes are not synced by default**, because their backing Entra ID account has sign-in disabled. To sync a shared mailbox, enable sign-in for its account in Entra ID (this may require assigning a license).
* For Outlook Server (on-premises Exchange), mailbox discovery uses **Active Directory** (LDAP), not Microsoft Graph or `accountEnabled`. The content crawler considers AD `user` objects that match its LDAP search filters and have a valid **`mail`** attribute, then opens each mailbox through **Exchange Web Services (EWS)**. AD accounts without `mail`, and SMTP addresses with **no mailbox** on Exchange (including many **service accounts**), are **skipped** during sync. **Shared mailboxes** are synced only when their AD user is discovered and Exchange exposes a mailbox for that address.

::::



#### Sync types [es-connectors-outlook-client-sync-types]

[Full syncs](/reference/search-connectors/content-syncs.md#es-connectors-sync-types-full) are supported by default for all content crawlers.

This content crawler also supports [incremental syncs](/reference/search-connectors/content-syncs.md#es-connectors-sync-types-incremental).


### Document level security [es-connectors-outlook-client-document-level-security]

Document level security (DLS) enables you to restrict access to documents based on a user’s permissions. Refer to [configuration](#es-connectors-outlook-client-configuration) on this page for how to enable DLS for this content crawler.

::::{note}
Refer to [DLS in Search Applications](/reference/search-connectors/es-dls-e2e-guide.md) to learn how to ingest data from a content crawler with DLS enabled, when building a search application. The example uses SharePoint Online as the data source, but the same steps apply to every content crawler.

::::



### Sync rules [es-connectors-outlook-client-sync-rules]

[Basic sync rules](/reference/search-connectors/es-sync-rules.md#es-sync-rules-basic) are identical for all content crawlers and are available by default.


### Advanced Sync Rules [es-connectors-outlook-client-advanced-sync-rules]

Advanced sync rules are not available for this content crawler in the present version.


### Content crawler client operations [es-connectors-outlook-client-connector-client-operations]


#### End-to-end Testing [es-connectors-outlook-client-end-to-end-testing]

**Note:** End-to-end testing is not available in the current version of the content crawler.


#### Known issues [es-connectors-outlook-client-known-issues]

There are currently no known issues for this content crawler. Refer to [Known issues](/release-notes/known-issues.md) for a list of known issues for all content crawlers.


### Troubleshooting [es-connectors-outlook-client-troubleshooting]

See [Troubleshooting](/reference/search-connectors/es-connectors-troubleshooting.md).


### Security [es-connectors-outlook-client-security]

See [Security](/reference/search-connectors/es-connectors-security.md).


### Framework and source [es-connectors-outlook-client-source]

This content crawler is included in the [Elastic connector framework](https://github.com/elastic/connectors/tree/main).

View the [source code for this content crawler](https://github.com/elastic/connectors/tree/main/app/connectors_service/connectors/sources/outlook) (branch *main*, compatible with Elastic *9.0*).

