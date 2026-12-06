---
applies_to:
  stack: ga
  serverless: ga
mapped_pages:
  - https://www.elastic.co/guide/en/elasticsearch/reference/current/es-build-connector.html
---

# Self-managed content crawlers [es-build-connector]

:::{include} _snippets/content-crawlers-rename-note.md
:::

::::{admonition} Naming history
Self-managed content crawlers were initially known as "connector clients". You might find this term in older documentation.

::::

Self-managed [Elastic content crawlers](/reference/search-connectors/index.md) are run on your own infrastructure. This means they run outside of your Elastic deployment.

## Availability and Elastic prerequisites [es-build-connector-prerequisites]

::::{note}
Self-managed content crawlers currently don’t support Windows. Supported operating systems are listed in the [Elastic Connectors section of the support matrix](https://www.elastic.co/support/matrix#elastic-connectors).

::::

:::::{dropdown} Expand for Elastic prerequisites information
Your Elastic deployment must include the following Elastic services:

* **Elasticsearch**
* **Kibana**

A new {{ech}} deployment or {{es-serverless}} project includes these services by default.

To run self-managed content crawlers, your self-deployed content crawler service version must match your Elasticsearch version. For example, if you’re running Elasticsearch 8.10.1, your content crawler service should be version 8.10.1.x. Elastic does not support deployments running mismatched versions (except during upgrades).

For which version combinations are allowed (including patch or minor skew), content crawler build numbers, and startup behavior, see the [version compatibility table](https://github.com/elastic/connectors#version-compatibility-with-elasticsearch) in the `elastic/connectors` repository.

::::{note}
This version-matching requirement does not apply to {{es-serverless}} projects.
::::


You must have access to Kibana and have `write` [indices privileges^](/reference/elasticsearch/security-privileges.md) for the `.elastic-connectors` index.

To use connector clients in a self-managed environment, you must deploy the [content crawler service](#es-connectors-deploy-connector-service).

**Support and licensing requirements**

Depending on how you use self-managed content crawlers, support and licensing requirements will vary.

Refer to the following subscriptions pages for details. Find your content crawler of interest in the **Elastic Search** section under **Client Integrations**:

* [Elastic self-managed subscriptions page](https://www.elastic.co/subscriptions/)
* [Elastic Cloud subscriptions page](https://www.elastic.co/subscriptions/cloud)

Note the following information regarding support for self-managed content crawlers:

* A converted but *unmodified* managed content crawler is supported by Elastic.
* A converted but *customized* managed content crawler is *not* supported by Elastic.

:::::

## Workflow

In order to set up, configure, and run a content crawler you’ll be moving between your third-party service, the Elastic UI, and your terminal. At a high-level, the workflow looks like this:

1. Satisfy any data source prerequisites (e.g., create an OAuth application).
2. Create a content crawler.
   - Use the UI. Search for **{{content-crawlers-app}}** (or **Content connectors** in earlier versions) in the [global search field](docs-content://explore-analyze/find-and-organize/find-apps-and-objects.md).
   - Use the API. Refer to [create connector API]({{es-apis}}/operation/operation-connector-post).
3. Deploy the content crawler service:
    - [Option 1: Run with Docker](es-connectors-run-from-docker.md) (recommended)
    - [Option 2: Run from source](es-connectors-run-from-source.md)
4. Enter data source configuration details in the UI.

## Deploy the content crawler service [es-connectors-deploy-connector-service]

The content crawler service is a Python application that you must run on your own infrastructure when using self-managed content crawlers. The source code is hosted in the [elastic/connectors](https://github.com/elastic/connectors) repository.

You can run the content crawler service from source or use Docker:

* [Run the content crawlers from source](/reference/search-connectors/es-connectors-run-from-source.md). Use this option if you’re comfortable working with Python and want to iterate quickly locally.
* [Run the content crawlers from Docker](/reference/search-connectors/es-connectors-run-from-docker.md). Use this option if you want to deploy the content crawlers to a server, or use a container orchestration platform.

    * Refer to our [Docker Compose quickstart](/reference/search-connectors/es-connectors-docker-compose-quickstart.md) for a quick way to spin up all the required services at once.


## Tutorials [es-build-connector-example]

* Follow our [UI-based tutorial](/reference/search-connectors/es-postgresql-connector-client-tutorial.md) to learn how run the self-managed content crawler service and a set up a self-managed content crawler, **using the UI**.
* Follow our [API-based tutorial](/reference/search-connectors/api-tutorial.md) to learn how to set up a self-managed content crawler **using the** [**connector APIs**](https://www.elastic.co/docs/api/doc/elasticsearch/group/endpoint-connector).

These examples use the PostgreSQL content crawler but the basic process is the same for all self-managed content crawlers.

## E2E testing [es-build-connector-testing]

The connector framework enables you to run end-to-end (E2E) tests on your self-managed content crawlers, against a real data source.

To avoid tampering with a real Elasticsearch instance, E2E tests run an isolated Elasticsearch instance in Docker. Configuration values are set in your `docker-compose.yml` file. Docker Compose manages the setup of the development environment, including both the mock Elastic instance and mock data source.

E2E tests use **default** configuration values for the content crawler. Find instructions about testing in each content crawler’s documentation.


## Build or customize content crawlers [es-build-connector-framework]

The Elastic connector framework enables you to:

* Customize existing self-managed content crawlers.
* Build your own self-managed content crawlers.

Refer to [Build and customize content crawlers](/reference/search-connectors/build-customize-connectors.md) for more information.





