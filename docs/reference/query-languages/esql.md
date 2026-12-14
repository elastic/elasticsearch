---
applies_to:
  stack:
  serverless:
navigation_title: "{{esql}}"
description: Filter, transform, and analyze Elasticsearch data with ES|QL, a piped query language for search, aggregations, and visualizations.
mapped_pages:
  - https://www.elastic.co/guide/en/elasticsearch/reference/current/esql-language.html
  - https://www.elastic.co/guide/en/elasticsearch/reference/current/esql.html
  - https://www.elastic.co/guide/en/elasticsearch/reference/current/esql-getting-started.html
  - https://www.elastic.co/guide/en/elasticsearch/reference/current/esql-using.html
  - https://www.elastic.co/guide/en/elasticsearch/reference/current/esql-examples.html
products:
  - id: elasticsearch
type: overview
---

# {{esql}} reference [esql-language]

{{es}} Query Language ({{esql}}) is a piped query language for filtering, transforming, and analyzing data.
You can write queries to find events, run statistical analysis, and create visualizations.
It supports a wide range of commands, functions, and operators to perform various data operations, such as filter, aggregation, time-series analysis, and more.

{{esql}} is designed to be easy to read and write, making it accessible for users with varying levels of technical expertise.
It is particularly useful for data analysts, security professionals, and developers who need to work with large datasets in {{es}}.

::::{include} esql/_snippets/common/query-performance-tip.md
::::

## How does it work? [search-analyze-data-esql]

{{esql}} uses pipes (`|`) to manipulate and transform data in a step-by-step fashion. This approach allows you to compose a series of operations, where the output of one operation becomes the input for the next, enabling complex data transformations and analysis.

Here's a simple example of an {{esql}} query:

```esql
FROM sample_data
| SORT @timestamp DESC
| LIMIT 3
```

Note that each line in the query represents a step in the data processing pipeline:

- The `FROM` clause specifies the index or data stream to query
- The `SORT` clause sorts the data by the `@timestamp` field in descending order
- The `LIMIT` clause restricts the output to the top 3 results

### User interfaces

You can interact with {{esql}} in two ways:

- **Programmatic access**: Use {{esql}} syntax with the {{es}} `_query` endpoint.
  - Refer to [](esql/esql-rest.md)

- **Interactive interfaces**: Work with {{esql}} through Elastic user interfaces including Kibana Discover, Dashboards, Dev Tools, and analysis tools in Elastic Security and Observability.
  - Refer to [Using {{esql}} in {{kib}}](docs-content://explore-analyze/query-filter/languages/esql-kibana.md).

## {{esql}} settings

Configure {{esql}} with these settings:

- [{{esql}} query settings](/reference/elasticsearch/configuration-reference/esql-settings.md)
- [Circuit breaker settings](/reference/elasticsearch/configuration-reference/circuit-breaker-settings.md#circuit-breakers-page-esql)
- {applies_to}`stack: preview 9.6+` [Data Federation cluster settings](/reference/query-languages/esql/esql-data-federation-cluster-settings.md)

## Next steps

Continue with these pages:

- [Get started with {{esql}} queries](esql/esql-getting-started.md)
- [Basic {{esql}} syntax](esql/esql-syntax.md)
- [Use cases for {{esql}}](esql/esql-use-cases.md)
