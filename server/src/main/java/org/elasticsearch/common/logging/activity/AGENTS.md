# Query logging (`org.elasticsearch.common.logging.activity`)

Guidance for coding agents adding or changing query log fields. The repository-root `AGENTS.md` is authoritative for everything else.

## Where a query log field goes

Every query log field is under `elasticsearch.querylog`, and the query languages share that schema. Each producer logs one language and names it in `ActivityLogProducer.language()`: DSL search (`SearchLogProducer`), ES|QL and PromQL (`EsqlLogProducer`), EQL (`EqlLogProducer`) and SQL (`SqlLogProducer`).

- **A field for something only one language has goes under that language's namespace**, that language's settings included. Name it with `QueryLogging.QueryLanguage`, for example `QueryLanguage.ESQL.field("datasets")`, which is `elasticsearch.querylog.esql.datasets`, and map it under that language's object in `logs-elasticsearch.querylog@mappings.json`.
- **A field that means the same thing in every language goes at the root**, even where not every language writes it yet: the query text, the indices, the filter, the parameters, the result count, how long the query took, its shards, clusters and resources. Each is declared in `QueryLogging.SHARED_FIELDS`, and a new one is added there.
- **A new query language adds a `QueryLanguage` value** before it logs its first field.

If it is unclear whether a field means the same thing in every language, ask whoever requested the change rather than putting it at the root.

## How it is enforced

A producer writes through the `QueryLogMessage` that `produceCommon` returns, which is scoped to the producer's language, and returns it from `produce`. `QueryLogMessage.field` asserts that the name is a shared field or under that language's namespace, so a field at the root that is not in `SHARED_FIELDS`, or under another language, fails every test that reaches that write. Do not write query log fields on the underlying `ESLogMessage`: that skips the check.

`QueryLoggingTemplateRegistryTests` checks the mapping from the other side: the root holds only the shared fields, the language namespaces, and fields that moved into a namespace after a release wrote them at the root, each with a `copy_to` into its namespace; and every shared field is mapped.

## When the schema changes

Declaring a shared field, or adding, removing or moving a mapped field, changes the query log schema, so it needs the query log schema owners' review. A mapping change also bumps `QueryLoggingTemplateRegistry.INDEX_TEMPLATE_VERSION`. Moving a field that a release mapped at the root keeps it mapped there with a `copy_to` into its new name, as `has_aggregations` and `is_remote` do, so documents from that release still index: an alias would reject them, because a document cannot write to an alias.
