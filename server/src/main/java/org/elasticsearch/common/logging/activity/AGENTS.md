# Query logging (`org.elasticsearch.common.logging.activity`)

Guidance for coding agents adding or changing query log fields. The repository-root `AGENTS.md` is authoritative for everything else.

## Where a query log field goes

Every query log field is under `elasticsearch.querylog`, and the query languages share that schema: DSL search (`SearchLogProducer`), ES|QL and PromQL (`EsqlLogProducer`), EQL (`EqlLogProducer`) and SQL (`SqlLogProducer`).

- **A field every language shares goes at the root.** It means the same thing whichever language ran the query: the query text, the indices, the result count, how long the query took, its shards, clusters and resources. These are the constants in `QueryLogging`.
- **A field only one language produces goes under that language's namespace**, including the settings of that language. Name it with `QueryLogging.QueryLanguage`, for example `QueryLanguage.ESQL.field("datasets")`, which is `elasticsearch.querylog.esql.datasets`, and map it under that language's object in `logs-elasticsearch.querylog@mappings.json`. Never build its name from `ES_QUERY_FIELDS_PREFIX`.
- **A new query language adds a `QueryLanguage` value** before it logs its first field.

A field that one language produces today but every language could produce is still that language's field until the others produce it too. Ask whoever requested the change rather than putting it at the root on a guess.

`has_aggregations`, `settings`, `view_settings` and `time_range_filter` are single-language fields that were mapped at the root before this rule. Leave them where they are and do not add to them; moving one changes the schema and is its owners' decision.

## When the schema changes

Adding, removing or moving a mapped field changes the query log schema, so it needs the query log schema owners' review. `QueryLoggingTemplateRegistryTests.testQueryLogRootHoldsOnlySharedFieldsAndLanguageNamespaces` fails if a field is mapped at the root without being on its list of shared fields; a new shared field is added to that list in the same change. A mapping change also bumps `QueryLoggingTemplateRegistry.INDEX_TEMPLATE_VERSION`.
