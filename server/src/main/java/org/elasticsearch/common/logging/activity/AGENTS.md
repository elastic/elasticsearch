# Query logging (`org.elasticsearch.common.logging.activity`)

Guidance for coding agents adding or changing query log fields. The repository-root `AGENTS.md` is authoritative for everything else.

## Where a query log field goes

Every query log field is under `elasticsearch.querylog`, and the query languages share that schema: DSL search (`SearchLogProducer`), ES|QL and PromQL (`EsqlLogProducer`), EQL (`EqlLogProducer`) and SQL (`SqlLogProducer`).

- **A field that is not specific to a language goes at the root.** It means the same thing whichever language writes it, even where not every language writes it yet: the query text, the indices, the filter, the parameters, the result count, how long the query took, its shards, clusters and resources. Most are the constants in `QueryLogging`; `took`, `took_millis`, `type` and `timed_out` are written by `ActivityLogProducer.produceCommon`.
- **A field for something only one language has goes under that language's namespace**, including the settings of that language. Name it with `QueryLogging.QueryLanguage`, for example `QueryLanguage.ESQL.field("datasets")`, which is `elasticsearch.querylog.esql.datasets`, and map it under that language's object in `logs-elasticsearch.querylog@mappings.json`. Never build its name from `ES_QUERY_FIELDS_PREFIX`.
- **A new query language adds a `QueryLanguage` value** before it logs its first field.

If it is unclear whether a field means the same thing in every language, ask whoever requested the change rather than putting it at the root.

`has_aggregations`, `settings`, `view_settings` and `time_range_filter` are fields of one language that were mapped at the root before this rule. Leave them where they are and do not add to them; moving one changes the schema and is its owners' decision.

## When the schema changes

Adding, removing or moving a mapped field changes the query log schema, so it needs the query log schema owners' review. `QueryLoggingTemplateRegistryTests.testQueryLogRootHoldsOnlySharedFieldsAndLanguageNamespaces` fails if a field is mapped at the root without being on its list of shared fields; a new shared field is added to that list in the same change. The test reads only the mapping, so it does not see a field a producer writes at the root without mapping it. A mapping change also bumps `QueryLoggingTemplateRegistry.INDEX_TEMPLATE_VERSION`.
