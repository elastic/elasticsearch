# Query logging (`org.elasticsearch.common.logging.activity`)

Guidance for coding agents adding or changing query log fields. The repository-root `AGENTS.md` is authoritative for everything else.

## Where a query log field goes

Every query log field is under `elasticsearch.querylog`, and the query languages share that schema. Each producer extends `ActivityLogProducer` and passes its `ActivityLogProducer.Namespace` to `super`: DSL search (`SearchLogProducer`, `DSL`), ES|QL and PromQL (`EsqlLogProducer`, `ESQL`), EQL (`EqlLogProducer`, `EQL`) and SQL (`SqlLogProducer`, `SQL`).

- **A field for something only one language has goes under the producer's namespace.** Write it by its plain name: `msg.field("datasets", v)` in `EsqlLogProducer` writes `elasticsearch.querylog.esql.datasets`. Map it under that namespace's object in `logs-elasticsearch.querylog@mappings.json`. A language's settings are its own fields.
- **A field that means the same thing in every language goes at the root**: the query text, the indices, the filter, the parameters, the result count, how long the query took, its shards, clusters and resources. The root is reached only through a `RootField`, declared once in `QueryLogging` with `Namespace.ROOT.field(...)` and listed in `QueryLogging.ROOT_FIELDS`. A new one changes the schema every language shares, so it needs the query log schema owners' review.
- **A new query language adds a `Namespace` value**, and its object in the template, before it logs its first field.

If it is unclear whether a field means the same thing in every language, ask whoever requested the change rather than putting it at the root.

## Nothing that shipped is removed

Serverless deploys from `main`, so a field is shipped as soon as it is on `main`. Nothing mapped in the template is removed, renamed or retyped, and no name a producer wrote stops being written.

A field that moves under a namespace keeps its old root name: the producer declares it as a `RootField` (`SHIPPED_*`) and writes both names with `QueryLogMessage.field(name, shippedRootName, value)`. The old name stays mapped as it was. Do not do this in the mapping: a `copy_to` only reaches documents indexed by a template that already has it, does not reach `_source`, and a `flattened` field rejects it; an alias rejects writes.

## How it is enforced

`QueryLogMessage` has no method that takes a full field name, so a plain name cannot reach the root or another producer's namespace, and only `produceCommon` creates one. `QueryLoggingTemplateRegistryTests` checks the mapping: the root holds exactly `ROOT_FIELDS`, the namespaces and the shipped root names; each shipped name keeps its mapping and has a namespaced twin mapped the same way; nothing uses `copy_to`. A mapping change bumps `QueryLoggingTemplateRegistry.INDEX_TEMPLATE_VERSION`.
