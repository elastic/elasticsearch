# Mappers (`org.elasticsearch.index.mapper`)

The repository-root `AGENTS.md` is authoritative for build, formatting, logging and testing conventions; read it first.

## Storage compatibility

Serverless checks that indices created by any production release keep working after every later upgrade. The check only covers
features defined by its index set, so a new field type, mapper parameter, index mode or storage format change needs coverage there.

The details live in the private `elastic/elasticsearch-serverless` repository: `qa/storage-compatibility/MAPPER-CHANGES.md`.
