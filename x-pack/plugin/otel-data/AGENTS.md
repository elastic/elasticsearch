# OTel Data Plugin

## Index templates

Start with the closest template for the same signal and read its components. For a new
dataset, compare [generic logs](src/main/resources/index-templates/logs-otel@template.yaml)
with [client logs](src/main/resources/index-templates/logs-client.otel@template.yaml).

Reuse existing components where possible. Follow these naming conventions for new OTel templates.

| Suffix | Purpose |
|---|---|
| `@template` | Index template that selects data streams and assembles components |
| `@mappings` | Field mappings, aliases and dynamic templates |
| `@settings` | Index settings, data stream options and lifecycle defaults |
| `@custom` | Optional user-provided component listed in `ignore_missing_component_templates` |

- Prefer dynamic mapping when it reliably infers the desired type. Use explicit mappings
  to guarantee a consistent type across backing indices, customize field parameters, or
  make fields available at index creation (for example, alias targets and index sort fields).
- Avoid redefining a `passthrough` object from an earlier component. Doing so replaces
  its fields and can break aliases. Override individual fields using a
  [dotted path such as `attributes.exception.message`](src/yamlRestTest/resources/rest-api-spec/test/10_otel.yml).
- For columnar datasets, see [index sorting](../../../docs/reference/elasticsearch/columnar/index.md#index-sorting)
  when choosing sort fields and their order.
- When defining a default retention period for a new dataset, prefer data stream lifecycle.
  Set `lifecycle.data_retention` in the dataset's `@settings` component before `@custom`.
  If the dataset inherits an ILM policy, also set `index.lifecycle.prefer_ilm: false`
  so the retention takes effect.
- Register new managed resources in [resources.yaml](src/main/resources/resources.yaml). Increment
  `version` when changing an existing template so upgrades install the changes.

Follow the [session dataset tests](src/yamlRestTest/resources/rest-api-spec/test/40_session_datasets.yml)
to verify the winning template, effective defaults, custom overrides and an unaffected dataset.
Run `./gradlew :x-pack:plugin:otel-data:yamlRestTest`.
