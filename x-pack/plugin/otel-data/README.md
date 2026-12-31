## OpenTelemetry Ingest plugin

The OpenTelemetry Ingest plugin installs index templates and component templates for OpenTelemetry data.

All resources are defined as YAML under [src/main/resources](src/main/resources).

The OpenTelemetry index templates rely on mappings from `x-pack-core`.
See [x-pack/plugin/core/src/main/resources](../core/src/main/resources).

## Adding/Removing/Updating a resource

All resources are defined as YAML under [src/main/resources](src/main/resources).

For a resource to be known to the plugin it must be added to
[src/main/resources/resources.yaml](src/main/resources/resources.yaml) in the
appropriate section.

Any update to resources included by this package also requires a bump to the
`version` property included in the resources file.

## Testing

## Integration testing

The index templates and ingest pipeline functionality is tested using YAML REST tests.
These can be run with:

```
./gradlew :x-pack:plugin:otel-data:yamlRestTest
```

Refer to the [rest-api-spec documentation](../../../rest-api-spec/src/yamlRestTest/resources/rest-api-spec/test/README.asciidoc)
for information about writing YAML REST tests.

## Overriding mappings with `@custom` component templates

If you need to override a field mapping from the built-in templates (for example, to restore `keyword` semantics for a field that is
mapped as `match_only_text` by default), you can install a `@custom` component template that is referenced by the corresponding index
template.

Example (Kibana Dev Tools):

```http
PUT _component_template/logs-otel@custom
{
  "template": {
    "mappings": {
      "properties": {
        "attributes.exception.message": {
          "type": "match_only_text",
          "fields": {
            "keyword": {
              "type": "keyword",
              "ignore_above": 1024
            }
          }
        }
      }
    }
  }
}
```


## Client session datasets

Logs and traces for the `browser`, `android`, `ios` and `react_native` datasets use `logs-client.otel@template` and
`traces-client.otel@template`. They sort by `resource.attributes.service.name`, `attributes.session.id` and `@timestamp` (descending),
and map those two fields explicitly through the `otel-client-session@mappings` component template, which only these templates use.

Besides the shared hooks (`logs@custom`, `logs-otel@custom` and their `traces-*` equivalents), these datasets have their own optional
hooks, `logs-client.otel@custom` and `traces-client.otel@custom`. Anything installed there applies to the client datasets only.

To change the sort or the index mode for the client datasets, use those hooks. For example, to store client logs as a time series
data stream:

```http
PUT _component_template/logs-client.otel@custom
{
  "template": {
    "settings": {
      "index.mode": "time_series",
      "index.routing_path": ["resource.attributes.*"],
      "index.sort.field": ["_tsid", "@timestamp"],
      "index.sort.order": ["asc", "desc"]
    }
  }
}
```

Time series mode requires a routing path and rejects any sort other than `_tsid` then `@timestamp`, so the mode, routing path and sort
have to be set together. Installing the same settings in `logs@custom` or `logs-otel@custom` would switch every logs data stream they
apply to, not only the client ones.
