---
navigation_title: "LEEF"
applies_to:
  stack: preview 9.7
  serverless: preview
---

# LEEF processor [leef-processor]

Extracts fields from an event in the IBM Log Event Extended Format (LEEF), version 1.0 or 2.0.

A LEEF record has a header of pipe-separated fields, followed by `key=value` attributes:

```
LEEF:Version|Vendor|Product|Version|EventID|[DelimiterCharacter|]key=value<delimiter>key=value
```

LEEF 1.0 separates the attributes with tabs. LEEF 2.0 adds the `DelimiterCharacter` field, which holds the delimiter as a single character or as its hex value with an `x` or `0x` prefix, for example `^`, `x5E` or `0x5E`. When the field is empty or missing, the processor uses a tab. When a LEEF 1.0 record contains no tab but has spaces, the processor splits the attributes on spaces.

A new attribute starts only where the delimiter is followed by `key=`, so values can contain the delimiter, including repeated delimiters. Attribute values are kept as sent, without unescaping. If a key repeats, the first value is used.

Text in front of the record, for example a syslog header, is ignored. To keep it, extract it first, for example with a [`grok` processor](/reference/ingest-processor/grok-processor.md).

$$$leef-options$$$

| Name                  | Required | Default | Description                                                                                                                                                                         |
|-----------------------|----------|---------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `field`               | yes      | -       | The field that contains the LEEF event.                                                                                                                                             |
| `target_field`        | no       | `leef`  | The field that the LEEF version, the declared delimiter and the attributes without an ECS mapping are written into.                                                                 |
| `ignore_missing`      | no       | `false` | If `true` and `field` does not exist or is `null`, the processor quietly exits without modifying the document.                                                                      |
| `ignore_empty_values` | no       | `true`  | If `true`, attributes with empty values are ignored.                                                                                                                                |
| `timezone`            | no       | UTC     | The time zone for `devTime` values without time zone information. Supports [template snippets](docs-content://manage-data/ingest/transform-enrich/ingest-pipelines.md#template-snippets). |
| `description`         | no       | -       | Description of the processor. Useful for describing the purpose of the processor or its configuration.                                                                              |
| `if`                  | no       | -       | Conditionally execute the processor. See [Conditionally run a processor](docs-content://manage-data/ingest/transform-enrich/ingest-pipelines.md#conditionally-run-processor).       |
| `ignore_failure`      | no       | `false` | Ignore failures for the processor. See [Handling pipeline failures](docs-content://manage-data/ingest/transform-enrich/ingest-pipelines.md#handling-pipeline-failures).             |
| `on_failure`          | no       | -       | Handle failures for the processor. See [Handling pipeline failures](docs-content://manage-data/ingest/transform-enrich/ingest-pipelines.md#handling-pipeline-failures).             |
| `tag`                 | no       | -       | Identifier for the processor. Useful for debugging and metrics.                                                                                                                     |

## Field mapping [leef-processor-mapping]

The header fields and the predefined LEEF attributes are written to ECS fields at the root of the document:

| LEEF                                                       | ECS field                                                              |
|------------------------------------------------------------|------------------------------------------------------------------------|
| Vendor, Product, Version                                   | `observer.vendor`, `observer.product`, `observer.version`              |
| EventID                                                    | `event.code`                                                           |
| `devTime`                                                  | `@timestamp`                                                           |
| `src`, `dst`                                               | `source.address` and `source.ip`, `destination.address` and `destination.ip` |
| `srcPort`, `dstPort`                                       | `source.port`, `destination.port`                                      |
| `srcPostNAT`, `dstPostNAT`                                 | `source.nat.ip`, `destination.nat.ip`                                  |
| `srcPostNATPort`, `dstPostNATPort`                         | `source.nat.port`, `destination.nat.port`                              |
| `srcMAC`, `dstMAC`                                         | `source.mac`, `destination.mac`                                        |
| `srcBytes`, `dstBytes`                                     | `source.bytes`, `destination.bytes`                                    |
| `srcPackets`, `dstPackets`, `totalPackets`                 | `source.packets`, `destination.packets`, `network.packets`             |
| `proto`                                                    | `network.transport` for a name, `network.iana_number` for a number     |
| `sev`                                                      | `event.severity`                                                       |
| `usrName`                                                  | `user.name`                                                            |
| `url`                                                      | `url.original`                                                         |

`source.ip` and `destination.ip` are only set when `src` or `dst` is an IP address. MAC addresses in colon, hyphen or dotted notation are written as upper-case octets separated by hyphens, for example `00-1A-2B-3C-4D-5E`. A value that can't be converted, for example a port that isn't a number or a MAC field that doesn't hold a MAC address, stays in the attributes.

`devTime` is parsed as an epoch in seconds (10 digits) or milliseconds (13 digits), or with the Java date pattern in `devTimeFormat`. `calLanguage` and `calCountryOrRegion` select the locale for month and day names. If the pattern has no year, the current year is used.

All other attributes are written to `<target_field>.attributes` with their original names. The LEEF version is written to `<target_field>.version` and a declared LEEF 2.0 delimiter to `<target_field>.delimiter`.

The processor fails if the field contains no LEEF record, if the header is incomplete, or if a LEEF 2.0 delimiter is neither a single character nor a valid hex value.

## Example [leef-processor-example]

```js
POST _ingest/pipeline/_simulate
{
  "pipeline": {
    "processors": [
      {
        "leef": {
          "field": "message",
          "timezone": "Europe/Berlin"
        }
      }
    ]
  },
  "docs": [
    {
      "_source": {
        "message": "LEEF:2.0|ExampleCorp|ExampleIDS|7.3|sig_1001|^|cat=Intrusion^src=192.0.2.50^dst=198.51.100.60^dstPort=22^proto=TCP^sev=9^devTime=1796293020000"
      }
    }
  ]
}
```
% NOTCONSOLE

The document looks like this after the processor runs:

```js
{
  "@timestamp": "2026-12-03T11:17:00.000+01:00",
  "message": "LEEF:2.0|ExampleCorp|ExampleIDS|7.3|sig_1001|^|cat=Intrusion^src=192.0.2.50^dst=198.51.100.60^dstPort=22^proto=TCP^sev=9^devTime=1796293020000",
  "observer": {
    "vendor": "ExampleCorp",
    "product": "ExampleIDS",
    "version": "7.3"
  },
  "event": {
    "code": "sig_1001",
    "severity": 9
  },
  "source": {
    "address": "192.0.2.50",
    "ip": "192.0.2.50"
  },
  "destination": {
    "address": "198.51.100.60",
    "ip": "198.51.100.60",
    "port": 22
  },
  "network": {
    "transport": "tcp"
  },
  "leef": {
    "version": "2.0",
    "delimiter": "^",
    "attributes": {
      "cat": "Intrusion"
    }
  }
}
```
% NOTCONSOLE
