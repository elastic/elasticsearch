---
navigation_title: "Redact processor timeout"
description: Starting in 9.5.9, 9.6.1, and 9.7.0, the Redact processor enforces the Grok watchdog timeout, so slow patterns can fail document indexing.
products:
  - id: elasticsearch
applies_to:
  stack: ga 9.5
  serverless: ga
---

# Redact processor enforces the Grok watchdog timeout [redact-watchdog-breaking-change]

The [Redact processor](/reference/ingest-processor/redact-processor.md#grok-watchdog-redact) enforces the Grok watchdog timeout starting with {{es}} 9.5.9, 9.6.1, and 9.7.0. Previously, Redact pattern matching did not enforce the timeout, despite the documented behavior. This is fixed by [#162786](https://github.com/elastic/elasticsearch/pull/162786).

## Impact [redact-watchdog-impact]

Slow Redact patterns that previously completed can now fail with `Grok pattern matching timed out`. The watchdog interrupts each individual search for a pattern match that exceeds `ingest.grok.watchdog.max_execution_time`, which defaults to `1s`. The limit applies to each search, rather than the total time spent redacting a field or processing a document.

Unless the pipeline handles the failure, indexing the affected document fails. Review your pipeline's [failure handling](docs-content://manage-data/ingest/transform-enrich/ingest-pipelines.md#handling-pipeline-failures) so that a redaction failure does not result in indexing sensitive text without redacting it.

## Action [redact-watchdog-action]

Before upgrading, test pipelines that use Redact with representative documents, including large inputs and text that does not match the patterns. Optimize slow patterns in `patterns` and `pattern_definitions` so that each search completes within the timeout. Pipelines whose pattern searches already complete within the timeout require no changes.

If you need time to optimize a slow pattern, the available mitigation depends on your deployment type:

| Deployment type | Mitigation |
| --- | --- |
| Self-managed or {{eck}} | Temporarily increase `ingest.grok.watchdog.max_execution_time` in the {{es}} node configuration on every node that runs ingest pipelines. This is a static setting and requires a node restart. Follow the [configuration procedure for your deployment](docs-content://deploy-manage/stack-settings.md). |
| {{ech}} | Optimize the patterns. If you need a temporary timeout increase, contact Elastic Support; the setting is not available through the deployment's user settings. |
| {{ece}} | Optimize the patterns. If you need a temporary timeout increase, contact your platform administrator; the setting is not available through the deployment's user settings. |
| {{serverless-full}} | Optimize the patterns. Elastic manages the timeout, and you cannot change `ingest.grok.watchdog.max_execution_time`. |

Increasing the timeout also allows [Grok processors](/reference/ingest-processor/grok-processor.md#grok-watchdog) to run longer. Restore the previous timeout after optimizing the patterns so that slow expressions are interrupted promptly.
