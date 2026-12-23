# esql-usage-reporting

Reports the CPU time of ES|QL queries over external sources (Data Federation) to the Elastic Usage API, so that it can be metered:
on hosted (ECH) deployments, and to the usage store of the cluster on self-managed ones. Serverless has its own collector; this
plugin is `STATEFUL_ONLY` and is not loaded when stateless is enabled, because two meters would count the same queries twice.

## Never active on Serverless

Serverless has its own collector, and two meters would meter every Data Federation query twice. Two independent protections:

1. **The loader.** The plugin declares `deploymentTarget = 'STATEFUL_ONLY'` in `build.gradle`, so a node with `stateless.enabled`
   set to `true` does not load it.
2. **The guard.** If the plugin is loaded anyway, `EsqlUsageReportingPlugin#createComponents` checks `isStateless` first, before any
   of this plugin's settings decide anything (only the deployment id is read, for the log line): it builds nothing (no accumulator, no sink of any kind, no metric), the listener keeps its
   no-op accumulator, and one ERROR `usage-reporting inactive: ... reason="stateless"` is logged per node start, whether or not
   reporting is enabled. The message carries no setting value other than the deployment id.

## Where the usage goes (the sink rule)

When the plugin is enabled it chooses one destination, once, at startup, after the stateless guard, and never uses both:

1. **A complete Usage API configuration** (`url`, the client certificate and the four identity values): the Usage API. The local
   store is not even looked for.
2. **Otherwise, with none of those settings set, a local usage store if the node has one** (self-managed: a plain installation, ECE and ECK): the store of the
   cluster. Its records carry the node id only, because the store stamps the cluster's own identity. The store has no exemption
   field, so with this sink `report_exempt` has no effect: failed and cancelled queries are never accumulated and no exempt record is built.
3. **Otherwise nothing:** one WARN `usage-reporting no-sink:` when none of the settings is set and there is no store, and the plugin
   stays inactive.

A configuration that is set in part (some of the Usage API settings, not all) is a hosted node whose Cloud injection is broken, so the
local store is never used there (it has no compaction and the first write creates its index): one ERROR `usage-reporting inactive:`
with `reason="configuration"` names what is missing and the usage is not reported. Any non-empty `ssl.*` value of this plugin (a lone `ssl.verification_mode`, say) counts as a Usage API setting too. Only a node with none of the Usage API settings
is a candidate for the local store. One INFO line, `usage-reporting sink-selected: deployment="..." sink="usage_api"` or `"local_store"`, says what was
chosen; no line carries a setting value.

`enabled` keeps its meaning and its default (`false`): this rule changes no behaviour for a node that has not enabled the plugin.
Known gap: a hosted node whose Cloud injection failed completely (no setting of the Usage API at all) is indistinguishable from a self-managed one. `StoreLocalSinkFactory` does not refuse it: it reports a store whenever the feature flag of the store plugin is on.

The local store is found through the feature flag `metering_usage_store` of the `x-pack-metering-usage-store` plugin (`es.metering_usage_store_feature_flag_enabled`, on in snapshot builds, off in release builds). This plugin extends that plugin, so it does not load without it. `StoreLocalSinkFactory` builds `StoreUsagePublisher` with `ActionStoreWriter`, which calls the store's local-only action `StoreUsageAction` with the `metering` origin; a failure with status 429 or 503 is a retry of the whole batch; any other failure, and a wait that times out, is thrown and is a retry as well (logged as a warning from the first time). Record ids are the same as on hosted (`<usage type>:<node id>:<deployment id>:<drain time>`, with the node id in both places), and no `usage.sub_type` or metadata is sent.

## Activation

Disabled by default: with default settings a node behaves exactly as without the plugin. Cloud enables it with
`xpack.esql.usage_reporting.enabled: true` and the settings below. If it is enabled but `url` is missing or is not an absolute
`https` URL without credentials, an identity value is missing, or (for an `https` url) there is no client certificate (`ssl.certificate` and `ssl.key`,
or `ssl.keystore.path`), the node still starts and logs one ERROR listing the problems; the plugin stays inactive (a configuration with none of these settings at all logs the `no-sink` WARN instead, or uses the local store if there is one): a node that does
not start for a reporting reason is worse than a node that does not report. Snapshot builds also accept an `http` url, for tests.
An invalid value of a setting that only tests change (for example a period that does not divide an hour) fails the startup.

## The record

The records have the shape of the ones that the Serverless collector sends for the same kind of usage:

- `id` is `<usage type>:<key>:<deployment id>:<drain time to the second>`, for example
  `es_esql_external_sources_cpu:<node id>:<deployment id>:2026-12-14T17:10:00Z`. The key is the node id; exempt usage (`report_exempt`, off)
  appends its outcome to the key (`<node id>_failed`). The same drain always gives the same ids, so a retry is a duplicate for the Usage
  API. Two drains of one node are at least a second apart, because the id has the time to the second.
- `usage_timestamp` is the drain time, the end of the period; `creation_timestamp` is when the record was built.
- `usage.period_seconds` is the configured `period`, whatever window the drain really covers.
- `usage.metadata` has the CPU components that are not zero, in nanoseconds, and the real window of the record: `period_start` (ISO) and
  `window_seconds`. The first drain after a start, a delayed one and the final one on shutdown cover a shorter or longer window than the
  period.
- Usage of the last minutes of a day or month is attributed to the next one, at most one period, as on Serverless.

## Settings

All node scoped and not dynamic. Names and defaults are tentative.

| Setting (prefix `xpack.esql.usage_reporting.`) | Default | Meaning |
|---|---|---|
| `enabled` | `false` | master switch |
| `url` | none | Usage API endpoint, required when enabled; filtered from the settings output |
| `period` | `5m` | reporting interval, must divide one hour; also the `period_seconds` of each record, whatever window the drain really covers |
| `batch_size` | `100` | records per request, 1 to 1000 |
| `request_timeout` | `30s` | timeout of one request |
| `pending_max` | `1000` | bound of the records built but not yet accepted |
| `report_exempt` | `false` | also send non-success outcomes, as exempt records that are not counted; no effect with the local store sink |
| `deployment_id`, `cluster_id`, `provider`, `region` | none | identity injected by Cloud, required when enabled |
| `ssl.*` | none | client certificate profile for the mutual TLS connection (an `SslProfileExtension`); any non-empty value counts as a Usage API setting for the sink rule; validated by x-pack-core at startup, so a partial PEM configuration fails the node there |

## Monitoring

The conditions worth watching, and what carries each of them: a log line, which is written whether or not metrics are collected,
and a metric. A log pattern is the start of the message, `usage-reporting <event>:`, followed by the fields that are named (the whole
format is under "Logs").

| Condition | Log pattern (level) | Metric |
|---|---|---|
| Reporting failing | `usage-reporting reporting-failing:` (WARN, once, at the third whole cycle in a row that fails; ends with `reporting-recovered:`, INFO); `refusal-started:` (WARN, the Usage API answers 401 or 403; ends with `refusal-cleared:`); `batch-held:` (WARN, the Usage API answers something that does not say the batch was written, or rejects a whole batch; ends with `batch-held-cleared:`); `cycle-error:` (WARN, a stage of the cycle threw, with `stage` drain or publish) | `errors.total`, `request.duration.histogram`, `cycles.total` with result `failed` |
| Reporting stalled | the **absence** of `usage-reporting summary:` for a node that is up: one INFO line per hour per enabled node, so no line for more than two hours. Also `summary` with `records_sent="0"` while `records_pending` is not 0; and, as ERROR, `schedule-failed:` (the next cycle could not be scheduled, nothing is reported until the node restarts), `inactive:` (enabled but incomplete, failed to start, or loaded on a stateless node, where it must never run: nothing is reported) and `identity-incomplete:` | no increase of `records.sent.total` or of `cycles.total` with result `ok` while records are pending |
| Pending records growing | `summary` fields `records_pending` and `oldest_pending_age_ms` (the age of the drain time of the oldest pending record, about 0 for a healthy one: alert above a few periods) | `records.pending.current`, `records.pending.oldest_age_millis.current` |
| Records dropped | `usage-reporting records-dropped:` (ERROR, reason `bound`, `conflict` or `invalid`) and `usage-reporting usage-lost:` (ERROR, reason `build_failed`, `store_failure`, `shutdown_pending`, `flush_timeout` or `flush_interrupted`): usage that will never be reported, one line per event with the number of records, their quantity, the nominal window they cover (the end is the record timestamp, the start one `period` before; the real window of a short or late drain is in the record metadata) and their ids; also `summary` field `records_dropped` | `records.dropped.total` (it counts records: `usage-lost` with `build_failed` is not in it) |
| Reconciliation gap | `summary` fields `usage_recorded_ms` (cumulative, since the node started, what the queries recorded) and `usage_sent_ms` (cumulative, what the Usage API accepted): the first is above the second by what is pending, what was lost, the part of a millisecond that each drain drops and what has been recorded since the last drain, so a gap that keeps growing is a gap to explain | `usage.cpu.nanos.total` against `usage.sent.millis.total` |

`refusal-started`, `batch-held` and `reporting-failing` are written once when the problem starts, not at every cycle, so a rule that
only asks for "a line in the last N minutes" resolves while the problem goes on. Alert on "Reporting failing" with a rule that
stays open until the matching `refusal-cleared`, `batch-held-cleared` or `reporting-recovered` line, and back it with the `summary`
fields `records_pending` and `oldest_pending_age_ms`, which are written every hour whatever happens.

For a loss, the rule should alert on any `records-dropped:` or `usage-lost:` line, which are ERROR and always carry the deployment.
The `summary` fields are per node: `records_sent` and `records_dropped` count since the previous summary (the `interval_s` field
says how long that was), `usage_recorded_ms` and `usage_sent_ms` since the node started.

## Logs

The log lines that rules can match are plain text, so that they work wherever logs are shipped as a logger and a message. A rule
matches the logger (`org.elasticsearch.xpack.esql.usage.*`) and the text of the message. The form is fixed, and the tests assert their exact text, so that a change to one is a
change to a rule:

```
usage-reporting <event>: name="value" name="value" ...
```

The event and the names are fixed, and so is their order. A value never contains a double quote (it becomes a single quote) or a
line break, and never a query or data of a customer: only ids, the usage type, numbers and the error text of the Usage API. A field
that is not known or empty is `unknown`, a list that is empty is `none`. Many records that are lost together are **one** line with the count
and the first ten ids (then `,+N more`), never one line per record. Loss lines have the fields
`deployment type reason records quantity_ms window ids detail`, where `window` is `start/end` in ISO-8601 or `n/a`.

| Event | Level | When | Fields after the deployment |
|---|---|---|---|
| `records-dropped` | ERROR | records evicted by the bound of the pending store, in conflict with another of the same id, or rejected as invalid | the loss fields |
| `usage-lost` | ERROR | usage that will never be reported although it was recorded: the records of a drain could not be built (`build_failed`) or kept (`store_failure`), or records are left when the node stops (`shutdown_pending`, `flush_timeout`, `flush_interrupted`) | the loss fields |
| `refusal-started`, `refusal-cleared` | WARN, INFO | the Usage API refuses with 401 or 403, and the first cycle that it does not | `detail` (started) |
| `batch-held`, `batch-held-cleared` | WARN, INFO | the Usage API answers a batch without saying it was written, or rejects all of a batch: the records stay pending | `detail` (held) |
| `reporting-failing`, `reporting-recovered` | WARN, INFO | three whole cycles in a row failed, and the first one that succeeds after that | `cycles`, `detail` / `failed_cycles` |
| `cycle-error` | WARN | a stage of the cycle threw (the next cycle covers the same records or windows) | `stage`, `detail` |
| `schedule-failed` | ERROR | the next cycle could not be scheduled, usually a node that is shutting down | `detail` |
| `identity-incomplete` | ERROR | the identity is missing a part, so nothing can be attributed: the usage of the drain is dropped (every drain is logged) | `missing`, `quantity_ms`, `detail` |
| `sink-selected` | INFO | once at startup, naming the chosen sink (`usage_api` or `local_store`) | `sink` |
| `no-sink` | WARN | enabled, but there is neither a Usage API configuration nor a local store: nothing is reported | `detail` |
| `inactive` | ERROR | enabled, and some Usage API settings are set but not all or invalid (`reason="configuration"`), or the plugin failed to start (`startup_failure`), or it is loaded on a stateless node, enabled or not (`stateless`: a double metering risk, not a configuration problem) | `reason`, `detail` |
| `summary` | INFO | once an hour per enabled node, by the first cycle in a later hour of the wall clock | `node interval_s records_sent records_pending oldest_pending_age_ms records_dropped failed_cycles last_cycle usage_recorded_ms usage_sent_ms` |

The refusal, the held batch and the failing line are logged **once per change**: they last until someone acts, so they are written
when they start or when their kind changes (the status of the answer, not its text) and once more when they end; the metrics count
every occurrence. `failed_cycles` is the number of whole cycles that failed in a row at that moment, so a failure that started before a lost line is still
visible every hour. `last_cycle` in the summary is the result of the cycle that wrote it, `ok` or `failed` (a skipped tick is not a cycle). A summary with nothing to report
is still written, with zeros: it is what tells a quiet node from one that does not report.

## Metrics

Published through the node's `MeterRegistry` (APM), only when the plugin is enabled and complete; a disabled or inactive plugin
registers nothing. Names are under `es.esql.usage_reporting.` and follow the family `es.esql.datasources.*` (counters end in
`.total`, histograms in `.histogram`, gauges in `.current`). Attributes are closed sets, never an id, a query or customer data. The
conditions are those of the "Monitoring" table; the log lines carry the same information where metrics are not collected.

| Metric (after the prefix) | Type, unit | Attribute | Meaning | Condition |
|---|---|---|---|---|
| `requests.total` | counter | none | requests sent to the Usage API (a batch can need several, when it is split) | Reporting stalled |
| `errors.total` | counter | `es_usage_status`: HTTP status, `io`, `timeout`, `local` | requests that did not end in an accepted batch (`local`: the request could not be built, nothing was sent) | Reporting failing |
| `request.duration.histogram` | histogram, ms | none | wall time of one request | Reporting failing |
| `request.size.histogram` | histogram, bytes | none | size of the body of one request | none (capacity) |
| `cycles.total` | counter | `es_usage_result`: `ok`, `failed`, `skipped` | reporter cycles; `failed` is a failure of the drain, the builder, the store or the publisher, or a batch the Usage API did not accept; `skipped` is a tick that found the previous cycle still running | Reporting failing, Reporting stalled |
| `records.sent.total` | counter | none | records accepted by the Usage API | Reporting stalled |
| `usage.sent.millis.total` | counter, ms | `es_usage_outcome`: `success`, `failed`, `cancelled` | quantity of the accepted records, by the outcome of the queries behind them | Reconciliation gap |
| `records.dropped.total` | counter | `es_usage_reason`: `bound`, `invalid`, `conflict`, `store_failure` | records lost for good; the same loss is logged at ERROR as `records-dropped` (reason `store_failure`: `usage-lost`), with the ids | Records dropped |
| `records.pending.current` | gauge | none | records built and not yet accepted | Pending records growing |
| `records.pending.oldest_age_millis.current` | gauge, ms | none | age of the drain time (the `usage_timestamp`) of the oldest pending record, 0 if none; about 0 for a healthy record: alert above a few periods | Pending records growing |
| `usage.cpu.nanos.total` | asynchronous counter, ns | `es_usage_outcome` | CPU time recorded by the queries of this node since it started (not reset by a drain); compare with the delivered quantity | Reconciliation gap |

`records.dropped.total` counts records, so a drain whose records could not be built (`usage-lost`, with the window) and the records
still pending at shutdown (`usage-lost`, reason `shutdown_pending`) are not in it: the first shows as `cycles.total` with result `failed`. `errors.total` can
exceed `requests.total` by the `local` errors, which are not requests.

A node that reports nothing at all (the plugin disabled or crashed) is seen by the absence of `cycles.total`, not by a value, as in
the logs it is seen by the absence of the `summary` line.
`usage.sent.millis.total` can be lower than `usage.cpu.nanos.total / 1e6` by what is pending, what was lost, the part of a
millisecond that each drain drops, and the usage recorded since the last drain.

## Status

Everything is wired. What is not in this plugin: the usage store of Core/Infra persists nothing yet (its store is a no-op), so with the
store sink the records reach the store's action and are then discarded. The package javadoc describes the flow. Each piece below
has a factory method in `UsageComponents`; the store sink is built by `StoreLocalSinkFactory`:

| Piece | Added by |
|---|---|
| `UsageAccumulator` (atomic sums per outcome) | the accumulator change |
| `UsageReporter` (aligned schedule, single flight, final flush) | the reporter change |
| `UsageRecordBuilder`, `UsageRecordJson` (record ids, quantity in milliseconds, wire format) | the record change |
| `PendingStore` (bounded, oldest dropped first) | the store change |
| `UsagePublisher` (HTTP over mutual TLS, failure classes, bad record isolation) | the publisher change |
| fake Usage API and integration tests | the fake API change |
| `StoreUsagePublisher`, `ActionStoreWriter`, `StoreLocalSinkFactory` (the local store sink) | the store sink change |
