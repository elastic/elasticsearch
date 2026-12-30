# metering-usage-store

Stores metered usage inside self-managed clusters (plain installs, ECE, ECK).

## Access

| API | Action | Permitted callers |
|---|---|---|
| `POST /_metering/usage` | `indices:data/write/metering/usage` | Kibana only (internally: `METERING_ORIGIN`) |
| `GET /_metering/usage/_totals` | `cluster:admin/xpack/metering/usage/totals` | Kibana and any user with the `manage` or `all` cluster privilege (e.g. `superuser`) |

## Usage REST API: `POST /_metering/usage`

The request body is a JSON array of usage records in the **Usage API v1** format (`POST /api/v1/usage`).
Though, only the commonly used subset of the v1 schema is supported, unknown fields are rejected:

| Field | |
|---|---|
| `id` | **required**, used for deduplication |
| `usage_timestamp` | **required** |
| `creation_timestamp` | **required**, but discarded |
| `usage.[type, quantity]` | **required** |
| `usage.sub_type` | optional, **stored**: breaks down usage within its type, must be low cardinality |
| `usage.[metadata.*]` | optional, discarded |
| `source.[id, instance_group_id]` | **required**, but discarded |
| `source.[account, provider, region, metadata.*]` | optional, discarded |

Only a limited subset of fields is useful in this context and actually stored.
Nevertheless, to maintain compatibility, the same set of required fields is enforced.

```json
[
  {
    "id": "wf-run-0001",
    "usage_timestamp": "2027-01-04T10:15:00Z",
    "creation_timestamp": "2027-01-04T10:15:02Z",
    "usage": { "type": "workflows", "quantity": 1 },
    "source": { "id": "kibana", "instance_group_id": "my-cluster" }
  }
]
```

### Validation

The batch is all or nothing: a single invalid record fails the whole batch with `400` a done by **Usage API**:

- at most 1000 records per request
- unknown fields are rejected
- `id` and `usage.type`: non-empty, printable ASCII only, combined at most 511 chars
- `usage.sub_type`: if present, non-empty and printable ASCII only
- `usage.quantity`: an integer ≥ 0
- `usage_timestamp` and `creation_timestamp`: RFC 3339, examples `2027-01-04T10:15:00Z` or `2027-01-04T10:15:00.123+01:00`
- `usage_timestamp`: no more than 7 days before or 1 day after the node's current time

Not validated, but a contract: a resend keeps its `id`, `usage_timestamp` and `usage.sub_type`, and sub-types are low cardinality.

### Response

| Response | Meaning | What to do |
|---|---|---|
| `201`, empty body | the whole batch was accepted, including duplicates | done |
| `400` | rejected due to one or several invalid records| fix / drop the batch, don't retry unchanged |
| `429` / `503` | temporary failure, or the store isn't ready | resend the whole batch later |

Writes are idempotent: records are deduplicated by `usage.type` together with `id`, so resending a batch is always safe.

## Usage reporting REST API: `GET /_metering/usage/_totals`

Returns the total quantity and the day of first usage per instance group and usage type.

| Param | |
|---|---|
| `since` | optional, the first UTC day included, `yyyy-MM-dd` |
| `until` | optional, the first UTC day **excluded**, `yyyy-MM-dd`; must be after `since` |

```
GET /_metering/usage/_totals?since=2027-01-01&until=2028-01-01
```

```json
{
  "cluster_uuid": "<own cluster uuid>",
  "since": "2027-01-01",
  "until": "2028-01-01",
  "instance_groups": {
    "<cluster uuid>": {
      "workflows": { "total": 12345, "first_usage": "2027-01-04" }
    }
  }
}
```

- `since` and `until` are echoed back as given, or `null` if absent, so a copied report names its period.
- `first_usage` is the UTC day of the earliest usage within the range.
- `instance_groups` normally holds only the cluster's own UUID. Other UUIDs come from snapshots of other clusters.

## Internal transport API to store usage (`StoreUsageAction`)

This is a temporary workaround until a common metering system is available in 9.8.

**Setup:** add `extendedPlugins = ['x-pack-metering-usage-store']` to your plugin's `build.gradle`.

```java
Client meteringClient = new OriginSettingClient(client, StoreUsageAction.METERING_ORIGIN);
List<StoreUsageAction.UsageRecord> records = List.of(
    new StoreUsageAction.UsageRecord("esql_df" + ":" + nodeId + ":" + timestamp, timestamp, "esql_df", null, cpuMillis)
);
meteringClient.execute(StoreUsageAction.INSTANCE, new StoreUsageAction.Request(records), listener);
```

- **Use `METERING_ORIGIN`:** without it, the call may get authorized as the current user if the thread context gets polluted
- **Namespace your ids:** not automatically prefixed with the type, unlike REST ids; must be unique and stable across reties
- **Keep resends identical:** a resend keeps its id, `usage_timestamp` and `sub_type`; sub-types must be low cardinality
- **Internal callers are trusted:** no batch size, timestamp or quantity checks, invalid records get dropped with a warning in case of:
  - an empty `id`, or an `id` over 512 chars
  - a `type` exceeding the keyword term length
  - a `sub_type` that is empty or exceeds the keyword term length (omit it as `null` instead)

### Error handling

| Listener | Meaning | What to do |
|---|---|---|
| `onResponse` | the whole batch was accepted, including duplicates and potentially dropped records | done |
| `onFailure` | the batch may or may not have been stored | resend the **whole batch** later, with the same ids |

Resending is safe because writes are deduplicated by id.

