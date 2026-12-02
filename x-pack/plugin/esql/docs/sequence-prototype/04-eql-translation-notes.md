# EQL-to-ES|QL translation notes

Patterns and behavioral differences observed when translating existing prebuilt EQL sequence rules into ES|QL. [Corpus results](05-prototype-capabilities-and-evidence.md#rule-behavior).

## High-level differences from EQL

| Behavior | EQL | ES\|QL prototype |
|---|---|---|
| Chain selection | Advances eligible partial chains stage by stage on ordered, keyed events; older partial state can be trimmed as newer transitions advance. | Searches backward from each final event for the latest valid chain. The two engines can choose different middle events. |
| Overall window | `maxspan` is optional for positive sequences. | `WITHIN` is required. |
| Keys | Optional key fields can match on null. Multivalued keys can match by element. | Rows with a null key component are skipped. Use `MV_EXPAND` to match by element. |
| Result | Returns the sequence's events. | Returns the explicit `PRIMARY` row, with `MEMBER` for other fields and `sequence_provenance` for all matched document IDs. |
| Query surface | Supports `until`, `with runs`, missing events, and an explicit tiebreaker. | Two to four positive local stages; those EQL options and cross-cluster searches are unsupported. |

## Quick mapping reference

| EQL construct | ES\|QL prototype equivalent or boundary |
|---|---|
| `sequence by host.id with maxspan=5m` | `SEQUENCE BY host.id WITHIN 5m PRIMARY <stage>` |
| `[process where ...]` | No implicit category filter—filter explicitly in the stage with `MV_CONTAINS(event.category, "process")` (not scalar `==`, which drops events carrying multiple `event.category` values). |
| Optional `by` key matching on null | Prototype skips rows with any null key component (including nulls from `unmapped_fields: nullify`). |
| No `maxspan` | Requires an explicit `WITHIN` separate from the rule's lookback window. |
| >4 stages, `until`, `with runs`, missing events, explicit tiebreakers, or CCS | Out of scope for the prototype; stays on EQL for now. |

**Filter checks.** To exclude values while keeping missing rows in a mapped field, use `NOT MV_CONTAINS(field, "x")` or `NOT MV_INTERSECTS(field, ["a", "b"])` (scalar `!=` drops missing rows; `MV_CONTAINS` with a list tests all values). For case-insensitive wildcards on arrays, lowercase and use `MV_LIKE` or `MV_RLIKE` (evaluated after fetch; all four `MV_*` functions carried preview annotations on the reviewed build).

## Joining on differing field names (Password Reset & Entra)

*Exercises: stage-local `BY` aligned by position across sources—and motivates a native `BY alias = field` shorthand to rename differing fields without an extra `EVAL`.*

Password Reset shares `winlog.computer_name` and pairs a network logon's `TargetLogonId` with a later reset's `SubjectLogonId`. Raw stage-local keys leave the later-stage key prefilter available, whereas naming the key with `EVAL` in a later stage can disable that prefilter.

```esql
SEQUENCE BY winlog.computer_name WITHIN 1m PRIMARY password_reset
  (FROM windows_security
    | WHERE ...) AS network_logon BY winlog.event_data.TargetLogonId,
  (FROM windows_security
    | WHERE ...) AS password_reset BY winlog.event_data.SubjectLogonId
```

Entra scopes each stage to its own data stream and pairs `user_principal_name` with `initiated_by.user.userPrincipalName` by position.

```esql
SEQUENCE WITHIN 5m PRIMARY registration
(
  FROM logs-azure.identity_protection-*
  | WHERE data_stream.dataset == "azure.identity_protection"
) AS identity_alert BY azure.identityprotection.properties.user_principal_name,
(
  FROM logs-azure.auditlogs-*
  | WHERE data_stream.dataset == "azure.auditlogs" AND
    event.action == "Register device"
) AS registration BY azure.auditlogs.properties.initiated_by.user.userPrincipalName
```

A syntax alternative for the native design is naming the shared identity directly in each stage's `BY` (for example, `BY Esql.session_id = winlog.event_data.TargetLogonId`), matching ES|QL `STATS` syntax.

## Multivalued keys and middle-event selection (M365 OAuth)

*Exercises: explicit opt-in (`MV_EXPAND`) for multivalued join keys and latest-valid vs. EQL middle-member differences.*

- **Multivalued keys:** EQL implicitly tries each element of a multivalued key like `related.user`. The prototype rejects direct multivalued keys (HTTP 400) and requires explicit `MV_EXPAND related.user` in each stage. When two key elements match, both engines return two rows sharing the same primary event; projecting the expanded key shows why each row qualified.
- **Middle-event selection:** On 3- or 4-stage chains where multiple middle events fit, EQL advances eligible partial chains stage by stage while `SEQUENCE` searches backward from the final event for the latest valid chain. In M365 OAuth, both engines matched the same start and end events, with EQL choosing the earlier middle token and `SEQUENCE` choosing a newer one (**same alert, different middle event**). Equal-timestamp ties can also shift results across shard layouts. [Time and tie contract](02-semantics-reference.md#processing-order-recency-order-and-ties).

## How we checked parity

When comparing EQL translations against the prototype, we pinned physical sources, lookback windows, and ordering vs. ingest clocks, checked per-stage candidate IDs before testing cross-stage `MEMBER` filters, and verified ordered provenance IDs, multiplicity, warnings, and the chosen `PRIMARY` event fields (since provenance alone can match even if the wrong stage is marked `PRIMARY`).
