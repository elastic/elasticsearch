# Worked SEQUENCE rule patterns

Worked detection rules illustrating how real Security use cases exercise per-stage preparation, cross-stage comparisons, `MV_EXPAND`, and `PRIMARY` output in ES|QL.

A minimal two-stage rule anchoring on `script_run` as `PRIMARY` and projecting the earlier download's path:

```esql
SEQUENCE BY host.id, user.id WITHIN 3m PRIMARY script_run
  (FROM file_events | WHERE ...) AS downloaded_script,
  (FROM process_events | WHERE ...) AS script_run
| EVAL download_path = MEMBER(downloaded_script, file.path)
```

## Core authoring patterns

- **Keys:** Put equalities shared by every stage in header `BY`; use stage-local `BY` (aligned by position) when field names differ across sources. Computed keys can disable the [later-stage key prefilter](06-prototype-engine-lessons.md#when-later-reads-can-filter-by-key).
- **Windows:** Require an overall `WITHIN`; add per-stage `WITHIN` gaps when adjacent timing matters.
- **Stage names:** In the prototype, stage names are unquoted and case-sensitive (ECS names such as `process`, `file`, and `user` are reserved).
- **Output and provenance:** Primary-stage fields pass straight into the downstream pipeline; other stages project via `EVAL x = MEMBER(stage, field)` using the stage's final column names. Request `_id`, `_index`, or `_version` with `METADATA` per stage `FROM` (indexed stage search rejects `METADATA _score`). `sequence_provenance` supplies source document identities.
- **Condition placement:** Put cross-event filters in a stage's final `WHERE` group (only `KEEP`, `DROP`, or `RENAME` may follow) so they govern selection; a downstream `WHERE` only filters finished chains. [MSIEXEC example](01-security-requirements-proposal.md#why-comparisons-must-run-during-selection).

## Certificate issuance and sign-in

*Exercises: normalized join keys (`EVAL` + `BY`) and cross-stage inequality (`!= MEMBER(...)`) during selection.*

```esql
SEQUENCE BY Esql.serial WITHIN 1h PRIMARY signin
(
  FROM certificate-events
  | WHERE event.code == "4887"
  | EVAL Esql.serial = TO_UPPER(winlog.event_data.SerialNumber),
      Esql.requester = TO_LOWER(REPLACE(winlog.event_data.Requester, """^.*\\""", ""))
  | WHERE Esql.serial != "" AND Esql.requester IS NOT NULL
) AS issued,
(
  FROM certificate-events
  | WHERE event.code == "4768" AND
      winlog.event_data.Status == "0x0" AND
      winlog.event_data.PreAuthType IN ("15", "16", "17")
  | EVAL Esql.serial = TO_UPPER(winlog.event_data.CertSerialNumber),
      Esql.target = TO_LOWER(winlog.event_data.TargetUserName)
  | WHERE Esql.target != MEMBER(issued, Esql.requester)
) AS signin
| EVAL Esql.requester = MEMBER(issued, Esql.requester),
    Esql.issued_at = MEMBER(issued, @timestamp)
| KEEP @timestamp, Esql.target, Esql.requester, Esql.issued_at, sequence_provenance
```

Running the inequality inside `signin` rejects self-sign-ins and missing identities during selection, and filtering `Esql.requester IS NOT NULL` in `issued` keeps unusable rows out of the waiting list. Assumes a single issuing CA (multi-CA rules also key on issuer); clock skew between CA and DC can reorder close events. [Replay evidence](05-prototype-capabilities-and-evidence.md#rule-behavior).

## Download, installer, and file write (RMM)

*Exercises: 3-stage correlation with partial-chain conditions (only stages 1–2 share user and path because stage 3 runs as `SYSTEM`), `MV_EXPAND` on array arguments, and anchoring `PRIMARY` on stage 1.*

Expanding a copy of `process.args` lets each argument match the downloaded path while retaining the full argument array for analysts. [RMM query, fixture, and expected result](examples/rmm/README.md).

## Azure Run Command and endpoint process

*Exercises: separate cloud and endpoint sources, `COALESCE`-derived keys, and aligning `date`/`date_nanos` key buckets while preserving native `@timestamp` ordering.*

Illustrative source names; stage filters omitted:

```esql
SEQUENCE BY Esql.host_name, Esql.time_bucket WITHIN 2m PRIMARY run_command
(
  FROM azure-activity
  | EVAL Esql.host_name = COALESCE(TO_LOWER(host.name), TO_LOWER(azure.resource.name)),
      Esql.time_bucket = TO_DATETIME(DATE_TRUNC(2 minutes, @timestamp))
) AS run_command,
(
  FROM endpoint-processes
  | EVAL Esql.host_name = TO_LOWER(host.name),
      Esql.time_bucket = TO_DATETIME(DATE_TRUNC(2 minutes, @timestamp))
) AS vm_process
```

Casting `DATE_TRUNC` with `TO_DATETIME` aligns mixed `date`/`date_nanos` sources onto one key type without changing event ordering. With `run_command` as primary, analysts project `MEMBER(vm_process, process.command_line)` for endpoint context. [Replay evidence](05-prototype-capabilities-and-evidence.md#rule-behavior).

## Multivalue expansion and validation notes

- **Expand deliberately:** `MV_EXPAND` turns each element into its own candidate row (occupying a waiting-list slot in earlier stages, or searching independently in the final stage). Filter unrelated elements first, expand a copy when analysts need the full array, and note that indexed keyword arrays come back sorted and deduplicated.
- **Validation and key changes:** Candidate-drop warnings can accompany expected rows on one window and missing matches on another. Moving an equality into `BY` changes retention and consumption boundaries, so member identities and match counts must be rechecked. [Grouping evidence](05-prototype-capabilities-and-evidence.md#scope-and-retention) · [Completeness rules](02-semantics-reference.md#6-warnings-failures-and-completeness).
