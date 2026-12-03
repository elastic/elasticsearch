# Ordered event sequences in ES|QL

**TRaDE (Threat Research and Detection Engineering)** needs native ordered event sequences in ES|QL so rule authors can prepare events per stage, compare earlier and later events during chain selection, and return one primary event with supporting member fields and source identities.

Cross-dataset rules are the main reason each stage names its own source instead of scanning `logs-*` and filtering per stage. While the `EQL` source command handles stage filters, keys, and ordering on its own surface, downstream ES|QL can only filter a chain `EQL` already chose. The `EQL` command can co-exist with a native design: it carries existing EQL rules as they are, while a native command serves sequences written in ES|QL; migrating common EQL rules is a second goal.

We built an exploratory prototype (code as of `279587c9c6e8`) to test these requirements on real rules, measure scale trade-offs, and surface engine edge cases. Below are the requirements and four design preferences to align on.

## What detection rules need

Of the 403 prebuilt ES|QL rules on `main` (2 December), 22 already emulate ordered or timed correlation, using workarounds like multi-pass `INLINE STATS`, and so do 15 of the 41 new ES|QL rules in open pull requests. Of these, 16 of the 22 and 13 of the 15 derive or parse the join key first; one of the 22 handles a missing event. [Catalog evidence](05-prototype-capabilities-and-evidence.md#scope-and-retention).

| Capability | Example |
|---|---|
| Per-stage sources and computed keys | Azure Run Command reads cloud activity and endpoint processes separately, normalizing resource name and hostname before matching. |
| Cross-stage comparisons and per-link gaps | RMM compares the downloader's user and MSI path against the installer, while sharing only `host.id` across all three stages because the final file write runs as SYSTEM. |
| Explicit primary event, member fields, and provenance | RMM sets `PRIMARY download`, projects installer time and filename via `MEMBER()`, and returns `sequence_provenance` for each source document. |

Additional contract needs: one output row per match (even when matches share a primary), all declared key components required, explicit opt-in (`MV_EXPAND`) for multi-key events, and a clear contract for how request filters and caller privileges apply across per-stage sources.

Representative RMM sketch in the prototype syntax ([full runnable fixture and competing-download decoy](examples/rmm/README.md)):

```esql
SEQUENCE BY host.id WITHIN 15m PRIMARY download
(
  FROM file_events
  | WHERE event.action == "creation" AND file.extension == "msi"
  | EVAL msi_path = REPLACE(TO_LOWER(file.path), ":zone.identifier", "")
) AS download,
(
  FROM process_events
  | WHERE process.name.caseless == "msiexec.exe" AND MV_CONTAINS(event.type, "start")
  | EVAL msi_arg = process.args
  | MV_EXPAND msi_arg
  | EVAL msi_arg = REPLACE(TO_LOWER(msi_arg), ":zone.identifier", "")
  | WHERE user.id == MEMBER(download, user.id) AND
      msi_arg == MEMBER(download, msi_path)
) AS msi_run WITHIN 10m,
(
  FROM file_events
  | WHERE event.action == "creation" AND process.name.caseless == "msiexec.exe" AND
      TO_LOWER(file.name) LIKE "screenconnect*.exe"
) AS rmm_drop WITHIN 5m
| EVAL installer_time = MEMBER(msi_run, @timestamp),
    rmm_file_name = MEMBER(rmm_drop, file.name)
```

## Why comparisons must run during selection

Post-sequence filtering cannot replace in-stage comparisons. On a captured 1,037-event Remote File Execution via MSIEXEC window (one installer, two connections, one child process), adding a diagnostic check requiring the connection to precede the child by at least 30 seconds (`WHERE DATE_DIFF("second", MEMBER(remote_connection, @timestamp), @timestamp) >= 30`) gave three distinct results ([replay receipt index](05-prototype-capabilities-and-evidence.md#rule-behavior)):

| Where the condition runs | Result on the same 1,037 events |
|---|---|
| No added condition | 1 row — chose the connection 3.820 s before the child. |
| Inside the child stage | 1 row — newer connection failed, so matcher selected the one 43.726 s before. |
| After `SEQUENCE` | 0 rows — downstream filter discarded the already-selected chain. |

## Which EQL rules can migrate

Of 225 catalogued EQL sequence rules, **199** avoid `with runs`, missing events, and `until`—all 199 have 2–4 stages, and 187 already declare `maxspan` (the other 12 need an explicit `WITHIN` separate from the rule's lookback). [Scope evidence](05-prototype-capabilities-and-evidence.md#scope-and-retention). Prebuilt sequence rules often run across clusters; the prototype targeted local sources only, so cross-cluster rules stay on EQL for now.

- **21 of 22** prebuilt translations matched ordered members in positive windows (17 untouched captures, 4 disclosed single-document edits); M365 OAuth matched the same endpoints with a newer middle token. [Translation case](04-eql-translation-notes.md#multivalued-keys-and-middle-event-selection-m365-oauth).
- **88 of 91** secured request pairs matched across 49 rules and 78 windows. The three differences were a newer middle connection (MSIEXEC), one equal-timestamp tie case (Simple HTTP Web Server), and one unexplained replay discrepancy (Launch Service Creation, where live and replay EQL also disagreed). [Corpus details](05-prototype-capabilities-and-evidence.md#rule-behavior).
- Like EQL by default, the prototype breaks timestamp ties by snapshot `_shard_doc`, which can vary with shard layout. EQL offers an optional `tiebreaker_field`, though no prebuilt rule sets one today. [Time and ties](02-semantics-reference.md#processing-order-recency-order-and-ties).

## Prototype cost measurements

Derived keys are common in surveyed rules: a computed key on a later stage disables the prototype's index prefilter for that key tuple, while a computed first-stage key leaves it available when later-stage keys qualify. [Key-filter conditions](06-prototype-engine-lessons.md#when-later-reads-can-filter-by-key).

On 45 warm two-stage secured comparisons (1 node, 1 primary/index, ID-only output), `SEQUENCE` was median **+3.0 ms** slower than EQL (-11.4 ms to +33.0 ms). [Benchmark method and results](05-prototype-capabilities-and-evidence.md#performance-and-scale).

| Workload | Observed result |
|---|---|
| 50 concurrent requests (incl. one 100k-event busy host) | Busy host: 5.473 s (1 node); 4.936 s / 4.709 s / 8.097 s (3 nodes on 1 VM across 1 / 10 / 50 primaries). Slowest regular calls: 0.487 s (1 node) and 1.025 s (3 nodes, 10 primaries). |
| Sustained load (200 clients) | 15,516 vs 20,683 correct answers/min (EQL); zero errors or breaker trips. |
| 310 primaries, spread distractors | Larger continuation pages cut `SEQUENCE` to 10.746 s vs 3.983 s (EQL); similar shard queries, ~17× transport bytes, 2.5× data-node CPU. |
| 100 MiB memory budget (ID-only) | 100k waiting keys succeeded (all 50 chains); 1M waiting keys failed with HTTP 429 (EQL completed). |
| 1M middle events on one busy host | 1 unprofiled `SEQUENCE` call returned all 50 chains in 53.7 s with 999,992 dropped candidates; EQL median 44 ms (chose an earlier middle event). [Evidence row](05-prototype-capabilities-and-evidence.md#performance-and-scale) · [Why the reads diverged](06-prototype-engine-lessons.md#when-later-reads-can-filter-by-key). |

Benchmarks come from earlier builds and recorded layouts; `279587c9c6e8` passed 3,465 branch tests and the recorded rule regressions (see [05. Evidence and open findings](05-prototype-capabilities-and-evidence.md#still-open) for open items).

## Design preferences to align on

1. **Selection (TRaDE preference).** Search backward from the final event for the latest valid chain, with an explicit ordering and tie contract.
2. **Consumption (TRaDE preference).** Consume valid single-member substitutes (collapses retries, though it can also suppress separate qualifying executions); consuming only emitted members is the alternative. [Prototype consumption rules](02-semantics-reference.md#consumption).
3. **Authoring surface (ES|QL design).** Rules need per-stage sources and preparation, pre-selection references to earlier members, explicit `PRIMARY`, and provenance. Syntax is open—including a shorthand to project multiple fields from one member, and a way to distinguish "stage matched nothing" from "candidates failed to pair" on zero-row runs.
4. **Completeness (TRaDE preference).** Fail explicitly on shard failures, timeouts, and memory exhaustion, but warn rather than fail when a single key's waiting-candidate list overflows so one busy key does not fail the query (the query-wide memory budget still enforces an overall ceiling across all waiting keys). Local membership subqueries currently follow the request's partial-results policy. [Prototype behavior](02-semantics-reference.md#6-warnings-failures-and-completeness).
