# ES|QL SEQUENCE prototype & requirements

**A requirements proposal and prototype study from TRaDE (Threat Research and Detection Engineering) for ordered event sequences in ES|QL.**

**Status:** Exploratory, unsupported prototype (`esql_sequence_prototype_phase2`, code as of `279587c9c6e8`) providing concrete examples and measurements. This branch is not a merge-ready pull request; the ES|QL team is welcome to reuse, rework, or replace any part of it. Reviewing the code? Start with [00. Status and known limits](00-status-and-known-limits.md).

| Document | Summary |
|---|---|
| [00. Status and known limits](00-status-and-known-limits.md) | What is intended, known, or tracked in this branch, in one list. |
| [01. Security requirements proposal](01-security-requirements-proposal.md) | Detection requirements, key measurements, and four design preferences to align on. |
| [02. Semantics reference](02-semantics-reference.md) | Prototype matching contract: selection, consumption, retention limits, and completeness. |
| [03. Worked rule patterns](03-worked-rule-patterns.md) | Worked detection rules (Certificate issuance, RMM, Azure Run Command) and authoring patterns. |
| [04. EQL-to-ES\|QL translation notes](04-eql-translation-notes.md) | Patterns and behavioral differences seen when translating EQL sequence rules. |
| [05. Evidence and open findings](05-prototype-capabilities-and-evidence.md) | Test results, benchmarks, fixed vs. open findings, and receipts note. |
| [06. Engineering lessons](06-prototype-engine-lessons.md) | Execution cost breakdown and six engineering lessons from the prototype. |
| [Ordinary ES\|QL filter gaps](esql-filter-translation-gaps.md) | Standalone notes on non-sequence ES\|QL filter gaps seen while translating EQL rules. |

**Running locally:** From the repository root on a test VM, run `./gradlew run` to start Elasticsearch with `SEQUENCE` enabled (see [Testing Elasticsearch](../../../../../TESTING.asciidoc) for build options, and [05. Evidence and open findings](05-prototype-capabilities-and-evidence.md#running-branch-tests) for focused Gradle test commands).

**Runnable example:** [examples/rmm/](examples/rmm/README.md) contains the full three-stage RMM query, sanitized fixture, competing-download decoy, and replay script.

Full run receipts and the per-clause test inventory are retained by TRaDE. [Receipts](05-prototype-capabilities-and-evidence.md#receipts).
