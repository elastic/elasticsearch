# Filter translation gaps in ordinary ES|QL

While translating EQL rules to ES|QL, we hit several ordinary (non-sequence) ES|QL filter behaviors where a natural translation drops matching events. These are independent of `SEQUENCE` and documented here as standalone notes.

## 1. Matching any value in a multivalued field without exploding rows

- **Exact values.** Scalar comparisons (`==`, `IN`) on array-capable keyword fields evaluated to `null` (with a multivalued-field warning) and dropped expected matches in our Java, macOS, and Zimbra replays where EQL kept them. Switching to `MV_CONTAINS(field, "value")` / `MV_INTERSECTS(field, [...])` restored EQL parity (in Zimbra, moving stage 2 from 1 row to 89). [Multivalued fields](https://www.elastic.co/docs/reference/query-languages/esql/esql-multivalued-fields).
- **Case-insensitive prefix lists.** Rules like Windows Logon check whether any argument starts with any of six paths. `MV_LIKE` accepts one constant pattern, so authors either chain `OR` calls on lowercased values or combine patterns in `MV_RLIKE` to keep one row per event (`MV_EXPAND` duplicates rows when multiple arguments match). [MV_LIKE](https://www.elastic.co/docs/reference/query-languages/esql/functions-operators/mv-functions/mv_like) and [MV_RLIKE](https://www.elastic.co/docs/reference/query-languages/esql/functions-operators/mv-functions/mv_rlike).
- **What detection authoring needs:** A supported, GA spelling for any-value exact and case-insensitive pattern-list matching that preserves one row per event (the four `MV_*` functions above carried preview annotations at `e603a1185a50`), plus alignment on whether scalar-on-array pitfalls should be addressed through authoring guidance or query validation.

## 2. Missing fields under negation

In Auditd SUID (excluding root activity), scalar `user.effective.id != "0"` evaluated to `null` and dropped a qualifying event with no `user.effective.id`, whereas EQL kept it. `NOT MV_CONTAINS(user.effective.id, "0")` restored all four expected events when the field was mapped. Unmapped fields remain separate because EQL's per-field optional syntax and ES|QL's request-wide `unmapped_fields: nullify` have different scopes (see [elastic/elasticsearch#153650](https://github.com/elastic/elasticsearch/issues/153650)).

## 3. Ordinary ES|QL defects reproduced on official 9.5.7 (to be filed separately)

- **Caseless pushdown Unicode mismatch.** On Elasticsearch 9.5.7, indexed `TO_LOWER(x) LIKE "i?"` missed `\u0130` (dotted capital `I`) that row evaluation kept; under `NOT`, the discrepancy added a row (`ReplaceStringCasingWithInsensitiveRegexMatch`).
- **Indexed filter vs. row evaluation divergence.** On Elasticsearch 9.5.7, pushed filters dropped rows that row evaluation kept for normalized keyword inequality and exact double equality on signed zero. (On `e603a1185a50`, raising `ignore_above` showed the same gap under `STORED`, while default extraction agreed in both forms.)
- **Post-fetch `TO_LOWER(keyword) IN (...)`.** On Elasticsearch 9.5.7, `TO_LOWER(keyword) IN (...)` evaluated after fetch, whereas eligible `LIKE (...)` filters reached index search.
- **Long wildcard-list compiler limit.** A 17-alternative scheduled-task exclusion failed to determinize on both Serverless ES|QL and Elasticsearch 9.5.7; splitting exact names, prefixes, and smaller wildcard groups preserved the two expected events.
