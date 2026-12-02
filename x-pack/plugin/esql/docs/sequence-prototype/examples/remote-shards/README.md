# Remote shard reproduction

The original run silently lost a qualifying event on two `IS NULL` probes and returned HTTP 500 on `ST_INTERSECTS` when the query was coordinated away from the shard. [Exact fixture, queries, and recorded responses](shard-results.json).

## Replay on two nodes

1. Start a disposable two-node cluster in a VM using commit `279587c9c6e8` to verify the fix (or `e603a1185a50` to reproduce the original failures preserved in `shard-results.json`). Name the nodes `seqeng-a` and `seqeng-b`. The recorded cluster used loopback HTTP, security disabled, and one primary with zero replicas per index. The receipt records the ES|QL JAR digest and the base distribution stamp for both nodes.
2. Apply the `setup` entries in order on `seqeng-a` using their `method`, `path`, and `body`. The five indices contain ten synthetic documents. Use a cluster where the `seqeng-*` namespace is free. Confirm the last setup call shows every primary `STARTED` on `seqeng-a`.
3. Send each `queries[].query` in a JSON `query` field to `POST /_query`. Use `seqeng-a` for `local` and `seqeng-b` for `remote`. Compare HTTP status, event IDs, warnings, `is_partial`, and error reasons against the fixed expectations below for `279587c9c6e8`, or against `shard-results.json` for `e603a1185a50`.

## Responses on the original build

Replaying all 32 queries on commit `279587c9c6e8` brought ordinary ES|QL and `SEQUENCE` into agreement from both coordinators: both `IS NULL` probes returned the two expected IDs, both `IS NOT NULL` probes returned none, and the spatial filter returned only `geo-in`. The table below preserves the original `e603a1185a50` failures.

| Probe | Ordinary ES\|QL on A or B and `SEQUENCE` on A | `SEQUENCE` on B |
|---|---|---|
| Flattened `obj.sub IS NULL` | `flattened-absent`, `flattened-present` | `flattened-absent` |
| Nested `obj.sub IS NULL` | `nested-absent`, `nested-present` | `nested-absent` |
| `ST_INTERSECTS` on `geo_point` | `geo-in` | HTTP 500, `Unimplemented: toXContent()` |

The two shortened results reported `is_partial: false` and only the default-limit warning. Every control using just the tag kept both event IDs. Both `IS NOT NULL` probes returned zero IDs on all paths.

The receipt preserves all 32 query responses.
