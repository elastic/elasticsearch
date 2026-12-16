# Comparative retrieval evaluation

Experimental client-side reference for [#170397](https://github.com/elastic/elasticsearch/issues/170397). This does not register a new Elasticsearch REST API, retriever, or server module. Native integration requires design discussion and server tests.

## Usage

Python 3.10+; no third-party dependencies. Use an authorized test cluster and provide credentials through an environment variable. Run from this directory:

```python
import os
from functools import partial
from comparative_evaluation import request, compare, evaluate_and_promote

call = partial(request, os.environ["ES_URL"], headers={
    "Authorization": "ApiKey " + os.environ["ES_API_KEY"]
})
# Populate example inputs from your test cluster before executing:
# compare(call, 'products', baseline, candidate, min_improvement=0.02)
```

Supply two valid _rank_eval request dictionaries with identical query IDs, ratings and metric. For guarded promotion, create a policy document with an active field holding the baseline request payload; pass approve=True only after authorization. The policy index is application-owned. Create a dedicated index before storing policies; disable indexing of the opaque policy and report objects, for example with mappings `{ "properties": { "active": {"type":"object","enabled":false}, "previous": {"type":"object","enabled":false}, "last_evaluation": {"type":"object","enabled":false} } }`. Do not reuse an index with incompatible dynamic mappings. Previous policy is retained and an explicit rollback utility requires the expected active fingerprint, approval and the observed sequence number/primary term. Evaluation reports stable policy/dataset fingerprints, per-query results, relative score changes and client-observed timings. An optional latency gate measures baseline/candidate and candidate/baseline, averaging the two observations per policy. Missing or failed queries fail closed. The default REST adapter cannot prove the completeness of searches underlying `_rank_eval`; recommendations are therefore rejected by default. A caller may provide `verify_complete(payload, response)` returning exactly `True` only if trusted instrumentation proves that every search in that same evaluation completed without timeouts or failed shards. A separate preflight request is not sufficient proof. Without such instrumentation, use the report for diagnosis only; no promotion is allowed. Independent evaluations do not share a PIT. Timings include HTTP overhead and are not a statistically reliable benchmark.

## Tests

```sh
python3 -m unittest -v test_comparative_evaluation.py
```

The tests use fake REST adapters. They do not replace integration, security or performance testing against a live Elasticsearch cluster. The reference has not been verified against a live cluster.
