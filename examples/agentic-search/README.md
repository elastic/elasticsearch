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

Supply two valid _rank_eval request dictionaries with identical query IDs, ratings and metric. For guarded promotion, create a policy document with an active field holding the baseline request payload; pass approve=True only after authorization. The policy index is application-owned. Previous policy is retained and an explicit rollback utility requires the expected active fingerprint, approval and the observed sequence number/primary term. Evaluation reports stable policy/dataset fingerprints, per-query results, relative score changes and client-observed timings. An optional latency gate rejects slow candidates; all missing or failed queries still fail closed. Independent evaluations do not share a PIT. Timings include HTTP overhead and are not a statistically reliable benchmark.

## Tests

```sh
python3 -m unittest -v test_comparative_evaluation.py
```

The tests use fake REST adapters. They do not replace integration, security or performance testing against a live Elasticsearch cluster. The reference has not been verified against a live cluster.
