# Budget-aware conditional retrieval

Experimental client-side reference for [#170399](https://github.com/elastic/elasticsearch/issues/170399). This does not register a new Elasticsearch REST API, retriever, or server module. Native integration requires design discussion and server tests.

## Usage

Python 3.10+; no third-party dependencies. Use an authorized test cluster and provide credentials through an environment variable. Run from this directory:

```python
import os
from functools import partial
from adaptive_retrieval import request, adaptive_search

call = partial(request, os.environ["ES_URL"], headers={
    "Authorization": "ApiKey " + os.environ["ES_API_KEY"]
}, timeout=10)
# Populate example inputs from your test cluster before executing:
# adaptive_search(call, 'docs', {'query': {'match_all': {}}}, {'query': {'match': {'content': 'Kafka'}}}, min_results=5)
```

Runs at most two sequential search requests with a configurable stage cap and caller-declared logical inference costs. Fallback replaces primary results when there are too few hits, or when the caller explicitly classifies an eligible timeout/502/503/504 as recoverable. Authentication, authorization and invalid queries are never fallback conditions. A cooperative cancellation callback stops new stages and discards late responses; it cannot abort an in-flight HTTP request. Shared timeout and declared inference costs are best effort and do not constrain provider retries, actual inference usage, hard cancellation or cluster resources. Diagnostics include stage outcomes and logical budget use.

## Tests

```sh
python3 -m unittest -v test_adaptive_retrieval.py
```

The tests use fake REST adapters. They do not replace integration, security or performance testing against a live Elasticsearch cluster. The reference has not been verified against a live cluster.
