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

Runs at most two sequential search requests. Fallback replaces primary results when there are too few hits. Shared timeout is best effort; external inference calls, provider retries, hard cancellation, and cluster resource budgets are not controlled. Recoverable inference-error fallback is not implemented.

## Tests

```sh
python3 -m unittest -v test_adaptive_retrieval.py
```

The tests use fake REST adapters. They do not replace integration, security or performance testing against a live Elasticsearch cluster. The reference has not been verified against a live cluster.
