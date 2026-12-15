# Source-version dependency validation

Experimental client-side reference for [#170400](https://github.com/elastic/elasticsearch/issues/170400). This does not register a new Elasticsearch REST API, retriever, or server module. Native integration requires design discussion and server tests.

## Usage

Python 3.10+; no third-party dependencies. Use an authorized test cluster and provide credentials through an environment variable. Run from this directory:

```python
import os
from functools import partial
from dependency_validation import request, validate_dependencies

call = partial(request, os.environ["ES_URL"], headers={
    "Authorization": "ApiKey " + os.environ["ES_API_KEY"]
})
# Populate example inputs from your test cluster before executing:
# validate_dependencies(call, [{'reference_id': 'a', 'index': 'docs', 'index_uuid': 'actual-index-uuid', 'id': '1', 'seq_no': 4, 'primary_term': 2}])
```

Supply actual index UUID and source version metadata, obtained from authorized settings and document retrieval APIs. The caller requires read and view_index_metadata. Lookups are deduplicated by index, document ID and routing, then split into bounded multi-get chunks. Transient HTTP or timeout failures yield unknown results, missing version metadata is unsupported, and an observed index recreation invalidates all matching observations in the group. Authorization failures propagate. Results reflect observations, not an atomic snapshot or a guarantee of continuing freshness. Refresh and memory filtering remain application-managed.

## Tests

```sh
python3 -m unittest -v test_dependency_validation.py
```

The tests use fake REST adapters. They do not replace integration, security or performance testing against a live Elasticsearch cluster. The reference has not been verified against a live cluster.
