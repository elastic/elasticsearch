"""Client-side prototype for elastic/elasticsearch#170400.

Uses metadata-only multi-get and index UUID checks. Requires read and
view_index_metadata privileges on source indices. Not an atomic snapshot.
"""
import json
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict


def request(base_url, method, path, body=None, *, headers=None, timeout=30):
    req = urllib.request.Request(
        base_url.rstrip("/") + path, method=method,
        data=None if body is None else json.dumps(body, allow_nan=False).encode(),
        headers={"Content-Type": "application/json", **(headers or {})},
    )
    with urllib.request.urlopen(req, timeout=timeout) as response:
        return json.load(response)


def _uuid(call, index):
    path = "/" + urllib.parse.quote(index, safe="") + "/_settings/index.uuid?flat_settings=true"
    try:
        result = call("GET", path, None)
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return None
        raise
    # Aliases/wildcards are not permitted; require the exact concrete name.
    if set(result) != {index}:
        raise ValueError("expected an exact concrete source index")
    return result[index]["settings"]["index.uuid"]


def _transient(error):
    return isinstance(error, TimeoutError) or (
        isinstance(error, urllib.error.URLError) and isinstance(error.reason, TimeoutError)
    ) or (
        isinstance(error, urllib.error.HTTPError) and error.code in (408, 429, 502, 503, 504)
    )


def validate_dependencies(call, dependencies, *, max_batch=500, max_chunk=100):
    """Validate a bounded collection, preserving order and duplicate references.

    Returns observed status only; a source may change after validation.
    Security failures propagate. Unknown/partial results are not valid.
    """
    if type(max_batch) is not int or type(max_chunk) is not int or not 1 <= max_chunk <= 1000:
        raise ValueError("invalid dependency chunk size")
    if not isinstance(dependencies, (list, tuple)) or not 1 <= max_batch <= 1000 or not 1 <= len(dependencies) <= max_batch:
        raise ValueError("invalid dependency batch size")
    grouped = defaultdict(list)
    seen_refs = set()
    for position, ref in enumerate(dependencies):
        if not isinstance(ref, dict):
            raise ValueError("dependency must be an object")
        for field in ("reference_id", "index", "index_uuid", "id"):
            if not isinstance(ref.get(field), str) or not ref[field] or len(ref[field]) > 1024:
                raise ValueError("missing or invalid " + field)
        if ref["reference_id"] in seen_refs:
            raise ValueError("duplicate reference_id")
        seen_refs.add(ref["reference_id"])
        if any(c in ref["index"] for c in "*?,/:<>\\") or ref["index"] in (".", "..", "_all"):
            raise ValueError("a concrete index name is required")
        for field, minimum in (("seq_no", 0), ("primary_term", 1)):
            if type(ref.get(field)) is not int or ref[field] < minimum:
                raise ValueError("invalid " + field)
        if ref.get("routing") is not None and (not isinstance(ref["routing"], str) or len(ref["routing"]) > 1024):
            raise ValueError("routing must be a string")
        grouped[ref["index"]].append((position, ref))

    statuses = [None] * len(dependencies)
    for index, group in grouped.items():
        try:
            before = _uuid(call, index)
        except (TimeoutError, urllib.error.URLError) as error:
            if not _transient(error):
                raise
            for position, _ in group:
                statuses[position] = "unknown"
            continue
        if before is None:
            for position, _ in group:
                statuses[position] = "source_missing"
            continue
        candidates = {}
        for position, ref in group:
            if ref["index_uuid"] != before:
                statuses[position] = "index_identity_mismatch"
            else:
                key = (ref["id"], ref.get("routing"))
                candidates.setdefault(key, []).append((position, ref))
        if not candidates:
            continue
        docs = []
        for doc_id, routing in candidates:
            doc = {"_index": index, "_id": doc_id, "_source": False}
            if routing is not None:
                doc["routing"] = routing
            docs.append(doc)
        pairs = list(candidates.items())
        for offset in range(0, len(docs), max_chunk):
            batch_docs = docs[offset:offset + max_chunk]
            batch_pairs = pairs[offset:offset + max_chunk]
            try:
                response = call("POST", "/_mget?realtime=true", {"docs": batch_docs})
            except (TimeoutError, urllib.error.URLError) as error:
                if not _transient(error):
                    raise
                for _, refs in batch_pairs:
                    for position, _ in refs:
                        statuses[position] = "unknown"
                continue
            results = response["docs"]
            if len(results) != len(batch_docs):
                raise RuntimeError("multi-get response length mismatch")
            try:
                after = _uuid(call, index)
            except (TimeoutError, urllib.error.URLError) as error:
                if not _transient(error):
                    raise
                after = None
            for ((doc_id, _), refs), observed in zip(batch_pairs, results):
                if observed.get("_id") != doc_id or observed.get("_index") != index:
                    raise RuntimeError("multi-get response identity mismatch")
                if "error" in observed:
                    error = observed["error"]
                    if not isinstance(error, dict):
                        raise RuntimeError("invalid multi-get failure")
                    if error.get("type") == "security_exception" or observed.get("status") in (401, 403):
                        raise PermissionError("source validation not authorized")
                    status = "unknown"
                elif before != after:
                    status = "unknown"
                elif observed.get("found") is False:
                    status = "source_missing"
                elif observed.get("found") is not True:
                    status = "unknown"
                elif "_seq_no" not in observed or "_primary_term" not in observed:
                    status = "unsupported"
                elif type(observed["_seq_no"]) is not int or type(observed["_primary_term"]) is not int or observed["_seq_no"] < 0 or observed["_primary_term"] < 1:
                    status = "unknown"
                else:
                    status = None
                for position, ref in refs:
                    statuses[position] = status or (
                        "valid" if (observed["_seq_no"], observed["_primary_term"]) ==
                        (ref["seq_no"], ref["primary_term"]) else "version_mismatch"
                    )
            if before != after:
                # An index identity change invalidates every observation in this group.
                for position, ref in group:
                    if ref["index_uuid"] == before:
                        statuses[position] = "unknown"
                break
    items = [{"reference_id": ref["reference_id"], "status": status}
             for ref, status in zip(dependencies, statuses)]
    summary = {"total": len(items)}
    for item in items:
        status = item["status"]
        summary[status] = summary.get(status, 0) + 1
    return {"dependencies": items, "summary": summary}
