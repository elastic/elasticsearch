"""Client-side prototype for elastic/elasticsearch#170399.

Two-stage replacement fallback using the existing _search API. The deadline
is best-effort across HTTP calls, not a hard server/inference resource limit.
"""
import copy
import io
import json
import time
import urllib.error
import urllib.parse
import urllib.request


def request(base_url, method, path, body, *, timeout, headers=None):
    req = urllib.request.Request(
        base_url.rstrip("/") + path,
        data=json.dumps(body, allow_nan=False).encode(), method=method,
        headers={"Content-Type": "application/json", **(headers or {})},
    )
    with urllib.request.urlopen(req, timeout=timeout) as response:
        return json.load(response)


def _timeout_failure(exc):
    if isinstance(exc, TimeoutError):
        return True
    if isinstance(exc, urllib.error.HTTPError):
        # Distinguish a search timeout from an unrelated HTTP 429.
        if exc.code != 429 or exc.fp is None:
            return False
        payload = exc.fp.read()
        exc.fp.close()
        exc.fp = exc.file = io.BytesIO(payload)
        try:
            error = json.loads(payload).get("error", {})
            return isinstance(error, dict) and error.get("type") == "search_timeout_exception"
        except (ValueError, AttributeError):
            return False
    return isinstance(exc, urllib.error.URLError) and isinstance(exc.reason, TimeoutError)


def adaptive_search(call, index, primary, fallback, *, timeout_ms=500,
                    min_results=5, max_results=100, on_budget="return_available",
                    clock=time.monotonic, max_stages=2, max_inference_calls=2,
                    inference_costs=(0, 0), cancelled=lambda: False,
                    recoverable=None):
    """call(method, path, body, timeout=seconds) performs authenticated search.

    A fallback replaces primary results; no cross-retriever score merging.
    HTTP/security/validation errors propagate, not silently trigger fallback.
    """
    if not isinstance(index, str) or not index or index in (".", ".."):
        raise ValueError("invalid index")
    if any(type(x) is not int for x in (timeout_ms, min_results, max_results, max_stages, max_inference_calls)):
        raise ValueError("budgets must be integers")
    if not 1 <= max_stages <= 2 or not 0 <= max_inference_calls <= 100:
        raise ValueError("invalid stage or inference budget")
    if len(inference_costs) != 2 or any(type(x) is not int or x < 0 for x in inference_costs):
        raise ValueError("inference costs must contain two nonnegative integers")
    if not 1 <= timeout_ms <= 60000 or not 0 <= min_results <= max_results <= 1000:
        raise ValueError("invalid budget or result limits")
    if on_budget not in ("return_available", "fail"):
        raise ValueError("unsupported budget exhaustion policy")
    for stage in (primary, fallback):
        if not isinstance(stage, dict):
            raise ValueError("search stage must be an object")
        if "timeout" in stage:
            raise ValueError("use shared timeout_ms instead of stage timeout")
        if any(key in stage for key in ("pit", "scroll", "search_after", "aggs",
                                        "aggregations", "suggest", "collapse")):
            raise ValueError("unsupported stage option")
        size = stage.get("size", 10)
        if type(size) is not int or not 0 <= size <= max_results:
            raise ValueError("stage size exceeds result budget")
        if stage.get("from", 0) != 0:
            raise ValueError("offset pagination is unsupported")
    deadline = clock() + timeout_ms / 1000
    path = "/" + urllib.parse.quote(index, safe="") + "/_search?allow_partial_search_results=false"
    diagnostics = []
    used_stages = 0
    used_inference = 0

    def check_cancel():
        if cancelled():
            raise InterruptedError("retrieval cancelled")

    def remaining():
        return deadline - clock()

    def execute(name, stage):
        nonlocal used_stages, used_inference
        check_cancel()
        cost = inference_costs[0 if name == "primary" else 1]
        budget = remaining()
        if budget <= 0 or used_stages >= max_stages or used_inference + cost > max_inference_calls:
            return None
        used_stages += 1
        used_inference += cost
        body = copy.deepcopy(stage)
        # Cap search timeout at remaining budget. Do not accept a conflicting
        # stage timeout; callers express the shared budget in timeout_ms.
        if "timeout" in body:
            raise ValueError("use shared timeout_ms instead of stage timeout")
        body["timeout"] = str(max(1, int(budget * 1000))) + "ms"
        started = clock()
        try:
            response = call("POST", path, body, timeout=budget)
        except (TimeoutError, urllib.error.URLError) as exc:
            check_cancel()
            timed_out = _timeout_failure(exc)
            if name == "fallback" and timed_out and remaining() <= 0:
                diagnostics.append({"stage": name, "status": "timeout",
                                    "duration_ms": max(0, int((clock()-started)*1000))})
                return None
            # Explicit caller classification is required for a primary retry.
            allowed = timed_out or (
                isinstance(exc, urllib.error.HTTPError) and exc.code in (502, 503, 504)
            )
            if name != "primary" or not allowed or recoverable is None or not recoverable(exc):
                raise
            diagnostics.append({"stage": name, "status": "recoverable_failure",
                                "duration_ms": max(0, int((clock()-started)*1000))})
            return {}
        check_cancel()
        hits = response["hits"]["hits"]
        if not isinstance(hits, list) or len(hits) > body.get("size", 10):
            raise RuntimeError("search result exceeds stage budget")
        partial = bool(response.get("timed_out")) or bool(
            response.get("_shards", {}).get("failed", 0)
        )
        diagnostics.append({
            "stage": name, "status": "executed", "results": len(hits),
            "partial": partial, "duration_ms": max(0, int((clock()-started)*1000)),
        })
        if partial:
            raise RuntimeError("incomplete search stage: " + name)
        return response

    def exhausted(available):
        if on_budget == "fail" or available is None:
            raise TimeoutError("retrieval budget exhausted")
        diagnostics.append({"stage": "fallback", "status": "skipped",
                            "reason": "budget_exhausted"})
        return {"search": available, "status": "budget_exhausted",
                "stages": diagnostics, "budget_used": {"stages": used_stages, "logical_inference_calls": used_inference}}

    first = execute("primary", primary)
    if first is None:
        return exhausted(None)
    if remaining() <= 0 and on_budget == "fail":
        raise TimeoutError("retrieval deadline exceeded")
    if first and len(first["hits"]["hits"]) >= min_results:
        diagnostics.append({"stage": "fallback", "status": "skipped",
                            "reason": "minimum_results_satisfied"})
        return {"search": first, "status": "completed" if remaining() > 0 else
                "budget_exhausted", "stages": diagnostics, "budget_used": {"stages": used_stages, "logical_inference_calls": used_inference}}
    if remaining() <= 0:
        return exhausted(first or None)
    second = execute("fallback", fallback)
    if second is None:
        return exhausted(first or None)
    if remaining() <= 0 and on_budget == "fail":
        raise TimeoutError("retrieval deadline exceeded")
    return {"search": second, "status": "completed" if remaining() > 0 else
            "budget_exhausted", "stages": diagnostics, "budget_used": {"stages": used_stages, "logical_inference_calls": used_inference}}
