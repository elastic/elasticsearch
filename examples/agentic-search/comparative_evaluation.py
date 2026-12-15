"""Client-side prototype for elastic/elasticsearch#170397.

Uses existing rank_eval and document optimistic concurrency APIs.
No new server endpoint; does not guarantee a shared index snapshot.
"""
import copy
import json
import math
import urllib.parse
import urllib.request


def request(base_url, method, path, body=None, *, headers=None, timeout=30):
    data = None if body is None else json.dumps(body, allow_nan=False).encode()
    req = urllib.request.Request(
        base_url.rstrip("/") + path, data=data, method=method,
        headers={"Content-Type": "application/json", **(headers or {})},
    )
    with urllib.request.urlopen(req, timeout=timeout) as response:
        return json.load(response)


def _segment(value):
    if not isinstance(value, str) or not value or value in (".", ".."):
        raise ValueError("invalid path segment")
    return urllib.parse.quote(value, safe="")


def _inputs(payload):
    result = {}
    for item in payload["requests"]:
        key = item["id"]
        if key in result:
            raise ValueError("duplicate evaluation query ID")
        result[key] = sorted(
            (r["_index"], r["_id"], r["rating"]) for r in item["ratings"]
        )
    if not result:
        raise ValueError("evaluation dataset is empty")
    return result


def _number(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("score must be numeric")
    if not math.isfinite(value):
        raise ValueError("score must be finite")
    return value


def compare(call, index, baseline, candidate, *, min_improvement=0.0,
            max_query_regression=0.0, min_queries=1, max_queries=200):
    """Compare paired rank_eval requests with the same IDs, ratings and metric.

    call(method, path, body) is an authenticated Elasticsearch REST adapter.
    A failed/missing query prevents acceptance. This is a client-side gate.
    """
    baseline, candidate = copy.deepcopy(baseline), copy.deepcopy(candidate)
    ids = _inputs(baseline)
    if ids != _inputs(candidate) or baseline["metric"] != candidate["metric"]:
        raise ValueError("baseline and candidate need identical judgments and metric")
    if not 1 <= min_queries <= len(ids) <= max_queries <= 1000:
        raise ValueError("invalid evaluation query count or limit")
    if _number(max_query_regression) < 0:
        raise ValueError("negative regression tolerance")
    _number(min_improvement)
    path = "/" + _segment(index) + "/_rank_eval"
    a = call("POST", path, baseline)
    b = call("POST", path, candidate)
    failures = set(a.get("failures", {})) | set(b.get("failures", {}))
    details_a, details_b = a.get("details", {}), b.get("details", {})
    missing = set(ids) - (set(details_a) & set(details_b))
    failures |= missing
    if set(details_a) - set(ids) or set(details_b) - set(ids):
        raise ValueError("unexpected evaluation query ID")
    delta = {}
    for key in sorted(set(ids) - failures):
        delta[key] = _number(details_b[key]["metric_score"]) - _number(
            details_a[key]["metric_score"]
        )
    score_a, score_b = _number(a["metric_score"]), _number(b["metric_score"])
    improvement = score_b - score_a
    accepted = (
        not failures and len(delta) >= min_queries
        and improvement >= min_improvement
        and all(value >= -max_query_regression for value in delta.values())
    )
    return {
        "baseline_score": score_a, "candidate_score": score_b,
        "score_delta": improvement, "per_query_delta": delta,
        "failed_queries": sorted(failures), "accepted": accepted,
    }


def evaluate_and_promote(call, evaluation_index, policy_index, policy_id,
                         candidate, *, approve=False, **constraints):
    """Evaluate against the stored active rank_eval configuration.

    The policy document's active field holds the complete rank_eval payload.
    Promotion is explicit, preserves previous configuration, and uses the
    original document's seq_no and primary_term. A 409 is not retried.
    """
    path = "/" + _segment(policy_index) + "/_doc/" + _segment(policy_id)
    current = call("GET", path, None)
    source = current["_source"]
    baseline = copy.deepcopy(source["active"])
    candidate = copy.deepcopy(candidate)
    result = compare(call, evaluation_index, baseline, candidate, **constraints)
    result["promoted"] = False
    if approve and result["accepted"]:
        query = urllib.parse.urlencode({
            "if_seq_no": current["_seq_no"],
            "if_primary_term": current["_primary_term"],
        })
        replacement = dict(source, active=candidate, previous=baseline,
                           last_evaluation=copy.deepcopy(result))
        replacement["last_evaluation"]["promoted"] = True
        call("PUT", path + "?" + query, replacement)
        result["promoted"] = True
    return result
