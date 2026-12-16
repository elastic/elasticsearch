"""Client-side prototype for elastic/elasticsearch#170397.

Uses existing rank_eval and document optimistic concurrency APIs.
No new server endpoint; does not guarantee a shared index snapshot.
"""
import copy
import json
import math
import hashlib
import time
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
            max_query_regression=0.0, min_queries=1, max_queries=200,
            max_latency_increase_ms=None, clock=time.monotonic, verify_complete=None):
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
    if max_latency_increase_ms is not None and _number(max_latency_increase_ms) < 0:
        raise ValueError("negative latency tolerance")
    def timed(payload):
        started = clock()
        response = call("POST", path, payload)
        return response, (clock() - started) * 1000

    a, baseline_ms = timed(baseline)
    b, candidate_ms = timed(candidate)
    samples = [(baseline, a), (candidate, b)]
    if max_latency_increase_ms is not None:
        # Counterbalance first-run/cache effects with reverse order.
        b2, candidate_ms2 = timed(candidate)
        a2, baseline_ms2 = timed(baseline)
        baseline_ms = (baseline_ms + baseline_ms2) / 2
        candidate_ms = (candidate_ms + candidate_ms2) / 2
        samples.extend(((candidate, b2), (baseline, a2)))
    # _rank_eval alone does not expose per-search shard/timeout completeness.
    # Only a caller-supplied verifier with evidence from the same execution
    # can establish completeness; the default is deliberately fail-closed.
    complete = verify_complete is not None and all(
        verify_complete(payload, response) is True for payload, response in samples
    )
    failures = set().union(*(set(response.get("failures", {})) | (set(ids) - set(response.get("details", {}))) for _, response in samples))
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
        complete and not failures and len(delta) >= min_queries
        and improvement >= min_improvement
        and all(value >= -max_query_regression for value in delta.values())
        and (max_latency_increase_ms is None or candidate_ms - baseline_ms <= max_latency_increase_ms)
    )
    return {
        "baseline_score": score_a, "candidate_score": score_b,
        "score_delta": improvement, "per_query_delta": delta,
        "failed_queries": sorted(failures), "accepted": accepted,
        "search_completeness_verified": complete,
        "evaluated_queries": len(delta), "total_queries": len(ids),
        "baseline_latency_ms": baseline_ms, "candidate_latency_ms": candidate_ms,
        "relative_score_delta": improvement / abs(score_a) if score_a else None,
        "baseline_fingerprint": fingerprint(baseline), "candidate_fingerprint": fingerprint(candidate),
        "dataset_fingerprint": fingerprint(ids),
    }


def fingerprint(value):
    """Stable identity for JSON evaluation configuration and judgments."""
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                     allow_nan=False).encode()).hexdigest()


def evaluate_and_promote(call, evaluation_index, policy_index, policy_id,
                         candidate, *, approve=False, **constraints):
    """Evaluate against the stored active rank_eval configuration.

    The policy document's active field holds the complete rank_eval payload.
    Promotion is explicit, preserves previous configuration, and uses the
    original document's seq_no and primary_term. A 409 is not retried.
    """
    path = "/" + _segment(policy_index) + "/_doc/" + _segment(policy_id)
    current = call("GET", path, None)
    if current.get("_index", policy_index) != policy_index:
        raise ValueError("policy index must be concrete")
    if type(approve) is not bool:
        raise ValueError("approve must be a boolean")
    source = current["_source"]
    baseline = copy.deepcopy(source["active"])
    candidate = copy.deepcopy(candidate)
    result = compare(call, evaluation_index, baseline, candidate, **constraints)
    result["promoted"] = False
    if result["baseline_fingerprint"] == result["candidate_fingerprint"]:
        return result  # No policy change: retain the last real rollback target.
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

def rollback(call, policy_index, policy_id, *, expected_active_fingerprint, approve=False):
    """Explicitly restore the retained policy, guarded by the observed document version.

    Rollback does not imply the older policy is still suitable. The caller must
    authorize and validate it independently. Conflicting writes propagate.
    """
    if type(approve) is not bool:
        raise ValueError("approve must be a boolean")
    path = "/" + _segment(policy_index) + "/_doc/" + _segment(policy_id)
    current = call("GET", path, None)
    if current.get("_index", policy_index) != policy_index:
        raise ValueError("policy index must be concrete")
    source = current["_source"]
    if fingerprint(source["active"]) != expected_active_fingerprint:
        raise ValueError("active policy changed")
    if "previous" not in source:
        raise ValueError("no previous policy")
    result = {"rolled_back": False, "candidate_fingerprint": fingerprint(source["previous"])}
    if approve:
        query = urllib.parse.urlencode({"if_seq_no": current["_seq_no"],
                                       "if_primary_term": current["_primary_term"]})
        replacement = dict(source, active=copy.deepcopy(source["previous"]),
                           previous=copy.deepcopy(source["active"]),
                           last_rollback={"from": expected_active_fingerprint,
                                          "to": result["candidate_fingerprint"]})
        call("PUT", path + "?" + query, replacement)
        result["rolled_back"] = True
    return result
