import copy
import unittest
from comparative_evaluation import compare as raw_compare, evaluate_and_promote as raw_promote, fingerprint, rollback


def compare(*args, **kwargs):
    return raw_compare(*args, verify_complete=lambda payload, response: True, **kwargs)


def evaluate_and_promote(*args, **kwargs):
    return raw_promote(*args, verify_complete=lambda payload, response: True, **kwargs)


def payload(query="old"):
    return {"requests": [{"id": "q", "ratings": [
        {"_index": "products", "_id": "1", "rating": 3}
    ], "request": {"query": {"match": {"title": query}}}}],
            "metric": {"dcg": {"k": 10, "normalize": True}}}


def response(score):
    return {"metric_score": score, "details": {"q": {"metric_score": score}},
            "failures": {}}


class ComparativeEvaluationTests(unittest.TestCase):
    def test_candidate_improvement(self):
        replies = iter([response(.6), response(.8)])
        result = compare(lambda *args: next(replies), "products", payload(),
                         payload("new"), min_improvement=.1)
        self.assertTrue(result["accepted"])
        self.assertAlmostEqual(.2, result["per_query_delta"]["q"])

    def test_regression_rejected(self):
        replies = iter([response(.8), response(.6)])
        result = compare(lambda *args: next(replies), "products", payload(),
                         payload("new"), min_improvement=-1)
        self.assertFalse(result["accepted"])

    def test_missing_query_rejected(self):
        replies = iter([response(.6), {"metric_score": .9, "details": {},
                                       "failures": {"q": {"type": "timeout"}}}])
        result = compare(lambda *args: next(replies), "products", payload(), payload())
        self.assertFalse(result["accepted"])
        self.assertEqual(["q"], result["failed_queries"])

    def test_different_ratings_rejected_before_search(self):
        candidate = payload()
        candidate["requests"][0]["ratings"][0]["rating"] = 2
        with self.assertRaises(ValueError):
            compare(lambda *args: self.fail("unexpected call"), "products",
                    payload(), candidate)

    def test_promotion_uses_original_version_and_explicit_approval(self):
        for approved in (False, True):
            calls = []
            replies = iter([{"_source": {"active": payload()}, "_seq_no": 7,
                             "_primary_term": 2}, response(.6), response(.8), {}])
            def call(method, path, body):
                calls.append((method, path, copy.deepcopy(body)))
                return next(replies)
            result = evaluate_and_promote(call, "products", "policies", "active",
                                          payload("new"), approve=approved)
            self.assertEqual(approved, result["promoted"])
            self.assertEqual(4 if approved else 3, len(calls))
            if approved:
                self.assertIn("if_seq_no=7", calls[-1][1])
                self.assertIn("if_primary_term=2", calls[-1][1])
                self.assertEqual(payload(), calls[-1][2]["previous"])


    def test_latency_gate(self):
        times = iter([0, .1, .1, .4, .4, .7, .7, .8])
        replies = iter([response(.6), response(.8), response(.8), response(.6)])
        result = compare(lambda *a: next(replies), "products", payload(), payload("new"),
                         max_latency_increase_ms=50, clock=lambda: next(times))
        self.assertFalse(result["accepted"])
        self.assertEqual(1, result["evaluated_queries"])

    def test_rollback_requires_matching_fingerprint_and_cas(self):
        active, previous = payload("new"), payload()
        calls = []
        def call(method, path, body):
            calls.append((method, path, body))
            return {"_source": {"active": active, "previous": previous},
                    "_seq_no": 9, "_primary_term": 3}
        with self.assertRaises(ValueError):
            rollback(call, "policies", "active", expected_active_fingerprint="wrong", approve=True)
        result = rollback(call, "policies", "active", expected_active_fingerprint=fingerprint(active),
                          approve=True)
        self.assertTrue(result["rolled_back"])
        self.assertIn("if_seq_no=9", calls[-1][1])
        self.assertEqual(previous, calls[-1][2]["active"])

    def test_repeated_promotion_retains_previous_policy(self):
        active, previous = payload("new"), payload()
        calls = []
        replies = iter([{"_source": {"active": active, "previous": previous},
                         "_seq_no": 9, "_primary_term": 3}, response(.8), response(.8)])
        def call(method, path, body):
            calls.append(method)
            return next(replies)
        result = evaluate_and_promote(call, "products", "policies", "active",
                                      active, approve=True)
        self.assertTrue(result["accepted"])
        self.assertFalse(result["promoted"])
        self.assertEqual(["GET", "POST", "POST"], calls)


    def test_unverified_rank_eval_fails_closed(self):
        replies = iter([response(.6), response(.8)])
        result = raw_compare(lambda *a: next(replies), "products", payload(), payload("new"))
        self.assertFalse(result["accepted"])
        self.assertFalse(result["search_completeness_verified"])

    def test_latency_order_is_counterbalanced(self):
        calls = []
        def call(method, path, body):
            calls.append(body)
            return response(.8)
        times = iter([0, .1, .1, .2, .2, .3, .3, .4])
        compare(call, "products", payload(), payload("new"),
                max_latency_increase_ms=50, clock=lambda: next(times))
        self.assertEqual([payload(), payload("new"), payload("new"), payload()], calls)


if __name__ == "__main__":
    unittest.main()
