import unittest
import io
import urllib.error
from adaptive_retrieval import adaptive_search


def response(n, **extra):
    return {"hits": {"hits": [{} for _ in range(n)]},
            "_shards": {"failed": 0}, **extra}


class AdaptiveRetrievalTests(unittest.TestCase):
    def test_early_exit(self):
        calls = []
        def call(*args, **kwargs):
            calls.append(args)
            return response(5)
        result = adaptive_search(call, "docs", {}, {}, min_results=5)
        self.assertEqual(1, len(calls))
        self.assertEqual("minimum_results_satisfied", result["stages"][1]["reason"])

    def test_fallback_replaces_primary(self):
        replies = iter([response(1), response(7)])
        result = adaptive_search(lambda *args, **kwargs: next(replies),
                                 "docs", {}, {}, min_results=5)
        self.assertEqual(7, len(result["search"]["hits"]["hits"]))
        self.assertEqual("fallback", result["stages"][1]["stage"])

    def test_budget_exhausted_skips_fallback(self):
        now = [0.0]
        def call(*args, **kwargs):
            now[0] = 1.0
            return response(1)
        result = adaptive_search(call, "docs", {}, {}, timeout_ms=100,
                                 clock=lambda: now[0])
        self.assertEqual("budget_exhausted", result["status"])
        self.assertEqual("skipped", result["stages"][1]["status"])

    def test_errors_propagate(self):
        def call(*args, **kwargs):
            raise PermissionError("denied")
        with self.assertRaises(PermissionError):
            adaptive_search(call, "docs", {}, {})

    def test_incomplete_response_rejected(self):
        with self.assertRaises(RuntimeError):
            adaptive_search(lambda *args, **kwargs: response(1, timed_out=True),
                            "docs", {}, {})

    def test_size_limit(self):
        with self.assertRaises(ValueError):
            adaptive_search(lambda *args, **kwargs: self.fail("unexpected call"),
                            "docs", {"size": 101}, {})


    def test_inference_budget_blocks_fallback(self):
        calls = []
        def call(*args, **kwargs):
            calls.append(args)
            return response(1)
        result = adaptive_search(call, "docs", {}, {}, min_results=5,
                                 max_inference_calls=0, inference_costs=(0, 1))
        self.assertEqual(1, len(calls))
        self.assertEqual("budget_exhausted", result["status"])

    def test_cancelled_does_not_start_fallback(self):
        stopped = [False]
        def call(*args, **kwargs):
            stopped[0] = True
            return response(1)
        with self.assertRaises(InterruptedError):
            adaptive_search(call, "docs", {}, {}, cancelled=lambda: stopped[0])

    def test_explicit_recoverable_failure(self):
        calls = []
        def call(*args, **kwargs):
            calls.append(args)
            if len(calls) == 1:
                raise urllib.error.HTTPError("http://localhost", 503, "unavailable", {}, None)
            return response(5)
        result = adaptive_search(call, "docs", {}, {}, recoverable=lambda _: True)
        self.assertEqual("recoverable_failure", result["stages"][0]["status"])
        self.assertEqual(2, len(calls))

    def test_authorization_never_falls_back(self):
        def call(*args, **kwargs):
            raise urllib.error.HTTPError("http://localhost", 403, "denied", {}, None)
        with self.assertRaises(urllib.error.HTTPError):
            adaptive_search(call, "docs", {}, {}, recoverable=lambda _: True)

    def test_stage_count_limit(self):
        result = adaptive_search(lambda *a, **k: response(1), "docs", {}, {}, max_stages=1)
        self.assertEqual("budget_exhausted", result["status"])
        self.assertEqual(1, result["budget_used"]["stages"])


    def test_wrapped_and_server_timeouts_can_fall_back(self):
        for failure in (urllib.error.URLError(TimeoutError("connect")),
                        urllib.error.HTTPError("http://localhost", 429, "timeout", {},
                                               io.BytesIO(b'{"error":{"type":"search_timeout_exception"}}'))):
            with self.subTest(failure=failure):
                replies = iter([failure, response(5)])
                def call(*args, **kwargs):
                    value = next(replies)
                    if isinstance(value, Exception):
                        raise value
                    return value
                result = adaptive_search(call, "docs", {}, {}, recoverable=lambda _: True)
                self.assertEqual(5, len(result["search"]["hits"]["hits"]))

    def test_non_timeout_429_propagates(self):
        def call(*args, **kwargs):
            raise urllib.error.HTTPError("http://localhost", 429, "busy", {},
                                         io.BytesIO(b'{"error":{"type":"es_rejected_execution_exception"}}'))
        with self.assertRaises(urllib.error.HTTPError):
            adaptive_search(call, "docs", {}, {}, recoverable=lambda _: True)

    def test_fallback_timeout_obeys_budget_policy(self):
        for policy in ("return_available", "fail"):
            with self.subTest(policy=policy):
                now = [0.0]
                calls = []
                def call(*args, **kwargs):
                    calls.append(1)
                    if len(calls) == 1:
                        return response(1)
                    now[0] = 1.0
                    raise TimeoutError("deadline")
                if policy == "fail":
                    with self.assertRaises(TimeoutError):
                        adaptive_search(call, "docs", {}, {}, on_budget=policy, clock=lambda: now[0])
                else:
                    result = adaptive_search(call, "docs", {}, {}, on_budget=policy, clock=lambda: now[0])
                    self.assertEqual("budget_exhausted", result["status"])
                    self.assertEqual(1, len(result["search"]["hits"]["hits"]))


if __name__ == "__main__":
    unittest.main()
