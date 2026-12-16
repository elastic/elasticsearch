import unittest
import urllib.error
from dependency_validation import validate_dependencies


def ref(reference_id="a", seq_no=4, **extra):
    return {"reference_id": reference_id, "index": "docs", "index_uuid": "uuid",
            "id": "1", "seq_no": seq_no, "primary_term": 2, **extra}


def settings(uuid="uuid"):
    return {"docs": {"settings": {"index.uuid": uuid}}}


def observed(**extra):
    return {"_index": "docs", "_id": "1", **extra}


class DependencyValidationTests(unittest.TestCase):
    def test_versions_deduplicated_and_input_order_preserved(self):
        calls = []
        replies = iter([settings(), {"docs": [observed(found=True, _seq_no=4,
                                                        _primary_term=2)]}, settings()])
        def call(*args):
            calls.append(args)
            return next(replies)
        result = validate_dependencies(call, [ref(), ref("b", 3)])
        self.assertEqual(["valid", "version_mismatch"],
                         [item["status"] for item in result["dependencies"]])
        self.assertEqual(1, len(calls[1][2]["docs"]))
        self.assertFalse(calls[1][2]["docs"][0]["_source"])

    def test_deleted_document(self):
        replies = iter([settings(), {"docs": [observed(found=False)]}, settings()])
        result = validate_dependencies(lambda *args: next(replies), [ref()])
        self.assertEqual("source_missing", result["dependencies"][0]["status"])

    def test_index_identity_mismatch(self):
        result = validate_dependencies(lambda *args: settings("new"), [ref()])
        self.assertEqual("index_identity_mismatch", result["dependencies"][0]["status"])

    def test_index_changes_during_validation(self):
        replies = iter([settings(), {"docs": [observed(found=True, _seq_no=4,
                                                        _primary_term=2)]}, settings("new")])
        result = validate_dependencies(lambda *args: next(replies), [ref()])
        self.assertEqual("unknown", result["dependencies"][0]["status"])

    def test_security_failure_propagates(self):
        replies = iter([settings(), {"docs": [observed(error={"type": "security_exception"})]},
                        settings()])
        with self.assertRaises(PermissionError):
            validate_dependencies(lambda *args: next(replies), [ref()])

    def test_duplicate_reference_id_rejected(self):
        with self.assertRaises(ValueError):
            validate_dependencies(lambda *args: self.fail("unexpected call"), [ref(), ref()])


    def test_chunking_and_routing(self):
        calls = []
        def call(method, path, body):
            calls.append((method, path, body))
            if method == "GET":
                return settings()
            return {"docs": [observed(found=True, _seq_no=4, _primary_term=2)
                             for _ in body["docs"]]}
        result = validate_dependencies(call, [ref("a", routing="x"), ref("b", routing="y")], max_chunk=1)
        self.assertEqual(["valid", "valid"], [x["status"] for x in result["dependencies"]])
        self.assertEqual(["x", "y"], [body["docs"][0]["routing"] for method, _, body in calls if method == "POST"])

    def test_transient_chunk_failure_is_unknown(self):
        def call(method, path, body):
            if method == "GET":
                return settings()
            raise urllib.error.HTTPError("http://localhost", 503, "unavailable", {}, None)
        result = validate_dependencies(call, [ref()])
        self.assertEqual("unknown", result["dependencies"][0]["status"])

    def test_missing_version_metadata_is_unsupported(self):
        replies = iter([settings(), {"docs": [observed(found=True)]}, settings()])
        result = validate_dependencies(lambda *a: next(replies), [ref()])
        self.assertEqual("unsupported", result["dependencies"][0]["status"])

    def test_recreation_invalidates_preceding_chunks(self):
        replies = iter([settings(), {"docs": [observed(found=True, _seq_no=4, _primary_term=2)]},
                        settings(), {"docs": [observed(found=True, _seq_no=4, _primary_term=2)]},
                        settings("new")])
        result = validate_dependencies(lambda *a: next(replies), [ref("a", routing="x"), ref("b", routing="y")], max_chunk=1)
        self.assertEqual(["unknown", "unknown"], [x["status"] for x in result["dependencies"]])

    def test_wrapped_connection_timeout_is_unknown_at_each_request(self):
        for failed_call in range(3):
            with self.subTest(failed_call=failed_call):
                replies = [settings(), {"docs": [observed(found=True, _seq_no=4,
                                                          _primary_term=2)]}, settings()]
                replies[failed_call] = urllib.error.URLError(TimeoutError("connect timeout"))
                responses = iter(replies)

                def call(*args):
                    value = next(responses)
                    if isinstance(value, Exception):
                        raise value
                    return value

                result = validate_dependencies(call, [ref()])
                self.assertEqual("unknown", result["dependencies"][0]["status"])

    def test_other_url_errors_propagate(self):
        def call(*args):
            raise urllib.error.URLError(OSError("unrelated connection error"))
        with self.assertRaises(urllib.error.URLError):
            validate_dependencies(call, [ref()])


if __name__ == "__main__":
    unittest.main()
