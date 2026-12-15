import unittest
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


if __name__ == "__main__":
    unittest.main()
