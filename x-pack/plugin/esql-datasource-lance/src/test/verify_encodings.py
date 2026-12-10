# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License
# 2.0; you may not use this file except in compliance with the Elastic License
# 2.0.

"""Compare registered ES|QL datasets with the official PyLance 15 reader, including every value and null."""
import argparse
import hashlib
import json
from pathlib import Path
from urllib.request import Request, urlopen

import lance
from lance.file import LanceFileReader


def digest(values):
    return hashlib.sha256(json.dumps(values, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()


def verify(url, fixtures, resource_root=None):
    assert lance.__version__ == "15.0.0", lance.__version__
    checks = []
    references = []

    def request(method, path, body=None):
        data = None if body is None else json.dumps(body).encode()
        req = Request(url.rstrip("/") + path, data, {"Content-Type": "application/json"}, method=method)
        with urlopen(req, timeout=60) as response:
            return json.load(response)

    def check(query, expected, columns):
        result = request("POST", "/_query?allow_partial_results=false", {"query": query})
        assert not result.get("is_partial"), query
        assert [c["name"] for c in result["columns"]] == columns, (query, result["columns"])
        actual = result["values"]
        assert len(actual) == len(expected), (query, len(actual), len(expected))
        for i, (left, right) in enumerate(zip(actual, expected)):
            assert left == right, (query, i, left, right)
        checks.append({
            "query": query, "rows": len(actual), "columns": result["columns"],
            "sha256": digest(actual), "official_reader_sha256": digest(expected),
            **({"values": actual} if len(actual) <= 15 else {}),
        })
        print(f"PASS {len(actual):5} rows: {query}", flush=True)

    version = request("GET", "/")["version"]
    request("PUT", "/_query/data_source/lance_encoding_local", {"type": "local"})
    for name in ("large22", "packed22", "tail22"):
        path = (fixtures / (name + ".lance")).resolve()
        dataset = lance.dataset(path)
        table = dataset.to_table()
        records = table.to_pylist()
        columns = ["model", "id", "tag", "wide"] if name == "large22" else ["model", "id", "i32", "i64"]
        files = sorted((path / "data").glob("*.lance"))
        references.append({
            "dataset": name, "version": dataset.version, "rows": table.num_rows,
            "nulls": {column: table[column].null_count for column in table.column_names},
            "files": [{"name": f.name, "sha256": hashlib.sha256(f.read_bytes()).hexdigest(),
                       "metadata": str(LanceFileReader(str(f)).metadata())} for f in files],
        })
        resource = path.as_uri() + "/" if resource_root is None else resource_root.rstrip("/") + "/" + name + ".lance/"
        body = {"data_source": "lance_encoding_local", "resource": resource, "settings": {"format": "lance"}}
        request("PUT", "/_query/dataset/lance_" + name, body)
        prefix = "FROM lance_" + name
        check(prefix + " | KEEP " + ", ".join(columns) + " | SORT id | LIMIT 10000",
              [[row[c] for c in columns] for row in records], columns)
        check(prefix + " | KEEP id | SORT id | LIMIT 10000", [[row["id"]] for row in records], ["id"])
        check(prefix + " | WHERE model IS NULL | KEEP id | SORT id | LIMIT 10000",
              [[row["id"]] for row in records if row["model"] is None], ["id"])
        value = "m1" if name == "large22" else ""
        check(prefix + " | WHERE model == " + json.dumps(value) + " | STATS n = COUNT(*)",
              [[sum(row["model"] == value for row in records)]], ["n"])
        check(prefix + " | WHERE id >= 1019 AND id <= 1031 | KEEP model, id | SORT id",
              [[row["model"], row["id"]] for row in records if 1019 <= row["id"] <= 1031], ["model", "id"])
        check(prefix + " | STATS n = COUNT(*), models = COUNT(model)",
              [[len(records), sum(row["model"] is not None for row in records)]], ["n", "models"])
        if name == "large22":
            body["settings"]["lance_version"] = 1
            request("PUT", "/_query/dataset/lance_large22_pinned", body)
            check("FROM lance_large22_pinned | WHERE id >= 8189 | KEEP model, id | SORT id",
                  [[row["model"], row["id"]] for row in records if row["id"] >= 8189], ["model", "id"])
        else:
            check(prefix + " | WHERE i64 < 0 | KEEP id, i32, i64 | SORT id | LIMIT 10000",
                  [[row["id"], row["i32"], row["i64"]] for row in records if row["i64"] is not None and row["i64"] < 0],
                  ["id", "i32", "i64"])
            check(prefix + " | WHERE i32 IS NULL AND i64 IS NULL | KEEP id | SORT id | LIMIT 10000",
                  [[row["id"]] for row in records if row["i32"] is None and row["i64"] is None], ["id"])
    return {"pylance": lance.__version__, "elasticsearch": version, "references": references, "checks": checks}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True, help="URL of a validation node with federation enabled")
    parser.add_argument("--fixtures", type=Path, default=Path(__file__).parent / "resources/lance")
    parser.add_argument("--resource-root", help="URI of the fixture directory visible to every cluster node; defaults to the local fixture path")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = verify(args.url, args.fixtures, args.resource_root)
    args.output.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"Verified {len(result['checks'])} queries; evidence: {args.output}")
