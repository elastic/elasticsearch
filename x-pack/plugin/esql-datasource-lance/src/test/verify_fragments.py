# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License
# 2.0; you may not use this file except in compliance with the Elastic License
# 2.0.

"""Verify pinned fragment splits against PyLance and require actual remote scan work in query profiles."""
import argparse
import json
from pathlib import Path
from urllib.request import Request, urlopen

import lance

from verify_encodings import digest


def verify(url, fixtures, resource_root):
    assert lance.__version__ == "15.0.0", lance.__version__
    checks, references, profiles = [], [], []

    def request(method, path, body=None):
        data = None if body is None else json.dumps(body).encode()
        req = Request(url.rstrip("/") + path, data, {"Content-Type": "application/json"}, method=method)
        with urlopen(req, timeout=90) as response:
            assert not response.headers.get_all("Warning"), response.headers.get_all("Warning")
            return json.load(response)

    version = request("GET", "/")["version"]
    request("PUT", "/_query/data_source/lance_fragment_local", {"type": "local"})
    fixture = (fixtures / "fragmented22.lance").resolve()
    resource = fixture.as_uri() + "/" if resource_root is None else resource_root.rstrip("/") + "/fragmented22.lance/"
    for snapshot in (1, 2, None):
        official = lance.dataset(fixture, version=snapshot)
        table = official.to_table()
        records = table.to_pylist()
        name = "lance_fragments_" + ("latest" if snapshot is None else "v" + str(snapshot))
        settings = {"format": "lance"}
        if snapshot is not None:
            settings["lance_version"] = snapshot
        request("PUT", "/_query/dataset/" + name,
                {"data_source": "lance_fragment_local", "resource": resource, "settings": settings})
        references.append({"dataset": name, "version": official.version, "rows": table.num_rows,
                           "fragments": len(official.get_fragments()),
                           "nulls": {c: table[c].null_count for c in table.column_names}})
        columns = ["model", "id", "tag", "wide"]
        cases = [
            (" | KEEP model, id, tag, wide | SORT id | LIMIT 10000",
             [[r[c] for c in columns] for r in records], columns),
            (" | KEEP id | SORT id | LIMIT 10000", [[r["id"]] for r in records], ["id"]),
            (" | WHERE model IS NULL | KEEP id | SORT id | LIMIT 10000",
             [[r["id"]] for r in records if r["model"] is None], ["id"]),
            (' | WHERE model == "m1" | STATS n = COUNT(*)', [[sum(r["model"] == "m1" for r in records)]], ["n"]),
            (" | WHERE id >= 1019 AND id <= 1031 | KEEP model, id | SORT id",
             [[r["model"], r["id"]] for r in records if 1019 <= r["id"] <= 1031], ["model", "id"]),
            (" | STATS n = COUNT(*), models = COUNT(model), ids = SUM(id)",
             [[len(records), sum(r["model"] is not None for r in records), sum(r["id"] for r in records)]], ["n", "models", "ids"]),
            (" | WHERE id >= 6000 | SORT id DESC | KEEP id, model | LIMIT 5",
             [[r["id"], r["model"]] for r in records[-5:][::-1]], ["id", "model"]),
            (" | STATS n = COUNT(*)", [[len(records)]], ["n"]),
        ]
        for mode in ("coordinator_only", "round_robin", "adaptive"):
            for index, (suffix, expected, names) in enumerate(cases):
                query = "FROM " + name + suffix
                if " | LIMIT " not in suffix:
                    query += " | LIMIT 10000"
                result = request("POST", "/_query?allow_partial_results=false",
                                 {"query": query, "profile": index == 0, "accept_pragma_risks": True,
                                  "pragma": {"external_distribution": mode}})
                assert not result.get("is_partial"), query
                assert [c["name"] for c in result["columns"]] == names, (query, result["columns"])
                actual = result["values"]
                assert len(actual) == len(expected), (query, mode, len(actual), len(expected))
                for row, (left, right) in enumerate(zip(actual, expected)):
                    assert left == right, (query, mode, row, left, right)
                check = {"query": query, "distribution": mode, "rows": len(actual),
                         "sha256": digest(actual), "official_reader_sha256": digest(expected)}
                if len(actual) <= 15:
                    check["values"] = actual
                checks.append(check)
                if index == 0:
                    scans = []
                    for driver in result["profile"]["drivers"]:
                        for operator in driver.get("operators", []):
                            status = operator.get("status", {})
                            if status.get("splits_processed", 0) > 0 and status.get("rows_emitted", 0) > 0:
                                scans.append({"node": driver["node_name"], "status": status})
                    nodes = sorted({scan["node"] for scan in scans})
                    assert scans, (mode, "Missing fragment scan profile")
                    assert sum(scan["status"]["rows_emitted"] for scan in scans) == len(records), (mode, scans)
                    assert not any(scan["status"].get("partial") for scan in scans), (mode, scans)
                    if mode == "round_robin":
                        assert len(nodes) >= 2, (mode, "Expected scan work on at least two nodes", scans)
                    elif mode == "coordinator_only":
                        assert len(nodes) == 1, (mode, nodes)
                    profiles.append({"dataset": name, "distribution": mode, "scan_nodes": nodes,
                                     "scans": scans, "profile": result["profile"]})
                print(f"PASS {mode:16} {len(actual):5} rows: {query}", flush=True)
    return {"pylance": lance.__version__, "elasticsearch": version, "references": references,
            "checks": checks, "profiles": profiles, "health": request("GET", "/_cluster/health")}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True)
    parser.add_argument("--fixtures", type=Path, default=Path(__file__).parent / "resources/lance")
    parser.add_argument("--resource-root")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = verify(args.url, args.fixtures, args.resource_root)
    args.output.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"Verified {len(result['checks'])} queries; evidence: {args.output}")
