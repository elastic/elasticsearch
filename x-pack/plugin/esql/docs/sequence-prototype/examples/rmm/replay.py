"""Replay the sanitized RMM example on a disposable local prototype node."""
import argparse
import base64
import json
import os
import ssl
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import quote, urlsplit
from urllib.request import Request, urlopen


HERE = Path(__file__).resolve().parent


def read_json(name):
    return json.loads((HERE / name).read_text(encoding="utf-8"))


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("receipts", type=Path, help="New output directory for result bodies and warnings")
    parser.add_argument("--decoy", action="store_true", help="Also test a closer download with a different MSI path")
    args = parser.parse_args()
    url = os.environ.get("ES_URL", "http://127.0.0.1:9200").rstrip("/")
    server = urlsplit(url)
    check(server.scheme in ("http", "https") and server.hostname in ("localhost", "127.0.0.1", "::1")
          and not (server.username or server.password or server.path or server.query or server.fragment),
          "Use the loopback URL of the disposable prototype node.")
    headers = {"Content-Type": "application/json"}
    if os.environ.get("ES_API_KEY"):
        headers["Authorization"] = "ApiKey " + os.environ["ES_API_KEY"]
    elif os.environ.get("ES_USERNAME"):
        pair = os.environ["ES_USERNAME"] + ":" + os.environ["ES_PASSWORD"]
        headers["Authorization"] = "Basic " + base64.b64encode(pair.encode()).decode()
    context = ssl.create_default_context(cafile=os.environ.get("ES_CA_CERT")) if server.scheme == "https" else None
    args.receipts.mkdir(parents=True, exist_ok=False)

    def request(method, path, body=None):
        payload = json.dumps(body).encode() if body is not None else None
        req = Request(url + path, data=payload, headers=headers, method=method)
        with urlopen(req, context=context, timeout=120) as response:
            return response.read(), response.headers.get_all("Warning", [])

    def save(name, body):
        (args.receipts / name).write_bytes(body)

    def observe(label, query):
        body, warnings = request("POST", "/_query?allow_partial_results=false", {"query": query})
        save(label + ".response.json", body)
        save(label + ".warnings.json", (json.dumps(warnings, indent=2) + "\n").encode())
        packet = json.loads(body)
        check(packet.get("is_partial") is False, label + ": expected a complete response")
        columns = [entry["name"] for entry in packet["columns"]]
        return [dict(zip(columns, row)) for row in packet["values"]], warnings

    fixture, expected = read_json("fixture.json"), read_json("expected.json")
    sources = fixture["sources"]
    for source in sources.values():
        for name in (source["index"], source["alias"]):
            try:
                request("HEAD", "/" + name)
            except HTTPError as error:
                if error.code != 404:
                    raise
            else:
                raise RuntimeError("This example needs unused index and alias names. Already present: " + name)

    try:
        node_info, _ = request("GET", "/")
        save("node.json", node_info)
    except HTTPError as error:
        if error.code != 403:
            raise
    for source in sources.values():
        request("PUT", "/" + source["index"], {
            "settings": {"number_of_shards": 1, "number_of_replicas": 0},
            "mappings": source["mappings"],
            "aliases": {source["alias"]: {}},
        })

    def insert(record):
        target = sources[record["kind"]]["index"]
        request("PUT", "/" + target + "/_create/" + quote(record["id"], safe="") + "?refresh=wait_for", record["event"])

    for record in fixture["events"]:
        insert(record)
    sql = (HERE / "rule.esql").read_text(encoding="utf-8")

    def get_match(label, query):
        rows, warnings = observe(label, query)
        check(len(rows) == 1, label + ": expected one row; got " + str(len(rows)))
        check(len(warnings) == 1 and warnings[0].endswith('"' + expected["message"] + '"'),
              label + ": unexpected warnings " + repr(warnings))
        row = rows[0]
        members = sorted((json.loads(x) for x in row["sequence_provenance"]), key=lambda x: x["stage"])
        return row, members

    def verify_baseline(label):
        row, members = get_match(label, sql)
        check(members == expected["members"], label + ": different ordered members")
        for key, wanted in {**expected["primary_document"], **expected["analyst_values"]}.items():
            check(row[key] == wanted, label + ": unexpected " + key + " = " + repr(row[key]))

    verify_baseline("baseline")
    if args.decoy:
        insert(fixture["extra_download"])
        # Reuse the original first-stage pipeline to prove both downloads qualify.
        stage = sql.split(") AS download,", 1)[0].split("(\n", 1)[1]
        rows, _ = observe("eligible-downloads", stage + "\n| KEEP _id, Esql.artifact_path")
        ids = sorted(row["_id"] for row in rows)
        check(ids == sorted([expected["primary_document"]["_id"], expected["diagnostic_primary"]]),
              "Expected both downloads to qualify")
        verify_baseline("decoy-with-path")
        condition = "user.id == MEMBER(download, user.id) AND\n      Esql.artifact_path == MEMBER(download, Esql.artifact_path)"
        check(sql.count(condition) == 1, "Expected one comparison between the download path and installer argument")
        relaxed = sql.replace(condition, "user.id == MEMBER(download, user.id)")
        save("diagnostic-without-path.esql", relaxed.encode())
        row, members = get_match("decoy-without-path", relaxed)
        wanted = [dict(member) for member in expected["members"]]
        wanted[0]["id"] = expected["diagnostic_primary"]
        check(row["_id"] == expected["diagnostic_primary"] and members == wanted,
              "Removing the path equality should select the closer download with the same installer and file write")
    print("Verified RMM " + ("baseline and competing download" if args.decoy else "baseline") +
          ". Responses and warning headers: " + str(args.receipts))


if __name__ == "__main__":
    main()
