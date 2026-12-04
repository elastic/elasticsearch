"""Write the corpus and dashboard documents before the nightly starts uploading them."""

import json
import sys
from pathlib import Path


def write_documents(output_dir, selector):
    corpus = json.loads((output_dir / "result.json").read_text())
    root_seen = False
    with (output_dir / "promcheck.log").open() as log:
        for line in log:
            group = json.loads(line)
            if group["type"] != "group_summary":
                continue

            if group["path"] == [] and group["label"] == "$":
                if root_seen:
                    raise ValueError("Duplicate promcheck root group")
                root_seen = True
                document = corpus.copy()
            elif selector and group["label"] == selector and isinstance(group["value"], str) and group["value"]:
                document = {key: value for key, value in corpus.items() if key != "compliance"}
                document["dashboard"] = group["value"]
            else:
                continue

            total, matched = group["query_total"], group["query_match"]
            if type(total) is not int or type(matched) is not int or not 0 <= matched <= total:
                raise ValueError("Invalid promcheck group counts")
            # A float even for 0% and 100% lets Elasticsearch dynamically map a fractional percentage.
            document["query_coverage"] = {
                "total": total,
                "matched": matched,
                "success_pct": 100.0 * matched / total if total else None,
            }
            print(json.dumps(document, allow_nan=False))

    if not root_seen:
        raise ValueError("Missing promcheck root group")


if __name__ == "__main__":
    write_documents(Path(sys.argv[1]), sys.argv[2])
