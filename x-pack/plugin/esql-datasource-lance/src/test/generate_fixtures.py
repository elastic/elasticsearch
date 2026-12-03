"""Generate v2.0/2.1 with pylance 0.39.0. Use --current with pylance 15.0.0 for its default v2.2."""
import argparse
from pathlib import Path
from tempfile import TemporaryDirectory
import shutil

import lance
import pyarrow as pa

resources = Path(__file__).parent / "resources" / "lance"
schema = pa.schema([
    ("id", pa.int64()), ("model", pa.string()), ("seq", pa.int32()),
    ("active", pa.bool_()), ("score", pa.float64()), ("amount", pa.float32()),
    ("missing", pa.int32()), ("embedding", pa.list_(pa.float32(), 2)),
])


def batch(ids, models, seq, active):
    rows = len(ids)
    return pa.Table.from_arrays([
        pa.array(ids), pa.array(models), pa.array(seq, pa.int32()), pa.array(active),
        pa.array([v * 0.5 for v in seq]), pa.array([v * 0.25 for v in seq], pa.float32()),
        pa.nulls(rows, pa.int32()), pa.array([[v, -v] for v in seq], pa.list_(pa.float32(), 2)),
    ], schema=schema)


def copy_snapshot(source, destination, versions=None):
    for name, suffix in (("_versions", ".manifest"), ("data", ".lance")):
        target = destination / name
        target.mkdir(parents=True, exist_ok=True)
        files = {
            item.name: item for item in (source / name).glob("*" + suffix)
            if name != "_versions" or versions is None or item.name in versions
        }
        for item in files.values():
            shutil.copyfile(item, target / item.name)
        # Official writers generate new fragment names on each run.
        for previous in target.glob("*" + suffix):
            if previous.name not in files:
                previous.unlink()


def generate_structural(directory, storage_version):
    with TemporaryDirectory() as staging:
        sample = Path(staging) / "structural.lance"
        table = batch([10, None, 12, 13], ["v1", None, "", "中文"], [1, 2, 3, 4], [True, False, None, True])
        options = {} if storage_version is None else {"data_storage_version": storage_version}
        dataset = lance.write_dataset(table, sample, **options)
        assert dataset.to_table().equals(table)
        copy_snapshot(sample, directory)


def generate_multipage(target):
    from lance.file import LanceFileWriter
    fields = pa.schema([("id", pa.int32()), ("label", pa.string()), ("active", pa.bool_())])
    with LanceFileWriter(str(target.resolve()), fields, data_cache_bytes=16, max_page_bytes=32, version="2.0") as writer:
        for first in range(0, 24, 4):
            ids = range(first, first + 4)
            writer.write_batch(pa.RecordBatch.from_arrays([
                pa.array(ids, pa.int32()), pa.array(["item" + str(i) for i in ids]), pa.array([True, False, None, True])
            ], schema=fields))


def generate_large_current(directory):
    rows = 8192
    with TemporaryDirectory() as staging:
        sample = Path(staging) / "large.lance"
        signed = lambda n: (n + 2**63) % 2**64 - 2**63
        table = pa.table({
            "id": pa.array(range(rows), pa.int64()),
            "model": ["m" + str(i % 3) if i % 9 else None for i in range(rows)],
            "tag": pa.array([17] * rows, pa.int32()),
            "wide": pa.array([signed((i + 1) * 0x9e3779b97f4a7c15) for i in range(rows)], pa.int64()),
        })
        dataset = lance.write_dataset(table, sample)
        assert dataset.to_table().equals(table)
        copy_snapshot(sample, directory)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--current", action="store_true")
    parser.add_argument("--output", type=Path, default=resources)
    options = parser.parse_args()
    resources = options.output
    resources.mkdir(parents=True, exist_ok=True)
    if options.current:
        generate_structural(resources / "v22.lance", None)
        generate_large_current(resources / "large22.lance")
        raise SystemExit(0)
    with TemporaryDirectory() as temp:
        root = Path(temp)
        sample = root / "sample.lance"
        first = batch([10, None, 12, 13], ["v1", None, "", "中文"], [1, 2, 3, 4], [True, False, None, True])
        second = batch([14, 15, 16], ["v1", "v2", "v2"], [5, 6, 7], [None, True, False])
        lance.write_dataset(first, sample, data_storage_version="2.0")
        ds = lance.write_dataset(second, sample, mode="append")
        ds.delete("id = 12")
        # Copy only the immutable manifests and data; the reader must reject the deletion before opening fragments.
        copy_snapshot(sample, resources / "sample.lance", {"1.manifest", "2.manifest"})
        shutil.copyfile(sample / "_versions" / "3.manifest", resources / "deleted.manifest")
        empty = root / "empty.lance"
        lance.write_dataset(first.slice(0, 0), empty, data_storage_version="2.0")
        shutil.copyfile(next((empty / "_versions").glob("*.manifest")), resources / "empty.manifest")
    generate_multipage(resources / "multipage.lance")
    generate_structural(resources / "v21.lance", "2.1")
