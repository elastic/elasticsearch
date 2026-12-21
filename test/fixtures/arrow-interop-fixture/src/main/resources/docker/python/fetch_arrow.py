"""
POSTs an ES|QL query to Elasticsearch, reads the Arrow IPC stream response with the official pyarrow
library, and prints a JSON description of what was read to stdout. Exits non-zero (message on stderr)
if the request fails or the stream cannot be decoded.

Inputs (environment): ARROW_URL, and ARROW_BODY (JSON request body) for a POST, which is the default method, and optionally:
- ARROW_METHOD: another HTTP method, GET for instance, which has no body, and no Content-Type unless ARROW_HEADERS gives one;
- ARROW_HEADERS: additional request headers, one "Name: value" per line, that replace the default ones (Content-Type and
  Accept: application/vnd.apache.arrow.stream);
- ARROW_ABORT_AFTER: a number of batches, after which the client closes the connection instead of reading the whole response.

Output: {"contentType", "contentEncoding", "batches": [row counts], "columns": [{"name", "type", "nullable", "nullCount", "metadata", "values", ...}]}

"contentType" and "contentEncoding" are the headers of the response (null if absent), and the stream is decompressed if needed. If the
client aborted, "aborted" is true and "batches" and "columns" only have what it read before.

Besides, a column has "children" (name, type, nullable, metadata, and children, for each child field) if its type is nested, and
"rawValues" if it is a timestamp, or a list of timestamps, with a microsecond or nanosecond unit (the exact integers of that unit, which
"values" truncates), and "geojson" if it is of the geoarrow.wkb extension type, or a list of it: the geometries as shapely (here) or wkx
(in the Node.js client) parse the WKB, as GeoJSON geometries ({"type", "coordinates"}, or {"type", "geometries"}), to check that real WKB
libraries accept what Elasticsearch writes.
"nullCount" is the number of nulls that the stream declares, summed over the batches: it is the stream's claim, to be compared to
the nulls actually found in "values". Each batch is also fully validated (offsets, UTF-8, child lengths), and the client fails if it isn't valid.

The output is normalized so that fetch_arrow.mjs produces exactly the same JSON for the same stream, which
lets tests keep a single table of expected values. Keep both scripts in sync. The conventions are:
- type names are pyarrow's, e.g. "int32", "string", "timestamp[ms]", "list<string>", "struct<a: int32>"
  (types we don't know are reported as "unknown:<native name>" so that they show up in tests);
- timestamps and dates are epoch milliseconds (sub-millisecond precision is truncated, the type name still
  carries the original unit);
- 64-bit integers outside of the JS safe integer range are strings (doubles always stay numbers);
- floating point values that are integers are printed without a decimal part (JS makes no difference between 1.0 and 1);
- decimal values are not normalized (they are reported as unknown by Elasticsearch anyway);
- binary values are {"base64": "..."};
- NaN and infinities are the strings "NaN", "Infinity" and "-Infinity".
- GeoJSON coordinates are numbers, normalized like floating point values;
- extension types are reported as their storage type, and the field metadata has "ARROW:extension:name" and "ARROW:extension:metadata" whether or
  not the library knows the extension.
"""
import base64
import decimal
import io
import json
import math
import os
import sys
import urllib.error
import urllib.request
import zlib

import pyarrow as pa
import pyarrow.ipc as ipc
import shapely

MAX_SAFE_INTEGER = 2**53 - 1


class InflatingStream(io.RawIOBase):
    """
    Decompresses a gzip or deflate (zlib) HTTP response body as it is read, as urllib doesn't. Unlike gzip.GzipFile,
    finish() makes sure that the compressed stream is complete and that its trailer (checksum) is valid, which reading
    the Arrow stream up to its end marker doesn't do.
    """

    def __init__(self, source, wbits):
        super().__init__()
        self._source = source
        self._inflater = zlib.decompressobj(wbits)
        self._buffer = b""
        self._source_done = False

    def readable(self):
        return True

    def readinto(self, target):
        while not self._buffer and not self._source_done:
            chunk = self._source.read(65536)
            if chunk:
                self._buffer = self._inflater.decompress(chunk)
            else:
                self._source_done = True
                self._buffer = self._inflater.flush()
                if not self._inflater.eof:
                    raise EOFError("Truncated compressed response")
        n = min(len(target), len(self._buffer))
        target[:n] = self._buffer[:n]
        self._buffer = self._buffer[n:]
        return n

    def finish(self):
        """Reads what is left of the response, failing if the compressed stream is truncated or corrupt."""
        while self.read(65536):
            pass


def type_name(t):
    if isinstance(t, pa.BaseExtensionType):
        # Registered extension types (e.g. arrow.json) are reported as their storage type, like other clients that
        # don't know the extension: the extension is described by the field metadata.
        return type_name(t.storage_type)
    if pa.types.is_integer(t):
        return ("u" if pa.types.is_unsigned_integer(t) else "") + "int%d" % t.bit_width
    if pa.types.is_float16(t):
        return "halffloat"
    if pa.types.is_float32(t):
        return "float"
    if pa.types.is_float64(t):
        return "double"
    if pa.types.is_boolean(t):
        return "bool"
    if pa.types.is_null(t):
        return "null"
    if pa.types.is_string(t):
        return "string"
    if pa.types.is_large_string(t):
        return "large_string"
    if pa.types.is_binary(t):
        return "binary"
    if pa.types.is_large_binary(t):
        return "large_binary"
    if pa.types.is_fixed_size_binary(t):
        return "fixed_size_binary[%d]" % t.byte_width
    if pa.types.is_timestamp(t):
        return "timestamp[%s%s]" % (t.unit, ", tz=" + t.tz if t.tz else "")
    if pa.types.is_decimal128(t) or pa.types.is_decimal256(t):
        return "decimal%d(%d, %d)" % (t.bit_width, t.precision, t.scale)
    if pa.types.is_date32(t):
        return "date32"
    if pa.types.is_date64(t):
        return "date64"
    if pa.types.is_fixed_size_list(t):
        return "fixed_size_list<%s>[%d]" % (type_name(t.value_type), t.list_size)
    if pa.types.is_list(t):
        return "list<%s>" % type_name(t.value_type)
    if pa.types.is_struct(t):
        return "struct<%s>" % ", ".join("%s: %s" % (f.name, type_name(f.type)) for f in t)
    if pa.types.is_dictionary(t):
        return "dictionary<values=%s, indices=%s>" % (type_name(t.value_type), type_name(t.index_type))
    return "unknown:%s" % t


def field_metadata(field):
    """The metadata of a field, with the extension type keys whether or not the library knows the extension."""
    metadata = {k.decode(): v.decode() for k, v in (field.metadata or {}).items()}
    if isinstance(field.type, pa.BaseExtensionType):
        # pyarrow consumes the extension metadata of the extension types it knows: put it back
        metadata.setdefault("ARROW:extension:name", field.type.extension_name)
        # Built-in canonical extension types don't expose their serialized metadata, which is empty for arrow.json
        metadata.setdefault("ARROW:extension:metadata", "")
    return metadata


def child_fields(t):
    if isinstance(t, pa.BaseExtensionType):
        return child_fields(t.storage_type)
    if pa.types.is_list(t) or pa.types.is_fixed_size_list(t):
        return [t.value_field]
    if pa.types.is_struct(t):
        return [t.field(i) for i in range(t.num_fields)]
    return []


def describe_child(field):
    description = {
        "name": field.name,
        "type": type_name(field.type),
        "nullable": field.nullable,
        "metadata": field_metadata(field),
    }
    children = child_fields(field.type)
    if children:
        description["children"] = [describe_child(c) for c in children]
    return description


def has_raw_values(t):
    if pa.types.is_list(t):
        t = t.value_type
    return pa.types.is_timestamp(t) and t.unit in ("us", "ns")


def raw_value(scalar):
    """The exact integer of a timestamp, or the exact integers of a list of timestamps."""
    if not scalar.is_valid:
        return None
    if pa.types.is_list(scalar.type):
        return [raw_value(v) for v in scalar.values]
    return number(scalar.value)


def to_millis(value, unit):
    """Converts a timestamp in the given unit to epoch milliseconds, rounding towards negative infinity."""
    if unit == "s":
        return value * 1000
    return value // {"ms": 1, "us": 1000, "ns": 1000000}[unit]


def number(v):
    if isinstance(v, float) and not math.isfinite(v):
        return "NaN" if math.isnan(v) else ("Infinity" if v > 0 else "-Infinity")
    if isinstance(v, float) and v.is_integer() and abs(v) < 1e21:
        # JS can't tell 1.0 from 1, and prints whole numbers below 1e21 as the digits of their shortest representation
        return int(decimal.Decimal(repr(v)))
    if isinstance(v, int) and abs(v) > MAX_SAFE_INTEGER:
        return str(v)
    return v


def convert(scalar):
    """Converts a pyarrow scalar to its normalized JSON-able value."""
    if not scalar.is_valid:
        return None
    t = scalar.type
    if isinstance(t, pa.BaseExtensionType):
        return convert(scalar.value)
    if pa.types.is_timestamp(t):
        return number(to_millis(scalar.value, t.unit))
    if pa.types.is_date32(t):
        return number(scalar.value * 86400000)
    if pa.types.is_date64(t):
        return number(scalar.value)
    if pa.types.is_list(t) or pa.types.is_fixed_size_list(t):
        return [convert(v) for v in scalar.values]
    if pa.types.is_struct(t):
        return {name: convert(v) for name, v in scalar.items()}
    if pa.types.is_dictionary(t):
        return convert(scalar.value)
    value = scalar.as_py()
    if isinstance(value, (bytes, bytearray)):
        return {"base64": base64.b64encode(value).decode("ascii")}
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return number(value)
    if isinstance(value, (bool, str)):
        return value
    return str(value)  # decimals, times, ...


def is_wkb(field):
    """Whether a field, or the elements of a list field, are GeoArrow WKB geometries."""
    if field_metadata(field).get("ARROW:extension:name") == "geoarrow.wkb":
        return True
    return pa.types.is_list(field.type) and is_wkb(field.type.value_field)


def geojson_value(geometry):
    """A shapely geometry interface (nested dicts, lists and tuples) as normalized GeoJSON."""
    if isinstance(geometry, dict):
        return {k: geojson_value(v) for k, v in geometry.items()}
    if isinstance(geometry, (list, tuple)):
        return [geojson_value(v) for v in geometry]
    if isinstance(geometry, (int, float)):
        return number(geometry)
    return geometry


def geojson(values):
    """The geometries of normalized values that are {"base64": ...} WKB, or lists of them, as parsed by shapely."""
    if values is None:
        return None
    if isinstance(values, list):
        return [geojson(v) for v in values]
    return geojson_value(shapely.from_wkb(base64.b64decode(values["base64"])).__geo_interface__)


def request_headers(has_body):
    headers = {"accept": "application/vnd.apache.arrow.stream"}
    if has_body:
        headers["content-type"] = "application/json"
    for line in os.environ.get("ARROW_HEADERS", "").splitlines():
        name, _, value = line.partition(":")
        if name.strip():
            headers[name.strip().lower()] = value.strip()
    return headers


def main():
    body = os.environ.get("ARROW_BODY")
    request = urllib.request.Request(
        os.environ["ARROW_URL"],
        data=body.encode("utf-8") if body is not None else None,
        headers=request_headers(body is not None),
        method=os.environ.get("ARROW_METHOD", "POST"),
    )
    try:
        response = urllib.request.urlopen(request)
    except urllib.error.HTTPError as e:
        sys.exit("HTTP %d: %s" % (e.code, e.read().decode("utf-8", "replace")))

    abort_after = int(os.environ.get("ARROW_ABORT_AFTER", "0"))
    aborted = False
    content_type = response.headers.get("Content-Type")
    content_encoding = response.headers.get("Content-Encoding")
    with response:
        # urllib doesn't decompress responses
        if content_encoding == "gzip":
            stream = InflatingStream(response, zlib.MAX_WBITS | 16)
        elif content_encoding == "deflate":
            # HTTP's "deflate" is the zlib format
            stream = InflatingStream(response, zlib.MAX_WBITS)
        elif content_encoding is None or content_encoding == "identity":
            stream = response
        else:
            sys.exit("Unsupported Content-Encoding: %s" % content_encoding)
        reader = ipc.open_stream(stream)
        schema = reader.schema
        batch_sizes = []
        values = [[] for _ in schema]
        raw_values = [[] for _ in schema]
        null_counts = [0 for _ in schema]
        for batch in reader:
            batch.validate(full=True)
            batch_sizes.append(batch.num_rows)
            for i, column in enumerate(batch.columns):
                values[i].extend(convert(column[row]) for row in range(len(column)))
                null_counts[i] += column.null_count
                if has_raw_values(schema.field(i).type):
                    raw_values[i].extend(raw_value(s) for s in column)
            if abort_after > 0 and len(batch_sizes) >= abort_after:
                aborted = True
                break
        if not aborted and isinstance(stream, InflatingStream):
            # The Arrow stream ends with its own marker: also check the end of the compressed stream
            stream.finish()
        # Leaving the block closes the connection

    columns = []
    for i, field in enumerate(schema):
        column = {
            "name": field.name,
            "type": type_name(field.type),
            "nullable": field.nullable,
            "nullCount": null_counts[i],
            "metadata": field_metadata(field),
            "values": values[i],
        }
        children = child_fields(field.type)
        if children:
            column["children"] = [describe_child(c) for c in children]
        if has_raw_values(field.type):
            column["rawValues"] = raw_values[i]
        if is_wkb(field):
            column["geojson"] = geojson(values[i])
        columns.append(column)
    output = {"contentType": content_type, "contentEncoding": content_encoding, "batches": batch_sizes, "columns": columns}
    if aborted:
        output["aborted"] = True
    json.dump(output, sys.stdout, allow_nan=False)


if __name__ == "__main__":
    main()
