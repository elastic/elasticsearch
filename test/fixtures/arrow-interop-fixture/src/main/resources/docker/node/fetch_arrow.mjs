// POSTs an ES|QL query to Elasticsearch, reads the Arrow IPC stream response with the official
// apache-arrow library, and prints a JSON description of what was read to stdout. Exits non-zero
// (message on stderr) if the request fails or the stream cannot be decoded.
//
// Inputs (environment): ARROW_URL, and ARROW_BODY (JSON request body) for a POST, which is the default method, and optionally:
// - ARROW_METHOD: another HTTP method, GET for instance, which has no body, and no Content-Type unless ARROW_HEADERS gives one;
// - ARROW_HEADERS: additional request headers, one "Name: value" per line, that replace the default ones (Content-Type and
//   Accept: application/vnd.apache.arrow.stream);
// - ARROW_ABORT_AFTER: a number of batches, after which the client closes the connection instead of reading the whole response.
//
// Output: {"contentType", "contentEncoding", "batches": [row counts], "columns": [{"name", "type", "nullable", "nullCount", "metadata", "values", ...}]}
//
// "contentType" and "contentEncoding" are the headers of the response (null if absent), and the stream is decompressed if needed. If the
// client aborted, "aborted" is true and "batches" and "columns" only have what it read before.
//
// Besides, a column has "children" (name, type, nullable, metadata, and children, for each child field) if its type is nested, and
// "rawValues" if it is a timestamp, or a list of timestamps, with a microsecond or nanosecond unit (the exact integers of that unit, which
// "values" truncates), and "geojson" if it is of the geoarrow.wkb extension type, or a list of it: the geometries as wkx (here) or shapely
// (in the Python client) parse the WKB, as GeoJSON geometries ({"type", "coordinates"}, or {"type", "geometries"}), to check that real WKB
// libraries accept what Elasticsearch writes.
// "nullCount" is the number of nulls that the stream declares, summed over the batches: it is the stream's claim, to be compared to
// the nulls actually found in "values". The offsets and child lengths of each batch are also checked (apache-arrow doesn't validate
// them), and the client fails if they aren't consistent. Unlike pyarrow, it doesn't check UTF-8.
//
// The output is normalized so that fetch_arrow.py produces exactly the same JSON for the same stream, which
// lets tests keep a single table of expected values. Keep both scripts in sync. The conventions are:
// - type names are pyarrow's, e.g. "int32", "string", "timestamp[ms]", "list<string>", "struct<a: int32>"
//   (types we don't know are reported as "unknown:<native name>" so that they show up in tests);
// - timestamps and dates are epoch milliseconds (sub-millisecond precision is truncated, the type name still
//   carries the original unit). apache-arrow throws for timestamps that don't fit in a JS number, so they are read from the raw integers;
// - 64-bit integers outside of the JS safe integer range are strings (doubles always stay numbers);
// - floating point values that are integers are printed without a decimal part (JS makes no difference between 1.0 and 1);
// - decimal values are not normalized (they are reported as unknown by Elasticsearch anyway);
// - binary values are {"base64": "..."};
// - NaN and infinities are the strings "NaN", "Infinity" and "-Infinity".
// - GeoJSON coordinates are numbers, normalized like floating point values;
// - extension types are reported as their storage type, and the field metadata has "ARROW:extension:name" and "ARROW:extension:metadata" whether or
//   not the library knows the extension.
import { DateUnit, RecordBatchReader, TimeUnit, Type } from "apache-arrow";
import wkx from "wkx";

const TIME_UNITS = {
  [TimeUnit.SECOND]: "s",
  [TimeUnit.MILLISECOND]: "ms",
  [TimeUnit.MICROSECOND]: "us",
  [TimeUnit.NANOSECOND]: "ns",
};

function typeName(t) {
  switch (t.typeId) {
    case Type.Int:
      return `${t.isSigned ? "" : "u"}int${t.bitWidth}`;
    case Type.Float:
      return ["halffloat", "float", "double"][t.precision];
    case Type.Bool:
      return "bool";
    case Type.Null:
      return "null";
    case Type.Utf8:
      return "string";
    case Type.LargeUtf8:
      return "large_string";
    case Type.Binary:
      return "binary";
    case Type.LargeBinary:
      return "large_binary";
    case Type.FixedSizeBinary:
      return `fixed_size_binary[${t.byteWidth}]`;
    case Type.Timestamp:
      return `timestamp[${TIME_UNITS[t.unit]}${t.timezone ? `, tz=${t.timezone}` : ""}]`;
    case Type.Decimal:
      return `decimal${t.bitWidth}(${t.precision}, ${t.scale})`;
    case Type.Date:
      return t.unit === DateUnit.DAY ? "date32" : "date64";
    case Type.FixedSizeList:
      return `fixed_size_list<${typeName(t.children[0].type)}>[${t.listSize}]`;
    case Type.List:
      return `list<${typeName(t.children[0].type)}>`;
    case Type.Struct:
      return `struct<${t.children.map((f) => `${f.name}: ${typeName(f.type)}`).join(", ")}>`;
    case Type.Dictionary:
      return `dictionary<values=${typeName(t.dictionary)}, indices=${typeName(t.indices)}>`;
    default:
      return `unknown:${t}`;
  }
}

function fieldMetadata(field) {
  return Object.fromEntries(field.metadata ?? []);
}

function childFields(t) {
  switch (t.typeId) {
    case Type.List:
    case Type.FixedSizeList:
    case Type.Struct:
      return t.children;
    default:
      return [];
  }
}

function describeChild(field) {
  const description = {
    name: field.name,
    type: typeName(field.type),
    nullable: field.nullable,
    metadata: fieldMetadata(field),
  };
  const children = childFields(field.type);
  if (children.length > 0) {
    description.children = children.map(describeChild);
  }
  return description;
}

/** The timestamp type of a timestamp or of a list of timestamps, or null for other types. */
function timestampType(t) {
  const type = t.typeId === Type.List ? t.children[0].type : t;
  return type.typeId === Type.Timestamp ? type : null;
}

function hasRawValues(t) {
  const type = timestampType(t);
  return type !== null && (type.unit === TimeUnit.MICROSECOND || type.unit === TimeUnit.NANOSECOND);
}

/**
 * Converts the exact integer of a timestamp (or the integers of a list of timestamps) to epoch milliseconds, rounding towards negative
 * infinity. The vector getters of apache-arrow throw for timestamps that don't fit in a JavaScript number, even though the Arrow data is
 * valid, so timestamps are read from the raw integers.
 */
function toMillis(raw, unit) {
  if (raw === null) {
    return null;
  }
  if (Array.isArray(raw)) {
    return raw.map((v) => toMillis(v, unit));
  }
  if (unit === TimeUnit.SECOND) {
    return raw * 1000n;
  }
  const divisor = { [TimeUnit.MILLISECOND]: 1n, [TimeUnit.MICROSECOND]: 1000n, [TimeUnit.NANOSECOND]: 1000000n }[unit];
  // BigInt division truncates towards zero
  return raw % divisor < 0n ? raw / divisor - 1n : raw / divisor;
}

/** A function that returns the exact integer of the timestamp at an index of some data, as the vector getter loses the sub-millisecond part. */
function timestampReader(data) {
  // A DataView doesn't require the buffer to be aligned
  const view = new DataView(data.values.buffer, data.values.byteOffset, data.values.byteLength);
  return (i) => view.getBigInt64(8 * (data.offset + i), true);
}

/** The exact integers of a column of timestamps, or of lists of timestamps (that can't have nulls). */
function rawTimestamps(vector) {
  const result = [];
  let index = 0;
  for (const data of vector.data) {
    const isList = data.type.typeId === Type.List;
    const read = timestampReader(isList ? data.children[0] : data);
    for (let i = 0; i < data.length; i++, index++) {
      // Not vector.get(), which throws for the timestamps that are too large
      if (!vector.isValid(index)) {
        result.push(null);
      } else if (isList) {
        const values = [];
        for (let j = data.valueOffsets[i]; j < data.valueOffsets[i + 1]; j++) {
          values.push(read(j));
        }
        result.push(values);
      } else {
        result.push(read(i));
      }
    }
  }
  return result;
}

/** Checks that offsets are non-decreasing and within the buffer or child they index. */
function checkOffsets(offsets, length, limit, path) {
  // Past the end of a buffer, reads return undefined and every comparison below is false: a short buffer must not pass
  if (length > 0 && offsets.length < length + 1) {
    throw new Error(`Invalid column ${path}: ${offsets.length} offsets for ${length} values, expected ${length + 1}`);
  }
  for (let i = 0; i < length; i++) {
    if (offsets[i] > offsets[i + 1]) {
      throw new Error(`Invalid column ${path}: offsets are decreasing at ${i}`);
    }
  }
  if (offsets[0] < 0 || offsets[length] > limit) {
    throw new Error(`Invalid column ${path}: offsets [${offsets[0]}, ${offsets[length]}] are out of range [0, ${limit}]`);
  }
}

/** apache-arrow trusts what it reads: check that the lengths and offsets of a column, and of its children, are consistent. */
function validate(data, path) {
  switch (data.type.typeId) {
    case Type.Utf8:
    case Type.Binary:
      checkOffsets(data.valueOffsets, data.length, data.values.length, path);
      break;
    case Type.List:
      checkOffsets(data.valueOffsets, data.length, data.children[0].length, path);
      break;
    case Type.Struct:
      for (const child of data.children) {
        if (child.length !== data.length) {
          throw new Error(`Invalid column ${path}: a child has ${child.length} values for ${data.length} rows`);
        }
      }
      break;
    default:
      break;
  }
  data.children.forEach((child, i) => validate(child, `${path}.${data.type.children[i].name}`));
}

/**
 * Applies the type-dependent conventions to a (possibly nested) value. apache-arrow returns timestamps as
 * (possibly fractional) epoch milliseconds whatever their unit, and dates as epoch milliseconds.
 */
function normalize(value, type) {
  if (value === null || value === undefined) {
    return null;
  }
  switch (type.typeId) {
    case Type.Timestamp:
      return Math.floor(Number(value));
    case Type.List:
    case Type.FixedSizeList:
      return Array.from(value, (v) => normalize(v, type.children[0].type));
    case Type.Struct:
      return Object.fromEntries(type.children.map((f) => [f.name, normalize(value[f.name], f.type)]));
    case Type.Dictionary:
      return normalize(value, type.dictionary);
    default:
      return value;
  }
}

/** JSON.stringify replacer: applies the value conventions to every (possibly nested) value. */
function toJson(_key, value) {
  if (typeof value === "bigint") {
    return value >= -(2n ** 53n - 1n) && value <= 2n ** 53n - 1n ? Number(value) : value.toString();
  }
  if (typeof value === "number") {
    if (Number.isNaN(value)) return "NaN";
    if (!Number.isFinite(value)) return value > 0 ? "Infinity" : "-Infinity";
    return value;
  }
  if (value instanceof Uint8Array) {
    return { base64: Buffer.from(value).toString("base64") };
  }
  return value;
}

/** Whether a field, or the elements of a list field, are GeoArrow WKB geometries. */
function isWkb(field) {
  if (fieldMetadata(field)["ARROW:extension:name"] === "geoarrow.wkb") {
    return true;
  }
  return field.type.typeId === Type.List && isWkb(field.type.children[0]);
}

/** The geometries of values that are WKB (as Uint8Array), or lists of them, as parsed by wkx. */
function geojson(values) {
  if (values === null) {
    return null;
  }
  if (Array.isArray(values)) {
    return values.map(geojson);
  }
  return wkx.Geometry.parse(Buffer.from(values)).toGeoJSON();
}

function requestHeaders(hasBody) {
  const headers = { accept: "application/vnd.apache.arrow.stream" };
  if (hasBody) {
    headers["content-type"] = "application/json";
  }
  for (const line of (process.env.ARROW_HEADERS ?? "").split("\n")) {
    const colon = line.indexOf(":");
    if (colon > 0) {
      headers[line.slice(0, colon).trim().toLowerCase()] = line.slice(colon + 1).trim();
    }
  }
  return headers;
}

async function main() {
  const abortAfter = Number(process.env.ARROW_ABORT_AFTER ?? 0);
  const controller = new AbortController();
  // fetch decompresses responses itself
  const response = await fetch(process.env.ARROW_URL, {
    method: process.env.ARROW_METHOD ?? "POST",
    headers: requestHeaders(process.env.ARROW_BODY !== undefined),
    body: process.env.ARROW_BODY,
    signal: controller.signal,
  });
  if (!response.ok) {
    throw new Error(`HTTP ${response.status}: ${await response.text()}`);
  }

  const reader = await RecordBatchReader.from(response);
  await reader.open();
  const schema = reader.schema;
  const batches = [];
  const values = schema.fields.map(() => []);
  const rawValues = schema.fields.map(() => []);
  const nullCounts = schema.fields.map(() => 0);
  let aborted = false;
  for await (const batch of reader) {
    batches.push(batch.numRows);
    for (let i = 0; i < schema.fields.length; i++) {
      const vector = batch.getChildAt(i);
      validate(vector.data[0], schema.fields[i].name);
      const timestamps = timestampType(schema.fields[i].type);
      if (timestamps !== null) {
        const raw = rawTimestamps(vector);
        values[i].push(...raw.map((v) => toMillis(v, timestamps.unit)));
        if (hasRawValues(schema.fields[i].type)) {
          rawValues[i].push(...raw);
        }
      } else {
        for (const v of vector) {
          values[i].push(normalize(v, schema.fields[i].type));
        }
      }
      nullCounts[i] += vector.nullCount;
    }
    if (abortAfter > 0 && batches.length >= abortAfter) {
      aborted = true;
      break;
    }
  }

  const columns = schema.fields.map((field, i) => {
    const column = {
      name: field.name,
      type: typeName(field.type),
      nullable: field.nullable,
      nullCount: nullCounts[i],
      metadata: fieldMetadata(field),
      values: values[i],
    };
    const children = childFields(field.type);
    if (children.length > 0) {
      column.children = children.map(describeChild);
    }
    if (hasRawValues(field.type)) {
      column.rawValues = rawValues[i];
    }
    if (isWkb(field)) {
      column.geojson = geojson(values[i]);
    }
    return column;
  });
  const output = {
    contentType: response.headers.get("content-type"),
    contentEncoding: response.headers.get("content-encoding"),
    batches,
    columns,
  };
  if (aborted) {
    output.aborted = true;
  }
  const json = JSON.stringify(output, toJson);
  if (aborted) {
    // Once the output is written, close the connection, which is still open, and exit without waiting for what the server was
    // going to send
    process.stdout.write(json, () => {
      controller.abort();
      process.exit(0);
    });
  } else {
    process.stdout.write(json);
  }
}

main().catch((e) => {
  console.error(e?.stack ?? String(e));
  process.exit(1);
});
