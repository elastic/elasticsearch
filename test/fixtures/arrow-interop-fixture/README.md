# Arrow interoperability fixture

Runs the official Apache Arrow libraries of other languages, `pyarrow` (Python) and `apache-arrow`
(Node.js), against a running Elasticsearch node, to check that the Arrow output of ES|QL
(`POST /_query?format=arrow`) can be fetched over HTTP and decoded by real-world clients, and not only by
Arrow Java.

Besides the Arrow libraries, the clients have a WKB library of their own language (`shapely` and `wkx`), that parses the
geometries of the geographic columns, to check that what Elasticsearch writes is accepted by libraries that
consumers of this data use.

The fixture only fetches and decodes. It does not judge what it decoded: each client prints a JSON description
of what it read, and the test that uses the fixture asserts on it. The expected values live in Java only.

The tests that use it are in `x-pack/plugin/esql/qa/server/arrow-interop`.

## How it works

```
 Java test                                  Docker container (one per language, started once per test class)
 ---------                                  ------------------------------------------------------------
 ArrowInteropContainer(language), a rule      builds the image from docker/<language>/Dockerfile and
                                             starts the container, which idles

 client.fetch(url, jsonBody)  ------------>  docker exec: fetch_arrow.py / fetch_arrow.mjs, which
                                               1. POSTs ARROW_BODY to ARROW_URL
                                                  (Accept: application/vnd.apache.arrow.stream)
                                               2. reads the response stream with the Arrow library
                                               3. prints a JSON description on stdout
 parses the JSON, asserts on it <---------   exits (non-zero + message on stderr if anything failed)
```

```java
private static final ArrowInteropContainer pythonClient = new ArrowInteropContainer(Language.PYTHON);

// The cluster starts first, then its port is exposed to the containers, which are started last
@ClassRule
public static TestRule rules = RuleChain.outerRule(cluster)
    .around(new ExternalResource() {
        @Override
        protected void before() {
            ArrowInteropContainer.exposeHostPort(port);
        }
    })
    .around(pythonClient);

String url = "http://" + ArrowInteropContainer.HOST_ADDRESS + ":" + port + "/_query?format=arrow";
String json = pythonClient.fetch(url, "{\"query\": \"FROM my-index | LIMIT 10\"}");
```

* The container is a JUnit rule (put it after the cluster and the port exposure in a `RuleChain`): it is started (and its image built) once for the test class, and stopped at
  the end. Each `fetch` only runs the client in it.
* `fetch` returns what the client printed on stdout. If the client fails (HTTP error, malformed stream, ...)
  it throws an `AssertionError` whose message contains the exit code and the client's stderr. A client that
  doesn't terminate within two minutes is killed and reported the same way.
* The request is made by the client itself, not by Java, so that the HTTP part (content negotiation, chunked
  streaming of the response) is also exercised from the client's side.
* The client gets its inputs from environment variables: `ARROW_URL` and `ARROW_BODY` (the JSON request
  body, which also allows setting things like `pragma`). Optional ones are set by `fetch(url, body, headers, abortAfterBatches)`,
  and by `fetch(method, url, body, headers, abortAfterBatches)`: `ARROW_METHOD` (an HTTP method other than `POST`, such as
  `GET`, which then has no body and no `Content-Type`), `ARROW_HEADERS` (request headers, one `Name: value` per line, that replace
  the default `Content-Type` and `Accept` ones, or are added to them), and `ARROW_ABORT_AFTER` (a number of batches, after which
  the client closes the connection instead of reading the whole response, and prints what it has read).

### Requirements on the test

* **Docker** must be available. If not, the test class is skipped through a JUnit assumption when the rule starts,
  except on CI where Docker is expected and its absence is a failure (see `DockerAvailability`).
* The node under test runs on the Docker host, and the container reaches it as `host.testcontainers.internal`
  (`ArrowInteropContainer.HOST_ADDRESS`). The test must call `ArrowInteropContainer.exposeHostPort(port)` once the node
  is started and *before* the containers start (e.g. with a `RuleChain`): Testcontainers then relays the port, so
  the node can keep listening on the loopback interface only. This needs the `testcontainers/sshd` image.
  `exposeHostPort` waits, for at most a minute, until the relay accepts connections: Docker accepts connections to
  the relay's `sshd` before it runs, so Testcontainers' first attempt to connect can fail intermittently, which it doesn't retry.
  Failed attempts are logged as warnings, and each starts a relay container that is removed when the JVM exits.
* Network access to Docker Hub, PyPI and the npm registry is needed to build the images, unless they are
  already in the Docker image store (see below).

### Images

The images are built locally from `src/main/resources/docker/<language>/` and are not published.

The fixture applies `elasticsearch.docker-image-cache` and overrides `CacheableTestFixture.cache()`, so that
building CI agent images builds both images and leaves them in the Docker image store. The tests rebuild the
images, which then only reuses cached layers. Changing a Dockerfile or a dependency version invalidates the
affected layers until the agent images are rebuilt, so the first CI run after such a change needs network access.

## Output of the clients

Both clients print a single JSON document on stdout, **identical for the same Arrow stream**, so that tests need
a single table of expected values for all languages:

```json
{
  "contentType": "application/vnd.apache.arrow.stream",
  "contentEncoding": null,
  "batches": [2, 1],
  "columns": [
    {
      "name": "i",
      "type": "int32",
      "nullable": true,
      "nullCount": 0,
      "metadata": { "elastic:type": "integer" },
      "values": [1, 2, 3]
    },
    {
      "name": "ip",
      "type": "binary",
      "nullable": true,
      "nullCount": 1,
      "metadata": { "elastic:type": "ip" },
      "values": [{ "base64": "wKgAAQ==" }, null, { "base64": "IAENuAAAAAAAAQAAAAAAAQ==" }]
    }
  ]
}
```

(`batches` is illustrative here: how a result is split in batches depends on how ES|QL splits it in pages.)

| Field                | Description |
|----------------------|-------------|
| `contentType`        | The `Content-Type` of the response, as the client got it (`null` if absent). |
| `contentEncoding`    | The `Content-Encoding` of the response (`null` if absent, e.g. when the client didn't ask for compression). The clients decompress the stream themselves (`gzip` and `deflate` are supported), as real clients do. |
| `aborted`            | Only if the client closed the connection because of `ARROW_ABORT_AFTER`: `true`. `batches` and `columns` only have what was read before. |
| `batches`            | Number of rows of each record batch of the stream, in order. Its length is the number of batches, and its sum is the total number of rows. An empty result still has its `columns`, with empty `values`. |
| `columns`            | One entry per field of the schema, in order. Duplicate names are possible, so this is an array and not an object. |
| `columns[].name`     | Name of the field. |
| `columns[].type`     | Arrow type of the field, see [Type names](#type-names). |
| `columns[].nullable` | Whether the field is nullable. |
| `columns[].nullCount` | Number of nulls that the stream *declares* for the field, summed over the batches. It is what the stream claims, not what the client counted: tests compare it to the nulls found in `values`. |
| `columns[].metadata` | Custom metadata of the field (`{}` if none), as a string to string object. Includes `elastic:type`, the exact ES|QL type, and for extension types the `ARROW:extension:name` and `ARROW:extension:metadata` keys. |
| `columns[].values`   | The values of the field for all rows of all batches, concatenated. A null is `null`. |
| `columns[].children` | Only for nested types (lists and structs): the child fields, each with `name`, `type`, `nullable`, `metadata`, and its own `children` if it is nested. It shows what `type` doesn't: whether the children are nullable (the element of a list is not), and their metadata. The element of a list is named `$data$`. |
| `columns[].geojson`  | Only for geometries (the `geoarrow.wkb` extension type, or a list of it): the geometries as parsed from the WKB by `shapely` or `wkx`, as GeoJSON geometries (`{"type", "coordinates"}`, or `{"type", "geometries"}` for collections), in the same nesting as `values` (a list for a list column, `null` for a null). Coordinates are numbers normalized like floating point values. |
| `columns[].rawValues` | Only for timestamps, or lists of timestamps, of microsecond or nanosecond unit: the exact integers of that unit (as strings when outside of the safe integer range), as `values` is truncated to milliseconds. |

Lists are JSON arrays, structs are JSON objects keyed by field name, and dictionary-encoded values are
decoded.

If the request or the decoding fails, nothing is printed on stdout: the client prints the error on stderr and
exits with a non-zero code.

Decoding includes a validation of every batch, as Arrow libraries trust what they read. `pyarrow` runs its full validation
(`validate(full=True)`: offsets, UTF-8, child lengths). `apache-arrow` has none, so the JavaScript client checks that offsets
are non-decreasing and within their buffer or child, and that struct children have as many values as their parent. It doesn't check UTF-8.

### Normalization

The two libraries represent some things differently. To print the same JSON, the scripts normalize:

| Subject | Rule |
|---------|------|
| Type names | Always [pyarrow's names](#type-names). |
| Timestamps and dates | Epoch milliseconds (an integer), whatever the unit of the Arrow type (`date32` is converted from days). Sub-millisecond precision is rounded down to the millisecond. The type name still shows the original unit. |
| Large integers | `int64` and `uint64` values outside of `-(2^53-1)..2^53-1`, which JavaScript can't represent exactly, are strings (e.g. `"1152921504606846976"`). Others are numbers. This includes the epoch milliseconds of timestamps: `apache-arrow` throws when it reads one that is too large, so the Node.js client reads them from the raw integers. |
| Floating point | Values that are whole numbers are printed without a decimal part (`1`, not `1.0`), as JavaScript doesn't distinguish them. `NaN`, `Infinity` and `-Infinity` are the strings `"NaN"`, `"Infinity"` and `"-Infinity"`, as JSON has no such numbers. |
| Binary | `{ "base64": "..." }`, with standard base64 and padding. |
| Decimals | Only the type name is normalized (`decimal128(p, s)`). Values are not, and ES|QL doesn't produce them. |

Some limits of the libraries are not hidden by the normalization: `apache-arrow` decodes strings with a `TextDecoder`, which
drops a byte order mark (U+FEFF) at the start of a string, so the Node.js client can't return it, while the stream has it.

The normalization is implemented twice, in `fetch_arrow.py` and `fetch_arrow.mjs`, with the same list of rules
in the header of each. **When changing one, change the other**, and check that they still print the same thing.

### Type names

Types are named like pyarrow's string representation, for the types that Elasticsearch produces:

| Arrow type | Name |
|------------|------|
| signed / unsigned integers | `int8` ... `int64`, `uint8` ... `uint64` |
| floating point | `halffloat`, `float`, `double` |
| boolean | `bool` |
| null | `null` |
| UTF-8 string | `string`, `large_string` |
| binary | `binary`, `large_binary`, `fixed_size_binary[<width>]` |
| timestamp | `timestamp[s]`, `timestamp[ms]`, `timestamp[us]`, `timestamp[ns]`, with `, tz=<zone>` inside the brackets if the type has a time zone |
| dates | `date32`, `date64` |
| decimal | `decimal128(<precision>, <scale>)`, `decimal256(...)` |
| list | `list<<item type>>`, e.g. `list<string>` |
| fixed size list | `fixed_size_list<<item type>>[<size>]` |
| struct | `struct<<name>: <type>, ...>`, e.g. `struct<min: double, max: double>` |
| dictionary | `dictionary<values=<type>, indices=<type>>` |
| anything else | `unknown:<name given by the library>`. The two libraries give different names, so a test sees these types and can decide what to do with them. |

Extension types (such as `geoarrow.wkb`) are not interpreted: libraries that don't know them read the storage
type (e.g. `binary`), and the extension is visible in the field's `metadata`.

## Data libraries: tried, not kept

Loading the response in the libraries that people analyze Arrow data with (`pandas`, `polars`, `DuckDB`) was tried, and is not
part of the fixture. It was a third image, with a script that loaded the stream in each library (`polars` has its own Arrow reader,
`pandas` and `DuckDB` go through `pyarrow`) and printed their values, normalized for their conventions for nulls, timestamps and lists.
Their values were the ones expected, for a result in one batch and in several, so it found nothing.

It was not kept because of its size: the image was about 950 MB, against about 540 MB for the Python client and 370 MB for the Node.js
one, which CI would have to cache for a check that adds little. Two of the three libraries read the stream with `pyarrow`, which the
Python client already checks, and what they add is their conversions of the values, such as `pandas` having integers with nulls as
floats. If those conversions become a concern, a third image like this one is where they would go.

## Adding a language

1. Add `docker/<language>/` with a `Dockerfile` and a script that follows the contract above.
2. Add the language to `ArrowInteropContainer.Language`, with the files of its Docker context and the command that
   runs its client.
3. In `ArrowInteropIT`, add a `@ClassRule` container for it, and add it to `clients()`. Every scenario is then run
   with it.
4. Check that the new client prints the same JSON as the existing ones for the same query.
