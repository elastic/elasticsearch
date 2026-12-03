# ES|QL Lance data source

This snapshot-build module scans scalar columns from a registered Lance table. The reader resolves one committed mainline manifest per query, then reads the selected columns from its fragments through the configured Elasticsearch storage provider. Its only additional runtime dependency is protobuf-java.

## Register and query a table

For a local data source, enable ES|QL data federation and include the table's parent directory in `path.repo` and `esql.external.local_allowed_paths`. The example uses a directory URI with a trailing slash.

```http
PUT /_query/data_source/lance_local
{
  "type": "local"
}

PUT /_query/dataset/embeddings
{
  "data_source": "lance_local",
  "resource": "file:///path/to/sample.lance/",
  "settings": { "format": "lance" }
}

POST /_query
{
  "query": "FROM embeddings | WHERE id >= 14 | KEEP model, id | SORT id"
}
```

Set the dataset setting `lance_version` to a positive integer to pin a version across queries. Omitting it selects the latest committed version at query planning time. The reader handles both regular and inverted mainline manifest names.

## Read coverage

- Lance storage 2.0, 2.1 and 2.2 have fixtures from official writers. Supported scalar types are Boolean, signed 32- and 64-bit integers, 32- and 64-bit floats, and UTF-8 strings. Both float types map to ES|QL `double`.
- Projection reads only the required columns. Tables may contain unselected vector columns. ES|QL evaluates scalar `WHERE` filters after decoding. A row-count-only scan uses the verified manifest's fragment row counts.
- Physical encoding matters. The reader handles plain scalar pages and the tested flat and constant structural layouts. A writer may select an unsupported encoding for a supported logical type. Examples from PyLance 15.0.0 include inline bit-packing for sequential integers and dictionary encoding for repeated strings.
- Deletion files, overlays, multiple data files in one fragment, external bases, unrecognized reader feature flags, nested or vector projections, and vector search are outside the supported subset. The scan fails explicitly for features that would change row visibility or value decoding.

## Tests

```sh
./gradlew :x-pack:plugin:esql-datasource-lance:test :x-pack:plugin:esql-datasource-lance:qa:javaRestTest
```

The tests use checked-in Lance datasets. The fixture generator records the writer versions and the values used for the Java assertions in `src/test/generate_fixtures.py`. Running the scan and tests requires no Lance native library.
