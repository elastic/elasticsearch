/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.EnumSerializationTestUtils;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.WidenedColumn;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.datasetColumn;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.elementOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

public class SchemaReconciliationTests extends ESTestCase {

    // === schemaWiden() tests ===

    public void testSchemaWidenSameType() {
        for (DataType type : List.of(
            DataType.INTEGER,
            DataType.LONG,
            DataType.DOUBLE,
            DataType.BOOLEAN,
            DataType.KEYWORD,
            DataType.DATETIME,
            DataType.DATE_NANOS
        )) {
            assertThat(SchemaReconciliation.schemaWiden(type, type), equalTo(type));
        }
    }

    public void testSchemaWidenIntegerToLong() {
        assertThat(SchemaReconciliation.schemaWiden(DataType.INTEGER, DataType.LONG), equalTo(DataType.LONG));
    }

    public void testSchemaWidenIntegerToDouble() {
        assertThat(SchemaReconciliation.schemaWiden(DataType.INTEGER, DataType.DOUBLE), equalTo(DataType.DOUBLE));
    }

    public void testSchemaWidenDatetimeToDateNanos() {
        assertThat(SchemaReconciliation.schemaWiden(DataType.DATETIME, DataType.DATE_NANOS), equalTo(DataType.DATE_NANOS));
    }

    public void testSchemaWidenIsCommutative() {
        assertThat(SchemaReconciliation.schemaWiden(DataType.LONG, DataType.INTEGER), equalTo(DataType.LONG));
        assertThat(SchemaReconciliation.schemaWiden(DataType.DOUBLE, DataType.INTEGER), equalTo(DataType.DOUBLE));
        assertThat(SchemaReconciliation.schemaWiden(DataType.DATE_NANOS, DataType.DATETIME), equalTo(DataType.DATE_NANOS));
    }

    public void testSchemaWidenLongToDoubleRejected() {
        assertThat(SchemaReconciliation.schemaWiden(DataType.LONG, DataType.DOUBLE), nullValue());
    }

    public void testSchemaWidenUnsignedLongRejected() {
        assertThat(SchemaReconciliation.schemaWiden(DataType.UNSIGNED_LONG, DataType.INTEGER), nullValue());
        assertThat(SchemaReconciliation.schemaWiden(DataType.UNSIGNED_LONG, DataType.LONG), nullValue());
        assertThat(SchemaReconciliation.schemaWiden(DataType.UNSIGNED_LONG, DataType.DOUBLE), nullValue());
    }

    public void testSchemaWidenIncompatibleTypes() {
        assertThat(SchemaReconciliation.schemaWiden(DataType.INTEGER, DataType.KEYWORD), nullValue());
        assertThat(SchemaReconciliation.schemaWiden(DataType.KEYWORD, DataType.BOOLEAN), nullValue());
        assertThat(SchemaReconciliation.schemaWiden(DataType.LONG, DataType.KEYWORD), nullValue());
        assertThat(SchemaReconciliation.schemaWiden(DataType.DOUBLE, DataType.KEYWORD), nullValue());
    }

    // === STRICT reconciliation tests ===

    public void testStrictMatchingSchemas() {
        List<DatasetField> schema = List.of(attr("id", DataType.INTEGER), attr("name", DataType.KEYWORD));
        StoragePath f1 = path("s3://b/f1.parquet");
        StoragePath f2 = path("s3://b/f2.parquet");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema), f2, meta(schema));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileStrict(f1, metadata);

        assertThat(result.unifiedSchema().size(), equalTo(2));
        assertThat(result.unifiedSchema().get(0).name(), equalTo("id"));
        assertThat(result.unifiedSchema().get(1).name(), equalTo("name"));
        assertThat(result.perFileInfo().size(), equalTo(2));

        ColumnMapping mapping = result.perFileInfo().get(f1).mapping();
        assertThat(mapping, notNullValue());
        assertTrue(mapping.isIdentity());
    }

    public void testStrictColumnCountMismatch() {
        List<DatasetField> schema1 = List.of(attr("id", DataType.INTEGER), attr("name", DataType.KEYWORD));
        List<DatasetField> schema2 = List.of(attr("id", DataType.INTEGER));

        StoragePath f1 = path("s3://b/f1.parquet");
        StoragePath f2 = path("s3://b/f2.parquet");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1), f2, meta(schema2));

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> SchemaReconciliation.reconcileStrict(f1, metadata));
        assertEquals(
            "[f2.parquet] has [1] columns, [f1.parquet] has [2]; set [schema_resolution] to [union_by_name] to merge schemas",
            e.getMessage()
        );
    }

    /**
     * Files are named below the directory they share, so the bucket and dataset prefix stay out of the message. Files
     * that share no bucket have no such directory, and a path below the scheme would name the buckets.
     */
    public void testStrictMismatchNamesFilesBelowTheirCommonDirectoryOnly() {
        List<DatasetField> schema1 = List.of(attr("id", DataType.INTEGER), attr("name", DataType.KEYWORD));
        List<DatasetField> schema2 = List.of(attr("id", DataType.INTEGER));

        StoragePath p1 = path("s3://secret-bucket/warehouse/logs/day=1/part-0.parquet");
        StoragePath p2 = path("s3://secret-bucket/warehouse/logs/day=2/part-0.parquet");
        IllegalArgumentException partitioned = expectThrows(
            IllegalArgumentException.class,
            () -> SchemaReconciliation.reconcileStrict(p1, orderedMap(p1, meta(schema1), p2, meta(schema2)))
        );
        assertThat(partitioned.getMessage(), containsString("[day=2/part-0.parquet] has [1] columns, [day=1/part-0.parquet] has [2]"));
        assertThat(partitioned.getMessage(), not(containsString("warehouse")));

        StoragePath b1 = path("s3://secret-one/data/f1.parquet");
        StoragePath b2 = path("s3://secret-two/data/f2.parquet");
        IllegalArgumentException acrossBuckets = expectThrows(
            IllegalArgumentException.class,
            () -> SchemaReconciliation.reconcileStrict(b1, orderedMap(b1, meta(schema1), b2, meta(schema2)))
        );
        assertThat(acrossBuckets.getMessage(), containsString("[f2.parquet] has [1] columns, [f1.parquet] has [2]"));
        assertThat(acrossBuckets.getMessage(), not(containsString("secret")));
    }

    public void testStrictTypeMismatch() {
        List<DatasetField> schema1 = List.of(attr("salary", DataType.INTEGER));
        List<DatasetField> schema2 = List.of(attr("salary", DataType.LONG));

        StoragePath f1 = path("s3://b/f1.parquet");
        StoragePath f2 = path("s3://b/f2.parquet");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1), f2, meta(schema2));

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> SchemaReconciliation.reconcileStrict(f1, metadata));
        assertEquals(
            "[f2.parquet]: column [salary] is [long], in [f1.parquet] it is [integer]; "
                + "set [schema_resolution] to [union_by_name] to merge schemas",
            e.getMessage()
        );
    }

    /**
     * Pin the STRICT contract for the exact INTEGER-vs-KEYWORD pair that UBN now widens to KEYWORD:
     * if a future refactor accidentally routes STRICT through the widening path (or drops the
     * incompatibility check), this guards the user contract that STRICT is still the escape hatch
     * to fail-fast on type drift.
     */
    public void testStrictIntegerVsKeywordStillRejected() {
        List<DatasetField> schema1 = List.of(attr("col", DataType.INTEGER));
        List<DatasetField> schema2 = List.of(attr("col", DataType.KEYWORD));

        StoragePath f1 = path("s3://b/f1.csv");
        StoragePath f2 = path("s3://b/f2.csv");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1), f2, meta(schema2));

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> SchemaReconciliation.reconcileStrict(f1, metadata));
        assertThat(e.getMessage(), containsString("col"));
        assertThat(e.getMessage(), containsString("integer"));
        assertThat(e.getMessage(), containsString("keyword"));
        // STRICT must not emit the UBN widening warning either.
        assertNoResponseWarnings();
    }

    public void testStrictNameMismatch() {
        List<DatasetField> schema1 = List.of(attr("id", DataType.INTEGER));
        List<DatasetField> schema2 = List.of(attr("key", DataType.INTEGER));

        StoragePath f1 = path("s3://b/f1.parquet");
        StoragePath f2 = path("s3://b/f2.parquet");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1), f2, meta(schema2));

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> SchemaReconciliation.reconcileStrict(f1, metadata));
        assertThat(e.getMessage(), containsString("[key]"));
        assertThat(e.getMessage(), containsString("[id]"));
    }

    public void testStrictNullabilityTolerated() {
        List<DatasetField> schema1 = List.of(attrNullable("id", DataType.INTEGER, Nullability.TRUE));
        List<DatasetField> schema2 = List.of(attrNullable("id", DataType.INTEGER, Nullability.FALSE));

        StoragePath f1 = path("s3://b/f1.parquet");
        StoragePath f2 = path("s3://b/f2.parquet");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1), f2, meta(schema2));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileStrict(f1, metadata);
        assertThat(result.unifiedSchema().size(), equalTo(1));
    }

    public void testStrictNdJsonPermutedColumnsMappedByName() {
        List<DatasetField> dense = List.of(
            attr("ts", DataType.DATETIME),
            attr("error_code", DataType.INTEGER),
            attr("level", DataType.KEYWORD)
        );
        List<DatasetField> sparse = List.of(
            attr("ts", DataType.DATETIME),
            attr("level", DataType.KEYWORD),
            attr("error_code", DataType.INTEGER)
        );
        StoragePath f1 = path("s3://logs/day=1/app.ndjson");
        StoragePath f2 = path("s3://logs/day=2/app.ndjson");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(dense, "ndjson"), f2, meta(sparse, "ndjson"));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileStrict(f1, metadata);

        assertThat(result.unifiedSchema().attributes(), equalTo(dense));
        assertThat(result.perFileInfo().get(f1).mapping(), equalTo(new ColumnMapping(new int[] { 0, 1, 2 }, null)));
        assertThat(result.perFileInfo().get(f2).mapping(), equalTo(new ColumnMapping(new int[] { 0, 2, 1 }, null)));
    }

    public void testStrictNdJsonTypeMismatchRejectedByName() {
        List<DatasetField> dense = List.of(
            attr("ts", DataType.DATETIME),
            attr("error_code", DataType.INTEGER),
            attr("level", DataType.KEYWORD)
        );
        List<DatasetField> sparse = List.of(
            attr("level", DataType.KEYWORD),
            attr("ts", DataType.DATETIME),
            attr("error_code", DataType.LONG)
        );
        StoragePath f1 = path("s3://logs/day=1/app.ndjson");
        StoragePath f2 = path("s3://logs/day=2/app.ndjson");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(dense, "ndjson"), f2, meta(sparse, "ndjson"));
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> SchemaReconciliation.reconcileStrict(f1, metadata));

        assertThat(e.getMessage(), containsString("column [error_code]"));
        assertThat(e.getMessage(), containsString("long"));
        assertThat(e.getMessage(), containsString("integer"));
    }

    public void testStrictNdJsonDifferentNameSetRejected() {
        List<DatasetField> schema1 = List.of(attr("id", DataType.INTEGER), attr("level", DataType.KEYWORD));
        List<DatasetField> schema2 = List.of(attr("id", DataType.INTEGER), attr("message", DataType.KEYWORD));
        StoragePath f1 = path("s3://logs/day=1/app.ndjson");
        StoragePath f2 = path("s3://logs/day=2/app.ndjson");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1, "ndjson"), f2, meta(schema2, "ndjson"));
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> SchemaReconciliation.reconcileStrict(f1, metadata));

        assertEquals(
            "[day=2/app.ndjson] has no column [level], which [day=1/app.ndjson] has; "
                + "set [schema_resolution] to [union_by_name] to merge schemas",
            e.getMessage()
        );
    }

    public void testStrictNdJsonColumnCountMismatchRejected() {
        List<DatasetField> schema1 = List.of(attr("id", DataType.INTEGER), attr("level", DataType.KEYWORD));
        List<DatasetField> schema2 = List.of(attr("id", DataType.INTEGER));
        StoragePath f1 = path("s3://logs/day=1/app.ndjson");
        StoragePath f2 = path("s3://logs/day=2/app.ndjson");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1, "ndjson"), f2, meta(schema2, "ndjson"));
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> SchemaReconciliation.reconcileStrict(f1, metadata));

        assertThat(e.getMessage(), containsString("[day=2/app.ndjson] has [1] columns, [day=1/app.ndjson] has [2]"));
    }

    public void testStrictOrderedFormatRejectsPermutedColumns() {
        List<DatasetField> schema1 = List.of(attr("id", DataType.INTEGER), attr("level", DataType.KEYWORD));
        List<DatasetField> schema2 = List.of(attr("level", DataType.KEYWORD), attr("id", DataType.INTEGER));
        StoragePath f1 = path("s3://logs/day=1/app.csv");
        StoragePath f2 = path("s3://logs/day=2/app.csv");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1, "csv"), f2, meta(schema2, "csv"));
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> SchemaReconciliation.reconcileStrict(f1, metadata));

        assertEquals(
            "[day=2/app.csv]: column 0 is [level], in [day=1/app.csv] it is [id]; "
                + "set [schema_resolution] to [union_by_name] to merge schemas",
            e.getMessage()
        );
    }

    // === UNION_BY_NAME reconciliation tests ===

    public void testUnionByNameIdenticalSchemas() {
        List<DatasetField> schema = List.of(attr("id", DataType.INTEGER), attr("name", DataType.KEYWORD));
        StoragePath f1 = path("s3://b/f1.parquet");
        StoragePath f2 = path("s3://b/f2.parquet");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema), f2, meta(schema));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING);

        assertThat(result.unifiedSchema().size(), equalTo(2));
        assertThat(result.unifiedSchema().get(0).name(), equalTo("id"));
        assertThat(result.unifiedSchema().get(1).name(), equalTo("name"));
    }

    /**
     * Each file is under a cap of 3 columns, but their distinct names merge into 4: the per-file cap in the readers
     * does not see it, so the merge must refuse.
     */
    public void testUnionByNameRefusesMergedSchemaOverCap() {
        StoragePath f1 = path("s3://b/f1.parquet");
        StoragePath f2 = path("s3://b/f2.parquet");
        Map<StoragePath, SourceMetadata> metadata = orderedMap(
            f1,
            meta(List.of(attr("a", DataType.INTEGER), attr("b", DataType.INTEGER))),
            f2,
            meta(List.of(attr("c", DataType.INTEGER), attr("d", DataType.INTEGER)))
        );

        ExternalClientException e = expectThrows(
            ExternalClientException.class,
            () -> SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING, new SchemaInterner(null, 0), 3)
        );
        assertThat(e.getMessage(), containsString("more than [3] fields"));
        assertThat(e.getMessage(), containsString("raise [esql.external.schema_max_fields]"));
        assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
        // At the cap the merge still succeeds.
        assertThat(
            SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING, new SchemaInterner(null, 0), 4)
                .unifiedSchema()
                .size(),
            equalTo(4)
        );
    }

    /** At the ceiling raising the cap is refused too, so the refusal points at declaring the columns instead. */
    public void testUnionByNameOverCeilingSuggestsDeclaringColumns() {
        int ceiling = ExternalSourceSettings.MAX_SCHEMA_MAX_FIELDS;
        List<DatasetField> wide = new ArrayList<>(ceiling);
        for (int i = 0; i < ceiling; i++) {
            wide.add(attr("c" + i, DataType.INTEGER));
        }
        Map<StoragePath, SourceMetadata> metadata = orderedMap(
            path("s3://b/f1.parquet"),
            meta(wide),
            path("s3://b/f2.parquet"),
            meta(List.of(attr("extra", DataType.INTEGER)))
        );
        ExternalClientException e = expectThrows(
            ExternalClientException.class,
            () -> SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING, new SchemaInterner(null, 0), ceiling)
        );
        assertThat(e.getMessage(), containsString("dynamic: false"));
        assertThat(e.getMessage(), not(containsString("raise")));
    }

    public void testUnionByNameAddedColumn() {
        List<DatasetField> schema1 = List.of(attr("id", DataType.INTEGER), attr("name", DataType.KEYWORD));
        List<DatasetField> schema2 = List.of(attr("id", DataType.INTEGER), attr("name", DataType.KEYWORD), attr("bonus", DataType.DOUBLE));

        StoragePath f1 = path("s3://b/f1.parquet");
        StoragePath f2 = path("s3://b/f2.parquet");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1), f2, meta(schema2));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING);

        assertThat(result.unifiedSchema().size(), equalTo(3));
        assertThat(result.unifiedSchema().get(2).name(), equalTo("bonus"));
        assertThat(result.unifiedSchema().get(2).nullable(), equalTo(true));

        ColumnMapping mapping1 = result.perFileInfo().get(f1).mapping();
        assertThat(mapping1, notNullValue());
        assertThat(mapping1.localIndex(2), equalTo(-1));

        ColumnMapping mapping2 = result.perFileInfo().get(f2).mapping();
        assertThat(mapping2, notNullValue());
        assertThat(mapping2.localIndex(2), equalTo(2));
    }

    public void testUnionByNameRemovedColumn() {
        List<DatasetField> schema1 = List.of(attr("id", DataType.INTEGER), attr("name", DataType.KEYWORD), attr("dept", DataType.KEYWORD));
        List<DatasetField> schema2 = List.of(attr("id", DataType.INTEGER), attr("name", DataType.KEYWORD));

        StoragePath f1 = path("s3://b/f1.parquet");
        StoragePath f2 = path("s3://b/f2.parquet");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1), f2, meta(schema2));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING);

        assertThat(result.unifiedSchema().size(), equalTo(3));

        ColumnMapping mapping1 = result.perFileInfo().get(f1).mapping();
        assertTrue(mapping1.isIdentity());

        ColumnMapping mapping2 = result.perFileInfo().get(f2).mapping();
        assertThat(mapping2.localIndex(2), equalTo(-1));
    }

    public void testUnionByNameTypeWideningIntToLong() {
        List<DatasetField> schema1 = List.of(attr("id", DataType.INTEGER));
        List<DatasetField> schema2 = List.of(attr("id", DataType.LONG));

        StoragePath f1 = path("s3://b/f1.parquet");
        StoragePath f2 = path("s3://b/f2.parquet");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1), f2, meta(schema2));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING);

        assertThat(result.unifiedSchema().get(0).dataType(), equalTo(DataType.LONG));

        ColumnMapping mapping1 = result.perFileInfo().get(f1).mapping();
        assertThat(mapping1, equalTo(new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.LONG })));
    }

    public void testUnionByNameTypeWideningIntToDouble() {
        List<DatasetField> schema1 = List.of(attr("val", DataType.INTEGER));
        List<DatasetField> schema2 = List.of(attr("val", DataType.DOUBLE));

        StoragePath f1 = path("s3://b/f1.parquet");
        StoragePath f2 = path("s3://b/f2.parquet");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1), f2, meta(schema2));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING);

        assertThat(result.unifiedSchema().get(0).dataType(), equalTo(DataType.DOUBLE));

        ColumnMapping mapping1 = result.perFileInfo().get(f1).mapping();
        assertThat(mapping1, equalTo(new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.DOUBLE })));

        ColumnMapping mapping2 = result.perFileInfo().get(f2).mapping();
        assertThat(mapping2, equalTo(new ColumnMapping(new int[] { 0 }, null)));
    }

    public void testUnionByNameTypeWideningDatetimeToDateNanos() {
        List<DatasetField> schema1 = List.of(attr("ts", DataType.DATETIME));
        List<DatasetField> schema2 = List.of(attr("ts", DataType.DATE_NANOS));

        StoragePath f1 = path("s3://b/f1.parquet");
        StoragePath f2 = path("s3://b/f2.parquet");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1), f2, meta(schema2));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING);

        assertThat(result.unifiedSchema().get(0).dataType(), equalTo(DataType.DATE_NANOS));

        ColumnMapping mapping1 = result.perFileInfo().get(f1).mapping();
        assertThat(mapping1, equalTo(new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.DATE_NANOS })));

        ColumnMapping mapping2 = result.perFileInfo().get(f2).mapping();
        assertThat(mapping2, equalTo(new ColumnMapping(new int[] { 0 }, null)));
    }

    public void testUnionByNameLongToDoubleWidensToDouble() {
        List<String> warnings = new ArrayList<>();
        // LONG + DOUBLE is a join promotion to DOUBLE. The long file is cast; the double file is
        // already the unified type. Integers above 2^53 are not exact, so a precision-loss warning
        // is emitted instead of stringifying the column.
        List<DatasetField> schema1 = List.of(attr("val", DataType.LONG));
        List<DatasetField> schema2 = List.of(attr("val", DataType.DOUBLE));

        StoragePath f1 = path("s3://b/f1.parquet");
        StoragePath f2 = path("s3://b/f2.parquet");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1), f2, meta(schema2));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, warnings::add);

        assertThat(result.unifiedSchema().get(0).dataType(), equalTo(DataType.DOUBLE));
        ColumnMapping m1 = result.perFileInfo().get(f1).mapping();
        ColumnMapping m2 = result.perFileInfo().get(f2).mapping();
        assertThat(m1, equalTo(new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.DOUBLE })));
        assertThat(m2, equalTo(new ColumnMapping(new int[] { 0 }, null)));

        assertEquals(
            List.of(
                "Columns mixing [long] and [double] across files are read as [double], losing precision above 2^53; "
                    + "set [schema_resolution] to [strict] to fail instead",
                "column [val]: f1.parquet (long), f2.parquet (double); types [long, double]"
            ),
            warnings
        );
    }

    public void testUnionByNameWarningSinkReceivesPrecisionLossAndSkipsHeaderWarning() {
        List<DatasetField> schema1 = List.of(attr("val", DataType.LONG));
        List<DatasetField> schema2 = List.of(attr("val", DataType.DOUBLE));
        StoragePath f1 = path("s3://b/f1.parquet");
        StoragePath f2 = path("s3://b/f2.parquet");
        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1), f2, meta(schema2));

        List<String> sunk = new ArrayList<>();
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, sunk::add);

        assertThat(result.unifiedSchema().get(0).dataType(), equalTo(DataType.DOUBLE));
        assertWarningMentionsAll(sunk, "column [val]", "long", "double", "read as [double]", "2^53");
        assertThat(String.join(" || ", sunk), not(containsString("read as [keyword]")));
        assertNoResponseWarnings();
    }

    public void testUnionByNameIntegerLongDoubleWidensToDouble() {
        List<DatasetField> schema1 = List.of(attr("val", DataType.INTEGER));
        List<DatasetField> schema2 = List.of(attr("val", DataType.LONG));
        List<DatasetField> schema3 = List.of(attr("val", DataType.DOUBLE));

        StoragePath f1 = path("s3://b/f1.parquet");
        StoragePath f2 = path("s3://b/f2.parquet");
        StoragePath f3 = path("s3://b/f3.parquet");

        Map<StoragePath, SourceMetadata> metadata = new LinkedHashMap<>();
        metadata.put(f1, meta(schema1));
        metadata.put(f2, meta(schema2));
        metadata.put(f3, meta(schema3));

        List<String> warnings = new ArrayList<>();
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, warnings::add);

        assertThat(result.unifiedSchema().get(0).dataType(), equalTo(DataType.DOUBLE));
        assertWarningMentionsAll(warnings, "column [val]", "long", "double", "read as [double]", "2^53");
        assertThat(String.join(" || ", warnings), not(containsString("read as [keyword]")));
    }

    public void testUnionByNameLongDoubleKeywordStaysKeyword() {
        List<DatasetField> schema1 = List.of(attr("val", DataType.LONG));
        List<DatasetField> schema2 = List.of(attr("val", DataType.DOUBLE));
        List<DatasetField> schema3 = List.of(attr("val", DataType.KEYWORD));

        StoragePath f1 = path("s3://b/f1.parquet");
        StoragePath f2 = path("s3://b/f2.parquet");
        StoragePath f3 = path("s3://b/f3.parquet");

        Map<StoragePath, SourceMetadata> metadata = new LinkedHashMap<>();
        metadata.put(f1, meta(schema1));
        metadata.put(f2, meta(schema2));
        metadata.put(f3, meta(schema3));

        List<String> warnings = new ArrayList<>();
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, warnings::add);

        assertThat(result.unifiedSchema().get(0).dataType(), equalTo(DataType.KEYWORD));
        assertWarningMentionsAll(warnings, "column [val]", "read as [keyword]");
        assertThat(String.join(" || ", warnings), not(containsString("read as [double]")));
        assertThat(String.join(" || ", warnings), not(containsString("2^53")));
    }

    public void testUnionByNameTextLongToDoublePinsLongFile() {
        List<DatasetField> schema1 = List.of(attr("val", DataType.LONG));
        List<DatasetField> schema2 = List.of(attr("val", DataType.DOUBLE));

        StoragePath f1 = path("s3://b/f1.ndjson");
        StoragePath f2 = path("s3://b/f2.ndjson");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1, "ndjson"), f2, meta(schema2, "ndjson"));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, new ArrayList<String>()::add);

        assertThat(result.unifiedSchema().get(0).dataType(), equalTo(DataType.DOUBLE));
        assertThat(result.perFileInfo().get(f1).fileSchema().get(0).dataType(), equalTo(DataType.DOUBLE));
        assertThat(result.perFileInfo().get(f1).inferredTypes(), equalTo(Map.of("val", DataType.LONG)));
        assertThat(result.perFileInfo().get(f2).fileSchema().get(0).dataType(), equalTo(DataType.DOUBLE));
        assertThat(result.perFileInfo().get(f2).inferredTypes(), nullValue());
    }

    public void testUnionByNameColumnOrdering() {
        List<DatasetField> schema1 = List.of(attr("b", DataType.INTEGER), attr("a", DataType.KEYWORD));
        List<DatasetField> schema2 = List.of(attr("c", DataType.DOUBLE), attr("b", DataType.INTEGER));

        StoragePath f1 = path("s3://b/f1.parquet");
        StoragePath f2 = path("s3://b/f2.parquet");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1), f2, meta(schema2));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING);

        assertThat(result.unifiedSchema().get(0).name(), equalTo("b"));
        assertThat(result.unifiedSchema().get(1).name(), equalTo("a"));
        assertThat(result.unifiedSchema().get(2).name(), equalTo("c"));
    }

    public void testUnionByNameThreeFilesTransitiveWidening() {
        List<DatasetField> schema1 = List.of(attr("val", DataType.INTEGER));
        List<DatasetField> schema2 = List.of(attr("val", DataType.INTEGER));
        List<DatasetField> schema3 = List.of(attr("val", DataType.LONG));

        StoragePath f1 = path("s3://b/f1.parquet");
        StoragePath f2 = path("s3://b/f2.parquet");
        StoragePath f3 = path("s3://b/f3.parquet");

        Map<StoragePath, SourceMetadata> metadata = new LinkedHashMap<>();
        metadata.put(f1, meta(schema1));
        metadata.put(f2, meta(schema2));
        metadata.put(f3, meta(schema3));

        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING);
        assertThat(result.unifiedSchema().get(0).dataType(), equalTo(DataType.LONG));
    }

    // === Cross-file dotted names under UNION_BY_NAME ===
    //
    // NDJSON treats a dot as an ordinary character in a column name, the same as CSV: user and
    // user.id are independent columns. UNION_BY_NAME keeps both and null-fills per file.

    public void testUnionByNameNdjsonScalarAndDottedColumnsCoexist() {
        List<DatasetField> scalarFile = List.of(attr("event", DataType.INTEGER), attr("user", DataType.KEYWORD));
        List<DatasetField> objectFile = List.of(
            attr("event", DataType.INTEGER),
            attr("user.id", DataType.KEYWORD),
            attr("user.tier", DataType.KEYWORD)
        );

        StoragePath a = path("s3://b/a.ndjson");
        StoragePath b = path("s3://b/b.ndjson");
        Map<StoragePath, SourceMetadata> metadata = orderedMap(a, meta(scalarFile, "ndjson"), b, meta(objectFile, "ndjson"));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING);

        assertThat(userFamily(result), equalTo(List.of("user", "user.id", "user.tier")));
        assertEqualsIgnoringIds(scalarFile, result.perFileInfo().get(a).fileSchema().attributes());
        assertEqualsIgnoringIds(objectFile, result.perFileInfo().get(b).fileSchema().attributes());
        assertNoResponseWarnings();
    }

    /** File order does not drop either shape. */
    public void testUnionByNameNdjsonObjectThenScalarColumnsCoexist() {
        List<DatasetField> objectFile = List.of(
            attr("event", DataType.INTEGER),
            attr("user.id", DataType.KEYWORD),
            attr("user.tier", DataType.KEYWORD)
        );
        List<DatasetField> scalarFile = List.of(attr("event", DataType.INTEGER), attr("user", DataType.KEYWORD));

        StoragePath a = path("s3://b/a.ndjson");
        StoragePath b = path("s3://b/b.ndjson");
        Map<StoragePath, SourceMetadata> metadata = orderedMap(a, meta(objectFile, "ndjson"), b, meta(scalarFile, "ndjson"));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING);

        assertThat(userFamily(result), equalTo(List.of("user.id", "user.tier", "user")));
        assertEqualsIgnoringIds(objectFile, result.perFileInfo().get(a).fileSchema().attributes());
        assertEqualsIgnoringIds(scalarFile, result.perFileInfo().get(b).fileSchema().attributes());
        assertNoResponseWarnings();
    }

    public void testUnionByNameNdjsonMixedFileKeepsEveryName() {
        List<DatasetField> scalarFile = List.of(attr("event", DataType.INTEGER), attr("user", DataType.KEYWORD));
        List<DatasetField> objectFile = List.of(
            attr("event", DataType.INTEGER),
            attr("user.id", DataType.KEYWORD),
            attr("user.tier", DataType.KEYWORD)
        );
        List<DatasetField> bothFile = List.of(
            attr("event", DataType.INTEGER),
            attr("user", DataType.KEYWORD),
            attr("user.tag", DataType.KEYWORD)
        );

        StoragePath a = path("s3://b/a.ndjson");
        StoragePath b = path("s3://b/b.ndjson");
        StoragePath c = path("s3://b/c.ndjson");
        Map<StoragePath, SourceMetadata> metadata = new LinkedHashMap<>();
        metadata.put(a, meta(scalarFile, "ndjson"));
        metadata.put(b, meta(objectFile, "ndjson"));
        metadata.put(c, meta(bothFile, "ndjson"));

        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING);

        assertThat(userFamily(result), equalTo(List.of("user", "user.id", "user.tier", "user.tag")));
        assertEqualsIgnoringIds(scalarFile, result.perFileInfo().get(a).fileSchema().attributes());
        assertEqualsIgnoringIds(objectFile, result.perFileInfo().get(b).fileSchema().attributes());
        assertEqualsIgnoringIds(bothFile, result.perFileInfo().get(c).fileSchema().attributes());
        assertNoResponseWarnings();
    }

    /**
     * {@code STRICT} rejects files whose column sets differ (scalar {@code user} vs dotted
     * {@code user.id}/{@code user.tier}) rather than attempting UNION_BY_NAME-style resolution.
     * It is the differing column count that is rejected, not the pair of names.
     */
    public void testStrictRejectsScalarAndDottedColumnSets() {
        List<DatasetField> scalarFile = List.of(attr("event", DataType.INTEGER), attr("user", DataType.KEYWORD));
        List<DatasetField> objectFile = List.of(
            attr("event", DataType.INTEGER),
            attr("user.id", DataType.KEYWORD),
            attr("user.tier", DataType.KEYWORD)
        );

        StoragePath a = path("s3://b/a.ndjson");
        StoragePath b = path("s3://b/b.ndjson");
        Map<StoragePath, SourceMetadata> metadata = orderedMap(a, meta(scalarFile), b, meta(objectFile));

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> SchemaReconciliation.reconcileStrict(a, metadata));
        assertThat(e.getMessage(), containsString("set [schema_resolution] to [union_by_name] to merge schemas"));
    }

    /**
     * A {@code root}/{@code root.*} pair that merely shares a naming prefix must both survive in
     * the unified schema, NULL-filled in whichever file lacks them. CSV headers are never nested,
     * so these are unrelated column names and neither one may be dropped.
     */
    public void testUnionByNameScalarAndDottedLiteralCoexistForNonNdjsonFormat() {
        List<DatasetField> scalarFile = List.of(attr("event", DataType.INTEGER), attr("user", DataType.KEYWORD));
        List<DatasetField> literalDottedFile = List.of(attr("event", DataType.INTEGER), attr("user.tag", DataType.KEYWORD));

        StoragePath a = path("s3://b/a.csv");
        StoragePath b = path("s3://b/b.csv");
        Map<StoragePath, SourceMetadata> metadata = orderedMap(a, meta(scalarFile, "csv"), b, meta(literalDottedFile, "csv"));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING);

        assertThat(
            "both the literal [user] and [user.tag] columns must survive independently, not collapse to one shape",
            userFamily(result),
            equalTo(List.of("user", "user.tag"))
        );
        List<DatasetField> unifiedAttributes = result.unifiedSchema().attributes();
        assertThat(unifiedAttributes.stream().filter(at -> at.name().equals("user")).findFirst().orElseThrow().nullable(), equalTo(true));
        assertThat(
            unifiedAttributes.stream().filter(at -> at.name().equals("user.tag")).findFirst().orElseThrow().nullable(),
            equalTo(true)
        );
        assertEqualsIgnoringIds(scalarFile, result.perFileInfo().get(a).fileSchema().attributes());
        assertEqualsIgnoringIds(literalDottedFile, result.perFileInfo().get(b).fileSchema().attributes());
        assertNoResponseWarnings();
    }

    /**
     * Same as {@link #testUnionByNameScalarAndDottedLiteralCoexistForNonNdjsonFormat} for Parquet, which does
     * flatten nested structs into dotted names: even there, reconciliation merges by exact name only, so the
     * scalar and the dotted columns coexist rather than one shape being chosen for the whole query.
     */
    public void testUnionByNameScalarAndDottedColumnsCoexistForParquetFormat() {
        List<DatasetField> scalarFile = List.of(attr("event", DataType.INTEGER), attr("user", DataType.KEYWORD));
        List<DatasetField> objectFile = List.of(
            attr("event", DataType.INTEGER),
            attr("user.id", DataType.KEYWORD),
            attr("user.tier", DataType.KEYWORD)
        );

        StoragePath a = path("s3://b/a.parquet");
        StoragePath b = path("s3://b/b.parquet");
        Map<StoragePath, SourceMetadata> metadata = orderedMap(a, meta(scalarFile, "parquet"), b, meta(objectFile, "parquet"));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING);

        assertThat(userFamily(result), equalTo(List.of("user", "user.id", "user.tier")));
        assertEqualsIgnoringIds(scalarFile, result.perFileInfo().get(a).fileSchema().attributes());
        assertEqualsIgnoringIds(objectFile, result.perFileInfo().get(b).fileSchema().attributes());
        assertNoResponseWarnings();
    }

    /**
     * A query that mixes formats keeps every name each file contributes: an NDJSON file's nested
     * {@code user.id}/{@code user.tier} and an unrelated CSV file's literal {@code user.tag} are three
     * columns, and the format a name came from does not change how it merges.
     */
    public void testUnionByNameMixedFormatsKeepEveryDottedName() {
        List<DatasetField> ndjsonFile = List.of(
            attr("event", DataType.INTEGER),
            attr("user.id", DataType.KEYWORD),
            attr("user.tier", DataType.KEYWORD)
        );
        List<DatasetField> csvFile = List.of(attr("event", DataType.INTEGER), attr("user.tag", DataType.KEYWORD));

        StoragePath a = path("s3://b/a.ndjson");
        StoragePath b = path("s3://b/b.csv");
        Map<StoragePath, SourceMetadata> metadata = orderedMap(a, meta(ndjsonFile, "ndjson"), b, meta(csvFile, "csv"));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING);

        assertThat(userFamily(result), equalTo(List.of("user.id", "user.tier", "user.tag")));
        assertEqualsIgnoringIds(ndjsonFile, result.perFileInfo().get(a).fileSchema().attributes());
        assertEqualsIgnoringIds(csvFile, result.perFileInfo().get(b).fileSchema().attributes());
        assertNoResponseWarnings();
    }

    /** The {@code [user]}-family column names present in the unified schema, in schema order. */
    private static List<String> userFamily(SchemaReconciliation.Result result) {
        List<String> names = new ArrayList<>();
        for (int i = 0; i < result.unifiedSchema().size(); i++) {
            String n = result.unifiedSchema().get(i).name();
            if (n.equals("user") || n.startsWith("user.")) {
                names.add(n);
            }
        }
        return names;
    }

    // === Config parsing tests ===

    public void testParseSchemaResolutionNull() {
        assertThat(ExternalSourceResolver.effectiveSchemaResolution(null), equalTo(FormatReader.DEFAULT_SCHEMA_RESOLUTION));
    }

    public void testParseSchemaResolutionEmpty() {
        assertThat(ExternalSourceResolver.effectiveSchemaResolution(Map.of()), equalTo(FormatReader.DEFAULT_SCHEMA_RESOLUTION));
    }

    public void testEffectivePersistedSchemaResolutionMissingKeyIsUnionByName() {
        assertThat(ExternalSourceResolver.effectivePersistedSchemaResolution(null), equalTo(FormatReader.SchemaResolution.UNION_BY_NAME));
        assertThat(
            ExternalSourceResolver.effectivePersistedSchemaResolution(Map.of()),
            equalTo(FormatReader.SchemaResolution.UNION_BY_NAME)
        );
        assertThat(
            ExternalSourceResolver.effectivePersistedSchemaResolution(Map.of("format", "parquet")),
            equalTo(FormatReader.SchemaResolution.UNION_BY_NAME)
        );
        assertThat(
            ExternalSourceResolver.effectivePersistedSchemaResolution(Map.of("schema_resolution", "first_file_wins")),
            equalTo(FormatReader.SchemaResolution.FIRST_FILE_WINS)
        );
    }

    public void testParseSchemaResolutionFirstFileWins() {
        assertThat(
            ExternalSourceResolver.effectiveSchemaResolution(Map.of("schema_resolution", "first_file_wins")),
            equalTo(FormatReader.SchemaResolution.FIRST_FILE_WINS)
        );
    }

    public void testParseSchemaResolutionStrict() {
        assertThat(
            ExternalSourceResolver.effectiveSchemaResolution(Map.of("schema_resolution", "strict")),
            equalTo(FormatReader.SchemaResolution.STRICT)
        );
    }

    public void testParseSchemaResolutionUnionByName() {
        assertThat(
            ExternalSourceResolver.effectiveSchemaResolution(Map.of("schema_resolution", "union_by_name")),
            equalTo(FormatReader.SchemaResolution.UNION_BY_NAME)
        );
    }

    public void testParseSchemaResolutionCaseInsensitive() {
        assertThat(
            ExternalSourceResolver.effectiveSchemaResolution(Map.of("schema_resolution", "UNION_BY_NAME")),
            equalTo(FormatReader.SchemaResolution.UNION_BY_NAME)
        );
    }

    public void testParseSchemaResolutionInvalid() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> ExternalSourceResolver.effectiveSchemaResolution(Map.of("schema_resolution", "invalid"))
        );
        assertThat(e.getMessage(), containsString("Unknown schema_resolution value"));
    }

    // === Duplicate column detection tests ===

    public void testStrictDuplicateColumnRejected() {
        List<DatasetField> schema = List.of(attr("id", DataType.INTEGER), attr("id", DataType.KEYWORD));
        StoragePath f1 = path("s3://b/f1.parquet");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema), f1, meta(schema));

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> SchemaReconciliation.reconcileStrict(f1, metadata));
        assertThat(e.getMessage(), containsString("duplicate column name [id]"));
    }

    public void testUnionByNameDuplicateColumnRejected() {
        List<DatasetField> schema = List.of(attr("id", DataType.INTEGER), attr("id", DataType.KEYWORD));
        StoragePath f1 = path("s3://b/f1.parquet");

        Map<StoragePath, SourceMetadata> metadata = new LinkedHashMap<>();
        metadata.put(f1, meta(schema));

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING)
        );
        assertThat(e.getMessage(), containsString("duplicate column name [id]"));
    }

    // === Single-file reconciliation tests ===

    public void testStrictSingleFile() {
        List<DatasetField> schema = List.of(attr("id", DataType.INTEGER));
        StoragePath f1 = path("s3://b/f1.parquet");

        Map<StoragePath, SourceMetadata> metadata = new LinkedHashMap<>();
        metadata.put(f1, meta(schema));

        SchemaReconciliation.Result result = SchemaReconciliation.reconcileStrict(f1, metadata);
        assertThat(result.unifiedSchema().size(), equalTo(1));
        assertThat(result.perFileInfo().size(), equalTo(1));
    }

    /**
     * {@code strict} must refuse a within-file schema-inference widen even on a single-file dataset,
     * where {@code validateStrictMatch} skips the only file (it equals the reference file) and so would
     * otherwise see nothing to compare. The reader reports the widen via
     * {@link SourceMetadata#widenedColumns()}, independent of file count.
     */
    public void testStrictSingleFileRefusesWithinFileWidening() {
        List<DatasetField> schema = List.of(attr("a", DataType.KEYWORD));
        StoragePath f1 = path("s3://b/f1.csv");
        WidenedColumn widened = new WidenedColumn("a", DataType.INTEGER, DataType.KEYWORD, "oops", 3);

        Map<StoragePath, SourceMetadata> metadata = new LinkedHashMap<>();
        metadata.put(f1, metaWithWidenedColumns(schema, List.of(widened)));

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> SchemaReconciliation.reconcileStrict(f1, metadata));
        assertThat(e.getMessage(), containsString("[f1.csv]"));
        assertThat(e.getMessage(), containsString("column [a]"));
        assertThat(e.getMessage(), containsString("[keyword]"));
        assertThat(e.getMessage(), containsString("[integer]"));
        assertThat(e.getMessage(), containsString("oops"));
    }

    /**
     * A file with more than one widened column must name all of them in the one exception, not just the
     * first — otherwise fixing the named column and rerunning would only reveal the next one.
     */
    public void testStrictRefusesWithinFileWideningNamesEveryWidenedColumn() {
        List<DatasetField> schema = List.of(attr("a", DataType.KEYWORD), attr("b", DataType.DOUBLE));
        StoragePath f1 = path("s3://b/f1.csv");
        WidenedColumn widenedA = new WidenedColumn("a", DataType.INTEGER, DataType.KEYWORD, "oops", 3);
        WidenedColumn widenedB = new WidenedColumn("b", DataType.LONG, DataType.DOUBLE, "1.5", 5);

        Map<StoragePath, SourceMetadata> metadata = new LinkedHashMap<>();
        metadata.put(f1, metaWithWidenedColumns(schema, List.of(widenedA, widenedB)));

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> SchemaReconciliation.reconcileStrict(f1, metadata));
        assertThat(e.getMessage(), containsString("column [a]"));
        assertThat(e.getMessage(), containsString("oops"));
        assertThat(e.getMessage(), containsString("column [b]"));
        assertThat(e.getMessage(), containsString("1.5"));
    }

    /** A dataset with no within-file widening reports nothing extra: {@code strict} behaves as before this fix. */
    public void testStrictSingleFileWithNoWideningIsUnaffected() {
        List<DatasetField> schema = List.of(attr("id", DataType.INTEGER));
        StoragePath f1 = path("s3://b/f1.csv");

        Map<StoragePath, SourceMetadata> metadata = new LinkedHashMap<>();
        metadata.put(f1, metaWithWidenedColumns(schema, List.of()));

        SchemaReconciliation.Result result = SchemaReconciliation.reconcileStrict(f1, metadata);
        assertThat(result.unifiedSchema().size(), equalTo(1));
    }

    public void testUnionByNameSingleFile() {
        List<DatasetField> schema = List.of(attr("id", DataType.INTEGER), attr("name", DataType.KEYWORD));
        StoragePath f1 = path("s3://b/f1.parquet");

        Map<StoragePath, SourceMetadata> metadata = new LinkedHashMap<>();
        metadata.put(f1, meta(schema));

        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING);
        assertThat(result.unifiedSchema().size(), equalTo(2));
        assertThat(result.perFileInfo().get(f1).mapping().isIdentity(), equalTo(true));
    }

    // === Incompatible union types test ===

    public void testUnionByNameIntegerVsKeywordWidensToKeyword() {
        List<String> warnings = new ArrayList<>();
        // The motivating case for this PR: text-format sampler in file A guessed INTEGER, file B
        // guessed KEYWORD. Pre-fix this threw; we now widen to KEYWORD with a warning that names
        // the contributing files and inferred types so the user can act on the disagreement.
        List<DatasetField> schema1 = List.of(attr("val", DataType.INTEGER));
        List<DatasetField> schema2 = List.of(attr("val", DataType.KEYWORD));

        StoragePath f1 = path("s3://b/f1.parquet");
        StoragePath f2 = path("s3://b/f2.parquet");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1), f2, meta(schema2));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, warnings::add);

        assertThat(result.unifiedSchema().get(0).dataType(), equalTo(DataType.KEYWORD));
        // The INT file carries a stringify cast; the KEYWORD file is a no-op identity.
        assertThat(
            result.perFileInfo().get(f1).mapping(),
            equalTo(new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.KEYWORD }))
        );
        assertThat(result.perFileInfo().get(f2).mapping(), equalTo(new ColumnMapping(new int[] { 0 }, null)));

        assertEquals(
            List.of(
                "Columns whose type differs between files are read as [keyword]; set [schema_resolution] to [strict] to fail instead",
                "column [val]: f1.parquet (integer), f2.parquet (keyword); types [integer, keyword]"
            ),
            warnings
        );
    }

    // === ColumnMapping tests ===

    public void testColumnMappingIdentity() {
        assertTrue(new ColumnMapping(new int[] { 0, 1, 2 }, null).isIdentity());
    }

    public void testColumnMappingWithMissingIsNotIdentity() {
        assertFalse(new ColumnMapping(new int[] { 0, -1, 1 }, null).isIdentity());
    }

    public void testColumnMappingPermutationIsNotIdentity() {
        assertFalse(new ColumnMapping(new int[] { 1, 0, 2 }, null).isIdentity());
    }

    public void testColumnMappingWithCastsIsNotIdentity() {
        assertFalse(new ColumnMapping(new int[] { 0, 1 }, new DataType[] { DataType.LONG, null }).isIdentity());
    }

    // === ColumnMapping serialization round-trip tests ===

    public void testColumnMappingRoundTripNoCasts() throws IOException {
        ColumnMapping original = new ColumnMapping(new int[] { 0, 1, 2 }, null);
        assertThat(roundTrip(original), equalTo(original));
    }

    public void testColumnMappingRoundTripWithCasts() throws IOException {
        ColumnMapping original = new ColumnMapping(new int[] { 0, 1, -1 }, new DataType[] { DataType.LONG, null, null });
        assertThat(roundTrip(original), equalTo(original));
    }

    public void testColumnMappingRoundTripAllCastTypes() throws IOException {
        ColumnMapping original = new ColumnMapping(
            new int[] { 0, 1, 2, 3 },
            new DataType[] { DataType.LONG, DataType.DOUBLE, DataType.DATE_NANOS, DataType.KEYWORD }
        );
        assertThat(roundTrip(original), equalTo(original));
    }

    public void testColumnMappingRoundTripEmpty() throws IOException {
        ColumnMapping original = new ColumnMapping(new int[] {}, null);
        assertThat(roundTrip(original), equalTo(original));
    }

    public void testColumnMappingLengthMismatchRejected() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new ColumnMapping(new int[] { 0, 1 }, new DataType[] { DataType.LONG })
        );
        assertThat(e.getMessage(), containsString("cast array length [1] must match index array length [2]"));
    }

    public void testColumnMappingRoundTripWithMissingColumnsAndCasts() throws IOException {
        ColumnMapping original = new ColumnMapping(new int[] { 1, -1, 0, -1 }, new DataType[] { null, null, DataType.DOUBLE, null });
        assertThat(roundTrip(original), equalTo(original));
    }

    /**
     * A KEYWORD cast toward a node predating {@code esql_column_mapping_keyword_cast} is refused as
     * {@link IllegalArgumentException} (HTTP 400) rather than {@link IllegalStateException} (HTTP 500).
     * Sending the ordinal would corrupt the page on the older node.
     */
    public void testKeywordCastRefusedBelowItsTransportVersion() {
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.KEYWORD });
        TransportVersion before = TransportVersionUtils.getPreviousVersion(TransportVersion.fromName("esql_column_mapping_keyword_cast"));
        BytesStreamOutput out = new BytesStreamOutput();
        out.setTransportVersion(before);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> mapping.writeTo(out));
        assertThat(e.getMessage(), containsString("rolling upgrade in progress"));
        assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.BAD_REQUEST));
        assertThat("writeTo must not touch the stream before refusing", out.bytes().length(), equalTo(0));
    }

    /**
     * The same KEYWORD mapping round-trips at the supporting transport version and at current, so the
     * gate discriminates rather than always refusing.
     */
    public void testKeywordCastRoundTripsAtItsTransportVersion() throws IOException {
        ColumnMapping original = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.KEYWORD });
        TransportVersion at = TransportVersion.fromName("esql_column_mapping_keyword_cast");
        assertThat(roundTrip(original, at), equalTo(original));
        assertThat(roundTrip(original, TransportVersion.current()), equalTo(original));
    }

    /**
     * A mapping with no KEYWORD cast still serializes to a node predating the KEYWORD ordinal, so the
     * gate is keyed off {@code hasKeywordCast()} rather than the transport version alone.
     */
    public void testNonKeywordCastSerializesBelowKeywordCastTransportVersion() throws IOException {
        ColumnMapping original = new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.LONG });
        TransportVersion before = TransportVersionUtils.getPreviousVersion(TransportVersion.fromName("esql_column_mapping_keyword_cast"));
        assertThat(roundTrip(original, before), equalTo(original));
    }

    private static ColumnMapping roundTrip(ColumnMapping mapping) throws IOException {
        return roundTrip(mapping, TransportVersion.current());
    }

    private static ColumnMapping roundTrip(ColumnMapping mapping, TransportVersion version) throws IOException {
        BytesStreamOutput out = new BytesStreamOutput();
        out.setTransportVersion(version);
        mapping.writeTo(out);
        StreamInput in = out.bytes().streamInput();
        in.setTransportVersion(version);
        return new ColumnMapping(in);
    }

    public void testCastTypeEnumSerialization() {
        EnumSerializationTestUtils.assertEnumSerialization(
            ColumnMapping.CastType.class,
            ColumnMapping.CastType.NONE,
            ColumnMapping.CastType.LONG,
            ColumnMapping.CastType.DOUBLE,
            ColumnMapping.CastType.DATE_NANOS,
            ColumnMapping.CastType.KEYWORD
        );
    }

    // === UBN KEYWORD fallback tests ===

    public void testUnionByNameWidenBooleanIntToKeyword() {
        List<String> warnings = new ArrayList<>();
        List<DatasetField> schema1 = List.of(attr("val", DataType.BOOLEAN));
        List<DatasetField> schema2 = List.of(attr("val", DataType.INTEGER));

        StoragePath f1 = path("s3://b/f1.csv");
        StoragePath f2 = path("s3://b/f2.csv");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1), f2, meta(schema2));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, warnings::add);

        assertThat(result.unifiedSchema().get(0).dataType(), equalTo(DataType.KEYWORD));
        assertThat(
            result.perFileInfo().get(f1).mapping(),
            equalTo(new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.KEYWORD }))
        );
        assertThat(
            result.perFileInfo().get(f2).mapping(),
            equalTo(new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.KEYWORD }))
        );

        assertWarningMentionsAll(warnings, "val", "boolean", "integer");
    }

    public void testUnionByNameWidenDatetimeKeywordToKeyword() {
        List<String> warnings = new ArrayList<>();
        List<DatasetField> schema1 = List.of(attr("ts", DataType.DATETIME));
        List<DatasetField> schema2 = List.of(attr("ts", DataType.KEYWORD));

        StoragePath f1 = path("s3://b/f1.csv");
        StoragePath f2 = path("s3://b/f2.csv");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1), f2, meta(schema2));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, warnings::add);

        assertThat(result.unifiedSchema().get(0).dataType(), equalTo(DataType.KEYWORD));
        // The DATETIME file needs the cast (so castBlock can pick the date formatter); the
        // already-keyword file does not.
        assertThat(
            result.perFileInfo().get(f1).mapping(),
            equalTo(new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.KEYWORD }))
        );
        assertThat(result.perFileInfo().get(f2).mapping(), equalTo(new ColumnMapping(new int[] { 0 }, null)));

        // At least one non-string contributor → warning fires.
        assertWarningMentionsAll(warnings, "ts", "datetime", "keyword");
    }

    public void testUnionByNameThreeFilesWithTriDisagreement() {
        List<String> warnings = new ArrayList<>();
        List<DatasetField> schema1 = List.of(attr("c", DataType.INTEGER));
        List<DatasetField> schema2 = List.of(attr("c", DataType.KEYWORD));
        List<DatasetField> schema3 = List.of(attr("c", DataType.DOUBLE));

        StoragePath f1 = path("s3://b/f1.csv");
        StoragePath f2 = path("s3://b/f2.csv");
        StoragePath f3 = path("s3://b/f3.csv");

        Map<StoragePath, SourceMetadata> metadata = new LinkedHashMap<>();
        metadata.put(f1, meta(schema1));
        metadata.put(f2, meta(schema2));
        metadata.put(f3, meta(schema3));

        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, warnings::add);
        assertThat(result.unifiedSchema().get(0).dataType(), equalTo(DataType.KEYWORD));

        assertWarningMentionsAll(warnings, "c", "integer", "keyword", "double", "f1.csv", "f2.csv", "f3.csv");
    }

    public void testUnionByNameAllKeywordEmitsNoWarning() {
        // A column that's KEYWORD in every file is steady state, not degradation.
        List<DatasetField> schema = List.of(attr("name", DataType.KEYWORD));
        StoragePath f1 = path("s3://b/f1.csv");
        StoragePath f2 = path("s3://b/f2.csv");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema), f2, meta(schema));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING);

        assertThat(result.unifiedSchema().get(0).dataType(), equalTo(DataType.KEYWORD));
        assertNoResponseWarnings();
    }

    /**
     * A type change after the third file must still name that type, while quoting only the first three
     * paths in glob order. Paths are inserted out of lexicographic order so a sort would quote different
     * files. {@code INTEGER} precedes {@code KEYWORD} in enum order too; the missing-column test below
     * is the one that disagrees with enum order.
     */
    public void testUnionByNameLateKeywordConflictQuotesFirstThreeThenMore() {
        List<String> warnings = new ArrayList<>();
        StoragePath first = path("s3://b/z.parquet");
        StoragePath second = path("s3://b/a.parquet");
        StoragePath third = path("s3://b/m.parquet");
        StoragePath fourth = path("s3://b/b.parquet");
        StoragePath fifth = path("s3://b/y.parquet");
        StoragePath late = path("s3://b/c.parquet");

        Map<StoragePath, SourceMetadata> metadata = new LinkedHashMap<>();
        metadata.put(first, meta(List.of(attr("val", DataType.INTEGER))));
        metadata.put(second, meta(List.of(attr("val", DataType.INTEGER))));
        metadata.put(third, meta(List.of(attr("val", DataType.INTEGER))));
        metadata.put(fourth, meta(List.of(attr("val", DataType.INTEGER))));
        metadata.put(fifth, meta(List.of(attr("val", DataType.INTEGER))));
        metadata.put(late, meta(List.of(attr("val", DataType.KEYWORD))));

        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, warnings::add);

        assertThat(result.unifiedSchema().get(0).dataType(), equalTo(DataType.KEYWORD));
        assertEquals(
            List.of(
                "Columns whose type differs between files are read as [keyword]; set [schema_resolution] to [strict] to fail instead",
                "column [val]: z.parquet (integer), a.parquet (integer), m.parquet (integer), " + "+3 more; types [integer, keyword]"
            ),
            warnings
        );
    }

    /**
     * Files that lack the column are not contributors. The three quoted paths are the first files that
     * actually contain it, in glob order. Leading type is {@code KEYWORD} and the late type is
     * {@code INTEGER}, so the type list is {@code [keyword, integer]} — the reverse of enum order.
     */
    public void testUnionByNameWarningQuotesFirstFilesThatContainTheColumn() {
        List<String> warnings = new ArrayList<>();
        StoragePath missingEarly = path("s3://b/000-early.parquet");
        StoragePath missingNext = path("s3://b/001-early.parquet");
        StoragePath firstWithColumn = path("s3://b/z.parquet");
        StoragePath secondWithColumn = path("s3://b/a.parquet");
        StoragePath thirdWithColumn = path("s3://b/m.parquet");
        StoragePath late = path("s3://b/c.parquet");

        Map<StoragePath, SourceMetadata> metadata = new LinkedHashMap<>();
        metadata.put(missingEarly, meta(List.of(attr("other", DataType.INTEGER))));
        metadata.put(missingNext, meta(List.of(attr("other", DataType.INTEGER))));
        metadata.put(firstWithColumn, meta(List.of(attr("val", DataType.KEYWORD))));
        metadata.put(secondWithColumn, meta(List.of(attr("val", DataType.KEYWORD))));
        metadata.put(thirdWithColumn, meta(List.of(attr("val", DataType.KEYWORD))));
        metadata.put(late, meta(List.of(attr("val", DataType.INTEGER))));

        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, warnings::add);

        assertThat(result.unifiedSchema().get(1).name(), equalTo("val"));
        assertThat(result.unifiedSchema().get(1).dataType(), equalTo(DataType.KEYWORD));
        assertEquals(
            List.of(
                "Columns whose type differs between files are read as [keyword]; set [schema_resolution] to [strict] to fail instead",
                "column [val]: z.parquet (keyword), a.parquet (keyword), m.parquet (keyword), " + "+1 more; types [keyword, integer]"
            ),
            warnings
        );
    }

    public void testUnionByNameManyFilesSameTypeEmitsNoWarning() {
        // Same rule as testUnionByNameAllKeywordEmitsNoWarning, past the three-path sample cap.
        List<DatasetField> schema = List.of(attr("name", DataType.KEYWORD));
        Map<StoragePath, SourceMetadata> metadata = new LinkedHashMap<>();
        for (int i = 0; i < 8; i++) {
            metadata.put(path("s3://b/f" + i + ".csv"), meta(schema));
        }

        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING);

        assertThat(result.unifiedSchema().get(0).dataType(), equalTo(DataType.KEYWORD));
        assertThat(result.perFileInfo().size(), equalTo(8));
        assertNoResponseWarnings();
    }

    public void testUnionByNameLosslessWideningEmitsNoWarning() {
        // Lossless widening (INT + LONG → LONG, INT + DOUBLE → DOUBLE, DATETIME + DATE_NANOS →
        // DATE_NANOS) is unchanged behavior and must not emit a stringification warning.
        List<DatasetField> schema1 = List.of(attr("a", DataType.INTEGER), attr("b", DataType.INTEGER), attr("c", DataType.DATETIME));
        List<DatasetField> schema2 = List.of(attr("a", DataType.LONG), attr("b", DataType.DOUBLE), attr("c", DataType.DATE_NANOS));

        StoragePath f1 = path("s3://b/f1.parquet");
        StoragePath f2 = path("s3://b/f2.parquet");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1), f2, meta(schema2));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING);

        assertThat(result.unifiedSchema().get(0).dataType(), equalTo(DataType.LONG));
        assertThat(result.unifiedSchema().get(1).dataType(), equalTo(DataType.DOUBLE));
        assertThat(result.unifiedSchema().get(2).dataType(), equalTo(DataType.DATE_NANOS));
        assertNoResponseWarnings();
    }

    public void testSchemaWidenLongDoubleStaysNullForStrictCallers() {
        // schemaWiden is the lossless form: LONG + DOUBLE has no lossless supertype, even though
        // UBN join answers DOUBLE.
        assertThat(SchemaReconciliation.schemaWiden(DataType.LONG, DataType.DOUBLE), nullValue());
        assertThat(SchemaReconciliation.schemaWiden(DataType.DOUBLE, DataType.LONG), nullValue());
    }

    public void testUnionByNameDenseVectorWithIntegerFallsBackToKeyword() {
        List<String> warnings = new ArrayList<>();
        // Defensive: we do not delegate wholesale to EsqlDataTypeConverter.commonType (which would
        // pick DENSE_VECTOR here). The UBN path uses TypeWidening.join, whose top is KEYWORD for
        // this pair.
        List<DatasetField> schema1 = List.of(attr("v", DataType.DENSE_VECTOR));
        List<DatasetField> schema2 = List.of(attr("v", DataType.INTEGER));

        StoragePath f1 = path("s3://b/f1.parquet");
        StoragePath f2 = path("s3://b/f2.parquet");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1), f2, meta(schema2));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, warnings::add);

        assertThat(result.unifiedSchema().get(0).dataType(), equalTo(DataType.KEYWORD));
        assertWarningMentionsAll(warnings, "v", "dense_vector", "integer");
    }

    public void testColumnMappingCastIncludesKeyword() {
        List<String> warnings = new ArrayList<>();
        // Asserts that a file whose local type isn't already KEYWORD/TEXT carries a KEYWORD cast
        // after the UBN reconciler picks KEYWORD as the unified type — i.e. the per-file mapping
        // wired up correctly so {@link ColumnMapping#castBlock} fires at read time.
        List<DatasetField> schema1 = List.of(attr("c", DataType.INTEGER));
        List<DatasetField> schema2 = List.of(attr("c", DataType.KEYWORD));

        StoragePath f1 = path("s3://b/f1.csv");
        StoragePath f2 = path("s3://b/f2.csv");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1), f2, meta(schema2));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, warnings::add);

        DataType cast1 = result.perFileInfo().get(f1).mapping().cast(0);
        DataType cast2 = result.perFileInfo().get(f2).mapping().cast(0);
        assertThat(cast1, equalTo(DataType.KEYWORD));
        assertThat(cast2, nullValue());

        // these files disagree on a type, so the widening notice is expected
        assertThat(warnings, hasItem(containsString("Columns whose type differs between files are read as [keyword]")));
    }

    public void testUnionByNameTextSourceWidenToKeywordPinsReadTypeInsteadOfCasting() {
        List<String> warnings = new ArrayList<>();
        // A text-format file whose column widens to KEYWORD is pinned to KEYWORD as its read type, so
        // the reader returns the raw token instead of parsing at the narrower sampled type and then
        // casting. The mapping therefore carries no cast for that column.
        for (String sourceType : List.of("csv", "tsv", "ndjson")) {
            List<DatasetField> schema1 = List.of(attr("c", DataType.INTEGER));
            List<DatasetField> schema2 = List.of(attr("c", DataType.KEYWORD));

            StoragePath f1 = path("s3://b/f1." + sourceType);
            StoragePath f2 = path("s3://b/f2." + sourceType);

            Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1, sourceType), f2, meta(schema2, sourceType));
            SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, warnings::add);

            assertThat(result.unifiedSchema().get(0).dataType(), equalTo(DataType.KEYWORD));
            // The numeric-inferred file is pinned to KEYWORD and carries no cast.
            assertThat(result.perFileInfo().get(f1).fileSchema().get(0).dataType(), equalTo(DataType.KEYWORD));
            assertThat(result.perFileInfo().get(f1).mapping().cast(0), nullValue());
            // The already-keyword file keeps its KEYWORD read type and also carries no cast.
            assertThat(result.perFileInfo().get(f2).fileSchema().get(0).dataType(), equalTo(DataType.KEYWORD));
            assertThat(result.perFileInfo().get(f2).mapping().cast(0), nullValue());

        }
        // these files disagree on a type, so the widening notice is expected
        assertThat(warnings, hasItem(containsString("Columns whose type differs between files are read as [keyword]")));
    }

    public void testUnionByNameTextSourceWidenIntToLongPinsReadTypeInsteadOfCasting() {
        // INTEGER widened to LONG: a text reader parses at LONG directly, so an out-of-sample value
        // above Integer.MAX_VALUE still parses. The file is pinned to LONG with no cast.
        for (String sourceType : List.of("csv", "tsv", "ndjson")) {
            List<DatasetField> schema1 = List.of(attr("c", DataType.INTEGER));
            List<DatasetField> schema2 = List.of(attr("c", DataType.LONG));

            StoragePath f1 = path("s3://b/f1." + sourceType);
            StoragePath f2 = path("s3://b/f2." + sourceType);

            Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1, sourceType), f2, meta(schema2, sourceType));
            SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING);

            assertThat(result.unifiedSchema().get(0).dataType(), equalTo(DataType.LONG));
            assertThat(result.perFileInfo().get(f1).fileSchema().get(0).dataType(), equalTo(DataType.LONG));
            assertThat(result.perFileInfo().get(f1).mapping().cast(0), nullValue());
            // The pinned file carries its pre-pin (inferred) types so the resolve-side stats boundary can identify the
            // pinned column and safe-miss its read-schema-blind cached stats. The already-LONG file is not pinned.
            assertThat(result.perFileInfo().get(f1).inferredTypes(), equalTo(Map.of("c", DataType.INTEGER)));
            assertThat(result.perFileInfo().get(f2).inferredTypes(), nullValue());
        }
    }

    public void testUnionByNameTextSourceWidenIntToDoublePinsReadTypeInsteadOfCasting() {
        for (String sourceType : List.of("csv", "tsv", "ndjson")) {
            List<DatasetField> schema1 = List.of(attr("c", DataType.INTEGER));
            List<DatasetField> schema2 = List.of(attr("c", DataType.DOUBLE));

            StoragePath f1 = path("s3://b/f1." + sourceType);
            StoragePath f2 = path("s3://b/f2." + sourceType);

            Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1, sourceType), f2, meta(schema2, sourceType));
            SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING);

            assertThat(result.unifiedSchema().get(0).dataType(), equalTo(DataType.DOUBLE));
            assertThat(result.perFileInfo().get(f1).fileSchema().get(0).dataType(), equalTo(DataType.DOUBLE));
            assertThat(result.perFileInfo().get(f1).mapping().cast(0), nullValue());
        }
    }

    public void testUnionByNameTextSourceWidenDatetimeToDateNanosKeepsCastNotPinned() {
        // DATE_NANOS is excluded from read-type pinning: the DATETIME file keeps its inferred read
        // type and the post-read cast widens millis to nanos.
        List<DatasetField> schema1 = List.of(attr("c", DataType.DATETIME));
        List<DatasetField> schema2 = List.of(attr("c", DataType.DATE_NANOS));

        StoragePath f1 = path("s3://b/f1.csv");
        StoragePath f2 = path("s3://b/f2.csv");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1, "csv"), f2, meta(schema2, "csv"));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING);

        assertThat(result.unifiedSchema().get(0).dataType(), equalTo(DataType.DATE_NANOS));
        assertThat(result.perFileInfo().get(f1).fileSchema().get(0).dataType(), equalTo(DataType.DATETIME));
        assertThat(result.perFileInfo().get(f1).mapping().cast(0), equalTo(DataType.DATE_NANOS));
        // DATE_NANOS is a cast, not a pin, so nothing retyped the read schema: no inferredTypes snapshot.
        assertThat(result.perFileInfo().get(f1).inferredTypes(), nullValue());
    }

    public void testUnionByNameColumnarSourceWidenToKeywordKeepsCast() {
        List<String> warnings = new ArrayList<>();
        // Columnar formats read the physically-typed value, so a widened column keeps its inferred
        // (footer) type as the read type and relies on the post-read KEYWORD cast. Not pinned.
        List<DatasetField> schema1 = List.of(attr("c", DataType.INTEGER));
        List<DatasetField> schema2 = List.of(attr("c", DataType.KEYWORD));

        StoragePath f1 = path("s3://b/f1.parquet");
        StoragePath f2 = path("s3://b/f2.parquet");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1), f2, meta(schema2));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, warnings::add);

        assertThat(result.unifiedSchema().get(0).dataType(), equalTo(DataType.KEYWORD));
        assertThat(result.perFileInfo().get(f1).fileSchema().get(0).dataType(), equalTo(DataType.INTEGER));
        assertThat(result.perFileInfo().get(f1).mapping().cast(0), equalTo(DataType.KEYWORD));
        // Columnar formats read the physically-typed value and cast afterwards; nothing pins the read schema, so the
        // stats boundary is the split-level read-time normalize, not this resolve-side pin path: no inferredTypes here.
        assertThat(result.perFileInfo().get(f1).inferredTypes(), nullValue());

        // these files disagree on a type, so the widening notice is expected
        assertThat(warnings, hasItem(containsString("Columns whose type differs between files are read as [keyword]")));
    }

    /**
     * A file with one widened+pinned column ({@code a}: INTEGER widened to LONG) and one column that does not widen
     * ({@code b}: KEYWORD in both files) must pin only the widened column in its read schema, and its inferredTypes
     * snapshot must carry the pre-pin type for every column so the pinned-column delta is exactly {@code {a}}.
     */
    public void testUnionByNameTextMultiColumnPartialPinSnapshotsPrePinTypes() {
        List<DatasetField> schema1 = List.of(attr("a", DataType.INTEGER), attr("b", DataType.KEYWORD));
        List<DatasetField> schema2 = List.of(attr("a", DataType.LONG), attr("b", DataType.KEYWORD));

        StoragePath f1 = path("s3://b/f1.csv");
        StoragePath f2 = path("s3://b/f2.csv");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1, "csv"), f2, meta(schema2, "csv"));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING);

        // Only the widened column is retyped in the read schema; the non-widened column stays as inferred.
        assertThat(result.perFileInfo().get(f1).fileSchema().get(0).dataType(), equalTo(DataType.LONG));
        assertThat(result.perFileInfo().get(f1).fileSchema().get(1).dataType(), equalTo(DataType.KEYWORD));
        // The snapshot carries the pre-pin type for every column, so the pinned delta (inferred != fileSchema) is {a}.
        assertThat(result.perFileInfo().get(f1).inferredTypes(), equalTo(Map.of("a", DataType.INTEGER, "b", DataType.KEYWORD)));
    }

    /**
     * A widened column contributed by both a columnar (Parquet) and a text (CSV) file must pin only the text file: the
     * CSV file is pinned to the reconciled type and carries an inferredTypes snapshot, while the Parquet file keeps its
     * footer type plus a post-read cast and carries no snapshot (its stats boundary is the split-level normalize).
     */
    public void testUnionByNameMixedParquetAndCsvPinsOnlyTextFile() {
        List<DatasetField> csvSchema = List.of(attr("val", DataType.INTEGER));
        List<DatasetField> parquetSchema = List.of(attr("val", DataType.LONG));

        StoragePath csv = path("s3://b/a.csv");
        StoragePath parquet = path("s3://b/b.parquet");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(csv, meta(csvSchema, "csv"), parquet, meta(parquetSchema, "parquet"));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING);

        assertThat(result.unifiedSchema().get(0).dataType(), equalTo(DataType.LONG));
        // CSV file: pinned to LONG, no cast, carries the pre-pin snapshot.
        assertThat(result.perFileInfo().get(csv).fileSchema().get(0).dataType(), equalTo(DataType.LONG));
        assertThat(result.perFileInfo().get(csv).mapping().cast(0), nullValue());
        assertThat(result.perFileInfo().get(csv).inferredTypes(), equalTo(Map.of("val", DataType.INTEGER)));
        // Parquet file: already LONG, self-typed read, no pin, no snapshot.
        assertThat(result.perFileInfo().get(parquet).fileSchema().get(0).dataType(), equalTo(DataType.LONG));
        assertThat(result.perFileInfo().get(parquet).inferredTypes(), nullValue());
    }

    // === Warning helpers ===
    //
    // Reconciliation hands every notice to the caller's sink; tests collect them in a list. assertNoResponseWarnings
    // pins that nothing leaks onto this thread's response headers on the way.

    private void assertNoResponseWarnings() {
        assertNull(
            "expected no Warning headers, found: " + threadContext.getResponseHeaders().get("Warning"),
            threadContext.getResponseHeaders().get("Warning")
        );
    }

    /**
     * Asserts every needle appears somewhere in the emitted warnings (summary + details
     * concatenated). Conjunctive: all needles must be present.
     */
    private void assertWarningMentionsAll(List<String> warnings, String... needles) {
        assertFalse("expected at least one warning, got none", warnings.isEmpty());
        String joined = String.join(" || ", warnings);
        for (String needle : needles) {
            assertTrue("warning [" + joined + "] should mention [" + needle + "]", joined.contains(needle));
        }
    }

    // === Helpers ===

    public void testUnionByNameSharesFileSchemasAcrossFiles() {
        SchemaInterner interner = new SchemaInterner(null, 0);
        List<DatasetField> schemaA = List.of(attr("id", DataType.LONG), attr("name", DataType.KEYWORD));
        List<DatasetField> schemaB = List.of(attr("id", DataType.LONG), attr("name", DataType.KEYWORD));
        List<DatasetField> schemaC = List.of(attr("id", DataType.LONG), attr("name", DataType.KEYWORD), attr("extra", DataType.INTEGER));
        assertNotSame(schemaA.get(0), schemaB.get(0));

        StoragePath a = path("s3://b/a.parquet");
        StoragePath b = path("s3://b/b.parquet");
        StoragePath c = path("s3://b/c.parquet");
        Map<StoragePath, SourceMetadata> metadata = new LinkedHashMap<>();
        metadata.put(a, meta(schemaA));
        metadata.put(b, meta(schemaB));
        metadata.put(c, meta(schemaC));

        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING, interner);
        SchemaReconciliation.FileSchemaInfo infoA = result.perFileInfo().get(a);
        SchemaReconciliation.FileSchemaInfo infoB = result.perFileInfo().get(b);
        SchemaReconciliation.FileSchemaInfo infoC = result.perFileInfo().get(c);

        assertSame(infoA.fileSchema().attributes(), infoB.fileSchema().attributes());
        assertSame(infoA.mapping(), infoB.mapping());
        assertNotSame(infoA.fileSchema().attributes(), infoC.fileSchema().attributes());
        assertSame(infoA.fileSchema().attributes().get(0), infoC.fileSchema().attributes().get(0));
        assertSame(infoA.fileSchema().attributes().get(1), infoC.fileSchema().attributes().get(1));
        assertNotSame(infoA, infoC);
    }

    public void testStrictSharesFileSchemasAcrossFiles() {
        SchemaInterner interner = new SchemaInterner(null, 0);
        List<DatasetField> schemaA = List.of(attr("id", DataType.LONG), attr("name", DataType.KEYWORD));
        List<DatasetField> schemaB = List.of(attr("id", DataType.LONG), attr("name", DataType.KEYWORD));
        assertNotSame(schemaA.get(0), schemaB.get(0));

        StoragePath a = path("s3://b/a.parquet");
        StoragePath b = path("s3://b/b.parquet");
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileStrict(
            a,
            orderedMap(a, meta(schemaA), b, meta(schemaB)),
            interner
        );
        SchemaReconciliation.FileSchemaInfo infoA = result.perFileInfo().get(a);
        SchemaReconciliation.FileSchemaInfo infoB = result.perFileInfo().get(b);
        assertSame(infoA.fileSchema().attributes(), infoB.fileSchema().attributes());
        assertSame(infoA.mapping(), infoB.mapping());
        assertNotSame(infoA, infoB);
    }

    /**
     * File schemas share field instances across files; compare the per-file inputs by value.
     */
    private static void assertEqualsIgnoringIds(List<DatasetField> expected, List<DatasetField> actual) {
        assertEquals(expected.size(), actual.size());
        for (int i = 0; i < expected.size(); i++) {
            DatasetField left = expected.get(i);
            DatasetField right = actual.get(i);
            assertTrue("[" + left + "] vs [" + right + "]", left.equals(right));
        }
    }

    private static DatasetField attr(String name, DataType type) {
        return datasetColumn(name, type, false);
    }

    private static DatasetField attrNullable(String name, DataType type, Nullability nullability) {
        return datasetColumn(name, type, nullability != Nullability.FALSE);
    }

    private static StoragePath path(String s) {
        return StoragePath.of(s);
    }

    private static SourceMetadata meta(List<DatasetField> schema) {
        return new SimpleMetadata(schema, "parquet", List.of());
    }

    /** Like {@link #meta(List)} but with an explicit {@code sourceType}, e.g. {@code "ndjson"}. */
    private static SourceMetadata meta(List<DatasetField> schema, String sourceType) {
        return new SimpleMetadata(schema, sourceType, List.of());
    }

    /** Like {@link #meta(List)} but carrying a within-file widening record, as a CSV/TSV/NDJSON reader would report it. */
    private static SourceMetadata metaWithWidenedColumns(List<DatasetField> schema, List<WidenedColumn> widenedColumns) {
        return new SimpleMetadata(schema, "csv", widenedColumns);
    }

    private static Map<StoragePath, SourceMetadata> orderedMap(StoragePath k1, SourceMetadata v1, StoragePath k2, SourceMetadata v2) {
        Map<StoragePath, SourceMetadata> map = new LinkedHashMap<>();
        map.put(k1, v1);
        map.put(k2, v2);
        return map;
    }

    private static class SimpleMetadata implements SourceMetadata {
        private final List<DatasetField> schema;
        private final String sourceType;
        private final List<WidenedColumn> widenedColumns;

        SimpleMetadata(List<DatasetField> schema, String sourceType, List<WidenedColumn> widenedColumns) {
            this.schema = schema;
            this.sourceType = sourceType;
            this.widenedColumns = widenedColumns;
        }

        @Override
        public List<DatasetField> schema() {
            return schema;
        }

        @Override
        public String sourceType() {
            return sourceType;
        }

        @Override
        public String location() {
            return "test";
        }

        @Override
        public List<WidenedColumn> widenedColumns() {
            return widenedColumns;
        }
    }

    /**
     * The keyword-widening warning goes to the supplied sink and nowhere else. The resolver passes its buffered sink
     * because reconciliation runs on its executor chain, where a response header is lost.
     */
    public void testUnionByNameKeywordWideningWarningGoesToSink() {
        StoragePath f1 = path("s3://b/f1.csv");
        StoragePath f2 = path("s3://b/f2.csv");
        Map<StoragePath, SourceMetadata> metadata = orderedMap(
            f1,
            meta(List.of(attr("col", DataType.INTEGER))),
            f2,
            meta(List.of(attr("col", DataType.KEYWORD)))
        );
        List<String> sink = new ArrayList<>();

        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, sink::add);

        assertEquals(DataType.KEYWORD, result.unifiedSchema().attributes().get(0).dataType());
        assertThat(sink, hasItem(containsString("Columns whose type differs between files are read as [keyword]")));
        assertThat(sink, hasItem(containsString("col")));
        assertNoResponseWarnings();
    }

    /**
     * Resolution keys a per-file schema map over the listing it held. Under the modes that answer a schema from part
     * of a dataset, that listing is a prefix, and a file with no entry is read under its own schema instead of the
     * one every file is pinned to — which is the opposite of what those modes promise.
     */
    public void testFilesTheResolverNeverListedAreReadUnderTheDatasetsSchema() {
        ExternalSchema anchor = new ExternalSchema(List.of(datasetColumn("v", DataType.LONG, false)));
        ColumnMapping mapping = new ColumnMapping(new int[] { 0 }, null);
        StoragePath resolved = StoragePath.of("s3://b/a.parquet");
        StoragePath discovered = StoragePath.of("s3://b/b.parquet");
        // The resolved file also carries a harvest, which the unlisted one cannot have.
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> known = Map.of(
            resolved,
            new SchemaReconciliation.FileSchemaInfo(anchor, mapping, null, Map.of("v", DataType.INTEGER))
        );

        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> pinned = SchemaReconciliation.pinnedOver(
            known,
            GlobExpander.fileListOf(
                List.of(new StorageEntry(resolved, 1, Instant.EPOCH), new StorageEntry(discovered, 1, Instant.EPOCH)),
                "s3://b/*.parquet"
            )
        );

        assertEquals(2, pinned.size());
        assertSame("a file the resolver listed keeps its own entry", known.get(resolved), pinned.get(resolved));
        SchemaReconciliation.FileSchemaInfo filled = pinned.get(discovered);
        assertSame("and one it did not reads under the same schema", anchor, filled.fileSchema());
        assertSame(mapping, filled.mapping());
        assertNull("with no harvest, because nobody harvested it", filled.statistics());
        assertNull(filled.inferredTypes());
    }

    /** Every file already keyed: the map is the answer, untouched. */
    public void testACompleteSchemaMapIsLeftAlone() {
        ExternalSchema anchor = new ExternalSchema(List.of(datasetColumn("v", DataType.LONG, false)));
        StoragePath only = StoragePath.of("s3://b/a.parquet");
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> known = Map.of(
            only,
            new SchemaReconciliation.FileSchemaInfo(anchor, null, null)
        );

        assertSame(
            known,
            SchemaReconciliation.pinnedOver(known, GlobExpander.fileListOf(List.of(new StorageEntry(only, 1, Instant.EPOCH)), "s3://b/*"))
        );
    }

    /** No map at all means no file was pinned, so there is no dataset-wide schema to extend. */
    public void testAnEmptySchemaMapStaysEmpty() {
        assertSame(
            Map.of(),
            SchemaReconciliation.pinnedOver(
                Map.of(),
                GlobExpander.fileListOf(List.of(new StorageEntry(StoragePath.of("s3://b/a.parquet"), 1, Instant.EPOCH)), "s3://b/*")
            )
        );
    }

    /**
     * Per-file read schemas mean the listing covered every file, because the modes that read them all are the modes
     * that list them all. A map like that with a file missing is a contradiction, and filling it by picking one
     * file's schema for another's would be a silent wrong read.
     */
    public void testPerFileSchemasCannotBeExtendedToAFileNobodyListed() {
        StoragePath first = StoragePath.of("s3://b/a.parquet");
        StoragePath second = StoragePath.of("s3://b/b.parquet");
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> perFile = Map.of(
            first,
            new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(datasetColumn("v", DataType.LONG, false))), null, null),
            second,
            new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(datasetColumn("w", DataType.KEYWORD, false))), null, null)
        );

        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> SchemaReconciliation.pinnedOver(
                perFile,
                GlobExpander.fileListOf(
                    List.of(
                        new StorageEntry(first, 1, Instant.EPOCH),
                        new StorageEntry(second, 1, Instant.EPOCH),
                        new StorageEntry(StoragePath.of("s3://b/c.parquet"), 1, Instant.EPOCH)
                    ),
                    "s3://b/*.parquet"
                )
            )
        );
        assertThat(e.getMessage(), containsString("per-file read schemas"));
    }

    private static DatasetField listOfStructs(String name, DatasetField... fields) {
        Map<String, DatasetField> byName = new HashMap<>();
        for (DatasetField field : fields) {
            byName.put(field.name(), field);
        }
        return DatasetField.list(name, true, DatasetField.struct("e", true, byName));
    }

    private static DatasetField below(String name, DataType type) {
        return DatasetField.value(name, type, true);
    }

    private static ExternalSchema unionOf(List<DatasetField> first, List<DatasetField> second) {
        Map<StoragePath, SourceMetadata> metadata = orderedMap(
            path("s3://b/a.parquet"),
            meta(first),
            path("s3://b/b.parquet"),
            meta(second)
        );
        return SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING).unifiedSchema();
    }

    /** Two lists of structs join their fields: one both have is widened, one only one has is kept. */
    public void testUnionJoinsTheFieldsOfAListOfStructs() {
        ExternalSchema union = unionOf(
            List.of(listOfStructs("answers", below("type", DataType.KEYWORD), below("ttl", DataType.INTEGER))),
            List.of(
                listOfStructs("answers", below("type", DataType.KEYWORD), below("ttl", DataType.LONG), below("rdata", DataType.KEYWORD))
            )
        );
        assertEquals(
            new ExternalSchema(
                List.of(
                    listOfStructs("answers", below("type", DataType.KEYWORD), below("ttl", DataType.LONG), below("rdata", DataType.KEYWORD))
                )
            ),
            union
        );
    }

    /** Joining goes to every level: a struct in a struct, a list in a struct, a map's key and value. */
    public void testUnionJoinsAtEveryLevel() {
        DatasetField key = below("k", DataType.KEYWORD);
        DatasetField first = listOfStructs(
            "orders",
            DatasetField.struct("buyer", true, Map.of("id", below("id", DataType.INTEGER))),
            listOfStructs("items", below("sku", DataType.KEYWORD)),
            DatasetField.map("tags", true, key, below("v", DataType.INTEGER))
        );
        DatasetField second = listOfStructs(
            "orders",
            DatasetField.struct("buyer", true, Map.of("name", below("name", DataType.KEYWORD))),
            listOfStructs("items", below("qty", DataType.INTEGER)),
            DatasetField.map("tags", true, key, below("v", DataType.LONG))
        );
        DatasetField expected = listOfStructs(
            "orders",
            DatasetField.struct("buyer", true, Map.of("id", below("id", DataType.INTEGER), "name", below("name", DataType.KEYWORD))),
            listOfStructs("items", below("sku", DataType.KEYWORD), below("qty", DataType.INTEGER)),
            DatasetField.map("tags", true, key, below("v", DataType.LONG))
        );
        assertEquals(new ExternalSchema(List.of(expected)), unionOf(List.of(first), List.of(second)));
    }

    private static final String UNSUPPORTED_SUMMARY =
        "Columns that differ in kind between files, or are [unsupported] in only some, are read as [unsupported]; "
            + "set [schema_resolution] to [strict] to fail instead";

    /** The union of files {@code a.parquet}, {@code b.parquet} and so on, each of one column, and the warnings it gives. */
    private static ExternalSchema unionOf(List<String> warnings, DatasetField... columns) {
        Map<StoragePath, SourceMetadata> metadata = new LinkedHashMap<>();
        for (int i = 0; i < columns.length; i++) {
            metadata.put(path("s3://b/" + (char) ('a' + i) + ".parquet"), meta(List.of(columns[i])));
        }
        return SchemaReconciliation.reconcileUnionByName(metadata, warnings::add).unifiedSchema();
    }

    /**
     * A column the files have as different kinds of thing, or that only some have as unsupported, is unsupported with
     * nothing below it, in either order of the files, and a warning says what each file has.
     */
    public void testUnionOfDifferentKindsIsUnsupportedWithAWarning() {
        DatasetField list = listOfStructs("x", below("a", DataType.LONG));
        DatasetField map = DatasetField.map("x", true, below("k", DataType.KEYWORD), below("v", DataType.LONG));
        DatasetField value = DatasetField.value("x", DataType.KEYWORD, true);
        DatasetField unsupportedValue = DatasetField.value("x", DataType.UNSUPPORTED, true);
        DatasetField[][] pairs = {
            { list, map },
            { value, list },
            { value, map },
            { unsupportedValue, value },
            { unsupportedValue, list } };
        String[][] names = {
            { "list", "map" },
            { "keyword", "list" },
            { "keyword", "map" },
            { "unsupported", "keyword" },
            { "unsupported", "list" } };
        for (int i = 0; i < pairs.length; i++) {
            for (int first = 0; first < 2; first++) {
                int second = 1 - first;
                List<String> warnings = new ArrayList<>();
                assertEquals(new ExternalSchema(List.of(unsupportedValue)), unionOf(warnings, pairs[i][first], pairs[i][second]));
                String a = names[i][first];
                String b = names[i][second];
                assertEquals(
                    List.of(UNSUPPORTED_SUMMARY, "column [x]: a.parquet (" + a + "), b.parquet (" + b + "); types [" + a + ", " + b + "]"),
                    warnings
                );
            }
        }
        // A third file that agrees with the first does not bring the description back.
        List<String> warnings = new ArrayList<>();
        assertEquals(new ExternalSchema(List.of(unsupportedValue)), unionOf(warnings, list, map, list));
        assertEquals(
            List.of(UNSUPPORTED_SUMMARY, "column [x]: a.parquet (list), b.parquet (map), c.parquet (list); types [list, map]"),
            warnings
        );
    }

    /** A column that is unsupported in every file that has it is no disagreement, and nor are lists that hold different fields. */
    public void testUnionOfAgreeingUnsupportedColumnsGivesNoWarning() {
        DatasetField unsupportedValue = DatasetField.value("x", DataType.UNSUPPORTED, true);
        assertEquals(
            new ExternalSchema(List.of(unsupportedValue)),
            unionOf(List.of(unsupportedValue), List.of(DatasetField.value("x", DataType.UNSUPPORTED, false)))
        );
        DatasetField list = listOfStructs("x", below("a", DataType.LONG));
        assertEquals(new ExternalSchema(List.of(list)), unionOf(List.of(list), List.of(list)));
        assertEquals(
            new ExternalSchema(List.of(listOfStructs("x", below("a", DataType.LONG), below("b", DataType.LONG)))),
            unionOf(List.of(list), List.of(listOfStructs("x", below("b", DataType.LONG))))
        );
    }

    /** A column of four files names the first three and counts the rest, as the other warnings do. */
    public void testUnsupportedWarningQuotesFirstThreeFilesThenMore() {
        DatasetField list = listOfStructs("x", below("a", DataType.LONG));
        List<String> warnings = new ArrayList<>();
        unionOf(warnings, list, list, list, below("x", DataType.LONG));
        assertEquals(
            List.of(UNSUPPORTED_SUMMARY, "column [x]: a.parquet (list), b.parquet (list), c.parquet (list), +1 more; types [list, long]"),
            warnings
        );
    }

    /** The merged column does not depend on the order the files come in. */
    public void testUnionDoesNotDependOnFileOrder() {
        DatasetField list = listOfStructs("x", below("a", DataType.LONG));
        DatasetField map = DatasetField.map("x", true, below("k", DataType.KEYWORD), below("v", DataType.LONG));
        List<List<DatasetField>> columns = List.of(
            List.of(below("x", DataType.LONG), list, below("x", DataType.LONG)),
            List.of(list, below("x", DataType.KEYWORD), below("x", DataType.KEYWORD)),
            List.of(list, map, below("x", DataType.INTEGER)),
            // The same below a column: a field that is a value in two files and a list in the third.
            List.of(
                listOfStructs("x", below("a", DataType.LONG)),
                listOfStructs("x", listOfStructs("a", below("n", DataType.LONG))),
                listOfStructs("x", below("a", DataType.LONG))
            )
        );
        int[][] orders = { { 0, 1, 2 }, { 0, 2, 1 }, { 1, 0, 2 }, { 1, 2, 0 }, { 2, 0, 1 }, { 2, 1, 0 } };
        for (List<DatasetField> files : columns) {
            ExternalSchema expected = null;
            for (int[] order : orders) {
                Map<StoragePath, SourceMetadata> metadata = new LinkedHashMap<>();
                for (int i = 0; i < order.length; i++) {
                    metadata.put(path("s3://b/" + i + ".parquet"), meta(List.of(files.get(order[i]))));
                }
                ExternalSchema merged = SchemaReconciliation.reconcileUnionByName(metadata, warning -> {}).unifiedSchema();
                if (expected == null) {
                    expected = merged;
                }
                assertEquals(files + " in order " + Arrays.toString(order), expected, merged);
            }
        }
        // And the conflict is unsupported, not what a later file would widen it to.
        List<String> warnings = new ArrayList<>();
        assertEquals(
            new ExternalSchema(List.of(below("x", DataType.UNSUPPORTED))),
            unionOf(warnings, below("x", DataType.LONG), list, below("x", DataType.LONG))
        );
        assertEquals(
            List.of(UNSUPPORTED_SUMMARY, "column [x]: a.parquet (long), b.parquet (list), c.parquet (long); types [long, list]"),
            warnings
        );
    }

    /** A file whose column is a value where the merged column is unsupported is not asked to cast it: it reads as missing. */
    public void testFileIsNotCastToAnUnsupportedColumn() {
        StoragePath values = path("s3://b/a.parquet");
        StoragePath lists = path("s3://b/b.parquet");
        Map<StoragePath, SourceMetadata> metadata = orderedMap(
            values,
            meta(List.of(attr("id", DataType.LONG), below("x", DataType.INTEGER))),
            lists,
            meta(List.of(attr("id", DataType.LONG), listOfStructs("x", below("a", DataType.LONG))))
        );
        List<String> warnings = new ArrayList<>();
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, warnings::add);
        assertEquals(List.of(UNSUPPORTED_SUMMARY, "column [x]: a.parquet (integer), b.parquet (list); types [integer, list]"), warnings);
        assertEquals(DataType.UNSUPPORTED, result.unifiedSchema().get(1).dataType());
        for (StoragePath file : List.of(values, lists)) {
            ColumnMapping mapping = result.perFileInfo().get(file).mapping();
            assertEquals(0, mapping.localIndex(0));
            assertNull(mapping.cast(0));
            assertNull(mapping.cast(1));
        }
        assertEquals(-1, result.perFileInfo().get(values).mapping().localIndex(1));
        assertEquals(1, result.perFileInfo().get(lists).mapping().localIndex(1));
    }

    /** Below a column the same holds field by field: the rest of the description is kept. Nothing warns about it. */
    public void testUnionOfDifferentKindsBelowAColumnIsUnsupportedThere() {
        DatasetField first = listOfStructs("x", below("a", DataType.LONG), below("b", DataType.LONG));
        DatasetField second = listOfStructs("x", listOfStructs("a", below("n", DataType.LONG)), below("b", DataType.INTEGER));
        assertEquals(
            new ExternalSchema(List.of(listOfStructs("x", below("a", DataType.UNSUPPORTED), below("b", DataType.LONG)))),
            unionOf(List.of(first), List.of(second))
        );
    }

    /**
     * A field that the files describe as a list, a struct and a list again is unsupported from the second file on. It keeps
     * what the merge knew before the second file. It is in all three files, so it is required when each file has it
     * required, and nullable when the first file or the second has it nullable. A field that one file lacks is nullable.
     */
    public void testUnionKeepsCountAndNullabilityWhenAFieldTurnsUnsupported() {
        for (boolean nullableFirst : new boolean[] { false, true }) {
            for (boolean nullableSecond : new boolean[] { false, true }) {
                DatasetField first = DatasetField.list("a", nullableFirst, below("e", DataType.LONG));
                DatasetField second = DatasetField.struct("a", nullableSecond, Map.of("n", below("n", DataType.LONG)));
                DatasetField third = DatasetField.list("a", false, below("e", DataType.LONG));
                DatasetField b = DatasetField.value("b", DataType.LONG, false);
                Map<StoragePath, SourceMetadata> metadata = new LinkedHashMap<>();
                metadata.put(path("s3://b/a.parquet"), meta(List.of(listOfStructs("x", first, b))));
                metadata.put(path("s3://b/b.parquet"), meta(List.of(listOfStructs("x", second, b))));
                metadata.put(path("s3://b/c.parquet"), meta(List.of(listOfStructs("x", third))));
                assertEquals(
                    new ExternalSchema(
                        List.of(
                            listOfStructs(
                                "x",
                                DatasetField.value("a", DataType.UNSUPPORTED, nullableFirst || nullableSecond),
                                DatasetField.value("b", DataType.LONG, true)
                            )
                        )
                    ),
                    SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING).unifiedSchema()
                );
            }
        }
    }

    /** A merge of too many columns is refused when the column that passes the cap is added: the files after that are not looked at. */
    public void testUnionOfTooManyColumnsStopsBeforeTheRemainingFiles() {
        SourceMetadata neverRead = new SimpleMetadata(List.of(), "parquet", List.of()) {
            @Override
            public List<DatasetField> schema() {
                throw new AssertionError("the merge was refused before this file");
            }
        };
        Map<StoragePath, SourceMetadata> metadata = new LinkedHashMap<>();
        metadata.put(path("s3://b/a.parquet"), meta(List.of(attr("a", DataType.LONG))));
        metadata.put(path("s3://b/b.parquet"), meta(List.of(attr("b", DataType.LONG))));
        metadata.put(path("s3://b/c.parquet"), neverRead);
        ExternalClientException e = expectThrows(
            ExternalClientException.class,
            () -> SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING, new SchemaInterner(null, 0), 1)
        );
        assertThat(e.getMessage(), containsString("more than [1] fields"));
        expectThrows(
            AssertionError.class,
            () -> SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING, new SchemaInterner(null, 0), 2)
        );
    }

    /**
     * Whether a merge fits the cap does not depend on the order of the files or of a file's columns. One file has a list
     * of four fields, the other has that column as a value, so the merged column is one unsupported field: the fields
     * the list had part-way through the merge are not counted.
     */
    public void testUnionCapDoesNotDependOnOrder() {
        DatasetField list = listOfStructs("x", below("a", DataType.LONG), below("b", DataType.LONG));
        DatasetField x = below("x", DataType.LONG);
        DatasetField y = below("y", DataType.LONG);
        List<List<List<DatasetField>>> orders = List.of(
            List.of(List.of(list), List.of(y, x)),
            List.of(List.of(list), List.of(x, y)),
            List.of(List.of(y, x), List.of(list)),
            List.of(List.of(x, y), List.of(list))
        );
        for (List<List<DatasetField>> files : orders) {
            Map<StoragePath, SourceMetadata> metadata = orderedMap(
                path("s3://b/a.parquet"),
                meta(files.get(0)),
                path("s3://b/b.parquet"),
                meta(files.get(1))
            );
            for (int cap : new int[] { 4, 2 }) {
                ExternalSchema merged = SchemaReconciliation.reconcileUnionByName(metadata, warning -> {}, new SchemaInterner(null, 0), cap)
                    .unifiedSchema();
                assertEquals(files.toString(), Set.of(below("x", DataType.UNSUPPORTED), y), Set.copyOf(merged.attributes()));
            }
            expectThrows(
                ExternalClientException.class,
                () -> SchemaReconciliation.reconcileUnionByName(metadata, warning -> {}, new SchemaInterner(null, 0), 1)
            );
        }
    }

    /** A file that holds part of what is merged so far changes nothing. */
    public void testUnionWithASubsetFileChangesNothing() {
        DatasetField key = below("k", DataType.KEYWORD);
        DatasetField wide = listOfStructs(
            "x",
            below("a", DataType.LONG),
            DatasetField.struct("s", true, Map.of("p", below("p", DataType.LONG), "q", below("q", DataType.LONG))),
            DatasetField.map("m", true, key, below("v", DataType.LONG)),
            below("u", DataType.UNSUPPORTED)
        );
        DatasetField subset = listOfStructs(
            "x",
            DatasetField.value("a", DataType.INTEGER, false),
            DatasetField.struct("s", false, Map.of("p", below("p", DataType.LONG))),
            DatasetField.map("m", false, key, below("v", DataType.INTEGER)),
            below("u", DataType.LONG)
        );
        List<String> warnings = new ArrayList<>();
        assertEquals(new ExternalSchema(List.of(wide)), unionOf(warnings, wide, subset));
        assertEquals(new ExternalSchema(List.of(wide)), unionOf(warnings, wide, subset, subset, wide));
        assertEquals(List.of(), warnings);
        assertEquals(new ExternalSchema(List.of(wide)), unionOf(warnings, subset, wide));
    }

    /**
     * For random descriptions of one column, the merge is the same in either order, merging a file in again changes
     * nothing, and a field is nullable exactly when either file has it nullable or one lacks it.
     */
    public void testUnionOfRandomColumnsIsOrderIndependentAndIdempotent() {
        for (int i = 0; i < 200; i++) {
            DatasetField a = randomField("x", 3);
            DatasetField b = randomField("x", 3);
            DatasetField ab = unionOf(new ArrayList<>(), a, b).get(0);
            assertEquals(a + " and " + b, ab, unionOf(new ArrayList<>(), b, a).get(0));
            assertEquals(a + " and " + b, ab, unionOf(new ArrayList<>(), ab, a, b).get(0));
            assertEquals(a.nullable() || b.nullable(), ab.nullable());
        }
    }

    private static DatasetField randomField(String name, int depth) {
        boolean nullable = randomBoolean();
        return switch (depth == 0 ? 0 : between(0, 3)) {
            case 1 -> {
                Map<String, DatasetField> fields = new HashMap<>();
                for (String field : randomSubsetOf(List.of("a", "b", "c"))) {
                    fields.put(field, randomField(field, depth - 1));
                }
                yield DatasetField.struct(name, nullable, fields);
            }
            case 2 -> DatasetField.list(name, nullable, randomField("e", depth - 1));
            case 3 -> DatasetField.map(name, nullable, randomField("k", depth - 1), randomField("v", depth - 1));
            default -> DatasetField.value(
                name,
                randomFrom(DataType.INTEGER, DataType.LONG, DataType.DOUBLE, DataType.KEYWORD, DataType.UNSUPPORTED),
                nullable
            );
        };
    }

    /** Many files, each with fields of its own beside one they share: every field is kept, and only the shared one is never null. */
    public void testUnionOfManyFilesWithFieldsOfTheirOwn() {
        int files = 500;
        Map<StoragePath, SourceMetadata> metadata = new LinkedHashMap<>();
        Map<String, DatasetField> expected = new HashMap<>();
        DatasetField shared = DatasetField.value("shared", DataType.LONG, false);
        expected.put("shared", shared);
        for (int i = 0; i < files; i++) {
            DatasetField[] fields = new DatasetField[21];
            fields[0] = shared;
            for (int f = 1; f < fields.length; f++) {
                String name = "f" + i + "_" + f;
                fields[f] = DatasetField.value(name, DataType.LONG, false);
                expected.put(name, below(name, DataType.LONG));
            }
            metadata.put(path("s3://b/" + i + ".parquet"), meta(List.of(listOfStructs("x", fields))));
        }
        ExternalSchema merged = SchemaReconciliation.reconcileUnionByName(metadata, warning -> {}).unifiedSchema();
        assertEquals(expected, elementOf(merged.get(0)).children());
    }

    /** A struct field only one file has is nullable in the merged struct, and one both have is nullable if either is. */
    public void testUnionMakesAFieldOnlyOneFileHasNullable() {
        DatasetField first = listOfStructs(
            "x",
            DatasetField.value("both", DataType.LONG, false),
            DatasetField.value("onlyFirst", DataType.LONG, false),
            DatasetField.value("either", DataType.LONG, false)
        );
        DatasetField second = listOfStructs(
            "x",
            DatasetField.value("both", DataType.LONG, false),
            DatasetField.value("onlySecond", DataType.LONG, false),
            DatasetField.value("either", DataType.LONG, true)
        );
        DatasetField merged = listOfStructs(
            "x",
            DatasetField.value("both", DataType.LONG, false),
            DatasetField.value("onlyFirst", DataType.LONG, true),
            DatasetField.value("onlySecond", DataType.LONG, true),
            DatasetField.value("either", DataType.LONG, true)
        );
        assertEquals(new ExternalSchema(List.of(merged)), unionOf(List.of(first), List.of(second)));
        assertEquals(new ExternalSchema(List.of(merged)), unionOf(List.of(second), List.of(first)));
    }

    /** A file without the column makes the column nullable, and nothing below it: where the column is, its fields are too. */
    public void testUnionKeepsNullabilityBelowAColumnAFileLacks() {
        DatasetField element = DatasetField.struct(
            DatasetField.ELEMENT_NAME,
            false,
            Map.of("a", DatasetField.value("a", DataType.LONG, false))
        );
        DatasetField id = DatasetField.value("id", DataType.LONG, false);
        ExternalSchema merged = new ExternalSchema(List.of(id, DatasetField.list("x", true, element)));
        assertEquals(merged, unionOf(List.of(id, DatasetField.list("x", false, element)), List.of(id)));
    }

    /** The same one level further down: a field is compared with the structs, lists and maps it can be in, not with the files. */
    public void testUnionKeepsNullabilityBelowAFieldAFileLacks() {
        DatasetField a = DatasetField.value("a", DataType.LONG, false);
        DatasetField struct = DatasetField.struct("s", false, Map.of("a", a));
        DatasetField list = DatasetField.list("l", false, DatasetField.value(DatasetField.ELEMENT_NAME, DataType.LONG, false));
        DatasetField map = DatasetField.map(
            "m",
            false,
            DatasetField.value(DatasetField.KEY_NAME, DataType.KEYWORD, false),
            DatasetField.value(DatasetField.VALUE_NAME, DataType.LONG, false)
        );
        DatasetField full = listOfStructs("x", a, struct, list, map);
        DatasetField merged = listOfStructs("x", a, struct.withNullability(true), list.withNullability(true), map.withNullability(true));
        assertEquals(new ExternalSchema(List.of(merged)), unionOf(List.of(full), List.of(listOfStructs("x", a))));
        assertEquals(new ExternalSchema(List.of(merged)), unionOf(List.of(listOfStructs("x", a)), List.of(full)));
    }

    /** A list or a map only one file has is kept as that file describes it. */
    public void testUnionKeepsAColumnOnlyOneFileHas() {
        DatasetField list = listOfStructs("items", below("a", DataType.LONG));
        DatasetField map = DatasetField.map("attrs", true, below("k", DataType.KEYWORD), below("v", DataType.LONG));
        assertEquals(
            new ExternalSchema(List.of(DatasetField.value("id", DataType.LONG, false), list, map)),
            unionOf(
                List.of(DatasetField.value("id", DataType.INTEGER, false), list),
                List.of(DatasetField.value("id", DataType.LONG, false), map)
            )
        );
    }

    /** The fields below the merged columns count towards the cap with the columns. */
    public void testUnionRefusesMergedFieldsOverCap() {
        // answers, its element, and three fields once joined: five fields, and the id column makes six.
        Map<StoragePath, SourceMetadata> metadata = orderedMap(
            path("s3://b/a.parquet"),
            meta(
                List.of(
                    attr("id", DataType.INTEGER),
                    listOfStructs("answers", below("type", DataType.KEYWORD), below("ttl", DataType.LONG))
                )
            ),
            path("s3://b/b.parquet"),
            meta(List.of(attr("id", DataType.INTEGER), listOfStructs("answers", below("rdata", DataType.KEYWORD))))
        );
        ExternalClientException e = expectThrows(
            ExternalClientException.class,
            () -> SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING, new SchemaInterner(null, 0), 5)
        );
        assertThat(e.getMessage(), containsString("more than [5] fields"));
        assertEquals(
            2,
            SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING, new SchemaInterner(null, 0), 6).unifiedSchema().size()
        );
        // A merge that is refused warns about nothing, though the files disagree about a column.
        Map<StoragePath, SourceMetadata> disagreeing = orderedMap(
            path("s3://b/a.parquet"),
            meta(List.of(below("x", DataType.LONG), listOfStructs("answers", below("type", DataType.KEYWORD)))),
            path("s3://b/b.parquet"),
            meta(List.of(listOfStructs("x", below("a", DataType.LONG)), listOfStructs("answers", below("ttl", DataType.LONG))))
        );
        expectThrows(
            ExternalClientException.class,
            () -> SchemaReconciliation.reconcileUnionByName(disagreeing, WarningSinks.FAILING, new SchemaInterner(null, 0), 4)
        );
    }

    /**
     * A file that appears when a dataset is listed again is read under the one schema the files share. Files that differ
     * in type or kind below a column have no such schema, and strict mode refuses them before any listing is repeated.
     */
    public void testFileListedAgainUnderStrictGetsTheSharedSchema() {
        StoragePath f1 = path("s3://b/f1.parquet");
        StoragePath f2 = path("s3://b/f2.parquet");
        StoragePath appeared = path("s3://b/f3.parquet");
        DatasetField answers = listOfStructs("answers", below("type", DataType.KEYWORD));
        FileList listedAgain = GlobExpander.fileListOf(
            List.of(
                new StorageEntry(f1, 1, Instant.EPOCH),
                new StorageEntry(f2, 1, Instant.EPOCH),
                new StorageEntry(appeared, 1, Instant.EPOCH)
            ),
            "s3://b/*.parquet"
        );

        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> agreed = SchemaReconciliation.reconcileStrict(
            f1,
            orderedMap(f1, meta(List.of(answers)), f2, meta(List.of(listOfStructs("answers", below("type", DataType.KEYWORD)))))
        ).perFileInfo();
        assertEquals(new ExternalSchema(List.of(answers)), SchemaReconciliation.pinnedOver(agreed, listedAgain).get(appeared).fileSchema());

        expectThrows(
            IllegalArgumentException.class,
            () -> SchemaReconciliation.reconcileStrict(
                f1,
                orderedMap(f1, meta(List.of(answers)), f2, meta(List.of(listOfStructs("answers", below("ttl", DataType.LONG)))))
            )
        );
    }

    /** The message strict mode refuses {@code second} with, where {@code first} is the reference file's column. */
    private static String strictError(DatasetField first, DatasetField second) {
        StoragePath f1 = path("s3://b/f1.parquet");
        StoragePath f2 = path("s3://b/f2.parquet");
        return expectThrows(
            IllegalArgumentException.class,
            () -> SchemaReconciliation.reconcileStrict(f1, orderedMap(f1, meta(List.of(first)), f2, meta(List.of(second))))
        ).getMessage();
    }

    /** Strict mode compares what is below a column too. */
    public void testStrictRefusesFilesThatDescribeAColumnDifferently() {
        StoragePath f1 = path("s3://b/f1.parquet");
        StoragePath f2 = path("s3://b/f2.parquet");
        DatasetField both = listOfStructs("answers", below("type", DataType.KEYWORD), below("ttl", DataType.LONG));
        DatasetField one = listOfStructs("answers", below("type", DataType.KEYWORD));
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> SchemaReconciliation.reconcileStrict(f1, orderedMap(f1, meta(List.of(both)), f2, meta(List.of(one))))
        );
        String fix = "; set [schema_resolution] to [union_by_name] to merge schemas";
        assertEquals("[f2.parquet] has no column [answers.ttl], which [f1.parquet] has" + fix, e.getMessage());
        // The other way round it is the reference file that lacks the field.
        e = expectThrows(
            IllegalArgumentException.class,
            () -> SchemaReconciliation.reconcileStrict(f1, orderedMap(f1, meta(List.of(one)), f2, meta(List.of(both))))
        );
        assertEquals("[f1.parquet] has no column [answers.ttl], which [f2.parquet] has" + fix, e.getMessage());
        // A field of another type is named by its path, with the two types and nothing else of the column.
        DatasetField narrower = listOfStructs("answers", below("type", DataType.KEYWORD), below("ttl", DataType.INTEGER));
        e = expectThrows(
            IllegalArgumentException.class,
            () -> SchemaReconciliation.reconcileStrict(f1, orderedMap(f1, meta(List.of(both)), f2, meta(List.of(narrower))))
        );
        assertEquals("[f2.parquet]: column [answers.ttl] is [integer], in [f1.parquet] it is [long]" + fix, e.getMessage());
        DatasetField map = DatasetField.map("answers", true, below("k", DataType.KEYWORD), below("v", DataType.LONG));
        e = expectThrows(
            IllegalArgumentException.class,
            () -> SchemaReconciliation.reconcileStrict(f1, orderedMap(f1, meta(List.of(both)), f2, meta(List.of(map))))
        );
        assertEquals("[f2.parquet]: column [answers] is [map], in [f1.parquet] it is [list]" + fix, e.getMessage());
        // A map's key and value and a list's element have no name, so the message says which of them differs.
        DatasetField intKeys = DatasetField.map("answers", true, below("k", DataType.INTEGER), below("v", DataType.LONG));
        DatasetField intValues = DatasetField.map("answers", true, below("k", DataType.KEYWORD), below("v", DataType.INTEGER));
        e = expectThrows(
            IllegalArgumentException.class,
            () -> SchemaReconciliation.reconcileStrict(f1, orderedMap(f1, meta(List.of(map)), f2, meta(List.of(intKeys))))
        );
        assertEquals("[f2.parquet]: column [answers] key is [integer], in [f1.parquet] it is [keyword]" + fix, e.getMessage());
        e = expectThrows(
            IllegalArgumentException.class,
            () -> SchemaReconciliation.reconcileStrict(f1, orderedMap(f1, meta(List.of(map)), f2, meta(List.of(intValues))))
        );
        assertEquals("[f2.parquet]: column [answers] value is [integer], in [f1.parquet] it is [long]" + fix, e.getMessage());
        DatasetField listOfMaps = DatasetField.list("answers", true, map);
        e = expectThrows(
            IllegalArgumentException.class,
            () -> SchemaReconciliation.reconcileStrict(f1, orderedMap(f1, meta(List.of(both)), f2, meta(List.of(listOfMaps))))
        );
        assertEquals("[f2.parquet]: column [answers] element is [map], in [f1.parquet] it is [struct]" + fix, e.getMessage());
        // Further down every step is named: a struct's field by its name, an element, a key and a value by those words.
        assertEquals(
            "[f2.parquet]: column [m] element element is [integer], in [f1.parquet] it is [long]" + fix,
            strictError(
                DatasetField.list("m", true, DatasetField.list("e", true, below("e", DataType.LONG))),
                DatasetField.list("m", true, DatasetField.list("e", true, below("e", DataType.INTEGER)))
            )
        );
        DatasetField key = below("k", DataType.KEYWORD);
        assertEquals(
            "[f2.parquet] has no column [m] value [b], which [f1.parquet] has" + fix,
            strictError(
                DatasetField.map(
                    "m",
                    true,
                    key,
                    DatasetField.struct("v", true, Map.of("a", below("a", DataType.LONG), "b", below("b", DataType.LONG)))
                ),
                DatasetField.map("m", true, key, DatasetField.struct("v", true, Map.of("a", below("a", DataType.LONG))))
            )
        );
        assertEquals(
            "[f2.parquet]: column [m] value [a] is [integer], in [f1.parquet] it is [long]" + fix,
            strictError(
                DatasetField.map("m", true, key, DatasetField.struct("v", true, Map.of("a", below("a", DataType.LONG)))),
                DatasetField.map("m", true, key, DatasetField.struct("v", true, Map.of("a", below("a", DataType.INTEGER))))
            )
        );
        assertEquals(
            "[f2.parquet]: column [answers.addr.city] is [long], in [f1.parquet] it is [keyword]" + fix,
            strictError(
                listOfStructs("answers", DatasetField.struct("addr", true, Map.of("city", below("city", DataType.KEYWORD)))),
                listOfStructs("answers", DatasetField.struct("addr", true, Map.of("city", below("city", DataType.LONG))))
            )
        );
        // A list inside a struct inside a list, then a map's key: the struct's element is not named, the rest is.
        assertEquals(
            "[f2.parquet]: column [answers.tags] element key is [integer], in [f1.parquet] it is [keyword]" + fix,
            strictError(
                listOfStructs("answers", DatasetField.list("tags", true, DatasetField.map("e", true, key, key))),
                listOfStructs("answers", DatasetField.list("tags", true, DatasetField.map("e", true, below("k", DataType.INTEGER), key)))
            )
        );
        // Of several fields that differ, the first by name is the one reported.
        DatasetField several = listOfStructs(
            "answers",
            below("type", DataType.LONG),
            below("ttl", DataType.KEYWORD),
            below("class", DataType.KEYWORD),
            below("extra", DataType.KEYWORD)
        );
        e = expectThrows(
            IllegalArgumentException.class,
            () -> SchemaReconciliation.reconcileStrict(f1, orderedMap(f1, meta(List.of(both)), f2, meta(List.of(several))))
        );
        assertEquals("[f1.parquet] has no column [answers.class], which [f2.parquet] has" + fix, e.getMessage());
        // Nullability is tolerated below a column as it is for one.
        DatasetField required = listOfStructs(
            "answers",
            DatasetField.value("type", DataType.KEYWORD, false),
            DatasetField.value("ttl", DataType.LONG, false)
        );
        assertEquals(
            new ExternalSchema(List.of(both)),
            SchemaReconciliation.reconcileStrict(f1, orderedMap(f1, meta(List.of(both)), f2, meta(List.of(required)))).unifiedSchema()
        );
        assertEquals(
            new ExternalSchema(List.of(both)),
            SchemaReconciliation.reconcileStrict(f1, orderedMap(f1, meta(List.of(both)), f2, meta(List.of(both)))).unifiedSchema()
        );
    }
}
