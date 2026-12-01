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
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.NestedColumns;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.WidenedColumn;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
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
        List<Attribute> schema = List.of(attr("id", DataType.INTEGER), attr("name", DataType.KEYWORD));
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
        List<Attribute> schema1 = List.of(attr("id", DataType.INTEGER), attr("name", DataType.KEYWORD));
        List<Attribute> schema2 = List.of(attr("id", DataType.INTEGER));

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
        List<Attribute> schema1 = List.of(attr("id", DataType.INTEGER), attr("name", DataType.KEYWORD));
        List<Attribute> schema2 = List.of(attr("id", DataType.INTEGER));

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
        List<Attribute> schema1 = List.of(attr("salary", DataType.INTEGER));
        List<Attribute> schema2 = List.of(attr("salary", DataType.LONG));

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
        List<Attribute> schema1 = List.of(attr("col", DataType.INTEGER));
        List<Attribute> schema2 = List.of(attr("col", DataType.KEYWORD));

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
        List<Attribute> schema1 = List.of(attr("id", DataType.INTEGER));
        List<Attribute> schema2 = List.of(attr("key", DataType.INTEGER));

        StoragePath f1 = path("s3://b/f1.parquet");
        StoragePath f2 = path("s3://b/f2.parquet");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1), f2, meta(schema2));

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> SchemaReconciliation.reconcileStrict(f1, metadata));
        assertThat(e.getMessage(), containsString("[key]"));
        assertThat(e.getMessage(), containsString("[id]"));
    }

    public void testStrictNullabilityTolerated() {
        List<Attribute> schema1 = List.of(attrNullable("id", DataType.INTEGER, Nullability.TRUE));
        List<Attribute> schema2 = List.of(attrNullable("id", DataType.INTEGER, Nullability.FALSE));

        StoragePath f1 = path("s3://b/f1.parquet");
        StoragePath f2 = path("s3://b/f2.parquet");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1), f2, meta(schema2));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileStrict(f1, metadata);
        assertThat(result.unifiedSchema().size(), equalTo(1));
    }

    public void testStrictNdJsonPermutedColumnsMappedByName() {
        List<Attribute> dense = List.of(
            attr("ts", DataType.DATETIME),
            attr("error_code", DataType.INTEGER),
            attr("level", DataType.KEYWORD)
        );
        List<Attribute> sparse = List.of(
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
        List<Attribute> dense = List.of(
            attr("ts", DataType.DATETIME),
            attr("error_code", DataType.INTEGER),
            attr("level", DataType.KEYWORD)
        );
        List<Attribute> sparse = List.of(attr("level", DataType.KEYWORD), attr("ts", DataType.DATETIME), attr("error_code", DataType.LONG));
        StoragePath f1 = path("s3://logs/day=1/app.ndjson");
        StoragePath f2 = path("s3://logs/day=2/app.ndjson");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(dense, "ndjson"), f2, meta(sparse, "ndjson"));
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> SchemaReconciliation.reconcileStrict(f1, metadata));

        assertThat(e.getMessage(), containsString("column [error_code]"));
        assertThat(e.getMessage(), containsString("long"));
        assertThat(e.getMessage(), containsString("integer"));
    }

    public void testStrictNdJsonDifferentNameSetRejected() {
        List<Attribute> schema1 = List.of(attr("id", DataType.INTEGER), attr("level", DataType.KEYWORD));
        List<Attribute> schema2 = List.of(attr("id", DataType.INTEGER), attr("message", DataType.KEYWORD));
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
        List<Attribute> schema1 = List.of(attr("id", DataType.INTEGER), attr("level", DataType.KEYWORD));
        List<Attribute> schema2 = List.of(attr("id", DataType.INTEGER));
        StoragePath f1 = path("s3://logs/day=1/app.ndjson");
        StoragePath f2 = path("s3://logs/day=2/app.ndjson");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1, "ndjson"), f2, meta(schema2, "ndjson"));
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> SchemaReconciliation.reconcileStrict(f1, metadata));

        assertThat(e.getMessage(), containsString("[day=2/app.ndjson] has [1] columns, [day=1/app.ndjson] has [2]"));
    }

    public void testStrictOrderedFormatRejectsPermutedColumns() {
        List<Attribute> schema1 = List.of(attr("id", DataType.INTEGER), attr("level", DataType.KEYWORD));
        List<Attribute> schema2 = List.of(attr("level", DataType.KEYWORD), attr("id", DataType.INTEGER));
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
        List<Attribute> schema = List.of(attr("id", DataType.INTEGER), attr("name", DataType.KEYWORD));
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
        assertThat(e.getMessage(), containsString("more than [3] columns"));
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
        List<Attribute> wide = new ArrayList<>(ceiling);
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
        List<Attribute> schema1 = List.of(attr("id", DataType.INTEGER), attr("name", DataType.KEYWORD));
        List<Attribute> schema2 = List.of(attr("id", DataType.INTEGER), attr("name", DataType.KEYWORD), attr("bonus", DataType.DOUBLE));

        StoragePath f1 = path("s3://b/f1.parquet");
        StoragePath f2 = path("s3://b/f2.parquet");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1), f2, meta(schema2));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING);

        assertThat(result.unifiedSchema().size(), equalTo(3));
        assertThat(result.unifiedSchema().get(2).name(), equalTo("bonus"));
        assertThat(result.unifiedSchema().get(2).nullable(), equalTo(Nullability.TRUE));

        ColumnMapping mapping1 = result.perFileInfo().get(f1).mapping();
        assertThat(mapping1, notNullValue());
        assertThat(mapping1.localIndex(2), equalTo(-1));

        ColumnMapping mapping2 = result.perFileInfo().get(f2).mapping();
        assertThat(mapping2, notNullValue());
        assertThat(mapping2.localIndex(2), equalTo(2));
    }

    public void testUnionByNameRemovedColumn() {
        List<Attribute> schema1 = List.of(attr("id", DataType.INTEGER), attr("name", DataType.KEYWORD), attr("dept", DataType.KEYWORD));
        List<Attribute> schema2 = List.of(attr("id", DataType.INTEGER), attr("name", DataType.KEYWORD));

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
        List<Attribute> schema1 = List.of(attr("id", DataType.INTEGER));
        List<Attribute> schema2 = List.of(attr("id", DataType.LONG));

        StoragePath f1 = path("s3://b/f1.parquet");
        StoragePath f2 = path("s3://b/f2.parquet");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1), f2, meta(schema2));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING);

        assertThat(result.unifiedSchema().get(0).dataType(), equalTo(DataType.LONG));

        ColumnMapping mapping1 = result.perFileInfo().get(f1).mapping();
        assertThat(mapping1, equalTo(new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.LONG })));
    }

    public void testUnionByNameTypeWideningIntToDouble() {
        List<Attribute> schema1 = List.of(attr("val", DataType.INTEGER));
        List<Attribute> schema2 = List.of(attr("val", DataType.DOUBLE));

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
        List<Attribute> schema1 = List.of(attr("ts", DataType.DATETIME));
        List<Attribute> schema2 = List.of(attr("ts", DataType.DATE_NANOS));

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
        List<Attribute> schema1 = List.of(attr("val", DataType.LONG));
        List<Attribute> schema2 = List.of(attr("val", DataType.DOUBLE));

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
        List<Attribute> schema1 = List.of(attr("val", DataType.LONG));
        List<Attribute> schema2 = List.of(attr("val", DataType.DOUBLE));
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
        List<Attribute> schema1 = List.of(attr("val", DataType.INTEGER));
        List<Attribute> schema2 = List.of(attr("val", DataType.LONG));
        List<Attribute> schema3 = List.of(attr("val", DataType.DOUBLE));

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
        List<Attribute> schema1 = List.of(attr("val", DataType.LONG));
        List<Attribute> schema2 = List.of(attr("val", DataType.DOUBLE));
        List<Attribute> schema3 = List.of(attr("val", DataType.KEYWORD));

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
        List<Attribute> schema1 = List.of(attr("val", DataType.LONG));
        List<Attribute> schema2 = List.of(attr("val", DataType.DOUBLE));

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
        List<Attribute> schema1 = List.of(attr("b", DataType.INTEGER), attr("a", DataType.KEYWORD));
        List<Attribute> schema2 = List.of(attr("c", DataType.DOUBLE), attr("b", DataType.INTEGER));

        StoragePath f1 = path("s3://b/f1.parquet");
        StoragePath f2 = path("s3://b/f2.parquet");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema1), f2, meta(schema2));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING);

        assertThat(result.unifiedSchema().get(0).name(), equalTo("b"));
        assertThat(result.unifiedSchema().get(1).name(), equalTo("a"));
        assertThat(result.unifiedSchema().get(2).name(), equalTo("c"));
    }

    public void testUnionByNameThreeFilesTransitiveWidening() {
        List<Attribute> schema1 = List.of(attr("val", DataType.INTEGER));
        List<Attribute> schema2 = List.of(attr("val", DataType.INTEGER));
        List<Attribute> schema3 = List.of(attr("val", DataType.LONG));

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
        List<Attribute> scalarFile = List.of(attr("event", DataType.INTEGER), attr("user", DataType.KEYWORD));
        List<Attribute> objectFile = List.of(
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
        List<Attribute> objectFile = List.of(
            attr("event", DataType.INTEGER),
            attr("user.id", DataType.KEYWORD),
            attr("user.tier", DataType.KEYWORD)
        );
        List<Attribute> scalarFile = List.of(attr("event", DataType.INTEGER), attr("user", DataType.KEYWORD));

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
        List<Attribute> scalarFile = List.of(attr("event", DataType.INTEGER), attr("user", DataType.KEYWORD));
        List<Attribute> objectFile = List.of(
            attr("event", DataType.INTEGER),
            attr("user.id", DataType.KEYWORD),
            attr("user.tier", DataType.KEYWORD)
        );
        List<Attribute> bothFile = List.of(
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
        List<Attribute> scalarFile = List.of(attr("event", DataType.INTEGER), attr("user", DataType.KEYWORD));
        List<Attribute> objectFile = List.of(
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
        List<Attribute> scalarFile = List.of(attr("event", DataType.INTEGER), attr("user", DataType.KEYWORD));
        List<Attribute> literalDottedFile = List.of(attr("event", DataType.INTEGER), attr("user.tag", DataType.KEYWORD));

        StoragePath a = path("s3://b/a.csv");
        StoragePath b = path("s3://b/b.csv");
        Map<StoragePath, SourceMetadata> metadata = orderedMap(a, meta(scalarFile, "csv"), b, meta(literalDottedFile, "csv"));
        SchemaReconciliation.Result result = SchemaReconciliation.reconcileUnionByName(metadata, WarningSinks.FAILING);

        assertThat(
            "both the literal [user] and [user.tag] columns must survive independently, not collapse to one shape",
            userFamily(result),
            equalTo(List.of("user", "user.tag"))
        );
        List<Attribute> unifiedAttributes = result.unifiedSchema().attributes();
        assertThat(
            unifiedAttributes.stream().filter(at -> at.name().equals("user")).findFirst().orElseThrow().nullable(),
            equalTo(Nullability.TRUE)
        );
        assertThat(
            unifiedAttributes.stream().filter(at -> at.name().equals("user.tag")).findFirst().orElseThrow().nullable(),
            equalTo(Nullability.TRUE)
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
        List<Attribute> scalarFile = List.of(attr("event", DataType.INTEGER), attr("user", DataType.KEYWORD));
        List<Attribute> objectFile = List.of(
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
        List<Attribute> ndjsonFile = List.of(
            attr("event", DataType.INTEGER),
            attr("user.id", DataType.KEYWORD),
            attr("user.tier", DataType.KEYWORD)
        );
        List<Attribute> csvFile = List.of(attr("event", DataType.INTEGER), attr("user.tag", DataType.KEYWORD));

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
        List<Attribute> schema = List.of(attr("id", DataType.INTEGER), attr("id", DataType.KEYWORD));
        StoragePath f1 = path("s3://b/f1.parquet");

        Map<StoragePath, SourceMetadata> metadata = orderedMap(f1, meta(schema), f1, meta(schema));

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> SchemaReconciliation.reconcileStrict(f1, metadata));
        assertThat(e.getMessage(), containsString("duplicate column name [id]"));
    }

    public void testUnionByNameDuplicateColumnRejected() {
        List<Attribute> schema = List.of(attr("id", DataType.INTEGER), attr("id", DataType.KEYWORD));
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
        List<Attribute> schema = List.of(attr("id", DataType.INTEGER));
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
        List<Attribute> schema = List.of(attr("a", DataType.KEYWORD));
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
        List<Attribute> schema = List.of(attr("a", DataType.KEYWORD), attr("b", DataType.DOUBLE));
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
        List<Attribute> schema = List.of(attr("id", DataType.INTEGER));
        StoragePath f1 = path("s3://b/f1.csv");

        Map<StoragePath, SourceMetadata> metadata = new LinkedHashMap<>();
        metadata.put(f1, metaWithWidenedColumns(schema, List.of()));

        SchemaReconciliation.Result result = SchemaReconciliation.reconcileStrict(f1, metadata);
        assertThat(result.unifiedSchema().size(), equalTo(1));
    }

    public void testUnionByNameSingleFile() {
        List<Attribute> schema = List.of(attr("id", DataType.INTEGER), attr("name", DataType.KEYWORD));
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
        List<Attribute> schema1 = List.of(attr("val", DataType.INTEGER));
        List<Attribute> schema2 = List.of(attr("val", DataType.KEYWORD));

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
        List<Attribute> schema1 = List.of(attr("val", DataType.BOOLEAN));
        List<Attribute> schema2 = List.of(attr("val", DataType.INTEGER));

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
        List<Attribute> schema1 = List.of(attr("ts", DataType.DATETIME));
        List<Attribute> schema2 = List.of(attr("ts", DataType.KEYWORD));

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
        List<Attribute> schema1 = List.of(attr("c", DataType.INTEGER));
        List<Attribute> schema2 = List.of(attr("c", DataType.KEYWORD));
        List<Attribute> schema3 = List.of(attr("c", DataType.DOUBLE));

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
        List<Attribute> schema = List.of(attr("name", DataType.KEYWORD));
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
        List<Attribute> schema = List.of(attr("name", DataType.KEYWORD));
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
        List<Attribute> schema1 = List.of(attr("a", DataType.INTEGER), attr("b", DataType.INTEGER), attr("c", DataType.DATETIME));
        List<Attribute> schema2 = List.of(attr("a", DataType.LONG), attr("b", DataType.DOUBLE), attr("c", DataType.DATE_NANOS));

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
        List<Attribute> schema1 = List.of(attr("v", DataType.DENSE_VECTOR));
        List<Attribute> schema2 = List.of(attr("v", DataType.INTEGER));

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
        List<Attribute> schema1 = List.of(attr("c", DataType.INTEGER));
        List<Attribute> schema2 = List.of(attr("c", DataType.KEYWORD));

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
            List<Attribute> schema1 = List.of(attr("c", DataType.INTEGER));
            List<Attribute> schema2 = List.of(attr("c", DataType.KEYWORD));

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
            List<Attribute> schema1 = List.of(attr("c", DataType.INTEGER));
            List<Attribute> schema2 = List.of(attr("c", DataType.LONG));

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
            List<Attribute> schema1 = List.of(attr("c", DataType.INTEGER));
            List<Attribute> schema2 = List.of(attr("c", DataType.DOUBLE));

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
        List<Attribute> schema1 = List.of(attr("c", DataType.DATETIME));
        List<Attribute> schema2 = List.of(attr("c", DataType.DATE_NANOS));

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
        List<Attribute> schema1 = List.of(attr("c", DataType.INTEGER));
        List<Attribute> schema2 = List.of(attr("c", DataType.KEYWORD));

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
        List<Attribute> schema1 = List.of(attr("a", DataType.INTEGER), attr("b", DataType.KEYWORD));
        List<Attribute> schema2 = List.of(attr("a", DataType.LONG), attr("b", DataType.KEYWORD));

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
        List<Attribute> csvSchema = List.of(attr("val", DataType.INTEGER));
        List<Attribute> parquetSchema = List.of(attr("val", DataType.LONG));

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
        List<Attribute> schemaA = List.of(attr("id", DataType.LONG), attr("name", DataType.KEYWORD));
        List<Attribute> schemaB = List.of(attr("id", DataType.LONG), attr("name", DataType.KEYWORD));
        List<Attribute> schemaC = List.of(attr("id", DataType.LONG), attr("name", DataType.KEYWORD), attr("extra", DataType.INTEGER));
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
        List<Attribute> schemaA = List.of(attr("id", DataType.LONG), attr("name", DataType.KEYWORD));
        List<Attribute> schemaB = List.of(attr("id", DataType.LONG), attr("name", DataType.KEYWORD));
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
     * File schemas share attribute instances across files, so {@link Attribute#equals(Object)} (which includes
     * {@code NameId}) no longer matches the per-file inputs. Compare name, type, nullability, and synthetic.
     */
    private static void assertEqualsIgnoringIds(List<Attribute> expected, List<Attribute> actual) {
        assertEquals(expected.size(), actual.size());
        for (int i = 0; i < expected.size(); i++) {
            Attribute left = expected.get(i);
            Attribute right = actual.get(i);
            assertTrue("[" + left + "] vs [" + right + "]", left.equals(right, true));
        }
    }

    private static Attribute attr(String name, DataType type) {
        return new ReferenceAttribute(Source.EMPTY, null, name, type);
    }

    private static Attribute attrNullable(String name, DataType type, Nullability nullability) {
        return new ReferenceAttribute(Source.EMPTY, null, name, type, nullability, null, false);
    }

    private static StoragePath path(String s) {
        return StoragePath.of(s);
    }

    private static SourceMetadata meta(List<Attribute> schema) {
        return new SimpleMetadata(schema, "parquet", List.of());
    }

    /** Like {@link #meta(List)} but with an explicit {@code sourceType}, e.g. {@code "ndjson"}. */
    private static SourceMetadata meta(List<Attribute> schema, String sourceType) {
        return new SimpleMetadata(schema, sourceType, List.of());
    }

    /** Like {@link #meta(List)} but carrying a within-file widening record, as a CSV/TSV/NDJSON reader would report it. */
    private static SourceMetadata metaWithWidenedColumns(List<Attribute> schema, List<WidenedColumn> widenedColumns) {
        return new SimpleMetadata(schema, "csv", widenedColumns);
    }

    private static Map<StoragePath, SourceMetadata> orderedMap(StoragePath k1, SourceMetadata v1, StoragePath k2, SourceMetadata v2) {
        Map<StoragePath, SourceMetadata> map = new LinkedHashMap<>();
        map.put(k1, v1);
        map.put(k2, v2);
        return map;
    }

    private static class SimpleMetadata implements SourceMetadata {
        private final List<Attribute> schema;
        private final String sourceType;
        private final List<WidenedColumn> widenedColumns;
        private final Map<String, Object> sourceMetadata;

        SimpleMetadata(List<Attribute> schema, String sourceType, List<WidenedColumn> widenedColumns) {
            this(schema, sourceType, widenedColumns, Map.of());
        }

        SimpleMetadata(List<Attribute> schema, String sourceType, List<WidenedColumn> widenedColumns, Map<String, Object> sourceMetadata) {
            this.schema = schema;
            this.sourceType = sourceType;
            this.widenedColumns = widenedColumns;
            this.sourceMetadata = sourceMetadata;
        }

        @Override
        public Map<String, Object> sourceMetadata() {
            return sourceMetadata;
        }

        @Override
        public List<Attribute> schema() {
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
        ExternalSchema anchor = new ExternalSchema(List.of(new ReferenceAttribute(Source.EMPTY, "v", DataType.LONG)));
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
        ExternalSchema anchor = new ExternalSchema(List.of(new ReferenceAttribute(Source.EMPTY, "v", DataType.LONG)));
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
            new SchemaReconciliation.FileSchemaInfo(
                new ExternalSchema(List.of(new ReferenceAttribute(Source.EMPTY, "v", DataType.LONG))),
                null,
                null
            ),
            second,
            new SchemaReconciliation.FileSchemaInfo(
                new ExternalSchema(List.of(new ReferenceAttribute(Source.EMPTY, "w", DataType.KEYWORD))),
                null,
                null
            )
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

    // === nested columns ===

    private static final StoragePath F1 = StoragePath.of("s3://b/f1.parquet");
    private static final StoragePath F2 = StoragePath.of("s3://b/f2.parquet");

    private static NestedColumns.NestedColumn list(String path, Map<String, DataType> fields) {
        return new NestedColumns.NestedColumn(path, fields, null);
    }

    private static NestedColumns.NestedColumn unreadableList(String path, String reason) {
        return new NestedColumns.NestedColumn(path, Map.of(), reason);
    }

    /** A Parquet file's metadata as discovery leaves it: each list of structures one unsupported column, and described. */
    private static SourceMetadata nestedMeta(List<Attribute> schema, NestedColumns.NestedColumn... nested) {
        return new SimpleMetadata(schema, "parquet", List.of(), NestedColumns.of(List.of(nested)).writeTo(null));
    }

    private static List<Attribute> idAnd(String listPath) {
        return List.of(attr("id", DataType.LONG), attr(listPath, DataType.UNSUPPORTED));
    }

    /** Runs {@code check} over the two files in listing order, then with the order swapped. */
    private static void bothOrders(SourceMetadata first, SourceMetadata second, Consumer<Map<StoragePath, SourceMetadata>> check) {
        check.accept(orderedMap(F1, first, F2, second));
        check.accept(orderedMap(F2, second, F1, first));
    }

    private static NestedColumns strict(Map<StoragePath, SourceMetadata> files) {
        return SchemaReconciliation.reconcileNestedStrict(files.keySet().iterator().next(), files);
    }

    private static NestedColumns union(Map<StoragePath, SourceMetadata> files, List<String> sink) {
        return SchemaReconciliation.reconcileNestedUnionByName(files, sink::add, 1000);
    }

    private static String strictFailure(Map<StoragePath, SourceMetadata> files) {
        return expectThrows(IllegalArgumentException.class, () -> strict(files)).getMessage();
    }

    private static String unionFailure(Map<StoragePath, SourceMetadata> files) {
        return expectThrows(IllegalArgumentException.class, () -> union(files, new ArrayList<>())).getMessage();
    }

    private static final String UNION_HINT = "; set [schema_resolution] to [union_by_name] to merge schemas";

    public void testNestedStrictAcceptsEqualDescriptions() {
        NestedColumns.NestedColumn items = list("items", Map.of("qty", DataType.INTEGER, "sku", DataType.KEYWORD));
        bothOrders(
            nestedMeta(idAnd("items"), items),
            nestedMeta(idAnd("items"), items),
            files -> assertEquals(NestedColumns.of(List.of(items)), strict(files))
        );
    }

    public void testNestedStrictAcceptsNoDescriptions() {
        bothOrders(
            meta(List.of(attr("id", DataType.LONG))),
            meta(List.of(attr("id", DataType.LONG))),
            files -> assertEquals(NestedColumns.NONE, strict(files))
        );
    }

    /** Readability is what has to agree, not the words a reader used for why it cannot read a column. */
    public void testNestedStrictAcceptsTwoUnreadableReasons() {
        SourceMetadata first = nestedMeta(idAnd("items"), unreadableList("items", "one reason"));
        SourceMetadata second = nestedMeta(idAnd("items"), unreadableList("items", "another reason"));
        assertEquals(first.nestedColumns(), strict(orderedMap(F1, first, F2, second)));
        assertEquals(second.nestedColumns(), strict(orderedMap(F2, second, F1, first)));
    }

    /** The other file reads the column as something this build does not describe, which union_by_name refuses too. */
    public void testNestedStrictRejectsAListOnlyOneFileDescribes() {
        bothOrders(nestedMeta(idAnd("answers"), list("answers", Map.of("ttl", DataType.LONG))), meta(idAnd("answers")), files -> {
            String message = strictFailure(files);
            assertEquals("[answers] is a list of structures in [f1.parquet] but not described as one in [f2.parquet]", message);
            assertThat(message, not(containsString("union_by_name")));
        });
    }

    public void testNestedStrictRejectsAFieldOnlyOneFileHas() {
        SourceMetadata both = nestedMeta(idAnd("items"), list("items", Map.of("qty", DataType.INTEGER, "sku", DataType.KEYWORD)));
        SourceMetadata qtyOnly = nestedMeta(idAnd("items"), list("items", Map.of("qty", DataType.INTEGER)));
        assertEquals(
            "[f2.parquet]: nested field [items.sku] is [absent], in [f1.parquet] it is [keyword]" + UNION_HINT,
            strictFailure(orderedMap(F1, both, F2, qtyOnly))
        );
        assertEquals(
            "[f1.parquet]: nested field [items.sku] is [keyword], in [f2.parquet] it is [absent]" + UNION_HINT,
            strictFailure(orderedMap(F2, qtyOnly, F1, both))
        );
    }

    /** {@code integer} and {@code long} widen under union_by_name; strict holds them to the same type, as it does columns. */
    public void testNestedStrictRejectsAFieldTypeDifference() {
        SourceMetadata ints = nestedMeta(idAnd("items"), list("items", Map.of("qty", DataType.INTEGER)));
        SourceMetadata longs = nestedMeta(idAnd("items"), list("items", Map.of("qty", DataType.LONG)));
        assertEquals(
            "[f2.parquet]: nested field [items.qty] is [long], in [f1.parquet] it is [integer]" + UNION_HINT,
            strictFailure(orderedMap(F1, ints, F2, longs))
        );
        assertEquals(
            "[f1.parquet]: nested field [items.qty] is [integer], in [f2.parquet] it is [long]" + UNION_HINT,
            strictFailure(orderedMap(F2, longs, F1, ints))
        );
    }

    /** union_by_name fails the same pair, so the message does not point at it. */
    public void testNestedStrictRejectsReadableAgainstUnreadable() {
        bothOrders(
            nestedMeta(idAnd("items"), list("items", Map.of("qty", DataType.INTEGER))),
            nestedMeta(idAnd("items"), unreadableList("items", "too deep")),
            files -> {
                String message = strictFailure(files);
                assertEquals("nested column [items] can be read in [f1.parquet] but not in [f2.parquet]: too deep", message);
                assertThat(message, not(containsString("union_by_name")));
            }
        );
    }

    public void testNestedStrictRejectsAValueAgainstAStructure() {
        bothOrders(
            nestedMeta(idAnd("items"), list("items", Map.of("a", DataType.LONG))),
            nestedMeta(idAnd("items"), list("items", Map.of("a.b", DataType.LONG))),
            files -> {
                String message = strictFailure(files);
                assertEquals("nested field [items.a] is a value in [f1.parquet] and a structure in [f2.parquet]", message);
                assertThat(message, not(containsString("union_by_name")));
            }
        );
    }

    public void testNestedStrictReportsTheFirstDifferenceInNameOrder() {
        List<Attribute> schema = List.of(attr("a", DataType.UNSUPPORTED), attr("b", DataType.UNSUPPORTED));
        SourceMetadata first = nestedMeta(
            schema,
            list("a", Map.of("x", DataType.LONG, "y", DataType.LONG)),
            list("b", Map.of("x", DataType.LONG))
        );
        SourceMetadata second = nestedMeta(
            schema,
            list("a", Map.of("x", DataType.INTEGER, "y", DataType.INTEGER)),
            list("b", Map.of("x", DataType.INTEGER))
        );
        assertThat(
            strictFailure(orderedMap(F1, first, F2, second)),
            containsString("[f2.parquet]: nested field [a.x] is [integer], in [f1.parquet] it is [long]")
        );
    }

    public void testNestedUnionUnitesFields() {
        List<String> sink = new ArrayList<>();
        NestedColumns united = union(
            orderedMap(
                F1,
                nestedMeta(idAnd("items"), list("items", Map.of("qty", DataType.INTEGER))),
                F2,
                nestedMeta(idAnd("items"), list("items", Map.of("qty", DataType.INTEGER, "sku", DataType.KEYWORD)))
            ),
            sink
        );
        assertEquals(NestedColumns.of(List.of(list("items", Map.of("qty", DataType.INTEGER, "sku", DataType.KEYWORD)))), united);
        assertThat(sink, empty());
    }

    public void testNestedUnionWidensWithoutAWarning() {
        bothOrders(
            nestedMeta(idAnd("items"), list("items", Map.of("n", DataType.INTEGER, "at", DataType.DATETIME))),
            nestedMeta(idAnd("items"), list("items", Map.of("n", DataType.LONG, "at", DataType.DATE_NANOS))),
            files -> {
                List<String> sink = new ArrayList<>();
                assertEquals(
                    NestedColumns.of(List.of(list("items", Map.of("n", DataType.LONG, "at", DataType.DATE_NANOS)))),
                    union(files, sink)
                );
                assertThat(sink, empty());
            }
        );
    }

    public void testNestedUnionWarnsOnLongAndDoubleAsAColumnDoes() {
        SourceMetadata longs = nestedMeta(idAnd("items"), list("items", Map.of("price", DataType.LONG)));
        SourceMetadata doubles = nestedMeta(idAnd("items"), list("items", Map.of("price", DataType.DOUBLE)));
        String summary = "Nested fields mixing [long] and [double] across files are read as [double], losing precision above 2^53; "
            + "set [schema_resolution] to [strict] to fail instead";
        List<String> sink = new ArrayList<>();
        assertEquals(
            NestedColumns.of(List.of(list("items", Map.of("price", DataType.DOUBLE)))),
            union(orderedMap(F1, longs, F2, doubles), sink)
        );
        assertEquals(List.of(summary, "nested field [items.price]: f1.parquet (long), f2.parquet (double); types [long, double]"), sink);
        sink.clear();
        union(orderedMap(F2, doubles, F1, longs), sink);
        assertEquals(List.of(summary, "nested field [items.price]: f2.parquet (double), f1.parquet (long); types [double, long]"), sink);
    }

    /** Only structure is refused; a plain field's types widen as a column's do, keyword fallback included. */
    public void testNestedUnionWidensFieldsWithNoCommonTypeToKeywordAsAColumnDoes() {
        SourceMetadata longs = nestedMeta(idAnd("items"), list("items", Map.of("code", DataType.LONG)));
        SourceMetadata keywords = nestedMeta(idAnd("items"), list("items", Map.of("code", DataType.KEYWORD)));
        String summary = "Nested fields whose type differs between files are read as [keyword]; "
            + "set [schema_resolution] to [strict] to fail instead";
        List<String> sink = new ArrayList<>();
        assertEquals(
            NestedColumns.of(List.of(list("items", Map.of("code", DataType.KEYWORD)))),
            union(orderedMap(F1, longs, F2, keywords), sink)
        );
        assertEquals(List.of(summary, "nested field [items.code]: f1.parquet (long), f2.parquet (keyword); types [long, keyword]"), sink);
        sink.clear();
        union(orderedMap(F2, keywords, F1, longs), sink);
        assertEquals(List.of(summary, "nested field [items.code]: f2.parquet (keyword), f1.parquet (long); types [keyword, long]"), sink);
    }

    /**
     * Each kind of change is listed under its own summary, a column's in the words main uses and a field's in its own, so a
     * field read as a string is never listed as one that lost precision.
     */
    public void testNestedFieldWarningsHaveTheirOwnSummaries() {
        List<Attribute> first = List.of(attr("a", DataType.LONG), attr("b", DataType.LONG), attr("items", DataType.UNSUPPORTED));
        List<Attribute> second = List.of(attr("a", DataType.KEYWORD), attr("b", DataType.DOUBLE), attr("items", DataType.UNSUPPORTED));
        Map<StoragePath, SourceMetadata> files = orderedMap(
            F1,
            nestedMeta(first, list("items", Map.of("x", DataType.LONG, "y", DataType.LONG))),
            F2,
            nestedMeta(second, list("items", Map.of("x", DataType.KEYWORD, "y", DataType.DOUBLE)))
        );
        List<String> sink = new ArrayList<>();
        SchemaReconciliation.reconcileUnionByName(files, sink::add);
        union(files, sink);
        assertEquals(
            List.of(
                "Columns whose type differs between files are read as [keyword]; set [schema_resolution] to [strict] to fail instead",
                "column [a]: f1.parquet (long), f2.parquet (keyword); types [long, keyword]",
                "Columns mixing [long] and [double] across files are read as [double], losing precision above 2^53; "
                    + "set [schema_resolution] to [strict] to fail instead",
                "column [b]: f1.parquet (long), f2.parquet (double); types [long, double]",
                "Nested fields whose type differs between files are read as [keyword]; set [schema_resolution] to [strict] to fail instead",
                "nested field [items.x]: f1.parquet (long), f2.parquet (keyword); types [long, keyword]",
                "Nested fields mixing [long] and [double] across files are read as [double], losing precision above 2^53; "
                    + "set [schema_resolution] to [strict] to fail instead",
                "nested field [items.y]: f1.parquet (long), f2.parquet (double); types [long, double]"
            ),
            sink
        );
    }

    /** A file without the column has no row of it to disagree about. */
    public void testNestedUnionKeepsAListAbsentFromAFile() {
        NestedColumns.NestedColumn items = list("items", Map.of("qty", DataType.INTEGER));
        bothOrders(
            nestedMeta(idAnd("items"), items),
            meta(List.of(attr("id", DataType.LONG))),
            files -> assertEquals(NestedColumns.of(List.of(items)), union(files, new ArrayList<>()))
        );
    }

    public void testNestedUnionKeepsAListUnreadableEverywhere() {
        assertEquals(
            NestedColumns.of(List.of(unreadableList("items", "first reason"))),
            union(
                orderedMap(
                    F1,
                    nestedMeta(idAnd("items"), unreadableList("items", "first reason")),
                    F2,
                    nestedMeta(idAnd("items"), unreadableList("items", "second reason"))
                ),
                new ArrayList<>()
            )
        );
    }

    public void testNestedUnionRejectsAnotherKindOfColumn() {
        SourceMetadata described = nestedMeta(idAnd("items"), list("items", Map.of("qty", DataType.INTEGER)));
        SourceMetadata plain = meta(List.of(attr("id", DataType.LONG), attr("items", DataType.LONG)));
        assertEquals(
            "[items] is a list of structures in [f1.parquet] but not described as one in [f2.parquet]",
            unionFailure(orderedMap(F1, described, F2, plain))
        );
        assertEquals(
            "[items] is a list of structures in [f1.parquet] but not described as one in [f2.parquet]",
            unionFailure(orderedMap(F2, plain, F1, described))
        );
    }

    public void testNestedUnionRejectsAStructReadAsColumns() {
        bothOrders(
            nestedMeta(idAnd("items"), list("items", Map.of("qty", DataType.INTEGER))),
            meta(List.of(attr("id", DataType.LONG), attr("items.qty", DataType.INTEGER), attr("items.sku", DataType.KEYWORD))),
            files -> assertEquals(
                "[items] is a list of structures in [f1.parquet] but not described as one in [f2.parquet]",
                unionFailure(files)
            )
        );
    }

    /** An unsupported column with no description: a list this build does not describe, which is not the same column. */
    public void testNestedUnionRejectsAnUndescribedList() {
        bothOrders(
            nestedMeta(idAnd("items"), list("items", Map.of("qty", DataType.INTEGER))),
            meta(idAnd("items")),
            files -> assertEquals(
                "[items] is a list of structures in [f1.parquet] but not described as one in [f2.parquet]",
                unionFailure(files)
            )
        );
    }

    public void testNestedUnionRejectsReadableAgainstUnreadable() {
        bothOrders(
            nestedMeta(idAnd("items"), list("items", Map.of("qty", DataType.INTEGER))),
            nestedMeta(idAnd("items"), unreadableList("items", "too deep")),
            files -> assertEquals(
                "nested column [items] can be read in [f1.parquet] but not in [f2.parquet]: too deep",
                unionFailure(files)
            )
        );
    }

    /** Uniting by name alone would publish both {@code a} and {@code a.b}: a value and a structure under one name. */
    public void testNestedUnionRejectsAValueAgainstAStructure() {
        bothOrders(
            nestedMeta(idAnd("items"), list("items", Map.of("a", DataType.LONG))),
            nestedMeta(idAnd("items"), list("items", Map.of("a.b", DataType.LONG, "c", DataType.LONG))),
            files -> assertEquals("nested field [items.a] is a value in [f1.parquet] and a structure in [f2.parquet]", unionFailure(files))
        );
    }

    /** A list whose enclosing structure is a value in another file disagrees on structure, under either policy. */
    public void testNestedRejectsAListWhoseEnclosingStructureIsAValueElsewhere() {
        bothOrders(
            nestedMeta(
                List.of(attr("id", DataType.LONG), attr("a.items", DataType.UNSUPPORTED)),
                list("a.items", Map.of("x", DataType.LONG))
            ),
            meta(List.of(attr("id", DataType.LONG), attr("a", DataType.LONG))),
            files -> {
                String expected = "[a.items] is a list of structures in [f1.parquet] but [a] is a value in [f2.parquet]";
                assertEquals(expected, unionFailure(files));
                assertEquals(expected, strictFailure(files));
            }
        );
    }

    /** The cap is per list: two lists of two fields each stay under a cap of three. */
    public void testNestedUnionCapIsPerList() {
        List<Attribute> schema = List.of(attr("x", DataType.UNSUPPORTED), attr("y", DataType.UNSUPPORTED));
        Map<StoragePath, SourceMetadata> files = orderedMap(
            F1,
            nestedMeta(schema, list("x", Map.of("a", DataType.LONG)), list("y", Map.of("a", DataType.LONG))),
            F2,
            nestedMeta(schema, list("x", Map.of("b", DataType.LONG)), list("y", Map.of("b", DataType.LONG)))
        );
        NestedColumns united = SchemaReconciliation.reconcileNestedUnionByName(files, w -> {}, 3);
        assertEquals(2, united.get("x").leaves().size());
        assertEquals(2, united.get("y").leaves().size());
    }

    /** Each file is held to the cap when it is discovered; their union is held to it here, with the column union's error. */
    public void testNestedUnionRejectsMoreFieldsThanTheCap() {
        Map<StoragePath, SourceMetadata> files = orderedMap(
            F1,
            nestedMeta(idAnd("items"), list("items", Map.of("a", DataType.LONG, "b", DataType.LONG))),
            F2,
            nestedMeta(idAnd("items"), list("items", Map.of("c", DataType.LONG, "d", DataType.LONG)))
        );
        ExternalClientException e = expectThrows(
            ExternalClientException.class,
            () -> SchemaReconciliation.reconcileNestedUnionByName(files, w -> {}, 3)
        );
        assertThat(e.getMessage(), containsString("the union of the files' fields in nested column [items] has more than [3] fields"));
        assertEquals(RestStatus.BAD_REQUEST, e.status());
        assertEquals(4, SchemaReconciliation.reconcileNestedUnionByName(files, w -> {}, 4).get("items").leaves().size());
    }

    /**
     * Files are folded one at a time, and a disagreement on {@code b} found in the file that comes first must still lose to
     * the one on {@code a}, which sorts first.
     */
    public void testNestedUnionReportsTheFirstDisagreementWhateverTheFileOrder() {
        List<Attribute> schema = List.of(attr("a", DataType.UNSUPPORTED), attr("b", DataType.UNSUPPORTED));
        StoragePath f3 = StoragePath.of("s3://b/f3.parquet");
        StoragePath f4 = StoragePath.of("s3://b/f4.parquet");
        Map<StoragePath, SourceMetadata> byFile = Map.of(
            F1,
            nestedMeta(schema, list("a", Map.of("x", DataType.LONG)), list("b", Map.of("x", DataType.LONG))),
            F2,
            nestedMeta(schema, list("a", Map.of("x", DataType.LONG)), unreadableList("b", "too deep")),
            f3,
            nestedMeta(schema, unreadableList("a", "too wide"), list("b", Map.of("x", DataType.LONG))),
            f4,
            nestedMeta(List.of(attr("a", DataType.UNSUPPORTED), attr("b", DataType.LONG)), list("a", Map.of("x", DataType.LONG)))
        );
        List<List<StoragePath>> orders = new ArrayList<>();
        permutations(new ArrayList<>(), List.of(F1, F2, f3, f4), orders);
        assertEquals(24, orders.size());
        for (List<StoragePath> order : orders) {
            Map<StoragePath, SourceMetadata> files = new LinkedHashMap<>();
            order.forEach(f -> files.put(f, byFile.get(f)));
            String message = unionFailure(files);
            assertThat(order.toString(), message, containsString("nested column [a] can be read in ["));
            assertThat(order.toString(), message, containsString("but not in [f3.parquet]: too wide"));
        }
    }

    private static void permutations(List<StoragePath> prefix, List<StoragePath> rest, List<List<StoragePath>> out) {
        if (rest.isEmpty()) {
            out.add(List.copyOf(prefix));
            return;
        }
        for (StoragePath next : rest) {
            prefix.add(next);
            permutations(prefix, rest.stream().filter(f -> f.equals(next) == false).toList(), out);
            prefix.removeLast();
        }
    }

    /** The column reconciliation is untouched by the files' descriptions: the nested ones are reconciled apart. */
    public void testColumnReconciliationIgnoresNestedDescriptions() {
        SourceMetadata described = nestedMeta(idAnd("items"), list("items", Map.of("qty", DataType.INTEGER)));
        SourceMetadata other = nestedMeta(idAnd("items"), list("items", Map.of("qty", DataType.KEYWORD)));
        Map<StoragePath, SourceMetadata> withRecords = orderedMap(F1, described, F2, other);
        Map<StoragePath, SourceMetadata> without = orderedMap(F1, meta(idAnd("items")), F2, meta(idAnd("items")));

        SchemaReconciliation.Result strictWith = SchemaReconciliation.reconcileStrict(F1, withRecords);
        SchemaReconciliation.Result strictWithout = SchemaReconciliation.reconcileStrict(F1, without);
        assertEqualsIgnoringIds(strictWithout.unifiedSchema().attributes(), strictWith.unifiedSchema().attributes());
        assertEquals(strictWithout.perFileInfo().get(F2).mapping(), strictWith.perFileInfo().get(F2).mapping());

        List<String> sinkWith = new ArrayList<>();
        List<String> sinkWithout = new ArrayList<>();
        SchemaReconciliation.Result unionWith = SchemaReconciliation.reconcileUnionByName(withRecords, sinkWith::add);
        SchemaReconciliation.Result unionWithout = SchemaReconciliation.reconcileUnionByName(without, sinkWithout::add);
        assertEqualsIgnoringIds(unionWithout.unifiedSchema().attributes(), unionWith.unifiedSchema().attributes());
        assertEquals(unionWithout.perFileInfo().get(F2).mapping(), unionWith.perFileInfo().get(F2).mapping());
        assertEquals(sinkWithout, sinkWith);
    }
}
