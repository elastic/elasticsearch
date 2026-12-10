/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.iceberg;

import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import java.util.List;

/**
 * Unit tests for IcebergTableMetadata.
 * Tests schema conversion from Iceberg types to ESQL DataTypes and metadata accessors.
 */
public class IcebergTableMetadataTests extends ESTestCase {

    public void testBooleanTypeMapping() {
        Schema schema = new Schema(Types.NestedField.required(1, "active", Types.BooleanType.get()));
        IcebergTableMetadata metadata = new IcebergTableMetadata("s3://bucket/table", schema, null, "iceberg");

        List<DatasetField> columns = metadata.columns();
        assertEquals(1, columns.size());
        assertEquals("active", columns.get(0).name());
        assertEquals(DataType.BOOLEAN, columns.get(0).type());
    }

    public void testIntegerTypeMapping() {
        Schema schema = new Schema(Types.NestedField.required(1, "count", Types.IntegerType.get()));
        IcebergTableMetadata metadata = new IcebergTableMetadata("s3://bucket/table", schema, null, "iceberg");

        List<DatasetField> columns = metadata.columns();
        assertEquals(1, columns.size());
        assertEquals("count", columns.get(0).name());
        assertEquals(DataType.INTEGER, columns.get(0).type());
    }

    public void testLongTypeMapping() {
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
        IcebergTableMetadata metadata = new IcebergTableMetadata("s3://bucket/table", schema, null, "iceberg");

        List<DatasetField> columns = metadata.columns();
        assertEquals(1, columns.size());
        assertEquals("id", columns.get(0).name());
        assertEquals(DataType.LONG, columns.get(0).type());
    }

    public void testFloatTypeMapping() {
        Schema schema = new Schema(Types.NestedField.required(1, "temperature", Types.FloatType.get()));
        IcebergTableMetadata metadata = new IcebergTableMetadata("s3://bucket/table", schema, null, "iceberg");

        List<DatasetField> columns = metadata.columns();
        assertEquals(1, columns.size());
        assertEquals("temperature", columns.get(0).name());
        assertEquals(DataType.DOUBLE, columns.get(0).type()); // Float maps to DOUBLE
    }

    public void testDoubleTypeMapping() {
        Schema schema = new Schema(Types.NestedField.required(1, "score", Types.DoubleType.get()));
        IcebergTableMetadata metadata = new IcebergTableMetadata("s3://bucket/table", schema, null, "iceberg");

        List<DatasetField> columns = metadata.columns();
        assertEquals(1, columns.size());
        assertEquals("score", columns.get(0).name());
        assertEquals(DataType.DOUBLE, columns.get(0).type());
    }

    public void testStringTypeMapping() {
        Schema schema = new Schema(Types.NestedField.required(1, "name", Types.StringType.get()));
        IcebergTableMetadata metadata = new IcebergTableMetadata("s3://bucket/table", schema, null, "iceberg");

        List<DatasetField> columns = metadata.columns();
        assertEquals(1, columns.size());
        assertEquals("name", columns.get(0).name());
        assertEquals(DataType.KEYWORD, columns.get(0).type());
    }

    public void testTimestampTypeMapping() {
        Schema schema = new Schema(Types.NestedField.required(1, "created_at", Types.TimestampType.withoutZone()));
        IcebergTableMetadata metadata = new IcebergTableMetadata("s3://bucket/table", schema, null, "iceberg");

        List<DatasetField> columns = metadata.columns();
        assertEquals(1, columns.size());
        assertEquals("created_at", columns.get(0).name());
        assertEquals(DataType.DATETIME, columns.get(0).type());
    }

    public void testDateTypeMapping() {
        Schema schema = new Schema(Types.NestedField.required(1, "birth_date", Types.DateType.get()));
        IcebergTableMetadata metadata = new IcebergTableMetadata("s3://bucket/table", schema, null, "iceberg");

        List<DatasetField> columns = metadata.columns();
        assertEquals(1, columns.size());
        assertEquals("birth_date", columns.get(0).name());
        assertEquals(DataType.DATETIME, columns.get(0).type());
    }

    public void testBinaryTypeMapping() {
        Schema schema = new Schema(Types.NestedField.required(1, "data", Types.BinaryType.get()));
        IcebergTableMetadata metadata = new IcebergTableMetadata("s3://bucket/table", schema, null, "iceberg");

        List<DatasetField> columns = metadata.columns();
        assertEquals(1, columns.size());
        assertEquals("data", columns.get(0).name());
        assertEquals(DataType.KEYWORD, columns.get(0).type());
    }

    public void testDecimalTypeMapping() {
        Schema schema = new Schema(Types.NestedField.required(1, "price", Types.DecimalType.of(10, 2)));
        IcebergTableMetadata metadata = new IcebergTableMetadata("s3://bucket/table", schema, null, "iceberg");

        List<DatasetField> columns = metadata.columns();
        assertEquals(1, columns.size());
        assertEquals("price", columns.get(0).name());
        assertEquals(DataType.DOUBLE, columns.get(0).type()); // Decimal maps to DOUBLE
    }

    public void testListTypeMapping() {
        // List of integers - should map to INTEGER (element type)
        Schema schema = new Schema(Types.NestedField.required(1, "scores", Types.ListType.ofRequired(2, Types.IntegerType.get())));
        IcebergTableMetadata metadata = new IcebergTableMetadata("s3://bucket/table", schema, null, "iceberg");

        List<DatasetField> columns = metadata.columns();
        assertEquals(1, columns.size());
        assertEquals("scores", columns.get(0).name());
        assertEquals(DataType.INTEGER, columns.get(0).type()); // Element type
    }

    public void testListOfStringsTypeMapping() {
        Schema schema = new Schema(Types.NestedField.required(1, "tags", Types.ListType.ofRequired(2, Types.StringType.get())));
        IcebergTableMetadata metadata = new IcebergTableMetadata("s3://bucket/table", schema, null, "iceberg");

        List<DatasetField> columns = metadata.columns();
        assertEquals(1, columns.size());
        assertEquals("tags", columns.get(0).name());
        assertEquals(DataType.KEYWORD, columns.get(0).type());
    }

    public void testMapTypeReturnsUnsupported() {
        Schema schema = new Schema(
            Types.NestedField.required(1, "properties", Types.MapType.ofRequired(2, 3, Types.StringType.get(), Types.StringType.get()))
        );
        IcebergTableMetadata metadata = new IcebergTableMetadata("s3://bucket/table", schema, null, "iceberg");

        // Maps return UNSUPPORTED, so no columns are added
        List<DatasetField> columns = metadata.columns();
        assertEquals(0, columns.size());
    }

    public void testStructTypeReturnsUnsupported() {
        Schema schema = new Schema(
            Types.NestedField.required(
                1,
                "address",
                Types.StructType.of(
                    Types.NestedField.required(2, "street", Types.StringType.get()),
                    Types.NestedField.required(3, "city", Types.StringType.get())
                )
            )
        );
        IcebergTableMetadata metadata = new IcebergTableMetadata("s3://bucket/table", schema, null, "iceberg");

        // Structs return UNSUPPORTED, so no columns are added
        List<DatasetField> columns = metadata.columns();
        assertEquals(0, columns.size());
    }

    public void testMultipleColumns() {
        Schema schema = new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.required(2, "name", Types.StringType.get()),
            Types.NestedField.required(3, "active", Types.BooleanType.get()),
            Types.NestedField.required(4, "score", Types.DoubleType.get())
        );
        IcebergTableMetadata metadata = new IcebergTableMetadata("s3://bucket/table", schema, null, "iceberg");

        List<DatasetField> columns = metadata.columns();
        assertEquals(4, columns.size());

        assertEquals("id", columns.get(0).name());
        assertEquals(DataType.LONG, columns.get(0).type());

        assertEquals("name", columns.get(1).name());
        assertEquals(DataType.KEYWORD, columns.get(1).type());

        assertEquals("active", columns.get(2).name());
        assertEquals(DataType.BOOLEAN, columns.get(2).type());

        assertEquals("score", columns.get(3).name());
        assertEquals(DataType.DOUBLE, columns.get(3).type());
    }

    public void testTablePathAccessor() {
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
        String tablePath = "s3://my-bucket/my-table";
        IcebergTableMetadata metadata = new IcebergTableMetadata(tablePath, schema, null, "iceberg");

        assertEquals(tablePath, metadata.tablePath());
        assertEquals(tablePath, metadata.location());
    }

    public void testSourceTypeAccessor() {
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
        IcebergTableMetadata metadata = new IcebergTableMetadata("s3://bucket/table", schema, null, "iceberg");

        assertEquals("iceberg", metadata.sourceType());
    }

    public void testIcebergSchemaAccessor() {
        Schema schema = new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.required(2, "name", Types.StringType.get())
        );
        IcebergTableMetadata metadata = new IcebergTableMetadata("s3://bucket/table", schema, null, "iceberg");

        assertSame(schema, metadata.icebergSchema());
    }

    public void testSchemaAccessor() {
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
        IcebergTableMetadata metadata = new IcebergTableMetadata("s3://bucket/table", schema, null, "iceberg");

        assertSame("built once, not per call", metadata.schema(), metadata.schema());
    }

    public void testS3ConfigAccessor() {
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
        S3Configuration s3Config = S3Configuration.fromFields("accessKey", "secretKey", "endpoint", "us-east-1");
        IcebergTableMetadata metadata = new IcebergTableMetadata("s3://bucket/table", schema, s3Config, "iceberg");

        assertSame(s3Config, metadata.s3Config());
    }

    public void testMetadataLocationAccessor() {
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
        String metadataLocation = "s3://bucket/table/metadata/v1.metadata.json";
        IcebergTableMetadata metadata = new IcebergTableMetadata("s3://bucket/table", schema, null, "iceberg", metadataLocation);

        assertEquals(metadataLocation, metadata.metadataLocation());
    }

    public void testMetadataLocationNullByDefault() {
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
        IcebergTableMetadata metadata = new IcebergTableMetadata("s3://bucket/table", schema, null, "iceberg");

        assertNull(metadata.metadataLocation());
    }

    public void testEqualsAndHashCode() {
        Schema schema1 = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
        Schema schema2 = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

        IcebergTableMetadata metadata1 = new IcebergTableMetadata("s3://bucket/table", schema1, null, "iceberg");
        IcebergTableMetadata metadata2 = new IcebergTableMetadata("s3://bucket/table", schema2, null, "iceberg");

        assertEquals(metadata1, metadata2);
        assertEquals(metadata1.hashCode(), metadata2.hashCode());
    }

    public void testNotEqualsDifferentPath() {
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

        IcebergTableMetadata metadata1 = new IcebergTableMetadata("s3://bucket/table1", schema, null, "iceberg");
        IcebergTableMetadata metadata2 = new IcebergTableMetadata("s3://bucket/table2", schema, null, "iceberg");

        assertNotEquals(metadata1, metadata2);
    }

    public void testNotEqualsDifferentSourceType() {
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

        IcebergTableMetadata metadata1 = new IcebergTableMetadata("s3://bucket/table", schema, null, "iceberg");
        IcebergTableMetadata metadata2 = new IcebergTableMetadata("s3://bucket/table", schema, null, "parquet");

        assertNotEquals(metadata1, metadata2);
    }

    /**
     * Regression: column nullability must reflect Iceberg's {@link Types.NestedField#isOptional()} marker.
     * {@code required} columns are non-nullable, {@code optional} columns are nullable. A wrong default would let
     * downstream planner rules (e.g. {@code COALESCE} simplification, {@code IS NULL}/{@code IS NOT NULL} rewriting,
     * {@code FoldNull}) drop legitimate null rows for optional Iceberg columns. Top-level nullability also applies
     * to {@code LIST} columns; element-level nullability is independent and not asserted here.
     */
    public void testAttributeNullabilityReflectsIcebergRequiredOptional() {
        Schema schema = new Schema(
            Types.NestedField.required(1, "req_id", Types.LongType.get()),
            Types.NestedField.optional(2, "opt_name", Types.StringType.get()),
            Types.NestedField.required(3, "req_score", Types.DoubleType.get()),
            Types.NestedField.optional(4, "opt_active", Types.BooleanType.get()),
            // List columns: top-level required/optional drives column nullability regardless of element nullability.
            Types.NestedField.required(5, "req_tags", Types.ListType.ofOptional(6, Types.IntegerType.get())),
            Types.NestedField.optional(7, "opt_tags", Types.ListType.ofRequired(8, Types.IntegerType.get()))
        );
        IcebergTableMetadata metadata = new IcebergTableMetadata("s3://bucket/table", schema, null, "iceberg");

        List<DatasetField> columns = metadata.columns();
        assertEquals(6, columns.size());

        assertEquals("req_id", columns.get(0).name());
        assertFalse(columns.get(0).nullable());

        assertEquals("opt_name", columns.get(1).name());
        assertTrue(columns.get(1).nullable());

        assertEquals("req_score", columns.get(2).name());
        assertFalse(columns.get(2).nullable());

        assertEquals("opt_active", columns.get(3).name());
        assertTrue(columns.get(3).nullable());

        assertEquals("req_tags", columns.get(4).name());
        assertFalse(columns.get(4).nullable());

        assertEquals("opt_tags", columns.get(5).name());
        assertTrue(columns.get(5).nullable());
    }

    public void testToString() {
        Schema schema = new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.required(2, "name", Types.StringType.get())
        );
        IcebergTableMetadata metadata = new IcebergTableMetadata("s3://bucket/table", schema, null, "iceberg");

        String toString = metadata.toString();
        assertTrue(toString.contains("s3://bucket/table"));
        assertTrue(toString.contains("iceberg"));
        assertTrue(toString.contains("2")); // fields count
    }
}
