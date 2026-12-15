/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.NamedWriteableAwareStreamInput;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.EOFException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.datasetColumn;

public class FileSplitTests extends ESTestCase {

    private final NamedWriteableRegistry registry = new NamedWriteableRegistry(List.of(FileSplit.ENTRY));

    public void testConstruction() {
        StoragePath path = StoragePath.of("s3://bucket/data/year=2024/file.parquet");
        FileSplit split = new FileSplit("file", path, 0, 1024, ".parquet", Map.of("key", "val"), Map.of("year", 2024));

        assertEquals("file", split.sourceType());
        assertEquals(path, split.path());
        assertEquals(0, split.offset());
        assertEquals(1024, split.length());
        assertEquals(".parquet", split.format());
        assertEquals(Map.of("key", "val"), split.config());
        assertEquals(Map.of("year", 2024), split.partitionValues());
        assertEquals(1024, split.estimatedSizeInBytes());
    }

    public void testNullSourceTypeThrows() {
        StoragePath path = StoragePath.of("s3://bucket/file.parquet");
        expectThrows(IllegalArgumentException.class, () -> new FileSplit(null, path, 0, 100, null, null, null));
    }

    public void testNullPathThrows() {
        expectThrows(IllegalArgumentException.class, () -> new FileSplit("file", null, 0, 100, null, null, null));
    }

    public void testNullConfigAndPartitionsDefaultToEmpty() {
        StoragePath path = StoragePath.of("s3://bucket/file.parquet");
        FileSplit split = new FileSplit("file", path, 0, 100, null, null, null);
        assertEquals(Map.of(), split.config());
        assertEquals(Map.of(), split.partitionValues());
    }

    public void testNamedWriteableRoundTrip() throws IOException {
        StoragePath path = StoragePath.of("s3://bucket/data/year=2024/month=06/file.parquet");
        FileSplit original = new FileSplit(
            "file",
            path,
            100,
            2048,
            ".parquet",
            Map.of("endpoint", "https://s3.example.com"),
            Map.of("year", 2024, "month", 6)
        );

        BytesStreamOutput out = new BytesStreamOutput();
        out.writeNamedWriteable(original);

        StreamInput in = new NamedWriteableAwareStreamInput(out.bytes().streamInput(), registry);
        FileSplit deserialized = (FileSplit) in.readNamedWriteable(ExternalSplit.class);

        assertEquals(original, deserialized);
        assertEquals(original.hashCode(), deserialized.hashCode());
        assertEquals(original.sourceType(), deserialized.sourceType());
        assertEquals(original.path(), deserialized.path());
        assertEquals(original.offset(), deserialized.offset());
        assertEquals(original.length(), deserialized.length());
        assertEquals(original.format(), deserialized.format());
        assertEquals(original.config(), deserialized.config());
        assertEquals(original.partitionValues(), deserialized.partitionValues());
    }

    public void testNamedWriteableRoundTripMinimal() throws IOException {
        StoragePath path = StoragePath.of("s3://bucket/file.csv");
        FileSplit original = new FileSplit("file", path, 0, 500, null, Map.of(), Map.of());

        BytesStreamOutput out = new BytesStreamOutput();
        out.writeNamedWriteable(original);

        StreamInput in = new NamedWriteableAwareStreamInput(out.bytes().streamInput(), registry);
        FileSplit deserialized = (FileSplit) in.readNamedWriteable(ExternalSplit.class);

        assertEquals(original, deserialized);
    }

    public void testEquality() {
        StoragePath path = StoragePath.of("s3://bucket/file.parquet");
        FileSplit a = new FileSplit("file", path, 0, 100, ".parquet", Map.of(), Map.of("year", 2024));
        FileSplit b = new FileSplit("file", path, 0, 100, ".parquet", Map.of(), Map.of("year", 2024));
        FileSplit c = new FileSplit("file", path, 0, 200, ".parquet", Map.of(), Map.of("year", 2024));

        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
        assertNotEquals(a, c);
    }

    public void testGetWriteableName() {
        StoragePath path = StoragePath.of("s3://bucket/file.parquet");
        FileSplit split = new FileSplit("file", path, 0, 100, null, null, null);
        assertEquals("FileSplit", split.getWriteableName());
    }

    public void testToString() {
        StoragePath path = StoragePath.of("s3://bucket/file.parquet");
        FileSplit split = new FileSplit("file", path, 0, 100, null, null, Map.of("year", 2024));
        String str = split.toString();
        assertTrue(str.contains("s3://bucket/file.parquet"));
        assertTrue(str.contains("year"));
    }

    public void testNamedWriteableRoundTripWithStatistics() throws IOException {
        StoragePath path = StoragePath.of("s3://bucket/data/file.parquet");
        Map<String, Object> stats = Map.of("_stats.row_count", 1000L, "_stats.columns.age.null_count", 50L);
        FileSplit original = new FileSplit("file", path, 0, 2048, ".parquet", Map.of(), Map.of(), null, stats);

        BytesStreamOutput out = new BytesStreamOutput();
        out.writeNamedWriteable(original);

        StreamInput in = new NamedWriteableAwareStreamInput(out.bytes().streamInput(), registry);
        FileSplit deserialized = (FileSplit) in.readNamedWriteable(ExternalSplit.class);

        assertEquals(original, deserialized);
        assertEquals(original.hashCode(), deserialized.hashCode());
        assertNotNull(deserialized.statistics());
        assertEquals(1000L, deserialized.statistics().get("_stats.row_count"));
        assertEquals(50L, deserialized.statistics().get("_stats.columns.age.null_count"));
    }

    public void testNamedWriteableRoundTripWithNullStatistics() throws IOException {
        StoragePath path = StoragePath.of("s3://bucket/data/file.parquet");
        FileSplit original = new FileSplit("file", path, 0, 2048, ".parquet", Map.of(), Map.of(), null, null);

        BytesStreamOutput out = new BytesStreamOutput();
        out.writeNamedWriteable(original);

        StreamInput in = new NamedWriteableAwareStreamInput(out.bytes().streamInput(), registry);
        FileSplit deserialized = (FileSplit) in.readNamedWriteable(ExternalSplit.class);

        assertEquals(original, deserialized);
        assertNull(deserialized.statistics());
    }

    public void testEqualityWithStatistics() {
        StoragePath path = StoragePath.of("s3://bucket/file.parquet");
        Map<String, Object> stats = Map.of("_stats.row_count", 100L);
        FileSplit a = new FileSplit("file", path, 0, 100, ".parquet", Map.of(), Map.of(), null, stats);
        FileSplit b = new FileSplit("file", path, 0, 100, ".parquet", Map.of(), Map.of(), null, stats);
        FileSplit c = new FileSplit("file", path, 0, 100, ".parquet", Map.of(), Map.of(), null, null);

        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
        assertNotEquals(a, c);
    }

    public void testRoundTripWithSplitStats() throws IOException {
        StoragePath path = StoragePath.of("s3://bucket/data/file.parquet");
        SplitStats.Builder b = new SplitStats.Builder().rowCount(5000).sizeInBytes(100000);
        b.addColumn("id", 0L, 1L, 5000L, 40000);
        b.addColumn("name", 10L, "Alice", "Zara", 50000);
        SplitStats stats = b.build();
        FileSplit original = FileSplit.withSplitStats("file", path, 0, 4096, ".parquet", Map.of(), Map.of(), null, stats);

        BytesStreamOutput out = new BytesStreamOutput();
        out.writeNamedWriteable(original);

        StreamInput in = new NamedWriteableAwareStreamInput(out.bytes().streamInput(), registry);
        FileSplit deserialized = (FileSplit) in.readNamedWriteable(ExternalSplit.class);

        assertEquals(original, deserialized);
        assertEquals(original.hashCode(), deserialized.hashCode());
        assertNotNull(deserialized.splitStats());
        assertEquals(5000, deserialized.splitStats().rowCount());
        assertEquals(2, deserialized.splitStats().columnCount());
        assertNotNull(deserialized.statistics());
        assertEquals(5000L, deserialized.statistics().get("_stats.row_count"));
    }

    public void testLegacyMapNormalizesToSplitStats() {
        StoragePath path = StoragePath.of("s3://bucket/file.parquet");
        Map<String, Object> stats = Map.of("_stats.row_count", 1000L, "_stats.columns.age.null_count", 50L);
        FileSplit split = new FileSplit("file", path, 0, 100, ".parquet", Map.of(), Map.of(), null, stats);

        assertNotNull(split.splitStats());
        assertEquals(1000, split.splitStats().rowCount());
        assertNotNull(split.statistics());
        assertEquals(1000L, split.statistics().get("_stats.row_count"));
    }

    public void testSplitStatsAndMapEquality() {
        StoragePath path = StoragePath.of("s3://bucket/file.parquet");
        Map<String, Object> statsMap = Map.of("_stats.row_count", 500L, "_stats.columns.x.null_count", 5L);
        SplitStats.Builder b = new SplitStats.Builder().rowCount(500);
        b.addColumn("x", 5L, null, null, -1);
        SplitStats splitStats = b.build();

        FileSplit fromMap = new FileSplit("file", path, 0, 100, ".parquet", Map.of(), Map.of(), null, statsMap);
        FileSplit fromSplitStats = FileSplit.withSplitStats("file", path, 0, 100, ".parquet", Map.of(), Map.of(), null, splitStats);

        assertEquals(fromMap, fromSplitStats);
        assertEquals(fromMap.hashCode(), fromSplitStats.hashCode());
    }

    /**
     * Null {@code readSchema} round-trips as null. This is the smoke test that the new wire-encoding
     * branch on {@link FileSplit} doesn't accidentally invent a non-null value during deserialization.
     */
    public void testNamedWriteableRoundTripWithNullReadSchema() throws IOException {
        StoragePath path = StoragePath.of("s3://bucket/file.csv");
        FileSplit original = FileSplit.withReadSchema("file", path, 0, 1024, ".csv", Map.of(), Map.of(), null, null);

        BytesStreamOutput out = new BytesStreamOutput();
        out.writeNamedWriteable(original);

        StreamInput in = new NamedWriteableAwareStreamInput(out.bytes().streamInput(), registry);
        FileSplit deserialized = (FileSplit) in.readNamedWriteable(ExternalSplit.class);

        assertEquals(original, deserialized);
        assertNull(deserialized.readSchema());
    }

    /**
     * Non-null {@code readSchema} round-trips via the primitive (count, name, typeName, nullable) wire
     * encoding. Critical because {@code FileSplit} crosses the wire inside {@code DataNodeRequest} on a
     * {@code RecyclerBytesStreamOutput} (not a {@code PlanStreamOutput}); the encoding therefore
     * cannot delegate to {@code writeNamedWriteableCollection(Attribute)}, which would cast.
     * Mixes nullable and non-nullable fields to prove the bit round-trips faithfully.
     */
    public void testNamedWriteableRoundTripWithNonNullReadSchema() throws IOException {
        StoragePath path = StoragePath.of("s3://bucket/data.csv");
        List<DatasetField> schema = List.of(
            datasetColumn("col0", DataType.KEYWORD, true),
            datasetColumn("col1", DataType.INTEGER, false),
            datasetColumn("col2", DataType.DOUBLE, true)
        );
        FileSplit original = FileSplit.withReadSchema("file", path, 0, 2048, ".csv", Map.of(), Map.of(), null, schema);

        BytesStreamOutput out = new BytesStreamOutput();
        out.writeNamedWriteable(original);

        StreamInput in = new NamedWriteableAwareStreamInput(out.bytes().streamInput(), registry);
        FileSplit deserialized = (FileSplit) in.readNamedWriteable(ExternalSplit.class);

        assertEquals(schema.size(), deserialized.readSchema().size());
        for (int i = 0; i < schema.size(); i++) {
            assertEquals(schema.get(i).name(), deserialized.readSchema().get(i).name());
            assertEquals(schema.get(i).dataType(), deserialized.readSchema().get(i).dataType());
            assertEquals(
                "Nullability of " + schema.get(i).name() + " must round-trip",
                schema.get(i).nullable(),
                deserialized.readSchema().get(i).nullable()
            );
        }
    }

    /**
     * Pins the {@code readSchema} wire bytes at the current transport version, so a change to how a column is
     * written shows up here rather than as a mixed-cluster failure.
     */
    public void testReadSchemaWireBytes() throws IOException {
        String schemaBytes = "01" // a read schema follows
            + "03" // of three columns
            + "0161076b6579776f726401" // a, keyword, nullable
            + "0000" // kind VALUE, no children
            + "0162046c6f6e6700" // b, long, not nullable
            + "0000" // kind VALUE, no children
            + "016306646f75626c6501" // c, double, nullable
            + "0000"; // kind VALUE, no children
        assertReadSchemaWireBytes(TransportVersion.current(), schemaBytes);
    }

    /** Pins the {@code readSchema} wire bytes sent to a node predating children: the columns exactly as before. */
    public void testReadSchemaWireBytesBeforeChildrenVersion() throws IOException {
        String schemaBytes = "01" // a read schema follows
            + "03" // of three columns
            + "0161076b6579776f726401" // a, keyword, nullable
            + "0162046c6f6e6700" // b, long, not nullable
            + "016306646f75626c6501"; // c, double, nullable
        assertReadSchemaWireBytes(TransportVersionUtils.getPreviousVersion(FileSplit.ESQL_DATASET_FIELD_CHILDREN), schemaBytes);
    }

    /**
     * Asserts a split with the three-column schema {@code a, b, c} writes {@code schemaBytes} at {@code version} where a split
     * without a read schema writes false, and reads back to the same bytes.
     */
    private static void assertReadSchemaWireBytes(TransportVersion version, String schemaBytes) throws IOException {
        List<DatasetField> schema = List.of(
            datasetColumn("a", DataType.KEYWORD, true),
            datasetColumn("b", DataType.LONG, false),
            datasetColumn("c", DataType.DOUBLE, true)
        );
        StoragePath path = StoragePath.of("s3://b/f.csv");
        FileSplit split = FileSplit.withReadSchema("file", path, 0, 10, ".csv", Map.of(), Map.of(), null, schema);
        // The read schema is written last, where a split without one writes false.
        String withoutSchema = wireHex(FileSplit.withReadSchema("file", path, 0, 10, ".csv", Map.of(), Map.of(), null, null), version);
        String expected = withoutSchema.substring(0, withoutSchema.length() - 2) + schemaBytes;

        assertEquals(expected, wireHex(split, version));

        BytesStreamOutput out = new BytesStreamOutput();
        out.setTransportVersion(version);
        split.writeTo(out);
        StreamInput in = out.bytes().streamInput();
        in.setTransportVersion(version);
        FileSplit deserialized = new FileSplit(in);
        assertEquals(List.of("a", "b", "c"), deserialized.readSchema().stream().map(DatasetField::name).toList());
        assertEquals(expected, wireHex(deserialized, version));
    }

    /** A column count larger than the bytes that follow is refused before the schema list is sized from it. */
    public void testReadSchemaCountPastTheStreamIsRefused() throws IOException {
        TransportVersion version = TransportVersion.current();
        StoragePath path = StoragePath.of("s3://b/f.csv");
        String withoutSchema = wireHex(FileSplit.withReadSchema("file", path, 0, 10, ".csv", Map.of(), Map.of(), null, null), version);
        BytesStreamOutput field = new BytesStreamOutput();
        DatasetFieldSerializer.writeField(field, datasetColumn("a", DataType.KEYWORD, true), true);
        int fieldBytes = field.bytes().length();
        // A schema follows, of 1 << 20 columns, and then a single column.
        String hex = withoutSchema.substring(0, withoutSchema.length() - 2)
            + "01"
            + "808040"
            + HexFormat.of().formatHex(BytesReference.toBytes(field.bytes()));

        StreamInput in = StreamInput.wrap(HexFormat.of().parseHex(hex));
        in.setTransportVersion(version);
        EOFException e = expectThrows(EOFException.class, () -> new FileSplit(in));
        assertEquals("tried to read: " + (1 << 20) + " bytes but only " + fieldBytes + " remaining", e.getMessage());
    }

    /** A read schema whose fields carry children, two levels deep, round-trips at the current version. */
    public void testReadSchemaWithChildrenRoundTrips() throws IOException {
        List<DatasetField> schema = readSchemaWithChildren();
        FileSplit original = FileSplit.withReadSchema(
            "file",
            StoragePath.of("s3://b/f.parquet"),
            0,
            10,
            ".parquet",
            Map.of(),
            Map.of(),
            null,
            schema
        );

        BytesStreamOutput out = new BytesStreamOutput();
        out.writeNamedWriteable(original);
        StreamInput in = new NamedWriteableAwareStreamInput(out.bytes().streamInput(), registry);
        FileSplit deserialized = (FileSplit) in.readNamedWriteable(ExternalSplit.class);

        assertEquals(original, deserialized);
        assertEquals(schema, deserialized.readSchema());
    }

    /** A random read schema, some fields with children, round-trips at the current version. */
    public void testRandomReadSchemaWithChildrenRoundTrips() throws IOException {
        List<DatasetField> schema = DatasetFieldSerializerTests.randomlyWithChildren(
            List.of(
                datasetColumn("a", DataType.KEYWORD, true),
                datasetColumn("b", DataType.LONG, false),
                datasetColumn("c", DataType.DOUBLE, true)
            )
        );
        FileSplit original = FileSplit.withReadSchema(
            "file",
            StoragePath.of("s3://b/f.parquet"),
            0,
            10,
            ".parquet",
            Map.of(),
            Map.of(),
            null,
            schema
        );
        BytesStreamOutput out = new BytesStreamOutput();
        out.writeNamedWriteable(original);
        StreamInput in = new NamedWriteableAwareStreamInput(out.bytes().streamInput(), registry);
        assertEquals(original, in.readNamedWriteable(ExternalSplit.class));
    }

    /** A node predating children is sent today's bytes, and reads the schema back without children. */
    public void testReadSchemaChildrenDroppedBeforeChildrenVersion() throws IOException {
        TransportVersion before = TransportVersionUtils.getPreviousVersion(FileSplit.ESQL_DATASET_FIELD_CHILDREN);
        List<DatasetField> schema = readSchemaWithChildren();
        StoragePath path = StoragePath.of("s3://b/f.parquet");
        FileSplit split = FileSplit.withReadSchema("file", path, 0, 10, ".parquet", Map.of(), Map.of(), null, schema);
        FileSplit childless = FileSplit.withReadSchema(
            "file",
            path,
            0,
            10,
            ".parquet",
            Map.of(),
            Map.of(),
            null,
            DatasetFieldSerializerTests.withoutChildren(schema)
        );

        BytesStreamOutput out = new BytesStreamOutput();
        out.setTransportVersion(before);
        split.writeTo(out);
        BytesStreamOutput childlessOut = new BytesStreamOutput();
        childlessOut.setTransportVersion(before);
        childless.writeTo(childlessOut);
        assertEquals(childlessOut.bytes(), out.bytes());

        StreamInput in = out.bytes().streamInput();
        in.setTransportVersion(before);
        FileSplit deserialized = new FileSplit(in);
        assertEquals(childless, deserialized);
        assertEquals(-1, in.read());
    }

    /**
     * The same split through both wire forms. The form before children carries the columns of the form with them: the
     * same names, types and nullability in the same order, each without what is below it. A schema of plain values
     * reads back the same through either.
     */
    public void testWireFormsBeforeAndWithChildrenCarryTheSameColumns() throws IOException {
        TransportVersion before = TransportVersionUtils.getPreviousVersion(FileSplit.ESQL_DATASET_FIELD_CHILDREN);
        List<DatasetField> schema = readSchemaWithChildren();
        StoragePath path = StoragePath.of("s3://b/f.parquet");
        FileSplit split = FileSplit.withReadSchema("file", path, 0, 10, ".parquet", Map.of(), Map.of(), null, schema);

        FileSplit withChildren = throughTheWire(split, TransportVersion.current());
        FileSplit beforeChildren = throughTheWire(split, before);
        assertEquals(split, withChildren);
        assertEquals(DatasetFieldSerializerTests.withoutChildren(withChildren.readSchema()), beforeChildren.readSchema());

        List<DatasetField> plainSchema = DatasetFieldSerializerTests.withoutChildren(schema);
        FileSplit plain = FileSplit.withReadSchema("file", path, 0, 10, ".parquet", Map.of(), Map.of(), null, plainSchema);
        assertEquals(plain, throughTheWire(plain, TransportVersion.current()));
        assertEquals(plain, throughTheWire(plain, before));
        // A split written before children is read the same by a node that knows them: the forms differ only in what follows.
        assertEquals(beforeChildren, throughTheWire(beforeChildren, TransportVersion.current()));
    }

    private static FileSplit throughTheWire(FileSplit split, TransportVersion version) throws IOException {
        BytesStreamOutput out = new BytesStreamOutput();
        out.setTransportVersion(version);
        split.writeTo(out);
        StreamInput in = out.bytes().streamInput();
        in.setTransportVersion(version);
        FileSplit read = new FileSplit(in);
        assertEquals(-1, in.read());
        return read;
    }

    private static List<DatasetField> readSchemaWithChildren() {
        DatasetField dims = listOfStructs(
            "dims",
            true,
            Map.of("w", datasetColumn("w", DataType.DOUBLE, true), "h", datasetColumn("h", DataType.DOUBLE, false))
        );
        DatasetField items = listOfStructs("items", true, Map.of("sku", datasetColumn("sku", DataType.KEYWORD, true), "dims", dims));
        return List.of(datasetColumn("id", DataType.LONG, false), items);
    }

    private static String wireHex(FileSplit split, TransportVersion version) throws IOException {
        BytesStreamOutput out = new BytesStreamOutput();
        out.setTransportVersion(version);
        split.writeTo(out);
        return HexFormat.of().formatHex(BytesReference.toBytes(out.bytes()));
    }

    public void testFrozenPartitionMapIsReusedAndNullsRoundTrip() throws IOException {
        Map<String, Object> values = new LinkedHashMap<>();
        values.put(FileMetadataColumns.DIRECTORY, null);
        values.put(FileMetadataColumns.MODIFIED, null);
        values.put("year", 2024);
        Map<String, Object> frozen = Collections.unmodifiableMap(values);
        long copiesBefore = FileSplit.defensivePartitionMapCopies();
        StoragePath path = StoragePath.of("s3://bucket/file.parquet");
        FileSplit split = new FileSplit("file", path, 0, 10, ".parquet", Map.of("k", "v"), frozen);

        assertSame(frozen, split.partitionValues());
        assertEquals(copiesBefore, FileSplit.defensivePartitionMapCopies());
        expectThrows(UnsupportedOperationException.class, () -> split.partitionValues().put("x", 1));

        BytesStreamOutput out = new BytesStreamOutput();
        out.writeNamedWriteable(split);
        StreamInput in = new NamedWriteableAwareStreamInput(out.bytes().streamInput(), registry);
        FileSplit deserialized = (FileSplit) in.readNamedWriteable(ExternalSplit.class);

        assertNull(deserialized.partitionValues().get(FileMetadataColumns.DIRECTORY));
        assertNull(deserialized.partitionValues().get(FileMetadataColumns.MODIFIED));
        assertEquals(2024, deserialized.partitionValues().get("year"));
        assertEquals(split, deserialized);
    }

    public void testMutablePartitionMapIsDefensivelyCopied() {
        Map<String, Object> mutable = new LinkedHashMap<>();
        mutable.put("year", 2024);
        long copiesBefore = FileSplit.defensivePartitionMapCopies();
        FileSplit split = new FileSplit("file", StoragePath.of("s3://bucket/file.parquet"), 0, 10, ".parquet", Map.of(), mutable);

        assertEquals(copiesBefore + 1, FileSplit.defensivePartitionMapCopies());
        assertNotSame(mutable, split.partitionValues());
        mutable.put("extra", 1);
        assertNull(split.partitionValues().get("extra"));
        assertEquals(2024, split.partitionValues().get("year"));
    }

    /** A layered view is frozen as-is and round-trips by value. Copying it would drop the shared directory tuple. */
    public void testLayeredPartitionMapRoundTripsAndIsNotCopied() throws IOException {
        Map<String, Object> shared = new LinkedHashMap<>();
        shared.put("year", 2024);
        shared.put(FileMetadataColumns.DIRECTORY, new BytesRef("s3://bucket/year=2024"));
        Map<String, Object> overlay = new LinkedHashMap<>();
        overlay.put(FileMetadataColumns.NAME, new BytesRef("a.parquet"));
        LayeredPartitionMap view = new LayeredPartitionMap(Collections.unmodifiableMap(shared), Collections.unmodifiableMap(overlay));
        long copiesBefore = FileSplit.defensivePartitionMapCopies();
        StoragePath path = StoragePath.of("s3://bucket/year=2024/a.parquet");
        FileSplit split = new FileSplit("file", path, 0, 10, ".parquet", Map.of(), view);

        assertSame(view, split.partitionValues());
        assertEquals(copiesBefore, FileSplit.defensivePartitionMapCopies());
        expectThrows(UnsupportedOperationException.class, () -> split.partitionValues().put("x", 1));
        assertEquals(
            List.of("year", FileMetadataColumns.NAME, FileMetadataColumns.DIRECTORY),
            new ArrayList<>(split.partitionValues().keySet())
        );

        BytesStreamOutput out = new BytesStreamOutput();
        out.writeNamedWriteable(split);
        StreamInput in = new NamedWriteableAwareStreamInput(out.bytes().streamInput(), registry);
        FileSplit deserialized = (FileSplit) in.readNamedWriteable(ExternalSplit.class);

        assertEquals(split.partitionValues(), deserialized.partitionValues());
        assertEquals(split, deserialized);
        assertEquals(new BytesRef("a.parquet"), deserialized.partitionValues().get(FileMetadataColumns.NAME));
        assertEquals(2024, deserialized.partitionValues().get("year"));
    }

    public void testCurrentTransportVersionOmitsDerivedLocationKeys() throws IOException {
        StoragePath path = StoragePath.of("s3://bucket/data/year=2024/file.parquet");
        FileSplit split = new FileSplit("file", path, 0, 100, ".parquet", Map.of(), Map.of("year", 2024));
        BytesStreamOutput out = new BytesStreamOutput();
        out.setTransportVersion(TransportVersion.current());
        split.writeTo(out);

        StreamInput in = out.bytes().streamInput();
        in.setTransportVersion(TransportVersion.current());
        FileSplit deserialized = new FileSplit(in);

        assertFalse(deserialized.partitionValues().containsKey(FileMetadataColumns.PATH));
        assertFalse(deserialized.partitionValues().containsKey(FileMetadataColumns.NAME));
        assertFalse(deserialized.partitionValues().containsKey(FileMetadataColumns.DIRECTORY));
        assertEquals(2024, deserialized.partitionValues().get("year"));
        assertFalse(split.partitionValues().containsKey(FileMetadataColumns.PATH));
    }

    public void testOlderTransportVersionWritesDerivedLocationKeys() throws IOException {
        StoragePath path = StoragePath.of("s3://bucket/data/year=2024/file.parquet");
        Map<String, Object> stored = Map.of("year", 2024, FileMetadataColumns.SIZE, 100L);
        FileSplit split = new FileSplit("file", path, 0, 40, ".parquet", Map.of(), stored);
        TransportVersion old = TransportVersionUtils.getPreviousVersion(FileSplit.ESQL_DERIVE_FILE_LOCATION);
        BytesStreamOutput out = new BytesStreamOutput();
        out.setTransportVersion(old);
        split.writeTo(out);

        assertEquals(100L, split.partitionValues().get(FileMetadataColumns.SIZE));
        assertFalse(
            "writing an older version must not mutate the stored map",
            split.partitionValues().containsKey(FileMetadataColumns.PATH)
        );

        StreamInput in = out.bytes().streamInput();
        in.setTransportVersion(old);
        FileSplit deserialized = new FileSplit(in);
        assertEquals(new BytesRef(path.toString()), deserialized.partitionValues().get(FileMetadataColumns.PATH));
        assertEquals(new BytesRef(path.objectName()), deserialized.partitionValues().get(FileMetadataColumns.NAME));
        assertEquals(new BytesRef(path.parentDirectory().toString()), deserialized.partitionValues().get(FileMetadataColumns.DIRECTORY));
        assertEquals(100L, deserialized.partitionValues().get(FileMetadataColumns.SIZE));
        assertEquals(2024, deserialized.partitionValues().get("year"));

        BytesRef legacyPath = new BytesRef("s3://bucket/legacy.parquet");
        Map<String, Object> withPath = new LinkedHashMap<>();
        withPath.put(FileMetadataColumns.PATH, legacyPath);
        withPath.put("year", 2024);
        FileSplit legacy = new FileSplit("file", path, 0, 40, ".parquet", Map.of(), withPath);
        BytesStreamOutput legacyOut = new BytesStreamOutput();
        legacyOut.setTransportVersion(old);
        legacy.writeTo(legacyOut);
        StreamInput legacyIn = legacyOut.bytes().streamInput();
        legacyIn.setTransportVersion(old);
        FileSplit legacyRead = new FileSplit(legacyIn);
        assertEquals(legacyPath, legacyRead.partitionValues().get(FileMetadataColumns.PATH));
        assertEquals(legacyPath, legacy.partitionValues().get(FileMetadataColumns.PATH));
        assertEquals(new BytesRef(path.objectName()), legacyRead.partitionValues().get(FileMetadataColumns.NAME));
        assertEquals(new BytesRef(path.parentDirectory().toString()), legacyRead.partitionValues().get(FileMetadataColumns.DIRECTORY));
    }

    private static DatasetField listOfStructs(String name, boolean nullable, Map<String, DatasetField> fields) {
        return DatasetField.list(name, nullable, DatasetField.struct("element", true, fields));
    }
}
