/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.NamedWriteableAwareStreamInput;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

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
     * Mixes {@code Nullability.TRUE} and {@code FALSE} attributes to prove the bit round-trips faithfully.
     */
    public void testNamedWriteableRoundTripWithNonNullReadSchema() throws IOException {
        StoragePath path = StoragePath.of("s3://bucket/data.csv");
        List<Attribute> schema = List.of(
            new ReferenceAttribute(Source.EMPTY, null, "col0", DataType.KEYWORD, Nullability.TRUE, null, false),
            new ReferenceAttribute(Source.EMPTY, null, "col1", DataType.INTEGER, Nullability.FALSE, null, false),
            new ReferenceAttribute(Source.EMPTY, null, "col2", DataType.DOUBLE, Nullability.TRUE, null, false)
        );
        FileSplit original = FileSplit.withReadSchema("file", path, 0, 2048, ".csv", Map.of(), Map.of(), null, schema);

        BytesStreamOutput out = new BytesStreamOutput();
        out.writeNamedWriteable(original);

        StreamInput in = new NamedWriteableAwareStreamInput(out.bytes().streamInput(), registry);
        FileSplit deserialized = (FileSplit) in.readNamedWriteable(ExternalSplit.class);

        assertEquals("equal although the receiver's attributes carry ids of their own", original, deserialized);
        assertEquals(original.hashCode(), deserialized.hashCode());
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
     * The exact bytes a split with a read schema writes: (count, name, type name, nullable) per column after the fields
     * every split writes. A literal, so a change to the read schema's representation that alters the wire fails here.
     */
    public void testReadSchemaWireBytes() throws IOException {
        List<Attribute> schema = List.of(
            readColumn("id", DataType.LONG, Nullability.FALSE),
            readColumn("name", DataType.KEYWORD, Nullability.TRUE),
            readColumn("score", DataType.DOUBLE, Nullability.TRUE)
        );
        FileSplit split = FileSplit.withReadSchema(
            "file",
            StoragePath.of("s3://bucket/a.csv"),
            0,
            100,
            ".csv",
            Map.of(),
            Map.of(),
            null,
            schema
        );
        BytesStreamOutput out = new BytesStreamOutput();
        out.setTransportVersion(TransportVersion.current());
        split.writeTo(out);
        String expected = String.join(
            "",
            "0466696c65", // source type "file"
            "1173333a2f2f6275636b65742f612e637376", // path
            "0064", // offset 0, length 100
            "01042e637376", // format ".csv"
            "0a000a00", // empty config and partition values
            "0000", // no column mapping, no split stats
            "0103", // read schema present, three columns
            "026964046c6f6e6700", // id, long, not nullable
            "046e616d65076b6579776f726401", // name, keyword, nullable
            "0573636f726506646f75626c6501" // score, double, nullable
        );
        assertEquals(expected, HexFormat.of().formatHex(BytesReference.toBytes(out.bytes())));

        StreamInput in = new NamedWriteableAwareStreamInput(new BytesArray(HexFormat.of().parseHex(expected)).streamInput(), registry);
        in.setTransportVersion(TransportVersion.current());
        assertEquals(split, new FileSplit(in));
    }

    /** The read schema compares by each column's name, type and nullability, not by attribute id. */
    public void testReadSchemaEqualityIgnoresAttributeIds() {
        StoragePath path = StoragePath.of("s3://bucket/data.csv");
        FileSplit split = splitReading(path, readColumn("a", DataType.KEYWORD, Nullability.TRUE));
        FileSplit sameColumn = splitReading(path, readColumn("a", DataType.KEYWORD, Nullability.TRUE));
        assertEquals(split, sameColumn);
        assertEquals(split.hashCode(), sameColumn.hashCode());
        assertNotEquals(split, splitReading(path, readColumn("a", DataType.KEYWORD, Nullability.FALSE)));
        assertNotEquals(split, splitReading(path, readColumn("a", DataType.LONG, Nullability.TRUE)));
        assertNotEquals(split, splitReading(path, readColumn("b", DataType.KEYWORD, Nullability.TRUE)));
    }

    private static FileSplit splitReading(StoragePath path, Attribute column) {
        return FileSplit.withReadSchema("file", path, 0, 2048, ".csv", Map.of(), Map.of(), null, List.of(column));
    }

    private static Attribute readColumn(String name, DataType type, Nullability nullability) {
        return new ReferenceAttribute(Source.EMPTY, null, name, type, nullability, null, false);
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
}
