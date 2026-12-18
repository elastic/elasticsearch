/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.cache;

import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.SourceStatisticsSerializer;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.HeapEstimates;
import org.elasticsearch.xpack.esql.datasources.spi.ListDatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceStatistics;
import org.elasticsearch.xpack.esql.datasources.spi.ValueDatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.WidenedColumn;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.datasetColumn;

public class SchemaCacheEntryTests extends ESTestCase {

    public void testFromSourceMetadataPreservesIdentityFields() {
        List<DatasetField> schema = List.of(attr("id", DataType.INTEGER), attr("name", DataType.KEYWORD));
        SourceMetadata meta = meta(schema, "parquet", "s3://bucket/file.parquet", Map.of("k", "v"), Map.of("c", "d"), null);

        SchemaCacheEntry entry = SchemaCacheEntry.from(meta);

        assertEquals("parquet", entry.sourceType());
        assertEquals("s3://bucket/file.parquet", entry.location());
        assertEquals(Map.of("c", "d"), entry.connectorConfig());
        List<DatasetField> columns = entry.schema();
        assertEquals(2, columns.size());
        assertEquals("id", columns.get(0).name());
        assertEquals(DataType.INTEGER, columns.get(0).dataType());
        assertEquals("name", columns.get(1).name());
        assertEquals(DataType.KEYWORD, columns.get(1).dataType());
    }

    public void testFromSourceMetadataEmbedsStatisticsIntoSafeMetadata() {
        SourceStatistics stats = new SourceStatistics() {
            @Override
            public OptionalLong rowCount() {
                return OptionalLong.of(42_000L);
            }

            @Override
            public OptionalLong sizeInBytes() {
                return OptionalLong.of(99_000L);
            }

            @Override
            public OptionalLong readableUnitCount() {
                return OptionalLong.of(1L);
            }

            @Override
            public Optional<Map<String, ColumnStatistics>> columnStatistics() {
                return Optional.empty();
            }
        };
        SourceMetadata meta = meta(List.of(attr("x", DataType.LONG)), "parquet", "p", Map.of("orig", true), Map.of(), stats);

        SchemaCacheEntry entry = SchemaCacheEntry.from(meta);

        // Stats live as flat keys inside safeMetadata — same shape every existing reader expects.
        assertEquals(42_000L, entry.safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        assertEquals(99_000L, entry.safeMetadata().get(SourceStatisticsSerializer.STATS_SIZE_BYTES));
        assertEquals(1L, entry.safeMetadata().get(SourceStatisticsSerializer.STATS_READABLE_UNIT_COUNT));
        // Original metadata entries survive alongside.
        assertEquals(true, entry.safeMetadata().get("orig"));
    }

    public void testFromSourceMetadataPassesSafeMetadataThroughWhenStatisticsAbsent() {
        SourceMetadata meta = meta(List.of(attr("x", DataType.LONG)), "parquet", "p", Map.of("k", 1), Map.of(), null);

        SchemaCacheEntry entry = SchemaCacheEntry.from(meta);

        assertEquals(Map.of("k", 1), entry.safeMetadata());
        assertNull(entry.safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
    }

    public void testFromSourceMetadataEmbedsColumnStatistics() {
        SourceStatistics stats = new SourceStatistics() {
            @Override
            public OptionalLong rowCount() {
                return OptionalLong.of(10);
            }

            @Override
            public OptionalLong sizeInBytes() {
                return OptionalLong.empty();
            }

            @Override
            public Optional<Map<String, ColumnStatistics>> columnStatistics() {
                return Optional.of(Map.of("id", new ColumnStatistics() {
                    @Override
                    public OptionalLong nullCount() {
                        return OptionalLong.of(3);
                    }

                    @Override
                    public OptionalLong distinctCount() {
                        return OptionalLong.empty();
                    }

                    @Override
                    public Optional<Object> minValue() {
                        return Optional.of(7L);
                    }

                    @Override
                    public Optional<Object> maxValue() {
                        return Optional.of(99L);
                    }

                    @Override
                    public OptionalLong sizeInBytes() {
                        return OptionalLong.of(40);
                    }
                }));
            }
        };
        SourceMetadata meta = meta(List.of(attr("id", DataType.LONG)), "parquet", "p", Map.of(), Map.of(), stats);

        SchemaCacheEntry entry = SchemaCacheEntry.from(meta);

        assertEquals(Long.valueOf(3), SourceStatisticsSerializer.extractColumnNullCount(entry.safeMetadata(), "id"));
        assertEquals(7L, SourceStatisticsSerializer.extractColumnMin(entry.safeMetadata(), "id"));
        assertEquals(99L, SourceStatisticsSerializer.extractColumnMax(entry.safeMetadata(), "id"));
        assertEquals(Long.valueOf(40), SourceStatisticsSerializer.extractColumnSizeBytes(entry.safeMetadata(), "id"));
    }

    public void testColumns() {
        SchemaCacheEntry entry = SchemaCacheEntry.from(
            List.of(datasetColumn("n", DataType.LONG, true), datasetColumn("s", DataType.KEYWORD, false)),
            "parquet",
            "p",
            Map.of(),
            Map.of()
        );

        assertEquals(List.of(datasetColumn("n", DataType.LONG, true), datasetColumn("s", DataType.KEYWORD, false)), entry.schema());
    }

    /** A column without children costs the list's reference to it, the field record and its name. */
    public void testEstimatedBytesPerColumn() {
        DatasetField b = DatasetField.value("b", DataType.KEYWORD, false);
        SchemaCacheEntry one = entry(List.of(DatasetField.value("a", DataType.LONG, true)));
        SchemaCacheEntry two = entry(List.of(DatasetField.value("a", DataType.LONG, true), b));
        assertEquals(
            SchemaCacheEntry.SLOT_BYTES + RamUsageEstimator.shallowSizeOfInstance(ValueDatasetField.class) + HeapEstimates.stringBytes("b"),
            two.estimatedBytes() - one.estimatedBytes()
        );
    }

    /**
     * The weight is the entry's fixed part, a slot and {@link HeapEstimates#fieldBytes} per field, and the rest of what
     * it holds, so the estimate walks exactly what the entry stores.
     */
    public void testEstimatedBytesIsTheSumOverFields() {
        List<DatasetField> schema = List.of(DatasetField.value("id", DataType.LONG, false), withChildren("items"));
        Map<String, Object> metadata = Map.of("k", "v");
        Map<String, Object> config = Map.of("c", "d");
        SchemaCacheEntry entry = new SchemaCacheEntry(schema, "parquet", "s3://b/f.parquet", metadata, config, List.of("w"), List.of());

        long expected = SchemaCacheEntry.FIXED_BYTES;
        for (DatasetField field : schema) {
            expected += SchemaCacheEntry.SLOT_BYTES + HeapEstimates.fieldBytes(field);
        }
        expected += HeapEstimates.stringBytes("parquet") + HeapEstimates.stringBytes("s3://b/f.parquet") + HeapEstimates.stringBytes("w");
        expected += HeapEstimates.mapBytes(metadata) + HeapEstimates.mapBytes(config);
        assertEquals(expected, entry.estimatedBytes());
        assertEquals(expected - HeapEstimates.mapBytes(metadata), entry.withSafeMetadata(Map.of()).estimatedBytes());
    }

    public void testConstructorDefensivelyCopiesMaps() {
        // safeMetadata + connectorConfig must be defensive-copied so mutating the caller's map
        // after construction can't leak into cached state.
        Map<String, Object> mutableMeta = new HashMap<>();
        mutableMeta.put("k", "v");
        Map<String, Object> mutableConfig = new HashMap<>();
        mutableConfig.put("c", 1);

        SchemaCacheEntry entry = SchemaCacheEntry.from(List.of(attr("x", DataType.INTEGER)), "p", "l", mutableMeta, mutableConfig);

        mutableMeta.put("leaked", "v");
        mutableConfig.put("leaked", 1);

        assertEquals(Set.of("k"), entry.safeMetadata().keySet());
        assertEquals(Set.of("c"), entry.connectorConfig().keySet());
    }

    public void testConstructorTreatsNullMapsAsEmpty() {
        SchemaCacheEntry entry = SchemaCacheEntry.from(List.of(attr("x", DataType.INTEGER)), "p", "l", null, null);

        assertEquals(Map.of(), entry.safeMetadata());
        assertEquals(Map.of(), entry.connectorConfig());
    }

    public void testEstimatedBytesScalesWithColumnCount() {
        SchemaCacheEntry small = SchemaCacheEntry.from(List.of(attr("a", DataType.INTEGER)), "p", "l", Map.of(), Map.of());
        SchemaCacheEntry large = SchemaCacheEntry.from(
            List.of(attr("a", DataType.INTEGER), attr("b", DataType.LONG), attr("c", DataType.KEYWORD)),
            "p",
            "l",
            Map.of(),
            Map.of()
        );

        assertTrue("estimatedBytes must grow with column count", large.estimatedBytes() > small.estimatedBytes());
    }

    private static DatasetField attr(String name, DataType type) {
        return datasetColumn(name, type, false);
    }

    private static SourceMetadata meta(
        List<DatasetField> schema,
        String sourceType,
        String location,
        Map<String, Object> sourceMetadata,
        Map<String, Object> config,
        SourceStatistics stats
    ) {
        return new SourceMetadata() {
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
                return location;
            }

            @Override
            public Map<String, Object> sourceMetadata() {
                return sourceMetadata;
            }

            @Override
            public Map<String, Object> config() {
                return config;
            }

            @Override
            public Optional<SourceStatistics> statistics() {
                return Optional.ofNullable(stats);
            }
        };
    }

    /** Resolve-time notices are part of the cached entry, so a warm resolve replays them exactly like a cold one. */
    public void testFromPreservesWarningsThroughCopies() {
        SimpleSourceMetadata meta = new SimpleSourceMetadata(List.of(attr("id", DataType.INTEGER)), "csv", "file:///a.csv").withWarnings(
            List.of("first notice", "second notice")
        );

        SchemaCacheEntry entry = SchemaCacheEntry.from(meta);

        assertEquals(List.of("first notice", "second notice"), entry.warnings());
        assertEquals(List.of("first notice", "second notice"), entry.withSafeMetadata(Map.of("k", "v")).warnings());
        assertEquals(List.of(), SchemaCacheEntry.from(new SimpleSourceMetadata(meta.schema(), "csv", "file:///a.csv")).warnings());
        SchemaCacheEntry bare = SchemaCacheEntry.from(new SimpleSourceMetadata(meta.schema(), "csv", "file:///a.csv"));
        assertTrue("cached notices must count against the cache budget", entry.estimatedBytes() > bare.estimatedBytes());
    }

    /**
     * A within-file widening record is part of the cached entry too, so a warm resolve still lets
     * {@code schema_resolution: strict} refuse it exactly like a cold one.
     */
    public void testFromPreservesWidenedColumnsThroughCopies() {
        WidenedColumn widened = new WidenedColumn("a", DataType.INTEGER, DataType.KEYWORD, "oops", 3);
        SimpleSourceMetadata meta = new SimpleSourceMetadata(List.of(attr("a", DataType.KEYWORD)), "csv", "file:///a.csv")
            .withWidenedColumns(List.of(widened));

        SchemaCacheEntry entry = SchemaCacheEntry.from(meta);

        assertEquals(List.of(widened), entry.widenedColumns());
        assertEquals(List.of(widened), entry.withSafeMetadata(Map.of("k", "v")).widenedColumns());
        assertEquals(List.of(), SchemaCacheEntry.from(new SimpleSourceMetadata(meta.schema(), "csv", "file:///a.csv")).widenedColumns());
        SchemaCacheEntry bare = SchemaCacheEntry.from(new SimpleSourceMetadata(meta.schema(), "csv", "file:///a.csv"));
        assertTrue("a cached widening record must count against the cache budget", entry.estimatedBytes() > bare.estimatedBytes());
    }

    public void testSchemaPreservesChildren() {
        DatasetField items = withChildren("items");
        List<DatasetField> schema = List.of(attr("id", DataType.LONG), items);

        SchemaCacheEntry entry = SchemaCacheEntry.from(schema, "parquet", "file:///a.parquet", Map.of(), Map.of());

        assertEquals(schema, entry.schema());
        assertEquals(items.children(), entry.schema().get(1).children());
        assertEquals(schema, entry.withSafeMetadata(Map.of("k", "v")).schema());
    }

    /** A list holds its element itself, without a map, so over a value of its name it costs its element and what its record adds. */
    public void testChildrenAreWeighed() {
        ListDatasetField items = (ListDatasetField) withChildren("items");
        SchemaCacheEntry withChildren = entry(List.of(items));
        SchemaCacheEntry without = entry(List.of(DatasetField.value("items", DataType.UNSUPPORTED, true)));
        long childBytes = HeapEstimates.fieldBytes(items.element()) + RamUsageEstimator.shallowSizeOfInstance(ListDatasetField.class)
            - RamUsageEstimator.shallowSizeOfInstance(ValueDatasetField.class);
        assertEquals(childBytes, withChildren.estimatedBytes() - without.estimatedBytes());
    }

    public void testSchemasDifferingOnlyInChildrenDiffer() {
        SchemaCacheEntry withChildren = entry(List.of(withChildren("items")));
        SchemaCacheEntry without = entry(List.of(DatasetField.value("items", DataType.UNSUPPORTED, true)));
        assertNotEquals(withChildren.schema(), without.schema());
        assertEquals(withChildren.schema(), entry(List.of(withChildren("items"))).schema());
    }

    /**
     * Entries compare by identity. {@code Cache} evicts an entry by comparing its value with the one mapped now, so an entry
     * equal to its replacement would take the replacement's mapping with it.
     */
    public void testEntriesWithEqualContentAreNotEqual() {
        assertNotEquals(entry(List.of(withChildren("items"))), entry(List.of(withChildren("items"))));
        // The constructor's copy returns an immutable list as it is, so these two entries hold the same list.
        List<DatasetField> shared = List.of(withChildren("items"));
        assertNotEquals(entry(shared), entry(shared));
    }

    public void testConstructorCopiesSchema() {
        List<DatasetField> schema = new ArrayList<>();
        schema.add(withChildren("items"));
        SchemaCacheEntry entry = entry(schema);
        long weight = entry.estimatedBytes();

        schema.add(DatasetField.value("qty", DataType.LONG, true));

        assertEquals(List.of(withChildren("items")), entry.schema());
        expectThrows(UnsupportedOperationException.class, () -> entry.schema().add(DatasetField.value("x", DataType.LONG, true)));
        assertEquals(weight, entry.withSafeMetadata(Map.of()).estimatedBytes());
        assertSame(entry.schema(), entry.withSafeMetadata(Map.of()).schema());
    }

    private static SchemaCacheEntry entry(List<DatasetField> schema) {
        return SchemaCacheEntry.from(schema, "parquet", "p", Map.of(), Map.of());
    }

    private static DatasetField withChildren(String name) {
        return DatasetField.list(
            name,
            true,
            DatasetField.struct(
                "element",
                true,
                Map.of(
                    "sku",
                    DatasetField.value("sku", DataType.KEYWORD, true),
                    "addr.city",
                    DatasetField.value("addr.city", DataType.KEYWORD, true)
                )
            )
        );
    }

}
