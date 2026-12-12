/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.cache;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.SourceStatisticsSerializer;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.HeapEstimates;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceStatistics;
import org.elasticsearch.xpack.esql.datasources.spi.WidenedColumn;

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
        List<DatasetField> rebuilt = entry.toAttributes();
        assertEquals(2, rebuilt.size());
        assertEquals("id", rebuilt.get(0).name());
        assertEquals(DataType.INTEGER, rebuilt.get(0).dataType());
        assertEquals("name", rebuilt.get(1).name());
        assertEquals(DataType.KEYWORD, rebuilt.get(1).dataType());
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

        assertEquals(List.of(datasetColumn("n", DataType.LONG, true), datasetColumn("s", DataType.KEYWORD, false)), entry.toAttributes());
    }

    /** A column costs its name, a type reference and one byte of nullability. */
    public void testEstimatedBytesPerColumn() {
        SchemaCacheEntry one = new SchemaCacheEntry(
            new String[] { "a" },
            new DataType[] { DataType.LONG },
            new boolean[] { true },
            "parquet",
            "p",
            Map.of(),
            Map.of(),
            List.of(),
            List.of()
        );
        SchemaCacheEntry two = new SchemaCacheEntry(
            new String[] { "a", "b" },
            new DataType[] { DataType.LONG, DataType.KEYWORD },
            new boolean[] { true, false },
            "parquet",
            "p",
            Map.of(),
            Map.of(),
            List.of(),
            List.of()
        );
        assertEquals(SchemaCacheEntry.estimatedStringBytes("b") + Long.BYTES + 1, two.estimatedBytes() - one.estimatedBytes());
        // Columns without children weigh the same whichever way the entry is built.
        SchemaCacheEntry fromFields = SchemaCacheEntry.from(
            List.of(DatasetField.value("a", DataType.LONG, true), DatasetField.value("b", DataType.KEYWORD, false)),
            "parquet",
            "p",
            Map.of(),
            Map.of()
        );
        assertEquals(two.estimatedBytes(), fromFields.estimatedBytes());
    }

    public void testFromPrimitivesRejectsMismatchedColumnArrays() {
        // Direct primitive factory: this validation lives in the constructor.
        IllegalArgumentException ex = expectThrows(
            IllegalArgumentException.class,
            () -> new SchemaCacheEntry(
                new String[] { "a", "b" },
                new DataType[] { DataType.INTEGER },
                new boolean[] { true },
                "parquet",
                "p",
                Map.of(),
                Map.of(),
                List.of(),
                List.of()
            )
        );
        assertTrue(ex.getMessage().contains("same length"));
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

    public void testToAttributesPreservesChildren() {
        DatasetField items = withChildren("items");
        List<DatasetField> schema = List.of(attr("id", DataType.LONG), items);

        SchemaCacheEntry entry = SchemaCacheEntry.from(schema, "parquet", "file:///a.parquet", Map.of(), Map.of());

        assertEquals(schema, entry.toAttributes());
        assertEquals(items.children(), entry.toAttributes().get(1).children());
        assertEquals(schema, entry.withSafeMetadata(Map.of("k", "v")).toAttributes());
    }

    public void testChildrenAreWeighed() {
        DatasetField items = withChildren("items");
        SchemaCacheEntry withChildren = SchemaCacheEntry.from(List.of(items), "parquet", "file:///a.parquet", Map.of(), Map.of());
        SchemaCacheEntry without = SchemaCacheEntry.from(
            List.of(DatasetField.value("items", DataType.UNSUPPORTED, true)),
            "parquet",
            "file:///a.parquet",
            Map.of(),
            Map.of()
        );
        long childBytes = 0;
        for (DatasetField child : items.children().values()) {
            childBytes += HeapEstimates.fieldBytes(child);
        }
        // one reference slot for the single column's children, plus the children themselves
        assertEquals(Long.BYTES + childBytes, withChildren.estimatedBytes() - without.estimatedBytes());
    }

    public void testConstructorCopiesChildren() {
        Map<String, DatasetField> children = new HashMap<>();
        children.put("sku", DatasetField.value("sku", DataType.KEYWORD, true));
        SchemaCacheEntry entry = new SchemaCacheEntry(
            new String[] { "items" },
            new DataType[] { DataType.UNSUPPORTED },
            new boolean[] { true },
            List.of(children),
            "parquet",
            "p",
            Map.of(),
            Map.of(),
            List.of(),
            List.of()
        );
        long weight = entry.estimatedBytes();

        children.put("qty", DatasetField.value("qty", DataType.LONG, true));

        assertEquals(Set.of("sku"), entry.toAttributes().get(0).children().keySet());
        assertEquals(weight, entry.withSafeMetadata(Map.of()).estimatedBytes());
    }

    public void testConstructorRejectsChildKeyedByAnotherName() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new SchemaCacheEntry(
                new String[] { "items" },
                new DataType[] { DataType.UNSUPPORTED },
                new boolean[] { true },
                List.of(Map.of("qty", DatasetField.value("sku", DataType.KEYWORD, true))),
                "parquet",
                "p",
                Map.of(),
                Map.of(),
                List.of(),
                List.of()
            )
        );
        assertEquals("field [items] has child [sku] keyed as [qty]", e.getMessage());
    }

    public void testConstructorRejectsChildrenListOfAnotherLength() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new SchemaCacheEntry(
                new String[] { "a", "b" },
                new DataType[] { DataType.UNSUPPORTED, DataType.LONG },
                new boolean[] { true, true },
                List.of(Map.of("sku", DatasetField.value("sku", DataType.KEYWORD, true))),
                "parquet",
                "p",
                Map.of(),
                Map.of(),
                List.of(),
                List.of()
            )
        );
        assertEquals("All column arrays must have the same length", e.getMessage());
    }

    private static DatasetField withChildren(String name) {
        return new DatasetField(
            name,
            DataType.UNSUPPORTED,
            true,
            Map.of(
                "sku",
                DatasetField.value("sku", DataType.KEYWORD, true),
                "addr.city",
                DatasetField.value("addr.city", DataType.KEYWORD, true)
            )
        );
    }

}
