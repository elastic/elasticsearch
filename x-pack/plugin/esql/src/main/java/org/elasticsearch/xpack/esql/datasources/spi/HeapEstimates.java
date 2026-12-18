/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.core.Nullable;

import java.util.Map;
import java.util.Optional;

/**
 * Heap weights for the caches and planning reservations that hold datasource values. Lives in {@code spi} so the
 * cache, the {@link FileList} implementations, and the resolver can charge the same estimate without the SPI
 * depending on cache internals.
 */
public final class HeapEstimates {

    /** Flat per-entry charge shared by the map and statistics estimates. Not a measured size. */
    private static final long MAP_ENTRY_BYTES = 100L;

    /**
     * Allowance for the object that holds one schema column, excluding its name. Sized for a {@code ReferenceAttribute}
     * plus its {@code NameId}, which is larger than a {@link DatasetField}. Not a measured deep size.
     */
    private static final long COLUMN_SHELL_BYTES = 128L;

    /** Shallow size of each {@link DatasetField} record on this JVM. They differ: each holds only what its kind has. */
    private static final long VALUE_FIELD_SHELL_BYTES = RamUsageEstimator.shallowSizeOfInstance(ValueDatasetField.class);
    private static final long STRUCT_FIELD_SHELL_BYTES = RamUsageEstimator.shallowSizeOfInstance(StructDatasetField.class);
    private static final long LIST_FIELD_SHELL_BYTES = RamUsageEstimator.shallowSizeOfInstance(ListDatasetField.class);
    private static final long MAP_FIELD_SHELL_BYTES = RamUsageEstimator.shallowSizeOfInstance(MapDatasetField.class);

    private HeapEstimates() {}

    /**
     * Heap one schema column keeps reachable: its object shell plus its name. The name is charged because a
     * flattened nested field is named by its whole dotted path, so a column's name can dwarf the rest of it and a
     * schema's size is then the sum of its names, not its column count.
     *
     * @param nameLength {@code String#length()} of the column name
     */
    public static long columnBytes(int nameLength) {
        return COLUMN_SHELL_BYTES + stringBytes(nameLength);
    }

    /**
     * {@link #columnBytes(int)} of a field plus, recursively, of each of its children, so a field that describes the
     * fields inside it is charged for them too.
     */
    public static long columnBytes(DatasetField field) {
        long bytes = columnBytes(field.name().length());
        return switch (field) {
            case ValueDatasetField value -> bytes;
            case StructDatasetField struct -> {
                for (DatasetField child : struct.fields().values()) {
                    bytes += columnBytes(child);
                }
                yield bytes;
            }
            case ListDatasetField list -> bytes + columnBytes(list.element());
            case MapDatasetField map -> bytes + columnBytes(map.key()) + columnBytes(map.value());
        };
    }

    /**
     * Heap a {@link DatasetField} keeps reachable: the record itself and its name and, recursively, each child. Only a
     * struct holds a map of its children and is charged for that map's entries: a list and a map hold theirs directly,
     * and a value holds none. Unlike {@link #columnBytes(DatasetField)}, which charges every field the allowance of a
     * planning column, this is the shape of the field itself.
     */
    public static long fieldBytes(DatasetField field) {
        long name = stringBytes(field.name());
        return switch (field) {
            case ValueDatasetField value -> VALUE_FIELD_SHELL_BYTES + name;
            case StructDatasetField struct -> {
                long bytes = STRUCT_FIELD_SHELL_BYTES + name + mapShapeBytes(struct.fields());
                for (DatasetField child : struct.fields().values()) {
                    bytes += fieldBytes(child);
                }
                yield bytes;
            }
            case ListDatasetField list -> LIST_FIELD_SHELL_BYTES + name + fieldBytes(list.element());
            case MapDatasetField map -> MAP_FIELD_SHELL_BYTES + name + fieldBytes(map.key()) + fieldBytes(map.value());
        };
    }

    /**
     * About 40 bytes for the {@code String} object and its backing array headers on a 64-bit JVM with compressed
     * references, plus two bytes per character. Both parts round up on purpose (compact Latin-1 strings use one byte
     * per character); this feeds a cache budget, where over-counting evicts a little early and under-counting lets the
     * cache outgrow its budget.
     */
    public static long stringBytes(@Nullable String s) {
        return stringBytes(s != null ? s.length() : 0);
    }

    /**
     * {@link #stringBytes(String)} for a string of {@code length} characters that has not been built yet, so a charge
     * can precede the allocation it covers.
     */
    public static long stringBytes(int length) {
        return 40 + length * (long) Character.BYTES;
    }

    /**
     * About 40 bytes for the {@link BytesRef} object and its backing array headers, plus the live byte length.
     * Keyword extrema harvested from text are stored as {@code BytesRef}s; under-counting them lets the schema cache
     * retain unbounded text against a fixed byte budget.
     */
    public static long bytesRefBytes(@Nullable BytesRef bytes) {
        return 40 + (bytes != null ? bytes.length : 0L);
    }

    /**
     * Shape charge (~100B per entry) plus payload for {@link String} / {@link BytesRef} values. Fixed-size
     * values (numbers, booleans) stay on the flat constant alone. Nested maps recurse one level for
     * per-stripe statistics; deeper nesting is not expected in this metadata map.
     */
    public static long mapBytes(@Nullable Map<String, Object> map) {
        if (map == null) {
            return 0L;
        }
        long bytes = mapShapeBytes(map);
        for (Object value : map.values()) {
            bytes += valuePayloadBytes(value);
            if (value instanceof Map<?, ?> nested) {
                bytes += mapShapeBytes(nested);
                for (Object nestedValue : nested.values()) {
                    bytes += valuePayloadBytes(nestedValue);
                }
            }
        }
        return bytes;
    }

    /**
     * The ~100B per-entry shape charge of {@link #mapBytes} without any value payload. For a shallow copy of a map
     * ({@code Map.copyOf}, {@code new HashMap<>(other)}): the copy owns its entries, but its keys and values are the
     * same objects as the original's, so charging their text again counts each string once per copy.
     */
    public static long mapShapeBytes(@Nullable Map<?, ?> map) {
        return map == null ? 0L : MAP_ENTRY_BYTES * map.size();
    }

    /**
     * A {@link SourceStatistics} held in memory: a shell, plus per column the same ~100B entry charge as
     * {@link #mapBytes}, the column name, and the payload of variable-width extrema. Not a measured deep size.
     */
    public static long statisticsBytes(SourceStatistics statistics) {
        long bytes = 64L;
        Optional<Map<String, SourceStatistics.ColumnStatistics>> columns = statistics.columnStatistics();
        if (columns != null && columns.isPresent()) {
            for (Map.Entry<String, SourceStatistics.ColumnStatistics> column : columns.get().entrySet()) {
                bytes += MAP_ENTRY_BYTES + stringBytes(column.getKey());
                SourceStatistics.ColumnStatistics stats = column.getValue();
                if (stats != null) {
                    bytes += valuePayloadBytes(stats.minValue().orElse(null));
                    bytes += valuePayloadBytes(stats.maxValue().orElse(null));
                }
            }
        }
        return bytes;
    }

    private static long valuePayloadBytes(@Nullable Object value) {
        if (value instanceof String s) {
            return stringBytes(s);
        }
        if (value instanceof BytesRef bytesRef) {
            return bytesRefBytes(bytesRef);
        }
        return 0L;
    }
}
