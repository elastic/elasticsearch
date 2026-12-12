/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.cache;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.SourceStatisticsSerializer;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.HeapEstimates;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.WidenedColumn;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Cache entry for schema inference results. Stores the columns' names, types and nullabilities in arrays, and the
 * fields a column describes inside it as {@link DatasetField}s, the shape {@link #estimatedBytes()} weighs, instead of
 * one field object per column. Each call to {@link #toAttributes()} rebuilds the columns from them.
 * <p>
 * A class rather than a record so that {@link #estimatedBytes()} can be computed once. The shared
 * {@code Cache} runs its weigher TWICE on every hit that is not already at the LRU head:
 * {@code Cache.promote} sends an existing entry through {@code relinkAtHead}, whose {@code unlink}
 * subtracts {@code weigher.applyAsLong} from the running weight and whose {@code linkAtHead} adds it
 * back. The weight here is not a constant - it walks every column name, every warning, and both
 * metadata maps including the nested per-stripe maps - so recomputing it was the dominant cost of a warm
 * schema hit. The entry is immutable, so one computation in the constructor is exact; the enrichment
 * helper {@link #withSafeMetadata} builds a new entry and recomputes there.
 */
public final class SchemaCacheEntry {

    private final String[] columnNames;
    private final DataType[] columnTypes;
    private final boolean[] columnNullabilities;
    /** Per column, its children; empty, with no slot per column, when no column has any. */
    private final List<Map<String, DatasetField>> columnChildren;
    private final String sourceType;
    private final String location;
    private final Map<String, Object> safeMetadata;
    private final Map<String, Object> connectorConfig;
    private final List<String> warnings;
    private final List<WidenedColumn> widenedColumns;
    private final long estimatedBytes;

    public SchemaCacheEntry(
        String[] columnNames,
        DataType[] columnTypes,
        boolean[] columnNullabilities,
        String sourceType,
        String location,
        Map<String, Object> safeMetadata,
        Map<String, Object> connectorConfig,
        List<String> warnings,
        List<WidenedColumn> widenedColumns
    ) {
        this(
            columnNames,
            columnTypes,
            columnNullabilities,
            List.of(),
            sourceType,
            location,
            safeMetadata,
            connectorConfig,
            warnings,
            widenedColumns
        );
    }

    /**
     * @param columnChildren per column, the fields it describes inside it ({@link DatasetField#children()}), or an
     *                       empty map when it has none; an empty list when no column has any
     */
    public SchemaCacheEntry(
        String[] columnNames,
        DataType[] columnTypes,
        boolean[] columnNullabilities,
        List<Map<String, DatasetField>> columnChildren,
        String sourceType,
        String location,
        Map<String, Object> safeMetadata,
        Map<String, Object> connectorConfig,
        List<String> warnings,
        List<WidenedColumn> widenedColumns
    ) {
        if (columnNames.length != columnTypes.length
            || columnNames.length != columnNullabilities.length
            || (columnChildren.isEmpty() == false && columnNames.length != columnChildren.size())) {
            throw new IllegalArgumentException("All column arrays must have the same length");
        }
        // Checked here, as DatasetField does, so a bad entry fails once rather than on every toAttributes().
        for (int i = 0; i < columnChildren.size(); i++) {
            for (Map.Entry<String, DatasetField> child : columnChildren.get(i).entrySet()) {
                if (child.getValue().name().equals(child.getKey()) == false) {
                    throw new IllegalArgumentException(
                        "field [" + columnNames[i] + "] has child [" + child.getValue().name() + "] keyed as [" + child.getKey() + "]"
                    );
                }
            }
        }
        this.columnNames = columnNames;
        this.columnTypes = columnTypes;
        this.columnNullabilities = columnNullabilities;
        this.columnChildren = copyChildren(columnChildren);
        this.sourceType = sourceType;
        this.location = location;
        this.safeMetadata = safeMetadata != null ? Map.copyOf(safeMetadata) : Map.of();
        this.connectorConfig = connectorConfig != null ? Map.copyOf(connectorConfig) : Map.of();
        this.warnings = warnings != null ? List.copyOf(warnings) : List.of();
        this.widenedColumns = widenedColumns != null ? List.copyOf(widenedColumns) : List.of();
        this.estimatedBytes = computeEstimatedBytes();
    }

    /** {@code source} with {@code safeMetadata} replaced; its other components are reused as they are, validated when it was built. */
    private SchemaCacheEntry(SchemaCacheEntry source, Map<String, Object> safeMetadata) {
        this.columnNames = source.columnNames;
        this.columnTypes = source.columnTypes;
        this.columnNullabilities = source.columnNullabilities;
        this.columnChildren = source.columnChildren;
        this.sourceType = source.sourceType;
        this.location = source.location;
        this.safeMetadata = safeMetadata != null ? Map.copyOf(safeMetadata) : Map.of();
        this.connectorConfig = source.connectorConfig;
        this.warnings = source.warnings;
        this.widenedColumns = source.widenedColumns;
        this.estimatedBytes = computeEstimatedBytes();
    }

    public String[] columnNames() {
        return columnNames;
    }

    public DataType[] columnTypes() {
        return columnTypes;
    }

    public boolean[] columnNullabilities() {
        return columnNullabilities;
    }

    public String sourceType() {
        return sourceType;
    }

    public String location() {
        return location;
    }

    public Map<String, Object> safeMetadata() {
        return safeMetadata;
    }

    public Map<String, Object> connectorConfig() {
        return connectorConfig;
    }

    public List<String> warnings() {
        return warnings;
    }

    /** Columns the reader widened within one file; cached for the same reason the schema is. */
    public List<WidenedColumn> widenedColumns() {
        return widenedColumns;
    }

    /**
     * Component-wise, which compares the names, types and nullabilities arrays by reference and not by content - the
     * semantics a component-wise {@code Objects.equals} gives - and every other component, the children included, by
     * content. Two entries holding equal column names in different arrays are therefore unequal.
     * <p>
     * Nothing in production or test compares two entries. This is written out so that the comparison is a
     * decision on the page rather than a property of a declaration form.
     */
    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o instanceof SchemaCacheEntry other) {
            return columnNames == other.columnNames
                && columnTypes == other.columnTypes
                && columnNullabilities == other.columnNullabilities
                && Objects.equals(columnChildren, other.columnChildren)
                && Objects.equals(sourceType, other.sourceType)
                && Objects.equals(location, other.location)
                && Objects.equals(safeMetadata, other.safeMetadata)
                && Objects.equals(connectorConfig, other.connectorConfig)
                && Objects.equals(warnings, other.warnings)
                && Objects.equals(widenedColumns, other.widenedColumns);
        }
        return false;
    }

    @Override
    public int hashCode() {
        return Objects.hash(
            System.identityHashCode(columnNames),
            System.identityHashCode(columnTypes),
            System.identityHashCode(columnNullabilities),
            columnChildren,
            sourceType,
            location,
            safeMetadata,
            connectorConfig,
            warnings,
            widenedColumns
        );
    }

    /**
     * An identical entry whose {@code safeMetadata} is replaced with {@code metadata} — the schema-cache
     * enrichment helper: entries are immutable, so a stats commit copies the metadata, mutates the copy,
     * and swaps the whole entry.
     */
    public SchemaCacheEntry withSafeMetadata(Map<String, Object> metadata) {
        return new SchemaCacheEntry(this, metadata);
    }

    public static SchemaCacheEntry from(
        List<DatasetField> schema,
        String sourceType,
        String location,
        Map<String, Object> metadata,
        Map<String, Object> connectorConfig
    ) {
        return from(schema, sourceType, location, metadata, connectorConfig, List.of(), List.of());
    }

    /**
     * @param warnings see {@link SourceMetadata#warnings()}; cached so a warm resolve replays them like a cold one.
     * @param widenedColumns see {@link SourceMetadata#widenedColumns()}; cached for the same reason.
     */
    public static SchemaCacheEntry from(
        List<DatasetField> schema,
        String sourceType,
        String location,
        Map<String, Object> metadata,
        Map<String, Object> connectorConfig,
        List<String> warnings,
        List<WidenedColumn> widenedColumns
    ) {
        int size = schema.size();
        String[] names = new String[size];
        DataType[] types = new DataType[size];
        boolean[] nullabilities = new boolean[size];
        List<Map<String, DatasetField>> children = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            DatasetField attr = schema.get(i);
            names[i] = attr.name();
            types[i] = attr.dataType();
            nullabilities[i] = attr.nullable();
            children.add(attr.children());
        }
        return new SchemaCacheEntry(
            names,
            types,
            nullabilities,
            children,
            sourceType,
            location,
            metadata,
            connectorConfig,
            warnings,
            widenedColumns
        );
    }

    /** The cached columns, in order. */
    public List<DatasetField> toAttributes() {
        List<DatasetField> result = new ArrayList<>(columnNames.length);
        for (int i = 0; i < columnNames.length; i++) {
            Map<String, DatasetField> children = columnChildren.isEmpty() ? Map.of() : columnChildren.get(i);
            result.add(new DatasetField(columnNames[i], columnTypes[i], columnNullabilities[i], children));
        }
        return result;
    }

    /**
     * An immutable copy of each column's children, or the shared empty list when no column has any, so an entry
     * without children holds nothing for them.
     */
    private static List<Map<String, DatasetField>> copyChildren(List<Map<String, DatasetField>> columnChildren) {
        boolean any = false;
        for (Map<String, DatasetField> children : columnChildren) {
            if (children.isEmpty() == false) {
                any = true;
                break;
            }
        }
        if (any == false) {
            return List.of();
        }
        List<Map<String, DatasetField>> copy = new ArrayList<>(columnChildren.size());
        for (Map<String, DatasetField> children : columnChildren) {
            copy.add(Map.copyOf(children));
        }
        return List.copyOf(copy);
    }

    /** Flattens a {@link SourceMetadata}'s stats into its metadata map. Replaces the
     *  inlined flatten-and-build at the cache-loader call sites. */
    public static SchemaCacheEntry from(SourceMetadata meta) {
        Map<String, Object> enrichedMeta = meta.statistics()
            .map(stats -> SourceStatisticsSerializer.embedStatistics(meta.sourceMetadata(), stats))
            .orElse(meta.sourceMetadata());
        return from(meta.schema(), meta.sourceType(), meta.location(), enrichedMeta, meta.config(), meta.warnings(), meta.widenedColumns());
    }

    /** The weight computed once at construction; see the class javadoc for why this is not computed per call. */
    public long estimatedBytes() {
        return estimatedBytes;
    }

    private long computeEstimatedBytes() {
        // object header + reference fields
        long bytes = 64;
        for (String name : columnNames) {
            bytes += estimatedStringBytes(name);
        }
        // enum references stored as pointers
        bytes += columnTypes.length * (long) Long.BYTES;
        // one byte per boolean
        bytes += columnNullabilities.length;
        // a reference slot per column for the children, only when some column has any
        bytes += columnChildren.size() * (long) Long.BYTES;
        for (Map<String, DatasetField> children : columnChildren) {
            for (DatasetField child : children.values()) {
                bytes += HeapEstimates.fieldBytes(child);
            }
        }
        bytes += estimatedStringBytes(sourceType);
        bytes += estimatedStringBytes(location);
        for (String warning : warnings) {
            bytes += estimatedStringBytes(warning);
        }
        for (WidenedColumn widened : widenedColumns) {
            bytes += estimatedStringBytes(widened.columnName()) + estimatedStringBytes(widened.value()) + 48;
        }
        // ~100B per map entry (key String + value Object) plus the payload of variable-width values
        // (keyword/text extrema as String or BytesRef). Nested maps (per-stripe stats under
        // _stats.stripe.<k>) weigh their inner entries the same way so a many-striped file doesn't
        // under-count against the cache budget.
        bytes += HeapEstimates.mapBytes(safeMetadata);
        bytes += HeapEstimates.mapBytes(connectorConfig);
        return bytes;
    }

    static long estimatedStringBytes(@Nullable String s) {
        return HeapEstimates.stringBytes(s);
    }

}
