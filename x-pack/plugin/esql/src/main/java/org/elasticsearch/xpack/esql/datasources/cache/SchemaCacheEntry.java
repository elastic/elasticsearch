/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.cache;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.datasources.DatasetAttributes;
import org.elasticsearch.xpack.esql.datasources.SourceStatisticsSerializer;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.HeapEstimates;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.WidenedColumn;

import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Cache entry for schema inference results. Stores the source's columns as {@link DatasetField}s rather than
 * attributes, so no NameId is shared across queries: each call to {@link #toAttributes()} mints fresh attributes.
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

    /**
     * The bytes one column's {@link DatasetField} takes beyond its name: the record (header, five references and a
     * boolean, aligned) and its slot in the list.
     */
    private static final long FIELD_BYTES = 48;

    private final List<DatasetField> columns;
    private final String sourceType;
    private final String location;
    private final Map<String, Object> safeMetadata;
    private final Map<String, Object> connectorConfig;
    private final List<String> warnings;
    private final List<WidenedColumn> widenedColumns;
    private final long estimatedBytes;

    public SchemaCacheEntry(
        List<DatasetField> columns,
        String sourceType,
        String location,
        Map<String, Object> safeMetadata,
        Map<String, Object> connectorConfig,
        List<String> warnings,
        List<WidenedColumn> widenedColumns
    ) {
        this.columns = List.copyOf(columns);
        this.sourceType = sourceType;
        this.location = location;
        this.safeMetadata = safeMetadata != null ? Map.copyOf(safeMetadata) : Map.of();
        this.connectorConfig = connectorConfig != null ? Map.copyOf(connectorConfig) : Map.of();
        this.warnings = warnings != null ? List.copyOf(warnings) : List.of();
        this.widenedColumns = widenedColumns != null ? List.copyOf(widenedColumns) : List.of();
        this.estimatedBytes = computeEstimatedBytes();
    }

    /** The source's columns, in the source's order. */
    public List<DatasetField> columns() {
        return columns;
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
     * Component-wise, except that the column list is compared by reference and not by content: two entries are
     * equal on their columns only when they hold the same list instance.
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
            return columns == other.columns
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
            System.identityHashCode(columns),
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
        return new SchemaCacheEntry(columns, sourceType, location, metadata, connectorConfig, warnings, widenedColumns);
    }

    public static SchemaCacheEntry from(
        List<DatasetField> columns,
        String sourceType,
        String location,
        Map<String, Object> metadata,
        Map<String, Object> connectorConfig
    ) {
        return from(columns, sourceType, location, metadata, connectorConfig, List.of(), List.of());
    }

    /**
     * @param warnings see {@link SourceMetadata#warnings()}; cached so a warm resolve replays them like a cold one.
     * @param widenedColumns see {@link SourceMetadata#widenedColumns()}; cached for the same reason.
     */
    public static SchemaCacheEntry from(
        List<DatasetField> columns,
        String sourceType,
        String location,
        Map<String, Object> metadata,
        Map<String, Object> connectorConfig,
        List<String> warnings,
        List<WidenedColumn> widenedColumns
    ) {
        return new SchemaCacheEntry(columns, sourceType, location, metadata, connectorConfig, warnings, widenedColumns);
    }

    /** Mints fresh attributes with fresh NameIds -- safe for concurrent queries */
    public List<Attribute> toAttributes() {
        return DatasetAttributes.mint(columns);
    }

    /** Flattens a {@link SourceMetadata}'s stats into its metadata map. Replaces the
     *  inlined flatten-and-build at the cache-loader call sites. */
    public static SchemaCacheEntry from(SourceMetadata meta) {
        Map<String, Object> enrichedMeta = meta.statistics()
            .map(stats -> SourceStatisticsSerializer.embedStatistics(meta.sourceMetadata(), stats))
            .orElse(meta.sourceMetadata());
        return from(
            meta.columns(),
            meta.sourceType(),
            meta.location(),
            enrichedMeta,
            meta.config(),
            meta.warnings(),
            meta.widenedColumns()
        );
    }

    /** The weight computed once at construction; see the class javadoc for why this is not computed per call. */
    public long estimatedBytes() {
        return estimatedBytes;
    }

    private long computeEstimatedBytes() {
        // object header + reference fields
        long bytes = 64;
        for (DatasetField column : columns) {
            bytes += fieldBytes(column);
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

    private static long fieldBytes(DatasetField field) {
        long bytes = FIELD_BYTES + estimatedStringBytes(field.name());
        if (field.children().isEmpty() == false) {
            bytes += HeapEstimates.mapShapeBytes(field.children());
            for (DatasetField child : field.children().values()) {
                bytes += fieldBytes(child);
            }
        }
        return bytes;
    }

    static long estimatedStringBytes(@Nullable String s) {
        return HeapEstimates.stringBytes(s);
    }

}
