/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.cache;

import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.datasources.SourceStatisticsSerializer;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.HeapEstimates;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.WidenedColumn;

import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Cache entry for schema inference results: the schema as the {@link DatasetField}s the source described, children
 * included, together with what the resolve reported alongside it.
 * <p>
 * A class rather than a record so that {@link #estimatedBytes()} can be computed once. The shared
 * {@code Cache} runs its weigher TWICE on every hit that is not already at the LRU head:
 * {@code Cache.promote} sends an existing entry through {@code relinkAtHead}, whose {@code unlink}
 * subtracts {@code weigher.applyAsLong} from the running weight and whose {@code linkAtHead} adds it
 * back. The weight here is not a constant - it walks every field, every warning, and both
 * metadata maps including the nested per-stripe maps - so recomputing it was the dominant cost of a warm
 * schema hit. The entry is immutable, so one computation in the constructor is exact; the enrichment
 * helper {@link #withSafeMetadata} builds a new entry and recomputes there.
 */
public final class SchemaCacheEntry {

    /** Object header and reference fields of the entry; the same figure the entry has always charged. */
    static final long FIXED_BYTES = 64L;
    /** The schema list's reference to one field. */
    static final long SLOT_BYTES = RamUsageEstimator.NUM_BYTES_OBJECT_REF;

    private final List<DatasetField> schema;
    private final String sourceType;
    private final String location;
    private final Map<String, Object> safeMetadata;
    private final Map<String, Object> connectorConfig;
    private final List<String> warnings;
    private final List<WidenedColumn> widenedColumns;
    private final long estimatedBytes;

    /**
     * @param warnings see {@link SourceMetadata#warnings()}; cached so a warm resolve replays them like a cold one.
     * @param widenedColumns see {@link SourceMetadata#widenedColumns()}; cached for the same reason.
     */
    public SchemaCacheEntry(
        List<DatasetField> schema,
        String sourceType,
        String location,
        Map<String, Object> safeMetadata,
        Map<String, Object> connectorConfig,
        List<String> warnings,
        List<WidenedColumn> widenedColumns
    ) {
        this.schema = List.copyOf(schema);
        this.sourceType = sourceType;
        this.location = location;
        this.safeMetadata = safeMetadata != null ? Map.copyOf(safeMetadata) : Map.of();
        this.connectorConfig = connectorConfig != null ? Map.copyOf(connectorConfig) : Map.of();
        this.warnings = warnings != null ? List.copyOf(warnings) : List.of();
        this.widenedColumns = widenedColumns != null ? List.copyOf(widenedColumns) : List.of();
        this.estimatedBytes = computeEstimatedBytes();
    }

    /** {@code source} with {@code safeMetadata} replaced; its other components are reused as they are, copied when it was built. */
    private SchemaCacheEntry(SchemaCacheEntry source, Map<String, Object> safeMetadata) {
        this.schema = source.schema;
        this.sourceType = source.sourceType;
        this.location = source.location;
        this.safeMetadata = safeMetadata != null ? Map.copyOf(safeMetadata) : Map.of();
        this.connectorConfig = source.connectorConfig;
        this.warnings = source.warnings;
        this.widenedColumns = source.widenedColumns;
        this.estimatedBytes = computeEstimatedBytes();
    }

    /** The cached columns, in order; the entry's own immutable list. */
    public List<DatasetField> schema() {
        return schema;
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

    /** Component-wise and by content, the fields included: two entries holding equal fields in different lists are equal. */
    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o instanceof SchemaCacheEntry other) {
            return schema.equals(other.schema)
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
        return Objects.hash(schema, sourceType, location, safeMetadata, connectorConfig, warnings, widenedColumns);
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
        return new SchemaCacheEntry(schema, sourceType, location, metadata, connectorConfig, List.of(), List.of());
    }

    /** Flattens a {@link SourceMetadata}'s stats into its metadata map. Replaces the
     *  inlined flatten-and-build at the cache-loader call sites. */
    public static SchemaCacheEntry from(SourceMetadata meta) {
        Map<String, Object> enrichedMeta = meta.statistics()
            .map(stats -> SourceStatisticsSerializer.embedStatistics(meta.sourceMetadata(), stats))
            .orElse(meta.sourceMetadata());
        return new SchemaCacheEntry(
            meta.schema(),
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
        long bytes = FIXED_BYTES;
        for (DatasetField field : schema) {
            bytes += SLOT_BYTES + HeapEstimates.fieldBytes(field);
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
