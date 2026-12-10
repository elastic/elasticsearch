/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Represents a byte range within a file for a file-based external source.
 * A single file may map to one or more splits. Carries Hive partition
 * key-value pairs extracted from the file path for partition pruning.
 */
public class FileSplit implements ExternalSplit {

    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        ExternalSplit.class,
        "FileSplit",
        FileSplit::new
    );

    static final TransportVersion ESQL_SPLIT_STATS_COMPACT = TransportVersion.fromName("esql_split_stats_compact");
    private static final TransportVersion ESQL_EXTERNAL_SOURCE_READ_SCHEMA = TransportVersion.fromName("esql_external_source_read_schema");
    /**
     * Survivor maps no longer store {@code _file.path}, {@code _file.name}, or {@code _file.directory}.
     * Readers at this version derive them from {@link #path}. Older nodes still read those keys from the map.
     */
    static final TransportVersion ESQL_DERIVE_FILE_LOCATION = TransportVersion.fromName("esql_derive_file_location");

    /**
     * {@link Collections#unmodifiableMap} wrapper class. Discovery freezes each survivor's partition
     * map once; the constructor keeps that instance. {@code Map.copyOf} is not used: {@code _file.directory}
     * and {@code _file.modified} are null for some files.
     */
    private static final Class<?> UNMODIFIABLE_MAP_CLASS = Collections.unmodifiableMap(new LinkedHashMap<String, Object>()).getClass();

    /** LinkedHashMap copies made for a caller that did not pass an already-frozen partition map. */
    private static final AtomicLong DEFENSIVE_PARTITION_MAP_COPIES = new AtomicLong();

    /** Test hook: how many defensive partition-map copies the constructor has made. */
    static long defensivePartitionMapCopies() {
        return DEFENSIVE_PARTITION_MAP_COPIES.get();
    }

    private final String sourceType;
    private final StoragePath path;
    private final long offset;
    private final long length;
    private final String format;
    private final Map<String, Object> config;
    private final Map<String, Object> partitionValues;
    @Nullable
    private final ColumnMapping columnMapping;
    @Nullable
    private final Map<String, Object> statistics;
    @Nullable
    private final SplitStats splitStats;
    /**
     * The schema the reader should use to interpret this file. Per-file, by nature — readers are per-file
     * entities. In FFW and STRICT, every split's {@code readSchema} carries the same value (the
     * anchor / validated common schema). In UBN, each split carries that file's coordinator-inferred
     * physical schema, which differs across files when files differ. {@code null} means "no pin — reader
     * may self-infer," preserving pre-PR behavior for older nodes or sources that don't compute one.
     */
    @Nullable
    private final List<Attribute> readSchema;

    public FileSplit(
        String sourceType,
        StoragePath path,
        long offset,
        long length,
        String format,
        Map<String, Object> config,
        Map<String, Object> partitionValues
    ) {
        this(sourceType, path, offset, length, format, config, partitionValues, null, null, null, null);
    }

    public FileSplit(
        String sourceType,
        StoragePath path,
        long offset,
        long length,
        String format,
        Map<String, Object> config,
        Map<String, Object> partitionValues,
        @Nullable ColumnMapping columnMapping
    ) {
        this(sourceType, path, offset, length, format, config, partitionValues, columnMapping, null, null, null);
    }

    public FileSplit(
        String sourceType,
        StoragePath path,
        long offset,
        long length,
        String format,
        Map<String, Object> config,
        Map<String, Object> partitionValues,
        @Nullable ColumnMapping columnMapping,
        @Nullable Map<String, Object> statistics
    ) {
        this(sourceType, path, offset, length, format, config, partitionValues, columnMapping, statistics, null, null);
    }

    /**
     * Static factory that includes the per-file {@code readSchema} alongside the {@link ColumnMapping}.
     * Use this when building splits with the planner-resolved per-file schema so the reader can be pinned to the
     * coordinator's inference instead of self-inferring at runtime.
     * <p>Provided as a static factory (instead of a constructor overload) to avoid ambiguity with the
     * existing {@code (columnMapping, statistics)} constructor when callers pass {@code null}.
     */
    public static FileSplit withReadSchema(
        String sourceType,
        StoragePath path,
        long offset,
        long length,
        String format,
        Map<String, Object> config,
        Map<String, Object> partitionValues,
        @Nullable ColumnMapping columnMapping,
        @Nullable List<Attribute> readSchema
    ) {
        return new FileSplit(sourceType, path, offset, length, format, config, partitionValues, columnMapping, null, null, readSchema);
    }

    /**
     * Static factory that includes statistics (raw map) and the per-file {@code readSchema}.
     */
    public static FileSplit withStatisticsAndReadSchema(
        String sourceType,
        StoragePath path,
        long offset,
        long length,
        String format,
        Map<String, Object> config,
        Map<String, Object> partitionValues,
        @Nullable ColumnMapping columnMapping,
        @Nullable Map<String, Object> statistics,
        @Nullable List<Attribute> readSchema
    ) {
        return new FileSplit(
            sourceType,
            path,
            offset,
            length,
            format,
            config,
            partitionValues,
            columnMapping,
            statistics,
            null,
            readSchema
        );
    }

    /**
     * Creates a FileSplit with compact {@link SplitStats} instead of a raw statistics map.
     */
    public static FileSplit withSplitStats(
        String sourceType,
        StoragePath path,
        long offset,
        long length,
        String format,
        Map<String, Object> config,
        Map<String, Object> partitionValues,
        @Nullable ColumnMapping columnMapping,
        @Nullable SplitStats splitStats
    ) {
        return new FileSplit(sourceType, path, offset, length, format, config, partitionValues, columnMapping, null, splitStats, null);
    }

    /**
     * Creates a FileSplit with compact {@link SplitStats} and a per-file {@code readSchema}.
     */
    public static FileSplit withSplitStats(
        String sourceType,
        StoragePath path,
        long offset,
        long length,
        String format,
        Map<String, Object> config,
        Map<String, Object> partitionValues,
        @Nullable ColumnMapping columnMapping,
        @Nullable SplitStats splitStats,
        @Nullable List<Attribute> readSchema
    ) {
        return new FileSplit(
            sourceType,
            path,
            offset,
            length,
            format,
            config,
            partitionValues,
            columnMapping,
            null,
            splitStats,
            readSchema
        );
    }

    private FileSplit(
        String sourceType,
        StoragePath path,
        long offset,
        long length,
        String format,
        Map<String, Object> config,
        Map<String, Object> partitionValues,
        @Nullable ColumnMapping columnMapping,
        @Nullable Map<String, Object> statistics,
        @Nullable SplitStats splitStats,
        @Nullable List<Attribute> readSchema
    ) {
        if (sourceType == null) {
            throw new IllegalArgumentException("sourceType cannot be null");
        }
        if (path == null) {
            throw new IllegalArgumentException("path cannot be null");
        }
        if (statistics != null && splitStats != null) {
            throw new IllegalArgumentException("cannot set both statistics map and SplitStats");
        }
        this.sourceType = sourceType;
        this.path = path;
        this.offset = offset;
        this.length = length;
        this.format = format;
        this.config = config != null ? Map.copyOf(config) : Map.of();
        this.partitionValues = freezePartitionValues(partitionValues);
        this.columnMapping = columnMapping;
        // Empty list and null mean the same thing at this layer: "no schema pin." Collapse so the reader
        // does exactly one null-check downstream (mirrors FormatReadContext.readSchema's compact ctor).
        this.readSchema = (readSchema == null || readSchema.isEmpty()) ? null : List.copyOf(readSchema);
        // Normalize: eagerly convert legacy map to SplitStats when possible so that
        // equals/hashCode and serialization round-trips are stable.
        if (splitStats != null) {
            this.splitStats = splitStats;
            this.statistics = null;
        } else if (statistics != null) {
            SplitStats converted = SplitStats.of(statistics);
            if (converted != null) {
                this.splitStats = converted;
                this.statistics = null;
            } else {
                this.splitStats = null;
                this.statistics = Map.copyOf(statistics);
            }
        } else {
            this.splitStats = null;
            this.statistics = null;
        }
    }

    /**
     * Reuses a map already wrapped by {@link Collections#unmodifiableMap}, and a {@link LayeredPartitionMap}
     * whose directory tuple is shared across files. Copying either would drop that sharing. Any other map is
     * copied so a caller cannot mutate the split after construction. Empty stays {@link Map#of()}.
     */
    private static Map<String, Object> freezePartitionValues(@Nullable Map<String, Object> partitionValues) {
        if (partitionValues == null || partitionValues.isEmpty()) {
            return Map.of();
        }
        if (partitionValues.getClass() == UNMODIFIABLE_MAP_CLASS || partitionValues instanceof LayeredPartitionMap) {
            return partitionValues;
        }
        DEFENSIVE_PARTITION_MAP_COPIES.incrementAndGet();
        return Collections.unmodifiableMap(new LinkedHashMap<>(partitionValues));
    }

    public FileSplit(StreamInput in) throws IOException {
        this.sourceType = in.readString();
        this.path = StoragePath.of(in.readString());
        this.offset = in.readVLong();
        this.length = in.readVLong();
        this.format = in.readOptionalString();
        this.config = in.readGenericMap();
        this.partitionValues = in.readGenericMap();
        if (in.readBoolean()) {
            this.columnMapping = new ColumnMapping(in);
        } else {
            this.columnMapping = null;
        }
        if (in.getTransportVersion().supports(ESQL_SPLIT_STATS_COMPACT)) {
            if (in.readBoolean()) {
                this.splitStats = new SplitStats(in);
                this.statistics = null;
            } else {
                this.splitStats = null;
                this.statistics = null;
            }
        } else {
            if (in.readBoolean()) {
                this.statistics = Map.copyOf(in.readGenericMap());
            } else {
                this.statistics = null;
            }
            this.splitStats = null;
        }
        if (in.getTransportVersion().supports(ESQL_EXTERNAL_SOURCE_READ_SCHEMA)) {
            if (in.readBoolean()) {
                int count = in.readVInt();
                List<Attribute> attrs = new ArrayList<>(count);
                for (int i = 0; i < count; i++) {
                    String name = in.readString();
                    // DataType.readFrom throws IOException on unknown; DataType.fromTypeName returns null.
                    DataType type = DataType.readFrom(in.readString());
                    Nullability nullability = in.readBoolean() ? Nullability.TRUE : Nullability.FALSE;
                    attrs.add(new ReferenceAttribute(Source.EMPTY, null, name, type, nullability, null, false));
                }
                // Local list never escapes; wrap rather than copy.
                this.readSchema = Collections.unmodifiableList(attrs);
            } else {
                this.readSchema = null;
            }
        } else {
            this.readSchema = null;
        }
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeString(sourceType);
        out.writeString(path.toString());
        out.writeVLong(offset);
        out.writeVLong(length);
        out.writeOptionalString(format);
        out.writeGenericMap(config);
        out.writeGenericMap(partitionValuesToWrite(out.getTransportVersion()));
        if (columnMapping != null) {
            out.writeBoolean(true);
            columnMapping.writeTo(out);
        } else {
            out.writeBoolean(false);
        }
        if (out.getTransportVersion().supports(ESQL_SPLIT_STATS_COMPACT)) {
            if (splitStats != null) {
                out.writeBoolean(true);
                splitStats.writeTo(out);
            } else if (statistics != null) {
                // Legacy statistics map present but no SplitStats: convert on the fly
                SplitStats converted = SplitStats.of(statistics);
                if (converted != null) {
                    out.writeBoolean(true);
                    converted.writeTo(out);
                } else {
                    out.writeBoolean(false);
                }
            } else {
                out.writeBoolean(false);
            }
        } else {
            // Old format: write as map
            Map<String, Object> statsMap = splitStats != null ? splitStats.toMap() : statistics;
            if (statsMap != null) {
                out.writeBoolean(true);
                out.writeGenericMap(statsMap);
            } else {
                out.writeBoolean(false);
            }
        }
        if (out.getTransportVersion().supports(ESQL_EXTERNAL_SOURCE_READ_SCHEMA)) {
            if (readSchema != null) {
                out.writeBoolean(true);
                // Primitive (name, typeName, nullable). writeNamedWriteableCollection(Attribute) can't
                // be used: FileSplit travels on RecyclerBytesStreamOutput, not PlanStreamOutput.
                // Anything not provably non-null is written as nullable: UNKNOWN (planner-internal) maps to TRUE
                // on the wire so it can't be reconstituted as a stronger non-null guarantee than the source carried.
                out.writeVInt(readSchema.size());
                for (Attribute attr : readSchema) {
                    out.writeString(attr.name());
                    out.writeString(attr.dataType().typeName());
                    out.writeBoolean(attr.nullable() != Nullability.FALSE);
                }
            } else {
                out.writeBoolean(false);
            }
        }
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    @Override
    public String sourceType() {
        return sourceType;
    }

    public StoragePath path() {
        return path;
    }

    public long offset() {
        return offset;
    }

    public long length() {
        return length;
    }

    public String format() {
        return format;
    }

    public Map<String, Object> config() {
        return config;
    }

    /**
     * Typed constants this file's folders (and {@code _file.*} listing keys) bind. Hive and
     * template values are parsed under the resolver schema, not re-detected per page. They are
     * skip bounds only when the sort key is a partition column or a declared transform of one;
     * otherwise they affect dispatch order only. Claim-time TopN skip itself is a later change.
     */
    public Map<String, Object> partitionValues() {
        return partitionValues;
    }

    /**
     * Interned directory-constant keys, or {@link #partitionValues()} when per-file keys are not layered over a
     * shared tuple. Siblings in one directory return the same instance.
     */
    public Map<String, Object> directoryTuple() {
        if (partitionValues instanceof LayeredPartitionMap layered) {
            return layered.sharedTuple();
        }
        return partitionValues;
    }

    /**
     * Current versions write the stored map unchanged. An older node still fills location columns from
     * the map, so the outbound copy includes {@code _file.path}, {@code _file.name}, and
     * {@code _file.directory} derived from {@link #path} when they are absent. Keys already present,
     * including an explicit null, are left as stored.
     */
    private Map<String, Object> partitionValuesToWrite(TransportVersion version) {
        if (version.supports(ESQL_DERIVE_FILE_LOCATION)) {
            return partitionValues;
        }
        return FileMetadataColumns.overlayLocation(partitionValues, path, FileMetadataColumns.LOCATION_NAMES);
    }

    @Nullable
    public ColumnMapping columnMapping() {
        return columnMapping;
    }

    /**
     * Returns the per-file schema the reader should be pinned to, or {@code null} if no pin —
     * the reader is then free to self-infer (pre-PR behavior, preserved for older nodes and
     * sources that don't compute a per-file schema).
     */
    @Nullable
    public List<Attribute> readSchema() {
        return readSchema;
    }

    /**
     * Returns per-split statistics as a flat map using {@code _stats.*} keys. Delegates to
     * {@link SplitStats#toMap()} when compact stats are present; falls back to the legacy map.
     */
    @Nullable
    public Map<String, Object> statistics() {
        if (splitStats != null) {
            return splitStats.toMap();
        }
        return statistics;
    }

    /**
     * Returns the compact split stats, or {@code null} if only legacy map stats are available.
     * Overrides {@link ExternalSplit#splitStats()} with a covariant return type.
     */
    @Override
    @Nullable
    public SplitStats splitStats() {
        return splitStats;
    }

    @Override
    public long estimatedSizeInBytes() {
        long slice = configLong(ParquetRowWindows.SLICE_BYTES);
        return slice > 0 ? slice : length;
    }

    /** Inclusive in-group row index of a Parquet window, or {@code -1} when this split is the whole group. */
    long parquetRowWindowStart() {
        return configLong(ParquetRowWindows.ROW_START);
    }

    /** Exclusive in-group row index of a Parquet window, or {@code -1} when this split is the whole group. */
    long parquetRowWindowEnd() {
        return configLong(ParquetRowWindows.ROW_END);
    }

    private long configLong(String key) {
        Object value = config.get(key);
        if (value instanceof Number number) {
            return number.longValue();
        }
        if (value instanceof String s) {
            try {
                return Long.parseLong(s);
            } catch (NumberFormatException e) {
                return -1;
            }
        }
        return -1;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        FileSplit that = (FileSplit) o;
        return offset == that.offset
            && length == that.length
            && Objects.equals(sourceType, that.sourceType)
            && Objects.equals(path, that.path)
            && Objects.equals(format, that.format)
            && Objects.equals(config, that.config)
            && Objects.equals(partitionValues, that.partitionValues)
            && Objects.equals(columnMapping, that.columnMapping)
            && Objects.equals(statistics, that.statistics)
            && Objects.equals(splitStats, that.splitStats)
            && Objects.equals(readSchema, that.readSchema);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
            sourceType,
            path,
            offset,
            length,
            format,
            config,
            partitionValues,
            columnMapping,
            statistics,
            splitStats,
            readSchema
        );
    }

    @Override
    public String toString() {
        return "FileSplit[" + path + ", offset=" + offset + ", length=" + length + ", partitions=" + partitionValues + "]";
    }
}
