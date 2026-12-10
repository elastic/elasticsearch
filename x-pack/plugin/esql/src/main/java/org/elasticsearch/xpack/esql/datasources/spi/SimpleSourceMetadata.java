/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.datasources.SchemaAttributeBridge;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Simple immutable implementation of SourceMetadata.
 * Suitable for use by FormatReader implementations and as a base for
 * table-based sources that need to pass through opaque metadata.
 */
public final class SimpleSourceMetadata implements SourceMetadata {

    private final List<Attribute> schema;
    /**
     * {@link #schema} as fields, built on the first {@link #columns()} call and kept: the analyzer and the resolver read
     * one source's columns several times, while a per-file description that nobody asks for its columns holds none.
     * Racy but safe: the list is immutable, so a thread that builds its own copy sees the same columns.
     */
    private List<DatasetField> columns;
    private final String sourceType;
    private final String location;
    private final SourceStatistics statistics;
    private final List<String> partitionColumns;
    private final Map<String, Object> sourceMetadata;
    private final Map<String, Object> config;
    /**
     * See {@link SourceMetadata#warnings()}. Not part of equals/hashCode: two metadata that differ only in their
     * warnings describe the same source; the warnings only say how the description was obtained.
     */
    private final List<String> warnings;
    /** See {@link SourceMetadata#widenedColumns()}. Not part of equals/hashCode, for the same reason as {@link #warnings}. */
    private final List<WidenedColumn> widenedColumns;

    /**
     * Creates a SimpleSourceMetadata with required fields only.
     */
    public SimpleSourceMetadata(List<Attribute> schema, String sourceType, String location) {
        this(schema, sourceType, location, null, null, null, null);
    }

    /**
     * Creates a SimpleSourceMetadata with statistics and partition columns.
     */
    public SimpleSourceMetadata(
        List<Attribute> schema,
        String sourceType,
        String location,
        SourceStatistics statistics,
        List<String> partitionColumns
    ) {
        this(schema, sourceType, location, statistics, partitionColumns, null, null);
    }

    /**
     * Creates a SimpleSourceMetadata with all fields including opaque metadata and config.
     */
    public SimpleSourceMetadata(
        List<Attribute> schema,
        String sourceType,
        String location,
        SourceStatistics statistics,
        List<String> partitionColumns,
        Map<String, Object> sourceMetadata,
        Map<String, Object> config
    ) {
        this(schema, sourceType, location, statistics, partitionColumns, sourceMetadata, config, List.of(), List.of());
    }

    private SimpleSourceMetadata(
        List<Attribute> schema,
        String sourceType,
        String location,
        SourceStatistics statistics,
        List<String> partitionColumns,
        Map<String, Object> sourceMetadata,
        Map<String, Object> config,
        List<String> warnings,
        List<WidenedColumn> widenedColumns
    ) {
        if (schema == null) {
            throw new IllegalArgumentException("schema must not be null");
        }
        if (sourceType == null) {
            throw new IllegalArgumentException("sourceType must not be null");
        }
        if (location == null) {
            throw new IllegalArgumentException("location must not be null");
        }
        this.schema = schema;
        this.sourceType = sourceType;
        this.location = location;
        this.statistics = statistics;
        this.partitionColumns = partitionColumns;
        this.sourceMetadata = sourceMetadata != null ? Map.copyOf(sourceMetadata) : Map.of();
        this.config = config != null ? Map.copyOf(config) : Map.of();
        this.warnings = warnings != null ? List.copyOf(warnings) : List.of();
        this.widenedColumns = widenedColumns != null ? List.copyOf(widenedColumns) : List.of();
    }

    /** A copy of this metadata carrying {@code warnings}; see {@link SourceMetadata#warnings()}. */
    public SimpleSourceMetadata withWarnings(List<String> warnings) {
        return new SimpleSourceMetadata(
            schema,
            sourceType,
            location,
            statistics,
            partitionColumns,
            sourceMetadata,
            config,
            warnings,
            widenedColumns
        );
    }

    /** A copy of this metadata carrying {@code widenedColumns}; see {@link SourceMetadata#widenedColumns()}. */
    public SimpleSourceMetadata withWidenedColumns(List<WidenedColumn> widenedColumns) {
        return new SimpleSourceMetadata(
            schema,
            sourceType,
            location,
            statistics,
            partitionColumns,
            sourceMetadata,
            config,
            warnings,
            widenedColumns
        );
    }

    @Override
    public List<Attribute> schema() {
        return schema;
    }

    @Override
    public List<DatasetField> columns() {
        List<DatasetField> built = columns;
        if (built == null) {
            built = List.copyOf(SchemaAttributeBridge.fields(schema));
            columns = built;
        }
        return built;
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
    public Optional<SourceStatistics> statistics() {
        return Optional.ofNullable(statistics);
    }

    @Override
    public Optional<List<String>> partitionColumns() {
        return Optional.ofNullable(partitionColumns);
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
    public List<String> warnings() {
        return warnings;
    }

    @Override
    public List<WidenedColumn> widenedColumns() {
        return widenedColumns;
    }

    /**
     * By each column's name, type and nullability, not by attribute id, so two descriptions of one source are equal
     * whatever their attribute ids.
     */
    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        SimpleSourceMetadata that = (SimpleSourceMetadata) o;
        return SchemaAttributeBridge.sameColumns(schema, that.schema)
            && sourceType.equals(that.sourceType)
            && location.equals(that.location);
    }

    @Override
    public int hashCode() {
        return Objects.hash(SchemaAttributeBridge.columnsHashCode(schema), sourceType, location);
    }

    @Override
    public String toString() {
        return "SimpleSourceMetadata{sourceType='" + sourceType + "', location='" + location + "', fields=" + schema.size() + "}";
    }

    /**
     * Creates a builder for constructing SimpleSourceMetadata instances.
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Builder for SimpleSourceMetadata.
     */
    public static class Builder {
        private List<Attribute> schema;
        private String sourceType;
        private String location;
        private SourceStatistics statistics;
        private List<String> partitionColumns;
        private Map<String, Object> sourceMetadata;
        private Map<String, Object> config;

        public Builder schema(List<Attribute> schema) {
            this.schema = schema;
            return this;
        }

        public Builder sourceType(String sourceType) {
            this.sourceType = sourceType;
            return this;
        }

        public Builder location(String location) {
            this.location = location;
            return this;
        }

        public Builder statistics(SourceStatistics statistics) {
            this.statistics = statistics;
            return this;
        }

        public Builder partitionColumns(List<String> partitionColumns) {
            this.partitionColumns = partitionColumns;
            return this;
        }

        public Builder sourceMetadata(Map<String, Object> sourceMetadata) {
            this.sourceMetadata = sourceMetadata;
            return this;
        }

        public Builder config(Map<String, Object> config) {
            this.config = config;
            return this;
        }

        public SimpleSourceMetadata build() {
            return new SimpleSourceMetadata(schema, sourceType, location, statistics, partitionColumns, sourceMetadata, config);
        }
    }
}
