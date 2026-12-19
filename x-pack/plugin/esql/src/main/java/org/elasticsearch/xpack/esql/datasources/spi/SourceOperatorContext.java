/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.util.Check;
import org.elasticsearch.xpack.esql.datasources.DeclaredReadSpec;
import org.elasticsearch.xpack.esql.datasources.ExpandedColumns;
import org.elasticsearch.xpack.esql.datasources.ExternalLimitSplits;
import org.elasticsearch.xpack.esql.datasources.ExternalSchema;
import org.elasticsearch.xpack.esql.datasources.ExternalSliceQueue;
import org.elasticsearch.xpack.esql.datasources.SchemaReconciliation;

import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executor;

/**
 * Context for creating source operator factories.
 * Uses Java record for immutability and automatic equals/hashCode/toString.
 *
 * <p>Note: Record accessors have no "get" prefix per project conventions.
 *
 * <p>This context is passed to {@link SourceOperatorFactoryProvider} implementations
 * to provide all necessary information for creating a source operator factory.
 *
 * <p>For table-based sources (Iceberg, Delta Lake), the {@link #sourceMetadata()} map
 * contains opaque source-specific data (like native schema) that the operator factory
 * needs but core doesn't interpret.
 *
 * <p>The {@link #pushedFilter()} contains an opaque filter object that was pushed down
 * during optimization. Since external sources execute on coordinator only, this filter
 * is never serialized - it's created during local physical optimization and consumed
 * immediately by the operator factory in the same JVM.
 *
 * <p>{@link #queryId()} is the coordinator task of the query, or {@code null} when the planner did not supply one.
 */
public record SourceOperatorContext(
    String sourceType,
    StoragePath path,
    List<String> projectedColumns,
    List<Attribute> attributes,
    int batchSize,
    int maxBufferSize,
    int rowLimit,
    Executor executor,
    @Nullable Executor fileReadExecutor,
    Map<String, Object> config,
    Map<String, Object> sourceMetadata,
    Object pushedFilter,
    List<Expression> pushedExpressions,
    FileList fileList,
    Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap,
    @Nullable ExternalSchema unifiedSchema,
    @Nullable ExternalSplit split,
    Set<String> partitionColumnNames,
    @Nullable ExternalSliceQueue sliceQueue,
    int parsingParallelism,
    int maxConcurrentOpenSegments,
    int maxRecordBytes,
    int parallelism,
    int filteredLimitRampStart,
    boolean deferredExtraction,
    DeclaredReadSpec declaredReadSpec,
    TransportVersion minTransportVersion,
    @Nullable TaskId queryId,
    List<Expression> pruningConditions,
    List<DatasetField> expandedColumns
) {
    /**
     * Datasources-side fallback for {@code external_max_concurrent_open_segments} when the planner did not
     * pass a pragma-resolved value. {@code QueryPragmas} holds the matching Setting default independently.
     */
    public static final int DEFAULT_MAX_CONCURRENT_OPEN_SEGMENTS = 4;

    public SourceOperatorContext {
        Check.notNull(path, "path cannot be null");
        Check.notNull(executor, "executor cannot be null");
        projectedColumns = projectedColumns != null ? List.copyOf(projectedColumns) : List.of();
        attributes = attributes != null ? List.copyOf(attributes) : List.of();
        config = config != null ? Map.copyOf(config) : Map.of();
        sourceMetadata = sourceMetadata != null ? Map.copyOf(sourceMetadata) : Map.of();
        pushedExpressions = pushedExpressions != null ? List.copyOf(pushedExpressions) : List.of();
        schemaMap = schemaMap != null ? schemaMap : Map.of();
        partitionColumnNames = partitionColumnNames != null && partitionColumnNames.isEmpty() == false
            ? Collections.unmodifiableSet(new LinkedHashSet<>(partitionColumnNames))
            : Set.of();
        declaredReadSpec = declaredReadSpec != null ? declaredReadSpec : DeclaredReadSpec.NONE;
        minTransportVersion = minTransportVersion != null ? minTransportVersion : TransportVersion.current();
        pruningConditions = pruningConditions != null ? List.copyOf(pruningConditions) : List.of();
        expandedColumns = expandedColumns != null ? List.copyOf(expandedColumns) : List.of();

        if (batchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be positive, got: " + batchSize);
        }
        if (maxBufferSize <= 0) {
            throw new IllegalArgumentException("maxBufferSize must be positive, got: " + maxBufferSize);
        }
        if (parsingParallelism < 1) {
            throw new IllegalArgumentException("parsingParallelism must be >= 1, got: " + parsingParallelism);
        }
        if (maxConcurrentOpenSegments < 1) {
            throw new IllegalArgumentException("maxConcurrentOpenSegments must be >= 1, got: " + maxConcurrentOpenSegments);
        }
        if (parallelism < 1) {
            throw new IllegalArgumentException("parallelism must be >= 1, got: " + parallelism);
        }
        if (filteredLimitRampStart < 1) {
            throw new IllegalArgumentException("filteredLimitRampStart must be >= 1, got: " + filteredLimitRampStart);
        }
    }

    public SourceOperatorContext(
        String sourceType,
        StoragePath path,
        List<String> projectedColumns,
        List<Attribute> attributes,
        int batchSize,
        int maxBufferSize,
        Executor executor,
        Map<String, Object> config,
        Map<String, Object> sourceMetadata,
        Object pushedFilter,
        FileList fileList,
        @Nullable ExternalSplit split
    ) {
        this(
            sourceType,
            path,
            projectedColumns,
            attributes,
            batchSize,
            maxBufferSize,
            FormatReader.NO_LIMIT,
            executor,
            null,
            config,
            sourceMetadata,
            pushedFilter,
            null,
            fileList,
            Map.of(),
            null,
            split,
            null,
            null,
            1,
            DEFAULT_MAX_CONCURRENT_OPEN_SEGMENTS,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            1,
            1,
            false,
            DeclaredReadSpec.NONE,
            TransportVersion.current(),
            null,
            List.of(),
            List.of()
        );
    }

    public SourceOperatorContext(
        String sourceType,
        StoragePath path,
        List<String> projectedColumns,
        List<Attribute> attributes,
        int batchSize,
        int maxBufferSize,
        Executor executor,
        Map<String, Object> config,
        Map<String, Object> sourceMetadata,
        Object pushedFilter,
        FileList fileList
    ) {
        this(
            sourceType,
            path,
            projectedColumns,
            attributes,
            batchSize,
            maxBufferSize,
            FormatReader.NO_LIMIT,
            executor,
            null,
            config,
            sourceMetadata,
            pushedFilter,
            null,
            fileList,
            Map.of(),
            null,
            null,
            null,
            null,
            1,
            DEFAULT_MAX_CONCURRENT_OPEN_SEGMENTS,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            1,
            1,
            false,
            DeclaredReadSpec.NONE,
            TransportVersion.current(),
            null,
            List.of(),
            List.of()
        );
    }

    public SourceOperatorContext(
        String sourceType,
        StoragePath path,
        List<String> projectedColumns,
        List<Attribute> attributes,
        int batchSize,
        int maxBufferSize,
        Executor executor,
        Map<String, Object> config,
        Map<String, Object> sourceMetadata,
        Object pushedFilter
    ) {
        this(
            sourceType,
            path,
            projectedColumns,
            attributes,
            batchSize,
            maxBufferSize,
            FormatReader.NO_LIMIT,
            executor,
            null,
            config,
            sourceMetadata,
            pushedFilter,
            null,
            null,
            Map.of(),
            null,
            null,
            null,
            null,
            1,
            DEFAULT_MAX_CONCURRENT_OPEN_SEGMENTS,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            1,
            1,
            false,
            DeclaredReadSpec.NONE,
            TransportVersion.current(),
            null,
            List.of(),
            List.of()
        );
    }

    public SourceOperatorContext(
        String sourceType,
        StoragePath path,
        List<String> projectedColumns,
        List<Attribute> attributes,
        int batchSize,
        int maxBufferSize,
        Executor executor,
        Map<String, Object> config
    ) {
        this(
            sourceType,
            path,
            projectedColumns,
            attributes,
            batchSize,
            maxBufferSize,
            FormatReader.NO_LIMIT,
            executor,
            null,
            config,
            Map.of(),
            null,
            null,
            null,
            Map.of(),
            null,
            null,
            null,
            null,
            1,
            DEFAULT_MAX_CONCURRENT_OPEN_SEGMENTS,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            1,
            1,
            false,
            DeclaredReadSpec.NONE,
            TransportVersion.current(),
            null,
            List.of(),
            List.of()
        );
    }

    /**
     * True when this read gives one row per element of a list it expands, not one row per file row. The same answer as
     * {@code ExternalSourceExec#rowsAreElements} for the scan this read came from. A read whose rows are elements defers no
     * column and records no file statistics.
     */
    public boolean rowsAreElements() {
        return ExpandedColumns.rowsAreElements(expandedColumns);
    }

    /**
     * True when the column's name in the file is a column this read expands, or is below one, such as {@code items} or
     * {@code items.qty} under {@code items}. The declared renames give the name in the file. The same answer as
     * {@code ExternalSourceExec#isExpandedColumnOrBelow} for the scan this read came from.
     */
    public boolean isExpandedColumnOrBelow(String columnName) {
        return ExpandedColumns.isExpandedOrBelow(expandedColumns, columnName, declaredReadSpec.renames());
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String sourceType;
        private StoragePath path;
        private List<String> projectedColumns;
        private List<Attribute> attributes;
        private int batchSize = ExternalLimitSplits.DEFAULT_PAGE_SIZE_ROWS;
        private int maxBufferSize = 10;
        private int rowLimit = FormatReader.NO_LIMIT;
        private Executor executor;
        @Nullable
        private Executor fileReadExecutor;
        private Map<String, Object> config;
        private Map<String, Object> sourceMetadata;
        private Object pushedFilter;
        private List<Expression> pushedExpressions;
        private FileList fileList;
        private Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap;
        @Nullable
        private ExternalSchema unifiedSchema;
        private ExternalSplit split;
        private Set<String> partitionColumnNames;
        private ExternalSliceQueue sliceQueue;
        private int parsingParallelism = 1;
        private int maxConcurrentOpenSegments = DEFAULT_MAX_CONCURRENT_OPEN_SEGMENTS;
        // Default matches StreamingParallelParsingCoordinator's record-growth cap (64 MiB); the planner
        // overrides it from the external_max_record_size query pragma.
        private int maxRecordBytes = SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES;
        private int parallelism = 1;
        private int filteredLimitRampStart = 1;
        private boolean deferredExtraction;
        private DeclaredReadSpec declaredReadSpec = DeclaredReadSpec.NONE;
        private TransportVersion minTransportVersion = TransportVersion.current();
        @Nullable
        private TaskId queryId;
        private List<Expression> pruningConditions;
        private List<DatasetField> expandedColumns;

        public Builder sourceType(String sourceType) {
            this.sourceType = sourceType;
            return this;
        }

        public Builder path(StoragePath path) {
            this.path = path;
            return this;
        }

        public Builder projectedColumns(List<String> projectedColumns) {
            this.projectedColumns = projectedColumns;
            return this;
        }

        public Builder attributes(List<Attribute> attributes) {
            this.attributes = attributes;
            return this;
        }

        public Builder batchSize(int batchSize) {
            this.batchSize = batchSize;
            return this;
        }

        public Builder maxBufferSize(int maxBufferSize) {
            this.maxBufferSize = maxBufferSize;
            return this;
        }

        public Builder rowLimit(int rowLimit) {
            this.rowLimit = rowLimit;
            return this;
        }

        public Builder executor(Executor executor) {
            this.executor = executor;
            return this;
        }

        /**
         * Optional executor for file (and similar) background reads. When set (e.g. to {@code generic}),
         * async reads and slice-queue drain run here instead of on {@link #executor}, so producers blocked
         * in buffer backpressure do not starve the {@code esql_worker} drivers that consume the buffer.
         */
        public Builder fileReadExecutor(Executor fileReadExecutor) {
            this.fileReadExecutor = fileReadExecutor;
            return this;
        }

        public Builder config(Map<String, Object> config) {
            this.config = config;
            return this;
        }

        public Builder sourceMetadata(Map<String, Object> sourceMetadata) {
            this.sourceMetadata = sourceMetadata;
            return this;
        }

        public Builder pushedFilter(Object pushedFilter) {
            this.pushedFilter = pushedFilter;
            return this;
        }

        public Builder pushedExpressions(List<Expression> pushedExpressions) {
            this.pushedExpressions = pushedExpressions;
            return this;
        }

        public Builder fileList(FileList fileList) {
            this.fileList = fileList;
            return this;
        }

        /**
         * Per-file planner-resolved schema info, populated by the resolver and threaded through
         * {@link org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec}. Always present
         * for resolved sources (single-file gets a one-entry identity map; multi-file gets the
         * reconciliation result). Empty map for legacy/unresolved paths.
         */
        public Builder schemaMap(Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap) {
            this.schemaMap = schemaMap;
            return this;
        }

        public Builder split(ExternalSplit split) {
            this.split = split;
            return this;
        }

        public Builder partitionColumnNames(Set<String> partitionColumnNames) {
            this.partitionColumnNames = partitionColumnNames;
            return this;
        }

        public Builder sliceQueue(ExternalSliceQueue sliceQueue) {
            this.sliceQueue = sliceQueue;
            return this;
        }

        public Builder parsingParallelism(int parsingParallelism) {
            this.parsingParallelism = parsingParallelism;
            return this;
        }

        public Builder maxConcurrentOpenSegments(int maxConcurrentOpenSegments) {
            this.maxConcurrentOpenSegments = maxConcurrentOpenSegments;
            return this;
        }

        public Builder maxRecordBytes(int maxRecordBytes) {
            this.maxRecordBytes = maxRecordBytes;
            return this;
        }

        public Builder parallelism(int parallelism) {
            this.parallelism = parallelism;
            return this;
        }

        /**
         * Readers a LIMIT pushed together with a filter starts with before its reader ramp grows: the drivers the same
         * LIMIT would start without the filter, so a large LIMIT does not start below that. Defaults to one.
         */
        public Builder filteredLimitRampStart(int filteredLimitRampStart) {
            this.filteredLimitRampStart = filteredLimitRampStart;
            return this;
        }

        /**
         * Whether the plan pairs this source with an {@code ExternalFieldExtractExec} consuming
         * deferred-encoded columns. The operator factory keys deferred extraction off this flag,
         * not off {@code _rowPosition} presence in the projection — the latter is also produced
         * for plain {@code _file.record_ref} composition with no extract operator downstream.
         */
        public Builder deferredExtraction(boolean deferredExtraction) {
            this.deferredExtraction = deferredExtraction;
            return this;
        }

        /**
         * The pre-prune unified schema, distinct from {@code attributes}, which the optimizer prunes to the
         * query projection. A projection-dependent schema cannot identify how a file is read: a coordinator
         * resolving the full schema and a data node reading a subset would derive different identities.
         */
        public Builder unifiedSchema(@Nullable ExternalSchema unifiedSchema) {
            this.unifiedSchema = unifiedSchema;
            return this;
        }

        /**
         * The declared mapping's read-instructions (renames, per-column date formats), or {@link DeclaredReadSpec#NONE}.
         * Consumed by {@code FileSourceFactory}: renames physicalize reader-facing names, date formats drive
         * per-column date parsing.
         */
        public Builder declaredReadSpec(DeclaredReadSpec declaredReadSpec) {
            this.declaredReadSpec = declaredReadSpec;
            return this;
        }

        /**
         * The oldest transport version in the cluster of the node that reads, which decides how the reader binds a file
         * when part of the query may be read by an older node. Defaults to this build's version.
         */
        public Builder minTransportVersion(TransportVersion minTransportVersion) {
            this.minTransportVersion = minTransportVersion;
            return this;
        }

        public Builder queryId(@Nullable TaskId queryId) {
            this.queryId = queryId;
            return this;
        }

        public Builder pruningConditions(List<Expression> pruningConditions) {
            this.pruningConditions = pruningConditions;
            return this;
        }

        /**
         * The columns the reader expands into one row per element. Each element keeps only the fields the scan reads.
         * Empty when the scan expands nothing. The file source hands them to {@link FormatReader#withExpansion}.
         */
        public Builder expandedColumns(List<DatasetField> expandedColumns) {
            this.expandedColumns = expandedColumns;
            return this;
        }

        public SourceOperatorContext build() {
            return new SourceOperatorContext(
                sourceType,
                path,
                projectedColumns,
                attributes,
                batchSize,
                maxBufferSize,
                rowLimit,
                executor,
                fileReadExecutor,
                config,
                sourceMetadata,
                pushedFilter,
                pushedExpressions,
                fileList,
                schemaMap,
                unifiedSchema,
                split,
                partitionColumnNames,
                sliceQueue,
                parsingParallelism,
                maxConcurrentOpenSegments,
                maxRecordBytes,
                parallelism,
                filteredLimitRampStart,
                deferredExtraction,
                declaredReadSpec,
                minTransportVersion,
                queryId,
                pruningConditions,
                expandedColumns
            );
        }
    }
}
