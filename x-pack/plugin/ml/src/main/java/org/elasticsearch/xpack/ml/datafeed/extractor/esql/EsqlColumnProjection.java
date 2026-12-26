/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.datafeed.extractor.esql;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.EsqlQueryParam;
import org.elasticsearch.xpack.core.ml.job.config.Job;
import org.elasticsearch.xpack.ml.notifications.AnomalyDetectionAuditor;

import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.EsqlQueryParam.ParamClassification.IDENTIFIER;
import static org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.EsqlQueryParam.ParamClassification.VALUE;

/**
 * Columns kept by appended {@code KEEP}; {@link #NONE} leaves the user query unprojected. One identifier param per column name.
 * {@link #of} appends {@code KEEP} only when task-start output has every needed column and at least one extra; {@code KEEP} on a
 * missing name fails with {@code Unknown column}, so absent needed columns run unprojected (see {@link #of}). A column that
 * disappears after start makes {@code KEEP} fail; the extractor then calls {@link #drop} and the whole task runs unprojected.
 */
final class EsqlColumnProjection {

    static final EsqlColumnProjection NONE = new EsqlColumnProjection(List.of());

    private static final Logger LOGGER = LogManager.getLogger(EsqlColumnProjection.class);
    private static final String DESCRIBE_COLUMN_PARAM = "describeColumn";
    private static final String KEEP_COLUMN_PARAM = "keepColumn";

    private final List<String> columns;
    @Nullable
    private final String jobId;
    @Nullable
    private final AnomalyDetectionAuditor auditor;
    private final AtomicBoolean dropped = new AtomicBoolean();

    EsqlColumnProjection(List<String> columns) {
        this(columns, null, null);
    }

    /** @param auditor receives the warning when the projection is dropped; may be null where no job is audited, as in preview */
    EsqlColumnProjection(List<String> columns, @Nullable String jobId, @Nullable AnomalyDetectionAuditor auditor) {
        this.columns = List.copyOf(columns);
        this.jobId = jobId;
        this.auditor = auditor;
    }

    List<String> columns() {
        return columns;
    }

    /** The time field and the analysis fields of the job that the query outputs, in sorted order. */
    static List<String> neededColumns(Job job) {
        return List.copyOf(job.allInputFields());
    }

    /**
     * {@code KEEP} when every needed column is present and output has extras; else {@link #NONE}.
     * Missing at start: unprojected; gone after start: {@code KEEP} fails until restart.
     * @param describedColumns column names from {@link #describeQuery}
     */
    static EsqlColumnProjection of(List<String> needed, Collection<String> describedColumns) {
        return of(needed, describedColumns, null, null);
    }

    static EsqlColumnProjection of(
        List<String> needed,
        Collection<String> describedColumns,
        @Nullable String jobId,
        @Nullable AnomalyDetectionAuditor auditor
    ) {
        boolean everyNeededColumnPresent = missingColumns(needed, describedColumns).isEmpty();
        boolean outputHasOtherColumns = needed.containsAll(describedColumns) == false;
        return everyNeededColumnPresent && outputHasOtherColumns ? new EsqlColumnProjection(needed, jobId, auditor) : NONE;
    }

    /** Needed column names that are absent from the described query output. */
    static List<String> missingColumns(List<String> needed, Collection<String> describedColumns) {
        return needed.stream().filter(column -> describedColumns.contains(column) == false).toList();
    }

    /**
     * Describes the output of {@code query}, listing the needed columns first and at most one other column. One row more than
     * the needed columns is enough to tell whether the output has others, and keeps the result below the ES|QL row cap.
     */
    static String describeQuery(String query, int neededCount) {
        String neededNames = IntStream.range(0, neededCount)
            .mapToObj(i -> "?" + DESCRIBE_COLUMN_PARAM + i)
            .collect(Collectors.joining(", "));
        return EsqlDataExtractorQueryUtils.appendPipe(
            query,
            "DESCRIBE\n| EVAL isNeeded = name IN (" + neededNames + ")\n| SORT isNeeded DESC\n| LIMIT " + (neededCount + 1)
        );
    }

    static List<EsqlQueryParam> describeParams(List<String> needed) {
        return IntStream.range(0, needed.size())
            .mapToObj(i -> new EsqlQueryParam(DESCRIBE_COLUMN_PARAM + i, needed.get(i), VALUE))
            .toList();
    }

    boolean isActive() {
        return columns.isEmpty() == false && dropped.get() == false;
    }

    /**
     * Stops projecting for every extractor that shares this instance, after {@code KEEP} failed on a column that left the output.
     * Warns once, in the log and the job audit.
     */
    void drop(String reason) {
        if (columns.isEmpty() == false && dropped.compareAndSet(false, true)) {
            String message = "ES|QL query output lost a column of the job (" + reason + "); extracting without a KEEP projection";
            LOGGER.warn("[{}] {}", jobId, message);
            if (auditor != null && jobId != null) {
                auditor.warning(jobId, message);
            }
        }
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof EsqlColumnProjection other && columns.equals(other.columns);
    }

    @Override
    public int hashCode() {
        return columns.hashCode();
    }

    @Override
    public String toString() {
        return "EsqlColumnProjection" + columns;
    }

    String keepPipe() {
        return "KEEP " + IntStream.range(0, columns.size()).mapToObj(i -> "??" + KEEP_COLUMN_PARAM + i).collect(Collectors.joining(", "));
    }

    List<EsqlQueryParam> keepParams() {
        if (isActive() == false) {
            return List.of();
        }
        return IntStream.range(0, columns.size())
            .mapToObj(i -> new EsqlQueryParam(KEEP_COLUMN_PARAM + i, columns.get(i), IDENTIFIER))
            .toList();
    }
}
