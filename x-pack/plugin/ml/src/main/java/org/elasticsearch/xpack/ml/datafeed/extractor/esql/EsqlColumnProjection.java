/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.datafeed.extractor.esql;

import org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.EsqlQueryParam;
import org.elasticsearch.xpack.core.ml.job.config.AnalysisConfig;
import org.elasticsearch.xpack.core.ml.job.config.Job;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.EsqlQueryParam.ParamClassification.IDENTIFIER;
import static org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.EsqlQueryParam.ParamClassification.VALUE;

/**
 * Columns kept by appended {@code KEEP}; {@link #NONE} leaves the user query unprojected. One identifier param per column name.
 * {@link #of} appends {@code KEEP} only when task-start output has every needed column and at least one extra; {@code KEEP} on a
 * missing name fails with {@code Unknown column}, so absent needed columns run unprojected (see {@link #of}).
 */
record EsqlColumnProjection(List<String> columns) {

    static final EsqlColumnProjection NONE = new EsqlColumnProjection(List.of());

    private static final String DESCRIBE_COLUMN_PARAM = "describeColumn";
    private static final String KEEP_COLUMN_PARAM = "keepColumn";

    EsqlColumnProjection {
        columns = List.copyOf(columns);
    }

    /** The time field, then the analysis fields of the job that the query outputs, in sorted order. */
    static List<String> neededColumns(String timeField, Job job) {
        Set<String> analysisFields = new TreeSet<>(job.getAnalysisConfig().analysisFields());
        analysisFields.removeAll(AnalysisConfig.AUTO_CREATED_FIELDS);
        assert analysisFields.contains(timeField) == false : "job validation rejects the time field as analysis field";
        List<String> needed = new ArrayList<>(analysisFields.size() + 1);
        needed.add(timeField);
        needed.addAll(analysisFields);
        return needed;
    }

    /**
     * {@code KEEP} when every needed column is present and output has extras; else {@link #NONE}.
     * Missing at start: unprojected; gone after start: {@code KEEP} fails until restart.
     * @param describedColumns column names from {@link #describeQuery}
     */
    static EsqlColumnProjection of(List<String> needed, Collection<String> describedColumns) {
        boolean everyNeededColumnPresent = missingColumns(needed, describedColumns).isEmpty();
        boolean outputHasOtherColumns = needed.containsAll(describedColumns) == false;
        return everyNeededColumnPresent && outputHasOtherColumns ? new EsqlColumnProjection(needed) : NONE;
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
        return columns.isEmpty() == false;
    }

    String keepPipe() {
        return "KEEP " + IntStream.range(0, columns.size()).mapToObj(i -> "??" + KEEP_COLUMN_PARAM + i).collect(Collectors.joining(", "));
    }

    List<EsqlQueryParam> keepParams() {
        return IntStream.range(0, columns.size())
            .mapToObj(i -> new EsqlQueryParam(KEEP_COLUMN_PARAM + i, columns.get(i), IDENTIFIER))
            .toList();
    }
}
