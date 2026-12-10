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
 * The columns of the user query that an extraction query keeps. {@link #NONE} leaves the user query unprojected.
 * <p>
 * Every name is a separate param, because an array param matches nothing in {@code IN} and fails in {@code KEEP}. An identifier
 * param keeps a name with dots, spaces, backticks or {@code *} literal.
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
     * Projects to {@code needed} only when the output has columns beyond them. When a needed column is missing from the output, a
     * projection would drop it for the whole task even if a later mapping adds it, so the query runs unprojected.
     *
     * @param describedColumns the output column names that {@link #describeQuery} returned
     */
    static EsqlColumnProjection of(List<String> needed, Collection<String> describedColumns) {
        boolean everyNeededColumnPresent = describedColumns.containsAll(needed);
        boolean outputHasOtherColumns = needed.containsAll(describedColumns) == false;
        return everyNeededColumnPresent && outputHasOtherColumns ? new EsqlColumnProjection(needed) : NONE;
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
