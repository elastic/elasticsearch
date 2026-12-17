/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import java.util.List;

/**
 * A snapshot of a query that has not finished yet. The stream sends one in {@link StreamHeader} and one with each page.
 * The {@link EsqlStreamListener} uses the latest one when it writes the last line itself, for example when the response ends at
 * {@code max_rows}, or when the stream fails without a footer. In these cases the query produces no
 * {@link org.elasticsearch.compute.operator.StreamFooter}.
 * <p>
 * For a read of a stored stream, the values are those of the stored query, not of the read.
 *
 * @param isPartial whether the query has recorded failures so far
 * @param tookMillis the duration of the query so far, measured the same way as the {@code took} of the footer
 * @param completedWarnings the warnings of the phases that have completed so far, in the order they were reported
 */
public record StreamedQueryStats(boolean isPartial, long tookMillis, List<String> completedWarnings) {
    public StreamedQueryStats {
        completedWarnings = List.copyOf(completedWarnings);
    }
}
