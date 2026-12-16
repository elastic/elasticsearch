/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.common.xcontent.ChunkedToXContent;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xcontent.ToXContent;

import java.util.List;

/**
 * @param failedPeakMemoryBytes The most memory a failed query held at once on one of its nodes, as far as it is known. A
 *                              footer with {@code completionInfo} reports the peak from there.
 */
// TODO: move to org.elasticsearch.xpack.esql.action next to StreamHeader. It is here because PageStreamPublisher stores it.
public record StreamFooter(
    int status,
    long tookMillis,
    boolean isPartial,
    List<String> warnings,
    DriverCompletionInfo completionInfo,
    @Nullable ToXContent clusters,
    Exception error,
    @Nullable ChunkedToXContent profile,
    boolean complete,
    long failedPeakMemoryBytes
) {
    /**
     * Turns a success footer into a failure footer for a stream that failed after the footer was published,
     * keeping its timing, warnings, completion info, clusters and profile.
     */
    public StreamFooter withError(Exception e) {
        return new StreamFooter(
            ExceptionsHelper.status(e).getStatus(),
            tookMillis,
            isPartial,
            warnings,
            completionInfo,
            clusters,
            e,
            profile,
            false,
            failedPeakMemoryBytes
        );
    }
}
