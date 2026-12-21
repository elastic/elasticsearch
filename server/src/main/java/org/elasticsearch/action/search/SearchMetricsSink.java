/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.search;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ShardOperationFailedException;
import org.elasticsearch.common.logging.activity.QuerySink;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.rest.action.search.SearchResponseMetrics;
import org.elasticsearch.rest.action.search.SearchResponseMetrics.ResponseCountTotalStatus;

import java.util.Map;
import java.util.function.Predicate;

/**
 * Records the metrics of a search when it completes, with the attributes of its other metrics so that they are exported together.
 * System searches are not recorded.
 */
final class SearchMetricsSink extends QuerySink<SearchCaptureContext> {
    private static final Logger logger = LogManager.getLogger(SearchMetricsSink.class);

    private final SearchResponseMetrics metrics;
    private final Predicate<String> systemChecker;

    SearchMetricsSink(SearchResponseMetrics metrics, Predicate<String> systemChecker) {
        super(() -> "search_metrics");
        this.metrics = metrics;
        this.systemChecker = systemChecker;
    }

    @Override
    public boolean isEnabled() {
        return true;
    }

    @Override
    public void accept(SearchCaptureContext context) {
        if (context.isSystemSearch(systemChecker)) {
            return;
        }
        SearchTask task = context.searchTask();
        Map<String, Object> attributes = task == null ? null : task.metricAttributes();
        if (attributes == null) {
            // not recorded, or failed before its indices were resolved
            return;
        }
        SearchResponse response = context.getResponse();
        if (response == null) {
            metrics.incrementResponseCount(ResponseCountTotalStatus.FAILURE, attributes);
        } else {
            metrics.recordTookTime(
                response.getTookInMillis(),
                response.getTimeRangeFilterFromMillis(),
                task.metricNowInMillis(),
                attributes
            );
            metrics.incrementResponseCount(status(response), attributes);
        }
        metrics.recordDirectoryMetrics(context.directoryMetrics(), attributes);
    }

    private static ResponseCountTotalStatus status(SearchResponse response) {
        ResponseCountTotalStatus status = ResponseCountTotalStatus.SUCCESS;
        if (response.getShardFailures().isEmpty() == false) {
            // Deduplicate failures by exception message and index
            for (ShardOperationFailedException f : ExceptionsHelper.groupBy(response.getShardFailures())) {
                boolean causeHas500Status = f.getCause() != null && ExceptionsHelper.status(f.getCause()).getStatus() >= 500;
                if ((f.status().getStatus() >= 500 || causeHas500Status)
                    && ExceptionsHelper.isNodeOrShardUnavailableTypeException(f.getCause()) == false) {
                    logger.warn("TransportSearchAction shard failure (partial results response)", f);
                    status = ResponseCountTotalStatus.PARTIAL_FAILURE;
                }
            }
        }
        return status;
    }
}
