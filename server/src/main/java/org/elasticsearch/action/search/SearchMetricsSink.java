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
import org.elasticsearch.common.logging.activity.QueryMetrics;
import org.elasticsearch.common.logging.activity.QuerySink;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.rest.action.search.SearchResponseMetrics;
import org.elasticsearch.rest.action.search.SearchResponseMetrics.ResponseCountTotalStatus;
import org.elasticsearch.search.scheduling.SearchLoadMetrics;

import java.util.Map;
import java.util.function.Predicate;

/**
 * Records the metrics of a search when it completes, with the attributes of its other metrics so that they are exported together.
 * System searches are not recorded. Searches that failed before their indices were resolved only count in {@link QueryMetrics}, and
 * so do not have a time range. Requests from a remote cluster are only recorded in {@link QueryMetrics} for their cost, and only when
 * they have no response, so the load of the remotes that succeeded is lost if another one fails the search.
 */
final class SearchMetricsSink extends QuerySink<SearchCaptureContext> {
    private static final Logger logger = LogManager.getLogger(SearchMetricsSink.class);

    private final SearchResponseMetrics metrics;
    private final QueryMetrics queryMetrics;
    private final Predicate<String> systemChecker;

    SearchMetricsSink(SearchResponseMetrics metrics, QueryMetrics queryMetrics, Predicate<String> systemChecker) {
        super(() -> "search_metrics");
        this.metrics = metrics;
        this.queryMetrics = queryMetrics;
        this.systemChecker = systemChecker;
    }

    @Override
    public boolean isEnabled() {
        return true;
    }

    @Override
    public void accept(SearchCaptureContext context) {
        if (isSystemSearch(context)) {
            return;
        }
        SearchTask task = context.searchTask();
        Map<String, Object> attributes = task == null ? null : task.metricAttributes();
        if (attributes != null) {
            recordSearchMetrics(context, task, attributes);
        }
        // A remote cluster of a cross-cluster search reports its work in the merged response of the cluster that got the request,
        // unless it has no response to merge.
        boolean fromRemote = context.isFromRemote();
        if (fromRemote == false) {
            queryMetrics.record(
                context,
                attributes == null ? Map.of() : attributes,
                outcome(context, context.getResponse()),
                TimeValue.timeValueNanos(context.getTookInNanos())
            );
        }
        SearchLoadMetrics load = context.getSearchLoad();
        if (load != null && (fromRemote == false || context.getResponse() == null)) {
            queryMetrics.recordCost(context, load);
        }
    }

    private boolean isSystemSearch(SearchCaptureContext context) {
        try {
            return context.isSystemSearch(systemChecker);
        } catch (IllegalArgumentException e) {
            // the point in time id of the request cannot be decoded, so there are no indices to tell
            return false;
        }
    }

    private void recordSearchMetrics(SearchCaptureContext context, SearchTask task, Map<String, Object> attributes) {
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

    private static QueryMetrics.Outcome outcome(SearchCaptureContext context, SearchResponse response) {
        if (context.isCancelled()) {
            return QueryMetrics.Outcome.CANCELLED;
        }
        return response == null ? QueryMetrics.Outcome.FAILED : QueryMetrics.Outcome.SUCCESS;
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
