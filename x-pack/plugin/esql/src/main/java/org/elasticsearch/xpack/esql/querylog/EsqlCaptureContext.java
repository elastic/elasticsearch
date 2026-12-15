/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.querylog;

import org.elasticsearch.common.Strings;
import org.elasticsearch.common.logging.activity.QueryCaptureContext;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.search.scheduling.SearchLoadMetrics;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo;
import org.elasticsearch.xpack.esql.action.EsqlQueryProfile;
import org.elasticsearch.xpack.esql.action.EsqlQueryRequest;
import org.elasticsearch.xpack.esql.action.EsqlQueryResponse;
import org.elasticsearch.xpack.esql.action.PreparedEsqlQueryRequest;
import org.elasticsearch.xpack.esql.action.RequestedTimeRange;
import org.elasticsearch.xpack.esql.plan.ResolvedSettings;
import org.elasticsearch.xpack.esql.view.ViewQuerySettings;

import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import java.util.stream.Collectors;

public class EsqlCaptureContext extends QueryCaptureContext {
    public static final String TYPE = "esql";
    private final EsqlQueryRequest request;
    private final @Nullable EsqlQueryResponse response;
    // null if the request was refused before it had one
    private final @Nullable EsqlExecutionInfo failedExecutionInfo;
    private final DriverCompletionInfo workBeforeFailure;
    // Cached index names
    private String[] indexNames = null;

    EsqlCaptureContext(Task task, EsqlQueryRequest request, EsqlQueryResponse response) {
        super(task, queryType(request), response.getExecutionInfo().overallTook().nanos());
        this.request = request;
        this.response = response;
        this.failedExecutionInfo = null;
        this.workBeforeFailure = DriverCompletionInfo.EMPTY;
    }

    EsqlCaptureContext(
        Task task,
        EsqlQueryRequest request,
        long tookInNanos,
        Exception error,
        @Nullable EsqlExecutionInfo executionInfo,
        DriverCompletionInfo workBeforeFailure
    ) {
        super(task, queryType(request), tookInNanos, error);
        this.request = request;
        this.response = null;
        this.failedExecutionInfo = executionInfo;
        this.workBeforeFailure = workBeforeFailure;
    }

    /**
     * Constructor for subclasses that supply their own response-derived data (e.g. streaming queries
     * that never build an {@link EsqlQueryResponse}); all response-derived accessors return their
     * null-/empty defaults until overridden by the subclass.
     */
    protected EsqlCaptureContext(Task task, EsqlQueryRequest request, long tookInNanos) {
        super(task, queryType(request), tookInNanos);
        this.request = request;
        this.response = null;
        this.failedExecutionInfo = null;
        this.workBeforeFailure = DriverCompletionInfo.EMPTY;
    }

    private static String queryType(EsqlQueryRequest request) {
        if (request instanceof PreparedEsqlQueryRequest prepared && prepared.getType() != null) {
            return prepared.getType();
        }
        return TYPE;
    }

    @Override
    public String getQuery(ToXContent.Params params) {
        return request.queryDescription();
    }

    public Optional<ShardInfo> shardInfo() {
        return executionInfo().map(EsqlCaptureContext::getShardInfo);
    }

    static ShardInfo getShardInfo(EsqlExecutionInfo info) {
        AtomicInteger successShards = new AtomicInteger(0);
        AtomicInteger skippedShards = new AtomicInteger(0);
        AtomicInteger failedShards = new AtomicInteger(0);
        info.getClusters().forEach((alias, clusterInfo) -> {
            successShards.addAndGet(Objects.requireNonNullElse(clusterInfo.getSuccessfulShards(), 0));
            skippedShards.addAndGet(Objects.requireNonNullElse(clusterInfo.getSkippedShards(), 0));
            failedShards.addAndGet(Objects.requireNonNullElse(clusterInfo.getFailedShards(), 0));
        });
        return new ShardInfo(successShards.get(), skippedShards.get(), failedShards.get());
    }

    @Override
    public int getResultCount() {
        if (response == null) {
            return 0;
        }
        return Math.clamp(response.getRowCount(), 0, Integer.MAX_VALUE);
    }

    /** The settings the query resolved to, if it got far enough to resolve them. */
    Optional<ResolvedSettings> getResolvedSettings() {
        return Optional.ofNullable(request.resolvedSettings());
    }

    /** The {@code @timestamp} range the query asks for; available on failures too, once the query has started planning. */
    Optional<RequestedTimeRange> getRequestedTimeRange() {
        return Optional.ofNullable(request.requestedTimeRange());
    }

    @Override
    @Nullable
    public Long getTimeRangeFromMillis() {
        return getRequestedTimeRange().map(RequestedTimeRange::from).map(Instant::toEpochMilli).orElse(null);
    }

    @Override
    @Nullable
    public SearchLoadMetrics getSearchLoad() {
        return getRollupCounters().map(RollupCounters::searchLoad).orElse(null);
    }

    /** The settings each resolved view's definition applies, by view name; empty if the query resolved no views. */
    Map<String, ViewQuerySettings> getViewSettings() {
        return request.viewSettings();
    }

    /** The execution info of the query; empty without one. */
    Optional<EsqlExecutionInfo> executionInfo() {
        return response != null ? Optional.of(response.getExecutionInfo()) : Optional.ofNullable(failedExecutionInfo);
    }

    Optional<EsqlQueryProfile> getQueryProfile() {
        return executionInfo().map(EsqlExecutionInfo::queryProfile);
    }

    /** The datasets the query resolved, sorted; null without an execution info. */
    String[] getDatasets() {
        return executionInfo().map(info -> sorted(info.datasets())).orElse(null);
    }

    /** The data sources of the datasets the query resolved, sorted; null without an execution info. */
    String[] getDataSources() {
        return executionInfo().map(info -> sorted(info.dataSources())).orElse(null);
    }

    /** The views the query resolved, at any depth, sorted. */
    String[] getViews() {
        return sorted(getViewSettings().keySet());
    }

    /** A query that read a dataset reads more than system indices, so it is not a system search, whatever indices it read. */
    @Override
    public boolean isSystemSearch(Predicate<String> systemChecker) {
        if (executionInfo().map(info -> info.datasets().isEmpty() == false).orElse(false)) {
            return false;
        }
        return super.isSystemSearch(systemChecker);
    }

    static String[] sorted(Set<String> names) {
        return names.stream().sorted().toArray(String[]::new);
    }

    /**
     * Returns the response-root rollup counters for the slow-log walk; for a query that failed, what its drivers did before it
     * failed, or {@link Optional#empty()} without an execution info. These values mirror what appears under
     * {@code profile.*} when {@code profile=true}, but are surfaced unconditionally so the slow log
     * carries the same per-query cost signal regardless of whether the caller asked for a profile.
     */
    Optional<RollupCounters> getRollupCounters() {
        if (response == null) {
            return failedExecutionInfo == null ? Optional.empty() : Optional.of(RollupCounters.of(workBeforeFailure));
        }
        return Optional.of(
            new RollupCounters(
                response.documentsFound(),
                response.valuesLoaded(),
                response.rowsEmitted(),
                response.bytesRead(),
                response.readNanos(),
                response.readCpuNanos(),
                response.cpuNanos(),
                response.driverNanos(),
                response.searchLoad(),
                response.peakMemoryBytes()
            )
        );
    }

    /** Snapshot of the query-level rollup counters surfaced into the slow log. */
    record RollupCounters(
        long documentsFound,
        long valuesLoaded,
        long rowsEmitted,
        long bytesRead,
        long readNanos,
        long readCpuNanos,
        long cpuNanos,
        long driverNanos,
        SearchLoadMetrics searchLoad,
        long peakMemoryBytes
    ) {
        static RollupCounters of(DriverCompletionInfo ci) {
            return new RollupCounters(
                ci.documentsFound(),
                ci.valuesLoaded(),
                ci.rowsEmitted(),
                ci.bytesRead(),
                ci.readNanos(),
                ci.readCpuNanos(),
                ci.cpuNanos(),
                ci.driverNanos(),
                ci.searchLoad(),
                ci.peakMemoryBytes()
            );
        }
    }

    @Override
    public String[] getIndices() {
        if (request instanceof PreparedEsqlQueryRequest prepared) {
            String index = prepared.getIndex();
            if (index != null) {
                return new String[] { index };
            }
        }
        if (indexNames != null) {
            return indexNames;
        }
        EsqlExecutionInfo info = executionInfo().orElse(null);
        if (info == null) {
            return null;
        }
        indexNames = info.getClusters()
            .values()
            .stream()
            .flatMap(
                cluster -> Arrays.stream(Strings.splitStringByCommaToArray(cluster.getIndexExpression()))
                    .map(ind -> RemoteClusterAware.buildRemoteIndexName(cluster.getClusterAlias(), ind))
            )
            .toArray(String[]::new);
        return indexNames;
    }

    // CCS stuff

    @Override
    public Map<String, String> getClusters() {
        return executionInfo().map(
            info -> info.getClusters()
                .entrySet()
                .stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().getStatus().toString()))
        ).orElse(Map.of());
    }

    @Override
    protected QueryBuilder queryFilter() {
        return request.filter();
    }

    public Map<String, String> namedParams() {
        var params = request.params().namedParams();
        if (params.isEmpty()) {
            return Map.of();
        }
        return params.entrySet().stream().collect(Collectors.toMap(Map.Entry::getKey, e -> String.valueOf(e.getValue().value())));
    }

    public List<String> params() {
        return request.params().params().stream().map(p -> String.valueOf(p.value())).collect(Collectors.toList());
    }
}
