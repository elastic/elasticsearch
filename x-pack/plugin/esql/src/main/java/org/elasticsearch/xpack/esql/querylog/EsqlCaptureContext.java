/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.querylog;

import org.elasticsearch.common.Strings;
import org.elasticsearch.common.logging.activity.QueryCaptureContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.search.scheduling.SearchLoadMetrics;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xpack.core.esql.QueryMetricsListener;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo;
import org.elasticsearch.xpack.esql.action.EsqlQueryProfile;
import org.elasticsearch.xpack.esql.action.EsqlQueryRequest;
import org.elasticsearch.xpack.esql.action.EsqlQueryResponse;
import org.elasticsearch.xpack.esql.action.PreparedEsqlQueryRequest;
import org.elasticsearch.xpack.esql.action.RequestedTimeRange;
import org.elasticsearch.xpack.esql.execution.PlanExecutor;
import org.elasticsearch.xpack.esql.execution.QueryMetrics;
import org.elasticsearch.xpack.esql.plan.ResolvedSettings;
import org.elasticsearch.xpack.esql.view.ViewQuerySettings;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

public class EsqlCaptureContext extends QueryCaptureContext {
    public static final String TYPE = "esql";
    private final EsqlQueryRequest request;
    private final @Nullable EsqlQueryResponse response;
    private final @Nullable Exception error;
    // Cached index names
    private String[] indexNames = null;

    EsqlCaptureContext(Task task, EsqlQueryRequest request, EsqlQueryResponse response) {
        super(task, queryType(request), response.getExecutionInfo().overallTook().nanos());
        this.request = request;
        this.response = response;
        this.error = null;
    }

    EsqlCaptureContext(Task task, EsqlQueryRequest request, long tookInNanos, Exception error) {
        super(task, queryType(request), tookInNanos, error);
        this.request = request;
        this.response = null;
        this.error = error;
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
        this.error = null;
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
        return Optional.ofNullable(response).map(EsqlQueryResponse::getExecutionInfo).map(EsqlCaptureContext::getShardInfo);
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

    /** The settings each resolved view's definition applies, by view name; empty if the query resolved no views. */
    Map<String, ViewQuerySettings> getViewSettings() {
        return request.viewSettings();
    }

    Optional<EsqlQueryProfile> getQueryProfile() {
        return Optional.ofNullable(response).map(it -> it.getExecutionInfo().queryProfile());
    }

    /** The query's execution info, or empty when there is none, as on failure. */
    Optional<EsqlExecutionInfo> getExecutionInfo() {
        return Optional.ofNullable(response).map(EsqlQueryResponse::getExecutionInfo);
    }

    /** The values metering receives for this query, built the way metering builds them; empty when it has no response. */
    Optional<Map<String, Long>> getMeteredMetrics() {
        return getQueryProfile().flatMap(
            profile -> getRollupCounters().map(
                rollup -> QueryMetrics.of(
                    profile,
                    rollup.cpuNanos(),
                    rollup.readCpuNanos(),
                    rollup.driverNanos(),
                    rollup.readNanos(),
                    rollup.bytesRead()
                )
            )
        );
    }

    /** Whether the query read an external source, which is when metering meters it. */
    boolean isExternalSource() {
        return getExecutionInfo().map(EsqlExecutionInfo::externalSource).orElse(false);
    }

    /** How the query ended, decided the way metering decides it. */
    QueryMetricsListener.Outcome getOutcome() {
        return PlanExecutor.outcomeOf(error);
    }

    /**
     * Returns the response-root rollup counters for the slow-log walk, or {@link Optional#empty()}
     * when no response is available (failure paths). These values mirror what appears under
     * {@code profile.*} when {@code profile=true}, but are surfaced unconditionally so the slow log
     * carries the same per-query cost signal regardless of whether the caller asked for a profile.
     */
    Optional<RollupCounters> getRollupCounters() {
        if (response == null) {
            return Optional.empty();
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
                response.searchLoad()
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
        SearchLoadMetrics searchLoad
    ) {}

    @Override
    public String[] getIndices() {
        if (request instanceof PreparedEsqlQueryRequest prepared) {
            String index = prepared.getIndex();
            if (index != null) {
                return new String[] { index };
            }
        }
        if (response == null) {
            return null;
        }
        if (indexNames != null) {
            return indexNames;
        }
        indexNames = response.getExecutionInfo()
            .getClusters()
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
        if (response == null) {
            return Map.of();
        }
        return response.getExecutionInfo()
            .getClusters()
            .entrySet()
            .stream()
            .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().getStatus().toString()));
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
