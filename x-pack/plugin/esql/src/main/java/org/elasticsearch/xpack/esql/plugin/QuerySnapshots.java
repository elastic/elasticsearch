/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.ElasticsearchSecurityException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.search.ClosePointInTimeRequest;
import org.elasticsearch.action.search.OpenPointInTimeRequest;
import org.elasticsearch.action.search.OpenPointInTimeResponse;
import org.elasticsearch.action.search.RenewPointInTimeRequest;
import org.elasticsearch.action.search.RenewPointInTimeResponse;
import org.elasticsearch.action.search.SearchContextId;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.action.search.TransportClosePointInTimeAction;
import org.elasticsearch.action.search.TransportOpenPointInTimeAction;
import org.elasticsearch.action.search.TransportRenewPointInTimeAction;
import org.elasticsearch.action.support.ListenerTimeouts;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.ParentTaskAssigningClient;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.SliceSelection;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Fetch;
import org.elasticsearch.xpack.esql.plan.logical.Fork;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.SubPlanJoin;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Supplier;

/**
 * Opens, renews and closes the snapshot of a query, see {@link QuerySnapshot}.
 */
public final class QuerySnapshots {
    private static final Logger logger = LogManager.getLogger(QuerySnapshots.class);

    /**
     * How long a reader lives without a renewal, so how long it outlives a coordinator that left.
     */
    static final TimeValue KEEP_ALIVE = TimeValue.timeValueMinutes(1);

    private QuerySnapshots() {}

    /**
     * The keep-alive of the snapshot's readers, {@link #KEEP_ALIVE} unless the cluster caps keep-alives lower.
     */
    public static TimeValue keepAlive(ClusterSettings settings) {
        TimeValue max = settings.get(SearchService.MAX_KEEPALIVE_SETTING);
        return max.compareTo(KEEP_ALIVE) < 0 ? max : KEEP_ALIVE;
    }

    /**
     * Whether {@code plan} reads its indices through a snapshot: it {@link #available can}, and it reads them more than
     * once. A join that runs its sub plan first reads them in two executions. A fetch after the merge of a {@code FORK}
     * reads again the documents that the branches, each an execution of its own, found.
     * <p>
     * A fetch from a remote cluster takes a snapshot too, also for a query with one execution. The snapshot holds the
     * readers of every cluster until the query ends. Without it each remote cluster would have to keep readers for the
     * querying cluster, and to free the ones no row it sends reads.
     */
    public static boolean needed(LogicalPlan plan, TransportVersion minimumVersion) {
        return available(plan, minimumVersion)
            && plan.anyMatch(p -> p instanceof SubPlanJoin join && join.needsSubPlan() || fetchesFromTheSnapshot(p));
    }

    /**
     * Whether {@code plan} can read its indices through a snapshot: the build has {@link EsqlFlags#QUERY_SNAPSHOT_FEATURE_FLAG},
     * every node of the query can read one, and the plan reads an index.
     */
    public static boolean available(LogicalPlan plan, TransportVersion minimumVersion) {
        return EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled()
            && minimumVersion.supports(DataNodeRequest.ESQL_QUERY_SNAPSHOT)
            && PlannerUtils.snapshotRelations(plan).isEmpty() == false;
    }

    private static boolean fetchesFromTheSnapshot(LogicalPlan plan) {
        return plan instanceof Fetch fetch && (fetch.readsARemoteCluster() || fetch.child().anyMatch(Fork.class::isInstance));
    }

    /**
     * The point in time of the snapshot of {@code plan}, on the indices its relations resolved to. See
     * {@link PlannerUtils#snapshotFilter} for the shards it holds.
     */
    public static OpenPointInTimeRequest openRequest(
        LogicalPlan plan,
        EsqlFlags flags,
        Configuration configuration,
        TransportVersion minimumVersion,
        @Nullable QueryBuilder requestFilter,
        TimeValue keepAlive
    ) {
        List<EsRelation> relations = PlannerUtils.snapshotRelations(plan);
        Set<String> indices = new TreeSet<>();
        relations.forEach(relation -> indices.addAll(PlannerUtils.qualifiedIndices(relation)));
        QueryBuilder filter = PlannerUtils.snapshotFilter(flags, configuration, minimumVersion, plan, requestFilter);
        OpenPointInTimeRequest request = openRequest(
            indices.toArray(String[]::new),
            filter,
            configuration.allowPartialResults(),
            keepAlive
        );
        // a slice-enabled index opens on the slices the relations read, or on every slice if one of them reads any
        if (relations.stream().anyMatch(relation -> relation.slices().isRestricted())) {
            request.setRoutingFromSlice(true);
            if (relations.stream().allMatch(relation -> relation.slices().isRestricted())) {
                request.routing(SliceSelection.of(relations.stream().flatMap(r -> r.slices().names().stream()).toList()).toRouting());
            }
        }
        return request;
    }

    /**
     * Whether a remote cluster the snapshot skipped failed on security, which fails a query rather than skipping the cluster.
     */
    public static boolean unauthorized(Exception e) {
        return ExceptionsHelper.unwrapCause(e) instanceof ElasticsearchSecurityException;
    }

    /**
     * Opens the snapshot of a query with the services of this node.
     */
    public static void open(
        TransportActionServices services,
        CancellableTask task,
        OpenPointInTimeRequest request,
        ActionListener<QuerySnapshot> listener
    ) {
        open(
            services.client(),
            services.namedWriteableRegistry(),
            services.transportService().getTaskManager(),
            services.clusterService().localNode().getId(),
            task,
            request,
            listener
        );
    }

    /**
     * The point in time of a query's snapshot, on the indices it reads, qualified by their cluster. They're resolved strictly, as
     * each execution resolves them: an index the user isn't authorized for fails rather than being left out. can_match skips
     * shards with {@code filter}.
     *
     * @param allowPartialResults whether it opens without the shards that fail
     * @param keepAlive           how long a reader lives without a renewal
     */
    static OpenPointInTimeRequest openRequest(
        String[] indices,
        @Nullable QueryBuilder filter,
        boolean allowPartialResults,
        TimeValue keepAlive
    ) {
        OpenPointInTimeRequest request = new OpenPointInTimeRequest(indices).indicesOptions(SearchRequest.DEFAULT_INDICES_OPTIONS)
            .keepAlive(keepAlive)
            .allowPartialSearchResults(allowPartialResults);
        request.indexFilter(filter);
        return request;
    }

    /**
     * Opens the point in time as a child of the query's task, and renews it until it's closed. The caller closes it when the
     * query ends, also a cancelled one: its executions may read the readers until they stopped, and a reader that is gone
     * would fail them with a missing context rather than the cancel. A snapshot that opens after the cancel is closed at once,
     * since the caller never gets it. Otherwise it's closed at the first renewal after the task ends.
     */
    static void open(
        Client client,
        NamedWriteableRegistry registry,
        TaskManager taskManager,
        String localNodeId,
        CancellableTask task,
        OpenPointInTimeRequest request,
        ActionListener<QuerySnapshot> listener
    ) {
        Supplier<ThreadContext.StoredContext> owner = client.threadPool().getThreadContext().newRestorableContext(false);
        TaskId parent = new TaskId(localNodeId, task.getId());
        new ParentTaskAssigningClient(client, parent).execute(
            TransportOpenPointInTimeAction.TYPE,
            request,
            listener.delegateFailureAndWrap((l, response) -> {
                SearchContextId id = SearchContextId.decode(registry, response.getPointInTimeId());
                QuerySnapshot snapshot = new QuerySnapshot(response.getPointInTimeId(), id.shards(), skippedClusters(response), owner);
                if (task.notifyIfCancelled(l)) {
                    close(client, snapshot);
                    return;
                }
                scheduleRenewal(
                    client,
                    taskManager,
                    task,
                    parent,
                    snapshot,
                    new RenewPointInTimeRequest(response.getPointInTimeId(), request.keepAlive())
                );
                l.onResponse(snapshot);
            })
        );
    }

    private static Map<String, Exception> skippedClusters(OpenPointInTimeResponse response) {
        Map<String, Exception> skipped = new HashMap<>();
        SearchResponse.Clusters clusters = response.getClusters();
        if (clusters != null) {
            for (String alias : clusters.getClusterAliases()) {
                SearchResponse.Cluster cluster = clusters.getCluster(alias);
                if (cluster.getStatus() == SearchResponse.Cluster.Status.SKIPPED) {
                    List<ShardSearchFailure> failures = cluster.getFailures();
                    Exception cause = failures.isEmpty() == false && failures.getFirst().getCause() instanceof Exception e
                        ? e
                        : new IllegalStateException("remote cluster [" + alias + "] was unavailable when the query's snapshot was taken");
                    skipped.put(alias, cause);
                }
            }
        }
        return skipped;
    }

    /**
     * A quarter of the keep-alive. A renewal times out after half of that, so the readers survive one that fails.
     */
    static TimeValue renewalInterval(TimeValue keepAlive) {
        return TimeValue.timeValueMillis(Math.max(1, keepAlive.millis() / 4));
    }

    /**
     * Renews the point in time an interval after the previous renewal ended, so renewals don't pile up on a slow cluster. Once
     * the query's task ended, it closes the snapshot instead. Once the task is cancelled, it stops: the query closes the snapshot
     * when its executions stopped, and the readers of a cancelled query that never ends expire.
     */
    private static void scheduleRenewal(
        Client client,
        TaskManager taskManager,
        CancellableTask task,
        TaskId parent,
        QuerySnapshot snapshot,
        RenewPointInTimeRequest request
    ) {
        ThreadPool threadPool = client.threadPool();
        TimeValue interval = renewalInterval(request.keepAlive());
        threadPool.schedule(() -> {
            if (snapshot.isClosed()) {
                return;
            }
            if (taskManager.getTask(task.getId()) != task) {
                close(client, snapshot);
                return;
            }
            if (task.isCancelled()) {
                return;
            }
            ActionListener<RenewPointInTimeResponse> listener = ActionListener.runAfter(ActionListener.wrap(r -> {
                if (r.renewed() < r.total()) {
                    logger.debug("renewed [{}] of the [{}] readers of a query's snapshot", r.renewed(), r.total());
                }
            }, e -> logger.debug("failed to renew the point in time of a query's snapshot", e)),
                () -> scheduleRenewal(client, taskManager, task, parent, snapshot, request)
            );
            TimeValue timeout = TimeValue.timeValueMillis(Math.max(1, interval.millis() / 2));
            try (ThreadContext.StoredContext ignored = snapshot.owner().get()) {
                new ParentTaskAssigningClient(client, parent).execute(
                    TransportRenewPointInTimeAction.TYPE,
                    request,
                    ListenerTimeouts.wrapWithTimeout(threadPool, listener, timeout, threadPool.generic(), "renew a query's snapshot")
                );
            }
        }, interval, threadPool.generic());
    }

    /**
     * Closes the point in time as the user who runs the query, without waiting. Only the first close acts.
     */
    public static void close(Client client, QuerySnapshot snapshot) {
        if (snapshot.markClosed() == false) {
            return;
        }
        try (ThreadContext.StoredContext ignored = snapshot.owner().get()) {
            client.execute(
                TransportClosePointInTimeAction.TYPE,
                new ClosePointInTimeRequest(snapshot.pointInTimeId()),
                ActionListener.wrap(r -> {}, e -> logger.debug("failed to close the point in time of a query's snapshot", e))
            );
        }
    }
}
