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
import org.elasticsearch.action.search.SearchPhaseExecutionException;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.action.search.TransportClosePointInTimeAction;
import org.elasticsearch.action.search.TransportOpenPointInTimeAction;
import org.elasticsearch.action.search.TransportRenewPointInTimeAction;
import org.elasticsearch.action.support.ListenerTimeouts;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.ParentTaskAssigningClient;
import org.elasticsearch.common.bytes.BytesReference;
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
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.xpack.esql.index.GrantedNames;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.postoptimizer.SplitTimeSeriesByTsid;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Fetch;
import org.elasticsearch.xpack.esql.plan.logical.Fork;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MayNeedSnapshot;
import org.elasticsearch.xpack.esql.plan.logical.join.SubPlanJoin;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Opens, renews and closes the snapshot of a query, see {@link QuerySnapshot}.
 */
public final class QuerySnapshots {
    private static final Logger logger = LogManager.getLogger(QuerySnapshots.class);

    /**
     * How long a reader lives without a renewal, so how long it outlives a coordinator that left.
     */
    static final TimeValue KEEP_ALIVE = TimeValue.timeValueMinutes(1);

    /**
     * The lowest keep-alive a snapshot opens with. A query renews its readers every quarter of the keep-alive, so a lower one
     * floods the clusters with renewals, and the readers expire when a renewal is a little late.
     */
    static final TimeValue MIN_KEEP_ALIVE = TimeValue.timeValueSeconds(1);

    /**
     * The message of a shard that refuses a keep-alive above its {@link SearchService#MAX_KEEPALIVE_SETTING}, see
     * {@link #refusedCap}.
     */
    private static final Pattern REFUSED_KEEP_ALIVE = Pattern.compile(
        "is too large\\. It must be less than \\((\\d+(?:\\.\\d+)?)([a-z]+)\\)\\. This limit can be set by changing the \\["
            + Pattern.quote(SearchService.MAX_KEEPALIVE_SETTING.getKey())
            + "\\]"
    );

    /**
     * The units {@link TimeValue#toString} prints.
     */
    private static final Map<String, TimeUnit> TIME_UNITS = Map.of(
        "nanos",
        TimeUnit.NANOSECONDS,
        "micros",
        TimeUnit.MICROSECONDS,
        "ms",
        TimeUnit.MILLISECONDS,
        "s",
        TimeUnit.SECONDS,
        "m",
        TimeUnit.MINUTES,
        "h",
        TimeUnit.HOURS,
        "d",
        TimeUnit.DAYS
    );

    private QuerySnapshots() {}

    /**
     * The keep-alive the snapshot's readers first ask for, {@link #KEEP_ALIVE} unless this cluster caps keep-alives lower. A remote
     * cluster that caps them lower still lowers it when the snapshot opens.
     */
    public static TimeValue keepAlive(ClusterSettings settings) {
        TimeValue max = settings.get(SearchService.MAX_KEEPALIVE_SETTING);
        return max.compareTo(KEEP_ALIVE) < 0 ? max : KEEP_ALIVE;
    }

    /**
     * Whether {@code plan} reads its indices through a snapshot: it {@link #available can}, and it reads them more than
     * once. A join that runs its sub plan first reads them in two executions. Each branch of a {@code FORK} is an execution of
     * its own too, and a fetch after the merge reads again the documents that the branches found.
     * <p>
     * A fetch from a remote cluster takes a snapshot too, also for a query with one execution. The snapshot holds the
     * readers of every cluster until the query ends. Without it each remote cluster would have to keep readers for the
     * querying cluster, and to free the ones no row it sends reads.
     */
    public static boolean needed(LogicalPlan plan, TransportVersion minimumVersion) {
        return available(plan, minimumVersion)
            && plan.anyMatch(
                p -> p instanceof SubPlanJoin join && join.needsSubPlan()
                    || readsItsIndicesInEveryBranch(p)
                    || p instanceof Fetch fetch && fetch.readsARemoteCluster()
            );
    }

    /**
     * Whether the plan of {@code query}, parsed but not analyzed, can turn out to {@link #needed need} a snapshot. Its indices are
     * resolved before that is known, and only a query that may need a snapshot pays for the names it opens on, see
     * {@link GrantedNames}. So this must hold for every query whose plan needs one. It also holds for some whose plan doesn't, like
     * a {@code PROMQL} without a join.
     */
    public static boolean mayBeNeeded(LogicalPlan query) {
        return EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled() && query.anyMatch(p -> p instanceof MayNeedSnapshot);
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

    /**
     * Whether {@code plan} is a {@code FORK} whose branches read indices independently. A time-series split reads disjoint
     * {@code _tsid} ranges, and a {@code FORK} whose branches only read shared prefixes executes each shared prefix once.
     */
    private static boolean readsItsIndicesInEveryBranch(LogicalPlan plan) {
        if (plan instanceof Fork fork) {
            return SplitTimeSeriesByTsid.isSplit(fork) == false
                && fork.children().stream().anyMatch(branch -> branch.anyMatch(EsRelation.class::isInstance));
        }
        return false;
    }

    /**
     * The point in time of the snapshot of {@code plan}, on the indices its relations resolved to. See
     * {@link PlannerUtils#snapshotFilter} for the shards it holds.
     *
     * @param grantedNames the names under which the query may read the indices of each pattern. The point in time opens on
     *                     them where the user can't name an index itself, for example one behind an alias.
     */
    public static OpenPointInTimeRequest openRequest(
        LogicalPlan plan,
        EsqlFlags flags,
        Configuration configuration,
        TransportVersion minimumVersion,
        @Nullable QueryBuilder requestFilter,
        TimeValue keepAlive,
        Map<String, GrantedNames> grantedNames
    ) {
        List<EsRelation> relations = PlannerUtils.snapshotRelations(plan);
        Set<String> indices = new TreeSet<>();
        for (EsRelation relation : relations) {
            GrantedNames names = grantedNames.getOrDefault(relation.indexPattern(), GrantedNames.UNKNOWN);
            relation.concreteIndices().forEach((cluster, concrete) -> {
                for (String name : names.namesOf(cluster, concrete)) {
                    indices.add(RemoteClusterAware.buildRemoteIndexName(cluster.isEmpty() ? null : cluster, name));
                }
            });
        }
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
        // no limit: a query opens a reader on each of its shards anyway, and in batches a remote cluster costs a round trip for each
        request.maxConcurrentShardRequests(Integer.MAX_VALUE);
        return request;
    }

    /**
     * Opens the point in time as a child of the query's task, and renews it until it's closed. The caller closes it when the
     * query ends, also a cancelled one: its executions may read the readers until they stopped, and a reader that is gone
     * would fail them with a missing context rather than the cancel. A snapshot that opens after the cancel is closed at once,
     * since the caller never gets it. Otherwise it's closed at the first renewal after the task ends. Fails if a cluster caps
     * keep-alives below {@link #MIN_KEEP_ALIVE}.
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
        if (request.keepAlive().compareTo(MIN_KEEP_ALIVE) < 0) {
            listener.onFailure(capTooLow(request.keepAlive(), null, null));
            return;
        }
        Supplier<ThreadContext.StoredContext> owner = client.threadPool().getThreadContext().newRestorableContext(false);
        TaskId parent = new TaskId(localNodeId, task.getId());
        openWithinEveryCap(client, parent, owner, request, listener.delegateFailureAndWrap((l, response) -> {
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
        }));
    }

    /**
     * Opens the point in time of {@code request}, and opens it again with a lower keep-alive while a shard refuses the one it
     * asks for. The keep-alive comes from the settings of this cluster, but each shard checks it against the
     * {@link SearchService#MAX_KEEPALIVE_SETTING} of its own cluster, and a remote cluster may cap it lower. One open may not
     * show the lowest cap: without partial results, the first shard that refuses cancels the others. Each open asks for a lower
     * keep-alive than the one before, so this ends. Lowers the keep-alive of {@code request}, which the renewals then use.
     * A cap below {@link #MIN_KEEP_ALIVE} fails the open, also with partial results, rather than dropping the cluster's rows.
     */
    private static void openWithinEveryCap(
        Client client,
        TaskId parent,
        Supplier<ThreadContext.StoredContext> owner,
        OpenPointInTimeRequest request,
        ActionListener<OpenPointInTimeResponse> listener
    ) {
        new ParentTaskAssigningClient(client, parent).execute(TransportOpenPointInTimeAction.TYPE, request, new ActionListener<>() {
            @Override
            public void onResponse(OpenPointInTimeResponse response) {
                Refusal refusal = lowestRefusal(shardFailures(response), request.keepAlive());
                if (refusal == null) {
                    listener.onResponse(response);
                    return;
                }
                // the shards that refused hold no reader, and reading without them would drop their rows
                closePointInTime(client, owner, response.getPointInTimeId());
                openAgain(client, parent, owner, request, refusal, listener);
            }

            @Override
            public void onFailure(Exception e) {
                Refusal refusal = ExceptionsHelper.unwrap(e, SearchPhaseExecutionException.class) instanceof SearchPhaseExecutionException f
                    ? lowestRefusal(f.shardFailures(), request.keepAlive())
                    : null;
                if (refusal == null) {
                    listener.onFailure(e);
                    return;
                }
                // a failed open released the readers it opened
                openAgain(client, parent, owner, request, refusal, listener);
            }
        });
    }

    private static void openAgain(
        Client client,
        TaskId parent,
        Supplier<ThreadContext.StoredContext> owner,
        OpenPointInTimeRequest request,
        Refusal refusal,
        ActionListener<OpenPointInTimeResponse> listener
    ) {
        TimeValue cap = refusal.cap();
        if (cap.compareTo(MIN_KEEP_ALIVE) < 0) {
            listener.onFailure(capTooLow(cap, refusal.failure().index(), refusal.failure().getCause()));
            return;
        }
        logger.debug("a shard refused the keep-alive [{}] of a query's snapshot, opening it again with [{}]", request.keepAlive(), cap);
        try (ThreadContext.StoredContext ignored = owner.get()) {
            openWithinEveryCap(client, parent, owner, request.keepAlive(cap), listener);
        }
    }

    /**
     * @param index   an index of the cluster with the cap, qualified by that cluster, or {@code null} if it isn't known
     * @param refusal how a shard refused the keep-alive, or {@code null} if the cap is the one of this cluster
     */
    private static IllegalArgumentException capTooLow(TimeValue cap, @Nullable String index, @Nullable Throwable refusal) {
        return new IllegalArgumentException(
            "The query reads its indices more than once, which needs a keep-alive of at least ["
                + MIN_KEEP_ALIVE
                + "], but ["
                + SearchService.MAX_KEEPALIVE_SETTING.getKey()
                + "] is ["
                + cap
                + "]"
                + (index == null ? "" : " on the cluster of [" + index + "]"),
            refusal
        );
    }

    private static List<ShardSearchFailure> shardFailures(OpenPointInTimeResponse response) {
        List<ShardSearchFailure> failures = new ArrayList<>();
        SearchResponse.Clusters clusters = response.getClusters();
        if (clusters != null) {
            for (String alias : clusters.getClusterAliases()) {
                failures.addAll(clusters.getCluster(alias).getFailures());
            }
        }
        return failures;
    }

    /**
     * A shard that refused a keep-alive above {@code cap}.
     */
    private record Refusal(TimeValue cap, ShardSearchFailure failure) {}

    /**
     * The refusal of {@code keepAlive} in {@code failures} that names the lowest cap below it, or {@code null} if none does.
     */
    @Nullable
    private static Refusal lowestRefusal(List<ShardSearchFailure> failures, TimeValue keepAlive) {
        Refusal lowest = null;
        for (ShardSearchFailure failure : failures) {
            TimeValue cap = refusedCap(failure.getCause());
            if (cap != null && cap.compareTo(keepAlive) < 0 && (lowest == null || cap.compareTo(lowest.cap()) < 0)) {
                lowest = new Refusal(cap, failure);
            }
        }
        return lowest;
    }

    /**
     * The {@link SearchService#MAX_KEEPALIVE_SETTING} that {@code e} names if a shard refused a keep-alive above it, or
     * {@code null}. {@link SearchService} names the cap only in its message, printed by {@link TimeValue#toString}. That
     * truncates the cap to one decimal of its unit, so the value read is never above the cap.
     */
    @Nullable
    static TimeValue refusedCap(Throwable e) {
        Throwable cause = ExceptionsHelper.unwrapCause(e);
        if (cause instanceof IllegalArgumentException == false || cause.getMessage() == null) {
            return null;
        }
        Matcher matcher = REFUSED_KEEP_ALIVE.matcher(cause.getMessage());
        if (matcher.find() == false) {
            return null;
        }
        TimeUnit unit = TIME_UNITS.get(matcher.group(2));
        if (unit == null) {
            return null;
        }
        long nanos = new BigDecimal(matcher.group(1)).multiply(BigDecimal.valueOf(unit.toNanos(1))).longValue();
        return TimeValue.timeValueMillis(TimeUnit.NANOSECONDS.toMillis(nanos));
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
        return TimeValue.timeValueMillis(keepAlive.millis() / 4);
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
            TimeValue timeout = TimeValue.timeValueMillis(interval.millis() / 2);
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
        closePointInTime(client, snapshot.owner(), snapshot.pointInTimeId());
    }

    private static void closePointInTime(Client client, Supplier<ThreadContext.StoredContext> owner, BytesReference pointInTimeId) {
        try (ThreadContext.StoredContext ignored = owner.get()) {
            client.execute(
                TransportClosePointInTimeAction.TYPE,
                new ClosePointInTimeRequest(pointInTimeId),
                ActionListener.wrap(r -> {}, e -> logger.debug("failed to close the point in time of a query's snapshot", e))
            );
        }
    }
}
