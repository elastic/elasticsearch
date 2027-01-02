/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.util.concurrent.RunOnce;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.EmptyIndexedByShardId;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.compute.operator.PlanTimeProfile;
import org.elasticsearch.compute.operator.exchange.BroadcastExchangeSink;
import org.elasticsearch.compute.operator.exchange.ExchangeService;
import org.elasticsearch.compute.operator.exchange.LocalExchange;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.search.scheduling.QueryLoad;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo;
import org.elasticsearch.xpack.esql.action.QueryCpuCap;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.fetch.FetchFailures;
import org.elasticsearch.xpack.esql.fetch.QueryFetchContexts;
import org.elasticsearch.xpack.esql.fetch.QueryFetchScope;
import org.elasticsearch.xpack.esql.plan.physical.FetchExec;
import org.elasticsearch.xpack.esql.plan.physical.MergeExec;
import org.elasticsearch.xpack.esql.plan.physical.OutputExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.StreamingOutputExec;
import org.elasticsearch.xpack.esql.planner.FetchOperatorProvider;
import org.elasticsearch.xpack.esql.planner.SubPlan;
import org.elasticsearch.xpack.esql.plugin.ComputeContext.CpuCap;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.session.Result;
import org.elasticsearch.xpack.esql.session.SubPlanResultLimit;
import org.elasticsearch.xpack.esql.streaming.PageStreamPublisher;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.xpack.esql.plugin.ComputeService.LOCAL_CLUSTER;

/**
 * Runs a {@link SubPlan.Merge} tree on the coordinator.
 * <p>
 * The constructor mirrors the immutable {@link SubPlan} as {@link ExecutionMerge} / {@link ExecutionLeaf} nodes. That walk is recursive
 * over nested merges but does not start drivers. Each merge opens a {@link LocalExchange}: the merge driver is the source, every child
 * (leaf or nested merge) is a sink. A dummy sink per child ({@code blocked}) is opened immediately so an unstarted branch cannot look
 * like “all producers finished.” Only the root exchange is registered on {@link ExchangeService}, so async STOP can finish it. Nested
 * exchanges stay coordinator-private.
 * <p>
 * Dispatch is a permit-gated depth-first search from the root. {@link #executeNext()} takes the current {@link #executionPermits} and
 * calls {@link ExecutionMerge#tryExecuteLeaves(int)} on the root. A merge starts itself ({@code runCompute}) the first time it is visited,
 * so the consumer is running before any child writes, then recurses into children left to right, spending remaining permits. A leaf
 * consumes one permit and calls {@code ComputeService.executePlan}, which does any cross-node work and writes the coordinator-local result
 * into the parent {@code LocalExchange}. A merge does not consume a permit, only leaves do. When a leaf completes it returns its permit
 * and {@link #executeNext()} walks from the root again, skipping nodes that already started.
 * <p>
 * Example with {@code branch_parallel_degree = 2}.
 * <pre>
 *   Merge(root)
 *   ├─ Leaf r
 *   ├─ Merge(A)
 *   │  ├─ Leaf a
 *   │  └─ Merge(A1)
 *   │     ├─ Leaf a1x
 *   │     └─ Leaf a1y
 *   └─ Merge(B)
 *      ├─ Leaf bx
 *      └─ Leaf by
 *
 *   first walk (2 permits):
 *     start root; start r; start A; start a. A1 and B stay unstarted.
 *   after r completes (1 permit):
 *     start A1; start a1x. a still running.
 *   after a completes (1 permit):
 *     start a1y.
 *   after a1x completes (1 permit):
 *     start B; start bx.
 *   after a1y completes (1 permit):
 *     start by.
 * </pre>
 * If the query is stopped or the parent exchange is already finished ({@code LIMIT} satisfied), the visit completes the node without
 * {@code runCompute} / {@code executePlan}; a stopped skip marks the response partial. Failure cancels the root task; remaining nodes
 * observe that and fail without starting new work.
 * <p>
 * When the root merge fetches, after the cut of a {@code FORK}, the leaves send the documents of their rows instead of some of their
 * columns. The documents name the readers of the query's snapshot, which every leaf reads, so the fetch reads them after the leaves
 * ended. The snapshot frees them when the query ends.
 */
final class SubPlansExecutor {
    private final ComputeService computeService;
    private final String sessionPrefix;
    private final CancellableTask rootTask;
    private final EsqlFlags flags;
    private final Configuration configuration;
    private final FoldContext foldContext;
    private final EsqlExecutionInfo execInfo;
    private final FetchFailures fetchFailures;
    private final Map<String, EsqlExecutionInfo.Cluster.Status> initialClusterStatuses;
    private final Runnable warnIndexCoordinatorOnce;
    private final QueryPragmas queryPragmas;
    private final Runnable cancelOnFailure;

    /**
     * Number of leaves that may be started before another must complete. Initialized to {@code branch_parallel_degree}.
     */
    private final AtomicInteger executionPermits;
    /**
     * Serializes depth-first tree walks. Only one thread may run {@link ExecutionMerge#tryExecuteLeaves(int)} at a time.
     */
    private final AtomicBoolean scheduling = new AtomicBoolean();
    private volatile boolean noMoreLeaves;

    private final PlanTimeProfile rootPlanTimeProfile;
    private final ExecutionMerge rootExecution;

    /**
     * @param resultLimit limit on the root's collected result pages, or {@code null} for no limit, see
     *                    {@link BoundedPageCollector}
     */
    SubPlansExecutor(
        ComputeService computeService,
        ExchangeService exchangeService,
        String sessionId,
        CancellableTask rootTask,
        EsqlFlags flags,
        Configuration configuration,
        FoldContext foldContext,
        EsqlExecutionInfo execInfo,
        Map<String, EsqlExecutionInfo.Cluster.Status> initialClusterStatuses,
        Runnable warnIndexCoordinatorOnce,
        PlanTimeProfile planTimeProfile,
        SubPlan.Merge rootPlan,
        @Nullable SubPlanResultLimit resultLimit,
        ActionListener<Result> listener
    ) {
        this.computeService = computeService;
        this.sessionPrefix = computeService.newChildSession(sessionId);
        this.rootTask = rootTask;
        this.flags = flags;
        this.configuration = configuration;
        this.foldContext = foldContext;
        this.execInfo = execInfo;
        this.fetchFailures = FetchFailures.of(execInfo);
        this.initialClusterStatuses = initialClusterStatuses;
        this.warnIndexCoordinatorOnce = warnIndexCoordinatorOnce;
        this.queryPragmas = configuration.pragmas();
        this.executionPermits = new AtomicInteger(queryPragmas.branchParallelDegree());
        this.cancelOnFailure = new RunOnce(computeService.cancelQueryOnFailure(rootTask));
        this.rootPlanTimeProfile = planTimeProfile;
        final BoundedPageCollector pageCollector = new BoundedPageCollector(resultLimit);
        final List<Page> collectedPages = pageCollector.pages();
        final PageStreamPublisher streamPublisher = rootPlan.plan() instanceof StreamingOutputExec streaming
            ? streaming.pageStream()
            : null;
        final ActionListener<DriverCompletionInfo> outerListener = ActionListener.wrap(info -> {
            fetchFailures.applyTo(execInfo);
            // For a plan with merge branches this must run only after the root merge has combined every branch's shard accounting, not at
            // the end of each branch (executePlan), which shares the same EsqlExecutionInfo, and would otherwise treat the first all-failed
            // leaf as "all query targets failed". Streaming roots never fill collectedPages; skip the check if rows already went out.
            ComputeService.failIfAllShardsFailedUnlessStreamed(execInfo, collectedPages, streamPublisher, info);
            ComputeService.settleRunningClustersAfterMerge(execInfo);
            execInfo.markEndQuery();
            listener.onResponse(new Result(rootPlan.plan().output(), collectedPages, null, configuration, info, execInfo, null));
        }, e -> {
            Releasables.close(collectedPages);
            listener.onFailure(e);
        });
        this.rootExecution = new ExecutionMerge(
            null,
            rootPlan,
            rootPlan.plan() instanceof StreamingOutputExec ? rootPlan.plan() : new OutputExec(rootPlan.plan(), pageCollector),
            "main.final",
            rootPlanTimeProfile,
            null,
            ActionListener.runBefore(outerListener, () -> exchangeService.removeLocalExchange(sessionId))
        );
        exchangeService.addLocalExchange(sessionId, rootExecution.exchange);
    }

    void executePlan() {
        executeNext();
    }

    /**
     * Spends available {@link #executionPermits} on not-yet-started leaves.
     */
    private void executeNext() {
        while (noMoreLeaves == false && executionPermits.get() > 0 && scheduling.compareAndSet(false, true)) {
            try {
                final int permits = executionPermits.getAndSet(0);
                final int started = rootExecution.tryExecuteLeaves(permits);
                if (started < permits) {
                    noMoreLeaves = true;
                }
            } finally {
                scheduling.set(false);
            }
        }
    }

    private String nodeSessionId(String path) {
        return path == null ? sessionPrefix : sessionPrefix + "/" + path;
    }

    private static String childPath(String parentPath, int child) {
        String childName = "subplan-" + child;
        return parentPath == null ? childName : parentPath + "." + childName;
    }

    private boolean outputFinished(ExecutionMerge parent) {
        if (parent != null && parent.exchange.isFinished()) {
            return true;
        }
        if (execInfo.isStopped()) {
            // marked before the skip completes the branch: STOP may find the root exchange taking no more input by then
            execInfo.markPartial();
            return true;
        }
        return false;
    }

    private abstract sealed class ExecutionNode permits ExecutionLeaf, ExecutionMerge, ExecutionSharedGroup {
        final ExecutionMerge parent;
        final String path;
        final String childSessionId;
        final Releasable blocked; // empty sink, closed when this node is finished, so the parent exchange can see all producers finished
        boolean started; // guarded by scheduling, only set to true once per node

        ExecutionNode(ExecutionMerge parent, String path) {
            this.parent = parent;
            this.path = path;
            this.childSessionId = nodeSessionId(path);
            if (parent != null) {
                this.blocked = parent.exchange.exchangeSink(() -> {})::finish;
            } else {
                this.blocked = () -> {};
            }
        }

        /**
         * Starts this node if needed and spends up to {@code permits} on descendant leaves that have not started yet. Returns how many
         * leaves were started (or skipped as already finished).
         */
        abstract int tryExecuteLeaves(int permits);
    }

    /**
     * Coordinator segment. Owns the {@link LocalExchange} its children write into. Nested instances also write that merged stream into
     * the parent's exchange. Built recursively from {@link SubPlan.Merge} children in the constructor; {@link #start()} runs only on the
     * first {@link #tryExecuteLeaves(int)}.
     */
    private final class ExecutionMerge extends ExecutionNode {
        final PhysicalPlan plan;
        final String description;
        final PlanTimeProfile planTimeProfile;
        final LocalExchange exchange;
        final List<ExecutionNode> children = new ArrayList<>();
        int unstartedLeaves; // guarded by scheduling
        final ComputeListener computeListener;
        /**
         * For a merge of kind {@link MergeExec.Kind#SHARED}: the plan that its branch reads, which {@link ExecutionSharedGroup} runs
         * for this merge and the others that read it. The merge has no leaf of its own, so the group completes the listener that stands
         * for the leaf, and closes the sink that keeps this merge's exchange open until the plan is done.
         */
        SubPlan.Leaf sharedLeaf;
        ActionListener<DriverCompletionInfo> sharedLeafListener;
        Releasable sharedLeafBlocked;

        ExecutionMerge(
            ExecutionMerge parent,
            SubPlan.Merge merge,
            PhysicalPlan plan,
            String description,
            PlanTimeProfile planTimeProfile,
            String path,
            ActionListener<DriverCompletionInfo> listener
        ) {
            super(parent, path);
            this.plan = plan;
            this.description = description;
            this.planTimeProfile = planTimeProfile;
            this.exchange = new LocalExchange(queryPragmas.exchangeBufferSize());
            this.computeListener = new ComputeListener(
                cancelOnFailure,
                ActionListener.runBefore(listener, blocked::close),
                // what the branches that succeeded did is lost with the failure of the query unless it is reported here
                execInfo::addFailedWork
            );
            List<SubPlan> children = merge.children();
            final MergeExec.Kind mergeKind = merge.kind();
            final int childCount = children.size();
            if (mergeKind == MergeExec.Kind.SHARED) {
                this.sharedLeaf = (SubPlan.Leaf) children.getFirst();
                this.sharedLeafListener = computeListener.acquireCompute();
                this.sharedLeafBlocked = exchange.exchangeSink(() -> {})::finish;
                return;
            }
            Map<String, ExecutionSharedGroup> groups = new HashMap<>();
            for (int i = 0; i < childCount; i++) {
                final String childPath = childPath(path, i);
                final ActionListener<DriverCompletionInfo> childListener = computeListener.acquireCompute();
                final int siblingIndex = i;
                final ExecutionNode child = switch (children.get(i)) {
                    case SubPlan.Leaf leaf -> {
                        unstartedLeaves++;
                        yield new ExecutionLeaf(this, leaf, childPath, childListener, mergeKind, siblingIndex, childCount);
                    }
                    case SubPlan.Merge nested when nested.kind() == MergeExec.Kind.SHARED -> {
                        // The branches that read one shared plan are started together with it, as one leaf: see ExecutionSharedGroup.
                        var branch = new ExecutionMerge(
                            this,
                            nested,
                            nested.plan(),
                            computeService.profileDescription(childPath, "merge"),
                            rootPlanTimeProfile != null ? new PlanTimeProfile() : null,
                            childPath,
                            childListener
                        );
                        ExecutionSharedGroup group = groups.get(branch.sharedLeaf.sharedId());
                        if (group == null) {
                            group = new ExecutionSharedGroup(this, childPath + ".shared", branch.sharedLeaf);
                            groups.put(branch.sharedLeaf.sharedId(), group);
                            unstartedLeaves++;
                            group.branches.add(branch);
                            yield group;
                        }
                        group.branches.add(branch);
                        yield null;
                    }
                    case SubPlan.Merge nested -> {
                        var nestedExecution = new ExecutionMerge(
                            this,
                            nested,
                            nested.plan(),
                            computeService.profileDescription(childPath, "merge"),
                            rootPlanTimeProfile != null ? new PlanTimeProfile() : null,
                            childPath,
                            childListener
                        );
                        unstartedLeaves += nestedExecution.unstartedLeaves;
                        yield nestedExecution;
                    }
                };
                if (child != null) {
                    this.children.add(child);
                }
            }
        }

        /**
         * Depth-first: start this merge if needed, then recurse into children left to right until {@code permits} leaves have been started.
         * Nested merges are visited and started only when a leftover permit reaches them, they do not consume a permit themselves.
         */
        @Override
        int tryExecuteLeaves(int permits) {
            if (started == false) {
                start();
            }
            if (unstartedLeaves == 0) {
                return 0;
            }
            int started = 0;
            for (ExecutionNode child : children) {
                if (started < permits) {
                    started += child.tryExecuteLeaves(permits - started);
                }
            }
            unstartedLeaves -= started;
            return started;
        }

        private void start() {
            started = true;
            try (computeListener) {
                final ComputeCompletionListener completion = computeListener.acquireCompute();
                // the watcher of this compute is closed before the result is delivered, so its CPU is not counted twice
                final ComputeCompletionListener listener = new ComputeCompletionListener() {
                    @Override
                    public void onResponse(DriverCompletionInfo info) {
                        execInfo.addFinishedComputeCpuNanos(QueryCpuCap.executionCpuNanos(info));
                        completion.onResponse(info);
                    }

                    @Override
                    public void onFailure(Exception e, DriverCompletionInfo usage) {
                        completion.onFailure(e, usage);
                    }
                };
                if (rootTask.isCancelled()) {
                    listener.onFailure(rootTask.getTaskCancelledException());
                    return;
                }
                if (outputFinished(parent)) {
                    exchange.finish(true);
                    listener.onResponse(DriverCompletionInfo.EMPTY);
                    return;
                }
                final FetchOperatorProvider fetchOperators;
                if (plan.anyMatch(FetchExec.class::isInstance)) {
                    assert parent == null && execInfo.querySnapshot() != null : "only the root merge fetches, from the query's snapshot";
                    // the fetch sends its requests as children of the query's task, and counts its drivers as this merge's
                    fetchOperators = computeService.fetchOperators(
                        new QueryFetchScope(
                            rootTask,
                            childSessionId,
                            configuration,
                            computeListener::acquireCompute,
                            QueryFetchContexts.QUERY_SNAPSHOT,
                            fetchFailures
                        )
                    );
                } else {
                    fetchOperators = FetchOperatorProvider.UNSUPPORTED;
                }
                // runCompute doesn't throw
                computeService.runCompute(
                    rootTask,
                    new ComputeContext(
                        childSessionId,
                        computeService.queryId(rootTask),
                        description,
                        LOCAL_CLUSTER,
                        flags,
                        EmptyIndexedByShardId.instance(),
                        configuration,
                        foldContext,
                        exchange::exchangeSource,
                        parent == null ? null : () -> parent.exchange.exchangeSink(() -> {}),
                        false,
                        null,
                        null,
                        fetchOperators,
                        // not the execution info itself: this compute must not report to it
                        null,
                        new QueryLoad(),
                        // the plan of a merge reads only exchanges, so it cannot show that the query is external
                        execInfo.externalSource() && execInfo.cpuCapNanos() > 0
                            ? new CpuCap(execInfo.cpuCapNanos(), execInfo::cpuBaselineNanos)
                            : null,
                        null
                    ),
                    plan,
                    computeService.plannerSettings().get(),
                    LocalPhysicalOptimization.ENABLED,
                    planTimeProfile,
                    listener
                );
            }
        }
    }

    /**
     * The {@code FORK} branches that read the same plan, and that plan. The plan runs once and every branch gets all of its rows, from
     * a {@link BroadcastExchangeSink} that writes to the exchange of each branch.
     * <p>
     * The branches and the plan start together, and count as one leaf for {@code branch_parallel_degree}: the plan cannot finish
     * until every branch has read its rows, so a branch that waited for a permit that the plan holds would never start.
     */
    private final class ExecutionSharedGroup extends ExecutionNode {
        final SubPlan.Leaf plan;
        final List<ExecutionMerge> branches = new ArrayList<>();

        ExecutionSharedGroup(ExecutionMerge parent, String path, SubPlan.Leaf plan) {
            super(parent, path);
            this.plan = plan;
        }

        @Override
        int tryExecuteLeaves(int permits) {
            assert permits >= 1 : permits;
            if (started) {
                return 0;
            }
            started = true;
            // Every branch is reading before the first page is written: a branch that does not read holds back the plan for all.
            for (ExecutionMerge branch : branches) {
                branch.tryExecuteLeaves(1);
            }
            startLeaf();
            return 1;
        }

        private void after() {
            executionPermits.incrementAndGet();
            try {
                Releasables.close(blocked);
                for (ExecutionMerge branch : branches) {
                    Releasables.close(branch.sharedLeafBlocked);
                }
            } finally {
                executeNext();
            }
        }

        private void startLeaf() {
            // The first branch takes the work the plan did, so that it counts once. The others only learn that the plan is done.
            final ActionListener<DriverCompletionInfo> done = new ActionListener<>() {
                @Override
                public void onResponse(DriverCompletionInfo info) {
                    for (int i = 0; i < branches.size(); i++) {
                        branches.get(i).sharedLeafListener.onResponse(i == 0 ? info : DriverCompletionInfo.EMPTY);
                    }
                }

                @Override
                public void onFailure(Exception e) {
                    for (ExecutionMerge branch : branches) {
                        branch.sharedLeafListener.onFailure(e);
                    }
                }
            };
            final ActionListener<DriverCompletionInfo> resultListener = ActionListener.runAfter(done, this::after);
            if (rootTask.isCancelled()) {
                resultListener.onFailure(rootTask.getTaskCancelledException());
                return;
            }
            if (outputFinished(parent)) {
                resultListener.onResponse(DriverCompletionInfo.EMPTY);
                return;
            }
            try {
                computeService.executePlan(
                    childSessionId,
                    rootTask,
                    flags,
                    plan.plan(),
                    configuration,
                    foldContext,
                    execInfo,
                    path,
                    resultListener.safeMap(Result::completionInfo),
                    // asked once for each driver that writes the rows of the plan
                    () -> new BroadcastExchangeSink(branches.stream().map(branch -> branch.exchange.exchangeSink(() -> {})).toList()),
                    initialClusterStatuses,
                    configuration.profile() ? new PlanTimeProfile() : null,
                    warnIndexCoordinatorOnce,
                    SiblingPlacement.SINGLE,
                    null
                );
            } catch (Exception e) {
                resultListener.onFailure(e);
            }
        }
    }

    /**
     * Producer branch. {@link #tryExecuteLeaves(int)} consumes one permit and calls {@link ComputeService#executePlan}. On completion,
     * {@link #after()} returns that permit so another leaf can start.
     */
    private final class ExecutionLeaf extends ExecutionNode {
        final SubPlan.Leaf plan;
        final ActionListener<DriverCompletionInfo> leafListener;
        final MergeExec.Kind mergeKind;
        final int siblingIndex;
        final int siblingCount;

        ExecutionLeaf(
            ExecutionMerge parent,
            SubPlan.Leaf plan,
            String path,
            ActionListener<DriverCompletionInfo> leafListener,
            MergeExec.Kind mergeKind,
            int siblingIndex,
            int siblingCount
        ) {
            super(parent, path);
            this.plan = plan;
            this.leafListener = leafListener;
            this.mergeKind = mergeKind;
            this.siblingIndex = siblingIndex;
            this.siblingCount = siblingCount;
        }

        @Override
        int tryExecuteLeaves(int permits) {
            assert permits >= 1 : permits;
            if (started) {
                return 0;
            }
            started = true;
            startLeaf();
            return 1;
        }

        private void after() {
            executionPermits.incrementAndGet();
            try {
                blocked.close();
            } finally {
                executeNext();
            }
        }

        private void startLeaf() {
            final ActionListener<DriverCompletionInfo> resultListener = ActionListener.runAfter(leafListener, this::after);
            if (rootTask.isCancelled()) {
                resultListener.onFailure(rootTask.getTaskCancelledException());
                return;
            }
            if (outputFinished(parent)) {
                resultListener.onResponse(DriverCompletionInfo.EMPTY);
                return;
            }
            try {
                computeService.executePlan(
                    childSessionId,
                    rootTask,
                    flags,
                    plan.plan(),
                    configuration,
                    foldContext,
                    execInfo,
                    path,
                    resultListener.safeMap(Result::completionInfo),
                    () -> parent.exchange.exchangeSink(() -> {}),
                    initialClusterStatuses,
                    configuration.profile() ? new PlanTimeProfile() : null,
                    warnIndexCoordinatorOnce,
                    SiblingPlacement.forMerge(mergeKind, siblingIndex, siblingCount),
                    null
                );
            } catch (Exception e) {
                resultListener.onFailure(e);
            }
        }
    }
}
