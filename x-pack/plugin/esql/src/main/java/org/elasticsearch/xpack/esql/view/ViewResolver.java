/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.view;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ResolvedIndexExpression;
import org.elasticsearch.action.support.IndexComponentSelector;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.support.ThreadedActionListener;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.metadata.View;
import org.elasticsearch.cluster.metadata.ViewMetadata;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.regex.Regex;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Strings;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.search.crossproject.CrossProjectModeDecider;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlResolveViewAction;
import org.elasticsearch.xpack.esql.action.PlanningCpuTracker;
import org.elasticsearch.xpack.esql.analysis.InSubqueryResolver;
import org.elasticsearch.xpack.esql.analysis.PlanSize;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.datasources.Federation;
import org.elasticsearch.xpack.esql.plan.EsqlStatement;
import org.elasticsearch.xpack.esql.plan.IndexPattern;
import org.elasticsearch.xpack.esql.plan.LinkedIndexPattern;
import org.elasticsearch.xpack.esql.plan.PlanJsonLog;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.BinaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.BranchIdentity;
import org.elasticsearch.xpack.esql.plan.logical.BranchPlan;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.Subquery;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedEqlRelation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedMetadata;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedRelation;
import org.elasticsearch.xpack.esql.plan.logical.ViewShadowRelation;
import org.elasticsearch.xpack.esql.plan.logical.ViewSubquery;
import org.elasticsearch.xpack.esql.plan.logical.join.IndependentSubqueryJoin;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.view.ViewQuerySettings.WildcardsStop;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.Executor;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static org.elasticsearch.rest.RestUtils.REST_MASTER_TIMEOUT_DEFAULT;

/**
 * Resolves view references in a logical plan by expanding each view into the plan parsed from its definition. As part of the same
 * traversal it also rewrites {@code InSubquery} expressions into {@code SemiJoin}/{@code AntiJoin}/{@code MarkJoin} nodes, so a single
 * pass fully expands the plan — including views referenced from inside IN subqueries and IN subqueries nested in view bodies.
 * <p>
 * Resolution (see {@link #replaceViews}) is a depth-first, top-down (pre-order) traversal of the plan tree. During traversal it
 * intercepts specific node types:
 * <ul>
 *   <li>{@link UnresolvedRelation}: Resolves views and replaces them with their query plans, then recursively processes those
 *       plans</li>
 *   <li>{@link MergePlan}: Recursively processes each child branch. This includes {@code Fork}
 *       and user-written {@code UnionAll}; {@link BranchPlan} is handled separately below</li>
 *   <li>{@link IndependentSubqueryJoin} (IN subqueries and JOIN on a subquery): Recursively processes the left and right sides</li>
 *   <li>{@link Filter}: Calls {@link InSubqueryResolver} to expand any {@code InSubquery} into a {@code SemiJoin}/{@code AntiJoin}/
 *       {@code MarkJoin}, then recurses into the newly created subquery plans to resolve view references nested there</li>
 *   <li>{@link Eval}: Calls {@link InSubqueryResolver} to expand any {@code InSubquery} in field definitions into a {@code MarkJoin},
 *       then recurses into the newly created subquery plans</li>
 *   <li>{@link Aggregate}: Calls {@link InSubqueryResolver} to expand any {@code InSubquery} inside a per-aggregate {@code WHERE}
 *       filter (of a {@code STATS} or {@code INLINE STATS}) into a {@code MarkJoin} below the aggregate, then recurses like the
 *       {@link Filter} case</li>
 *   <li>{@link BranchPlan}: Skipped (already the result of view resolution)</li>
 * </ul>
 * <p>
 * View resolution may introduce new nodes that need further processing, so explicit recursive calls are made on newly resolved view
 * plans. The traversal tracks circular references and enforces the maximum view depth ({@link #MAX_VIEW_DEPTH_SETTING}).
 * <p>
 * TODO: {@code ViewResolver} needs rename or refactor, as it does two tasks - view resolution and IN subquery resolution. Keep the core
 *  of view resolution in {@code ViewResolver}, and have a {@code ViewAndSubqueryResolver} drive the plan tree traversal, call
 *  {@code ViewResolver} and {@code InSubqueryResolver} to do the view and IN subquery resolution respectively.
 */
public class ViewResolver {

    /**
     * Maximum number of planning nodes the query may have while views are expanded.
     */
    public static final int DEFAULT_MAX_PLAN_NODES_COUNT = QueryPragmas.MAX_COMMAND_COUNT.getDefault(Settings.EMPTY);

    protected Logger log = LogManager.getLogger(getClass());
    private final Executor executor;
    protected final ClusterService clusterService;
    protected final ProjectResolver projectResolver;
    private final CrossProjectModeDecider crossProjectModeDecider;
    private volatile int maxViewDepth;
    private final Client client;
    private final boolean federationAvailable;
    // This setting is registered as OperatorDynamic so it is not exposed to end users yet.
    // To fully expose it later:
    // 1. Change OperatorDynamic to Dynamic (makes it user-settable on self-managed)
    // 2. Add ServerlessPublic (makes it visible to non-operator users on Serverless)
    public static final Setting<Integer> MAX_VIEW_DEPTH_SETTING = Setting.intSetting(
        "esql.views.max_view_depth",
        10,
        0,
        100,
        Setting.Property.NodeScope,
        Setting.Property.OperatorDynamic
    );

    /**
     * Public constructor for NOOP instance (in release mode, when component is not registered, but TransportEsqlQueryAction still needs it)
     */
    public ViewResolver() {
        this.executor = null;
        this.clusterService = null;
        this.projectResolver = null;
        this.crossProjectModeDecider = CrossProjectModeDecider.NOOP;
        this.maxViewDepth = 0;
        this.client = null;
        this.federationAvailable = false;
    }

    public ViewResolver(
        ThreadPool threadPool,
        ClusterService clusterService,
        ProjectResolver projectResolver,
        Client client,
        CrossProjectModeDecider crossProjectModeDecider
    ) {
        this.executor = threadPool != null ? threadPool.executor(ThreadPool.Names.SEARCH) : null;
        this.clusterService = clusterService;
        this.projectResolver = projectResolver;
        this.crossProjectModeDecider = crossProjectModeDecider;
        this.client = client;
        this.federationAvailable = Federation.isAvailable(clusterService.getSettings());
        clusterService.getClusterSettings().initializeAndWatch(MAX_VIEW_DEPTH_SETTING, v -> this.maxViewDepth = v);
    }

    ViewMetadata getMetadata() {
        return projectResolver.getProjectMetadata(clusterService.state()).custom(ViewMetadata.TYPE, ViewMetadata.EMPTY);
    }

    /**
     * Returns the current {@link ProjectMetadata}, or {@code null} when the resolver is in NOOP mode
     * (i.e. the {@code projectResolver} was not injected). Subclasses may override this to supply
     * project metadata from a different source (e.g. in-memory test infrastructure).
     */
    @Nullable
    protected ProjectMetadata getCurrentProjectMetadata() {
        if (projectResolver == null || clusterService == null) {
            return null;
        }
        return projectResolver.getProjectMetadata(clusterService.state());
    }

    /**
     * The view-scoped settings of a view body, resolved over the cluster defaults so that an operator's default applies
     * inside views as it does in queries.
     */
    private ViewQuerySettings viewQuerySettings(EsqlStatement statement) {
        if (clusterService == null) {
            return ViewQuerySettings.from(statement, Settings.EMPTY, Settings.EMPTY);
        }
        return ViewQuerySettings.from(statement, clusterService.state().metadata().settings(), clusterService.getSettings());
    }

    // TODO: Remove this function entirely if we no longer need to do micro-benchmarks on views enabled/disabled
    protected boolean viewsFeatureEnabled() {
        return true;
    }

    /**
     * Result of view resolution containing the rewritten plan, the view queries, whether any {@code InSubquery} expression was
     * rewritten into a {@code SemiJoin}/{@code AntiJoin}/{@code MarkJoin} during resolution, and the views each index pattern was
     * reached through.
     * <p>
     * {@code hasInSubquery} drives the {@code IN_SUBQUERY} telemetry counter (see {@code EsqlSession#gatherInSubqueryMetrics}).
     */
    public record ViewResolutionResult(
        LogicalPlan plan,
        Map<String, String> viewQueries,
        Map<String, ViewQuerySettings> viewSettings,
        boolean hasInSubquery,
        IndexViewOrigins indexViewOrigins
    ) {}

    // Only for testing, it passes a default value for maxPlanNodesCount
    public void replaceViews(
        LogicalPlan plan,
        String projectRouting,
        boolean wildcardsMatchViews,
        boolean wildcardsMatchDatasets,
        BiFunction<String, String, EsqlStatement> parser,
        ViewBoundaryPreservation boundaryPreservation,
        ActionListener<ViewResolutionResult> listener
    ) {
        replaceViews(
            plan,
            projectRouting,
            wildcardsMatchViews,
            wildcardsMatchDatasets,
            parser,
            boundaryPreservation,
            DEFAULT_MAX_PLAN_NODES_COUNT,
            PlanSize.CLUSTER_SETTING_SOURCE,
            listener
        );
    }

    /**
     * Entry point for view + IN subquery resolution; see the {@link ViewResolver} class documentation for the traversal model and the
     * node types it intercepts. Produces a {@link ViewResolutionResult} containing the rewritten (uncompacted) plan, the map of
     * resolved view names to their queries, and — via {@link ViewResolutionResult#hasInSubquery()} — whether any IN subquery was
     * rewritten during resolution.
     *
     * @param plan the logical plan to process
     * @param wildcardsMatchViews when {@code false}, wildcard patterns in {@code FROM} do not match views; a view is reachable only by
     *                            its exact name
     * @param wildcardsMatchDatasets when {@code true} and federation is available, patterns are also resolved against datasets, so a
     *                              pattern that matches a dataset is kept for {@code DatasetResolver} instead of being consumed by a
     *                              view it also matches
     * @param parser function to parse view query strings into logical plans
     * @param boundaryPreservation how much view structure must survive resolution and compaction for the features
     *                             that act on view outputs — {@link ViewBoundaryPreservation#KEEP_VIEW_BRANCHES} keeps
     *                             non-pass-through view subplans wrapped in a {@link BranchPlan} with a view
     *                             {@link org.elasticsearch.xpack.esql.plan.logical.BranchIdentity} (how the request
     *                             filter rewriter finds view output boundaries), and
     *                             {@link ViewBoundaryPreservation#KEEP_VIEW_IDENTITY} additionally keeps pass-through
     *                             views from merging with caller-owned patterns ({@link #resolve} wraps a bare-{@link
     *                             UnresolvedRelation} body in a {@link ViewSubquery}). See the
     *                             {@link ViewBoundaryPreservation} javadoc for why each feature needs its level and
     *                             no more.
     * @param listener callback that receives the {@link ViewResolutionResult}
     */
    public void replaceViews(
        LogicalPlan plan,
        String projectRouting,
        boolean wildcardsMatchViews,
        boolean wildcardsMatchDatasets,
        BiFunction<String, String, EsqlStatement> parser,
        ViewBoundaryPreservation boundaryPreservation,
        int maxPlanNodesCount,
        String maxPlanNodesSource,
        ActionListener<ViewResolutionResult> listener
    ) {
        Map<String, String> viewQueries = new HashMap<>();
        // The per-view SET settings, recorded as each view definition is parsed (see ViewQuerySettings).
        Map<String, ViewQuerySettings> viewSettings = new HashMap<>();
        IndexViewOrigins.Builder indexViewOrigins = new IndexViewOrigins.Builder();
        // Set when the traversal below rewrites an InSubquery (in the query or in a view body) into a Semi/Anti/MarkJoin; reported in
        // the result so the session can count IN_SUBQUERY telemetry even for IN subqueries that only exist inside a view definition.
        // A Holder (not a plain boolean) because it is written from inside the async resolution callbacks; cross-thread visibility is
        // provided by the ActionListener plumbing, the same way the viewQueries map threaded through these callbacks is.
        Holder<Boolean> hasInSubquery = new Holder<>(false);
        // Running total of plan nodes: starts with the unexpanded query and grows with every view body expanded into it.
        PlanSize planSize = new PlanSize(plan, maxPlanNodesCount, maxPlanNodesSource);
        // Views a body's wildcards would have matched had an enclosing scope's wildcards_match_views reached it, keyed by where it
        // stopped.
        Map<WildcardsStop, StoppedMatches> stoppedWildcardMatches = new LinkedHashMap<>();
        boolean noViews = viewsFeatureEnabled() == false || getMetadata().views().isEmpty();
        if (noViews && InSubqueryResolver.hasInSubquery(plan) == false) {
            listener.onResponse(new ViewResolutionResult(plan, viewQueries, Map.of(), false, IndexViewOrigins.EMPTY));
            return;
        }
        // Note: this returns the uncompacted nested plan. Compaction (UnionAll/BranchPlan
        // rewriting, sibling UnresolvedRelation merging, ViewSubquery unwrapping) now lives in
        // {@link org.elasticsearch.xpack.esql.view.ViewCompaction} and is applied by EsqlSession
        // between view resolution and pre-analysis, so PreAnalyzer extracts the same index
        // patterns that the analyzer's ResolveTable will later look up. Keeping the resolver's
        // output uncompacted is the foundation for CPS lenient field-caps.
        replaceViews(
            plan,
            projectRouting,
            new ViewsScope(wildcardsMatchViews, null, null, stoppedWildcardMatches),
            wildcardsMatchDatasets && federationAvailable,
            parser,
            new LinkedHashSet<>(),
            viewQueries,
            viewSettings,
            indexViewOrigins,
            hasInSubquery,
            0,
            boundaryPreservation,
            planSize,
            listener.delegateFailureAndWrap((l, rewritten) -> {
                stoppedWildcardMatches.forEach((stop, matches) -> {
                    // A view the body is reached through on one path would be circular there, so it is not reported as missed.
                    matches.missed().removeAll(matches.circular());
                    if (matches.missed().isEmpty() == false) {
                        HeaderWarning.addWarning(
                            "{}",
                            ViewQuerySettings.wildcardsStoppedAtViewWarning(
                                QuerySettings.WILDCARDS_MATCH_VIEWS.name(),
                                stop,
                                "view",
                                List.copyOf(matches.missed()),
                                List.copyOf(matches.circular())
                            )
                        );
                    }
                });
                l.onResponse(new ViewResolutionResult(rewritten, viewQueries, viewSettings, hasInSubquery.get(), indexViewOrigins.build()));
            })
        );
    }

    /**
     * The {@code wildcards_match_views} of the scope being resolved: the caller's query or one view body. {@code settingView} is the
     * view whose definition {@code SET} the scope's {@code true}, or {@code null} for the caller's query. {@code stop} says where the
     * enclosing scope's {@code true} stopped, at this body's view; the views the body's wildcards would then have matched are added
     * to {@code stoppedMatches} under it, so the user can be told.
     */
    private record ViewsScope(
        boolean wildcardsMatchViews,
        @Nullable String settingView,
        @Nullable WildcardsStop stop,
        Map<WildcardsStop, StoppedMatches> stoppedMatches
    ) {
        ViewsScope forBody(String viewName, boolean bodyWildcardsMatchViews) {
            boolean stopped = wildcardsMatchViews && bodyWildcardsMatchViews == false;
            return new ViewsScope(
                bodyWildcardsMatchViews,
                bodyWildcardsMatchViews ? viewName : null,
                stopped ? new WildcardsStop(settingView, viewName) : null,
                stoppedMatches
            );
        }
    }

    /**
     * The views a stopped body's wildcards would have matched, not named exactly. {@code circular} are those that enclose the body,
     * the body's own view included: those are not missed rows, but the view definition must exclude them to follow the advice. A
     * view that encloses the body on one of the paths reaching it is only reported as circular.
     */
    private record StoppedMatches(Set<String> missed, Set<String> circular) {
        StoppedMatches() {
            this(new TreeSet<>(), new TreeSet<>());
        }
    }

    private void replaceViews(
        LogicalPlan plan,
        String projectRouting,
        ViewsScope viewsScope,
        boolean resolveDatasets,
        BiFunction<String, String, EsqlStatement> parser,
        LinkedHashSet<String> seenViews,
        Map<String, String> viewQueries,
        Map<String, ViewQuerySettings> viewSettings,
        IndexViewOrigins.Builder indexViewOrigins,
        Holder<Boolean> hasInSubquery,
        int depth,
        ViewBoundaryPreservation boundaryPreservation,
        PlanSize planSize,
        ActionListener<LogicalPlan> listener
    ) {
        LinkedHashSet<String> seenInner = new LinkedHashSet<>(seenViews);
        // Tracks wildcard patterns already resolved within this transformDown traversal to prevent duplicate processing
        HashSet<String> seenWildcards = new HashSet<>();
        // Tracks plans already resolved by view handlers (MergePlan, UnresolvedRelation) to prevent double-processing.
        // Without this, transformDown recurses into the children of resolved plans, causing wildcards
        // in view subqueries to be re-resolved against sibling view names, producing false circular
        // reference errors and deeply nested duplicate resolution.
        Set<LogicalPlan> resolvedPlans = Collections.newSetFromMap(new IdentityHashMap<>());

        plan.transformDown((p, planListener) -> {
            if (resolvedPlans.contains(p)) {
                // This plan was already resolved by a handler — skip it to prevent double-processing.
                planListener.onResponse(p);
                return;
            }
            switch (p) {
                case BranchPlan viewUnion ->
                    // BranchPlan is the result of view resolution, so we skip it.
                    // Plain UnionAll (from user-written subqueries) matches the MergePlan case below
                    // and its children are recursed into with proper seen-set scoping.
                    planListener.onResponse(viewUnion);
                case MergePlan mergePlan -> replaceViewsMergePlan(
                    mergePlan,
                    projectRouting,
                    viewsScope,
                    resolveDatasets,
                    parser,
                    seenInner,
                    viewQueries,
                    viewSettings,
                    indexViewOrigins,
                    hasInSubquery,
                    depth,
                    boundaryPreservation,
                    planSize,
                    planListener.delegateFailureAndWrap((l, result) -> {
                        plan.forEachDown(resolvedPlans::add);
                        result.forEachDown(resolvedPlans::add);
                        l.onResponse(result);
                    })
                );
                case Filter filter -> {
                    LogicalPlan resolved = InSubqueryResolver.resolveInSubqueryInFilter(filter, planSize);
                    if (resolved == filter) {
                        // No InSubquery in this filter — let transformDown process its children normally.
                        planListener.onResponse(filter);
                    } else {
                        // InSubquery rewritten to SemiJoin/AntiJoin/MarkJoin — record it for telemetry, then resolve any view
                        // references introduced in the subquery plans.
                        hasInSubquery.set(true);
                        replaceViews(
                            resolved,
                            projectRouting,
                            viewsScope,
                            resolveDatasets,
                            parser,
                            seenInner,
                            viewQueries,
                            viewSettings,
                            indexViewOrigins,
                            hasInSubquery,
                            depth,
                            boundaryPreservation,
                            planSize,
                            planListener.delegateFailureAndWrap((l, result) -> {
                                result.forEachDown(resolvedPlans::add);
                                l.onResponse(result);
                            })
                        );
                    }
                }
                case Eval eval -> {
                    LogicalPlan resolved = InSubqueryResolver.resolveInSubqueryInEval(eval, planSize);
                    if (resolved == eval) {
                        // No InSubquery in this eval — let transformDown process its children normally.
                        planListener.onResponse(eval);
                    } else {
                        // InSubquery rewritten to MarkJoin — record it for telemetry, then resolve any view
                        // references introduced in the new subquery plans.
                        hasInSubquery.set(true);
                        replaceViews(
                            resolved,
                            projectRouting,
                            viewsScope,
                            resolveDatasets,
                            parser,
                            seenInner,
                            viewQueries,
                            viewSettings,
                            indexViewOrigins,
                            hasInSubquery,
                            depth,
                            boundaryPreservation,
                            planSize,
                            planListener.delegateFailureAndWrap((l, result) -> {
                                result.forEachDown(resolvedPlans::add);
                                l.onResponse(result);
                            })
                        );
                    }
                }
                case Aggregate aggregate -> {
                    LogicalPlan resolved = InSubqueryResolver.resolveInSubqueryInAggregate(aggregate, planSize);
                    if (resolved == aggregate) {
                        // No InSubquery in the aggregate filters — let transformDown process its children normally.
                        planListener.onResponse(aggregate);
                    } else {
                        // InSubquery rewritten to MarkJoin(s) below the aggregate — record it for telemetry, then resolve any view
                        // references introduced in the subquery plans.
                        hasInSubquery.set(true);
                        replaceViews(
                            resolved,
                            projectRouting,
                            viewsScope,
                            resolveDatasets,
                            parser,
                            seenInner,
                            viewQueries,
                            viewSettings,
                            indexViewOrigins,
                            hasInSubquery,
                            depth,
                            boundaryPreservation,
                            planSize,
                            planListener.delegateFailureAndWrap((l, result) -> {
                                result.forEachDown(resolvedPlans::add);
                                l.onResponse(result);
                            })
                        );
                    }
                }
                case BinaryPlan subqueryJoin when subqueryJoin instanceof IndependentSubqueryJoin -> replaceViewsSubqueryJoin(
                    subqueryJoin,
                    projectRouting,
                    viewsScope,
                    resolveDatasets,
                    parser,
                    seenInner,
                    viewQueries,
                    viewSettings,
                    indexViewOrigins,
                    hasInSubquery,
                    depth,
                    boundaryPreservation,
                    planSize,
                    planListener.delegateFailureAndWrap((l, result) -> {
                        result.forEachDown(resolvedPlans::add);
                        l.onResponse(result);
                    })
                );
                case UnresolvedRelation ur -> replaceViewsUnresolvedRelation(
                    ur,
                    projectRouting,
                    viewsScope,
                    resolveDatasets,
                    parser,
                    seenInner,
                    seenWildcards,
                    viewQueries,
                    viewSettings,
                    indexViewOrigins,
                    hasInSubquery,
                    depth,
                    boundaryPreservation,
                    planSize,
                    planListener.delegateFailureAndWrap((l, result) -> {
                        plan.forEachDown(resolvedPlans::add);
                        // Also mark the resolved result subtree so transformDown does not
                        // re-process view-body nodes the UnresolvedRelation was replaced with.
                        result.forEachDown(resolvedPlans::add);
                        l.onResponse(result);
                    })
                );
                case UnresolvedEqlRelation eql -> rejectViewsInEqlTarget(eql, projectRouting, planListener);
                default -> planListener.onResponse(p);
            }
        }, executor, listener);
    }

    private void rejectViewsInEqlTarget(UnresolvedEqlRelation eql, String projectRouting, ActionListener<LogicalPlan> listener) {
        viewsNamedIn(eql.indexPattern().indexPattern().split(","), projectRouting, listener.delegateFailureAndWrap((l, found) -> {
            if (found.isEmpty() == false) {
                String views = found.values().stream().distinct().collect(Collectors.joining(", "));
                throw new VerificationException(
                    List.of(
                        Failure.fail(eql, "Views are not supported in EQL command, found view(s) [{}]; use FROM {} instead", views, views)
                    )
                );
            }
            l.onResponse(eql);
        }));
    }

    /**
     * Which of {@code patterns} name a view exactly, each mapped to that view's name. A pattern is read as view resolution reads
     * one (see {@link #viewExpression}), so {@code v::data} names {@code v}. Only views the user may see are reported: the
     * lookup goes through the same authorization as resolution, so a view the user cannot read is answered as absent, as it is
     * everywhere else. For a caller that must refuse a view it cannot expand. Wildcards are left out, since whether one matches
     * views is the query's choice, and so are exclusions.
     */
    public void viewsNamedIn(String[] patterns, String projectRouting, ActionListener<Map<String, String>> listener) {
        boolean cpsEnabled = crossProjectModeDecider.crossProjectEnabled();
        String[] candidates = Arrays.stream(patterns)
            .map(String::trim)
            .filter(p -> isLocalWildcard(p) == false && (cpsEnabled || RemoteClusterAware.splitIndexName(p).clusterAlias() == null))
            .toArray(String[]::new);
        Map<String, String> named = new LinkedHashMap<>();
        for (String pattern : candidates) {
            String expression = patternIsExclusion(pattern) ? null : viewExpression(pattern);
            if (expression != null) {
                named.put(pattern, expression);
            }
        }
        if (named.isEmpty()) {
            listener.onResponse(Map.of());
            return;
        }
        var req = new EsqlResolveViewAction.Request(REST_MASTER_TIMEOUT_DEFAULT, cpsEnabled, false);
        req.setProjectRouting(projectRouting);
        req.indices(candidates);
        doEsqlResolveViewsRequest(req, listener.map(response -> {
            Set<String> views = Arrays.stream(response.views()).map(View::name).collect(Collectors.toSet());
            Map<String, String> found = new LinkedHashMap<>();
            named.forEach((pattern, view) -> {
                if (views.contains(view)) {
                    found.put(pattern, view);
                }
            });
            return found;
        }));
    }

    private void replaceViewsMergePlan(
        MergePlan mergePlan,
        String projectRouting,
        ViewsScope viewsScope,
        boolean resolveDatasets,
        BiFunction<String, String, EsqlStatement> parser,
        LinkedHashSet<String> seenViews,
        Map<String, String> viewQueries,
        Map<String, ViewQuerySettings> viewSettings,
        IndexViewOrigins.Builder indexViewOrigins,
        Holder<Boolean> hasInSubquery,
        int depth,
        ViewBoundaryPreservation boundaryPreservation,
        PlanSize planSize,
        ActionListener<LogicalPlan> listener
    ) {
        var currentSubplans = mergePlan.children();
        SubscribableListener<List<LogicalPlan>> chain = SubscribableListener.newForked(l -> l.onResponse(null));
        for (int i = 0; i < currentSubplans.size(); i++) {
            var index = i;
            var subplan = currentSubplans.get(i);
            chain = chain.andThen(
                (l, updatedSubplans) -> replaceViews(
                    subplan,
                    projectRouting,
                    viewsScope,
                    resolveDatasets,
                    parser,
                    seenViews,
                    viewQueries,
                    viewSettings,
                    indexViewOrigins,
                    hasInSubquery,
                    depth + 1,
                    boundaryPreservation,
                    planSize,
                    l.delegateFailureAndWrap((subListener, newPlan) -> {
                        if (newPlan.equals(subplan) == false) {
                            var updatedSubplansInner = updatedSubplans;
                            if (updatedSubplansInner == null) {
                                updatedSubplansInner = new ArrayList<>(currentSubplans);
                            }
                            updatedSubplansInner.set(index, newPlan);
                            subListener.onResponse(updatedSubplansInner);
                        } else {
                            subListener.onResponse(updatedSubplans);
                        }
                    })
                )
            );
        }
        chain.andThenApply(updatedSubplans -> {
            if (updatedSubplans != null) {
                return mergePlan.replaceSubPlans(updatedSubplans);
            }
            return (LogicalPlan) mergePlan;
        }).addListener(listener);
    }

    private void replaceViewsSubqueryJoin(
        BinaryPlan subqueryJoin,
        String projectRouting,
        ViewsScope viewsScope,
        boolean resolveDatasets,
        BiFunction<String, String, EsqlStatement> parser,
        LinkedHashSet<String> seenViews,
        Map<String, String> viewQueries,
        Map<String, ViewQuerySettings> viewSettings,
        IndexViewOrigins.Builder indexViewOrigins,
        Holder<Boolean> hasInSubquery,
        int depth,
        ViewBoundaryPreservation boundaryPreservation,
        PlanSize planSize,
        ActionListener<LogicalPlan> listener
    ) {
        LogicalPlan origLeft = subqueryJoin.left();
        LogicalPlan origRight = subqueryJoin.right();
        SubscribableListener<LogicalPlan> leftChain = SubscribableListener.newForked(
            l -> replaceViews(
                origLeft,
                projectRouting,
                viewsScope,
                resolveDatasets,
                parser,
                seenViews,
                viewQueries,
                viewSettings,
                indexViewOrigins,
                hasInSubquery,
                depth + 1,
                boundaryPreservation,
                planSize,
                l.delegateFailureAndWrap((sl, newLeft) -> {
                    if (newLeft instanceof Subquery sq && sq.child() instanceof ViewSubquery named) {
                        newLeft = named;
                    }
                    sl.onResponse(newLeft);
                })
            )
        );
        leftChain.<LogicalPlan>andThen(
            (l, newLeft) -> replaceViews(
                origRight,
                projectRouting,
                viewsScope,
                resolveDatasets,
                parser,
                seenViews,
                viewQueries,
                viewSettings,
                indexViewOrigins,
                hasInSubquery,
                depth + 1,
                boundaryPreservation,
                planSize,
                l.delegateFailureAndWrap((sl, newRight) -> {
                    if (newRight instanceof Subquery sq && sq.child() instanceof ViewSubquery named) {
                        newRight = named;
                    }
                    if (newLeft.equals(origLeft) == false || newRight.equals(origRight) == false) {
                        sl.onResponse(subqueryJoin.replaceChildren(newLeft, newRight));
                    } else {
                        sl.onResponse(subqueryJoin);
                    }
                })
            )
        ).addListener(listener);
    }

    private void replaceViewsUnresolvedRelation(
        UnresolvedRelation unresolvedRelation,
        String projectRouting,
        ViewsScope viewsScope,
        boolean resolveDatasets,
        BiFunction<String, String, EsqlStatement> parser,
        LinkedHashSet<String> seenViews,
        HashSet<String> seenWildcards,
        Map<String, String> viewQueries,
        Map<String, ViewQuerySettings> viewSettings,
        IndexViewOrigins.Builder indexViewOrigins,
        Holder<Boolean> hasInSubquery,
        int depth,
        ViewBoundaryPreservation boundaryPreservation,
        PlanSize planSize,
        ActionListener<LogicalPlan> relationListener
    ) {
        indexViewOrigins.record(unresolvedRelation.indexPattern().indexPattern(), seenViews);
        // Avoid re-resolving wildcards preserved for non-view matches in subsequent transformDown visits.
        var patterns = Arrays.stream(unresolvedRelation.indexPattern().indexPattern().split(","))
            .filter(pattern -> Regex.isSimpleMatchPattern(pattern) == false || seenWildcards.contains(pattern) == false)
            .toArray(String[]::new);
        if (patterns.length == 0) {
            // All patterns are wildcards already resolved in this scope. Returning without a
            // request is a no-op AND avoids the security layer's empty-indices → "_all"
            // normalization, which would otherwise re-expand to the full cluster lookup and
            // leak "_all" as a literal pattern into downstream merge/concat code.
            relationListener.onResponse(unresolvedRelation);
            return;
        }
        for (String pattern : patterns) {
            if (Regex.isSimpleMatchPattern(pattern)) {
                seenWildcards.add(pattern);
            }
        }
        // TS never expands wildcard-matched views, so the view's setting changes nothing there.
        ActionListener<LogicalPlan> listener = viewsScope.stop() != null
            && unresolvedRelation.indexMode() != IndexMode.TIME_SERIES
            && wildcardCouldMatchUnnamedView(patterns)
                ? reportStoppedWildcardMatches(patterns, projectRouting, resolveDatasets, seenViews, viewsScope, relationListener)
                : relationListener;

        // When wildcards_match_views is off, only patterns with a concrete index expression (no wildcard in the local part)
        // reach the resolver. A cluster-alias wildcard like `*:my-data` is still concrete from the view-matching
        // perspective — the `*` is a project selector, not an index pattern wildcard — so we split off the cluster
        // alias before checking for wildcard characters.
        String[] viewPatterns = viewsScope.wildcardsMatchViews()
            ? patterns
            : Arrays.stream(patterns)
                .filter(p -> Regex.isSimpleMatchPattern(RemoteClusterAware.splitIndexName(p).indexExpression()) == false)
                .toArray(String[]::new);
        if (viewPatterns.length == 0) {
            listener.onResponse(unresolvedRelation);
            return;
        }

        // ViewShadowRelation siblings are only emitted in CPS mode — they exist solely to drive a
        // per-level lenient field-caps lookup against linked projects. In
        // non-CPS mode the shadow has no consumer, so we skip the bookkeeping entirely; the rest of
        // the resolver behaves as if shadows are simply not part of the tree.
        boolean cpsEnabled = crossProjectModeDecider.crossProjectEnabled();
        String[] urPatterns = unresolvedRelation.indexPattern().indexPattern().split(",");

        var req = new EsqlResolveViewAction.Request(REST_MASTER_TIMEOUT_DEFAULT, cpsEnabled, resolveDatasets);
        req.setProjectRouting(projectRouting);
        req.indices(viewPatterns);

        doEsqlResolveViewsRequest(req, listener.delegateFailureAndWrap((l1, response) -> {
            if (response.views().length == 0) {
                listener.onResponse(
                    crossProjectModeDecider.crossProjectEnabled()
                        ? unresolvedRelation
                        : stripValidConcreteViewExclusions(unresolvedRelation, patterns)
                );
                return;
            }

            // Views are a stored subquery, and TS command already rejects explicit subqueries
            // (see LogicalPlanBuilder#visitRelation) because time-series semantics (_tsid,
            // bucketing, etc.) assume every row comes directly from a time-series index. A view's
            // output never satisfies that, so reject concrete view names in TS commands.
            // Wildcard patterns are allowed: field-caps carries an _index_mode:time_series filter
            // that naturally excludes views (which are not real indices), so we return the relation
            // unchanged and let field-caps handle it.
            if (unresolvedRelation.indexMode() == IndexMode.TIME_SERIES) {
                Set<String> patternSet = new HashSet<>(Arrays.asList(patterns));
                String concreteViewNames = Arrays.stream(response.views())
                    .map(View::name)
                    .filter(patternSet::contains)
                    .collect(Collectors.joining(", "));
                if (concreteViewNames.isEmpty() == false) {
                    throw new VerificationException("Views are not supported in TS command, found view(s) [{}]", concreteViewNames);
                }
                // Only wildcard-matched views reached here; skip expansion and return unchanged.
                listener.onResponse(unresolvedRelation);
                return;
            }

            final HashMap<String, ViewPlan> resolvedViews = new HashMap<>();
            final HashMap<String, ViewShadowRelation> viewShadows = new HashMap<>();
            final LinkedHashSet<String> ancestorViews = new LinkedHashSet<>(seenViews);
            SubscribableListener<Void> chain = SubscribableListener.newForked(l2 -> l2.onResponse(null));
            for (var view : response.views()) {
                chain = chain.andThen(l2 -> {
                    // Make sure we don't block sibling branches from containing the same views
                    LinkedHashSet<String> branchSeenViews = new LinkedHashSet<>(ancestorViews);
                    validateViewReferenceAndMarkSeen(view.name(), branchSeenViews);
                    if (cpsEnabled) {
                        // find pattern referencing current view
                        var patternPosition = findMatchingPattern(view.name(), urPatterns, response);
                        assert patternPosition >= 0 : "Pattern must be found";
                        // cluster alias : index pattern
                        var clusterAndPattern = RemoteClusterAware.splitIndexName(urPatterns[patternPosition]);
                        var isConcreteExpression = clusterAndPattern.indexExpression().contains("*") == false;
                        if (isConcreteExpression) {
                            var isFlat = clusterAndPattern.clusterAlias() == null;
                            var isRequiredOnEveryProject = clusterAndPattern.clusterAlias() != null
                                && clusterAndPattern.clusterAlias().contains("*");
                            if (isFlat) {
                                var pattern = new ArrayList<String>();
                                pattern.add(view.name());
                                pattern.addAll(collectExclusionsAfterPosition(patternPosition, urPatterns));
                                viewShadows.putIfAbsent(
                                    view.name(),
                                    new ViewShadowRelation(
                                        unresolvedRelation.source(),
                                        view.name(),
                                        LinkedIndexPattern.Kind.OPTIONAL,
                                        String.join(",", pattern)
                                    )
                                );
                            } else if (isRequiredOnEveryProject) {
                                var pattern = new ArrayList<String>();
                                pattern.add(urPatterns[patternPosition]);
                                pattern.add("-_origin:*");
                                pattern.addAll(collectExclusionsAfterPosition(patternPosition, urPatterns));
                                viewShadows.putIfAbsent(
                                    view.name(),
                                    new ViewShadowRelation(
                                        unresolvedRelation.source(),
                                        view.name(),
                                        LinkedIndexPattern.Kind.REQUIRED,
                                        String.join(",", pattern)
                                    )
                                );
                            }
                        }
                    }
                    LogicalPlan body = resolve(
                        view,
                        parser,
                        viewQueries,
                        viewSettings,
                        MetadataAttribute.requestsRelationColumn(unresolvedRelation.metadataFields())
                            || boundaryPreservation.keepsPassThroughIdentity()
                    );
                    planSize.add(body);
                    // The view's own SET statements govern its body — the caller's never do. The SET's scope ends at
                    // the view boundary: a caller's setting must not change which sources a stored view definition
                    // resolves to (a wildcard inside the body could otherwise expand to views or datasets its author
                    // never referenced, and a materialized view would have baked its source list in). A definition
                    // without SETs resolves its body at the cluster defaults, like a query without SETs.
                    ViewQuerySettings bodySettings = viewSettings.getOrDefault(view.name(), ViewQuerySettings.DEFAULTS);
                    replaceViews(
                        body,
                        projectRouting,
                        viewsScope.forBody(view.name(), bodySettings.wildcardsMatchViews()),
                        bodySettings.wildcardsMatchDatasets() && federationAvailable,
                        parser,
                        branchSeenViews,
                        viewQueries,
                        viewSettings,
                        indexViewOrigins,
                        hasInSubquery,
                        depth + 1,
                        // The request filter applies to this view's output, not to the outputs of views nested inside
                        // its definition — those are an implementation detail of this view, so the caller's
                        // boundary-preservation level never propagates in here. The body's own settings can still
                        // demand nested view identity: when this view's SETs re-enable a boundary-scoped setting for
                        // its body, the nested views inside it are boundaries for that setting, exactly as views are
                        // for the caller's query.
                        bodySettings.requiresViewIdentity() ? ViewBoundaryPreservation.KEEP_VIEW_IDENTITY : ViewBoundaryPreservation.NONE,
                        planSize,
                        l2.delegateFailureAndWrap((l3, fullyResolved) -> {
                            PlanJsonLog.debug(PlanJsonLog.Stage.RESOLVED, view.name(), fullyResolved);
                            ViewPlan viewPlan = new ViewPlan(view.name(), fullyResolved);
                            resolvedViews.put(view.name(), viewPlan);
                            l3.onResponse(null);
                        })
                    );
                });
            }
            chain.andThenApply(ignored -> {
                List<ViewPlan> subqueries = buildOrderedSubqueries(
                    unresolvedRelation,
                    response,
                    resolvedViews,
                    patterns,
                    viewsScope.wildcardsMatchViews()
                );
                if (cpsEnabled) {
                    // Append the per-resolved-view ViewShadowRelations as additional siblings at
                    // this same level. They live under suffixed names so they don't collide with
                    // the strict ViewPlan keys when the LinkedHashMap is built downstream.
                    for (var view : response.views()) {
                        ViewShadowRelation shadow = viewShadows.get(view.name());
                        if (shadow != null) {
                            subqueries.add(new ViewPlan(view.name() + "#shadow", shadow));
                        }
                    }
                }
                // Short-circuit: a single subquery with no filter boundary needed can be
                // returned directly without building a BranchPlan wrapper. When view branches
                // must be kept we go through buildPlanFromBranches so that the single entry is
                // properly tracked in viewBranchKeys and wrapped in a BranchPlan for
                // ViewRequestFilterRewriter to find.
                //
                // A view whose body already branches (a subquery in its definition, which the parser turns into a
                // UnionAll — note that a multi-pattern `FROM a, b` is a single relation, not a branch) gets a wrapper
                // too: a plain UnionAll nested under the BranchPlan boundary verifies and executes like any other
                // nested subquery, and the wrapper is what lets the request filter apply to the view's *output* while
                // the boundary marking blocks the raw DSL from the leaves inside. See ViewRequestFilterIT for the shape.
                ViewBoundaryPreservation effectivePreservation = effectivePreservation(boundaryPreservation, subqueries, viewSettings);
                if (subqueries.size() == 1 && effectivePreservation.keepsViewBranches() == false) {
                    return subqueries.getFirst().plan();
                }
                return buildPlanFromBranches(unresolvedRelation, subqueries, depth, effectivePreservation);
            }).addListener(listener);
        }));
    }

    /** A positive pattern whose local index expression is a wildcard, and so matches views only under wildcards_match_views. */
    private static boolean isLocalWildcard(String pattern) {
        return patternIsExclusion(pattern) == false
            && Regex.isSimpleMatchPattern(RemoteClusterAware.splitIndexName(pattern).indexExpression());
    }

    /**
     * Whether a local wildcard in {@code patterns} matches a view they do not name exactly. The lookup in
     * {@link #reportStoppedWildcardMatches} only returns this project's views, so when none could match it is skipped.
     */
    private boolean wildcardCouldMatchUnnamedView(String[] patterns) {
        Set<String> named = exactNames(patterns);
        Set<String> viewNames = getMetadata().views().keySet();
        for (String pattern : patterns) {
            if (isLocalWildcard(pattern) == false) {
                continue;
            }
            String expression = viewExpression(RemoteClusterAware.splitIndexName(pattern).indexExpression());
            if (expression == null) {
                continue;
            }
            for (String view : viewNames) {
                if (named.contains(view) == false && Regex.simpleMatch(expression, view)) {
                    return true;
                }
            }
        }
        return false;
    }

    /** The views {@code patterns} name exactly, as view resolution reads them; see {@link #viewExpression}. */
    private static Set<String> exactNames(String[] patterns) {
        Set<String> named = new HashSet<>(patterns.length);
        for (String pattern : patterns) {
            String expression = viewExpression(pattern);
            if (expression != null) {
                named.add(expression);
            }
        }
        return named;
    }

    /**
     * {@code pattern} as view resolution matches it against view names: a {@code ::data} selector reads the view itself, so it is
     * removed, and date math is evaluated, so a view named through date math counts as named. {@code null} for a {@code ::failures}
     * selector, which reads no view.
     */
    @Nullable
    private static String viewExpression(String pattern) {
        Tuple<String, String> split = IndexNameExpressionResolver.splitSelectorExpression(pattern);
        if (split.v2() != null && IndexComponentSelector.DATA.getKey().equals(split.v2()) == false) {
            return null;
        }
        return IndexNameExpressionResolver.resolveDateMathExpression(split.v1());
    }

    /**
     * Once {@code listener}'s relation is resolved, asks which views {@code patterns} would match were wildcards allowed to
     * match views, and records those not named exactly under {@code scope}'s stop. The request goes through the same
     * authorization as resolution, so only views the user may see are reported. Views enclosing this body are recorded apart:
     * matching one would be a circular reference rather than a wider result. A failed lookup only loses the warning.
     */
    private ActionListener<LogicalPlan> reportStoppedWildcardMatches(
        String[] patterns,
        String projectRouting,
        boolean resolveDatasets,
        Set<String> enclosingViews,
        ViewsScope scope,
        ActionListener<LogicalPlan> listener
    ) {
        return listener.delegateFailureAndWrap((l, resolved) -> {
            var req = new EsqlResolveViewAction.Request(
                REST_MASTER_TIMEOUT_DEFAULT,
                crossProjectModeDecider.crossProjectEnabled(),
                resolveDatasets
            );
            req.setProjectRouting(projectRouting);
            req.indices(patterns);
            Set<String> named = exactNames(patterns);
            doEsqlResolveViewsRequest(req, ActionListener.wrap(response -> {
                for (View view : response.views()) {
                    if (named.contains(view.name()) == false) {
                        StoppedMatches matches = scope.stoppedMatches().computeIfAbsent(scope.stop(), k -> new StoppedMatches());
                        (enclosingViews.contains(view.name()) ? matches.circular() : matches.missed()).add(view.name());
                    }
                }
                l.onResponse(resolved);
            }, e -> {
                log.debug(() -> Strings.format("could not look up views matched by wildcards in view [%s]", scope.stop().viewName()), e);
                l.onResponse(resolved);
            }));
        });
    }

    /**
     * Finds a position of the pattern that resolved to the given view.
     */
    private static int findMatchingPattern(String viewName, String[] patterns, EsqlResolveViewAction.Response response) {
        for (int p = 0; p < patterns.length; p++) {
            String pattern = patterns[p];
            for (var expression : response.getResolvedIndexExpressions().expressions()) {
                // find resolved expression for the current pattern that resolves to the given view name
                if (Objects.equals(pattern, expression.original()) && expression.localExpressions().indices().contains(viewName)) {
                    return p;
                }
            }
        }
        return -1;
    }

    private static List<String> collectExclusionsAfterPosition(int position, String[] patterns) {
        var exclusions = new ArrayList<String>();
        for (int p = position + 1; p < patterns.length; p++) {
            String pattern = patterns[p];
            if (patternIsExclusion(pattern)) {
                exclusions.add(pattern);
            }
        }
        return exclusions;
    }

    /**
     * Builds an ordered list of subqueries by iterating the resolved index expressions in order.
     * Each expression is classified as either a view (added as a ViewPlan) or a concrete index
     * (accumulated into a single UnresolvedRelation).
     */
    private List<ViewPlan> buildOrderedSubqueries(
        UnresolvedRelation unresolvedRelation,
        EsqlResolveViewAction.Response response,
        HashMap<String, ViewPlan> resolvedViews,
        String[] originalPatterns,
        boolean wildcardsMatchViews
    ) {
        List<ViewPlan> result = new ArrayList<>();
        HashSet<String> addedViews = new HashSet<>();
        // Positive patterns that must remain in the unresolved UnresolvedRelation because they contribute non-view
        // resources or were not visible / unauthorized. We collect them here during the first pass
        // but emit them into unresolvedPatterns in original-query order during the second pass,
        // so exclusion patterns stay at their original positions — reordering them changes the
        // semantics of {@link IndexAbstractionResolver}, which applies exclusions against state
        // accumulated so far.
        HashSet<String> patternsNeedingUnresolved = new HashSet<>();
        int unresolvedInsertPos = -1;

        for (var expr : response.getResolvedIndexExpressions().expressions()) {
            var localResult = expr.localExpressions().localIndexResolutionResult();

            // Unauthorized or not visible resources pass through to field caps
            if (localResult == ResolvedIndexExpression.LocalIndexResolutionResult.CONCRETE_RESOURCE_NOT_VISIBLE
                || localResult == ResolvedIndexExpression.LocalIndexResolutionResult.CONCRETE_RESOURCE_UNAUTHORIZED) {
                if (unresolvedInsertPos < 0) {
                    unresolvedInsertPos = result.size();
                }
                patternsNeedingUnresolved.add(expr.original());
                continue;
            }

            // Classify each resolved index as view or non-view
            boolean hasNonView = false;
            List<ViewPlan> exprViews = new ArrayList<>();
            for (String index : expr.localExpressions().indices()) {
                ViewPlan vp = resolvedViews.get(index);
                if (vp != null) {
                    if (addedViews.add(index)) {
                        exprViews.add(vp);
                    }
                } else {
                    hasNonView = true;
                }
            }

            // Add view plans first, then record unresolved position so that resolved view
            // indexes precede the original wildcard pattern in the final merged result.
            // Sort so simple UnresolvedRelation plans come before complex plans — this ensures deterministic
            // ordering regardless of HashSet iteration order in the expression's indices.
            exprViews.sort((a, b) -> {
                boolean aSimple = a.plan() instanceof UnresolvedRelation;
                boolean bSimple = b.plan() instanceof UnresolvedRelation;
                return Boolean.compare(bSimple, aSimple);
            });
            result.addAll(exprViews);

            // Non-view indices or CPS index expression wildcards pass through as unresolved
            var localIndexExpression = RemoteClusterAware.splitIndexName(expr.original()).indexExpression();
            if (hasNonView || (crossProjectModeDecider.crossProjectEnabled() && Regex.isSimpleMatchPattern(localIndexExpression))) {
                if (unresolvedInsertPos < 0) {
                    unresolvedInsertPos = result.size();
                }
                patternsNeedingUnresolved.add(expr.original());
            }
        }

        // When wildcards_match_views=false, wildcard patterns are excluded from the resolver request
        // so they never appear in the response. Re-add them here so they reach field-caps.
        if (wildcardsMatchViews == false) {
            for (String pattern : originalPatterns) {
                if (patternIsExclusion(pattern) == false
                    && Regex.isSimpleMatchPattern(RemoteClusterAware.splitIndexName(pattern).indexExpression())) {
                    if (unresolvedInsertPos < 0) {
                        unresolvedInsertPos = result.size();
                    }
                    patternsNeedingUnresolved.add(pattern);
                }
            }
        }

        // Second pass: build unresolvedPatterns from originalPatterns in original order, keeping
        // positive patterns flagged above and exclusions that don't target concrete views.
        List<String> unresolvedPatterns = new ArrayList<>();
        var viewNames = getMetadata().views();
        for (String pattern : originalPatterns) {
            if (patternIsExclusion(pattern)) {
                if (isConcreteViewExclusion(pattern, viewNames::containsKey) == false) {
                    unresolvedPatterns.add(pattern);
                }
            } else if (patternsNeedingUnresolved.contains(pattern)) {
                unresolvedPatterns.add(pattern);
            }
        }

        // Only emit the UnresolvedRelation plan if it would contribute at least one positive pattern.
        // An UnresolvedRelation with only exclusions has no positive basis to match against and
        // would be a semantically empty input — preserve prior behavior of omitting it in that case.
        if (patternsNeedingUnresolved.isEmpty() == false) {
            result.add(unresolvedInsertPos, createUnresolvedRelationPlan(unresolvedRelation, unresolvedPatterns));
        }

        return result;
    }

    private void validateViewReferenceAndMarkSeen(String viewName, LinkedHashSet<String> seenViews) {
        if (seenViews.add(viewName) == false) {
            throw new VerificationException("circular view reference '" + viewName + "': " + String.join(" -> ", seenViews));
        }
        if (seenViews.size() > this.maxViewDepth) {
            throw new VerificationException(
                "The maximum allowed view depth of " + this.maxViewDepth + " has been exceeded: " + String.join(" -> ", seenViews)
            );
        }
    }

    /**
     * Checks whether a pattern is a <em>local</em> exclusion targeting a concrete (non-wildcard)
     * view name — e.g. {@code -my_view}. Cluster-prefixed forms ({@code cluster:-my_view},
     * {@code *:-my_view}) and cluster-level exclusions ({@code -cluster:*}) do not target a
     * local concrete view name and are excluded here, even though they pass
     * {@link #patternIsExclusion}. View names cannot contain {@code :} (validated at create
     * time), so a colon in {@code pattern} indicates a cluster scope rather than a view target.
     */
    private static boolean isConcreteViewExclusion(String pattern, Predicate<String> viewExistsPredicate) {
        if (pattern.startsWith("-") == false || pattern.contains(":")) {
            return false;
        }
        String target = pattern.substring(1);
        return Regex.isSimpleMatchPattern(target) == false && viewExistsPredicate.test(target);
    }

    /**
     * True iff {@code pattern} is any field-caps exclusion form:
     * <ul>
     *   <li>{@code -name} — local exclusion;</li>
     *   <li>{@code cluster:-name} / {@code *:-name} — cluster-prefixed exclusion (the local
     *       part starts with {@code -});</li>
     *   <li>{@code -cluster:*} — cluster-level exclusion (whole cluster removed).</li>
     * </ul>
     * The cluster-prefixed forms in particular are essential for view-shadow exclusion
     * propagation: a query like {@code FROM my_view, cluster:-my_view} must attach
     * {@code cluster:-my_view} to {@code my_view}'s shadow so the lenient field-caps target
     * mirrors the local exclusion scope. Detecting only the {@code -name} form would silently
     * drop the cluster scope and the lenient lookup would erroneously include the excluded
     * remote.
     */
    private static boolean patternIsExclusion(String pattern) {
        if (pattern.startsWith("-")) {
            return true;
        }
        var split = RemoteClusterAware.splitIndexName(pattern);
        return split.clusterAlias() != null && split.indexExpression().startsWith("-");
    }

    /**
     * Returns a copy of the unresolved relation with concrete view exclusions — and their paired
     * positive view inclusions — removed from its pattern.
     * <p>
     * Used in the early return path when no views were resolved, to prevent view-related tokens
     * from reaching field caps or the data-node search-shards layer where they would fail.
     * <p>
     * When a pattern list contains both a positive view inclusion ({@code view-name}) and a
     * concrete exclusion ({@code -view-name}) or a wildcard exclusion ({@code -view-*}) that
     * covers that view, the view was effectively included-then-excluded. The concrete exclusion
     * is harmless to remove (it targets only a view, invisible to field caps). The positive
     * inclusion, however, is dangerous: if left in the pattern it leaks the literal view name
     * into {@code EsRelation#originalIndices}, and the data-node search-shards request later
     * fails with {@code IndexNotFoundException("no such index [view-name]")} because the
     * strict search-shards options ({@code resolveViews=false, ignoreUnavailable=false}) cannot
     * resolve a view name as a concrete index.
     * <p>
     * Fix: first identify every view name that is excluded by any local exclusion pattern
     * (concrete or wildcard), then strip both the concrete exclusions and the paired positive
     * view-name inclusions. Wildcard exclusions that are not concrete view exclusions are
     * preserved because they may also match ordinary concrete indices.
     */
    private UnresolvedRelation stripValidConcreteViewExclusions(UnresolvedRelation ur, String[] patterns) {
        var viewNames = getMetadata().views();

        // Collect view names cancelled by any local (non-cluster-scoped) exclusion pattern.
        Set<String> excludedViewNames = new HashSet<>();
        for (String pattern : patterns) {
            if (patternIsExclusion(pattern) && pattern.contains(":") == false) {
                String target = pattern.substring(1);
                for (String viewName : viewNames.keySet()) {
                    if (Regex.simpleMatch(target, viewName)) {
                        excludedViewNames.add(viewName);
                    }
                }
            }
        }

        var filtered = Arrays.stream(patterns).filter(p -> {
            // Remove concrete view exclusions (-viewname where viewname is a known view)
            if (isConcreteViewExclusion(p, viewNames::containsKey)) {
                return false;
            }
            // Remove positive view-name inclusions cancelled by any exclusion in the pattern list
            if (patternIsExclusion(p) == false && viewNames.containsKey(p) && excludedViewNames.contains(p)) {
                return false;
            }
            return true;
        }).toArray(String[]::new);
        if (filtered.length == patterns.length) {
            return ur;
        }
        return new UnresolvedRelation(
            ur.source(),
            new IndexPattern(ur.indexPattern().source(), String.join(",", filtered)),
            ur.frozen(),
            ur.metadataFields(),
            ur.indexMode(),
            ur.unresolvedMessage()
        );
    }

    private ViewPlan createUnresolvedRelationPlan(UnresolvedRelation ur, List<String> unresolvedPatterns) {
        return new ViewPlan(
            null,
            new UnresolvedRelation(
                ur.source(),
                new IndexPattern(ur.indexPattern().source(), String.join(",", unresolvedPatterns)),
                ur.frozen(),
                ur.metadataFields(),
                ur.indexMode(),
                ur.unresolvedMessage()
            )
        );
    }

    // Visible for testing
    protected void doEsqlResolveViewsRequest(
        EsqlResolveViewAction.Request request,
        ActionListener<EsqlResolveViewAction.Response> listener
    ) {
        // Metered inside the fork, so planning CPU is measured on the SEARCH thread, not the transport thread.
        client.execute(
            EsqlResolveViewAction.TYPE,
            request,
            new ThreadedActionListener<>(executor, PlanningCpuTracker.inheritMeteredCpu(listener))
        );
    }

    protected record OriginViewsResolution(boolean resolveLocalViews, @Nullable String originProjectAlias) {}

    record ViewPlan(String name, LogicalPlan plan) {}

    /**
     * The preservation level for one resolved relation: the caller's level, raised to
     * {@link ViewBoundaryPreservation#KEEP_VIEW_IDENTITY} when any of these views' own definition {@code SET} a
     * boundary-scoped setting. A lone view would otherwise collapse, and {@code ResolveUnmapped} and the dataset
     * rewrite could no longer tell that view's body from the caller's query.
     */
    private static ViewBoundaryPreservation effectivePreservation(
        ViewBoundaryPreservation boundaryPreservation,
        List<ViewPlan> subqueries,
        Map<String, ViewQuerySettings> viewSettings
    ) {
        if (boundaryPreservation.keepsPassThroughIdentity()) {
            return boundaryPreservation;
        }
        for (ViewPlan viewPlan : subqueries) {
            ViewQuerySettings settings = viewSettings.get(viewPlan.name);
            if (settings != null && settings.requiresViewIdentity()) {
                return ViewBoundaryPreservation.KEEP_VIEW_IDENTITY;
            }
        }
        return boundaryPreservation;
    }

    private LogicalPlan buildPlanFromBranches(
        UnresolvedRelation ur,
        List<ViewPlan> subqueries,
        int depth,
        ViewBoundaryPreservation boundaryPreservation
    ) {
        // Pass 1: Build all branches as named entries.
        LinkedHashMap<String, LogicalPlan> plans = new LinkedHashMap<>();
        // Track which keys are actual resolved view branches. This is the structural truth — "this
        // branch came from a view" — and is recorded regardless of whether a request filter exists.
        // ViewRequestFilterRewriter uses it to locate view output boundaries, Mapper uses it to
        // suppress Lucene pushdown on those branches, and ViewRequestFilterRewriter's
        // not-applied warning uses it to name the affected views even when the feature is off.
        // Whether a boundary must survive compaction is a separate decision, made from
        // boundaryPreservation below.
        // Bare UnresolvedRelation branches are never view branches: a pass-through view is
        // indistinguishable from its source index, so filtering the index and filtering the view's
        // output are the same operation. ViewShadowRelation branches are removed by ViewCompaction.
        LinkedHashMap<String, BranchIdentity> identities = new LinkedHashMap<>();
        for (ViewPlan vp : subqueries) {
            String key = makeUniqueKey(plans, vp.name);
            if (vp.plan instanceof ViewSubquery ns) {
                assertNamesMatch("Unexpected subquery name mismatch", ns.name(), vp.name);
                plans.put(key, ns);
                // Identity carries the real view name; the key may be uniquified (e.g. "meow~2") and is just a label.
                identities.put(key, BranchIdentity.view(vp.name));
            } else if (vp.plan instanceof UnresolvedRelation urp && urp.indexMode() == IndexMode.STANDARD) {
                plans.put(key, urp);
                // Bare UnresolvedRelation branch: either a pass-through view or a plain index/alias
                // ref from the user's query. Neither is a view branch — see the note above.
                identities.put(key, BranchIdentity.INDEX);
            } else if (vp.plan instanceof ViewShadowRelation) {
                // Leave ViewShadowRelation bare — ViewCompaction's strip recognises it by
                // type and removes it directly. Wrapping in ViewSubquery would hide it from the
                // strip and keep its name out of the dropped-entries' keyspace.
                plans.put(key, vp.plan);
                identities.put(key, BranchIdentity.INDEX);
            } else {
                plans.put(key, new ViewSubquery(ur.source(), vp.plan, key));
                identities.put(key, BranchIdentity.view(vp.name));
            }
        }

        // Pass 2: Try to merge bare UnresolvedRelations that don't share index patterns. Most of the
        // compaction work has moved to the {@link ViewCompaction} analyzer rule, but a per-level merge
        // here keeps the resolved plan compact: a wide branching level (e.g. {@code FROM v1, v2, ... v9}
        // of compactable views) folds into a single {@link UnresolvedRelation} entry rather than a
        // BranchPlan that would later trip {@link MergePlan} limit at logical verification.
        mergeCompatibleUnresolvedRelations(plans, buildAliasResolver());
        // Drop identities of entries the bare-UR merge eliminated.
        identities.keySet().retainAll(plans.keySet());

        // A single entry normally collapses to its child — the BranchPlan wrapper carries no
        // information when there is nothing to union. The one exception is a lone view branch while a
        // request filter is in play: the wrapper is the only marker ViewRequestFilterRewriter has for
        // the view's output boundary, and without it the raw DSL filter would instead be pushed into
        // the view's source scan (integrateEsFilterIntoFragment), applying it below any STATS/EVAL the
        // view performs. Both conditions are required: no filter means collapse as before, and a lone
        // pass-through (bare-UR) branch is not a view branch so it collapses even with a filter.
        boolean mustPreserveBoundary = boundaryPreservation.keepsViewBranches()
            && identities.values().stream().anyMatch(BranchIdentity::isView);
        if (plans.size() == 1 && mustPreserveBoundary == false) {
            return plans.values().iterator().next();
        }
        traceUnionAllBranches(depth, plans);
        return new BranchPlan(ur.source(), plans, identities, List.of());
    }

    /**
     * Builds a function that maps a local, non-wildcard index or alias name to the set of concrete
     * index names it backs. Concrete indices map to a singleton containing themselves; aliases map to
     * the set of their backing indices. Returns {@code null} when project metadata is unavailable
     * (NOOP resolver mode), in which case alias-aware merge checking is skipped.
     */
    @Nullable
    private Function<String, Set<String>> buildAliasResolver() {
        ProjectMetadata projectMetadata = getCurrentProjectMetadata();
        if (projectMetadata == null) {
            return null;
        }
        Map<String, IndexAbstraction> indicesLookup = projectMetadata.getIndicesLookup();
        return name -> {
            IndexAbstraction abstraction = indicesLookup.get(name);
            if (abstraction == null || abstraction.getType() != IndexAbstraction.Type.ALIAS) {
                return Set.of(name);
            }
            Set<String> backingIndices = abstraction.getIndices().stream().map(Index::getName).collect(Collectors.toSet());
            return backingIndices.isEmpty() ? Set.of(name) : backingIndices;
        };
    }

    /**
     * Merges bare UnresolvedRelation entries that don't share index patterns into a single entry.
     * Those that cannot be merged are wrapped in ViewSubquery nodes to preserve data duplication
     * semantics. The full broader-scope compaction lives in {@link ViewCompaction}; this is the
     * per-level merge that keeps the resolved tree small enough to pass {@link MergePlan} limit
     * at logical verification.
     */
    private static void mergeCompatibleUnresolvedRelations(
        LinkedHashMap<String, LogicalPlan> plans,
        @Nullable Function<String, Set<String>> aliasResolver
    ) {
        List<String> urKeys = new ArrayList<>();
        for (Map.Entry<String, LogicalPlan> entry : plans.entrySet()) {
            if (entry.getValue() instanceof UnresolvedRelation ur && ur.indexMode() == IndexMode.STANDARD) {
                urKeys.add(entry.getKey());
            }
        }
        if (urKeys.size() <= 1) {
            return;
        }

        String firstKey = urKeys.getFirst();
        UnresolvedRelation merged = (UnresolvedRelation) plans.get(firstKey);

        for (int i = 1; i < urKeys.size(); i++) {
            String key = urKeys.get(i);
            UnresolvedRelation ur = (UnresolvedRelation) plans.get(key);
            UnresolvedRelation result = mergeIfPossible(merged, ur, aliasResolver);
            if (result != null) {
                merged = result;
                plans.remove(key);
            } else {
                // Cannot merge — wrap in ViewSubquery to preserve independence
                plans.put(key, new ViewSubquery(ur.source(), ur, key));
            }
        }
        plans.put(firstKey, merged);
    }

    private static UnresolvedRelation mergeIfPossible(
        UnresolvedRelation main,
        UnresolvedRelation other,
        @Nullable Function<String, Set<String>> aliasResolver
    ) {
        return ViewCompaction.mergeIfPossible(main, other, aliasResolver);
    }

    private static void assertNamesMatch(String message, String left, String right) {
        if (left.equals(right) == false) {
            throw new IllegalStateException(message + ": " + left + " != " + right);
        }
    }

    /**
     * Generate a unique key for the plans map, avoiding collisions with existing entries.
     * The separator must not be {@code #}: branch keys print inside plan dumps, and the golden-test
     * normalizer rewrites every {@code #digits} token as a NameId, which would make goldens containing
     * uniquified keys depend on the NameId counter state and thus on test execution order.
     */
    private static String makeUniqueKey(LinkedHashMap<String, LogicalPlan> plans, String key) {
        if (key == null) {
            key = "main";
        }
        String original = key;
        int counter = 2;
        while (plans.containsKey(key)) {
            key = original + "~" + counter++;
        }
        return key;
    }

    private void traceUnionAllBranches(int depth, Map<String, LogicalPlan> plans) {
        if (log.isTraceEnabled() == false) {
            return;
        }
        String tab = "    ".repeat(depth);
        log.trace("{}  creating UnionAll with {} branches:", tab, plans.size());
        String branchPrefix = "      " + tab;
        for (Map.Entry<String, LogicalPlan> entry : plans.entrySet()) {
            String name = entry.getKey();
            LogicalPlan p = entry.getValue();
            log.trace("{}    branch plan[{}]=\n{}{}", tab, branchPrefix, name, p.toString().replace("\n", "\n" + branchPrefix));
        }
    }

    private LogicalPlan resolve(
        View view,
        BiFunction<String, String, EsqlStatement> parser,
        Map<String, String> viewQueries,
        Map<String, ViewQuerySettings> viewSettings,
        boolean keepViewIdentity
    ) {
        log.debug("Resolving view '{}'", view.name());
        // Store the view query so it can be used during Source deserialization
        viewQueries.put(view.name(), view.query());

        // Parse the view query with the view name, which causes all Source objects
        // to be tagged with the view name during parsing
        EsqlStatement statement = parser.apply(view.query(), view.name());
        ViewQuerySettings settings = viewQuerySettings(statement);
        viewSettings.put(view.name(), settings);
        // A view whose own SETs must stop at ITS boundary (a body-scoped unmapped_fields or dataset-wildcard
        // setting) keeps its identity like a caller-side setting would make it: the analyzer and the dataset
        // rewrite find the body as this view's branch.
        keepViewIdentity = keepViewIdentity || settings.requiresViewIdentity();
        LogicalPlan parsed = statement.plan();
        LogicalPlan subquery = parsed instanceof UnresolvedMetadata fs ? fs.child() : parsed;
        if (keepViewIdentity == false && subquery instanceof UnresolvedRelation ur && containsExclusion(ur) == false) {
            // Simple UnresolvedRelation subqueries are not kept as views, so we can compact them
            // together and avoid branched plans. But exclusion patterns must stay scoped to the
            // view body — a bare UnresolvedRelation with an exclusion that gets merged with sibling
            // or outer UnresolvedRelations would have its exclusion's scope widened across the
            // merged pattern list (see #146XXX), so those are wrapped in a ViewSubquery via the
            // else branch to prevent merging.
            return parsed;
        } else {
            // More complex subqueries (or simple UnresolvedRelations containing exclusions) are
            // maintained with the view name for branch identification.
            return new ViewSubquery(parsed.source(), parsed, view.name());
        }
    }

    private static boolean containsExclusion(UnresolvedRelation ur) {
        for (String pattern : ur.indexPattern().indexPattern().split(",")) {
            if (patternIsExclusion(pattern)) {
                return true;
            }
        }
        return false;
    }

}
