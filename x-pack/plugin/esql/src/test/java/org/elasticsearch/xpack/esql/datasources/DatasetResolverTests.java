/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.support.AbstractClient;
import org.elasticsearch.cluster.metadata.DataSourceReference;
import org.elasticsearch.cluster.metadata.Dataset;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.operator.ThreadCpuTimer;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.license.License;
import org.elasticsearch.license.XPackLicenseState;
import org.elasticsearch.license.internal.XPackLicenseStatus;
import org.elasticsearch.search.crossproject.CrossProjectModeDecider;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlResolveDatasetAction;
import org.elasticsearch.xpack.esql.action.PlanningCpuTracker;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSource;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceSetting;
import org.elasticsearch.xpack.esql.plan.IndexPattern;
import org.elasticsearch.xpack.esql.plan.logical.BranchIdentity;
import org.elasticsearch.xpack.esql.plan.logical.BranchPlan;
import org.elasticsearch.xpack.esql.plan.logical.DatasetShadowRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedRelation;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.view.IndexViewOrigins;
import org.junit.After;
import org.junit.Before;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.instanceOf;

/**
 * Covers {@link DatasetResolver#replaceDatasets}: the local read-authorization dispatch and rewrite of {@code FROM <dataset>}.
 * A dataset on another cluster is invisible rather than detected (see {@code EsqlResolveFieldsAction}); this resolver
 * only performs the local rewrite and, under CPS, preserves a wildcard sibling so the remote half reaches field-caps
 * (exercised in {@code DatasetRewriterTests}), which is how a remote index of the same name still federates in.
 */
public class DatasetResolverTests extends ESTestCase {

    private static final String DATASET_NAME = "logs";

    private ThreadPool threadPool;

    @Before
    public void startThreadPool() {
        threadPool = new TestThreadPool(getTestName());
    }

    @After
    public void stopThreadPool() {
        ThreadPool.terminate(threadPool, 10, java.util.concurrent.TimeUnit.SECONDS);
    }

    public void testLocalDatasetRewrittenWhenCrossProjectEnabled() {
        AtomicInteger localCalls = new AtomicInteger();
        DatasetResolver resolver = resolver(crossProjectEnabled(true), localCalls);

        // Under CPS an exact dataset name keeps a DatasetShadowRelation sibling next to the local external relation so the
        // remote half of the exact name reaches field-caps (the exact-name analog of the wildcard-preserve path). The
        // shadow is later stripped by the analyzer when no linked index matches, returning to the bare external shape.
        LogicalPlan rewritten = replaceDatasets(resolver, relationOf(DATASET_NAME));
        assertThat(rewritten, instanceOf(UnionAll.class));
        UnionAll unionAll = (UnionAll) rewritten;
        assertEquals(2, unionAll.children().size());
        assertTrue(
            "a local external relation must be present",
            unionAll.children().stream().anyMatch(c -> c instanceof UnresolvedExternalRelation)
        );
        assertTrue(
            "an exact-name dataset shadow must be emitted",
            unionAll.children().stream().anyMatch(c -> c instanceof DatasetShadowRelation)
        );
        assertEquals("local read-authz dispatch runs once for the single relation", 1, localCalls.get());
    }

    public void testLocalDatasetRewrittenWhenCrossProjectDisabled() {
        AtomicInteger localCalls = new AtomicInteger();
        DatasetResolver resolver = resolver(crossProjectEnabled(false), localCalls);

        LogicalPlan rewritten = replaceDatasets(resolver, relationOf(DATASET_NAME));
        assertThat(rewritten, instanceOf(UnresolvedExternalRelation.class));
        assertEquals(1, localCalls.get());
    }

    public void testWildcardMatchingDatasetUnderCpsPreservesRemoteHalf() {
        AtomicInteger localCalls = new AtomicInteger();
        DatasetResolver resolver = resolver(crossProjectEnabled(true), localCalls);

        // Under CPS a wildcard matching a local dataset keeps the original wildcard as a sibling UnresolvedRelation so the
        // remote half (and the field-caps remote-detect) is reached, alongside the local UnresolvedExternalRelation.
        // The dataset here is reached through a wildcard, so resolve with wildcards_match_datasets on.
        LogicalPlan rewritten = replaceDatasets(resolver, relationOf("log*"), project(), true);
        assertThat(rewritten, instanceOf(UnionAll.class));
        UnionAll unionAll = (UnionAll) rewritten;
        assertEquals(2, unionAll.children().size());
        assertTrue(
            "a local external relation must be present",
            unionAll.children().stream().anyMatch(c -> c instanceof UnresolvedExternalRelation)
        );
        assertTrue(
            "the wildcard must be preserved as a sibling UnresolvedRelation",
            unionAll.children().stream().anyMatch(c -> c instanceof UnresolvedRelation)
        );
    }

    public void testWildcardInViewBranchIsNotDispatchedWhenWildcardsMatchDatasets() {
        AtomicInteger localCalls = new AtomicInteger();
        DatasetResolver resolver = resolver(crossProjectEnabled(false), localCalls);

        // The caller's wildcard and the view body's are the same pattern. Only the caller's can match the dataset, so it is the only
        // relation resolved, and the view body's relation is left as it is. The view body's relation is only looked up to warn
        // the caller that the view kept their setting from matching the dataset.
        UnresolvedRelation callers = relationOf("log*");
        UnresolvedRelation inView = relationOf("log*");
        LinkedHashMap<String, LogicalPlan> branches = new LinkedHashMap<>();
        branches.put("main", callers);
        branches.put("logs_view", inView);
        BranchPlan plan = new BranchPlan(Source.EMPTY, branches, Map.of("logs_view", BranchIdentity.view("logs_view")), List.of());

        IndexViewOrigins origins = new IndexViewOrigins(Map.of("log*", Set.of(List.of("logs_view"))));
        LogicalPlan rewritten = replaceDatasets(resolver, plan, project(), true, origins);
        assertThat(rewritten.children().get(0), instanceOf(UnresolvedExternalRelation.class));
        assertSame(inView, rewritten.children().get(1));
        assertEquals("the caller's wildcard is resolved and the view body's is only looked up", 2, localCalls.get());
        assertWarnings(
            "SET wildcards_match_datasets=true does not affect the contents of view [logs_view], so its wildcards did not match "
                + "dataset [logs]; use that setting inside the view definition if you wish to change the view behaviour"
        );
    }

    /**
     * The datasets of a closed data source are not readable whatever the view says, so changing the view as the warning advises
     * would not help: the lookup leaves them out, and a view whose wildcards only reach closed datasets gets no warning.
     */
    public void testStoppedViewWildcardDoesNotWarnAboutDatasetsOfAClosedDataSource() {
        AtomicInteger localCalls = new AtomicInteger();
        DatasetResolver resolver = resolver(crossProjectEnabled(false), localCalls);

        LinkedHashMap<String, LogicalPlan> branches = new LinkedHashMap<>();
        branches.put("main", relationOf("other"));
        branches.put("logs_view", relationOf("log*"));
        BranchPlan plan = new BranchPlan(Source.EMPTY, branches, Map.of("logs_view", BranchIdentity.view("logs_view")), List.of());

        IndexViewOrigins origins = new IndexViewOrigins(Map.of("log*", Set.of(List.of("logs_view"))));
        replaceDatasets(resolver, plan, project(false), true, origins);
        assertEquals("nothing a wildcard could reach is open, so there is nothing to look up", 0, localCalls.get());
        // no warning: ESTestCase fails the test on a warning it was not told to expect
    }

    /** A dataset closed on its own is as unreadable as one of a closed data source, so the view warning leaves it out as well. */
    public void testStoppedViewWildcardDoesNotWarnAboutAClosedDataset() {
        AtomicInteger localCalls = new AtomicInteger();
        DatasetResolver resolver = resolver(crossProjectEnabled(false), localCalls);

        LinkedHashMap<String, LogicalPlan> branches = new LinkedHashMap<>();
        branches.put("main", relationOf("other"));
        branches.put("logs_view", relationOf("log*"));
        BranchPlan plan = new BranchPlan(Source.EMPTY, branches, Map.of("logs_view", BranchIdentity.view("logs_view")), List.of());

        DataSource parent = new DataSource("s3_parent", "test", null, Map.<String, DataSourceSetting>of());
        Dataset closed = new Dataset(
            DATASET_NAME,
            new DataSourceReference("s3_parent"),
            "s3://logs/*.parquet",
            null,
            Map.of(),
            null,
            false
        );
        ProjectMetadata project = ProjectMetadata.builder(ProjectId.DEFAULT)
            .putCustom(DataSourceMetadata.TYPE, new DataSourceMetadata(Map.of("s3_parent", parent)))
            .datasets(Map.of(DATASET_NAME, closed))
            .build();

        IndexViewOrigins origins = new IndexViewOrigins(Map.of("log*", Set.of(List.of("logs_view"))));
        replaceDatasets(resolver, plan, project, true, origins);
        assertEquals("nothing a wildcard could reach is open, so there is nothing to look up", 0, localCalls.get());
        // no warning: ESTestCase fails the test on a warning it was not told to expect
    }

    /** Normal resolution evaluates date math before expanding wildcards, so the lookup does too. */
    public void testDateMathWildcardInViewBranchIsLookedUp() {
        AtomicInteger localCalls = new AtomicInteger();
        DatasetResolver resolver = resolver(crossProjectEnabled(false), localCalls);

        LinkedHashMap<String, LogicalPlan> branches = new LinkedHashMap<>();
        branches.put("main", relationOf("other"));
        branches.put("logs_view", relationOf("<log*>"));
        BranchPlan plan = new BranchPlan(Source.EMPTY, branches, Map.of("logs_view", BranchIdentity.view("logs_view")), List.of());

        IndexViewOrigins origins = new IndexViewOrigins(Map.of("<log*>", Set.of(List.of("logs_view"))));
        replaceDatasets(resolver, plan, project(), true, origins);
        assertEquals(1, localCalls.get());
        assertWarnings(
            "SET wildcards_match_datasets=true does not affect the contents of view [logs_view], so its wildcards did not match "
                + "dataset [logs]; use that setting inside the view definition if you wish to change the view behaviour"
        );
    }

    public void testWildcardInViewBranchIsNotLookedUpWhenCallerDoesNotMatchDatasets() {
        AtomicInteger localCalls = new AtomicInteger();
        DatasetResolver resolver = resolver(crossProjectEnabled(false), localCalls);

        UnresolvedRelation inView = relationOf("log*");
        LinkedHashMap<String, LogicalPlan> branches = new LinkedHashMap<>();
        branches.put("main", relationOf("other"));
        branches.put("logs_view", inView);
        BranchPlan plan = new BranchPlan(Source.EMPTY, branches, Map.of("logs_view", BranchIdentity.view("logs_view")), List.of());

        LogicalPlan rewritten = replaceDatasets(resolver, plan, project(), false);
        assertSame(inView, rewritten.children().get(1));
        assertEquals("nothing could match a dataset, so nothing is dispatched", 0, localCalls.get());
    }

    public void testNoDatasetsRegisteredLeavesPlanUnchanged() {
        AtomicInteger localCalls = new AtomicInteger();
        DatasetResolver resolver = resolver(crossProjectEnabled(true), localCalls);

        UnresolvedRelation relation = relationOf(DATASET_NAME);
        LogicalPlan rewritten = replaceDatasets(resolver, relation, ProjectMetadata.builder(ProjectId.DEFAULT).build());
        assertSame(relation, rewritten);
        assertEquals("no datasets registered → no dispatch", 0, localCalls.get());
    }

    public void testWildcardOverClusterSettingBranchCountRejects() {
        int cap = 2;
        DataSource parent = new DataSource("s3_parent", "test", null, Map.<String, DataSourceSetting>of());
        Map<String, Dataset> datasets = Map.of(
            "logs_0",
            new Dataset("logs_0", new DataSourceReference("s3_parent"), "s3://logs/0/", null, Map.of()),
            "logs_1",
            new Dataset("logs_1", new DataSourceReference("s3_parent"), "s3://logs/1/", null, Map.of()),
            "logs_2",
            new Dataset("logs_2", new DataSourceReference("s3_parent"), "s3://logs/2/", null, Map.of())
        );
        ProjectMetadata project = ProjectMetadata.builder(ProjectId.DEFAULT)
            .putCustom(DataSourceMetadata.TYPE, new DataSourceMetadata(Map.of("s3_parent", parent)))
            .datasets(datasets)
            .build();

        // Authorize the three registered datasets — the default harness only authorizes "logs", which is not in this project and would NPE
        // in buildDatasetBranch. CPS is off so the wildcard is not re-emitted as a sibling (that would be a fourth branch).
        DatasetResolver resolver = resolver(crossProjectEnabled(false), new AtomicInteger(), datasets.keySet());
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();
        resolver.replaceDatasets(
            relationOf("logs_*"),
            project,
            true,
            Map.of(),
            IndexViewOrigins.EMPTY,
            QueryPragmas.EMPTY,
            EsqlFlags.withMaxBranchCountPerMerge(cap),
            future
        );
        VerificationException ex = expectThrows(VerificationException.class, future::actionGet);
        assertThat(ex.getMessage(), containsString("resolved to 3 branches"));
        assertThat(ex.getMessage(), containsString("the limit of " + cap));
        assertThat(ex.getMessage(), containsString("[" + EsqlFlags.ESQL_MAX_BRANCH_COUNT_PER_MERGE.getKey() + "] cluster setting"));
    }

    public void testFederationUnavailableReturnsPlanUnchanged() {
        AtomicInteger localCalls = new AtomicInteger();
        DatasetResolver resolver = resolver(crossProjectEnabled(true), localCalls, false);

        // A node without federation performs no dataset resolution at all: the plan is returned untouched and no
        // EsqlResolveDatasetAction dispatch happens, even though datasets are registered in project state.
        UnresolvedRelation relation = relationOf(DATASET_NAME);
        LogicalPlan rewritten = replaceDatasets(resolver, relation);
        assertSame(relation, rewritten);
        assertEquals("federation unavailable, so no dispatch", 0, localCalls.get());
    }

    public void testNonEnterpriseLicenseRejectsExactDatasetName() {
        AtomicInteger localCalls = new AtomicInteger();
        DatasetResolver resolver = resolverWithBasicLicense(crossProjectEnabled(true), localCalls);

        // On a non-Enterprise cluster an exact dataset name that could match a registered dataset fails with
        // a license error rather than dispatching EsqlResolveDatasetAction.
        ElasticsearchStatusException ex = expectThrows(
            ElasticsearchStatusException.class,
            () -> replaceDatasets(resolver, relationOf(DATASET_NAME))
        );
        assertThat(ex.getMessage(), containsString("Enterprise license"));
        assertEquals("no dispatch on license failure", 0, localCalls.get());
    }

    public void testNonEnterpriseLicenseAllowsNonDatasetIndex() {
        AtomicInteger localCalls = new AtomicInteger();
        DatasetResolver resolver = resolverWithBasicLicense(crossProjectEnabled(true), localCalls);

        // An index name that cannot match any registered dataset bypasses the license check entirely.
        UnresolvedRelation relation = relationOf("some-ordinary-index");
        LogicalPlan rewritten = replaceDatasets(resolver, relation);
        assertSame(relation, rewritten);
        assertEquals("no dispatch needed when no pattern can match a dataset", 0, localCalls.get());
    }

    public void testNonEnterpriseLicenseRejectsWildcardMatchingDataset() {
        AtomicInteger localCalls = new AtomicInteger();
        DatasetResolver resolver = resolverWithBasicLicense(crossProjectEnabled(true), localCalls);

        // A wildcard that could match a registered dataset with wildcards_match_datasets=true must fail with
        // the license error, not dispatch EsqlResolveDatasetAction.
        ElasticsearchStatusException ex = expectThrows(
            ElasticsearchStatusException.class,
            () -> replaceDatasets(resolver, relationOf("log*"), project(), true)
        );
        assertThat(ex.getMessage(), containsString("Enterprise license"));
        assertEquals("no dispatch on license failure", 0, localCalls.get());
    }

    /**
     * A wildcard skips closed datasets, so one that only reaches closed datasets reads no external data: it needs no Enterprise
     * license, makes no lookup, and the plan is left for the index resolution as it is.
     */
    public void testWildcardReachingOnlyClosedDatasetsNeedsNoLicenseAndNoLookup() {
        AtomicInteger localCalls = new AtomicInteger();
        DatasetResolver resolver = resolverWithBasicLicense(crossProjectEnabled(false), localCalls);

        UnresolvedRelation relation = relationOf("log*");
        assertSame(relation, replaceDatasets(resolver, relation, project(false), true));
        assertEquals("nothing to look up", 0, localCalls.get());
    }

    /** A closed dataset named exactly still goes on to the rewrite, which refuses it, and it is not a use of federation. */
    public void testNamedClosedDatasetIsStillRefusedAndIsNotCountedAsUse() {
        AtomicInteger localCalls = new AtomicInteger();
        AtomicInteger usage = new AtomicInteger();
        DatasetResolver resolver = resolverCountingUsage(localCalls, usage, Set.of(DATASET_NAME));

        expectThrows(DatasetClosedException.class, () -> replaceDatasets(resolver, relationOf(DATASET_NAME), project(false), false));
        assertEquals("the closed dataset is looked up so that it can be refused", 1, localCalls.get());
        assertEquals("a refused closed dataset is not a use of federation", 0, usage.get());
    }

    /** A wildcard that reaches an open dataset and a closed one still resolves, and counts as one use of federation. */
    public void testWildcardReachingAnOpenAndAClosedDatasetIsResolvedAndCounted() {
        AtomicInteger localCalls = new AtomicInteger();
        AtomicInteger usage = new AtomicInteger();
        DatasetResolver resolver = resolverCountingUsage(localCalls, usage, Set.of("logs_open", "logs_closed"));

        LogicalPlan rewritten = replaceDatasets(resolver, relationOf("logs_*"), projectWithOneOpenAndOneClosedDataset(), true);

        assertThat(rewritten, instanceOf(UnresolvedExternalRelation.class));
        assertEquals(1, localCalls.get());
        assertEquals("counted once, for the open dataset", 1, usage.get());
    }

    /**
     * The dataset response completes on another thread, so the resolver must carry the dispatching query's planning CPU
     * metering over to it: the rewrite, and the listener it completes inline, run inside that query's measurement.
     */
    public void testResponseIsMeteredAsPlanningCpuOfTheDispatchingQuery() {
        assumeTrue("thread CPU time unsupported", ThreadCpuTimer.currentNanos() >= 0);
        PlanningCpuTracker tracker = new PlanningCpuTracker();
        DatasetResolver resolver = new DatasetResolver(
            localActionClient(new AtomicInteger(), threadPool.generic()),
            threadPool.executor(ThreadPool.Names.SEARCH),
            crossProjectEnabled(false),
            true,
            new FederationLicense(DatasetResolverTests::enterpriseLicenseState)
        );
        PlainActionFuture<Boolean> meteredAtCompletion = new PlainActionFuture<>();
        tracker.meteredCpu(
            () -> resolver.replaceDatasets(
                relationOf(DATASET_NAME),
                project(),
                false,
                Map.of(),
                IndexViewOrigins.EMPTY,
                QueryPragmas.EMPTY,
                EsqlFlags.DEFAULTS,
                meteredAtCompletion.map(rewritten -> tracker.isMeteringCurrentThread())
            )
        );
        assertTrue("the rewrite must run inside the dispatching query's measurement", safeGet(meteredAtCompletion));
    }

    /**
     * Each lookup adds a warning and completes on another thread before the client call returns. The lookup's warning
     * and the view warning must both reach the listener, which runs on the thread that completed the last lookup.
     */
    public void testWarningsReachListenerWhenLookupsCompleteOnAnotherThread() {
        String lookupWarning = "warning from the dataset lookup";
        Executor otherThreadAddingWarning = command -> {
            Thread worker = new Thread(() -> {
                try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                    HeaderWarning.addWarning("{}", lookupWarning);
                    command.run();
                }
            });
            worker.start();
            try {
                worker.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        };
        AtomicInteger localCalls = new AtomicInteger();
        DatasetResolver resolver = new DatasetResolver(
            localActionClient(localCalls, Set.of(DATASET_NAME), otherThreadAddingWarning),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            crossProjectEnabled(false),
            true,
            new FederationLicense(DatasetResolverTests::enterpriseLicenseState)
        );
        LinkedHashMap<String, LogicalPlan> branches = new LinkedHashMap<>();
        branches.put("main", relationOf("log*"));
        branches.put("logs_view", relationOf("log*"));
        BranchPlan plan = new BranchPlan(Source.EMPTY, branches, Map.of("logs_view", BranchIdentity.view("logs_view")), List.of());
        IndexViewOrigins origins = new IndexViewOrigins(Map.of("log*", Set.of(List.of("logs_view"))));

        PlainActionFuture<List<String>> warnings = new PlainActionFuture<>();
        resolver.replaceDatasets(
            plan,
            project(),
            true,
            Map.of(),
            origins,
            QueryPragmas.EMPTY,
            EsqlFlags.DEFAULTS,
            warnings.map(rewritten -> List.copyOf(threadContext.getResponseHeaders().getOrDefault("Warning", List.of())))
        );

        List<String> observed = safeGet(warnings);
        assertEquals("the caller's wildcard is resolved and the view body's is only looked up", 2, localCalls.get());
        assertThat(observed, hasItem(containsString(lookupWarning)));
        assertThat(observed, hasItem(containsString("does not affect the contents of view [logs_view]")));
    }

    // --- harness ---

    /** Resolves with wildcards_match_datasets off — the production default; these cases name their dataset exactly. */
    private LogicalPlan replaceDatasets(DatasetResolver resolver, UnresolvedRelation relation) {
        return replaceDatasets(resolver, relation, project(), false);
    }

    private LogicalPlan replaceDatasets(DatasetResolver resolver, UnresolvedRelation relation, ProjectMetadata project) {
        return replaceDatasets(resolver, relation, project, false);
    }

    private LogicalPlan replaceDatasets(
        DatasetResolver resolver,
        LogicalPlan plan,
        ProjectMetadata project,
        boolean wildcardsMatchDatasets
    ) {
        return replaceDatasets(resolver, plan, project, wildcardsMatchDatasets, IndexViewOrigins.EMPTY);
    }

    private LogicalPlan replaceDatasets(
        DatasetResolver resolver,
        LogicalPlan plan,
        ProjectMetadata project,
        boolean wildcardsMatchDatasets,
        IndexViewOrigins indexViewOrigins
    ) {
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();
        resolver.replaceDatasets(
            plan,
            project,
            wildcardsMatchDatasets,
            Map.of(),
            indexViewOrigins,
            QueryPragmas.EMPTY,
            EsqlFlags.DEFAULTS,
            future
        );
        return future.actionGet();
    }

    private DatasetResolver resolver(CrossProjectModeDecider decider, AtomicInteger localCalls) {
        return resolver(decider, localCalls, true);
    }

    private DatasetResolver resolver(CrossProjectModeDecider decider, AtomicInteger localCalls, boolean federationAvailable) {
        return resolver(decider, localCalls, federationAvailable, Set.of(DATASET_NAME));
    }

    private DatasetResolver resolver(CrossProjectModeDecider decider, AtomicInteger localCalls, Set<String> authorizedDatasets) {
        return resolver(decider, localCalls, true, authorizedDatasets);
    }

    private DatasetResolver resolver(
        CrossProjectModeDecider decider,
        AtomicInteger localCalls,
        boolean federationAvailable,
        Set<String> authorizedDatasets
    ) {
        return new DatasetResolver(
            localActionClient(localCalls, authorizedDatasets),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            decider,
            federationAvailable,
            new FederationLicense(DatasetResolverTests::enterpriseLicenseState)
        );
    }

    /** An Enterprise resolver that counts the calls that record federation usage. */
    private DatasetResolver resolverCountingUsage(AtomicInteger localCalls, AtomicInteger usage, Set<String> authorizedDatasets) {
        return new DatasetResolver(
            localActionClient(localCalls, authorizedDatasets),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            crossProjectEnabled(false),
            true,
            new FederationLicense(DatasetResolverTests::enterpriseLicenseState) {
                @Override
                public boolean isAllowed() {
                    usage.incrementAndGet();
                    return super.isAllowed();
                }
            }
        );
    }

    private DatasetResolver resolverWithBasicLicense(CrossProjectModeDecider decider, AtomicInteger localCalls) {
        return new DatasetResolver(
            localActionClient(localCalls),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            decider,
            true,
            new FederationLicense(DatasetResolverTests::basicLicenseState)
        );
    }

    private static XPackLicenseState enterpriseLicenseState() {
        return new XPackLicenseState(System::currentTimeMillis, new XPackLicenseStatus(License.OperationMode.ENTERPRISE, true, null));
    }

    private static XPackLicenseState basicLicenseState() {
        return new XPackLicenseState(System::currentTimeMillis, new XPackLicenseStatus(License.OperationMode.BASIC, true, null));
    }

    private static CrossProjectModeDecider crossProjectEnabled(boolean enabled) {
        return new CrossProjectModeDecider(Settings.builder().put("serverless.cross_project.enabled", enabled).build());
    }

    /**
     * A client whose only registered behaviour is the local {@link EsqlResolveDatasetAction}: it reports the requested
     * dataset as authorized, so the rewrite turns the relation into an {@link UnresolvedExternalRelation}. Counts the
     * dispatches so a test can assert the per-relation round-trip ran.
     */
    private Client localActionClient(AtomicInteger localCalls) {
        return localActionClient(localCalls, Set.of(DATASET_NAME));
    }

    private Client localActionClient(AtomicInteger localCalls, Set<String> authorizedDatasets) {
        return localActionClient(localCalls, authorizedDatasets, EsExecutors.DIRECT_EXECUTOR_SERVICE);
    }

    /** {@link #localActionClient(AtomicInteger)} that completes each response on {@code responder}. */
    private Client localActionClient(AtomicInteger localCalls, Executor responder) {
        return localActionClient(localCalls, Set.of(DATASET_NAME), responder);
    }

    private Client localActionClient(AtomicInteger localCalls, Set<String> authorizedDatasets, Executor responder) {
        return new AbstractClient(Settings.EMPTY, threadPool, TestProjectResolvers.alwaysThrow()) {
            @Override
            @SuppressWarnings("unchecked")
            protected <
                Request extends org.elasticsearch.action.ActionRequest,
                Response extends org.elasticsearch.action.ActionResponse> void doExecute(
                    ActionType<Response> action,
                    Request request,
                    ActionListener<Response> listener
                ) {
                assertSame(EsqlResolveDatasetAction.TYPE, action);
                localCalls.incrementAndGet();
                responder.execute(
                    () -> listener.onResponse((Response) new EsqlResolveDatasetAction.Response(authorizedDatasets, Set.of(), Set.of()))
                );
            }
        };
    }

    private static UnresolvedRelation relationOf(String pattern) {
        return new UnresolvedRelation(Source.EMPTY, new IndexPattern(Source.EMPTY, pattern), false, List.of(), IndexMode.STANDARD, null);
    }

    private static ProjectMetadata project() {
        return project(true);
    }

    /** A dataset of an open data source, and one of a closed data source. */
    private static ProjectMetadata projectWithOneOpenAndOneClosedDataset() {
        DataSource open = new DataSource("s3_open", "test", null, Map.<String, DataSourceSetting>of());
        DataSource closed = new DataSource("s3_closed", "test", null, Map.<String, DataSourceSetting>of(), false);
        Dataset openDataset = new Dataset("logs_open", new DataSourceReference("s3_open"), "s3://a/*.parquet", null, Map.of());
        Dataset closedDataset = new Dataset("logs_closed", new DataSourceReference("s3_closed"), "s3://b/*.parquet", null, Map.of());
        return ProjectMetadata.builder(ProjectId.DEFAULT)
            .putCustom(DataSourceMetadata.TYPE, new DataSourceMetadata(Map.of("s3_open", open, "s3_closed", closed)))
            .datasets(Map.of("logs_open", openDataset, "logs_closed", closedDataset))
            .build();
    }

    private static ProjectMetadata project(boolean dataSourceOpen) {
        DataSource parent = new DataSource("s3_parent", "test", null, Map.<String, DataSourceSetting>of(), dataSourceOpen);
        Dataset dataset = new Dataset(DATASET_NAME, new DataSourceReference("s3_parent"), "s3://logs/*.parquet", null, Map.of());
        return ProjectMetadata.builder(ProjectId.DEFAULT)
            .putCustom(DataSourceMetadata.TYPE, new DataSourceMetadata(Map.of("s3_parent", parent)))
            .datasets(Map.of(DATASET_NAME, dataset))
            .build();
    }
}
